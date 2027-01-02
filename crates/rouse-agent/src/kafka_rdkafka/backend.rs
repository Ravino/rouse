//! Адаптер `rdkafka` к внутреннему [`ConsumerBackend`] и обработчик cooperative rebalance.

use std::collections::{HashMap, VecDeque};
use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicI32, Ordering};
use std::time::Duration;

use bytes::Bytes;
use rdkafka::ClientContext;
use rdkafka::config::{ClientConfig, FromClientConfigAndContext};
use rdkafka::consumer::{BaseConsumer, CommitMode, Consumer, ConsumerContext};
use rdkafka::error::{KafkaError, KafkaResult};
use rdkafka::message::{BorrowedMessage, Headers, Message};
use rdkafka::topic_partition_list::{Offset, TopicPartitionList};
use rdkafka::types::RDKafkaRespErr;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

use crate::kafka::{
    KafkaAssignment, KafkaCommitOffset, KafkaOffset, KafkaPartition, KafkaSourceError,
};
use crate::telemetry::SourceHandle;

use super::config::{KafkaRdkafkaConfig, KafkaSecurityConfig};

/// Внутреннее событие rebalance из callback librdkafka в actor.
#[derive(Debug)]
pub(crate) enum ContextRebalance {
    Assigned(KafkaAssignment),
    Revoke(Vec<KafkaPartition>),
    /// librdkafka не принял `incremental_assign`/`assign` в rebalance callback: actor
    /// обязан убрать эти партиции из активного назначения, а не считать их назначенными.
    AssignFailed {
        partitions: Vec<KafkaPartition>,
        message: String,
    },
    Lost(String),
}

/// Абстракция consumer для тестирования actor без живого брокера.
pub(crate) trait ConsumerBackend: Send + Sync + 'static {
    fn subscribe(&self, topics: &[&str]) -> Result<(), KafkaSourceError>;
    fn unassign_all(&self) -> Result<(), KafkaSourceError>;
    fn pause(&self, partitions: &[KafkaPartition]) -> Result<(), KafkaSourceError>;
    fn resume(&self, partitions: &[KafkaPartition]) -> Result<(), KafkaSourceError>;
    fn commit_offsets(
        &self,
        offsets: &[KafkaCommitOffset],
    ) -> impl Future<Output = Result<(), KafkaSourceError>> + Send;
    fn recv(&self) -> impl Future<Output = Result<KafkaRecordMsg, KafkaSourceError>> + Send;
}

/// Внутреннее представление прочитанной записи с сохранением байтов payload.
#[derive(Debug, Clone)]
pub(crate) struct KafkaRecordMsg {
    /// Поколение, в котором партиция записи была назначена consumer. При добавлении соседних
    /// партиций у непрерывно удерживаемой партиции поколение не меняется; новое поколение
    /// получает только ранее отозванная или впервые назначенная партиция.
    pub generation: i32,
    pub record: crate::kafka::KafkaRecord,
}

fn to_tpl(partitions: &[KafkaPartition]) -> Result<TopicPartitionList, KafkaSourceError> {
    let mut tpl = TopicPartitionList::new();
    for part in partitions {
        tpl.add_partition_offset(&part.topic, part.partition, Offset::Invalid)
            .map_err(|err| KafkaSourceError::Broker(err.to_string()))?;
    }
    Ok(tpl)
}

fn tpl_partitions(tpl: &TopicPartitionList) -> Result<Vec<KafkaPartition>, KafkaSourceError> {
    tpl.elements()
        .into_iter()
        .map(|elem| {
            Ok(KafkaPartition {
                topic: elem.topic().to_owned(),
                partition: elem.partition(),
            })
        })
        .collect()
}

fn map_kafka_err(err: KafkaError) -> KafkaSourceError {
    KafkaSourceError::Broker(err.to_string())
}

/// Разделяемое состояние контекста consumer.
struct RdkafkaContextInner {
    generation: AtomicI32,
    /// Поколение назначения каждой активной партиции: непрерывно удерживаемые партиции
    /// сохраняют исходное поколение при cooperative `incremental_assign`.
    assigned_since: std::sync::Mutex<HashMap<KafkaPartition, i32>>,
    rebalance_tx: mpsc::UnboundedSender<ContextRebalance>,
    cooperative: bool,
    cancel: CancellationToken,
    source_slot: Option<SourceHandle>,
}

/// Контекст consumer с ручным commit offsets и синхронным cooperative unassign в rebalance-callback.
#[derive(Clone)]
pub(crate) struct RdkafkaContext {
    inner: Arc<RdkafkaContextInner>,
}

impl RdkafkaContext {
    fn new(
        rebalance_tx: mpsc::UnboundedSender<ContextRebalance>,
        cooperative: bool,
        cancel: CancellationToken,
        source_slot: Option<SourceHandle>,
    ) -> Self {
        Self {
            inner: Arc::new(RdkafkaContextInner {
                generation: AtomicI32::new(0),
                assigned_since: std::sync::Mutex::new(HashMap::new()),
                rebalance_tx,
                cooperative,
                cancel,
                source_slot,
            }),
        }
    }
}

impl ClientContext for RdkafkaContext {
    fn error(&self, error: KafkaError, reason: &str) {
        tracing::warn!(%error, reason, "librdkafka сообщил об ошибке");
    }

    fn stats_raw(&self, statistics: &[u8]) {
        let Some(handle) = &self.inner.source_slot else {
            return;
        };
        match serde_json::from_slice::<rdkafka::statistics::Statistics>(statistics) {
            Ok(stats) => handle.metrics().record_statistics(handle.slot(), &stats),
            Err(err) => {
                handle.metrics().record_statistics_decode_error();
                tracing::warn!(%err, "не удалось разобрать статистику librdkafka");
            }
        }
    }
}

impl ConsumerContext for RdkafkaContext {
    fn rebalance(
        &self,
        base_consumer: &rdkafka::consumer::BaseConsumer<Self>,
        err: RDKafkaRespErr,
        tpl: &mut TopicPartitionList,
    ) {
        match err {
            RDKafkaRespErr::RD_KAFKA_RESP_ERR__ASSIGN_PARTITIONS => {
                let result = if self.inner.cooperative {
                    base_consumer.incremental_assign(tpl)
                } else {
                    base_consumer.assign(tpl)
                };
                if let Err(error) = result {
                    tracing::error!(%error, "не удалось применить назначение партиций Kafka");
                    // C rebalance callback имеет тип `void`: librdkafka переводит cgrp из
                    // `WAIT_ASSIGN_CALL` только при успешном вызове assign-метода. Повторный
                    // вызов с пустым списком проходит проверки дубликатов/конфликтов в
                    // `rd_kafka_assignment_add` и подтверждает протокол пустой дельтой.
                    let empty = TopicPartitionList::new();
                    let ack = if self.inner.cooperative {
                        base_consumer.incremental_assign(&empty)
                    } else {
                        base_consumer.assign(&empty)
                    };
                    if let Err(ack_error) = ack {
                        tracing::error!(%ack_error, "не удалось подтвердить ребаланс пустым назначением");
                    }
                    let partitions = tpl_partitions(tpl).unwrap_or_default();
                    if let Ok(mut assigned_since) = self.inner.assigned_since.lock() {
                        for part in &partitions {
                            assigned_since.remove(part);
                        }
                    }
                    let _ = self
                        .inner
                        .rebalance_tx
                        .send(ContextRebalance::AssignFailed {
                            partitions,
                            message: error.to_string(),
                        });
                    return;
                }
                // При cooperative-sticky в `tpl` приходит только дельта: агенту нужно полное
                // назначение с учётом удерживаемых партиций, иначе он потеряет их из state.
                let full = match base_consumer.assignment() {
                    Ok(assignment) => assignment,
                    Err(error) => {
                        tracing::error!(%error, "не удалось прочитать полное назначение Kafka");
                        // incremental_assign/assign уже успешен: cgrp перешёл в STEADY, и C уже
                        // начал фетчить новые партиции из `tpl`. Безопасно откатываем только их
                        // локальным incremental_unassign (для cooperative в STEADY это допустимый
                        // метод, не меняющий join_state и не открывающий новый handshake) или
                        // unassign в eager-режиме, чтобы C не фетчил партиции с generation=0.
                        let rollback = if self.inner.cooperative {
                            base_consumer.incremental_unassign(tpl)
                        } else {
                            base_consumer.unassign()
                        };
                        if let Err(rb_err) = rollback {
                            tracing::warn!(%rb_err, "не удалось откатить назначение Kafka после ошибки чтения полного назначения");
                        }
                        let partitions = tpl_partitions(tpl).unwrap_or_default();
                        if let Ok(mut assigned_since) = self.inner.assigned_since.lock() {
                            for part in &partitions {
                                assigned_since.remove(part);
                            }
                        }
                        let _ = self
                            .inner
                            .rebalance_tx
                            .send(ContextRebalance::AssignFailed {
                                partitions,
                                message: error.to_string(),
                            });
                        return;
                    }
                };
                let generation = self.inner.generation.fetch_add(1, Ordering::AcqRel) + 1;
                match tpl_partitions(&full) {
                    Ok(partitions) => {
                        if let Ok(mut assigned_since) = self.inner.assigned_since.lock() {
                            let mut next = HashMap::with_capacity(partitions.len());
                            for part in &partitions {
                                let since = assigned_since.get(part).copied().unwrap_or(generation);
                                next.insert(part.clone(), since);
                            }
                            *assigned_since = next;
                        }
                        let _ = self.inner.rebalance_tx.send(ContextRebalance::Assigned(
                            KafkaAssignment {
                                generation,
                                partitions,
                            },
                        ));
                    }
                    Err(error) => {
                        tracing::error!(%error, "некорректный список назначенных партиций")
                    }
                }
            }
            RDKafkaRespErr::RD_KAFKA_RESP_ERR__REVOKE_PARTITIONS => {
                if self.inner.cancel.is_cancelled() {
                    // Источник останавливается: немедленно подтверждаем unassign,
                    // чтобы rd_kafka_consumer_close не ждал решения уже остановленного actor.
                    if self.inner.cooperative {
                        let _ = base_consumer.incremental_unassign(tpl);
                    } else {
                        let _ = base_consumer.unassign();
                    }
                    return;
                }
                // Unassign выполняется синхронно внутри rebalance-callback (как требует контракт
                // librdkafka и делает штатный rdkafka `ConsumerContext::rebalance`). Отложенный
                // unassign после ответа pipeline приводил к тому, что партиция переназначалась в C
                // без сброса позиции чтения: записи из буферов actor отбрасывались, а librdkafka
                // продолжал выборку со своей уже продвинутой позиции (пропуская offsets, которые
                // затем перекрывались commit после записи более поздней порции в WAL).
                let unassign_res = if self.inner.cooperative {
                    base_consumer.incremental_unassign(tpl)
                } else {
                    base_consumer.unassign()
                };
                if let Err(error) = unassign_res {
                    tracing::warn!(%error, "не удалось снять отзываемые партиции в rebalance-callback");
                }
                if let Ok(partitions) = tpl_partitions(tpl)
                    && !partitions.is_empty()
                {
                    if let Ok(mut assigned_since) = self.inner.assigned_since.lock() {
                        for part in &partitions {
                            assigned_since.remove(part);
                        }
                    }
                    let _ = self
                        .inner
                        .rebalance_tx
                        .send(ContextRebalance::Revoke(partitions));
                }
            }
            _ => {
                // Ошибочный rebalance (UNKNOWN_MEMBER_ID, REBALANCE_IN_PROGRESS, истечение сессии
                // и т.п.): librdkafka ожидает освобождения локального назначения. Снимаем ВСЁ
                // назначение синхронно, чтобы ни одна партиция не продолжила фетч с старой позиции,
                // но НЕ останавливаем источник — librdkafka сам перезайдёт в группу через poll.
                let current = base_consumer.assignment();
                if let Ok(current_tpl) = &current {
                    let unassign_res = if self.inner.cooperative {
                        if current_tpl.elements().is_empty() {
                            Ok(())
                        } else {
                            base_consumer.incremental_unassign(current_tpl)
                        }
                    } else {
                        base_consumer.unassign()
                    };
                    if let Err(error) = unassign_res {
                        tracing::warn!(%error, "не удалось снять назначение при ошибке rebalance");
                    }
                }
                if let Ok(mut assigned_since) = self.inner.assigned_since.lock() {
                    assigned_since.clear();
                }
                let code: rdkafka::error::RDKafkaErrorCode = err.into();
                let message = format!("ошибка rebalance: {code}");
                let _ = self
                    .inner
                    .rebalance_tx
                    .send(ContextRebalance::Lost(message));
            }
        }
    }
}

/// Активный синхронный commit в blocking-пуле и канонический набор offsets,
/// для которого он был отправлен.
struct InflightCommit {
    /// Отсортированные по `(topic, partition)` тройки `(topic, partition, next_offset)`.
    offsets: Vec<(String, i32, i64)>,
    handle: JoinHandle<KafkaResult<()>>,
}

/// Реализация [`ConsumerBackend`] поверх [`BaseConsumer`] из `rdkafka`.
///
/// Выделенный поток опрашивает очередь consumer каждые 50 мс, поэтому callback'и rebalance,
/// commit и ошибок доставляются даже когда actor ожидает подтверждения commit или свободного
/// места в канале событий (`StreamConsumer` вызывает callback'и только во время `recv()`).
pub(crate) struct RdkafkaBackend {
    consumer: Option<Arc<BaseConsumer<RdkafkaContext>>>,
    cooperative: bool,
    commit_timeout: Duration,
    record_rx: Option<tokio::sync::Mutex<mpsc::Receiver<KafkaRecordMsg>>>,
    /// Единственный активный вызов синхронного commit в blocking-пуле: таймаут ожидания
    /// не отменяет native-поток. Повторный вызов с теми же offsets ждёт тот же `JoinHandle`,
    /// а с другими offsets дожидается завершения предыдущего вызова и отправляет новый.
    inflight_commit: tokio::sync::Mutex<Option<InflightCommit>>,
    cancel: CancellationToken,
    poller: std::sync::Mutex<Option<std::thread::JoinHandle<()>>>,
}

impl RdkafkaBackend {
    fn consumer(&self) -> Result<&BaseConsumer<RdkafkaContext>, KafkaSourceError> {
        self.consumer.as_deref().ok_or(KafkaSourceError::Stopped)
    }

    #[cfg(test)]
    pub fn with_cancellation(
        config: &KafkaRdkafkaConfig,
        cooperative: bool,
        rebalance_tx: mpsc::UnboundedSender<ContextRebalance>,
        cancel: CancellationToken,
    ) -> Result<Self, KafkaSourceError> {
        Self::with_cancellation_and_slot(config, cooperative, rebalance_tx, cancel, None)
    }

    pub(crate) fn with_cancellation_and_slot(
        config: &KafkaRdkafkaConfig,
        cooperative: bool,
        rebalance_tx: mpsc::UnboundedSender<ContextRebalance>,
        cancel: CancellationToken,
        source_slot: Option<SourceHandle>,
    ) -> Result<Self, KafkaSourceError> {
        config.validate()?;
        let mut client_config = ClientConfig::new();
        client_config
            .set("bootstrap.servers", &config.bootstrap_servers)
            .set("group.id", &config.group_id)
            .set("client.id", &config.client_id)
            .set("enable.auto.commit", "false")
            .set("enable.auto.offset.store", "false")
            .set("enable.partition.eof", "false")
            .set("statistics.interval.ms", "1000")
            .set("auto.offset.reset", config.auto_offset_reset.as_str())
            .set(
                "partition.assignment.strategy",
                if cooperative {
                    "cooperative-sticky"
                } else {
                    "range"
                },
            )
            .set(
                "session.timeout.ms",
                config.session_timeout.as_millis().max(1).to_string(),
            )
            .set(
                "max.poll.interval.ms",
                config.max_poll_interval.as_millis().max(1).to_string(),
            )
            .set(
                "queued.max.messages.kbytes",
                (config.lag_limits.max_in_flight_bytes / 1024)
                    .max(1024)
                    .to_string(),
            )
            // Ограничиваем сетевой таймаут, чтобы зависший брокер не удерживал blocking-поток
            // дольше разумного предела даже после таймаута ожидания в Tokio.
            .set(
                "socket.timeout.ms",
                config
                    .commit_timeout
                    .as_millis()
                    .clamp(100, 30_000)
                    .to_string(),
            );

        match &config.security {
            KafkaSecurityConfig::Plaintext => {}
            KafkaSecurityConfig::SaslPlaintext {
                mechanism,
                username,
                password,
            }
            | KafkaSecurityConfig::SaslSsl {
                mechanism,
                username,
                password,
                ..
            } => {
                if username.is_empty() || password.is_empty() {
                    return Err(KafkaSourceError::Broker(
                        "SASL username и password обязательны".to_owned(),
                    ));
                }
                client_config
                    .set(
                        "security.protocol",
                        match config.security {
                            KafkaSecurityConfig::SaslPlaintext { .. } => "SASL_PLAINTEXT",
                            _ => "SASL_SSL",
                        },
                    )
                    .set("sasl.mechanism", mechanism.as_str())
                    .set("sasl.username", username)
                    .set("sasl.password", password);
            }
            KafkaSecurityConfig::Ssl { .. } => {
                client_config.set("security.protocol", "SSL");
            }
        }
        let ca_pem = match &config.security {
            KafkaSecurityConfig::SaslSsl { ca_pem, .. } | KafkaSecurityConfig::Ssl { ca_pem } => {
                ca_pem.as_deref()
            }
            _ => None,
        };
        if let Some(pem) = ca_pem {
            // Передаём PEM напрямую через ssl.ca.pem (поддерживается librdkafka >= 1.9).
            client_config.set("ssl.ca.pem", pem);
        }

        if let Ok(debug) = std::env::var("ROUSE_KAFKA_LIBRDKAFKA_DEBUG")
            && !debug.trim().is_empty()
        {
            client_config.set("debug", &debug);
        }

        let context = RdkafkaContext::new(rebalance_tx, cooperative, cancel.clone(), source_slot);
        let consumer: BaseConsumer<RdkafkaContext> =
            BaseConsumer::from_config_and_context(&client_config, context.clone())
                .map_err(map_kafka_err)?;
        let consumer = Arc::new(consumer);
        let (record_tx, record_rx) = mpsc::channel(config.lag_limits.channel_capacity.max(1));
        let poller_consumer = Arc::clone(&consumer);
        let poller_cancel = cancel.clone();
        let poller = std::thread::Builder::new()
            .name("rouse-kafka-poll".to_owned())
            .spawn(move || {
                poller_loop(&poller_consumer, &record_tx, &poller_cancel);
                // BaseConsumer вызывает rd_kafka_consumer_close в Drop: выполняем его
                // в выделенном потоке, чтобы не блокировать worker Tokio.
            })
            .map_err(|err| {
                KafkaSourceError::Broker(format!("не удалось запустить поток poll Kafka: {err}"))
            })?;
        Ok(Self {
            consumer: Some(consumer),
            cooperative,
            commit_timeout: config.commit_timeout,
            record_rx: Some(tokio::sync::Mutex::new(record_rx)),
            inflight_commit: tokio::sync::Mutex::new(None),
            cancel,
            poller: std::sync::Mutex::new(Some(poller)),
        })
    }
}

/// Максимальный локальный запас сообщений в poller-потоке, когда bounded-канал агента полон.
const POLLER_BACKLOG_LIMIT: usize = 64;

/// Выгружает накопленный запас в канал без блокировки. Возвращает `false`, если канал закрыт.
fn drain_backlog(
    backlog: &mut VecDeque<KafkaRecordMsg>,
    record_tx: &mpsc::Sender<KafkaRecordMsg>,
) -> bool {
    while let Some(front) = backlog.pop_front() {
        match record_tx.try_send(front) {
            Ok(()) => {}
            Err(mpsc::error::TrySendError::Full(msg)) => {
                backlog.push_front(msg);
                break;
            }
            Err(mpsc::error::TrySendError::Closed(_)) => return false,
        }
    }
    true
}

fn poller_loop(
    consumer: &BaseConsumer<RdkafkaContext>,
    record_tx: &mpsc::Sender<KafkaRecordMsg>,
    cancel: &CancellationToken,
) {
    // При переполнении канала не блокируем poller на `blocking_send`: иначе останавливаются
    // rebalance-callback'и и `join()` в Drop. Вместо этого приостанавливаем fetch, а очередь
    // consumer продолжаем опрашивать.
    let mut backlog: VecDeque<KafkaRecordMsg> = VecDeque::new();
    let mut fetch_paused = false;
    while !cancel.is_cancelled() {
        if !drain_backlog(&mut backlog, record_tx) {
            break;
        }
        if backlog.len() >= POLLER_BACKLOG_LIMIT && !fetch_paused {
            if let Ok(assignment) = consumer.assignment() {
                let _ = consumer.pause(&assignment);
            }
            fetch_paused = true;
        } else if fetch_paused && backlog.len() < POLLER_BACKLOG_LIMIT / 2 {
            if let Ok(assignment) = consumer.assignment() {
                let _ = consumer.resume(&assignment);
            }
            fetch_paused = false;
        }

        let poll_wait = if backlog.len() >= POLLER_BACKLOG_LIMIT {
            Duration::from_millis(5)
        } else {
            Duration::from_millis(50)
        };
        match consumer.poll(poll_wait) {
            Some(Ok(msg)) => {
                let record = convert_message(&msg);
                // Записи отозванной или ещё не назначенной партиции получают generation = 0
                // и будут отброшены actor как не входящие в активное назначение.
                let generation = consumer
                    .context()
                    .inner
                    .assigned_since
                    .lock()
                    .ok()
                    .and_then(|assigned| assigned.get(&record.partition).copied())
                    .unwrap_or(0);
                let msg = KafkaRecordMsg { generation, record };
                if backlog.is_empty() {
                    match record_tx.try_send(msg) {
                        Ok(()) => {}
                        Err(mpsc::error::TrySendError::Full(msg)) => backlog.push_back(msg),
                        Err(mpsc::error::TrySendError::Closed(_)) => break,
                    }
                } else {
                    backlog.push_back(msg);
                }
            }
            Some(Err(KafkaError::PartitionEOF(_))) | None => {}
            Some(Err(err)) => {
                tracing::warn!(%err, "librdkafka вернул ошибку при чтении сообщения");
            }
        }
    }
}

fn convert_message(msg: &BorrowedMessage<'_>) -> crate::kafka::KafkaRecord {
    crate::kafka::KafkaRecord {
        partition: KafkaPartition {
            topic: msg.topic().to_owned(),
            partition: msg.partition(),
        },
        offset: KafkaOffset(msg.offset()),
        key: msg.key().map(Bytes::copy_from_slice),
        payload: msg
            .payload()
            .map_or_else(Bytes::new, Bytes::copy_from_slice),
        timestamp_ms: msg.timestamp().to_millis(),
        headers: msg.headers().map_or_else(Vec::new, |headers| {
            let mut out = Vec::with_capacity(headers.count());
            for idx in 0..headers.count() {
                if let Some(header) = headers.try_get(idx) {
                    out.push((
                        header.key.to_owned(),
                        header.value.map_or_else(Bytes::new, Bytes::copy_from_slice),
                    ));
                }
            }
            out
        }),
    }
}

impl ConsumerBackend for RdkafkaBackend {
    fn subscribe(&self, topics: &[&str]) -> Result<(), KafkaSourceError> {
        self.consumer()?.subscribe(topics).map_err(map_kafka_err)
    }

    fn unassign_all(&self) -> Result<(), KafkaSourceError> {
        let consumer = self.consumer()?;
        let assigned = consumer.assignment().map_err(map_kafka_err)?;
        if assigned.elements().is_empty() {
            return Ok(());
        }
        if self.cooperative {
            // При cooperative-sticky eager `assign(NULL)` отклоняется librdkafka;
            // снимаем полное назначение через `incremental_unassign`.
            consumer
                .incremental_unassign(&assigned)
                .map_err(map_kafka_err)
        } else {
            consumer.unassign().map_err(map_kafka_err)
        }
    }

    fn pause(&self, partitions: &[KafkaPartition]) -> Result<(), KafkaSourceError> {
        if partitions.is_empty() {
            return Ok(());
        }
        self.consumer()?
            .pause(&to_tpl(partitions)?)
            .map_err(map_kafka_err)
    }

    fn resume(&self, partitions: &[KafkaPartition]) -> Result<(), KafkaSourceError> {
        if partitions.is_empty() {
            return Ok(());
        }
        self.consumer()?
            .resume(&to_tpl(partitions)?)
            .map_err(map_kafka_err)
    }
    async fn commit_offsets(&self, offsets: &[KafkaCommitOffset]) -> Result<(), KafkaSourceError> {
        if offsets.is_empty() {
            return Ok(());
        }
        let mut tpl = TopicPartitionList::new();
        let mut canonical = std::collections::BTreeMap::new();
        for offset in offsets {
            if offset.next_offset.0 < 0 {
                return Err(KafkaSourceError::InvalidOffset(offset.next_offset));
            }
            tpl.add_partition_offset(
                &offset.partition.topic,
                offset.partition.partition,
                Offset::Offset(offset.next_offset.0),
            )
            .map_err(|err| KafkaSourceError::Commit(err.to_string()))?;
            canonical.insert(
                (offset.partition.topic.clone(), offset.partition.partition),
                offset.next_offset.0,
            );
        }
        let canonical: Vec<(String, i32, i64)> = canonical
            .into_iter()
            .map(|((topic, partition), next_offset)| (topic, partition, next_offset))
            .collect();

        // В librdkafka 2.x ручной CommitMode::Async без offset_commit_cb не присылает событие
        // подтверждения в очередь consumer, поэтому ждём ответ брокера через Sync в blocking-пуле.
        // При таймауте JoinHandle остаётся в `inflight_commit`: повторный вызов с теми же offsets
        // дождётся того же native-вызова. Если запрошены другие offsets, результат предыдущего
        // вызова нельзя выдавать за подтверждение нового: ждём завершения старого и отправляем новый.
        // Единый бюджет одного `commit_timeout` на весь вызов (ожидание предыдущего
        // native-вызова плюс ожидание нового), чтобы actor не блокировался дольше commit_timeout.
        let deadline = tokio::time::Instant::now() + self.commit_timeout;
        let mut inflight = self.inflight_commit.lock().await;
        let same_request = inflight
            .as_ref()
            .is_some_and(|active| active.offsets == canonical);
        if !same_request {
            if let Some(active) = inflight.as_mut() {
                if tokio::time::timeout_at(deadline, &mut active.handle)
                    .await
                    .is_err()
                {
                    return Err(KafkaSourceError::Commit(
                        "таймаут ожидания завершения предыдущего commit offsets".to_owned(),
                    ));
                }
                *inflight = None;
            }
            let consumer = Arc::clone(self.consumer.as_ref().ok_or(KafkaSourceError::Stopped)?);
            *inflight = Some(InflightCommit {
                offsets: canonical,
                handle: tokio::task::spawn_blocking(move || {
                    consumer.commit(&tpl, CommitMode::Sync)
                }),
            });
        }
        let active = inflight
            .as_mut()
            .expect("inflight commit только что создан");
        match tokio::time::timeout_at(deadline, &mut active.handle).await {
            Ok(Ok(Ok(()))) => {
                *inflight = None;
                Ok(())
            }
            Ok(Ok(Err(err))) => {
                *inflight = None;
                Err(KafkaSourceError::Commit(err.to_string()))
            }
            Ok(Err(err)) => {
                *inflight = None;
                Err(KafkaSourceError::Commit(format!(
                    "задача commit offsets завершилась с ошибкой: {err}"
                )))
            }
            Err(_) => Err(KafkaSourceError::Commit(
                "таймаут ожидания подтверждения commit offsets".to_owned(),
            )),
        }
    }

    async fn recv(&self) -> Result<KafkaRecordMsg, KafkaSourceError> {
        let rx = self.record_rx.as_ref().ok_or(KafkaSourceError::Stopped)?;
        let mut rx = rx.lock().await;
        tokio::select! {
            _ = self.cancel.cancelled() => Err(KafkaSourceError::Stopped),
            msg = rx.recv() => msg.ok_or(KafkaSourceError::Stopped),
        }
    }
}

impl Drop for RdkafkaBackend {
    fn drop(&mut self) {
        self.cancel.cancel();
        // Закрываем канал записей ДО join: poller с полным буфером сразу получает Closed
        // и выходит, не дожидаясь читателя.
        self.record_rx.take();
        // Сбрасываем свою ссылку до join, чтобы последний Arc и consumer_close
        // остались на poller-потоке.
        let _ = self.consumer.take();
        if let Ok(mut poller) = self.poller.lock()
            && let Some(handle) = poller.take()
        {
            let _ = handle.join();
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use bytes::Bytes;

    use super::*;
    use crate::kafka::{KafkaOffset, KafkaRecord};

    fn dummy_msg(offset: i64) -> KafkaRecordMsg {
        KafkaRecordMsg {
            generation: 1,
            record: KafkaRecord {
                partition: KafkaPartition {
                    topic: "events".to_owned(),
                    partition: 0,
                },
                offset: KafkaOffset(offset),
                key: None,
                payload: Bytes::from_static(b"{}"),
                timestamp_ms: None,
                headers: Vec::new(),
            },
        }
    }

    #[tokio::test]
    async fn drain_backlog_handles_full_and_closed_channels_without_blocking() {
        let (tx, mut rx) = mpsc::channel(1);
        tx.try_send(dummy_msg(0)).unwrap();
        let mut backlog = VecDeque::from([dummy_msg(1), dummy_msg(2)]);
        // Канал полон: drain_backlog не блокируется и сохраняет порядок сообщений.
        assert!(drain_backlog(&mut backlog, &tx));
        assert_eq!(backlog.len(), 2);
        assert_eq!(rx.recv().await.unwrap().record.offset, KafkaOffset(0));
        assert!(drain_backlog(&mut backlog, &tx));
        assert_eq!(backlog.len(), 1);
        let drained = rx.recv().await.unwrap();
        assert_eq!(drained.record.offset, KafkaOffset(1));
        assert_eq!(drained.generation, 1);
        assert!(drain_backlog(&mut backlog, &tx));
        assert!(backlog.is_empty());
        drop(rx);
        backlog.push_back(dummy_msg(3));
        assert!(!drain_backlog(&mut backlog, &tx));
    }

    #[tokio::test]
    async fn backend_drop_with_full_channel_joins_poller_without_deadlock() {
        let mut config = KafkaRdkafkaConfig::new("127.0.0.1:1", "drop-test", vec!["events".into()]);
        config.session_timeout = Duration::from_millis(200);
        let (rebalance_tx, _rebalance_rx) = mpsc::unbounded_channel();
        let context = RdkafkaContext::new(rebalance_tx, true, CancellationToken::new(), None);
        let consumer: BaseConsumer<RdkafkaContext> =
            BaseConsumer::from_config_and_context(&ClientConfig::new(), context).unwrap();
        let consumer = Arc::new(consumer);
        let (record_tx, record_rx) = mpsc::channel(1);
        record_tx.try_send(dummy_msg(0)).unwrap();
        let cancel = CancellationToken::new();
        let poller_cancel = cancel.clone();
        let poller_consumer = Arc::clone(&consumer);
        let poller = std::thread::spawn(move || {
            let mut backlog = VecDeque::from([dummy_msg(1), dummy_msg(2)]);
            while !poller_cancel.is_cancelled() {
                if !drain_backlog(&mut backlog, &record_tx) {
                    break;
                }
                let _ = poller_consumer.poll(Duration::from_millis(5));
            }
        });
        let backend = RdkafkaBackend {
            consumer: Some(consumer),
            cooperative: true,
            commit_timeout: Duration::from_millis(50),
            record_rx: Some(tokio::sync::Mutex::new(record_rx)),
            inflight_commit: tokio::sync::Mutex::new(None),
            cancel,
            poller: std::sync::Mutex::new(Some(poller)),
        };
        let started = std::time::Instant::now();
        drop(backend);
        assert!(started.elapsed() < Duration::from_secs(1));
    }

    #[tokio::test]
    async fn commit_timeout_reuses_single_inflight_native_call() {
        let mut config =
            KafkaRdkafkaConfig::new("127.0.0.1:1", "commit-test", vec!["events".into()]);
        config.session_timeout = Duration::from_millis(200);
        config.commit_timeout = Duration::from_millis(20);
        let (rebalance_tx, _rebalance_rx) = mpsc::unbounded_channel();
        let backend = RdkafkaBackend::with_cancellation(
            &config,
            true,
            rebalance_tx,
            CancellationToken::new(),
        )
        .unwrap();
        // Имитируем ещё не завершившийся native commit в blocking-пуле для тех же offsets.
        {
            let mut slot = backend.inflight_commit.lock().await;
            *slot = Some(InflightCommit {
                offsets: vec![("events".to_owned(), 0, 1)],
                handle: tokio::task::spawn_blocking(|| {
                    std::thread::sleep(Duration::from_millis(150));
                    Ok(())
                }),
            });
        }
        let commit = KafkaCommitOffset::after_record(
            KafkaPartition {
                topic: "events".to_owned(),
                partition: 0,
            },
            KafkaOffset(0),
        )
        .unwrap();
        for _ in 0..3 {
            let err = backend
                .commit_offsets(std::slice::from_ref(&commit))
                .await
                .unwrap_err();
            assert!(matches!(err, KafkaSourceError::Commit(_)));
        }
        // После завершения исходного вызова его результат забирается без создания новых задач
        // (реальный consumer указывает на 127.0.0.1:1 и не смог бы вернуть Ok(())).
        tokio::time::sleep(Duration::from_millis(160)).await;
        backend.commit_offsets(&[commit]).await.unwrap();
        assert!(backend.inflight_commit.lock().await.is_none());
        backend.cancel.cancel();
        backend.record_rx.as_ref().unwrap().lock().await.close();
        drop(backend);
    }

    #[tokio::test]
    async fn commit_with_different_offsets_waits_for_previous_and_sends_new_request() {
        let mut config =
            KafkaRdkafkaConfig::new("127.0.0.1:1", "commit-test", vec!["events".into()]);
        config.session_timeout = Duration::from_millis(200);
        config.commit_timeout = Duration::from_millis(40);
        let (rebalance_tx, _rebalance_rx) = mpsc::unbounded_channel();
        let backend = RdkafkaBackend::with_cancellation(
            &config,
            true,
            rebalance_tx,
            CancellationToken::new(),
        )
        .unwrap();
        // Первый commit A (next_offset = 1) «завис» в blocking-пуле и вернёт Ok(()).
        {
            let mut slot = backend.inflight_commit.lock().await;
            *slot = Some(InflightCommit {
                offsets: vec![("events".to_owned(), 0, 1)],
                handle: tokio::task::spawn_blocking(|| {
                    std::thread::sleep(Duration::from_millis(200));
                    Ok(())
                }),
            });
        }
        let partition = KafkaPartition {
            topic: "events".to_owned(),
            partition: 0,
        };
        let commit_a = KafkaCommitOffset::after_record(partition.clone(), KafkaOffset(0)).unwrap();
        let commit_b = KafkaCommitOffset::after_record(partition, KafkaOffset(1)).unwrap();
        assert!(matches!(
            backend.commit_offsets(&[commit_a]).await,
            Err(KafkaSourceError::Commit(_))
        ));

        // Запрос B отличается от A: нельзя вернуть Ok(()) от A как подтверждение B.
        // Повторяем B (как pipeline при таймауте): пока A занят, B ждёт его завершения;
        // после ~200 мс B реально уходит в native commit к 127.0.0.1:1 и получает
        // собственную ошибку соединения/таймаута, а не Ok(()) завершившегося A.
        let started = std::time::Instant::now();
        let result = loop {
            let res = backend
                .commit_offsets(std::slice::from_ref(&commit_b))
                .await;
            if started.elapsed() >= Duration::from_millis(210) {
                break res;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        };
        assert!(matches!(result, Err(KafkaSourceError::Commit(_))));
        {
            let slot = backend.inflight_commit.lock().await;
            if let Some(active) = slot.as_ref() {
                assert_eq!(active.offsets, vec![("events".to_owned(), 0, 2)]);
            }
        }
        backend.cancel.cancel();
        backend.record_rx.as_ref().unwrap().lock().await.close();
        drop(backend);
    }

    #[tokio::test]
    async fn invalid_tls_ca_and_unreachable_broker_return_errors() {
        let mut config = KafkaRdkafkaConfig::new("127.0.0.1:1", "tls-test", vec!["events".into()]);
        config.session_timeout = Duration::from_millis(200);
        config.security = KafkaSecurityConfig::Ssl {
            ca_pem: Some(
                "-----BEGIN CERTIFICATE-----\nnot-base64\n-----END CERTIFICATE-----".into(),
            ),
        };
        let (rebalance_tx, _rebalance_rx) = mpsc::unbounded_channel();
        assert!(matches!(
            RdkafkaBackend::with_cancellation(
                &config,
                true,
                rebalance_tx,
                CancellationToken::new()
            ),
            Err(KafkaSourceError::Broker(_))
        ));

        // Брокер недоступен: ручной commit возвращает ошибку по таймауту/сети, не зависая навсегда.
        config.security = KafkaSecurityConfig::Plaintext;
        config.commit_timeout = Duration::from_millis(200);
        let (rebalance_tx, _rebalance_rx) = mpsc::unbounded_channel();
        let backend = RdkafkaBackend::with_cancellation(
            &config,
            true,
            rebalance_tx,
            CancellationToken::new(),
        )
        .unwrap();
        backend.subscribe(&["events"]).unwrap();
        let commit = KafkaCommitOffset::after_record(
            KafkaPartition {
                topic: "events".to_owned(),
                partition: 0,
            },
            KafkaOffset(0),
        )
        .unwrap();
        let result =
            tokio::time::timeout(Duration::from_secs(2), backend.commit_offsets(&[commit]))
                .await
                .expect("commit завис при недоступном брокере");
        assert!(matches!(result, Err(KafkaSourceError::Commit(_))));
        drop(backend);
    }

    #[cfg(all(feature = "arrow", feature = "schemas"))]
    #[test]
    fn context_stats_raw_counts_success_and_decode_error() {
        use rdkafka::statistics::{Partition, Statistics, Topic};

        use crate::KafkaPullStats;
        use crate::telemetry::{KafkaMetrics, MetricsCollector};

        let metrics = Arc::new(KafkaMetrics::new(Arc::new(KafkaPullStats::default())));
        let handle = metrics.register_source();
        handle.slot().set_assigned_partitions(1);
        let (rebalance_tx, _rebalance_rx) = mpsc::unbounded_channel();
        let context = RdkafkaContext::new(
            rebalance_tx,
            true,
            CancellationToken::new(),
            Some(handle.clone()),
        );

        context.stats_raw(b"{broken json");
        assert_eq!(metrics.statistics_reports(false), 1);
        assert_eq!(metrics.statistics_reports(true), 0);

        let mut stats = Statistics::default();
        stats.topics.insert(
            "events".to_owned(),
            Topic {
                topic: "events".to_owned(),
                partitions: [(
                    0,
                    Partition {
                        partition: 0,
                        desired: true,
                        unknown: false,
                        fetch_state: "active".to_owned(),
                        consumer_lag: -1,
                        ..Partition::default()
                    },
                )]
                .into_iter()
                .collect(),
                ..Topic::default()
            },
        );
        let encoded = serde_json::to_vec(&stats).unwrap();
        context.stats_raw(&encoded);
        assert_eq!(metrics.statistics_reports(true), 1);
        assert_eq!(metrics.statistics_reports(false), 1);

        let mut out = String::new();
        metrics.collect(&mut out);
        assert!(
            out.contains("rouse_kafka_consumer_lag_unknown_partitions 1\n"),
            "{out}"
        );
        assert!(
            out.contains("rouse_kafka_consumer_lag_records 0\n"),
            "{out}"
        );
        assert!(
            out.contains("rouse_kafka_statistics_total{result=\"success\"} 1\n"),
            "{out}"
        );
        assert!(
            out.contains("rouse_kafka_statistics_total{result=\"decode_error\"} 1\n"),
            "{out}"
        );
    }

    fn local_test_consumer(
        cooperative: bool,
        group_id: &str,
    ) -> (
        Arc<BaseConsumer<RdkafkaContext>>,
        RdkafkaContext,
        mpsc::UnboundedReceiver<ContextRebalance>,
    ) {
        let mut cfg = ClientConfig::new();
        cfg.set("bootstrap.servers", "127.0.0.1:1")
            .set("group.id", group_id)
            .set("enable.auto.commit", "false")
            .set("session.timeout.ms", "15000")
            .set(
                "partition.assignment.strategy",
                if cooperative {
                    "cooperative-sticky"
                } else {
                    "range"
                },
            );
        let (tx, rx) = mpsc::unbounded_channel();
        let context = RdkafkaContext::new(tx, cooperative, CancellationToken::new(), None);
        let consumer: BaseConsumer<RdkafkaContext> =
            BaseConsumer::from_config_and_context(&cfg, context.clone()).unwrap();
        (Arc::new(consumer), context, rx)
    }

    #[test]
    fn rebalance_revoke_unassigns_synchronously_in_callback_both_modes() {
        for cooperative in [true, false] {
            let (consumer, context, mut rx) =
                local_test_consumer(cooperative, &format!("revoke-cb-{cooperative}"));
            let mut tpl = TopicPartitionList::new();
            tpl.add_partition_offset("events", 0, Offset::Invalid)
                .unwrap();
            tpl.add_partition_offset("events", 1, Offset::Invalid)
                .unwrap();
            let assigned = if cooperative {
                consumer.incremental_assign(&tpl)
            } else {
                consumer.assign(&tpl)
            };
            assert!(
                assigned.is_ok(),
                "локальный assign должен пройти: {assigned:?}"
            );
            assert_eq!(consumer.assignment().unwrap().elements().len(), 2);

            context.rebalance(
                &consumer,
                RDKafkaRespErr::RD_KAFKA_RESP_ERR__REVOKE_PARTITIONS,
                &mut tpl.clone(),
            );

            assert!(
                consumer.assignment().unwrap().elements().is_empty(),
                "rebalance callback обязан сразу снять партиции в C (cooperative={cooperative}), \
                 иначе повторный assign продолжит фетч со старой позиции мимо committed offset"
            );
            match rx.try_recv() {
                Ok(ContextRebalance::Revoke(parts)) => assert_eq!(parts.len(), 2),
                other => panic!("ожидался ContextRebalance::Revoke, получено {other:?}"),
            }
        }
    }

    #[test]
    fn rebalance_group_error_unassigns_in_callback_without_losing_liveness() {
        let (consumer, context, mut rx) = local_test_consumer(false, "lost-cb-test");
        let mut tpl = TopicPartitionList::new();
        tpl.add_partition_offset("events", 0, Offset::Invalid)
            .unwrap();
        consumer.assign(&tpl).unwrap();
        assert_eq!(consumer.assignment().unwrap().elements().len(), 1);

        context.rebalance(
            &consumer,
            RDKafkaRespErr::RD_KAFKA_RESP_ERR_UNKNOWN_MEMBER_ID,
            &mut tpl,
        );

        assert!(
            consumer.assignment().unwrap().elements().is_empty(),
            "при ошибочном rebalance локальное назначение в C должно быть снято"
        );
        assert!(matches!(rx.try_recv(), Ok(ContextRebalance::Lost(_))));
        assert!(!context.inner.cancel.is_cancelled());
    }
}
