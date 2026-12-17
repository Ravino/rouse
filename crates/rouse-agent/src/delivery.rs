//! Фоновый цикл доставки батчей из локального Outbox/WAL в ClickHouse.
//!
//! При восстановлении читает Arrow IPC напрямую из WAL и кодирует в `Native`/`RowBinary`
//! без обращения к schema registry (типы ClickHouse сохранены в метаданных Arrow-полей).
//! Повторы временных ошибок и перегрузки выполняются с экспоненциальным backoff и джиттером
//! в рамках исходного маршрута с тем же `insert_deduplication_token`. Постоянные ошибки
//! переводят батч в durable DLQ, а незавершённые при shutdown батчи остаются в WAL.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use bytes::Bytes;
use futures_util::FutureExt;
use rouse_codec::arrow::decode_arrow_ipc;
use rouse_codec::clickhouse::encode_clickhouse_batch;
use rouse_core::{AckStatus, BatchId, BatchMetadata, Compression, PayloadFormat};
use rouse_store::{DlqReason, Outbox, OutboxEntry, ReadLimits};
use rouse_telemetry::{OtelSpan, OtelSpanKind, otel_span};
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;

use crate::egress::{Egress, EgressBatch, EgressError, EgressTarget};
use crate::telemetry::{ChErrorClass, Telemetry};

/// Верхний предел базовой паузы перед повторным чтением Outbox после исчерпания попыток.
/// Ограничивает шторм запросов к недоступному ClickHouse при небольшом `max_attempts`,
/// не задерживая возобновление доставки на десятки секунд после восстановления CH.
const MAX_PENDING_REREAD_BACKOFF: Duration = Duration::from_secs(5);

/// Верхний предел учёта `retry_after` от ClickHouse/Edge в паузе перед повторным чтением Outbox:
/// не даёт некорректному заголовку `Retry-After` надолго остановить цикл доставки.
const MAX_PENDING_REREAD_RETRY_AFTER: Duration = Duration::from_secs(30);

/// Настройки фоновой доставки из Outbox.
#[derive(Debug, Clone)]
pub struct DeliveryConfig {
    /// Лимиты одного чтения из Outbox.
    pub read_limits: ReadLimits,
    /// Максимум одновременно обрабатываемых батчей.
    pub max_concurrency: usize,
    /// Целевой формат ClickHouse (`Native` или `RowBinary`).
    pub output_format: PayloadFormat,
    /// Сжатие тела HTTP-запроса.
    pub compression: Compression,
    /// Максимум попыток на один батч за один цикл доставки (`0` — до успеха или shutdown).
    /// При исчерпании попыток запись остаётся в Outbox и перечитывается после паузы с backoff.
    pub max_attempts: u32,
    /// Начальная задержка экспоненциального backoff.
    pub initial_backoff: Duration,
    /// Верхний предел экспоненциального backoff (до добавления джиттера).
    pub max_backoff: Duration,
    /// Период опроса Outbox в простое.
    pub idle_poll_interval: Duration,
    /// Время ожидания завершения in-flight батчей при shutdown.
    pub shutdown_timeout: Duration,
}

impl Default for DeliveryConfig {
    fn default() -> Self {
        Self {
            read_limits: ReadLimits::default(),
            max_concurrency: 16,
            output_format: PayloadFormat::Native,
            compression: Compression::Zstd { level: 3 },
            max_attempts: 8,
            initial_backoff: Duration::from_millis(100),
            max_backoff: Duration::from_secs(30),
            idle_poll_interval: Duration::from_millis(50),
            shutdown_timeout: Duration::from_secs(10),
        }
    }
}

/// Атомарные счётчики работы цикла доставки.
#[derive(Debug, Default)]
pub struct DeliveryStats {
    delivered: AtomicU64,
    dlq: AtomicU64,
    retries: AtomicU64,
    outbox_errors: AtomicU64,
}

impl DeliveryStats {
    /// Число успешно доставленных батчей.
    pub fn delivered(&self) -> u64 {
        self.delivered.load(Ordering::Relaxed)
    }

    /// Число батчей, переведённых в DLQ.
    pub fn dlq(&self) -> u64 {
        self.dlq.load(Ordering::Relaxed)
    }

    /// Число повторных попыток.
    pub fn retries(&self) -> u64 {
        self.retries.load(Ordering::Relaxed)
    }

    /// Число ошибок фиксации `mark_delivered`/`mark_dlq` в Outbox.
    pub fn outbox_errors(&self) -> u64 {
        self.outbox_errors.load(Ordering::Relaxed)
    }
}

/// Итог обработки одной записи Outbox в фоновой задаче.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum EntryCompletion {
    Delivered,
    Dlq,
    Cancelled,
    /// Запись осталась Pending в Outbox: исчерпаны попытки на временной ошибке/backpressure
    /// либо недоступен маршрут исходного поколения. Требует отката курсора и повторного чтения.
    Pending {
        /// Рекомендованная задержка из последней ошибки backpressure, если она была.
        retry_after: Option<Duration>,
    },
    /// Сбой `mark_delivered`/`mark_dlq`: запись нужно перечитать из Outbox с её позиции.
    OutboxRetry,
    /// Outbox остановлен.
    Stopped,
}

/// Решение о повторе попытки внутри [`deliver_entry`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RetryDecision {
    Continue,
    Exhausted,
    Cancelled,
}

/// Состояние отложенного повторного чтения батчей, оставшихся `Pending` в Outbox.
#[derive(Debug, Default)]
struct PendingReread {
    /// Зависшие неподтверждённые батчи и `retry_after` их последней ошибки.
    stranded: HashMap<BatchId, Option<Duration>>,
    /// Требуется пауза перед следующим чтением Outbox после отката курсора.
    backoff_needed: bool,
    /// Номер подряд идущего цикла повторного чтения без прогресса по зависшим записям.
    round: u32,
}

impl PendingReread {
    /// Рассчитывает паузу перед повторным чтением с учётом роста циклов и `retry_after` зависших батчей.
    fn next_delay(&mut self, initial: Duration, max: Duration) -> Duration {
        let delay = backoff_with_jitter(self.round, initial, max.min(MAX_PENDING_REREAD_BACKOFF));
        self.round = self.round.saturating_add(1);
        self.backoff_needed = false;
        let retry_after = self
            .stranded
            .values()
            .flatten()
            .copied()
            .max()
            .map(|ra| ra.min(MAX_PENDING_REREAD_RETRY_AFTER));
        retry_after.map_or(delay, |ra| ra.max(delay))
    }
}

fn on_task_finished(
    cursor: &mut rouse_store::OutboxCursor,
    pending_ids: &mut HashSet<BatchId>,
    active: &mut usize,
    reread: &mut PendingReread,
    res: Option<Result<(BatchId, u64, EntryCompletion), tokio::task::JoinError>>,
) -> bool {
    *active = active.saturating_sub(1);
    if let Some(Ok((batch_id, sequence, completion))) = res {
        pending_ids.remove(&batch_id);
        match completion {
            EntryCompletion::Stopped => return true,
            EntryCompletion::OutboxRetry => {
                cursor.from_sequence = cursor.from_sequence.min(sequence);
            }
            EntryCompletion::Pending { retry_after } => {
                // Батч остался неподтверждённым в Outbox: возвращаем курсор к его позиции,
                // чтобы без рестарта процесса перечитать запись после паузы с backoff.
                cursor.from_sequence = cursor.from_sequence.min(sequence);
                reread.stranded.insert(batch_id, retry_after);
                reread.backoff_needed = true;
            }
            EntryCompletion::Delivered | EntryCompletion::Dlq => {
                // Успехи других маршрутов не сбрасывают backoff, пока есть зависшие записи.
                reread.stranded.remove(&batch_id);
                if reread.stranded.is_empty() {
                    reread.round = 0;
                }
            }
            EntryCompletion::Cancelled => {}
        }
    }
    false
}

/// Фоновый цикл доставки из [`Outbox`] через [`Egress`].
pub struct DeliveryLoop<O, E> {
    outbox: Arc<O>,
    egress: Arc<E>,
    router: Option<Arc<crate::router::Router>>,
    config: DeliveryConfig,
    cancel: CancellationToken,
    stats: Arc<DeliveryStats>,
    telemetry: Option<Telemetry>,
}

impl<O, E> DeliveryLoop<O, E>
where
    O: Outbox + 'static,
    E: Egress + 'static,
{
    /// Создаёт цикл доставки с внешним токеном отмены для graceful shutdown.
    pub fn new(
        outbox: Arc<O>,
        egress: Arc<E>,
        config: DeliveryConfig,
        cancel: CancellationToken,
    ) -> Result<Self, EgressError> {
        if config.max_concurrency == 0 {
            return Err(EgressError::Config(
                "delivery max_concurrency должен быть больше нуля".into(),
            ));
        }
        if !matches!(
            config.output_format,
            PayloadFormat::Native | PayloadFormat::RowBinary
        ) {
            return Err(EgressError::Config(format!(
                "delivery output_format должен быть Native или RowBinary, получен {:?}",
                config.output_format
            )));
        }
        Ok(Self {
            outbox,
            egress,
            router: None,
            config,
            cancel,
            stats: Arc::new(DeliveryStats::default()),
            telemetry: None,
        })
    }

    /// Подключает общий Prometheus-реестр метрик к циклу доставки.
    pub fn with_telemetry(mut self, telemetry: Telemetry) -> Self {
        self.telemetry = Some(telemetry);
        self
    }

    /// Токен отмены цикла доставки.
    pub fn cancellation_token(&self) -> CancellationToken {
        self.cancel.clone()
    }

    /// Счётчики доставки, DLQ и повторов.
    pub fn stats(&self) -> Arc<DeliveryStats> {
        self.stats.clone()
    }

    /// Запускает цикл до отмены или остановки Outbox и дожидается завершения in-flight задач.
    pub async fn run(self) {
        let mut cursor = rouse_store::OutboxCursor::default();
        let mut pending_ids: HashSet<BatchId> = HashSet::new();
        let mut tasks = JoinSet::new();
        let mut active = 0usize;
        let mut reread = PendingReread::default();

        loop {
            let mut outbox_stopped = false;
            while let Some(res) = tasks.try_join_next() {
                if on_task_finished(
                    &mut cursor,
                    &mut pending_ids,
                    &mut active,
                    &mut reread,
                    Some(res),
                ) {
                    outbox_stopped = true;
                }
            }

            if outbox_stopped || self.cancel.is_cancelled() {
                break;
            }

            if active >= self.config.max_concurrency {
                tokio::select! {
                    _ = self.cancel.cancelled() => break,
                    res = tasks.join_next() => {
                        if on_task_finished(
                            &mut cursor,
                            &mut pending_ids,
                            &mut active,
                            &mut reread,
                            res,
                        ) {
                            break;
                        }
                    }
                }
                continue;
            }

            if reread.backoff_needed {
                // Пауза перед повторным чтением после исчерпания попыток защищает от busy-loop,
                // а отмена через `cancel` прерывает ожидание немедленно.
                let delay = reread.next_delay(self.config.initial_backoff, self.config.max_backoff);
                tokio::select! {
                    _ = self.cancel.cancelled() => break,
                    _ = tokio::time::sleep(delay) => {}
                }
            }

            // Читаем не больше записей, чем свободных слотов параллелизма: курсор продвигается
            // только для реально запущенных задач, поэтому лишние записи не теряются.
            let free_slots = self.config.max_concurrency - active;
            let read_limits = ReadLimits {
                max_entries: free_slots.min(self.config.read_limits.max_entries),
                ..self.config.read_limits
            };
            let read_res = tokio::select! {
                _ = self.cancel.cancelled() => break,
                res = self.outbox.read(cursor, read_limits) => res,
            };
            let entries = match read_res {
                Ok(entries) => entries,
                Err(rouse_store::OutboxError::Stopped) => break,
                Err(_) => {
                    tokio::select! {
                        _ = self.cancel.cancelled() => break,
                        _ = tokio::time::sleep(self.config.idle_poll_interval) => {}
                    }
                    continue;
                }
            };

            if entries.is_empty() {
                if active == 0 {
                    tokio::select! {
                        _ = self.cancel.cancelled() => break,
                        _ = tokio::time::sleep(self.config.idle_poll_interval) => {}
                    }
                } else {
                    tokio::select! {
                        _ = self.cancel.cancelled() => break,
                        res = tasks.join_next() => {
                            if on_task_finished(
                                &mut cursor,
                                &mut pending_ids,
                                &mut active,
                                &mut reread,
                                res,
                            ) {
                                break;
                            }
                        }
                    }
                }
                continue;
            }

            let mut spawned = 0usize;
            for entry in entries {
                let batch_id = entry.metadata.batch_id;
                let sequence = entry.sequence;
                if !pending_ids.insert(batch_id) {
                    // Уже обрабатывается in-flight задачей: безопасно пропускаем до её завершения.
                    cursor.from_sequence = sequence.saturating_add(1);
                    continue;
                }
                cursor.from_sequence = sequence.saturating_add(1);
                active += 1;
                spawned += 1;
                let outbox = self.outbox.clone();
                let egress = self.egress.clone();
                let config = self.config.clone();
                let cancel = self.cancel.clone();
                let stats = self.stats.clone();
                let router = self.router.clone();
                let telemetry = self.telemetry.clone();
                tasks.spawn(async move {
                    let observers = DeliveryObservers {
                        stats: &stats,
                        telemetry: telemetry.as_ref(),
                    };
                    let completion = match std::panic::AssertUnwindSafe(deliver_entry(
                        &*outbox,
                        &*egress,
                        router.as_ref(),
                        entry,
                        &config,
                        &cancel,
                        observers,
                    ))
                    .catch_unwind()
                    .await
                    {
                        Ok(completion) => completion,
                        Err(_) => {
                            tracing::error!(
                                %batch_id,
                                sequence,
                                "паника задачи доставки, батч переводится в DLQ"
                            );
                            if let Some(t) = &telemetry {
                                t.inc_delivery_decode_error();
                            }
                            complete_dlq(
                                &*outbox,
                                batch_id,
                                DlqReason {
                                    category: "wal_decode".to_owned(),
                                    http_status: None,
                                    clickhouse_code: None,
                                    message:
                                        "паника внутри задачи декодирования или кодирования батча"
                                            .to_owned(),
                                },
                                &config,
                                &cancel,
                                observers,
                            )
                            .await
                        }
                    };
                    (batch_id, sequence, completion)
                });
            }
            if spawned == 0 && active > 0 {
                tokio::select! {
                    _ = self.cancel.cancelled() => break,
                    res = tasks.join_next() => {
                        if on_task_finished(
                            &mut cursor,
                            &mut pending_ids,
                            &mut active,
                            &mut reread,
                            res,
                        ) {
                            break;
                        }
                    }
                }
            }
        }

        // Graceful shutdown: даём уже отправляемым батчам завершиться или зафиксировать DLQ.
        let drain = async {
            while active > 0 {
                if tasks.join_next().await.is_none() {
                    break;
                }
                active -= 1;
            }
        };
        if tokio::time::timeout(self.config.shutdown_timeout, drain)
            .await
            .is_err()
        {
            tasks.abort_all();
            while tasks.join_next().await.is_some() {}
        }
    }
}

impl<O> DeliveryLoop<O, crate::router::RouterEgress>
where
    O: Outbox + 'static,
{
    /// Создаёт цикл доставки с маршрутизацией по активному `RouteSnapshot`.
    ///
    /// Пул и shard-ключ из Arrow-колонок фиксируются один раз на батч до перекодирования,
    /// поэтому повторные попытки не меняют выбранный pool/shard при горячем reload.
    pub fn new_with_router(
        outbox: Arc<O>,
        router: Arc<crate::router::Router>,
        config: DeliveryConfig,
        cancel: CancellationToken,
    ) -> Result<Self, EgressError> {
        let egress = Arc::new(crate::router::RouterEgress::new(Arc::clone(&router)));
        let mut loop_ = Self::new(outbox, egress, config, cancel)?;
        loop_.router = Some(router);
        Ok(loop_)
    }
}

/// Наблюдатели исходов доставки (счётчики `DeliveryStats` и Prometheus-метрики).
#[derive(Clone, Copy)]
struct DeliveryObservers<'a> {
    stats: &'a DeliveryStats,
    telemetry: Option<&'a Telemetry>,
}

async fn deliver_entry<O: Outbox + ?Sized, E: Egress + ?Sized>(
    outbox: &O,
    egress: &E,
    router: Option<&Arc<crate::router::Router>>,
    entry: OutboxEntry,
    config: &DeliveryConfig,
    cancel: &CancellationToken,
    observers: DeliveryObservers<'_>,
) -> EntryCompletion {
    // После Outbox.read родителем служит сохранённый в WAL контекст `wal_append`;
    // для legacy-записей v1 без контекста создаётся новый root.
    #[cfg(feature = "otel")]
    let parent = entry.trace_context.as_ref();
    #[cfg(not(feature = "otel"))]
    let parent: Option<&rouse_core::TraceContext> = None;
    let delivery = otel_span!(OtelSpanKind::Internal, "rouse.delivery", parent);
    if delivery.is_active() {
        delivery.set_string("rouse.batch_id", entry.metadata.batch_id.to_string());
        delivery.set_str("rouse.stream", &entry.metadata.stream);
        delivery.set_u64("rouse.sequence", entry.sequence);
    }

    let DeliveryObservers { telemetry, .. } = observers;
    let batch_id = entry.metadata.batch_id;
    let route = if let Some(router) = router {
        match router.resolve_batch(&entry.metadata, &entry.payload) {
            Ok(route) => {
                if delivery.is_active() {
                    delivery.set_str("rouse.pool", &route.pool_id);
                }
                Some(route)
            }
            Err(err @ crate::router::RouterError::RouteSnapshotUnavailable { .. }) => {
                tracing::warn!(
                    batch_id = %batch_id,
                    error = %err,
                    "маршрут исходного поколения недоступен; батч оставлен в Outbox Pending"
                );
                return EntryCompletion::Pending { retry_after: None };
            }
            Err(err) => {
                return complete_dlq(
                    outbox,
                    batch_id,
                    err.into_dlq_reason(),
                    config,
                    cancel,
                    observers,
                )
                .await;
            }
        }
    } else {
        None
    };
    let delivery_ctx = delivery.context();
    let (payload, metadata) =
        match prepare_payload(&entry, config.output_format, delivery_ctx.as_ref()) {
            Ok(prepared) => prepared,
            Err(reason) => {
                delivery.set_error("payload_prepare");
                if matches!(reason.category.as_str(), "wal_decode" | "clickhouse_encode")
                    && let Some(t) = telemetry
                {
                    t.inc_delivery_decode_error();
                }
                return complete_dlq(outbox, batch_id, reason, config, cancel, observers).await;
            }
        };
    let mut metadata = metadata;
    metadata.compression = route
        .as_ref()
        .map_or(config.compression, crate::router::RouteHandle::compression);
    if metadata.row_count == 0 {
        // Пустой INSERT в Native ClickHouse 25.8 отклоняет с Code 62 (Empty query).
        // Валидный 0-строчный батч уже проверен `prepare_payload`, подтверждаем сразу.
        return complete_delivered(outbox, batch_id, config, cancel, observers).await;
    }

    let mut attempt = 0u32;
    loop {
        if cancel.is_cancelled() {
            return EntryCompletion::Cancelled;
        }
        let batch = EgressBatch::new(
            metadata.clone(),
            payload.clone(),
            attempt,
            EgressTarget::DirectHttp,
        );
        #[cfg(feature = "otel")]
        let batch = batch.with_trace(
            delivery_ctx.clone(),
            route.as_ref().map(|route| route.pool_id.clone()),
        );
        let attempt_started = std::time::Instant::now();
        let send_result = match (&router, &route) {
            (Some(router), Some(route)) => router.send(route, batch).await,
            _ => egress.send(batch).await,
        };
        if let Some(t) = telemetry {
            t.observe_delivery_attempt(attempt_started.elapsed());
        }
        match send_result {
            Ok(ack) => match ack.status {
                AckStatus::Delivered => {
                    return complete_delivered(outbox, batch_id, config, cancel, observers).await;
                }
                AckStatus::Permanent => {
                    delivery.set_error("permanent_ack");
                    if let Some(t) = telemetry {
                        t.inc_delivery_ch_error(ChErrorClass::Permanent);
                    }
                    let reason = DlqReason::clickhouse_permanent(
                        ack.http_status,
                        ack.clickhouse_code,
                        ack.message,
                    );
                    return complete_dlq(outbox, batch_id, reason, config, cancel, observers).await;
                }
                AckStatus::Cancelled => return EntryCompletion::Cancelled,
                AckStatus::Retryable => {
                    if let Some(t) = telemetry {
                        t.inc_delivery_ch_error(ChErrorClass::Transient);
                    }
                    match retry_or_stop(
                        attempt,
                        config,
                        cancel,
                        observers,
                        None,
                        &delivery,
                        "retryable_ack",
                    )
                    .await
                    {
                        RetryDecision::Continue => {}
                        RetryDecision::Cancelled => return EntryCompletion::Cancelled,
                        RetryDecision::Exhausted => {
                            return EntryCompletion::Pending { retry_after: None };
                        }
                    }
                }
            },
            Err(EgressError::Permanent {
                http_status,
                code,
                message,
            }) => {
                delivery.set_error("permanent");
                if let Some(t) = telemetry {
                    t.inc_delivery_ch_error(ChErrorClass::Permanent);
                }
                let reason = DlqReason::clickhouse_permanent(http_status, code, message);
                return complete_dlq(outbox, batch_id, reason, config, cancel, observers).await;
            }
            Err(EgressError::Config(message)) => {
                delivery.set_error("config");
                let reason = DlqReason {
                    category: "egress_config".to_owned(),
                    http_status: None,
                    clickhouse_code: None,
                    message,
                };
                return complete_dlq(outbox, batch_id, reason, config, cancel, observers).await;
            }
            Err(EgressError::Cancelled) => return EntryCompletion::Cancelled,
            Err(err @ (EgressError::Backpressure { .. } | EgressError::Transient(_))) => {
                let error_type = err.error_type();
                let retry_after = match &err {
                    EgressError::Backpressure { retry_after, .. } => {
                        if let Some(t) = telemetry {
                            t.inc_delivery_ch_error(ChErrorClass::Backpressure);
                        }
                        Some(*retry_after)
                    }
                    EgressError::Transient(_) => {
                        if let Some(t) = telemetry {
                            t.inc_delivery_ch_error(ChErrorClass::Transient);
                        }
                        None
                    }
                    _ => None,
                };
                match retry_or_stop(
                    attempt,
                    config,
                    cancel,
                    observers,
                    retry_after,
                    &delivery,
                    error_type,
                )
                .await
                {
                    RetryDecision::Continue => {}
                    RetryDecision::Cancelled => return EntryCompletion::Cancelled,
                    RetryDecision::Exhausted => return EntryCompletion::Pending { retry_after },
                }
            }
        }
        attempt = attempt.saturating_add(1);
    }
}

async fn complete_delivered<O: Outbox + ?Sized>(
    outbox: &O,
    batch_id: BatchId,
    config: &DeliveryConfig,
    cancel: &CancellationToken,
    observers: DeliveryObservers<'_>,
) -> EntryCompletion {
    let DeliveryObservers { stats, telemetry } = observers;
    match outbox.mark_delivered(batch_id).await {
        Ok(()) => {
            stats.delivered.fetch_add(1, Ordering::Relaxed);
            if let Some(t) = telemetry {
                t.inc_delivery_delivered();
            }
            EntryCompletion::Delivered
        }
        Err(rouse_store::OutboxError::Stopped) => EntryCompletion::Stopped,
        Err(_) => {
            stats.outbox_errors.fetch_add(1, Ordering::Relaxed);
            if let Some(t) = telemetry {
                t.inc_delivery_outbox_error();
            }
            wait_after_outbox_error(config, cancel).await
        }
    }
}

async fn complete_dlq<O: Outbox + ?Sized>(
    outbox: &O,
    batch_id: BatchId,
    reason: DlqReason,
    config: &DeliveryConfig,
    cancel: &CancellationToken,
    observers: DeliveryObservers<'_>,
) -> EntryCompletion {
    let DeliveryObservers { stats, telemetry } = observers;
    match outbox.mark_dlq(batch_id, reason).await {
        Ok(()) => {
            stats.dlq.fetch_add(1, Ordering::Relaxed);
            if let Some(t) = telemetry {
                t.inc_delivery_dlq();
            }
            EntryCompletion::Dlq
        }
        Err(rouse_store::OutboxError::Stopped) => EntryCompletion::Stopped,
        Err(_) => {
            stats.outbox_errors.fetch_add(1, Ordering::Relaxed);
            if let Some(t) = telemetry {
                t.inc_delivery_outbox_error();
            }
            wait_after_outbox_error(config, cancel).await
        }
    }
}

async fn wait_after_outbox_error(
    config: &DeliveryConfig,
    cancel: &CancellationToken,
) -> EntryCompletion {
    let delay = backoff_with_jitter(0, config.initial_backoff, config.max_backoff);
    tokio::select! {
        _ = cancel.cancelled() => EntryCompletion::Cancelled,
        _ = tokio::time::sleep(delay) => EntryCompletion::OutboxRetry,
    }
}

async fn retry_or_stop(
    attempt: u32,
    config: &DeliveryConfig,
    cancel: &CancellationToken,
    observers: DeliveryObservers<'_>,
    retry_after: Option<Duration>,
    delivery: &OtelSpan,
    error_type: &'static str,
) -> RetryDecision {
    let DeliveryObservers { stats, telemetry } = observers;
    if config.max_attempts > 0 && attempt.saturating_add(1) >= config.max_attempts {
        return RetryDecision::Exhausted;
    }
    stats.retries.fetch_add(1, Ordering::Relaxed);
    if let Some(t) = telemetry {
        t.inc_delivery_retry();
    }
    let exp = backoff_with_jitter(attempt, config.initial_backoff, config.max_backoff);
    let delay = retry_after.map_or(exp, |ra| ra.max(exp));
    #[cfg(not(feature = "otel"))]
    let _ = (delivery, error_type);
    #[cfg(feature = "otel")]
    if delivery.is_active() {
        let _guard = delivery.enter();
        tracing::event!(
            name: "retry_scheduled",
            target: "rouse",
            tracing::Level::INFO,
            {
                "rouse.attempt" = u64::from(attempt),
                "retry_delay_ms" = u64::try_from(delay.as_millis()).unwrap_or(u64::MAX),
                "error.type" = error_type,
            }
        );
    }
    tokio::select! {
        _ = cancel.cancelled() => RetryDecision::Cancelled,
        _ = tokio::time::sleep(delay) => RetryDecision::Continue,
    }
}

fn backoff_with_jitter(attempt: u32, initial: Duration, max: Duration) -> Duration {
    let shift = attempt.min(20);
    let base_ms = initial
        .as_millis()
        .saturating_mul(1u128 << shift)
        .min(max.as_millis().max(1));
    // Детерминированный по батчу/времени джиттер в диапазоне [0.5, 1.5) без лишнего мьютекса.
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0u128, |d| u128::from(d.subsec_nanos()));
    let factor_permille = 500 + (nanos.wrapping_mul(2654435761) % 1000) as u64;
    Duration::from_millis((base_ms as u64).saturating_mul(factor_permille) / 1000)
}

fn prepare_payload(
    entry: &OutboxEntry,
    target_format: PayloadFormat,
    parent: Option<&rouse_core::TraceContext>,
) -> Result<(Bytes, BatchMetadata), DlqReason> {
    let encode = otel_span!(OtelSpanKind::Internal, "rouse.delivery.encode", parent);
    encode.set_str(
        "rouse.format",
        crate::ingress::payload_format_name(target_format),
    );
    let mut metadata = entry.metadata.clone();
    if metadata.format == target_format {
        metadata.uncompressed_bytes = entry.payload.len() as u64;
        if encode.is_active() {
            encode.set_u64("rouse.row_count", metadata.row_count);
        }
        return Ok((entry.payload.clone(), metadata));
    }
    if metadata.format != PayloadFormat::ArrowIpc {
        encode.set_error("unsupported_format");
        return Err(DlqReason {
            category: "unsupported_format".to_owned(),
            http_status: None,
            clickhouse_code: None,
            message: format!(
                "формат {:?} не поддерживается для доставки в ClickHouse",
                metadata.format
            ),
        });
    }
    let batch = decode_arrow_ipc(&entry.payload).map_err(|err| {
        encode.set_error("wal_decode");
        DlqReason {
            category: "wal_decode".to_owned(),
            http_status: None,
            clickhouse_code: None,
            message: format!("не удалось декодировать Arrow IPC из WAL: {err}"),
        }
    })?;
    let encoded =
        encode_clickhouse_batch(&batch, target_format, Compression::None).map_err(|err| {
            encode.set_error("clickhouse_encode");
            DlqReason {
                category: "clickhouse_encode".to_owned(),
                http_status: None,
                clickhouse_code: None,
                message: format!("не удалось закодировать батч в ClickHouse: {err}"),
            }
        })?;
    metadata.format = target_format;
    metadata.row_count = encoded.rows;
    metadata.uncompressed_bytes = encoded.uncompressed_len as u64;
    if encode.is_active() {
        encode.set_u64("rouse.row_count", metadata.row_count);
    }
    Ok((encoded.body, metadata))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::egress::Egress;
    use rouse_codec::arrow::{arrow_schema_for, encode_arrow_ipc};
    use rouse_core::{BatchId, BundleHash, Generation, RouteTarget, SchemaId};
    use rouse_store::{Durability, InMemoryOutbox, NewOutboxEntry};
    use std::sync::Mutex;

    fn sample_arrow_ipc() -> Bytes {
        let def = rouse_core::SchemaDefinition {
            id: SchemaId(1),
            generation: Generation::INITIAL,
            format: rouse_core::SchemaFormat::JsonSchema,
            subject: "s".into(),
            version: 1,
            definition: "{}".into(),
            columns: vec![rouse_core::ColumnMapping {
                source_path: "id".into(),
                ch_column: "id".into(),
                ch_type: "LowCardinality(String)".into(),
                nullable: false,
            }],
        };
        let schema = arrow_schema_for(&def).unwrap();
        let col = arrow_array::StringArray::from(vec!["a"]);
        let batch =
            arrow_array::RecordBatch::try_new(schema, vec![std::sync::Arc::new(col)]).unwrap();
        encode_arrow_ipc(&batch).unwrap()
    }

    fn meta(batch_id: BatchId) -> BatchMetadata {
        BatchMetadata {
            batch_id,
            bundle_hash: BundleHash::ZERO,
            schema_id: SchemaId(1),
            schema_generation: Generation::INITIAL,
            route_generation: Generation::INITIAL,
            stream: "db.t".into(),
            target: RouteTarget::DefaultPool,
            format: PayloadFormat::ArrowIpc,
            compression: Compression::None,
            row_count: 1,
            uncompressed_bytes: 0,
            created_at_unix_ms: 1,
            pinned_route: None,
        }
    }

    #[derive(Default)]
    struct MockEgress {
        calls: Mutex<Vec<(BatchId, String, String, u32)>>,
        fail_times: AtomicU64,
        permanent: std::sync::atomic::AtomicBool,
    }

    impl Egress for MockEgress {
        async fn send(&self, batch: EgressBatch) -> Result<rouse_core::DeliveryAck, EgressError> {
            let n = self.fail_times.load(Ordering::Relaxed);
            if self.permanent.load(Ordering::Relaxed) {
                return Err(EgressError::Permanent {
                    http_status: Some(404),
                    code: Some(60),
                    message: "unknown table".into(),
                });
            }
            if n > 0 {
                self.fail_times.fetch_sub(1, Ordering::Relaxed);
                return Err(EgressError::Transient("temporary".into()));
            }
            self.calls.lock().unwrap().push((
                batch.metadata.batch_id,
                batch.dedup_token,
                batch.query_id,
                batch.attempt,
            ));
            Ok(rouse_core::DeliveryAck::delivered(
                batch.metadata.batch_id,
                1,
            ))
        }
    }

    #[tokio::test]
    async fn delivers_arrow_ipc_from_wal_without_registry_and_retries() {
        let outbox = Arc::new(InMemoryOutbox::new(1 << 20));
        let egress = Arc::new(MockEgress::default());
        let id = BatchId::new();
        outbox
            .append(NewOutboxEntry {
                metadata: meta(id),
                payload: sample_arrow_ipc(),
                durability: Durability::Relaxed,
                table_quota: rouse_store::TableQuota::default(),
                #[cfg(feature = "otel")]
                trace_context: None,
            })
            .await
            .unwrap();
        egress.fail_times.store(2, Ordering::Relaxed);
        let cancel = CancellationToken::new();
        let loop_ = DeliveryLoop::new(
            outbox.clone(),
            egress.clone(),
            DeliveryConfig {
                initial_backoff: Duration::from_millis(1),
                idle_poll_interval: Duration::from_millis(5),
                ..Default::default()
            },
            cancel.clone(),
        )
        .unwrap();
        let stats = loop_.stats();
        let handle = tokio::spawn(loop_.run());
        for _ in 0..100 {
            if stats.delivered() == 1 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        cancel.cancel();
        handle.await.unwrap();
        assert_eq!(stats.delivered(), 1);
        assert_eq!(stats.retries(), 2);
        assert_eq!(outbox.checkpoint().await.unwrap().pending_count, 0);
        let calls = egress.calls.lock().unwrap();
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0].0, id);
        assert_eq!(calls[0].1, id.dedup_token());
    }

    #[tokio::test]
    async fn permanent_error_moves_batch_to_dlq() {
        let outbox = Arc::new(InMemoryOutbox::new(1 << 20));
        let egress = Arc::new(MockEgress::default());
        egress.permanent.store(true, Ordering::Relaxed);
        let id = BatchId::new();
        outbox
            .append(NewOutboxEntry {
                metadata: meta(id),
                payload: sample_arrow_ipc(),
                durability: Durability::Relaxed,
                table_quota: rouse_store::TableQuota::default(),
                #[cfg(feature = "otel")]
                trace_context: None,
            })
            .await
            .unwrap();
        let cancel = CancellationToken::new();
        let loop_ = DeliveryLoop::new(
            outbox.clone(),
            egress,
            DeliveryConfig {
                idle_poll_interval: Duration::from_millis(5),
                ..Default::default()
            },
            cancel.clone(),
        )
        .unwrap();
        let stats = loop_.stats();
        let handle = tokio::spawn(loop_.run());
        for _ in 0..100 {
            if stats.dlq() == 1 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        cancel.cancel();
        handle.await.unwrap();
        assert_eq!(stats.dlq(), 1);
        let cp = outbox.checkpoint().await.unwrap();
        assert_eq!(cp.dlq_count, 1);
        assert_eq!(cp.pending_count, 0);
    }

    struct PanicEgress;

    impl Egress for PanicEgress {
        async fn send(&self, _batch: EgressBatch) -> Result<rouse_core::DeliveryAck, EgressError> {
            panic!("injected egress panic");
        }
    }

    #[tokio::test]
    async fn panicking_task_moves_batch_to_dlq_without_stranding_pending() {
        let outbox = Arc::new(InMemoryOutbox::new(1 << 20));
        let id = BatchId::new();
        outbox
            .append(NewOutboxEntry {
                metadata: meta(id),
                payload: sample_arrow_ipc(),
                durability: Durability::Relaxed,
                table_quota: rouse_store::TableQuota::default(),
                #[cfg(feature = "otel")]
                trace_context: None,
            })
            .await
            .unwrap();
        let cancel = CancellationToken::new();
        let loop_ = DeliveryLoop::new(
            outbox.clone(),
            Arc::new(PanicEgress),
            DeliveryConfig {
                idle_poll_interval: Duration::from_millis(5),
                ..Default::default()
            },
            cancel.clone(),
        )
        .unwrap();
        let stats = loop_.stats();
        let handle = tokio::spawn(loop_.run());
        for _ in 0..100 {
            if stats.dlq() == 1 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        cancel.cancel();
        handle.await.unwrap();
        assert_eq!(stats.dlq(), 1);
        assert_eq!(stats.delivered(), 0);
        let cp = outbox.checkpoint().await.unwrap();
        assert_eq!(cp.dlq_count, 1);
        assert_eq!(cp.pending_count, 0);
    }

    #[tokio::test]
    async fn zero_row_batch_is_delivered_without_egress_call() {
        let outbox = Arc::new(InMemoryOutbox::new(1 << 20));
        let def = rouse_core::SchemaDefinition {
            id: SchemaId(1),
            generation: Generation::INITIAL,
            format: rouse_core::SchemaFormat::JsonSchema,
            subject: "s".into(),
            version: 1,
            definition: "{}".into(),
            columns: vec![rouse_core::ColumnMapping {
                source_path: "id".into(),
                ch_column: "id".into(),
                ch_type: "LowCardinality(String)".into(),
                nullable: false,
            }],
        };
        let schema = arrow_schema_for(&def).unwrap();
        let col = arrow_array::StringArray::from(Vec::<&str>::new());
        let batch =
            arrow_array::RecordBatch::try_new(schema, vec![std::sync::Arc::new(col)]).unwrap();
        assert_eq!(batch.num_rows(), 0);
        let id = BatchId::new();
        let mut metadata = meta(id);
        metadata.row_count = 0;
        outbox
            .append(NewOutboxEntry {
                metadata,
                payload: encode_arrow_ipc(&batch).unwrap(),
                durability: Durability::Relaxed,
                table_quota: rouse_store::TableQuota::default(),
                #[cfg(feature = "otel")]
                trace_context: None,
            })
            .await
            .unwrap();
        let egress = Arc::new(MockEgress::default());
        let cancel = CancellationToken::new();
        let loop_ = DeliveryLoop::new(
            outbox.clone(),
            egress.clone(),
            DeliveryConfig {
                idle_poll_interval: Duration::from_millis(5),
                ..Default::default()
            },
            cancel.clone(),
        )
        .unwrap();
        let stats = loop_.stats();
        let handle = tokio::spawn(loop_.run());
        for _ in 0..100 {
            if stats.delivered() == 1 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        cancel.cancel();
        handle.await.unwrap();
        assert_eq!(stats.delivered(), 1);
        assert_eq!(stats.dlq(), 0);
        assert!(egress.calls.lock().unwrap().is_empty());
        assert_eq!(outbox.checkpoint().await.unwrap().pending_count, 0);
    }

    #[tokio::test]
    async fn multiple_batches_all_delivered_with_max_concurrency_one() {
        let outbox = Arc::new(InMemoryOutbox::new(1 << 20));
        let egress = Arc::new(MockEgress::default());
        let mut ids = Vec::new();
        for _ in 0..6 {
            let id = BatchId::new();
            ids.push(id);
            outbox
                .append(NewOutboxEntry {
                    metadata: meta(id),
                    payload: sample_arrow_ipc(),
                    durability: Durability::Relaxed,
                    table_quota: rouse_store::TableQuota::default(),
                    #[cfg(feature = "otel")]
                    trace_context: None,
                })
                .await
                .unwrap();
        }
        let cancel = CancellationToken::new();
        let loop_ = DeliveryLoop::new(
            outbox.clone(),
            egress.clone(),
            DeliveryConfig {
                max_concurrency: 1,
                read_limits: ReadLimits {
                    max_entries: 16,
                    max_bytes: 1 << 20,
                },
                idle_poll_interval: Duration::from_millis(5),
                ..Default::default()
            },
            cancel.clone(),
        )
        .unwrap();
        let stats = loop_.stats();
        let handle = tokio::spawn(loop_.run());
        for _ in 0..200 {
            if stats.delivered() == 6 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        cancel.cancel();
        handle.await.unwrap();
        assert_eq!(stats.delivered(), 6);
        assert_eq!(outbox.checkpoint().await.unwrap().pending_count, 0);
        let calls = egress.calls.lock().unwrap();
        let delivered_ids: HashSet<BatchId> = calls.iter().map(|c| c.0).collect();
        assert_eq!(delivered_ids, ids.into_iter().collect::<HashSet<_>>());
    }

    struct FlakyOutbox<O> {
        inner: O,
        fail_delivered: AtomicU64,
        fail_dlq: AtomicU64,
    }

    impl<O: Outbox> Outbox for FlakyOutbox<O> {
        async fn append(
            &self,
            entry: NewOutboxEntry,
        ) -> Result<rouse_store::OutboxAck, rouse_store::OutboxError> {
            self.inner.append(entry).await
        }

        async fn read(
            &self,
            cursor: rouse_store::OutboxCursor,
            limits: ReadLimits,
        ) -> Result<Vec<OutboxEntry>, rouse_store::OutboxError> {
            self.inner.read(cursor, limits).await
        }

        async fn mark_delivered(&self, batch_id: BatchId) -> Result<(), rouse_store::OutboxError> {
            let n = self.fail_delivered.load(Ordering::Relaxed);
            if n > 0 {
                self.fail_delivered.fetch_sub(1, Ordering::Relaxed);
                return Err(rouse_store::OutboxError::Codec("injected failure".into()));
            }
            self.inner.mark_delivered(batch_id).await
        }

        async fn mark_dlq(
            &self,
            batch_id: BatchId,
            reason: DlqReason,
        ) -> Result<(), rouse_store::OutboxError> {
            let n = self.fail_dlq.load(Ordering::Relaxed);
            if n > 0 {
                self.fail_dlq.fetch_sub(1, Ordering::Relaxed);
                return Err(rouse_store::OutboxError::Codec("injected failure".into()));
            }
            self.inner.mark_dlq(batch_id, reason).await
        }

        async fn checkpoint(&self) -> Result<rouse_store::Checkpoint, rouse_store::OutboxError> {
            self.inner.checkpoint().await
        }

        async fn recover(&self) -> Result<rouse_store::RecoveryState, rouse_store::OutboxError> {
            self.inner.recover().await
        }
    }

    #[tokio::test]
    async fn mark_delivered_failure_retries_without_losing_batch() {
        let outbox = Arc::new(FlakyOutbox {
            inner: InMemoryOutbox::new(1 << 20),
            fail_delivered: AtomicU64::new(2),
            fail_dlq: AtomicU64::new(0),
        });
        let id = BatchId::new();
        outbox
            .append(NewOutboxEntry {
                metadata: meta(id),
                payload: sample_arrow_ipc(),
                durability: Durability::Relaxed,
                table_quota: rouse_store::TableQuota::default(),
                #[cfg(feature = "otel")]
                trace_context: None,
            })
            .await
            .unwrap();
        let cancel = CancellationToken::new();
        let loop_ = DeliveryLoop::new(
            outbox.clone(),
            Arc::new(MockEgress::default()),
            DeliveryConfig {
                initial_backoff: Duration::from_millis(1),
                idle_poll_interval: Duration::from_millis(5),
                ..Default::default()
            },
            cancel.clone(),
        )
        .unwrap();
        let stats = loop_.stats();
        let handle = tokio::spawn(loop_.run());
        for _ in 0..200 {
            if stats.delivered() == 1 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        cancel.cancel();
        handle.await.unwrap();
        assert_eq!(stats.outbox_errors(), 2);
        assert_eq!(stats.delivered(), 1);
        assert_eq!(outbox.checkpoint().await.unwrap().pending_count, 0);
    }

    #[tokio::test]
    async fn mark_dlq_failure_retries_without_losing_batch() {
        let outbox = Arc::new(FlakyOutbox {
            inner: InMemoryOutbox::new(1 << 20),
            fail_delivered: AtomicU64::new(0),
            fail_dlq: AtomicU64::new(2),
        });
        let id = BatchId::new();
        outbox
            .append(NewOutboxEntry {
                metadata: meta(id),
                payload: sample_arrow_ipc(),
                durability: Durability::Relaxed,
                table_quota: rouse_store::TableQuota::default(),
                #[cfg(feature = "otel")]
                trace_context: None,
            })
            .await
            .unwrap();
        let cancel = CancellationToken::new();
        let loop_ = DeliveryLoop::new(
            outbox.clone(),
            Arc::new(MockEgress {
                permanent: std::sync::atomic::AtomicBool::new(true),
                ..Default::default()
            }),
            DeliveryConfig {
                initial_backoff: Duration::from_millis(1),
                idle_poll_interval: Duration::from_millis(5),
                ..Default::default()
            },
            cancel.clone(),
        )
        .unwrap();
        let stats = loop_.stats();
        let handle = tokio::spawn(loop_.run());
        for _ in 0..200 {
            if stats.dlq() == 1 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        cancel.cancel();
        handle.await.unwrap();
        assert_eq!(stats.outbox_errors(), 2);
        assert_eq!(stats.dlq(), 1);
        assert_eq!(stats.delivered(), 0);
        assert_eq!(outbox.checkpoint().await.unwrap().pending_count, 0);
    }

    /// Обёртка Outbox, запоминающая моменты и курсоры вызовов `read` для проверки SOAK-1.
    struct RecordingOutbox {
        inner: InMemoryOutbox,
        reads: Mutex<Vec<(std::time::Instant, u64)>>,
    }

    impl Outbox for RecordingOutbox {
        async fn append(
            &self,
            entry: NewOutboxEntry,
        ) -> Result<rouse_store::OutboxAck, rouse_store::OutboxError> {
            self.inner.append(entry).await
        }

        async fn read(
            &self,
            cursor: rouse_store::OutboxCursor,
            limits: ReadLimits,
        ) -> Result<Vec<OutboxEntry>, rouse_store::OutboxError> {
            self.reads
                .lock()
                .unwrap()
                .push((std::time::Instant::now(), cursor.from_sequence));
            self.inner.read(cursor, limits).await
        }

        async fn mark_delivered(&self, batch_id: BatchId) -> Result<(), rouse_store::OutboxError> {
            self.inner.mark_delivered(batch_id).await
        }

        async fn mark_dlq(
            &self,
            batch_id: BatchId,
            reason: DlqReason,
        ) -> Result<(), rouse_store::OutboxError> {
            self.inner.mark_dlq(batch_id, reason).await
        }

        async fn checkpoint(&self) -> Result<rouse_store::Checkpoint, rouse_store::OutboxError> {
            self.inner.checkpoint().await
        }

        async fn recover(&self) -> Result<rouse_store::RecoveryState, rouse_store::OutboxError> {
            self.inner.recover().await
        }
    }

    /// Egress, который `fail_times` раз возвращает временные ошибки/backpressure для
    /// `fail_batch` (или для всех батчей, если `None`), затем отвечает успехом.
    struct RecoveringEgress {
        fail_batch: Option<BatchId>,
        fail_times: AtomicU64,
        backpressure: bool,
        calls: Mutex<Vec<(std::time::Instant, BatchId, u32)>>,
    }

    impl Egress for RecoveringEgress {
        async fn send(&self, batch: EgressBatch) -> Result<rouse_core::DeliveryAck, EgressError> {
            let batch_id = batch.metadata.batch_id;
            let should_fail = self.fail_batch.is_none_or(|id| id == batch_id)
                && self.fail_times.load(Ordering::Relaxed) > 0;
            if should_fail {
                self.fail_times.fetch_sub(1, Ordering::Relaxed);
                self.calls.lock().unwrap().push((
                    std::time::Instant::now(),
                    batch_id,
                    batch.attempt,
                ));
                return Err(if self.backpressure {
                    EgressError::Backpressure {
                        retry_after: Duration::ZERO,
                        reason: "soak backpressure".into(),
                    }
                } else {
                    EgressError::Transient("soak outage".into())
                });
            }
            self.calls
                .lock()
                .unwrap()
                .push((std::time::Instant::now(), batch_id, batch.attempt));
            Ok(rouse_core::DeliveryAck::delivered(batch_id, 1))
        }
    }

    /// Регрессия SOAK-1: батч, исчерпавший `max_attempts` на временной ошибке, не осиротевал
    /// бы после отката курсора без отдельной паузы — проверяем перечитывание и отсутствие busy-loop.
    #[tokio::test]
    async fn exhausted_attempts_roll_back_cursor_and_redeliver_after_pause() {
        for backpressure in [false, true] {
            let outbox = Arc::new(RecordingOutbox {
                inner: InMemoryOutbox::new(1 << 20),
                reads: Mutex::new(Vec::new()),
            });
            let mut ids = Vec::new();
            for _ in 0..3 {
                let id = BatchId::new();
                ids.push(id);
                outbox
                    .append(NewOutboxEntry {
                        metadata: meta(id),
                        payload: sample_arrow_ipc(),
                        durability: Durability::Relaxed,
                        table_quota: rouse_store::TableQuota::default(),
                        #[cfg(feature = "otel")]
                        trace_context: None,
                    })
                    .await
                    .unwrap();
            }
            // Все 3 попытки первого батча падают, остальные батчи доставляются сразу.
            let egress = Arc::new(RecoveringEgress {
                fail_batch: Some(ids[0]),
                fail_times: AtomicU64::new(3),
                backpressure,
                calls: Mutex::new(Vec::new()),
            });
            let cancel = CancellationToken::new();
            let loop_ = DeliveryLoop::new(
                outbox.clone(),
                egress.clone(),
                DeliveryConfig {
                    max_concurrency: 2,
                    max_attempts: 3,
                    initial_backoff: Duration::from_millis(80),
                    max_backoff: Duration::from_millis(200),
                    idle_poll_interval: Duration::from_millis(5),
                    ..Default::default()
                },
                cancel.clone(),
            )
            .unwrap();
            let stats = loop_.stats();
            let handle = tokio::spawn(loop_.run());
            for _ in 0..400 {
                if stats.delivered() == 3 {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            cancel.cancel();
            handle.await.unwrap();

            assert_eq!(stats.delivered(), 3, "backpressure={backpressure}");
            assert_eq!(stats.dlq(), 0);
            assert_eq!(
                stats.retries(),
                2,
                "перечитывание Outbox не должно накручивать retries_total без новых попыток"
            );
            assert_eq!(outbox.checkpoint().await.unwrap().pending_count, 0);

            let calls = egress.calls.lock().unwrap();
            let failed_batch_calls: Vec<_> =
                calls.iter().filter(|(_, id, _)| *id == ids[0]).collect();
            assert_eq!(
                failed_batch_calls.len(),
                4,
                "3 неудачные попытки + 1 успешная после повторного чтения из Outbox"
            );
            assert_eq!(
                failed_batch_calls[0].2, 0,
                "счётчик attempt начинается заново"
            );
            assert_eq!(failed_batch_calls[3].2, 0);
            let reread_gap = failed_batch_calls[3]
                .0
                .duration_since(failed_batch_calls[2].0);
            assert!(
                reread_gap >= Duration::from_millis(30),
                "между исчерпанием попыток и повторным чтением обязана быть пауза: {reread_gap:?}"
            );
            // Остальные батчи доставлены ровно один раз, несмотря на откат курсора к seq=1.
            for id in &ids[1..] {
                assert_eq!(
                    calls.iter().filter(|(_, call_id, _)| call_id == id).count(),
                    1
                );
            }
            let reads = outbox.reads.lock().unwrap();
            assert!(
                reads.iter().any(|(_, from_seq)| *from_seq == 1),
                "курсор должен откатиться к sequence=1 исчерпавшего попытки батча"
            );
        }
    }

    /// Отмена во время паузы перед повторным чтением после исчерпания попыток завершает цикл
    /// немедленно, а батч остаётся неподтверждённым в Outbox.
    #[tokio::test]
    async fn cancel_during_pending_reread_backoff_exits_promptly() {
        let outbox = Arc::new(RecordingOutbox {
            inner: InMemoryOutbox::new(1 << 20),
            reads: Mutex::new(Vec::new()),
        });
        let id = BatchId::new();
        outbox
            .append(NewOutboxEntry {
                metadata: meta(id),
                payload: sample_arrow_ipc(),
                durability: Durability::Relaxed,
                table_quota: rouse_store::TableQuota::default(),
                #[cfg(feature = "otel")]
                trace_context: None,
            })
            .await
            .unwrap();
        let egress = Arc::new(RecoveringEgress {
            fail_batch: None,
            fail_times: AtomicU64::new(u64::MAX),
            backpressure: true,
            calls: Mutex::new(Vec::new()),
        });
        let cancel = CancellationToken::new();
        let loop_ = DeliveryLoop::new(
            outbox.clone(),
            egress.clone(),
            DeliveryConfig {
                max_concurrency: 1,
                max_attempts: 1,
                initial_backoff: Duration::from_secs(30),
                max_backoff: Duration::from_secs(30),
                idle_poll_interval: Duration::from_millis(5),
                ..Default::default()
            },
            cancel.clone(),
        )
        .unwrap();
        let stats = loop_.stats();
        let handle = tokio::spawn(loop_.run());
        for _ in 0..100 {
            if !egress.calls.lock().unwrap().is_empty() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        assert_eq!(egress.calls.lock().unwrap().len(), 1);
        // Даём циклу войти в 30-секундную паузу перед повторным чтением.
        tokio::time::sleep(Duration::from_millis(20)).await;
        let started = std::time::Instant::now();
        cancel.cancel();
        tokio::time::timeout(Duration::from_millis(500), handle)
            .await
            .expect("cancel обязан прервать паузу перед повторным чтением Outbox")
            .unwrap();
        assert!(
            started.elapsed() < Duration::from_millis(500),
            "выход по cancel занял слишком много времени: {:?}",
            started.elapsed()
        );
        assert_eq!(stats.delivered(), 0);
        assert_eq!(stats.retries(), 0);
        assert_eq!(egress.calls.lock().unwrap().len(), 1);
        assert_eq!(outbox.checkpoint().await.unwrap().pending_count, 1);
    }

    /// Egress для `start_paused = true`: фиксирует `tokio::time::Instant` и отвечает backpressure.
    struct PausedClockEgress {
        fail_batch: Mutex<Option<BatchId>>,
        remaining_failures: AtomicU64,
        retry_after: Duration,
        calls: Mutex<Vec<(tokio::time::Instant, BatchId)>>,
    }

    impl Egress for PausedClockEgress {
        async fn send(&self, batch: EgressBatch) -> Result<rouse_core::DeliveryAck, EgressError> {
            let id = batch.metadata.batch_id;
            self.calls
                .lock()
                .unwrap()
                .push((tokio::time::Instant::now(), id));
            let should_fail = *self.fail_batch.lock().unwrap() == Some(id)
                && self.remaining_failures.load(Ordering::Relaxed) > 0;
            if should_fail {
                self.remaining_failures.fetch_sub(1, Ordering::Relaxed);
                return Err(EgressError::Backpressure {
                    retry_after: self.retry_after,
                    reason: "paused backpressure".into(),
                });
            }
            Ok(rouse_core::DeliveryAck::delivered(id, 1))
        }
    }

    async fn append_test_entry(outbox: &InMemoryOutbox, id: BatchId) {
        outbox
            .append(NewOutboxEntry {
                metadata: meta(id),
                payload: sample_arrow_ipc(),
                durability: Durability::Relaxed,
                table_quota: rouse_store::TableQuota::default(),
                #[cfg(feature = "otel")]
                trace_context: None,
            })
            .await
            .unwrap();
    }

    /// При смешанной нагрузке успех другого батча не сбрасывает рост backoff зависшего батча,
    /// а после восстановления зависшего батча серия циклов начинается заново с начальной паузы.
    #[tokio::test(start_paused = true)]
    async fn pending_reread_backoff_grows_despite_unrelated_success() {
        let outbox = Arc::new(InMemoryOutbox::new(1 << 20));
        let failing = BatchId::new();
        let healthy = BatchId::new();
        append_test_entry(&outbox, failing).await;
        append_test_entry(&outbox, healthy).await;

        let egress = Arc::new(PausedClockEgress {
            fail_batch: Mutex::new(Some(failing)),
            remaining_failures: AtomicU64::new(6),
            retry_after: Duration::ZERO,
            calls: Mutex::new(Vec::new()),
        });
        let cancel = CancellationToken::new();
        let loop_ = DeliveryLoop::new(
            outbox.clone(),
            egress.clone(),
            DeliveryConfig {
                max_concurrency: 2,
                max_attempts: 1,
                initial_backoff: Duration::from_millis(100),
                max_backoff: Duration::from_millis(800),
                idle_poll_interval: Duration::from_millis(5),
                ..Default::default()
            },
            cancel.clone(),
        )
        .unwrap();
        let stats = loop_.stats();
        let handle = tokio::spawn(loop_.run());
        tokio::time::sleep(Duration::from_secs(10)).await;
        assert_eq!(stats.delivered(), 2, "оба батча должны быть доставлены");

        // После восстановления `failing` новый сбой `next` снова стартует с малой паузы.
        let next = BatchId::new();
        *egress.fail_batch.lock().unwrap() = Some(next);
        egress.remaining_failures.store(2, Ordering::Relaxed);
        append_test_entry(&outbox, next).await;
        tokio::time::sleep(Duration::from_secs(1)).await;
        cancel.cancel();
        handle.await.unwrap();
        assert_eq!(stats.delivered(), 3);
        assert_eq!(outbox.checkpoint().await.unwrap().pending_count, 0);

        let calls = egress.calls.lock().unwrap();
        let times_of = |target: BatchId| -> Vec<tokio::time::Instant> {
            calls
                .iter()
                .filter_map(|(at, id)| (*id == target).then_some(*at))
                .collect()
        };
        let failing_times = times_of(failing);
        assert_eq!(failing_times.len(), 7);
        // Раунд 3 -> 4: базовая пауза 800 мс (400..1199 мс); при сбросе от `healthy` было бы 50..149 мс.
        let late_gap = failing_times[4].duration_since(failing_times[3]);
        assert!(
            late_gap >= Duration::from_millis(400),
            "backoff зависшего батча не должен сбрасываться успехами другого батча: {late_gap:?}"
        );
        assert!(
            times_of(healthy).len() == 1,
            "успешный батч не перечитывался повторно"
        );

        let next_times = times_of(next);
        assert_eq!(next_times.len(), 3);
        let first_reset_gap = next_times[1].duration_since(next_times[0]);
        assert!(
            first_reset_gap < Duration::from_millis(200),
            "после разрешения всех зависших батчей backoff начинается заново: {first_reset_gap:?}"
        );
    }

    /// Пауза перечитывания учитывает `retry_after` последней ошибки backpressure
    /// (`max(backoff, retry_after)`), ограничивая чрезмерно большой `Retry-After` сверху.
    #[tokio::test(start_paused = true)]
    async fn pending_reread_honors_backpressure_retry_after_with_cap() {
        for (retry_after, min_gap, max_gap) in [
            (
                Duration::from_millis(400),
                Duration::from_millis(400),
                Duration::from_secs(1),
            ),
            (
                Duration::from_secs(60),
                MAX_PENDING_REREAD_RETRY_AFTER,
                MAX_PENDING_REREAD_RETRY_AFTER + Duration::from_secs(1),
            ),
        ] {
            let outbox = Arc::new(InMemoryOutbox::new(1 << 20));
            let id = BatchId::new();
            append_test_entry(&outbox, id).await;
            let egress = Arc::new(PausedClockEgress {
                fail_batch: Mutex::new(Some(id)),
                remaining_failures: AtomicU64::new(1),
                retry_after,
                calls: Mutex::new(Vec::new()),
            });
            let cancel = CancellationToken::new();
            let loop_ = DeliveryLoop::new(
                outbox.clone(),
                egress.clone(),
                DeliveryConfig {
                    max_concurrency: 1,
                    max_attempts: 1,
                    initial_backoff: Duration::from_millis(10),
                    max_backoff: Duration::from_millis(50),
                    idle_poll_interval: Duration::from_millis(5),
                    ..Default::default()
                },
                cancel.clone(),
            )
            .unwrap();
            let stats = loop_.stats();
            let handle = tokio::spawn(loop_.run());
            tokio::time::sleep(Duration::from_secs(32)).await;
            cancel.cancel();
            handle.await.unwrap();

            assert_eq!(stats.delivered(), 1);
            let calls = egress.calls.lock().unwrap();
            assert_eq!(calls.len(), 2);
            let gap = calls[1].0.duration_since(calls[0].0);
            assert!(
                gap >= min_gap && gap <= max_gap,
                "retry_after={retry_after:?}: ожидалась пауза в [{min_gap:?}, {max_gap:?}], получено {gap:?}"
            );
        }
    }
}
