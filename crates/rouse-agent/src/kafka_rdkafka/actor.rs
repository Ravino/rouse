//! Актор consumer `rdkafka`: backpressure, fencing, cooperative revoke и ручной commit.

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::Arc;
use std::sync::atomic::{AtomicI32, Ordering};
use std::time::Duration;

use tokio::sync::{Mutex, mpsc, oneshot};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

use crate::kafka::{
    KafkaAssignment, KafkaCommitOffset, KafkaPartition, KafkaRecord, KafkaRevocation, KafkaSource,
    KafkaSourceError, KafkaSourceEvent, RebalanceEvent, RevocationCancelled, RevocationOutcome,
};
use crate::telemetry::{KafkaMetrics, KafkaSourceSlot, SourceHandle};

use super::backend::{ConsumerBackend, ContextRebalance, KafkaRecordMsg, RdkafkaBackend};
use super::config::{KafkaBatchLimits, KafkaLagLimits, KafkaRdkafkaConfig};

const COMMAND_CHANNEL_CAPACITY: usize = 64;
const REVOKED_COMMIT_MESSAGE: &str = "партиция отозвана или не назначена источнику";

/// Возвращает `true`, если ошибка означает отзыв/смену назначения или остановку источника,
/// а не временный сбой брокера. При отзыве конвейер обязан вернуться к циклу событий,
/// чтобы подтвердить `KafkaRevocation`, а не ретраить commit бесконечно.
pub(crate) fn is_terminal_commit_error(err: &KafkaSourceError) -> bool {
    matches!(
        err,
        KafkaSourceError::Stopped | KafkaSourceError::StaleGeneration { .. }
    ) || matches!(err, KafkaSourceError::Commit(msg) if msg.contains(REVOKED_COMMIT_MESSAGE))
}

enum ActorCommand {
    Pause {
        assignment: KafkaAssignment,
        partitions: Vec<KafkaPartition>,
        reply: oneshot::Sender<Result<(), KafkaSourceError>>,
    },
    Resume {
        assignment: KafkaAssignment,
        partitions: Vec<KafkaPartition>,
        reply: oneshot::Sender<Result<(), KafkaSourceError>>,
    },
    Commit {
        assignment: KafkaAssignment,
        offsets: Vec<KafkaCommitOffset>,
        reply: oneshot::Sender<Result<(), KafkaSourceError>>,
    },
    RevokeFinished {
        epoch: u64,
        partitions: Vec<KafkaPartition>,
        outcome: Result<RevocationOutcome, RevocationCancelled>,
    },
    Shutdown {
        reply: oneshot::Sender<()>,
    },
}

/// Реализация [`KafkaSource`] на `rdkafka` с cooperative rebalance и ручным commit offsets.
///
/// Все операции (`next_event`, `pause`, `resume`, `commit_offsets`) выполняются через
/// выделенный actor, владеющий `BaseConsumer` (опрашиваемым в отдельном потоке).
/// Типы `rdkafka` наружу не выходят.
pub struct RdkafkaKafkaSource {
    cmd_tx: mpsc::Sender<ActorCommand>,
    event_rx: Mutex<mpsc::Receiver<KafkaSourceEvent>>,
    cancel: CancellationToken,
    actor_handle: Mutex<Option<JoinHandle<()>>>,
    _source_slot: Option<SourceHandle>,
}

impl RdkafkaKafkaSource {
    /// Создаёт и запускает Kafka pull-источник на текущем Tokio runtime.
    pub fn new(config: KafkaRdkafkaConfig) -> Result<Self, KafkaSourceError> {
        Self::with_cancellation(config, CancellationToken::new())
    }

    /// Создаёт источник с внешним токеном отмены для graceful shutdown.
    pub fn with_cancellation(
        config: KafkaRdkafkaConfig,
        cancel: CancellationToken,
    ) -> Result<Self, KafkaSourceError> {
        Self::with_optional_metrics(config, cancel, None)
    }

    /// Создаёт источник с регистрацией в процессном коллекторе [`KafkaMetrics`].
    pub fn with_metrics(
        config: KafkaRdkafkaConfig,
        cancel: CancellationToken,
        kafka_metrics: Arc<KafkaMetrics>,
    ) -> Result<Self, KafkaSourceError> {
        Self::with_optional_metrics(config, cancel, Some(kafka_metrics))
    }

    fn with_optional_metrics(
        config: KafkaRdkafkaConfig,
        cancel: CancellationToken,
        kafka_metrics: Option<Arc<KafkaMetrics>>,
    ) -> Result<Self, KafkaSourceError> {
        config.validate()?;
        let (rebalance_tx, rebalance_rx) = mpsc::unbounded_channel();
        let source_slot = kafka_metrics.map(|metrics| metrics.register_source());
        let backend = RdkafkaBackend::with_cancellation_and_slot(
            &config,
            true,
            rebalance_tx,
            cancel.clone(),
            source_slot.clone(),
        )?;
        Ok(Self::spawn_with_slot(
            backend,
            config,
            rebalance_rx,
            cancel,
            source_slot,
        ))
    }

    #[cfg(test)]
    pub(crate) fn spawn<B: ConsumerBackend>(
        backend: B,
        config: KafkaRdkafkaConfig,
        rebalance_rx: mpsc::UnboundedReceiver<ContextRebalance>,
        cancel: CancellationToken,
    ) -> Self {
        Self::spawn_with_slot(backend, config, rebalance_rx, cancel, None)
    }

    fn spawn_with_slot<B: ConsumerBackend>(
        backend: B,
        config: KafkaRdkafkaConfig,
        rebalance_rx: mpsc::UnboundedReceiver<ContextRebalance>,
        cancel: CancellationToken,
        source_slot: Option<SourceHandle>,
    ) -> Self {
        let (cmd_tx, cmd_rx) = mpsc::channel(COMMAND_CHANNEL_CAPACITY);
        let (event_tx, event_rx) = mpsc::channel(config.lag_limits.channel_capacity.max(1));
        let generation = Arc::new(AtomicI32::new(0));
        let slot = source_slot.as_ref().map(|handle| Arc::clone(handle.slot()));
        let state = ActorState::new(&config, generation, cancel.clone(), slot);
        let actor = Actor {
            io: ActorIo {
                backend,
                topics: config.topics,
                cmd_tx: cmd_tx.clone(),
                cmd_rx,
                event_tx,
                rebalance_rx,
            },
            state,
        };
        let actor_handle = tokio::spawn(actor.run());
        Self {
            cmd_tx,
            event_rx: Mutex::new(event_rx),
            cancel,
            actor_handle: Mutex::new(Some(actor_handle)),
            _source_slot: source_slot,
        }
    }

    /// Штатно останавливает actor и дожидается освобождения consumer group.
    pub async fn shutdown(&self) {
        self.cancel.cancel();
        let (reply_tx, reply_rx) = oneshot::channel();
        if self
            .cmd_tx
            .send(ActorCommand::Shutdown { reply: reply_tx })
            .await
            .is_ok()
        {
            let _ = reply_rx.await;
        }
        let handle = self.actor_handle.lock().await.take();
        if let Some(handle) = handle {
            let _ = handle.await;
        }
    }
}

impl KafkaSource for RdkafkaKafkaSource {
    async fn next_event(&self) -> Result<Option<KafkaSourceEvent>, KafkaSourceError> {
        let mut rx = self.event_rx.lock().await;
        Ok(rx.recv().await)
    }

    async fn pause(
        &self,
        assignment: &KafkaAssignment,
        partitions: &[KafkaPartition],
    ) -> Result<(), KafkaSourceError> {
        let (reply_tx, reply_rx) = oneshot::channel();
        let cmd = ActorCommand::Pause {
            assignment: assignment.clone(),
            partitions: partitions.to_vec(),
            reply: reply_tx,
        };
        self.cmd_tx
            .send(cmd)
            .await
            .map_err(|_| KafkaSourceError::Stopped)?;
        reply_rx.await.map_err(|_| KafkaSourceError::Stopped)?
    }

    async fn resume(
        &self,
        assignment: &KafkaAssignment,
        partitions: &[KafkaPartition],
    ) -> Result<(), KafkaSourceError> {
        let (reply_tx, reply_rx) = oneshot::channel();
        let cmd = ActorCommand::Resume {
            assignment: assignment.clone(),
            partitions: partitions.to_vec(),
            reply: reply_tx,
        };
        self.cmd_tx
            .send(cmd)
            .await
            .map_err(|_| KafkaSourceError::Stopped)?;
        reply_rx.await.map_err(|_| KafkaSourceError::Stopped)?
    }

    async fn commit_offsets(
        &self,
        assignment: &KafkaAssignment,
        offsets: &[KafkaCommitOffset],
    ) -> Result<(), KafkaSourceError> {
        if offsets.is_empty() {
            return Ok(());
        }
        let (reply_tx, reply_rx) = oneshot::channel();
        let cmd = ActorCommand::Commit {
            assignment: assignment.clone(),
            offsets: offsets.to_vec(),
            reply: reply_tx,
        };
        self.cmd_tx
            .send(cmd)
            .await
            .map_err(|_| KafkaSourceError::Stopped)?;
        reply_rx.await.map_err(|_| KafkaSourceError::Stopped)?
    }
}

impl Drop for RdkafkaKafkaSource {
    fn drop(&mut self) {
        self.cancel.cancel();
    }
}

#[derive(Debug, Default)]
struct PartitionLag {
    /// Точная очередь неподтверждённых записей `(offset, payload_bytes)`.
    pending: VecDeque<(i64, u64)>,
    bytes: u64,
    last_committed_offset: Option<i64>,
}

struct LagTracker {
    limits: KafkaLagLimits,
    per_partition: HashMap<KafkaPartition, PartitionLag>,
    total_records: usize,
    total_bytes: u64,
    paused: bool,
    slot: Option<Arc<KafkaSourceSlot>>,
}

impl LagTracker {
    fn new(limits: KafkaLagLimits, slot: Option<Arc<KafkaSourceSlot>>) -> Self {
        Self {
            limits,
            per_partition: HashMap::new(),
            total_records: 0,
            total_bytes: 0,
            paused: false,
            slot,
        }
    }

    fn on_emit(&mut self, record: &KafkaRecord) {
        let entry = self
            .per_partition
            .entry(record.partition.clone())
            .or_default();
        let bytes = record.payload.len() as u64;
        entry.pending.push_back((record.offset.0, bytes));
        entry.bytes = entry.bytes.saturating_add(bytes);
        self.total_records += 1;
        self.total_bytes = self.total_bytes.saturating_add(bytes);
        if let Some(slot) = &self.slot {
            slot.add_in_flight(1, bytes as i64);
        }
    }

    fn on_commit(&mut self, offset: &KafkaCommitOffset) {
        let Some(entry) = self.per_partition.get_mut(&offset.partition) else {
            return;
        };
        let target = offset.next_offset.0;
        if entry
            .last_committed_offset
            .is_some_and(|last| target <= last)
        {
            return;
        }
        let mut removed_records = 0i64;
        let mut removed_bytes = 0i64;
        while let Some((rec_offset, bytes)) = entry.pending.front().copied() {
            if rec_offset >= target {
                break;
            }
            entry.pending.pop_front();
            entry.bytes = entry.bytes.saturating_sub(bytes);
            self.total_records = self.total_records.saturating_sub(1);
            self.total_bytes = self.total_bytes.saturating_sub(bytes);
            removed_records += 1;
            removed_bytes = removed_bytes.saturating_add(bytes as i64);
        }
        entry.last_committed_offset = Some(target);
        if let Some(slot) = &self.slot {
            slot.add_in_flight(-removed_records, -removed_bytes);
        }
    }

    fn on_partition_revoked(&mut self, partition: &KafkaPartition) {
        if let Some(entry) = self.per_partition.remove(partition) {
            self.total_records = self.total_records.saturating_sub(entry.pending.len());
            self.total_bytes = self.total_bytes.saturating_sub(entry.bytes);
            if let Some(slot) = &self.slot {
                slot.add_in_flight(-(entry.pending.len() as i64), -(entry.bytes as i64));
            }
        }
    }

    fn set_paused(&mut self, paused: bool) {
        self.paused = paused;
        if let Some(slot) = &self.slot {
            slot.set_paused(paused);
        }
    }

    fn sync_assigned(&self, count: usize) {
        if let Some(slot) = &self.slot {
            slot.set_assigned_partitions(count as u64);
        }
    }

    fn should_pause(&self) -> bool {
        let high_records =
            (self.limits.max_in_flight_records * usize::from(self.limits.high_watermark_pct)) / 100;
        let high_bytes =
            self.limits.max_in_flight_bytes * u64::from(self.limits.high_watermark_pct) / 100;
        self.total_records >= high_records.max(1) || self.total_bytes >= high_bytes.max(1)
    }

    fn should_resume(&self) -> bool {
        let low_records =
            (self.limits.max_in_flight_records * usize::from(self.limits.low_watermark_pct)) / 100;
        let low_bytes =
            self.limits.max_in_flight_bytes * u64::from(self.limits.low_watermark_pct) / 100;
        self.total_records <= low_records && self.total_bytes <= low_bytes
    }
}

struct ActorIo<B> {
    backend: B,
    topics: Vec<String>,
    cmd_tx: mpsc::Sender<ActorCommand>,
    cmd_rx: mpsc::Receiver<ActorCommand>,
    event_tx: mpsc::Sender<KafkaSourceEvent>,
    rebalance_rx: mpsc::UnboundedReceiver<ContextRebalance>,
}

struct Actor<B> {
    io: ActorIo<B>,
    state: ActorState,
}

struct PendingUnassignRetry {
    partitions: Vec<KafkaPartition>,
    /// Число уже выполненных (неудачных) отложенных попыток после начальных двух вызовов.
    deferred_attempts: u32,
    next_at: tokio::time::Instant,
}

/// Число отложенных повторов `incremental_unassign` до принудительного восстановления подписки.
const UNASSIGN_RETRY_MAX_DEFERRED: u32 = 3;
/// Начальный backoff отложенного повтора (`100ms`, `200ms`, `400ms` — суммарно < 1 с).
const UNASSIGN_RETRY_BASE_BACKOFF: Duration = Duration::from_millis(100);

struct ActorState {
    cancel: CancellationToken,
    generation: Arc<AtomicI32>,
    assigned: HashSet<KafkaPartition>,
    /// Поколение назначения каждой активной партиции: у непрерывно удерживаемых партиций
    /// оно не меняется при добавлении соседних партиций в cooperative rebalance.
    partition_generations: HashMap<KafkaPartition, i32>,
    agent_paused: HashSet<KafkaPartition>,
    /// Партиции, ожидающие завершения revoke, с монотонной эпохой своей волны отзыва.
    revoking: HashMap<KafkaPartition, u64>,
    revoke_epoch: u64,
    pending_unassign_retries: Vec<PendingUnassignRetry>,
    lag: LagTracker,
    batch_limits: KafkaBatchLimits,
    commit_timeout: Duration,
    revocation_timeout: Duration,
    batch: Vec<KafkaRecord>,
    batch_bytes: usize,
    pending_send: Option<Vec<KafkaRecord>>,
}

impl ActorState {
    fn new(
        config: &KafkaRdkafkaConfig,
        generation: Arc<AtomicI32>,
        cancel: CancellationToken,
        slot: Option<Arc<KafkaSourceSlot>>,
    ) -> Self {
        Self {
            cancel,
            generation,
            assigned: HashSet::new(),
            partition_generations: HashMap::new(),
            agent_paused: HashSet::new(),
            revoking: HashMap::new(),
            revoke_epoch: 0,
            pending_unassign_retries: Vec::new(),
            lag: LagTracker::new(config.lag_limits, slot),
            batch_limits: config.batch_limits,
            commit_timeout: config.commit_timeout,
            revocation_timeout: config.revocation_timeout,
            batch: Vec::new(),
            batch_bytes: 0,
            pending_send: None,
        }
    }

    /// Проверяет, что запись из очереди backend относится к текущему поколению назначения
    /// её партиции: партиция закреплена за consumer, не ожидает revoke и не была переназначена.
    fn should_accept_record(&self, generation: i32, partition: &KafkaPartition) -> bool {
        !self.revoking.contains_key(partition)
            && self.partition_generations.get(partition).copied() == Some(generation)
    }

    fn next_unassign_retry_at(&self) -> Option<tokio::time::Instant> {
        self.pending_unassign_retries
            .iter()
            .map(|retry| retry.next_at)
            .min()
    }

    /// Обрабатывает созревшие отложенные повторы `incremental_unassign` (вызывается по таймеру
    /// в главном `select!` цикла актора — без фоновых задач и блокировок actor loop).
    fn handle_unassign_retries<B: ConsumerBackend>(&mut self, backend: &B, topics: &[String]) {
        let now = tokio::time::Instant::now();
        let mut idx = 0;
        while idx < self.pending_unassign_retries.len() {
            if self.pending_unassign_retries[idx].next_at > now {
                idx += 1;
                continue;
            }
            // Никогда не снимаем партиции, которые за это время были переназначены актору.
            let mut targets: Vec<KafkaPartition> = self.pending_unassign_retries[idx]
                .partitions
                .iter()
                .filter(|p| !self.assigned.contains(*p))
                .cloned()
                .collect();
            targets.sort_by(|a, b| (&a.topic, a.partition).cmp(&(&b.topic, b.partition)));
            targets.dedup();
            if targets.is_empty() {
                self.pending_unassign_retries.remove(idx);
                continue;
            }
            match backend.incremental_unassign(&targets) {
                Ok(()) => {
                    tracing::info!(
                        partitions = targets.len(),
                        "отложенный incremental_unassign отозванных партиций выполнен"
                    );
                    self.pending_unassign_retries.remove(idx);
                }
                Err(err) => {
                    let entry = &mut self.pending_unassign_retries[idx];
                    if entry.deferred_attempts + 1 < UNASSIGN_RETRY_MAX_DEFERRED {
                        entry.deferred_attempts += 1;
                        let factor = 1u32 << entry.deferred_attempts.min(4);
                        entry.next_at = now + UNASSIGN_RETRY_BASE_BACKOFF * factor;
                        let attempt = entry.deferred_attempts;
                        tracing::warn!(%err, attempt, "отложенный incremental_unassign снова не удался");
                        idx += 1;
                        continue;
                    }
                    self.pending_unassign_retries.clear();
                    // Отложенные повторы исчерпаны: принудительно снимаем ФАКТИЧЕСКОЕ назначение
                    // в librdkafka через `unassign_all` (в RdkafkaBackend он читает `assignment()`
                    // из C и снимает все партиции через `incremental_unassign`), затем повторяем
                    // `subscribe` топиков, чтобы consumer заново вошёл в цикл ребаланса.
                    // Локальное назначение actor сбрасываем — активными партиции станут только
                    // после нового `ContextRebalance::Assigned` от librdkafka. Если сам `unassign_all`
                    // не смог снять назначение в C, останавливаем источник (`cancel`), чтобы Drop
                    // закрыл BaseConsumer и вывел его из consumer group (перезапуск через supervisor).
                    let unassign_res = backend.unassign_all();
                    let topic_refs: Vec<&str> = topics.iter().map(String::as_str).collect();
                    let subscribe_res = backend.subscribe(&topic_refs);
                    if let Err(unassign_err) = &unassign_res {
                        tracing::warn!(%unassign_err, "принудительный unassign_all не удался: остановка источника");
                    }
                    if let Err(sub_err) = &subscribe_res {
                        tracing::warn!(%sub_err, "повторный subscribe после принудительного unassign_all вернул ошибку");
                    }
                    self.assigned.clear();
                    self.partition_generations.clear();
                    self.revoking.clear();
                    self.agent_paused.clear();
                    let lag_keys: Vec<KafkaPartition> =
                        self.lag.per_partition.keys().cloned().collect();
                    for part in lag_keys {
                        self.lag.on_partition_revoked(&part);
                    }
                    self.lag.sync_assigned(0);
                    self.batch.clear();
                    self.batch_bytes = 0;
                    self.pending_send = None;
                    if unassign_res.is_err() {
                        self.cancel.cancel();
                        return;
                    }
                    break;
                }
            }
        }
    }

    fn update_lag_pause<B: ConsumerBackend>(&mut self, backend: &B) {
        if !self.lag.paused && self.lag.should_pause() {
            self.lag.set_paused(true);
            let to_pause: Vec<_> = self
                .assigned
                .iter()
                .filter(|p| !self.agent_paused.contains(*p))
                .cloned()
                .collect();
            if let Err(err) = backend.pause(&to_pause) {
                tracing::warn!(%err, "не удалось приостановить партиции по lag backpressure");
            }
        }
    }

    async fn handle_command<B: ConsumerBackend>(&mut self, backend: &B, cmd: ActorCommand) -> bool {
        match cmd {
            ActorCommand::Pause {
                assignment,
                partitions,
                reply,
            } => {
                let res = assignment
                    .check_generation(self.generation.load(Ordering::Acquire))
                    .and_then(|()| {
                        let newly_paused: Vec<_> = partitions
                            .into_iter()
                            .filter(|p| {
                                self.assigned.contains(p) && self.agent_paused.insert(p.clone())
                            })
                            .collect();
                        backend.pause(&newly_paused)
                    });
                let _ = reply.send(res);
                false
            }
            ActorCommand::Resume {
                assignment,
                partitions,
                reply,
            } => {
                let res = assignment
                    .check_generation(self.generation.load(Ordering::Acquire))
                    .and_then(|()| {
                        let to_resume: Vec<_> = partitions
                            .into_iter()
                            .filter(|p| {
                                !self.revoking.contains_key(p) && self.agent_paused.remove(p)
                            })
                            .collect();
                        if self.lag.paused {
                            Ok(())
                        } else {
                            backend.resume(&to_resume)
                        }
                    });
                let _ = reply.send(res);
                false
            }
            ActorCommand::Commit {
                assignment,
                offsets,
                reply,
            } => {
                // Не держим цикл событий actor на commit дольше половины revocation_timeout:
                // иначе `rebalance_rx` и `RevokeFinished` голодали бы при зависшем брокере.
                // Native commit при таймауте продолжает жить в `inflight_commit` backend и
                // будет безопасно переиспользован следующим `commit_offsets` (offsets commit
                // идемпотентен, fencing по поколению повторяется перед каждой попыткой).
                let budget = self
                    .commit_timeout
                    .min(self.revocation_timeout / 2)
                    .max(Duration::from_millis(50));
                let res = match tokio::time::timeout(
                    budget,
                    self.handle_commit(backend, &assignment, &offsets),
                )
                .await
                {
                    Ok(res) => res,
                    Err(_) => Err(KafkaSourceError::Commit(format!(
                        "превышен бюджет ожидания commit в actor ({budget:?})"
                    ))),
                };
                let _ = reply.send(res);
                false
            }
            ActorCommand::RevokeFinished {
                epoch,
                partitions,
                outcome,
            } => {
                // Снимаем с назначения в librdkafka только те партиции, чей отзыв всё ещё
                // принадлежит ЭТОЙ эпохе revoke и которые не были переназначены новым Assigned.
                let mut to_unassign: Vec<KafkaPartition> = partitions
                    .into_iter()
                    .filter(|p| {
                        self.revoking.get(p).copied() == Some(epoch) && !self.assigned.contains(p)
                    })
                    .collect();
                to_unassign.sort_by(|a, b| (&a.topic, a.partition).cmp(&(&b.topic, b.partition)));
                to_unassign.dedup();

                if to_unassign.is_empty() {
                    tracing::debug!(
                        epoch,
                        "запоздалый RevokeFinished проигнорирован: партиции уже переназначены"
                    );
                    return false;
                }

                match outcome {
                    Ok(RevocationOutcome::Appended) => {
                        tracing::info!(
                            partitions = to_unassign.len(),
                            "агент подтвердил запись в WAL перед отзывом партиций"
                        );
                    }
                    Ok(RevocationOutcome::Aborted) => {
                        tracing::warn!(
                            partitions = to_unassign.len(),
                            "append при отзыве партиций отменён: offsets не коммитятся"
                        );
                    }
                    Err(RevocationCancelled) => {
                        tracing::warn!(
                            partitions = to_unassign.len(),
                            "токен отзыва партиций отброшен или истёк таймаут: offsets не коммитятся"
                        );
                    }
                }

                if let Err(err) = backend.incremental_unassign(&to_unassign) {
                    // Один немедленный повтор. Повторный вызов с теми же TPL безопасен, если
                    // первый не применился; даже при сбое не оставляем `revoking` навсегда,
                    // потому что непустой `revoking` блокирует чтение всех партиций actor.
                    // Забытые в C партиции добираются отложенными повторами по таймеру.
                    if let Err(retry_err) = backend.incremental_unassign(&to_unassign) {
                        tracing::warn!(
                            %err,
                            %retry_err,
                            "ошибка incremental_unassign после повтора: запланированы отложенные повторы"
                        );
                        self.pending_unassign_retries.push(PendingUnassignRetry {
                            partitions: to_unassign.clone(),
                            deferred_attempts: 0,
                            next_at: tokio::time::Instant::now() + UNASSIGN_RETRY_BASE_BACKOFF,
                        });
                    } else {
                        tracing::warn!(%err, "incremental_unassign отозванных партиций удался с повтора");
                    }
                }
                for part in &to_unassign {
                    self.revoking.remove(part);
                    self.agent_paused.remove(part);
                    self.lag.on_partition_revoked(part);
                }
                if self.lag.paused && self.lag.should_resume() {
                    self.lag.set_paused(false);
                    let to_resume: Vec<_> = self
                        .assigned
                        .iter()
                        .filter(|p| !self.agent_paused.contains(*p))
                        .cloned()
                        .collect();
                    if let Err(err) = backend.resume(&to_resume) {
                        tracing::warn!(%err, "не удалось возобновить партиции после отзыва");
                    }
                }
                false
            }
            ActorCommand::Shutdown { reply } => {
                let _ = reply.send(());
                true
            }
        }
    }

    async fn handle_commit<B: ConsumerBackend>(
        &mut self,
        backend: &B,
        assignment: &KafkaAssignment,
        offsets: &[KafkaCommitOffset],
    ) -> Result<(), KafkaSourceError> {
        assignment.check_generation(self.generation.load(Ordering::Acquire))?;
        let mut to_commit = Vec::with_capacity(offsets.len());
        for offset in offsets {
            if offset.next_offset.0 < 0 {
                return Err(KafkaSourceError::InvalidOffset(offset.next_offset));
            }
            if !self.assigned.contains(&offset.partition)
                || self.revoking.contains_key(&offset.partition)
            {
                return Err(KafkaSourceError::Commit(format!(
                    "{REVOKED_COMMIT_MESSAGE}: {}:{}",
                    offset.partition.topic, offset.partition.partition
                )));
            }
            let last = self
                .lag
                .per_partition
                .get(&offset.partition)
                .and_then(|lag| lag.last_committed_offset);
            if last.is_some_and(|prev| offset.next_offset.0 <= prev) {
                continue;
            }
            to_commit.push(offset.clone());
        }
        if to_commit.is_empty() {
            return Ok(());
        }
        backend.commit_offsets(&to_commit).await?;
        for offset in &to_commit {
            self.lag.on_commit(offset);
        }
        if self.lag.paused && self.lag.should_resume() {
            self.lag.set_paused(false);
            let to_resume: Vec<_> = self
                .assigned
                .iter()
                .filter(|p| !self.agent_paused.contains(*p))
                .cloned()
                .collect();
            if let Err(err) = backend.resume(&to_resume) {
                tracing::warn!(%err, "не удалось возобновить партиции после commit offsets");
            }
        }
        Ok(())
    }

    async fn handle_rebalance<B: ConsumerBackend>(
        &mut self,
        backend: &B,
        cmd_tx: &mpsc::Sender<ActorCommand>,
        event_tx: &mpsc::Sender<KafkaSourceEvent>,
        reb: ContextRebalance,
    ) {
        match reb {
            ContextRebalance::Assigned(assignment) => {
                self.generation
                    .store(assignment.generation, Ordering::Release);
                let mut next_generations = HashMap::with_capacity(assignment.partitions.len());
                for part in &assignment.partitions {
                    // Непрерывно удерживаемая партиция сохраняет поколение своего назначения:
                    // её записи в record_rx/backlog остаются валидными. Новое или ранее
                    // отозванное назначение получает текущее поколение rebalance.
                    let since = if self.assigned.contains(part) && !self.revoking.contains_key(part)
                    {
                        self.partition_generations
                            .get(part)
                            .copied()
                            .unwrap_or(assignment.generation)
                    } else {
                        assignment.generation
                    };
                    next_generations.insert(part.clone(), since);
                }
                self.partition_generations = next_generations;
                self.assigned = assignment.partitions.iter().cloned().collect();
                self.lag.sync_assigned(self.assigned.len());
                self.agent_paused.retain(|p| self.assigned.contains(p));
                self.revoking.retain(|p, _| !self.assigned.contains(p));
                // Сохраняем lag-учёт для удерживаемых партиций: их неподтверждённые записи
                // всё ещё занимают память и должны учитываться при последующем commit.
                let removed: Vec<KafkaPartition> = self
                    .lag
                    .per_partition
                    .keys()
                    .filter(|p| !self.assigned.contains(*p))
                    .cloned()
                    .collect();
                for part in removed {
                    self.lag.on_partition_revoked(&part);
                }
                // Rebalance callback librdkafka приостанавливал партиции (`pause` при revoke)
                // в обход `agent_paused`: явно возобновляем все активные к чтению назначенные
                // партиции, сохраняя паузу агента (`agent_paused`) и lag backpressure.
                let to_pause: Vec<_> = self
                    .assigned
                    .iter()
                    .filter(|p| self.agent_paused.contains(*p) || self.lag.paused)
                    .cloned()
                    .collect();
                if let Err(err) = backend.pause(&to_pause) {
                    tracing::warn!(%err, "не удалось применить паузу назначенных партиций после назначения");
                }
                if !self.lag.paused {
                    let to_resume: Vec<_> = self
                        .assigned
                        .iter()
                        .filter(|p| !self.agent_paused.contains(*p))
                        .cloned()
                        .collect();
                    if let Err(err) = backend.resume(&to_resume) {
                        tracing::warn!(%err, "не удалось возобновить назначенные партиции после назначения");
                    }
                }
                if event_tx
                    .send(KafkaSourceEvent::Rebalance(RebalanceEvent::Assigned(
                        assignment,
                    )))
                    .await
                    .is_err()
                {
                    self.cancel.cancel();
                }
            }
            ContextRebalance::Revoke(partitions) => {
                self.revoke_epoch = self.revoke_epoch.wrapping_add(1);
                let epoch = self.revoke_epoch;
                for part in &partitions {
                    self.assigned.remove(part);
                    self.partition_generations.remove(part);
                    self.revoking.insert(part.clone(), epoch);
                }
                self.lag.sync_assigned(self.assigned.len());
                // Буферизованные записи отозванных партиций отбрасываем без отправки после
                // `Revoked`: offsets за них не коммитились, поэтому Kafka доставит их повторно.
                if let Some(pending) = self.pending_send.as_mut() {
                    pending.retain(|record| !self.revoking.contains_key(&record.partition));
                    if pending.is_empty() {
                        self.pending_send = None;
                    }
                }
                self.batch
                    .retain(|record| !self.revoking.contains_key(&record.partition));
                self.batch_bytes = self.batch.iter().map(|record| record.payload.len()).sum();
                let assignment = KafkaAssignment {
                    generation: self.generation.load(Ordering::Acquire),
                    partitions: partitions.clone(),
                };
                let (revocation, waiter) = KafkaRevocation::new(assignment);
                let send_res = tokio::time::timeout(
                    self.revocation_timeout,
                    event_tx.send(KafkaSourceEvent::Rebalance(RebalanceEvent::Revoked(
                        revocation,
                    ))),
                )
                .await;
                if !matches!(send_res, Ok(Ok(()))) {
                    self.cancel.cancel();
                    return;
                }
                let cmd_tx = cmd_tx.clone();
                let timeout = self.revocation_timeout;
                tokio::spawn(async move {
                    let outcome = match tokio::time::timeout(timeout, waiter.wait()).await {
                        Ok(res) => res,
                        Err(_) => Err(RevocationCancelled),
                    };
                    let _ = cmd_tx
                        .send(ActorCommand::RevokeFinished {
                            epoch,
                            partitions,
                            outcome,
                        })
                        .await;
                });
            }
            ContextRebalance::AssignFailed {
                partitions,
                message,
            } => {
                tracing::warn!(%message, partitions = partitions.len(), "назначение партиций в librdkafka не применено: сброс в actor");
                for part in &partitions {
                    self.assigned.remove(part);
                    self.partition_generations.remove(part);
                    self.agent_paused.remove(part);
                    self.revoking.remove(part);
                    self.lag.on_partition_revoked(part);
                }
                self.lag.sync_assigned(self.assigned.len());
                if let Some(pending) = self.pending_send.as_mut() {
                    pending.retain(|record| !self.assigned.contains(&record.partition));
                    if pending.is_empty() {
                        self.pending_send = None;
                    }
                }
                self.batch
                    .retain(|record| self.assigned.contains(&record.partition));
                self.batch_bytes = self.batch.iter().map(|record| record.payload.len()).sum();
            }
            ContextRebalance::Lost(message) => {
                tracing::error!(%message, "потеряно назначение партиций Kafka");
                self.cancel.cancel();
            }
        }
    }
}

impl<B: ConsumerBackend> Actor<B> {
    async fn run(mut self) {
        let topics: Vec<&str> = self.io.topics.iter().map(String::as_str).collect();
        if let Err(err) = self.io.backend.subscribe(&topics) {
            tracing::error!(%err, "не удалось подписаться на топики Kafka");
            return;
        }
        let mut flush_deadline: Option<tokio::time::Instant> = None;
        loop {
            if self.state.cancel.is_cancelled() {
                break;
            }
            let now = tokio::time::Instant::now();
            let state = &mut self.state;
            let batch_full = state.batch.len() >= state.batch_limits.max_records
                || state.batch_bytes >= state.batch_limits.max_bytes;
            let deadline_reached = flush_deadline.is_some_and(|d| d <= now);
            if state.pending_send.is_none()
                && !state.batch.is_empty()
                && (batch_full || deadline_reached)
            {
                state.pending_send = Some(std::mem::take(&mut state.batch));
                state.batch_bytes = 0;
                flush_deadline = None;
            } else if state.batch.is_empty() {
                flush_deadline = None;
            }

            let timer_sleep = async {
                match flush_deadline {
                    Some(deadline) => tokio::time::sleep_until(deadline).await,
                    None => std::future::pending().await,
                }
            };
            let next_unassign_retry_at = state.next_unassign_retry_at();
            let unassign_retry_sleep = async {
                match next_unassign_retry_at {
                    Some(at) => tokio::time::sleep_until(at).await,
                    None => std::future::pending().await,
                }
            };
            // До первого назначения `assigned` пуст: `recv()` обязан вызываться, чтобы
            // librdkafka обработал rebalance callback начального назначения партиций.
            let all_assigned_paused = !state.assigned.is_empty()
                && state
                    .assigned
                    .iter()
                    .all(|p| state.agent_paused.contains(p));
            let can_recv = state.pending_send.is_none()
                && !state.lag.paused
                && !batch_full
                && state.revoking.is_empty()
                && !all_assigned_paused;

            let event_tx = self.io.event_tx.clone();
            let cmd_rx = &mut self.io.cmd_rx;
            let rebalance_rx = &mut self.io.rebalance_rx;
            let backend = &self.io.backend;

            tokio::select! {
                biased;
                cmd = cmd_rx.recv() => {
                    match cmd {
                        Some(cmd) => {
                            if self.state.handle_command(backend, cmd).await {
                                if !self.state.cancel.is_cancelled() {
                                    let _ = backend.unassign_all();
                                }
                                break;
                            }
                        }
                        None => {
                            if !self.state.cancel.is_cancelled() {
                                let _ = backend.unassign_all();
                            }
                            break;
                        }
                    }
                }
                reb = rebalance_rx.recv() => {
                    if let Some(reb) = reb {
                        self.state.handle_rebalance(backend, &self.io.cmd_tx, &self.io.event_tx, reb).await;
                    }
                }
                permit = event_tx.reserve(), if self.state.pending_send.is_some() => {
                    match permit {
                        Ok(permit) => {
                            if let Some(records) = self.state.pending_send.take() {
                                permit.send(KafkaSourceEvent::Records(records));
                                self.state.update_lag_pause(backend);
                            }
                        }
                        Err(_) => {
                            let _ = backend.unassign_all();
                            break;
                        }
                    }
                }
                _ = timer_sleep, if flush_deadline.is_some() => {
                    flush_deadline = Some(now);
                }
                _ = unassign_retry_sleep => {
                    self.state.handle_unassign_retries(backend, &self.io.topics);
                }
                msg = backend.recv(), if can_recv => {
                    match msg {
                        Ok(KafkaRecordMsg { generation, record }) => {
                            // После revoke старые записи могли остаться в канале `record_rx`
                            // или в backlog poller-потока: они инвалидны только для отозванных
                            // и повторно назначенных партиций, но не для непрерывно удержанных.
                            if !self.state.should_accept_record(generation, &record.partition) {
                                tracing::debug!(
                                    record_generation = generation,
                                    partition_generation = self.state.partition_generations.get(&record.partition).copied(),
                                    topic = %record.partition.topic,
                                    partition = record.partition.partition,
                                    offset = record.offset.0,
                                    "отброшена устаревшая запись из очереди backend после rebalance"
                                );
                                continue;
                            }
                            if flush_deadline.is_none() {
                                flush_deadline = Some(tokio::time::Instant::now() + self.state.batch_limits.max_wait);
                            }
                            self.state.batch_bytes = self.state.batch_bytes.saturating_add(record.payload.len());
                            self.state.lag.on_emit(&record);
                            self.state.batch.push(record);
                        }
                        Err(err) if self.state.cancel.is_cancelled() => {
                            // Штатная отмена (SIGTERM/Drop/shutdown): librdkafka уже снял
                            // партиции в revoke-callback при cancelled токене — не дублируем
                            // `unassign_all` и не логируем штатную остановку как ERROR.
                            tracing::debug!(%err, "чтение из Kafka завершено при штатной отмене источника");
                            break;
                        }
                        Err(err) => {
                            tracing::error!(%err, "ошибка чтения сообщения из Kafka");
                            if !self.state.cancel.is_cancelled() {
                                let _ = backend.unassign_all();
                            }
                            break;
                        }
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicBool, AtomicUsize};
    use std::time::Duration;

    use bytes::Bytes;
    use tokio::sync::mpsc;

    use super::*;
    use crate::kafka::{KafkaCommitOffset, KafkaOffset};

    struct MockState {
        incoming_tx: mpsc::UnboundedSender<KafkaRecordMsg>,
        paused: std::sync::Mutex<Vec<Vec<KafkaPartition>>>,
        resumed: std::sync::Mutex<Vec<Vec<KafkaPartition>>>,
        unassigned: std::sync::Mutex<Vec<Vec<KafkaPartition>>>,
        committed: std::sync::Mutex<Vec<Vec<KafkaCommitOffset>>>,
        commit_fails: AtomicBool,
        commits_attempted: AtomicUsize,
        unassign_fails: AtomicBool,
        unassign_fail_remaining: AtomicUsize,
        subscribe_calls: AtomicUsize,
        unassign_all_calls: AtomicUsize,
        close_rx: std::sync::atomic::AtomicBool,
        close_notify: tokio::sync::Notify,
    }

    impl MockState {
        fn send(&self, generation: i32, record: KafkaRecord) {
            self.incoming_tx
                .send(KafkaRecordMsg { generation, record })
                .unwrap();
        }
    }

    struct MockBackend {
        state: Arc<MockState>,
        rx: tokio::sync::Mutex<mpsc::UnboundedReceiver<KafkaRecordMsg>>,
    }

    impl MockBackend {
        fn new() -> (Self, Arc<MockState>) {
            let (tx, rx) = mpsc::unbounded_channel();
            let state = Arc::new(MockState {
                incoming_tx: tx,
                paused: std::sync::Mutex::new(Vec::new()),
                resumed: std::sync::Mutex::new(Vec::new()),
                unassigned: std::sync::Mutex::new(Vec::new()),
                committed: std::sync::Mutex::new(Vec::new()),
                commit_fails: AtomicBool::new(false),
                commits_attempted: AtomicUsize::new(0),
                unassign_fails: AtomicBool::new(false),
                unassign_fail_remaining: AtomicUsize::new(0),
                subscribe_calls: AtomicUsize::new(0),
                unassign_all_calls: AtomicUsize::new(0),
                close_rx: std::sync::atomic::AtomicBool::new(false),
                close_notify: tokio::sync::Notify::new(),
            });
            (
                Self {
                    state: Arc::clone(&state),
                    rx: tokio::sync::Mutex::new(rx),
                },
                state,
            )
        }
    }

    impl ConsumerBackend for MockBackend {
        fn subscribe(&self, _topics: &[&str]) -> Result<(), KafkaSourceError> {
            self.state.subscribe_calls.fetch_add(1, Ordering::Relaxed);
            Ok(())
        }

        fn incremental_unassign(
            &self,
            partitions: &[KafkaPartition],
        ) -> Result<(), KafkaSourceError> {
            if self.state.unassign_fails.load(Ordering::Relaxed) {
                return Err(KafkaSourceError::Broker(
                    "injected incremental_unassign failure".to_owned(),
                ));
            }
            if self
                .state
                .unassign_fail_remaining
                .try_update(Ordering::Relaxed, Ordering::Relaxed, |n| n.checked_sub(1))
                .is_ok()
            {
                return Err(KafkaSourceError::Broker(
                    "injected temporary incremental_unassign failure".to_owned(),
                ));
            }
            self.state
                .unassigned
                .lock()
                .unwrap()
                .push(partitions.to_vec());
            Ok(())
        }

        fn unassign_all(&self) -> Result<(), KafkaSourceError> {
            self.state
                .unassign_all_calls
                .fetch_add(1, Ordering::Relaxed);
            Ok(())
        }

        fn pause(&self, partitions: &[KafkaPartition]) -> Result<(), KafkaSourceError> {
            if !partitions.is_empty() {
                self.state.paused.lock().unwrap().push(partitions.to_vec());
            }
            Ok(())
        }

        fn resume(&self, partitions: &[KafkaPartition]) -> Result<(), KafkaSourceError> {
            if !partitions.is_empty() {
                self.state.resumed.lock().unwrap().push(partitions.to_vec());
            }
            Ok(())
        }

        async fn commit_offsets(
            &self,
            offsets: &[KafkaCommitOffset],
        ) -> Result<(), KafkaSourceError> {
            self.state.commits_attempted.fetch_add(1, Ordering::Relaxed);
            if self.state.commit_fails.load(Ordering::Relaxed) {
                return Err(KafkaSourceError::Commit(
                    "injected broker commit failure".to_owned(),
                ));
            }
            self.state.committed.lock().unwrap().push(offsets.to_vec());
            Ok(())
        }

        async fn recv(&self) -> Result<KafkaRecordMsg, KafkaSourceError> {
            if self.state.close_rx.load(Ordering::Relaxed) {
                return Err(KafkaSourceError::Stopped);
            }
            let mut rx = self.rx.lock().await;
            tokio::select! {
                biased;
                () = self.state.close_notify.notified() => {
                    self.state.close_rx.store(true, Ordering::Relaxed);
                    Err(KafkaSourceError::Stopped)
                }
                msg = rx.recv() => msg.ok_or(KafkaSourceError::Stopped),
            }
        }
    }

    fn partition(id: i32) -> KafkaPartition {
        KafkaPartition {
            topic: "events".to_owned(),
            partition: id,
        }
    }

    fn record(part: i32, offset: i64, bytes: usize) -> KafkaRecord {
        KafkaRecord {
            partition: partition(part),
            offset: KafkaOffset(offset),
            key: None,
            payload: Bytes::from(vec![b'x'; bytes]),
            timestamp_ms: None,
            headers: Vec::new(),
        }
    }

    fn assignment(generation: i32, ids: &[i32]) -> KafkaAssignment {
        KafkaAssignment {
            generation,
            partitions: ids.iter().map(|id| partition(*id)).collect(),
        }
    }

    fn test_config() -> KafkaRdkafkaConfig {
        let mut cfg = KafkaRdkafkaConfig::new("127.0.0.1:9092", "g", vec!["events".into()]);
        cfg.batch_limits.max_records = 4;
        cfg.batch_limits.max_wait = Duration::from_millis(10);
        cfg.revocation_timeout = Duration::from_secs(2);
        cfg
    }

    async fn wait_for(mut check: impl FnMut() -> bool) {
        tokio::time::timeout(Duration::from_secs(2), async {
            while !check() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("условие не выполнено за отведённое время");
    }

    #[tokio::test]
    async fn actor_commits_next_offset_and_fences_stale_generations() {
        let (backend, state) = MockBackend::new();
        let (reb_tx, reb_rx) = mpsc::unbounded_channel();
        let source =
            RdkafkaKafkaSource::spawn(backend, test_config(), reb_rx, CancellationToken::new());
        reb_tx
            .send(ContextRebalance::Assigned(assignment(1, &[0])))
            .unwrap();
        let active = match source.next_event().await.unwrap().unwrap() {
            KafkaSourceEvent::Rebalance(RebalanceEvent::Assigned(a)) => a,
            other => panic!("ожидалось Assigned, получено {other:?}"),
        };
        assert_eq!(active.generation, 1);

        state.send(1, record(0, 10, 8));
        state.send(1, record(0, 11, 8));
        let batch = match source.next_event().await.unwrap().unwrap() {
            KafkaSourceEvent::Records(batch) => batch,
            other => panic!("ожидались записи, получено {other:?}"),
        };
        assert_eq!(batch.len(), 2);

        let commit = KafkaCommitOffset::after_record(partition(0), KafkaOffset(11)).unwrap();
        source
            .commit_offsets(&active, std::slice::from_ref(&commit))
            .await
            .unwrap();
        assert_eq!(state.committed.lock().unwrap().len(), 1);
        assert_eq!(
            state.committed.lock().unwrap()[0][0].next_offset,
            KafkaOffset(12)
        );

        // Повторный/регрессионный commit той же позиции идемпотентен и не уходит в брокер.
        source
            .commit_offsets(&active, std::slice::from_ref(&commit))
            .await
            .unwrap();
        assert_eq!(state.commits_attempted.load(Ordering::Relaxed), 1);

        let stale = assignment(0, &[0]);
        assert!(matches!(
            source
                .commit_offsets(&stale, std::slice::from_ref(&commit))
                .await,
            Err(KafkaSourceError::StaleGeneration {
                active: 1,
                candidate: 0
            })
        ));
        assert!(matches!(
            source.pause(&stale, &[partition(0)]).await,
            Err(KafkaSourceError::StaleGeneration { .. })
        ));
        assert!(matches!(
            source.resume(&stale, &[partition(0)]).await,
            Err(KafkaSourceError::StaleGeneration { .. })
        ));

        state.commit_fails.store(true, Ordering::Relaxed);
        let next_commit = KafkaCommitOffset::after_record(partition(0), KafkaOffset(12)).unwrap();
        assert!(matches!(
            source.commit_offsets(&active, &[next_commit]).await,
            Err(KafkaSourceError::Commit(_))
        ));
        assert_eq!(state.committed.lock().unwrap().len(), 1);
        source.shutdown().await;
    }

    #[tokio::test]
    async fn actor_pauses_lag_and_recovers_after_commit() {
        let (backend, state) = MockBackend::new();
        let (reb_tx, reb_rx) = mpsc::unbounded_channel();
        let mut cfg = test_config();
        cfg.lag_limits.max_in_flight_records = 4;
        cfg.lag_limits.high_watermark_pct = 75;
        cfg.lag_limits.low_watermark_pct = 25;
        let source = RdkafkaKafkaSource::spawn(backend, cfg, reb_rx, CancellationToken::new());
        reb_tx
            .send(ContextRebalance::Assigned(assignment(1, &[0])))
            .unwrap();
        let active = match source.next_event().await.unwrap().unwrap() {
            KafkaSourceEvent::Rebalance(RebalanceEvent::Assigned(a)) => a,
            _ => unreachable!(),
        };
        for offset in 0..4 {
            state.send(1, record(0, offset, 16));
        }
        let batch = match source.next_event().await.unwrap().unwrap() {
            KafkaSourceEvent::Records(batch) => batch,
            _ => unreachable!(),
        };
        assert_eq!(batch.len(), 4);
        wait_for(|| !state.paused.lock().unwrap().is_empty()).await;

        let commit = KafkaCommitOffset::after_record(partition(0), KafkaOffset(2)).unwrap();
        source.commit_offsets(&active, &[commit]).await.unwrap();
        wait_for(|| !state.resumed.lock().unwrap().is_empty()).await;
        source.shutdown().await;
    }

    #[tokio::test]
    async fn actor_waits_for_revocation_and_rejects_commit_during_revoke() {
        let (backend, state) = MockBackend::new();
        let (reb_tx, reb_rx) = mpsc::unbounded_channel();
        let source =
            RdkafkaKafkaSource::spawn(backend, test_config(), reb_rx, CancellationToken::new());
        reb_tx
            .send(ContextRebalance::Assigned(assignment(1, &[0, 1])))
            .unwrap();
        let active = match source.next_event().await.unwrap().unwrap() {
            KafkaSourceEvent::Rebalance(RebalanceEvent::Assigned(a)) => a,
            _ => unreachable!(),
        };
        reb_tx
            .send(ContextRebalance::Revoke(vec![partition(1)]))
            .unwrap();
        let revocation = match source.next_event().await.unwrap().unwrap() {
            KafkaSourceEvent::Rebalance(RebalanceEvent::Revoked(token)) => token,
            _ => unreachable!(),
        };
        assert_eq!(revocation.assignment.partitions, vec![partition(1)]);
        assert!(state.unassigned.lock().unwrap().is_empty());

        let commit = KafkaCommitOffset::after_record(partition(1), KafkaOffset(5)).unwrap();
        assert!(matches!(
            source.commit_offsets(&active, &[commit]).await,
            Err(KafkaSourceError::Commit(_))
        ));
        revocation.complete(RevocationOutcome::Aborted);
        wait_for(|| state.unassigned.lock().unwrap().len() == 1).await;
        assert!(state.committed.lock().unwrap().is_empty());

        reb_tx
            .send(ContextRebalance::Assigned(assignment(2, &[0])))
            .unwrap();
        let _ = source.next_event().await.unwrap();
        assert!(matches!(
            source
                .commit_offsets(
                    &active,
                    &[KafkaCommitOffset::after_record(partition(0), KafkaOffset(1)).unwrap()]
                )
                .await,
            Err(KafkaSourceError::StaleGeneration {
                active: 2,
                candidate: 1
            })
        ));
        source.shutdown().await;
    }

    #[tokio::test]
    async fn actor_commits_retained_and_added_partitions_after_incremental_assign() {
        let (backend, state) = MockBackend::new();
        let (reb_tx, reb_rx) = mpsc::unbounded_channel();
        let source =
            RdkafkaKafkaSource::spawn(backend, test_config(), reb_rx, CancellationToken::new());
        reb_tx
            .send(ContextRebalance::Assigned(assignment(1, &[0])))
            .unwrap();
        let gen1 = match source.next_event().await.unwrap().unwrap() {
            KafkaSourceEvent::Rebalance(RebalanceEvent::Assigned(a)) => a,
            other => panic!("ожидалось Assigned, получено {other:?}"),
        };
        state.send(1, record(0, 0, 8));
        let batch = match source.next_event().await.unwrap().unwrap() {
            KafkaSourceEvent::Records(batch) => batch,
            other => panic!("ожидались записи, получено {other:?}"),
        };
        assert_eq!(batch.len(), 1);
        source
            .commit_offsets(
                &gen1,
                &[KafkaCommitOffset::after_record(partition(0), KafkaOffset(0)).unwrap()],
            )
            .await
            .unwrap();

        // Полное назначение после incremental_assign: p0 удержана, p1 добавлена.
        reb_tx
            .send(ContextRebalance::Assigned(assignment(2, &[0, 1])))
            .unwrap();
        let gen2 = match source.next_event().await.unwrap().unwrap() {
            KafkaSourceEvent::Rebalance(RebalanceEvent::Assigned(a)) => a,
            other => panic!("ожидалось Assigned, получено {other:?}"),
        };
        assert_eq!(gen2.partitions, vec![partition(0), partition(1)]);
        // Удержанная p0 сохраняет поколение 1, вновь добавленная p1 получает поколение 2.
        state.send(1, record(0, 1, 8));
        state.send(2, record(1, 0, 8));
        let batch = match source.next_event().await.unwrap().unwrap() {
            KafkaSourceEvent::Records(batch) => batch,
            other => panic!("ожидались записи, получено {other:?}"),
        };
        assert_eq!(batch.len(), 2);
        source
            .commit_offsets(
                &gen2,
                &[
                    KafkaCommitOffset::after_record(partition(0), KafkaOffset(1)).unwrap(),
                    KafkaCommitOffset::after_record(partition(1), KafkaOffset(0)).unwrap(),
                ],
            )
            .await
            .unwrap();
        {
            let commits = state.committed.lock().unwrap();
            assert_eq!(commits.len(), 2);
            assert_eq!(commits[1][0].partition, partition(0));
            assert_eq!(commits[1][0].next_offset, KafkaOffset(2));
            assert_eq!(commits[1][1].partition, partition(1));
            assert_eq!(commits[1][1].next_offset, KafkaOffset(1));
        }
        source.shutdown().await;
    }

    #[tokio::test]
    async fn actor_revoke_drops_buffered_records_and_unblocks_waiting_commit() {
        let (backend, state) = MockBackend::new();
        let (reb_tx, reb_rx) = mpsc::unbounded_channel();
        let mut cfg = test_config();
        cfg.batch_limits.max_wait = Duration::from_millis(200);
        let source = RdkafkaKafkaSource::spawn(backend, cfg, reb_rx, CancellationToken::new());
        reb_tx
            .send(ContextRebalance::Assigned(assignment(1, &[0, 1])))
            .unwrap();
        let active = match source.next_event().await.unwrap().unwrap() {
            KafkaSourceEvent::Rebalance(RebalanceEvent::Assigned(a)) => a,
            _ => unreachable!(),
        };
        // Запись p1 остаётся во внутреннем буфере actor до наступления max_wait.
        state.send(1, record(1, 0, 8));
        state.send(1, record(0, 0, 8));
        // Даём actor вычитать обе записи из канала во внутренний буфер.
        tokio::time::sleep(Duration::from_millis(20)).await;
        reb_tx
            .send(ContextRebalance::Revoke(vec![partition(1)]))
            .unwrap();
        let revocation = match source.next_event().await.unwrap().unwrap() {
            KafkaSourceEvent::Rebalance(RebalanceEvent::Revoked(token)) => token,
            other => panic!("ожидался Revoked, получено {other:?}"),
        };
        let commit = KafkaCommitOffset::after_record(partition(1), KafkaOffset(0)).unwrap();
        let err = source.commit_offsets(&active, &[commit]).await.unwrap_err();
        assert!(is_terminal_commit_error(&err));
        revocation.complete(RevocationOutcome::Aborted);
        wait_for(|| state.unassigned.lock().unwrap().len() == 1).await;

        // Буфер отозванной партиции p1 не должен отправляться после Revoked;
        // запись удержанной партиции p0 доставляется и коммитится.
        let batch = match source.next_event().await.unwrap().unwrap() {
            KafkaSourceEvent::Records(batch) => batch,
            other => panic!("ожидались записи p0, получено {other:?}"),
        };
        assert_eq!(batch.len(), 1);
        assert_eq!(batch[0].partition, partition(0));
        assert!(
            tokio::time::timeout(Duration::from_millis(30), source.next_event())
                .await
                .is_err()
        );
        source
            .commit_offsets(
                &active,
                &[KafkaCommitOffset::after_record(partition(0), KafkaOffset(0)).unwrap()],
            )
            .await
            .unwrap();
        assert_eq!(state.committed.lock().unwrap().len(), 1);
        source.shutdown().await;
    }

    #[tokio::test]
    async fn actor_drops_stale_backend_records_after_revoke_and_reassign() {
        let (backend, state) = MockBackend::new();
        let (reb_tx, reb_rx) = mpsc::unbounded_channel();
        let mut cfg = test_config();
        cfg.batch_limits.max_wait = Duration::from_millis(30);
        let source = RdkafkaKafkaSource::spawn(backend, cfg, reb_rx, CancellationToken::new());
        reb_tx
            .send(ContextRebalance::Assigned(assignment(1, &[0])))
            .unwrap();
        let gen1 = match source.next_event().await.unwrap().unwrap() {
            KafkaSourceEvent::Rebalance(RebalanceEvent::Assigned(a)) => a,
            other => panic!("ожидалось Assigned, получено {other:?}"),
        };
        assert_eq!(gen1.generation, 1);

        // Начинаем revoke p0: пока ждём RevocationWaiter, actor не читает backend (`revoking` не пуст).
        reb_tx
            .send(ContextRebalance::Revoke(vec![partition(0)]))
            .unwrap();
        let revocation = match source.next_event().await.unwrap().unwrap() {
            KafkaSourceEvent::Rebalance(RebalanceEvent::Revoked(token)) => token,
            other => panic!("ожидался Revoked, получено {other:?}"),
        };
        // Запись offset=5 остаётся в очереди backend от старого поколения 1.
        state.send(1, record(0, 5, 8));
        revocation.complete(RevocationOutcome::Appended);
        wait_for(|| state.unassigned.lock().unwrap().len() == 1).await;

        // Партиция p0 назначена повторно уже в поколении 2. Старая запись offset=5 из очереди
        // не должна попасть в батч или в учёт lag нового поколения.
        reb_tx
            .send(ContextRebalance::Assigned(assignment(2, &[0])))
            .unwrap();
        let gen2 = match source.next_event().await.unwrap().unwrap() {
            KafkaSourceEvent::Rebalance(RebalanceEvent::Assigned(a)) => a,
            other => panic!("ожидалось Assigned gen 2, получено {other:?}"),
        };
        assert_eq!(gen2.generation, 2);
        assert!(
            tokio::time::timeout(Duration::from_millis(60), source.next_event())
                .await
                .is_err(),
            "старая запись из backend queue не должна эмитироваться после повторного Assigned"
        );

        // Новая запись поколения 2 коммитится как next_offset=7, без «призрачного» offset=5.
        state.send(2, record(0, 6, 8));
        let batch = match source.next_event().await.unwrap().unwrap() {
            KafkaSourceEvent::Records(batch) => batch,
            other => panic!("ожидались записи gen 2, получено {other:?}"),
        };
        assert_eq!(batch.len(), 1);
        assert_eq!(batch[0].offset, KafkaOffset(6));
        source
            .commit_offsets(
                &gen2,
                &[KafkaCommitOffset::after_record(partition(0), KafkaOffset(6)).unwrap()],
            )
            .await
            .unwrap();
        {
            let commits = state.committed.lock().unwrap();
            assert_eq!(commits.len(), 1);
            assert_eq!(commits[0].len(), 1);
            assert_eq!(commits[0][0].next_offset, KafkaOffset(7));
        }
        source.shutdown().await;
    }

    #[cfg(all(feature = "arrow", feature = "schemas"))]
    #[tokio::test]
    async fn actor_metrics_clear_in_flight_on_commit_and_revoke() {
        use rouse_telemetry::MetricsCollector;

        use crate::KafkaPullStats;
        use crate::telemetry::KafkaMetrics;

        let metrics = Arc::new(KafkaMetrics::new(Arc::new(KafkaPullStats::default())));
        let handle = metrics.register_source();
        let collector: Arc<dyn MetricsCollector> = metrics.clone();

        let (backend, state) = MockBackend::new();
        let (reb_tx, reb_rx) = mpsc::unbounded_channel();
        let mut cfg = test_config();
        cfg.batch_limits.max_wait = Duration::from_millis(30);
        let source = RdkafkaKafkaSource::spawn_with_slot(
            backend,
            cfg,
            reb_rx,
            CancellationToken::new(),
            Some(handle.clone()),
        );
        reb_tx
            .send(ContextRebalance::Assigned(assignment(1, &[0, 1])))
            .unwrap();
        let gen1 = match source.next_event().await.unwrap().unwrap() {
            KafkaSourceEvent::Rebalance(RebalanceEvent::Assigned(a)) => a,
            other => panic!("ожидалось Assigned, получено {other:?}"),
        };

        state.send(1, record(0, 0, 100));
        state.send(1, record(1, 0, 200));
        let batch = match source.next_event().await.unwrap().unwrap() {
            KafkaSourceEvent::Records(batch) => batch,
            other => panic!("ожидались записи, получено {other:?}"),
        };
        assert_eq!(batch.len(), 2);

        let mut out = String::new();
        collector.collect(&mut out);
        assert!(out.contains("rouse_kafka_assigned_partitions 2\n"), "{out}");
        assert!(out.contains("rouse_kafka_in_flight_records 2\n"), "{out}");
        assert!(out.contains("rouse_kafka_in_flight_bytes 300\n"), "{out}");

        source
            .commit_offsets(
                &gen1,
                &[KafkaCommitOffset::after_record(partition(0), KafkaOffset(0)).unwrap()],
            )
            .await
            .unwrap();
        out.clear();
        collector.collect(&mut out);
        assert!(out.contains("rouse_kafka_in_flight_records 1\n"), "{out}");
        assert!(out.contains("rouse_kafka_in_flight_bytes 200\n"), "{out}");

        reb_tx
            .send(ContextRebalance::Revoke(vec![partition(1)]))
            .unwrap();
        let revocation = match source.next_event().await.unwrap().unwrap() {
            KafkaSourceEvent::Rebalance(RebalanceEvent::Revoked(token)) => token,
            other => panic!("ожидался Revoked, получено {other:?}"),
        };
        revocation.complete(RevocationOutcome::Appended);
        wait_for(|| state.unassigned.lock().unwrap().len() == 1).await;
        out.clear();
        collector.collect(&mut out);
        assert!(out.contains("rouse_kafka_assigned_partitions 1\n"), "{out}");
        assert!(out.contains("rouse_kafka_in_flight_records 0\n"), "{out}");
        assert!(out.contains("rouse_kafka_in_flight_bytes 0\n"), "{out}");

        source.shutdown().await;
        drop(source);
        drop(handle);
        out.clear();
        collector.collect(&mut out);
        assert!(out.contains("rouse_kafka_assigned_partitions 0\n"), "{out}");
        assert!(!out.contains("rouse_kafka_consumer_lag_records "), "{out}");
    }

    #[tokio::test]
    async fn actor_accepts_queued_records_of_retained_partition_after_incremental_assign() {
        let (backend, state) = MockBackend::new();
        let (reb_tx, reb_rx) = mpsc::unbounded_channel();
        let mut cfg = test_config();
        cfg.batch_limits.max_wait = Duration::from_millis(30);
        let source = RdkafkaKafkaSource::spawn(backend, cfg, reb_rx, CancellationToken::new());
        reb_tx
            .send(ContextRebalance::Assigned(assignment(1, &[0])))
            .unwrap();
        let gen1 = match source.next_event().await.unwrap().unwrap() {
            KafkaSourceEvent::Rebalance(RebalanceEvent::Assigned(a)) => a,
            other => panic!("ожидалось Assigned gen 1, получено {other:?}"),
        };

        // Приостанавливаем p0, чтобы запись offset=0 гарантированно осталась в backend queue.
        source.pause(&gen1, &[partition(0)]).await.unwrap();
        state.send(1, record(0, 0, 8));
        assert!(
            tokio::time::timeout(Duration::from_millis(30), source.next_event())
                .await
                .is_err(),
            "запись приостановленной p0 не должна читаться из backend queue"
        );

        // Cooperative incremental_assign добавляет p1, удерживая p0 в глобальном поколении 2.
        reb_tx
            .send(ContextRebalance::Assigned(assignment(2, &[0, 1])))
            .unwrap();
        let gen2 = match source.next_event().await.unwrap().unwrap() {
            KafkaSourceEvent::Rebalance(RebalanceEvent::Assigned(a)) => a,
            other => panic!("ожидалось Assigned gen 2, получено {other:?}"),
        };
        assert_eq!(gen2.generation, 2);

        // Записи непрерывно удержанной p0 сохраняют поколение 1, новой p1 — поколение 2.
        state.send(1, record(0, 1, 8));
        state.send(2, record(1, 0, 8));
        let mut batch = Vec::new();
        while batch.len() < 3 {
            match source.next_event().await.unwrap().unwrap() {
                KafkaSourceEvent::Records(mut records) => batch.append(&mut records),
                other => panic!("ожидались записи p0 и p1, получено {other:?}"),
            }
        }
        assert_eq!(batch.len(), 3);
        let mut positions: Vec<_> = batch
            .iter()
            .map(|r| (r.partition.clone(), r.offset))
            .collect();
        positions.sort_by(|a, b| {
            (&a.0.topic, a.0.partition, a.1.0).cmp(&(&b.0.topic, b.0.partition, b.1.0))
        });
        assert_eq!(
            positions,
            vec![
                (partition(0), KafkaOffset(0)),
                (partition(0), KafkaOffset(1)),
                (partition(1), KafkaOffset(0)),
            ]
        );

        // Все записи обеих партиций коммитятся без пропуска p0:offset=0.
        source
            .commit_offsets(
                &gen2,
                &[
                    KafkaCommitOffset::after_record(partition(0), KafkaOffset(1)).unwrap(),
                    KafkaCommitOffset::after_record(partition(1), KafkaOffset(0)).unwrap(),
                ],
            )
            .await
            .unwrap();
        {
            let commits = state.committed.lock().unwrap();
            assert_eq!(commits.len(), 1);
            assert_eq!(commits[0].len(), 2);
            assert_eq!(commits[0][0].partition, partition(0));
            assert_eq!(commits[0][0].next_offset, KafkaOffset(2));
            assert_eq!(commits[0][1].partition, partition(1));
            assert_eq!(commits[0][1].next_offset, KafkaOffset(1));
        }
        source.shutdown().await;
    }

    #[tokio::test]
    async fn actor_shutdown_completes_under_full_event_channel() {
        let (backend, state) = MockBackend::new();
        let (reb_tx, reb_rx) = mpsc::unbounded_channel();
        let mut cfg = test_config();
        cfg.lag_limits.channel_capacity = 1;
        cfg.batch_limits.max_records = 1;
        cfg.lag_limits.max_in_flight_records = 1_000;
        let source = RdkafkaKafkaSource::spawn(backend, cfg, reb_rx, CancellationToken::new());
        reb_tx
            .send(ContextRebalance::Assigned(assignment(1, &[0])))
            .unwrap();
        // Никто не читает next_event: канал событий переполняется, actor встаёт на reserve().
        for offset in 0..16 {
            state.send(1, record(0, offset, 8));
        }
        tokio::time::sleep(Duration::from_millis(30)).await;
        tokio::time::timeout(Duration::from_secs(1), source.shutdown())
            .await
            .expect("shutdown завис при полном канале событий");
        assert!(state.committed.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn actor_ignores_stale_revoke_finished_after_reassign() {
        let (backend, state) = MockBackend::new();
        let (reb_tx, reb_rx) = mpsc::unbounded_channel();
        let source =
            RdkafkaKafkaSource::spawn(backend, test_config(), reb_rx, CancellationToken::new());
        reb_tx
            .send(ContextRebalance::Assigned(assignment(1, &[0, 1])))
            .unwrap();
        let gen1 = match source.next_event().await.unwrap().unwrap() {
            KafkaSourceEvent::Rebalance(RebalanceEvent::Assigned(a)) => a,
            other => panic!("ожидалось Assigned gen 1, получено {other:?}"),
        };
        assert_eq!(gen1.generation, 1);

        // Начинаем revoke [p0, p1]: токен отзыва получен агентом, но решение ещё не принято.
        reb_tx
            .send(ContextRebalance::Revoke(vec![partition(0), partition(1)]))
            .unwrap();
        let revocation = match source.next_event().await.unwrap().unwrap() {
            KafkaSourceEvent::Rebalance(RebalanceEvent::Revoked(token)) => token,
            other => panic!("ожидался Revoked, получено {other:?}"),
        };

        // До завершения старого revoke приходит новое назначение тех же партиций (gen 2).
        reb_tx
            .send(ContextRebalance::Assigned(assignment(2, &[0, 1])))
            .unwrap();
        let gen2 = match source.next_event().await.unwrap().unwrap() {
            KafkaSourceEvent::Rebalance(RebalanceEvent::Assigned(a)) => a,
            other => panic!("ожидалось Assigned gen 2, получено {other:?}"),
        };
        assert_eq!(gen2.generation, 2);

        // Запоздалый RevokeFinished от старого отзыва не должен снимать с назначения
        // партиции, которые уже активно переназначены новым поколением.
        revocation.complete(RevocationOutcome::Appended);
        tokio::time::sleep(Duration::from_millis(150)).await;

        {
            let unassigned = state.unassigned.lock().unwrap();
            assert!(
                unassigned.is_empty(),
                "запоздалый RevokeFinished вызвал incremental_unassign переназначенных партиций: {unassigned:?}"
            );
        }
        source.shutdown().await;
    }

    #[tokio::test]
    async fn actor_resumes_callback_paused_partitions_on_assign() {
        let (backend, state) = MockBackend::new();
        // Состояние после base_consumer.pause(tpl) в rebalance-callback (backend.rs):
        // партиции уже стоят на паузе в librdkafka, но ActorState.agent_paused о них не знает.
        backend
            .pause(&[partition(0), partition(1)])
            .expect("pause в моке не падает");
        let (reb_tx, reb_rx) = mpsc::unbounded_channel();
        let source =
            RdkafkaKafkaSource::spawn(backend, test_config(), reb_rx, CancellationToken::new());

        reb_tx
            .send(ContextRebalance::Assigned(assignment(2, &[0, 1])))
            .unwrap();
        let gen2 = match source.next_event().await.unwrap().unwrap() {
            KafkaSourceEvent::Rebalance(RebalanceEvent::Assigned(a)) => a,
            other => panic!("ожидалось Assigned gen 2, получено {other:?}"),
        };
        assert_eq!(gen2.generation, 2);

        // При новом назначении партиции вне agent_paused обязаны быть возобновлены,
        // иначе librdkafka оставит их на паузе навсегда.
        let mut resumed: Vec<KafkaPartition> = state
            .resumed
            .lock()
            .unwrap()
            .iter()
            .flatten()
            .cloned()
            .collect();
        resumed.sort_by_key(|p| p.partition);
        assert_eq!(resumed, vec![partition(0), partition(1)]);
        source.shutdown().await;
    }

    #[tokio::test]
    async fn actor_revoke_finished_with_stale_epoch_does_not_unassign_new_revoke_wave() {
        let (backend, state) = MockBackend::new();
        let (reb_tx, reb_rx) = mpsc::unbounded_channel();
        let source =
            RdkafkaKafkaSource::spawn(backend, test_config(), reb_rx, CancellationToken::new());
        reb_tx
            .send(ContextRebalance::Assigned(assignment(1, &[0, 1])))
            .unwrap();
        let _ = source.next_event().await.unwrap();

        // Первая волна revoke p0.
        reb_tx
            .send(ContextRebalance::Revoke(vec![partition(0)]))
            .unwrap();
        let rev1 = match source.next_event().await.unwrap().unwrap() {
            KafkaSourceEvent::Rebalance(RebalanceEvent::Revoked(token)) => token,
            _ => unreachable!(),
        };
        // p0 переназначена в gen 2 и тут же отозвана уже второй волной revoke (epoch 2).
        reb_tx
            .send(ContextRebalance::Assigned(assignment(2, &[0])))
            .unwrap();
        let _ = source.next_event().await.unwrap();
        reb_tx
            .send(ContextRebalance::Revoke(vec![partition(0)]))
            .unwrap();
        let rev2 = match source.next_event().await.unwrap().unwrap() {
            KafkaSourceEvent::Rebalance(RebalanceEvent::Revoked(token)) => token,
            _ => unreachable!(),
        };

        // Запоздалый результат ПЕРВОЙ эпохи не должен снять p0 во время второго отзыва.
        rev1.complete(RevocationOutcome::Appended);
        tokio::time::sleep(Duration::from_millis(60)).await;
        assert!(state.unassigned.lock().unwrap().is_empty());

        // Завершение второй эпохи штатно снимает партицию ровно один раз.
        rev2.complete(RevocationOutcome::Appended);
        wait_for(|| state.unassigned.lock().unwrap().len() == 1).await;
        assert_eq!(state.unassigned.lock().unwrap()[0], vec![partition(0)]);
        source.shutdown().await;
    }

    #[tokio::test]
    async fn actor_revoke_finished_unassign_error_does_not_wedge_recv_or_reassigned_partitions() {
        let (backend, state) = MockBackend::new();
        state.unassign_fails.store(true, Ordering::Relaxed);
        let (reb_tx, reb_rx) = mpsc::unbounded_channel();
        let source =
            RdkafkaKafkaSource::spawn(backend, test_config(), reb_rx, CancellationToken::new());
        reb_tx
            .send(ContextRebalance::Assigned(assignment(1, &[0, 1])))
            .unwrap();
        let gen1 = match source.next_event().await.unwrap().unwrap() {
            KafkaSourceEvent::Rebalance(RebalanceEvent::Assigned(a)) => a,
            _ => unreachable!(),
        };

        reb_tx
            .send(ContextRebalance::Revoke(vec![partition(0), partition(1)]))
            .unwrap();
        let token = match source.next_event().await.unwrap().unwrap() {
            KafkaSourceEvent::Rebalance(RebalanceEvent::Revoked(token)) => token,
            _ => unreachable!(),
        };
        // До завершения revoke p1 переназначена: снимать нужно только p0, а при ошибке
        // unassign actor не должен зависнуть в `revoking` навсегда.
        reb_tx
            .send(ContextRebalance::Assigned(assignment(2, &[1])))
            .unwrap();
        let _ = source.next_event().await.unwrap();
        token.complete(RevocationOutcome::Appended);
        tokio::time::sleep(Duration::from_millis(60)).await;

        // Чтение продолжает работать (revoking очищен, не завис).
        state.send(2, record(1, 5, 8));
        let batch = tokio::time::timeout(Duration::from_millis(300), source.next_event())
            .await
            .expect("actor завис после ошибки incremental_unassign")
            .unwrap()
            .unwrap();
        assert!(matches!(batch, KafkaSourceEvent::Records(_)));
        assert!(gen1.generation < 2);
        source.shutdown().await;
    }

    #[tokio::test]
    async fn actor_assign_failed_clears_failed_partitions_from_active_state() {
        let (backend, state) = MockBackend::new();
        let (reb_tx, reb_rx) = mpsc::unbounded_channel();
        let source =
            RdkafkaKafkaSource::spawn(backend, test_config(), reb_rx, CancellationToken::new());
        reb_tx
            .send(ContextRebalance::Assigned(assignment(1, &[0, 1])))
            .unwrap();
        let _ = source.next_event().await.unwrap();

        reb_tx
            .send(ContextRebalance::AssignFailed {
                partitions: vec![partition(0)],
                message: "injected incremental_assign failure".to_owned(),
            })
            .unwrap();
        // p0 больше не назначена actor: записи с поколением 1 для p0 отбрасываются, а p1 работает.
        tokio::time::sleep(Duration::from_millis(30)).await;
        state.send(1, record(0, 0, 8));
        state.send(1, record(1, 0, 8));
        let batch = tokio::time::timeout(Duration::from_secs(1), source.next_event())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        match batch {
            KafkaSourceEvent::Records(records) => {
                assert_eq!(records.len(), 1);
                assert_eq!(records[0].partition, partition(1));
            }
            other => panic!("ожидались записи только p1, получено {other:?}"),
        }
        assert!(state.unassigned.lock().unwrap().is_empty());
        source.shutdown().await;
    }

    #[tokio::test]
    async fn actor_cancel_during_recv_stops_without_unassign_all() {
        let (backend, state) = MockBackend::new();
        let (reb_tx, reb_rx) = mpsc::unbounded_channel();
        let cancel = CancellationToken::new();
        let source = RdkafkaKafkaSource::spawn(backend, test_config(), reb_rx, cancel.clone());
        reb_tx
            .send(ContextRebalance::Assigned(assignment(1, &[0])))
            .unwrap();
        let _ = source.next_event().await.unwrap();

        // Актор уже спит в backend.recv(): отменяем источник и сразу будим recv ошибкой Stopped.
        tokio::time::sleep(Duration::from_millis(30)).await;
        cancel.cancel();
        state.close_rx.store(true, Ordering::Relaxed);
        state.close_notify.notify_waiters();

        tokio::time::timeout(Duration::from_secs(1), async {
            while source.next_event().await.unwrap().is_some() {}
        })
        .await
        .expect("actor не завершился после отмены");
        assert_eq!(state.unassign_all_calls.load(Ordering::Relaxed), 0);
        assert!(state.unassigned.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn actor_deferred_retry_completes_failed_incremental_unassign() {
        let (backend, state) = MockBackend::new();
        // Первые две попытки в RevokeFinished падают, третья (первый отложенный повтор) успешна.
        state.unassign_fail_remaining.store(2, Ordering::Relaxed);
        let (reb_tx, reb_rx) = mpsc::unbounded_channel();
        let source =
            RdkafkaKafkaSource::spawn(backend, test_config(), reb_rx, CancellationToken::new());
        reb_tx
            .send(ContextRebalance::Assigned(assignment(1, &[0])))
            .unwrap();
        let _ = source.next_event().await.unwrap();

        reb_tx
            .send(ContextRebalance::Revoke(vec![partition(0)]))
            .unwrap();
        let token = match source.next_event().await.unwrap().unwrap() {
            KafkaSourceEvent::Rebalance(RebalanceEvent::Revoked(token)) => token,
            _ => unreachable!(),
        };
        token.complete(RevocationOutcome::Appended);

        // Отложенный повтор по таймеру (~100 мс) снимает партицию в backend без потери отзыва.
        wait_for(|| state.unassigned.lock().unwrap().len() == 1).await;
        assert_eq!(state.unassigned.lock().unwrap()[0], vec![partition(0)]);
        // Повторов сверх успешного нет и `unassign_all` не понадобился.
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert_eq!(state.unassigned.lock().unwrap().len(), 1);
        assert_eq!(state.unassign_all_calls.load(Ordering::Relaxed), 0);
        source.shutdown().await;
    }

    #[tokio::test]
    async fn actor_forces_subscription_recovery_after_exhausted_unassign_retries() {
        let (backend, state) = MockBackend::new();
        state.unassign_fails.store(true, Ordering::Relaxed);
        let (reb_tx, reb_rx) = mpsc::unbounded_channel();
        let source =
            RdkafkaKafkaSource::spawn(backend, test_config(), reb_rx, CancellationToken::new());
        reb_tx
            .send(ContextRebalance::Assigned(assignment(1, &[0, 1])))
            .unwrap();
        let gen1 = match source.next_event().await.unwrap().unwrap() {
            KafkaSourceEvent::Rebalance(RebalanceEvent::Assigned(a)) => a,
            _ => unreachable!(),
        };

        reb_tx
            .send(ContextRebalance::Revoke(vec![partition(0)]))
            .unwrap();
        let token = match source.next_event().await.unwrap().unwrap() {
            KafkaSourceEvent::Rebalance(RebalanceEvent::Revoked(token)) => token,
            _ => unreachable!(),
        };
        token.complete(RevocationOutcome::Appended);

        // После 2 начальных + 3 отложенных сбоев (~700 мс) выполняется принудительное
        // полное восстановление подписки (unassign_all + повторный subscribe).
        wait_for(|| state.unassign_all_calls.load(Ordering::Relaxed) >= 1).await;
        wait_for(|| state.subscribe_calls.load(Ordering::Relaxed) >= 2).await;

        // Забытая партиция p0 больше не считается активной в actor: старый commit отклонён.
        let commit = KafkaCommitOffset::after_record(partition(0), KafkaOffset(0)).unwrap();
        let err = source
            .commit_offsets(&gen1, std::slice::from_ref(&commit))
            .await
            .unwrap_err();
        assert!(
            is_terminal_commit_error(&err),
            "ожидался terminal commit err, получено {err:?}"
        );

        // Источник жив и принимает новое назначение (а p1 не «забыта» на паузе в actor).
        reb_tx
            .send(ContextRebalance::Assigned(assignment(2, &[0, 1])))
            .unwrap();
        let gen2 = match source.next_event().await.unwrap().unwrap() {
            KafkaSourceEvent::Rebalance(RebalanceEvent::Assigned(a)) => a,
            _ => unreachable!(),
        };
        source.shutdown().await;
        assert_eq!(gen2.generation, 2);
    }
}
