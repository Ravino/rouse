//! Дисковый append-only WAL с group `fdatasync`, атомарными чекпоинтами, retention и DLQ.
//!
//! - [`WalOutbox`] реализует контракт [`Outbox`] через выделенный actor-поток, не блокируя
//!   Tokio-воркеры на дисковых операциях.
//! - Конкурентные `append` объединяются в группу синхронизации с единым `sync_data()` на группу.
//! - Admission ограничивается байтовыми и штучными пермитами с гистерезисом high/low watermark;
//!   при исчерпании возвращается retryable [`OutboxError::StorageFull`].

mod actor;
mod checkpoint;
mod dedup;
mod frame;
mod metrics;

use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::TrySendError;
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;
use std::time::Duration;

use arc_swap::ArcSwap;
use bytes::Bytes;
use tokio::sync::oneshot;

use rouse_core::{BatchId, BatchMetadata};

use crate::error::OutboxError;
use crate::outbox::{
    Checkpoint, DlqEntry, DlqReason, Durability, NewOutboxEntry, Outbox, OutboxAck, OutboxCursor,
    OutboxEntry, ReadLimits, RecoveryState,
};

pub use metrics::WalMetrics;

use actor::{AdmissionController, Command, HeldPermits, spawn_actor};
use frame::encode_metadata_block;

/// Конфигурация дискового WAL.
#[derive(Debug, Clone)]
pub struct WalConfig {
    /// Каталог размещения сегментов, чекпоинта и DLQ-журнала.
    pub dir: PathBuf,
    /// Максимальный объём незавершённых данных на диске в байтах.
    pub max_wal_bytes: u64,
    /// Максимальное число незавершённых батчей.
    pub max_pending_batches: u64,
    /// Верхний порог watermark в процентах от `max_wal_bytes` (80 по умолчанию).
    pub high_watermark_pct: u8,
    /// Нижний порог watermark в процентах: до него действует гистерезис после перегрузки.
    pub low_watermark_pct: u8,
    /// Максимальный размер одного сегмента до ротации.
    pub max_segment_bytes: u64,
    /// Максимальный возраст активного сегмента до ротации.
    pub max_segment_age: Duration,
    /// Максимальный допустимый размер кадра при записи и восстановлении.
    pub max_frame_bytes: u64,
    /// Максимум команд в одной группе синхронизации.
    pub group_commit_max_commands: usize,
    /// Максимум байт в одной группе синхронизации.
    pub group_commit_max_bytes: u64,
    /// Окно объединения конкурентных `GroupSync`-записей перед единым `fdatasync`.
    pub group_sync_delay: Duration,
    /// Интервал фонового группового `fdatasync` несинхронизированных `Relaxed` записей
    /// (`Duration::ZERO` отключает фоновый таймер).
    pub relaxed_sync_interval: Duration,
    /// Ёмкость bounded-очереди команд к actor-потоку.
    pub command_queue_capacity: usize,
    /// Максимальное число `BatchId` в окне durable-дедупликации (28 байт на запись на диске).
    /// При превышении порога `dedup.log` компактифицируется, старые ID вытесняются.
    pub dedup_window_entries: usize,
}

impl WalConfig {
    /// Создаёт конфигурацию по умолчанию для указанного каталога и лимита байт.
    pub fn new(dir: impl Into<PathBuf>, max_wal_bytes: u64) -> Self {
        Self {
            dir: dir.into(),
            max_wal_bytes,
            ..Self::default()
        }
    }

    fn validate(&self) -> Result<(), OutboxError> {
        if self.max_wal_bytes == 0 {
            return Err(OutboxError::Codec(
                "max_wal_bytes должен быть положительным".to_owned(),
            ));
        }
        if self.max_segment_bytes == 0 || self.max_frame_bytes < 256 {
            return Err(OutboxError::Codec(
                "max_segment_bytes > 0 и max_frame_bytes >= 256 обязательны".to_owned(),
            ));
        }
        if self.max_frame_bytes > self.max_wal_bytes {
            return Err(OutboxError::Codec(
                "max_frame_bytes не должен превышать max_wal_bytes".to_owned(),
            ));
        }
        if self.group_commit_max_commands == 0 || self.command_queue_capacity == 0 {
            return Err(OutboxError::Codec(
                "размер группы и очереди команд должен быть положительным".to_owned(),
            ));
        }
        Ok(())
    }
}

impl Default for WalConfig {
    fn default() -> Self {
        Self {
            dir: PathBuf::from("/var/lib/rouse/outbox"),
            max_wal_bytes: 8 << 30,
            max_pending_batches: 65_536,
            high_watermark_pct: 80,
            low_watermark_pct: 50,
            max_segment_bytes: 64 << 20,
            max_segment_age: Duration::from_secs(300),
            max_frame_bytes: 64 << 20,
            group_commit_max_commands: 128,
            group_commit_max_bytes: 4 << 20,
            group_sync_delay: Duration::from_millis(1),
            relaxed_sync_interval: Duration::from_millis(200),
            command_queue_capacity: 4096,
            dedup_window_entries: 1_000_000,
        }
    }
}

struct WalInner {
    tx: std::sync::mpsc::SyncSender<Command>,
    dir: PathBuf,
    published: Arc<ArcSwap<Checkpoint>>,
    permits: Arc<AdmissionController>,
    stopped: AtomicBool,
    actor_stopped: Arc<AtomicBool>,
    quarantined_count: u64,
    max_frame_bytes: u64,
    metrics: Arc<WalMetrics>,
    handle: Mutex<Option<JoinHandle<()>>>,
    /// OS-блокировка `.lock` удерживается, пока жив хотя бы один хендл `WalOutbox`.
    _lock_file: std::fs::File,
}

/// Дисковая реализация [`Outbox`] на append-only сегментах WAL.
///
/// Клонирование дешёвое и разделяет один actor-поток и один набор пермитов.
#[derive(Clone)]
pub struct WalOutbox {
    inner: Arc<WalInner>,
}

impl WalOutbox {
    /// Открывает WAL в каталоге `config.dir` и восстанавливает состояние с последнего чекпоинта.
    pub async fn open(config: WalConfig) -> Result<Self, OutboxError> {
        Self::open_with_metrics(config, Arc::new(WalMetrics::new())).await
    }

    /// Открывает WAL с внешним разделяемым набором [`WalMetrics`].
    pub async fn open_with_metrics(
        config: WalConfig,
        metrics: Arc<WalMetrics>,
    ) -> Result<Self, OutboxError> {
        config.validate()?;
        std::fs::create_dir_all(&config.dir)?;
        let lock_file = std::fs::OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(config.dir.join(".lock"))?;
        rustix::fs::flock(
            &lock_file,
            rustix::fs::FlockOperation::NonBlockingLockExclusive,
        )
        .map_err(|err| {
            if err.kind() == std::io::ErrorKind::WouldBlock {
                OutboxError::Locked(config.dir.clone())
            } else {
                OutboxError::Io(err.into())
            }
        })?;
        let published = Arc::new(ArcSwap::from_pointee(Checkpoint {
            last_sequence: 0,
            contiguous_sequence: 0,
            pending_count: 0,
            dlq_count: 0,
            pending_bytes: 0,
            oldest_unacked_unix_ms: None,
        }));
        let permits = Arc::new(AdmissionController::new(&config));
        let actor_stopped = Arc::new(AtomicBool::new(false));
        let (tx, rx) = std::sync::mpsc::sync_channel(config.command_queue_capacity);
        let (ready_tx, ready_rx) = oneshot::channel();
        let handle = spawn_actor(
            config.clone(),
            Arc::clone(&published),
            Arc::clone(&permits),
            rx,
            ready_tx,
            Arc::clone(&actor_stopped),
            Arc::clone(&metrics),
        )?;
        let quarantined_count = ready_rx
            .await
            .map_err(|_| OutboxError::Codec("actor WAL завершился при инициализации".into()))??;
        Ok(Self {
            inner: Arc::new(WalInner {
                tx,
                dir: config.dir,
                published,
                permits,
                stopped: AtomicBool::new(false),
                actor_stopped,
                quarantined_count,
                max_frame_bytes: config.max_frame_bytes,
                metrics,
                handle: Mutex::new(Some(handle)),
                _lock_file: lock_file,
            }),
        })
    }

    /// Возвращает разделяемый набор метрик `fdatasync` этого WAL.
    pub fn metrics(&self) -> Arc<WalMetrics> {
        Arc::clone(&self.inner.metrics)
    }

    /// Открывает WAL с параметрами по умолчанию для указанного лимита байт.
    pub async fn with_limits(
        dir: impl Into<PathBuf>,
        max_wal_bytes: u64,
    ) -> Result<Self, OutboxError> {
        Self::open(WalConfig::new(dir, max_wal_bytes)).await
    }

    /// Возвращает каталог размещения сегментов и служебных журналов WAL.
    pub fn dir(&self) -> &std::path::Path {
        &self.inner.dir
    }

    /// Возвращает идемпотентное подтверждение уже записанного батча по `BatchId`, если он известен.
    pub async fn lookup_batch(&self, batch_id: BatchId) -> Option<OutboxAck> {
        if self.inner.actor_stopped.load(Ordering::Acquire) {
            return None;
        }
        let (reply_tx, reply_rx) = oneshot::channel();
        if self
            .inner
            .tx
            .try_send(Command::Lookup {
                batch_id,
                reply: reply_tx,
            })
            .is_err()
        {
            return None;
        }
        reply_rx.await.ok().flatten()
    }

    /// Возвращает копию durable DLQ-записей для наблюдаемости и тестов.
    pub async fn dlq_entries(&self) -> Result<Vec<DlqEntry>, OutboxError> {
        let (reply_tx, reply_rx) = oneshot::channel();
        self.send_command(Command::DlqEntries { reply: reply_tx })?;
        reply_rx.await.map_err(|_| OutboxError::Stopped)
    }

    /// Текущий занятый объём незавершённых данных в байтах (для метрик и тестов).
    pub fn used_bytes(&self) -> u64 {
        self.inner.permits.used_bytes()
    }

    /// Число повреждённых сегментов, перемещённых в карантин при последнем восстановлении.
    pub fn quarantined_count(&self) -> u64 {
        self.inner.quarantined_count
    }

    /// Принудительно выполняет `fdatasync` активного сегмента.
    pub async fn flush(&self) -> Result<(), OutboxError> {
        let (reply_tx, reply_rx) = oneshot::channel();
        self.send_command(Command::Flush { reply: reply_tx })?;
        reply_rx.await.map_err(|_| OutboxError::Stopped)?
    }

    /// Инъецирует однократный сбой записи для тестов устойчивости к ENOSPC/short-write.
    #[cfg(test)]
    pub(crate) async fn inject_fault(&self, fault: actor::FaultKind) {
        let (reply_tx, reply_rx) = oneshot::channel();
        self.send_command(Command::InjectFault {
            fault,
            reply: reply_tx,
        })
        .unwrap();
        reply_rx.await.unwrap();
    }

    /// Заставляет следующий откат хвоста завершиться ошибкой (проверка fail-stop).
    #[cfg(test)]
    pub(crate) async fn set_fail_rollback(&self) {
        let (reply_tx, reply_rx) = oneshot::channel();
        self.send_command(Command::SetRollbackFailure { reply: reply_tx })
            .unwrap();
        reply_rx.await.unwrap();
    }

    /// Обязательный drain при graceful shutdown: прекращает приём новых записей,
    /// дожидается завершения всех принятых команд, синхронизирует сегмент и DLQ и пишет чекпоинт.
    pub async fn shutdown(&self) -> Result<(), OutboxError> {
        if self.inner.stopped.swap(true, Ordering::AcqRel) {
            return Ok(());
        }
        let (reply_tx, reply_rx) = oneshot::channel();
        if self
            .inner
            .tx
            .send(Command::Shutdown { reply: reply_tx })
            .is_err()
        {
            return Ok(());
        }
        let res = reply_rx.await.map_err(|_| OutboxError::Stopped)?;
        let handle = self
            .inner
            .handle
            .lock()
            .ok()
            .and_then(|mut guard| guard.take());
        if let Some(handle) = handle {
            let _ = tokio::task::spawn_blocking(move || {
                let _ = handle.join();
            })
            .await;
        }
        res
    }

    fn send_command(&self, cmd: Command) -> Result<(), OutboxError> {
        if self.inner.actor_stopped.load(Ordering::Acquire) {
            return Err(OutboxError::Stopped);
        }
        match self.inner.tx.try_send(cmd) {
            Ok(()) => Ok(()),
            Err(TrySendError::Full(_)) => Err(OutboxError::StorageFull {
                requested: self.inner.max_frame_bytes,
                available: 0,
            }),
            Err(TrySendError::Disconnected(_)) => Err(OutboxError::Stopped),
        }
    }

    async fn append_inner(
        &self,
        entry: NewOutboxEntry,
        dlq: Option<DlqReason>,
    ) -> Result<OutboxAck, OutboxError> {
        if self.inner.stopped.load(Ordering::Acquire) {
            return Err(OutboxError::Stopped);
        }
        let (metadata_buf, version) = encode_metadata_block(
            &entry.metadata,
            entry.body_kind,
            &entry.columns,
            #[cfg(feature = "otel")]
            entry.trace_context.as_ref(),
            #[cfg(not(feature = "otel"))]
            None,
        )?;
        let frame_bytes = (frame::FIXED_HEADER_LEN + metadata_buf.len() + frame::CRC_LEN) as u64
            + entry.payload.len() as u64;
        if frame_bytes > self.inner.max_frame_bytes {
            return Err(OutboxError::StorageFull {
                requested: frame_bytes,
                available: self.inner.max_frame_bytes,
            });
        }
        let permits: HeldPermits = match self.inner.permits.try_admit(frame_bytes) {
            Ok(permits) => permits,
            Err(OutboxError::StorageFull {
                requested,
                available,
            }) => {
                // Идемпотентный повтор уже записанного батча не должен упираться в лимит ёмкости.
                if let Some(existing) = self.lookup_batch(entry.metadata.batch_id).await {
                    return Err(OutboxError::DuplicateBatch(existing.batch_id));
                }
                return Err(OutboxError::StorageFull {
                    requested,
                    available,
                });
            }
            Err(err) => return Err(err),
        };
        if self.inner.stopped.load(Ordering::Acquire) {
            return Err(OutboxError::Stopped);
        }
        let (reply_tx, reply_rx) = oneshot::channel();
        self.send_command(Command::Append {
            entry: Box::new(entry),
            encoded_metadata: metadata_buf,
            version,
            frame_bytes,
            permits,
            dlq,
            reply: reply_tx,
        })?;
        reply_rx.await.map_err(|_| OutboxError::Stopped)?
    }

    async fn append_entry(
        &self,
        entry: NewOutboxEntry,
        dlq: Option<DlqReason>,
    ) -> Result<OutboxAck, OutboxError> {
        #[cfg(feature = "otel")]
        {
            use rouse_telemetry::OtelSpan;
            use rouse_telemetry::OtelSpanKind;
            use rouse_telemetry::otel_span;

            let ambient = OtelSpan::from_tracing_span(tracing::Span::current(), None).context();
            let parent = entry.trace_context.clone().or(ambient);
            let span = otel_span!(OtelSpanKind::Internal, "rouse.wal.append", parent.as_ref());
            span.set_str("rouse.batch_id", &entry.metadata.batch_id.to_string());
            span.set_str(
                "rouse.durability",
                match entry.durability {
                    Durability::GroupSync => "group_sync",
                    Durability::Relaxed => "relaxed",
                },
            );
            span.set_bool("rouse.deduplicated", false);
            let mut entry = entry;
            if let Some(ctx) = span.context().or(parent) {
                entry.trace_context = Some(ctx);
            }
            let meta_len = frame::metadata_block_len(
                &entry.metadata,
                entry.body_kind,
                &entry.columns,
                entry.trace_context.as_ref(),
            )
            .map_err(|e| OutboxError::Codec(e.to_string()))?;
            span.set_u64(
                "rouse.frame_bytes",
                (frame::FIXED_HEADER_LEN + meta_len + frame::CRC_LEN) as u64
                    + entry.payload.len() as u64,
            );
            let result = span.instrument(self.append_inner(entry, dlq)).await;
            if let Err(err) = &result {
                if matches!(err, OutboxError::DuplicateBatch(_)) {
                    span.set_bool("rouse.deduplicated", true);
                }
                span.set_error(error_class(err));
            }
            result
        }
        #[cfg(not(feature = "otel"))]
        self.append_inner(entry, dlq).await
    }
}

/// Стабильный класс ошибки для атрибута `error.type` без текста ошибки и путей.
#[cfg(feature = "otel")]
fn error_class(err: &OutboxError) -> &'static str {
    match err {
        OutboxError::StorageFull { .. } => "storage_full",
        OutboxError::Stopped => "stopped",
        OutboxError::Locked(_) => "locked",
        OutboxError::DuplicateBatch(_) => "duplicate_batch",
        OutboxError::UnknownBatch(_) => "unknown_batch",
        OutboxError::CorruptFrame { .. } => "corrupt_frame",
        OutboxError::InvalidCursor(_) => "invalid_cursor",
        OutboxError::Io(_) => "io_error",
        OutboxError::Codec(_) => "codec_error",
        OutboxError::FrameOverflow => "frame_overflow",
        OutboxError::Broken(_) => "broken",
        OutboxError::InvalidTransition { .. } => "invalid_transition",
    }
}

impl Outbox for WalOutbox {
    async fn append(&self, entry: NewOutboxEntry) -> Result<OutboxAck, OutboxError> {
        self.append_entry(entry, None).await
    }

    async fn append_dlq(
        &self,
        entry: NewOutboxEntry,
        reason: DlqReason,
    ) -> Result<OutboxAck, OutboxError> {
        self.append_entry(entry, Some(reason)).await
    }

    async fn read(
        &self,
        cursor: OutboxCursor,
        limits: ReadLimits,
    ) -> Result<Vec<OutboxEntry>, OutboxError> {
        let (reply_tx, reply_rx) = oneshot::channel();
        self.send_command(Command::Read {
            cursor,
            limits,
            reply: reply_tx,
        })?;
        reply_rx.await.map_err(|_| OutboxError::Stopped)?
    }

    async fn mark_delivered(&self, batch_id: BatchId) -> Result<(), OutboxError> {
        if self.inner.actor_stopped.load(Ordering::Acquire) {
            return Err(OutboxError::Stopped);
        }
        let (reply_tx, reply_rx) = oneshot::channel();
        self.send_command(Command::MarkDelivered {
            batch_id,
            reply: reply_tx,
        })?;
        reply_rx.await.map_err(|_| OutboxError::Stopped)?
    }

    async fn mark_delivered_many(&self, batch_ids: &[BatchId]) -> Result<(), OutboxError> {
        if batch_ids.is_empty() {
            return Ok(());
        }
        if self.inner.actor_stopped.load(Ordering::Acquire) {
            return Err(OutboxError::Stopped);
        }
        let (reply_tx, reply_rx) = oneshot::channel();
        self.send_command(Command::MarkDeliveredMany {
            batch_ids: batch_ids.to_vec(),
            reply: reply_tx,
        })?;
        reply_rx.await.map_err(|_| OutboxError::Stopped)?
    }

    async fn lookup_batch(&self, batch_id: BatchId) -> Option<OutboxAck> {
        WalOutbox::lookup_batch(self, batch_id).await
    }

    async fn mark_dlq(&self, batch_id: BatchId, reason: DlqReason) -> Result<(), OutboxError> {
        if self.inner.actor_stopped.load(Ordering::Acquire) {
            return Err(OutboxError::Stopped);
        }
        let (reply_tx, reply_rx) = oneshot::channel();
        self.send_command(Command::MarkDlq {
            batch_id,
            reason,
            reply: reply_tx,
        })?;
        reply_rx.await.map_err(|_| OutboxError::Stopped)?
    }

    async fn checkpoint(&self) -> Result<Checkpoint, OutboxError> {
        Ok(*self.inner.published.load().as_ref())
    }

    async fn recover(&self) -> Result<RecoveryState, OutboxError> {
        let checkpoint = self.checkpoint().await?;
        Ok(RecoveryState {
            replayable_count: checkpoint.pending_count,
            checkpoint,
            quarantined_count: self.inner.quarantined_count,
        })
    }
}

/// Вспомогательная функция для тестов и ingress: создаёт новый батч с заданным payload.
pub fn new_wal_entry(
    batch_id: BatchId,
    metadata: BatchMetadata,
    payload: Bytes,
    durability: Durability,
) -> NewOutboxEntry {
    let mut metadata = metadata;
    metadata.batch_id = batch_id;
    NewOutboxEntry {
        metadata,
        payload,
        columns: Vec::new(),
        body_kind: crate::outbox::BodyKind::default(),
        durability,
        table_quota: crate::outbox::TableQuota::default(),
        #[cfg(feature = "otel")]
        trace_context: None,
    }
}

#[cfg(test)]
mod delivered_many_tests;
#[cfg(test)]
mod tests;
#[cfg(test)]
mod trace_tests;
