//! Точка записи admission в Outbox с маршрутизацией по `StreamRoute.storage`.
//!
//! `OutboxRouter` — только точка записи admission; `DeliveryLoop` работает напрямую на
//! конкретных сторах `WalOutbox` и `InMemoryOutbox` (поэтому `read`/`checkpoint`/`recover`
//! делегируются в дисковый WAL).

use std::sync::Arc;

use rouse_core::{BatchId, RouteTarget, SnapshotStore, StorageBackend};
use rouse_store::{
    Checkpoint, DlqReason, InMemoryOutbox, NewOutboxEntry, Outbox, OutboxAck, OutboxCursor,
    OutboxEntry, OutboxError, ReadLimits, RecoveryState, WalOutbox,
};

use super::normalize::PushNormalizer;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum StoreTarget {
    Disk,
    Memory,
}

/// Маршрутизатор записи Outbox между дисковым WAL и общим InMemory Outbox.
#[derive(Clone)]
pub struct OutboxRouter {
    disk: WalOutbox,
    memory: Option<Arc<InMemoryOutbox>>,
    snapshot_store: Option<Arc<SnapshotStore>>,
    normalizer: PushNormalizer,
}

impl OutboxRouter {
    /// Создаёт роутер с дисковым `disk`, опциональным общим `memory` и хранилищем маршрутов.
    pub fn new(
        disk: WalOutbox,
        memory: Option<Arc<InMemoryOutbox>>,
        snapshot_store: Arc<SnapshotStore>,
    ) -> Self {
        Self {
            disk,
            memory,
            snapshot_store: Some(snapshot_store),
            normalizer: PushNormalizer::new(),
        }
    }

    /// Создаёт роутер только для дискового WAL (для тестов и сборок без memory-маршрутов).
    pub fn from_disk(disk: WalOutbox) -> Self {
        Self {
            disk,
            memory: None,
            snapshot_store: None,
            normalizer: PushNormalizer::new(),
        }
    }

    /// Привязывает общий push-нормализатор к роутеру (используется `IngressCore`).
    pub fn with_normalizer(mut self, normalizer: PushNormalizer) -> Self {
        self.normalizer = normalizer;
        self
    }

    /// Возвращает привязанный push-нормализатор.
    pub(crate) fn normalizer(&self) -> PushNormalizer {
        self.normalizer.clone()
    }

    /// Возвращает дисковый WAL-хендл (для `DeliveryLoop` дискового стора и Kafka offset/dedup).
    pub fn disk_wal(&self) -> &WalOutbox {
        &self.disk
    }

    /// Возвращает общий `InMemoryOutbox`, если он создан на старте.
    pub fn memory(&self) -> Option<&Arc<InMemoryOutbox>> {
        self.memory.as_ref()
    }

    /// Выбирает физическое хранилище по актуальному `RouteSnapshot` маршрута.
    ///
    /// Неизвестный поток или отсутствующий `InMemoryOutbox` — всегда дисковый WAL, чтобы ошибки
    /// маршрутизации и совместимость по умолчанию обрабатывались как прежде.
    fn target_store(&self, stream: &str, target: RouteTarget) -> StoreTarget {
        if self.memory.is_none() || self.snapshot_store.is_none() {
            return StoreTarget::Disk;
        }
        let Some(snapshot_store) = self.snapshot_store.as_ref() else {
            return StoreTarget::Disk;
        };
        #[cfg(feature = "clickhouse")]
        let base = crate::router::normalize_stream_target(stream, target)
            .map(|(base, _)| base)
            .unwrap_or(stream);
        #[cfg(not(feature = "clickhouse"))]
        let base = base_stream_fallback(stream, target);

        let snapshot = snapshot_store.load();
        match snapshot.routes.streams.get(base) {
            Some(route) if route.storage == StorageBackend::Memory => StoreTarget::Memory,
            _ => StoreTarget::Disk,
        }
    }

    fn is_memory(&self, stream: &str, target: RouteTarget) -> bool {
        matches!(self.target_store(stream, target), StoreTarget::Memory) && self.memory.is_some()
    }
}

#[cfg(not(feature = "clickhouse"))]
fn base_stream_fallback(stream: &str, _target: RouteTarget) -> &str {
    if let Some((base, suffix)) = stream.rsplit_once('@')
        && !base.is_empty()
        && !suffix.is_empty()
        && suffix.bytes().all(|b| b.is_ascii_digit())
    {
        return base;
    }
    stream
}

impl From<WalOutbox> for OutboxRouter {
    fn from(disk: WalOutbox) -> Self {
        Self::from_disk(disk)
    }
}

impl Outbox for OutboxRouter {
    async fn append(&self, entry: NewOutboxEntry) -> Result<OutboxAck, OutboxError> {
        if self.is_memory(&entry.metadata.stream, entry.metadata.target)
            && let Some(memory) = self.memory.as_ref()
        {
            return <InMemoryOutbox as Outbox>::append(memory.as_ref(), entry).await;
        }
        <WalOutbox as Outbox>::append(&self.disk, entry).await
    }

    async fn append_dlq(
        &self,
        entry: NewOutboxEntry,
        reason: DlqReason,
    ) -> Result<OutboxAck, OutboxError> {
        if self.is_memory(&entry.metadata.stream, entry.metadata.target)
            && let Some(memory) = self.memory.as_ref()
        {
            return <InMemoryOutbox as Outbox>::append_dlq(memory.as_ref(), entry, reason).await;
        }
        <WalOutbox as Outbox>::append_dlq(&self.disk, entry, reason).await
    }

    async fn read(
        &self,
        cursor: OutboxCursor,
        limits: ReadLimits,
    ) -> Result<Vec<OutboxEntry>, OutboxError> {
        <WalOutbox as Outbox>::read(&self.disk, cursor, limits).await
    }

    async fn mark_delivered(&self, batch_id: BatchId) -> Result<(), OutboxError> {
        if let Some(memory) = self.memory.as_ref()
            && <InMemoryOutbox as Outbox>::lookup_batch(memory.as_ref(), batch_id)
                .await
                .is_some()
        {
            return <InMemoryOutbox as Outbox>::mark_delivered(memory.as_ref(), batch_id).await;
        }
        if <WalOutbox as Outbox>::lookup_batch(&self.disk, batch_id)
            .await
            .is_some()
        {
            return <WalOutbox as Outbox>::mark_delivered(&self.disk, batch_id).await;
        }
        if let Some(memory) = self.memory.as_ref() {
            return <InMemoryOutbox as Outbox>::mark_delivered(memory.as_ref(), batch_id).await;
        }
        <WalOutbox as Outbox>::mark_delivered(&self.disk, batch_id).await
    }

    async fn lookup_batch(&self, batch_id: BatchId) -> Option<OutboxAck> {
        if let Some(memory) = self.memory.as_ref()
            && let Some(ack) =
                <InMemoryOutbox as Outbox>::lookup_batch(memory.as_ref(), batch_id).await
        {
            return Some(ack);
        }
        <WalOutbox as Outbox>::lookup_batch(&self.disk, batch_id).await
    }

    async fn mark_dlq(&self, batch_id: BatchId, reason: DlqReason) -> Result<(), OutboxError> {
        if let Some(memory) = self.memory.as_ref()
            && <InMemoryOutbox as Outbox>::lookup_batch(memory.as_ref(), batch_id)
                .await
                .is_some()
        {
            return <InMemoryOutbox as Outbox>::mark_dlq(memory.as_ref(), batch_id, reason).await;
        }
        if <WalOutbox as Outbox>::lookup_batch(&self.disk, batch_id)
            .await
            .is_some()
        {
            return <WalOutbox as Outbox>::mark_dlq(&self.disk, batch_id, reason).await;
        }
        if let Some(memory) = self.memory.as_ref() {
            return <InMemoryOutbox as Outbox>::mark_dlq(memory.as_ref(), batch_id, reason).await;
        }
        <WalOutbox as Outbox>::mark_dlq(&self.disk, batch_id, reason).await
    }

    async fn checkpoint(&self) -> Result<Checkpoint, OutboxError> {
        <WalOutbox as Outbox>::checkpoint(&self.disk).await
    }

    async fn recover(&self) -> Result<RecoveryState, OutboxError> {
        <WalOutbox as Outbox>::recover(&self.disk).await
    }
}
