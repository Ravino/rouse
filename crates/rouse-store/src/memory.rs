use std::collections::{BTreeMap, HashMap, VecDeque};
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, Ordering};

use rouse_core::BatchId;

use crate::error::OutboxError;
use crate::outbox::{
    Checkpoint, DlqEntry, DlqReason, Durability, NewOutboxEntry, Outbox, OutboxAck, OutboxCursor,
    OutboxEntry, ReadLimits, RecoveryState, TableQuota,
};

/// Накладные расходы RAM на одну запись `InMemoryOutbox` (метаданные батча, строки и узлы индексов).
///
/// Учитывается вместе с длиной payload и `header_overhead_bytes`, чтобы лимит `max_bytes`
/// ограничивал реальную память очереди, а не только полезную нагрузку.
pub const ENTRY_RAM_OVERHEAD: u64 = 512;

/// Число DLQ-записей по умолчанию для [`InMemoryOutbox::new`].
const DEFAULT_MAX_DLQ_ENTRIES: usize = 65_536;

/// Жёсткий лимит bounded-кэша компактных `OutboxAck` завершённых батчей для `lookup_batch`.
/// Закрывает TOCTOU между `DuplicateBatch` в `append` и последующим `lookup_batch` в `IngressCore`
/// без удержания тяжёлых `metadata`/`payload` (8192 * размер `OutboxAck` + VecDeque — сотни КиБ).
const COMPLETED_ACK_CACHE_LIMIT: usize = 8192;

type CompletionListener = std::sync::Arc<dyn Fn(BatchId, OutboxCompletion) + Send + Sync>;

struct StoredEntry {
    entry: OutboxEntry,
    /// Учтённый при вставке размер кадра в RAM (`payload + header_overhead + ENTRY_RAM_OVERHEAD`).
    frame_bytes: u64,
}

struct State {
    next_sequence: u64,
    contiguous_sequence: u64,
    /// Удерживаемые в RAM байты только `Pending`-записей (при завершении освобождаются сразу).
    pending_bytes: u64,
    /// Карта активных `Pending`-записей: завершённые записи удаляются из неё и `by_batch_id`
    /// немедленно, чтобы тяжёлые `metadata`/`payload` не копились за застрявшим префиксом.
    entries: BTreeMap<u64, StoredEntry>,
    by_batch_id: HashMap<BatchId, u64>,
    /// Bounded FIFO-кэш последних `COMPLETED_ACK_CACHE_LIMIT` завершённых `OutboxAck` (без payload).
    completed_acks: HashMap<BatchId, OutboxAck>,
    completed_ack_order: VecDeque<BatchId>,
    /// Per-table учёт `Pending`: `stream -> (bytes, count)`.
    table_pending: HashMap<String, (u64, u64)>,
    dlq: VecDeque<DlqEntry>,
    total_dlq_count: u64,
    dlq_dropped: u64,
    completion_listener: Option<CompletionListener>,
}

/// Ограниченная RAM-реализация [`Outbox`] для маршрутов `storage = "memory"` и тестов.
///
/// Подтверждение записи (`OutboxAck.durability`) всегда `Durability::Relaxed`: кадр помещён
/// только в RAM-очередь и не переживает остановку процесса. При `mark_delivered`/`mark_dlq`
/// Память и квоты освобождаются немедленно, независимо от непрерывного префикса чекпоинта.
/// При заполненном RAM-DLQ `mark_dlq` возвращает `StorageFull` (backpressure) вместо молчаливого
/// вытеснения старых DLQ-записей; `append_dlq` сохраняет кольцевое вытеснение для poison-очереди.
pub struct InMemoryOutbox {
    max_bytes: u64,
    max_entries: usize,
    max_dlq_entries: usize,
    header_overhead_bytes: u64,
    stopped: AtomicBool,
    state: Mutex<State>,
}

/// Итог завершения записи в Outbox, передаваемый внешнему слушателю (для commit offsets Kafka).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OutboxCompletion {
    /// Батч доставлен в ClickHouse.
    Delivered,
    /// Батч переведён в RAM-DLQ (ещё не гарантирован на диске).
    Dlq,
    /// Запись RAM-DLQ удалена из памяти после подтверждённой записи в дисковый WAL DLQ.
    DlqPersisted,
}

impl InMemoryOutbox {
    /// Создаёт хранилище с лимитом удерживаемых незавершённых байт.
    ///
    /// Сохраняет прежнюю совместимость `max_entries = usize::MAX`; лимит RAM-DLQ — 65_536 записей.
    pub fn new(max_bytes: u64) -> Self {
        Self::with_limits(max_bytes, usize::MAX, DEFAULT_MAX_DLQ_ENTRIES)
    }

    /// Конструктор production-режима с глобальными лимитами по байтам, числу `Pending` записей и RAM-DLQ.
    pub fn with_limits(max_bytes: u64, max_entries: usize, max_dlq_entries: usize) -> Self {
        Self {
            max_bytes,
            max_entries,
            max_dlq_entries: max_dlq_entries.max(1),
            header_overhead_bytes: 64,
            stopped: AtomicBool::new(false),
            state: Mutex::new(State {
                next_sequence: 1,
                contiguous_sequence: 0,
                pending_bytes: 0,
                entries: BTreeMap::new(),
                by_batch_id: HashMap::new(),
                completed_acks: HashMap::new(),
                completed_ack_order: VecDeque::new(),
                table_pending: HashMap::new(),
                dlq: VecDeque::new(),
                total_dlq_count: 0,
                dlq_dropped: 0,
                completion_listener: None,
            }),
        }
    }

    /// Задаёт размер служебного заголовка кадра (по умолчанию 64 байта).
    pub fn with_header_overhead(mut self, bytes: u64) -> Self {
        self.header_overhead_bytes = bytes;
        self
    }

    /// Устанавливает или снимает (`None`) слушателя завершения батчей.
    ///
    /// Колбэк всегда вызывается строго вне мьютекса состояния хранилища и только при реальном
    /// переходе из `Pending` в конечный статус (либо при атомарном `append_dlq`).
    pub fn set_completion_listener(
        &self,
        listener: Option<std::sync::Arc<dyn Fn(BatchId, OutboxCompletion) + Send + Sync>>,
    ) {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        state.completion_listener = listener;
    }

    /// Возвращает копию накопленных записей DLQ для наблюдаемости и тестов.
    pub fn dlq_entries(&self) -> Result<Vec<DlqEntry>, OutboxError> {
        let state = self.lock()?;
        Ok(state.dlq.iter().cloned().collect())
    }

    /// Атомарно забирает все накопленные записи DLQ (очищая RAM-DLQ).
    ///
    /// Кумулятивный счётчик `checkpoint.dlq_count` при этом не сбрасывается. Основной переносчик
    /// использует неразрушающую пару [`Self::peek_dlq`] + [`Self::remove_dlq`].
    pub fn drain_dlq(&self) -> Result<Vec<DlqEntry>, OutboxError> {
        let mut state = self.lock()?;
        Ok(state.dlq.drain(..).collect())
    }

    /// Читает первые `limit` записей RAM-DLQ без удаления из очереди.
    pub fn peek_dlq(&self, limit: usize) -> Result<Vec<DlqEntry>, OutboxError> {
        let state = self.lock()?;
        Ok(state.dlq.iter().take(limit).cloned().collect())
    }

    /// Удаляет из RAM-DLQ ровно указанные `batch_id` (после их durable записи в дисковый DLQ).
    ///
    /// Возвращает число фактически удалённых записей и вне мьютекса шлёт слушателю
    /// `OutboxCompletion::DlqPersisted` ровно для них — повторный вызов безопасен и не дублирует события.
    pub fn remove_dlq(&self, batch_ids: &[BatchId]) -> Result<usize, OutboxError> {
        let mut state = self.lock()?;
        let mut removed = Vec::new();
        for batch_id in batch_ids {
            if let Some(pos) = state
                .dlq
                .iter()
                .position(|item| item.entry.metadata.batch_id == *batch_id)
            {
                state.dlq.remove(pos);
                removed.push(*batch_id);
            }
        }
        let listener = if removed.is_empty() {
            None
        } else {
            state.completion_listener.clone()
        };
        drop(state);
        if let Some(listener) = listener {
            for batch_id in &removed {
                listener(*batch_id, OutboxCompletion::DlqPersisted);
            }
        }
        Ok(removed.len())
    }

    /// Есть ли батч сейчас в активной `Pending` очереди (не в DLQ и не завершён).
    pub fn is_pending_batch(&self, batch_id: BatchId) -> bool {
        self.state
            .lock()
            .map(|state| state.by_batch_id.contains_key(&batch_id))
            .unwrap_or(false)
    }

    /// Сколько DLQ-записей было вытеснено при переполнении `max_dlq_entries` (диагностика).
    pub fn dlq_dropped(&self) -> Result<u64, OutboxError> {
        Ok(self.lock()?.dlq_dropped)
    }

    /// Инициирует остановку: новые `append` и `append_dlq` отклоняются.
    pub fn stop(&self) {
        self.stopped.store(true, Ordering::Release);
    }

    fn lock(&self) -> Result<std::sync::MutexGuard<'_, State>, OutboxError> {
        self.state
            .lock()
            .map_err(|_| OutboxError::Codec("мьютекс состояния Outbox отравлен".to_owned()))
    }

    fn accounted_frame_bytes(&self, payload_len: usize) -> Result<u64, OutboxError> {
        let payload_len = u64::try_from(payload_len).map_err(|_| OutboxError::FrameOverflow)?;
        payload_len
            .checked_add(self.header_overhead_bytes)
            .and_then(|n| n.checked_add(ENTRY_RAM_OVERHEAD))
            .ok_or(OutboxError::FrameOverflow)
    }

    /// Проверяет глобальные лимиты и `TableQuota` потока по `Pending`-учёту под тем же `Mutex`.
    fn check_pending_limits(
        &self,
        state: &State,
        stream: &str,
        table_quota: TableQuota,
        frame_bytes: u64,
    ) -> Result<(), OutboxError> {
        let available_bytes = self.max_bytes.saturating_sub(state.pending_bytes);
        if frame_bytes > available_bytes {
            return Err(OutboxError::StorageFull {
                requested: frame_bytes,
                available: available_bytes,
            });
        }
        let max_entries = u64::try_from(self.max_entries).unwrap_or(u64::MAX);
        if state.entries.len() as u64 >= max_entries {
            return Err(OutboxError::StorageFull {
                requested: frame_bytes,
                available: 0,
            });
        }
        let (used_bytes, used_count) = state.table_pending.get(stream).copied().unwrap_or((0, 0));
        if let Some(limit) = table_quota.max_outbox_bytes.filter(|&limit| limit > 0) {
            let table_available = limit.saturating_sub(used_bytes);
            if frame_bytes > table_available {
                return Err(OutboxError::StorageFull {
                    requested: frame_bytes,
                    available: table_available,
                });
            }
        }
        if let Some(limit) = table_quota.max_pending_batches.filter(|&limit| limit > 0) {
            let limit_u64 = u64::try_from(limit).unwrap_or(u64::MAX);
            if used_count >= limit_u64 {
                return Err(OutboxError::StorageFull {
                    requested: frame_bytes,
                    available: limit_u64.saturating_sub(used_count),
                });
            }
        }
        Ok(())
    }

    /// Удаляет `Pending`-запись из активных структур и освобождает её RAM и квоты.
    ///
    /// Тяжёлая `StoredEntry` (`metadata`/`PinnedRoute`/`payload`) удаляется физически сразу, а не ждёт
    /// продвижения непрерывного префикса. Возвращает удалённую запись вызывающему (для DLQ без clone).
    fn remove_pending_entry(state: &mut State, sequence: u64) -> Option<StoredEntry> {
        let stored = state.entries.remove(&sequence)?;
        state.by_batch_id.remove(&stored.entry.metadata.batch_id);
        state.pending_bytes = state.pending_bytes.saturating_sub(stored.frame_bytes);
        let stream = &stored.entry.metadata.stream;
        let remove_table = if let Some(pending) = state.table_pending.get_mut(stream) {
            pending.0 = pending.0.saturating_sub(stored.frame_bytes);
            pending.1 = pending.1.saturating_sub(1);
            pending.0 == 0 && pending.1 == 0
        } else {
            false
        };
        if remove_table {
            state.table_pending.remove(stream);
        }
        Self::advance_checkpoint(state);
        Some(stored)
    }

    fn remember_completed_ack(state: &mut State, ack: OutboxAck) {
        if state.completed_acks.insert(ack.batch_id, ack).is_none() {
            state.completed_ack_order.push_back(ack.batch_id);
        }
        while state.completed_acks.len() > COMPLETED_ACK_CACHE_LIMIT {
            if let Some(oldest) = state.completed_ack_order.pop_front() {
                state.completed_acks.remove(&oldest);
            } else {
                break;
            }
        }
    }

    fn push_dlq(state: &mut State, item: DlqEntry, max_dlq_entries: usize) {
        state.dlq.push_back(item);
        state.total_dlq_count = state.total_dlq_count.saturating_add(1);
        while state.dlq.len() > max_dlq_entries {
            if state.dlq.pop_front().is_some() {
                state.dlq_dropped = state.dlq_dropped.saturating_add(1);
            }
        }
    }

    /// Пересчитывает `contiguous_sequence` как позицию перед первым незавершённым `Pending`.
    ///
    /// Все последовательности строго меньше минимального ключа `entries` уже завершены (их записи
    /// физически удалены из `entries`); если `entries` пуст — завершено всё до `next_sequence - 1`.
    /// Поэтому дополнительный набор/интервалы завершённых номеров в памяти не нужны: O(1) памяти и O(log N).
    fn advance_checkpoint(state: &mut State) {
        state.contiguous_sequence = state.entries.first_key_value().map_or_else(
            || state.next_sequence.saturating_sub(1),
            |(&seq, _)| seq.saturating_sub(1),
        );
    }

    /// Строит согласованный снимок состояния Outbox для `checkpoint` и `recover`.
    fn build_checkpoint(state: &State) -> Checkpoint {
        let mut oldest_unacked_unix_ms: Option<u64> = None;
        for stored in state.entries.values() {
            oldest_unacked_unix_ms = Some(match oldest_unacked_unix_ms {
                Some(ts) => ts.min(stored.entry.metadata.created_at_unix_ms),
                None => stored.entry.metadata.created_at_unix_ms,
            });
        }
        Checkpoint {
            last_sequence: state.next_sequence.saturating_sub(1),
            contiguous_sequence: state.contiguous_sequence,
            pending_count: state.entries.len() as u64,
            dlq_count: state.total_dlq_count,
            pending_bytes: state.pending_bytes,
            oldest_unacked_unix_ms,
        }
    }
}

impl Outbox for InMemoryOutbox {
    async fn append(&self, entry: NewOutboxEntry) -> Result<OutboxAck, OutboxError> {
        if self.stopped.load(Ordering::Acquire) {
            return Err(OutboxError::Stopped);
        }
        let mut state = self.lock()?;
        if self.stopped.load(Ordering::Acquire) {
            return Err(OutboxError::Stopped);
        }
        if state.by_batch_id.contains_key(&entry.metadata.batch_id) {
            return Err(OutboxError::DuplicateBatch(entry.metadata.batch_id));
        }
        let frame_bytes = self.accounted_frame_bytes(entry.payload.len())?;
        self.check_pending_limits(
            &state,
            &entry.metadata.stream,
            entry.table_quota,
            frame_bytes,
        )?;
        let sequence = state.next_sequence;
        state.next_sequence = state.next_sequence.saturating_add(1);
        let batch_id = entry.metadata.batch_id;
        let stream = entry.metadata.stream.clone();
        state.pending_bytes = state.pending_bytes.saturating_add(frame_bytes);
        let pending = state.table_pending.entry(stream).or_insert((0, 0));
        pending.0 = pending.0.saturating_add(frame_bytes);
        pending.1 = pending.1.saturating_add(1);
        state.by_batch_id.insert(batch_id, sequence);
        state.entries.insert(
            sequence,
            StoredEntry {
                entry: OutboxEntry {
                    metadata: entry.metadata,
                    payload: entry.payload,
                    sequence,
                    columns: entry.columns,
                    body_kind: entry.body_kind,
                    #[cfg(feature = "otel")]
                    trace_context: entry.trace_context,
                },
                frame_bytes,
            },
        );
        Ok(OutboxAck {
            batch_id,
            sequence,
            frame_bytes,
            durability: Durability::Relaxed,
        })
    }

    async fn append_dlq(
        &self,
        entry: NewOutboxEntry,
        reason: DlqReason,
    ) -> Result<OutboxAck, OutboxError> {
        if self.stopped.load(Ordering::Acquire) {
            return Err(OutboxError::Stopped);
        }
        let mut state = self.lock()?;
        if self.stopped.load(Ordering::Acquire) {
            return Err(OutboxError::Stopped);
        }
        let batch_id = entry.metadata.batch_id;
        if state.by_batch_id.contains_key(&batch_id) {
            return Err(OutboxError::DuplicateBatch(batch_id));
        }
        let frame_bytes = self.accounted_frame_bytes(entry.payload.len())?;
        let sequence = state.next_sequence;
        state.next_sequence = state.next_sequence.saturating_add(1);
        // Атомарный `append_dlq` никогда не бывает `Pending`: сразу идёт в RAM-DLQ и завершает seq.
        let outbox_entry = OutboxEntry {
            metadata: entry.metadata,
            payload: entry.payload,
            sequence,
            columns: entry.columns,
            body_kind: entry.body_kind,
            #[cfg(feature = "otel")]
            trace_context: entry.trace_context,
        };
        let dlq_entry = DlqEntry {
            entry: outbox_entry,
            reason,
        };
        let ack = OutboxAck {
            batch_id,
            sequence,
            frame_bytes,
            durability: Durability::Relaxed,
        };
        Self::remember_completed_ack(&mut state, ack);
        Self::push_dlq(&mut state, dlq_entry, self.max_dlq_entries);
        Self::advance_checkpoint(&mut state);
        let listener = state.completion_listener.clone();
        drop(state);
        if let Some(listener) = listener {
            listener(batch_id, OutboxCompletion::Dlq);
        }
        Ok(ack)
    }

    async fn read(
        &self,
        cursor: OutboxCursor,
        limits: ReadLimits,
    ) -> Result<Vec<OutboxEntry>, OutboxError> {
        let state = self.lock()?;
        let mut out = Vec::new();
        let mut bytes = 0u64;
        for (_, stored) in state.entries.range(cursor.from_sequence..) {
            if out.len() >= limits.max_entries {
                break;
            }
            if !out.is_empty()
                && bytes.saturating_add(stored.entry.payload.len() as u64) > limits.max_bytes
            {
                break;
            }
            bytes = bytes.saturating_add(stored.entry.payload.len() as u64);
            out.push(stored.entry.clone());
        }
        Ok(out)
    }

    async fn mark_delivered(&self, batch_id: BatchId) -> Result<(), OutboxError> {
        let mut state = self.lock()?;
        let Some(&sequence) = state.by_batch_id.get(&batch_id) else {
            // Уже доставленные записи удалены из `by_batch_id` сразу; переход Dlq -> Delivered запрещён,
            // пока DLQ-запись ещё в RAM-DLQ и префикс её не перекрыл.
            if let Some(dlq) = state
                .dlq
                .iter()
                .find(|item| item.entry.metadata.batch_id == batch_id)
                && dlq.entry.sequence > state.contiguous_sequence
            {
                return Err(OutboxError::InvalidTransition {
                    batch_id,
                    current: "Dlq",
                    requested: "Delivered",
                });
            }
            return Ok(());
        };
        if let Some(removed) = Self::remove_pending_entry(&mut state, sequence) {
            Self::remember_completed_ack(
                &mut state,
                OutboxAck {
                    batch_id,
                    sequence,
                    frame_bytes: removed.frame_bytes,
                    durability: Durability::Relaxed,
                },
            );
        }
        let listener = state.completion_listener.clone();
        drop(state);
        if let Some(listener) = listener {
            listener(batch_id, OutboxCompletion::Delivered);
        }
        Ok(())
    }

    async fn mark_delivered_many(&self, batch_ids: &[BatchId]) -> Result<(), OutboxError> {
        if batch_ids.is_empty() {
            return Ok(());
        }
        let mut state = self.lock()?;
        // Пре-валидация: любой конфликт Dlq -> Delivered отклоняет пачку целиком до удалений.
        for &batch_id in batch_ids {
            if !state.by_batch_id.contains_key(&batch_id)
                && let Some(dlq) = state
                    .dlq
                    .iter()
                    .find(|item| item.entry.metadata.batch_id == batch_id)
                && dlq.entry.sequence > state.contiguous_sequence
            {
                return Err(OutboxError::InvalidTransition {
                    batch_id,
                    current: "Dlq",
                    requested: "Delivered",
                });
            }
        }
        let mut delivered = Vec::new();
        for &batch_id in batch_ids {
            // Повторные `batch_id` внутри среза и неизвестные/уже доставленные ID пропускаются
            // естественным удалением из `by_batch_id` при первом снятии записи.
            let Some(&sequence) = state.by_batch_id.get(&batch_id) else {
                continue;
            };
            if let Some(removed) = Self::remove_pending_entry(&mut state, sequence) {
                Self::remember_completed_ack(
                    &mut state,
                    OutboxAck {
                        batch_id,
                        sequence,
                        frame_bytes: removed.frame_bytes,
                        durability: Durability::Relaxed,
                    },
                );
                delivered.push(batch_id);
            }
        }
        let listener = if delivered.is_empty() {
            None
        } else {
            state.completion_listener.clone()
        };
        drop(state);
        if let Some(listener) = listener {
            for batch_id in delivered {
                listener(batch_id, OutboxCompletion::Delivered);
            }
        }
        Ok(())
    }

    async fn lookup_batch(&self, batch_id: BatchId) -> Option<OutboxAck> {
        let state = self.lock().ok()?;
        if let Some(&sequence) = state.by_batch_id.get(&batch_id)
            && let Some(stored) = state.entries.get(&sequence)
        {
            return Some(OutboxAck {
                batch_id,
                sequence: stored.entry.sequence,
                frame_bytes: stored.frame_bytes,
                durability: Durability::Relaxed,
            });
        }
        // Bounded-кэш последних завершённых батчей: если кадр успел завершиться между
        // `DuplicateBatch` и `lookup_batch`, `IngressCore` получает идемпотентный `Some(ack)`,
        // а не фатальный `Unavailable`. Хранит только `OutboxAck`, квоты/entries не затрагивает.
        state.completed_acks.get(&batch_id).copied()
    }

    async fn mark_dlq(&self, batch_id: BatchId, reason: DlqReason) -> Result<(), OutboxError> {
        let mut state = self.lock()?;
        let Some(&sequence) = state.by_batch_id.get(&batch_id) else {
            return Ok(());
        };
        // Для уже принятого в RAM батча не вытесняем чужую DLQ молча: иначе наружу уже не видно
        // batch_id для разрешения offsets/подтверждения DLQ. Отклоняем как backpressure — DeliveryLoop
        // повторит mark_dlq (без повторного INSERT), а процессный drainer освободит RAM-DLQ на диск.
        if state.dlq.len() >= self.max_dlq_entries {
            let available = 0;
            let requested = state
                .entries
                .get(&sequence)
                .map_or(0, |stored| stored.frame_bytes);
            return Err(OutboxError::StorageFull {
                requested,
                available,
            });
        }
        let Some(removed) = Self::remove_pending_entry(&mut state, sequence) else {
            return Ok(());
        };
        Self::remember_completed_ack(
            &mut state,
            OutboxAck {
                batch_id,
                sequence,
                frame_bytes: removed.frame_bytes,
                durability: Durability::Relaxed,
            },
        );
        let dlq_entry = DlqEntry {
            entry: removed.entry,
            reason,
        };
        Self::push_dlq(&mut state, dlq_entry, self.max_dlq_entries);
        let listener = state.completion_listener.clone();
        drop(state);
        if let Some(listener) = listener {
            listener(batch_id, OutboxCompletion::Dlq);
        }
        Ok(())
    }

    async fn checkpoint(&self) -> Result<Checkpoint, OutboxError> {
        let state = self.lock()?;
        Ok(Self::build_checkpoint(&state))
    }

    async fn recover(&self) -> Result<RecoveryState, OutboxError> {
        let state = self.lock()?;
        let checkpoint = Self::build_checkpoint(&state);
        Ok(RecoveryState {
            replayable_count: checkpoint.pending_count,
            checkpoint,
            quarantined_count: 0,
        })
    }
}

impl rouse_telemetry::MetricsCollector for InMemoryOutbox {
    fn collect(&self, out: &mut String) {
        // Краткая блокировка раз в scrape `/metrics`; рендеринг строк выполняется вне мьютекса.
        let (pending_batches, pending_bytes, dlq_batches) = {
            let Ok(state) = self.lock() else {
                return;
            };
            (
                state.entries.len() as u64,
                state.pending_bytes,
                state.dlq.len() as u64,
            )
        };
        rouse_telemetry::render_gauge_u64(
            out,
            "rouse_memory_outbox_pending_batches",
            "Current number of pending batches in the in-memory Outbox",
            &[],
            pending_batches,
        );
        rouse_telemetry::render_gauge_u64(
            out,
            "rouse_memory_outbox_pending_bytes",
            "Accounted bytes of pending batches in the in-memory Outbox",
            &[],
            pending_bytes,
        );
        rouse_telemetry::render_gauge_u64(
            out,
            "rouse_memory_outbox_dlq_batches",
            "Current number of entries in the in-memory Outbox DLQ",
            &[],
            dlq_batches,
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;
    use rouse_core::{
        BatchMetadata, BundleHash, Compression, Generation, PayloadFormat, RouteTarget, SchemaId,
    };

    fn new_entry(size: usize, ts: u64) -> NewOutboxEntry {
        new_entry_for(size, ts, "db.t")
    }

    fn new_entry_for(size: usize, ts: u64, stream: &str) -> NewOutboxEntry {
        NewOutboxEntry {
            metadata: BatchMetadata {
                batch_id: BatchId::new(),
                bundle_hash: BundleHash::ZERO,
                schema_id: SchemaId(1),
                schema_generation: Generation::INITIAL,
                route_generation: Generation::INITIAL,
                stream: stream.to_owned(),
                target: RouteTarget::DefaultPool,
                format: PayloadFormat::ArrowIpc,
                compression: Compression::None,
                row_count: 1,
                uncompressed_bytes: size as u64,
                created_at_unix_ms: ts,
                pinned_route: None,
            },
            payload: Bytes::from(vec![b'x'; size]),
            durability: Durability::GroupSync,
            table_quota: crate::outbox::TableQuota::default(),
            #[cfg(feature = "otel")]
            trace_context: None,
            columns: Vec::new(),
            body_kind: crate::BodyKind::default(),
        }
    }

    #[tokio::test]
    async fn out_of_order_delivery_never_drops_unconfirmed_prefix() {
        let outbox = InMemoryOutbox::new(10_000);
        let a = outbox.append(new_entry(100, 10)).await.unwrap();
        let b = outbox.append(new_entry(200, 20)).await.unwrap();
        let c = outbox.append(new_entry(300, 30)).await.unwrap();
        let a_bytes = a.frame_bytes;

        outbox.mark_delivered(b.batch_id).await.unwrap();
        outbox.mark_delivered(c.batch_id).await.unwrap();
        let cp = outbox.checkpoint().await.unwrap();
        assert_eq!(cp.contiguous_sequence, 0, "батч 1 ещё не подтверждён");
        assert_eq!(
            cp.pending_count, 1,
            "подтверждения b и c зафиксированы, незавершён только a"
        );
        assert_eq!(
            cp.pending_bytes, a_bytes,
            "RAM и квоты завершённых b/c освобождены сразу, удерживается только a"
        );
        assert_eq!(cp.oldest_unacked_unix_ms, Some(10));

        outbox.mark_delivered(a.batch_id).await.unwrap();
        let cp = outbox.checkpoint().await.unwrap();
        assert_eq!(cp.contiguous_sequence, 3);
        assert_eq!(cp.pending_count, 0);
        assert_eq!(cp.pending_bytes, 0);
        assert_eq!(cp.oldest_unacked_unix_ms, None);
    }

    #[tokio::test]
    async fn dlq_advances_prefix_and_keeps_observable_reason() {
        let outbox = InMemoryOutbox::new(10_000);
        let a = outbox.append(new_entry(50, 1)).await.unwrap();
        let b = outbox.append(new_entry(50, 2)).await.unwrap();
        outbox
            .mark_dlq(
                a.batch_id,
                DlqReason::clickhouse_permanent(Some(404), Some(60), "unknown table".to_owned()),
            )
            .await
            .unwrap();
        let cp = outbox.checkpoint().await.unwrap();
        assert_eq!(cp.contiguous_sequence, 1);
        assert_eq!(cp.dlq_count, 1);
        assert_eq!(cp.pending_count, 1);
        assert_eq!(
            outbox.dlq_entries().unwrap()[0].entry.metadata.batch_id,
            a.batch_id
        );
        assert!(
            outbox.mark_delivered(BatchId::new()).await.is_ok(),
            "неизвестный batch_id в mark_delivered — идемпотентный no-op"
        );
        outbox.mark_delivered(b.batch_id).await.unwrap();
        assert_eq!(outbox.checkpoint().await.unwrap().contiguous_sequence, 2);
    }

    #[tokio::test]
    async fn enforces_byte_limit_and_duplicate_id() {
        let outbox = InMemoryOutbox::new(800).with_header_overhead(50);
        let entry = new_entry(150, 1);
        let dup = entry.metadata.batch_id;
        outbox.append(entry).await.unwrap();
        assert!(matches!(
            outbox.append(new_entry(1, 2)).await,
            Err(OutboxError::StorageFull { .. })
        ));
        let mut dup_entry = new_entry(10, 3);
        dup_entry.metadata.batch_id = dup;
        assert!(matches!(
            outbox.append(dup_entry).await,
            Err(OutboxError::DuplicateBatch(id)) if id == dup
        ));
    }

    #[tokio::test]
    async fn read_returns_only_pending_even_beyond_delivered_or_dlq_gap() {
        let outbox = InMemoryOutbox::new(10_000);
        let a = outbox.append(new_entry(100, 10)).await.unwrap();
        let b = outbox.append(new_entry(100, 20)).await.unwrap();
        let c = outbox.append(new_entry(100, 30)).await.unwrap();
        let d = outbox.append(new_entry(100, 40)).await.unwrap();

        // b подтверждён, c ушёл в DLQ, но оба за gap a (ещё Pending).
        outbox.mark_delivered(b.batch_id).await.unwrap();
        outbox
            .mark_dlq(
                c.batch_id,
                DlqReason::clickhouse_permanent(Some(400), Some(16), "bad type".into()),
            )
            .await
            .unwrap();
        assert_eq!(outbox.checkpoint().await.unwrap().contiguous_sequence, 0);

        // Переход Dlq -> Delivered запрещён; запись остаётся в DLQ.
        assert!(matches!(
            outbox.mark_delivered(c.batch_id).await,
            Err(OutboxError::InvalidTransition {
                current: "Dlq",
                requested: "Delivered",
                ..
            })
        ));
        assert_eq!(outbox.dlq_entries().unwrap().len(), 1);

        let visible = outbox
            .read(OutboxCursor::default(), ReadLimits::default())
            .await
            .unwrap();
        assert_eq!(visible.len(), 2);
        assert_eq!(visible[0].metadata.batch_id, a.batch_id);
        assert_eq!(visible[1].metadata.batch_id, d.batch_id);

        // Повторный mark_delivered для b идемпотентен.
        outbox.mark_delivered(b.batch_id).await.unwrap();

        // После подтверждения gap префикс включает Delivered и Dlq записи.
        outbox.mark_delivered(a.batch_id).await.unwrap();
        let cp = outbox.checkpoint().await.unwrap();
        assert_eq!(cp.contiguous_sequence, 3);
        assert_eq!(cp.pending_count, 1);
        assert_eq!(cp.oldest_unacked_unix_ms, Some(40));

        // После eviction вытесненная запись уже не хранится в active map: повтор идемпотентен,
        // DLQ при этом не дублируется.
        outbox.mark_delivered(c.batch_id).await.unwrap();
        assert_eq!(outbox.dlq_entries().unwrap().len(), 1);
        outbox.mark_delivered(d.batch_id).await.unwrap();
        assert_eq!(outbox.checkpoint().await.unwrap().contiguous_sequence, 4);
    }

    #[tokio::test]
    async fn recover_reports_oldest_unacked_timestamp() {
        let outbox = InMemoryOutbox::new(10_000);
        outbox.append(new_entry(10, 500)).await.unwrap();
        outbox.append(new_entry(10, 200)).await.unwrap();
        outbox.append(new_entry(10, 300)).await.unwrap();
        let recovered = outbox.recover().await.unwrap();
        assert_eq!(recovered.replayable_count, 3);
        assert_eq!(recovered.checkpoint.oldest_unacked_unix_ms, Some(200));
    }
    #[tokio::test]
    async fn stuck_pending_does_not_retain_completed_entries_or_batch_ids() {
        let outbox = InMemoryOutbox::new(1 << 20);
        let stuck = outbox.append(new_entry(100, 1)).await.unwrap();
        let first_done = outbox.append(new_entry(100, 2)).await.unwrap();
        outbox.mark_delivered(first_done.batch_id).await.unwrap();

        let mut ids = Vec::with_capacity(100_000);
        for i in 0..100_000u64 {
            let e = outbox.append(new_entry(100, 10 + i)).await.unwrap();
            ids.push(e.batch_id);
            outbox.mark_delivered(e.batch_id).await.unwrap();
        }
        {
            let state = outbox.lock().unwrap();
            assert_eq!(
                state.entries.len(),
                1,
                "в entries только вечно Pending батч"
            );
            assert_eq!(
                state.by_batch_id.len(),
                1,
                "by_batch_id тоже содержит только Pending"
            );
            assert_eq!(state.table_pending.len(), 1);
            assert_eq!(state.pending_bytes, stuck.frame_bytes);
            assert_eq!(state.contiguous_sequence, 0);
        }
        assert!(
            outbox.lookup_batch(ids[50_000]).await.is_none(),
            "старее лимита кэша — вытеснен"
        );
        assert_eq!(
            outbox.lookup_batch(ids[99_999]).await.map(|a| a.sequence),
            Some(first_done.sequence + 100_000),
            "свежий завершённый виден в bounded-кэше"
        );
        assert_eq!(
            outbox.lock().unwrap().completed_acks.len(),
            COMPLETED_ACK_CACHE_LIMIT
        );
        let visible = outbox
            .read(OutboxCursor::default(), ReadLimits::default())
            .await
            .unwrap();
        assert_eq!(visible.len(), 1);
        assert_eq!(visible[0].metadata.batch_id, stuck.batch_id);

        // После завершения застрявшего seq=1 весь непрерывный префикс сразу продвигается до конца.
        outbox.mark_delivered(stuck.batch_id).await.unwrap();
        let cp = outbox.checkpoint().await.unwrap();
        assert_eq!(cp.contiguous_sequence, 100_002);
        assert_eq!(cp.pending_count, 0);
        assert_eq!(cp.pending_bytes, 0);
        assert!(outbox.lock().unwrap().entries.is_empty());
    }

    #[tokio::test]
    async fn peek_and_remove_dlq_is_non_destructive_and_notifies_only_removed_once() {
        let outbox = InMemoryOutbox::new(1 << 20);
        let seen = std::sync::Arc::new(Mutex::new(Vec::new()));
        let seen_cb = std::sync::Arc::clone(&seen);
        outbox.set_completion_listener(Some(std::sync::Arc::new(move |id, completion| {
            seen_cb.lock().unwrap().push((id, completion));
        })));
        let mut ids = Vec::new();
        for _ in 0..3 {
            let e = outbox.append(new_entry(50, 1)).await.unwrap();
            ids.push(e.batch_id);
            outbox
                .mark_dlq(
                    e.batch_id,
                    DlqReason::clickhouse_permanent(None, None, "x".into()),
                )
                .await
                .unwrap();
        }
        let peeked = outbox.peek_dlq(10).unwrap();
        assert_eq!(peeked.len(), 3);
        assert_eq!(
            outbox.dlq_entries().unwrap().len(),
            3,
            "peek не удаляет из RAM-DLQ"
        );

        // Даже повторный remove для того же batch_id удаляет/уведомляет только один раз.
        assert_eq!(outbox.remove_dlq(&[ids[0], ids[0]]).unwrap(), 1);
        assert_eq!(outbox.dlq_entries().unwrap().len(), 2);
        assert_eq!(outbox.remove_dlq(&[ids[0]]).unwrap(), 0);
        {
            let guard = seen.lock().unwrap();
            let persisted: Vec<_> = guard
                .iter()
                .filter(|(_, c)| *c == OutboxCompletion::DlqPersisted)
                .collect();
            assert_eq!(persisted.len(), 1);
            assert_eq!(persisted[0].0, ids[0]);
        }
        assert!(!outbox.is_pending_batch(ids[1]));
        outbox.set_completion_listener(None);
    }
    #[tokio::test]
    async fn duplicate_then_immediate_completion_lookup_returns_cached_ack_and_cache_is_bounded() {
        let outbox = InMemoryOutbox::new(1 << 20);
        // Точный сценарий TOCTOU: append #1 OK -> append #2 DuplicateBatch -> завершение между
        // append и lookup_batch -> lookup_batch обязан найти Some(ack), а не None/Unavailable.
        let first = outbox.append(new_entry(10, 1)).await.unwrap();
        let mut dup_entry = new_entry(10, 2);
        dup_entry.metadata.batch_id = first.batch_id;
        let err = outbox.append(dup_entry).await.unwrap_err();
        assert!(matches!(err, OutboxError::DuplicateBatch(id) if id == first.batch_id));
        outbox.mark_delivered(first.batch_id).await.unwrap();
        let found = outbox
            .lookup_batch(first.batch_id)
            .await
            .expect("ack в кэше");
        assert_eq!(found.sequence, first.sequence);

        let c = outbox.append(new_entry(10, 3)).await.unwrap();
        outbox
            .mark_dlq(
                c.batch_id,
                DlqReason::clickhouse_permanent(None, None, "x".into()),
            )
            .await
            .unwrap();
        assert_eq!(
            outbox.lookup_batch(c.batch_id).await.map(|a| a.sequence),
            Some(c.sequence)
        );

        // Защита по размеру: N + 20_000 завершений -> кэш не растёт сверх лимита.
        let total = COMPLETED_ACK_CACHE_LIMIT + 20_000;
        let mut oldest_surviving = BatchId::new();
        for i in 0..total {
            let e = outbox.append(new_entry(16, 100 + i as u64)).await.unwrap();
            if i == COMPLETED_ACK_CACHE_LIMIT + 20_000 - 1 {
                oldest_surviving = e.batch_id;
            }
            outbox.mark_delivered(e.batch_id).await.unwrap();
        }
        {
            let state = outbox.lock().unwrap();
            assert_eq!(state.completed_acks.len(), COMPLETED_ACK_CACHE_LIMIT);
            assert_eq!(state.completed_ack_order.len(), COMPLETED_ACK_CACHE_LIMIT);
            assert!(state.entries.is_empty() && state.by_batch_id.is_empty());
        }
        assert!(
            outbox.lookup_batch(first.batch_id).await.is_none(),
            "старые вытеснены"
        );
        assert!(
            outbox.lookup_batch(oldest_surviving).await.is_some(),
            "последний в кэше"
        );
    }

    #[tokio::test]
    async fn mark_delivered_many_removes_once_and_notifies_outside_lock() {
        use std::sync::Weak;
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::sync::{Arc, Mutex as StdMutex};

        let outbox = Arc::new(InMemoryOutbox::new(1 << 20));
        let calls = Arc::new(AtomicUsize::new(0));
        let seen_ids = Arc::new(StdMutex::new(Vec::new()));
        let weak: Weak<InMemoryOutbox> = Arc::downgrade(&outbox);
        let calls_cb = Arc::clone(&calls);
        let ids_cb = Arc::clone(&seen_ids);
        outbox.set_completion_listener(Some(Arc::new(move |id, completion| {
            assert_eq!(completion, OutboxCompletion::Delivered);
            let strong = weak.upgrade().expect("outbox жив");
            assert!(
                !strong.is_pending_batch(id),
                "listener вызывается после снятия из Pending и вне мьютекса"
            );
            let guard = strong.state.lock().expect("нет дедлока в listener");
            drop(guard);
            calls_cb.fetch_add(1, Ordering::SeqCst);
            ids_cb.lock().unwrap().push(id);
        })));

        let a = outbox.append(new_entry(100, 1)).await.unwrap();
        let b = outbox.append(new_entry(200, 2)).await.unwrap();
        let c = outbox.append(new_entry(300, 3)).await.unwrap();
        outbox.mark_delivered(b.batch_id).await.unwrap();
        calls.store(0, Ordering::SeqCst);

        let unknown = BatchId::new();
        outbox
            .mark_delivered_many(&[c.batch_id, a.batch_id, c.batch_id, unknown, b.batch_id])
            .await
            .unwrap();
        assert_eq!(
            calls.load(Ordering::SeqCst),
            2,
            "ровно 1 колбэк на реально снятый кадр"
        );
        {
            let ids = seen_ids.lock().unwrap();
            assert!(ids.contains(&a.batch_id) && ids.contains(&c.batch_id));
        }

        let cp = outbox.checkpoint().await.unwrap();
        assert_eq!(cp.contiguous_sequence, 3);
        assert_eq!(cp.pending_count, 0);
        assert_eq!(cp.pending_bytes, 0);
        assert!(outbox.lock().unwrap().table_pending.is_empty());

        // Повторный вызов — полный no-op без новых колбэков и кадров.
        outbox
            .mark_delivered_many(&[a.batch_id, c.batch_id, unknown])
            .await
            .unwrap();
        outbox.mark_delivered_many(&[]).await.unwrap();
        assert_eq!(calls.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn mark_delivered_many_dlq_conflict_rejects_atomically() {
        let outbox = InMemoryOutbox::new(1 << 20);
        let a = outbox.append(new_entry(100, 1)).await.unwrap();
        let b = outbox.append(new_entry(200, 2)).await.unwrap();
        let c = outbox.append(new_entry(300, 3)).await.unwrap();
        outbox
            .mark_dlq(
                b.batch_id,
                DlqReason::clickhouse_permanent(Some(400), Some(16), "bad".into()),
            )
            .await
            .unwrap();

        let err = outbox
            .mark_delivered_many(&[a.batch_id, b.batch_id, c.batch_id])
            .await
            .unwrap_err();
        assert!(matches!(err, OutboxError::InvalidTransition { .. }));
        assert!(outbox.is_pending_batch(a.batch_id) && outbox.is_pending_batch(c.batch_id));
        let cp = outbox.checkpoint().await.unwrap();
        assert_eq!(cp.pending_count, 2);
        assert_eq!(cp.contiguous_sequence, 0);
        assert!(cp.pending_bytes > 0);
    }

    #[tokio::test]
    async fn memory_outbox_preserves_body_fields_and_collects_gauges() {
        use rouse_telemetry::MetricsCollector;

        let outbox = InMemoryOutbox::new(1 << 20);
        let mut e = new_entry(123, 1);
        e.columns = vec!["id".to_owned(), "txt".to_owned()];
        e.body_kind = crate::outbox::BodyKind::ValuesTuples;
        e.metadata.format = rouse_core::PayloadFormat::RawBytes;
        let ack = outbox.append(e).await.unwrap();
        let read = outbox
            .read(OutboxCursor::default(), ReadLimits::default())
            .await
            .unwrap();
        assert_eq!(read[0].columns, vec!["id".to_owned(), "txt".to_owned()]);
        assert_eq!(read[0].body_kind, crate::outbox::BodyKind::ValuesTuples);
        outbox
            .mark_dlq(
                ack.batch_id,
                DlqReason::clickhouse_permanent(None, None, "x".into()),
            )
            .await
            .unwrap();
        let dlq = outbox.dlq_entries().unwrap();
        assert_eq!(
            dlq[0].entry.columns,
            vec!["id".to_owned(), "txt".to_owned()]
        );
        assert_eq!(
            dlq[0].entry.body_kind,
            crate::outbox::BodyKind::ValuesTuples
        );

        let _ = outbox.append(new_entry(50, 2)).await.unwrap();
        let mut text = String::new();
        outbox.collect(&mut text);
        assert!(text.contains("# TYPE rouse_memory_outbox_pending_batches gauge"));
        assert!(text.contains("rouse_memory_outbox_pending_batches 1\n"));
        assert!(text.contains("rouse_memory_outbox_dlq_batches 1\n"));
        assert!(text.contains("rouse_memory_outbox_pending_bytes "));
    }
}
