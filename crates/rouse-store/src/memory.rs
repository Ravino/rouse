use std::collections::{BTreeMap, HashMap};
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, Ordering};

use rouse_core::BatchId;

use crate::error::OutboxError;
use crate::outbox::{
    Checkpoint, DlqEntry, DlqReason, NewOutboxEntry, Outbox, OutboxAck, OutboxCursor, OutboxEntry,
    ReadLimits, RecoveryState,
};

#[derive(Clone)]
enum EntryStatus {
    Pending,
    Delivered,
    Dlq,
}

struct StoredEntry {
    entry: OutboxEntry,
    frame_bytes: u64,
    status: EntryStatus,
}

struct State {
    next_sequence: u64,
    contiguous_sequence: u64,
    pending_bytes: u64,
    entries: BTreeMap<u64, StoredEntry>,
    by_batch_id: HashMap<BatchId, u64>,
    dlq: Vec<DlqEntry>,
}

/// Эталонная in-memory реализация [`Outbox`] для проверки семантических инвариантов и тестов.
///
/// Полноценные append-only сегменты с CRC32C, group `fdatasync` и quarantine реализуются в M8
/// поверх этого же контракта.
pub struct InMemoryOutbox {
    max_bytes: u64,
    header_overhead_bytes: u64,
    stopped: AtomicBool,
    state: Mutex<State>,
}

impl InMemoryOutbox {
    /// Создаёт хранилище с лимитом удерживаемых незавершённых байт.
    pub fn new(max_bytes: u64) -> Self {
        Self {
            max_bytes,
            header_overhead_bytes: 64,
            stopped: AtomicBool::new(false),
            state: Mutex::new(State {
                next_sequence: 1,
                contiguous_sequence: 0,
                pending_bytes: 0,
                entries: BTreeMap::new(),
                by_batch_id: HashMap::new(),
                dlq: Vec::new(),
            }),
        }
    }

    /// Задаёт размер служебного заголовка кадра (по умолчанию 64 байта).
    pub fn with_header_overhead(mut self, bytes: u64) -> Self {
        self.header_overhead_bytes = bytes;
        self
    }

    /// Возвращает копию записей DLQ для наблюдаемости и тестов.
    pub fn dlq_entries(&self) -> Result<Vec<DlqEntry>, OutboxError> {
        let state = self.lock()?;
        Ok(state.dlq.clone())
    }

    /// Инициирует остановку: новые `append` отклоняются.
    pub fn stop(&self) {
        self.stopped.store(true, Ordering::Release);
    }

    fn lock(&self) -> Result<std::sync::MutexGuard<'_, State>, OutboxError> {
        self.state
            .lock()
            .map_err(|_| OutboxError::Codec("мьютекс состояния Outbox отравлен".to_owned()))
    }

    /// Продвигает `contiguous_sequence` по непрерывному префиксу завершённых записей.
    fn advance_checkpoint(state: &mut State) {
        while let Some(front) = state.entries.first_key_value() {
            let (_, stored) = front;
            if matches!(stored.status, EntryStatus::Pending) {
                break;
            }
            state.pending_bytes = state.pending_bytes.saturating_sub(stored.frame_bytes);
            state.contiguous_sequence = stored.entry.sequence;
            state.entries.pop_first();
        }
    }

    /// Строит согласованный снимок состояния Outbox для `checkpoint` и `recover`.
    fn build_checkpoint(state: &State) -> Checkpoint {
        let mut pending_count = 0u64;
        let mut oldest_unacked_unix_ms: Option<u64> = None;
        for stored in state.entries.values() {
            if matches!(stored.status, EntryStatus::Pending) {
                pending_count += 1;
                oldest_unacked_unix_ms = Some(match oldest_unacked_unix_ms {
                    Some(ts) => ts.min(stored.entry.metadata.created_at_unix_ms),
                    None => stored.entry.metadata.created_at_unix_ms,
                });
            }
        }
        Checkpoint {
            last_sequence: state.next_sequence.saturating_sub(1),
            contiguous_sequence: state.contiguous_sequence,
            pending_count,
            dlq_count: state.dlq.len() as u64,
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
        let payload_len =
            u64::try_from(entry.payload.len()).map_err(|_| OutboxError::FrameOverflow)?;
        let frame_bytes = self
            .header_overhead_bytes
            .checked_add(payload_len)
            .ok_or(OutboxError::FrameOverflow)?;
        let available = self.max_bytes.saturating_sub(state.pending_bytes);
        if frame_bytes > available {
            return Err(OutboxError::StorageFull {
                requested: frame_bytes,
                available,
            });
        }
        let sequence = state.next_sequence;
        state.next_sequence = state.next_sequence.saturating_add(1);
        let batch_id = entry.metadata.batch_id;
        state.pending_bytes = state.pending_bytes.saturating_add(frame_bytes);
        state.by_batch_id.insert(batch_id, sequence);
        state.entries.insert(
            sequence,
            StoredEntry {
                entry: OutboxEntry {
                    metadata: entry.metadata,
                    payload: entry.payload,
                    sequence,
                    #[cfg(feature = "otel")]
                    trace_context: entry.trace_context,
                },
                frame_bytes,
                status: EntryStatus::Pending,
            },
        );
        Ok(OutboxAck {
            batch_id,
            sequence,
            frame_bytes,
            durability: entry.durability,
        })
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
            if !matches!(stored.status, EntryStatus::Pending) {
                continue;
            }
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
        let sequence = *state
            .by_batch_id
            .get(&batch_id)
            .ok_or(OutboxError::UnknownBatch(batch_id))?;
        let Some(stored) = state.entries.get_mut(&sequence) else {
            // Повторное подтверждение уже вытесненного по contiguous prefix батча идемпотентно.
            return Ok(());
        };
        match stored.status {
            EntryStatus::Pending | EntryStatus::Delivered => {
                stored.status = EntryStatus::Delivered;
                Self::advance_checkpoint(&mut state);
                Ok(())
            }
            EntryStatus::Dlq => Err(OutboxError::InvalidTransition {
                batch_id,
                current: "Dlq",
                requested: "Delivered",
            }),
        }
    }

    async fn mark_dlq(&self, batch_id: BatchId, reason: DlqReason) -> Result<(), OutboxError> {
        let mut state = self.lock()?;
        let sequence = *state
            .by_batch_id
            .get(&batch_id)
            .ok_or(OutboxError::UnknownBatch(batch_id))?;
        let dlq_entry = {
            let Some(stored) = state.entries.get_mut(&sequence) else {
                return Ok(());
            };
            if !matches!(stored.status, EntryStatus::Pending) {
                return Ok(());
            }
            stored.status = EntryStatus::Dlq;
            DlqEntry {
                entry: stored.entry.clone(),
                reason,
            }
        };
        state.dlq.push(dlq_entry);
        Self::advance_checkpoint(&mut state);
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::outbox::Durability;
    use bytes::Bytes;
    use rouse_core::{
        BatchMetadata, BundleHash, Compression, Generation, PayloadFormat, RouteTarget, SchemaId,
    };

    fn new_entry(size: usize, ts: u64) -> NewOutboxEntry {
        NewOutboxEntry {
            metadata: BatchMetadata {
                batch_id: BatchId::new(),
                bundle_hash: BundleHash::ZERO,
                schema_id: SchemaId(1),
                schema_generation: Generation::INITIAL,
                route_generation: Generation::INITIAL,
                stream: "db.t".to_owned(),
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
        }
    }

    #[tokio::test]
    async fn out_of_order_delivery_never_drops_unconfirmed_prefix() {
        let outbox = InMemoryOutbox::new(10_000);
        let a = outbox.append(new_entry(100, 10)).await.unwrap();
        let b = outbox.append(new_entry(200, 20)).await.unwrap();
        let c = outbox.append(new_entry(300, 30)).await.unwrap();

        outbox.mark_delivered(b.batch_id).await.unwrap();
        outbox.mark_delivered(c.batch_id).await.unwrap();
        let cp = outbox.checkpoint().await.unwrap();
        assert_eq!(cp.contiguous_sequence, 0, "батч 1 ещё не подтверждён");
        assert_eq!(
            cp.pending_count, 1,
            "подтверждения b и c зафиксированы, незавершён только a"
        );
        assert!(
            cp.pending_bytes > 0,
            "записи до gap удерживают память до retention"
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
        assert!(matches!(
            outbox.mark_delivered(BatchId::new()).await,
            Err(OutboxError::UnknownBatch(_))
        ));
        outbox.mark_delivered(b.batch_id).await.unwrap();
        assert_eq!(outbox.checkpoint().await.unwrap().contiguous_sequence, 2);
    }

    #[tokio::test]
    async fn enforces_byte_limit_and_duplicate_id() {
        let outbox = InMemoryOutbox::new(200).with_header_overhead(50);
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
}
