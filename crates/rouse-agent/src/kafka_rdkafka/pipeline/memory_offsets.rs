//! Водяной знак коммитов Kafka offsets для маршрутов `storage = "memory"`.
//!
//! Коммит возможен только за непрерывным префиксом offsets, уже доставленных в ClickHouse
//! (`Delivered`) либо durable сохранённых в дисковый DLQ (`poison` и перенесённый RAM-DLQ).
//! Модуль компилируется только в составе `pipeline.rs` (фича `kafka` + `arrow` + `schemas`).

use std::collections::{BTreeSet, HashMap};
use std::sync::{Arc, Mutex, OnceLock, PoisonError, Weak};
use std::time::Duration;

use rouse_core::BatchId;
use rouse_store::{InMemoryOutbox, OutboxCompletion};

use crate::kafka::{KafkaCommitOffset, KafkaOffset, KafkaPartition};

/// Интервал переноса RAM-DLQ в дисковый DLQ и коммита разрешённых offsets (без ключа конфига).
pub(super) const MEMORY_OFFSET_COMMIT_INTERVAL: Duration = Duration::from_millis(500);

#[derive(Default)]
struct TrackerState {
    /// Ещё не разрешённые offsets по партициям (не подтверждённые в CH и не durable DLQ).
    pending_offsets: HashMap<KafkaPartition, BTreeSet<i64>>,
    /// Верхняя граница (`max_registered_offset + 1`) увиденных offsets на партицию.
    last_seen_next: HashMap<KafkaPartition, i64>,
    /// Последняя успешно закоммиченная позиция `next_offset` (чтобы не слать повторные RPC).
    committed_next: HashMap<KafkaPartition, i64>,
    /// Связь RAM-батча с его offsets до подтверждения доставки / переноса DLQ на диск.
    batch_to_offsets: HashMap<BatchId, Vec<(KafkaPartition, i64)>>,
}

pub(super) struct TrackerInner {
    state: Mutex<TrackerState>,
}

/// Синхронный (под `Mutex`, без async/сети) трекер offsets memory-маршрута.
pub(super) struct MemoryCommitTracker {
    inner: Arc<TrackerInner>,
}

impl MemoryCommitTracker {
    pub(super) fn new() -> Self {
        Self {
            inner: Arc::new(TrackerInner {
                state: Mutex::new(TrackerState::default()),
            }),
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, TrackerState> {
        self.inner
            .state
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    /// Регистрирует offsets, помещённые в RAM-батч `batch_id`.
    ///
    /// Повторная регистрация того же `batch_id` (`DuplicateBatch` / перечитывание) идемпотентна:
    /// первый список не затирается, дополнительные новые пары дополняются без дублей.
    pub(super) fn register_batch(&self, batch_id: BatchId, offsets: &[(KafkaPartition, i64)]) {
        let mut state = self.lock();
        let mut pairs = Vec::with_capacity(offsets.len());
        for (part, offset) in offsets {
            let next = offset.saturating_add(1);
            let entry = state.last_seen_next.entry(part.clone()).or_insert(next);
            if *entry < next {
                *entry = next;
            }
            state
                .pending_offsets
                .entry(part.clone())
                .or_default()
                .insert(*offset);
            pairs.push((part.clone(), *offset));
        }
        let tracked = state.batch_to_offsets.entry(batch_id).or_default();
        for pair in pairs {
            if !tracked.contains(&pair) {
                tracked.push(pair);
            }
        }
    }

    /// Помечает offsets как уже durable (poison записан в дисковый DLQ либо группа отклонена до RAM).
    ///
    /// Не даёт watermark прыгнуть через более низкие незавершённые offsets других RAM-батчей.
    pub(super) fn register_resolved(&self, offsets: &[(KafkaPartition, i64)]) {
        let mut state = self.lock();
        for (part, offset) in offsets {
            let next = offset.saturating_add(1);
            let entry = state.last_seen_next.entry(part.clone()).or_insert(next);
            if *entry < next {
                *entry = next;
            }
            remove_pending(&mut state, part, *offset);
        }
    }

    /// Удаляет offsets DLQ-батчей только после фактического переноса их DLQ на диск.
    #[cfg(test)]
    pub(super) fn resolve_dlq_batches(&self, batch_ids: &[BatchId]) {
        let mut state = self.lock();
        for batch_id in batch_ids {
            resolve_batch_offsets(&mut state, *batch_id);
        }
    }

    /// Событие слушателя `InMemoryOutbox`. `Dlq` (RAM-DLQ) не снимает offsets; снимает только
    /// `Delivered` (CH ACK) или `DlqPersisted` (запись удалена из RAM-DLQ после durable диска).
    fn on_completion(inner: &TrackerInner, batch_id: BatchId, completion: OutboxCompletion) {
        if !matches!(
            completion,
            OutboxCompletion::Delivered | OutboxCompletion::DlqPersisted
        ) {
            return;
        }
        let mut state = inner.state.lock().unwrap_or_else(PoisonError::into_inner);
        resolve_batch_offsets(&mut state, batch_id);
    }

    /// Очищает состояние отозванных партиций; отозванные партиции никогда не коммитятся.
    pub(super) fn revoke_partitions(&self, partitions: &[KafkaPartition]) {
        let mut state = self.lock();
        for part in partitions {
            prune_partition(&mut state, part);
        }
    }

    /// Оставляет состояние только для партиций из нового назначения (`Assigned`).
    pub(super) fn retain_partitions(&self, assigned: &[KafkaPartition]) {
        let mut state = self.lock();
        let mut obsolete: Vec<KafkaPartition> = Vec::new();
        for part in state
            .last_seen_next
            .keys()
            .chain(state.pending_offsets.keys())
        {
            if !assigned.contains(part) && !obsolete.contains(part) {
                obsolete.push(part.clone());
            }
        }
        for part in obsolete {
            prune_partition(&mut state, &part);
        }
    }

    /// Список кандидатов `next_offset` строго монотонный и только для текущего `Assigned`.
    pub(super) fn commit_candidates(&self, assigned: &[KafkaPartition]) -> Vec<KafkaCommitOffset> {
        let state = self.lock();
        let mut out = Vec::new();
        for part in assigned {
            let next_offset = match state
                .pending_offsets
                .get(part)
                .and_then(|set| set.iter().next().copied())
            {
                Some(min_unresolved) => min_unresolved,
                None => match state.last_seen_next.get(part).copied() {
                    Some(highest_next) => highest_next,
                    None => continue,
                },
            };
            // `next_offset = 0` — стартовая позиция без продвижения (не делаем лишний RPC/откат назад).
            if next_offset <= 0 {
                continue;
            }
            if state
                .committed_next
                .get(part)
                .is_some_and(|&committed| next_offset <= committed)
            {
                continue;
            }
            out.push(KafkaCommitOffset {
                partition: part.clone(),
                next_offset: KafkaOffset(next_offset),
            });
        }
        out
    }

    /// Фиксирует подтверждённый брокером коммит (вызывается только после `Ok(())` от `commit_offsets`).
    pub(super) fn mark_committed(&self, commits: &[KafkaCommitOffset]) {
        let mut state = self.lock();
        for commit in commits {
            let next = commit.next_offset.0;
            let entry = state
                .committed_next
                .entry(commit.partition.clone())
                .or_insert(next);
            if *entry < next {
                *entry = next;
            }
        }
    }

    #[cfg(test)]
    pub(super) fn pending_offset_count(&self) -> usize {
        self.lock()
            .pending_offsets
            .values()
            .map(BTreeSet::len)
            .sum()
    }
}

fn remove_pending(state: &mut TrackerState, part: &KafkaPartition, offset: i64) {
    let mut empty = false;
    if let Some(set) = state.pending_offsets.get_mut(part) {
        set.remove(&offset);
        empty = set.is_empty();
    }
    if empty {
        state.pending_offsets.remove(part);
    }
}

fn resolve_batch_offsets(state: &mut TrackerState, batch_id: BatchId) {
    if let Some(pairs) = state.batch_to_offsets.remove(&batch_id) {
        for (part, offset) in pairs {
            remove_pending(state, &part, offset);
        }
    }
}

fn prune_partition(state: &mut TrackerState, part: &KafkaPartition) {
    state.pending_offsets.remove(part);
    state.last_seen_next.remove(part);
    state.committed_next.remove(part);
    state.batch_to_offsets.retain(|_, offsets| {
        offsets.retain(|(p, _)| p != part);
        !offsets.is_empty()
    });
}

// --- Мультиплексор слушателя на общий `InMemoryOutbox` ----------------------------------------
//
// В процессе один общий `InMemoryOutbox` может делить несколько memory Kafka-движков (и push).
// Один слот `set_completion_listener` перезаписывал бы предыдущий движок, поэтому на хранилище
// ставится единый fan-out слушатель, рассылающий событие всем живым трекерам данного стора:
// каждый трекер обрабатывает только знакомые ему `batch_id` и игнорирует чужие как no-op.

type TrackerRegistry = HashMap<usize, Vec<Weak<TrackerInner>>>;

fn registry() -> &'static Mutex<TrackerRegistry> {
    static REGISTRY: OnceLock<Mutex<TrackerRegistry>> = OnceLock::new();
    REGISTRY.get_or_init(|| Mutex::new(HashMap::new()))
}

/// RAII-регистрация трекера в fan-out слушателе `InMemoryOutbox`.
///
/// При `Drop` удаляет свою `Weak`-ссылку, а когда трекеров у стора не осталось — снимает
/// `set_completion_listener(None)`. Слушатель хранит только `Weak` трекеров и не продлевает их жизнь.
pub(super) struct MemoryListenerRegistration {
    outbox: Arc<InMemoryOutbox>,
    key: usize,
    weak: Weak<TrackerInner>,
}

impl Drop for MemoryListenerRegistration {
    fn drop(&mut self) {
        let mut guard = registry().lock().unwrap_or_else(PoisonError::into_inner);
        let mut last = false;
        if let Some(list) = guard.get_mut(&self.key) {
            list.retain(|w| !w.ptr_eq(&self.weak));
            last = list.is_empty();
        }
        if last {
            guard.remove(&self.key);
            self.outbox.set_completion_listener(None);
        }
    }
}

pub(super) fn attach_memory_listener(
    outbox: &Arc<InMemoryOutbox>,
    tracker: &MemoryCommitTracker,
) -> MemoryListenerRegistration {
    let key = Arc::as_ptr(outbox) as usize;
    let weak = Arc::downgrade(&tracker.inner);
    let fanout_key = key;
    {
        let mut guard = registry().lock().unwrap_or_else(PoisonError::into_inner);
        let list = guard.entry(key).or_default();
        list.retain(|w| w.strong_count() > 0);
        list.push(weak.clone());
    }
    outbox.set_completion_listener(Some(Arc::new(move |batch_id, completion| {
        let targets: Vec<Arc<TrackerInner>> = {
            let guard = registry().lock().unwrap_or_else(PoisonError::into_inner);
            guard
                .get(&fanout_key)
                .map(|list| list.iter().filter_map(Weak::upgrade).collect())
                .unwrap_or_default()
        };
        for target in targets {
            MemoryCommitTracker::on_completion(&target, batch_id, completion);
        }
    })));
    MemoryListenerRegistration {
        outbox: Arc::clone(outbox),
        key,
        weak,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;
    use rouse_core::{
        BatchMetadata, BundleHash, Compression, Generation, PayloadFormat, RouteTarget, SchemaId,
    };
    use rouse_store::{DlqReason, Durability, NewOutboxEntry, Outbox, TableQuota};

    fn part(id: i32) -> KafkaPartition {
        KafkaPartition {
            topic: "events".to_owned(),
            partition: id,
        }
    }

    fn pairs(part_id: i32, offsets: &[i64]) -> Vec<(KafkaPartition, i64)> {
        offsets.iter().map(|o| (part(part_id), *o)).collect()
    }

    fn next_offset(tracker: &MemoryCommitTracker, p: &KafkaPartition) -> Option<i64> {
        tracker
            .commit_candidates(std::slice::from_ref(p))
            .first()
            .map(|c| c.next_offset.0)
    }

    #[test]
    fn watermark_advances_only_over_continuous_resolved_prefix() {
        let tracker = MemoryCommitTracker::new();
        let p = part(0);
        tracker.register_batch(BatchId::new(), &pairs(0, &[0, 1, 2, 3]));

        assert_eq!(next_offset(&tracker, &p), None);
        tracker.register_resolved(&pairs(0, &[0]));
        assert_eq!(next_offset(&tracker, &p), Some(1));
        // Out-of-order завершение 2 и 3 не перепрыгивает дырку на 1.
        tracker.register_resolved(&pairs(0, &[2, 3]));
        assert_eq!(next_offset(&tracker, &p), Some(1));
        tracker.register_resolved(&pairs(0, &[1]));
        assert_eq!(next_offset(&tracker, &p), Some(4));

        tracker.mark_committed(&[KafkaCommitOffset {
            partition: p.clone(),
            next_offset: KafkaOffset(4),
        }]);
        assert_eq!(next_offset(&tracker, &p), None);

        tracker.register_batch(BatchId::new(), &pairs(0, &[4, 5]));
        assert_eq!(tracker.commit_candidates(std::slice::from_ref(&p)).len(), 0);
        tracker.register_resolved(&pairs(0, &[4]));
        assert_eq!(next_offset(&tracker, &p), Some(5));
        tracker.register_resolved(&pairs(0, &[5]));
        assert_eq!(next_offset(&tracker, &p), Some(6));
    }

    #[test]
    fn poison_does_not_unblock_commit_past_lower_pending_hole() {
        let tracker = MemoryCommitTracker::new();
        let p = part(0);
        tracker.register_batch(BatchId::new(), &pairs(0, &[0, 1]));
        tracker.register_resolved(&pairs(0, &[3]));
        tracker.register_batch(BatchId::new(), &pairs(0, &[2, 4]));
        assert_eq!(next_offset(&tracker, &p), None);

        tracker.register_resolved(&pairs(0, &[1, 2]));
        assert_eq!(next_offset(&tracker, &p), None, "offset 0 ещё не завершён");
        tracker.register_resolved(&pairs(0, &[0]));
        assert_eq!(
            next_offset(&tracker, &p),
            Some(4),
            "0..3 разрешены, offset 4 ещё нет"
        );
        tracker.register_resolved(&pairs(0, &[4]));
        assert_eq!(next_offset(&tracker, &p), Some(5));
    }

    #[test]
    fn duplicate_batch_registration_and_repeats_are_idempotent() {
        let tracker = MemoryCommitTracker::new();
        let p = part(0);
        let id = BatchId::new();
        tracker.register_batch(id, &pairs(0, &[0, 1]));
        tracker.register_batch(id, &pairs(0, &[0, 1]));
        tracker.register_batch(id, &pairs(0, &[1, 2]));
        assert_eq!(tracker.pending_offset_count(), 3);
        tracker.resolve_dlq_batches(&[BatchId::new()]);
        assert_eq!(tracker.pending_offset_count(), 3);
        tracker.resolve_dlq_batches(&[id]);
        assert_eq!(tracker.pending_offset_count(), 0);
        assert_eq!(next_offset(&tracker, &p), Some(3));
        tracker.resolve_dlq_batches(&[id]);
        assert_eq!(next_offset(&tracker, &p), Some(3));
    }

    #[test]
    fn dlq_batch_waits_for_disk_persist_before_resolving_offsets() {
        let tracker = MemoryCommitTracker::new();
        let p = part(0);
        let id = BatchId::new();
        tracker.register_batch(id, &pairs(0, &[10, 11]));
        MemoryCommitTracker::on_completion(&tracker.inner, id, OutboxCompletion::Dlq);
        assert_eq!(
            next_offset(&tracker, &p),
            Some(10),
            "RAM DLQ без записи на диск не коммитится"
        );
        // После переноса на диск хранилище шлёт `DlqPersisted` из remove_dlq — он разрешает offsets.
        MemoryCommitTracker::on_completion(&tracker.inner, id, OutboxCompletion::DlqPersisted);
        assert_eq!(next_offset(&tracker, &p), Some(12));
        assert_eq!(tracker.pending_offset_count(), 0);
    }

    #[test]
    fn revoke_clears_partition_and_ignores_late_completions_of_old_batches() {
        let tracker = MemoryCommitTracker::new();
        let old_id = BatchId::new();
        let p0 = part(0);
        let p1 = part(1);
        tracker.register_batch(
            old_id,
            &[(p0.clone(), 0), (p0.clone(), 1), (p1.clone(), 50)],
        );
        tracker.mark_committed(&[KafkaCommitOffset {
            partition: p0.clone(),
            next_offset: KafkaOffset(2),
        }]);
        tracker.revoke_partitions(std::slice::from_ref(&p0));
        assert!(
            tracker
                .commit_candidates(std::slice::from_ref(&p0))
                .is_empty()
        );
        assert_eq!(tracker.pending_offset_count(), 1);

        tracker.retain_partitions(std::slice::from_ref(&p1));
        let new_id = BatchId::new();
        tracker.register_batch(new_id, &pairs(0, &[0, 1, 2]));
        MemoryCommitTracker::on_completion(&tracker.inner, old_id, OutboxCompletion::Delivered);
        assert_eq!(next_offset(&tracker, &p0), None);
        MemoryCommitTracker::on_completion(&tracker.inner, new_id, OutboxCompletion::Delivered);
        assert_eq!(next_offset(&tracker, &p0), Some(3));
        assert_eq!(tracker.pending_offset_count(), 0);
    }

    #[test]
    fn retain_partitions_drops_only_unassigned_partitions() {
        let tracker = MemoryCommitTracker::new();
        let p0 = part(0);
        let p1 = part(1);
        tracker.register_batch(BatchId::new(), &[(p0.clone(), 7), (p1.clone(), 8)]);
        tracker.retain_partitions(std::slice::from_ref(&p1));
        assert_eq!(tracker.pending_offset_count(), 1);
        assert_eq!(next_offset(&tracker, &p1), Some(8));
        assert!(
            tracker
                .commit_candidates(std::slice::from_ref(&p0))
                .is_empty()
        );
    }

    #[tokio::test]
    async fn fanout_notifies_all_engines_and_unregisters_cleanly() {
        let outbox = Arc::new(InMemoryOutbox::with_limits(1 << 20, 100, 100));
        let t1 = MemoryCommitTracker::new();
        let t2 = MemoryCommitTracker::new();
        let reg1 = attach_memory_listener(&outbox, &t1);
        let reg2 = attach_memory_listener(&outbox, &t2);

        let e1 = new_test_entry();
        let id1 = e1.metadata.batch_id;
        t1.register_batch(id1, &pairs(0, &[0]));
        t2.register_batch(id1, &pairs(1, &[5]));
        outbox.append(e1).await.unwrap();
        outbox.mark_delivered(id1).await.unwrap();
        assert_eq!(
            t1.pending_offset_count(),
            0,
            "fanout дошёл до обоих трекеров"
        );
        assert_eq!(t2.pending_offset_count(), 0);

        drop(reg1);
        let e2 = new_test_entry();
        let id2 = e2.metadata.batch_id;
        t1.register_batch(id2, &pairs(0, &[1]));
        t2.register_batch(id2, &pairs(1, &[6]));
        outbox.append(e2).await.unwrap();
        outbox.mark_delivered(id2).await.unwrap();
        assert_eq!(
            t1.pending_offset_count(),
            1,
            "отписанный движок больше не получает события"
        );
        assert_eq!(t2.pending_offset_count(), 0);

        drop(reg2);
        assert_eq!(t2.pending_offset_count(), 0);
    }

    #[tokio::test]
    async fn cross_engine_remove_dlq_notifies_owner_tracker_via_fanout() {
        let outbox = Arc::new(InMemoryOutbox::with_limits(1 << 20, 100, 100));
        let t1 = MemoryCommitTracker::new();
        let t2 = MemoryCommitTracker::new();
        let _reg1 = attach_memory_listener(&outbox, &t1);
        let _reg2 = attach_memory_listener(&outbox, &t2);

        let e2 = new_test_entry();
        let id2 = e2.metadata.batch_id;
        t2.register_batch(id2, &pairs(0, &[7]));
        outbox.append(e2).await.unwrap();
        outbox
            .mark_dlq(id2, DlqReason::clickhouse_permanent(None, None, "x".into()))
            .await
            .unwrap();

        // Общий RAM-DLQ смотрится без удаления (`peek_dlq`); только после записи на диск `remove_dlq`
        // рассылает `DlqPersisted` всем трекерам — владелец (движок 2) разрешает свои offsets.
        let peeked = outbox.peek_dlq(16).unwrap();
        assert_eq!(peeked.len(), 1);
        assert_eq!(next_offset(&t2, &part(0)), Some(7));
        assert_eq!(
            outbox
                .remove_dlq(&[peeked[0].entry.metadata.batch_id])
                .unwrap(),
            1
        );
        assert_eq!(next_offset(&t2, &part(0)), Some(8));
        assert_eq!(t2.pending_offset_count(), 0);
        assert_eq!(t1.pending_offset_count(), 0);
    }

    #[tokio::test]
    async fn pre_registration_before_append_survives_instant_delivery() {
        let outbox = Arc::new(InMemoryOutbox::with_limits(1 << 20, 100, 100));
        let tracker = MemoryCommitTracker::new();
        let _reg = attach_memory_listener(&outbox, &tracker);
        let p = part(0);

        // 1) Старый (багgy) порядок показан эталонно: регистрация ДО append и mark_delivered.
        let e = new_test_entry();
        let id = e.metadata.batch_id;
        tracker.register_batch(id, &pairs(0, &[0, 1]));
        outbox.append(e).await.unwrap();
        // Мгновенная доставка синхронно вызывает listener внутри mark_delivered.
        outbox.mark_delivered(id).await.unwrap();
        assert_eq!(
            tracker.pending_offset_count(),
            0,
            "событие доставки не потеряно"
        );
        assert_eq!(next_offset(&tracker, &p), Some(2));

        // 2) Оригинал был Pending при DuplicateBatch: pre-registration уже сделана, далее оригинал
        // завершается ДО следующего действия — событие Delivered само снимает offsets без ручного resolve.
        let e2 = new_test_entry();
        let id2 = e2.metadata.batch_id;
        tracker.register_batch(id2, &pairs(0, &[2, 3]));
        outbox.append(e2).await.unwrap();
        outbox.mark_delivered(id2).await.unwrap();
        assert_eq!(tracker.pending_offset_count(), 0);
        assert_eq!(next_offset(&tracker, &p), Some(4));
    }

    #[tokio::test]
    async fn dropped_native_batch_ack_resolves_kafka_offsets_past_bad_hole() {
        let outbox = std::sync::Arc::new(InMemoryOutbox::new(1 << 20));
        let tracker = MemoryCommitTracker::new();
        let _reg = attach_memory_listener(&outbox, &tracker);
        let p = part(0);

        let good1 = BatchId::new();
        let bad = BatchId::new();
        let good2 = BatchId::new();
        for (id, off) in [(good1, 10), (bad, 11), (good2, 12)] {
            tracker.register_batch(id, &pairs(0, &[off]));
            let mut e = new_test_entry();
            e.metadata.batch_id = id;
            e.metadata.format = PayloadFormat::Native;
            outbox.append(e).await.unwrap();
        }
        assert_eq!(next_offset(&tracker, &p), Some(10));

        // Хороший первый кадр доставлен в CH.
        outbox.mark_delivered(good1).await.unwrap();
        assert_eq!(next_offset(&tracker, &p), Some(11));

        // Битый второй кадр отброшен post-WAL фильтром и снят тем же mark_delivered_many:
        // Kafka offset 11 разрешается, несмотря на то что good2 (offset 12) ещё не доставлен (застрял в ретраях).
        outbox.mark_delivered_many(&[bad]).await.unwrap();
        assert_eq!(
            next_offset(&tracker, &p),
            Some(12),
            "отброшенный и подтверждённый кадр не держит дырку в коммите Kafka offsets"
        );
        assert_eq!(
            tracker.pending_offset_count(),
            1,
            "открыт только ещё не доставленный good2"
        );
        assert_eq!(outbox.checkpoint().await.unwrap().pending_count, 1);
        assert_eq!(
            outbox.checkpoint().await.unwrap().dlq_count,
            0,
            "отброс идёт без DLQ"
        );

        // Повторный ack битого кадра идемпотентен и не двигает offsets назад/случайно.
        outbox.mark_delivered(bad).await.unwrap();
        assert_eq!(next_offset(&tracker, &p), Some(12));

        // После доставки good2 все offsets партиции разрешены (следующий next_offset = 13).
        outbox.mark_delivered(good2).await.unwrap();
        assert_eq!(tracker.pending_offset_count(), 0);
        assert_eq!(next_offset(&tracker, &p), Some(13));
        assert_eq!(outbox.checkpoint().await.unwrap().pending_count, 0);
    }

    fn new_test_entry() -> NewOutboxEntry {
        NewOutboxEntry {
            metadata: BatchMetadata {
                batch_id: BatchId::new(),
                bundle_hash: BundleHash::ZERO,
                schema_id: SchemaId(1),
                schema_generation: Generation::INITIAL,
                route_generation: Generation::INITIAL,
                stream: "db.mem".to_owned(),
                target: RouteTarget::DefaultPool,
                format: PayloadFormat::ArrowIpc,
                compression: Compression::None,
                row_count: 1,
                uncompressed_bytes: 1,
                created_at_unix_ms: 1,
                pinned_route: None,
            },
            payload: Bytes::from_static(b"x"),
            durability: Durability::GroupSync,
            table_quota: TableQuota::default(),
            #[cfg(feature = "otel")]
            trace_context: None,
            columns: Vec::new(),
            body_kind: rouse_store::BodyKind::default(),
        }
    }
}
