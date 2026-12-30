//! Тесты production-лимитов `InMemoryOutbox` (задача B).

use std::collections::HashSet;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use rouse_core::{
    BatchId, BatchMetadata, BundleHash, Compression, Generation, PayloadFormat, RouteTarget,
    SchemaId,
};
use rouse_store::{
    DlqReason, Durability, InMemoryOutbox, NewOutboxEntry, Outbox, OutboxCompletion, OutboxError,
    TableQuota,
};

const HEADER_OVERHEAD: u64 = 64;
const ENTRY_OVERHEAD: u64 = 512;

fn entry_for(stream: &str, size: usize, quota: TableQuota) -> NewOutboxEntry {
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
            created_at_unix_ms: 1_000,
            pinned_route: None,
        },
        payload: Bytes::from(vec![b'x'; size]),
        durability: Durability::GroupSync,
        table_quota: quota,
        #[cfg(feature = "otel")]
        trace_context: None,
        columns: Vec::new(),
        body_kind: rouse_store::BodyKind::default(),
    }
}

fn dlq_reason() -> DlqReason {
    DlqReason::clickhouse_permanent(Some(400), Some(16), "permanent".to_owned())
}

#[tokio::test]
async fn relaxed_durability_and_exact_accounting_boundary() {
    let probe = InMemoryOutbox::new(10_000);
    let first = probe
        .append(entry_for("db.t", 1_000, TableQuota::default()))
        .await
        .unwrap();
    assert_eq!(first.durability, Durability::Relaxed);
    let expected_frame = 1_000 + HEADER_OVERHEAD + ENTRY_OVERHEAD;
    assert_eq!(first.frame_bytes, expected_frame);
    assert_eq!(
        probe.checkpoint().await.unwrap().pending_bytes,
        expected_frame
    );

    // Граница ровно по учтённому размеру кадра: первый влезает, второй — нет.
    let tight = InMemoryOutbox::new(expected_frame);
    tight
        .append(entry_for("db.t", 1_000, TableQuota::default()))
        .await
        .unwrap();
    assert!(matches!(
        tight
            .append(entry_for("db.t", 1, TableQuota::default()))
            .await,
        Err(OutboxError::StorageFull { .. })
    ));
    // Освобождение RAM сразу при mark_delivered позволяет принять следующий кадр.
    tight.mark_delivered(first_id(&tight).await).await.unwrap();
    tight
        .append(entry_for("db.t", 1_000, TableQuota::default()))
        .await
        .unwrap();
}

async fn first_id(outbox: &InMemoryOutbox) -> BatchId {
    let list = outbox
        .read(
            rouse_store::OutboxCursor::default(),
            rouse_store::ReadLimits::default(),
        )
        .await
        .unwrap();
    list[0].metadata.batch_id
}

#[tokio::test]
async fn max_entries_and_table_quotas_enforced_and_released_immediately() {
    let by_count = InMemoryOutbox::with_limits(10_000_000, 2, 100);
    let a = by_count
        .append(entry_for("db.a", 100, TableQuota::default()))
        .await
        .unwrap();
    let _b = by_count
        .append(entry_for("db.b", 100, TableQuota::default()))
        .await
        .unwrap();
    assert!(matches!(
        by_count
            .append(entry_for("db.c", 100, TableQuota::default()))
            .await,
        Err(OutboxError::StorageFull { .. })
    ));
    by_count.mark_delivered(a.batch_id).await.unwrap();
    by_count
        .append(entry_for("db.c", 100, TableQuota::default()))
        .await
        .expect("после завершения слот max_entries свободен сразу");

    let quota = TableQuota {
        max_outbox_bytes: Some(2_000),
        max_pending_batches: Some(1),
    };
    let by_table = InMemoryOutbox::with_limits(10_000_000, 100, 100);
    let ta = by_table
        .append(entry_for("db.q", 100, quota))
        .await
        .unwrap();
    assert!(matches!(
        by_table.append(entry_for("db.q", 100, quota)).await,
        Err(OutboxError::StorageFull { .. })
    ));
    // Соседний поток имеет свою независимую квоту.
    let other = by_table
        .append(entry_for("db.other", 100, quota))
        .await
        .unwrap();
    by_table.mark_delivered(ta.batch_id).await.unwrap();
    by_table.mark_delivered(other.batch_id).await.unwrap();

    // `Some(0)` означает отсутствие per-table квоты.
    let zero_quota = TableQuota {
        max_outbox_bytes: Some(0),
        max_pending_batches: Some(0),
    };
    for _ in 0..5 {
        by_table
            .append(entry_for("db.zero", 100, zero_quota))
            .await
            .unwrap();
    }
}

#[tokio::test]
async fn no_double_subtraction_by_batch_cleanup_and_idempotent_marks() {
    let outbox = InMemoryOutbox::with_limits(100_000, 10, 100);
    let a = outbox
        .append(entry_for("db.t", 1_000, TableQuota::default()))
        .await
        .unwrap();
    let b = outbox
        .append(entry_for("db.t", 2_000, TableQuota::default()))
        .await
        .unwrap();
    let c = outbox
        .append(entry_for("db.t", 3_000, TableQuota::default()))
        .await
        .unwrap();
    assert_eq!(
        outbox.checkpoint().await.unwrap().pending_bytes,
        a.frame_bytes + b.frame_bytes + c.frame_bytes
    );

    // Завершаем b и c за спиной незавершённого a (out-of-order, DLQ).
    outbox.mark_delivered(b.batch_id).await.unwrap();
    outbox.mark_dlq(c.batch_id, dlq_reason()).await.unwrap();
    outbox.mark_delivered(b.batch_id).await.unwrap();
    outbox.mark_dlq(c.batch_id, dlq_reason()).await.unwrap();
    let mid = outbox.checkpoint().await.unwrap();
    assert_eq!(mid.contiguous_sequence, 0);
    assert_eq!(mid.pending_count, 1);
    assert_eq!(
        mid.pending_bytes, a.frame_bytes,
        "нет двойного вычитания при завершении"
    );
    assert_eq!(mid.dlq_count, 1);
    // Активные by_batch_id очищены сразу (не держат metadata/payload), но bounded-кэш OutboxAck
    // позволяет lookup_batch идемпотентно подтвердить дубликат в окне последних 8192 завершений.
    assert!(outbox.lookup_batch(b.batch_id).await.is_some());
    assert!(outbox.lookup_batch(c.batch_id).await.is_some());

    outbox.mark_delivered(a.batch_id).await.unwrap();
    let end = outbox.checkpoint().await.unwrap();
    assert_eq!(end.contiguous_sequence, 3);
    assert_eq!(end.pending_bytes, 0);
    assert_eq!(end.pending_count, 0);
    assert_eq!(end.dlq_count, 1);
    // После продвижения префикса записи убраны из активного Pending (is_pending_batch=false),
    // но в bounded-окне lookup_batch отдаёт компактный OutboxAck для идемпотентного дедупа.
    assert!(!outbox.is_pending_batch(b.batch_id));
    assert!(!outbox.is_pending_batch(c.batch_id));
    assert!(outbox.lookup_batch(b.batch_id).await.is_some());
    assert!(outbox.mark_delivered(b.batch_id).await.is_ok());
    assert!(outbox.mark_delivered(BatchId::new()).await.is_ok());
    assert!(outbox.mark_dlq(BatchId::new(), dlq_reason()).await.is_ok());

    // DLQ-запись в очереди хранит исходный payload, drain_dlq забирает её атомарно.
    let dlq = outbox.dlq_entries().unwrap();
    assert_eq!(dlq.len(), 1);
    assert_eq!(dlq[0].entry.payload.len(), 3_000);
    let drained = outbox.drain_dlq().unwrap();
    assert_eq!(drained.len(), 1);
    assert!(outbox.drain_dlq().unwrap().is_empty());
    assert!(outbox.dlq_entries().unwrap().is_empty());
    assert_eq!(
        outbox.checkpoint().await.unwrap().dlq_count,
        1,
        "dlq_count кумулятивен после drain"
    );

    // Имитация переполнения после вытеснения DLQ не вызывает переполнение RAM Pending.
    for _ in 0..5 {
        outbox
            .append(entry_for("db.t", 10_000, TableQuota::default()))
            .await
            .unwrap();
    }
    assert_eq!(outbox.checkpoint().await.unwrap().pending_count, 5);
}

#[tokio::test]
async fn append_dlq_bypasses_pending_quotas_and_evicts_oldest_over_dlq_cap() {
    // Глобальный max_bytes = 0 для Pending, но DLQ обязан помещаться и вытеснять старые DLQ.
    let outbox = InMemoryOutbox::with_limits(1, 1, 2);
    let p1 = outbox
        .append_dlq(
            entry_for("db.t", 5_000, TableQuota::default()),
            dlq_reason(),
        )
        .await
        .unwrap();
    let _p2 = outbox
        .append_dlq(
            entry_for("db.t", 5_000, TableQuota::default()),
            dlq_reason(),
        )
        .await
        .unwrap();
    let p3 = outbox
        .append_dlq(
            entry_for("db.t", 5_000, TableQuota::default()),
            dlq_reason(),
        )
        .await
        .unwrap();
    assert_eq!(p1.durability, Durability::Relaxed);
    assert_eq!(outbox.checkpoint().await.unwrap().pending_count, 0);
    assert_eq!(outbox.checkpoint().await.unwrap().pending_bytes, 0);
    assert_eq!(outbox.checkpoint().await.unwrap().dlq_count, 3);
    assert_eq!(outbox.dlq_dropped().unwrap(), 1);
    let kept = outbox.dlq_entries().unwrap();
    assert_eq!(kept.len(), 2);
    assert_eq!(kept[1].entry.metadata.batch_id, p3.batch_id);
    // Обычный append при max_bytes = 1 отклоняется StorageFull.
    assert!(matches!(
        outbox
            .append(entry_for("db.t", 1, TableQuota::default()))
            .await,
        Err(OutboxError::StorageFull { .. })
    ));
}

#[tokio::test]
async fn completion_listener_runs_outside_lock_only_on_real_transitions() {
    let outbox = Arc::new(InMemoryOutbox::with_limits(1 << 20, 100, 100));
    let weak = Arc::downgrade(&outbox);
    let seen: Arc<Mutex<Vec<(BatchId, OutboxCompletion)>>> = Arc::new(Mutex::new(Vec::new()));
    let seen_cb = Arc::clone(&seen);
    outbox.set_completion_listener(Some(Arc::new(move |id, completion| {
        let strong = weak.upgrade().expect("outbox жив");
        // Синхронный метод, берущий тот же Mutex состояния: если бы колбэк вызывался под локом,
        // тест завис бы и упал по timeout.
        let _ = strong.dlq_entries().expect("dlq_entries без дедлока");
        seen_cb.lock().unwrap().push((id, completion));
    })));

    let a = outbox
        .append(entry_for("db.t", 10, TableQuota::default()))
        .await
        .unwrap();
    let b = outbox
        .append(entry_for("db.t", 10, TableQuota::default()))
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(2), outbox.mark_delivered(a.batch_id))
        .await
        .expect("mark_delivered не дедлочится")
        .unwrap();
    tokio::time::timeout(
        Duration::from_secs(2),
        outbox.mark_dlq(b.batch_id, dlq_reason()),
    )
    .await
    .expect("mark_dlq не дедлочится")
    .unwrap();
    // Идемпотентные повторы и неизвестные ID не шлют повторных событий.
    outbox.mark_delivered(a.batch_id).await.unwrap();
    outbox.mark_dlq(b.batch_id, dlq_reason()).await.unwrap();
    outbox.mark_delivered(BatchId::new()).await.unwrap();
    {
        let events = seen.lock().unwrap();
        assert_eq!(events.len(), 2);
        assert_eq!(events[0], (a.batch_id, OutboxCompletion::Delivered));
        assert_eq!(events[1], (b.batch_id, OutboxCompletion::Dlq));
    }
    outbox.set_completion_listener(None);
    outbox
        .append_dlq(entry_for("db.t", 10, TableQuota::default()), dlq_reason())
        .await
        .unwrap();
    assert_eq!(
        seen.lock().unwrap().len(),
        2,
        "после снятия listener событий нет"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn concurrent_drain_dlq_and_append_dlq_partition_entries_exactly_once() {
    let outbox = Arc::new(InMemoryOutbox::with_limits(1 << 30, 100, 100_000));
    let mut tasks = Vec::new();
    for _ in 0..4 {
        let mem = Arc::clone(&outbox);
        tasks.push(tokio::spawn(async move {
            for _ in 0..200 {
                mem.append_dlq(entry_for("db.t", 32, TableQuota::default()), dlq_reason())
                    .await
                    .unwrap();
            }
        }));
    }
    let mut drained_all: Vec<BatchId> = Vec::new();
    let drain_task = {
        let mem = Arc::clone(&outbox);
        tokio::spawn(async move {
            let mut drained = Vec::new();
            for _ in 0..80 {
                for item in mem.drain_dlq().unwrap() {
                    drained.push(item.entry.metadata.batch_id);
                }
                tokio::task::yield_now().await;
            }
            drained
        })
    };
    for t in tasks {
        t.await.unwrap();
    }
    drained_all.extend(drain_task.await.unwrap());
    for item in outbox.drain_dlq().unwrap() {
        drained_all.push(item.entry.metadata.batch_id);
    }
    let unique: HashSet<BatchId> = drained_all.iter().copied().collect();
    assert_eq!(
        drained_all.len(),
        800,
        "ни одна DLQ-запись не потеряна и не продублирована"
    );
    assert_eq!(unique.len(), 800);
}

#[tokio::test]
async fn mark_dlq_full_ram_dlq_returns_backpressure_without_evicting_older() {
    let outbox = InMemoryOutbox::with_limits(1 << 20, 10, 1);
    let a = outbox
        .append(entry_for("db.t", 64, TableQuota::default()))
        .await
        .unwrap();
    let b = outbox
        .append(entry_for("db.t", 64, TableQuota::default()))
        .await
        .unwrap();
    outbox.mark_dlq(a.batch_id, dlq_reason()).await.unwrap();

    let err = outbox.mark_dlq(b.batch_id, dlq_reason()).await.unwrap_err();
    assert!(matches!(err, OutboxError::StorageFull { .. }));
    assert_eq!(
        outbox.checkpoint().await.unwrap().pending_count,
        1,
        "батч остаётся Pending"
    );
    assert_eq!(
        outbox.dlq_entries().unwrap().len(),
        1,
        "старую DLQ не вытеснили"
    );
    assert_eq!(outbox.dlq_dropped().unwrap(), 0);

    // После переноса RAM-DLQ переносчиком повтор успешен.
    let drained = outbox.drain_dlq().unwrap();
    assert_eq!(drained[0].entry.metadata.batch_id, a.batch_id);
    outbox.mark_dlq(b.batch_id, dlq_reason()).await.unwrap();
    assert_eq!(outbox.checkpoint().await.unwrap().pending_count, 0);
}
