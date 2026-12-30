//! Стресс-воспроизведение гонки M8: `mark_delivered`/`mark_dlq` отправляют ACK до
//! `actor.publish_checkpoint()`, поэтому lock-free `checkpoint()` сразу после ACK
//! при непродвинутом contiguous prefix (gap в голове) может вернуть устаревший `pending_count`.
//!
//! Запуск воспроизведения:
//! `cargo test -p rouse-store --test wal_checkpoint_race -- --ignored --nocapture`

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use bytes::Bytes;
use rouse_core::{
    BatchId, BatchMetadata, BundleHash, Compression, Generation, PayloadFormat, RouteTarget,
    SchemaId,
};
use rouse_store::{
    DlqReason, Durability, NewOutboxEntry, Outbox, OutboxCursor, ReadLimits, WalConfig, WalOutbox,
};
use tempfile::TempDir;

fn entry(id: BatchId) -> NewOutboxEntry {
    NewOutboxEntry {
        metadata: BatchMetadata {
            batch_id: id,
            bundle_hash: BundleHash::compute(b"cp-race"),
            schema_id: SchemaId(1),
            schema_generation: Generation::INITIAL,
            route_generation: Generation::INITIAL,
            stream: "db.events".to_owned(),
            target: RouteTarget::DefaultPool,
            format: PayloadFormat::RawBytes,
            compression: Compression::None,
            row_count: 1,
            uncompressed_bytes: 4,
            created_at_unix_ms: 1_800_000_000_000,
            pinned_route: None,
        },
        payload: Bytes::from_static(b"data"),
        durability: Durability::GroupSync,
        table_quota: rouse_store::TableQuota::default(),
        #[cfg(feature = "otel")]
        trace_context: None,
        columns: Vec::new(),
        body_kind: rouse_store::BodyKind::default(),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn checkpoint_immediately_after_mark_dlq_reflects_transition() {
    let dir = TempDir::new().unwrap();
    let wal = WalOutbox::open(WalConfig {
        dir: dir.path().to_owned(),
        max_wal_bytes: 64 << 20,
        max_pending_batches: 1024,
        max_segment_bytes: 16 << 20,
        max_frame_bytes: 64 << 10,
        group_sync_delay: Duration::from_millis(1),
        ..WalConfig::default()
    })
    .await
    .unwrap();

    // Фоновые задачи создают вытеснение потоков ОС, расширяя окно между reply.send и publish_checkpoint.
    let stop = Arc::new(AtomicBool::new(false));
    let mut spinners = Vec::new();
    for _ in 0..4 {
        let stop = Arc::clone(&stop);
        spinners.push(tokio::task::spawn_blocking(move || {
            while !stop.load(Ordering::Relaxed) {
                std::hint::spin_loop();
            }
        }));
    }

    let mut observed_stale = 0u32;
    for i in 0..300u64 {
        let a = BatchId::new();
        let b = BatchId::new();
        let c = BatchId::new();
        wal.append(entry(a)).await.unwrap();
        wal.append(entry(b)).await.unwrap();
        wal.append(entry(c)).await.unwrap();

        // Завершаем b и c при gap на a: contiguous_sequence остаётся на прежнем значении (3 * i).
        wal.mark_delivered(b).await.unwrap();
        wal.mark_dlq(
            c,
            DlqReason::clickhouse_permanent(Some(400), Some(60), "bad".into()),
        )
        .await
        .unwrap();

        let cp = wal.checkpoint().await.unwrap();
        // dlq_count по контракту Checkpoint — общее число записей в DLQ за жизнь WAL.
        if cp.pending_count != 1 || cp.dlq_count != i + 1 || cp.contiguous_sequence != 3 * i {
            observed_stale += 1;
        }
        let visible = wal
            .read(OutboxCursor::default(), ReadLimits::default())
            .await
            .unwrap();
        assert_eq!(visible.len(), 1, "read видит только Pending-батч a");
        wal.mark_delivered(a).await.unwrap();
    }
    stop.store(true, Ordering::Relaxed);
    for spinner in spinners {
        spinner.await.unwrap();
    }
    wal.shutdown().await.unwrap();
    assert_eq!(
        observed_stale, 0,
        "checkpoint() вернул устаревшее состояние после ACK mark_delivered/mark_dlq: {observed_stale}/300 раз"
    );
}
