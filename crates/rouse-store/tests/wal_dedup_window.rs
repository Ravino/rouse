//! Минимальное воспроизведение дефекта M8: вытеснение ещё не доставленного `BatchId`
//! из окна `dedup_window_entries` делает невозможным `mark_delivered`/`mark_dlq`.
//!
//! Тест помечен `#[ignore]`, чтобы не блокировать гейт до исправления в `rust-engineer`.
//! Запуск воспроизведения:
//! `cargo test -p rouse-store --test wal_dedup_window -- --ignored`

use bytes::Bytes;
use rouse_core::{
    BatchId, BatchMetadata, BundleHash, Compression, Generation, PayloadFormat, RouteTarget,
    SchemaId,
};
use rouse_store::{
    Durability, NewOutboxEntry, Outbox, OutboxCursor, ReadLimits, WalConfig, WalOutbox,
};
use tempfile::TempDir;

fn entry(id: BatchId) -> NewOutboxEntry {
    NewOutboxEntry {
        metadata: BatchMetadata {
            batch_id: id,
            bundle_hash: BundleHash::compute(b"dedup-window-repro"),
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

#[tokio::test]
async fn undelivered_batch_evicted_from_dedup_window_cannot_be_delivered() {
    let dir = TempDir::new().unwrap();
    let wal = WalOutbox::open(WalConfig {
        dir: dir.path().to_owned(),
        max_wal_bytes: 1 << 20,
        max_pending_batches: 16,
        max_frame_bytes: 64 << 10,
        dedup_window_entries: 2,
        ..WalConfig::default()
    })
    .await
    .unwrap();

    let a = BatchId::new();
    wal.append(entry(a)).await.unwrap();
    wal.append(entry(BatchId::new())).await.unwrap();
    // Третья вставка при capacity = 2 вытесняет самый старый ID (батч A), хотя он ещё Pending.
    wal.append(entry(BatchId::new())).await.unwrap();

    let visible = wal
        .read(OutboxCursor::default(), ReadLimits::default())
        .await
        .unwrap();
    assert_eq!(
        visible.len(),
        3,
        "read по-прежнему отдаёт батч A как недоставленный"
    );

    // Ожидаемое поведение: доставка ранее принятого Pending-батча не должна зависеть от
    // окна дедупликации. До исправления возвращалось Err(UnknownBatch(a)).
    // Сначала завершаем b и c при gap на a: префикс не двигается, пока a Pending.
    for entry in &visible {
        if entry.metadata.batch_id != a {
            wal.mark_delivered(entry.metadata.batch_id).await.unwrap();
        }
    }
    assert_eq!(wal.checkpoint().await.unwrap().contiguous_sequence, 0);
    assert!(wal.used_bytes() > 0);

    // Доставка вытесненного из dedup-окна батча A закрывает gap и освобождает место.
    wal.mark_delivered(a).await.unwrap();
    let cp = wal.checkpoint().await.unwrap();
    assert_eq!(cp.contiguous_sequence, 3);
    assert_eq!(cp.pending_count, 0);
    assert_eq!(wal.used_bytes(), 0);
    wal.shutdown().await.unwrap();
}
