use std::fs::OpenOptions;
use std::io::{Read, Seek, SeekFrom, Write};
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use proptest::prelude::*;
use tempfile::tempdir;

use rouse_core::{
    BatchId, BatchMetadata, BundleHash, Compression, Generation, PayloadFormat, RouteTarget,
    SchemaId,
};

use super::frame::{FIXED_HEADER_LEN, FrameKind, PreparedFrame, decode_frame};
use super::metrics::WalSyncFile;
use super::*;
use crate::memory::InMemoryOutbox;

fn sample_metadata(batch_id: BatchId, size: usize, ts: u64) -> BatchMetadata {
    BatchMetadata {
        batch_id,
        bundle_hash: BundleHash::compute(b"bundle-1"),
        schema_id: SchemaId(42),
        schema_generation: Generation::INITIAL,
        route_generation: Generation::INITIAL,
        stream: "db.events".to_owned(),
        target: RouteTarget::DefaultPool,
        format: PayloadFormat::ArrowIpc,
        compression: Compression::None,
        row_count: 1,
        uncompressed_bytes: size as u64,
        created_at_unix_ms: ts,
        pinned_route: None,
    }
}

fn entry(size: usize, ts: u64) -> NewOutboxEntry {
    let id = BatchId::new();
    NewOutboxEntry {
        metadata: sample_metadata(id, size, ts),
        payload: Bytes::from(vec![b'x'; size]),
        durability: Durability::GroupSync,
        #[cfg(feature = "otel")]
        trace_context: None,
    }
}

fn fast_config(dir: &std::path::Path, max_bytes: u64) -> WalConfig {
    WalConfig {
        dir: dir.to_owned(),
        max_wal_bytes: max_bytes,
        max_frame_bytes: max_bytes.min(8 << 20),
        max_segment_bytes: 64 << 20,
        group_sync_delay: Duration::from_millis(1),
        ..WalConfig::default()
    }
}

async fn exercise_outbox_contract<O: Outbox>(outbox: &O) -> (Vec<u64>, Vec<u64>) {
    let a = outbox.append(entry(100, 10)).await.unwrap();
    let b = outbox.append(entry(200, 20)).await.unwrap();
    let c = outbox.append(entry(300, 30)).await.unwrap();
    let d = outbox.append(entry(400, 40)).await.unwrap();

    // Доставляем b и переводим c в DLQ до подтверждения a (gap).
    outbox.mark_delivered(b.batch_id).await.unwrap();
    outbox
        .mark_dlq(
            c.batch_id,
            DlqReason::clickhouse_permanent(Some(404), Some(60), "unknown table".into()),
        )
        .await
        .unwrap();
    let cp = outbox.checkpoint().await.unwrap();
    assert_eq!(cp.contiguous_sequence, 0);
    assert_eq!(cp.pending_count, 2);
    assert_eq!(cp.dlq_count, 1);
    assert_eq!(cp.oldest_unacked_unix_ms, Some(10));

    // Переход Dlq -> Delivered запрещён.
    assert!(matches!(
        outbox.mark_delivered(c.batch_id).await,
        Err(OutboxError::InvalidTransition {
            current: "Dlq",
            requested: "Delivered",
            ..
        })
    ));

    let visible = outbox
        .read(OutboxCursor::default(), ReadLimits::default())
        .await
        .unwrap();
    let visible_ids: Vec<u64> = visible.iter().map(|e| e.sequence).collect();
    assert_eq!(visible_ids, vec![1, 4]);
    assert_eq!(visible[0].payload.len(), 100);
    assert_eq!(visible[1].payload.len(), 400);

    // Повторный append с тем же BatchId не создаёт дубль.
    let dup = NewOutboxEntry {
        metadata: sample_metadata(a.batch_id, 100, 10),
        payload: Bytes::from(vec![b'x'; 100]),
        durability: Durability::GroupSync,
        #[cfg(feature = "otel")]
        trace_context: None,
    };
    assert!(matches!(
        outbox.append(dup).await,
        Err(OutboxError::DuplicateBatch(id)) if id == a.batch_id
    ));

    outbox.mark_delivered(a.batch_id).await.unwrap();
    let cp = outbox.checkpoint().await.unwrap();
    assert_eq!(cp.contiguous_sequence, 3);
    assert_eq!(cp.pending_count, 1);
    assert_eq!(cp.oldest_unacked_unix_ms, Some(40));

    outbox.mark_delivered(d.batch_id).await.unwrap();
    let cp = outbox.checkpoint().await.unwrap();
    assert_eq!(cp.contiguous_sequence, 4);
    assert_eq!(cp.pending_count, 0);
    assert_eq!(cp.pending_bytes, 0);
    (
        vec![a.sequence, b.sequence, c.sequence, d.sequence],
        visible_ids,
    )
}

#[tokio::test]
async fn wal_matches_in_memory_outbox_semantics() {
    let dir = tempdir().unwrap();
    let wal = WalOutbox::open(fast_config(dir.path(), 1 << 20))
        .await
        .unwrap();
    let mem = InMemoryOutbox::new(1 << 20);
    let (wal_seqs, wal_visible) = exercise_outbox_contract(&wal).await;
    let (mem_seqs, mem_visible) = exercise_outbox_contract(&mem).await;
    assert_eq!(wal_seqs, mem_seqs);
    assert_eq!(wal_visible, mem_visible);
}

#[tokio::test]
async fn contiguous_prefix_blocks_retention_until_gap_closes() {
    let dir = tempdir().unwrap();
    let mut config = fast_config(dir.path(), 1 << 20);
    // Маленький сегмент: каждый батч примерно по 500 байт.
    config.max_segment_bytes = 600;
    let wal = WalOutbox::open(config).await.unwrap();

    let a = wal.append(entry(400, 1)).await.unwrap(); // сегмент 1
    let b = wal.append(entry(400, 2)).await.unwrap(); // сегмент 2
    let c = wal.append(entry(400, 3)).await.unwrap(); // сегмент 3

    let seg1 = dir.path().join("wal-00000000000000000001.seg");
    let seg2 = dir.path().join("wal-00000000000000000002.seg");
    let seg3 = dir.path().join("wal-00000000000000000003.seg");
    assert!(seg1.exists() && seg2.exists() && seg3.exists());

    // b и c подтверждены, но сегменты 2 и 3 удерживаются из-за gap a.
    wal.mark_delivered(b.batch_id).await.unwrap();
    wal.mark_delivered(c.batch_id).await.unwrap();
    assert_eq!(wal.checkpoint().await.unwrap().contiguous_sequence, 0);
    assert!(seg1.exists() && seg2.exists() && seg3.exists());

    // После подтверждения a префикс достигает 3: сегменты 1 и 2 удаляются.
    wal.mark_delivered(a.batch_id).await.unwrap();
    assert_eq!(wal.checkpoint().await.unwrap().contiguous_sequence, 3);
    assert!(!seg1.exists(), "сегмент с батчем 1 должен быть удалён");
    assert!(!seg2.exists(), "сегмент с батчем 2 должен быть удалён");
    let remaining: Vec<_> = std::fs::read_dir(dir.path())
        .unwrap()
        .filter_map(Result::ok)
        .filter(|e| e.file_name().to_string_lossy().ends_with(".seg"))
        .collect();
    assert_eq!(
        remaining.len(),
        1,
        "остаётся только активный сегмент с кадрами доставки"
    );
}

#[tokio::test]
async fn recovery_restores_pending_dlq_and_dedup_index() {
    let dir = tempdir().unwrap();
    let (a_id, b_id, c_id) = {
        let wal = WalOutbox::open(fast_config(dir.path(), 1 << 20))
            .await
            .unwrap();
        let a = wal.append(entry(120, 100)).await.unwrap();
        let b = wal.append(entry(130, 200)).await.unwrap();
        let c = wal.append(entry(140, 300)).await.unwrap();
        wal.mark_delivered(a.batch_id).await.unwrap();
        wal.mark_dlq(
            b.batch_id,
            DlqReason::clickhouse_permanent(Some(400), Some(16), "bad type".into()),
        )
        .await
        .unwrap();
        let recovered = wal.recover().await.unwrap();
        assert_eq!(recovered.checkpoint.contiguous_sequence, 2);
        assert_eq!(recovered.replayable_count, 1);
        wal.shutdown().await.unwrap();
        (a.batch_id, b.batch_id, c.batch_id)
    };

    let wal = WalOutbox::open(fast_config(dir.path(), 1 << 20))
        .await
        .unwrap();
    let cp = wal.checkpoint().await.unwrap();
    assert_eq!(cp.last_sequence, 3);
    assert_eq!(cp.contiguous_sequence, 2);
    assert_eq!(cp.pending_count, 1);
    assert_eq!(cp.dlq_count, 1);
    assert_eq!(cp.oldest_unacked_unix_ms, Some(300));

    let visible = wal
        .read(OutboxCursor::default(), ReadLimits::default())
        .await
        .unwrap();
    assert_eq!(visible.len(), 1);
    assert_eq!(visible[0].sequence, 3);
    assert_eq!(visible[0].metadata.batch_id, c_id);
    assert_eq!(visible[0].payload.len(), 140);

    let dlq = wal.dlq_entries().await.unwrap();
    assert_eq!(dlq.len(), 1);
    assert_eq!(dlq[0].entry.metadata.batch_id, b_id);
    assert_eq!(dlq[0].entry.payload.len(), 130);
    assert_eq!(dlq[0].reason.clickhouse_code, Some(16));

    // Переход Dlq -> Delivered запрещён и после рестарта.
    assert!(matches!(
        wal.mark_delivered(b_id).await,
        Err(OutboxError::InvalidTransition { .. })
    ));
    assert!(matches!(
        wal.mark_delivered(BatchId::new()).await,
        Err(OutboxError::UnknownBatch(_))
    ));
    let _ = a_id;

    // Дедупликация переживает рестарт.
    let mut dup = entry(10, 400);
    dup.metadata.batch_id = c_id;
    assert!(matches!(
        wal.append(dup).await,
        Err(OutboxError::DuplicateBatch(id)) if id == c_id
    ));
    let next = wal.append(entry(10, 500)).await.unwrap();
    assert_eq!(next.sequence, 4);
}

#[tokio::test]
async fn append_dlq_is_atomic_and_survives_reopen() {
    let dir = tempdir().unwrap();
    let reason = DlqReason {
        category: "poison_record".to_owned(),
        http_status: None,
        clickhouse_code: None,
        message: "invalid json".to_owned(),
    };
    let (batch_id, sequence) = {
        let wal = WalOutbox::open(fast_config(dir.path(), 1 << 20))
            .await
            .unwrap();
        let ack = wal
            .append_dlq(entry(96, 100), reason.clone())
            .await
            .unwrap();
        assert_eq!(ack.sequence, 1);

        // Запись не должна быть видна читателю ни в один момент как Pending.
        let visible = wal
            .read(OutboxCursor::default(), ReadLimits::default())
            .await
            .unwrap();
        assert!(visible.is_empty());
        let cp = wal.checkpoint().await.unwrap();
        assert_eq!(cp.pending_count, 0);
        assert_eq!(cp.dlq_count, 1);
        assert_eq!(cp.contiguous_sequence, 1);

        // Повторный mark_dlq не перезаписывает исходную причину.
        wal.mark_dlq(
            ack.batch_id,
            DlqReason {
                category: "route".to_owned(),
                http_status: None,
                clickhouse_code: None,
                message: "raced reader".to_owned(),
            },
        )
        .await
        .unwrap();
        let mut dup = entry(96, 100);
        dup.metadata.batch_id = ack.batch_id;
        assert!(matches!(
            wal.append_dlq(dup, reason.clone()).await,
            Err(OutboxError::DuplicateBatch(id)) if id == ack.batch_id
        ));
        wal.shutdown().await.unwrap();
        (ack.batch_id, ack.sequence)
    };

    let wal = WalOutbox::open(fast_config(dir.path(), 1 << 20))
        .await
        .unwrap();
    let recovered = wal.recover().await.unwrap();
    assert_eq!(recovered.replayable_count, 0);
    assert_eq!(recovered.checkpoint.dlq_count, 1);
    assert_eq!(recovered.checkpoint.contiguous_sequence, sequence);
    let dlq = wal.dlq_entries().await.unwrap();
    assert_eq!(dlq.len(), 1);
    assert_eq!(dlq[0].entry.metadata.batch_id, batch_id);
    assert_eq!(dlq[0].reason, reason);
}

#[tokio::test]
async fn torn_tail_frame_is_truncated_and_next_sequence_continues() {
    let dir = tempdir().unwrap();
    let seg1 = dir.path().join("wal-00000000000000000001.seg");
    let valid_len = {
        let wal = WalOutbox::open(fast_config(dir.path(), 1 << 20))
            .await
            .unwrap();
        let first = wal.append(entry(64, 1)).await.unwrap();
        let _second = wal.append(entry(64, 2)).await.unwrap();
        let len = std::fs::metadata(&seg1).unwrap().len();
        // Дописываем неполный кадр (обрыв посередине тела).
        let partial = PreparedFrame::encode(
            FrameKind::Batch,
            3,
            vec![0; 100],
            Bytes::from(vec![b'z'; 200]),
            super::frame::FRAME_VERSION,
        )
        .unwrap();
        let mut file = OpenOptions::new().append(true).open(&seg1).unwrap();
        file.write_all(&partial.header).unwrap();
        file.write_all(&partial.metadata).unwrap();
        file.write_all(&partial.payload[..37]).unwrap();
        file.sync_all().unwrap();
        wal.shutdown().await.unwrap();
        assert_eq!(first.sequence, 1);
        len
    };
    assert!(std::fs::metadata(&seg1).unwrap().len() > valid_len);

    let wal = WalOutbox::open(fast_config(dir.path(), 1 << 20))
        .await
        .unwrap();
    let cp = wal.checkpoint().await.unwrap();
    assert_eq!(
        cp.last_sequence, 2,
        "недописанный третий батч не должен восстановиться"
    );
    assert_eq!(cp.pending_count, 2);
    assert_eq!(std::fs::metadata(&seg1).unwrap().len(), valid_len);
    let third = wal.append(entry(10, 3)).await.unwrap();
    assert_eq!(third.sequence, 3);
}

#[tokio::test]
async fn corrupted_crc_in_last_frame_truncates_only_tail() {
    let dir = tempdir().unwrap();
    let seg1 = dir.path().join("wal-00000000000000000001.seg");
    let valid_len = {
        let wal = WalOutbox::open(fast_config(dir.path(), 1 << 20))
            .await
            .unwrap();
        wal.append(entry(50, 1)).await.unwrap();
        let before_second = std::fs::metadata(&seg1).unwrap().len();
        wal.append(entry(50, 2)).await.unwrap();
        // Портим CRC последнего кадра (инвертируем последний байт, чтобы изменение было гарантированным).
        let mut file = OpenOptions::new()
            .read(true)
            .write(true)
            .open(&seg1)
            .unwrap();
        let len = file.metadata().unwrap().len();
        let mut last_byte = [0u8; 1];
        file.seek(SeekFrom::Start(len - 1)).unwrap();
        file.read_exact(&mut last_byte).unwrap();
        last_byte[0] ^= 0xFF;
        file.seek(SeekFrom::Start(len - 1)).unwrap();
        file.write_all(&last_byte).unwrap();
        file.sync_all().unwrap();
        wal.shutdown().await.unwrap();
        before_second
    };

    let wal = WalOutbox::open(fast_config(dir.path(), 1 << 20))
        .await
        .unwrap();
    assert_eq!(wal.checkpoint().await.unwrap().last_sequence, 1);
    assert_eq!(std::fs::metadata(&seg1).unwrap().len(), valid_len);
}

#[tokio::test]
async fn mid_journal_corruption_quarantines_segment_without_panic() {
    let dir = tempdir().unwrap();
    let seg1 = dir.path().join("wal-00000000000000000001.seg");
    let seg2 = dir.path().join("wal-00000000000000000002.seg");
    {
        let mut config = fast_config(dir.path(), 1 << 20);
        config.max_segment_bytes = 400;
        let wal = WalOutbox::open(config).await.unwrap();
        wal.append(entry(300, 1)).await.unwrap();
        wal.append(entry(300, 2)).await.unwrap();
        assert!(seg2.exists());
        wal.shutdown().await.unwrap();
    }
    // Портим payload первого кадра в первом сегменте (не последнем в журнале).
    let mut file = OpenOptions::new()
        .read(true)
        .write(true)
        .open(&seg1)
        .unwrap();
    file.seek(SeekFrom::Start(FIXED_HEADER_LEN as u64 + 110))
        .unwrap();
    file.write_all(&[0xDE, 0xAD, 0xBE, 0xEF]).unwrap();
    file.sync_all().unwrap();
    drop(file);

    let err = match WalOutbox::open(fast_config(dir.path(), 1 << 20)).await {
        Ok(_) => panic!("ожидалась ошибка повреждения середины журнала"),
        Err(err) => err,
    };
    assert!(matches!(err, OutboxError::CorruptFrame { .. }));
    assert!(!seg1.exists());
    assert!(
        dir.path()
            .join("quarantine/wal-00000000000000000001.seg.corrupt")
            .exists()
    );
}

#[tokio::test]
async fn semaphore_limits_and_watermark_hysteresis() {
    let dir = tempdir().unwrap();
    let mut config = fast_config(dir.path(), 10_000);
    config.high_watermark_pct = 80;
    config.low_watermark_pct = 50;
    config.max_pending_batches = 10;
    let wal = WalOutbox::open(config).await.unwrap();

    let mut batch_ids = Vec::new();
    for i in 0..4u64 {
        batch_ids.push(wal.append(entry(1800, i)).await.unwrap().batch_id);
    }
    // Занято ~4 * 1934 = 7736 (< 8000 high). Пятый кадр превышает high watermark.
    assert!(matches!(
        wal.append(entry(1800, 10)).await,
        Err(OutboxError::StorageFull { .. })
    ));
    // Доставляем один батч: занято ~5800 байт, что ниже high, но выше low (5000).
    // Гистерезис удерживает отказ до опускания ниже low watermark.
    wal.mark_delivered(batch_ids[0]).await.unwrap();
    assert!(matches!(
        wal.append(entry(1800, 11)).await,
        Err(OutboxError::StorageFull { .. })
    ));
    // Доставляем второй батч: занято ~3868 < low watermark — приём возобновляется.
    wal.mark_delivered(batch_ids[1]).await.unwrap();
    let accepted = wal.append(entry(1800, 12)).await.unwrap();
    assert!(accepted.sequence > batch_ids.len() as u64);
    let _ = batch_ids;

    // Лимит по числу батчей.
    let dir2 = tempdir().unwrap();
    let mut cfg2 = fast_config(dir2.path(), 1 << 20);
    cfg2.max_pending_batches = 2;
    cfg2.high_watermark_pct = 100;
    let wal2 = WalOutbox::open(cfg2).await.unwrap();
    wal2.append(entry(10, 1)).await.unwrap();
    wal2.append(entry(10, 2)).await.unwrap();
    assert!(matches!(
        wal2.append(entry(10, 3)).await,
        Err(OutboxError::StorageFull { .. })
    ));
}

#[tokio::test]
async fn large_wal_does_not_overcharge_small_frames() {
    let dir = tempdir().unwrap();
    // 4 GiB превышает u32::MAX: ранее это включало грубый квант 1 MiB на каждый кадр.
    let mut cfg = fast_config(dir.path(), 4 << 30);
    cfg.max_pending_batches = 10_000;
    cfg.high_watermark_pct = 100;
    let wal = WalOutbox::open(cfg).await.unwrap();
    for i in 0..5_000u64 {
        let mut e = entry(1024, i);
        e.durability = Durability::Relaxed;
        wal.append(e).await.unwrap();
    }
    let cp = wal.checkpoint().await.unwrap();
    assert_eq!(cp.pending_count, 5_000);
    assert!(wal.used_bytes() < 6_000_000);
}

#[tokio::test]
async fn graceful_shutdown_drains_in_flight_appends() {
    let dir = tempdir().unwrap();
    let wal = WalOutbox::open(fast_config(dir.path(), 1 << 20))
        .await
        .unwrap();
    let mut tasks = Vec::new();
    for i in 0..32u64 {
        let w = wal.clone();
        tasks.push(tokio::spawn(async move { w.append(entry(128, i)).await }));
    }
    wal.shutdown().await.unwrap();
    let mut acked = 0u64;
    for task in tasks {
        if let Ok(Ok(_)) = task.await {
            acked += 1;
        }
    }
    assert!(wal.append(entry(10, 99)).await.is_err());
    drop(wal);

    let reopened = WalOutbox::open(fast_config(dir.path(), 1 << 20))
        .await
        .unwrap();
    let cp = reopened.checkpoint().await.unwrap();
    assert_eq!(cp.pending_count, acked);
    assert_eq!(cp.last_sequence, acked);
}

#[tokio::test]
async fn concurrent_group_sync_appends_are_all_durable() {
    let dir = tempdir().unwrap();
    let wal = WalOutbox::open(fast_config(dir.path(), 16 << 20))
        .await
        .unwrap();
    let wal = Arc::new(wal);
    let mut tasks = Vec::new();
    for i in 0..64u64 {
        let w = Arc::clone(&wal);
        tasks.push(tokio::spawn(async move {
            let payload = Bytes::from(vec![(i % 251) as u8; 1024]);
            let mut e = entry(1024, i);
            e.payload = payload.clone();
            let ack = w.append(e).await.unwrap();
            (ack.sequence, payload)
        }));
    }
    for task in tasks {
        let (seq, payload) = task.await.unwrap();
        let read = wal
            .read(
                OutboxCursor { from_sequence: seq },
                ReadLimits {
                    max_entries: 1,
                    max_bytes: 1 << 20,
                },
            )
            .await
            .unwrap();
        assert_eq!(read.len(), 1);
        assert_eq!(read[0].payload, payload);
    }
    assert_eq!(wal.checkpoint().await.unwrap().pending_count, 64);
}

#[tokio::test]
async fn recovery_after_rotation_and_retention_accepts_delivered_marker() {
    let dir = tempdir().unwrap();
    let mut cfg = fast_config(dir.path(), 1 << 20);
    cfg.max_segment_bytes = 300;
    cfg.high_watermark_pct = 100;
    let wal = WalOutbox::open(cfg.clone()).await.unwrap();
    let a = wal.append(entry(100, 1)).await.unwrap();
    let b = wal.append(entry(100, 2)).await.unwrap();
    // Ротация на mark_delivered переносит отметки в новый сегмент без кадров Batch,
    // а retention удаляет старый сегмент целиком.
    wal.mark_delivered(a.batch_id).await.unwrap();
    wal.mark_delivered(b.batch_id).await.unwrap();
    assert_eq!(wal.checkpoint().await.unwrap().contiguous_sequence, 2);
    wal.shutdown().await.unwrap();
    drop(wal);

    let reopened = WalOutbox::open(cfg).await.unwrap();
    let cp = reopened.checkpoint().await.unwrap();
    assert_eq!(cp.contiguous_sequence, 2);
    assert_eq!(cp.pending_count, 0);
    assert_eq!(reopened.quarantined_count(), 0);
    assert!(
        reopened
            .read(OutboxCursor::default(), ReadLimits::default())
            .await
            .unwrap()
            .is_empty()
    );
}

#[tokio::test]
async fn recovery_restores_admission_permits_and_blocks_overflow() {
    let dir = tempdir().unwrap();
    let mut cfg = fast_config(dir.path(), 100_000);
    cfg.high_watermark_pct = 100;
    let wal = WalOutbox::open(cfg).await.unwrap();
    let mut ids = Vec::new();
    for i in 0..4u64 {
        let mut e = entry(2000, i);
        e.durability = Durability::Relaxed;
        ids.push(wal.append(e).await.unwrap().batch_id);
    }
    let used_before = wal.used_bytes();
    assert!(used_before > 8000);
    wal.shutdown().await.unwrap();
    drop(wal);

    // Открываем с меньшим лимитом: существующие записи резервируют место до ready.
    let mut smaller = fast_config(dir.path(), 8000);
    smaller.high_watermark_pct = 100;
    let wal = WalOutbox::open(smaller).await.unwrap();
    assert_eq!(wal.used_bytes(), used_before);
    let mut overflow = entry(100, 10);
    overflow.durability = Durability::Relaxed;
    assert!(matches!(
        wal.append(overflow).await,
        Err(OutboxError::StorageFull { .. })
    ));
    // После доставки первого батча место освобождается и приём возобновляется.
    wal.mark_delivered(ids[0]).await.unwrap();
    let mut next = entry(100, 11);
    next.durability = Durability::Relaxed;
    let next_ack = wal.append(next).await.unwrap();
    // Доставка всех recovered-записей сверх лимита полностью освобождает долг.
    for id in &ids[1..] {
        wal.mark_delivered(*id).await.unwrap();
    }
    wal.mark_delivered(next_ack.batch_id).await.unwrap();
    assert_eq!(wal.used_bytes(), 0);
}

#[tokio::test]
async fn recovery_reconciles_dedup_log_with_wal_segments() {
    let dir = tempdir().unwrap();
    let cfg = fast_config(dir.path(), 1 << 20);

    // Сценарий 1: power cut после sync dedup.log, но до sync сегмента (orphan ID).
    let wal = WalOutbox::open(cfg.clone()).await.unwrap();
    let a = wal.append(entry(64, 1)).await.unwrap();
    wal.shutdown().await.unwrap();
    drop(wal);

    let orphan_id = BatchId::new();
    {
        use std::io::Write;
        let mut file = OpenOptions::new()
            .append(true)
            .open(dir.path().join("dedup.log"))
            .unwrap();
        let mut rec = [0u8; 28];
        rec[0..16].copy_from_slice(orphan_id.as_bytes());
        rec[16..24].copy_from_slice(&99u64.to_le_bytes());
        let crc = crc32c::crc32c(&rec[..24]);
        rec[24..28].copy_from_slice(&crc.to_le_bytes());
        file.write_all(&rec).unwrap();
        file.sync_data().unwrap();
    }
    let wal = WalOutbox::open(cfg.clone()).await.unwrap();
    assert!(wal.lookup_batch(orphan_id).await.is_none());
    let mut orphan_entry = entry(64, 2);
    orphan_entry.metadata.batch_id = orphan_id;
    let accepted = wal.append(orphan_entry).await.unwrap();
    wal.shutdown().await.unwrap();
    drop(wal);

    // Orphan-запись вычищена из журнала компактификацией и не воскресает после рестарта.
    let wal = WalOutbox::open(cfg.clone()).await.unwrap();
    assert_eq!(
        wal.lookup_batch(orphan_id).await.unwrap().sequence,
        accepted.sequence
    );
    wal.shutdown().await.unwrap();
    drop(wal);

    // Сценарий 2: power cut между sync сегмента и sync dedup.log (потерян хвост dedup.log).
    let wal2 = WalOutbox::open(cfg.clone()).await.unwrap();
    let b_entry = entry(64, 3);
    let b_id = b_entry.metadata.batch_id;
    let b_ack = wal2.append(b_entry).await.unwrap();
    wal2.shutdown().await.unwrap();
    drop(wal2);
    let dedup_file = OpenOptions::new()
        .write(true)
        .open(dir.path().join("dedup.log"))
        .unwrap();
    let len = dedup_file.metadata().unwrap().len();
    dedup_file.set_len(len - 28).unwrap();
    drop(dedup_file);

    let wal2 = WalOutbox::open(cfg).await.unwrap();
    assert_eq!(
        wal2.lookup_batch(b_id).await.unwrap().sequence,
        b_ack.sequence
    );
    let dup_b = NewOutboxEntry {
        metadata: sample_metadata(b_id, 64, 3),
        payload: Bytes::from(vec![b'x'; 64]),
        durability: Durability::GroupSync,
        #[cfg(feature = "otel")]
        trace_context: None,
    };
    assert!(matches!(
        wal2.append(dup_b).await,
        Err(OutboxError::DuplicateBatch(id)) if id == b_id
    ));
    assert_eq!(wal2.checkpoint().await.unwrap().pending_count, 3);
    let _ = a;
}

#[tokio::test]
async fn recovery_truncates_torn_dedup_tail_before_append_and_retention() {
    let dir = tempdir().unwrap();
    let mut cfg = fast_config(dir.path(), 1 << 20);
    // Небольшой сегмент гарантирует ротацию и удаление старого сегмента retention'ом.
    cfg.max_segment_bytes = 256;
    cfg.dedup_window_entries = 64;

    let wal = WalOutbox::open(cfg.clone()).await.unwrap();
    let a_entry = entry(64, 1);
    let a_id = a_entry.metadata.batch_id;
    let a_ack = wal.append(a_entry).await.unwrap();
    wal.mark_delivered(a_id).await.unwrap();
    wal.shutdown().await.unwrap();
    drop(wal);

    // Power cut оставил в конце dedup.log неполную запись (1–27 байт).
    let dedup_path = dir.path().join("dedup.log");
    let len_before = std::fs::metadata(&dedup_path).unwrap().len();
    {
        let mut file = OpenOptions::new().append(true).open(&dedup_path).unwrap();
        file.write_all(&[0xAB; 13]).unwrap();
        file.sync_data().unwrap();
    }

    // Recovery обязан отсечь мусорный хвост до дозаписи нового батча B.
    let wal = WalOutbox::open(cfg.clone()).await.unwrap();
    let b_entry = entry(64, 2);
    let b_id = b_entry.metadata.batch_id;
    let b_ack = wal.append(b_entry).await.unwrap();
    wal.mark_delivered(b_id).await.unwrap();
    wal.shutdown().await.unwrap();
    drop(wal);

    // Хвост был усечён до записи B: в журнале ровно две 28-байтные записи и заголовок.
    assert_eq!(
        std::fs::metadata(&dedup_path).unwrap().len(),
        len_before + 28,
        "torn tail должен быть отсечён до дозаписи B"
    );
    // Retention удалил сегменты обоих доставленных батчей, остался только активный сегмент.
    let segments: Vec<_> = std::fs::read_dir(dir.path())
        .unwrap()
        .map(|e| e.unwrap().file_name().into_string().unwrap())
        .filter(|name| name.starts_with("wal-") && name.ends_with(".seg"))
        .collect();
    assert_eq!(segments.len(), 1, "старые сегменты должны быть удалены");

    // Повторный рестарт: запись B видна несмотря на бывший мусор перед ней,
    // а дедупликация обоих батчей сохраняется даже после удаления их сегментов.
    let wal = WalOutbox::open(cfg).await.unwrap();
    assert_eq!(
        wal.lookup_batch(a_id).await.unwrap().sequence,
        a_ack.sequence
    );
    assert_eq!(
        wal.lookup_batch(b_id).await.unwrap().sequence,
        b_ack.sequence
    );
    for (id, ts) in [(a_id, 1), (b_id, 2)] {
        let dup = NewOutboxEntry {
            metadata: sample_metadata(id, 64, ts),
            payload: Bytes::from(vec![b'x'; 64]),
            durability: Durability::GroupSync,
            #[cfg(feature = "otel")]
            trace_context: None,
        };
        assert!(matches!(
            wal.append(dup).await,
            Err(OutboxError::DuplicateBatch(dup_id)) if dup_id == id
        ));
    }
    wal.shutdown().await.unwrap();
}

#[tokio::test]
async fn durable_dedup_survives_retention_and_restart() {
    let dir = tempdir().unwrap();
    let mut cfg = fast_config(dir.path(), 1 << 20);
    cfg.dedup_window_entries = 4;
    let wal = WalOutbox::open(cfg.clone()).await.unwrap();
    let a = wal.append(entry(64, 1)).await.unwrap();
    wal.mark_delivered(a.batch_id).await.unwrap();
    // Принудительно удаляем сегмент через ротацию + delivery.
    for i in 2..=4u64 {
        let ack = wal.append(entry(64, i)).await.unwrap();
        wal.mark_delivered(ack.batch_id).await.unwrap();
    }
    wal.shutdown().await.unwrap();
    drop(wal);

    // Даже если сегменты с батчем a удалены, повторный append после рестарта отклоняется.
    let wal = WalOutbox::open(cfg.clone()).await.unwrap();
    let dup_a = NewOutboxEntry {
        metadata: sample_metadata(a.batch_id, 64, 1),
        payload: Bytes::from(vec![b'x'; 64]),
        durability: Durability::GroupSync,
        #[cfg(feature = "otel")]
        trace_context: None,
    };
    assert!(matches!(
        wal.append(dup_a).await,
        Err(OutboxError::DuplicateBatch(id)) if id == a.batch_id
    ));
    // Окно ограничено 4 записями: после записи 5-го батча самый старый ID вытесняется.
    let e = wal.append(entry(64, 5)).await.unwrap();
    wal.mark_delivered(e.batch_id).await.unwrap();
    wal.shutdown().await.unwrap();
    drop(wal);

    let wal = WalOutbox::open(cfg).await.unwrap();
    let dup_a2 = NewOutboxEntry {
        metadata: sample_metadata(a.batch_id, 64, 1),
        payload: Bytes::from(vec![b'x'; 64]),
        durability: Durability::GroupSync,
        #[cfg(feature = "otel")]
        trace_context: None,
    };
    let reaccepted = wal.append(dup_a2).await.unwrap();
    assert!(reaccepted.sequence > e.sequence);
}

#[tokio::test]
async fn wal_directory_lock_prevents_double_open() {
    let dir = tempdir().unwrap();
    let cfg = fast_config(dir.path(), 1 << 20);
    let first = WalOutbox::open(cfg.clone()).await.unwrap();
    assert!(matches!(
        WalOutbox::open(cfg.clone()).await,
        Err(OutboxError::Locked(_))
    ));
    first.shutdown().await.unwrap();
    drop(first);
    let second = WalOutbox::open(cfg).await.unwrap();
    second.shutdown().await.unwrap();
}

#[tokio::test]
async fn write_faults_roll_back_tails_without_corruption() {
    use crate::wal::actor::FaultKind;

    let dir = tempdir().unwrap();
    let cfg = fast_config(dir.path(), 1 << 20);
    let wal = WalOutbox::open(cfg.clone()).await.unwrap();

    // Частичная запись в dedup.log откатывается, следующий append успешен.
    wal.inject_fault(FaultKind::DedupShortWrite).await;
    assert!(wal.append(entry(64, 1)).await.is_err());
    let a = wal.append(entry(64, 2)).await.unwrap();

    // ENOSPC в сегменте откатывает частичный кадр и не создаёт дыру в sequence.
    wal.inject_fault(FaultKind::SegmentEnospc).await;
    assert!(wal.append(entry(64, 3)).await.is_err());
    let b = wal.append(entry(64, 4)).await.unwrap();
    assert_eq!(b.sequence, a.sequence + 1);

    // ENOSPC в DLQ откатывает хвост журнала, повторный mark_dlq успешен.
    wal.inject_fault(FaultKind::DlqEnospc).await;
    assert!(
        wal.mark_dlq(
            a.batch_id,
            DlqReason::clickhouse_permanent(Some(400), Some(16), "bad".into())
        )
        .await
        .is_err()
    );
    wal.mark_dlq(
        a.batch_id,
        DlqReason::clickhouse_permanent(Some(400), Some(16), "bad".into()),
    )
    .await
    .unwrap();
    wal.mark_delivered(b.batch_id).await.unwrap();
    wal.shutdown().await.unwrap();
    drop(wal);

    let reopened = WalOutbox::open(cfg.clone()).await.unwrap();
    assert_eq!(reopened.dlq_entries().await.unwrap().len(), 1);
    let dup_a = NewOutboxEntry {
        metadata: sample_metadata(a.batch_id, 64, 2),
        payload: Bytes::from(vec![b'x'; 64]),
        durability: Durability::GroupSync,
        #[cfg(feature = "otel")]
        trace_context: None,
    };
    assert!(matches!(
        reopened.append(dup_a).await,
        Err(OutboxError::DuplicateBatch(_))
    ));
    let cp = reopened.checkpoint().await.unwrap();
    assert_eq!(cp.last_sequence, 2);
    assert_eq!(cp.contiguous_sequence, 2);
    reopened.shutdown().await.unwrap();
    drop(reopened);

    // ENOSPC при записи кадра Delivered откатывается через общий защищённый путь.
    let wal = WalOutbox::open(cfg.clone()).await.unwrap();
    let c = wal.append(entry(64, 5)).await.unwrap();
    wal.inject_fault(FaultKind::DeliveredEnospc).await;
    assert!(wal.mark_delivered(c.batch_id).await.is_err());
    wal.mark_delivered(c.batch_id).await.unwrap();
    wal.shutdown().await.unwrap();
    drop(wal);

    // Неудача самого отката переводит WAL в fail-stop режим (broken).
    let wal = WalOutbox::open(cfg).await.unwrap();
    wal.set_fail_rollback().await;
    wal.inject_fault(FaultKind::SegmentEnospc).await;
    assert!(wal.append(entry(64, 6)).await.is_err());
    let broken_err = wal.append(entry(64, 7)).await.unwrap_err();
    assert!(broken_err.to_string().contains("fail-stop"));
    assert_eq!(wal.checkpoint().await.unwrap().last_sequence, 3);
}

#[tokio::test]
async fn wal_metrics_track_group_commit_flush_delivery_and_dlq() {
    use rouse_telemetry::MetricsCollector;

    let dir = tempdir().unwrap();
    let metrics = Arc::new(WalMetrics::new());
    let wal = WalOutbox::open_with_metrics(fast_config(dir.path(), 1 << 20), Arc::clone(&metrics))
        .await
        .unwrap();
    assert!(Arc::ptr_eq(&wal.metrics(), &metrics));

    let a = wal.append(entry(128, 10)).await.unwrap();
    assert_eq!(metrics.sync_count(WalSyncFile::Segment), 1);
    assert_eq!(metrics.sync_count(WalSyncFile::Dedup), 1);
    assert_eq!(metrics.sync_count(WalSyncFile::Dlq), 0);

    wal.flush().await.unwrap();
    assert_eq!(metrics.sync_count(WalSyncFile::Segment), 2);
    assert_eq!(metrics.sync_count(WalSyncFile::Dedup), 1);

    let b = wal.append(entry(128, 20)).await.unwrap();
    wal.mark_delivered(a.batch_id).await.unwrap();
    assert_eq!(metrics.sync_count(WalSyncFile::Segment), 4);
    assert_eq!(metrics.sync_count(WalSyncFile::Dedup), 2);

    wal.mark_dlq(
        b.batch_id,
        DlqReason::clickhouse_permanent(Some(404), Some(60), "missing".into()),
    )
    .await
    .unwrap();
    assert_eq!(metrics.sync_count(WalSyncFile::Dlq), 1);
    assert_eq!(wal.checkpoint().await.unwrap().dlq_count, 1);

    let mut out = String::new();
    metrics.collect(&mut out);
    for (file, count) in [("segment", 4), ("dedup", 2), ("dlq", 1)] {
        assert!(
            out.contains(&format!(
                "rouse_wal_fdatasync_duration_seconds_count{{file=\"{file}\"}} {count}\n"
            )),
            "неверный счётчик {file} в:\n{out}"
        );
    }

    wal.shutdown().await.unwrap();
    drop(wal);

    let reopened = WalOutbox::open_with_metrics(fast_config(dir.path(), 1 << 20), metrics)
        .await
        .unwrap();
    assert_eq!(reopened.checkpoint().await.unwrap().dlq_count, 1);
    reopened.shutdown().await.unwrap();
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(128))]

    #[test]
    fn frame_codec_roundtrip_arbitrary_payloads(
        payload in prop::collection::vec(any::<u8>(), 0..8192),
        seq in 1u64..1_000_000,
        shard in prop::option::of(0u32..64),
        zstd_level in prop::option::of(-10i32..22),
        suffix in "[a-z0-9_]{1,24}",
    ) {
        let target = match shard {
            Some(n) => RouteTarget::Shard(n),
            None => RouteTarget::DefaultPool,
        };
        let compression = match zstd_level {
            Some(level) => Compression::Zstd { level },
            None => Compression::None,
        };
        let meta = BatchMetadata {
            stream: format!("db.{suffix}"),
            target,
            compression,
            row_count: payload.len() as u64,
            uncompressed_bytes: payload.len() as u64,
            ..sample_metadata(BatchId::new(), payload.len(), 1_800_000_000_000)
        };
        let mut encoded_meta = Vec::new();
        meta.encode(&mut encoded_meta).unwrap();
        let payload_bytes = Bytes::from(payload.clone());
        let frame = PreparedFrame::encode(FrameKind::Batch, seq, encoded_meta, payload_bytes.clone(), super::frame::FRAME_VERSION).unwrap();
        let mut raw = Vec::new();
        raw.extend_from_slice(&frame.header);
        raw.extend_from_slice(&frame.metadata);
        raw.extend_from_slice(&frame.payload);
        raw.extend_from_slice(&frame.crc);

        let decoded = decode_frame(&raw).unwrap();
        prop_assert_eq!(decoded.header.sequence, seq);
        prop_assert_eq!(decoded.metadata.unwrap(), meta);
        prop_assert_eq!(decoded.payload, payload_bytes);

        // Повреждение любого байта payload или CRC обнаруживается.
        if !raw.is_empty() {
            let last = raw.len() - 1;
            raw[last] ^= 0x01;
            prop_assert!(decode_frame(&raw).is_err());
        }
    }
}
