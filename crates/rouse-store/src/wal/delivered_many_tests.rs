//! Тесты пакетного `mark_delivered_many` и хранения `columns`/`body_kind` в дисковом WAL.

use std::fs::OpenOptions;
use std::io::Write;

use bytes::Bytes;
use tempfile::tempdir;

use rouse_core::{
    BatchId, BatchMetadata, BundleHash, Compression, Generation, PayloadFormat, RouteTarget,
    SchemaId,
};

use super::actor::FaultKind;
use super::frame::{FIXED_HEADER_LEN, FrameKind, PreparedFrame, decode_frame};
use super::metrics::WalSyncFile;
use super::*;
use crate::outbox::BodyKind;

fn metadata(batch_id: BatchId, size: usize, ts: u64) -> BatchMetadata {
    BatchMetadata {
        batch_id,
        bundle_hash: BundleHash::compute(b"dm-test-bundle"),
        schema_id: SchemaId(1),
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
    new_wal_entry(
        id,
        metadata(id, size, ts),
        Bytes::from(vec![b'x'; size]),
        Durability::GroupSync,
    )
}

fn values_entry(size: usize, ts: u64, columns: &[&str]) -> NewOutboxEntry {
    let mut e = entry(size, ts);
    e.metadata.format = PayloadFormat::RawBytes;
    e.columns = columns.iter().map(|s| (*s).to_owned()).collect();
    e.body_kind = BodyKind::ValuesTuples;
    e
}

fn config(dir: &std::path::Path) -> WalConfig {
    WalConfig {
        dir: dir.to_owned(),
        max_wal_bytes: 64 << 20,
        max_frame_bytes: 4 << 20,
        max_segment_bytes: 64 << 20,
        ..WalConfig::default()
    }
}

const READ_ALL: ReadLimits = ReadLimits {
    max_entries: 100_000,
    max_bytes: u64::MAX,
};

async fn read_ids(wal: &WalOutbox) -> Vec<(u64, BatchId)> {
    let mut entries = wal.read(OutboxCursor::default(), READ_ALL).await.unwrap();
    entries.sort_by_key(|e| e.sequence);
    entries
        .into_iter()
        .map(|e| (e.sequence, e.metadata.batch_id))
        .collect()
}

#[tokio::test]
async fn delivered_many_uses_single_segment_fsync_and_advances_checkpoint() {
    let dir = tempdir().unwrap();
    let wal = WalOutbox::open(config(dir.path())).await.unwrap();
    let mut ids = Vec::new();
    for i in 0..1000u64 {
        let ack = wal.append(entry(32, i + 1)).await.unwrap();
        ids.push(ack.batch_id);
    }
    let metrics = wal.metrics();
    let before_syncs = metrics.sync_count(WalSyncFile::Segment);
    let mut call: Vec<BatchId> = ids.iter().rev().copied().collect();
    call.extend_from_slice(&ids[..50]);
    call.push(BatchId::new());
    wal.mark_delivered_many(&call).await.unwrap();
    let after_syncs = metrics.sync_count(WalSyncFile::Segment);
    assert_eq!(
        after_syncs - before_syncs,
        1,
        "вся группа из 1000 id фиксируется одним кадром и одним fdatasync сегмента"
    );
    let cp = wal.checkpoint().await.unwrap();
    assert_eq!(
        cp.contiguous_sequence, 1000,
        "опубликованный чекпоинт виден сразу после Ok"
    );
    assert_eq!(cp.pending_count, 0);
    assert_eq!(cp.pending_bytes, 0);
    assert!(read_ids(&wal).await.is_empty());

    // Повторный вызов идемпотентен: 0 новых кадров и 0 fsync.
    wal.mark_delivered_many(&call).await.unwrap();
    assert_eq!(
        metrics.sync_count(WalSyncFile::Segment),
        after_syncs,
        "повторный mark_delivered_many не пишет кадров"
    );
    wal.mark_delivered_many(&[]).await.unwrap();
    assert_eq!(metrics.sync_count(WalSyncFile::Segment), after_syncs);
    wal.shutdown().await.unwrap();
}

#[tokio::test]
async fn delivered_many_out_of_order_respects_gap_and_survives_reopen() {
    let dir = tempdir().unwrap();
    let mut ids = Vec::new();
    {
        let wal = WalOutbox::open(config(dir.path())).await.unwrap();
        for i in 0..10u64 {
            let ack = wal.append(entry(32, i + 1)).await.unwrap();
            ids.push(ack.batch_id);
        }
        // Доставляем {2,3,5,9} не по порядку и с дублями — gap на 1 остаётся.
        wal.mark_delivered_many(&[ids[4], ids[1], ids[8], ids[2], ids[4]])
            .await
            .unwrap();
        let cp = wal.checkpoint().await.unwrap();
        assert_eq!(cp.contiguous_sequence, 0);
        let visible: Vec<u64> = read_ids(&wal).await.into_iter().map(|(s, _)| s).collect();
        assert_eq!(visible, vec![1, 4, 6, 7, 8, 10]);

        // Подтверждаем 1 через одиночный путь — CP прыгает до 3 (4 ещё Pending).
        wal.mark_delivered(ids[0]).await.unwrap();
        assert_eq!(wal.checkpoint().await.unwrap().contiguous_sequence, 3);
        wal.shutdown().await.unwrap();
    }

    let wal = WalOutbox::open(config(dir.path())).await.unwrap();
    assert_eq!(wal.quarantined_count(), 0);
    let recovered = wal.recover().await.unwrap();
    assert_eq!(recovered.checkpoint.contiguous_sequence, 3);
    let visible: Vec<u64> = read_ids(&wal).await.into_iter().map(|(s, _)| s).collect();
    assert_eq!(
        visible,
        vec![4, 6, 7, 8, 10],
        "после рестарта DeliveredMany не перечитываются уже доставленные 2,3,5,9"
    );
    wal.shutdown().await.unwrap();
}

#[tokio::test]
async fn delivered_many_dlq_conflict_rejects_atomically_without_fsync() {
    let dir = tempdir().unwrap();
    let wal = WalOutbox::open(config(dir.path())).await.unwrap();
    let a = wal.append(entry(40, 1)).await.unwrap();
    let b = wal.append(entry(40, 2)).await.unwrap();
    let c = wal.append(entry(40, 3)).await.unwrap();
    let _d = wal.append(entry(40, 4)).await.unwrap();
    wal.mark_dlq(
        b.batch_id,
        DlqReason::clickhouse_permanent(Some(400), Some(62), "bad syntax".into()),
    )
    .await
    .unwrap();
    let metrics = wal.metrics();
    let before_syncs = metrics.sync_count(WalSyncFile::Segment);

    let err = wal
        .mark_delivered_many(&[a.batch_id, b.batch_id, c.batch_id])
        .await
        .unwrap_err();
    assert!(matches!(err, OutboxError::InvalidTransition { .. }));
    assert_eq!(
        metrics.sync_count(WalSyncFile::Segment),
        before_syncs,
        "отклонённая пачка не пишет ни одного кадра на диск"
    );
    let visible: Vec<u64> = read_ids(&wal).await.into_iter().map(|(s, _)| s).collect();
    assert_eq!(
        visible,
        vec![1, 3, 4],
        "id1 и id3 не были отмечены Delivered"
    );
    assert_eq!(wal.checkpoint().await.unwrap().contiguous_sequence, 0);

    // Отсутствующий id из дедуп-окна пропускается без ошибки.
    wal.mark_delivered_many(&[a.batch_id, BatchId::new()])
        .await
        .unwrap();
    let visible: Vec<u64> = read_ids(&wal).await.into_iter().map(|(s, _)| s).collect();
    assert_eq!(visible, vec![3, 4]);
    wal.shutdown().await.unwrap();
}

#[tokio::test]
async fn delivered_many_write_and_sync_faults_preserve_memory_and_recover() {
    let dir = tempdir().unwrap();
    let ids: Vec<BatchId>;
    {
        let wal = WalOutbox::open(config(dir.path())).await.unwrap();
        let mut v = Vec::new();
        for i in 0..8u64 {
            let ack = wal.append(entry(64, i + 1)).await.unwrap();
            v.push(ack.batch_id);
        }
        ids = v;
        let target: Vec<BatchId> = ids[2..7].to_vec();
        let metrics = wal.metrics();
        let before_syncs = metrics.sync_count(WalSyncFile::Segment);

        // 1) Сбой записи (ENOSPC с откатом хвоста) -> ни один seq чанка не применён в памяти.
        wal.inject_fault(FaultKind::SegmentEnospc).await;
        assert!(wal.mark_delivered_many(&target).await.is_err());
        let visible: Vec<u64> = read_ids(&wal).await.into_iter().map(|(s, _)| s).collect();
        assert_eq!(visible, (1..=8).collect::<Vec<u64>>());
        assert_eq!(wal.checkpoint().await.unwrap().contiguous_sequence, 0);

        // 2) Сбой fdatasync ПОСЛЕ записи кадра -> память и CP не мутируют, retry пишет перекрывающийся кадр.
        wal.inject_fault(FaultKind::SegmentSyncFail).await;
        let err = wal.mark_delivered_many(&target).await.unwrap_err();
        assert!(matches!(err, OutboxError::Io(_)));
        let visible: Vec<u64> = read_ids(&wal).await.into_iter().map(|(s, _)| s).collect();
        assert_eq!(
            visible,
            (1..=8).collect::<Vec<u64>>(),
            "после ошибки fdatasync ни один seq не отмечен в памяти"
        );
        assert_eq!(wal.checkpoint().await.unwrap().contiguous_sequence, 0);

        // Retry того же набора -> Ok (на диске остаются 2 перекрывающихся DeliveredMany кадра).
        let sync_before_retry = metrics.sync_count(WalSyncFile::Segment);
        assert!(sync_before_retry >= before_syncs);
        wal.mark_delivered_many(&target).await.unwrap();
        assert_eq!(
            metrics.sync_count(WalSyncFile::Segment),
            sync_before_retry + 1,
            "retry синхронизирует один новый кадр"
        );
        let visible: Vec<u64> = read_ids(&wal).await.into_iter().map(|(s, _)| s).collect();
        assert_eq!(visible, vec![1, 2, 8]);
        assert_eq!(
            wal.checkpoint().await.unwrap().contiguous_sequence,
            0,
            "seq 1 и 2 не подтверждены — чекпоинт не перепрыгивает gap"
        );
        wal.shutdown().await.unwrap();
    }

    // Реоткрытие применяет перекрывающиеся DeliveredMany идемпотентно, без карантина.
    let wal = WalOutbox::open(config(dir.path())).await.unwrap();
    assert_eq!(wal.quarantined_count(), 0);
    assert_eq!(wal.checkpoint().await.unwrap().contiguous_sequence, 0);
    let visible: Vec<u64> = read_ids(&wal).await.into_iter().map(|(s, _)| s).collect();
    assert_eq!(visible, vec![1, 2, 8]);
    // Закрываем gap seq 1,2 — чекпоинт доезжает до 7 (8 ещё Pending из первой половины? нет, 8 не в target).
    wal.mark_delivered_many(&[ids[0], ids[1]]).await.unwrap();
    assert_eq!(wal.checkpoint().await.unwrap().contiguous_sequence, 7);
    wal.shutdown().await.unwrap();
}

/// Дописывает произвольные байты в конец сегмента 1 (после остановки и закрытия WAL).
fn append_raw_bytes(dir: &std::path::Path, bytes: &[u8]) -> u64 {
    let seg = dir.join("wal-00000000000000000001.seg");
    let mut file = OpenOptions::new().append(true).open(&seg).unwrap();
    let offset = file.metadata().unwrap().len();
    file.write_all(bytes).unwrap();
    file.sync_all().unwrap();
    offset
}

fn delivered_many_raw(seqs: &[u64]) -> Vec<u8> {
    let max_seq = *seqs.last().unwrap();
    let mut payload = Vec::new();
    payload.extend_from_slice(&(seqs.len() as u32).to_le_bytes());
    for s in seqs {
        payload.extend_from_slice(&s.to_le_bytes());
    }
    let frame = PreparedFrame::encode(
        FrameKind::DeliveredMany,
        max_seq,
        Vec::new(),
        Bytes::from(payload),
        super::frame::FRAME_VERSION,
    )
    .unwrap();
    let mut raw = Vec::new();
    raw.extend_from_slice(&frame.header);
    raw.extend_from_slice(&frame.metadata);
    raw.extend_from_slice(&frame.payload);
    raw.extend_from_slice(&frame.crc);
    raw
}

#[tokio::test]
async fn delivered_many_torn_tail_truncates_whole_frame_without_quarantine() {
    for mode in ["half_bytes", "bad_crc", "non_canonical_order"] {
        let dir = tempdir().unwrap();
        let valid_len = {
            let wal = WalOutbox::open(config(dir.path())).await.unwrap();
            for i in 0..6u64 {
                wal.append(entry(50, i + 1)).await.unwrap();
            }
            let all = wal.read(OutboxCursor::default(), READ_ALL).await.unwrap();
            let ids: Vec<BatchId> = all.into_iter().map(|e| e.metadata.batch_id).collect();
            // Целый DeliveredMany для seq 1..=3 уже записан в сегмент и синхронизирован.
            wal.mark_delivered_many(&ids[..3]).await.unwrap();
            wal.shutdown().await.unwrap();
            let seg = dir.path().join("wal-00000000000000000001.seg");
            std::fs::metadata(seg).unwrap().len()
        };

        let full = delivered_many_raw(&[4, 5, 6]);
        match mode {
            "half_bytes" => {
                append_raw_bytes(dir.path(), &full[..full.len() / 2]);
            }
            "bad_crc" => {
                let mut broken = full.clone();
                let last = broken.len() - 1;
                broken[last] ^= 0x5A;
                // Дописываем полный по длине кадр с битым CRC — и проверяем поведение хвоста.
                append_raw_bytes(dir.path(), &broken);
            }
            "non_canonical_order" => {
                // Валидный CRC, но последовательность seq не по возрастанию и последний != header.sequence.
                let mut payload = Vec::new();
                payload.extend_from_slice(&2u32.to_le_bytes());
                payload.extend_from_slice(&5u64.to_le_bytes());
                payload.extend_from_slice(&4u64.to_le_bytes());
                let frame = PreparedFrame::encode(
                    FrameKind::DeliveredMany,
                    5,
                    Vec::new(),
                    Bytes::from(payload),
                    super::frame::FRAME_VERSION,
                )
                .unwrap();
                let mut raw = Vec::new();
                raw.extend_from_slice(&frame.header);
                raw.extend_from_slice(&frame.payload);
                raw.extend_from_slice(&frame.crc);
                append_raw_bytes(dir.path(), &raw);
            }
            _ => unreachable!(),
        }

        let wal = WalOutbox::open(config(dir.path())).await.unwrap();
        assert_eq!(
            wal.quarantined_count(),
            0,
            "{mode}: оборванный DeliveredMany обязан усечься как torn tail без карантина"
        );
        let cp = wal.checkpoint().await.unwrap();
        assert_eq!(
            cp.contiguous_sequence, 3,
            "{mode}: целый DeliveredMany применён"
        );
        let visible: Vec<u64> = read_ids(&wal).await.into_iter().map(|(s, _)| s).collect();
        assert_eq!(
            visible,
            vec![4, 5, 6],
            "{mode}: ни один seq из оборванного кадра не подтверждён"
        );
        assert_eq!(
            std::fs::metadata(dir.path().join("wal-00000000000000000001.seg"))
                .unwrap()
                .len(),
            valid_len,
            "{mode}: файл физически усечён до границы последнего валидного кадра"
        );
        // Продолжение append после усечения корректно и не пересекается с хвостом.
        let ack = wal.append(entry(50, 100)).await.unwrap();
        assert_eq!(ack.sequence, 7);
        wal.shutdown().await.unwrap();
    }
}

#[tokio::test]
async fn columns_and_body_kind_roundtrip_wal_and_dlq_across_reopen_and_frame_versions() {
    let dir = tempdir().unwrap();
    let acks;
    {
        let wal = WalOutbox::open(config(dir.path())).await.unwrap();
        let a = wal
            .append(values_entry(64, 1, &["id", "txt"]))
            .await
            .unwrap();
        let mut std_cols = entry(32, 2);
        std_cols.metadata.format = PayloadFormat::RowBinary;
        std_cols.columns = vec!["a".to_owned(), "b".to_owned()];
        let b = wal.append(std_cols).await.unwrap();
        let c = wal.append(entry(32, 3)).await.unwrap(); // дефолт: v1 кадр
        acks = vec![a, b, c];

        let read = wal.read(OutboxCursor::default(), READ_ALL).await.unwrap();
        assert_eq!(read.len(), 3);
        assert_eq!(read[0].columns, vec!["id", "txt"]);
        assert_eq!(read[0].body_kind, BodyKind::ValuesTuples);
        assert_eq!(read[0].payload, Bytes::from(vec![b'x'; 64]));
        assert_eq!(read[1].columns, vec!["a", "b"]);
        assert_eq!(read[1].body_kind, BodyKind::Standard);
        assert!(read[2].columns.is_empty());
        assert_eq!(read[2].body_kind, BodyKind::Standard);

        // Проверяем версии кадров прямо в файле сегмента: v3, v3, v1.
        wal.flush().await.unwrap();
        let seg_path = dir.path().join("wal-00000000000000000001.seg");
        let bytes = std::fs::read(&seg_path).unwrap();
        let mut off = 0usize;
        let mut versions = Vec::new();
        while off < bytes.len() {
            assert_eq!(bytes[off..off + 4], *b"RWL1");
            versions.push(bytes[off + 4]);
            let meta_len =
                u32::from_le_bytes(bytes[off + 8..off + 12].try_into().unwrap()) as usize;
            let payload_len =
                u64::from_le_bytes(bytes[off + 20..off + 28].try_into().unwrap()) as usize;
            off += FIXED_HEADER_LEN + meta_len + payload_len + 4;
        }
        assert_eq!(
            versions,
            vec![3, 3, 1],
            "v3 только для непустого расширения; дефолт пишется v1"
        );

        // DLQ путь для v3 записи использует read_payload_for_entry с meta_len расширенного кадра.
        wal.mark_dlq(
            acks[1].batch_id,
            DlqReason::clickhouse_permanent(Some(400), Some(60), "unknown column".into()),
        )
        .await
        .unwrap();
        let dlq = wal.dlq_entries().await.unwrap();
        assert_eq!(dlq.len(), 1);
        assert_eq!(dlq[0].entry.columns, vec!["a", "b"]);
        assert_eq!(dlq[0].entry.body_kind, BodyKind::Standard);
        assert_eq!(dlq[0].entry.payload, Bytes::from(vec![b'x'; 32]));
        wal.shutdown().await.unwrap();
    }

    let wal = WalOutbox::open(config(dir.path())).await.unwrap();
    assert_eq!(wal.quarantined_count(), 0);
    let read = wal.read(OutboxCursor::default(), READ_ALL).await.unwrap();
    assert_eq!(read.len(), 2);
    assert_eq!(read[0].metadata.batch_id, acks[0].batch_id);
    assert_eq!(read[0].columns, vec!["id", "txt"]);
    assert_eq!(read[0].body_kind, BodyKind::ValuesTuples);
    assert_eq!(read[0].payload, Bytes::from(vec![b'x'; 64]));
    assert_eq!(read[1].metadata.batch_id, acks[2].batch_id);
    assert!(read[1].columns.is_empty());
    assert_eq!(read[1].body_kind, BodyKind::Standard);

    // DLQ пережил рестарт вместе с columns/body_kind.
    let dlq = wal.dlq_entries().await.unwrap();
    assert_eq!(dlq.len(), 1);
    assert_eq!(dlq[0].entry.columns, vec!["a", "b"]);

    // Новая запись с ValuesTuples продолжает нумерацию и читается без смещения.
    let d = wal.append(values_entry(48, 4, &["k"])).await.unwrap();
    assert_eq!(d.sequence, 4);
    let read = wal.read(OutboxCursor::default(), READ_ALL).await.unwrap();
    assert_eq!(read.len(), 3);
    assert_eq!(read[2].columns, vec!["k"]);
    assert_eq!(read[2].payload, Bytes::from(vec![b'x'; 48]));

    // Чистые старые записи v1 и новые кадры смешаны — decode_frame подтверждает заголовок v3.
    wal.shutdown().await.unwrap();
}

#[tokio::test]
async fn v3_frame_decode_and_unknown_version_rejected() {
    let meta = metadata(BatchId::new(), 10, 1);
    let cols = vec!["c1".to_owned(), "c2".to_owned()];
    let (buf, version) =
        super::frame::encode_metadata_block(&meta, BodyKind::ValuesTuples, &cols, None).unwrap();
    assert_eq!(version, 3);
    let frame = PreparedFrame::encode(
        FrameKind::Batch,
        1,
        buf,
        Bytes::from_static(b"abc"),
        version,
    )
    .unwrap();
    let mut raw = Vec::new();
    raw.extend_from_slice(&frame.header);
    raw.extend_from_slice(&frame.metadata);
    raw.extend_from_slice(&frame.payload);
    raw.extend_from_slice(&frame.crc);
    let decoded = decode_frame(&raw).unwrap();
    assert_eq!(decoded.columns, cols);
    assert_eq!(decoded.body_kind, BodyKind::ValuesTuples);

    let mut bad_ver = raw.clone();
    bad_ver[4] = 9;
    assert!(
        super::frame::parse_header((&bad_ver[..FIXED_HEADER_LEN]).try_into().unwrap()).is_err()
    );
}
