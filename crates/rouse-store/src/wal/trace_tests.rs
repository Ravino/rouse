//! Golden v1, roundtrip/recovery WAL frame v2 и fault-тесты trace-блока.

use std::fs::OpenOptions;
use std::io::Write;
#[cfg(feature = "otel")]
use std::io::{Read, Seek, SeekFrom};
use std::time::Duration;

use bytes::Bytes;
use tempfile::tempdir;

use rouse_core::{
    BatchId, BatchMetadata, BundleHash, Compression, Generation, PayloadFormat, RouteTarget,
    SchemaId,
};
#[cfg(feature = "otel")]
use rouse_core::{TraceContext, trace::MAX_TRACESTATE_BYTES};

#[cfg(feature = "otel")]
use super::frame::{CRC_LEN, FIXED_HEADER_LEN, FRAME_VERSION_TRACE};
use super::frame::{FRAME_VERSION, PreparedFrame};
use super::{Durability, NewOutboxEntry, Outbox, OutboxError, WalConfig, WalOutbox};
#[cfg(feature = "otel")]
use super::{OutboxCursor, ReadLimits};

const SEGMENT_1: &str = "wal-00000000000000000001.seg";

/// Эталонный кадр v1 до появления WAL v2 (162 байта, `BatchMetadata` = 114 байт,
/// payload = `"0123456789abcdef"`, CRC32C = `0x3c2e4d37`).
const GOLDEN_V1_HEX: &str = concat!(
    "52574c31010100007200000001000000000000001000000000000000",
    "5242020102030405060708090a0b0c0d0e0f10",
    "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
    "070000000000000002000000000000000300000000000000",
    "090064622e676f6c64656e",
    "0000000400000000000000100000000000000000505c18a301000000",
    "30313233343536373839616263646566",
    "374d2e3c",
);

fn hex_to_bytes(hex: &str) -> Vec<u8> {
    assert_eq!(hex.len() % 2, 0);
    (0..hex.len())
        .step_by(2)
        .map(|idx| u8::from_str_radix(&hex[idx..idx + 2], 16).unwrap())
        .collect()
}

fn golden_metadata() -> BatchMetadata {
    BatchMetadata {
        batch_id: BatchId::from_bytes([1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16]),
        bundle_hash: BundleHash::from_bytes([0xAA; 32]),
        schema_id: SchemaId(7),
        schema_generation: Generation(2),
        route_generation: Generation(3),
        stream: "db.golden".to_owned(),
        target: RouteTarget::DefaultPool,
        format: PayloadFormat::ArrowIpc,
        compression: Compression::None,
        row_count: 4,
        uncompressed_bytes: 16,
        created_at_unix_ms: 1_800_000_000_000,
        pinned_route: None,
    }
}

fn golden_entry() -> NewOutboxEntry {
    NewOutboxEntry {
        metadata: golden_metadata(),
        payload: Bytes::from_static(b"0123456789abcdef"),
        durability: Durability::GroupSync,
        table_quota: crate::outbox::TableQuota::default(),
        #[cfg(feature = "otel")]
        trace_context: None,
        columns: Vec::new(),
        body_kind: crate::BodyKind::default(),
    }
}

fn test_config(dir: &std::path::Path) -> WalConfig {
    WalConfig {
        dir: dir.to_owned(),
        max_wal_bytes: 1 << 20,
        max_frame_bytes: 64 << 10,
        max_segment_bytes: 1 << 20,
        group_sync_delay: Duration::from_millis(1),
        ..WalConfig::default()
    }
}

#[tokio::test]
async fn golden_v1_frame_bytes_are_unchanged() {
    let dir = tempdir().unwrap();
    let wal = WalOutbox::open(test_config(dir.path())).await.unwrap();
    let ack = wal.append(golden_entry()).await.unwrap();
    let expected = hex_to_bytes(GOLDEN_V1_HEX);
    assert_eq!(ack.sequence, 1);
    assert_eq!(ack.frame_bytes, expected.len() as u64);
    assert_eq!(wal.used_bytes(), expected.len() as u64);
    wal.shutdown().await.unwrap();
    drop(wal);

    let raw = std::fs::read(dir.path().join(SEGMENT_1)).unwrap();
    assert_eq!(
        raw, expected,
        "байты WAL v1 для записи без trace-контекста обязаны остаться неизменными"
    );
}

#[cfg(feature = "otel")]
fn sample_trace_contexts() -> (TraceContext, TraceContext, TraceContext) {
    let sampled_state = TraceContext::from_w3c(
        "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01",
        Some("congo=t61rcWkgMzE"),
    )
    .unwrap();
    let unsampled_no_state = TraceContext::from_w3c(
        "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-00",
        None,
    )
    .unwrap();
    let sampled_no_state = TraceContext::from_w3c(
        "00-11111111111111111111111111111111-2222222222222222-01",
        None,
    )
    .unwrap();
    (sampled_state, unsampled_no_state, sampled_no_state)
}

#[cfg(feature = "otel")]
#[tokio::test]
async fn v2_roundtrip_restart_offsets_and_admission() {
    let dir = tempdir().unwrap();
    let (with_state, unsampled, no_state) = sample_trace_contexts();
    let ts_len = with_state.tracestate().unwrap().len() as u64;

    let e_v1 = golden_entry();
    let mut e_state = golden_entry();
    e_state.metadata.batch_id = BatchId::new();
    e_state.metadata.stream = "db.with_state".to_owned();
    e_state.trace_context = Some(with_state.clone());
    let mut e_unsampled = golden_entry();
    e_unsampled.metadata.batch_id = BatchId::new();
    e_unsampled.metadata.stream = "db.unsampled".to_owned();
    e_unsampled.trace_context = Some(unsampled.clone());
    let mut e_no_state = golden_entry();
    e_no_state.metadata.batch_id = BatchId::new();
    e_no_state.metadata.stream = "db.no_state".to_owned();
    e_no_state.trace_context = Some(no_state.clone());

    {
        let wal = WalOutbox::open(test_config(dir.path())).await.unwrap();
        let a1 = wal.append(e_v1.clone()).await.unwrap();
        let a2 = wal.append(e_state.clone()).await.unwrap();
        let a3 = wal.append(e_unsampled.clone()).await.unwrap();
        let a4 = wal.append(e_no_state.clone()).await.unwrap();

        let m1_len = e_v1.metadata.encoded_len().unwrap() as u64;
        let m2_len = e_state.metadata.encoded_len().unwrap() as u64;
        let m3_len = e_unsampled.metadata.encoded_len().unwrap() as u64;
        let m4_len = e_no_state.metadata.encoded_len().unwrap() as u64;
        assert_eq!(a1.frame_bytes, m1_len + 28 + 16 + 4);
        assert_eq!(a2.frame_bytes, m2_len + 27 + ts_len + 28 + 16 + 4);
        assert_eq!(a3.frame_bytes, m3_len + 27 + 28 + 16 + 4);
        assert_eq!(a4.frame_bytes, m4_len + 27 + 28 + 16 + 4);
        assert_eq!(
            wal.used_bytes(),
            a1.frame_bytes + a2.frame_bytes + a3.frame_bytes + a4.frame_bytes,
            "admission учитывает 27 + tracestate_len байт trace-блока"
        );

        let raw = std::fs::read(dir.path().join(SEGMENT_1)).unwrap();
        assert_eq!(raw[4], FRAME_VERSION);
        let off2 = FIXED_HEADER_LEN + m1_len as usize + 16 + CRC_LEN;
        assert_eq!(raw[off2 + 4], FRAME_VERSION_TRACE);
        let meta2_len = u32::from_le_bytes(raw[off2 + 8..off2 + 12].try_into().unwrap()) as usize;
        assert_eq!(meta2_len, m2_len as usize + 27 + ts_len as usize);

        let read_back = wal
            .read(OutboxCursor::default(), ReadLimits::default())
            .await
            .unwrap();
        assert_eq!(read_back.len(), 4);
        assert_eq!(read_back[0].trace_context, None);
        assert_eq!(read_back[1].trace_context, Some(with_state.clone()));
        assert_eq!(read_back[2].trace_context, Some(unsampled.clone()));
        assert_eq!(read_back[3].trace_context, Some(no_state.clone()));
        for entry in &read_back {
            assert_eq!(entry.payload, Bytes::from_static(b"0123456789abcdef"));
        }

        // Лимит чтения ограничивает суммарный payload, а не служебные trace-байты.
        let limited = wal
            .read(
                OutboxCursor::default(),
                ReadLimits {
                    max_entries: 10,
                    max_bytes: 32,
                },
            )
            .await
            .unwrap();
        assert_eq!(limited.len(), 2);
        assert_eq!(limited[1].trace_context, Some(with_state.clone()));

        wal.shutdown().await.unwrap();
    }

    // Рестарт: recovery восстанавливает TraceContext и точные смещения payload для смеси v1/v2.
    let wal = WalOutbox::open(test_config(dir.path())).await.unwrap();
    let recovered = wal.recover().await.unwrap();
    assert_eq!(recovered.replayable_count, 4);
    assert_eq!(recovered.quarantined_count, 0);
    let after_restart = wal
        .read(OutboxCursor::default(), ReadLimits::default())
        .await
        .unwrap();
    assert_eq!(after_restart.len(), 4);
    assert_eq!(after_restart[0].trace_context, None);
    assert_eq!(after_restart[1].trace_context, Some(with_state));
    assert_eq!(after_restart[2].trace_context, Some(unsampled));
    assert!(
        !after_restart[2]
            .trace_context
            .as_ref()
            .unwrap()
            .is_sampled()
    );
    assert_eq!(after_restart[3].trace_context, Some(no_state));
    for entry in &after_restart {
        assert_eq!(entry.payload, Bytes::from_static(b"0123456789abcdef"));
    }

    // `mark_dlq` читает payload через `read_payload_for_entry` по смещению v2.
    wal.mark_delivered(e_v1.metadata.batch_id).await.unwrap();
    wal.mark_dlq(
        e_state.metadata.batch_id,
        super::DlqReason::clickhouse_permanent(Some(400), Some(16), "bad row".into()),
    )
    .await
    .unwrap();
    let dlq = wal.dlq_entries().await.unwrap();
    assert_eq!(dlq.len(), 1);
    assert_eq!(
        dlq[0].entry.payload,
        Bytes::from_static(b"0123456789abcdef")
    );
    assert_eq!(dlq[0].entry.trace_context, after_restart[1].trace_context);

    // Продолжение нумерации после restart записывает новый v2-кадр следом за v1.
    let mut next = golden_entry();
    next.metadata.batch_id = BatchId::new();
    next.trace_context = after_restart[2].trace_context.clone();
    let ack5 = wal.append(next).await.unwrap();
    assert_eq!(ack5.sequence, 5);
    wal.shutdown().await.unwrap();
}

#[cfg(feature = "otel")]
#[tokio::test]
async fn v2_max_tracestate_boundary_roundtrip() {
    let dir = tempdir().unwrap();
    let tracestate = format!("k={}", "v".repeat(MAX_TRACESTATE_BYTES - 2));
    assert_eq!(tracestate.len(), MAX_TRACESTATE_BYTES);
    let ctx = TraceContext::new([0x42; 16], [0x24; 8], 1, Some(tracestate)).unwrap();
    let mut entry = golden_entry();
    entry.trace_context = Some(ctx.clone());

    let wal = WalOutbox::open(test_config(dir.path())).await.unwrap();
    let ack = wal.append(entry).await.unwrap();
    assert_eq!(
        ack.frame_bytes,
        hex_to_bytes(GOLDEN_V1_HEX).len() as u64 + 27 + MAX_TRACESTATE_BYTES as u64
    );
    wal.shutdown().await.unwrap();
    drop(wal);

    let wal = WalOutbox::open(test_config(dir.path())).await.unwrap();
    let entries = wal
        .read(OutboxCursor::default(), ReadLimits::default())
        .await
        .unwrap();
    assert_eq!(entries[0].trace_context, Some(ctx));
    assert_eq!(entries[0].payload, Bytes::from_static(b"0123456789abcdef"));
    wal.shutdown().await.unwrap();
}

/// Записывает в сегмент кадр с произвольной версией и metadata-блоком (с валидным CRC).
fn append_raw_frame(
    file: &mut std::fs::File,
    version: u8,
    sequence: u64,
    metadata: BatchMetadata,
    extra_meta: &[u8],
    payload: &[u8],
) {
    let mut meta_buf = Vec::new();
    metadata.encode(&mut meta_buf).unwrap();
    meta_buf.extend_from_slice(extra_meta);
    let frame = PreparedFrame::encode(
        super::frame::FrameKind::Batch,
        sequence,
        meta_buf,
        Bytes::copy_from_slice(payload),
        version,
    )
    .unwrap();
    file.write_all(&frame.header).unwrap();
    file.write_all(&frame.metadata).unwrap();
    file.write_all(&frame.payload).unwrap();
    file.write_all(&frame.crc).unwrap();
}

#[cfg(feature = "otel")]
fn trace_block_bytes(ctx: &TraceContext) -> Vec<u8> {
    let mut out = Vec::new();
    out.extend_from_slice(&ctx.trace_id());
    out.extend_from_slice(&ctx.span_id());
    out.push(ctx.trace_flags());
    let state = ctx.tracestate().unwrap_or("");
    out.extend_from_slice(&(state.len() as u16).to_le_bytes());
    out.extend_from_slice(state.as_bytes());
    out
}

#[cfg(feature = "otel")]
#[tokio::test]
async fn v2_truncated_trace_block_with_valid_crc_quarantines_segment() {
    let (valid_ctx, _, _) = sample_trace_contexts();
    let mut mismatch_len = trace_block_bytes(&valid_ctx);
    mismatch_len.truncate(27);
    mismatch_len[25..27].copy_from_slice(&5u16.to_le_bytes());
    let mut zero_id = trace_block_bytes(&valid_ctx);
    zero_id[0..16].fill(0);
    for bad_block in [
        // Меньше 27 байт фиксированного заголовка trace-блока.
        trace_block_bytes(&valid_ctx)[..10].to_vec(),
        // tracestate_len = 5, но байт tracestate нет.
        mismatch_len,
        // Нулевой trace_id отклоняется `TraceContext::new`.
        zero_id,
    ] {
        let dir = tempdir().unwrap();
        let seg_path = dir.path().join(SEGMENT_1);
        {
            let wal = WalOutbox::open(test_config(dir.path())).await.unwrap();
            wal.shutdown().await.unwrap();
            drop(wal);
        }
        let mut file = OpenOptions::new().append(true).open(&seg_path).unwrap();
        append_raw_frame(
            &mut file,
            FRAME_VERSION_TRACE,
            1,
            golden_metadata(),
            &bad_block,
            b"0123456789abcdef",
        );
        let mut second = golden_entry();
        second.metadata.batch_id = BatchId::new();
        append_raw_frame(
            &mut file,
            FRAME_VERSION,
            2,
            second.metadata,
            &[],
            b"0123456789abcdef",
        );
        file.sync_all().unwrap();
        drop(file);

        let err = match WalOutbox::open(test_config(dir.path())).await {
            Ok(_) => panic!("битый trace-блок v2 в середине журнала обязан вернуть CorruptFrame"),
            Err(err) => err,
        };
        assert!(matches!(err, OutboxError::CorruptFrame { .. }), "{err}");
        assert!(
            dir.path()
                .join("quarantine/wal-00000000000000000001.seg.corrupt")
                .exists()
        );
    }
}

#[cfg(feature = "otel")]
#[tokio::test]
async fn v2_bad_crc_in_tracestate_truncates_tail() {
    let dir = tempdir().unwrap();
    let (with_state, _, _) = sample_trace_contexts();
    let seg_path = dir.path().join(SEGMENT_1);
    let first_len = {
        let wal = WalOutbox::open(test_config(dir.path())).await.unwrap();
        wal.append(golden_entry()).await.unwrap();
        let len = std::fs::metadata(&seg_path).unwrap().len();
        let mut second = golden_entry();
        second.metadata.batch_id = BatchId::new();
        second.trace_context = Some(with_state.clone());
        wal.append(second).await.unwrap();
        wal.shutdown().await.unwrap();
        drop(wal);
        len
    };

    let mut file = OpenOptions::new()
        .read(true)
        .write(true)
        .open(&seg_path)
        .unwrap();
    // Последний байт tracestate перед payload последнего кадра.
    file.seek(SeekFrom::End(-(16 + 4 + 1) as i64)).unwrap();
    let mut byte = [0u8; 1];
    file.read_exact(&mut byte).unwrap();
    byte[0] ^= 0xFF;
    file.seek(SeekFrom::End(-(16 + 4 + 1) as i64)).unwrap();
    file.write_all(&byte).unwrap();
    file.sync_all().unwrap();
    drop(file);

    let wal = WalOutbox::open(test_config(dir.path())).await.unwrap();
    let cp = wal.checkpoint().await.unwrap();
    assert_eq!(cp.last_sequence, 1);
    assert_eq!(std::fs::metadata(&seg_path).unwrap().len(), first_len);
    wal.shutdown().await.unwrap();
}

#[cfg(feature = "otel")]
#[tokio::test]
async fn unknown_frame_version_quarantines_segment() {
    let dir = tempdir().unwrap();
    let seg_path = dir.path().join(SEGMENT_1);
    {
        let wal = WalOutbox::open(test_config(dir.path())).await.unwrap();
        wal.shutdown().await.unwrap();
        drop(wal);
    }
    let mut file = OpenOptions::new().append(true).open(&seg_path).unwrap();
    let mut second = golden_entry();
    second.metadata.batch_id = BatchId::new();
    append_raw_frame(&mut file, 3, 1, golden_metadata(), &[], b"0123456789abcdef");
    append_raw_frame(
        &mut file,
        FRAME_VERSION,
        2,
        second.metadata,
        &[],
        b"0123456789abcdef",
    );
    file.sync_all().unwrap();
    drop(file);

    let err = match WalOutbox::open(test_config(dir.path())).await {
        Ok(_) => panic!("неизвестная версия кадра обязана вернуть CorruptFrame"),
        Err(err) => err,
    };
    assert!(matches!(err, OutboxError::CorruptFrame { .. }), "{err}");
    assert!(
        dir.path()
            .join("quarantine/wal-00000000000000000001.seg.corrupt")
            .exists()
    );
}

#[cfg(not(feature = "otel"))]
#[tokio::test]
async fn feature_off_rejects_v2_frame_without_panic() {
    let dir = tempdir().unwrap();
    let seg_path = dir.path().join(SEGMENT_1);
    {
        let wal = WalOutbox::open(test_config(dir.path())).await.unwrap();
        wal.shutdown().await.unwrap();
        drop(wal);
    }
    let mut trace_block = Vec::new();
    trace_block.extend_from_slice(&[0x11; 16]);
    trace_block.extend_from_slice(&[0x22; 8]);
    trace_block.push(1);
    trace_block.extend_from_slice(&0u16.to_le_bytes());

    let mut second = golden_entry();
    second.metadata.batch_id = BatchId::new();
    let mut file = OpenOptions::new().append(true).open(&seg_path).unwrap();
    append_raw_frame(
        &mut file,
        2,
        1,
        golden_metadata(),
        &trace_block,
        b"0123456789abcdef",
    );
    append_raw_frame(
        &mut file,
        FRAME_VERSION,
        2,
        second.metadata,
        &[],
        b"0123456789abcdef",
    );
    file.sync_all().unwrap();
    drop(file);

    let err = match WalOutbox::open(test_config(dir.path())).await {
        Ok(_) => panic!("сборка без otel не принимает WAL v2"),
        Err(err) => err,
    };
    assert!(matches!(err, OutboxError::CorruptFrame { .. }), "{err}");
    assert!(
        dir.path()
            .join("quarantine/wal-00000000000000000001.seg.corrupt")
            .exists()
    );
}
