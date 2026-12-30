//! Микробенчмарк M8: дисковый `WalOutbox` (group sync / relaxed) против динамического `Vec<u8>`.
//!
//! Запуск: `cargo bench -p rouse-store --bench wal_append -- --warm-up-time 0.2 --measurement-time 1`

use std::hint::black_box;

use bytes::Bytes;
use criterion::{Criterion, criterion_group, criterion_main};
use rouse_core::{
    BatchId, BatchMetadata, BundleHash, Compression, Generation, PayloadFormat, RouteTarget,
    SchemaId,
};
use rouse_store::{Durability, NewOutboxEntry, Outbox, WalConfig, WalOutbox};
use tempfile::tempdir;
use tokio::runtime::Runtime;

const PAYLOAD: &[u8] = &[0x5A; 4096];

fn sample_entry(seq: u64, durability: Durability) -> NewOutboxEntry {
    let id = BatchId::new();
    NewOutboxEntry {
        metadata: BatchMetadata {
            batch_id: id,
            bundle_hash: BundleHash::ZERO,
            schema_id: SchemaId(1),
            schema_generation: Generation::INITIAL,
            route_generation: Generation::INITIAL,
            stream: "db.bench".to_owned(),
            target: RouteTarget::DefaultPool,
            format: PayloadFormat::ArrowIpc,
            compression: Compression::None,
            row_count: 16,
            uncompressed_bytes: PAYLOAD.len() as u64,
            created_at_unix_ms: 1_800_000_000_000 + seq,
            pinned_route: None,
        },
        payload: Bytes::from_static(PAYLOAD),
        durability,
        table_quota: rouse_store::TableQuota::default(),
        columns: Vec::new(),
        body_kind: rouse_store::BodyKind::default(),
        #[cfg(feature = "otel")]
        trace_context: None,
    }
}

fn wal_append(c: &mut Criterion) {
    let rt = Runtime::new().expect("tokio runtime");
    let dir = tempdir().expect("tempdir");
    let config = WalConfig {
        dir: dir.path().to_owned(),
        // Запас на длинные прогоны Criterion без mark_delivered (tmpfs обычно <= 16 GiB).
        max_wal_bytes: 4 << 30,
        max_pending_batches: 1_000_000,
        group_sync_delay: std::time::Duration::from_micros(200),
        ..WalConfig::default()
    };
    let wal = rt.block_on(WalOutbox::open(config)).expect("open wal");

    let mut group = c.benchmark_group("wal_append_4k");
    group.bench_function("dynamic_vec_append", |b| {
        let mut vec_buf: Vec<u8> = Vec::with_capacity(1 << 20);
        b.iter(|| {
            let entry = sample_entry(0, Durability::Relaxed);
            let mut meta = Vec::with_capacity(128);
            entry.metadata.encode(&mut meta).unwrap();
            vec_buf.extend_from_slice(&(meta.len() as u32).to_le_bytes());
            vec_buf.extend_from_slice(&meta);
            vec_buf.extend_from_slice(&entry.payload);
            black_box(vec_buf.len())
        });
    });
    group.bench_function("wal_frame_serialize_only", |b| {
        b.iter(|| {
            let entry = sample_entry(0, Durability::Relaxed);
            let mut meta = Vec::with_capacity(128);
            entry.metadata.encode(&mut meta).unwrap();
            let crc = crc32c::crc32c(&entry.payload);
            black_box((meta, crc))
        });
    });
    group.bench_function("wal_relaxed", |b| {
        b.iter(|| {
            let ack = rt
                .block_on(wal.append(sample_entry(0, Durability::Relaxed)))
                .unwrap();
            black_box(ack.sequence)
        });
    });
    group.bench_function("wal_group_sync", |b| {
        b.iter(|| {
            let ack = rt
                .block_on(wal.append(sample_entry(0, Durability::GroupSync)))
                .unwrap();
            black_box(ack.sequence)
        });
    });
    group.finish();

    rt.block_on(wal.shutdown()).unwrap();
}

criterion_group!(benches, wal_append);
criterion_main!(benches);
