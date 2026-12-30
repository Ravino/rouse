//! Базовые микробенчмарки `rouse-core` (M7): сериализация метаданных батча,
//! детерминированный `BatchId` и атомарное чтение снапшота через `ArcSwap`.

use std::collections::BTreeMap;
use std::hint::black_box;

use criterion::{Criterion, criterion_group, criterion_main};
use rouse_core::{
    BatchId, BatchMetadata, BundleHash, Compression, Generation, PayloadFormat, PoolConfig,
    ReplicaConfig, RouteSnapshot, RouteTarget, RuntimeSnapshot, SchemaSnapshot, ShardPolicy,
    SnapshotStore, StreamRoute,
};

fn sample_metadata() -> BatchMetadata {
    BatchMetadata {
        batch_id: BatchId::new(),
        bundle_hash: BundleHash::compute(b"bench-bundle"),
        schema_id: 7u64.into(),
        schema_generation: Generation(1),
        route_generation: Generation(1),
        stream: "analytics.events".to_owned(),
        target: RouteTarget::Shard(3),
        format: PayloadFormat::ArrowIpc,
        compression: Compression::Zstd { level: 3 },
        row_count: 4096,
        uncompressed_bytes: 262_144,
        created_at_unix_ms: 1_800_000_000_000,
        pinned_route: None,
    }
}

fn sample_snapshot() -> RuntimeSnapshot {
    let mut pools = BTreeMap::new();
    pools.insert(
        "default".to_owned(),
        PoolConfig {
            replicas: vec![ReplicaConfig {
                endpoint: "http://127.0.0.1:8123".to_owned(),
                weight: 100,
            }],
            compression: Compression::Zstd { level: 3 },
            max_in_flight: 16,
        },
    );
    let mut streams = BTreeMap::new();
    streams.insert(
        "analytics.events".to_owned(),
        StreamRoute {
            storage: rouse_core::StorageBackend::Disk,
            push_schema: None,
            default_pool: "default".to_owned(),
            policy: ShardPolicy::Explicit,
            shards: BTreeMap::new(),
            pools,
            max_outbox_bytes: None,
            max_pending_batches: None,
            schema_validation: false,
            batching: None,
            durability: None,
        },
    );
    RuntimeSnapshot {
        generation: Generation::INITIAL,
        bundle_hash: BundleHash::ZERO,
        routes: RouteSnapshot {
            generation: Generation::INITIAL,
            streams,
        },
        schemas: SchemaSnapshot {
            generation: Generation::INITIAL,
            schemas: BTreeMap::new(),
        },
        transforms: Vec::new(),
        created_at_unix_ms: 1_800_000_000_000,
    }
}

fn core_baseline(c: &mut Criterion) {
    let meta = sample_metadata();
    let mut group = c.benchmark_group("batch_metadata");
    group.bench_function("binary_encode", |b| {
        let mut buf = Vec::with_capacity(meta.encoded_len().unwrap());
        b.iter(|| {
            buf.clear();
            black_box(&meta).encode(&mut buf).unwrap();
            black_box(buf.len())
        });
    });
    let mut encoded = Vec::with_capacity(meta.encoded_len().unwrap());
    meta.encode(&mut encoded).unwrap();
    group.bench_function("binary_decode", |b| {
        b.iter(|| {
            let (decoded, read) = BatchMetadata::decode(black_box(&encoded)).unwrap();
            black_box((decoded, read))
        });
    });
    group.bench_function("dedup_batch_id", |b| {
        b.iter(|| BatchId::from_dedup_key(black_box(b"tenant-7:order-123456")));
    });
    group.bench_function("snapshot_arc_swap_load", |b| {
        let store = SnapshotStore::new(sample_snapshot());
        b.iter(|| {
            let snap = store.load();
            black_box(snap.routes.generation)
        });
    });
    group.finish();
}

criterion_group!(benches, core_baseline);
criterion_main!(benches);
