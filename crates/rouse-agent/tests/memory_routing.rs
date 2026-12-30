//! Маршрутизация записи `OutboxRouter` и `IngressCore` между дисковым WAL и `InMemoryOutbox`.

use std::collections::BTreeMap;
use std::sync::Arc;

use bytes::Bytes;
use rouse_agent::IngressConfig;
use rouse_agent::ingress::{IngestError, IngressCore, IngressMetrics, OutboxRouter};
use rouse_core::{
    BatchId, BatchMetadata, BundleHash, Compression, Generation, PayloadFormat, PoolConfig,
    ReplicaConfig, RouteSnapshot, RouteTarget, RuntimeSnapshot, SchemaId, SchemaSnapshot,
    ShardPolicy, SnapshotStore, StorageBackend, StreamRoute,
};
use rouse_store::{
    DlqReason, Durability, InMemoryOutbox, NewOutboxEntry, Outbox, OutboxCursor, ReadLimits,
    TableQuota, WalConfig, WalOutbox,
};

fn route(storage: StorageBackend) -> StreamRoute {
    let mut pools = BTreeMap::new();
    pools.insert(
        "default".to_owned(),
        PoolConfig {
            replicas: vec![ReplicaConfig {
                endpoint: "http://127.0.0.1:8123".to_owned(),
                weight: 10,
            }],
            compression: Compression::None,
            max_in_flight: 4,
        },
    );
    StreamRoute {
        storage,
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
    }
}

fn store_with_routes() -> Arc<SnapshotStore> {
    let mut streams = BTreeMap::new();
    streams.insert("db.mem".to_owned(), route(StorageBackend::Memory));
    streams.insert("db.disk".to_owned(), route(StorageBackend::Disk));
    let store = SnapshotStore::default();
    let mut snap = RuntimeSnapshot {
        generation: Generation(1),
        bundle_hash: BundleHash::ZERO,
        routes: RouteSnapshot {
            generation: Generation(1),
            streams,
        },
        schemas: SchemaSnapshot {
            generation: Generation(1),
            schemas: BTreeMap::new(),
        },
        transforms: Vec::new(),
        created_at_unix_ms: 1_800_000_000_000,
    };
    snap.bundle_hash = snap.compute_bundle_hash().unwrap();
    store.activate(None, snap).unwrap();
    Arc::new(store)
}

fn meta(stream: &str) -> BatchMetadata {
    BatchMetadata {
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
        uncompressed_bytes: 4,
        created_at_unix_ms: 1_800_000_000_000,
        pinned_route: None,
    }
}

#[tokio::test]
async fn router_routes_append_and_dlq_and_lookup_by_stream_storage() {
    let dir = tempfile::tempdir().unwrap();
    let wal = WalOutbox::open(WalConfig::new(dir.path(), 64 << 20))
        .await
        .unwrap();
    let store = store_with_routes();
    let mem = Arc::new(InMemoryOutbox::with_limits(64 << 20, 100, 100));
    let router = OutboxRouter::new(wal.clone(), Some(Arc::clone(&mem)), Arc::clone(&store));

    let mem_entry = NewOutboxEntry {
        metadata: meta("db.mem"),
        payload: Bytes::from_static(b"mem1"),
        durability: Durability::GroupSync,
        table_quota: TableQuota::default(),
        #[cfg(feature = "otel")]
        trace_context: None,
        columns: Vec::new(),
        body_kind: rouse_store::BodyKind::default(),
    };
    let mem_ack = router.append(mem_entry).await.unwrap();
    assert_eq!(mem_ack.durability, Durability::Relaxed);
    assert_eq!(mem.checkpoint().await.unwrap().pending_count, 1);
    assert_eq!(wal.checkpoint().await.unwrap().pending_count, 0);

    let disk_entry = NewOutboxEntry {
        metadata: meta("db.disk"),
        payload: Bytes::from_static(b"disk"),
        durability: Durability::GroupSync,
        table_quota: TableQuota::default(),
        #[cfg(feature = "otel")]
        trace_context: None,
        columns: Vec::new(),
        body_kind: rouse_store::BodyKind::default(),
    };
    let disk_ack = router.append(disk_entry).await.unwrap();
    assert_eq!(wal.checkpoint().await.unwrap().pending_count, 1);
    assert_eq!(mem.checkpoint().await.unwrap().pending_count, 1);

    // lookup_batch и mark_* роутера делегируют в нужный физический стор.
    assert_eq!(
        router
            .lookup_batch(mem_ack.batch_id)
            .await
            .unwrap()
            .sequence,
        mem_ack.sequence
    );
    assert_eq!(
        router
            .lookup_batch(disk_ack.batch_id)
            .await
            .unwrap()
            .sequence,
        disk_ack.sequence
    );
    router.mark_delivered(mem_ack.batch_id).await.unwrap();
    assert_eq!(mem.checkpoint().await.unwrap().pending_count, 0);
    assert_eq!(wal.checkpoint().await.unwrap().pending_count, 1);
    router.mark_delivered(disk_ack.batch_id).await.unwrap();
    assert_eq!(wal.checkpoint().await.unwrap().pending_count, 0);

    // append_dlq маршрутизируется по стору: RAM-DLQ не попадает в дисковый WAL DLQ.
    router
        .append_dlq(
            NewOutboxEntry {
                metadata: meta("db.mem"),
                payload: Bytes::from_static(b"bad"),
                durability: Durability::GroupSync,
                table_quota: TableQuota::default(),
                #[cfg(feature = "otel")]
                trace_context: None,
                columns: Vec::new(),
                body_kind: rouse_store::BodyKind::default(),
            },
            DlqReason::clickhouse_permanent(Some(400), Some(16), "bad".into()),
        )
        .await
        .unwrap();
    assert_eq!(mem.dlq_entries().unwrap().len(), 1);
    assert!(wal.dlq_entries().await.unwrap().is_empty());
    assert!(
        mem.read(OutboxCursor::default(), ReadLimits::default())
            .await
            .unwrap()
            .is_empty()
    );

    // Неизвестный поток пишется в диск по умолчанию (ошибки маршрута решаются вне стора).
    let unknown = router
        .append(NewOutboxEntry {
            metadata: meta("db.unknown_stream"),
            payload: Bytes::from_static(b"u"),
            durability: Durability::GroupSync,
            table_quota: TableQuota::default(),
            #[cfg(feature = "otel")]
            trace_context: None,
            columns: Vec::new(),
            body_kind: rouse_store::BodyKind::default(),
        })
        .await;
    assert!(unknown.is_ok());
    assert_eq!(wal.checkpoint().await.unwrap().pending_count, 1);

    wal.shutdown().await.unwrap();
}

#[tokio::test]
async fn ingress_core_maps_memory_overflow_to_backpressure_and_dedups() {
    let dir = tempfile::tempdir().unwrap();
    let wal = WalOutbox::open(WalConfig::new(dir.path(), 64 << 20))
        .await
        .unwrap();
    let store = store_with_routes();
    // max_bytes = 0 для Pending (или крошечный) — любой кадр вызывает StorageFull -> Backpressure.
    let mem = Arc::new(InMemoryOutbox::with_limits(1, 10, 10));
    let router = OutboxRouter::new(wal.clone(), Some(Arc::clone(&mem)), Arc::clone(&store));
    let core = IngressCore::new(
        router.clone(),
        Arc::clone(&store),
        IngressConfig::default(),
        Arc::new(IngressMetrics::default()),
    );

    let err = core
        .submit(meta("db.mem"), Bytes::from_static(b"payload"))
        .await
        .unwrap_err();
    assert!(
        matches!(err, IngestError::Backpressure { .. }),
        "ожидали Backpressure, получили {err:?}"
    );
    // Дисковый маршрут в то же время принимает запись штатно.
    core.submit(meta("db.disk"), Bytes::from_static(b"payload"))
        .await
        .unwrap();

    // Идемпотентный повтор по batch_id в memory: DuplicateBatch -> lookup_batch -> deduplicated ACK.
    let roomy = Arc::new(InMemoryOutbox::with_limits(1 << 20, 10, 10));
    let router2 = OutboxRouter::new(wal.clone(), Some(Arc::clone(&roomy)), Arc::clone(&store));
    let core2 = IngressCore::new(
        router2,
        Arc::clone(&store),
        IngressConfig::default(),
        Arc::new(IngressMetrics::default()),
    );
    let first = core2
        .submit(meta("db.mem"), Bytes::from_static(b"same"))
        .await
        .unwrap();
    let mut dup_meta = meta("db.mem");
    dup_meta.batch_id = first.batch_id;
    let second = core2
        .submit(dup_meta, Bytes::from_static(b"same"))
        .await
        .unwrap();
    assert!(
        second.deduplicated,
        "повторный submit с тем же batch_id идемпотентен"
    );
    assert_eq!(roomy.checkpoint().await.unwrap().pending_count, 1);

    wal.shutdown().await.unwrap();
}
