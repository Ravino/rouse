//! Регрессионные тесты по итогам независимой живой приёмки Этапа 3 (Schema Registry).
//!
//! - SR-LIVE-1: живой `rouse-agent` не может активировать снапшот с Protobuf-шаблоном mapping.
//! - SR-LIVE-2: lookup-ключ compiled decoder cache не совпадает с ключом вставки для Avro/JSON title.

#![forbid(unsafe_code)]
#![cfg(all(feature = "kafka", feature = "clickhouse", feature = "schemas"))]

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use futures_util::future::{BoxFuture, FutureExt};
use rouse_agent::control::{AgentPreparer, RuntimePreparer};
use rouse_agent::kafka::{
    KafkaAssignment, KafkaCommitOffset, KafkaOffset, KafkaPartition, KafkaRecord, KafkaSource,
    KafkaSourceError, KafkaSourceEvent, RebalanceEvent,
};
use rouse_agent::telemetry::{KafkaMetrics, MetricsCollector, Telemetry};
use rouse_agent::{
    IngressConfig, KafkaPullConfig, KafkaPullEngine, KafkaPullStats, KafkaSchemaRegistryConfig,
    KafkaSchemaRegistryRuntime, RegistrySchema, SchemaRegistry, SchemaRegistryError,
};
use rouse_core::{
    BundleHash, ColumnMapping, Compression, Generation, PoolConfig, ReplicaConfig, RouteSnapshot,
    RuntimeSnapshot, SchemaDefinition, SchemaFormat, SchemaId, SchemaSnapshot, ShardPolicy,
    SnapshotStore, StreamRoute,
};
use rouse_store::{Outbox, OutboxCursor, ReadLimits, WalConfig, WalOutbox};
use tokio_util::sync::CancellationToken;

fn snapshot_with_template(
    format: SchemaFormat,
    subject: &str,
    definition: &str,
) -> RuntimeSnapshot {
    let mut pools = BTreeMap::new();
    pools.insert(
        "default".to_owned(),
        PoolConfig {
            replicas: vec![ReplicaConfig {
                endpoint: "http://127.0.0.1:8123".to_owned(),
                weight: 1,
            }],
            compression: Compression::None,
            max_in_flight: 1,
        },
    );
    let mut streams = BTreeMap::new();
    streams.insert(
        "db.events".to_owned(),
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
    let mut schemas = BTreeMap::new();
    schemas.insert(
        SchemaId(9010),
        SchemaDefinition {
            id: SchemaId(9010),
            generation: Generation(1),
            format,
            subject: subject.to_owned(),
            version: 1,
            definition: definition.to_owned(),
            columns: vec![ColumnMapping {
                source_path: "id".to_owned(),
                ch_column: "id".to_owned(),
                ch_type: "UInt64".to_owned(),
                nullable: false,
            }],
        },
    );
    let mut snap = RuntimeSnapshot {
        generation: Generation(1),
        bundle_hash: BundleHash::ZERO,
        routes: RouteSnapshot {
            generation: Generation(1),
            streams,
        },
        schemas: SchemaSnapshot {
            generation: Generation(1),
            schemas,
        },
        transforms: Vec::new(),
        created_at_unix_ms: 1_800_000_000_000,
    };
    snap.bundle_hash = snap.compute_bundle_hash().unwrap();
    snap
}

#[tokio::test]
async fn agent_preparer_accepts_protobuf_mapping_template_for_registry() {
    let snap = snapshot_with_template(
        SchemaFormat::Protobuf,
        "events-srpb.Envelope",
        r#"syntax = "proto3"; package srpb; message Envelope { uint64 id = 1; }"#,
    );
    let prepared = AgentPreparer
        .prepare(&snap)
        .await
        .expect("Protobuf-шаблон mapping обязан приниматься живым агентом");
    assert!(
        prepared
            .snapshot
            .schemas
            .schemas
            .contains_key(&SchemaId(9010))
    );
}

struct CountingRegistry {
    schema: Arc<RegistrySchema>,
    calls: Mutex<usize>,
}

impl SchemaRegistry for CountingRegistry {
    fn schema_by_id(
        &self,
        _id: u32,
    ) -> BoxFuture<'_, Result<Arc<RegistrySchema>, SchemaRegistryError>> {
        *self.calls.lock().unwrap() += 1;
        let schema = Arc::clone(&self.schema);
        async move { Ok(schema) }.boxed()
    }

    fn schema_by_subject_version(
        &self,
        _subject: &str,
        _version: u32,
    ) -> BoxFuture<'_, Result<Arc<RegistrySchema>, SchemaRegistryError>> {
        async move {
            Err(SchemaRegistryError::NotFound {
                kind: rouse_agent::RegistryLookupKind::SubjectVersion,
            })
        }
        .boxed()
    }
}

struct OneShotSource {
    events: tokio::sync::Mutex<tokio::sync::mpsc::UnboundedReceiver<KafkaSourceEvent>>,
}

impl KafkaSource for OneShotSource {
    async fn next_event(&self) -> Result<Option<KafkaSourceEvent>, KafkaSourceError> {
        Ok(self.events.lock().await.recv().await)
    }

    async fn pause(
        &self,
        _: &KafkaAssignment,
        _: &[KafkaPartition],
    ) -> Result<(), KafkaSourceError> {
        Ok(())
    }

    async fn resume(
        &self,
        _: &KafkaAssignment,
        _: &[KafkaPartition],
    ) -> Result<(), KafkaSourceError> {
        Ok(())
    }

    async fn commit_offsets(
        &self,
        _: &KafkaAssignment,
        _: &[KafkaCommitOffset],
    ) -> Result<(), KafkaSourceError> {
        Ok(())
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn avro_remote_decoder_cache_hits_on_repeated_schema_id() {
    let avro_def = r#"{"type":"record","name":"Evt","fields":[{"name":"id","type":"long"}]}"#;
    let snap = snapshot_with_template(
        SchemaFormat::Avro,
        "events-value",
        r#"{"type":"record","name":"Placeholder","fields":[{"name":"id","type":"long"}]}"#,
    );
    let store = SnapshotStore::default();
    store.activate(None, snap).unwrap();

    let registry = Arc::new(CountingRegistry {
        schema: Arc::new(RegistrySchema {
            id: SchemaId(42),
            format: SchemaFormat::Avro,
            definition: avro_def.into(),
            references: Default::default(),
            subject: None,
            version: None,
        }),
        calls: Mutex::new(0),
    });
    let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
    let source = Arc::new(OneShotSource {
        events: tokio::sync::Mutex::new(rx),
    });
    let assignment = KafkaAssignment {
        generation: 1,
        partitions: vec![KafkaPartition {
            topic: "events".to_owned(),
            partition: 0,
        }],
    };
    tx.send(KafkaSourceEvent::Rebalance(RebalanceEvent::Assigned(
        assignment.clone(),
    )))
    .unwrap();
    // Две записи одной порции с одним remote Avro ID.
    let records: Vec<KafkaRecord> = (0..2)
        .map(|offset| KafkaRecord {
            partition: assignment.partitions[0].clone(),
            offset: KafkaOffset(offset),
            key: None,
            payload: Bytes::from(vec![0x00, 0, 0, 0, 42, 0x02]),
            timestamp_ms: None,
            headers: Vec::new(),
        })
        .collect();
    tx.send(KafkaSourceEvent::Records(records)).unwrap();

    let dir = tempfile::tempdir().unwrap();
    let mut wal_cfg = WalConfig::new(dir.path(), 64 << 20);
    wal_cfg.max_frame_bytes = 16 << 20;
    wal_cfg.group_sync_delay = Duration::from_millis(1);
    let wal = WalOutbox::open(wal_cfg).await.unwrap();
    let cancel = CancellationToken::new();
    let kafka_metrics = Arc::new(KafkaMetrics::new(Arc::new(KafkaPullStats::default())));
    let sr_stats = kafka_metrics.enable_schema_registry();
    let collector: Arc<dyn MetricsCollector> = kafka_metrics.clone();
    let telemetry = Telemetry::new();
    telemetry.register_collector(collector);
    let sr_cfg = KafkaSchemaRegistryConfig::default();
    let engine = KafkaPullEngine::from_snapshot_with_registry(
        source,
        wal.clone(),
        Arc::new(store),
        IngressConfig::default(),
        KafkaPullConfig::new("db.events", "cg-reg", SchemaId(1)),
        Some(KafkaSchemaRegistryRuntime {
            registry,
            config: sr_cfg,
            stats: Some(sr_stats),
        }),
        cancel.child_token(),
    )
    .unwrap()
    .with_shared_stats(kafka_metrics.pull_stats());

    let engine_handle = tokio::spawn(async move { engine.run().await });
    if tokio::time::timeout(Duration::from_secs(5), async {
        while kafka_metrics.pull_stats().batches_total() == 0 {
            if engine_handle.is_finished() {
                panic!("engine exited early: {engine_handle:?}");
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .is_err()
    {
        panic!(
            "порция не записана в WAL: dlq={}, finished={}, wal={:?}",
            kafka_metrics.pull_stats().poison_dlq_total(),
            engine_handle.is_finished(),
            wal.read(OutboxCursor::default(), ReadLimits::default())
                .await
                .map(|v| v.len())
        );
    }
    cancel.cancel();
    engine_handle.await.unwrap().unwrap();
    let rendered = telemetry.render_prometheus();
    let hits: u64 = rendered
        .lines()
        .find(|l| l.starts_with("rouse_kafka_schema_registry_cache_hits_total{cache=\"decoder\"}"))
        .and_then(|l| l.split_whitespace().last())
        .and_then(|v| v.parse().ok())
        .unwrap_or(0);
    assert!(
        hits >= 1,
        "повторный Avro schema_id обязан попадать в кэш декодеров: {rendered}"
    );
    let entries = wal
        .read(OutboxCursor::default(), ReadLimits::default())
        .await
        .unwrap();
    assert_eq!(entries.len(), 1);
    wal.shutdown().await.unwrap();
}
