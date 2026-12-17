//! E2E-проверка SR-LIVE-1: путь живого агента от TOML и `ConfigManager`/`AgentPreparer`
//! до активации бандла, восстановления из `DiskBundleCache` и декодирования Protobuf-записи
//! через `KafkaPullEngine` со Schema Registry.

#![forbid(unsafe_code)]
#![cfg(all(feature = "kafka", feature = "clickhouse", feature = "schemas"))]

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use arrow_array::{Array, UInt64Array};
use bytes::Bytes;
use futures_util::future::{BoxFuture, FutureExt};
use rouse_agent::control::{AgentPreparer, ConfigManager, ConfigManagerOptions, DiskBundleCache};
use rouse_agent::kafka::{
    KafkaAssignment, KafkaCommitOffset, KafkaOffset, KafkaPartition, KafkaRecord, KafkaSource,
    KafkaSourceError, KafkaSourceEvent, RebalanceEvent,
};
use rouse_agent::telemetry::Telemetry;
use rouse_agent::{
    BundleFetcher, ConfigError, ConfigFormat, IngressConfig, KafkaPullConfig, KafkaPullEngine,
    KafkaSchemaRegistryRuntime, LocalConfigSource, RegistryLookupKind, RegistrySchema,
    SchemaRegistry, SchemaRegistryError,
};
use rouse_core::{
    ApplyState, BundleHash, BundleManifest, DesiredManifest, RuntimeSnapshot, SchemaId,
    SnapshotStore,
};
use rouse_store::{Outbox, OutboxCursor, ReadLimits, WalConfig, WalOutbox};
use tokio_util::sync::CancellationToken;

const PROTO_DEFINITION: &str =
    r#"syntax = "proto3"; package srpb; message Envelope { uint64 id = 1; }"#;

fn agent_toml(protobuf_definition: &str) -> String {
    let definition = protobuf_definition.replace('"', "\\\"");
    format!(
        r#"
generation = 1
listen_http = "127.0.0.1:13380"

[routes."db.events"]
default_pool = "default"
policy = {{ type = "explicit" }}

[routes."db.events".pools.default]
compression = {{ None = {{}} }}
max_in_flight = 4

[[routes."db.events".pools.default.replicas]]
endpoint = "http://127.0.0.1:8123"
weight = 1

[schemas.9010]
id = 9010
generation = 1
format = "protobuf"
subject = "events-value"
version = 1
definition = "{definition}"

[[schemas.9010.columns]]
source_path = "id"
ch_column = "id"
ch_type = "UInt64"
nullable = false

[[kafka_pull]]
stream = "db.events"
schema_id = 1
bootstrap_servers = "127.0.0.1:19092"
group_id = "rouse-events-cg"
topics = ["events"]

[kafka_pull.schema_registry]
url = "http://127.0.0.1:8081"
"#
    )
}

fn manifest_of(snapshot: &RuntimeSnapshot) -> BundleManifest {
    BundleManifest {
        generation: snapshot.generation,
        bundle_hash: snapshot.bundle_hash,
        previous_known_good: None,
        target_cohorts: vec!["canary".to_owned()],
        created_at_unix_ms: snapshot.created_at_unix_ms,
    }
}

#[derive(Default)]
struct MemoryBundles {
    bundles: Mutex<HashMap<BundleHash, Bytes>>,
}

impl MemoryBundles {
    fn insert(&self, snap: &RuntimeSnapshot) {
        let bytes = Bytes::from(snap.canonical_bytes().unwrap());
        self.bundles.lock().unwrap().insert(snap.bundle_hash, bytes);
    }
}

impl BundleFetcher for MemoryBundles {
    async fn fetch(&self, expected_hash: BundleHash, max_bytes: u64) -> Result<Bytes, ConfigError> {
        let bytes = self
            .bundles
            .lock()
            .unwrap()
            .get(&expected_hash)
            .cloned()
            .ok_or_else(|| ConfigError::ControlTransport("bundle not found".into()))?;
        if bytes.len() as u64 > max_bytes {
            return Err(ConfigError::BundleTooLarge {
                actual: bytes.len(),
                limit: max_bytes,
            });
        }
        Ok(bytes)
    }
}

struct StaticRegistry {
    schema: Arc<RegistrySchema>,
}

impl SchemaRegistry for StaticRegistry {
    fn schema_by_id(
        &self,
        _id: u32,
    ) -> BoxFuture<'_, Result<Arc<RegistrySchema>, SchemaRegistryError>> {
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
                kind: RegistryLookupKind::SubjectVersion,
            })
        }
        .boxed()
    }
}

struct QueuedSource {
    events: tokio::sync::Mutex<tokio::sync::mpsc::UnboundedReceiver<KafkaSourceEvent>>,
}

impl KafkaSource for QueuedSource {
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
async fn toml_config_and_config_manager_activate_protobuf_and_decode_remote_record() {
    let dir = tempfile::tempdir().unwrap();
    let toml_path = dir.path().join("agent.toml");
    std::fs::write(&toml_path, agent_toml(PROTO_DEFINITION)).unwrap();
    let store = Arc::new(SnapshotStore::default());
    let toml_src = LocalConfigSource::new(&toml_path, Arc::clone(&store));
    let snap = toml_src
        .parse_and_compile(&agent_toml(PROTO_DEFINITION), ConfigFormat::Toml)
        .expect("TOML с Protobuf-шаблоном обязан компилироваться");
    assert_eq!(snap.schemas.schemas.len(), 1);

    let bundles = Arc::new(MemoryBundles::default());
    bundles.insert(&snap);
    let cancel = CancellationToken::new();
    let manager = ConfigManager::new(
        Arc::clone(&store),
        DiskBundleCache::open(dir.path()).unwrap(),
        AgentPreparer,
        Telemetry::new(),
        ConfigManagerOptions::default(),
    )
    .with_fetcher(bundles.clone());
    let (handle, task) = manager.spawn(cancel.child_token());

    let report = handle
        .apply(DesiredManifest {
            manifest: manifest_of(&snap),
            expected_active_hash: BundleHash::ZERO,
        })
        .await
        .unwrap();
    assert_eq!(report.state, ApplyState::Activated);
    assert_eq!(handle.load().bundle_hash, snap.bundle_hash);

    // Повреждённый Protobuf-шаблон отклоняется на prepare и не меняет активный снапшот.
    let bad_toml = agent_toml(r#"syntax = "proto3"; message Broken { missing_type id = 1; }"#);
    let bad_snap = toml_src
        .parse_and_compile(&bad_toml, ConfigFormat::Toml)
        .unwrap();
    bundles.insert(&bad_snap);
    let rejected = handle
        .apply(DesiredManifest {
            manifest: manifest_of(&bad_snap),
            expected_active_hash: snap.bundle_hash,
        })
        .await
        .unwrap();
    assert_eq!(rejected.state, ApplyState::Error);
    assert_eq!(handle.load().bundle_hash, snap.bundle_hash);

    // Перезапуск агента восстанавливает активированный Protobuf-бандл из DiskBundleCache.
    let mut restarted = ConfigManager::new(
        Arc::new(SnapshotStore::default()),
        DiskBundleCache::open(dir.path()).unwrap(),
        AgentPreparer,
        Telemetry::new(),
        ConfigManagerOptions::default(),
    );
    let recovered = restarted
        .recover()
        .await
        .unwrap()
        .expect("active bundle должен восстанавливаться");
    assert_eq!(recovered.bundle_hash, snap.bundle_hash);
    assert!(recovered.schemas.schemas.contains_key(&SchemaId(9010)));

    // Декодируем remote Protobuf-схему (ID 42) по mapping-шаблону 9010 из восстановленного снапшота.
    let remote_schema = Arc::new(RegistrySchema {
        id: SchemaId(42),
        format: rouse_core::SchemaFormat::Protobuf,
        definition: PROTO_DEFINITION.into(),
        references: Default::default(),
        subject: Some("events-value".into()),
        version: Some(1),
    });
    let registry = Arc::new(StaticRegistry {
        schema: remote_schema,
    });
    let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
    let source = Arc::new(QueuedSource {
        events: tokio::sync::Mutex::new(rx),
    });
    let partition = KafkaPartition {
        topic: "events".to_owned(),
        partition: 0,
    };
    tx.send(KafkaSourceEvent::Rebalance(RebalanceEvent::Assigned(
        KafkaAssignment {
            generation: 1,
            partitions: vec![partition.clone()],
        },
    )))
    .unwrap();
    // Confluent framing: magic 0x00, schema_id=42 BE, indexes=[0] (0x00), Protobuf `id = 42`.
    let payload = Bytes::from(vec![0x00, 0, 0, 0, 42, 0x00, 0x08, 0x2a]);
    tx.send(KafkaSourceEvent::Records(vec![KafkaRecord {
        partition,
        offset: KafkaOffset(0),
        key: None,
        payload,
        timestamp_ms: None,
        headers: Vec::new(),
    }]))
    .unwrap();

    let mut wal_cfg = WalConfig::new(dir.path().join("wal"), 64 << 20);
    wal_cfg.group_sync_delay = Duration::from_millis(1);
    let wal = WalOutbox::open(wal_cfg).await.unwrap();
    let sr_dto = toml_src
        .load_agent_config()
        .unwrap()
        .kafka_pull
        .into_iter()
        .next()
        .unwrap()
        .schema_registry
        .unwrap()
        .to_runtime()
        .unwrap();
    let engine = KafkaPullEngine::from_snapshot_with_registry(
        source,
        wal.clone(),
        restarted.snapshot_store(),
        IngressConfig::default(),
        KafkaPullConfig::new("db.events", "rouse-events-cg", SchemaId(1)),
        Some(KafkaSchemaRegistryRuntime {
            registry,
            config: sr_dto,
            stats: None,
        }),
        cancel.child_token(),
    )
    .unwrap();
    let engine_handle = tokio::spawn(async move { engine.run().await });

    tokio::time::timeout(Duration::from_secs(5), async {
        while wal
            .read(OutboxCursor::default(), ReadLimits::default())
            .await
            .unwrap()
            .is_empty()
        {
            assert!(
                !engine_handle.is_finished(),
                "engine завершился до WAL append"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("Protobuf-запись обязана декодироваться и записываться в WAL");

    cancel.cancel();
    drop(handle);
    task.await.unwrap();
    let engine_result = engine_handle.await.unwrap();
    assert!(matches!(
        engine_result,
        Ok(()) | Err(rouse_agent::kafka::KafkaSourceError::Stopped)
    ));

    let entries = wal
        .read(OutboxCursor::default(), ReadLimits::default())
        .await
        .unwrap();
    assert_eq!(entries.len(), 1);
    let batch = rouse_codec::arrow::decode_arrow_ipc(&entries[0].payload).unwrap();
    let ids = batch
        .column(0)
        .as_any()
        .downcast_ref::<UInt64Array>()
        .expect("UInt64 колонка id");
    assert_eq!(ids.len(), 1);
    assert_eq!(ids.value(0), 42);
    wal.shutdown().await.unwrap();
}
