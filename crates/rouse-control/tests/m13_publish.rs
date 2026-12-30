//! Интеграционные тесты M13: BundleStore, валидация публикаций и монотонность конкурентных rollout.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use rouse_control::{
    BundleStore, BundleStoreError, ControlError, ManualClock, PublishRollout, RolloutEngine,
    RolloutEngineConfig, RolloutError, RolloutPolicy, SnapshotError,
};
use rouse_core::{
    BundleHash, BundleManifest, Compression, Generation, PoolConfig, ReplicaConfig, RouteSnapshot,
    SchemaSnapshot, ShardPolicy, StreamRoute,
};
#[cfg(feature = "schemas")]
use rouse_core::{ColumnMapping, SchemaDefinition, SchemaFormat, SchemaId};
use tempfile::tempdir;
use tokio_util::sync::CancellationToken;

fn snapshot(generation: u64) -> rouse_core::RuntimeSnapshot {
    let mut pools = BTreeMap::new();
    pools.insert(
        "default".to_owned(),
        PoolConfig {
            replicas: vec![ReplicaConfig {
                endpoint: "http://127.0.0.1:8123".to_owned(),
                weight: 1,
            }],
            compression: Compression::None,
            max_in_flight: 4,
        },
    );
    let mut streams = BTreeMap::new();
    streams.insert(
        "db.t".to_owned(),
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
    let mut snap = rouse_core::RuntimeSnapshot {
        generation: Generation(generation),
        bundle_hash: BundleHash::ZERO,
        routes: RouteSnapshot {
            generation: Generation(generation),
            streams,
        },
        schemas: SchemaSnapshot {
            generation: Generation(generation),
            schemas: BTreeMap::new(),
        },
        transforms: Vec::new(),
        created_at_unix_ms: generation * 1000,
    };
    snap.bundle_hash = snap.compute_bundle_hash().expect("хеш снапшота");
    snap
}

fn manifest(
    snap: &rouse_core::RuntimeSnapshot,
    previous: Option<BundleHash>,
    cohorts: &[&str],
) -> BundleManifest {
    BundleManifest {
        generation: snap.generation,
        bundle_hash: snap.bundle_hash,
        previous_known_good: previous,
        target_cohorts: cohorts.iter().map(|s| (*s).to_owned()).collect(),
        created_at_unix_ms: snap.created_at_unix_ms,
    }
}

fn spawn_engine(store: BundleStore) -> (rouse_control::RolloutHandle, CancellationToken) {
    let cancel = CancellationToken::new();
    let handle = RolloutEngine::spawn(
        RolloutEngineConfig {
            store,
            gate_source: None,
            clock: Arc::new(ManualClock::new(10_000)),
            tick_interval: Duration::ZERO,
        },
        cancel.clone(),
    )
    .expect("запуск RolloutEngine");
    (handle, cancel)
}

#[tokio::test]
async fn orphan_blob_after_crash_is_safe_and_store_reopens() {
    let dir = tempdir().expect("tempdir");
    let v1 = snapshot(1);
    let bytes = v1.canonical_bytes().expect("canonical");

    // Имитируем крах посередине записи: осиротевший временный файл и бесхозный blob.
    {
        let blobs = dir.path().join("blobs");
        std::fs::create_dir_all(&blobs).unwrap();
        std::fs::write(blobs.join(".tmp-crashed-write"), b"partial").unwrap();
        let orphan = b"unreferenced orphan";
        std::fs::write(blobs.join(BundleHash::compute(orphan).to_hex()), orphan).unwrap();
    }

    let store = BundleStore::open(dir.path()).expect("reopen store");
    let (hash, _) = store.put(&bytes).expect("запись валидного бандла");
    assert_eq!(hash, v1.bundle_hash);
    let (handle, cancel) = spawn_engine(store.clone());
    let status = handle
        .publish(PublishRollout {
            manifest: manifest(&v1, None, &["canary"]),
            waves: vec![vec!["canary".to_owned()]],
            policy: RolloutPolicy::default(),
        })
        .await
        .expect("публикация после краха");
    assert_eq!(status.generation, Generation(1));

    // Повторный put с другими байтами под тем же хешем невозможен без коллизии BLAKE3:
    // проверяем защиту от конфликта содержимого через повреждённый файл на диске.
    std::fs::write(
        dir.path().join("blobs").join(hash.to_hex()),
        b"corrupted on disk",
    )
    .unwrap();
    assert!(matches!(
        store.put_with_hash(hash, &bytes),
        Err(BundleStoreError::Conflict(_))
    ));
    cancel.cancel();
    let _ = handle.shutdown().await;
}

#[tokio::test]
async fn publish_requires_existing_target_and_previous_known_good_bundles() {
    let dir = tempdir().expect("tempdir");
    let store = BundleStore::open(dir.path()).expect("store");
    let (handle, cancel) = spawn_engine(store.clone());
    let v1 = snapshot(1);
    let v2 = snapshot(2);
    store.put(&v2.canonical_bytes().unwrap()).unwrap();

    let missing_prev = manifest(&v2, Some(v1.bundle_hash), &["canary"]);
    let err = handle
        .publish(PublishRollout {
            manifest: missing_prev,
            waves: vec![vec!["canary".to_owned()]],
            policy: RolloutPolicy::default(),
        })
        .await
        .expect_err("previous_known_good обязан существовать");
    assert!(matches!(
        err,
        RolloutError::Store(BundleStoreError::NotFound(h)) if h == v1.bundle_hash
    ));

    let missing_target = manifest(&v1, None, &["canary"]);
    let err = handle
        .publish(PublishRollout {
            manifest: missing_target,
            waves: vec![vec!["canary".to_owned()]],
            policy: RolloutPolicy::default(),
        })
        .await
        .expect_err("целевой бандл обязан существовать");
    assert!(matches!(err, RolloutError::BundleNotFound(_)));
    cancel.cancel();
    let _ = handle.shutdown().await;
}

#[cfg(feature = "schemas")]
#[tokio::test]
async fn bundle_validation_rejects_invalid_compiled_schema() {
    let dir = tempdir().expect("tempdir");
    let store = BundleStore::open(dir.path()).expect("store");

    // Синтаксически некорректная JSON Schema не пройдёт компиляцию RegistrySchemaCompiler.
    let mut bad = snapshot(1);
    bad.schemas.schemas.insert(
        SchemaId(1),
        SchemaDefinition {
            id: SchemaId(1),
            generation: Generation(1),
            format: SchemaFormat::JsonSchema,
            subject: "events".to_owned(),
            version: 1,
            definition: r#"{"type": 123}"#.to_owned(),
            columns: vec![ColumnMapping {
                source_path: "id".to_owned(),
                ch_column: "id".to_owned(),
                ch_type: "UInt64".to_owned(),
                nullable: false,
            }],
        },
    );
    bad.bundle_hash = bad.compute_bundle_hash().unwrap();
    let bad_bytes = bad.canonical_bytes().unwrap();
    assert!(matches!(
        store.put(&bad_bytes),
        Err(BundleStoreError::InvalidBundle(_))
    ));
}

#[tokio::test]
async fn bundle_validation_rejects_mismatched_snapshot_generation() {
    let dir = tempdir().expect("tempdir");
    let store = BundleStore::open(dir.path()).expect("store");

    // Поколение внутри canonical bundle обязано совпадать с манифестом.
    let v1 = snapshot(1);
    store.put(&v1.canonical_bytes().unwrap()).unwrap();
    let (handle, cancel) = spawn_engine(store);
    let mut wrong_gen = manifest(&v1, None, &["canary"]);
    wrong_gen.generation = Generation(2);
    let err = handle
        .publish(PublishRollout {
            manifest: wrong_gen,
            waves: vec![vec!["canary".to_owned()]],
            policy: RolloutPolicy::default(),
        })
        .await
        .expect_err("несовпадение поколения");
    assert!(matches!(
        err,
        RolloutError::Store(BundleStoreError::Snapshot(
            SnapshotError::BundleGenerationMismatch { .. }
        ))
    ));
    cancel.cancel();
    let _ = handle.shutdown().await;
}

#[cfg(feature = "vrl")]
#[tokio::test]
async fn bundle_validation_rejects_invalid_vrl_when_feature_enabled() {
    let dir = tempdir().expect("tempdir");
    let store = BundleStore::open(dir.path()).expect("store");
    let mut bad = snapshot(1);
    bad.transforms.push(rouse_core::TransformSpec {
        name: "broken".to_owned(),
        stream: "db.t".to_owned(),
        source: ". = for".to_owned(),
    });
    bad.bundle_hash = bad.compute_bundle_hash().unwrap();
    assert!(matches!(
        store.put(&bad.canonical_bytes().unwrap()),
        Err(BundleStoreError::InvalidBundle(_))
    ));
}

#[tokio::test]
async fn concurrent_publish_is_serialized_and_checks_generation_and_waves() {
    let dir = tempdir().expect("tempdir");
    let store = BundleStore::open(dir.path()).expect("store");
    let v1 = snapshot(1);
    store.put(&v1.canonical_bytes().unwrap()).unwrap();
    let (handle, cancel) = spawn_engine(store);
    let base = manifest(&v1, None, &["canary", "fleet"]);

    // Некорректные волны и политика отклоняются до изменения состояния.
    for waves in [
        vec![vec!["canary".to_owned()]],
        vec![vec!["canary".to_owned()], vec![]],
        vec![
            vec!["canary".to_owned(), "canary".to_owned()],
            vec!["fleet".to_owned()],
        ],
        vec![vec!["canary".to_owned(), "other".to_owned()]],
    ] {
        let err = handle
            .publish(PublishRollout {
                manifest: base.clone(),
                waves,
                policy: RolloutPolicy::default(),
            })
            .await
            .expect_err("некорректные волны");
        assert!(matches!(err, RolloutError::InvalidWaves(_)));
    }
    let err = handle
        .publish(PublishRollout {
            manifest: base.clone(),
            waves: vec![vec!["canary".to_owned(), "fleet".to_owned()]],
            policy: RolloutPolicy {
                ack_quorum_bps: 0,
                ..RolloutPolicy::default()
            },
        })
        .await
        .expect_err("нулевой кворум");
    assert!(matches!(err, RolloutError::InvalidPolicy(_)));

    // Две конкурентные публикации одного поколения: ровно одна успешна.
    let req = PublishRollout {
        manifest: base,
        waves: vec![vec!["canary".to_owned()], vec!["fleet".to_owned()]],
        policy: RolloutPolicy::default(),
    };
    let h1 = handle.clone();
    let h2 = handle.clone();
    let (r1, r2) = tokio::join!(h1.publish(req.clone()), h2.publish(req));
    let succeeded = r1.is_ok() as u8 + r2.is_ok() as u8;
    assert_eq!(succeeded, 1, "конкурентный publish обязан сериализоваться");
    let loser_err = if r1.is_err() {
        r1.unwrap_err()
    } else {
        r2.unwrap_err()
    };
    assert!(matches!(
        loser_err,
        RolloutError::Manifest(ControlError::NonMonotonicGeneration { .. })
    ));

    cancel.cancel();
    let _ = handle.shutdown().await;
}
