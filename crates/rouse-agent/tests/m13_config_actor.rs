//! Интеграционные тесты актора `ConfigManager`: fencing, идемпотентность, невидимость prepare,
//! сериализация concurrent-команд, rollback новым поколением и отказ при выключенных фичах.

use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use rouse_agent::BundleFetcher;
use rouse_agent::ConfigError;
use rouse_agent::control::{
    AgentPreparer, ConfigManager, ConfigManagerHandle, ConfigManagerOptions, ControlReporter,
    DiskBundleCache, RuntimePreparer,
};
use rouse_agent::telemetry::Telemetry;
use rouse_core::{
    ApplyState, BundleHash, BundleManifest, Compression, DesiredManifest, Generation, PoolConfig,
    ReplicaConfig, RouteSnapshot, RuntimeSnapshot, SchemaDefinition, SchemaFormat, SchemaId,
    SchemaSnapshot, ShardPolicy, SnapshotStore, StreamRoute, TransformSpec,
};
use tokio_util::sync::CancellationToken;

fn snapshot(generation: u64) -> RuntimeSnapshot {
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
    let mut snap = RuntimeSnapshot {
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
    snap.bundle_hash = snap.compute_bundle_hash().unwrap();
    snap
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
    gate: Mutex<Option<Arc<tokio::sync::Semaphore>>>,
}

impl MemoryBundles {
    fn insert(&self, snap: &RuntimeSnapshot) {
        let bytes = Bytes::from(snap.canonical_bytes().unwrap());
        self.bundles.lock().unwrap().insert(snap.bundle_hash, bytes);
    }

    async fn wait_if_gated(&self) {
        let gate = self.gate.lock().unwrap().clone();
        if let Some(sem) = gate {
            let permit = sem.acquire().await.unwrap();
            permit.forget();
        }
    }
}

impl BundleFetcher for MemoryBundles {
    async fn fetch(&self, expected_hash: BundleHash, max_bytes: u64) -> Result<Bytes, ConfigError> {
        self.wait_if_gated().await;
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

#[derive(Default)]
struct RecordingReporter {
    reports: Mutex<Vec<rouse_core::ApplyReport>>,
}

impl ControlReporter for RecordingReporter {
    async fn report(&self, report: rouse_core::ApplyReport) -> Result<(), ConfigError> {
        self.reports.lock().unwrap().push(report);
        Ok(())
    }
}

struct PausingPreparer {
    entered: tokio::sync::Notify,
    release: tokio::sync::Semaphore,
}

impl RuntimePreparer for PausingPreparer {
    type Prepared = <AgentPreparer as RuntimePreparer>::Prepared;

    async fn prepare(&self, next: &RuntimeSnapshot) -> Result<Self::Prepared, ConfigError> {
        self.entered.notify_one();
        let permit = self.release.acquire().await.unwrap();
        permit.forget();
        AgentPreparer.prepare(next).await
    }
}

async fn setup_with_preparer<P: RuntimePreparer + 'static>(
    store: Arc<SnapshotStore>,
    dir: &std::path::Path,
    bundles: Arc<MemoryBundles>,
    reporter: Arc<RecordingReporter>,
    preparer: P,
    telemetry: Telemetry,
) -> (ConfigManagerHandle, tokio::task::JoinHandle<()>)
where
    P::Prepared: Sync,
{
    let cache = DiskBundleCache::open(dir).unwrap();
    let manager = ConfigManager::new(
        store,
        cache,
        preparer,
        telemetry,
        ConfigManagerOptions::default(),
    )
    .with_fetcher(bundles)
    .with_reporter(reporter);
    manager.spawn(CancellationToken::new())
}

async fn activate_initial(handle: &ConfigManagerHandle, snap: &RuntimeSnapshot) {
    let report = handle
        .apply(DesiredManifest {
            manifest: manifest_of(snap),
            expected_active_hash: BundleHash::ZERO,
        })
        .await
        .unwrap();
    assert_eq!(report.state, ApplyState::Activated);
}

#[tokio::test]
async fn prepare_is_invisible_until_single_cas_and_emits_ordered_reports() {
    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(SnapshotStore::default());
    let v1 = snapshot(1);
    let v2 = snapshot(2);
    let bundles = Arc::new(MemoryBundles::default());
    bundles.insert(&v1);
    bundles.insert(&v2);
    let reporter = Arc::new(RecordingReporter::default());
    let telemetry = Telemetry::new();

    let (handle, _task) = setup_with_preparer(
        Arc::clone(&store),
        dir.path(),
        Arc::clone(&bundles),
        Arc::clone(&reporter),
        AgentPreparer,
        telemetry.clone(),
    )
    .await;

    activate_initial(&handle, &v1).await;
    let v1_arc = handle.load();
    let v1_hash = v1_arc.bundle_hash;

    // Блокируем скачивание v2: до завершения prepare и CAS читатели видят прежний Arc v1.
    let gate = Arc::new(tokio::sync::Semaphore::new(0));
    *bundles.gate.lock().unwrap() = Some(Arc::clone(&gate));
    let applying = {
        let handle = handle.clone();
        let v2 = v2.clone();
        tokio::spawn(async move {
            handle
                .apply(DesiredManifest {
                    manifest: manifest_of(&v2),
                    expected_active_hash: v1_hash,
                })
                .await
        })
    };
    tokio::time::sleep(Duration::from_millis(30)).await;
    assert!(Arc::ptr_eq(&handle.load(), &v1_arc));
    assert_eq!(telemetry.config_active_generation(), 1);
    gate.add_permits(1);

    let second = applying.await.unwrap().unwrap();
    assert_eq!(second.state, ApplyState::Activated);
    assert_eq!(second.active_generation, Generation(2));
    assert_eq!(handle.load().bundle_hash, v2.bundle_hash);
    assert_eq!(telemetry.config_active_generation(), 2);

    // Отчёты отправляет фоновый воркер с джиттером `Activated` (0..=500 мс) и coalescing:
    // если поколение 2 активировалось до отправки его промежуточных отчётов, они схлопываются
    // в финальный `Activated`. Гарантируется порядок: `Activated(1)` предшествует `Activated(2)`,
    // а промежуточные отчёты поколения идут перед его `Activated`.
    let reports = tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            let reports = reporter.reports.lock().unwrap().clone();
            let activated: Vec<_> = reports
                .iter()
                .filter(|r| r.state == ApplyState::Activated)
                .collect();
            if activated.len() == 2 {
                break reports;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("оба поколения должны получить финальный Activated ACK");
    let activated: Vec<_> = reports
        .iter()
        .filter(|r| r.state == ApplyState::Activated)
        .collect();
    assert_eq!(activated[0].generation, Generation(1));
    assert_eq!(activated[1].generation, Generation(2));
    for generation in [Generation(1), Generation(2)] {
        let act_idx = reports
            .iter()
            .position(|r| r.state == ApplyState::Activated && r.generation == generation)
            .unwrap();
        for (idx, item) in reports.iter().enumerate() {
            if item.generation == generation && item.state != ApplyState::Activated {
                assert!(
                    idx < act_idx,
                    "промежуточный отчёт {item:?} после Activated"
                );
            }
        }
    }
    let state = DiskBundleCache::open(dir.path())
        .unwrap()
        .load_state()
        .unwrap();
    assert_eq!(state.active.unwrap().bundle_hash, v2.bundle_hash);
    assert_eq!(
        state.previous_known_good.unwrap().bundle_hash,
        v1.bundle_hash
    );
    assert!(state.prepared.is_none());
}

#[tokio::test]
async fn stale_and_wrong_expected_hash_leave_memory_and_disk_untouched() {
    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(SnapshotStore::default());
    let v1 = snapshot(1);
    let v2 = snapshot(2);
    let v3 = snapshot(3);
    let bundles = Arc::new(MemoryBundles::default());
    bundles.insert(&v1);
    bundles.insert(&v2);
    let reporter = Arc::new(RecordingReporter::default());
    let telemetry = Telemetry::new();
    let (handle, _task) = setup_with_preparer(
        Arc::clone(&store),
        dir.path(),
        bundles,
        reporter,
        AgentPreparer,
        telemetry.clone(),
    )
    .await;

    activate_initial(&handle, &v1).await;
    assert_eq!(
        handle
            .apply(DesiredManifest {
                manifest: manifest_of(&v2),
                expected_active_hash: v1.bundle_hash,
            })
            .await
            .unwrap()
            .state,
        ApplyState::Activated
    );
    let state_path = dir.path().join("state.json");
    let before = std::fs::read(&state_path).unwrap();

    // Попытка отката через старое поколение 1 при активном поколении 2.
    let stale = handle
        .apply(DesiredManifest {
            manifest: manifest_of(&v1),
            expected_active_hash: v2.bundle_hash,
        })
        .await
        .unwrap();
    assert_eq!(stale.state, ApplyState::Error);

    // Поколение 3 с чужим expected_active_hash.
    let mismatch = handle
        .apply(DesiredManifest {
            manifest: manifest_of(&v3),
            expected_active_hash: BundleHash::compute(b"forged"),
        })
        .await
        .unwrap();
    assert_eq!(mismatch.state, ApplyState::Error);
    assert_eq!(mismatch.active_hash, v2.bundle_hash);
    assert_eq!(std::fs::read(&state_path).unwrap(), before);
    assert!(
        !dir.path()
            .join("blobs")
            .join(v3.bundle_hash.to_hex())
            .exists()
    );
    assert_eq!(telemetry.config_activation_errors(), 2);
}

#[tokio::test]
async fn updated_expected_hash_on_active_bundle_is_idempotent_activated() {
    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(SnapshotStore::default());
    let v2 = snapshot(2);
    let bundles = Arc::new(MemoryBundles::default());
    bundles.insert(&v2);
    let reporter = Arc::new(RecordingReporter::default());
    let telemetry = Telemetry::new();
    let (handle, _task) = setup_with_preparer(
        Arc::clone(&store),
        dir.path(),
        bundles,
        Arc::clone(&reporter),
        AgentPreparer,
        telemetry.clone(),
    )
    .await;

    activate_initial(&handle, &v2).await;
    // Ждём доставки начального Activated фоновым ReportQueue-воркером (в M14 у него
    // есть initial full-jitter), иначе clear() не гарантирует пустую очередь.
    tokio::time::timeout(Duration::from_secs(2), async {
        while reporter.reports.lock().unwrap().is_empty() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    reporter.reports.lock().unwrap().clear();

    // Control узнал активный hash и обновил персональный expected_active_hash при том же gen/hash.
    let updated = DesiredManifest {
        manifest: manifest_of(&v2),
        expected_active_hash: v2.bundle_hash,
    };
    let report = handle.apply(updated).await.unwrap();
    assert_eq!(report.state, ApplyState::Activated);
    assert_eq!(report.generation, Generation(2));
    assert_eq!(report.active_hash, v2.bundle_hash);
    assert_eq!(telemetry.config_activation_errors(), 0);
    // Повторный apply не проходит prepare/CAS заново: фоновый ACK worker шлёт только финальный `Activated`.
    tokio::time::timeout(Duration::from_secs(1), async {
        loop {
            if !reporter.reports.lock().unwrap().is_empty() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(
        reporter
            .reports
            .lock()
            .unwrap()
            .iter()
            .map(|r| r.state)
            .collect::<Vec<_>>(),
        vec![ApplyState::Activated]
    );
}

#[tokio::test]
async fn duplicate_active_command_is_idempotent_and_concurrent_calls_serialize() {
    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(SnapshotStore::default());
    let v1 = snapshot(1);
    let v2 = snapshot(2);
    let v3 = snapshot(3);
    let bundles = Arc::new(MemoryBundles::default());
    for snap in [&v1, &v2, &v3] {
        bundles.insert(snap);
    }
    let (handle, _task) = setup_with_preparer(
        store,
        dir.path(),
        bundles,
        Arc::new(RecordingReporter::default()),
        AgentPreparer,
        Telemetry::new(),
    )
    .await;

    let cmd2 = DesiredManifest {
        manifest: manifest_of(&v2),
        expected_active_hash: BundleHash::ZERO,
    };
    assert_eq!(
        handle.apply(cmd2.clone()).await.unwrap().state,
        ApplyState::Activated
    );
    // Повтор той же команды (Control не получил первый ACK) возвращает повторный Activated ACK.
    let duplicate = handle.apply(cmd2).await.unwrap();
    assert_eq!(duplicate.state, ApplyState::Activated);
    assert_eq!(duplicate.generation, Generation(2));

    // Одновременные вызовы v3 идут через один mpsc-канал: один активирует, остальные идемпотентны.
    let cmd3 = DesiredManifest {
        manifest: manifest_of(&v3),
        expected_active_hash: v2.bundle_hash,
    };
    let results = futures_util::future::join_all((0..4).map(|_| {
        let handle = handle.clone();
        let cmd = cmd3.clone();
        async move { handle.apply(cmd).await.unwrap() }
    }))
    .await;
    assert!(results.iter().all(|r| r.state == ApplyState::Activated));
    assert_eq!(handle.load().generation, Generation(3));
    let _ = v1;
}

#[tokio::test]
async fn rollback_rebases_to_new_generation_and_keeps_pinned_snapshot() {
    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(SnapshotStore::default());
    let v1 = snapshot(1);
    let v2 = snapshot(2);
    let bundles = Arc::new(MemoryBundles::default());
    bundles.insert(&v1);
    bundles.insert(&v2);
    let (handle, _task) = setup_with_preparer(
        Arc::clone(&store),
        dir.path(),
        bundles,
        Arc::new(RecordingReporter::default()),
        AgentPreparer,
        Telemetry::new(),
    )
    .await;

    activate_initial(&handle, &v1).await;
    let active_v1 = handle.load();
    handle
        .apply(DesiredManifest {
            manifest: manifest_of(&v2),
            expected_active_hash: active_v1.bundle_hash,
        })
        .await
        .unwrap();

    let report = handle.rollback(&v1).await.unwrap();
    assert_eq!(report.state, ApplyState::Activated);
    assert_eq!(report.generation, Generation(3));
    let active_v3 = handle.load();
    assert_ne!(active_v3.bundle_hash, v1.bundle_hash);
    assert_ne!(active_v3.bundle_hash, v2.bundle_hash);
    // WAL-записи с pinned_route от v1 по-прежнему находят исходный снапшот.
    let pinned = store
        .load_pinned(Generation(1), v1.bundle_hash)
        .expect("v1 удерживается в истории");
    assert_eq!(pinned.bundle_hash, v1.bundle_hash);
}

#[tokio::test]
async fn bad_vrl_and_protobuf_without_descriptors_are_nacked() {
    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(SnapshotStore::default());
    let v1 = snapshot(1);
    let mut bad_vrl = snapshot(2);
    bad_vrl.transforms.push(TransformSpec {
        name: "broken".into(),
        stream: "db.events".into(),
        source: ". = getenv(\"HOME\")".into(),
    });
    bad_vrl.bundle_hash = bad_vrl.compute_bundle_hash().unwrap();

    let mut pb = snapshot(3);
    pb.schemas.schemas.insert(
        SchemaId(9),
        SchemaDefinition {
            id: SchemaId(9),
            generation: Generation(3),
            format: SchemaFormat::Protobuf,
            subject: "events.Event".into(),
            version: 1,
            definition: "not-a-descriptor-set".into(),
            columns: vec![rouse_core::ColumnMapping {
                source_path: "id".into(),
                ch_column: "id".into(),
                ch_type: "UInt64".into(),
                nullable: false,
            }],
        },
    );
    pb.bundle_hash = pb.compute_bundle_hash().unwrap();

    let bundles = Arc::new(MemoryBundles::default());
    bundles.insert(&v1);
    bundles.insert(&bad_vrl);
    bundles.insert(&pb);
    let telemetry = Telemetry::new();
    let (handle, _task) = setup_with_preparer(
        Arc::clone(&store),
        dir.path(),
        bundles,
        Arc::new(RecordingReporter::default()),
        AgentPreparer,
        telemetry.clone(),
    )
    .await;
    activate_initial(&handle, &v1).await;

    let vrl_report = handle
        .apply(DesiredManifest {
            manifest: manifest_of(&bad_vrl),
            expected_active_hash: v1.bundle_hash,
        })
        .await
        .unwrap();
    assert_eq!(vrl_report.state, ApplyState::Error);

    let pb_report = handle
        .apply(DesiredManifest {
            manifest: manifest_of(&pb),
            expected_active_hash: v1.bundle_hash,
        })
        .await
        .unwrap();
    assert_eq!(pb_report.state, ApplyState::Error);
    assert_eq!(handle.load().generation, Generation(1));
    assert!(telemetry.config_activation_errors() >= 1);
}

#[cfg(not(feature = "vrl"))]
#[tokio::test]
async fn valid_vrl_bundle_is_nacked_when_vrl_feature_disabled() {
    let dir = tempfile::tempdir().unwrap();
    let v1 = snapshot(1);
    let mut v2 = snapshot(2);
    v2.transforms.push(TransformSpec {
        name: "ok_vrl".into(),
        stream: "db.events".into(),
        source: ".processed = true".into(),
    });
    v2.bundle_hash = v2.compute_bundle_hash().unwrap();
    let bundles = Arc::new(MemoryBundles::default());
    bundles.insert(&v1);
    bundles.insert(&v2);
    let (handle, _task) = setup_with_preparer(
        Arc::new(SnapshotStore::default()),
        dir.path(),
        bundles,
        Arc::new(RecordingReporter::default()),
        AgentPreparer,
        Telemetry::new(),
    )
    .await;
    activate_initial(&handle, &v1).await;
    let report = handle
        .apply(DesiredManifest {
            manifest: manifest_of(&v2),
            expected_active_hash: v1.bundle_hash,
        })
        .await
        .unwrap();
    assert_eq!(report.state, ApplyState::Error);
}

#[tokio::test]
async fn pausing_preparer_keeps_old_snapshot_visible_during_compilation() {
    let dir = tempfile::tempdir().unwrap();
    let v1 = snapshot(1);
    let v2 = snapshot(2);
    let cache = DiskBundleCache::open(dir.path()).unwrap();
    cache
        .put(v1.bundle_hash, &v1.canonical_bytes().unwrap())
        .unwrap();
    let store = Arc::new(SnapshotStore::new(v1.clone()));
    let bundles = Arc::new(MemoryBundles::default());
    bundles.insert(&v2);
    let preparer = PausingPreparer {
        entered: tokio::sync::Notify::new(),
        release: tokio::sync::Semaphore::new(0),
    };
    let (handle, _task) = setup_with_preparer(
        store,
        dir.path(),
        bundles,
        Arc::new(RecordingReporter::default()),
        preparer,
        Telemetry::new(),
    )
    .await;

    let old = handle.load();
    let pending = {
        let handle = handle.clone();
        let expected = old.bundle_hash;
        tokio::spawn(async move {
            handle
                .apply(DesiredManifest {
                    manifest: manifest_of(&v2),
                    expected_active_hash: expected,
                })
                .await
        })
    };
    tokio::time::sleep(Duration::from_millis(40)).await;
    assert!(Arc::ptr_eq(&handle.load(), &old));
    pending.abort();
}

#[cfg(not(feature = "control-http"))]
#[test]
fn control_section_without_control_http_feature_is_startup_error() {
    let dir = tempfile::tempdir().unwrap();
    let config_path = dir.path().join("agent.toml");
    std::fs::write(
        &config_path,
        format!(
            r#"
generation = 1
outbox_dir = "{}"

[control]
url = "http://127.0.0.1:13382"
agent_id = "agent-1"
cohort = "canary"

[routes."db.events"]
default_pool = "default"
policy = {{ type = "explicit" }}

[routes."db.events".pools.default]
compression = "None"
max_in_flight = 1

[[routes."db.events".pools.default.replicas]]
endpoint = "http://127.0.0.1:8123"
weight = 1
"#,
            dir.path().join("wal").display()
        ),
    )
    .unwrap();
    let output = std::process::Command::new(env!("CARGO_BIN_EXE_rouse-agent"))
        .arg("--config")
        .arg(&config_path)
        .arg("--lint")
        .output()
        .expect("запуск rouse-agent --lint");
    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("control-http"),
        "неожиданный stderr: {stderr}"
    );
}

#[cfg(all(feature = "control-http", not(feature = "control-nats")))]
#[test]
fn nats_control_url_without_control_nats_feature_is_startup_error() {
    let dir = tempfile::tempdir().unwrap();
    let config_path = dir.path().join("agent.toml");
    std::fs::write(
        &config_path,
        format!(
            r#"
generation = 1
outbox_dir = "{}"

[control]
url = "nats://127.0.0.1:4222"
agent_id = "agent-1"
cohort = "canary"

[routes."db.events"]
default_pool = "default"
policy = {{ type = "explicit" }}

[routes."db.events".pools.default]
compression = "None"
max_in_flight = 1

[[routes."db.events".pools.default.replicas]]
endpoint = "http://127.0.0.1:8123"
weight = 1
"#,
            dir.path().join("wal").display()
        ),
    )
    .unwrap();
    let output = std::process::Command::new(env!("CARGO_BIN_EXE_rouse-agent"))
        .arg("--config")
        .arg(&config_path)
        .arg("--lint")
        .output()
        .expect("запуск rouse-agent --lint");
    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("control-nats"),
        "неожиданный stderr: {stderr}"
    );
}
