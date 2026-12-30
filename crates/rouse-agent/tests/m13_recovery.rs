//! Тесты восстановления после краха и офлайн-старта:
//! durable `prepared` intent, крах после CAS, fallback на previous_known_good и ошибка при потере обоих.

use std::collections::BTreeMap;
use std::sync::Arc;

use rouse_agent::control::{
    AgentPreparer, CacheState, CachedBundle, ConfigManager, ConfigManagerOptions, DiskBundleCache,
};
use rouse_agent::telemetry::Telemetry;
use rouse_core::{
    ApplyState, BundleHash, BundleManifest, Compression, DesiredManifest, Generation, PoolConfig,
    ReplicaConfig, RouteSnapshot, RuntimeSnapshot, SchemaSnapshot, ShardPolicy, SnapshotStore,
    StreamRoute,
};
use tokio_util::sync::CancellationToken;

fn bundle(generation: u64) -> RuntimeSnapshot {
    let mut pools = BTreeMap::new();
    pools.insert(
        "default".to_owned(),
        PoolConfig {
            replicas: vec![ReplicaConfig {
                endpoint: "http://127.0.0.1:8123".to_owned(),
                weight: 1,
            }],
            compression: Compression::None,
            max_in_flight: 2,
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

fn desired_for(snap: &RuntimeSnapshot, expected: BundleHash) -> DesiredManifest {
    DesiredManifest {
        manifest: BundleManifest {
            generation: snap.generation,
            bundle_hash: snap.bundle_hash,
            previous_known_good: None,
            target_cohorts: vec!["canary".into()],
            created_at_unix_ms: snap.created_at_unix_ms,
        },
        expected_active_hash: expected,
    }
}

async fn apply_initial(
    cache: &DiskBundleCache,
    snap: &RuntimeSnapshot,
) -> Arc<rouse_core::RuntimeSnapshot> {
    let store = Arc::new(SnapshotStore::default());
    let mut manager = ConfigManager::new(
        store,
        cache.clone(),
        AgentPreparer,
        Telemetry::new(),
        ConfigManagerOptions::default(),
    );
    let active = manager.apply_bootstrap(snap.clone()).await.unwrap();
    assert_eq!(active.generation, snap.generation);
    active
}

#[tokio::test]
async fn crash_after_prepared_intent_completes_apply_from_local_blob() {
    let dir = tempfile::tempdir().unwrap();
    let cache = DiskBundleCache::open(dir.path()).unwrap();
    let v1 = bundle(1);
    let v2 = bundle(2);
    let active_v1 = apply_initial(&cache, &v1).await;

    // Симулируем крах сразу после записи `prepared`, но до CAS:
    // blob v2 уже сохранён, state.json содержит намерение.
    cache
        .put(v2.bundle_hash, &v2.canonical_bytes().unwrap())
        .unwrap();
    cache
        .persist_state(&CacheState {
            active: Some(CachedBundle::from_snapshot(&active_v1)),
            previous_known_good: None,
            prepared: Some(desired_for(&v2, active_v1.bundle_hash)),
        })
        .unwrap();

    // «Перезапуск» агента: сеть недоступна, но recovery завершает apply из локального blob.
    let store = Arc::new(SnapshotStore::default());
    let mut restarted = ConfigManager::new(
        Arc::clone(&store),
        cache.clone(),
        AgentPreparer,
        Telemetry::new(),
        ConfigManagerOptions::default(),
    );
    let recovered = restarted.recover().await.unwrap().expect("восстановлен v2");
    assert_eq!(recovered.generation, Generation(2));
    assert_eq!(store.load().bundle_hash, v2.bundle_hash);

    let state = cache.load_state().unwrap();
    assert_eq!(state.active.unwrap().bundle_hash, v2.bundle_hash);
    assert_eq!(
        state.previous_known_good.unwrap().bundle_hash,
        v1.bundle_hash
    );
    assert!(state.prepared.is_none());
}

#[tokio::test]
async fn crash_after_cas_before_clearing_prepared_keeps_new_active() {
    let dir = tempfile::tempdir().unwrap();
    let cache = DiskBundleCache::open(dir.path()).unwrap();
    let v1 = bundle(1);
    let v2 = bundle(2);
    let active_v1 = apply_initial(&cache, &v1).await;
    cache
        .put(v2.bundle_hash, &v2.canonical_bytes().unwrap())
        .unwrap();

    // Симулируем окно между CAS и финальным persist_state: в state.json ещё `prepared = v2`.
    cache
        .persist_state(&CacheState {
            active: Some(CachedBundle::from_snapshot(&active_v1)),
            previous_known_good: None,
            prepared: Some(desired_for(&v2, active_v1.bundle_hash)),
        })
        .unwrap();

    let store = Arc::new(SnapshotStore::default());
    let mut restarted = ConfigManager::new(
        store,
        cache.clone(),
        AgentPreparer,
        Telemetry::new(),
        ConfigManagerOptions::default(),
    );
    restarted.recover().await.unwrap();
    let state = cache.load_state().unwrap();
    assert_eq!(state.active.unwrap().bundle_hash, v2.bundle_hash);
    assert!(state.prepared.is_none());
}

#[tokio::test]
async fn corrupted_active_recovers_previous_known_good_and_double_corruption_fails_startup() {
    let dir = tempfile::tempdir().unwrap();
    let cache = DiskBundleCache::open(dir.path()).unwrap();
    let v1 = bundle(1);
    let v2 = bundle(2);
    let active_v1 = apply_initial(&cache, &v1).await;
    cache
        .put(v2.bundle_hash, &v2.canonical_bytes().unwrap())
        .unwrap();
    cache
        .persist_state(&CacheState {
            active: Some(CachedBundle::from_snapshot(&v2)),
            previous_known_good: Some(CachedBundle::from_snapshot(&active_v1)),
            prepared: None,
        })
        .unwrap();

    // Портим active blob: recovery обязан поднять previous_known_good (v1).
    std::fs::write(
        dir.path().join("blobs").join(v2.bundle_hash.to_hex()),
        b"corrupt",
    )
    .unwrap();
    let store = Arc::new(SnapshotStore::default());
    let mut restarted = ConfigManager::new(
        Arc::clone(&store),
        cache.clone(),
        AgentPreparer,
        Telemetry::new(),
        ConfigManagerOptions::default(),
    );
    let recovered = restarted.recover().await.unwrap().expect("LKG v1");
    assert_eq!(recovered.bundle_hash, v1.bundle_hash);
    assert_eq!(store.load().generation, Generation(1));
    let state = cache.load_state().unwrap();
    assert_eq!(state.active.unwrap().bundle_hash, v1.bundle_hash);

    // Портим и known-good: recovery обязан вернуть явную ошибку, а не пустой конфиг.
    std::fs::write(
        dir.path().join("blobs").join(v1.bundle_hash.to_hex()),
        b"corrupt",
    )
    .unwrap();
    let store2 = Arc::new(SnapshotStore::default());
    let mut broken = ConfigManager::new(
        store2,
        cache,
        AgentPreparer,
        Telemetry::new(),
        ConfigManagerOptions::default(),
    );
    let err = broken.recover().await.unwrap_err();
    assert!(matches!(err, rouse_agent::ConfigError::Recovery(_)));
}

#[tokio::test]
async fn offline_restart_preserves_active_config_and_reports_activated_replay() {
    let dir = tempfile::tempdir().unwrap();
    let cache = DiskBundleCache::open(dir.path()).unwrap();
    let v1 = bundle(1);
    let active = apply_initial(&cache, &v1).await;

    // Повторный запуск без сети: active остаётся нетронутым, gauge восстанавливается.
    let telemetry = Telemetry::new();
    let store = Arc::new(SnapshotStore::default());
    let mut restarted = ConfigManager::new(
        Arc::clone(&store),
        cache.clone(),
        AgentPreparer,
        telemetry.clone(),
        ConfigManagerOptions::default(),
    );
    restarted.recover().await.unwrap();
    assert_eq!(telemetry.config_active_generation(), 1);

    let (handle, task) = restarted.spawn(CancellationToken::new());
    let replay = handle
        .apply(desired_for(&active, BundleHash::ZERO))
        .await
        .unwrap();
    assert_eq!(replay.state, ApplyState::Activated);
    assert_eq!(
        cache.load_state().unwrap().active.unwrap().bundle_hash,
        v1.bundle_hash
    );
    task.abort();
}

#[cfg(feature = "control-http")]
#[test]
fn binary_refuses_to_open_ingest_listener_when_recovery_fails() {
    let dir = tempfile::tempdir().unwrap();
    let cache_dir = dir.path().join("control-state");
    let cache = DiskBundleCache::open(&cache_dir).unwrap();
    let v1 = bundle(1);
    cache
        .put(v1.bundle_hash, &v1.canonical_bytes().unwrap())
        .unwrap();
    cache
        .persist_state(&CacheState {
            active: Some(CachedBundle::from_snapshot(&v1)),
            previous_known_good: None,
            prepared: None,
        })
        .unwrap();
    std::fs::write(
        cache_dir.join("blobs").join(v1.bundle_hash.to_hex()),
        b"broken",
    )
    .unwrap();

    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    drop(listener);
    let config_path = dir.path().join("agent.toml");
    std::fs::write(
        &config_path,
        format!(
            r#"
generation = 1
listen_http = "127.0.0.1:{port}"
outbox_dir = "{}"

[control]
url = "http://127.0.0.1:1"
agent_id = "agent-1"
cohort = "canary"
state_dir = "{}"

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
            dir.path().join("wal").display(),
            cache_dir.display()
        ),
    )
    .unwrap();

    let output = std::process::Command::new(env!("CARGO_BIN_EXE_rouse-agent"))
        .arg("--config")
        .arg(&config_path)
        .output()
        .expect("запуск rouse-agent");
    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("восстановления конфигурации"),
        "ожидалась ошибка recovery до bind: {stderr}"
    );
    // Порт остаётся свободным: ingest не успел открыться.
    let _rebind = std::net::TcpListener::bind(("127.0.0.1", port)).unwrap();
}
