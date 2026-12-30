//! Интеграционные тесты M13: NATS JetStream мост Control (KV + Object Store).
#![cfg(feature = "control-nats")]

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use rouse_control::{
    ApplyReport, ApplyState, BundleManifest, BundleStore, NatsControl, NatsControlConfig,
    PublishRollout, RolloutEngine, RolloutEngineConfig, RolloutHandle, RolloutPhase, RolloutPolicy,
    desired_key, personal_desired_key, report_key,
};
use rouse_core::{
    BundleHash, Compression, Generation, PoolConfig, ReplicaConfig, RouteSnapshot, RuntimeSnapshot,
    SchemaSnapshot, ShardPolicy, StreamRoute,
};
use tempfile::tempdir;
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
    snap.bundle_hash = snap.compute_bundle_hash().expect("хеш");
    snap
}

fn activated_report(
    agent_id: &str,
    cohort: &str,
    generation: u64,
    hash: BundleHash,
) -> ApplyReport {
    ApplyReport {
        agent_id: agent_id.to_owned(),
        cohort: cohort.to_owned(),
        generation: Generation(generation),
        bundle_hash: hash,
        state: ApplyState::Activated,
        active_generation: Generation(generation),
        active_hash: hash,
        detail: None,
        observed_at_unix_ms: 1_000,
    }
}

async fn trigger_heterogeneous_rollback(
    handle: &RolloutHandle,
    v1: &RuntimeSnapshot,
    v2: &RuntimeSnapshot,
    cohort: &str,
) -> (Generation, BundleHash) {
    handle
        .heartbeat_with_active("c1", cohort, Some((Generation(1), v1.bundle_hash)))
        .await
        .unwrap();
    handle
        .heartbeat_with_active("c2", cohort, Some((Generation(1), v1.bundle_hash)))
        .await
        .unwrap();
    handle
        .publish(PublishRollout {
            manifest: BundleManifest {
                generation: Generation(2),
                bundle_hash: v2.bundle_hash,
                previous_known_good: Some(v1.bundle_hash),
                target_cohorts: vec![cohort.to_owned()],
                created_at_unix_ms: v2.created_at_unix_ms,
            },
            waves: vec![vec![cohort.to_owned()]],
            policy: RolloutPolicy {
                ack_quorum_bps: 10_000,
                ack_timeout_ms: 5_000,
                agent_ttl_ms: 5_000,
                rollback_on_failure: true,
                ..RolloutPolicy::default()
            },
        })
        .await
        .unwrap();
    handle
        .report(activated_report("c1", cohort, 2, v2.bundle_hash))
        .await
        .unwrap();
    let mut nack_c2 = activated_report("c2", cohort, 2, v2.bundle_hash);
    nack_c2.state = ApplyState::Error;
    nack_c2.active_generation = Generation(1);
    nack_c2.active_hash = v1.bundle_hash;
    nack_c2.detail = Some("bad v2".to_owned());
    handle.report(nack_c2).await.unwrap();

    let status = handle.status(Generation(2)).await.unwrap();
    assert_eq!(status.phase, RolloutPhase::RollingBack);
    let rollback_gen = Generation(3);
    assert_eq!(
        handle.status(rollback_gen).await.unwrap().phase,
        RolloutPhase::Canary
    );
    let rebased_hash = v1
        .clone()
        .rebased(rollback_gen, 3_000)
        .unwrap()
        .compute_bundle_hash()
        .unwrap();
    (rollback_gen, rebased_hash)
}

#[tokio::test]
async fn nats_personal_desired_for_heterogeneous_cohort_matches_rollback() {
    let dir = tempdir().unwrap();
    let store = BundleStore::open(dir.path()).unwrap();
    let v1 = snapshot(1);
    let v2 = snapshot(2);
    store.put(&v1.canonical_bytes().unwrap()).unwrap();
    store.put(&v2.canonical_bytes().unwrap()).unwrap();
    let cancel = CancellationToken::new();
    let handle = RolloutEngine::spawn(
        RolloutEngineConfig {
            store,
            gate_source: None,
            clock: Arc::new(rouse_control::SystemClock),
            tick_interval: Duration::ZERO,
        },
        cancel.clone(),
    )
    .unwrap();
    handle
        .publish(PublishRollout {
            manifest: BundleManifest {
                generation: Generation(1),
                bundle_hash: v1.bundle_hash,
                previous_known_good: None,
                target_cohorts: vec!["canary".to_owned()],
                created_at_unix_ms: v1.created_at_unix_ms,
            },
            waves: vec![vec!["canary".to_owned()]],
            policy: RolloutPolicy::default(),
        })
        .await
        .unwrap();
    handle
        .report(activated_report("c1", "canary", 1, v1.bundle_hash))
        .await
        .unwrap();
    handle
        .report(activated_report("c2", "canary", 1, v1.bundle_hash))
        .await
        .unwrap();

    let (rollback_gen, rebased_hash) =
        trigger_heterogeneous_rollback(&handle, &v1, &v2, "canary").await;

    let snapshot = handle.desired_snapshot().await.unwrap();
    assert_eq!(snapshot.len(), 1);
    let cohort_snap = &snapshot[0];
    assert_eq!(cohort_snap.cohort, "canary");
    assert_eq!(cohort_snap.desired.manifest.bundle_hash, rebased_hash);
    let agents: BTreeMap<_, _> = cohort_snap.agents.iter().cloned().collect();
    assert_eq!(agents.len(), 2);
    assert_eq!(
        agents["c1"].expected_active_hash, v2.bundle_hash,
        "агент на bad v2 получает fencing-хеш v2"
    );
    assert_eq!(
        agents["c2"].expected_active_hash, v1.bundle_hash,
        "агент на v1 получает fencing-хеш v1"
    );
    assert_eq!(
        personal_desired_key("canary", "c1"),
        "cohorts.canary.agents.c1.desired"
    );

    // После активации отката агентом c1 его персональный desired обновляется.
    handle
        .heartbeat_with_active("c1", "canary", Some((rollback_gen, rebased_hash)))
        .await
        .unwrap();
    let updated = handle.desired_snapshot().await.unwrap();
    let agents: BTreeMap<_, _> = updated[0].agents.iter().cloned().collect();
    assert_eq!(agents["c1"].expected_active_hash, rebased_hash);

    cancel.cancel();
    let _ = handle.shutdown().await;
}

/// Живой roundtrip JetStream: запускается при заданном `ROUSE_TEST_NATS_URL`
/// (например, `nats-server -js` или контейнер `nats:2-alpine -js`).
#[tokio::test]
async fn nats_jetstream_roundtrip_personal_desired_and_v2_reports() {
    let Ok(url) = std::env::var("ROUSE_TEST_NATS_URL") else {
        eprintln!("ROUSE_TEST_NATS_URL не задан — живой JetStream roundtrip пропущен");
        return;
    };
    let dir = tempdir().unwrap();
    let store = BundleStore::open(dir.path()).unwrap();
    let cancel = CancellationToken::new();
    let handle = RolloutEngine::spawn(
        RolloutEngineConfig {
            store: store.clone(),
            gate_source: None,
            clock: Arc::new(rouse_control::SystemClock),
            tick_interval: Duration::from_millis(20),
        },
        cancel.clone(),
    )
    .unwrap();
    let nats_cfg = NatsControlConfig {
        url,
        kv_bucket: "rouse-test-control".to_owned(),
        object_bucket: "rouse-test-bundles".to_owned(),
        subject_prefix: "rouse.test.control".to_owned(),
        queue_group: "rouse-test-control".to_owned(),
        token: None,
    };
    NatsControl::connect(
        nats_cfg,
        handle.clone(),
        store.clone(),
        cancel.child_token(),
    )
    .await
    .expect("подключение к JetStream");
    let client = async_nats::connect_with_options(
        &std::env::var("ROUSE_TEST_NATS_URL").unwrap(),
        async_nats::ConnectOptions::new(),
    )
    .await
    .unwrap();
    let js = async_nats::jetstream::new(client);
    let kv = js.get_key_value("rouse-test-control").await.unwrap();
    let objects = js.get_object_store("rouse-test-bundles").await.unwrap();

    let v1 = snapshot(1);
    store.put(&v1.canonical_bytes().unwrap()).unwrap();
    handle.heartbeat("agent-1", "canary").await.unwrap();
    handle
        .publish(PublishRollout {
            manifest: BundleManifest {
                generation: Generation(1),
                bundle_hash: v1.bundle_hash,
                previous_known_good: None,
                target_cohorts: vec!["canary".to_owned()],
                created_at_unix_ms: v1.created_at_unix_ms,
            },
            waves: vec![vec!["canary".to_owned()]],
            policy: RolloutPolicy::default(),
        })
        .await
        .unwrap();

    let mut observed_personal = None;
    for _ in 0..50 {
        if let Some(entry) = kv.get(&desired_key("canary")).await.unwrap() {
            let decoded: rouse_control::DesiredManifest = serde_json::from_slice(&entry).unwrap();
            assert_eq!(decoded.manifest.bundle_hash, v1.bundle_hash);
        }
        if let Some(entry) = kv
            .get(&personal_desired_key("canary", "agent-1"))
            .await
            .unwrap()
            && let Some(obj) = objects
                .get(&format!("bundle-{}", v1.bundle_hash))
                .await
                .ok()
        {
            drop(obj);
            observed_personal = Some(entry);
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let personal = observed_personal.expect("персональный ключ и объект бандла опубликованы");
    let personal_desired: rouse_control::DesiredManifest =
        serde_json::from_slice(&personal).unwrap();
    assert_eq!(personal_desired.manifest.bundle_hash, v1.bundle_hash);

    // Отчёт по однозначному ключу v2 проходит через RolloutHandle и завершает rollout.
    let report = activated_report("agent-1", "canary", 1, v1.bundle_hash);
    kv.put(
        report_key(Generation(1), "agent-1"),
        serde_json::to_vec(&report).unwrap().into(),
    )
    .await
    .unwrap();
    for _ in 0..50 {
        if handle.status(Generation(1)).await.unwrap().phase == RolloutPhase::Completed {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert_eq!(
        handle.status(Generation(1)).await.unwrap().phase,
        RolloutPhase::Completed,
        "отчёт из NATS KV должен дойти до RolloutEngine"
    );

    // Разнородный откат обновляет персональные ключи обоих агентов в KV.
    let v2 = snapshot(2);
    store.put(&v2.canonical_bytes().unwrap()).unwrap();
    let (rollback_gen, rebased_hash) =
        trigger_heterogeneous_rollback(&handle, &v1, &v2, "canary").await;
    for _ in 0..50 {
        let c1 = kv.get(&personal_desired_key("canary", "c1")).await.unwrap();
        let c2 = kv.get(&personal_desired_key("canary", "c2")).await.unwrap();
        if let (Some(c1), Some(c2)) = (c1, c2) {
            let d1: rouse_control::DesiredManifest = serde_json::from_slice(&c1).unwrap();
            let d2: rouse_control::DesiredManifest = serde_json::from_slice(&c2).unwrap();
            if d1.manifest.bundle_hash == rebased_hash
                && d2.manifest.bundle_hash == rebased_hash
                && d1.expected_active_hash == v2.bundle_hash
                && d2.expected_active_hash == v1.bundle_hash
            {
                assert_eq!(d1.manifest.generation, rollback_gen);
                cancel.cancel();
                let _ = handle.shutdown().await;
                return;
            }
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("персональные ключи NATS не обновились после отката");
}
