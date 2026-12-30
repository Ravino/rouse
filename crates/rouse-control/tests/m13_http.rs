//! Интеграционные тесты M13: HTTP API Control на Hyper 1.

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use rouse_control::{
    BundleStore, HttpControlConfig, PublishRollout, RolloutEngine, RolloutEngineConfig,
    RolloutHandle, RolloutPolicy, serve_http,
};
use rouse_core::{
    ApplyReport, ApplyState, BundleHash, BundleManifest, Compression, Generation, PoolConfig,
    ReplicaConfig, RolloutPhase, RouteSnapshot, RuntimeSnapshot, SchemaSnapshot, ShardPolicy,
    StreamRoute,
};
use tempfile::tempdir;
use tokio::net::TcpListener;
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

async fn spawn_server(store: BundleStore) -> (SocketAddr, RolloutHandle, CancellationToken) {
    let cancel = CancellationToken::new();
    let handle = RolloutEngine::spawn(
        RolloutEngineConfig {
            store: store.clone(),
            gate_source: None,
            clock: Arc::new(rouse_control::SystemClock),
            tick_interval: Duration::from_millis(50),
        },
        cancel.clone(),
    )
    .unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let cfg = HttpControlConfig {
        listen: addr,
        max_bundle_bytes: 512,
        max_request_bytes: 2048,
        max_concurrent_requests: 32,
        trusted_tls_proxy: false,
    };
    let server_handle = handle.clone();
    let server_cancel = cancel.child_token();
    tokio::spawn(async move {
        serve_http(listener, server_handle, store, cfg, server_cancel)
            .await
            .expect("HTTP сервер");
    });
    (addr, handle, cancel)
}

#[tokio::test]
async fn http_bundle_rollout_desired_and_report_roundtrip() {
    let dir = tempdir().unwrap();
    let store = BundleStore::with_max_bytes(dir.path(), 512).unwrap();
    let (addr, handle, cancel) = spawn_server(store).await;
    let base = format!("http://{addr}");
    let client = reqwest::Client::builder().use_rustls_tls().build().unwrap();

    let v1 = snapshot(1);
    let bytes = v1.canonical_bytes().unwrap();
    assert!(bytes.len() < 512);

    // PUT невалидный hex -> 400.
    let resp = client
        .put(format!("{base}/v1/bundles/not-hex"))
        .body(bytes.clone())
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 400);

    // PUT с чужим хешем в URL -> 422.
    let resp = client
        .put(format!(
            "{base}/v1/bundles/{}",
            BundleHash::compute(b"other")
        ))
        .body(bytes.clone())
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 422);

    // PUT валидного бандла -> 201 Created, повторный -> 200 OK.
    let url = format!("{base}/v1/bundles/{}", v1.bundle_hash);
    let resp = client.put(&url).body(bytes.clone()).send().await.unwrap();
    assert_eq!(resp.status(), 201);
    let resp = client.put(&url).body(bytes.clone()).send().await.unwrap();
    assert_eq!(resp.status(), 200);

    // GET бандла возвращает immutable cache headers и исходные canonical байты.
    let resp = client.get(&url).send().await.unwrap();
    assert_eq!(resp.status(), 200);
    assert_eq!(
        resp.headers().get("cache-control").unwrap(),
        "public, max-age=31536000, immutable"
    );
    assert_eq!(
        resp.headers().get("etag").unwrap(),
        &format!("\"{}\"", v1.bundle_hash)
    );
    assert_eq!(resp.bytes().await.unwrap().as_ref(), bytes.as_slice());

    // Неизвестный бандл -> 404.
    let resp = client
        .get(format!(
            "{base}/v1/bundles/{}",
            BundleHash::compute(b"missing")
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 404);

    // Превышение лимита тела бандла -> 413.
    let big = vec![b'x'; 1024];
    let resp = client
        .put(format!("{base}/v1/bundles/{}", BundleHash::compute(&big)))
        .body(big)
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 413);

    // До публикации желаемое состояние отсутствует (204 No Content), heartbeat регистрирует живого агента.
    let desired_url = format!("{base}/v1/cohorts/canary/desired?agent_id=agent-1");
    let resp = client.get(&desired_url).send().await.unwrap();
    assert_eq!(resp.status(), 204);

    // Публикация rollout -> 201 Created.
    let publish = PublishRollout {
        manifest: BundleManifest {
            generation: Generation(1),
            bundle_hash: v1.bundle_hash,
            previous_known_good: None,
            target_cohorts: vec!["canary".to_owned()],
            created_at_unix_ms: v1.created_at_unix_ms,
        },
        waves: vec![vec!["canary".to_owned()]],
        policy: RolloutPolicy {
            ack_timeout_ms: 5_000,
            agent_ttl_ms: 5_000,
            ..RolloutPolicy::default()
        },
    };
    let resp = client
        .post(format!("{base}/v1/rollouts"))
        .json(&publish)
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 201);

    // Повторная публикация того же поколения -> 409 Conflict.
    let resp = client
        .post(format!("{base}/v1/rollouts"))
        .json(&publish)
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 409);

    // GET desired возвращает манифест с нулевым expected_active_hash для первого rollout.
    let desired: rouse_control::DesiredManifest = client
        .get(&desired_url)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(desired.manifest, publish.manifest);
    assert_eq!(desired.expected_active_hash, BundleHash::ZERO);

    // Повторный poll с If-None-Match (в формате клиента агента и в кавычках) возвращает 304 без тела.
    let tag = format!("1:{}:{}", v1.bundle_hash, BundleHash::ZERO);
    for inm in [tag.clone(), format!("\"{tag}\"")] {
        let resp = client
            .get(&desired_url)
            .header("if-none-match", inm)
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), 304);
        assert!(resp.bytes().await.unwrap().is_empty());
    }
    // При другом If-None-Match возвращается полный манифест с ETag.
    let resp = client
        .get(&desired_url)
        .header("if-none-match", "\"0:stale\"")
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    assert_eq!(resp.headers().get("etag").unwrap(), &format!("\"{tag}\""));

    // Отправка ACK через HTTP переводит rollout в Completed.
    let report = ApplyReport {
        agent_id: "agent-1".to_owned(),
        cohort: "canary".to_owned(),
        generation: Generation(1),
        bundle_hash: v1.bundle_hash,
        state: ApplyState::Activated,
        active_generation: Generation(1),
        active_hash: v1.bundle_hash,
        detail: None,
        observed_at_unix_ms: 1_000,
    };
    let resp = client
        .post(format!("{base}/v1/reports"))
        .json(&report)
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    let status: rouse_control::RolloutStatus = client
        .get(format!("{base}/v1/rollouts/1"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(status.phase, RolloutPhase::Completed);

    // Отчёт с управляющими символами в detail -> 400 Bad Request.
    let mut bad_report = report;
    bad_report.detail = Some("bad\nescape".to_owned());
    let resp = client
        .post(format!("{base}/v1/reports"))
        .json(&bad_report)
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 400);

    // Превышение лимита JSON-тела -> 413.
    let huge = vec![b' '; 4096];
    let resp = client
        .post(format!("{base}/v1/rollouts"))
        .body(huge)
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 413);

    // Неизвестное поколение -> 404.
    let resp = client
        .get(format!("{base}/v1/rollouts/99"))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 404);

    cancel.cancel();
    let _ = handle.shutdown().await;
}

#[tokio::test]
async fn http_heartbeat_with_local_lkg_sets_expected_active_hash() {
    let dir = tempdir().unwrap();
    let store = BundleStore::open(dir.path()).unwrap();
    let (addr, handle, cancel) = spawn_server(store.clone()).await;
    let base = format!("http://{addr}");
    let client = reqwest::Client::builder().use_rustls_tls().build().unwrap();

    let v1 = snapshot(1);
    let v2 = snapshot(2);
    store.put(&v1.canonical_bytes().unwrap()).unwrap();
    store.put(&v2.canonical_bytes().unwrap()).unwrap();

    // Агент сообщает о локально активном LKG v1 через heartbeat до первого rollout Control.
    let resp = client
        .post(format!("{base}/v1/agents/heartbeat"))
        .json(&serde_json::json!({
            "agent_id": "node/01",
            "cohort": "canary",
            "active_generation": 1,
            "active_hash": v1.bundle_hash,
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);

    let resp = client
        .post(format!("{base}/v1/rollouts"))
        .json(&PublishRollout {
            manifest: BundleManifest {
                generation: Generation(2),
                bundle_hash: v2.bundle_hash,
                previous_known_good: None,
                target_cohorts: vec!["canary".to_owned()],
                created_at_unix_ms: v2.created_at_unix_ms,
            },
            waves: vec![vec!["canary".to_owned()]],
            policy: RolloutPolicy {
                ack_timeout_ms: 5_000,
                agent_ttl_ms: 5_000,
                ..RolloutPolicy::default()
            },
        })
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 201);

    let desired: rouse_control::DesiredManifest = client
        .get(format!(
            "{base}/v1/cohorts/canary/desired?agent_id=node%2F01"
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(desired.expected_active_hash, v1.bundle_hash);
    let desired_cohort: rouse_control::DesiredManifest = client
        .get(format!("{base}/v1/cohorts/canary/desired"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(desired_cohort.expected_active_hash, v1.bundle_hash);

    cancel.cancel();
    let _ = handle.shutdown().await;
}

#[tokio::test]
async fn http_etag_changes_when_per_agent_expected_active_hash_changes() {
    let dir = tempdir().unwrap();
    let store = BundleStore::open(dir.path()).unwrap();
    let (addr, handle, cancel) = spawn_server(store.clone()).await;
    let base = format!("http://{addr}");
    let client = reqwest::Client::builder().use_rustls_tls().build().unwrap();

    let v1 = snapshot(1);
    let v2 = snapshot(2);
    store.put(&v1.canonical_bytes().unwrap()).unwrap();
    store.put(&v2.canonical_bytes().unwrap()).unwrap();

    let desired_url = format!("{base}/v1/cohorts/canary/desired?agent_id=c1");
    let heartbeat = |agent_id: &str, generation: u64, hash: BundleHash| {
        client
            .post(format!("{base}/v1/agents/heartbeat"))
            .json(&serde_json::json!({
                "agent_id": agent_id,
                "cohort": "canary",
                "active_generation": generation,
                "active_hash": hash,
            }))
    };

    // Первый rollout на v1: до отчёта агента expected_active_hash = ZERO.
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
            policy: RolloutPolicy {
                ack_timeout_ms: 5_000,
                agent_ttl_ms: 5_000,
                ..RolloutPolicy::default()
            },
        })
        .await
        .unwrap();
    let zero_tag = format!("1:{}:{}", v1.bundle_hash, BundleHash::ZERO);
    let resp = client
        .get(&desired_url)
        .header("if-none-match", format!("\"{zero_tag}\""))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 304);

    // Публикация bad v2: c1 активирует v2, c2 отклоняет и остаётся на v1.
    heartbeat("c1", 1, v1.bundle_hash).send().await.unwrap();
    heartbeat("c2", 1, v1.bundle_hash).send().await.unwrap();
    handle
        .publish(PublishRollout {
            manifest: BundleManifest {
                generation: Generation(2),
                bundle_hash: v2.bundle_hash,
                previous_known_good: Some(v1.bundle_hash),
                target_cohorts: vec!["canary".to_owned()],
                created_at_unix_ms: v2.created_at_unix_ms,
            },
            waves: vec![vec!["canary".to_owned()]],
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
    heartbeat("c1", 2, v2.bundle_hash).send().await.unwrap();
    let report_c1 = ApplyReport {
        agent_id: "c1".to_owned(),
        cohort: "canary".to_owned(),
        generation: Generation(2),
        bundle_hash: v2.bundle_hash,
        state: ApplyState::Activated,
        active_generation: Generation(2),
        active_hash: v2.bundle_hash,
        detail: None,
        observed_at_unix_ms: 2_000,
    };
    handle.report(report_c1.clone()).await.unwrap();
    let mut report_c2 = report_c1;
    report_c2.agent_id = "c2".to_owned();
    report_c2.state = ApplyState::Error;
    report_c2.active_generation = Generation(1);
    report_c2.active_hash = v1.bundle_hash;
    report_c2.detail = Some("bad v2".to_owned());
    handle.report(report_c2).await.unwrap();

    let rollback_status = handle.status(Generation(2)).await.unwrap();
    assert_eq!(rollback_status.phase, RolloutPhase::RollingBack);
    let rollback_gen = Generation(3);
    assert_eq!(
        handle.status(rollback_gen).await.unwrap().phase,
        RolloutPhase::Canary
    );
    let snapshot_1 = snapshot(1);
    let rebased = snapshot_1.rebased(rollback_gen, 3_000).unwrap();
    let rebased_hash = rebased.compute_bundle_hash().unwrap();

    // Поколение и bundle_hash отката одинаковы для обоих агентов, но expected_active_hash разный.
    let c1_tag = format!("{}:{rebased_hash}:{}", rollback_gen.0, v2.bundle_hash);
    let c2_tag = format!("{}:{rebased_hash}:{}", rollback_gen.0, v1.bundle_hash);
    for (agent_id, tag, expected) in [
        ("c1", &c1_tag, v2.bundle_hash),
        ("c2", &c2_tag, v1.bundle_hash),
    ] {
        let resp = client
            .get(format!(
                "{base}/v1/cohorts/canary/desired?agent_id={agent_id}"
            ))
            .header("if-none-match", format!("\"{tag}\""))
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), 304);
        let desired: rouse_control::DesiredManifest = client
            .get(format!(
                "{base}/v1/cohorts/canary/desired?agent_id={agent_id}"
            ))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(desired.manifest.bundle_hash, rebased_hash);
        assert_eq!(desired.expected_active_hash, expected);
    }

    // c1 активирует rebased v1: поколение и bundle_hash прежние, меняется только active_hash.
    heartbeat("c1", rollback_gen.0, rebased_hash)
        .send()
        .await
        .unwrap();
    let new_c1_tag = format!("{}:{rebased_hash}:{rebased_hash}", rollback_gen.0);
    let resp = client
        .get(&desired_url)
        .header("if-none-match", &c1_tag)
        .send()
        .await
        .unwrap();
    assert_eq!(
        resp.status(),
        200,
        "старый If-None-Match с прежним active_hash не должен давать 304"
    );
    assert_eq!(
        resp.headers().get("etag").unwrap(),
        &format!("\"{new_c1_tag}\"")
    );
    let updated: rouse_control::DesiredManifest = resp.json().await.unwrap();
    assert_eq!(updated.expected_active_hash, rebased_hash);

    cancel.cancel();
    let _ = handle.shutdown().await;
}
