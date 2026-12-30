//! Интеграционные тесты M14: пакетный приём отчётов `POST /v1/reports/batch`.

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use rouse_control::{
    BundleStore, HttpControlConfig, PublishRollout, ReportBatchRequest, RolloutEngine,
    RolloutEngineConfig, RolloutHandle, RolloutPolicy, serve_http,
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

fn report(agent_id: &str, hash: BundleHash, state: ApplyState) -> ApplyReport {
    ApplyReport {
        agent_id: agent_id.to_owned(),
        cohort: "canary".to_owned(),
        generation: Generation(1),
        bundle_hash: hash,
        state,
        active_generation: Generation(1),
        active_hash: hash,
        detail: None,
        observed_at_unix_ms: 1_000,
    }
}

async fn spawn_server(store: BundleStore) -> (SocketAddr, RolloutHandle, CancellationToken) {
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
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let cfg = HttpControlConfig {
        listen: addr,
        max_bundle_bytes: 64 << 20,
        max_request_bytes: 256 << 10,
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
async fn http_report_batch_completes_rollout_and_rejects_invalid_batches() {
    let dir = tempdir().unwrap();
    let store = BundleStore::with_max_bytes(dir.path(), 64 << 20).unwrap();
    let (addr, handle, cancel) = spawn_server(store).await;
    let base = format!("http://{addr}");
    let client = reqwest::Client::builder().use_rustls_tls().build().unwrap();

    let v1 = snapshot(1);
    let bytes = v1.canonical_bytes().unwrap();
    let url = format!("{base}/v1/bundles/{}", v1.bundle_hash);
    assert_eq!(
        client.put(&url).body(bytes).send().await.unwrap().status(),
        201
    );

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
    assert_eq!(
        client
            .post(format!("{base}/v1/rollouts"))
            .json(&publish)
            .send()
            .await
            .unwrap()
            .status(),
        201
    );

    let batch_url = format!("{base}/v1/reports/batch");
    assert_eq!(client.get(&batch_url).send().await.unwrap().status(), 405);
    assert_eq!(
        client
            .post(&batch_url)
            .json(&ReportBatchRequest {
                reports: Vec::new()
            })
            .send()
            .await
            .unwrap()
            .status(),
        400
    );

    // Один невалидный отчёт в батче отклоняет весь пакет без частичного применения.
    let mut bad = report("agent-1", v1.bundle_hash, ApplyState::Activated);
    bad.detail = Some("bad\ncontrol".to_owned());
    let invalid = ReportBatchRequest {
        reports: vec![
            report("agent-1", v1.bundle_hash, ApplyState::Validated),
            bad,
        ],
    };
    assert_eq!(
        client
            .post(&batch_url)
            .json(&invalid)
            .send()
            .await
            .unwrap()
            .status(),
        400
    );
    let status: rouse_control::RolloutStatus = client
        .get(format!("{base}/v1/rollouts/1"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_ne!(status.phase, RolloutPhase::Completed);

    // Семантическая ошибка на втором элементе (`agent_id = ""` проходит JSON-схему, но
    // отклоняется `report_inner`) обязана откатить уже применённый `Activated` первого агента.
    let mid_batch_invalid = ReportBatchRequest {
        reports: vec![
            report("agent-1", v1.bundle_hash, ApplyState::Activated),
            report("", v1.bundle_hash, ApplyState::Activated),
        ],
    };
    assert_eq!(
        client
            .post(&batch_url)
            .json(&mid_batch_invalid)
            .send()
            .await
            .unwrap()
            .status(),
        400
    );
    let status: rouse_control::RolloutStatus = client
        .get(format!("{base}/v1/rollouts/1"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_ne!(
        status.phase,
        RolloutPhase::Completed,
        "частично применённый Activated не должен завершать rollout"
    );
    assert!(
        status.cohorts.iter().all(|p| p.activated == 0),
        "ACK первого агента откачен: {:?}",
        status.cohorts
    );
    let durable_on_disk = std::fs::read_to_string(dir.path().join("rollout_state.json")).unwrap();
    assert!(
        !durable_on_disk.contains("agent-1"),
        "в durable state не должно остаться записи отклонённого батча"
    );

    // Валидный пакет доставляет финальный Activated для двух агентов канарейки одним запросом.
    let batch = ReportBatchRequest {
        reports: vec![
            report("agent-1", v1.bundle_hash, ApplyState::Downloaded),
            report("agent-1", v1.bundle_hash, ApplyState::Validated),
            report("agent-1", v1.bundle_hash, ApplyState::Activated),
            report("agent-2", v1.bundle_hash, ApplyState::Activated),
        ],
    };
    let resp = client.post(&batch_url).json(&batch).send().await.unwrap();
    assert_eq!(resp.status(), 200);
    let body: rouse_control::ReportBatchResponse = resp.json().await.unwrap();
    assert_eq!(body.accepted, 4);

    let status: rouse_control::RolloutStatus = client
        .get(format!("{base}/v1/rollouts/1"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(status.phase, RolloutPhase::Completed);

    cancel.cancel();
    let _ = handle.shutdown().await;
}
