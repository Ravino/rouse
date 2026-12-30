//! Интеграционные тесты M13: fail-closed SLI gates через Prometheus-совместимый HTTP API.

use std::collections::BTreeMap;
use std::convert::Infallible;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Response, StatusCode};
use hyper_util::rt::TokioIo;
use rouse_control::{
    BundleStore, DynGateSource, FnGateSource, GateSpec, ManualClock, PrometheusGateSource,
    PublishRollout, RolloutEngine, RolloutEngineConfig, RolloutHandle, RolloutPolicy,
    evaluate_gates,
};
use rouse_core::{
    ApplyReport, ApplyState, BundleHash, BundleManifest, Compression, Generation, PoolConfig,
    ReplicaConfig, RolloutPhase, RouteSnapshot, RuntimeSnapshot, SchemaSnapshot, ShardPolicy,
    StreamRoute,
};
use tempfile::tempdir;
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;

#[derive(Clone)]
struct MockProm {
    inner: Arc<Mutex<MockPromInner>>,
}

struct MockPromInner {
    status: StatusCode,
    body: String,
    requests: usize,
}

impl MockProm {
    fn new(body: impl Into<String>) -> Self {
        Self {
            inner: Arc::new(Mutex::new(MockPromInner {
                status: StatusCode::OK,
                body: body.into(),
                requests: 0,
            })),
        }
    }

    fn set_response(&self, status: StatusCode, body: impl Into<String>) {
        let mut inner = self.inner.lock().unwrap();
        inner.status = status;
        inner.body = body.into();
    }

    fn request_count(&self) -> usize {
        self.inner.lock().unwrap().requests
    }

    async fn spawn(&self) -> SocketAddr {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let mock = self.clone();
        tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    break;
                };
                let mock = mock.clone();
                tokio::spawn(async move {
                    let service = service_fn(move |req: hyper::Request<hyper::body::Incoming>| {
                        let mock = mock.clone();
                        async move {
                            // Дочитываем тело до ответа, чтобы избежать TCP RST.
                            let _ = req.into_body().collect().await;
                            let (status, body) = {
                                let mut inner = mock.inner.lock().unwrap();
                                inner.requests += 1;
                                (inner.status, inner.body.clone())
                            };
                            Ok::<_, Infallible>(
                                Response::builder()
                                    .status(status)
                                    .header("content-type", "application/json")
                                    .body(Full::new(Bytes::from(body)))
                                    .unwrap(),
                            )
                        }
                    });
                    let _ = http1::Builder::new()
                        .serve_connection(TokioIo::new(stream), service)
                        .await;
                });
            }
        });
        addr
    }
}

fn vector_body(value: &str, age_secs: u64) -> String {
    let ts = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs_f64()
        - age_secs as f64;
    format!(
        r#"{{"status":"success","data":{{"resultType":"vector","result":[{{"metric":{{"job":"rouse"}},"value":[{ts:.3},"{value}"]}}]}}}}"#
    )
}

fn snapshot(generation: u64) -> RuntimeSnapshot {
    let mut pools = BTreeMap::new();
    pools.insert(
        "default".to_owned(),
        PoolConfig {
            replicas: vec![ReplicaConfig {
                endpoint: format!("http://127.0.0.1:{}", 8123 + generation),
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
    snap.bundle_hash = snap.compute_bundle_hash().unwrap();
    snap
}

#[tokio::test]
async fn prometheus_source_parses_vector_and_handles_stale_empty_and_error() {
    let mock = MockProm::new(vector_body("0.25", 0));
    let addr = mock.spawn().await;
    let source = PrometheusGateSource::new(format!("http://{addr}"))
        .unwrap()
        .with_max_staleness_secs(30);
    let source: Arc<dyn DynGateSource> = Arc::new(source);

    let spec = GateSpec {
        name: "ratio".to_owned(),
        promql: "sum(rate(errors[1m]))".to_owned(),
        max: 0.5,
    };
    assert_eq!(source.query(&spec.promql).await.unwrap(), Some(0.25));
    assert!(
        evaluate_gates(&source, std::slice::from_ref(&spec))
            .await
            .is_ok()
    );
    assert!(mock.request_count() >= 2);

    // Порог превышен.
    mock.set_response(StatusCode::OK, vector_body("0.75", 0));
    assert!(
        evaluate_gates(&source, std::slice::from_ref(&spec))
            .await
            .is_err()
    );

    // Пустой вектор -> None -> fail-closed ошибка.
    mock.set_response(
        StatusCode::OK,
        r#"{"status":"success","data":{"resultType":"vector","result":[]}}"#,
    );
    assert_eq!(source.query(&spec.promql).await.unwrap(), None);
    assert!(
        evaluate_gates(&source, std::slice::from_ref(&spec))
            .await
            .is_err()
    );

    // Устаревший sample -> None.
    mock.set_response(StatusCode::OK, vector_body("0.1", 300));
    assert_eq!(source.query(&spec.promql).await.unwrap(), None);

    // NaN -> не конечное значение -> ошибка.
    mock.set_response(StatusCode::OK, vector_body("NaN", 0));
    assert!(
        evaluate_gates(&source, std::slice::from_ref(&spec))
            .await
            .is_err()
    );

    // HTTP 500 и status != success -> ошибка.
    mock.set_response(StatusCode::INTERNAL_SERVER_ERROR, "boom");
    assert!(source.query(&spec.promql).await.is_err());
    mock.set_response(
        StatusCode::OK,
        r#"{"status":"error","errorType":"bad_data","error":"invalid query"}"#,
    );
    assert!(source.query(&spec.promql).await.is_err());
}

async fn advance_rollout(clock: &ManualClock, handle: &RolloutHandle, delta_ms: u64) {
    clock.advance(delta_ms);
    tokio::time::sleep(Duration::from_millis(15)).await;
    handle.tick().await.unwrap();
    tokio::time::sleep(Duration::from_millis(5)).await;
    handle.tick().await.unwrap();
}

#[tokio::test]
async fn unhealthy_canary_gates_stop_rollout_immediately() {
    for (name, status, body) in [
        ("threshold", StatusCode::OK, vector_body("0.9", 0)),
        ("nan", StatusCode::OK, vector_body("NaN", 0)),
        (
            "no_sample",
            StatusCode::OK,
            r#"{"status":"success","data":{"resultType":"vector","result":[]}}"#.to_owned(),
        ),
        (
            "query_error",
            StatusCode::INTERNAL_SERVER_ERROR,
            "prometheus down".to_owned(),
        ),
    ] {
        let mock = MockProm::new(vector_body("0.01", 0));
        let addr = mock.spawn().await;
        let gate_source: Arc<dyn DynGateSource> =
            Arc::new(PrometheusGateSource::new(format!("http://{addr}")).unwrap());

        let dir = tempdir().unwrap();
        let store = BundleStore::open(dir.path()).unwrap();
        let clock = Arc::new(ManualClock::new(50_000));
        let cancel = CancellationToken::new();
        let handle = RolloutEngine::spawn(
            RolloutEngineConfig {
                store: store.clone(),
                gate_source: Some(gate_source),
                clock: Arc::clone(&clock) as Arc<dyn rouse_control::Clock>,
                tick_interval: Duration::ZERO,
            },
            cancel.clone(),
        )
        .unwrap();

        let v1 = snapshot(1);
        store.put(&v1.canonical_bytes().unwrap()).unwrap();
        handle.heartbeat("c1", "canary").await.unwrap();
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
                    observation_window_ms: 2_000,
                    gate_interval_ms: 200,
                    gates: vec![GateSpec {
                        name: "err_ratio".to_owned(),
                        promql: "sum(rate(rouse_errors_total[1m]))".to_owned(),
                        max: 0.5,
                    }],
                    ..RolloutPolicy::default()
                },
            })
            .await
            .unwrap();
        handle
            .report(ApplyReport {
                agent_id: "c1".to_owned(),
                cohort: "canary".to_owned(),
                generation: Generation(1),
                bundle_hash: v1.bundle_hash,
                state: ApplyState::Activated,
                active_generation: Generation(1),
                active_hash: v1.bundle_hash,
                detail: None,
                observed_at_unix_ms: 50_000,
            })
            .await
            .unwrap();
        assert_eq!(
            handle.status(Generation(1)).await.unwrap().phase,
            RolloutPhase::Observing,
            "{name}"
        );

        // Первая успешная проверка, затем в середине окна Prometheus начинает отдавать сбой.
        advance_rollout(&clock, &handle, 400).await;
        assert_eq!(
            handle.status(Generation(1)).await.unwrap().phase,
            RolloutPhase::Observing,
            "{name}"
        );
        mock.set_response(status, body);
        advance_rollout(&clock, &handle, 300).await;
        let final_status = handle.status(Generation(1)).await.unwrap();
        assert_eq!(
            final_status.phase,
            RolloutPhase::Aborted,
            "сценарий {name} обязан немедленно остановить promotion"
        );
        assert!(final_status.reason.is_some());
        cancel.cancel();
        let _ = handle.shutdown().await;
    }
}

#[tokio::test]
async fn gate_failure_with_rollback_on_failure_restores_known_good() {
    let mock = MockProm::new(vector_body("0.01", 0));
    let addr = mock.spawn().await;
    let gate_source: Arc<dyn DynGateSource> =
        Arc::new(PrometheusGateSource::new(format!("http://{addr}")).unwrap());

    let dir = tempdir().unwrap();
    let store = BundleStore::open(dir.path()).unwrap();
    let clock = Arc::new(ManualClock::new(90_000));
    let cancel = CancellationToken::new();
    let handle = RolloutEngine::spawn(
        RolloutEngineConfig {
            store: store.clone(),
            gate_source: Some(gate_source),
            clock: Arc::clone(&clock) as Arc<dyn rouse_control::Clock>,
            tick_interval: Duration::ZERO,
        },
        cancel.clone(),
    )
    .unwrap();

    let v1 = snapshot(1);
    let v2 = snapshot(2);
    store.put(&v1.canonical_bytes().unwrap()).unwrap();
    store.put(&v2.canonical_bytes().unwrap()).unwrap();
    handle.heartbeat("c1", "canary").await.unwrap();

    let base_policy = RolloutPolicy {
        ack_quorum_bps: 10_000,
        observation_window_ms: 1_000,
        gate_interval_ms: 200,
        ack_timeout_ms: 5_000,
        agent_ttl_ms: 10_000,
        gates: vec![GateSpec {
            name: "err_ratio".to_owned(),
            promql: "rate(errors[1m])".to_owned(),
            max: 0.5,
        }],
        rollback_on_failure: false,
    };
    // v1 успешно завершается.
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
            policy: base_policy.clone(),
        })
        .await
        .unwrap();
    handle
        .report(ApplyReport {
            agent_id: "c1".to_owned(),
            cohort: "canary".to_owned(),
            generation: Generation(1),
            bundle_hash: v1.bundle_hash,
            state: ApplyState::Activated,
            active_generation: Generation(1),
            active_hash: v1.bundle_hash,
            detail: None,
            observed_at_unix_ms: 90_000,
        })
        .await
        .unwrap();
    advance_rollout(&clock, &handle, 1_100).await;
    assert_eq!(
        handle.status(Generation(1)).await.unwrap().phase,
        RolloutPhase::Completed
    );

    // v2 активируется на canary, но gates показывают деградацию -> автоматический откат на v1 (gen 3).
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
                rollback_on_failure: true,
                ..base_policy
            },
        })
        .await
        .unwrap();
    handle
        .report(ApplyReport {
            agent_id: "c1".to_owned(),
            cohort: "canary".to_owned(),
            generation: Generation(2),
            bundle_hash: v2.bundle_hash,
            state: ApplyState::Activated,
            active_generation: Generation(2),
            active_hash: v2.bundle_hash,
            detail: None,
            observed_at_unix_ms: 92_000,
        })
        .await
        .unwrap();
    advance_rollout(&clock, &handle, 200).await;
    mock.set_response(StatusCode::OK, vector_body("5.0", 0));
    advance_rollout(&clock, &handle, 300).await;

    let failed = handle.status(Generation(2)).await.unwrap();
    assert_eq!(failed.phase, RolloutPhase::RollingBack);
    let rollback = handle.status(Generation(3)).await.unwrap();
    assert_eq!(rollback.phase, RolloutPhase::Canary);
    assert_ne!(rollback.bundle_hash, v2.bundle_hash);
    assert_ne!(rollback.bundle_hash, v1.bundle_hash);
    let desired = handle.desired("canary", None).await.unwrap().unwrap();
    assert_eq!(desired.manifest.previous_known_good, Some(v1.bundle_hash));

    cancel.cancel();
    let _ = handle.shutdown().await;
}

#[tokio::test]
async fn zero_observation_window_with_gates_is_rejected() {
    let dir = tempdir().unwrap();
    let store = BundleStore::open(dir.path()).unwrap();
    let v1 = snapshot(1);
    store.put(&v1.canonical_bytes().unwrap()).unwrap();
    let cancel = CancellationToken::new();
    let gate_source: Arc<dyn DynGateSource> =
        Arc::new(FnGateSource::new(|_: &str| async { Ok(Some(0.0)) }));
    let handle = RolloutEngine::spawn(
        RolloutEngineConfig {
            store,
            gate_source: Some(gate_source),
            clock: Arc::new(ManualClock::new(10_000)),
            tick_interval: Duration::ZERO,
        },
        cancel.clone(),
    )
    .unwrap();
    handle.heartbeat("c1", "canary").await.unwrap();
    let res = handle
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
                observation_window_ms: 0,
                gate_interval_ms: 100,
                gates: vec![GateSpec {
                    name: "err".to_owned(),
                    promql: "rate(errors[1m])".to_owned(),
                    max: 0.1,
                }],
                ..RolloutPolicy::default()
            },
        })
        .await;
    assert!(matches!(
        res,
        Err(rouse_control::RolloutError::InvalidPolicy(_))
    ));
    cancel.cancel();
    let _ = handle.shutdown().await;
}

#[tokio::test]
async fn restart_without_gate_source_aborts_gated_rollout_without_panic() {
    let dir = tempdir().unwrap();
    let store = BundleStore::open(dir.path()).unwrap();
    let clock = Arc::new(ManualClock::new(20_000));
    let gate_source: Arc<dyn DynGateSource> =
        Arc::new(FnGateSource::new(|_: &str| async { Ok(Some(0.0)) }));
    let v1 = snapshot(1);
    store.put(&v1.canonical_bytes().unwrap()).unwrap();

    let cancel = CancellationToken::new();
    let handle = RolloutEngine::spawn(
        RolloutEngineConfig {
            store: store.clone(),
            gate_source: Some(gate_source),
            clock: Arc::clone(&clock) as Arc<dyn rouse_control::Clock>,
            tick_interval: Duration::ZERO,
        },
        cancel.clone(),
    )
    .unwrap();
    handle.heartbeat("c1", "canary").await.unwrap();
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
                observation_window_ms: 2_000,
                gate_interval_ms: 200,
                gates: vec![GateSpec {
                    name: "err".to_owned(),
                    promql: "rate(errors[1m])".to_owned(),
                    max: 0.1,
                }],
                ..RolloutPolicy::default()
            },
        })
        .await
        .unwrap();
    handle
        .report(ApplyReport {
            agent_id: "c1".to_owned(),
            cohort: "canary".to_owned(),
            generation: Generation(1),
            bundle_hash: v1.bundle_hash,
            state: ApplyState::Activated,
            active_generation: Generation(1),
            active_hash: v1.bundle_hash,
            detail: None,
            observed_at_unix_ms: 20_000,
        })
        .await
        .unwrap();
    assert_eq!(
        handle.status(Generation(1)).await.unwrap().phase,
        RolloutPhase::Observing
    );
    handle.shutdown().await.unwrap();
    cancel.cancel();

    // Рестарт без GateSource (без prometheus_url) останавливает gated rollout без паники.
    let cancel2 = CancellationToken::new();
    let handle2 = RolloutEngine::spawn(
        RolloutEngineConfig {
            store,
            gate_source: None,
            clock: Arc::clone(&clock) as Arc<dyn rouse_control::Clock>,
            tick_interval: Duration::ZERO,
        },
        cancel2.clone(),
    )
    .unwrap();
    let status = handle2.status(Generation(1)).await.unwrap();
    assert_eq!(status.phase, RolloutPhase::Aborted);
    assert!(
        status
            .reason
            .as_deref()
            .unwrap_or("")
            .contains("GateSource")
    );
    cancel2.cancel();
    let _ = handle2.shutdown().await;
}

#[tokio::test]
async fn prometheus_rejects_oversized_body_and_partially_stale_vector() {
    let mock = MockProm::new(vector_body("0.1", 0));
    let addr = mock.spawn().await;
    let source = PrometheusGateSource::new(format!("http://{addr}"))
        .unwrap()
        .with_max_staleness_secs(30);

    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs_f64();
    let mixed = format!(
        r#"{{"status":"success","data":{{"resultType":"vector","result":[{{"metric":{{"pod":"a"}},"value":[{now:.3},"0.01"]}},{{"metric":{{"pod":"b"}},"value":[{:.3},"0.01"]}}]}}}}"#,
        now - 300.0
    );
    mock.set_response(StatusCode::OK, mixed);
    assert_eq!(source.query("up").await.unwrap(), None);

    // Тело больше 4 MiB отклоняется и на успешном статусе, и на ошибочном.
    let huge = "x".repeat((4 << 20) + 64);
    mock.set_response(StatusCode::OK, huge.clone());
    assert!(source.query("up").await.is_err());
    mock.set_response(StatusCode::INTERNAL_SERVER_ERROR, huge);
    assert!(source.query("up").await.is_err());
}
