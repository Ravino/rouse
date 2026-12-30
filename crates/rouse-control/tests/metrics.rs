//! Интеграционные тесты экспорта метрик Rouse Control 2.0 (Поток C).

use std::collections::{BTreeMap, BTreeSet};
use std::convert::Infallible;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Response, StatusCode};
use hyper_util::rt::TokioIo;
use rouse_control::gates::evaluate_gates_with_telemetry;
use rouse_control::telemetry::PROMETHEUS_CONTENT_TYPE;
use rouse_control::{
    BundleStore, Clock, DynGateSource, FnGateSource, GateError, GateSpec, HttpControlConfig,
    ManualClock, PrometheusGateSource, PublishRollout, RolloutEngine, RolloutEngineConfig,
    RolloutHandle, RolloutPolicy, Telemetry, serve_http,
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
    snap.bundle_hash = snap.compute_bundle_hash().expect("хеш снапшота");
    snap
}

fn manifest(
    snap: &RuntimeSnapshot,
    previous: Option<BundleHash>,
    rollback_on_failure: bool,
) -> PublishRollout {
    PublishRollout {
        manifest: BundleManifest {
            generation: snap.generation,
            bundle_hash: snap.bundle_hash,
            previous_known_good: previous,
            target_cohorts: vec!["canary".to_owned()],
            created_at_unix_ms: snap.created_at_unix_ms,
        },
        waves: vec![vec!["canary".to_owned()]],
        policy: RolloutPolicy {
            agent_ttl_ms: 1_000,
            ack_timeout_ms: 10_000,
            rollback_on_failure,
            ..RolloutPolicy::default()
        },
    }
}

fn report(agent: &str, snap: &RuntimeSnapshot, state: ApplyState) -> ApplyReport {
    ApplyReport {
        agent_id: agent.to_owned(),
        cohort: "canary".to_owned(),
        generation: snap.generation,
        bundle_hash: snap.bundle_hash,
        state,
        active_generation: snap.generation,
        active_hash: snap.bundle_hash,
        detail: None,
        observed_at_unix_ms: snap.created_at_unix_ms,
    }
}

fn sample_value(body: &str, key: &str) -> u64 {
    body.lines()
        .find_map(|line| line.strip_prefix(key))
        .and_then(|rest| rest.strip_prefix(' '))
        .unwrap_or_else(|| panic!("метрика {key:?} не найдена в:\n{body}"))
        .trim()
        .parse()
        .unwrap_or_else(|err| panic!("некорректное значение {key:?}: {err}"))
}

fn sample_f64(body: &str, key: &str) -> f64 {
    body.lines()
        .find_map(|line| line.strip_prefix(key))
        .and_then(|rest| rest.strip_prefix(' '))
        .unwrap_or_else(|| panic!("метрика {key:?} не найдена в:\n{body}"))
        .trim()
        .parse()
        .unwrap_or_else(|err| panic!("некорректное значение {key:?}: {err}"))
}

fn assert_prometheus_well_formed(body: &str) {
    assert!(body.ends_with('\n'), "ответ должен заканчиваться \\n");
    for forbidden in [
        "agent_id=",
        "cohort=",
        "generation=",
        "bundle_hash=",
        "hash=",
        "gate=",
        "path=",
        "query=",
        "error=",
    ] {
        assert!(
            !body.contains(forbidden),
            "запрещённый или высококардинальный label {forbidden:?} в выводе"
        );
    }
    let mut series = BTreeSet::new();
    let mut families = BTreeSet::new();
    for line in body.lines() {
        if let Some(rest) = line.strip_prefix("# HELP ") {
            let name = rest.split_whitespace().next().unwrap_or("");
            assert!(families.insert(("HELP", name)), "повторный HELP для {name}");
            assert!(
                rest[name.len()..].chars().any(|c| c.is_alphabetic()),
                "HELP {name} должен быть на русском"
            );
        } else if let Some(rest) = line.strip_prefix("# TYPE ") {
            let name = rest.split_whitespace().next().unwrap_or("");
            assert!(families.insert(("TYPE", name)), "повторный TYPE для {name}");
        } else {
            let key = line.split(' ').next().unwrap_or("");
            assert!(series.insert(key), "дубликат {{metric,label-set}}: {key}");
        }
    }
}

async fn scrape(
    client: &reqwest::Client,
    addr: SocketAddr,
) -> (reqwest::header::HeaderMap, String) {
    let resp = client
        .get(format!("http://{addr}/metrics"))
        .send()
        .await
        .expect("GET /metrics");
    assert_eq!(resp.status(), StatusCode::OK);
    let headers = resp.headers().clone();
    let body = resp.text().await.expect("тело /metrics");
    assert_prometheus_well_formed(&body);
    (headers, body)
}

struct TestServer {
    addr: SocketAddr,
    handle: RolloutHandle,
    telemetry: Telemetry,
    cancel: CancellationToken,
}

async fn spawn_server(
    store: BundleStore,
    clock: Arc<dyn rouse_control::Clock>,
    gate_source: Option<Arc<dyn DynGateSource>>,
    tick_interval: Duration,
    max_concurrent_requests: usize,
) -> TestServer {
    let cancel = CancellationToken::new();
    let telemetry = Telemetry::new();
    // Отдельный токен актора: `handle.shutdown()` останавливает движок, не закрывая HTTP listener.
    let engine_cancel = CancellationToken::new();
    let handle = RolloutEngine::spawn_with_telemetry(
        RolloutEngineConfig {
            store: store.clone(),
            gate_source,
            clock,
            tick_interval,
        },
        engine_cancel,
        telemetry.clone(),
    )
    .unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let cfg = HttpControlConfig {
        listen: addr,
        max_bundle_bytes: 4096,
        max_request_bytes: 4096,
        max_concurrent_requests,
        trusted_tls_proxy: false,
    };
    let server_handle = handle.clone();
    let server_cancel = cancel.child_token();
    tokio::spawn(async move {
        serve_http(listener, server_handle, store, cfg, server_cancel)
            .await
            .expect("HTTP сервер Control");
    });
    TestServer {
        addr,
        handle,
        telemetry,
        cancel,
    }
}

#[tokio::test]
async fn metrics_scrape_bypasses_busy_admission_semaphore_and_excludes_itself() {
    let dir = tempdir().unwrap();
    let store = BundleStore::with_max_bytes(dir.path(), 4096).unwrap();
    let srv = spawn_server(
        store,
        Arc::new(rouse_control::SystemClock),
        None,
        Duration::from_millis(50),
        1,
    )
    .await;
    let client = reqwest::Client::builder().use_rustls_tls().build().unwrap();

    let (headers, first) = scrape(&client, srv.addr).await;
    assert_eq!(
        headers.get("content-type").unwrap(),
        PROMETHEUS_CONTENT_TYPE
    );
    assert!(sample_f64(&first, "process_uptime_seconds") >= 0.0);
    assert!(sample_value(&first, "process_resident_memory_bytes") > 0);
    assert!(sample_value(&first, "process_open_fds") > 0);
    let (_, second) = scrape(&client, srv.addr).await;
    assert!(sample_f64(&second, "process_uptime_seconds") >= 0.0);
    // Сам scrape не учитывается в HTTP-метриках Control (все зарегистрированные серии равны 0).
    let total_requests: u64 = second
        .lines()
        .filter(|line| line.starts_with("rouse_control_http_requests_total{"))
        .filter_map(|line| line.rsplit(' ').next())
        .filter_map(|v| v.parse::<u64>().ok())
        .sum();
    assert_eq!(total_requests, 0);

    // Занимаем единственный permit медленным chunked PUT /v1/bundles/{hash}:
    // сервер дочитывает тело, удерживая admission semaphore.
    let v1 = snapshot(1);
    let hash = v1.bundle_hash;
    let (tx, mut rx) = tokio::sync::mpsc::channel::<Result<Bytes, std::io::Error>>(1);
    tx.send(Ok(Bytes::from_static(b"{"))).await.unwrap();
    let stream = futures_util::stream::poll_fn(move |cx| rx.poll_recv(cx));
    let stalled = tokio::spawn({
        let client = client.clone();
        async move {
            client
                .put(format!("http://{}/v1/bundles/{hash}", srv.addr))
                .body(reqwest::Body::wrap_stream(stream))
                .send()
                .await
        }
    });

    // Даём PUT захватить permit.
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(
        tokio::time::timeout(
            Duration::from_millis(150),
            client.get(format!("http://{}/v1/health", srv.addr)).send()
        )
        .await
        .is_err(),
        "/v1/health должен ждать занятый admission semaphore"
    );

    // Scrape обязан пройти немедленно, не дожидаясь освобождения semaphore.
    let (_, during_overload) =
        tokio::time::timeout(Duration::from_secs(2), scrape(&client, srv.addr))
            .await
            .expect("/metrics не должен ждать занятый semaphore");

    drop(tx);
    let _ = stalled.await.unwrap();
    assert!(
        tokio::time::timeout(
            Duration::from_secs(2),
            client.get(format!("http://{}/v1/health", srv.addr)).send()
        )
        .await
        .expect("после освобождения permit health доступен")
        .unwrap()
        .status()
        .is_success()
    );

    // Повторный scrape не изменил HTTP counters сам на себя.
    assert!(!during_overload.contains("route=\"/metrics\""));
    assert!(!during_overload.contains("http://"));

    srv.cancel.cancel();
    let _ = srv.handle.shutdown().await;
}

#[tokio::test]
async fn http_routes_and_error_classes_use_only_bounded_enums() {
    let dir = tempdir().unwrap();
    let store = BundleStore::with_max_bytes(dir.path(), 4096).unwrap();
    let srv = spawn_server(
        store.clone(),
        Arc::new(rouse_control::SystemClock),
        None,
        Duration::from_millis(50),
        16,
    )
    .await;
    let client = reqwest::Client::builder().use_rustls_tls().build().unwrap();
    let base = format!("http://{}", srv.addr);

    assert!(
        client
            .get(format!("{base}/v1/health"))
            .send()
            .await
            .unwrap()
            .status()
            .is_success()
    );
    assert_eq!(
        client
            .get(format!("{base}/v1/rollouts"))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::METHOD_NOT_ALLOWED
    );
    assert_eq!(
        client
            .get(format!("{base}/v1/unknown/secret-agent-42"))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::NOT_FOUND
    );
    assert_eq!(
        client
            .get(format!("{base}/v1/rollouts/42"))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::NOT_FOUND
    );
    assert_eq!(
        client
            .put(format!("{base}/v1/bundles/bad-hex"))
            .body("x")
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::BAD_REQUEST
    );
    assert_eq!(
        client
            .post(format!("{base}/v1/reports"))
            .body("not-json")
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::BAD_REQUEST
    );
    assert_eq!(
        client
            .post(format!("{base}/v1/reports/batch"))
            .body(r#"{"reports":[]}"#)
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::BAD_REQUEST
    );
    assert_eq!(
        client
            .post(format!("{base}/v1/rollouts"))
            .body("{}")
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::BAD_REQUEST
    );
    // 204 No Content до первого rollout -> 3xx? Нет, 204 — это 2xx.
    assert_eq!(
        client
            .get(format!("{base}/v1/cohorts/canary/desired"))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::NO_CONTENT
    );
    // 304 Not Modified -> 3xx.
    let v1 = snapshot(1);
    store.put(&v1.canonical_bytes().unwrap()).unwrap();
    srv.handle
        .publish(manifest(&v1, None, false))
        .await
        .unwrap();
    let desired_resp = client
        .get(format!("{base}/v1/cohorts/canary/desired"))
        .send()
        .await
        .unwrap();
    assert_eq!(desired_resp.status(), StatusCode::OK);
    let etag = desired_resp.headers().get("etag").unwrap().clone();
    assert_eq!(
        client
            .get(format!("{base}/v1/cohorts/canary/desired"))
            .header("if-none-match", etag)
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::NOT_MODIFIED
    );

    // Останавливаем актор, но оставляем HTTP listener живым -> EngineStopped.
    srv.handle.shutdown().await.unwrap();
    assert_eq!(
        client
            .post(format!("{base}/v1/agents/heartbeat"))
            .body(r#"{"agent_id":"a1","cohort":"canary"}"#)
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::SERVICE_UNAVAILABLE
    );

    let (_, body) = scrape(&client, srv.addr).await;
    assert!(
        body.contains("rouse_control_http_requests_total{route=\"health\",code_class=\"2xx\"} 1\n")
    );
    assert!(
        body.contains(
            "rouse_control_http_requests_total{route=\"rollout\",code_class=\"4xx\"} 2\n"
        )
    );
    assert!(
        body.contains(
            "rouse_control_http_requests_total{route=\"unknown\",code_class=\"4xx\"} 1\n"
        )
    );
    assert!(
        body.contains(
            "rouse_control_http_requests_total{route=\"desired\",code_class=\"3xx\"} 1\n"
        )
    );
    assert!(
        body.contains(
            "rouse_control_http_requests_total{route=\"heartbeat\",code_class=\"5xx\"} 1\n"
        )
    );
    assert!(body.contains(
        "rouse_control_http_errors_total{route=\"heartbeat\",class=\"engine_stopped\"} 1\n"
    ));
    assert!(
        body.contains("rouse_control_http_errors_total{route=\"heartbeat\",class=\"server\"} 0\n")
    );
    assert!(
        body.contains("rouse_control_http_errors_total{route=\"unknown\",class=\"client\"} 1\n")
    );
    assert!(!body.contains("secret-agent-42"));
    assert!(!body.contains("/v1/"));

    srv.cancel.cancel();
}

#[tokio::test]
async fn rollout_gauges_follow_ttl_phases_and_rollback_events() {
    let dir = tempdir().unwrap();
    let store = BundleStore::with_max_bytes(dir.path(), 4096).unwrap();
    let clock = Arc::new(ManualClock::new(1_000_000));
    let cancel = CancellationToken::new();
    let telemetry = Telemetry::new();
    let handle = RolloutEngine::spawn_with_telemetry(
        RolloutEngineConfig {
            store: store.clone(),
            gate_source: None,
            clock: clock.clone(),
            tick_interval: Duration::ZERO,
        },
        cancel.clone(),
        telemetry.clone(),
    )
    .unwrap();

    let v1 = snapshot(1);
    let v2 = snapshot(2);
    let v4 = snapshot(4);
    store.put(&v1.canonical_bytes().unwrap()).unwrap();
    store.put(&v2.canonical_bytes().unwrap()).unwrap();
    store.put(&v4.canonical_bytes().unwrap()).unwrap();

    // До heartbeat живых агентов нет.
    handle.tick().await.unwrap();
    let mut out = telemetry.render_prometheus();
    assert!(out.contains("rouse_control_agents 0\n"));

    handle.heartbeat("agent-1", "canary").await.unwrap();
    handle.publish(manifest(&v1, None, false)).await.unwrap();
    out = telemetry.render_prometheus();
    assert!(out.contains("rouse_control_agents 1\n"));
    assert!(out.contains("rouse_control_cohorts 1\n"));
    assert!(out.contains("rouse_control_rollout_generation 1\n"));
    assert!(out.contains("rouse_control_rollouts{phase=\"canary\"} 1\n"));

    // TTL текущего rollout (1000 мс) истёк -> агент перестаёт считаться живым на тике.
    clock.advance(1_500);
    handle.tick().await.unwrap();
    out = telemetry.render_prometheus();
    assert!(out.contains("rouse_control_agents 0\n"));

    // Агент возвращается и активирует v1 -> активного rollout больше нет, generation = 0.
    clock.advance(1_500);
    handle.heartbeat("agent-1", "canary").await.unwrap();
    handle
        .report(report("agent-1", &v1, ApplyState::Activated))
        .await
        .unwrap();
    handle.tick().await.unwrap();
    assert_eq!(
        handle.status(Generation(1)).await.unwrap().phase,
        RolloutPhase::Completed
    );
    out = telemetry.render_prometheus();
    assert!(out.contains("rouse_control_agents 1\n"));
    assert!(out.contains("rouse_control_rollout_generation 0\n"));
    assert!(out.contains("rouse_control_rollouts{phase=\"canary\"} 0\n"));

    // NACK на v2 запускает автоматический откат (генерация 3).
    handle
        .publish(manifest(&v2, Some(v1.bundle_hash), true))
        .await
        .unwrap();
    handle
        .report(report("agent-1", &v2, ApplyState::Error))
        .await
        .unwrap();
    out = telemetry.render_prometheus();
    assert!(out.contains("rouse_control_rollbacks_total{event=\"started\"} 1\n"));
    assert!(out.contains("rouse_control_rollouts{phase=\"rolling_back\"} 1\n"));
    assert!(out.contains("rouse_control_rollout_generation 3\n"));
    assert_eq!(
        handle.status(Generation(2)).await.unwrap().phase,
        RolloutPhase::RollingBack
    );

    // Активация отката переводит v2 в RolledBack -> completed.
    handle
        .heartbeat_with_active(
            "agent-1",
            "canary",
            Some((
                Generation(3),
                handle
                    .desired("canary", None)
                    .await
                    .unwrap()
                    .unwrap()
                    .manifest
                    .bundle_hash,
            )),
        )
        .await
        .unwrap();
    let rollback_manifest = handle
        .desired("canary", None)
        .await
        .unwrap()
        .unwrap()
        .manifest;
    handle
        .report(ApplyReport {
            agent_id: "agent-1".to_owned(),
            cohort: "canary".to_owned(),
            generation: Generation(3),
            bundle_hash: rollback_manifest.bundle_hash,
            state: ApplyState::Activated,
            active_generation: Generation(3),
            active_hash: rollback_manifest.bundle_hash,
            detail: None,
            observed_at_unix_ms: clock.now_unix_ms(),
        })
        .await
        .unwrap();
    handle.tick().await.unwrap();
    assert_eq!(
        handle.status(Generation(2)).await.unwrap().phase,
        RolloutPhase::RolledBack
    );
    out = telemetry.render_prometheus();
    assert!(out.contains("rouse_control_rollbacks_total{event=\"completed\"} 1\n"));
    assert!(out.contains("rouse_control_rollout_generation 0\n"));

    // Неудачный сам откат: v4 -> rollback v5 -> NACK на v5 -> failed.
    clock.advance(1_000);
    handle.heartbeat("agent-1", "canary").await.unwrap();
    handle
        .publish(manifest(&v4, Some(v1.bundle_hash), true))
        .await
        .unwrap();
    handle
        .report(report("agent-1", &v4, ApplyState::Error))
        .await
        .unwrap();
    let failed_rollback = handle
        .desired("canary", None)
        .await
        .unwrap()
        .unwrap()
        .manifest;
    assert_eq!(failed_rollback.generation, Generation(5));
    handle
        .report(ApplyReport {
            agent_id: "agent-1".to_owned(),
            cohort: "canary".to_owned(),
            generation: Generation(5),
            bundle_hash: failed_rollback.bundle_hash,
            state: ApplyState::Error,
            active_generation: Generation(5),
            active_hash: failed_rollback.bundle_hash,
            detail: None,
            observed_at_unix_ms: clock.now_unix_ms(),
        })
        .await
        .unwrap();
    handle.tick().await.unwrap();
    assert_eq!(
        handle.status(Generation(4)).await.unwrap().phase,
        RolloutPhase::Failed
    );
    out = telemetry.render_prometheus();
    assert!(out.contains("rouse_control_rollbacks_total{event=\"started\"} 2\n"));
    assert!(out.contains("rouse_control_rollbacks_total{event=\"failed\"} 1\n"));

    cancel.cancel();
    let _ = handle.shutdown().await;

    // После рестарта gauges восстанавливаются из durable state, а process counters начинаются с нуля.
    let restored_telemetry = Telemetry::new();
    let restored = RolloutEngine::spawn_with_telemetry(
        RolloutEngineConfig {
            store,
            gate_source: None,
            clock: clock.clone(),
            tick_interval: Duration::ZERO,
        },
        CancellationToken::new(),
        restored_telemetry.clone(),
    )
    .unwrap();
    let restored_out = restored_telemetry.render_prometheus();
    assert!(restored_out.contains("rouse_control_cohorts 1\n"));
    assert!(restored_out.contains("rouse_control_rollouts{phase=\"canary\"} 0\n"));
    assert!(restored_out.contains("rouse_control_rollbacks_total{event=\"started\"} 0\n"));
    restored.shutdown().await.unwrap();
}

#[derive(Clone)]
struct MockProm {
    inner: Arc<std::sync::Mutex<(StatusCode, String, u64)>>,
}

impl MockProm {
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
                            let _ = req.into_body().collect().await;
                            let (status, body, delay_ms) = mock.inner.lock().unwrap().clone();
                            if delay_ms > 0 {
                                tokio::time::sleep(Duration::from_millis(delay_ms)).await;
                            }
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

    fn set(&self, status: StatusCode, body: impl Into<String>, delay_ms: u64) {
        *self.inner.lock().unwrap() = (status, body.into(), delay_ms);
    }
}

fn vector_body(value: &str, age_secs: u64) -> String {
    let ts = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs_f64()
        - age_secs as f64;
    format!(
        r#"{{"status":"success","data":{{"resultType":"vector","result":[{{"metric":{{}},"value":[{ts:.3},"{value}"]}}]}}}}"#
    )
}

#[tokio::test]
async fn gate_evaluations_classify_all_outcomes_and_keep_fail_closed() {
    let mock = MockProm {
        inner: Arc::new(std::sync::Mutex::new((
            StatusCode::OK,
            vector_body("0.1", 0),
            0,
        ))),
    };
    let addr = mock.spawn().await;
    let source: Arc<dyn DynGateSource> = Arc::new(
        PrometheusGateSource::new(format!("http://{addr}"))
            .unwrap()
            .with_max_staleness_secs(30)
            .with_query_timeout(Duration::from_millis(150)),
    );
    let spec = GateSpec {
        name: "err_ratio".to_owned(),
        promql: "rate(errors[1m])".to_owned(),
        max: 0.5,
    };
    let telemetry = Telemetry::new();

    // 1. success
    assert!(
        evaluate_gates_with_telemetry(&source, std::slice::from_ref(&spec), Some(&telemetry))
            .await
            .is_ok()
    );
    // 2. threshold_exceeded
    mock.set(StatusCode::OK, vector_body("0.75", 0), 0);
    let err = evaluate_gates_with_telemetry(&source, std::slice::from_ref(&spec), Some(&telemetry))
        .await
        .unwrap_err();
    assert!(matches!(err, GateError::ThresholdExceeded { .. }));
    // 3. stale
    mock.set(StatusCode::OK, vector_body("0.1", 300), 0);
    let err = evaluate_gates_with_telemetry(&source, std::slice::from_ref(&spec), Some(&telemetry))
        .await
        .unwrap_err();
    assert!(matches!(err, GateError::StaleSample { .. }));
    // 4. invalid_response
    mock.set(StatusCode::OK, "not-json", 0);
    let err = evaluate_gates_with_telemetry(&source, std::slice::from_ref(&spec), Some(&telemetry))
        .await
        .unwrap_err();
    assert!(matches!(err, GateError::InvalidResponse(_)));
    // 5. timeout (reqwest::Error::is_timeout -> GateError::Timeout)
    mock.set(StatusCode::OK, vector_body("0.1", 0), 400);
    let err = evaluate_gates_with_telemetry(&source, std::slice::from_ref(&spec), Some(&telemetry))
        .await
        .unwrap_err();
    assert!(
        matches!(err, GateError::Timeout),
        "ожидался Timeout, получено {err:?}"
    );
    // 6. http (закрытый loopback-порт -> connection refused)
    let closed_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let closed_addr = closed_listener.local_addr().unwrap();
    drop(closed_listener);
    let unreachable: Arc<dyn DynGateSource> =
        Arc::new(PrometheusGateSource::new(format!("http://{closed_addr}")).unwrap());
    let err =
        evaluate_gates_with_telemetry(&unreachable, std::slice::from_ref(&spec), Some(&telemetry))
            .await
            .unwrap_err();
    assert!(matches!(err, GateError::Http(_)));

    let out = telemetry.render_prometheus();
    for result in [
        "success",
        "threshold_exceeded",
        "stale",
        "invalid_response",
        "timeout",
        "http",
    ] {
        assert!(
            out.contains(&format!(
                "rouse_control_gate_evaluations_total{{result=\"{result}\"}} 1\n"
            )),
            "не найдена классификация {result}:\n{out}"
        );
    }

    // Встроенный вызов из RolloutEngine: красный gate останавливает rollout (fail-closed).
    let dir = tempdir().unwrap();
    let store = BundleStore::with_max_bytes(dir.path(), 4096).unwrap();
    let v1 = snapshot(1);
    store.put(&v1.canonical_bytes().unwrap()).unwrap();
    let red_gate: Arc<dyn DynGateSource> =
        Arc::new(FnGateSource::new(|_: &str| async { Ok(Some(0.9)) }));
    let srv = spawn_server(
        store,
        Arc::new(rouse_control::SystemClock),
        Some(red_gate),
        Duration::from_millis(20),
        8,
    )
    .await;
    srv.handle.heartbeat("a1", "canary").await.unwrap();
    let mut gated = manifest(&v1, None, false);
    gated.policy.gates = vec![spec];
    gated.policy.gate_interval_ms = 20;
    gated.policy.observation_window_ms = 1_000;
    srv.handle.publish(gated).await.unwrap();
    srv.handle
        .report(report("a1", &v1, ApplyState::Activated))
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(100)).await;
    srv.handle.tick().await.unwrap();
    assert_eq!(
        srv.handle.status(Generation(1)).await.unwrap().phase,
        RolloutPhase::Aborted
    );
    let body = srv.telemetry.render_prometheus();
    assert!(
        body.contains("rouse_control_gate_evaluations_total{result=\"threshold_exceeded\"} 1\n")
    );

    srv.cancel.cancel();
    let _ = srv.handle.shutdown().await;
}
