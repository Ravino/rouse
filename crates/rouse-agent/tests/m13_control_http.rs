//! Интеграционные тесты HTTP Control plane: потоковый лимит скачивания, BLAKE3,
//! long-poll watch манифестов и доставка отчётов `ApplyReport`.

#![cfg(feature = "control-http")]

use std::collections::{BTreeMap, HashMap};
use std::convert::Infallible;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use futures_util::StreamExt;
use http_body_util::{BodyExt, Full, StreamBody};
use hyper::body::Frame;
use hyper::header::{AUTHORIZATION, CONTENT_TYPE};
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Method, Request, Response, StatusCode};
use hyper_util::rt::TokioIo;
use rouse_agent::control::{
    AgentPreparer, ConfigManager, ConfigManagerOptions, ControlReporter, DiskBundleCache,
    HttpBundleFetcher, HttpControlReporter, HttpManifestSource, HttpTransportConfig,
    ManifestSource,
};
use rouse_agent::telemetry::Telemetry;
use rouse_agent::{BundleFetcher, ConfigError};
use rouse_core::{
    ApplyReport, ApplyState, BundleHash, BundleManifest, Compression, DesiredManifest, Generation,
    PoolConfig, ReplicaConfig, RouteSnapshot, RuntimeSnapshot, SchemaSnapshot, ShardPolicy,
    SnapshotStore, StreamRoute,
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

struct MockControl {
    bundles: HashMap<String, Vec<u8>>,
    oversized_hash: BundleHash,
    tampered_hash: BundleHash,
    desired: Mutex<Option<DesiredManifest>>,
    desired_override: Option<Vec<u8>>,
    reports: Mutex<Vec<ApplyReport>>,
    agent_ids: Mutex<Vec<String>>,
    heartbeats: Mutex<Vec<String>>,
    drop_activated: AtomicUsize,
    oversized_chunks_polled: AtomicUsize,
}

impl MockControl {
    fn new(bundles: HashMap<String, Vec<u8>>) -> Self {
        Self {
            bundles,
            oversized_hash: BundleHash::compute(b"oversized"),
            tampered_hash: BundleHash::compute(b"tampered"),
            desired: Mutex::new(None),
            desired_override: None,
            reports: Mutex::new(Vec::new()),
            agent_ids: Mutex::new(Vec::new()),
            heartbeats: Mutex::new(Vec::new()),
            drop_activated: AtomicUsize::new(0),
            oversized_chunks_polled: AtomicUsize::new(0),
        }
    }

    #[allow(deprecated)] // `AtomicUsize::try_update` стабилен только с Rust 1.95 (MSRV workspace — 1.88).
    fn take_drop_activated(&self) -> bool {
        self.drop_activated
            .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1))
            .is_ok()
    }
}

async fn start_mock_control(state: Arc<MockControl>) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                break;
            };
            let state = Arc::clone(&state);
            tokio::spawn(async move {
                let service = service_fn(move |req: Request<hyper::body::Incoming>| {
                    let state = Arc::clone(&state);
                    async move {
                        type BoxResponse =
                            Response<http_body_util::combinators::BoxBody<Bytes, std::io::Error>>;
                        fn full(status: StatusCode, bytes: Bytes) -> BoxResponse {
                            Response::builder()
                                .status(status)
                                .body(Full::new(bytes).map_err(|never| match never {}).boxed())
                                .unwrap()
                        }
                        let authed = req
                            .headers()
                            .get(AUTHORIZATION)
                            .and_then(|v| v.to_str().ok())
                            == Some("Bearer secret-token");
                        if !authed {
                            return Ok::<_, Infallible>(full(
                                StatusCode::UNAUTHORIZED,
                                Bytes::new(),
                            ));
                        }
                        let path = req.uri().path().to_owned();
                        let response = if req.method() == Method::GET
                            && path == format!("/v1/bundles/{}", state.oversized_hash)
                        {
                            let polled = Arc::clone(&state);
                            let chunks = futures_util::stream::unfold(0usize, move |idx| {
                                let polled = Arc::clone(&polled);
                                async move {
                                    if idx >= 64 {
                                        return None;
                                    }
                                    polled
                                        .oversized_chunks_polled
                                        .fetch_add(1, Ordering::Relaxed);
                                    let frame = Frame::data(Bytes::from(vec![b'x'; 64 << 10]));
                                    Some((Ok::<_, std::io::Error>(frame), idx + 1))
                                }
                            });
                            Response::builder()
                                .status(StatusCode::OK)
                                .body(BodyExt::boxed(StreamBody::new(chunks)))
                                .unwrap()
                        } else if req.method() == Method::GET
                            && path == format!("/v1/bundles/{}", state.tampered_hash)
                        {
                            full(StatusCode::OK, Bytes::from_static(b"tampered-body"))
                        } else if req.method() == Method::GET && path.starts_with("/v1/bundles/") {
                            let hash = path.trim_start_matches("/v1/bundles/");
                            match state.bundles.get(hash) {
                                Some(bytes) => full(StatusCode::OK, Bytes::from(bytes.clone())),
                                None => full(StatusCode::NOT_FOUND, Bytes::new()),
                            }
                        } else if req.method() == Method::GET
                            && path == "/v1/cohorts/canary/desired"
                        {
                            if let Some(query) = req.uri().query() {
                                for pair in query.split('&') {
                                    if let Some(val) = pair.strip_prefix("agent_id=") {
                                        state.agent_ids.lock().unwrap().push(val.to_owned());
                                    }
                                }
                            }
                            if let Some(override_body) = &state.desired_override {
                                Response::builder()
                                    .status(StatusCode::OK)
                                    .header(CONTENT_TYPE, "application/json")
                                    .body(
                                        Full::new(Bytes::from(override_body.clone()))
                                            .map_err(|never| match never {})
                                            .boxed(),
                                    )
                                    .unwrap()
                            } else if let Some(desired) = state.desired.lock().unwrap().clone() {
                                let tag = format!(
                                    "\"{}:{}:{}\"",
                                    desired.manifest.generation.0,
                                    desired.manifest.bundle_hash,
                                    desired.expected_active_hash
                                );
                                if req
                                    .headers()
                                    .get("if-none-match")
                                    .and_then(|v| v.to_str().ok())
                                    == Some(tag.as_str())
                                {
                                    Response::builder()
                                        .status(StatusCode::NOT_MODIFIED)
                                        .header("etag", &tag)
                                        .header("retry-after", "0")
                                        .body(
                                            Full::new(Bytes::new())
                                                .map_err(|never| match never {})
                                                .boxed(),
                                        )
                                        .unwrap()
                                } else {
                                    Response::builder()
                                        .status(StatusCode::OK)
                                        .header("etag", &tag)
                                        .header(CONTENT_TYPE, "application/json")
                                        .body(
                                            Full::new(Bytes::from(
                                                serde_json::to_vec(&desired).unwrap(),
                                            ))
                                            .map_err(|never| match never {})
                                            .boxed(),
                                        )
                                        .unwrap()
                                }
                            } else {
                                full(StatusCode::NOT_FOUND, Bytes::new())
                            }
                        } else if req.method() == Method::POST && path == "/v1/agents/heartbeat" {
                            let bytes = req.into_body().collect().await.unwrap().to_bytes();
                            let hb: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
                            state
                                .heartbeats
                                .lock()
                                .unwrap()
                                .push(hb["agent_id"].as_str().unwrap().to_owned());
                            full(StatusCode::OK, Bytes::from_static(b"{\"accepted\":true}"))
                        } else if req.method() == Method::POST && path == "/v1/reports" {
                            let bytes = req.into_body().collect().await.unwrap().to_bytes();
                            let report: ApplyReport = serde_json::from_slice(&bytes).unwrap();
                            assert!(report.validate().is_ok());
                            if report.state == ApplyState::Activated && state.take_drop_activated()
                            {
                                full(
                                    StatusCode::SERVICE_UNAVAILABLE,
                                    Bytes::from_static(b"transient control outage"),
                                )
                            } else {
                                state.reports.lock().unwrap().push(report);
                                full(StatusCode::ACCEPTED, Bytes::new())
                            }
                        } else {
                            full(StatusCode::NOT_FOUND, Bytes::new())
                        };
                        Ok::<_, Infallible>(response)
                    }
                });
                let _ = http1::Builder::new()
                    .serve_connection(TokioIo::new(stream), service)
                    .await;
            });
        }
    });
    format!("http://{addr}")
}

#[tokio::test]
async fn fetcher_aborts_oversized_chunked_stream_and_verifies_blake3() {
    let snap = bundle(1);
    let bytes = snap.canonical_bytes().unwrap();
    let state = Arc::new(MockControl::new(HashMap::from([(
        snap.bundle_hash.to_hex(),
        bytes.clone(),
    )])));
    let base_url = start_mock_control(Arc::clone(&state)).await;
    let fetcher = HttpBundleFetcher::new(HttpTransportConfig {
        base_url,
        agent_id: "agent-1".into(),
        bearer_token: Some("secret-token".into()),
        request_timeout: Duration::from_secs(5),
        poll_interval: Duration::from_millis(20),
    })
    .unwrap();

    let fetched = fetcher.fetch(snap.bundle_hash, 1 << 20).await.unwrap();
    assert_eq!(&fetched[..], &bytes[..]);

    // Стрим из 64 чанков по 64 KiB: клиент обязан прерваться после первых чанков (>64 KiB),
    // а не буферизовать все 4 MiB через Response::bytes().
    let err = fetcher
        .fetch(state.oversized_hash, 64 << 10)
        .await
        .unwrap_err();
    // Прерывание происходит на втором 64 KiB чанке, а не после буферизации всех 4 MiB.
    assert!(
        matches!(
            err,
            ConfigError::BundleTooLarge { actual, limit }
                if limit == 65_536 && (65_537..=(128 * 1024)).contains(&actual)
        ),
        "unexpected error: {err:?}"
    );
    let _ = state.oversized_chunks_polled.load(Ordering::Relaxed);

    let err = fetcher
        .fetch(state.tampered_hash, 1 << 20)
        .await
        .unwrap_err();
    assert!(matches!(err, ConfigError::HashMismatch { .. }));

    let err = fetcher
        .fetch(BundleHash::compute(b"missing"), 1 << 20)
        .await
        .unwrap_err();
    assert!(matches!(err, ConfigError::ControlTransport(_)));
}

#[tokio::test]
async fn watch_and_reporter_drive_config_manager_activation() {
    let snap = bundle(1);
    let bytes = snap.canonical_bytes().unwrap();
    let desired = DesiredManifest {
        manifest: BundleManifest {
            generation: snap.generation,
            bundle_hash: snap.bundle_hash,
            previous_known_good: None,
            target_cohorts: vec!["canary".into()],
            created_at_unix_ms: snap.created_at_unix_ms,
        },
        expected_active_hash: BundleHash::ZERO,
    };
    let mut mock = MockControl::new(HashMap::from([(snap.bundle_hash.to_hex(), bytes)]));
    mock.desired = Mutex::new(Some(desired));
    let state = Arc::new(mock);
    let base_url = start_mock_control(Arc::clone(&state)).await;
    let transport = HttpTransportConfig {
        base_url: base_url.clone(),
        agent_id: "agent-1".into(),
        bearer_token: Some("secret-token".into()),
        request_timeout: Duration::from_secs(5),
        poll_interval: Duration::from_millis(20),
    };
    let reporter = HttpControlReporter::new(transport.clone()).unwrap();
    reporter.heartbeat("agent-1", "canary").await.unwrap();
    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(SnapshotStore::default());
    let manager = ConfigManager::new(
        Arc::clone(&store),
        DiskBundleCache::open(dir.path()).unwrap(),
        AgentPreparer,
        Telemetry::new(),
        ConfigManagerOptions::default(),
    )
    .with_fetcher(HttpBundleFetcher::new(transport.clone()).unwrap())
    .with_reporter(HttpControlReporter::new(transport.clone()).unwrap());
    let cancel = CancellationToken::new();
    let (handle, _task) = manager.spawn(cancel.child_token());
    let source = HttpManifestSource::new(transport, "canary").unwrap();
    let mut watch = source.watch(cancel.child_token()).await.unwrap();
    let desired = watch.next().await.unwrap().unwrap();
    let report = handle.apply(desired).await.unwrap();
    assert_eq!(report.state, ApplyState::Activated);

    // Повторный long-poll с If-None-Match получает 304 и не шлёт дубликат.
    tokio::select! {
        _ = tokio::time::sleep(Duration::from_millis(100)) => {}
        item = watch.next() => panic!("неожиданный повторный манифест: {item:?}"),
    }
    // Отчёты отправляет фоновый воркер с джиттером `Activated` до 500 мс: дожидаемся их до отмены.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    while state.reports.lock().unwrap().len() < 3 {
        assert!(
            tokio::time::Instant::now() < deadline,
            "отчёты Downloaded/Validated/Activated не доставлены за 3 секунды"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    cancel.cancel();
    let reports = state.reports.lock().unwrap();
    assert_eq!(
        reports.iter().map(|r| r.state).collect::<Vec<_>>(),
        vec![
            ApplyState::Downloaded,
            ApplyState::Validated,
            ApplyState::Activated
        ]
    );
    assert!(
        reports
            .iter()
            .all(|r| r.agent_id == "local-agent" && r.cohort == "local")
    );
    assert!(
        state
            .agent_ids
            .lock()
            .unwrap()
            .contains(&"agent-1".to_owned())
    );
    assert_eq!(state.heartbeats.lock().unwrap().as_slice(), &["agent-1"]);
}

#[tokio::test]
async fn etag_change_on_expected_active_hash_triggers_new_apply() {
    let active = bundle(2);
    let target = bundle(3);
    let bytes = target.canonical_bytes().unwrap();
    let wrong_hash = BundleHash::compute(b"unexpected-active");
    let mut desired = DesiredManifest {
        manifest: BundleManifest {
            generation: target.generation,
            bundle_hash: target.bundle_hash,
            previous_known_good: Some(active.bundle_hash),
            target_cohorts: vec!["canary".into()],
            created_at_unix_ms: target.created_at_unix_ms,
        },
        expected_active_hash: wrong_hash,
    };
    let mut mock = MockControl::new(HashMap::from([(target.bundle_hash.to_hex(), bytes)]));
    mock.desired = Mutex::new(Some(desired.clone()));
    let state = Arc::new(mock);
    let base_url = start_mock_control(Arc::clone(&state)).await;
    let transport = HttpTransportConfig {
        base_url: base_url.clone(),
        agent_id: "agent-1".into(),
        bearer_token: Some("secret-token".into()),
        request_timeout: Duration::from_secs(5),
        poll_interval: Duration::from_millis(20),
    };
    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(SnapshotStore::default());
    let manager = ConfigManager::new(
        Arc::clone(&store),
        DiskBundleCache::open(dir.path()).unwrap(),
        AgentPreparer,
        Telemetry::new(),
        ConfigManagerOptions::default(),
    )
    .with_fetcher(HttpBundleFetcher::new(transport.clone()).unwrap());
    let cancel = CancellationToken::new();
    let (handle, _task) = manager.spawn(cancel.child_token());
    handle.apply_local(active.clone()).await.unwrap();

    let source = HttpManifestSource::new(transport, "canary").unwrap();
    let mut watch = source.watch(cancel.child_token()).await.unwrap();
    let first = tokio::time::timeout(Duration::from_secs(2), watch.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let report = handle.apply(first).await.unwrap();
    assert_eq!(report.state, ApplyState::Error);
    assert_eq!(handle.load().bundle_hash, active.bundle_hash);

    // Сервер исправляет fencing hash без изменения поколения и хеша бандла → новый ETag, HTTP 200.
    desired.expected_active_hash = active.bundle_hash;
    *state.desired.lock().unwrap() = Some(desired.clone());
    let updated = tokio::time::timeout(Duration::from_secs(2), watch.next())
        .await
        .expect("обновлённый expected_active_hash должен пройти через новый ETag")
        .unwrap()
        .unwrap();
    assert_eq!(updated.expected_active_hash, active.bundle_hash);
    let report = handle.apply(updated).await.unwrap();
    assert_eq!(report.state, ApplyState::Activated);
    assert_eq!(handle.load().bundle_hash, target.bundle_hash);

    // Control подставил активный hash агента в персональный desired при том же gen/hash:
    // повторный apply обязан вернуть идемпотентный Activated, а не NonMonotonicGeneration.
    desired.expected_active_hash = target.bundle_hash;
    let repeat = handle.apply(desired).await.unwrap();
    assert_eq!(repeat.state, ApplyState::Activated);
    cancel.cancel();
}

#[tokio::test]
async fn plaintext_non_loopback_and_oversized_desired_response_are_rejected() {
    for bad_url in [
        "http://10.0.0.5:13382",
        "http://control.internal",
        "http://user:pw@192.168.1.10:8080",
    ] {
        let err = match HttpBundleFetcher::new(HttpTransportConfig {
            base_url: bad_url.to_owned(),
            agent_id: "agent-1".into(),
            bearer_token: Some("secret-token".into()),
            request_timeout: Duration::from_secs(1),
            poll_interval: Duration::from_millis(20),
        }) {
            Ok(_) => panic!("не-loopback plaintext {bad_url} должен быть запрещён"),
            Err(err) => err,
        };
        assert!(err.to_string().contains("не-loopback"), "{err}");
    }
    for ok_url in [
        "http://127.0.0.1:13382",
        "http://localhost:13382",
        "http://[::1]:13382",
    ] {
        assert!(
            HttpBundleFetcher::new(HttpTransportConfig {
                base_url: ok_url.to_owned(),
                agent_id: "agent-1".into(),
                bearer_token: None,
                request_timeout: Duration::from_secs(1),
                poll_interval: Duration::from_millis(20),
            })
            .is_ok(),
            "loopback {ok_url} должен быть разрешён"
        );
    }

    // Негабаритный JSON манифест обрывается по лимиту без буферизации всего ответа.
    let mut mock = MockControl::new(HashMap::new());
    mock.desired_override = Some(vec![b' '; (512 * 1024) + 1]);
    let state = Arc::new(mock);
    let base_url = start_mock_control(state).await;
    let source = HttpManifestSource::new(
        HttpTransportConfig {
            base_url,
            agent_id: "agent-1".into(),
            bearer_token: Some("secret-token".into()),
            request_timeout: Duration::from_secs(2),
            poll_interval: Duration::from_millis(20),
        },
        "canary",
    )
    .unwrap();
    let cancel = CancellationToken::new();
    let mut watch = source.watch(cancel.clone()).await.unwrap();
    let item = tokio::time::timeout(Duration::from_secs(2), watch.next())
        .await
        .expect("watch должен ответить с ошибкой лимита")
        .unwrap()
        .unwrap_err();
    assert!(item.to_string().contains("превышает лимит"), "{item}");
    cancel.cancel();
}

#[tokio::test]
async fn activated_ack_retries_after_outage_and_replays_after_restart() {
    let snap = bundle(1);
    let bytes = snap.canonical_bytes().unwrap();
    let desired = DesiredManifest {
        manifest: BundleManifest {
            generation: snap.generation,
            bundle_hash: snap.bundle_hash,
            previous_known_good: None,
            target_cohorts: vec!["canary".into()],
            created_at_unix_ms: snap.created_at_unix_ms,
        },
        expected_active_hash: BundleHash::ZERO,
    };
    let mut mock = MockControl::new(HashMap::from([(snap.bundle_hash.to_hex(), bytes)]));
    mock.desired = Mutex::new(Some(desired.clone()));
    // Первые две попытки Activated отклоняются 503 — ACK обязан дойти повтором без повторного манифеста.
    mock.drop_activated.store(2, Ordering::SeqCst);
    let state = Arc::new(mock);
    let base_url = start_mock_control(Arc::clone(&state)).await;
    let transport = HttpTransportConfig {
        base_url,
        agent_id: "agent-1".into(),
        bearer_token: Some("secret-token".into()),
        request_timeout: Duration::from_secs(2),
        poll_interval: Duration::from_millis(20),
    };
    let dir = tempfile::tempdir().unwrap();
    let cancel = CancellationToken::new();
    let manager = ConfigManager::new(
        Arc::new(SnapshotStore::default()),
        DiskBundleCache::open(dir.path()).unwrap(),
        AgentPreparer,
        Telemetry::new(),
        ConfigManagerOptions::default(),
    )
    .with_fetcher(HttpBundleFetcher::new(transport.clone()).unwrap())
    .with_reporter(HttpControlReporter::new(transport.clone()).unwrap());
    let (handle, task) = manager.spawn(cancel.child_token());
    let report = handle.apply(desired).await.unwrap();
    assert_eq!(report.state, ApplyState::Activated);

    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            if state
                .reports
                .lock()
                .unwrap()
                .iter()
                .any(|r| r.state == ApplyState::Activated)
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("ACK должен быть доставлен повтором после временного отказа Control");
    cancel.cancel();
    task.await.unwrap();

    // Повторный запуск: Control временно недоступен для Activated, а recovery обязан
    // поставить отчёт в очередь и доставить его без ожидания нового манифеста.
    state.reports.lock().unwrap().clear();
    state.drop_activated.store(1, Ordering::SeqCst);
    let mut restarted = ConfigManager::new(
        Arc::new(SnapshotStore::default()),
        DiskBundleCache::open(dir.path()).unwrap(),
        AgentPreparer,
        Telemetry::new(),
        ConfigManagerOptions::default(),
    )
    .with_reporter(HttpControlReporter::new(transport).unwrap());
    let recovered = restarted.recover().await.unwrap().unwrap();
    assert_eq!(recovered.generation, Generation(1));
    let cancel2 = CancellationToken::new();
    let (_handle2, task2) = restarted.spawn(cancel2.child_token());
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            if state
                .reports
                .lock()
                .unwrap()
                .iter()
                .any(|r| r.state == ApplyState::Activated && r.generation == Generation(1))
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("после restart Control обязан получить повторный Activated ACK из recovery");
    cancel2.cancel();
    task2.await.unwrap();
}

#[tokio::test]
async fn http_reporter_uses_batch_endpoint_and_falls_back_on_404() {
    for batch_supported in [true, false] {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let batch_calls = Arc::new(AtomicUsize::new(0));
        let single_reports = Arc::new(Mutex::new(Vec::new()));
        let server_state = (Arc::clone(&batch_calls), Arc::clone(&single_reports));
        let server = tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    break;
                };
                let (batch_calls, single_reports) =
                    (Arc::clone(&server_state.0), Arc::clone(&server_state.1));
                tokio::spawn(async move {
                    let service = service_fn(move |mut req: Request<hyper::body::Incoming>| {
                        let batch_calls = Arc::clone(&batch_calls);
                        let single_reports = Arc::clone(&single_reports);
                        async move {
                            let path = req.uri().path().to_owned();
                            let body = req.body_mut().collect().await.unwrap().to_bytes();
                            if req.method() == Method::POST && path == "/v1/reports/batch" {
                                batch_calls.fetch_add(1, Ordering::SeqCst);
                                if !batch_supported {
                                    return Ok::<_, Infallible>(
                                        Response::builder()
                                            .status(StatusCode::NOT_FOUND)
                                            .body(
                                                Full::new(Bytes::new())
                                                    .map_err(|never| match never {})
                                                    .boxed(),
                                            )
                                            .unwrap(),
                                    );
                                }
                                let parsed: serde_json::Value =
                                    serde_json::from_slice(&body).unwrap();
                                let accepted = parsed["reports"].as_array().unwrap().len();
                                return Ok::<_, Infallible>(
                                    Response::builder()
                                        .status(StatusCode::OK)
                                        .header(CONTENT_TYPE, "application/json")
                                        .body(
                                            Full::new(Bytes::from(
                                                serde_json::json!({"accepted": accepted})
                                                    .to_string(),
                                            ))
                                            .map_err(|never| match never {})
                                            .boxed(),
                                        )
                                        .unwrap(),
                                );
                            }
                            if req.method() == Method::POST && path == "/v1/reports" {
                                let report: ApplyReport = serde_json::from_slice(&body).unwrap();
                                single_reports.lock().unwrap().push(report);
                                return Ok::<_, Infallible>(
                                    Response::builder()
                                        .status(StatusCode::ACCEPTED)
                                        .body(
                                            Full::new(Bytes::new())
                                                .map_err(|never| match never {})
                                                .boxed(),
                                        )
                                        .unwrap(),
                                );
                            }
                            Ok::<_, Infallible>(
                                Response::builder()
                                    .status(StatusCode::NOT_FOUND)
                                    .body(
                                        Full::new(Bytes::new())
                                            .map_err(|never| match never {})
                                            .boxed(),
                                    )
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

        let hash = bundle(1).bundle_hash;
        let reports: Vec<ApplyReport> = [ApplyState::Downloaded, ApplyState::Validated]
            .into_iter()
            .map(|state| ApplyReport {
                agent_id: "agent-1".into(),
                cohort: "canary".into(),
                generation: Generation(1),
                bundle_hash: hash,
                state,
                active_generation: Generation(1),
                active_hash: hash,
                detail: None,
                observed_at_unix_ms: 1_000,
            })
            .collect();
        let reporter = HttpControlReporter::new(HttpTransportConfig {
            base_url: format!("http://{addr}"),
            agent_id: "agent-1".into(),
            bearer_token: Some("secret-token".into()),
            request_timeout: Duration::from_secs(2),
            poll_interval: Duration::from_millis(20),
        })
        .unwrap();
        reporter.report_batch(reports).await.unwrap();
        assert_eq!(batch_calls.load(Ordering::SeqCst), 1);
        assert_eq!(
            single_reports.lock().unwrap().len(),
            if batch_supported { 0 } else { 2 }
        );
        server.abort();
    }
}
