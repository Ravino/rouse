//! Блок 4: раздельные учётки ClickHouse на Edge (`insert_*` / `kill_*` / `default_*`),
//! отсутствие пароля в URL и ограниченная очередь admission HTTP reverse-proxy
//! (ожидание слота, таймаут, полная очередь, `max_queued_requests = 0`, отмена и без склейки).

#![forbid(unsafe_code)]

use std::convert::Infallible;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use base64::Engine;
use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper::header::{AUTHORIZATION, RETRY_AFTER};
use hyper::service::service_fn;
use hyper::{Request, Response, StatusCode};
use hyper_util::rt::TokioIo;
use rouse_core::{
    AckStatus, BatchId, BatchMetadata, BundleHash, Compression, Generation, PayloadFormat,
    RouteTarget, SchemaId,
};
use rouse_edge::upstream::{StreamQuery, UpstreamClient};
use rouse_edge::{EdgeConfig, EdgeServer, EdgeServerHandle};
use tokio::net::TcpListener;
use tokio::sync::{Mutex as AsyncMutex, mpsc};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

#[derive(Debug, Clone)]
struct RecordedRequest {
    query_string: String,
    query: String,
    auth: Option<String>,
    body: Bytes,
    is_kill: bool,
}

struct MockState {
    requests: Mutex<Vec<RecordedRequest>>,
    active: AtomicUsize,
    max_active: AtomicUsize,
    hold: AtomicBool,
    release_tx: mpsc::UnboundedSender<()>,
    release_rx: AsyncMutex<mpsc::UnboundedReceiver<()>>,
    notify: tokio::sync::Notify,
    cancel: CancellationToken,
}

struct MockCh {
    url: String,
    state: Arc<MockState>,
    cancel: CancellationToken,
    task: JoinHandle<()>,
}

impl MockCh {
    async fn start(hold: bool) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (release_tx, release_rx) = mpsc::unbounded_channel();
        let cancel = CancellationToken::new();
        let state = Arc::new(MockState {
            requests: Mutex::new(Vec::new()),
            active: AtomicUsize::new(0),
            max_active: AtomicUsize::new(0),
            hold: AtomicBool::new(hold),
            release_tx,
            release_rx: AsyncMutex::new(release_rx),
            notify: tokio::sync::Notify::new(),
            cancel: cancel.child_token(),
        });
        let st = Arc::clone(&state);
        let child = cancel.child_token();
        let task = tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = child.cancelled() => break,
                    accepted = listener.accept() => {
                        let Ok((stream, _)) = accepted else { continue };
                        let st = Arc::clone(&st);
                        tokio::spawn(async move {
                            let svc = service_fn(move |req: Request<Incoming>| {
                                let st = Arc::clone(&st);
                                async move { handle_mock(req, st).await }
                            });
                            let _ = hyper::server::conn::http1::Builder::new()
                                .serve_connection(TokioIo::new(stream), svc)
                                .await;
                        });
                    }
                }
            }
        });
        Self {
            url: format!("http://{addr}"),
            state,
            cancel,
            task,
        }
    }

    async fn wait_until<F>(&self, desc: &str, pred: F)
    where
        F: Fn(&MockState, &[RecordedRequest]) -> bool,
    {
        tokio::time::timeout(Duration::from_secs(3), async {
            loop {
                {
                    let reqs = self.state.requests.lock().unwrap();
                    if pred(&self.state, &reqs) {
                        return;
                    }
                }
                self.state.notify.notified().await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("таймаут ожидания mock CH: {desc}"));
    }

    fn release(&self, n: usize) {
        for _ in 0..n {
            let _ = self.state.release_tx.send(());
        }
    }

    fn data_requests(&self) -> Vec<RecordedRequest> {
        self.state
            .requests
            .lock()
            .unwrap()
            .iter()
            .filter(|r| !r.is_kill)
            .cloned()
            .collect()
    }

    async fn shutdown(self) {
        self.cancel.cancel();
        let _ = tokio::time::timeout(Duration::from_secs(3), self.task).await;
    }
}

async fn handle_mock(
    req: Request<Incoming>,
    st: Arc<MockState>,
) -> Result<Response<Full<Bytes>>, Infallible> {
    let (parts, body) = req.into_parts();
    let body_bytes = body
        .collect()
        .await
        .map(|b| b.to_bytes())
        .unwrap_or_default();
    let query_string = parts.uri.query().unwrap_or("").to_owned();
    let mut query = String::new();
    if let Ok(url) = reqwest::Url::parse(&format!("http://mock.invalid/?{query_string}")) {
        for (k, v) in url.query_pairs() {
            if k == "query" {
                query = v.into_owned();
                break;
            }
        }
    }
    let is_kill = query
        .trim_start()
        .to_ascii_uppercase()
        .starts_with("KILL QUERY");
    let auth = parts
        .headers
        .get(AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .map(str::to_owned);
    st.requests.lock().unwrap().push(RecordedRequest {
        query_string,
        query,
        auth,
        body: body_bytes,
        is_kill,
    });
    st.notify.notify_one();

    if is_kill || !st.hold.load(Ordering::SeqCst) {
        return Ok(Response::new(Full::new(Bytes::from_static(b"ok"))));
    }

    let now_active = st.active.fetch_add(1, Ordering::SeqCst) + 1;
    st.max_active.fetch_max(now_active, Ordering::SeqCst);
    st.notify.notify_one();
    let _ = tokio::time::timeout(Duration::from_secs(15), async {
        let mut rx = st.release_rx.lock().await;
        tokio::select! {
            _ = st.cancel.cancelled() => {},
            _ = rx.recv() => {},
        }
    })
    .await;
    st.active.fetch_sub(1, Ordering::SeqCst);
    st.notify.notify_one();
    Ok(Response::new(Full::new(Bytes::from_static(b"ok"))))
}

struct RunningEdge {
    cancel: CancellationToken,
    task: JoinHandle<()>,
    handle: EdgeServerHandle,
}

impl RunningEdge {
    async fn start(cfg: EdgeConfig) -> Self {
        let mut cfg = cfg;
        cfg.listen = "127.0.0.1:0".parse().unwrap();
        cfg.listen_meow = None;
        let server = EdgeServer::bind(cfg).await.unwrap();
        let handle = server.handle();
        let cancel = CancellationToken::new();
        let child = cancel.child_token();
        let task = tokio::spawn(async move {
            let _ = server.run(child).await;
        });
        Self {
            cancel,
            task,
            handle,
        }
    }

    async fn shutdown(self) {
        self.cancel.cancel();
        let _ = tokio::time::timeout(Duration::from_secs(3), self.task).await;
    }
}

fn sample_meta() -> Box<BatchMetadata> {
    Box::new(BatchMetadata {
        batch_id: BatchId::new(),
        bundle_hash: BundleHash::ZERO,
        schema_id: SchemaId(1),
        schema_generation: Generation::INITIAL,
        route_generation: Generation::INITIAL,
        stream: "db.events".to_owned(),
        target: RouteTarget::DefaultPool,
        format: PayloadFormat::RowBinary,
        compression: Compression::None,
        row_count: 1,
        uncompressed_bytes: 16,
        created_at_unix_ms: 1,
        pinned_route: None,
    })
}

async fn run_stream_query(client: &Arc<UpstreamClient>, sql: &str, body: &[u8]) -> AckStatus {
    client
        .execute_stream_query(
            StreamQuery {
                metadata: sample_meta(),
                payload: Bytes::copy_from_slice(body),
                sql_query: sql.to_owned(),
                query_params: vec![("custom_param".to_owned(), "yes".to_owned())],
            },
            "rouse-edge-auth-qid",
            None,
            CancellationToken::new(),
            None,
        )
        .await
        .status
}

fn basic_expected(user: &str, pass: &str) -> String {
    format!(
        "Basic {}",
        base64::engine::general_purpose::STANDARD.encode(format!("{user}:{pass}"))
    )
}

// ---------------------------------------------------------------------------
// Часть 2: раздельные учётные данные ClickHouse
// ---------------------------------------------------------------------------

#[tokio::test]
async fn auth_stream_uses_insert_and_kill_uses_kill_user_without_password_in_url() {
    let mock = MockCh::start(false).await;
    let mut cfg = EdgeConfig::default_with_upstream(&mock.url);
    cfg.upstream_username = "defuser".into();
    cfg.upstream_password = "defpass".into();
    cfg.insert_username = Some("writer".into());
    cfg.insert_password = "w-pass-123".into();
    cfg.kill_username = Some("killer".into());
    cfg.kill_password = "k-pass-456".into();
    let client = UpstreamClient::new(&cfg).unwrap();

    // Не-INSERT SQL тоже передаётся как есть — Edge не строит и не проверяет SQL.
    assert_eq!(
        run_stream_query(&client, "SELECT 42 + 1", b"stream-payload").await,
        AckStatus::Delivered
    );
    client.kill_query("rouse-edge-k-direct").await;
    client.spawn_kill_query("rouse-edge-k-spawn".into());
    mock.wait_until("1 стрим-запрос и 2 KILL", |_, rs| rs.len() == 3)
        .await;

    let data = mock.data_requests();
    assert_eq!(data.len(), 1);
    assert_eq!(data[0].query, "SELECT 42 + 1");
    assert_eq!(data[0].body, Bytes::from_static(b"stream-payload"));
    assert_eq!(
        data[0].auth.as_deref(),
        Some(basic_expected("writer", "w-pass-123").as_str())
    );
    assert!(data[0].query_string.contains("custom_param=yes"));
    assert!(data[0].query_string.contains("wait_end_of_query=1"));

    for req in mock.state.requests.lock().unwrap().iter() {
        for secret in ["w-pass-123", "k-pass-456", "defpass"] {
            assert!(
                !req.query_string.contains(secret),
                "пароль попал в URL query: {}",
                req.query_string
            );
        }
        assert!(!req.query_string.contains("password="));
        if req.is_kill {
            assert_eq!(
                req.auth.as_deref(),
                Some(basic_expected("killer", "k-pass-456").as_str()),
                "KILL обязан идти под kill_username"
            );
            assert!(
                req.query
                    .starts_with("KILL QUERY WHERE query_id = 'rouse-edge-k-")
            );
        }
    }
    mock.shutdown().await;
}

#[tokio::test]
async fn auth_kill_falls_back_to_insert_user_when_kill_unset_or_empty() {
    let mock = MockCh::start(false).await;
    for kill_user in [None, Some("".to_owned()), Some("   ".to_owned())] {
        let mut cfg = EdgeConfig::default_with_upstream(&mock.url);
        cfg.upstream_username = "defuser".into();
        cfg.upstream_password = "defpass".into();
        cfg.insert_username = Some("writer".into());
        cfg.insert_password = "w-pass-123".into();
        cfg.kill_username = kill_user;
        cfg.kill_password = "unused-kill-pass".into();
        let client = UpstreamClient::new(&cfg).unwrap();
        let before_kills = mock
            .state
            .requests
            .lock()
            .unwrap()
            .iter()
            .filter(|r| r.is_kill)
            .count();

        assert_eq!(
            run_stream_query(&client, "INSERT INTO t VALUES (1)", b"1").await,
            AckStatus::Delivered
        );
        client.kill_query("rouse-edge-fb-direct").await;
        client.spawn_kill_query("rouse-edge-fb-spawn".into());
        mock.wait_until("2 KILL после стрима", |_, rs| {
            rs.iter().filter(|r| r.is_kill).count() >= before_kills + 2
        })
        .await;

        let reqs = mock.state.requests.lock().unwrap();
        let expected = basic_expected("writer", "w-pass-123");
        for r in reqs.iter().filter(|r| r.is_kill).skip(before_kills) {
            assert_eq!(
                r.auth.as_deref(),
                Some(expected.as_str()),
                "kill без kill_username обязан использовать insert_auth"
            );
        }
        drop(reqs);
    }
    mock.shutdown().await;
}

#[tokio::test]
async fn auth_insert_and_kill_fall_back_to_default_or_no_auth() {
    // Случай A: ни insert, ни kill не заданы -> default_auth на обоих путях.
    let mock = MockCh::start(false).await;
    let mut cfg = EdgeConfig::default_with_upstream(&mock.url);
    cfg.upstream_username = "defuser".into();
    cfg.upstream_password = "dp".into();
    let client = UpstreamClient::new(&cfg).unwrap();
    assert_eq!(
        run_stream_query(&client, "SELECT 1", b"").await,
        AckStatus::Delivered
    );
    client.kill_query("rouse-edge-def-1").await;
    client.spawn_kill_query("rouse-edge-def-2".into());
    mock.wait_until("A: 3 запроса", |_, rs| rs.len() == 3).await;
    for r in mock.state.requests.lock().unwrap().iter() {
        assert_eq!(
            r.auth.as_deref(),
            Some(basic_expected("defuser", "dp").as_str())
        );
    }

    // Случай B: insert_username = "" (пустая строка) при заданном upstream -> default_auth.
    let mut cfg_empty = cfg.clone();
    cfg_empty.insert_username = Some(String::new());
    let client_empty = UpstreamClient::new(&cfg_empty).unwrap();
    assert_eq!(
        run_stream_query(&client_empty, "SELECT 1", b"").await,
        AckStatus::Delivered
    );

    // Случай C: upstream_username = "" и новые учётки не заданы -> вообще без Authorization.
    let mut cfg_none = cfg;
    cfg_none.upstream_username = String::new();
    cfg_none.insert_username = Some("".into());
    cfg_none.kill_username = None;
    let client_none = UpstreamClient::new(&cfg_none).unwrap();
    let before = mock.state.requests.lock().unwrap().len();
    assert_eq!(
        run_stream_query(&client_none, "SELECT 1", b"").await,
        AckStatus::Delivered
    );
    client_none.kill_query("rouse-edge-noauth").await;
    client_none.spawn_kill_query("rouse-edge-noauth-spawn".into());
    mock.wait_until("C: ещё 3 запроса", |_, rs| rs.len() >= before + 3)
        .await;
    for r in mock.state.requests.lock().unwrap().iter().skip(before) {
        assert_eq!(r.auth, None, "без учёток Authorization не должен ставиться");
    }
    mock.shutdown().await;
}

#[tokio::test]
async fn proxy_auth_client_credentials_preserved_and_default_only_when_missing() {
    let mock = MockCh::start(false).await;
    let mut cfg = EdgeConfig::default_with_upstream(&mock.url);
    cfg.upstream_username = "defuser".into();
    cfg.upstream_password = "defpass".into();
    cfg.insert_username = Some("writer".into());
    cfg.insert_password = "writer-pass".into();
    let edge = RunningEdge::start(cfg).await;
    let addr = edge.handle.http_addr;
    let client = reqwest::Client::builder()
        .pool_max_idle_per_host(0)
        .build()
        .unwrap();
    let base = format!("http://{addr}/?query=SELECT+1");

    let custom_auth = "Basic Y2xpZW50OnBhc3M=";
    let r1 = client
        .post(&base)
        .header(AUTHORIZATION, custom_auth)
        .body("a")
        .send()
        .await
        .unwrap();
    assert_eq!(r1.status(), StatusCode::OK);

    let r2 = client.post(&base).body("b").send().await.unwrap();
    assert_eq!(r2.status(), StatusCode::OK);

    let r3 = client
        .post(&base)
        .header("x-clickhouse-user", "chuser")
        .header("x-clickhouse-key", "chkey")
        .body("c")
        .send()
        .await
        .unwrap();
    assert_eq!(r3.status(), StatusCode::OK);

    let r4 = client
        .post(format!(
            "http://{addr}/?user=urluser&password=urlpass&query=SELECT+1"
        ))
        .body("d")
        .send()
        .await
        .unwrap();
    assert_eq!(r4.status(), StatusCode::OK);

    let reqs = mock.data_requests();
    assert_eq!(reqs.len(), 4);
    assert_eq!(reqs[0].auth.as_deref(), Some(custom_auth));
    // Для прокси без auth клиента используется default_auth, НЕ insert_auth.
    assert_eq!(
        reqs[1].auth.as_deref(),
        Some(basic_expected("defuser", "defpass").as_str())
    );
    assert_eq!(
        reqs[2].auth, None,
        "x-clickhouse-user/key не перекрываются Basic"
    );
    assert_eq!(
        reqs[3].auth, None,
        "URL user/password не перекрываются Basic"
    );

    edge.shutdown().await;
    mock.shutdown().await;
}

// ---------------------------------------------------------------------------
// Часть 3: очередь и лимиты admission HTTP reverse-proxy
// ---------------------------------------------------------------------------

fn proxy_client() -> reqwest::Client {
    reqwest::Client::builder()
        .pool_max_idle_per_host(0)
        .timeout(Duration::from_secs(8))
        .build()
        .unwrap()
}

fn proxy_url(addr: SocketAddr, sql: &str) -> String {
    let mut url = reqwest::Url::parse(&format!("http://{addr}/")).unwrap();
    url.query_pairs_mut().append_pair("query", sql);
    url.to_string()
}

async fn proxy_inflight(http_addr: SocketAddr) -> i64 {
    let body = reqwest::get(format!("http://{http_addr}/metrics"))
        .await
        .expect("GET /metrics")
        .text()
        .await
        .expect("body /metrics");
    let mut rx = 0i64;
    let mut tx = 0i64;
    for line in body.lines() {
        if !line.starts_with("rouse_edge_messages_total{") {
            continue;
        }
        let value = line
            .rsplit_once(' ')
            .and_then(|(_, v)| v.parse::<i64>().ok())
            .unwrap_or(0);
        if line.contains("transport=\"http\"") && line.contains("direction=\"rx\"") {
            rx = value;
        } else if line.contains("transport=\"http\"") && line.contains("direction=\"tx\"") {
            tx = value;
        }
    }
    rx - tx
}

async fn wait_proxy_inflight(http_addr: SocketAddr, expected: i64) {
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            if proxy_inflight(http_addr).await == expected {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("прокси не вышел на inflight={expected}"));
}

#[tokio::test]
async fn queue_waits_for_free_slot_and_then_succeeds_with_200() {
    let mock = MockCh::start(true).await;
    let mut cfg = EdgeConfig::default_with_upstream(&mock.url);
    cfg.max_concurrent_requests = 1;
    cfg.max_queued_requests = 8;
    cfg.admission_timeout_ms = 2000;
    let edge = RunningEdge::start(cfg).await;
    let addr = edge.handle.http_addr;
    let client = proxy_client();

    let first = tokio::spawn({
        let client = client.clone();
        let url = proxy_url(addr, "SELECT 'first'");
        async move { client.post(url).body("body-first").send().await.unwrap() }
    });
    mock.wait_until("первый запрос активен в CH", |st, _| {
        st.active.load(Ordering::SeqCst) == 1
    })
    .await;
    wait_proxy_inflight(addr, 1).await;

    let second = tokio::spawn({
        let client = client.clone();
        let url = proxy_url(addr, "SELECT 'second'");
        async move { client.post(url).body("body-second").send().await.unwrap() }
    });
    wait_proxy_inflight(addr, 2).await;
    assert!(
        !second.is_finished(),
        "второй запрос должен ждать в очереди"
    );

    // Освобождаем активный слот и снимаем hold, чтобы следующий запрос сразу выполнился в mock CH.
    mock.state.hold.store(false, Ordering::SeqCst);
    mock.release(1);
    let (r1, r2) = tokio::time::timeout(Duration::from_secs(3), async {
        tokio::join!(first, second)
    })
    .await
    .expect("оба запроса завершились после освобождения слота");
    assert_eq!(r1.unwrap().status(), StatusCode::OK);
    assert_eq!(r2.unwrap().status(), StatusCode::OK);

    let data = mock.data_requests();
    assert_eq!(data.len(), 2);
    assert!(
        data.iter()
            .any(|r| r.query == "SELECT 'first'" && r.body == Bytes::from_static(b"body-first"))
    );
    assert!(
        data.iter()
            .any(|r| r.query == "SELECT 'second'" && r.body == Bytes::from_static(b"body-second"))
    );

    edge.shutdown().await;
    mock.shutdown().await;
}

#[tokio::test]
async fn queue_timeout_returns_429_with_retry_after_without_hitting_ch() {
    let mock = MockCh::start(true).await;
    let mut cfg = EdgeConfig::default_with_upstream(&mock.url);
    cfg.max_concurrent_requests = 1;
    cfg.max_queued_requests = 4;
    cfg.admission_timeout_ms = 150;
    cfg.retry_after_secs = 3;
    let edge = RunningEdge::start(cfg).await;
    let addr = edge.handle.http_addr;
    let client = proxy_client();

    let holder = tokio::spawn({
        let client = client.clone();
        let url = proxy_url(addr, "SELECT 'holder'");
        async move { client.post(url).body("hold").send().await.unwrap() }
    });
    mock.wait_until("holder в CH", |st, _| {
        st.active.load(Ordering::SeqCst) == 1
    })
    .await;
    wait_proxy_inflight(addr, 1).await;

    let started = std::time::Instant::now();
    let resp = client
        .post(proxy_url(addr, "SELECT 'timeout'"))
        .body("will-timeout")
        .send()
        .await
        .unwrap();
    let elapsed = started.elapsed();
    assert_eq!(resp.status(), StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(
        resp.headers()
            .get(RETRY_AFTER)
            .and_then(|v| v.to_str().ok()),
        Some("3")
    );
    assert!(
        elapsed >= Duration::from_millis(120),
        "ждал слишком мало: {elapsed:?}"
    );
    assert!(
        elapsed < Duration::from_millis(1000),
        "ждал слишком долго: {elapsed:?}"
    );
    assert_eq!(
        mock.data_requests().len(),
        1,
        "таймаут-запрос не дошёл до CH"
    );
    // Тело ожидающего запроса остаётся недренированным в памяти Edge — ответ отдаётся без буферизации.

    mock.release(1);
    assert_eq!(holder.await.unwrap().status(), StatusCode::OK);
    edge.shutdown().await;
    mock.shutdown().await;
}

#[tokio::test]
async fn full_queue_rejects_instantly_and_keeps_slots_for_queued() {
    let mock = MockCh::start(true).await;
    let mut cfg = EdgeConfig::default_with_upstream(&mock.url);
    cfg.max_concurrent_requests = 1;
    cfg.max_queued_requests = 2;
    cfg.admission_timeout_ms = 5000;
    cfg.retry_after_secs = 1;
    let edge = RunningEdge::start(cfg).await;
    let addr = edge.handle.http_addr;
    let client = proxy_client();

    let holder = tokio::spawn({
        let client = client.clone();
        let url = proxy_url(addr, "SELECT 'h'");
        async move { client.post(url).body("h").send().await.unwrap() }
    });
    mock.wait_until("holder в CH", |st, _| {
        st.active.load(Ordering::SeqCst) == 1
    })
    .await;
    wait_proxy_inflight(addr, 1).await;

    let mut queued = Vec::new();
    for i in 0..2 {
        queued.push(tokio::spawn({
            let client = client.clone();
            let url = proxy_url(addr, &format!("SELECT 'q{i}'"));
            async move {
                client
                    .post(url)
                    .body(format!("qbody{i}"))
                    .send()
                    .await
                    .unwrap()
            }
        }));
    }
    wait_proxy_inflight(addr, 3).await;

    for attempt in 0..2 {
        let started = std::time::Instant::now();
        let resp = client
            .post(proxy_url(addr, &format!("SELECT 'overflow{attempt}'")))
            .body("overflow-body")
            .send()
            .await
            .unwrap();
        let elapsed = started.elapsed();
        assert_eq!(resp.status(), StatusCode::TOO_MANY_REQUESTS);
        assert!(resp.headers().contains_key(RETRY_AFTER));
        assert!(
            elapsed < Duration::from_millis(500),
            "переполнение очереди обязано отдавать 429 мгновенно (<500 мс), фактически {elapsed:?}"
        );
    }
    assert_eq!(wait_proxy_inflight_count(&addr, 3).await, 3);

    mock.release(3);
    assert_eq!(holder.await.unwrap().status(), StatusCode::OK);
    for q in queued {
        assert_eq!(q.await.unwrap().status(), StatusCode::OK);
    }
    let data = mock.data_requests();
    assert_eq!(data.len(), 3, "overflow-запросы не должны доходить до CH");
    assert!(!data.iter().any(|r| r.query.contains("overflow")));

    edge.shutdown().await;
    mock.shutdown().await;
}

async fn wait_proxy_inflight_count(addr: &SocketAddr, expected: i64) -> i64 {
    wait_proxy_inflight(*addr, expected).await;
    proxy_inflight(*addr).await
}

#[tokio::test]
async fn zero_max_queued_or_zero_timeout_rejects_busy_slot_immediately() {
    for (max_queued, timeout_ms) in [(0usize, 5000u64), (16usize, 0u64)] {
        let mock = MockCh::start(true).await;
        let mut cfg = EdgeConfig::default_with_upstream(&mock.url);
        cfg.max_concurrent_requests = 1;
        cfg.max_queued_requests = max_queued;
        cfg.admission_timeout_ms = timeout_ms;
        let edge = RunningEdge::start(cfg).await;
        let addr = edge.handle.http_addr;
        let client = proxy_client();

        let holder = tokio::spawn({
            let client = client.clone();
            let url = proxy_url(addr, "SELECT 'h'");
            async move { client.post(url).body("h").send().await.unwrap() }
        });
        mock.wait_until("holder в CH", |st, _| {
            st.active.load(Ordering::SeqCst) == 1
        })
        .await;
        wait_proxy_inflight(addr, 1).await;

        let started = std::time::Instant::now();
        let resp = client
            .post(proxy_url(addr, "SELECT 'fast-reject'"))
            .body("reject-me")
            .send()
            .await
            .unwrap();
        let elapsed = started.elapsed();
        assert_eq!(resp.status(), StatusCode::TOO_MANY_REQUESTS);
        assert!(resp.headers().contains_key(RETRY_AFTER));
        assert!(
            elapsed < Duration::from_millis(500),
            "ожидание при выключенной очереди: {elapsed:?}"
        );

        mock.state.hold.store(false, Ordering::SeqCst);
        mock.release(1);
        assert_eq!(holder.await.unwrap().status(), StatusCode::OK);

        // Свободный слот берётся мгновенно даже при admission_timeout_ms = 0.
        let after = client
            .post(proxy_url(addr, "SELECT 'after'"))
            .body("after")
            .send()
            .await
            .unwrap();
        assert_eq!(after.status(), StatusCode::OK);

        edge.shutdown().await;
        mock.shutdown().await;
    }
}

#[tokio::test]
async fn cancelled_queued_clients_release_permits_and_bytes_budget() {
    let mock = MockCh::start(true).await;
    let mut cfg = EdgeConfig::default_with_upstream(&mock.url);
    cfg.max_concurrent_requests = 2;
    cfg.max_queued_requests = 16;
    cfg.max_buffer_bytes = 64 * 1024;
    cfg.max_batch_bytes = 64 * 1024;
    cfg.admission_timeout_ms = 400;
    let edge = RunningEdge::start(cfg).await;
    let addr = edge.handle.http_addr;
    let client = proxy_client();

    let mut holders = Vec::new();
    for i in 0..2 {
        holders.push(tokio::spawn({
            let client = client.clone();
            let url = proxy_url(addr, &format!("SELECT 'holder-{i}'"));
            async move {
                client
                    .post(url)
                    .body(vec![b'h'; 16 * 1024])
                    .send()
                    .await
                    .unwrap()
            }
        }));
    }
    mock.wait_until("2 holder активны", |st, _| {
        st.active.load(Ordering::SeqCst) == 2
    })
    .await;
    wait_proxy_inflight(addr, 2).await;

    let mut waiters = Vec::new();
    for i in 0..8 {
        waiters.push(tokio::spawn({
            let client = client.clone();
            let url = proxy_url(addr, &format!("SELECT 'cancel-{i}'"));
            async move {
                client
                    .post(url)
                    .body(vec![b'w'; 16 * 1024])
                    .send()
                    .await
                    .unwrap()
            }
        }));
    }
    wait_proxy_inflight(addr, 10).await;

    // Отменяем ожидающие задачи клиентов (обрыв соединения / отмена future на стороне клиента).
    for w in &waiters {
        w.abort();
    }
    for w in waiters {
        let _ = w.await;
    }
    // Ожидающие handler-future в Edge завершаются по своему admission-таймауту (400 мс)
    // и отдают 429, освобождая все места очереди (RAII). TCP-обрыв клиента уже инициирован.
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            if proxy_inflight(addr).await <= 2 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("ожидающие handler-future освободили места очереди");

    mock.release(2);
    for h in holders {
        assert_eq!(h.await.unwrap().status(), StatusCode::OK);
    }

    // Бюджет и слоты полностью восстановлены: запрос на весь max_buffer_bytes (64 KiB)
    // проходит без 429 и за время существенно меньше таймаута.
    mock.state.hold.store(false, Ordering::SeqCst);
    wait_proxy_inflight(addr, 0).await;
    let started = std::time::Instant::now();
    let full_budget_resp = client
        .post(proxy_url(addr, "SELECT 'full-byte-budget'"))
        .body(vec![b'f'; 64 * 1024])
        .send()
        .await
        .unwrap();
    assert_eq!(full_budget_resp.status(), StatusCode::OK);
    assert_eq!(full_budget_resp.bytes().await.unwrap().len(), 2);
    assert!(started.elapsed() < Duration::from_millis(300));

    let mut fresh = Vec::new();
    for i in 0..4 {
        fresh.push(tokio::spawn({
            let client = client.clone();
            let url = proxy_url(addr, &format!("SELECT 'fresh-{i}'"));
            async move {
                client
                    .post(url)
                    .body(vec![b'f'; 16 * 1024])
                    .send()
                    .await
                    .unwrap()
                    .status()
            }
        }));
    }
    for f in fresh {
        assert_eq!(f.await.unwrap(), StatusCode::OK);
    }
    assert!(mock.state.max_active.load(Ordering::SeqCst) <= 2);

    edge.shutdown().await;
    mock.shutdown().await;
}

#[tokio::test]
async fn parallel_queued_requests_reach_ch_separately_without_batch_merging() {
    let mock = MockCh::start(true).await;
    let mut cfg = EdgeConfig::default_with_upstream(&mock.url);
    cfg.max_concurrent_requests = 2;
    cfg.max_queued_requests = 16;
    cfg.admission_timeout_ms = 4000;
    let edge = RunningEdge::start(cfg).await;
    let addr = edge.handle.http_addr;
    let client = proxy_client();

    const N: usize = 10;
    let mut tasks = Vec::new();
    for i in 0..N {
        tasks.push(tokio::spawn({
            let client = client.clone();
            let url = proxy_url(addr, &format!("SELECT 'item-{i}'"));
            async move {
                let body = format!("unique-body-{i}-{}", "x".repeat(i * 13));
                let resp = client.post(url).body(body.clone()).send().await.unwrap();
                (i, body, resp.status(), resp.bytes().await.unwrap())
            }
        }));
    }
    wait_proxy_inflight(addr, N as i64).await;
    assert!(
        mock.data_requests().len() < N,
        "часть запросов должна ждать в очереди, а не склеиваться"
    );

    mock.state.hold.store(false, Ordering::SeqCst);
    mock.release(N);

    let mut seen = Vec::new();
    for t in tasks {
        let (i, expected_body, status, resp_body) = t.await.unwrap();
        assert_eq!(status, StatusCode::OK);
        assert_eq!(resp_body, Bytes::from_static(b"ok"));
        seen.push((i, expected_body));
    }
    let data = mock.data_requests();
    assert_eq!(data.len(), N, "ровно N POST в CH без склейки и без потерь");
    for (i, expected_body) in seen {
        let matching: Vec<_> = data
            .iter()
            .filter(|r| r.query == format!("SELECT 'item-{i}'"))
            .collect();
        assert_eq!(
            matching.len(),
            1,
            "запрос {i} дошёл ровно один раз со своим SQL"
        );
        assert_eq!(matching[0].body, Bytes::from(expected_body));
    }
    assert!(mock.state.max_active.load(Ordering::SeqCst) <= 2);

    edge.shutdown().await;
    mock.shutdown().await;
}
