//! Интеграционные и отказоустойчивые тесты M10 (Rouse Edge + Agent ↔ Edge stream transports).

#![forbid(unsafe_code)]

use std::collections::HashSet;
use std::convert::Infallible;
use std::net::SocketAddr;
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use bytes::{Bytes, BytesMut};
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper::header::RETRY_AFTER;
use hyper::service::service_fn;
use hyper::{Request, Response, StatusCode};
use hyper_util::rt::TokioIo;
use rouse_agent::edge::{EdgeEgress, EdgeEgressConfig, EdgeTransportPreference};
use rouse_agent::{Egress, EgressBatch, EgressTarget};
use rouse_core::{
    AckStatus, BatchId, BatchMetadata, BundleHash, Compression, Generation, PayloadFormat,
    RouteTarget, SchemaId,
};
use rouse_edge::{EdgeCapabilities, EdgeConfig, EdgeServer};
use rouse_proto::meow::{MAGIC, MeowFrame};
use rouse_proto::v1;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

#[derive(Debug, Clone)]
struct RecordedRequest {
    query: String,
    query_id: String,
    dedup_token: Option<String>,
    body: Bytes,
}

#[derive(Default)]
struct MockChState {
    active: AtomicUsize,
    max_active: AtomicUsize,
    delay_ms: AtomicU64,
    requests: Mutex<Vec<RecordedRequest>>,
    killed: Mutex<Vec<String>>,
    dedup_tokens: Mutex<HashSet<String>>,
    duplicate_attempts: AtomicUsize,
}

struct MockCh {
    addr: SocketAddr,
    state: Arc<MockChState>,
    cancel: CancellationToken,
    handle: JoinHandle<()>,
}

impl MockCh {
    async fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let state = Arc::new(MockChState::default());
        let cancel = CancellationToken::new();
        let child = cancel.child_token();
        let task_state = Arc::clone(&state);
        let handle = tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = child.cancelled() => break,
                    accepted = listener.accept() => {
                        let Ok((stream, _)) = accepted else { continue };
                        let st = Arc::clone(&task_state);
                        tokio::spawn(async move {
                            let svc = service_fn(move |req: Request<Incoming>| {
                                let st = Arc::clone(&st);
                                async move { handle_mock_ch(req, st).await }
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
            addr,
            state,
            cancel,
            handle,
        }
    }

    fn url(&self) -> String {
        format!("http://{}", self.addr)
    }

    async fn shutdown(self) {
        self.cancel.cancel();
        let _ = self.handle.await;
    }
}

async fn handle_mock_ch(
    req: Request<Incoming>,
    state: Arc<MockChState>,
) -> Result<Response<Full<Bytes>>, Infallible> {
    let query = extract_param(req.uri().query(), "query").unwrap_or_default();
    let query_id = extract_param(req.uri().query(), "query_id").unwrap_or_default();
    if query.to_ascii_uppercase().starts_with("KILL QUERY") {
        if let Some(id) = extract_quoted(&query, "query_id = '") {
            state.killed.lock().unwrap().push(id);
        }
        return Ok(Response::new(Full::new(Bytes::new())));
    }

    let current = state.active.fetch_add(1, Ordering::SeqCst) + 1;
    state.max_active.fetch_max(current, Ordering::SeqCst);
    let body = req.into_body().collect().await.unwrap().to_bytes();
    let token = extract_quoted(&query, "insert_deduplication_token = '");
    let mut duplicate = false;
    if let Some(tok) = &token {
        let mut seen = state.dedup_tokens.lock().unwrap();
        if !seen.insert(tok.clone()) {
            duplicate = true;
            state.duplicate_attempts.fetch_add(1, Ordering::SeqCst);
        }
    }
    state.requests.lock().unwrap().push(RecordedRequest {
        query,
        query_id,
        dedup_token: token,
        body,
    });
    let delay = state.delay_ms.load(Ordering::SeqCst);
    if delay > 0 {
        tokio::time::sleep(Duration::from_millis(delay)).await;
    }
    state.active.fetch_sub(1, Ordering::SeqCst);
    let mut resp = Response::new(Full::new(Bytes::new()));
    resp.headers_mut().insert(
        "x-clickhouse-summary",
        format!("{{\"written_rows\":\"10\",\"elapsed_ns\":\"1000\",\"deduplicated\":{duplicate}}}")
            .parse()
            .unwrap(),
    );
    Ok(resp)
}

fn extract_param(query: Option<&str>, key: &str) -> Option<String> {
    let q = query?;
    for pair in q.split('&') {
        let (k, v) = pair.split_once('=').unwrap_or((pair, ""));
        if k == key {
            let mut out = String::new();
            let bytes = v.as_bytes();
            let mut i = 0;
            while i < bytes.len() {
                match bytes[i] {
                    b'+' => out.push(' '),
                    b'%' if i + 2 < bytes.len() => {
                        if let Ok(b) = u8::from_str_radix(&v[i + 1..i + 3], 16) {
                            out.push(b as char);
                            i += 2;
                        }
                    }
                    c => out.push(c as char),
                }
                i += 1;
            }
            return Some(out);
        }
    }
    None
}

fn extract_quoted(query: &str, prefix: &str) -> Option<String> {
    let start = query.find(prefix)? + prefix.len();
    let rest = &query[start..];
    let end = rest.find('\'')?;
    Some(rest[..end].to_owned())
}

async fn start_edge(
    mut config: EdgeConfig,
) -> (EdgeServerHandleGuard, SocketAddr, Option<SocketAddr>) {
    config.listen = "127.0.0.1:0".parse().unwrap();
    config.listen_meow = Some("127.0.0.1:0".parse().unwrap());
    let server = EdgeServer::bind(config).await.unwrap();
    let handle = server.handle();
    let cancel = CancellationToken::new();
    let child = cancel.child_token();
    let task = tokio::spawn(async move { server.run(child).await });
    (
        EdgeServerHandleGuard { cancel, task },
        handle.http_addr,
        handle.meow_addr,
    )
}

struct EdgeServerHandleGuard {
    cancel: CancellationToken,
    task: JoinHandle<Result<(), rouse_edge::EdgeServerError>>,
}

impl EdgeServerHandleGuard {
    async fn shutdown(self) {
        self.cancel.cancel();
        let _ = tokio::time::timeout(Duration::from_secs(3), self.task).await;
    }
}

fn sample_meta(rows: u64) -> BatchMetadata {
    BatchMetadata {
        batch_id: BatchId::new(),
        bundle_hash: BundleHash::ZERO,
        schema_id: SchemaId(1),
        schema_generation: Generation::INITIAL,
        route_generation: Generation::INITIAL,
        stream: "db.events".into(),
        target: RouteTarget::DefaultPool,
        format: PayloadFormat::RowBinary,
        compression: Compression::Zstd { level: 1 },
        row_count: rows,
        uncompressed_bytes: rows * 16,
        created_at_unix_ms: 1,
        pinned_route: None,
    }
}

#[tokio::test]
async fn capabilities_over_http_and_grpc_match() {
    let ch = MockCh::start().await;
    let mut cfg = EdgeConfig::default_with_upstream(ch.url());
    cfg.max_in_flight_batches = 77;
    let (edge, http_addr, _) = start_edge(cfg).await;

    let resp = reqwest::get(format!("http://{http_addr}/.well-known/rouse-edge"))
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    let caps: EdgeCapabilities = serde_json::from_slice(&resp.bytes().await.unwrap()).unwrap();
    assert_eq!(caps.product, "rouse-edge");
    assert_eq!(caps.transports, vec!["grpc-http2", "tcp-meow"]);
    assert_eq!(caps.max_in_flight_batches, 77);

    let channel = tonic::transport::Endpoint::from_shared(format!("http://{http_addr}"))
        .unwrap()
        .connect()
        .await
        .unwrap();
    let mut client = v1::rouse_edge_client::RouseEdgeClient::new(channel);
    let grpc_caps = client
        .capabilities(v1::CapabilitiesRequest {})
        .await
        .unwrap()
        .into_inner();
    assert_eq!(grpc_caps.product, "rouse-edge");
    assert_eq!(grpc_caps.max_in_flight_batches, 77);
    assert_eq!(grpc_caps.transports, caps.transports);

    edge.shutdown().await;
    ch.shutdown().await;
}

#[tokio::test]
async fn http_proxy_enforces_strict_concurrency_and_retry_after() {
    let ch = MockCh::start().await;
    ch.state.delay_ms.store(80, Ordering::SeqCst);
    let mut cfg = EdgeConfig::default_with_upstream(ch.url());
    cfg.max_concurrent_requests = 4;
    cfg.admission_timeout_ms = 5;
    let (edge, http_addr, _) = start_edge(cfg).await;

    let client = reqwest::Client::new();
    let url = format!("http://{http_addr}/?query=INSERT+INTO+db.events");
    let mut handles = Vec::new();
    for _ in 0..32 {
        let client = client.clone();
        let url = url.clone();
        handles.push(tokio::spawn(async move {
            client.post(&url).body(vec![0u8; 256]).send().await.unwrap()
        }));
    }
    let mut ok = 0;
    let mut limited = 0;
    for h in handles {
        let resp = h.await.unwrap();
        if resp.status() == 200 {
            ok += 1;
        } else {
            assert_eq!(resp.status(), StatusCode::TOO_MANY_REQUESTS);
            assert!(resp.headers().contains_key(RETRY_AFTER));
            limited += 1;
        }
    }
    assert!(ok > 0 && limited > 0, "ok={ok} limited={limited}");
    assert!(
        ch.state.max_active.load(Ordering::SeqCst) <= 4,
        "ClickHouse увидел больше configured concurrency: {}",
        ch.state.max_active.load(Ordering::SeqCst)
    );

    edge.shutdown().await;
    ch.shutdown().await;
}

#[tokio::test]
async fn edge_egress_grpc_and_meow_deliver_with_compression_and_credits() {
    let ch = MockCh::start().await;
    let mut cfg = EdgeConfig::default_with_upstream(ch.url());
    cfg.max_in_flight_batches = 4;
    cfg.max_in_flight_bytes = 256 << 10;
    let (edge, http_addr, meow_addr) = start_edge(cfg).await;

    for (pref, meow_ep) in [
        (EdgeTransportPreference::Grpc, None),
        (
            EdgeTransportPreference::Meow,
            meow_addr.map(|a| a.to_string()),
        ),
    ] {
        let mut egress_cfg = EdgeEgressConfig::new(format!("http://{http_addr}"));
        egress_cfg.transport = pref;
        egress_cfg.meow_endpoint = meow_ep;
        let egress = EdgeEgress::new(egress_cfg).unwrap();

        let mut tasks = Vec::new();
        for i in 0..12u64 {
            let egress = Arc::clone(&egress);
            tasks.push(tokio::spawn(async move {
                let meta = sample_meta(10);
                let batch_id = meta.batch_id;
                let payload = Bytes::from(vec![i as u8; 4096]);
                let batch = EgressBatch::new(meta, payload, 0, EgressTarget::RouseEdge);
                let expected_token = batch.dedup_token.clone();
                let started = Instant::now();
                let ack = egress.send(batch).await.unwrap();
                assert_eq!(ack.batch_id, batch_id);
                assert_eq!(ack.status, AckStatus::Delivered);
                assert_eq!(ack.rows_written, 10);
                (expected_token, started.elapsed())
            }));
        }
        let mut results = Vec::new();
        for t in tasks {
            results.push(t.await.unwrap());
        }
        {
            let recorded = ch.state.requests.lock().unwrap();
            for (token, _) in &results {
                let entry = recorded
                    .iter()
                    .find(|r| r.dedup_token.as_deref() == Some(token.as_str()))
                    .unwrap_or_else(|| panic!("не найден запрос с токеном {token}"));
                assert!(entry.query.contains("FORMAT RowBinary"));
                assert!(
                    entry.body.len() < 4096,
                    "тело INSERT должно быть сжато zstd, получено {} байт",
                    entry.body.len()
                );
            }
        }
        egress.shutdown().await;
    }

    edge.shutdown().await;
    ch.shutdown().await;
}

#[tokio::test]
async fn ch_stall_applies_credit_backpressure_without_oom() {
    let ch = MockCh::start().await;
    ch.state.delay_ms.store(150, Ordering::SeqCst);
    let mut cfg = EdgeConfig::default_with_upstream(ch.url());
    cfg.max_concurrent_requests = 4;
    cfg.max_in_flight_batches = 4;
    cfg.max_in_flight_bytes = 64 << 10;
    let (edge, http_addr, meow_addr) = start_edge(cfg).await;

    let mut egress_cfg = EdgeEgressConfig::new(format!("http://{http_addr}"));
    egress_cfg.transport = EdgeTransportPreference::Meow;
    egress_cfg.meow_endpoint = meow_addr.map(|a| a.to_string());
    let egress = EdgeEgress::new(egress_cfg).unwrap();

    let mut tasks = Vec::new();
    for i in 0..20u64 {
        let egress = Arc::clone(&egress);
        tasks.push(tokio::spawn(async move {
            let batch = EgressBatch::new(
                sample_meta(10),
                Bytes::from(vec![i as u8; 1024]),
                0,
                EgressTarget::RouseEdge,
            );
            egress.send(batch).await.unwrap()
        }));
    }
    // Пока CH держит первые 4 батча, активных запросов к CH не больше лимита,
    // а остальные батчи удерживаются в bounded-очереди по кредитам.
    let deadline = Instant::now() + Duration::from_secs(2);
    loop {
        let active = ch.state.active.load(Ordering::SeqCst);
        if active == 4 {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "ожидалось 4 активных запроса к CH, сейчас active={active}"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    for t in tasks {
        assert_eq!(t.await.unwrap().status, AckStatus::Delivered);
    }
    assert!(ch.state.max_active.load(Ordering::SeqCst) <= 4);
    assert_eq!(ch.state.requests.lock().unwrap().len(), 20);

    egress.shutdown().await;
    edge.shutdown().await;
    ch.shutdown().await;
}

#[tokio::test]
async fn raw_client_credit_overflow_returns_credit_exhausted() {
    let ch = MockCh::start().await;
    ch.state.delay_ms.store(200, Ordering::SeqCst);
    let mut cfg = EdgeConfig::default_with_upstream(ch.url());
    cfg.max_in_flight_batches = 1;
    cfg.max_in_flight_bytes = 4096;
    let (_edge, _http_addr, meow_addr) = start_edge(cfg).await;
    let meow_addr = meow_addr.unwrap();

    let mut sock = TcpStream::connect(meow_addr).await.unwrap();
    let mut init = BytesMut::new();
    init.extend_from_slice(&MAGIC);
    sock.write_all(&init).await.unwrap();

    let mut buf = [0u8; 256];
    let n = sock.read(&mut buf).await.unwrap();
    let (grant, _) = MeowFrame::decode(&buf[..n], 1 << 20).unwrap().unwrap();
    assert!(matches!(grant, MeowFrame::Grant(_)));

    for seq in [1u64, 2] {
        let frame = {
            let m = sample_meta(1);
            MeowFrame::Batch {
                sequence: seq,
                metadata: m.clone(),
                payload: Bytes::from(vec![1u8; 64]),
                sql_query: format!(
                    "INSERT INTO {} SETTINGS insert_deduplication_token = '{}' FORMAT {}",
                    m.stream
                        .rsplit_once('@')
                        .map_or(m.stream.as_str(), |(b, _)| b),
                    m.batch_id.dedup_token(),
                    match m.format {
                        rouse_core::PayloadFormat::Native => "Native",
                        rouse_core::PayloadFormat::JsonEachRow => "JSONEachRow",
                        _ => "RowBinary",
                    }
                ),
                query_params: Vec::new(),
            }
        };
        let mut out = BytesMut::new();
        frame.encode(&mut out).unwrap();
        sock.write_all(&out).await.unwrap();
    }
    let mut got_exhausted = false;
    for _ in 0..2 {
        let n = tokio::time::timeout(Duration::from_secs(2), sock.read(&mut buf))
            .await
            .unwrap()
            .unwrap();
        if n == 0 {
            break;
        }
        if let Some((
            MeowFrame::StreamError {
                code,
                retryable,
                sequence: 2,
                ..
            },
            _,
        )) = MeowFrame::decode(&buf[..n], 1 << 20).unwrap()
        {
            assert_eq!(code, "CreditExhausted");
            assert!(retryable);
            got_exhausted = true;
        }
    }
    assert!(
        got_exhausted,
        "ожидался StreamError CreditExhausted для sequence=2"
    );
}

#[tokio::test]
async fn client_disconnect_triggers_kill_query() {
    let ch = MockCh::start().await;
    ch.state.delay_ms.store(2000, Ordering::SeqCst);
    let mut cfg = EdgeConfig::default_with_upstream(ch.url());
    cfg.max_concurrent_requests = 4;
    let (edge, http_addr, _) = start_edge(cfg).await;

    let mut sock = TcpStream::connect(http_addr).await.unwrap();
    let req = format!(
        "POST /?query=SELECT+sleep(5)&query_id=kill-me-123 HTTP/1.1\r\nHost: {http_addr}\r\nContent-Length: 0\r\n\r\n"
    );
    sock.write_all(req.as_bytes()).await.unwrap();
    tokio::time::sleep(Duration::from_millis(100)).await;
    drop(sock);

    for _ in 0..40 {
        if ch
            .state
            .killed
            .lock()
            .unwrap()
            .iter()
            .any(|q| q == "kill-me-123")
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(
        ch.state
            .killed
            .lock()
            .unwrap()
            .iter()
            .any(|q| q == "kill-me-123"),
        "KILL QUERY для kill-me-123 не отправлен: {:?}",
        ch.state.killed.lock().unwrap()
    );

    edge.shutdown().await;
    ch.shutdown().await;
}

#[tokio::test]
async fn stream_cancel_and_response_after_disconnect_are_safe() {
    let ch = MockCh::start().await;
    ch.state.delay_ms.store(150, Ordering::SeqCst);
    let cfg = EdgeConfig::default_with_upstream(ch.url());
    let (edge, http_addr, meow_addr) = start_edge(cfg).await;

    // Клиент отправляет батч и сразу закрывает TCP-соединение, не дожидаясь ответа CH.
    let mut sock = TcpStream::connect(meow_addr.unwrap()).await.unwrap();
    let mut init = BytesMut::new();
    init.extend_from_slice(&MAGIC);
    let batch = {
        let m = sample_meta(10);
        MeowFrame::Batch {
            sequence: 1,
            metadata: m.clone(),
            payload: Bytes::from(vec![7u8; 128]),
            sql_query: format!(
                "INSERT INTO {} SETTINGS insert_deduplication_token = '{}' FORMAT {}",
                m.stream
                    .rsplit_once('@')
                    .map_or(m.stream.as_str(), |(b, _)| b),
                m.batch_id.dedup_token(),
                match m.format {
                    rouse_core::PayloadFormat::Native => "Native",
                    rouse_core::PayloadFormat::JsonEachRow => "JSONEachRow",
                    _ => "RowBinary",
                }
            ),
            query_params: Vec::new(),
        }
    };
    batch.encode(&mut init).unwrap();
    sock.write_all(&init).await.unwrap();
    drop(sock);

    // Клиент отменяет ожидание Egress::send на лету (Cancel кадр).
    let mut egress_cfg = EdgeEgressConfig::new(format!("http://{http_addr}"));
    egress_cfg.transport = EdgeTransportPreference::Meow;
    let egress = EdgeEgress::new(egress_cfg).unwrap();
    let send_future = egress.send(EgressBatch::new(
        sample_meta(10),
        Bytes::from_static(b"abc"),
        0,
        EgressTarget::RouseEdge,
    ));
    tokio::select! {
        _ = send_future => {}
        _ = tokio::time::sleep(Duration::from_millis(20)) => {}
    }
    tokio::time::sleep(Duration::from_millis(250)).await;
    egress.shutdown().await;
    edge.shutdown().await;
    ch.shutdown().await;
}

#[tokio::test]
async fn edge_restart_recovers_in_flight_batches_without_duplicates() {
    let ch = MockCh::start().await;
    // Задержка больше DEFAULT_SHUTDOWN_GRACE (5 с): моделируем обрыв in-flight запроса
    // до получения ответа CH при жёстком рестарте Edge.
    ch.state.delay_ms.store(5500, Ordering::SeqCst);
    let mut cfg = EdgeConfig::default_with_upstream(ch.url());
    cfg.max_in_flight_batches = 16;
    cfg.listen_meow = None;
    // Между drop(probe) и bind порт может перехватить параллельный тест — повторяем с новым портом.
    let mut bound = None;
    let mut last_err = None;
    for _ in 0..30 {
        let probe = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = probe.local_addr().unwrap();
        drop(probe);
        cfg.listen = addr;
        match EdgeServer::bind(cfg.clone()).await {
            Ok(server) => {
                bound = Some((server, addr));
                break;
            }
            Err(err) => last_err = Some(err),
        }
    }
    let (edge1, fixed_http) =
        bound.unwrap_or_else(|| panic!("не удалось привязать Edge: {last_err:?}"));
    let cancel1 = CancellationToken::new();
    let c1 = cancel1.child_token();
    let task1 = tokio::spawn(async move { edge1.run(c1).await });
    tokio::time::sleep(Duration::from_millis(50)).await;

    let mut egress_cfg = EdgeEgressConfig::new(format!("http://{fixed_http}"));
    egress_cfg.transport = EdgeTransportPreference::Grpc;
    egress_cfg.reconnect_min = Duration::from_millis(20);
    egress_cfg.reconnect_max = Duration::from_millis(100);
    let egress = EdgeEgress::new(egress_cfg).unwrap();

    let batch = EgressBatch::new(
        sample_meta(10),
        Bytes::from(vec![42u8; 512]),
        0,
        EgressTarget::RouseEdge,
    );
    let expected_id = batch.metadata.batch_id;
    let expected_token = batch.dedup_token.clone();

    // Ждём, пока батч дойдёт до ClickHouse, затем останавливаем Edge до ответа CH.
    let send_task = {
        let egress = Arc::clone(&egress);
        tokio::spawn(async move { egress.send(batch).await })
    };
    for _ in 0..40 {
        if !ch.state.requests.lock().unwrap().is_empty()
            || ch.state.active.load(Ordering::SeqCst) > 0
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    cancel1.cancel();
    let _ = task1.await;

    // Поднимаем новый экземпляр Edge на том же адресе: агент обязан переподключиться и повторить батч.
    let edge2 = EdgeServer::bind(cfg).await.unwrap();
    let cancel2 = CancellationToken::new();
    let c2 = cancel2.child_token();
    let task2 = tokio::spawn(async move { edge2.run(c2).await });

    let ack = tokio::time::timeout(Duration::from_secs(15), send_task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(ack.status, AckStatus::Delivered);
    assert_eq!(ack.batch_id, expected_id);

    {
        let recorded = ch.state.requests.lock().unwrap();
        assert_eq!(recorded.len(), 2, "первая попытка + повтор после рестарта");
        assert!(
            recorded
                .iter()
                .all(|r| r.dedup_token.as_deref() == Some(expected_token.as_str()))
        );
        assert_ne!(
            recorded[0].query_id, recorded[1].query_id,
            "query_id обязан меняться на каждой попытке"
        );
        assert_eq!(
            ch.state.duplicate_attempts.load(Ordering::SeqCst),
            1,
            "второй INSERT дедуплицирован по токену"
        );
    }

    egress.shutdown().await;
    cancel2.cancel();
    let _ = task2.await;
    ch.shutdown().await;
}

#[tokio::test]
async fn edge_e2e_fallback_to_direct_http_when_edge_is_down() {
    let ch = MockCh::start().await;
    let mut egress_cfg = EdgeEgressConfig::new("http://127.0.0.1:1");
    egress_cfg.discovery_timeout = Duration::from_millis(50);
    egress_cfg.negative_ttl = Duration::from_millis(50);
    egress_cfg.failures_before_fallback = 1;
    egress_cfg.fallback_cooldown = Duration::from_secs(5);
    let mut direct = rouse_agent::ClickHouseHttpConfig::new(ch.url(), "default", "");
    direct.max_concurrency = 4;
    egress_cfg.fallback = Some(direct);

    let egress = EdgeEgress::new(egress_cfg).unwrap();
    let batch = EgressBatch::new(
        sample_meta(10),
        Bytes::from_static(b"direct"),
        0,
        EgressTarget::RouseEdge,
    );
    let ack = egress.send(batch).await.unwrap();
    assert_eq!(ack.status, AckStatus::Delivered);
    assert_eq!(ch.state.requests.lock().unwrap().len(), 1);
    egress.shutdown().await;
    ch.shutdown().await;
}

#[tokio::test]
async fn smoke_10k_tcp_meow_connections_without_memory_explosion() {
    let ch = MockCh::start().await;
    let mut cfg = EdgeConfig::default_with_upstream(ch.url());
    cfg.max_in_flight_batches = 4;
    let (_edge, _http_addr, meow_addr) = start_edge(cfg).await;
    let addr = meow_addr.unwrap();

    let rss_before = read_rss_kb();
    let mut set = tokio::task::JoinSet::new();
    for idx in 0..10_000u64 {
        set.spawn(async move {
            // Кадр формируем один раз; на каждую попытку открываем свежий сокет и шлём полный кадр с начала.
            let mut init = BytesMut::new();
            init.extend_from_slice(&MAGIC);
            MeowFrame::Heartbeat {
                sequence: 1,
                unix_ms: 1,
            }
            .encode(&mut init)
            .unwrap();
            let init = init.freeze();

            let exchange: std::io::Result<()> = async {
                let mut last_err: Option<std::io::Error> = None;
                for attempt in 1..=8u64 {
                    let res: std::io::Result<()> = async {
                        let mut sock = TcpStream::connect(addr).await?;
                        sock.write_all(&init).await?;
                        let mut buf = [0u8; 128];
                        let n = sock.read(&mut buf).await?;
                        let decoded = MeowFrame::decode(&buf[..n], 4096).map_err(|e| {
                            std::io::Error::new(std::io::ErrorKind::InvalidData, e.to_string())
                        })?;
                        if matches!(decoded, Some((MeowFrame::Grant(_), _))) {
                            Ok(())
                        } else {
                            Err(std::io::Error::new(
                                std::io::ErrorKind::InvalidData,
                                "ожидался ответ MeowFrame::Grant",
                            ))
                        }
                    }
                    .await;
                    match res {
                        Ok(()) => return Ok(()),
                        Err(e) => {
                            last_err = Some(e);
                            // Короткий детерминированный backoff с разбросом при переполнении backlog.
                            let backoff_ms = 5 * attempt + (idx % 7) * 3;
                            tokio::time::sleep(Duration::from_millis(backoff_ms)).await;
                        }
                    }
                }
                Err(last_err.unwrap_or_else(|| std::io::Error::other("no attempts")))
            }
            .await;
            exchange.expect("10k tcp connect exchange failed after retries");
        });
    }
    while let Some(res) = set.join_next().await {
        res.unwrap();
    }
    let rss_after = read_rss_kb();
    eprintln!(
        "10k tcp-meow connections: RSS before={rss_before} KiB after={rss_after} KiB delta={} KiB",
        rss_after as i64 - rss_before as i64
    );
    assert!(
        rss_after < rss_before + 256 * 1024,
        "память выросла более чем на 256 MiB"
    );
    ch.shutdown().await;
}

fn read_rss_kb() -> u64 {
    std::fs::read_to_string("/proc/self/status")
        .ok()
        .and_then(|text| {
            text.lines()
                .find(|l| l.starts_with("VmRSS:"))
                .and_then(|l| l.split_whitespace().nth(1)?.parse().ok())
        })
        .unwrap_or(0)
}

struct ChContainer {
    id: String,
    port: u16,
    http: reqwest::Client,
}

impl ChContainer {
    async fn start() -> Option<Self> {
        if !Command::new("docker")
            .args(["image", "inspect", "clickhouse/clickhouse-server:25.8"])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
            .map(|s| s.success())
            .unwrap_or(false)
        {
            return None;
        }
        let out = Command::new("docker")
            .args([
                "run",
                "-d",
                "--rm",
                "-p",
                "127.0.0.1::8123",
                "-e",
                "CLICKHOUSE_USER=default",
                "-e",
                "CLICKHOUSE_PASSWORD=rouse-test",
                "clickhouse/clickhouse-server:25.8",
            ])
            .output()
            .ok()?;
        if !out.status.success() {
            return None;
        }
        let id = String::from_utf8(out.stdout).ok()?.trim().to_owned();
        let port_out = Command::new("docker")
            .args(["port", &id, "8123/tcp"])
            .output()
            .ok()?;
        let port: u16 = String::from_utf8(port_out.stdout)
            .ok()?
            .trim()
            .rsplit_once(':')?
            .1
            .parse()
            .ok()?;
        let http = reqwest::Client::builder()
            .connect_timeout(Duration::from_millis(500))
            .timeout(Duration::from_secs(2))
            .build()
            .ok()?;
        let container = Self { id, port, http };
        for _ in 0..120 {
            if container.query("SELECT 1").await.0 == 200 {
                return Some(container);
            }
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
        None
    }

    fn url(&self) -> String {
        format!("http://127.0.0.1:{}", self.port)
    }

    async fn query(&self, sql: &str) -> (u16, String) {
        let auth = format!("Basic {}", base64_basic(b"default:rouse-test"));
        let res = self
            .http
            .post(format!("{}/?query={}", self.url(), urlencode(sql)))
            .header(reqwest::header::AUTHORIZATION, auth)
            .header(reqwest::header::CONTENT_LENGTH, "0")
            .body(Bytes::new())
            .send()
            .await;
        let Ok(resp) = res else {
            return (0, String::new());
        };
        let status = resp.status().as_u16();
        let body = resp.text().await.unwrap_or_default();
        (status, body)
    }
}

impl Drop for ChContainer {
    fn drop(&mut self) {
        let _ = Command::new("docker")
            .args(["rm", "-f", &self.id])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status();
    }
}

fn base64_basic(raw: &[u8]) -> String {
    const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::new();
    for chunk in raw.chunks(3) {
        let b0 = chunk[0] as u32;
        let b1 = chunk.get(1).copied().unwrap_or(0) as u32;
        let b2 = chunk.get(2).copied().unwrap_or(0) as u32;
        let n = (b0 << 16) | (b1 << 8) | b2;
        out.push(TABLE[((n >> 18) & 63) as usize] as char);
        out.push(TABLE[((n >> 12) & 63) as usize] as char);
        out.push(if chunk.len() > 1 {
            TABLE[((n >> 6) & 63) as usize] as char
        } else {
            '='
        });
        out.push(if chunk.len() > 2 {
            TABLE[(n & 63) as usize] as char
        } else {
            '='
        });
    }
    out
}

fn urlencode(s: &str) -> String {
    let mut out = String::new();
    for b in s.bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~') {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

#[tokio::test]
async fn live_clickhouse_dedup_after_stream_reconnect() {
    let t0 = Instant::now();
    let Some(ch) = ChContainer::start().await else {
        eprintln!("docker/clickhouse unavailable, skipping live test");
        return;
    };
    eprintln!("live-ch: container ready in {:?}", t0.elapsed());
    let (status, _) = ch.query("CREATE DATABASE IF NOT EXISTS db").await;
    assert_eq!(status, 200);
    let (status, _) = ch.query("CREATE TABLE db.events (id UInt64) ENGINE = MergeTree ORDER BY id SETTINGS non_replicated_deduplication_window = 1000").await;
    assert_eq!(status, 200);

    let mut cfg = EdgeConfig::default_with_upstream(ch.url());
    cfg.upstream_username = "default".into();
    cfg.upstream_password = "rouse-test".into();
    let http_probe = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let fixed_http = http_probe.local_addr().unwrap();
    drop(http_probe);
    let meow_probe = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let fixed_meow = meow_probe.local_addr().unwrap();
    drop(meow_probe);
    cfg.listen = fixed_http;
    cfg.listen_meow = Some(fixed_meow);
    let server = EdgeServer::bind(cfg.clone()).await.unwrap();
    let handle = server.handle();
    let cancel = CancellationToken::new();
    let child = cancel.child_token();
    let task = tokio::spawn(async move { server.run(child).await });

    let mut egress_cfg = EdgeEgressConfig::new(format!("http://{}", handle.http_addr));
    egress_cfg.transport = EdgeTransportPreference::Meow;
    egress_cfg.meow_endpoint = handle.meow_addr.map(|a| a.to_string());
    egress_cfg.reconnect_min = Duration::from_millis(20);
    egress_cfg.reconnect_max = Duration::from_millis(100);
    let egress = EdgeEgress::new(egress_cfg).unwrap();

    let mut meta = sample_meta(1);
    meta.stream = "db.events".into();
    meta.format = PayloadFormat::RowBinary;
    meta.compression = Compression::None;
    let payload = Bytes::from(42u64.to_le_bytes().to_vec());
    let first = EgressBatch::new(meta.clone(), payload.clone(), 0, EgressTarget::RouseEdge);
    let dedup = first.dedup_token.clone();
    let ack1 = egress.send(first).await.unwrap();
    eprintln!("live-ch: ack1 in {:?}", t0.elapsed());
    assert_eq!(ack1.status, AckStatus::Delivered);

    // Рестартуем Edge на тех же портах перед повторной отправкой того же batch_id/dedup_token.
    cancel.cancel();
    let _ = task.await;
    let server2 = EdgeServer::bind(cfg).await.unwrap();
    let cancel2 = CancellationToken::new();
    let child2 = cancel2.child_token();
    let task2 = tokio::spawn(async move { server2.run(child2).await });

    let retry = EgressBatch::new(meta, payload, 1, EgressTarget::RouseEdge);
    assert_eq!(retry.dedup_token, dedup);
    let ack2 = tokio::time::timeout(Duration::from_secs(10), egress.send(retry))
        .await
        .expect("агент не переподключился к перезапущенному Edge")
        .unwrap();
    assert_eq!(ack2.status, AckStatus::Delivered);

    let (status, count) = ch.query("SELECT count() FROM db.events").await;
    assert_eq!(status, 200);
    assert_eq!(
        count.trim(),
        "1",
        "ClickHouse обязан дедуплицировать повтор по insert_deduplication_token"
    );
    let (status, _) = ch.query("SYSTEM FLUSH LOGS").await;
    assert_eq!(status, 200);
    let (status, log_count) = ch
        .query(
            "SELECT count() FROM system.query_log \
             WHERE event_date = today() AND query_kind = 'Insert' \
             AND query LIKE 'INSERT INTO%db%events%'",
        )
        .await;
    assert_eq!(status, 200);
    assert!(
        log_count.trim().parse::<u64>().unwrap_or(0) >= 2,
        "в system.query_log ожидалось две попытки INSERT, получено: {log_count:?}"
    );

    egress.shutdown().await;
    eprintln!("live-ch: egress shutdown in {:?}", t0.elapsed());
    cancel2.cancel();
    let _ = task2.await;
    eprintln!("live-ch: edge shutdown in {:?}", t0.elapsed());
}
