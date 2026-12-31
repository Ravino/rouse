//! Регрессионные тесты по замечаниям ревью M10 (AutoEgress, fallback, Cancel, кредиты,
//! лимиты памяти HTTP-прокси и graceful shutdown процесса по SIGTERM).

#![forbid(unsafe_code)]

use std::collections::HashSet;
use std::convert::Infallible;
use std::io::{BufRead, BufReader, Write};
use std::net::SocketAddr;
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use arrow_array::{RecordBatch, UInt64Array};
use arrow_schema::{DataType, Field, Schema as ArrowSchema};
use bytes::{Bytes, BytesMut};
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper::header::{CONTENT_ENCODING, RETRY_AFTER};
use hyper::service::service_fn;
use hyper::{Request, Response, StatusCode};
use hyper_util::rt::TokioIo;
use rouse_agent::ch_http::ClickHouseHttpConfig;
use rouse_agent::delivery::{DeliveryConfig, DeliveryLoop};
use rouse_agent::edge::{AutoEgress, EdgeEgress, EdgeEgressConfig, EdgeTransportPreference};
use rouse_agent::{Egress, EgressBatch, EgressTarget};
use rouse_codec::arrow::encode_arrow_ipc;
use rouse_core::{
    AckStatus, BatchId, BatchMetadata, BundleHash, Compression, Generation, PayloadFormat,
    RouteTarget, SchemaId,
};
use rouse_edge::{EdgeConfig, EdgeServer};
use rouse_proto::meow::{MAGIC, MeowFrame};
use rouse_store::{Durability, InMemoryOutbox, NewOutboxEntry, Outbox};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

#[derive(Debug, Clone)]
struct RecordedRequest {
    query_id: String,
    content_encoding: Option<String>,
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
    fail_times: AtomicUsize,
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

    async fn wait_active(&self, expected: usize) {
        let deadline = Instant::now() + Duration::from_secs(2);
        loop {
            let active = self.state.active.load(Ordering::SeqCst);
            if active == expected {
                return;
            }
            assert!(
                Instant::now() < deadline,
                "ожидалось {expected} активных запросов к CH, сейчас {active}"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    async fn wait_request(&self, query_id: &str) {
        let deadline = Instant::now() + Duration::from_secs(2);
        loop {
            if self
                .state
                .requests
                .lock()
                .unwrap()
                .iter()
                .any(|r| r.query_id == query_id)
            {
                return;
            }
            assert!(
                Instant::now() < deadline,
                "запрос с query_id={query_id} не дошёл до CH"
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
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

    let content_encoding = req
        .headers()
        .get(CONTENT_ENCODING)
        .and_then(|v| v.to_str().ok())
        .map(str::to_owned);
    let current = state.active.fetch_add(1, Ordering::SeqCst) + 1;
    state.max_active.fetch_max(current, Ordering::SeqCst);
    let body = match req.into_body().collect().await {
        Ok(collected) => collected.to_bytes(),
        Err(_) => {
            state.active.fetch_sub(1, Ordering::SeqCst);
            return Ok(Response::new(Full::new(Bytes::new())));
        }
    };
    if let Some(token) = extract_quoted(&query, "insert_deduplication_token = '") {
        state.dedup_tokens.lock().unwrap().insert(token);
    }
    state.requests.lock().unwrap().push(RecordedRequest {
        query_id,
        content_encoding,
        body,
    });
    let delay = state.delay_ms.load(Ordering::SeqCst);
    if delay > 0 {
        tokio::time::sleep(Duration::from_millis(delay)).await;
    }
    state.active.fetch_sub(1, Ordering::SeqCst);
    let mut remaining_failures = state.fail_times.load(Ordering::SeqCst);
    let mut should_fail = false;
    while remaining_failures > 0 {
        match state.fail_times.compare_exchange_weak(
            remaining_failures,
            remaining_failures - 1,
            Ordering::SeqCst,
            Ordering::SeqCst,
        ) {
            Ok(_) => {
                should_fail = true;
                break;
            }
            Err(actual) => remaining_failures = actual,
        }
    }
    if should_fail {
        return Ok(Response::builder()
            .status(StatusCode::SERVICE_UNAVAILABLE)
            .body(Full::new(Bytes::from_static(b"temporarily unavailable")))
            .unwrap());
    }
    let mut resp = Response::new(Full::new(Bytes::new()));
    resp.headers_mut().insert(
        "x-clickhouse-summary",
        "{\"written_rows\":\"1\",\"elapsed_ns\":\"1000\",\"deduplicated\":false}"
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

async fn start_edge(mut config: EdgeConfig) -> (EdgeServerHandleGuard, SocketAddr, SocketAddr) {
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
        handle.meow_addr.unwrap(),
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
        uncompressed_bytes: rows * 8,
        created_at_unix_ms: 1,
        pinned_route: None,
    }
}

fn sample_arrow_ipc(value: u64) -> Bytes {
    let schema = Arc::new(ArrowSchema::new(vec![Field::new(
        "id",
        DataType::UInt64,
        false,
    )]));
    let col = Arc::new(UInt64Array::from(vec![value]));
    let batch = RecordBatch::try_new(schema, vec![col]).unwrap();
    encode_arrow_ipc(&batch).unwrap()
}

async fn connect_meow(addr: SocketAddr) -> (TcpStream, BytesMut) {
    let mut sock = TcpStream::connect(addr).await.unwrap();
    sock.write_all(&MAGIC).await.unwrap();
    let mut rx = BytesMut::new();
    let grant = read_meow_frame(&mut sock, &mut rx).await;
    assert!(matches!(grant, MeowFrame::Grant(_)));
    (sock, rx)
}

async fn read_meow_frame(sock: &mut TcpStream, rx: &mut BytesMut) -> MeowFrame {
    loop {
        if let Some((frame, used)) = MeowFrame::decode(rx.as_ref(), 16 << 20).unwrap() {
            rx.advance(used);
            return frame;
        }
        let mut buf = [0u8; 4096];
        let n = tokio::time::timeout(Duration::from_secs(3), sock.read(&mut buf))
            .await
            .expect("таймаут чтения Meow-кадра")
            .unwrap();
        assert!(n > 0, "неожиданный EOF от Edge");
        rx.extend_from_slice(&buf[..n]);
    }
}

use bytes::Buf;

async fn wait_killed(ch: &MockCh, query_id: &str) -> bool {
    let deadline = Instant::now() + Duration::from_secs(2);
    loop {
        if ch
            .state
            .killed
            .lock()
            .unwrap()
            .iter()
            .any(|q| q == query_id)
        {
            return true;
        }
        if Instant::now() >= deadline {
            return false;
        }
        tokio::time::sleep(Duration::from_millis(15)).await;
    }
}

/// П.1: `DeliveryLoop + AutoEgress` доставляет через Edge, когда он доступен,
/// и переключается на DirectHttp без зависания в `EgressTarget::DirectHttp`.
#[tokio::test]
async fn delivery_loop_auto_egress_delivers_via_edge_and_direct_fallback() {
    let ch = MockCh::start().await;
    let mut cfg = EdgeConfig::default_with_upstream(ch.url());
    cfg.max_in_flight_batches = 8;
    let (edge, http_addr, _) = start_edge(cfg).await;

    let run_delivery = |origin: String, value: u64| {
        let ch_url = ch.url();
        async move {
            let outbox = Arc::new(InMemoryOutbox::new(4 << 20));
            let meta = BatchMetadata {
                batch_id: BatchId::new(),
                bundle_hash: BundleHash::ZERO,
                schema_id: SchemaId(1),
                schema_generation: Generation::INITIAL,
                route_generation: Generation::INITIAL,
                stream: "db.events".into(),
                target: RouteTarget::DefaultPool,
                format: PayloadFormat::ArrowIpc,
                compression: Compression::None,
                row_count: 1,
                uncompressed_bytes: 8,
                created_at_unix_ms: 1,
                pinned_route: None,
            };
            outbox
                .append(NewOutboxEntry {
                    metadata: meta,
                    payload: sample_arrow_ipc(value),
                    durability: Durability::Relaxed,
                    table_quota: rouse_store::TableQuota::default(),
                    #[cfg(feature = "otel")]
                    trace_context: None,
                    columns: Vec::new(),
                    body_kind: rouse_store::BodyKind::default(),
                })
                .await
                .unwrap();

            let mut direct = ClickHouseHttpConfig::new(ch_url, "default", "");
            direct.max_concurrency = 4;
            let mut egress_cfg = EdgeEgressConfig::new(origin);
            egress_cfg.transport = EdgeTransportPreference::Meow;
            egress_cfg.discovery_timeout = Duration::from_millis(50);
            egress_cfg.fallback = Some(direct);
            let auto = AutoEgress::new(egress_cfg).unwrap();

            let cancel = CancellationToken::new();
            let loop_ = DeliveryLoop::new(
                outbox.clone(),
                auto.clone(),
                DeliveryConfig {
                    output_format: PayloadFormat::RowBinary,
                    compression: Compression::None,
                    max_attempts: 3,
                    initial_backoff: Duration::from_millis(10),
                    idle_poll_interval: Duration::from_millis(10),
                    ..Default::default()
                },
                cancel.clone(),
            )
            .unwrap();
            let stats = loop_.stats();
            let handle = tokio::spawn(loop_.run());
            let deadline = Instant::now() + Duration::from_secs(3);
            while stats.delivered() != 1 {
                assert!(Instant::now() < deadline, "DeliveryLoop не доставил батч");
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            cancel.cancel();
            handle.await.unwrap();
            auto.edge().shutdown().await;
            assert_eq!(outbox.checkpoint().await.unwrap().pending_count, 0);
        }
    };

    // Доступный Edge: запрос в CH формирует Edge (query_id с префиксом rouse-edge-).
    run_delivery(format!("http://{http_addr}"), 7).await;
    {
        let reqs = ch.state.requests.lock().unwrap();
        assert_eq!(reqs.len(), 1);
        assert!(
            reqs[0].query_id.starts_with("rouse-edge-"),
            "ожидалась доставка через Edge, получен query_id={}",
            reqs[0].query_id
        );
        assert_eq!(reqs[0].body, Bytes::from(7u64.to_le_bytes().to_vec()));
    }

    // Недоступный Edge: AutoEgress выбирает DirectHttp и запрос идёт напрямую в CH.
    run_delivery("http://127.0.0.1:1".to_owned(), 9).await;
    {
        let reqs = ch.state.requests.lock().unwrap();
        assert_eq!(reqs.len(), 2);
        assert!(
            !reqs[1].query_id.starts_with("rouse-edge-"),
            "ожидалась прямая доставка в CH, получен query_id={}",
            reqs[1].query_id
        );
        assert_eq!(reqs[1].body, Bytes::from(9u64.to_le_bytes().to_vec()));
    }

    edge.shutdown().await;
    ch.shutdown().await;
}

/// П.2: при fallback на DirectHttp ранее сжатый батч отправляется из исходного
/// несжатого payload и сжимается ровно один раз (zstd и lz4).
#[tokio::test]
async fn fallback_sends_single_compressed_payload_for_zstd_and_lz4() {
    let ch = MockCh::start().await;
    let raw_payload: Vec<u8> = (0..1024u32).map(|i| (i % 64) as u8).collect();

    for compression in [Compression::Zstd { level: 1 }, Compression::Lz4] {
        let mut direct = ClickHouseHttpConfig::new(ch.url(), "default", "");
        direct.max_concurrency = 2;
        let mut cfg = EdgeEgressConfig::new("http://127.0.0.1:1");
        cfg.discovery_timeout = Duration::from_millis(30);
        cfg.negative_ttl = Duration::from_millis(50);
        cfg.failures_before_fallback = 1;
        cfg.fallback_cooldown = Duration::from_secs(5);
        cfg.fallback = Some(direct);
        let egress = EdgeEgress::new(cfg).unwrap();

        let mut meta = sample_meta(128);
        meta.compression = compression;
        let batch = EgressBatch::new(
            meta,
            Bytes::from(raw_payload.clone()),
            0,
            EgressTarget::RouseEdge,
        );
        let ack = egress.send(batch).await.unwrap();
        assert_eq!(ack.status, AckStatus::Delivered);
        egress.shutdown().await;
    }

    {
        let reqs = ch.state.requests.lock().unwrap();
        assert_eq!(reqs.len(), 2);
        for (req, encoding) in reqs.iter().zip(["zstd", "lz4"]) {
            assert_eq!(req.content_encoding.as_deref(), Some(encoding));
            let decoded = match encoding {
                "zstd" => zstd::stream::decode_all(req.body.as_ref()).unwrap(),
                "lz4" => {
                    let mut out = Vec::new();
                    let mut dec = lz4_flex::frame::FrameDecoder::new(req.body.as_ref());
                    std::io::Read::read_to_end(&mut dec, &mut out).unwrap();
                    out
                }
                _ => unreachable!(),
            };
            assert_eq!(
                decoded, raw_payload,
                "двойное сжатие: после одного декодирования {encoding} тело не совпало с исходным"
            );
        }
    }

    ch.shutdown().await;
}

/// П.3: `Cancel` сопоставляется по `sequence` сессии, отменяет активный INSERT
/// (включая ожидание семафора параллелизма) и шлёт `KILL QUERY` его серверного `query_id`.
#[tokio::test]
async fn stream_cancel_by_sequence_kills_active_insert_and_semaphore_waiter() {
    let ch = MockCh::start().await;
    ch.state.delay_ms.store(1500, Ordering::SeqCst);
    let mut cfg = EdgeConfig::default_with_upstream(ch.url());
    cfg.max_concurrent_requests = 1;
    cfg.max_in_flight_batches = 4;
    cfg.max_in_flight_bytes = 64 << 10;
    let (edge, _http_addr, meow_addr) = start_edge(cfg).await;
    let (mut sock, mut rx) = connect_meow(meow_addr).await;

    let meta_a = sample_meta(1);
    let id_a = meta_a.batch_id;
    let meta_b = sample_meta(1);
    let id_b = meta_b.batch_id;

    for (sequence, metadata) in [(1u64, meta_a), (2u64, meta_b)] {
        let frame = {
            let m = metadata;
            MeowFrame::Batch {
                sequence,
                metadata: m.clone(),
                payload: Bytes::from(vec![sequence as u8; 64]),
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

    // Первый INSERT занял единственный слот, второй ожидает семафор.
    ch.wait_active(1).await;
    let query_id_a = ch.state.requests.lock().unwrap()[0].query_id.clone();

    let cancel_b = MeowFrame::Cancel {
        batch_id: id_b,
        sequence: 2,
        query_id: String::new(),
    };
    let mut out = BytesMut::new();
    cancel_b.encode(&mut out).unwrap();
    sock.write_all(&out).await.unwrap();

    match read_meow_frame(&mut sock, &mut rx).await {
        MeowFrame::Ack { sequence: 2, ack } => {
            assert_eq!(ack.batch_id, id_b);
            assert_eq!(ack.status, AckStatus::Cancelled);
        }
        other => panic!("ожидался Ack Cancelled для sequence=2, получен {other:?}"),
    }

    // Освободившийся слот занимает первый запрос; отменяем уже активный INSERT.
    ch.wait_active(1).await;
    let cancel_a = MeowFrame::Cancel {
        batch_id: BatchId::new(),
        sequence: 1,
        query_id: "неизвестный-query-id".to_owned(),
    };
    let mut out = BytesMut::new();
    cancel_a.encode(&mut out).unwrap();
    sock.write_all(&out).await.unwrap();

    match read_meow_frame(&mut sock, &mut rx).await {
        MeowFrame::Ack { sequence: 1, ack } => {
            assert_eq!(ack.batch_id, id_a);
            assert_eq!(ack.status, AckStatus::Cancelled);
        }
        other => panic!("ожидался Ack Cancelled для sequence=1, получен {other:?}"),
    }

    assert!(
        wait_killed(&ch, &query_id_a).await,
        "KILL QUERY для активного INSERT {query_id_a} не отправлен"
    );
    {
        let killed = ch.state.killed.lock().unwrap();
        assert!(
            killed.contains(&query_id_a),
            "KILL QUERY для активного INSERT {query_id_a} не отправлен: {killed:?}"
        );
        assert!(
            !killed.iter().any(|q| q == "неизвестный-query-id"),
            "чужой query_id не должен попадать в KILL QUERY: {killed:?}"
        );
    }
    assert_eq!(ch.state.requests.lock().unwrap().len(), 1);

    drop(sock);
    edge.shutdown().await;
    ch.shutdown().await;
}

/// П.4: `Cancel` с чужим/неизвестным `query_id` и `batch_id` игнорируется
/// и не приводит к `KILL QUERY` в ClickHouse.
#[tokio::test]
async fn unknown_cancel_does_not_kill_foreign_queries() {
    let ch = MockCh::start().await;
    let cfg = EdgeConfig::default_with_upstream(ch.url());
    let (edge, _http_addr, meow_addr) = start_edge(cfg).await;
    let (mut sock, mut rx) = connect_meow(meow_addr).await;

    let foreign = MeowFrame::Cancel {
        batch_id: BatchId::new(),
        sequence: 42,
        query_id: "someone-elses-query-id".to_owned(),
    };
    let mut out = BytesMut::new();
    foreign.encode(&mut out).unwrap();
    let meta = sample_meta(1);
    let batch = {
        let m = meta.clone();
        MeowFrame::Batch {
            sequence: 1,
            metadata: m.clone(),
            payload: Bytes::from_static(b"ok"),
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
    batch.encode(&mut out).unwrap();
    sock.write_all(&out).await.unwrap();

    match read_meow_frame(&mut sock, &mut rx).await {
        MeowFrame::Ack { sequence: 1, ack } => assert_eq!(ack.status, AckStatus::Delivered),
        other => panic!("ожидался Ack для sequence=1, получен {other:?}"),
    }
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(ch.state.killed.lock().unwrap().is_empty());

    drop(sock);
    edge.shutdown().await;
    ch.shutdown().await;
}

/// П.5: повтор in-flight `batch_id` подписывается на готовый ACK и не расходует
/// повторно лимиты `max_in_flight_batches` / `max_in_flight_bytes`; после ACK кредиты возвращаются.
#[tokio::test]
async fn duplicate_in_flight_batch_does_not_burn_credits() {
    let ch = MockCh::start().await;
    ch.state.delay_ms.store(200, Ordering::SeqCst);
    let mut cfg = EdgeConfig::default_with_upstream(ch.url());
    cfg.max_in_flight_batches = 2;
    cfg.max_in_flight_bytes = 512;
    let (edge, _http_addr, meow_addr) = start_edge(cfg).await;
    let (mut sock, mut rx) = connect_meow(meow_addr).await;

    let meta_a = sample_meta(1);
    let id_a = meta_a.batch_id;
    let send_batch = |sequence: u64, metadata: BatchMetadata, byte: u8| {
        let mut out = BytesMut::new();
        {
            let m = metadata;
            MeowFrame::Batch {
                sequence,
                metadata: m.clone(),
                payload: Bytes::from(vec![byte; 128]),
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
        }
        .encode(&mut out)
        .unwrap();
        out
    };

    sock.write_all(&send_batch(1, meta_a.clone(), 1))
        .await
        .unwrap();
    ch.wait_active(1).await;
    // Дубликат A в полёте: не должен занимать ни второй слот, ни дополнительные 128 байт.
    sock.write_all(&send_batch(2, meta_a, 1)).await.unwrap();
    sock.write_all(&send_batch(3, sample_meta(1), 3))
        .await
        .unwrap();
    sock.write_all(&send_batch(4, sample_meta(1), 4))
        .await
        .unwrap();

    let mut got_exhausted = false;
    let mut acks = Vec::new();
    for _ in 0..4 {
        match read_meow_frame(&mut sock, &mut rx).await {
            MeowFrame::StreamError {
                sequence: 4,
                code,
                retryable,
                ..
            } => {
                assert_eq!(code, "CreditExhausted");
                assert!(retryable);
                got_exhausted = true;
            }
            MeowFrame::Ack { sequence, ack } => {
                assert_eq!(ack.status, AckStatus::Delivered);
                acks.push((sequence, ack.batch_id));
            }
            other => panic!("неожиданный кадр {other:?}"),
        }
        if got_exhausted && acks.len() == 3 {
            break;
        }
    }

    assert!(
        got_exhausted,
        "четвёртый новый батч обязан получить CreditExhausted"
    );
    assert!(acks.contains(&(1, id_a)) && acks.contains(&(2, id_a)));
    assert_eq!(
        ch.state.requests.lock().unwrap().len(),
        2,
        "дубликат A не должен порождать второй INSERT"
    );

    // После ACK все кредиты освобождены: новый батч снова проходит.
    sock.write_all(&send_batch(5, sample_meta(1), 5))
        .await
        .unwrap();
    match read_meow_frame(&mut sock, &mut rx).await {
        MeowFrame::Ack { sequence: 5, ack } => assert_eq!(ack.status, AckStatus::Delivered),
        other => panic!("ожидался Ack для sequence=5, получен {other:?}"),
    }
    assert_eq!(ch.state.requests.lock().unwrap().len(), 3);

    drop(sock);
    edge.shutdown().await;
    ch.shutdown().await;
}

/// П.7: HTTP-прокси считает фактические байты chunked-тела и отвечает `413`
/// при превышении `max_batch_bytes`; при исчерпании `max_buffer_bytes` возвращает `429`.
#[tokio::test]
async fn http_proxy_enforces_chunked_limit_and_buffer_budget() {
    let ch = MockCh::start().await;
    ch.state.delay_ms.store(250, Ordering::SeqCst);
    let mut cfg = EdgeConfig::default_with_upstream(ch.url());
    cfg.max_concurrent_requests = 4;
    cfg.max_batch_bytes = 4096;
    cfg.max_buffer_bytes = 4096;
    cfg.admission_timeout_ms = 30;
    let (edge, http_addr, _) = start_edge(cfg).await;

    let client = reqwest::Client::new();
    let url = format!("http://{http_addr}/?query=INSERT+INTO+db.events&query_id=chunked-1");
    let stream = futures_util::stream::iter(
        (0..5).map(|_| Ok::<_, std::io::Error>(Bytes::from(vec![b'x'; 1024]))),
    );
    let resp = client
        .post(&url)
        .header("transfer-encoding", "chunked")
        .body(reqwest::Body::wrap_stream(stream))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::PAYLOAD_TOO_LARGE);

    // Первый запрос удерживает весь бюджет max_buffer_bytes (4096 байт).
    let slow_url = format!("http://{http_addr}/?query=SELECT+sleep(1)&query_id=holder");
    let holder = tokio::spawn({
        let client = client.clone();
        async move {
            client
                .post(&slow_url)
                .body(vec![0u8; 4096])
                .send()
                .await
                .unwrap()
        }
    });
    // Ждём именно `holder` (запись появляется после полного чтения тела прокси, когда
    // пермит на 4096 байт уже удерживается), а не затухающий в MockCh `chunked-1`.
    ch.wait_request("holder").await;

    let second = client
        .post(&url)
        .body(vec![0u8; 4096])
        .send()
        .await
        .unwrap();
    assert_eq!(second.status(), StatusCode::TOO_MANY_REQUESTS);
    assert!(second.headers().contains_key(RETRY_AFTER));
    assert_eq!(holder.await.unwrap().status(), StatusCode::OK);
    assert!(
        !ch.state
            .requests
            .lock()
            .unwrap()
            .iter()
            .any(|r| r.query_id == "chunked-1"),
        "превысившее лимит chunked-тело не должно попадать в CH"
    );

    edge.shutdown().await;
    ch.shutdown().await;
}

/// П.8: процесс `rouse-edge` по SIGTERM дожидается завершения активного INSERT
/// (graceful shutdown) и выходит с кодом 0.
#[tokio::test]
async fn process_sigterm_waits_for_active_insert_before_exit() {
    let ch = MockCh::start().await;
    ch.state.delay_ms.store(400, Ordering::SeqCst);

    let mut config_file = tempfile::NamedTempFile::new().unwrap();
    write!(
        config_file,
        "listen = \"127.0.0.1:0\"\nlisten_meow = \"127.0.0.1:0\"\nupstream = \"{}\"\nupstream_timeout_secs = 10\n",
        ch.url()
    )
    .unwrap();
    config_file.flush().unwrap();

    let mut child = Command::new(env!("CARGO_BIN_EXE_rouse-edge"))
        .arg("--config")
        .arg(config_file.path())
        .env("RUST_LOG", "info")
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let stdout = child.stdout.take().unwrap();
    let (addr_tx, addr_rx) = tokio::sync::oneshot::channel::<SocketAddr>();
    let log_thread = std::thread::spawn(move || {
        let mut addr_tx = Some(addr_tx);
        let mut lines = String::new();
        for line in BufReader::new(stdout).lines() {
            let Ok(line) = line else { break };
            if let Some(pos) = line.find("http")
                && let Some(ip_pos) = line[pos..].find("127.0.0.1:")
            {
                let rest = &line[pos + ip_pos..];
                let end = rest
                    .find(|c: char| !c.is_ascii_digit() && !matches!(c, '.' | ':'))
                    .unwrap_or(rest.len());
                if let Ok(addr) = rest[..end].parse::<SocketAddr>()
                    && let Some(tx) = addr_tx.take()
                {
                    let _ = tx.send(addr);
                }
            }
            lines.push_str(&line);
            lines.push('\n');
        }
        lines
    });

    let http_addr = tokio::time::timeout(Duration::from_secs(5), addr_rx)
        .await
        .expect("rouse-edge не напечатал адрес запуска")
        .unwrap();

    let url = format!("http://{http_addr}/?query=INSERT+INTO+db.events&query_id=sigterm-insert");
    let insert = tokio::spawn(async move {
        reqwest::Client::new()
            .post(&url)
            .body(vec![1u8; 64])
            .send()
            .await
            .unwrap()
    });
    ch.wait_active(1).await;

    assert!(
        Command::new("kill")
            .args(["-TERM", &child.id().to_string()])
            .status()
            .unwrap()
            .success()
    );
    let status = tokio::time::timeout(Duration::from_secs(6), async {
        loop {
            if let Some(st) = child.try_wait().unwrap() {
                break st;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("rouse-edge завис при SIGTERM");
    assert!(status.success(), "код выхода после SIGTERM: {status:?}");
    assert_eq!(insert.await.unwrap().status(), StatusCode::OK);
    assert_eq!(ch.state.requests.lock().unwrap().len(), 1);
    let _ = log_thread.join().unwrap();

    ch.shutdown().await;
}

/// П.1 (повторное ревью): при исчерпанном общем byte-бюджете сессии получают
/// немедленный retryable backpressure, а tcp-meow применяет транспортный
/// backpressure до чтения тела и остаётся отзывчивым на отмену/разрыв.
#[tokio::test]
async fn exhausted_global_byte_budget_keeps_sessions_responsive() {
    let ch = MockCh::start().await;
    ch.state.delay_ms.store(500, Ordering::SeqCst);
    let mut probe = BytesMut::new();
    {
        let m = sample_meta(1);
        MeowFrame::Batch {
            sequence: 1,
            metadata: m.clone(),
            payload: Bytes::from(vec![1u8; 1024]),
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
    }
    .encode(&mut probe)
    .unwrap();
    let frame_len = probe.len();

    let mut cfg = EdgeConfig::default_with_upstream(ch.url());
    cfg.max_concurrent_requests = 16;
    // В общий бюджет помещается ровно один кадр: второй ждёт пермита на транспорте.
    cfg.max_buffer_bytes = frame_len + 64;
    cfg.max_batch_bytes = 4096;
    cfg.max_in_flight_batches = 8;
    cfg.max_in_flight_bytes = 64 << 10;
    let (edge, _http_addr, meow_addr) = start_edge(cfg).await;

    let mut holder = connect_meow(meow_addr).await;
    holder.0.write_all(&probe).await.unwrap();
    ch.wait_active(1).await;

    let (mut waiting, mut waiting_rx) = connect_meow(meow_addr).await;
    waiting.write_all(&probe).await.unwrap();
    // Бюджет занят holder-ом: тело второго кадра дренируется без копирования payload,
    // а клиент получает мгновенный retryable backpressure вместо блокировки reader-а.
    match read_meow_frame(&mut waiting, &mut waiting_rx).await {
        MeowFrame::StreamError {
            sequence: 1,
            code,
            retryable,
            ..
        } => {
            assert_eq!(code, "CreditExhausted");
            assert!(retryable);
        }
        other => panic!("ожидался CreditExhausted при занятом бюджете, получен {other:?}"),
    }
    assert_eq!(ch.state.requests.lock().unwrap().len(), 1);
    let _ = waiting.shutdown().await;
    drop((waiting, waiting_rx));

    match read_meow_frame(&mut holder.0, &mut holder.1).await {
        MeowFrame::Ack { sequence: 1, ack } => assert_eq!(ack.status, AckStatus::Delivered),
        other => panic!("ожидался Ack для holder, получен {other:?}"),
    }
    assert_eq!(ch.state.requests.lock().unwrap().len(), 1);

    // После освобождения пермита бюджет доступен новым соединениям.
    let (mut next, mut next_rx) = connect_meow(meow_addr).await;
    next.write_all(&probe).await.unwrap();
    match read_meow_frame(&mut next, &mut next_rx).await {
        MeowFrame::Ack { sequence: 1, ack } => assert_eq!(ack.status, AckStatus::Delivered),
        other => panic!("ожидался Ack после освобождения бюджета, получен {other:?}"),
    }

    drop((holder, next));
    edge.shutdown().await;
    ch.shutdown().await;
}

/// П.2 (повторное ревью): флуд дубликатами in-flight `batch_id` ограничен по числу
/// подписчиков/sequence и не приводит к неограниченному росту памяти.
#[tokio::test]
async fn duplicate_subscription_flood_is_bounded_and_recovers() {
    let ch = MockCh::start().await;
    ch.state.delay_ms.store(400, Ordering::SeqCst);
    let mut cfg = EdgeConfig::default_with_upstream(ch.url());
    cfg.max_in_flight_batches = 4;
    cfg.max_in_flight_bytes = 64 << 10;
    let (edge, _http_addr, meow_addr) = start_edge(cfg).await;
    let (mut sock, mut rx) = connect_meow(meow_addr).await;

    let meta = sample_meta(1);
    let batch_id = meta.batch_id;
    let mut out = BytesMut::new();
    {
        let m = meta.clone();
        MeowFrame::Batch {
            sequence: 1,
            metadata: m.clone(),
            payload: Bytes::from_static(b"dup"),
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
    }
    .encode(&mut out)
    .unwrap();
    sock.write_all(&out).await.unwrap();
    ch.wait_active(1).await;

    for sequence in 2..=5001u64 {
        {
            let m = meta.clone();
            MeowFrame::Batch {
                sequence,
                metadata: m.clone(),
                payload: Bytes::from_static(b"dup"),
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
        }
        .encode(&mut out)
        .unwrap();
    }
    sock.write_all(&out).await.unwrap();

    let mut exhausted = 0usize;
    let mut acked = 0usize;
    for _ in 0..5000 {
        match read_meow_frame(&mut sock, &mut rx).await {
            MeowFrame::StreamError {
                code, retryable, ..
            } => {
                assert_eq!(code, "CreditExhausted");
                assert!(retryable);
                exhausted += 1;
            }
            MeowFrame::Ack { ack, .. } => {
                assert_eq!(ack.batch_id, batch_id);
                assert_eq!(ack.status, AckStatus::Delivered);
                acked += 1;
            }
            other => panic!("неожиданный кадр {other:?}"),
        }
        if acked > 0 && exhausted > 0 && acked + exhausted == 5000 {
            break;
        }
    }
    assert!(
        exhausted > 4000,
        "флуд дубликатов должен получать backpressure, exhausted={exhausted}"
    );
    assert!(
        acked <= 129,
        "число подписчиков на батч ограничено, acked={acked}"
    );
    assert_eq!(ch.state.requests.lock().unwrap().len(), 1);

    drop(sock);
    edge.shutdown().await;
    ch.shutdown().await;
}

/// П.3 (повторное ревью): пустые HTTP-запросы резервируют фактические 0 байт бюджета,
/// поэтому десятки одновременных запросов не исчерпывают `max_buffer_bytes`.
#[tokio::test]
async fn http_proxy_empty_requests_do_not_exhaust_buffer_budget() {
    let ch = MockCh::start().await;
    ch.state.delay_ms.store(250, Ordering::SeqCst);
    let mut cfg = EdgeConfig::default_with_upstream(ch.url());
    cfg.max_concurrent_requests = 32;
    cfg.max_buffer_bytes = 4096;
    cfg.max_batch_bytes = 64 << 20;
    cfg.admission_timeout_ms = 50;
    let (edge, http_addr, _) = start_edge(cfg).await;

    let client = reqwest::Client::new();
    let url = format!("http://{http_addr}/?query=SELECT+1");
    let mut handles = Vec::new();
    for _ in 0..24 {
        let client = client.clone();
        let url = url.clone();
        handles.push(tokio::spawn(async move {
            client.get(&url).send().await.unwrap().status()
        }));
    }
    for h in handles {
        assert_eq!(h.await.unwrap(), StatusCode::OK);
    }
    assert_eq!(ch.state.max_active.load(Ordering::SeqCst), 24);

    edge.shutdown().await;
    ch.shutdown().await;
}

/// Minor (повторное ревью): `Cancel` с неизвестным ненулевым `sequence` не откатывается
/// на `batch_id` и не убивает новую попытку того же батча.
#[tokio::test]
async fn stale_cancel_with_unknown_sequence_preserves_new_attempt() {
    let ch = MockCh::start().await;
    ch.state.fail_times.store(1, Ordering::SeqCst);
    ch.state.delay_ms.store(250, Ordering::SeqCst);
    let cfg = EdgeConfig::default_with_upstream(ch.url());
    let (edge, _http_addr, meow_addr) = start_edge(cfg).await;
    let (mut sock, mut rx) = connect_meow(meow_addr).await;

    let meta = sample_meta(1);
    let batch_id = meta.batch_id;
    let mut out = BytesMut::new();
    {
        let m = meta.clone();
        MeowFrame::Batch {
            sequence: 1,
            metadata: m.clone(),
            payload: Bytes::from_static(b"retry-me"),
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
    }
    .encode(&mut out)
    .unwrap();
    sock.write_all(&out).await.unwrap();

    match read_meow_frame(&mut sock, &mut rx).await {
        MeowFrame::Ack { sequence: 1, ack } => {
            assert_eq!(ack.batch_id, batch_id);
            assert_eq!(ack.status, AckStatus::Retryable);
        }
        other => panic!("ожидался Retryable для sequence=1, получен {other:?}"),
    }

    // Повторная попытка того же batch_id уже с sequence=2; задержанный Cancel со старым
    // sequence=1 не должен её отменить.
    out.clear();
    {
        let m = meta;
        MeowFrame::Batch {
            sequence: 2,
            metadata: m.clone(),
            payload: Bytes::from_static(b"retry-me"),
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
    }
    .encode(&mut out)
    .unwrap();
    sock.write_all(&out).await.unwrap();
    ch.wait_active(1).await;
    out.clear();
    MeowFrame::Cancel {
        batch_id,
        sequence: 1,
        query_id: String::new(),
    }
    .encode(&mut out)
    .unwrap();
    sock.write_all(&out).await.unwrap();

    match read_meow_frame(&mut sock, &mut rx).await {
        MeowFrame::Ack { sequence: 2, ack } => {
            assert_eq!(ack.batch_id, batch_id);
            assert_eq!(ack.status, AckStatus::Delivered);
        }
        other => panic!("ожидался Delivered для sequence=2, получен {other:?}"),
    }
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(ch.state.killed.lock().unwrap().is_empty());

    drop(sock);
    edge.shutdown().await;
    ch.shutdown().await;
}

/// Финальное ревью: одновременные Meow-соединения делят единый транспортный бюджет
/// `EdgeConfig.max_buffer_bytes`, а не удерживают per-connection буферы сверх лимита.
#[tokio::test]
async fn meow_connections_share_global_transport_byte_budget() {
    let ch = MockCh::start().await;
    ch.state.delay_ms.store(600, Ordering::SeqCst);
    let mut probe = BytesMut::new();
    {
        let m = sample_meta(1);
        MeowFrame::Batch {
            sequence: 1,
            metadata: m.clone(),
            payload: Bytes::from(vec![0u8; 32 * 1024]),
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
    }
    .encode(&mut probe)
    .unwrap();
    let frame_len = probe.len();

    let mut cfg = EdgeConfig::default_with_upstream(ch.url());
    cfg.max_concurrent_requests = 16;
    cfg.max_in_flight_batches = 32;
    cfg.max_in_flight_bytes = 1 << 20;
    cfg.max_batch_bytes = 64 * 1024;
    // Одновременно могут быть учтены не более трёх кадров по ~32 КиБ (четвёртому не хватает места).
    cfg.max_buffer_bytes = 3 * frame_len + 32;
    let (edge, _http_addr, meow_addr) = start_edge(cfg).await;

    let mut clients = Vec::new();
    for i in 0..8u8 {
        let (mut sock, rx) = connect_meow(meow_addr).await;
        let mut meta = sample_meta(1);
        meta.batch_id = BatchId::new();
        let batch_id = meta.batch_id;
        let mut frame = BytesMut::new();
        {
            let m = meta;
            MeowFrame::Batch {
                sequence: 1,
                metadata: m.clone(),
                payload: Bytes::from(vec![i; 32 * 1024]),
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
        }
        .encode(&mut frame)
        .unwrap();
        sock.write_all(&frame).await.unwrap();
        clients.push((sock, rx, batch_id));
    }

    ch.wait_active(3).await;
    // Пять остальных соединений получают мгновенный retryable `CreditExhausted`:
    // их кадры дренируются без копирования payload и не попадают в CH.
    for (sock, rx, _) in clients.iter_mut().skip(3) {
        match read_meow_frame(sock, rx).await {
            MeowFrame::StreamError {
                sequence: 1,
                code,
                retryable,
                ..
            } => {
                assert_eq!(code, "CreditExhausted");
                assert!(retryable);
            }
            other => panic!("ожидался CreditExhausted на ожидающем соединении, получен {other:?}"),
        }
    }
    assert_eq!(
        ch.state.max_active.load(Ordering::SeqCst),
        3,
        "совокупный буфер Meow превысил max_buffer_bytes"
    );
    assert_eq!(ch.state.requests.lock().unwrap().len(), 3);

    // `Cancel` по активному батчу освобождает пермит для повторной отправки.
    let mut cancel = BytesMut::new();
    MeowFrame::Cancel {
        batch_id: clients[0].2,
        sequence: 1,
        query_id: String::new(),
    }
    .encode(&mut cancel)
    .unwrap();
    clients[0].0.write_all(&cancel).await.unwrap();
    let (sock0, rx0, _) = &mut clients[0];
    match read_meow_frame(sock0, rx0).await {
        MeowFrame::Ack { sequence: 1, ack } => assert_eq!(ack.status, AckStatus::Cancelled),
        other => panic!("ожидался Cancelled для первого соединения, получен {other:?}"),
    }

    let mut retry_frame = BytesMut::new();
    {
        let m = sample_meta(1);
        MeowFrame::Batch {
            sequence: 2,
            metadata: m.clone(),
            payload: Bytes::from(vec![7u8; 32 * 1024]),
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
    }
    .encode(&mut retry_frame)
    .unwrap();
    clients[3].0.write_all(&retry_frame).await.unwrap();
    let (sock3, rx3, _) = &mut clients[3];
    match read_meow_frame(sock3, rx3).await {
        MeowFrame::Ack { sequence: 2, ack } => assert_eq!(ack.status, AckStatus::Delivered),
        other => panic!("ожидался Delivered после освобождения пермита, получен {other:?}"),
    }
    // Edge уже дропнул пермит отменённого запроса, но его обработчик в MockCh ещё
    // досыпает `delay_ms`: 3 активных кадра + максимум 1 завершаемый в MockCh.
    assert!(ch.state.max_active.load(Ordering::SeqCst) <= 4);

    // После завершения/отмены всех запросов бюджет полностью освобождается без утечек.
    for (sock, _, _) in &mut clients {
        let _ = sock.shutdown().await;
    }
    drop(clients);
    ch.state.delay_ms.store(0, Ordering::SeqCst);

    let (mut fresh, mut fresh_rx) = connect_meow(meow_addr).await;
    let mut frame = BytesMut::new();
    {
        let m = sample_meta(1);
        MeowFrame::Batch {
            sequence: 1,
            metadata: m.clone(),
            payload: Bytes::from(vec![9u8; 32 * 1024]),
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
    }
    .encode(&mut frame)
    .unwrap();
    fresh.write_all(&frame).await.unwrap();
    match read_meow_frame(&mut fresh, &mut fresh_rx).await {
        MeowFrame::Ack { sequence: 1, ack } => assert_eq!(ack.status, AckStatus::Delivered),
        other => panic!("ожидался Delivered после дропа соединений, получен {other:?}"),
    }

    drop((fresh, fresh_rx));
    edge.shutdown().await;
    ch.shutdown().await;
}

/// Финальное ревью (deadlock): если stalled `Batch 1` занял почти весь бюджет,
/// следующий за ним `Batch 2` на том же соединении дренируется без блокировки
/// ordered reader, поэтому `Cancel` для `Batch 1` успевает обработаться.
#[tokio::test]
async fn meow_same_connection_cancel_bypasses_drained_batch() {
    let ch = MockCh::start().await;
    ch.state.delay_ms.store(500, Ordering::SeqCst);
    let mut cfg = EdgeConfig::default_with_upstream(ch.url());
    cfg.max_concurrent_requests = 8;
    cfg.max_batch_bytes = 64 * 1024;
    cfg.max_buffer_bytes = 32 * 1024;
    cfg.max_in_flight_batches = 8;
    cfg.max_in_flight_bytes = 128 * 1024;
    let (edge, _http_addr, meow_addr) = start_edge(cfg).await;
    let (mut sock, mut rx) = connect_meow(meow_addr).await;

    let meta1 = sample_meta(1);
    let batch_id1 = meta1.batch_id;
    let mut first = BytesMut::new();
    {
        let m = meta1;
        MeowFrame::Batch {
            sequence: 1,
            metadata: m.clone(),
            payload: Bytes::from(vec![1u8; 24 * 1024]),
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
    }
    .encode(&mut first)
    .unwrap();
    sock.write_all(&first).await.unwrap();
    ch.wait_active(1).await;

    // `Batch 2` (~20 КиБ > 16 КиБ scratch-буфера) не помещается рядом с `Batch 1`,
    // а следующий за ним `Cancel` обязан пройти без ожидания завершения CH.
    let mut second_and_cancel = BytesMut::new();
    {
        let m = sample_meta(1);
        MeowFrame::Batch {
            sequence: 2,
            metadata: m.clone(),
            payload: Bytes::from(vec![2u8; 20 * 1024]),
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
    }
    .encode(&mut second_and_cancel)
    .unwrap();
    MeowFrame::Cancel {
        batch_id: batch_id1,
        sequence: 1,
        query_id: String::new(),
    }
    .encode(&mut second_and_cancel)
    .unwrap();
    sock.write_all(&second_and_cancel).await.unwrap();

    tokio::time::timeout(Duration::from_secs(2), async {
        match read_meow_frame(&mut sock, &mut rx).await {
            MeowFrame::StreamError {
                sequence: 2,
                code,
                retryable,
                ..
            } => {
                assert_eq!(code, "CreditExhausted");
                assert!(retryable);
            }
            other => panic!("ожидался CreditExhausted для sequence=2, получен {other:?}"),
        }
        match read_meow_frame(&mut sock, &mut rx).await {
            MeowFrame::Ack { sequence: 1, ack } => assert_eq!(ack.status, AckStatus::Cancelled),
            other => panic!("ожидался Cancelled для sequence=1, получен {other:?}"),
        }
    })
    .await
    .expect("ordered reader заблокирован на Batch 2 и не дочитал Cancel");
    assert!(!ch.state.killed.lock().unwrap().is_empty());

    // Сессия остаётся живой и доставляет следующие батчи после освобождения пермита.
    let mut third = BytesMut::new();
    {
        let m = sample_meta(1);
        MeowFrame::Batch {
            sequence: 3,
            metadata: m.clone(),
            payload: Bytes::from(vec![3u8; 4096]),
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
    }
    .encode(&mut third)
    .unwrap();
    sock.write_all(&third).await.unwrap();
    match read_meow_frame(&mut sock, &mut rx).await {
        MeowFrame::Ack { sequence: 3, ack } => assert_eq!(ack.status, AckStatus::Delivered),
        other => panic!("ожидался Delivered для sequence=3, получен {other:?}"),
    }

    // EOF сразу после непомещающегося кадра также обрабатывается без зависания:
    // `Batch 4` занимает бюджет, `Batch 5` дренируется с `CreditExhausted`, после чего
    // сервер завершает сессию по EOF и закрывает сокет.
    let mut fourth_and_fifth = BytesMut::new();
    {
        let m = sample_meta(1);
        MeowFrame::Batch {
            sequence: 4,
            metadata: m.clone(),
            payload: Bytes::from(vec![4u8; 24 * 1024]),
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
    }
    .encode(&mut fourth_and_fifth)
    .unwrap();
    {
        let m = sample_meta(1);
        MeowFrame::Batch {
            sequence: 5,
            metadata: m.clone(),
            payload: Bytes::from(vec![5u8; 20 * 1024]),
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
    }
    .encode(&mut fourth_and_fifth)
    .unwrap();
    sock.write_all(&fourth_and_fifth).await.unwrap();
    sock.shutdown().await.unwrap();

    tokio::time::timeout(Duration::from_secs(3), async {
        match read_meow_frame(&mut sock, &mut rx).await {
            MeowFrame::StreamError {
                sequence: 5,
                code,
                retryable,
                ..
            } => {
                assert_eq!(code, "CreditExhausted");
                assert!(retryable);
            }
            other => panic!("ожидался CreditExhausted для sequence=5, получен {other:?}"),
        }
        let mut eof_probe = [0u8; 64];
        let n = sock.read(&mut eof_probe).await.unwrap();
        assert_eq!(n, 0, "ожидался EOF от сервера после завершения сессии");
    })
    .await
    .expect("сессия зависла при обработке EOF после дренирования");

    drop((sock, rx));
    edge.shutdown().await;
    ch.shutdown().await;
}
