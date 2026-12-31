//! Масштабные, фаззинг- и fault-тесты M10 (Rouse Edge + Agent ↔ Edge `tcp-meow`).
//!
//! - Property-фаззинг декодера `MeowFrame` / `BatchMetadata` (произвольные и мутированные байты).
//! - Сырые TCP-сценарии: обрезанный magic, нулевые/огромные длины, неизвестные теги,
//!   повреждённые protobuf-метаданные, slowloris на теле кадра.
//! - 10 000 одновременно открытых соединений `tcp-meow` к реальному процессу `rouse-edge`
//!   с трафиком при ограниченном `max_buffer_bytes`, замером RSS и проверкой утечек пермитов.
//! - Сквозной `DeliveryLoop -> AutoEgress -> rouse-edge -> ClickHouse 25.8` с жёстким
//!   убийством/рестартом Edge посреди потока и fallback на direct HTTP.

#![forbid(unsafe_code)]

use std::convert::Infallible;
use std::io::{BufRead, BufReader, Write};
use std::net::SocketAddr;
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use arrow_array::{Int64Array, RecordBatch, UInt64Array};
use arrow_schema::{DataType, Field, Schema as ArrowSchema};
use bytes::{Buf, BufMut, Bytes, BytesMut};
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper::service::service_fn;
use hyper::{Request, Response};
use hyper_util::rt::TokioIo;
use proptest::prelude::*;
use rouse_agent::ch_http::ClickHouseHttpConfig;
use rouse_agent::delivery::{DeliveryConfig, DeliveryLoop};
use rouse_agent::edge::{AutoEgress, EdgeEgressConfig, EdgeTransportPreference};
use rouse_codec::arrow::encode_arrow_ipc;
use rouse_core::{
    AckStatus, BatchId, BatchMetadata, BundleHash, Compression, CreditGrant, DeliveryAck,
    Generation, PayloadFormat, RouteTarget, SchemaId,
};
use rouse_edge::{EdgeConfig, EdgeServer};
use rouse_proto::meow::{LENGTH_PREFIX_SIZE, MAGIC, MeowFrame, TAG_ACK, TAG_BATCH, TAG_HEARTBEAT};
use rouse_store::{Durability, InMemoryOutbox, NewOutboxEntry, Outbox};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

// ---------------------------------------------------------------------------
// Вспомогательные структуры: Mock ClickHouse, процесс Edge, контейнер CH 25.8
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
struct RecordedRequest {
    query_id: String,
    body: Bytes,
}

#[derive(Default)]
struct MockChState {
    active: AtomicUsize,
    max_active: AtomicUsize,
    delay_ms: AtomicU64,
    requests: Mutex<Vec<RecordedRequest>>,
    killed: Mutex<Vec<String>>,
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
    let body = match req.into_body().collect().await {
        Ok(collected) => collected.to_bytes(),
        Err(_) => {
            state.active.fetch_sub(1, Ordering::SeqCst);
            return Ok(Response::new(Full::new(Bytes::new())));
        }
    };
    state
        .requests
        .lock()
        .unwrap()
        .push(RecordedRequest { query_id, body });
    let delay = state.delay_ms.load(Ordering::SeqCst);
    if delay > 0 {
        tokio::time::sleep(Duration::from_millis(delay)).await;
    }
    state.active.fetch_sub(1, Ordering::SeqCst);
    let mut resp = Response::new(Full::new(Bytes::new()));
    resp.headers_mut().insert(
        "x-clickhouse-summary",
        "{\"written_rows\":\"1\",\"elapsed_ns\":\"1000\"}"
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
        compression: Compression::None,
        row_count: rows,
        uncompressed_bytes: rows * 16,
        created_at_unix_ms: 1,
        pinned_route: None,
    }
}

fn read_proc_status_kb(pid: u32, field: &str) -> Option<u64> {
    let text = std::fs::read_to_string(format!("/proc/{pid}/status")).ok()?;
    text.lines()
        .find(|l| l.starts_with(field))?
        .split_whitespace()
        .nth(1)?
        .parse()
        .ok()
}

fn read_rss_kb(pid: u32) -> u64 {
    read_proc_status_kb(pid, "VmRSS:").unwrap_or(0)
}

fn count_open_fds(pid: u32) -> usize {
    std::fs::read_dir(format!("/proc/{pid}/fd"))
        .map(|it| it.count())
        .unwrap_or(0)
}

async fn wait_tcp_ready(addr: SocketAddr, timeout: Duration) {
    let deadline = Instant::now() + timeout;
    loop {
        if TcpStream::connect(addr).await.is_ok() {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "порт {addr} не открылся за {timeout:?}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

async fn connect_with_retry(addr: SocketAddr) -> TcpStream {
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        match TcpStream::connect(addr).await {
            Ok(sock) => {
                let _ = sock.set_nodelay(true);
                return sock;
            }
            Err(err) => {
                assert!(
                    Instant::now() < deadline,
                    "connect({addr}) не удался: {err}"
                );
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        }
    }
}

async fn read_meow_frame(sock: &mut TcpStream, rx: &mut BytesMut) -> MeowFrame {
    loop {
        if let Some((frame, used)) = MeowFrame::decode(rx.as_ref(), 16 << 20).unwrap() {
            rx.advance(used);
            return frame;
        }
        let mut buf = [0u8; 8192];
        let n = tokio::time::timeout(Duration::from_secs(5), sock.read(&mut buf))
            .await
            .expect("таймаут чтения Meow-кадра")
            .unwrap();
        assert!(n > 0, "неожиданный EOF от Edge");
        rx.extend_from_slice(&buf[..n]);
    }
}

async fn connect_meow_from(
    addr: SocketAddr,
    src_ip: Option<std::net::Ipv4Addr>,
) -> (TcpStream, BytesMut) {
    let mut sock = if let Some(ip) = src_ip {
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            let socket = tokio::net::TcpSocket::new_v4().unwrap();
            let _ = socket.set_reuseaddr(true);
            socket.bind(SocketAddr::new(ip.into(), 0)).unwrap();
            match socket.connect(addr).await {
                Ok(s) => {
                    let _ = s.set_nodelay(true);
                    break s;
                }
                Err(err) => {
                    assert!(
                        Instant::now() < deadline,
                        "bind-connect({ip}->{addr}) failed: {err}"
                    );
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            }
        }
    } else {
        connect_with_retry(addr).await
    };
    sock.write_all(&MAGIC).await.unwrap();
    let mut rx = BytesMut::new();
    let grant = read_meow_frame(&mut sock, &mut rx).await;
    assert!(matches!(grant, MeowFrame::Grant(_)));
    (sock, rx)
}

async fn connect_meow(addr: SocketAddr) -> (TcpStream, BytesMut) {
    connect_meow_from(addr, None).await
}

struct EdgeProcess {
    child: Child,
    logs: Arc<Mutex<String>>,
}

impl EdgeProcess {
    async fn spawn(
        config_path: &std::path::Path,
        http_addr: SocketAddr,
        meow_addr: SocketAddr,
    ) -> Self {
        let mut child = Command::new(env!("CARGO_BIN_EXE_rouse-edge"))
            .arg("--config")
            .arg(config_path)
            .env("RUST_LOG", "info")
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let logs = Arc::new(Mutex::new(String::new()));
        if let Some(stdout) = child.stdout.take() {
            let buf = Arc::clone(&logs);
            std::thread::spawn(move || {
                for line in BufReader::new(stdout).lines() {
                    match line {
                        Ok(line) => {
                            let mut guard = buf.lock().unwrap();
                            guard.push_str(&line);
                            guard.push('\n');
                        }
                        Err(_) => break,
                    }
                }
            });
        }
        if let Some(stderr) = child.stderr.take() {
            let buf = Arc::clone(&logs);
            std::thread::spawn(move || {
                for line in BufReader::new(stderr).lines() {
                    match line {
                        Ok(line) => {
                            let mut guard = buf.lock().unwrap();
                            guard.push_str(&line);
                            guard.push('\n');
                        }
                        Err(_) => break,
                    }
                }
            });
        }
        tokio::select! {
            _ = wait_tcp_ready(http_addr, Duration::from_secs(10)) => {}
            _ = wait_tcp_ready(meow_addr, Duration::from_secs(10)) => {}
        }
        Self { child, logs }
    }

    fn id(&self) -> u32 {
        self.child.id()
    }

    fn kill_and_wait(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }

    async fn stop_gracefully(mut self) {
        let pid = self.child.id().to_string();
        let _ = Command::new("kill").args(["-TERM", &pid]).status();
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            if let Some(status) = self.child.try_wait().unwrap() {
                assert!(status.success(), "rouse-edge завершился с {status:?}");
                return;
            }
            if Instant::now() >= deadline {
                self.kill_and_wait();
                panic!("rouse-edge не остановился по SIGTERM за 10 с");
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }
}

impl Drop for EdgeProcess {
    fn drop(&mut self) {
        self.kill_and_wait();
    }
}

struct EdgeProcessConfig<'a> {
    dir: &'a std::path::Path,
    http_addr: SocketAddr,
    meow_addr: SocketAddr,
    upstream: &'a str,
    upstream_user: &'a str,
    upstream_password: &'a str,
    max_concurrent: usize,
    max_batch_bytes: usize,
    max_buffer_bytes: usize,
}

fn write_edge_config(cfg: EdgeProcessConfig<'_>) -> std::path::PathBuf {
    let EdgeProcessConfig {
        dir,
        http_addr,
        meow_addr,
        upstream,
        upstream_user,
        upstream_password,
        max_concurrent,
        max_batch_bytes,
        max_buffer_bytes,
    } = cfg;
    let path = dir.join("edge.toml");
    let mut file = std::fs::File::create(&path).unwrap();
    write!(
        file,
        "listen = \"{http_addr}\"\n\
         listen_meow = \"{meow_addr}\"\n\
         upstream = \"{upstream}\"\n\
         upstream_username = \"{upstream_user}\"\n\
         upstream_password = \"{upstream_password}\"\n\
         max_concurrent_requests = {max_concurrent}\n\
         max_batch_bytes = {max_batch_bytes}\n\
         max_buffer_bytes = {max_buffer_bytes}\n\
         max_in_flight_batches = 256\n\
         max_in_flight_bytes = 16777216\n\
         admission_timeout_ms = 50\n\
         upstream_timeout_secs = 15\n"
    )
    .unwrap();
    file.flush().unwrap();
    path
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
            .timeout(Duration::from_secs(3))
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

// ---------------------------------------------------------------------------
// 3. Фаззинг и устойчивость протокола Meow
// ---------------------------------------------------------------------------

fn valid_frames() -> Vec<MeowFrame> {
    let batch = {
        let m = sample_meta(10);
        MeowFrame::Batch {
            sequence: 7,
            metadata: m.clone(),
            payload: Bytes::from(vec![42u8; 256]),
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
    vec![
        batch,
        MeowFrame::Credits(CreditGrant {
            max_in_flight_batches: 16,
            max_in_flight_bytes: 1 << 20,
            sequence: 1,
        }),
        MeowFrame::Cancel {
            batch_id: BatchId::new(),
            sequence: 8,
            query_id: "q-1".into(),
        },
        MeowFrame::Heartbeat {
            sequence: 9,
            unix_ms: 1_700_000_000_000,
        },
        MeowFrame::Ack {
            sequence: 7,
            ack: DeliveryAck {
                batch_id: BatchId::new(),
                status: AckStatus::Delivered,
                rows_written: 10,
                http_status: Some(200),
                clickhouse_code: None,
                message: "ok".into(),
            },
        },
        MeowFrame::Grant(CreditGrant {
            max_in_flight_batches: 16,
            max_in_flight_bytes: 1 << 20,
            sequence: 1,
        }),
        MeowFrame::StreamError {
            sequence: 7,
            code: "CreditExhausted".into(),
            retryable: true,
            message: "slow down".into(),
        },
    ]
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(512))]

    #[test]
    fn meow_decode_arbitrary_and_mutated_bytes_never_panics(
        raw in proptest::collection::vec(any::<u8>(), 0..4096),
        seed in 0usize..64,
        flip in any::<u8>(),
    ) {
        let max_len = 1 << 20;
        if let Ok(Some((frame, used))) = MeowFrame::decode(&raw, max_len) {
            prop_assert!(used <= raw.len());
            let mut reencoded = BytesMut::new();
            frame.encode(&mut reencoded).unwrap();
        }
        let mut meta_bytes = Vec::new();
        sample_meta(1).encode(&mut meta_bytes).unwrap();
        let _ = BatchMetadata::decode(&meta_bytes);

        let frames = valid_frames();
        let mut buf = BytesMut::new();
        frames[seed % frames.len()].encode(&mut buf).unwrap();
        if !buf.is_empty() {
            let idx = seed % buf.len();
            buf[idx] ^= flip;
        }
        let _ = MeowFrame::decode(&buf, max_len);
    }
}

#[tokio::test]
async fn meow_malformed_frames_and_slowloris_stay_bounded_and_recover() {
    let ch = MockCh::start().await;
    let mut cfg = EdgeConfig::default_with_upstream(ch.url());
    cfg.max_concurrent_requests = 8;
    cfg.max_batch_bytes = 64 * 1024;
    cfg.max_buffer_bytes = 256 * 1024;
    let server = EdgeServer::bind({
        let mut c = cfg.clone();
        c.listen = "127.0.0.1:0".parse().unwrap();
        c.listen_meow = Some("127.0.0.1:0".parse().unwrap());
        c
    })
    .await
    .unwrap();
    let meow_addr = server.handle().meow_addr.unwrap();
    let cancel = CancellationToken::new();
    let child = cancel.child_token();
    let server_task = tokio::spawn(async move { server.run(child).await });

    // 1) Обрезанный magic (1..3 байта) + EOF.
    for n in 1..4 {
        let mut sock = TcpStream::connect(meow_addr).await.unwrap();
        sock.write_all(&MAGIC[..n]).await.unwrap();
        sock.shutdown().await.unwrap();
        let mut buf = [0u8; 32];
        let read = tokio::time::timeout(Duration::from_secs(2), sock.read(&mut buf))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            read, 0,
            "сервер не закрыл соединение после обрезанного magic"
        );
    }

    // 2) Битые заголовки длины, неизвестные теги, oversized control frames.
    let bad_cases: Vec<Vec<u8>> = vec![
        vec![0, 0, 0, 0, TAG_BATCH],             // длина 0
        vec![0xff, 0xff, 0xff, 0xff, TAG_BATCH], // u32::MAX
        (2 * 1024 * 1024u32 + 1)
            .to_le_bytes()
            .into_iter()
            .chain([TAG_BATCH])
            .collect(),
        70_000u32
            .to_le_bytes()
            .into_iter()
            .chain([TAG_HEARTBEAT])
            .collect(), // > 64 KiB control
        2u32.to_le_bytes().into_iter().chain([0xFF, 0x00]).collect(), // неизвестный тег
        2u32.to_le_bytes()
            .into_iter()
            .chain([TAG_ACK, 0xFF])
            .collect(), // усечённый ACK
    ];
    for payload in bad_cases {
        let mut sock = TcpStream::connect(meow_addr).await.unwrap();
        let mut init = BytesMut::from(&MAGIC[..]);
        init.extend_from_slice(&payload);
        sock.write_all(&init).await.unwrap();
        sock.shutdown().await.unwrap();
        let mut buf = [0u8; 128];
        let _ = tokio::time::timeout(Duration::from_secs(2), sock.read(&mut buf)).await;
    }

    // 3) Валидный TAG_BATCH с повреждёнными метаданными (обрезка / невалидный UTF-8 stream).
    let mut good_batch = BytesMut::new();
    {
        let m = sample_meta(1);
        MeowFrame::Batch {
            sequence: 1,
            metadata: m.clone(),
            payload: Bytes::from_static(b"1234"),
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
    .encode(&mut good_batch)
    .unwrap();
    let meta_len = u32::from_le_bytes(good_batch[13..17].try_into().unwrap()) as usize;
    assert!(meta_len > 20);
    // Обрезаем meta_len до 8 байт, оставляя остаток как «payload».
    let mut broken_meta = good_batch.clone();
    broken_meta[13..17].copy_from_slice(&8u32.to_le_bytes());
    let mut bad_stream_utf8 = good_batch.clone();
    // stream_len находится после magic(2)+ver(1)+id(16)+hash(32)+3*u64(24) = 75 байт от начала meta.
    let meta_start = 17;
    bad_stream_utf8[meta_start + 75..meta_start + 77].copy_from_slice(&2u16.to_le_bytes());
    bad_stream_utf8[meta_start + 77] = 0xFF;
    bad_stream_utf8[meta_start + 78] = 0xFE;
    for frame in [broken_meta, bad_stream_utf8] {
        let mut sock = TcpStream::connect(meow_addr).await.unwrap();
        let mut init = BytesMut::from(&MAGIC[..]);
        init.extend_from_slice(&frame);
        sock.write_all(&init).await.unwrap();
        let mut buf = [0u8; 128];
        let _ = tokio::time::timeout(Duration::from_secs(2), sock.read(&mut buf)).await;
    }

    // 4) Slowloris на теле кадра: 128 соединений заявляют 32 KiB батч, но шлют по 1 байту.
    // Общий бюджет ограничен max_buffer_bytes (256 KiB), поэтому RSS сервера остаётся стабильным.
    let mut slow_clients = Vec::new();
    for seq in 0..128u64 {
        let mut sock = TcpStream::connect(meow_addr).await.unwrap();
        let mut init = BytesMut::from(&MAGIC[..]);
        let header_only = 1 + 8; // tag + sequence
        let declared = 32 * 1024u32;
        init.extend_from_slice(&declared.to_le_bytes());
        init.put_u8(TAG_BATCH);
        init.extend_from_slice(&seq.to_le_bytes());
        assert_eq!(init.len(), MAGIC.len() + LENGTH_PREFIX_SIZE + header_only);
        sock.write_all(&init).await.unwrap();
        slow_clients.push(sock);
    }
    // Пока часть slowloris держит бюджет, новое соединение получает retryable CreditExhausted,
    // но сервер не паникует и не выделяет память сверх бюджета.
    let (mut probe, mut probe_rx) = connect_meow(meow_addr).await;
    probe.write_all(&good_batch).await.unwrap();
    let resp = read_meow_frame(&mut probe, &mut probe_rx).await;
    match resp {
        MeowFrame::StreamError {
            code, retryable, ..
        } => {
            assert_eq!(code, "CreditExhausted");
            assert!(retryable);
        }
        MeowFrame::Ack { ack, .. } => assert_eq!(ack.status, AckStatus::Delivered),
        other => panic!("неожиданный ответ при slowloris: {other:?}"),
    }
    for mut sock in slow_clients.drain(..) {
        let _ = sock.shutdown().await;
    }
    drop((probe, probe_rx));

    // После закрытия slowloris бюджет полностью освобождён: свежий батч доставляется.
    let (mut fresh, mut fresh_rx) = connect_meow(meow_addr).await;
    fresh.write_all(&good_batch).await.unwrap();
    match read_meow_frame(&mut fresh, &mut fresh_rx).await {
        MeowFrame::Ack { sequence: 1, ack } => assert_eq!(ack.status, AckStatus::Delivered),
        other => panic!("бюджет не освободился после slowloris: {other:?}"),
    }

    drop((fresh, fresh_rx));
    cancel.cancel();
    let _ = server_task.await;
    ch.shutdown().await;
}

// ---------------------------------------------------------------------------
// 2. Масштабный тест: 10 000 соединений + трафик + RSS + утечки пермитов
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn process_10k_meow_connections_traffic_rss_and_no_permit_leak() {
    let ch = MockCh::start().await;
    ch.state.delay_ms.store(40, Ordering::SeqCst);

    let dir = tempfile::tempdir().unwrap();
    let http_probe = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let http_addr = http_probe.local_addr().unwrap();
    drop(http_probe);
    let meow_probe = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let meow_addr = meow_probe.local_addr().unwrap();
    drop(meow_probe);

    // Ограниченный бюджет 256 KiB (~60 кадров по 4 КиБ), чтобы трафик с сотен соединений
    // упирался в общий транспортный бюджет, а не только в лимит соединений.
    let max_buffer_bytes = 256 * 1024;
    let config_path = write_edge_config(EdgeProcessConfig {
        dir: dir.path(),
        http_addr,
        meow_addr,
        upstream: &ch.url(),
        upstream_user: "default",
        upstream_password: "",
        max_concurrent: 8,
        max_batch_bytes: 256 * 1024,
        max_buffer_bytes,
    });
    let edge = EdgeProcess::spawn(&config_path, http_addr, meow_addr).await;
    let pid = edge.id();
    let rss_baseline = read_rss_kb(pid);
    let fds_baseline = count_open_fds(pid);

    let mut batch_frame = BytesMut::new();
    {
        let m = sample_meta(1);
        MeowFrame::Batch {
            sequence: 1,
            metadata: m.clone(),
            payload: Bytes::from(vec![7u8; 4096]),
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
    .encode(&mut batch_frame)
    .unwrap();
    let mut second_batch_frame = BytesMut::new();
    {
        let m = sample_meta(1);
        MeowFrame::Batch {
            sequence: 2,
            metadata: m.clone(),
            payload: Bytes::from(vec![9u8; 4096]),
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
    .encode(&mut second_batch_frame)
    .unwrap();

    let mut rss_after_waves = Vec::new();
    for wave in 0..2 {
        // Открываем ровно 10 000 одновременно живых соединений волнами по 500,
        // чтобы не переполнить backlog слушателя.
        let mut all_sockets = Vec::with_capacity(10_000);
        let src_ip = if wave == 0 {
            None
        } else {
            Some(std::net::Ipv4Addr::new(127, 0, 0, (wave + 1) as u8))
        };
        for chunk_start in (0..10_000).step_by(500) {
            let mut set = tokio::task::JoinSet::new();
            for _ in chunk_start..chunk_start + 500 {
                set.spawn(connect_meow_from(meow_addr, src_ip));
            }
            while let Some(res) = set.join_next().await {
                all_sockets.push(res.unwrap());
            }
        }
        assert_eq!(all_sockets.len(), 10_000);
        let rss_open = read_rss_kb(pid);
        if wave == 0 {
            eprintln!(
                "10k meow: RSS baseline={rss_baseline} KiB, 10k open={rss_open} KiB (delta={} KiB, {:.2} KiB/conn), fds={}",
                rss_open as i64 - rss_baseline as i64,
                (rss_open.saturating_sub(rss_baseline)) as f64 / 10_000.0,
                count_open_fds(pid)
            );
            assert!(
                rss_open < rss_baseline + 600 * 1024,
                "10k соединений увеличили RSS более чем на 600 MiB: +{} KiB",
                rss_open - rss_baseline
            );
        }

        // Отправляем батчи через 1 000 соединений (по 2 батча подряд на каждом).
        // При занятом бюджете клиент получает CreditExhausted, при свободном — Delivered.
        let mut set = tokio::task::JoinSet::new();
        for (sock, mut rx) in all_sockets.drain(..1_000) {
            let mut frame1 = batch_frame.clone();
            let mut frame2 = second_batch_frame.clone();
            set.spawn(async move {
                let mut sock = sock;
                let mut delivered = 0usize;
                let mut exhausted = 0usize;
                for frame in [&mut frame1, &mut frame2] {
                    sock.write_all(frame).await.unwrap();
                    match read_meow_frame(&mut sock, &mut rx).await {
                        MeowFrame::Ack { ack, .. } => {
                            assert_eq!(ack.status, AckStatus::Delivered);
                            delivered += 1;
                        }
                        MeowFrame::StreamError {
                            code, retryable, ..
                        } => {
                            assert_eq!(code, "CreditExhausted");
                            assert!(retryable);
                            exhausted += 1;
                        }
                        other => panic!("неожиданный кадр: {other:?}"),
                    }
                }
                (sock, delivered, exhausted)
            });
        }
        let mut returned_sockets = Vec::with_capacity(1_000);
        let mut total_delivered = 0;
        let mut total_exhausted = 0;
        while let Some(res) = set.join_next().await {
            let (sock, d, e) = res.unwrap();
            returned_sockets.push(sock);
            total_delivered += d;
            total_exhausted += e;
        }
        assert_eq!(total_delivered + total_exhausted, 2_000);
        assert!(total_delivered > 0, "ни один батч не доставлен");
        assert!(
            ch.state.max_active.load(Ordering::SeqCst) <= 8,
            "превышен max_concurrent_requests: {}",
            ch.state.max_active.load(Ordering::SeqCst)
        );
        if wave == 0 {
            eprintln!(
                "10k meow traffic: delivered={total_delivered} credit_exhausted={total_exhausted}, max_active_ch={}",
                ch.state.max_active.load(Ordering::SeqCst)
            );
        }

        // Закрываем все 10 000 соединений (1 000 возвращённых + 9 000 оставшихся).
        for mut sock in returned_sockets {
            let _ = sock.shutdown().await;
        }
        for (mut sock, _) in all_sockets {
            let _ = sock.shutdown().await;
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
        let rss_closed = read_rss_kb(pid);
        let data_kb = read_proc_status_kb(pid, "VmData:").unwrap_or(0);
        let fds_closed = count_open_fds(pid);
        rss_after_waves.push(rss_closed);
        eprintln!(
            "wave {wave}: RSS closed={rss_closed} KiB, VmData={data_kb} KiB, fds={fds_closed} (baseline {fds_baseline})"
        );
    }

    // В debug-сборке 10k соединений удерживают ~390 MiB RSS (каналы по 256 слотов +
    // 64 KiB writer-буфер); после закрытия glibc не возвращает фрагментированные арены ОС,
    // поэтому допускаем разовый прирост high-water mark, но контролируем его границу.
    for pair in rss_after_waves.windows(2) {
        let delta = pair[1] as i64 - pair[0] as i64;
        eprintln!("delta wave RSS: {delta} KiB");
        assert!(delta < 450 * 1024, "неконтролируемый рост RSS: {delta} KiB");
    }
    assert!(
        count_open_fds(pid) <= fds_baseline + 16,
        "утечка файловых дескрипторов: baseline={fds_baseline}, после={}",
        count_open_fds(pid)
    );

    // Проверка отсутствия утечки пермитов: HTTP-запрос размером 200 KiB должен целиком
    // поместиться в освободившийся max_buffer_bytes (256 KiB).
    let resp = reqwest::Client::new()
        .post(format!(
            "http://{http_addr}/?query=INSERT+INTO+db.events&query_id=after-10k"
        ))
        .body(vec![1u8; 200 * 1024])
        .send()
        .await
        .unwrap();
    assert_eq!(
        resp.status(),
        200,
        "пермиты max_buffer_bytes утекли после 10k теста"
    );
    {
        let recorded = ch.state.requests.lock().unwrap();
        assert!(!recorded.is_empty());
        assert!(
            recorded
                .iter()
                .any(|r| r.query_id == "after-10k" && r.body.len() == 200 * 1024)
        );
    }

    let logs = edge.logs.lock().unwrap().clone();
    assert!(
        !logs.contains("panicked"),
        "паника в процессе rouse-edge: {logs}"
    );
    edge.stop_gracefully().await;
    ch.shutdown().await;
}

// ---------------------------------------------------------------------------
// 4. Сквозной DeliveryLoop -> AutoEgress -> Edge (kill/restart) -> CH 25.8
// ---------------------------------------------------------------------------

fn sample_arrow_pair(id: u64) -> Bytes {
    let schema = Arc::new(ArrowSchema::new(vec![
        Field::new("id", DataType::UInt64, false),
        Field::new("value", DataType::Int64, false),
    ]));
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(UInt64Array::from(vec![id])),
            Arc::new(Int64Array::from(vec![(id as i64) * 10])),
        ],
    )
    .unwrap();
    encode_arrow_ipc(&batch).unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn delivery_loop_auto_egress_edge_kill_restart_and_direct_fallback_live_ch() {
    let t0 = Instant::now();
    let Some(ch) = ChContainer::start().await else {
        eprintln!("docker/clickhouse unavailable, skipping live test");
        return;
    };
    eprintln!("m10 e2e: CH 25.8 ready in {:?}", t0.elapsed());
    let (status, _) = ch.query("CREATE DATABASE IF NOT EXISTS db").await;
    assert_eq!(status, 200);
    let (status, _) = ch
        .query(
            "CREATE TABLE db.m10_stream (id UInt64, value Int64) \
             ENGINE = MergeTree ORDER BY id \
             SETTINGS non_replicated_deduplication_window = 10000",
        )
        .await;
    assert_eq!(status, 200);

    let dir = tempfile::tempdir().unwrap();
    let http_probe = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let http_addr = http_probe.local_addr().unwrap();
    drop(http_probe);
    let meow_probe = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let meow_addr = meow_probe.local_addr().unwrap();
    drop(meow_probe);

    let config_path = write_edge_config(EdgeProcessConfig {
        dir: dir.path(),
        http_addr,
        meow_addr,
        upstream: &ch.url(),
        upstream_user: "default",
        upstream_password: "rouse-test",
        max_concurrent: 16,
        max_batch_bytes: 16 * 1024 * 1024,
        max_buffer_bytes: 64 * 1024 * 1024,
    });

    let outbox = Arc::new(InMemoryOutbox::new(64 << 20));
    let total_batches = 400u64;
    for id in 0..total_batches {
        let meta = BatchMetadata {
            batch_id: BatchId::new(),
            bundle_hash: BundleHash::ZERO,
            schema_id: SchemaId(1),
            schema_generation: Generation::INITIAL,
            route_generation: Generation::INITIAL,
            stream: "db.m10_stream".into(),
            target: RouteTarget::DefaultPool,
            format: PayloadFormat::ArrowIpc,
            compression: Compression::None,
            row_count: 1,
            uncompressed_bytes: 16,
            created_at_unix_ms: 1,
            pinned_route: None,
        };
        outbox
            .append(NewOutboxEntry {
                metadata: meta,
                payload: sample_arrow_pair(id),
                durability: Durability::Relaxed,
                table_quota: rouse_store::TableQuota::default(),
                #[cfg(feature = "otel")]
                trace_context: None,
                columns: Vec::new(),
                body_kind: rouse_store::BodyKind::default(),
            })
            .await
            .unwrap();
    }

    let mut direct = ClickHouseHttpConfig::new(ch.url(), "default", "rouse-test");
    direct.max_concurrency = 8;
    let mut egress_cfg = EdgeEgressConfig::new(format!("http://{http_addr}"));
    egress_cfg.transport = EdgeTransportPreference::Meow;
    egress_cfg.discovery_timeout = Duration::from_millis(150);
    egress_cfg.negative_ttl = Duration::from_millis(50);
    egress_cfg.connect_timeout = Duration::from_millis(300);
    egress_cfg.reconnect_min = Duration::from_millis(20);
    egress_cfg.reconnect_max = Duration::from_millis(100);
    egress_cfg.failures_before_fallback = 2;
    egress_cfg.fallback_cooldown = Duration::from_millis(500);
    egress_cfg.fallback = Some(direct);

    // Важно: Edge поднимается ДО создания AutoEgress, чтобы фоновый актор сразу
    // обнаружил capabilities и не ушёл в стартовый fallback-cooldown.
    let mut edge1 = EdgeProcess::spawn(&config_path, http_addr, meow_addr).await;
    let auto = AutoEgress::new(egress_cfg).unwrap();
    let deadline = Instant::now() + Duration::from_secs(3);
    while auto.edge().discover().await.is_none() {
        assert!(Instant::now() < deadline, "AutoEgress не обнаружил Edge");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    let cancel = CancellationToken::new();
    let loop_ = DeliveryLoop::new(
        Arc::clone(&outbox),
        auto.clone(),
        DeliveryConfig {
            max_concurrency: 4,
            output_format: PayloadFormat::RowBinary,
            compression: Compression::Zstd { level: 1 },
            max_attempts: 40,
            initial_backoff: Duration::from_millis(10),
            max_backoff: Duration::from_millis(200),
            idle_poll_interval: Duration::from_millis(5),
            ..Default::default()
        },
        cancel.clone(),
    )
    .unwrap()
    .with_coalesce(rouse_agent::BatchingConfig {
        enabled: false,
        ..Default::default()
    });
    let stats = loop_.stats();
    let loop_handle = tokio::spawn(loop_.run());

    let wait_delivered = |target: u64| {
        let stats = Arc::clone(&stats);
        async move {
            let deadline = Instant::now() + Duration::from_secs(30);
            while stats.delivered() < target {
                assert!(stats.dlq() == 0, "батч попал в DLQ во время fault-теста");
                assert!(
                    Instant::now() < deadline,
                    "таймаут ожидания {target} доставленных батчей: delivered={}, retries={}",
                    stats.delivered(),
                    stats.retries()
                );
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        }
    };

    // Фаза A: обычная доставка через обнаруженный Edge по tcp-meow.
    wait_delivered(40).await;
    eprintln!("m10 e2e: 40 delivered via Edge in {:?}", t0.elapsed());

    // Фаза B: жёсткий SIGKILL Edge посреди потока и немедленный рестарт на тех же портах.
    edge1.kill_and_wait();
    let mut edge2 = EdgeProcess::spawn(&config_path, http_addr, meow_addr).await;
    wait_delivered(150).await;
    eprintln!(
        "m10 e2e: 150 delivered after SIGKILL+restart in {:?}",
        t0.elapsed()
    );

    // Фаза C: Edge остановлен -> AutoEgress/EdgeEgress переключаются на direct HTTP.
    edge2.kill_and_wait();
    wait_delivered(300).await;
    eprintln!(
        "m10 e2e: 300 delivered with Edge down (direct fallback) in {:?}",
        t0.elapsed()
    );

    // Фаза D: Edge снова поднят, остаток потока завершается.
    let edge3 = EdgeProcess::spawn(&config_path, http_addr, meow_addr).await;
    wait_delivered(total_batches).await;
    cancel.cancel();
    loop_handle.await.unwrap();
    assert_eq!(stats.delivered(), total_batches);
    assert_eq!(stats.dlq(), 0);
    assert_eq!(outbox.checkpoint().await.unwrap().pending_count, 0);

    // Проверяем данные в ClickHouse: ни одной потери и ни одного дубля.
    let (status, count) = ch.query("SELECT count() FROM db.m10_stream").await;
    assert_eq!(status, 200);
    assert_eq!(count.trim(), total_batches.to_string());
    let (status, uniq) = ch.query("SELECT uniqExact(id) FROM db.m10_stream").await;
    assert_eq!(status, 200);
    assert_eq!(
        uniq.trim(),
        total_batches.to_string(),
        "обнаружены дубли в CH"
    );
    let (status, sum) = ch.query("SELECT sum(value) FROM db.m10_stream").await;
    assert_eq!(status, 200);
    let expected_sum: u64 = (0..total_batches).map(|i| i * 10).sum();
    assert_eq!(sum.trim(), expected_sum.to_string());

    // Проверяем, что в query_log есть и записи через Edge, и прямые записи fallback.
    let (status, _) = ch.query("SYSTEM FLUSH LOGS").await;
    assert_eq!(status, 200);
    let (status, edge_inserts) = ch
        .query(
            "SELECT count() FROM system.query_log \
             WHERE type = 'QueryFinish' AND query_kind = 'Insert' \
             AND query LIKE 'INSERT INTO%db%m10_stream%' \
             AND query_id LIKE 'rouse-edge-%'",
        )
        .await;
    assert_eq!(status, 200);
    let (status, direct_inserts) = ch
        .query(
            "SELECT count() FROM system.query_log \
             WHERE type = 'QueryFinish' AND query_kind = 'Insert' \
             AND query LIKE 'INSERT INTO%db%m10_stream%' \
             AND query_id LIKE 'rouse-%-%-%' AND query_id NOT LIKE 'rouse-edge-%'",
        )
        .await;
    assert_eq!(status, 200);
    let edge_inserts: u64 = edge_inserts.trim().parse().unwrap_or(0);
    let direct_inserts: u64 = direct_inserts.trim().parse().unwrap_or(0);
    eprintln!(
        "m10 e2e: query_log edge_inserts={edge_inserts} direct_inserts={direct_inserts} retries={} in {:?}",
        stats.retries(),
        t0.elapsed()
    );
    assert!(
        edge_inserts >= 40,
        "ожидались INSERT через Edge: {edge_inserts}"
    );
    assert!(
        direct_inserts >= 100,
        "ожидались прямые INSERT при остановке Edge: {direct_inserts}"
    );

    edge3.stop_gracefully().await;
    auto.edge().shutdown().await;
}
