//! Общие хелперы живых OpenTelemetry E2E-тестов (Этап 4, WP5):
//! in-process OTLP/gRPC коллектор на `opentelemetry-proto`, mock ClickHouse HTTP
//! и управление процессами `rouse-agent` / `rouse-edge`.
#![allow(dead_code)]

use std::convert::Infallible;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper::service::service_fn;
use hyper::{Request, Response, StatusCode};
use hyper_util::rt::TokioIo;
use opentelemetry_proto::tonic::collector::trace::v1::trace_service_server::{
    TraceService, TraceServiceServer,
};
use opentelemetry_proto::tonic::collector::trace::v1::{
    ExportTraceServiceRequest, ExportTraceServiceResponse,
};
use opentelemetry_proto::tonic::common::v1::any_value::Value as OtlpValue;
use opentelemetry_proto::tonic::trace::v1::Span as OtlpSpan;
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinHandle;
use tokio_stream::wrappers::TcpListenerStream;
use tokio_util::sync::CancellationToken;

/// Значение атрибута OTLP-спана.
#[derive(Debug, Clone, PartialEq)]
pub enum AttrValue {
    Str(String),
    Int(i64),
    Bool(bool),
    Other(String),
}

impl AttrValue {
    pub fn as_str(&self) -> Option<&str> {
        match self {
            Self::Str(value) => Some(value),
            _ => None,
        }
    }

    pub fn as_i64(&self) -> Option<i64> {
        match self {
            Self::Int(value) => Some(*value),
            _ => None,
        }
    }

    pub fn as_bool(&self) -> Option<bool> {
        match self {
            Self::Bool(value) => Some(*value),
            _ => None,
        }
    }
}

/// Спан, полученный коллектором по OTLP/gRPC.
#[derive(Debug, Clone)]
pub struct CollectedSpan {
    pub service_name: String,
    pub trace_id: [u8; 16],
    pub span_id: [u8; 8],
    pub parent_span_id: [u8; 8],
    pub name: String,
    pub kind: i32,
    pub start_time_unix_nano: u64,
    pub end_time_unix_nano: u64,
    pub attributes: Vec<(String, AttrValue)>,
    pub links: Vec<([u8; 16], [u8; 8])>,
    pub events: Vec<String>,
}

impl CollectedSpan {
    pub fn trace_id_hex(&self) -> String {
        hex_lower(&self.trace_id)
    }

    pub fn span_id_hex(&self) -> String {
        hex_lower(&self.span_id)
    }

    pub fn parent_span_id_hex(&self) -> String {
        hex_lower(&self.parent_span_id)
    }

    pub fn attr(&self, key: &str) -> Option<&str> {
        self.attributes
            .iter()
            .find(|(k, _)| k == key)
            .and_then(|(_, v)| v.as_str())
    }

    pub fn attr_i64(&self, key: &str) -> Option<i64> {
        self.attributes
            .iter()
            .find(|(k, _)| k == key)
            .and_then(|(_, v)| v.as_i64())
    }

    pub fn attr_bool(&self, key: &str) -> Option<bool> {
        self.attributes
            .iter()
            .find(|(k, _)| k == key)
            .and_then(|(_, v)| v.as_bool())
    }
}

pub fn hex_lower(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        out.push(HEX[(b >> 4) as usize] as char);
        out.push(HEX[(b & 0x0f) as usize] as char);
    }
    out
}

pub fn unhex_nibble(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

pub fn unhex<const N: usize>(s: &str) -> Option<[u8; N]> {
    let raw = s.as_bytes();
    if raw.len() != N * 2 {
        return None;
    }
    let mut out = [0u8; N];
    for (idx, chunk) in raw.as_chunks::<2>().0.iter().enumerate() {
        out[idx] = (unhex_nibble(chunk[0])? << 4) | unhex_nibble(chunk[1])?;
    }
    Some(out)
}

/// Извлекает `(trace_id, parent_id)` из W3C `traceparent`.
pub fn parse_traceparent(value: &str) -> Option<([u8; 16], [u8; 8])> {
    let mut parts = value.split('-');
    let _version = parts.next()?;
    let trace_id = unhex::<16>(parts.next()?)?;
    let parent_id = unhex::<8>(parts.next()?)?;
    let _flags = parts.next()?;
    if parts.next().is_some() {
        return None;
    }
    Some((trace_id, parent_id))
}

#[derive(Debug, Clone)]
struct OtlpReceiver {
    spans: Arc<Mutex<Vec<CollectedSpan>>>,
}

#[tonic::async_trait]
impl TraceService for OtlpReceiver {
    async fn export(
        &self,
        request: tonic::Request<ExportTraceServiceRequest>,
    ) -> Result<tonic::Response<ExportTraceServiceResponse>, tonic::Status> {
        let req = request.into_inner();
        let mut collected = Vec::new();
        for resource_spans in req.resource_spans {
            let service_name = resource_spans
                .resource
                .as_ref()
                .and_then(|r| r.attributes.iter().find(|kv| kv.key == "service.name"))
                .and_then(|kv| kv.value.as_ref())
                .and_then(|v| match &v.value {
                    Some(OtlpValue::StringValue(s)) => Some(s.clone()),
                    _ => None,
                })
                .unwrap_or_default();
            for scope_spans in resource_spans.scope_spans {
                for span in scope_spans.spans {
                    if let Some(span) = convert_span(&service_name, span) {
                        collected.push(span);
                    }
                }
            }
        }
        if !collected.is_empty() {
            self.spans.lock().unwrap().extend(collected);
        }
        Ok(tonic::Response::new(ExportTraceServiceResponse {
            partial_success: None,
        }))
    }
}

fn convert_span(service_name: &str, span: OtlpSpan) -> Option<CollectedSpan> {
    let trace_id = <[u8; 16]>::try_from(span.trace_id.as_slice()).ok()?;
    let span_id = <[u8; 8]>::try_from(span.span_id.as_slice()).ok()?;
    let parent_span_id = if span.parent_span_id.is_empty() {
        [0u8; 8]
    } else {
        <[u8; 8]>::try_from(span.parent_span_id.as_slice()).ok()?
    };
    let attributes = span
        .attributes
        .into_iter()
        .filter_map(|kv| {
            let value = kv.value?.value?;
            let rendered = match value {
                OtlpValue::StringValue(s) => AttrValue::Str(s),
                OtlpValue::IntValue(i) => AttrValue::Int(i),
                OtlpValue::BoolValue(b) => AttrValue::Bool(b),
                OtlpValue::DoubleValue(d) => AttrValue::Other(d.to_string()),
                OtlpValue::BytesValue(b) => AttrValue::Other(format!("bytes:{}", b.len())),
                other => AttrValue::Other(format!("{other:?}")),
            };
            Some((kv.key, rendered))
        })
        .collect();
    let links = span
        .links
        .into_iter()
        .filter_map(|link| {
            let tid = <[u8; 16]>::try_from(link.trace_id.as_slice()).ok()?;
            let sid = <[u8; 8]>::try_from(link.span_id.as_slice()).ok()?;
            Some((tid, sid))
        })
        .collect();
    let events = span.events.into_iter().map(|e| e.name).collect();
    Some(CollectedSpan {
        service_name: service_name.to_owned(),
        trace_id,
        span_id,
        parent_span_id,
        name: span.name,
        kind: span.kind,
        start_time_unix_nano: span.start_time_unix_nano,
        end_time_unix_nano: span.end_time_unix_nano,
        attributes,
        links,
        events,
    })
}

/// In-process OTLP/gRPC trace collector на эфемерном loopback-порту.
pub struct OtlpCollector {
    addr: SocketAddr,
    spans: Arc<Mutex<Vec<CollectedSpan>>>,
    cancel: CancellationToken,
    handle: JoinHandle<()>,
}

impl OtlpCollector {
    pub async fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let spans = Arc::new(Mutex::new(Vec::new()));
        let cancel = CancellationToken::new();
        let receiver = OtlpReceiver {
            spans: Arc::clone(&spans),
        };
        let incoming = TcpListenerStream::new(listener);
        let shutdown = cancel.clone().cancelled_owned();
        let handle = tokio::spawn(async move {
            let _ = tonic::transport::Server::builder()
                .add_service(TraceServiceServer::new(receiver))
                .serve_with_incoming_shutdown(incoming, shutdown)
                .await;
        });
        Self {
            addr,
            spans,
            cancel,
            handle,
        }
    }

    pub fn addr(&self) -> SocketAddr {
        self.addr
    }

    pub fn endpoint(&self) -> String {
        format!("http://{}", self.addr)
    }

    pub fn spans(&self) -> Vec<CollectedSpan> {
        self.spans.lock().unwrap().clone()
    }

    pub fn spans_for_trace(&self, trace_id_hex: &str) -> Vec<CollectedSpan> {
        self.spans
            .lock()
            .unwrap()
            .iter()
            .filter(|s| s.trace_id_hex() == trace_id_hex)
            .cloned()
            .collect()
    }

    pub async fn wait_for_trace(&self, trace_id_hex: &str, min_spans: usize) -> Vec<CollectedSpan> {
        self.wait_until(Duration::from_secs(10), || {
            let spans = self.spans_for_trace(trace_id_hex);
            (spans.len() >= min_spans).then_some(spans)
        })
        .await
    }

    pub async fn wait_until<T>(
        &self,
        timeout: Duration,
        mut predicate: impl FnMut() -> Option<T>,
    ) -> T {
        let deadline = Instant::now() + timeout;
        loop {
            if let Some(value) = predicate() {
                return value;
            }
            assert!(
                Instant::now() < deadline,
                "таймаут ожидания условия коллектора"
            );
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    }

    pub async fn shutdown(self) {
        self.cancel.cancel();
        let _ = self.handle.await;
    }
}

/// Записанный HTTP-запрос к mock ClickHouse.
#[derive(Debug, Clone)]
pub struct RecordedChRequest {
    pub query_id: Option<String>,
    pub log_comment: Option<String>,
    pub traceparent: Option<String>,
    pub query: Option<String>,
    pub body: Bytes,
}

impl RecordedChRequest {
    pub fn param(&self, key: &str) -> Option<String> {
        self.query
            .as_deref()
            .into_iter()
            .flat_map(|q| q.split('&'))
            .filter_map(|pair| {
                let (k, v) = pair.split_once('=').unwrap_or((pair, ""));
                (k == key).then(|| percent_decode(v))
            })
            .next()
    }
}

pub fn percent_decode(raw: &str) -> String {
    let bytes = raw.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'+' => {
                out.push(b' ');
                i += 1;
            }
            b'%' if i + 2 < bytes.len() => {
                if let (Some(hi), Some(lo)) =
                    (unhex_nibble(bytes[i + 1]), unhex_nibble(bytes[i + 2]))
                {
                    out.push((hi << 4) | lo);
                    i += 3;
                } else {
                    out.push(b'%');
                    i += 1;
                }
            }
            b => {
                out.push(b);
                i += 1;
            }
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

/// Mock ClickHouse HTTP с поддержкой временной выдачи `503` для сценария restart Agent.
pub struct MockClickHouse {
    addr: SocketAddr,
    requests: Arc<Mutex<Vec<RecordedChRequest>>>,
    fail_503: Arc<AtomicBool>,
    cancel: CancellationToken,
    handle: JoinHandle<()>,
}

impl MockClickHouse {
    pub async fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let requests = Arc::new(Mutex::new(Vec::new()));
        let fail_503 = Arc::new(AtomicBool::new(false));
        let cancel = CancellationToken::new();
        let child = cancel.child_token();
        let task_requests = Arc::clone(&requests);
        let task_fail = Arc::clone(&fail_503);
        let handle = tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = child.cancelled() => break,
                    accepted = listener.accept() => {
                        let Ok((stream, _)) = accepted else { continue };
                        let reqs = Arc::clone(&task_requests);
                        let fail = Arc::clone(&task_fail);
                        tokio::spawn(async move {
                            let svc = service_fn(move |req: Request<Incoming>| {
                                let reqs = Arc::clone(&reqs);
                                let fail = Arc::clone(&fail);
                                async move { handle_mock_ch(req, reqs, fail).await }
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
            requests,
            fail_503,
            cancel,
            handle,
        }
    }

    pub fn url(&self) -> String {
        format!("http://{}", self.addr)
    }

    pub fn set_fail_503(&self, fail: bool) {
        self.fail_503.store(fail, Ordering::SeqCst);
    }

    pub fn requests(&self) -> Vec<RecordedChRequest> {
        self.requests.lock().unwrap().clone()
    }

    pub async fn wait_for_requests(&self, min_count: usize) -> Vec<RecordedChRequest> {
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            let reqs = self.requests();
            if reqs.len() >= min_count {
                return reqs;
            }
            assert!(
                Instant::now() < deadline,
                "mock ClickHouse не дождался {min_count} запросов (получено {})",
                reqs.len()
            );
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    }

    pub async fn shutdown(self) {
        self.cancel.cancel();
        let _ = self.handle.await;
    }
}

async fn handle_mock_ch(
    req: Request<Incoming>,
    requests: Arc<Mutex<Vec<RecordedChRequest>>>,
    fail_503: Arc<AtomicBool>,
) -> Result<Response<Full<Bytes>>, Infallible> {
    let query = req.uri().query().map(str::to_owned);
    let traceparent = req
        .headers()
        .get("traceparent")
        .and_then(|v| v.to_str().ok())
        .map(str::to_owned);
    let is_kill = query
        .as_deref()
        .map(|q| {
            percent_decode(q)
                .to_ascii_uppercase()
                .contains("KILL QUERY")
        })
        .unwrap_or(false);
    let body = req.into_body().collect().await.unwrap().to_bytes();
    if is_kill {
        return Ok(Response::new(Full::new(Bytes::new())));
    }
    let mut params = Vec::new();
    if let Some(q) = &query {
        for pair in q.split('&').filter(|p| !p.is_empty()) {
            let (k, v) = pair.split_once('=').unwrap_or((pair, ""));
            params.push((percent_decode(k), percent_decode(v)));
        }
    }
    let mut rec = RecordedChRequest {
        query_id: None,
        log_comment: None,
        traceparent,
        query: query.clone(),
        body,
    };
    for (k, v) in &params {
        match k.as_str() {
            "query_id" if rec.query_id.is_none() => rec.query_id = Some(v.clone()),
            "log_comment" if rec.log_comment.is_none() => rec.log_comment = Some(v.clone()),
            _ => {}
        }
    }
    requests.lock().unwrap().push(rec);
    if fail_503.load(Ordering::SeqCst) {
        let mut resp = Response::new(Full::new(Bytes::from_static(
            b"Code: 409. DB::Exception: injected temporary outage",
        )));
        *resp.status_mut() = StatusCode::SERVICE_UNAVAILABLE;
        return Ok(resp);
    }
    let mut resp = Response::new(Full::new(Bytes::new()));
    resp.headers_mut().insert(
        "x-clickhouse-summary",
        "{\"read_rows\":\"0\",\"read_bytes\":\"0\",\"written_rows\":\"2\",\"written_bytes\":\"16\",\"result_rows\":\"0\",\"result_bytes\":\"0\",\"elapsed_ns\":\"1000\"}"
            .parse()
            .unwrap(),
    );
    Ok(resp)
}

pub fn reserve_addr() -> SocketAddr {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    listener.local_addr().unwrap()
}

/// Путь к бинарю `rouse-edge` (собирается заранее: `cargo build -p rouse-edge --features otel`).
pub fn edge_bin() -> PathBuf {
    if let Ok(path) = std::env::var("ROUSE_EDGE_BIN") {
        return PathBuf::from(path);
    }
    Path::new(env!("CARGO_BIN_EXE_rouse-agent")).with_file_name("rouse-edge")
}

pub fn otel_toml(endpoint: &str, service_name: &str, extra: &str) -> String {
    format!(
        r#"
[otel]
enabled = true
endpoint = "{endpoint}"
protocol = "grpc"
service_name = "{service_name}"
sample_ratio = 1.0
{extra}"#
    )
}

pub const FAST_EXPORT_TOML: &str = "max_queue_size = 2048\nmax_export_batch_size = 128\nscheduled_delay_ms = 50\nexport_timeout_ms = 1000\nshutdown_timeout_ms = 1000\n";

pub fn write_agent_config(
    path: &Path,
    http_addr: SocketAddr,
    wal_dir: &Path,
    upstream_url: &str,
    otel_section: &str,
) {
    let config = format!(
        r#"generation = 1
listen_http = "{http_addr}"
outbox_dir = "{}"
max_outbox_bytes = 67108864

[ingress]
max_ingress_bytes = 4194304
max_in_flight_requests = 256
durability = "GroupSync"
retry_after_secs = 1

[routes."db.events"]
default_pool = "default"
policy = {{ type = "explicit" }}

[routes."db.events".pools.default]
compression = "None"
max_in_flight = 4

[[routes."db.events".pools.default.replicas]]
endpoint = "{upstream_url}"
weight = 1
{otel_section}"#,
        wal_dir.display(),
    );
    std::fs::write(path, config).unwrap();
}

pub fn write_edge_config(
    path: &Path,
    listen_addr: SocketAddr,
    upstream_url: &str,
    otel_section: &str,
) {
    let meow_addr = reserve_addr();
    let config = format!(
        r#"listen = "{listen_addr}"
listen_meow = "{meow_addr}"
upstream = "{upstream_url}"
upstream_username = "default"
upstream_password = ""
max_concurrent_requests = 64
max_batch_bytes = 16777216
max_buffer_bytes = 67108864
max_in_flight_batches = 256
max_in_flight_bytes = 67108864
admission_timeout_ms = 500
retry_after_secs = 1
upstream_timeout_secs = 30
{otel_section}"#,
    );
    std::fs::write(path, config).unwrap();
}

pub fn sample_arrow_ipc(rows: u64) -> Bytes {
    use arrow_array::{ArrayRef, Int64Array, RecordBatch, UInt64Array};
    use arrow_schema::{DataType, Field, Schema};

    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::UInt64, false),
        Field::new("value", DataType::Int64, false),
    ]));
    let cols: Vec<ArrayRef> = vec![
        Arc::new(UInt64Array::from(vec![rows])),
        Arc::new(Int64Array::from(vec![(rows as i64) * 10])),
    ];
    let batch = RecordBatch::try_new(schema, cols).unwrap();
    rouse_codec::arrow::encode_arrow_ipc(&batch).unwrap()
}

/// Обёртка над дочерним процессом с гарантированным завершением при панике теста.
pub struct ProcessGuard {
    pub child: Child,
    pub log_path: PathBuf,
    finished: bool,
}

impl ProcessGuard {
    pub fn spawn(bin: impl AsRef<Path>, config_path: &Path, log_path: &Path) -> Self {
        let bin = bin.as_ref();
        let log_file = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(log_path)
            .unwrap();
        let child = Command::new(bin)
            .arg("--config")
            .arg(config_path)
            .env("RUST_LOG", "info")
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::from(log_file))
            .spawn()
            .unwrap_or_else(|err| panic!("запуск {bin:?}: {err}"));
        Self {
            child,
            log_path: log_path.to_owned(),
            finished: false,
        }
    }

    pub fn logs(&self) -> String {
        std::fs::read_to_string(&self.log_path).unwrap_or_default()
    }

    pub async fn wait_ready(&mut self, addr: SocketAddr) {
        let deadline = Instant::now() + Duration::from_secs(15);
        while TcpStream::connect(addr).await.is_err() {
            if let Some(status) = self.child.try_wait().unwrap() {
                self.finished = true;
                panic!(
                    "процесс завершился до готовности ({status}):\n{}",
                    self.logs()
                );
            }
            assert!(
                Instant::now() < deadline,
                "процесс не поднялся на {addr} за 15 с:\n{}",
                self.logs()
            );
            tokio::time::sleep(Duration::from_millis(30)).await;
        }
    }

    pub async fn sigterm_and_wait(mut self) -> ExitStatus {
        let pid = self.child.id();
        let sent = Command::new("kill")
            .args(["-TERM", &pid.to_string()])
            .status()
            .unwrap();
        assert!(sent.success(), "kill -TERM {pid}");
        let waited = tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                if let Some(status) = self.child.try_wait().unwrap() {
                    return status;
                }
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        })
        .await;
        match waited {
            Ok(status) => {
                self.finished = true;
                status
            }
            Err(_) => {
                let logs = self.logs();
                let _ = self.child.kill();
                let _ = self.child.wait();
                self.finished = true;
                panic!("процесс {pid} не завершился по SIGTERM за 10 с:\n{logs}");
            }
        }
    }
}

impl Drop for ProcessGuard {
    fn drop(&mut self) {
        if !self.finished {
            let _ = self.child.kill();
            let _ = self.child.wait();
        }
    }
}

pub async fn http_push(
    addr: SocketAddr,
    path: &str,
    headers: &[(&str, &str)],
    body: &[u8],
) -> (StatusCode, hyper::HeaderMap, Bytes) {
    let stream = TcpStream::connect(addr).await.unwrap();
    let (mut sender, conn) = hyper::client::conn::http1::handshake(TokioIo::new(stream))
        .await
        .unwrap();
    tokio::spawn(async move {
        let _ = conn.await;
    });
    let mut builder = Request::builder()
        .method("POST")
        .uri(path)
        .header("host", addr.to_string())
        .header("content-type", "application/octet-stream");
    for (key, value) in headers {
        builder = builder.header(*key, *value);
    }
    let request = builder
        .body(Full::new(Bytes::copy_from_slice(body)))
        .unwrap();
    let response = sender.send_request(request).await.unwrap();
    let status = response.status();
    let response_headers = response.headers().clone();
    let body = response.into_body().collect().await.unwrap().to_bytes();
    (status, response_headers, body)
}
