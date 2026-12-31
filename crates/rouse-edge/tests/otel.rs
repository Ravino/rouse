//! Сквозные тесты OpenTelemetry-трассировки Rouse Edge и транспорта Agent ↔ Edge (WP3).
//!
//! Проверяют независимость stream-span от per-batch контекста `BatchFrame`,
//! формирование `log_comment` в ClickHouse и отсутствие сырых данных в экспортируемых спанах.

#![cfg(feature = "otel")]
#![forbid(unsafe_code)]

use std::convert::Infallible;
use std::net::SocketAddr;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper::service::service_fn;
use hyper::{Request, Response, StatusCode};
use hyper_util::rt::{TokioExecutor, TokioIo};
use hyper_util::server::conn::auto::Builder as AutoBuilder;
use opentelemetry::trace::{SpanId, SpanKind, TraceId, TracerProvider};
use opentelemetry_sdk::Resource;
use opentelemetry_sdk::error::OTelSdkResult;
use opentelemetry_sdk::trace::{
    BatchConfigBuilder, BatchSpanProcessor, Sampler, SdkTracerProvider, SpanData, SpanExporter,
};
use rouse_agent::edge::{EdgeEgress, EdgeEgressConfig, EdgeTransportPreference};
use rouse_agent::{Egress, EgressBatch, EgressTarget};
use rouse_core::{
    AckStatus, BatchId, BatchMetadata, BundleHash, Compression, DeliveryAck, Generation,
    PayloadFormat, RouteTarget, SchemaId, TraceContext,
};
use rouse_edge::proxy::EdgeBody;
use rouse_edge::{EdgeCapabilities, EdgeConfig, EdgeServer};
use rouse_proto::v1;
use tokio::net::TcpListener;
use tokio::task::JoinHandle;
use tokio_stream::wrappers::ReceiverStream;
use tokio_util::sync::CancellationToken;
use tracing_opentelemetry::OpenTelemetryLayer;
use tracing_subscriber::Registry;
use tracing_subscriber::layer::SubscriberExt;

#[derive(Debug, Clone)]
struct RecordedChRequest {
    params: Vec<(String, String)>,
    traceparent: Option<String>,
    body: Bytes,
}

impl RecordedChRequest {
    fn param(&self, key: &str) -> Option<&str> {
        self.params
            .iter()
            .find(|(k, _)| k == key)
            .map(|(_, v)| v.as_str())
    }
}

#[derive(Debug, Default)]
struct MemoryExporter(Mutex<Vec<SpanData>>);

impl MemoryExporter {
    fn spans(&self) -> Vec<SpanData> {
        self.0.lock().unwrap().clone()
    }

    fn clear(&self) {
        self.0.lock().unwrap().clear();
    }
}

#[derive(Debug, Clone)]
struct SharedExporter(Arc<MemoryExporter>);

impl SpanExporter for SharedExporter {
    fn export(
        &self,
        batch: Vec<SpanData>,
    ) -> impl std::future::Future<Output = OTelSdkResult> + Send {
        self.0.0.lock().unwrap().extend(batch);
        std::future::ready(Ok(()))
    }
}

fn init_test_tracing() -> Arc<MemoryExporter> {
    static EXPORTER: OnceLock<Arc<MemoryExporter>> = OnceLock::new();
    EXPORTER
        .get_or_init(|| {
            let exporter = Arc::new(MemoryExporter::default());
            let processor = BatchSpanProcessor::builder(SharedExporter(Arc::clone(&exporter)))
                .with_batch_config(
                    BatchConfigBuilder::default()
                        .with_max_export_batch_size(64)
                        .with_scheduled_delay(Duration::from_millis(20))
                        .build(),
                )
                .build();
            let provider = SdkTracerProvider::builder()
                .with_span_processor(processor)
                .with_sampler(Sampler::ParentBased(Box::new(Sampler::TraceIdRatioBased(
                    1.0,
                ))))
                .with_resource(Resource::builder().with_service_name("rouse-edge").build())
                .build();
            let subscriber = Registry::default()
                .with(tracing_subscriber::EnvFilter::new("rouse=trace"))
                .with(OpenTelemetryLayer::new(provider.tracer("rouse")));
            tracing::subscriber::set_global_default(subscriber)
                .expect("глобальный tracing subscriber в тестовом процессе");
            // Держим провайдер живым до конца процесса.
            Box::leak(Box::new(provider));
            exporter
        })
        .clone()
}

async fn wait_for_spans(exporter: &MemoryExporter, min_count: usize) -> Vec<SpanData> {
    for _ in 0..100 {
        let spans = exporter.spans();
        if spans.len() >= min_count {
            return spans;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    exporter.spans()
}

async fn wait_for_named_spans(
    exporter: &MemoryExporter,
    trace_id: TraceId,
    names: &[&str],
) -> Vec<SpanData> {
    for _ in 0..100 {
        let spans = exporter.spans();
        let matched: Vec<_> = spans
            .into_iter()
            .filter(|s| s.span_context.trace_id() == trace_id && names.contains(&s.name.as_ref()))
            .collect();
        if matched.len() >= names.len() {
            return matched;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let matched: Vec<_> = exporter
        .spans()
        .into_iter()
        .filter(|s| s.span_context.trace_id() == trace_id && names.contains(&s.name.as_ref()))
        .collect();
    panic!("не все ожидаемые спаны {names:?} экспортированы для {trace_id}: {matched:?}");
}

struct MockCh {
    addr: SocketAddr,
    requests: Arc<Mutex<Vec<RecordedChRequest>>>,
    fail_insert: Arc<std::sync::atomic::AtomicBool>,
    cancel: CancellationToken,
    handle: JoinHandle<()>,
}

impl MockCh {
    async fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let requests = Arc::new(Mutex::new(Vec::new()));
        let fail_insert = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let cancel = CancellationToken::new();
        let child = cancel.child_token();
        let task_requests = Arc::clone(&requests);
        let task_fail = Arc::clone(&fail_insert);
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
            fail_insert,
            cancel,
            handle,
        }
    }

    fn url(&self) -> String {
        format!("http://{}", self.addr)
    }

    fn requests(&self) -> Vec<RecordedChRequest> {
        self.requests.lock().unwrap().clone()
    }

    async fn shutdown(self) {
        self.cancel.cancel();
        let _ = self.handle.await;
    }
}

fn decode_param(raw: &str) -> String {
    let mut out = Vec::with_capacity(raw.len());
    let bytes = raw.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'+' => out.push(b' '),
            b'%' if i + 2 < bytes.len() => {
                if let Ok(b) = u8::from_str_radix(&raw[i + 1..i + 3], 16) {
                    out.push(b);
                    i += 2;
                } else {
                    out.push(b'%');
                }
            }
            b => out.push(b),
        }
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn parse_params(query: Option<&str>) -> Vec<(String, String)> {
    query
        .unwrap_or_default()
        .split('&')
        .filter(|p| !p.is_empty())
        .map(|pair| {
            let (k, v) = pair.split_once('=').unwrap_or((pair, ""));
            (decode_param(k), decode_param(v))
        })
        .collect()
}

async fn handle_mock_ch(
    req: Request<Incoming>,
    requests: Arc<Mutex<Vec<RecordedChRequest>>>,
    fail_insert: Arc<std::sync::atomic::AtomicBool>,
) -> Result<Response<Full<Bytes>>, Infallible> {
    let params = parse_params(req.uri().query());
    let traceparent = req
        .headers()
        .get("traceparent")
        .and_then(|v| v.to_str().ok())
        .map(str::to_owned);
    let is_kill = params
        .iter()
        .any(|(k, v)| k == "query" && v.to_ascii_uppercase().starts_with("KILL QUERY"));
    let body = req.into_body().collect().await.unwrap().to_bytes();
    if is_kill {
        return Ok(Response::new(Full::new(Bytes::new())));
    }
    requests.lock().unwrap().push(RecordedChRequest {
        params,
        traceparent,
        body,
    });
    if fail_insert.load(Ordering::SeqCst) {
        let mut resp = Response::new(Full::new(Bytes::from_static(
            b"Code: 60. DB::Exception: Table db.super_secret_table does not exist",
        )));
        *resp.status_mut() = StatusCode::BAD_REQUEST;
        resp.headers_mut()
            .insert("x-clickhouse-exception-code", "60".parse().unwrap());
        return Ok(resp);
    }
    let mut resp = Response::new(Full::new(Bytes::new()));
    resp.headers_mut().insert(
        "x-clickhouse-summary",
        "{\"written_rows\":\"2\",\"elapsed_ns\":\"1000\"}"
            .parse()
            .unwrap(),
    );
    Ok(resp)
}

struct TestEdge {
    http_addr: SocketAddr,
    cancel: CancellationToken,
    task: JoinHandle<()>,
}

async fn start_edge(ch_url: &str) -> TestEdge {
    let mut cfg = EdgeConfig::default_with_upstream(ch_url);
    cfg.listen = "127.0.0.1:0".parse().unwrap();
    cfg.listen_meow = None;
    let server = EdgeServer::bind(cfg).await.unwrap();
    let http_addr = server.handle().http_addr;
    let cancel = CancellationToken::new();
    let child = cancel.child_token();
    let task = tokio::spawn(async move {
        let _ = server.run(child).await;
    });
    TestEdge {
        http_addr,
        cancel,
        task,
    }
}

impl TestEdge {
    async fn shutdown(self) {
        self.cancel.cancel();
        let _ = tokio::time::timeout(Duration::from_secs(3), self.task).await;
    }
}

fn sample_meta(stream: &str) -> BatchMetadata {
    BatchMetadata {
        batch_id: BatchId::new(),
        bundle_hash: BundleHash::ZERO,
        schema_id: SchemaId(1),
        schema_generation: Generation::INITIAL,
        route_generation: Generation::INITIAL,
        stream: stream.to_owned(),
        target: RouteTarget::DefaultPool,
        format: PayloadFormat::Native,
        compression: Compression::None,
        row_count: 2,
        uncompressed_bytes: 18,
        created_at_unix_ms: 1,
        pinned_route: None,
    }
}

fn batch_frame(meta: &BatchMetadata, sequence: u64, traceparent: &str) -> v1::StreamRequest {
    v1::StreamRequest {
        body: Some(v1::stream_request::Body::Batch(v1::BatchFrame {
            metadata: Some(meta.into()),
            payload: b"0123456789abcdefgh".to_vec(),
            sequence,
            traceparent: traceparent.to_owned(),
            tracestate: String::new(),
            sql_query: format!("INSERT INTO {} FORMAT RowBinary", meta.stream),
            query_params: Vec::new(),
        })),
    }
}

fn find_attr<'a>(span: &'a SpanData, key: &str) -> Option<&'a opentelemetry::Value> {
    span.attributes
        .iter()
        .find(|kv| kv.key.as_str() == key)
        .map(|kv| &kv.value)
}

#[tokio::test]
async fn raw_grpc_stream_separates_batch_traces_and_sets_log_comment() {
    let _serial = lock_exporter().await;
    let exporter = init_test_tracing();
    exporter.clear();
    let ch = MockCh::start().await;
    let edge = start_edge(&ch.url()).await;

    let channel = tonic::transport::Endpoint::from_shared(format!("http://{}", edge.http_addr))
        .unwrap()
        .connect()
        .await
        .unwrap();
    let mut client = v1::rouse_edge_client::RouseEdgeClient::new(channel);

    let stream_tp = "00-11111111111111111111111111111111-2222222222222222-01";
    let batch_a_tp = "00-aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-bbbbbbbbbbbbbbbb-01";
    let batch_b_tp = "00-cccccccccccccccccccccccccccccccc-dddddddddddddddd-01";
    let unsampled_tp = "00-eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee-ffffffffffffffff-00";

    let (tx, rx) = tokio::sync::mpsc::channel(8);
    let mut req = tonic::Request::new(tokio_stream::wrappers::ReceiverStream::new(rx));
    req.metadata_mut()
        .insert("traceparent", stream_tp.parse().unwrap());
    let response = client.stream(req).await.unwrap();
    let mut incoming = response.into_inner();

    let grant = incoming.message().await.unwrap().unwrap();
    assert!(matches!(
        grant.body,
        Some(v1::stream_response::Body::Grant(_))
    ));

    tx.send(batch_frame(&sample_meta("db.t"), 1, batch_a_tp))
        .await
        .unwrap();
    tx.send(batch_frame(&sample_meta("db.t"), 2, batch_b_tp))
        .await
        .unwrap();
    tx.send(batch_frame(&sample_meta("db.t"), 3, ""))
        .await
        .unwrap();
    // Битый traceparent не отклоняет кадр: создаётся новый root.
    tx.send(batch_frame(&sample_meta("db.t"), 4, "not-a-traceparent"))
        .await
        .unwrap();
    tx.send(batch_frame(&sample_meta("db.t"), 5, unsampled_tp))
        .await
        .unwrap();

    for expected_seq in 1..=5 {
        let msg = incoming.message().await.unwrap().unwrap();
        match msg.body {
            Some(v1::stream_response::Body::Ack(ack)) => {
                assert_eq!(ack.sequence, expected_seq);
                assert_eq!(
                    ack.status,
                    v1::AckStatus::Delivered as i32,
                    "ACK должен быть Delivered: {ack:?}"
                );
            }
            other => panic!("ожидался Ack для {expected_seq}, получен {other:?}"),
        }
    }
    // Закрываем отправляющую половину только после получения всех ACK,
    // чтобы не отменять активные запросы штатным half-close.
    drop(tx);

    let reqs = ch.requests();
    let inserts: Vec<_> = reqs
        .iter()
        .filter(|r| r.param("query").is_some_and(|q| q.starts_with("INSERT")))
        .collect();
    assert_eq!(inserts.len(), 5);
    let stream_tid = TraceId::from_bytes([0x11; 16]);
    let mut own_tids = vec![stream_tid];
    for r in &inserts {
        let tp = r.traceparent.as_deref().expect("traceparent в CH");
        let trace_hex = tp.split('-').nth(1).expect("trace-id в traceparent");
        let mut bytes = [0u8; 16];
        for (idx, chunk) in trace_hex.as_bytes().as_chunks::<2>().0.iter().enumerate() {
            let s = std::str::from_utf8(chunk).unwrap();
            bytes[idx] = u8::from_str_radix(s, 16).unwrap();
        }
        own_tids.push(TraceId::from_bytes(bytes));
    }
    let mut spans = Vec::new();
    for _ in 0..100 {
        spans = exporter
            .spans()
            .into_iter()
            .filter(|s| own_tids.contains(&s.span_context.trace_id()))
            .collect();
        if spans.len() >= 9 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let stream_spans: Vec<_> = spans
        .iter()
        .filter(|s| s.name == "rouse.edge.stream")
        .collect();
    assert_eq!(stream_spans.len(), 1);
    let stream_span = stream_spans[0];
    assert_eq!(stream_span.span_context.trace_id(), stream_tid);
    assert_eq!(stream_span.span_kind, SpanKind::Server);

    let batch_spans: Vec<_> = spans
        .iter()
        .filter(|s| s.name == "rouse.edge.batch")
        .collect();
    assert_eq!(
        batch_spans.len(),
        4,
        "unsampled батч не должен экспортироваться"
    );
    let batch_a = batch_spans
        .iter()
        .find(|s| s.span_context.trace_id() == TraceId::from_bytes([0xaa; 16]))
        .expect("батч A в своём trace");
    let batch_b = batch_spans
        .iter()
        .find(|s| s.span_context.trace_id() == TraceId::from_bytes([0xcc; 16]))
        .expect("батч B в своём trace");
    assert_eq!(batch_a.parent_span_id, SpanId::from_bytes([0xbb; 8]));
    assert_eq!(batch_b.parent_span_id, SpanId::from_bytes([0xdd; 8]));
    assert_ne!(batch_a.parent_span_id, stream_span.span_context.span_id());
    assert_ne!(batch_b.parent_span_id, stream_span.span_context.span_id());

    let attempts: Vec<_> = spans
        .iter()
        .filter(|s| s.name == "rouse.ch_insert_attempt")
        .collect();
    assert_eq!(attempts.len(), 4);
    let attempt_a = attempts
        .iter()
        .find(|s| s.span_context.trace_id() == TraceId::from_bytes([0xaa; 16]))
        .unwrap();
    let attempt_b = attempts
        .iter()
        .find(|s| s.span_context.trace_id() == TraceId::from_bytes([0xcc; 16]))
        .unwrap();
    assert_eq!(attempt_a.parent_span_id, batch_a.span_context.span_id());
    assert_eq!(attempt_b.parent_span_id, batch_b.span_context.span_id());

    let insert_a = inserts
        .iter()
        .find(|r| {
            r.traceparent
                .as_deref()
                .is_some_and(|tp| tp.starts_with("00-aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-"))
        })
        .expect("CH получил traceparent контекста attempt A");
    let expected_comment_a = format!(
        "rouse_trace=aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa;rouse_span={:016x}",
        u64::from_be_bytes(attempt_a.span_context.span_id().to_bytes())
    );
    assert_eq!(
        insert_a.param("log_comment"),
        Some(expected_comment_a.as_str())
    );
    let expected_comment_b = format!(
        "rouse_trace=cccccccccccccccccccccccccccccccc;rouse_span={:016x}",
        u64::from_be_bytes(attempt_b.span_context.span_id().to_bytes())
    );
    let insert_b = inserts
        .iter()
        .find(|r| r.param("log_comment") == Some(expected_comment_b.as_str()))
        .expect("log_comment батча B совпадает с его attempt");
    assert!(!insert_b.param("query_id").unwrap().is_empty());

    let unsampled_insert = inserts
        .iter()
        .find(|r| r.param("log_comment").is_none())
        .expect("unsampled INSERT не имеет log_comment");
    let unsampled_outbound = unsampled_insert
        .traceparent
        .as_deref()
        .expect("unsampled traceparent");
    assert!(
        unsampled_outbound.starts_with("00-eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee-")
            && unsampled_outbound.ends_with("-00"),
        "unsampled-контекст передаётся с флагом -00 и span_id дочернего attempt: {unsampled_outbound}"
    );

    let req_ids: Vec<_> = inserts
        .iter()
        .map(|r| r.param("query_id").unwrap().to_owned())
        .collect();
    let mut unique_ids = req_ids.clone();
    unique_ids.sort();
    unique_ids.dedup();
    assert_eq!(
        unique_ids.len(),
        req_ids.len(),
        "query_id уникален на каждую попытку"
    );
    assert!(!req_ids.iter().any(String::is_empty));

    edge.shutdown().await;
    ch.shutdown().await;
}

#[tokio::test]
async fn agent_edge_egress_injects_attempt_context_per_batch() {
    let _serial = lock_exporter().await;
    let exporter = init_test_tracing();
    exporter.clear();
    let ch = MockCh::start().await;
    let edge = start_edge(&ch.url()).await;

    let mut cfg = EdgeEgressConfig::new(format!("http://{}", edge.http_addr));
    cfg.transport = EdgeTransportPreference::Grpc;
    cfg.meow_endpoint = None;
    let egress = EdgeEgress::new(cfg).unwrap();
    egress.discover().await.expect("capabilities Edge");

    let trace_a = TraceContext::from_w3c(
        "00-33333333333333333333333333333333-4444444444444444-01",
        None,
    )
    .unwrap();
    let trace_b = TraceContext::from_w3c(
        "00-55555555555555555555555555555555-6666666666666666-01",
        None,
    )
    .unwrap();

    let send_a = egress.send(
        EgressBatch::new(
            sample_meta("db.t"),
            Bytes::from_static(b"0123456789abcdefgh"),
            0,
            EgressTarget::RouseEdge,
        )
        .with_trace(Some(trace_a.clone()), None),
    );
    let ack_a = send_a.await.unwrap();
    assert_eq!(ack_a.status, AckStatus::Delivered);

    let send_b = egress.send(
        EgressBatch::new(
            sample_meta("db.t"),
            Bytes::from_static(b"0123456789abcdefgh"),
            0,
            EgressTarget::RouseEdge,
        )
        .with_trace(Some(trace_b.clone()), None),
    );
    let ack_b = send_b.await.unwrap();
    assert_eq!(ack_b.status, AckStatus::Delivered);

    egress.shutdown().await;
    let spans = wait_for_spans(&exporter, 5).await;
    let own_tids = [
        TraceId::from_bytes([0x33; 16]),
        TraceId::from_bytes([0x55; 16]),
    ];
    let edge_batches: Vec<_> = spans
        .iter()
        .filter(|s| s.name == "rouse.edge.batch" && own_tids.contains(&s.span_context.trace_id()))
        .collect();
    assert_eq!(edge_batches.len(), 2);
    let batch_a = edge_batches
        .iter()
        .find(|s| s.span_context.trace_id() == TraceId::from_bytes([0x33; 16]))
        .unwrap();
    let batch_b = edge_batches
        .iter()
        .find(|s| s.span_context.trace_id() == TraceId::from_bytes([0x55; 16]))
        .unwrap();
    let agent_attempts: Vec<_> = spans
        .iter()
        .filter(|s| {
            s.name == "rouse.ch_insert_attempt"
                && find_attr(s, "rouse.agent_query_id").is_some()
                && own_tids.contains(&s.span_context.trace_id())
        })
        .collect();
    assert_eq!(agent_attempts.len(), 2);
    let attempt_a = agent_attempts
        .iter()
        .find(|s| s.span_context.trace_id() == TraceId::from_bytes([0x33; 16]))
        .unwrap();
    let attempt_b = agent_attempts
        .iter()
        .find(|s| s.span_context.trace_id() == TraceId::from_bytes([0x55; 16]))
        .unwrap();
    assert_eq!(batch_a.parent_span_id, attempt_a.span_context.span_id());
    assert_eq!(batch_b.parent_span_id, attempt_b.span_context.span_id());

    let client_streams: Vec<_> = spans
        .iter()
        .filter(|s| s.name == "rouse.edge.stream" && s.span_kind == SpanKind::Client)
        .collect();
    assert_eq!(client_streams.len(), 1);
    assert_ne!(
        client_streams[0].span_context.trace_id(),
        batch_a.span_context.trace_id()
    );
    assert_ne!(
        batch_a.parent_span_id,
        client_streams[0].span_context.span_id()
    );

    edge.shutdown().await;
    ch.shutdown().await;
}

#[tokio::test]
async fn http_proxy_merges_log_comment_and_marks_query_id_only_when_over_limit() {
    let _serial = lock_exporter().await;
    let exporter = init_test_tracing();
    exporter.clear();
    let ch = MockCh::start().await;
    let edge = start_edge(&ch.url()).await;
    let client = reqwest::Client::new();

    let incoming_tp = "00-77777777777777777777777777777777-8888888888888888-01";
    let resp = client
        .post(format!(
            "http://{}/?query=INSERT+INTO+db.t+FORMAT+Native&query_id=proxy-q1&log_comment=client_tag",
            edge.http_addr
        ))
        .header("traceparent", incoming_tp)
        .body("0123456789abcdefgh")
        .send()
        .await
        .unwrap();
    assert!(resp.status().is_success());
    assert!(resp.bytes().await.unwrap().is_empty());

    let spans = wait_for_named_spans(
        &exporter,
        TraceId::from_bytes([0x77; 16]),
        &["rouse.edge.http_proxy", "rouse.edge.clickhouse"],
    )
    .await;
    let http_proxy = spans
        .iter()
        .find(|s| s.name == "rouse.edge.http_proxy")
        .expect("http_proxy span");
    let clickhouse_proxy = spans
        .iter()
        .find(|s| s.name == "rouse.edge.clickhouse")
        .expect("clickhouse_proxy span");
    assert_eq!(
        http_proxy.span_context.trace_id(),
        TraceId::from_bytes([0x77; 16])
    );
    assert_eq!(http_proxy.parent_span_id, SpanId::from_bytes([0x88; 8]));
    assert_eq!(
        clickhouse_proxy.parent_span_id,
        http_proxy.span_context.span_id()
    );
    assert_eq!(
        find_attr(http_proxy, "http.request.method").map(ToString::to_string),
        Some("POST".to_owned())
    );
    assert!(
        find_attr(http_proxy, "url.path").is_none(),
        "динамический url.path не должен попадать в атрибуты из-за кардинальности"
    );
    assert_eq!(
        find_attr(clickhouse_proxy, "ch.query_id").map(ToString::to_string),
        Some("proxy-q1".to_owned())
    );

    let reqs = ch.requests();
    let proxied = reqs.last().unwrap();
    let expected_comment = format!(
        "client_tag;rouse_trace=77777777777777777777777777777777;rouse_span={:016x}",
        u64::from_be_bytes(clickhouse_proxy.span_context.span_id().to_bytes())
    );
    assert_eq!(
        proxied.param("log_comment"),
        Some(expected_comment.as_str())
    );
    let outbound_tp = proxied
        .traceparent
        .as_deref()
        .expect("outbound traceparent");
    assert!(outbound_tp.starts_with("00-77777777777777777777777777777777-"));
    assert!(!outbound_tp.ends_with("-8888888888888888-01"));

    // Превышение 1024 байт: клиентское значение не обрезается, ставится query_id_only.
    let long_comment = "y".repeat(1000);
    let resp2 = client
        .post(format!(
            "http://{}/?query=INSERT+INTO+db.t+FORMAT+Native&log_comment={long_comment}",
            edge.http_addr
        ))
        .header("traceparent", incoming_tp)
        .body("0123456789abcdefgh")
        .send()
        .await
        .unwrap();
    assert!(resp2.status().is_success());
    assert!(resp2.bytes().await.unwrap().is_empty());
    let spans2 = wait_for_spans(&exporter, 4).await;
    let clickhouse_proxy2 = spans2
        .iter()
        .filter(|s| s.name == "rouse.edge.clickhouse")
        .max_by_key(|s| s.end_time)
        .unwrap();
    assert_eq!(
        find_attr(clickhouse_proxy2, "rouse.trace_correlation").map(ToString::to_string),
        Some("query_id_only".to_owned())
    );
    let proxied2 = ch.requests().pop().unwrap();
    assert_eq!(proxied2.param("log_comment"), Some(long_comment.as_str()));

    // Unsampled входящий запрос не получает log_comment и не экспортируется.
    exporter.clear();
    let unsampled_tp = "00-99999999999999999999999999999999-aaaaaaaaaaaaaaaa-00";
    let resp3 = client
        .post(format!(
            "http://{}/?query=INSERT+INTO+db.t+FORMAT+Native",
            edge.http_addr
        ))
        .header("traceparent", unsampled_tp)
        .body("0123456789abcdefgh")
        .send()
        .await
        .unwrap();
    assert!(resp3.status().is_success());
    assert!(resp3.bytes().await.unwrap().is_empty());
    tokio::time::sleep(Duration::from_millis(80)).await;
    assert!(
        !exporter
            .spans()
            .iter()
            .any(|s| s.span_context.trace_id() == TraceId::from_bytes([0x99; 16])),
        "unsampled-запрос не должен экспортировать спаны"
    );
    let proxied3 = ch.requests().pop().unwrap();
    assert_eq!(proxied3.param("log_comment"), None);

    edge.shutdown().await;
    ch.shutdown().await;
}

#[tokio::test]
async fn exported_spans_never_leak_sql_payload_query_string_or_ch_error_body() {
    let _serial = lock_exporter().await;
    let exporter = init_test_tracing();
    exporter.clear();
    let ch = MockCh::start().await;
    ch.fail_insert.store(true, Ordering::SeqCst);
    let edge = start_edge(&ch.url()).await;

    let tp = "00-12121212121212121212121212121212-3434343434343434-01";
    let batch = batch_frame(&sample_meta("db.super_secret_table"), 1, tp);
    let channel = tonic::transport::Endpoint::from_shared(format!("http://{}", edge.http_addr))
        .unwrap()
        .connect()
        .await
        .unwrap();
    let mut client = v1::rouse_edge_client::RouseEdgeClient::new(channel);
    let (tx, rx) = tokio::sync::mpsc::channel(2);
    let mut req = tonic::Request::new(tokio_stream::wrappers::ReceiverStream::new(rx));
    req.metadata_mut()
        .insert("traceparent", tp.parse().unwrap());
    let response = client.stream(req).await.unwrap();
    let mut incoming = response.into_inner();
    let _ = incoming.message().await.unwrap().unwrap();
    tx.send(batch).await.unwrap();
    let ack = incoming.message().await.unwrap().unwrap();
    match ack.body {
        Some(v1::stream_response::Body::Ack(ack)) => {
            assert_eq!(
                ack.status,
                v1::AckStatus::Permanent as i32,
                "постоянная ошибка CH = Permanent"
            );
        }
        other => panic!("ожидался Ack, получен {other:?}"),
    }
    drop(tx);

    let mut spans = Vec::new();
    for _ in 0..100 {
        spans = exporter
            .spans()
            .into_iter()
            .filter(|s| s.span_context.trace_id() == TraceId::from_bytes([0x12; 16]))
            .collect();
        if spans.len() >= 3 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(
        spans.len(),
        3,
        "stream + batch + ch_insert_attempt: {:?}",
        spans
            .iter()
            .map(|s| (&s.name, s.span_context.trace_id(), &s.status))
            .collect::<Vec<_>>()
    );
    // Контроль: мок ClickHouse действительно получил секретные SQL, payload и query_id.
    let inserts = ch.requests();
    let received = inserts
        .iter()
        .find(|r| r.param("query").is_some_and(|q| q.starts_with("INSERT")))
        .expect("INSERT дошёл до ClickHouse");
    assert!(
        received
            .param("query")
            .unwrap()
            .contains("super_secret_table")
    );
    assert_eq!(received.body, Bytes::from_static(b"0123456789abcdefgh"));
    assert!(received.param("query_id").is_some_and(|q| !q.is_empty()));

    for span in &spans {
        let rendered = format!(
            "name={} attrs={:?} events={:?} status={:?}",
            span.name, span.attributes, span.events, span.status
        );
        for forbidden in [
            "super_secret_table",
            "0123456789abcdefgh",
            "query=",
            "INSERT INTO",
            "SELECT ",
            "traceparent",
            "tracestate",
        ] {
            assert!(
                !rendered.contains(forbidden),
                "спан {} содержит запрещённые данные ({forbidden}): {rendered}",
                span.name
            );
        }
    }

    edge.shutdown().await;
    ch.shutdown().await;
}

#[derive(Clone)]
struct FlakyEdge {
    connections: Arc<std::sync::atomic::AtomicUsize>,
    reject_discovery_on_drop: bool,
    discovery_rejected: Arc<std::sync::atomic::AtomicBool>,
    seen_frames: Arc<Mutex<Vec<(usize, String)>>>,
}

#[tonic::async_trait]
impl v1::rouse_edge_server::RouseEdge for FlakyEdge {
    async fn capabilities(
        &self,
        _request: tonic::Request<v1::CapabilitiesRequest>,
    ) -> Result<tonic::Response<v1::CapabilitiesResponse>, tonic::Status> {
        Ok(tonic::Response::new(
            EdgeCapabilities {
                transports: vec!["grpc-http2".to_owned()],
                ..EdgeCapabilities::default()
            }
            .into(),
        ))
    }

    type StreamStream =
        tokio_stream::wrappers::ReceiverStream<Result<v1::StreamResponse, tonic::Status>>;

    async fn stream(
        &self,
        request: tonic::Request<tonic::Streaming<v1::StreamRequest>>,
    ) -> Result<tonic::Response<Self::StreamStream>, tonic::Status> {
        let conn_idx = self.connections.fetch_add(1, Ordering::SeqCst) + 1;
        let (tx, rx) = tokio::sync::mpsc::channel(4);
        let seen = Arc::clone(&self.seen_frames);
        let reject = Arc::clone(&self.discovery_rejected);
        let reject_on_drop = self.reject_discovery_on_drop;
        tokio::spawn(async move {
            let mut incoming = request.into_inner();
            let grant = v1::StreamResponse {
                body: Some(v1::stream_response::Body::Grant(v1::Credits {
                    max_in_flight_batches: 8,
                    max_in_flight_bytes: 1 << 20,
                    sequence: 1,
                })),
            };
            if tx.send(Ok(grant)).await.is_err() {
                return;
            }
            while let Ok(Some(frame)) = incoming.message().await {
                let Some(v1::stream_request::Body::Batch(batch)) = frame.body else {
                    continue;
                };
                seen.lock()
                    .unwrap()
                    .push((conn_idx, batch.traceparent.clone()));
                if conn_idx == 1 {
                    // Разрыв после первого `BatchFrame` до ACK: закрываем исходящий поток.
                    if reject_on_drop {
                        reject.store(true, Ordering::SeqCst);
                    }
                    return;
                }
                let Some(meta) = batch.metadata else { continue };
                let Ok(meta) = BatchMetadata::try_from(meta) else {
                    continue;
                };
                let ack = DeliveryAck::delivered(meta.batch_id, meta.row_count);
                let resp = v1::StreamResponse {
                    body: Some(v1::stream_response::Body::Ack(
                        (batch.sequence, &ack).into(),
                    )),
                };
                if tx.send(Ok(resp)).await.is_err() {
                    return;
                }
            }
        });
        Ok(tonic::Response::new(ReceiverStream::new(rx)))
    }
}

struct FlakyEdgeServer {
    addr: SocketAddr,
    service: FlakyEdge,
    cancel: CancellationToken,
    handle: JoinHandle<()>,
}

async fn start_flaky_edge(reject_discovery_on_drop: bool) -> FlakyEdgeServer {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let service = FlakyEdge {
        connections: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
        reject_discovery_on_drop,
        discovery_rejected: Arc::new(std::sync::atomic::AtomicBool::new(false)),
        seen_frames: Arc::new(Mutex::new(Vec::new())),
    };
    let cancel = CancellationToken::new();
    let child = cancel.child_token();
    let server_svc = service.clone();
    let handle = tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = child.cancelled() => break,
                accepted = listener.accept() => {
                    let Ok((stream, _)) = accepted else { continue };
                    let grpc = v1::rouse_edge_server::RouseEdgeServer::new(server_svc.clone());
                    let flaky = server_svc.clone();
                    tokio::spawn(async move {
                        let builder = AutoBuilder::new(TokioExecutor::new());
                        let svc = service_fn(move |req: Request<Incoming>| {
                            let mut grpc = grpc.clone();
                            let flaky = flaky.clone();
                            async move { handle_flaky_request(req, flaky, &mut grpc).await }
                        });
                        let _ = builder
                            .serve_connection_with_upgrades(TokioIo::new(stream), svc)
                            .await;
                    });
                }
            }
        }
    });
    FlakyEdgeServer {
        addr,
        service,
        cancel,
        handle,
    }
}

impl FlakyEdgeServer {
    async fn shutdown(self) {
        self.cancel.cancel();
        let _ = self.handle.await;
    }
}

async fn handle_flaky_request(
    req: Request<Incoming>,
    flaky: FlakyEdge,
    grpc: &mut v1::rouse_edge_server::RouseEdgeServer<FlakyEdge>,
) -> Result<Response<EdgeBody>, Infallible> {
    if req.method() == hyper::Method::GET && req.uri().path() == "/.well-known/rouse-edge" {
        if flaky.discovery_rejected.load(Ordering::SeqCst) {
            return Ok(EdgeBody::text(StatusCode::NOT_FOUND, "edge unavailable"));
        }
        let caps = EdgeCapabilities {
            transports: vec!["grpc-http2".to_owned()],
            ..EdgeCapabilities::default()
        };
        let body = serde_json::to_vec(&caps).unwrap();
        return Ok(EdgeBody::text(StatusCode::OK, body));
    }
    let resp = tower::Service::call(grpc, req)
        .await
        .expect("RouseEdgeServer Infallible");
    Ok(resp.map(EdgeBody::Grpc))
}

fn attr_i64(span: &SpanData, key: &str) -> Option<i64> {
    match find_attr(span, key) {
        Some(opentelemetry::Value::I64(v)) => Some(*v),
        _ => None,
    }
}

fn attr_str<'a>(span: &'a SpanData, key: &str) -> Option<&'a str> {
    match find_attr(span, key) {
        Some(opentelemetry::Value::String(s)) => Some(s.as_str()),
        _ => None,
    }
}

fn flaky_egress_config(addr: SocketAddr) -> EdgeEgressConfig {
    let mut cfg = EdgeEgressConfig::new(format!("http://{addr}"));
    cfg.transport = EdgeTransportPreference::Grpc;
    cfg.discovery_timeout = Duration::from_millis(300);
    cfg.connect_timeout = Duration::from_millis(300);
    cfg.reconnect_min = Duration::from_millis(10);
    cfg.reconnect_max = Duration::from_millis(40);
    cfg
}

async fn lock_exporter() -> tokio::sync::MutexGuard<'static, ()> {
    // Глобальный subscriber один на тестовый процесс, а тесты вызывают `exporter.clear()`:
    // сериализуем сценарии, чтобы очистка не стирала спаны соседнего теста.
    static LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
    LOCK.lock().await
}

#[tokio::test]
async fn edge_reconnect_rotates_attempt_span_and_query_id_with_same_delivery_parent() {
    let _serial = lock_exporter().await;
    let exporter = init_test_tracing();
    exporter.clear();
    let flaky = start_flaky_edge(false).await;

    let egress = EdgeEgress::new(flaky_egress_config(flaky.addr)).unwrap();
    egress.discover().await.expect("capabilities FlakyEdge");

    let delivery_parent = TraceContext::from_w3c(
        "00-3a3a3a3a3a3a3a3a3a3a3a3a3a3a3a3a-4b4b4b4b4b4b4b4b-01",
        Some("vendor=keep"),
    )
    .unwrap();
    let batch = EgressBatch::new(
        sample_meta("db.t"),
        Bytes::from_static(b"0123456789abcdefgh"),
        0,
        EgressTarget::RouseEdge,
    )
    .with_trace(Some(delivery_parent.clone()), Some("pool-7".to_owned()));

    let ack = tokio::time::timeout(Duration::from_secs(5), egress.send(batch))
        .await
        .expect("повтор после разрыва завершился за 5 с")
        .unwrap();
    assert_eq!(ack.status, AckStatus::Delivered);
    egress.shutdown().await;

    let frames = flaky.service.seen_frames.lock().unwrap().clone();
    assert_eq!(frames.len(), 2, "первая отправка + повтор после reconnect");
    assert_eq!(frames[0].0, 1);
    assert_eq!(frames[1].0, 2);
    let first_wire = TraceContext::from_w3c(&frames[0].1, None).unwrap();
    let second_wire = TraceContext::from_w3c(&frames[1].1, None).unwrap();
    assert_eq!(first_wire.trace_id(), delivery_parent.trace_id());
    assert_eq!(second_wire.trace_id(), delivery_parent.trace_id());
    assert_ne!(first_wire.span_id(), second_wire.span_id());
    assert_ne!(first_wire.span_id(), delivery_parent.span_id());
    assert_ne!(second_wire.span_id(), delivery_parent.span_id());

    let spans = wait_for_named_spans(
        &exporter,
        TraceId::from_bytes(delivery_parent.trace_id()),
        &["rouse.ch_insert_attempt", "rouse.ch_insert_attempt"],
    )
    .await;
    let attempts: Vec<_> = spans
        .iter()
        .filter(|s| {
            s.name == "rouse.ch_insert_attempt"
                && s.span_context.trace_id() == TraceId::from_bytes(delivery_parent.trace_id())
        })
        .collect();
    assert_eq!(
        attempts.len(),
        2,
        "все экспортированные спаны: {:?}",
        spans
            .iter()
            .map(|s| (
                &s.name,
                s.span_context.span_id(),
                s.parent_span_id,
                &s.attributes
            ))
            .collect::<Vec<_>>()
    );
    let attempt0 = attempts
        .iter()
        .find(|s| attr_i64(s, "rouse.attempt") == Some(0))
        .expect("попытка 0");
    let attempt1 = attempts
        .iter()
        .find(|s| attr_i64(s, "rouse.attempt") == Some(1))
        .expect("попытка 1");
    for attempt in [attempt0, attempt1] {
        assert_eq!(
            attempt.parent_span_id.to_bytes(),
            delivery_parent.span_id(),
            "родителем обеих попыток остаётся исходный delivery"
        );
        assert_eq!(attr_str(attempt, "rouse.pool"), Some("pool-7"));
    }
    assert_ne!(
        attempt0.span_context.span_id(),
        attempt1.span_context.span_id()
    );
    assert_ne!(
        attr_str(attempt0, "rouse.agent_query_id"),
        attr_str(attempt1, "rouse.agent_query_id")
    );
    assert_eq!(
        attempt0.span_context.span_id().to_bytes(),
        first_wire.span_id()
    );
    assert_eq!(
        attempt1.span_context.span_id().to_bytes(),
        second_wire.span_id()
    );
    assert!(matches!(
        attempt0.status,
        opentelemetry::trace::Status::Error { .. }
    ));
    assert_eq!(attr_str(attempt0, "error.type"), Some("transport"));

    flaky.shutdown().await;
}

#[tokio::test]
async fn edge_disconnect_fallback_to_direct_http_preserves_delivery_parent() {
    let _serial = lock_exporter().await;
    let exporter = init_test_tracing();
    exporter.clear();
    let flaky = start_flaky_edge(true).await;
    let ch = MockCh::start().await;

    let mut cfg = flaky_egress_config(flaky.addr);
    cfg.failures_before_fallback = 1;
    cfg.fallback_cooldown = Duration::from_millis(300);
    cfg.fallback = Some(rouse_agent::ch_http::ClickHouseHttpConfig::new(
        ch.url(),
        "default",
        "",
    ));
    let egress = EdgeEgress::new(cfg).unwrap();
    egress.discover().await.expect("capabilities FlakyEdge");

    let delivery_parent = TraceContext::from_w3c(
        "00-5c5c5c5c5c5c5c5c5c5c5c5c5c5c5c5c-6d6d6d6d6d6d6d6d-01",
        None,
    )
    .unwrap();
    let batch = EgressBatch::new(
        sample_meta("db.t"),
        Bytes::from_static(b"0123456789abcdefgh"),
        0,
        EgressTarget::RouseEdge,
    )
    .with_trace(Some(delivery_parent.clone()), Some("pool-fb".to_owned()));

    let ack = tokio::time::timeout(Duration::from_secs(5), egress.send(batch))
        .await
        .expect("fallback после разрыва завершился за 5 с")
        .unwrap();
    assert_eq!(ack.status, AckStatus::Delivered);
    egress.shutdown().await;

    let inserts = ch.requests();
    assert_eq!(inserts.len(), 1, "fallback выполнил прямой INSERT в CH");
    let spans = wait_for_named_spans(
        &exporter,
        TraceId::from_bytes(delivery_parent.trace_id()),
        &["rouse.ch_insert_attempt"],
    )
    .await;
    let direct_attempts: Vec<_> = spans
        .into_iter()
        .filter(|s| {
            s.name == "rouse.ch_insert_attempt"
                && attr_str(s, "rouse.target") == Some("direct_http")
        })
        .collect();
    assert_eq!(direct_attempts.len(), 1);
    let direct = &direct_attempts[0];
    assert_eq!(attr_i64(direct, "rouse.attempt"), Some(1));
    assert_eq!(attr_str(direct, "rouse.pool"), Some("pool-fb"));
    assert_eq!(direct.parent_span_id.to_bytes(), delivery_parent.span_id());
    let expected_comment = format!(
        "rouse_trace=5c5c5c5c5c5c5c5c5c5c5c5c5c5c5c5c;rouse_span={:016x}",
        u64::from_be_bytes(direct.span_context.span_id().to_bytes())
    );
    assert_eq!(
        inserts[0].param("log_comment"),
        Some(expected_comment.as_str())
    );
    let outbound = TraceContext::from_w3c(
        inserts[0].traceparent.as_deref().expect("traceparent в CH"),
        None,
    )
    .unwrap();
    assert_eq!(outbound.span_id(), direct.span_context.span_id().to_bytes());

    flaky.shutdown().await;
    ch.shutdown().await;
}
