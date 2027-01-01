//! Интеграционные тесты WP2 (OpenTelemetry): сквозной контекст `ingress → WAL → delivery → CH INSERT`,
//! W3C-заголовки HTTP/gRPC/UDP, `log_comment` в ClickHouse и поведение бинаря при недоступном OTLP.

use std::net::SocketAddr;
use std::path::Path;

#[cfg(feature = "otel")]
use bytes::Bytes;
#[cfg(feature = "otel")]
use http_body_util::{BodyExt, Full};
#[cfg(feature = "otel")]
use hyper::{Request, Response, StatusCode};
#[cfg(feature = "otel")]
use hyper_util::rt::TokioIo;
#[cfg(feature = "otel")]
use opentelemetry::trace::{SpanId, Status, TraceId, TracerProvider};
#[cfg(feature = "otel")]
use opentelemetry_sdk::trace::{InMemorySpanExporter, Sampler, SdkTracerProvider, SpanData};
#[cfg(feature = "otel")]
use rouse_agent::ch_http::{ClickHouseHttpConfig, ClickHouseHttpEgress};
#[cfg(feature = "otel")]
use rouse_agent::delivery::{DeliveryConfig, DeliveryLoop};
#[cfg(feature = "otel")]
use rouse_agent::ingress::{IngressMetrics, IngressServers};
#[cfg(feature = "otel")]
use rouse_agent::{AgentConfig, IngressConfig, UdpIngressConfig};
#[cfg(feature = "otel")]
use rouse_core::TraceContext;
#[cfg(feature = "otel")]
use rouse_core::{
    BatchId, BundleHash, ColumnMapping, Compression, Generation, PoolConfig, ReplicaConfig,
    RouteTarget, RuntimeSnapshot, SchemaDefinition, SchemaFormat, SchemaId, SchemaSnapshot,
    ShardPolicy, SnapshotStore, StreamRoute,
};
#[cfg(feature = "otel")]
use rouse_proto::v1::ingest_client::IngestClient;
#[cfg(feature = "otel")]
use rouse_proto::v1::{
    BatchMetadata as WireMetadata, Compression as WireCompression, PayloadFormat as WireFormat,
    PushBatchRequest,
};
#[cfg(feature = "otel")]
use rouse_store::{
    Durability, NewOutboxEntry, Outbox, OutboxCursor, ReadLimits, WalConfig, WalOutbox,
};
#[cfg(feature = "otel")]
use std::collections::BTreeMap;
#[cfg(feature = "otel")]
use std::convert::Infallible;
#[cfg(feature = "otel")]
use std::process::Stdio;
#[cfg(feature = "otel")]
use std::sync::Arc;
#[cfg(feature = "otel")]
use std::sync::atomic::{AtomicU64, Ordering};
#[cfg(feature = "otel")]
use std::sync::{Mutex, OnceLock};
#[cfg(feature = "otel")]
use std::time::{Duration, Instant};
#[cfg(feature = "otel")]
use tempfile::TempDir;
#[cfg(feature = "otel")]
use tokio::net::{TcpListener, TcpStream, UdpSocket};
#[cfg(feature = "otel")]
use tokio_util::sync::CancellationToken;
#[cfg(feature = "otel")]
use tracing_opentelemetry::OpenTelemetryLayer;
#[cfg(feature = "otel")]
use tracing_subscriber::Registry;
#[cfg(feature = "otel")]
use tracing_subscriber::layer::SubscriberExt;

#[cfg(feature = "otel")]
struct TestIngress {
    _dir: TempDir,
    http_addr: SocketAddr,
    grpc_addr: SocketAddr,
    servers: Option<IngressServers>,
    wal: Option<WalOutbox>,
    cancel: CancellationToken,
}

#[cfg(feature = "otel")]
impl TestIngress {
    async fn start(udp: Option<UdpIngressConfig>) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(SnapshotStore::default());
        let snap = test_snapshot();
        store.activate(None, snap).unwrap();

        let http_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let http_addr = http_listener.local_addr().unwrap();
        let grpc_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let grpc_addr = grpc_listener.local_addr().unwrap();
        drop(grpc_listener);

        let wal = WalOutbox::open(WalConfig {
            dir: dir.path().to_owned(),
            max_wal_bytes: 16 << 20,
            max_frame_bytes: 8 << 20,
            group_sync_delay: Duration::from_millis(1),
            ..WalConfig::default()
        })
        .await
        .unwrap();

        let config = AgentConfig {
            clickhouse: Default::default(),
            batching: rouse_agent::BatchingConfig::default(),
            memory_store: rouse_agent::MemoryStoreConfig::default(),
            schema_registries: ::std::collections::BTreeMap::new(),
            generation: 7,
            listen_http: http_addr,
            outbox_dir: dir.path().to_owned(),
            max_outbox_bytes: 16 << 20,
            ingress: IngressConfig {
                listen_grpc: Some(grpc_addr),
                max_ingress_bytes: 4 << 20,
                durability: Durability::GroupSync,
                retry_after_secs: 1,
                udp: udp.clone(),
                ..IngressConfig::default()
            },
            routes: test_snapshot().routes.streams,
            schemas: BTreeMap::new(),
            transforms: Vec::new(),
            control: None,
            kafka_pull: Vec::new(),
            p2p: None,
            otel: None,
            config_source: Default::default(),
        };

        let cancel = CancellationToken::new();
        let servers = IngressServers::start_with_telemetry(
            http_listener,
            &config,
            store,
            wal.clone(),
            Arc::new(IngressMetrics::default()),
            Some(rouse_agent::telemetry::Telemetry::new()),
            cancel.child_token(),
        )
        .await
        .unwrap();
        tokio::time::sleep(Duration::from_millis(40)).await;

        Self {
            _dir: dir,
            http_addr,
            grpc_addr,
            servers: Some(servers),
            wal: Some(wal),
            cancel,
        }
    }

    async fn shutdown(mut self) {
        self.cancel.cancel();
        if let Some(servers) = self.servers.take() {
            servers.shutdown().await;
        }
        if let Some(wal) = self.wal.take() {
            wal.shutdown().await.unwrap();
        }
    }
}

#[cfg(feature = "otel")]
fn test_snapshot() -> RuntimeSnapshot {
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
    let mut shards = BTreeMap::new();
    shards.insert(2, "default".to_owned());
    let base_route = StreamRoute {
        storage: rouse_core::StorageBackend::Disk,
        push_schema: None,
        default_pool: "default".to_owned(),
        policy: ShardPolicy::Explicit,
        shards: shards.clone(),
        pools: pools.clone(),
        max_outbox_bytes: None,
        max_pending_batches: None,
        schema_validation: false,
        batching: None,
        durability: None,
    };
    let mut streams = BTreeMap::new();
    streams.insert("db.events".to_owned(), base_route.clone());
    // Отдельный строгий маршрут для UDP (`RawLines`): проверяем спаны/ACK, а не raw-матрицу.
    streams.insert(
        "db.udp_events".to_owned(),
        StreamRoute {
            shards: BTreeMap::new(),
            schema_validation: true,
            ..base_route
        },
    );
    let mut schemas = BTreeMap::new();
    schemas.insert(
        SchemaId(2),
        SchemaDefinition {
            id: SchemaId(2),
            generation: Generation(3),
            format: SchemaFormat::JsonSchema,
            subject: "db.udp_events-value".to_owned(),
            version: 1,
            definition: r#"{"type":"object"}"#.to_owned(),
            columns: vec![ColumnMapping {
                source_path: "payload".to_owned(),
                ch_column: "payload".to_owned(),
                ch_type: "String".to_owned(),
                nullable: false,
            }],
        },
    );
    let mut snap = RuntimeSnapshot {
        generation: Generation(7),
        bundle_hash: BundleHash::ZERO,
        routes: rouse_core::RouteSnapshot {
            generation: Generation(7),
            streams,
        },
        schemas: SchemaSnapshot {
            generation: Generation(3),
            schemas,
        },
        transforms: Vec::new(),
        created_at_unix_ms: 1_800_000_000_000,
    };
    snap.bundle_hash = snap.compute_bundle_hash().unwrap();
    snap
}

#[cfg(feature = "otel")]
async fn http_push(
    addr: SocketAddr,
    method: &str,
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
        .method(method)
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

#[cfg(feature = "otel")]
fn push_batch_request(batch_id: BatchId, stream: &str, payload: &[u8]) -> PushBatchRequest {
    PushBatchRequest {
        metadata: Some(WireMetadata {
            batch_id: batch_id.as_bytes().to_vec(),
            bundle_hash: vec![0u8; 32],
            schema_id: 1,
            schema_generation: 0,
            route_generation: 0,
            stream: stream.to_owned(),
            logical_shard: 0,
            has_explicit_shard: false,
            format: WireFormat::RowBinary as i32,
            compression: WireCompression::None as i32,
            compression_level: 0,
            row_count: 1,
            uncompressed_bytes: payload.len() as u64,
            created_at_unix_ms: 0,
            dedup_token: String::new(),
        }),
        payload: payload.to_vec(),
        dedup_key: String::new(),
    }
}

#[cfg(feature = "otel")]
struct TestTracing {
    exporter: InMemorySpanExporter,
    _provider: SdkTracerProvider,
}

#[cfg(feature = "otel")]
fn test_tracing() -> &'static TestTracing {
    static TRACING: OnceLock<TestTracing> = OnceLock::new();
    TRACING.get_or_init(|| {
        let exporter = InMemorySpanExporter::default();
        let provider = SdkTracerProvider::builder()
            .with_simple_exporter(exporter.clone())
            .with_sampler(Sampler::ParentBased(Box::new(Sampler::TraceIdRatioBased(
                1.0,
            ))))
            .build();
        let layer = OpenTelemetryLayer::new(provider.tracer("rouse-agent-test"));
        let subscriber = Registry::default().with(layer);
        tracing::subscriber::set_global_default(subscriber)
            .expect("глобальный subscriber для OTel-тестов устанавливается один раз");
        TestTracing {
            exporter,
            _provider: provider,
        }
    })
}

#[cfg(feature = "otel")]
fn spans_for_trace(trace_id: TraceId) -> Vec<SpanData> {
    test_tracing()
        .exporter
        .get_finished_spans()
        .unwrap()
        .into_iter()
        .filter(|span| span.span_context.trace_id() == trace_id)
        .collect()
}

#[cfg(feature = "otel")]
fn spans_for_batch(batch_id: BatchId) -> Vec<SpanData> {
    let expected = batch_id.to_string();
    test_tracing()
        .exporter
        .get_finished_spans()
        .unwrap()
        .into_iter()
        .filter(|span| attr_str(span, "rouse.batch_id") == Some(expected.as_str()))
        .collect()
}

#[cfg(feature = "otel")]
fn attr_str<'a>(span: &'a SpanData, key: &str) -> Option<&'a str> {
    span.attributes
        .iter()
        .find(|kv| kv.key.as_str() == key)
        .and_then(|kv| match &kv.value {
            opentelemetry::Value::String(value) => Some(value.as_str()),
            _ => None,
        })
}

#[cfg(feature = "otel")]
fn attr_u64(span: &SpanData, key: &str) -> Option<u64> {
    span.attributes
        .iter()
        .find(|kv| kv.key.as_str() == key)
        .and_then(|kv| match kv.value {
            opentelemetry::Value::I64(value) => u64::try_from(value).ok(),
            _ => None,
        })
}

#[cfg(feature = "otel")]
fn attr_bool(span: &SpanData, key: &str) -> Option<bool> {
    span.attributes
        .iter()
        .rev()
        .find(|kv| kv.key.as_str() == key)
        .and_then(|kv| match kv.value {
            opentelemetry::Value::Bool(value) => Some(value),
            _ => None,
        })
}

#[cfg(feature = "otel")]
fn find_span<'a>(spans: &'a [SpanData], name: &str) -> &'a SpanData {
    spans
        .iter()
        .find(|span| span.name.as_ref() == name)
        .unwrap_or_else(|| panic!("span {name} не найден среди {:?}", span_names(spans)))
}

#[cfg(feature = "otel")]
fn span_names(spans: &[SpanData]) -> Vec<&str> {
    spans.iter().map(|span| span.name.as_ref()).collect()
}

#[cfg(feature = "otel")]
fn remote_trace_id() -> TraceId {
    remote_trace_id_with(0x4b)
}

#[cfg(feature = "otel")]
fn remote_trace_id_with(marker: u8) -> TraceId {
    TraceId::from_bytes([marker; 16])
}

#[cfg(feature = "otel")]
fn traceparent_with(marker: u8) -> String {
    format!(
        "00-{}-00f067aa0ba902b7-01",
        format!("{marker:02x}").repeat(16)
    )
}

/// Канонический `rouse.wal.append` создаётся один раз внутри `WalOutbox::append`
/// с родителем `receive`; его контекст сохраняется в WAL.
#[cfg(feature = "otel")]
fn ingress_wal_span<'a>(spans: &'a [SpanData], receive: &SpanData) -> &'a SpanData {
    spans
        .iter()
        .find(|span| {
            span.name.as_ref() == "rouse.wal.append"
                && span.parent_span_id == receive.span_context.span_id()
        })
        .expect("должен быть wal.append от receive")
}

#[cfg(feature = "otel")]
async fn wait_until(mut pred: impl FnMut() -> bool) {
    for _ in 0..500 {
        if pred() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("условие не выполнилось за 5 секунд");
}

#[cfg(feature = "otel")]
#[tokio::test]
async fn http_ingress_valid_parent_tracestate_and_dedup() {
    let _ = test_tracing();
    let ingress = TestIngress::start(None).await;
    let trace_id = remote_trace_id();
    let remote_parent = SpanId::from_bytes([0x00, 0xf0, 0x67, 0xaa, 0x0b, 0xa9, 0x02, 0xb7]);
    let batch_id = BatchId::new();
    let batch_hex = batch_id.to_string();
    let traceparent = traceparent_with(0x4b);

    let (status, headers, body) = http_push(
        ingress.http_addr,
        "POST",
        "/v1/batches",
        &[
            ("x-rouse-table", "db.events"),
            ("x-rouse-batch-id", &batch_hex),
            ("x-rouse-format", "values"),
            ("traceparent", &traceparent),
            ("tracestate", "vendor=opaque-value"),
        ],
        b"(12345678901)",
    )
    .await;
    assert_eq!(
        status,
        StatusCode::ACCEPTED,
        "{}",
        String::from_utf8_lossy(&body)
    );
    assert!(
        headers.get("traceparent").is_none() && headers.get("tracestate").is_none(),
        "ingress не возвращает trace-заголовки в ответ"
    );

    // Повторная отправка того же batch_id под тем же remote parent дедуплицируется в WAL.
    let (status, headers, _) = http_push(
        ingress.http_addr,
        "POST",
        "/v1/batches",
        &[
            ("x-rouse-table", "db.events"),
            ("x-rouse-batch-id", &batch_hex),
            ("x-rouse-format", "values"),
            ("traceparent", &traceparent),
            ("tracestate", "vendor=opaque-value"),
        ],
        b"(12345678901)",
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED);
    assert_eq!(
        headers.get("x-rouse-deduplicated").map(|v| v.as_bytes()),
        Some(&b"true"[..])
    );

    let spans = spans_for_trace(trace_id);
    let receives: Vec<_> = spans
        .iter()
        .filter(|span| span.name.as_ref() == "rouse.ingress.receive")
        .collect();
    assert_eq!(receives.len(), 2);
    for receive in &receives {
        assert_eq!(receive.parent_span_id, remote_parent);
        assert!(receive.parent_span_is_remote);
        assert_eq!(receive.span_kind, opentelemetry::trace::SpanKind::Server);
        assert_eq!(attr_str(receive, "rouse.transport"), Some("http"));
        assert_eq!(
            attr_str(receive, "rouse.batch_id"),
            Some(batch_hex.as_str())
        );
        assert_eq!(attr_u64(receive, "rouse.payload_bytes"), Some(13));
    }

    let decodes: Vec<_> = spans
        .iter()
        .filter(|span| span.name.as_ref() == "rouse.ingress.decode")
        .collect();
    assert_eq!(decodes.len(), 2);
    for decode in &decodes {
        assert_eq!(attr_str(decode, "rouse.format"), Some("raw"));
    }

    let wal_spans: Vec<_> = spans
        .iter()
        .filter(|span| span.name.as_ref() == "rouse.wal.append")
        .collect();
    assert_eq!(
        wal_spans.len(),
        2,
        "ровно один канонический wal.append (в WalOutbox) на каждый POST"
    );
    for receive in &receives {
        let wal = ingress_wal_span(&spans, receive);
        assert_eq!(wal.span_kind, opentelemetry::trace::SpanKind::Internal);
        assert_eq!(attr_str(wal, "rouse.durability"), Some("group_sync"));
        assert!(attr_u64(wal, "rouse.frame_bytes").unwrap_or(0) > 0);
    }
    let first_wal = wal_spans
        .iter()
        .find(|span| attr_bool(span, "rouse.deduplicated") == Some(false))
        .expect("первый wal.append не дедуплицирован");
    let second_wal = wal_spans
        .iter()
        .find(|span| attr_bool(span, "rouse.deduplicated") == Some(true))
        .expect("второй wal.append помечен как дедуплицированный");
    for wal in [first_wal, second_wal] {
        assert_eq!(attr_str(wal, "rouse.durability"), Some("group_sync"));
        assert!(attr_u64(wal, "rouse.frame_bytes").unwrap_or(0) > 0);
    }

    // В WAL сохранён дочерний контекст спана wal.append с тем же trace_id и tracestate.
    let entries = ingress
        .wal
        .as_ref()
        .unwrap()
        .read(OutboxCursor::default(), ReadLimits::default())
        .await
        .unwrap();
    assert_eq!(entries.len(), 1);
    let stored = entries[0].trace_context.as_ref().unwrap();
    assert_eq!(stored.trace_id(), trace_id.to_bytes());
    assert!(
        wal_spans
            .iter()
            .any(|span| span.span_context.span_id().to_bytes() == stored.span_id())
    );
    assert!(stored.is_sampled());
    assert_eq!(stored.tracestate(), Some("vendor=opaque-value"));

    ingress.shutdown().await;
}

#[cfg(feature = "otel")]
#[tokio::test]
async fn http_ingress_malformed_traceparent_and_invalid_tracestate() {
    let _ = test_tracing();
    let ingress = TestIngress::start(None).await;

    // Мусорный traceparent игнорируется вместе с tracestate: создаётся новый root.
    let (status, _, _) = http_push(
        ingress.http_addr,
        "POST",
        "/write",
        &[
            ("x-rouse-table", "db.events"),
            ("traceparent", "00-not-a-valid-traceparent-01"),
            ("tracestate", "secret=should-be-dropped"),
            ("x-rouse-format", "native"),
        ],
        b"malformed",
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED);
    let entries = ingress
        .wal
        .as_ref()
        .unwrap()
        .read(OutboxCursor::default(), ReadLimits::default())
        .await
        .unwrap();
    let root_batch_id = entries[0].metadata.batch_id;
    let root_spans = spans_for_batch(root_batch_id);
    let receive = find_span(&root_spans, "rouse.ingress.receive");
    assert_eq!(receive.parent_span_id, SpanId::INVALID);
    assert!(!receive.parent_span_is_remote);
    assert_ne!(receive.span_context.trace_id(), TraceId::INVALID);
    assert_ne!(receive.span_context.trace_id(), remote_trace_id());
    assert!(receive.span_context.trace_state().header().is_empty());

    // Невалидный tracestate при валидном traceparent отбрасывается без потери trace_id.
    let bad_state_tp = traceparent_with(0x51);
    let (status, _, _) = http_push(
        ingress.http_addr,
        "POST",
        "/v1/batches",
        &[
            ("x-rouse-table", "db.events"),
            ("traceparent", &bad_state_tp),
            ("tracestate", "broken-tracestate-without-equals"),
            ("x-rouse-format", "native"),
        ],
        b"bad-tracestate",
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED);
    let spans = spans_for_trace(remote_trace_id_with(0x51));
    let receive = find_span(&spans, "rouse.ingress.receive");
    assert_eq!(
        receive.parent_span_id,
        SpanId::from_bytes([0x00, 0xf0, 0x67, 0xaa, 0x0b, 0xa9, 0x02, 0xb7])
    );
    assert!(receive.span_context.trace_state().header().is_empty());

    ingress.shutdown().await;
}

#[cfg(feature = "otel")]
#[tokio::test]
async fn http_non_ingest_endpoints_do_not_create_business_spans() {
    let _ = test_tracing();
    let ingress = TestIngress::start(None).await;
    let marker = TraceContext::from_w3c(
        "00-99999999999999999999999999999999-8888888888888888-01",
        None,
    )
    .unwrap();
    let marker_id = TraceId::from_bytes(marker.trace_id());

    for (method, path, expected) in [
        ("GET", "/metrics", StatusCode::OK),
        ("GET", "/v1/batches", StatusCode::METHOD_NOT_ALLOWED),
        ("POST", "/unknown", StatusCode::NOT_FOUND),
    ] {
        let (status, _, _) = http_push(
            ingress.http_addr,
            method,
            path,
            &[("traceparent", marker.to_traceparent().as_str())],
            b"",
        )
        .await;
        assert_eq!(status, expected, "{method} {path}");
    }
    assert!(spans_for_trace(marker_id).is_empty());
    ingress.shutdown().await;
}

#[cfg(feature = "otel")]
#[tokio::test]
async fn grpc_ingress_parent_malformed_and_invalid_tracestate() {
    let _ = test_tracing();
    let ingress = TestIngress::start(None).await;
    let channel = tonic::transport::Endpoint::from_shared(format!("http://{}", ingress.grpc_addr))
        .unwrap()
        .connect()
        .await
        .unwrap();
    let mut client = IngestClient::new(channel);

    // Валидный parent + tracestate.
    let grpc_tp = traceparent_with(0x52);
    let batch_id = BatchId::new();
    let mut request = tonic::Request::new(push_batch_request(batch_id, "db.events", b"grpc-ok"));
    request
        .metadata_mut()
        .insert("traceparent", grpc_tp.parse().unwrap());
    request
        .metadata_mut()
        .insert("tracestate", "grpc=1".parse().unwrap());
    let ack = client.push_batch(request).await.unwrap().into_inner();
    assert_eq!(ack.batch_id, batch_id.as_bytes());

    let spans = spans_for_batch(batch_id);
    let receive = find_span(&spans, "rouse.ingress.receive");
    assert_eq!(receive.span_context.trace_id(), remote_trace_id_with(0x52));
    assert_eq!(receive.span_kind, opentelemetry::trace::SpanKind::Server);
    assert_eq!(attr_str(receive, "rouse.transport"), Some("grpc"));
    assert_eq!(
        attr_str(receive, "rouse.batch_id"),
        Some(batch_id.to_string().as_str())
    );
    let wal = ingress_wal_span(&spans, receive);
    assert_eq!(wal.span_kind, opentelemetry::trace::SpanKind::Internal);

    // Невалидный traceparent -> новый root, успешный ACK.
    let malformed_id = BatchId::new();
    let mut request =
        tonic::Request::new(push_batch_request(malformed_id, "db.events", b"grpc-bad"));
    request
        .metadata_mut()
        .insert("traceparent", "invalid".parse().unwrap());
    request
        .metadata_mut()
        .insert("tracestate", "grpc=dropped".parse().unwrap());
    client.push_batch(request).await.unwrap();
    let spans = spans_for_batch(malformed_id);
    let receive = find_span(&spans, "rouse.ingress.receive");
    assert_eq!(receive.parent_span_id, SpanId::INVALID);
    assert_ne!(receive.span_context.trace_id(), remote_trace_id());

    // Валидный traceparent + невалидный tracestate -> remote trace сохраняется.
    let bad_state_tp = traceparent_with(0x53);
    let bad_state_id = BatchId::new();
    let mut request =
        tonic::Request::new(push_batch_request(bad_state_id, "db.events", b"grpc-state"));
    request
        .metadata_mut()
        .insert("traceparent", bad_state_tp.parse().unwrap());
    request
        .metadata_mut()
        .insert("tracestate", "no-equals".parse().unwrap());
    client.push_batch(request).await.unwrap();
    let spans = spans_for_batch(bad_state_id);
    let receive = find_span(&spans, "rouse.ingress.receive");
    assert_eq!(
        receive.parent_span_id,
        SpanId::from_bytes([0x00, 0xf0, 0x67, 0xaa, 0x0b, 0xa9, 0x02, 0xb7])
    );
    assert!(receive.span_context.trace_state().header().is_empty());

    ingress.shutdown().await;
}

#[cfg(feature = "otel")]
#[tokio::test]
async fn udp_ingress_creates_independent_root_spans_with_ack() {
    let _ = test_tracing();
    let udp_probe = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
    let udp_addr = udp_probe.local_addr().unwrap();
    drop(udp_probe);

    let ingress = TestIngress::start(Some(UdpIngressConfig {
        listen: udp_addr,
        max_datagram_bytes: 1400,
        default_stream: "db.events".to_owned(),
        udp_ack: true,
    }))
    .await;

    let client = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    client.connect(udp_addr).await.unwrap();
    let mut batch_ids = Vec::new();
    for payload in [b"udp-one".as_slice(), b"udp-two".as_slice()] {
        let stream = b"db.udp_events";
        let batch_id = BatchId::new();
        let mut datagram = Vec::new();
        datagram.extend_from_slice(b"RU1");
        datagram.extend_from_slice(&(stream.len() as u16).to_le_bytes());
        datagram.extend_from_slice(stream);
        datagram.push(1);
        datagram.extend_from_slice(batch_id.as_bytes());
        datagram.extend_from_slice(payload);
        client.send(&datagram).await.unwrap();

        let mut ack = [0u8; 64];
        let n = tokio::time::timeout(Duration::from_secs(2), client.recv(&mut ack))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(n, 29);
        assert_eq!(&ack[0..4], b"RUA1");
        assert_eq!(&ack[4..20], batch_id.as_bytes());
        assert_eq!(ack[20], 1);
        batch_ids.push(batch_id);
    }

    let mut trace_ids = Vec::new();
    for batch_id in batch_ids {
        let spans = spans_for_batch(batch_id);
        let receive = find_span(&spans, "rouse.ingress.receive");
        assert_eq!(receive.span_kind, opentelemetry::trace::SpanKind::Internal);
        assert_eq!(attr_str(receive, "rouse.transport"), Some("udp"));
        assert_eq!(receive.parent_span_id, SpanId::INVALID);
        let wal = ingress_wal_span(&spans, receive);
        assert_eq!(attr_bool(wal, "rouse.deduplicated"), Some(false));
        trace_ids.push(receive.span_context.trace_id());
    }
    assert_ne!(
        trace_ids[0], trace_ids[1],
        "каждая UDP-датаграмма — отдельный root"
    );

    ingress.shutdown().await;
}

#[cfg(feature = "otel")]
#[derive(Debug, Clone)]
struct CapturedChRequest {
    query: String,
    query_id: String,
    log_comment: Option<String>,
    traceparent: Option<String>,
    dedup_token: String,
}

#[cfg(feature = "otel")]
struct MockCh {
    url: String,
    requests: Arc<Mutex<Vec<CapturedChRequest>>>,
    cancel: CancellationToken,
}

#[cfg(feature = "otel")]
impl MockCh {
    async fn start(fail_first_with_503: bool) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let requests = Arc::new(Mutex::new(Vec::new()));
        let idx = Arc::new(AtomicU64::new(0));
        let cancel = CancellationToken::new();

        let server_cancel = cancel.clone();
        let server_reqs = requests.clone();
        tokio::spawn(async move {
            loop {
                let accepted = tokio::select! {
                    _ = server_cancel.cancelled() => break,
                    res = listener.accept() => res,
                };
                let Ok((stream, _)) = accepted else { break };
                let reqs = server_reqs.clone();
                let idx = idx.clone();
                tokio::spawn(async move {
                    let service =
                        hyper::service::service_fn(move |req: Request<hyper::body::Incoming>| {
                            let reqs = reqs.clone();
                            let idx = idx.clone();
                            async move {
                                let (parts, body) = req.into_parts();
                                // Дочитываем тело до ответа, чтобы избежать TCP RST в Hyper/reqwest.
                                let _ = body.collect().await;
                                let params = parse_params(parts.uri.query().unwrap_or(""));
                                let get = |key: &str| {
                                    params
                                        .iter()
                                        .find(|(k, _)| k == key)
                                        .map(|(_, v)| v.clone())
                                };
                                let query = get("query").unwrap_or_default();
                                let dedup_token = extract_dedup_token(&query);
                                reqs.lock().unwrap().push(CapturedChRequest {
                                    query,
                                    query_id: get("query_id").unwrap_or_default(),
                                    log_comment: get("log_comment"),
                                    traceparent: parts
                                        .headers
                                        .get("traceparent")
                                        .and_then(|v| v.to_str().ok())
                                        .map(str::to_owned),
                                    dedup_token,
                                });
                                let attempt = idx.fetch_add(1, Ordering::SeqCst);
                                let response = if fail_first_with_503 && attempt == 0 {
                                    Response::builder()
                                        .status(StatusCode::SERVICE_UNAVAILABLE)
                                        .body(Full::new(Bytes::from_static(
                                            b"Code: 999. DB::Exception: raw-secret-error-body",
                                        )))
                                        .unwrap()
                                } else {
                                    Response::builder()
                                        .status(StatusCode::OK)
                                        .header(
                                            "X-ClickHouse-Summary",
                                            "{\"written_rows\":\"2\",\"elapsed_ns\":\"1000\"}",
                                        )
                                        .body(Full::new(Bytes::new()))
                                        .unwrap()
                                };
                                Ok::<_, Infallible>(response)
                            }
                        });
                    let _ = hyper::server::conn::http1::Builder::new()
                        .serve_connection(TokioIo::new(stream), service)
                        .await;
                });
            }
        });

        Self {
            url: format!("http://{addr}"),
            requests,
            cancel,
        }
    }

    fn captured(&self) -> Vec<CapturedChRequest> {
        self.requests.lock().unwrap().clone()
    }
}

#[cfg(feature = "otel")]
impl Drop for MockCh {
    fn drop(&mut self) {
        self.cancel.cancel();
    }
}

#[cfg(feature = "otel")]
fn parse_params(query: &str) -> Vec<(String, String)> {
    query
        .split('&')
        .filter_map(|pair| {
            let (k, v) = pair.split_once('=')?;
            Some((percent_decode(k), percent_decode(v)))
        })
        .collect()
}

#[cfg(feature = "otel")]
fn percent_decode(input: &str) -> String {
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' && i + 2 < bytes.len() {
            if let Ok(hex) = u8::from_str_radix(&input[i + 1..i + 3], 16) {
                out.push(hex);
                i += 3;
                continue;
            }
        } else if bytes[i] == b'+' {
            out.push(b' ');
            i += 1;
            continue;
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

#[cfg(feature = "otel")]
fn extract_dedup_token(query: &str) -> String {
    let marker = "insert_deduplication_token = '";
    let start = query.find(marker).map_or(0, |i| i + marker.len());
    let rest = &query[start..];
    let end = rest.find('\'').unwrap_or(rest.len());
    rest[..end].to_owned()
}

#[cfg(feature = "otel")]
fn sample_native_batch() -> rouse_core::BatchMetadata {
    rouse_core::BatchMetadata {
        batch_id: BatchId::new(),
        bundle_hash: BundleHash::ZERO,
        schema_id: SchemaId(1),
        schema_generation: Generation::INITIAL,
        route_generation: Generation::INITIAL,
        stream: "db.events".to_owned(),
        target: RouteTarget::DefaultPool,
        format: rouse_core::PayloadFormat::Native,
        compression: Compression::None,
        row_count: 2,
        uncompressed_bytes: 0,
        created_at_unix_ms: 1,
        pinned_route: None,
    }
}

#[cfg(feature = "otel")]
#[tokio::test]
async fn direct_ch_insert_retry_log_comment_query_id_and_span_hierarchy() {
    let _ = test_tracing();
    let dir = tempfile::tempdir().unwrap();
    let wal = WalOutbox::open(WalConfig::new(dir.path(), 64 << 20))
        .await
        .unwrap();
    let mock = MockCh::start(true).await;
    let mut cfg = ClickHouseHttpConfig::new(&mock.url, "default", "");
    cfg.request_timeout = Duration::from_secs(2);
    let egress = Arc::new(ClickHouseHttpEgress::new(cfg).unwrap());

    let root_ctx = TraceContext::from_w3c(&traceparent_with(0x54), None).unwrap();
    let metadata = sample_native_batch();
    let batch_id = metadata.batch_id;
    wal.append(NewOutboxEntry {
        metadata,
        payload: Bytes::from({
            let mut b = vec![1u8, 1u8, 2u8, b'i', b'd', 6u8];
            b.extend_from_slice(b"UInt64");
            b.extend_from_slice(&42u64.to_le_bytes());
            b
        }),
        durability: Durability::Relaxed,
        table_quota: rouse_store::TableQuota::default(),
        trace_context: Some(root_ctx.clone()),
        columns: Vec::new(),
        body_kind: rouse_store::BodyKind::default(),
    })
    .await
    .unwrap();

    let cancel = CancellationToken::new();
    let loop_ = DeliveryLoop::new(
        Arc::new(wal.clone()),
        egress,
        DeliveryConfig {
            max_attempts: 4,
            initial_backoff: Duration::from_millis(5),
            max_backoff: Duration::from_millis(20),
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
    let handle = tokio::spawn(loop_.run());
    wait_until(|| stats.delivered() == 1).await;
    cancel.cancel();
    handle.await.unwrap();
    assert_eq!(stats.retries(), 1);

    let requests = mock.captured();
    assert_eq!(requests.len(), 2);
    assert!(requests[0].query.starts_with("INSERT INTO `db`.`events`"));
    let trace_id = TraceId::from_bytes(root_ctx.trace_id());
    let trace_hex = format!("{:032x}", u128::from_be_bytes(root_ctx.trace_id()));

    let mut span_hexes = Vec::new();
    let mut query_ids = Vec::new();
    for req in &requests {
        let comment = req
            .log_comment
            .as_deref()
            .expect("sampled attempt получает log_comment");
        let span_part = comment
            .strip_prefix(&format!("rouse_trace={trace_hex};rouse_span="))
            .expect("формат log_comment строго rouse_trace=<32hex>;rouse_span=<16hex>");
        assert_eq!(span_part.len(), 16);
        assert!(
            span_part
                .bytes()
                .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
        );
        let expected_parent = format!("00-{trace_hex}-{span_part}-01");
        assert_eq!(req.traceparent.as_deref(), Some(expected_parent.as_str()));
        span_hexes.push(span_part.to_owned());
        query_ids.push(req.query_id.clone());
    }
    assert_ne!(span_hexes[0], span_hexes[1], "retry получает новый span_id");
    assert_ne!(query_ids[0], query_ids[1], "retry получает новый query_id");
    assert!(!query_ids[0].is_empty());
    assert_eq!(requests[0].dedup_token, batch_id.dedup_token());
    assert_eq!(requests[1].dedup_token, batch_id.dedup_token());

    let spans = spans_for_trace(trace_id);
    let wal_span = find_span(&spans, "rouse.wal.append");
    assert_eq!(
        wal_span.parent_span_id,
        SpanId::from_bytes(root_ctx.span_id())
    );
    // При отложенном ретрае через reread повтор идёт новой задачей доставки (второй спан rouse.delivery
    // с тем же родителем wal_span и тем же batch_id), а не внутри прежнего цикла задачи.
    let delivery_spans: Vec<_> = spans
        .iter()
        .filter(|s| s.name.as_ref() == "rouse.delivery")
        .collect();
    assert_eq!(
        delivery_spans.len(),
        2,
        "2 задачи доставки: первая попытка + отложенный ретрай"
    );
    for d in &delivery_spans {
        assert_eq!(d.parent_span_id, wal_span.span_context.span_id());
        assert_eq!(attr_str(d, "rouse.stream"), Some("db.events"));
        assert_eq!(
            attr_str(d, "rouse.batch_id"),
            Some(batch_id.to_string().as_str())
        );
    }
    find_span(&spans, "rouse.delivery.encode");

    let attempts: Vec<_> = spans
        .iter()
        .filter(|span| span.name.as_ref() == "rouse.ch_insert_attempt")
        .collect();
    assert_eq!(attempts.len(), 2);
    for a in &attempts {
        assert_eq!(
            attr_u64(a, "rouse.attempt"),
            Some(0),
            "каждая задача отложенного reread начинает attempt с 0"
        );
        assert!(
            delivery_spans
                .iter()
                .any(|d| d.span_context.span_id() == a.parent_span_id),
            "attempt спан принадлежит одному из циклов rouse.delivery"
        );
        assert_eq!(a.span_kind, opentelemetry::trace::SpanKind::Client);
        assert_eq!(attr_str(a, "db.system"), Some("clickhouse"));
        assert_eq!(attr_str(a, "db.operation.name"), Some("INSERT"));
        assert_eq!(attr_str(a, "rouse.target"), Some("direct_http"));
        assert!(
            query_ids
                .iter()
                .any(|q| q == attr_str(a, "ch.query_id").unwrap())
        );
    }
    // Первый по порядку запроса attempt соответствует первому log_comment span_id.
    let a0 = attempts
        .iter()
        .find(|a| attr_str(a, "ch.query_id") == Some(query_ids[0].as_str()))
        .copied()
        .unwrap();
    let a1 = attempts
        .iter()
        .find(|a| attr_str(a, "ch.query_id") == Some(query_ids[1].as_str()))
        .copied()
        .unwrap();
    assert_eq!(
        format!(
            "{:016x}",
            u64::from_be_bytes(a0.span_context.span_id().to_bytes())
        ),
        span_hexes[0]
    );
    assert_eq!(
        format!(
            "{:016x}",
            u64::from_be_bytes(a1.span_context.span_id().to_bytes())
        ),
        span_hexes[1]
    );

    let retry_events: Vec<_> = delivery_spans
        .iter()
        .flat_map(|d| d.events.iter())
        .filter(|event| event.name.as_ref() == "retry_scheduled")
        .collect();
    assert_eq!(
        retry_events.len(),
        1,
        "одно событие планирования отложенного ретрая"
    );
    assert!(matches!(a0.status, Status::Error { .. }));
    assert_eq!(attr_str(a0, "error.type"), Some("transient"));
    assert_eq!(attr_str(a1, "error.type"), None);

    // Ни в одном атрибуте или событии не должно быть сырого SQL, тела ответа CH или payload.
    for span in &spans {
        for kv in &span.attributes {
            let rendered = format!("{kv:?}");
            assert!(!rendered.contains("INSERT INTO"), "{rendered}");
            assert!(!rendered.contains("raw-secret-error-body"), "{rendered}");
        }
        for event in span.events.iter() {
            for kv in &event.attributes {
                let rendered = format!("{kv:?}");
                assert!(!rendered.contains("INSERT INTO"), "{rendered}");
                assert!(!rendered.contains("raw-secret-error-body"), "{rendered}");
            }
        }
    }

    wal.shutdown().await.unwrap();
}

#[cfg(feature = "otel")]
#[tokio::test]
async fn direct_ch_insert_unsampled_omits_log_comment_and_exports_no_spans() {
    let _ = test_tracing();
    let dir = tempfile::tempdir().unwrap();
    let wal = WalOutbox::open(WalConfig::new(dir.path(), 64 << 20))
        .await
        .unwrap();
    let mock = MockCh::start(false).await;
    let egress = Arc::new(
        ClickHouseHttpEgress::new(ClickHouseHttpConfig::new(&mock.url, "default", "")).unwrap(),
    );

    let unsampled = TraceContext::new([0x33; 16], [0x44; 8], 0, None).unwrap();
    let metadata = sample_native_batch();
    wal.append(NewOutboxEntry {
        metadata,
        payload: Bytes::from({
            let mut b = vec![1u8, 1u8, 2u8, b'i', b'd', 6u8];
            b.extend_from_slice(b"UInt64");
            b.extend_from_slice(&42u64.to_le_bytes());
            b
        }),
        durability: Durability::Relaxed,
        table_quota: rouse_store::TableQuota::default(),
        trace_context: Some(unsampled.clone()),
        columns: Vec::new(),
        body_kind: rouse_store::BodyKind::default(),
    })
    .await
    .unwrap();

    let cancel = CancellationToken::new();
    let loop_ = DeliveryLoop::new(
        Arc::new(wal.clone()),
        egress,
        DeliveryConfig {
            initial_backoff: Duration::from_millis(5),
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
    let handle = tokio::spawn(loop_.run());
    wait_until(|| stats.delivered() == 1).await;
    cancel.cancel();
    handle.await.unwrap();

    let requests = mock.captured();
    assert_eq!(requests.len(), 1);
    assert!(
        requests[0].log_comment.is_none(),
        "unsampled attempt не меняет log_comment"
    );
    if let Some(tp) = &requests[0].traceparent {
        assert!(
            tp.ends_with("-00"),
            "если traceparent передаётся, sampled-бит равен 0"
        );
    }
    assert!(spans_for_trace(TraceId::from_bytes(unsampled.trace_id())).is_empty());

    wal.shutdown().await.unwrap();
}

#[cfg(feature = "otel")]
fn sample_arrow_ipc() -> Bytes {
    use arrow_array::{ArrayRef, UInt64Array};
    use arrow_schema::{DataType, Field, Schema};

    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::UInt64, false)]));
    let cols: Vec<ArrayRef> = vec![Arc::new(UInt64Array::from(vec![1u64, 2]))];
    let batch = arrow_array::RecordBatch::try_new(schema, cols).unwrap();
    rouse_codec::arrow::encode_arrow_ipc(&batch).unwrap()
}

fn reserve_addr() -> SocketAddr {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    listener.local_addr().unwrap()
}

fn write_binary_config(
    path: &Path,
    http_addr: SocketAddr,
    wal_dir: &Path,
    ch_endpoint: &str,
    otel_toml: &str,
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

[batching]
enabled = false

[routes."db.events"]
default_pool = "default"
policy = {{ type = "explicit" }}

[routes."db.events".pools.default]
compression = "None"
max_in_flight = 4

[[routes."db.events".pools.default.replicas]]
endpoint = "{ch_endpoint}"
weight = 1
{otel_toml}"#,
        wal_dir.display(),
    );
    std::fs::write(path, config).unwrap();
}

#[cfg(feature = "otel")]
#[tokio::test]
async fn binary_survives_unresponsive_otlp_and_tiny_queue() {
    use std::process::Command;

    let dir = tempfile::tempdir().unwrap();
    let http_addr = reserve_addr();

    // «Чёрная дыра» OTLP/gRPC: принимает TCP-соединения, но никогда не отвечает.
    let blackhole = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let otlp_addr = blackhole.local_addr().unwrap();
    let blackhole_cancel = CancellationToken::new();
    let bh_cancel = blackhole_cancel.clone();
    tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = bh_cancel.cancelled() => break,
                accepted = blackhole.accept() => {
                    let Ok((mut stream, _)) = accepted else { break };
                    tokio::spawn(async move {
                        let mut buf = [0u8; 1024];
                        loop {
                            match tokio::io::AsyncReadExt::read(&mut stream, &mut buf).await {
                                Ok(0) | Err(_) => break,
                                Ok(_) => {}
                            }
                        }
                    });
                }
            }
        }
    });

    let ch_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ch_addr = ch_listener.local_addr().unwrap();
    let received = Arc::new(AtomicU64::new(0));
    let ch_received = received.clone();
    let ch_cancel = CancellationToken::new();
    let ch_server_cancel = ch_cancel.clone();
    tokio::spawn(async move {
        loop {
            let accepted = tokio::select! {
                _ = ch_server_cancel.cancelled() => break,
                res = ch_listener.accept() => res,
            };
            let Ok((stream, _)) = accepted else { break };
            let reqs = ch_received.clone();
            tokio::spawn(async move {
                let service =
                    hyper::service::service_fn(move |req: Request<hyper::body::Incoming>| {
                        let reqs = reqs.clone();
                        async move {
                            let _ = req.into_body().collect().await;
                            reqs.fetch_add(1, Ordering::SeqCst);
                            Ok::<_, Infallible>(Response::new(Full::new(Bytes::new())))
                        }
                    });
                let _ = hyper::server::conn::http1::Builder::new()
                    .serve_connection(TokioIo::new(stream), service)
                    .await;
            });
        }
    });

    let otel_toml = format!(
        r#"
[otel]
enabled = true
endpoint = "http://{otlp_addr}"
protocol = "grpc"
sample_ratio = 1.0
max_queue_size = 1
max_export_batch_size = 1
scheduled_delay_ms = 10
export_timeout_ms = 50
shutdown_timeout_ms = 100
"#
    );
    let config_path = dir.path().join("agent.toml");
    write_binary_config(
        &config_path,
        http_addr,
        dir.path(),
        &format!("http://{ch_addr}"),
        &otel_toml,
    );

    let log_path = dir.path().join("agent.log");
    let log_file = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(&log_path)
        .unwrap();
    let mut child = Command::new(env!("CARGO_BIN_EXE_rouse-agent"))
        .arg("--config")
        .arg(&config_path)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::from(log_file))
        .spawn()
        .expect("запуск rouse-agent");

    let deadline = Instant::now() + Duration::from_secs(15);
    while TcpStream::connect(http_addr).await.is_err() {
        if let Some(status) = child.try_wait().unwrap() {
            let logs = std::fs::read_to_string(&log_path).unwrap_or_default();
            panic!("rouse-agent завершился до готовности ({status}):\n{logs}");
        }
        assert!(Instant::now() < deadline, "rouse-agent не поднялся за 15 с");
        tokio::time::sleep(Duration::from_millis(30)).await;
    }

    let arrow_ipc = sample_arrow_ipc();
    for i in 0..20 {
        let id = format!("otel-live-{i}");
        let (status, _, body) = http_push(
            http_addr,
            "POST",
            "/v1/batches",
            &[
                ("x-rouse-table", "db.events"),
                ("x-rouse-dedup-key", &id),
                ("x-rouse-format", "arrow_ipc"),
            ],
            &arrow_ipc,
        )
        .await;
        assert_eq!(
            status,
            StatusCode::ACCEPTED,
            "{}",
            String::from_utf8_lossy(&body)
        );
    }
    wait_until(|| received.load(Ordering::SeqCst) >= 20).await;

    let term = Command::new("kill")
        .args(["-TERM", &child.id().to_string()])
        .status()
        .unwrap();
    assert!(term.success());
    let exit = tokio::time::timeout(
        Duration::from_secs(10),
        tokio::task::spawn_blocking(move || child.wait()),
    )
    .await
    .expect("SIGTERM должен завершить процесс за 10 с даже при зависшем OTLP")
    .unwrap()
    .unwrap();
    assert!(exit.success(), "ожидался exit 0, получено {exit}");

    blackhole_cancel.cancel();
    ch_cancel.cancel();
}

#[tokio::test]
async fn binary_lint_validates_otel_section() {
    use std::process::Command;

    let dir = tempfile::tempdir().unwrap();
    let config_path = dir.path().join("lint.toml");

    #[cfg(feature = "otel")]
    {
        let enabled =
            "[otel]\nenabled = true\nendpoint = \"http://127.0.0.1:1\"\nsample_ratio = 1.0\n";
        write_binary_config(
            &config_path,
            reserve_addr(),
            dir.path(),
            "http://127.0.0.1:1",
            enabled,
        );
        let out = Command::new(env!("CARGO_BIN_EXE_rouse-agent"))
            .arg("--lint")
            .arg("--config")
            .arg(&config_path)
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "{}",
            String::from_utf8_lossy(&out.stderr)
        );
        assert!(String::from_utf8_lossy(&out.stdout).contains("IS OK!"));
    }

    #[cfg(not(feature = "otel"))]
    {
        let disabled = "[otel]\nenabled = false\n";
        write_binary_config(
            &config_path,
            reserve_addr(),
            dir.path(),
            "http://127.0.0.1:1",
            disabled,
        );
        let out = Command::new(env!("CARGO_BIN_EXE_rouse-agent"))
            .arg("--lint")
            .arg("--config")
            .arg(&config_path)
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "{}",
            String::from_utf8_lossy(&out.stderr)
        );

        let enabled = "[otel]\nenabled = true\n";
        write_binary_config(
            &config_path,
            reserve_addr(),
            dir.path(),
            "http://127.0.0.1:1",
            enabled,
        );
        let out = Command::new(env!("CARGO_BIN_EXE_rouse-agent"))
            .arg("--lint")
            .arg("--config")
            .arg(&config_path)
            .output()
            .unwrap();
        assert!(!out.status.success());
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(
            stderr.contains("OpenTelemetry") || stderr.contains("otel"),
            "ожидалась ошибка FeatureDisabled: {stderr}"
        );
    }

    // Невалидная секция [otel] отклоняется при любой сборке.
    let invalid = "[otel]\nenabled = true\nsample_ratio = 1.5\n";
    write_binary_config(
        &config_path,
        reserve_addr(),
        dir.path(),
        "http://127.0.0.1:1",
        invalid,
    );
    let out = Command::new(env!("CARGO_BIN_EXE_rouse-agent"))
        .arg("--lint")
        .arg("--config")
        .arg(&config_path)
        .output()
        .unwrap();
    assert!(!out.status.success());
}
