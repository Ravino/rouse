//! Интеграционные тесты WP4 (OpenTelemetry): трассировка `KafkaPullEngine`
//! (`rouse.kafka.process` → `decode` / `wal.append` → `delivery` → `ch_insert_attempt`,
//! а также `rouse.kafka.commit` после успешного commit offsets).

#![forbid(unsafe_code)]
#![cfg(all(feature = "otel", feature = "kafka", feature = "clickhouse"))]

use std::collections::BTreeMap;
use std::convert::Infallible;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Mutex, OnceLock};
use std::time::Duration;

use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::{Request, Response};
use hyper_util::rt::TokioIo;
use opentelemetry::trace::{SpanId, SpanKind, Status, TraceId, TracerProvider};
use opentelemetry_sdk::trace::{InMemorySpanExporter, Sampler, SdkTracerProvider, SpanData};
use rouse_agent::ch_http::{ClickHouseHttpConfig, ClickHouseHttpEgress};
use rouse_agent::delivery::{DeliveryConfig, DeliveryLoop};
use rouse_agent::kafka::{
    KafkaCommitOffset, KafkaOffset, KafkaPartition, KafkaRecord, KafkaSource, KafkaSourceError,
    KafkaSourceEvent, RebalanceEvent,
};
use rouse_agent::{IngressConfig, KafkaPullConfig, KafkaPullEngine};
use rouse_core::{
    BundleHash, ColumnMapping, Compression, Generation, PoolConfig, ReplicaConfig, RuntimeSnapshot,
    SchemaDefinition, SchemaFormat, SchemaId, SchemaSnapshot, ShardPolicy, SnapshotStore,
    StreamRoute,
};
use rouse_store::{Outbox, OutboxCursor, ReadLimits, WalConfig, WalOutbox};
use tokio::net::TcpListener;
use tokio::sync::{Mutex as AsyncMutex, mpsc};
use tokio_util::sync::CancellationToken;
use tracing_opentelemetry::OpenTelemetryLayer;
use tracing_subscriber::Registry;
use tracing_subscriber::layer::SubscriberExt;

struct TestTracing {
    exporter: InMemorySpanExporter,
    _provider: SdkTracerProvider,
}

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
        let layer = OpenTelemetryLayer::new(provider.tracer("rouse-agent-kafka-test"));
        let subscriber = Registry::default().with(layer);
        tracing::subscriber::set_global_default(subscriber)
            .expect("глобальный subscriber для OTel-тестов устанавливается один раз");
        TestTracing {
            exporter,
            _provider: provider,
        }
    })
}

fn spans_for_trace(trace_id: TraceId) -> Vec<SpanData> {
    test_tracing()
        .exporter
        .get_finished_spans()
        .unwrap()
        .into_iter()
        .filter(|span| span.span_context.trace_id() == trace_id)
        .collect()
}

fn attr_str<'a>(span: &'a SpanData, key: &str) -> Option<&'a str> {
    span.attributes
        .iter()
        .find(|kv| kv.key.as_str() == key)
        .and_then(|kv| match &kv.value {
            opentelemetry::Value::String(value) => Some(value.as_str()),
            _ => None,
        })
}

fn attr_u64(span: &SpanData, key: &str) -> Option<u64> {
    span.attributes
        .iter()
        .find(|kv| kv.key.as_str() == key)
        .and_then(|kv| match kv.value {
            opentelemetry::Value::I64(value) => u64::try_from(value).ok(),
            _ => None,
        })
}

fn find_span<'a>(spans: &'a [SpanData], name: &str) -> &'a SpanData {
    spans
        .iter()
        .find(|span| span.name.as_ref() == name)
        .unwrap_or_else(|| {
            let names: Vec<_> = spans.iter().map(|span| span.name.as_ref()).collect();
            panic!("span {name} не найден среди {names:?}")
        })
}

/// `rouse.kafka.commit` — корневой спан со ссылками на batch/record-спаны, поэтому
/// его `trace_id` отличается от `trace_id` порции.
fn find_commit_for(process: &SpanData) -> SpanData {
    test_tracing()
        .exporter
        .get_finished_spans()
        .unwrap()
        .into_iter()
        .filter(|span| {
            span.name.as_ref() == "rouse.kafka.commit"
                && span
                    .links
                    .iter()
                    .any(|link| link.span_context.span_id() == process.span_context.span_id())
        })
        .collect::<Vec<_>>()
        .into_iter()
        .next()
        .expect("rouse.kafka.commit со ссылкой на process")
}

fn remote_traceparent(marker: u8) -> (TraceId, SpanId, String) {
    let trace_id = TraceId::from_bytes([marker; 16]);
    let span_id = SpanId::from_bytes([0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, marker]);
    let traceparent = format!(
        "00-{}-{:016x}-01",
        format!("{marker:02x}").repeat(16),
        u64::from_be_bytes(span_id.to_bytes())
    );
    (trace_id, span_id, traceparent)
}

fn test_store() -> Arc<SnapshotStore> {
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
    let mut streams = BTreeMap::new();
    streams.insert(
        "db.events".to_owned(),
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
    let mut schemas = BTreeMap::new();
    schemas.insert(
        SchemaId(1),
        SchemaDefinition {
            id: SchemaId(1),
            generation: Generation::INITIAL,
            format: SchemaFormat::JsonSchema,
            subject: "events-value".to_owned(),
            version: 1,
            definition: r#"{"type":"object","required":["id","name"],"properties":{"id":{"type":"integer"},"name":{"type":"string"}}}"#.to_owned(),
            columns: vec![
                ColumnMapping {
                    source_path: "id".to_owned(),
                    ch_column: "id".to_owned(),
                    ch_type: "UInt64".to_owned(),
                    nullable: false,
                },
                ColumnMapping {
                    source_path: "name".to_owned(),
                    ch_column: "name".to_owned(),
                    ch_type: "String".to_owned(),
                    nullable: false,
                },
            ],
        },
    );
    let store = SnapshotStore::default();
    let mut snap = RuntimeSnapshot {
        generation: Generation(1),
        bundle_hash: BundleHash::ZERO,
        routes: rouse_core::RouteSnapshot {
            generation: Generation(1),
            streams,
        },
        schemas: SchemaSnapshot {
            generation: Generation(1),
            schemas,
        },
        transforms: Vec::new(),
        created_at_unix_ms: 1_800_000_000_000,
    };
    snap.bundle_hash = snap.compute_bundle_hash().unwrap();
    store.activate(None, snap).unwrap();
    Arc::new(store)
}

fn record(topic: &str, partition: i32, offset: i64, payload: &[u8]) -> KafkaRecord {
    KafkaRecord {
        partition: KafkaPartition {
            topic: topic.to_owned(),
            partition,
        },
        offset: KafkaOffset(offset),
        key: Some(Bytes::from_static(b"secret-kafka-key")),
        payload: Bytes::copy_from_slice(payload),
        timestamp_ms: None,
        headers: Vec::new(),
    }
}

fn with_traceparent(mut record: KafkaRecord, traceparent: &str) -> KafkaRecord {
    record.headers.push((
        "traceparent".to_owned(),
        Bytes::copy_from_slice(traceparent.as_bytes()),
    ));
    record.headers.push((
        "x-custom-secret-header".to_owned(),
        Bytes::from_static(b"secret-header-value"),
    ));
    record
}

struct MockSource {
    events: AsyncMutex<mpsc::UnboundedReceiver<KafkaSourceEvent>>,
    committed: Mutex<Vec<KafkaCommitOffset>>,
    commit_attempts: AtomicU64,
    fail_commits: AtomicU64,
}

impl MockSource {
    fn new(events: mpsc::UnboundedReceiver<KafkaSourceEvent>) -> Self {
        Self {
            events: AsyncMutex::new(events),
            committed: Mutex::new(Vec::new()),
            commit_attempts: AtomicU64::new(0),
            fail_commits: AtomicU64::new(0),
        }
    }
}

impl KafkaSource for MockSource {
    async fn next_event(&self) -> Result<Option<KafkaSourceEvent>, KafkaSourceError> {
        Ok(self.events.lock().await.recv().await)
    }

    async fn pause(
        &self,
        assignment: &rouse_agent::kafka::KafkaAssignment,
        _partitions: &[KafkaPartition],
    ) -> Result<(), KafkaSourceError> {
        assignment.check_generation(1)
    }

    async fn resume(
        &self,
        assignment: &rouse_agent::kafka::KafkaAssignment,
        _partitions: &[KafkaPartition],
    ) -> Result<(), KafkaSourceError> {
        assignment.check_generation(1)
    }

    async fn commit_offsets(
        &self,
        assignment: &rouse_agent::kafka::KafkaAssignment,
        offsets: &[KafkaCommitOffset],
    ) -> Result<(), KafkaSourceError> {
        assignment.check_generation(1)?;
        self.commit_attempts.fetch_add(1, Ordering::SeqCst);
        if self.fail_commits.load(Ordering::SeqCst) > 0 {
            self.fail_commits.fetch_sub(1, Ordering::SeqCst);
            return Err(KafkaSourceError::Commit(
                "temporary-broker-error".to_owned(),
            ));
        }
        self.committed.lock().unwrap().extend_from_slice(offsets);
        Ok(())
    }
}

struct RunningEngine {
    _dir: tempfile::TempDir,
    wal: WalOutbox,
    source: Arc<MockSource>,
    tx: mpsc::UnboundedSender<KafkaSourceEvent>,
    cancel: CancellationToken,
    handle: tokio::task::JoinHandle<Result<(), KafkaSourceError>>,
}

async fn start_engine(retry_backoff: Duration) -> RunningEngine {
    let dir = tempfile::tempdir().unwrap();
    let wal = WalOutbox::open(WalConfig::new(dir.path(), 64 << 20))
        .await
        .unwrap();
    let (tx, rx) = mpsc::unbounded_channel();
    let source = Arc::new(MockSource::new(rx));
    let cancel = CancellationToken::new();
    let mut pull_cfg = KafkaPullConfig::new("db.events", "cg-otel", SchemaId(1));
    pull_cfg.retry_backoff = retry_backoff;
    let engine = KafkaPullEngine::from_snapshot(
        Arc::clone(&source),
        wal.clone(),
        test_store(),
        IngressConfig::default(),
        pull_cfg,
        cancel.clone(),
    )
    .unwrap();
    let handle = tokio::spawn(async move { engine.run().await });
    RunningEngine {
        _dir: dir,
        wal,
        source,
        tx,
        cancel,
        handle,
    }
}

impl RunningEngine {
    fn assign(&self, partitions: Vec<KafkaPartition>) {
        self.tx
            .send(KafkaSourceEvent::Rebalance(RebalanceEvent::Assigned(
                rouse_agent::kafka::KafkaAssignment {
                    generation: 1,
                    partitions,
                },
            )))
            .unwrap();
    }

    async fn shutdown(self) {
        self.cancel.cancel();
        drop(self.tx);
        self.handle.await.unwrap().unwrap();
        self.wal.shutdown().await.unwrap();
    }
}

async fn wait_until(mut check: impl FnMut() -> bool) {
    for _ in 0..300 {
        if check() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("условие не выполнилось за 3 секунды");
}

#[derive(Debug, Clone)]
struct CapturedCh {
    log_comment: Option<String>,
    traceparent: Option<String>,
}

async fn start_mock_ch() -> (SocketAddr, Arc<Mutex<Vec<CapturedCh>>>, CancellationToken) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let captured = Arc::new(Mutex::new(Vec::new()));
    let cancel = CancellationToken::new();
    let server_cancel = cancel.clone();
    let server_captured = Arc::clone(&captured);
    tokio::spawn(async move {
        loop {
            let accepted = tokio::select! {
                _ = server_cancel.cancelled() => break,
                res = listener.accept() => res,
            };
            let Ok((stream, _)) = accepted else { break };
            let reqs = Arc::clone(&server_captured);
            tokio::spawn(async move {
                let service =
                    hyper::service::service_fn(move |req: Request<hyper::body::Incoming>| {
                        let reqs = Arc::clone(&reqs);
                        async move {
                            let (parts, body) = req.into_parts();
                            let _ = body.collect().await;
                            let query = parts.uri.query().unwrap_or("");
                            let log_comment = query.split('&').find_map(|pair| {
                                pair.strip_prefix("log_comment=").map(percent_decode)
                            });
                            reqs.lock().unwrap().push(CapturedCh {
                                log_comment,
                                traceparent: parts
                                    .headers
                                    .get("traceparent")
                                    .and_then(|v| v.to_str().ok())
                                    .map(str::to_owned),
                            });
                            Ok::<_, Infallible>(Response::new(Full::new(Bytes::new())))
                        }
                    });
                let _ = hyper::server::conn::http1::Builder::new()
                    .serve_connection(TokioIo::new(stream), service)
                    .await;
            });
        }
    });
    (addr, captured, cancel)
}

fn percent_decode(input: &str) -> String {
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%'
            && i + 2 < bytes.len()
            && let Ok(hex) = u8::from_str_radix(&input[i + 1..i + 3], 16)
        {
            out.push(hex);
            i += 3;
        } else if bytes[i] == b'+' {
            out.push(b' ');
            i += 1;
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn assert_no_sensitive_attributes(spans: &[SpanData]) {
    for span in spans {
        for kv in &span.attributes {
            let rendered = format!("{kv:?}");
            for forbidden in [
                "secret-kafka-key",
                "secret-header-value",
                "\"id\":",
                "traceparent",
                "tracestate",
                "x-custom-secret-header",
                "temporary-broker-error",
                "INSERT INTO",
                "raw-secret-error-body",
            ] {
                assert!(
                    !rendered.contains(forbidden),
                    "утечка {forbidden} в атрибутах спана {}: {rendered}",
                    span.name
                );
            }
        }
    }
}

#[tokio::test]
async fn kafka_single_parent_links_wal_delivery_ch_and_commit() {
    let _ = test_tracing();
    let (trace_id, remote_span, traceparent) = remote_traceparent(0x11);
    let (ch_addr, ch_requests, ch_cancel) = start_mock_ch().await;

    let engine = start_engine(Duration::from_millis(5)).await;
    engine.assign(vec![KafkaPartition {
        topic: "events".to_owned(),
        partition: 0,
    }]);

    let records = vec![
        with_traceparent(
            record("events", 0, 0, br#"{"id":1,"name":"one"}"#),
            &traceparent,
        ),
        with_traceparent(
            record("events", 0, 1, br#"{"id":2,"name":"two"}"#),
            &traceparent,
        ),
    ];
    engine.tx.send(KafkaSourceEvent::Records(records)).unwrap();
    wait_until(|| !engine.source.committed.lock().unwrap().is_empty()).await;

    let entries = engine
        .wal
        .read(OutboxCursor::default(), ReadLimits::default())
        .await
        .unwrap();
    assert_eq!(entries.len(), 1);
    let stored = entries[0].trace_context.clone().unwrap();

    // Доставляем записанный батч в mock ClickHouse и проверяем сквозную иерархию.
    let mut ch_cfg = ClickHouseHttpConfig::new(format!("http://{ch_addr}"), "default", "");
    ch_cfg.request_timeout = Duration::from_secs(2);
    let egress = Arc::new(ClickHouseHttpEgress::new(ch_cfg).unwrap());
    let cancel = CancellationToken::new();
    let delivery = DeliveryLoop::new(
        Arc::new(engine.wal.clone()),
        egress,
        DeliveryConfig {
            initial_backoff: Duration::from_millis(5),
            max_backoff: Duration::from_millis(10),
            idle_poll_interval: Duration::from_millis(5),
            ..Default::default()
        },
        cancel.clone(),
    )
    .unwrap();
    let stats = delivery.stats();
    let handle = tokio::spawn(delivery.run());
    wait_until(|| stats.delivered() == 1).await;
    cancel.cancel();
    handle.await.unwrap();
    ch_cancel.cancel();

    let spans = spans_for_trace(trace_id);
    let process = find_span(&spans, "rouse.kafka.process");
    assert_eq!(process.span_kind, SpanKind::Consumer);
    assert_eq!(process.parent_span_id, remote_span);
    assert!(process.parent_span_is_remote);
    assert_eq!(attr_str(process, "messaging.system.name"), Some("kafka"));
    assert_eq!(
        attr_str(process, "messaging.operation.name"),
        Some("process")
    );
    assert_eq!(
        attr_str(process, "messaging.operation.type"),
        Some("process")
    );
    assert_eq!(attr_u64(process, "messaging.batch.message_count"), Some(2));
    assert_eq!(
        attr_str(process, "messaging.destination.name"),
        Some("events")
    );
    assert_eq!(attr_u64(process, "messaging.kafka.partition"), Some(0));
    assert!(process.links.is_empty());

    let decodes: Vec<_> = spans
        .iter()
        .filter(|span| span.name.as_ref() == "rouse.kafka.decode")
        .collect();
    assert_eq!(decodes.len(), 2);
    for (idx, decode) in decodes.iter().enumerate() {
        assert_eq!(decode.span_kind, SpanKind::Internal);
        assert_eq!(decode.parent_span_id, remote_span);
        assert_eq!(
            attr_str(decode, "messaging.destination.name"),
            Some("events")
        );
        assert_eq!(attr_u64(decode, "messaging.kafka.partition"), Some(0));
        assert_eq!(attr_u64(decode, "messaging.kafka.offset"), Some(idx as u64));
    }

    let wal_span = find_span(&spans, "rouse.wal.append");
    assert_eq!(wal_span.parent_span_id, process.span_context.span_id());
    assert_eq!(stored.trace_id(), trace_id.to_bytes());
    assert_eq!(stored.span_id(), wal_span.span_context.span_id().to_bytes());

    let delivery_span = find_span(&spans, "rouse.delivery");
    assert_eq!(
        delivery_span.parent_span_id,
        wal_span.span_context.span_id()
    );
    let attempt = find_span(&spans, "rouse.ch_insert_attempt");
    assert_eq!(attempt.span_kind, SpanKind::Client);
    assert_eq!(attempt.parent_span_id, delivery_span.span_context.span_id());

    let ch_reqs = ch_requests.lock().unwrap().clone();
    assert_eq!(ch_reqs.len(), 1);
    let trace_hex = format!("{:032x}", u128::from_be_bytes(trace_id.to_bytes()));
    let span_hex = format!(
        "{:016x}",
        u64::from_be_bytes(attempt.span_context.span_id().to_bytes())
    );
    assert_eq!(
        ch_reqs[0].log_comment.as_deref(),
        Some(format!("rouse_trace={trace_hex};rouse_span={span_hex}").as_str())
    );
    assert_eq!(
        ch_reqs[0].traceparent.as_deref(),
        Some(format!("00-{trace_hex}-{span_hex}-01").as_str())
    );

    let commit = find_commit_for(process);
    assert_eq!(commit.span_kind, SpanKind::Client);
    assert_eq!(commit.parent_span_id, SpanId::INVALID);
    assert_eq!(attr_str(&commit, "messaging.system.name"), Some("kafka"));
    assert_eq!(
        attr_str(&commit, "messaging.operation.name"),
        Some("settle")
    );
    assert_eq!(
        attr_str(&commit, "messaging.operation.type"),
        Some("settle")
    );
    let linked_ids: Vec<_> = commit
        .links
        .iter()
        .map(|link| link.span_context.span_id())
        .collect();
    assert!(linked_ids.contains(&process.span_context.span_id()));
    for decode in &decodes {
        assert!(linked_ids.contains(&decode.span_context.span_id()));
    }

    assert_no_sensitive_attributes(&spans);
    engine.shutdown().await;
}

#[tokio::test]
async fn kafka_multiple_parents_cap_128_and_dropped_links() {
    let _ = test_tracing();
    let engine = start_engine(Duration::from_millis(5)).await;
    engine.assign(vec![KafkaPartition {
        topic: "events".to_owned(),
        partition: 1,
    }]);

    let mut trace_ids = Vec::new();
    let mut records = Vec::new();
    for idx in 0..130u8 {
        let (trace_id, _, traceparent) = remote_traceparent(0x40u8.wrapping_add(idx));
        trace_ids.push(trace_id);
        records.push(with_traceparent(
            record(
                "events",
                1,
                idx as i64,
                format!(r#"{{"id":{idx},"name":"n{idx}"}}"#).as_bytes(),
            ),
            &traceparent,
        ));
    }
    engine.tx.send(KafkaSourceEvent::Records(records)).unwrap();
    wait_until(|| !engine.source.committed.lock().unwrap().is_empty()).await;

    // Все родители разные, но каждый `decode` принадлежит своему trace_id; root-спаны `process`
    // и `commit` имеют собственные trace_id. Находим их через links первого трасса.
    let first_spans = spans_for_trace(trace_ids[0]);
    let decode0 = find_span(&first_spans, "rouse.kafka.decode");
    let all_spans = test_tracing().exporter.get_finished_spans().unwrap();
    let process = all_spans
        .iter()
        .find(|span| {
            span.name.as_ref() == "rouse.kafka.process"
                && span
                    .links
                    .iter()
                    .any(|link| link.span_context.trace_id() == trace_ids[0])
        })
        .expect("process с links на родителей");
    assert_eq!(process.span_kind, SpanKind::Consumer);
    assert_eq!(process.parent_span_id, SpanId::INVALID);
    assert!(!process.parent_span_is_remote);
    assert_eq!(process.links.len(), 128);
    assert_eq!(attr_u64(process, "rouse.trace_links_dropped"), Some(2));
    assert_eq!(
        attr_u64(process, "messaging.batch.message_count"),
        Some(130)
    );
    assert_eq!(attr_u64(decode0, "messaging.kafka.partition"), Some(1));

    let commit = all_spans
        .iter()
        .find(|span| {
            span.name.as_ref() == "rouse.kafka.commit"
                && span
                    .links
                    .iter()
                    .any(|link| link.span_context.span_id() == process.span_context.span_id())
        })
        .expect("commit со ссылкой на process");
    assert_eq!(commit.links.len(), 128);
    assert_eq!(attr_u64(commit, "rouse.trace_links_dropped"), Some(3));

    let process_spans = spans_for_trace(process.span_context.trace_id());
    let wal_span = find_span(&process_spans, "rouse.wal.append");
    assert_eq!(wal_span.parent_span_id, process.span_context.span_id());
    assert_no_sensitive_attributes(&all_spans);

    engine.shutdown().await;
}

#[tokio::test]
async fn kafka_no_headers_root_and_empty_poll_creates_no_spans() {
    let _ = test_tracing();
    let engine = start_engine(Duration::from_millis(5)).await;
    engine.assign(vec![KafkaPartition {
        topic: "events".to_owned(),
        partition: 2,
    }]);

    // Пустой poll не создаёт ни process/decode/commit спанов и не вызывает commit_offsets.
    engine
        .tx
        .send(KafkaSourceEvent::Records(Vec::new()))
        .unwrap();
    tokio::time::sleep(Duration::from_millis(30)).await;
    assert_eq!(engine.source.commit_attempts.load(Ordering::SeqCst), 0);

    engine
        .tx
        .send(KafkaSourceEvent::Records(vec![record(
            "events",
            2,
            0,
            br#"{"id":7,"name":"root"}"#,
        )]))
        .unwrap();
    wait_until(|| !engine.source.committed.lock().unwrap().is_empty()).await;

    let all_spans = test_tracing().exporter.get_finished_spans().unwrap();
    let process = all_spans
        .iter()
        .find(|span| {
            span.name.as_ref() == "rouse.kafka.process"
                && attr_u64(span, "messaging.kafka.partition") == Some(2)
        })
        .expect("root process для записи без headers");
    assert_eq!(process.parent_span_id, SpanId::INVALID);
    assert!(process.links.is_empty());
    assert_eq!(attr_u64(process, "rouse.trace_links_dropped"), None);

    let process_spans = spans_for_trace(process.span_context.trace_id());
    let decode = find_span(&process_spans, "rouse.kafka.decode");
    assert_eq!(decode.parent_span_id, process.span_context.span_id());
    let wal_span = find_span(&process_spans, "rouse.wal.append");
    assert_eq!(wal_span.parent_span_id, process.span_context.span_id());
    let commit = find_commit_for(process);
    assert_eq!(
        attr_str(&commit, "messaging.destination.name"),
        Some("events")
    );

    assert_no_sensitive_attributes(&process_spans);
    engine.shutdown().await;
}

#[tokio::test]
async fn kafka_commit_span_emitted_only_after_successful_retry() {
    let _ = test_tracing();
    let (trace_id, _, traceparent) = remote_traceparent(0x22);
    let engine = start_engine(Duration::from_millis(5)).await;
    engine.source.fail_commits.store(1, Ordering::SeqCst);
    engine.assign(vec![KafkaPartition {
        topic: "events".to_owned(),
        partition: 3,
    }]);

    engine
        .tx
        .send(KafkaSourceEvent::Records(vec![with_traceparent(
            record("events", 3, 0, br#"{"id":9,"name":"retry"}"#),
            &traceparent,
        )]))
        .unwrap();
    wait_until(|| !engine.source.committed.lock().unwrap().is_empty()).await;
    assert_eq!(engine.source.commit_attempts.load(Ordering::SeqCst), 2);

    let spans = spans_for_trace(trace_id);
    let process = find_span(&spans, "rouse.kafka.process");
    let commits = find_commit_for(process);
    assert!(!matches!(commits.status, Status::Error { .. }));
    assert_no_sensitive_attributes(&spans);

    engine.shutdown().await;
}

#[tokio::test]
async fn kafka_mixed_topics_omit_shared_destination_attributes() {
    let _ = test_tracing();
    let (trace_id, _, traceparent) = remote_traceparent(0x33);
    let engine = start_engine(Duration::from_millis(5)).await;
    let p0 = KafkaPartition {
        topic: "events-a".to_owned(),
        partition: 0,
    };
    let p1 = KafkaPartition {
        topic: "events-b".to_owned(),
        partition: 1,
    };
    engine.assign(vec![p0.clone(), p1.clone()]);
    engine
        .tx
        .send(KafkaSourceEvent::Records(vec![
            with_traceparent(record_topic(&p0, 0), &traceparent),
            with_traceparent(record_topic(&p1, 0), &traceparent),
        ]))
        .unwrap();
    wait_until(|| !engine.source.committed.lock().unwrap().is_empty()).await;

    let spans = spans_for_trace(trace_id);
    let process = find_span(&spans, "rouse.kafka.process");
    assert_eq!(attr_str(process, "messaging.destination.name"), None);
    assert_eq!(attr_u64(process, "messaging.kafka.partition"), None);
    assert_eq!(attr_u64(process, "messaging.batch.message_count"), Some(2));

    engine.shutdown().await;
}

fn record_topic(partition: &KafkaPartition, offset: i64) -> KafkaRecord {
    KafkaRecord {
        partition: partition.clone(),
        offset: KafkaOffset(offset),
        key: None,
        payload: Bytes::from_static(br#"{"id":1,"name":"multi"}"#),
        timestamp_ms: None,
        headers: Vec::new(),
    }
}
