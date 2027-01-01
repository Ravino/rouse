//! Живой E2E-тест транспорта Agent ↔ Edge по gRPC `RouseStream` (Этап 4, WP5).
//!
//! В отдельном процессе запущен реальный бинарь `rouse-edge` (сборка с `otel`);
//! в тестовом процессе работает штатный пайплайн Agent (`IngressServers` -> `WalOutbox`
//! -> `DeliveryLoop` -> `AutoEgress` с `GrpcHttp2`), экспортирующий спаны через `OtelGuard`.
//! Отдельный тестовый бинарь нужен, потому что глобальный `tracing` subscriber в процессе
//! устанавливается один раз.
//!
//! Примечание: бинарь `rouse-agent` по умолчанию создаёт `ReplicaClientConfig::DirectHttp`
//! (`clickhouse.transport = "http"` (дефолт, либо `ROUSE_TRANSPORT=http`), `crates/rouse-agent/src/main.rs`), поэтому маршрут `AutoEdge`
//! здесь собирается из публичных компонентов `rouse_agent`.

#![cfg(feature = "otel")]
#![forbid(unsafe_code)]

mod common;

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use common::otel_live::{
    CollectedSpan, FAST_EXPORT_TOML, MockClickHouse, OtlpCollector, ProcessGuard, edge_bin,
    http_push, otel_toml, parse_traceparent, sample_arrow_ipc, unhex, write_edge_config,
};
use hyper::StatusCode;
use rouse_agent::ch_http::ClickHouseHttpConfig;
use rouse_agent::delivery::{DeliveryConfig, DeliveryLoop};
use rouse_agent::edge::{AutoEgress, EdgeEgressConfig, EdgeTransportPreference};
use rouse_agent::ingress::{IngressMetrics, IngressServers};
use rouse_agent::{AgentConfig, IngressConfig};
use rouse_core::{
    BatchId, BundleHash, Compression, Generation, PayloadFormat, PoolConfig, ReplicaConfig,
    RuntimeSnapshot, SchemaSnapshot, ShardPolicy, SnapshotStore, StreamRoute,
};
use rouse_store::{Durability, WalConfig, WalOutbox};
use rouse_telemetry::{OtelConfig, OtelProtocol};
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;
use tracing_subscriber::EnvFilter;

const TRACE_A: &str = "0123456789abcdef0123456789abcdef";
const TRACEPARENT_A: &str = "00-0123456789abcdef0123456789abcdef-0123456789abcdef-01";
const TRACE_B: &str = "ffffffffffffffffffffffffffffffff";
const TRACEPARENT_B: &str = "00-ffffffffffffffffffffffffffffffff-eeeeeeeeeeeeeeee-01";

fn test_snapshot(edge_url: &str) -> RuntimeSnapshot {
    let mut pools = BTreeMap::new();
    pools.insert(
        "default".to_owned(),
        PoolConfig {
            replicas: vec![ReplicaConfig {
                endpoint: edge_url.to_owned(),
                weight: 1,
            }],
            compression: Compression::None,
            max_in_flight: 4,
        },
    );
    let mut shards = BTreeMap::new();
    shards.insert(0, "default".to_owned());
    let mut streams = BTreeMap::new();
    streams.insert(
        "db.events".to_owned(),
        StreamRoute {
            storage: rouse_core::StorageBackend::Disk,
            push_schema: None,
            default_pool: "default".to_owned(),
            policy: ShardPolicy::Explicit,
            shards,
            pools,
            max_outbox_bytes: None,
            max_pending_batches: None,
            schema_validation: false,
            batching: None,
            durability: None,
        },
    );
    let mut snap = RuntimeSnapshot {
        generation: Generation(1),
        bundle_hash: BundleHash::ZERO,
        routes: rouse_core::RouteSnapshot {
            generation: Generation(1),
            streams,
        },
        schemas: SchemaSnapshot {
            generation: Generation(1),
            schemas: BTreeMap::new(),
        },
        transforms: Vec::new(),
        created_at_unix_ms: 1_800_000_000_000,
    };
    snap.bundle_hash = snap.compute_bundle_hash().unwrap();
    snap
}

fn agent_otel_config(endpoint: &str) -> OtelConfig {
    OtelConfig {
        enabled: true,
        endpoint: endpoint.to_owned(),
        protocol: OtelProtocol::Grpc,
        service_name: Some("rouse-agent".to_owned()),
        sample_ratio: 1.0,
        max_queue_size: 2048,
        max_export_batch_size: 128,
        scheduled_delay_ms: 50,
        export_timeout_ms: 1000,
        shutdown_timeout_ms: 2000,
    }
}

fn assert_stream_batch_hierarchy(
    spans: &[CollectedSpan],
    trace_hex: &str,
    traceparent: &str,
    row: u64,
    reqs: &[common::otel_live::RecordedChRequest],
) {
    let tid = unhex::<16>(trace_hex).unwrap();
    let (_, remote_parent) = parse_traceparent(traceparent).unwrap();
    let own: Vec<_> = spans.iter().filter(|s| s.trace_id == tid).collect();
    let names: Vec<_> = own
        .iter()
        .map(|s| format!("{}:{}", s.service_name, s.name))
        .collect();

    let pick = |service: &str, name: &str| {
        own.iter()
            .copied()
            .find(|s| s.service_name == service && s.name == name)
            .unwrap_or_else(|| panic!("нет спана {service}:{name} в {names:?}"))
    };
    let receive = pick("rouse-agent", "rouse.ingress.receive");
    let wal_append = pick("rouse-agent", "rouse.wal.append");
    let group_sync = spans
        .iter()
        .find(|s| {
            s.service_name == "rouse-agent"
                && s.name == "rouse.wal.group_sync"
                && s.links
                    .iter()
                    .any(|(lt, ls)| *lt == tid && *ls == wal_append.span_id)
        })
        .unwrap_or_else(|| panic!("нет group_sync со ссылкой на wal.append в {names:?}"));
    let delivery = pick("rouse-agent", "rouse.delivery");
    let agent_attempt = own
        .iter()
        .copied()
        .find(|s| {
            s.service_name == "rouse-agent"
                && s.name == "rouse.ch_insert_attempt"
                && s.attr("rouse.target") == Some("edge")
        })
        .expect("Agent ch_insert_attempt для Edge");
    let edge_batch = pick("rouse-edge", "rouse.edge.batch");
    let edge_attempt = pick("rouse-edge", "rouse.ch_insert_attempt");

    assert_eq!(receive.parent_span_id, remote_parent);
    assert_eq!(wal_append.parent_span_id, receive.span_id);
    assert_eq!(delivery.parent_span_id, wal_append.span_id);
    assert_eq!(agent_attempt.parent_span_id, delivery.span_id);
    assert_eq!(group_sync.parent_span_id, [0u8; 8]);
    assert_ne!(
        group_sync.trace_id, tid,
        "group_sync — отдельный root trace"
    );
    assert!(
        group_sync
            .links
            .iter()
            .any(|(lt, ls)| *lt == tid && *ls == wal_append.span_id),
        "group_sync должен ссылаться на wal.append"
    );

    assert_eq!(
        edge_batch.parent_span_id, agent_attempt.span_id,
        "edge.batch должен быть дочерним к attempt-спану Agent"
    );
    let edge_batch_id = edge_batch
        .attr("rouse.batch_id")
        .expect("batch_id на edge.batch");
    assert_eq!(
        Some(edge_batch_id),
        delivery.attr("rouse.batch_id"),
        "batch_id в edge.batch совпадает с delivery"
    );
    assert_eq!(edge_attempt.parent_span_id, edge_batch.span_id);
    assert_eq!(edge_attempt.attr("rouse.target"), Some("edge"));

    // На пути RouseStream фактический HTTP INSERT в ClickHouse выполняет Edge:
    // log_comment создаётся заново для его ch_insert_attempt (спецификация, раздел 8),
    // а контекст attempt-спана Agent служит родителем edge.batch через BatchFrame 4/5.
    let request = reqs
        .iter()
        .find(|r| {
            r.param("log_comment").as_deref()
                == Some(expected_comment(trace_hex, edge_attempt).as_str())
        })
        .unwrap_or_else(|| {
            panic!("mock CH не получил ожидаемый log_comment для {trace_hex}: {reqs:?}")
        });
    // DeliveryLoop перекодирует Arrow IPC в RowBinary `(UInt64 id, Int64 value)`.
    let mut expected_rowbinary = Vec::with_capacity(16);
    expected_rowbinary.extend_from_slice(&row.to_le_bytes());
    expected_rowbinary.extend_from_slice(&((row as i64) * 10).to_le_bytes());
    assert_eq!(request.body.as_ref(), expected_rowbinary.as_slice());
    assert_eq!(
        request.param("log_comment").as_deref(),
        Some(expected_comment(trace_hex, edge_attempt).as_str()),
        "log_comment должен точно совпадать с контекстом attempt-спана Edge"
    );
    let expected_query_id = edge_attempt
        .attr("ch.query_id")
        .expect("ch.query_id на Edge attempt");
    assert_eq!(request.query_id.as_deref(), Some(expected_query_id));
    assert!(!expected_query_id.is_empty());

    let (ch_tid, ch_parent) =
        parse_traceparent(request.traceparent.as_deref().expect("W3C header в CH")).unwrap();
    assert_eq!(ch_tid, tid);
    assert_eq!(
        ch_parent, edge_attempt.span_id,
        "traceparent в ClickHouse указывает на attempt-спан Edge"
    );
}

fn expected_comment(trace_hex: &str, attempt: &CollectedSpan) -> String {
    format!(
        "rouse_trace={trace_hex};rouse_span={}",
        attempt.span_id_hex()
    )
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn live_routestream_agent_edge_process_full_trace_hierarchy() {
    let dir = tempfile::tempdir().unwrap();
    let collector = OtlpCollector::start().await;
    let ch = MockClickHouse::start().await;

    // 1. Отдельный процесс `rouse-edge` с включённой секцией `[otel]`.
    let edge_addr = common::reserve_addr();
    let edge_cfg_path = dir.path().join("edge.toml");
    write_edge_config(
        &edge_cfg_path,
        edge_addr,
        &ch.url(),
        &otel_toml(&collector.endpoint(), "rouse-edge", FAST_EXPORT_TOML),
    );
    let mut edge = ProcessGuard::spawn(edge_bin(), &edge_cfg_path, &dir.path().join("edge.log"));
    edge.wait_ready(edge_addr).await;

    // 2. Глобальный tracing provider процесса Agent (единственный тест в этом бинаре).
    let agent_otel = agent_otel_config(&collector.endpoint());
    let otel_guard = rouse_telemetry::init_tracing(
        Some(&agent_otel),
        "rouse-agent",
        EnvFilter::new("rouse=info"),
    )
    .expect("инициализация OTel в тестовом процессе");

    // 3. Штатный пайплайн Agent: WAL -> Ingress -> DeliveryLoop -> AutoEgress(GrpcHttp2).
    let wal_dir = dir.path().join("wal");
    let wal = WalOutbox::open(WalConfig {
        dir: wal_dir,
        max_wal_bytes: 16 << 20,
        max_frame_bytes: 8 << 20,
        group_sync_delay: Duration::from_millis(1),
        ..WalConfig::default()
    })
    .await
    .unwrap();
    let store = Arc::new(SnapshotStore::default());
    let snap = test_snapshot(&format!("http://{edge_addr}"));
    store.activate(None, snap.clone()).unwrap();

    let http_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let http_addr = http_listener.local_addr().unwrap();
    let agent_cfg = AgentConfig {
        clickhouse: Default::default(),
        batching: rouse_agent::BatchingConfig::default(),
        memory_store: rouse_agent::MemoryStoreConfig::default(),
        schema_registries: ::std::collections::BTreeMap::new(),
        generation: 1,
        listen_http: http_addr,
        outbox_dir: dir.path().join("wal"),
        max_outbox_bytes: 64 << 20,
        ingress: IngressConfig {
            max_ingress_bytes: 4 << 20,
            durability: Durability::GroupSync,
            retry_after_secs: 1,
            ..IngressConfig::default()
        },
        routes: snap.routes.streams,
        schemas: BTreeMap::new(),
        transforms: Vec::new(),
        control: None,
        kafka_pull: Vec::new(),
        p2p: None,
        otel: Some(agent_otel),
        config_source: Default::default(),
    };
    let cancel = CancellationToken::new();
    let servers = IngressServers::start_with_telemetry(
        http_listener,
        &agent_cfg,
        store,
        wal.clone(),
        Arc::new(IngressMetrics::default()),
        Some(rouse_agent::telemetry::Telemetry::new()),
        cancel.child_token(),
    )
    .await
    .unwrap();

    let mut edge_egress_cfg = EdgeEgressConfig::new(format!("http://{edge_addr}"));
    edge_egress_cfg.transport = EdgeTransportPreference::Grpc;
    edge_egress_cfg.discovery_timeout = Duration::from_millis(500);
    edge_egress_cfg.negative_ttl = Duration::from_millis(100);
    edge_egress_cfg.connect_timeout = Duration::from_millis(500);
    edge_egress_cfg.reconnect_min = Duration::from_millis(20);
    edge_egress_cfg.reconnect_max = Duration::from_millis(200);
    edge_egress_cfg.fallback = Some(ClickHouseHttpConfig::new(ch.url(), "default", ""));
    let auto = AutoEgress::new(edge_egress_cfg).unwrap();
    let discover_deadline = Instant::now() + Duration::from_secs(3);
    while auto.edge().discover().await.is_none() {
        assert!(
            Instant::now() < discover_deadline,
            "Edge не обнаружен через capabilities"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    let delivery_loop = DeliveryLoop::new(
        Arc::new(wal.clone()),
        Arc::clone(&auto),
        DeliveryConfig {
            max_concurrency: 4,
            output_format: PayloadFormat::RowBinary,
            compression: Compression::None,
            max_attempts: 10,
            initial_backoff: Duration::from_millis(10),
            max_backoff: Duration::from_millis(100),
            idle_poll_interval: Duration::from_millis(5),
            ..DeliveryConfig::default()
        },
        cancel.child_token(),
    )
    .unwrap()
    .with_coalesce(rouse_agent::BatchingConfig {
        enabled: false,
        ..Default::default()
    });
    let stats = delivery_loop.stats();
    let delivery_handle = tokio::spawn(delivery_loop.run());

    // 4. Два батча с разными trace ID в одном мультиплексированном RouseStream.
    let body_a = sample_arrow_ipc(11);
    let body_b = sample_arrow_ipc(22);
    for (batch_id, traceparent, payload) in [
        (BatchId::new(), TRACEPARENT_A, &body_a),
        (BatchId::new(), TRACEPARENT_B, &body_b),
    ] {
        let (status, _, resp_body) = http_push(
            http_addr,
            "/v1/batches",
            &[
                ("x-rouse-table", "db.events"),
                ("x-rouse-batch-id", &batch_id.to_string()),
                ("x-rouse-format", "arrow_ipc"),
                ("traceparent", traceparent),
            ],
            payload,
        )
        .await;
        assert_eq!(
            status,
            StatusCode::ACCEPTED,
            "{}",
            String::from_utf8_lossy(&resp_body)
        );
    }

    let reqs = ch.wait_for_requests(2).await;
    // Ждём все 8 спанов каждого трейса: `rouse.delivery` закрывается после WAL ACK
    // в `complete_delivered`, поэтому может экспортироваться позже остальных семи.
    const EXPECTED_SPANS: [(&str, &str); 8] = [
        ("rouse-agent", "rouse.ingress.receive"),
        ("rouse-agent", "rouse.ingress.decode"),
        ("rouse-agent", "rouse.wal.append"),
        ("rouse-agent", "rouse.delivery"),
        ("rouse-agent", "rouse.delivery.encode"),
        ("rouse-agent", "rouse.ch_insert_attempt"),
        ("rouse-edge", "rouse.edge.batch"),
        ("rouse-edge", "rouse.ch_insert_attempt"),
    ];
    for trace_hex in [TRACE_A, TRACE_B] {
        collector
            .wait_until(Duration::from_secs(10), || {
                let spans = collector.spans_for_trace(trace_hex);
                EXPECTED_SPANS
                    .iter()
                    .all(|(service, name)| {
                        spans
                            .iter()
                            .any(|s| s.service_name == *service && s.name == *name)
                    })
                    .then_some(())
            })
            .await;
    }
    let all_spans = collector.spans();

    assert_stream_batch_hierarchy(&all_spans, TRACE_A, TRACEPARENT_A, 11, &reqs);
    assert_stream_batch_hierarchy(&all_spans, TRACE_B, TRACEPARENT_B, 22, &reqs);

    // 5. Штатная остановка и проверка exit-кодов процесса Edge.
    cancel.cancel();
    tokio::time::timeout(Duration::from_secs(10), delivery_handle)
        .await
        .expect("DeliveryLoop остановился за 10 с")
        .unwrap();
    assert_eq!(stats.dlq(), 0, "доставка не должна уходить в DLQ");
    auto.edge().shutdown().await;
    drop(auto);
    servers.shutdown().await;
    wal.shutdown().await.unwrap();
    otel_guard.shutdown().await.expect("flush OTel Agent");

    let exit = edge.sigterm_and_wait().await;
    assert!(exit.success(), "rouse-edge завершился с {exit}");

    let all_spans = collector.spans();
    let client_streams: Vec<_> = all_spans
        .iter()
        .filter(|s| s.service_name == "rouse-agent" && s.name == "rouse.edge.stream")
        .collect();
    assert_eq!(
        client_streams.len(),
        1,
        "оба батча мультиплексированы в один stream"
    );
    let server_streams: Vec<_> = all_spans
        .iter()
        .filter(|s| s.service_name == "rouse-edge" && s.name == "rouse.edge.stream")
        .collect();
    assert_eq!(server_streams.len(), 1);
    for stream in [&client_streams[0], &server_streams[0]] {
        assert_ne!(stream.trace_id_hex(), TRACE_A);
        assert_ne!(stream.trace_id_hex(), TRACE_B);
    }
    assert_eq!(server_streams[0].parent_span_id, client_streams[0].span_id);

    ch.shutdown().await;
    collector.shutdown().await;
}
