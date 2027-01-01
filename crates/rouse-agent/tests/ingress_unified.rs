//! Интеграционные тесты единого мультипротокольного входа `ingress.listen_unified`:
//! HTTP/1.1, gRPC (HTTP/2 prior knowledge) и UDP RU1 на одном порту поверх общего WAL.

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::{Method, Request, StatusCode};
use hyper_util::rt::TokioIo;
use rouse_agent::ingress::{IngressMetrics, IngressServers};
use rouse_agent::telemetry::Telemetry;
use rouse_agent::{
    AgentConfig, ConfigError, ConfigFormat, IngressConfig, LocalConfigSource, UdpIngressConfig,
};
use rouse_core::{
    BatchId, BundleHash, ColumnMapping, Compression, Generation, PayloadFormat, PoolConfig,
    ReplicaConfig, SchemaDefinition, SchemaFormat, SchemaId, SchemaSnapshot, ShardPolicy,
    SnapshotStore, StreamRoute,
};
use rouse_proto::v1::ingest_client::IngestClient;
use rouse_proto::v1::{
    BatchMetadata as WireMetadata, Compression as WireCompression, PayloadFormat as WireFormat,
    PushBatchRequest,
};
use rouse_store::{Outbox, OutboxCursor, ReadLimits, WalConfig, WalOutbox};
use tempfile::TempDir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream, UdpSocket};
use tokio_util::sync::CancellationToken;

fn test_snapshot() -> rouse_core::RuntimeSnapshot {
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
    let route = StreamRoute {
        storage: rouse_core::StorageBackend::Disk,
        push_schema: None,
        default_pool: "default".to_owned(),
        policy: ShardPolicy::Explicit,
        shards: BTreeMap::new(),
        pools,
        max_outbox_bytes: None,
        max_pending_batches: None,
        schema_validation: true,
        batching: None,
        durability: None,
    };
    let mut streams = BTreeMap::new();
    streams.insert("db.events".to_owned(), route);
    let mut schemas = BTreeMap::new();
    schemas.insert(
        SchemaId(1),
        SchemaDefinition {
            id: SchemaId(1),
            generation: Generation(1),
            format: SchemaFormat::JsonSchema,
            subject: "db.events-value".to_owned(),
            version: 1,
            definition: r#"{"type":"object"}"#.to_owned(),
            columns: vec![ColumnMapping {
                source_path: "value".to_owned(),
                ch_column: "value".to_owned(),
                ch_type: "String".to_owned(),
                nullable: false,
            }],
        },
    );
    let mut snap = rouse_core::RuntimeSnapshot {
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
    snap
}

async fn free_addr() -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    drop(listener);
    addr
}

fn agent_config(
    http_addr: SocketAddr,
    unified_addr: SocketAddr,
    outbox_dir: std::path::PathBuf,
) -> AgentConfig {
    AgentConfig {
        clickhouse: Default::default(),
        batching: rouse_agent::BatchingConfig::default(),
        memory_store: rouse_agent::MemoryStoreConfig::default(),
        schema_registries: ::std::collections::BTreeMap::new(),
        generation: 1,
        listen_http: http_addr,
        outbox_dir,
        max_outbox_bytes: 4 << 20,
        ingress: IngressConfig {
            listen_unified: Some(unified_addr),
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
    }
}

async fn open_wal(dir: &std::path::Path) -> WalOutbox {
    WalOutbox::open(WalConfig {
        dir: dir.to_owned(),
        max_wal_bytes: 4 << 20,
        max_frame_bytes: 4 << 20,
        max_segment_bytes: 64 << 20,
        group_sync_delay: Duration::from_millis(1),
        ..WalConfig::default()
    })
    .await
    .unwrap()
}

async fn http_post(addr: SocketAddr, body: &[u8]) -> (StatusCode, Bytes) {
    let stream = TcpStream::connect(addr).await.unwrap();
    let (mut sender, conn) = hyper::client::conn::http1::handshake(TokioIo::new(stream))
        .await
        .unwrap();
    tokio::spawn(async move {
        let _ = conn.await;
    });
    let req = Request::builder()
        .method(Method::POST)
        .uri("/v1/batches")
        .header("x-rouse-table", "db.events")
        .header("content-type", "application/octet-stream")
        .body(Full::new(Bytes::copy_from_slice(body)))
        .unwrap();
    let resp = sender.send_request(req).await.unwrap();
    let status = resp.status();
    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
    (status, bytes)
}

async fn http_get(addr: SocketAddr, path: &str) -> (StatusCode, Bytes) {
    let stream = TcpStream::connect(addr).await.unwrap();
    let (mut sender, conn) = hyper::client::conn::http1::handshake(TokioIo::new(stream))
        .await
        .unwrap();
    tokio::spawn(async move {
        let _ = conn.await;
    });
    let req = Request::builder()
        .method(Method::GET)
        .uri(path)
        .header("host", "localhost")
        .body(Full::new(Bytes::new()))
        .unwrap();
    let resp = sender.send_request(req).await.unwrap();
    let status = resp.status();
    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
    (status, bytes)
}

fn grpc_request(payload: &[u8]) -> PushBatchRequest {
    PushBatchRequest {
        metadata: Some(WireMetadata {
            batch_id: BatchId::new().as_bytes().to_vec(),
            bundle_hash: vec![0u8; 32],
            schema_id: 1,
            schema_generation: 0,
            route_generation: 0,
            stream: "db.events".to_owned(),
            logical_shard: 0,
            has_explicit_shard: false,
            format: WireFormat::RawBytes as i32,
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

#[tokio::test]
async fn unified_port_serves_http1_grpc_and_udp_ack_into_single_wal() {
    let dir = TempDir::new().unwrap();
    let store = Arc::new(SnapshotStore::default());
    store.activate(None, test_snapshot()).unwrap();
    let http_addr = free_addr().await;
    let unified_addr = free_addr().await;
    let http_listener = TcpListener::bind(http_addr).await.unwrap();
    let wal = open_wal(dir.path()).await;
    let config = agent_config(http_addr, unified_addr, dir.path().to_owned());
    let cancel = CancellationToken::new();

    let servers = IngressServers::start(
        http_listener,
        &config,
        store,
        wal.clone(),
        Arc::new(IngressMetrics::default()),
        cancel.child_token(),
    )
    .await
    .unwrap();

    // 1. HTTP/1.1 на едином порту.
    let (status, body) = http_post(unified_addr, b"http-payload").await;
    assert_eq!(status, StatusCode::ACCEPTED, "body: {body:?}");
    let http_ack: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(http_ack["sequence"], 1);

    // 2. gRPC PushBatch на том же порту (HTTP/2 prior knowledge).
    let mut client = IngestClient::connect(format!("http://{unified_addr}"))
        .await
        .unwrap();
    let grpc_resp = client
        .push_batch(grpc_request(b"grpc-payload"))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(grpc_resp.sequence, 2);
    assert!(!grpc_resp.deduplicated);

    // 3. UDP-датаграмма RU1 на том же номере порта с подтверждением RUA1.
    let udp_client = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    udp_client.connect(unified_addr).await.unwrap();
    let udp_batch_id = BatchId::new();
    let mut datagram = Vec::new();
    datagram.extend_from_slice(b"RU1");
    datagram.extend_from_slice(&(9u16).to_le_bytes());
    datagram.extend_from_slice(b"db.events");
    datagram.push(1);
    datagram.extend_from_slice(udp_batch_id.as_bytes());
    datagram.extend_from_slice(b"udp-payload");
    udp_client.send(&datagram).await.unwrap();

    let mut ack_buf = [0u8; 64];
    let n = tokio::time::timeout(Duration::from_secs(2), udp_client.recv(&mut ack_buf))
        .await
        .expect("ожидался UDP ACK")
        .unwrap();
    assert_eq!(n, 29);
    assert_eq!(&ack_buf[0..4], b"RUA1");
    assert_eq!(&ack_buf[4..20], udp_batch_id.as_bytes());
    assert_eq!(ack_buf[20], 1, "статус успешной записи в WAL");
    assert_eq!(u64::from_le_bytes(ack_buf[21..29].try_into().unwrap()), 3);

    assert_eq!(
        servers
            .core
            .metrics()
            .accepted_total
            .load(Ordering::Relaxed),
        3
    );
    assert_eq!(servers.udp_stats.ack_sent_total.load(Ordering::Relaxed), 1);

    // Все три протокола пишут в один WAL с последовательными sequence.
    let entries = wal
        .read(OutboxCursor::default(), ReadLimits::default())
        .await
        .unwrap();
    assert_eq!(entries.len(), 3);
    for entry in &entries {
        assert_eq!(entry.metadata.format, PayloadFormat::ArrowIpc);
        assert_eq!(entry.metadata.row_count, 1);
    }
    let str_at = |i: usize| -> String {
        let b = rouse_codec::arrow::decode_arrow_ipc(&entries[i].payload).unwrap();
        b.column(0)
            .as_any()
            .downcast_ref::<arrow_array::StringArray>()
            .unwrap()
            .value(0)
            .to_owned()
    };
    assert_eq!(str_at(0), "http-payload");
    assert_eq!(str_at(1), "grpc-payload");
    assert_eq!(str_at(2), "udp-payload");
    assert_eq!(entries[2].metadata.batch_id, udp_batch_id);

    servers.shutdown().await;
    wal.shutdown().await.unwrap();

    // После остановки порт освобождается и для TCP, и для UDP.
    let tcp_rebind = TcpListener::bind(unified_addr).await.unwrap();
    let udp_rebind = UdpSocket::bind(unified_addr).await.unwrap();
    drop((tcp_rebind, udp_rebind));
}

#[tokio::test]
async fn unified_port_survives_garbage_and_silent_clients_and_shuts_down_fast() {
    let dir = TempDir::new().unwrap();
    let store = Arc::new(SnapshotStore::default());
    store.activate(None, test_snapshot()).unwrap();
    let http_addr = free_addr().await;
    let unified_addr = free_addr().await;
    let http_listener = TcpListener::bind(http_addr).await.unwrap();
    let wal = open_wal(dir.path()).await;
    let config = agent_config(http_addr, unified_addr, dir.path().to_owned());
    let cancel = CancellationToken::new();

    let servers = IngressServers::start(
        http_listener,
        &config,
        store,
        wal.clone(),
        Arc::new(IngressMetrics::default()),
        cancel.child_token(),
    )
    .await
    .unwrap();

    // Молчащий клиент без первых байт и клиент с неполным preface.
    let _silent = TcpStream::connect(unified_addr).await.unwrap();
    let mut partial = TcpStream::connect(unified_addr).await.unwrap();
    partial.write_all(b"PRI * HT").await.unwrap();

    // Невалидный мусор получает ошибку HTTP/1.1 и не роняет диспетчер.
    let mut garbage = TcpStream::connect(unified_addr).await.unwrap();
    garbage
        .write_all(b"\x00\xff\x00garbage\r\n\r\n")
        .await
        .unwrap();
    let mut garbage_resp = [0u8; 128];
    let _ = tokio::time::timeout(Duration::from_millis(300), garbage.read(&mut garbage_resp)).await;
    // Валидные запросы по-прежнему обслуживаются.
    let (status, _) = http_post(unified_addr, b"still-alive").await;
    assert_eq!(status, StatusCode::ACCEPTED);
    let mut client = IngestClient::connect(format!("http://{unified_addr}"))
        .await
        .unwrap();
    let resp = client
        .push_batch(grpc_request(b"still-alive-grpc"))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(resp.sequence, 2);

    // Shutdown не ждёт 10-секундного таймаута молчащих клиентов.
    let started = std::time::Instant::now();
    tokio::time::timeout(Duration::from_secs(2), servers.shutdown())
        .await
        .expect("shutdown unified ingress завис на молчащих клиентах");
    assert!(started.elapsed() < Duration::from_secs(2));
    wal.shutdown().await.unwrap();
}

#[tokio::test]
async fn metrics_endpoint_is_served_on_http_port_and_hidden_on_unified_port() {
    let dir = TempDir::new().unwrap();
    let store = Arc::new(SnapshotStore::default());
    store.activate(None, test_snapshot()).unwrap();
    let http_addr = free_addr().await;
    let unified_addr = free_addr().await;
    let http_listener = TcpListener::bind(http_addr).await.unwrap();
    let wal = open_wal(dir.path()).await;
    let config = agent_config(http_addr, unified_addr, dir.path().to_owned());
    let cancel = CancellationToken::new();

    let servers = IngressServers::start_with_telemetry(
        http_listener,
        &config,
        store,
        wal.clone(),
        Arc::new(IngressMetrics::default()),
        Some(Telemetry::new()),
        cancel.child_token(),
    )
    .await
    .unwrap();

    // Отдельный listen_http сохраняет Prometheus endpoint.
    let (status, body) = http_get(http_addr, "/metrics").await;
    assert_eq!(status, StatusCode::OK);
    assert!(!body.is_empty());

    // На едином порту /metrics не раскрывается, а приём батчей продолжает работать.
    let (status, _) = http_get(unified_addr, "/metrics").await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    let (status, _) = http_post(unified_addr, b"metrics-hidden").await;
    assert_eq!(status, StatusCode::ACCEPTED);

    servers.shutdown().await;
    wal.shutdown().await.unwrap();
}

#[tokio::test]
async fn unified_port_rejects_invalid_combinations_before_bind() {
    let dir = TempDir::new().unwrap();
    let store = Arc::new(SnapshotStore::default());
    store.activate(None, test_snapshot()).unwrap();
    let http_addr = free_addr().await;
    let unified_addr = free_addr().await;
    let wal = open_wal(dir.path()).await;

    let mut config = agent_config(http_addr, unified_addr, dir.path().to_owned());

    // Конфликт с listen_grpc.
    config.ingress.listen_grpc = Some(free_addr().await);
    let err = IngressServers::start(
        TcpListener::bind(http_addr).await.unwrap(),
        &config,
        Arc::clone(&store),
        wal.clone(),
        Arc::new(IngressMetrics::default()),
        CancellationToken::new(),
    )
    .await
    .err()
    .expect("ожидалась ошибка сочетания с listen_grpc");
    assert_eq!(err.kind(), std::io::ErrorKind::InvalidInput);
    config.ingress.listen_grpc = None;

    // Конфликт с [ingress.udp].
    config.ingress.udp = Some(UdpIngressConfig {
        listen: free_addr().await,
        max_datagram_bytes: 1400,
        default_stream: "db.events".to_owned(),
        udp_ack: false,
    });
    let err = IngressServers::start(
        TcpListener::bind(http_addr).await.unwrap(),
        &config,
        Arc::clone(&store),
        wal.clone(),
        Arc::new(IngressMetrics::default()),
        CancellationToken::new(),
    )
    .await
    .err()
    .expect("ожидалась ошибка сочетания с ingress.udp");
    assert_eq!(err.kind(), std::io::ErrorKind::InvalidInput);
    config.ingress.udp = None;

    // Пересечение с listen_http по адресу и порту.
    config.ingress.listen_unified = Some(http_addr);
    let err = IngressServers::start(
        TcpListener::bind(http_addr).await.unwrap(),
        &config,
        Arc::clone(&store),
        wal.clone(),
        Arc::new(IngressMetrics::default()),
        CancellationToken::new(),
    )
    .await
    .err()
    .expect("ожидалась ошибка пересечения с listen_http");
    assert_eq!(err.kind(), std::io::ErrorKind::InvalidInput);

    // Проверка через парсер локального конфига возвращает ConfigError::Parse.
    let source = LocalConfigSource::new("agent.toml", store);
    let bad_toml = "generation = 1\nlisten_http = \"127.0.0.1:13380\"\n[ingress]\nlisten_unified = \"127.0.0.1:13380\"\nlisten_grpc = \"127.0.0.1:13381\"\n";
    assert!(matches!(
        source.parse_and_compile(bad_toml, ConfigFormat::Toml),
        Err(ConfigError::Parse(_))
    ));

    wal.shutdown().await.unwrap();
}

#[tokio::test]
async fn failed_unified_bind_does_not_leak_http_server() {
    let dir = TempDir::new().unwrap();
    let store = Arc::new(SnapshotStore::default());
    store.activate(None, test_snapshot()).unwrap();
    let http_addr = free_addr().await;
    // TCP на этом адресе свободен, но UDP уже занят — bind unified должен упасть.
    let busy_udp = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let unified_addr = busy_udp.local_addr().unwrap();
    let http_listener = TcpListener::bind(http_addr).await.unwrap();
    let wal = open_wal(dir.path()).await;
    let config = agent_config(http_addr, unified_addr, dir.path().to_owned());

    let err = IngressServers::start(
        http_listener,
        &config,
        store,
        wal.clone(),
        Arc::new(IngressMetrics::default()),
        CancellationToken::new(),
    )
    .await
    .err()
    .expect("ожидалась ошибка bind занятого UDP-порта");
    assert_eq!(err.kind(), std::io::ErrorKind::AddrInUse);

    // HTTP-задача не запускалась до fallible bind unified: порт свободен для повторного bind.
    let rebind = TcpListener::bind(http_addr)
        .await
        .expect("HTTP-порт остался занят после ошибки bind unified");
    drop(rebind);
    drop(busy_udp);
    wal.shutdown().await.unwrap();
}

#[tokio::test]
async fn unified_shutdown_handles_partial_preface_eof_and_h2c_upgrade() {
    let dir = TempDir::new().unwrap();
    let store = Arc::new(SnapshotStore::default());
    store.activate(None, test_snapshot()).unwrap();
    let http_addr = free_addr().await;
    let unified_addr = free_addr().await;
    let http_listener = TcpListener::bind(http_addr).await.unwrap();
    let wal = open_wal(dir.path()).await;
    let config = agent_config(http_addr, unified_addr, dir.path().to_owned());
    let cancel = CancellationToken::new();

    let servers = IngressServers::start(
        http_listener,
        &config,
        store,
        wal.clone(),
        Arc::new(IngressMetrics::default()),
        cancel.child_token(),
    )
    .await
    .unwrap();

    // 1. EOF сразу после частичного preface: не должен блокировать соединение или shutdown.
    let mut eof_client = TcpStream::connect(unified_addr).await.unwrap();
    eof_client.write_all(b"PRI * HT").await.unwrap();
    eof_client.shutdown().await.unwrap();

    // 2. Upgrade: h2c не согласовывается: обрабатывается как обычный HTTP/1.1-запрос
    // и не переключается в gRPC (GET /v1/batches отклоняется с 405 Method Not Allowed).
    let mut h2c = TcpStream::connect(unified_addr).await.unwrap();
    h2c.write_all(
        b"GET /v1/batches HTTP/1.1\r\nhost: localhost\r\nconnection: Upgrade, HTTP2-Settings\r\nupgrade: h2c\r\nhttp2-settings: AAMAAABkAAQAAP__\r\n\r\n",
    )
    .await
    .unwrap();
    let mut resp_buf = [0u8; 256];
    let n = tokio::time::timeout(Duration::from_secs(1), h2c.read(&mut resp_buf))
        .await
        .expect("соединение с Upgrade: h2c зависло")
        .unwrap();
    assert!(n > 0);
    assert!(
        resp_buf[..n].starts_with(b"HTTP/1.1 405"),
        "ожидался обычный HTTP/1.1 отказ без h2c-апгрейда, получено: {:?}",
        String::from_utf8_lossy(&resp_buf[..n])
    );
    drop(h2c);

    // gRPC (HTTP/2 prior knowledge) на том же порту продолжает работать штатно.
    let mut client = IngestClient::connect(format!("http://{unified_addr}"))
        .await
        .unwrap();
    let resp = client
        .push_batch(grpc_request(b"after-h2c"))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(resp.sequence, 1);
    drop(client);

    let started = std::time::Instant::now();
    tokio::time::timeout(Duration::from_secs(2), servers.shutdown())
        .await
        .expect("shutdown завис на соединении с EOF после частичного preface");
    assert!(started.elapsed() < Duration::from_secs(2));
    wal.shutdown().await.unwrap();
}
