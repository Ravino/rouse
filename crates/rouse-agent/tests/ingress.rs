//! Интеграционные тесты reliable push ingress: HTTP, gRPC и UDP поверх реального `WalOutbox`.

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::{Method, Request, StatusCode};
use hyper_util::rt::TokioIo;
use rouse_agent::ingress::{IngressMetrics, IngressServers};
use rouse_agent::{AgentConfig, IngressConfig, UdpIngressConfig};
use rouse_core::{
    BatchId, BundleHash, ColumnMapping, Compression, Generation, PayloadFormat, PoolConfig,
    PushSchemaRouteConfig, ReplicaConfig, RouteTarget, RuntimeSnapshot, SchemaDefinition,
    SchemaFormat, SchemaId, SchemaSnapshot, ShardPolicy, SnapshotStore, StreamRoute,
};
use rouse_proto::v1::ingest_client::IngestClient;
use rouse_proto::v1::{
    BatchMetadata as WireMetadata, Compression as WireCompression, PayloadFormat as WireFormat,
    PushBatchRequest,
};
use rouse_store::{Durability, Outbox, OutboxCursor, ReadLimits, WalConfig, WalOutbox};
use tempfile::TempDir;
use tokio::net::{TcpListener, UdpSocket};
use tokio_util::sync::CancellationToken;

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
    let route = StreamRoute {
        storage: rouse_core::StorageBackend::Disk,
        push_schema: None,
        default_pool: "default".to_owned(),
        policy: ShardPolicy::Explicit,
        shards,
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
        SchemaId(42),
        SchemaDefinition {
            id: SchemaId(42),
            generation: Generation(3),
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

struct TestHarness {
    _dir: TempDir,
    http_addr: SocketAddr,
    grpc_addr: Option<SocketAddr>,
    store: Arc<SnapshotStore>,
    servers: Option<IngressServers>,
    wal: Option<WalOutbox>,
    outbox_dir: std::path::PathBuf,
    cancel: CancellationToken,
}

impl TestHarness {
    async fn start(max_wal_bytes: u64, udp: Option<UdpIngressConfig>) -> Self {
        Self::start_with_snapshot(max_wal_bytes, udp, test_snapshot()).await
    }

    async fn start_with_snapshot(
        max_wal_bytes: u64,
        udp: Option<UdpIngressConfig>,
        snap: RuntimeSnapshot,
    ) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(SnapshotStore::default());
        store.activate(None, snap).unwrap();

        let http_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let http_addr = http_listener.local_addr().unwrap();
        let grpc_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let grpc_addr = grpc_listener.local_addr().unwrap();

        let wal = WalOutbox::open(WalConfig {
            dir: dir.path().to_owned(),
            max_wal_bytes,
            max_frame_bytes: max_wal_bytes.min(8 << 20),
            max_segment_bytes: 64 << 20,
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
            max_outbox_bytes: max_wal_bytes,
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

        // Передаём уже связанный gRPC-слушатель через свободный порт ОС.
        drop(grpc_listener);
        let cancel = CancellationToken::new();
        let servers = IngressServers::start(
            http_listener,
            &config,
            Arc::clone(&store),
            wal.clone(),
            Arc::new(IngressMetrics::default()),
            cancel.child_token(),
        )
        .await
        .unwrap();

        // Даём gRPC/UDP слушателям время занять сокет.
        tokio::time::sleep(Duration::from_millis(30)).await;
        Self {
            outbox_dir: dir.path().to_owned(),
            _dir: dir,
            http_addr,
            grpc_addr: Some(grpc_addr),
            store,
            servers: Some(servers),
            wal: Some(wal),
            cancel,
        }
    }

    async fn reopen_outbox(&mut self) -> WalOutbox {
        // Сначала останавливаем ingress и исходный WAL, снимая OS-блокировку каталога.
        self.cancel.cancel();
        if let Some(servers) = self.servers.take() {
            servers.shutdown().await;
        }
        if let Some(wal) = self.wal.take() {
            wal.shutdown().await.unwrap();
        }
        WalOutbox::open(WalConfig {
            dir: self.outbox_dir.clone(),
            max_wal_bytes: 1 << 20,
            max_frame_bytes: 1 << 20,
            max_segment_bytes: 64 << 20,
            group_sync_delay: Duration::from_millis(1),
            ..WalConfig::default()
        })
        .await
        .unwrap()
    }

    async fn shutdown(mut self) {
        self.cancel.cancel();
        if let Some(servers) = self.servers.take() {
            servers.shutdown().await;
        }
    }
}

async fn http_post(
    addr: SocketAddr,
    path: &str,
    headers: &[(&str, &str)],
    body: &[u8],
) -> (StatusCode, Vec<(String, String)>, Bytes) {
    let stream = tokio::net::TcpStream::connect(addr).await.unwrap();
    let (mut sender, conn) = hyper::client::conn::http1::handshake(TokioIo::new(stream))
        .await
        .unwrap();
    tokio::spawn(async move {
        let _ = conn.await;
    });
    let mut builder = Request::builder().method(Method::POST).uri(path);
    for (k, v) in headers {
        builder = builder.header(*k, *v);
    }
    let req = builder
        .body(Full::new(Bytes::copy_from_slice(body)))
        .unwrap();
    let resp = sender.send_request(req).await.unwrap();
    let status = resp.status();
    let hdrs: Vec<(String, String)> = resp
        .headers()
        .iter()
        .map(|(k, v)| (k.to_string(), v.to_str().unwrap_or("").to_owned()))
        .collect();
    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
    (status, hdrs, bytes)
}

#[tokio::test]
async fn http_ingest_acks_after_wal_recovers_and_deduplicates() {
    let mut harness = TestHarness::start(1 << 20, None).await;
    let batch_id = BatchId::new();
    let batch_hex = batch_id.to_string();
    let headers = [
        ("x-rouse-table", "db.events@2"),
        ("x-rouse-schema-id", "42"),
        ("x-rouse-batch-id", batch_hex.as_str()),
        ("x-rouse-format", "raw"),
        ("content-type", "application/octet-stream"),
    ];
    let (status, _, body) =
        http_post(harness.http_addr, "/v1/batches", &headers, b"hello-wal").await;
    assert_eq!(status, StatusCode::ACCEPTED);
    let json: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(json["batch_id"], batch_hex);
    assert_eq!(json["sequence"], 1);
    assert_eq!(json["deduplicated"], false);

    // Дубликат по X-Rouse-Batch-Id не пишется дважды, а возвращает исходный sequence.
    let (dup_status, dup_hdrs, dup_body) =
        http_post(harness.http_addr, "/write", &headers, b"hello-wal").await;
    assert_eq!(dup_status, StatusCode::ACCEPTED);
    assert!(
        dup_hdrs
            .iter()
            .any(|(k, v)| k == "x-rouse-deduplicated" && v == "true")
    );
    let dup_json: serde_json::Value = serde_json::from_slice(&dup_body).unwrap();
    assert_eq!(dup_json["sequence"], 1);
    assert_eq!(dup_json["deduplicated"], true);

    // Невалидный запрос (неизвестный шард) отклоняется до ACK.
    let (bad_status, _, _) = http_post(
        harness.http_addr,
        "/v1/batches",
        &[("x-rouse-table", "db.events@99")],
        b"data",
    )
    .await;
    assert_eq!(bad_status, StatusCode::BAD_REQUEST);

    // Сжатие без включённой фичи отклоняется явно.
    let (enc_status, _, _) = http_post(
        harness.http_addr,
        "/v1/batches",
        &[("x-rouse-table", "db.events"), ("content-encoding", "zstd")],
        b"compressed",
    )
    .await;
    assert_eq!(enc_status, StatusCode::UNSUPPORTED_MEDIA_TYPE);

    // Рестарт WAL: принятый батч восстанавливается и доступен по курсору.
    let wal = harness.reopen_outbox().await;
    let entries = wal
        .read(OutboxCursor::default(), ReadLimits::default())
        .await
        .unwrap();
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0].metadata.batch_id, batch_id);
    assert_eq!(entries[0].metadata.target, RouteTarget::Shard(2));
    assert_eq!(entries[0].metadata.schema_id, SchemaId(42));
    assert_eq!(entries[0].metadata.bundle_hash, test_snapshot().bundle_hash);
    assert_eq!(entries[0].metadata.format, PayloadFormat::ArrowIpc);
    assert_eq!(entries[0].metadata.row_count, 1);
    let decoded = rouse_codec::arrow::decode_arrow_ipc(&entries[0].payload).unwrap();
    let strings = decoded
        .column(0)
        .as_any()
        .downcast_ref::<arrow_array::StringArray>()
        .unwrap();
    assert_eq!(strings.value(0), "hello-wal");
    wal.shutdown().await.unwrap();
    harness.shutdown().await;
}

#[tokio::test]
async fn http_ingest_returns_429_with_retry_after_on_wal_overflow() {
    let harness = TestHarness::start(2048, None).await;
    let (s1, _, _) = http_post(
        harness.http_addr,
        "/v1/batches",
        &[("x-rouse-table", "db.events"), ("x-rouse-format", "native")],
        &[b'a'; 1200],
    )
    .await;
    assert_eq!(s1, StatusCode::ACCEPTED);
    let (s2, hdrs, _) = http_post(
        harness.http_addr,
        "/v1/batches",
        &[("x-rouse-table", "db.events"), ("x-rouse-format", "native")],
        &[b'b'; 1200],
    )
    .await;
    assert_eq!(s2, StatusCode::TOO_MANY_REQUESTS);
    assert!(hdrs.iter().any(|(k, v)| k == "retry-after" && v == "1"));
    harness.shutdown().await;
}

#[tokio::test]
async fn http_ingest_enforces_per_table_quota_and_hot_reload() {
    let mut limited = test_snapshot();
    let base_route = limited.routes.streams["db.events"].clone();
    limited.routes.streams.insert(
        "db.limited".to_owned(),
        StreamRoute {
            storage: rouse_core::StorageBackend::Disk,
            push_schema: Some(PushSchemaRouteConfig {
                mapping_schema_id: Some(42),
                ..PushSchemaRouteConfig::default()
            }),
            max_outbox_bytes: Some(1024),
            max_pending_batches: Some(2),
            ..base_route.clone()
        },
    );
    limited.routes.streams.insert(
        "db.neighbor".to_owned(),
        StreamRoute {
            storage: rouse_core::StorageBackend::Disk,
            push_schema: Some(PushSchemaRouteConfig {
                mapping_schema_id: Some(42),
                ..PushSchemaRouteConfig::default()
            }),
            max_outbox_bytes: Some(0),
            max_pending_batches: None,
            ..base_route
        },
    );
    limited.bundle_hash = limited.compute_bundle_hash().unwrap();

    let harness = TestHarness::start_with_snapshot(64 << 10, None, limited.clone()).await;
    // Первая запись db.limited занимает ~740 байт (< 1024).
    let (s1, _, _) = http_post(
        harness.http_addr,
        "/v1/batches",
        &[
            ("x-rouse-table", "db.limited"),
            ("x-rouse-format", "native"),
        ],
        &[b'a'; 600],
    )
    .await;
    assert_eq!(s1, StatusCode::ACCEPTED);

    // Вторая запись превышает per-table квоту 1024 байта -> 429 + Retry-After.
    let (s2, hdrs, _) = http_post(
        harness.http_addr,
        "/v1/batches",
        &[
            ("x-rouse-table", "db.limited"),
            ("x-rouse-format", "native"),
        ],
        &[b'b'; 600],
    )
    .await;
    assert_eq!(s2, StatusCode::TOO_MANY_REQUESTS);
    assert!(hdrs.iter().any(|(k, v)| k == "retry-after" && v == "1"));

    // Соседняя таблица с квотой 0 (безлимит) успешно принимает запись.
    let (s3, _, _) = http_post(
        harness.http_addr,
        "/v1/batches",
        &[
            ("x-rouse-table", "db.neighbor"),
            ("x-rouse-format", "native"),
        ],
        &[b'c'; 600],
    )
    .await;
    assert_eq!(s3, StatusCode::ACCEPTED);

    // Hot-reload увеличивает квоту db.limited без переоткрытия WAL.
    let mut next = limited.clone();
    next.generation = Generation(8);
    next.routes.generation = Generation(8);
    next.routes
        .streams
        .get_mut("db.limited")
        .unwrap()
        .max_outbox_bytes = Some(4096);
    next.bundle_hash = next.compute_bundle_hash().unwrap();
    harness
        .store
        .activate(Some(limited.bundle_hash), next)
        .unwrap();

    let (s4, _, _) = http_post(
        harness.http_addr,
        "/v1/batches",
        &[
            ("x-rouse-table", "db.limited"),
            ("x-rouse-format", "native"),
        ],
        &[b'd'; 600],
    )
    .await;
    assert_eq!(s4, StatusCode::ACCEPTED);
    assert_eq!(
        harness
            .wal
            .as_ref()
            .unwrap()
            .checkpoint()
            .await
            .unwrap()
            .pending_count,
        3
    );
    harness.shutdown().await;
}

fn sample_arrow_payload() -> Vec<u8> {
    let arrow_batch = arrow_array::RecordBatch::try_new(
        std::sync::Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
            "value",
            arrow_schema::DataType::Utf8,
            false,
        )])),
        vec![std::sync::Arc::new(arrow_array::StringArray::from(vec![
            "x".repeat(1800).as_str(),
        ])) as arrow_array::ArrayRef],
    )
    .unwrap();
    rouse_codec::arrow::encode_arrow_ipc(&arrow_batch)
        .unwrap()
        .to_vec()
}

#[tokio::test]
async fn grpc_ingest_acks_after_wal_recovers_and_reports_resource_exhausted() {
    let arrow_payload = sample_arrow_payload();
    let budget = arrow_payload.len() as u64 + 1600;
    let mut harness = TestHarness::start(budget, None).await;
    let mut client = IngestClient::connect(format!("http://{}", harness.grpc_addr.unwrap()))
        .await
        .unwrap();
    let batch_id = BatchId::new();
    let arrow_len = arrow_payload.len() as u64;
    let request = PushBatchRequest {
        metadata: Some(WireMetadata {
            batch_id: batch_id.as_bytes().to_vec(),
            bundle_hash: vec![0u8; 32],
            schema_id: 11,
            schema_generation: 0,
            route_generation: 0,
            stream: "db.events".to_owned(),
            logical_shard: 0,
            has_explicit_shard: false,
            format: WireFormat::ArrowIpc as i32,
            compression: WireCompression::None as i32,
            compression_level: 0,
            row_count: 1,
            uncompressed_bytes: arrow_len,
            created_at_unix_ms: 0,
            dedup_token: String::new(),
        }),
        payload: arrow_payload,
        dedup_key: String::new(),
    };
    let resp = client
        .push_batch(request.clone())
        .await
        .unwrap()
        .into_inner();
    assert_eq!(resp.batch_id, batch_id.as_bytes());
    assert_eq!(resp.sequence, 1);
    assert!(!resp.deduplicated);

    // Повторная отправка того же батча идемпотентна.
    let dup = client
        .push_batch(request.clone())
        .await
        .unwrap()
        .into_inner();
    assert!(dup.deduplicated);
    assert_eq!(dup.sequence, 1);

    // Переполнение WAL -> RESOURCE_EXHAUSTED.
    let mut overflow = request.clone();
    overflow.metadata.as_mut().unwrap().batch_id = BatchId::new().as_bytes().to_vec();
    let err = client.push_batch(overflow).await.unwrap_err();
    assert_eq!(err.code(), tonic::Code::ResourceExhausted);

    // Невалидные метаданные -> INVALID_ARGUMENT.
    let mut invalid = request;
    invalid.metadata.as_mut().unwrap().batch_id = vec![1, 2, 3];
    let err = client.push_batch(invalid).await.unwrap_err();
    assert_eq!(err.code(), tonic::Code::InvalidArgument);

    let wal = harness.reopen_outbox().await;
    let entries = wal
        .read(OutboxCursor::default(), ReadLimits::default())
        .await
        .unwrap();
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0].metadata.batch_id, batch_id);
    assert_eq!(entries[0].metadata.format, PayloadFormat::ArrowIpc);
    assert_eq!(entries[0].metadata.row_count, 1);
    let decoded = rouse_codec::arrow::decode_arrow_ipc(&entries[0].payload).unwrap();
    assert_eq!(decoded.num_rows(), 1);
    wal.shutdown().await.unwrap();
    harness.shutdown().await;
}

#[tokio::test]
async fn udp_ingest_drops_oversized_and_acks_only_after_wal() {
    let udp_socket = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let udp_addr = udp_socket.local_addr().unwrap();
    drop(udp_socket);
    let mut harness = TestHarness::start(
        1 << 20,
        Some(UdpIngressConfig {
            listen: udp_addr,
            max_datagram_bytes: 256,
            default_stream: "db.events".to_owned(),
            udp_ack: true,
        }),
    )
    .await;
    let servers = harness.servers.as_ref().unwrap();

    let client = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    client.connect(udp_addr).await.unwrap();

    // Oversized датаграмма отбрасывается без ACK и без записи.
    client.send(&[b'x'; 512]).await.unwrap();
    let mut buf = [0u8; 64];
    let oversized_ack =
        tokio::time::timeout(Duration::from_millis(150), client.recv(&mut buf)).await;
    assert!(oversized_ack.is_err(), "oversized не должен подтверждаться");

    // Валидная датаграмма с конвертом RU1.
    let batch_id = BatchId::new();
    let mut datagram = Vec::new();
    datagram.extend_from_slice(b"RU1");
    datagram.extend_from_slice(&(9u16).to_le_bytes());
    datagram.extend_from_slice(b"db.events");
    datagram.push(1);
    datagram.extend_from_slice(batch_id.as_bytes());
    datagram.extend_from_slice(b"udp-payload");
    client.send(&datagram).await.unwrap();

    let mut ack_buf = [0u8; 64];
    let n = client.recv(&mut ack_buf).await.unwrap();
    assert_eq!(n, 29);
    assert_eq!(&ack_buf[0..4], b"RUA1");
    assert_eq!(&ack_buf[4..20], batch_id.as_bytes());
    assert_eq!(ack_buf[20], 1, "статус успешной записи в WAL");
    assert_eq!(u64::from_le_bytes(ack_buf[21..29].try_into().unwrap()), 1);

    assert_eq!(
        servers
            .udp_stats
            .dropped_oversized_total
            .load(std::sync::atomic::Ordering::Relaxed),
        1
    );
    assert_eq!(
        servers
            .udp_stats
            .ack_sent_total
            .load(std::sync::atomic::Ordering::Relaxed),
        1
    );

    let wal = harness.reopen_outbox().await;
    let entries = wal
        .read(OutboxCursor::default(), ReadLimits::default())
        .await
        .unwrap();
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0].metadata.batch_id, batch_id);
    assert_eq!(entries[0].metadata.format, PayloadFormat::ArrowIpc);
    let decoded = rouse_codec::arrow::decode_arrow_ipc(&entries[0].payload).unwrap();
    let strings = decoded
        .column(0)
        .as_any()
        .downcast_ref::<arrow_array::StringArray>()
        .unwrap();
    assert_eq!(strings.value(0), "udp-payload");
    wal.shutdown().await.unwrap();
    harness.shutdown().await;
}

#[tokio::test]
async fn http_ingest_enforces_concurrency_budget_before_reading_body() {
    use tokio::io::AsyncWriteExt;

    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(SnapshotStore::default());
    store.activate(None, test_snapshot()).unwrap();
    let http_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let http_addr = http_listener.local_addr().unwrap();
    let wal = WalOutbox::open(WalConfig {
        dir: dir.path().to_owned(),
        max_wal_bytes: 1 << 20,
        max_frame_bytes: 1 << 20,
        ..WalConfig::default()
    })
    .await
    .unwrap();
    let config = AgentConfig {
        clickhouse: Default::default(),
        batching: rouse_agent::BatchingConfig::default(),
        memory_store: rouse_agent::MemoryStoreConfig::default(),
        schema_registries: ::std::collections::BTreeMap::new(),
        generation: 1,
        listen_http: http_addr,
        outbox_dir: dir.path().to_owned(),
        max_outbox_bytes: 1 << 20,
        ingress: IngressConfig {
            max_in_flight_requests: 1,
            max_in_flight_body_bytes: 64 << 10,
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

    // Первый клиент отправляет заголовки с Content-Length, но не тело: слот занят до чтения тела.
    let mut slow = tokio::net::TcpStream::connect(http_addr).await.unwrap();
    slow.write_all(
        b"POST /v1/batches HTTP/1.1\r\nhost: localhost\r\nx-rouse-table: db.events\r\ncontent-length: 10\r\n\r\n",
    )
    .await
    .unwrap();
    tokio::time::sleep(Duration::from_millis(30)).await;

    // Второй запрос получает 429 ещё до отправки тела.
    let (status, hdrs, _) = http_post(
        http_addr,
        "/v1/batches",
        &[("x-rouse-table", "db.events")],
        b"1234567890",
    )
    .await;
    assert_eq!(status, StatusCode::TOO_MANY_REQUESTS);
    assert!(hdrs.iter().any(|(k, _)| k == "retry-after"));

    // После закрытия первого соединения слот освобождается.
    drop(slow);
    tokio::time::sleep(Duration::from_millis(30)).await;
    let (ok_status, _, _) = http_post(
        http_addr,
        "/v1/batches",
        &[("x-rouse-table", "db.events")],
        b"1234567890",
    )
    .await;
    assert_eq!(ok_status, StatusCode::ACCEPTED);

    servers.shutdown().await;
    wal.shutdown().await.unwrap();
}

#[tokio::test]
async fn grpc_ingest_empty_batch_id_derives_or_generates_id() {
    let harness = TestHarness::start(1 << 20, None).await;
    let mut client = IngestClient::connect(format!("http://{}", harness.grpc_addr.unwrap()))
        .await
        .unwrap();
    let mut wire_meta = WireMetadata {
        batch_id: Vec::new(),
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
        uncompressed_bytes: 4,
        created_at_unix_ms: 0,
        dedup_token: String::new(),
    };
    let keyed = PushBatchRequest {
        metadata: Some(wire_meta.clone()),
        payload: b"key".to_vec(),
        dedup_key: "tenant-42".to_owned(),
    };
    let first = client.push_batch(keyed.clone()).await.unwrap().into_inner();
    assert_eq!(
        first.batch_id,
        BatchId::from_dedup_key(b"tenant-42").as_bytes()
    );
    let second = client.push_batch(keyed).await.unwrap().into_inner();
    assert!(second.deduplicated);
    assert_eq!(second.sequence, first.sequence);

    wire_meta.batch_id = vec![1, 2, 3];
    let err = client
        .push_batch(PushBatchRequest {
            metadata: Some(wire_meta.clone()),
            payload: b"bad".to_vec(),
            dedup_key: String::new(),
        })
        .await
        .unwrap_err();
    assert_eq!(err.code(), tonic::Code::InvalidArgument);

    wire_meta.batch_id = Vec::new();
    let anon = client
        .push_batch(PushBatchRequest {
            metadata: Some(wire_meta),
            payload: b"anon".to_vec(),
            dedup_key: String::new(),
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(anon.batch_id.len(), 16);
    assert_ne!(anon.batch_id, first.batch_id);

    harness.shutdown().await;
}

#[tokio::test]
async fn grpc_ingest_enforces_transport_concurrency_and_decoding_limits() {
    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(SnapshotStore::default());
    store.activate(None, test_snapshot()).unwrap();
    let http_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let grpc_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let grpc_addr = grpc_listener.local_addr().unwrap();
    drop(grpc_listener);

    let wal = WalOutbox::open(WalConfig {
        dir: dir.path().to_owned(),
        max_wal_bytes: 4 << 20,
        max_frame_bytes: 4 << 20,
        group_sync_delay: Duration::from_millis(80),
        ..WalConfig::default()
    })
    .await
    .unwrap();
    let config = AgentConfig {
        clickhouse: Default::default(),
        batching: rouse_agent::BatchingConfig::default(),
        memory_store: rouse_agent::MemoryStoreConfig::default(),
        schema_registries: ::std::collections::BTreeMap::new(),
        generation: 1,
        listen_http: http_listener.local_addr().unwrap(),
        outbox_dir: dir.path().to_owned(),
        max_outbox_bytes: 4 << 20,
        ingress: IngressConfig {
            listen_grpc: Some(grpc_addr),
            max_ingress_bytes: 4096,
            max_in_flight_requests: 1,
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
    tokio::time::sleep(Duration::from_millis(30)).await;

    let channel = tonic::transport::Endpoint::from_shared(format!("http://{grpc_addr}"))
        .unwrap()
        .connect()
        .await
        .unwrap();
    let mut client = IngestClient::new(channel);
    let make_request = |payload_size: usize| PushBatchRequest {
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
            uncompressed_bytes: payload_size as u64,
            created_at_unix_ms: 0,
            dedup_token: String::new(),
        }),
        payload: vec![7u8; payload_size],
        dedup_key: String::new(),
    };

    // Первый запрос удерживает единственный слот на время group commit.
    let first = tokio::spawn({
        let mut client = client.clone();
        async move { client.push_batch(make_request(2048)).await }
    });
    tokio::time::sleep(Duration::from_millis(20)).await;

    // Пока слот занят, тяжёлые запросы отклоняются слоем ConcurrencyLimitLayer до декодирования тела.
    let mut heavy_clients = Vec::new();
    for _ in 0..4 {
        let mut heavy_client = client.clone();
        heavy_clients.push(tokio::spawn(async move {
            heavy_client.push_batch(make_request(64 << 10)).await
        }));
    }
    let mut shed_count = 0;
    for handle in heavy_clients {
        let err = handle.await.unwrap().unwrap_err();
        assert_eq!(err.code(), tonic::Code::ResourceExhausted);
        assert!(
            err.message().contains("Too many active requests"),
            "ожидался отказ транспортного лимита до декодирования, получено: {}",
            err.message()
        );
        shed_count += 1;
    }
    assert_eq!(shed_count, 4);
    first.await.unwrap().unwrap();

    // Сообщение сверх max_decoding_message_size отклоняется до попадания в WAL.
    let oversized = client.push_batch(make_request(80 << 10)).await.unwrap_err();
    assert_eq!(oversized.code(), tonic::Code::OutOfRange);

    servers.shutdown().await;
    let entries = wal
        .read(OutboxCursor::default(), ReadLimits::default())
        .await
        .unwrap();
    assert_eq!(entries.len(), 1);
    wal.shutdown().await.unwrap();
}

#[tokio::test]
async fn http_admission_rejects_stream_missing_from_live_routes_before_wal() {
    let mut harness = TestHarness::start(1 << 20, None).await;
    // 1. Поток отсутствует в непустых живых routes -> HTTP 400 и пустой WAL.
    // `values` формат проходит нормализацию passthrough независимо от наличия маршрута.
    let (status, _, body) = http_post(
        harness.http_addr,
        "/v1/batches",
        &[("x-rouse-table", "db.absent"), ("x-rouse-format", "values")],
        b"(1,'missing-route')",
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(
        String::from_utf8_lossy(&body).contains("маршрут отклонён"),
        "ожидалось тело ошибки маршрута, получено: {}",
        String::from_utf8_lossy(&body)
    );
    {
        let wal = harness.wal.as_ref().unwrap();
        assert_eq!(wal.checkpoint().await.unwrap().pending_count, 0);
    }

    // 2. Базовый поток валиден -> 202, затем маршрут удаляют из живого конфига (routes пуст) -> 400 без записи.
    let (ok_status, _, _) = http_post(
        harness.http_addr,
        "/v1/batches",
        &[("x-rouse-table", "db.events"), ("x-rouse-format", "values")],
        b"(1,'alive-before-remove')",
    )
    .await;
    assert_eq!(ok_status, StatusCode::ACCEPTED);

    let mut empty_snap = test_snapshot();
    empty_snap.generation = Generation(99);
    empty_snap.routes.generation = Generation(99);
    empty_snap.routes.streams.clear();
    empty_snap.bundle_hash = empty_snap.compute_bundle_hash().unwrap();
    harness.store.activate(None, empty_snap).unwrap();

    let (after_status, _, after_body) = http_post(
        harness.http_addr,
        "/v1/batches",
        &[("x-rouse-table", "db.events"), ("x-rouse-format", "values")],
        b"(1,'after-route-removed')",
    )
    .await;
    assert_eq!(after_status, StatusCode::BAD_REQUEST);
    assert!(String::from_utf8_lossy(&after_body).contains("маршрут отклонён"));

    let wal = harness.wal.take().unwrap();
    let entries = wal
        .read(OutboxCursor::default(), ReadLimits::default())
        .await
        .unwrap();
    assert_eq!(entries.len(), 1, "отклонённые кадры не попадают в WAL");
    assert_eq!(wal.checkpoint().await.unwrap().pending_count, 1);
    harness.servers.take().unwrap().shutdown().await;
    wal.shutdown().await.unwrap();
}
