//! Интеграционные тесты канонической нормализации push (`table@N(cols)`, `X-Rouse-Columns`,
//! новые форматы и синхронные ошибки до WAL) через HTTP, gRPC и UDP на едином порту.

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use arrow_array::{ArrayRef, RecordBatch, StringArray, UInt64Array};
use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::{Method, Request, StatusCode};
use hyper_util::rt::TokioIo;
use rouse_agent::ingress::{IngressMetrics, IngressServers};
use rouse_agent::{AgentConfig, IngressConfig};
use rouse_codec::arrow::{arrow_schema_for, decode_arrow_ipc};
use rouse_codec::clickhouse::encode_rowbinary;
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

fn col(source: &str, target: &str, ty: &str, nullable: bool) -> ColumnMapping {
    ColumnMapping {
        source_path: source.to_owned(),
        ch_column: target.to_owned(),
        ch_type: ty.to_owned(),
        nullable,
    }
}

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
        push_schema: Some(PushSchemaRouteConfig {
            mapping_schema_id: Some(7),
            ..PushSchemaRouteConfig::default()
        }),
        default_pool: "default".to_owned(),
        policy: ShardPolicy::Explicit,
        shards,
        pools: pools.clone(),
        max_outbox_bytes: None,
        max_pending_batches: None,
        schema_validation: true,
        batching: None,
        durability: None,
    };
    let mut streams = BTreeMap::new();
    streams.insert("db.events".to_owned(), base_route.clone());
    streams.insert(
        "db.other".to_owned(),
        StreamRoute {
            push_schema: None,
            shards: BTreeMap::new(),
            ..base_route
        },
    );

    let mut schemas = BTreeMap::new();
    schemas.insert(
        SchemaId(7),
        SchemaDefinition {
            id: SchemaId(7),
            generation: Generation(1),
            format: SchemaFormat::JsonSchema,
            subject: "db.events-value".to_owned(),
            version: 1,
            definition: r#"{"type":"object"}"#.to_owned(),
            columns: vec![
                col("id", "id", "UInt64", false),
                col("user.name", "name", "String", false),
                col("opt", "opt", "Nullable(Int32)", true),
            ],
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
            schemas,
        },
        transforms: Vec::new(),
        created_at_unix_ms: 1_800_000_000_000,
    };
    snap.bundle_hash = snap.compute_bundle_hash().unwrap();
    snap
}

struct Harness {
    addr: SocketAddr,
    wal: WalOutbox,
    servers: IngressServers,
    _dir: TempDir,
    cancel: CancellationToken,
}

async fn start_harness() -> Harness {
    let dir = tempfile::tempdir().unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let http_addr = listener.local_addr().unwrap();
    let unified_probe = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let unified_addr = unified_probe.local_addr().unwrap();
    drop(unified_probe);

    let store = Arc::new(SnapshotStore::default());
    store.activate(None, test_snapshot()).unwrap();
    let wal = WalOutbox::open(WalConfig {
        dir: dir.path().to_owned(),
        max_wal_bytes: 64 << 20,
        max_frame_bytes: 8 << 20,
        max_segment_bytes: 16 << 20,
        group_sync_delay: Duration::from_millis(1),
        ..WalConfig::default()
    })
    .await
    .unwrap();
    let config = AgentConfig {
        clickhouse: Default::default(),
        batching: rouse_agent::BatchingConfig::default(),
        memory_store: rouse_agent::MemoryStoreConfig::default(),
        schema_registries: BTreeMap::new(),
        generation: 1,
        listen_http: http_addr,
        outbox_dir: dir.path().to_owned(),
        max_outbox_bytes: 64 << 20,
        ingress: IngressConfig {
            listen_unified: Some(unified_addr),
            durability: Durability::GroupSync,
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
        listener,
        &config,
        store,
        wal.clone(),
        Arc::new(IngressMetrics::default()),
        cancel.child_token(),
    )
    .await
    .unwrap();
    Harness {
        addr: unified_addr,
        wal,
        servers,
        _dir: dir,
        cancel,
    }
}

impl Harness {
    async fn shutdown(self) {
        self.cancel.cancel();
        self.servers.shutdown().await;
        self.wal.shutdown().await.unwrap();
    }

    async fn entries(&self) -> Vec<rouse_store::OutboxEntry> {
        self.wal
            .read(OutboxCursor::default(), ReadLimits::default())
            .await
            .unwrap()
    }

    async fn http(
        &self,
        headers: &[(&str, &str)],
        body: &[u8],
    ) -> (StatusCode, Vec<(String, String)>, Bytes) {
        let stream = tokio::net::TcpStream::connect(self.addr).await.unwrap();
        let (mut sender, conn) = hyper::client::conn::http1::handshake(TokioIo::new(stream))
            .await
            .unwrap();
        tokio::spawn(async move {
            let _ = conn.await;
        });
        let mut builder = Request::builder().method(Method::POST).uri("/v1/batches");
        for (k, v) in headers {
            builder = builder.header(*k, *v);
        }
        let req = builder
            .body(Full::new(Bytes::copy_from_slice(body)))
            .unwrap();
        let resp = sender.send_request(req).await.unwrap();
        let status = resp.status();
        let hdrs = resp
            .headers()
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_str().unwrap_or("").to_owned()))
            .collect();
        let bytes = resp.into_body().collect().await.unwrap().to_bytes();
        (status, hdrs, bytes)
    }

    async fn grpc(
        &self,
        request: PushBatchRequest,
        metadata: &'static [(&'static str, &'static str)],
    ) -> Result<rouse_proto::v1::PushBatchResponse, tonic::Status> {
        let mut client = IngestClient::connect(format!("http://{}", self.addr))
            .await
            .unwrap();
        let mut req = tonic::Request::new(request);
        for (k, v) in metadata {
            req.metadata_mut()
                .insert(*k, tonic::metadata::MetadataValue::try_from(*v).unwrap());
        }
        client.push_batch(req).await.map(|r| r.into_inner())
    }
}

fn grpc_req(stream: &str, format: WireFormat, payload: Vec<u8>) -> PushBatchRequest {
    PushBatchRequest {
        metadata: Some(WireMetadata {
            batch_id: BatchId::new().as_bytes().to_vec(),
            bundle_hash: vec![0u8; 32],
            schema_id: 0,
            schema_generation: 0,
            route_generation: 0,
            stream: stream.to_owned(),
            logical_shard: 0,
            has_explicit_shard: false,
            format: format as i32,
            compression: WireCompression::None as i32,
            compression_level: 0,
            row_count: 0,
            uncompressed_bytes: payload.len() as u64,
            created_at_unix_ms: 0,
            dedup_token: String::new(),
        }),
        payload,
        dedup_key: String::new(),
    }
}

#[tokio::test]
async fn http_formats_columns_and_shard_normalize_to_arrow_before_wal() {
    let harness = start_harness().await;

    // 1. NDJSON объект + цель db.events@2(name,id) (ch_column): канонический порядок шаблона (id, name).
    let (status, _, body) = harness
        .http(
            &[
                ("x-rouse-table", "db.events@2(name,id)"),
                ("x-rouse-format", "json"),
            ],
            b"{\"id\": 1, \"user\": {\"name\": \"alice\"}, \"opt\": 5}\n{\"id\": 2, \"user\": {\"name\": \"bob\"}}\n",
        )
        .await;
    assert_eq!(status, StatusCode::ACCEPTED, "body: {:?}", body);

    // 2. Позиционный JSON-массив с явным списком колонок в обратном порядке.
    let (status, _, body) = harness
        .http(
            &[
                ("x-rouse-table", "db.events"),
                ("x-rouse-format", "json_each_row"),
                ("x-rouse-columns", "name,id"),
            ],
            br#"[["carol", 10], ["dave", 11]]"#,
        )
        .await;
    assert_eq!(status, StatusCode::ACCEPTED, "body: {:?}", body);

    // 3. RowBinary с позиционным порядком клиентских колонок (name,id).
    let rb_schema = arrow_schema_for(&SchemaDefinition {
        columns: vec![
            col("name", "name", "String", false),
            col("id", "id", "UInt64", false),
        ],
        ..test_snapshot().schemas.schemas[&SchemaId(7)].clone()
    })
    .unwrap();
    let rb_batch = RecordBatch::try_new(
        rb_schema,
        vec![
            std::sync::Arc::new(StringArray::from(vec!["eve"])) as ArrayRef,
            std::sync::Arc::new(UInt64Array::from(vec![77])) as ArrayRef,
        ],
    )
    .unwrap();
    let rb_body = encode_rowbinary(&rb_batch).unwrap();
    let (status, _, body) = harness
        .http(
            &[
                ("x-rouse-table", "db.events(name,id)"),
                ("x-rouse-format", "row_binary"),
            ],
            &rb_body,
        )
        .await;
    assert_eq!(status, StatusCode::ACCEPTED, "body: {:?}", body);

    // 4. Content-Type: application/json без X-Rouse-Format + X-Rouse-Columns (id).
    let (status, _, body) = harness
        .http(
            &[
                ("x-rouse-table", "db.events"),
                ("content-type", "application/json"),
                ("x-rouse-columns", "id"),
            ],
            b"{\"id\": 42, \"extra\": true}",
        )
        .await;
    assert_eq!(status, StatusCode::ACCEPTED, "body: {:?}", body);

    // 5. Native passthrough без колонок сохраняет исходные байты и формат.
    let (status, _, _) = harness
        .http(
            &[("x-rouse-table", "db.events"), ("x-rouse-format", "native")],
            b"\x05\x01native-block",
        )
        .await;
    assert_eq!(status, StatusCode::ACCEPTED);

    let entries = harness.entries().await;
    assert_eq!(entries.len(), 5);

    // 1: базовый поток без @N и скобок, шард 2, канонический порядок (id, name).
    assert_eq!(entries[0].metadata.stream, "db.events");
    assert_eq!(entries[0].metadata.target, RouteTarget::Shard(2));
    assert_eq!(entries[0].metadata.format, PayloadFormat::ArrowIpc);
    assert_eq!(entries[0].metadata.row_count, 2);
    let b0 = decode_arrow_ipc(&entries[0].payload).unwrap();
    assert_eq!(b0.num_columns(), 2);
    assert_eq!(b0.schema().field(0).name(), "id");
    assert_eq!(b0.schema().field(1).name(), "name");
    assert_eq!(
        b0.column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap()
            .value(1),
        "bob"
    );

    // 2: позиционный JSON в порядке (name,id) приведён к (id,name).
    let b1 = decode_arrow_ipc(&entries[1].payload).unwrap();
    assert_eq!(
        b1.column(0)
            .as_any()
            .downcast_ref::<UInt64Array>()
            .unwrap()
            .value(0),
        10
    );
    assert_eq!(
        b1.column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap()
            .value(1),
        "dave"
    );

    // 3: RowBinary в порядке клиентских колонок (name,id) -> поля Arrow в порядке client_columns
    // (канонизирующую перестановку по именам выполняет затем coalescer).
    let b2 = decode_arrow_ipc(&entries[2].payload).unwrap();
    assert_eq!(b2.schema().field(0).name(), "name");
    assert_eq!(b2.schema().field(1).name(), "id");
    assert_eq!(
        b2.column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap()
            .value(0),
        "eve"
    );
    assert_eq!(
        b2.column(1)
            .as_any()
            .downcast_ref::<UInt64Array>()
            .unwrap()
            .value(0),
        77
    );

    // 4: подмножество из одной колонки id.
    let b3 = decode_arrow_ipc(&entries[3].payload).unwrap();
    assert_eq!(b3.num_columns(), 1);
    assert_eq!(b3.schema().field(0).name(), "id");
    assert_eq!(
        b3.column(0)
            .as_any()
            .downcast_ref::<UInt64Array>()
            .unwrap()
            .value(0),
        42
    );

    // 5: Native остался Native байт-в-байт.
    assert_eq!(entries[4].metadata.format, PayloadFormat::Native);
    assert_eq!(
        entries[4].payload,
        Bytes::from_static(b"\x05\x01native-block")
    );

    harness.shutdown().await;
}

#[tokio::test]
async fn invalid_push_gets_synchronous_4xx_and_never_reaches_wal() {
    let harness = start_harness().await;

    type InvalidCase = (
        Vec<(&'static str, &'static str)>,
        &'static [u8],
        StatusCode,
        &'static str,
    );
    let cases: Vec<InvalidCase> = vec![
        // Неизвестная колонка в списке.
        (
            vec![
                ("x-rouse-table", "db.events(bogus)"),
                ("x-rouse-format", "row_binary"),
            ],
            b"1234",
            StatusCode::BAD_REQUEST,
            "unknown_column:",
        ),
        // Отсутствующий source_path user.name в JSON при явном списке колонок.
        (
            vec![
                ("x-rouse-table", "db.events(id,name)"),
                ("x-rouse-format", "json"),
            ],
            b"{\"id\": 1}",
            StatusCode::BAD_REQUEST,
            "missing_column:",
        ),
        // Длина позиционного JSON-массива не совпадает со списком колонок.
        (
            vec![
                ("x-rouse-table", "db.events"),
                ("x-rouse-format", "json"),
                ("x-rouse-columns", "id,name"),
            ],
            b"[[1]]",
            StatusCode::BAD_REQUEST,
            "columns_mismatch:",
        ),
        // Битый RowBinary (усечённая строка).
        (
            vec![
                ("x-rouse-table", "db.events(id)"),
                ("x-rouse-format", "row_binary"),
            ],
            b"\x01",
            StatusCode::BAD_REQUEST,
            "rowbinary_decode:",
        ),
        // raw многоколоночного маппинга без явного списка колонок.
        (
            vec![("x-rouse-table", "db.events"), ("x-rouse-format", "raw")],
            b"1,alice",
            StatusCode::BAD_REQUEST,
            "columns_required:",
        ),
        // native с колонками запрещён.
        (
            vec![
                ("x-rouse-table", "db.events(id)"),
                ("x-rouse-format", "native"),
            ],
            b"\x01",
            StatusCode::BAD_REQUEST,
            "columns_unsupported_for_native:",
        ),
        // Пустой элемент в списке колонок.
        (
            vec![
                ("x-rouse-table", "db.events(id,,name)"),
                ("x-rouse-format", "raw"),
            ],
            b"1",
            StatusCode::BAD_REQUEST,
            "",
        ),
        // Конфликт списка колонок в скобках и заголовке.
        (
            vec![
                ("x-rouse-table", "db.events(id,name)"),
                ("x-rouse-columns", "name,id"),
            ],
            b"1",
            StatusCode::BAD_REQUEST,
            "",
        ),
        // Невалидный формат значения для UInt64 -> schema_validation_failed (422).
        (
            vec![
                ("x-rouse-table", "db.events(id)"),
                ("x-rouse-format", "json"),
            ],
            b"{\"id\": \"not-a-number\"}",
            StatusCode::UNPROCESSABLE_ENTITY,
            "schema_validation_failed:",
        ),
        // Нет маппинга для потока -> 422 no_mapping.
        (
            vec![
                ("x-rouse-table", "db.other"),
                ("x-rouse-format", "row_binary"),
            ],
            b"\x01\x00\x00\x00",
            StatusCode::UNPROCESSABLE_ENTITY,
            "no_mapping:",
        ),
    ];
    for (headers, payload, expected, prefix) in cases {
        let (status, _, body) = harness.http(&headers, payload).await;
        assert_eq!(
            status,
            expected,
            "headers {headers:?} body {:?}",
            String::from_utf8_lossy(&body)
        );
        if !prefix.is_empty() {
            let text = String::from_utf8_lossy(&body);
            assert!(
                text.contains(prefix),
                "ожидался код {prefix}, получено: {text}"
            );
            assert!(
                text.starts_with(prefix) || text.starts_with("некорректный"),
                "код ошибки должен быть префиксом: {text}"
            );
        }
    }
    assert_eq!(
        harness.entries().await.len(),
        0,
        "ни один отклонённый пуш не должен попасть в WAL"
    );
    assert_eq!(
        harness
            .servers
            .core
            .metrics()
            .accepted_total
            .load(std::sync::atomic::Ordering::Relaxed),
        0
    );

    harness.shutdown().await;
}

#[tokio::test]
async fn grpc_and_udp_targets_and_columns_and_errors() {
    let harness = start_harness().await;

    // gRPC: metadata stream `db.events@2(id,name)` + x-rouse-columns `id,name` (одинаковый список).
    let req = grpc_req(
        "db.events@2(id,name)",
        WireFormat::RawBytes,
        b"5,grpc-user\n".to_vec(),
    );
    let resp = harness
        .grpc(req, &[("x-rouse-columns", "id,name")])
        .await
        .expect("gRPC push должен быть принят");
    assert!(!resp.deduplicated);

    // gRPC: x-rouse-format override raw поверх proto Native.
    let req = grpc_req("db.events(id)", WireFormat::Native, b"99\n".to_vec());
    harness
        .grpc(req, &[("x-rouse-format", "raw")])
        .await
        .expect("header override raw должен сработать");

    // gRPC: конфликт шардов proto и @N в stream -> InvalidArgument.
    let mut shard_conflict = grpc_req("db.events@3(id)", WireFormat::RawBytes, b"1,2".to_vec());
    shard_conflict.metadata.as_mut().unwrap().has_explicit_shard = true;
    shard_conflict.metadata.as_mut().unwrap().logical_shard = 2;
    let err = harness
        .grpc(shard_conflict, &[])
        .await
        .expect_err("конфликт шардов обязан быть InvalidArgument");
    assert_eq!(err.code(), tonic::Code::InvalidArgument);

    // gRPC: отсутствующая колонка -> InvalidArgument с кодом unknown_column в тексте.
    let bad = grpc_req("db.events", WireFormat::RowBinary, b"\x01".to_vec());
    let err = harness
        .grpc(bad, &[("x-rouse-columns", "nope")])
        .await
        .expect_err("unknown_column -> InvalidArgument");
    assert_eq!(err.code(), tonic::Code::InvalidArgument);
    assert!(
        err.message().contains("unknown_column"),
        "msg: {}",
        err.message()
    );

    // gRPC: Unprocessable no_mapping -> InvalidArgument с префиксом no_mapping.
    let nomap = grpc_req("db.other", WireFormat::RowBinary, b"\x01\x00".to_vec());
    let err = harness.grpc(nomap, &[]).await.unwrap_err();
    assert_eq!(err.code(), tonic::Code::InvalidArgument);
    assert!(
        err.message().contains("no_mapping"),
        "msg: {}",
        err.message()
    );

    // UDP RU1 с колонками в строке stream.
    let udp = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    udp.connect(harness.addr).await.unwrap();
    let udp_id = BatchId::new();
    let stream_str = "db.events(id)";
    let mut dg = Vec::new();
    dg.extend_from_slice(b"RU1");
    dg.extend_from_slice(&(stream_str.len() as u16).to_le_bytes());
    dg.extend_from_slice(stream_str.as_bytes());
    dg.push(1);
    dg.extend_from_slice(udp_id.as_bytes());
    dg.extend_from_slice(b"12345\n");
    udp.send(&dg).await.unwrap();
    let mut ack_buf = [0u8; 64];
    let n = tokio::time::timeout(Duration::from_secs(2), udp.recv(&mut ack_buf))
        .await
        .expect("UDP ACK")
        .unwrap();
    assert_eq!(n, 29);
    assert_eq!(ack_buf[20], 1, "успешная запись в WAL -> status 1");

    // UDP с неизвестной колонкой: не success ACK (status != 1/2), инкремент invalid_total.
    let invalid_stream = "db.events(bogus)";
    let mut bad_dg = Vec::new();
    bad_dg.extend_from_slice(b"RU1");
    bad_dg.extend_from_slice(&(invalid_stream.len() as u16).to_le_bytes());
    bad_dg.extend_from_slice(invalid_stream.as_bytes());
    bad_dg.push(1);
    bad_dg.extend_from_slice(BatchId::new().as_bytes());
    bad_dg.extend_from_slice(b"1\n");
    udp.send(&bad_dg).await.unwrap();
    let n = tokio::time::timeout(Duration::from_secs(2), udp.recv(&mut ack_buf))
        .await
        .expect("UDP NACK")
        .unwrap();
    assert_eq!(n, 29);
    assert_eq!(
        ack_buf[20], 4,
        "невалидный пуш получает NACK status 4, а не success"
    );
    assert!(
        harness
            .servers
            .udp_stats
            .invalid_total
            .load(std::sync::atomic::Ordering::Relaxed)
            >= 1
    );

    let entries = harness.entries().await;
    assert_eq!(entries.len(), 3, "2 gRPC + 1 UDP в WAL");
    assert_eq!(entries[0].metadata.target, RouteTarget::Shard(2));
    assert_eq!(entries[0].metadata.stream, "db.events");
    let b0 = decode_arrow_ipc(&entries[0].payload).unwrap();
    assert_eq!(b0.num_columns(), 2);
    let b_udp = decode_arrow_ipc(&entries[2].payload).unwrap();
    assert_eq!(b_udp.num_columns(), 1);
    assert_eq!(
        b_udp
            .column(0)
            .as_any()
            .downcast_ref::<UInt64Array>()
            .unwrap()
            .value(0),
        12345
    );

    harness.shutdown().await;
}
