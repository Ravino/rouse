//! Тесты дефолтного raw-режима push (`schema_validation = false`) и raw-склейки:
//! HTTP/gRPC `values` и матрица форматов, `FORMAT Values`/`RowBinary`/`JSONEachRow` в ClickHouse,
//! один `mark_delivered_many` на merged группу, per-entry fallback и защита от Code 252.

#![cfg(feature = "clickhouse")]

use std::collections::{BTreeMap, BTreeSet};
use std::convert::Infallible;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::{Method, Request, Response, StatusCode};
use hyper_util::rt::TokioIo;
use rouse_agent::ch_http::{ClickHouseHttpConfig, ClickHouseHttpEgress};
use rouse_agent::delivery::{DeliveryConfig, DeliveryLoop};
use rouse_agent::ingress::{IngressMetrics, IngressServers};
use rouse_agent::{AgentConfig, BatchingConfig, IngressConfig};
use rouse_core::{
    BatchId, BatchMetadata, BundleHash, ColumnMapping, Compression, Generation, PayloadFormat,
    PoolConfig, PushSchemaRouteConfig, ReplicaConfig, RouteTarget, RuntimeSnapshot,
    SchemaDefinition, SchemaFormat, SchemaId, SchemaSnapshot, ShardPolicy, SnapshotStore,
    StreamRoute,
};
use rouse_proto::v1::ingest_client::IngestClient;
use rouse_proto::v1::{
    BatchMetadata as WireMetadata, Compression as WireCompression, PayloadFormat as WireFormat,
    PushBatchRequest,
};
use rouse_store::{
    BodyKind, Checkpoint, Durability, InMemoryOutbox, NewOutboxEntry, Outbox, OutboxAck,
    OutboxCursor, OutboxEntry, OutboxError, ReadLimits, TableQuota, WalConfig, WalOutbox,
};
use tokio::net::{TcpListener, TcpStream};
use tokio_util::sync::CancellationToken;

fn pool() -> PoolConfig {
    PoolConfig {
        replicas: vec![ReplicaConfig {
            endpoint: "http://127.0.0.1:1".to_owned(),
            weight: 1,
        }],
        compression: Compression::None,
        max_in_flight: 4,
    }
}

fn route(validate: bool) -> StreamRoute {
    StreamRoute {
        storage: rouse_core::StorageBackend::Disk,
        push_schema: None,
        default_pool: "default".to_owned(),
        policy: ShardPolicy::Explicit,
        shards: [(2, "default".to_owned())].into_iter().collect(),
        pools: [("default".to_owned(), pool())].into_iter().collect(),
        max_outbox_bytes: None,
        max_pending_batches: None,
        schema_validation: validate,
        batching: None,
        durability: None,
    }
}

fn snapshot(routes: BTreeMap<String, StreamRoute>) -> RuntimeSnapshot {
    let mut schemas = BTreeMap::new();
    schemas.insert(
        SchemaId(1),
        SchemaDefinition {
            id: SchemaId(1),
            generation: Generation(1),
            format: SchemaFormat::JsonSchema,
            subject: "db.pushschema-value".to_owned(),
            version: 1,
            definition: r#"{"type":"object"}"#.to_owned(),
            columns: vec![ColumnMapping {
                source_path: "id".to_owned(),
                ch_column: "id".to_owned(),
                ch_type: "UInt64".to_owned(),
                nullable: false,
            }],
        },
    );
    RuntimeSnapshot {
        generation: Generation(1),
        bundle_hash: BundleHash::ZERO,
        routes: rouse_core::RouteSnapshot {
            generation: Generation(1),
            streams: routes,
        },
        schemas: SchemaSnapshot {
            generation: Generation(1),
            schemas,
        },
        transforms: Vec::new(),
        created_at_unix_ms: 1,
    }
}

async fn http_post(
    addr: SocketAddr,
    table: &str,
    extra: &[(&str, &str)],
    body: &[u8],
) -> (StatusCode, String) {
    let stream = TcpStream::connect(addr).await.unwrap();
    let (mut sender, conn) = hyper::client::conn::http1::handshake(TokioIo::new(stream))
        .await
        .unwrap();
    tokio::spawn(async move {
        let _ = conn.await;
    });
    let mut builder = Request::builder()
        .method(Method::POST)
        .uri("/v1/batches")
        .header("x-rouse-table", table)
        .header("content-type", "application/octet-stream");
    for (k, v) in extra {
        builder = builder.header(*k, *v);
    }
    let resp = sender
        .send_request(
            builder
                .body(Full::new(Bytes::copy_from_slice(body)))
                .unwrap(),
        )
        .await
        .unwrap();
    let status = resp.status();
    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
    (status, String::from_utf8_lossy(&bytes).into_owned())
}

#[tokio::test]
async fn default_raw_ingress_matrix_over_http_and_grpc() {
    let dir = tempfile::tempdir().unwrap();
    let wal = WalOutbox::open(WalConfig::new(dir.path(), 64 << 20))
        .await
        .unwrap();
    wal.recover().await.unwrap();

    let mut routes = BTreeMap::new();
    routes.insert("db.events".to_owned(), route(false));
    routes.insert(
        "db.pushschema".to_owned(),
        StreamRoute {
            push_schema: Some(PushSchemaRouteConfig {
                mapping_schema_id: Some(1),
                ..PushSchemaRouteConfig::default()
            }),
            ..route(false)
        },
    );
    let snap = snapshot(routes);
    let store = Arc::new(SnapshotStore::default());
    store.activate(None, snap).unwrap();

    let http_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let http_addr = http_listener.local_addr().unwrap();
    let grpc_addr: SocketAddr = {
        let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let a = l.local_addr().unwrap();
        drop(l);
        a
    };
    let config = AgentConfig {
        clickhouse: Default::default(),
        batching: BatchingConfig::default(),
        memory_store: rouse_agent::MemoryStoreConfig::default(),
        schema_registries: BTreeMap::new(),
        generation: 1,
        listen_http: http_addr,
        outbox_dir: dir.path().to_owned(),
        max_outbox_bytes: 64 << 20,
        ingress: IngressConfig {
            listen_grpc: Some(grpc_addr),
            ..IngressConfig::default()
        },
        routes: BTreeMap::new(),
        schemas: BTreeMap::new(),
        transforms: Vec::new(),
        control: None,
        kafka_pull: Vec::new(),
        p2p: None,
        otel: None,
    };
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

    // 1. RowBinary с явным списком колонок из заголовка и из цели `(cols)`.
    let rb = b"\x01\x00\x0a,\x3b\xff";
    let (st, _) = http_post(
        http_addr,
        "db.events",
        &[("x-rouse-format", "row_binary"), ("x-rouse-columns", "b,a")],
        rb,
    )
    .await;
    assert_eq!(st, StatusCode::ACCEPTED);
    let (st, _) = http_post(
        http_addr,
        "db.events@2(b,a)",
        &[("x-rouse-format", "rowbinary")],
        rb,
    )
    .await;
    assert_eq!(st, StatusCode::ACCEPTED);

    // 2. push_schema сам по себе НЕ включает строгую валидацию при schema_validation=false.
    let (st, body) = http_post(
        http_addr,
        "db.pushschema",
        &[("x-rouse-format", "row_binary"), ("x-rouse-columns", "id")],
        b"raw-not-arrow",
    )
    .await;
    assert_eq!(st, StatusCode::ACCEPTED, "{body}");

    // 3. JSONEachRow NDJSON принимается; JSON-массив и мусор — 400.
    let ndjson = b"{\"id\":1}\n{\"id\":2}\n";
    let (st, _) = http_post(
        http_addr,
        "db.events",
        &[("x-rouse-format", "json")],
        ndjson,
    )
    .await;
    assert_eq!(st, StatusCode::ACCEPTED);
    let (st, body) = http_post(
        http_addr,
        "db.events",
        &[("x-rouse-format", "json_each_row")],
        b"  [{\"id\":1}]",
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST);
    assert!(body.contains("invalid_json_each_row"), "{body}");
    let (st, _) = http_post(
        http_addr,
        "db.events",
        &[("x-rouse-format", "json_each_row")],
        b"not-json",
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST);

    // 4. Values: trim + снятие одного хвостового `;`, `;` внутри литерала сохраняется.
    let (st, body) = http_post(
        http_addr,
        "db.events(id,s)",
        &[("x-rouse-format", "values")],
        b"  \r\n(7,'a;b');  \n",
    )
    .await;
    assert_eq!(st, StatusCode::ACCEPTED, "{body}");
    let (st, _) = http_post(
        http_addr,
        "db.events",
        &[("x-rouse-format", "values"), ("x-rouse-columns", "id,s")],
        b"(8,'x'),(9,'y');",
    )
    .await;
    assert_eq!(st, StatusCode::ACCEPTED);
    let (st, body) = http_post(
        http_addr,
        "db.events",
        &[("x-rouse-format", "values")],
        b"INSERT INTO db.events VALUES (1)",
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST);
    assert!(body.contains("invalid_values_tuples"), "{body}");

    // 5. Avro и RawLines без schema_validation отклоняются 422 и не пишутся в WAL.
    let (st, body) = http_post(
        http_addr,
        "db.events",
        &[("x-rouse-format", "avro")],
        b"\x00\x00\x00\x00\x01abc",
    )
    .await;
    assert_eq!(st, StatusCode::UNPROCESSABLE_ENTITY);
    assert!(body.contains("schema_validation_required"), "{body}");
    let (st, body) = http_post(
        http_addr,
        "db.events",
        &[("x-rouse-format", "raw")],
        b"plain text",
    )
    .await;
    assert_eq!(st, StatusCode::UNPROCESSABLE_ENTITY);
    assert!(body.contains("unsupported_raw_body"), "{body}");

    // 6. ArrowIpc без schema_validation не декодируется на ingress и сохраняется как ArrowIpc.
    let (st, _) = http_post(
        http_addr,
        "db.events",
        &[("x-rouse-format", "arrow_ipc")],
        b"opaque-arrow-stream-bytes",
    )
    .await;
    assert_eq!(st, StatusCode::ACCEPTED);

    // 7. gRPC metadata `x-rouse-format: values`.
    let mut client = IngestClient::connect(format!("http://{grpc_addr}"))
        .await
        .unwrap();
    let mut req = tonic::Request::new(PushBatchRequest {
        metadata: Some(WireMetadata {
            batch_id: BatchId::new().as_bytes().to_vec(),
            bundle_hash: vec![0u8; 32],
            schema_id: 0,
            schema_generation: 0,
            route_generation: 0,
            stream: "db.events".to_owned(),
            logical_shard: 0,
            has_explicit_shard: false,
            format: WireFormat::RawBytes as i32,
            compression: WireCompression::None as i32,
            compression_level: 0,
            row_count: 0,
            uncompressed_bytes: 0,
            created_at_unix_ms: 0,
            dedup_token: String::new(),
        }),
        payload: b" (42,'grpc') ; ".to_vec(),
        dedup_key: String::new(),
    });
    req.metadata_mut()
        .insert("x-rouse-format", "values".parse().unwrap());
    req.metadata_mut()
        .insert("x-rouse-columns", "id,s".parse().unwrap());
    client.push_batch(req).await.unwrap();

    cancel.cancel();
    servers.shutdown().await;

    let entries = wal
        .read(
            OutboxCursor::default(),
            ReadLimits {
                max_entries: 100,
                max_bytes: 64 << 20,
            },
        )
        .await
        .unwrap();
    assert_eq!(
        entries.len(),
        8,
        "приняты только 8 валидных кадров: {entries:?}"
    );
    assert_eq!(entries[0].metadata.format, PayloadFormat::RowBinary);
    assert_eq!(entries[0].body_kind, BodyKind::Standard);
    assert_eq!(entries[0].columns, vec!["b".to_owned(), "a".to_owned()]);
    assert_eq!(entries[0].payload.as_ref(), rb);
    assert_eq!(entries[0].metadata.compression, Compression::None);
    assert_eq!(entries[1].metadata.target, RouteTarget::Shard(2));
    assert_eq!(entries[2].body_kind, BodyKind::Standard);
    assert_eq!(entries[2].metadata.format, PayloadFormat::RowBinary);
    assert_eq!(entries[2].columns, vec!["id".to_owned()]);
    assert_eq!(entries[3].metadata.format, PayloadFormat::JsonEachRow);
    assert_eq!(entries[3].payload.as_ref(), ndjson);
    assert_eq!(entries[4].metadata.format, PayloadFormat::RawBytes);
    assert_eq!(entries[4].body_kind, BodyKind::ValuesTuples);
    assert_eq!(entries[4].payload.as_ref(), b"(7,'a;b')");
    assert_eq!(entries[4].columns, vec!["id".to_owned(), "s".to_owned()]);
    assert_eq!(entries[5].body_kind, BodyKind::ValuesTuples);
    assert_eq!(entries[5].payload.as_ref(), b"(8,'x'),(9,'y')");
    assert_eq!(entries[6].metadata.format, PayloadFormat::ArrowIpc);
    assert_eq!(entries[6].body_kind, BodyKind::Standard);
    assert_eq!(entries[6].columns, Vec::<String>::new());
    assert_eq!(entries[7].body_kind, BodyKind::ValuesTuples);
    assert_eq!(entries[7].payload.as_ref(), b"(42,'grpc')");
    assert_eq!(entries[7].columns, vec!["id".to_owned(), "s".to_owned()]);

    wal.shutdown().await.unwrap();
}

// --- Mock ClickHouse HTTP сервер с программируемыми ответами ---

#[derive(Debug, Clone)]
struct CapturedHttp {
    query: String,
    body: Bytes,
}

impl CapturedHttp {
    fn token(&self) -> String {
        extract_token(&self.query)
    }
}

struct MockReply {
    status: u16,
    code: Option<u32>,
    body: String,
    written_rows: u64,
}

type Responder = dyn Fn(&CapturedHttp) -> MockReply + Send + Sync;

struct MockChHttp {
    url: String,
    requests: Arc<Mutex<Vec<CapturedHttp>>>,
    cancel: CancellationToken,
}

impl MockChHttp {
    async fn start<F>(responder: F) -> Self
    where
        F: Fn(&CapturedHttp) -> MockReply + Send + Sync + 'static,
    {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let requests: Arc<Mutex<Vec<CapturedHttp>>> = Arc::new(Mutex::new(Vec::new()));
        let cancel = CancellationToken::new();
        let child = cancel.child_token();
        let reqs = Arc::clone(&requests);
        let responder: Arc<Responder> = Arc::new(responder);
        tokio::spawn(async move {
            loop {
                let accepted = tokio::select! {
                    _ = child.cancelled() => break,
                    r = listener.accept() => r,
                };
                let Ok((stream, _)) = accepted else { break };
                let reqs = Arc::clone(&reqs);
                let responder = Arc::clone(&responder);
                tokio::spawn(async move {
                    let svc = hyper::service::service_fn(
                        move |req: Request<hyper::body::Incoming>| {
                            let reqs = Arc::clone(&reqs);
                            let responder = Arc::clone(&responder);
                            async move {
                                let (parts, body) = req.into_parts();
                                let body = body.collect().await.unwrap().to_bytes();
                                let query = query_param(parts.uri.query().unwrap_or(""), "query")
                                    .unwrap_or_default();
                                let captured = CapturedHttp { query, body };
                                let reply = responder(&captured);
                                reqs.lock().unwrap().push(captured);
                                let summary = format!(
                                    "{{\"read_rows\":\"0\",\"read_bytes\":\"0\",\"written_rows\":\"{}\",\"written_bytes\":\"0\",\"elapsed_ns\":\"1\"}}",
                                    reply.written_rows
                                );
                                let mut builder = Response::builder()
                                    .status(reply.status)
                                    .header("content-length", reply.body.len())
                                    .header("X-ClickHouse-Summary", summary);
                                if let Some(code) = reply.code {
                                    builder = builder.header("X-ClickHouse-Exception-Code", code);
                                }
                                Ok::<_, Infallible>(
                                    builder.body(Full::new(Bytes::from(reply.body))).unwrap(),
                                )
                            }
                        },
                    );
                    let _ = hyper::server::conn::http1::Builder::new()
                        .serve_connection(TokioIo::new(stream), svc)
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

    fn requests(&self) -> Vec<CapturedHttp> {
        self.requests.lock().unwrap().clone()
    }
}

impl Drop for MockChHttp {
    fn drop(&mut self) {
        self.cancel.cancel();
    }
}

fn query_param(query: &str, key: &str) -> Option<String> {
    query.split('&').find_map(|pair| {
        let (k, v) = pair.split_once('=')?;
        (k == key).then(|| percent_decode(v))
    })
}

fn percent_decode(s: &str) -> String {
    let bytes = s.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'+' {
            out.push(b' ');
            i += 1;
        } else if bytes[i] == b'%'
            && i + 2 < bytes.len()
            && let (Some(hi), Some(lo)) = (hex(bytes[i + 1]), hex(bytes[i + 2]))
        {
            out.push(hi << 4 | lo);
            i += 3;
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn hex(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

fn extract_token(sql: &str) -> String {
    sql.split("insert_deduplication_token = '")
        .nth(1)
        .and_then(|rest| rest.split('\'').next())
        .unwrap_or("")
        .to_owned()
}

fn ok_reply(written: u64) -> MockReply {
    MockReply {
        status: 200,
        code: None,
        body: String::new(),
        written_rows: written,
    }
}

const CH_252_PARTITIONS_BODY: &str = "Code: 252. DB::Exception: Too many partitions for single INSERT block (more than 100). The limit is controlled by 'max_partitions_per_insert_block' setting.";

/// Обёртка над `InMemoryOutbox`, считающая отдельные и пакетные вызовы подтверждения.
struct CountingOutbox {
    inner: InMemoryOutbox,
    single_marks: AtomicUsize,
    many_marks: AtomicUsize,
    many_ids_total: AtomicUsize,
    fail_next_many: std::sync::atomic::AtomicBool,
}

impl CountingOutbox {
    fn new() -> Self {
        Self {
            inner: InMemoryOutbox::new(64 << 20),
            single_marks: AtomicUsize::new(0),
            many_marks: AtomicUsize::new(0),
            many_ids_total: AtomicUsize::new(0),
            fail_next_many: std::sync::atomic::AtomicBool::new(false),
        }
    }
}

impl Outbox for CountingOutbox {
    async fn append(&self, entry: NewOutboxEntry) -> Result<OutboxAck, OutboxError> {
        self.inner.append(entry).await
    }

    async fn read(
        &self,
        cursor: OutboxCursor,
        limits: ReadLimits,
    ) -> Result<Vec<OutboxEntry>, OutboxError> {
        self.inner.read(cursor, limits).await
    }

    async fn mark_delivered(&self, batch_id: BatchId) -> Result<(), OutboxError> {
        self.single_marks.fetch_add(1, Ordering::Relaxed);
        self.inner.mark_delivered(batch_id).await
    }

    async fn mark_delivered_many(&self, batch_ids: &[BatchId]) -> Result<(), OutboxError> {
        self.many_marks.fetch_add(1, Ordering::Relaxed);
        self.many_ids_total
            .fetch_add(batch_ids.len(), Ordering::Relaxed);
        if self.fail_next_many.swap(false, Ordering::Relaxed) {
            return Err(OutboxError::Io(std::io::Error::other(
                "injected mark_delivered_many failure",
            )));
        }
        self.inner.mark_delivered_many(batch_ids).await
    }

    async fn mark_dlq(
        &self,
        batch_id: BatchId,
        reason: rouse_store::DlqReason,
    ) -> Result<(), OutboxError> {
        self.inner.mark_dlq(batch_id, reason).await
    }

    async fn checkpoint(&self) -> Result<Checkpoint, OutboxError> {
        self.inner.checkpoint().await
    }

    async fn recover(&self) -> Result<rouse_store::RecoveryState, OutboxError> {
        self.inner.recover().await
    }
}

async fn append_raw_entry<O: Outbox + ?Sized>(
    outbox: &O,
    stream: &str,
    format: PayloadFormat,
    body_kind: BodyKind,
    columns: &[&str],
    payload: &[u8],
    row_count: u64,
) -> BatchId {
    let id = BatchId::new();
    outbox
        .append(NewOutboxEntry {
            metadata: BatchMetadata {
                batch_id: id,
                bundle_hash: BundleHash::ZERO,
                schema_id: SchemaId(0),
                schema_generation: Generation::INITIAL,
                route_generation: Generation::INITIAL,
                stream: stream.to_owned(),
                target: RouteTarget::DefaultPool,
                format,
                compression: Compression::None,
                row_count,
                uncompressed_bytes: payload.len() as u64,
                created_at_unix_ms: 1,
                pinned_route: None,
            },
            payload: Bytes::copy_from_slice(payload),
            durability: Durability::Relaxed,
            table_quota: TableQuota::default(),
            #[cfg(feature = "otel")]
            trace_context: None,
            columns: columns.iter().map(|s| (*s).to_owned()).collect(),
            body_kind,
        })
        .await
        .unwrap();
    id
}

async fn wait_until<F: FnMut() -> bool>(what: &str, mut cond: F) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while !cond() {
        if tokio::time::Instant::now() >= deadline {
            panic!("таймаут ожидания: {what}");
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

fn raw_delivery_config() -> DeliveryConfig {
    DeliveryConfig {
        compression: Compression::None,
        idle_poll_interval: Duration::from_millis(5),
        initial_backoff: Duration::from_millis(10),
        max_backoff: Duration::from_millis(50),
        max_attempts: 5,
        ..DeliveryConfig::default()
    }
}

#[tokio::test]
async fn raw_coalescing_sends_ch_formats_and_one_mark_delivered_many_per_group() {
    let ch = MockChHttp::start(|req| ok_reply(if req.body.contains(&b',') { 2 } else { 1 })).await;
    let outbox = Arc::new(CountingOutbox::new());
    let mut expected_ids = Vec::new();
    // Все raw кадры с row_count=0 (неизвестно): НИ ОДИН не должен быть «доставлен» без INSERT.
    for body in [b"(1,'a');".as_slice(), b" (2,'b') ", b"(3,'c')\n"] {
        expected_ids.push(
            append_raw_entry(
                &*outbox,
                "db.vals",
                PayloadFormat::RawBytes,
                BodyKind::ValuesTuples,
                &["id", "s"],
                body,
                0,
            )
            .await,
        );
    }
    // Перестановка колонок — отдельная группа и отдельный INSERT с исходными байтами.
    expected_ids.push(
        append_raw_entry(
            &*outbox,
            "db.vals",
            PayloadFormat::RawBytes,
            BodyKind::ValuesTuples,
            &["s", "id"],
            b"(99,'rev')",
            0,
        )
        .await,
    );
    let rb1 = [1u8, 0x0a, 0x2c, 0x3b];
    let rb2 = [2u8, 0xff, 0x00, 0x0a];
    append_raw_entry(
        &*outbox,
        "db.rb",
        PayloadFormat::RowBinary,
        BodyKind::Standard,
        &["a"],
        &rb1,
        1,
    )
    .await;
    append_raw_entry(
        &*outbox,
        "db.rb",
        PayloadFormat::RowBinary,
        BodyKind::Standard,
        &["a"],
        &rb2,
        1,
    )
    .await;
    append_raw_entry(
        &*outbox,
        "db.json",
        PayloadFormat::JsonEachRow,
        BodyKind::Standard,
        &[],
        b"{\"a\":1}\r\n",
        1,
    )
    .await;
    append_raw_entry(
        &*outbox,
        "db.json",
        PayloadFormat::JsonEachRow,
        BodyKind::Standard,
        &[],
        b"{\"a\":2}\n\n",
        1,
    )
    .await;

    let cancel = CancellationToken::new();
    let egress = Arc::new(
        ClickHouseHttpEgress::new(ClickHouseHttpConfig::new(&ch.url, "default", "")).unwrap(),
    );
    let loop_ = DeliveryLoop::new(
        Arc::clone(&outbox),
        egress,
        raw_delivery_config(),
        cancel.clone(),
    )
    .unwrap()
    .with_coalesce(BatchingConfig {
        enabled: true,
        max_rows: 1000,
        max_bytes: 64 << 20,
        max_wait_ms: 60,
        ..BatchingConfig::default()
    });
    let stats = loop_.stats();
    let handle = tokio::spawn(loop_.run());

    wait_until("все 8 raw кадров доставлены", || {
        stats.delivered() == 8
    })
    .await;
    cancel.cancel();
    handle.await.unwrap();

    assert_eq!(outbox.checkpoint().await.unwrap().pending_count, 0);
    assert_eq!(stats.dlq(), 0);
    assert_eq!(
        outbox.many_marks.load(Ordering::Relaxed),
        3,
        "3 merged группы (>1 кадра) = 3 вызова mark_delivered_many"
    );
    assert_eq!(outbox.many_ids_total.load(Ordering::Relaxed), 7);
    assert_eq!(
        outbox.single_marks.load(Ordering::Relaxed),
        1,
        "единственная группа из 1 кадра (иный порядок колонок) идёт одиночным mark_delivered"
    );

    let reqs = ch.requests();
    assert_eq!(reqs.len(), 4, "4 merged INSERT в CH, ожидалось 4: {reqs:?}");
    for r in &reqs {
        assert!(!r.query.contains("Arrow"), "{}", r.query);
    }
    let values_reqs: Vec<_> = reqs
        .iter()
        .filter(|r| r.query.ends_with("FORMAT Values"))
        .collect();
    assert_eq!(values_reqs.len(), 2);
    let bodies: BTreeSet<String> = values_reqs
        .iter()
        .map(|r| String::from_utf8(r.body.to_vec()).unwrap())
        .collect();
    assert!(bodies.contains("(1,'a'),(2,'b'),(3,'c')"), "{bodies:?}");
    assert!(bodies.contains("(99,'rev')"), "{bodies:?}");
    // Для группы из 3 кадров токен НЕ равен исходному, для колонок (`s`,`id`) — свой INSERT.
    let ab_sql = values_reqs
        .iter()
        .find(|r| r.body.as_ref() == b"(1,'a'),(2,'b'),(3,'c')")
        .unwrap();
    assert!(ab_sql.query.contains("(`id`,`s`)"), "{}", ab_sql.query);
    let rev = values_reqs
        .iter()
        .find(|r| r.body.as_ref() != b"(1,'a'),(2,'b'),(3,'c')")
        .unwrap();
    assert!(rev.query.contains("(`s`,`id`)"), "{}", rev.query);
    assert_eq!(
        rev.token(),
        expected_ids[3].dedup_token(),
        "группа из 1 кадра хранит исходный токен"
    );

    let rb_req = reqs
        .iter()
        .find(|r| r.query.ends_with("FORMAT RowBinary"))
        .expect("RowBinary INSERT");
    let mut expected_rb = Vec::from(rb1);
    expected_rb.extend_from_slice(&rb2);
    assert_eq!(
        rb_req.body.as_ref(),
        expected_rb.as_slice(),
        "RowBinary чистый concat без trim"
    );

    let json_req = reqs
        .iter()
        .find(|r| r.query.ends_with("FORMAT JSONEachRow"))
        .expect("JSONEachRow INSERT");
    assert_eq!(json_req.body.as_ref(), b"{\"a\":1}\n{\"a\":2}\n");
}

#[tokio::test]
async fn mark_delivered_many_failure_rolls_back_and_redelivers_without_loss() {
    let ch = MockChHttp::start(|req| ok_reply(if req.body.contains(&b',') { 2 } else { 1 })).await;
    let outbox = Arc::new(CountingOutbox::new());
    for body in [b"(10,'a')".as_slice(), b"(11,'b')"] {
        append_raw_entry(
            &*outbox,
            "db.vals",
            PayloadFormat::RawBytes,
            BodyKind::ValuesTuples,
            &["id", "s"],
            body,
            1,
        )
        .await;
    }
    // Первая попытка mark_delivered_many после успешного INSERT падает.
    outbox.fail_next_many.store(true, Ordering::Relaxed);
    let cancel = CancellationToken::new();
    let egress = Arc::new(
        ClickHouseHttpEgress::new(ClickHouseHttpConfig::new(&ch.url, "default", "")).unwrap(),
    );
    let loop_ = DeliveryLoop::new(
        Arc::clone(&outbox),
        egress,
        raw_delivery_config(),
        cancel.clone(),
    )
    .unwrap()
    .with_coalesce(BatchingConfig {
        enabled: true,
        max_rows: 2,
        max_wait_ms: 2000,
        ..BatchingConfig::default()
    });
    let stats = loop_.stats();
    let handle = tokio::spawn(loop_.run());

    wait_until(
        "кадры повторно доставлены и подтверждены после сбоя mark_delivered_many",
        || stats.delivered() == 2,
    )
    .await;
    cancel.cancel();
    handle.await.unwrap();
    assert_eq!(outbox.many_marks.load(Ordering::Relaxed), 2);
    assert_eq!(outbox.checkpoint().await.unwrap().pending_count, 0);
    assert_eq!(outbox.inner.dlq_entries().unwrap().len(), 0);
}

#[tokio::test]
async fn code_252_partitions_merged_fallback_single_dlq_and_too_many_parts_retry() {
    // A. Merged Values -> реальный HTTP 400 Code 252 `Too many partitions...` -> fallback поодиночке.
    let ch_a = MockChHttp::start(|req| {
        if req.body.windows(3).any(|w| w == b"),(") {
            MockReply {
                status: 400,
                code: Some(252),
                body: CH_252_PARTITIONS_BODY.to_owned(),
                written_rows: 0,
            }
        } else {
            ok_reply(1)
        }
    })
    .await;
    let outbox_a = Arc::new(InMemoryOutbox::new(64 << 20));
    let mut ids_a = Vec::new();
    for body in [b"(1,'p1')".as_slice(), b"(2,'p2')", b"(3,'p3')"] {
        ids_a.push(
            append_raw_entry(
                &*outbox_a,
                "db.parts",
                PayloadFormat::RawBytes,
                BodyKind::ValuesTuples,
                &["id", "s"],
                body,
                0,
            )
            .await,
        );
    }
    let cancel_a = CancellationToken::new();
    let egress_a = Arc::new(
        ClickHouseHttpEgress::new(ClickHouseHttpConfig::new(&ch_a.url, "default", "")).unwrap(),
    );
    let loop_a = DeliveryLoop::new(
        Arc::clone(&outbox_a),
        egress_a,
        raw_delivery_config(),
        cancel_a.clone(),
    )
    .unwrap()
    .with_coalesce(BatchingConfig {
        enabled: true,
        max_rows: 3,
        max_wait_ms: 2000,
        ..BatchingConfig::default()
    });
    let stats_a = loop_a.stats();
    let h_a = tokio::spawn(loop_a.run());
    wait_until("fallback доставил все кадры", || {
        stats_a.delivered() == 3
    })
    .await;
    cancel_a.cancel();
    h_a.await.unwrap();

    assert_eq!(stats_a.dlq(), 0);
    assert_eq!(
        stats_a.retries(),
        0,
        "252 partitions не уходит в retry того же merged состава"
    );
    let reqs_a = ch_a.requests();
    // Бинарное дробление вместо немедленного per-entry fallback: корень на 3 чанка и подкусок из
    // правых 2 чанков получают 252, левый 1-чанковый кадр и две одиночные половины правого проходят.
    // Всего 5 запросов (2 отказа 252 + 3 успешных одиночных) вместо 1 + 3 = 4 слепых одиночных без проверки
    // батчинга: каждый успешный запрос ниже подтверждает, что данные дошли целиком и без дублей.
    assert_eq!(
        reqs_a.len(),
        5,
        "дерево: 2 неудачных узла + 3 успешных листа"
    );
    for r in &reqs_a {
        assert!(r.query.ends_with("FORMAT Values"));
        assert!(
            r.query.contains("min_insert_block_size_rows = 1000000000"),
            "каждый INSERT сплиттера пинит один блок в SETTINGS: {}",
            r.query
        );
    }
    let multi_attempts: Vec<_> = reqs_a
        .iter()
        .filter(|r| r.body.windows(3).any(|w| w == b"),("))
        .collect();
    assert_eq!(
        multi_attempts.len(),
        2,
        "252 получили только корень и правый подкусок из 2 кадров"
    );
    let original_tokens: BTreeSet<String> = ids_a.iter().map(|id| id.dedup_token()).collect();
    let mut single_bodies: Vec<String> = reqs_a
        .iter()
        .filter(|r| !r.body.windows(3).any(|w| w == b"),("))
        .map(|r| String::from_utf8_lossy(&r.body).into_owned())
        .collect();
    single_bodies.sort();
    assert_eq!(
        single_bodies,
        vec![
            "(1,'p1')".to_owned(),
            "(2,'p2')".to_owned(),
            "(3,'p3')".to_owned()
        ],
        "успешные листья в сумме дают ровно исходные кортежи без потерь и дублей"
    );
    let leaf_tokens: BTreeSet<String> = reqs_a
        .iter()
        .filter(|r| !r.body.windows(3).any(|w| w == b"),("))
        .map(|r| r.token())
        .collect();
    assert_eq!(
        leaf_tokens, original_tokens,
        "1-кадровые листья сохраняют исходные токены кадров"
    );

    // B. Одиночный кадр Code 252 partitions -> один запрос, без retry, в DLQ с code=252 и полями.
    let ch_b = MockChHttp::start(|_| MockReply {
        status: 400,
        code: Some(252),
        body: CH_252_PARTITIONS_BODY.to_owned(),
        written_rows: 0,
    })
    .await;
    let outbox_b = Arc::new(InMemoryOutbox::new(64 << 20));
    append_raw_entry(
        &*outbox_b,
        "db.parts",
        PayloadFormat::RawBytes,
        BodyKind::ValuesTuples,
        &["id", "s"],
        b"(5,'huge')",
        0,
    )
    .await;
    let cancel_b = CancellationToken::new();
    let egress_b = Arc::new(
        ClickHouseHttpEgress::new(ClickHouseHttpConfig::new(&ch_b.url, "default", "")).unwrap(),
    );
    let cfg_b = raw_delivery_config();
    let loop_b = DeliveryLoop::new(Arc::clone(&outbox_b), egress_b, cfg_b, cancel_b.clone())
        .unwrap()
        .with_coalesce(BatchingConfig {
            enabled: false,
            ..BatchingConfig::default()
        });
    let stats_b = loop_b.stats();
    let h_b = tokio::spawn(loop_b.run());
    wait_until("одиночный 252 partitions ушёл в DLQ", || {
        stats_b.dlq() == 1
    })
    .await;
    cancel_b.cancel();
    h_b.await.unwrap();
    assert_eq!(stats_b.retries(), 0);
    assert_eq!(stats_b.delivered(), 0);
    assert_eq!(
        ch_b.requests().len(),
        1,
        "одиночный 252 partitions не ретраится"
    );
    let dlq = outbox_b.dlq_entries().unwrap();
    assert_eq!(dlq.len(), 1);
    assert_eq!(dlq[0].reason.clickhouse_code, Some(252));
    assert_eq!(dlq[0].entry.body_kind, BodyKind::ValuesTuples);
    assert_eq!(dlq[0].entry.columns, vec!["id".to_owned(), "s".to_owned()]);

    // C. Code 252 `Too many parts` — настоящий Backpressure: повтор ТОГО ЖЕ merged состава, без fallback/DLQ.
    let attempts = Arc::new(AtomicUsize::new(0));
    let attempts_c = Arc::clone(&attempts);
    let ch_c = MockChHttp::start(move |req| {
        let n = attempts_c.fetch_add(1, Ordering::Relaxed);
        if n == 0 {
            assert!(req.body.windows(3).any(|w| w == b"),("), "первым идёт merged INSERT");
            MockReply {
                status: 503,
                code: Some(252),
                body: "Code: 252. DB::Exception: Too many parts (301). Merges are processing significantly slower than inserts".to_owned(),
                written_rows: 0,
            }
        } else {
            ok_reply(3)
        }
    })
    .await;
    let outbox_c = Arc::new(InMemoryOutbox::new(64 << 20));
    for body in [b"(1,'a')".as_slice(), b"(2,'b')", b"(3,'c')"] {
        append_raw_entry(
            &*outbox_c,
            "db.parts",
            PayloadFormat::RawBytes,
            BodyKind::ValuesTuples,
            &["id", "s"],
            body,
            1,
        )
        .await;
    }
    let cancel_c = CancellationToken::new();
    let egress_c = Arc::new(
        ClickHouseHttpEgress::new(ClickHouseHttpConfig::new(&ch_c.url, "default", "")).unwrap(),
    );
    let loop_c = DeliveryLoop::new(
        Arc::clone(&outbox_c),
        egress_c,
        raw_delivery_config(),
        cancel_c.clone(),
    )
    .unwrap()
    .with_coalesce(BatchingConfig {
        enabled: true,
        max_rows: 3,
        max_wait_ms: 2000,
        ..BatchingConfig::default()
    });
    let stats_c = loop_c.stats();
    let h_c = tokio::spawn(loop_c.run());
    wait_until(
        "Too many parts отретраился и доставлен merged",
        || stats_c.delivered() == 3,
    )
    .await;
    cancel_c.cancel();
    h_c.await.unwrap();
    assert_eq!(stats_c.retries(), 1);
    assert_eq!(stats_c.dlq(), 0);
    let reqs_c = ch_c.requests();
    assert_eq!(reqs_c.len(), 2);
    assert_eq!(
        reqs_c[0].token(),
        reqs_c[1].token(),
        "merged token сохранён при retry"
    );
    assert_eq!(reqs_c[0].body, reqs_c[1].body);

    // D. Merged Permanent (непарсинговый код 16) -> per-entry fallback -> плохой кадр в DLQ с
    // сохранением body_kind/columns, остальные доставлены сырым `FORMAT Values`.
    // (Код 6 `BAD` теперь выбрасывается окном без DLQ — проверено в delivery_error_policy.rs.)
    let ch_d = MockChHttp::start(|req| {
        if req.body.windows(3).any(|w| w == b"),(") || req.body.windows(5).any(|w| w == b"'BAD'") {
            MockReply {
                status: 400,
                code: Some(16),
                body: "Code: 16. DB::Exception: No such column".to_owned(),
                written_rows: 0,
            }
        } else {
            ok_reply(1)
        }
    })
    .await;
    let outbox_d = Arc::new(InMemoryOutbox::new(64 << 20));
    for body in [b"(1,'ok1')".as_slice(), b"(2,'BAD')", b"(3,'ok2')"] {
        append_raw_entry(
            &*outbox_d,
            "db.parts",
            PayloadFormat::RawBytes,
            BodyKind::ValuesTuples,
            &["id", "s"],
            body,
            1,
        )
        .await;
    }
    let cancel_d = CancellationToken::new();
    let egress_d = Arc::new(
        ClickHouseHttpEgress::new(ClickHouseHttpConfig::new(&ch_d.url, "default", "")).unwrap(),
    );
    let loop_d = DeliveryLoop::new(
        Arc::clone(&outbox_d),
        egress_d,
        raw_delivery_config(),
        cancel_d.clone(),
    )
    .unwrap()
    .with_coalesce(BatchingConfig {
        enabled: true,
        max_rows: 3,
        max_wait_ms: 2000,
        ..BatchingConfig::default()
    });
    let stats_d = loop_d.stats();
    let h_d = tokio::spawn(loop_d.run());
    wait_until("2 кадра доставлены и 1 в DLQ", || {
        stats_d.delivered() == 2 && stats_d.dlq() == 1
    })
    .await;
    cancel_d.cancel();
    h_d.await.unwrap();
    let dlq_d = outbox_d.dlq_entries().unwrap();
    assert_eq!(dlq_d.len(), 1);
    assert_eq!(dlq_d[0].entry.body_kind, BodyKind::ValuesTuples);
    assert_eq!(
        dlq_d[0].entry.columns,
        vec!["id".to_owned(), "s".to_owned()]
    );
    assert_eq!(dlq_d[0].entry.payload.as_ref(), b"(2,'BAD')");
    for r in ch_d.requests() {
        assert!(r.query.contains("FORMAT Values"), "{}", r.query);
    }
}
