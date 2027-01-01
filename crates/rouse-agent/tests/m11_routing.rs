//! Интеграционные тесты M11: `DeliveryLoop` + `Router` + реальные локальные HTTP mock-узлы
//! ClickHouse разной скорости (default pool, явные `@N`, `N > S`, hash из Arrow IPC,
//! адаптивные веса, DLQ неизвестного шарда и горячая смена `RouteSnapshot`).

#![cfg(feature = "clickhouse")]

use std::collections::BTreeMap;
use std::convert::Infallible;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use arrow_array::{Int64Array, RecordBatch, UInt64Array};
use arrow_schema::{DataType, Field, Schema};
use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::body::Bytes as HyperBytes;
use hyper::service::service_fn;
use hyper::{Request, Response, StatusCode};
use hyper_util::rt::TokioIo;
use rouse_agent::ch_http::ClickHouseHttpConfig;
use rouse_agent::delivery::{DeliveryConfig, DeliveryLoop};
use rouse_agent::router::{ReplicaClientConfig, Router, RouterConfig};
use rouse_codec::arrow::encode_arrow_ipc;
use rouse_codec::ch_type::CH_TYPE_METADATA_KEY;
use rouse_core::{
    BatchId, BatchMetadata, BundleHash, Compression, Generation, PayloadFormat, PoolConfig,
    ReplicaConfig, RouteSnapshot, RouteTarget, RuntimeSnapshot, SchemaId, SchemaSnapshot,
    ShardPolicy, SnapshotStore, StreamRoute,
};
use rouse_store::{Durability, InMemoryOutbox, NewOutboxEntry, Outbox};
use tokio::net::{TcpListener, TcpStream};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

#[derive(Debug, Clone)]
struct CapturedInsert {
    at: Instant,
    query_id: String,
    body_len: usize,
    content_encoding: Option<String>,
}

struct MockChNode {
    url: String,
    inserts: Arc<Mutex<Vec<CapturedInsert>>>,
    cancel: CancellationToken,
}

type FailHook = Arc<dyn Fn() -> bool + Send + Sync>;

impl MockChNode {
    /// Запускает mock ClickHouse с фиксированной задержкой ответа `delay` (модель скорости узла).
    async fn start(delay: Duration, rows_per_insert: u64) -> Self {
        Self::start_with_hook(delay, rows_per_insert, || false).await
    }

    async fn start_with_hook(
        delay: Duration,
        rows_per_insert: u64,
        fail: impl Fn() -> bool + Send + Sync + 'static,
    ) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let inserts = Arc::new(Mutex::new(Vec::new()));
        let cancel = CancellationToken::new();
        let server_cancel = cancel.clone();
        let server_inserts = Arc::clone(&inserts);
        let fail_hook: FailHook = Arc::new(fail);
        tokio::spawn(async move {
            loop {
                let accepted = tokio::select! {
                    _ = server_cancel.cancelled() => break,
                    res = listener.accept() => res,
                };
                let Ok((stream, _)) = accepted else { break };
                let inserts = Arc::clone(&server_inserts);
                let fail = Arc::clone(&fail_hook);
                tokio::spawn(async move {
                    let _ = serve_conn(stream, inserts, delay, rows_per_insert, fail).await;
                });
            }
        });
        Self {
            url: format!("http://{addr}"),
            inserts,
            cancel,
        }
    }

    fn captured(&self) -> Vec<CapturedInsert> {
        self.inserts.lock().unwrap().clone()
    }
}

impl Drop for MockChNode {
    fn drop(&mut self) {
        self.cancel.cancel();
    }
}

async fn serve_conn(
    stream: TcpStream,
    inserts: Arc<Mutex<Vec<CapturedInsert>>>,
    delay: Duration,
    rows: u64,
    fail: FailHook,
) -> Result<(), hyper::Error> {
    let service = service_fn(move |req: Request<hyper::body::Incoming>| {
        let inserts = Arc::clone(&inserts);
        let fail = Arc::clone(&fail);
        async move {
            let (parts, body) = req.into_parts();
            // Обязательно дочитываем тело до отправки ответа, иначе клиент получит TCP RST.
            let Ok(collected) = body.collect().await else {
                return Ok(Response::new(Full::new(HyperBytes::new())));
            };
            let body_len = collected.to_bytes().len();
            let query_id = parts
                .uri
                .query()
                .unwrap_or("")
                .split('&')
                .filter_map(|kv| kv.split_once('='))
                .find(|(k, _)| *k == "query_id")
                .map_or_else(String::new, |(_, v)| v.to_owned());
            let content_encoding = parts
                .headers
                .get("content-encoding")
                .and_then(|v| v.to_str().ok())
                .map(str::to_owned);
            inserts.lock().unwrap().push(CapturedInsert {
                at: Instant::now(),
                query_id,
                body_len,
                content_encoding,
            });
            if !delay.is_zero() {
                tokio::time::sleep(delay).await;
            }
            if fail() {
                return Ok(Response::builder()
                    .status(StatusCode::SERVICE_UNAVAILABLE)
                    .body(Full::new(HyperBytes::from("transient failure")))
                    .unwrap());
            }
            let summary = format!("{{\"written_rows\":\"{rows}\",\"elapsed_ns\":\"1000\"}}");
            Ok::<_, Infallible>(
                Response::builder()
                    .status(StatusCode::OK)
                    .header("X-ClickHouse-Summary", summary)
                    .body(Full::new(HyperBytes::new()))
                    .unwrap(),
            )
        }
    });
    hyper::server::conn::http1::Builder::new()
        .serve_connection(TokioIo::new(stream), service)
        .await
}

fn sample_ipc(rows: u64) -> Bytes {
    let schema = Arc::new(Schema::new(vec![
        Field::new("tenant", DataType::UInt64, false).with_metadata(
            [(CH_TYPE_METADATA_KEY.to_owned(), "UInt64".to_owned())]
                .into_iter()
                .collect(),
        ),
        Field::new("val", DataType::Int64, true).with_metadata(
            [(
                CH_TYPE_METADATA_KEY.to_owned(),
                "Nullable(Int64)".to_owned(),
            )]
            .into_iter()
            .collect(),
        ),
    ]));
    let tenants = UInt64Array::from((0..rows).map(|i| i % 7).collect::<Vec<_>>());
    let vals = Int64Array::from((0..rows).map(|i| Some(i as i64)).collect::<Vec<_>>());
    let batch = RecordBatch::try_new(schema, vec![Arc::new(tenants), Arc::new(vals)]).unwrap();
    encode_arrow_ipc(&batch).unwrap()
}

fn snapshot(generation: u64, route: StreamRoute) -> RuntimeSnapshot {
    RuntimeSnapshot {
        generation: Generation(generation),
        bundle_hash: BundleHash::ZERO,
        routes: RouteSnapshot {
            generation: Generation(generation),
            streams: BTreeMap::from([("db.events".to_owned(), route)]),
        },
        schemas: SchemaSnapshot {
            generation: Generation(generation),
            schemas: BTreeMap::new(),
        },
        transforms: Vec::new(),
        created_at_unix_ms: 0,
    }
}

fn pool_of(endpoint: &str, replicas: usize) -> PoolConfig {
    PoolConfig {
        replicas: (0..replicas)
            .map(|_| ReplicaConfig {
                endpoint: endpoint.to_owned(),
                weight: 10,
            })
            .collect(),
        compression: Compression::None,
        max_in_flight: 8,
    }
}

async fn append_batch(
    outbox: &InMemoryOutbox,
    stream: &str,
    target: RouteTarget,
    rows: u64,
) -> BatchId {
    let meta = BatchMetadata {
        batch_id: BatchId::new(),
        bundle_hash: BundleHash::ZERO,
        schema_id: SchemaId(1),
        schema_generation: Generation::INITIAL,
        route_generation: Generation::INITIAL,
        stream: stream.to_owned(),
        target,
        format: PayloadFormat::ArrowIpc,
        compression: Compression::None,
        row_count: rows,
        uncompressed_bytes: 0,
        created_at_unix_ms: 1,
        pinned_route: None,
    };
    let id = meta.batch_id;
    outbox
        .append(NewOutboxEntry {
            metadata: meta,
            payload: sample_ipc(rows),
            durability: Durability::Relaxed,
            table_quota: rouse_store::TableQuota::default(),
            #[cfg(feature = "otel")]
            trace_context: None,
            columns: Vec::new(),
            body_kind: rouse_store::BodyKind::default(),
        })
        .await
        .unwrap();
    id
}

async fn wait_idle(outbox: &InMemoryOutbox) {
    for _ in 0..400 {
        if outbox.checkpoint().await.unwrap().pending_count == 0 {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("outbox не опустел за 4 секунды");
}

fn test_router(store: Arc<SnapshotStore>, exploration_rate: f64) -> Arc<Router> {
    Arc::new(Router::new(
        store,
        RouterConfig {
            exploration_rate,
            max_queued_per_node: 8,
            queue_wait_timeout: Duration::from_millis(50),
            replica_client: ReplicaClientConfig::DirectHttp(ClickHouseHttpConfig::new(
                "http://127.0.0.1:8123",
                "default",
                "",
            )),
            ..Default::default()
        },
    ))
}

fn spawn_loop(
    outbox: Arc<InMemoryOutbox>,
    router: Arc<Router>,
) -> (Arc<rouse_agent::DeliveryStats>, CancellationToken) {
    let cancel = CancellationToken::new();
    let loop_ = DeliveryLoop::new_with_router(
        outbox,
        router,
        DeliveryConfig {
            max_concurrency: 4,
            compression: Compression::None,
            initial_backoff: Duration::from_millis(20),
            max_backoff: Duration::from_millis(100),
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
    tokio::spawn(loop_.run());
    (stats, cancel)
}

#[tokio::test]
async fn explicit_shards_default_pool_dlq_and_hot_reload() {
    let fast = MockChNode::start(Duration::from_millis(5), 3).await;
    let slow = MockChNode::start(Duration::from_millis(25), 3).await;
    let route = StreamRoute {
        storage: rouse_core::StorageBackend::Disk,
        push_schema: None,
        default_pool: "default".into(),
        policy: ShardPolicy::Explicit,
        shards: BTreeMap::from([(1, "overflow".into()), (7, "overflow".into())]),
        pools: BTreeMap::from([
            ("default".into(), pool_of(&fast.url, 1)),
            ("overflow".into(), pool_of(&slow.url, 1)),
        ]),
        max_outbox_bytes: None,
        max_pending_batches: None,
        schema_validation: false,
        batching: None,
        durability: None,
    };
    let store = Arc::new(SnapshotStore::new(snapshot(1, route.clone())));
    let outbox = Arc::new(InMemoryOutbox::new(16 << 20));
    let router = test_router(Arc::clone(&store), 0.0);
    let (stats, cancel) = spawn_loop(Arc::clone(&outbox), Arc::clone(&router));

    let b1 = append_batch(&outbox, "db.events", RouteTarget::Shard(1), 3).await;
    let b7 = append_batch(&outbox, "db.events@7", RouteTarget::DefaultPool, 3).await;
    let bdef = append_batch(&outbox, "db.events", RouteTarget::DefaultPool, 3).await;
    let bunknown = append_batch(&outbox, "db.events", RouteTarget::Shard(9), 3).await;
    wait_idle(&outbox).await;

    assert_eq!(stats.delivered(), 3);
    assert_eq!(stats.dlq(), 1);
    assert_eq!(fast.captured().len(), 1);
    assert_eq!(slow.captured().len(), 2);
    assert_ne!(b1, bunknown);
    assert_ne!(b7, bunknown);
    assert_ne!(bdef, bunknown);
    let dlq = outbox.dlq_entries().unwrap();
    assert_eq!(dlq.len(), 1);
    assert_eq!(dlq[0].reason.category, "route");
    assert!(dlq[0].reason.message.contains("9"));

    // Горячий reload: default переключается на медленный пул, новые батчи идут уже туда.
    let mut next_route = route;
    next_route.default_pool = "overflow".into();
    store.activate(None, snapshot(2, next_route)).unwrap();
    append_batch(&outbox, "db.events", RouteTarget::DefaultPool, 3).await;
    wait_idle(&outbox).await;
    assert_eq!(fast.captured().len(), 1);
    assert_eq!(slow.captured().len(), 3);
    assert_eq!(stats.delivered(), 4);

    cancel.cancel();
    router.shutdown();
}

#[tokio::test]
async fn hash_from_arrow_ipc_and_adaptive_weights_prefer_faster_nodes() {
    let fast_a = MockChNode::start(Duration::from_millis(2), 5).await;
    let fast_b = MockChNode::start(Duration::from_millis(2), 5).await;
    let weak = MockChNode::start(Duration::from_millis(30), 5).await;

    let mut mixed = pool_of(&fast_a.url, 1);
    mixed.replicas.push(ReplicaConfig {
        endpoint: fast_b.url.clone(),
        weight: 10,
    });
    mixed.replicas.push(ReplicaConfig {
        endpoint: weak.url.clone(),
        weight: 10,
    });

    let route = StreamRoute {
        storage: rouse_core::StorageBackend::Disk,
        push_schema: None,
        default_pool: "p_fast".into(),
        policy: ShardPolicy::Hash {
            key_columns: vec!["tenant".into()],
            bucket_count: 16,
            bucket_to_pool: (0..16)
                .map(|b| (b, if b < 8 { "p_fast" } else { "p_mixed" }.to_owned()))
                .collect(),
            missing_key: rouse_core::MissingHashKeyPolicy::Error,
        },
        shards: BTreeMap::new(),
        pools: BTreeMap::from([
            ("p_fast".into(), pool_of(&fast_a.url, 1)),
            ("p_mixed".into(), mixed),
        ]),
        max_outbox_bytes: None,
        max_pending_batches: None,
        schema_validation: false,
        batching: None,
        durability: None,
    };
    let store = Arc::new(SnapshotStore::new(snapshot(1, route)));
    let outbox = Arc::new(InMemoryOutbox::new(64 << 20));
    let router = test_router(Arc::clone(&store), 0.0);
    let (stats, cancel) = spawn_loop(Arc::clone(&outbox), Arc::clone(&router));

    // 96 батчей с tenant in [0..7] попадают в бакеты 0..7 -> пул p_fast, остальные 48 — p_mixed.
    for i in 0..96u64 {
        let mut meta = BatchMetadata {
            batch_id: BatchId::new(),
            bundle_hash: BundleHash::ZERO,
            schema_id: SchemaId(1),
            schema_generation: Generation::INITIAL,
            route_generation: Generation::INITIAL,
            stream: "db.events".into(),
            target: RouteTarget::DefaultPool,
            format: PayloadFormat::ArrowIpc,
            compression: Compression::None,
            row_count: 8,
            uncompressed_bytes: 0,
            created_at_unix_ms: 1,
            pinned_route: None,
        };
        let schema = Arc::new(Schema::new(vec![
            Field::new("tenant", DataType::UInt64, false).with_metadata(
                [(CH_TYPE_METADATA_KEY.to_owned(), "UInt64".to_owned())]
                    .into_iter()
                    .collect(),
            ),
        ]));
        let arr = UInt64Array::from(vec![i % 8]);
        let batch = RecordBatch::try_new(schema, vec![Arc::new(arr)]).unwrap();
        let payload = encode_arrow_ipc(&batch).unwrap();
        meta.uncompressed_bytes = payload.len() as u64;
        outbox
            .append(NewOutboxEntry {
                metadata: meta,
                payload,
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
    wait_idle(&outbox).await;
    assert_eq!(stats.delivered(), 96);
    assert_eq!(stats.dlq(), 0);

    let mixed_counts = [
        fast_a.captured().len(),
        fast_b.captured().len(),
        weak.captured().len(),
    ];
    for node in [&fast_a, &fast_b, &weak] {
        assert!(
            node.captured().iter().all(|req| !req.query_id.is_empty()
                && req.body_len > 0
                && req.at <= Instant::now())
        );
    }
    let total_mixed: usize = mixed_counts.iter().sum();
    assert!(total_mixed > 0);
    // Мощные узлы (2 мс) получают заметно больше запросов, чем слабый узел (30 мс) при равных весах.
    let fast_share = (mixed_counts[0] + mixed_counts[1]) as f64 / total_mixed as f64;
    assert!(
        fast_share > 0.70,
        "адаптивные веса должны отдавать быстрым узлам >70% запросов пула, получено: {mixed_counts:?}"
    );

    let snap = router.metrics_snapshot();
    let mixed_metrics = snap.pools.iter().find(|p| p.pool_id == "p_mixed").unwrap();
    assert!(
        mixed_metrics.replicas[2].effective_weight < mixed_metrics.replicas[0].effective_weight
    );

    cancel.cancel();
    router.shutdown();
}

#[tokio::test]
async fn hash_missing_key_goes_to_dlq_without_calling_replicas() {
    let node = MockChNode::start(Duration::from_millis(1), 1).await;
    let route = StreamRoute {
        storage: rouse_core::StorageBackend::Disk,
        push_schema: None,
        default_pool: "p".into(),
        policy: ShardPolicy::Hash {
            key_columns: vec!["missing_col".into()],
            bucket_count: 4,
            bucket_to_pool: BTreeMap::from([
                (0, "p".into()),
                (1, "p".into()),
                (2, "p".into()),
                (3, "p".into()),
            ]),
            missing_key: rouse_core::MissingHashKeyPolicy::Error,
        },
        shards: BTreeMap::new(),
        pools: BTreeMap::from([("p".into(), pool_of(&node.url, 1))]),
        max_outbox_bytes: None,
        max_pending_batches: None,
        schema_validation: false,
        batching: None,
        durability: None,
    };
    let store = Arc::new(SnapshotStore::new(snapshot(1, route)));
    let outbox = Arc::new(InMemoryOutbox::new(16 << 20));
    let router = test_router(Arc::clone(&store), 0.0);
    let (stats, cancel) = spawn_loop(Arc::clone(&outbox), Arc::clone(&router));

    let id = append_batch(&outbox, "db.events", RouteTarget::DefaultPool, 2).await;
    wait_idle(&outbox).await;
    assert_eq!(stats.delivered(), 0);
    assert_eq!(stats.dlq(), 1);
    assert!(node.captured().is_empty());
    let dlq = outbox.dlq_entries().unwrap();
    assert_eq!(dlq[0].entry.metadata.batch_id, id);
    assert_eq!(dlq[0].reason.category, "shard_key");

    cancel.cancel();
    router.shutdown();
}

#[tokio::test]
async fn http_ingress_accepts_uniform_hash_batch_and_rejects_mixed_keys() {
    use rouse_agent::ingress::IngressMetrics;
    use rouse_store::{WalConfig, WalOutbox};

    let dir = tempfile::tempdir().unwrap();
    let wal = WalOutbox::open(WalConfig {
        dir: dir.path().to_owned(),
        max_wal_bytes: 128 << 20,
        ..WalConfig::default()
    })
    .await
    .unwrap();
    // Подбираем ключи по реальному XXH3-бакетированию: два в p0 и один в p1.
    let bucket_to_pool = BTreeMap::from([
        (0, "p0".to_owned()),
        (1, "p0".to_owned()),
        (2, "p1".to_owned()),
        (3, "p1".to_owned()),
    ]);
    let mut p0_tenants = Vec::new();
    let mut p1_tenant = None;
    for candidate in 0u64..256 {
        let key = rouse_core::encode_shard_key(
            &["tenant".into()],
            &[rouse_core::ShardKeyValue::UInt(candidate)],
        )
        .unwrap();
        let bucket = rouse_core::shard_key_bucket(&key, 4).unwrap();
        match bucket_to_pool[&bucket].as_str() {
            "p0" if p0_tenants.len() < 2 => p0_tenants.push(candidate),
            "p1" => p1_tenant = Some(candidate),
            _ => {}
        }
    }
    let p0_tenants = p0_tenants;
    let p1_tenant = p1_tenant.expect("ключ для p1");
    assert_eq!(p0_tenants.len(), 2);
    let route = StreamRoute {
        storage: rouse_core::StorageBackend::Disk,
        push_schema: None,
        default_pool: "p0".into(),
        policy: ShardPolicy::Hash {
            key_columns: vec!["tenant".into()],
            bucket_count: 4,
            bucket_to_pool: bucket_to_pool.clone(),
            missing_key: rouse_core::MissingHashKeyPolicy::Error,
        },
        shards: BTreeMap::new(),
        pools: BTreeMap::from([
            ("p0".into(), pool_of("http://127.0.0.1:18123", 1)),
            ("p1".into(), pool_of("http://127.0.0.1:18124", 1)),
        ]),
        max_outbox_bytes: None,
        max_pending_batches: None,
        schema_validation: false,
        batching: None,
        durability: None,
    };
    let store = Arc::new(SnapshotStore::new(snapshot(1, route)));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let cancel = CancellationToken::new();
    let config = rouse_agent::AgentConfig {
        clickhouse: Default::default(),
        batching: rouse_agent::BatchingConfig::default(),
        memory_store: rouse_agent::MemoryStoreConfig::default(),
        schema_registries: ::std::collections::BTreeMap::new(),
        generation: 1,
        listen_http: addr,
        outbox_dir: dir.path().to_owned(),
        max_outbox_bytes: 16 << 20,
        ingress: rouse_agent::IngressConfig::default(),
        routes: store.load_full().routes.streams.clone(),
        schemas: BTreeMap::new(),
        transforms: Vec::new(),
        control: None,
        kafka_pull: Vec::new(),
        p2p: None,
        otel: None,
        config_source: Default::default(),
    };
    let servers = rouse_agent::ingress::IngressServers::start(
        listener,
        &config,
        store,
        wal.clone(),
        Arc::new(IngressMetrics::default()),
        cancel.clone(),
    )
    .await
    .unwrap();

    let encode_tenants = |tenants: Vec<u64>| -> Bytes {
        let schema = Arc::new(Schema::new(vec![
            Field::new("tenant", DataType::UInt64, false).with_metadata(
                [(CH_TYPE_METADATA_KEY.to_owned(), "UInt64".to_owned())]
                    .into_iter()
                    .collect(),
            ),
        ]));
        let batch =
            RecordBatch::try_new(schema, vec![Arc::new(UInt64Array::from(tenants))]).unwrap();
        encode_arrow_ipc(&batch).unwrap()
    };
    let client = reqwest::Client::new();
    let url = format!("http://{addr}/v1/batches");

    // Единый ключ без `@N` принимается через реальный HTTP ingress и попадает в WAL.
    let resp = client
        .post(&url)
        .header("x-rouse-table", "db.events")
        .header("x-rouse-format", "arrow_ipc")
        .header("x-rouse-row-count", "2")
        .body(encode_tenants(p0_tenants.clone()))
        .send()
        .await
        .unwrap();
    if resp.status() != reqwest::StatusCode::ACCEPTED {
        panic!(
            "unexpected status {}: {}",
            resp.status(),
            resp.text().await.unwrap()
        );
    }
    assert_eq!(wal.checkpoint().await.unwrap().pending_count, 1);

    // Строки с ключами разных пулов отклоняются до ACK и не попадают в WAL.
    let resp = client
        .post(&url)
        .header("x-rouse-table", "db.events")
        .header("x-rouse-format", "arrow_ipc")
        .header("x-rouse-row-count", "2")
        .body(encode_tenants(vec![p0_tenants[0], p1_tenant]))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), reqwest::StatusCode::BAD_REQUEST);
    let text = resp.text().await.unwrap();
    assert!(text.contains("смешанные shard-ключи"), "ответ: {text}");
    assert_eq!(wal.checkpoint().await.unwrap().pending_count, 1);

    cancel.cancel();
    servers.shutdown().await;
    wal.shutdown().await.unwrap();
}

#[tokio::test]
async fn fallback_to_default_handles_missing_arrow_column_but_not_corrupt_ipc() {
    let node = MockChNode::start(Duration::from_millis(1), 1).await;
    let make_route = |missing_key| StreamRoute {
        storage: rouse_core::StorageBackend::Disk,
        push_schema: None,
        default_pool: "p_default".into(),
        policy: ShardPolicy::Hash {
            key_columns: vec!["tenant".into()],
            bucket_count: 2,
            bucket_to_pool: BTreeMap::from([(0, "p_default".into()), (1, "p_other".into())]),
            missing_key,
        },
        shards: BTreeMap::new(),
        pools: BTreeMap::from([
            ("p_default".into(), pool_of(&node.url, 1)),
            ("p_other".into(), pool_of("http://127.0.0.1:18125", 1)),
        ]),
        max_outbox_bytes: None,
        max_pending_batches: None,
        schema_validation: false,
        batching: None,
        durability: None,
    };
    let other_schema = Arc::new(Schema::new(vec![
        Field::new("other_id", DataType::Int64, false).with_metadata(
            [(CH_TYPE_METADATA_KEY.to_owned(), "Int64".to_owned())]
                .into_iter()
                .collect(),
        ),
    ]));
    let batch =
        RecordBatch::try_new(other_schema, vec![Arc::new(Int64Array::from(vec![1]))]).unwrap();
    let ipc = encode_arrow_ipc(&batch).unwrap();
    let mut meta = BatchMetadata {
        batch_id: BatchId::new(),
        bundle_hash: BundleHash::ZERO,
        schema_id: SchemaId(1),
        schema_generation: Generation::INITIAL,
        route_generation: Generation::INITIAL,
        stream: "db.events".into(),
        target: RouteTarget::DefaultPool,
        format: PayloadFormat::ArrowIpc,
        compression: Compression::None,
        row_count: 1,
        uncompressed_bytes: ipc.len() as u64,
        created_at_unix_ms: 1,
        pinned_route: None,
    };

    let store_err = Arc::new(SnapshotStore::new(snapshot(
        1,
        make_route(rouse_core::MissingHashKeyPolicy::Error),
    )));
    let router_err = test_router(store_err, 0.0);
    assert!(matches!(
        router_err.resolve_batch(&meta, &ipc),
        Err(rouse_agent::RouterError::Route(
            rouse_core::RouteError::MissingShardKey(_)
        ))
    ));

    let store_fb = Arc::new(SnapshotStore::new(snapshot(
        1,
        make_route(rouse_core::MissingHashKeyPolicy::FallbackToDefault),
    )));
    let router_fb = test_router(store_fb, 0.0);
    let resolved = router_fb.resolve_batch(&meta, &ipc).unwrap();
    assert_eq!(resolved.pool_id, "p_default");
    assert_eq!(resolved.bucket, None);

    meta.format = PayloadFormat::ArrowIpc;
    assert!(matches!(
        router_fb.resolve_batch(&meta, b"\xff\xffnot-arrow"),
        Err(rouse_agent::RouterError::InvalidShardKey { .. })
    ));
    router_err.shutdown();
    router_fb.shutdown();
}

#[tokio::test]
async fn retry_after_reload_uses_pinned_snapshot_generation() {
    let outbox = InMemoryOutbox::new(1 << 30);
    let fail_count = Arc::new(AtomicU64::new(0));
    let attempts_a = Arc::clone(&fail_count);
    let node_a = MockChNode::start_with_hook(Duration::from_millis(2), 1, move || {
        attempts_a.fetch_add(1, Ordering::SeqCst) == 0
    })
    .await;
    let node_b = MockChNode::start(Duration::from_millis(2), 1).await;

    let store = Arc::new(SnapshotStore::default());
    store
        .activate(
            None,
            snapshot(
                1,
                StreamRoute {
                    storage: rouse_core::StorageBackend::Disk,
                    push_schema: None,
                    default_pool: "pa".into(),
                    policy: ShardPolicy::Explicit,
                    shards: BTreeMap::new(),
                    pools: BTreeMap::from([("pa".into(), pool_of(&node_a.url, 1))]),
                    max_outbox_bytes: None,
                    max_pending_batches: None,
                    schema_validation: false,
                    batching: None,
                    durability: None,
                },
            ),
        )
        .unwrap();
    let snap1 = store.load_full();
    let router = test_router(Arc::clone(&store), 0.0);

    let meta = BatchMetadata {
        batch_id: BatchId::new(),
        bundle_hash: snap1.bundle_hash,
        schema_id: SchemaId(1),
        schema_generation: Generation::INITIAL,
        route_generation: snap1.routes.generation,
        stream: "db.events".into(),
        target: RouteTarget::DefaultPool,
        format: PayloadFormat::ArrowIpc,
        compression: Compression::None,
        row_count: 1,
        uncompressed_bytes: 0,
        created_at_unix_ms: 1,
        pinned_route: None,
    };
    outbox
        .append(NewOutboxEntry {
            metadata: meta.clone(),
            payload: sample_ipc(1),
            durability: Durability::Relaxed,
            table_quota: rouse_store::TableQuota::default(),
            #[cfg(feature = "otel")]
            trace_context: None,
            columns: Vec::new(),
            body_kind: rouse_store::BodyKind::default(),
        })
        .await
        .unwrap();

    // Первая попытка получает 503, до повтора активируется новый default pool на node_b.
    tokio::time::sleep(Duration::from_millis(20)).await;
    store
        .activate(
            None,
            snapshot(
                2,
                StreamRoute {
                    storage: rouse_core::StorageBackend::Disk,
                    push_schema: None,
                    default_pool: "pb".into(),
                    policy: ShardPolicy::Explicit,
                    shards: BTreeMap::new(),
                    pools: BTreeMap::from([("pb".into(), pool_of(&node_b.url, 1))]),
                    max_outbox_bytes: None,
                    max_pending_batches: None,
                    schema_validation: false,
                    batching: None,
                    durability: None,
                },
            ),
        )
        .unwrap();
    let pinned = router.resolve_batch(&meta, &sample_ipc(1)).unwrap();
    assert_eq!(pinned.pool_id, "pa");

    let (stats, cancel) = spawn_loop(Arc::new(outbox), Arc::clone(&router));
    for _ in 0..200 {
        if stats.delivered() == 1 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(stats.delivered(), 1);
    assert_eq!(node_a.captured().len(), 2);
    assert!(node_b.captured().is_empty());

    cancel.cancel();
    router.shutdown();
}

#[tokio::test]
async fn seventy_reloads_keep_pinned_batch_when_stream_live_and_removal_drops_it() {
    use rouse_agent::ingress::{IngressCore, IngressMetrics};
    use rouse_store::{WalConfig, WalOutbox};

    let dir = tempfile::tempdir().unwrap();
    let wal = WalOutbox::open(WalConfig {
        dir: dir.path().to_owned(),
        max_wal_bytes: 128 << 20,
        ..WalConfig::default()
    })
    .await
    .unwrap();
    let node_a = MockChNode::start(Duration::from_millis(2), 1).await;
    let node_b = MockChNode::start(Duration::from_millis(2), 1).await;

    let store = Arc::new(SnapshotStore::default());
    store
        .activate(
            None,
            snapshot(
                1,
                StreamRoute {
                    storage: rouse_core::StorageBackend::Disk,
                    push_schema: None,
                    default_pool: "pa".into(),
                    policy: ShardPolicy::Explicit,
                    shards: BTreeMap::new(),
                    pools: BTreeMap::from([("pa".into(), pool_of(&node_a.url, 1))]),
                    max_outbox_bytes: None,
                    max_pending_batches: None,
                    schema_validation: false,
                    batching: None,
                    durability: None,
                },
            ),
        )
        .unwrap();
    let core = IngressCore::new(
        wal.clone(),
        Arc::clone(&store),
        rouse_agent::IngressConfig::default(),
        Arc::new(IngressMetrics::default()),
    );
    let meta = BatchMetadata {
        batch_id: BatchId::new(),
        bundle_hash: BundleHash::ZERO,
        schema_id: SchemaId(1),
        schema_generation: Generation::INITIAL,
        route_generation: Generation::INITIAL,
        stream: "db.events".into(),
        target: RouteTarget::DefaultPool,
        format: PayloadFormat::ArrowIpc,
        compression: Compression::None,
        row_count: 1,
        uncompressed_bytes: 0,
        created_at_unix_ms: 1,
        pinned_route: None,
    };
    core.submit(meta.clone(), sample_ipc(1)).await.unwrap();

    // 69 горячих reload (2..=70): пул переключён на node_b, но поток db.events ЕСТЬ в живом конфиге —
    // принятый ранее кадр обязан доехать по закреплённому pinned_route в исходный пул node_a.
    for generation in 2..=70 {
        let snap = snapshot(
            generation,
            StreamRoute {
                storage: rouse_core::StorageBackend::Disk,
                push_schema: None,
                default_pool: "pb".into(),
                policy: ShardPolicy::Explicit,
                shards: BTreeMap::new(),
                pools: BTreeMap::from([("pb".into(), pool_of(&node_b.url, 1))]),
                max_outbox_bytes: None,
                max_pending_batches: None,
                schema_validation: false,
                batching: None,
                durability: None,
            },
        );
        store.activate(None, snap).unwrap();
    }

    let router = test_router(Arc::clone(&store), 0.0);
    let cancel = CancellationToken::new();
    let loop_ = DeliveryLoop::new_with_router(
        Arc::new(wal.clone()),
        Arc::clone(&router),
        DeliveryConfig {
            max_concurrency: 2,
            compression: Compression::Zstd { level: 3 },
            initial_backoff: Duration::from_millis(10),
            idle_poll_interval: Duration::from_millis(5),
            ..Default::default()
        },
        cancel.clone(),
    )
    .unwrap();
    let stats = loop_.stats();
    let handle = tokio::spawn(loop_.run());

    for _ in 0..200 {
        if stats.delivered() == 1 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(stats.delivered(), 1);
    let inserts_a = node_a.captured();
    assert_eq!(inserts_a.len(), 1);
    assert_eq!(
        inserts_a[0].content_encoding, None,
        "Compression::None пула обязан отключать глобальный Zstd"
    );
    assert!(node_b.captured().is_empty());
    cancel.cancel();
    let _ = tokio::time::timeout(Duration::from_secs(2), handle).await;

    // Второй кадр принят при живом маршруте (пин на текущий пул pb/node_b), затем маршрут удалён
    // из живого конфига (поколение 71, `streams` пуст) — кадр снимается с Outbox без вставки и DLQ.
    let mut second_meta = meta.clone();
    second_meta.batch_id = BatchId::new();
    core.submit(second_meta, sample_ipc(2)).await.unwrap();
    assert_eq!(wal.checkpoint().await.unwrap().pending_count, 1);

    let removed_snap = RuntimeSnapshot {
        generation: Generation(71),
        bundle_hash: BundleHash::ZERO,
        routes: rouse_core::RouteSnapshot {
            generation: Generation(71),
            streams: BTreeMap::new(),
        },
        schemas: SchemaSnapshot {
            generation: Generation(1),
            schemas: BTreeMap::new(),
        },
        transforms: Vec::new(),
        created_at_unix_ms: 0,
    };
    store.activate(None, removed_snap).unwrap();

    let cancel2 = CancellationToken::new();
    let loop2 = DeliveryLoop::new_with_router(
        Arc::new(wal.clone()),
        Arc::clone(&router),
        DeliveryConfig {
            max_concurrency: 2,
            initial_backoff: Duration::from_millis(10),
            idle_poll_interval: Duration::from_millis(5),
            ..Default::default()
        },
        cancel2.clone(),
    )
    .unwrap();
    let handle2 = tokio::spawn(loop2.run());

    for _ in 0..200 {
        if wal.checkpoint().await.unwrap().pending_count == 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(
        wal.checkpoint().await.unwrap().pending_count,
        0,
        "кадр удалённого маршрута должен сняться с Outbox, а не зависнуть"
    );
    assert_eq!(node_a.captured().len(), 1);
    assert!(
        node_b.captured().is_empty(),
        "кадр удалённого потока не должен попасть ни в старый, ни в новый пул"
    );
    assert!(wal.dlq_entries().await.unwrap().is_empty());

    cancel2.cancel();
    let _ = tokio::time::timeout(Duration::from_secs(2), handle2).await;
    router.shutdown();
    wal.shutdown().await.unwrap();
}

#[tokio::test]
async fn wal_reopen_after_process_restart_preserves_admitted_route() {
    use rouse_agent::ingress::{IngressCore, IngressMetrics};
    use rouse_store::{WalConfig, WalOutbox};

    let dir = tempfile::tempdir().unwrap();
    let cfg = WalConfig {
        dir: dir.path().to_owned(),
        max_wal_bytes: 128 << 20,
        ..WalConfig::default()
    };
    let node_a = MockChNode::start(Duration::from_millis(2), 1).await;
    let node_b = MockChNode::start(Duration::from_millis(2), 1).await;

    let wal = WalOutbox::open(cfg.clone()).await.unwrap();
    let store_v1 = Arc::new(SnapshotStore::default());
    store_v1
        .activate(
            None,
            snapshot(
                1,
                StreamRoute {
                    storage: rouse_core::StorageBackend::Disk,
                    push_schema: None,
                    default_pool: "pa".into(),
                    policy: ShardPolicy::Explicit,
                    shards: BTreeMap::new(),
                    pools: BTreeMap::from([("pa".into(), pool_of(&node_a.url, 1))]),
                    max_outbox_bytes: None,
                    max_pending_batches: None,
                    schema_validation: false,
                    batching: None,
                    durability: None,
                },
            ),
        )
        .unwrap();
    let core = IngressCore::new(
        wal.clone(),
        store_v1,
        rouse_agent::IngressConfig::default(),
        Arc::new(IngressMetrics::default()),
    );
    core.submit(
        BatchMetadata {
            batch_id: BatchId::new(),
            bundle_hash: BundleHash::ZERO,
            schema_id: SchemaId(1),
            schema_generation: Generation::INITIAL,
            route_generation: Generation::INITIAL,
            stream: "db.events".into(),
            target: RouteTarget::DefaultPool,
            format: PayloadFormat::ArrowIpc,
            compression: Compression::None,
            row_count: 1,
            uncompressed_bytes: 0,
            created_at_unix_ms: 1,
            pinned_route: None,
        },
        sample_ipc(1),
    )
    .await
    .unwrap();
    wal.shutdown().await.unwrap();
    drop(wal);
    drop(core);

    // «Рестарт процесса»: in-memory история снэпшотов пуста, WAL переоткрыт с диска,
    // активная конфигурация указывает на другой пул.
    let reopened = WalOutbox::open(cfg).await.unwrap();
    let store_v2 = Arc::new(SnapshotStore::default());
    store_v2
        .activate(
            None,
            snapshot(
                2,
                StreamRoute {
                    storage: rouse_core::StorageBackend::Disk,
                    push_schema: None,
                    default_pool: "pb".into(),
                    policy: ShardPolicy::Explicit,
                    shards: BTreeMap::new(),
                    pools: BTreeMap::from([("pb".into(), pool_of(&node_b.url, 1))]),
                    max_outbox_bytes: None,
                    max_pending_batches: None,
                    schema_validation: false,
                    batching: None,
                    durability: None,
                },
            ),
        )
        .unwrap();
    let router = test_router(Arc::clone(&store_v2), 0.0);
    let cancel = CancellationToken::new();
    let loop_ = DeliveryLoop::new_with_router(
        Arc::new(reopened.clone()),
        Arc::clone(&router),
        DeliveryConfig {
            max_concurrency: 4,
            compression: Compression::None,
            initial_backoff: Duration::from_millis(20),
            max_backoff: Duration::from_millis(100),
            idle_poll_interval: Duration::from_millis(5),
            ..Default::default()
        },
        cancel.clone(),
    )
    .unwrap();
    let stats = loop_.stats();
    tokio::spawn(loop_.run());
    for _ in 0..200 {
        if stats.delivered() == 1 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(stats.delivered(), 1);
    assert_eq!(node_a.captured().len(), 1);
    assert!(node_b.captured().is_empty());

    cancel.cancel();
    router.shutdown();
    reopened.shutdown().await.unwrap();
}

#[tokio::test]
async fn evicted_legacy_entry_without_pinned_route_stays_pending_not_dlq() {
    let node_a = MockChNode::start(Duration::from_millis(2), 1).await;
    let node_b = MockChNode::start(Duration::from_millis(2), 1).await;
    let store = Arc::new(SnapshotStore::default());
    store
        .activate(
            None,
            snapshot(
                1,
                StreamRoute {
                    storage: rouse_core::StorageBackend::Disk,
                    push_schema: None,
                    default_pool: "pa".into(),
                    policy: ShardPolicy::Explicit,
                    shards: BTreeMap::new(),
                    pools: BTreeMap::from([("pa".into(), pool_of(&node_a.url, 1))]),
                    max_outbox_bytes: None,
                    max_pending_batches: None,
                    schema_validation: false,
                    batching: None,
                    durability: None,
                },
            ),
        )
        .unwrap();
    let snap1 = store.load_full();
    let outbox = Arc::new(InMemoryOutbox::new(1 << 30));
    outbox
        .append(NewOutboxEntry {
            metadata: BatchMetadata {
                batch_id: BatchId::new(),
                bundle_hash: snap1.bundle_hash,
                schema_id: SchemaId(1),
                schema_generation: Generation::INITIAL,
                route_generation: snap1.routes.generation,
                stream: "db.events".into(),
                target: RouteTarget::DefaultPool,
                format: PayloadFormat::ArrowIpc,
                compression: Compression::None,
                row_count: 1,
                uncompressed_bytes: 0,
                created_at_unix_ms: 1,
                pinned_route: None,
            },
            payload: sample_ipc(1),
            durability: Durability::Relaxed,
            table_quota: rouse_store::TableQuota::default(),
            #[cfg(feature = "otel")]
            trace_context: None,
            columns: Vec::new(),
            body_kind: rouse_store::BodyKind::default(),
        })
        .await
        .unwrap();

    for generation in 2..=71 {
        store
            .activate(
                None,
                snapshot(
                    generation,
                    StreamRoute {
                        storage: rouse_core::StorageBackend::Disk,
                        push_schema: None,
                        default_pool: "pb".into(),
                        policy: ShardPolicy::Explicit,
                        shards: BTreeMap::new(),
                        pools: BTreeMap::from([("pb".into(), pool_of(&node_b.url, 1))]),
                        max_outbox_bytes: None,
                        max_pending_batches: None,
                        schema_validation: false,
                        batching: None,
                        durability: None,
                    },
                ),
            )
            .unwrap();
    }
    let router = test_router(Arc::clone(&store), 0.0);
    let (stats, cancel) = spawn_loop(Arc::clone(&outbox), Arc::clone(&router));
    tokio::time::sleep(Duration::from_millis(80)).await;
    assert_eq!(stats.delivered(), 0);
    assert_eq!(stats.dlq(), 0);
    assert!(node_a.captured().is_empty());
    assert!(node_b.captured().is_empty());
    assert_eq!(outbox.checkpoint().await.unwrap().pending_count, 1);

    cancel.cancel();
    router.shutdown();
}
