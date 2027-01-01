//! Проверка URL-параметра `input_format_values_interpret_expressions` для `FORMAT Values`:
//! билдер/прямой HTTP, HTTP ingress → WAL (reopen) → CH, 400 на невалидных значениях,
//! изоляция coalesce-групп, стрим `tcp-meow` через `EdgeEgress` (включая retry `into_retry`)
//! и opt-in проверка на живом ClickHouse.

#![cfg(feature = "clickhouse")]

use std::collections::BTreeMap;
use std::convert::Infallible;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::{Bytes, BytesMut};
use http_body_util::{BodyExt, Full};
use hyper::header::CONTENT_LENGTH;
use hyper::{Method, Request, Response};
use hyper_util::rt::TokioIo;
use rouse_agent::ch_http::{ClickHouseHttpConfig, ClickHouseHttpEgress};
use rouse_agent::delivery::{DeliveryConfig, DeliveryLoop};
use rouse_agent::edge::{EdgeEgress, EdgeEgressConfig, EdgeTransportPreference};
use rouse_agent::ingress::{IngressMetrics, IngressServers};
use rouse_agent::{
    AgentConfig, BatchingConfig, Egress, EgressBatch, EgressTarget, IngressConfig, InsertFormat,
};
use rouse_core::{
    BatchId, BatchMetadata, BundleHash, Compression, CreditGrant, DeliveryAck, Generation,
    PayloadFormat, PoolConfig, ReplicaConfig, RouteTarget, RuntimeSnapshot, SchemaSnapshot,
    ShardPolicy, SnapshotStore, StreamRoute,
};
use rouse_proto::meow::{MAGIC, MeowFrame};
use rouse_store::{BodyKind, Outbox, OutboxCursor, ReadLimits, WalConfig, WalOutbox};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio_util::sync::CancellationToken;

const PARAM: &str = "input_format_values_interpret_expressions";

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

fn snapshot() -> Arc<SnapshotStore> {
    let route = StreamRoute {
        storage: rouse_core::StorageBackend::Disk,
        push_schema: None,
        default_pool: "default".to_owned(),
        policy: ShardPolicy::Explicit,
        shards: BTreeMap::new(),
        pools: [("default".to_owned(), pool())].into_iter().collect(),
        max_outbox_bytes: None,
        max_pending_batches: None,
        schema_validation: false,
        batching: None,
        durability: None,
    };
    let mut streams = BTreeMap::new();
    streams.insert("db.events".to_owned(), route);
    let snap = RuntimeSnapshot {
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
        created_at_unix_ms: 1,
    };
    let store = SnapshotStore::default();
    store.activate(None, snap).unwrap();
    Arc::new(store)
}

fn agent_config(http_addr: SocketAddr, outbox_dir: &std::path::Path) -> AgentConfig {
    AgentConfig {
        clickhouse: Default::default(),
        batching: BatchingConfig::default(),
        memory_store: rouse_agent::MemoryStoreConfig::default(),
        schema_registries: BTreeMap::new(),
        generation: 1,
        listen_http: http_addr,
        outbox_dir: outbox_dir.to_owned(),
        max_outbox_bytes: 64 << 20,
        ingress: IngressConfig {
            listen_grpc: None,
            ..IngressConfig::default()
        },
        routes: BTreeMap::new(),
        schemas: BTreeMap::new(),
        transforms: Vec::new(),
        control: None,
        kafka_pull: Vec::new(),
        p2p: None,
        otel: None,
        config_source: Default::default(),
    }
}

fn delivery_config() -> DeliveryConfig {
    DeliveryConfig {
        compression: Compression::None,
        initial_backoff: Duration::from_millis(40),
        max_backoff: Duration::from_millis(200),
        idle_poll_interval: Duration::from_millis(20),
        ..DeliveryConfig::default()
    }
}

async fn open_wal(dir: &std::path::Path) -> WalOutbox {
    let wal = WalOutbox::open(WalConfig::new(dir, 64 << 20))
        .await
        .unwrap();
    wal.recover().await.unwrap();
    wal
}

async fn start_ingress(
    dir: &std::path::Path,
    wal: WalOutbox,
) -> (SocketAddr, IngressServers, CancellationToken) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let cancel = CancellationToken::new();
    let servers = IngressServers::start(
        listener,
        &agent_config(addr, dir),
        snapshot(),
        wal,
        Arc::new(IngressMetrics::default()),
        cancel.child_token(),
    )
    .await
    .unwrap();
    (addr, servers, cancel)
}

fn http_client() -> reqwest::Client {
    reqwest::Client::builder()
        .timeout(Duration::from_secs(5))
        .build()
        .unwrap()
}

async fn push_values(
    client: &reqwest::Client,
    addr: SocketAddr,
    path_and_query: &str,
    body: &str,
) -> (u16, String) {
    let resp = client
        .post(format!("http://{addr}{path_and_query}"))
        .header("x-rouse-table", "db.events")
        .header("x-rouse-format", "values")
        .header("content-type", "application/octet-stream")
        .body(body.to_owned())
        .send()
        .await
        .unwrap();
    let status = resp.status().as_u16();
    let text = resp.text().await.unwrap();
    (status, text)
}

fn decode_component(raw: &str) -> String {
    let bytes = raw.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%'
            && i + 2 < bytes.len()
            && let Ok(hex) = u8::from_str_radix(&raw[i + 1..i + 3], 16)
        {
            out.push(hex);
            i += 3;
            continue;
        }
        out.push(if bytes[i] == b'+' { b' ' } else { bytes[i] });
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn parse_qs(query: &str) -> Vec<(String, String)> {
    query
        .split('&')
        .filter(|s| !s.is_empty())
        .map(|pair| {
            let (k, v) = pair.split_once('=').unwrap_or((pair, ""));
            (decode_component(k), decode_component(v))
        })
        .collect()
}

#[derive(Debug, Clone)]
struct CapturedChPost {
    params: Vec<(String, String)>,
    sql: String,
    body: String,
}

impl CapturedChPost {
    fn param_values(&self, key: &str) -> Vec<&str> {
        self.params
            .iter()
            .filter(|(k, _)| k == key)
            .map(|(_, v)| v.as_str())
            .collect()
    }
}

struct MockCh {
    url: String,
    posts: Arc<Mutex<Vec<CapturedChPost>>>,
    cancel: CancellationToken,
    handle: tokio::task::JoinHandle<()>,
}

impl Drop for MockCh {
    fn drop(&mut self) {
        self.cancel.cancel();
        self.handle.abort();
    }
}

impl MockCh {
    async fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let posts: Arc<Mutex<Vec<CapturedChPost>>> = Arc::new(Mutex::new(Vec::new()));
        let cancel = CancellationToken::new();
        let child = cancel.child_token();
        let reqs = Arc::clone(&posts);
        let handle = tokio::spawn(async move {
            loop {
                let accepted = tokio::select! {
                    _ = child.cancelled() => break,
                    r = listener.accept() => r,
                };
                let Ok((stream, _)) = accepted else { break };
                let reqs = Arc::clone(&reqs);
                tokio::spawn(async move {
                    let svc = hyper::service::service_fn(
                        move |req: Request<hyper::body::Incoming>| {
                            let reqs = Arc::clone(&reqs);
                            async move {
                                let (parts, body) = req.into_parts();
                                if parts.method != Method::POST {
                                    return Ok::<_, Infallible>(
                                        Response::builder()
                                            .status(404)
                                            .header(CONTENT_LENGTH, 0)
                                            .body(Full::new(Bytes::new()))
                                            .unwrap(),
                                    );
                                }
                                // Дочитываем тело полностью до ответа, чтобы избежать TCP RST в reqwest.
                                let body = body.collect().await.unwrap().to_bytes();
                                let params = parse_qs(parts.uri.query().unwrap_or(""));
                                let sql = params
                                    .iter()
                                    .find(|(k, _)| k == "query")
                                    .map(|(_, v)| v.clone())
                                    .unwrap_or_default();
                                let post = CapturedChPost {
                                    params,
                                    sql,
                                    body: String::from_utf8_lossy(&body).into_owned(),
                                };
                                let written = count_tuples(&post.body);
                                reqs.lock().unwrap().push(post);
                                let summary = format!(
                                    "{{\"read_rows\":\"0\",\"read_bytes\":\"0\",\"written_rows\":\"{written}\",\"written_bytes\":\"0\",\"elapsed_ns\":\"1\"}}"
                                );
                                Ok(Response::builder()
                                    .status(200)
                                    .header(CONTENT_LENGTH, 0)
                                    .header("X-ClickHouse-Summary", summary)
                                    .body(Full::new(Bytes::new()))
                                    .unwrap())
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
            posts,
            cancel,
            handle,
        }
    }

    fn snapshot(&self) -> Vec<CapturedChPost> {
        self.posts.lock().unwrap().clone()
    }
}

fn count_tuples(body: &str) -> u64 {
    body.bytes().filter(|b| *b == b'(').count() as u64
}

async fn wait_until<F>(label: &str, cond: F)
where
    F: Fn() -> bool,
{
    tokio::time::timeout(Duration::from_secs(10), async {
        while !cond() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("таймаут ожидания: {label}"));
}

fn assert_values_param(post: &CapturedChPost, expected: &str) {
    assert!(
        post.sql.contains("FORMAT Values"),
        "ожидался FORMAT Values в SQL: {}",
        post.sql
    );
    assert!(
        !post.sql.contains(PARAM),
        "параметр не должен попадать в SQL SETTINGS: {}",
        post.sql
    );
    let vals = post.param_values(PARAM);
    assert_eq!(vals, vec![expected], "URL params: {:?}", post.params);
}

#[tokio::test]
async fn http_ingress_400_wal_reopen_and_direct_http_delivery() {
    let dir = tempfile::tempdir().unwrap();
    let wal = open_wal(dir.path()).await;
    let (addr, servers, cancel) = start_ingress(dir.path(), wal.clone()).await;
    let client = http_client();

    // 1. Невалидные значения и конфликты → синхронный 400 ДО записи в WAL.
    let invalid = [
        format!("{PARAM}=2"),
        format!("{PARAM}=abc"),
        format!("{PARAM}=true"),
        format!("{PARAM}="),
        PARAM.to_owned(),
        format!("{PARAM}=0&{PARAM}=1"),
        format!("{PARAM}=1&{PARAM}=0"),
    ];
    for path in ["/v1/batches", "/write"] {
        for qs in &invalid {
            let (st, text) =
                push_values(&client, addr, &format!("{path}?{qs}"), "(99,'bad')").await;
            assert_eq!(st, 400, "ожидался 400 для {path}?{qs}: {text}");
            assert!(
                text.contains(PARAM),
                "текст ошибки должен называть параметр: {text}"
            );
        }
    }
    let cp = wal.checkpoint().await.unwrap();
    assert_eq!(
        cp.pending_count, 0,
        "после 400 в outbox ничего не записалось"
    );

    // 2. Валидные пуши (дефолт, =1, =0, повтор =1 на /write) → 202.
    for (pq, body) in [
        ("/v1/batches".to_owned(), "(1,'dflt')"),
        (format!("/v1/batches?{PARAM}=1"), "(2,'ovr1')"),
        (format!("/v1/batches?{PARAM}=0"), "(3,'exp0')"),
        (format!("/write?{PARAM}=1&{PARAM}=1"), "(4,'rep1')"),
        (format!("/v1/batches?{PARAM}=0&{PARAM}=0"), "(5,'rep0')"),
    ] {
        let (st, text) = push_values(&client, addr, &pq, body).await;
        assert_eq!(st, 202, "{pq}: {text}");
    }
    assert_eq!(wal.checkpoint().await.unwrap().pending_count, 5);

    // 3. Graceful shutdown ingress и WAL, освобождение flock и полный reopen WAL с диска.
    cancel.cancel();
    servers.shutdown().await;
    wal.shutdown().await.unwrap();
    drop(wal);

    let reopened = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            match WalOutbox::open(WalConfig::new(dir.path(), 64 << 20)).await {
                Ok(w) => break w,
                Err(_) => tokio::time::sleep(Duration::from_millis(50)).await,
            }
        }
    })
    .await
    .expect("WAL должен освободить flock после drop");
    reopened.recover().await.unwrap();
    let entries = reopened
        .read(
            OutboxCursor::default(),
            ReadLimits {
                max_entries: 100,
                max_bytes: 64 << 20,
            },
        )
        .await
        .unwrap();
    assert_eq!(entries.len(), 5);
    let mut expected_kind: BTreeMap<String, BodyKind> = BTreeMap::new();
    for e in &entries {
        expected_kind.insert(
            String::from_utf8_lossy(&e.payload).into_owned(),
            e.body_kind,
        );
    }
    assert_eq!(expected_kind["(1,'dflt')"], BodyKind::ValuesTuples);
    assert_eq!(expected_kind["(2,'ovr1')"], BodyKind::ValuesTuplesInterpret);
    assert_eq!(expected_kind["(3,'exp0')"], BodyKind::ValuesTuples);
    assert_eq!(expected_kind["(4,'rep1')"], BodyKind::ValuesTuplesInterpret);
    assert_eq!(expected_kind["(5,'rep0')"], BodyKind::ValuesTuples);

    // 4. Доставка прочитанных из WAL после reopen записей на прямой HTTP в mock CH.
    let ch = MockCh::start().await;
    let egress = Arc::new(
        ClickHouseHttpEgress::new(ClickHouseHttpConfig::new(&ch.url, "default", "")).unwrap(),
    );
    let d_cancel = CancellationToken::new();
    let dloop = DeliveryLoop::new(
        Arc::new(reopened),
        egress,
        delivery_config(),
        d_cancel.clone(),
    )
    .unwrap()
    .with_coalesce(BatchingConfig {
        enabled: false,
        ..BatchingConfig::default()
    });
    let stats = dloop.stats();
    let h = tokio::spawn(dloop.run());
    wait_until("5 POST в CH после reopen WAL", || {
        stats.delivered() == 5
    })
    .await;
    d_cancel.cancel();
    let _ = h.await;

    let posts = ch.snapshot();
    assert_eq!(posts.len(), 5, "ожидались 5 отдельных INSERT: {posts:?}");
    for p in &posts {
        let expected = if p.body.contains("'ovr1'") || p.body.contains("'rep1'") {
            "1"
        } else {
            assert!(
                p.body.contains("'dflt'") || p.body.contains("'exp0'") || p.body.contains("'rep0'"),
                "неожиданное тело: {}",
                p.body
            );
            "0"
        };
        assert_values_param(p, expected);
    }
}

#[tokio::test]
async fn coalesce_separates_values_0_and_1_and_skips_non_values() {
    let dir = tempfile::tempdir().unwrap();
    let wal = open_wal(dir.path()).await;
    let (addr, servers, cancel) = start_ingress(dir.path(), wal.clone()).await;
    let ch = MockCh::start().await;
    let client = http_client();
    let egress = Arc::new(
        ClickHouseHttpEgress::new(ClickHouseHttpConfig::new(&ch.url, "default", "")).unwrap(),
    );
    let d_cancel = CancellationToken::new();
    let dloop = DeliveryLoop::new(
        Arc::new(wal.clone()),
        egress,
        delivery_config(),
        d_cancel.clone(),
    )
    .unwrap()
    .with_coalesce(BatchingConfig {
        enabled: true,
        max_rows: 10_000,
        max_bytes: 64 << 20,
        max_wait_ms: 800,
        ..BatchingConfig::default()
    });
    let stats = dloop.stats();
    let h = tokio::spawn(dloop.run());

    // Группа A с =1 и группа B с дефолтом попадают в одно окно склейки (800 мс).
    for (qs, body) in [
        (format!("?{PARAM}=1"), "(10,'A1')"),
        (format!("?{PARAM}=1"), "(11,'A2')"),
        (format!("?{PARAM}=1"), "(12,'A3')"),
        (String::new(), "(20,'B1')"),
        (String::new(), "(21,'B2')"),
        (String::new(), "(22,'B3')"),
        // Не-Values пуш с клиентским =1: параметр в CH не пробрасывается.
        (format!("?{PARAM}=1"), "(1,2,3,4)"),
    ] {
        if body == "(1,2,3,4)" {
            let resp = client
                .post(format!("http://{addr}/v1/batches{qs}"))
                .header("x-rouse-table", "db.events")
                .header("x-rouse-format", "row_binary")
                .body(body.to_owned())
                .send()
                .await
                .unwrap();
            assert_eq!(resp.status().as_u16(), 202);
        } else {
            let (st, text) = push_values(&client, addr, &format!("/v1/batches{qs}"), body).await;
            assert_eq!(st, 202, "{text}");
        }
    }

    wait_until("доставка 7 кадров", || stats.delivered() == 7).await;
    assert_eq!(wal.checkpoint().await.unwrap().pending_count, 0);
    d_cancel.cancel();
    let _ = h.await;
    cancel.cancel();
    servers.shutdown().await;

    let posts = ch.snapshot();
    let values_posts: Vec<_> = posts
        .iter()
        .filter(|p| p.sql.contains("FORMAT Values"))
        .collect();
    let rb_posts: Vec<_> = posts
        .iter()
        .filter(|p| p.sql.contains("FORMAT RowBinary"))
        .collect();
    assert_eq!(rb_posts.len(), 1, "один RowBinary INSERT: {posts:?}");
    assert!(rb_posts[0].param_values(PARAM).is_empty());

    // Кадры 0 и 1 образовали две раздельные склеенные группы (каждая склеена в один INSERT).
    assert_eq!(
        values_posts.len(),
        2,
        "0 и 1 не должны склеиваться вместе: {values_posts:?}"
    );
    let mut saw_a = false;
    let mut saw_b = false;
    for p in values_posts {
        assert_values_param(p, if p.body.contains("'A") { "1" } else { "0" });
        if p.body.contains("'A1'") {
            assert!(!p.body.contains("'B"), "смешение групп: {}", p.body);
            assert!(p.body.contains("'A2'") && p.body.contains("'A3'"));
            saw_a = true;
        } else if p.body.contains("'B1'") {
            assert!(!p.body.contains("'A"), "смешение групп: {}", p.body);
            assert!(p.body.contains("'B2'") && p.body.contains("'B3'"));
            saw_b = true;
        } else {
            panic!("неизвестная группа Values: {}", p.body);
        }
    }
    assert!(saw_a && saw_b);
}

fn caps_json(meow_addr: &str) -> Vec<u8> {
    serde_json::to_vec(&serde_json::json!({
        "product": "rouse-edge",
        "stream_versions": [1],
        "transports": ["tcp-meow"],
        "max_batch_bytes": 33_554_432u64,
        "max_in_flight_batches": 64,
        "max_in_flight_bytes": 268_435_456u64,
        "features": { "meow_addr": meow_addr }
    }))
    .unwrap()
}

type SeenMeowFrames = Arc<Mutex<Vec<(String, Vec<(String, String)>)>>>;

struct EdgeMeowSim {
    origin: String,
    meow_frames: SeenMeowFrames,
    cancel: CancellationToken,
    tasks: Vec<tokio::task::JoinHandle<()>>,
}

impl Drop for EdgeMeowSim {
    fn drop(&mut self) {
        self.cancel.cancel();
        for t in &self.tasks {
            t.abort();
        }
    }
}

/// Поднимает discovery HTTP (`/.well-known/rouse-edge`) и Meow TCP сервер, который
/// на первом соединении намеренно рвёт TCP без ACK после первого Batch (проверка `into_retry`),
/// а на следующих соединениях пересылает кадр реальным HTTP POST в mock CH, применяя те же
/// правила фильтрации `query_params`, что `build_stream_url_params` в `rouse-edge/src/upstream.rs`,
/// и отвечает агенту `MeowFrame::Ack` при успехе CH.
async fn start_edge_meow_sim(ch_url: &str) -> EdgeMeowSim {
    let meow_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let meow_addr = meow_listener.local_addr().unwrap().to_string();

    let http_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let http_addr = http_listener.local_addr().unwrap();
    let disc_body = Arc::new(caps_json(&meow_addr));
    let cancel = CancellationToken::new();

    let disc_child = cancel.child_token();
    let disc_task = tokio::spawn(async move {
        loop {
            let accepted = tokio::select! {
                _ = disc_child.cancelled() => break,
                r = http_listener.accept() => r,
            };
            let Ok((stream, _)) = accepted else { break };
            let disc_body = Arc::clone(&disc_body);
            tokio::spawn(async move {
                let svc = hyper::service::service_fn(move |req: Request<hyper::body::Incoming>| {
                    let body = Arc::clone(&disc_body);
                    async move {
                        let path = req.uri().path().to_owned();
                        if path == "/.well-known/rouse-edge" {
                            Ok::<_, Infallible>(
                                Response::builder()
                                    .status(200)
                                    .header("content-type", "application/json")
                                    .header(CONTENT_LENGTH, body.len())
                                    .body(Full::new(Bytes::from((*body).clone())))
                                    .unwrap(),
                            )
                        } else {
                            Ok(Response::builder()
                                .status(404)
                                .header(CONTENT_LENGTH, 0)
                                .body(Full::new(Bytes::new()))
                                .unwrap())
                        }
                    }
                });
                let _ = hyper::server::conn::http1::Builder::new()
                    .serve_connection(TokioIo::new(stream), svc)
                    .await;
            });
        }
    });

    let meow_frames: SeenMeowFrames = Arc::new(Mutex::new(Vec::new()));
    let conn_counter = Arc::new(AtomicUsize::new(0));
    let fwd_counter = Arc::new(AtomicUsize::new(0));
    let meow_frames_srv = Arc::clone(&meow_frames);
    let ch_url_owned = ch_url.to_owned();
    let meow_child = cancel.child_token();

    let meow_task = tokio::spawn(async move {
        loop {
            let accepted = tokio::select! {
                _ = meow_child.cancelled() => break,
                r = meow_listener.accept() => r,
            };
            let Ok((stream, _)) = accepted else { break };
            let conn_idx = conn_counter.fetch_add(1, Ordering::SeqCst);
            let meow_frames = Arc::clone(&meow_frames_srv);
            let ch_url = ch_url_owned.clone();
            let fwd_counter = Arc::clone(&fwd_counter);
            tokio::spawn(run_meow_conn(
                stream,
                conn_idx,
                meow_frames,
                ch_url,
                fwd_counter,
            ));
        }
    });

    EdgeMeowSim {
        origin: format!("http://{http_addr}"),
        meow_frames,
        cancel,
        tasks: vec![disc_task, meow_task],
    }
}

async fn run_meow_conn(
    stream: TcpStream,
    conn_idx: usize,
    meow_frames: SeenMeowFrames,
    ch_url: String,
    fwd_counter: Arc<AtomicUsize>,
) {
    let mut stream = stream;
    let mut magic = [0u8; 4];
    if stream.read_exact(&mut magic).await.is_err() || magic != MAGIC {
        return;
    }
    let (out_tx, mut out_rx) = tokio::sync::mpsc::channel::<MeowFrame>(64);
    let (mut rd, mut wr) = stream.into_split();
    let writer = tokio::spawn(async move {
        let mut buf = BytesMut::with_capacity(4096);
        let mut scratch = Vec::with_capacity(256);
        while let Some(frame) = out_rx.recv().await {
            if frame.encode_with_scratch(&mut buf, &mut scratch).is_err() {
                break;
            }
            if wr.write_all(&buf).await.is_err() {
                break;
            }
            buf.clear();
        }
        let _ = wr.shutdown().await;
    });

    if out_tx
        .send(MeowFrame::Grant(CreditGrant {
            max_in_flight_batches: 64,
            max_in_flight_bytes: 64 << 20,
            sequence: 1,
        }))
        .await
        .is_err()
    {
        writer.abort();
        return;
    }

    let http = reqwest::Client::builder()
        .timeout(Duration::from_secs(5))
        .build()
        .unwrap();
    let mut buf = BytesMut::with_capacity(8192);
    let mut tmp = [0u8; 8192];
    loop {
        let n = match tokio::time::timeout(Duration::from_secs(10), rd.read(&mut tmp)).await {
            Ok(Ok(0)) | Err(_) | Ok(Err(_)) => break,
            Ok(Ok(n)) => n,
        };
        buf.extend_from_slice(&tmp[..n]);
        loop {
            let Ok(Some((frame, used))) = MeowFrame::decode(&buf, 16 << 20) else {
                break;
            };
            let _ = buf.split_to(used);
            let MeowFrame::Batch {
                sequence,
                metadata,
                payload,
                sql_query,
                query_params,
            } = frame
            else {
                continue;
            };
            meow_frames
                .lock()
                .unwrap()
                .push((sql_query.clone(), query_params.clone()));

            if conn_idx == 0 {
                // Первое соединение: рвём TCP без ACK, не отправляя в CH. Агент обязан
                // вернуть кадр через `into_retry` и повторить его в новой сессии.
                writer.abort();
                return;
            }

            // Правила `build_stream_url_params` в rouse-edge: выкидываем только системные ключи.
            let mut merged: Vec<(String, String)> = query_params
                .into_iter()
                .filter(|(key, _)| {
                    !matches!(
                        key.as_str(),
                        "query" | "wait_end_of_query" | "async_insert" | "query_id" | "log_comment"
                    )
                })
                .collect();
            merged.push(("query".to_owned(), sql_query));
            merged.push(("wait_end_of_query".to_owned(), "1".to_owned()));
            merged.push(("async_insert".to_owned(), "0".to_owned()));
            let fwd_id = fwd_counter.fetch_add(1, Ordering::SeqCst);
            merged.push(("query_id".to_owned(), format!("rouse-edge-sim-{fwd_id}")));

            let resp = http
                .post(format!("{ch_url}/"))
                .query(&merged)
                .body(payload)
                .send()
                .await;
            match resp {
                Ok(r) if r.status().is_success() => {
                    let ack = DeliveryAck::delivered(metadata.batch_id, metadata.row_count);
                    if out_tx.send(MeowFrame::Ack { sequence, ack }).await.is_err() {
                        writer.abort();
                        return;
                    }
                }
                Ok(r) => {
                    let status = r.status().as_u16();
                    let mut ack = DeliveryAck::delivered(metadata.batch_id, 0);
                    ack.status = rouse_core::AckStatus::Permanent;
                    ack.http_status = Some(status);
                    let _ = out_tx.send(MeowFrame::Ack { sequence, ack }).await;
                }
                Err(_) => {
                    writer.abort();
                    return;
                }
            }
        }
    }
    writer.abort();
}

#[tokio::test]
async fn stream_edge_meow_values_param_and_retry_preserved() {
    let ch = MockCh::start().await;
    let edge_sim = start_edge_meow_sim(&ch.url).await;

    let mut cfg = EdgeEgressConfig::new(&edge_sim.origin);
    cfg.transport = EdgeTransportPreference::Meow;
    cfg.connect_timeout = Duration::from_millis(800);
    cfg.discovery_timeout = Duration::from_millis(800);
    cfg.reconnect_min = Duration::from_millis(20);
    cfg.reconnect_max = Duration::from_millis(100);
    cfg.fallback = None; // HTTP fallback запрещён: проверяем именно стрим.
    let edge = EdgeEgress::new(cfg).unwrap();

    let meta = |fmt: PayloadFormat, stream: &str| BatchMetadata {
        batch_id: BatchId::new(),
        bundle_hash: BundleHash::ZERO,
        schema_id: rouse_core::SchemaId(1),
        schema_generation: Generation::INITIAL,
        route_generation: Generation::INITIAL,
        stream: stream.to_owned(),
        target: RouteTarget::DefaultPool,
        format: fmt,
        compression: Compression::None,
        row_count: 1,
        uncompressed_bytes: 12,
        created_at_unix_ms: 1,
        pinned_route: None,
    };

    let default_batch = EgressBatch::new(
        meta(PayloadFormat::RawBytes, "db.t_default"),
        Bytes::from_static(b"(101,'S_def')"),
        0,
        EgressTarget::RouseEdge,
    )
    .with_insert_format(InsertFormat::Values);

    let override_batch = EgressBatch::new(
        meta(PayloadFormat::RawBytes, "db.t_ovr"),
        Bytes::from_static(b"(102,'S_ovr')"),
        0,
        EgressTarget::RouseEdge,
    )
    .with_insert_format(InsertFormat::Values)
    .with_values_interpret_expressions(true);

    // Первый батч уходит на conn_idx=0 и рвётся без ACK → гарантированный `into_retry` и повтор.
    let r1 = edge.send(override_batch).await;
    assert!(
        r1.is_ok(),
        "override батч должен доставиться после retry: {r1:?}"
    );
    let r2 = edge.send(default_batch).await;
    assert!(r2.is_ok(), "default батч должен доставиться: {r2:?}");

    edge.shutdown().await;

    // Первое соединение реально видело кадр `FORMAT Values` с нужным `query_params` до обрыва.
    {
        let seen = edge_sim.meow_frames.lock().unwrap();
        assert!(
            seen.len() >= 2,
            "Meow кадры (первый до обрыва + retry) должны быть получены: {seen:?}"
        );
        assert!(
            seen.iter()
                .any(|(sql, params)| sql.ends_with("FORMAT Values")
                    && params.iter().filter(|(k, _)| k == PARAM).count() == 1
                    && params.iter().any(|(k, v)| k == PARAM && v == "1")),
            "первичный Meow Batch до retry потерял параметр: {seen:?}"
        );
    }

    let posts = ch.snapshot();
    assert_eq!(
        posts.len(),
        2,
        "на conn 0 до CH не ходили, только 2 успешных POST после retry: {posts:?}"
    );
    for p in &posts {
        assert!(
            p.sql.starts_with("INSERT INTO ") && p.sql.ends_with("FORMAT Values"),
            "SQL от Edge: {}",
            p.sql
        );
        // query_id выставил Edge-совместимый форвардер (в тесте имитирует префикс Edge).
        let qids = p.param_values("query_id");
        assert_eq!(qids.len(), 1);
        assert!(qids[0].starts_with("rouse-edge-"), "{qids:?}");
        if p.body.contains("'S_ovr'") {
            assert_values_param(p, "1");
        } else if p.body.contains("'S_def'") {
            assert_values_param(p, "0");
        } else {
            panic!("неожиданное тело стрим POST: {}", p.body);
        }
    }
}

struct SharedEdge(Arc<EdgeEgress>);

impl Egress for SharedEdge {
    async fn send(&self, mut batch: EgressBatch) -> Result<DeliveryAck, rouse_agent::EgressError> {
        // В продукте `batch.target = RouseEdge` выставляет маршрутизатор/AutoEgress перед выбором Edge.
        batch.target = EgressTarget::RouseEdge;
        self.0.send(batch).await
    }
}

#[tokio::test]
async fn delivery_loop_ingress_to_edge_meow_values_param() {
    let dir = tempfile::tempdir().unwrap();
    let wal = open_wal(dir.path()).await;
    let (addr, servers, cancel) = start_ingress(dir.path(), wal.clone()).await;
    let ch = MockCh::start().await;
    let edge_sim = start_edge_meow_sim(&ch.url).await;

    let mut cfg = EdgeEgressConfig::new(&edge_sim.origin);
    cfg.transport = EdgeTransportPreference::Meow;
    cfg.connect_timeout = Duration::from_millis(800);
    cfg.discovery_timeout = Duration::from_millis(800);
    cfg.reconnect_min = Duration::from_millis(20);
    cfg.reconnect_max = Duration::from_millis(100);
    cfg.fallback = None;
    let edge = EdgeEgress::new(cfg).unwrap();

    let d_cancel = CancellationToken::new();
    let dloop = DeliveryLoop::new(
        Arc::new(wal.clone()),
        Arc::new(SharedEdge(Arc::clone(&edge))),
        delivery_config(),
        d_cancel.clone(),
    )
    .unwrap()
    .with_coalesce(BatchingConfig {
        enabled: true,
        max_wait_ms: 60,
        ..BatchingConfig::default()
    });
    let stats = dloop.stats();
    let h = tokio::spawn(dloop.run());

    let client = http_client();
    for (qs, body) in [
        (format!("?{PARAM}=1"), "(301,'L_ovr')"),
        (String::new(), "(302,'L_def')"),
    ] {
        let (st, text) = push_values(&client, addr, &format!("/v1/batches{qs}"), body).await;
        assert_eq!(st, 202, "{text}");
    }

    wait_until(
        "2 кадра доставлены через Meow стрим",
        || stats.delivered() == 2,
    )
    .await;
    assert_eq!(wal.checkpoint().await.unwrap().pending_count, 0);
    d_cancel.cancel();
    let _ = h.await;
    cancel.cancel();
    servers.shutdown().await;
    edge.shutdown().await;

    let posts = ch.snapshot();
    let values_posts: Vec<_> = posts
        .iter()
        .filter(|p| p.sql.contains("FORMAT Values"))
        .collect();
    assert_eq!(
        values_posts.len(),
        2,
        "два отдельных INSERT FORMAT Values через стрим: {posts:?}"
    );
    let mut saw_ovr = false;
    let mut saw_def = false;
    for p in values_posts {
        if p.body.contains("'L_ovr'") {
            assert_values_param(p, "1");
            saw_ovr = true;
        } else if p.body.contains("'L_def'") {
            assert_values_param(p, "0");
            saw_def = true;
        } else {
            panic!("неожиданное тело: {}", p.body);
        }
    }
    assert!(saw_ovr && saw_def);
}

#[tokio::test]
async fn live_clickhouse_url_param_values_interpret() {
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(10))
        .build()
        .unwrap();
    let base = "http://127.0.0.1:8123";
    let ping = tokio::time::timeout(
        Duration::from_millis(300),
        client.get(format!("{base}/ping")).send(),
    )
    .await;
    match ping {
        Ok(Ok(r)) if r.status().is_success() => {}
        _ => {
            eprintln!("live ClickHouse на 127.0.0.1:8123 недоступен за 300 мс — пропуск");
            return;
        }
    }

    let suffix = &BatchId::new().dedup_token()[..16];
    let table = format!("default.rouse_vie_{suffix}");

    let run = async {
        let r = client
            .post(base)
            .body(format!(
                "CREATE TABLE {table} (a String) ENGINE = MergeTree ORDER BY a"
            ))
            .send()
            .await?;
        let st = r.status();
        let txt = r.text().await?;
        anyhow::ensure!(st.is_success(), "CREATE TABLE failed: {txt}");

        let sql = format!("INSERT INTO {table} (a) FORMAT Values");

        // 1. Литерал принимается с URL-параметром =0.
        let r = client
            .post(base)
            .query(&[("query", sql.as_str()), (PARAM, "0")])
            .body("('plain')")
            .send()
            .await?;
        let st = r.status();
        let txt = r.text().await?;
        anyhow::ensure!(st.is_success(), "literal insert =0 failed ({st}): {txt}");

        // 2. SQL-функция в tuple с =0 (и без шаблонного вывода deduce=0 по умолчанию на этом CH
        //    иначе компенсирует запрет) отвергается ClickHouse и не пишет строку.
        let r = client
            .post(base)
            .query(&[
                ("query", sql.as_str()),
                (PARAM, "0"),
                ("input_format_values_deduce_templates_of_expressions", "0"),
            ])
            .body("(concat('ex','pr'))")
            .send()
            .await?;
        let st = r.status();
        let txt = r.text().await?;
        anyhow::ensure!(
            !st.is_success() && txt.contains("Interpreting expressions is disabled"),
            "ожидался отказ интерпретации при =0, получено ({st}): {txt}"
        );

        // 3. Та же функция с URL-параметром =1 интерпретируется и записывается.
        let r = client
            .post(base)
            .query(&[("query", sql.as_str()), (PARAM, "1")])
            .body("(concat('ex','pr'))")
            .send()
            .await?;
        let st = r.status();
        let txt = r.text().await?;
        anyhow::ensure!(st.is_success(), "expr insert =1 failed ({st}): {txt}");

        // 4. В таблице ровно 2 строки: литерал 'plain' и вычисленное значение 'expr' (не строка 'concat...').
        let r = client
            .post(base)
            .body(format!("SELECT arraySort(groupArray(a)) FROM {table}"))
            .send()
            .await?;
        let rows_txt = r.text().await?;
        anyhow::ensure!(
            rows_txt.contains("['expr','plain']"),
            "неожиданное содержимое таблицы: {rows_txt}"
        );

        // 5. Параметр виден в system.query_log (best-effort при отключённом query_log).
        let _ = client.post(base).body("SYSTEM FLUSH LOGS").send().await?;
        let ql = client
            .post(base)
            .query(&[(
                "query",
                format!(
                    "SELECT count() FROM system.query_log WHERE type = 'QueryFinish' AND query LIKE 'INSERT INTO {table}%' AND mapContains(Settings, '{PARAM}') AND Settings['{PARAM}'] = '0' FORMAT TSV"
                )
                .as_str(),
            )])
            .send()
            .await;
        match ql {
            Ok(resp) if resp.status().is_success() => {
                let body = resp.text().await.unwrap_or_default();
                let n: u64 = body.trim().parse().unwrap_or(0);
                eprintln!("live CH query_log rows with {PARAM}=0: {n}");
                assert!(n >= 1, "в query_log не найден {PARAM}=0 (ответ {body:?})");
            }
            other => {
                eprintln!("system.query_log недоступен для проверки (допустимо): {other:?}");
            }
        }
        Ok::<(), anyhow::Error>(())
    };

    let res = run.await;
    let drop_res = client
        .post(base)
        .body(format!("DROP TABLE IF EXISTS {table} SYNC"))
        .send()
        .await;
    if let Ok(r) = drop_res {
        assert!(r.status().is_success(), "DROP TABLE SYNC не удался");
    }
    res.unwrap();
}
