//! Замер базовых SLO Rouse 2.0 на текущем стенде:
//! - WAL append (`GroupSync`) и восстановление `WalOutbox` после рестарта;
//! - HTTP `POST /v1/batches` → ACK (warm keep-alive, cold connection, concurrent);
//! - end-to-end доставка `rouse-agent` → ClickHouse 25.8 в Docker (Native / RowBinary)
//!   и восстановление процесса после SIGKILL.
//!
//! Запуск без Docker: `cargo test -p rouse-agent --release --test slo_baseline -- --nocapture`
//! Запуск с Docker:    `cargo test -p rouse-agent --release --test slo_baseline --all-features -- --ignored --nocapture`

#![cfg(feature = "clickhouse")]

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::time::{Duration, Instant};

use arrow_array::{ArrayRef, RecordBatch, StringArray, UInt64Array};
use arrow_schema::{DataType, Field, Schema};
use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::{Method, Request, StatusCode};
use hyper_util::rt::TokioIo;
use rouse_agent::ingress::{IngressMetrics, IngressServers};
use rouse_agent::{AgentConfig, IngressConfig};
use rouse_codec::arrow::encode_arrow_ipc;
use rouse_codec::ch_type::CH_TYPE_METADATA_KEY;
use rouse_core::{
    BatchId, BundleHash, Compression, Generation, PoolConfig, ReplicaConfig, RuntimeSnapshot,
    SchemaSnapshot, ShardPolicy, SnapshotStore, StreamRoute,
};
use rouse_store::{Durability, Outbox, WalConfig, WalOutbox};
use tempfile::TempDir;
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;

const WARM_ACK_ITERS: usize = 500;
const COLD_ACK_ITERS: usize = 100;
const CONCURRENT_ACK_ITERS: usize = 1_000;
const WAL_FSYNC_ITERS: usize = 200;

fn sample_batch(rows: usize) -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::UInt64, false).with_metadata(
            [(CH_TYPE_METADATA_KEY.to_owned(), "UInt64".to_owned())]
                .into_iter()
                .collect(),
        ),
        Field::new("s", DataType::Utf8, false).with_metadata(
            [(CH_TYPE_METADATA_KEY.to_owned(), "String".to_owned())]
                .into_iter()
                .collect(),
        ),
    ]));
    let cols: Vec<ArrayRef> = vec![
        Arc::new(UInt64Array::from((0..rows as u64).collect::<Vec<_>>())),
        Arc::new(StringArray::from(
            (0..rows)
                .map(|i| format!("event_{}", i % 64))
                .collect::<Vec<_>>(),
        )),
    ];
    RecordBatch::try_new(schema, cols).unwrap()
}

fn test_snapshot() -> RuntimeSnapshot {
    let mut pools = BTreeMap::new();
    pools.insert(
        "default".to_owned(),
        PoolConfig {
            replicas: vec![ReplicaConfig {
                endpoint: "http://127.0.0.1:1".to_owned(),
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
        schema_validation: false,
        batching: None,
        durability: None,
    };
    let mut streams = BTreeMap::new();
    streams.insert("db.events".to_owned(), route);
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

fn percentiles(samples: &[Duration]) -> (Duration, Duration, Duration, Duration, Duration) {
    assert!(!samples.is_empty());
    let mut sorted = samples.to_vec();
    sorted.sort_unstable();
    let at = |q: f64| sorted[((sorted.len() - 1) as f64 * q).round() as usize];
    (
        at(0.50),
        at(0.95),
        at(0.99),
        at(0.999),
        sorted[sorted.len() - 1],
    )
}

fn print_lat(label: &str, samples: &[Duration], extra: &str) {
    let (p50, p95, p99, p999, max) = percentiles(samples);
    println!(
        "SLO {label}: n={} p50={:?} p95={:?} p99={:?} p999={:?} max={:?} {}",
        samples.len(),
        p50,
        p95,
        p99,
        p999,
        max,
        extra
    );
}

struct HttpClient {
    sender: hyper::client::conn::http1::SendRequest<Full<Bytes>>,
}

impl HttpClient {
    async fn connect(addr: SocketAddr) -> Self {
        let stream = tokio::net::TcpStream::connect(addr).await.unwrap();
        let _ = stream.set_nodelay(true);
        let (sender, conn) = hyper::client::conn::http1::handshake(TokioIo::new(stream))
            .await
            .unwrap();
        tokio::spawn(async move {
            let _ = conn.await;
        });
        Self { sender }
    }

    async fn post_batch(&mut self, addr: SocketAddr, payload: &Bytes) -> Duration {
        // hyper 1.x требует готовности диспетчера перед повторным send_request по keep-alive.
        // Если сервер закрыл простаивающее соединение, переподключаемся до отправки запроса.
        if self.sender.ready().await.is_err() {
            *self = Self::connect(addr).await;
        }
        let batch_id = BatchId::new().to_string();
        let req = Request::builder()
            .method(Method::POST)
            .uri("/v1/batches")
            .header("host", addr.to_string())
            .header("x-rouse-table", "db.events")
            .header("x-rouse-format", "arrow_ipc")
            .header("x-rouse-row-count", "16")
            .header("x-rouse-batch-id", batch_id)
            .header("content-type", "application/octet-stream")
            .body(Full::new(payload.clone()))
            .unwrap();
        let start = Instant::now();
        let resp = self.sender.send_request(req).await.unwrap();
        let status = resp.status();
        let body = resp.into_body().collect().await.unwrap().to_bytes();
        let elapsed = start.elapsed();
        assert_eq!(
            status,
            StatusCode::ACCEPTED,
            "{}",
            String::from_utf8_lossy(&body)
        );
        elapsed
    }
}

struct Harness {
    _dir: TempDir,
    http_addr: SocketAddr,
    servers: Option<IngressServers>,
    wal: Option<WalOutbox>,
    cancel: CancellationToken,
}

impl Harness {
    async fn start() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(SnapshotStore::default());
        store.activate(None, test_snapshot()).unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let http_addr = listener.local_addr().unwrap();
        let wal = WalOutbox::open(WalConfig {
            dir: dir.path().to_owned(),
            max_wal_bytes: 256 << 20,
            max_pending_batches: 100_000,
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
            generation: 1,
            listen_http: http_addr,
            outbox_dir: dir.path().to_owned(),
            max_outbox_bytes: 256 << 20,
            ingress: IngressConfig {
                listen_grpc: None,
                max_ingress_bytes: 4 << 20,
                durability: Durability::GroupSync,
                retry_after_secs: 1,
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
        Self {
            _dir: dir,
            http_addr,
            servers: Some(servers),
            wal: Some(wal),
            cancel,
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn slo_wal_fsync_http_ack_and_wal_recovery() {
    let mode = if cfg!(debug_assertions) {
        "debug"
    } else {
        "release"
    };
    println!(
        "=== SLO Baseline (in-process, mode={mode}, tmpdir={:?}) ===",
        std::env::temp_dir()
    );
    let mut harness = Harness::start().await;
    let wal = harness.wal.as_ref().unwrap();
    let payload = encode_arrow_ipc(&sample_batch(16)).unwrap();
    let buf = payload.clone();

    // 1. WAL append + group fdatasync на целевой ФС.
    let mut fsync_lat = Vec::with_capacity(WAL_FSYNC_ITERS);
    for _ in 0..WAL_FSYNC_ITERS {
        let metadata = rouse_core::BatchMetadata {
            batch_id: BatchId::new(),
            bundle_hash: BundleHash::ZERO,
            schema_id: rouse_core::SchemaId(1),
            schema_generation: Generation::INITIAL,
            route_generation: Generation::INITIAL,
            stream: "db.events".to_owned(),
            target: rouse_core::RouteTarget::DefaultPool,
            format: rouse_core::PayloadFormat::ArrowIpc,
            compression: Compression::None,
            row_count: 16,
            uncompressed_bytes: buf.len() as u64,
            created_at_unix_ms: 1_800_000_000_000,
            pinned_route: None,
        };
        let entry = rouse_store::new_wal_entry(
            BatchId::new(),
            metadata,
            buf.clone(),
            Durability::GroupSync,
        );
        let start = Instant::now();
        wal.append(entry).await.unwrap();
        fsync_lat.push(start.elapsed());
    }
    print_lat("wal_append_group_sync_4k", &fsync_lat, "");

    // 2. Warm keep-alive HTTP POST /v1/batches -> ACK.
    let mut client = HttpClient::connect(harness.http_addr).await;
    let mut warm_lat = Vec::with_capacity(WARM_ACK_ITERS);
    let warm_start = Instant::now();
    for _ in 0..WARM_ACK_ITERS {
        warm_lat.push(client.post_batch(harness.http_addr, &buf).await);
    }
    let warm_elapsed = warm_start.elapsed();
    print_lat(
        "http_ack_warm",
        &warm_lat,
        &format!(
            "rps={:.0}",
            WARM_ACK_ITERS as f64 / warm_elapsed.as_secs_f64()
        ),
    );

    // 3. Cold TCP connect + HTTP handshake + POST на каждый запрос.
    let mut cold_lat = Vec::with_capacity(COLD_ACK_ITERS);
    for _ in 0..COLD_ACK_ITERS {
        let start = Instant::now();
        let mut c = HttpClient::connect(harness.http_addr).await;
        c.post_batch(harness.http_addr, &buf).await;
        cold_lat.push(start.elapsed());
    }
    print_lat(
        "http_ack_cold_total",
        &cold_lat,
        "(включая TCP connect + HTTP handshake)",
    );

    // 4. Concurrent 8 клиентов по прогретым соединениям.
    let per_task = CONCURRENT_ACK_ITERS / 8;
    let conc_start = Instant::now();
    let tasks: Vec<_> = (0..8)
        .map(|_| {
            let c = HttpClient::connect(harness.http_addr);
            let addr = harness.http_addr;
            let payload = buf.clone();
            tokio::spawn(async move {
                let mut c = c.await;
                let mut out = Vec::with_capacity(per_task);
                for _ in 0..per_task {
                    out.push(c.post_batch(addr, &payload).await);
                }
                out
            })
        })
        .collect();
    let mut conc_lat = Vec::with_capacity(CONCURRENT_ACK_ITERS);
    for t in tasks {
        conc_lat.extend(t.await.unwrap());
    }
    let conc_elapsed = conc_start.elapsed();
    print_lat(
        "http_ack_concurrent_8",
        &conc_lat,
        &format!(
            "rps={:.0}",
            CONCURRENT_ACK_ITERS as f64 / conc_elapsed.as_secs_f64()
        ),
    );

    // 5. Восстановление WAL с накопленными неотправленными записями.
    harness.cancel.cancel();
    harness.servers.take().unwrap().shutdown().await;
    let wal = harness.wal.take().unwrap();
    let cp_before = wal.checkpoint().await.unwrap();
    wal.shutdown().await.unwrap();
    drop(wal);
    // Актор WAL завершается асинхронно после shutdown и освобождает `.lock`.
    let cfg = WalConfig {
        dir: harness._dir.path().to_owned(),
        max_wal_bytes: 256 << 20,
        max_pending_batches: 100_000,
        group_sync_delay: Duration::from_millis(1),
        ..WalConfig::default()
    };
    let mut reopened = None;
    let mut open_elapsed = Duration::ZERO;
    let lock_wait_start = Instant::now();
    for _ in 0..200 {
        let t0 = Instant::now();
        match WalOutbox::open(cfg.clone()).await {
            Ok(w) => {
                open_elapsed = t0.elapsed();
                reopened = Some(w);
                break;
            }
            Err(rouse_store::OutboxError::Locked(_)) => {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            Err(e) => panic!("unexpected wal open error: {e}"),
        }
    }
    let lock_wait = lock_wait_start.elapsed();
    let reopened = reopened.expect("wal остался заблокирован после shutdown");
    let t1 = Instant::now();
    let state = reopened.recover().await.unwrap();
    let recover_elapsed = t1.elapsed();
    println!(
        "SLO wal_reopen: pending={} contiguous_seq={} replayable={} lock_wait={:?} open={:?} recover={:?}",
        cp_before.pending_count,
        cp_before.contiguous_sequence,
        state.replayable_count,
        lock_wait,
        open_elapsed,
        recover_elapsed
    );
    reopened.shutdown().await.unwrap();
}

fn docker_available() -> bool {
    Command::new("docker")
        .args(["image", "inspect", "clickhouse/clickhouse-server:25.8"])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .map(|s| s.success())
        .unwrap_or(false)
}

struct ChContainer {
    id: String,
    port: u16,
}

impl ChContainer {
    fn start() -> Option<Self> {
        let out = Command::new("docker")
            .args([
                "run",
                "-d",
                "-p",
                "127.0.0.1::8123",
                "-e",
                "CLICKHOUSE_USER=default",
                "-e",
                "CLICKHOUSE_PASSWORD=rouse-test",
                "-e",
                "CLICKHOUSE_DB=db",
                "clickhouse/clickhouse-server:25.8",
            ])
            .output()
            .ok()?;
        if !out.status.success() {
            return None;
        }
        let id = String::from_utf8(out.stdout).ok()?.trim().to_owned();
        let port_out = Command::new("docker")
            .args(["port", &id, "8123/tcp"])
            .output()
            .ok()?;
        let mapping = String::from_utf8(port_out.stdout).ok()?;
        let port = mapping.trim().rsplit_once(':')?.1.parse().ok()?;
        let ch = Self { id, port };
        for _ in 0..120 {
            if ch.query("SELECT 1").0 == 200 {
                return Some(ch);
            }
            std::thread::sleep(Duration::from_millis(250));
        }
        None
    }

    fn query(&self, q: &str) -> (u16, String) {
        let url = format!(
            "http://127.0.0.1:{}/?query={}",
            self.port,
            q.replace(' ', "%20")
        );
        let auth = format!(
            "Authorization: Basic {}",
            base64_basic(b"default:rouse-test")
        );
        let out = Command::new("curl")
            .args([
                "-sS",
                "-w",
                "\n%{http_code}",
                "-H",
                &auth,
                "-X",
                "POST",
                "--data-binary",
                "",
                &url,
            ])
            .output()
            .unwrap();
        let text = String::from_utf8_lossy(&out.stdout);
        let (body, status) = text.rsplit_once('\n').unwrap_or(("", "0"));
        (status.trim().parse().unwrap_or(0), body.to_owned())
    }
}

impl Drop for ChContainer {
    fn drop(&mut self) {
        let _ = Command::new("docker")
            .args(["rm", "-f", &self.id])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status();
    }
}

fn base64_basic(input: &[u8]) -> String {
    const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::new();
    for chunk in input.chunks(3) {
        let b0 = chunk[0];
        let b1 = chunk.get(1).copied().unwrap_or(0);
        let b2 = chunk.get(2).copied().unwrap_or(0);
        out.push(char::from(TABLE[usize::from(b0 >> 2)]));
        out.push(char::from(TABLE[usize::from(((b0 & 3) << 4) | (b1 >> 4))]));
        if chunk.len() > 1 {
            out.push(char::from(TABLE[usize::from(((b1 & 15) << 2) | (b2 >> 6))]));
        } else {
            out.push('=');
        }
        if chunk.len() > 2 {
            out.push(char::from(TABLE[usize::from(b2 & 63)]));
        } else {
            out.push('=');
        }
    }
    out
}

struct AgentProc {
    child: Option<Child>,
    port: u16,
    log_path: PathBuf,
}

impl AgentProc {
    fn spawn(dir: &Path, ch_url: &str) -> Self {
        let port = std::net::TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port();
        let config_path = dir.join("agent.toml");
        std::fs::write(
            &config_path,
            format!(
                r#"generation = 1
listen_http = "127.0.0.1:{port}"
outbox_dir = "{}"
max_outbox_bytes = 268435456

[ingress]
durability = "GroupSync"

[routes."db.events"]
default_pool = "default"
policy = {{ type = "explicit" }}

[routes."db.events".pools.default]
compression = "None"
max_in_flight = 8

[[routes."db.events".pools.default.replicas]]
endpoint = "{ch_url}"
weight = 1
"#,
                dir.join("wal").display()
            ),
        )
        .unwrap();
        let log_path = dir.join(format!("agent-{port}.log"));
        let log = std::fs::File::create(&log_path).unwrap();
        let child = Command::new(env!("CARGO_BIN_EXE_rouse-agent"))
            .arg("--config")
            .arg(&config_path)
            .env("ROUSE_CLICKHOUSE_USER", "default")
            .env("ROUSE_CLICKHOUSE_PASSWORD", "rouse-test")
            .stdout(Stdio::from(log.try_clone().unwrap()))
            .stderr(Stdio::from(log))
            .spawn()
            .unwrap();
        Self {
            child: Some(child),
            port,
            log_path,
        }
    }

    async fn wait_ready(&mut self) -> Duration {
        let start = Instant::now();
        let url = format!("http://127.0.0.1:{}/metrics", self.port);
        let client = reqwest::Client::new();
        loop {
            if let Some(status) = self.child.as_mut().unwrap().try_wait().unwrap() {
                let logs = std::fs::read_to_string(&self.log_path).unwrap_or_default();
                panic!("rouse-agent exited ({status}):\n{logs}");
            }
            if let Ok(resp) = client.get(&url).send().await
                && resp.status().is_success()
            {
                return start.elapsed();
            }
            assert!(start.elapsed() < Duration::from_secs(15), "agent not ready");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    async fn delivered_total(&self) -> u64 {
        let url = format!("http://127.0.0.1:{}/metrics", self.port);
        let text = reqwest::get(url).await.unwrap().text().await.unwrap();
        for line in text.lines() {
            if let Some(v) = line.strip_prefix("rouse_delivery_delivered_total ") {
                return v.trim().parse().unwrap_or(0);
            }
        }
        0
    }

    fn kill(&mut self) {
        if let Some(mut child) = self.child.take() {
            child.kill().unwrap();
            let _ = child.wait();
        }
    }
}

impl Drop for AgentProc {
    fn drop(&mut self) {
        self.kill();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "SLO e2e замер против живого ClickHouse 25.8 в Docker"]
async fn slo_e2e_agent_to_clickhouse_and_restart_recovery() {
    if !docker_available() {
        eprintln!("SKIP: docker недоступен");
        return;
    }
    let mode = if cfg!(debug_assertions) {
        "debug"
    } else {
        "release"
    };
    let Some(ch) = ChContainer::start() else {
        eprintln!("SKIP: ClickHouse контейнер не запустился");
        return;
    };
    let (s, body) = ch.query(
        "CREATE TABLE IF NOT EXISTS db.events (id UInt64, s String) ENGINE = MergeTree ORDER BY id",
    );
    assert_eq!(s, 200, "{body}");
    let ch_url = format!("http://127.0.0.1:{}", ch.port);
    let dir = tempfile::tempdir().unwrap();
    let mut agent = AgentProc::spawn(dir.path(), &ch_url);
    let ready = agent.wait_ready().await;
    println!("=== SLO E2E (binary, mode={mode}) ===\nSLO agent_first_start_ready: {ready:?}");

    let client = reqwest::Client::new();
    let url = format!("http://127.0.0.1:{}/v1/batches", agent.port);
    let metrics_url = format!("http://127.0.0.1:{}/metrics", agent.port);
    let payload = encode_arrow_ipc(&sample_batch(1_000)).unwrap();
    let total_batches = 100usize;

    let mut ack_lat = Vec::with_capacity(total_batches);
    let mut delivery_lat = Vec::with_capacity(total_batches);
    let mut delivered = 0u64;
    let start = Instant::now();
    for _ in 0..total_batches {
        let before = agent.delivered_total().await;
        let t0 = Instant::now();
        let resp = client
            .post(&url)
            .header("content-type", "application/octet-stream")
            .header("x-rouse-table", "db.events")
            .header("x-rouse-format", "arrow_ipc")
            .header("x-rouse-row-count", "1000")
            .body(payload.clone())
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::ACCEPTED);
        ack_lat.push(t0.elapsed());
        while delivered <= before {
            let text = client
                .get(&metrics_url)
                .send()
                .await
                .unwrap()
                .text()
                .await
                .unwrap();
            delivered = text
                .lines()
                .find_map(|l| l.strip_prefix("rouse_delivery_delivered_total "))
                .and_then(|v| v.trim().parse().ok())
                .unwrap_or(0);
            if delivered <= before {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        }
        delivery_lat.push(t0.elapsed());
    }
    let elapsed = start.elapsed();
    print_lat("e2e_http_ack", &ack_lat, "");
    print_lat(
        "e2e_batch_delivery_1000rows_native_zstd3",
        &delivery_lat,
        &format!(
            "rows_s={:.0}",
            (total_batches * 1000) as f64 / elapsed.as_secs_f64()
        ),
    );

    // Накапливаем backlog в WAL при недоступном endpoint ClickHouse,
    // затем поднимаем процесс с живым ClickHouse и меряем время до готовности и до drain.
    agent.kill();
    let (s, _) = ch.query("TRUNCATE TABLE db.events");
    assert_eq!(s, 200);

    let mut agent_offline = AgentProc::spawn(dir.path(), "http://127.0.0.1:1");
    agent_offline.wait_ready().await;
    let offline_url = format!("http://127.0.0.1:{}/v1/batches", agent_offline.port);
    let mut offline_acks = 0;
    for _ in 0..500 {
        let resp = client
            .post(&offline_url)
            .header("content-type", "application/octet-stream")
            .header("x-rouse-table", "db.events")
            .header("x-rouse-format", "arrow_ipc")
            .header("x-rouse-row-count", "1000")
            .body(payload.clone())
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::ACCEPTED);
        offline_acks += 1;
    }
    agent_offline.kill();

    let mut agent2 = AgentProc::spawn(dir.path(), &ch_url);
    let restart_ready = agent2.wait_ready().await;
    let drain_start = Instant::now();
    let agent2_metrics_url = format!("http://127.0.0.1:{}/metrics", agent2.port);
    let mut last_log = Instant::now();
    loop {
        let (s, body) = ch.query("SELECT count() FROM db.events FORMAT TSV");
        if s == 200 && body.trim() == (offline_acks * 1000).to_string() {
            break;
        }
        if last_log.elapsed() >= Duration::from_secs(30) {
            let metrics = client.get(&agent2_metrics_url).send().await.unwrap();
            let text = metrics.text().await.unwrap_or_default();
            let wal_metrics: Vec<&str> = text
                .lines()
                .filter(|l| l.starts_with("rouse_wal_pending") || l.starts_with("rouse_delivery_"))
                .collect();
            eprintln!("drain progress: status={s} count={body:?} metrics={wal_metrics:?}");
            last_log = Instant::now();
        }
        if drain_start.elapsed() >= Duration::from_secs(120) {
            let metrics = client
                .get(&agent2_metrics_url)
                .send()
                .await
                .unwrap()
                .text()
                .await
                .unwrap();
            let wal_metrics: Vec<&str> = metrics
                .lines()
                .filter(|l| l.starts_with("rouse_wal_pending") || l.starts_with("rouse_delivery_"))
                .collect();
            let logs = std::fs::read_to_string(&agent2.log_path).unwrap_or_default();
            panic!(
                "drain timeout: status={s} body={body:?} metrics={wal_metrics:?}\nlogs:\n{logs}"
            );
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let drain_elapsed = drain_start.elapsed();
    println!(
        "SLO agent_restart_after_sigkill: ready={restart_ready:?} drain_500_batches_500k_rows={drain_elapsed:?}"
    );
    agent2.kill();
}
