//! Генератор нагрузки и мини-узел RouseStream для soak-теста Rouse (2 часа).
//!
//! Тестовая утилита (не продуктовый код): три подкоманды:
//! - `http` — поток Arrow IPC `POST /v1/batches` в основной бинарь `rouse-agent`;
//! - `stream-node` — мини-агент (WAL + Ingress + DeliveryLoop + AutoEgress gRPC RouseStream)
//!   в отдельном процессе с собственным HTTP-генератором;
//! - `kafka` — регистрация схем в Schema Registry и запись Confluent Avro/Protobuf в Redpanda.

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use arrow_array::builder::StringBuilder;
use arrow_array::{
    ArrayRef, Float64Array, RecordBatch, StringArray, TimestampMillisecondArray, UInt64Array,
};
use arrow_schema::{DataType, Field, Schema};
use clap::{Parser, Subcommand};
use futures_util::StreamExt;
use futures_util::stream::FuturesUnordered;
use rdkafka::ClientConfig;
use rdkafka::admin::{AdminClient, AdminOptions, NewTopic, TopicReplication};
use rdkafka::client::DefaultClientContext;
use rdkafka::producer::{FutureProducer, FutureRecord, Producer};
use reqwest::StatusCode;
use rouse_agent::AgentConfig;
use rouse_agent::ClickHouseHttpConfig;
use rouse_agent::IngressConfig;
use rouse_agent::delivery::{DeliveryConfig, DeliveryLoop};
use rouse_agent::edge::{AutoEgress, EdgeEgressConfig, EdgeTransportPreference};
use rouse_agent::ingress::IngressServers;
use rouse_agent::telemetry::Telemetry;
use rouse_codec::ch_type::CH_TYPE_METADATA_KEY;
use rouse_core::{
    Compression, Generation, PayloadFormat, PoolConfig, ReplicaConfig, RouteSnapshot,
    RuntimeSnapshot, SchemaSnapshot, ShardPolicy, StreamRoute,
};
use rouse_store::{Durability, Outbox, WalConfig, WalOutbox};
use rouse_telemetry::{OtelConfig, OtelProtocol};
use serde_json::json;
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;
use tracing_subscriber::EnvFilter;

#[derive(Parser)]
#[command(name = "soak_load")]
struct Cli {
    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Subcommand)]
enum Cmd {
    /// HTTP Arrow IPC нагрузка на основной rouse-agent.
    Http {
        #[arg(long, default_value = "http://127.0.0.1:13380")]
        url: String,
        #[arg(long, default_value = "db.events_http")]
        table: String,
        #[arg(long, default_value_t = 4)]
        workers: usize,
        #[arg(long, default_value_t = 1000)]
        rows: usize,
        #[arg(long, default_value_t = 300)]
        interval_ms: u64,
    },
    /// Мини-агент RouseStream + встроенный HTTP-генератор.
    StreamNode {
        #[arg(long)]
        dir: PathBuf,
        #[arg(long, default_value = "127.0.0.1:13390")]
        listen: String,
        #[arg(long, default_value = "http://127.0.0.1:13381")]
        edge_url: String,
        #[arg(long, default_value = "http://127.0.0.1:4317")]
        otel_endpoint: String,
        #[arg(long, default_value_t = 1000)]
        rows: usize,
        #[arg(long, default_value_t = 350)]
        interval_ms: u64,
    },
    /// Запись Confluent Avro/Protobuf в Redpanda через Schema Registry.
    Kafka {
        #[arg(long, default_value = "127.0.0.1:19092")]
        brokers: String,
        #[arg(long, default_value = "http://127.0.0.1:18081")]
        sr_url: String,
        #[arg(long, default_value_t = 1000)]
        per_topic_per_sec: u64,
    },
}

async fn shutdown_signal() {
    #[cfg(unix)]
    {
        let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
            .expect("регистрация SIGTERM");
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {},
            _ = term.recv() => {},
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64
}

/// Простой детерминированный PRNG (xorshift64) для заполнения строк.
struct XorShift(u64);

impl XorShift {
    fn next(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.0 = x;
        x
    }

    fn fill_alpha(&mut self, out: &mut String, len: usize) {
        const ALPHA: &[u8] = b"abcdefghijklmnopqrstuvwxyz0123456789";
        for _ in 0..len {
            out.push(ALPHA[(self.next() % ALPHA.len() as u64) as usize] as char);
        }
    }
}

/// Точный подсчёт перцентилей по образцам (в миллисекундах, логарифмические корзины).
struct LatencyRecorder {
    buckets: [AtomicU64; 400],
    count: AtomicU64,
    errors: AtomicU64,
}

impl Default for LatencyRecorder {
    fn default() -> Self {
        Self {
            buckets: std::array::from_fn(|_| AtomicU64::new(0)),
            count: AtomicU64::new(0),
            errors: AtomicU64::new(0),
        }
    }
}

impl LatencyRecorder {
    fn record(&self, d: Duration) {
        let us = d.as_micros() as u64;
        let bucket: usize = if us < 100 {
            us as usize
        } else {
            100 + (us.ilog2().min(298) as usize)
        };
        self.buckets[bucket].fetch_add(1, Ordering::Relaxed);
        self.count.fetch_add(1, Ordering::Relaxed);
    }

    fn inc_error(&self) {
        self.errors.fetch_add(1, Ordering::Relaxed);
    }

    fn snapshot(&self) -> (u64, u64, f64, f64, f64, f64) {
        let count = self.count.load(Ordering::Relaxed);
        let errors = self.errors.load(Ordering::Relaxed);
        if count == 0 {
            return (0, errors, 0.0, 0.0, 0.0, 0.0);
        }
        let mut cum = 0u64;
        let mut p = [0.0; 4];
        let mut done = 0usize;
        for (b, cell) in self.buckets.iter().enumerate() {
            if done == 4 {
                break;
            }
            cum += cell.load(Ordering::Relaxed);
            let ms = if b < 100 {
                b as f64 / 1000.0
            } else {
                ((1u64 << (b - 100)) as f64) / 1000.0
            };
            while done < 4 && cum as f64 >= count as f64 * [0.5, 0.95, 0.99, 0.999][done] {
                p[done] = ms;
                done += 1;
            }
        }
        (count, errors, p[0], p[1], p[2], p[3])
    }
}

fn build_arrow_ipc(rows: usize, start_id: u64, worker: u64, ts_ms: i64) -> bytes::Bytes {
    let mut rng = XorShift(0x9E37_79B9_7F4A_7C15 ^ (worker.wrapping_mul(0xBF58_476D_1CE4_E5B9)));
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::UInt64, false),
        Field::new(
            "ts",
            DataType::Timestamp(arrow_schema::TimeUnit::Millisecond, Some("UTC".into())),
            false,
        )
        .with_metadata(
            [(
                CH_TYPE_METADATA_KEY.to_owned(),
                "DateTime64(3, 'UTC')".to_owned(),
            )]
            .into_iter()
            .collect(),
        ),
        Field::new("value", DataType::Float64, false),
        Field::new("tag", DataType::Utf8, false).with_metadata(
            [(
                CH_TYPE_METADATA_KEY.to_owned(),
                "LowCardinality(String)".to_owned(),
            )]
            .into_iter()
            .collect(),
        ),
        Field::new("payload", DataType::Utf8, false),
    ]));
    let ids = UInt64Array::from_iter_values(start_id..start_id + rows as u64);
    let ts = TimestampMillisecondArray::from_iter_values((0..rows as i64).map(|i| ts_ms + i))
        .with_timezone("UTC".to_owned());
    let values =
        Float64Array::from_iter_values((0..rows).map(|i| (start_id + i as u64) as f64 * 1.5));
    let tags = ["alpha", "beta", "gamma", "delta"];
    let tag_arr =
        StringArray::from_iter_values((0..rows).map(|i| tags[(start_id as usize + i) % 4]));
    let mut payload_builder = StringBuilder::new();
    let mut buf = String::with_capacity(48);
    for _ in 0..rows {
        buf.clear();
        let len = 40 + (rng.next() % 16) as usize;
        rng.fill_alpha(&mut buf, len);
        payload_builder.append_value(&buf);
    }
    let cols: Vec<ArrayRef> = vec![
        Arc::new(ids),
        Arc::new(ts),
        Arc::new(values),
        Arc::new(tag_arr),
        Arc::new(payload_builder.finish()),
    ];
    let batch = RecordBatch::try_new(schema, cols).unwrap();
    rouse_codec::arrow::encode_arrow_ipc(&batch).unwrap()
}

fn run_nonce() -> u64 {
    let t = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos() as u64;
    t ^ ((std::process::id() as u64) << 32)
}

fn hex_id(id: u128) -> String {
    format!("{id:032x}")
}

async fn run_http(url: String, table: String, workers: usize, rows: usize, interval_ms: u64) {
    let client = reqwest::Client::builder()
        .pool_max_idle_per_host(workers * 2)
        .tcp_nodelay(true)
        .build()
        .unwrap();
    let seq = Arc::new(AtomicU64::new(0));
    let accepted_batches = Arc::new(AtomicU64::new(0));
    let accepted_rows = Arc::new(AtomicU64::new(0));
    let lat = Arc::new(LatencyRecorder::default());
    let start = Instant::now();
    let stop = Arc::new(tokio::sync::Notify::new());
    let nonce = run_nonce();
    let mut handles = Vec::new();
    for w in 0..workers {
        let client = client.clone();
        let url = format!("{url}/v1/batches");
        let table = table.clone();
        let seq = Arc::clone(&seq);
        let accepted_batches = Arc::clone(&accepted_batches);
        let accepted_rows = Arc::clone(&accepted_rows);
        let lat = Arc::clone(&lat);
        let stop = Arc::clone(&stop);
        handles.push(tokio::spawn(async move {
            let mut my_seq = 0u64;
            loop {
                tokio::select! {
                    _ = stop.notified() => break,
                    _ = tokio::time::sleep(Duration::from_millis(interval_ms / workers.max(1) as u64 * 2)) => {}
                }
                let base = seq.fetch_add(rows as u64, Ordering::Relaxed);
                let id = 1_000_000_000_000_000 + base;
                let batch_id = hex_id(((nonce as u128) << 64) | (id as u128));
                let payload = build_arrow_ipc(rows, id, w as u64, now_ms());
                let t0 = Instant::now();
                let res = client
                    .post(&url)
                    .header("content-type", "application/octet-stream")
                    .header("x-rouse-table", &table)
                    .header("x-rouse-format", "arrow_ipc")
                    .header("x-rouse-row-count", rows.to_string())
                    .header("x-rouse-batch-id", &batch_id)
                    .body(payload)
                    .send()
                    .await;
                match res {
                    Ok(resp) if resp.status() == StatusCode::ACCEPTED => {
                        lat.record(t0.elapsed());
                        accepted_batches.fetch_add(1, Ordering::Relaxed);
                        accepted_rows.fetch_add(rows as u64, Ordering::Relaxed);
                        my_seq += 1;
                    }
                    Ok(resp) => {
                        let status = resp.status();
                        let body = resp.text().await.unwrap_or_default();
                        if my_seq.is_multiple_of(20) {
                            eprintln!("[http w{w}] отказ {status}: {body}");
                        }
                        lat.inc_error();
                    }
                    Err(err) => {
                        lat.inc_error();
                        if my_seq.is_multiple_of(20) {
                            eprintln!("[http w{w}] ошибка запроса: {err}");
                        }
                    }
                }
            }
        }));
    }
    let mut ticker = tokio::time::interval(Duration::from_secs(15));
    tokio::select! {
        _ = shutdown_signal() => {},
        _ = async {
            loop {
                ticker.tick().await;
                let (count, errors, p50, p95, p99, p999) = lat.snapshot();
                let b = accepted_batches.load(Ordering::Relaxed);
                let r = accepted_rows.load(Ordering::Relaxed);
                let secs = start.elapsed().as_secs_f64();
                eprintln!(
                    "[http] t={:.0}s batches={b} rows={r} ({:.0} rows/s) req_ok={count} err={errors} ack_ms p50={p50:.2} p95={p95:.2} p99={p99:.2} p999={p999:.2}",
                    secs, r as f64 / secs
                );
            }
        } => {},
    }
    stop.notify_waiters();
    for h in handles {
        let _ = h.await;
    }
    let (count, errors, p50, p95, p99, p999) = lat.snapshot();
    eprintln!(
        "[http] ФИНАЛ: batches={} rows={} req_ok={count} err={errors} ack_ms p50={p50:.2} p95={p95:.2} p99={p99:.2} p999={p999:.2}",
        accepted_batches.load(Ordering::Relaxed),
        accepted_rows.load(Ordering::Relaxed)
    );
}

fn stream_snapshot(edge_url: &str) -> RuntimeSnapshot {
    let mut pools = BTreeMap::new();
    pools.insert(
        "default".to_owned(),
        PoolConfig {
            replicas: vec![ReplicaConfig {
                endpoint: edge_url.to_owned(),
                weight: 1,
            }],
            compression: Compression::Zstd { level: 3 },
            max_in_flight: 8,
        },
    );
    let mut streams = BTreeMap::new();
    streams.insert(
        "db.events_stream".to_owned(),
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
    let mut snap = RuntimeSnapshot {
        generation: Generation(1),
        bundle_hash: rouse_core::BundleHash::ZERO,
        routes: RouteSnapshot {
            generation: Generation(1),
            streams,
        },
        schemas: SchemaSnapshot {
            generation: Generation(1),
            schemas: BTreeMap::new(),
        },
        transforms: Vec::new(),
        created_at_unix_ms: now_ms() as u64,
    };
    snap.bundle_hash = snap.compute_bundle_hash().unwrap();
    snap
}

async fn run_stream_node(
    dir: PathBuf,
    listen: String,
    edge_url: String,
    otel_endpoint: String,
    rows: usize,
    interval_ms: u64,
) {
    let otel_cfg = OtelConfig {
        enabled: true,
        endpoint: otel_endpoint,
        protocol: OtelProtocol::Grpc,
        service_name: Some("rouse-soak-stream".to_owned()),
        sample_ratio: 0.05,
        max_queue_size: 2048,
        max_export_batch_size: 128,
        scheduled_delay_ms: 1000,
        export_timeout_ms: 2000,
        shutdown_timeout_ms: 2000,
    };
    let _otel_guard = rouse_telemetry::init_tracing(
        Some(&otel_cfg),
        "rouse-soak-stream",
        EnvFilter::new("rouse=info"),
    )
    .expect("инициализация OTel мини-узла");

    let wal_dir = dir.join("wal_stream");
    let wal = WalOutbox::open(WalConfig {
        dir: wal_dir,
        max_wal_bytes: 1 << 30,
        max_frame_bytes: 8 << 20,
        group_sync_delay: Duration::from_millis(1),
        ..WalConfig::default()
    })
    .await
    .unwrap();
    let recovered = wal.recover().await.unwrap();
    eprintln!(
        "[stream-node] WAL восстановлен: pending={}",
        recovered.replayable_count
    );
    let telemetry = Telemetry::new();
    telemetry.register_collector(wal.metrics());

    let store = Arc::new(rouse_core::SnapshotStore::default());
    let snap = stream_snapshot(&edge_url);
    store.activate(None, snap.clone()).unwrap();

    let listener = TcpListener::bind(&listen).await.unwrap();
    let agent_cfg = AgentConfig {
        clickhouse: Default::default(),
        batching: rouse_agent::BatchingConfig::default(),
        memory_store: rouse_agent::MemoryStoreConfig::default(),
        schema_registries: ::std::collections::BTreeMap::new(),
        generation: 1,
        listen_http: listen.parse().unwrap(),
        outbox_dir: dir.join("wal_stream"),
        max_outbox_bytes: 1 << 30,
        ingress: IngressConfig {
            max_ingress_bytes: 16 << 20,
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
        otel: Some(otel_cfg),
        config_source: Default::default(),
    };
    let cancel = CancellationToken::new();
    let servers = IngressServers::start_with_telemetry(
        listener,
        &agent_cfg,
        store,
        wal.clone(),
        Arc::new(Default::default()),
        Some(telemetry.clone()),
        cancel.child_token(),
    )
    .await
    .unwrap();

    let mut edge_cfg = EdgeEgressConfig::new(edge_url);
    edge_cfg.transport = EdgeTransportPreference::Grpc;
    edge_cfg.discovery_timeout = Duration::from_millis(1000);
    edge_cfg.negative_ttl = Duration::from_millis(200);
    edge_cfg.reconnect_min = Duration::from_millis(50);
    edge_cfg.reconnect_max = Duration::from_millis(1000);
    let ch_user = std::env::var("ROUSE_CLICKHOUSE_USER").unwrap_or_else(|_| "default".to_owned());
    let ch_pass =
        std::env::var("ROUSE_CLICKHOUSE_PASSWORD").unwrap_or_else(|_| "rouse-soak".to_owned());
    edge_cfg.fallback = Some(ClickHouseHttpConfig::new(
        std::env::var("ROUSE_CLICKHOUSE_URL")
            .unwrap_or_else(|_| "http://127.0.0.1:18123".to_owned()),
        ch_user,
        ch_pass,
    ));
    let auto = AutoEgress::new(edge_cfg).unwrap();
    while auto.edge().discover().await.is_none() {
        eprintln!("[stream-node] ожидание capabilities Edge...");
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    eprintln!("[stream-node] Edge обнаружен, маршрут RouseStream активен");

    let delivery = DeliveryLoop::new(
        Arc::new(wal.clone()),
        Arc::clone(&auto),
        DeliveryConfig {
            max_concurrency: 4,
            output_format: PayloadFormat::Native,
            compression: Compression::Zstd { level: 3 },
            max_attempts: 0,
            initial_backoff: Duration::from_millis(20),
            max_backoff: Duration::from_secs(2),
            ..DeliveryConfig::default()
        },
        cancel.child_token(),
    )
    .unwrap()
    .with_telemetry(telemetry.clone());
    let delivery_handle = tokio::spawn(delivery.run());

    let stop = Arc::new(tokio::sync::Notify::new());
    let nonce = run_nonce();
    let mut handles = Vec::new();
    for w in 0..2 {
        let url = format!("http://{listen}/v1/batches");
        let stop = Arc::clone(&stop);
        handles.push(tokio::spawn(async move {
            let client = reqwest::Client::new();
            let mut seq = 0u64;
            let mut rng = XorShift(0x1234_5678_9abc_def0 ^ w as u64);
            loop {
                tokio::select! {
                    _ = stop.notified() => break,
                    _ = tokio::time::sleep(Duration::from_millis(interval_ms)) => {}
                }
                let base = 2_000_000_000_000_000 + (w as u64) * 500_000_000_000_000 + seq;
                let payload = build_arrow_ipc(rows, base, w as u64, now_ms());
                let batch_hex = hex_id(((nonce as u128) << 64) | (base as u128));
                seq += rows as u64;
                let mut delay = Duration::from_millis(50);
                loop {
                    let req = client
                        .post(&url)
                        .header("content-type", "application/octet-stream")
                        .header("x-rouse-table", "db.events_stream")
                        .header("x-rouse-format", "arrow_ipc")
                        .header("x-rouse-row-count", rows.to_string())
                        .header("x-rouse-batch-id", &batch_hex)
                        .body(payload.clone())
                        .send();
                    let res = tokio::select! {
                        _ = stop.notified() => break,
                        res = req => res,
                    };
                    match res {
                        Ok(resp) if resp.status() == StatusCode::ACCEPTED => break,
                        Ok(resp)
                            if resp.status().is_server_error() || resp.status().as_u16() == 429 =>
                        {
                            rng.next();
                            tokio::select! {
                                _ = stop.notified() => break,
                                _ = tokio::time::sleep(delay) => {}
                            }
                            delay = (delay * 2).min(Duration::from_secs(2));
                        }
                        Ok(resp) => {
                            eprintln!(
                                "[stream-gen] фатальный отказ {}: {}",
                                resp.status(),
                                resp.text().await.unwrap_or_default()
                            );
                            break;
                        }
                        Err(_) => {
                            tokio::select! {
                                _ = stop.notified() => break,
                                _ = tokio::time::sleep(delay) => {}
                            }
                            delay = (delay * 2).min(Duration::from_secs(2));
                        }
                    }
                }
            }
        }));
    }

    shutdown_signal().await;
    eprintln!("[stream-node] SIGTERM: останавливаем генератор и дренируем WAL");
    stop.notify_waiters();
    for h in handles {
        let _ = h.await;
    }
    let deadline = Instant::now() + Duration::from_secs(600);
    loop {
        let pending = wal.checkpoint().await.unwrap().pending_count;
        if pending == 0 {
            break;
        }
        if Instant::now() > deadline {
            eprintln!("[stream-node] ВНИМАНИЕ: WAL не дренирован за 600 с, pending={pending}");
            break;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    cancel.cancel();
    servers.shutdown().await;
    let _ = delivery_handle.await;
    wal.shutdown().await.unwrap();
    eprintln!("[stream-node] корректно остановлен");
}

fn avro_encode(id: u64, ts: i64, value: f64, tag: &str, payload: &str) -> Vec<u8> {
    fn varint(mut n: u64, out: &mut Vec<u8>) {
        loop {
            if n & !0x7f == 0 {
                out.push(n as u8);
                break;
            }
            out.push(((n & 0x7f) as u8) | 0x80);
            n >>= 7;
        }
    }
    fn zigzag(v: i64) -> u64 {
        ((v << 1) ^ (v >> 63)) as u64
    }
    let mut out = Vec::with_capacity(128);
    varint(zigzag(id as i64), &mut out);
    varint(zigzag(ts), &mut out);
    out.extend_from_slice(&value.to_le_bytes());
    varint(zigzag(tag.len() as i64), &mut out);
    out.extend_from_slice(tag.as_bytes());
    varint(zigzag(payload.len() as i64), &mut out);
    out.extend_from_slice(payload.as_bytes());
    out
}

fn proto_encode(id: u64, ts: i64, value: f64, tag: &str, payload: &str) -> Vec<u8> {
    fn varint(mut n: u64, out: &mut Vec<u8>) {
        loop {
            if n & !0x7f == 0 {
                out.push(n as u8);
                break;
            }
            out.push(((n & 0x7f) as u8) | 0x80);
            n >>= 7;
        }
    }
    let mut out = Vec::with_capacity(128);
    out.push(0x08);
    varint(id, &mut out);
    out.push(0x10);
    varint(ts as u64, &mut out);
    out.push(0x19);
    out.extend_from_slice(&value.to_le_bytes());
    out.push(0x22);
    varint(tag.len() as u64, &mut out);
    out.extend_from_slice(tag.as_bytes());
    out.push(0x2a);
    varint(payload.len() as u64, &mut out);
    out.extend_from_slice(payload.as_bytes());
    out
}

fn confluent_frame(schema_id: u32, body: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(5 + body.len());
    out.push(0x00);
    out.extend_from_slice(&schema_id.to_be_bytes());
    out.extend_from_slice(body);
    out
}

async fn register_schema(
    client: &reqwest::Client,
    sr_url: &str,
    subject: &str,
    schema_type: &str,
    schema: &str,
) -> u32 {
    let url = format!("{sr_url}/subjects/{subject}/versions");
    for attempt in 0..30 {
        let res = client
            .post(&url)
            .header("content-type", "application/json")
            .body(
                serde_json::to_vec(&json!({"schemaType": schema_type, "schema": schema})).unwrap(),
            )
            .send()
            .await;
        if let Ok(resp) = res {
            if resp.status().is_success() {
                let body: serde_json::Value =
                    serde_json::from_slice(&resp.bytes().await.unwrap()).unwrap();
                return body["id"].as_u64().unwrap() as u32;
            }
            let status = resp.status();
            let text = resp.text().await.unwrap_or_default();
            eprintln!("[kafka] регистрация {subject} отказ {status}: {text}");
        }
        tokio::time::sleep(Duration::from_millis(500 * (attempt + 1))).await;
    }
    panic!("не удалось зарегистрировать схему {subject}");
}

async fn ensure_topic(brokers: &str, topic: &str) {
    let admin: AdminClient<DefaultClientContext> = ClientConfig::new()
        .set("bootstrap.servers", brokers)
        .create()
        .unwrap();
    for _ in 0..20 {
        let new_topic = NewTopic::new(topic, 2, TopicReplication::Fixed(1))
            .set("retention.ms", "1800000")
            .set("retention.bytes", "536870912");
        match admin
            .create_topics(
                &[new_topic],
                &AdminOptions::new().request_timeout(Some(Duration::from_secs(5))),
            )
            .await
        {
            Ok(results) => {
                let mut ok = true;
                for r in results {
                    if let Err((_, code)) = r
                        && code != rdkafka::error::RDKafkaErrorCode::TopicAlreadyExists
                    {
                        eprintln!("[kafka] создание топика {topic}: {code:?}");
                        ok = false;
                    }
                }
                if ok {
                    return;
                }
            }
            Err(err) => eprintln!("[kafka] AdminClient: {err}"),
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
    panic!("топик {topic} не создан");
}

async fn run_kafka(brokers: String, sr_url: String, per_topic_per_sec: u64) {
    let client = reqwest::Client::new();
    let avro_def = r#"{"type":"record","name":"SoakEvent","namespace":"soak","fields":[{"name":"id","type":"long"},{"name":"ts","type":"long"},{"name":"value","type":"double"},{"name":"tag","type":"string"},{"name":"payload","type":"string"}]}"#;
    let proto_def = r#"syntax = "proto3"; package soak; message SoakEvent { uint64 id = 1; int64 ts = 2; double value = 3; string tag = 4; string payload = 5; }"#;
    ensure_topic(&brokers, "soak-avro").await;
    ensure_topic(&brokers, "soak-proto").await;
    let avro_id = register_schema(&client, &sr_url, "soak-avro-value", "AVRO", avro_def).await;
    let proto_id =
        register_schema(&client, &sr_url, "soak-proto-value", "PROTOBUF", proto_def).await;
    eprintln!("[kafka] схемы зарегистрированы: avro_id={avro_id}, proto_id={proto_id}");

    let producer: FutureProducer = ClientConfig::new()
        .set("bootstrap.servers", &brokers)
        .set("queue.buffering.max.messages", "100000")
        .set("batch.num.messages", "500")
        .set("linger.ms", "20")
        .set("compression.type", "lz4")
        .create()
        .unwrap();

    let sent = Arc::new(AtomicU64::new(0));
    let confirmed = Arc::new(AtomicU64::new(0));
    let errors = Arc::new(AtomicU64::new(0));
    let mut in_flight = FuturesUnordered::new();
    let start = Instant::now();
    let mut ticker = tokio::time::interval(Duration::from_secs(15));
    let mut seq = 0u64;
    let mut rng = XorShift(0xFEED_FACE_CAFE_BEEF);
    let mut buf = String::new();

    loop {
        tokio::select! {
            _ = shutdown_signal() => {
                eprintln!("[kafka] остановка, отправлено={} подтверждено={} ошибок={}", sent.load(Ordering::Relaxed), confirmed.load(Ordering::Relaxed), errors.load(Ordering::Relaxed));
                while let Some(res) = in_flight.next().await {
                    match res {
                        Ok(Ok(_)) => { confirmed.fetch_add(1, Ordering::Relaxed); }
                        _ => { errors.fetch_add(1, Ordering::Relaxed); }
                    }
                }
                let _ = producer.flush(Duration::from_secs(10));
                eprintln!("[kafka] ФИНАЛ: отправлено={} подтверждено={} ошибок={}", sent.load(Ordering::Relaxed), confirmed.load(Ordering::Relaxed), errors.load(Ordering::Relaxed));
                return;
            }
            Some(res) = in_flight.next(), if !in_flight.is_empty() => {
                match res {
                    Ok(Ok(_)) => { confirmed.fetch_add(1, Ordering::Relaxed); }
                    _ => { errors.fetch_add(1, Ordering::Relaxed); }
                }
            }
            _ = ticker.tick() => {
                let n = sent.load(Ordering::Relaxed);
                let c = confirmed.load(Ordering::Relaxed);
                let secs = start.elapsed().as_secs_f64();
                eprintln!("[kafka] t={secs:.0}s enqueued={n} confirmed={c} ({:.0} msg/s) errors={}", c as f64 / secs, errors.load(Ordering::Relaxed));
            }
            _ = tokio::time::sleep(Duration::from_millis(100)) => {
                let batch_n = (per_topic_per_sec / 10).max(1);
                for _ in 0..batch_n {
                    seq += 1;
                    let id = 3_000_000_000_000_000 + seq;
                    let ts = now_ms();
                    buf.clear();
                    rng.fill_alpha(&mut buf, 40);
                    let tag = ["alpha", "beta", "gamma", "delta"][(seq as usize) % 4];
                    let body = avro_encode(id, ts, seq as f64 * 2.5, tag, &buf);
                    let framed = confluent_frame(avro_id, &body);
                    let key = id.to_string();
                    match producer.send_result(
                        FutureRecord::to("soak-avro").key(key.as_bytes()).payload(framed.as_slice()),
                    ) {
                        Ok(fut) => { in_flight.push(fut); }
                        Err((err, _)) => {
                            errors.fetch_add(1, Ordering::Relaxed);
                            if errors.load(Ordering::Relaxed) % 50 == 1 {
                                eprintln!("[kafka] ошибка постановки avro: {err}");
                            }
                        }
                    }
                    let body = proto_encode(id, ts, seq as f64 * 3.5, tag, &buf);
                    let mut framed = confluent_frame(proto_id, &body);
                    // Confluent Protobuf message indexes: оптимизированная форма [0] = 0x00.
                    framed.insert(5, 0x00);
                    match producer.send_result(
                        FutureRecord::to("soak-proto").key(key.as_bytes()).payload(framed.as_slice()),
                    ) {
                        Ok(fut) => { in_flight.push(fut); }
                        Err((err, _)) => {
                            errors.fetch_add(1, Ordering::Relaxed);
                            if errors.load(Ordering::Relaxed) % 50 == 1 {
                                eprintln!("[kafka] ошибка постановки proto: {err}");
                            }
                        }
                    }
                    sent.fetch_add(2, Ordering::Relaxed);
                }
            }
        }
    }
}

#[tokio::main(flavor = "multi_thread", worker_threads = 4)]
async fn main() {
    let cli = Cli::parse();
    match cli.cmd {
        Cmd::Http {
            url,
            table,
            workers,
            rows,
            interval_ms,
        } => {
            run_http(url, table, workers, rows, interval_ms).await;
        }
        Cmd::StreamNode {
            dir,
            listen,
            edge_url,
            otel_endpoint,
            rows,
            interval_ms,
        } => {
            run_stream_node(dir, listen, edge_url, otel_endpoint, rows, interval_ms).await;
        }
        Cmd::Kafka {
            brokers,
            sr_url,
            per_topic_per_sec,
        } => {
            run_kafka(brokers, sr_url, per_topic_per_sec).await;
        }
    }
}
