//! Измерение end-to-end латентности и пропускной способности M9:
//! `WalOutbox` (append + reopen) -> `DeliveryLoop` -> `ClickHouseHttpEgress` -> ClickHouse 25.8.
//!
//! Запуск: `cargo test -p rouse-agent --release --test m9_e2e_bench --all-features -- --ignored --nocapture`

#![cfg(feature = "clickhouse")]

use std::process::{Command, Stdio};
use std::sync::Arc;
use std::time::{Duration, Instant};

use arrow_array::{
    ArrayRef, Int64Array, RecordBatch, StringArray, TimestampMillisecondArray, UInt64Array,
};
use arrow_schema::{DataType, Field, Schema, TimeUnit};
use rouse_agent::ch_http::{ClickHouseHttpConfig, ClickHouseHttpEgress};
use rouse_agent::delivery::{DeliveryConfig, DeliveryLoop};
use rouse_codec::arrow::encode_arrow_ipc;
use rouse_codec::ch_type::CH_TYPE_METADATA_KEY;
use rouse_core::{
    BatchId, BatchMetadata, BundleHash, Compression, Generation, PayloadFormat, RouteTarget,
    SchemaId,
};
use rouse_store::{Durability, NewOutboxEntry, Outbox, WalConfig, WalOutbox};
use tempfile::TempDir;
use tokio_util::sync::CancellationToken;

fn field(name: &str, ty: DataType, ch: &str) -> Field {
    Field::new(name, ty, false).with_metadata(
        [(CH_TYPE_METADATA_KEY.to_owned(), ch.to_owned())]
            .into_iter()
            .collect(),
    )
}

fn bench_batch(start: u64, rows: usize) -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        field("id", DataType::UInt64, "UInt64"),
        field("val", DataType::Int64, "Int64"),
        field("s", DataType::Utf8, "String"),
        field(
            "ts",
            DataType::Timestamp(TimeUnit::Millisecond, Some("UTC".into())),
            "DateTime64(3, 'UTC')",
        ),
    ]));
    let cols: Vec<ArrayRef> = vec![
        Arc::new(UInt64Array::from(
            (start..start + rows as u64).collect::<Vec<_>>(),
        )),
        Arc::new(Int64Array::from(
            (0..rows as i64).map(|i| i * 31 - 7).collect::<Vec<_>>(),
        )),
        Arc::new(StringArray::from(
            (0..rows)
                .map(|i| format!("event_{}", (start + i as u64) % 500))
                .collect::<Vec<_>>(),
        )),
        Arc::new(
            TimestampMillisecondArray::from(
                (0..rows)
                    .map(|i| 1_700_000_000_000 + i as i64)
                    .collect::<Vec<_>>(),
            )
            .with_timezone("UTC".to_owned()),
        ),
    ];
    RecordBatch::try_new(schema, cols).unwrap()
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
    fn start(db: &str) -> Option<Self> {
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
                &format!("CLICKHOUSE_DB={db}"),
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
        let c = Self { id, port };
        for _ in 0..120 {
            if c.http("SELECT 1").0 == 200 {
                return Some(c);
            }
            std::thread::sleep(Duration::from_millis(250));
        }
        None
    }

    fn http(&self, query: &str) -> (u16, String) {
        let url = format!("http://127.0.0.1:{}/?query={}", self.port, urlencode(query));
        let auth = format!(
            "Authorization: Basic {}",
            base64_basic(b"default:rouse-test")
        );
        let Ok(out) = Command::new("curl")
            .args([
                "-sS",
                "-o",
                "-",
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
        else {
            return (0, String::new());
        };
        let text = String::from_utf8_lossy(&out.stdout);
        let Some((body, status)) = text.rsplit_once('\n') else {
            return (0, text.into_owned());
        };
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

fn urlencode(s: &str) -> String {
    let mut out = String::new();
    for b in s.bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'_' | b'.' | b'-' | b' ') {
            if b == b' ' {
                out.push_str("%20");
            } else {
                out.push(char::from(b));
            }
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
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

#[tokio::test]
#[ignore = "ручной замер производительности WAL -> HTTP -> ClickHouse 25.8"]
async fn e2e_latency_and_throughput() {
    if !docker_available() {
        eprintln!("SKIP: docker недоступен");
        return;
    }
    let Some(ch) = ChContainer::start("rouse_bench") else {
        eprintln!("SKIP: контейнер не поднялся");
        return;
    };
    let (s, b) = ch.http("CREATE TABLE rouse_bench.events (id UInt64, val Int64, s String, ts DateTime64(3, 'UTC')) ENGINE = MergeTree ORDER BY id");
    assert_eq!(s, 200, "{b}");

    let rows_per_batch = 1_000usize;
    let total_batches = 100usize;
    let batch = bench_batch(0, rows_per_batch);
    let ipc = encode_arrow_ipc(&batch).unwrap();
    let native_len = rouse_codec::clickhouse::encode_native(&batch)
        .unwrap()
        .len();

    for (table, format, compression, concurrency) in [
        (
            "lat_native",
            PayloadFormat::Native,
            Compression::Zstd { level: 3 },
            1,
        ),
        ("lat_rb", PayloadFormat::RowBinary, Compression::Lz4, 1),
        (
            "bulk_native",
            PayloadFormat::Native,
            Compression::Zstd { level: 3 },
            8,
        ),
        ("bulk_rb", PayloadFormat::RowBinary, Compression::Lz4, 8),
    ] {
        let (s, b) = ch.http(&format!(
            "CREATE TABLE rouse_bench.{table} AS rouse_bench.events ENGINE = MergeTree ORDER BY id"
        ));
        assert_eq!(s, 200, "{b}");
        let dir = TempDir::new().unwrap();
        let outbox = Arc::new(
            WalOutbox::open(WalConfig::new(dir.path(), 256 << 20))
                .await
                .unwrap(),
        );
        let egress = Arc::new(
            ClickHouseHttpEgress::new(ClickHouseHttpConfig::new(
                format!("http://127.0.0.1:{}", ch.port),
                "default",
                "rouse-test",
            ))
            .unwrap(),
        );
        let cancel = CancellationToken::new();
        let loop_ = DeliveryLoop::new(
            outbox.clone(),
            egress,
            DeliveryConfig {
                max_concurrency: concurrency,
                output_format: format,
                compression,
                idle_poll_interval: Duration::from_millis(2),
                ..Default::default()
            },
            cancel.clone(),
        )
        .unwrap();
        let stats = loop_.stats();
        tokio::spawn(loop_.run());

        let mut latencies = Vec::new();
        let started = Instant::now();
        for _i in 0..total_batches {
            let meta = BatchMetadata {
                batch_id: BatchId::new(),
                bundle_hash: BundleHash::ZERO,
                schema_id: SchemaId(1),
                schema_generation: Generation::INITIAL,
                route_generation: Generation::INITIAL,
                stream: format!("rouse_bench.{table}"),
                target: RouteTarget::DefaultPool,
                format: PayloadFormat::ArrowIpc,
                compression: Compression::None,
                row_count: rows_per_batch as u64,
                uncompressed_bytes: 0,
                created_at_unix_ms: 1,
                pinned_route: None,
            };
            let before = stats.delivered();
            let t0 = Instant::now();
            outbox
                .append(NewOutboxEntry {
                    metadata: meta,
                    payload: ipc.clone(),
                    durability: Durability::Relaxed,
                    table_quota: rouse_store::TableQuota::default(),
                    #[cfg(feature = "otel")]
                    trace_context: None,
                    columns: Vec::new(),
                    body_kind: rouse_store::BodyKind::default(),
                })
                .await
                .unwrap();
            for _ in 0..5_000 {
                if stats.delivered() > before {
                    break;
                }
                tokio::time::sleep(Duration::from_micros(200)).await;
            }
            latencies.push(t0.elapsed());
        }
        let elapsed = started.elapsed();
        cancel.cancel();
        latencies.sort_unstable();
        let total_rows = (rows_per_batch * total_batches) as f64;
        let secs = elapsed.as_secs_f64();
        let rows_s = total_rows / secs;
        let mib_s = (native_len * total_batches) as f64 / (1024.0 * 1024.0) / secs;
        let p = |q: f64| latencies[((latencies.len() - 1) as f64 * q).round() as usize];
        eprintln!(
            "E2E {table} ({format:?}, conc={concurrency}): rows={} rows_s={:.0} MiB_s={:.1} p50={:?} p95={:?} p99={:?}",
            total_rows,
            rows_s,
            mib_s,
            p(0.50),
            p(0.95),
            p(0.99)
        );
        let (s, body) = ch.http(&format!(
            "SELECT count() FROM rouse_bench.{table} FORMAT TSV"
        ));
        assert_eq!(s, 200);
        assert_eq!(body.trim(), total_rows.to_string());
    }
}
