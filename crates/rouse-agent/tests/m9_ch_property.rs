//! Живой property-roundtrip M9: генерация батчей (пустые, 1 строка, срезы, границы чисел,
//! NULL, Unicode, вложенные массивы) -> `WalOutbox` -> переоткрытие WAL без registry ->
//! `DeliveryLoop` + `ClickHouseHttpEgress` (Native/zstd и RowBinary/lz4) -> сверка `SELECT`
//! значений в живом ClickHouse 25.8.

#![cfg(feature = "clickhouse")]

use std::process::{Command, Stdio};
use std::sync::Arc;
use std::time::Duration;

use arrow_array::types::{Float32Type, Float64Type, Int32Type, UInt8Type};
use arrow_array::{
    ArrayRef, BooleanArray, Date32Array, Decimal128Array, FixedSizeBinaryArray, GenericListArray,
    Int64Array, ListArray, PrimitiveArray, RecordBatch, StringArray, TimestampMicrosecondArray,
    TimestampMillisecondArray, TimestampSecondArray, UInt64Array,
};
use arrow_buffer::{Buffer, OffsetBufferBuilder};
use arrow_schema::{DataType, Field, Schema};
use rouse_agent::ch_http::{ClickHouseHttpConfig, ClickHouseHttpEgress};
use rouse_agent::delivery::{DeliveryConfig, DeliveryLoop};
use rouse_codec::arrow::{arrow_schema_for, encode_arrow_ipc};
use rouse_core::{
    BatchId, BatchMetadata, BundleHash, ColumnMapping, Compression, Generation, PayloadFormat,
    RouteTarget, SchemaDefinition, SchemaFormat, SchemaId,
};
use rouse_store::{Durability, InMemoryOutbox, NewOutboxEntry, Outbox, WalConfig, WalOutbox};
use serde_json::{Value, json};
use tempfile::TempDir;
use tokio_util::sync::CancellationToken;

struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }
    fn range(&mut self, upper: usize) -> usize {
        (self.next() % upper as u64) as usize
    }
    fn boolean(&mut self) -> bool {
        self.next() & 1 == 1
    }
    fn pick_str(&mut self) -> String {
        const SAMPLES: &[&str] = &[
            "",
            "a",
            "Привет, мир!",
            "🚀 \0 \n \t",
            "日本語",
            "ключ с кавычкой ' и слэшем \\",
        ];
        if self.range(10) == 0 {
            "x".repeat(600)
        } else {
            SAMPLES[self.range(SAMPLES.len())].to_owned()
        }
    }
}

fn schema_definition() -> SchemaDefinition {
    let col = |name: &str, ch: &str, nullable: bool| ColumnMapping {
        source_path: name.to_owned(),
        ch_column: name.to_owned(),
        ch_type: ch.to_owned(),
        nullable,
    };
    SchemaDefinition {
        id: SchemaId(1),
        generation: Generation::INITIAL,
        format: SchemaFormat::JsonSchema,
        subject: "events".into(),
        version: 1,
        definition: r#"{"type":"object"}"#.into(),
        columns: vec![
            col("seq", "UInt64", false),
            col("u64", "UInt64", false),
            col("i64", "Nullable(Int64)", true),
            col("f32", "Float32", false),
            col("f64", "Float64", false),
            col("b", "Bool", false),
            col("s", "String", false),
            col("lc", "LowCardinality(String)", false),
            col("lcn", "LowCardinality(Nullable(String))", true),
            col("d32", "Date32", false),
            col("dt", "DateTime64(0)", false),
            col("dt64", "DateTime64(3, 'UTC')", false),
            col("dt_tz", "Nullable(DateTime64(6, 'Asia/Tokyo'))", true),
            col("dec", "Decimal(18, 3)", false),
            col("dec128", "Decimal(38, 10)", false),
            col("arr", "Array(Nullable(Int32))", false),
            col("narr", "Array(Array(UInt8))", false),
            col("fixed", "FixedString(4)", false),
            col("fixed16", "FixedString(16)", false),
            col("s_last", "String", false),
            col("opt", "Nullable(String)", true),
        ],
    }
}

struct Row {
    seq: u64,
    u64: u64,
    i64: Option<i64>,
    f32: f32,
    f64: f64,
    b: bool,
    s: String,
    lc: String,
    lcn: Option<String>,
    d32: i32,
    dt: i64,
    dt64: i64,
    dt_tz: Option<i64>,
    dec: i128,
    dec128: i128,
    arr: Vec<Option<i32>>,
    narr: Vec<Vec<u8>>,
    fixed: Vec<u8>,
    fixed16: Vec<u8>,
    s_last: String,
    opt: Option<String>,
}

impl Row {
    fn expected_values(&self) -> Vec<Value> {
        let fixed_str = String::from_utf8_lossy(&self.fixed).into_owned();
        let fixed16_str = String::from_utf8_lossy(&self.fixed16).into_owned();
        vec![
            json!(self.seq),
            json!(self.u64),
            self.i64.map_or(Value::Null, |v| json!(v)),
            json!(self.f32),
            json!(self.f64),
            json!(self.b),
            json!(self.s),
            json!(self.lc),
            self.lcn.clone().map_or(Value::Null, |v| json!(v)),
            json!(format_timestamp(self.d32 as i64 * 86_400)[..10]),
            json!(format_timestamp(self.dt)),
            json!(format!(
                "{}.{}",
                format_timestamp(self.dt64.div_euclid(1_000)),
                format!("{:03}", self.dt64.rem_euclid(1_000))
            )),
            self.dt_tz.map_or(Value::Null, |v| {
                json!(format!(
                    "{}.{}",
                    format_timestamp(v.div_euclid(1_000_000) + 9 * 3600),
                    format!("{:06}", v.rem_euclid(1_000_000))
                ))
            }),
            serde_json::from_str(&format_decimal(self.dec, 3)).unwrap(),
            serde_json::from_str(&format_decimal(self.dec128, 10)).unwrap(),
            json!(self.arr),
            json!(self.narr),
            json!(fixed_str),
            json!(fixed16_str),
            json!(self.s_last),
            self.opt.clone().map_or(Value::Null, |v| json!(v)),
        ]
    }
}

fn format_decimal(v: i128, scale: u32) -> String {
    let neg = v < 0;
    let abs = v.unsigned_abs();
    let div = 10u128.pow(scale);
    let (ip, fp) = (abs / div, abs % div);
    if neg {
        format!("-{ip}.{fp:0width$}", width = scale as usize)
    } else {
        format!("{ip}.{fp:0width$}", width = scale as usize)
    }
}

fn format_timestamp(ticks: i64) -> String {
    let days = ticks.div_euclid(86_400);
    let secs = ticks.rem_euclid(86_400);
    let (y, m, d) = civil_from_days(days);
    format!(
        "{y:04}-{m:02}-{d:02} {:02}:{:02}:{:02}",
        secs / 3600,
        (secs % 3600) / 60,
        secs % 60
    )
}

fn civil_from_days(z: i64) -> (i64, u32, u32) {
    let z = z + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = (z - era * 146_097) as u64;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146_096) / 365;
    let y = (yoe as i64) + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = if m <= 2 { y + 1 } else { y };
    (y, m as u32, d as u32)
}

fn make_batch(rng: &mut Rng, rows: usize) -> (RecordBatch, Vec<Row>) {
    let mut expected = Vec::with_capacity(rows);
    for idx in 0..rows {
        let boundary = idx % 4 == 0;
        let mut fixed16 = [0u8; 16];
        fixed16[..8].copy_from_slice(&rng.next().to_le_bytes());
        fixed16[8..].copy_from_slice(&rng.next().to_le_bytes());
        let mut fixed = [0u8; 4];
        let fb = rng.pick_str().into_bytes();
        let n = 4.min(fb.len());
        fixed[..n].copy_from_slice(&fb[..n]);
        expected.push(Row {
            seq: rng.next(),
            u64: if boundary { u64::MAX } else { rng.next() },
            i64: match idx % 3 {
                0 => None,
                1 if boundary => Some(i64::MIN),
                1 => Some(i64::MAX),
                _ => Some(rng.next() as i64),
            },
            f32: if boundary { -1.5 } else { 1.25 * (idx as f32) },
            f64: if boundary { 0.0 } else { 0.5 * (idx as f64) },
            b: rng.boolean(),
            s: rng.pick_str(),
            lc: rng.pick_str(),
            lcn: if rng.range(3) == 0 {
                None
            } else {
                Some(rng.pick_str())
            },
            d32: 19_723 + idx as i32,
            dt: 1_705_320_600 + idx as i64 * 60,
            dt64: 1_705_320_600_123 + idx as i64 * 1000,
            dt_tz: if rng.boolean() {
                None
            } else {
                Some(1_705_320_600_123_456 + idx as i64 * 1_000_000)
            },
            dec: if boundary {
                -99_999_999_999_999_999
            } else {
                123_456_789
            },
            dec128: if boundary {
                i128::MAX / 1_000_000
            } else {
                -42_000_000_000_123_i128
            },
            arr: (0..rng.range(5))
                .map(|i| {
                    if i == 0 {
                        None
                    } else {
                        Some(i32::MIN + idx as i32)
                    }
                })
                .collect(),
            narr: (0..rng.range(4))
                .map(|_| (0..rng.range(5)).map(|_| rng.next() as u8).collect())
                .collect(),
            fixed: fixed.to_vec(),
            fixed16: fixed16.to_vec(),
            s_last: rng.pick_str(),
            opt: if rng.range(3) == 0 {
                None
            } else if boundary {
                Some(String::new())
            } else {
                Some(rng.pick_str())
            },
        });
    }

    let cols: Vec<ArrayRef> = vec![
        Arc::new(UInt64Array::from_iter_values(
            expected.iter().map(|r| r.seq),
        )),
        Arc::new(UInt64Array::from_iter_values(
            expected.iter().map(|r| r.u64),
        )),
        Arc::new(Int64Array::from_iter(expected.iter().map(|r| r.i64))),
        Arc::new(PrimitiveArray::<Float32Type>::from_iter_values(
            expected.iter().map(|r| r.f32),
        )),
        Arc::new(PrimitiveArray::<Float64Type>::from_iter_values(
            expected.iter().map(|r| r.f64),
        )),
        Arc::new(BooleanArray::from_iter(expected.iter().map(|r| r.b))),
        Arc::new(StringArray::from_iter_values(
            expected.iter().map(|r| r.s.clone()),
        )),
        Arc::new(StringArray::from_iter_values(
            expected.iter().map(|r| r.lc.clone()),
        )),
        Arc::new(StringArray::from_iter(
            expected.iter().map(|r| r.lcn.clone()),
        )),
        Arc::new(Date32Array::from_iter_values(
            expected.iter().map(|r| r.d32),
        )),
        Arc::new(TimestampSecondArray::from_iter_values(
            expected.iter().map(|r| r.dt),
        )),
        Arc::new(
            TimestampMillisecondArray::from_iter_values(expected.iter().map(|r| r.dt64))
                .with_timezone("UTC"),
        ),
        Arc::new(
            TimestampMicrosecondArray::from_iter(expected.iter().map(|r| r.dt_tz))
                .with_timezone("Asia/Tokyo"),
        ),
        Arc::new(
            Decimal128Array::from_iter_values(expected.iter().map(|r| r.dec))
                .with_precision_and_scale(18, 3)
                .unwrap(),
        ),
        Arc::new(
            Decimal128Array::from_iter_values(expected.iter().map(|r| r.dec128))
                .with_precision_and_scale(38, 10)
                .unwrap(),
        ),
        Arc::new(ListArray::from_iter_primitive::<Int32Type, _, _>(
            expected.iter().map(|r| Some(r.arr.clone())),
        )),
        Arc::new(build_nested(
            &expected.iter().map(|r| r.narr.clone()).collect::<Vec<_>>(),
        )),
        Arc::new(
            FixedSizeBinaryArray::try_new(
                4,
                Buffer::from_vec(expected.iter().flat_map(|r| r.fixed.clone()).collect()),
                None,
            )
            .unwrap(),
        ),
        Arc::new(
            FixedSizeBinaryArray::try_new(
                16,
                Buffer::from_vec(expected.iter().flat_map(|r| r.fixed16.clone()).collect()),
                None,
            )
            .unwrap(),
        ),
        Arc::new(StringArray::from_iter_values(
            expected.iter().map(|r| r.s_last.clone()),
        )),
        Arc::new(StringArray::from_iter(
            expected.iter().map(|r| r.opt.clone()),
        )),
    ];
    (
        RecordBatch::try_new(arrow_schema_for(&schema_definition()).unwrap(), cols).unwrap(),
        expected,
    )
}

fn build_nested(rows: &[Vec<Vec<u8>>]) -> GenericListArray<i32> {
    let mut outer_off = OffsetBufferBuilder::<i32>::new(rows.len());
    let mut inner_off = OffsetBufferBuilder::<i32>::new(0);
    let mut flat = Vec::new();
    for outer in rows {
        for inner in outer {
            flat.extend_from_slice(inner);
            inner_off.push_length(inner.len());
        }
        outer_off.push_length(outer.len());
    }
    let inner = GenericListArray::<i32>::try_new(
        Arc::new(Field::new("item", DataType::UInt8, true)),
        inner_off.finish(),
        Arc::new(PrimitiveArray::<UInt8Type>::from(flat)),
        None,
    )
    .unwrap();
    GenericListArray::<i32>::try_new(
        Arc::new(Field::new(
            "item",
            DataType::List(Arc::new(Field::new("item", DataType::UInt8, true))),
            true,
        )),
        outer_off.finish(),
        Arc::new(inner),
        None,
    )
    .unwrap()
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
async fn live_clickhouse_roundtrip_from_reopened_wal_without_registry() {
    if !docker_available() {
        eprintln!("SKIP: docker или образ clickhouse/clickhouse-server:25.8 недоступен");
        return;
    }
    let Some(ch) = ChContainer::start("rouse_prop") else {
        eprintln!("SKIP: не удалось запустить ClickHouse");
        return;
    };
    let ddl = "CREATE TABLE rouse_prop.events (seq UInt64, u64 UInt64, i64 Nullable(Int64), f32 Float32, f64 Float64, b Bool, s String, lc LowCardinality(String), lcn LowCardinality(Nullable(String)), d32 Date32, dt DateTime64(0), dt64 DateTime64(3, 'UTC'), dt_tz Nullable(DateTime64(6, 'Asia/Tokyo')), dec Decimal(18, 3), dec128 Decimal(38, 10), arr Array(Nullable(Int32)), narr Array(Array(UInt8)), fixed FixedString(4), fixed16 FixedString(16), s_last String, opt Nullable(String)) ENGINE = MergeTree ORDER BY seq";
    let (status, body) = ch.http(ddl);
    assert_eq!(status, 200, "{body}");

    let mut rng = Rng(0xA11CE);
    let mut batches: Vec<RecordBatch> = Vec::new();
    let mut expected: Vec<Vec<Value>> = Vec::new();
    let (empty, _) = make_batch(&mut rng, 0);
    batches.push(empty);
    let (single, e1) = make_batch(&mut rng, 1);
    expected.extend(e1.iter().map(Row::expected_values));
    batches.push(single);
    let (wide, ew) = make_batch(&mut rng, 64);
    let sliced = wide.slice(5, 37);
    expected.extend(ew[5..42].iter().map(Row::expected_values));
    batches.push(sliced);
    let (large, el) = make_batch(&mut rng, 500);
    expected.extend(el.iter().map(Row::expected_values));
    batches.push(large);
    for _ in 0..8 {
        let rows = rng.range(80);
        let (b, e) = make_batch(&mut rng, rows);
        expected.extend(e.iter().map(Row::expected_values));
        batches.push(b);
    }
    expected.sort_by(|a, b| a[0].as_u64().cmp(&b[0].as_u64()));

    for (table, format, compression) in [
        (
            "native",
            PayloadFormat::Native,
            Compression::Zstd { level: 3 },
        ),
        ("rowbinary", PayloadFormat::RowBinary, Compression::Lz4),
    ] {
        let (status, body) = ch.http(&format!(
            "CREATE TABLE rouse_prop.{table} AS rouse_prop.events ENGINE = MergeTree ORDER BY seq"
        ));
        assert_eq!(status, 200, "{body}");
        let wal_dir = TempDir::new().unwrap();
        let outbox = WalOutbox::open(WalConfig::new(wal_dir.path(), 256 << 20))
            .await
            .unwrap();
        for batch in &batches {
            let meta = BatchMetadata {
                batch_id: BatchId::new(),
                bundle_hash: BundleHash::ZERO,
                schema_id: SchemaId(7),
                schema_generation: Generation::INITIAL,
                route_generation: Generation::INITIAL,
                stream: format!("rouse_prop.{table}"),
                target: RouteTarget::DefaultPool,
                format: PayloadFormat::ArrowIpc,
                compression: Compression::None,
                row_count: batch.num_rows() as u64,
                uncompressed_bytes: 0,
                created_at_unix_ms: 1,
                pinned_route: None,
            };
            outbox
                .append(NewOutboxEntry {
                    metadata: meta,
                    payload: encode_arrow_ipc(batch).unwrap(),
                    durability: Durability::GroupSync,
                    table_quota: rouse_store::TableQuota::default(),
                    #[cfg(feature = "otel")]
                    trace_context: None,
                    columns: Vec::new(),
                    body_kind: rouse_store::BodyKind::default(),
                })
                .await
                .unwrap();
        }
        outbox.shutdown().await.unwrap();
        drop(outbox);
        let reopened = Arc::new(
            WalOutbox::open(WalConfig::new(wal_dir.path(), 256 << 20))
                .await
                .unwrap(),
        );
        assert_eq!(
            reopened.checkpoint().await.unwrap().pending_count,
            batches.len() as u64
        );

        let mut cfg = ClickHouseHttpConfig::new(
            format!("http://127.0.0.1:{}", ch.port),
            "default",
            "rouse-test",
        );
        cfg.request_timeout = Duration::from_secs(15);
        let egress = Arc::new(ClickHouseHttpEgress::new(cfg).unwrap());
        let cancel = CancellationToken::new();
        let stats = {
            let loop_ = DeliveryLoop::new(
                reopened.clone(),
                egress,
                DeliveryConfig {
                    max_concurrency: 2,
                    output_format: format,
                    compression,
                    idle_poll_interval: Duration::from_millis(5),
                    ..Default::default()
                },
                cancel.clone(),
            )
            .unwrap();
            let s = loop_.stats();
            tokio::spawn(loop_.run());
            s
        };
        for _ in 0..600 {
            if stats.delivered() == batches.len() as u64 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        cancel.cancel();
        assert_eq!(
            stats.delivered(),
            batches.len() as u64,
            "формат {table}: retries={}, dlq={}, outbox_errors={}",
            stats.retries(),
            stats.dlq(),
            stats.outbox_errors()
        );
        assert_eq!(stats.dlq(), 0);

        let (status, body) = ch.http(&format!(
            "SELECT * FROM rouse_prop.{table} ORDER BY seq FORMAT JSONEachRow"
        ));
        assert_eq!(status, 200, "{body}");
        let actual: Vec<Value> = body
            .lines()
            .filter(|l| !l.trim().is_empty())
            .map(|l| serde_json::from_str::<Value>(l).unwrap())
            .collect();
        assert_eq!(
            actual.len(),
            all_rows(&batches),
            "формат {table}: число строк"
        );
        let keys = schema_definition()
            .columns
            .iter()
            .map(|c| c.ch_column.clone())
            .collect::<Vec<_>>();
        assert_eq!(actual.len(), expected.len());
        for (row_idx, (got, want)) in actual.iter().zip(&expected).enumerate() {
            for (key, w) in keys.iter().zip(want) {
                if key == "f32" || key == "f64" {
                    assert_eq!(
                        got[key].as_f64(),
                        w.as_f64(),
                        "несовпадение {key} в {table}"
                    );
                } else {
                    assert_eq!(
                        &got[key], w,
                        "несовпадение колонки {key} в {table} на строке {row_idx} (seq={}, want_seq={})",
                        got["seq"], want[0]
                    );
                }
            }
        }
    }
}

fn all_rows(batches: &[RecordBatch]) -> usize {
    batches.iter().map(RecordBatch::num_rows).sum()
}

use rouse_codec::ch_type::CH_TYPE_METADATA_KEY;
use rouse_codec::clickhouse::encode_native;

/// Регрессия дефекта M9 #3: `encode_native` для `Nullable(String)` с NULL кодирует
/// нулевую строку (длину 0) для NULL-элементов, не падая с `"NULL в не-nullable колонке"`.
#[test]
fn nullable_string_null_repro() {
    let field = Field::new("opt", DataType::Utf8, true).with_metadata(
        [(
            CH_TYPE_METADATA_KEY.to_owned(),
            "Nullable(String)".to_owned(),
        )]
        .into_iter()
        .collect(),
    );
    let batch = RecordBatch::try_new(
        Arc::new(Schema::new(vec![field])),
        vec![Arc::new(StringArray::from(vec![None, Some("ok")]))],
    )
    .unwrap();
    let encoded =
        encode_native(&batch).expect("Nullable(String) с NULL должен кодироваться в Native");
    assert!(!encoded.is_empty());
}

/// Регрессия дефекта M9 #4: 0-строчный батч подтверждается доставленным сразу,
/// без HTTP-запроса к ClickHouse 25.8 (который отклоняет пустой Native с Code 62).
#[tokio::test]
async fn empty_native_batch_repro() {
    if !docker_available() {
        return;
    }
    let Some(ch) = ChContainer::start("rouse_empty") else {
        return;
    };
    let (s, b) = ch.http("CREATE TABLE rouse_empty.t (seq UInt64, lc LowCardinality(String), arr Array(Nullable(Int32))) ENGINE = MergeTree ORDER BY seq");
    assert_eq!(s, 200, "{b}");
    let mut rng = Rng(1);
    let (empty, _) = make_batch(&mut rng, 0);
    let sub = RecordBatch::try_new(
        empty.schema().project(&[0, 7, 15]).unwrap().into(),
        vec![
            empty.column(0).clone(),
            empty.column(7).clone(),
            empty.column(15).clone(),
        ],
    )
    .unwrap();
    let outbox = Arc::new(InMemoryOutbox::new(16 << 20));
    outbox
        .append(NewOutboxEntry {
            metadata: BatchMetadata {
                batch_id: BatchId::new(),
                bundle_hash: BundleHash::ZERO,
                schema_id: SchemaId(1),
                schema_generation: Generation::INITIAL,
                route_generation: Generation::INITIAL,
                stream: "rouse_empty.t".into(),
                target: RouteTarget::DefaultPool,
                format: PayloadFormat::ArrowIpc,
                compression: Compression::None,
                row_count: 0,
                uncompressed_bytes: 0,
                created_at_unix_ms: 1,
                pinned_route: None,
            },
            payload: encode_arrow_ipc(&sub).unwrap(),
            durability: Durability::Relaxed,
            table_quota: rouse_store::TableQuota::default(),
            #[cfg(feature = "otel")]
            trace_context: None,
            columns: Vec::new(),
            body_kind: rouse_store::BodyKind::default(),
        })
        .await
        .unwrap();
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
            max_concurrency: 1,
            output_format: PayloadFormat::Native,
            compression: Compression::Zstd { level: 3 },
            idle_poll_interval: Duration::from_millis(5),
            ..Default::default()
        },
        cancel.clone(),
    )
    .unwrap();
    let stats = loop_.stats();
    tokio::spawn(loop_.run());
    for _ in 0..200 {
        if stats.delivered() == 1 || stats.dlq() > 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    cancel.cancel();
    let dlq = outbox.dlq_entries().unwrap();
    assert_eq!(
        stats.delivered(),
        1,
        "0-строчный батч должен доставляться без ошибки, dlq={dlq:?}"
    );
    assert!(dlq.is_empty());
}
