//! Живые golden-тесты M9 против ClickHouse 25.8: сверка реальных значений из `SELECT`
//! для Native и RowBinary (Date32, Decimal32/64/128, DateTime64, FixedString, Array,
//! LowCardinality u8/u16/u32/Nullable, JSON Decimal с 38 значащими цифрами).

#![cfg(feature = "clickhouse")]

use std::sync::Arc;
use std::time::Duration;

use arrow_array::types::Int32Type;
use arrow_array::{
    ArrayRef, BooleanArray, Date32Array, Decimal128Array, FixedSizeBinaryArray, ListArray,
    RecordBatch, StringArray, TimestampMicrosecondArray, TimestampMillisecondArray,
    TimestampNanosecondArray, UInt64Array,
};
use arrow_buffer::{Buffer, NullBuffer};
use arrow_schema::{DataType, Field, Schema, TimeUnit};
use rouse_agent::ch_http::{ClickHouseHttpConfig, ClickHouseHttpEgress};
use rouse_agent::delivery::{DeliveryConfig, DeliveryLoop};
use rouse_codec::Decoder;
use rouse_codec::JsonCompiledSchema;
use rouse_codec::arrow::encode_arrow_ipc;
use rouse_codec::ch_type::CH_TYPE_METADATA_KEY;
use rouse_core::{
    BatchId, BatchMetadata, BundleHash, ColumnMapping, Compression, Generation, PayloadFormat,
    RouteTarget, SchemaDefinition, SchemaFormat, SchemaId,
};
use rouse_store::{Durability, InMemoryOutbox, NewOutboxEntry, Outbox};
use tokio_util::sync::CancellationToken;

fn docker_available() -> bool {
    std::process::Command::new("docker")
        .args(["image", "inspect", "clickhouse/clickhouse-server:25.8"])
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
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
        let out = std::process::Command::new("docker")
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
                "CLICKHOUSE_DB=rouse_golden",
                "clickhouse/clickhouse-server:25.8",
            ])
            .output()
            .ok()?;
        if !out.status.success() {
            return None;
        }
        let id = String::from_utf8(out.stdout).ok()?.trim().to_owned();
        let port_out = std::process::Command::new("docker")
            .args(["port", &id, "8123/tcp"])
            .output()
            .ok()?;
        let mapping = String::from_utf8(port_out.stdout).ok()?;
        let port = mapping.trim().rsplit_once(':')?.1.parse().ok()?;
        let container = Self { id, port };
        for _ in 0..120 {
            if container.http("SELECT 1").0 == 200 {
                return Some(container);
            }
            std::thread::sleep(Duration::from_millis(250));
        }
        None
    }

    fn url(&self) -> String {
        format!("http://127.0.0.1:{}", self.port)
    }

    fn http(&self, query: &str) -> (u16, String) {
        let url = format!("{}/?query={}", self.url(), urlencode(query));
        let auth = format!(
            "Authorization: Basic {}",
            base64_basic(b"default:rouse-test")
        );
        let resp = std::process::Command::new("curl")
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
            .output();
        let Ok(out) = resp else {
            return (0, String::new());
        };
        let text = String::from_utf8_lossy(&out.stdout);
        let Some((body_text, status)) = text.rsplit_once('\n') else {
            return (0, text.into_owned());
        };
        (status.trim().parse().unwrap_or(0), body_text.to_owned())
    }
}

impl Drop for ChContainer {
    fn drop(&mut self) {
        let _ = std::process::Command::new("docker")
            .args(["rm", "-f", &self.id])
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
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

fn field(name: &str, ty: DataType, nullable: bool, ch: &str) -> Field {
    Field::new(name, ty, nullable).with_metadata(
        [(CH_TYPE_METADATA_KEY.to_owned(), ch.to_owned())]
            .into_iter()
            .collect(),
    )
}

fn wide_batch() -> RecordBatch {
    let days = [-25567i32, -1, 0, 120529]; // 1900-01-01, 1969-12-31, 1970-01-01, 2299-12-31
    let d32 = [-99_999_999i128, -1, 0, 99_999_999];
    let d64 = [-999_999_999_999_999_999i128, -1, 0, 999_999_999_999_999_999];
    let d128 = [
        -999_999_999_999_999_999_999_999_999_999_999_999i128,
        -1,
        0,
        999_999_999_999_999_999_999_999_999_999_999_999i128,
    ];
    let lc_vals: Vec<String> = (0..4).map(|i| format!("u16_{i}")).collect();
    let lc_u32: Vec<String> = (0..4).map(|i| format!("u32_{i}")).collect();

    let mut fs_bytes = [0u8; 16];
    fs_bytes[..8].copy_from_slice(b"ab\0\0xyz\0");
    let fs_buf = Buffer::from_vec(fs_bytes.to_vec());
    let fs_nulls = NullBuffer::from_iter([true, true, false, true]);
    let fs = FixedSizeBinaryArray::try_new(4, fs_buf, Some(fs_nulls)).unwrap();

    let arr = ListArray::from_iter_primitive::<Int32Type, _, _>([
        Some(vec![Some(10), Some(20)]),
        Some(vec![]),
        Some(vec![Some(30), Some(40), Some(50)]),
        Some(vec![]),
    ]);

    let fields = vec![
        field("id", DataType::UInt64, false, "UInt64"),
        field("d", DataType::Date32, false, "Date32"),
        field("d32", DataType::Decimal128(9, 2), false, "Decimal(9, 2)"),
        field("d64", DataType::Decimal128(18, 3), false, "Decimal(18, 3)"),
        field("d128", DataType::Decimal128(38, 5), false, "Decimal(38, 5)"),
        field("d0", DataType::Decimal128(38, 0), false, "Decimal(38, 0)"),
        field(
            "ts3",
            DataType::Timestamp(TimeUnit::Millisecond, Some("UTC".into())),
            false,
            "DateTime64(3, 'UTC')",
        ),
        field(
            "ts6",
            DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
            false,
            "DateTime64(6, 'UTC')",
        ),
        field(
            "ts9",
            DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into())),
            false,
            "DateTime64(9, 'UTC')",
        ),
        field(
            "fs",
            DataType::FixedSizeBinary(4),
            true,
            "Nullable(FixedString(4))",
        ),
        field(
            "arr",
            DataType::List(Arc::new(Field::new("item", DataType::Int32, true))),
            false,
            "Array(Nullable(Int32))",
        ),
        field("lc16", DataType::Utf8, false, "LowCardinality(String)"),
        field("lc32", DataType::Utf8, false, "LowCardinality(String)"),
        field(
            "lcn",
            DataType::Utf8,
            true,
            "LowCardinality(Nullable(String))",
        ),
        field("b", DataType::Boolean, false, "Bool"),
    ];
    let cols: Vec<ArrayRef> = vec![
        Arc::new(UInt64Array::from(vec![1, 2, 3, 4])),
        Arc::new(Date32Array::from(days.to_vec())),
        Arc::new(
            Decimal128Array::from(d32.map(Some).to_vec())
                .with_precision_and_scale(9, 2)
                .unwrap(),
        ),
        Arc::new(
            Decimal128Array::from(d64.map(Some).to_vec())
                .with_precision_and_scale(18, 3)
                .unwrap(),
        ),
        Arc::new(
            Decimal128Array::from(d128.map(Some).to_vec())
                .with_precision_and_scale(38, 5)
                .unwrap(),
        ),
        Arc::new(
            Decimal128Array::from(vec![1_700_000_000_123i128, -1, 0, 42])
                .with_precision_and_scale(38, 0)
                .unwrap(),
        ),
        Arc::new(
            TimestampMillisecondArray::from(vec![1_700_000_000_123, -1, 0, 1_700_000_000_999])
                .with_timezone("UTC".to_owned()),
        ),
        Arc::new(
            TimestampMicrosecondArray::from(vec![
                1_700_000_000_123_456,
                -1,
                0,
                1_700_000_000_999_999,
            ])
            .with_timezone("UTC".to_owned()),
        ),
        Arc::new(
            TimestampNanosecondArray::from(vec![1_700_000_000_123_456_789, -1, 0, 42])
                .with_timezone("UTC".to_owned()),
        ),
        Arc::new(fs),
        Arc::new(arr),
        Arc::new(StringArray::from(lc_vals)),
        Arc::new(StringArray::from(lc_u32)),
        Arc::new(StringArray::from(vec![
            Some("a"),
            None,
            Some(""),
            Some("a"),
        ])),
        Arc::new(BooleanArray::from(vec![true, false, true, false])),
    ];
    RecordBatch::try_new(Arc::new(Schema::new(fields)), cols).unwrap()
}

async fn deliver_batch(
    ch: &ChContainer,
    table: &str,
    batch: &RecordBatch,
    format: PayloadFormat,
) -> (u64, u64, Vec<rouse_store::DlqEntry>) {
    let outbox = Arc::new(InMemoryOutbox::new(64 << 20));
    let ipc = encode_arrow_ipc(batch).unwrap();
    outbox
        .append(NewOutboxEntry {
            metadata: BatchMetadata {
                batch_id: BatchId::new(),
                bundle_hash: BundleHash::ZERO,
                schema_id: SchemaId(1),
                schema_generation: Generation::INITIAL,
                route_generation: Generation::INITIAL,
                stream: format!("rouse_golden.{table}"),
                target: RouteTarget::DefaultPool,
                format: PayloadFormat::ArrowIpc,
                compression: Compression::None,
                row_count: batch.num_rows() as u64,
                uncompressed_bytes: ipc.len() as u64,
                created_at_unix_ms: 1,
                pinned_route: None,
            },
            payload: ipc,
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
        ClickHouseHttpEgress::new(ClickHouseHttpConfig::new(ch.url(), "default", "rouse-test"))
            .unwrap(),
    );
    let cancel = CancellationToken::new();
    let loop_ = DeliveryLoop::new(
        outbox.clone(),
        egress,
        DeliveryConfig {
            max_concurrency: 1,
            output_format: format,
            compression: Compression::Zstd { level: 3 },
            idle_poll_interval: Duration::from_millis(5),
            ..Default::default()
        },
        cancel.clone(),
    )
    .unwrap();
    let stats = loop_.stats();
    let handle = tokio::spawn(loop_.run());
    for _ in 0..500 {
        if stats.delivered() == 1 || stats.dlq() > 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    cancel.cancel();
    handle.await.unwrap();
    (
        stats.delivered(),
        stats.retries() + stats.outbox_errors(),
        outbox.dlq_entries().unwrap(),
    )
}

#[tokio::test]
async fn clickhouse_25_8_live_golden_matrix() {
    if !docker_available() {
        eprintln!("SKIP: docker или образ clickhouse/clickhouse-server:25.8 недоступен");
        return;
    }
    let Some(ch) = ChContainer::start() else {
        eprintln!("SKIP: не удалось запустить контейнер ClickHouse");
        return;
    };

    let create_sql = r#"CREATE TABLE IF NOT EXISTS rouse_golden.wide (
        id UInt64,
        d Date32,
        d32 Decimal(9, 2),
        d64 Decimal(18, 3),
        d128 Decimal(38, 5),
        d0 Decimal(38, 0),
        ts3 DateTime64(3, 'UTC'),
        ts6 DateTime64(6, 'UTC'),
        ts9 DateTime64(9, 'UTC'),
        fs Nullable(FixedString(4)),
        arr Array(Nullable(Int32)),
        lc16 LowCardinality(String),
        lc32 LowCardinality(String),
        lcn LowCardinality(Nullable(String)),
        b Bool
    ) ENGINE = MergeTree ORDER BY id"#;
    let (status, body) = ch.http(create_sql);
    assert_eq!(status, 200, "{body}");

    let batch = wide_batch();
    // Для RowBinary в батче все колонки таблицы в порядке таблицы.
    let (status, body) = ch.http("TRUNCATE TABLE rouse_golden.wide");
    assert_eq!(status, 200, "{body}");
    for format in [PayloadFormat::Native, PayloadFormat::RowBinary] {
        let (delivered, retries, dlq) = deliver_batch(&ch, "wide", &batch, format).await;
        assert_eq!(
            delivered, 1,
            "не доставлен батч {format:?}: retries={retries}, dlq={dlq:?}"
        );
        let (status, tsv) = ch.http(
            "SELECT id, toString(d), toString(d32), toString(d64), toString(d128), toString(d0), \
             toUnixTimestamp64Milli(ts3), toUnixTimestamp64Micro(ts6), toUnixTimestamp64Nano(ts9), \
             hex(fs), arrayStringConcat(arrayMap(x -> toString(x), arr), ','), length(lc16), length(lc32), \
             lcn, b FROM rouse_golden.wide ORDER BY id FORMAT TSV",
        );
        assert_eq!(status, 200, "{tsv}");
        let expected = concat!(
            "1\t1900-01-01\t-999999.99\t-999999999999999.999\t-9999999999999999999999999999999.99999\t1700000000123\t1700000000123\t1700000000123456\t1700000000123456789\t61620000\t10,20\t5\t5\ta\ttrue\n",
            "2\t1969-12-31\t-0.01\t-0.001\t-0.00001\t-1\t-1\t-1\t-1\t78797A00\t\t5\t5\t\\N\tfalse\n",
            "3\t1970-01-01\t0\t0\t0\t0\t0\t0\t0\t\\N\t30,40,50\t5\t5\t\ttrue\n",
            "4\t2299-12-31\t999999.99\t999999999999999.999\t9999999999999999999999999999999.99999\t42\t1700000000999\t1700000000999999\t42\t00000000\t\t5\t5\ta\tfalse\n",
        );
        assert_eq!(tsv, expected, "несовпадение значений {format:?}");
        let (status, _) = ch.http("TRUNCATE TABLE rouse_golden.wide");
        assert_eq!(status, 200);
    }

    // Живой тест JSON Decimal с 38 значащими цифрами через полный пайплайн WAL -> Native.
    let json_def = SchemaDefinition {
        id: SchemaId(2),
        generation: Generation::INITIAL,
        format: SchemaFormat::JsonSchema,
        subject: "decimals".to_owned(),
        version: 1,
        definition: r#"{"type":"object","required":["id","d38","d0"],"properties":{"id":{"type":"integer"},"d38":{"type":"number"},"d0":{"type":"number"}}}"#.to_owned(),
        columns: vec![
            ColumnMapping {
                source_path: "id".into(),
                ch_column: "id".into(),
                ch_type: "UInt64".into(),
                nullable: false,
            },
            ColumnMapping {
                source_path: "d38".into(),
                ch_column: "d38".into(),
                ch_type: "Decimal(38, 2)".into(),
                nullable: false,
            },
            ColumnMapping {
                source_path: "d0".into(),
                ch_column: "d0".into(),
                ch_type: "Decimal128(0)".into(),
                nullable: false,
            },
        ],
    };
    let decoder = JsonCompiledSchema::from_definition(&json_def).unwrap();
    let json_batch = decoder
        .decode(
            br#"{"id":10,"d38":123456789012345678901234567890123456.78,"d0":-99999999999999999999999999999999999999}"#,
        )
        .unwrap();
    let (status, _) = ch.http(
        "CREATE TABLE rouse_golden.json_dec (id UInt64, d38 Decimal(38, 2), d0 Decimal(38, 0)) ENGINE = MergeTree ORDER BY id",
    );
    assert_eq!(status, 200);
    let (delivered, _, _) =
        deliver_batch(&ch, "json_dec", &json_batch, PayloadFormat::Native).await;
    assert_eq!(delivered, 1);
    let (status, tsv) =
        ch.http("SELECT id, toString(d38), toString(d0) FROM rouse_golden.json_dec FORMAT TSV");
    assert_eq!(status, 200, "{tsv}");
    assert_eq!(
        tsv,
        "10\t123456789012345678901234567890123456.78\t-99999999999999999999999999999999999999\n"
    );

    // Проверка длины словаря LowCardinality (>65536 ключей в отдельной таблице).
    let (status, _) = ch.http(
        "CREATE TABLE rouse_golden.lc_wide (id UInt64, tag LowCardinality(String)) ENGINE = MergeTree ORDER BY id",
    );
    assert_eq!(status, 200);
    let lc_fields = vec![
        field("id", DataType::UInt64, false, "UInt64"),
        field("tag", DataType::Utf8, false, "LowCardinality(String)"),
    ];
    let n = 70_000u64;
    let lc_batch = RecordBatch::try_new(
        Arc::new(Schema::new(lc_fields)),
        vec![
            Arc::new(UInt64Array::from((1..=n).collect::<Vec<_>>())),
            Arc::new(StringArray::from(
                (1..=n).map(|i| format!("v{i}")).collect::<Vec<_>>(),
            )),
        ],
    )
    .unwrap();
    for format in [PayloadFormat::Native, PayloadFormat::RowBinary] {
        let (delivered, _, _) = deliver_batch(&ch, "lc_wide", &lc_batch, format).await;
        assert_eq!(delivered, 1);
        let (status, tsv) = ch.http(
            "SELECT count(), uniqExact(tag), countIf(toUInt64(substring(tag, 2)) = 65537) FROM rouse_golden.lc_wide FORMAT TSV",
        );
        assert_eq!(status, 200, "{tsv}");
        assert_eq!(
            tsv,
            format!("{n}\t{n}\t1\n"),
            "проверка u32 LowCardinality {format:?}"
        );
        let (status, _) = ch.http("TRUNCATE TABLE rouse_golden.lc_wide");
        assert_eq!(status, 200);
    }

    // Проверка отложенной доставки нескольких батчей при max_concurrency = 1 в живом CH.
    let (status, _) =
        ch.http("CREATE TABLE rouse_golden.seq (id UInt64) ENGINE = MergeTree ORDER BY id");
    assert_eq!(status, 200);
    let outbox = Arc::new(InMemoryOutbox::new(16 << 20));
    for i in 1..=5u64 {
        let seq_batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![field(
                "id",
                DataType::UInt64,
                false,
                "UInt64",
            )])),
            vec![Arc::new(UInt64Array::from(vec![i]))],
        )
        .unwrap();
        let ipc = encode_arrow_ipc(&seq_batch).unwrap();
        outbox
            .append(NewOutboxEntry {
                metadata: BatchMetadata {
                    batch_id: BatchId::new(),
                    bundle_hash: BundleHash::ZERO,
                    schema_id: SchemaId(3),
                    schema_generation: Generation::INITIAL,
                    route_generation: Generation::INITIAL,
                    stream: "rouse_golden.seq".into(),
                    target: RouteTarget::DefaultPool,
                    format: PayloadFormat::ArrowIpc,
                    compression: Compression::None,
                    row_count: 1,
                    uncompressed_bytes: ipc.len() as u64,
                    created_at_unix_ms: i,
                    pinned_route: None,
                },
                payload: ipc,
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
    let egress = Arc::new(
        ClickHouseHttpEgress::new(ClickHouseHttpConfig::new(ch.url(), "default", "rouse-test"))
            .unwrap(),
    );
    let cancel = CancellationToken::new();
    let loop_ = DeliveryLoop::new(
        outbox.clone(),
        egress,
        DeliveryConfig {
            max_concurrency: 1,
            output_format: PayloadFormat::Native,
            idle_poll_interval: Duration::from_millis(5),
            ..Default::default()
        },
        cancel.clone(),
    )
    .unwrap();
    let stats = loop_.stats();
    let handle = tokio::spawn(loop_.run());
    for _ in 0..500 {
        if stats.delivered() == 5 || stats.dlq() > 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    cancel.cancel();
    handle.await.unwrap();
    assert_eq!(stats.delivered(), 5);
    let (status, tsv) = ch.http(
        "SELECT groupArray(id) FROM (SELECT id FROM rouse_golden.seq ORDER BY id) FORMAT TSV",
    );
    assert_eq!(status, 200, "{tsv}");
    assert_eq!(tsv, "[1,2,3,4,5]\n");

    // Явный список колонок INSERT: кадр содержит подмножество колонок в порядке, отличном от таблицы;
    // пропущенные колонки обязаны заполниться DEFAULT на стороне ClickHouse.
    let (status, body) = ch.http(
        "CREATE TABLE IF NOT EXISTS rouse_golden.partial (id UInt64, tag String DEFAULT 'def_tag', extra UInt32 DEFAULT 42, val Nullable(Int64)) ENGINE = MergeTree ORDER BY id",
    );
    assert_eq!(status, 200, "{body}");
    for format in [PayloadFormat::Native, PayloadFormat::RowBinary] {
        let (status, body) = ch.http("TRUNCATE TABLE rouse_golden.partial");
        assert_eq!(status, 200, "{body}");
        let sub_fields = vec![
            field("val", DataType::Int64, true, "Nullable(Int64)"),
            field("id", DataType::UInt64, false, "UInt64"),
        ];
        let sub_batch = RecordBatch::try_new(
            Arc::new(Schema::new(sub_fields)),
            vec![
                Arc::new(arrow_array::Int64Array::from(vec![Some(7), None])),
                Arc::new(UInt64Array::from(vec![100, 200])),
            ],
        )
        .unwrap();
        let (delivered, _, dlq) = deliver_batch(&ch, "partial", &sub_batch, format).await;
        assert_eq!(delivered, 1, "subset {format:?}: {dlq:?}");
        let (status, tsv) =
            ch.http("SELECT id, tag, extra, val FROM rouse_golden.partial ORDER BY id FORMAT TSV");
        assert_eq!(status, 200, "{tsv}");
        assert_eq!(
            tsv, "100\tdef_tag\t42\t7\n200\tdef_tag\t42\t\\N\n",
            "subset {format:?}"
        );
    }
}
