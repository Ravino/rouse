//! Микробенчмарк M9: пропускная способность Arrow IPC и кодирования ClickHouse Native/RowBinary.
//!
//! Запуск: `cargo bench -p rouse-codec --features clickhouse --bench clickhouse_encode -- --sample-size 10 --warm-up-time 0.2 --measurement-time 1 --noplot`

use std::hint::black_box;
use std::sync::Arc;

use arrow_array::types::Int32Type;
use arrow_array::{
    ArrayRef, BooleanArray, Date32Array, Decimal128Array, Float64Array, Int64Array, ListArray,
    RecordBatch, StringArray, TimestampMillisecondArray, UInt64Array,
};
use arrow_schema::{DataType, Field, Schema, TimeUnit};
use bytes::BytesMut;
use criterion::{Criterion, Throughput, criterion_group, criterion_main};
use rouse_codec::arrow::{decode_arrow_ipc, encode_arrow_ipc};
use rouse_codec::ch_type::CH_TYPE_METADATA_KEY;
use rouse_codec::clickhouse::{encode_clickhouse_batch, encode_native, encode_rowbinary};
use rouse_core::{Compression, PayloadFormat};

const ROWS: usize = 10_000;

fn field(name: &str, ty: DataType, nullable: bool, ch: &str) -> Field {
    Field::new(name, ty, nullable).with_metadata(
        [(CH_TYPE_METADATA_KEY.to_owned(), ch.to_owned())]
            .into_iter()
            .collect(),
    )
}

fn wide_batch() -> RecordBatch {
    let n = ROWS as u64;
    let fields = vec![
        field("id", DataType::UInt64, false, "UInt64"),
        field("val", DataType::Int64, false, "Int64"),
        field("f", DataType::Float64, false, "Float64"),
        field("b", DataType::Boolean, false, "Bool"),
        field("s", DataType::Utf8, false, "String"),
        field("lc", DataType::Utf8, false, "LowCardinality(String)"),
        field("d", DataType::Date32, false, "Date32"),
        field(
            "ts",
            DataType::Timestamp(TimeUnit::Millisecond, Some("UTC".into())),
            false,
            "DateTime64(3, 'UTC')",
        ),
        field("dec", DataType::Decimal128(18, 3), false, "Decimal(18, 3)"),
        field(
            "arr",
            DataType::List(Arc::new(Field::new("item", DataType::Int32, true))),
            false,
            "Array(Nullable(Int32))",
        ),
    ];
    let cols: Vec<ArrayRef> = vec![
        Arc::new(UInt64Array::from((0..n).collect::<Vec<_>>())),
        Arc::new(Int64Array::from(
            (0..n as i64).map(|i| i * 37 - 1000).collect::<Vec<_>>(),
        )),
        Arc::new(Float64Array::from(
            (0..n).map(|i| (i as f64) * 0.25).collect::<Vec<_>>(),
        )),
        Arc::new(BooleanArray::from(
            (0..n).map(|i| i % 2 == 0).collect::<Vec<_>>(),
        )),
        Arc::new(StringArray::from(
            (0..n)
                .map(|i| format!("event_{}", i % 1000))
                .collect::<Vec<_>>(),
        )),
        Arc::new(StringArray::from(
            (0..n)
                .map(|i| format!("tag_{}", i % 64))
                .collect::<Vec<_>>(),
        )),
        Arc::new(Date32Array::from(
            (0..n)
                .map(|i| 19_000 + (i % 500) as i32)
                .collect::<Vec<_>>(),
        )),
        Arc::new(
            TimestampMillisecondArray::from(
                (0..n)
                    .map(|i| 1_700_000_000_000 + i as i64)
                    .collect::<Vec<_>>(),
            )
            .with_timezone("UTC".to_owned()),
        ),
        Arc::new(
            Decimal128Array::from((0..n).map(|i| (i as i128) * 1234 - 55).collect::<Vec<_>>())
                .with_precision_and_scale(18, 3)
                .unwrap(),
        ),
        Arc::new(ListArray::from_iter_primitive::<Int32Type, _, _>(
            (0..n).map(|i| Some(vec![Some((i % 10) as i32), None, Some(42)])),
        )),
    ];
    RecordBatch::try_new(Arc::new(Schema::new(fields)), cols).unwrap()
}

fn ch_encode_bench(c: &mut Criterion) {
    let batch = wide_batch();
    let ipc = encode_arrow_ipc(&batch).unwrap();
    let native = encode_native(&batch).unwrap();
    let bytes = native.len() as u64;

    let mut group = c.benchmark_group(format!("ch_encode_{ROWS}_rows"));
    group.throughput(Throughput::ElementsAndBytes {
        elements: ROWS as u64,
        bytes,
    });

    group.bench_function("encode_arrow_ipc", |b| {
        b.iter(|| black_box(encode_arrow_ipc(black_box(&batch)).unwrap()))
    });
    group.bench_function("decode_arrow_ipc", |b| {
        b.iter(|| black_box(decode_arrow_ipc(black_box(&ipc)).unwrap()))
    });
    group.bench_function("encode_native", |b| {
        b.iter(|| black_box(encode_native(black_box(&batch)).unwrap()))
    });
    group.bench_function("encode_rowbinary", |b| {
        b.iter(|| black_box(encode_rowbinary(black_box(&batch)).unwrap()))
    });
    // Без колонки Array: диагностика O(n^2) в write_rowbinary_value (list_offsets на строку).
    let no_arr = batch.project(&[0, 1, 2, 3, 4, 5, 6, 7, 8]).unwrap();
    group.bench_function("encode_rowbinary_no_array", |b| {
        b.iter(|| black_box(encode_rowbinary(black_box(&no_arr)).unwrap()))
    });
    group.bench_function("native_zstd3", |b| {
        b.iter(|| {
            black_box(
                encode_clickhouse_batch(
                    black_box(&batch),
                    PayloadFormat::Native,
                    Compression::Zstd { level: 3 },
                )
                .unwrap(),
            )
        })
    });
    group.bench_function("native_lz4", |b| {
        b.iter(|| {
            black_box(
                encode_clickhouse_batch(black_box(&batch), PayloadFormat::Native, Compression::Lz4)
                    .unwrap(),
            )
        })
    });
    group.bench_function("rowbinary_zstd3", |b| {
        b.iter(|| {
            black_box(
                encode_clickhouse_batch(
                    black_box(&batch),
                    PayloadFormat::RowBinary,
                    Compression::Zstd { level: 3 },
                )
                .unwrap(),
            )
        })
    });
    group.bench_function("reused_buffer_native_into", |b| {
        let mut buf = BytesMut::with_capacity(native.len());
        b.iter(|| {
            buf.clear();
            rouse_codec::clickhouse::encode_native_into(black_box(&batch), &mut buf).unwrap();
            black_box(buf.len())
        })
    });
    group.finish();
}

criterion_group!(benches, ch_encode_bench);
criterion_main!(benches);
