//! Property-тесты M9: roundtrip `ChType` и Arrow IPC, независимая проверка RowBinary,
//! устойчивость `decode_arrow_ipc` и декодеров JSON/Protobuf/Avro к битым данным.

#![cfg(all(feature = "clickhouse", feature = "schemas"))]

use std::sync::Arc;

use arrow_array::types::{Float32Type, Float64Type, Int32Type, UInt8Type};
use arrow_array::{
    ArrayRef, BooleanArray, Date32Array, Decimal128Array, FixedSizeBinaryArray, GenericListArray,
    Int16Array, Int32Array, Int64Array, ListArray, PrimitiveArray, RecordBatch, StringArray,
    TimestampMicrosecondArray, TimestampMillisecondArray, TimestampNanosecondArray,
    TimestampSecondArray, UInt64Array,
};
use arrow_buffer::{Buffer, OffsetBufferBuilder};
use arrow_schema::{DataType, Field};
use bytes::BytesMut;
use proptest::prelude::*;
use prost::Message;
use prost_types::field_descriptor_proto::{Label, Type};
use prost_types::{DescriptorProto, FieldDescriptorProto, FileDescriptorProto, FileDescriptorSet};
use rouse_codec::arrow::{arrow_schema_for, decode_arrow_ipc, encode_arrow_ipc};
use rouse_codec::ch_type::ChType;
use rouse_codec::clickhouse::{encode_native, encode_native_into, encode_rowbinary_into};
use rouse_codec::{AvroCompiledSchema, CompiledSchema, JsonCompiledSchema, ProtobufCompiledSchema};
use rouse_core::{
    ColumnMapping, Compression, Generation, PayloadFormat, SchemaDefinition, SchemaFormat, SchemaId,
};

fn col(path: &str, name: &str, ty: &str, nullable: bool) -> ColumnMapping {
    ColumnMapping {
        source_path: path.to_owned(),
        ch_column: name.to_owned(),
        ch_type: ty.to_owned(),
        nullable,
    }
}

fn current_rss_bytes() -> u64 {
    let status = std::fs::read_to_string("/proc/self/status").unwrap_or_default();
    for line in status.lines() {
        if let Some(rest) = line.strip_prefix("VmRSS:") {
            return rest
                .split_whitespace()
                .next()
                .and_then(|v| v.parse::<u64>().ok())
                .unwrap_or(0)
                * 1024;
        }
    }
    0
}

// ---------------------------------------------------------------------------
// 1. Property: парсер и нормализатор типов ClickHouse
// ---------------------------------------------------------------------------

fn arb_ch_type(depth: u32) -> BoxedStrategy<ChType> {
    let leaves = prop_oneof![
        Just(ChType::UInt8),
        Just(ChType::UInt16),
        Just(ChType::UInt32),
        Just(ChType::UInt64),
        Just(ChType::Int8),
        Just(ChType::Int16),
        Just(ChType::Int32),
        Just(ChType::Int64),
        Just(ChType::Float32),
        Just(ChType::Float64),
        Just(ChType::Boolean),
        Just(ChType::String),
        Just(ChType::Date32),
        (1usize..=16).prop_map(ChType::FixedString),
        (
            0u8..=9,
            prop::option::of(prop::sample::select(vec![
                "UTC",
                "Europe/Moscow",
                "Asia/Tokyo"
            ]))
        )
            .prop_map(|(precision, tz)| ChType::DateTime64 {
                precision,
                timezone: tz.map(str::to_owned),
            }),
        (1u8..=38, 0u8..=38).prop_filter_map("scale <= precision", |(p, s)| if s <= p {
            Some(ChType::Decimal128 {
                precision: p,
                scale: s,
            })
        } else {
            None
        }),
    ]
    .boxed();
    if depth >= 4 {
        return leaves;
    }
    let inner = arb_ch_type(depth + 1);
    prop_oneof![
        leaves,
        inner
            .clone()
            .prop_filter_map("вложенный Nullable запрещён", |t| {
                if t.is_nullable() {
                    None
                } else {
                    Some(ChType::Nullable(Box::new(t)))
                }
            }),
        inner.clone().prop_filter_map(
            "Nullable(LowCardinality) не поддерживается CH",
            |t| if t.is_nullable() {
                None
            } else {
                Some(ChType::LowCardinality(Box::new(t)))
            }
        ),
        inner.prop_map(|t| ChType::Array(Box::new(t))),
    ]
    .boxed()
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(512))]

    #[test]
    fn ch_type_display_parse_roundtrip(ty in arb_ch_type(0)) {
        let text = ty.to_string();
        let parsed = ChType::parse(&text).expect("нормализованный тип обязан парситься");
        prop_assert_eq!(parsed, ty);
    }

    #[test]
    fn ch_type_parse_never_panics(raw in ".*", bytes in prop::collection::vec(any::<u8>(), 0..128)) {
        let _ = ChType::parse(&raw);
        if let Ok(text) = std::str::from_utf8(&bytes) {
            let _ = ChType::parse(text);
        }
    }
}

// ---------------------------------------------------------------------------
// 2. Типизированный генератор широких батчей (включая срезы и вложенные массивы)
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq)]
enum RbVal {
    Null,
    UInt(u64),
    Int(i64),
    Dec128(i128),
    Float(f64),
    Bool(bool),
    Str(String),
    Bytes(Vec<u8>),
    List(Vec<RbVal>),
}

#[derive(Debug, Clone)]
struct TestData {
    u64: Vec<u64>,
    i32: Vec<i32>,
    ni16: Vec<Option<i16>>,
    f64: Vec<f64>,
    f32: Vec<f32>,
    b: Vec<bool>,
    s: Vec<String>,
    fs: Vec<[u8; 4]>,
    d: Vec<i32>,
    ts2: Vec<i64>,
    ts3: Vec<i64>,
    ts6: Vec<i64>,
    ts9: Vec<i64>,
    ts0: Vec<Option<i64>>,
    nts: Vec<Option<i64>>,
    dec9: Vec<i128>,
    dec18: Vec<i128>,
    dec38: Vec<i128>,
    ndec: Vec<Option<i128>>,
    lc: Vec<String>,
    lcn: Vec<Option<String>>,
    arr: Vec<Vec<Option<i32>>>,
    narr: Vec<Vec<Vec<u8>>>,
}

impl TestData {
    fn len(&self) -> usize {
        self.u64.len()
    }

    fn slice(&self, offset: usize, len: usize) -> Self {
        let s = offset..offset + len;
        Self {
            u64: self.u64[s.clone()].to_vec(),
            i32: self.i32[s.clone()].to_vec(),
            ni16: self.ni16[s.clone()].to_vec(),
            f64: self.f64[s.clone()].to_vec(),
            f32: self.f32[s.clone()].to_vec(),
            b: self.b[s.clone()].to_vec(),
            s: self.s[s.clone()].to_vec(),
            fs: self.fs[s.clone()].to_vec(),
            d: self.d[s.clone()].to_vec(),
            ts2: self.ts2[s.clone()].to_vec(),
            ts3: self.ts3[s.clone()].to_vec(),
            ts6: self.ts6[s.clone()].to_vec(),
            ts9: self.ts9[s.clone()].to_vec(),
            ts0: self.ts0[s.clone()].to_vec(),
            nts: self.nts[s.clone()].to_vec(),
            dec9: self.dec9[s.clone()].to_vec(),
            dec18: self.dec18[s.clone()].to_vec(),
            dec38: self.dec38[s.clone()].to_vec(),
            ndec: self.ndec[s.clone()].to_vec(),
            lc: self.lc[s.clone()].to_vec(),
            lcn: self.lcn[s.clone()].to_vec(),
            arr: self.arr[s.clone()].to_vec(),
            narr: self.narr[s].to_vec(),
        }
    }

    fn expected(&self, col: &str, row: usize) -> RbVal {
        match col {
            "u64" => RbVal::UInt(self.u64[row]),
            "i32" => RbVal::Int(i64::from(self.i32[row])),
            "ni16" => self.ni16[row].map_or(RbVal::Null, |v| RbVal::Int(i64::from(v))),
            "f64" => RbVal::Float(self.f64[row]),
            "f32" => RbVal::Float(f64::from(self.f32[row])),
            "b" => RbVal::Bool(self.b[row]),
            "s" => RbVal::Str(self.s[row].clone()),
            "fs" => RbVal::Bytes(self.fs[row].to_vec()),
            "d" => RbVal::Int(i64::from(self.d[row])),
            "ts2" => RbVal::Int(self.ts2[row]),
            "ts3" => RbVal::Int(self.ts3[row]),
            "ts6" => RbVal::Int(self.ts6[row]),
            "ts9" => RbVal::Int(self.ts9[row]),
            "ts0" => self.ts0[row].map_or(RbVal::Null, RbVal::Int),
            "nts" => self.nts[row].map_or(RbVal::Null, RbVal::Int),
            "dec9" => RbVal::Dec128(self.dec9[row]),
            "dec18" => RbVal::Dec128(self.dec18[row]),
            "dec38" => RbVal::Dec128(self.dec38[row]),
            "ndec" => self.ndec[row].map_or(RbVal::Null, RbVal::Dec128),
            "lc" => RbVal::Str(self.lc[row].clone()),
            "lcn" => self.lcn[row].clone().map_or(RbVal::Null, RbVal::Str),
            "arr" => RbVal::List(
                self.arr[row]
                    .iter()
                    .map(|v| v.map_or(RbVal::Null, |x| RbVal::Int(i64::from(x))))
                    .collect(),
            ),
            "narr" => RbVal::List(
                self.narr[row]
                    .iter()
                    .map(|inner| {
                        RbVal::List(inner.iter().map(|b| RbVal::UInt(u64::from(*b))).collect())
                    })
                    .collect(),
            ),
            other => unreachable!("неизвестная колонка {other}"),
        }
    }
}

fn unicode_string_strategy() -> BoxedStrategy<String> {
    prop_oneof![
        Just(String::new()),
        Just("a".to_owned()),
        Just("ёжик 🦔 漢字 عربي".to_owned()),
        Just("nul\0byte".to_owned()),
        Just("x".repeat(600)),
        prop::collection::vec(
            prop_oneof![
                proptest::char::range('a', 'z'),
                proptest::char::range('\u{400}', '\u{44f}'),
                proptest::char::range('\u{4e00}', '\u{4eff}'),
                proptest::char::range('\u{1f600}', '\u{1f64f}'),
                Just('\0'),
                Just(' '),
            ],
            0..30,
        )
        .prop_map(|chars| chars.into_iter().collect()),
    ]
    .boxed()
}

fn ts_strategy(scale: i64) -> BoxedStrategy<i64> {
    prop_oneof![
        Just(-1 / scale),
        Just(0),
        Just(1_700_000_000_000_000_000 / scale),
        (-1_000_000_000_000_000_000i64 / scale..1_800_000_000_000_000_000 / scale),
    ]
    .boxed()
}

fn arb_test_data(nrows: usize) -> BoxedStrategy<TestData> {
    let u64s = prop::collection::vec(
        prop_oneof![
            Just(0u64),
            Just(1),
            Just(u64::MAX),
            Just(1u64 << 63),
            any::<u64>()
        ],
        nrows,
    );
    let i32s = prop::collection::vec(
        prop_oneof![
            Just(i32::MIN),
            Just(-1),
            Just(0),
            Just(i32::MAX),
            any::<i32>()
        ],
        nrows,
    );
    let ni16s = prop::collection::vec(
        prop::option::weighted(
            0.3,
            prop_oneof![
                Just(i16::MIN),
                Just(-1),
                Just(0),
                Just(i16::MAX),
                any::<i16>()
            ],
        ),
        nrows,
    );
    let f64s = prop::collection::vec(
        prop_oneof![
            Just(0.0f64),
            Just(-0.0f64),
            Just(f64::MIN),
            Just(f64::MAX),
            Just(f64::MIN_POSITIVE),
            Just(1.5f64),
            (-1e6..1e6).prop_map(|v| v),
        ],
        nrows,
    );
    let f32s = prop::collection::vec(
        prop_oneof![
            Just(0.0f32),
            Just(-0.0f32),
            Just(f32::MIN),
            Just(f32::MAX),
            Just(f32::MIN_POSITIVE),
            Just(2.25f32),
            (-1e5..1e5).prop_map(|v| v as f32),
        ],
        nrows,
    );
    let bs = prop::collection::vec(any::<bool>(), nrows);
    let ss = prop::collection::vec(unicode_string_strategy(), nrows);
    let fss = prop::collection::vec(
        prop_oneof![
            Just(*b"a\0\0\0"),
            Just(*b"ab\0\0"),
            Just(*b"xyz\0"),
            Just(*b"\0\0\0\0"),
        ],
        nrows,
    );
    let ds = prop::collection::vec(-25567i32..=120529, nrows);
    let ts2s = prop::collection::vec(ts_strategy(100_000), nrows);
    let ts3s = prop::collection::vec(ts_strategy(1_000_000), nrows);
    let ts6s = prop::collection::vec(ts_strategy(1_000), nrows);
    let ts9s = prop::collection::vec(ts_strategy(1), nrows);
    let ts0s = prop::collection::vec(
        prop::option::weighted(0.3, -1_000_000i64..1_800_000_000),
        nrows,
    );
    let ntss = prop::collection::vec(prop::option::weighted(0.3, ts_strategy(1_000_000)), nrows);
    let dec9s = prop::collection::vec(
        prop_oneof![
            Just(-99_999_999i128),
            Just(-1i128),
            Just(0i128),
            Just(99_999_999i128),
            (-1_000_000_000i128..1_000_000_000).prop_map(|v| v),
        ],
        nrows,
    );
    let dec18s = prop::collection::vec(
        prop_oneof![
            Just(-999_999_999_999_999_999i128),
            Just(0i128),
            Just(999_999_999_999_999_999i128),
            (-1_000_000_000_000_000i128..1_000_000_000_000_000).prop_map(|v| v),
        ],
        nrows,
    );
    let dec38s = prop::collection::vec(
        prop_oneof![
            Just(-99_999_999_999_999_999_999_999_999_999_999_999i128),
            Just(0i128),
            Just(99_999_999_999_999_999_999_999_999_999_999_999i128),
            (-1_000_000_000_000_000_000_000_000_000_000_000i128
                ..1_000_000_000_000_000_000_000_000_000_000_000),
        ],
        nrows,
    );
    let ndecs = prop::collection::vec(
        prop::option::weighted(0.3, -9_999_999_999_999i128..9_999_999_999_999),
        nrows,
    );
    let lcs = prop::collection::vec(
        prop::sample::select(vec!["a", "b", "c", "клик", "🦔", ""]).prop_map(str::to_owned),
        nrows,
    );
    let lcns = prop::collection::vec(
        prop::option::weighted(
            0.3,
            prop::sample::select(vec!["a", "b", "", "словарь"]).prop_map(str::to_owned),
        ),
        nrows,
    );
    let arrs = prop::collection::vec(
        prop::collection::vec(prop::option::of(-1000i32..1000), 0..6),
        nrows,
    );
    let narrs = prop::collection::vec(
        prop::collection::vec(prop::collection::vec(0u8..=255, 0..4), 0..4),
        nrows,
    );

    (
        (
            u64s, i32s, ni16s, f64s, f32s, bs, ss, fss, ds, ts2s, ts3s, ts6s,
        ),
        (
            ts9s, ts0s, ntss, dec9s, dec18s, dec38s, ndecs, lcs, lcns, arrs, narrs,
        ),
    )
        .prop_map(
            |(
                (u64, i32, ni16, f64, f32, b, s, fs, d, ts2, ts3, ts6),
                (ts9, ts0, nts, dec9, dec18, dec38, ndec, lc, lcn, arr, narr),
            )| TestData {
                u64,
                i32,
                ni16,
                f64,
                f32,
                b,
                s,
                fs,
                d,
                ts2,
                ts3,
                ts6,
                ts9,
                ts0,
                nts,
                dec9,
                dec18,
                dec38,
                ndec,
                lc,
                lcn,
                arr,
                narr,
            },
        )
        .boxed()
}

fn wide_definition() -> SchemaDefinition {
    let cols = vec![
        col("u64", "u64", "UInt64", false),
        col("i32", "i32", "Int32", false),
        col("ni16", "ni16", "Nullable(Int16)", true),
        col("f64", "f64", "Float64", false),
        col("f32", "f32", "Float32", false),
        col("b", "b", "Bool", false),
        col("s", "s", "String", false),
        col("fs", "fs", "FixedString(4)", false),
        col("d", "d", "Date32", false),
        col("ts2", "ts2", "DateTime64(2)", false),
        col("ts3", "ts3", "DateTime64(3, 'UTC')", false),
        col("ts6", "ts6", "DateTime64(6)", false),
        col("ts9", "ts9", "DateTime64(9, 'UTC')", false),
        col("ts0", "ts0", "Nullable(DateTime64(0))", true),
        col("nts", "nts", "Nullable(DateTime64(3, 'Asia/Tokyo'))", true),
        col("dec9", "dec9", "Decimal(9, 2)", false),
        col("dec18", "dec18", "Decimal(18, 3)", false),
        col("dec38", "dec38", "Decimal(38, 5)", false),
        col("ndec", "ndec", "Nullable(Decimal(18, 4))", true),
        col("lc", "lc", "LowCardinality(String)", false),
        col("lcn", "lcn", "LowCardinality(Nullable(String))", true),
        col("arr", "arr", "Array(Nullable(Int32))", false),
        col("narr", "narr", "Array(Array(UInt8))", false),
    ];
    SchemaDefinition {
        id: SchemaId(1),
        generation: Generation::INITIAL,
        format: SchemaFormat::JsonSchema,
        subject: "events".into(),
        version: 1,
        definition: r#"{"type":"object"}"#.into(),
        columns: cols,
    }
}

fn build_batch(data: &TestData, selected: &[usize]) -> RecordBatch {
    let def = wide_definition();
    let selected_cols: Vec<ColumnMapping> =
        selected.iter().map(|&i| def.columns[i].clone()).collect();
    let sub_def = SchemaDefinition {
        columns: selected_cols.clone(),
        ..def
    };
    let schema = arrow_schema_for(&sub_def).unwrap();
    let arrays: Vec<ArrayRef> = selected_cols
        .iter()
        .map(|c| -> ArrayRef {
            match c.ch_column.as_str() {
                "u64" => Arc::new(UInt64Array::from(data.u64.clone())),
                "i32" => Arc::new(Int32Array::from(data.i32.clone())),
                "ni16" => Arc::new(Int16Array::from(data.ni16.clone())),
                "f64" => Arc::new(PrimitiveArray::<Float64Type>::from(data.f64.clone())),
                "f32" => Arc::new(PrimitiveArray::<Float32Type>::from(data.f32.clone())),
                "b" => Arc::new(BooleanArray::from(data.b.clone())),
                "s" => Arc::new(StringArray::from(data.s.clone())),
                "fs" => Arc::new(
                    FixedSizeBinaryArray::try_new(
                        4,
                        Buffer::from_vec(data.fs.iter().flatten().copied().collect()),
                        None,
                    )
                    .unwrap(),
                ),
                "d" => Arc::new(Date32Array::from(data.d.clone())),
                "ts2" => Arc::new(Int64Array::from(data.ts2.clone())),
                "ts3" => Arc::new(
                    TimestampMillisecondArray::from(data.ts3.clone())
                        .with_timezone("UTC".to_owned()),
                ),
                "ts6" => Arc::new(TimestampMicrosecondArray::from(data.ts6.clone())),
                "ts9" => Arc::new(
                    TimestampNanosecondArray::from(data.ts9.clone())
                        .with_timezone("UTC".to_owned()),
                ),
                "ts0" => Arc::new(TimestampSecondArray::from(data.ts0.clone())),
                "nts" => Arc::new(
                    TimestampMillisecondArray::from(data.nts.clone())
                        .with_timezone("Asia/Tokyo".to_owned()),
                ),
                "dec9" => Arc::new(
                    Decimal128Array::from(data.dec9.clone())
                        .with_precision_and_scale(9, 2)
                        .unwrap(),
                ),
                "dec18" => Arc::new(
                    Decimal128Array::from(data.dec18.clone())
                        .with_precision_and_scale(18, 3)
                        .unwrap(),
                ),
                "dec38" => Arc::new(
                    Decimal128Array::from(data.dec38.clone())
                        .with_precision_and_scale(38, 5)
                        .unwrap(),
                ),
                "ndec" => Arc::new(
                    Decimal128Array::from(data.ndec.clone())
                        .with_precision_and_scale(18, 4)
                        .unwrap(),
                ),
                "lc" => Arc::new(StringArray::from(data.lc.clone())),
                "lcn" => Arc::new(StringArray::from(data.lcn.clone())),
                "arr" => Arc::new(ListArray::from_iter_primitive::<Int32Type, _, _>(
                    data.arr.iter().map(|v| Some(v.clone())),
                )),
                "narr" => {
                    let mut outer_off = OffsetBufferBuilder::<i32>::new(data.narr.len());
                    let mut inner_off = OffsetBufferBuilder::<i32>::new(0);
                    let mut flat = Vec::new();
                    for outer in &data.narr {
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
                    Arc::new(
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
                        .unwrap(),
                    )
                }
                other => unreachable!("неизвестная колонка {other}"),
            }
        })
        .collect();
    RecordBatch::try_new(schema, arrays).unwrap()
}

struct RbReader<'a> {
    buf: &'a [u8],
    pos: usize,
}

impl<'a> RbReader<'a> {
    fn take(&mut self, n: usize) -> &'a [u8] {
        let out = &self.buf[self.pos..self.pos + n];
        self.pos += n;
        out
    }

    fn varint(&mut self) -> u64 {
        let mut val = 0u64;
        let mut shift = 0;
        loop {
            let b = self.take(1)[0];
            val |= u64::from(b & 0x7f) << shift;
            if b & 0x80 == 0 {
                return val;
            }
            shift += 7;
        }
    }

    fn read(&mut self, ch: &ChType) -> RbVal {
        match ch {
            ChType::Nullable(inner) => {
                if self.take(1)[0] == 1 {
                    RbVal::Null
                } else {
                    self.read(inner)
                }
            }
            ChType::LowCardinality(inner) => self.read(inner),
            ChType::Array(inner) => {
                let len = self.varint() as usize;
                RbVal::List((0..len).map(|_| self.read(inner)).collect())
            }
            ChType::UInt8 => RbVal::UInt(u64::from(self.take(1)[0])),
            ChType::UInt16 => RbVal::UInt(u64::from(u16::from_le_bytes(
                self.take(2).try_into().unwrap(),
            ))),
            ChType::UInt32 => RbVal::UInt(u64::from(u32::from_le_bytes(
                self.take(4).try_into().unwrap(),
            ))),
            ChType::Int8 => RbVal::Int(i64::from(self.take(1)[0] as i8)),
            ChType::Int16 => RbVal::Int(i64::from(i16::from_le_bytes(
                self.take(2).try_into().unwrap(),
            ))),
            ChType::Int32 => RbVal::Int(i64::from(i32::from_le_bytes(
                self.take(4).try_into().unwrap(),
            ))),
            ChType::Int64 => RbVal::Int(i64::from_le_bytes(self.take(8).try_into().unwrap())),
            ChType::UInt64 => RbVal::UInt(u64::from_le_bytes(self.take(8).try_into().unwrap())),
            ChType::Float32 => RbVal::Float(f64::from(f32::from_bits(u32::from_le_bytes(
                self.take(4).try_into().unwrap(),
            )))),
            ChType::Float64 => RbVal::Float(f64::from_bits(u64::from_le_bytes(
                self.take(8).try_into().unwrap(),
            ))),
            ChType::Boolean => RbVal::Bool(self.take(1)[0] == 1),
            ChType::String => {
                let len = self.varint() as usize;
                RbVal::Str(String::from_utf8(self.take(len).to_vec()).unwrap())
            }
            ChType::FixedString(n) => RbVal::Bytes(self.take(*n).to_vec()),
            ChType::Date32 => RbVal::Int(i64::from(i32::from_le_bytes(
                self.take(4).try_into().unwrap(),
            ))),
            ChType::DateTime64 { .. } => {
                RbVal::Int(i64::from_le_bytes(self.take(8).try_into().unwrap()))
            }
            ChType::Decimal128 { precision, .. } => {
                let raw = if *precision <= 9 {
                    i128::from(i32::from_le_bytes(self.take(4).try_into().unwrap()))
                } else if *precision <= 18 {
                    i128::from(i64::from_le_bytes(self.take(8).try_into().unwrap()))
                } else {
                    i128::from_le_bytes(self.take(16).try_into().unwrap())
                };
                RbVal::Dec128(raw)
            }
        }
    }
}

fn selected_names(selected: &[usize]) -> Vec<String> {
    let def = wide_definition();
    selected
        .iter()
        .map(|&i| def.columns[i].ch_column.clone())
        .collect()
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(96))]

    #[test]
    fn random_batch_ipc_native_and_rowbinary_roundtrip(
        col_indices in prop::collection::vec(0..wide_definition().columns.len(), 1..10),
        nrows in prop_oneof![Just(0usize), Just(1), 2usize..100],
        slice_start in 0usize..6,
        slice_len in 0usize..100,
    ) {
        let mut seen = std::collections::HashSet::new();
        let selected: Vec<usize> = col_indices
            .into_iter()
            .filter(|i| seen.insert(wide_definition().columns[*i].ch_column.clone()))
            .collect();
        let data = arb_test_data(nrows).new_tree(&mut proptest::test_runner::TestRunner::default()).unwrap().current();
        prop_assert_eq!(data.len(), nrows);
        let batch = build_batch(&data, &selected);

        let ipc = encode_arrow_ipc(&batch).unwrap();
        let decoded = decode_arrow_ipc(&ipc).unwrap();
        prop_assert_eq!(decoded.num_rows(), batch.num_rows());
        prop_assert_eq!(&decoded, &batch);

        let off = slice_start.min(nrows);
        let len = slice_len.min(nrows - off);
        let sliced = decoded.slice(off, len);
        let sliced_ipc = encode_arrow_ipc(&sliced).unwrap();
        let sliced_decoded = decode_arrow_ipc(&sliced_ipc).unwrap();
        prop_assert_eq!(&sliced_decoded, &sliced);

        // Независимая сверка RowBinary по значениям.
        let mut rb = BytesMut::new();
        encode_rowbinary_into(&sliced_decoded, &mut rb).unwrap();
        let mut reader = RbReader { buf: &rb, pos: 0 };
        let sliced_data = data.slice(off, len);
        let names = selected_names(&selected);
        let ch_types: Vec<ChType> = names
            .iter()
            .map(|name| {
                ChType::parse(
                    &wide_definition()
                        .columns
                        .iter()
                        .find(|c| c.ch_column == *name)
                        .unwrap()
                        .ch_type,
                )
                .unwrap()
            })
            .collect();
        for row in 0..len {
            for (c, ch) in ch_types.iter().enumerate() {
                let got = reader.read(ch);
                let exp = sliced_data.expected(&names[c], row);
                prop_assert_eq!(got, exp, "несовпадение колонки {} в строке {}", names[c], row);
            }
        }
        prop_assert_eq!(reader.pos, rb.len(), "в RowBinary остались непрочитанные байты");

        // Native: заголовок (число колонок/строк) и кодирование без паник.
        let native = encode_native(&sliced_decoded).unwrap();
        let mut out = BytesMut::new();
        encode_native_into(&sliced_decoded, &mut out).unwrap();
        prop_assert_eq!(&native[..], &out[..]);
        prop_assert!(!native.is_empty());
        let expected_header = if selected.len() < 128 { vec![selected.len() as u8] } else { unreachable!() };
        prop_assert_eq!(&native[..1], &expected_header[..]);

        let encoded = rouse_codec::clickhouse::encode_clickhouse_batch(
            &sliced_decoded,
            PayloadFormat::Native,
            Compression::Zstd { level: 3 },
        )
        .unwrap();
        let mut zdec = Vec::new();
        std::io::Read::read_to_end(
            &mut zstd::stream::Decoder::new(encoded.body.as_ref()).unwrap(),
            &mut zdec,
        )
        .unwrap();
        prop_assert_eq!(&zdec, &native);
    }
}

// ---------------------------------------------------------------------------
// 3. Фаззинг и устойчивость Arrow IPC к повреждениям (без паник и больших аллокаций)
// ---------------------------------------------------------------------------

fn wide_ipc() -> Vec<u8> {
    let config = ProptestConfig {
        rng_seed: proptest::test_runner::RngSeed::Fixed(0x5EED),
        ..Default::default()
    };
    let mut runner = proptest::test_runner::TestRunner::new(config);
    let data = arb_test_data(8).new_tree(&mut runner).unwrap().current();
    let selected: Vec<usize> = (0..wide_definition().columns.len()).collect();
    encode_arrow_ipc(&build_batch(&data, &selected))
        .unwrap()
        .to_vec()
}

fn assert_ipc_rejected_or_ok(bytes: &[u8]) {
    if let Ok(batch) = decode_arrow_ipc(bytes) {
        // Даже если повреждение прошло проверки, повторное кодирование не должно паниковать.
        let _ = encode_native(&batch);
        let mut rb = BytesMut::new();
        let _ = encode_rowbinary_into(&batch, &mut rb);
    }
}

#[test]
fn corrupted_arrow_ipc_never_panics_or_allocates_unbounded() {
    let valid = wide_ipc();
    let rss_before = current_rss_bytes();

    // 1. Явные атаки на длины кадров и пустой ввод.
    let mut forged_cases: Vec<Vec<u8>> = vec![
        Vec::new(),
        vec![0],
        vec![0, 0, 0],
        (-1i32).to_le_bytes().to_vec(),
        i32::MAX.to_le_bytes().to_vec(),
        0x4000_0000i32.to_le_bytes().to_vec(),
        0x0800_0001i32.to_le_bytes().to_vec(), // > 64 MiB метаданных
        [0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0x7F].to_vec(),
        [0xFF, 0xFF, 0xFF, 0xFF, 0x00, 0x00, 0x00, 0x40].to_vec(),
        [0, 0, 0, 0, 1, 2, 3, 4].to_vec(), // хвост после EOS
    ];
    for extra in forged_cases.drain(..) {
        assert!(
            decode_arrow_ipc(&extra).is_err(),
            "повреждённый кадр принят: {extra:?}"
        );
    }

    // 2. Подделка bodyLength внутри flatbuffer схемы и батча.
    let schema_end = {
        assert_eq!(&valid[0..4], &[0xFF; 4]);
        let meta_len = i32::from_le_bytes(valid[4..8].try_into().unwrap()) as usize;
        8 + meta_len
    };
    let rb_prefix = &valid[schema_end..schema_end + 8];
    assert_eq!(&rb_prefix[..4], &[0xFF; 4]);
    for bad_body_len in [-1i64, 0x4000_0000, 1i64 << 40, i64::MAX] {
        let mut mutated = valid.clone();
        // bodyLength в flatbuffer RecordBatch: ищем 8-байтное значение разумного размера и подменяем.
        let mut found = false;
        for off in (schema_end + 8..(schema_end + 80).min(valid.len() - 8)).step_by(8) {
            let v = i64::from_le_bytes(mutated[off..off + 8].try_into().unwrap());
            if (64..=1_048_576).contains(&v) {
                mutated[off..off + 8].copy_from_slice(&bad_body_len.to_le_bytes());
                assert!(
                    decode_arrow_ipc(&mutated).is_err(),
                    "bodyLength={bad_body_len} принят"
                );
                found = true;
                break;
            }
        }
        assert!(found, "не найдено поле bodyLength в тестовом IPC");
    }

    // 3. Систематические усечения в ключевых точках кадра.
    // Срез ровно на schema_end (без RecordBatch и EOS) проверяется отдельно ниже.
    let has_eos = valid.ends_with(&[0, 0, 0, 0]);
    let eos_len = if valid.ends_with(&[0xFF, 0xFF, 0xFF, 0xFF, 0, 0, 0, 0]) {
        8
    } else {
        4
    };
    for cut in [
        0,
        1,
        3,
        4,
        5,
        8,
        schema_end - 1,
        schema_end + 4,
        valid.len() / 2,
        valid.len() - eos_len - 1,
        valid.len() - 1,
    ] {
        assert!(
            decode_arrow_ipc(&valid[..cut]).is_err(),
            "усечение {cut} принято"
        );
    }
    if has_eos {
        // Без опционального EOS-маркера поток с RecordBatch остаётся валидным по спецификации Arrow IPC.
        assert!(decode_arrow_ipc(&valid[..valid.len() - eos_len]).is_ok());
    }

    // 4. Псевдослучайные мутации (битфлипы и перезапись байтов) + случайный шум.
    let mut state: u64 = 0x9E37_79B9_7F4A_7C15;
    let mut next_rand = || {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        state
    };
    let mut panics: std::collections::BTreeMap<String, usize> = std::collections::BTreeMap::new();
    let default_hook = std::panic::take_hook();
    std::panic::set_hook(Box::new(|info| {
        let loc = info
            .location()
            .map(|l| format!("{}:{}", l.file(), l.line()))
            .unwrap_or_default();
        let msg = info
            .payload()
            .downcast_ref::<&str>()
            .map(|s| s.to_string())
            .or_else(|| info.payload().downcast_ref::<String>().cloned())
            .unwrap_or_default();
        if !loc.contains("arrow-ipc-59") && !loc.contains("arrow-buffer-59") {
            eprintln!("UNEXPECTED_PANIC {loc}: {msg}");
        }
        LAST_PANIC.with(|p| *p.borrow_mut() = Some(format!("{loc}: {msg}")));
    }));
    thread_local! {
        static LAST_PANIC: std::cell::RefCell<Option<String>> = const { std::cell::RefCell::new(None) };
    }
    let mut record = |res: std::thread::Result<()>| {
        if res.is_err() {
            let entry = LAST_PANIC
                .with(|p| p.borrow_mut().take())
                .unwrap_or_else(|| "unknown".into());
            *panics.entry(entry).or_insert(0) += 1;
        }
    };
    for _case in 0..600 {
        let len = (next_rand() % 2048) as usize;
        let mut noise = vec![0u8; len];
        for b in &mut noise {
            *b = next_rand() as u8;
        }
        record(std::panic::catch_unwind(|| {
            assert_ipc_rejected_or_ok(&noise)
        }));

        let mut mutated = valid.clone();
        let n_mut = (next_rand() % 8 + 1) as usize;
        for _ in 0..n_mut {
            let idx = (next_rand() as usize) % mutated.len();
            mutated[idx] = next_rand() as u8;
        }
        record(std::panic::catch_unwind(|| {
            assert_ipc_rejected_or_ok(&mutated)
        }));

        let cut = (next_rand() as usize) % valid.len();
        record(std::panic::catch_unwind(|| {
            let _ = decode_arrow_ipc(&valid[..cut]);
        }));
    }

    std::panic::set_hook(default_hook);
    assert!(
        panics.is_empty(),
        "паники decode_arrow_ipc на повреждённых входах: {panics:?}"
    );

    let rss_after = current_rss_bytes();
    let growth = rss_after.saturating_sub(rss_before);
    assert!(
        growth < 128 * 1024 * 1024,
        "RSS вырос на {growth} байт при фаззинге Arrow IPC"
    );
}

/// Регрессия дефекта M9: усечённый Arrow IPC, в котором осталось только сообщение
/// `Schema` (без единственного `RecordBatch`, с EOS или без), отклоняется `decode_arrow_ipc`
/// как ошибка декодирования. Легитимный пустой батч из `encode_arrow_ipc` всегда содержит
/// `RecordBatch(num_rows=0)`.
#[test]
fn truncated_ipc_missing_batch_is_not_silently_accepted_as_empty() {
    let valid = wide_ipc();
    let meta_len = i32::from_le_bytes(valid[4..8].try_into().unwrap()) as usize;
    let schema_only = &valid[..8 + meta_len];

    // Для сравнения: настоящий пустой батч кодируется с RecordBatch(num_rows = 0).
    let empty_batch = build_batch(
        &arb_test_data(0)
            .new_tree(&mut proptest::test_runner::TestRunner::default())
            .unwrap()
            .current(),
        &[0, 6],
    );
    let empty_ipc = encode_arrow_ipc(&empty_batch).unwrap();
    assert_eq!(decode_arrow_ipc(&empty_ipc).unwrap().num_rows(), 0);

    assert!(
        decode_arrow_ipc(schema_only).is_err(),
        "schema-only IPC без RecordBatch не должен считаться валидным батчем"
    );

    let mut with_eos = schema_only.to_vec();
    with_eos.extend_from_slice(&[0xFF, 0xFF, 0xFF, 0xFF, 0, 0, 0, 0]);
    assert!(
        decode_arrow_ipc(&with_eos).is_err(),
        "IPC с Schema и EOS, но без RecordBatch, не должен считаться валидным батчем"
    );
}

/// Регрессия дефекта M9: предвалидация `validate_fb_field`/`validate_fb_schema` в `rouse-codec`
/// отклоняет 4 случая повреждённой схемы с `CodecError` вместо паники в `fb_to_schema`:
/// 1) отсутствующий вектор `Schema.fields`; 2) `endianness = Big` у схемы с `Decimal`;
/// 3) `Decimal.scale` вне диапазона `i8`; 4) `Union.typeIds` со значением > 127.
#[test]
fn crafted_ipc_schema_defects_panic_in_fb_to_schema() {
    use arrow_ipc::{
        DecimalBuilder, Endianness, FieldBuilder, MessageBuilder, MessageHeader, MetadataVersion,
        SchemaBuilder, Type, UnionBuilder, UnionMode, finish_message_buffer,
    };
    use flatbuffers::FlatBufferBuilder;

    fn ipc_with_schema(
        build: impl for<'a> FnOnce(
            &mut FlatBufferBuilder<'a>,
        ) -> flatbuffers::WIPOffset<arrow_ipc::Schema<'a>>,
    ) -> Vec<u8> {
        let mut fbb = FlatBufferBuilder::new();
        let schema = build(&mut fbb);
        let msg = {
            let mut mb = MessageBuilder::new(&mut fbb);
            mb.add_version(MetadataVersion::V5);
            mb.add_header_type(MessageHeader::Schema);
            mb.add_header(schema.as_union_value());
            mb.add_bodyLength(0);
            mb.finish()
        };
        finish_message_buffer(&mut fbb, msg);
        let fb = fbb.finished_data();
        let mut out = Vec::with_capacity(8 + fb.len() + 4);
        out.extend_from_slice(&[0xFF; 4]);
        out.extend_from_slice(&(fb.len() as u32).to_le_bytes());
        out.extend_from_slice(fb);
        out.extend_from_slice(&[0; 4]);
        out
    }

    // 1. Schema без поля fields.
    let no_fields = ipc_with_schema(|fbb| SchemaBuilder::new(fbb).finish());
    assert!(decode_arrow_ipc(&no_fields).is_err());

    // 2. BigEndian + Decimal.
    let big_endian_dec = ipc_with_schema(|fbb| {
        let name = fbb.create_string("c");
        let dec = {
            let mut db = DecimalBuilder::new(fbb);
            db.add_precision(10);
            db.add_scale(2);
            db.add_bitWidth(128);
            db.finish()
        };
        let field = {
            let mut fbld = FieldBuilder::new(fbb);
            fbld.add_name(name);
            fbld.add_type_type(Type::Decimal);
            fbld.add_type_(dec.as_union_value());
            fbld.finish()
        };
        let fields = fbb.create_vector(&[field]);
        let mut sb = SchemaBuilder::new(fbb);
        sb.add_fields(fields);
        sb.add_endianness(Endianness::Big);
        sb.finish()
    });
    assert!(decode_arrow_ipc(&big_endian_dec).is_err());

    // 3. Decimal со scale = 300 (вне i8).
    let bad_scale = ipc_with_schema(|fbb| {
        let name = fbb.create_string("c");
        let dec = {
            let mut db = DecimalBuilder::new(fbb);
            db.add_precision(38);
            db.add_scale(300);
            db.add_bitWidth(128);
            db.finish()
        };
        let field = {
            let mut fbld = FieldBuilder::new(fbb);
            fbld.add_name(name);
            fbld.add_type_type(Type::Decimal);
            fbld.add_type_(dec.as_union_value());
            fbld.finish()
        };
        let fields = fbb.create_vector(&[field]);
        let mut sb = SchemaBuilder::new(fbb);
        sb.add_fields(fields);
        sb.finish()
    });
    assert!(decode_arrow_ipc(&bad_scale).is_err());

    // 4. Union с typeId = 200 (> i8::MAX).
    let bad_union = ipc_with_schema(|fbb| {
        let name = fbb.create_string("c");
        let child_name = fbb.create_string("u");
        let child = {
            let int = {
                let mut ib = arrow_ipc::IntBuilder::new(fbb);
                ib.add_bitWidth(8);
                ib.add_is_signed(true);
                ib.finish()
            };
            let mut fbld = FieldBuilder::new(fbb);
            fbld.add_name(child_name);
            fbld.add_type_type(Type::Int);
            fbld.add_type_(int.as_union_value());
            fbld.finish()
        };
        let ids = fbb.create_vector(&[200i32]);
        let union = {
            let mut ub = UnionBuilder::new(fbb);
            ub.add_mode(UnionMode::Sparse);
            ub.add_typeIds(ids);
            ub.finish()
        };
        let children = fbb.create_vector(&[child]);
        let field = {
            let mut fbld = FieldBuilder::new(fbb);
            fbld.add_name(name);
            fbld.add_type_type(Type::Union);
            fbld.add_type_(union.as_union_value());
            fbld.add_children(children);
            fbld.finish()
        };
        let fields = fbb.create_vector(&[field]);
        let mut sb = SchemaBuilder::new(fbb);
        sb.add_fields(fields);
        sb.finish()
    });
    assert!(decode_arrow_ipc(&bad_union).is_err());
}

// ---------------------------------------------------------------------------
// 4. Фаззинг декодеров JSON / Protobuf / Avro на битых и случайных данных
// ---------------------------------------------------------------------------

fn json_decoder() -> JsonCompiledSchema {
    let def = SchemaDefinition {
        id: SchemaId(2),
        generation: Generation::INITIAL,
        format: SchemaFormat::JsonSchema,
        subject: "events".into(),
        version: 1,
        definition: r#"{
            "type":"object",
            "required":["id","d","ts","tags"],
            "properties":{
                "id":{"type":"integer"},
                "d":{"type":"number"},
                "ts":{"type":"string"},
                "tags":{"type":"array","items":{"type":["integer","null"]}}
            }
        }"#
        .into(),
        columns: vec![
            col("id", "id", "Int64", false),
            col("d", "d", "Decimal(38, 5)", false),
            col("ts", "ts", "DateTime64(3, 'UTC')", false),
            col("tags", "tags", "Array(Nullable(Int32))", false),
        ],
    };
    JsonCompiledSchema::from_definition(&def).unwrap()
}

fn proto_decoder() -> ProtobufCompiledSchema {
    let nested = DescriptorProto {
        name: Some("User".into()),
        field: vec![FieldDescriptorProto {
            name: Some("id".into()),
            number: Some(1),
            r#type: Some(Type::Uint64 as i32),
            label: Some(Label::Optional as i32),
            ..Default::default()
        }],
        ..Default::default()
    };
    let root = DescriptorProto {
        name: Some("Event".into()),
        nested_type: vec![nested],
        field: vec![
            FieldDescriptorProto {
                name: Some("user".into()),
                number: Some(1),
                r#type: Some(Type::Message as i32),
                label: Some(Label::Optional as i32),
                type_name: Some(".test.Event.User".into()),
                ..Default::default()
            },
            FieldDescriptorProto {
                name: Some("tags".into()),
                number: Some(2),
                r#type: Some(Type::String as i32),
                label: Some(Label::Repeated as i32),
                ..Default::default()
            },
            FieldDescriptorProto {
                name: Some("opt".into()),
                number: Some(3),
                r#type: Some(Type::Int64 as i32),
                label: Some(Label::Optional as i32),
                ..Default::default()
            },
        ],
        ..Default::default()
    };
    let fds = FileDescriptorSet {
        file: vec![FileDescriptorProto {
            name: Some("test.proto".into()),
            package: Some("test".into()),
            message_type: vec![root],
            ..Default::default()
        }],
    }
    .encode_to_vec();
    let def = SchemaDefinition {
        id: SchemaId(3),
        generation: Generation::INITIAL,
        format: SchemaFormat::Protobuf,
        subject: "test.Event".into(),
        version: 1,
        definition: "message Event {}".into(),
        columns: vec![
            col("user.id", "user_id", "UInt64", false),
            col("tags", "tags", "Array(String)", false),
            col("opt", "opt", "Nullable(Int64)", true),
        ],
    };
    ProtobufCompiledSchema::from_definition(&def, &fds).unwrap()
}

fn avro_decoder() -> AvroCompiledSchema {
    let avro_json = r#"{
        "type":"record","name":"E","fields":[
            {"name":"id","type":"long"},
            {"name":"s","type":"string"},
            {"name":"opt","type":["null","int"],"default":null},
            {"name":"tags","type":{"type":"array","items":"string"}}
        ]
    }"#;
    let def = SchemaDefinition {
        id: SchemaId(4),
        generation: Generation::INITIAL,
        format: SchemaFormat::Avro,
        subject: "E".into(),
        version: 1,
        definition: avro_json.into(),
        columns: vec![
            col("id", "id", "Int64", false),
            col("s", "s", "String", false),
            col("opt", "opt", "Nullable(Int32)", true),
            col("tags", "tags", "Array(String)", false),
        ],
    };
    AvroCompiledSchema::from_definition(&def).unwrap()
}

#[test]
fn malformed_schema_payloads_never_panic() {
    let json_dec = json_decoder();
    let proto_dec = proto_decoder();
    let avro_dec = avro_decoder();

    let valid_json = br#"{"id":42,"d":-999999999999999999999999999999999999.99999,"ts":"2024-01-01T00:00:00.123Z","tags":[1,null,3]}"#;
    let valid_ndjson = [valid_json.as_slice(), b"\n", valid_json, b"\n"].concat();
    let mut avro_out = Vec::new();
    {
        let schema = apache_avro::Schema::parse_str(
            r#"{"type":"record","name":"E","fields":[{"name":"id","type":"long"},{"name":"s","type":"string"},{"name":"opt","type":["null","int"],"default":null},{"name":"tags","type":{"type":"array","items":"string"}}]}"#,
        )
        .unwrap();
        let mut writer = apache_avro::Writer::new(&schema, &mut avro_out).unwrap();
        let mut rec = apache_avro::types::Record::new(&schema).unwrap();
        rec.put("id", 42i64);
        rec.put("s", "hello");
        rec.put(
            "opt",
            apache_avro::types::Value::Union(1, Box::new(apache_avro::types::Value::Int(7))),
        );
        rec.put(
            "tags",
            apache_avro::types::Value::Array(vec![apache_avro::types::Value::String("a".into())]),
        );
        writer.append_value(rec).unwrap();
        writer.flush().unwrap();
    }
    assert_eq!(avro_dec.decode_arrow(&avro_out).unwrap().num_rows(), 1);

    let proto_schema = proto_decoder();
    let desc = proto_schema
        .pool()
        .get_message_by_name("test.Event")
        .unwrap();
    let mut msg = prost_reflect::DynamicMessage::new(desc.clone());
    let user_desc = desc.child_messages().next().unwrap();
    let mut user = prost_reflect::DynamicMessage::new(user_desc);
    user.set_field_by_name("id", prost_reflect::Value::U64(99));
    msg.set_field_by_name("user", prost_reflect::Value::Message(user));
    msg.set_field_by_name("opt", prost_reflect::Value::I64(-5));
    let proto_frame = msg.encode_to_vec();
    let mut delimited = Vec::new();
    // Ручной varint длины.
    let mut n = proto_frame.len();
    loop {
        let mut b = (n & 0x7f) as u8;
        n >>= 7;
        if n != 0 {
            b |= 0x80;
        }
        delimited.push(b);
        if n == 0 {
            break;
        }
    }
    delimited.extend_from_slice(&proto_frame);
    assert_eq!(
        proto_dec
            .decode_delimited_arrow(&delimited)
            .unwrap()
            .num_rows(),
        1
    );

    let deep_json = format!(
        "{{\"id\":1,\"d\":1,\"ts\":\"2024-01-01T00:00:00Z\",\"tags\":{}}}",
        "[".repeat(200) + "1" + &"]".repeat(200)
    );
    assert!(json_dec.decode_arrow(deep_json.as_bytes()).is_err());

    let mut state: u64 = 0xDEAD_BEEF_CAFE_BABE;
    let mut next_rand = || {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        state
    };

    for _ in 0..500 {
        let len = (next_rand() % 1024) as usize;
        let mut noise = vec![0u8; len];
        for b in &mut noise {
            *b = next_rand() as u8;
        }
        let _ = json_dec.decode_arrow(&noise);
        let _ = proto_dec.decode_arrow(&noise);
        let _ = proto_dec.decode_delimited_arrow(&noise);
        let _ = avro_dec.decode_arrow(&noise);
        let _ = avro_dec.validate_record(&noise);

        let mut j = valid_ndjson.clone();
        for _ in 0..(next_rand() % 5 + 1) {
            let idx = (next_rand() as usize) % j.len();
            j[idx] = next_rand() as u8;
        }
        let _ = json_dec.decode_arrow(&j);
        let _ = json_dec.decode_arrow(&j[..(next_rand() as usize % j.len())]);

        let mut p = delimited.clone();
        let idx = (next_rand() as usize) % p.len();
        p[idx] ^= (next_rand() % 256) as u8;
        let _ = proto_dec.decode_delimited_arrow(&p);
        let _ = proto_dec.decode_delimited_arrow(&p[..(next_rand() as usize % p.len())]);

        let mut a = avro_out.clone();
        for _ in 0..(next_rand() % 5 + 1) {
            let idx = (next_rand() as usize) % a.len();
            a[idx] = next_rand() as u8;
        }
        let _ = avro_dec.decode_arrow(&a);
        let _ = avro_dec.decode_arrow(&a[..(next_rand() as usize % a.len())]);
    }

    // Varint-переполнения в delimited Protobuf.
    for bad_varint in [
        vec![0xFF; 11],
        vec![0x80, 0x80, 0x80, 0x80, 0x80, 0x01],
        vec![0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0x02],
    ] {
        assert!(proto_dec.decode_delimited_arrow(&bad_varint).is_err());
    }
}
