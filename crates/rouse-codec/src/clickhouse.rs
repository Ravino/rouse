//! Кодирование Arrow `RecordBatch` в ClickHouse `FORMAT Native` и `FORMAT RowBinary`
//! и стандартное HTTP-сжатие (`Content-Encoding: zstd` / `lz4`).
//!
//! Native пишется как сырой блок (`num_columns`, `num_rows`, заголовки колонок и данные)
//! без TCP-обёрток `BlockInfo`/`Tables`. Типы колонок берутся из метаданных Arrow-схемы
//! ([`field_ch_type`]), поэтому кодирование не требует обращения к schema registry.

use std::collections::HashMap;
use std::io::{self, Write};

use arrow_array::{
    Array, ArrayRef, BooleanArray, Date32Array, Decimal128Array, FixedSizeBinaryArray,
    Float32Array, Float64Array, GenericListArray, Int8Array, Int16Array, Int32Array, Int64Array,
    LargeBinaryArray, LargeStringArray, StringArray, TimestampMicrosecondArray,
    TimestampMillisecondArray, TimestampNanosecondArray, TimestampSecondArray, UInt8Array,
    UInt16Array, UInt32Array, UInt64Array,
};
use bytes::{BufMut, Bytes, BytesMut};
use lz4_flex::frame::FrameEncoder;
use rouse_core::{Compression, PayloadFormat};

use crate::arrow::{RecordBatch, field_ch_type};
use crate::ch_type::ChType;
use crate::error::CodecError;

const LC_VERSION: u64 = 1;
const LC_INDEX_U8: u64 = 0x600;
const LC_INDEX_U16: u64 = 0x601;
const LC_INDEX_U32: u64 = 0x602;

/// Результат кодирования и сжатия батча для ClickHouse HTTP.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EncodedClickHouseBatch {
    /// Тело HTTP-запроса после сжатия (или несжатый payload при [`Compression::None`]).
    pub body: Bytes,
    /// Число строк в батче.
    pub rows: u64,
    /// Размер несжатого тела в байтах.
    pub uncompressed_len: usize,
    /// Размер сжатого тела в байтах.
    pub compressed_len: usize,
}

/// Кодирует `RecordBatch` в указанный формат ClickHouse и сжимает стандартным HTTP-кодеком.
pub fn encode_clickhouse_batch(
    batch: &RecordBatch,
    format: PayloadFormat,
    compression: Compression,
) -> Result<EncodedClickHouseBatch, CodecError> {
    let mut raw = BytesMut::new();
    match format {
        PayloadFormat::Native => encode_native_into(batch, &mut raw)?,
        PayloadFormat::RowBinary => encode_rowbinary_into(batch, &mut raw)?,
        other => {
            return Err(CodecError::Encode(format!(
                "формат {other:?} не поддерживается ClickHouse egress"
            )));
        }
    }
    let rows = batch.num_rows() as u64;
    let uncompressed_len = raw.len();
    if compression == Compression::None {
        return Ok(EncodedClickHouseBatch {
            body: raw.freeze(),
            rows,
            uncompressed_len,
            compressed_len: uncompressed_len,
        });
    }
    let mut out = BytesMut::with_capacity(uncompressed_len / 2 + 64);
    compress_body(&raw, compression, &mut out)?;
    let compressed_len = out.len();
    Ok(EncodedClickHouseBatch {
        body: out.freeze(),
        rows,
        uncompressed_len,
        compressed_len,
    })
}

/// Кодирует батч в `FORMAT Native` в новый буфер.
pub fn encode_native(batch: &RecordBatch) -> Result<Bytes, CodecError> {
    let mut out = BytesMut::with_capacity(batch.num_rows() * batch.num_columns() * 8 + 64);
    encode_native_into(batch, &mut out)?;
    Ok(out.freeze())
}

/// Кодирует батч в `FORMAT Native`, добавляя данные в переиспользуемый `out`.
pub fn encode_native_into(batch: &RecordBatch, out: &mut BytesMut) -> Result<(), CodecError> {
    if batch.num_columns() == 0 {
        return Err(CodecError::Encode("пустой батч без колонок".into()));
    }
    put_varint(out, batch.num_columns() as u64);
    put_varint(out, batch.num_rows() as u64);
    for (idx, field) in batch.schema().fields().iter().enumerate() {
        let ch_type = field_ch_type(field)?;
        put_ch_string(out, field.name().as_bytes());
        put_ch_string(out, ch_type.to_string().as_bytes());
        let col = batch.column(idx);
        if !ch_type.is_nullable() && col.null_count() > 0 {
            return Err(CodecError::Encode(format!(
                "колонка {:?} не Nullable, но содержит NULL",
                field.name()
            )));
        }
        write_native_column(out, col.as_ref(), &ch_type)?;
    }
    Ok(())
}

/// Кодирует батч в `FORMAT RowBinary` (без заголовка) в новый буфер.
pub fn encode_rowbinary(batch: &RecordBatch) -> Result<Bytes, CodecError> {
    let mut out = BytesMut::with_capacity(batch.num_rows() * batch.num_columns() * 8 + 64);
    encode_rowbinary_into(batch, &mut out)?;
    Ok(out.freeze())
}

/// Кодирует батч в `FORMAT RowBinary` (без заголовка), добавляя данные в `out`.
pub fn encode_rowbinary_into(batch: &RecordBatch, out: &mut BytesMut) -> Result<(), CodecError> {
    if batch.num_columns() == 0 {
        return Err(CodecError::Encode("пустой батч без колонок".into()));
    }
    let columns: Vec<ArrayRef> = batch.columns().to_vec();
    let types: Vec<ChType> = batch
        .schema()
        .fields()
        .iter()
        .map(|field| field_ch_type(field.as_ref()))
        .collect::<Result<_, _>>()?;
    for (idx, col) in columns.iter().enumerate() {
        if !types[idx].is_nullable() && col.null_count() > 0 {
            return Err(CodecError::Encode(format!(
                "колонка {:?} не Nullable, но содержит NULL",
                batch.schema().field(idx).name()
            )));
        }
    }
    let layouts: Vec<Option<ListLayout<'_>>> = columns
        .iter()
        .zip(&types)
        .map(|(col, ch_type)| ListLayout::for_column(col.as_ref(), ch_type))
        .collect::<Result<_, _>>()?;
    for row in 0..batch.num_rows() {
        for ((col, ch_type), list_layout) in columns.iter().zip(&types).zip(&layouts) {
            write_rowbinary_value(out, col.as_ref(), row, ch_type, *list_layout)?;
        }
    }
    Ok(())
}

/// Сжимает несжатое тело в стандартный HTTP-фрейм zstd или LZ4 Frame.
///
/// Для [`Compression::None`] копирует `body` в `out` без преобразования.
/// Для [`Compression::Zstd`] проверяет допустимый диапазон уровня `[-7, 22]`.
pub fn compress_body(
    body: &[u8],
    compression: Compression,
    out: &mut BytesMut,
) -> Result<(), CodecError> {
    match compression {
        Compression::None => out.extend_from_slice(body),
        Compression::Zstd { level } => {
            if !(-7..=22).contains(&level) {
                return Err(CodecError::Encode(format!(
                    "недопустимый уровень zstd {level} (ожидался -7..=22)"
                )));
            }
            let writer = BytesMutWriter(out);
            zstd::stream::copy_encode(body, writer, level)
                .map_err(|err| CodecError::Encode(format!("zstd: {err}")))?;
        }
        Compression::Lz4 => {
            let writer = BytesMutWriter(out);
            let mut encoder = FrameEncoder::new(writer);
            encoder
                .write_all(body)
                .map_err(|err| CodecError::Encode(format!("lz4: {err}")))?;
            encoder
                .finish()
                .map_err(|err| CodecError::Encode(format!("lz4: {err}")))?;
        }
    }
    Ok(())
}

struct BytesMutWriter<'a>(&'a mut BytesMut);

impl Write for BytesMutWriter<'_> {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.0.put_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

fn put_varint(out: &mut BytesMut, mut value: u64) {
    while value >= 0x80 {
        out.put_u8((value as u8 & 0x7f) | 0x80);
        value >>= 7;
    }
    out.put_u8(value as u8);
}

fn put_ch_string(out: &mut BytesMut, bytes: &[u8]) {
    put_varint(out, bytes.len() as u64);
    out.put_slice(bytes);
}

fn write_native_column(
    out: &mut BytesMut,
    col: &dyn Array,
    ch_type: &ChType,
) -> Result<(), CodecError> {
    match ch_type {
        ChType::Nullable(inner) => {
            for row in 0..col.len() {
                out.put_u8(u8::from(col.is_null(row)));
            }
            write_native_values(out, col, inner)
        }
        ChType::LowCardinality(inner) => write_low_cardinality(out, col, inner),
        ChType::Array(inner) => {
            let layout = ListLayout::for_column(col, ch_type)?
                .ok_or_else(|| CodecError::Encode("колонка Array не является List".into()))?;
            let (offsets_len, flat) = match layout {
                ListLayout::I32(offsets, flat) => (offsets.len(), flat),
                ListLayout::I64(offsets, flat) => (offsets.len(), flat),
            };
            if offsets_len != col.len() + 1 {
                return Err(CodecError::Encode(
                    "некорректная длина offsets Array".into(),
                ));
            }
            let base = layout.first_offset()?;
            if !col.is_empty() {
                for row in 0..col.len() {
                    let (_, end, _) = layout.row_bounds(row)?;
                    let rel = end.checked_sub(base).ok_or_else(|| {
                        CodecError::Encode("нарушен порядок offsets Array".into())
                    })?;
                    let rel = u64::try_from(rel)
                        .map_err(|_| CodecError::Encode("offset Array превысил u64".into()))?;
                    out.put_u64_le(rel);
                }
            }
            if col.is_empty() {
                return Ok(());
            }
            let total = layout
                .last_offset()?
                .checked_sub(base)
                .ok_or_else(|| CodecError::Encode("нарушен диапазон offsets Array".into()))?;
            if base.saturating_add(total) > flat.len() {
                return Err(CodecError::Encode(
                    "offsets Array выходят за длину values".into(),
                ));
            }
            let sliced = flat.slice(base, total);
            write_native_values(out, sliced.as_ref(), inner)
        }
        leaf => write_native_values(out, col, leaf),
    }
}

fn write_native_values(
    out: &mut BytesMut,
    col: &dyn Array,
    ch_type: &ChType,
) -> Result<(), CodecError> {
    match ch_type {
        ChType::Nullable(_) | ChType::LowCardinality(_) | ChType::Array(_) => {
            write_native_column(out, col, ch_type)
        }
        ChType::UInt8 => {
            let arr = downcast::<UInt8Array>(col, ch_type)?;
            out.put_slice(arr.values().as_ref());
            Ok(())
        }
        ChType::Int8 => {
            let arr = downcast::<Int8Array>(col, ch_type)?;
            for &v in arr.values().as_ref() {
                out.put_u8(v as u8);
            }
            Ok(())
        }
        ChType::UInt16 => {
            let arr = downcast::<UInt16Array>(col, ch_type)?;
            for &v in arr.values().as_ref() {
                out.put_u16_le(v);
            }
            Ok(())
        }
        ChType::Int16 => {
            let arr = downcast::<Int16Array>(col, ch_type)?;
            for &v in arr.values().as_ref() {
                out.put_i16_le(v);
            }
            Ok(())
        }
        ChType::UInt32 => {
            let arr = downcast::<UInt32Array>(col, ch_type)?;
            for &v in arr.values().as_ref() {
                out.put_u32_le(v);
            }
            Ok(())
        }
        ChType::Int32 => {
            let arr = downcast::<Int32Array>(col, ch_type)?;
            for &v in arr.values().as_ref() {
                out.put_i32_le(v);
            }
            Ok(())
        }
        ChType::UInt64 => {
            let arr = downcast::<UInt64Array>(col, ch_type)?;
            for &v in arr.values().as_ref() {
                out.put_u64_le(v);
            }
            Ok(())
        }
        ChType::Int64 => {
            let arr = downcast::<Int64Array>(col, ch_type)?;
            for &v in arr.values().as_ref() {
                out.put_i64_le(v);
            }
            Ok(())
        }
        ChType::Float32 => {
            let arr = downcast::<Float32Array>(col, ch_type)?;
            for &v in arr.values().as_ref() {
                out.put_u32_le(v.to_bits());
            }
            Ok(())
        }
        ChType::Float64 => {
            let arr = downcast::<Float64Array>(col, ch_type)?;
            for &v in arr.values().as_ref() {
                out.put_u64_le(v.to_bits());
            }
            Ok(())
        }
        ChType::Boolean => {
            let arr = downcast::<BooleanArray>(col, ch_type)?;
            for row in 0..arr.len() {
                out.put_u8(u8::from(arr.value(row)));
            }
            Ok(())
        }
        ChType::String => {
            for row in 0..col.len() {
                if col.is_null(row) {
                    // Внутри Nullable-обёртки Native значение NULL кодируется пустой строкой.
                    out.put_u8(0);
                } else {
                    write_rowbinary_value(out, col, row, ch_type, None)?;
                }
            }
            Ok(())
        }
        ChType::FixedString(size) => {
            let arr = downcast::<FixedSizeBinaryArray>(col, ch_type)?;
            for row in 0..arr.len() {
                if arr.is_null(row) {
                    out.put_bytes(0, *size);
                } else {
                    out.put_slice(arr.value(row));
                }
            }
            Ok(())
        }
        ChType::Date32 => {
            let arr = downcast::<Date32Array>(col, ch_type)?;
            for row in 0..arr.len() {
                let days = if arr.is_null(row) { 0 } else { arr.value(row) };
                out.put_i32_le(days);
            }
            Ok(())
        }
        ChType::DateTime64 { precision, .. } => {
            for row in 0..col.len() {
                let ticks = if col.is_null(row) {
                    0
                } else {
                    datetime64_ticks(col, row, *precision)?
                };
                out.put_i64_le(ticks);
            }
            Ok(())
        }
        ChType::Decimal128 { precision, scale } => {
            let arr = downcast::<Decimal128Array>(col, ch_type)?;
            for row in 0..arr.len() {
                let raw = if arr.is_null(row) { 0 } else { arr.value(row) };
                write_decimal_raw(out, raw, *precision, *scale)?;
            }
            Ok(())
        }
    }
}

fn write_low_cardinality(
    out: &mut BytesMut,
    col: &dyn Array,
    inner: &ChType,
) -> Result<(), CodecError> {
    let (nullable_inner, leaf) = match inner {
        ChType::Nullable(leaf) => (true, leaf.as_ref()),
        other => (false, other),
    };
    if matches!(
        leaf,
        ChType::Array(_) | ChType::LowCardinality(_) | ChType::Nullable(_)
    ) {
        return Err(CodecError::Encode(format!(
            "неподдерживаемый тип внутри LowCardinality: {inner}"
        )));
    }
    let mut dict: Vec<Bytes> = Vec::new();
    let mut lookup: HashMap<Bytes, u32> = HashMap::new();
    if nullable_inner {
        // В ClickHouse NULL в LowCardinality(Nullable(T)) кодируется нулевым индексом словаря,
        // а значение по индексу 0 — нулевой/пустой ключ. Не-null пустая строка получает индекс 1.
        let mut zero = BytesMut::new();
        write_zero_value(&mut zero, leaf);
        dict.push(zero.freeze());
    }
    let mut indices: Vec<u32> = Vec::with_capacity(col.len());
    let mut scratch = BytesMut::new();
    for row in 0..col.len() {
        scratch.clear();
        if col.is_null(row) {
            if nullable_inner {
                indices.push(0);
                continue;
            }
            return Err(CodecError::Encode(
                "LowCardinality с NULL не поддерживается; используйте LowCardinality(Nullable(T))"
                    .into(),
            ));
        }
        write_rowbinary_value(&mut scratch, col, row, leaf, None)?;
        let key = scratch.split().freeze();
        let idx = match lookup.get(&key) {
            Some(&existing) => existing,
            None => {
                let new_idx = u32::try_from(dict.len()).map_err(|_| {
                    CodecError::Encode("словарь LowCardinality превысил u32".into())
                })?;
                lookup.insert(key.clone(), new_idx);
                dict.push(key);
                new_idx
            }
        };
        indices.push(idx);
    }
    let index_tag = if dict.len() <= 256 {
        LC_INDEX_U8
    } else if dict.len() <= 65_536 {
        LC_INDEX_U16
    } else {
        LC_INDEX_U32
    };
    out.put_u64_le(LC_VERSION);
    out.put_u64_le(index_tag);
    out.put_u64_le(dict.len() as u64);
    for key in &dict {
        // `write_rowbinary_value` для String уже записал varint-длину ключа.
        out.put_slice(key);
    }
    out.put_u64_le(indices.len() as u64);
    for idx in indices {
        match index_tag {
            LC_INDEX_U8 => out.put_u8(idx as u8),
            LC_INDEX_U16 => out.put_u16_le(idx as u16),
            _ => out.put_u32_le(idx),
        }
    }
    Ok(())
}

#[derive(Clone, Copy)]
enum ListLayout<'a> {
    I32(&'a [i32], &'a dyn Array),
    I64(&'a [i64], &'a dyn Array),
}

impl<'a> ListLayout<'a> {
    /// Извлекает срезы offsets и values один раз на колонку без аллокации `Vec<usize>`.
    fn for_column(col: &'a dyn Array, ch_type: &ChType) -> Result<Option<Self>, CodecError> {
        match ch_type {
            ChType::Nullable(inner) | ChType::LowCardinality(inner) => Self::for_column(col, inner),
            ChType::Array(_) => {
                if let Some(list) = col.as_any().downcast_ref::<GenericListArray<i32>>() {
                    Ok(Some(Self::I32(
                        list.value_offsets(),
                        list.values().as_ref(),
                    )))
                } else if let Some(list) =
                    col.as_any().downcast_ref::<arrow_array::LargeListArray>()
                {
                    Ok(Some(Self::I64(
                        list.value_offsets(),
                        list.values().as_ref(),
                    )))
                } else {
                    Err(CodecError::Encode(format!(
                        "Arrow тип {:?} не является List для Array",
                        col.data_type()
                    )))
                }
            }
            _ => Ok(None),
        }
    }

    fn first_offset(self) -> Result<usize, CodecError> {
        let raw = match self {
            Self::I32(offsets, _) => offsets.first().map(|&v| i64::from(v)),
            Self::I64(offsets, _) => offsets.first().copied(),
        };
        raw.ok_or_else(|| CodecError::Encode("пустой массив offsets Array".into()))?
            .try_into()
            .map_err(|_| CodecError::Encode("отрицательный offset Array".into()))
    }

    fn last_offset(self) -> Result<usize, CodecError> {
        let raw = match self {
            Self::I32(offsets, _) => offsets.last().map(|&v| i64::from(v)),
            Self::I64(offsets, _) => offsets.last().copied(),
        };
        raw.ok_or_else(|| CodecError::Encode("пустой массив offsets Array".into()))?
            .try_into()
            .map_err(|_| CodecError::Encode("отрицательный offset Array".into()))
    }

    fn row_bounds(self, row: usize) -> Result<(usize, usize, &'a dyn Array), CodecError> {
        let to_usize = |v: i64| {
            usize::try_from(v).map_err(|_| CodecError::Encode("отрицательный offset Array".into()))
        };
        let (start, end, values) = match self {
            Self::I32(offsets, values) => {
                let start = *offsets
                    .get(row)
                    .ok_or_else(|| CodecError::Encode("выход за границы offsets Array".into()))?;
                let end = *offsets
                    .get(row + 1)
                    .ok_or_else(|| CodecError::Encode("выход за границы offsets Array".into()))?;
                (
                    to_usize(i64::from(start))?,
                    to_usize(i64::from(end))?,
                    values,
                )
            }
            Self::I64(offsets, values) => {
                let start = *offsets
                    .get(row)
                    .ok_or_else(|| CodecError::Encode("выход за границы offsets Array".into()))?;
                let end = *offsets
                    .get(row + 1)
                    .ok_or_else(|| CodecError::Encode("выход за границы offsets Array".into()))?;
                (to_usize(start)?, to_usize(end)?, values)
            }
        };
        end.checked_sub(start)
            .ok_or_else(|| CodecError::Encode("нарушен порядок offsets Array".into()))?;
        Ok((start, end, values))
    }
}

fn write_rowbinary_value(
    out: &mut BytesMut,
    col: &dyn Array,
    row: usize,
    ch_type: &ChType,
    list_layout: Option<ListLayout<'_>>,
) -> Result<(), CodecError> {
    if let ChType::Nullable(inner) = ch_type {
        if col.is_null(row) {
            out.put_u8(1);
            return Ok(());
        }
        out.put_u8(0);
        return write_rowbinary_value(out, col, row, inner, list_layout);
    }
    if let ChType::LowCardinality(inner) = ch_type {
        return write_rowbinary_value(out, col, row, inner, list_layout);
    }
    if col.is_null(row) {
        return Err(CodecError::Encode("NULL в не-nullable колонке".into()));
    }
    match ch_type {
        ChType::Nullable(_) => unreachable!(),
        ChType::LowCardinality(_) => unreachable!(),
        ChType::Array(inner) => {
            let layout = list_layout.ok_or_else(|| {
                CodecError::Encode("колонка Array не содержит предвычисленный layout".into())
            })?;
            let (start, end, flat) = layout.row_bounds(row)?;
            if end > flat.len() {
                return Err(CodecError::Encode(
                    "offsets Array выходят за длину values".into(),
                ));
            }
            put_varint(out, (end - start) as u64);
            let child_layout = ListLayout::for_column(flat, inner)?;
            for item_idx in start..end {
                write_rowbinary_value(out, flat, item_idx, inner, child_layout)?;
            }
            return Ok(());
        }
        ChType::UInt8 => out.put_u8(downcast::<UInt8Array>(col, ch_type)?.value(row)),
        ChType::Int8 => out.put_u8(downcast::<Int8Array>(col, ch_type)?.value(row) as u8),
        ChType::UInt16 => out.put_u16_le(downcast::<UInt16Array>(col, ch_type)?.value(row)),
        ChType::Int16 => out.put_i16_le(downcast::<Int16Array>(col, ch_type)?.value(row)),
        ChType::UInt32 => out.put_u32_le(downcast::<UInt32Array>(col, ch_type)?.value(row)),
        ChType::Int32 => out.put_i32_le(downcast::<Int32Array>(col, ch_type)?.value(row)),
        ChType::UInt64 => out.put_u64_le(downcast::<UInt64Array>(col, ch_type)?.value(row)),
        ChType::Int64 => out.put_i64_le(downcast::<Int64Array>(col, ch_type)?.value(row)),
        ChType::Float32 => {
            out.put_u32_le(downcast::<Float32Array>(col, ch_type)?.value(row).to_bits());
        }
        ChType::Float64 => {
            out.put_u64_le(downcast::<Float64Array>(col, ch_type)?.value(row).to_bits());
        }
        ChType::Boolean => {
            out.put_u8(u8::from(downcast::<BooleanArray>(col, ch_type)?.value(row)));
        }
        ChType::String => match col.data_type() {
            arrow_schema::DataType::Utf8 => put_ch_string(
                out,
                downcast::<StringArray>(col, ch_type)?.value(row).as_bytes(),
            ),
            arrow_schema::DataType::LargeUtf8 => put_ch_string(
                out,
                downcast::<LargeStringArray>(col, ch_type)?
                    .value(row)
                    .as_bytes(),
            ),
            arrow_schema::DataType::Binary => put_ch_string(
                out,
                downcast::<arrow_array::BinaryArray>(col, ch_type)?.value(row),
            ),
            arrow_schema::DataType::LargeBinary => {
                put_ch_string(out, downcast::<LargeBinaryArray>(col, ch_type)?.value(row))
            }
            other => {
                return Err(CodecError::Encode(format!(
                    "Arrow тип {other:?} не соответствует ClickHouse String"
                )));
            }
        },
        ChType::FixedString(size) => {
            let bytes = downcast::<FixedSizeBinaryArray>(col, ch_type)?.value(row);
            if bytes.len() != *size {
                return Err(CodecError::Encode("неверная длина FixedString".into()));
            }
            out.put_slice(bytes);
        }
        ChType::Date32 => {
            let days = downcast::<Date32Array>(col, ch_type)?.value(row);
            out.put_i32_le(days);
        }
        ChType::DateTime64 { precision, .. } => {
            out.put_i64_le(datetime64_ticks(col, row, *precision)?);
        }
        ChType::Decimal128 { precision, scale } => {
            let raw = downcast::<Decimal128Array>(col, ch_type)?.value(row);
            write_decimal_raw(out, raw, *precision, *scale)?;
        }
    }
    Ok(())
}

/// Записывает нулевое значение ключа словаря для `LowCardinality(Nullable(T))`.
fn write_zero_value(out: &mut BytesMut, leaf: &ChType) {
    match leaf {
        ChType::UInt8 | ChType::Int8 | ChType::Boolean => out.put_u8(0),
        ChType::UInt16 | ChType::Int16 => out.put_u16_le(0),
        ChType::UInt32 | ChType::Int32 | ChType::Float32 | ChType::Date32 => out.put_u32_le(0),
        ChType::UInt64 | ChType::Int64 | ChType::Float64 | ChType::DateTime64 { .. } => {
            out.put_u64_le(0)
        }
        ChType::Decimal128 { precision, .. } => {
            if *precision <= 9 {
                out.put_i32_le(0);
            } else if *precision <= 18 {
                out.put_i64_le(0);
            } else {
                out.put_i128_le(0);
            }
        }
        ChType::FixedString(n) => out.put_bytes(0, *n),
        // Пустая строка (varint 0) и пустой массив для String и прочих типов.
        _ => out.put_u8(0),
    }
}

/// Записывает десятичное значение в двоичном формате ClickHouse с шириной по `Decimal(P, S)`:
/// `P <= 9` — 4 байта (`i32`), `P <= 18` — 8 байт (`i64`), иначе — 16 байт (`i128`).
fn write_decimal_raw(
    out: &mut BytesMut,
    raw: i128,
    precision: u8,
    scale: u8,
) -> Result<(), CodecError> {
    let limit = 10_i128
        .checked_pow(u32::from(precision))
        .ok_or_else(|| CodecError::Encode("переполнение точности Decimal".into()))?;
    if raw >= limit || raw <= -limit {
        return Err(CodecError::Encode(format!(
            "значение {raw} вне диапазона Decimal({precision}, {scale})"
        )));
    }
    if precision <= 9 {
        let v = i32::try_from(raw).map_err(|_| {
            CodecError::Encode(format!(
                "Decimal({precision}, {scale}) значение {raw} не помещается в i32"
            ))
        })?;
        out.put_i32_le(v);
    } else if precision <= 18 {
        let v = i64::try_from(raw).map_err(|_| {
            CodecError::Encode(format!(
                "Decimal({precision}, {scale}) значение {raw} не помещается в i64"
            ))
        })?;
        out.put_i64_le(v);
    } else {
        out.put_i128_le(raw);
    }
    Ok(())
}

fn datetime64_ticks(col: &dyn Array, row: usize, precision: u8) -> Result<i64, CodecError> {
    match precision {
        0 => Ok(downcast::<TimestampSecondArray>(
            col,
            &ChType::DateTime64 {
                precision,
                timezone: None,
            },
        )?
        .value(row)),
        3 => Ok(downcast::<TimestampMillisecondArray>(
            col,
            &ChType::DateTime64 {
                precision,
                timezone: None,
            },
        )?
        .value(row)),
        6 => Ok(downcast::<TimestampMicrosecondArray>(
            col,
            &ChType::DateTime64 {
                precision,
                timezone: None,
            },
        )?
        .value(row)),
        9 => Ok(downcast::<TimestampNanosecondArray>(
            col,
            &ChType::DateTime64 {
                precision,
                timezone: None,
            },
        )?
        .value(row)),
        _ => Ok(downcast::<Int64Array>(
            col,
            &ChType::DateTime64 {
                precision,
                timezone: None,
            },
        )?
        .value(row)),
    }
}

fn downcast<'a, T: 'static>(col: &'a dyn Array, ch_type: &ChType) -> Result<&'a T, CodecError> {
    col.as_any().downcast_ref::<T>().ok_or_else(|| {
        CodecError::Encode(format!(
            "Arrow тип {:?} не соответствует ClickHouse {ch_type}",
            col.data_type()
        ))
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::{Decimal128Array, FixedSizeBinaryArray, Int64Array, UInt64Array};
    use arrow_buffer::{Buffer, OffsetBuffer};
    use arrow_schema::{DataType, Field, Schema, TimeUnit};
    use lz4_flex::frame::FrameDecoder;
    use proptest::prelude::*;
    use std::io::Read;
    use std::sync::Arc;

    fn batch_of(fields: Vec<Field>, cols: Vec<ArrayRef>) -> RecordBatch {
        RecordBatch::try_new(Arc::new(Schema::new(fields)), cols).unwrap()
    }

    #[test]
    fn golden_native_and_rowbinary_all_types() {
        let fields = vec![
            Field::new("u8", DataType::UInt8, false),
            Field::new("i64", DataType::Int64, false),
            Field::new("s", DataType::Utf8, false),
            Field::new("fs", DataType::FixedSizeBinary(4), false),
            Field::new("n", DataType::Int64, true).with_metadata(
                [("rouse:ch_type".into(), "Nullable(Int64)".into())]
                    .into_iter()
                    .collect(),
            ),
            Field::new("lc", DataType::Utf8, false).with_metadata(
                [("rouse:ch_type".into(), "LowCardinality(String)".into())]
                    .into_iter()
                    .collect(),
            ),
            Field::new(
                "ts",
                DataType::Timestamp(TimeUnit::Millisecond, Some("UTC".into())),
                false,
            )
            .with_metadata(
                [("rouse:ch_type".into(), "DateTime64(3, 'UTC')".into())]
                    .into_iter()
                    .collect(),
            ),
            Field::new("dec", DataType::Decimal128(38, 2), false),
            Field::new("d", DataType::Date32, false),
            Field::new("b", DataType::Boolean, false),
        ];
        // FixedSizeBinary(4) ожидает ровно 4 байта.
        let fs = FixedSizeBinaryArray::try_new(4, Buffer::from_vec(b"ab\0\0xyz\0".to_vec()), None)
            .unwrap();
        let cols: Vec<ArrayRef> = vec![
            Arc::new(UInt8Array::from(vec![1, 255])),
            Arc::new(Int64Array::from(vec![i64::MIN, i64::MAX])),
            Arc::new(StringArray::from(vec!["hi", "ёж"])),
            Arc::new(fs),
            Arc::new(Int64Array::from(vec![None, Some(42)])),
            Arc::new(StringArray::from(vec!["a", "b"])),
            Arc::new(
                TimestampMillisecondArray::from(vec![1700000000123, -1])
                    .with_timezone("UTC".to_owned()),
            ),
            Arc::new(
                Decimal128Array::from(vec![12345, -500])
                    .with_precision_and_scale(38, 2)
                    .unwrap(),
            ),
            Arc::new(Date32Array::from(vec![0, 19000])),
            Arc::new(BooleanArray::from(vec![true, false])),
        ];
        let batch = batch_of(fields, cols);

        let native = encode_native(&batch).unwrap();
        fn push_str(out: &mut Vec<u8>, s: &str) {
            assert!(s.len() < 128);
            out.push(s.len() as u8);
            out.extend_from_slice(s.as_bytes());
        }
        let mut expected = Vec::new();
        // 10 колонок, 2 строки.
        expected.extend_from_slice(&[10, 2]);
        push_str(&mut expected, "u8");
        push_str(&mut expected, "UInt8");
        expected.extend_from_slice(&[1, 255]);
        push_str(&mut expected, "i64");
        push_str(&mut expected, "Int64");
        expected.extend_from_slice(&i64::MIN.to_le_bytes());
        expected.extend_from_slice(&i64::MAX.to_le_bytes());
        push_str(&mut expected, "s");
        push_str(&mut expected, "String");
        push_str(&mut expected, "hi");
        push_str(&mut expected, "ёж");
        push_str(&mut expected, "fs");
        push_str(&mut expected, "FixedString(4)");
        expected.extend_from_slice(b"ab\0\0xyz\0");
        push_str(&mut expected, "n");
        push_str(&mut expected, "Nullable(Int64)");
        expected.extend_from_slice(&[1, 0]);
        expected.extend_from_slice(&0i64.to_le_bytes());
        expected.extend_from_slice(&42i64.to_le_bytes());
        push_str(&mut expected, "lc");
        push_str(&mut expected, "LowCardinality(String)");
        expected.extend_from_slice(&1u64.to_le_bytes());
        expected.extend_from_slice(&0x600u64.to_le_bytes());
        expected.extend_from_slice(&2u64.to_le_bytes());
        push_str(&mut expected, "a");
        push_str(&mut expected, "b");
        expected.extend_from_slice(&2u64.to_le_bytes());
        expected.extend_from_slice(&[0, 1]);
        push_str(&mut expected, "ts");
        push_str(&mut expected, "DateTime64(3, 'UTC')");
        expected.extend_from_slice(&1700000000123i64.to_le_bytes());
        expected.extend_from_slice(&(-1i64).to_le_bytes());
        push_str(&mut expected, "dec");
        push_str(&mut expected, "Decimal(38, 2)");
        expected.extend_from_slice(&12345i128.to_le_bytes());
        expected.extend_from_slice(&(-500i128).to_le_bytes());
        push_str(&mut expected, "d");
        push_str(&mut expected, "Date32");
        expected.extend_from_slice(&0i32.to_le_bytes());
        expected.extend_from_slice(&19000i32.to_le_bytes());
        push_str(&mut expected, "b");
        push_str(&mut expected, "Bool");
        expected.extend_from_slice(&[1, 0]);

        assert_eq!(native.as_ref(), expected.as_slice());

        let rb = encode_rowbinary(&batch).unwrap();
        let mut expected_rb = Vec::new();
        // row 0
        expected_rb.push(1);
        expected_rb.extend_from_slice(&i64::MIN.to_le_bytes());
        expected_rb.extend_from_slice(&[2, b'h', b'i']);
        expected_rb.extend_from_slice(b"ab\0\0");
        expected_rb.push(1); // null
        expected_rb.extend_from_slice(&[1, b'a']);
        expected_rb.extend_from_slice(&1700000000123i64.to_le_bytes());
        expected_rb.extend_from_slice(&12345i128.to_le_bytes());
        expected_rb.extend_from_slice(&0i32.to_le_bytes());
        expected_rb.push(1);
        // row 1
        expected_rb.push(255);
        expected_rb.extend_from_slice(&i64::MAX.to_le_bytes());
        expected_rb.extend_from_slice(&[4, 0xd1, 0x91, 0xd0, 0xb6]);
        expected_rb.extend_from_slice(b"xyz\0");
        expected_rb.push(0);
        expected_rb.extend_from_slice(&42i64.to_le_bytes());
        expected_rb.extend_from_slice(&[1, b'b']);
        expected_rb.extend_from_slice(&(-1i64).to_le_bytes());
        expected_rb.extend_from_slice(&(-500i128).to_le_bytes());
        expected_rb.extend_from_slice(&19000i32.to_le_bytes());
        expected_rb.push(0);
        assert_eq!(rb.as_ref(), expected_rb.as_slice());
    }

    #[test]
    #[cfg(feature = "schemas")]
    fn array_nullable_and_empty_batch() {
        let field = Field::new(
            "arr",
            DataType::List(Arc::new(Field::new("item", DataType::Int32, true))),
            false,
        )
        .with_metadata(
            [("rouse:ch_type".into(), "Array(Nullable(Int32))".into())]
                .into_iter()
                .collect(),
        );
        let mut b = crate::arrow::ColumnBuilder::new(&ChType::Array(Box::new(ChType::Nullable(
            Box::new(ChType::Int32),
        ))))
        .unwrap();
        b.push(crate::arrow::ScalarValue::List(vec![
            crate::arrow::ScalarValue::Signed(1),
            crate::arrow::ScalarValue::Null,
        ]))
        .unwrap();
        b.push(crate::arrow::ScalarValue::List(vec![])).unwrap();
        let arr = b.finish(&field).unwrap();
        let batch = batch_of(vec![field], vec![arr]);
        let native = encode_native(&batch).unwrap();
        let mut expected = Vec::new();
        expected.extend_from_slice(&[
            1, 2, 3, b'a', b'r', b'r', 22, b'A', b'r', b'r', b'a', b'y', b'(', b'N', b'u', b'l',
            b'l', b'a', b'b', b'l', b'e', b'(', b'I', b'n', b't', b'3', b'2', b')', b')',
        ]);
        expected.extend_from_slice(&2u64.to_le_bytes()); // кумулятивный конец строки 0
        expected.extend_from_slice(&2u64.to_le_bytes()); // кумулятивный конец строки 1
        expected.extend_from_slice(&[0, 1]); // null map: [1, NULL]
        expected.extend_from_slice(&1i32.to_le_bytes());
        expected.extend_from_slice(&0i32.to_le_bytes());
        assert_eq!(native.as_ref(), expected.as_slice());

        let empty = batch.slice(0, 0);
        assert_eq!(
            encode_native(&empty).unwrap().as_ref(),
            &[
                1, 0, 3, b'a', b'r', b'r', 22, b'A', b'r', b'r', b'a', b'y', b'(', b'N', b'u',
                b'l', b'l', b'a', b'b', b'l', b'e', b'(', b'I', b'n', b't', b'3', b'2', b')', b')'
            ]
        );
        assert!(encode_rowbinary(&empty).unwrap().is_empty());
    }

    #[test]
    fn date32_and_decimal_widths_and_boundaries() {
        let ch_ty = |s: &str| {
            [(crate::ch_type::CH_TYPE_METADATA_KEY.into(), s.to_owned())]
                .into_iter()
                .collect()
        };
        let fields = vec![
            Field::new("d", DataType::Date32, false).with_metadata(ch_ty("Date32")),
            Field::new("d32", DataType::Decimal128(9, 2), false)
                .with_metadata(ch_ty("Decimal(9, 2)")),
            Field::new("d64", DataType::Decimal128(18, 3), false)
                .with_metadata(ch_ty("Decimal(18, 3)")),
            Field::new("d128", DataType::Decimal128(38, 5), false)
                .with_metadata(ch_ty("Decimal(38, 5)")),
        ];
        let days = [-25567i32, -1, 0, 120528]; // 1900-01-01, 1969-12-31, 1970-01-01, 2299-12-31
        let d32_vals = [-99_999_999i128, -1, 0, 99_999_999];
        let d64_vals = [-999_999_999_999_999_999i128, -1, 0, 999_999_999_999_999_999];
        let d128_vals = [
            -999_999_999_999_999_999_999_999_999_999_999_999i128,
            -1,
            0,
            999_999_999_999_999_999_999_999_999_999_999_999i128,
        ];
        let cols: Vec<ArrayRef> = vec![
            Arc::new(Date32Array::from(days.to_vec())),
            Arc::new(
                Decimal128Array::from(d32_vals.iter().map(|&v| Some(v)).collect::<Vec<_>>())
                    .with_precision_and_scale(9, 2)
                    .unwrap(),
            ),
            Arc::new(
                Decimal128Array::from(d64_vals.iter().map(|&v| Some(v)).collect::<Vec<_>>())
                    .with_precision_and_scale(18, 3)
                    .unwrap(),
            ),
            Arc::new(
                Decimal128Array::from(d128_vals.iter().map(|&v| Some(v)).collect::<Vec<_>>())
                    .with_precision_and_scale(38, 5)
                    .unwrap(),
            ),
        ];
        let batch = batch_of(fields, cols);
        let rb = encode_rowbinary(&batch).unwrap();
        let mut expected = Vec::new();
        for i in 0..4 {
            expected.extend_from_slice(&days[i].to_le_bytes());
            expected.extend_from_slice(&(d32_vals[i] as i32).to_le_bytes());
            expected.extend_from_slice(&(d64_vals[i] as i64).to_le_bytes());
            expected.extend_from_slice(&d128_vals[i].to_le_bytes());
        }
        assert_eq!(rb.as_ref(), expected.as_slice());

        let native = encode_native(&batch).unwrap();
        let mut cursor = std::io::Cursor::new(native.as_ref());
        let mut hdr = [0u8; 2];
        std::io::Read::read_exact(&mut cursor, &mut hdr).unwrap();
        assert_eq!(hdr, [4, 4]);
        for name in ["d", "d32", "d64", "d128"] {
            let ty = match name {
                "d" => "Date32",
                "d32" => "Decimal(9, 2)",
                "d64" => "Decimal(18, 3)",
                _ => "Decimal(38, 5)",
            };
            let mut len_buf = [0u8; 1];
            std::io::Read::read_exact(&mut cursor, &mut len_buf).unwrap();
            let nlen = len_buf[0];
            let mut nbuf = vec![0u8; usize::from(nlen)];
            std::io::Read::read_exact(&mut cursor, &mut nbuf).unwrap();
            assert_eq!(nbuf, name.as_bytes());
            std::io::Read::read_exact(&mut cursor, &mut len_buf).unwrap();
            let tlen = len_buf[0];
            let mut tbuf = vec![0u8; usize::from(tlen)];
            std::io::Read::read_exact(&mut cursor, &mut tbuf).unwrap();
            assert_eq!(tbuf, ty.as_bytes());
            for i in 0..4 {
                let mut buf = Vec::new();
                match name {
                    "d" => buf.extend_from_slice(&days[i].to_le_bytes()),
                    "d32" => buf.extend_from_slice(&(d32_vals[i] as i32).to_le_bytes()),
                    "d64" => buf.extend_from_slice(&(d64_vals[i] as i64).to_le_bytes()),
                    _ => buf.extend_from_slice(&d128_vals[i].to_le_bytes()),
                }
                let mut actual = vec![0u8; buf.len()];
                std::io::Read::read_exact(&mut cursor, &mut actual).unwrap();
                assert_eq!(actual, buf);
            }
        }

        // Переполнение Decimal(9, 2) отклоняется при кодировании из WAL.
        let overflow_batch = batch_of(
            vec![Field::new("x", DataType::Decimal128(9, 0), false)],
            vec![Arc::new(
                Decimal128Array::from(vec![1_000_000_000i128])
                    .with_precision_and_scale(9, 0)
                    .unwrap(),
            )],
        );
        assert!(encode_native(&overflow_batch).is_err());
        assert!(encode_rowbinary(&overflow_batch).is_err());
    }

    #[test]
    fn rowbinary_arrays_and_sliced_list_native() {
        let field = Field::new(
            "arr",
            DataType::List(Arc::new(Field::new("item", DataType::Int32, false))),
            false,
        )
        .with_metadata(
            [("rouse:ch_type".into(), "Array(Int32)".into())]
                .into_iter()
                .collect(),
        );
        let list = GenericListArray::<i32>::try_new(
            Arc::new(Field::new("item", DataType::Int32, false)),
            OffsetBuffer::new(vec![0, 2, 2, 5, 5].into()),
            Arc::new(Int32Array::from(vec![10, 20, 30, 40, 50])),
            None,
        )
        .unwrap();
        let batch = batch_of(vec![field], vec![Arc::new(list)]);
        let rb = encode_rowbinary(&batch).unwrap();
        let mut expected_rb = Vec::new();
        // row 0: [10, 20], row 1: [], row 2: [30, 40, 50], row 3: []
        expected_rb.push(2);
        expected_rb.extend_from_slice(&10i32.to_le_bytes());
        expected_rb.extend_from_slice(&20i32.to_le_bytes());
        expected_rb.push(0);
        expected_rb.push(3);
        expected_rb.extend_from_slice(&30i32.to_le_bytes());
        expected_rb.extend_from_slice(&40i32.to_le_bytes());
        expected_rb.extend_from_slice(&50i32.to_le_bytes());
        expected_rb.push(0);
        assert_eq!(rb.as_ref(), expected_rb.as_slice());

        // Срез батча со 2-й и 3-й строк: offsets ListArray начинаются с 2, а не с 0.
        let sliced = batch.slice(2, 2);
        let native = encode_native(&sliced).unwrap();
        let mut expected_native = Vec::new();
        expected_native.extend_from_slice(&[1, 2, 3, b'a', b'r', b'r', 12]);
        expected_native.extend_from_slice(b"Array(Int32)");
        expected_native.extend_from_slice(&3u64.to_le_bytes()); // кумулятивный конец строки 0
        expected_native.extend_from_slice(&3u64.to_le_bytes()); // кумулятивный конец строки 1
        expected_native.extend_from_slice(&30i32.to_le_bytes());
        expected_native.extend_from_slice(&40i32.to_le_bytes());
        expected_native.extend_from_slice(&50i32.to_le_bytes());
        assert_eq!(native.as_ref(), expected_native.as_slice());
    }

    #[test]
    fn low_cardinality_nullable_and_wide_indexes() {
        let field = Field::new("lc", DataType::Utf8, true).with_metadata(
            [(
                "rouse:ch_type".into(),
                "LowCardinality(Nullable(String))".into(),
            )]
            .into_iter()
            .collect(),
        );
        let batch = batch_of(
            vec![field],
            vec![Arc::new(StringArray::from(vec![
                Some("a"),
                None,
                Some(""),
                Some("b"),
                None,
            ]))],
        );
        let native = encode_native(&batch).unwrap();
        let mut expected = vec![1, 5, 2, b'l', b'c', 32];
        expected.extend_from_slice(b"LowCardinality(Nullable(String))");
        expected.extend_from_slice(&1u64.to_le_bytes());
        expected.extend_from_slice(&0x600u64.to_le_bytes());
        expected.extend_from_slice(&4u64.to_le_bytes()); // NULL + 3 ключа
        expected.push(0); // ключ 0 — NULL
        expected.extend_from_slice(&[1, b'a']);
        expected.push(0); // непустая строка "" получает индекс 1, а не NULL
        expected.extend_from_slice(&[1, b'b']);
        expected.extend_from_slice(&5u64.to_le_bytes());
        expected.extend_from_slice(&[1, 0, 2, 3, 0]);
        assert_eq!(native.as_ref(), expected.as_slice());

        // Более 256 уникальных значений -> 0x601 (u16), более 65536 -> 0x602 (u32).
        let lc_field = Field::new("lc", DataType::Utf8, false).with_metadata(
            [("rouse:ch_type".into(), "LowCardinality(String)".into())]
                .into_iter()
                .collect(),
        );
        let vals_300: Vec<String> = (0..300).map(|i| format!("v{i}")).collect();
        let b300 = batch_of(
            vec![lc_field.clone()],
            vec![Arc::new(StringArray::from(vals_300.clone()))],
        );
        let n300 = encode_native(&b300).unwrap();
        let header_300 = 1 + 2 + 1 + 2 + 1 + b"LowCardinality(String)".len();
        assert_eq!(&n300[header_300..header_300 + 8], &1u64.to_le_bytes());
        assert_eq!(
            &n300[header_300 + 8..header_300 + 16],
            &0x601u64.to_le_bytes()
        );

        let vals_70k: Vec<String> = (0..70_000).map(|i| format!("v{i}")).collect();
        let b70k = batch_of(
            vec![lc_field],
            vec![Arc::new(StringArray::from(vals_70k.clone()))],
        );
        let n70k = encode_native(&b70k).unwrap();
        let header_70k = 1 + 3 + 1 + 2 + 1 + b"LowCardinality(String)".len();
        assert_eq!(
            &n70k[header_70k + 8..header_70k + 16],
            &0x602u64.to_le_bytes()
        );
        // Первый элемент словаря (индекс 0) кодируется 4-байтным индексом.
        let rb70k = encode_rowbinary(&b70k).unwrap();
        assert!(!rb70k.is_empty());
    }

    #[test]
    fn compression_zstd_and_lz4_roundtrip() {
        let raw = b"hello hello hello clickhouse native payload".repeat(64);
        for comp in [
            Compression::None,
            Compression::Zstd { level: 3 },
            Compression::Lz4,
        ] {
            let mut out = BytesMut::new();
            compress_body(&raw, comp, &mut out).unwrap();
            match comp {
                Compression::None => assert_eq!(out.as_ref(), raw.as_slice()),
                Compression::Zstd { .. } => {
                    let decoded = zstd::stream::decode_all(out.as_ref()).unwrap();
                    assert_eq!(decoded, raw);
                }
                Compression::Lz4 => {
                    let mut decoder = FrameDecoder::new(out.as_ref());
                    let mut decoded = Vec::new();
                    decoder.read_to_end(&mut decoded).unwrap();
                    assert_eq!(decoded, raw);
                }
            }
        }
        assert!(
            compress_body(&raw, Compression::Zstd { level: 30 }, &mut BytesMut::new()).is_err()
        );
    }

    proptest! {
        #[test]
        fn proptest_uint64_boundaries_and_strings(
            rows in proptest::collection::vec((proptest::num::u64::ANY, ".*"), 0..64),
        ) {
            let (vals, strs): (Vec<u64>, Vec<String>) = rows.into_iter().unzip();
            let batch = batch_of(
                vec![Field::new("v", DataType::UInt64, false), Field::new("s", DataType::Utf8, false)],
                vec![
                    Arc::new(UInt64Array::from(vals.clone())),
                    Arc::new(StringArray::from(strs.clone())),
                ],
            );
            let rb = encode_rowbinary(&batch).unwrap();
            let mut pos = 0usize;
            for (v, s) in vals.iter().zip(&strs) {
                prop_assert_eq!(&rb[pos..pos + 8], &v.to_le_bytes());
                pos += 8;
                let mut shift = 0;
                let mut len = 0usize;
                loop {
                    let b = rb[pos];
                    pos += 1;
                    len |= ((b & 0x7f) as usize) << shift;
                    if b < 0x80 { break; }
                    shift += 7;
                }
                prop_assert_eq!(&rb[pos..pos + len], s.as_bytes());
                pos += len;
            }
            prop_assert_eq!(pos, rb.len());
            let native = encode_native(&batch).unwrap();
            let mut cursor = std::io::Cursor::new(native.as_ref());
            let mut buf = [0u8; 2];
            std::io::Read::read_exact(&mut cursor, &mut buf).unwrap();
            prop_assert_eq!(buf, [2, vals.len() as u8]);
        }
    }
}
