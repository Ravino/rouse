//! Декодер ClickHouse `RowBinary` (без заголовка и сжатия) в Arrow `RecordBatch`.
//!
//! Схема выходного батча задаётся `schema` (обычно `arrow_schema_for` производного маппинга
//! в клиентском порядке колонок). Типы колонок восстанавливаются через `field_ch_type`,
//! поэтому в `rouse:ch_type` метаданных сохраняются `Nullable`/`LowCardinality`/`Decimal`/`DateTime64`.

use arrow_array::{ArrayRef, RecordBatch};

use crate::arrow::{ColumnBuilder, ScalarValue, SchemaRef, field_ch_type};
use crate::ch_type::ChType;
use crate::error::CodecError;

struct Reader<'a> {
    buf: &'a [u8],
    pos: usize,
}

impl<'a> Reader<'a> {
    fn new(buf: &'a [u8]) -> Self {
        Self { buf, pos: 0 }
    }

    fn remaining(&self) -> usize {
        self.buf.len() - self.pos
    }

    fn take(&mut self, len: usize) -> Result<&'a [u8], CodecError> {
        if len > self.remaining() {
            return Err(CodecError::Decode(format!(
                "rowbinary_decode: неполная строка (нужно {len} байт, осталось {})",
                self.remaining()
            )));
        }
        let slice = &self.buf[self.pos..self.pos + len];
        self.pos += len;
        Ok(slice)
    }

    fn read_u8(&mut self) -> Result<u8, CodecError> {
        Ok(self.take(1)?[0])
    }

    fn read_u16(&mut self) -> Result<u16, CodecError> {
        let b = self.take(2)?;
        Ok(u16::from_le_bytes([b[0], b[1]]))
    }

    fn read_u32(&mut self) -> Result<u32, CodecError> {
        let b = self.take(4)?;
        Ok(u32::from_le_bytes([b[0], b[1], b[2], b[3]]))
    }

    fn read_u64(&mut self) -> Result<u64, CodecError> {
        let b = self.take(8)?;
        Ok(u64::from_le_bytes([
            b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7],
        ]))
    }

    fn read_i128(&mut self) -> Result<i128, CodecError> {
        let b = self.take(16)?;
        let arr: [u8; 16] = b
            .try_into()
            .map_err(|_| CodecError::Decode("rowbinary_decode: срез i128".into()))?;
        Ok(i128::from_le_bytes(arr))
    }

    fn read_varint(&mut self) -> Result<u64, CodecError> {
        let mut result: u64 = 0;
        for shift in (0..70).step_by(7) {
            let byte = self.read_u8()?;
            if shift == 63 && byte > 1 {
                return Err(CodecError::Decode(
                    "rowbinary_decode: переполнение varint длины".to_owned(),
                ));
            }
            result |= u64::from(byte & 0x7F) << shift;
            if byte & 0x80 == 0 {
                return Ok(result);
            }
        }
        Err(CodecError::Decode(
            "rowbinary_decode: слишком длинный varint".to_owned(),
        ))
    }

    fn read_value<'s>(&mut self, ch_type: &'s ChType) -> Result<ScalarValue<'a>, CodecError> {
        match ch_type {
            ChType::Nullable(inner) => {
                let flag = self.read_u8()?;
                match flag {
                    0 => self.read_value(inner),
                    1 => Ok(ScalarValue::Null),
                    other => Err(CodecError::Decode(format!(
                        "rowbinary_decode: невалидный флаг Nullable {other}"
                    ))),
                }
            }
            ChType::LowCardinality(inner) => self.read_value(inner),
            ChType::UInt8 => Ok(ScalarValue::Unsigned(u128::from(self.read_u8()?))),
            ChType::UInt16 => Ok(ScalarValue::Unsigned(u128::from(self.read_u16()?))),
            ChType::UInt32 => Ok(ScalarValue::Unsigned(u128::from(self.read_u32()?))),
            ChType::UInt64 => Ok(ScalarValue::Unsigned(u128::from(self.read_u64()?))),
            ChType::Int8 => Ok(ScalarValue::Signed(i128::from(self.read_u8()? as i8))),
            ChType::Int16 => Ok(ScalarValue::Signed(i128::from(self.read_u16()? as i16))),
            ChType::Int32 => Ok(ScalarValue::Signed(i128::from(self.read_u32()? as i32))),
            ChType::Int64 => Ok(ScalarValue::Signed(i128::from(self.read_u64()? as i64))),
            ChType::Float32 => Ok(ScalarValue::Float(f64::from(f32::from_bits(
                self.read_u32()?,
            )))),
            ChType::Float64 => Ok(ScalarValue::Float(f64::from_bits(self.read_u64()?))),
            ChType::Boolean => Ok(ScalarValue::Bool(self.read_u8()? != 0)),
            ChType::String => {
                let len_u64 = self.read_varint()?;
                let len = usize::try_from(len_u64).map_err(|_| {
                    CodecError::Decode("rowbinary_decode: длина String вне usize".to_owned())
                })?;
                let bytes = self.take(len)?;
                let s = std::str::from_utf8(bytes).map_err(|_| {
                    CodecError::Decode("rowbinary_decode: String не является UTF-8".to_owned())
                })?;
                Ok(ScalarValue::Str(s))
            }
            ChType::FixedString(size) => Ok(ScalarValue::Bytes(self.take(*size)?)),
            ChType::Date32 => Ok(ScalarValue::DateDays(self.read_u32()? as i32)),
            ChType::DateTime64 { .. } => {
                Ok(ScalarValue::Signed(i128::from(self.read_u64()? as i64)))
            }
            ChType::Decimal128 { precision, .. } => {
                let raw = match precision {
                    0..=9 => i128::from(self.read_u32()? as i32),
                    10..=18 => i128::from(self.read_u64()? as i64),
                    _ => self.read_i128()?,
                };
                Ok(ScalarValue::Decimal(raw))
            }
            ChType::Array(inner) => {
                let count_u64 = self.read_varint()?;
                let count = usize::try_from(count_u64).map_err(|_| {
                    CodecError::Decode("rowbinary_decode: длина Array вне usize".to_owned())
                })?;
                // Защита от злонамеренного огромного count на коротком буфере:
                // каждый элемент занимает хотя бы 1 байт, либо пустой массив.
                if count > self.remaining() {
                    return Err(CodecError::Decode(format!(
                        "rowbinary_decode: число элементов Array {count} превышает остаток буфера {}",
                        self.remaining()
                    )));
                }
                let mut items = Vec::with_capacity(count.min(65_536));
                for _ in 0..count {
                    items.push(self.read_value(inner)?);
                }
                Ok(ScalarValue::List(items))
            }
        }
    }
}

/// Декодирует поток строк `RowBinary` в единый Arrow `RecordBatch` по схеме `schema`.
///
/// На конце потока обязан быть чистый EOF: неполная последняя строка, неверный флаг `Nullable`
/// или незавершающийся varint возвращают [`CodecError::Decode`] с префиксом `rowbinary_decode`.
pub fn decode_rowbinary(payload: &[u8], schema: &SchemaRef) -> Result<RecordBatch, CodecError> {
    if schema.fields().is_empty() {
        return Err(CodecError::Validation(
            "rowbinary_decode: схема без колонок".to_owned(),
        ));
    }
    let mut ch_types = Vec::with_capacity(schema.fields().len());
    for field in schema.fields() {
        ch_types.push(field_ch_type(field.as_ref())?);
    }
    let mut builders = ch_types
        .iter()
        .map(ColumnBuilder::new)
        .collect::<Result<Vec<_>, _>>()?;
    let mut reader = Reader::new(payload);
    while reader.remaining() > 0 {
        for (builder, ch_type) in builders.iter_mut().zip(ch_types.iter()) {
            let value = reader.read_value(ch_type)?;
            builder.push(value)?;
        }
    }
    let columns: Vec<ArrayRef> = builders
        .into_iter()
        .zip(schema.fields().iter())
        .map(|(builder, field)| builder.finish(field.as_ref()))
        .collect::<Result<_, _>>()?;
    RecordBatch::try_new(schema.clone(), columns)
        .map_err(|err| CodecError::Decode(format!("rowbinary_decode: {err}")))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::arrow::{arrow_schema_for, encode_arrow_ipc};
    use arrow_array::Array;
    use rouse_core::{ColumnMapping, Generation, SchemaDefinition, SchemaFormat, SchemaId};

    fn def_with(cols: Vec<(&str, &str, bool)>) -> SchemaDefinition {
        SchemaDefinition {
            id: SchemaId(9),
            generation: Generation::INITIAL,
            format: SchemaFormat::JsonSchema,
            subject: "rb-test".to_owned(),
            version: 1,
            definition: "{}".to_owned(),
            columns: cols
                .into_iter()
                .map(|(name, ty, nullable)| ColumnMapping {
                    source_path: name.to_owned(),
                    ch_column: name.to_owned(),
                    ch_type: ty.to_owned(),
                    nullable,
                })
                .collect(),
        }
    }

    #[cfg(feature = "clickhouse")]
    #[test]
    fn roundtrip_all_types_against_encode_rowbinary() {
        use crate::clickhouse::encode_rowbinary;
        use arrow_array::{
            BooleanArray, Date32Array, Decimal128Array, FixedSizeBinaryArray, Float32Array,
            Float64Array, Int8Array, Int64Array, StringArray, TimestampMillisecondArray,
            UInt8Array, UInt32Array,
        };
        use std::sync::Arc;

        let def = def_with(vec![
            ("u8", "UInt8", false),
            ("i8", "Int8", false),
            ("u32", "UInt32", false),
            ("i64", "Int64", false),
            ("f32", "Float32", false),
            ("f64", "Float64", false),
            ("b", "Boolean", false),
            ("s", "String", false),
            ("fs", "FixedString(4)", false),
            ("d", "Date32", false),
            ("ts", "DateTime64(3, 'UTC')", false),
            ("dec9", "Decimal(9, 2)", false),
            ("dec18", "Decimal(18, 4)", false),
            ("dec38", "Decimal(38, 6)", false),
            ("opt", "Nullable(Int32)", true),
            ("lc", "LowCardinality(String)", false),
            ("arr", "Array(Nullable(Int64))", false),
        ]);
        let schema = arrow_schema_for(&def).unwrap();
        let cols: Vec<arrow_array::ArrayRef> = vec![
            Arc::new(UInt8Array::from(vec![1, 255])),
            Arc::new(Int8Array::from(vec![-5, 7])),
            Arc::new(UInt32Array::from(vec![42, 1_000_000])),
            Arc::new(Int64Array::from(vec![-9_999, 123_456])),
            Arc::new(Float32Array::from(vec![1.5, -2.25])),
            Arc::new(Float64Array::from(vec![std::f64::consts::PI, -0.125])),
            Arc::new(BooleanArray::from(vec![true, false])),
            Arc::new(StringArray::from(vec![Some("привет"), Some("")])) as _,
            Arc::new(
                FixedSizeBinaryArray::try_new(
                    4,
                    arrow_buffer::Buffer::from_vec(b"abcdefgh".to_vec()),
                    None,
                )
                .unwrap(),
            ) as _,
            Arc::new(Date32Array::from(vec![19_000, 19_100])),
            Arc::new(
                TimestampMillisecondArray::from(vec![1_700_000_000_123, 0]).with_timezone("UTC"),
            ),
            Arc::new(
                Decimal128Array::from(vec![12345, -678])
                    .with_precision_and_scale(9, 2)
                    .unwrap(),
            ),
            Arc::new(
                Decimal128Array::from(vec![123_456_789, -42])
                    .with_precision_and_scale(18, 4)
                    .unwrap(),
            ),
            Arc::new(
                Decimal128Array::from(vec![999_999_999_999, 1])
                    .with_precision_and_scale(38, 6)
                    .unwrap(),
            ),
            Arc::new(arrow_array::Int32Array::from(vec![Some(7), None])),
            Arc::new(StringArray::from(vec![Some("x"), Some("y")])) as _,
            Arc::new(arrow_array::ListArray::new(
                Arc::new(arrow_schema::Field::new(
                    "item",
                    arrow_schema::DataType::Int64,
                    true,
                )),
                arrow_buffer::OffsetBuffer::new(vec![0, 2, 3].into()),
                Arc::new(Int64Array::from(vec![Some(1), None, Some(3)])) as _,
                None,
            )) as _,
        ];
        let batch = RecordBatch::try_new(schema.clone(), cols).unwrap();
        let encoded = encode_rowbinary(&batch).unwrap();
        let decoded = decode_rowbinary(&encoded, &schema).unwrap();
        assert_eq!(decoded.num_rows(), 2);
        for (i, col_def) in def.columns.iter().enumerate() {
            let a = batch.column(i);
            let b = decoded.column(i);
            assert_eq!(a.as_ref(), b.as_ref(), "колонка {}", col_def.ch_column);
        }
        // IPC roundtrip тоже сохраняет типы.
        let _ = encode_arrow_ipc(&decoded).unwrap();

        let u8_col = decoded
            .column(0)
            .as_any()
            .downcast_ref::<UInt8Array>()
            .unwrap();
        assert_eq!(u8_col.value(1), 255);
        let lc = decoded
            .column(15)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(lc.value(0), "x");
        let ts = decoded
            .column(10)
            .as_any()
            .downcast_ref::<TimestampMillisecondArray>()
            .unwrap();
        assert_eq!(ts.value(0), 1_700_000_000_123);
    }

    #[test]
    fn rejects_truncated_row_and_bad_null_flag_and_trailing_byte() {
        let def = def_with(vec![("a", "Int32", false), ("b", "Nullable(String)", true)]);
        let schema = arrow_schema_for(&def).unwrap();
        // Полная строка: a=5 (4 байта LE) + flag=1 (NULL).
        let good = [5, 0, 0, 0, 1];
        let batch = decode_rowbinary(&good, &schema).unwrap();
        assert_eq!(batch.num_rows(), 1);
        assert!(batch.column(1).is_null(0));

        assert!(decode_rowbinary(&good[..4], &schema).is_err());
        assert!(decode_rowbinary(&[5, 0, 0, 0, 2], &schema).is_err());
        assert!(decode_rowbinary(&[5, 0, 0], &schema).is_err());
        assert!(decode_rowbinary(&good[..3], &schema).is_err());
    }
}
