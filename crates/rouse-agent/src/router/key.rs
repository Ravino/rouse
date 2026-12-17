//! Извлечение канонического shard-ключа из Arrow-колонок батча.

use arrow_array::{
    Array, BinaryArray, BooleanArray, Date32Array, Decimal128Array, FixedSizeBinaryArray,
    Float32Array, Float64Array, Int8Array, Int16Array, Int32Array, Int64Array, LargeBinaryArray,
    LargeStringArray, StringArray, TimestampMicrosecondArray, TimestampMillisecondArray,
    TimestampNanosecondArray, TimestampSecondArray, UInt8Array, UInt16Array, UInt32Array,
    UInt64Array,
};
use arrow_schema::DataType;
use rouse_codec::arrow::{RecordBatch, decode_arrow_ipc};
use rouse_core::{RouteError, ShardKeyValue, TimeUnit, encode_shard_key, shard_key_bucket};

use super::RouterError;

/// Извлекает канонический shard-ключ из строки `row` Arrow-батча по списку `key_columns`.
///
/// Отсутствующая колонка возвращается как `RouteError::MissingShardKey`, чтобы вызывающий код
/// мог применить `MissingHashKeyPolicy::FallbackToDefault`. Повреждённый тип или границы строки —
/// `RouterError::InvalidShardKey`.
pub fn extract_arrow_shard_key(
    batch: &RecordBatch,
    row: usize,
    key_columns: &[String],
) -> Result<Vec<u8>, RouterError> {
    let mut values = Vec::with_capacity(key_columns.len());
    let schema = batch.schema();
    for column in key_columns {
        let (idx, field) = schema
            .column_with_name(column)
            .ok_or_else(|| RouteError::MissingShardKey(column.clone()))?;
        let array = batch.column(idx);
        if row >= array.len() {
            return Err(RouterError::InvalidShardKey {
                column: column.clone(),
                reason: format!("индекс строки {row} вне батча длиной {}", array.len()),
            });
        }
        values.push(extract_value(
            array.as_ref(),
            row,
            column,
            field.data_type(),
        )?);
    }
    encode_shard_key(key_columns, &values).map_err(RouterError::Route)
}

/// Декодирует Arrow IPC и извлекает канонический shard-ключ первой строки батча.
pub fn extract_ipc_shard_key(
    payload: &[u8],
    key_columns: &[String],
) -> Result<Vec<u8>, RouterError> {
    let batch = decode_arrow_ipc(payload).map_err(|err| RouterError::InvalidShardKey {
        column: key_columns.join(","),
        reason: format!("не удалось декодировать Arrow IPC: {err}"),
    })?;
    extract_arrow_shard_key(&batch, 0, key_columns)
}

/// Проверяет, что все строки Arrow IPC батча относятся к одному физическому пулу, и возвращает
/// канонический ключ и виртуальный бакет первой строки.
///
/// Смешанный батч с ключами разных пулов отклоняется ошибкой `MixedShardKeys`, а не молча
/// отправляется целиком по ключу первой строки.
pub fn resolve_ipc_uniform_shard(
    stream: &str,
    payload: &[u8],
    key_columns: &[String],
    bucket_count: u32,
    bucket_to_pool: &std::collections::BTreeMap<u32, String>,
) -> Result<(Vec<u8>, u32), RouterError> {
    let batch = decode_arrow_ipc(payload).map_err(|err| RouterError::InvalidShardKey {
        column: key_columns.join(","),
        reason: format!("не удалось декодировать Arrow IPC: {err}"),
    })?;
    if batch.num_rows() == 0 {
        return Err(RouteError::MissingShardKey(key_columns.join(",")).into());
    }
    let first_key = extract_arrow_shard_key(&batch, 0, key_columns)?;
    let first_bucket = shard_key_bucket(&first_key, bucket_count).map_err(RouterError::Route)?;
    let first_pool =
        bucket_to_pool
            .get(&first_bucket)
            .cloned()
            .ok_or(RouteError::InvalidHashPolicy {
                stream: stream.to_owned(),
                reason: "в bucket_to_pool отсутствует бакет",
            })?;
    for row in 1..batch.num_rows() {
        let row_key = extract_arrow_shard_key(&batch, row, key_columns)?;
        let row_bucket = shard_key_bucket(&row_key, bucket_count).map_err(RouterError::Route)?;
        let row_pool = bucket_to_pool
            .get(&row_bucket)
            .ok_or(RouteError::InvalidHashPolicy {
                stream: stream.to_owned(),
                reason: "в bucket_to_pool отсутствует бакет",
            })?;
        if row_pool != &first_pool {
            return Err(RouterError::MixedShardKeys {
                stream: stream.to_owned(),
                first_pool,
                row,
                row_pool: row_pool.clone(),
            });
        }
    }
    Ok((first_key, first_bucket))
}

fn extract_value<'a>(
    array: &'a dyn Array,
    row: usize,
    column: &str,
    data_type: &DataType,
) -> Result<ShardKeyValue<'a>, RouterError> {
    if array.is_null(row) {
        return Ok(ShardKeyValue::Null);
    }
    macro_rules! int_value {
        ($ty:ty) => {
            array
                .as_any()
                .downcast_ref::<$ty>()
                .map(|arr| ShardKeyValue::Int(i64::from(arr.value(row))))
        };
    }
    macro_rules! uint_value {
        ($ty:ty) => {
            array
                .as_any()
                .downcast_ref::<$ty>()
                .map(|arr| ShardKeyValue::UInt(u64::from(arr.value(row))))
        };
    }

    let value = match data_type {
        DataType::Boolean => array
            .as_any()
            .downcast_ref::<BooleanArray>()
            .map(|arr| ShardKeyValue::Bool(arr.value(row))),
        DataType::Int8 => int_value!(Int8Array),
        DataType::Int16 => int_value!(Int16Array),
        DataType::Int32 => int_value!(Int32Array),
        DataType::Int64 => array
            .as_any()
            .downcast_ref::<Int64Array>()
            .map(|arr| ShardKeyValue::Int(arr.value(row))),
        DataType::UInt8 => uint_value!(UInt8Array),
        DataType::UInt16 => uint_value!(UInt16Array),
        DataType::UInt32 => uint_value!(UInt32Array),
        DataType::UInt64 => array
            .as_any()
            .downcast_ref::<UInt64Array>()
            .map(|arr| ShardKeyValue::UInt(arr.value(row))),
        DataType::Float32 => array
            .as_any()
            .downcast_ref::<Float32Array>()
            .map(|arr| ShardKeyValue::Float(f64::from(arr.value(row)))),
        DataType::Float64 => array
            .as_any()
            .downcast_ref::<Float64Array>()
            .map(|arr| ShardKeyValue::Float(arr.value(row))),
        DataType::Utf8 => array
            .as_any()
            .downcast_ref::<StringArray>()
            .map(|arr| ShardKeyValue::Text(arr.value(row))),
        DataType::LargeUtf8 => array
            .as_any()
            .downcast_ref::<LargeStringArray>()
            .map(|arr| ShardKeyValue::Text(arr.value(row))),
        DataType::Binary => array
            .as_any()
            .downcast_ref::<BinaryArray>()
            .map(|arr| ShardKeyValue::Bytes(arr.value(row))),
        DataType::LargeBinary => array
            .as_any()
            .downcast_ref::<LargeBinaryArray>()
            .map(|arr| ShardKeyValue::Bytes(arr.value(row))),
        DataType::FixedSizeBinary(_) => array
            .as_any()
            .downcast_ref::<FixedSizeBinaryArray>()
            .map(|arr| ShardKeyValue::Bytes(arr.value(row))),
        DataType::Date32 => array
            .as_any()
            .downcast_ref::<Date32Array>()
            .map(|arr| ShardKeyValue::Date32(arr.value(row))),
        DataType::Timestamp(unit, _) => {
            let (unit, value) = if let Some(arr) =
                array.as_any().downcast_ref::<TimestampSecondArray>()
            {
                (TimeUnit::Second, arr.value(row))
            } else if let Some(arr) = array.as_any().downcast_ref::<TimestampMillisecondArray>() {
                (TimeUnit::Millisecond, arr.value(row))
            } else if let Some(arr) = array.as_any().downcast_ref::<TimestampMicrosecondArray>() {
                (TimeUnit::Microsecond, arr.value(row))
            } else if let Some(arr) = array.as_any().downcast_ref::<TimestampNanosecondArray>() {
                (TimeUnit::Nanosecond, arr.value(row))
            } else {
                return Err(RouterError::InvalidShardKey {
                    column: column.to_owned(),
                    reason: format!("не удалось прочитать Timestamp с единицей {unit:?}"),
                });
            };
            Some(ShardKeyValue::Timestamp { unit, value })
        }
        DataType::Decimal128(precision, scale) => array
            .as_any()
            .downcast_ref::<Decimal128Array>()
            .map(|arr| ShardKeyValue::Decimal128 {
                precision: *precision,
                scale: *scale,
                value: arr.value(row),
            }),
        other => {
            return Err(RouterError::InvalidShardKey {
                column: column.to_owned(),
                reason: format!("неподдерживаемый тип колонки для shard-ключа: {other:?}"),
            });
        }
    };
    value.ok_or_else(|| RouterError::InvalidShardKey {
        column: column.to_owned(),
        reason: format!("не удалось прочитать значение Arrow-типа {data_type:?}"),
    })
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::{Int64Array, RecordBatch, StringArray, UInt64Array};
    use arrow_schema::{Field, Schema};
    use rouse_core::{ShardKeyValue, encode_shard_key};

    use super::*;

    #[test]
    fn extracts_composite_key_from_arrow_columns() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("user_id", DataType::UInt64, false),
            Field::new("region", DataType::Utf8, true),
            Field::new("deleted_at", DataType::Int64, true),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(UInt64Array::from(vec![7, 8])),
                Arc::new(StringArray::from(vec![Some("eu"), None])),
                Arc::new(Int64Array::from(vec![None, Some(42)])),
            ],
        )
        .unwrap();
        let cols = vec!["user_id".to_owned(), "region".to_owned()];
        let key = extract_arrow_shard_key(&batch, 1, &cols).unwrap();
        let expected =
            encode_shard_key(&cols, &[ShardKeyValue::UInt(8), ShardKeyValue::Null]).unwrap();
        assert_eq!(key, expected);

        let missing = extract_arrow_shard_key(&batch, 0, &["unknown".to_owned()]);
        assert!(matches!(
            missing,
            Err(RouterError::Route(RouteError::MissingShardKey(_)))
        ));
    }

    #[test]
    fn temporal_and_decimal_arrow_columns_carry_type_descriptors() {
        use arrow_array::{
            Date32Array, Decimal128Array, TimestampMillisecondArray, TimestampSecondArray,
        };
        use arrow_schema::TimeUnit as ArrowTimeUnit;
        let schema = Arc::new(Schema::new(vec![
            Field::new(
                "ts_s",
                DataType::Timestamp(ArrowTimeUnit::Second, None),
                false,
            ),
            Field::new(
                "ts_ms",
                DataType::Timestamp(ArrowTimeUnit::Millisecond, None),
                false,
            ),
            Field::new("dec_a", DataType::Decimal128(10, 2), false),
            Field::new("dec_b", DataType::Decimal128(18, 4), false),
            Field::new("dt", DataType::Date32, false),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(TimestampSecondArray::from(vec![1_700_000_000])),
                Arc::new(TimestampMillisecondArray::from(vec![1_700_000_000])),
                Arc::new(
                    Decimal128Array::from(vec![12345])
                        .with_precision_and_scale(10, 2)
                        .unwrap(),
                ),
                Arc::new(
                    Decimal128Array::from(vec![12345])
                        .with_precision_and_scale(18, 4)
                        .unwrap(),
                ),
                Arc::new(Date32Array::from(vec![19_000])),
            ],
        )
        .unwrap();
        let k_ts_s = extract_arrow_shard_key(&batch, 0, &["ts_s".into()]).unwrap();
        let k_ts_ms = extract_arrow_shard_key(&batch, 0, &["ts_ms".into()]).unwrap();
        let k_dec_a = extract_arrow_shard_key(&batch, 0, &["dec_a".into()]).unwrap();
        let k_dec_b = extract_arrow_shard_key(&batch, 0, &["dec_b".into()]).unwrap();
        let k_dt = extract_arrow_shard_key(&batch, 0, &["dt".into()]).unwrap();
        assert_eq!(
            k_ts_s,
            encode_shard_key(
                &["ts_s".into()],
                &[ShardKeyValue::Timestamp {
                    unit: TimeUnit::Second,
                    value: 1_700_000_000,
                }]
            )
            .unwrap()
        );
        assert_eq!(
            k_ts_ms,
            encode_shard_key(
                &["ts_ms".into()],
                &[ShardKeyValue::Timestamp {
                    unit: TimeUnit::Millisecond,
                    value: 1_700_000_000,
                }]
            )
            .unwrap()
        );
        assert_ne!(k_ts_s, k_ts_ms);
        assert_eq!(
            k_dec_a,
            encode_shard_key(
                &["dec_a".into()],
                &[ShardKeyValue::Decimal128 {
                    precision: 10,
                    scale: 2,
                    value: 12345,
                }]
            )
            .unwrap()
        );
        assert_ne!(k_dec_a, k_dec_b);
        assert_eq!(
            k_dt,
            encode_shard_key(&["dt".into()], &[ShardKeyValue::Date32(19_000)]).unwrap()
        );
    }
}
