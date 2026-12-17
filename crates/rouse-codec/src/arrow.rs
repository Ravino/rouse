//! Arrow-интеграция (`arrow-array` / `arrow-schema` / `arrow-ipc`).
//!
//! Канонический колоночный формат внутри агента — [`arrow_array::RecordBatch`].
//! Схема Arrow строится из [`SchemaDefinition`] с сохранением исходного типа ClickHouse
//! в метаданных полей ([`CH_TYPE_METADATA_KEY`]), чтобы восстановление батча из WAL
//! не требовало обращения к schema registry.

#[cfg(feature = "schemas")]
use std::fmt;
use std::io::Cursor;
use std::sync::Arc;

pub use arrow_array::RecordBatch;
#[cfg(feature = "schemas")]
use arrow_array::{
    Array, ArrayRef, BooleanArray, Date32Array, Decimal128Array, FixedSizeBinaryArray,
    Float32Array, Float64Array, GenericListArray, Int8Array, Int16Array, Int32Array, Int64Array,
    StringArray, TimestampMicrosecondArray, TimestampMillisecondArray, TimestampNanosecondArray,
    TimestampSecondArray, UInt8Array, UInt16Array, UInt32Array, UInt64Array,
};
#[cfg(feature = "schemas")]
use arrow_buffer::buffer::NullBuffer;
#[cfg(feature = "schemas")]
use arrow_buffer::{Buffer, OffsetBuffer};
use arrow_schema::TimeUnit;
pub use arrow_schema::{DataType, Field, Schema, SchemaRef};

use rouse_core::SchemaDefinition;

use crate::Decoder;
use crate::ch_type::{CH_TYPE_METADATA_KEY, ChType};
use crate::error::CodecError;

/// Типизированный декодер в Arrow `RecordBatch`.
pub type ArrowDecoder = dyn Decoder<Batch = RecordBatch>;

/// Проверяет соответствие схемы батча ожидаемой схеме декодера.
pub fn check_batch_schema(batch: &RecordBatch, expected: &Schema) -> bool {
    batch.schema().as_ref() == expected
}

/// Строит неизменяемую Arrow-схему по маппингу колонок ClickHouse.
pub fn arrow_schema_for(definition: &SchemaDefinition) -> Result<SchemaRef, CodecError> {
    if definition.columns.is_empty() {
        return Err(CodecError::CompileSchema {
            id: definition.id,
            reason: "маппинг колонок пуст".to_owned(),
        });
    }
    let mut fields = Vec::with_capacity(definition.columns.len());
    for col in &definition.columns {
        let ch_type = ChType::parse(&col.ch_type).map_err(|err| CodecError::CompileSchema {
            id: definition.id,
            reason: format!("колонка {:?}: {err}", col.ch_column),
        })?;
        let data_type = arrow_data_type(&ch_type).map_err(|err| CodecError::CompileSchema {
            id: definition.id,
            reason: format!("колонка {:?}: {err}", col.ch_column),
        })?;
        let nullable = col.nullable || ch_type.is_nullable();
        let field = Field::new(&col.ch_column, data_type, nullable).with_metadata(
            [(CH_TYPE_METADATA_KEY.to_owned(), ch_type.to_string())]
                .into_iter()
                .collect(),
        );
        fields.push(field);
    }
    Ok(Arc::new(Schema::new(fields)))
}

/// Возвращает тип ClickHouse для поля Arrow: из метаданных либо по умолчанию для `DataType`.
pub fn field_ch_type(field: &Field) -> Result<ChType, CodecError> {
    if let Some(raw) = field.metadata().get(CH_TYPE_METADATA_KEY) {
        return ChType::parse(raw);
    }
    default_ch_type(field.data_type())
}

fn default_ch_type(data_type: &DataType) -> Result<ChType, CodecError> {
    Ok(match data_type {
        DataType::UInt8 => ChType::UInt8,
        DataType::UInt16 => ChType::UInt16,
        DataType::UInt32 => ChType::UInt32,
        DataType::UInt64 => ChType::UInt64,
        DataType::Int8 => ChType::Int8,
        DataType::Int16 => ChType::Int16,
        DataType::Int32 => ChType::Int32,
        DataType::Int64 => ChType::Int64,
        DataType::Float32 => ChType::Float32,
        DataType::Float64 => ChType::Float64,
        DataType::Boolean => ChType::Boolean,
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Binary | DataType::LargeBinary => {
            ChType::String
        }
        DataType::FixedSizeBinary(n) if *n > 0 => ChType::FixedString(*n as usize),
        DataType::Date32 => ChType::Date32,
        DataType::Timestamp(unit, tz) => ChType::DateTime64 {
            precision: match unit {
                TimeUnit::Second => 0,
                TimeUnit::Millisecond => 3,
                TimeUnit::Microsecond => 6,
                TimeUnit::Nanosecond => 9,
            },
            timezone: tz.as_ref().map(|s| s.to_string()),
        },
        DataType::Decimal128(p, s) if *s >= 0 => ChType::Decimal128 {
            precision: *p,
            scale: *s as u8,
        },
        DataType::List(inner) => ChType::Array(Box::new(default_ch_type(inner.data_type())?)),
        other => {
            return Err(CodecError::Validation(format!(
                "не удалось вывести тип ClickHouse из Arrow {other:?}; укажите метаданные {CH_TYPE_METADATA_KEY}"
            )));
        }
    })
}

fn arrow_data_type(ch_type: &ChType) -> Result<DataType, CodecError> {
    Ok(match ch_type {
        ChType::UInt8 => DataType::UInt8,
        ChType::UInt16 => DataType::UInt16,
        ChType::UInt32 => DataType::UInt32,
        ChType::UInt64 => DataType::UInt64,
        ChType::Int8 => DataType::Int8,
        ChType::Int16 => DataType::Int16,
        ChType::Int32 => DataType::Int32,
        ChType::Int64 => DataType::Int64,
        ChType::Float32 => DataType::Float32,
        ChType::Float64 => DataType::Float64,
        ChType::Boolean => DataType::Boolean,
        ChType::String => DataType::Utf8,
        ChType::FixedString(n) => {
            let size = i32::try_from(*n)
                .map_err(|_| CodecError::Validation("FixedString > i32::MAX".into()))?;
            DataType::FixedSizeBinary(size)
        }
        ChType::Date32 => DataType::Date32,
        ChType::DateTime64 {
            precision,
            timezone,
        } => {
            let tz: Option<Arc<str>> = timezone.as_deref().map(Arc::from);
            match precision {
                0 => DataType::Timestamp(TimeUnit::Second, tz),
                3 => DataType::Timestamp(TimeUnit::Millisecond, tz),
                6 => DataType::Timestamp(TimeUnit::Microsecond, tz),
                9 => DataType::Timestamp(TimeUnit::Nanosecond, tz),
                // Промежуточные точности (1, 2, 4, 5, 7, 8) храним как Int64-тики.
                1..=8 => DataType::Int64,
                _ => return Err(CodecError::Validation("точность DateTime64 > 9".into())),
            }
        }
        ChType::Decimal128 { precision, scale } => DataType::Decimal128(
            *precision,
            i8::try_from(*scale).map_err(|_| CodecError::Validation("масштаб > i8::MAX".into()))?,
        ),
        ChType::Nullable(inner) | ChType::LowCardinality(inner) => arrow_data_type(inner)?,
        ChType::Array(inner) => {
            DataType::List(Arc::new(Field::new("item", arrow_data_type(inner)?, true)))
        }
    })
}

/// Сериализует [`RecordBatch`] в канонический Arrow IPC stream для записи в WAL.
pub fn encode_arrow_ipc(batch: &RecordBatch) -> Result<bytes::Bytes, CodecError> {
    let mut buf = Vec::with_capacity(batch.get_array_memory_size().min(1 << 20));
    {
        let mut writer =
            arrow_ipc::writer::StreamWriter::try_new(&mut buf, batch.schema().as_ref())
                .map_err(|e| CodecError::Encode(format!("Arrow IPC writer: {e}")))?;
        writer
            .write(batch)
            .map_err(|e| CodecError::Encode(format!("Arrow IPC запись батча: {e}")))?;
        writer
            .finish()
            .map_err(|e| CodecError::Encode(format!("Arrow IPC завершение: {e}")))?;
    }
    Ok(bytes::Bytes::from(buf))
}

/// Максимальный размер метаданных одного сообщения Arrow IPC при чтении из WAL (64 MiB).
const MAX_IPC_METADATA_BYTES: usize = 64 * 1024 * 1024;
/// Максимальный размер тела одного сообщения Arrow IPC при чтении из WAL (1 GiB).
const MAX_IPC_BODY_BYTES: usize = 1 << 30;
/// Маркер продолжения сообщения Arrow IPC (`0xFFFFFFFF`).
const IPC_CONTINUATION_MARKER: [u8; 4] = [0xFF; 4];

/// Проверяет границы кадров Arrow IPC до передачи в `StreamReader`.
///
/// `StreamReader` выделяет `MutableBuffer` размером `bodyLength` из flatbuffer вслепую,
/// поэтому повреждённая длина могла бы спровоцировать гигантскую аллокацию. Здесь мы
/// убеждаемся, что `meta_len` и `bodyLength` неотрицательны, укладываются в лимиты и
/// фактически помещаются в оставшиеся байты кадра WAL.
fn validate_ipc_stream_lengths(payload: &[u8]) -> Result<(), CodecError> {
    let mut pos = 0usize;
    let mut schema: Option<SchemaRef> = None;
    while pos < payload.len() {
        let prefix = payload
            .get(pos..pos + 4)
            .ok_or_else(|| CodecError::Decode("усечённый префикс сообщения Arrow IPC".into()))?;
        pos += 4;
        let raw_meta_len = if prefix == IPC_CONTINUATION_MARKER {
            let raw = payload
                .get(pos..pos + 4)
                .ok_or_else(|| CodecError::Decode("усечённая длина метаданных Arrow IPC".into()))?;
            pos += 4;
            raw
        } else {
            prefix
        };
        let meta_len_i32 =
            i32::from_le_bytes(raw_meta_len.try_into().map_err(|_| {
                CodecError::Decode("некорректная длина метаданных Arrow IPC".into())
            })?);
        if meta_len_i32 == 0 {
            if pos != payload.len() {
                return Err(CodecError::Decode(
                    "лишние байты после EOS-маркера Arrow IPC".into(),
                ));
            }
            return Ok(());
        }
        if meta_len_i32 < 0 {
            return Err(CodecError::Decode(format!(
                "отрицательная длина метаданных Arrow IPC: {meta_len_i32}"
            )));
        }
        let meta_len = usize::try_from(meta_len_i32)
            .map_err(|_| CodecError::Decode("длина метаданных Arrow IPC превысила usize".into()))?;
        if meta_len > MAX_IPC_METADATA_BYTES {
            return Err(CodecError::Decode(format!(
                "метаданные Arrow IPC превышают лимит {MAX_IPC_METADATA_BYTES} байт"
            )));
        }
        let remaining = payload.len() - pos;
        if meta_len > remaining {
            return Err(CodecError::Decode(format!(
                "усечённые метаданные Arrow IPC: ожидалось {meta_len}, доступно {remaining}"
            )));
        }
        let message = arrow_ipc::root_as_message(&payload[pos..pos + meta_len]).map_err(|e| {
            CodecError::Decode(format!("некорректный flatbuffer сообщения Arrow IPC: {e}"))
        })?;
        pos += meta_len;
        let body_len = message.bodyLength();
        if body_len < 0 {
            return Err(CodecError::Decode(format!(
                "отрицательная длина тела Arrow IPC: {body_len}"
            )));
        }
        let body_len = usize::try_from(body_len)
            .map_err(|_| CodecError::Decode("длина тела Arrow IPC превысила usize".into()))?;
        if body_len > MAX_IPC_BODY_BYTES {
            return Err(CodecError::Decode(format!(
                "тело Arrow IPC превышает лимит {MAX_IPC_BODY_BYTES} байт"
            )));
        }
        let remaining = payload.len() - pos;
        if body_len > remaining {
            return Err(CodecError::Decode(format!(
                "усечённое тело Arrow IPC: ожидалось {body_len}, доступно {remaining}"
            )));
        }
        // Для несжатого тела `arrow-ipc` нарезает буферы через `slice_with_length`,
        // который паникует при выходе offset/length за пределы тела. Проверяем границы заранее.
        let uncompressed_batch = match message.header_type() {
            arrow_ipc::MessageHeader::RecordBatch => message.header_as_record_batch(),
            arrow_ipc::MessageHeader::DictionaryBatch => {
                message.header_as_dictionary_batch().and_then(|d| d.data())
            }
            _ => None,
        };
        if let Some(batch) = uncompressed_batch {
            if schema.is_none() {
                return Err(CodecError::Decode(
                    "сообщение RecordBatch/DictionaryBatch Arrow IPC встречено до схемы".into(),
                ));
            }
            if batch.compression().is_none()
                && let Some(buffers) = batch.buffers()
            {
                for buf in buffers.iter() {
                    if buf.offset() < 0 || buf.length() < 0 {
                        return Err(CodecError::Decode(
                            "отрицательный offset/length буфера Arrow IPC".into(),
                        ));
                    }
                    if buf.length() > 0 && buf.offset() % 8 != 0 {
                        return Err(CodecError::Decode(format!(
                            "невыровненный буфер Arrow IPC: offset={} не кратен 8",
                            buf.offset()
                        )));
                    }
                    let end = (buf.offset() as u64).saturating_add(buf.length() as u64);
                    if end > body_len as u64 {
                        return Err(CodecError::Decode(format!(
                            "буфер Arrow IPC выходит за границы тела: offset={} length={} body_len={body_len}",
                            buf.offset(),
                            buf.length()
                        )));
                    }
                }
            }
            if let Some(schema) = &schema {
                validate_batch_fields(schema.fields(), &batch, body_len as u64, message.version())?;
            }
        }
        if message.header_type() == arrow_ipc::MessageHeader::Schema {
            let ipc_schema = message.header_as_schema().ok_or_else(|| {
                CodecError::Decode(
                    "отсутствует заголовок схемы в сообщении Schema Arrow IPC".into(),
                )
            })?;
            if schema.is_some() {
                return Err(CodecError::Decode(
                    "повторное сообщение Schema внутри одного кадра Arrow IPC".into(),
                ));
            }
            validate_fb_schema(&ipc_schema)?;
            schema = Some(Arc::new(arrow_ipc::convert::fb_to_schema(ipc_schema)));
        }
        pos += body_len;
    }
    Ok(())
}

/// Проверяет flatbuffer-схему Arrow IPC до вызова `fb_to_schema`.
///
/// `arrow-ipc` паникует в `get_data_type` на неподдерживаемой ширине `Int`, неверном числе
/// детей `List`/`Map` или дублирующихся `typeIds` у `Union`. Отклоняем такие схемы заранее.
fn validate_fb_schema(schema: &arrow_ipc::Schema<'_>) -> Result<(), CodecError> {
    let fields = schema
        .fields()
        .ok_or_else(|| CodecError::Decode("отсутствует вектор fields в схеме Arrow IPC".into()))?;
    let big_endian = schema.endianness() == arrow_ipc::Endianness::Big;
    for field in fields.iter() {
        validate_fb_field(&field, big_endian, 0)?;
    }
    Ok(())
}

fn validate_fb_field(
    field: &arrow_ipc::Field<'_>,
    big_endian: bool,
    depth: usize,
) -> Result<(), CodecError> {
    use arrow_ipc::{Precision, TimeUnit as FbTimeUnit, Type as FbType};
    if depth > 32 {
        return Err(CodecError::Decode(
            "слишком глубокая схема Arrow IPC".into(),
        ));
    }
    if let Some(dict) = field.dictionary() {
        let width = dict.indexType().map(|i| i.bitWidth()).unwrap_or_default();
        if !matches!(width, 8 | 16 | 32 | 64) {
            return Err(CodecError::Decode(
                "неподдерживаемая ширина индекса Dictionary в Arrow IPC".into(),
            ));
        }
    }
    let children_len = field.children().map_or(0, |c| c.len());
    let check_children = |expected: usize| -> Result<(), CodecError> {
        if children_len != expected {
            Err(CodecError::Decode(format!(
                "поле {:?} Arrow IPC ожидает {expected} детей, получено {children_len}",
                field.name()
            )))
        } else {
            Ok(())
        }
    };
    match field.type_type() {
        FbType::Null
        | FbType::Bool
        | FbType::Binary
        | FbType::BinaryView
        | FbType::LargeBinary
        | FbType::Utf8
        | FbType::Utf8View
        | FbType::LargeUtf8 => {}
        FbType::Int => {
            if !matches!(
                field.type_as_int().map(|i| i.bitWidth()),
                Some(8 | 16 | 32 | 64)
            ) {
                return Err(CodecError::Decode(
                    "неподдерживаемая ширина Int в схеме Arrow IPC".into(),
                ));
            }
        }
        FbType::FloatingPoint => {
            if !matches!(
                field.type_as_floating_point().map(|f| f.precision()),
                Some(Precision::HALF | Precision::SINGLE | Precision::DOUBLE)
            ) {
                return Err(CodecError::Decode(
                    "неверный FloatingPoint в Arrow IPC".into(),
                ));
            }
        }
        FbType::Date => {
            if !matches!(
                field.type_as_date().map(|d| d.unit()),
                Some(arrow_ipc::DateUnit::DAY | arrow_ipc::DateUnit::MILLISECOND)
            ) {
                return Err(CodecError::Decode("неверный DateUnit в Arrow IPC".into()));
            }
        }
        FbType::Time => {
            let valid = field.type_as_time().is_some_and(|t| {
                matches!(
                    (t.bitWidth(), t.unit()),
                    (32, FbTimeUnit::SECOND | FbTimeUnit::MILLISECOND)
                        | (64, FbTimeUnit::MICROSECOND | FbTimeUnit::NANOSECOND)
                )
            });
            if !valid {
                return Err(CodecError::Decode("неверный Time в Arrow IPC".into()));
            }
        }
        FbType::Timestamp => {
            if !matches!(
                field.type_as_timestamp().map(|t| t.unit()),
                Some(
                    FbTimeUnit::SECOND
                        | FbTimeUnit::MILLISECOND
                        | FbTimeUnit::MICROSECOND
                        | FbTimeUnit::NANOSECOND
                )
            ) {
                return Err(CodecError::Decode("неверный Timestamp в Arrow IPC".into()));
            }
        }
        FbType::FixedSizeBinary => {
            if field
                .type_as_fixed_size_binary()
                .is_none_or(|f| f.byteWidth() <= 0)
            {
                return Err(CodecError::Decode(
                    "неверный FixedSizeBinary в Arrow IPC".into(),
                ));
            }
        }
        FbType::Decimal => {
            if big_endian {
                return Err(CodecError::Decode(
                    "BigEndian Decimal не поддерживается в Arrow IPC".into(),
                ));
            }
            let dec = field
                .type_as_decimal()
                .ok_or_else(|| CodecError::Decode("отсутствует Decimal в Arrow IPC".into()))?;
            let max_precision = match dec.bitWidth() {
                32 => 9,
                64 => 18,
                128 => 38,
                256 => 76,
                _ => {
                    return Err(CodecError::Decode(
                        "неверная ширина Decimal в Arrow IPC".into(),
                    ));
                }
            };
            let precision = dec.precision();
            let scale = dec.scale();
            if precision < 1
                || precision > max_precision
                || i8::try_from(scale).is_err()
                || (scale > 0 && scale > precision)
            {
                return Err(CodecError::Decode(
                    "неверная точность или шкала Decimal в Arrow IPC".into(),
                ));
            }
        }
        FbType::List | FbType::LargeList | FbType::ListView | FbType::LargeListView => {
            check_children(1)?;
        }
        FbType::FixedSizeList => {
            check_children(1)?;
            if field
                .type_as_fixed_size_list()
                .is_none_or(|f| f.listSize() < 0)
            {
                return Err(CodecError::Decode(
                    "неверный FixedSizeList в Arrow IPC".into(),
                ));
            }
        }
        FbType::Map => check_children(1)?,
        FbType::RunEndEncoded => check_children(2)?,
        FbType::Struct_ => {}
        FbType::Union => {
            let mode_ok = field.type_as_union().is_some_and(|u| {
                matches!(
                    u.mode(),
                    arrow_ipc::UnionMode::Dense | arrow_ipc::UnionMode::Sparse
                )
            });
            if !mode_ok {
                return Err(CodecError::Decode("неверный UnionMode в Arrow IPC".into()));
            }
            if let Some(ids) = field.type_as_union().and_then(|u| u.typeIds()) {
                if ids.len() != children_len {
                    return Err(CodecError::Decode("несовпадение typeIds в Union".into()));
                }
                let mut seen = std::collections::HashSet::with_capacity(ids.len());
                for id in ids.iter() {
                    if i8::try_from(id).is_err() || !seen.insert(id) {
                        return Err(CodecError::Decode(
                            "некорректный или повторяющийся typeId в Union Arrow IPC".into(),
                        ));
                    }
                }
            } else if children_len > 128 {
                return Err(CodecError::Decode(
                    "слишком много детей Union без явных typeIds".into(),
                ));
            }
        }
        other => {
            return Err(CodecError::Decode(format!(
                "неподдерживаемый тип {other:?} в схеме Arrow IPC"
            )));
        }
    }
    if let Some(children) = field.children() {
        for child in children.iter() {
            validate_fb_field(&child, big_endian, depth + 1)?;
        }
    }
    Ok(())
}

/// Проверяет длины узлов и буферов полей несжатого батча Arrow IPC.
///
/// Предотвращает паники `BooleanBuffer::new` / `slice_with_length` внутри `arrow-ipc`
/// при повреждённом `FieldNode.length` или буферах `Struct`/`ListView`/`Union`.
fn validate_batch_fields(
    fields: &[Arc<Field>],
    batch: &arrow_ipc::RecordBatch<'_>,
    body_len: u64,
    version: arrow_ipc::MetadataVersion,
) -> Result<(), CodecError> {
    let mut node_idx = 0usize;
    let mut buf_idx = 0usize;
    let mut variadic_counts: std::collections::VecDeque<i64> = batch
        .variadicBufferCounts()
        .map(|v| v.iter().collect())
        .unwrap_or_default();
    for field in fields {
        validate_field_node(
            field,
            batch,
            body_len,
            version,
            &mut node_idx,
            &mut buf_idx,
            &mut variadic_counts,
        )?;
    }
    if node_idx != batch.nodes().map_or(0, |n| n.len())
        || buf_idx != batch.buffers().map_or(0, |b| b.len())
    {
        return Err(CodecError::Decode(
            "избыточные узлы или буферы в RecordBatch Arrow IPC".into(),
        ));
    }
    Ok(())
}

fn validate_field_node(
    field: &Field,
    batch: &arrow_ipc::RecordBatch<'_>,
    body_len: u64,
    version: arrow_ipc::MetadataVersion,
    node_idx: &mut usize,
    buf_idx: &mut usize,
    variadic_counts: &mut std::collections::VecDeque<i64>,
) -> Result<(), CodecError> {
    let nodes = batch
        .nodes()
        .ok_or_else(|| CodecError::Decode("отсутствуют FieldNode в Arrow IPC".into()))?;
    if *node_idx >= nodes.len() {
        return Err(CodecError::Decode(
            "недостаточно FieldNode в Arrow IPC".into(),
        ));
    }
    let node = nodes.get(*node_idx);
    *node_idx += 1;
    let len = node.length();
    let nulls = node.null_count();
    if len < 0 || nulls < 0 || nulls > len || len > MAX_IPC_BODY_BYTES as i64 {
        return Err(CodecError::Decode(format!(
            "некорректные length={len}/null_count={nulls} узла Arrow IPC"
        )));
    }
    let buffers = batch
        .buffers()
        .ok_or_else(|| CodecError::Decode("отсутствуют буферы в Arrow IPC".into()))?;
    let take_buf = |buf_idx: &mut usize| -> Result<arrow_ipc::Buffer, CodecError> {
        if *buf_idx >= buffers.len() {
            return Err(CodecError::Decode(
                "недостаточно буферов в Arrow IPC".into(),
            ));
        }
        let buf = buffers.get(*buf_idx);
        *buf_idx += 1;
        if buf.offset() < 0
            || buf.length() < 0
            || (buf.offset() as u64).saturating_add(buf.length() as u64) > body_len
        {
            return Err(CodecError::Decode(
                "буфер Arrow IPC выходит за границы тела".into(),
            ));
        }
        Ok(*buf)
    };
    let check_validity = |null_buf: &arrow_ipc::Buffer| -> Result<(), CodecError> {
        if batch.compression().is_none()
            && nulls > 0
            && (null_buf.length() < 0 || (null_buf.length() as u64) * 8 < len as u64)
        {
            return Err(CodecError::Decode(
                "null-буфер Arrow IPC меньше длины колонки".into(),
            ));
        }
        Ok(())
    };
    let check_typed_buf = |buf: &arrow_ipc::Buffer,
                           required: u64,
                           elem_width: u64|
     -> Result<(), CodecError> {
        if batch.compression().is_none() {
            let actual = buf.length() as u64;
            if actual < required {
                return Err(CodecError::Decode(format!(
                    "буфер Arrow IPC меньше ожидаемого размера: length={actual} required={required}"
                )));
            }
            // `Buffer::typed_data::<T>()` использует `align_to::<T>()` и паникует,
            // если длина несжатого буфера не кратна размеру элемента `T`.
            if elem_width > 1 && !actual.is_multiple_of(elem_width) {
                return Err(CodecError::Decode(format!(
                    "длина буфера Arrow IPC ({actual}) не кратна ширине элемента ({elem_width})"
                )));
            }
        }
        Ok(())
    };
    let len_u64 = len as u64;
    match field.data_type() {
        DataType::Utf8View | DataType::BinaryView => {
            let count = variadic_counts.pop_front().ok_or_else(|| {
                CodecError::Decode("отсутствует variadicBufferCounts для View-поля".into())
            })?;
            let total = count
                .checked_add(2)
                .and_then(|v| usize::try_from(v).ok())
                .ok_or_else(|| CodecError::Decode("некорректный variadicBufferCounts".into()))?;
            let null_buf = take_buf(buf_idx)?;
            check_validity(&null_buf)?;
            for _ in 1..total {
                take_buf(buf_idx)?;
            }
        }
        DataType::Struct(children) => {
            let null_buf = take_buf(buf_idx)?;
            check_validity(&null_buf)?;
            for child in children.iter() {
                validate_field_node(
                    child,
                    batch,
                    body_len,
                    version,
                    node_idx,
                    buf_idx,
                    variadic_counts,
                )?;
            }
        }
        DataType::ListView(child) | DataType::LargeListView(child) => {
            let null_buf = take_buf(buf_idx)?;
            check_validity(&null_buf)?;
            let offsets = take_buf(buf_idx)?;
            let sizes = take_buf(buf_idx)?;
            let width = if matches!(field.data_type(), DataType::ListView(_)) {
                4
            } else {
                8
            };
            check_typed_buf(&offsets, len_u64.saturating_mul(width), width)?;
            check_typed_buf(&sizes, len_u64.saturating_mul(width), width)?;
            validate_field_node(
                child,
                batch,
                body_len,
                version,
                node_idx,
                buf_idx,
                variadic_counts,
            )?;
        }
        DataType::List(child) | DataType::LargeList(child) => {
            let null_buf = take_buf(buf_idx)?;
            check_validity(&null_buf)?;
            let offsets = take_buf(buf_idx)?;
            let width = if matches!(field.data_type(), DataType::List(_)) {
                4
            } else {
                8
            };
            check_typed_buf(&offsets, (len_u64 + 1).saturating_mul(width), width)?;
            validate_field_node(
                child,
                batch,
                body_len,
                version,
                node_idx,
                buf_idx,
                variadic_counts,
            )?;
        }
        DataType::FixedSizeList(child, _) => {
            let null_buf = take_buf(buf_idx)?;
            check_validity(&null_buf)?;
            validate_field_node(
                child,
                batch,
                body_len,
                version,
                node_idx,
                buf_idx,
                variadic_counts,
            )?;
        }
        DataType::Map(entries, _) => {
            let null_buf = take_buf(buf_idx)?;
            check_validity(&null_buf)?;
            let offsets = take_buf(buf_idx)?;
            check_typed_buf(&offsets, (len_u64 + 1).saturating_mul(4), 4)?;
            validate_field_node(
                entries,
                batch,
                body_len,
                version,
                node_idx,
                buf_idx,
                variadic_counts,
            )?;
        }
        DataType::RunEndEncoded(ends, values) => {
            validate_field_node(
                ends,
                batch,
                body_len,
                version,
                node_idx,
                buf_idx,
                variadic_counts,
            )?;
            validate_field_node(
                values,
                batch,
                body_len,
                version,
                node_idx,
                buf_idx,
                variadic_counts,
            )?;
        }
        DataType::Union(children, mode) => {
            if version < arrow_ipc::MetadataVersion::V5 {
                let null_buf = take_buf(buf_idx)?;
                check_validity(&null_buf)?;
            }
            let type_ids = take_buf(buf_idx)?;
            check_typed_buf(&type_ids, len_u64, 1)?;
            if matches!(mode, arrow_schema::UnionMode::Dense) {
                let offsets = take_buf(buf_idx)?;
                check_typed_buf(&offsets, len_u64.saturating_mul(4), 4)?;
            }
            for (_, child) in children.iter() {
                validate_field_node(
                    child,
                    batch,
                    body_len,
                    version,
                    node_idx,
                    buf_idx,
                    variadic_counts,
                )?;
            }
        }
        DataType::Dictionary(key, _) => {
            let null_buf = take_buf(buf_idx)?;
            check_validity(&null_buf)?;
            let indices = take_buf(buf_idx)?;
            let width = key.primitive_width().unwrap_or(4) as u64;
            check_typed_buf(&indices, len_u64.saturating_mul(width), width)?;
        }
        DataType::Null => {
            if len != nulls {
                return Err(CodecError::Decode(
                    "Null-массив Arrow IPC имеет null_count меньше length".into(),
                ));
            }
        }
        DataType::Utf8 | DataType::Binary | DataType::LargeUtf8 | DataType::LargeBinary => {
            let null_buf = take_buf(buf_idx)?;
            check_validity(&null_buf)?;
            let offsets = take_buf(buf_idx)?;
            let _data = take_buf(buf_idx)?;
            let width = if matches!(field.data_type(), DataType::Utf8 | DataType::Binary) {
                4
            } else {
                8
            };
            check_typed_buf(&offsets, (len_u64 + 1).saturating_mul(width), width)?;
        }
        _ => {
            let null_buf = take_buf(buf_idx)?;
            check_validity(&null_buf)?;
            let values = take_buf(buf_idx)?;
            let (required, elem_width) = match field.data_type() {
                DataType::Boolean => (len_u64.div_ceil(8), 1),
                DataType::FixedSizeBinary(w) => (len_u64.saturating_mul((*w).max(0) as u64), 1),
                DataType::Int8 | DataType::UInt8 => (len_u64, 1),
                DataType::Int16 | DataType::UInt16 | DataType::Float16 => {
                    (len_u64.saturating_mul(2), 2)
                }
                DataType::Int32
                | DataType::UInt32
                | DataType::Float32
                | DataType::Date32
                | DataType::Time32(_)
                | DataType::Interval(arrow_schema::IntervalUnit::YearMonth)
                | DataType::Decimal32(_, _) => (len_u64.saturating_mul(4), 4),
                DataType::Int64
                | DataType::UInt64
                | DataType::Float64
                | DataType::Date64
                | DataType::Time64(_)
                | DataType::Timestamp(_, _)
                | DataType::Duration(_)
                | DataType::Interval(arrow_schema::IntervalUnit::DayTime)
                | DataType::Decimal64(_, _) => (len_u64.saturating_mul(8), 8),
                DataType::Decimal128(_, _) => (len_u64.saturating_mul(16), 16),
                DataType::Decimal256(_, _)
                | DataType::Interval(arrow_schema::IntervalUnit::MonthDayNano) => {
                    (len_u64.saturating_mul(32), 32)
                }
                other => {
                    return Err(CodecError::Decode(format!(
                        "неподдерживаемый тип {other:?} в батче Arrow IPC"
                    )));
                }
            };
            check_typed_buf(&values, required, elem_width)?;
        }
    }
    Ok(())
}

/// Десериализует один батч из Arrow IPC stream, сохранённого в WAL.
///
/// Восстановление полностью локально: схема и метаданные типов ClickHouse читаются из заголовка IPC.
pub fn decode_arrow_ipc(payload: &[u8]) -> Result<RecordBatch, CodecError> {
    validate_ipc_stream_lengths(payload)?;
    let cursor = Cursor::new(payload);
    let mut reader = arrow_ipc::reader::StreamReader::try_new(cursor, None)
        .map_err(|e| CodecError::Decode(format!("Arrow IPC заголовок: {e}")))?;
    let first = match reader.next() {
        Some(Ok(batch)) => batch,
        Some(Err(err)) => return Err(CodecError::Decode(format!("Arrow IPC батч: {err}"))),
        None => {
            return Err(CodecError::Decode(
                "Arrow IPC поток не содержит сообщения RecordBatch".into(),
            ));
        }
    };
    if let Some(extra) = reader.next() {
        match extra {
            Ok(batch) => {
                return Err(CodecError::Decode(format!(
                    "Arrow IPC кадр содержит более одного батча (ожидался 1, следующий на {} строк)",
                    batch.num_rows()
                )));
            }
            Err(err) => return Err(CodecError::Decode(format!("Arrow IPC хвост: {err}"))),
        }
    }
    Ok(first)
}

/// Внутреннее нейтральное значение поля перед записью в Arrow-буфер колонки.
///
/// Позволяет использовать единую логику проверок переполнения, масштабирования Decimal
/// и парсинга ISO-8601 для Protobuf, Avro и JSON без универсального `Value` на горячем пути.
#[cfg(feature = "schemas")]
#[derive(Debug, Clone)]
pub(crate) enum ScalarValue<'a> {
    Null,
    Bool(bool),
    Signed(i128),
    Unsigned(u128),
    Float(f64),
    Str(&'a str),
    OwnedStr(String),
    /// Исходная лексема JSON-числа: точный разбор для Decimal и `parse::<f64>()` для Float/timestamp.
    NumberLexeme(String),
    Bytes(&'a [u8]),
    /// Время в наносекундах от Unix epoch (масштабируется под точность колонки).
    EpochNanos(i128),
    DateDays(i32),
    Decimal(i128),
    List(Vec<ScalarValue<'a>>),
}

/// Построитель значений одной колонки Arrow.
#[cfg(feature = "schemas")]
pub(crate) enum ColumnBuilder {
    Bool(Vec<Option<bool>>),
    UInt(Vec<Option<u128>>, ChType),
    Int(Vec<Option<i128>>, ChType),
    Float(Vec<Option<f64>>, ChType),
    Str(Vec<Option<String>>),
    Fixed(Vec<Option<Vec<u8>>>, usize),
    Date32(Vec<Option<i32>>),
    Ticks(Vec<Option<i64>>, u8),
    Decimal(Vec<Option<i128>>, u8, u8),
    List {
        offsets: Vec<Option<usize>>,
        items: Box<ColumnBuilder>,
        item_nullable: bool,
        ch_type: ChType,
    },
}

#[cfg(feature = "schemas")]
impl ColumnBuilder {
    pub(crate) fn new(ch_type: &ChType) -> Result<Self, CodecError> {
        Self::with_nullable(ch_type, ch_type.is_nullable())
    }

    pub(crate) fn with_nullable(ch_type: &ChType, _nullable: bool) -> Result<Self, CodecError> {
        Ok(match ch_type {
            ChType::Nullable(inner) | ChType::LowCardinality(inner) => Self::new(inner)?,
            ChType::Boolean => Self::Bool(Vec::new()),
            ChType::UInt8 | ChType::UInt16 | ChType::UInt32 | ChType::UInt64 => {
                Self::UInt(Vec::new(), ch_type.clone())
            }
            ChType::Int8 | ChType::Int16 | ChType::Int32 | ChType::Int64 => {
                Self::Int(Vec::new(), ch_type.clone())
            }
            ChType::Float32 | ChType::Float64 => Self::Float(Vec::new(), ch_type.clone()),
            ChType::String => Self::Str(Vec::new()),
            ChType::FixedString(n) => Self::Fixed(Vec::new(), *n),
            ChType::Date32 => Self::Date32(Vec::new()),
            ChType::DateTime64 { precision, .. } => Self::Ticks(Vec::new(), *precision),
            ChType::Decimal128 { precision, scale } => {
                Self::Decimal(Vec::new(), *precision, *scale)
            }
            ChType::Array(inner) => {
                let offsets = vec![Some(0)];
                Self::List {
                    offsets,
                    items: Box::new(Self::new(inner)?),
                    item_nullable: inner.is_nullable(),
                    ch_type: inner.as_ref().clone(),
                }
            }
        })
    }

    pub(crate) fn push(&mut self, value: ScalarValue<'_>) -> Result<(), CodecError> {
        match self {
            Self::Bool(out) => out.push(match value {
                ScalarValue::Null => None,
                ScalarValue::Bool(v) => Some(v),
                ScalarValue::Signed(0) => Some(false),
                ScalarValue::Signed(1) => Some(true),
                ScalarValue::Unsigned(0) => Some(false),
                ScalarValue::Unsigned(1) => Some(true),
                ScalarValue::Str("true" | "1") => Some(true),
                ScalarValue::Str("false" | "0") => Some(false),
                other => return Err(type_mismatch("Boolean", &other)),
            }),
            Self::UInt(out, ch_type) => {
                let v = match value {
                    ScalarValue::Null => None,
                    ScalarValue::Unsigned(v) => Some(v),
                    ScalarValue::Signed(v) if v >= 0 => Some(v as u128),
                    ScalarValue::Str(s) => Some(s.trim().parse::<u128>().map_err(|_| {
                        CodecError::Validation(format!(
                            "не удалось разобрать {s:?} как беззнаковое целое"
                        ))
                    })?),
                    other => return Err(type_mismatch("беззнаковое целое", &other)),
                };
                if let Some(v) = v {
                    check_uint_range(v, ch_type)?;
                }
                out.push(v);
            }
            Self::Int(out, ch_type) => {
                let v = match value {
                    ScalarValue::Null => None,
                    ScalarValue::Signed(v) => Some(v),
                    ScalarValue::Unsigned(v) => {
                        Some(i128::try_from(v).map_err(|_| overflow("Int", v))?)
                    }
                    ScalarValue::Str(s) => Some(s.trim().parse::<i128>().map_err(|_| {
                        CodecError::Validation(format!("не удалось разобрать {s:?} как целое"))
                    })?),
                    other => return Err(type_mismatch("знаковое целое", &other)),
                };
                if let Some(v) = v {
                    check_int_range(v, ch_type)?;
                }
                out.push(v);
            }
            Self::Float(out, ch_type) => {
                let v = match value {
                    ScalarValue::Null => None,
                    ScalarValue::Float(v) => Some(v),
                    ScalarValue::Signed(v) => Some(v as f64),
                    ScalarValue::Unsigned(v) => Some(v as f64),
                    ScalarValue::Str(s) => Some(s.trim().parse::<f64>().map_err(|_| {
                        CodecError::Validation(format!("не удалось разобрать {s:?} как число"))
                    })?),
                    ScalarValue::NumberLexeme(s) => Some(s.parse::<f64>().map_err(|_| {
                        CodecError::Validation(format!("не удалось разобрать {s:?} как число"))
                    })?),
                    ScalarValue::Bool(b) => Some(if b { 1.0 } else { 0.0 }),
                    other => return Err(type_mismatch("число с плавающей точкой", &other)),
                };
                if let Some(v) = v {
                    if !v.is_finite() {
                        return Err(CodecError::Validation(
                            "NaN/Infinity не допускаются в колонке Float".into(),
                        ));
                    }
                    if *ch_type == ChType::Float32
                        && (v > f32::MAX as f64 || v < -(f32::MAX as f64))
                    {
                        return Err(CodecError::Validation(format!(
                            "значение {v} выходит за диапазон Float32"
                        )));
                    }
                }
                out.push(v);
            }
            Self::Str(out) => out.push(match value {
                ScalarValue::Null => None,
                ScalarValue::Str(s) => Some(s.to_owned()),
                ScalarValue::OwnedStr(s) | ScalarValue::NumberLexeme(s) => Some(s),
                ScalarValue::Bytes(b) => Some(
                    std::str::from_utf8(b)
                        .map_err(|_| {
                            CodecError::Validation("бинарные данные не являются UTF-8".into())
                        })?
                        .to_owned(),
                ),
                ScalarValue::Bool(b) => Some(if b { "true" } else { "false" }.to_owned()),
                ScalarValue::Signed(v) => Some(v.to_string()),
                ScalarValue::Unsigned(v) => Some(v.to_string()),
                other => return Err(type_mismatch("String", &other)),
            }),
            Self::Fixed(out, size) => out.push(match value {
                ScalarValue::Null => None,
                ScalarValue::Str(s) => Some(pad_fixed(s.as_bytes(), *size)?),
                ScalarValue::Bytes(b) => Some(pad_fixed(b, *size)?),
                other => return Err(type_mismatch("FixedString", &other)),
            }),
            Self::Date32(out) => out.push(match value {
                ScalarValue::Null => None,
                ScalarValue::DateDays(days) => Some(days),
                ScalarValue::Signed(v) => {
                    Some(i32::try_from(v).map_err(|_| overflow("Date32", v))?)
                }
                ScalarValue::Unsigned(v) => {
                    Some(i32::try_from(v).map_err(|_| overflow("Date32", v))?)
                }
                ScalarValue::Str(s) => Some(parse_date32(s)?),
                other => return Err(type_mismatch("Date32", &other)),
            }),
            Self::Ticks(out, precision) => out.push(match value {
                ScalarValue::Null => None,
                ScalarValue::Signed(v) => {
                    Some(i64::try_from(v).map_err(|_| overflow("DateTime64", v))?)
                }
                ScalarValue::Unsigned(v) => {
                    Some(i64::try_from(v).map_err(|_| overflow("DateTime64", v))?)
                }
                ScalarValue::Float(secs) => Some(float_seconds_to_ticks(secs, *precision)?),
                ScalarValue::NumberLexeme(s) => {
                    let secs = s.parse::<f64>().map_err(|_| {
                        CodecError::Validation(format!("некорректный timestamp {s:?}"))
                    })?;
                    Some(float_seconds_to_ticks(secs, *precision)?)
                }
                ScalarValue::Str(s) => Some(parse_iso8601_ticks(s, *precision)?),
                ScalarValue::OwnedStr(s) => Some(parse_iso8601_ticks(&s, *precision)?),
                ScalarValue::EpochNanos(nanos) => Some(scale_nanos_to_ticks(nanos, *precision)?),
                other => return Err(type_mismatch("DateTime64", &other)),
            }),
            Self::Decimal(out, precision, scale) => {
                let v = match value {
                    ScalarValue::Null => None,
                    ScalarValue::Decimal(raw) => Some(raw),
                    ScalarValue::Signed(v) => Some(scale_integer_decimal(v, *scale)?),
                    ScalarValue::Unsigned(v) => Some(scale_integer_decimal(
                        i128::try_from(v).map_err(|_| overflow("Decimal128", v))?,
                        *scale,
                    )?),
                    ScalarValue::Str(s) => Some(parse_decimal_str(s, *scale)?),
                    ScalarValue::OwnedStr(s) | ScalarValue::NumberLexeme(s) => {
                        Some(parse_decimal_str(&s, *scale)?)
                    }
                    ScalarValue::Float(f) => {
                        if !f.is_finite() {
                            return Err(CodecError::Validation("NaN/Infinity в Decimal".into()));
                        }
                        Some(parse_decimal_str(
                            &format!("{f:.prec$}", prec = usize::from(*scale)),
                            *scale,
                        )?)
                    }
                    other => return Err(type_mismatch("Decimal128", &other)),
                };
                if let Some(raw) = v {
                    check_decimal_range(raw, *precision)?;
                }
                out.push(v);
            }
            Self::List {
                offsets,
                items,
                item_nullable,
                ch_type,
            } => match value {
                ScalarValue::Null => offsets.push(None),
                ScalarValue::List(values) => {
                    for item in values {
                        if matches!(item, ScalarValue::Null) && !*item_nullable {
                            return Err(CodecError::Validation(format!(
                                "NULL-элемент в не-nullable Array({ch_type})"
                            )));
                        }
                        items.push(item)?;
                    }
                    let len = items.len();
                    offsets.push(Some(len));
                }
                other => return Err(type_mismatch("Array", &other)),
            },
        }
        Ok(())
    }

    pub(crate) fn len(&self) -> usize {
        match self {
            Self::Bool(v) => v.len(),
            Self::UInt(v, _) => v.len(),
            Self::Int(v, _) => v.len(),
            Self::Float(v, _) => v.len(),
            Self::Str(v) => v.len(),
            Self::Fixed(v, _) => v.len(),
            Self::Date32(v) => v.len(),
            Self::Ticks(v, _) => v.len(),
            Self::Decimal(v, _, _) => v.len(),
            Self::List { offsets, .. } => offsets.len().saturating_sub(1),
        }
    }

    pub(crate) fn finish(self, field: &Field) -> Result<ArrayRef, CodecError> {
        let ch_type = field_ch_type(field)?;
        let nullable = field.is_nullable();
        macro_rules! prim {
            ($ty:ty, $arr:ty, $vec:expr, $variant:ident) => {{
                let vals: Vec<Option<$ty>> = $vec
                    .into_iter()
                    .map(|opt| {
                        opt.map(|v| {
                            <$ty>::try_from(v).map_err(|_| overflow(stringify!($variant), v))
                        })
                        .transpose()
                    })
                    .collect::<Result<_, _>>()?;
                let arr: $arr = <$arr>::from_iter(vals);
                Arc::new(arr) as ArrayRef
            }};
        }
        let arr = match self {
            Self::Bool(vals) => Arc::new(BooleanArray::from_iter(vals)) as ArrayRef,
            Self::UInt(vals, _) => match ch_type.leaf_type() {
                ChType::UInt8 => prim!(u8, UInt8Array, vals, UInt8),
                ChType::UInt16 => prim!(u16, UInt16Array, vals, UInt16),
                ChType::UInt32 => prim!(u32, UInt32Array, vals, UInt32),
                ChType::UInt64 => prim!(u64, UInt64Array, vals, UInt64),
                _ => return Err(CodecError::Validation("несовпадение UInt типа".into())),
            },
            Self::Int(vals, _) => match ch_type.leaf_type() {
                ChType::Int8 => prim!(i8, Int8Array, vals, Int8),
                ChType::Int16 => prim!(i16, Int16Array, vals, Int16),
                ChType::Int32 => prim!(i32, Int32Array, vals, Int32),
                ChType::Int64 => prim!(i64, Int64Array, vals, Int64),
                _ => return Err(CodecError::Validation("несовпадение Int типа".into())),
            },
            Self::Float(vals, _) => match ch_type.leaf_type() {
                ChType::Float32 => {
                    let vals: Vec<Option<f32>> =
                        vals.into_iter().map(|v| v.map(|f| f as f32)).collect();
                    Arc::new(Float32Array::from_iter(vals)) as ArrayRef
                }
                ChType::Float64 => Arc::new(Float64Array::from_iter(vals)) as ArrayRef,
                _ => return Err(CodecError::Validation("несовпадение Float типа".into())),
            },
            Self::Str(vals) => {
                if vals.is_empty() {
                    Arc::new(StringArray::from(Vec::<Option<&str>>::new()))
                } else {
                    Arc::new(StringArray::from(vals))
                }
            }
            Self::Fixed(vals, size) => {
                let flat: Vec<u8> = vals
                    .iter()
                    .flat_map(|v| v.iter().flatten().copied())
                    .collect();
                let nulls = NullBuffer::from_iter(vals.into_iter().map(|v| v.is_some()));
                let arr =
                    FixedSizeBinaryArray::try_new(size as i32, Buffer::from_vec(flat), Some(nulls))
                        .map_err(|e| CodecError::Validation(e.to_string()))?;
                Arc::new(arr)
            }
            Self::Date32(vals) => Arc::new(Date32Array::from_iter(vals)),
            Self::Ticks(vals, precision) => {
                let arr: ArrayRef = match precision {
                    0 => Arc::new(TimestampSecondArray::from_iter(vals)),
                    3 => Arc::new(TimestampMillisecondArray::from_iter(vals)),
                    6 => Arc::new(TimestampMicrosecondArray::from_iter(vals)),
                    9 => Arc::new(TimestampNanosecondArray::from_iter(vals)),
                    _ => Arc::new(Int64Array::from_iter(vals)),
                };
                let DataType::Timestamp(_, Some(tz)) = field.data_type() else {
                    return Ok(arr);
                };
                if let Some(ts) = arr.as_any().downcast_ref::<TimestampSecondArray>() {
                    return Ok(Arc::new(ts.clone().with_timezone(tz.to_string())) as ArrayRef);
                }
                if let Some(ts) = arr.as_any().downcast_ref::<TimestampMillisecondArray>() {
                    return Ok(Arc::new(ts.clone().with_timezone(tz.to_string())) as ArrayRef);
                }
                if let Some(ts) = arr.as_any().downcast_ref::<TimestampMicrosecondArray>() {
                    return Ok(Arc::new(ts.clone().with_timezone(tz.to_string())) as ArrayRef);
                }
                if let Some(ts) = arr.as_any().downcast_ref::<TimestampNanosecondArray>() {
                    return Ok(Arc::new(ts.clone().with_timezone(tz.to_string())) as ArrayRef);
                }
                arr
            }
            Self::Decimal(vals, precision, scale) => {
                let arr = Decimal128Array::from_iter(vals)
                    .with_precision_and_scale(
                        precision,
                        i8::try_from(scale)
                            .map_err(|_| CodecError::Validation("scale > i8".into()))?,
                    )
                    .map_err(|e| CodecError::Validation(e.to_string()))?;
                Arc::new(arr)
            }
            Self::List {
                offsets,
                items,
                item_nullable: _,
                ch_type,
            } => {
                let item_field = Field::new("item", arrow_data_type(&ch_type)?, true);
                let values = items.finish(&item_field)?;
                let nulls = NullBuffer::from_iter(offsets.iter().skip(1).map(|o| o.is_some()));
                let mut off_vals = Vec::with_capacity(offsets.len());
                let mut acc = 0i32;
                off_vals.push(acc);
                for end in offsets.iter().skip(1).flatten() {
                    let delta = i32::try_from(*end)
                        .map_err(|_| CodecError::Validation("List слишком велик".into()))?;
                    acc = delta;
                    off_vals.push(acc);
                }
                let list = GenericListArray::<i32>::try_new(
                    Arc::new(item_field),
                    OffsetBuffer::new(off_vals.into()),
                    values,
                    Some(nulls),
                )
                .map_err(|e| CodecError::Validation(e.to_string()))?;
                Arc::new(list) as ArrayRef
            }
        };
        if !nullable && arr.null_count() > 0 {
            return Err(CodecError::Validation(format!(
                "колонка {:?} объявлена NOT NULL, но содержит NULL-значения",
                field.name()
            )));
        }
        Ok(arr)
    }
}

#[cfg(feature = "schemas")]
fn pad_fixed(bytes: &[u8], size: usize) -> Result<Vec<u8>, CodecError> {
    if bytes.len() > size {
        return Err(CodecError::Validation(format!(
            "длина {} превышает FixedString({size})",
            bytes.len()
        )));
    }
    let mut out = vec![0u8; size];
    out[..bytes.len()].copy_from_slice(bytes);
    Ok(out)
}

#[cfg(feature = "schemas")]
fn overflow(target: &str, value: impl fmt::Display) -> CodecError {
    CodecError::Validation(format!(
        "переполнение {target}: значение {value} вне диапазона"
    ))
}

#[cfg(feature = "schemas")]
fn type_mismatch(expected: &str, actual: &ScalarValue<'_>) -> CodecError {
    CodecError::Validation(format!("ожидалось {expected}, получено {actual:?}"))
}

#[cfg(feature = "schemas")]
fn check_uint_range(value: u128, ch_type: &ChType) -> Result<(), CodecError> {
    let max = match ch_type {
        ChType::UInt8 => u8::MAX as u128,
        ChType::UInt16 => u16::MAX as u128,
        ChType::UInt32 => u32::MAX as u128,
        ChType::UInt64 => u64::MAX as u128,
        _ => return Ok(()),
    };
    if value > max {
        return Err(overflow(&ch_type.to_string(), value));
    }
    Ok(())
}

#[cfg(feature = "schemas")]
fn check_int_range(value: i128, ch_type: &ChType) -> Result<(), CodecError> {
    let (min, max) = match ch_type {
        ChType::Int8 => (i8::MIN as i128, i8::MAX as i128),
        ChType::Int16 => (i16::MIN as i128, i16::MAX as i128),
        ChType::Int32 => (i32::MIN as i128, i32::MAX as i128),
        ChType::Int64 => (i64::MIN as i128, i64::MAX as i128),
        _ => return Ok(()),
    };
    if value < min || value > max {
        return Err(overflow(&ch_type.to_string(), value));
    }
    Ok(())
}

#[cfg(feature = "schemas")]
fn check_decimal_range(raw: i128, precision: u8) -> Result<(), CodecError> {
    let limit = pow10(precision)?;
    if raw >= limit || raw <= -limit {
        return Err(overflow(&format!("Decimal({precision})"), raw));
    }
    Ok(())
}

#[cfg(feature = "schemas")]
fn pow10(exp: u8) -> Result<i128, CodecError> {
    10_i128
        .checked_pow(u32::from(exp))
        .ok_or_else(|| CodecError::Validation("переполнение степени 10 в Decimal".into()))
}

#[cfg(feature = "schemas")]
fn scale_integer_decimal(value: i128, scale: u8) -> Result<i128, CodecError> {
    value
        .checked_mul(pow10(scale)?)
        .ok_or_else(|| CodecError::Validation("переполнение масштабирования Decimal".into()))
}

#[cfg(feature = "schemas")]
pub(crate) fn parse_decimal_str(s: &str, scale: u8) -> Result<i128, CodecError> {
    let s = s.trim();
    let (negative, body) = match s.strip_prefix('-') {
        Some(rest) => (true, rest),
        None => (false, s.strip_prefix('+').unwrap_or(s)),
    };
    let (int_part, frac_part) = body.split_once('.').unwrap_or((body, ""));
    if int_part.is_empty() && frac_part.is_empty() {
        return Err(CodecError::Validation(format!("пустое число {s:?}")));
    }
    let mut digits = String::with_capacity(int_part.len() + frac_part.len());
    if !int_part.is_empty() {
        if !int_part.bytes().all(|b| b.is_ascii_digit()) {
            return Err(CodecError::Validation(format!(
                "некорректный Decimal {s:?}"
            )));
        }
        digits.push_str(int_part);
    }
    if !frac_part.bytes().all(|b| b.is_ascii_digit()) {
        return Err(CodecError::Validation(format!(
            "некорректный Decimal {s:?}"
        )));
    }
    let used_frac = frac_part.len().min(usize::from(scale));
    digits.push_str(&frac_part[..used_frac]);
    if frac_part.len() > usize::from(scale) {
        let extra = &frac_part[usize::from(scale)..];
        if extra.bytes().any(|b| b != b'0') {
            return Err(CodecError::Validation(format!(
                "слишком много знаков после запятой в {s:?} (масштаб {scale})"
            )));
        }
    } else {
        for _ in used_frac..usize::from(scale) {
            digits.push('0');
        }
    }
    if digits.is_empty() {
        digits.push('0');
    }
    let magnitude = digits
        .parse::<i128>()
        .map_err(|_| CodecError::Validation(format!("переполнение Decimal в {s:?}")))?;
    Ok(if negative { -magnitude } else { magnitude })
}

#[cfg(feature = "schemas")]
fn parse_date32(s: &str) -> Result<i32, CodecError> {
    let date = time::Date::parse(
        s.trim(),
        &time::macros::format_description!("[year]-[month]-[day]"),
    )
    .map_err(|e| CodecError::Validation(format!("некорректная дата {s:?}: {e}")))?;
    Ok(date.to_julian_day()
        - time::Date::from_calendar_date(1970, time::Month::January, 1)
            .map_err(|e| CodecError::Validation(e.to_string()))?
            .to_julian_day())
}

#[cfg(feature = "schemas")]
pub(crate) fn float_seconds_to_ticks(secs: f64, precision: u8) -> Result<i64, CodecError> {
    let nanos = (secs * 1e9).round();
    if !nanos.is_finite() || nanos.abs() > i64::MAX as f64 {
        return Err(CodecError::Validation(format!(
            "некорректный timestamp {secs}"
        )));
    }
    scale_nanos_to_ticks(nanos as i128, precision)
}

#[cfg(feature = "schemas")]
fn scale_nanos_to_ticks(nanos: i128, precision: u8) -> Result<i64, CodecError> {
    let divisor = pow10(9u8.saturating_sub(precision))?;
    let ticks = if nanos >= 0 {
        nanos / divisor
    } else {
        // Для отрицательных моментов времени до эпохи используем округление к нулю.
        nanos / divisor
    };
    i64::try_from(ticks).map_err(|_| CodecError::Validation("переполнение DateTime64".into()))
}

#[cfg(feature = "schemas")]
pub(crate) fn parse_iso8601_ticks(s: &str, precision: u8) -> Result<i64, CodecError> {
    let trimmed = s.trim();
    let dt = match time::OffsetDateTime::parse(
        trimmed,
        &time::format_description::well_known::Iso8601::DEFAULT,
    ) {
        Ok(dt) => dt,
        Err(_) => {
            // ClickHouse-стиль без зоны: `YYYY-MM-DD HH:MM:SS[.fff]`.
            let normalized = if let Some((date, time_part)) = trimmed.split_once(' ') {
                let has_zone = time_part.ends_with('Z')
                    || time_part.ends_with('z')
                    || time_part.contains('+')
                    || time_part.rfind('-').is_some_and(|idx| idx > 2);
                if has_zone {
                    format!("{date}T{time_part}")
                } else {
                    format!("{date}T{time_part}Z")
                }
            } else {
                return Err(CodecError::Validation(format!(
                    "некорректный ISO-8601 timestamp {s:?}"
                )));
            };
            time::OffsetDateTime::parse(
                &normalized,
                &time::format_description::well_known::Iso8601::DEFAULT,
            )
            .map_err(|e| CodecError::Validation(format!("некорректный timestamp {s:?}: {e}")))?
        }
    };
    scale_nanos_to_ticks(dt.unix_timestamp_nanos(), precision)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::{Int64Array, StringArray, UInt64Array};
    use rouse_core::{ColumnMapping, Generation, SchemaFormat, SchemaId};

    use super::*;

    fn sample_definition() -> SchemaDefinition {
        SchemaDefinition {
            id: SchemaId(1),
            generation: Generation::INITIAL,
            format: SchemaFormat::JsonSchema,
            subject: "events".to_owned(),
            version: 1,
            definition: "{}".to_owned(),
            columns: vec![
                ColumnMapping {
                    source_path: "id".to_owned(),
                    ch_column: "id".to_owned(),
                    ch_type: "UInt64".to_owned(),
                    nullable: false,
                },
                ColumnMapping {
                    source_path: "name".to_owned(),
                    ch_column: "name".to_owned(),
                    ch_type: "LowCardinality(String)".to_owned(),
                    nullable: true,
                },
            ],
        }
    }

    #[test]
    fn record_batch_constructs_with_expected_schema() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, false),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from(vec![1, 2])),
                Arc::new(StringArray::from(vec!["a", "b"])),
            ],
        )
        .unwrap();
        assert!(check_batch_schema(&batch, &schema));
        assert_eq!(batch.num_rows(), 2);
    }

    #[test]
    fn arrow_ipc_roundtrip_preserves_schema_and_ch_metadata() {
        let schema = arrow_schema_for(&sample_definition()).unwrap();
        assert_eq!(
            field_ch_type(schema.field(1)).unwrap(),
            ChType::LowCardinality(Box::new(ChType::String))
        );
        // id объявлен NOT NULL, поэтому None должен быть отклонён.
        assert!(
            RecordBatch::try_new(
                Arc::clone(&schema),
                vec![
                    Arc::new(UInt64Array::from(vec![Some(1), None])),
                    Arc::new(StringArray::from(vec![Some("hello"), None])),
                ],
            )
            .is_err()
        );
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(UInt64Array::from(vec![1, 2])),
                Arc::new(StringArray::from(vec![Some("hello"), None])),
            ],
        )
        .unwrap();
        let ipc = encode_arrow_ipc(&batch).unwrap();
        let restored = decode_arrow_ipc(&ipc).unwrap();
        assert_eq!(restored.num_rows(), 2);
        assert_eq!(restored.num_columns(), 2);
        assert_eq!(
            field_ch_type(restored.schema().field(1)).unwrap(),
            ChType::LowCardinality(Box::new(ChType::String))
        );
        assert!(decode_arrow_ipc(&ipc[..ipc.len() / 2]).is_err());
    }

    #[test]
    #[cfg(feature = "schemas")]
    fn overflow_and_iso8601_checks() {
        let mut b = ColumnBuilder::new(&ChType::Int8).unwrap();
        assert!(b.push(ScalarValue::Signed(127)).is_ok());
        assert!(b.push(ScalarValue::Signed(128)).is_err());
        let mut b = ColumnBuilder::new(&ChType::UInt64).unwrap();
        assert!(b.push(ScalarValue::Signed(-1)).is_err());
        assert!(b.push(ScalarValue::Unsigned(u64::MAX as u128)).is_ok());

        let ms = parse_iso8601_ticks("2023-11-14T22:13:20.123Z", 3).unwrap();
        let ms_space = parse_iso8601_ticks("2023-11-14 22:13:20.123", 3).unwrap();
        assert_eq!(ms, ms_space);
        assert_eq!(ms, 1_700_000_000_123);
        assert_eq!(parse_decimal_str("-123.45", 2).unwrap(), -12345);
        assert!(parse_decimal_str("1.234", 2).is_err());
        assert_eq!(parse_decimal_str("1.2300", 2).unwrap(), 123);
    }

    fn sample_ipc_stream() -> Vec<u8> {
        let schema = arrow_schema_for(&sample_definition()).unwrap();
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(UInt64Array::from(vec![1, 2, 3])),
                Arc::new(StringArray::from(vec![Some("a"), None, Some("cc")])),
            ],
        )
        .unwrap();
        encode_arrow_ipc(&batch).unwrap().to_vec()
    }

    #[test]
    fn ipc_rejects_forged_lengths_and_truncation_without_panic() {
        let valid = sample_ipc_stream();
        assert!(decode_arrow_ipc(&valid).is_ok());

        // 1. Огромный meta_len без continuation-маркера.
        let mut bad_meta = valid.clone();
        bad_meta[..4].copy_from_slice(&0x7FFF_FFFFi32.to_le_bytes());
        assert!(decode_arrow_ipc(&bad_meta).is_err());

        // 2. Отрицательный meta_len (не равный маркеру continuation) и -1 после маркера.
        let mut neg_meta = valid.clone();
        neg_meta[..4].copy_from_slice(&0x8000_0000u32.to_le_bytes());
        assert!(decode_arrow_ipc(&neg_meta).is_err());
        let mut neg_after_marker = valid.clone();
        neg_after_marker[..4].copy_from_slice(&0xFFFF_FFFFu32.to_le_bytes());
        neg_after_marker[4..8].copy_from_slice(&(-1i32).to_le_bytes());
        assert!(decode_arrow_ipc(&neg_after_marker).is_err());

        // 3. Усечённый заголовок continuation-маркера и обрезанный поток.
        assert!(decode_arrow_ipc(&valid[..2]).is_err());
        assert!(decode_arrow_ipc(&valid[..valid.len() - 1]).is_err());

        // 4. Лишние байты после EOS-маркера.
        let mut trailing = valid.clone();
        trailing.extend_from_slice(&[1, 2, 3, 4]);
        assert!(decode_arrow_ipc(&trailing).is_err());

        // 5. Подмена bodyLength в сообщении RecordBatch на i64::MAX и -1.
        let mut record_msg_pos = 0usize;
        let mut cursor = 0usize;
        while cursor < valid.len() {
            let raw = i32::from_le_bytes(valid[cursor..cursor + 4].try_into().unwrap());
            let (meta_len, prefix_len) = if raw == -1 {
                let len = i32::from_le_bytes(valid[cursor + 4..cursor + 8].try_into().unwrap());
                (len as usize, 8)
            } else {
                (raw as usize, 4)
            };
            if meta_len == 0 {
                break;
            }
            let msg_start = cursor + prefix_len;
            let msg = arrow_ipc::root_as_message(&valid[msg_start..msg_start + meta_len]).unwrap();
            let body_len = msg.bodyLength();
            if msg.header_type() == arrow_ipc::MessageHeader::RecordBatch {
                record_msg_pos = msg_start;
                // Ищем 8-байтное значение bodyLength внутри flatbuffer сообщения.
                let mut patched = valid.clone();
                let needle = body_len.to_le_bytes();
                let found = patched[msg_start..msg_start + meta_len]
                    .windows(8)
                    .position(|w| w == needle)
                    .expect("bodyLength должен храниться в flatbuffer");
                for fake in [i64::MAX, -1i64] {
                    patched[msg_start + found..msg_start + found + 8]
                        .copy_from_slice(&fake.to_le_bytes());
                    assert!(
                        decode_arrow_ipc(&patched).is_err(),
                        "подменённый bodyLength={fake} должен отклоняться"
                    );
                }
                // Подмена на значение чуть больше фактического тела.
                patched[msg_start + found..msg_start + found + 8]
                    .copy_from_slice(&(body_len + 1).to_le_bytes());
                assert!(decode_arrow_ipc(&patched).is_err());
                break;
            }
            cursor = msg_start + meta_len + body_len as usize;
        }
        assert!(record_msg_pos > 0);
    }

    #[test]
    fn ipc_rejects_non_multiple_typed_buffer_lengths_without_panic() {
        use arrow_ipc::{
            Buffer, FieldNode, MessageBuilder, MessageHeader, RecordBatchBuilder,
            finish_message_buffer,
        };

        fn with_buffer_length(ipc: &[u8], target_buf: usize, new_len: i64) -> Vec<u8> {
            let schema_meta_len = i32::from_le_bytes(ipc[4..8].try_into().unwrap()) as usize;
            let schema_body_len = arrow_ipc::root_as_message(&ipc[8..8 + schema_meta_len])
                .unwrap()
                .bodyLength() as usize;
            let rec_pos = 8 + schema_meta_len + schema_body_len;
            let rec_meta_len =
                i32::from_le_bytes(ipc[rec_pos + 4..rec_pos + 8].try_into().unwrap()) as usize;
            let msg =
                arrow_ipc::root_as_message(&ipc[rec_pos + 8..rec_pos + 8 + rec_meta_len]).unwrap();
            let rb = msg.header_as_record_batch().unwrap();
            let nodes: Vec<FieldNode> = rb.nodes().unwrap().iter().copied().collect();
            let mut buffers: Vec<Buffer> = rb.buffers().unwrap().iter().copied().collect();
            buffers[target_buf].0[8..16].copy_from_slice(&new_len.to_le_bytes());
            let body_len = msg.bodyLength();

            let mut fbb = flatbuffers::FlatBufferBuilder::new();
            let nodes_off = fbb.create_vector(&nodes);
            let bufs_off = fbb.create_vector(&buffers);
            let rb_off = {
                let mut b = RecordBatchBuilder::new(&mut fbb);
                b.add_length(rb.length());
                b.add_nodes(nodes_off);
                b.add_buffers(bufs_off);
                b.finish()
            };
            let msg_off = {
                let mut mb = MessageBuilder::new(&mut fbb);
                mb.add_version(msg.version());
                mb.add_header_type(MessageHeader::RecordBatch);
                mb.add_header(rb_off.as_union_value());
                mb.add_bodyLength(body_len);
                mb.finish()
            };
            finish_message_buffer(&mut fbb, msg_off);
            let fb = fbb.finished_data();

            let mut out = ipc[..rec_pos].to_vec();
            out.extend_from_slice(&[0xFF; 4]);
            out.extend_from_slice(&(fb.len() as u32).to_le_bytes());
            out.extend_from_slice(fb);
            out.extend_from_slice(&ipc[rec_pos + 8 + rec_meta_len..]);
            out
        }

        // Повторяет кейс фаззера: length буфера значений Int32 = 5 вместо 4 приводил
        // к панике `assertion failed: prefix.is_empty() && suffix.is_empty()` в typed_data().
        let int_batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("v", DataType::Int32, false)])),
            vec![Arc::new(arrow_array::Int32Array::from(vec![42]))],
        )
        .unwrap();
        let int_ipc = encode_arrow_ipc(&int_batch).unwrap();
        assert!(decode_arrow_ipc(&int_ipc).is_ok());
        // Буфер 0 — null-битмап, буфер 1 — значения Int32.
        assert!(decode_arrow_ipc(&with_buffer_length(&int_ipc, 1, 5)).is_err());
        // Пустой батч с непустым хвостом некратной длины также отклоняется.
        let empty_int = RecordBatch::new_empty(int_batch.schema());
        let empty_ipc = encode_arrow_ipc(&empty_int).unwrap();
        assert!(decode_arrow_ipc(&with_buffer_length(&empty_ipc, 1, 3)).is_err());

        // Смещения List<Int32>: 2 значения i32 (8 байт) — длина 6 не кратна 4.
        let list_batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new(
                "l",
                DataType::List(Arc::new(Field::new("item", DataType::Int32, true))),
                false,
            )])),
            vec![Arc::new(arrow_array::ListArray::from_iter_primitive::<
                arrow_array::types::Int32Type,
                _,
                _,
            >([Some(vec![Some(1), None])]))],
        )
        .unwrap();
        let list_ipc = encode_arrow_ipc(&list_batch).unwrap();
        assert!(decode_arrow_ipc(&list_ipc).is_ok());
        assert!(decode_arrow_ipc(&with_buffer_length(&list_ipc, 1, 6)).is_err());

        // Смещения Utf8: 2 значения i32 (8 байт) — длина 5 не кратна 4.
        let utf_ipc = sample_ipc_stream();
        assert!(decode_arrow_ipc(&utf_ipc).is_ok());
        assert!(decode_arrow_ipc(&with_buffer_length(&utf_ipc, 3, 5)).is_err());
    }

    #[test]
    fn ipc_fuzz_random_corruption_never_panics() {
        let valid = sample_ipc_stream();
        let mut state = 0x9E37_79B9_7F4A_7C15u64;
        for _ in 0..500 {
            let mut buf = valid.clone();
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            let idx = (state as usize) % buf.len();
            buf[idx] ^= (state >> 32) as u8;
            let _ = decode_arrow_ipc(&buf);
            let cut = (state as usize) % buf.len();
            let _ = decode_arrow_ipc(&buf[..cut]);
        }
    }
}
