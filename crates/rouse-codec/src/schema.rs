use std::sync::Arc;

use rouse_core::{SchemaDefinition, SchemaId};

use crate::error::CodecError;

/// Неизменяемая скомпилированная схема, готовая к валидации на горячем пути.
///
/// Реализация не обращается к сети или schema registry: вся необходимая информация
/// загружается один раз при подготовке снапшота конфигурации.
pub trait CompiledSchema: Send + Sync {
    /// Идентификатор схемы.
    fn id(&self) -> SchemaId;
    /// Проверяет одну запись в бинарном/текстовом представлении источника.
    fn validate_record(&self, record: &[u8]) -> Result<(), CodecError>;
}

/// Компилятор схем, вызываемый на этапе prepare (локальный reload или Control bundle).
pub trait SchemaCompiler: Send + Sync {
    /// Компилирует определение схемы в неизменяемый валидатор.
    fn compile(&self, definition: &SchemaDefinition)
    -> Result<Arc<dyn CompiledSchema>, CodecError>;
}

/// Компилирует схему из снапшота по её ID через переданный реестр скомпилированных схем.
pub trait SchemaRegistryCache: Send + Sync {
    /// Возвращает уже скомпилированную схему или `UnknownSchema`.
    fn get(&self, id: SchemaId) -> Result<Arc<dyn CompiledSchema>, CodecError>;
}

/// Простой неизменяемый реестр скомпилированных схем для локального режима.
#[derive(Default)]
pub struct InMemorySchemaCache {
    schemas: std::collections::HashMap<SchemaId, Arc<dyn CompiledSchema>>,
}

impl std::fmt::Debug for InMemorySchemaCache {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("InMemorySchemaCache")
            .field("ids", &self.schemas.keys().collect::<Vec<_>>())
            .finish()
    }
}

impl InMemorySchemaCache {
    /// Создаёт пустой реестр.
    pub fn new() -> Self {
        Self {
            schemas: std::collections::HashMap::new(),
        }
    }

    /// Регистрирует скомпилированную схему.
    pub fn insert(&mut self, schema: Arc<dyn CompiledSchema>) {
        self.schemas.insert(schema.id(), schema);
    }

    /// Компилирует все схемы снапшота заданным компилятором.
    pub fn from_snapshot(
        snapshot: &rouse_core::SchemaSnapshot,
        compiler: &dyn SchemaCompiler,
    ) -> Result<Self, CodecError> {
        let mut cache = Self::new();
        for definition in snapshot.schemas.values() {
            cache.insert(compiler.compile(definition)?);
        }
        Ok(cache)
    }
}

impl SchemaRegistryCache for InMemorySchemaCache {
    fn get(&self, id: SchemaId) -> Result<Arc<dyn CompiledSchema>, CodecError> {
        self.schemas
            .get(&id)
            .cloned()
            .ok_or(CodecError::UnknownSchema(id))
    }
}

#[cfg(all(feature = "arrow", feature = "schemas"))]
mod arrow_mapping {
    use arrow_array::ArrayRef;
    use arrow_schema::SchemaRef;

    use super::*;
    use crate::arrow::{ColumnBuilder, ScalarValue, arrow_schema_for};
    use crate::ch_type::ChType;

    /// Скомпилированный маппинг `source_path` -> Arrow/ClickHouse колонка.
    pub(super) struct CompiledMapping {
        pub(super) paths: Vec<Vec<String>>,
        pub(super) ch_types: Vec<ChType>,
        pub(super) arrow_schema: SchemaRef,
    }

    impl CompiledMapping {
        pub(super) fn compile(definition: &SchemaDefinition) -> Result<Self, CodecError> {
            definition
                .validate()
                .map_err(|err| CodecError::CompileSchema {
                    id: definition.id,
                    reason: err.to_string(),
                })?;
            let arrow_schema = arrow_schema_for(definition)?;
            let mut paths = Vec::with_capacity(definition.columns.len());
            let mut ch_types = Vec::with_capacity(definition.columns.len());
            for col in &definition.columns {
                let segments: Vec<String> = col
                    .source_path
                    .split('.')
                    .map(str::trim)
                    .map(str::to_owned)
                    .collect();
                if segments.iter().any(String::is_empty) {
                    return Err(CodecError::CompileSchema {
                        id: definition.id,
                        reason: format!("пустой сегмент в пути {:?}", col.source_path),
                    });
                }
                paths.push(segments);
                ch_types.push(ChType::parse(&col.ch_type)?);
            }
            Ok(Self {
                paths,
                ch_types,
                arrow_schema,
            })
        }

        pub(super) fn build_columns(
            &self,
            builders: Vec<ColumnBuilder>,
        ) -> Result<Vec<ArrayRef>, CodecError> {
            let mut columns = Vec::with_capacity(builders.len());
            for (builder, field) in builders.into_iter().zip(self.arrow_schema.fields()) {
                columns.push(builder.finish(field)?);
            }
            Ok(columns)
        }

        pub(super) fn empty_builders(&self) -> Result<Vec<ColumnBuilder>, CodecError> {
            self.ch_types.iter().map(ColumnBuilder::new).collect()
        }

        pub(super) fn push_value(
            &self,
            builders: &mut [ColumnBuilder],
            col_idx: usize,
            value: ScalarValue<'_>,
        ) -> Result<(), CodecError> {
            if let Some(builder) = builders.get_mut(col_idx) {
                builder.push(value)
            } else {
                Err(CodecError::Validation(
                    "индекс колонки вне диапазона".into(),
                ))
            }
        }
    }

    /// Извлекает значение JSON по сегментам пути.
    pub(super) fn json_scalar<'a>(
        root: &'a serde_json::Value,
        path: &[String],
    ) -> Option<&'a serde_json::Value> {
        let mut current = root;
        for seg in path {
            current = current.get(seg)?;
        }
        Some(current)
    }

    pub(super) fn json_to_scalar<'a>(
        value: Option<&'a serde_json::Value>,
    ) -> Result<ScalarValue<'a>, CodecError> {
        Ok(match value {
            None | Some(serde_json::Value::Null) => ScalarValue::Null,
            Some(serde_json::Value::Bool(b)) => ScalarValue::Bool(*b),
            Some(serde_json::Value::Number(n)) => {
                if let Some(v) = n.as_i64() {
                    ScalarValue::Signed(i128::from(v))
                } else if let Some(v) = n.as_u64() {
                    ScalarValue::Unsigned(u128::from(v))
                } else {
                    // Сохраняем исходную лексему числа (включая 38-значные Decimal),
                    // не округляя её через f64.
                    ScalarValue::NumberLexeme(n.to_string())
                }
            }
            Some(serde_json::Value::String(s)) => ScalarValue::Str(s.as_str()),
            Some(serde_json::Value::Array(items)) => ScalarValue::List(
                items
                    .iter()
                    .map(|v| json_to_scalar(Some(v)))
                    .collect::<Result<_, _>>()?,
            ),
            Some(serde_json::Value::Object(_)) => {
                return Err(CodecError::Validation(
                    "JSON-объект нельзя отобразить в скалярную колонку".into(),
                ));
            }
        })
    }
}

#[cfg(feature = "schemas")]
mod compiled {
    use std::collections::HashMap;
    use std::path::Path;

    use prost_reflect::{DescriptorPool, DynamicMessage, MessageDescriptor};

    use super::*;
    #[cfg(feature = "arrow")]
    use crate::confluent::parse_protobuf_message_indexes;
    use rouse_core::SchemaFormat;

    /// Валидатор и декодер Protobuf через скомпилированный `DescriptorPool` без сетевых вызовов.
    pub struct ProtobufCompiledSchema {
        id: SchemaId,
        pool: DescriptorPool,
        message_name: String,
        #[cfg(feature = "arrow")]
        mapping: Option<super::arrow_mapping::CompiledMapping>,
    }

    impl ProtobufCompiledSchema {
        /// Создаёт валидатор из бинарного `FileDescriptorSet`.
        pub fn new(
            id: SchemaId,
            descriptor_set: &[u8],
            message_name: String,
        ) -> Result<Self, CodecError> {
            let pool =
                DescriptorPool::decode(descriptor_set).map_err(|e| CodecError::CompileSchema {
                    id,
                    reason: e.to_string(),
                })?;
            if pool.get_message_by_name(&message_name).is_none() {
                return Err(CodecError::CompileSchema {
                    id,
                    reason: format!("сообщение {message_name:?} не найдено в дескрипторе"),
                });
            }
            Ok(Self {
                id,
                pool,
                message_name,
                #[cfg(feature = "arrow")]
                mapping: None,
            })
        }

        /// Создаёт валидатор и декодер в Arrow `RecordBatch` из определения схемы.
        ///
        /// В `definition` передаётся бинарный `FileDescriptorSet`, а в `subject` — полное имя сообщения.
        pub fn from_definition(
            definition: &SchemaDefinition,
            descriptor_set: &[u8],
        ) -> Result<Self, CodecError> {
            Self::from_definition_and_message(definition, descriptor_set, &definition.subject)
        }

        /// Создаёт декодер из определения схемы с явным полным именем Protobuf-сообщения.
        ///
        /// В отличие от [`Self::from_definition`], имя сообщения задаётся отдельно от
        /// `definition.subject` (который в Schema Registry является именем subject).
        pub fn from_definition_and_message(
            definition: &SchemaDefinition,
            descriptor_set: &[u8],
            message_name: &str,
        ) -> Result<Self, CodecError> {
            let schema = Self::new(definition.id, descriptor_set, message_name.to_owned())?;
            #[cfg(feature = "arrow")]
            let schema = Self {
                mapping: Some(super::arrow_mapping::CompiledMapping::compile(definition)?),
                ..schema
            };
            #[cfg(not(feature = "arrow"))]
            let _ = definition;
            Ok(schema)
        }

        /// Создаёт декодер из скомпилированного `FileDescriptorSet` по Confluent-индексам
        /// (для unframed payload `indexes = None` выбирает первое top-level сообщение корневого файла).
        /// Возвращает декодер и полное имя выбранного сообщения.
        pub fn from_confluent_file_set(
            definition: &SchemaDefinition,
            file_set: prost_types::FileDescriptorSet,
            indexes: Option<&[u32]>,
        ) -> Result<(Self, String), CodecError> {
            let pool = DescriptorPool::from_file_descriptor_set(file_set).map_err(|e| {
                CodecError::CompileSchema {
                    id: definition.id,
                    reason: e.to_string(),
                }
            })?;
            let root_file = pool
                .files()
                .find(|f| f.name() == "rouse_root.proto")
                .or_else(|| pool.files().next())
                .ok_or_else(|| CodecError::CompileSchema {
                    id: definition.id,
                    reason: "пустой набор дескрипторов Protobuf".into(),
                })?;
            let descriptor = if let Some(indexes) = indexes {
                let (first, rest) = indexes.split_first().ok_or_else(|| {
                    CodecError::Decode("пустой путь индексов сообщения Protobuf".into())
                })?;
                let mut current = root_file.messages().nth(*first as usize).ok_or_else(|| {
                    CodecError::Decode(format!("индекс top-level сообщения {first} вне диапазона"))
                })?;
                for &idx in rest {
                    let next = current.child_messages().nth(idx as usize).ok_or_else(|| {
                        CodecError::Decode(format!(
                            "индекс вложенного сообщения {idx} вне диапазона"
                        ))
                    })?;
                    current = next;
                }
                current
            } else {
                root_file
                    .messages()
                    .next()
                    .ok_or_else(|| CodecError::CompileSchema {
                        id: definition.id,
                        reason: "в корневом .proto файле нет сообщений".into(),
                    })?
            };
            let name = descriptor.full_name().to_owned();
            Self::from_pool_and_message(definition, pool, &name).map(|decoder| (decoder, name))
        }

        /// Создаёт декодер из уже скомпилированного `FileDescriptorSet` и явного имени сообщения.
        pub fn from_file_descriptor_set(
            definition: &SchemaDefinition,
            file_set: prost_types::FileDescriptorSet,
            message_name: &str,
        ) -> Result<Self, CodecError> {
            let pool = DescriptorPool::from_file_descriptor_set(file_set).map_err(|e| {
                CodecError::CompileSchema {
                    id: definition.id,
                    reason: e.to_string(),
                }
            })?;
            Self::from_pool_and_message(definition, pool, message_name)
        }

        fn from_pool_and_message(
            definition: &SchemaDefinition,
            pool: DescriptorPool,
            message_name: &str,
        ) -> Result<Self, CodecError> {
            if pool.get_message_by_name(message_name).is_none() {
                return Err(CodecError::CompileSchema {
                    id: definition.id,
                    reason: format!("сообщение {message_name:?} не найдено в дескрипторе"),
                });
            }
            Ok(Self {
                id: definition.id,
                pool,
                message_name: message_name.to_owned(),
                #[cfg(feature = "arrow")]
                mapping: Some(super::arrow_mapping::CompiledMapping::compile(definition)?),
            })
        }

        /// Разрешает Confluent-путь индексов сообщения относительно файла корневого сообщения.
        ///
        /// `[0]` выбирает первое top-level сообщение файла, `[0, 1]` — второе вложенное
        /// сообщение в порядке объявления в `.proto`.
        pub fn message_by_indexes(&self, indexes: &[u32]) -> Result<MessageDescriptor, CodecError> {
            let Some((first, rest)) = indexes.split_first() else {
                return Err(CodecError::Decode(
                    "пустой путь индексов сообщения Protobuf".into(),
                ));
            };
            let root_msg = self
                .pool
                .get_message_by_name(&self.message_name)
                .ok_or(CodecError::UnknownSchema(self.id))?;
            let file = root_msg.parent_file();
            let mut current = file.messages().nth(*first as usize).ok_or_else(|| {
                CodecError::Decode(format!("индекс top-level сообщения {first} вне диапазона"))
            })?;
            for &idx in rest {
                let next = current.child_messages().nth(idx as usize).ok_or_else(|| {
                    CodecError::Decode(format!("индекс вложенного сообщения {idx} вне диапазона"))
                })?;
                current = next;
            }
            Ok(current)
        }

        /// Возвращает пул дескрипторов для декодирования в колоночный батч.
        pub fn pool(&self) -> &DescriptorPool {
            &self.pool
        }

        /// Возвращает полное имя корневого сообщения.
        pub fn message_name(&self) -> &str {
            &self.message_name
        }

        /// Декодирует одно сообщение Protobuf в Arrow `RecordBatch` (одна строка).
        #[cfg(feature = "arrow")]
        pub fn decode_arrow(&self, payload: &[u8]) -> Result<arrow_array::RecordBatch, CodecError> {
            let descriptor = self
                .pool
                .get_message_by_name(&self.message_name)
                .ok_or(CodecError::UnknownSchema(self.id))?;
            self.decode_messages_arrow(descriptor, std::slice::from_ref(&payload))
        }

        /// Декодирует поток сообщений, разделённых varint-префиксом длины (Confluent/protobuf-delimited).
        #[cfg(feature = "arrow")]
        pub fn decode_delimited_arrow(
            &self,
            mut payload: &[u8],
        ) -> Result<arrow_array::RecordBatch, CodecError> {
            let mut frames = Vec::new();
            while !payload.is_empty() {
                let (len, used) = read_varint(payload)?;
                payload = &payload[used..];
                let len = usize::try_from(len).map_err(|_| {
                    CodecError::Decode("размер protobuf-кадра превысил usize".into())
                })?;
                let frame = payload.get(..len).ok_or_else(|| {
                    CodecError::Decode("усечённый protobuf-кадр в delimited-потоке".into())
                })?;
                frames.push(frame);
                payload = &payload[len..];
            }
            let descriptor = self
                .pool
                .get_message_by_name(&self.message_name)
                .ok_or(CodecError::UnknownSchema(self.id))?;
            self.decode_messages_arrow(descriptor, &frames)
        }

        /// Декодирует Confluent Protobuf value (после 5-байтового заголовка): индексы сообщения
        /// и одно тело сообщения. Возвращает батч и полное имя выбранного сообщения.
        #[cfg(feature = "arrow")]
        pub fn decode_confluent_remainder_arrow(
            &self,
            remainder: &[u8],
        ) -> Result<(arrow_array::RecordBatch, String), CodecError> {
            let (indexes, frame) = parse_protobuf_message_indexes(remainder)
                .map_err(|e| CodecError::Decode(e.to_string()))?;
            let descriptor = self.message_by_indexes(&indexes)?;
            let batch = self.decode_messages_arrow(descriptor.clone(), &[frame])?;
            Ok((batch, descriptor.full_name().to_owned()))
        }

        #[cfg(feature = "arrow")]
        fn decode_messages_arrow(
            &self,
            descriptor: MessageDescriptor,
            frames: &[&[u8]],
        ) -> Result<arrow_array::RecordBatch, CodecError> {
            let mapping = self.mapping.as_ref().ok_or_else(|| CodecError::CompileSchema {
                id: self.id,
                reason: "маппинг колонок не задан (используйте ProtobufCompiledSchema::from_definition)".into(),
            })?;
            let mut builders = mapping.empty_builders()?;
            for frame in frames {
                let msg = DynamicMessage::decode(descriptor.clone(), *frame)
                    .map_err(|e| CodecError::Decode(format!("protobuf: {e}")))?;
                for (idx, path) in mapping.paths.iter().enumerate() {
                    let value = extract_proto(&msg, path)?;
                    mapping.push_value(&mut builders, idx, value)?;
                }
            }
            let columns = mapping.build_columns(builders)?;
            arrow_array::RecordBatch::try_new(mapping.arrow_schema.clone(), columns)
                .map_err(|e| CodecError::Validation(e.to_string()))
        }
    }

    #[cfg(feature = "arrow")]
    fn read_varint(mut buf: &[u8]) -> Result<(u64, usize), CodecError> {
        let mut result = 0u64;
        for (shift, i) in (0..64).step_by(7).zip(0..10) {
            let byte = *buf
                .first()
                .ok_or_else(|| CodecError::Decode("неожиданный конец varint".into()))?;
            buf = &buf[1..];
            if shift == 63 && byte > 1 {
                return Err(CodecError::Decode("переполнение varint".into()));
            }
            result |= u64::from(byte & 0x7F) << shift;
            if byte & 0x80 == 0 {
                return Ok((result, i + 1));
            }
        }
        Err(CodecError::Decode("слишком длинный varint".into()))
    }

    #[cfg(feature = "arrow")]
    fn extract_proto<'m>(
        msg: &'m DynamicMessage,
        path: &[String],
    ) -> Result<crate::arrow::ScalarValue<'m>, CodecError> {
        use prost_reflect::{ReflectMessage, Value as ProtoValue};

        use crate::arrow::ScalarValue;

        let mut current = msg;
        for (idx, seg) in path.iter().enumerate() {
            let field = current.descriptor().get_field_by_name(seg).ok_or_else(|| {
                CodecError::Validation(format!("поле Protobuf {seg:?} не найдено"))
            })?;
            let is_leaf = idx + 1 == path.len();
            if field.supports_presence() && !current.has_field(&field) {
                return Ok(ScalarValue::Null);
            }
            let cow = current.get_field(&field);
            if field.is_map() {
                return Err(CodecError::Validation(
                    "поля map не поддерживаются в маппинге колонок".into(),
                ));
            }
            match cow {
                std::borrow::Cow::Borrowed(value) => {
                    if is_leaf {
                        if let ProtoValue::List(items) = value {
                            let mut out = Vec::with_capacity(items.len());
                            for item in items {
                                out.push(proto_leaf_to_scalar(item)?);
                            }
                            return Ok(ScalarValue::List(out));
                        }
                        return proto_leaf_to_scalar(value);
                    }
                    match value {
                        ProtoValue::Message(sub) => current = sub,
                        _ => {
                            return Err(CodecError::Validation(format!(
                                "промежуточное поле {seg:?} не является сообщением"
                            )));
                        }
                    }
                }
                std::borrow::Cow::Owned(value) => {
                    if is_leaf {
                        return proto_owned_to_scalar(value);
                    }
                    return Err(CodecError::Validation(format!(
                        "промежуточное сообщение {seg:?} не задано"
                    )));
                }
            }
        }
        Ok(ScalarValue::Null)
    }

    #[cfg(feature = "arrow")]
    fn proto_owned_to_scalar(
        value: prost_reflect::Value,
    ) -> Result<crate::arrow::ScalarValue<'static>, CodecError> {
        use prost_reflect::Value as ProtoValue;

        use crate::arrow::ScalarValue;
        Ok(match value {
            ProtoValue::Bool(b) => ScalarValue::Bool(b),
            ProtoValue::I32(v) => ScalarValue::Signed(i128::from(v)),
            ProtoValue::I64(v) => ScalarValue::Signed(i128::from(v)),
            ProtoValue::U32(v) => ScalarValue::Unsigned(u128::from(v)),
            ProtoValue::U64(v) => ScalarValue::Unsigned(u128::from(v)),
            ProtoValue::F32(v) => ScalarValue::Float(f64::from(v)),
            ProtoValue::F64(v) => ScalarValue::Float(v),
            ProtoValue::String(s) => ScalarValue::OwnedStr(s),
            ProtoValue::EnumNumber(n) => ScalarValue::Signed(i128::from(n)),
            ProtoValue::List(items) => {
                let mut out = Vec::with_capacity(items.len());
                for item in items {
                    out.push(proto_owned_to_scalar(item)?);
                }
                ScalarValue::List(out)
            }
            other => {
                return Err(CodecError::Validation(format!(
                    "неподдерживаемое значение поля по умолчанию: {other:?}"
                )));
            }
        })
    }

    #[cfg(feature = "arrow")]
    fn proto_leaf_to_scalar(
        value: &prost_reflect::Value,
    ) -> Result<crate::arrow::ScalarValue<'_>, CodecError> {
        use prost_reflect::Value as ProtoValue;

        use crate::arrow::ScalarValue;
        Ok(match value {
            ProtoValue::Bool(b) => ScalarValue::Bool(*b),
            ProtoValue::I32(v) => ScalarValue::Signed(i128::from(*v)),
            ProtoValue::I64(v) => ScalarValue::Signed(i128::from(*v)),
            ProtoValue::U32(v) => ScalarValue::Unsigned(u128::from(*v)),
            ProtoValue::U64(v) => ScalarValue::Unsigned(u128::from(*v)),
            ProtoValue::F32(v) => ScalarValue::Float(f64::from(*v)),
            ProtoValue::F64(v) => ScalarValue::Float(*v),
            ProtoValue::String(s) => ScalarValue::Str(s.as_str()),
            ProtoValue::Bytes(b) => ScalarValue::Bytes(b.as_ref()),
            ProtoValue::EnumNumber(n) => ScalarValue::Signed(i128::from(*n)),
            ProtoValue::Message(_) | ProtoValue::List(_) | ProtoValue::Map(_) => {
                return Err(CodecError::Validation(
                    "вложенное сообщение/список/карта в скалярной колонке".into(),
                ));
            }
        })
    }

    impl CompiledSchema for ProtobufCompiledSchema {
        fn id(&self) -> SchemaId {
            self.id
        }

        fn validate_record(&self, record: &[u8]) -> Result<(), CodecError> {
            let descriptor = self
                .pool
                .get_message_by_name(&self.message_name)
                .ok_or(CodecError::UnknownSchema(self.id))?;
            DynamicMessage::decode(descriptor, record)
                .map(|_| ())
                .map_err(|e| CodecError::Validation(e.to_string()))
        }
    }

    /// Компилятор JSON Schema, Protobuf и Avro для локального загрузчика конфигурации.
    #[derive(Debug, Default)]
    pub struct RegistrySchemaCompiler;

    /// Скомпилированная JSON Schema.
    pub struct JsonCompiledSchema {
        id: SchemaId,
        validator: jsonschema::Validator,
        #[cfg(feature = "arrow")]
        mapping: super::arrow_mapping::CompiledMapping,
    }

    impl JsonCompiledSchema {
        /// Компилирует JSON Schema и маппинг колонок из определения.
        pub fn from_definition(definition: &SchemaDefinition) -> Result<Self, CodecError> {
            let schema: serde_json::Value =
                serde_json::from_str(&definition.definition).map_err(|e| {
                    CodecError::CompileSchema {
                        id: definition.id,
                        reason: e.to_string(),
                    }
                })?;
            let validator =
                jsonschema::validator_for(&schema).map_err(|e| CodecError::CompileSchema {
                    id: definition.id,
                    reason: e.to_string(),
                })?;
            #[cfg(feature = "arrow")]
            let mapping = super::arrow_mapping::CompiledMapping::compile(definition)?;
            Ok(Self {
                id: definition.id,
                validator,
                #[cfg(feature = "arrow")]
                mapping,
            })
        }

        /// Декодирует NDJSON (по одному JSON-объекту на строку), единичный JSON-объект или JSON-массив
        /// с валидацией каждой записи по скомпилированной схеме.
        #[cfg(feature = "arrow")]
        pub fn decode_arrow(&self, payload: &[u8]) -> Result<arrow_array::RecordBatch, CodecError> {
            use super::arrow_mapping::{json_scalar, json_to_scalar};

            let rows = parse_json_payload(payload)?;
            let mut builders = self.mapping.empty_builders()?;
            for (row_idx, row) in rows.iter().enumerate() {
                if !row.is_object() {
                    return Err(CodecError::Validation(format!(
                        "запись {}: ожидался JSON-объект",
                        row_idx + 1
                    )));
                }
                self.validator
                    .validate(row)
                    .map_err(|e| CodecError::Validation(format!("запись {}: {e}", row_idx + 1)))?;
                for (idx, path) in self.mapping.paths.iter().enumerate() {
                    let value = json_to_scalar(json_scalar(row, path))?;
                    self.mapping.push_value(&mut builders, idx, value)?;
                }
            }
            let columns = self.mapping.build_columns(builders)?;
            arrow_array::RecordBatch::try_new(self.mapping.arrow_schema.clone(), columns)
                .map_err(|e| CodecError::Validation(e.to_string()))
        }

        /// Декодирует JSON с учётом производного маппинга `definition` и опционального
        /// клиентского списка колонок `client_columns` (в клиентском порядке).
        ///
        /// - Именованные объекты при `Some(client_columns)` обязаны содержать `source_path`
        ///   каждой колонки (`missing_column` в [`CodecError::Decode`], маппится в HTTP 400);
        ///   перестановка ключей допустима, лишние поля JSON игнорируются.
        /// - Позиционные JSON-массивы (строка-массив или массив массивов) требуют `Some(client_columns)`
        ///   (`columns_required`) и длины ровно `client_columns.len()` (`columns_mismatch`);
        ///   значение позиции `i` сопоставляется колонке `client_columns[i]` независимо от порядка
        ///   `definition.columns` (порядок полей результата задаёт `definition.columns`).
        /// - Ошибки валидации JSON Schema и приведения значений к `ch_type` возвращаются как
        ///   [`CodecError::Validation`] (для `schema_validation_failed` / HTTP 422).
        #[cfg(feature = "arrow")]
        pub fn decode_arrow_with_columns(
            &self,
            definition: &SchemaDefinition,
            client_columns: Option<&[String]>,
            payload: &[u8],
        ) -> Result<arrow_array::RecordBatch, CodecError> {
            use super::arrow_mapping::{CompiledMapping, json_scalar, json_to_scalar};

            if definition.columns.is_empty() {
                return Err(CodecError::CompileSchema {
                    id: self.id,
                    reason: "маппинг колонок пуст".into(),
                });
            }
            let mapping = CompiledMapping::compile(definition)?;
            let nullable_flags: Vec<bool> = definition
                .columns
                .iter()
                .zip(mapping.ch_types.iter())
                .map(|(col, ty)| col.nullable || ty.is_nullable())
                .collect();
            let pos_to_col: Option<Vec<usize>> = match client_columns {
                Some(cols) => {
                    if cols.is_empty() || cols.len() != definition.columns.len() {
                        return Err(CodecError::Decode(
                            "columns_mismatch: длина client_columns не совпадает с ordered_def"
                                .to_owned(),
                        ));
                    }
                    let mut order = Vec::with_capacity(cols.len());
                    for name in cols {
                        let idx = definition
                            .columns
                            .iter()
                            .position(|c| &c.ch_column == name)
                            .ok_or_else(|| {
                                CodecError::Decode(format!(
                                    "unknown_column: колонка {name:?} не найдена в маппинге"
                                ))
                            })?;
                        order.push(idx);
                    }
                    Some(order)
                }
                None => None,
            };

            let rows = parse_json_payload(payload)?;
            let mut builders = mapping.empty_builders()?;
            for (row_idx, row) in rows.iter().enumerate() {
                if let Some(arr) = row.as_array() {
                    let order = pos_to_col.as_ref().ok_or_else(|| {
                        CodecError::Decode(format!(
                            "columns_required: позиционный JSON-массив (строка {}) требует явного списка колонок",
                            row_idx + 1
                        ))
                    })?;
                    if arr.len() != order.len() {
                        return Err(CodecError::Decode(format!(
                            "columns_mismatch: строка {} содержит {} полей, ожидалось {}",
                            row_idx + 1,
                            arr.len(),
                            order.len()
                        )));
                    }
                    for (pos, &col_idx) in order.iter().enumerate() {
                        let value = &arr[pos];
                        if value.is_null() && !nullable_flags[col_idx] {
                            return Err(CodecError::Decode(format!(
                                "null_value: NULL в не-nullable колонке {:?} (строка {})",
                                definition.columns[col_idx].ch_column,
                                row_idx + 1
                            )));
                        }
                        let scalar = json_to_scalar(Some(value))?;
                        mapping
                            .push_value(&mut builders, col_idx, scalar)
                            .map_err(|err| {
                                CodecError::Validation(format!(
                                    "schema_validation_failed: строка {} колонка {:?}: {err}",
                                    row_idx + 1,
                                    definition.columns[col_idx].ch_column
                                ))
                            })?;
                    }
                } else if row.is_object() {
                    self.validator.validate(row).map_err(|e| {
                        CodecError::Validation(format!(
                            "schema_validation_failed: запись {}: {e}",
                            row_idx + 1
                        ))
                    })?;
                    for (idx, path) in mapping.paths.iter().enumerate() {
                        let found = json_scalar(row, path);
                        if client_columns.is_some() && found.is_none() {
                            return Err(CodecError::Decode(format!(
                                "missing_column: ключ {:?} (колонка {:?}) отсутствует в записи {}",
                                definition.columns[idx].source_path,
                                definition.columns[idx].ch_column,
                                row_idx + 1
                            )));
                        }
                        if let Some(v) = found
                            && v.is_null()
                            && !nullable_flags[idx]
                        {
                            return Err(CodecError::Decode(format!(
                                "null_value: явный NULL для не-nullable колонки {:?} (строка {})",
                                definition.columns[idx].ch_column,
                                row_idx + 1
                            )));
                        }
                        let scalar = json_to_scalar(found)?;
                        mapping
                            .push_value(&mut builders, idx, scalar)
                            .map_err(|err| {
                                CodecError::Validation(format!(
                                    "schema_validation_failed: строка {} колонка {:?}: {err}",
                                    row_idx + 1,
                                    definition.columns[idx].ch_column
                                ))
                            })?;
                    }
                } else {
                    return Err(CodecError::Decode(format!(
                        "decode_error: запись {} должна быть JSON-объектом или JSON-массивом",
                        row_idx + 1
                    )));
                }
            }
            let columns = mapping.build_columns(builders)?;
            arrow_array::RecordBatch::try_new(mapping.arrow_schema.clone(), columns)
                .map_err(|e| CodecError::Validation(e.to_string()))
        }
    }

    #[cfg(feature = "arrow")]
    fn parse_json_payload(payload: &[u8]) -> Result<Vec<serde_json::Value>, CodecError> {
        let text = std::str::from_utf8(payload)
            .map_err(|e| CodecError::Decode(format!("JSON не является UTF-8: {e}")))?;
        let trimmed = text.trim_start();
        if trimmed.starts_with('[') {
            return serde_json::from_str::<Vec<serde_json::Value>>(trimmed)
                .map_err(|e| CodecError::Decode(format!("JSON-массив: {e}")));
        }
        let mut rows = Vec::new();
        for (idx, line) in text.lines().enumerate() {
            let line = line.trim();
            if line.is_empty() {
                continue;
            }
            let value: serde_json::Value = serde_json::from_str(line)
                .map_err(|e| CodecError::Decode(format!("строка {}: {e}", idx + 1)))?;
            rows.push(value);
        }
        Ok(rows)
    }

    impl CompiledSchema for JsonCompiledSchema {
        fn id(&self) -> SchemaId {
            self.id
        }

        fn validate_record(&self, record: &[u8]) -> Result<(), CodecError> {
            let value: serde_json::Value =
                serde_json::from_slice(record).map_err(|e| CodecError::Decode(e.to_string()))?;
            self.validator
                .validate(&value)
                .map_err(|e| CodecError::Validation(e.to_string()))
        }
    }

    /// Валидатор и декодер Apache Avro (container file) по скомпилированной схеме.
    pub struct AvroCompiledSchema {
        id: SchemaId,
        schema: apache_avro::Schema,
        #[cfg(feature = "arrow")]
        mapping: Option<super::arrow_mapping::CompiledMapping>,
    }

    impl AvroCompiledSchema {
        /// Компилирует Avro-схему из JSON-определения.
        pub fn new(id: SchemaId, schema_json: &str) -> Result<Self, CodecError> {
            let schema = apache_avro::Schema::parse_str(schema_json).map_err(|e| {
                CodecError::CompileSchema {
                    id,
                    reason: e.to_string(),
                }
            })?;
            Ok(Self {
                id,
                schema,
                #[cfg(feature = "arrow")]
                mapping: None,
            })
        }

        /// Компилирует Avro-схему и маппинг колонок из определения.
        pub fn from_definition(definition: &SchemaDefinition) -> Result<Self, CodecError> {
            let compiled = Self::new(definition.id, &definition.definition)?;
            #[cfg(feature = "arrow")]
            let compiled = Self {
                mapping: Some(super::arrow_mapping::CompiledMapping::compile(definition)?),
                ..compiled
            };
            #[cfg(not(feature = "arrow"))]
            let _ = definition;
            Ok(compiled)
        }

        /// Декодирует Avro container file в Arrow `RecordBatch`.
        #[cfg(feature = "arrow")]
        pub fn decode_arrow(&self, payload: &[u8]) -> Result<arrow_array::RecordBatch, CodecError> {
            let mapping = self
                .mapping
                .as_ref()
                .ok_or_else(|| CodecError::CompileSchema {
                    id: self.id,
                    reason:
                        "маппинг колонок не задан (используйте AvroCompiledSchema::from_definition)"
                            .into(),
                })?;
            let reader = apache_avro::Reader::builder(std::io::Cursor::new(payload))
                .reader_schema(&self.schema)
                .build()
                .map_err(|e| CodecError::Decode(format!("avro reader: {e}")))?;
            let mut builders = mapping.empty_builders()?;
            for record in reader {
                let value = record.map_err(|e| CodecError::Decode(format!("avro запись: {e}")))?;
                for (idx, path) in mapping.paths.iter().enumerate() {
                    let extracted = avro_lookup(&value, path);
                    let scalar = avro_to_scalar(extracted);
                    mapping.push_value(&mut builders, idx, scalar)?;
                }
            }
            let columns = mapping.build_columns(builders)?;
            arrow_array::RecordBatch::try_new(mapping.arrow_schema.clone(), columns)
                .map_err(|e| CodecError::Validation(e.to_string()))
        }

        /// Декодирует одиночный бинарный Avro datum (после 5-байтового Confluent-заголовка)
        /// в Arrow `RecordBatch` из одной строки. Лишние байты после datum отклоняются.
        #[cfg(feature = "arrow")]
        pub fn decode_datum_arrow(
            &self,
            payload: &[u8],
        ) -> Result<arrow_array::RecordBatch, CodecError> {
            let mapping = self
                .mapping
                .as_ref()
                .ok_or_else(|| CodecError::CompileSchema {
                    id: self.id,
                    reason:
                        "маппинг колонок не задан (используйте AvroCompiledSchema::from_definition)"
                            .into(),
                })?;
            let mut cursor = std::io::Cursor::new(payload);
            let datum_reader =
                apache_avro::reader::datum::GenericDatumReader::builder(&self.schema)
                    .reader_schema(&self.schema)
                    .build()
                    .map_err(|e| CodecError::Decode(format!("avro datum reader: {e}")))?;
            let value = datum_reader
                .read_value(&mut cursor)
                .map_err(|e| CodecError::Decode(format!("avro datum: {e}")))?;
            let consumed = cursor.position() as usize;
            if consumed != payload.len() {
                return Err(CodecError::TrailingBytes {
                    trailing: payload.len() - consumed,
                });
            }
            let mut builders = mapping.empty_builders()?;
            for (idx, path) in mapping.paths.iter().enumerate() {
                let extracted = avro_lookup(&value, path);
                let scalar = avro_to_scalar(extracted);
                mapping.push_value(&mut builders, idx, scalar)?;
            }
            let columns = mapping.build_columns(builders)?;
            arrow_array::RecordBatch::try_new(mapping.arrow_schema.clone(), columns)
                .map_err(|e| CodecError::Validation(e.to_string()))
        }
    }

    /// Компилирует текстовый `.proto` и его импорты из Schema Registry в `FileDescriptorSet`
    /// через `protox` без чтения include-путей с диска.
    ///
    /// `references` содержит пары `(import_name, source)`; well-known типы `google/protobuf/*`
    /// разрешаются через `GoogleFileResolver`.
    pub fn compile_registry_proto(
        id: SchemaId,
        root_source: &str,
        references: &[(String, String)],
    ) -> Result<prost_types::FileDescriptorSet, CodecError> {
        const ROOT_FILE_NAME: &str = "rouse_root.proto";
        let mut files = HashMap::with_capacity(references.len() + 1);
        for (name, source) in references {
            if name.is_empty()
                || name.starts_with('/')
                || name.contains('\\')
                || Path::new(name)
                    .components()
                    .any(|c| matches!(c, std::path::Component::ParentDir))
            {
                return Err(CodecError::CompileSchema {
                    id,
                    reason: format!("некорректное имя импорта Protobuf {name:?}"),
                });
            }
            if name == ROOT_FILE_NAME || files.insert(name.clone(), source.clone()).is_some() {
                return Err(CodecError::CompileSchema {
                    id,
                    reason: format!("дубликат или зарезервированное имя импорта {name:?}"),
                });
            }
        }
        files.insert(ROOT_FILE_NAME.to_owned(), root_source.to_owned());

        let mut chain = protox::file::ChainFileResolver::new();
        chain.add(InMemoryProtoResolver { files });
        chain.add(protox::file::GoogleFileResolver::new());
        let mut compiler = protox::Compiler::with_file_resolver(chain);
        compiler.include_imports(true).include_source_info(false);
        compiler
            .open_file(ROOT_FILE_NAME)
            .map_err(|e| CodecError::CompileSchema {
                id,
                reason: e.to_string(),
            })?;
        Ok(compiler.file_descriptor_set())
    }

    /// Определяет полное имя сообщения в корневом `.proto` по Confluent-индексам
    /// (или первое top-level сообщение при `indexes = None`).
    pub fn resolve_registry_message_name(
        root_source: &str,
        references: &[(String, String)],
        indexes: Option<&[u32]>,
    ) -> Result<String, CodecError> {
        let file_set = compile_registry_proto(SchemaId(0), root_source, references)?;
        let pool = DescriptorPool::from_file_descriptor_set(file_set).map_err(|e| {
            CodecError::CompileSchema {
                id: SchemaId(0),
                reason: e.to_string(),
            }
        })?;
        let root_file = pool
            .files()
            .find(|f| f.name() == "rouse_root.proto")
            .or_else(|| pool.files().next())
            .ok_or_else(|| CodecError::CompileSchema {
                id: SchemaId(0),
                reason: "пустой набор дескрипторов Protobuf".into(),
            })?;
        let descriptor = if let Some(indexes) = indexes {
            let (first, rest) = indexes.split_first().ok_or_else(|| {
                CodecError::Decode("пустой путь индексов сообщения Protobuf".into())
            })?;
            let mut current = root_file.messages().nth(*first as usize).ok_or_else(|| {
                CodecError::Decode(format!("индекс top-level сообщения {first} вне диапазона"))
            })?;
            for &idx in rest {
                let next = current.child_messages().nth(idx as usize).ok_or_else(|| {
                    CodecError::Decode(format!("индекс вложенного сообщения {idx} вне диапазона"))
                })?;
                current = next;
            }
            current
        } else {
            root_file
                .messages()
                .next()
                .ok_or_else(|| CodecError::CompileSchema {
                    id: SchemaId(0),
                    reason: "в корневом .proto файле нет сообщений".into(),
                })?
        };
        Ok(descriptor.full_name().to_owned())
    }

    struct InMemoryProtoResolver {
        files: HashMap<String, String>,
    }

    impl protox::file::FileResolver for InMemoryProtoResolver {
        fn resolve_path(&self, path: &Path) -> Option<String> {
            path.file_name()
                .filter(|name| *name == "rouse_root.proto")
                .map(|_| "rouse_root.proto".to_owned())
        }

        fn open_file(&self, name: &str) -> Result<protox::file::File, protox::Error> {
            match self.files.get(name) {
                Some(source) => protox::file::File::from_source(name, source),
                None => Err(protox::Error::file_not_found(name)),
            }
        }
    }

    #[cfg(feature = "arrow")]
    fn avro_lookup<'a>(
        root: &'a apache_avro::types::Value,
        path: &[String],
    ) -> Option<&'a apache_avro::types::Value> {
        let mut current = root;
        for seg in path {
            while let apache_avro::types::Value::Union(_, inner) = current {
                current = inner.as_ref();
            }
            let apache_avro::types::Value::Record(fields) = current else {
                return None;
            };
            current = &fields.iter().find(|(name, _)| name == seg)?.1;
        }
        while let apache_avro::types::Value::Union(_, inner) = current {
            current = inner.as_ref();
        }
        Some(current)
    }

    #[cfg(feature = "arrow")]
    fn avro_to_scalar(value: Option<&apache_avro::types::Value>) -> crate::arrow::ScalarValue<'_> {
        use apache_avro::types::Value as AvroValue;

        use crate::arrow::ScalarValue;
        match value {
            None | Some(AvroValue::Null) => ScalarValue::Null,
            Some(AvroValue::Union(_, inner)) => avro_to_scalar(Some(inner.as_ref())),
            Some(AvroValue::Boolean(b)) => ScalarValue::Bool(*b),
            Some(AvroValue::Int(v)) => ScalarValue::Signed(i128::from(*v)),
            Some(AvroValue::Long(v)) => ScalarValue::Signed(i128::from(*v)),
            Some(AvroValue::Float(v)) => ScalarValue::Float(f64::from(*v)),
            Some(AvroValue::Double(v)) => ScalarValue::Float(*v),
            Some(AvroValue::Bytes(b)) => ScalarValue::Bytes(b.as_slice()),
            Some(AvroValue::Fixed(_, b)) => ScalarValue::Bytes(b.as_slice()),
            Some(AvroValue::String(s)) => ScalarValue::Str(s.as_str()),
            Some(AvroValue::Enum(_, symbol)) => ScalarValue::Str(symbol.as_str()),
            Some(AvroValue::Date(days)) => ScalarValue::DateDays(*days),
            Some(AvroValue::TimestampMillis(ms)) => {
                ScalarValue::EpochNanos(i128::from(*ms) * 1_000_000)
            }
            Some(AvroValue::TimestampMicros(us)) => {
                ScalarValue::EpochNanos(i128::from(*us) * 1_000)
            }
            Some(AvroValue::TimestampNanos(ns)) => ScalarValue::EpochNanos(i128::from(*ns)),
            Some(AvroValue::LocalTimestampMillis(ms)) => {
                ScalarValue::EpochNanos(i128::from(*ms) * 1_000_000)
            }
            Some(AvroValue::LocalTimestampMicros(us)) => {
                ScalarValue::EpochNanos(i128::from(*us) * 1_000)
            }
            Some(AvroValue::LocalTimestampNanos(ns)) => ScalarValue::EpochNanos(i128::from(*ns)),
            Some(AvroValue::BigDecimal(bd)) => ScalarValue::OwnedStr(bd.to_plain_string()),
            Some(AvroValue::Decimal(dec)) => {
                match Vec::<u8>::try_from(dec)
                    .ok()
                    .and_then(|bytes| big_endian_twos_complement(&bytes))
                {
                    Some(v) => ScalarValue::Decimal(v),
                    None => ScalarValue::OwnedStr("overflow".to_owned()),
                }
            }
            Some(AvroValue::Array(items)) => {
                ScalarValue::List(items.iter().map(|v| avro_to_scalar(Some(v))).collect())
            }
            Some(AvroValue::TimeMillis(ms)) => ScalarValue::Signed(i128::from(*ms)),
            Some(AvroValue::TimeMicros(us)) => ScalarValue::Signed(i128::from(*us)),
            Some(AvroValue::Record(_))
            | Some(AvroValue::Map(_))
            | Some(AvroValue::Duration(_))
            | Some(AvroValue::Uuid(_)) => ScalarValue::Null,
        }
    }

    #[cfg(feature = "arrow")]
    fn big_endian_twos_complement(bytes: &[u8]) -> Option<i128> {
        if bytes.len() > 16 {
            return None;
        }
        let mut buf = if bytes.first().is_some_and(|b| b & 0x80 != 0) {
            [0xFFu8; 16]
        } else {
            [0u8; 16]
        };
        buf[16 - bytes.len()..].copy_from_slice(bytes);
        Some(i128::from_be_bytes(buf))
    }

    impl CompiledSchema for AvroCompiledSchema {
        fn id(&self) -> SchemaId {
            self.id
        }

        fn validate_record(&self, record: &[u8]) -> Result<(), CodecError> {
            let mut reader = apache_avro::Reader::builder(std::io::Cursor::new(record))
                .reader_schema(&self.schema)
                .build()
                .map_err(|e| CodecError::Decode(e.to_string()))?;
            match reader.next() {
                Some(Ok(_)) => Ok(()),
                Some(Err(e)) => Err(CodecError::Validation(e.to_string())),
                None => Err(CodecError::Validation("пустой Avro-контейнер".into())),
            }
        }
    }

    impl SchemaCompiler for RegistrySchemaCompiler {
        fn compile(
            &self,
            definition: &SchemaDefinition,
        ) -> Result<Arc<dyn CompiledSchema>, CodecError> {
            match definition.format {
                SchemaFormat::JsonSchema => {
                    Ok(Arc::new(JsonCompiledSchema::from_definition(definition)?))
                }
                SchemaFormat::Protobuf => {
                    let file_set =
                        compile_registry_proto(definition.id, &definition.definition, &[])?;
                    // В шаблоне mapping поле `subject` может быть вычисленным (`<topic>-<message>`),
                    // а не полным именем сообщения: тогда anchor — первое top-level сообщение.
                    let decoder = ProtobufCompiledSchema::from_file_descriptor_set(
                        definition,
                        file_set.clone(),
                        &definition.subject,
                    )
                    .or_else(|_| {
                        ProtobufCompiledSchema::from_confluent_file_set(definition, file_set, None)
                            .map(|(decoder, _)| decoder)
                    })?;
                    Ok(Arc::new(decoder))
                }
                SchemaFormat::Avro => {
                    Ok(Arc::new(AvroCompiledSchema::from_definition(definition)?))
                }
            }
        }
    }
}

#[cfg(feature = "schemas")]
pub use compiled::{
    AvroCompiledSchema, JsonCompiledSchema, ProtobufCompiledSchema, RegistrySchemaCompiler,
    compile_registry_proto, resolve_registry_message_name,
};

#[cfg(all(feature = "arrow", feature = "schemas"))]
mod arrow_decoders {
    use arrow_array::RecordBatch;

    use super::*;
    use crate::Decoder;

    impl Decoder for JsonCompiledSchema {
        type Batch = RecordBatch;

        fn schema_id(&self) -> SchemaId {
            self.id()
        }

        fn decode(&self, payload: &[u8]) -> Result<Self::Batch, CodecError> {
            self.decode_arrow(payload)
        }
    }

    impl Decoder for ProtobufCompiledSchema {
        type Batch = RecordBatch;

        fn schema_id(&self) -> SchemaId {
            self.id()
        }

        fn decode(&self, payload: &[u8]) -> Result<Self::Batch, CodecError> {
            self.decode_arrow(payload)
        }
    }

    impl Decoder for AvroCompiledSchema {
        type Batch = RecordBatch;

        fn schema_id(&self) -> SchemaId {
            self.id()
        }

        fn decode(&self, payload: &[u8]) -> Result<Self::Batch, CodecError> {
            self.decode_arrow(payload)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn missing_schema_returns_typed_error() {
        struct EmptyCache;
        impl SchemaRegistryCache for EmptyCache {
            fn get(&self, id: SchemaId) -> Result<Arc<dyn CompiledSchema>, CodecError> {
                Err(CodecError::UnknownSchema(id))
            }
        }
        let cache = EmptyCache;
        assert!(matches!(
            cache.get(SchemaId(7)),
            Err(CodecError::UnknownSchema(_))
        ));
    }

    #[cfg(feature = "schemas")]
    #[test]
    fn json_schema_compiles_and_validates_without_network() {
        use rouse_core::{ColumnMapping, Generation, SchemaFormat};

        let def = SchemaDefinition {
            id: SchemaId(1),
            generation: Generation::INITIAL,
            format: SchemaFormat::JsonSchema,
            subject: "events".to_owned(),
            version: 1,
            definition:
                r#"{"type":"object","required":["id"],"properties":{"id":{"type":"integer"}}}"#
                    .to_owned(),
            columns: vec![ColumnMapping {
                source_path: "id".to_owned(),
                ch_column: "id".to_owned(),
                ch_type: "UInt64".to_owned(),
                nullable: false,
            }],
        };
        let compiled = RegistrySchemaCompiler.compile(&def).unwrap();
        assert!(compiled.validate_record(br#"{"id": 42}"#).is_ok());
        assert!(compiled.validate_record(br#"{"id": "bad"}"#).is_err());
    }

    #[cfg(all(feature = "arrow", feature = "schemas"))]
    mod arrow_decoders {
        use super::*;
        use arrow_array::{Array, Int64Array};
        use prost::Message;
        use prost_types::field_descriptor_proto::{Label, Type};
        use prost_types::{
            DescriptorProto, FieldDescriptorProto, FileDescriptorProto, FileDescriptorSet,
        };
        use rouse_core::{ColumnMapping, Generation, SchemaFormat};

        fn col(path: &str, name: &str, ty: &str, nullable: bool) -> ColumnMapping {
            ColumnMapping {
                source_path: path.to_owned(),
                ch_column: name.to_owned(),
                ch_type: ty.to_owned(),
                nullable,
            }
        }

        fn field(
            name: &str,
            number: i32,
            ty: Type,
            label: Label,
            type_name: Option<&str>,
        ) -> FieldDescriptorProto {
            FieldDescriptorProto {
                name: Some(name.to_owned()),
                number: Some(number),
                r#type: Some(ty as i32),
                label: Some(label as i32),
                type_name: type_name.map(str::to_owned),
                ..Default::default()
            }
        }

        fn descriptor_set() -> Vec<u8> {
            let nested = DescriptorProto {
                name: Some("User".to_owned()),
                field: vec![field("id", 1, Type::Uint64, Label::Optional, None)],
                ..Default::default()
            };
            let root = DescriptorProto {
                name: Some("Event".to_owned()),
                nested_type: vec![nested],
                field: vec![
                    field(
                        "user",
                        1,
                        Type::Message,
                        Label::Optional,
                        Some(".test.Event.User"),
                    ),
                    field("tags", 2, Type::String, Label::Repeated, None),
                    field("opt", 3, Type::Int64, Label::Optional, None),
                ],
                ..Default::default()
            };
            FileDescriptorSet {
                file: vec![FileDescriptorProto {
                    name: Some("test.proto".to_owned()),
                    package: Some("test".to_owned()),
                    message_type: vec![root],
                    ..Default::default()
                }],
            }
            .encode_to_vec()
        }

        #[test]
        fn protobuf_nested_repeated_optional_and_delimited() {
            let def = SchemaDefinition {
                id: SchemaId(2),
                generation: Generation::INITIAL,
                format: SchemaFormat::Protobuf,
                subject: "test.Event".to_owned(),
                version: 1,
                definition: "message Event { optional User user = 1; repeated string tags = 2; optional int64 opt = 3; }".to_owned(),
                columns: vec![
                    col("user.id", "user_id", "UInt64", false),
                    col("tags", "tags", "Array(String)", false),
                    col("opt", "opt", "Nullable(Int64)", true),
                ],
            };
            let decoder = ProtobufCompiledSchema::from_definition(&def, &descriptor_set()).unwrap();
            let desc = decoder.pool().get_message_by_name("test.Event").unwrap();
            let mut msg = prost_reflect::DynamicMessage::new(desc.clone());
            let user_desc = desc.child_messages().next().unwrap();
            let mut user = prost_reflect::DynamicMessage::new(user_desc.clone());
            user.set_field_by_name("id", prost_reflect::Value::U64(42));
            msg.set_field_by_name("user", prost_reflect::Value::Message(user));
            let tag_desc = desc.fields().nth(1).unwrap();
            msg.set_field_by_name(
                "tags",
                prost_reflect::Value::List(vec![
                    prost_reflect::Value::String("a".into()),
                    prost_reflect::Value::String("b".into()),
                ]),
            );
            msg.set_field_by_name("opt", prost_reflect::Value::I64(-7));
            let encoded = msg.encode_to_vec();
            let mut delimited = Vec::with_capacity(encoded.len() + 1);
            assert!(encoded.len() < 128);
            delimited.push(encoded.len() as u8);
            delimited.extend_from_slice(&encoded);
            let batch = decoder.decode_delimited_arrow(&delimited).unwrap();
            assert_eq!(batch.num_rows(), 1);
            let user_ids = batch
                .column_by_name("user_id")
                .unwrap()
                .as_any()
                .downcast_ref::<arrow_array::UInt64Array>()
                .unwrap();
            assert_eq!(user_ids.value(0), 42);
            let opt = batch
                .column_by_name("opt")
                .unwrap()
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            assert_eq!(opt.value(0), -7);

            // Без optional-поля `opt` становится NULL.
            let mut msg2 = prost_reflect::DynamicMessage::new(desc);
            let mut user2 = prost_reflect::DynamicMessage::new(user_desc);
            user2.set_field_by_name("id", prost_reflect::Value::U64(7));
            msg2.set_field_by_name("user", prost_reflect::Value::Message(user2));
            msg2.clear_field_by_name("tags");
            let _ = tag_desc;
            let batch2 = decoder.decode_arrow(&msg2.encode_to_vec()).unwrap();
            assert_eq!(batch2.num_rows(), 1);
            assert!(batch2.column_by_name("opt").unwrap().is_null(0));
        }

        #[test]
        fn avro_union_null_and_nested_records() {
            let def = SchemaDefinition {
                id: SchemaId(3),
                generation: Generation::INITIAL,
                format: SchemaFormat::Avro,
                subject: "event".to_owned(),
                version: 1,
                definition: r#"{
                    "type": "record", "name": "Event", "fields": [
                        {"name": "user", "type": {"type": "record", "name": "User", "fields": [{"name": "id", "type": "long"}]}},
                        {"name": "note", "type": ["null", "string"], "default": null}
                    ]
                }"#
                .to_owned(),
                columns: vec![
                    col("user.id", "user_id", "Int64", false),
                    col("note", "note", "Nullable(String)", true),
                ],
            };
            let decoder = AvroCompiledSchema::from_definition(&def).unwrap();
            let avro_schema = apache_avro::Schema::parse_str(&def.definition).unwrap();
            let mut record = apache_avro::types::Record::new(&avro_schema).unwrap();
            let user_schema = apache_avro::Schema::parse_str(
                r#"{"type":"record","name":"User","fields":[{"name":"id","type":"long"}]}"#,
            )
            .unwrap();
            let mut user = apache_avro::types::Record::new(&user_schema).unwrap();
            user.put("id", 99i64);
            record.put("user", user);
            record.put(
                "note",
                apache_avro::types::Value::Union(0, Box::new(apache_avro::types::Value::Null)),
            );
            let mut buf = Vec::new();
            let mut writer =
                apache_avro::Writer::with_codec(&avro_schema, &mut buf, apache_avro::Codec::Null)
                    .unwrap();
            writer.append_value(record).unwrap();
            writer.flush().unwrap();
            drop(writer);

            let batch = decoder.decode_arrow(&buf).unwrap();
            assert_eq!(batch.num_rows(), 1);
            let ids = batch
                .column_by_name("user_id")
                .unwrap()
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            assert_eq!(ids.value(0), 99);
            assert!(batch.column_by_name("note").unwrap().is_null(0));
        }

        #[test]
        fn json_ndjson_nested_and_rejects_invalid_rows() {
            let def = SchemaDefinition {
                id: SchemaId(4),
                generation: Generation::INITIAL,
                format: SchemaFormat::JsonSchema,
                subject: "events".to_owned(),
                version: 1,
                definition: r#"{
                    "type": "object",
                    "required": ["user", "ts"],
                    "properties": {
                        "user": {"type": "object", "required": ["id"], "properties": {"id": {"type": "integer"}}},
                        "ts": {"type": "string"},
                        "opt": {"type": ["integer", "null"]}
                    }
                }"#
                .to_owned(),
                columns: vec![
                    col("user.id", "user_id", "UInt8", false),
                    col("ts", "ts", "DateTime64(3, 'UTC')", false),
                    col("opt", "opt", "Nullable(String)", true),
                ],
            };
            let decoder = JsonCompiledSchema::from_definition(&def).unwrap();
            let ndjson = b"{\"user\":{\"id\":1},\"ts\":\"2023-11-14T22:13:20.123Z\",\"opt\":null}\n{\"user\":{\"id\":255},\"ts\":\"2023-11-14 22:13:20.456\",\"opt\":7}\n";
            let batch = decoder.decode_arrow(ndjson).unwrap();
            assert_eq!(batch.num_rows(), 2);
            let ids = batch
                .column_by_name("user_id")
                .unwrap()
                .as_any()
                .downcast_ref::<arrow_array::UInt8Array>()
                .unwrap();
            assert_eq!(ids.value(1), 255);
            let ts = batch
                .column_by_name("ts")
                .unwrap()
                .as_any()
                .downcast_ref::<arrow_array::TimestampMillisecondArray>()
                .unwrap();
            assert_eq!(ts.value(0), 1700000000123);
            assert_eq!(ts.value(1), 1700000000456);

            // Переполнение UInt8 и невалидный по JSON Schema документ отклоняются.
            assert!(
                decoder
                    .decode_arrow(b"{\"user\":{\"id\":256},\"ts\":\"2023-11-14T22:13:20Z\"}")
                    .is_err()
            );
            assert!(
                decoder
                    .decode_arrow(b"{\"user\":{\"id\":\"abc\"},\"ts\":\"2023-11-14T22:13:20Z\"}")
                    .is_err()
            );
            assert!(decoder.decode_arrow(b"{\"user\":{\"id\":1}}\n").is_err());
        }

        #[test]
        fn json_decimal_preserves_38_digits_and_scale_boundaries() {
            let def = SchemaDefinition {
                id: SchemaId(5),
                generation: Generation::INITIAL,
                format: SchemaFormat::JsonSchema,
                subject: "decimals".to_owned(),
                version: 1,
                definition: r#"{"type":"object","properties":{"d1":{"type":"number"},"d2":{"type":"number"},"d3":{"type":"number"},"d4":{"type":"number"}}}"#.to_owned(),
                columns: vec![
                    col("d1", "d1", "Decimal(38, 2)", false),
                    col("d2", "d2", "Decimal128(0)", false),
                    col("d3", "d3", "Decimal128(38)", false),
                    col("d4", "d4", "Decimal(18, 3)", false),
                ],
            };
            let decoder = JsonCompiledSchema::from_definition(&def).unwrap();
            let payload = br#"{"d1":123456789012345678901234567890123456.78,"d2":-99999999999999999999999999999999999999,"d3":0.00000000000000000000000000000000000001,"d4":-123456789012345.678}"#;
            let batch = decoder.decode_arrow(payload).unwrap();
            assert_eq!(batch.num_rows(), 1);
            let get = |name: &str| {
                batch
                    .column_by_name(name)
                    .unwrap()
                    .as_any()
                    .downcast_ref::<arrow_array::Decimal128Array>()
                    .unwrap()
                    .value(0)
            };
            assert_eq!(get("d1"), 12345678901234567890123456789012345678i128);
            assert_eq!(get("d2"), -99999999999999999999999999999999999999i128);
            assert_eq!(get("d3"), 1i128);
            assert_eq!(get("d4"), -123456789012345678i128);

            // Выход за точность 38 отклоняется, а не округляется.
            assert!(
                decoder
                    .decode_arrow(br#"{"d1":999999999999999999999999999999999999999.99,"d2":0,"d3":0,"d4":0}"#)
                    .is_err()
            );
        }

        #[test]
        fn json_fractional_floats_and_numeric_timestamps() {
            let def = SchemaDefinition {
                id: SchemaId(8),
                generation: Generation::INITIAL,
                format: SchemaFormat::JsonSchema,
                subject: "floats".to_owned(),
                version: 1,
                definition: r#"{"type":"object","properties":{"f64":{"type":"number"},"f32":{"type":"number"},"ts3":{"type":"number"},"ts6":{"type":"number"}}}"#.to_owned(),
                columns: vec![
                    col("f64", "f64", "Float64", false),
                    col("f32", "f32", "Float32", false),
                    col("ts3", "ts3", "DateTime64(3, 'UTC')", false),
                    col("ts6", "ts6", "DateTime64(6, 'UTC')", false),
                ],
            };
            let decoder = JsonCompiledSchema::from_definition(&def).unwrap();
            let batch = decoder
                .decode_arrow(br#"{"f64":1.5,"f32":-2.25,"ts3":1700000000.5,"ts6":1700000000.25}"#)
                .unwrap();
            assert_eq!(batch.num_rows(), 1);
            let f64_col = batch
                .column_by_name("f64")
                .unwrap()
                .as_any()
                .downcast_ref::<arrow_array::Float64Array>()
                .unwrap();
            assert_eq!(f64_col.value(0), 1.5);
            let f32_col = batch
                .column_by_name("f32")
                .unwrap()
                .as_any()
                .downcast_ref::<arrow_array::Float32Array>()
                .unwrap();
            assert_eq!(f32_col.value(0), -2.25);
            let ts3 = batch
                .column_by_name("ts3")
                .unwrap()
                .as_any()
                .downcast_ref::<arrow_array::TimestampMillisecondArray>()
                .unwrap();
            assert_eq!(ts3.value(0), 1_700_000_000_500);
            let ts6 = batch
                .column_by_name("ts6")
                .unwrap()
                .as_any()
                .downcast_ref::<arrow_array::TimestampMicrosecondArray>()
                .unwrap();
            // Числовые секунды с дробью идут по тому же пути, что и ScalarValue::Float
            // (промежуточный f64 в наносекундах на масштабе эпохи округляется до шага 128 нс).
            assert_eq!(
                ts6.value(0),
                crate::arrow::float_seconds_to_ticks(1_700_000_000.25, 6).unwrap()
            );

            // Выход за диапазон Float32 и переполнение до Infinity в Float64 отклоняются.
            assert!(
                decoder
                    .decode_arrow(br#"{"f64":1.0,"f32":1e39,"ts3":0,"ts6":0}"#)
                    .is_err()
            );
            assert!(
                decoder
                    .decode_arrow(br#"{"f64":1e999,"f32":1.0,"ts3":0,"ts6":0}"#)
                    .is_err()
            );
            // Дробное число не подменяется целым молча при отображении в Int64.
            let int_def = SchemaDefinition {
                id: SchemaId(9),
                generation: Generation::INITIAL,
                format: SchemaFormat::JsonSchema,
                subject: "ints".to_owned(),
                version: 1,
                definition: r#"{"type":"object","properties":{"v":{"type":"number"}}}"#.to_owned(),
                columns: vec![col("v", "v", "Int64", false)],
            };
            let int_decoder = JsonCompiledSchema::from_definition(&int_def).unwrap();
            assert!(int_decoder.decode_arrow(br#"{"v":1.5}"#).is_err());
        }

        #[test]
        fn empty_inputs_produce_zero_rows_except_single_protobuf_message() {
            let json_def = SchemaDefinition {
                id: SchemaId(6),
                generation: Generation::INITIAL,
                format: SchemaFormat::JsonSchema,
                subject: "events".to_owned(),
                version: 1,
                definition: r#"{"type":"object","required":["id"],"properties":{"id":{"type":"integer"},"tags":{"type":"array","items":{"type":"string"}}}}"#.to_owned(),
                columns: vec![
                    col("id", "id", "UInt64", false),
                    col("tags", "tags", "Array(String)", false),
                ],
            };
            let json_decoder = JsonCompiledSchema::from_definition(&json_def).unwrap();
            for empty in [&b"[]"[..], b"", b"\n  \n", b"  [ ]  "] {
                let batch = json_decoder.decode_arrow(empty).unwrap();
                assert_eq!(batch.num_rows(), 0);
                assert_eq!(batch.column(0).null_count(), 0);
                assert_eq!(batch.column(1).null_count(), 0);
            }

            let avro_def = SchemaDefinition {
                id: SchemaId(7),
                generation: Generation::INITIAL,
                format: SchemaFormat::Avro,
                subject: "e".to_owned(),
                version: 1,
                definition:
                    r#"{"type":"record","name":"E","fields":[{"name":"id","type":"long"}]}"#
                        .to_owned(),
                columns: vec![col("id", "id", "Int64", false)],
            };
            let avro_decoder = AvroCompiledSchema::from_definition(&avro_def).unwrap();
            let avro_schema = apache_avro::Schema::parse_str(&avro_def.definition).unwrap();
            let mut buf = Vec::new();
            let mut writer = apache_avro::Writer::new(&avro_schema, &mut buf).unwrap();
            writer.flush().unwrap();
            drop(writer);
            let batch = avro_decoder.decode_arrow(&buf).unwrap();
            assert_eq!(batch.num_rows(), 0);
            assert_eq!(batch.column(0).null_count(), 0);

            let pb_def = SchemaDefinition {
                id: SchemaId(8),
                generation: Generation::INITIAL,
                format: SchemaFormat::Protobuf,
                subject: "test.Event".to_owned(),
                version: 1,
                definition: "message Event { optional User user = 1; repeated string tags = 2; optional int64 opt = 3; }".to_owned(),
                columns: vec![col("opt", "opt", "Nullable(Int64)", true)],
            };
            let pb_decoder =
                ProtobufCompiledSchema::from_definition(&pb_def, &descriptor_set()).unwrap();
            let batch = pb_decoder.decode_delimited_arrow(b"").unwrap();
            assert_eq!(batch.num_rows(), 0);
            assert_eq!(batch.column(0).null_count(), 0);
            // Одиночный пустой Protobuf-кадр остаётся одним сообщением с полями по умолчанию.
            let batch = pb_decoder.decode_arrow(&[]).unwrap();
            assert_eq!(batch.num_rows(), 1);
            assert!(batch.column(0).is_null(0));
        }

        #[test]
        fn avro_single_datum_decodes_one_row_and_rejects_trailing_bytes() {
            let def = SchemaDefinition {
                id: SchemaId(10),
                generation: Generation::INITIAL,
                format: SchemaFormat::Avro,
                subject: "event".to_owned(),
                version: 1,
                definition: r#"{
                    "type": "record", "name": "Event", "fields": [
                        {"name": "id", "type": "long"},
                        {"name": "name", "type": "string"}
                    ]
                }"#
                .to_owned(),
                columns: vec![
                    col("id", "id", "Int64", false),
                    col("name", "name", "String", false),
                ],
            };
            let decoder = AvroCompiledSchema::from_definition(&def).unwrap();
            let schema = apache_avro::Schema::parse_str(&def.definition).unwrap();
            let mut record = apache_avro::types::Record::new(&schema).unwrap();
            record.put("id", 77i64);
            record.put("name", "datum");
            // Независимый golden-вектор Avro binary datum: zig-zag long 77 = 154 (0x9A 0x01),
            // string "datum": zig-zag длина 5 = 10 (0x0A) + UTF-8 байты.
            let bytes = vec![0x9A, 0x01, 0x0A, b'd', b'a', b't', b'u', b'm'];

            let batch = decoder.decode_datum_arrow(&bytes).unwrap();
            assert_eq!(batch.num_rows(), 1);
            assert_eq!(
                batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap()
                    .value(0),
                77
            );
            // Container-файл и пустой буфер не являются одиночным datum.
            assert!(decoder.decode_datum_arrow(b"Obj\x01\x00").is_err());
            assert!(decoder.decode_datum_arrow(b"").is_err());
            let mut with_trailing = bytes.clone();
            with_trailing.push(0x00);
            assert!(matches!(
                decoder.decode_datum_arrow(&with_trailing),
                Err(CodecError::TrailingBytes { trailing: 1 })
            ));
            // Старый container-путь продолжает работать.
            let mut container = Vec::new();
            let mut writer = apache_avro::Writer::new(&schema, &mut container).unwrap();
            writer.append_value(record).unwrap();
            writer.flush().unwrap();
            drop(writer);
            assert_eq!(decoder.decode_arrow(&container).unwrap().num_rows(), 1);
        }

        #[test]
        fn protobuf_confluent_indexes_select_top_level_and_nested_messages() {
            let mut file_set =
                prost_types::FileDescriptorSet::decode(descriptor_set().as_slice()).unwrap();
            file_set.file[0].message_type.push(DescriptorProto {
                name: Some("Second".to_owned()),
                field: vec![field("code", 1, Type::String, Label::Optional, None)],
                ..Default::default()
            });
            let bytes = prost::Message::encode_to_vec(&file_set);
            let def = SchemaDefinition {
                id: SchemaId(11),
                generation: Generation::INITIAL,
                format: SchemaFormat::Protobuf,
                subject: "events-value".to_owned(),
                version: 1,
                definition: "unused".to_owned(),
                columns: vec![
                    col("user.id", "user_id", "Nullable(UInt64)", true),
                    col("opt", "opt", "Nullable(Int64)", true),
                ],
            };
            let decoder =
                ProtobufCompiledSchema::from_definition_and_message(&def, &bytes, "test.Event")
                    .unwrap();
            assert_eq!(decoder.message_name(), "test.Event");
            assert_eq!(
                decoder.message_by_indexes(&[1]).unwrap().full_name(),
                "test.Second"
            );
            assert_eq!(
                decoder.message_by_indexes(&[0, 0]).unwrap().full_name(),
                "test.Event.User"
            );
            assert!(decoder.message_by_indexes(&[0, 1]).is_err());
            assert!(decoder.message_by_indexes(&[2]).is_err());

            // Golden Confluent Protobuf payload: magic 0, schema id 1, root [0], поле id=42.
            let root_msg = prost::bytes::Bytes::from_static(&[0x0A, 0x02, 0x08, 0x2A]);
            let mut root_payload = vec![0x00];
            root_payload.extend_from_slice(&root_msg);
            let (batch, name) = decoder
                .decode_confluent_remainder_arrow(&root_payload)
                .unwrap();
            assert_eq!(name, "test.Event");
            assert_eq!(batch.num_rows(), 1);
            assert_eq!(
                batch
                    .column_by_name("user_id")
                    .unwrap()
                    .as_any()
                    .downcast_ref::<arrow_array::UInt64Array>()
                    .unwrap()
                    .value(0),
                42
            );

            // Пустое тело сообщения допустимо: поле opt становится NULL.
            let (empty_batch, _) = decoder.decode_confluent_remainder_arrow(&[0x00]).unwrap();
            assert_eq!(empty_batch.num_rows(), 1);
            assert!(empty_batch.column_by_name("opt").unwrap().is_null(0));

            // Индекс вложенного сообщения [0, 0] с id=7.
            let nested_def = SchemaDefinition {
                id: SchemaId(11),
                generation: Generation::INITIAL,
                format: SchemaFormat::Protobuf,
                subject: "test.Event.User".to_owned(),
                version: 1,
                definition: "unused".to_owned(),
                columns: vec![col("id", "id", "UInt64", false)],
            };
            let nested_decoder = ProtobufCompiledSchema::from_definition_and_message(
                &nested_def,
                &bytes,
                "test.Event",
            )
            .unwrap();
            let (nested_batch, nested_name) = nested_decoder
                .decode_confluent_remainder_arrow(&[0x04, 0x00, 0x00, 0x08, 0x07])
                .unwrap();
            assert_eq!(nested_name, "test.Event.User");
            assert_eq!(
                nested_batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<arrow_array::UInt64Array>()
                    .unwrap()
                    .value(0),
                7
            );
        }

        #[test]
        fn protox_compiles_imports_and_google_well_known_types_without_disk() {
            let root = r#"
                syntax = "proto3";
                package demo;
                import "common/user.proto";
                import "google/protobuf/timestamp.proto";
                message Envelope {
                    common.User user = 1;
                    google.protobuf.Timestamp created_at = 2;
                }
            "#;
            let references = vec![(
                "common/user.proto".to_owned(),
                "syntax = \"proto3\"; package common; message User { uint64 id = 1; }".to_owned(),
            )];
            let file_set = compile_registry_proto(SchemaId(12), root, &references).unwrap();
            let def = SchemaDefinition {
                id: SchemaId(12),
                generation: Generation::INITIAL,
                format: SchemaFormat::Protobuf,
                subject: "demo.Envelope".to_owned(),
                version: 1,
                definition: root.to_owned(),
                columns: vec![col("user.id", "user_id", "UInt64", false)],
            };
            let decoder =
                ProtobufCompiledSchema::from_file_descriptor_set(&def, file_set, "demo.Envelope")
                    .unwrap();
            let mut user = prost_reflect::DynamicMessage::new(
                decoder.pool().get_message_by_name("common.User").unwrap(),
            );
            user.set_field_by_name("id", prost_reflect::Value::U64(55));
            let mut env = prost_reflect::DynamicMessage::new(
                decoder.pool().get_message_by_name("demo.Envelope").unwrap(),
            );
            env.set_field_by_name("user", prost_reflect::Value::Message(user));
            let batch = decoder.decode_arrow(&env.encode_to_vec()).unwrap();
            assert_eq!(
                batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<arrow_array::UInt64Array>()
                    .unwrap()
                    .value(0),
                55
            );

            assert!(compile_registry_proto(SchemaId(12), root, &[]).is_err());
            assert!(
                compile_registry_proto(
                    SchemaId(12),
                    root,
                    &[("../user.proto".to_owned(), "message X {}".to_owned())]
                )
                .is_err()
            );
        }

        #[test]
        fn registry_compiler_accepts_textual_protobuf_with_derived_subject() {
            let source = r#"syntax = "proto3"; package srpb; message Envelope { uint64 id = 1; }"#;
            for subject in ["events-value", "srpb.Envelope"] {
                let def = SchemaDefinition {
                    id: SchemaId(9010),
                    generation: Generation::INITIAL,
                    format: SchemaFormat::Protobuf,
                    subject: subject.to_owned(),
                    version: 1,
                    definition: source.to_owned(),
                    columns: vec![col("id", "id", "UInt64", false)],
                };
                let compiled = RegistrySchemaCompiler.compile(&def).unwrap();
                assert_eq!(compiled.id(), SchemaId(9010));
                assert!(compiled.validate_record(&[0x08, 0x2a]).is_ok());
                assert!(compiled.validate_record(&[0x08, 0x80]).is_err());
            }

            let invalid_proto = SchemaDefinition {
                id: SchemaId(9010),
                generation: Generation::INITIAL,
                format: SchemaFormat::Protobuf,
                subject: "events-value".to_owned(),
                version: 1,
                definition: r#"syntax = "proto3"; message Broken { unknown_type id = 1; }"#
                    .to_owned(),
                columns: vec![col("id", "id", "UInt64", false)],
            };
            assert!(RegistrySchemaCompiler.compile(&invalid_proto).is_err());

            let invalid_column = SchemaDefinition {
                definition: source.to_owned(),
                columns: vec![col("id", "id", "NotAChType", false)],
                ..invalid_proto
            };
            assert!(RegistrySchemaCompiler.compile(&invalid_column).is_err());
        }
    }
}
