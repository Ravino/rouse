//! Общий SR/локальный декодерный код для Kafka pull и push-нормализации (Этап 0).

#![allow(dead_code)] // Часть функций вызывается без kafka или наполняется задачей A.

// CONTRACT (stage 0): имена, используемые pipeline.rs: RemoteDecoder (message_key, decode_framed,
// decode_unframed), avro_record_name, json_record_name, derive_subject, select_mapping_template,
// compile_remote_decoder — сигнатуры не менять в параллельных задачах.

use std::sync::Arc;

use arrow_array::RecordBatch;
use rouse_codec::{
    AvroCompiledSchema, CodecError, JsonCompiledSchema, ProtobufCompiledSchema,
    compile_registry_proto,
};
use rouse_core::{RuntimeSnapshot, SchemaDefinition, SchemaFormat, SchemaId};

#[cfg(feature = "kafka")]
use crate::kafka::KafkaRecord;
#[cfg(feature = "kafka")]
use crate::schema_registry::RegistrySchema;
use crate::sr_config::{KafkaSchemaRegistryConfig, KafkaSubjectNameStrategy};

/// Скомпилированная remote-схема, полученная из Schema Registry.
#[derive(Clone)]
pub(crate) enum RemoteDecoder {
    Json(Arc<JsonCompiledSchema>),
    Avro(Arc<AvroCompiledSchema>),
    Protobuf(Arc<ProtobufCompiledSchema>, String),
}

impl RemoteDecoder {
    pub(crate) fn message_key(&self) -> &str {
        match self {
            Self::Json(_) | Self::Avro(_) => "",
            Self::Protobuf(_, full_name) => full_name,
        }
    }

    pub(crate) fn decode_framed(&self, remainder: &[u8]) -> Result<RecordBatch, CodecError> {
        match self {
            Self::Json(schema) => schema.decode_arrow(remainder),
            Self::Avro(schema) => schema.decode_datum_arrow(remainder),
            Self::Protobuf(schema, _) => schema
                .decode_confluent_remainder_arrow(remainder)
                .map(|(batch, _)| batch),
        }
    }

    pub(crate) fn decode_unframed(&self, payload: &[u8]) -> Result<RecordBatch, CodecError> {
        match self {
            Self::Json(schema) => schema.decode_arrow(payload),
            Self::Avro(schema) => {
                if payload.starts_with(b"Obj\x01") {
                    schema.decode_arrow(payload)
                } else {
                    schema.decode_datum_arrow(payload)
                }
            }
            Self::Protobuf(schema, _) => schema.decode_arrow(payload),
        }
    }
}

pub(crate) fn avro_record_name(definition: &str) -> Option<String> {
    let value: serde_json::Value = serde_json::from_str(definition).ok()?;
    let name = value.get("name")?.as_str()?;
    if let Some(namespace) = value.get("namespace").and_then(|ns| ns.as_str())
        && !namespace.is_empty()
        && !name.contains('.')
    {
        return Some(format!("{namespace}.{name}"));
    }
    Some(name.to_owned())
}

pub(crate) fn json_record_name(definition: &str) -> Option<String> {
    let value: serde_json::Value = serde_json::from_str(definition).ok()?;
    let title = value.get("title")?.as_str()?.trim();
    (!title.is_empty()).then(|| title.to_owned())
}

pub(crate) fn derive_subject(
    topic: &str,
    sr_cfg: &KafkaSchemaRegistryConfig,
    record_name: Option<&str>,
) -> Result<String, String> {
    match sr_cfg.subject_name_strategy {
        KafkaSubjectNameStrategy::TopicName => Ok(format!("{topic}-value")),
        KafkaSubjectNameStrategy::RecordName => record_name
            .map(str::to_owned)
            .ok_or_else(|| {
                "no_mapping: стратегия record_name требует полное имя Avro/Protobuf record или title JSON Schema"
                    .to_owned()
            }),
        KafkaSubjectNameStrategy::TopicRecordName => {
            let name = record_name.ok_or_else(|| {
                "no_mapping: стратегия topic_record_name требует полное имя Avro/Protobuf record или title JSON Schema"
                    .to_owned()
            })?;
            Ok(format!("{topic}-{name}"))
        }
    }
}

#[cfg(feature = "kafka")]
pub(crate) fn select_mapping_template<'a>(
    snapshot: &'a RuntimeSnapshot,
    record: &KafkaRecord,
    remote: &RegistrySchema,
    sr_cfg: &KafkaSchemaRegistryConfig,
    message_key: Option<&str>,
) -> Result<&'a SchemaDefinition, String> {
    if let Some(local) = snapshot.schemas.schemas.get(&remote.id) {
        if local.format != remote.format {
            return Err(format!(
                "invalid_mapping: формат схемы {} не совпадает с локальной схемой",
                remote.id.0
            ));
        }
        if let Some(subject) = &remote.subject
            && !local.subject.is_empty()
            && local.subject != subject.as_ref()
        {
            return Err(format!(
                "no_mapping: subject {subject} не совпадает с локальной схемой {}",
                local.subject
            ));
        }
        return Ok(local);
    }
    let derived_subject = derive_subject(&record.partition.topic, sr_cfg, message_key)?;
    snapshot
        .schemas
        .schemas
        .values()
        .filter(|def| def.format == remote.format && def.subject == derived_subject)
        .max_by_key(|def| def.version)
        .ok_or_else(|| {
            format!(
                "no_mapping: нет локального шаблона mapping для subject {derived_subject:?} и формата {:?}",
                remote.format
            )
        })
}

pub(crate) fn compile_remote_decoder(
    definition: SchemaDefinition,
    references: Vec<(String, String)>,
    indexes: Option<Vec<u32>>,
) -> Result<RemoteDecoder, CodecError> {
    match definition.format {
        SchemaFormat::JsonSchema => JsonCompiledSchema::from_definition(&definition)
            .map(|schema| RemoteDecoder::Json(Arc::new(schema))),
        SchemaFormat::Avro => AvroCompiledSchema::from_definition(&definition)
            .map(|schema| RemoteDecoder::Avro(Arc::new(schema))),
        SchemaFormat::Protobuf => {
            let file_set =
                compile_registry_proto(definition.id, &definition.definition, &references)?;
            ProtobufCompiledSchema::from_confluent_file_set(
                &definition,
                file_set,
                indexes.as_deref(),
            )
            .map(|(schema, full_name)| RemoteDecoder::Protobuf(Arc::new(schema), full_name))
        }
    }
}

/// Компилирует одну локальную [`SchemaDefinition`] в [`RemoteDecoder`] (для push без SR).
pub(crate) fn compile_pipeline_decoder_one(
    definition: &SchemaDefinition,
) -> Result<RemoteDecoder, CodecError> {
    compile_remote_decoder(definition.clone(), Vec::new(), None)
}

/// Детерминированный поиск `SchemaDefinition`-шаблона колонок для push-нормализации
/// без зависимости от `KafkaRecord` (работает и без фичи `kafka`).
///
/// Порядок: `mapping_schema_id` -> явный `request_schema_id` (не 0 и присутствует в снапшоте)
/// -> поиск по `subject` (с фильтром `expected_format` и максимальной `version`).
/// Ошибки — строки с префиксом `no_mapping:`, `schema_format_mismatch:` или `invalid_mapping:`.
pub(crate) fn select_push_mapping_template<'a>(
    snapshot: &'a RuntimeSnapshot,
    expected_format: Option<SchemaFormat>,
    subject: Option<&str>,
    mapping_schema_id: Option<SchemaId>,
    request_schema_id: Option<SchemaId>,
) -> Result<&'a SchemaDefinition, String> {
    let check_format = |def: &'a SchemaDefinition| -> Result<&'a SchemaDefinition, String> {
        if let Some(fmt) = expected_format
            && def.format != fmt
        {
            return Err(format!(
                "schema_format_mismatch: маппинг {} ожидает формат {fmt:?}, а схема {} имеет {:?}",
                def.subject, def.id.0, def.format
            ));
        }
        Ok(def)
    };

    if let Some(id) = mapping_schema_id {
        let def = snapshot.schemas.schemas.get(&id).ok_or_else(|| {
            format!(
                "no_mapping: mapping_schema_id {} не найден в снапшоте схем",
                id.0
            )
        })?;
        return check_format(def);
    }
    if let Some(id) = request_schema_id
        && id.0 != 0
        && let Some(def) = snapshot.schemas.schemas.get(&id)
    {
        return check_format(def);
    }
    if let Some(subject) = subject {
        return snapshot
            .schemas
            .schemas
            .values()
            .filter(|def| {
                def.subject == subject && expected_format.is_none_or(|fmt| def.format == fmt)
            })
            .max_by_key(|def| def.version)
            .ok_or_else(|| {
                format!(
                    "no_mapping: нет шаблона маппинга для subject {subject:?} и формата {expected_format:?}"
                )
            });
    }
    Err("no_mapping: не задан ни mapping_schema_id, ни известный subject".to_owned())
}
