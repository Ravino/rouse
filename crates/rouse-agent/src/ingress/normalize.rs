//! Нормализация push-форматов в канонический Arrow `RecordBatch` до записи в Outbox.
//!
//! Транспорты (`http.rs`, `grpc.rs`, `udp.rs`) вызывают нормализацию явно через
//! `IngressCore::normalize_push` до `submit*`; Kafka pull нормализацию push не вызывает.
//! Все батчи, кроме `Native` passthrough, сохраняются в WAL как `PayloadFormat::ArrowIpc`
//! с `row_count = num_rows()`, метаданными `rouse:ch_type` и сохранённым `batch_id`.

#[cfg(all(feature = "arrow", feature = "schemas"))]
use std::collections::{BTreeSet, HashMap};
#[cfg(all(feature = "arrow", feature = "schemas"))]
use std::hash::{Hash, Hasher};
#[cfg(all(feature = "arrow", feature = "schemas"))]
use std::sync::{Arc, Mutex};

#[cfg(all(feature = "arrow", feature = "schemas"))]
use arrow_schema::{Schema, SchemaRef};
#[cfg(all(feature = "arrow", feature = "schemas"))]
use rouse_codec::arrow::{arrow_schema_for, decode_arrow_ipc, encode_arrow_ipc, field_ch_type};
#[cfg(all(feature = "arrow", feature = "schemas"))]
use rouse_codec::ch_type::CH_TYPE_METADATA_KEY;
#[cfg(all(feature = "arrow", feature = "schemas"))]
use rouse_codec::confluent::{parse_confluent_header, parse_protobuf_message_indexes};
#[cfg(all(feature = "arrow", feature = "schemas"))]
use rouse_codec::{CodecError, resolve_registry_message_name};

use bytes::Bytes;
use rouse_core::{BatchMetadata, Compression, PayloadFormat, RuntimeSnapshot};
use rouse_store::BodyKind;

#[cfg(all(feature = "arrow", feature = "schemas"))]
use rouse_core::{
    ColumnMapping, PushSchemaRouteConfig, PushWireFormat, SchemaDefinition, SchemaFormat, SchemaId,
};

use super::IngestError;
use crate::config::IngressConfig;
#[cfg(all(feature = "arrow", feature = "schemas"))]
use crate::sr_decoder::RemoteDecoder;

const ORDERED_CACHE_LIMIT: usize = 1_024;
const LOCAL_DECODER_CACHE_LIMIT: usize = 1_024;

/// Внутренний входной формат push-запроса (не сериализуется в WAL/`PayloadFormat`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum PushInputFormat {
    /// ClickHouse Native блоки (passthrough без декодирования).
    Native,
    /// Позиционный ClickHouse RowBinary.
    RowBinary,
    /// NDJSON / одиночный JSON-объект / JSON-массив (`json`, `json_each_row`, `json_schema`).
    JsonEachRow,
    /// Сырые строки текста (`raw`, `raw_lines`).
    RawLines,
    /// Arrow IPC stream/file.
    ArrowIpc,
    /// Avro (Confluent framed, одиночный datum или OCF).
    Avro,
    /// Protobuf (Confluent framed с индексами или сырые байты сообщения).
    Protobuf,
    /// Сырые кортежи ClickHouse `VALUES` (`(…),(…)` без SQL-префикса).
    Values,
}

/// Результат нормализации/passthrough push-запроса до записи в Outbox.
#[derive(Debug)]
pub(crate) struct NormalizedPush {
    pub metadata: BatchMetadata,
    pub payload: Bytes,
    pub columns: Vec<String>,
    pub body_kind: BodyKind,
}

/// Снимает ASCII-пробелы по краям и ровно один завершающий `;` у чанка кортежей `VALUES`.
/// `;` внутри строковых литералов (`'a;b'` или `'a;')`) не затрагивается: последний байт — `)`.
pub(crate) fn trim_values_chunk(b: &[u8]) -> &[u8] {
    let mut s = trim_ascii(b);
    if s.last() == Some(&b';') {
        s = trim_ascii_end(&s[..s.len() - 1]);
    }
    s
}

fn trim_ascii(b: &[u8]) -> &[u8] {
    trim_ascii_end(trim_ascii_start(b))
}

fn trim_ascii_start(mut b: &[u8]) -> &[u8] {
    while b.first().is_some_and(u8::is_ascii_whitespace) {
        b = &b[1..];
    }
    b
}

fn trim_ascii_end(mut b: &[u8]) -> &[u8] {
    while b.last().is_some_and(u8::is_ascii_whitespace) {
        b = &b[..b.len() - 1];
    }
    b
}

/// Срезает только завершающие `\r`/`\n` у NDJSON-чанка (разделитель между чанками добавляется при склейке).
pub(crate) fn trim_ndjson_chunk(b: &[u8]) -> &[u8] {
    let mut end = b.len();
    while end > 0 && matches!(b[end - 1], b'\n' | b'\r') {
        end -= 1;
    }
    &b[..end]
}

/// Добавляет стабильный snake_case префикс кода ошибки, если его ещё нет в начале текста.
pub(crate) fn with_error_code(msg: &str, default_code: &str) -> String {
    let has_code = msg.split_once(": ").is_some_and(|(code, _)| {
        code.as_bytes()
            .first()
            .is_some_and(|b| b.is_ascii_lowercase())
            && code
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
    });
    if has_code {
        msg.to_owned()
    } else {
        format!("{default_code}: {msg}")
    }
}

#[cfg(all(feature = "arrow", feature = "schemas"))]
#[derive(Clone, PartialEq, Eq, Hash)]
struct DecoderCacheKey {
    remote: bool,
    generation: u64,
    schema_id: u64,
    mapping_id: u64,
    mapping_version: u32,
    columns_hash: u64,
    message: String,
}

#[cfg(all(feature = "arrow", feature = "schemas"))]
type OrderedCache = Arc<Mutex<HashMap<(u64, u64, u64, u64, u64), Arc<SchemaDefinition>>>>;

/// Нормализатор push-тел в каноническую Arrow-схему с кэшем скомпилированных декодеров.
#[derive(Clone, Default)]
pub struct PushNormalizer {
    #[cfg(all(feature = "arrow", feature = "schemas"))]
    clients: HashMap<String, Arc<crate::HttpSchemaRegistry>>,
    #[cfg(all(feature = "arrow", feature = "schemas"))]
    configs: HashMap<String, crate::KafkaSchemaRegistryConfig>,
    #[cfg(all(feature = "arrow", feature = "schemas"))]
    ordered_cache: OrderedCache,
    #[cfg(all(feature = "arrow", feature = "schemas"))]
    decoder_cache: Arc<Mutex<HashMap<DecoderCacheKey, Arc<RemoteDecoder>>>>,
}

impl PushNormalizer {
    /// Создаёт пустой нормализатор без клиентов Schema Registry.
    pub fn new() -> Self {
        Self::default()
    }

    /// Подключает клиенты и runtime-конфигурации профилей Schema Registry по имени профиля.
    #[cfg(all(feature = "arrow", feature = "schemas"))]
    pub fn with_registries(
        mut self,
        clients: HashMap<String, Arc<crate::HttpSchemaRegistry>>,
        configs: HashMap<String, crate::KafkaSchemaRegistryConfig>,
    ) -> Self {
        self.clients = clients;
        self.configs = configs;
        self
    }

    /// Нормализует входной `payload` с учётом `input`, `columns` и маршрута в `snapshot`.
    ///
    /// - `Native`: passthrough без декодирования, только при `columns.is_none()`.
    /// - `schema_validation = false` (дефолт): `RowBinary`/`JSONEachRow`/`Values` идут сырым passthrough,
    ///   `ArrowIpc` сохраняется как `ArrowIpc` без декодирования на ingress, `Avro`/`Protobuf`/`RawLines`
    ///   отклоняются до записи в WAL.
    /// - `schema_validation = true`: строгая проверка схемой и нормализация в `ArrowIpc`
    ///   (кроме `Values` — готовые кортежи ClickHouse всегда идут passthrough с `FORMAT Values`).
    pub(crate) async fn normalize(
        &self,
        snapshot: &RuntimeSnapshot,
        input: PushInputFormat,
        columns: Option<Vec<String>>,
        mut metadata: BatchMetadata,
        payload: Bytes,
        cfg: &IngressConfig,
    ) -> Result<NormalizedPush, IngestError> {
        let _ = cfg;
        if payload.is_empty() {
            return Err(IngestError::Invalid(
                "empty_payload: пустое тело push-запроса".to_owned(),
            ));
        }
        if input == PushInputFormat::Native {
            if columns.is_some() {
                return Err(IngestError::Invalid(
                    "columns_unsupported_for_native: формат native не поддерживает список колонок"
                        .to_owned(),
                ));
            }
            metadata.format = PayloadFormat::Native;
            metadata.compression = Compression::None;
            metadata.uncompressed_bytes = payload.len() as u64;
            return Ok(NormalizedPush {
                metadata,
                payload,
                columns: Vec::new(),
                body_kind: BodyKind::Standard,
            });
        }
        if input == PushInputFormat::Values {
            return raw_values_passthrough(columns, metadata, payload);
        }

        let validate = snapshot
            .routes
            .streams
            .get(&metadata.stream)
            .is_some_and(|r| r.schema_validation);
        if !validate {
            return raw_passthrough(input, columns, metadata, payload);
        }

        #[cfg(all(feature = "arrow", feature = "schemas"))]
        {
            let (batch, resolved_schema_id) = self
                .normalize_batch(snapshot, input, columns, &metadata, &payload)
                .await?;
            if let Some(schema_id) = resolved_schema_id {
                metadata.schema_id = schema_id;
            }
            metadata.format = PayloadFormat::ArrowIpc;
            metadata.compression = Compression::None;
            metadata.row_count = u64::try_from(batch.num_rows()).unwrap_or(u64::MAX);
            let encoded = encode_arrow_ipc(&batch)
                .map_err(|err| IngestError::Internal(format!("encode_arrow_ipc: {err}")))?;
            metadata.uncompressed_bytes = encoded.len() as u64;
            Ok(NormalizedPush {
                metadata,
                payload: encoded,
                columns: Vec::new(),
                body_kind: BodyKind::Standard,
            })
        }
        #[cfg(not(all(feature = "arrow", feature = "schemas")))]
        {
            let _ = (snapshot, input, columns);
            Err(IngestError::UnsupportedMedia(
                "push_normalization_disabled: сборка без фич arrow/schemas".to_owned(),
            ))
        }
    }

    #[cfg(all(feature = "arrow", feature = "schemas"))]
    async fn normalize_batch(
        &self,
        snapshot: &RuntimeSnapshot,
        input: PushInputFormat,
        columns: Option<Vec<String>>,
        metadata: &BatchMetadata,
        payload: &[u8],
    ) -> Result<(arrow_array::RecordBatch, Option<SchemaId>), IngestError> {
        let push_cfg: Option<&PushSchemaRouteConfig> = snapshot
            .routes
            .streams
            .get(&metadata.stream)
            .and_then(|route| route.push_schema.as_ref());

        match input {
            PushInputFormat::Native | PushInputFormat::Values => {
                unreachable!("Native и Values обрабатываются до normalize_batch")
            }
            PushInputFormat::RowBinary => {
                self.normalize_rowbinary(snapshot, push_cfg, columns, metadata, payload)
            }
            PushInputFormat::RawLines => {
                self.normalize_raw(snapshot, push_cfg, columns, metadata, payload)
            }
            PushInputFormat::ArrowIpc => {
                self.normalize_arrow(snapshot, push_cfg, columns, metadata, payload)
            }
            PushInputFormat::JsonEachRow => {
                self.normalize_json(snapshot, push_cfg, columns, metadata, payload)
                    .await
            }
            PushInputFormat::Avro => {
                self.normalize_avro(snapshot, push_cfg, columns, metadata, payload)
                    .await
            }
            PushInputFormat::Protobuf => {
                self.normalize_protobuf(snapshot, push_cfg, columns, metadata, payload)
                    .await
            }
        }
    }

    #[cfg(all(feature = "arrow", feature = "schemas"))]
    fn cached_ordered_def(
        &self,
        snapshot: &RuntimeSnapshot,
        template: &SchemaDefinition,
        client_columns: Option<&[String]>,
        named_canonical: bool,
        sr_schema_id: u64,
    ) -> Result<Arc<SchemaDefinition>, IngestError> {
        let mut hasher = std::collections::hash_map::DefaultHasher::new();
        client_columns.hash(&mut hasher);
        named_canonical.hash(&mut hasher);
        let key = (
            snapshot.generation.0,
            snapshot.schemas.generation.0,
            template.id.0,
            hasher.finish() ^ template.columns_hash_xor(),
            sr_schema_id,
        );
        if let Ok(cache) = self.ordered_cache.lock()
            && let Some(found) = cache.get(&key)
        {
            return Ok(Arc::clone(found));
        }
        let ordered = Arc::new(build_ordered_def(
            template,
            client_columns,
            named_canonical,
        )?);
        let mut cache = self
            .ordered_cache
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if cache.len() >= ORDERED_CACHE_LIMIT {
            cache.clear();
        }
        cache.insert(key, Arc::clone(&ordered));
        Ok(ordered)
    }

    #[cfg(all(feature = "arrow", feature = "schemas"))]
    fn cached_decoder<F>(
        &self,
        key: DecoderCacheKey,
        max_entries: usize,
        build: F,
    ) -> Result<Arc<RemoteDecoder>, IngestError>
    where
        F: FnOnce() -> Result<RemoteDecoder, CodecError>,
    {
        if let Ok(cache) = self.decoder_cache.lock()
            && let Some(found) = cache.get(&key)
        {
            return Ok(Arc::clone(found));
        }
        let decoder = Arc::new(build().map_err(map_compile_error)?);
        let mut cache = self
            .decoder_cache
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if cache.len() >= max_entries.clamp(1, 65_536) {
            cache.clear();
        }
        cache.insert(key, Arc::clone(&decoder));
        Ok(decoder)
    }

    #[cfg(all(feature = "arrow", feature = "schemas"))]
    fn normalize_rowbinary(
        &self,
        snapshot: &RuntimeSnapshot,
        push_cfg: Option<&PushSchemaRouteConfig>,
        columns: Option<Vec<String>>,
        metadata: &BatchMetadata,
        payload: &[u8],
    ) -> Result<(arrow_array::RecordBatch, Option<SchemaId>), IngestError> {
        let template = find_local_template(snapshot, push_cfg, metadata, None)?
            .ok_or_else(|| no_mapping_error(&metadata.stream))?;
        let ordered = self.cached_ordered_def(snapshot, template, columns.as_deref(), false, 0)?;
        let schema = arrow_schema_for(&ordered)
            .map_err(|err| IngestError::Unprocessable(format!("invalid_mapping: {err}")))?;
        let batch = rouse_codec::decode_rowbinary(payload, &schema).map_err(|err| match err {
            CodecError::CompileSchema { .. } => {
                IngestError::Unprocessable(format!("invalid_mapping: {err}"))
            }
            CodecError::Decode(msg) => {
                IngestError::Invalid(with_error_code(&msg, "rowbinary_decode"))
            }
            other => IngestError::Invalid(format!("rowbinary_decode: {other}")),
        })?;
        Ok((batch, Some(template.id)))
    }

    #[cfg(all(feature = "arrow", feature = "schemas"))]
    fn normalize_raw(
        &self,
        snapshot: &RuntimeSnapshot,
        push_cfg: Option<&PushSchemaRouteConfig>,
        columns: Option<Vec<String>>,
        metadata: &BatchMetadata,
        payload: &[u8],
    ) -> Result<(arrow_array::RecordBatch, Option<SchemaId>), IngestError> {
        let template = find_local_template(snapshot, push_cfg, metadata, None)?
            .ok_or_else(|| no_mapping_error(&metadata.stream))?;
        let ordered = if columns.is_some() {
            self.cached_ordered_def(snapshot, template, columns.as_deref(), false, 0)?
        } else if let Some(raw_source) = push_cfg.and_then(|p| p.raw_source_path.as_deref()) {
            let col = template
                .columns
                .iter()
                .find(|c| c.ch_column == raw_source || c.source_path == raw_source)
                .ok_or_else(|| {
                    IngestError::Invalid(format!(
                        "unknown_column: raw_source_path {raw_source:?} не найден в маппинге"
                    ))
                })?;
            Arc::new(SchemaDefinition {
                columns: vec![col.clone()],
                ..template.clone()
            })
        } else if template.columns.len() == 1 {
            Arc::new(template.clone())
        } else {
            return Err(IngestError::Invalid(
                "columns_required: для raw без списка колонок нужен одноколоночный маппинг или raw_source_path"
                    .to_owned(),
            ));
        };
        let source_paths: Vec<String> = ordered
            .columns
            .iter()
            .map(|c| c.source_path.clone())
            .collect();
        let batch = rouse_codec::decode_raw_lines_arrow(&ordered, &source_paths, ',', payload)
            .map_err(|err| match err {
                CodecError::CompileSchema { .. } => {
                    IngestError::Unprocessable(format!("invalid_mapping: {err}"))
                }
                CodecError::Decode(msg) | CodecError::Validation(msg) => {
                    IngestError::Invalid(with_error_code(&msg, "raw_decode"))
                }
                other => IngestError::Invalid(format!("raw_decode: {other}")),
            })?;
        Ok((batch, Some(template.id)))
    }

    #[cfg(all(feature = "arrow", feature = "schemas"))]
    fn normalize_arrow(
        &self,
        snapshot: &RuntimeSnapshot,
        push_cfg: Option<&PushSchemaRouteConfig>,
        columns: Option<Vec<String>>,
        metadata: &BatchMetadata,
        payload: &[u8],
    ) -> Result<(arrow_array::RecordBatch, Option<SchemaId>), IngestError> {
        let batch = decode_arrow_ipc(payload)
            .map_err(|err| IngestError::Invalid(format!("arrow_decode: {err}")))?;
        let template = find_local_template(snapshot, push_cfg, metadata, None)?;

        if let Some(client_cols) = columns.as_deref() {
            let client_set: BTreeSet<&str> = client_cols.iter().map(String::as_str).collect();
            let batch_schema = batch.schema();
            let batch_set: BTreeSet<&str> = batch_schema
                .fields()
                .iter()
                .map(|f| f.name().as_str())
                .collect();
            if batch_set != client_set || batch.num_columns() != client_cols.len() {
                return Err(IngestError::Invalid(format!(
                    "columns_mismatch: поля Arrow IPC {batch_set:?} не совпадают со списком {client_cols:?}"
                )));
            }
            if let Some(template) = template {
                let ordered =
                    self.cached_ordered_def(snapshot, template, Some(client_cols), true, 0)?;
                let schema = arrow_schema_for(&ordered)
                    .map_err(|err| IngestError::Unprocessable(format!("invalid_mapping: {err}")))?;
                let projected = project_to_schema(&batch, &schema)?;
                return Ok((projected, Some(metadata.schema_id_if_nonzero(template.id))));
            }
            let schema = ensure_ch_type_schema(batch.schema().as_ref())?;
            return project_to_schema(&batch, &schema).map(|b| (b, None));
        }

        if let Some(template) = template {
            let batch_schema = batch.schema();
            let present: BTreeSet<&str> = batch_schema
                .fields()
                .iter()
                .map(|f| f.name().as_str())
                .collect();
            let mapping_names: BTreeSet<&str> = template
                .columns
                .iter()
                .map(|c| c.ch_column.as_str())
                .collect();
            if !present.is_empty() && present.is_subset(&mapping_names) {
                let ordered_cols: Vec<ColumnMapping> = template
                    .columns
                    .iter()
                    .filter(|c| present.contains(c.ch_column.as_str()))
                    .cloned()
                    .collect();
                let ordered = Arc::new(SchemaDefinition {
                    columns: ordered_cols,
                    ..template.clone()
                });
                let schema = arrow_schema_for(&ordered)
                    .map_err(|err| IngestError::Unprocessable(format!("invalid_mapping: {err}")))?;
                let projected = project_to_schema(&batch, &schema)?;
                return Ok((projected, Some(metadata.schema_id_if_nonzero(template.id))));
            }
        }
        let schema = ensure_ch_type_schema(batch.schema().as_ref())?;
        let projected = project_to_schema(&batch, &schema)?;
        Ok((projected, None))
    }

    #[cfg(all(feature = "arrow", feature = "schemas"))]
    async fn normalize_json(
        &self,
        snapshot: &RuntimeSnapshot,
        push_cfg: Option<&PushSchemaRouteConfig>,
        columns: Option<Vec<String>>,
        metadata: &BatchMetadata,
        payload: &[u8],
    ) -> Result<(arrow_array::RecordBatch, Option<SchemaId>), IngestError> {
        if let Some(profile) = push_cfg.and_then(|p| p.registry.as_deref()) {
            let (sr, decoder, template, _) = self
                .prepare_sr_decoder(
                    snapshot,
                    push_cfg,
                    profile,
                    SchemaFormat::JsonSchema,
                    metadata,
                    payload,
                    None,
                )
                .await?;
            let RemoteDecoder::Json(js) = decoder.as_ref() else {
                return Err(IngestError::Unprocessable(
                    "invalid_mapping: декодер схемы не является JSON Schema".to_owned(),
                ));
            };
            let ordered =
                self.cached_ordered_def(snapshot, &template, columns.as_deref(), true, sr.id.0)?;
            let body: &[u8] =
                match resolve_framing(push_cfg, self.sr_wire_cfg(push_cfg), payload)?.1 {
                    Some((_, remainder)) => remainder,
                    None => payload,
                };
            let batch = js
                .decode_arrow_with_columns(&ordered, columns.as_deref(), body)
                .map_err(|err| map_decode_error(err, "json_decode"))?;
            return Ok((batch, Some(sr.id)));
        }

        // Локальный JSON-декодер без SR.
        let template =
            find_local_template(snapshot, push_cfg, metadata, Some(SchemaFormat::JsonSchema))?
                .ok_or_else(|| no_mapping_error(&metadata.stream))?;
        let ordered = self.cached_ordered_def(snapshot, template, columns.as_deref(), true, 0)?;
        let key = DecoderCacheKey {
            remote: false,
            generation: snapshot.schemas.generation.0,
            schema_id: template.id.0,
            mapping_id: template.id.0,
            mapping_version: template.version,
            columns_hash: columns_hash(&template.columns),
            message: String::new(),
        };
        let def = template.clone();
        let decoder = self.cached_decoder(key, LOCAL_DECODER_CACHE_LIMIT, move || {
            crate::sr_decoder::compile_pipeline_decoder_one(&def)
        })?;
        let RemoteDecoder::Json(js) = decoder.as_ref() else {
            return Err(IngestError::Unprocessable(
                "schema_format_mismatch: локальная схема не является JSON Schema".to_owned(),
            ));
        };
        let batch = js
            .decode_arrow_with_columns(&ordered, columns.as_deref(), payload)
            .map_err(|err| map_decode_error(err, "json_decode"))?;
        Ok((batch, Some(template.id)))
    }

    #[cfg(all(feature = "arrow", feature = "schemas"))]
    async fn normalize_avro(
        &self,
        snapshot: &RuntimeSnapshot,
        push_cfg: Option<&PushSchemaRouteConfig>,
        columns: Option<Vec<String>>,
        metadata: &BatchMetadata,
        payload: &[u8],
    ) -> Result<(arrow_array::RecordBatch, Option<SchemaId>), IngestError> {
        let wire_cfg = self.sr_wire_cfg(push_cfg);
        let (_, framed) = resolve_framing(push_cfg, wire_cfg, payload)?;
        if let Some(profile) = push_cfg.and_then(|p| p.registry.as_deref()) {
            let (sr, decoder, template, _) = self
                .prepare_sr_decoder(
                    snapshot,
                    push_cfg,
                    profile,
                    SchemaFormat::Avro,
                    metadata,
                    payload,
                    None,
                )
                .await?;
            let batch = match framed.map(|(_, remainder)| remainder) {
                Some(remainder) => decoder.decode_framed(remainder),
                None => decoder.decode_unframed(payload),
            }
            .map_err(|err| map_decode_error(err, "avro_decode"))?;
            let ordered =
                self.cached_ordered_def(snapshot, &template, columns.as_deref(), true, sr.id.0)?;
            let schema = arrow_schema_for(&ordered)
                .map_err(|err| IngestError::Unprocessable(format!("invalid_mapping: {err}")))?;
            return project_to_schema(&batch, &schema).map(|b| (b, Some(sr.id)));
        }

        // Локальный Avro без SR.
        let req_schema_id = framed
            .map(|(id, _)| SchemaId(u64::from(id)))
            .or(Some(metadata.schema_id));
        let template = find_local_template_with_schema_id(
            snapshot,
            push_cfg,
            metadata,
            req_schema_id,
            Some(SchemaFormat::Avro),
        )?
        .ok_or_else(|| no_mapping_error(&metadata.stream))?;
        let decoder = self.local_decoder(snapshot, template)?;
        let batch = match framed.map(|(_, remainder)| remainder) {
            Some(remainder) => decoder.decode_framed(remainder),
            None => decoder.decode_unframed(payload),
        }
        .map_err(|err| map_decode_error(err, "avro_decode"))?;
        let ordered = self.cached_ordered_def(snapshot, template, columns.as_deref(), true, 0)?;
        let schema = arrow_schema_for(&ordered)
            .map_err(|err| IngestError::Unprocessable(format!("invalid_mapping: {err}")))?;
        project_to_schema(&batch, &schema).map(|b| (b, Some(template.id)))
    }

    #[cfg(all(feature = "arrow", feature = "schemas"))]
    async fn normalize_protobuf(
        &self,
        snapshot: &RuntimeSnapshot,
        push_cfg: Option<&PushSchemaRouteConfig>,
        columns: Option<Vec<String>>,
        metadata: &BatchMetadata,
        payload: &[u8],
    ) -> Result<(arrow_array::RecordBatch, Option<SchemaId>), IngestError> {
        let wire_cfg = self.sr_wire_cfg(push_cfg);
        let (_, framed) = resolve_framing(push_cfg, wire_cfg, payload)?;
        let indexes = match framed {
            Some((_, remainder)) => {
                let (idx, _) = parse_protobuf_message_indexes(remainder).map_err(|err| {
                    IngestError::Invalid(format!("invalid_message_indexes: {err}"))
                })?;
                Some(idx)
            }
            None => None,
        };

        if let Some(profile) = push_cfg.and_then(|p| p.registry.as_deref()) {
            let (sr, decoder, template, _) = self
                .prepare_sr_decoder(
                    snapshot,
                    push_cfg,
                    profile,
                    SchemaFormat::Protobuf,
                    metadata,
                    payload,
                    indexes.clone(),
                )
                .await?;
            let batch = match framed.map(|(_, remainder)| remainder) {
                Some(remainder) => decoder.decode_framed(remainder),
                None => decoder.decode_unframed(payload),
            }
            .map_err(|err| map_decode_error(err, "protobuf_decode"))?;
            let ordered =
                self.cached_ordered_def(snapshot, &template, columns.as_deref(), true, sr.id.0)?;
            let schema = arrow_schema_for(&ordered)
                .map_err(|err| IngestError::Unprocessable(format!("invalid_mapping: {err}")))?;
            return project_to_schema(&batch, &schema).map(|b| (b, Some(sr.id)));
        }

        let req_schema_id = framed
            .map(|(id, _)| SchemaId(u64::from(id)))
            .or(Some(metadata.schema_id));
        let template = find_local_template_with_schema_id(
            snapshot,
            push_cfg,
            metadata,
            req_schema_id,
            Some(SchemaFormat::Protobuf),
        )?
        .ok_or_else(|| no_mapping_error(&metadata.stream))?;
        let decoder = self.local_decoder(snapshot, template)?;
        let batch = match framed.map(|(_, remainder)| remainder) {
            Some(remainder) => decoder.decode_framed(remainder),
            None => decoder.decode_unframed(payload),
        }
        .map_err(|err| map_decode_error(err, "protobuf_decode"))?;
        let ordered = self.cached_ordered_def(snapshot, template, columns.as_deref(), true, 0)?;
        let schema = arrow_schema_for(&ordered)
            .map_err(|err| IngestError::Unprocessable(format!("invalid_mapping: {err}")))?;
        project_to_schema(&batch, &schema).map(|b| (b, Some(template.id)))
    }

    #[cfg(all(feature = "arrow", feature = "schemas"))]
    fn local_decoder(
        &self,
        snapshot: &RuntimeSnapshot,
        template: &SchemaDefinition,
    ) -> Result<Arc<RemoteDecoder>, IngestError> {
        let key = DecoderCacheKey {
            remote: false,
            generation: snapshot.schemas.generation.0,
            schema_id: template.id.0,
            mapping_id: template.id.0,
            mapping_version: template.version,
            columns_hash: columns_hash(&template.columns),
            message: String::new(),
        };
        let def = template.clone();
        self.cached_decoder(key, LOCAL_DECODER_CACHE_LIMIT, move || {
            crate::sr_decoder::compile_pipeline_decoder_one(&def)
        })
    }

    #[cfg(all(feature = "arrow", feature = "schemas"))]
    fn sr_wire_cfg(
        &self,
        push_cfg: Option<&PushSchemaRouteConfig>,
    ) -> Option<crate::sr_config::KafkaSchemaWireFormat> {
        let profile = push_cfg?.registry.as_deref()?;
        self.configs.get(profile).map(|c| c.wire_format)
    }

    #[cfg(all(feature = "arrow", feature = "schemas"))]
    #[allow(clippy::type_complexity, clippy::too_many_arguments)]
    async fn prepare_sr_decoder(
        &self,
        snapshot: &RuntimeSnapshot,
        push_cfg: Option<&PushSchemaRouteConfig>,
        profile: &str,
        expected_format: SchemaFormat,
        metadata: &BatchMetadata,
        payload: &[u8],
        indexes: Option<Vec<u32>>,
    ) -> Result<
        (
            std::sync::Arc<crate::schema_registry::RegistrySchema>,
            Arc<RemoteDecoder>,
            SchemaDefinition,
            u64,
        ),
        IngestError,
    > {
        use crate::schema_registry::SchemaRegistry as _;

        let client = self
            .clients
            .get(profile)
            .cloned()
            .ok_or(IngestError::Unavailable)?;
        let default_cfg = crate::KafkaSchemaRegistryConfig::default();
        let sr_cfg = self.configs.get(profile).unwrap_or(&default_cfg);
        let (_, framed) = resolve_framing(push_cfg, Some(sr_cfg.wire_format), payload)?;
        let sr_id_u64 = if let Some((id, _)) = framed {
            u64::from(id)
        } else if metadata.schema_id.0 != 0 {
            metadata.schema_id.0
        } else if let Some(default_id) = push_cfg.and_then(|p| p.default_schema_id) {
            default_id
        } else {
            return Err(IngestError::Invalid(
                "schema_id_required: не указан schema_id ни в заголовке/Confluent, ни по умолчанию"
                    .to_owned(),
            ));
        };
        let sr_id_u32 = u32::try_from(sr_id_u64)
            .map_err(|_| IngestError::Invalid(format!("invalid_schema_id: {sr_id_u64} > u32")))?;
        let sr = client
            .schema_by_id(sr_id_u32)
            .await
            .map_err(|err| map_sr_error(&err, sr_id_u64))?;
        if sr.format != expected_format {
            return Err(IngestError::Unprocessable(format!(
                "schema_format_mismatch: для push-формата ожидалась схема {expected_format:?}, а SR вернула {:?}",
                sr.format
            )));
        }
        let references = if sr.references.is_empty() {
            Vec::new()
        } else {
            client
                .resolve_references(&sr)
                .await
                .map_err(|err| map_sr_error(&err, sr_id_u64))?
        };
        let record_name = match sr.format {
            SchemaFormat::Protobuf => {
                let root = sr.definition.to_string();
                let refs = references.clone();
                let idx = indexes.clone();
                Some(
                    resolve_registry_message_name(&root, &refs, idx.as_deref()).map_err(|err| {
                        match err {
                            CodecError::Decode(msg) => {
                                IngestError::Invalid(format!("invalid_message_indexes: {msg}"))
                            }
                            other => IngestError::Unprocessable(format!(
                                "invalid_schema_definition: схема {}: {other}",
                                sr.id.0
                            )),
                        }
                    })?,
                )
            }
            SchemaFormat::Avro => crate::sr_decoder::avro_record_name(&sr.definition),
            SchemaFormat::JsonSchema => crate::sr_decoder::json_record_name(&sr.definition),
        };
        let derived = derive_subject_or_err(&metadata.stream, sr_cfg, record_name.as_deref())?;
        let subject = push_cfg
            .and_then(|p| p.subject.clone())
            .unwrap_or(derived.clone());
        let template = crate::sr_decoder::select_push_mapping_template(
            snapshot,
            Some(sr.format),
            Some(&subject),
            push_cfg.and_then(|p| p.mapping_schema_id).map(SchemaId),
            Some(sr.id),
        )
        .map_err(|err| map_template_err(&err))?;

        let temp_def = SchemaDefinition {
            id: sr.id,
            generation: snapshot.schemas.generation,
            format: sr.format,
            subject: sr.subject.as_ref().map_or(derived, |s| s.to_string()),
            version: sr.version.unwrap_or(0),
            definition: sr.definition.to_string(),
            columns: template.columns.clone(),
        };
        let key = DecoderCacheKey {
            remote: true,
            generation: snapshot.schemas.generation.0,
            schema_id: sr.id.0,
            mapping_id: template.id.0,
            mapping_version: template.version,
            columns_hash: columns_hash(&temp_def.columns),
            message: record_name.unwrap_or_default(),
        };
        let max_entries = sr_cfg.decoder_cache_max_entries;
        let decoder = self.cached_decoder(key, max_entries, move || {
            crate::sr_decoder::compile_remote_decoder(temp_def, references, indexes)
        })?;
        Ok((sr, decoder, template.clone(), sr_id_u64))
    }
}

// Небольшие внутренние расширения типов из rouse-core без изменения внешних крейтов.
fn check_raw_columns(columns: Option<&[String]>) -> Result<(), IngestError> {
    if let Some(cols) = columns {
        super::validate_column_names(cols)
            .map_err(|err| IngestError::Invalid(format!("invalid_columns: {err}")))?;
    }
    Ok(())
}

fn raw_values_passthrough(
    columns: Option<Vec<String>>,
    mut metadata: BatchMetadata,
    payload: Bytes,
) -> Result<NormalizedPush, IngestError> {
    check_raw_columns(columns.as_deref())?;
    let trimmed = trim_values_chunk(&payload);
    if trimmed.is_empty() || trimmed.first() != Some(&b'(') || trimmed.last() != Some(&b')') {
        return Err(IngestError::Invalid(
            "invalid_values_tuples: ожидаются только кортежи `(…),(…)` без SQL-префикса INSERT … VALUES"
                .to_owned(),
        ));
    }
    let start = trimmed.as_ptr() as usize - payload.as_ptr() as usize;
    let body = payload.slice(start..start + trimmed.len());
    metadata.format = PayloadFormat::RawBytes;
    metadata.compression = Compression::None;
    metadata.uncompressed_bytes = body.len() as u64;
    Ok(NormalizedPush {
        metadata,
        payload: body,
        columns: columns.unwrap_or_default(),
        body_kind: BodyKind::ValuesTuples,
    })
}

fn raw_passthrough(
    input: PushInputFormat,
    columns: Option<Vec<String>>,
    mut metadata: BatchMetadata,
    payload: Bytes,
) -> Result<NormalizedPush, IngestError> {
    check_raw_columns(columns.as_deref())?;
    let (format, columns_out) = match input {
        PushInputFormat::RowBinary => (PayloadFormat::RowBinary, columns.unwrap_or_default()),
        PushInputFormat::JsonEachRow => {
            let first = payload.iter().find(|b| !b.is_ascii_whitespace());
            match first {
                Some(b'{') => {}
                Some(b'[') => {
                    return Err(IngestError::Invalid(
                        "invalid_json_each_row: JSON-массив не поддерживается в raw-режиме; шлите NDJSON по одному объекту в строке или включите schema_validation = true"
                            .to_owned(),
                    ));
                }
                _ => {
                    return Err(IngestError::Invalid(
                        "invalid_json_each_row: первым непробельным байтом должен быть `{` (ожидается NDJSON)"
                            .to_owned(),
                    ));
                }
            }
            (PayloadFormat::JsonEachRow, columns.unwrap_or_default())
        }
        PushInputFormat::ArrowIpc => (PayloadFormat::ArrowIpc, Vec::new()),
        PushInputFormat::Native => (PayloadFormat::Native, Vec::new()),
        PushInputFormat::Values => {
            return raw_values_passthrough(columns, metadata, payload);
        }
        PushInputFormat::Avro | PushInputFormat::Protobuf => {
            return Err(IngestError::Unprocessable(
                "schema_validation_required: для avro/protobuf требуется routes.<stream>.schema_validation = true"
                    .to_owned(),
            ));
        }
        PushInputFormat::RawLines => {
            return Err(IngestError::Unprocessable(
                "unsupported_raw_body: сырые строки/CSV без схемы не являются форматом ClickHouse INSERT; используйте X-Rouse-Format: values для кортежей `(…)` или включите schema_validation = true"
                    .to_owned(),
            ));
        }
    };
    metadata.format = format;
    metadata.compression = Compression::None;
    metadata.uncompressed_bytes = payload.len() as u64;
    Ok(NormalizedPush {
        metadata,
        payload,
        columns: columns_out,
        body_kind: BodyKind::Standard,
    })
}

#[cfg(all(feature = "arrow", feature = "schemas"))]
trait PushTemplateExt {
    fn columns_hash_xor(&self) -> u64;
}
#[cfg(all(feature = "arrow", feature = "schemas"))]
impl PushTemplateExt for SchemaDefinition {
    fn columns_hash_xor(&self) -> u64 {
        columns_hash(&self.columns)
    }
}

#[cfg(all(feature = "arrow", feature = "schemas"))]
trait MetadataExt {
    fn schema_id_if_nonzero(&self, default: SchemaId) -> SchemaId;
}
#[cfg(all(feature = "arrow", feature = "schemas"))]
impl MetadataExt for BatchMetadata {
    fn schema_id_if_nonzero(&self, default: SchemaId) -> SchemaId {
        if self.schema_id.0 != 0 {
            self.schema_id
        } else {
            default
        }
    }
}

#[cfg(all(feature = "arrow", feature = "schemas"))]
fn columns_hash(columns: &[ColumnMapping]) -> u64 {
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    for col in columns {
        col.source_path.hash(&mut hasher);
        col.ch_column.hash(&mut hasher);
        col.ch_type.hash(&mut hasher);
        col.nullable.hash(&mut hasher);
    }
    hasher.finish()
}

#[cfg(all(feature = "arrow", feature = "schemas"))]
fn build_ordered_def(
    template: &SchemaDefinition,
    client_columns: Option<&[String]>,
    named_canonical: bool,
) -> Result<SchemaDefinition, IngestError> {
    let Some(client_cols) = client_columns else {
        return Ok(template.clone());
    };
    if client_cols.is_empty() {
        return Err(IngestError::Invalid(
            "columns_mismatch: список колонок пуст".to_owned(),
        ));
    }
    let mut seen = BTreeSet::new();
    let mut client_order = Vec::with_capacity(client_cols.len());
    for name in client_cols {
        if !seen.insert(name.as_str()) {
            return Err(IngestError::Invalid(format!(
                "columns_mismatch: дубликат колонки {name:?} в списке"
            )));
        }
        let found = template
            .columns
            .iter()
            .find(|c| &c.ch_column == name)
            .ok_or_else(|| {
                IngestError::Invalid(format!(
                    "unknown_column: колонка {name:?} отсутствует в маппинге"
                ))
            })?;
        client_order.push(found.clone());
    }
    let ordered_columns = if named_canonical {
        template
            .columns
            .iter()
            .filter(|c| seen.contains(c.ch_column.as_str()))
            .cloned()
            .collect()
    } else {
        client_order
    };
    Ok(SchemaDefinition {
        columns: ordered_columns,
        ..template.clone()
    })
}

#[cfg(all(feature = "arrow", feature = "schemas"))]
fn project_to_schema(
    batch: &arrow_array::RecordBatch,
    target: &SchemaRef,
) -> Result<arrow_array::RecordBatch, IngestError> {
    let batch_schema = batch.schema();
    let mut arrays = Vec::with_capacity(target.fields().len());
    for field in target.fields() {
        let idx = batch_schema.index_of(field.name()).map_err(|_| {
            IngestError::Invalid(format!(
                "columns_mismatch: в декодированном батче отсутствует колонка {:?}",
                field.name()
            ))
        })?;
        let actual_field = batch_schema.field(idx);
        if actual_field.data_type() != field.data_type() {
            return Err(IngestError::Invalid(format!(
                "schema_mismatch: колонка {:?}: ожидался тип {:?}, получен {:?}",
                field.name(),
                field.data_type(),
                actual_field.data_type()
            )));
        }
        arrays.push(batch.column(idx).clone());
    }
    arrow_array::RecordBatch::try_new(target.clone(), arrays)
        .map_err(|err| IngestError::Invalid(format!("schema_mismatch: {err}")))
}

#[cfg(all(feature = "arrow", feature = "schemas"))]
fn ensure_ch_type_schema(schema: &Schema) -> Result<SchemaRef, IngestError> {
    let mut fields = Vec::with_capacity(schema.fields().len());
    for field in schema.fields() {
        if field.metadata().contains_key(CH_TYPE_METADATA_KEY) {
            fields.push(field.as_ref().clone());
        } else {
            let ty = field_ch_type(field.as_ref())
                .map_err(|err| IngestError::Invalid(format!("schema_mismatch: {err}")))?;
            fields.push(
                field.as_ref().clone().with_metadata(
                    [(CH_TYPE_METADATA_KEY.to_owned(), ty.to_string())]
                        .into_iter()
                        .collect(),
                ),
            );
        }
    }
    Ok(Arc::new(Schema::new(fields)))
}

#[cfg(all(feature = "arrow", feature = "schemas"))]
fn find_local_template<'a>(
    snapshot: &'a RuntimeSnapshot,
    push_cfg: Option<&PushSchemaRouteConfig>,
    metadata: &BatchMetadata,
    expected_format: Option<SchemaFormat>,
) -> Result<Option<&'a SchemaDefinition>, IngestError> {
    let req_id = if metadata.schema_id.0 != 0 {
        Some(metadata.schema_id)
    } else {
        None
    };
    find_local_template_with_schema_id(snapshot, push_cfg, metadata, req_id, expected_format)
}

#[cfg(all(feature = "arrow", feature = "schemas"))]
fn find_local_template_with_schema_id<'a>(
    snapshot: &'a RuntimeSnapshot,
    push_cfg: Option<&PushSchemaRouteConfig>,
    metadata: &BatchMetadata,
    req_schema_id: Option<SchemaId>,
    expected_format: Option<SchemaFormat>,
) -> Result<Option<&'a SchemaDefinition>, IngestError> {
    let subject = push_cfg
        .and_then(|p| p.subject.as_deref())
        .map(str::to_owned)
        .unwrap_or_else(|| format!("{}-value", metadata.stream));
    let mapping_id = push_cfg.and_then(|p| p.mapping_schema_id).map(SchemaId);
    match crate::sr_decoder::select_push_mapping_template(
        snapshot,
        expected_format,
        Some(&subject),
        mapping_id,
        req_schema_id,
    ) {
        Ok(def) => Ok(Some(def)),
        Err(err) => {
            if mapping_id.is_some() || err.starts_with("schema_format_mismatch:") {
                Err(map_template_err(&err))
            } else {
                Ok(None)
            }
        }
    }
}

#[cfg(all(feature = "arrow", feature = "schemas"))]
fn derive_subject_or_err(
    stream: &str,
    sr_cfg: &crate::KafkaSchemaRegistryConfig,
    record_name: Option<&str>,
) -> Result<String, IngestError> {
    crate::sr_decoder::derive_subject(stream, sr_cfg, record_name)
        .map_err(|err| IngestError::Unprocessable(with_error_code(&err, "no_mapping")))
}

#[cfg(all(feature = "arrow", feature = "schemas"))]
type FramingResolution<'a> = (PushWireFormat, Option<(u32, &'a [u8])>);

#[cfg(all(feature = "arrow", feature = "schemas"))]
fn resolve_framing<'a>(
    push_cfg: Option<&PushSchemaRouteConfig>,
    sr_wire: Option<crate::sr_config::KafkaSchemaWireFormat>,
    payload: &'a [u8],
) -> Result<FramingResolution<'a>, IngestError> {
    let mode = match push_cfg.and_then(|p| p.wire_format) {
        Some(explicit) => explicit,
        None => match sr_wire {
            Some(kafka_mode) => match kafka_mode {
                crate::sr_config::KafkaSchemaWireFormat::Off => PushWireFormat::Off,
                crate::sr_config::KafkaSchemaWireFormat::Auto => PushWireFormat::Auto,
                crate::sr_config::KafkaSchemaWireFormat::Required => PushWireFormat::Required,
            },
            None => PushWireFormat::Off,
        },
    };
    if mode != PushWireFormat::Off && payload.first() == Some(&0x00) {
        let (id, remainder) = parse_confluent_header(payload)
            .map_err(|err| IngestError::Invalid(format!("invalid_confluent_header: {err}")))?;
        return Ok((mode, Some((id, remainder))));
    }
    if mode == PushWireFormat::Required {
        return Err(IngestError::Invalid(
            "invalid_confluent_header: маршрут требует Confluent wire-заголовок (0x00 + u32 BE id)"
                .to_owned(),
        ));
    }
    Ok((mode, None))
}

fn no_mapping_error(stream: &str) -> IngestError {
    IngestError::Unprocessable(format!(
        "no_mapping: не найден локальный шаблон маппинга колонок для потока {stream:?}"
    ))
}

#[cfg(all(feature = "arrow", feature = "schemas"))]
fn map_template_err(err: &str) -> IngestError {
    if err.starts_with("schema_format_mismatch:") || err.starts_with("invalid_mapping:") {
        IngestError::Unprocessable(err.to_owned())
    } else {
        IngestError::Unprocessable(with_error_code(err, "no_mapping"))
    }
}

#[cfg(all(feature = "arrow", feature = "schemas"))]
fn map_compile_error(err: CodecError) -> IngestError {
    match err {
        CodecError::Decode(msg) if msg.contains("индекс") || msg.contains("индексы") => {
            IngestError::Invalid(format!("invalid_message_indexes: {msg}"))
        }
        CodecError::Decode(msg) => IngestError::Invalid(format!("invalid_mapping: {msg}")),
        other => IngestError::Unprocessable(format!("invalid_mapping: {other}")),
    }
}

#[cfg(all(feature = "arrow", feature = "schemas"))]
fn map_decode_error(err: CodecError, default_code: &str) -> IngestError {
    match err {
        CodecError::Decode(msg) => IngestError::Invalid(with_error_code(&msg, default_code)),
        CodecError::TrailingBytes { .. } => IngestError::Invalid(format!("{default_code}: {err}")),
        CodecError::CompileSchema { .. } => {
            IngestError::Unprocessable(format!("invalid_mapping: {err}"))
        }
        CodecError::Validation(msg) => {
            IngestError::Unprocessable(with_error_code(&msg, "schema_validation_failed"))
        }
        other => IngestError::Invalid(format!("{default_code}: {other}")),
    }
}

#[cfg(all(feature = "arrow", feature = "schemas"))]
fn map_sr_error(err: &crate::schema_registry::SchemaRegistryError, schema_id: u64) -> IngestError {
    if err.is_not_found() {
        IngestError::Unprocessable(format!(
            "unknown_schema_id: схема {schema_id} не найдена в Schema Registry"
        ))
    } else if err.is_invalid_schema() {
        IngestError::Unprocessable(format!(
            "invalid_schema_definition: Schema Registry отклонила определение схемы {schema_id} ({})",
            sanitize_sr_detail(&err.to_string())
        ))
    } else {
        // Временные сетевые/5xx сбои и 401/403 конфига реестра — 503 + Retry-After, retry безопасен.
        IngestError::Unavailable
    }
}

#[cfg(all(feature = "arrow", feature = "schemas"))]
fn sanitize_sr_detail(raw: &str) -> String {
    let cleaned: Vec<&str> = raw
        .split_whitespace()
        .map(|token| {
            if token.contains("://") || token.contains('@') {
                "[redacted]"
            } else {
                token
            }
        })
        .collect();
    let joined = cleaned.join(" ");
    joined.chars().take(240).collect()
}

#[cfg(all(test, feature = "arrow", feature = "schemas"))]
mod tests {
    use std::collections::BTreeMap;

    use arrow_array::{StringArray, UInt64Array};
    use rouse_core::{
        BatchId, BundleHash, ColumnMapping, Generation, PoolConfig, PushSchemaRouteConfig,
        ReplicaConfig, RouteTarget, SchemaSnapshot, ShardPolicy, StreamRoute,
    };

    use super::*;
    use crate::schema_registry::{RegistryErrorKind, RegistryLookupKind, SchemaRegistryError};

    fn col(source: &str, target: &str, ty: &str, nullable: bool) -> ColumnMapping {
        ColumnMapping {
            source_path: source.to_owned(),
            ch_column: target.to_owned(),
            ch_type: ty.to_owned(),
            nullable,
        }
    }

    fn snapshot() -> RuntimeSnapshot {
        let mut pools = BTreeMap::new();
        pools.insert(
            "default".to_owned(),
            PoolConfig {
                replicas: vec![ReplicaConfig {
                    endpoint: "http://127.0.0.1:8123".to_owned(),
                    weight: 1,
                }],
                compression: Compression::None,
                max_in_flight: 1,
            },
        );
        let route = StreamRoute {
            storage: rouse_core::StorageBackend::Disk,
            push_schema: Some(PushSchemaRouteConfig {
                mapping_schema_id: Some(5),
                ..PushSchemaRouteConfig::default()
            }),
            default_pool: "default".to_owned(),
            policy: ShardPolicy::Explicit,
            shards: BTreeMap::new(),
            pools: pools.clone(),
            max_outbox_bytes: None,
            max_pending_batches: None,
            schema_validation: true,
            batching: None,
            durability: None,
        };
        let raw_route = StreamRoute {
            push_schema: Some(PushSchemaRouteConfig {
                mapping_schema_id: Some(5),
                raw_source_path: Some("id".to_owned()),
                ..PushSchemaRouteConfig::default()
            }),
            ..route.clone()
        };
        let mut streams = BTreeMap::new();
        streams.insert("db.events".to_owned(), route.clone());
        streams.insert("db.rawonly".to_owned(), raw_route);
        streams.insert(
            "db.unmapped".to_owned(),
            StreamRoute {
                push_schema: None,
                ..route
            },
        );
        let mut schemas = BTreeMap::new();
        schemas.insert(
            SchemaId(5),
            SchemaDefinition {
                id: SchemaId(5),
                generation: Generation(1),
                format: SchemaFormat::JsonSchema,
                subject: "db.events-value".to_owned(),
                version: 1,
                definition: r#"{"type":"object"}"#.to_owned(),
                columns: vec![
                    col("id", "id", "UInt64", false),
                    col("name", "name", "String", false),
                    col("opt", "opt", "Nullable(Int32)", true),
                ],
            },
        );
        RuntimeSnapshot {
            generation: Generation(1),
            bundle_hash: BundleHash::ZERO,
            routes: rouse_core::RouteSnapshot {
                generation: Generation(1),
                streams,
            },
            schemas: SchemaSnapshot {
                generation: Generation(1),
                schemas,
            },
            transforms: Vec::new(),
            created_at_unix_ms: 0,
        }
    }

    fn meta(stream: &str) -> BatchMetadata {
        BatchMetadata {
            batch_id: BatchId::new(),
            bundle_hash: BundleHash::ZERO,
            schema_id: SchemaId(0),
            schema_generation: Generation::INITIAL,
            route_generation: Generation::INITIAL,
            stream: stream.to_owned(),
            target: RouteTarget::DefaultPool,
            format: PayloadFormat::RawBytes,
            compression: Compression::None,
            row_count: 0,
            uncompressed_bytes: 0,
            created_at_unix_ms: 0,
            pinned_route: None,
        }
    }

    #[tokio::test]
    async fn native_passthrough_and_columns_rejected() {
        let snap = snapshot();
        let norm = PushNormalizer::new();
        let raw = Bytes::from_static(b"native-bytes");
        let NormalizedPush {
            metadata: m,
            payload: out,
            ..
        } = norm
            .normalize(
                &snap,
                PushInputFormat::Native,
                None,
                meta("db.events"),
                raw.clone(),
                &IngressConfig::default(),
            )
            .await
            .unwrap();
        assert_eq!(m.format, PayloadFormat::Native);
        assert_eq!(out, raw);

        let err = norm
            .normalize(
                &snap,
                PushInputFormat::Native,
                Some(vec!["id".to_owned()]),
                meta("db.events"),
                raw,
                &IngressConfig::default(),
            )
            .await
            .unwrap_err();
        assert!(
            matches!(err, IngestError::Invalid(ref s) if s.starts_with("columns_unsupported_for_native:"))
        );
    }

    #[cfg(feature = "clickhouse")]
    #[tokio::test]
    async fn rowbinary_client_order_and_decode_error() {
        use rouse_codec::clickhouse::encode_rowbinary;
        let snap = snapshot();
        let norm = PushNormalizer::new();
        let ordered_def = SchemaDefinition {
            columns: vec![
                col("name", "name", "String", false),
                col("id", "id", "UInt64", false),
            ],
            ..snapshot().schemas.schemas[&SchemaId(5)].clone()
        };
        let schema = arrow_schema_for(&ordered_def).unwrap();
        let batch = arrow_array::RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(StringArray::from(vec!["bob", "ann"])) as arrow_array::ArrayRef,
                Arc::new(UInt64Array::from(vec![9, 4])) as arrow_array::ArrayRef,
            ],
        )
        .unwrap();
        let rb = encode_rowbinary(&batch).unwrap();
        let NormalizedPush {
            metadata: m,
            payload,
            ..
        } = norm
            .normalize(
                &snap,
                PushInputFormat::RowBinary,
                Some(vec!["name".to_owned(), "id".to_owned()]),
                meta("db.events"),
                rb,
                &IngressConfig::default(),
            )
            .await
            .unwrap();
        assert_eq!(m.format, PayloadFormat::ArrowIpc);
        assert_eq!(m.row_count, 2);
        let decoded = decode_arrow_ipc(&payload).unwrap();
        assert_eq!(decoded.schema().field(0).name(), "name");
        assert_eq!(decoded.schema().field(1).name(), "id");
        assert_eq!(
            decoded
                .column(0)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap()
                .value(0),
            "bob"
        );
        assert_eq!(
            decoded
                .column(1)
                .as_any()
                .downcast_ref::<UInt64Array>()
                .unwrap()
                .value(1),
            4
        );

        let err = norm
            .normalize(
                &snap,
                PushInputFormat::RowBinary,
                Some(vec!["name".to_owned(), "id".to_owned()]),
                meta("db.events"),
                Bytes::from_static(b"\x01"),
                &IngressConfig::default(),
            )
            .await
            .unwrap_err();
        assert!(matches!(err, IngestError::Invalid(ref s) if s.starts_with("rowbinary_decode:")));
    }

    #[tokio::test]
    async fn json_named_positional_and_validation_errors() {
        let snap = snapshot();
        let norm = PushNormalizer::new();
        let cfg = IngressConfig::default();
        // Именованные объекты -> канонический порядок шаблона (id, name).
        let cols = vec!["name".to_owned(), "id".to_owned()];
        let NormalizedPush {
            metadata: m,
            payload: out,
            ..
        } = norm
            .normalize(
                &snap,
                PushInputFormat::JsonEachRow,
                Some(cols.clone()),
                meta("db.events"),
                Bytes::from_static(b"{\"id\": 3, \"name\": \"x\"}\n{\"id\": 4, \"name\": \"y\"}"),
                &cfg,
            )
            .await
            .unwrap();
        assert_eq!(m.row_count, 2);
        let batch = decode_arrow_ipc(&out).unwrap();
        assert_eq!(batch.schema().field(0).name(), "id");
        assert_eq!(batch.schema().field(1).name(), "name");

        // Позиционные массивы сопоставляются по client_columns, независимо от порядка mapping.
        let NormalizedPush { payload: out, .. } = norm
            .normalize(
                &snap,
                PushInputFormat::JsonEachRow,
                Some(cols),
                meta("db.events"),
                Bytes::from_static(br#"[["x", 3], ["y", 4]]"#),
                &cfg,
            )
            .await
            .unwrap();
        let batch = decode_arrow_ipc(&out).unwrap();
        assert_eq!(
            batch
                .column(0)
                .as_any()
                .downcast_ref::<UInt64Array>()
                .unwrap()
                .value(0),
            3
        );
        assert_eq!(
            batch
                .column(1)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap()
                .value(0),
            "x"
        );

        // Отсутствие объявленного ключа -> 400 missing_column.
        let err = norm
            .normalize(
                &snap,
                PushInputFormat::JsonEachRow,
                Some(cols_for(&["name"])),
                meta("db.events"),
                Bytes::from_static(b"{\"other\": 1}"),
                &cfg,
            )
            .await
            .unwrap_err();
        assert!(matches!(err, IngestError::Invalid(ref s) if s.starts_with("missing_column:")));

        // Длина массива != списку -> 400 columns_mismatch.
        let err = norm
            .normalize(
                &snap,
                PushInputFormat::JsonEachRow,
                Some(cols_for(&["name", "id"])),
                meta("db.events"),
                Bytes::from_static(br#"[["x"]]"#),
                &cfg,
            )
            .await
            .unwrap_err();
        assert!(matches!(err, IngestError::Invalid(ref s) if s.starts_with("columns_mismatch:")));
    }

    fn cols_for(items: &[&str]) -> Vec<String> {
        items.iter().map(|s| (*s).to_owned()).collect()
    }

    #[tokio::test]
    async fn raw_columns_and_no_mapping_errors() {
        let snap = snapshot();
        let norm = PushNormalizer::new();
        let cfg = IngressConfig::default();
        let NormalizedPush {
            metadata: m,
            payload: out,
            ..
        } = norm
            .normalize(
                &snap,
                PushInputFormat::RawLines,
                Some(cols_for(&["id", "name"])),
                meta("db.events"),
                Bytes::from_static(b"10,alpha\n20,beta\n"),
                &cfg,
            )
            .await
            .unwrap();
        assert_eq!(m.row_count, 2);
        let batch = decode_arrow_ipc(&out).unwrap();
        assert_eq!(
            batch
                .column(0)
                .as_any()
                .downcast_ref::<UInt64Array>()
                .unwrap()
                .value(1),
            20
        );

        // raw_source_path без списка колонок выбирает только одну колонку.
        let NormalizedPush {
            metadata: m,
            payload: out,
            ..
        } = norm
            .normalize(
                &snap,
                PushInputFormat::RawLines,
                None,
                meta("db.rawonly"),
                Bytes::from_static(b"77\n88\n"),
                &cfg,
            )
            .await
            .unwrap();
        assert_eq!(m.row_count, 2);
        let batch = decode_arrow_ipc(&out).unwrap();
        assert_eq!(batch.num_columns(), 1);
        assert_eq!(batch.schema().field(0).name(), "id");

        // raw без списка колонок на многоколоночном шаблоне -> columns_required 400.
        let err = norm
            .normalize(
                &snap,
                PushInputFormat::RawLines,
                None,
                meta("db.events"),
                Bytes::from_static(b"1,2\n"),
                &cfg,
            )
            .await
            .unwrap_err();
        assert!(matches!(err, IngestError::Invalid(ref s) if s.starts_with("columns_required:")));

        // Нет шаблона маппинга -> 422 no_mapping.
        let err = norm
            .normalize(
                &snap,
                PushInputFormat::RowBinary,
                None,
                meta("db.unmapped"),
                Bytes::from_static(b"\x01\x00\x00\x00"),
                &cfg,
            )
            .await
            .unwrap_err();
        assert!(matches!(err, IngestError::Unprocessable(ref s) if s.starts_with("no_mapping:")));
    }

    #[test]
    fn sr_errors_map_without_leaking_credentials() {
        let e1 = map_sr_error(
            &SchemaRegistryError::NotFound {
                kind: RegistryLookupKind::SchemaId,
            },
            17,
        );
        assert!(
            matches!(e1, IngestError::Unprocessable(ref s) if s.starts_with("unknown_schema_id:"))
        );

        let e2 = map_sr_error(
            &SchemaRegistryError::InvalidSchema {
                reason: "parse error".to_owned(),
            },
            18,
        );
        assert!(
            matches!(e2, IngestError::Unprocessable(ref s) if s.starts_with("invalid_schema_definition:"))
        );

        let e3 = map_sr_error(
            &SchemaRegistryError::Temporary {
                kind: RegistryErrorKind::Http5xx,
                detail: "http://user:pass@internal:8081 down".to_owned(),
            },
            19,
        );
        assert!(matches!(e3, IngestError::Unavailable));
        let s = format!("{e3:?}");
        assert!(!s.contains("user:pass"));

        let e4 = map_sr_error(
            &SchemaRegistryError::Fatal {
                kind: RegistryErrorKind::Unauthorized,
                detail: "http://u:secret@host/".to_owned(),
            },
            20,
        );
        assert!(matches!(e4, IngestError::Unavailable));

        // sanitize_sr_detail маскирует URL с credentials.
        let clean = sanitize_sr_detail("http://user:secret@host:8081/subject failed");
        assert!(!clean.contains("secret"));
    }
}
