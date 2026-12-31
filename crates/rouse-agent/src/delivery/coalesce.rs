//! Post-WAL coalescer: склейка кадров `ArrowIpc` и сырых кадров ClickHouse.
//!
//! Arrow кадры группируются по `(stream, target, pool/bucket, route_generation, output_format,
//! schema_fingerprint, limits_hash)` и приводятся к лексикографическому порядку колонок без
//! перестановки данных массивов. Сырые кадры (`Values`/`RowBinary`/`JSONEachRow`) группируются по
//! ТОЧНОМУ упорядоченному `raw_columns` (перестановка колонок в raw даёт другую группу, байты кадров
//! никогда не переставляются). Несовместимые или битые кадры возвращаются как `Direct` для одиночной
//! доставки/DLQ и никогда не смешиваются с открытой группой.

use std::collections::{HashMap, HashSet};
use std::hash::{Hash, Hasher};
use std::sync::Arc;
use std::time::Duration;

use arrow_array::{ArrayRef, RecordBatch};
use arrow_schema::{Field, Schema, SchemaRef};
use arrow_select::concat::concat_batches;
use bytes::{Bytes, BytesMut};
use rouse_codec::arrow::{decode_arrow_ipc, field_ch_type};
use rouse_codec::ch_type::CH_TYPE_METADATA_KEY;
use rouse_codec::clickhouse::encode_clickhouse_batch;
use rouse_codec::native_scan::{
    NativeBuildError, NativeColumnInput, NativeDataRef, NativeDisposition, NativeScanResult,
    NativeValueSpan, build_native_block, scan_native,
};
use rouse_core::{
    BatchId, BatchMetadata, Compression, Generation, PayloadFormat, PinnedRoute, RouteTarget,
};
use rouse_store::{BodyKind, OutboxEntry};
use tokio::time::Instant;

use crate::config::BatchingConfig;
use crate::egress::InsertFormat;
use crate::ingress::{trim_ndjson_chunk, trim_values_chunk};

const MERGED_TOKEN_DOMAIN: &[u8] = b"rouse-coalesce-v1\0";
const MERGED_RAW_TOKEN_DOMAIN: &[u8] = b"rouse-coalesce-raw-v1\0";
const MERGED_NATIVE_TOKEN_DOMAIN: &[u8] = b"rouse-coalesce-native-v1\0";
const NATIVE_SCHEMA_DOMAIN: &[u8] = b"rouse-coalesce-native-schema-v1\0";
const SCHEMA_FINGERPRINT_DOMAIN: &[u8] = b"rouse-coalesce-schema-v1\0";

/// Причина вытеснения открытой группы из буфера coalescer'а (метка `reason` метрики флашей).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum FlushReason {
    Rows,
    Bytes,
    Deadline,
    Pressure,
    Shutdown,
}

impl FlushReason {
    #[cfg(test)]
    pub(crate) const ALL: [Self; 5] = [
        Self::Rows,
        Self::Bytes,
        Self::Deadline,
        Self::Pressure,
        Self::Shutdown,
    ];

    pub(crate) const fn index(self) -> usize {
        match self {
            Self::Rows => 0,
            Self::Bytes => 1,
            Self::Deadline => 2,
            Self::Pressure => 3,
            Self::Shutdown => 4,
        }
    }

    #[cfg(test)]
    pub(crate) const fn as_str(self) -> &'static str {
        match self {
            Self::Rows => "rows",
            Self::Bytes => "bytes",
            Self::Deadline => "deadline",
            Self::Pressure => "pressure",
            Self::Shutdown => "shutdown",
        }
    }
}

/// Режим склейки кадра внутри группы.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(super) enum CoalesceMode {
    Arrow,
    RawValues,
    RawRowBinary,
    RawJsonEachRow,
    Native,
}

/// Эффективные пороги группы после применения `routes.<stream>.batching` поверх глобального
/// `[batching]`. Глобальные `max_open_groups` и `max_buffered_bytes` остаются общими потолками.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct EffectiveBatching {
    pub enabled: bool,
    pub max_rows: u64,
    pub max_bytes: u64,
    pub max_wait_ms: u64,
}

impl EffectiveBatching {
    pub(super) fn from_global(cfg: &BatchingConfig) -> Self {
        Self {
            enabled: cfg.enabled,
            max_rows: u64::try_from(cfg.max_rows).unwrap_or(u64::MAX).max(1),
            max_bytes: cfg.max_bytes.max(1).min(cfg.max_buffered_bytes.max(1)),
            max_wait_ms: cfg.max_wait_ms.max(1),
        }
    }

    pub(super) fn for_route(cfg: &BatchingConfig, route: Option<&rouse_core::StreamRoute>) -> Self {
        let ov = route.and_then(|r| r.batching.as_ref());
        Self {
            enabled: ov.and_then(|o| o.enabled).unwrap_or(cfg.enabled),
            max_rows: ov
                .and_then(|o| o.max_rows)
                .unwrap_or(u64::try_from(cfg.max_rows).unwrap_or(u64::MAX))
                .max(1),
            max_bytes: ov
                .and_then(|o| o.max_bytes)
                .unwrap_or(cfg.max_bytes)
                .max(1)
                .min(cfg.max_buffered_bytes.max(1)),
            max_wait_ms: ov
                .and_then(|o| o.max_wait_ms)
                .unwrap_or(cfg.max_wait_ms)
                .max(1),
        }
    }

    fn limits_hash(self) -> u64 {
        let mut hasher = std::collections::hash_map::DefaultHasher::new();
        (self.max_rows, self.max_bytes, self.max_wait_ms).hash(&mut hasher);
        hasher.finish()
    }
}

#[derive(Debug, Clone, Copy)]
struct GroupLimits {
    max_rows: u64,
    max_bytes: u64,
}

/// Возвращает `true` для сырых кадров, которые разрешено склеивать байтово.
pub(super) fn is_raw_batchable(entry: &OutboxEntry) -> bool {
    match entry.body_kind {
        BodyKind::ValuesTuples | BodyKind::ValuesTuplesInterpret => {
            entry.metadata.format == PayloadFormat::RawBytes
        }
        BodyKind::Standard => matches!(
            entry.metadata.format,
            PayloadFormat::RowBinary | PayloadFormat::JsonEachRow
        ),
    }
}

/// Ключ изоляции группы склейки. `RouteTarget` и `PayloadFormat` в `rouse-core` не реализуют
/// `Hash`, поэтому хеш считается вручную по стабильным числовым дискриминантам.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct CoalesceKey {
    table_base: String,
    target: RouteTarget,
    pinned_pool_id: String,
    pinned_bucket: Option<u32>,
    route_generation: Generation,
    output_format: PayloadFormat,
    schema_fingerprint: BatchId,
    mode: CoalesceMode,
    raw_columns: Arc<[String]>,
    limits_hash: u64,
    /// Эффективное `input_format_values_interpret_expressions` для `RawValues` групп:
    /// кадры с `0` и `1` не склеиваются между собой (разные режимы парсинга SQL-выражений).
    values_interpret: bool,
}

impl CoalesceKey {
    #[allow(clippy::too_many_arguments)]
    fn new(
        metadata: &BatchMetadata,
        mode: CoalesceMode,
        output_format: PayloadFormat,
        schema_fingerprint: BatchId,
        raw_columns: Arc<[String]>,
        limits_hash: u64,
        route_hint: Option<(String, Option<u32>)>,
        values_interpret: bool,
    ) -> Self {
        let (pool_id, bucket) = match &metadata.pinned_route {
            Some(pinned) => (pinned.pool_id.clone(), pinned.bucket),
            None => route_hint.unwrap_or_default(),
        };
        Self {
            table_base: metadata.stream.clone(),
            target: metadata.target,
            pinned_pool_id: pool_id,
            pinned_bucket: bucket,
            route_generation: metadata.route_generation,
            output_format,
            schema_fingerprint,
            mode,
            raw_columns,
            limits_hash,
            values_interpret,
        }
    }
}

impl Hash for CoalesceKey {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.table_base.hash(state);
        match self.target {
            RouteTarget::DefaultPool => 0u8.hash(state),
            RouteTarget::Shard(n) => {
                1u8.hash(state);
                n.hash(state);
            }
        }
        self.pinned_pool_id.hash(state);
        self.pinned_bucket.hash(state);
        self.route_generation.hash(state);
        match self.output_format {
            PayloadFormat::ArrowIpc => 0u8.hash(state),
            PayloadFormat::Native => 1u8.hash(state),
            PayloadFormat::RowBinary => 2u8.hash(state),
            PayloadFormat::JsonEachRow => 3u8.hash(state),
            PayloadFormat::RawBytes => 4u8.hash(state),
        }
        self.schema_fingerprint.hash(state);
        self.mode.hash(state);
        self.raw_columns.hash(state);
        self.limits_hash.hash(state);
        self.values_interpret.hash(state);
    }
}

/// Декодированный и приведённый к каноническому порядку колонок Arrow батч.
pub(super) struct CanonicalArrow {
    fingerprint: BatchId,
    schema: SchemaRef,
    columns: Arc<[String]>,
    batch: RecordBatch,
}

pub(super) fn append_len_prefixed(out: &mut Vec<u8>, bytes: &[u8]) {
    out.extend_from_slice(&(bytes.len() as u64).to_le_bytes());
    out.extend_from_slice(bytes);
}

/// Переставляет колонки батча по возрастанию имени и создаёт каноническую `SchemaRef`,
/// в полях которой оставлена только метадата `CH_TYPE_METADATA_KEY` с канонической строкой типа.
/// Клонирование `ArrayRef` (`Arc`) не копирует данные колонок.
pub(super) fn canonicalize_record_batch(batch: &RecordBatch) -> Result<CanonicalArrow, String> {
    if batch.num_columns() == 0 {
        return Err("Arrow батч без колонок не поддерживается".to_owned());
    }
    let schema_ref = batch.schema();
    let fields = schema_ref.fields();
    let mut order: Vec<usize> = (0..fields.len()).collect();
    order.sort_by(|&a, &b| fields[a].name().as_bytes().cmp(fields[b].name().as_bytes()));

    let mut seen = HashSet::with_capacity(order.len());
    let mut descriptors: Vec<(String, String, String, bool)> = Vec::with_capacity(order.len());
    for &idx in &order {
        let field = &fields[idx];
        if !seen.insert(field.name().clone()) {
            return Err(format!(
                "дубликат имени колонки {:?} в Arrow батче",
                field.name()
            ));
        }
        let ch_type = field_ch_type(field).map_err(|err| {
            format!(
                "не удалось определить CH тип колонки {:?}: {err}",
                field.name()
            )
        })?;
        descriptors.push((
            field.name().clone(),
            ch_type.to_string(),
            format!("{:?}", field.data_type()),
            field.is_nullable(),
        ));
    }

    let mut material = Vec::with_capacity(128 + descriptors.len() * 32);
    material.extend_from_slice(SCHEMA_FINGERPRINT_DOMAIN);
    for (name, ch_type, dt_tag, nullable) in &descriptors {
        append_len_prefixed(&mut material, name.as_bytes());
        append_len_prefixed(&mut material, ch_type.as_bytes());
        append_len_prefixed(&mut material, dt_tag.as_bytes());
        material.push(u8::from(*nullable));
    }
    let fingerprint = BatchId::from_dedup_key(&material);

    let canonical_fields: Vec<Field> = descriptors
        .iter()
        .zip(order.iter())
        .map(|((name, ch_type, _, nullable), &idx)| {
            Field::new(name.as_str(), fields[idx].data_type().clone(), *nullable).with_metadata(
                [(CH_TYPE_METADATA_KEY.to_owned(), ch_type.clone())]
                    .into_iter()
                    .collect(),
            )
        })
        .collect();
    let schema = Arc::new(Schema::new(canonical_fields));
    let columns: Arc<[String]> = descriptors
        .into_iter()
        .map(|(name, _, _, _)| name)
        .collect::<Vec<_>>()
        .into();
    let arrays: Vec<ArrayRef> = order.iter().map(|&idx| batch.column(idx).clone()).collect();
    let canonical_batch = RecordBatch::try_new(schema.clone(), arrays)
        .map_err(|err| format!("не удалось собрать канонический RecordBatch: {err}"))?;

    Ok(CanonicalArrow {
        fingerprint,
        schema,
        columns,
        batch: canonical_batch,
    })
}

enum GroupPayload {
    Arrow {
        canonical_schema: SchemaRef,
        batches: Vec<RecordBatch>,
    },
    Raw,
    Native(NativeGroupData),
}

/// Сегментные дескрипторы участников одной Native-группы в каноническом (отсортированном) порядке колонок.
///
/// Не копирует сами данные значений: хранит `Bytes`-ссылки на исходные пакеты участников и диапазоны спанов.
/// Освобождается вместе с `FlushedGroup`/`SplitLayout` по завершении задачи доставки группы.
#[derive(Clone)]
pub(super) struct NativeGroupData {
    headers: Vec<Bytes>,
    payloads: Vec<Bytes>,
    /// `spans_by_col[col_idx][entry_idx]` = спаны этой колонки по всем блокам участника в их порядке.
    spans_by_col: Vec<Vec<Vec<NativeValueSpan>>>,
    rows: Vec<u64>,
}

fn native_fingerprint(buf: &[u8], scan: &NativeScanResult) -> BatchId {
    let mut material = Vec::with_capacity(64);
    material.extend_from_slice(NATIVE_SCHEMA_DOMAIN);
    if let Some(first) = scan.blocks.first() {
        for col in &first.columns {
            let name = buf.get(col.name.clone()).unwrap_or(&[]);
            let ty = buf.get(col.ch_type.clone()).unwrap_or(&[]);
            append_len_prefixed(&mut material, name);
            append_len_prefixed(&mut material, ty);
        }
    }
    BatchId::from_dedup_key(&material)
}

fn native_col_names(buf: &[u8], scan: &NativeScanResult) -> Vec<String> {
    scan.blocks
        .first()
        .map(|b| {
            b.columns
                .iter()
                .map(|c| {
                    String::from_utf8_lossy(buf.get(c.name.clone()).unwrap_or(&[])).into_owned()
                })
                .collect()
        })
        .unwrap_or_default()
}

impl NativeGroupData {
    fn from_scan(entry: &OutboxEntry, scan: &NativeScanResult) -> Self {
        let mut s = Self {
            headers: Vec::new(),
            payloads: Vec::new(),
            spans_by_col: Vec::new(),
            rows: Vec::new(),
        };
        if let Some(first) = scan.blocks.first() {
            s.headers = first
                .columns
                .iter()
                .map(|c| entry.payload.slice(c.header.clone()))
                .collect();
            for _ in 0..first.columns.len() {
                s.spans_by_col.push(Vec::new());
            }
        }
        s.append(&entry.payload, scan);
        s
    }

    fn append(&mut self, payload: &Bytes, scan: &NativeScanResult) {
        self.payloads.push(payload.clone());
        self.rows.push(scan.total_rows);
        for (c, col_spans) in self.spans_by_col.iter_mut().enumerate() {
            let mut per_blocks: Vec<NativeValueSpan> = Vec::with_capacity(scan.blocks.len());
            for blk in &scan.blocks {
                if let Some(col) = blk.columns.get(c) {
                    per_blocks.push(col.span.clone());
                }
            }
            col_spans.push(per_blocks);
        }
    }

    /// Собирает валидный одноблочный Native-пакет из участников диапазона `[i, j)`.
    fn build_range(&self, i: usize, j: usize) -> Result<(Bytes, u64), NativeBuildError> {
        if i >= j || j > self.rows.len() {
            return Err(NativeBuildError::OutOfBounds);
        }
        let num_rows = self.rows[i..j]
            .iter()
            .try_fold(0u64, |acc, &r| acc.checked_add(r))
            .ok_or(NativeBuildError::Overflow)?;
        let mut inputs: Vec<NativeColumnInput<'_>> = Vec::with_capacity(self.headers.len());
        for c in 0..self.headers.len() {
            let Some(header) = self.headers.get(c) else {
                return Err(NativeBuildError::OutOfBounds);
            };
            let mut segments: Vec<NativeDataRef<'_>> = Vec::new();
            if let Some(by_entry) = self.spans_by_col.get(c) {
                for k in i..j {
                    let payload = self
                        .payloads
                        .get(k)
                        .map(Bytes::as_ref)
                        .ok_or(NativeBuildError::OutOfBounds)?;
                    if let Some(block_spans) = by_entry.get(k) {
                        for sp in block_spans {
                            segments.push(NativeDataRef {
                                buf: payload,
                                span: sp,
                            });
                        }
                    }
                }
            }
            inputs.push(NativeColumnInput {
                header: header.as_ref(),
                segments,
            });
        }
        build_native_block(num_rows, &inputs).map(|b| (b, num_rows))
    }
}

/// Группа кадров, извлечённая из буфера открытых групп и готовая к слиянию.
pub(super) struct FlushedGroup {
    mode: CoalesceMode,
    columns: Arc<[String]>,
    entries: Vec<OutboxEntry>,
    payload: GroupPayload,
    pub(super) reason: FlushReason,
}

impl FlushedGroup {
    /// Исходные записи группы (для учёта `pending_ids`, курсора и fallback).
    pub(super) fn entries(&self) -> &[OutboxEntry] {
        &self.entries
    }

    /// Число колонок канонического порядка (для диагностики/тестов).
    #[cfg(test)]
    pub(super) fn column_count(&self) -> usize {
        self.columns.len()
    }

    fn known_and_unknown_rows(&self) -> (u64, usize) {
        let mut rows = 0u64;
        let mut unknown = 0usize;
        for entry in &self.entries {
            if entry.metadata.row_count == 0 {
                unknown += 1;
            } else {
                rows = rows.saturating_add(entry.metadata.row_count);
            }
        }
        (rows, unknown)
    }

    fn columns_opt(&self) -> Option<Arc<[String]>> {
        if self.columns.is_empty() {
            None
        } else {
            Some(self.columns.clone())
        }
    }

    /// Сливает все кадры группы в единый ClickHouse payload. При любой ошибке возвращает
    /// исходные `entries` нетронутыми (`Err`), чтобы вызывающий цикл отправил их поодиночке.
    pub(super) fn encode(
        &self,
        output_format: PayloadFormat,
    ) -> Result<MergedUnitData, Vec<OutboxEntry>> {
        let entries = &self.entries;
        if entries.is_empty() {
            return Err(entries.clone());
        }

        let merged_id = if entries.len() == 1 {
            entries[0].metadata.batch_id
        } else {
            let mut ids: Vec<[u8; 16]> = entries
                .iter()
                .map(|entry| *entry.metadata.batch_id.as_bytes())
                .collect();
            ids.sort_unstable();
            let domain: &[u8] = match self.mode {
                CoalesceMode::Arrow => MERGED_TOKEN_DOMAIN,
                CoalesceMode::Native => MERGED_NATIVE_TOKEN_DOMAIN,
                _ => MERGED_RAW_TOKEN_DOMAIN,
            };
            let mut material =
                Vec::with_capacity(domain.len() + self.columns.len() * 16 + ids.len() * 16 + 32);
            material.extend_from_slice(domain);
            for name in self.columns.iter() {
                append_len_prefixed(&mut material, name.as_bytes());
            }
            for id in &ids {
                material.extend_from_slice(id);
            }
            BatchId::from_dedup_key(&material)
        };

        let mut rep = &entries[0];
        for entry in entries {
            if entry.sequence < rep.sequence {
                rep = entry;
            }
        }
        let mut metadata: BatchMetadata = rep.metadata.clone();
        metadata.batch_id = merged_id;

        match &self.payload {
            GroupPayload::Arrow {
                canonical_schema,
                batches,
            } => {
                if batches.is_empty() || entries.len() != batches.len() {
                    return Err(entries.clone());
                }
                let merged_batch = match concat_batches(canonical_schema, batches) {
                    Ok(batch) => batch,
                    Err(err) => {
                        tracing::warn!(error = %err, "concat_batches не смог объединить группу; fallback на одиночные кадры");
                        return Err(entries.clone());
                    }
                };
                let encoded = match encode_clickhouse_batch(
                    &merged_batch,
                    output_format,
                    Compression::None,
                ) {
                    Ok(encoded) => encoded,
                    Err(err) => {
                        tracing::warn!(error = %err, "кодирование merged батча не удалось; fallback на одиночные кадры");
                        return Err(entries.clone());
                    }
                };
                metadata.format = output_format;
                metadata.row_count = encoded.rows;
                metadata.uncompressed_bytes = encoded.uncompressed_len as u64;
                let split_layout = if entries.len() >= 2 {
                    let mut row_offsets = Vec::with_capacity(batches.len() + 1);
                    row_offsets.push(0usize);
                    for batch in batches {
                        let next = row_offsets.last().copied().unwrap_or(0) + batch.num_rows();
                        row_offsets.push(next);
                    }
                    Some(SplitLayout::Arrow {
                        row_offsets,
                        batch: merged_batch,
                    })
                } else {
                    None
                };
                Ok(MergedUnitData {
                    metadata,
                    payload: encoded.body,
                    columns: Some(self.columns.clone()),
                    insert_format: None,
                    skip_empty_insert: encoded.rows == 0,
                    split_layout,
                })
            }
            GroupPayload::Native(native) => {
                metadata.format = PayloadFormat::Native;
                if entries.len() == 1 {
                    // Группа из одного участника сохраняет исходные байты пакета и его batch_id/dedup.
                    let rows = native.rows.first().copied().unwrap_or(metadata.row_count);
                    metadata.row_count = rows;
                    metadata.uncompressed_bytes = entries[0].payload.len() as u64;
                    return Ok(MergedUnitData {
                        metadata,
                        payload: entries[0].payload.clone(),
                        columns: None,
                        insert_format: None,
                        skip_empty_insert: false,
                        split_layout: None,
                    });
                }
                let Ok((built, num_rows)) = native.build_range(0, entries.len()) else {
                    tracing::warn!(
                        "сборка merged Native блока не удалась; fallback на одиночные кадры"
                    );
                    return Err(entries.clone());
                };
                metadata.row_count = num_rows;
                metadata.uncompressed_bytes = built.len() as u64;
                Ok(MergedUnitData {
                    metadata,
                    payload: built,
                    columns: None,
                    insert_format: None,
                    skip_empty_insert: false,
                    split_layout: Some(SplitLayout::Native(native.clone())),
                })
            }
            GroupPayload::Raw => {
                let (rows_sum, unknown) = self.known_and_unknown_rows();
                metadata.row_count = if unknown == 0 { rows_sum } else { 0 };
                match self.mode {
                    CoalesceMode::RawRowBinary => {
                        let total_len: usize = entries.iter().map(|e| e.payload.len()).sum();
                        let mut buf = BytesMut::with_capacity(total_len);
                        let mut chunk_starts = Vec::with_capacity(entries.len());
                        for entry in entries {
                            if entry.payload.is_empty() {
                                return Err(entries.clone());
                            }
                            chunk_starts.push(buf.len());
                            buf.extend_from_slice(&entry.payload);
                        }
                        metadata.format = PayloadFormat::RowBinary;
                        metadata.uncompressed_bytes = buf.len() as u64;
                        let split_layout = (entries.len() >= 2)
                            .then_some(SplitLayout::RawRowBinary { chunk_starts });
                        Ok(MergedUnitData {
                            metadata,
                            payload: buf.freeze(),
                            columns: self.columns_opt(),
                            insert_format: Some(InsertFormat::RowBinary),
                            skip_empty_insert: false,
                            split_layout,
                        })
                    }
                    CoalesceMode::RawValues => {
                        let mut chunks = Vec::with_capacity(entries.len());
                        let mut total = entries.len().saturating_sub(1);
                        for entry in entries {
                            let chunk = trim_values_chunk(&entry.payload);
                            if chunk.is_empty()
                                || chunk.first() != Some(&b'(')
                                || chunk.last() != Some(&b')')
                            {
                                return Err(entries.clone());
                            }
                            total = total.saturating_add(chunk.len());
                            chunks.push(chunk);
                        }
                        let mut buf = BytesMut::with_capacity(total);
                        let mut chunk_starts = Vec::with_capacity(chunks.len());
                        for (idx, chunk) in chunks.iter().enumerate() {
                            if idx > 0 {
                                buf.extend_from_slice(b",");
                            }
                            chunk_starts.push(buf.len());
                            buf.extend_from_slice(chunk);
                        }
                        // В WAL/Outbox `metadata.format = RawBytes`, а SQL `FORMAT Values` задаёт `insert_format`.
                        metadata.format = PayloadFormat::RawBytes;
                        metadata.uncompressed_bytes = buf.len() as u64;
                        let split_layout =
                            (entries.len() >= 2).then_some(SplitLayout::RawValues { chunk_starts });
                        Ok(MergedUnitData {
                            metadata,
                            payload: buf.freeze(),
                            columns: self.columns_opt(),
                            insert_format: Some(InsertFormat::Values),
                            skip_empty_insert: false,
                            split_layout,
                        })
                    }
                    CoalesceMode::RawJsonEachRow => {
                        let mut chunks = Vec::with_capacity(entries.len());
                        let mut total = 0usize;
                        for entry in entries {
                            let chunk = trim_ndjson_chunk(&entry.payload);
                            if chunk.is_empty() {
                                return Err(entries.clone());
                            }
                            total = total.saturating_add(chunk.len() + 1);
                            chunks.push(chunk);
                        }
                        let mut buf = BytesMut::with_capacity(total);
                        let mut chunk_starts = Vec::with_capacity(chunks.len());
                        for chunk in chunks {
                            chunk_starts.push(buf.len());
                            buf.extend_from_slice(chunk);
                            buf.extend_from_slice(b"\n");
                        }
                        metadata.format = PayloadFormat::JsonEachRow;
                        metadata.uncompressed_bytes = buf.len() as u64;
                        let split_layout = (entries.len() >= 2)
                            .then_some(SplitLayout::RawJsonEachRow { chunk_starts });
                        Ok(MergedUnitData {
                            metadata,
                            payload: buf.freeze(),
                            columns: self.columns_opt(),
                            insert_format: Some(InsertFormat::JsonEachRow),
                            skip_empty_insert: false,
                            split_layout,
                        })
                    }
                    CoalesceMode::Arrow | CoalesceMode::Native => Err(entries.clone()),
                }
            }
        }
    }
}

/// Уже закодированный merged батч для задачи доставки.
pub(super) struct MergedUnitData {
    pub(super) metadata: BatchMetadata,
    pub(super) payload: Bytes,
    pub(super) columns: Option<Arc<[String]>>,
    pub(super) insert_format: Option<InsertFormat>,
    pub(super) skip_empty_insert: bool,
    /// Границы кадров внутри тела для zero-copy дробления при Code 252 (`None` для группы из 1 кадра).
    pub(super) split_layout: Option<SplitLayout>,
}

/// Геометрия границ кадров внутри склеенного тела для срезов подкусков `[i, j)`.
///
/// Хранит только компактные смещения (`8·N` байт) и для Arrow ссылку на уже созданный `concat_batches`
/// `RecordBatch`, поэтому не создаёт копий полезной нагрузки и не меняет формат WAL/`BatchMetadata`.
pub(super) enum SplitLayout {
    Arrow {
        row_offsets: Vec<usize>,
        batch: RecordBatch,
    },
    /// Дескрипторы участников Native-группы: подкуски пересобираются `build_range`, а не байтовым срезом.
    Native(NativeGroupData),
    /// Начало каждого чанка `(…)` внутри `body`; перед каждым чанком с индексом > 0 стоит ровно `,`.
    RawValues {
        chunk_starts: Vec<usize>,
    },
    RawRowBinary {
        chunk_starts: Vec<usize>,
    },
    /// Начало каждого NDJSON-чанка; каждый чанк в `body` завершён ровно одним `\n`.
    RawJsonEachRow {
        chunk_starts: Vec<usize>,
    },
}

/// Zero-copy (Raw) или срез дескрипторов колонок (Arrow) подкуска кадров `[i, j)`.
pub(super) enum SplitSlice {
    Raw(Bytes),
    Arrow(RecordBatch),
    /// Пересобранный валидный Native-блок половины участников и его точное число строк.
    Native(Bytes, u64),
}

impl SplitLayout {
    /// Возвращает срез диапазона кадров `[i, j)` без разделителя хвоста и без висячей запятой.
    pub(super) fn slice(&self, body: &Bytes, i: usize, j: usize) -> Option<SplitSlice> {
        if i >= j {
            return None;
        }
        match self {
            Self::Native(data) => {
                if j > data.rows.len() {
                    return None;
                }
                let (built, rows) = data.build_range(i, j).ok()?;
                Some(SplitSlice::Native(built, rows))
            }
            Self::Arrow { row_offsets, batch } => {
                let &start = row_offsets.get(i)?;
                let &end = row_offsets.get(j)?;
                // В arrow 59 у RecordBatch нет try_slice: явная проверка диапазона перед slice
                // гарантирует отсутствие паники (при невалидных границах возвращаем None).
                if end < start || end > batch.num_rows() {
                    return None;
                }
                Some(SplitSlice::Arrow(batch.slice(start, end - start)))
            }
            Self::RawValues { chunk_starts } => {
                let &start = chunk_starts.get(i)?;
                let n = chunk_starts.len();
                if j > n {
                    return None;
                }
                // Байт chunk_starts[j] - 1 — запятая между кадром j-1 и кадром j: исключаем её.
                let end = if j == n {
                    body.len()
                } else {
                    chunk_starts.get(j)?.checked_sub(1)?
                };
                if start >= end || end > body.len() {
                    return None;
                }
                Some(SplitSlice::Raw(body.slice(start..end)))
            }
            Self::RawRowBinary { chunk_starts } | Self::RawJsonEachRow { chunk_starts } => {
                let &start = chunk_starts.get(i)?;
                let n = chunk_starts.len();
                if j > n {
                    return None;
                }
                let end = if j == n {
                    body.len()
                } else {
                    *chunk_starts.get(j)?
                };
                if start >= end || end > body.len() {
                    return None;
                }
                Some(SplitSlice::Raw(body.slice(start..end)))
            }
        }
    }
}

struct OpenGroup {
    mode: CoalesceMode,
    columns: Arc<[String]>,
    entries: Vec<OutboxEntry>,
    payload: GroupPayload,
    rows_total: u64,
    unknown_rows_count: usize,
    bytes_total: u64,
    deadline: Instant,
    limits: GroupLimits,
}

impl OpenGroup {
    fn new_arrow(
        canonical: CanonicalArrow,
        entry: OutboxEntry,
        limits: GroupLimits,
        max_wait: Duration,
        now: Instant,
    ) -> Self {
        let bytes_total = entry.payload.len() as u64;
        let rows_total = u64::try_from(canonical.batch.num_rows()).unwrap_or(u64::MAX);
        Self {
            mode: CoalesceMode::Arrow,
            columns: canonical.columns,
            entries: vec![entry],
            payload: GroupPayload::Arrow {
                canonical_schema: canonical.schema,
                batches: vec![canonical.batch],
            },
            rows_total,
            unknown_rows_count: 0,
            bytes_total,
            deadline: now + max_wait,
            limits,
        }
    }

    fn new_raw(
        mode: CoalesceMode,
        columns: Arc<[String]>,
        entry: OutboxEntry,
        limits: GroupLimits,
        max_wait: Duration,
        now: Instant,
    ) -> Self {
        let bytes_total = entry.payload.len() as u64;
        let (rows_total, unknown_rows_count) = if entry.metadata.row_count == 0 {
            (0, 1)
        } else {
            (entry.metadata.row_count, 0)
        };
        Self {
            mode,
            columns,
            entries: vec![entry],
            payload: GroupPayload::Raw,
            rows_total,
            unknown_rows_count,
            bytes_total,
            deadline: now + max_wait,
            limits,
        }
    }

    fn can_append(&self, entry: &OutboxEntry, canonical: Option<&CanonicalArrow>) -> bool {
        let first_pinned: Option<&PinnedRoute> = self
            .entries
            .first()
            .and_then(|e| e.metadata.pinned_route.as_ref());
        let entry_pinned = entry.metadata.pinned_route.as_ref();
        if first_pinned != entry_pinned {
            return false;
        }
        match (&self.payload, canonical) {
            (
                GroupPayload::Arrow {
                    canonical_schema, ..
                },
                Some(c),
            ) => canonical_schema.as_ref() == c.schema.as_ref(),
            (GroupPayload::Raw, None) => true,
            (GroupPayload::Native(_), None) => true,
            _ => false,
        }
    }

    fn push_arrow(&mut self, entry: OutboxEntry, canonical: CanonicalArrow) {
        self.rows_total = self
            .rows_total
            .saturating_add(u64::try_from(canonical.batch.num_rows()).unwrap_or(u64::MAX));
        self.bytes_total = self
            .bytes_total
            .saturating_add(u64::try_from(entry.payload.len()).unwrap_or(u64::MAX));
        self.entries.push(entry);
        if let GroupPayload::Arrow { batches, .. } = &mut self.payload {
            batches.push(canonical.batch);
        }
    }

    fn push_raw(&mut self, entry: OutboxEntry) {
        self.bytes_total = self
            .bytes_total
            .saturating_add(u64::try_from(entry.payload.len()).unwrap_or(u64::MAX));
        if entry.metadata.row_count == 0 {
            self.unknown_rows_count += 1;
        } else {
            self.rows_total = self.rows_total.saturating_add(entry.metadata.row_count);
        }
        self.entries.push(entry);
    }

    fn new_native(
        columns: Arc<[String]>,
        entry: OutboxEntry,
        scan: &NativeScanResult,
        limits: GroupLimits,
        max_wait: Duration,
        now: Instant,
    ) -> Self {
        let bytes_total = entry.payload.len() as u64;
        let rows_total = scan.total_rows;
        let data = NativeGroupData::from_scan(&entry, scan);
        Self {
            mode: CoalesceMode::Native,
            columns,
            entries: vec![entry],
            payload: GroupPayload::Native(data),
            rows_total,
            unknown_rows_count: 0,
            bytes_total,
            deadline: now + max_wait,
            limits,
        }
    }

    fn push_native(&mut self, entry: OutboxEntry, scan: &NativeScanResult) {
        self.bytes_total = self
            .bytes_total
            .saturating_add(u64::try_from(entry.payload.len()).unwrap_or(u64::MAX));
        self.rows_total = self.rows_total.saturating_add(scan.total_rows);
        if let GroupPayload::Native(data) = &mut self.payload {
            data.append(&entry.payload, scan);
        }
        self.entries.push(entry);
    }

    fn into_flushed(self, reason: FlushReason) -> FlushedGroup {
        FlushedGroup {
            mode: self.mode,
            columns: self.columns,
            entries: self.entries,
            payload: self.payload,
            reason,
        }
    }
}

/// Итог попытки поместить кадр в буфер открытых групп.
pub(super) enum CoalesceAdd {
    /// Кадр не должен склеиваться (Native/disabled, 0 строк Arrow, битый IPC или oversized raw) —
    /// доставить сразу одиночно.
    Direct(Box<OutboxEntry>),
    /// Кадр помещён в открытую группу; вектор содержит группы, вытесненные по лимитам/порогам.
    Buffered(Vec<FlushedGroup>),
    /// Группы, вытесненные перед отправкой oversized чанка, и сам чанк для немедленной одиночной доставки.
    FlushedAndDirect(Vec<FlushedGroup>, Box<OutboxEntry>),
}

/// Буфер открытых групп с жёсткими глобальными лимитами числа групп и суммарных байт.
#[derive(Default)]
pub(super) struct CoalesceBuffer {
    groups: HashMap<CoalesceKey, OpenGroup>,
    buffered_bytes: u64,
}

impl CoalesceBuffer {
    #[cfg(test)]
    pub(super) fn is_empty(&self) -> bool {
        self.groups.is_empty()
    }

    #[cfg(test)]
    pub(super) fn len(&self) -> usize {
        self.groups.len()
    }

    pub(super) fn stats(&self) -> (usize, u64) {
        (self.groups.len(), self.buffered_bytes)
    }

    pub(super) fn min_deadline(&self) -> Option<Instant> {
        self.groups.values().map(|g| g.deadline).min()
    }

    fn remove_group(
        &mut self,
        key: &CoalesceKey,
        out: &mut Vec<FlushedGroup>,
        reason: FlushReason,
    ) -> bool {
        if let Some(group) = self.groups.remove(key) {
            self.buffered_bytes = self.buffered_bytes.saturating_sub(group.bytes_total);
            out.push(group.into_flushed(reason));
            true
        } else {
            false
        }
    }

    fn evict_oldest(&mut self, out: &mut Vec<FlushedGroup>) -> bool {
        let oldest_key = self
            .groups
            .iter()
            .min_by(|(_, a), (_, b)| {
                (a.deadline, a.entries.first().map_or(0, |e| e.sequence))
                    .cmp(&(b.deadline, b.entries.first().map_or(0, |e| e.sequence)))
            })
            .map(|(k, _)| k.clone());
        match oldest_key {
            Some(key) => self.remove_group(&key, out, FlushReason::Pressure),
            None => false,
        }
    }

    /// Помещает кадр в группу по ключу либо возвращает `Direct`.
    /// `eff` — эффективные пороги маршрута; `global_cfg` даёт общие потолки `max_open_groups` и
    /// `max_buffered_bytes`. `route_hint` — фактически разрешённые `(pool_id, bucket)` для legacy.
    pub(super) fn add(
        &mut self,
        entry: OutboxEntry,
        global_cfg: &BatchingConfig,
        eff: EffectiveBatching,
        output_format: PayloadFormat,
        route_hint: Option<(String, Option<u32>)>,
    ) -> CoalesceAdd {
        if !eff.enabled {
            return CoalesceAdd::Direct(Box::new(entry));
        }
        let limits = GroupLimits {
            max_rows: eff.max_rows.max(1),
            max_bytes: eff
                .max_bytes
                .max(1)
                .min(global_cfg.max_buffered_bytes.max(1)),
        };
        let limits_hash = eff.limits_hash();
        let added_bytes = u64::try_from(entry.payload.len()).unwrap_or(u64::MAX);

        if entry.metadata.format == PayloadFormat::ArrowIpc && entry.body_kind == BodyKind::Standard
        {
            let decoded = match decode_arrow_ipc(&entry.payload) {
                Ok(batch) => batch,
                Err(_) => return CoalesceAdd::Direct(Box::new(entry)),
            };
            if decoded.num_rows() == 0 {
                return CoalesceAdd::Direct(Box::new(entry));
            }
            let canonical = match canonicalize_record_batch(&decoded) {
                Ok(canonical) => canonical,
                Err(_) => return CoalesceAdd::Direct(Box::new(entry)),
            };
            let key = CoalesceKey::new(
                &entry.metadata,
                CoalesceMode::Arrow,
                output_format,
                canonical.fingerprint,
                Arc::from(Vec::<String>::new()),
                limits_hash,
                route_hint,
                false,
            );
            return self.insert_arrow(entry, canonical, key, limits, eff.max_wait_ms, global_cfg);
        }

        if !is_raw_batchable(&entry) {
            if entry.body_kind == BodyKind::Standard
                && entry.metadata.format == PayloadFormat::Native
            {
                return self.add_native(
                    entry,
                    limits,
                    limits_hash,
                    eff.max_wait_ms,
                    global_cfg,
                    route_hint,
                );
            }
            return CoalesceAdd::Direct(Box::new(entry));
        }
        let (mode, key_format) = match (entry.body_kind, entry.metadata.format) {
            (BodyKind::ValuesTuples | BodyKind::ValuesTuplesInterpret, PayloadFormat::RawBytes) => {
                (CoalesceMode::RawValues, PayloadFormat::RawBytes)
            }
            (BodyKind::Standard, PayloadFormat::RowBinary) => {
                (CoalesceMode::RawRowBinary, PayloadFormat::RowBinary)
            }
            (BodyKind::Standard, PayloadFormat::JsonEachRow) => {
                (CoalesceMode::RawJsonEachRow, PayloadFormat::JsonEachRow)
            }
            _ => return CoalesceAdd::Direct(Box::new(entry)),
        };
        // Дешёвая предварительная проверка границ: заведомо неблочный мусор сразу идёт одиночно,
        // не отравляя соседние кадры открытой группы.
        match mode {
            CoalesceMode::RawValues
                if {
                    let t = trim_values_chunk(&entry.payload);
                    t.is_empty() || t.first() != Some(&b'(') || t.last() != Some(&b')')
                } =>
            {
                return CoalesceAdd::Direct(Box::new(entry));
            }
            CoalesceMode::RawJsonEachRow if trim_ndjson_chunk(&entry.payload).is_empty() => {
                return CoalesceAdd::Direct(Box::new(entry));
            }
            _ => {}
        }
        let raw_columns: Arc<[String]> = Arc::from(entry.columns.clone());
        let values_interpret = entry.body_kind == BodyKind::ValuesTuplesInterpret;
        let key = CoalesceKey::new(
            &entry.metadata,
            mode,
            key_format,
            BatchId::from_bytes([0u8; 16]),
            raw_columns.clone(),
            limits_hash,
            route_hint,
            values_interpret,
        );

        // Oversized чанк сам по себе >= порога max_bytes: открытую группу сливаем, а чанк
        // отправляем сразу отдельно (не зацикливая его повторными флашами группы).
        if added_bytes >= limits.max_bytes {
            let mut flushed = Vec::new();
            if self.groups.contains_key(&key) {
                self.remove_group(&key, &mut flushed, FlushReason::Bytes);
            }
            return CoalesceAdd::FlushedAndDirect(flushed, Box::new(entry));
        }

        let max_wait = Duration::from_millis(eff.max_wait_ms.max(1));
        let now = Instant::now();
        let mut flushed = Vec::new();
        let compatible_existing = self
            .groups
            .get(&key)
            .is_some_and(|group| group.can_append(&entry, None));
        if !compatible_existing && self.groups.contains_key(&key) {
            self.remove_group(&key, &mut flushed, FlushReason::Pressure);
        }
        if compatible_existing {
            if let Some(group) = self.groups.get_mut(&key) {
                group.push_raw(entry);
                self.buffered_bytes = self.buffered_bytes.saturating_add(added_bytes);
            }
        } else {
            let max_open = global_cfg.max_open_groups.max(1);
            if !self.groups.contains_key(&key) && self.groups.len() >= max_open {
                self.evict_oldest(&mut flushed);
            }
            let group = OpenGroup::new_raw(mode, raw_columns, entry, limits, max_wait, now);
            self.groups.insert(key.clone(), group);
            self.buffered_bytes = self.buffered_bytes.saturating_add(added_bytes);
        }

        self.check_group_thresholds(&key, now, &mut flushed);
        self.enforce_global_byte_cap(global_cfg, &mut flushed);
        CoalesceAdd::Buffered(flushed)
    }

    fn add_native(
        &mut self,
        entry: OutboxEntry,
        limits: GroupLimits,
        limits_hash: u64,
        max_wait_ms: u64,
        global_cfg: &BatchingConfig,
        route_hint: Option<(String, Option<u32>)>,
    ) -> CoalesceAdd {
        // Повторный скан уже лежащих в WAL кадров (ingress сканер не гоняет); битые кадры сюда
        // обычно уже отфильтрованы в `DeliveryLoop`, но страховка возвращает их как Direct.
        let Ok(scan) = scan_native(&entry.payload) else {
            return CoalesceAdd::Direct(Box::new(entry));
        };
        if scan.disposition != NativeDisposition::Coalesce || scan.total_rows == 0 {
            return CoalesceAdd::Direct(Box::new(entry));
        }
        let names: Arc<[String]> = Arc::from(native_col_names(&entry.payload, &scan));
        let fingerprint = native_fingerprint(&entry.payload, &scan);
        let key = CoalesceKey::new(
            &entry.metadata,
            CoalesceMode::Native,
            PayloadFormat::Native,
            fingerprint,
            names.clone(),
            limits_hash,
            route_hint,
            false,
        );
        let added_bytes = u64::try_from(entry.payload.len()).unwrap_or(u64::MAX);
        if added_bytes >= limits.max_bytes {
            let mut flushed = Vec::new();
            if self.groups.contains_key(&key) {
                self.remove_group(&key, &mut flushed, FlushReason::Bytes);
            }
            return CoalesceAdd::FlushedAndDirect(flushed, Box::new(entry));
        }

        let max_wait = Duration::from_millis(max_wait_ms.max(1));
        let now = Instant::now();
        let mut flushed = Vec::new();
        let compatible_existing = self
            .groups
            .get(&key)
            .is_some_and(|group| group.can_append(&entry, None));
        if !compatible_existing && self.groups.contains_key(&key) {
            self.remove_group(&key, &mut flushed, FlushReason::Pressure);
        }
        if compatible_existing {
            if let Some(group) = self.groups.get_mut(&key) {
                group.push_native(entry, &scan);
                self.buffered_bytes = self.buffered_bytes.saturating_add(added_bytes);
            }
        } else {
            let max_open = global_cfg.max_open_groups.max(1);
            if !self.groups.contains_key(&key) && self.groups.len() >= max_open {
                self.evict_oldest(&mut flushed);
            }
            let group = OpenGroup::new_native(names, entry, &scan, limits, max_wait, now);
            self.groups.insert(key.clone(), group);
            self.buffered_bytes = self.buffered_bytes.saturating_add(added_bytes);
        }

        self.check_group_thresholds(&key, now, &mut flushed);
        self.enforce_global_byte_cap(global_cfg, &mut flushed);
        CoalesceAdd::Buffered(flushed)
    }

    fn insert_arrow(
        &mut self,
        entry: OutboxEntry,
        canonical: CanonicalArrow,
        key: CoalesceKey,
        limits: GroupLimits,
        max_wait_ms: u64,
        global_cfg: &BatchingConfig,
    ) -> CoalesceAdd {
        let max_wait = Duration::from_millis(max_wait_ms.max(1));
        let now = Instant::now();
        let added_bytes = u64::try_from(entry.payload.len()).unwrap_or(u64::MAX);
        let mut flushed = Vec::new();

        let compatible_existing = self
            .groups
            .get(&key)
            .is_some_and(|group| group.can_append(&entry, Some(&canonical)));
        if !compatible_existing && self.groups.contains_key(&key) {
            self.remove_group(&key, &mut flushed, FlushReason::Pressure);
        }
        if compatible_existing {
            if let Some(group) = self.groups.get_mut(&key) {
                group.push_arrow(entry, canonical);
                self.buffered_bytes = self.buffered_bytes.saturating_add(added_bytes);
            }
        } else {
            let max_open = global_cfg.max_open_groups.max(1);
            if !self.groups.contains_key(&key) && self.groups.len() >= max_open {
                self.evict_oldest(&mut flushed);
            }
            let group = OpenGroup::new_arrow(canonical, entry, limits, max_wait, now);
            self.groups.insert(key.clone(), group);
            self.buffered_bytes = self.buffered_bytes.saturating_add(added_bytes);
        }

        self.check_group_thresholds(&key, now, &mut flushed);
        self.enforce_global_byte_cap(global_cfg, &mut flushed);
        CoalesceAdd::Buffered(flushed)
    }

    fn check_group_thresholds(
        &mut self,
        key: &CoalesceKey,
        now: Instant,
        flushed: &mut Vec<FlushedGroup>,
    ) {
        let mut reason = None;
        if let Some(group) = self.groups.get(key) {
            // Флаш по строкам только когда известны числа строк всех кадров группы (`row_count > 0`).
            let rows_hit =
                group.unknown_rows_count == 0 && group.rows_total >= group.limits.max_rows;
            let bytes_hit = group.bytes_total >= group.limits.max_bytes;
            let deadline_hit = now >= group.deadline;
            if rows_hit {
                reason = Some(FlushReason::Rows);
            } else if bytes_hit {
                reason = Some(FlushReason::Bytes);
            } else if deadline_hit {
                reason = Some(FlushReason::Deadline);
            }
        }
        if let Some(reason) = reason {
            self.remove_group(key, flushed, reason);
        }
    }

    fn enforce_global_byte_cap(
        &mut self,
        global_cfg: &BatchingConfig,
        out: &mut Vec<FlushedGroup>,
    ) {
        let max_buffered = global_cfg.max_buffered_bytes.max(1);
        while self.buffered_bytes > max_buffered && !self.groups.is_empty() {
            if !self.evict_oldest(out) {
                break;
            }
        }
    }

    /// Извлекает все группы, чей дедлайн уже наступил.
    pub(super) fn flush_expired(&mut self, now: Instant) -> Vec<FlushedGroup> {
        let expired: Vec<CoalesceKey> = self
            .groups
            .iter()
            .filter(|(_, group)| group.deadline <= now)
            .map(|(key, _)| key.clone())
            .collect();
        let mut out = Vec::with_capacity(expired.len());
        for key in expired {
            self.remove_group(&key, &mut out, FlushReason::Deadline);
        }
        out
    }

    /// Извлекает все открытые группы (например, при graceful shutdown).
    pub(super) fn flush_all(&mut self) -> Vec<FlushedGroup> {
        let keys: Vec<CoalesceKey> = self.groups.keys().cloned().collect();
        let mut out = Vec::with_capacity(keys.len());
        for key in keys {
            self.remove_group(&key, &mut out, FlushReason::Shutdown);
        }
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::{StringArray, UInt64Array};
    use rouse_codec::arrow::encode_arrow_ipc;
    use rouse_core::{BundleHash, PoolConfig, SchemaId};

    fn field(name: &str, dt: arrow_schema::DataType, nullable: bool, ch: &str) -> Field {
        Field::new(name, dt, nullable).with_metadata(
            [(CH_TYPE_METADATA_KEY.to_owned(), ch.to_owned())]
                .into_iter()
                .collect(),
        )
    }

    fn ac_ipc(a_first: bool, rows: &[u64]) -> (RecordBatch, Bytes) {
        let fa = field("A", arrow_schema::DataType::UInt64, false, "UInt64");
        let fc = field("C", arrow_schema::DataType::Utf8, false, "String");
        let col_a: ArrayRef = Arc::new(UInt64Array::from(rows.to_vec()));
        let col_c: ArrayRef = Arc::new(StringArray::from(
            rows.iter().map(|v| format!("s{v}")).collect::<Vec<_>>(),
        ));
        let (fields, cols): (Vec<Field>, Vec<ArrayRef>) = if a_first {
            (vec![fa, fc], vec![col_a, col_c])
        } else {
            (vec![fc, fa], vec![col_c, col_a])
        };
        let batch = RecordBatch::try_new(Arc::new(Schema::new(fields)), cols).unwrap();
        let ipc = encode_arrow_ipc(&batch).unwrap();
        (batch, ipc)
    }

    fn pinned(pool_id: &str, bucket: Option<u32>) -> PinnedRoute {
        PinnedRoute {
            pool_id: pool_id.to_owned(),
            bucket,
            pool: PoolConfig {
                replicas: Vec::new(),
                compression: Compression::None,
                max_in_flight: 1,
            },
        }
    }

    fn entry(
        seq: u64,
        id: BatchId,
        stream: &str,
        target: RouteTarget,
        pinned_route: Option<PinnedRoute>,
        payload: Bytes,
        rows: u64,
    ) -> OutboxEntry {
        OutboxEntry {
            metadata: BatchMetadata {
                batch_id: id,
                bundle_hash: BundleHash::ZERO,
                schema_id: SchemaId(1),
                schema_generation: Generation::INITIAL,
                route_generation: Generation::INITIAL,
                stream: stream.to_owned(),
                target,
                format: PayloadFormat::ArrowIpc,
                compression: Compression::None,
                row_count: rows,
                uncompressed_bytes: 0,
                created_at_unix_ms: 1,
                pinned_route,
            },
            payload,
            sequence: seq,
            #[cfg(feature = "otel")]
            trace_context: None,
            columns: Vec::new(),
            body_kind: BodyKind::default(),
        }
    }

    fn cfg() -> BatchingConfig {
        BatchingConfig {
            enabled: true,
            max_rows: 100_000,
            max_bytes: 64 << 20,
            max_wait_ms: 50,
            max_buffered_bytes: 256 << 20,
            max_open_groups: 128,
            drop_missing_table: true,
            drop_missing_column: true,
        }
    }

    fn add_arrow(buffer: &mut CoalesceBuffer, e: OutboxEntry, cfg: &BatchingConfig) -> CoalesceAdd {
        let eff = EffectiveBatching::from_global(cfg);
        buffer.add(e, cfg, eff, PayloadFormat::Native, None)
    }

    #[test]
    fn permutations_share_fingerprint_and_align_columns_zero_copy() {
        let (rb1, _) = ac_ipc(true, &[1, 2]);
        let (rb2, _) = ac_ipc(false, &[3]);
        let c1 = canonicalize_record_batch(&rb1).unwrap();
        let c2 = canonicalize_record_batch(&rb2).unwrap();
        assert_eq!(c1.fingerprint, c2.fingerprint);
        assert_eq!(&*c1.columns, &["A".to_owned(), "C".to_owned()]);
        assert_eq!(c2.batch.schema().field(0).name(), "A");
        let col0 = c2
            .batch
            .column(0)
            .as_any()
            .downcast_ref::<UInt64Array>()
            .unwrap();
        assert_eq!(col0.values().as_ref(), &[3]);
        assert!(Arc::ptr_eq(rb2.column(1), c2.batch.column(0)));
    }

    #[test]
    fn subsets_have_distinct_keys_and_never_null_pad() {
        let mut buffer = CoalesceBuffer::default();
        let widths = [1usize, 5, 10];
        let mut all_fps = Vec::new();
        for (i, &w) in widths.iter().enumerate() {
            let fields: Vec<Field> = (0..w)
                .map(|j| {
                    field(
                        &format!("c{j}"),
                        arrow_schema::DataType::UInt64,
                        false,
                        "UInt64",
                    )
                })
                .collect();
            let cols: Vec<ArrayRef> = (0..w)
                .map(|j| Arc::new(UInt64Array::from(vec![(i * 100 + j) as u64])) as ArrayRef)
                .collect();
            let rb = RecordBatch::try_new(Arc::new(Schema::new(fields)), cols).unwrap();
            let fp = canonicalize_record_batch(&rb).unwrap().fingerprint;
            all_fps.push(fp);
            let ipc = encode_arrow_ipc(&rb).unwrap();
            let res = add_arrow(
                &mut buffer,
                entry(
                    i as u64 + 1,
                    BatchId::new(),
                    "db.t",
                    RouteTarget::DefaultPool,
                    None,
                    ipc,
                    1,
                ),
                &cfg(),
            );
            assert!(matches!(res, CoalesceAdd::Buffered(ref v) if v.is_empty()));
        }
        assert_ne!(all_fps[0], all_fps[1]);
        assert_ne!(all_fps[1], all_fps[2]);
        assert_eq!(buffer.len(), 3);
        let mut flushed = buffer.flush_all();
        flushed.sort_by_key(FlushedGroup::column_count);
        let counts: Vec<usize> = flushed.iter().map(FlushedGroup::column_count).collect();
        assert_eq!(counts, vec![1, 5, 10]);
        for (group, expected_cols) in flushed.into_iter().zip([1usize, 5, 10]) {
            let merged = group.encode(PayloadFormat::Native).unwrap();
            assert_eq!(merged.metadata.row_count, 1);
            assert_eq!(merged.columns.as_ref().unwrap().len(), expected_cols);
        }
    }

    #[test]
    fn shards_default_pool_and_hash_buckets_are_isolated() {
        let (_, ipc) = ac_ipc(true, &[1]);
        let mut buffer = CoalesceBuffer::default();
        let cases = [
            ("db.t", RouteTarget::Shard(1), Some(pinned("p1", None))),
            ("db.t", RouteTarget::Shard(2), Some(pinned("p1", None))),
            ("db.t", RouteTarget::DefaultPool, Some(pinned("p1", None))),
            (
                "db.t",
                RouteTarget::DefaultPool,
                Some(pinned("p1", Some(1))),
            ),
            (
                "db.t",
                RouteTarget::DefaultPool,
                Some(pinned("p1", Some(2))),
            ),
        ];
        for (i, (stream, target, pin)) in cases.into_iter().enumerate() {
            let res = add_arrow(
                &mut buffer,
                entry(
                    i as u64 + 1,
                    BatchId::new(),
                    stream,
                    target,
                    pin,
                    ipc.clone(),
                    1,
                ),
                &cfg(),
            );
            assert!(matches!(res, CoalesceAdd::Buffered(_)));
        }
        assert_eq!(
            buffer.len(),
            5,
            "шарды, default pool и hash-бакеты изолированы"
        );
        assert_eq!(buffer.flush_all().len(), 5);
    }

    #[test]
    fn differing_arrow_or_clickhouse_type_separates_groups() {
        let f1 = field("A", arrow_schema::DataType::UInt64, false, "UInt64");
        let f2 = field("A", arrow_schema::DataType::Int64, false, "Int64");
        let mut fps = Vec::new();
        for (dt_col, f) in [
            (Arc::new(UInt64Array::from(vec![1])) as ArrayRef, f1),
            (
                Arc::new(arrow_array::Int64Array::from(vec![1])) as ArrayRef,
                f2,
            ),
        ] {
            let rb = RecordBatch::try_new(Arc::new(Schema::new(vec![f])), vec![dt_col]).unwrap();
            fps.push(canonicalize_record_batch(&rb).unwrap().fingerprint);
        }
        for ch in ["String", "LowCardinality(String)"] {
            let f = field("A", arrow_schema::DataType::Utf8, false, ch);
            let rb = RecordBatch::try_new(
                Arc::new(Schema::new(vec![f])),
                vec![Arc::new(StringArray::from(vec!["x"]))],
            )
            .unwrap();
            fps.push(canonicalize_record_batch(&rb).unwrap().fingerprint);
        }
        assert_ne!(fps[0], fps[1]);
        assert_ne!(fps[2], fps[3]);
        let mut buffer = CoalesceBuffer::default();
        let rb_u = RecordBatch::try_new(
            Arc::new(Schema::new(vec![field(
                "A",
                arrow_schema::DataType::UInt64,
                false,
                "UInt64",
            )])),
            vec![Arc::new(UInt64Array::from(vec![1]))],
        )
        .unwrap();
        let rb_i = RecordBatch::try_new(
            Arc::new(Schema::new(vec![field(
                "A",
                arrow_schema::DataType::Int64,
                false,
                "Int64",
            )])),
            vec![Arc::new(arrow_array::Int64Array::from(vec![1]))],
        )
        .unwrap();
        for (seq, rb) in [(1, rb_u), (2, rb_i)] {
            add_arrow(
                &mut buffer,
                entry(
                    seq,
                    BatchId::new(),
                    "db.t",
                    RouteTarget::DefaultPool,
                    None,
                    encode_arrow_ipc(&rb).unwrap(),
                    1,
                ),
                &cfg(),
            );
        }
        assert_eq!(buffer.len(), 2);
    }

    #[test]
    fn merged_batch_id_is_deterministic_and_fallback_preserves_entries() {
        let (id1, id2) = (BatchId::new(), BatchId::new());
        let mut b1 = CoalesceBuffer::default();
        let mut b2 = CoalesceBuffer::default();
        let (_, ipc1) = ac_ipc(true, &[1, 2]);
        let (_, ipc2) = ac_ipc(false, &[3, 4]);
        for (seq, id, ipc) in [(1, id1, ipc1.clone()), (2, id2, ipc2.clone())] {
            add_arrow(
                &mut b1,
                entry(seq, id, "db.t", RouteTarget::DefaultPool, None, ipc, 2),
                &cfg(),
            );
        }
        for (seq, id, ipc) in [(1, id2, ipc2), (2, id1, ipc1.clone())] {
            add_arrow(
                &mut b2,
                entry(seq, id, "db.t", RouteTarget::DefaultPool, None, ipc, 2),
                &cfg(),
            );
        }
        let g1 = b1.flush_all().pop().unwrap();
        let g2 = b2.flush_all().pop().unwrap();
        let m1 = g1.encode(PayloadFormat::Native).unwrap();
        let m2 = g2.encode(PayloadFormat::Native).unwrap();
        assert_eq!(m1.metadata.batch_id, m2.metadata.batch_id);
        assert_eq!(
            m1.metadata.batch_id.dedup_token(),
            m2.metadata.batch_id.dedup_token()
        );
        assert_ne!(m1.metadata.batch_id, id1);
        assert_eq!(m1.metadata.row_count, 4);

        let mut bs = CoalesceBuffer::default();
        add_arrow(
            &mut bs,
            entry(
                1,
                id1,
                "db.t",
                RouteTarget::DefaultPool,
                None,
                ipc1.clone(),
                2,
            ),
            &cfg(),
        );
        let ms = bs
            .flush_all()
            .pop()
            .unwrap()
            .encode(PayloadFormat::Native)
            .unwrap();
        assert_eq!(ms.metadata.batch_id, id1);

        let (rb_a, _) = ac_ipc(true, &[1]);
        let c = canonicalize_record_batch(&rb_a).unwrap();
        let bad_batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                field("A", arrow_schema::DataType::Int64, false, "Int64"),
                rb_a.schema().field(1).clone(),
            ])),
            vec![
                Arc::new(arrow_array::Int64Array::from(vec![2])),
                rb_a.column(1).clone(),
            ],
        )
        .unwrap();
        let e1 = entry(
            1,
            id1,
            "db.t",
            RouteTarget::DefaultPool,
            None,
            ipc1.clone(),
            1,
        );
        let e2 = entry(2, id2, "db.t", RouteTarget::DefaultPool, None, ipc1, 1);
        let bad_group = FlushedGroup {
            mode: CoalesceMode::Arrow,
            columns: c.columns,
            entries: vec![e1.clone(), e2.clone()],
            payload: GroupPayload::Arrow {
                canonical_schema: c.schema,
                batches: vec![c.batch, bad_batch],
            },
            reason: FlushReason::Pressure,
        };
        match bad_group.encode(PayloadFormat::Native) {
            Ok(_) => panic!("несовместимый массив не должен сливаться"),
            Err(entries) => assert_eq!(entries.len(), 2),
        }
    }

    #[test]
    fn limits_evict_oldest_and_cap_open_bytes_and_rows() {
        let (_, ipc) = ac_ipc(true, &[1]);
        let mut small_groups = cfg();
        small_groups.max_open_groups = 2;
        let mut buffer = CoalesceBuffer::default();
        let mut evicted_total = 0;
        for i in 0..5u32 {
            let res = add_arrow(
                &mut buffer,
                entry(
                    i as u64 + 1,
                    BatchId::new(),
                    "db.t",
                    RouteTarget::Shard(i),
                    None,
                    ipc.clone(),
                    1,
                ),
                &small_groups,
            );
            if let CoalesceAdd::Buffered(v) = res {
                evicted_total += v.len();
            }
        }
        assert_eq!(buffer.len(), 2);
        assert_eq!(evicted_total, 3);
        assert!(buffer.flush_all().len() == 2);

        let mut byte_cap = cfg();
        byte_cap.max_buffered_bytes = 1;
        let mut b = CoalesceBuffer::default();
        let res = add_arrow(
            &mut b,
            entry(
                1,
                BatchId::new(),
                "db.t",
                RouteTarget::DefaultPool,
                None,
                ipc.clone(),
                1,
            ),
            &byte_cap,
        );
        assert!(matches!(res, CoalesceAdd::Buffered(ref v) if v.len() == 1));
        assert!(b.is_empty());

        let mut row_cap = cfg();
        row_cap.max_rows = 2;
        let mut b = CoalesceBuffer::default();
        let _ = add_arrow(
            &mut b,
            entry(
                1,
                BatchId::new(),
                "db.t",
                RouteTarget::DefaultPool,
                None,
                ipc.clone(),
                1,
            ),
            &row_cap,
        );
        let res = add_arrow(
            &mut b,
            entry(
                2,
                BatchId::new(),
                "db.t",
                RouteTarget::DefaultPool,
                None,
                ipc,
                1,
            ),
            &row_cap,
        );
        assert!(
            matches!(res, CoalesceAdd::Buffered(ref v) if v.len() == 1 && v[0].entries().len() == 2)
        );
        assert!(b.is_empty());
    }

    #[test]
    fn flush_reason_labels_are_exact_five_values() {
        let labels: Vec<&str> = FlushReason::ALL.iter().map(|r| r.as_str()).collect();
        assert_eq!(
            labels,
            ["rows", "bytes", "deadline", "pressure", "shutdown"]
        );
        for (idx, r) in FlushReason::ALL.iter().enumerate() {
            assert_eq!(r.index(), idx);
        }
    }

    fn raw_entry(
        seq: u64,
        format: PayloadFormat,
        kind: BodyKind,
        cols: &[&str],
        payload: &[u8],
        rows: u64,
    ) -> OutboxEntry {
        let mut e = entry(
            seq,
            BatchId::new(),
            "db.t",
            RouteTarget::DefaultPool,
            None,
            Bytes::copy_from_slice(payload),
            rows,
        );
        e.metadata.format = format;
        e.body_kind = kind;
        e.columns = cols.iter().map(|s| (*s).to_owned()).collect();
        e
    }

    #[test]
    fn raw_values_interpret_override_separates_coalesce_groups() {
        let mut b = CoalesceBuffer::default();
        let c = cfg();
        let eff = EffectiveBatching::from_global(&c);
        let mut seq = 1u64;
        for (kind, payloads) in [
            (
                BodyKind::ValuesTuplesInterpret,
                [b"(1,'A1')".as_slice(), b"(2,'A2')".as_slice()],
            ),
            (
                BodyKind::ValuesTuples,
                [b"(3,'B1')".as_slice(), b"(4,'B2')".as_slice()],
            ),
        ] {
            for p in payloads {
                let res = b.add(
                    raw_entry(seq, PayloadFormat::RawBytes, kind, &["id", "s"], p, 1),
                    &c,
                    eff,
                    PayloadFormat::Native,
                    None,
                );
                assert!(matches!(res, CoalesceAdd::Buffered(ref v) if v.is_empty()));
                seq += 1;
            }
        }
        assert_eq!(b.len(), 2, "открытые группы для 0 и 1 раздельны");
        let mut groups = b.flush_all();
        assert_eq!(
            groups.len(),
            2,
            "0 и 1 должны образовать две отдельные группы"
        );
        let mut saw_one = false;
        let mut saw_zero = false;
        for g in groups.drain(..) {
            let interpret = g.entries()[0].body_kind == BodyKind::ValuesTuplesInterpret;
            for e in g.entries() {
                assert_eq!(
                    e.body_kind == BodyKind::ValuesTuplesInterpret,
                    interpret,
                    "внутри одной группы смешались разные режимы interpret_expressions"
                );
            }
            let m = g.encode(PayloadFormat::Native).unwrap();
            assert_eq!(m.insert_format, Some(InsertFormat::Values));
            if interpret {
                saw_one = true;
                assert_eq!(&m.payload[..], b"(1,'A1'),(2,'A2')");
            } else {
                saw_zero = true;
                assert_eq!(&m.payload[..], b"(3,'B1'),(4,'B2')");
            }
        }
        assert!(saw_one && saw_zero);
    }

    #[test]
    fn raw_values_trim_semicolon_join_and_never_skip_row_count_zero() {
        let mut b = CoalesceBuffer::default();
        let c = cfg();
        let eff = EffectiveBatching::from_global(&c);
        for (seq, p) in [
            (1, b"  (1,'a;b'); \r\n".as_slice()),
            (2, b"\n(2,'x');".as_slice()),
        ] {
            let res = b.add(
                raw_entry(
                    seq,
                    PayloadFormat::RawBytes,
                    BodyKind::ValuesTuples,
                    &["id", "s"],
                    p,
                    0,
                ),
                &c,
                eff,
                PayloadFormat::Native,
                None,
            );
            assert!(matches!(res, CoalesceAdd::Buffered(ref v) if v.is_empty()));
        }
        let g = b.flush_all().pop().unwrap();
        assert_eq!(g.reason, FlushReason::Shutdown);
        let m = g.encode(PayloadFormat::Native).unwrap();
        assert_eq!(&m.payload[..], b"(1,'a;b'),(2,'x')");
        assert_eq!(m.insert_format, Some(InsertFormat::Values));
        assert!(!m.skip_empty_insert);
        assert_eq!(m.metadata.format, PayloadFormat::RawBytes);
        assert_eq!(m.metadata.row_count, 0);
        assert_eq!(
            m.columns.as_deref().unwrap(),
            &["id".to_owned(), "s".to_owned()]
        );
    }

    #[test]
    fn raw_columns_order_target_and_limits_hash_isolate_groups() {
        let mut b = CoalesceBuffer::default();
        let c = cfg();
        let eff = EffectiveBatching::from_global(&c);
        let cases: [(&[&str], &str); 3] = [
            (&["a", "b"], "(1,2)"),
            (&["b", "a"], "(2,1)"),
            (&["a", "b"], "(3,4)"),
        ];
        for (cols, body) in cases {
            let _ = b.add(
                raw_entry(
                    1,
                    PayloadFormat::RawBytes,
                    BodyKind::ValuesTuples,
                    cols,
                    body.as_bytes(),
                    0,
                ),
                &c,
                eff,
                PayloadFormat::Native,
                None,
            );
        }
        assert_eq!(
            b.len(),
            2,
            "перестановка колонок raw создаёт отдельную группу"
        );

        // Разные limits_hash не смешиваются.
        let mut eff2 = eff;
        eff2.max_rows = 7;
        let _ = b.add(
            raw_entry(
                5,
                PayloadFormat::RawBytes,
                BodyKind::ValuesTuples,
                &["a", "b"],
                b"(5,6)",
                0,
            ),
            &c,
            eff2,
            PayloadFormat::Native,
            None,
        );
        assert_eq!(b.len(), 3);

        // Shard vs DefaultPool изолированы.
        let mut shard_e = raw_entry(
            6,
            PayloadFormat::RawBytes,
            BodyKind::ValuesTuples,
            &["a", "b"],
            b"(7,8)",
            0,
        );
        shard_e.metadata.target = RouteTarget::Shard(0);
        let _ = b.add(shard_e, &c, eff, PayloadFormat::Native, None);
        assert_eq!(b.len(), 4);
    }

    #[test]
    fn raw_rows_trigger_requires_known_rows_and_oversized_goes_direct() {
        let mut c = cfg();
        c.max_rows = 2;
        let mut b = CoalesceBuffer::default();
        let eff = EffectiveBatching::from_global(&c);
        // Первый кадр row_count=0 (неизвестно) -> флаша по rows НЕТ.
        let r1 = b.add(
            raw_entry(
                1,
                PayloadFormat::RowBinary,
                BodyKind::Standard,
                &[],
                &[1, 0, 0, 0, 10],
                0,
            ),
            &c,
            eff,
            PayloadFormat::Native,
            None,
        );
        assert!(matches!(r1, CoalesceAdd::Buffered(ref v) if v.is_empty()));
        let r2 = b.add(
            raw_entry(
                2,
                PayloadFormat::RowBinary,
                BodyKind::Standard,
                &[],
                &[2, 0, 0, 0, 11],
                1,
            ),
            &c,
            eff,
            PayloadFormat::Native,
            None,
        );
        assert!(
            matches!(r2, CoalesceAdd::Buffered(ref v) if v.is_empty()),
            "неизвестный row_count блокирует флаш по max_rows"
        );
        // Известные row_count суммируются и флашат группу.
        let r3 = b.add(
            raw_entry(
                3,
                PayloadFormat::RowBinary,
                BodyKind::Standard,
                &[],
                &[3],
                1,
            ),
            &c,
            eff,
            PayloadFormat::Native,
            None,
        );
        assert!(matches!(r3, CoalesceAdd::Buffered(ref v) if v.is_empty()));
        let flushed = b.flush_expired(Instant::now() + Duration::from_secs(10));
        assert_eq!(flushed.len(), 1);
        assert_eq!(flushed[0].reason, FlushReason::Deadline);

        // Oversized кадр сам больше max_bytes -> немедленный Direct (без зависания в группе).
        c.max_bytes = 4;
        c.max_buffered_bytes = 1024;
        let eff = EffectiveBatching::from_global(&c);
        let mut b = CoalesceBuffer::default();
        let _ = b.add(
            raw_entry(
                1,
                PayloadFormat::RowBinary,
                BodyKind::Standard,
                &[],
                &[1, 2],
                0,
            ),
            &c,
            eff,
            PayloadFormat::Native,
            None,
        );
        let res = b.add(
            raw_entry(
                2,
                PayloadFormat::RowBinary,
                BodyKind::Standard,
                &[],
                &[0u8; 16],
                0,
            ),
            &c,
            eff,
            PayloadFormat::Native,
            None,
        );
        assert!(matches!(res, CoalesceAdd::FlushedAndDirect(ref g, _) if g.len() == 1));
        assert!(b.is_empty(), "oversized чанк не остаётся висеть в буфере");
    }

    /// Разбор кортежей верхнего уровня `Values` с учётом кавычек и экранирования.
    fn split_values_tuples(text: &str) -> Vec<String> {
        let mut out = Vec::new();
        let mut depth = 0usize;
        let mut in_quote = false;
        let mut start = 0usize;
        let chars: Vec<(usize, char)> = text.char_indices().collect();
        let mut idx = 0usize;
        while idx < chars.len() {
            let (byte_pos, ch) = chars[idx];
            if ch == '\'' {
                if in_quote && chars.get(idx + 1).is_some_and(|(_, next)| *next == '\'') {
                    idx += 2;
                    continue;
                }
                in_quote = !in_quote;
            } else if !in_quote {
                match ch {
                    '(' => depth += 1,
                    ')' => depth = depth.saturating_sub(1),
                    ',' if depth == 0 => {
                        out.push(text[start..byte_pos].trim().to_owned());
                        start = chars[idx + 1].0;
                    }
                    _ => {}
                }
            }
            idx += 1;
        }
        let tail = text[start..].trim();
        if !tail.is_empty() {
            out.push(tail.to_owned());
        }
        out
    }

    #[test]
    fn split_layout_values_zero_copy_ranges_are_exact_and_comma_safe() {
        let chunks: [&[u8]; 5] = [
            b" \r\n (1,'a,b') \t",
            b"(2,'c;d')",
            b"(3,'x,(y),''z''')",
            b"\n\t('it''s, fine') ",
            b"  (4,'no_parens_here')",
        ];
        let entries: Vec<OutboxEntry> = chunks
            .iter()
            .enumerate()
            .map(|(idx, ch)| {
                raw_entry(
                    idx as u64 + 1,
                    PayloadFormat::RawBytes,
                    BodyKind::ValuesTuples,
                    &["a", "b"],
                    ch,
                    1,
                )
            })
            .collect();
        let c = cfg();
        let eff = EffectiveBatching::from_global(&c);
        let mut buffer = CoalesceBuffer::default();
        for entry in &entries {
            let _ = buffer.add(entry.clone(), &c, eff, PayloadFormat::Native, None);
        }
        let flushed = buffer.flush_all();
        assert_eq!(flushed.len(), 1);
        let group = &flushed[0];
        let merged = group.encode(PayloadFormat::Native).unwrap();
        let layout = merged.split_layout.as_ref().expect("N>=2 split layout");
        let n = entries.len();
        let expected_tuples: Vec<String> = chunks
            .iter()
            .flat_map(|ch| {
                let trimmed = std::str::from_utf8(trim_values_chunk(ch)).unwrap();
                split_values_tuples(trimmed)
            })
            .collect();

        for i in 0..n {
            for j in (i + 1)..=n {
                let Some(SplitSlice::Raw(slice)) = layout.slice(&merged.payload, i, j) else {
                    panic!("ожидался Raw срез [{i}, {j})");
                };
                assert_eq!(slice.first(), Some(&b'('), "[{i},{j}): {slice:?}");
                assert_eq!(slice.last(), Some(&b')'), "[{i},{j}): {slice:?}");
                let text = std::str::from_utf8(&slice).unwrap();
                let tuples = split_values_tuples(text);
                assert_eq!(tuples.len(), j - i, "[{i},{j}): неверное число кортежей");
                assert_eq!(
                    tuples,
                    expected_tuples[i..j].to_vec(),
                    "[{i},{j}): содержимое кортежей совпадает с кадрами диапазона"
                );
                // Срез в точности равен склейке исходных trim_values_chunk через запятую.
                let expected_join = entries[i..j]
                    .iter()
                    .map(|e| trim_values_chunk(&e.payload).to_vec())
                    .collect::<Vec<_>>()
                    .join(&b","[..]);
                assert_eq!(slice.as_ref(), expected_join.as_slice());
                if j - i == 1 {
                    assert_eq!(slice.as_ref(), trim_values_chunk(&entries[i].payload));
                }
            }
        }
        // Склейка срезов любого соседнего разбиения восстанавливает исходное тело кортежей.
        for mid in 1..n {
            let Some(SplitSlice::Raw(left)) = layout.slice(&merged.payload, 0, mid) else {
                unreachable!()
            };
            let Some(SplitSlice::Raw(right)) = layout.slice(&merged.payload, mid, n) else {
                unreachable!()
            };
            let mut joined = left.to_vec();
            joined.push(b',');
            joined.extend_from_slice(&right);
            assert_eq!(joined, merged.payload.as_ref(), "разбиение в {mid}");
        }
        assert!(layout.slice(&merged.payload, 0, 0).is_none());
        assert!(layout.slice(&merged.payload, 3, 2).is_none());
        assert!(layout.slice(&merged.payload, 0, n + 1).is_none());
    }

    #[test]
    fn split_layout_rowbinary_and_ndjson_slices_reassemble_body_exactly() {
        // RowBinary: байты содержат запятые и скобки — границы строго по chunk_starts.
        let rb_chunks: [&[u8]; 4] = [b"\x01,\x00(", b"\x02)(,", b"\x03\r\n", b"\x04,)"];
        let rb_entries: Vec<OutboxEntry> = rb_chunks
            .iter()
            .enumerate()
            .map(|(idx, ch)| {
                raw_entry(
                    idx as u64 + 1,
                    PayloadFormat::RowBinary,
                    BodyKind::Standard,
                    &[],
                    ch,
                    0,
                )
            })
            .collect();
        let c = cfg();
        let eff = EffectiveBatching::from_global(&c);
        let mut b = CoalesceBuffer::default();
        for e in &rb_entries {
            let _ = b.add(e.clone(), &c, eff, PayloadFormat::Native, None);
        }
        let groups = b.flush_all();
        let m = groups[0].encode(PayloadFormat::Native).unwrap();
        let layout = m.split_layout.as_ref().unwrap();
        for k in 1..rb_entries.len() {
            let Some(SplitSlice::Raw(a)) = layout.slice(&m.payload, 0, k) else {
                unreachable!()
            };
            let Some(SplitSlice::Raw(b)) = layout.slice(&m.payload, k, rb_entries.len()) else {
                unreachable!()
            };
            let mut joined = a.to_vec();
            joined.extend_from_slice(&b);
            assert_eq!(joined, m.payload.as_ref());
        }
        for (k, e) in rb_entries.iter().enumerate() {
            let Some(SplitSlice::Raw(one)) = layout.slice(&m.payload, k, k + 1) else {
                unreachable!()
            };
            assert_eq!(one.as_ref(), e.payload.as_ref());
        }

        // JSONEachRow: срез содержит ровно j-i строк с завершающим \n, без ведущего \n.
        let js_chunks: [&[u8]; 3] = [
            b" {\"x\":1} \r\n",
            b"{\"x\":2,\"s\":\"a,b\"}   ",
            b"{\"x\":3}\n\n",
        ];
        let js_entries: Vec<OutboxEntry> = js_chunks
            .iter()
            .enumerate()
            .map(|(idx, ch)| {
                raw_entry(
                    idx as u64 + 1,
                    PayloadFormat::JsonEachRow,
                    BodyKind::Standard,
                    &[],
                    ch,
                    1,
                )
            })
            .collect();
        let mut b = CoalesceBuffer::default();
        for e in &js_entries {
            let _ = b.add(e.clone(), &c, eff, PayloadFormat::Native, None);
        }
        let groups = b.flush_all();
        let m = groups[0].encode(PayloadFormat::Native).unwrap();
        let layout = m.split_layout.as_ref().unwrap();
        for (i, j) in [(0, 1), (1, 3), (0, 2), (2, 3), (0, 3)] {
            let Some(SplitSlice::Raw(slice)) = layout.slice(&m.payload, i, j) else {
                unreachable!()
            };
            assert!(slice.starts_with(b"{") || slice.starts_with(b" {"));
            assert_eq!(slice.last(), Some(&b'\n'));
            let lines = std::str::from_utf8(&slice)
                .unwrap()
                .lines()
                .filter(|l| !l.is_empty())
                .count();
            assert_eq!(lines, j - i);
        }
    }

    #[test]
    fn split_layout_arrow_offsets_and_slices_encode_single_blocks() {
        let batches_rows: [u64; 4] = [3, 2, 4, 1];
        let mut groups_input = Vec::new();
        for (idx, &rows) in batches_rows.iter().enumerate() {
            let vals: Vec<u64> = (0..rows).map(|r| idx as u64 * 10 + r).collect();
            let (_, ipc) = ac_ipc(true, &vals);
            let e = entry(
                idx as u64 + 1,
                BatchId::new(),
                "db.t",
                RouteTarget::DefaultPool,
                None,
                ipc,
                rows,
            );
            groups_input.push(e);
        }
        let c = cfg();
        let eff = EffectiveBatching::from_global(&c);
        let mut b = CoalesceBuffer::default();
        for e in &groups_input {
            let _ = b.add(e.clone(), &c, eff, PayloadFormat::Native, None);
        }
        let groups = b.flush_all();
        assert_eq!(groups.len(), 1);
        let m = groups[0].encode(PayloadFormat::Native).unwrap();
        let Some(SplitLayout::Arrow { row_offsets, batch }) = m.split_layout.as_ref() else {
            panic!("ожидался Arrow SplitLayout");
        };
        assert_eq!(row_offsets, &vec![0, 3, 5, 9, 10]);
        assert_eq!(batch.num_rows(), 10);
        for (i, j, expected_rows) in [(0, 1, 3usize), (1, 3, 6), (2, 4, 5), (0, 4, 10)] {
            let Some(SplitSlice::Arrow(slice)) =
                m.split_layout.as_ref().unwrap().slice(&m.payload, i, j)
            else {
                unreachable!()
            };
            assert_eq!(slice.num_rows(), expected_rows);
            let encoded =
                encode_clickhouse_batch(&slice, m.metadata.format, Compression::None).unwrap();
            assert_eq!(encoded.rows, u64::try_from(expected_rows).unwrap());
        }
        // Ручной layout с пустым диапазоном строк [3, 3): срез валиден и содержит 0 строк.
        let manual = SplitLayout::Arrow {
            row_offsets: vec![0, 3, 3, 6],
            batch: batch.clone(),
        };
        let Some(SplitSlice::Arrow(empty_slice)) = manual.slice(&m.payload, 1, 2) else {
            unreachable!()
        };
        assert_eq!(empty_slice.num_rows(), 0);
        assert!(manual.slice(&m.payload, 0, 4).is_none());

        // Некорректные смещения за пределами batch.num_rows() или инвертированные: None без паники.
        let out_of_range = SplitLayout::Arrow {
            row_offsets: vec![0, 50, 100],
            batch: batch.clone(),
        };
        assert!(out_of_range.slice(&m.payload, 0, 1).is_none());
        assert!(out_of_range.slice(&m.payload, 1, 2).is_none());
        let inverted = SplitLayout::Arrow {
            row_offsets: vec![0, 5, 3],
            batch: batch.clone(),
        };
        assert!(inverted.slice(&m.payload, 1, 2).is_none());
    }
}

#[cfg(test)]
mod native_tests {
    use super::*;
    use rouse_codec::native_scan::{NativeColumnSpan, NativeSpanKind};
    use rouse_core::{BundleHash, SchemaId};

    fn push_varint(out: &mut Vec<u8>, mut v: u64) {
        loop {
            let b = (v & 0x7f) as u8;
            v >>= 7;
            if v == 0 {
                out.push(b);
                break;
            }
            out.push(b | 0x80);
        }
    }

    /// Один блок с колонками `a UInt64` и `b String` (либо переставленными в обратном порядке).
    fn ab_packet(rows: &[(u64, &str)], a_first: bool) -> Vec<u8> {
        let mut out = Vec::new();
        push_varint(&mut out, 2);
        push_varint(&mut out, rows.len() as u64);
        let col_a = |out: &mut Vec<u8>| {
            push_varint(out, 1);
            out.push(b'a');
            push_varint(out, 6);
            out.extend_from_slice(b"UInt64");
            for (id, _) in rows {
                out.extend_from_slice(&id.to_le_bytes());
            }
        };
        let col_b = |out: &mut Vec<u8>| {
            push_varint(out, 1);
            out.push(b'b');
            push_varint(out, 6);
            out.extend_from_slice(b"String");
            for (_, s) in rows {
                push_varint(out, s.len() as u64);
                out.extend_from_slice(s.as_bytes());
            }
        };
        if a_first {
            col_a(&mut out);
            col_b(&mut out);
        } else {
            col_b(&mut out);
            col_a(&mut out);
        }
        out
    }

    fn n_entry(seq: u64, target: RouteTarget, payload: Vec<u8>) -> OutboxEntry {
        OutboxEntry {
            metadata: BatchMetadata {
                batch_id: BatchId::from_dedup_key(&seq.to_le_bytes()),
                bundle_hash: BundleHash::ZERO,
                schema_id: SchemaId(0),
                schema_generation: Generation::INITIAL,
                route_generation: Generation::INITIAL,
                stream: "db.native_t".to_owned(),
                target,
                format: PayloadFormat::Native,
                compression: Compression::None,
                row_count: 0, // как после HTTP ingress до нормализации строк
                uncompressed_bytes: payload.len() as u64,
                created_at_unix_ms: 1,
                pinned_route: None,
            },
            payload: Bytes::from(payload),
            sequence: seq,
            #[cfg(feature = "otel")]
            trace_context: None,
            columns: Vec::new(),
            body_kind: BodyKind::Standard,
        }
    }

    fn cfg() -> BatchingConfig {
        BatchingConfig {
            enabled: true,
            max_rows: 100_000,
            max_bytes: 64 << 20,
            max_wait_ms: 60_000,
            max_buffered_bytes: 256 << 20,
            max_open_groups: 128,
            drop_missing_table: true,
            drop_missing_column: true,
        }
    }

    /// Возвращает Vec строковых значений одной плоской колонки (`UInt64` или `String`).
    fn flat_values(buf: &[u8], col: &NativeColumnSpan) -> Vec<String> {
        let ty = std::str::from_utf8(&buf[col.ch_type.clone()]).unwrap();
        let NativeSpanKind::Flat = &col.span.kind else {
            panic!("expected flat")
        };
        if ty == "UInt64" {
            buf[col.data_range()]
                .as_chunks::<8>()
                .0
                .iter()
                .map(|c| u64::from_le_bytes(*c).to_string())
                .collect()
        } else {
            let mut pos = col.span.range.start;
            let end = col.span.range.end;
            let mut out = Vec::new();
            while pos < end {
                let mut len = 0usize;
                let mut shift = 0;
                loop {
                    let b = buf[pos];
                    pos += 1;
                    len |= ((b & 0x7f) as usize) << shift;
                    if b & 0x80 == 0 {
                        break;
                    }
                    shift += 7;
                }
                out.push(String::from_utf8(buf[pos..pos + len].to_vec()).unwrap());
                pos += len;
            }
            out
        }
    }

    #[test]
    fn permuted_native_headers_merge_values_aligned_by_name() {
        let mut buffer = CoalesceBuffer::default();
        let c = cfg();
        let eff = EffectiveBatching::from_global(&c);
        let rows_spec = [(11u64, "one"), (22, "two"), (33, "three"), (44, "four")];
        for (i, &(id, s)) in rows_spec.iter().enumerate() {
            let pkt = ab_packet(&[(id, s)], i % 2 == 0);
            let e = n_entry(i as u64 + 1, RouteTarget::DefaultPool, pkt);
            let res = buffer.add(e, &c, eff, PayloadFormat::Native, None);
            assert!(matches!(res, CoalesceAdd::Buffered(ref v) if v.is_empty()));
        }
        assert_eq!(
            buffer.len(),
            1,
            "одинаковый набор колонок в разном порядке даёт одну группу"
        );
        let flushed = buffer.flush_all();
        assert_eq!(flushed.len(), 1);
        let data = flushed[0].encode(PayloadFormat::Native).unwrap();
        assert_eq!(data.metadata.format, PayloadFormat::Native);
        assert_eq!(data.metadata.row_count, 4);
        assert!(
            data.columns.is_none(),
            "Native merged не несёт список колонок SQL"
        );
        assert!(data.insert_format.is_none());
        assert!(data.split_layout.is_some());

        let scan = scan_native(&data.payload).unwrap();
        assert_eq!(scan.blocks.len(), 1);
        assert_eq!(scan.total_rows, 4);
        let cols = &scan.blocks[0].columns;
        // Канонический порядок: a, b. Заголовок колонки a взят verbatim из первого встречного пакета.
        let names: Vec<&[u8]> = cols.iter().map(|c| &data.payload[c.name.clone()]).collect();
        assert_eq!(names, vec![b"a".as_slice(), b"b".as_slice()]);
        assert_eq!(
            flat_values(&data.payload, &cols[0]),
            ["11", "22", "33", "44"]
        );
        assert_eq!(
            flat_values(&data.payload, &cols[1]),
            ["one", "two", "three", "four"]
        );

        // Подблоки сплиттера пересобираются с одной шапкой и правильными строками.
        let layout = data.split_layout.as_ref().unwrap();
        let Some(SplitSlice::Native(left_b, left_rows)) = layout.slice(&data.payload, 0, 2) else {
            panic!("expected left Native slice")
        };
        let Some(SplitSlice::Native(right_b, right_rows)) = layout.slice(&data.payload, 2, 4)
        else {
            panic!("expected right Native slice")
        };
        assert_eq!((left_rows, right_rows), (2, 2));
        let ls = scan_native(&left_b).unwrap();
        let rs = scan_native(&right_b).unwrap();
        assert_eq!(ls.blocks.len(), 1);
        assert_eq!(rs.blocks.len(), 1);
        assert_eq!(flat_values(&left_b, &ls.blocks[0].columns[0]), ["11", "22"]);
        assert_eq!(
            flat_values(&right_b, &rs.blocks[0].columns[1]),
            ["three", "four"]
        );
        assert!(layout.slice(&data.payload, 4, 2).is_none());
        assert!(layout.slice(&data.payload, 0, 5).is_none());

        // Группа из 1 участника при flush сохраняет исходные байты пакета и batch_id.
        let mut b1 = CoalesceBuffer::default();
        let orig = ab_packet(&[(99, "solo")], false);
        let e1 = n_entry(77, RouteTarget::DefaultPool, orig.clone());
        let orig_id = e1.metadata.batch_id;
        let _ = b1.add(e1, &c, eff, PayloadFormat::Native, None);
        let f1 = b1.flush_all();
        let m1 = f1[0].encode(PayloadFormat::Native).unwrap();
        assert_eq!(m1.payload.as_ref(), orig.as_slice());
        assert_eq!(m1.metadata.batch_id, orig_id);
        assert!(m1.split_layout.is_none());
    }

    #[test]
    fn native_subsets_and_shards_stay_in_separate_groups_and_multi_block_sums_rows() {
        let mut buffer = CoalesceBuffer::default();
        let c = cfg();
        let eff = EffectiveBatching::from_global(&c);
        let ab = ab_packet(&[(1, "x")], true);
        // Пакет с одной колонкой a:
        let a_only = {
            let mut v = vec![1u8, 1u8, 1u8, b'a', 6u8];
            v.extend_from_slice(b"UInt64");
            v.extend_from_slice(&5u64.to_le_bytes());
            v
        };
        // Мультиблочный пакет: два блока одного набора {a,b} в разном порядке (1 + 2 строки).
        let mut multi = ab_packet(&[(10, "p")], true);
        multi.extend_from_slice(&ab_packet(&[(20, "q"), (30, "r")], false));

        let _ = buffer.add(
            n_entry(1, RouteTarget::DefaultPool, ab),
            &c,
            eff,
            PayloadFormat::Native,
            None,
        );
        let _ = buffer.add(
            n_entry(2, RouteTarget::DefaultPool, a_only),
            &c,
            eff,
            PayloadFormat::Native,
            None,
        );
        let _ = buffer.add(
            n_entry(3, RouteTarget::Shard(1), ab_packet(&[(2, "y")], false)),
            &c,
            eff,
            PayloadFormat::Native,
            None,
        );
        let _ = buffer.add(
            n_entry(4, RouteTarget::Shard(2), multi),
            &c,
            eff,
            PayloadFormat::Native,
            None,
        );
        assert_eq!(
            buffer.len(),
            4,
            "разные подмножества и разные шарды не смешиваются"
        );

        // Слияние двух мультиблочных/одноблочных пакетов одного набора {a,b} в группе Shard(1).
        let mut b2 = CoalesceBuffer::default();
        let _ = b2.add(
            n_entry(5, RouteTarget::Shard(1), ab_packet(&[(1, "x")], true)),
            &c,
            eff,
            PayloadFormat::Native,
            None,
        );
        let mut multi2 = ab_packet(&[(10, "p")], false);
        multi2.extend_from_slice(&ab_packet(&[(20, "q"), (30, "r")], true));
        let _ = b2.add(
            n_entry(6, RouteTarget::Shard(1), multi2),
            &c,
            eff,
            PayloadFormat::Native,
            None,
        );
        assert_eq!(b2.len(), 1);
        let fl = b2.flush_all();
        let m = fl[0].encode(PayloadFormat::Native).unwrap();
        assert_eq!(
            m.metadata.row_count, 4,
            "1 + (1 + 2) строк из всех блоков всех участников"
        );
        let s = scan_native(&m.payload).unwrap();
        assert_eq!(s.blocks.len(), 1);
        assert_eq!(s.blocks[0].num_rows, 4);
        assert_eq!(
            flat_values(&m.payload, &s.blocks[0].columns[0]),
            ["1", "10", "20", "30"]
        );
        assert_eq!(
            flat_values(&m.payload, &s.blocks[0].columns[1]),
            ["x", "p", "q", "r"]
        );
    }

    #[test]
    fn invalid_or_direct_disposition_native_in_buffer_is_direct() {
        let mut buffer = CoalesceBuffer::default();
        let c = cfg();
        let eff = EffectiveBatching::from_global(&c);
        // Мусорные байты -> Direct (страховка; основной отброс происходит в DeliveryLoop).
        let bad = buffer.add(
            n_entry(1, RouteTarget::DefaultPool, b"garbage".to_vec()),
            &c,
            eff,
            PayloadFormat::Native,
            None,
        );
        assert!(matches!(bad, CoalesceAdd::Direct(_)));
        // Tuple тип -> сканер UnsupportedType -> Direct в буфере (DeliveryLoop отбросит до буфера).
        let tuple_hex =
            "01030163145475706c652855496e74382c20537472696e6729000102027430027431027432";
        let mut bytes = Vec::new();
        for i in (0..tuple_hex.len()).step_by(2) {
            bytes.push(u8::from_str_radix(&tuple_hex[i..i + 2], 16).unwrap());
        }
        let tup = buffer.add(
            n_entry(2, RouteTarget::DefaultPool, bytes),
            &c,
            eff,
            PayloadFormat::Native,
            None,
        );
        assert!(matches!(tup, CoalesceAdd::Direct(_)));
    }
}
