//! Бинарный формат кадра append-only сегмента WAL и векторная запись без копирования payload.
//!
//! Layout кадра (все многобайтовые целые — little-endian):
//! - `magic[4]` = `RWL1`;
//! - `version: u8` = 1 (без trace-контекста), 2 (с trace-контекстом, только с фичей `otel`),
//!   3 (расширение `columns`/`body_kind` без trace) или 4 (расширение + trace, только `otel`);
//! - `kind: u8` (1 — батч, 2 — отметка о доставке, 3 — пакетная отметка о доставке);
//! - `reserved: u16` = 0;
//! - `metadata_len: u32`;
//! - `sequence: u64`;
//! - `payload_len: u64`;
//! - `metadata[metadata_len]` — для `Batch` бинарный `BatchMetadata`, затем для v3/v4 блок
//!   расширения `[body_kind: u8][num_columns: u16 LE]...`, затем для v2/v4 trace-блок:
//!   `trace_id[16] || span_id[8] || trace_flags[1] || tracestate_len[u16 LE] || tracestate`;
//!   для `Delivered`/`DeliveredMany` блок пуст (`metadata_len == 0`);
//! - `payload[payload_len]` (для `DeliveredMany` — `[count: u32 LE] + count * u64 LE`);
//! - `crc32c: u32` — контрольная сумма Castagnoli всех предыдущих байтов кадра.

use std::io::IoSlice;

use bytes::Bytes;
use crc32c::crc32c_append;
use rouse_core::BatchMetadata;

#[cfg(feature = "otel")]
use rouse_core::TraceContext;

use crate::error::OutboxError;
use crate::outbox::BodyKind;

pub(crate) const FRAME_MAGIC: [u8; 4] = *b"RWL1";
pub(crate) const FRAME_VERSION: u8 = 1;
#[cfg(feature = "otel")]
pub(crate) const FRAME_VERSION_TRACE: u8 = 2;
pub(crate) const FRAME_VERSION_COLS: u8 = 3;
#[cfg(feature = "otel")]
pub(crate) const FRAME_VERSION_COLS_TRACE: u8 = 4;
/// Размер фиксированной части trace-блока: `trace_id(16) + span_id(8) + flags(1) + tracestate_len(2)`.
#[cfg(feature = "otel")]
pub(crate) const TRACE_BLOCK_FIXED_LEN: usize = 27;
pub(crate) const FIXED_HEADER_LEN: usize = 28;
pub(crate) const CRC_LEN: usize = 4;
pub(crate) const MAX_COLUMNS_EXT: usize = 1024;
pub(crate) const MAX_COLUMN_NAME_BYTES: usize = 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum FrameKind {
    Batch = 1,
    Delivered = 2,
    DeliveredMany = 3,
}

impl FrameKind {
    fn from_byte(value: u8) -> Result<Self, &'static str> {
        match value {
            1 => Ok(Self::Batch),
            2 => Ok(Self::Delivered),
            3 => Ok(Self::DeliveredMany),
            _ => Err("неизвестный тип кадра"),
        }
    }
}

/// Возвращает версию кадра для записи: v1 без trace-контекста, v2 с контекстом.
pub(crate) fn frame_version(has_trace: bool) -> u8 {
    #[cfg(feature = "otel")]
    if has_trace {
        return FRAME_VERSION_TRACE;
    }
    #[cfg(not(feature = "otel"))]
    let _ = has_trace;
    FRAME_VERSION
}

fn select_frame_version(
    has_ext: bool,
    #[cfg(feature = "otel")] has_trace: bool,
    #[cfg(not(feature = "otel"))] has_trace: bool,
) -> u8 {
    #[cfg(feature = "otel")]
    {
        match (has_ext, has_trace) {
            (false, false) => FRAME_VERSION,
            (false, true) => FRAME_VERSION_TRACE,
            (true, false) => FRAME_VERSION_COLS,
            (true, true) => FRAME_VERSION_COLS_TRACE,
        }
    }
    #[cfg(not(feature = "otel"))]
    {
        let _ = has_trace;
        if has_ext {
            FRAME_VERSION_COLS
        } else {
            FRAME_VERSION
        }
    }
}

pub(crate) fn has_columns_ext(body_kind: BodyKind, columns: &[String]) -> bool {
    body_kind != BodyKind::Standard || !columns.is_empty()
}

fn columns_ext_len(columns: &[String]) -> usize {
    3 + columns.iter().map(|c| 2 + c.len()).sum::<usize>()
}

/// Дописывает блок `[body_kind: u8][num_columns: u16 LE]` + `[name_len: u16 LE][utf8]`.
pub(crate) fn append_columns_ext(
    out: &mut Vec<u8>,
    body_kind: BodyKind,
    columns: &[String],
) -> Result<(), OutboxError> {
    if columns.len() > MAX_COLUMNS_EXT {
        return Err(OutboxError::Codec(format!(
            "слишком много колонок в расширении кадра: {} > {MAX_COLUMNS_EXT}",
            columns.len()
        )));
    }
    for col in columns {
        if col.len() > MAX_COLUMN_NAME_BYTES || col.len() > usize::from(u16::MAX) {
            return Err(OutboxError::Codec(
                "имя колонки в расширении кадра превышает 1024 байта".to_owned(),
            ));
        }
    }
    out.push(body_kind as u8);
    out.extend_from_slice(&(columns.len() as u16).to_le_bytes());
    for col in columns {
        out.extend_from_slice(&(col.len() as u16).to_le_bytes());
        out.extend_from_slice(col.as_bytes());
    }
    Ok(())
}

/// Декодирует блок расширения колонок, возвращая `(body_kind, columns, consumed_bytes)`.
pub(crate) fn decode_columns_ext(bytes: &[u8]) -> Result<(BodyKind, Vec<String>, usize), String> {
    if bytes.len() < 3 {
        return Err("обрезанный блок расширения columns/body_kind".to_owned());
    }
    let body_kind = match bytes[0] {
        0 => BodyKind::Standard,
        1 => BodyKind::ValuesTuples,
        2 => BodyKind::ValuesTuplesInterpret,
        other => return Err(format!("недопустимый body_kind в WAL: {other}")),
    };
    let count = usize::from(u16::from_le_bytes([bytes[1], bytes[2]]));
    if count > MAX_COLUMNS_EXT {
        return Err(format!(
            "слишком много колонок в расширении кадра: {count} > {MAX_COLUMNS_EXT}"
        ));
    }
    let mut pos = 3usize;
    let mut columns = Vec::with_capacity(count);
    for _ in 0..count {
        let len_end = pos
            .checked_add(2)
            .ok_or_else(|| "переполнение длины колонки".to_owned())?;
        let raw_len = bytes
            .get(pos..len_end)
            .ok_or_else(|| "обрезана длина имени колонки".to_owned())?;
        let len = usize::from(u16::from_le_bytes([raw_len[0], raw_len[1]]));
        pos = len_end;
        if len > MAX_COLUMN_NAME_BYTES {
            return Err(format!("слишком длинное имя колонки в WAL: {len} байт"));
        }
        let end = pos
            .checked_add(len)
            .ok_or_else(|| "переполнение длины имени колонки".to_owned())?;
        let raw = bytes
            .get(pos..end)
            .ok_or_else(|| "обрезано имя колонки".to_owned())?;
        let name =
            std::str::from_utf8(raw).map_err(|_| "невалидный UTF-8 в имени колонки".to_owned())?;
        columns.push(name.to_owned());
        pos = end;
    }
    Ok((body_kind, columns, pos))
}

/// Возвращает полную длину metadata-блока кадра, включая расширение колонок и trace-блок.
pub(crate) fn metadata_block_len(
    metadata: &BatchMetadata,
    body_kind: BodyKind,
    columns: &[String],
    #[cfg(feature = "otel")] trace_context: Option<&TraceContext>,
    #[cfg(not(feature = "otel"))] trace_context: Option<&()>,
) -> Result<usize, OutboxError> {
    let base = metadata
        .encoded_len()
        .map_err(|e| OutboxError::Codec(e.to_string()))?;
    #[cfg(feature = "otel")]
    let total = {
        let total = if has_columns_ext(body_kind, columns) {
            base.checked_add(columns_ext_len(columns))
                .ok_or(OutboxError::FrameOverflow)?
        } else {
            base
        };
        if let Some(ctx) = trace_context {
            let tracestate_len = ctx.tracestate().map_or(0, str::len);
            total
                .checked_add(TRACE_BLOCK_FIXED_LEN + tracestate_len)
                .ok_or(OutboxError::FrameOverflow)?
        } else {
            total
        }
    };
    #[cfg(not(feature = "otel"))]
    let total = if has_columns_ext(body_kind, columns) {
        base.checked_add(columns_ext_len(columns))
            .ok_or(OutboxError::FrameOverflow)?
    } else {
        base
    };
    #[cfg(not(feature = "otel"))]
    let _ = trace_context;
    Ok(total)
}

/// Кодирует metadata-блок кадра и возвращает `(байты блока, версия кадра)`.
///
/// Расширение `columns`/`body_kind` и trace-блок добавляются только при их наличии;
/// при пустом расширении кадр побайтово совпадает с прежними v1/v2.
pub(crate) fn encode_metadata_block(
    metadata: &BatchMetadata,
    body_kind: BodyKind,
    columns: &[String],
    #[cfg(feature = "otel")] trace_context: Option<&TraceContext>,
    #[cfg(not(feature = "otel"))] trace_context: Option<&()>,
) -> Result<(Vec<u8>, u8), OutboxError> {
    let has_ext = has_columns_ext(body_kind, columns);
    let mut buf = Vec::with_capacity(metadata_block_len(
        metadata,
        body_kind,
        columns,
        #[cfg(feature = "otel")]
        trace_context,
        #[cfg(not(feature = "otel"))]
        trace_context,
    )?);
    metadata
        .encode(&mut buf)
        .map_err(|e| OutboxError::Codec(e.to_string()))?;
    if has_ext {
        append_columns_ext(&mut buf, body_kind, columns)?;
    }
    #[cfg(feature = "otel")]
    if let Some(ctx) = trace_context {
        append_trace_block(&mut buf, ctx)?;
    }
    let version = select_frame_version(
        has_ext,
        #[cfg(feature = "otel")]
        trace_context.is_some(),
        #[cfg(not(feature = "otel"))]
        false,
    );
    Ok((buf, version))
}

#[cfg(feature = "otel")]
fn append_trace_block(out: &mut Vec<u8>, ctx: &TraceContext) -> Result<(), OutboxError> {
    let tracestate = ctx.tracestate().unwrap_or("");
    let tracestate_len = u16::try_from(tracestate.len()).map_err(|_| OutboxError::FrameOverflow)?;
    out.reserve(TRACE_BLOCK_FIXED_LEN + tracestate.len());
    out.extend_from_slice(&ctx.trace_id());
    out.extend_from_slice(&ctx.span_id());
    out.push(ctx.trace_flags());
    out.extend_from_slice(&tracestate_len.to_le_bytes());
    out.extend_from_slice(tracestate.as_bytes());
    Ok(())
}

#[cfg(feature = "otel")]
fn decode_trace_block(bytes: &[u8]) -> Result<TraceContext, String> {
    if bytes.len() < TRACE_BLOCK_FIXED_LEN {
        return Err(format!(
            "обрезанный trace-блок v2: {} байт вместо минимум {TRACE_BLOCK_FIXED_LEN}",
            bytes.len()
        ));
    }
    let trace_id: [u8; 16] = bytes[0..16]
        .try_into()
        .map_err(|_| "некорректный trace_id в v2".to_owned())?;
    let span_id: [u8; 8] = bytes[16..24]
        .try_into()
        .map_err(|_| "некорректный span_id в v2".to_owned())?;
    let trace_flags = bytes[24];
    let tracestate_len = usize::from(u16::from_le_bytes([bytes[25], bytes[26]]));
    if TRACE_BLOCK_FIXED_LEN + tracestate_len != bytes.len() {
        return Err(format!(
            "trace-блок v2 имеет {} байт, а tracestate_len={tracestate_len}",
            bytes.len()
        ));
    }
    let tracestate = if tracestate_len == 0 {
        None
    } else {
        let raw = std::str::from_utf8(&bytes[TRACE_BLOCK_FIXED_LEN..])
            .map_err(|_| "невалидный UTF-8 в tracestate".to_owned())?;
        Some(raw.to_owned())
    };
    TraceContext::new(trace_id, span_id, trace_flags, tracestate)
        .map_err(|err| format!("некорректный TraceContext в WAL v2: {err}"))
}

/// Декодированный metadata-блок кадра батча.
#[derive(Debug, Clone)]
pub(crate) struct DecodedMetadataBlock {
    pub metadata: BatchMetadata,
    pub body_kind: BodyKind,
    pub columns: Vec<String>,
    pub trace_context: Option<rouse_core::TraceContext>,
}

/// Декодирует metadata-блок кадра батча с учётом версии кадра (`v1`/`v2`/`v3`/`v4`).
pub(crate) fn decode_metadata_block(
    meta_bytes: &[u8],
    version: u8,
) -> Result<DecodedMetadataBlock, String> {
    let (metadata, consumed) = BatchMetadata::decode(meta_bytes)
        .map_err(|err| format!("ошибка декодирования метаданных: {err}"))?;
    if version == FRAME_VERSION {
        if consumed != meta_bytes.len() {
            return Err("метаданные не занимают весь блок".to_owned());
        }
        return Ok(DecodedMetadataBlock {
            metadata,
            body_kind: BodyKind::Standard,
            columns: Vec::new(),
            trace_context: None,
        });
    }
    if version == FRAME_VERSION_COLS {
        let (body_kind, columns, ext_read) = decode_columns_ext(&meta_bytes[consumed..])?;
        if consumed + ext_read != meta_bytes.len() {
            return Err("после блока расширения v3 остались лишние байты".to_owned());
        }
        return Ok(DecodedMetadataBlock {
            metadata,
            body_kind,
            columns,
            trace_context: None,
        });
    }
    #[cfg(feature = "otel")]
    {
        if version == FRAME_VERSION_TRACE {
            let ctx = decode_trace_block(&meta_bytes[consumed..])?;
            return Ok(DecodedMetadataBlock {
                metadata,
                body_kind: BodyKind::Standard,
                columns: Vec::new(),
                trace_context: Some(ctx),
            });
        }
        if version == FRAME_VERSION_COLS_TRACE {
            let (body_kind, columns, ext_read) = decode_columns_ext(&meta_bytes[consumed..])?;
            let ctx = decode_trace_block(&meta_bytes[consumed + ext_read..])?;
            return Ok(DecodedMetadataBlock {
                metadata,
                body_kind,
                columns,
                trace_context: Some(ctx),
            });
        }
    }
    Err(format!("неподдерживаемая версия кадра: {version}"))
}

/// Заголовок декодированного кадра без полезной нагрузки.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct FrameHeader {
    pub version: u8,
    pub kind: FrameKind,
    pub sequence: u64,
    pub metadata_len: u32,
    pub payload_len: u64,
}

impl FrameHeader {
    /// Полный размер кадра на диске в байтах.
    pub fn total_len(&self) -> Result<u64, OutboxError> {
        (FIXED_HEADER_LEN as u64)
            .checked_add(u64::from(self.metadata_len))
            .and_then(|v| v.checked_add(self.payload_len))
            .and_then(|v| v.checked_add(CRC_LEN as u64))
            .ok_or(OutboxError::FrameOverflow)
    }
}

/// Сериализованный кадр, готовый к векторной записи в сегмент.
pub(crate) struct PreparedFrame {
    pub metadata: Vec<u8>,
    pub payload: Bytes,
    pub header: [u8; FIXED_HEADER_LEN],
    pub crc: [u8; CRC_LEN],
    pub total_len: u64,
}

impl PreparedFrame {
    pub fn encode(
        kind: FrameKind,
        sequence: u64,
        metadata: Vec<u8>,
        payload: Bytes,
        version: u8,
    ) -> Result<Self, OutboxError> {
        let metadata_len = u32::try_from(metadata.len()).map_err(|_| OutboxError::FrameOverflow)?;
        let payload_len = u64::try_from(payload.len()).map_err(|_| OutboxError::FrameOverflow)?;
        let mut header = [0u8; FIXED_HEADER_LEN];
        header[0..4].copy_from_slice(&FRAME_MAGIC);
        header[4] = version;
        header[5] = kind as u8;
        header[6..8].copy_from_slice(&0u16.to_le_bytes());
        header[8..12].copy_from_slice(&metadata_len.to_le_bytes());
        header[12..20].copy_from_slice(&sequence.to_le_bytes());
        header[20..28].copy_from_slice(&payload_len.to_le_bytes());

        let mut crc = crc32c_append(0, &header);
        crc = crc32c_append(crc, &metadata);
        crc = crc32c_append(crc, &payload);
        let crc_bytes = crc.to_le_bytes();
        let total_len = FrameHeader {
            version,
            kind,
            sequence,
            metadata_len,
            payload_len,
        }
        .total_len()?;

        Ok(Self {
            metadata,
            payload,
            header,
            crc: crc_bytes,
            total_len,
        })
    }

    /// Возвращает вектор срезов для одного системного вызова `writev`.
    pub fn as_io_slices(&self) -> [IoSlice<'_>; 4] {
        [
            IoSlice::new(&self.header),
            IoSlice::new(&self.metadata),
            IoSlice::new(&self.payload),
            IoSlice::new(&self.crc),
        ]
    }
}

/// Разбирает фиксированный заголовок кадра.
pub(crate) fn parse_header(bytes: &[u8; FIXED_HEADER_LEN]) -> Result<FrameHeader, &'static str> {
    if bytes[0..4] != FRAME_MAGIC {
        return Err("неверная сигнатура кадра");
    }
    let version = bytes[4];
    #[cfg(feature = "otel")]
    let supported = matches!(
        version,
        FRAME_VERSION | FRAME_VERSION_TRACE | FRAME_VERSION_COLS | FRAME_VERSION_COLS_TRACE
    );
    #[cfg(not(feature = "otel"))]
    let supported = version == FRAME_VERSION || version == FRAME_VERSION_COLS;
    if !supported {
        return Err("неподдерживаемая версия кадра");
    }
    let kind = FrameKind::from_byte(bytes[5])?;
    let metadata_len = u32::from_le_bytes(
        bytes[8..12]
            .try_into()
            .map_err(|_| "неверная длина метаданных")?,
    );
    let sequence = u64::from_le_bytes(
        bytes[12..20]
            .try_into()
            .map_err(|_| "неверный номер последовательности")?,
    );
    let payload_len = u64::from_le_bytes(
        bytes[20..28]
            .try_into()
            .map_err(|_| "неверная длина payload")?,
    );
    Ok(FrameHeader {
        version,
        kind,
        sequence,
        metadata_len,
        payload_len,
    })
}

/// Разобранный кадр WAL для тестов кодека.
#[cfg(test)]
pub(crate) struct DecodedFrame {
    pub header: FrameHeader,
    pub metadata: Option<BatchMetadata>,
    pub trace_context: Option<rouse_core::TraceContext>,
    pub columns: Vec<String>,
    pub body_kind: BodyKind,
    pub payload: Bytes,
}

/// Декодирует полный кадр (включая CRC32C и `BatchMetadata`) для property-тестов.
#[cfg(test)]
pub(crate) fn decode_frame(raw: &[u8]) -> Result<DecodedFrame, OutboxError> {
    if raw.len() < FIXED_HEADER_LEN + CRC_LEN {
        return Err(OutboxError::Codec(
            "кадр короче минимального размера".to_owned(),
        ));
    }
    let header_bytes: &[u8; FIXED_HEADER_LEN] = raw[..FIXED_HEADER_LEN]
        .try_into()
        .map_err(|_| OutboxError::Codec("неполный заголовок".to_owned()))?;
    let header = parse_header(header_bytes).map_err(|reason| OutboxError::CorruptFrame {
        offset: 0,
        reason: reason.to_owned(),
    })?;
    let expected_len =
        usize::try_from(header.total_len()?).map_err(|_| OutboxError::FrameOverflow)?;
    if raw.len() != expected_len {
        return Err(OutboxError::CorruptFrame {
            offset: 0,
            reason: format!(
                "длина кадра {} не совпадает с ожидаемой {expected_len}",
                raw.len()
            ),
        });
    }
    let crc_offset = raw.len() - CRC_LEN;
    let expected_crc = u32::from_le_bytes(
        raw[crc_offset..]
            .try_into()
            .map_err(|_| OutboxError::Codec("неверный CRC".to_owned()))?,
    );
    let actual_crc = crc32c::crc32c(&raw[..crc_offset]);
    if actual_crc != expected_crc {
        return Err(OutboxError::CorruptFrame {
            offset: 0,
            reason: format!(
                "CRC32C не совпадает: ожидался {expected_crc:#x}, вычислен {actual_crc:#x}"
            ),
        });
    }
    let meta_start = FIXED_HEADER_LEN;
    let meta_end = meta_start + header.metadata_len as usize;
    let mut trace_context = None;
    let mut columns = Vec::new();
    let mut body_kind = BodyKind::Standard;
    let metadata = match header.kind {
        FrameKind::Batch => {
            if meta_end == meta_start {
                return Err(OutboxError::CorruptFrame {
                    offset: 0,
                    reason: "пустые метаданные батча".to_owned(),
                });
            }
            let decoded = decode_metadata_block(&raw[meta_start..meta_end], header.version)
                .map_err(|reason| OutboxError::CorruptFrame { offset: 0, reason })?;
            trace_context = decoded.trace_context;
            columns = decoded.columns;
            body_kind = decoded.body_kind;
            Some(decoded.metadata)
        }
        FrameKind::Delivered | FrameKind::DeliveredMany => None,
    };
    let payload = Bytes::copy_from_slice(&raw[meta_end..crc_offset]);
    Ok(DecodedFrame {
        header,
        metadata,
        trace_context,
        columns,
        body_kind,
        payload,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use rouse_core::{
        BatchId, BundleHash, Compression, Generation, PayloadFormat, RouteTarget, SchemaId,
    };

    fn sample_metadata() -> BatchMetadata {
        BatchMetadata {
            batch_id: BatchId::new(),
            bundle_hash: BundleHash::compute(b"bundle"),
            schema_id: SchemaId(7),
            schema_generation: Generation(2),
            route_generation: Generation(3),
            stream: "db.events@1".to_owned(),
            target: RouteTarget::Shard(1),
            format: PayloadFormat::ArrowIpc,
            compression: Compression::None,
            row_count: 3,
            uncompressed_bytes: 11,
            created_at_unix_ms: 1_800_000_000_000,
            pinned_route: None,
        }
    }

    fn encode_raw(
        kind: FrameKind,
        sequence: u64,
        metadata: BatchMetadata,
        trace: Option<&[u8]>,
        payload: Bytes,
    ) -> Vec<u8> {
        let mut meta_buf = Vec::new();
        metadata.encode(&mut meta_buf).unwrap();
        let version = frame_version(trace.is_some());
        if let Some(trace) = trace {
            meta_buf.extend_from_slice(trace);
        }
        let frame = PreparedFrame::encode(kind, sequence, meta_buf, payload, version).unwrap();
        let mut raw = Vec::new();
        raw.extend_from_slice(&frame.header);
        raw.extend_from_slice(&frame.metadata);
        raw.extend_from_slice(&frame.payload);
        raw.extend_from_slice(&frame.crc);
        raw
    }

    #[test]
    fn frame_roundtrip_batch_and_delivered() {
        let meta = sample_metadata();
        let payload = Bytes::from_static(b"hello world");
        let raw = encode_raw(FrameKind::Batch, 42, meta.clone(), None, payload.clone());

        let decoded = decode_frame(&raw).unwrap();
        assert_eq!(decoded.header.version, FRAME_VERSION);
        assert_eq!(decoded.header.sequence, 42);
        assert_eq!(decoded.metadata.unwrap(), meta);
        assert!(decoded.trace_context.is_none());
        assert_eq!(decoded.payload, payload);

        let delivered = PreparedFrame::encode(
            FrameKind::Delivered,
            42,
            Vec::new(),
            Bytes::new(),
            FRAME_VERSION,
        )
        .unwrap();
        let mut raw = Vec::new();
        raw.extend_from_slice(&delivered.header);
        raw.extend_from_slice(&delivered.crc);
        let decoded = decode_frame(&raw).unwrap();
        assert_eq!(decoded.header.kind, FrameKind::Delivered);
        assert!(decoded.metadata.is_none());
        assert!(decoded.payload.is_empty());
    }

    #[cfg(feature = "otel")]
    #[test]
    fn trace_block_v2_roundtrip_and_faults() {
        let meta = sample_metadata();
        let sampled = TraceContext::from_w3c(
            "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01",
            Some("congo=t61rcWkgMzE"),
        )
        .unwrap();
        let unsampled_no_state = TraceContext::from_w3c(
            "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-00",
            None,
        )
        .unwrap();

        for ctx in [sampled, unsampled_no_state] {
            let (encoded, version) =
                encode_metadata_block(&meta, BodyKind::Standard, &[], Some(&ctx)).unwrap();
            assert_eq!(version, FRAME_VERSION_TRACE);
            let raw = encode_raw(
                FrameKind::Batch,
                7,
                meta.clone(),
                Some(&encoded[meta.encoded_len().unwrap()..]),
                Bytes::from_static(b"payload"),
            );
            let decoded = decode_frame(&raw).unwrap();
            assert_eq!(decoded.header.version, FRAME_VERSION_TRACE);
            assert_eq!(decoded.trace_context, Some(ctx));
            assert_eq!(decoded.payload, Bytes::from_static(b"payload"));
        }

        // Нулевой tracestate_len означает отсутствие контекста.
        let mut zero_state = Vec::new();
        zero_state.extend_from_slice(&[1; 16]);
        zero_state.extend_from_slice(&[2; 8]);
        zero_state.push(1);
        zero_state.extend_from_slice(&0u16.to_le_bytes());
        let raw = encode_raw(
            FrameKind::Batch,
            8,
            meta.clone(),
            Some(&zero_state),
            Bytes::new(),
        );
        let decoded = decode_frame(&raw).unwrap();
        assert_eq!(
            decoded.trace_context.unwrap(),
            TraceContext::new([1; 16], [2; 8], 1, None).unwrap()
        );

        // Обрезанный trace-блок (меньше 27 байт) отклоняется.
        let raw = encode_raw(
            FrameKind::Batch,
            9,
            meta.clone(),
            Some(&[1, 2, 3]),
            Bytes::new(),
        );
        assert!(decode_frame(&raw).is_err());

        // Несовпадение tracestate_len с остатком блока отклоняется.
        let mut bad_len = zero_state.clone();
        bad_len[25] = 5;
        let raw = encode_raw(FrameKind::Batch, 10, meta, Some(&bad_len), Bytes::new());
        assert!(decode_frame(&raw).is_err());
    }

    #[test]
    fn default_columns_and_standard_keep_v1_bytes_bitwise() {
        let meta = sample_metadata();
        let (encoded, version) =
            encode_metadata_block(&meta, BodyKind::Standard, &[], None).unwrap();
        assert_eq!(version, FRAME_VERSION);
        let mut manual = Vec::new();
        meta.encode(&mut manual).unwrap();
        assert_eq!(
            encoded, manual,
            "пустое расширение не добавляет ни одного байта"
        );
        assert_eq!(
            metadata_block_len(&meta, BodyKind::Standard, &[], None).unwrap(),
            manual.len()
        );

        // Даже при заданных колонках вид Standard без списка — непустое расширение (v3),
        // а `BodyKind::ValuesTuples` с пустым списком колонок — тоже v3 (body_kind != 0).
        let (v3_buf, v3_ver) =
            encode_metadata_block(&meta, BodyKind::ValuesTuples, &[], None).unwrap();
        assert_eq!(v3_ver, FRAME_VERSION_COLS);
        let decoded = decode_metadata_block(&v3_buf, v3_ver).unwrap();
        assert_eq!(decoded.body_kind, BodyKind::ValuesTuples);
        assert!(decoded.columns.is_empty());
        assert_eq!(decoded.metadata, meta);
    }

    #[test]
    fn values_interpret_body_kind_roundtrip_and_default_bytes_unchanged() {
        let meta = sample_metadata();
        let columns = vec!["id".to_owned(), "s".to_owned()];

        // Дефолтный Values кадр побайтово равен ручной сборке прежнего расширения v3 с байтом 1.
        let (default_buf, default_ver) =
            encode_metadata_block(&meta, BodyKind::ValuesTuples, &columns, None).unwrap();
        assert_eq!(default_ver, FRAME_VERSION_COLS);
        let mut manual = Vec::new();
        meta.encode(&mut manual).unwrap();
        manual.push(1u8);
        manual.extend_from_slice(&(columns.len() as u16).to_le_bytes());
        for col in &columns {
            manual.extend_from_slice(&(col.len() as u16).to_le_bytes());
            manual.extend_from_slice(col.as_bytes());
        }
        assert_eq!(default_buf, manual);
        assert_eq!(BodyKind::ValuesTuples as u8, 1);
        assert_eq!(BodyKind::ValuesTuplesInterpret as u8, 2);

        // Новый вариант пишет 2 в тот же байт body_kind и читается обратно с теми же колонками.
        let (interp_buf, interp_ver) =
            encode_metadata_block(&meta, BodyKind::ValuesTuplesInterpret, &columns, None).unwrap();
        assert_eq!(interp_ver, FRAME_VERSION_COLS);
        assert_eq!(interp_buf.len(), default_buf.len());
        assert_eq!(interp_buf[meta.encoded_len().unwrap()], 2);
        let decoded = decode_metadata_block(&interp_buf, interp_ver).unwrap();
        assert_eq!(decoded.body_kind, BodyKind::ValuesTuplesInterpret);
        assert!(decoded.body_kind.is_values_tuples());
        assert_eq!(decoded.columns, columns);
        assert_eq!(decoded.metadata, meta);

        let frame = PreparedFrame::encode(
            FrameKind::Batch,
            12,
            interp_buf.clone(),
            Bytes::from_static(b"(1,'x')"),
            interp_ver,
        )
        .unwrap();
        let mut raw = Vec::new();
        raw.extend_from_slice(&frame.header);
        raw.extend_from_slice(&frame.metadata);
        raw.extend_from_slice(&frame.payload);
        raw.extend_from_slice(&frame.crc);
        let decoded_frame = decode_frame(&raw).unwrap();
        assert_eq!(decoded_frame.body_kind, BodyKind::ValuesTuplesInterpret);
        assert_eq!(decoded_frame.columns, columns);
        assert_eq!(decoded_frame.payload, Bytes::from_static(b"(1,'x')"));
    }

    #[test]
    fn columns_ext_v3_roundtrip_and_validation_limits() {
        let meta = sample_metadata();
        let columns = vec!["id".to_owned(), "txt".to_owned(), "колонка".to_owned()];
        let (buf, version) =
            encode_metadata_block(&meta, BodyKind::ValuesTuples, &columns, None).unwrap();
        assert_eq!(version, FRAME_VERSION_COLS);
        let decoded = decode_metadata_block(&buf, version).unwrap();
        assert_eq!(decoded.body_kind, BodyKind::ValuesTuples);
        assert_eq!(decoded.columns, columns);
        assert_eq!(decoded.metadata, meta);
        assert!(decoded.trace_context.is_none());

        let frame = PreparedFrame::encode(
            FrameKind::Batch,
            11,
            buf.clone(),
            Bytes::from_static(b"raw"),
            version,
        )
        .unwrap();
        let mut raw = Vec::new();
        raw.extend_from_slice(&frame.header);
        raw.extend_from_slice(&frame.metadata);
        raw.extend_from_slice(&frame.payload);
        raw.extend_from_slice(&frame.crc);
        let decoded_frame = decode_frame(&raw).unwrap();
        assert_eq!(decoded_frame.columns, columns);
        assert_eq!(decoded_frame.body_kind, BodyKind::ValuesTuples);
        assert_eq!(decoded_frame.payload, Bytes::from_static(b"raw"));

        // Хвост после блока расширения в v3 запрещён.
        let mut trailing = buf.clone();
        trailing.push(0);
        assert!(decode_metadata_block(&trailing, version).is_err());

        // Неизвестный body_kind и превышение лимита колонок отклоняются.
        let mut bad_kind = buf.clone();
        let base_len = meta.encoded_len().unwrap();
        bad_kind[base_len] = 3;
        assert!(decode_metadata_block(&bad_kind, version).is_err());

        let too_many = vec!["a".to_owned(); MAX_COLUMNS_EXT + 1];
        assert!(encode_metadata_block(&meta, BodyKind::Standard, &too_many, None).is_err());
        let too_long = vec!["a".repeat(MAX_COLUMN_NAME_BYTES + 1)];
        assert!(encode_metadata_block(&meta, BodyKind::Standard, &too_long, None).is_err());

        // `DeliveredMany` — обычный кадр v1 с пустым metadata-блоком.
        let mut payload = Vec::new();
        payload.extend_from_slice(&2u32.to_le_bytes());
        payload.extend_from_slice(&3u64.to_le_bytes());
        payload.extend_from_slice(&7u64.to_le_bytes());
        let frame = PreparedFrame::encode(
            FrameKind::DeliveredMany,
            7,
            Vec::new(),
            Bytes::from(payload.clone()),
            FRAME_VERSION,
        )
        .unwrap();
        let mut raw = Vec::new();
        raw.extend_from_slice(&frame.header);
        raw.extend_from_slice(&frame.crc);
        // Собираем полный raw с payload.
        let mut full = Vec::new();
        full.extend_from_slice(&frame.header);
        full.extend_from_slice(&frame.payload);
        full.extend_from_slice(&frame.crc);
        assert!(
            decode_frame(&raw).is_err(),
            "без payload длина кадра не сходится"
        );
        let decoded = decode_frame(&full).unwrap();
        assert_eq!(decoded.header.kind, FrameKind::DeliveredMany);
        assert_eq!(decoded.header.version, FRAME_VERSION);
        assert_eq!(decoded.payload, Bytes::from(payload));
    }

    #[cfg(feature = "otel")]
    #[test]
    fn columns_ext_v4_trace_roundtrip() {
        let meta = sample_metadata();
        let ctx = TraceContext::from_w3c(
            "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01",
            Some("congo=t61rcWkgMzE"),
        )
        .unwrap();
        let columns = vec!["a".to_owned(), "b".to_owned()];
        let (buf, version) =
            encode_metadata_block(&meta, BodyKind::ValuesTuples, &columns, Some(&ctx)).unwrap();
        assert_eq!(version, FRAME_VERSION_COLS_TRACE);
        let decoded = decode_metadata_block(&buf, version).unwrap();
        assert_eq!(decoded.columns, columns);
        assert_eq!(decoded.body_kind, BodyKind::ValuesTuples);
        assert_eq!(decoded.trace_context, Some(ctx));

        // Расширение + trace, но при отсутствии trace-контекста остаётся v3, а не v2.
        let (_, v3) = encode_metadata_block(&meta, BodyKind::Standard, &columns, None).unwrap();
        assert_eq!(v3, FRAME_VERSION_COLS);
    }
}
