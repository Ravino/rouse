//! Бинарный формат кадра append-only сегмента WAL и векторная запись без копирования payload.
//!
//! Layout кадра (все многобайтовые целые — little-endian):
//! - `magic[4]` = `RWL1`;
//! - `version: u8` = 1 (без trace-контекста) или 2 (с trace-контекстом, только с фичей `otel`);
//! - `kind: u8` (1 — батч, 2 — отметка о доставке);
//! - `reserved: u16` = 0;
//! - `metadata_len: u32`;
//! - `sequence: u64`;
//! - `payload_len: u64`;
//! - `metadata[metadata_len]` — бинарный `BatchMetadata`, а для version 2 сразу за ним
//!   trace-блок: `trace_id[16] || span_id[8] || trace_flags[1] || tracestate_len[u16 LE] || tracestate`;
//! - `payload[payload_len]`;
//! - `crc32c: u32` — контрольная сумма Castagnoli всех предыдущих байтов кадра.

use std::io::IoSlice;

use bytes::Bytes;
use crc32c::crc32c_append;
use rouse_core::BatchMetadata;

#[cfg(feature = "otel")]
use rouse_core::TraceContext;

use crate::error::OutboxError;

pub(crate) const FRAME_MAGIC: [u8; 4] = *b"RWL1";
pub(crate) const FRAME_VERSION: u8 = 1;
#[cfg(feature = "otel")]
pub(crate) const FRAME_VERSION_TRACE: u8 = 2;
/// Размер фиксированной части trace-блока: `trace_id(16) + span_id(8) + flags(1) + tracestate_len(2)`.
#[cfg(feature = "otel")]
pub(crate) const TRACE_BLOCK_FIXED_LEN: usize = 27;
pub(crate) const FIXED_HEADER_LEN: usize = 28;
pub(crate) const CRC_LEN: usize = 4;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum FrameKind {
    Batch = 1,
    Delivered = 2,
}

impl FrameKind {
    fn from_byte(value: u8) -> Result<Self, &'static str> {
        match value {
            1 => Ok(Self::Batch),
            2 => Ok(Self::Delivered),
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

/// Возвращает полную длину metadata-блока кадра, включая trace-блок для v2.
pub(crate) fn metadata_block_len(
    metadata: &BatchMetadata,
    #[cfg(feature = "otel")] trace_context: Option<&TraceContext>,
    #[cfg(not(feature = "otel"))] trace_context: Option<&()>,
) -> Result<usize, OutboxError> {
    let base = metadata
        .encoded_len()
        .map_err(|e| OutboxError::Codec(e.to_string()))?;
    #[cfg(feature = "otel")]
    if let Some(ctx) = trace_context {
        let tracestate_len = ctx.tracestate().map_or(0, str::len);
        return base
            .checked_add(TRACE_BLOCK_FIXED_LEN + tracestate_len)
            .ok_or(OutboxError::FrameOverflow);
    }
    let _ = trace_context;
    Ok(base)
}

/// Кодирует metadata-блок кадра (`BatchMetadata` + опциональный trace-блок v2).
pub(crate) fn encode_metadata_block(
    metadata: &BatchMetadata,
    #[cfg(feature = "otel")] trace_context: Option<&TraceContext>,
    #[cfg(not(feature = "otel"))] trace_context: Option<&()>,
) -> Result<(Vec<u8>, u8), OutboxError> {
    let mut buf = Vec::with_capacity(metadata_block_len(metadata, trace_context)?);
    metadata
        .encode(&mut buf)
        .map_err(|e| OutboxError::Codec(e.to_string()))?;
    #[cfg(feature = "otel")]
    if let Some(ctx) = trace_context {
        append_trace_block(&mut buf, ctx)?;
        return Ok((buf, FRAME_VERSION_TRACE));
    }
    let _ = trace_context;
    Ok((buf, FRAME_VERSION))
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

/// Декодирует metadata-блок кадра батча с учётом версии кадра.
///
/// Для v1 `BatchMetadata` обязан занимать весь блок; для v2 (только с фичей `otel`)
/// сразу после `BatchMetadata` декодируется обязательный trace-блок.
pub(crate) fn decode_metadata_block(
    meta_bytes: &[u8],
    version: u8,
) -> Result<(BatchMetadata, Option<rouse_core::TraceContext>), String> {
    let (metadata, consumed) = BatchMetadata::decode(meta_bytes)
        .map_err(|err| format!("ошибка декодирования метаданных: {err}"))?;
    if version == FRAME_VERSION {
        if consumed != meta_bytes.len() {
            return Err("метаданные не занимают весь блок".to_owned());
        }
        return Ok((metadata, None));
    }
    #[cfg(feature = "otel")]
    {
        if version == FRAME_VERSION_TRACE {
            let ctx = decode_trace_block(&meta_bytes[consumed..])?;
            return Ok((metadata, Some(ctx)));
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
    let supported = matches!(version, FRAME_VERSION | FRAME_VERSION_TRACE);
    #[cfg(not(feature = "otel"))]
    let supported = version == FRAME_VERSION;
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
    let metadata = match header.kind {
        FrameKind::Batch => {
            if meta_end == meta_start {
                return Err(OutboxError::CorruptFrame {
                    offset: 0,
                    reason: "пустые метаданные батча".to_owned(),
                });
            }
            let (meta, trace) =
                decode_metadata_block(&raw[meta_start..meta_end], header.version)
                    .map_err(|reason| OutboxError::CorruptFrame { offset: 0, reason })?;
            trace_context = trace;
            Some(meta)
        }
        FrameKind::Delivered => None,
    };
    let payload = Bytes::copy_from_slice(&raw[meta_end..crc_offset]);
    Ok(DecodedFrame {
        header,
        metadata,
        trace_context,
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
            let (encoded, version) = encode_metadata_block(&meta, Some(&ctx)).unwrap();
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
}
