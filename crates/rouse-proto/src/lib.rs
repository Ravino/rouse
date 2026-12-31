//! Wire-контракты Rouse 2.0 (`prost`/`tonic` baseline) и преобразования на границе в `rouse-core`.
//!
//! Сгенерированные типы находятся в модуле [`v1`]. Доменная модель остаётся чистой:
//! конверсии `wire ↔ domain` расположены здесь, а не в `rouse-core`.

#![forbid(unsafe_code)]

use rouse_core::{
    AckStatus as CoreAckStatus, BatchId, BatchMetadata as CoreBatchMetadata, BundleHash,
    Compression as CoreCompression, CoreError, CreditGrant, DeliveryAck as CoreDeliveryAck,
    Generation, PayloadFormat as CorePayloadFormat, RouteTarget, SchemaId, TraceContext,
};
use thiserror::Error;

/// Сгенерированные `prost`/`tonic` типы пакета `rouse.v1`.
// oneof-обёртки protobuf (`StreamRequest::Body`) содержат разные по размеру message-варианты.
#[allow(clippy::large_enum_variant)]
pub mod v1 {
    tonic::include_proto!("rouse.v1");
}

impl v1::BatchFrame {
    /// Записывает W3C-контекст в additive-поля кадра (`None` очищает оба поля).
    pub fn set_trace_context(&mut self, context: Option<&TraceContext>) {
        self.traceparent = context.map_or_else(String::new, TraceContext::to_traceparent);
        self.tracestate = context
            .and_then(|ctx| ctx.tracestate())
            .unwrap_or_default()
            .to_owned();
    }

    /// Извлекает W3C-контекст из кадра.
    ///
    /// Пустой `traceparent` означает отсутствие контекста. Невалидный `traceparent`
    /// мягко отбрасывается вместе с `tracestate` (`None`); невалидный или oversized
    /// `tracestate` отбрасывается отдельно без потери `traceparent`. Кадр не отклоняется.
    pub fn trace_context(&self) -> Option<TraceContext> {
        if self.traceparent.is_empty() {
            return None;
        }
        let tracestate = (!self.tracestate.is_empty()).then_some(self.tracestate.as_str());
        TraceContext::from_w3c(&self.traceparent, tracestate).ok()
    }
}

/// Бинарный кодек постоянного TCP-транспорта `tcp-meow`.
pub mod meow;

/// Wire-контракты P2P offload бандлов (gossipsub announcements и chunk request-response).
pub mod p2p;

/// Ошибки преобразования wire-представления в доменные типы.
#[derive(Debug, Error)]
pub enum ProtoError {
    /// Некорректное значение доменного типа (длина хеша, версия enum).
    #[error("некорректные метаданные батча: {0}")]
    Domain(#[from] CoreError),
    /// Неизвестный или не заданный enum protobuf.
    #[error("неизвестное значение поля {field}: {value}")]
    UnknownEnum {
        /// Имя поля.
        field: &'static str,
        /// Числовое значение.
        value: i32,
    },
    /// Отсутствует обязательное вложенное сообщение.
    #[error("отсутствует обязательное поле {0}")]
    MissingField(&'static str),
    /// Нулевой кредит.
    #[error("кредит должен быть положительным по количеству и байтам")]
    InvalidCredits,
    /// Поле `dedup_token` противоречит `batch_id`.
    #[error("dedup_token не соответствует batch_id")]
    DedupTokenMismatch,
}

fn to_enum_err(field: &'static str, value: i32) -> ProtoError {
    ProtoError::UnknownEnum { field, value }
}

impl From<&CoreBatchMetadata> for v1::BatchMetadata {
    fn from(meta: &CoreBatchMetadata) -> Self {
        let (target, compression, format) = (
            match meta.target {
                RouteTarget::DefaultPool => (0, false),
                RouteTarget::Shard(shard) => (shard, true),
            },
            match meta.compression {
                CoreCompression::None => (v1::Compression::None, 0),
                CoreCompression::Zstd { level } => (v1::Compression::Zstd, level),
                CoreCompression::Lz4 => (v1::Compression::Lz4, 0),
            },
            match meta.format {
                CorePayloadFormat::ArrowIpc => v1::PayloadFormat::ArrowIpc,
                CorePayloadFormat::Native => v1::PayloadFormat::Native,
                CorePayloadFormat::RowBinary => v1::PayloadFormat::RowBinary,
                CorePayloadFormat::JsonEachRow => v1::PayloadFormat::JsonEachRow,
                CorePayloadFormat::RawBytes => v1::PayloadFormat::RawBytes,
            },
        );
        Self {
            batch_id: meta.batch_id.as_bytes().to_vec(),
            bundle_hash: meta.bundle_hash.as_bytes().to_vec(),
            schema_id: meta.schema_id.0,
            schema_generation: meta.schema_generation.0,
            route_generation: meta.route_generation.0,
            stream: meta.stream.clone(),
            logical_shard: target.0,
            has_explicit_shard: target.1,
            format: format as i32,
            compression: compression.0 as i32,
            compression_level: compression.1,
            row_count: meta.row_count,
            uncompressed_bytes: meta.uncompressed_bytes,
            created_at_unix_ms: meta.created_at_unix_ms,
            dedup_token: meta.batch_id.dedup_token(),
        }
    }
}

impl TryFrom<v1::BatchMetadata> for CoreBatchMetadata {
    type Error = ProtoError;

    fn try_from(wire: v1::BatchMetadata) -> Result<Self, Self::Error> {
        let batch_id = BatchId::from_slice(&wire.batch_id)?;
        if !wire.dedup_token.is_empty() && wire.dedup_token != batch_id.dedup_token() {
            return Err(ProtoError::DedupTokenMismatch);
        }
        let format =
            v1::PayloadFormat::try_from(wire.format).map_err(|e| to_enum_err("format", e.0))?;
        let compression = v1::Compression::try_from(wire.compression)
            .map_err(|e| to_enum_err("compression", e.0))?;
        let format = match format {
            v1::PayloadFormat::Unspecified => return Err(to_enum_err("format", wire.format)),
            v1::PayloadFormat::ArrowIpc => CorePayloadFormat::ArrowIpc,
            v1::PayloadFormat::Native => CorePayloadFormat::Native,
            v1::PayloadFormat::RowBinary => CorePayloadFormat::RowBinary,
            v1::PayloadFormat::JsonEachRow => CorePayloadFormat::JsonEachRow,
            v1::PayloadFormat::RawBytes => CorePayloadFormat::RawBytes,
        };
        let compression = match compression {
            v1::Compression::Unspecified => {
                return Err(to_enum_err("compression", wire.compression));
            }
            v1::Compression::None => CoreCompression::None,
            v1::Compression::Zstd => CoreCompression::Zstd {
                level: wire.compression_level,
            },
            v1::Compression::Lz4 => CoreCompression::Lz4,
        };
        Ok(Self {
            batch_id,
            bundle_hash: BundleHash::from_slice(&wire.bundle_hash)?,
            schema_id: SchemaId(wire.schema_id),
            schema_generation: Generation(wire.schema_generation),
            route_generation: Generation(wire.route_generation),
            stream: wire.stream,
            target: if wire.has_explicit_shard {
                RouteTarget::Shard(wire.logical_shard)
            } else {
                RouteTarget::DefaultPool
            },
            format,
            compression,
            row_count: wire.row_count,
            uncompressed_bytes: wire.uncompressed_bytes,
            created_at_unix_ms: wire.created_at_unix_ms,
            pinned_route: None,
        })
    }
}

impl From<CreditGrant> for v1::Credits {
    fn from(grant: CreditGrant) -> Self {
        Self {
            max_in_flight_batches: grant.max_in_flight_batches,
            max_in_flight_bytes: grant.max_in_flight_bytes,
            sequence: grant.sequence,
        }
    }
}

impl TryFrom<v1::Credits> for CreditGrant {
    type Error = ProtoError;

    fn try_from(wire: v1::Credits) -> Result<Self, Self::Error> {
        let grant = Self {
            max_in_flight_batches: wire.max_in_flight_batches,
            max_in_flight_bytes: wire.max_in_flight_bytes,
            sequence: wire.sequence,
        };
        if !grant.is_valid() {
            return Err(ProtoError::InvalidCredits);
        }
        Ok(grant)
    }
}

/// Доменное подтверждение вместе с порядковым номером кадра в потоке.
///
/// `sequence` связывает ACK с `BatchFrame.sequence` и используется для освобождения кредита.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StreamDeliveryAck {
    /// Порядковый номер подтверждаемого `BatchFrame`.
    pub sequence: u64,
    /// Прикладной результат доставки.
    pub ack: CoreDeliveryAck,
}

impl From<StreamDeliveryAck> for v1::DeliveryAck {
    fn from(stream_ack: StreamDeliveryAck) -> Self {
        let ack = &stream_ack.ack;
        Self {
            batch_id: ack.batch_id.as_bytes().to_vec(),
            sequence: stream_ack.sequence,
            status: match ack.status {
                CoreAckStatus::Delivered => v1::AckStatus::Delivered as i32,
                CoreAckStatus::Retryable => v1::AckStatus::Retryable as i32,
                CoreAckStatus::Permanent => v1::AckStatus::Permanent as i32,
                CoreAckStatus::Cancelled => v1::AckStatus::Cancelled as i32,
            },
            rows_written: ack.rows_written,
            http_status: ack.http_status.map(u32::from),
            clickhouse_code: ack.clickhouse_code,
            message: ack.message.clone(),
        }
    }
}

impl From<(u64, &CoreDeliveryAck)> for v1::DeliveryAck {
    fn from((sequence, ack): (u64, &CoreDeliveryAck)) -> Self {
        StreamDeliveryAck {
            sequence,
            ack: ack.clone(),
        }
        .into()
    }
}

impl TryFrom<v1::DeliveryAck> for StreamDeliveryAck {
    type Error = ProtoError;

    fn try_from(wire: v1::DeliveryAck) -> Result<Self, Self::Error> {
        let status =
            v1::AckStatus::try_from(wire.status).map_err(|e| to_enum_err("status", e.0))?;
        let status = match status {
            v1::AckStatus::Unspecified => return Err(to_enum_err("status", wire.status)),
            v1::AckStatus::Delivered => CoreAckStatus::Delivered,
            v1::AckStatus::Retryable => CoreAckStatus::Retryable,
            v1::AckStatus::Permanent => CoreAckStatus::Permanent,
            v1::AckStatus::Cancelled => CoreAckStatus::Cancelled,
        };
        Ok(Self {
            sequence: wire.sequence,
            ack: CoreDeliveryAck {
                batch_id: BatchId::from_slice(&wire.batch_id)?,
                status,
                rows_written: wire.rows_written,
                http_status: wire
                    .http_status
                    .map(u16::try_from)
                    .transpose()
                    .map_err(|_| ProtoError::UnknownEnum {
                        field: "http_status",
                        value: -1,
                    })?,
                clickhouse_code: wire.clickhouse_code,
                message: wire.message,
            },
        })
    }
}

impl TryFrom<v1::PushBatchRequest> for (CoreBatchMetadata, bytes::Bytes) {
    type Error = ProtoError;

    fn try_from(wire: v1::PushBatchRequest) -> Result<Self, Self::Error> {
        let mut wire_meta = wire.metadata.ok_or(ProtoError::MissingField("metadata"))?;
        // Пустой batch_id обрабатывается до доменной конверсии 16-байтного идентификатора:
        // при заданном dedup_key выводится детерминированный ID, иначе генерируется новый.
        if wire_meta.batch_id.is_empty() {
            wire_meta.batch_id = if wire.dedup_key.is_empty() {
                BatchId::new().as_bytes().to_vec()
            } else {
                BatchId::from_dedup_key(wire.dedup_key.as_bytes())
                    .as_bytes()
                    .to_vec()
            };
        }
        let mut meta = CoreBatchMetadata::try_from(wire_meta)?;
        if !wire.dedup_key.is_empty() {
            let derived = BatchId::from_dedup_key(wire.dedup_key.as_bytes());
            if meta.batch_id != derived {
                return Err(ProtoError::DedupTokenMismatch);
            }
            meta.batch_id = derived;
        }
        if meta.created_at_unix_ms == 0 {
            meta.created_at_unix_ms = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX));
        }
        if meta.uncompressed_bytes == 0 && !wire.payload.is_empty() {
            meta.uncompressed_bytes = wire.payload.len() as u64;
        }
        Ok((meta, bytes::Bytes::from(wire.payload)))
    }
}

impl From<rouse_core::BatchMetadata> for v1::BatchMetadata {
    fn from(meta: rouse_core::BatchMetadata) -> Self {
        Self::from(&meta)
    }
}

impl From<(rouse_core::BatchId, u64, u64, bool)> for v1::PushBatchResponse {
    fn from(
        (batch_id, sequence, frame_bytes, deduplicated): (rouse_core::BatchId, u64, u64, bool),
    ) -> Self {
        Self {
            batch_id: batch_id.as_bytes().to_vec(),
            sequence,
            frame_bytes,
            deduplicated,
        }
    }
}

impl From<rouse_core::BatchId> for v1::PushBatchResponse {
    fn from(batch_id: rouse_core::BatchId) -> Self {
        Self {
            batch_id: batch_id.as_bytes().to_vec(),
            sequence: 0,
            frame_bytes: 0,
            deduplicated: true,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use prost::Message;

    fn sample_meta() -> CoreBatchMetadata {
        CoreBatchMetadata {
            batch_id: BatchId::new(),
            bundle_hash: BundleHash::compute(b"bundle"),
            schema_id: SchemaId(99),
            schema_generation: Generation(4),
            route_generation: Generation(2),
            stream: "db.events".to_owned(),
            target: RouteTarget::Shard(5),
            format: CorePayloadFormat::ArrowIpc,
            compression: CoreCompression::Zstd { level: 3 },
            row_count: 512,
            uncompressed_bytes: 32768,
            created_at_unix_ms: 1_800_000_000_000,
            pinned_route: None,
        }
    }

    #[test]
    fn prost_wire_roundtrip_and_domain_conversion() {
        let meta = sample_meta();
        let wire = v1::BatchMetadata::from(&meta);
        let frame = v1::BatchFrame {
            metadata: Some(wire),
            payload: b"arrow-ipc-frame".to_vec(),
            sequence: 7,
            traceparent: String::new(),
            tracestate: String::new(),
            sql_query: "INSERT INTO `db`.`events` FORMAT ArrowStream".into(),
            query_params: vec![v1::QueryParam {
                key: "log_comment".into(),
                value: "test".into(),
            }],
        };
        let encoded = frame.encode_to_vec();
        let decoded = v1::BatchFrame::decode(encoded.as_slice()).unwrap();
        let restored = CoreBatchMetadata::try_from(decoded.metadata.clone().unwrap()).unwrap();
        assert_eq!(restored, meta);
        assert_eq!(decoded.payload, b"arrow-ipc-frame");
        assert_eq!(decoded.sql_query, frame.sql_query);
        assert_eq!(decoded.query_params.len(), 1);
    }

    #[test]
    fn batch_frame_w3c_helpers_tolerate_invalid_fields() {
        let ctx = TraceContext::from_w3c(
            "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
            Some("congo=t61rcWkgMzE"),
        )
        .unwrap();
        let mut frame = v1::BatchFrame::default();
        assert_eq!(frame.trace_context(), None);

        frame.set_trace_context(Some(&ctx));
        let decoded = v1::BatchFrame::decode(frame.encode_to_vec().as_slice()).unwrap();
        assert_eq!(decoded.trace_context(), Some(ctx));

        let mut invalid_parent = decoded.clone();
        invalid_parent.traceparent = "not-w3c".to_owned();
        assert_eq!(invalid_parent.trace_context(), None);

        let mut invalid_state = decoded.clone();
        invalid_state.tracestate = "x".repeat(4097);
        let recovered = invalid_state.trace_context().expect("traceparent валиден");
        assert_eq!(recovered.tracestate(), None);

        let mut cleared = decoded;
        cleared.set_trace_context(None);
        assert!(cleared.traceparent.is_empty());
        assert!(cleared.tracestate.is_empty());
        assert_eq!(cleared.trace_context(), None);
    }

    #[test]
    fn rejects_invalid_lengths_and_unspecified_enums() {
        let mut wire = v1::BatchMetadata::from(&sample_meta());
        wire.batch_id = vec![1, 2, 3];
        assert!(CoreBatchMetadata::try_from(wire).is_err());

        let mut wire = v1::BatchMetadata::from(&sample_meta());
        wire.format = 0;
        assert!(CoreBatchMetadata::try_from(wire).is_err());
    }

    #[test]
    fn rejects_mismatched_dedup_token() {
        let mut wire = v1::BatchMetadata::from(&sample_meta());
        wire.dedup_token = "00000000000000000000000000000000".to_owned();
        assert!(matches!(
            CoreBatchMetadata::try_from(wire),
            Err(ProtoError::DedupTokenMismatch)
        ));

        // Пустой dedup_token допустим: он однозначно выводится из batch_id.
        let mut empty = v1::BatchMetadata::from(&sample_meta());
        empty.dedup_token.clear();
        assert!(CoreBatchMetadata::try_from(empty).is_ok());
    }

    #[test]
    fn push_batch_empty_batch_id_with_and_without_dedup_key() {
        let mut wire_meta = v1::BatchMetadata::from(&sample_meta());
        wire_meta.batch_id.clear();
        wire_meta.dedup_token.clear();

        // Пустой ID + dedup_key -> детерминированный BLAKE3 ID.
        let req = v1::PushBatchRequest {
            metadata: Some(wire_meta.clone()),
            payload: b"data".to_vec(),
            dedup_key: "client-key-42".to_owned(),
        };
        let (meta1, _) = <(CoreBatchMetadata, bytes::Bytes)>::try_from(req.clone()).unwrap();
        let (meta2, _) = <(CoreBatchMetadata, bytes::Bytes)>::try_from(req).unwrap();
        assert_eq!(meta1.batch_id, BatchId::from_dedup_key(b"client-key-42"));
        assert_eq!(meta1.batch_id, meta2.batch_id);

        // Пустой ID без dedup_key -> генерируется валидный новый ID.
        let anon = v1::PushBatchRequest {
            metadata: Some(wire_meta),
            payload: b"data".to_vec(),
            dedup_key: String::new(),
        };
        let (anon_meta, _) = <(CoreBatchMetadata, bytes::Bytes)>::try_from(anon).unwrap();
        assert_ne!(anon_meta.batch_id, BatchId::from_bytes([0u8; 16]));
    }

    #[test]
    fn credits_and_ack_preserve_domain_semantics() {
        let grant = CreditGrant {
            max_in_flight_batches: 128,
            max_in_flight_bytes: 64 << 20,
            sequence: 3,
        };
        let restored = CreditGrant::try_from(v1::Credits::from(grant)).unwrap();
        assert_eq!(restored, grant);
        assert!(CreditGrant::try_from(v1::Credits::default()).is_err());

        let mut ack = CoreDeliveryAck::delivered(BatchId::new(), 42);
        let stream_ack = StreamDeliveryAck {
            sequence: 17,
            ack: ack.clone(),
        };
        let wire = v1::DeliveryAck::from(stream_ack.clone());
        assert_eq!(wire.sequence, 17);
        assert_eq!(StreamDeliveryAck::try_from(wire).unwrap(), stream_ack);

        ack.status = CoreAckStatus::Permanent;
        ack.clickhouse_code = Some(60);
        let wire = v1::DeliveryAck::from((18, &ack));
        let restored = StreamDeliveryAck::try_from(wire).unwrap();
        assert_eq!(restored.sequence, 18);
        assert_eq!(restored.ack, ack);
    }

    #[test]
    fn generated_service_has_bidirectional_stream_and_capabilities() {
        // Компиляционная проверка наличия клиентского и серверного стабов tonic.
        fn assert_client<S>(_: &v1::rouse_edge_client::RouseEdgeClient<S>) {}
        fn assert_server<S>(_: &v1::rouse_edge_server::RouseEdgeServer<S>) {}
        let _ = assert_client::<tonic::transport::Channel>;
        let _ = assert_server::<()>;
    }
}
