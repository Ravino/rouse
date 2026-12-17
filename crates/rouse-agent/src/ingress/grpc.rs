//! gRPC push ingress на базе `rouse-proto` (`rouse.v1.Ingest/PushBatch`).

use std::sync::Arc;

use rouse_proto::v1::ingest_server::Ingest;
use rouse_proto::v1::{PushBatchRequest, PushBatchResponse};
use tonic::{Request, Response, Status, metadata::MetadataValue};

use rouse_store::Durability;
use rouse_telemetry::{OtelSpanKind, otel_span};

use super::{
    IngestError, IngressCore, ingest_error_type, record_decode_format, record_receive_batch,
    start_decode_span,
};

/// Реализация gRPC-сервиса надёжного приёма батчей поверх WAL.
#[derive(Clone)]
pub struct IngestGrpcService {
    core: IngressCore,
}

impl IngestGrpcService {
    /// Создаёт сервис с разделяемым ядром ingress.
    pub fn new(core: IngressCore) -> Self {
        Self { core }
    }

    /// Возвращает разделяемые метрики ingress.
    pub fn metrics(&self) -> Arc<super::IngressMetrics> {
        self.core.metrics()
    }

    /// Режим долговечности WAL.
    pub fn durability(&self) -> Durability {
        self.core.durability()
    }
}

#[tonic::async_trait]
impl Ingest for IngestGrpcService {
    async fn push_batch(
        &self,
        request: Request<PushBatchRequest>,
    ) -> Result<Response<PushBatchResponse>, Status> {
        // W3C-контекст извлекается из initial metadata до разбора тела сообщения.
        #[cfg(feature = "otel")]
        let remote_parent = rouse_telemetry::otel::extract_from_grpc_metadata(request.metadata());
        #[cfg(not(feature = "otel"))]
        let remote_parent: Option<rouse_core::TraceContext> = None;
        let receive = otel_span!(
            OtelSpanKind::Server,
            "rouse.ingress.receive",
            remote_parent.as_ref()
        );
        receive.set_str("rouse.transport", "grpc");

        let slot = match self.core.try_acquire_slot() {
            Ok(slot) => slot,
            Err(err) => {
                receive.set_error(ingest_error_type(&err));
                return Err(match err {
                    IngestError::Backpressure { retry_after } => {
                        let mut status = Status::resource_exhausted(
                            "ingress concurrency exhausted, retry later",
                        );
                        let value = MetadataValue::try_from(
                            retry_after.as_secs().max(1).to_string().as_str(),
                        )
                        .unwrap_or_else(|_| MetadataValue::from_static("1"));
                        status.metadata_mut().insert("retry-after", value);
                        status
                    }
                    _ => Status::unavailable("WAL is shutting down"),
                });
            }
        };
        let decode = start_decode_span(&receive);
        let (metadata, payload) =
            match <(rouse_core::BatchMetadata, bytes::Bytes)>::try_from(request.into_inner()) {
                Ok(decoded) => {
                    record_decode_format(&decode, &decoded.0);
                    record_receive_batch(&receive, &decoded.0, decoded.1.len());
                    decoded
                }
                Err(err) => {
                    decode.set_error("invalid_argument");
                    receive.set_error("invalid_argument");
                    return Err(Status::invalid_argument(err.to_string()));
                }
            };

        let outcome = self
            .core
            .submit_with_slot_and_trace(slot, metadata, payload, Some(&receive))
            .await;
        if let Err(err) = &outcome {
            receive.set_error(ingest_error_type(err));
        }
        match outcome {
            Ok(ack) => Ok(Response::new(PushBatchResponse::from((
                ack.batch_id,
                ack.sequence,
                ack.frame_bytes,
                ack.deduplicated,
            )))),
            Err(IngestError::Invalid(msg)) => Err(Status::invalid_argument(msg)),
            Err(IngestError::UnsupportedMedia(msg)) => Err(Status::invalid_argument(msg)),
            Err(IngestError::Backpressure { retry_after }) => {
                let mut status = Status::resource_exhausted("WAL capacity exhausted, retry later");
                let value =
                    MetadataValue::try_from(retry_after.as_secs().max(1).to_string().as_str())
                        .unwrap_or_else(|_| MetadataValue::from_static("1"));
                status.metadata_mut().insert("retry-after", value);
                Err(status)
            }
            Err(IngestError::Unavailable) => Err(Status::unavailable("WAL is shutting down")),
            Err(IngestError::Internal(msg)) => {
                tracing::warn!(error = %msg, "внутренняя ошибка gRPC ingress");
                Err(Status::internal("internal WAL error"))
            }
        }
    }
}
