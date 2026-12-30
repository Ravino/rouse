//! gRPC push ingress на базе `rouse-proto` (`rouse.v1.Ingest/PushBatch`).

use std::sync::Arc;

use rouse_proto::v1::ingest_server::Ingest;
use rouse_proto::v1::{PushBatchRequest, PushBatchResponse};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio_util::sync::CancellationToken;
use tonic::{Request, Response, Status, metadata::MetadataValue};

use rouse_store::Durability;
use rouse_telemetry::{OtelSpanKind, otel_span};

use rouse_core::{PayloadFormat, RouteTarget};

use super::normalize::{PushInputFormat, with_error_code};
use super::{
    IngestError, IngressCore, ingest_error_type, parse_target_and_columns, record_decode_format,
    record_receive_batch, start_decode_span,
};

/// Согласует лимит декодирования gRPC-сообщения с максимальным размером батча ingress.
pub(super) fn max_grpc_decoding_bytes(max_ingress_bytes: u64) -> usize {
    usize::try_from(max_ingress_bytes.saturating_add(64 << 10))
        .unwrap_or(usize::MAX)
        .max(1024)
}

/// Запускает tonic gRPC-сервер поверх произвольного потока входящих соединений.
///
/// Общая точка для отдельного `listen_grpc` и gRPC-ветки единого диспетчера `listen_unified`:
/// сохраняет `load_shed`, ограничение конкурентности и graceful shutdown по `cancel`.
pub(super) async fn serve_grpc_with_incoming<I, IO, IE>(
    core: IngressCore,
    max_decoding_bytes: usize,
    incoming: I,
    cancel: CancellationToken,
) -> Result<(), tonic::transport::Error>
where
    I: futures_util::Stream<Item = Result<IO, IE>> + Send + 'static,
    IO: AsyncRead + AsyncWrite + tonic::transport::server::Connected + Unpin + Send + 'static,
    IE: Into<Box<dyn std::error::Error + Send + Sync>>,
{
    let max_concurrency = core.max_in_flight_requests();
    let service = IngestGrpcService::new(core);
    // ConcurrencyLimitLayer с load_shed отклоняет лишние запросы до декодирования
    // тела сообщения, а max_decoding_message_size согласован с лимитом батча.
    tonic::transport::Server::builder()
        .load_shed(true)
        .layer(tower::limit::ConcurrencyLimitLayer::new(max_concurrency))
        .add_service(
            rouse_proto::v1::ingest_server::IngestServer::new(service)
                .max_decoding_message_size(max_decoding_bytes),
        )
        .serve_with_incoming_shutdown(incoming, async move { cancel.cancelled().await })
        .await
}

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
        // Читаем метаданные gRPC до into_inner: x-rouse-format и x-rouse-columns влияют на разбор цели и тела.
        let format_hdr = request
            .metadata()
            .get("x-rouse-format")
            .and_then(|v| v.to_str().ok())
            .filter(|s| !s.is_empty())
            .map(str::to_owned);
        let columns_hdr = request
            .metadata()
            .get("x-rouse-columns")
            .and_then(|v| v.to_str().ok())
            .map(str::to_owned);

        let (mut metadata, payload) =
            match <(rouse_core::BatchMetadata, bytes::Bytes)>::try_from(request.into_inner()) {
                Ok(decoded) => {
                    record_decode_format(&decode, &decoded.0);
                    record_receive_batch(&receive, &decoded.0, decoded.1.len());
                    decoded
                }
                Err(err) => {
                    decode.set_error("invalid_argument");
                    receive.set_error("invalid_argument");
                    return Err(Status::invalid_argument(with_error_code(
                        &err.to_string(),
                        "invalid_request",
                    )));
                }
            };

        let explicit_shard = match metadata.target {
            RouteTarget::Shard(shard) => Some(shard),
            RouteTarget::DefaultPool => None,
        };
        let (stream, target, columns) = match parse_target_and_columns(
            &metadata.stream,
            explicit_shard,
            columns_hdr.as_deref(),
        ) {
            Ok(parsed) => parsed,
            Err(err) => {
                receive.set_error(ingest_error_type(&err));
                return Err(ingest_error_to_status(&self.core, err));
            }
        };
        metadata.stream = stream;
        metadata.target = target;

        let input = match format_hdr.as_deref() {
            Some("native") => Ok(PushInputFormat::Native),
            Some("row_binary") | Some("rowbinary") => Ok(PushInputFormat::RowBinary),
            Some("json_each_row") | Some("json") | Some("json_schema") => {
                Ok(PushInputFormat::JsonEachRow)
            }
            Some("raw") | Some("raw_bytes") | Some("raw_lines") => Ok(PushInputFormat::RawLines),
            Some("values") => Ok(PushInputFormat::Values),
            Some("arrow_ipc") | Some("arrow") => Ok(PushInputFormat::ArrowIpc),
            Some("avro") => Ok(PushInputFormat::Avro),
            Some("protobuf") | Some("proto") => Ok(PushInputFormat::Protobuf),
            Some(other) => Err(format!(
                "invalid_format: неподдерживаемый x-rouse-format {other:?}"
            )),
            None => Ok(match metadata.format {
                PayloadFormat::Native => PushInputFormat::Native,
                PayloadFormat::RowBinary => PushInputFormat::RowBinary,
                PayloadFormat::JsonEachRow => PushInputFormat::JsonEachRow,
                PayloadFormat::ArrowIpc => PushInputFormat::ArrowIpc,
                PayloadFormat::RawBytes => PushInputFormat::RawLines,
            }),
        };
        let input = match input {
            Ok(input) => input,
            Err(msg) => {
                receive.set_error("invalid_argument");
                return Err(Status::invalid_argument(msg));
            }
        };

        let normalized = match self
            .core
            .normalize_push(input, columns, metadata, payload)
            .await
        {
            Ok(normalized) => normalized,
            Err(err) => {
                receive.set_error(ingest_error_type(&err));
                return Err(ingest_error_to_status(&self.core, err));
            }
        };

        let outcome = self
            .core
            .submit_with_slot_and_trace(
                slot,
                normalized.metadata,
                normalized.payload,
                Some(&receive),
                normalized.columns,
                normalized.body_kind,
            )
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
            Err(err) => Err(ingest_error_to_status(&self.core, err)),
        }
    }
}

fn ingest_error_to_status(core: &IngressCore, err: IngestError) -> Status {
    match err {
        IngestError::Invalid(msg) => {
            Status::invalid_argument(with_error_code(&msg, "invalid_argument"))
        }
        IngestError::Unprocessable(msg) => {
            Status::invalid_argument(with_error_code(&msg, "unprocessable_schema"))
        }
        IngestError::UnsupportedMedia(msg) => Status::invalid_argument(msg),
        IngestError::Backpressure { retry_after } => {
            let mut status = Status::resource_exhausted("WAL capacity exhausted, retry later");
            let value = MetadataValue::try_from(retry_after.as_secs().max(1).to_string().as_str())
                .unwrap_or_else(|_| MetadataValue::from_static("1"));
            status.metadata_mut().insert("retry-after", value);
            status
        }
        IngestError::Unavailable => {
            let mut status =
                Status::unavailable("unavailable: сервис временно недоступен, повторите позже");
            let value = MetadataValue::try_from(core.retry_after_secs().to_string().as_str())
                .unwrap_or_else(|_| MetadataValue::from_static("1"));
            status.metadata_mut().insert("retry-after", value);
            status
        }
        IngestError::Internal(msg) => {
            tracing::warn!(error = %msg, "внутренняя ошибка gRPC ingress");
            Status::internal("internal WAL error")
        }
    }
}
