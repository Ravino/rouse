//! gRPC/HTTP2 транспорт `RouseStream` на `tonic`/`prost`.
//!
//! Реализует серверный [`EdgeStream`] поверх bidi-стрима `RouseEdge/Stream` и unary
//! `RouseEdge/Capabilities`. Оба метода могут обслуживаться на том же TCP-порту,
//! что и обычный HTTP reverse-proxy (маршрутизация по `Content-Type: application/grpc`).

use std::sync::Arc;

use bytes::Bytes;
use futures_util::StreamExt;
use rouse_core::{BatchId, CreditGrant};
use rouse_proto::v1;
use rouse_proto::{ProtoError, StreamDeliveryAck};
use rouse_telemetry::{OtelSpan, OtelSpanKind};
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tokio_util::sync::CancellationToken;
use tonic::{Request, Response, Status, Streaming};
use tower::Service;

use crate::session::{SessionLimits, run_stream_session_with_telemetry};
use crate::telemetry::{Direction, Telemetry, Transport};
use crate::{EdgeCapabilities, EdgeError, EdgeRequest, EdgeResponse, EdgeStream, UpstreamClient};

const OUTBOUND_QUEUE: usize = 256;

/// Обёртка серверного gRPC bidi-стрима в транспортно-нейтральный [`EdgeStream`].
pub struct GrpcEdgeStream {
    incoming: Streaming<v1::StreamRequest>,
    out_tx: mpsc::Sender<Result<v1::StreamResponse, Status>>,
    telemetry: Telemetry,
    /// Держит `rouse.edge.stream` открытым на всё время жизни сессии.
    _stream_span: OtelSpan,
}

impl GrpcEdgeStream {
    fn new(
        incoming: Streaming<v1::StreamRequest>,
        out_tx: mpsc::Sender<Result<v1::StreamResponse, Status>>,
        telemetry: Telemetry,
        stream_span: OtelSpan,
    ) -> Self {
        Self {
            incoming,
            out_tx,
            telemetry,
            _stream_span: stream_span,
        }
    }
}

impl EdgeStream for GrpcEdgeStream {
    async fn grant_credits(&mut self, credits: CreditGrant) -> Result<(), EdgeError> {
        self.send_response(EdgeResponse::Credits(credits)).await
    }

    async fn recv_request(&mut self) -> Result<Option<EdgeRequest>, EdgeError> {
        match self.incoming.next().await {
            None => Ok(None),
            Some(Err(status)) => Err(EdgeError::Closed(status.to_string())),
            Some(Ok(frame)) => {
                let encoded_len = stream_request_encoded_len(&frame) as u64;
                self.telemetry
                    .add_bytes(Transport::Grpc, Direction::Rx, encoded_len);
                let request = request_from_wire(frame)?;
                self.telemetry.inc_message(Transport::Grpc, Direction::Rx);
                Ok(Some(request))
            }
        }
    }

    async fn send_response(&mut self, response: EdgeResponse) -> Result<(), EdgeError> {
        let wire = response_to_wire(response);
        let encoded_len = stream_response_encoded_len(&wire) as u64;
        self.out_tx
            .send(Ok(wire))
            .await
            .map_err(|_| EdgeError::Closed("gRPC response channel closed".into()))?;
        self.telemetry
            .add_bytes(Transport::Grpc, Direction::Tx, encoded_len);
        self.telemetry.inc_message(Transport::Grpc, Direction::Tx);
        Ok(())
    }
}

/// Сервис `RouseEdge`: capability endpoint и bidirectional стрим.
#[derive(Clone)]
pub struct EdgeGrpcService {
    capabilities: EdgeCapabilities,
    upstream: Arc<UpstreamClient>,
    limits: SessionLimits,
    cancel: CancellationToken,
    telemetry: Telemetry,
}

impl std::fmt::Debug for EdgeGrpcService {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EdgeGrpcService").finish_non_exhaustive()
    }
}

impl EdgeGrpcService {
    /// Создаёт сервис gRPC с лимитами сессий и токеном отмены сервера.
    pub fn new(
        capabilities: EdgeCapabilities,
        upstream: Arc<UpstreamClient>,
        limits: SessionLimits,
        cancel: CancellationToken,
    ) -> Self {
        Self::with_telemetry(capabilities, upstream, limits, cancel, Telemetry::new())
    }

    /// Создаёт сервис gRPC с общим реестром метрик процесса.
    pub fn with_telemetry(
        capabilities: EdgeCapabilities,
        upstream: Arc<UpstreamClient>,
        limits: SessionLimits,
        cancel: CancellationToken,
        telemetry: Telemetry,
    ) -> Self {
        Self {
            capabilities,
            upstream,
            limits,
            cancel,
            telemetry,
        }
    }

    /// Строит `RouseEdgeServer` с лимитом размера декодируемого сообщения.
    pub fn into_server(self) -> v1::rouse_edge_server::RouseEdgeServer<Self> {
        let max_msg = self.limits.max_batch_bytes.saturating_add(1 << 20);
        v1::rouse_edge_server::RouseEdgeServer::new(self)
            .max_decoding_message_size(max_msg)
            .max_encoding_message_size(max_msg)
    }
}

#[tonic::async_trait]
impl v1::rouse_edge_server::RouseEdge for EdgeGrpcService {
    async fn capabilities(
        &self,
        _request: Request<v1::CapabilitiesRequest>,
    ) -> Result<Response<v1::CapabilitiesResponse>, Status> {
        Ok(Response::new(self.capabilities.clone().into()))
    }

    type StreamStream = ReceiverStream<Result<v1::StreamResponse, Status>>;

    async fn stream(
        &self,
        request: Request<Streaming<v1::StreamRequest>>,
    ) -> Result<Response<Self::StreamStream>, Status> {
        #[cfg(feature = "otel")]
        let parent = rouse_telemetry::otel::extract_from_grpc_metadata(request.metadata());
        #[cfg(not(feature = "otel"))]
        let parent: Option<rouse_core::TraceContext> = None;
        let stream_span =
            rouse_telemetry::otel_span!(OtelSpanKind::Server, "rouse.edge.stream", parent.as_ref());
        stream_span.set_str("rouse.transport", Transport::Grpc.as_str());
        stream_span.set_u64(
            "rouse.edge.max_in_flight_batches",
            u64::from(self.limits.max_in_flight_batches),
        );
        stream_span.set_u64(
            "rouse.edge.max_in_flight_bytes",
            self.limits.max_in_flight_bytes,
        );

        let (tx, rx) = mpsc::channel(OUTBOUND_QUEUE);
        let telemetry = self.telemetry.clone();
        let stream = GrpcEdgeStream::new(request.into_inner(), tx, telemetry.clone(), stream_span);
        let upstream = Arc::clone(&self.upstream);
        let limits = self.limits;
        let cancel = self.cancel.child_token();
        tokio::spawn(async move {
            if let Err(err) = run_stream_session_with_telemetry(
                stream,
                upstream,
                limits,
                cancel,
                Transport::Grpc,
                telemetry,
            )
            .await
            {
                tracing::debug!(error = %err, "gRPC RouseStream завершён");
            }
        });
        Ok(Response::new(ReceiverStream::new(rx)))
    }
}

fn request_from_wire(frame: v1::StreamRequest) -> Result<EdgeRequest, EdgeError> {
    let body = frame
        .body
        .ok_or_else(|| EdgeError::InvalidFrame("пустой StreamRequest".into()))?;
    match body {
        v1::stream_request::Body::Batch(batch) => {
            #[cfg(feature = "otel")]
            let trace_context = batch.trace_context();
            let wire_meta = batch
                .metadata
                .ok_or_else(|| EdgeError::InvalidFrame("отсутствует metadata".into()))?;
            let metadata = rouse_core::BatchMetadata::try_from(wire_meta)
                .map_err(|err| EdgeError::InvalidFrame(err.to_string()))?;
            let query_params = batch
                .query_params
                .into_iter()
                .map(|p| (p.key, p.value))
                .collect();
            Ok(EdgeRequest::Batch {
                metadata: Box::new(metadata),
                payload: Bytes::from(batch.payload),
                sql_query: batch.sql_query,
                query_params,
                sequence: batch.sequence,
                transport_permit: None,
                #[cfg(feature = "otel")]
                trace_context,
            })
        }
        v1::stream_request::Body::Cancel(cancel) => {
            let batch_id = BatchId::from_slice(&cancel.batch_id)
                .map_err(|err| EdgeError::InvalidFrame(err.to_string()))?;
            Ok(EdgeRequest::Cancel {
                batch_id,
                sequence: cancel.sequence,
                query_id: cancel.query_id,
            })
        }
        v1::stream_request::Body::Heartbeat(_) => Ok(EdgeRequest::Heartbeat),
        v1::stream_request::Body::Credits(_) => Err(EdgeError::InvalidFrame(
            "клиент не должен присылать Credits серверу".into(),
        )),
    }
}

fn response_to_wire(response: EdgeResponse) -> v1::StreamResponse {
    let body = match response {
        EdgeResponse::Ack { sequence, ack } => {
            v1::stream_response::Body::Ack(v1::DeliveryAck::from((sequence, &ack)))
        }
        EdgeResponse::Credits(grant) => v1::stream_response::Body::Grant(grant.into()),
        EdgeResponse::StreamError {
            sequence,
            code,
            retryable,
            message,
        } => v1::stream_response::Body::Error(v1::StreamError {
            sequence,
            code: code.to_owned(),
            message,
            retryable,
        }),
    };
    v1::StreamResponse { body: Some(body) }
}

impl TryFrom<v1::StreamResponse> for EdgeResponse {
    type Error = ProtoError;

    fn try_from(frame: v1::StreamResponse) -> Result<Self, Self::Error> {
        let body = frame
            .body
            .ok_or(ProtoError::MissingField("StreamResponse.body"))?;
        match body {
            v1::stream_response::Body::Ack(ack) => {
                let stream_ack = StreamDeliveryAck::try_from(ack)?;
                Ok(Self::Ack {
                    sequence: stream_ack.sequence,
                    ack: stream_ack.ack,
                })
            }
            v1::stream_response::Body::Grant(grant) => {
                Ok(Self::Credits(CreditGrant::try_from(grant)?))
            }
            v1::stream_response::Body::Error(err) => Ok(Self::StreamError {
                sequence: err.sequence,
                code: match err.code.as_str() {
                    "CreditExhausted" => "CreditExhausted",
                    _ => "StreamError",
                },
                retryable: err.retryable,
                message: err.message,
            }),
        }
    }
}

/// Оценивает длину varint без выделения буфера (совпадает с `prost::Message::encoded_len`).
fn varint_len(value: u64) -> usize {
    (64 - value.leading_zeros() as usize).max(1).div_ceil(7)
}

#[inline]
fn tag_len(field: u32) -> usize {
    varint_len(u64::from(field) << 3)
}

#[inline]
fn uint_field_len(field: u32, value: u64) -> usize {
    if value == 0 {
        0
    } else {
        tag_len(field) + varint_len(value)
    }
}

#[inline]
fn int32_field_len(field: u32, value: i32) -> usize {
    if value == 0 {
        0
    } else {
        tag_len(field) + varint_len(value as i64 as u64)
    }
}

#[inline]
fn bool_field_len(field: u32, value: bool) -> usize {
    if value { tag_len(field) + 1 } else { 0 }
}

#[inline]
fn bytes_field_len(field: u32, len: usize) -> usize {
    if len == 0 {
        0
    } else {
        tag_len(field) + varint_len(len as u64) + len
    }
}

#[inline]
fn present_message_len(field: u32, body_len: usize) -> usize {
    tag_len(field) + varint_len(body_len as u64) + body_len
}

fn batch_metadata_encoded_len(meta: &v1::BatchMetadata) -> usize {
    bytes_field_len(1, meta.batch_id.len())
        + bytes_field_len(2, meta.bundle_hash.len())
        + uint_field_len(3, meta.schema_id)
        + uint_field_len(4, meta.schema_generation)
        + uint_field_len(5, meta.route_generation)
        + bytes_field_len(6, meta.stream.len())
        + uint_field_len(7, u64::from(meta.logical_shard))
        + bool_field_len(8, meta.has_explicit_shard)
        + int32_field_len(9, meta.format)
        + int32_field_len(10, meta.compression)
        + int32_field_len(11, meta.compression_level)
        + uint_field_len(12, meta.row_count)
        + uint_field_len(13, meta.uncompressed_bytes)
        + uint_field_len(14, meta.created_at_unix_ms)
        + bytes_field_len(15, meta.dedup_token.len())
}

fn credits_encoded_len(credits: &v1::Credits) -> usize {
    uint_field_len(1, u64::from(credits.max_in_flight_batches))
        + uint_field_len(2, credits.max_in_flight_bytes)
        + uint_field_len(3, credits.sequence)
}

fn stream_request_encoded_len(request: &v1::StreamRequest) -> usize {
    let Some(body) = &request.body else {
        return 0;
    };
    let inner = match body {
        v1::stream_request::Body::Batch(batch) => {
            batch.metadata.as_ref().map_or(0, |meta| {
                present_message_len(1, batch_metadata_encoded_len(meta))
            }) + bytes_field_len(2, batch.payload.len())
                + uint_field_len(3, batch.sequence)
                + bytes_field_len(4, batch.traceparent.len())
                + bytes_field_len(5, batch.tracestate.len())
                + bytes_field_len(6, batch.sql_query.len())
                + batch
                    .query_params
                    .iter()
                    .map(|p| {
                        present_message_len(
                            7,
                            bytes_field_len(1, p.key.len()) + bytes_field_len(2, p.value.len()),
                        )
                    })
                    .sum::<usize>()
        }
        v1::stream_request::Body::Credits(credits) => credits_encoded_len(credits),
        v1::stream_request::Body::Cancel(cancel) => {
            bytes_field_len(1, cancel.batch_id.len())
                + bytes_field_len(2, cancel.query_id.len())
                + uint_field_len(3, cancel.sequence)
        }
        v1::stream_request::Body::Heartbeat(heartbeat) => {
            uint_field_len(1, heartbeat.sequence) + uint_field_len(2, heartbeat.unix_ms)
        }
    };
    let field = match body {
        v1::stream_request::Body::Batch(_) => 1,
        v1::stream_request::Body::Credits(_) => 2,
        v1::stream_request::Body::Cancel(_) => 3,
        v1::stream_request::Body::Heartbeat(_) => 4,
    };
    present_message_len(field, inner)
}

fn stream_response_encoded_len(response: &v1::StreamResponse) -> usize {
    let Some(body) = &response.body else {
        return 0;
    };
    let inner = match body {
        v1::stream_response::Body::Ack(ack) => {
            bytes_field_len(1, ack.batch_id.len())
                + uint_field_len(2, ack.sequence)
                + int32_field_len(3, ack.status)
                + uint_field_len(4, ack.rows_written)
                + ack
                    .http_status
                    .map_or(0, |v| uint_field_len(5, u64::from(v)))
                + ack
                    .clickhouse_code
                    .map_or(0, |v| uint_field_len(6, u64::from(v)))
                + bytes_field_len(7, ack.message.len())
        }
        v1::stream_response::Body::Grant(grant) => credits_encoded_len(grant),
        v1::stream_response::Body::Error(err) => {
            uint_field_len(1, err.sequence)
                + bytes_field_len(2, err.code.len())
                + bytes_field_len(3, err.message.len())
                + bool_field_len(4, err.retryable)
        }
    };
    let field = match body {
        v1::stream_response::Body::Ack(_) => 1,
        v1::stream_response::Body::Grant(_) => 2,
        v1::stream_response::Body::Error(_) => 3,
    };
    present_message_len(field, inner)
}

/// Проверяет, является ли HTTP-запрос gRPC-вызовом (для совместного HTTP/gRPC порта).
pub fn is_grpc_request<B>(req: &hyper::Request<B>) -> bool {
    req.version() == hyper::Version::HTTP_2
        && req
            .headers()
            .get(hyper::header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .is_some_and(|ct| ct.starts_with("application/grpc"))
}

/// Вызывает tonic-сервис из Hyper handler'а.
pub async fn serve_grpc<B>(
    service: &mut v1::rouse_edge_server::RouseEdgeServer<EdgeGrpcService>,
    req: hyper::Request<B>,
) -> hyper::Response<tonic::body::Body>
where
    B: hyper::body::Body + Send + 'static,
    B::Data: Send,
    B::Error: Into<Box<dyn std::error::Error + Send + Sync>> + Send + 'static,
{
    service.call(req).await.expect("RouseEdgeServer Infallible")
}

#[cfg(test)]
mod tests {
    use super::*;
    use rouse_core::{
        BatchMetadata, BundleHash, Compression, DeliveryAck, Generation, PayloadFormat,
        RouteTarget, SchemaId,
    };

    #[test]
    fn wire_roundtrip_preserves_request_and_response() {
        let meta = BatchMetadata {
            batch_id: BatchId::new(),
            bundle_hash: BundleHash::ZERO,
            schema_id: SchemaId(1),
            schema_generation: Generation::INITIAL,
            route_generation: Generation::INITIAL,
            stream: "db.t".into(),
            target: RouteTarget::DefaultPool,
            format: PayloadFormat::Native,
            compression: Compression::Zstd { level: 3 },
            row_count: 2,
            uncompressed_bytes: 32,
            created_at_unix_ms: 1,
            pinned_route: None,
        };
        let req = v1::StreamRequest {
            body: Some(v1::stream_request::Body::Batch(v1::BatchFrame {
                metadata: Some((&meta).into()),
                payload: b"payload".to_vec(),
                sequence: 9,
                traceparent: String::new(),
                tracestate: String::new(),
                sql_query: "INSERT INTO db.t FORMAT Native".into(),
                query_params: vec![v1::QueryParam {
                    key: "log_comment".into(),
                    value: "tag".into(),
                }],
            })),
        };
        match request_from_wire(req).unwrap() {
            EdgeRequest::Batch {
                metadata,
                payload,
                sql_query,
                query_params,
                sequence,
                transport_permit: None,
                #[cfg(feature = "otel")]
                    trace_context: None,
            } => {
                assert_eq!(*metadata, meta);
                assert_eq!(payload, Bytes::from_static(b"payload"));
                assert_eq!(sql_query, "INSERT INTO db.t FORMAT Native");
                assert_eq!(
                    query_params,
                    vec![("log_comment".to_owned(), "tag".to_owned())]
                );
                assert_eq!(sequence, 9);
            }
            _ => panic!("ожидался Batch"),
        }

        let mut ack = DeliveryAck::delivered(meta.batch_id, 2);
        ack.clickhouse_code = Some(60);
        ack.status = rouse_core::AckStatus::Permanent;
        let resp = response_to_wire(EdgeResponse::Ack {
            sequence: 9,
            ack: ack.clone(),
        });
        match EdgeResponse::try_from(resp).unwrap() {
            EdgeResponse::Ack { sequence, ack: got } => {
                assert_eq!(sequence, 9);
                assert_eq!(got, ack);
            }
            _ => panic!("ожидался Ack"),
        }
    }
}
