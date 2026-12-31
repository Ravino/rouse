//! HTTP push ingress на Hyper 1: `POST /v1/batches` и `POST /write`.

use std::convert::Infallible;
use std::time::SystemTime;

use bytes::{Bytes, BytesMut};
use http_body_util::{BodyExt, Full};
use hyper::header::{CONTENT_ENCODING, CONTENT_LENGTH, CONTENT_TYPE};
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Method, Request, Response, StatusCode};
use hyper_util::rt::{TokioIo, TokioTimer};
use serde::Serialize;
use tokio::net::{TcpListener, TcpStream};
use tokio_util::sync::CancellationToken;

use rouse_core::{
    BatchId, BatchMetadata, BundleHash, Compression, Generation, PayloadFormat, SchemaId,
};
use rouse_store::BodyKind;

use rouse_telemetry::{OtelSpanKind, otel_span};

use super::normalize::{PushInputFormat, with_error_code};
use super::{
    IngestError, IngressCore, ingest_error_type, parse_target_and_columns, record_decode_format,
    record_receive_batch, start_decode_span,
};

const MAX_HEADER_BUF: usize = 64 << 10;

/// Режим HTTP-входа: определяет, доступен ли `GET /metrics` на данном слушателе.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum HttpIngressMode {
    /// Отдельный слушатель `listen_http`: `GET /metrics` обслуживается.
    Standalone,
    /// Общий порт `listen_unified`: `GET /metrics` отключён и возвращает `404`.
    Unified,
}

/// Запускает HTTP/1.1 сервер на готовом слушателе до отмены `cancel`.
pub async fn serve_http(
    listener: TcpListener,
    core: IngressCore,
    cancel: CancellationToken,
) -> Result<(), std::io::Error> {
    let mut tasks = tokio::task::JoinSet::new();
    loop {
        tokio::select! {
            _ = cancel.cancelled() => break,
            accept = listener.accept() => {
                let (stream, peer) = accept?;
                let core = core.clone();
                let conn_cancel = cancel.child_token();
                tasks.spawn(serve_http_connection(
                    stream,
                    peer,
                    core,
                    HttpIngressMode::Standalone,
                    conn_cancel,
                ));
            }
            Some(res) = tasks.join_next(), if !tasks.is_empty() => {
                if let Err(err) = res {
                    tracing::debug!(error = %err, "задача HTTP-соединения завершилась с ошибкой");
                }
            }
        }
    }
    while tasks.join_next().await.is_some() {}
    Ok(())
}

/// Обслуживает одно HTTP/1.1-соединение до закрытия клиентом или graceful shutdown по `cancel`.
///
/// Используется как в отдельном HTTP-слушателе, так и в едином диспетчере `listen_unified`.
pub(super) async fn serve_http_connection(
    stream: TcpStream,
    peer: std::net::SocketAddr,
    core: IngressCore,
    mode: HttpIngressMode,
    conn_cancel: CancellationToken,
) {
    let io = TokioIo::new(stream);
    let service = service_fn(move |req| {
        let core = core.clone();
        async move { Ok::<_, Infallible>(handle_request(core, req, mode).await) }
    });
    let mut builder = http1::Builder::new();
    builder
        .timer(TokioTimer::new())
        .max_buf_size(MAX_HEADER_BUF)
        .half_close(true)
        .keep_alive(true);
    let mut conn = std::pin::pin!(builder.serve_connection(io, service));
    tokio::select! {
        res = &mut conn => {
            if let Err(err) = res {
                tracing::debug!(%peer, error = %err, "HTTP ingress соединение завершено с ошибкой");
            }
        }
        _ = conn_cancel.cancelled() => {
            conn.as_mut().graceful_shutdown();
            if let Err(err) = conn.await {
                tracing::debug!(%peer, error = %err, "ошибка при graceful shutdown HTTP-соединения");
            }
        }
    }
}

#[derive(Serialize)]
struct BatchAcceptedBody {
    batch_id: String,
    sequence: u64,
    frame_bytes: u64,
    deduplicated: bool,
}

async fn handle_request(
    core: IngressCore,
    mut req: Request<hyper::body::Incoming>,
    mode: HttpIngressMode,
) -> Response<Full<Bytes>> {
    if req.uri().path() == "/metrics" {
        if mode == HttpIngressMode::Unified {
            return text_response(StatusCode::NOT_FOUND, "not found");
        }
        if req.method() == Method::GET {
            return match core.metrics().telemetry() {
                Some(telemetry) => Response::builder()
                    .status(StatusCode::OK)
                    .header(CONTENT_TYPE, crate::telemetry::PROMETHEUS_CONTENT_TYPE)
                    .body(Full::new(Bytes::from(telemetry.render_prometheus())))
                    .unwrap_or_else(|_| {
                        text_response(StatusCode::INTERNAL_SERVER_ERROR, "render error")
                    }),
                None => text_response(StatusCode::NOT_FOUND, "metrics not enabled"),
            };
        }
    }
    if req.method() != Method::POST {
        return text_response(StatusCode::METHOD_NOT_ALLOWED, "method not allowed");
    }
    let path = req.uri().path();
    if path != "/v1/batches" && path != "/write" {
        return text_response(StatusCode::NOT_FOUND, "not found");
    }

    // W3C-заголовки извлекаются до чтения тела; невалидный traceparent создаёт новый root.
    #[cfg(feature = "otel")]
    let remote_parent = rouse_telemetry::otel::extract_from_headers(req.headers());
    #[cfg(not(feature = "otel"))]
    let remote_parent: Option<rouse_core::TraceContext> = None;
    let receive = otel_span!(
        OtelSpanKind::Server,
        "rouse.ingress.receive",
        remote_parent.as_ref()
    );
    receive.set_str("rouse.transport", "http");

    if let Some(encoding) = req.headers().get(CONTENT_ENCODING)
        && !encoding.is_empty()
        && !encoding.as_bytes().eq_ignore_ascii_case(b"identity")
    {
        receive.set_error("unsupported_media");
        return text_response(
            StatusCode::UNSUPPORTED_MEDIA_TYPE,
            "compression is not enabled in this build; send raw application/octet-stream",
        );
    }

    let decode = start_decode_span(&receive);
    let parsed = match parse_headers(&req) {
        Ok(parsed) => {
            record_decode_format(&decode, &parsed.metadata);
            parsed
        }
        Err(resp) => {
            decode.set_error("invalid_headers");
            receive.set_error("invalid_request");
            return resp;
        }
    };

    if let Some(len) = req.headers().get(CONTENT_LENGTH)
        && let Ok(len_str) = len.to_str()
        && let Ok(len_val) = len_str.parse::<u64>()
        && len_val > core.config_max_ingress_bytes()
    {
        receive.set_error("payload_too_large");
        return text_response(
            StatusCode::PAYLOAD_TOO_LARGE,
            "payload exceeds max_ingress_bytes",
        );
    }

    let limit = core.config_max_ingress_bytes() as usize;
    // Захватываем слот конкурентности и бюджет памяти ДО чтения тела запроса.
    let slot = match core.try_acquire_slot() {
        Ok(slot) => slot,
        Err(IngestError::Backpressure { retry_after }) => {
            receive.set_error("backpressure");
            return backpressure_response(retry_after.as_secs().max(1));
        }
        Err(err) => {
            receive.set_error(ingest_error_type(&err));
            return text_response(StatusCode::SERVICE_UNAVAILABLE, &err.to_string());
        }
    };
    let mut body_permits = Vec::new();
    let mut body = BytesMut::new();
    loop {
        match req.body_mut().frame().await {
            Some(Ok(frame)) => {
                if let Ok(data) = frame.into_data() {
                    if body.len().saturating_add(data.len()) > limit {
                        receive.set_error("payload_too_large");
                        return text_response(
                            StatusCode::PAYLOAD_TOO_LARGE,
                            "payload exceeds max_ingress_bytes",
                        );
                    }
                    match core.try_acquire_body_bytes(data.len()) {
                        Ok(permit) => body_permits.push(permit),
                        Err(IngestError::Backpressure { retry_after }) => {
                            receive.set_error("backpressure");
                            return backpressure_response(retry_after.as_secs().max(1));
                        }
                        Err(err) => {
                            receive.set_error(ingest_error_type(&err));
                            return text_response(
                                StatusCode::SERVICE_UNAVAILABLE,
                                &err.to_string(),
                            );
                        }
                    }
                    body.extend_from_slice(&data);
                }
            }
            Some(Err(err)) => {
                receive.set_error("body_read");
                return text_response(
                    StatusCode::BAD_REQUEST,
                    &format!("failed to read request body: {err}"),
                );
            }
            None => break,
        }
    }
    let payload = body.freeze();
    let normalized = match core
        .normalize_push(parsed.input, parsed.columns, parsed.metadata, payload)
        .await
    {
        Ok(normalized) => normalized,
        Err(err) => {
            receive.set_error(ingest_error_type(&err));
            return ingest_error_response(&core, err);
        }
    };
    // Явное клиентское `=1` для FORMAT Values переносим в WAL через отдельный BodyKind;
    // остальные случаи (в т.ч. `=0` и не-Values форматы) используют дефолтное тело.
    let body_kind = if parsed.values_interpret == Some(true)
        && normalized.body_kind == BodyKind::ValuesTuples
    {
        BodyKind::ValuesTuplesInterpret
    } else {
        normalized.body_kind
    };
    // Слот конкурентности удерживается до конца записи; бюджет байт тела нужен только до нормализации.
    drop(body_permits);
    record_receive_batch(&receive, &normalized.metadata, normalized.payload.len());
    let outcome = core
        .submit_with_slot_and_trace(
            slot,
            normalized.metadata,
            normalized.payload,
            Some(&receive),
            normalized.columns,
            body_kind,
        )
        .await;
    if let Err(err) = &outcome {
        receive.set_error(ingest_error_type(err));
    }
    match outcome {
        Ok(ack) => {
            let payload = serde_json::to_vec(&BatchAcceptedBody {
                batch_id: ack.batch_id.to_string(),
                sequence: ack.sequence,
                frame_bytes: ack.frame_bytes,
                deduplicated: ack.deduplicated,
            })
            .unwrap_or_default();
            let mut builder = Response::builder()
                .status(StatusCode::ACCEPTED)
                .header(CONTENT_TYPE, "application/json");
            if ack.deduplicated {
                builder = builder.header("x-rouse-deduplicated", "true");
            }
            builder
                .body(Full::new(Bytes::from(payload)))
                .unwrap_or_else(|_| {
                    text_response(StatusCode::INTERNAL_SERVER_ERROR, "response build error")
                })
        }
        Err(err) => ingest_error_response(&core, err),
    }
}

fn ingest_error_response(core: &IngressCore, err: IngestError) -> Response<Full<Bytes>> {
    match err {
        IngestError::Invalid(msg) => text_response(
            StatusCode::BAD_REQUEST,
            &with_error_code(&msg, "invalid_request"),
        ),
        IngestError::Unprocessable(msg) => text_response(
            StatusCode::UNPROCESSABLE_ENTITY,
            &with_error_code(&msg, "unprocessable_schema"),
        ),
        IngestError::UnsupportedMedia(msg) => {
            text_response(StatusCode::UNSUPPORTED_MEDIA_TYPE, &msg)
        }
        IngestError::Backpressure { retry_after } => {
            backpressure_response(retry_after.as_secs().max(1))
        }
        IngestError::Unavailable => unavailable_response(core.retry_after_secs()),
        IngestError::Internal(msg) => {
            tracing::warn!(error = %msg, "внутренняя ошибка HTTP ingress");
            text_response(StatusCode::INTERNAL_SERVER_ERROR, "internal WAL error")
        }
    }
}

struct ParsedHeaders {
    metadata: BatchMetadata,
    input: PushInputFormat,
    columns: Option<Vec<String>>,
    values_interpret: Option<bool>,
}

/// Парсит URL query-параметр клиента `input_format_values_interpret_expressions`.
///
/// Допустимы только `"0"` и `"1"`. Повтор с тем же значением разрешён; разные значения
/// или любое другое значение (включая пустое) дают синхронный `400` до записи в WAL.
fn parse_values_interpret_param(query: Option<&str>) -> Result<Option<bool>, String> {
    const KEY: &str = "input_format_values_interpret_expressions";
    let Some(query) = query else {
        return Ok(None);
    };
    let mut found: Option<bool> = None;
    for pair in query.split('&') {
        if pair.is_empty() {
            continue;
        }
        let (key, value) = pair.split_once('=').unwrap_or((pair, ""));
        if key != KEY {
            continue;
        }
        let parsed = match value {
            "0" => false,
            "1" => true,
            other => {
                return Err(format!(
                    "invalid {KEY} value {other:?}: allowed values are 0 or 1"
                ));
            }
        };
        if let Some(prev) = found
            && prev != parsed
        {
            return Err(format!(
                "conflicting {KEY} parameters: cannot combine 0 and 1"
            ));
        }
        found = Some(parsed);
    }
    Ok(found)
}

fn parse_headers(
    req: &Request<hyper::body::Incoming>,
) -> Result<ParsedHeaders, Response<Full<Bytes>>> {
    let headers = req.headers();
    let raw_table = header_str(headers, "x-rouse-table")
        .or_else(|| header_str(headers, "x-rouse-stream"))
        .ok_or_else(|| bad_request("invalid_target: missing X-Rouse-Table header"))?;
    let explicit_shard = match header_str(headers, "x-rouse-shard") {
        Some(value) => Some(
            value
                .parse::<u32>()
                .map_err(|_| bad_request("invalid_shard: invalid X-Rouse-Shard header"))?,
        ),
        None => None,
    };
    let (stream, target, columns) = parse_target_and_columns(
        raw_table,
        explicit_shard,
        header_str(headers, "x-rouse-columns"),
    )
    .map_err(|e| match e {
        IngestError::Invalid(msg) => bad_request(&with_error_code(&msg, "invalid_target")),
        other => bad_request(&with_error_code(&other.to_string(), "invalid_target")),
    })?;

    let content_type = header_str(headers, "content-type")
        .unwrap_or("")
        .split(';')
        .next()
        .unwrap_or("")
        .trim()
        .to_ascii_lowercase();
    let format_hdr = header_str(headers, "x-rouse-format").filter(|s| !s.is_empty());
    let content_type_known = matches!(
        content_type.as_str(),
        "" | "application/octet-stream"
            | "application/json"
            | "application/avro"
            | "application/protobuf"
    );
    if format_hdr.is_none() && !content_type_known {
        return Err(text_response(
            StatusCode::UNSUPPORTED_MEDIA_TYPE,
            "unsupported_media: expected application/octet-stream, application/json, application/avro or application/protobuf",
        ));
    }
    let (input, format) = match format_hdr {
        Some("native") => (PushInputFormat::Native, PayloadFormat::Native),
        Some("row_binary") | Some("rowbinary") => {
            (PushInputFormat::RowBinary, PayloadFormat::RowBinary)
        }
        Some("json_each_row") | Some("json") | Some("json_schema") => {
            (PushInputFormat::JsonEachRow, PayloadFormat::JsonEachRow)
        }
        Some("raw") | Some("raw_bytes") | Some("raw_lines") => {
            (PushInputFormat::RawLines, PayloadFormat::RawBytes)
        }
        Some("values") => (PushInputFormat::Values, PayloadFormat::RawBytes),
        Some("arrow_ipc") | Some("arrow") => (PushInputFormat::ArrowIpc, PayloadFormat::ArrowIpc),
        Some("avro") => (PushInputFormat::Avro, PayloadFormat::RawBytes),
        Some("protobuf") | Some("proto") => (PushInputFormat::Protobuf, PayloadFormat::RawBytes),
        Some(other) => {
            return Err(bad_request(&format!(
                "invalid_format: unsupported X-Rouse-Format: {other}"
            )));
        }
        None => match content_type.as_str() {
            "application/json" => (PushInputFormat::JsonEachRow, PayloadFormat::JsonEachRow),
            "application/avro" => (PushInputFormat::Avro, PayloadFormat::RawBytes),
            "application/protobuf" => (PushInputFormat::Protobuf, PayloadFormat::RawBytes),
            _ => (PushInputFormat::RawLines, PayloadFormat::RawBytes),
        },
    };

    let batch_id = match header_str(headers, "x-rouse-batch-id") {
        Some(raw) if !raw.is_empty() => {
            if let Ok(id) = raw.parse::<BatchId>() {
                id
            } else if raw.len() == 32 && raw.bytes().all(|b| b.is_ascii_hexdigit()) {
                let bytes =
                    hex_decode_16(raw).map_err(|_| bad_request("invalid X-Rouse-Batch-Id hex"))?;
                BatchId::from_bytes(bytes)
            } else {
                return Err(bad_request(
                    "X-Rouse-Batch-Id must be a UUID or 32-char hex token",
                ));
            }
        }
        _ => match header_str(headers, "x-rouse-dedup-key") {
            Some(key) if !key.is_empty() => BatchId::from_dedup_key(key.as_bytes()),
            _ => BatchId::new(),
        },
    };

    let schema_id = match header_str(headers, "x-rouse-schema-id") {
        Some(raw) if !raw.is_empty() => raw
            .parse::<u64>()
            .map(SchemaId)
            .map_err(|_| bad_request("invalid X-Rouse-Schema-Id header"))?,
        _ => SchemaId(0),
    };
    let row_count = header_str(headers, "x-rouse-row-count")
        .and_then(|v| v.parse::<u64>().ok())
        .unwrap_or(0);
    let values_interpret = parse_values_interpret_param(req.uri().query())
        .map_err(|msg| bad_request(&format!("invalid_values_interpret_expressions: {msg}")))?;

    Ok(ParsedHeaders {
        metadata: BatchMetadata {
            batch_id,
            bundle_hash: BundleHash::ZERO,
            schema_id,
            schema_generation: Generation::INITIAL,
            route_generation: Generation::INITIAL,
            stream,
            target,
            format,
            compression: Compression::None,
            row_count,
            uncompressed_bytes: 0,
            created_at_unix_ms: now_unix_ms(),
            pinned_route: None,
        },
        input,
        columns,
        values_interpret,
    })
}

fn header_str<'a>(headers: &'a hyper::HeaderMap, name: &str) -> Option<&'a str> {
    headers.get(name).and_then(|v| v.to_str().ok())
}

fn hex_decode_16(raw: &str) -> Result<[u8; 16], ()> {
    if raw.len() != 32 {
        return Err(());
    }
    let mut out = [0u8; 16];
    for (idx, chunk) in raw.as_bytes().as_chunks::<2>().0.iter().enumerate() {
        let hi = (chunk[0] as char).to_digit(16).ok_or(())?;
        let lo = (chunk[1] as char).to_digit(16).ok_or(())?;
        out[idx] = ((hi << 4) | lo) as u8;
    }
    Ok(out)
}

fn bad_request(msg: &str) -> Response<Full<Bytes>> {
    text_response(StatusCode::BAD_REQUEST, msg)
}

fn backpressure_response(secs: u64) -> Response<Full<Bytes>> {
    Response::builder()
        .status(StatusCode::TOO_MANY_REQUESTS)
        .header("retry-after", secs.to_string())
        .header(CONTENT_TYPE, "text/plain; charset=utf-8")
        .body(Full::new(Bytes::from_static(
            b"WAL capacity exhausted, retry later\n",
        )))
        .unwrap_or_else(|_| text_response(StatusCode::TOO_MANY_REQUESTS, "backpressure"))
}

fn unavailable_response(secs: u64) -> Response<Full<Bytes>> {
    Response::builder()
        .status(StatusCode::SERVICE_UNAVAILABLE)
        .header("retry-after", secs.to_string())
        .header(CONTENT_TYPE, "text/plain; charset=utf-8")
        .body(Full::new(Bytes::from_static(
            b"unavailable: service temporarily unavailable, retry later\n",
        )))
        .unwrap_or_else(|_| text_response(StatusCode::SERVICE_UNAVAILABLE, "unavailable"))
}

fn text_response(status: StatusCode, msg: &str) -> Response<Full<Bytes>> {
    Response::builder()
        .status(status)
        .header(CONTENT_TYPE, "text/plain; charset=utf-8")
        .body(Full::new(Bytes::from(msg.to_owned())))
        .unwrap_or_else(|_| Response::new(Full::new(Bytes::new())))
}

fn now_unix_ms() -> u64 {
    SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
}

#[cfg(test)]
mod tests {
    use super::parse_values_interpret_param;

    #[test]
    fn values_interpret_param_strict_values_and_conflicts() {
        let k = "input_format_values_interpret_expressions";
        assert_eq!(parse_values_interpret_param(None), Ok(None));
        assert_eq!(parse_values_interpret_param(Some("other=1")), Ok(None));
        assert_eq!(
            parse_values_interpret_param(Some(&format!("{k}=0"))),
            Ok(Some(false))
        );
        assert_eq!(
            parse_values_interpret_param(Some(&format!("{k}=1"))),
            Ok(Some(true))
        );
        assert_eq!(
            parse_values_interpret_param(Some(&format!("{k}=1&other=x&{k}=1"))),
            Ok(Some(true))
        );
        for bad in [
            format!("{k}=2"),
            format!("{k}=true"),
            format!("{k}="),
            k.to_owned(),
            format!("{k}=abc"),
            format!("{k}=0&{k}=1"),
            format!("{k}=1&{k}=0"),
            format!("{k}=0&{k}=bad"),
        ] {
            assert!(
                parse_values_interpret_param(Some(&bad)).is_err(),
                "ожидался отказ для {bad:?}"
            );
        }
    }
}
