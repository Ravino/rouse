//! Прямое HTTP-проксирование запросов в ClickHouse поверх Hyper 1 + reqwest.
//!
//! Поддерживает стриминг тела запроса и ответа без полной буферизации в памяти,
//! ограниченную очередь ожидания слота admission (`max_queued_requests`) с общим дедлайном
//! `admission_timeout_ms` (`429`/`503` + `Retry-After`), удаление hop-by-hop заголовков
//! и отмену upstream-запроса (`KILL QUERY ... ASYNC`) при отключении клиента.

use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Instant;

use bytes::Bytes;
use futures_util::TryStreamExt;
use http_body_util::{BodyStream, Full};
use hyper::body::{Body, Frame, Incoming, SizeHint};
use hyper::header::{
    CONNECTION, CONTENT_LENGTH, HOST, HeaderMap, HeaderName, HeaderValue, RETRY_AFTER,
    TRANSFER_ENCODING, USER_AGENT,
};
use hyper::{Request, Response, StatusCode};
use rouse_telemetry::{OtelSpan, OtelSpanKind, otel_span};
use tokio::sync::OwnedSemaphorePermit;
use tracing::debug;

use crate::telemetry::{
    BackpressureReason, Direction, DurationOperation, Telemetry, Transport, UpstreamErrorClass,
    UpstreamOperation,
};
use crate::trace::{
    LogCommentMerge, correlation_tokens, merge_log_comment, replace_query_param, sampled_context,
};
use crate::upstream::{UpstreamClient, UpstreamError};

/// User-Agent прямого проксирования Rouse Edge.
pub const EDGE_USER_AGENT: &str = concat!("rouse-edge/", env!("CARGO_PKG_VERSION"));

/// Тело HTTP-ответа Edge: буферизованный ответ, поток ClickHouse или gRPC-ответ tonic.
pub enum EdgeBody {
    /// Полностью буферизованное тело.
    Full(Full<Bytes>),
    /// Потоковый ответ ClickHouse, удерживающий пермит параллелизма до конца чтения.
    Upstream(PermitBody),
    /// Ответ gRPC-сервиса tonic.
    Grpc(tonic::body::Body),
}

impl EdgeBody {
    /// Создаёт буферизованный текстовый ответ.
    pub fn text(status: StatusCode, message: impl Into<Bytes>) -> Response<Self> {
        let mut resp = Response::new(Self::Full(Full::new(message.into())));
        *resp.status_mut() = status;
        resp
    }

    /// Создаёт ответ об отказе в admission с заголовком `Retry-After`.
    pub fn overloaded(retry_after_secs: u64) -> Response<Self> {
        let mut resp = Self::text(
            StatusCode::TOO_MANY_REQUESTS,
            "rouse-edge: max_concurrent_requests exhausted",
        );
        if let Ok(val) = HeaderValue::from_str(&retry_after_secs.max(1).to_string()) {
            resp.headers_mut().insert(RETRY_AFTER, val);
        }
        resp
    }
}

impl Body for EdgeBody {
    type Data = Bytes;
    type Error = std::io::Error;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Self::Error>>> {
        match &mut *self {
            Self::Full(body) => Pin::new(body)
                .poll_frame(cx)
                .map(|opt| opt.map(|res| res.map_err(|never| match never {}))),
            Self::Upstream(body) => Pin::new(body).poll_frame(cx),
            Self::Grpc(body) => Pin::new(body).poll_frame(cx).map(|opt| {
                opt.map(|res| res.map_err(|err| std::io::Error::other(err.to_string())))
            }),
        }
    }

    fn is_end_stream(&self) -> bool {
        match self {
            Self::Full(body) => body.is_end_stream(),
            Self::Upstream(body) => body.is_end_stream(),
            Self::Grpc(body) => body.is_end_stream(),
        }
    }

    fn size_hint(&self) -> SizeHint {
        match self {
            Self::Full(body) => body.size_hint(),
            Self::Upstream(body) => body.size_hint(),
            Self::Grpc(body) => body.size_hint(),
        }
    }
}

/// Потоковое тело ответа ClickHouse.
///
/// Если тело дропнуто до получения последнего кадра (например, клиент закрыл соединение
/// или отменил HTTP/2-стрим), отправляется `KILL QUERY ... ASYNC` на upstream.
/// Спаны проксируемого HTTP-запроса, удерживаемые до конца стриминга ответа.
struct ProxySpans {
    http: OtelSpan,
    clickhouse_proxy: OtelSpan,
}

pub struct PermitBody {
    inner: reqwest::Body,
    _permit: OwnedSemaphorePermit,
    _byte_permit: Option<OwnedSemaphorePermit>,
    upstream: Arc<UpstreamClient>,
    query_id: Option<String>,
    finished: bool,
    telemetry: Telemetry,
    started_at: Instant,
    duration_recorded: bool,
    /// Удерживает `rouse.edge.http_proxy` и `rouse.edge.clickhouse` до конца стриминга тела.
    spans: ProxySpans,
}

impl PermitBody {
    fn record_duration(&mut self) {
        if !self.duration_recorded {
            self.duration_recorded = true;
            self.telemetry.observe_duration(
                Transport::Http,
                DurationOperation::Proxy,
                self.started_at.elapsed(),
            );
        }
    }

    fn cancel_upstream(&mut self) {
        if !self.finished
            && let Some(query_id) = self.query_id.take()
        {
            self.upstream.spawn_kill_query(query_id);
        }
    }
}

impl Drop for PermitBody {
    fn drop(&mut self) {
        self.record_duration();
        self.cancel_upstream();
    }
}

impl Body for PermitBody {
    type Data = Bytes;
    type Error = std::io::Error;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Self::Error>>> {
        let poll = Pin::new(&mut self.inner).poll_frame(cx);
        match poll {
            Poll::Ready(None) => {
                self.finished = true;
                self.record_duration();
                Poll::Ready(None)
            }
            Poll::Ready(Some(Err(err))) => {
                self.spans.clickhouse_proxy.set_error("transport");
                self.spans.http.set_error("upstream_transport");
                self.telemetry
                    .inc_upstream_error(UpstreamOperation::Proxy, UpstreamErrorClass::Transport);
                self.cancel_upstream();
                self.record_duration();
                Poll::Ready(Some(Err(std::io::Error::other(err.to_string()))))
            }
            Poll::Ready(Some(Ok(frame))) => {
                if let Some(data) = frame.data_ref() {
                    self.telemetry
                        .add_bytes(Transport::Http, Direction::Tx, data.len() as u64);
                }
                Poll::Ready(Some(Ok(frame)))
            }
            Poll::Pending => Poll::Pending,
        }
    }

    fn is_end_stream(&self) -> bool {
        self.finished || self.inner.is_end_stream()
    }

    fn size_hint(&self) -> SizeHint {
        self.inner.size_hint()
    }
}

/// Размер резервируемого I/O-буфера для потокового (chunked) тела без `Content-Length`:
/// тело передаётся в ClickHouse по мере чтения и не удерживается в памяти целиком.
const CHUNKED_IO_RESERVE_BYTES: usize = 64 * 1024;

/// Обработчик обычных HTTP-запросов к ClickHouse через Rouse Edge.
pub async fn proxy_http(
    upstream: Arc<UpstreamClient>,
    req: Request<Incoming>,
    retry_after_secs: u64,
) -> Response<EdgeBody> {
    proxy_http_with_telemetry(upstream, req, retry_after_secs, Telemetry::new()).await
}

/// Обработчик HTTP-запросов с явным реестром метрик процесса.
///
/// Запрос `/metrics` обрабатывается раньше в `server::handle_http_request` и сюда не попадает.
pub async fn proxy_http_with_telemetry(
    upstream: Arc<UpstreamClient>,
    req: Request<Incoming>,
    retry_after_secs: u64,
    telemetry: Telemetry,
) -> Response<EdgeBody> {
    let mut timer = ProxyRequestTimer::new(telemetry.clone());
    #[cfg(feature = "otel")]
    let parent = rouse_telemetry::otel::extract_from_headers(req.headers());
    #[cfg(not(feature = "otel"))]
    let parent: Option<rouse_core::TraceContext> = None;
    let http_span = otel_span!(
        OtelSpanKind::Server,
        "rouse.edge.http_proxy",
        parent.as_ref()
    );
    http_span.set_str("rouse.transport", Transport::Http.as_str());
    http_span.set_str("http.request.method", req.method().as_str());
    // Динамический `url.path` обратного прокси не записываем: он не ограничен шаблоном
    // маршрута и создаёт неограниченную кардинальность атрибутов.
    timer.http_span = http_span.clone();

    let clickhouse_proxy_span = otel_span!(
        OtelSpanKind::Client,
        "rouse.edge.clickhouse",
        http_span.context().as_ref()
    );
    clickhouse_proxy_span.set_str("db.system", "clickhouse");
    clickhouse_proxy_span.set_str("rouse.transport", Transport::Http.as_str());
    telemetry.inc_message(Transport::Http, Direction::Rx);

    let max_body = upstream.max_batch_bytes().min(upstream.max_buffer_bytes());
    let known_len = content_length(&req);
    if let Some(len) = known_len
        && len > max_body as u64
    {
        return timer.complete_response(EdgeBody::text(
            StatusCode::PAYLOAD_TOO_LARGE,
            "rouse-edge: request body exceeds max_batch_bytes",
        ));
    }

    // Единый дедлайн admission на ожидание активного слота и байтового бюджета вместе,
    // чтобы клиент не ждал суммарно дольше `admission_timeout_ms`. Без слота тело клиента
    // из сокета не читается и не накапливается в памяти.
    let admission_timeout = upstream.admission_timeout();
    let admission_deadline = tokio::time::Instant::now() + admission_timeout;
    let permit = match upstream.try_acquire_now() {
        Ok(permit) => permit,
        Err(UpstreamError::Overloaded) if !admission_timeout.is_zero() => {
            let Ok(queue_permit) = upstream.try_acquire_queue_slot() else {
                telemetry.inc_backpressure(Transport::Http, BackpressureReason::AdmissionTimeout);
                return timer.complete_response(EdgeBody::overloaded(retry_after_secs));
            };
            let waited =
                tokio::time::timeout_at(admission_deadline, upstream.acquire_permit(None)).await;
            // Место в очереди освобождается при получении слота, таймауте или отмене future (RAII).
            drop(queue_permit);
            match waited {
                Ok(Ok(permit)) => permit,
                Ok(Err(UpstreamError::Overloaded)) | Err(_) => {
                    telemetry
                        .inc_backpressure(Transport::Http, BackpressureReason::AdmissionTimeout);
                    return timer.complete_response(EdgeBody::overloaded(retry_after_secs));
                }
                Ok(Err(_)) => {
                    return timer.complete_response(EdgeBody::text(
                        StatusCode::SERVICE_UNAVAILABLE,
                        "rouse-edge: upstream unavailable",
                    ));
                }
            }
        }
        Err(UpstreamError::Overloaded) => {
            telemetry.inc_backpressure(Transport::Http, BackpressureReason::AdmissionTimeout);
            return timer.complete_response(EdgeBody::overloaded(retry_after_secs));
        }
        Err(_) => {
            return timer.complete_response(EdgeBody::text(
                StatusCode::SERVICE_UNAVAILABLE,
                "rouse-edge: upstream unavailable",
            ));
        }
    };
    let reserve_bytes = match known_len {
        Some(len) => len as usize,
        // Без Content-Length и Transfer-Encoding тело запроса по HTTP/1.1 пустое.
        None if !req.headers().contains_key(TRANSFER_ENCODING) => 0,
        None => CHUNKED_IO_RESERVE_BYTES.min(max_body),
    };
    let byte_permit =
        match tokio::time::timeout_at(admission_deadline, upstream.reserve_bytes(reserve_bytes))
            .await
        {
            Ok(Ok(p)) => p,
            Ok(Err(_)) | Err(_) => {
                telemetry.inc_backpressure(Transport::Http, BackpressureReason::BufferBytes);
                return timer.complete_response(EdgeBody::overloaded(retry_after_secs));
            }
        };
    let too_large = Arc::new(std::sync::atomic::AtomicBool::new(false));

    let (parts, body) = req.into_parts();
    let mut path_and_query = parts
        .uri
        .path_and_query()
        .map_or("/", |pq| pq.as_str())
        .to_owned();
    let query_id = extract_query_param(parts.uri.query(), "query_id");
    if clickhouse_proxy_span.is_active()
        && let Some(qid) = &query_id
    {
        clickhouse_proxy_span.set_string("ch.query_id", qid.clone());
    }
    if let Some(ctx) = sampled_context(&clickhouse_proxy_span) {
        let tokens = correlation_tokens(&ctx);
        let existing = extract_query_param(parts.uri.query(), "log_comment");
        match merge_log_comment(existing.as_deref(), &tokens) {
            LogCommentMerge::Merged(value) => {
                let new_query = replace_query_param(parts.uri.query(), "log_comment", &value);
                path_and_query = if new_query.is_empty() {
                    parts.uri.path().to_owned()
                } else {
                    format!("{}?{new_query}", parts.uri.path())
                };
            }
            LogCommentMerge::QueryIdOnly => {
                clickhouse_proxy_span.set_str("rouse.trace_correlation", "query_id_only");
            }
        }
    }

    let mut headers = parts.headers;
    strip_hop_by_hop(&mut headers);
    headers.remove(CONTENT_LENGTH);
    headers.remove(HOST);
    headers.insert(USER_AGENT, HeaderValue::from_static(EDGE_USER_AGENT));
    #[cfg(feature = "otel")]
    if let Some(ctx) = clickhouse_proxy_span.context() {
        rouse_telemetry::otel::inject_into_headers(&mut headers, &ctx);
    }
    // Авторизация внешнего клиента не перезаписывается (учитываются и URL `?user=`/`password=`).
    let url_has_credentials = parts.uri.query().is_some_and(|q| {
        q.split('&').any(|pair| {
            let key = pair.split_once('=').map_or(pair, |(k, _)| k);
            matches!(key, "user" | "password")
        })
    });
    if !url_has_credentials {
        upstream.apply_auth(&mut headers);
    }

    // Стримим тело запроса без полной буферизации, считая фактически прочитанные байты
    // (включая chunked-запросы без Content-Length). При превышении лимита обрываем чтение.
    let stream = {
        let upstream_for_err = Arc::clone(&upstream);
        let query_id_for_err = query_id.clone();
        let too_large_for_err = Arc::clone(&too_large);
        let telemetry_for_rx = telemetry.clone();
        let mut read_bytes = 0usize;
        BodyStream::new(body)
            .map_err(move |err| {
                if let Some(qid) = &query_id_for_err {
                    upstream_for_err.spawn_kill_query(qid.clone());
                }
                std::io::Error::other(err.to_string())
            })
            .and_then(move |frame| {
                // Подсчёт байт выполняется синхронно в замыкании `and_then`, а не внутри
                // `async move` (иначе `usize` копировался бы заново на каждый кадр).
                let res = match frame.into_data() {
                    Ok(data) => {
                        read_bytes = read_bytes.saturating_add(data.len());
                        telemetry_for_rx.add_bytes(
                            Transport::Http,
                            Direction::Rx,
                            data.len() as u64,
                        );
                        if read_bytes > max_body {
                            too_large_for_err.store(true, std::sync::atomic::Ordering::Relaxed);
                            Err(std::io::Error::other("max_batch_bytes exceeded"))
                        } else {
                            Ok(data)
                        }
                    }
                    Err(_) => Err(std::io::Error::other(
                        "unexpected HTTP trailers in request body",
                    )),
                };
                futures_util::future::ready(res)
            })
    };
    let reqwest_body = reqwest::Body::wrap_stream(stream);

    let url = format!("{}{}", upstream.base_url(), path_and_query);
    // Если клиент отключится до получения заголовков ответа, Hyper отменит будущее `send()`;
    // страж гарантирует отправку KILL QUERY и в этом случае.
    let mut pending_kill = PendingKillGuard {
        upstream: Arc::clone(&upstream),
        query_id: query_id.clone(),
    };
    let send_res = clickhouse_proxy_span
        .instrument(
            upstream
                .client()
                .request(parts.method, &url)
                .headers(headers)
                .body(reqwest_body)
                .send(),
        )
        .await;
    pending_kill.query_id = None;

    match send_res {
        Ok(resp) => {
            let status = resp.status();
            clickhouse_proxy_span.set_u64("http.response.status_code", u64::from(status.as_u16()));
            if status.is_client_error() {
                clickhouse_proxy_span.set_error(UpstreamErrorClass::Http4xx.as_str());
            } else if status.is_server_error() {
                clickhouse_proxy_span.set_error(UpstreamErrorClass::Http5xx.as_str());
            }
            if let Some(class) = UpstreamErrorClass::from_http_status(status.as_u16()) {
                telemetry.inc_upstream_error(UpstreamOperation::Proxy, class);
            }
            let mut resp_headers = resp.headers().clone();
            strip_hop_by_hop(&mut resp_headers);
            let body = PermitBody {
                inner: resp.into(),
                _permit: permit,
                _byte_permit: Some(byte_permit),
                upstream: upstream.clone(),
                query_id,
                finished: false,
                telemetry: telemetry.clone(),
                started_at: timer.started_at,
                duration_recorded: false,
                spans: ProxySpans {
                    http: http_span,
                    clickhouse_proxy: clickhouse_proxy_span,
                },
            };
            timer.transferred_to_body = true;
            let mut out = Response::new(EdgeBody::Upstream(body));
            *out.status_mut() = status;
            *out.headers_mut() = resp_headers;
            timer.complete_response(out)
        }
        Err(err) => {
            if too_large.load(std::sync::atomic::Ordering::Relaxed) {
                return timer.complete_response(EdgeBody::text(
                    StatusCode::PAYLOAD_TOO_LARGE,
                    "rouse-edge: request body exceeds max_batch_bytes",
                ));
            }
            clickhouse_proxy_span.set_error(UpstreamErrorClass::from_reqwest(&err).as_str());
            http_span.set_error("upstream_transport");
            telemetry.inc_upstream_error(
                UpstreamOperation::Proxy,
                UpstreamErrorClass::from_reqwest(&err),
            );
            debug!(error = %err, "ошибка проксирования запроса в ClickHouse");
            timer.complete_response(EdgeBody::text(
                StatusCode::BAD_GATEWAY,
                "rouse-edge: upstream request failed",
            ))
        }
    }
}

/// Гарантирует ровно одно TX-сообщение на каждый реально сформированный HTTP-ответ
/// (включая ранние 413/429/503 и ошибки 502). При отмене будущего до формирования
/// ответа TX не увеличивается. Duration до раннего ответа фиксируется при выходе.
struct ProxyRequestTimer {
    telemetry: Telemetry,
    started_at: Instant,
    response_formed: bool,
    transferred_to_body: bool,
    http_span: OtelSpan,
}

impl ProxyRequestTimer {
    fn new(telemetry: Telemetry) -> Self {
        Self {
            telemetry,
            started_at: Instant::now(),
            response_formed: false,
            transferred_to_body: false,
            http_span: OtelSpan::noop(),
        }
    }

    /// Помечает ответ как сформированный и передаёт его вызывающему коду.
    fn complete_response(&mut self, response: Response<EdgeBody>) -> Response<EdgeBody> {
        self.response_formed = true;
        self.http_span.set_u64(
            "http.response.status_code",
            u64::from(response.status().as_u16()),
        );
        response
    }
}

impl Drop for ProxyRequestTimer {
    fn drop(&mut self) {
        if self.response_formed {
            self.telemetry.inc_message(Transport::Http, Direction::Tx);
        }
        if !self.transferred_to_body {
            self.telemetry.observe_duration(
                Transport::Http,
                DurationOperation::Proxy,
                self.started_at.elapsed(),
            );
        }
    }
}

struct PendingKillGuard {
    upstream: Arc<UpstreamClient>,
    query_id: Option<String>,
}

impl Drop for PendingKillGuard {
    fn drop(&mut self) {
        if let Some(query_id) = self.query_id.take() {
            self.upstream.spawn_kill_query(query_id);
        }
    }
}

/// Извлекает значение параметра `key` из query-строки URL (без тяжёлых зависимостей).
pub fn extract_query_param(query: Option<&str>, key: &str) -> Option<String> {
    let query = query?;
    for pair in query.split('&') {
        let (k, v) = pair.split_once('=').unwrap_or((pair, ""));
        if k == key && !v.is_empty() {
            let decoded = url_decode(v);
            return Some(decoded);
        }
    }
    None
}

fn url_decode(raw: &str) -> String {
    let bytes = raw.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'+' => out.push(b' '),
            b'%' if i + 2 < bytes.len() => {
                let hi = (bytes[i + 1] as char).to_digit(16);
                let lo = (bytes[i + 2] as char).to_digit(16);
                if let (Some(h), Some(l)) = (hi, lo) {
                    out.push(((h << 4) | l) as u8);
                    i += 2;
                } else {
                    out.push(b'%');
                }
            }
            b => out.push(b),
        }
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

/// Возвращает `Content-Length` запроса, если он задан и корректен.
pub fn content_length<B>(req: &Request<B>) -> Option<u64> {
    req.headers()
        .get(CONTENT_LENGTH)
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.trim().parse::<u64>().ok())
}

/// Удаляет hop-by-hop заголовки и заголовки, перечисленные в `Connection`.
pub fn strip_hop_by_hop(headers: &mut HeaderMap) {
    let connection_tokens: Vec<HeaderName> = headers
        .get_all(CONNECTION)
        .iter()
        .filter_map(|v| v.to_str().ok())
        .flat_map(|s| s.split(','))
        .filter_map(|token| HeaderName::from_bytes(token.trim().as_bytes()).ok())
        .collect();
    for name in connection_tokens {
        headers.remove(name);
    }
    for name in [
        CONNECTION,
        HeaderName::from_static("keep-alive"),
        HeaderName::from_static("proxy-connection"),
        HeaderName::from_static("te"),
        HeaderName::from_static("trailer"),
        TRANSFER_ENCODING,
        HeaderName::from_static("upgrade"),
    ] {
        headers.remove(name);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn query_param_extraction_decodes_percent_and_plus() {
        let q = "query=SELECT+1&query_id=req-42%2Fabc&wait_end_of_query=1";
        assert_eq!(
            extract_query_param(Some(q), "query_id").as_deref(),
            Some("req-42/abc")
        );
        assert_eq!(extract_query_param(Some(q), "missing"), None);
        assert_eq!(extract_query_param(None, "query_id"), None);
    }

    #[test]
    fn hop_by_hop_headers_removed_including_connection_tokens() {
        let mut headers = HeaderMap::new();
        headers.insert(CONNECTION, HeaderValue::from_static("keep-alive, X-Custom"));
        headers.insert("x-custom", HeaderValue::from_static("1"));
        headers.insert("x-end-to-end", HeaderValue::from_static("2"));
        strip_hop_by_hop(&mut headers);
        assert!(!headers.contains_key(CONNECTION));
        assert!(!headers.contains_key("x-custom"));
        assert_eq!(headers["x-end-to-end"], "2");
    }
}
