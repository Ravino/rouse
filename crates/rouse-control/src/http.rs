//! HTTP API Rouse Control на Hyper 1 (без внешних web-фреймворков).

use std::convert::Infallible;
use std::io;
use std::net::SocketAddr;
use std::sync::Arc;

use bytes::{Bytes, BytesMut};
use http_body_util::{BodyExt, Full};
use hyper::header::{
    CACHE_CONTROL, CONTENT_LENGTH, CONTENT_TYPE, ETAG, IF_NONE_MATCH, RETRY_AFTER,
};
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Method, Request, Response, StatusCode};
use hyper_util::rt::{TokioIo, TokioTimer};
use serde::Serialize;
use thiserror::Error;
use tokio::net::TcpListener;
use tokio::sync::Semaphore;
use tokio_util::sync::CancellationToken;

use rouse_core::{ApplyReport, BundleHash, Generation, sanitize_detail};

use crate::bundle::{BundleStore, BundleStoreError, PutOutcome};
use crate::rollout::{PublishRollout, RolloutError, RolloutHandle};
use crate::telemetry::{
    HttpCodeClass, HttpErrorClass, HttpRoute, PROMETHEUS_CONTENT_TYPE, Telemetry,
};

const MAX_HEADER_BUF: usize = 64 << 10;

/// Ошибки конфигурации и запуска HTTP-сервера Control.
#[derive(Debug, Error)]
pub enum HttpControlError {
    /// Plaintext на не-loopback адресе без явного подтверждения TLS reverse proxy запрещён.
    #[error(
        "plaintext listener на не-loopback адресе {0} запрещён: включите TLS-терминацию на доверенном reverse proxy и выставьте trusted_tls_proxy = true"
    )]
    PlaintextNonLoopback(SocketAddr),
    /// Ошибка сокета.
    #[error("ошибка HTTP-сервера Control: {0}")]
    Io(#[from] io::Error),
}

/// Настройки HTTP API Control.
#[derive(Debug, Clone)]
pub struct HttpControlConfig {
    /// Адрес прослушивания.
    pub listen: SocketAddr,
    /// Максимальный размер тела бандла.
    pub max_bundle_bytes: usize,
    /// Максимальный размер JSON-тела остальных запросов.
    pub max_request_bytes: usize,
    /// Максимум одновременно обрабатываемых запросов.
    pub max_concurrent_requests: usize,
    /// Явное подтверждение, что не-loopback plaintext доступен только за доверенным TLS reverse proxy.
    pub trusted_tls_proxy: bool,
}

impl HttpControlConfig {
    /// Проверяет инвариант безопасности: non-loopback plaintext без TLS-прокси запрещён.
    pub fn validate(&self) -> Result<(), HttpControlError> {
        if !self.listen.ip().is_loopback() && !self.trusted_tls_proxy {
            return Err(HttpControlError::PlaintextNonLoopback(self.listen));
        }
        Ok(())
    }
}

/// Запускает HTTP/1.1 сервер Control на готовом слушателе до отмены `cancel`.
pub async fn serve_http(
    listener: TcpListener,
    handle: RolloutHandle,
    store: BundleStore,
    config: HttpControlConfig,
    cancel: CancellationToken,
) -> Result<(), HttpControlError> {
    config.validate()?;
    let state = Arc::new(HttpState {
        telemetry: handle.telemetry().clone(),
        handle,
        store,
        max_bundle_bytes: config.max_bundle_bytes,
        max_request_bytes: config.max_request_bytes,
        permits: Arc::new(Semaphore::new(config.max_concurrent_requests.max(1))),
    });
    let mut tasks = tokio::task::JoinSet::new();
    loop {
        tokio::select! {
            _ = cancel.cancelled() => break,
            accept = listener.accept() => {
                let (stream, peer) = accept?;
                let state = Arc::clone(&state);
                let conn_cancel = cancel.child_token();
                tasks.spawn(async move {
                    let io = TokioIo::new(stream);
                    let service = service_fn(move |req| {
                        let state = Arc::clone(&state);
                        async move { Ok::<_, Infallible>(route_request(state, req).await) }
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
                                tracing::debug!(%peer, error = %err, "HTTP Control соединение завершено с ошибкой");
                            }
                        }
                        _ = conn_cancel.cancelled() => {
                            conn.as_mut().graceful_shutdown();
                            if let Err(err) = conn.await {
                                tracing::debug!(%peer, error = %err, "ошибка graceful shutdown HTTP Control");
                            }
                        }
                    }
                });
            }
            Some(res) = tasks.join_next(), if !tasks.is_empty() => {
                if let Err(err) = res {
                    tracing::debug!(error = %err, "задача HTTP Control завершилась с ошибкой");
                }
            }
        }
    }
    while tasks.join_next().await.is_some() {}
    Ok(())
}

struct HttpState {
    telemetry: Telemetry,
    handle: RolloutHandle,
    store: BundleStore,
    max_bundle_bytes: usize,
    max_request_bytes: usize,
    permits: Arc<Semaphore>,
}

#[derive(Serialize)]
struct ErrorBody<'a> {
    error: &'a str,
}

#[derive(Serialize)]
struct BundlePutBody {
    hash: String,
    size: usize,
    outcome: &'static str,
}

#[derive(Serialize)]
struct ReportAcceptedBody {
    accepted: bool,
}

async fn route_request(
    state: Arc<HttpState>,
    req: Request<hyper::body::Incoming>,
) -> Response<Full<Bytes>> {
    // `/metrics` обслуживается до ожидания admission semaphore и не учитывается
    // в собственных HTTP-счётчиках, чтобы scrape оставался доступен при перегрузке.
    if req.uri().path() == "/metrics" {
        if req.method() != Method::GET {
            return method_not_allowed("GET");
        }
        let mut resp = Response::new(Full::new(Bytes::from(state.telemetry.render_prometheus())));
        resp.headers_mut().insert(
            CONTENT_TYPE,
            hyper::header::HeaderValue::from_static(PROMETHEUS_CONTENT_TYPE),
        );
        return resp;
    }

    let route = HttpRoute::from_path(req.uri().path());
    let _permit = match Arc::clone(&state.permits).acquire_owned().await {
        Ok(permit) => permit,
        Err(_) => {
            state
                .telemetry
                .record_http_request(route, HttpCodeClass::C5xx);
            state
                .telemetry
                .record_http_error(route, HttpErrorClass::Server);
            return text_response(StatusCode::SERVICE_UNAVAILABLE, "server shutting down");
        }
    };
    let resp = dispatch_request(state.clone(), req).await;
    let status = resp.status().as_u16();
    state
        .telemetry
        .record_http_request(route, HttpCodeClass::from_status(status));
    let error_class = match resp.extensions().get::<HttpErrorClass>().copied() {
        Some(class) => Some(class),
        None if (400..500).contains(&status) => Some(HttpErrorClass::Client),
        None if status >= 500 => Some(HttpErrorClass::Server),
        None => None,
    };
    if let Some(class) = error_class {
        state.telemetry.record_http_error(route, class);
    }
    resp
}

async fn dispatch_request(
    state: Arc<HttpState>,
    mut req: Request<hyper::body::Incoming>,
) -> Response<Full<Bytes>> {
    let method = req.method().clone();
    let path = req.uri().path().to_owned();

    if path == "/v1/health" {
        return json_response(StatusCode::OK, &serde_json::json!({ "status": "ok" }));
    }

    if let Some(rest) = path.strip_prefix("/v1/bundles/") {
        if rest.is_empty() || rest.contains('/') {
            return text_response(StatusCode::NOT_FOUND, "not found");
        }
        let hash = match BundleHash::from_hex(rest) {
            Ok(hash) => hash,
            Err(err) => return text_response(StatusCode::BAD_REQUEST, &err.to_string()),
        };
        match method {
            Method::PUT => {
                let bytes = match read_bounded_body(&mut req, state.max_bundle_bytes).await {
                    Ok(bytes) => bytes,
                    Err(resp) => return resp,
                };
                let size = bytes.len();
                let store = state.store.clone();
                let put_res =
                    tokio::task::spawn_blocking(move || store.put_with_hash(hash, &bytes)).await;
                match put_res {
                    Ok(Ok((hash, outcome))) => {
                        let status = match outcome {
                            PutOutcome::Created => StatusCode::CREATED,
                            PutOutcome::AlreadyPresent => StatusCode::OK,
                        };
                        json_response(
                            status,
                            &BundlePutBody {
                                hash: hash.to_hex(),
                                size,
                                outcome: match outcome {
                                    PutOutcome::Created => "created",
                                    PutOutcome::AlreadyPresent => "already_present",
                                },
                            },
                        )
                    }
                    Ok(Err(err)) => store_error_response(&err),
                    Err(err) => text_response(
                        StatusCode::INTERNAL_SERVER_ERROR,
                        &format!("join ошибка записи бандла: {err}"),
                    ),
                }
            }
            Method::GET => {
                let store = state.store.clone();
                let get_res = tokio::task::spawn_blocking(move || store.get(hash)).await;
                match get_res {
                    Ok(Ok(Some(bytes))) => {
                        let mut resp = Response::new(Full::new(bytes));
                        let headers = resp.headers_mut();
                        if let Ok(val) = hyper::header::HeaderValue::from_str("application/json") {
                            headers.insert(CONTENT_TYPE, val);
                        }
                        if let Ok(val) = hyper::header::HeaderValue::from_str(
                            "public, max-age=31536000, immutable",
                        ) {
                            headers.insert(CACHE_CONTROL, val);
                        }
                        if let Ok(val) =
                            hyper::header::HeaderValue::from_str(&format!("\"{hash}\""))
                        {
                            headers.insert(ETAG, val);
                        }
                        resp
                    }
                    Ok(Ok(None)) => text_response(StatusCode::NOT_FOUND, "бандл не найден"),
                    Ok(Err(err)) => store_error_response(&err),
                    Err(err) => text_response(
                        StatusCode::INTERNAL_SERVER_ERROR,
                        &format!("join ошибки чтения бандла: {err}"),
                    ),
                }
            }
            _ => method_not_allowed("PUT, GET"),
        }
    } else if path == "/v1/rollouts" {
        if method != Method::POST {
            return method_not_allowed("POST");
        }
        let bytes = match read_bounded_body(&mut req, state.max_request_bytes).await {
            Ok(bytes) => bytes,
            Err(resp) => return resp,
        };
        let publish: PublishRollout = match serde_json::from_slice(&bytes) {
            Ok(req) => req,
            Err(err) => {
                return text_response(
                    StatusCode::BAD_REQUEST,
                    &format!("некорректный JSON PublishRollout: {err}"),
                );
            }
        };
        match state.handle.publish(publish).await {
            Ok(status) => json_response(StatusCode::CREATED, &status),
            Err(err) => rollout_error_response(&err),
        }
    } else if let Some(rest) = path.strip_prefix("/v1/rollouts/") {
        if method != Method::GET {
            return method_not_allowed("GET");
        }
        let Ok(generation) = rest.parse::<u64>() else {
            return text_response(StatusCode::BAD_REQUEST, "некорректное поколение rollout");
        };
        match state.handle.status(Generation(generation)).await {
            Ok(status) => json_response(StatusCode::OK, &status),
            Err(err) => rollout_error_response(&err),
        }
    } else if let Some(rest) = path.strip_prefix("/v1/cohorts/") {
        if method != Method::GET {
            return method_not_allowed("GET");
        }
        let Some(cohort) = rest.strip_suffix("/desired") else {
            return text_response(StatusCode::NOT_FOUND, "not found");
        };
        if cohort.is_empty() || cohort.contains('/') {
            return text_response(StatusCode::NOT_FOUND, "not found");
        }
        let query = parse_desired_query(req.uri().query());
        let agent_id = query.agent_id.or_else(|| {
            req.headers()
                .get("x-rouse-agent-id")
                .and_then(|v| v.to_str().ok())
                .map(str::to_owned)
        });
        let active = match (query.active_generation, query.active_hash) {
            (Some(generation), Some(hash)) => Some((generation, hash)),
            _ => None,
        };
        match state
            .handle
            .desired_with_active_opt(cohort, agent_id.as_deref(), active)
            .await
        {
            Ok(Some(desired)) => {
                let tag = format!(
                    "{}:{}:{}",
                    desired.manifest.generation.0,
                    desired.manifest.bundle_hash,
                    desired.expected_active_hash
                );
                if req
                    .headers()
                    .get(IF_NONE_MATCH)
                    .and_then(|v| v.to_str().ok())
                    .is_some_and(|header| etag_matches(header, &tag))
                {
                    let mut resp = Response::new(Full::new(Bytes::new()));
                    *resp.status_mut() = StatusCode::NOT_MODIFIED;
                    insert_etag(&mut resp, &tag);
                    return resp;
                }
                let mut resp = json_response(StatusCode::OK, &desired);
                insert_etag(&mut resp, &tag);
                resp
            }
            Ok(None) => {
                // Отсутствие назначения — штатная ситуация до первого rollout (204 No Content).
                let mut resp = Response::new(Full::new(Bytes::new()));
                *resp.status_mut() = StatusCode::NO_CONTENT;
                resp.headers_mut()
                    .insert(RETRY_AFTER, hyper::header::HeaderValue::from_static("1"));
                resp
            }
            Err(err) => rollout_error_response(&err),
        }
    } else if path == "/v1/reports" {
        if method != Method::POST {
            return method_not_allowed("POST");
        }
        let bytes = match read_bounded_body(&mut req, state.max_request_bytes).await {
            Ok(bytes) => bytes,
            Err(resp) => return resp,
        };
        let report: ApplyReport = match serde_json::from_slice(&bytes) {
            Ok(report) => report,
            Err(err) => {
                return text_response(
                    StatusCode::BAD_REQUEST,
                    &format!("некорректный JSON ApplyReport: {err}"),
                );
            }
        };
        match state.handle.report(report).await {
            Ok(()) => json_response(StatusCode::OK, &ReportAcceptedBody { accepted: true }),
            Err(err) => rollout_error_response(&err),
        }
    } else if path == "/v1/reports/batch" {
        if method != Method::POST {
            return method_not_allowed("POST");
        }
        let bytes = match read_bounded_body(&mut req, state.max_request_bytes).await {
            Ok(bytes) => bytes,
            Err(resp) => return resp,
        };
        let batch: crate::report_batch::ReportBatchRequest = match serde_json::from_slice(&bytes) {
            Ok(batch) => batch,
            Err(err) => {
                return text_response(
                    StatusCode::BAD_REQUEST,
                    &format!("некорректный JSON ReportBatchRequest: {err}"),
                );
            }
        };
        if let Err(reason) = batch.validate() {
            return rollout_error_response(&RolloutError::InvalidReport(reason));
        }
        match state.handle.report_batch(batch.reports).await {
            Ok(accepted) => json_response(
                StatusCode::OK,
                &crate::report_batch::ReportBatchResponse { accepted },
            ),
            Err(err) => rollout_error_response(&err),
        }
    } else if path == "/v1/agents/heartbeat" {
        if method != Method::POST {
            return method_not_allowed("POST");
        }
        let bytes = match read_bounded_body(&mut req, state.max_request_bytes).await {
            Ok(bytes) => bytes,
            Err(resp) => return resp,
        };
        let hb: HeartbeatBody = match serde_json::from_slice(&bytes) {
            Ok(hb) => hb,
            Err(err) => return text_response(StatusCode::BAD_REQUEST, &err.to_string()),
        };
        let active = match (hb.active_generation, hb.active_hash) {
            (Some(generation), Some(hash)) => Some((generation, hash)),
            _ => None,
        };
        match state
            .handle
            .heartbeat_with_active(&hb.agent_id, &hb.cohort, active)
            .await
        {
            Ok(()) => json_response(StatusCode::OK, &serde_json::json!({ "accepted": true })),
            Err(err) => rollout_error_response(&err),
        }
    } else {
        text_response(StatusCode::NOT_FOUND, "not found")
    }
}

#[derive(serde::Deserialize)]
struct HeartbeatBody {
    agent_id: String,
    cohort: String,
    #[serde(default)]
    active_generation: Option<Generation>,
    #[serde(default)]
    active_hash: Option<BundleHash>,
}

#[derive(Default)]
struct DesiredQuery {
    agent_id: Option<String>,
    active_generation: Option<Generation>,
    active_hash: Option<BundleHash>,
}

fn parse_desired_query(query: Option<&str>) -> DesiredQuery {
    let mut parsed = DesiredQuery::default();
    for pair in query.unwrap_or("").split('&') {
        let Some((key, val)) = pair.split_once('=') else {
            continue;
        };
        let Ok(key) = percent_decode(key) else {
            continue;
        };
        let Ok(val) = percent_decode(val) else {
            continue;
        };
        match key.as_str() {
            "agent_id" => parsed.agent_id = Some(val),
            "active_generation" => {
                parsed.active_generation = val.parse::<u64>().ok().map(Generation);
            }
            "active_hash" => {
                parsed.active_hash = BundleHash::from_hex(&val).ok();
            }
            _ => {}
        }
    }
    parsed
}

fn percent_decode(input: &str) -> Result<String, std::str::Utf8Error> {
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'%' if i + 2 < bytes.len() => {
                let hi = (bytes[i + 1] as char).to_digit(16);
                let lo = (bytes[i + 2] as char).to_digit(16);
                if let (Some(hi), Some(lo)) = (hi, lo) {
                    out.push(((hi << 4) | lo) as u8);
                    i += 3;
                    continue;
                }
                out.push(bytes[i]);
            }
            b'+' => out.push(b' '),
            b => out.push(b),
        }
        i += 1;
    }
    String::from_utf8(out).map_err(|err| err.utf8_error())
}

fn etag_matches(header: &str, tag: &str) -> bool {
    let quoted = format!("\"{tag}\"");
    header.split(',').any(|part| {
        let candidate = part.trim();
        candidate == "*"
            || candidate == tag
            || candidate == quoted
            || candidate.strip_prefix("W/") == Some(quoted.as_str())
    })
}

fn insert_etag(resp: &mut Response<Full<Bytes>>, tag: &str) {
    if let Ok(val) = hyper::header::HeaderValue::from_str(&format!("\"{tag}\"")) {
        resp.headers_mut().insert(ETAG, val);
    }
}

async fn read_bounded_body(
    req: &mut Request<hyper::body::Incoming>,
    limit: usize,
) -> Result<Bytes, Response<Full<Bytes>>> {
    if let Some(len) = req.headers().get(CONTENT_LENGTH)
        && let Ok(len_str) = len.to_str()
        && let Ok(len_val) = len_str.parse::<u64>()
        && len_val > limit as u64
    {
        return Err(text_response(
            StatusCode::PAYLOAD_TOO_LARGE,
            &format!("тело запроса превышает лимит {limit} байт"),
        ));
    }
    let mut body = BytesMut::new();
    loop {
        match req.body_mut().frame().await {
            Some(Ok(frame)) => {
                if let Ok(data) = frame.into_data() {
                    if body.len().saturating_add(data.len()) > limit {
                        return Err(text_response(
                            StatusCode::PAYLOAD_TOO_LARGE,
                            &format!("тело запроса превышает лимит {limit} байт"),
                        ));
                    }
                    body.extend_from_slice(&data);
                }
            }
            Some(Err(err)) => {
                return Err(text_response(
                    StatusCode::BAD_REQUEST,
                    &format!("ошибка чтения тела запроса: {err}"),
                ));
            }
            None => break,
        }
    }
    Ok(body.freeze())
}

fn store_error_response(err: &BundleStoreError) -> Response<Full<Bytes>> {
    let status = match err {
        BundleStoreError::InvalidBundle(_)
        | BundleStoreError::Snapshot(_)
        | BundleStoreError::HashMismatch { .. }
        | BundleStoreError::Conflict(_)
        | BundleStoreError::ZeroHash => StatusCode::UNPROCESSABLE_ENTITY,
        BundleStoreError::NotFound(_) => StatusCode::NOT_FOUND,
        BundleStoreError::Io(_) => StatusCode::INTERNAL_SERVER_ERROR,
    };
    text_response(status, &err.to_string())
}

fn rollout_error_response(err: &RolloutError) -> Response<Full<Bytes>> {
    let status = match err {
        RolloutError::Manifest(rouse_core::ManifestError::NonMonotonicGeneration { .. })
        | RolloutError::Store(BundleStoreError::Conflict(_)) => StatusCode::CONFLICT,
        RolloutError::NotFound(_) => StatusCode::NOT_FOUND,
        RolloutError::BundleNotFound(_)
        | RolloutError::Store(BundleStoreError::NotFound(_))
        | RolloutError::Store(BundleStoreError::Snapshot(_))
        | RolloutError::Store(BundleStoreError::InvalidBundle(_))
        | RolloutError::Store(BundleStoreError::HashMismatch { .. }) => {
            StatusCode::UNPROCESSABLE_ENTITY
        }
        RolloutError::Manifest(_)
        | RolloutError::Snapshot(_)
        | RolloutError::InvalidWaves(_)
        | RolloutError::InvalidPolicy(_)
        | RolloutError::InvalidReport(_)
        | RolloutError::GatesNotConfigured => StatusCode::BAD_REQUEST,
        RolloutError::EngineStopped => StatusCode::SERVICE_UNAVAILABLE,
        RolloutError::State(_) | RolloutError::Store(_) => StatusCode::INTERNAL_SERVER_ERROR,
    };
    let mut resp = text_response(status, &err.to_string());
    if matches!(err, RolloutError::EngineStopped) {
        resp.extensions_mut().insert(HttpErrorClass::EngineStopped);
    }
    resp
}

fn method_not_allowed(allow: &str) -> Response<Full<Bytes>> {
    let mut resp = text_response(StatusCode::METHOD_NOT_ALLOWED, "method not allowed");
    if let Ok(val) = hyper::header::HeaderValue::from_str(allow) {
        resp.headers_mut().insert(hyper::header::ALLOW, val);
    }
    resp
}

fn json_response<T: Serialize>(status: StatusCode, body: &T) -> Response<Full<Bytes>> {
    match serde_json::to_vec(body) {
        Ok(bytes) => {
            let mut resp = Response::new(Full::new(Bytes::from(bytes)));
            *resp.status_mut() = status;
            resp.headers_mut().insert(
                CONTENT_TYPE,
                hyper::header::HeaderValue::from_static("application/json"),
            );
            resp
        }
        Err(err) => text_response(
            StatusCode::INTERNAL_SERVER_ERROR,
            &format!("ошибка сериализации ответа: {err}"),
        ),
    }
}

fn text_response(status: StatusCode, message: &str) -> Response<Full<Bytes>> {
    let clean = sanitize_detail(message);
    let mut resp = Response::new(Full::new(Bytes::from(
        serde_json::to_vec(&ErrorBody { error: &clean })
            .unwrap_or_else(|_| b"{\"error\":\"internal error\"}".to_vec()),
    )));
    *resp.status_mut() = status;
    resp.headers_mut().insert(
        CONTENT_TYPE,
        hyper::header::HeaderValue::from_static("application/json; charset=utf-8"),
    );
    resp
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn non_loopback_plaintext_requires_explicit_tls_proxy_opt_in() {
        let mut cfg = HttpControlConfig {
            listen: "0.0.0.0:13382".parse().unwrap(),
            max_bundle_bytes: 1024,
            max_request_bytes: 1024,
            max_concurrent_requests: 16,
            trusted_tls_proxy: false,
        };
        assert!(matches!(
            cfg.validate(),
            Err(HttpControlError::PlaintextNonLoopback(_))
        ));
        cfg.trusted_tls_proxy = true;
        assert!(cfg.validate().is_ok());

        cfg.listen = "127.0.0.1:13382".parse().unwrap();
        cfg.trusted_tls_proxy = false;
        assert!(cfg.validate().is_ok());
    }

    #[test]
    fn etag_matching_accepts_agent_and_quoted_forms() {
        let tag = "3:0123456789abcdef";
        assert!(etag_matches(tag, tag));
        assert!(etag_matches("\"3:0123456789abcdef\"", tag));
        assert!(etag_matches("W/\"3:0123456789abcdef\"", tag));
        assert!(etag_matches("\"other\", \"3:0123456789abcdef\"", tag));
        assert!(!etag_matches("\"2:0123456789abcdef\"", tag));
    }

    #[test]
    fn desired_query_decodes_percent_encoding() {
        let q = parse_desired_query(Some("agent_id=node%2F01&active_generation=4"));
        assert_eq!(q.agent_id.as_deref(), Some("node/01"));
        assert_eq!(q.active_generation, Some(Generation(4)));
        assert!(q.active_hash.is_none());
    }
}
