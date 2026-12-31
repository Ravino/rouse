//! HTTP-клиент upstream ClickHouse: общий семафор параллелизма, ограниченная очередь ожидания,
//! байтовый бюджет, прозрачная передача готового `sql_query` из стрима и `KILL QUERY ... ASYNC`.

use std::sync::Arc;
use std::time::Duration;

use bytes::{Bytes, BytesMut};
use futures_util::StreamExt;
use reqwest::header::{AUTHORIZATION, CONTENT_ENCODING, HeaderMap, HeaderValue};
use rouse_core::{AckStatus, BatchMetadata, Compression, DeliveryAck, TraceContext};
use rouse_telemetry::{OtelSpanKind, otel_span};
use serde::Deserialize;
use thiserror::Error;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio_util::sync::CancellationToken;
use tracing::debug;

use crate::EdgeConfig;
use crate::telemetry::{Telemetry, UpstreamErrorClass, UpstreamOperation};
use crate::trace::{correlation_tokens, sampled_context};

/// Ошибки инициализации или выполнения запросов к upstream ClickHouse.
#[derive(Debug, Error)]
pub enum UpstreamError {
    /// Некорректная конфигурация клиента или URL.
    #[error("ошибка конфигурации upstream: {0}")]
    Config(String),
    /// Исчерпан семафор параллелизма.
    #[error("перегрузка upstream: исчерпан лимит одновременных запросов")]
    Overloaded,
    /// Сетевой сбой или таймаут.
    #[error("сбой HTTP upstream: {0}")]
    Transport(String),
}

/// Сводка выполнения запроса из заголовка `X-ClickHouse-Summary`.
#[derive(Debug, Clone, Default, Deserialize)]
struct ClickHouseSummary {
    #[serde(default, deserialize_with = "deserialize_u64_flexible")]
    written_rows: u64,
    #[serde(default, deserialize_with = "deserialize_u64_flexible")]
    elapsed_ns: u64,
}

fn deserialize_u64_flexible<'de, D>(deserializer: D) -> Result<u64, D::Error>
where
    D: serde::Deserializer<'de>,
{
    struct Visitor;

    impl<'de> serde::de::Visitor<'de> for Visitor {
        type Value = u64;

        fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("u64 или строка с u64")
        }

        fn visit_u64<E>(self, v: u64) -> Result<u64, E> {
            Ok(v)
        }

        fn visit_str<E>(self, v: &str) -> Result<u64, E>
        where
            E: serde::de::Error,
        {
            v.trim().parse::<u64>().map_err(E::custom)
        }
    }

    deserializer.deserialize_any(Visitor)
}

/// Входные данные одного SQL-запроса из стрим-кадра: готовый SQL и параметры от агента.
pub struct StreamQuery {
    /// Метаданные батча (для `batch_id`, `compression` и счётчика строк).
    pub metadata: Box<BatchMetadata>,
    /// Уже сжатое в соответствии с `metadata.compression` тело.
    pub payload: Bytes,
    /// Готовый SQL-запрос от агента, передаваемый в ClickHouse без изменений.
    pub sql_query: String,
    /// Дополнительные URL-параметры запроса (системные выставляет Edge).
    pub query_params: Vec<(String, String)>,
}

/// Разделяемый HTTP-клиент ClickHouse для HTTP reverse-proxy и RouseStream.
pub struct UpstreamClient {
    client: reqwest::Client,
    base_url: String,
    default_auth: Option<HeaderValue>,
    insert_auth: Option<HeaderValue>,
    kill_auth: Option<HeaderValue>,
    concurrency: Arc<Semaphore>,
    queue_slots: Arc<Semaphore>,
    bytes_budget: Arc<Semaphore>,
    max_buffer_bytes: usize,
    max_batch_bytes: usize,
    max_error_body_bytes: usize,
    admission_timeout: Duration,
    kill_client: reqwest::Client,
    kill_query_on_cancel: bool,
    telemetry: Telemetry,
}

impl std::fmt::Debug for UpstreamClient {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("UpstreamClient")
            .field("base_url", &self.base_url)
            .field("max_batch_bytes", &self.max_batch_bytes)
            .finish_non_exhaustive()
    }
}

impl UpstreamClient {
    /// Создаёт клиента с rustls, ограничением параллелизма и байтовым бюджетом.
    pub fn new(config: &EdgeConfig) -> Result<Arc<Self>, UpstreamError> {
        Self::new_with_telemetry(config, Telemetry::new())
    }

    /// Создаёт клиента с общим для процесса реестром метрик.
    pub fn new_with_telemetry(
        config: &EdgeConfig,
        telemetry: Telemetry,
    ) -> Result<Arc<Self>, UpstreamError> {
        if config.max_concurrent_requests == 0 || config.max_buffer_bytes == 0 {
            return Err(UpstreamError::Config("нулевой лимит upstream".into()));
        }
        let default_auth = if config.upstream_username.is_empty() {
            None
        } else {
            basic_auth(&config.upstream_username, &config.upstream_password)
        };
        // Пустой или пробельный username трактуется как незаданный; fallback kill -> insert -> default.
        let insert_auth =
            match named_auth(config.insert_username.as_deref(), &config.insert_password) {
                Some(auth) => Some(auth),
                None => default_auth.clone(),
            };
        let kill_auth = match named_auth(config.kill_username.as_deref(), &config.kill_password) {
            Some(auth) => Some(auth),
            None => insert_auth.clone(),
        };
        let build = |timeout: Duration| {
            reqwest::Client::builder()
                .connect_timeout(Duration::from_secs(5))
                .timeout(timeout)
                .pool_max_idle_per_host(config.max_concurrent_requests.min(256))
                .build()
        };
        let client = build(Duration::from_secs(config.upstream_timeout_secs.max(1)))
            .map_err(|err| UpstreamError::Config(format!("reqwest client: {err}")))?;
        // Отдельный клиент без таймаута ожидания семафора для гарантированной доставки KILL QUERY.
        let kill_client = reqwest::Client::builder()
            .connect_timeout(Duration::from_secs(2))
            .timeout(Duration::from_secs(5))
            .pool_max_idle_per_host(4)
            .build()
            .map_err(|err| UpstreamError::Config(format!("kill client: {err}")))?;
        Ok(Arc::new(Self {
            client,
            base_url: config.upstream.trim_end_matches('/').to_owned(),
            default_auth,
            insert_auth,
            kill_auth,
            concurrency: Arc::new(Semaphore::new(config.max_concurrent_requests)),
            queue_slots: Arc::new(Semaphore::new(
                config.max_queued_requests.min(Semaphore::MAX_PERMITS),
            )),
            bytes_budget: Arc::new(Semaphore::new(
                config.max_buffer_bytes.min(Semaphore::MAX_PERMITS),
            )),
            max_buffer_bytes: config.max_buffer_bytes,
            max_batch_bytes: config.max_batch_bytes,
            max_error_body_bytes: 4096,
            admission_timeout: config.admission_timeout(),
            kill_client,
            kill_query_on_cancel: config.kill_query_on_cancel,
            telemetry,
        }))
    }

    /// Возвращает базовый URL upstream.
    pub fn base_url(&self) -> &str {
        &self.base_url
    }

    /// Внутренний HTTP-клиент для прямого проксирования.
    pub(crate) fn client(&self) -> &reqwest::Client {
        &self.client
    }

    /// Максимально допустимый размер тела батча.
    pub fn max_batch_bytes(&self) -> usize {
        self.max_batch_bytes
    }

    /// Общий байтовый бюджет на тела запросов в памяти.
    pub fn max_buffer_bytes(&self) -> usize {
        self.max_buffer_bytes
    }

    /// Байтовый бюджет на удерживаемые в памяти тела.
    pub fn bytes_budget(&self) -> Arc<Semaphore> {
        Arc::clone(&self.bytes_budget)
    }

    /// Пытается получить пермит параллелизма в пределах `admission_timeout`.
    pub async fn acquire_permit(
        &self,
        timeout: Option<Duration>,
    ) -> Result<OwnedSemaphorePermit, UpstreamError> {
        let sem = Arc::clone(&self.concurrency);
        match timeout {
            Some(wait) if wait.is_zero() => sem
                .try_acquire_owned()
                .map_err(|_| UpstreamError::Overloaded),
            Some(wait) => tokio::time::timeout(wait, sem.acquire_owned())
                .await
                .map_err(|_| UpstreamError::Overloaded)?
                .map_err(|_| UpstreamError::Overloaded),
            None => sem
                .acquire_owned()
                .await
                .map_err(|_| UpstreamError::Overloaded),
        }
    }

    /// Пытается получить пермит с таймаутом из конфигурации по умолчанию.
    pub async fn try_acquire(&self) -> Result<OwnedSemaphorePermit, UpstreamError> {
        self.acquire_permit(Some(self.admission_timeout)).await
    }

    /// Мгновенная попытка занять активный слот параллелизма без ожидания в очереди.
    pub fn try_acquire_now(&self) -> Result<OwnedSemaphorePermit, UpstreamError> {
        Arc::clone(&self.concurrency)
            .try_acquire_owned()
            .map_err(|_| UpstreamError::Overloaded)
    }

    /// Мгновенно занимает место в ограниченной очереди ожидания слота (HTTP proxy).
    /// При drop future/пермита место автоматически возвращается в очередь.
    pub(crate) fn try_acquire_queue_slot(&self) -> Result<OwnedSemaphorePermit, UpstreamError> {
        Arc::clone(&self.queue_slots)
            .try_acquire_owned()
            .map_err(|_| UpstreamError::Overloaded)
    }

    /// Настроенный таймаут ожидания admission (`admission_timeout_ms`).
    pub(crate) fn admission_timeout(&self) -> Duration {
        self.admission_timeout
    }

    /// Подставляет `default_auth` для внешнего HTTP-клиента proxy, если клиент не передал
    /// свою авторизацию (`Authorization`, `x-clickhouse-user`/`x-clickhouse-key`).
    pub(crate) fn apply_auth(&self, headers: &mut HeaderMap) {
        if !headers.contains_key(AUTHORIZATION)
            && headers.get("x-clickhouse-user").is_none()
            && headers.get("x-clickhouse-key").is_none()
            && let Some(auth) = &self.default_auth
        {
            headers.insert(AUTHORIZATION, auth.clone());
        }
    }

    /// Выполняет готовый SQL-запрос из стрим-кадра в ClickHouse с `wait_end_of_query=1`.
    ///
    /// Edge не разбирает SQL и формат тела и не строит SQL: берёт `sql_query` и `query_params`
    /// из кадра, добавляя системные `query`, `wait_end_of_query=1`, `async_insert=0` и свой `query_id`
    /// (префикс `rouse-edge-`). Запрос идёт под учёткой `insert_auth` (заголовок `Authorization`).
    /// `payload` считается уже сжатым в соответствии с `metadata.compression`.
    /// При срабатывании `cancel` запрос отменяется локально, а при включённом `kill_query_on_cancel`
    /// на upstream отправляется `KILL QUERY WHERE query_id = ... ASYNC`.
    pub async fn execute_stream_query(
        self: &Arc<Self>,
        query: StreamQuery,
        query_id: &str,
        byte_permit: Option<OwnedSemaphorePermit>,
        cancel: CancellationToken,
        parent: Option<&TraceContext>,
    ) -> DeliveryAck {
        let StreamQuery {
            metadata,
            payload,
            sql_query,
            query_params,
        } = query;
        let metadata = &*metadata;
        let sql_query = sql_query.as_str();
        let query_params = query_params.as_slice();
        if sql_query.trim().is_empty() {
            return failed_ack(
                metadata.batch_id,
                AckStatus::Permanent,
                400,
                None,
                "empty_sql_query",
            );
        }
        let mut byte_permit = byte_permit;
        if byte_permit.is_none() {
            match self.acquire_bytes(payload.len(), &cancel).await {
                Ok(permit) => byte_permit = permit,
                Err(_) => {
                    if cancel.is_cancelled() {
                        self.spawn_kill_query(query_id.to_owned());
                        return failed_ack(
                            metadata.batch_id,
                            AckStatus::Cancelled,
                            499,
                            None,
                            "cancelled while waiting for byte budget",
                        );
                    }
                    return failed_ack(
                        metadata.batch_id,
                        AckStatus::Retryable,
                        503,
                        None,
                        "byte budget exhausted",
                    );
                }
            }
        }
        let _bytes_permit = byte_permit;
        let _permit = tokio::select! {
            _ = cancel.cancelled() => {
                self.spawn_kill_query(query_id.to_owned());
                return failed_ack(metadata.batch_id, AckStatus::Cancelled, 499, None, "cancelled while waiting for concurrency slot");
            }
            res = self.acquire_permit(None) => match res {
                Ok(permit) => permit,
                Err(_) => return failed_ack(metadata.batch_id, AckStatus::Cancelled, 499, None, "cancelled"),
            }
        };

        // Имя спана `rouse.ch_insert_attempt` сохранено для совместимости с otel-дашбордами
        // и e2e-тестами; SQL не парсится, поэтому `db.operation.name` не выставляется.
        let attempt_span = otel_span!(OtelSpanKind::Client, "rouse.ch_insert_attempt", parent);
        attempt_span.set_str("db.system", "clickhouse");
        attempt_span.set_str("rouse.target", "edge");
        if attempt_span.is_active() {
            attempt_span.set_string("ch.query_id", query_id.to_owned());
        }

        let mut headers = HeaderMap::new();
        if let Some(auth) = &self.insert_auth {
            headers.insert(AUTHORIZATION, auth.clone());
        }
        let content_encoding = match metadata.compression {
            Compression::None => None,
            Compression::Zstd { .. } => Some("zstd"),
            Compression::Lz4 => Some("lz4"),
        };
        if let Some(enc) = content_encoding {
            headers.insert(CONTENT_ENCODING, HeaderValue::from_static(enc));
        }
        #[cfg(feature = "otel")]
        if let Some(ctx) = attempt_span.context() {
            rouse_telemetry::otel::inject_into_headers(&mut headers, &ctx);
        }
        let log_comment = sampled_context(&attempt_span).map(|ctx| correlation_tokens(&ctx));
        let query_params_merged =
            build_stream_url_params(sql_query, query_params, query_id, log_comment.as_deref());

        let send_fut = self
            .client
            .post(format!("{}/", self.base_url))
            .headers(headers)
            .query(&query_params_merged)
            .body(payload)
            .send();

        // Вход в span через `.instrument` привязан к `poll` future: перенос задачи между
        // worker-потоками не оставляет `ContextGuard` в TLS исходного потока.
        attempt_span
            .instrument(async {
                let response = tokio::select! {
                    _ = cancel.cancelled() => {
                        self.spawn_kill_query(query_id.to_owned());
                        return failed_ack(metadata.batch_id, AckStatus::Cancelled, 499, None, "cancelled by downstream");
                    }
                    res = send_fut => match res {
                        Ok(resp) => resp,
                        Err(err) => {
                            attempt_span.set_error("transport");
                            self.telemetry.inc_upstream_error(
                                UpstreamOperation::Insert,
                                UpstreamErrorClass::from_reqwest(&err),
                            );
                            return failed_ack(
                                metadata.batch_id,
                                AckStatus::Retryable,
                                502,
                                None,
                                &format!("upstream transport error: {err}"),
                            );
                        }
                    }
                };

                let status = response.status();
                attempt_span.set_u64("http.response.status_code", u64::from(status.as_u16()));
                let summary = response
                    .headers()
                    .get("x-clickhouse-summary")
                    .and_then(|v| v.to_str().ok())
                    .and_then(|raw| serde_json::from_str::<ClickHouseSummary>(raw).ok());
                let exception_code = response
                    .headers()
                    .get("x-clickhouse-exception-code")
                    .and_then(|v| v.to_str().ok())
                    .and_then(|raw| raw.trim().parse::<u32>().ok());

                if status.is_success() {
                    let mut ack = DeliveryAck::delivered(
                        metadata.batch_id,
                        summary
                            .as_ref()
                            .map_or(metadata.row_count, |s| s.written_rows),
                    );
                    ack.http_status = Some(status.as_u16());
                    ack.message =
                        summary.map_or_else(String::new, |s| format!("elapsed_ns={}", s.elapsed_ns));
                    return ack;
                }

                if let Some(class) = UpstreamErrorClass::from_http_status(status.as_u16()) {
                    attempt_span.set_error(class.as_str());
                    self.telemetry
                        .inc_upstream_error(UpstreamOperation::Insert, class);
                }
                let body_text = read_bounded_body(response, self.max_error_body_bytes).await;
                let code = exception_code.or_else(|| parse_code_from_message(&body_text));
                let message = sanitize_error_body(&body_text, self.max_error_body_bytes);
                classify_ack(metadata.batch_id, status.as_u16(), code, message)
            })
            .await
    }

    /// Резервирует байты в общем буферном бюджете без блокировки (квантование минимально).
    pub fn try_reserve_bytes(&self, bytes: usize) -> Result<OwnedSemaphorePermit, UpstreamError> {
        if bytes == 0 {
            return self
                .bytes_budget
                .clone()
                .try_acquire_many_owned(0)
                .map_err(|_| UpstreamError::Overloaded);
        }
        let units = u32::try_from(bytes).map_err(|_| UpstreamError::Overloaded)?;
        self.bytes_budget
            .clone()
            .try_acquire_many_owned(units)
            .map_err(|_| UpstreamError::Overloaded)
    }

    pub(crate) async fn reserve_bytes(
        &self,
        bytes: usize,
    ) -> Result<OwnedSemaphorePermit, UpstreamError> {
        if bytes == 0 {
            return Ok(self
                .bytes_budget
                .clone()
                .acquire_many_owned(0)
                .await
                .expect("0 пермитов доступны"));
        }
        let units = u32::try_from(bytes).map_err(|_| UpstreamError::Overloaded)?;
        self.bytes_budget
            .clone()
            .acquire_many_owned(units)
            .await
            .map_err(|_| UpstreamError::Overloaded)
    }

    /// Резервирует глобальный байтовый бюджет с возможностью отмены ожидания.
    pub(crate) async fn acquire_bytes(
        &self,
        bytes: usize,
        cancel: &CancellationToken,
    ) -> Result<Option<OwnedSemaphorePermit>, UpstreamError> {
        tokio::select! {
            _ = cancel.cancelled() => Err(UpstreamError::Overloaded),
            res = self.reserve_bytes(bytes) => res.map(Some),
        }
    }

    /// Отправляет `KILL QUERY WHERE query_id = '<query_id>' ASYNC` на upstream.
    ///
    /// Использует отдельный клиент без основного семафора: команда отмены обязана проходить
    /// даже когда все рабочие слоты заняты зависшими запросами. Гонка «запрос уже завершился» —
    /// нормальный исход, ошибки только логируются на уровне debug.
    pub async fn kill_query(&self, query_id: &str) {
        if !self.kill_query_on_cancel {
            return;
        }
        if query_id.is_empty() || query_id.len() > 256 {
            return;
        }
        let escaped: String = query_id
            .chars()
            .filter(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_'))
            .collect();
        if escaped.is_empty() {
            return;
        }
        self.telemetry.inc_kill_query_request();
        let sql = format!("KILL QUERY WHERE query_id = '{escaped}' ASYNC");
        let mut headers = HeaderMap::new();
        if let Some(auth) = &self.kill_auth {
            headers.insert(AUTHORIZATION, auth.clone());
        }
        let res = self
            .kill_client
            .post(format!("{}/", self.base_url))
            .headers(headers)
            .query(&[("query", sql.as_str())])
            .send()
            .await;
        match res {
            Ok(resp) => {
                if let Some(class) = UpstreamErrorClass::from_http_status(resp.status().as_u16()) {
                    self.telemetry
                        .inc_upstream_error(UpstreamOperation::KillQuery, class);
                }
                debug!(%query_id, status = %resp.status(), "KILL QUERY отправлен");
            }
            Err(err) => {
                self.telemetry.inc_upstream_error(
                    UpstreamOperation::KillQuery,
                    UpstreamErrorClass::from_reqwest(&err),
                );
                debug!(%query_id, error = %err, "не удалось отправить KILL QUERY");
            }
        }
    }

    /// Запускает [`Self::kill_query`] в фоновой задаче (безопасно вызывать из `Drop`).
    pub fn spawn_kill_query(&self, query_id: String) {
        if !self.kill_query_on_cancel {
            return;
        }
        if query_id.is_empty() || query_id.len() > 256 {
            return;
        }
        let escaped: String = query_id
            .chars()
            .filter(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_'))
            .collect();
        if escaped.is_empty() {
            return;
        }
        self.telemetry.inc_kill_query_request();
        let client = self.kill_client.clone();
        let base_url = self.base_url.clone();
        let auth = self.kill_auth.clone();
        let telemetry = self.telemetry.clone();
        tokio::spawn(async move {
            let sql = format!("KILL QUERY WHERE query_id = '{escaped}' ASYNC");
            let mut req = client.post(format!("{base_url}/")).query(&[("query", sql)]);
            if let Some(auth) = auth {
                req = req.header(AUTHORIZATION, auth);
            }
            match req.send().await {
                Ok(resp) => {
                    if let Some(class) =
                        UpstreamErrorClass::from_http_status(resp.status().as_u16())
                    {
                        telemetry.inc_upstream_error(UpstreamOperation::KillQuery, class);
                    }
                }
                Err(err) => telemetry.inc_upstream_error(
                    UpstreamOperation::KillQuery,
                    UpstreamErrorClass::from_reqwest(&err),
                ),
            }
        });
    }
}

/// Собирает URL-параметры POST в ClickHouse из SQL и дополнительных параметров кадра.
///
/// Системные ключи из кадра отбрасываются (а `log_comment` выставляется attempt-спаном Edge),
/// поэтому они всегда в единственном экземпляре и не могут перебить `query_id`/`query` Edge.
fn build_stream_url_params(
    sql_query: &str,
    extra: &[(String, String)],
    query_id: &str,
    log_comment: Option<&str>,
) -> Vec<(String, String)> {
    let mut out: Vec<(String, String)> = extra
        .iter()
        .filter(|(key, _)| {
            !matches!(
                key.as_str(),
                "query" | "wait_end_of_query" | "async_insert" | "query_id" | "log_comment"
            )
        })
        .cloned()
        .collect();
    out.push(("query".to_owned(), sql_query.to_owned()));
    out.push(("wait_end_of_query".to_owned(), "1".to_owned()));
    out.push(("async_insert".to_owned(), "0".to_owned()));
    out.push(("query_id".to_owned(), query_id.to_owned()));
    if let Some(comment) = log_comment {
        out.push(("log_comment".to_owned(), comment.to_owned()));
    }
    out
}

fn named_auth(username: Option<&str>, password: &str) -> Option<HeaderValue> {
    let user = username.map(str::trim).filter(|u| !u.is_empty())?;
    basic_auth(user, password)
}

fn basic_auth(user: &str, password: &str) -> Option<HeaderValue> {
    use base64::Engine;
    let token = base64::engine::general_purpose::STANDARD.encode(format!("{user}:{password}"));
    HeaderValue::from_str(&format!("Basic {token}")).ok()
}

fn failed_ack(
    batch_id: rouse_core::BatchId,
    status: AckStatus,
    http_status: u16,
    clickhouse_code: Option<u32>,
    message: &str,
) -> DeliveryAck {
    DeliveryAck {
        batch_id,
        status,
        rows_written: 0,
        http_status: Some(http_status),
        clickhouse_code,
        message: message.chars().take(512).collect(),
    }
}

fn classify_ack(
    batch_id: rouse_core::BatchId,
    http_status: u16,
    code: Option<u32>,
    message: String,
) -> DeliveryAck {
    if code == Some(159) {
        return failed_ack(batch_id, AckStatus::Retryable, http_status, code, &message);
    }
    let permanent_code = matches!(
        code,
        Some(
            6 | 16
                | 20
                | 21
                | 26
                | 27
                | 32
                | 33
                | 36
                | 50
                | 53
                | 55
                | 60
                | 62
                | 70
                | 73
                | 81
                | 82
                | 100
                | 107
                | 117
                | 242
        )
    );
    let backpressure_code = matches!(code, Some(202 | 203 | 241 | 252));
    let backpressure_msg = message.contains("Too many simultaneous queries")
        || message.contains("Memory limit exceeded")
        || message.contains("Too many parts");

    let status = if backpressure_code || backpressure_msg || http_status == 429 {
        AckStatus::Retryable
    } else if permanent_code || (400..500).contains(&http_status) {
        AckStatus::Permanent
    } else {
        AckStatus::Retryable
    };
    failed_ack(batch_id, status, http_status, code, &message)
}

async fn read_bounded_body(response: reqwest::Response, max_bytes: usize) -> String {
    let limit = max_bytes.min(64 * 1024);
    let mut stream = response.bytes_stream();
    let mut buf = BytesMut::new();
    while let Some(chunk) = stream.next().await {
        match chunk {
            Ok(bytes) => {
                let remaining = limit.saturating_sub(buf.len());
                if remaining == 0 {
                    break;
                }
                buf.extend_from_slice(&bytes[..bytes.len().min(remaining)]);
            }
            Err(_) => break,
        }
    }
    String::from_utf8_lossy(&buf).into_owned()
}

fn sanitize_error_body(raw: &str, max_bytes: usize) -> String {
    raw.chars()
        .filter(|ch| !ch.is_control() || matches!(ch, '\n' | '\t'))
        .take(max_bytes)
        .collect::<String>()
        .trim()
        .to_owned()
}

fn parse_code_from_message(message: &str) -> Option<u32> {
    let start = message.find("Code:")?;
    let rest = message[start + 5..].trim_start();
    let digits: usize = rest
        .find(|ch: char| !ch.is_ascii_digit())
        .unwrap_or(rest.len());
    if digits == 0 {
        return None;
    }
    rest[..digits].parse().ok()
}

#[cfg(test)]
mod tests {
    use super::*;
    use rouse_core::{BatchId, BundleHash, Generation, PayloadFormat, RouteTarget, SchemaId};

    fn meta() -> BatchMetadata {
        BatchMetadata {
            batch_id: BatchId::new(),
            bundle_hash: BundleHash::ZERO,
            schema_id: SchemaId(1),
            schema_generation: Generation::INITIAL,
            route_generation: Generation::INITIAL,
            stream: "db.events".into(),
            target: RouteTarget::DefaultPool,
            format: PayloadFormat::Native,
            compression: Compression::None,
            row_count: 1,
            uncompressed_bytes: 16,
            created_at_unix_ms: 1,
            pinned_route: None,
        }
    }

    #[test]
    fn url_params_merge_keeps_system_keys_and_extra_params() {
        let sql = "INSERT INTO `db`.`events` (`b`,`a`) SETTINGS insert_deduplication_token = 'x' FORMAT Values";
        let extra = vec![
            ("log_comment".to_owned(), "agent-comment".to_owned()),
            ("query_id".to_owned(), "evil-override".to_owned()),
            ("query".to_owned(), "DROP TABLE db.events".to_owned()),
            ("async_insert".to_owned(), "1".to_owned()),
            ("wait_end_of_query".to_owned(), "0".to_owned()),
            (
                "max_partitions_per_insert_block".to_owned(),
                "500".to_owned(),
            ),
        ];
        let params = build_stream_url_params(sql, &extra, "rouse-edge-q1", None);
        assert_eq!(
            params.iter().filter(|(k, _)| k == "query").count(),
            1,
            "ровно один query"
        );
        assert_eq!(params.iter().filter(|(k, _)| k == "query_id").count(), 1);
        assert_eq!(
            params
                .iter()
                .find(|(k, _)| k == "query_id")
                .map(|(_, v)| v.as_str()),
            Some("rouse-edge-q1")
        );
        assert_eq!(
            params
                .iter()
                .find(|(k, _)| k == "query")
                .map(|(_, v)| v.as_str()),
            Some(sql)
        );
        assert!(
            params
                .iter()
                .any(|(k, v)| k == "max_partitions_per_insert_block" && v == "500")
        );
        assert!(!params.iter().any(|(k, _)| k == "log_comment"));
        let sampled = build_stream_url_params(sql, &extra, "rouse-edge-q1", Some("edge-tokens"));
        assert_eq!(
            sampled.iter().filter(|(k, _)| k == "log_comment").count(),
            1
        );
        assert_eq!(
            sampled
                .iter()
                .find(|(k, _)| k == "log_comment")
                .map(|(_, v)| v.as_str()),
            Some("edge-tokens")
        );
    }

    #[test]
    fn error_classification_matches_agent_taxonomy() {
        let id = meta().batch_id;
        assert_eq!(
            classify_ack(id, 400, Some(60), "unknown".into()).status,
            AckStatus::Permanent
        );
        assert_eq!(
            classify_ack(id, 400, Some(16), "bad col".into()).status,
            AckStatus::Permanent
        );
        // 32 приходит с HTTP 500: важно доставить AckStatus::Permanent и сохранить числовой code,
        // иначе агент получит Backpressure без clickhouse_code и не распознает обрезанный батч.
        let ack32 = classify_ack(id, 500, Some(32), "Attempt to read after EOF".into());
        assert_eq!(ack32.status, AckStatus::Permanent);
        assert_eq!(ack32.clickhouse_code, Some(32));
        let ack26 = classify_ack(id, 400, Some(26), "JSON parse".into());
        assert_eq!(ack26.status, AckStatus::Permanent);
        assert_eq!(ack26.clickhouse_code, Some(26));
        assert_eq!(
            classify_ack(id, 503, Some(159), "timeout".into()).status,
            AckStatus::Retryable
        );
        assert_eq!(
            classify_ack(id, 500, Some(252), "parts".into()).status,
            AckStatus::Retryable
        );
        assert_eq!(
            classify_ack(id, 503, None, "down".into()).status,
            AckStatus::Retryable
        );
        assert_eq!(
            classify_ack(id, 429, None, "slow".into()).status,
            AckStatus::Retryable
        );
    }

    #[tokio::test]
    async fn semaphore_enforces_strict_concurrency_limit() {
        let mut cfg = EdgeConfig::default_with_upstream("http://127.0.0.1:8123");
        cfg.max_concurrent_requests = 2;
        cfg.max_buffer_bytes = 1024;
        let client = UpstreamClient::new(&cfg).unwrap();
        let p1 = client.try_acquire().await.unwrap();
        let p2 = client.try_acquire().await.unwrap();
        assert!(
            client
                .acquire_permit(Some(Duration::from_millis(5)))
                .await
                .is_err()
        );
        drop(p1);
        assert!(
            client
                .acquire_permit(Some(Duration::from_millis(50)))
                .await
                .is_ok()
        );
        drop(p2);
        assert!(client.try_reserve_bytes(2048).is_err());
        assert!(client.try_reserve_bytes(512).is_ok());
    }

    #[tokio::test]
    async fn acquire_bytes_wait_is_cancellable() {
        let mut cfg = EdgeConfig::default_with_upstream("http://127.0.0.1:8123");
        cfg.max_buffer_bytes = 1024;
        let client = UpstreamClient::new(&cfg).unwrap();
        let held = client.try_reserve_bytes(1024).unwrap();

        let cancel = CancellationToken::new();
        let waiter = {
            let client = Arc::clone(&client);
            let cancel = cancel.clone();
            tokio::spawn(async move { client.acquire_bytes(512, &cancel).await })
        };
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert!(
            !waiter.is_finished(),
            "ожидание бюджета должно блокироваться"
        );
        cancel.cancel();
        let res = tokio::time::timeout(Duration::from_millis(200), waiter)
            .await
            .expect("отмена ожидания байтового бюджета должна быть мгновенной")
            .unwrap();
        assert!(res.is_err());

        drop(held);
        let fresh = CancellationToken::new();
        assert!(client.acquire_bytes(512, &fresh).await.unwrap().is_some());
    }

    #[tokio::test]
    async fn cancelled_waiters_return_concurrency_queue_and_bytes_permits() {
        let mut cfg = EdgeConfig::default_with_upstream("http://127.0.0.1:8123");
        cfg.max_concurrent_requests = 2;
        cfg.max_queued_requests = 3;
        cfg.max_buffer_bytes = 4096;
        let client = UpstreamClient::new(&cfg).unwrap();
        let held_a = client.try_acquire_now().unwrap();
        let held_b = client.try_acquire_now().unwrap();
        assert!(client.try_acquire_now().is_err());
        let qa = client.try_acquire_queue_slot().unwrap();
        let qb = client.try_acquire_queue_slot().unwrap();
        let q1 = client.try_acquire_queue_slot().unwrap();
        assert!(client.try_acquire_queue_slot().is_err());

        let mut tasks = Vec::new();
        for _ in 0..10 {
            let c = Arc::clone(&client);
            tasks.push(tokio::spawn(async move { c.acquire_permit(None).await }));
        }
        for _ in 0..4 {
            tokio::task::yield_now().await;
        }
        assert!(tasks.iter().all(|t| !t.is_finished()));
        for t in &tasks {
            t.abort();
        }
        for t in tasks {
            let _ = t.await;
        }
        drop((held_a, held_b));

        // Все слоты параллелизма вернулись ровно в исходном количестве.
        let p1 = client.try_acquire_now().expect("слот 1 восстановлен");
        let p2 = client.try_acquire_now().expect("слот 2 восстановлен");
        assert!(client.try_acquire_now().is_err());
        drop((p1, p2));
        drop((qa, qb, q1));

        let mut q_held = Vec::new();
        for _ in 0..3 {
            q_held.push(client.try_acquire_queue_slot().unwrap());
        }
        assert!(client.try_acquire_queue_slot().is_err());
        drop(q_held);

        // Отмена future, ожидающего байтовый бюджет, не утекает байтами.
        let b_held = client.try_reserve_bytes(4096).unwrap();
        let waiter = {
            let c = Arc::clone(&client);
            tokio::spawn(async move { c.reserve_bytes(1024).await })
        };
        for _ in 0..4 {
            tokio::task::yield_now().await;
        }
        waiter.abort();
        let _ = waiter.await;
        drop(b_held);
        let full_bytes = client
            .try_reserve_bytes(4096)
            .expect("байтовый бюджет восстановлен полностью");
        drop(full_bytes);
    }
}
