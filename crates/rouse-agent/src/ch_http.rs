//! Прямая доставка батчей в ClickHouse по HTTP (`FORMAT Native` / `FORMAT RowBinary`).
//!
//! Использует `reqwest` с rustls, `wait_end_of_query=1`, стабильный `insert_deduplication_token`
//! из [`EgressBatch`] и новый `query_id` на каждую попытку. Классифицирует ошибки ClickHouse
//! в [`EgressError::Backpressure`], [`EgressError::Transient`] и [`EgressError::Permanent`].

use std::time::Duration;

use bytes::BytesMut;
use reqwest::header::{CONTENT_ENCODING, HeaderMap, HeaderValue};
use rouse_codec::clickhouse::compress_body;
use rouse_core::{Compression, DeliveryAck, PayloadFormat};
use serde::Deserialize;

use crate::egress::{Egress, EgressBatch, EgressError, EgressTarget, is_value_parse_failure};

/// Конфигурация HTTP-подключения к ClickHouse.
#[derive(Debug, Clone)]
pub struct ClickHouseHttpConfig {
    /// Базовый URL HTTP-интерфейса ClickHouse (например, `http://127.0.0.1:8123`).
    pub url: String,
    /// Имя пользователя.
    pub username: String,
    /// Пароль пользователя.
    pub password: String,
    /// Общий таймаут одной попытки запроса.
    pub request_timeout: Duration,
    /// Таймаут установления TCP/TLS-соединения.
    pub connect_timeout: Duration,
    /// Максимум одновременных запросов к узлу (размер пула keep-alive соединений).
    pub max_concurrency: usize,
    /// Максимум байт тела ошибки, читаемых в диагностическое сообщение.
    pub max_error_body_bytes: usize,
}

impl ClickHouseHttpConfig {
    /// Создаёт конфигурацию с безопасными значениями по умолчанию.
    pub fn new(
        url: impl Into<String>,
        username: impl Into<String>,
        password: impl Into<String>,
    ) -> Self {
        Self {
            url: url.into(),
            username: username.into(),
            password: password.into(),
            request_timeout: Duration::from_secs(60),
            connect_timeout: Duration::from_secs(5),
            max_concurrency: 32,
            max_error_body_bytes: 4096,
        }
    }
}

/// Сводка выполнения запроса из заголовка `X-ClickHouse-Summary`.
///
/// ClickHouse сериализует счётчики в этом заголовке как JSON-строки (`"written_rows":"2"`),
/// но при тестировании/проксировании возможны и JSON-числа — принимаем оба варианта.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
pub struct ClickHouseSummary {
    /// Число прочитанных строк.
    #[serde(default, deserialize_with = "deserialize_u64_flexible")]
    pub read_rows: u64,
    /// Прочитанные байты.
    #[serde(default, deserialize_with = "deserialize_u64_flexible")]
    pub read_bytes: u64,
    /// Число записанных строк.
    #[serde(default, deserialize_with = "deserialize_u64_flexible")]
    pub written_rows: u64,
    /// Записанные байты.
    #[serde(default, deserialize_with = "deserialize_u64_flexible")]
    pub written_bytes: u64,
    /// Общее время выполнения в наносекундах.
    #[serde(default, deserialize_with = "deserialize_u64_flexible")]
    pub elapsed_ns: u64,
}

fn deserialize_u64_flexible<'de, D>(deserializer: D) -> Result<u64, D::Error>
where
    D: serde::Deserializer<'de>,
{
    struct U64Visitor;

    impl<'de> serde::de::Visitor<'de> for U64Visitor {
        type Value = u64;

        fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("u64 или строка с u64")
        }

        fn visit_u64<E>(self, v: u64) -> Result<u64, E> {
            Ok(v)
        }

        fn visit_i64<E>(self, v: i64) -> Result<u64, E>
        where
            E: serde::de::Error,
        {
            u64::try_from(v).map_err(|_| E::custom("отрицательное значение"))
        }

        fn visit_str<E>(self, v: &str) -> Result<u64, E>
        where
            E: serde::de::Error,
        {
            v.trim().parse::<u64>().map_err(E::custom)
        }
    }

    deserializer.deserialize_any(U64Visitor)
}

/// Клиент прямой отправки батчей в ClickHouse HTTP.
pub struct ClickHouseHttpEgress {
    client: reqwest::Client,
    config: ClickHouseHttpConfig,
    limiter: tokio::sync::Semaphore,
}

impl std::fmt::Debug for ClickHouseHttpEgress {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ClickHouseHttpEgress")
            .field("url", &self.config.url)
            .field("username", &self.config.username)
            .field("max_concurrency", &self.config.max_concurrency)
            .finish_non_exhaustive()
    }
}

impl ClickHouseHttpEgress {
    /// Создаёт клиента с rustls и ограничением параллелизма.
    pub fn new(config: ClickHouseHttpConfig) -> Result<Self, EgressError> {
        if config.max_concurrency == 0 {
            return Err(EgressError::Config(
                "max_concurrency должен быть больше нуля".into(),
            ));
        }
        let mut headers = HeaderMap::new();
        let user_agent =
            HeaderValue::from_static(concat!("rouse-agent/", env!("CARGO_PKG_VERSION")));
        headers.insert(reqwest::header::USER_AGENT, user_agent);
        let client = reqwest::Client::builder()
            .default_headers(headers)
            .connect_timeout(config.connect_timeout)
            .timeout(config.request_timeout)
            .pool_max_idle_per_host(config.max_concurrency)
            .build()
            .map_err(|err| EgressError::Config(format!("reqwest client: {err}")))?;
        let limiter = tokio::sync::Semaphore::new(config.max_concurrency);
        Ok(Self {
            client,
            config,
            limiter,
        })
    }

    /// Возвращает базовый URL узла.
    pub fn url(&self) -> &str {
        &self.config.url
    }

    /// Лёгкий `GET /ping` к узлу ClickHouse: не берёт семафор `INSERT`, не меняет метрики доставки
    /// и ограничен коротким таймаутом (переопределяет общий `request_timeout` клиента).
    pub async fn ping(&self) -> bool {
        let Some(url) = ping_url(&self.config.url) else {
            return false;
        };
        let request = self
            .client
            .get(url)
            .basic_auth(&self.config.username, Some(&self.config.password))
            .timeout(PING_PROBE_TIMEOUT)
            .send();
        match tokio::time::timeout(PING_PROBE_TIMEOUT, request).await {
            Ok(Ok(response)) => response.status().is_success(),
            _ => false,
        }
    }

    async fn execute(
        &self,
        batch: &EgressBatch,
        attempt_ctx: Option<&rouse_core::TraceContext>,
    ) -> Result<DeliveryAck, EgressError> {
        #[cfg(not(feature = "otel"))]
        let _ = attempt_ctx;
        if batch.target != EgressTarget::DirectHttp {
            return Err(EgressError::Config(format!(
                "ожидался DirectHttp, получен {:?}",
                batch.target
            )));
        }
        // ClickHouse принимает insert_deduplication_token только в AST SETTINGS запроса INSERT,
        // URL-параметр с таким именем игнорируется сервером (проверено на CH 25.8).
        // Явный `insert_format` означает, что `payload` уже содержит готовые сырые байты формата.
        let (query, extra_params) = build_insert_query(batch, attempt_ctx)?;

        let (body, content_encoding) = match batch.metadata.compression {
            Compression::None => (batch.payload.clone(), None),
            compression => {
                let mut compressed = BytesMut::with_capacity(batch.payload.len() / 2 + 64);
                compress_body(&batch.payload, compression, &mut compressed).map_err(|err| {
                    EgressError::Config(format!("не удалось сжать тело запроса: {err}"))
                })?;
                let enc = match compression {
                    Compression::Zstd { .. } => "zstd",
                    Compression::Lz4 => "lz4",
                    Compression::None => unreachable!(),
                };
                (compressed.freeze(), Some(enc))
            }
        };

        let mut url_params: Vec<(&str, &str)> = vec![
            ("query", query.as_str()),
            ("wait_end_of_query", "1"),
            ("async_insert", "0"),
            ("query_id", batch.query_id.as_str()),
        ];
        for (k, v) in &extra_params {
            url_params.push((k.as_str(), v.as_str()));
        }
        let request = self
            .client
            .post(self.config.url.as_str())
            .basic_auth(&self.config.username, Some(&self.config.password))
            .query(&url_params);
        let response = request
            .headers({
                let mut headers = HeaderMap::new();
                if let Some(enc) = content_encoding {
                    headers.insert(CONTENT_ENCODING, HeaderValue::from_static(enc));
                }
                #[cfg(feature = "otel")]
                if let Some(ctx) = attempt_ctx {
                    rouse_telemetry::otel::inject_into_headers(&mut headers, ctx);
                }
                headers
            })
            .body(body)
            .send()
            .await
            .map_err(map_reqwest_error)?;

        let status = response.status();
        let summary = response
            .headers()
            .get("X-ClickHouse-Summary")
            .and_then(|v| v.to_str().ok())
            .and_then(|raw| serde_json::from_str::<ClickHouseSummary>(raw).ok());
        let exception_code = response
            .headers()
            .get("X-ClickHouse-Exception-Code")
            .and_then(|v| v.to_str().ok())
            .and_then(|raw| raw.trim().parse::<u32>().ok());

        if status.is_success() {
            let rows_written = summary
                .as_ref()
                .map_or(batch.metadata.row_count, |s| s.written_rows);
            let mut ack = DeliveryAck::delivered(batch.metadata.batch_id, rows_written);
            ack.message = summary
                .map(|s| format!("elapsed_ns={}", s.elapsed_ns))
                .unwrap_or_default();
            return Ok(ack);
        }

        let code = exception_code.or_else(|| extract_exception_code_from_url_hint(status.as_u16()));
        let body_text = read_bounded_body(response, self.config.max_error_body_bytes).await;
        let code = code.or_else(|| parse_code_from_message(&body_text));
        let message = sanitize_error_body(&body_text, self.config.max_error_body_bytes);
        Err(classify_clickhouse_error(status.as_u16(), code, message))
    }
}

/// Таймаут одного пробника `GET /ping` (не даёт зависнуть при «чёрной дыре» сети).
const PING_PROBE_TIMEOUT: Duration = Duration::from_millis(800);

/// Собирает URL `/ping` из базового URL egress: сбрасывает query/fragment исходного `INSERT`.
pub(crate) fn ping_url(base: &str) -> Option<reqwest::Url> {
    let mut url = reqwest::Url::parse(base).ok()?;
    url.set_path("/ping");
    url.set_query(None);
    url.set_fragment(None);
    Some(url)
}

impl Egress for ClickHouseHttpEgress {
    async fn send(&self, batch: EgressBatch) -> Result<DeliveryAck, EgressError> {
        let _permit = self
            .limiter
            .acquire()
            .await
            .map_err(|_| EgressError::Cancelled)?;
        #[cfg(feature = "otel")]
        let span = rouse_telemetry::otel_span!(
            rouse_telemetry::OtelSpanKind::Client,
            "rouse.ch_insert_attempt",
            batch.trace_context()
        );
        #[cfg(feature = "otel")]
        if span.is_active() {
            span.set_str("db.system", "clickhouse");
            span.set_str("db.operation.name", "INSERT");
            span.set_str("rouse.target", "direct_http");
            span.set_u64("rouse.attempt", u64::from(batch.attempt));
            span.set_str("ch.query_id", &batch.query_id);
            if let Some(pool) = batch.trace_pool() {
                span.set_str("rouse.pool", pool);
            }
        }
        #[cfg(feature = "otel")]
        let attempt_ctx = span.context();
        #[cfg(not(feature = "otel"))]
        let attempt_ctx: Option<rouse_core::TraceContext> = None;

        let result = self.execute(&batch, attempt_ctx.as_ref()).await;
        #[cfg(feature = "otel")]
        if let Err(err) = &result {
            span.set_error(err.error_type());
        }
        result
    }

    async fn probe_health(&self) -> bool {
        self.ping().await
    }
}

/// Форматирует `rouse_trace=<32 lowercase hex>;rouse_span=<16 lowercase hex>`.
#[cfg(feature = "otel")]
fn format_trace_log_comment(ctx: &rouse_core::TraceContext) -> String {
    use std::fmt::Write;

    let mut out = String::with_capacity(72);
    let _ = write!(
        out,
        "rouse_trace={:032x};rouse_span={:016x}",
        u128::from_be_bytes(ctx.trace_id()),
        u64::from_be_bytes(ctx.span_id())
    );
    out
}

fn map_reqwest_error(err: reqwest::Error) -> EgressError {
    if err.is_timeout() || err.is_connect() || err.is_request() {
        EgressError::Transient(format!("http: {err}"))
    } else if err.is_body() || err.is_decode() {
        EgressError::Transient(format!("http body: {err}"))
    } else {
        EgressError::Transient(format!("http: {err}"))
    }
}

fn format_table_name(stream: &str) -> Result<String, EgressError> {
    let base = stream.rsplit_once('@').map_or(stream, |(base, _)| base);
    let parts: Vec<&str> = base.split('.').collect();
    if parts.is_empty() || parts.len() > 2 || parts.iter().any(|p| p.is_empty()) {
        return Err(EgressError::Config(format!(
            "некорректное имя потока {stream:?}; ожидалось db.table или table"
        )));
    }
    if base.contains([';', '-', '/', '*', '\0']) || base.contains("--") {
        return Err(EgressError::Config(format!(
            "недопустимые символы в имени потока {stream:?}"
        )));
    }
    let quoted: Vec<String> = parts
        .iter()
        .map(|part| format!("`{}`", part.replace('`', "``")))
        .collect();
    Ok(quoted.join("."))
}

/// Форматирует явный список колонок ClickHouse в бэктиках (`` ` `` внутри имени удваивается).
/// Имена передаются как единые идентификаторы без разбиения по `.`; запятая, `\0`, пустое имя
/// и пробелы по краям отклоняются. Двойные кавычки не используются: в ClickHouse `"..."` — строка.
pub(crate) fn format_column_list(columns: &[String]) -> Result<String, EgressError> {
    if columns.is_empty() {
        return Err(EgressError::Config(
            "список колонок INSERT не должен быть пустым".into(),
        ));
    }
    crate::ingress::validate_column_names(columns).map_err(EgressError::Config)?;
    let mut out = String::with_capacity(columns.len() * 8);
    for (idx, col) in columns.iter().enumerate() {
        if idx > 0 {
            out.push(',');
        }
        out.push('`');
        out.push_str(&col.replace('`', "``"));
        out.push('`');
    }
    Ok(out)
}

/// Имя URL query-параметра ClickHouse (не SQL `SETTINGS`) для интерпретации выражений в `FORMAT Values`.
pub(crate) const INPUT_FORMAT_VALUES_INTERPRET_PARAM: &str =
    "input_format_values_interpret_expressions";

/// Общий билдер SQL `INSERT` и дополнительных URL-параметров для прямого HTTP и стрима Edge.
///
/// Возвращает `(sql_query, query_params)`, где `query_params` не содержит системных ключей
/// (`query`, `wait_end_of_query`, `async_insert`, `query_id`): их выставляет HTTP-клиент/Edge.
/// `log_comment` включается только для sampled-контекста попытки (с фичей `otel`).
pub(crate) fn build_insert_query(
    batch: &EgressBatch,
    attempt_ctx: Option<&rouse_core::TraceContext>,
) -> Result<(String, Vec<(String, String)>), EgressError> {
    let format = match batch.insert_format {
        Some(format) => format.sql_name(),
        None => match batch.metadata.format {
            PayloadFormat::Native => "Native",
            PayloadFormat::RowBinary => "RowBinary",
            PayloadFormat::JsonEachRow => "JSONEachRow",
            PayloadFormat::ArrowIpc => {
                return Err(EgressError::Config(
                    "ArrowIpc должен быть закодирован в Native/RowBinary до вызова Egress".into(),
                ));
            }
            other => {
                return Err(EgressError::Config(format!(
                    "неподдерживаемый формат payload {other:?}"
                )));
            }
        },
    };
    let query = insert_sql(
        &batch.metadata.stream,
        &batch.dedup_token,
        format,
        batch.columns.as_deref(),
        batch.pin_single_insert_block,
    )?;
    #[cfg_attr(not(feature = "otel"), allow(unused_mut))]
    let mut params = Vec::with_capacity(2);
    #[cfg(feature = "otel")]
    if let Some(ctx) = attempt_ctx
        && ctx.is_sampled()
    {
        params.push(("log_comment".to_owned(), format_trace_log_comment(ctx)));
    }
    #[cfg(not(feature = "otel"))]
    let _ = attempt_ctx;
    if format == "Values" {
        // ClickHouse применяет эту настройку только из URL HTTP-запроса (в SQL SETTINGS игнорируется).
        // На не-Values итоговые форматы параметр не добавляем, дублей ключа быть не должно.
        params.retain(|(k, _)| k != INPUT_FORMAT_VALUES_INTERPRET_PARAM);
        let value = if batch.values_interpret_expressions {
            "1"
        } else {
            "0"
        };
        params.push((
            INPUT_FORMAT_VALUES_INTERPRET_PARAM.to_owned(),
            value.to_owned(),
        ));
    }
    Ok((query, params))
}

fn insert_sql(
    stream: &str,
    dedup_token: &str,
    format: &str,
    columns: Option<&[String]>,
    pin_single_block: bool,
) -> Result<String, EgressError> {
    let table = format_table_name(stream)?;
    let escaped_token = dedup_token.replace('\\', "\\\\").replace('\'', "\\'");
    // Склейка sink в один блок: лимит max_partitions_per_insert_block проверяется на единственном
    // блоке до коммита любых part'ов (иначе MergeTree INSERT коммитит ранние блоки до ошибки 252).
    // `use_strict_insert_block_limits` не передаём: на CH 25.8 настройки нет (Code 115), а дефолт 0
    // на CH 26.x и без того не требует достижения гигантского min_insert_block_size для финального блока.
    let pin = if pin_single_block {
        ", min_insert_block_size_rows = 1000000000, min_insert_block_size_bytes = 1099511627776"
    } else {
        ""
    };
    match columns {
        Some(cols) if !cols.is_empty() => {
            let col_list = format_column_list(cols)?;
            Ok(format!(
                "INSERT INTO {table} ({col_list}) SETTINGS insert_deduplication_token = '{escaped_token}'{pin} FORMAT {format}"
            ))
        }
        _ => Ok(format!(
            "INSERT INTO {table} SETTINGS insert_deduplication_token = '{escaped_token}'{pin} FORMAT {format}"
        )),
    }
}

async fn read_bounded_body(response: reqwest::Response, max_bytes: usize) -> String {
    use futures_util::StreamExt;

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
    let truncated: String = raw
        .chars()
        .filter(|ch| !ch.is_control() || matches!(ch, '\n' | '\t'))
        .take(max_bytes)
        .collect();
    truncated.trim().to_owned()
}

fn extract_exception_code_from_url_hint(_status: u16) -> Option<u32> {
    None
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

/// Классифицирует ошибку ClickHouse по HTTP-статусу и коду исключения.
///
/// Известный код исключения имеет приоритет над HTTP-статусом и текстом тела:
/// 159 (`TIMEOUT_EXCEEDED`) и 242 (`TABLE_IS_READ_ONLY`) — повторяемые (`Transient`, без DLQ),
/// 60 (`UNKNOWN_TABLE`) сохраняет числовой код в `Permanent` (выброс/ретрай решает флаг `delivery`),
/// а `Max query size exceeded` (даже при
/// коде 62) — тоже повторяемая. Коды разбора данных (`6, 26, 27, 32, 33, 62` без `Max query size`)
/// возвращаются как `Permanent` с заполненным `code`, чтобы `delivery` отличил их предикатом
/// `is_value_parse_failure` (в т.ч. `32`/`33` на HTTP 500) и дробил окном/выбрасывал мусор.
/// 252 (`TOO_MANY_PARTS`) — backpressure.
pub fn classify_clickhouse_error(
    http_status: u16,
    code: Option<u32>,
    message: String,
) -> EgressError {
    if message.contains("Max query size exceeded") {
        return EgressError::Transient(format!(
            "CH max query size http={http_status} code={code:?}: {message}"
        ));
    }
    if code == Some(159) {
        return EgressError::Transient(format!(
            "CH timeout http={http_status} code=159: {message}"
        ));
    }
    if is_value_parse_failure(code, &message) {
        return EgressError::Permanent {
            http_status: Some(http_status),
            code,
            message,
        };
    }
    if code == Some(60) {
        // Сохраняем числовой code 60 в Permanent: `delivery` по флагу drop_missing_table выберет
        // выброс в «/dev/null» либо отложенный ретрай (через is_deferred_retry_ch_error).
        return EgressError::Permanent {
            http_status: Some(http_status),
            code,
            message,
        };
    }
    if code == Some(242) {
        return EgressError::Transient(format!(
            "CH retryable code={code:?} http={http_status}: {message}"
        ));
    }
    let permanent_code = matches!(
        code,
        Some(16 | 20 | 21 | 36 | 50 | 53 | 55 | 70 | 73 | 81 | 82 | 100 | 107 | 117)
    );
    let backpressure_code = matches!(code, Some(202 | 203 | 241 | 252));
    let backpressure_msg = message.contains("Too many simultaneous queries")
        || message.contains("Memory limit exceeded")
        || message.contains("Too many parts");

    // Code 252 бывает двух принципиально разных видов:
    // - `Too many partitions for single INSERT block` — детерминированный отказ блока (>100 партиций),
    //   CH не записал ни одного part'а; оставляем Backpressure, а разрез по строкам/кадрам решает
    //   `delivery` по предикату `is_too_many_partitions_block`;
    // - `Too many parts (...)` — временная нагрузка на мержи, обычный Backpressure с отложенным
    //   экспоненциальным повтором в `delivery` (без разреза по строкам и без DLQ).
    if backpressure_code || backpressure_msg {
        return EgressError::Backpressure {
            retry_after: Duration::from_millis(250),
            reason: format!("CH http={http_status} code={code:?}: {message}"),
        };
    }
    if permanent_code {
        return EgressError::Permanent {
            http_status: Some(http_status),
            code,
            message,
        };
    }
    if http_status == 429 {
        return EgressError::Backpressure {
            retry_after: Duration::from_millis(250),
            reason: format!("CH http={http_status} code={code:?}: {message}"),
        };
    }
    if (400..500).contains(&http_status) {
        return EgressError::Permanent {
            http_status: Some(http_status),
            code,
            message,
        };
    }
    EgressError::Transient(format!("CH http={http_status} code={code:?}: {message}"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;
    use rouse_core::{BatchId, BundleHash, Compression, Generation, RouteTarget, SchemaId};

    fn meta(format: PayloadFormat, compression: Compression) -> rouse_core::BatchMetadata {
        rouse_core::BatchMetadata {
            batch_id: BatchId::new(),
            bundle_hash: BundleHash::ZERO,
            schema_id: SchemaId(1),
            schema_generation: Generation::INITIAL,
            route_generation: Generation::INITIAL,
            stream: "db.events".to_owned(),
            target: RouteTarget::DefaultPool,
            format,
            compression,
            row_count: 2,
            uncompressed_bytes: 16,
            created_at_unix_ms: 1,
            pinned_route: None,
        }
    }

    #[test]
    fn ping_url_replaces_path_and_drops_query() {
        assert_eq!(
            ping_url("http://127.0.0.1:8123").unwrap().as_str(),
            "http://127.0.0.1:8123/ping"
        );
        assert_eq!(
            ping_url("http://ch.local:8123/base?a=1").unwrap().as_str(),
            "http://ch.local:8123/ping"
        );
        assert!(ping_url("not a url").is_none());
    }

    #[tokio::test]
    async fn ping_checks_endpoint_with_short_timeout_without_insert_metrics() {
        use std::sync::Arc;
        use std::sync::atomic::{AtomicBool, Ordering};
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let ok = Arc::new(AtomicBool::new(true));
        let server_ok = Arc::clone(&ok);
        let server = tokio::spawn(async move {
            loop {
                let Ok((mut stream, _)) = listener.accept().await else {
                    break;
                };
                let conn_ok = Arc::clone(&server_ok);
                tokio::spawn(async move {
                    let mut buf = [0u8; 4096];
                    while let Ok(n) = stream.read(&mut buf).await {
                        if n == 0 {
                            break;
                        }
                        let req = String::from_utf8_lossy(&buf[..n]).into_owned();
                        assert!(
                            req.starts_with("GET /ping HTTP/1.1"),
                            "не /ping запрос: {req}"
                        );
                        let (status, body) = if conn_ok.load(Ordering::Relaxed) {
                            ("200 OK", "Ok.")
                        } else {
                            ("503 Service Unavailable", "no")
                        };
                        let resp = format!(
                            "HTTP/1.1 {status}\r\nContent-Length: {}\r\n\r\n{body}",
                            body.len()
                        );
                        if stream.write_all(resp.as_bytes()).await.is_err() {
                            break;
                        }
                    }
                });
            }
        });
        let egress = ClickHouseHttpEgress::new(ClickHouseHttpConfig::new(
            format!("http://{addr}/custom?x=1"),
            "default",
            "",
        ))
        .unwrap();
        assert!(egress.ping().await);
        assert!(egress.ping().await);
        ok.store(false, Ordering::Relaxed);
        assert!(!egress.ping().await);
        server.abort();

        let closed_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let closed_addr = closed_listener.local_addr().unwrap();
        drop(closed_listener);
        let closed_egress = ClickHouseHttpEgress::new(ClickHouseHttpConfig::new(
            format!("http://{closed_addr}"),
            "default",
            "",
        ))
        .unwrap();
        assert!(!closed_egress.ping().await);
    }

    #[test]
    fn table_name_is_quoted_and_validated() {
        assert_eq!(format_table_name("db.events").unwrap(), "`db`.`events`");
        assert_eq!(format_table_name("events@2").unwrap(), "`events`");
        assert!(format_table_name("db.t; DROP TABLE x").is_err());
        assert!(format_table_name("db.").is_err());
        assert!(format_table_name("a.b.c").is_err());
    }

    #[test]
    fn column_list_and_insert_sql_are_backtick_safe() {
        let cols = vec!["A".to_owned(), "C".to_owned(), "V".to_owned()];
        assert_eq!(format_column_list(&cols).unwrap(), "`A`,`C`,`V`");
        assert_eq!(
            format_column_list(&["a`b".to_owned(), "db.col".to_owned()]).unwrap(),
            "`a``b`,`db.col`"
        );
        for bad in [
            vec![],
            vec!["".to_owned()],
            vec![" a".to_owned()],
            vec!["a ".to_owned()],
            vec!["a\0b".to_owned()],
            vec!["a,b".to_owned()],
        ] {
            assert!(format_column_list(&bad).is_err(), "ожидался отказ: {bad:?}");
        }

        let legacy = insert_sql("db.events", "abcd", "Native", None, false).unwrap();
        assert_eq!(
            legacy,
            "INSERT INTO `db`.`events` SETTINGS insert_deduplication_token = 'abcd' FORMAT Native"
        );
        let with_cols = insert_sql("db.events", "abcd", "RowBinary", Some(&cols), false).unwrap();
        assert_eq!(
            with_cols,
            "INSERT INTO `db`.`events` (`A`,`C`,`V`) SETTINGS insert_deduplication_token = 'abcd' FORMAT RowBinary"
        );

        let pin = ", min_insert_block_size_rows = 1000000000, min_insert_block_size_bytes = 1099511627776";
        let pinned_cols = insert_sql("db.events", "ab'c\\d", "Values", Some(&cols), true).unwrap();
        assert_eq!(
            pinned_cols,
            format!(
                "INSERT INTO `db`.`events` (`A`,`C`,`V`) SETTINGS insert_deduplication_token = 'ab\\'c\\\\d'{pin} FORMAT Values"
            )
        );
        let pinned_no_cols = insert_sql("db.events", "abcd", "Native", None, true).unwrap();
        assert_eq!(
            pinned_no_cols,
            format!(
                "INSERT INTO `db`.`events` SETTINGS insert_deduplication_token = 'abcd'{pin} FORMAT Native"
            )
        );

        let inject = vec!["a`); DROP TABLE x--".to_owned()];
        let sql = insert_sql("db.events", "abcd", "Native", Some(&inject), false).unwrap();
        assert_eq!(
            sql,
            "INSERT INTO `db`.`events` (`a``); DROP TABLE x--`) SETTINGS insert_deduplication_token = 'abcd' FORMAT Native"
        );
        // Внутри квотированного идентификатора нет неэкранированного закрывающего бэктика:
        // после имени колонки идёт ровно `)` от SQL-обёртки, а не закрытие `DROP TABLE`.
        assert!(sql.contains("(`a``); DROP TABLE x--`) SETTINGS"));
    }

    #[test]
    fn pinned_insert_sql_omits_strict_limits_setting_for_ch25_compat() {
        for pin_single_block in [true, false] {
            for cols in [None, Some(&["A".to_owned(), "B".to_owned()][..])] {
                let sql = insert_sql("db.events", "tok", "Native", cols, pin_single_block).unwrap();
                assert!(!sql.contains("use_strict_insert_block_limits"), "{sql}");
                if pin_single_block {
                    assert!(
                        sql.contains("min_insert_block_size_rows = 1000000000"),
                        "{sql}"
                    );
                    assert!(
                        sql.contains("min_insert_block_size_bytes = 1099511627776"),
                        "{sql}"
                    );
                } else {
                    assert!(!sql.contains("min_insert_block_size_rows"), "{sql}");
                    assert!(!sql.contains("min_insert_block_size_bytes"), "{sql}");
                }
            }
        }
    }

    #[test]
    fn clickhouse_error_taxonomy() {
        assert!(classify_clickhouse_error(429, Some(202), "too many".into()).is_retryable());
        assert!(matches!(
            classify_clickhouse_error(500, Some(241), "memory".into()),
            EgressError::Backpressure { .. }
        ));
        let e60 = classify_clickhouse_error(404, Some(60), "Code: 60. Unknown table".into());
        assert!(matches!(e60, EgressError::Permanent { code: Some(60), .. }));
        assert!(!e60.is_value_parse_failure());
        assert!(matches!(
            classify_clickhouse_error(400, Some(16), "no such column".into()),
            EgressError::Permanent { .. }
        ));
        assert!(matches!(
            classify_clickhouse_error(503, None, "unavailable".into()),
            EgressError::Transient(_)
        ));
        // 159 TIMEOUT_EXCEEDED — retryable независимо от HTTP-статуса и текста.
        for status in [400, 404, 429, 500, 503] {
            assert!(
                matches!(
                    classify_clickhouse_error(status, Some(159), "Timeout exceeded".into()),
                    EgressError::Transient(_)
                ),
                "код 159 при HTTP {status} должен быть Transient"
            );
        }
        // 242 TABLE_IS_READ_ONLY — retryable, не permanent и не DLQ.
        for status in [400, 500, 503, 429] {
            let err =
                classify_clickhouse_error(status, Some(242), "Table is in readonly mode".into());
            assert!(
                err.is_retryable(),
                "код 242 при HTTP {status} должен быть retryable"
            );
            assert!(
                matches!(err, EgressError::Transient(_)),
                "код 242 при HTTP {status} должен быть Transient"
            );
        }
        // 252 TOO_MANY_PARTS — backpressure.
        for status in [400, 500, 503] {
            assert!(
                matches!(
                    classify_clickhouse_error(
                        status,
                        Some(252),
                        "Code: 252. Too many parts".into()
                    ),
                    EgressError::Backpressure { .. }
                ),
                "код 252 при HTTP {status} должен быть Backpressure"
            );
        }
        let summary: ClickHouseSummary = serde_json::from_str(
            r#"{"read_rows":"0","read_bytes":"0","written_rows":"2","written_bytes":"16","result_rows":"0","result_bytes":"0","elapsed_ns":"123456789"}"#,
        )
        .unwrap();
        assert_eq!(summary.written_rows, 2);
        assert_eq!(summary.elapsed_ns, 123456789);
        let summary_num: ClickHouseSummary =
            serde_json::from_str(r#"{"written_rows":3,"elapsed_ns":42}"#).unwrap();
        assert_eq!(summary_num.written_rows, 3);
        assert_eq!(summary_num.elapsed_ns, 42);
        assert_eq!(
            parse_code_from_message("Code: 60. DB::Exception: x"),
            Some(60)
        );
    }

    #[test]
    fn code_252_partitions_distinguished_from_too_many_parts() {
        let partitions_msg = "Code: 252. DB::Exception: Too many partitions for single INSERT block (more than 100). The limit is controlled by 'max_partitions_per_insert_block' setting.".to_owned();
        let err = classify_clickhouse_error(400, Some(252), partitions_msg);
        assert!(err.is_too_many_partitions_block());
        assert!(
            err.is_retryable(),
            "транспортный класс остаётся Backpressure"
        );

        let parts_msg = "Code: 252. DB::Exception: Too many parts (301). Merges are processing significantly slower than inserts".to_owned();
        let err = classify_clickhouse_error(400, Some(252), parts_msg);
        assert!(!err.is_too_many_partitions_block());
        assert!(matches!(err, EgressError::Backpressure { .. }));

        for parts_text in [
            "Code: 252. DB::Exception: Too many parts (100006) in all partitions in total in table 'm_db.t_part252'",
            "Code: 252. DB::Exception: Too many parts: more than 300 active parts in partition",
            "Code: 252. DB::Exception: TOO_MANY_PARTS without details",
        ] {
            let err = classify_clickhouse_error(400, Some(252), parts_text.to_owned());
            assert!(matches!(err, EgressError::Backpressure { .. }));
            assert!(!err.is_too_many_partitions_block());
        }

        // Сообщение `Too many parts` внутри `backpressure_msg` не перехватывает partitions-вариант.
        let err = classify_clickhouse_error(
            500,
            Some(252),
            "Code: 252. DB::Exception: Too many partitions for single INSERT block".to_owned(),
        );
        assert!(err.is_too_many_partitions_block());
    }

    #[test]
    fn value_parse_and_max_query_size_classification() {
        // Max query size exceeded приходит с кодом 62 и HTTP 400 — повторяемая, не мусор.
        let mq = classify_clickhouse_error(
            400,
            Some(62),
            "Code: 62. DB::Exception: Max query size exceeded: 262144 bytes".into(),
        );
        assert!(mq.is_retryable());
        assert!(!mq.is_permanent());
        assert!(!mq.is_value_parse_failure());

        // 32 ATTEMPT_TO_READ_AFTER_EOF и 33 CANNOT_READ_ALL_DATA приходят с HTTP 500 — это ошибка данных.
        for (code, status) in [
            (6u32, 400u16),
            (26, 400),
            (27, 400),
            (32, 500),
            (33, 500),
            (62, 400),
        ] {
            let err = classify_clickhouse_error(
                status,
                Some(code),
                format!("Code: {code}. DB::Exception: parse failed"),
            );
            assert!(err.is_value_parse_failure(), "code {code} status {status}");
            assert!(
                matches!(err, EgressError::Permanent { code: Some(c), .. } if c == code),
                "code {code} должен сохранять числовой код для delivery"
            );
        }

        // 16 остаётся на прежнем Permanent/DLQ пути и не считается ошибкой разбора нашего списка.
        let no_col = classify_clickhouse_error(400, Some(16), "No such column".into());
        assert!(no_col.is_permanent());
        assert!(!no_col.is_value_parse_failure());
        assert!(!no_col.is_retryable());
    }

    #[test]
    fn build_insert_query_matches_sql_and_extra_params() {
        let cols: std::sync::Arc<[String]> = vec!["b".to_owned(), "a".to_owned()].into();
        let batch = EgressBatch::new(
            meta(PayloadFormat::RawBytes, Compression::None),
            Bytes::from_static(b"('x',1)"),
            0,
            EgressTarget::RouseEdge,
        )
        .with_columns(cols)
        .with_insert_format(crate::egress::InsertFormat::Values)
        .with_pinned_insert_block();
        let (sql, params) = build_insert_query(&batch, None).unwrap();
        let pin = ", min_insert_block_size_rows = 1000000000, min_insert_block_size_bytes = 1099511627776";
        assert_eq!(
            sql,
            format!(
                "INSERT INTO `db`.`events` (`b`,`a`) SETTINGS insert_deduplication_token = '{}'{pin} FORMAT Values",
                batch.dedup_token
            )
        );
        assert!(params.contains(&(
            INPUT_FORMAT_VALUES_INTERPRET_PARAM.to_owned(),
            "0".to_owned()
        )));
        assert_eq!(
            params
                .iter()
                .filter(|(k, _)| k == INPUT_FORMAT_VALUES_INTERPRET_PARAM)
                .count(),
            1
        );
        assert!(!sql.contains(INPUT_FORMAT_VALUES_INTERPRET_PARAM));
        for (k, _) in &params {
            assert_ne!(k, "query");
            assert_ne!(k, "query_id");
        }
    }

    #[test]
    fn values_interpret_expressions_param_only_for_values_and_once() {
        let make = |fmt: crate::egress::InsertFormat, interpret: bool| {
            EgressBatch::new(
                meta(PayloadFormat::RawBytes, Compression::None),
                Bytes::from_static(b"(1)"),
                0,
                EgressTarget::DirectHttp,
            )
            .with_insert_format(fmt)
            .with_values_interpret_expressions(interpret)
        };
        for (interpret, expected) in [(false, "0"), (true, "1")] {
            let (sql, params) =
                build_insert_query(&make(crate::egress::InsertFormat::Values, interpret), None)
                    .unwrap();
            assert!(sql.ends_with("FORMAT Values"));
            assert!(!sql.contains(INPUT_FORMAT_VALUES_INTERPRET_PARAM));
            let matches: Vec<_> = params
                .iter()
                .filter(|(k, _)| k == INPUT_FORMAT_VALUES_INTERPRET_PARAM)
                .collect();
            assert_eq!(matches.len(), 1);
            assert_eq!(matches[0].1, expected);
        }
        for fmt in [
            crate::egress::InsertFormat::Native,
            crate::egress::InsertFormat::RowBinary,
            crate::egress::InsertFormat::JsonEachRow,
        ] {
            for interpret in [false, true] {
                let (_, params) = build_insert_query(&make(fmt, interpret), None).unwrap();
                assert!(
                    params
                        .iter()
                        .all(|(k, _)| k != INPUT_FORMAT_VALUES_INTERPRET_PARAM),
                    "формат {} не должен получать параметр: {params:?}",
                    fmt.sql_name()
                );
            }
        }
        for pf in [
            PayloadFormat::Native,
            PayloadFormat::RowBinary,
            PayloadFormat::JsonEachRow,
        ] {
            let (_, params) = build_insert_query(
                &EgressBatch::new(
                    meta(pf, Compression::None),
                    Bytes::new(),
                    0,
                    EgressTarget::DirectHttp,
                )
                .with_values_interpret_expressions(true),
                None,
            )
            .unwrap();
            assert!(
                params
                    .iter()
                    .all(|(k, _)| k != INPUT_FORMAT_VALUES_INTERPRET_PARAM)
            );
        }
    }

    #[tokio::test]
    async fn egress_compresses_payload_and_sets_dedup_params() {
        use std::io::Read;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut buf = vec![0u8; 16384];
            let n = sock.read(&mut buf).await.unwrap();
            let req = String::from_utf8_lossy(&buf[..n]).to_string();
            let (header_end, _) = req.split_once("\r\n\r\n").unwrap();
            let content_len: usize = header_end
                .lines()
                .find_map(|l| {
                    let (k, v) = l.split_once(':')?;
                    if k.eq_ignore_ascii_case("content-length") {
                        v.trim().parse().ok()
                    } else {
                        None
                    }
                })
                .unwrap_or(0);
            let body_start = header_end.len() + 4;
            let mut full = buf[..n].to_vec();
            while full.len() < body_start + content_len {
                let m = sock.read(&mut buf).await.unwrap();
                full.extend_from_slice(&buf[..m]);
            }
            let body = &full[body_start..body_start + content_len];
            let mut decoder = lz4_flex::frame::FrameDecoder::new(body);
            let mut decoded = Vec::new();
            decoder.read_to_end(&mut decoded).unwrap();
            let resp = "HTTP/1.1 200 OK\r\nX-ClickHouse-Summary: {\"read_rows\":\"0\",\"read_bytes\":\"0\",\"written_rows\":\"2\",\"written_bytes\":\"16\",\"result_rows\":\"0\",\"result_bytes\":\"0\",\"elapsed_ns\":\"1000\"}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
            sock.write_all(resp.as_bytes()).await.unwrap();
            (req, decoded)
        });

        let egress = ClickHouseHttpEgress::new(ClickHouseHttpConfig::new(
            format!("http://{addr}"),
            "default",
            "",
        ))
        .unwrap();
        let batch = EgressBatch::new(
            meta(PayloadFormat::RowBinary, Compression::Lz4),
            Bytes::from_static(b"0123456789abcdef"),
            0,
            EgressTarget::DirectHttp,
        );
        let expected_dedup = batch.dedup_token.clone();
        let ack = egress.send(batch).await.unwrap();
        assert_eq!(ack.rows_written, 2);
        assert_eq!(ack.message, "elapsed_ns=1000");
        let (req, decoded) = server.await.unwrap();
        assert!(req.contains("wait_end_of_query=1"));
        assert!(req.contains("async_insert=0"));
        assert!(req.to_lowercase().contains("insert_deduplication_token"));
        assert!(req.contains(&expected_dedup));
        assert!(req.contains("query_id="));
        assert!(req.to_lowercase().contains("content-encoding: lz4"));
        assert_eq!(decoded, b"0123456789abcdef");
    }
}
