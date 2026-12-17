//! Fail-closed SLI gates: независимый опрос Prometheus-совместимого API.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use futures_util::StreamExt;
use reqwest::Client;
use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::telemetry::{GateEvaluationResult, Telemetry};

/// Предел разумного количества gate-условий в одной политике rollout.
pub const MAX_GATES: usize = 32;

/// Предел длины PromQL-выражения и имени gate.
pub const MAX_PROMQL_CHARS: usize = 4096;

/// Максимальный размер тела ответа Prometheus (успешного или ошибочного).
pub const MAX_PROM_RESPONSE_BYTES: usize = 4 << 20;

/// Параметр здоровья rollout: `query(promql)` обязан непрерывно давать `fresh && finite && value <= max`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct GateSpec {
    /// Имя проверки (например, `canary_error_ratio`).
    pub name: String,
    /// PromQL-выражение для Prometheus instant query.
    pub promql: String,
    /// Максимально допустимое значение метрики.
    pub max: f64,
}

/// Ошибки опроса gate-источника.
#[derive(Debug, Error)]
pub enum GateError {
    /// Сетевая или HTTP-ошибка при обращении к Prometheus (без учёта таймаута).
    #[error("HTTP-ошибка опроса gate: {0}")]
    Http(reqwest::Error),
    /// Некорректный URL или ответ Prometheus.
    #[error("некорректный ответ gate-источника: {0}")]
    InvalidResponse(String),
    /// Таймаут опроса gate.
    #[error("таймаут опроса gate")]
    Timeout,
    /// Превышен порог SLI gate (fail-closed).
    #[error("gate {name:?}: значение {value} превысило порог {max}")]
    ThresholdExceeded {
        /// Имя gate (используется только в диагностическом сообщении, не в labels).
        name: String,
        /// Наблюдённое значение метрики.
        value: f64,
        /// Максимально допустимое значение.
        max: f64,
    },
    /// Отсутствует свежий sample Prometheus (fail-closed).
    #[error("gate {name:?}: нет свежего sample Prometheus")]
    StaleSample {
        /// Имя gate (используется только в диагностическом сообщении, не в labels).
        name: String,
    },
}

impl From<reqwest::Error> for GateError {
    fn from(err: reqwest::Error) -> Self {
        if err.is_timeout() {
            Self::Timeout
        } else {
            Self::Http(err)
        }
    }
}

/// Источник SLI-метрик для rollout gates.
pub trait GateSource: Send + Sync {
    /// Выполняет instant query; `Ok(None)` означает отсутствие свежего sample (fail-closed).
    fn query(&self, promql: &str) -> impl Future<Output = Result<Option<f64>, GateError>> + Send;
}

/// Object-safe обёртка над [`GateSource`] для хранения за `Arc<dyn DynGateSource>`.
pub trait DynGateSource: Send + Sync {
    /// Выполняет instant query (см. [`GateSource::query`]).
    fn query<'a>(
        &'a self,
        promql: &'a str,
    ) -> Pin<Box<dyn Future<Output = Result<Option<f64>, GateError>> + Send + 'a>>;
}

impl<T: GateSource + ?Sized> DynGateSource for T {
    fn query<'a>(
        &'a self,
        promql: &'a str,
    ) -> Pin<Box<dyn Future<Output = Result<Option<f64>, GateError>> + Send + 'a>> {
        Box::pin(GateSource::query(self, promql))
    }
}

/// Адаптер замыкания в [`GateSource`] (удобен для тестов и примеров).
pub struct FnGateSource<F>(F);

impl<F> FnGateSource<F> {
    /// Создаёт gate-источник из асинхронной функции `Fn(&str) -> Future<Output = Result<Option<f64>, GateError>>`.
    pub const fn new(func: F) -> Self {
        Self(func)
    }
}

impl<F, Fut> GateSource for FnGateSource<F>
where
    F: Fn(&str) -> Fut + Send + Sync,
    Fut: Future<Output = Result<Option<f64>, GateError>> + Send,
{
    fn query(&self, promql: &str) -> impl Future<Output = Result<Option<f64>, GateError>> + Send {
        (self.0)(promql)
    }
}

/// Клиент Prometheus-compatible `GET /api/v1/query`.
#[derive(Debug, Clone)]
pub struct PrometheusGateSource {
    client: Client,
    base_url: String,
    max_staleness_secs: f64,
    query_timeout: Duration,
}

impl PrometheusGateSource {
    /// Создаёт клиент по базовому URL Prometheus (например, `http://127.0.0.1:9090`).
    pub fn new(base_url: impl Into<String>) -> Result<Self, GateError> {
        let client = Client::builder()
            .use_rustls_tls()
            .build()
            .map_err(GateError::Http)?;
        Ok(Self::with_client(client, base_url))
    }

    /// Создаёт клиент с готовым `reqwest::Client`.
    pub fn with_client(client: Client, base_url: impl Into<String>) -> Self {
        let base_url = base_url.into().trim_end_matches('/').to_owned();
        Self {
            client,
            base_url,
            max_staleness_secs: 60.0,
            query_timeout: Duration::from_secs(5),
        }
    }

    /// Задаёт максимальный возраст sample в секундах до признания его устаревшим.
    pub fn with_max_staleness_secs(mut self, secs: u64) -> Self {
        self.max_staleness_secs = secs.max(1) as f64;
        self
    }

    /// Задаёт таймаут одного HTTP-запроса к Prometheus.
    pub fn with_query_timeout(mut self, timeout: Duration) -> Self {
        self.query_timeout = timeout;
        self
    }

    async fn query_inner(&self, promql: &str) -> Result<Option<f64>, GateError> {
        if promql.trim().is_empty() {
            return Err(GateError::InvalidResponse(
                "пустое PromQL-выражение".to_owned(),
            ));
        }
        let url = format!("{}/api/v1/query", self.base_url);
        let response = self
            .client
            .get(&url)
            .query(&[("query", promql)])
            .timeout(self.query_timeout)
            .send()
            .await?;
        if !response.status().is_success() {
            let status = response.status();
            let body = read_bounded_prom_body(response, MAX_PROM_RESPONSE_BYTES)
                .await
                .unwrap_or_default();
            let text = String::from_utf8_lossy(&body);
            return Err(GateError::InvalidResponse(format!(
                "Prometheus вернул HTTP {status}: {}",
                rouse_core::sanitize_detail(&text)
            )));
        }
        let body = read_bounded_prom_body(response, MAX_PROM_RESPONSE_BYTES).await?;
        let payload: PrometheusResponse = serde_json::from_slice(&body)
            .map_err(|err| GateError::InvalidResponse(format!("разбор JSON Prometheus: {err}")))?;
        if payload.status != "success" {
            return Err(GateError::InvalidResponse(format!(
                "статус Prometheus {:?}: {}",
                payload.status,
                payload.error.unwrap_or_default()
            )));
        }
        let data = payload
            .data
            .ok_or_else(|| GateError::InvalidResponse("отсутствует поле data".to_owned()))?;
        let now_secs = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_secs_f64())
            .unwrap_or(0.0);
        parse_prom_value(&data, now_secs, self.max_staleness_secs)
    }
}

impl GateSource for PrometheusGateSource {
    fn query(&self, promql: &str) -> impl Future<Output = Result<Option<f64>, GateError>> + Send {
        self.query_inner(promql)
    }
}

/// Читает тело ответа потоково, прерывая чтение сразу при превышении `limit` (без полной буферизации).
async fn read_bounded_prom_body(
    response: reqwest::Response,
    limit: usize,
) -> Result<Vec<u8>, GateError> {
    if let Some(len) = response.content_length()
        && len > limit as u64
    {
        return Err(GateError::InvalidResponse(format!(
            "ответ Prometheus превышает {limit} байт (Content-Length: {len})"
        )));
    }
    let mut stream = response.bytes_stream();
    let mut buf = Vec::with_capacity(limit.min(64 << 10));
    while let Some(chunk) = stream.next().await {
        let chunk = chunk.map_err(GateError::from)?;
        if buf.len().saturating_add(chunk.len()) > limit {
            return Err(GateError::InvalidResponse(format!(
                "ответ Prometheus превышает {limit} байт"
            )));
        }
        buf.extend_from_slice(&chunk);
    }
    Ok(buf)
}

#[derive(Debug, Deserialize)]
struct PrometheusResponse {
    status: String,
    #[serde(default)]
    data: Option<PrometheusData>,
    #[serde(default)]
    error: Option<String>,
}

#[derive(Debug, Deserialize)]
struct PrometheusData {
    #[serde(rename = "resultType")]
    result_type: String,
    #[serde(default)]
    result: Vec<PrometheusSample>,
    #[serde(default)]
    value: Option<(f64, String)>,
}

#[derive(Debug, Deserialize)]
struct PrometheusSample {
    #[serde(default)]
    value: Option<(f64, String)>,
    #[serde(default)]
    values: Vec<(f64, String)>,
}

fn parse_prom_value(
    data: &PrometheusData,
    now_secs: f64,
    max_staleness_secs: f64,
) -> Result<Option<f64>, GateError> {
    let mut worst: Option<f64> = None;
    let mut push = |ts: f64, raw: &str| -> Result<bool, GateError> {
        if ts > now_secs + 5.0 || now_secs - ts > max_staleness_secs {
            // Даже один устаревший/будущий элемент вектора делает наблюдение неполным (fail-closed).
            return Ok(false);
        }
        let value: f64 = raw.parse().map_err(|err| {
            GateError::InvalidResponse(format!("некорректное значение sample {raw:?}: {err}"))
        })?;
        // NaN / Inf не фильтруем: они обязаны привести к fail-closed отказу на уровне gate.
        if !value.is_finite() {
            worst = Some(f64::NAN);
            return Ok(true);
        }
        if worst.is_none_or(|prev| value > prev) {
            worst = Some(value);
        }
        Ok(true)
    };

    match data.result_type.as_str() {
        "vector" => {
            for sample in &data.result {
                let Some((ts, raw)) = &sample.value else {
                    return Ok(None);
                };
                if !push(*ts, raw)? {
                    return Ok(None);
                }
            }
        }
        "scalar" => {
            let Some((ts, raw)) = &data.value else {
                return Ok(None);
            };
            if !push(*ts, raw)? {
                return Ok(None);
            }
        }
        "matrix" => {
            for sample in &data.result {
                let Some((ts, raw)) = sample.values.last() else {
                    return Ok(None);
                };
                if !push(*ts, raw)? {
                    return Ok(None);
                }
            }
        }
        other => {
            return Err(GateError::InvalidResponse(format!(
                "неподдерживаемый resultType {other:?}"
            )));
        }
    }
    Ok(worst)
}

/// Проверяет все gates одной итерации: любой `None`, `NaN`, `Inf`, ошибка или `value > max`
/// возвращает `Err`, останавливая продвижение rollout (fail-closed).
pub async fn evaluate_gates(
    source: &Arc<dyn DynGateSource>,
    specs: &[GateSpec],
) -> Result<(), GateError> {
    evaluate_gates_with_telemetry(source, specs, None).await
}

/// Вариант [`evaluate_gates`], фиксирующий результат пакетной проверки в [`Telemetry`].
pub async fn evaluate_gates_with_telemetry(
    source: &Arc<dyn DynGateSource>,
    specs: &[GateSpec],
    telemetry: Option<&Telemetry>,
) -> Result<(), GateError> {
    let mut futures = Vec::with_capacity(specs.len());
    for spec in specs {
        let source = Arc::clone(source);
        futures.push(async move {
            let value =
                source
                    .query(&spec.promql)
                    .await?
                    .ok_or_else(|| GateError::StaleSample {
                        name: spec.name.clone(),
                    })?;
            if !value.is_finite() {
                return Err(GateError::InvalidResponse(format!(
                    "gate {:?}: неконечное значение метрики",
                    spec.name
                )));
            }
            if value > spec.max {
                return Err(GateError::ThresholdExceeded {
                    name: spec.name.clone(),
                    value,
                    max: spec.max,
                });
            }
            Ok(())
        });
    }
    let result = futures_util::future::try_join_all(futures)
        .await
        .map(|_| ());
    if let Some(telemetry) = telemetry {
        let outcome = match &result {
            Ok(()) => GateEvaluationResult::Success,
            Err(err) => GateEvaluationResult::from_error(err),
        };
        telemetry.inc_gate_evaluation(outcome);
    }
    result
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_prom_vector_rejects_stale_and_propagates_nan() {
        let now = 1_800_000_000.0;
        let fresh: PrometheusData = serde_json::from_str(&format!(
            r#"{{"resultType":"vector","result":[{{"metric":{{}},"value":[{now},"0.5"]}}]}}"#
        ))
        .unwrap();
        assert_eq!(parse_prom_value(&fresh, now, 60.0).unwrap(), Some(0.5));

        let stale: PrometheusData = serde_json::from_str(
            r#"{"resultType":"vector","result":[{"metric":{},"value":[1799999900,"0.5"]}]}"#,
        )
        .unwrap();
        assert_eq!(parse_prom_value(&stale, now, 60.0).unwrap(), None);

        let nan: PrometheusData = serde_json::from_str(&format!(
            r#"{{"resultType":"vector","result":[{{"metric":{{}},"value":[{now},"0.1"]}},{{"metric":{{}},"value":[{now},"NaN"]}}]}}"#
        ))
        .unwrap();
        assert!(
            parse_prom_value(&nan, now, 60.0)
                .unwrap()
                .is_some_and(f64::is_nan)
        );
    }

    #[test]
    fn vector_with_even_one_stale_or_missing_sample_fails_closed() {
        let now = 1_800_000_000.0;
        let mixed: PrometheusData = serde_json::from_str(&format!(
            r#"{{"resultType":"vector","result":[{{"metric":{{"pod":"a"}},"value":[{now},"0.01"]}},{{"metric":{{"pod":"b"}},"value":[1799999900,"0.01"]}}]}}"#
        ))
        .unwrap();
        assert_eq!(parse_prom_value(&mixed, now, 60.0).unwrap(), None);

        let missing: PrometheusData = serde_json::from_str(&format!(
            r#"{{"resultType":"vector","result":[{{"metric":{{"pod":"a"}},"value":[{now},"0.01"]}},{{"metric":{{"pod":"b"}}}}]}}"#
        ))
        .unwrap();
        assert_eq!(parse_prom_value(&missing, now, 60.0).unwrap(), None);
    }
}
