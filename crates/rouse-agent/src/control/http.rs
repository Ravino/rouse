//! HTTPS/HTTP-транспорт Control plane на `reqwest` (rustls) за фичей `control-http`.

use std::net::IpAddr;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use futures_util::StreamExt;
use reqwest::StatusCode;
use reqwest::header::{IF_NONE_MATCH, RETRY_AFTER};
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tokio_util::sync::CancellationToken;

use rouse_core::{
    ApplyReport, BundleHash, DesiredManifest, Generation, MAX_CANONICAL_BUNDLE_BYTES,
};

use crate::config::{BundleFetcher, ConfigError, verify_bundle_bytes};

use super::actor::{ControlReporter, ManifestSource, ManifestWatch};

const CAPACITY: usize = 16;
/// Максимальный размер JSON-ответа с `DesiredManifest` (защита от неограниченной буферизации).
const MAX_DESIRED_RESPONSE_BYTES: u64 = 256 << 10;
/// Максимум отчётов в одном пакетном запросе `/v1/reports/batch`.
const MAX_REPORT_BATCH_SIZE: usize = 256;

/// Общие параметры HTTP-клиента Control plane.
#[derive(Debug, Clone)]
pub struct HttpTransportConfig {
    /// Базовый URL Control API (только `https://` или `http://` на loopback).
    pub base_url: String,
    /// Идентификатор агента, передаваемый в watch и heartbeat.
    pub agent_id: String,
    /// Необязательный bearer-токен.
    pub bearer_token: Option<String>,
    /// Таймаут одного запроса.
    pub request_timeout: Duration,
    /// Интервал опроса при `304`/`404`/`204` и backoff после временных ошибок.
    pub poll_interval: Duration,
}

impl Default for HttpTransportConfig {
    fn default() -> Self {
        Self {
            base_url: "http://127.0.0.1:13382".to_owned(),
            agent_id: "local-agent".to_owned(),
            bearer_token: None,
            request_timeout: Duration::from_secs(15),
            poll_interval: Duration::from_millis(500),
        }
    }
}

impl HttpTransportConfig {
    fn build_client(&self) -> Result<reqwest::Client, ConfigError> {
        let base = self.base_url.trim_end_matches('/');
        if !(base.starts_with("https://") || base.starts_with("http://")) {
            return Err(ConfigError::ControlTransport(format!(
                "control.url должен начинаться с http:// или https://, получен {base:?}"
            )));
        }
        if base.starts_with("http://") {
            let authority = base
                .split_once("://")
                .map(|(_, rest)| rest.split('/').next().unwrap_or(rest))
                .unwrap_or("");
            let host = authority
                .rsplit_once('@')
                .map_or(authority, |(_, host_port)| host_port);
            let host = host
                .rsplit_once(':')
                .map_or(host, |(h, _)| h)
                .trim_matches(['[', ']']);
            let is_loopback = host.eq_ignore_ascii_case("localhost")
                || host.parse::<IpAddr>().is_ok_and(|ip| ip.is_loopback());
            if !is_loopback {
                return Err(ConfigError::ControlTransport(format!(
                    "plaintext HTTP на не-loopback адресе {host:?} запрещён: используйте https:// или loopback, чтобы не раскрывать bearer-токен"
                )));
            }
        }
        reqwest::Client::builder()
            .timeout(self.request_timeout)
            .user_agent(concat!("rouse-agent/", env!("CARGO_PKG_VERSION")))
            .build()
            .map_err(|err| ConfigError::ControlTransport(format!("сборка HTTP-клиента: {err}")))
    }

    fn url(&self, path: &str) -> String {
        format!("{}{path}", self.base_url.trim_end_matches('/'))
    }

    fn authorize(&self, builder: reqwest::RequestBuilder) -> reqwest::RequestBuilder {
        match &self.bearer_token {
            Some(token) if !token.is_empty() => builder.bearer_auth(token),
            _ => builder,
        }
    }
}

/// Читает тело ответа не более `limit` байт: сначала проверяет `Content-Length`,
/// затем потоково читает до `limit + 1` байта и прерывает чтение при превышении.
async fn read_bounded_response(
    response: reqwest::Response,
    limit: u64,
) -> Result<Bytes, ConfigError> {
    if let Some(len) = response.content_length()
        && len > limit
    {
        return Err(ConfigError::ControlTransport(format!(
            "ответ Control превышает лимит {limit} байт (Content-Length: {len})"
        )));
    }
    let mut stream = response.bytes_stream();
    let mut buf = Vec::with_capacity((limit.min(64 << 10)) as usize);
    while let Some(chunk) = stream.next().await {
        let chunk = chunk.map_err(|err| {
            ConfigError::ControlTransport(format!("чтение ответа Control: {err}"))
        })?;
        if (buf.len() as u64).saturating_add(chunk.len() as u64) > limit {
            return Err(ConfigError::ControlTransport(format!(
                "ответ Control превышает лимит {limit} байт"
            )));
        }
        buf.extend_from_slice(&chunk);
    }
    Ok(Bytes::from(buf))
}

/// Скачиватель canonical бандлов через `GET /v1/bundles/{hash}` с потоковым лимитом байтов.
pub struct HttpBundleFetcher {
    config: HttpTransportConfig,
    client: reqwest::Client,
}

impl HttpBundleFetcher {
    /// Создаёт fetcher с rustls-клиентом.
    pub fn new(config: HttpTransportConfig) -> Result<Self, ConfigError> {
        let client = config.build_client()?;
        Ok(Self { config, client })
    }

    /// Оборачивает HTTPS fetcher в P2P offload с обязательным HTTPS fallback.
    #[cfg(feature = "p2p")]
    pub fn with_p2p_offload(
        self,
        handle: rouse_p2p::P2pHandle,
        p2p_timeout: Duration,
    ) -> Result<crate::p2p::P2pBundleFetcher<Self>, ConfigError> {
        crate::p2p::P2pBundleFetcher::new(self, handle, p2p_timeout)
    }
}

impl BundleFetcher for HttpBundleFetcher {
    async fn fetch(&self, expected_hash: BundleHash, max_bytes: u64) -> Result<Bytes, ConfigError> {
        let limit = max_bytes.min(MAX_CANONICAL_BUNDLE_BYTES as u64);
        if limit == 0 {
            return Err(ConfigError::BundleTooLarge {
                actual: 1,
                limit: 0,
            });
        }
        let url = self
            .config
            .url(&format!("/v1/bundles/{}", expected_hash.to_hex()));
        let response = self
            .config
            .authorize(self.client.get(url))
            .send()
            .await
            .map_err(|err| ConfigError::ControlTransport(format!("GET bundle: {err}")))?;
        let status = response.status();
        if !status.is_success() {
            return Err(ConfigError::ControlTransport(format!(
                "Control вернул HTTP {status} для бандла {expected_hash}"
            )));
        }
        if let Some(len) = response.content_length()
            && len > limit
        {
            return Err(ConfigError::BundleTooLarge {
                actual: usize::try_from(len).unwrap_or(usize::MAX),
                limit,
            });
        }
        let mut stream = response.bytes_stream();
        let mut buf = Vec::with_capacity((limit.min(64 << 10)) as usize);
        while let Some(chunk) = stream.next().await {
            let chunk = chunk.map_err(|err| {
                ConfigError::ControlTransport(format!("чтение тела бандла: {err}"))
            })?;
            let next_len = (buf.len() as u64).saturating_add(chunk.len() as u64);
            if next_len > limit {
                // Прерываем чтение стрима немедленно, не дочитывая остаток ответа.
                return Err(ConfigError::BundleTooLarge {
                    actual: usize::try_from(next_len).unwrap_or(usize::MAX),
                    limit,
                });
            }
            buf.extend_from_slice(&chunk);
        }
        verify_bundle_bytes(&buf, expected_hash, limit)?;
        Ok(Bytes::from(buf))
    }
}

/// Отправитель `ApplyReport` и heartbeat через Control HTTP API.
pub struct HttpControlReporter {
    config: HttpTransportConfig,
    client: reqwest::Client,
}

impl HttpControlReporter {
    /// Создаёт reporter для Control API.
    pub fn new(config: HttpTransportConfig) -> Result<Self, ConfigError> {
        let client = config.build_client()?;
        Ok(Self { config, client })
    }

    /// Отправляет heartbeat агента, чтобы Control зарегистрировал его в cohort до первого rollout.
    pub async fn heartbeat(&self, agent_id: &str, cohort: &str) -> Result<(), ConfigError> {
        self.heartbeat_with_active(agent_id, cohort, None).await
    }

    /// Отправляет heartbeat вместе с текущим активным поколением и хешем агента,
    /// чтобы Control сразу учёл локальный known-good при вычислении `expected_active_hash`.
    pub async fn heartbeat_with_active(
        &self,
        agent_id: &str,
        cohort: &str,
        active: Option<(Generation, BundleHash)>,
    ) -> Result<(), ConfigError> {
        let url = self.config.url("/v1/agents/heartbeat");
        let (active_generation, active_hash) = match active {
            Some((generation, hash)) if hash != BundleHash::ZERO => {
                (Some(generation.0), Some(hash.to_hex()))
            }
            _ => (None, None),
        };
        let body = serde_json::to_vec(&serde_json::json!({
            "agent_id": agent_id,
            "cohort": cohort,
            "active_generation": active_generation,
            "active_hash": active_hash,
        }))
        .map_err(|err| ConfigError::ControlTransport(format!("сериализация heartbeat: {err}")))?;
        let response = self
            .config
            .authorize(self.client.post(url))
            .header(reqwest::header::CONTENT_TYPE, "application/json")
            .body(body)
            .send()
            .await
            .map_err(|err| {
                ConfigError::ControlTransport(format!("POST /v1/agents/heartbeat: {err}"))
            })?;
        let status = response.status();
        if !status.is_success() {
            return Err(ConfigError::ControlTransport(format!(
                "Control отклонил heartbeat с HTTP {status}"
            )));
        }
        Ok(())
    }
}

impl ControlReporter for HttpControlReporter {
    async fn report(&self, report: ApplyReport) -> Result<(), ConfigError> {
        let url = self.config.url("/v1/reports");
        let body = serde_json::to_vec(&report.sanitized()).map_err(|err| {
            ConfigError::ControlTransport(format!("сериализация ApplyReport: {err}"))
        })?;
        let response = self
            .config
            .authorize(self.client.post(url))
            .header(reqwest::header::CONTENT_TYPE, "application/json")
            .body(body)
            .send()
            .await
            .map_err(|err| ConfigError::ControlTransport(format!("POST /v1/reports: {err}")))?;
        let status = response.status();
        if !status.is_success() {
            return Err(ConfigError::ControlTransport(format!(
                "Control отклонил ApplyReport с HTTP {status}"
            )));
        }
        Ok(())
    }

    async fn report_batch(&self, reports: Vec<ApplyReport>) -> Result<(), ConfigError> {
        let mut reports: Vec<ApplyReport> = reports
            .into_iter()
            .take(MAX_REPORT_BATCH_SIZE)
            .map(ApplyReport::sanitized)
            .collect();
        if reports.is_empty() {
            return Ok(());
        }
        if reports.len() == 1 {
            if let Some(report) = reports.pop() {
                return self.report(report).await;
            }
            return Ok(());
        }
        let url = self.config.url("/v1/reports/batch");
        let body =
            serde_json::to_vec(&serde_json::json!({ "reports": reports })).map_err(|err| {
                ConfigError::ControlTransport(format!("сериализация пакета ApplyReport: {err}"))
            })?;
        let response = self
            .config
            .authorize(self.client.post(url))
            .header(reqwest::header::CONTENT_TYPE, "application/json")
            .body(body)
            .send()
            .await
            .map_err(|err| {
                ConfigError::ControlTransport(format!("POST /v1/reports/batch: {err}"))
            })?;
        let status = response.status();
        if status == StatusCode::NOT_FOUND || status == StatusCode::METHOD_NOT_ALLOWED {
            // Обратная совместимость со старым Control без пакетного endpoint.
            for report in reports {
                self.report(report).await?;
            }
            return Ok(());
        }
        if !status.is_success() {
            return Err(ConfigError::ControlTransport(format!(
                "Control отклонил пакет ApplyReport с HTTP {status}"
            )));
        }
        Ok(())
    }
}

/// Источник желаемых манифестов через `GET /v1/cohorts/{cohort}/desired?agent_id=...`.
///
/// Поддерживает long-poll (`If-None-Match: "<generation>:<hash>"` → `304 Not Modified`),
/// отсутствие назначения (`404 Not Found` / `204 No Content` без error-спама)
/// и заголовок `Retry-After` (секунды).
type ActiveProvider = Arc<dyn Fn() -> Option<(Generation, BundleHash)> + Send + Sync>;

pub struct HttpManifestSource {
    config: HttpTransportConfig,
    cohort: String,
    client: reqwest::Client,
    active_provider: Option<ActiveProvider>,
}

impl HttpManifestSource {
    /// Создаёт источник для указанного cohort.
    pub fn new(
        config: HttpTransportConfig,
        cohort: impl Into<String>,
    ) -> Result<Self, ConfigError> {
        let cohort = cohort.into();
        if cohort.trim().is_empty() {
            return Err(ConfigError::ControlTransport(
                "пустой cohort для HttpManifestSource".to_owned(),
            ));
        }
        let client = config.build_client()?;
        Ok(Self {
            config,
            cohort,
            client,
            active_provider: None,
        })
    }

    /// Подключает провайдер текущего активного `(generation, bundle_hash)`, передаваемого
    /// в query `active_generation`/`active_hash` при каждом long-poll запросе.
    pub fn with_active_provider<F>(mut self, provider: F) -> Self
    where
        F: Fn() -> Option<(Generation, BundleHash)> + Send + Sync + 'static,
    {
        self.active_provider = Some(Arc::new(provider));
        self
    }
}

impl ManifestSource for HttpManifestSource {
    async fn watch(&self, cancel: CancellationToken) -> Result<ManifestWatch, ConfigError> {
        let (tx, rx) = mpsc::channel(CAPACITY);
        let client = self.client.clone();
        let url = self
            .config
            .url(&format!("/v1/cohorts/{}/desired", self.cohort));
        let agent_id = self.config.agent_id.clone();
        let active_provider = self.active_provider.clone();
        let token = self.config.bearer_token.clone();
        let poll_interval = self.config.poll_interval.max(Duration::from_millis(10));

        tokio::spawn(async move {
            let mut etag: Option<String> = None;
            loop {
                let mut request = client.get(&url);
                if !agent_id.trim().is_empty() {
                    request = request
                        .query(&[("agent_id", agent_id.as_str())])
                        .header("x-rouse-agent-id", agent_id.as_str());
                }
                if let Some(provider) = &active_provider
                    && let Some((generation, hash)) = provider()
                    && hash != BundleHash::ZERO
                {
                    request = request.query(&[
                        ("active_generation", generation.0.to_string()),
                        ("active_hash", hash.to_hex()),
                    ]);
                }
                if let Some(token) = &token {
                    request = request.bearer_auth(token);
                }
                if let Some(current) = &etag {
                    request = request.header(IF_NONE_MATCH, current);
                }
                let step = tokio::select! {
                    _ = cancel.cancelled() => break,
                    res = request.send() => res,
                };
                let mut wait = poll_interval;
                match step {
                    Ok(response) => {
                        let status = response.status();
                        if status == StatusCode::NOT_MODIFIED
                            || status == StatusCode::NO_CONTENT
                            || status == StatusCode::NOT_FOUND
                        {
                            // `404` — для cohort ещё не опубликован манифест: штатный idle-опрос.
                            if let Some(secs) = retry_after_secs(&response) {
                                wait = Duration::from_secs(secs).max(Duration::from_millis(10));
                            }
                        } else if status.is_success() {
                            let parsed = async {
                                let bytes =
                                    read_bounded_response(response, MAX_DESIRED_RESPONSE_BYTES)
                                        .await?;
                                serde_json::from_slice::<DesiredManifest>(&bytes).map_err(|err| {
                                    ConfigError::ControlTransport(format!(
                                        "разбор DesiredManifest: {err}"
                                    ))
                                })
                            }
                            .await;
                            match parsed {
                                Ok(desired) => {
                                    let next_tag = format!(
                                        "\"{}:{}:{}\"",
                                        desired.manifest.generation.0,
                                        desired.manifest.bundle_hash,
                                        desired.expected_active_hash
                                    );
                                    if etag.as_deref() != Some(next_tag.as_str()) {
                                        etag = Some(next_tag);
                                        if tx.send(Ok(desired)).await.is_err() {
                                            break;
                                        }
                                        continue;
                                    }
                                }
                                Err(err) => {
                                    if tx.send(Err(err)).await.is_err() {
                                        break;
                                    }
                                }
                            }
                        } else if tx
                            .send(Err(ConfigError::ControlTransport(format!(
                                "GET desired вернул HTTP {status}"
                            ))))
                            .await
                            .is_err()
                        {
                            break;
                        }
                    }
                    Err(err) => {
                        if tx
                            .send(Err(ConfigError::ControlTransport(format!(
                                "GET desired: {err}"
                            ))))
                            .await
                            .is_err()
                        {
                            break;
                        }
                    }
                }
                tokio::select! {
                    _ = cancel.cancelled() => break,
                    _ = tokio::time::sleep(wait) => {}
                }
            }
        });
        Ok(Box::pin(ReceiverStream::new(rx)))
    }
}

fn retry_after_secs(response: &reqwest::Response) -> Option<u64> {
    response
        .headers()
        .get(RETRY_AFTER)
        .and_then(|value| value.to_str().ok())
        .and_then(|text| text.trim().parse::<u64>().ok())
}
