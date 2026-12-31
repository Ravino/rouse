//! Rouse Edge 2.0: HTTP reverse-proxy перед ClickHouse, admission-лимиты, отмена запросов
//! (`KILL QUERY ... ASYNC`) и bidirectional `RouseStream` поверх gRPC/HTTP2 и TCP Meow.
//!
//! Семантика кредитов, `BatchId` и `DeliveryAck` не зависит от выбранного транспорта:
//! оба транспорта используют общий движок сессии [`session::run_stream_session`].

#![forbid(unsafe_code)]

use std::collections::BTreeMap;
use std::future::Future;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::time::Duration;

use bytes::Bytes;
use rouse_core::{BatchMetadata, CreditGrant, DeliveryAck};
use serde::{Deserialize, Serialize};
use thiserror::Error;
use tokio::sync::OwnedSemaphorePermit;

pub mod grpc;
pub mod meow;
pub mod proxy;
pub mod server;
pub mod session;
pub mod telemetry;
pub(crate) mod trace;
pub mod upstream;

pub use server::{EdgeServer, EdgeServerError, EdgeServerHandle};
pub use telemetry::Telemetry;
pub use upstream::{UpstreamClient, UpstreamError};

/// Ошибки семантического стрима Agent ↔ Edge.
#[derive(Debug, Error)]
pub enum EdgeError {
    /// Исчерпан кредит по количеству или байтам: агент обязан замедлиться.
    #[error("переполнен лимит неподтверждённых батчей на Edge")]
    CreditExhausted,
    /// Превышен максимальный размер батча.
    #[error("батч {actual} байт превысил лимит {limit}")]
    BatchTooLarge {
        /// Фактический размер.
        actual: usize,
        /// Лимит.
        limit: usize,
    },
    /// Нулевой или некорректный кредит.
    #[error("некорректный кредит")]
    InvalidCredits,
    /// Некорректный кадр или метаданные.
    #[error("некорректный кадр: {0}")]
    InvalidFrame(String),
    /// Стрим закрыт или разорван; неподтверждённые батчи остаются в WAL агента.
    #[error("стрим закрыт: {0}")]
    Closed(String),
}

/// Входящий кадр от агента к Edge.
#[derive(Debug)]
pub enum EdgeRequest {
    /// Батч с метаданными и сжатым payload.
    Batch {
        /// Метаданные.
        metadata: Box<BatchMetadata>,
        /// Полезная нагрузка (уже сжатая в соответствии с `metadata.compression`).
        payload: Bytes,
        /// Готовый SQL-запрос от агента (Edge выполняет как есть, без разбора SQL).
        sql_query: String,
        /// Дополнительные URL-параметры запроса к ClickHouse из кадра.
        query_params: Vec<(String, String)>,
        /// Порядковый номер в сессии.
        sequence: u64,
        /// Пермит общего байтового бюджета, захваченный транспортом до чтения/копирования
        /// тела кадра (`None` — сессия резервирует бюджет сама перед отправкой в ClickHouse).
        transport_permit: Option<OwnedSemaphorePermit>,
        /// W3C-контекст конкретного батча из полей `BatchFrame.traceparent`/`tracestate`.
        ///
        /// Отсутствующий или невалидный контекст даёт новый root-спан `rouse.edge.batch`.
        #[cfg(feature = "otel")]
        trace_context: Option<rouse_core::TraceContext>,
    },
    /// Отмена активного запроса текущей сессии (downstream disconnect -> KILL QUERY ASYNC).
    Cancel {
        /// Идентификатор батча.
        batch_id: rouse_core::BatchId,
        /// Порядковый номер кадра батча в сессии (`0` — сопоставлять только по `batch_id`).
        sequence: u64,
        /// Идентификатор запроса ClickHouse на стороне клиента (диагностический).
        query_id: String,
    },
    /// Проверка живости сессии.
    Heartbeat,
}

/// Исходящий кадр от Edge к агенту.
#[derive(Debug, Clone)]
pub enum EdgeResponse {
    /// Подтверждение доставки от ClickHouse (вместе с порядковым номером кадра).
    Ack {
        /// Порядковый номер подтверждаемого `BatchFrame`.
        sequence: u64,
        /// Прикладной результат ответа ClickHouse.
        ack: DeliveryAck,
    },
    /// Прикладной кредит на количество и байты неподтверждённых батчей.
    Credits(CreditGrant),
    /// Ошибка уровня кадра или стрима.
    StreamError {
        /// Порядковый номер кадра, к которому относится ошибка (0 — весь стрим).
        sequence: u64,
        /// Машиночитаемый код ошибки (`CreditExhausted`, `InvalidBatch`, ...).
        code: &'static str,
        /// Повторяема ли ошибка.
        retryable: bool,
        /// Санитизированное сообщение.
        message: String,
    },
}

/// Транспортно-нейтральный контракт серверной стороны RouseStream.
pub trait EdgeStream: Send {
    /// Обновляет прикладной кредит сессии.
    fn grant_credits(
        &mut self,
        credits: CreditGrant,
    ) -> impl Future<Output = Result<(), EdgeError>> + Send;

    /// Читает следующий запрос агента.
    fn recv_request(
        &mut self,
    ) -> impl Future<Output = Result<Option<EdgeRequest>, EdgeError>> + Send;

    /// Отправляет ответ (ACK, кредиты или ошибку).
    fn send_response(
        &mut self,
        response: EdgeResponse,
    ) -> impl Future<Output = Result<(), EdgeError>> + Send;
}

/// Возможности Edge для `GET /.well-known/rouse-edge` и gRPC `Capabilities`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EdgeCapabilities {
    /// Имя продукта (`rouse-edge`).
    pub product: String,
    /// Поддерживаемые версии семантики стрима.
    pub stream_versions: Vec<u32>,
    /// Поддерживаемые транспорты (`grpc-http2`, `tcp-meow`).
    pub transports: Vec<String>,
    /// Поддерживаемые сжатия.
    pub compression: Vec<String>,
    /// Максимальный размер одного батча.
    pub max_batch_bytes: u64,
    /// Максимум батчей в полёте.
    pub max_in_flight_batches: u32,
    /// Максимум байт в полёте.
    pub max_in_flight_bytes: u64,
    /// Дополнительные флаги и адреса транспортов (`meow_addr`, `grpc_addr`).
    pub features: BTreeMap<String, String>,
}

impl Default for EdgeCapabilities {
    fn default() -> Self {
        let mut features = BTreeMap::new();
        features.insert("kill_query_on_cancel".to_owned(), "async".to_owned());
        features.insert("credits_v1".to_owned(), "count+bytes".to_owned());
        #[cfg(feature = "otel")]
        features.insert("trace_context".to_owned(), "w3c-v1".to_owned());
        Self {
            product: "rouse-edge".to_owned(),
            stream_versions: vec![1],
            transports: vec!["grpc-http2".to_owned(), "tcp-meow".to_owned()],
            compression: vec!["zstd".to_owned(), "lz4".to_owned()],
            max_batch_bytes: 64 << 20,
            max_in_flight_batches: 1024,
            max_in_flight_bytes: 512 << 20,
            features,
        }
    }
}

impl From<EdgeCapabilities> for rouse_proto::v1::CapabilitiesResponse {
    fn from(caps: EdgeCapabilities) -> Self {
        Self {
            product: caps.product,
            stream_versions: caps.stream_versions,
            transports: caps.transports,
            compression: caps.compression,
            max_batch_bytes: caps.max_batch_bytes,
            max_in_flight_batches: caps.max_in_flight_batches,
            max_in_flight_bytes: caps.max_in_flight_bytes,
            features: caps.features.into_iter().collect(),
        }
    }
}

/// Настройки TLS на слушателях Edge (rustls).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EdgeTlsConfig {
    /// Путь к PEM-файлу сертификата сервера (или цепочки).
    pub cert_path: PathBuf,
    /// Путь к PEM-файлу приватного ключа PKCS#8 / RSA.
    pub key_path: PathBuf,
    /// Опциональный путь к CA для взаимной TLS-аутентификации клиентов (mTLS).
    #[serde(default)]
    pub client_ca_path: Option<PathBuf>,
}

/// Конфигурация Rouse Edge (TOML/YAML).
#[derive(Clone, Serialize, Deserialize)]
pub struct EdgeConfig {
    /// Адрес прослушивания HTTP/1.1 + HTTP/2 (gRPC) + capability endpoint и, без TLS
    /// и отдельного `listen_meow`, также TCP Meow по префиксу `RSM1` (по умолчанию `0.0.0.0:8123`).
    #[serde(default = "default_listen")]
    pub listen: SocketAddr,
    /// Опциональный отдельный адрес `tcp-meow` (`None` по умолчанию: без TLS Meow идёт на `listen`).
    #[serde(default = "default_listen_meow")]
    pub listen_meow: Option<SocketAddr>,
    /// Адрес upstream ClickHouse (только HTTP/HTTPS, по умолчанию `http://127.0.0.1:8124`).
    #[serde(default = "default_upstream")]
    pub upstream: String,
    /// Имя пользователя upstream, если клиент не передал свои учётные данные.
    #[serde(default = "default_upstream_user")]
    pub upstream_username: String,
    /// Пароль upstream.
    #[serde(default)]
    pub upstream_password: String,
    /// Учётная запись ClickHouse для SQL-запросов из стрим-кадров агентов (RouseStream).
    /// `None` или пустая (в т.ч. из пробелов) строка — используется прежний
    /// `upstream_username`/`upstream_password`. На HTTP reverse-proxy не влияет.
    #[serde(default)]
    pub insert_username: Option<String>,
    /// Пароль `insert_username` (передаётся только заголовком `Authorization: Basic ...`).
    #[serde(default)]
    pub insert_password: String,
    /// Учётная запись ClickHouse для системной команды `KILL QUERY ... ASYNC`.
    /// `None` или пустая (в т.ч. из пробелов) строка — используется эффективная учётка
    /// стрим-запросов (`insert_auth` с учётом её fallback на `default_auth`).
    #[serde(default)]
    pub kill_username: Option<String>,
    /// Пароль `kill_username` (только заголовок `Authorization`, никогда не URL query).
    #[serde(default)]
    pub kill_password: String,
    /// Максимум одновременно выполняемых запросов к ClickHouse.
    #[serde(default = "default_max_concurrent")]
    pub max_concurrent_requests: usize,
    /// Максимальное число HTTP-запросов reverse-proxy, ожидающих свободный активный слот
    /// ClickHouse. `0` отключает очередь: при занятых слотах сразу отдаётся `429` + `Retry-After`.
    #[serde(default = "default_max_queued_requests")]
    pub max_queued_requests: usize,
    /// Максимальный размер одного батча.
    #[serde(default = "default_max_batch_bytes")]
    pub max_batch_bytes: usize,
    /// Общий бюджет памяти на буферизуемые тела запросов и стримы.
    #[serde(default = "default_max_buffer_bytes")]
    pub max_buffer_bytes: usize,
    /// Начальный лимит одновременно неподтверждённых батчей в одной сессии RouseStream.
    #[serde(default = "default_max_in_flight_batches")]
    pub max_in_flight_batches: u32,
    /// Начальный лимит байт неподтверждённых батчей в одной сессии RouseStream.
    #[serde(default = "default_max_in_flight_bytes")]
    pub max_in_flight_bytes: u64,
    /// Время ожидания свободного слота ClickHouse перед отказом `429` + `Retry-After`.
    #[serde(default = "default_admission_timeout_ms")]
    pub admission_timeout_ms: u64,
    /// Значение заголовка `Retry-After` (в секундах) при перегрузке.
    #[serde(default = "default_retry_after_secs")]
    pub retry_after_secs: u64,
    /// Таймаут одного запроса к ClickHouse.
    #[serde(default = "default_upstream_timeout_secs")]
    pub upstream_timeout_secs: u64,
    /// Отправлять ли `KILL QUERY ... ASYNC` в ClickHouse при отмене стрима/батча,
    /// обрыве HTTP-запроса клиентом или завершении сессии (по умолчанию `true`).
    /// При `false` локальная отмена задачи на Edge продолжает работать, но в ClickHouse
    /// никакие `KILL QUERY` не уходят (запрос догорает на сервере сам).
    #[serde(default = "default_kill_query_on_cancel")]
    pub kill_query_on_cancel: bool,
    /// Опциональный TLS для клиентских подключений к Edge.
    #[serde(default)]
    pub tls: Option<EdgeTlsConfig>,
    /// Опциональная секция `[otel]` OpenTelemetry-трассировки (по умолчанию `rouse-edge`).
    #[serde(default)]
    pub otel: Option<rouse_telemetry::OtelConfig>,
}

fn default_listen() -> SocketAddr {
    "0.0.0.0:8123".parse().expect("валидный SocketAddr")
}

fn default_listen_meow() -> Option<SocketAddr> {
    None
}

fn default_upstream() -> String {
    "http://127.0.0.1:8124".to_owned()
}

fn default_max_queued_requests() -> usize {
    1024
}

fn default_max_concurrent() -> usize {
    256
}

fn default_max_batch_bytes() -> usize {
    64 << 20
}

fn default_max_buffer_bytes() -> usize {
    512 << 20
}

fn default_max_in_flight_batches() -> u32 {
    1024
}

fn default_max_in_flight_bytes() -> u64 {
    512 << 20
}

fn default_admission_timeout_ms() -> u64 {
    50
}

fn default_retry_after_secs() -> u64 {
    1
}

fn default_upstream_timeout_secs() -> u64 {
    300
}

fn default_kill_query_on_cancel() -> bool {
    true
}

fn default_upstream_user() -> String {
    "default".to_owned()
}

impl std::fmt::Debug for EdgeConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        fn masked(secret: &str) -> &'static str {
            if secret.is_empty() { "" } else { "***" }
        }
        f.debug_struct("EdgeConfig")
            .field("listen", &self.listen)
            .field("listen_meow", &self.listen_meow)
            .field("upstream", &self.upstream)
            .field("upstream_username", &self.upstream_username)
            .field("upstream_password", &masked(&self.upstream_password))
            .field("insert_username", &self.insert_username)
            .field("insert_password", &masked(&self.insert_password))
            .field("kill_username", &self.kill_username)
            .field("kill_password", &masked(&self.kill_password))
            .field("max_concurrent_requests", &self.max_concurrent_requests)
            .field("max_queued_requests", &self.max_queued_requests)
            .field("max_batch_bytes", &self.max_batch_bytes)
            .field("max_buffer_bytes", &self.max_buffer_bytes)
            .field("max_in_flight_batches", &self.max_in_flight_batches)
            .field("max_in_flight_bytes", &self.max_in_flight_bytes)
            .field("admission_timeout_ms", &self.admission_timeout_ms)
            .field("retry_after_secs", &self.retry_after_secs)
            .field("upstream_timeout_secs", &self.upstream_timeout_secs)
            .field("kill_query_on_cancel", &self.kill_query_on_cancel)
            .field("tls", &self.tls)
            .field("otel", &self.otel)
            .finish()
    }
}

impl EdgeConfig {
    /// Возвращает конфигурацию по умолчанию.
    pub fn default_with_upstream(upstream: impl Into<String>) -> Self {
        Self {
            listen: default_listen(),
            listen_meow: default_listen_meow(),
            upstream: upstream.into(),
            upstream_username: default_upstream_user(),
            upstream_password: String::new(),
            insert_username: None,
            insert_password: String::new(),
            kill_username: None,
            kill_password: String::new(),
            max_concurrent_requests: default_max_concurrent(),
            max_queued_requests: default_max_queued_requests(),
            max_batch_bytes: default_max_batch_bytes(),
            max_buffer_bytes: default_max_buffer_bytes(),
            max_in_flight_batches: default_max_in_flight_batches(),
            max_in_flight_bytes: default_max_in_flight_bytes(),
            admission_timeout_ms: default_admission_timeout_ms(),
            retry_after_secs: default_retry_after_secs(),
            upstream_timeout_secs: default_upstream_timeout_secs(),
            kill_query_on_cancel: default_kill_query_on_cancel(),
            tls: None,
            otel: None,
        }
    }

    /// Валидирует ненулевые лимиты, схему upstream и файлы TLS.
    pub fn validate(&self) -> Result<(), String> {
        if self.upstream.trim().is_empty() {
            return Err("upstream не должен быть пустым".to_owned());
        }
        let parsed = reqwest::Url::parse(&self.upstream)
            .map_err(|err| format!("некорректный URL upstream: {err}"))?;
        if !matches!(parsed.scheme(), "http" | "https") || parsed.host_str().is_none() {
            return Err("upstream должен быть HTTP/HTTPS URL с хостом".to_owned());
        }
        if self.is_upstream_self_loop(&parsed) {
            return Err(format!(
                "обнаружена петля: upstream {} указывает на тот же адрес и порт, что и listen {} \
                 (задайте upstream настоящего ClickHouse на другом порту или укажите в listen \
                 конкретный IP внешнего интерфейса, отличный от адреса ClickHouse)",
                self.upstream, self.listen
            ));
        }
        if self.max_concurrent_requests == 0
            || self.max_batch_bytes == 0
            || self.max_buffer_bytes == 0
            || self.max_in_flight_batches == 0
            || self.max_in_flight_bytes == 0
        {
            return Err("лимиты Edge обязаны быть положительными".to_owned());
        }
        if let Some(tls) = &self.tls {
            for path in std::iter::once(&tls.cert_path)
                .chain(std::iter::once(&tls.key_path))
                .chain(tls.client_ca_path.iter())
            {
                if !path.is_file() {
                    return Err(format!("файл TLS {} не существует", path.display()));
                }
            }
        }
        if let Some(otel) = &self.otel {
            validate_otel_config(Some(otel))
                .map_err(|err| format!("некорректная секция [otel]: {err}"))?;
        }
        Ok(())
    }

    /// Загружает и валидирует конфигурацию из TOML или YAML файла.
    pub fn from_path(path: impl AsRef<Path>) -> Result<Self, String> {
        let path = path.as_ref();
        let text = std::fs::read_to_string(path)
            .map_err(|err| format!("чтение {}: {err}", path.display()))?;
        let config: Self = match path
            .extension()
            .and_then(|ext| ext.to_str())
            .unwrap_or("toml")
        {
            "toml" => toml::from_str(&text).map_err(|err| format!("разбор TOML: {err}"))?,
            "yaml" | "yml" => {
                serde_yaml::from_str(&text).map_err(|err| format!("разбор YAML: {err}"))?
            }
            other => return Err(format!("неподдерживаемый формат конфига: {other}")),
        };
        config.validate()?;
        Ok(config)
    }

    /// Петля допустима только если `upstream` попадает ровно в сокет `listen`:
    /// совпадает порт и адрес сокета (либо loopback при wildcard `listen`).
    fn is_upstream_self_loop(&self, parsed: &reqwest::Url) -> bool {
        let Some(upstream_port) = parsed.port_or_known_default() else {
            return false;
        };
        if upstream_port != self.listen.port() {
            return false;
        }
        let raw_host = parsed.host_str().unwrap_or_default();
        let host = raw_host.trim_start_matches('[').trim_end_matches(']');
        let host_ip = host.parse::<std::net::IpAddr>().ok();
        let listen_ip = self.listen.ip();
        let host_is_localhost = host.eq_ignore_ascii_case("localhost");

        host_ip == Some(listen_ip)
            || (listen_ip.is_unspecified()
                && (host_is_localhost || host_ip.is_some_and(|ip| ip.is_loopback())))
            || (host_is_localhost && listen_ip.is_loopback())
    }

    /// Строит описание возможностей с учётом фактически включённых транспортов.
    pub fn capabilities(&self) -> EdgeCapabilities {
        let mut caps = EdgeCapabilities {
            max_batch_bytes: self.max_batch_bytes as u64,
            max_in_flight_batches: self.max_in_flight_batches,
            max_in_flight_bytes: self.max_in_flight_bytes,
            ..EdgeCapabilities::default()
        };
        // Без TLS при listen_meow = None Meow обслуживается на общем сокете `listen`.
        if self.listen_meow.is_none() && self.tls.is_some() {
            caps.transports.retain(|t| t != "tcp-meow");
        }
        caps
    }

    /// Возвращает пример TOML-конфигурации.
    pub fn default_toml_example() -> &'static str {
        include_str!("../examples/edge.toml")
    }

    /// Таймаут ожидания слота admission.
    pub fn admission_timeout(&self) -> Duration {
        Duration::from_millis(self.admission_timeout_ms)
    }
}

/// Проверяет секцию `[otel]` и доступность Cargo-фичи `otel` при включённой трассировке.
///
/// Валидация выполняется без запуска OTLP SDK (в том числе для `--check_config`).
/// При сборке без фичи `otel` включённая секция возвращает
/// [`rouse_telemetry::OtelConfigError::FeatureDisabled`].
pub fn validate_otel_config(
    otel: Option<&rouse_telemetry::OtelConfig>,
) -> Result<(), rouse_telemetry::OtelConfigError> {
    let Some(cfg) = otel else {
        return Ok(());
    };
    cfg.validate()?;
    if cfg.enabled {
        #[cfg(not(feature = "otel"))]
        return Err(rouse_telemetry::OtelConfigError::FeatureDisabled);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn capabilities_and_config_defaults_are_valid() {
        let caps = EdgeCapabilities::default();
        assert_eq!(caps.product, "rouse-edge");
        assert_eq!(caps.transports, vec!["grpc-http2", "tcp-meow"]);
        assert!(caps.max_in_flight_bytes > 0);
        let wire: rouse_proto::v1::CapabilitiesResponse = caps.into();
        assert_eq!(wire.product, "rouse-edge");
        assert!(
            EdgeConfig::default_with_upstream("http://127.0.0.1:8124")
                .validate()
                .is_ok()
        );
        assert!(EdgeConfig::default_with_upstream(" ").validate().is_err());
        assert!(
            EdgeConfig::default_with_upstream("ftp://127.0.0.1")
                .validate()
                .is_err()
        );

        let mut cfg = EdgeConfig::default_with_upstream("http://127.0.0.1:8124");
        assert_eq!(cfg.listen, "0.0.0.0:8123".parse().unwrap());
        assert_eq!(cfg.upstream, "http://127.0.0.1:8124");
        assert_eq!(cfg.listen_meow, None);
        // Без TLS и отдельного listen_meow Meow работает на общем сокете listen.
        assert_eq!(
            cfg.capabilities().transports,
            vec!["grpc-http2", "tcp-meow"]
        );
        cfg.listen_meow = Some("127.0.0.1:0".parse().unwrap());
        assert_eq!(
            cfg.capabilities().transports,
            vec!["grpc-http2", "tcp-meow"]
        );
        cfg.listen_meow = None;
        cfg.tls = Some(EdgeTlsConfig {
            cert_path: "cert.pem".into(),
            key_path: "key.pem".into(),
            client_ca_path: None,
        });
        assert_eq!(cfg.capabilities().transports, vec!["grpc-http2"]);
        cfg.tls = None;

        #[cfg(feature = "otel")]
        assert_eq!(
            cfg.capabilities().features.get("trace_context"),
            Some(&"w3c-v1".to_owned())
        );
        #[cfg(not(feature = "otel"))]
        assert!(!cfg.capabilities().features.contains_key("trace_context"));
    }

    #[test]
    fn upstream_loop_guard_allows_default_different_ports() {
        let cfg = EdgeConfig::default_with_upstream("http://127.0.0.1:8124");
        assert_eq!(cfg.listen, "0.0.0.0:8123".parse().unwrap());
        assert!(cfg.validate().is_ok());
    }

    #[test]
    fn upstream_loop_guard_allows_same_port_on_different_interfaces() {
        let mut cfg = EdgeConfig::default_with_upstream("http://127.0.0.1:8123");
        cfg.listen = "10.0.0.5:8123".parse().unwrap();
        assert!(cfg.validate().is_ok(), "разные интерфейсы — не петля");
    }

    #[test]
    fn upstream_loop_guard_rejects_wildcard_listen_with_loopback_upstream() {
        let mut cfg = EdgeConfig::default_with_upstream("http://127.0.0.1:8123");
        cfg.listen = "0.0.0.0:8123".parse().unwrap();
        let err = cfg.validate().unwrap_err();
        assert!(err.contains("петля"), "{err}");
        cfg.upstream = "http://localhost:8123".to_owned();
        assert!(cfg.validate().is_err());
    }

    #[test]
    fn upstream_loop_guard_rejects_matching_interface_ip() {
        let mut cfg = EdgeConfig::default_with_upstream("http://10.0.0.5:8123");
        cfg.listen = "10.0.0.5:8123".parse().unwrap();
        assert!(cfg.validate().is_err());
        // 127.0.0.1 в listen разрешён (используется тестами), но петля с ним запрещена.
        cfg.listen = "127.0.0.1:8123".parse().unwrap();
        cfg.upstream = "http://localhost:8123".to_owned();
        assert!(cfg.validate().is_err());
    }

    #[test]
    fn toml_omitted_listen_and_upstream_use_defaults() {
        let cfg: EdgeConfig = toml::from_str("upstream_username = \"default\"\n").unwrap();
        assert_eq!(cfg.listen, "0.0.0.0:8123".parse().unwrap());
        assert_eq!(cfg.listen_meow, None);
        assert_eq!(cfg.upstream, "http://127.0.0.1:8124");
        assert!(cfg.kill_query_on_cancel);
        assert!(cfg.validate().is_ok());

        let explicit_false: EdgeConfig = toml::from_str("kill_query_on_cancel = false\n").unwrap();
        assert!(!explicit_false.kill_query_on_cancel);
    }

    #[test]
    fn queue_zero_and_auth_credentials_parse_and_mask_passwords() {
        let cfg: EdgeConfig = toml::from_str(
            r#"
max_queued_requests = 0
upstream_password = "up-secret"
insert_username = "writer"
insert_password = "insert-secret"
kill_username = "killer"
kill_password = "kill-secret"
"#,
        )
        .unwrap();
        assert!(cfg.validate().is_ok(), "max_queued_requests = 0 валиден");
        assert_eq!(cfg.max_queued_requests, 0);
        let debug = format!("{cfg:?}");
        for secret in ["up-secret", "insert-secret", "kill-secret"] {
            assert!(!debug.contains(secret), "пароль утёк в Debug: {debug}");
        }
        assert!(debug.contains("***"));
        assert!(debug.contains("writer"));

        let default_cfg: EdgeConfig = toml::from_str("").unwrap();
        assert_eq!(default_cfg.max_queued_requests, 1024);
        assert_eq!(default_cfg.insert_username, None);
        assert_eq!(default_cfg.kill_username, None);
    }

    #[test]
    fn example_toml_parses_and_validates() {
        let config: EdgeConfig = toml::from_str(EdgeConfig::default_toml_example()).unwrap();
        assert!(config.validate().is_ok());
        assert_eq!(config.max_concurrent_requests, 256);
        assert_eq!(config.max_queued_requests, 1024);
        assert_eq!(config.insert_username, None);
        assert_eq!(config.kill_username, None);
        assert_eq!(config.listen, "0.0.0.0:8123".parse().unwrap());
        assert_eq!(config.upstream, "http://127.0.0.1:8124");
        assert!(config.listen_meow.is_none());
        assert!(config.otel.is_none());
    }

    #[test]
    fn otel_section_is_validated_without_starting_sdk() {
        let toml_cfg = r#"
upstream = "http://127.0.0.1:8124"
[otel]
enabled = true
service_name = "rouse-edge"
"#;
        let cfg: EdgeConfig = toml::from_str(toml_cfg).unwrap();
        #[cfg(feature = "otel")]
        assert!(cfg.validate().is_ok());
        let otel = cfg.otel.as_ref().unwrap();
        assert_eq!(otel.effective_service_name("rouse-edge"), "rouse-edge");
        assert!(otel.validate().is_ok());
        #[cfg(feature = "otel")]
        assert!(validate_otel_config(Some(otel)).is_ok());
        #[cfg(not(feature = "otel"))]
        {
            assert!(matches!(
                validate_otel_config(Some(otel)),
                Err(rouse_telemetry::OtelConfigError::FeatureDisabled)
            ));
            let err = cfg.validate().unwrap_err();
            assert!(err.contains("Cargo-фичи `otel`"), "{err}");
            assert!(matches!(
                rouse_telemetry::OtelGuard::init(Some(otel), "rouse-edge"),
                Err(rouse_telemetry::OtelError::Config(
                    rouse_telemetry::OtelConfigError::FeatureDisabled
                ))
            ));
        }

        let disabled = r#"
upstream = "http://127.0.0.1:8124"
[otel]
enabled = false
"#;
        let cfg: EdgeConfig = toml::from_str(disabled).unwrap();
        assert!(cfg.validate().is_ok());

        let bad_ratio = r#"
upstream = "http://127.0.0.1:8124"
[otel]
sample_ratio = 1.5
"#;
        let cfg: EdgeConfig = toml::from_str(bad_ratio).unwrap();
        assert!(cfg.validate().is_err());
    }
}
