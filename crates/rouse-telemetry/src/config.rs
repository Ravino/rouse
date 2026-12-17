//! DTO конфигурации OpenTelemetry-трассировки, доступное без OTel SDK.

use std::time::Duration;

use serde::{Deserialize, Serialize};
use thiserror::Error;
use url::Url;

/// Максимальная длительность одного экспорта (60 с).
pub const MAX_EXPORT_TIMEOUT: Duration = Duration::from_secs(60);
/// Максимальное время graceful shutdown провайдера (30 с).
pub const MAX_SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(30);
/// Максимальная длина `service.name` в байтах.
pub const MAX_SERVICE_NAME_BYTES: usize = 128;

/// Поддерживаемый протокол экспорта OTLP.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "lowercase")]
pub enum OtelProtocol {
    /// OTLP поверх gRPC (tonic 0.14).
    #[default]
    Grpc,
}

/// Конфигурация секции `[otel]` в Agent/Edge.
///
/// Секция опциональна: отсутствие секции выключает трассировку, а её присутствие
/// включает при `enabled = true` (значение по умолчанию).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct OtelConfig {
    /// Включена ли трассировка внутри присутствующей секции `[otel]`.
    pub enabled: bool,
    /// Абсолютный URL OTLP/gRPC коллектора (`http://` или `https://`).
    pub endpoint: String,
    /// Протокол экспорта (поддерживается только `grpc`).
    pub protocol: OtelProtocol,
    /// Имя сервиса; при `None` используется имя бинарника.
    pub service_name: Option<String>,
    /// Доля сэмплирования новых root-трассировок в диапазоне `[0.0, 1.0]`.
    pub sample_ratio: f64,
    /// Ёмкость очереди `BatchSpanProcessor` (переполнение отбрасывает spans).
    pub max_queue_size: usize,
    /// Максимальный размер одного батча экспорта.
    pub max_export_batch_size: usize,
    /// Период фонового экспорта в миллисекундах.
    pub scheduled_delay_ms: u64,
    /// Таймаут одного OTLP-запроса в миллисекундах (до 60 000).
    pub export_timeout_ms: u64,
    /// Таймаут graceful shutdown провайдера в миллисекундах (до 30 000).
    pub shutdown_timeout_ms: u64,
}

impl Default for OtelConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            endpoint: "http://127.0.0.1:4317".to_owned(),
            protocol: OtelProtocol::Grpc,
            service_name: None,
            sample_ratio: 1.0,
            max_queue_size: 2048,
            max_export_batch_size: 512,
            scheduled_delay_ms: 1000,
            export_timeout_ms: 2000,
            shutdown_timeout_ms: 2000,
        }
    }
}

impl OtelConfig {
    /// Валидирует все параметры секции независимо от наличия Cargo-фичи `otel`.
    pub fn validate(&self) -> Result<(), OtelConfigError> {
        validate_endpoint(&self.endpoint)?;
        if !self.sample_ratio.is_finite() || !(0.0..=1.0).contains(&self.sample_ratio) {
            return Err(OtelConfigError::InvalidSampleRatio(self.sample_ratio));
        }
        if self.max_queue_size == 0 {
            return Err(OtelConfigError::InvalidQueueSize);
        }
        if self.max_export_batch_size == 0 || self.max_export_batch_size > self.max_queue_size {
            return Err(OtelConfigError::InvalidBatchSize {
                batch: self.max_export_batch_size,
                queue: self.max_queue_size,
            });
        }
        if self.scheduled_delay_ms == 0 {
            return Err(OtelConfigError::InvalidScheduledDelay);
        }
        let export_timeout = Duration::from_millis(self.export_timeout_ms);
        if export_timeout.is_zero() || export_timeout > MAX_EXPORT_TIMEOUT {
            return Err(OtelConfigError::InvalidExportTimeout(
                self.export_timeout_ms,
            ));
        }
        let shutdown_timeout = Duration::from_millis(self.shutdown_timeout_ms);
        if shutdown_timeout.is_zero() || shutdown_timeout > MAX_SHUTDOWN_TIMEOUT {
            return Err(OtelConfigError::InvalidShutdownTimeout(
                self.shutdown_timeout_ms,
            ));
        }
        if let Some(name) = self.service_name.as_deref() {
            validate_service_name(name)?;
        }
        Ok(())
    }

    /// Возвращает `service.name` или переданное имя бинарника по умолчанию.
    pub fn effective_service_name<'a>(&'a self, fallback: &'a str) -> &'a str {
        self.service_name.as_deref().unwrap_or(fallback)
    }

    /// Таймаут graceful shutdown провайдера.
    pub const fn shutdown_timeout(&self) -> Duration {
        Duration::from_millis(self.shutdown_timeout_ms)
    }
}

/// Валидирует `service.name`: непустое, до 128 байт, без управляющих символов.
pub fn validate_service_name(name: &str) -> Result<(), OtelConfigError> {
    if name.is_empty() || name.len() > MAX_SERVICE_NAME_BYTES {
        return Err(OtelConfigError::InvalidServiceName(
            "длина должна быть от 1 до 128 байт",
        ));
    }
    if name.chars().any(char::is_control) {
        return Err(OtelConfigError::InvalidServiceName(
            "управляющие символы запрещены",
        ));
    }
    Ok(())
}

fn validate_endpoint(endpoint: &str) -> Result<(), OtelConfigError> {
    let url =
        Url::parse(endpoint).map_err(|_| OtelConfigError::InvalidEndpoint(endpoint.into()))?;
    if url.scheme() != "http" && url.scheme() != "https" {
        return Err(OtelConfigError::InvalidEndpoint(endpoint.into()));
    }
    if url.host_str().is_none_or(str::is_empty) {
        return Err(OtelConfigError::InvalidEndpoint(endpoint.into()));
    }
    if !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
    {
        return Err(OtelConfigError::InvalidEndpoint(endpoint.into()));
    }
    Ok(())
}

/// Ошибки валидации и инициализации конфигурации OpenTelemetry.
#[derive(Debug, Clone, PartialEq, Error)]
pub enum OtelConfigError {
    /// Endpoint не является абсолютным `http`/`https` URL без userinfo/query/fragment.
    #[error("некорректный OTLP endpoint: {0}")]
    InvalidEndpoint(String),
    /// `sample_ratio` не является конечным числом в диапазоне `[0.0, 1.0]`.
    #[error("некорректный sample_ratio: {0} (ожидается конечное число в [0.0, 1.0])")]
    InvalidSampleRatio(f64),
    /// Размер очереди равен нулю.
    #[error("max_queue_size должен быть больше 0")]
    InvalidQueueSize,
    /// Размер батча равен нулю или превышает ёмкость очереди.
    #[error("некорректный max_export_batch_size={batch} при max_queue_size={queue}")]
    InvalidBatchSize {
        /// Запрошенный размер батча.
        batch: usize,
        /// Ёмкость очереди.
        queue: usize,
    },
    /// Нулевой период экспорта.
    #[error("scheduled_delay_ms должен быть больше 0")]
    InvalidScheduledDelay,
    /// Таймаут экспорта равен нулю или превышает 60 секунд.
    #[error("некорректный export_timeout_ms: {0} (ожидается 1..=60000)")]
    InvalidExportTimeout(u64),
    /// Таймаут shutdown равен нулю или превышает 30 секунд.
    #[error("некорректный shutdown_timeout_ms: {0} (ожидается 1..=30000)")]
    InvalidShutdownTimeout(u64),
    /// Некорректное имя сервиса.
    #[error("некорректный service_name: {0}")]
    InvalidServiceName(&'static str),
    /// Секция `[otel]` включена, но бинарник собран без Cargo-фичи `otel`.
    #[error("секция [otel] включена, но бинарник собран без Cargo-фичи `otel`")]
    FeatureDisabled,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults_match_architect_spec() {
        let cfg = OtelConfig::default();
        assert!(cfg.enabled);
        assert_eq!(cfg.endpoint, "http://127.0.0.1:4317");
        assert_eq!(cfg.protocol, OtelProtocol::Grpc);
        assert_eq!(cfg.service_name, None);
        assert_eq!(cfg.effective_service_name("rouse-agent"), "rouse-agent");
        assert_eq!(cfg.sample_ratio, 1.0);
        assert_eq!(cfg.max_queue_size, 2048);
        assert_eq!(cfg.max_export_batch_size, 512);
        assert_eq!(cfg.scheduled_delay_ms, 1000);
        assert_eq!(cfg.export_timeout_ms, 2000);
        assert_eq!(cfg.shutdown_timeout_ms, 2000);
        cfg.validate().unwrap();
    }

    #[test]
    fn partial_toml_section_uses_defaults() {
        let cfg: OtelConfig = toml::from_str("sample_ratio = 0.25").unwrap();
        assert_eq!(cfg.sample_ratio, 0.25);
        assert_eq!(cfg.endpoint, "http://127.0.0.1:4317");
        cfg.validate().unwrap();

        let disabled: OtelConfig = toml::from_str("enabled = false").unwrap();
        assert!(!disabled.enabled);

        let unknown_protocol = toml::from_str::<OtelConfig>("protocol = \"http\"");
        assert!(unknown_protocol.is_err());
    }

    #[test]
    fn rejects_invalid_endpoints() {
        for bad in [
            "127.0.0.1:4317",
            "ftp://127.0.0.1:4317",
            "http://",
            "http://user:pass@127.0.0.1:4317",
            "http://user@127.0.0.1:4317",
            "http://127.0.0.1:4317?foo=bar",
            "http://127.0.0.1:4317#frag",
            "not a url",
        ] {
            let cfg = OtelConfig {
                endpoint: bad.to_owned(),
                ..OtelConfig::default()
            };
            assert!(
                matches!(cfg.validate(), Err(OtelConfigError::InvalidEndpoint(_))),
                "{bad}"
            );
        }
        for good in [
            "http://127.0.0.1:4317",
            "https://otel.example.com:4317",
            "https://otel.example.com",
        ] {
            OtelConfig {
                endpoint: good.to_owned(),
                ..OtelConfig::default()
            }
            .validate()
            .unwrap();
        }
    }

    #[test]
    fn rejects_invalid_ratio_queue_timeouts_and_service_name() {
        for ratio in [-0.1, 1.01, f64::NAN, f64::INFINITY] {
            let cfg = OtelConfig {
                sample_ratio: ratio,
                ..OtelConfig::default()
            };
            assert!(matches!(
                cfg.validate(),
                Err(OtelConfigError::InvalidSampleRatio(_))
            ));
        }
        assert!(
            OtelConfig {
                max_queue_size: 0,
                ..OtelConfig::default()
            }
            .validate()
            .is_err()
        );
        assert!(
            OtelConfig {
                max_queue_size: 100,
                max_export_batch_size: 101,
                ..OtelConfig::default()
            }
            .validate()
            .is_err()
        );
        assert!(
            OtelConfig {
                max_export_batch_size: 0,
                ..OtelConfig::default()
            }
            .validate()
            .is_err()
        );
        assert!(
            OtelConfig {
                scheduled_delay_ms: 0,
                ..OtelConfig::default()
            }
            .validate()
            .is_err()
        );
        assert!(
            OtelConfig {
                export_timeout_ms: 60_001,
                ..OtelConfig::default()
            }
            .validate()
            .is_err()
        );
        assert!(
            OtelConfig {
                shutdown_timeout_ms: 30_001,
                ..OtelConfig::default()
            }
            .validate()
            .is_err()
        );
        for bad_name in ["".to_owned(), "a\nb".into(), "x".repeat(129)] {
            let cfg = OtelConfig {
                service_name: Some(bad_name),
                ..OtelConfig::default()
            };
            assert!(matches!(
                cfg.validate(),
                Err(OtelConfigError::InvalidServiceName(_))
            ));
        }
    }
}
