//! Публичная конфигурация Kafka pull-источника без типов `rdkafka`/librdkafka наружу.

use std::fmt;
use std::time::Duration;

use crate::kafka::KafkaSourceError;

use crate::sr_config::KafkaSchemaRegistryConfig;

/// Механизм SASL-аутентификации.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KafkaSaslMechanism {
    /// SASL/PLAIN (передача учётных данных в открытом виде внутри SASL; рекомендуется только поверх TLS).
    Plain,
    /// SASL/SCRAM-SHA-256.
    ScramSha256,
    /// SASL/SCRAM-SHA-512.
    ScramSha512,
}

impl KafkaSaslMechanism {
    pub(crate) const fn as_str(self) -> &'static str {
        match self {
            Self::Plain => "PLAIN",
            Self::ScramSha256 => "SCRAM-SHA-256",
            Self::ScramSha512 => "SCRAM-SHA-512",
        }
    }
}

/// Политика начального смещения при отсутствии сохранённого offset в consumer group.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KafkaAutoOffsetReset {
    /// Читать с начала топика (`earliest`), если закоммиченного offset ещё нет.
    Earliest,
    /// Читать только новые записи (`latest`), если закоммиченного offset ещё нет.
    Latest,
    /// Не перемещать позицию автоматически (`none`): отсутствие offset считается ошибкой брокера.
    None,
}

impl KafkaAutoOffsetReset {
    pub(crate) const fn as_str(self) -> &'static str {
        match self {
            Self::Earliest => "earliest",
            Self::Latest => "latest",
            Self::None => "none",
        }
    }
}

/// Параметры защищённого подключения к брокерам Kafka.
#[derive(Clone, PartialEq, Eq)]
pub enum KafkaSecurityConfig {
    /// Открытое соединение без TLS и SASL.
    Plaintext,
    /// SASL поверх открытого TCP (`SASL_PLAINTEXT`).
    SaslPlaintext {
        /// Механизм аутентификации.
        mechanism: KafkaSaslMechanism,
        /// Имя пользователя.
        username: String,
        /// Пароль.
        password: String,
    },
    /// SASL поверх TLS (`SASL_SSL`).
    SaslSsl {
        /// Механизм аутентификации.
        mechanism: KafkaSaslMechanism,
        /// Имя пользователя.
        username: String,
        /// Пароль.
        password: String,
        /// Дополнительный корневой CA в формате PEM (если `None` — системное хранилище CA).
        ca_pem: Option<String>,
    },
    /// Только TLS (`SSL`) с взаимной проверкой сертификата брокера.
    Ssl {
        /// Дополнительный корневой CA в формате PEM.
        ca_pem: Option<String>,
    },
}

impl fmt::Debug for KafkaSecurityConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Plaintext => f.write_str("Plaintext"),
            Self::SaslPlaintext { mechanism, .. } => f
                .debug_struct("SaslPlaintext")
                .field("mechanism", mechanism)
                .field("credentials", &"<redacted>")
                .finish(),
            Self::SaslSsl {
                mechanism, ca_pem, ..
            } => f
                .debug_struct("SaslSsl")
                .field("mechanism", mechanism)
                .field("has_custom_ca", &ca_pem.is_some())
                .field("credentials", &"<redacted>")
                .finish(),
            Self::Ssl { ca_pem } => f
                .debug_struct("Ssl")
                .field("has_custom_ca", &ca_pem.is_some())
                .finish(),
        }
    }
}

/// Лимиты неподтверждённых (in-flight) записей и байт для lag backpressure.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct KafkaLagLimits {
    /// Максимум записей, переданных агенту и ожидающих commit offset.
    pub max_in_flight_records: usize,
    /// Максимум суммарного размера payload in-flight записей в байтах.
    pub max_in_flight_bytes: u64,
    /// Порог входа в lag backpressure в процентах от лимитов (80 по умолчанию).
    pub high_watermark_pct: u8,
    /// Порог выхода из lag backpressure в процентах от лимитов (50 по умолчанию).
    pub low_watermark_pct: u8,
    /// Ёмкость bounded-канала событий между consumer actor и потребителем `KafkaSource`.
    pub channel_capacity: usize,
}

impl Default for KafkaLagLimits {
    fn default() -> Self {
        Self {
            max_in_flight_records: 10_000,
            max_in_flight_bytes: 128 << 20,
            high_watermark_pct: 80,
            low_watermark_pct: 50,
            channel_capacity: 128,
        }
    }
}

/// Ограничения сборки одной порции записей из Kafka.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct KafkaBatchLimits {
    /// Максимум записей в одном событии `KafkaSourceEvent::Records`.
    pub max_records: usize,
    /// Максимум суммарного размера payload в одной порции (ключи и заголовки не учитываются).
    pub max_bytes: usize,
    /// Максимальное время ожидания наполнения порции перед отправкой неполной.
    pub max_wait: Duration,
}

impl Default for KafkaBatchLimits {
    fn default() -> Self {
        Self {
            max_records: 512,
            max_bytes: 4 << 20,
            max_wait: Duration::from_millis(20),
        }
    }
}

/// Конфигурация реализации [`KafkaSource`](crate::kafka::KafkaSource) на `rdkafka`.
///
/// `enable.auto.commit` и `enable.auto.offset.store` всегда выставляются в `false`:
/// offsets подтверждаются вручную через [`KafkaSource::commit_offsets`](crate::kafka::KafkaSource::commit_offsets)
/// после durable записи микробатча в WAL.
#[derive(Debug, Clone)]
pub struct KafkaRdkafkaConfig {
    /// Список адресов брокеров через запятую (`host1:9092,host2:9092`).
    pub bootstrap_servers: String,
    /// Идентификатор consumer group.
    pub group_id: String,
    /// Подписка на топики.
    pub topics: Vec<String>,
    /// Клиентский идентификатор для диагностики на брокере.
    pub client_id: String,
    /// Настройки TLS/SASL.
    pub security: KafkaSecurityConfig,
    /// Политика начального смещения при отсутствии committed offset.
    pub auto_offset_reset: KafkaAutoOffsetReset,
    /// Таймаут сессии consumer group (`session.timeout.ms`).
    pub session_timeout: Duration,
    /// Максимальный интервал между опросами (`max.poll.interval.ms`).
    pub max_poll_interval: Duration,
    /// Максимальное время ожидания решения агента по отозванным партициям до принудительного unassign.
    pub revocation_timeout: Duration,
    /// Таймаут синхронного ожидания ручного commit offset.
    pub commit_timeout: Duration,
    /// Лимиты in-flight данных и гистерезис backpressure.
    pub lag_limits: KafkaLagLimits,
    /// Параметры формирования порций записей.
    pub batch_limits: KafkaBatchLimits,
    /// Подключение к Confluent/Redpanda Schema Registry (по умолчанию выключено).
    pub schema_registry: Option<KafkaSchemaRegistryConfig>,
}

impl KafkaRdkafkaConfig {
    /// Создаёт конфигурацию с безопасными значениями по умолчанию.
    pub fn new(
        bootstrap_servers: impl Into<String>,
        group_id: impl Into<String>,
        topics: Vec<String>,
    ) -> Self {
        Self {
            bootstrap_servers: bootstrap_servers.into(),
            group_id: group_id.into(),
            topics,
            client_id: "rouse-agent".to_owned(),
            security: KafkaSecurityConfig::Plaintext,
            auto_offset_reset: KafkaAutoOffsetReset::Earliest,
            session_timeout: Duration::from_secs(30),
            max_poll_interval: Duration::from_secs(300),
            revocation_timeout: Duration::from_secs(10),
            commit_timeout: Duration::from_secs(15),
            lag_limits: KafkaLagLimits::default(),
            batch_limits: KafkaBatchLimits::default(),
            schema_registry: None,
        }
    }

    /// Собирает конфигурацию consumer'а из записи `[[kafka_pull]]` файла агента.
    ///
    /// Общая точка сборки для боевого запуска `RdkafkaKafkaSource` и офлайн-проверки
    /// `validate()` без создания consumer'а и обращений к брокеру.
    pub fn from_pull_entry(entry: &crate::config::KafkaPullEntryConfig) -> Self {
        use crate::config::{
            KafkaAutoOffsetResetConfig, KafkaSaslMechanismConfig, KafkaSecurityConfigDto,
        };

        let mut cfg = Self::new(
            entry.bootstrap_servers.clone(),
            entry.group_id.clone(),
            entry.topics.clone(),
        );
        cfg.client_id = entry.client_id.clone();
        cfg.auto_offset_reset = match entry.auto_offset_reset {
            KafkaAutoOffsetResetConfig::Earliest => KafkaAutoOffsetReset::Earliest,
            KafkaAutoOffsetResetConfig::Latest => KafkaAutoOffsetReset::Latest,
            KafkaAutoOffsetResetConfig::None => KafkaAutoOffsetReset::None,
        };
        cfg.session_timeout = Duration::from_millis(entry.session_timeout_ms);
        cfg.max_poll_interval = Duration::from_millis(entry.max_poll_interval_ms);
        cfg.revocation_timeout = Duration::from_millis(entry.revocation_timeout_ms);
        cfg.commit_timeout = Duration::from_millis(entry.commit_timeout_ms);
        cfg.lag_limits.max_in_flight_records = entry.lag_limits.max_in_flight_records;
        cfg.lag_limits.max_in_flight_bytes = entry.lag_limits.max_in_flight_bytes;
        cfg.lag_limits.high_watermark_pct = entry.lag_limits.high_watermark_pct;
        cfg.lag_limits.low_watermark_pct = entry.lag_limits.low_watermark_pct;
        cfg.lag_limits.channel_capacity = entry.lag_limits.channel_capacity;
        cfg.batch_limits.max_records = entry.batch_limits.max_records;
        cfg.batch_limits.max_bytes = entry.batch_limits.max_bytes;
        cfg.batch_limits.max_wait = Duration::from_millis(entry.batch_limits.max_wait_ms);
        let to_mechanism = |m: KafkaSaslMechanismConfig| match m {
            KafkaSaslMechanismConfig::Plain => KafkaSaslMechanism::Plain,
            KafkaSaslMechanismConfig::ScramSha256 => KafkaSaslMechanism::ScramSha256,
            KafkaSaslMechanismConfig::ScramSha512 => KafkaSaslMechanism::ScramSha512,
        };
        cfg.security = match &entry.security {
            KafkaSecurityConfigDto::Plaintext => KafkaSecurityConfig::Plaintext,
            KafkaSecurityConfigDto::SaslPlaintext {
                mechanism,
                username,
                password,
            } => KafkaSecurityConfig::SaslPlaintext {
                mechanism: to_mechanism(*mechanism),
                username: username.clone(),
                password: password.clone(),
            },
            KafkaSecurityConfigDto::SaslSsl {
                mechanism,
                username,
                password,
                ca_pem,
            } => KafkaSecurityConfig::SaslSsl {
                mechanism: to_mechanism(*mechanism),
                username: username.clone(),
                password: password.clone(),
                ca_pem: ca_pem.clone(),
            },
            KafkaSecurityConfigDto::Ssl { ca_pem } => KafkaSecurityConfig::Ssl {
                ca_pem: ca_pem.clone(),
            },
        };
        cfg
    }

    pub(crate) fn validate(&self) -> Result<(), KafkaSourceError> {
        if self.bootstrap_servers.trim().is_empty() {
            return Err(KafkaSourceError::Broker(
                "bootstrap_servers не должен быть пустым".to_owned(),
            ));
        }
        if self.group_id.is_empty()
            || self.topics.is_empty()
            || self.topics.iter().any(String::is_empty)
        {
            return Err(KafkaSourceError::Broker(
                "group_id и список topics обязательны".to_owned(),
            ));
        }
        if self.lag_limits.max_in_flight_records == 0
            || self.lag_limits.max_in_flight_bytes == 0
            || self.lag_limits.channel_capacity == 0
        {
            return Err(KafkaSourceError::Broker(
                "лимиты lag backpressure и channel_capacity должны быть положительными".to_owned(),
            ));
        }
        if self.lag_limits.high_watermark_pct == 0
            || self.lag_limits.high_watermark_pct > 100
            || self.lag_limits.low_watermark_pct >= self.lag_limits.high_watermark_pct
        {
            return Err(KafkaSourceError::Broker(
                "требуется 0 < low_watermark_pct < high_watermark_pct <= 100".to_owned(),
            ));
        }
        if self.batch_limits.max_records == 0
            || self.batch_limits.max_bytes == 0
            || self.batch_limits.max_wait.is_zero()
        {
            return Err(KafkaSourceError::Broker(
                "параметры batch_limits должны быть положительными".to_owned(),
            ));
        }
        if self.revocation_timeout.is_zero() || self.commit_timeout.is_zero() {
            return Err(KafkaSourceError::Broker(
                "revocation_timeout и commit_timeout должны быть положительными".to_owned(),
            ));
        }
        if self.revocation_timeout >= self.max_poll_interval {
            return Err(KafkaSourceError::Broker(
                "revocation_timeout должен быть меньше max_poll_interval".to_owned(),
            ));
        }
        if let Some(registry) = &self.schema_registry {
            registry.validate().map_err(KafkaSourceError::Broker)?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn security_debug_redacts_passwords_and_validates_watermarks() {
        let security = KafkaSecurityConfig::SaslSsl {
            mechanism: KafkaSaslMechanism::ScramSha256,
            username: "agent".to_owned(),
            password: "super-secret".to_owned(),
            ca_pem: None,
        };
        let rendered = format!("{security:?}");
        assert!(!rendered.contains("super-secret"));
        assert!(rendered.contains("<redacted>"));

        let mut cfg = KafkaRdkafkaConfig::new("127.0.0.1:9092", "group", vec!["events".into()]);
        assert!(cfg.validate().is_ok());
        cfg.lag_limits.low_watermark_pct = 90;
        cfg.lag_limits.high_watermark_pct = 80;
        assert!(cfg.validate().is_err());
        cfg.lag_limits.low_watermark_pct = 50;
        cfg.revocation_timeout = cfg.max_poll_interval;
        assert!(cfg.validate().is_err());
    }
}
