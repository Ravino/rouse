//! Публичная конфигурация Kafka pull-источника без типов `rdkafka`/librdkafka наружу.

use std::fmt;
use std::net::IpAddr;
use std::time::Duration;

use crate::kafka::KafkaSourceError;

/// Формат Confluent wire framing для value-записей Kafka.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum KafkaSchemaWireFormat {
    /// Не разбирать wire-префикс: только `x-rouse-schema-id` и схема по умолчанию.
    Off,
    /// Разбирать `0x00 + u32 BE` при первом нулевом байте; иначе fallback на header/snapshot.
    #[default]
    Auto,
    /// Требовать валидный Confluent-заголовок в каждой записи.
    Required,
}

/// Стратегия вычисления имени subject Schema Registry из топика и/или имени записи.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum KafkaSubjectNameStrategy {
    /// `<topic>-value` (или `<topic>-key` для ключа).
    #[default]
    TopicName,
    /// Полное имя Avro-записи / Protobuf-сообщения или непустой `title` JSON Schema.
    RecordName,
    /// `<topic>-<record-name>` без суффикса `-value`.
    TopicRecordName,
}

/// Basic-аутентификация клиента Schema Registry.
#[derive(Clone, PartialEq, Eq)]
pub struct KafkaSchemaRegistryBasicAuth {
    /// Имя пользователя.
    pub username: String,
    /// Пароль (не выводится в `Debug`).
    pub password: String,
}

impl fmt::Debug for KafkaSchemaRegistryBasicAuth {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("KafkaSchemaRegistryBasicAuth")
            .field("username", &self.username)
            .field("password", &"<redacted>")
            .finish()
    }
}

/// Настройки подключения к Confluent/Redpanda Schema Registry (startup-only).
#[derive(Clone, PartialEq, Eq)]
pub struct KafkaSchemaRegistryConfig {
    /// Базовый URL реестра (`http://` или `https://`, возможен path prefix, без query/fragment).
    pub url: String,
    /// Опциональная Basic-аутентификация (по plaintext HTTP разрешена только на loopback).
    pub basic_auth: Option<KafkaSchemaRegistryBasicAuth>,
    /// Дополнительный корневой CA в PEM для rustls.
    pub ca_pem: Option<String>,
    /// Таймаут установки соединения.
    pub connect_timeout: Duration,
    /// Общий таймаут HTTP-запроса.
    pub request_timeout: Duration,
    /// Максимум попыток для временных ошибок (`1..=10`).
    pub max_attempts: u32,
    /// Начальный backoff между попытками.
    pub retry_initial_backoff: Duration,
    /// Максимальный backoff и предел `Retry-After`.
    pub retry_max_backoff: Duration,
    /// Ограничение параллельных HTTP-запросов.
    pub max_concurrent_requests: usize,
    /// Стратегия именования subject.
    pub subject_name_strategy: KafkaSubjectNameStrategy,
    /// Режим разбора Confluent wire format.
    pub wire_format: KafkaSchemaWireFormat,
    /// Имя Kafka-заголовка с десятичным ID схемы.
    pub schema_id_header: String,
    /// Максимум записей в LRU raw-схем.
    pub cache_max_entries: usize,
    /// Общий лимит приблизительного размера raw LRU в байтах.
    pub cache_max_bytes: usize,
    /// Максимум скомпилированных remote-декодеров на движок.
    pub decoder_cache_max_entries: usize,
    /// TTL negative-кэша `NotFound` (ноль отключает negative-кэш).
    pub negative_cache_ttl: Duration,
    /// Максимальный размер тела HTTP-ответа в байтах.
    pub max_response_bytes: usize,
    /// Максимальный размер текста одной схемы в байтах.
    pub max_schema_bytes: usize,
    /// Максимальная глубина графа references.
    pub max_reference_depth: usize,
    /// Максимум суммарного числа references на resolution.
    pub max_references: usize,
    /// Максимум суммарного размера схемы и references на resolution в байтах.
    pub max_total_schema_bytes: usize,
}

impl Default for KafkaSchemaRegistryConfig {
    fn default() -> Self {
        Self {
            url: "http://127.0.0.1:8081".to_owned(),
            basic_auth: None,
            ca_pem: None,
            connect_timeout: Duration::from_millis(3_000),
            request_timeout: Duration::from_millis(10_000),
            max_attempts: 3,
            retry_initial_backoff: Duration::from_millis(100),
            retry_max_backoff: Duration::from_secs(2),
            max_concurrent_requests: 4,
            subject_name_strategy: KafkaSubjectNameStrategy::TopicName,
            wire_format: KafkaSchemaWireFormat::Auto,
            schema_id_header: "x-rouse-schema-id".to_owned(),
            cache_max_entries: 1_024,
            cache_max_bytes: 64 << 20,
            decoder_cache_max_entries: 1_024,
            negative_cache_ttl: Duration::from_secs(5),
            max_response_bytes: 4 << 20,
            max_schema_bytes: 1 << 20,
            max_reference_depth: 8,
            max_references: 64,
            max_total_schema_bytes: 8 << 20,
        }
    }
}

impl fmt::Debug for KafkaSchemaRegistryConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("KafkaSchemaRegistryConfig")
            .field("url", &self.url)
            .field("basic_auth", &self.basic_auth)
            .field("has_custom_ca", &self.ca_pem.is_some())
            .field("connect_timeout", &self.connect_timeout)
            .field("request_timeout", &self.request_timeout)
            .field("max_attempts", &self.max_attempts)
            .field("retry_initial_backoff", &self.retry_initial_backoff)
            .field("retry_max_backoff", &self.retry_max_backoff)
            .field("max_concurrent_requests", &self.max_concurrent_requests)
            .field("subject_name_strategy", &self.subject_name_strategy)
            .field("wire_format", &self.wire_format)
            .field("schema_id_header", &self.schema_id_header)
            .field("cache_max_entries", &self.cache_max_entries)
            .field("cache_max_bytes", &self.cache_max_bytes)
            .field("decoder_cache_max_entries", &self.decoder_cache_max_entries)
            .field("negative_cache_ttl", &self.negative_cache_ttl)
            .field("max_response_bytes", &self.max_response_bytes)
            .field("max_schema_bytes", &self.max_schema_bytes)
            .field("max_reference_depth", &self.max_reference_depth)
            .field("max_references", &self.max_references)
            .field("max_total_schema_bytes", &self.max_total_schema_bytes)
            .finish()
    }
}

impl KafkaSchemaRegistryConfig {
    /// Проверяет согласованность параметров и безопасность Basic-аутентификации.
    pub fn validate(&self) -> Result<(), String> {
        let parsed = reqwest::Url::parse(&self.url)
            .map_err(|err| format!("некорректный schema_registry.url: {err}"))?;
        if parsed.scheme() != "http" && parsed.scheme() != "https" {
            return Err("schema_registry.url должен использовать схему http или https".to_owned());
        }
        if parsed.query().is_some() || parsed.fragment().is_some() {
            return Err("schema_registry.url не должен содержать query или fragment".to_owned());
        }
        let host = parsed
            .host_str()
            .ok_or_else(|| "schema_registry.url должен содержать host".to_owned())?;
        if self.basic_auth.is_some() && parsed.scheme() == "http" {
            let is_loopback = host.eq_ignore_ascii_case("localhost")
                || host
                    .trim_matches(['[', ']'])
                    .parse::<IpAddr>()
                    .is_ok_and(|ip| ip.is_loopback());
            if !is_loopback {
                return Err(
                    "Basic-аутентификация по plaintext HTTP разрешена только на loopback"
                        .to_owned(),
                );
            }
        }
        if self.connect_timeout.is_zero() || self.request_timeout.is_zero() {
            return Err("таймауты schema_registry должны быть > 0".to_owned());
        }
        if !(1..=10).contains(&self.max_attempts) {
            return Err("schema_registry.max_attempts должен быть в диапазоне 1..=10".to_owned());
        }
        if self.retry_initial_backoff.is_zero()
            || self.retry_max_backoff < self.retry_initial_backoff
        {
            return Err(
                "требуется retry_initial_backoff > 0 и retry_max_backoff >= initial".to_owned(),
            );
        }
        if self.max_concurrent_requests == 0
            || self.cache_max_entries == 0
            || self.cache_max_bytes == 0
            || self.decoder_cache_max_entries == 0
            || self.max_response_bytes == 0
            || self.max_schema_bytes == 0
            || self.max_reference_depth == 0
            || self.max_references == 0
        {
            return Err("положительные лимиты schema_registry должны быть > 0".to_owned());
        }
        if self.schema_id_header.trim().is_empty() {
            return Err("schema_registry.schema_id_header не должен быть пустым".to_owned());
        }
        if self.max_schema_bytes > self.max_response_bytes {
            return Err("max_schema_bytes не должен превышать max_response_bytes".to_owned());
        }
        if self.max_total_schema_bytes < self.max_schema_bytes {
            return Err("max_total_schema_bytes не должен быть меньше max_schema_bytes".to_owned());
        }
        Ok(())
    }
}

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
