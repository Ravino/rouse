//! Runtime-конфигурация Schema Registry, общая для Kafka pull и push-нормализации.

use std::fmt;
use std::net::IpAddr;
use std::time::Duration;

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
    /// TTL положительного raw-кэша схем с момента загрузки из SR (по умолчанию 3600 с).
    /// Ноль отключает истечение по TTL: запись живёт до вытеснения из LRU по ёмкости/размеру.
    pub cache_ttl: Duration,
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
            cache_ttl: Duration::from_secs(3_600),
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
            .field("cache_ttl", &self.cache_ttl)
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
