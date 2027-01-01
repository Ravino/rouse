use std::collections::BTreeMap;
use std::future::Future;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use futures_util::Stream;
use serde::{Deserialize, Serialize};
use thiserror::Error;
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tokio_util::sync::CancellationToken;

use rouse_core::{
    BundleHash, Generation, ManifestError, RouteError, RuntimeSnapshot, SchemaDefinition, SchemaId,
    SchemaSnapshot, SnapshotError, SnapshotStore, StorageBackend, StreamRoute, TransformSpec,
};
use rouse_store::Durability;

/// Ошибки источника конфигурации.
#[derive(Debug, Error)]
pub enum ConfigError {
    /// Ошибка чтения файла.
    #[error("ошибка чтения конфига {path}: {source}")]
    Io {
        /// Путь к файлу.
        path: PathBuf,
        /// Исходная ошибка.
        source: std::io::Error,
    },
    /// Ошибка синтаксиса TOML/YAML.
    #[error("ошибка разбора конфига: {0}")]
    Parse(String),
    /// Некорректный граф маршрутов.
    #[error(transparent)]
    Route(#[from] RouteError),
    /// Ошибка валидации или fencing снапшота.
    #[error(transparent)]
    Snapshot(#[from] SnapshotError),
    /// Ошибка валидации манифеста или команды Control plane.
    #[error(transparent)]
    Manifest(#[from] ManifestError),
    /// Неизвестный формат конфигурации.
    #[error("неподдерживаемый формат конфига {0}")]
    UnsupportedFormat(String),
    /// Хеш скачанного бандла не совпал с доверенным.
    #[error("хеш бандла не совпал: ожидался {expected}, получен {actual}")]
    HashMismatch {
        /// Доверенный хеш.
        expected: BundleHash,
        /// Вычисленный хеш.
        actual: BundleHash,
    },
    /// Бандл превысил максимальный размер.
    #[error("размер бандла {actual} превысил лимит {limit}")]
    BundleTooLarge {
        /// Фактический размер.
        actual: usize,
        /// Лимит.
        limit: u64,
    },
    /// Источник конфигурации остановлен.
    #[error("источник конфигурации остановлен")]
    Stopped,
    /// Изменено поле, требующее перезапуска процесса (startup-only).
    #[error("поле {field:?} доступно только при старте; для его изменения перезапустите процесс")]
    StartupOnlyChanged {
        /// Имя startup-only поля.
        field: &'static str,
    },
    /// В конфиге задана секция `[control]` с HTTP URL, но бинарь собран без фичи `control-http`.
    #[error("секция [control] задана в конфиге, но rouse-agent собран без фичи control-http")]
    ControlFeatureDisabled,
    /// В `[control].url` задан `nats://`, но бинарь собран без фичи `control-nats`.
    #[error("в [control].url задан nats://, но rouse-agent собран без фичи control-nats")]
    ControlNatsFeatureDisabled,
    /// В конфиге задана секция `kafka_pull`, но бинарь собран без фичи `kafka`.
    #[error("секция kafka_pull задана в конфиге, но rouse-agent собран без фичи kafka")]
    KafkaFeatureDisabled,
    /// В конфиге задана секция `[p2p]`, но бинарь собран без фичи `p2p`.
    #[error("секция [p2p] задана в конфиге, но rouse-agent собран без фичи p2p")]
    P2pFeatureDisabled,
    /// Ошибка валидации или инициализации секции `[otel]`.
    #[error(transparent)]
    Otel(#[from] rouse_telemetry::OtelConfigError),
    /// Ошибка компиляции схем или VRL-трансформаций при подготовке снапшота.
    #[error("ошибка подготовки конфигурации: {0}")]
    Prepare(String),
    /// Ошибка локального дискового кэша бандлов или `state.json`.
    #[error("ошибка кэша бандлов: {0}")]
    Cache(String),
    /// Ошибка транспорта Control plane (HTTP/NATS).
    #[error("ошибка транспорта Control plane: {0}")]
    ControlTransport(String),
    /// Не удалось восстановить активный и known-good снапшот при старте.
    #[error("ошибка восстановления конфигурации при старте: {0}")]
    Recovery(String),
}

/// Поток обновлений конфигурации от `ConfigSource`.
pub type ConfigWatch = Pin<Box<dyn Stream<Item = Result<RuntimeSnapshot, ConfigError>> + Send>>;

/// Источник конфигурации (локальный файл по умолчанию или опциональный remote Control).
pub trait ConfigSource: Send + Sync {
    /// Загружает и компилирует текущий снапшот.
    fn load(&self) -> impl Future<Output = Result<RuntimeSnapshot, ConfigError>> + Send;

    /// Возвращает поток валидных новых снапшотов при изменении источника.
    fn watch(
        &self,
        cancel: CancellationToken,
    ) -> impl Future<Output = Result<ConfigWatch, ConfigError>> + Send;
}

/// Опциональный fetcher content-addressed бандлов по доверенному BLAKE3-хешу.
///
/// P2P-пиры могут поставлять только байты; истиной является `expected_hash`, полученный
/// по доверенному каналу (HTTPS/NATS).
pub trait BundleFetcher: Send + Sync {
    /// Скачивает байты бандла с проверкой размера и BLAKE3-хеша.
    fn fetch(
        &self,
        expected_hash: BundleHash,
        max_bytes: u64,
    ) -> impl Future<Output = Result<Bytes, ConfigError>> + Send;
}

impl<T: BundleFetcher + ?Sized> BundleFetcher for Arc<T> {
    async fn fetch(&self, expected_hash: BundleHash, max_bytes: u64) -> Result<Bytes, ConfigError> {
        (**self).fetch(expected_hash, max_bytes).await
    }
}

/// Проверяет целостность скачанных байтов бандла до записи в кэш.
pub fn verify_bundle_bytes(
    bytes: &[u8],
    expected_hash: BundleHash,
    max_bytes: u64,
) -> Result<(), ConfigError> {
    if bytes.len() as u64 > max_bytes {
        return Err(ConfigError::BundleTooLarge {
            actual: bytes.len(),
            limit: max_bytes,
        });
    }
    let actual = BundleHash::compute(bytes);
    if actual != expected_hash {
        return Err(ConfigError::HashMismatch {
            expected: expected_hash,
            actual,
        });
    }
    Ok(())
}

/// Режим выбора источника конфигурации маршрутов (`config_source` / `--config-source`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default, clap::ValueEnum)]
#[serde(rename_all = "snake_case")]
pub enum ConfigSourceMode {
    /// Авто: Control Plane подключается, если задана секция `[control]`; иначе работает локальный файл.
    #[default]
    #[serde(rename = "auto")]
    #[value(name = "auto")]
    Auto,
    /// Принудительно локальный файл: секция `[control]` игнорируется, кэш не перекрывает файл.
    #[serde(rename = "static")]
    #[value(name = "static")]
    Static,
}

/// Формат локального файла конфигурации.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConfigFormat {
    /// TOML (по умолчанию).
    Toml,
    /// YAML.
    Yaml,
}

impl ConfigFormat {
    /// Определяет формат конфига по расширению пути (по умолчанию TOML).
    pub fn from_path(path: &Path) -> Result<Self, ConfigError> {
        match path
            .extension()
            .and_then(|ext| ext.to_str())
            .unwrap_or("toml")
        {
            "toml" => Ok(Self::Toml),
            "yaml" | "yml" => Ok(Self::Yaml),
            other => Err(ConfigError::UnsupportedFormat(other.to_owned())),
        }
    }

    /// Возвращает текстовый пример конфигурации по умолчанию.
    pub fn default_example(self) -> &'static str {
        match self {
            Self::Toml => include_str!("../examples/agent.toml"),
            Self::Yaml => include_str!("../examples/agent.yaml"),
        }
    }
}

/// Единый параметр транспорта доставки в ClickHouse / Rouse Edge (`clickhouse.transport`
/// в конфиге или env-переопределение `ROUSE_TRANSPORT`).
///
/// Значения: `auto` (Meow → gRPC → HTTP с discovery Edge), `grpc` (gRPC → HTTP с discovery),
/// `meow` (Meow → HTTP с discovery), `http` (только прямой HTTP без discovery и стрима).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "lowercase")]
pub enum EdgeTransportPreference {
    /// Авто-детект Edge и лестница `Meow` → `gRPC` → `HTTP` с cooldown ступеней.
    Auto,
    /// Авто-детект Edge и только `gRPC` → `HTTP` при недоступности (никогда не `tcp-meow`).
    #[serde(rename = "grpc", alias = "grpc-http2")]
    Grpc,
    /// Авто-детект Edge и только `Meow` → `HTTP` при недоступности (никогда не `gRPC`).
    #[serde(rename = "meow", alias = "tcp-meow")]
    Meow,
    /// Только классический прямой HTTP `DirectHttp` без discovery и стрима (дефолт).
    #[default]
    #[serde(rename = "http", alias = "direct-http", alias = "direct_http")]
    Http,
}

/// Секция `[clickhouse]` локального конфига агента (**startup-only**).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct ClickHouseSectionConfig {
    /// Транспорт выгрузки в ClickHouse/Edge (`auto` | `grpc` | `meow` | `http`, по умолчанию `http`).
    #[serde(default)]
    pub transport: EdgeTransportPreference,
}

/// Локальная схема файла конфигурации Rouse Agent (TOML/YAML).
///
/// Поля `listen_http`, `outbox_dir` и `max_outbox_bytes` — **startup-only**: сетевой
/// слушатель и дескриптор Outbox открываются при старте процесса, поэтому их изменение
/// при горячем reload отклоняется до перезапуска.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AgentConfig {
    /// Монотонное поколение конфигурации.
    pub generation: u64,
    /// Режим источника маршрутов (`auto` или `static`, **startup-only**).
    #[serde(default)]
    pub config_source: ConfigSourceMode,
    /// Адрес HTTP/gRPC ingest (по умолчанию `127.0.0.1:13380`, **startup-only**).
    #[serde(default = "default_listen_http")]
    pub listen_http: SocketAddr,
    /// Каталог локального Outbox/WAL (**startup-only**).
    #[serde(default = "default_outbox_dir")]
    pub outbox_dir: PathBuf,
    /// Максимальный объём незавершённых данных в Outbox (**startup-only**).
    #[serde(default = "default_max_outbox_bytes")]
    pub max_outbox_bytes: u64,
    /// Параметры reliable push ingress (HTTP/gRPC/UDP, **startup-only**).
    #[serde(default)]
    pub ingress: IngressConfig,
    /// Маршруты потоков (`db.table` -> default pool + explicit `@N`).
    ///
    /// Ключи обязаны быть уникальными во всех форматах (TOML, YAML, JSON); ключ
    /// задаётся без суффикса шарда `@N` (проверяется в [`AgentConfig::validate`]).
    #[serde(deserialize_with = "deserialize_unique_routes")]
    pub routes: BTreeMap<String, StreamRoute>,
    /// Схемы по ID.
    #[serde(default)]
    pub schemas: BTreeMap<SchemaId, SchemaDefinition>,
    /// Трансформации.
    #[serde(default)]
    pub transforms: Vec<TransformSpec>,
    /// Опциональное подключение к Rouse Control (startup-only; требует фичу `control-http`).
    #[serde(default)]
    pub control: Option<ControlConfig>,
    /// Опциональные Kafka pull-источники (**startup-only**, требует фичу `kafka`).
    ///
    /// В TOML задаётся массивом таблиц `[[kafka_pull]]` (или алиасом `[[kafka]]`).
    #[serde(default, alias = "kafka")]
    pub kafka_pull: Vec<KafkaPullEntryConfig>,
    /// Опциональный P2P offload бандлов (**startup-only**, требует фичу `p2p`).
    #[serde(default)]
    pub p2p: Option<P2pSectionConfig>,
    /// Опциональная OpenTelemetry-трассировка (**startup-only**, требует фичу `otel`).
    ///
    /// Отсутствие секции или `enabled = false` выключает трассировку. При сборке
    /// без фичи `otel` секция валидируется, но `enabled = true` отклоняется ошибкой
    /// [`rouse_telemetry::OtelConfigError::FeatureDisabled`].
    #[serde(default)]
    pub otel: Option<rouse_telemetry::OtelConfig>,
    /// Параметры post-WAL склейки батчей в `DeliveryLoop` (**startup-only**, включена по умолчанию).
    #[serde(default)]
    pub batching: BatchingConfig,
    /// Лимиты RAM in-memory Outbox для маршрутов с `storage = "memory"` (**startup-only**).
    #[serde(default)]
    pub memory_store: MemoryStoreConfig,
    /// Параметры доставки в ClickHouse / Rouse Edge (**startup-only**, включая `transport`).
    #[serde(default)]
    pub clickhouse: ClickHouseSectionConfig,
    /// Именованные профили Schema Registry (переиспользуются push и Kafka, **startup-only**).
    #[serde(default)]
    pub schema_registries: BTreeMap<String, KafkaSchemaRegistryConfigDto>,
}

const fn default_true() -> bool {
    true
}

const fn default_batch_max_rows() -> usize {
    100_000
}

const fn default_batch_max_bytes() -> u64 {
    33_554_432
}

const fn default_batch_max_wait_ms() -> u64 {
    50
}

const fn default_batch_max_buffered_bytes() -> u64 {
    268_435_456
}

const fn default_batch_max_open_groups() -> usize {
    128
}

const fn default_memory_max_bytes() -> u64 {
    536_870_912
}

const fn default_memory_max_entries() -> usize {
    262_144
}

/// Глобальные параметры post-WAL coalescer'а в `DeliveryLoop` (одинаковые для disk и memory).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BatchingConfig {
    /// Включает склейку ArrowIpc кадров перед INSERT (`false` — прежний режим 1 кадр = 1 INSERT).
    #[serde(default = "default_true")]
    pub enabled: bool,
    /// Порог числа строк в одной склеенной группе (`> 0`).
    #[serde(default = "default_batch_max_rows")]
    pub max_rows: usize,
    /// Порог суммарного размера входных Arrow IPC кадров группы в байтах (`> 0`).
    #[serde(default = "default_batch_max_bytes")]
    pub max_bytes: u64,
    /// Максимальное время ожидания кадра в открытой группе в миллисекундах (`> 0`).
    #[serde(default = "default_batch_max_wait_ms")]
    pub max_wait_ms: u64,
    /// Общий потолок байт открытых групп на один `DeliveryLoop` (`>= max_bytes`).
    #[serde(default = "default_batch_max_buffered_bytes")]
    pub max_buffered_bytes: u64,
    /// Максимальное число одновременно открытых групп (`> 0`).
    #[serde(default = "default_batch_max_open_groups")]
    pub max_open_groups: usize,
    /// `true` (дефолт): `UNKNOWN_TABLE` (код 60 в CH после маршрутизации) выбрасывается без DLQ и ретрая;
    /// `false`: код 60 повторяется отложенно с экспоненциальной паузой до создания таблицы.
    #[serde(default = "default_true")]
    pub drop_missing_table: bool,
    /// `true` (дефолт): `No such column` (код 16) выбрасывается без DLQ и ретрая;
    /// `false`: код 16 идёт прежним путём `Permanent` → DLQ (одиночно или после Fallback).
    #[serde(default = "default_true")]
    pub drop_missing_column: bool,
}

impl Default for BatchingConfig {
    fn default() -> Self {
        Self {
            enabled: default_true(),
            max_rows: default_batch_max_rows(),
            max_bytes: default_batch_max_bytes(),
            max_wait_ms: default_batch_max_wait_ms(),
            max_buffered_bytes: default_batch_max_buffered_bytes(),
            max_open_groups: default_batch_max_open_groups(),
            drop_missing_table: default_true(),
            drop_missing_column: default_true(),
        }
    }
}

impl BatchingConfig {
    /// Проверяет положительность порогов и согласованность буферных лимитов.
    pub fn validate(&self) -> Result<(), ConfigError> {
        if self.max_rows == 0 {
            return Err(ConfigError::Parse(
                "batching.max_rows должен быть > 0".to_owned(),
            ));
        }
        if self.max_bytes == 0 {
            return Err(ConfigError::Parse(
                "batching.max_bytes должен быть > 0".to_owned(),
            ));
        }
        if self.max_wait_ms == 0 {
            return Err(ConfigError::Parse(
                "batching.max_wait_ms должен быть > 0".to_owned(),
            ));
        }
        if self.max_buffered_bytes < self.max_bytes {
            return Err(ConfigError::Parse(
                "batching.max_buffered_bytes должен быть >= batching.max_bytes".to_owned(),
            ));
        }
        if self.max_open_groups == 0 {
            return Err(ConfigError::Parse(
                "batching.max_open_groups должен быть > 0".to_owned(),
            ));
        }
        Ok(())
    }
}

/// Лимиты оперативной памяти для `InMemoryOutbox` (маршруты `storage = "memory"`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MemoryStoreConfig {
    /// Максимальный суммарный объём незавершённых данных в RAM (`> 0`, `0` не означает бесконечность).
    #[serde(default = "default_memory_max_bytes")]
    pub max_bytes: u64,
    /// Максимальное число незавершённых записей в RAM (`> 0`).
    #[serde(default = "default_memory_max_entries")]
    pub max_entries: usize,
}

impl Default for MemoryStoreConfig {
    fn default() -> Self {
        Self {
            max_bytes: default_memory_max_bytes(),
            max_entries: default_memory_max_entries(),
        }
    }
}

impl MemoryStoreConfig {
    /// Проверяет, что оба глобальных лимита строго положительны.
    pub fn validate(&self) -> Result<(), ConfigError> {
        if self.max_bytes == 0 {
            return Err(ConfigError::Parse(
                "memory_store.max_bytes должен быть > 0".to_owned(),
            ));
        }
        if self.max_entries == 0 {
            return Err(ConfigError::Parse(
                "memory_store.max_entries должен быть > 0".to_owned(),
            ));
        }
        Ok(())
    }
}

/// Опциональный override формата сообщений однородного Kafka-топика.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum KafkaPullFormatConfig {
    /// Сообщение — Arrow IPC `RecordBatch`/stream.
    ArrowIpc,
    /// Сообщение — текстовые строки (CSV без кавычек).
    RawLines,
}

/// Секция `[p2p]` локального конфига агента.
///
/// Задаётся только на старте процесса. Доверенный manifest по-прежнему поступает
/// через `[control]` (HTTPS/NATS); P2P-пиры поставляют лишь проверяемые BLAKE3-чанки.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct P2pSectionConfig {
    /// Адрес P2P TCP/TLS-слушателя.
    #[serde(default = "default_p2p_listen")]
    pub listen: SocketAddr,
    /// Начальные bootstrap-пиры в формате multiaddr с `/p2p/<peer_id>`.
    #[serde(default)]
    pub bootstrap_peers: Vec<String>,
    /// Группа распространения (часть приватного gossipsub-топика).
    #[serde(default = "default_p2p_group")]
    pub distribution_group: String,
    /// Регион развёртывания (часть приватного gossipsub-топика).
    #[serde(default = "default_p2p_group")]
    pub region: String,
    /// Размер запрашиваемого чанка в байтах (4 KiB..=4 MiB).
    #[serde(default = "default_p2p_chunk_bytes")]
    pub chunk_bytes: u32,
    /// Максимум одновременных chunk-запросов на один fetch.
    #[serde(default = "default_p2p_max_inflight")]
    pub max_inflight_chunks: usize,
    /// Максимум одновременных chunk-запросов к одному пиру.
    #[serde(default = "default_p2p_max_per_peer")]
    pub max_inflight_per_peer: usize,
    /// Общий таймаут P2P fetch перед обязательным HTTPS fallback (мс).
    #[serde(default = "default_p2p_fetch_timeout_ms")]
    pub fetch_timeout_ms: u64,
    /// Таймаут одного chunk-запроса (мс).
    #[serde(default = "default_p2p_request_timeout_ms")]
    pub request_timeout_ms: u64,
    /// Максимальный размер staging-буфера сборки бандла в памяти (байт).
    #[serde(default = "default_p2p_max_staging_bytes")]
    pub max_staging_bytes: usize,
    /// Порог ошибок пира до временной блокировки.
    #[serde(default = "default_p2p_failure_threshold")]
    pub peer_failure_threshold: u32,
    /// Длительность временной блокировки пира после превышения порога ошибок (мс).
    #[serde(default = "default_p2p_cooldown_ms")]
    pub peer_cooldown_ms: u64,
    /// Опциональный 32-байтный hex seed Ed25519 для стабильного PeerId.
    #[serde(default)]
    pub identity_seed_hex: Option<String>,
}

fn default_p2p_listen() -> SocketAddr {
    "127.0.0.1:13390".parse().expect("валидный SocketAddr")
}

fn default_p2p_group() -> String {
    "default".to_owned()
}

const fn default_p2p_chunk_bytes() -> u32 {
    256 << 10
}

const fn default_p2p_max_inflight() -> usize {
    8
}

const fn default_p2p_max_per_peer() -> usize {
    2
}

const fn default_p2p_fetch_timeout_ms() -> u64 {
    3_000
}

const fn default_p2p_request_timeout_ms() -> u64 {
    1_500
}

const fn default_p2p_max_staging_bytes() -> usize {
    64 << 20
}

const fn default_p2p_failure_threshold() -> u32 {
    3
}

const fn default_p2p_cooldown_ms() -> u64 {
    30_000
}

impl P2pSectionConfig {
    /// Проверяет диапазоны параметров P2P без открытия сокетов.
    pub fn validate(&self) -> Result<(), ConfigError> {
        if self.distribution_group.trim().is_empty() || self.region.trim().is_empty() {
            return Err(ConfigError::Parse(
                "p2p.distribution_group и p2p.region не должны быть пустыми".to_owned(),
            ));
        }
        if !(4096..=4 << 20).contains(&self.chunk_bytes) {
            return Err(ConfigError::Parse(format!(
                "p2p.chunk_bytes ({}) должен быть в диапазоне 4096..=4194304",
                self.chunk_bytes
            )));
        }
        if self.max_inflight_chunks == 0
            || self.max_inflight_per_peer == 0
            || self.fetch_timeout_ms == 0
            || self.request_timeout_ms == 0
            || self.max_staging_bytes == 0
            || self.max_staging_bytes > 64 << 20
            || self.peer_failure_threshold == 0
        {
            return Err(ConfigError::Parse(
                "лимиты p2p.* должны быть > 0, max_staging_bytes <= 67108864".to_owned(),
            ));
        }
        if let Some(seed) = &self.identity_seed_hex {
            let bytes = hex_to_32(seed).ok_or_else(|| {
                ConfigError::Parse(
                    "p2p.identity_seed_hex должен содержать 64 hex-символа ненулевого seed"
                        .to_owned(),
                )
            })?;
            if bytes == [0u8; 32] {
                return Err(ConfigError::Parse(
                    "p2p.identity_seed_hex не должен быть нулевым".to_owned(),
                ));
            }
        }
        Ok(())
    }

    /// Преобразует секцию в транспортную конфигурацию `rouse-p2p`.
    #[cfg(feature = "p2p")]
    pub fn to_p2p_config(&self) -> Result<rouse_p2p::P2pConfig, ConfigError> {
        self.validate()?;
        let identity_seed = self
            .identity_seed_hex
            .as_deref()
            .map(|seed| hex_to_32(seed).expect("seed проверен в validate"));
        let cfg = rouse_p2p::P2pConfig {
            listen: self.listen,
            bootstrap_peers: self.bootstrap_peers.clone(),
            distribution_group: self.distribution_group.clone(),
            region: self.region.clone(),
            chunk_bytes: self.chunk_bytes,
            max_inflight_chunks: self.max_inflight_chunks,
            max_inflight_per_peer: self.max_inflight_per_peer,
            max_inbound_concurrent: 32,
            fetch_timeout: Duration::from_millis(self.fetch_timeout_ms),
            request_timeout: Duration::from_millis(self.request_timeout_ms),
            max_staging_bytes: self.max_staging_bytes,
            peer_failure_threshold: self.peer_failure_threshold,
            peer_cooldown: Duration::from_millis(self.peer_cooldown_ms),
            identity_seed,
        };
        cfg.validate()
            .map_err(|err| ConfigError::Parse(err.to_string()))?;
        Ok(cfg)
    }
}

fn hex_to_32(text: &str) -> Option<[u8; 32]> {
    let text = text.trim();
    if text.len() != 64 {
        return None;
    }
    let mut out = [0u8; 32];
    let (pairs, _) = text.as_bytes().as_chunks::<2>();
    for (idx, chunk) in pairs.iter().enumerate() {
        let hi = (chunk[0] as char).to_digit(16)?;
        let lo = (chunk[1] as char).to_digit(16)?;
        out[idx] = ((hi << 4) | lo) as u8;
    }
    Some(out)
}

/// Параметры Control plane, фиксируемые при старте процесса.
///
/// Секция `[control]` не входит в canonical snapshot бандла: она описывает bootstrap
/// самого агента (`url`, идентификация, каталог состояния, лимиты и таймауты).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ControlConfig {
    /// Базовый URL Control HTTP API (`https://rouse-control:13382`) или NATS (`nats://127.0.0.1:4222`).
    pub url: String,
    /// Уникальный идентификатор агента для отчётов `ApplyReport`.
    pub agent_id: String,
    /// Имя cohort, в котором участвует агент.
    pub cohort: String,
    /// Каталог durable-состояния и immutable-кэша бандлов.
    #[serde(default = "default_control_state_dir")]
    pub state_dir: PathBuf,
    /// Максимальный размер скачиваемого бандла (не более 64 MiB).
    #[serde(default = "default_control_max_bundle_bytes")]
    pub max_bundle_bytes: u64,
    /// Таймаут одного HTTP-запроса (мс).
    #[serde(default = "default_control_fetch_timeout_ms")]
    pub fetch_timeout_ms: u64,
    /// Интервал опроса при ответах `304 Not Modified` / `204 No Content` (мс).
    #[serde(default = "default_control_poll_interval_ms")]
    pub poll_interval_ms: u64,
    /// Необязательный bearer-токен для Control API (или NATS auth token).
    #[serde(default)]
    pub token: Option<String>,
    /// KV-бакет NATS JetStream при использовании `nats://` URL.
    #[serde(default = "default_control_kv_bucket")]
    pub kv_bucket: String,
    /// Object Store бакет NATS JetStream при использовании `nats://` URL.
    #[serde(default = "default_control_object_bucket")]
    pub object_bucket: String,
}

fn default_control_kv_bucket() -> String {
    "rouse-control".to_owned()
}

fn default_control_object_bucket() -> String {
    "rouse-bundles".to_owned()
}

fn default_control_state_dir() -> PathBuf {
    PathBuf::from("/var/lib/rouse/control")
}

fn default_control_max_bundle_bytes() -> u64 {
    64 << 20
}

const fn default_control_fetch_timeout_ms() -> u64 {
    15_000
}

const fn default_control_poll_interval_ms() -> u64 {
    1_000
}

impl ControlConfig {
    /// Возвращает `true`, если в `control.url` задана схема NATS (`nats://`).
    pub fn is_nats(&self) -> bool {
        self.url.trim_start().starts_with("nats://")
    }

    /// Проверяет обязательные поля bootstrap-конфигурации Control plane.
    pub fn validate(&self) -> Result<(), ConfigError> {
        if self.url.trim().is_empty() {
            return Err(ConfigError::Parse(
                "control.url не должен быть пустым".to_owned(),
            ));
        }
        if self.agent_id.trim().is_empty() {
            return Err(ConfigError::Parse(
                "control.agent_id не должен быть пустым".to_owned(),
            ));
        }
        if self.cohort.trim().is_empty() {
            return Err(ConfigError::Parse(
                "control.cohort не должен быть пустым".to_owned(),
            ));
        }
        if self.max_bundle_bytes == 0 || self.max_bundle_bytes > 64 << 20 {
            return Err(ConfigError::Parse(format!(
                "control.max_bundle_bytes ({}) должен быть в диапазоне 1..=67108864",
                self.max_bundle_bytes
            )));
        }
        if self.fetch_timeout_ms == 0 || self.poll_interval_ms == 0 {
            return Err(ConfigError::Parse(
                "control.fetch_timeout_ms и control.poll_interval_ms должны быть > 0".to_owned(),
            ));
        }
        if self.is_nats()
            && (self.kv_bucket.trim().is_empty() || self.object_bucket.trim().is_empty())
        {
            return Err(ConfigError::Parse(
                "control.kv_bucket и control.object_bucket не должны быть пустыми для nats://"
                    .to_owned(),
            ));
        }
        Ok(())
    }
}

/// Настройки UDP ingest. По умолчанию UDP — documented best-effort без ACK.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct UdpIngressConfig {
    /// Адрес UDP-слушателя.
    pub listen: SocketAddr,
    /// Максимально допустимый размер датаграммы (с учётом path MTU); превышение отбрасывается.
    #[serde(default = "default_udp_max_datagram_bytes")]
    pub max_datagram_bytes: usize,
    /// Поток по умолчанию для «сырых» датаграмм без бинарного конверта `RU1`.
    #[serde(default = "default_udp_stream")]
    pub default_stream: String,
    /// Отправлять ACK (BatchId + статус) строго после durable ACK из WAL.
    #[serde(default)]
    pub udp_ack: bool,
}

pub(crate) fn default_udp_max_datagram_bytes() -> usize {
    // Консервативный лимит под типичный path MTU 1500 (без учёта IP/UDP-заголовков).
    1400
}

pub(crate) fn default_udp_stream() -> String {
    "db.events".to_owned()
}

/// Настройки push ingress, фиксируемые при старте процесса.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct IngressConfig {
    /// Адрес gRPC ingest (`Ingest/PushBatch`). Если не задан — gRPC-сервер не поднимается.
    #[serde(default)]
    pub listen_grpc: Option<SocketAddr>,
    /// Единый адрес приёма HTTP/1.1, gRPC (HTTP/2 prior knowledge) и UDP на одном порту.
    ///
    /// TCP-диспетчер распознаёт preface HTTP/2 и передаёт соединение в gRPC, иначе — в HTTP/1.1;
    /// UDP-сокет открывается на том же [`SocketAddr`] в надёжном режиме с ACK после записи в WAL.
    /// Несовместим с [`Self::listen_grpc`] и [`Self::udp`] и не должен пересекаться с `listen_http`.
    #[serde(default)]
    pub listen_unified: Option<SocketAddr>,
    /// Максимальный размер одного входящего батча в байтах.
    #[serde(default = "default_max_ingress_bytes")]
    pub max_ingress_bytes: u64,
    /// Максимальное число одновременно обрабатываемых запросов (HTTP/gRPC/UDP).
    #[serde(default = "default_max_in_flight_requests")]
    pub max_in_flight_requests: usize,
    /// Общий бюджет памяти на буферы тел входящих HTTP-запросов в байтах.
    #[serde(default = "default_max_in_flight_body_bytes")]
    pub max_in_flight_body_bytes: u64,
    /// Режим долговечности при записи в WAL (может переопределяться `routes.<table>.durability`).
    #[serde(default = "default_durability")]
    pub durability: Durability,
    /// Интервал фонового группового `fdatasync` несинхронизированных `Relaxed` записей в мс
    /// (`0` — фоновый таймер выключен, сброс только при GroupSync / `flush` / shutdown / ротации).
    /// Startup-only параметр потока WAL actor.
    #[serde(default = "default_relaxed_sync_interval_ms")]
    pub relaxed_sync_interval_ms: u64,
    /// Рекомендуемое значение заголовка `Retry-After` (секунды) при переполнении WAL.
    #[serde(default = "default_retry_after_secs")]
    pub retry_after_secs: u64,
    /// Настройки UDP ingest.
    #[serde(default)]
    pub udp: Option<UdpIngressConfig>,
}

impl Default for IngressConfig {
    fn default() -> Self {
        Self {
            listen_grpc: None,
            listen_unified: None,
            max_ingress_bytes: default_max_ingress_bytes(),
            max_in_flight_requests: default_max_in_flight_requests(),
            max_in_flight_body_bytes: default_max_in_flight_body_bytes(),
            durability: Durability::GroupSync,
            relaxed_sync_interval_ms: default_relaxed_sync_interval_ms(),
            retry_after_secs: default_retry_after_secs(),
            udp: None,
        }
    }
}

impl IngressConfig {
    /// Проверяет совместимость сетевых слушателей до открытия сокетов.
    ///
    /// Единый слушатель `listen_unified` занимает один номер порта для TCP (HTTP/1.1 + gRPC)
    /// и UDP, поэтому не может соседствовать с отдельными `listen_grpc`, `[ingress.udp]`
    /// или пересекаться по адресу и порту с обязательным `listen_http`.
    pub fn validate(&self, listen_http: SocketAddr) -> Result<(), ConfigError> {
        if let Some((_, message)) = self.collect_issues(listen_http).into_iter().next() {
            return Err(ConfigError::Parse(message));
        }
        Ok(())
    }

    /// Собирает все независимые ошибки секции `ingress` без раннего выхода после первой.
    ///
    /// Каждый элемент — `(путь к полю, описание ошибки)`.
    pub(crate) fn collect_issues(&self, listen_http: SocketAddr) -> Vec<(String, String)> {
        let mut issues = Vec::new();
        if let Some(unified) = self.listen_unified {
            if self.listen_grpc.is_some() {
                issues.push((
                    "ingress.listen_grpc".to_owned(),
                    "ingress.listen_unified нельзя сочетать с ingress.listen_grpc: выберите либо единый порт, либо отдельный gRPC-слушатель".to_owned(),
                ));
            }
            if self.udp.is_some() {
                issues.push((
                    "ingress.udp".to_owned(),
                    "ingress.listen_unified нельзя сочетать с ingress.udp: UDP-сокет уже открывается на адресе listen_unified".to_owned(),
                ));
            }
            if tcp_addrs_overlap(unified, listen_http) {
                issues.push((
                    "ingress.listen_unified".to_owned(),
                    format!(
                        "ingress.listen_unified ({unified}) конфликтует с listen_http ({listen_http}) по адресу и порту: выберите разные порты"
                    ),
                ));
            }
        }
        if let Some(grpc) = self.listen_grpc
            && tcp_addrs_overlap(grpc, listen_http)
        {
            issues.push((
                "ingress.listen_grpc".to_owned(),
                format!(
                    "ingress.listen_grpc ({grpc}) конфликтует с listen_http ({listen_http}) по TCP-порту и адресу: выберите разные порты"
                ),
            ));
        }
        if self.max_ingress_bytes == 0 {
            issues.push((
                "ingress.max_ingress_bytes".to_owned(),
                "ingress.max_ingress_bytes должен быть > 0".to_owned(),
            ));
        }
        if self.max_in_flight_requests == 0 {
            issues.push((
                "ingress.max_in_flight_requests".to_owned(),
                "ingress.max_in_flight_requests должен быть > 0".to_owned(),
            ));
        }
        if self.max_in_flight_body_bytes == 0 {
            issues.push((
                "ingress.max_in_flight_body_bytes".to_owned(),
                "ingress.max_in_flight_body_bytes должен быть > 0".to_owned(),
            ));
        }
        if let Some(udp) = &self.udp
            && !(1..=65_507).contains(&udp.max_datagram_bytes)
        {
            issues.push((
                "ingress.udp.max_datagram_bytes".to_owned(),
                format!(
                    "ingress.udp.max_datagram_bytes ({}) должен быть в диапазоне 1..=65507",
                    udp.max_datagram_bytes
                ),
            ));
        }
        issues
    }
}

/// Пересечение двух TCP-слушателей по порту с учётом wildcard-адресов (`0.0.0.0`, `::`).
///
/// Порт `0` запрашивает у ОС свободный эфемерный порт — каждый сокет получит свой номер.
fn tcp_addrs_overlap(a: SocketAddr, b: SocketAddr) -> bool {
    if a.port() == 0 || b.port() == 0 {
        return false;
    }
    a.port() == b.port() && (a.ip() == b.ip() || a.ip().is_unspecified() || b.ip().is_unspecified())
}

const fn default_max_in_flight_requests() -> usize {
    256
}

const fn default_max_in_flight_body_bytes() -> u64 {
    256 << 20
}

fn default_max_ingress_bytes() -> u64 {
    16 << 20
}

fn default_retry_after_secs() -> u64 {
    1
}

const fn default_durability() -> Durability {
    Durability::GroupSync
}

const fn default_relaxed_sync_interval_ms() -> u64 {
    200
}

/// Политика начального смещения при отсутствии committed offset в consumer group.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum KafkaAutoOffsetResetConfig {
    /// Читать с начала топика (`earliest`).
    #[default]
    Earliest,
    /// Читать только новые записи (`latest`).
    Latest,
    /// Не перемещать позицию автоматически (`none`).
    None,
}

/// Механизм SASL-аутентификации Kafka.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum KafkaSaslMechanismConfig {
    /// SASL/PLAIN (рекомендуется только поверх TLS).
    Plain,
    /// SASL/SCRAM-SHA-256.
    ScramSha256,
    /// SASL/SCRAM-SHA-512.
    ScramSha512,
}

/// Настройки защищённого подключения к брокерам Kafka в файле конфигурации.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum KafkaSecurityConfigDto {
    /// Открытое соединение без TLS и SASL.
    #[default]
    Plaintext,
    /// SASL поверх открытого TCP (`SASL_PLAINTEXT`).
    SaslPlaintext {
        /// Механизм аутентификации.
        mechanism: KafkaSaslMechanismConfig,
        /// Имя пользователя.
        username: String,
        /// Пароль.
        password: String,
    },
    /// SASL поверх TLS (`SASL_SSL`).
    SaslSsl {
        /// Механизм аутентификации.
        mechanism: KafkaSaslMechanismConfig,
        /// Имя пользователя.
        username: String,
        /// Пароль.
        password: String,
        /// Дополнительный корневой CA в PEM (если не задан — системное хранилище CA).
        #[serde(default)]
        ca_pem: Option<String>,
    },
    /// Только TLS (`SSL`).
    Ssl {
        /// Дополнительный корневой CA в PEM.
        #[serde(default)]
        ca_pem: Option<String>,
    },
}

/// Лимиты неподтверждённых (in-flight) записей и байт для lag backpressure.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct KafkaLagLimitsConfig {
    /// Максимум записей, ожидающих commit offset.
    #[serde(default = "default_kafka_max_in_flight_records")]
    pub max_in_flight_records: usize,
    /// Максимум суммарного размера payload in-flight записей в байтах.
    #[serde(default = "default_kafka_max_in_flight_bytes")]
    pub max_in_flight_bytes: u64,
    /// Порог входа в backpressure в процентах от лимитов.
    #[serde(default = "default_kafka_high_watermark_pct")]
    pub high_watermark_pct: u8,
    /// Порог выхода из backpressure в процентах от лимитов.
    #[serde(default = "default_kafka_low_watermark_pct")]
    pub low_watermark_pct: u8,
    /// Ёмкость bounded-канала событий между consumer actor и движком.
    #[serde(default = "default_kafka_channel_capacity")]
    pub channel_capacity: usize,
}

impl Default for KafkaLagLimitsConfig {
    fn default() -> Self {
        Self {
            max_in_flight_records: default_kafka_max_in_flight_records(),
            max_in_flight_bytes: default_kafka_max_in_flight_bytes(),
            high_watermark_pct: default_kafka_high_watermark_pct(),
            low_watermark_pct: default_kafka_low_watermark_pct(),
            channel_capacity: default_kafka_channel_capacity(),
        }
    }
}

const fn default_kafka_max_in_flight_records() -> usize {
    10_000
}

const fn default_kafka_max_in_flight_bytes() -> u64 {
    128 << 20
}

const fn default_kafka_high_watermark_pct() -> u8 {
    80
}

const fn default_kafka_low_watermark_pct() -> u8 {
    50
}

const fn default_kafka_channel_capacity() -> usize {
    128
}

/// Параметры формирования одной порции записей из Kafka.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct KafkaBatchLimitsConfig {
    /// Максимум записей в одном событии.
    #[serde(default = "default_kafka_batch_max_records")]
    pub max_records: usize,
    /// Максимум суммарного размера payload в одной порции (байт).
    #[serde(default = "default_kafka_batch_max_bytes")]
    pub max_bytes: usize,
    /// Максимальное время ожидания наполнения порции перед отправкой неполной (мс).
    #[serde(default = "default_kafka_batch_max_wait_ms")]
    pub max_wait_ms: u64,
}

impl Default for KafkaBatchLimitsConfig {
    fn default() -> Self {
        Self {
            max_records: default_kafka_batch_max_records(),
            max_bytes: default_kafka_batch_max_bytes(),
            max_wait_ms: default_kafka_batch_max_wait_ms(),
        }
    }
}

const fn default_kafka_batch_max_records() -> usize {
    512
}

const fn default_kafka_batch_max_bytes() -> usize {
    4 << 20
}

const fn default_kafka_batch_max_wait_ms() -> u64 {
    20
}

/// Описание одного Kafka pull-источника в файле конфигурации агента.
///
/// Объединяет поля `KafkaPullConfig` (запись микробатчей в WAL) и `KafkaRdkafkaConfig`
/// (подключение к брокерам и лимиты consumer group). Все поля — **startup-only**.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct KafkaPullEntryConfig {
    /// Целевой логический поток (`db.table` или `db.table@N`).
    pub stream: String,
    /// Явный номер шарда при маршрутизации.
    #[serde(default)]
    pub explicit_shard: Option<u32>,
    /// Схема по умолчанию для записей без заголовка `x-rouse-schema-id`.
    pub schema_id: u64,
    /// Адреса брокеров через запятую (`host1:9092,host2:9092`).
    pub bootstrap_servers: String,
    /// Идентификатор consumer group (участвует в `BatchId` и `kafka_dedup.log`).
    pub group_id: String,
    /// Подписка на топики.
    pub topics: Vec<String>,
    /// Клиентский идентификатор для диагностики на брокере.
    #[serde(default = "default_kafka_client_id")]
    pub client_id: String,
    /// Политика начального смещения при отсутствии committed offset.
    #[serde(default)]
    pub auto_offset_reset: KafkaAutoOffsetResetConfig,
    /// Режим долговечности записи в WAL.
    #[serde(default = "default_durability")]
    pub durability: Durability,
    /// Пауза перед повтором при переполнении WAL или временной ошибке коммита (мс).
    #[serde(default = "default_kafka_retry_backoff_ms")]
    pub retry_backoff_ms: u64,
    /// Таймаут сессии consumer group (`session.timeout.ms`).
    #[serde(default = "default_kafka_session_timeout_ms")]
    pub session_timeout_ms: u64,
    /// Максимальный интервал между опросами (`max.poll.interval.ms`).
    #[serde(default = "default_kafka_max_poll_interval_ms")]
    pub max_poll_interval_ms: u64,
    /// Таймаут ожидания решения по отозванным партициям (мс).
    #[serde(default = "default_kafka_revocation_timeout_ms")]
    pub revocation_timeout_ms: u64,
    /// Таймаут синхронного ручного commit offset (мс).
    #[serde(default = "default_kafka_commit_timeout_ms")]
    pub commit_timeout_ms: u64,
    /// Настройки TLS/SASL.
    #[serde(default)]
    pub security: KafkaSecurityConfigDto,
    /// Лимиты in-flight данных и гистерезис backpressure.
    #[serde(default)]
    pub lag_limits: KafkaLagLimitsConfig,
    /// Параметры формирования порций записей.
    #[serde(default)]
    pub batch_limits: KafkaBatchLimitsConfig,
    /// Подключение к Schema Registry (startup-only; при отсутствии поведение не меняется).
    #[serde(default)]
    pub schema_registry: Option<KafkaSchemaRegistryConfigDto>,
    /// Опциональный override формата записей топика (`arrow_ipc` или `raw_lines`, default `None`).
    #[serde(default)]
    pub record_format: Option<KafkaPullFormatConfig>,
    /// Опциональный явный список колонок для `record_format` (проекция/позиционный порядок).
    #[serde(default)]
    pub record_columns: Option<Vec<String>>,
}

/// Режим разбора Confluent wire framing в конфигурации агента.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum KafkaSchemaWireFormatConfig {
    /// Только текстовый заголовок и схема по умолчанию.
    Off,
    /// Разбирать `0x00 + u32 BE`, при ненулевом первом байте — fallback.
    #[default]
    Auto,
    /// Обязательный Confluent-заголовок в каждой записи.
    Required,
}

/// Стратегия именования subject Schema Registry в конфигурации агента.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum KafkaSubjectNameStrategyConfig {
    /// `<topic>-value`.
    #[default]
    TopicName,
    /// Полное имя записи Avro/Protobuf или `title` JSON Schema.
    RecordName,
    /// `<topic>-<record-name>`.
    TopicRecordName,
}

/// Basic-аутентификация Schema Registry в файле конфигурации.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct KafkaSchemaRegistryBasicAuthDto {
    /// Имя пользователя.
    pub username: String,
    /// Пароль (не выводится в `Debug`).
    pub password: String,
}

impl std::fmt::Debug for KafkaSchemaRegistryBasicAuthDto {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("KafkaSchemaRegistryBasicAuthDto")
            .field("username", &self.username)
            .field("password", &"<redacted>")
            .finish()
    }
}

/// Настройки Schema Registry в секции `kafka_pull` файла конфигурации агента.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct KafkaSchemaRegistryConfigDto {
    /// Базовый URL реестра (`http://` или `https://`, без query/fragment).
    pub url: String,
    /// Опциональная Basic-аутентификация.
    #[serde(default)]
    pub basic_auth: Option<KafkaSchemaRegistryBasicAuthDto>,
    /// Дополнительный корневой CA в PEM.
    #[serde(default)]
    pub ca_pem: Option<String>,
    /// Таймаут соединения (мс).
    #[serde(default = "default_sr_connect_timeout_ms")]
    pub connect_timeout_ms: u64,
    /// Таймаут HTTP-запроса (мс).
    #[serde(default = "default_sr_request_timeout_ms")]
    pub request_timeout_ms: u64,
    /// Максимум попыток для временных ошибок (`1..=10`).
    #[serde(default = "default_sr_max_attempts")]
    pub max_attempts: u32,
    /// Начальный backoff ретраев (мс).
    #[serde(default = "default_sr_retry_initial_ms")]
    pub retry_initial_backoff_ms: u64,
    /// Максимальный backoff и предел `Retry-After` (мс).
    #[serde(default = "default_sr_retry_max_ms")]
    pub retry_max_backoff_ms: u64,
    /// Лимит параллельных HTTP-запросов.
    #[serde(default = "default_sr_max_concurrent_requests")]
    pub max_concurrent_requests: usize,
    /// Стратегия именования subject.
    #[serde(default)]
    pub subject_name_strategy: KafkaSubjectNameStrategyConfig,
    /// Режим Confluent wire framing.
    #[serde(default)]
    pub wire_format: KafkaSchemaWireFormatConfig,
    /// Имя Kafka-заголовка с ID схемы.
    #[serde(default = "default_sr_schema_id_header")]
    pub schema_id_header: String,
    /// Максимум записей в raw LRU.
    #[serde(default = "default_sr_cache_max_entries")]
    pub cache_max_entries: usize,
    /// Лимит приблизительного размера raw LRU (байт).
    #[serde(default = "default_sr_cache_max_bytes")]
    pub cache_max_bytes: usize,
    /// Максимум скомпилированных remote-декодеров на движок.
    #[serde(default = "default_sr_decoder_cache_max_entries")]
    pub decoder_cache_max_entries: usize,
    /// TTL положительного raw-кэша схем (секунды; по умолчанию 3600, 0 — без TTL до вытеснения из LRU).
    /// Startup-only параметр секции `[schema_registries.<name>]` / `kafka_pull.schema_registry`.
    #[serde(default = "default_sr_cache_ttl_secs")]
    pub cache_ttl_secs: u64,
    /// TTL negative-кэша 404 (мс; 0 отключает).
    #[serde(default = "default_sr_negative_cache_ttl_ms")]
    pub negative_cache_ttl_ms: u64,
    /// Максимум тела HTTP-ответа (байт).
    #[serde(default = "default_sr_max_response_bytes")]
    pub max_response_bytes: usize,
    /// Максимум текста одной схемы (байт).
    #[serde(default = "default_sr_max_schema_bytes")]
    pub max_schema_bytes: usize,
    /// Максимальная глубина references.
    #[serde(default = "default_sr_max_reference_depth")]
    pub max_reference_depth: usize,
    /// Максимум числа references на resolution.
    #[serde(default = "default_sr_max_references")]
    pub max_references: usize,
    /// Максимум суммарного размера схемы и references (байт).
    #[serde(default = "default_sr_max_total_schema_bytes")]
    pub max_total_schema_bytes: usize,
}

impl std::fmt::Debug for KafkaSchemaRegistryConfigDto {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("KafkaSchemaRegistryConfigDto")
            .field("url", &self.url)
            .field("basic_auth", &self.basic_auth)
            .field("has_custom_ca", &self.ca_pem.is_some())
            .field("connect_timeout_ms", &self.connect_timeout_ms)
            .field("request_timeout_ms", &self.request_timeout_ms)
            .field("max_attempts", &self.max_attempts)
            .field("retry_initial_backoff_ms", &self.retry_initial_backoff_ms)
            .field("retry_max_backoff_ms", &self.retry_max_backoff_ms)
            .field("max_concurrent_requests", &self.max_concurrent_requests)
            .field("subject_name_strategy", &self.subject_name_strategy)
            .field("wire_format", &self.wire_format)
            .field("schema_id_header", &self.schema_id_header)
            .field("cache_max_entries", &self.cache_max_entries)
            .field("cache_max_bytes", &self.cache_max_bytes)
            .field("decoder_cache_max_entries", &self.decoder_cache_max_entries)
            .field("cache_ttl_secs", &self.cache_ttl_secs)
            .field("negative_cache_ttl_ms", &self.negative_cache_ttl_ms)
            .field("max_response_bytes", &self.max_response_bytes)
            .field("max_schema_bytes", &self.max_schema_bytes)
            .field("max_reference_depth", &self.max_reference_depth)
            .field("max_references", &self.max_references)
            .field("max_total_schema_bytes", &self.max_total_schema_bytes)
            .finish()
    }
}

#[cfg(all(feature = "arrow", feature = "schemas"))]
impl KafkaSchemaRegistryConfigDto {
    /// Преобразует DTO в runtime-конфигурацию, проверив лимиты и безопасность URL.
    pub fn to_runtime(&self) -> Result<crate::KafkaSchemaRegistryConfig, ConfigError> {
        let runtime = crate::KafkaSchemaRegistryConfig {
            url: self.url.clone(),
            basic_auth: self
                .basic_auth
                .as_ref()
                .map(|auth| crate::KafkaSchemaRegistryBasicAuth {
                    username: auth.username.clone(),
                    password: auth.password.clone(),
                }),
            ca_pem: self.ca_pem.clone(),
            connect_timeout: Duration::from_millis(self.connect_timeout_ms),
            request_timeout: Duration::from_millis(self.request_timeout_ms),
            max_attempts: self.max_attempts,
            retry_initial_backoff: Duration::from_millis(self.retry_initial_backoff_ms),
            retry_max_backoff: Duration::from_millis(self.retry_max_backoff_ms),
            max_concurrent_requests: self.max_concurrent_requests,
            subject_name_strategy: match self.subject_name_strategy {
                KafkaSubjectNameStrategyConfig::TopicName => {
                    crate::KafkaSubjectNameStrategy::TopicName
                }
                KafkaSubjectNameStrategyConfig::RecordName => {
                    crate::KafkaSubjectNameStrategy::RecordName
                }
                KafkaSubjectNameStrategyConfig::TopicRecordName => {
                    crate::KafkaSubjectNameStrategy::TopicRecordName
                }
            },
            wire_format: match self.wire_format {
                KafkaSchemaWireFormatConfig::Off => crate::KafkaSchemaWireFormat::Off,
                KafkaSchemaWireFormatConfig::Auto => crate::KafkaSchemaWireFormat::Auto,
                KafkaSchemaWireFormatConfig::Required => crate::KafkaSchemaWireFormat::Required,
            },
            schema_id_header: self.schema_id_header.clone(),
            cache_max_entries: self.cache_max_entries,
            cache_max_bytes: self.cache_max_bytes,
            decoder_cache_max_entries: self.decoder_cache_max_entries,
            cache_ttl: Duration::from_secs(self.cache_ttl_secs),
            negative_cache_ttl: Duration::from_millis(self.negative_cache_ttl_ms),
            max_response_bytes: self.max_response_bytes,
            max_schema_bytes: self.max_schema_bytes,
            max_reference_depth: self.max_reference_depth,
            max_references: self.max_references,
            max_total_schema_bytes: self.max_total_schema_bytes,
        };
        runtime.validate().map_err(ConfigError::Parse)?;
        Ok(runtime)
    }
}

const fn default_sr_connect_timeout_ms() -> u64 {
    3_000
}

const fn default_sr_request_timeout_ms() -> u64 {
    10_000
}

const fn default_sr_max_attempts() -> u32 {
    3
}

const fn default_sr_retry_initial_ms() -> u64 {
    100
}

const fn default_sr_retry_max_ms() -> u64 {
    2_000
}

const fn default_sr_max_concurrent_requests() -> usize {
    4
}

fn default_sr_schema_id_header() -> String {
    "x-rouse-schema-id".to_owned()
}

const fn default_sr_cache_max_entries() -> usize {
    1_024
}

const fn default_sr_cache_max_bytes() -> usize {
    64 << 20
}

const fn default_sr_decoder_cache_max_entries() -> usize {
    1_024
}

const fn default_sr_negative_cache_ttl_ms() -> u64 {
    5_000
}

const fn default_sr_cache_ttl_secs() -> u64 {
    3_600
}

const fn default_sr_max_response_bytes() -> usize {
    4 << 20
}

const fn default_sr_max_schema_bytes() -> usize {
    1 << 20
}

const fn default_sr_max_reference_depth() -> usize {
    8
}

const fn default_sr_max_references() -> usize {
    64
}

const fn default_sr_max_total_schema_bytes() -> usize {
    8 << 20
}

fn default_kafka_client_id() -> String {
    "rouse-agent".to_owned()
}

const fn default_kafka_retry_backoff_ms() -> u64 {
    200
}

const fn default_kafka_session_timeout_ms() -> u64 {
    30_000
}

const fn default_kafka_max_poll_interval_ms() -> u64 {
    300_000
}

const fn default_kafka_revocation_timeout_ms() -> u64 {
    10_000
}

const fn default_kafka_commit_timeout_ms() -> u64 {
    15_000
}

impl KafkaPullEntryConfig {
    /// Проверяет обязательные поля и согласованность лимитов до подключения к брокеру.
    pub fn validate(&self) -> Result<(), ConfigError> {
        if self.stream.trim().is_empty() {
            return Err(ConfigError::Parse(
                "kafka_pull.stream не должен быть пустым".to_owned(),
            ));
        }
        if self.bootstrap_servers.trim().is_empty() {
            return Err(ConfigError::Parse(format!(
                "kafka_pull[{stream}].bootstrap_servers не должен быть пустым",
                stream = self.stream
            )));
        }
        if self.group_id.trim().is_empty()
            || self.topics.is_empty()
            || self.topics.iter().any(|t| t.trim().is_empty())
        {
            return Err(ConfigError::Parse(format!(
                "kafka_pull[{stream}]: group_id и непустой список topics обязательны",
                stream = self.stream
            )));
        }
        if self.retry_backoff_ms == 0 {
            return Err(ConfigError::Parse(format!(
                "kafka_pull[{stream}].retry_backoff_ms должен быть > 0",
                stream = self.stream
            )));
        }
        let lag = &self.lag_limits;
        if lag.max_in_flight_records == 0
            || lag.max_in_flight_bytes == 0
            || lag.channel_capacity == 0
        {
            return Err(ConfigError::Parse(format!(
                "kafka_pull[{stream}]: лимиты lag backpressure и channel_capacity должны быть > 0",
                stream = self.stream
            )));
        }
        if lag.high_watermark_pct == 0
            || lag.high_watermark_pct > 100
            || lag.low_watermark_pct >= lag.high_watermark_pct
        {
            return Err(ConfigError::Parse(format!(
                "kafka_pull[{stream}]: требуется 0 < low_watermark_pct < high_watermark_pct <= 100",
                stream = self.stream
            )));
        }
        let batch = &self.batch_limits;
        if batch.max_records == 0 || batch.max_bytes == 0 || batch.max_wait_ms == 0 {
            return Err(ConfigError::Parse(format!(
                "kafka_pull[{stream}]: параметры batch_limits должны быть > 0",
                stream = self.stream
            )));
        }
        if self.session_timeout_ms == 0
            || self.max_poll_interval_ms == 0
            || self.revocation_timeout_ms == 0
            || self.commit_timeout_ms == 0
            || self.revocation_timeout_ms >= self.max_poll_interval_ms
        {
            return Err(ConfigError::Parse(format!(
                "kafka_pull[{stream}]: таймауты должны быть > 0, а revocation_timeout_ms < max_poll_interval_ms",
                stream = self.stream
            )));
        }
        #[cfg(all(feature = "arrow", feature = "schemas"))]
        if let Some(registry) = &self.schema_registry {
            registry.to_runtime().map_err(|err| {
                ConfigError::Parse(format!(
                    "kafka_pull[{stream}].schema_registry: {err}",
                    stream = self.stream
                ))
            })?;
        }
        if let Some(cols) = &self.record_columns {
            if cols.is_empty() {
                return Err(ConfigError::Parse(format!(
                    "kafka_pull[{stream}].record_columns не должен быть пустым списком",
                    stream = self.stream
                )));
            }
            let mut seen = std::collections::BTreeSet::new();
            for col in cols {
                if col.trim().is_empty() || !seen.insert(col.as_str()) {
                    return Err(ConfigError::Parse(format!(
                        "kafka_pull[{stream}].record_columns: имена колонок должны быть непустыми и без дублей",
                        stream = self.stream
                    )));
                }
            }
        }
        Ok(())
    }
}

/// Параметры процесса, фиксируемые при старте и неизменяемые при hot reload.
///
/// `Eq` не выводится из-за `f64` (`sample_ratio`) в секции `[otel]`.
#[derive(Debug, Clone, PartialEq)]
struct StartupConfig {
    config_source: ConfigSourceMode,
    listen_http: SocketAddr,
    outbox_dir: PathBuf,
    max_outbox_bytes: u64,
    ingress: IngressConfig,
    control: Option<ControlConfig>,
    kafka_pull: Vec<KafkaPullEntryConfig>,
    p2p: Option<P2pSectionConfig>,
    otel: Option<rouse_telemetry::OtelConfig>,
    batching: BatchingConfig,
    memory_store: MemoryStoreConfig,
    clickhouse: ClickHouseSectionConfig,
    schema_registries: BTreeMap<String, KafkaSchemaRegistryConfigDto>,
    route_storage: BTreeMap<String, StorageBackend>,
}

impl From<&AgentConfig> for StartupConfig {
    fn from(config: &AgentConfig) -> Self {
        Self {
            config_source: config.config_source,
            listen_http: config.listen_http,
            outbox_dir: config.outbox_dir.clone(),
            max_outbox_bytes: config.max_outbox_bytes,
            ingress: config.ingress.clone(),
            control: config.control.clone(),
            kafka_pull: config.kafka_pull.clone(),
            p2p: config.p2p.clone(),
            otel: config.otel.clone(),
            batching: config.batching.clone(),
            memory_store: config.memory_store.clone(),
            clickhouse: config.clickhouse,
            schema_registries: config.schema_registries.clone(),
            route_storage: config
                .routes
                .iter()
                .map(|(stream, route)| (stream.clone(), route.storage))
                .collect(),
        }
    }
}

impl StartupConfig {
    fn check_unchanged(&self, next: &Self) -> Result<(), ConfigError> {
        if self.config_source != next.config_source {
            return Err(ConfigError::StartupOnlyChanged {
                field: "config_source",
            });
        }
        if self.listen_http != next.listen_http {
            return Err(ConfigError::StartupOnlyChanged {
                field: "listen_http",
            });
        }
        if self.outbox_dir != next.outbox_dir {
            return Err(ConfigError::StartupOnlyChanged {
                field: "outbox_dir",
            });
        }
        if self.max_outbox_bytes != next.max_outbox_bytes {
            return Err(ConfigError::StartupOnlyChanged {
                field: "max_outbox_bytes",
            });
        }
        if self.ingress.listen_grpc != next.ingress.listen_grpc {
            return Err(ConfigError::StartupOnlyChanged {
                field: "ingress.listen_grpc",
            });
        }
        if self.ingress.listen_unified != next.ingress.listen_unified {
            return Err(ConfigError::StartupOnlyChanged {
                field: "ingress.listen_unified",
            });
        }
        if self.ingress.udp != next.ingress.udp {
            return Err(ConfigError::StartupOnlyChanged {
                field: "ingress.udp",
            });
        }
        if self.ingress.max_ingress_bytes != next.ingress.max_ingress_bytes {
            return Err(ConfigError::StartupOnlyChanged {
                field: "ingress.max_ingress_bytes",
            });
        }
        if self.ingress.relaxed_sync_interval_ms != next.ingress.relaxed_sync_interval_ms {
            return Err(ConfigError::StartupOnlyChanged {
                field: "ingress.relaxed_sync_interval_ms",
            });
        }
        if self.ingress.max_in_flight_requests != next.ingress.max_in_flight_requests {
            return Err(ConfigError::StartupOnlyChanged {
                field: "ingress.max_in_flight_requests",
            });
        }
        if self.ingress.max_in_flight_body_bytes != next.ingress.max_in_flight_body_bytes {
            return Err(ConfigError::StartupOnlyChanged {
                field: "ingress.max_in_flight_body_bytes",
            });
        }
        if self.ingress.durability != next.ingress.durability {
            return Err(ConfigError::StartupOnlyChanged {
                field: "ingress.durability",
            });
        }
        if self.ingress.retry_after_secs != next.ingress.retry_after_secs {
            return Err(ConfigError::StartupOnlyChanged {
                field: "ingress.retry_after_secs",
            });
        }
        if self.control != next.control {
            return Err(ConfigError::StartupOnlyChanged { field: "control" });
        }
        if self.kafka_pull != next.kafka_pull {
            return Err(ConfigError::StartupOnlyChanged {
                field: "kafka_pull",
            });
        }
        if self.p2p != next.p2p {
            return Err(ConfigError::StartupOnlyChanged { field: "p2p" });
        }
        if self.otel != next.otel {
            return Err(ConfigError::StartupOnlyChanged { field: "otel" });
        }
        if self.batching != next.batching {
            return Err(ConfigError::StartupOnlyChanged { field: "batching" });
        }
        if self.memory_store != next.memory_store {
            return Err(ConfigError::StartupOnlyChanged {
                field: "memory_store",
            });
        }
        if self.clickhouse.transport != next.clickhouse.transport {
            return Err(ConfigError::StartupOnlyChanged {
                field: "clickhouse.transport",
            });
        }
        if self.schema_registries != next.schema_registries {
            return Err(ConfigError::StartupOnlyChanged {
                field: "schema_registries",
            });
        }
        for (stream, old_storage) in &self.route_storage {
            if next
                .route_storage
                .get(stream)
                .is_some_and(|new_storage| new_storage != old_storage)
            {
                // `field` имеет тип `&'static str`, поэтому имя потока передаётся в общем поле группы.
                let _ = stream;
                return Err(ConfigError::StartupOnlyChanged {
                    field: "routes.storage",
                });
            }
        }
        Ok(())
    }
}

/// Встроенный адрес `listen_http` по умолчанию (`127.0.0.1:13380`).
pub fn default_listen_http() -> SocketAddr {
    "127.0.0.1:13380"
        .parse()
        .expect("валидный SocketAddr по умолчанию")
}

/// Встроенный каталог `outbox_dir` по умолчанию (`/var/lib/rouse/outbox`).
pub fn default_outbox_dir() -> PathBuf {
    PathBuf::from("/var/lib/rouse/outbox")
}

fn default_max_outbox_bytes() -> u64 {
    8 << 30
}

/// Десериализует `routes` через общий десериализатор `rouse-core` с отклонением повторных ключей.
fn deserialize_unique_routes<'de, D>(
    deserializer: D,
) -> Result<BTreeMap<String, StreamRoute>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    rouse_core::deserialize_unique_stream_routes(deserializer)
}

impl AgentConfig {
    /// Встроенный безопасный аварийный конфиг с пустыми маршрутами для старта при битом `-c`.
    ///
    /// `generation = 1`, пустые `routes`/`schemas`/`transforms`, стандартные лимиты и секции.
    /// Пустой живой `routes` снимка отклоняет любой пуш на ingress до записи в WAL (HTTP 400).
    pub fn fallback_default() -> Self {
        Self {
            generation: 1,
            config_source: ConfigSourceMode::Auto,
            listen_http: default_listen_http(),
            outbox_dir: default_outbox_dir(),
            max_outbox_bytes: default_max_outbox_bytes(),
            ingress: IngressConfig::default(),
            routes: BTreeMap::new(),
            schemas: BTreeMap::new(),
            transforms: Vec::new(),
            control: None,
            kafka_pull: Vec::new(),
            p2p: None,
            otel: None,
            batching: BatchingConfig::default(),
            memory_store: MemoryStoreConfig::default(),
            clickhouse: ClickHouseSectionConfig::default(),
            schema_registries: BTreeMap::new(),
        }
    }

    /// Проверяет секции `batching`, `memory_store`, `schema_registries`, ссылки `push_schema`
    /// и поля `kafka_pull` до компиляции/применения конфигурации.
    pub fn validate(&self) -> Result<(), ConfigError> {
        if self.generation == 0 {
            return Err(ConfigError::Parse(
                "generation должен быть >= 1 (поколение 0 не проходит fencing начального снапшота)"
                    .to_owned(),
            ));
        }
        self.batching.validate()?;
        self.memory_store.validate()?;
        for (name, dto) in &self.schema_registries {
            if name.trim().is_empty() {
                return Err(ConfigError::Parse(
                    "имя профиля в schema_registries не должно быть пустым".to_owned(),
                ));
            }
            #[cfg(all(feature = "arrow", feature = "schemas"))]
            dto.to_runtime()
                .map_err(|err| ConfigError::Parse(format!("schema_registries.{name}: {err}")))?;
            #[cfg(not(all(feature = "arrow", feature = "schemas")))]
            let _ = dto;
        }
        for (stream, route) in &self.routes {
            if stream.contains('@') {
                return Err(ConfigError::Parse(format!(
                    "routes.{stream}: ключ маршрута не должен содержать '@' — суффикс шарда @N указывается в запросе, а ключ routes задаётся без него"
                )));
            }
            if let Some(ov) = &route.batching {
                for (field, value) in [
                    ("max_rows", ov.max_rows),
                    ("max_bytes", ov.max_bytes),
                    ("max_wait_ms", ov.max_wait_ms),
                ] {
                    if value == Some(0) {
                        return Err(ConfigError::Parse(format!(
                            "routes.{stream}.batching.{field} должен быть > 0 (или не задан)"
                        )));
                    }
                }
                if ov.max_bytes.unwrap_or(self.batching.max_bytes)
                    > self.batching.max_buffered_bytes
                {
                    return Err(ConfigError::Parse(format!(
                        "routes.{stream}.batching.max_bytes не должен превышать batching.max_buffered_bytes"
                    )));
                }
            }
            if let Some(ps) = &route.push_schema {
                for (field, value) in [
                    ("registry", ps.registry.as_deref()),
                    ("subject", ps.subject.as_deref()),
                    ("raw_source_path", ps.raw_source_path.as_deref()),
                ] {
                    if value.is_some_and(|v| v.trim().is_empty()) {
                        return Err(ConfigError::Parse(format!(
                            "routes.{stream}.push_schema.{field} не должен быть пустым"
                        )));
                    }
                }
                if let Some(registry) = &ps.registry
                    && !self.schema_registries.contains_key(registry)
                {
                    return Err(ConfigError::Parse(format!(
                        "routes.{stream}.push_schema.registry ссылается на неизвестный профиль {registry:?}"
                    )));
                }
                if let Some(mapping_id) = ps.mapping_schema_id
                    && !self.schemas.contains_key(&SchemaId(mapping_id))
                {
                    return Err(ConfigError::Parse(format!(
                        "routes.{stream}.push_schema.mapping_schema_id ссылается на отсутствующую в schemas схему {mapping_id}"
                    )));
                }
                if !route.schema_validation {
                    // Без URL/endpoint: реестр профиля идентифицируется только именем маршрута.
                    tracing::warn!(
                        stream = %stream,
                        "задан push_schema при schema_validation=false: проверка схемой и нормализация отключены, push_schema не применяется до schema_validation = true"
                    );
                }
            }
        }
        for entry in &self.kafka_pull {
            entry.validate()?;
        }
        Ok(())
    }

    /// Компилирует локальный конфиг в неизменяемый [`RuntimeSnapshot`] с BLAKE3-хешем.
    pub fn compile(mut self, created_at_unix_ms: u64) -> Result<RuntimeSnapshot, ConfigError> {
        self.validate()?;
        let generation = Generation(self.generation);
        for route in self.routes.values_mut() {
            for pool in route.pools.values_mut() {
                for replica in &mut pool.replicas {
                    replica.endpoint = rouse_core::normalize_endpoint(&replica.endpoint)?;
                }
            }
        }
        let mut snapshot = RuntimeSnapshot {
            generation,
            bundle_hash: BundleHash::ZERO,
            routes: rouse_core::RouteSnapshot {
                generation,
                streams: self.routes,
            },
            schemas: SchemaSnapshot {
                generation,
                schemas: self.schemas,
            },
            transforms: self.transforms,
            created_at_unix_ms,
        };
        snapshot.bundle_hash = snapshot.compute_bundle_hash()?;
        snapshot.verify_integrity()?;
        Ok(snapshot)
    }
}

/// Одна ошибка конфигурации агента, найденная офлайн-валидацией или линтером.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConfigIssue {
    /// Путь к полю или секции конфигурации (например `batching.drop_missing_tabel`).
    pub path: String,
    /// Понятное человеку описание ошибки.
    pub message: String,
}

impl ConfigIssue {
    fn new(path: impl Into<String>, message: impl Into<String>) -> Self {
        Self {
            path: path.into(),
            message: message.into(),
        }
    }
}

fn issue_path_from_message(message: &str) -> String {
    let body = message
        .strip_prefix("ошибка разбора конфига: ")
        .unwrap_or(message)
        .trim();
    let token = body
        .split_whitespace()
        .next()
        .unwrap_or("config")
        .trim_end_matches(':');
    if token.is_empty() || token.len() > 120 {
        "config".to_owned()
    } else {
        token.to_owned()
    }
}

fn push_unique_issue(issues: &mut Vec<ConfigIssue>, issue: ConfigIssue) {
    if !issues
        .iter()
        .any(|existing| existing.message == issue.message)
    {
        issues.push(issue);
    }
}

fn kafka_issue_path(idx: usize, message: &str) -> String {
    for field in [
        "bootstrap_servers",
        "retry_backoff_ms",
        "record_columns",
        "schema_registry",
        "session_timeout_ms",
        "max_poll_interval_ms",
        "revocation_timeout_ms",
        "commit_timeout_ms",
        "stream",
        "group_id",
        "topics",
        "lag_limits",
        "batch_limits",
        "security",
    ] {
        if message.contains(field) {
            return format!("kafka_pull[{idx}].{field}");
        }
    }
    format!("kafka_pull[{idx}]")
}

/// Общая с боевым стартом офлайн-проверка секций и параметров агента.
///
/// Собирает все независимые ошибки (не останавливаясь на первой), не открывает сокеты,
/// файлы состояния и сетевые подключения. Пустой вектор означает отсутствие ошибок.
pub fn validate_startup_sections(config: &AgentConfig) -> Vec<ConfigIssue> {
    let mut issues = Vec::new();

    if let Err(err) = config.validate() {
        let msg = err.to_string();
        let path = issue_path_from_message(&msg);
        push_unique_issue(&mut issues, ConfigIssue::new(path, msg));
    }
    if let Err(err) = config.batching.validate() {
        let msg = err.to_string();
        let path = issue_path_from_message(&msg);
        push_unique_issue(&mut issues, ConfigIssue::new(path, msg));
    }
    if let Err(err) = config.memory_store.validate() {
        let msg = err.to_string();
        let path = issue_path_from_message(&msg);
        push_unique_issue(&mut issues, ConfigIssue::new(path, msg));
    }
    for (path, msg) in config.ingress.collect_issues(config.listen_http) {
        push_unique_issue(&mut issues, ConfigIssue::new(path, msg));
    }

    if config.config_source != ConfigSourceMode::Static
        && let Some(control) = &config.control
    {
        if let Err(err) = control.validate() {
            issues.push(ConfigIssue::new("control", err.to_string()));
        }
        if control.is_nats() {
            #[cfg(not(feature = "control-nats"))]
            issues.push(ConfigIssue::new(
                "control.url",
                ConfigError::ControlNatsFeatureDisabled.to_string(),
            ));
        } else {
            #[cfg(not(feature = "control-http"))]
            issues.push(ConfigIssue::new(
                "control.url",
                ConfigError::ControlFeatureDisabled.to_string(),
            ));
        }
    }

    #[cfg(not(feature = "kafka"))]
    if !config.kafka_pull.is_empty() {
        issues.push(ConfigIssue::new(
            "kafka_pull",
            ConfigError::KafkaFeatureDisabled.to_string(),
        ));
    }
    #[cfg(all(feature = "kafka", not(all(feature = "arrow", feature = "schemas"))))]
    if !config.kafka_pull.is_empty() {
        issues.push(ConfigIssue::new(
            "kafka_pull",
            "секция kafka_pull требует фичи kafka, arrow и schemas",
        ));
    }

    if let Some(p2p) = &config.p2p {
        #[cfg(feature = "p2p")]
        if let Err(err) = p2p.to_p2p_config() {
            issues.push(ConfigIssue::new("p2p", err.to_string()));
        }
        #[cfg(not(feature = "p2p"))]
        {
            if let Err(err) = p2p.validate() {
                issues.push(ConfigIssue::new("p2p", err.to_string()));
            }
            issues.push(ConfigIssue::new(
                "p2p",
                ConfigError::P2pFeatureDisabled.to_string(),
            ));
        }
        for other in [
            Some(config.listen_http),
            config.ingress.listen_grpc,
            config.ingress.listen_unified,
        ]
        .into_iter()
        .flatten()
        {
            if tcp_addrs_overlap(p2p.listen, other) {
                issues.push(ConfigIssue::new(
                    "p2p.listen",
                    format!(
                        "p2p.listen ({}) конфликтует с TCP-слушателем ({other}) по порту и адресу",
                        p2p.listen
                    ),
                ));
            }
        }
    }

    #[cfg(all(feature = "arrow", feature = "schemas"))]
    for (name, dto) in &config.schema_registries {
        if let Err(err) = dto.to_runtime() {
            let err = ConfigError::Parse(format!("schema_registries.{name}: {err}"));
            let msg = err.to_string();
            let path = issue_path_from_message(&msg);
            push_unique_issue(&mut issues, ConfigIssue::new(path, msg));
        }
    }

    for (idx, entry) in config.kafka_pull.iter().enumerate() {
        if let Err(err) = entry.validate() {
            let msg = err.to_string();
            let path = kafka_issue_path(idx, &msg);
            push_unique_issue(&mut issues, ConfigIssue::new(path, msg));
        }
        let security_pem = match &entry.security {
            KafkaSecurityConfigDto::Ssl { ca_pem }
            | KafkaSecurityConfigDto::SaslSsl { ca_pem, .. } => ca_pem.as_deref(),
            KafkaSecurityConfigDto::Plaintext | KafkaSecurityConfigDto::SaslPlaintext { .. } => {
                None
            }
        };
        if let Some(pem) = security_pem {
            use rustls_pki_types::pem::PemObject;
            let parsed: Result<Vec<rustls_pki_types::CertificateDer<'_>>, _> =
                rustls_pki_types::CertificateDer::pem_slice_iter(pem.as_bytes()).collect();
            match parsed {
                Ok(certs) if !certs.is_empty() => {}
                _ => push_unique_issue(
                    &mut issues,
                    ConfigIssue::new(
                        format!("kafka_pull[{idx}].security.ca_pem"),
                        "некорректный PEM CA в kafka_pull security.ca_pem: ожидается непустой блок CERTIFICATE",
                    ),
                ),
            }
        }
        #[cfg(feature = "kafka")]
        if entry.validate().is_ok()
            && let Err(err) = crate::KafkaRdkafkaConfig::from_pull_entry(entry).validate()
        {
            push_unique_issue(
                &mut issues,
                ConfigIssue::new(format!("kafka_pull[{idx}]"), err.to_string()),
            );
        }
    }

    #[cfg(all(feature = "arrow", feature = "schemas"))]
    {
        for (name, dto) in &config.schema_registries {
            if let Some(pem) = &dto.ca_pem
                && let Err(msg) = crate::schema_registry::build_ca_cert(pem)
            {
                issues.push(ConfigIssue::new(
                    format!("schema_registries.{name}.ca_pem"),
                    msg,
                ));
            }
        }
        for (idx, entry) in config.kafka_pull.iter().enumerate() {
            if let Some(pem) = entry
                .schema_registry
                .as_ref()
                .and_then(|sr| sr.ca_pem.as_deref())
                && let Err(msg) = crate::schema_registry::build_ca_cert(pem)
            {
                issues.push(ConfigIssue::new(
                    format!("kafka_pull[{idx}].schema_registry.ca_pem"),
                    msg,
                ));
            }
        }
    }

    if let Err(err) = validate_otel_config(config.otel.as_ref()) {
        issues.push(ConfigIssue::new("otel", err.to_string()));
    }

    issues
}

/// Успешный результат офлайн-линтинга конфигурации агента.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LintReport {
    /// Число маршрутов в скомпилированном из файла снапшоте.
    pub routes: usize,
    /// BLAKE3-хеш бандла, вычисленный компиляцией проверяемого файла (не из кэша).
    pub bundle_hash: BundleHash,
}

/// Разбирает текст конфига тем же форматом, что и боевой загрузчик, собирая неизвестные ключи.
pub(crate) fn parse_with_unknown_keys(
    content: &str,
    format: ConfigFormat,
) -> (
    Result<AgentConfig, String>,
    std::collections::BTreeSet<String>,
) {
    let mut ignored = std::collections::BTreeSet::new();
    let parsed: Result<AgentConfig, String> = match format {
        ConfigFormat::Toml => match toml::Deserializer::parse(content) {
            Ok(deserializer) => serde_ignored::deserialize(deserializer, |p| {
                ignored.insert(p.to_string());
            })
            .map_err(|err| err.to_string()),
            Err(err) => Err(err.to_string()),
        },
        ConfigFormat::Yaml => {
            let deserializer = serde_yaml::Deserializer::from_str(content);
            serde_ignored::deserialize(deserializer, |p| {
                ignored.insert(p.to_string());
            })
            .map_err(|err| err.to_string())
        }
    };
    (parsed, ignored)
}

/// Структурированный результат офлайн-проверки текста конфигурации в памяти.
///
/// Критические ошибки (`errors`) означают, что конфиг нельзя применять; неизвестные
/// ключи (`warnings`) не мешают работе агента, но учитываются строгим CLI-линтером.
#[derive(Debug, Clone)]
pub struct ConfigCheckReport {
    parsed: Option<AgentConfig>,
    snapshot: Option<RuntimeSnapshot>,
    /// Фатальные ошибки синтаксиса, валидации, компиляции или подготовки схем/VRL.
    pub errors: Vec<ConfigIssue>,
    /// Предупреждения о неизвестных ключах конфигурации.
    pub warnings: Vec<ConfigIssue>,
}

impl ConfigCheckReport {
    fn invalid(errors: Vec<ConfigIssue>, warnings: Vec<ConfigIssue>) -> Self {
        Self {
            parsed: None,
            snapshot: None,
            errors,
            warnings,
        }
    }

    /// Возвращает `true`, только если фатальных ошибок нет.
    pub fn is_ok(&self) -> bool {
        self.errors.is_empty()
    }

    /// Возвращает проверенный [`AgentConfig`] строго при отсутствии фатальных ошибок.
    pub fn ok_config(&self) -> Option<&AgentConfig> {
        if self.errors.is_empty() {
            self.parsed.as_ref()
        } else {
            None
        }
    }

    /// Возвращает скомпилированный снимок, если проверка прошла без фатальных ошибок.
    pub fn snapshot(&self) -> Option<&RuntimeSnapshot> {
        if self.errors.is_empty() {
            self.snapshot.as_ref()
        } else {
            None
        }
    }
}

/// Чистая офлайн-проверка текста конфигурации в памяти без чтения файлов и сети.
///
/// Прогоняет разбор сбора неизвестных ключей, `validate_startup_sections`, `compile()`
/// и `AgentPreparer::prepare` (компиляция схем и VRL). Неизвестные ключи попадают в
/// `warnings`, все остальные проблемы — в `errors`; `parsed` заполняется только при
/// `errors.is_empty()`.
pub async fn lint_config_text(content: &str, format: ConfigFormat) -> ConfigCheckReport {
    use crate::control::RuntimePreparer as _;

    let (parsed, ignored) = parse_with_unknown_keys(content, format);
    let warnings: Vec<ConfigIssue> = ignored
        .into_iter()
        .map(|key| {
            ConfigIssue::new(
                key,
                "неизвестный параметр (опечатка?) — будет проигнорирован, проверьте имя ключа",
            )
        })
        .collect();

    let config = match parsed {
        Ok(config) => config,
        Err(err) => {
            return ConfigCheckReport::invalid(
                vec![ConfigIssue::new(
                    "config",
                    format!("ошибка разбора конфига: {err}"),
                )],
                warnings,
            );
        }
    };

    let mut errors = validate_startup_sections(&config);
    let validate_err_msg = config.validate().err().map(|err| err.to_string());
    match config.clone().compile(now_unix_ms()) {
        Ok(snapshot) => {
            if let Err(err) = (crate::control::AgentPreparer).prepare(&snapshot).await {
                let msg = err.to_string();
                let path = if msg.contains("VRL") || msg.contains("трансформац") {
                    "transforms"
                } else {
                    "schemas"
                };
                errors.push(ConfigIssue::new(path, msg));
            }
            if errors.is_empty() {
                ConfigCheckReport {
                    parsed: Some(config),
                    snapshot: Some(snapshot),
                    errors,
                    warnings,
                }
            } else {
                ConfigCheckReport::invalid(errors, warnings)
            }
        }
        Err(err) => {
            let msg = err.to_string();
            if validate_err_msg.as_deref() != Some(msg.as_str()) {
                errors.push(ConfigIssue::new("routes", msg));
            }
            ConfigCheckReport::invalid(errors, warnings)
        }
    }
}

/// Чистый офлайн-линтер конфигурации агента (`--lint` и `--check-config`).
///
/// Не создаёт каталогов и файлов, не читает и не пишет `state.json`/`blobs`, не открывает
/// WAL и TCP/UDP-сокеты, не создаёт OTLP exporter и не выполняет сетевых запросов.
/// Проверяет синтаксис и неизвестные ключи, `validate_startup_sections`, `compile()`
/// и `AgentPreparer::prepare` (компиляция схем и VRL в памяти). В строгом режиме
/// неизвестные ключи из `warnings` превращаются в ошибки линтера.
pub async fn lint_agent_config(path: &Path) -> Result<LintReport, Vec<ConfigIssue>> {
    let content = match std::fs::read_to_string(path) {
        Ok(content) => content,
        Err(err) => {
            return Err(vec![ConfigIssue::new(
                path.display().to_string(),
                format!("ошибка чтения файла конфигурации: {err}"),
            )]);
        }
    };
    let format = match ConfigFormat::from_path(path) {
        Ok(format) => format,
        Err(err) => return Err(vec![ConfigIssue::new("config", err.to_string())]),
    };

    let report = lint_config_text(&content, format).await;
    // В строгом CLI неизвестные ключи идут первыми в списке ошибок, как и раньше.
    let mut issues = report.warnings;
    issues.extend(report.errors);
    if !issues.is_empty() {
        return Err(issues);
    }
    match report.snapshot {
        Some(snapshot) => Ok(LintReport {
            routes: snapshot.routes.streams.len(),
            bundle_hash: snapshot.bundle_hash,
        }),
        None => Err(vec![ConfigIssue::new(
            "config",
            "конфигурация прошла проверки, но итоговый снимок не был собран",
        )]),
    }
}

/// Локальный TOML/YAML-источник конфигурации.
///
/// При ошибочном reload активный снапшот в [`SnapshotStore`] не изменяется.
pub struct LocalConfigSource {
    path: PathBuf,
    store: Arc<SnapshotStore>,
    poll_interval: Duration,
    startup: Arc<Mutex<Option<StartupConfig>>>,
}

impl LocalConfigSource {
    /// Создаёт источник для файла `path` и атомарного хранилища `store`.
    pub fn new(path: impl Into<PathBuf>, store: Arc<SnapshotStore>) -> Self {
        Self {
            path: path.into(),
            store,
            poll_interval: Duration::from_millis(500),
            startup: Arc::new(Mutex::new(None)),
        }
    }

    /// Задаёт интервал опроса изменений файла.
    pub fn with_poll_interval(mut self, interval: Duration) -> Self {
        self.poll_interval = interval;
        self
    }

    fn parse_config(
        &self,
        content: &str,
        format: ConfigFormat,
    ) -> Result<AgentConfig, ConfigError> {
        let parsed: AgentConfig = match format {
            ConfigFormat::Toml => {
                toml::from_str(content).map_err(|e| ConfigError::Parse(e.to_string()))?
            }
            ConfigFormat::Yaml => {
                serde_yaml::from_str(content).map_err(|e| ConfigError::Parse(e.to_string()))?
            }
        };
        if let Some(startup) = self.startup.lock().ok().and_then(|guard| guard.clone()) {
            startup.check_unchanged(&StartupConfig::from(&parsed))?;
        }
        parsed.ingress.validate(parsed.listen_http)?;
        parsed.validate()?;
        Ok(parsed)
    }

    fn remember_startup(&self, startup: &StartupConfig) {
        if let Ok(mut guard) = self.startup.lock() {
            let _ = guard.get_or_insert_with(|| startup.clone());
        }
    }

    /// Разбирает текст конфигурации в указанном формате и компилирует его.
    pub fn parse_and_compile(
        &self,
        content: &str,
        format: ConfigFormat,
    ) -> Result<RuntimeSnapshot, ConfigError> {
        let parsed = self.parse_config(content, format)?;
        parsed.compile(now_unix_ms())
    }

    /// Проверяет и атомарно активирует текстовый конфиг; при ошибке возвращает прежний `Arc`.
    pub fn apply_text(
        &self,
        content: &str,
        format: ConfigFormat,
    ) -> Result<Arc<RuntimeSnapshot>, ConfigError> {
        let parsed = self.parse_config(content, format)?;
        let startup = StartupConfig::from(&parsed);
        let next = parsed.compile(now_unix_ms())?;
        let active = self.store.activate(None, next)?;
        self.remember_startup(&startup);
        Ok(active)
    }

    fn read_file(&self) -> Result<(RuntimeSnapshot, StartupConfig), ConfigError> {
        let parsed = self.load_agent_config()?;
        let startup = StartupConfig::from(&parsed);
        let snapshot = parsed.compile(now_unix_ms())?;
        Ok((snapshot, startup))
    }

    /// Читает и разбирает исходный [`AgentConfig`] без компиляции снапшота.
    ///
    /// Нужен composition root при старте для startup-only параметров (`listen_http`,
    /// `outbox_dir`, `ingress`).
    pub fn load_agent_config(&self) -> Result<AgentConfig, ConfigError> {
        let content = std::fs::read_to_string(&self.path).map_err(|source| ConfigError::Io {
            path: self.path.clone(),
            source,
        })?;
        let format = ConfigFormat::from_path(&self.path)?;
        self.parse_config(&content, format)
    }
}

impl ConfigSource for LocalConfigSource {
    async fn load(&self) -> Result<RuntimeSnapshot, ConfigError> {
        self.read_file().map(|(snapshot, _)| snapshot)
    }

    async fn watch(&self, cancel: CancellationToken) -> Result<ConfigWatch, ConfigError> {
        self.watch_snapshots(cancel).await
    }
}

const WATCH_HISTORY_CAP: usize = 64;

fn push_bounded_hash(queue: &mut std::collections::VecDeque<BundleHash>, hash: BundleHash) {
    if queue.contains(&hash) {
        return;
    }
    queue.push_back(hash);
    while queue.len() > WATCH_HISTORY_CAP {
        queue.pop_front();
    }
}

fn rejected_path_variant(path: &Path, ts_ms: u64, seq: u32) -> PathBuf {
    let mut name = path.as_os_str().to_os_string();
    if seq == 0 {
        name.push(format!(".rejected-{ts_ms}"));
    } else {
        name.push(format!(".rejected-{ts_ms}-{seq}"));
    }
    PathBuf::from(name)
}

fn unique_rejected_path(path: &Path, ts_ms: u64) -> PathBuf {
    let mut candidate = rejected_path_variant(path, ts_ms, 0);
    let mut seq = 0u32;
    while candidate.exists() {
        seq = seq.saturating_add(1);
        candidate = rejected_path_variant(path, ts_ms, seq);
    }
    candidate
}

/// Переименовывает битый файл конфигурации в уникальный `<path>.rejected-<unix_ms>` атомарным rename.
///
/// Если целевой суффикс уже занят, подбирается суффикс `-1`, `-2` (перезапись исключена).
pub async fn quarantine_config_file(path: &Path) -> std::io::Result<PathBuf> {
    let path = path.to_path_buf();
    tokio::task::spawn_blocking(move || {
        let candidate = unique_rejected_path(&path, now_unix_ms());
        std::fs::rename(&path, &candidate)?;
        Ok(candidate)
    })
    .await
    .map_err(|err| std::io::Error::other(format!("задача карантина прервана: {err}")))?
}

/// Единая функция построения `LocalRouteContext` из `AgentConfig` для старта и локального reload.
pub fn local_route_context_from_config(config: &AgentConfig) -> crate::control::LocalRouteContext {
    crate::control::LocalRouteContext {
        schema_registries: config.schema_registries.keys().cloned().collect(),
        max_buffered_bytes: config.batching.max_buffered_bytes,
    }
}

/// Пути sidecar/кэша из валидного конфига по тому же правилу, что и боевой старт.
pub fn bootstrap_paths_for_config(config: &AgentConfig) -> crate::control::BootstrapPaths {
    crate::control::BootstrapPaths {
        outbox_dir: config.outbox_dir.clone(),
        state_dir: config.control.as_ref().map_or_else(
            || config.outbox_dir.join("control-cache"),
            |c| c.state_dir.clone(),
        ),
        listen_http: config.listen_http,
    }
}

fn lenient_fallback_paths(
    raw_text: Option<&str>,
    format: ConfigFormat,
) -> (
    Option<PathBuf>,
    Option<PathBuf>,
    Option<SocketAddr>,
    Option<ConfigSourceMode>,
) {
    let Some(text) = raw_text else {
        return (None, None, None, None);
    };
    match format {
        ConfigFormat::Toml => {
            let Ok(value) = toml::from_str::<toml::Value>(text) else {
                return (None, None, None, None);
            };
            let non_empty = |s: &str| (!s.trim().is_empty()).then(|| PathBuf::from(s));
            let outbox = value
                .get("outbox_dir")
                .and_then(|v| v.as_str())
                .and_then(non_empty);
            let state_dir = value
                .get("control")
                .and_then(|c| c.get("state_dir"))
                .and_then(|v| v.as_str())
                .and_then(non_empty);
            let listen = value
                .get("listen_http")
                .and_then(|v| v.as_str())
                .and_then(|s| s.parse::<SocketAddr>().ok());
            let source = value
                .get("config_source")
                .and_then(|v| v.as_str())
                .and_then(|s| match s {
                    "static" => Some(ConfigSourceMode::Static),
                    "auto" => Some(ConfigSourceMode::Auto),
                    _ => None,
                });
            (outbox, state_dir, listen, source)
        }
        ConfigFormat::Yaml => {
            let Ok(value) = serde_yaml::from_str::<serde_yaml::Value>(text) else {
                return (None, None, None, None);
            };
            let non_empty = |s: &str| (!s.trim().is_empty()).then(|| PathBuf::from(s));
            let outbox = value
                .get("outbox_dir")
                .and_then(|v| v.as_str())
                .and_then(non_empty);
            let state_dir = value
                .get("control")
                .and_then(|c| c.get("state_dir"))
                .and_then(|v| v.as_str())
                .and_then(non_empty);
            let listen = value
                .get("listen_http")
                .and_then(|v| v.as_str())
                .and_then(|s| s.parse::<SocketAddr>().ok());
            let source = value
                .get("config_source")
                .and_then(|v| v.as_str())
                .and_then(|s| match s {
                    "static" => Some(ConfigSourceMode::Static),
                    "auto" => Some(ConfigSourceMode::Auto),
                    _ => None,
                });
            (outbox, state_dir, listen, source)
        }
    }
}

/// Лесенка выбора не-секретных путей при битом/отсутствующем `-c`:
/// sidecar `<config>.bootstrap.json` → lenient-поля текста → встроенные дефолты.
pub fn resolve_fallback_paths(
    config_path: &Path,
    raw_text: Option<&str>,
    format: ConfigFormat,
) -> crate::control::BootstrapPaths {
    let sidecar = crate::control::load_bootstrap_paths(config_path);
    let (lenient_outbox, lenient_state, lenient_listen, _) =
        lenient_fallback_paths(raw_text, format);

    let outbox_dir = sidecar
        .as_ref()
        .map(|s| s.outbox_dir.clone())
        .or(lenient_outbox)
        .unwrap_or_else(default_outbox_dir);
    let state_dir = sidecar
        .as_ref()
        .map(|s| s.state_dir.clone())
        .or(lenient_state)
        .unwrap_or_else(|| outbox_dir.join("control-cache"));
    let listen_http = sidecar
        .as_ref()
        .map(|s| s.listen_http)
        .or(lenient_listen)
        .unwrap_or_else(default_listen_http);

    crate::control::BootstrapPaths {
        outbox_dir,
        state_dir,
        listen_http,
    }
}

/// Пересчитывает снимок локального файла при восстановлении из карантина/fallback так,
/// чтобы поколение стало `max(file_generation, active_generation + 1)` во всех полях снимка
/// (включая `routes.generation` и `schemas`) с пересчётом BLAKE3 и `verify_integrity()`.
pub(crate) fn rebase_local_for_recovery(
    snapshot: &RuntimeSnapshot,
    active_generation: u64,
) -> Result<RuntimeSnapshot, ConfigError> {
    let target = active_generation
        .saturating_add(1)
        .max(snapshot.generation.0);
    Ok(snapshot.rebased(Generation(target), now_unix_ms())?)
}

const FAILED_RETRY_BASE_MS: u64 = 5_000;
const FAILED_RETRY_MAX_MS: u64 = 30_000;

fn retry_backoff_ms(attempts: u32) -> u64 {
    let exp = attempts.saturating_sub(1).min(3);
    FAILED_RETRY_BASE_MS
        .saturating_mul(1u64 << exp)
        .min(FAILED_RETRY_MAX_MS)
}

#[derive(Debug)]
struct FailedApply {
    raw_hash: BundleHash,
    attempts: u32,
    last_failed_at_ms: u64,
}

#[derive(Debug)]
struct WatchMachine {
    running_startup: Option<StartupConfig>,
    last_applied_raw_hash: Option<BundleHash>,
    failed_apply: Option<FailedApply>,
    pending_bad_hash: Option<BundleHash>,
    quarantined_hashes: std::collections::VecDeque<BundleHash>,
    warned_startup_hashes: std::collections::VecDeque<BundleHash>,
    quarantine_active: bool,
}

impl WatchMachine {
    fn new(
        running_startup: Option<StartupConfig>,
        last_applied_raw_hash: Option<BundleHash>,
        initial_quarantine: bool,
        initial_quarantined_hash: Option<BundleHash>,
    ) -> Self {
        let mut quarantined_hashes = std::collections::VecDeque::new();
        if let Some(hash) = initial_quarantined_hash {
            quarantined_hashes.push_back(hash);
        }
        Self {
            running_startup,
            last_applied_raw_hash,
            failed_apply: None,
            pending_bad_hash: None,
            quarantined_hashes,
            warned_startup_hashes: std::collections::VecDeque::new(),
            quarantine_active: initial_quarantine,
        }
    }

    fn decide_watch_step(
        &mut self,
        input: WatchStepInput,
        active_generation: u64,
        now_ms: u64,
    ) -> WatchStepAction {
        match input {
            WatchStepInput::Missing | WatchStepInput::Unreadable => {
                self.pending_bad_hash = None;
                self.failed_apply = None;
                WatchStepAction::None
            }
            WatchStepInput::Broken { raw_hash, reason } => {
                self.failed_apply = None;
                if self.quarantined_hashes.contains(&raw_hash) {
                    self.pending_bad_hash = None;
                    self.quarantine_active = true;
                    return WatchStepAction::None;
                }
                if self.pending_bad_hash == Some(raw_hash) {
                    self.pending_bad_hash = None;
                    push_bounded_hash(&mut self.quarantined_hashes, raw_hash);
                    self.quarantine_active = true;
                    return WatchStepAction::Quarantine { reason };
                }
                self.pending_bad_hash = Some(raw_hash);
                WatchStepAction::None
            }
            WatchStepInput::Valid {
                raw_hash,
                snapshot,
                config,
            } => {
                let snapshot = *snapshot;
                self.pending_bad_hash = None;
                let startup = StartupConfig::from(config.as_ref());
                if !self.quarantine_active && self.last_applied_raw_hash == Some(raw_hash) {
                    return WatchStepAction::None;
                }
                // Временная ошибка применения не блокирует файл навсегда: повторная попытка
                // того же хеша допускается только после backoff-интервала.
                if let Some(f) = &self.failed_apply
                    && f.raw_hash == raw_hash
                    && now_ms.saturating_sub(f.last_failed_at_ms) < retry_backoff_ms(f.attempts)
                {
                    return WatchStepAction::None;
                }
                // check_unchanged пропускается только при отсутствии running_startup
                // (первичный старт в карантине/fallback); далее сравниваем всегда, чтобы
                // не применять маршруты с чужим startup-only портом/путями и не писать неверный sidecar.
                if let Some(rs) = &self.running_startup
                    && let Err(err) = rs.check_unchanged(&startup)
                {
                    let field = match err {
                        ConfigError::StartupOnlyChanged { field } => field,
                        _ => "startup",
                    };
                    let warn_once = if self.warned_startup_hashes.contains(&raw_hash) {
                        false
                    } else {
                        push_bounded_hash(&mut self.warned_startup_hashes, raw_hash);
                        true
                    };
                    return WatchStepAction::StartupOnlyRejected { warn_once, field };
                }

                let snapshot =
                    if self.quarantine_active && snapshot.generation.0 <= active_generation {
                        match rebase_local_for_recovery(&snapshot, active_generation) {
                            Ok(rebased) => rebased,
                            Err(_) => snapshot,
                        }
                    } else {
                        snapshot
                    };
                let route_context = local_route_context_from_config(&config);
                WatchStepAction::Apply {
                    raw_hash,
                    snapshot: Box::new(snapshot),
                    startup: Box::new(startup),
                    route_context,
                }
            }
        }
    }

    fn complete_apply(
        &mut self,
        raw_hash: BundleHash,
        startup: StartupConfig,
        ok: bool,
        now_ms: u64,
    ) {
        if ok {
            self.running_startup = Some(startup);
            self.last_applied_raw_hash = Some(raw_hash);
            self.failed_apply = None;
            self.quarantine_active = false;
        } else {
            match &mut self.failed_apply {
                Some(f) if f.raw_hash == raw_hash => {
                    f.attempts = f.attempts.saturating_add(1);
                    f.last_failed_at_ms = now_ms;
                }
                _ => {
                    self.failed_apply = Some(FailedApply {
                        raw_hash,
                        attempts: 1,
                        last_failed_at_ms: now_ms,
                    });
                }
            }
        }
    }
}

enum WatchStepInput {
    Missing,
    Unreadable,
    Broken {
        raw_hash: BundleHash,
        reason: String,
    },
    Valid {
        raw_hash: BundleHash,
        snapshot: Box<RuntimeSnapshot>,
        config: Box<AgentConfig>,
    },
}

enum WatchStepAction {
    None,
    Quarantine {
        reason: String,
    },
    StartupOnlyRejected {
        warn_once: bool,
        field: &'static str,
    },
    Apply {
        raw_hash: BundleHash,
        snapshot: Box<RuntimeSnapshot>,
        startup: Box<StartupConfig>,
        route_context: crate::control::LocalRouteContext,
    },
}

async fn read_local_watch_input(path: &Path, format: ConfigFormat) -> WatchStepInput {
    let text = match tokio::fs::read_to_string(path).await {
        Ok(text) => text,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return WatchStepInput::Missing,
        Err(_) => return WatchStepInput::Unreadable,
    };
    let raw_hash = BundleHash::compute(text.as_bytes());
    let report = lint_config_text(&text, format).await;
    if let (Some(cfg), Some(snapshot)) = (report.ok_config(), report.snapshot()) {
        return WatchStepInput::Valid {
            raw_hash,
            snapshot: Box::new(snapshot.clone()),
            config: Box::new(cfg.clone()),
        };
    }
    let reason = report
        .errors
        .first()
        .map(|i| format!("{}: {}", i.path, i.message))
        .unwrap_or_else(|| "конфигурация не прошла офлайн-проверку".to_owned());
    WatchStepInput::Broken { raw_hash, reason }
}

fn sidecar_paths_from_startup(startup: &StartupConfig) -> crate::control::BootstrapPaths {
    crate::control::BootstrapPaths {
        outbox_dir: startup.outbox_dir.clone(),
        state_dir: startup.control.as_ref().map_or_else(
            || startup.outbox_dir.join("control-cache"),
            |c| c.state_dir.clone(),
        ),
        listen_http: startup.listen_http,
    }
}

async fn write_sidecar_best_effort(path: &Path, paths: crate::control::BootstrapPaths) {
    let target = path.to_path_buf();
    let written =
        tokio::task::spawn_blocking(move || crate::control::save_bootstrap_paths(&target, &paths))
            .await;
    match written {
        Ok(Ok(())) => {}
        Ok(Err(err)) => {
            tracing::warn!(path = %path.display(), error = %err, "не удалось записать bootstrap sidecar");
        }
        Err(err) => {
            tracing::warn!(path = %path.display(), error = %err, "задача записи bootstrap sidecar прервана");
        }
    }
}

impl LocalConfigSource {
    /// Запускает опрос файла без прямой активации в `ConfigManager` (поток кандидатов).
    ///
    /// Использует тот же автомат `WatchMachine` и те же правила карантина файла, что и
    /// боевой [`LocalConfigSource::spawn_managed_watch`]; применение в `store` остаётся
    /// на стороне потребителя потока. При битом/отсутствующем стартовом файле поток не падает.
    pub async fn watch_snapshots(
        &self,
        cancel: CancellationToken,
    ) -> Result<ConfigWatch, ConfigError> {
        let format = ConfigFormat::from_path(&self.path)?;
        let initial_text = std::fs::read_to_string(&self.path).ok();
        let initial_hash = initial_text
            .as_deref()
            .map(|t| BundleHash::compute(t.as_bytes()));
        let initial_cfg = initial_text.as_deref().and_then(|text| match format {
            ConfigFormat::Toml => toml::from_str::<AgentConfig>(text).ok(),
            ConfigFormat::Yaml => serde_yaml::from_str::<AgentConfig>(text).ok(),
        });
        let initial_valid_hash = match (&initial_cfg, &initial_hash) {
            (Some(cfg), Some(h)) if cfg.validate().is_ok() => Some(*h),
            _ => None,
        };
        let mut machine = WatchMachine::new(
            initial_cfg.as_ref().map(StartupConfig::from),
            initial_valid_hash,
            false,
            None,
        );
        let mut stream_gen = initial_cfg.as_ref().map_or(0, |c| c.generation);
        let (tx, rx) = mpsc::channel(4);
        let path = self.path.clone();
        let interval = self.poll_interval;

        tokio::spawn(async move {
            let mut ticker = tokio::time::interval(interval);
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                tokio::select! {
                    _ = cancel.cancelled() => break,
                    _ = ticker.tick() => {
                        let now_ms = now_unix_ms();
                        let input = read_local_watch_input(&path, format).await;
                        match machine.decide_watch_step(input, stream_gen, now_ms) {
                            WatchStepAction::None => {}
                            WatchStepAction::StartupOnlyRejected { warn_once, field } => {
                                if warn_once {
                                    tracing::warn!(path = %path.display(), field, "изменение startup-only полей отклонено до перезапуска");
                                }
                            }
                            WatchStepAction::Quarantine { reason, .. } => {
                                match quarantine_config_file(&path).await {
                                    Ok(rejected) => tracing::warn!(path = %path.display(), rejected = %rejected.display(), %reason, "битый локальный конфиг помещён в карантин"),
                                    Err(err) => tracing::warn!(path = %path.display(), error = %err, "не удалось переименовать битый конфиг в карантин"),
                                }
                            }
                            WatchStepAction::Apply { raw_hash, snapshot, startup, .. } => {
                                stream_gen = snapshot.generation.0;
                                if tx.send(Ok(*snapshot)).await.is_err() {
                                    machine.complete_apply(raw_hash, *startup, false, now_ms);
                                    break;
                                }
                                machine.complete_apply(raw_hash, *startup, true, now_ms);
                            }
                        }
                    }
                }
            }
        });
        Ok(Box::pin(ReceiverStream::new(rx)))
    }

    /// Боевой цикл локального file-watch с карантином и подтверждённым применением в `ConfigManager`.
    ///
    /// Единственным writer в `SnapshotStore` остаётся `ConfigManager` через `handle.apply_local`.
    /// Gauge `rouse_config_quarantine_active` сбрасывается в `0` только после `Ok` от `apply_local`.
    pub fn spawn_managed_watch(
        &self,
        handle: crate::control::ConfigManagerHandle,
        telemetry: crate::telemetry::Telemetry,
        startup_config: &AgentConfig,
        initial_quarantine: bool,
        initial_raw_hash: Option<BundleHash>,
        cancel: CancellationToken,
    ) -> tokio::task::JoinHandle<()> {
        let format = ConfigFormat::from_path(&self.path).unwrap_or(ConfigFormat::Toml);
        let path = self.path.clone();
        let interval = self.poll_interval;
        let running_startup = if initial_quarantine {
            None
        } else {
            Some(StartupConfig::from(startup_config))
        };
        let (last_applied, quarantined_seed) = if initial_quarantine {
            (None, initial_raw_hash)
        } else {
            (initial_raw_hash, None)
        };
        let mut machine = WatchMachine::new(
            running_startup,
            last_applied,
            initial_quarantine,
            quarantined_seed,
        );

        tokio::spawn(async move {
            let mut ticker = tokio::time::interval(interval);
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                tokio::select! {
                    _ = cancel.cancelled() => break,
                    _ = ticker.tick() => {
                        let now_ms = now_unix_ms();
                        let active_gen = handle.load().generation.0;
                        let input = read_local_watch_input(&path, format).await;
                        let action = machine.decide_watch_step(input, active_gen, now_ms);
                        match action {
                            WatchStepAction::None => {}
                            WatchStepAction::StartupOnlyRejected { warn_once, field } => {
                                if warn_once {
                                    tracing::warn!(path = %path.display(), field, "файл валиден, но меняет startup-only поле; требуется рестарт (файл не переименован)");
                                }
                            }
                            WatchStepAction::Quarantine { reason } => {
                                telemetry.set_config_quarantine(true);
                                telemetry.inc_config_activation_error();
                                match quarantine_config_file(&path).await {
                                    Ok(rejected) => {
                                        tracing::warn!(path = %path.display(), rejected = %rejected.display(), %reason, "битый файл конфигурации помещён в карантин, активный конфиг сохранён");
                                    }
                                    Err(err) => {
                                        tracing::warn!(path = %path.display(), error = %err, "не удалось переименовать битый файл в карантин; повторное переименование этого содержимого заблокировано");
                                    }
                                }
                            }
                            WatchStepAction::Apply {
                                raw_hash,
                                snapshot,
                                startup,
                                route_context,
                            } => {
                                match handle
                                    .apply_local_with_context(*snapshot, route_context)
                                    .await
                                {
                                    Ok(active) => {
                                        let sidecar = sidecar_paths_from_startup(&startup);
                                        machine.complete_apply(raw_hash, *startup, true, now_unix_ms());
                                        telemetry.set_config_quarantine(false);
                                        telemetry.set_config_active_generation(active.generation.0);
                                        write_sidecar_best_effort(&path, sidecar).await;
                                        tracing::info!(path = %path.display(), generation = %active.generation, "валидный локальный конфиг применён, карантин снят");
                                    }
                                    Err(err) => {
                                        machine.complete_apply(raw_hash, *startup, false, now_unix_ms());
                                        tracing::warn!(path = %path.display(), error = %err, "локальный reload отклонён ConfigManager, прежний снапшот сохранён");
                                    }
                                }
                            }
                        }
                        telemetry.set_config_quarantine(machine.quarantine_active);
                    }
                }
            }
        })
    }
}

/// Статический источник конфигурации для тестов и embedded-режима.
#[derive(Debug, Clone)]
pub struct StaticConfigSource {
    snapshot: RuntimeSnapshot,
}

impl StaticConfigSource {
    /// Создаёт источник с фиксированным снапшотом.
    pub const fn new(snapshot: RuntimeSnapshot) -> Self {
        Self { snapshot }
    }
}

impl ConfigSource for StaticConfigSource {
    async fn load(&self) -> Result<RuntimeSnapshot, ConfigError> {
        Ok(self.snapshot.clone())
    }

    async fn watch(&self, _cancel: CancellationToken) -> Result<ConfigWatch, ConfigError> {
        Ok(Box::pin(tokio_stream::empty()))
    }
}

/// Проверяет секцию `[otel]` и доступность Cargo-фичи `otel` при включённой трассировке.
///
/// Валидация выполняется без запуска OTLP SDK (в том числе для `--lint`/`--check_config`).
/// При сборке без фичи `otel` включённая секция возвращает
/// [`rouse_telemetry::OtelConfigError::FeatureDisabled`].
pub fn validate_otel_config(otel: Option<&rouse_telemetry::OtelConfig>) -> Result<(), ConfigError> {
    let Some(cfg) = otel else {
        return Ok(());
    };
    cfg.validate()?;
    if cfg.enabled {
        #[cfg(not(feature = "otel"))]
        return Err(rouse_telemetry::OtelConfigError::FeatureDisabled.into());
    }
    Ok(())
}

fn now_unix_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use rouse_core::{Compression, PoolConfig, ReplicaConfig, ShardPolicy};

    use super::*;

    fn valid_toml(generation: u64) -> String {
        format!(
            r#"
generation = {generation}
listen_http = "127.0.0.1:13380"

[routes."db.events"]
default_pool = "default"
policy = {{ type = "explicit" }}

[routes."db.events".pools.default]
compression = {{ Zstd = {{ level = 3 }} }}
max_in_flight = 8

[[routes."db.events".pools.default.replicas]]
endpoint = "http://127.0.0.1:8123"
weight = 10
"#
        )
    }

    #[test]
    fn clickhouse_transport_defaults_to_http_and_parses_four_modes() {
        assert_eq!(
            EdgeTransportPreference::default(),
            EdgeTransportPreference::Http
        );
        for (raw, pref) in [
            ("http", EdgeTransportPreference::Http),
            ("auto", EdgeTransportPreference::Auto),
            ("grpc", EdgeTransportPreference::Grpc),
            ("meow", EdgeTransportPreference::Meow),
        ] {
            let text = format!("{}\n[clickhouse]\ntransport = \"{raw}\"\n", valid_toml(1));
            let cfg: AgentConfig = toml::from_str(&text).unwrap();
            assert_eq!(cfg.clickhouse.transport, pref);
            let yaml = serde_yaml::to_string(&cfg).unwrap();
            let from_yaml: AgentConfig = serde_yaml::from_str(&yaml).unwrap();
            assert_eq!(from_yaml.clickhouse.transport, pref);
        }
        let default_cfg: AgentConfig = toml::from_str(&valid_toml(1)).unwrap();
        assert_eq!(
            default_cfg.clickhouse.transport,
            EdgeTransportPreference::Http
        );
    }

    #[test]
    fn toml_and_yaml_compile_to_identical_bundle_hash() {
        let store = Arc::new(SnapshotStore::default());
        let src = LocalConfigSource::new("agent.toml", Arc::clone(&store));
        let snap = src.apply_text(&valid_toml(1), ConfigFormat::Toml).unwrap();
        assert_eq!(snap.generation, Generation(1));
        assert_eq!(store.load().generation, Generation(1));

        let yaml = serde_yaml::to_string(&AgentConfig {
            clickhouse: Default::default(),
            generation: 1,
            listen_http: "127.0.0.1:13380".parse().unwrap(),
            outbox_dir: PathBuf::from("/var/lib/rouse/outbox"),
            max_outbox_bytes: 8 << 30,
            ingress: IngressConfig::default(),
            routes: snap.routes.streams.clone(),
            schemas: BTreeMap::new(),
            transforms: Vec::new(),
            control: None,
            kafka_pull: Vec::new(),
            p2p: None,
            otel: None,
            batching: BatchingConfig::default(),
            memory_store: MemoryStoreConfig::default(),
            schema_registries: BTreeMap::new(),
            config_source: Default::default(),
        })
        .unwrap();
        let parsed_yaml = src.parse_and_compile(&yaml, ConfigFormat::Yaml).unwrap();
        assert_eq!(parsed_yaml.bundle_hash, snap.bundle_hash);
        assert_eq!(parsed_yaml.routes, snap.routes);

        let _ = (
            PoolConfig {
                replicas: vec![ReplicaConfig {
                    endpoint: "x".into(),
                    weight: 1,
                }],
                compression: Compression::None,
                max_in_flight: 1,
            },
            ShardPolicy::Explicit,
        );
    }

    #[test]
    fn invalid_reload_keeps_last_known_good_snapshot() {
        let store = Arc::new(SnapshotStore::default());
        let src = LocalConfigSource::new("agent.toml", Arc::clone(&store));
        let good = src.apply_text(&valid_toml(1), ConfigFormat::Toml).unwrap();

        assert!(src.apply_text("not = [valid", ConfigFormat::Toml).is_err());
        // Нулевой вес реплики — семантическая ошибка, снапшот тоже не меняется.
        let zero_weight = valid_toml(2).replace("weight = 10", "weight = 0");
        assert!(src.apply_text(&zero_weight, ConfigFormat::Toml).is_err());
        assert_eq!(store.load().generation, good.generation);
        assert_eq!(store.load().bundle_hash, good.bundle_hash);
    }

    #[test]
    fn compile_normalizes_short_replica_endpoint_and_rejects_invalid() {
        let store = Arc::new(SnapshotStore::default());
        let src = LocalConfigSource::new("agent.toml", Arc::clone(&store));
        let short = valid_toml(1).replace("http://127.0.0.1:8123", "ch-01.internal");
        let snap = src.apply_text(&short, ConfigFormat::Toml).unwrap();
        let replicas = &snap.routes.streams["db.events"].pools["default"].replicas;
        assert_eq!(replicas[0].endpoint, "http://ch-01.internal:8123");

        let bad = valid_toml(2).replace("http://127.0.0.1:8123", "ch-01:99999");
        assert!(matches!(
            src.apply_text(&bad, ConfigFormat::Toml),
            Err(ConfigError::Route(RouteError::InvalidEndpoint { .. }))
        ));
        assert_eq!(store.load().generation, Generation(1));
    }

    #[test]
    fn reload_rejects_changes_to_startup_only_fields() {
        let store = Arc::new(SnapshotStore::default());
        let src = LocalConfigSource::new("agent.toml", Arc::clone(&store));
        let good = src.apply_text(&valid_toml(1), ConfigFormat::Toml).unwrap();

        let changed_port = valid_toml(2).replace("127.0.0.1:13380", "127.0.0.1:13381");
        assert!(matches!(
            src.apply_text(&changed_port, ConfigFormat::Toml),
            Err(ConfigError::StartupOnlyChanged {
                field: "listen_http"
            })
        ));
        let changed_dir = valid_toml(2).replacen(
            "generation = 2",
            "generation = 2\noutbox_dir = \"/tmp/other\"",
            1,
        );
        assert!(matches!(
            src.apply_text(&changed_dir, ConfigFormat::Toml),
            Err(ConfigError::StartupOnlyChanged {
                field: "outbox_dir"
            })
        ));
        let changed_bytes = valid_toml(2).replacen(
            "generation = 2",
            "generation = 2\nmax_outbox_bytes = 1024",
            1,
        );
        assert!(matches!(
            src.apply_text(&changed_bytes, ConfigFormat::Toml),
            Err(ConfigError::StartupOnlyChanged {
                field: "max_outbox_bytes"
            })
        ));
        assert_eq!(store.load().generation, good.generation);
        assert_eq!(store.load().bundle_hash, good.bundle_hash);
    }

    #[test]
    fn listen_unified_rejects_conflicts_and_startup_only_reload() {
        let http_addr: SocketAddr = "127.0.0.1:13380".parse().unwrap();
        let unified_addr: SocketAddr = "127.0.0.1:13381".parse().unwrap();

        // Валидная конфигурация: отдельный HTTP и единый порт без listen_grpc/udp.
        let mut ingress = IngressConfig {
            listen_unified: Some(unified_addr),
            ..IngressConfig::default()
        };
        assert!(ingress.validate(http_addr).is_ok());

        // Конфликт с отдельным gRPC-слушателем.
        ingress.listen_grpc = Some("127.0.0.1:13382".parse().unwrap());
        assert!(matches!(
            ingress.validate(http_addr),
            Err(ConfigError::Parse(ref msg)) if msg.contains("ingress.listen_grpc")
        ));
        ingress.listen_grpc = None;

        // Конфликт с секцией [ingress.udp].
        ingress.udp = Some(UdpIngressConfig {
            listen: "127.0.0.1:13383".parse().unwrap(),
            max_datagram_bytes: 1400,
            default_stream: "db.events".to_owned(),
            udp_ack: false,
        });
        assert!(matches!(
            ingress.validate(http_addr),
            Err(ConfigError::Parse(ref msg)) if msg.contains("ingress.udp")
        ));
        ingress.udp = None;

        // Конфликт с listen_http: точное совпадение и wildcard-адрес на том же порту.
        assert!(matches!(
            ingress.validate(unified_addr),
            Err(ConfigError::Parse(ref msg)) if msg.contains("listen_http")
        ));
        let wildcard: SocketAddr = "0.0.0.0:13381".parse().unwrap();
        assert!(matches!(
            ingress.validate(wildcard),
            Err(ConfigError::Parse(ref msg)) if msg.contains("listen_http")
        ));
        assert!(matches!(
            ingress.validate("127.0.0.1:13381".parse().unwrap()),
            Err(ConfigError::Parse(ref msg)) if msg.contains("listen_http")
        ));

        // Hot-reload отклоняет изменение listen_unified как startup-only.
        let store = Arc::new(SnapshotStore::default());
        let src = LocalConfigSource::new("agent.toml", Arc::clone(&store));
        let initial = format!(
            "{}\n[ingress]\nlisten_unified = \"127.0.0.1:13381\"\n",
            valid_toml(1)
        );
        let good = src.apply_text(&initial, ConfigFormat::Toml).unwrap();
        let changed = initial
            .replace("generation = 1", "generation = 2")
            .replace("127.0.0.1:13381", "127.0.0.1:13384");
        assert!(matches!(
            src.apply_text(&changed, ConfigFormat::Toml),
            Err(ConfigError::StartupOnlyChanged {
                field: "ingress.listen_unified"
            })
        ));
        let added_grpc = changed.replace(
            "listen_unified = \"127.0.0.1:13384\"",
            "listen_unified = \"127.0.0.1:13381\"\nlisten_grpc = \"127.0.0.1:13382\"",
        );
        assert!(matches!(
            src.apply_text(&added_grpc, ConfigFormat::Toml),
            Err(ConfigError::StartupOnlyChanged {
                field: "ingress.listen_grpc"
            })
        ));
        assert_eq!(store.load().generation, good.generation);
        assert_eq!(store.load().bundle_hash, good.bundle_hash);
    }

    #[test]
    fn relaxed_sync_interval_default_zero_and_startup_only() {
        let default_cfg: AgentConfig = toml::from_str(&valid_toml(1)).unwrap();
        assert_eq!(default_cfg.ingress.relaxed_sync_interval_ms, 200);

        let store = Arc::new(SnapshotStore::default());
        let src = LocalConfigSource::new("agent.toml", Arc::clone(&store));
        let zero_text = format!(
            "{}\n[ingress]\nrelaxed_sync_interval_ms = 0\n",
            valid_toml(1)
        );
        let initial = src.apply_text(&zero_text, ConfigFormat::Toml).unwrap();
        assert_eq!(store.load().routes.streams["db.events"].durability, None);
        assert_eq!(initial.generation, Generation(1));

        // YAML-строка `durability: Relaxed` десериализуется в `StreamRoute`.
        let yaml_text = "generation: 2\nroutes:\n  db.events:\n    default_pool: default\n    policy: { type: explicit }\n    durability: Relaxed\n    pools:\n      default:\n        compression: None\n        max_in_flight: 8\n        replicas:\n          - endpoint: http://127.0.0.1:8123\n            weight: 10\n";
        let yaml_cfg: AgentConfig = serde_yaml::from_str(yaml_text).unwrap();
        assert_eq!(
            yaml_cfg.routes["db.events"].durability,
            Some(rouse_core::RouteDurability::Relaxed)
        );

        let changed = format!(
            "{}\n[ingress]\nrelaxed_sync_interval_ms = 500\n",
            valid_toml(2)
        );
        assert!(matches!(
            src.apply_text(&changed, ConfigFormat::Toml),
            Err(ConfigError::StartupOnlyChanged {
                field: "ingress.relaxed_sync_interval_ms"
            })
        ));
        assert_eq!(store.load().generation, initial.generation);
    }

    #[test]
    fn reload_rejects_changes_to_control_even_with_new_routes() {
        let store = Arc::new(SnapshotStore::default());
        let src = LocalConfigSource::new("agent.toml", Arc::clone(&store));
        let control_toml = format!(
            "{}\n[control]\nurl = \"http://127.0.0.1:13382\"\nagent_id = \"agent-1\"\ncohort = \"canary\"\n",
            valid_toml(1)
        );
        let good = src.apply_text(&control_toml, ConfigFormat::Toml).unwrap();

        let changed = control_toml
            .replace("generation = 1", "generation = 2")
            .replace("http://127.0.0.1:13382", "http://127.0.0.1:13399");
        assert!(matches!(
            src.apply_text(&changed, ConfigFormat::Toml),
            Err(ConfigError::StartupOnlyChanged { field: "control" })
        ));

        let without_control = valid_toml(2);
        assert!(matches!(
            src.apply_text(&without_control, ConfigFormat::Toml),
            Err(ConfigError::StartupOnlyChanged { field: "control" })
        ));
        assert_eq!(store.load().generation, good.generation);
        assert_eq!(store.load().bundle_hash, good.bundle_hash);
    }

    #[test]
    fn bundle_verification_checks_size_and_blake3() {
        let payload = b"immutable bundle bytes";
        let hash = BundleHash::compute(payload);
        assert!(verify_bundle_bytes(payload, hash, 1024).is_ok());
        assert!(matches!(
            verify_bundle_bytes(payload, hash, 4),
            Err(ConfigError::BundleTooLarge { .. })
        ));
        assert!(matches!(
            verify_bundle_bytes(b"tampered", hash, 1024),
            Err(ConfigError::HashMismatch { .. })
        ));
    }

    #[tokio::test]
    async fn idle_local_watch_does_not_emit_reload_for_unchanged_toml() {
        use futures_util::StreamExt;

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("agent.toml");
        std::fs::write(&path, valid_toml(1)).unwrap();
        let src = LocalConfigSource::new(&path, Arc::new(SnapshotStore::default()))
            .with_poll_interval(Duration::from_millis(10));
        let cancel = CancellationToken::new();
        let mut watch = src.watch_snapshots(cancel.clone()).await.unwrap();

        // Неизменный файл не должен порождать повторные события из-за `created_at_unix_ms`.
        assert!(
            tokio::time::timeout(Duration::from_millis(80), watch.next())
                .await
                .is_err(),
            "неизменный TOML не должен вызывать повторный reload"
        );

        std::fs::write(&path, valid_toml(2)).unwrap();
        let next = tokio::time::timeout(Duration::from_secs(2), watch.next())
            .await
            .expect("изменение файла должно быть замечено")
            .unwrap()
            .unwrap();
        assert_eq!(next.generation, Generation(2));
        cancel.cancel();
    }

    #[test]
    fn kafka_pull_toml_and_yaml_deserialize_and_validate() {
        let toml_text = format!(
            r#"
{base}

[[kafka_pull]]
stream = "db.events"
schema_id = 1
bootstrap_servers = "127.0.0.1:9092"
group_id = "rouse-events-cg"
topics = ["events"]

[kafka_pull.security.SaslSsl]
mechanism = "ScramSha256"
username = "agent"
password = "secret"
"#,
            base = valid_toml(1)
        );
        let parsed: AgentConfig = toml::from_str(&toml_text).unwrap();
        assert_eq!(parsed.kafka_pull.len(), 1);
        assert!(parsed.kafka_pull[0].validate().is_ok());
        assert_eq!(
            parsed.kafka_pull[0].security,
            KafkaSecurityConfigDto::SaslSsl {
                mechanism: KafkaSaslMechanismConfig::ScramSha256,
                username: "agent".into(),
                password: "secret".into(),
                ca_pem: None,
            }
        );

        // Алиас `[[kafka]]` разбирается в то же поле.
        let alias_toml = toml_text
            .replace("[[kafka_pull]]", "[[kafka]]")
            .replace("[kafka_pull.", "[kafka.");
        let via_alias: AgentConfig = toml::from_str(&alias_toml).unwrap();
        assert_eq!(via_alias.kafka_pull, parsed.kafka_pull);

        let yaml = serde_yaml::to_string(&parsed).unwrap();
        let from_yaml: AgentConfig = serde_yaml::from_str(&yaml).unwrap();
        assert_eq!(from_yaml.kafka_pull, parsed.kafka_pull);

        // Невалидный watermark отклоняется валидацией.
        let bad = toml_text.replace("high_watermark_pct = 80", "high_watermark_pct = 40");
        let mut bad_cfg: AgentConfig = toml::from_str(&bad).unwrap();
        bad_cfg.kafka_pull[0].lag_limits.high_watermark_pct = 40;
        assert!(bad_cfg.kafka_pull[0].validate().is_err());
    }

    #[test]
    fn sr_cache_ttl_secs_toml_default_custom_and_zero() {
        let default_dto: KafkaSchemaRegistryConfigDto =
            toml::from_str("url = \"http://127.0.0.1:8081\"").unwrap();
        assert_eq!(default_dto.cache_ttl_secs, 3_600);

        let custom_dto: KafkaSchemaRegistryConfigDto =
            toml::from_str("url = \"http://127.0.0.1:8081\"\ncache_ttl_secs = 120").unwrap();
        assert_eq!(custom_dto.cache_ttl_secs, 120);

        let zero_dto: KafkaSchemaRegistryConfigDto =
            toml::from_str("url = \"http://127.0.0.1:8081\"\ncache_ttl_secs = 0").unwrap();
        assert_eq!(zero_dto.cache_ttl_secs, 0);

        // Параметр доступен и в секции [schema_registries.default] корневого конфига агента.
        let cfg: AgentConfig = toml::from_str(&format!(
            "{}\n[schema_registries.default]\nurl = \"http://127.0.0.1:8081\"\ncache_ttl_secs = 120\n",
            valid_toml(1)
        ))
        .unwrap();
        let sr = cfg.schema_registries.get("default").unwrap();
        assert_eq!(sr.cache_ttl_secs, 120);
        #[cfg(all(feature = "arrow", feature = "schemas"))]
        {
            assert_eq!(sr.to_runtime().unwrap().cache_ttl, Duration::from_secs(120));
            assert_eq!(
                default_dto.to_runtime().unwrap().cache_ttl,
                Duration::from_secs(3_600)
            );
            assert!(zero_dto.to_runtime().unwrap().cache_ttl.is_zero());
        }
    }

    #[test]
    fn kafka_pull_change_is_rejected_on_hot_reload() {
        let store = Arc::new(SnapshotStore::default());
        let src = LocalConfigSource::new("agent.toml", Arc::clone(&store));
        let with_kafka = format!(
            "{}\n[[kafka_pull]]\nstream = \"db.events\"\nschema_id = 1\nbootstrap_servers = \"127.0.0.1:9092\"\ngroup_id = \"g\"\ntopics = [\"events\"]\n",
            valid_toml(1)
        );
        src.apply_text(&with_kafka, ConfigFormat::Toml).unwrap();
        let changed = with_kafka.replace("topics = [\"events\"]", "topics = [\"other\"]");
        assert!(matches!(
            src.apply_text(&changed, ConfigFormat::Toml),
            Err(ConfigError::StartupOnlyChanged {
                field: "kafka_pull"
            })
        ));
    }

    #[test]
    fn otel_section_absent_disabled_enabled_and_startup_only() {
        let store = Arc::new(SnapshotStore::default());
        let src = LocalConfigSource::new("agent.toml", Arc::clone(&store));

        // Секция отсутствует: трассировка выключена.
        let parsed = src
            .parse_config(&valid_toml(1), ConfigFormat::Toml)
            .unwrap();
        assert!(parsed.otel.is_none());
        validate_otel_config(parsed.otel.as_ref()).unwrap();

        // Присутствие секции с enabled = false валидно в любой сборке и не запускает SDK.
        let disabled_toml = format!("{}\n[otel]\nenabled = false\n", valid_toml(1));
        src.apply_text(&disabled_toml, ConfigFormat::Toml).unwrap();
        let disabled = src
            .parse_config(&disabled_toml, ConfigFormat::Toml)
            .unwrap();
        let disabled_cfg = disabled.otel.as_ref().unwrap();
        assert!(!disabled_cfg.enabled);
        validate_otel_config(Some(disabled_cfg)).unwrap();

        // Присутствие секции без enabled включает трассировку по умолчанию.
        // Используем отдельный источник: переход disabled -> enabled тоже startup-only.
        let enabled_src = LocalConfigSource::new("agent.toml", Arc::new(SnapshotStore::default()));
        let enabled_toml = format!(
            "{}\n[otel]\nendpoint = \"http://127.0.0.1:4317\"\nsample_ratio = 0.5\n",
            valid_toml(1)
        );
        let enabled = enabled_src
            .parse_config(&enabled_toml, ConfigFormat::Toml)
            .unwrap();
        let enabled_cfg = enabled.otel.as_ref().unwrap();
        assert!(enabled_cfg.enabled);
        assert_eq!(enabled_cfg.sample_ratio, 0.5);
        let validation = validate_otel_config(Some(enabled_cfg));
        #[cfg(not(feature = "otel"))]
        assert!(matches!(
            validation,
            Err(ConfigError::Otel(
                rouse_telemetry::OtelConfigError::FeatureDisabled
            ))
        ));
        #[cfg(feature = "otel")]
        validation.unwrap();

        // Секция startup-only: изменение параметров, добавление и удаление отклоняются при reload.
        enabled_src
            .apply_text(&enabled_toml, ConfigFormat::Toml)
            .unwrap();
        let changed_ratio = enabled_toml.replace("sample_ratio = 0.5", "sample_ratio = 0.75");
        assert!(matches!(
            enabled_src.apply_text(&changed_ratio, ConfigFormat::Toml),
            Err(ConfigError::StartupOnlyChanged { field: "otel" })
        ));
        assert!(matches!(
            enabled_src.apply_text(&valid_toml(2), ConfigFormat::Toml),
            Err(ConfigError::StartupOnlyChanged { field: "otel" })
        ));

        let yaml_text = r#"
generation: 1
routes: {}
otel:
  enabled: false
  sample_ratio: 0.25
"#;
        let yaml_cfg: AgentConfig = serde_yaml::from_str(yaml_text).unwrap();
        let yaml_otel = yaml_cfg.otel.unwrap();
        assert!(!yaml_otel.enabled);
        assert_eq!(yaml_otel.sample_ratio, 0.25);
        assert_eq!(yaml_otel.endpoint, "http://127.0.0.1:4317");
    }

    #[test]
    fn otel_section_rejects_invalid_ratio_endpoint_and_queue() {
        for extra in [
            "sample_ratio = -0.1",
            "sample_ratio = 1.01",
            "sample_ratio = nan",
            "sample_ratio = inf",
            "endpoint = \"ftp://127.0.0.1:4317\"",
            "endpoint = \"http://user:pass@127.0.0.1:4317\"",
            "endpoint = \"http://127.0.0.1:4317?x=1\"",
            "max_queue_size = 0",
            "max_queue_size = 10\nmax_export_batch_size = 11",
            "export_timeout_ms = 60001",
            "shutdown_timeout_ms = 30001",
            "protocol = \"http\"",
        ] {
            let text = format!("{}\n[otel]\n{extra}\n", valid_toml(1));
            let parsed = toml::from_str::<AgentConfig>(&text);
            if let Ok(cfg) = parsed {
                assert!(
                    validate_otel_config(cfg.otel.as_ref()).is_err(),
                    "должно отклоняться: {extra}"
                );
            } else {
                // Неизвестный protocol или nan/inf для f64 отклоняются ещё парсером.
                assert!(
                    extra.starts_with("protocol") || extra.contains("nan") || extra.contains("inf")
                );
            }
        }
    }

    #[test]
    fn example_configs_parse_with_commented_and_active_otel_section() {
        for format in [ConfigFormat::Toml, ConfigFormat::Yaml] {
            let example = format.default_example();
            let cfg: AgentConfig = match format {
                ConfigFormat::Toml => toml::from_str(example).unwrap(),
                ConfigFormat::Yaml => serde_yaml::from_str(example).unwrap(),
            };
            assert!(cfg.otel.is_none());
            assert!(example.contains("[otel]") || example.contains("otel:"));

            let enabled_example = match format {
                ConfigFormat::Toml => example.replacen("# [otel]", "[otel]", 1).replacen(
                    "# enabled = true",
                    "enabled = true",
                    1,
                ),
                ConfigFormat::Yaml => example.replacen("# otel:", "otel:", 1).replacen(
                    "#   enabled: true",
                    "  enabled: true",
                    1,
                ),
            };
            let cfg: AgentConfig = match format {
                ConfigFormat::Toml => toml::from_str(&enabled_example).unwrap(),
                ConfigFormat::Yaml => serde_yaml::from_str(&enabled_example).unwrap(),
            };
            let otel = cfg
                .otel
                .expect("секция [otel] активна после раскомментирования");
            assert!(otel.enabled);
            assert_eq!(otel.endpoint, "http://127.0.0.1:4317");
            assert_eq!(otel.max_queue_size, 2048);
            assert_eq!(otel.max_export_batch_size, 512);
        }
    }

    #[test]
    fn table_quotas_parse_zero_positive_and_reject_negative() {
        let store = Arc::new(SnapshotStore::default());
        let src = LocalConfigSource::new("agent.toml", Arc::clone(&store));

        let base = src
            .parse_and_compile(&valid_toml(1), ConfigFormat::Toml)
            .unwrap();
        let base_route = &base.routes.streams["db.events"];
        assert_eq!(base_route.max_outbox_bytes, None);
        assert_eq!(base_route.max_pending_batches, None);

        // 0 означает отсутствие per-table лимита и проходит валидацию.
        let zero_toml = valid_toml(2).replace(
            "policy = { type = \"explicit\" }",
            "policy = { type = \"explicit\" }\nmax_outbox_bytes = 0\nmax_pending_batches = 0",
        );
        let zero = src
            .parse_and_compile(&zero_toml, ConfigFormat::Toml)
            .unwrap();
        let route = &zero.routes.streams["db.events"];
        assert_eq!(route.max_outbox_bytes, Some(0));
        assert_eq!(route.max_pending_batches, Some(0));

        let quota_toml = valid_toml(3).replace(
            "policy = { type = \"explicit\" }",
            "policy = { type = \"explicit\" }\nmax_outbox_bytes = 1048576\nmax_pending_batches = 512",
        );
        let quota = src
            .parse_and_compile(&quota_toml, ConfigFormat::Toml)
            .unwrap();
        let route = &quota.routes.streams["db.events"];
        assert_eq!(route.max_outbox_bytes, Some(1_048_576));
        assert_eq!(route.max_pending_batches, Some(512));
        assert_ne!(quota.bundle_hash, base.bundle_hash);

        let yaml_quota = serde_yaml::to_string(&AgentConfig {
            clickhouse: Default::default(),
            generation: 3,
            listen_http: "127.0.0.1:13380".parse().unwrap(),
            outbox_dir: PathBuf::from("/var/lib/rouse/outbox"),
            max_outbox_bytes: 8 << 30,
            ingress: IngressConfig::default(),
            routes: quota.routes.streams.clone(),
            schemas: BTreeMap::new(),
            transforms: Vec::new(),
            control: None,
            kafka_pull: Vec::new(),
            p2p: None,
            otel: None,
            batching: BatchingConfig::default(),
            memory_store: MemoryStoreConfig::default(),
            schema_registries: BTreeMap::new(),
            config_source: Default::default(),
        })
        .unwrap();
        let from_yaml = src
            .parse_and_compile(&yaml_quota, ConfigFormat::Yaml)
            .unwrap();
        assert_eq!(from_yaml.bundle_hash, quota.bundle_hash);

        // Отрицательные квоты отклоняются десериализацией unsigned-типов через ConfigError::Parse.
        for (field, value) in [("max_outbox_bytes", "-1"), ("max_pending_batches", "-5")] {
            let bad_toml = valid_toml(4).replace(
                "policy = { type = \"explicit\" }",
                &format!("policy = {{ type = \"explicit\" }}\n{field} = {value}"),
            );
            let err = src
                .parse_and_compile(&bad_toml, ConfigFormat::Toml)
                .expect_err("отрицательная квота TOML обязана отклоняться");
            match err {
                ConfigError::Parse(msg) => {
                    assert!(msg.contains(field), "в ошибке {msg:?} нет имени {field}");
                }
                other => panic!("ожидался ConfigError::Parse, получено {other:?}"),
            }

            let bad_yaml = format!(
                "generation: 4\nlisten_http: \"127.0.0.1:13380\"\nroutes:\n  db.events:\n    default_pool: default\n    policy:\n      type: explicit\n    {field}: {value}\n    pools:\n      default:\n        compression: None\n        max_in_flight: 8\n        replicas:\n          - endpoint: \"http://127.0.0.1:8123\"\n            weight: 10\n"
            );
            let err = src
                .parse_and_compile(&bad_yaml, ConfigFormat::Yaml)
                .expect_err("отрицательная квота YAML обязана отклоняться");
            match err {
                ConfigError::Parse(msg) => {
                    assert!(msg.contains(field), "в ошибке {msg:?} нет имени {field}");
                }
                other => panic!("ожидался ConfigError::Parse, получено {other:?}"),
            }
        }
    }
    #[test]
    fn new_sections_deserialize_with_defaults_and_validate() {
        let yaml = valid_toml(1);
        let parsed: AgentConfig = toml::from_str(&yaml).unwrap();
        assert!(parsed.batching.enabled);
        assert_eq!(parsed.batching.max_rows, 100_000);
        assert_eq!(parsed.batching.max_bytes, 33_554_432);
        assert_eq!(parsed.batching.max_wait_ms, 50);
        assert_eq!(parsed.batching.max_buffered_bytes, 268_435_456);
        assert_eq!(parsed.batching.max_open_groups, 128);
        assert_eq!(parsed.memory_store.max_bytes, 536_870_912);
        assert_eq!(parsed.memory_store.max_entries, 262_144);
        assert!(parsed.schema_registries.is_empty());
        parsed.validate().unwrap();

        let bad = format!("{yaml}\n[batching]\nmax_buffered_bytes = 1024\nmax_bytes = 2048\n");
        let cfg: AgentConfig = toml::from_str(&bad).unwrap();
        assert!(cfg.validate().is_err());
        let bad_mem = format!("{yaml}\n[memory_store]\nmax_bytes = 0\n");
        let cfg: AgentConfig = toml::from_str(&bad_mem).unwrap();
        assert!(cfg.validate().is_err());
        let disabled_valid = format!("{yaml}\n[batching]\nenabled = false\n");
        let cfg: AgentConfig = toml::from_str(&disabled_valid).unwrap();
        assert!(!cfg.batching.enabled);
        assert!(cfg.validate().is_ok());
    }

    #[test]
    fn new_startup_only_fields_rejected_on_reload_and_push_schema_reloadable() {
        let store = Arc::new(SnapshotStore::default());
        let src = LocalConfigSource::new("agent.toml", Arc::clone(&store));
        src.apply_text(&valid_toml(1), ConfigFormat::Toml).unwrap();

        for extra in [
            "[batching]\nmax_rows = 500",
            "[memory_store]\nmax_entries = 1024",
            "[routes.\"db.events\"]\nstorage = \"memory\"",
        ] {
            let text = format!("{}\n{extra}\n", valid_toml(2));
            // `[routes."db.events"]` уже существует в TOML — заменяем вставкой поля внутрь секции.
            let text = if extra.starts_with("[routes.") {
                valid_toml(2).replace(
                    "[routes.\"db.events\"]",
                    "[routes.\"db.events\"]\nstorage = \"memory\"",
                )
            } else {
                text
            };
            assert!(
                matches!(
                    src.apply_text(&text, ConfigFormat::Toml),
                    Err(ConfigError::StartupOnlyChanged { .. })
                ),
                "ожидался StartupOnlyChanged для {extra}"
            );
        }

        let push_schema_cfg = valid_toml(2).replace(
            "default_pool = \"default\"",
            "default_pool = \"default\"\npush_schema = { subject = \"db.events-value\" }",
        );
        let snap = src
            .apply_text(&push_schema_cfg, ConfigFormat::Toml)
            .unwrap();
        assert!(snap.routes.streams["db.events"].push_schema.is_some());
    }

    const ROUTE_YAML: &str =
        "default_pool: default\n    policy: { type: explicit }\n    pools: {}\n";

    #[test]
    fn routes_yaml_duplicate_keys_rejected_and_distinct_accepted() {
        let dup = format!(
            "generation: 1\nroutes:\n  db.events:\n    {ROUTE_YAML}  db.events:\n    {ROUTE_YAML}  db.audit:\n    {ROUTE_YAML}"
        );
        let err = serde_yaml::from_str::<AgentConfig>(&dup).unwrap_err();
        assert!(err.to_string().contains("db.events"), "{err}");

        let ok = format!(
            "generation: 1\nroutes:\n  db.events:\n    {ROUTE_YAML}  db.audit:\n    {ROUTE_YAML}"
        );
        let cfg: AgentConfig = serde_yaml::from_str(&ok).unwrap();
        assert_eq!(cfg.routes.len(), 2);
        assert!(cfg.validate().is_ok());
    }

    #[test]
    fn routes_json_duplicate_keys_rejected() {
        let route = r#"{"default_pool":"default","policy":{"type":"explicit"},"pools":{}}"#;
        let dup = format!(
            "{{\"generation\":1,\"routes\":{{\"db.events\":{route},\"db.events\":{route}}}}}"
        );
        let err = serde_json::from_str::<AgentConfig>(&dup).unwrap_err();
        assert!(err.to_string().contains("db.events"), "{err}");

        let ok = format!(
            "{{\"generation\":1,\"routes\":{{\"db.events\":{route},\"db.audit\":{route}}}}}"
        );
        let cfg: AgentConfig = serde_json::from_str(&ok).unwrap();
        assert_eq!(cfg.routes.len(), 2);
    }

    #[test]
    fn routes_toml_duplicate_and_empty_routes() {
        let toml_text = concat!(
            "generation = 1\n",
            "[routes.\"db.events\"]\ndefault_pool = \"default\"\n",
            "[routes.\"db.events\"]\ndefault_pool = \"other\"\n",
        );
        assert!(toml::from_str::<AgentConfig>(toml_text).is_err());

        let empty_toml: AgentConfig = toml::from_str("generation = 1\nroutes = {}\n").unwrap();
        assert!(empty_toml.routes.is_empty());
        let empty_yaml: AgentConfig = serde_yaml::from_str("generation: 1\nroutes: {}\n").unwrap();
        assert!(empty_yaml.routes.is_empty());
    }

    #[test]
    fn routes_key_with_shard_suffix_rejected_by_validate() {
        let yaml = format!("generation: 1\nroutes:\n  db.events@3:\n    {ROUTE_YAML}");
        let cfg: AgentConfig = serde_yaml::from_str(&yaml).unwrap();
        let err = cfg.validate().unwrap_err();
        assert!(err.to_string().contains("db.events@3"), "{err}");

        let toml = valid_toml(1).replace("db.events", "db.events@3");
        let toml_cfg: AgentConfig = toml::from_str(&toml).unwrap();
        let err = toml_cfg.validate().unwrap_err();
        assert!(err.to_string().contains("db.events@3"), "{err}");
    }

    #[test]
    fn lint_unknown_keys_toml_and_yaml_with_alias_and_policy() {
        for format in [ConfigFormat::Toml, ConfigFormat::Yaml] {
            let example = format.default_example();
            let (parsed, unknown) = parse_with_unknown_keys(example, format);
            parsed.unwrap();
            assert!(
                unknown.is_empty(),
                "{format:?}: ложные неизвестные ключи {unknown:?}"
            );

            // Негативный контроль самого теста: если сломать парсер, пример не пройдёт.
            let (bad, unknown_bad) = parse_with_unknown_keys(
                &example
                    .replace("drop_missing_table", "drop_missing_tabel")
                    .replace("transport = \"http\"", "transprot = \"http\"")
                    .replace("transport: \"http\"", "transprot: \"http\""),
                format,
            );
            bad.unwrap();
            assert!(
                unknown_bad.contains("batching.drop_missing_tabel"),
                "{unknown_bad:?}"
            );
            assert!(
                unknown_bad.contains("clickhouse.transprot"),
                "{unknown_bad:?}"
            );
        }

        let rich_toml = r#"
generation = 1
[ingress]
listen_grpc = "127.0.0.1:13381"
[ingress.udp]
listen = "127.0.0.1:13382"
[control]
url = "http://127.0.0.1:13399"
agent_id = "a1"
cohort = "c"
[batching]
drop_missing_table = false
[schema_registries.sr]
url = "http://127.0.0.1:8081"
[schema_registries.sr.basic_auth]
username = "u"
password = "p"
[[transforms]]
name = "t1"
stream = "db.events"
source = ". = ."
[schemas.7]
id = 7
generation = 1
subject = "db.events-value"
version = 1
format = "json_schema"
definition = "{\"type\":\"object\"}"
[[schemas.7.columns]]
source_path = "id"
ch_column = "id"
ch_type = "UInt64"
nullable = false
[routes."db.events"]
default_pool = "default"
schema_validation = false
push_schema = { registry = "sr", subject = "db.events-value", mapping_schema_id = 7 }
policy = { type = "hash", key_columns = ["id"], bucket_count = 2, bucket_to_pool = {} }
[routes."db.events".shards]
0 = "default"
[routes."db.events".pools.default]
compression = "None"
max_in_flight = 4
[[routes."db.events".pools.default.replicas]]
endpoint = "http://127.0.0.1:8123"
weight = 1
unknown_field = 1
"#;
        // Полный набор вложенных секций не должен давать ложных срабатываний неизвестных ключей,
        // а `unknown_field` внутри маршрута обязан быть найден (и не терять остальной разбор).
        let (parsed_rich, unknown_rich) = parse_with_unknown_keys(rich_toml, ConfigFormat::Toml);
        assert!(parsed_rich.is_ok(), "{}", parsed_rich.unwrap_err());
        assert_eq!(
            unknown_rich.len(),
            1,
            "ожидался только unknown_field: {unknown_rich:?}"
        );
        assert!(
            unknown_rich
                .iter()
                .next()
                .is_some_and(|p| p.contains("unknown_field"))
        );

        let with_kafka_alias = format!(
            "{}\n[[kafka]]\nstream = \"db.events\"\nschema_id = 1\nbootstrap_servers = \"127.0.0.1:9092\"\ngroup_id = \"g\"\ntopics = [\"t\"]\n[[kafka]]\nstream = \"db.other\"\nschema_id = 1\nbootstrap_servers = \"127.0.0.1:9092\"\ngroup_id = \"g\"\ntopics = [\"t\"]\n[clickhouse]\ntransport = \"grpc-http2\"\n",
            valid_toml(1)
        );
        let (parsed_alias, unknown_alias) =
            parse_with_unknown_keys(&with_kafka_alias, ConfigFormat::Toml);
        assert!(parsed_alias.is_ok(), "{}", parsed_alias.unwrap_err());
        assert!(
            unknown_alias.is_empty(),
            "алиасы не должны считаться неизвестными: {unknown_alias:?}"
        );
    }

    #[tokio::test]
    async fn lint_agent_config_accepts_examples_and_validates_schemas() {
        let dir = std::env::temp_dir().join(format!("rouse-lint-unit-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        for (name, content) in [
            ("agent.toml", ConfigFormat::Toml.default_example()),
            ("agent.yaml", ConfigFormat::Yaml.default_example()),
        ] {
            let path = dir.join(name);
            std::fs::write(&path, content).unwrap();
            let report = lint_agent_config(&path).await.unwrap_or_else(|issues| {
                panic!("{name} должен проходить офлайн-линтер, ошибки: {issues:?}")
            });
            assert_eq!(report.routes, 1);
        }

        // Битый `ch_type` и битый PEM `ca_pem` и неизвестный ключ — собираются вместе за один прогон.
        let multi_bad = format!(
            "{}\n[clickhouse]\ntransprot = \"http\"\n[schema_registries.sr]\nurl = \"http://127.0.0.1:8081\"\nca_pem = \"not-a-pem\"\n",
            valid_toml(1)
        );
        let path = dir.join("multi_bad.toml");
        std::fs::write(&path, multi_bad).unwrap();
        let issues = lint_agent_config(&path).await.unwrap_err();
        let paths: Vec<&str> = issues.iter().map(|i| i.path.as_str()).collect();
        assert!(paths.contains(&"clickhouse.transprot"), "{paths:?}");
        #[cfg(all(feature = "arrow", feature = "schemas"))]
        assert!(paths.contains(&"schema_registries.sr.ca_pem"), "{paths:?}");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn lint_config_text_accepts_valid_toml_and_yaml() {
        let toml_text = valid_toml(1);
        let cfg: AgentConfig = toml::from_str(&toml_text).unwrap();
        let yaml_text = serde_yaml::to_string(&cfg).unwrap();

        for (text, format) in [
            (toml_text, ConfigFormat::Toml),
            (yaml_text, ConfigFormat::Yaml),
        ] {
            let report = lint_config_text(&text, format).await;
            assert!(report.is_ok(), "ожидался ok, ошибки: {:?}", report.errors);
            assert!(report.errors.is_empty(), "{:?}", report.errors);
            assert!(report.warnings.is_empty(), "{:?}", report.warnings);
            assert!(report.ok_config().is_some());
        }
    }

    #[tokio::test]
    async fn lint_config_text_treats_unknown_keys_as_warnings_only() {
        let text = valid_toml(1).replace(
            "[routes.\"db.events\"]",
            "[batching]\ndrop_missing_tabel = false\n\n[routes.\"db.events\"]",
        );
        let report = lint_config_text(&text, ConfigFormat::Toml).await;
        assert!(
            report.is_ok(),
            "неизвестный ключ не должен быть фатальным: {:?}",
            report.errors
        );
        assert!(report.errors.is_empty(), "{:?}", report.errors);
        assert!(report.ok_config().is_some());
        assert_eq!(report.warnings.len(), 1, "{:?}", report.warnings);
        assert_eq!(report.warnings[0].path, "batching.drop_missing_tabel");
    }

    #[tokio::test]
    async fn lint_config_text_reports_syntax_error_without_panic() {
        let report = lint_config_text("generation = 1\nroutes = [", ConfigFormat::Toml).await;
        assert!(!report.is_ok());
        assert!(report.ok_config().is_none());
        assert_eq!(report.errors.len(), 1, "{:?}", report.errors);
        assert!(report.warnings.is_empty());
    }

    #[tokio::test]
    async fn lint_config_text_rejects_zero_generation_and_bad_ch_type() {
        let zero_gen = lint_config_text(
            &valid_toml(1).replace("generation = 1", "generation = 0"),
            ConfigFormat::Toml,
        )
        .await;
        assert!(zero_gen.ok_config().is_none());
        assert!(!zero_gen.errors.is_empty());

        let bad_ch_type = format!(
            "{}\n[schemas.7]\nid = 7\ngeneration = 1\nsubject = \"db.events-value\"\nversion = 1\nformat = \"json_schema\"\ndefinition = \"{{\\\"type\\\":\\\"object\\\"}}\"\n[[schemas.7.columns]]\nsource_path = \"id\"\nch_column = \"id\"\nch_type = \"UInt99x\"\nnullable = false\n",
            valid_toml(1)
        );
        let report = lint_config_text(&bad_ch_type, ConfigFormat::Toml).await;
        assert!(report.ok_config().is_none());
        assert!(!report.errors.is_empty(), "{report:?}");
    }

    #[test]
    fn config_source_defaults_to_auto_and_parses_static_strings() {
        let auto: AgentConfig = toml::from_str(&valid_toml(1)).unwrap();
        assert_eq!(auto.config_source, ConfigSourceMode::Auto);

        let static_toml = format!("config_source = \"static\"\n{}", valid_toml(1));
        let static_cfg: AgentConfig = toml::from_str(&static_toml).unwrap();
        assert_eq!(static_cfg.config_source, ConfigSourceMode::Static);
        let serialized = toml::to_string(&static_cfg).unwrap();
        assert!(
            serialized.contains("config_source = \"static\""),
            "{serialized}"
        );

        let yaml_static = serde_yaml::to_string(&static_cfg).unwrap();
        let yaml_cfg: AgentConfig = serde_yaml::from_str(&yaml_static).unwrap();
        assert_eq!(yaml_cfg.config_source, ConfigSourceMode::Static);

        assert!(toml::from_str::<AgentConfig>(ConfigFormat::Toml.default_example()).is_ok());
    }

    #[test]
    fn check_unchanged_rejects_config_source_change_with_generation_bump() {
        let store = Arc::new(SnapshotStore::default());
        let src = LocalConfigSource::new("agent.toml", Arc::clone(&store));
        src.apply_text(&valid_toml(1), ConfigFormat::Toml).unwrap();

        let changed = format!("config_source = \"static\"\n{}", valid_toml(2));
        let err = src
            .apply_text(&changed, ConfigFormat::Toml)
            .expect_err("смена config_source должна отклоняться");
        assert!(
            matches!(
                err,
                ConfigError::StartupOnlyChanged {
                    field: "config_source"
                }
            ),
            "{err}"
        );

        let base_cfg: AgentConfig = toml::from_str(&valid_toml(1)).unwrap();
        let next_cfg: AgentConfig = toml::from_str(&changed).unwrap();
        assert_eq!(base_cfg.generation + 1, next_cfg.generation);
        assert!(matches!(
            StartupConfig::from(&base_cfg).check_unchanged(&StartupConfig::from(&next_cfg)),
            Err(ConfigError::StartupOnlyChanged {
                field: "config_source"
            })
        ));
    }

    #[test]
    fn static_config_source_skips_control_validation_and_feature_gates() {
        for (mode, expect_control_error) in [("auto", true), ("static", false)] {
            let text = format!(
                "config_source = \"{mode}\"\n{}\n[control]\nurl = \"\"\nagent_id = \"\"\ncohort = \"c\"\n",
                valid_toml(1)
            );
            let cfg: AgentConfig = toml::from_str(&text).unwrap();
            let issues = validate_startup_sections(&cfg);
            let has_control_error = issues.iter().any(|i| i.path.starts_with("control"));
            assert_eq!(
                has_control_error, expect_control_error,
                "mode={mode}, issues={issues:?}"
            );
        }

        // Сборка без фичи `control-http`: валидный http:// URL тоже не должен мешать в static.
        let static_with_http = format!(
            "config_source = \"static\"\n{}\n[control]\nurl = \"http://127.0.0.1:13399\"\nagent_id = \"a1\"\ncohort = \"c\"\n",
            valid_toml(1)
        );
        let cfg: AgentConfig = toml::from_str(&static_with_http).unwrap();
        assert!(validate_startup_sections(&cfg).is_empty());
    }

    #[test]
    fn check_unchanged_covers_ingress_fields_and_clickhouse_transport() {
        let store = Arc::new(SnapshotStore::default());
        let src = LocalConfigSource::new("agent.toml", Arc::clone(&store));
        let base = format!(
            "{}\n[ingress]\nmax_in_flight_requests = 256\nmax_in_flight_body_bytes = 1024\ndurability = \"GroupSync\"\nretry_after_secs = 1\n[clickhouse]\ntransport = \"http\"\n",
            valid_toml(1)
        );
        let good = src.apply_text(&base, ConfigFormat::Toml).unwrap();

        for (from, to, expected_field) in [
            (
                "max_in_flight_requests = 256",
                "max_in_flight_requests = 512",
                "ingress.max_in_flight_requests",
            ),
            (
                "max_in_flight_body_bytes = 1024",
                "max_in_flight_body_bytes = 2048",
                "ingress.max_in_flight_body_bytes",
            ),
            (
                "durability = \"GroupSync\"",
                "durability = \"Relaxed\"",
                "ingress.durability",
            ),
            (
                "retry_after_secs = 1",
                "retry_after_secs = 2",
                "ingress.retry_after_secs",
            ),
            (
                "transport = \"http\"",
                "transport = \"grpc\"",
                "clickhouse.transport",
            ),
        ] {
            let next = base
                .replace("generation = 1", "generation = 2")
                .replace(from, to);
            assert!(
                matches!(
                    src.apply_text(&next, ConfigFormat::Toml),
                    Err(ConfigError::StartupOnlyChanged { field }) if field == expected_field
                ),
                "ожидался StartupOnlyChanged {{ field: {expected_field} }} для {from} -> {to}"
            );
            assert_eq!(store.load().bundle_hash, good.bundle_hash);
        }

        let legal_route_change = base
            .replace("generation = 1", "generation = 2")
            .replace("weight = 10", "weight = 20");
        let activated = src
            .apply_text(&legal_route_change, ConfigFormat::Toml)
            .unwrap();
        assert_eq!(activated.generation, Generation(2));
    }

    #[test]
    fn startup_sections_catch_limits_ports_generation_and_mapping() {
        let cfg: AgentConfig = toml::from_str(&valid_toml(0)).unwrap();
        let issues = validate_startup_sections(&cfg);
        assert!(issues.iter().any(|i| i.message.contains("generation")));

        let cfg: AgentConfig = toml::from_str(&format!(
            "{}\n[ingress]\nmax_ingress_bytes = 0\nlisten_grpc = \"127.0.0.1:13380\"\n",
            valid_toml(1)
        ))
        .unwrap();
        let issues = validate_startup_sections(&cfg);
        let paths: Vec<&str> = issues.iter().map(|i| i.path.as_str()).collect();
        assert!(paths.contains(&"ingress.max_ingress_bytes"), "{paths:?}");
        assert!(paths.contains(&"ingress.listen_grpc"), "{paths:?}");

        let mapping_bad = valid_toml(1).replace(
            "default_pool = \"default\"",
            "default_pool = \"default\"\npush_schema = { mapping_schema_id = 99, subject = \"s\", raw_source_path = \"id\" }",
        );
        let cfg: AgentConfig = toml::from_str(&mapping_bad).unwrap();
        let issues = validate_startup_sections(&cfg);
        assert!(
            issues.iter().any(|i| i.path.contains("mapping_schema_id")),
            "{issues:?}"
        );
    }

    #[test]
    fn ephemeral_port_zero_is_not_a_tcp_conflict() {
        let http0: SocketAddr = "127.0.0.1:0".parse().unwrap();
        let grpc0: SocketAddr = "127.0.0.1:0".parse().unwrap();
        assert!(!tcp_addrs_overlap(http0, grpc0));
        assert!(!tcp_addrs_overlap(
            "0.0.0.0:0".parse().unwrap(),
            "127.0.0.1:0".parse().unwrap()
        ));
        assert!(tcp_addrs_overlap(
            "0.0.0.0:13380".parse().unwrap(),
            "127.0.0.1:13380".parse().unwrap()
        ));

        let toml_text = valid_toml(1).replace("127.0.0.1:13380", "127.0.0.1:0")
            + "\n[ingress]\nlisten_grpc = \"127.0.0.1:0\"\n";
        let cfg: AgentConfig = toml::from_str(&toml_text).unwrap();
        let issues = validate_startup_sections(&cfg);
        assert!(
            !issues.iter().any(|i| i.path.starts_with("ingress.")),
            "эфемерные порты 0 не конфликтуют: {issues:?}"
        );
        assert!(cfg.ingress.validate(cfg.listen_http).is_ok());
    }

    #[test]
    fn startup_sections_collect_across_sections_and_all_kafka_entries() {
        let mut text = format!("{}\n[batching]\nmax_rows = 0\n", valid_toml(1));
        text.push_str(
            "\n[[kafka_pull]]\nstream = \"db.events\"\nschema_id = 1\nbootstrap_servers = \"127.0.0.1:9092\"\ngroup_id = \"g1\"\ntopics = [\"t1\"]\nretry_backoff_ms = 0\n",
        );
        text.push_str(
            "\n[[kafka_pull]]\nstream = \"db.events\"\nschema_id = 1\nbootstrap_servers = \"\"\ngroup_id = \"g2\"\ntopics = [\"t2\"]\n",
        );
        #[cfg(all(feature = "arrow", feature = "schemas"))]
        text.push_str(
            "\n[schema_registries.sr]\nurl = \"http://127.0.0.1:8081\"\nca_pem = \"broken-pem\"\n",
        );

        let cfg: AgentConfig = toml::from_str(&text).unwrap();
        let issues = validate_startup_sections(&cfg);
        assert!(
            issues
                .iter()
                .any(|i| i.message.contains("batching.max_rows")),
            "ошибка batching обязана быть: {issues:?}"
        );
        assert!(
            issues
                .iter()
                .any(|i| i.path.starts_with("kafka_pull[0].")
                    && i.message.contains("retry_backoff_ms")),
            "ошибка kafka_pull[0] не должна теряться за ошибкой batching: {issues:?}"
        );
        assert!(
            issues
                .iter()
                .any(|i| i.path.starts_with("kafka_pull[1].")
                    && i.message.contains("bootstrap_servers")),
            "ошибка kafka_pull[1] обязана быть видна: {issues:?}"
        );
        #[cfg(all(feature = "arrow", feature = "schemas"))]
        assert!(
            issues
                .iter()
                .any(|i| i.path == "schema_registries.sr.ca_pem"),
            "ошибка ca_pem обязана быть: {issues:?}"
        );

        let unique_messages: std::collections::BTreeSet<&str> =
            issues.iter().map(|i| i.message.as_str()).collect();
        assert_eq!(
            unique_messages.len(),
            issues.len(),
            "дубли сообщений в issues не допускаются: {issues:?}"
        );
    }

    #[test]
    fn fallback_default_compiles_and_passes_integrity() {
        let cfg = AgentConfig::fallback_default();
        assert_eq!(cfg.generation, 1);
        assert!(cfg.routes.is_empty());
        assert!(cfg.schemas.is_empty());
        assert!(cfg.validate().is_ok());
        let snap = cfg.compile(now_unix_ms()).unwrap();
        assert_eq!(snap.generation, Generation(1));
        assert!(snap.routes.streams.is_empty());
        snap.verify_integrity().unwrap();
    }

    fn pure_valid_input(text: &str, raw_hash_tag: u8) -> WatchStepInput {
        let cfg: AgentConfig = toml::from_str(text).unwrap();
        let snapshot = cfg.clone().compile(now_unix_ms()).unwrap();
        WatchStepInput::Valid {
            raw_hash: BundleHash::compute(&[raw_hash_tag]),
            snapshot: Box::new(snapshot),
            config: Box::new(cfg),
        }
    }

    #[test]
    fn watch_machine_decision_matrix_two_ticks_quarantine_and_anti_loop() {
        // Отсутствие файла не сбрасывает gauge и не вызывает действий.
        let mut missing_m = WatchMachine::new(None, None, true, None);
        assert!(matches!(
            missing_m.decide_watch_step(WatchStepInput::Missing, 1, 1_000),
            WatchStepAction::None
        ));
        assert!(missing_m.quarantine_active);

        let mut m = WatchMachine::new(None, None, false, None);
        let broken = || WatchStepInput::Broken {
            raw_hash: BundleHash::compute(&[42]),
            reason: "test broken".to_owned(),
        };
        // 1-й битый тик: только pending_bad_hash, без rename и gauge остаётся 0.
        assert!(matches!(
            m.decide_watch_step(broken(), 1, 1_000),
            WatchStepAction::None
        ));
        assert!(!m.quarantine_active);
        // Другой хеш сбрасывает счётчик подтверждения первого хеша.
        let other_bad = || WatchStepInput::Broken {
            raw_hash: BundleHash::compute(&[43]),
            reason: "other".to_owned(),
        };
        assert!(matches!(
            m.decide_watch_step(other_bad(), 1, 1_000),
            WatchStepAction::None
        ));
        assert!(matches!(
            m.decide_watch_step(broken(), 1, 1_000),
            WatchStepAction::None
        ));
        assert!(!m.quarantine_active);
        // Подряд два тика одного хеша -> карантин и rename.
        assert!(matches!(
            m.decide_watch_step(broken(), 1, 1_000),
            WatchStepAction::Quarantine { .. }
        ));
        assert!(m.quarantine_active);
        // Даже если I/O rename вернул ошибку (мы не перезваниваем об успехе в автомат),
        // повтор тех же байтов НЕ вызывает повторного Quarantine на каждом тике.
        for _ in 0..5 {
            assert!(matches!(
                m.decide_watch_step(broken(), 1, 1_000),
                WatchStepAction::None
            ));
            assert!(m.quarantine_active);
        }
        // Пропажа файла после карантина держит gauge=1.
        assert!(matches!(
            m.decide_watch_step(WatchStepInput::Missing, 1, 1_000),
            WatchStepAction::None
        ));
        assert!(m.quarantine_active);

        // Валидный файл оператора с generation=1 после активного кэша generation=5:
        // пересчёт поколения до 6, консистентные routes.generation и verify_integrity.
        let action = m.decide_watch_step(pure_valid_input(&valid_toml(1), 77), 5, 1_000);
        let WatchStepAction::Apply {
            raw_hash,
            snapshot,
            startup,
            ..
        } = action
        else {
            panic!("ожидался Apply валидного файла из карантина");
        };
        assert_eq!(snapshot.generation, Generation(6));
        assert_eq!(snapshot.routes.generation, Generation(6));
        assert_eq!(snapshot.schemas.generation, Generation(6));
        snapshot.verify_integrity().unwrap();
        m.complete_apply(raw_hash, *startup, true, 1_000);
        assert!(!m.quarantine_active);
        assert!(m.running_startup.is_some());
    }

    #[test]
    fn watch_machine_startup_only_change_not_quarantined_and_warns_once() {
        let base = pure_valid_input(&valid_toml(1), 1);
        let (base_hash, base_startup) = match base {
            WatchStepInput::Valid {
                raw_hash, config, ..
            } => (raw_hash, StartupConfig::from(config.as_ref())),
            _ => unreachable!(),
        };
        let mut m = WatchMachine::new(Some(base_startup), Some(base_hash), false, None);

        let mut changed_cfg: AgentConfig = toml::from_str(&valid_toml(2)).unwrap();
        changed_cfg.listen_http = "127.0.0.1:19999".parse().unwrap();
        let make_startup_input = |tag: u8| WatchStepInput::Valid {
            raw_hash: BundleHash::compute(&[tag]),
            snapshot: Box::new(changed_cfg.clone().compile(now_unix_ms()).unwrap()),
            config: Box::new(changed_cfg.clone()),
        };

        for i in 0..4 {
            match m.decide_watch_step(make_startup_input(55), 1, 1_000) {
                WatchStepAction::StartupOnlyRejected { warn_once, field } => {
                    assert_eq!(field, "listen_http");
                    assert_eq!(warn_once, i == 0, "warn_once только на первом тике");
                    assert!(!m.quarantine_active);
                }
                _ => panic!("startup-only смена не должна давать карантин или Apply"),
            }
        }
        assert!(m.last_applied_raw_hash == Some(base_hash));
    }

    #[test]
    fn resolve_fallback_paths_prefers_sidecar_then_lenient_then_defaults() {
        let dir = tempfile::tempdir().unwrap();
        let cfg_path = dir.path().join("agent.toml");
        let sidecar_paths = crate::control::BootstrapPaths {
            outbox_dir: dir.path().join("sidecar-outbox"),
            state_dir: dir.path().join("sidecar-state"),
            listen_http: "127.0.0.1:15551".parse().unwrap(),
        };
        crate::control::save_bootstrap_paths(&cfg_path, &sidecar_paths).unwrap();

        let semantic_bad = "generation = 0\nlisten_http = \"127.0.0.1:15552\"\noutbox_dir = \"/tmp/lenient-outbox\"\n";
        let p1 = resolve_fallback_paths(&cfg_path, Some(semantic_bad), ConfigFormat::Toml);
        assert_eq!(p1, sidecar_paths);

        std::fs::remove_file(crate::control::bootstrap_sidecar_path(&cfg_path)).unwrap();
        let p2 = resolve_fallback_paths(&cfg_path, Some(semantic_bad), ConfigFormat::Toml);
        assert_eq!(p2.outbox_dir, PathBuf::from("/tmp/lenient-outbox"));
        assert_eq!(
            p2.state_dir,
            PathBuf::from("/tmp/lenient-outbox/control-cache")
        );
        assert_eq!(p2.listen_http, "127.0.0.1:15552".parse().unwrap());

        let p3 = resolve_fallback_paths(&cfg_path, Some("broken = [ syntax"), ConfigFormat::Toml);
        assert_eq!(p3.outbox_dir, default_outbox_dir());
        assert_eq!(p3.state_dir, default_outbox_dir().join("control-cache"));
        assert_eq!(p3.listen_http, default_listen_http());

        // После карантина и повторной записи новый путь уникален, перезаписи нет.
        std::fs::write(&cfg_path, "bad = [").unwrap();
        let r1 = unique_rejected_path(&cfg_path, 1_700_000_000_000);
        std::fs::write(&r1, b"old rejected").unwrap();
        let r2 = unique_rejected_path(&cfg_path, 1_700_000_000_000);
        assert_ne!(r1, r2);
        assert!(
            r2.display()
                .to_string()
                .contains(".rejected-1700000000000-1")
        );
    }

    #[test]
    fn watch_machine_failed_apply_backs_off_then_retries_same_hash() {
        let mut m = WatchMachine::new(None, None, true, None);
        let hash_tag = 201;
        let apply_decision = |m: &mut WatchMachine, now_ms: u64| {
            m.decide_watch_step(pure_valid_input(&valid_toml(1), hash_tag), 1, now_ms)
        };

        // Первая попытка в t=1_000 мс.
        let first = match apply_decision(&mut m, 1_000) {
            WatchStepAction::Apply {
                raw_hash, startup, ..
            } => (raw_hash, *startup),
            _ => panic!("первый валидный кандидат должен сразу идти в Apply"),
        };
        m.complete_apply(first.0, first.1, false, 1_000);

        // До истечения 5 с (5000 мс) повтор того же хеша запрещён на каждом тике.
        for t in [1_500, 2_000, 4_999, 5_999] {
            assert!(matches!(apply_decision(&mut m, t), WatchStepAction::None));
            assert!(m.quarantine_active, "при неуспехе gauge/карантин остаётся");
        }

        // Другой raw_hash проверяется СРАЗУ без ожидания старого backoff.
        let other = m.decide_watch_step(pure_valid_input(&valid_toml(1), 202), 1, 1_200);
        assert!(matches!(other, WatchStepAction::Apply { .. }));

        // Ровно через 5 с после первой ошибки (t=6_000) тот же хеш снова допускается.
        let second = match apply_decision(&mut m, 6_000) {
            WatchStepAction::Apply {
                raw_hash, startup, ..
            } => (raw_hash, *startup),
            _ => panic!("после backoff интервал должен быть повтор"),
        };
        assert_eq!(second.0, first.0);
        // Вторая ошибка на том же хеше -> attempts=2, интервал 10 с (до t=16_000).
        m.complete_apply(second.0, second.1, false, 6_000);
        assert!(matches!(
            apply_decision(&mut m, 15_999),
            WatchStepAction::None
        ));
        assert!(matches!(
            apply_decision(&mut m, 16_000),
            WatchStepAction::Apply { .. }
        ));

        // Потолок интервала 30 с.
        assert_eq!(retry_backoff_ms(1), 5_000);
        assert_eq!(retry_backoff_ms(2), 10_000);
        assert_eq!(retry_backoff_ms(3), 20_000);
        assert_eq!(retry_backoff_ms(4), 30_000);
        assert_eq!(retry_backoff_ms(100), 30_000);

        // Успешное применение полностью очищает состояние неудачи.
        m.complete_apply(hash_tag_hash(), pure_startup(), true, 20_000);
        assert!(m.failed_apply.is_none());
    }

    fn hash_tag_hash() -> BundleHash {
        BundleHash::compute(&[201])
    }

    fn pure_startup() -> StartupConfig {
        let cfg: AgentConfig = toml::from_str(&valid_toml(1)).unwrap();
        StartupConfig::from(&cfg)
    }

    #[test]
    fn watch_machine_quarantine_with_running_startup_checks_unchanged() {
        let base = pure_startup();
        let base_hash = BundleHash::compute(&[88]);
        // Процесс работал с running_startup, затем ушёл в карантин (gauge=1).
        let mut m = WatchMachine::new(Some(base), Some(base_hash), true, None);

        let mut bad_port_cfg: AgentConfig = toml::from_str(&valid_toml(1)).unwrap();
        bad_port_cfg.listen_http = "127.0.0.1:18888".parse().unwrap();
        let make_changed = |tag: u8, cfg: &AgentConfig| WatchStepInput::Valid {
            raw_hash: BundleHash::compute(&[tag]),
            snapshot: Box::new(cfg.clone().compile(now_unix_ms()).unwrap()),
            config: Box::new(cfg.clone()),
        };

        // В карантине при Some(running_startup) смена startup-only listen_http НЕ применяется,
        // gauge остаётся 1, warn_once только на первом тике этого хеша.
        for i in 0..3 {
            match m.decide_watch_step(make_changed(99, &bad_port_cfg), 3, 10_000 + i) {
                WatchStepAction::StartupOnlyRejected { warn_once, field } => {
                    assert_eq!(field, "listen_http");
                    assert_eq!(warn_once, i == 0);
                    assert!(
                        m.quarantine_active,
                        "gauge должен оставаться 1 при StartupOnlyChanged"
                    );
                }
                _ => panic!("ожидался StartupOnlyRejected без Apply"),
            }
        }

        // Валидный файл с ТЕМ ЖЕ startup-only портом/путями проходит и снимает карантин при Ok.
        let action = m.decide_watch_step(pure_valid_input(&valid_toml(1), 100), 3, 11_000);
        let WatchStepAction::Apply {
            raw_hash,
            snapshot,
            startup,
            route_context: _,
        } = action
        else {
            panic!("файл с неизменными startup-only полями обязан дать Apply");
        };
        assert!(snapshot.generation.0 > 3);
        m.complete_apply(raw_hash, *startup, true, 11_000);
        assert!(!m.quarantine_active);
    }
}
