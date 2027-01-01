//! Узкий асинхронный клиент Confluent/Redpanda Schema Registry с bounded LRU,
//! single-flight, ограничением параллелизма и ретраями временных ошибок.

use std::collections::{HashMap, HashSet, VecDeque};
use std::fmt;
use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use bytes::BytesMut;
use futures_util::StreamExt;
use futures_util::future::{BoxFuture, FutureExt, Shared};
use lru::LruCache;
use rouse_core::{SchemaFormat, SchemaId};
use serde::Deserialize;
use tokio::sync::Semaphore;

use crate::telemetry::{
    SchemaRegistryCache, SchemaRegistryOperation, SchemaRegistryResult, SchemaRegistryStats,
};

use crate::sr_config::KafkaSchemaRegistryConfig;

const DEFAULT_MAX_REFERENCE_DEPTH: usize = 8;
const DEFAULT_MAX_REFERENCES: usize = 64;
const DEFAULT_MAX_TOTAL_SCHEMA_BYTES: usize = 8 * 1024 * 1024;

/// Класс lookup-операции при ответе 404.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RegistryLookupKind {
    /// Поиск по глобальному ID схемы.
    SchemaId,
    /// Поиск по паре `(subject, version)`.
    SubjectVersion,
}

impl RegistryLookupKind {
    fn as_str(self) -> &'static str {
        match self {
            Self::SchemaId => "schema_id",
            Self::SubjectVersion => "subject_version",
        }
    }
}

impl fmt::Display for RegistryLookupKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Категория ошибки Schema Registry (фиксированный набор для метрик).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RegistryErrorKind {
    /// Ошибка соединения, DNS, TLS или обрыв тела ответа.
    Connect,
    /// Таймаут соединения/запроса или HTTP 408.
    Timeout,
    /// HTTP 429 Too Many Requests.
    Http429,
    /// HTTP 5xx.
    Http5xx,
    /// HTTP 401.
    Unauthorized,
    /// HTTP 403.
    Forbidden,
    /// Неожиданный HTTP-статус (например, прочий 4xx).
    UnexpectedStatus,
    /// Невалидный JSON-конверт или несовпадение subject/version.
    InvalidResponse,
    /// Тело ответа превысило `max_response_bytes`.
    ResponseTooLarge,
}

impl RegistryErrorKind {
    fn as_str(self) -> &'static str {
        match self {
            Self::Connect => "connect",
            Self::Timeout => "timeout",
            Self::Http429 => "http_429",
            Self::Http5xx => "http_5xx",
            Self::Unauthorized => "unauthorized",
            Self::Forbidden => "forbidden",
            Self::UnexpectedStatus => "unexpected_status",
            Self::InvalidResponse => "invalid_response",
            Self::ResponseTooLarge => "response_too_large",
        }
    }
}

impl fmt::Display for RegistryErrorKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Ошибка клиента Schema Registry.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum SchemaRegistryError {
    /// Схема не найдена (HTTP 404 / коды `40401..=40403`).
    #[error("схема не найдена в Schema Registry ({kind})")]
    NotFound {
        /// Тип lookup-операции.
        kind: RegistryLookupKind,
    },
    /// Временная ошибка: допускает retry без DLQ и без commit.
    #[error("временная ошибка Schema Registry ({kind}): {detail}")]
    Temporary {
        /// Категория ошибки.
        kind: RegistryErrorKind,
        /// Санитизированное описание (до 512 символов).
        detail: String,
    },
    /// Фатальная ошибка (401/403, прочие 4xx, битый JSON): остановка движка без массового DLQ.
    #[error("фатальная ошибка Schema Registry ({kind}): {detail}")]
    Fatal {
        /// Категория ошибки.
        kind: RegistryErrorKind,
        /// Санитизированное описание (до 512 символов).
        detail: String,
    },
    /// Схема получена, но её определение, размер или references некорректны (poison для этого ID).
    #[error("некорректная схема Schema Registry: {reason}")]
    InvalidSchema {
        /// Причина отклонения.
        reason: String,
    },
}

impl SchemaRegistryError {
    /// Возвращает `true` для временной ошибки (повтор порции без DLQ и commit).
    pub fn is_temporary(&self) -> bool {
        matches!(self, Self::Temporary { .. })
    }

    /// Возвращает `true` для ответа 404 (poison-DLQ для записей этого ID).
    pub fn is_not_found(&self) -> bool {
        matches!(self, Self::NotFound { .. })
    }

    /// Возвращает `true` для фатальной ошибки клиента (401/403, прочие 4xx, невалидный JSON).
    pub fn is_fatal(&self) -> bool {
        matches!(self, Self::Fatal { .. })
    }

    /// Возвращает `true` для некорректного определения схемы или references (poison для ID).
    pub fn is_invalid_schema(&self) -> bool {
        matches!(self, Self::InvalidSchema { .. })
    }

    pub(crate) fn metric_result(&self) -> SchemaRegistryResult {
        match self {
            Self::NotFound { .. } => SchemaRegistryResult::NotFound,
            Self::InvalidSchema { .. } => SchemaRegistryResult::InvalidResponse,
            Self::Temporary { kind, .. } | Self::Fatal { kind, .. } => match kind {
                RegistryErrorKind::Connect | RegistryErrorKind::ResponseTooLarge => {
                    SchemaRegistryResult::Transport
                }
                RegistryErrorKind::Timeout => SchemaRegistryResult::Timeout,
                RegistryErrorKind::Http429 => SchemaRegistryResult::Http429,
                RegistryErrorKind::Http5xx => SchemaRegistryResult::Http5xx,
                RegistryErrorKind::Unauthorized | RegistryErrorKind::Forbidden => {
                    SchemaRegistryResult::Unauthorized
                }
                RegistryErrorKind::UnexpectedStatus | RegistryErrorKind::InvalidResponse => {
                    SchemaRegistryResult::InvalidResponse
                }
            },
        }
    }
}

/// Ссылка на импортируемую схему в Schema Registry.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RegistrySchemaReference {
    /// Имя импорта (например, путь `common/user.proto`).
    pub name: String,
    /// Subject импортируемой схемы.
    pub subject: String,
    /// Иммутабельная числовая версия subject.
    pub version: u32,
}

/// Неизменяемая схема, полученная из Schema Registry.
#[derive(Clone, PartialEq, Eq)]
pub struct RegistrySchema {
    /// Глобальный идентификатор схемы.
    pub id: SchemaId,
    /// Формат схемы.
    pub format: SchemaFormat,
    /// Текстовое определение схемы.
    pub definition: Arc<str>,
    /// Прямые ссылки на импортируемые схемы.
    pub references: Arc<[RegistrySchemaReference]>,
    /// Subject (если возвращён endpoint'ом).
    pub subject: Option<Arc<str>>,
    /// Версия subject (`None` для `GET /schemas/ids/{id}`).
    pub version: Option<u32>,
}

impl fmt::Debug for RegistrySchema {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RegistrySchema")
            .field("id", &self.id)
            .field("format", &self.format)
            .field("definition_len", &self.definition.len())
            .field("references", &self.references)
            .field("subject", &self.subject)
            .field("version", &self.version)
            .finish()
    }
}

/// Объектно-безопасный источник схем Schema Registry для `KafkaPullEngine`.
pub trait SchemaRegistry: Send + Sync {
    /// Возвращает схему по глобальному ID.
    fn schema_by_id(
        &self,
        id: u32,
    ) -> BoxFuture<'_, Result<Arc<RegistrySchema>, SchemaRegistryError>>;

    /// Возвращает схему по точному числовому subject и версии.
    fn schema_by_subject_version(
        &self,
        subject: &str,
        version: u32,
    ) -> BoxFuture<'_, Result<Arc<RegistrySchema>, SchemaRegistryError>>;

    /// Разрешает транзитивные ссылки `.proto` с лимитами глубины, числа и суммарного размера.
    ///
    /// Реализация по умолчанию использует консервативные лимиты `8` / `64` / `8 MiB`;
    /// [`HttpSchemaRegistry`] переопределяет их параметрами конфигурации.
    fn resolve_references<'a>(
        &'a self,
        root: &'a RegistrySchema,
    ) -> BoxFuture<'a, Result<Vec<(String, String)>, SchemaRegistryError>> {
        Box::pin(resolve_references_with_limits(
            self,
            root,
            DEFAULT_MAX_REFERENCE_DEPTH,
            DEFAULT_MAX_REFERENCES,
            DEFAULT_MAX_TOTAL_SCHEMA_BYTES,
        ))
    }
}

type SharedSchemaFuture =
    Shared<BoxFuture<'static, Result<Arc<RegistrySchema>, SchemaRegistryError>>>;

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
enum CacheKey {
    SchemaId(u32),
    SubjectVersion(String, u32),
}

impl CacheKey {
    fn cache_kind(&self) -> SchemaRegistryCache {
        match self {
            Self::SchemaId(_) => SchemaRegistryCache::SchemaId,
            Self::SubjectVersion(..) => SchemaRegistryCache::SubjectVersion,
        }
    }

    fn lookup_kind(&self) -> RegistryLookupKind {
        match self {
            Self::SchemaId(_) => RegistryLookupKind::SchemaId,
            Self::SubjectVersion(..) => RegistryLookupKind::SubjectVersion,
        }
    }

    fn heap_size_bytes(&self) -> usize {
        std::mem::size_of::<CacheKey>()
            + match self {
                Self::SchemaId(_) => 0,
                Self::SubjectVersion(subject, _) => subject.len(),
            }
    }

    fn operation(&self) -> SchemaRegistryOperation {
        match self {
            Self::SchemaId(_) => SchemaRegistryOperation::SchemaById,
            Self::SubjectVersion(..) => SchemaRegistryOperation::SubjectVersion,
        }
    }
}

enum CachedValue {
    Found {
        schema: Arc<RegistrySchema>,
        /// Монотонное время успешной загрузки записи в кэш (для TTL по `cache_ttl`).
        loaded_at: Instant,
    },
    NotFound(Instant),
}

struct CacheEntry {
    value: CachedValue,
    size_bytes: usize,
}

struct RawCache {
    lru: LruCache<CacheKey, CacheEntry>,
    bytes: usize,
    id_count: usize,
    subject_count: usize,
}

impl RawCache {
    fn new(capacity: usize) -> Self {
        let cap = NonZeroUsize::new(capacity.max(1)).unwrap_or(NonZeroUsize::MIN);
        Self {
            lru: LruCache::new(cap),
            bytes: 0,
            id_count: 0,
            subject_count: 0,
        }
    }
}

struct RegistryInner {
    config: KafkaSchemaRegistryConfig,
    base_url: reqwest::Url,
    client: reqwest::Client,
    semaphore: Semaphore,
    cache: Mutex<RawCache>,
    inflight: Arc<Mutex<HashMap<CacheKey, InflightShared>>>,
    flight_seq: AtomicU64,
    jitter_state: AtomicU64,
    stats: Option<Arc<SchemaRegistryStats>>,
}

/// HTTP-клиент Schema Registry на `reqwest` (rustls) с bounded LRU и single-flight.
#[derive(Clone)]
pub struct HttpSchemaRegistry {
    inner: Arc<RegistryInner>,
}

impl fmt::Debug for HttpSchemaRegistry {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HttpSchemaRegistry")
            .field("config", &self.inner.config)
            .finish_non_exhaustive()
    }
}

/// Разбирает PEM корневого CA (`ca_pem`) в сертификат для HTTP-клиента Schema Registry.
///
/// Общая точка разбора для [`HttpSchemaRegistry::new`] и офлайн-валидации конфига:
/// не создаёт клиент и не выполняет сетевых запросов.
pub(crate) fn build_ca_cert(pem: &str) -> Result<reqwest::Certificate, String> {
    use rustls_pki_types::pem::PemObject;
    let der = rustls_pki_types::CertificateDer::from_pem_slice(pem.as_bytes())
        .map_err(|err| format!("некорректный PEM сертификат schema_registry.ca_pem: {err}"))?;
    reqwest::Certificate::from_der(der.as_ref())
        .map_err(|err| format!("некорректный сертификат schema_registry.ca_pem: {err}"))
}

impl HttpSchemaRegistry {
    /// Создаёт клиент Schema Registry с проверкой конфигурации и опциональным CA.
    pub fn new(
        config: KafkaSchemaRegistryConfig,
        stats: Option<Arc<SchemaRegistryStats>>,
    ) -> Result<Self, String> {
        config.validate()?;
        let base_url = reqwest::Url::parse(&config.url)
            .map_err(|err| format!("некорректный schema_registry.url: {err}"))?;
        let mut builder = reqwest::Client::builder()
            .connect_timeout(config.connect_timeout)
            .timeout(config.request_timeout)
            .redirect(reqwest::redirect::Policy::none())
            .user_agent(concat!("rouse-agent/", env!("CARGO_PKG_VERSION")));
        if let Some(ca_pem) = &config.ca_pem {
            builder = builder.add_root_certificate(build_ca_cert(ca_pem)?);
        }
        let client = builder
            .build()
            .map_err(|err| format!("сборка HTTP-клиента Schema Registry: {err}"))?;
        let seed = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0x9E37_79B9_7F4A_7C15, |d| d.as_nanos() as u64);
        let cache = RawCache::new(config.cache_max_entries);
        Ok(Self {
            inner: Arc::new(RegistryInner {
                semaphore: Semaphore::new(config.max_concurrent_requests),
                cache: Mutex::new(cache),
                inflight: Arc::new(Mutex::new(HashMap::new())),
                flight_seq: AtomicU64::new(1),
                jitter_state: AtomicU64::new(seed),
                config,
                base_url,
                client,
                stats,
            }),
        })
    }

    /// Разрешает транзитивные references схемы (лимиты глубины, числа и суммарных байт).
    ///
    /// Возвращает пары `(import_name, schema_source)` в порядке обхода в ширину.
    pub async fn resolve_references(
        &self,
        root: &RegistrySchema,
    ) -> Result<Vec<(String, String)>, SchemaRegistryError> {
        resolve_references_with_limits(
            self,
            root,
            self.inner.config.max_reference_depth,
            self.inner.config.max_references,
            self.inner.config.max_total_schema_bytes,
        )
        .await
    }

    /// Возвращает текущее число raw-записей в LRU (`schema_id`, `subject_version`).
    pub fn cached_entries(&self) -> (usize, usize) {
        let cache = self
            .inner
            .cache
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        (cache.id_count, cache.subject_count)
    }
}

async fn resolve_references_with_limits<R: SchemaRegistry + ?Sized>(
    registry: &R,
    root: &RegistrySchema,
    max_depth: usize,
    max_references: usize,
    max_total_bytes: usize,
) -> Result<Vec<(String, String)>, SchemaRegistryError> {
    if root.references.is_empty() {
        return Ok(Vec::new());
    }
    let mut resolved = Vec::new();
    let mut visited = HashSet::new();
    let mut queue = VecDeque::new();
    let mut total_bytes = root.definition.len();
    for reference in root.references.iter() {
        queue.push_back((
            reference.name.clone(),
            reference.subject.clone(),
            reference.version,
            1usize,
        ));
    }
    while let Some((name, subject, version, depth)) = queue.pop_front() {
        if depth > max_depth {
            return Err(SchemaRegistryError::InvalidSchema {
                reason: format!("превышена максимальная глубина references ({max_depth})"),
            });
        }
        if !visited.insert((subject.clone(), version)) {
            continue;
        }
        if visited.len() > max_references {
            return Err(SchemaRegistryError::InvalidSchema {
                reason: format!("превышен лимит числа references ({max_references})"),
            });
        }
        let schema = registry
            .schema_by_subject_version(&subject, version)
            .await?;
        total_bytes = total_bytes.saturating_add(schema.definition.len());
        if total_bytes > max_total_bytes {
            return Err(SchemaRegistryError::InvalidSchema {
                reason: format!("суммарный размер схемы и references превысил {max_total_bytes}"),
            });
        }
        for next in schema.references.iter() {
            queue.push_back((
                next.name.clone(),
                next.subject.clone(),
                next.version,
                depth + 1,
            ));
        }
        resolved.push((name, schema.definition.to_string()));
    }
    Ok(resolved)
}

impl SchemaRegistry for HttpSchemaRegistry {
    fn schema_by_id(
        &self,
        id: u32,
    ) -> BoxFuture<'_, Result<Arc<RegistrySchema>, SchemaRegistryError>> {
        let inner = Arc::clone(&self.inner);
        async move { inner.fetch_or_join(CacheKey::SchemaId(id)).await }.boxed()
    }

    fn schema_by_subject_version(
        &self,
        subject: &str,
        version: u32,
    ) -> BoxFuture<'_, Result<Arc<RegistrySchema>, SchemaRegistryError>> {
        let inner = Arc::clone(&self.inner);
        let subject = subject.to_owned();
        async move {
            inner
                .fetch_or_join(CacheKey::SubjectVersion(subject, version))
                .await
        }
        .boxed()
    }
}

const FLIGHT_CANCELLED: u64 = 1u64 << 63;

#[derive(Clone)]
struct InflightShared {
    /// Уникальный идентификатор поколения задачи для безопасной замены записи в map.
    id: u64,
    shared: SharedSchemaFuture,
    /// Единое атомарное состояние: старший бит — `FLIGHT_CANCELLED`, младшие 63 бита —
    /// число активных внешних waiters. Регистрация и отмена последнего waiter атомарны.
    state: Arc<AtomicU64>,
    abort: tokio::task::AbortHandle,
}

struct InflightWaiter(InflightShared);

impl InflightShared {
    fn try_waiter(&self) -> Option<InflightWaiter> {
        let mut state = self.state.load(Ordering::Acquire);
        loop {
            if state & FLIGHT_CANCELLED != 0 || self.abort.is_finished() {
                return None;
            }
            match self.state.compare_exchange_weak(
                state,
                state + 1,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return Some(InflightWaiter(self.clone())),
                Err(actual) => state = actual,
            }
        }
    }

    #[cfg(test)]
    fn new_for_test(id: u64, shared: SharedSchemaFuture, abort: tokio::task::AbortHandle) -> Self {
        Self {
            id,
            shared,
            state: Arc::new(AtomicU64::new(0)),
            abort,
        }
    }
}

impl Drop for InflightWaiter {
    fn drop(&mut self) {
        let mut state = self.0.state.load(Ordering::Acquire);
        loop {
            debug_assert!(state & FLIGHT_CANCELLED != 0 || state & !FLIGHT_CANCELLED >= 1);
            let next = if state & FLIGHT_CANCELLED != 0 || state & !FLIGHT_CANCELLED > 1 {
                state - 1
            } else {
                // Переход `1 -> CANCELLED` одной CAS-операцией: новый waiter либо успел
                // зарегистрироваться раньше (тогда state > 1), либо уже увидит CANCELLED.
                FLIGHT_CANCELLED
            };
            match self.0.state.compare_exchange_weak(
                state,
                next,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => {
                    if next == FLIGHT_CANCELLED && !self.0.abort.is_finished() {
                        self.0.abort.abort();
                    }
                    return;
                }
                Err(actual) => state = actual,
            }
        }
    }
}

struct InflightGuard {
    key: CacheKey,
    id: u64,
    inflight: Arc<Mutex<HashMap<CacheKey, InflightShared>>>,
}

impl Drop for InflightGuard {
    fn drop(&mut self) {
        let mut map = self.inflight.lock().unwrap_or_else(PoisonError::into_inner);
        if map.get(&self.key).is_some_and(|cur| cur.id == self.id) {
            map.remove(&self.key);
        }
    }
}

impl RegistryInner {
    fn url_for(&self, segments: &[&str]) -> Result<reqwest::Url, SchemaRegistryError> {
        let mut url = self.base_url.clone();
        let mut path = url
            .path_segments_mut()
            .map_err(|_| SchemaRegistryError::Fatal {
                kind: RegistryErrorKind::InvalidResponse,
                detail: "base URL Schema Registry не поддерживает path segments".into(),
            })?;
        path.pop_if_empty();
        for segment in segments {
            path.push(segment);
        }
        drop(path);
        Ok(url)
    }

    async fn fetch_or_join(
        self: &Arc<Self>,
        key: CacheKey,
    ) -> Result<Arc<RegistrySchema>, SchemaRegistryError> {
        let cache_kind = key.cache_kind();
        if let Some(cached) = self.cache_lookup(&key) {
            if let Some(stats) = &self.stats {
                stats.record_cache_hit(cache_kind);
            }
            return cached;
        }
        if let Some(stats) = &self.stats {
            stats.record_cache_miss(cache_kind);
        }

        let waiter = {
            let mut inflight = self.inflight.lock().unwrap_or_else(PoisonError::into_inner);
            let existing = inflight.get(&key).and_then(InflightShared::try_waiter);
            if let Some(waiter) = existing {
                waiter
            } else {
                // Заменяем отменённую/завершённую запись новым поколением: её guard удалит
                // только запись со своим `id` и не затронет новую задачу того же ключа.
                let id = self.flight_seq.fetch_add(1, Ordering::Relaxed);
                let (tx, rx) = tokio::sync::oneshot::channel();
                // Будущее ожидающего не захватывает `Arc<RegistryInner>`, поэтому map не
                // удерживает сам себя через `Shared`, а отмена задачи освобождает ключ.
                let shared = async move {
                    rx.await.map_err(|_| SchemaRegistryError::Fatal {
                        kind: RegistryErrorKind::Connect,
                        detail: "фоновая задача Schema Registry прервана".into(),
                    })?
                }
                .boxed()
                .shared();
                let task_inner = Arc::clone(self);
                let task_key = key.clone();
                let inflight_ref = Arc::clone(&self.inflight);
                let task = tokio::spawn(async move {
                    let _guard = InflightGuard {
                        key: task_key.clone(),
                        id,
                        inflight: inflight_ref,
                    };
                    let result = task_inner.fetch_and_cache(task_key).await;
                    let _ = tx.send(result);
                });
                let entry = InflightShared {
                    id,
                    shared,
                    state: Arc::new(AtomicU64::new(0)),
                    abort: task.abort_handle(),
                };
                let waiter = entry
                    .try_waiter()
                    .expect("новая неотменённая запись принимает первого waiter");
                inflight.insert(key, entry);
                waiter
            }
        };
        waiter.0.shared.clone().await
    }

    fn cache_lookup(
        &self,
        key: &CacheKey,
    ) -> Option<Result<Arc<RegistrySchema>, SchemaRegistryError>> {
        self.cache_lookup_at(key, Instant::now())
    }

    fn cache_lookup_at(
        &self,
        key: &CacheKey,
        now: Instant,
    ) -> Option<Result<Arc<RegistrySchema>, SchemaRegistryError>> {
        let mut cache = self.cache.lock().unwrap_or_else(PoisonError::into_inner);
        let expired = match cache.lru.get(key) {
            Some(CacheEntry {
                value: CachedValue::Found { schema, loaded_at },
                ..
            }) => {
                if self.config.cache_ttl.is_zero()
                    || now.saturating_duration_since(*loaded_at) < self.config.cache_ttl
                {
                    return Some(Ok(Arc::clone(schema)));
                }
                true
            }
            Some(CacheEntry {
                value: CachedValue::NotFound(at),
                ..
            }) => {
                if now.saturating_duration_since(*at) < self.config.negative_cache_ttl {
                    return Some(Err(SchemaRegistryError::NotFound {
                        kind: key.lookup_kind(),
                    }));
                }
                true
            }
            None => return None,
        };
        if expired {
            self.pop_lru_entry(&mut cache, key);
        }
        None
    }

    fn pop_lru_entry(&self, cache: &mut RawCache, key: &CacheKey) {
        if let Some(expired) = cache.lru.pop(key) {
            cache.bytes = cache.bytes.saturating_sub(expired.size_bytes);
            match key {
                CacheKey::SchemaId(_) => {
                    cache.id_count = cache.id_count.saturating_sub(1);
                }
                CacheKey::SubjectVersion(..) => {
                    cache.subject_count = cache.subject_count.saturating_sub(1);
                }
            }
            if let Some(stats) = &self.stats {
                stats.set_cache_entries(SchemaRegistryCache::SchemaId, cache.id_count as u64);
                stats.set_cache_entries(
                    SchemaRegistryCache::SubjectVersion,
                    cache.subject_count as u64,
                );
            }
        }
    }

    async fn fetch_and_cache(
        &self,
        key: CacheKey,
    ) -> Result<Arc<RegistrySchema>, SchemaRegistryError> {
        let mut attempt = 1u32;
        loop {
            let started = Instant::now();
            let attempt_result = self.fetch_once(&key).await;
            let retry_after = match &attempt_result {
                Ok(Ok(_)) => None,
                Ok(Err(retry)) => retry.retry_after,
                Err(_) => None,
            };
            let result = match attempt_result {
                Ok(Ok(schema)) => Ok(schema),
                Ok(Err(retry)) => Err(retry.error),
                Err(error) => Err(error),
            };
            if let Some(stats) = &self.stats {
                let metric_result = match &result {
                    Ok(_) => SchemaRegistryResult::Success,
                    Err(err) => err.metric_result(),
                };
                stats.record_http_attempt(key.operation(), metric_result, started.elapsed());
            }
            let error = match result {
                Ok(schema) => {
                    let arc = Arc::new(schema);
                    self.store_positive(&key, &arc);
                    return Ok(arc);
                }
                Err(err) => err,
            };
            if !error.is_temporary() || attempt >= self.config.max_attempts {
                if error.is_not_found() {
                    self.store_negative(&key);
                }
                return Err(error);
            }
            let delay = self.retry_delay(attempt, retry_after);
            attempt += 1;
            tokio::time::sleep(delay).await;
        }
    }

    fn store_positive(&self, key: &CacheKey, schema: &Arc<RegistrySchema>) {
        let size = entry_size(key, schema);
        if schema.definition.len() > self.config.max_schema_bytes
            || size > self.config.cache_max_bytes
        {
            return;
        }
        let mut cache = self.cache.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(existing) = cache.lru.put(
            key.clone(),
            CacheEntry {
                value: CachedValue::Found {
                    schema: Arc::clone(schema),
                    loaded_at: Instant::now(),
                },
                size_bytes: size,
            },
        ) {
            cache.bytes = cache.bytes.saturating_sub(existing.size_bytes);
        } else {
            match key {
                CacheKey::SchemaId(_) => cache.id_count += 1,
                CacheKey::SubjectVersion(..) => cache.subject_count += 1,
            }
        }
        cache.bytes = cache.bytes.saturating_add(size);
        let mut evicted_id = 0u64;
        let mut evicted_subject = 0u64;
        while cache.bytes > self.config.cache_max_bytes
            || cache.lru.len() > self.config.cache_max_entries
        {
            let Some((evicted_key, evicted_entry)) = cache.lru.pop_lru() else {
                break;
            };
            cache.bytes = cache.bytes.saturating_sub(evicted_entry.size_bytes);
            match evicted_key {
                CacheKey::SchemaId(_) => {
                    cache.id_count = cache.id_count.saturating_sub(1);
                    evicted_id += 1;
                }
                CacheKey::SubjectVersion(..) => {
                    cache.subject_count = cache.subject_count.saturating_sub(1);
                    evicted_subject += 1;
                }
            }
        }
        if let Some(stats) = &self.stats {
            stats.set_cache_entries(SchemaRegistryCache::SchemaId, cache.id_count as u64);
            stats.set_cache_entries(
                SchemaRegistryCache::SubjectVersion,
                cache.subject_count as u64,
            );
            stats.record_cache_evictions(SchemaRegistryCache::SchemaId, evicted_id);
            stats.record_cache_evictions(SchemaRegistryCache::SubjectVersion, evicted_subject);
        }
    }

    fn store_negative(&self, key: &CacheKey) {
        if self.config.negative_cache_ttl.is_zero() {
            return;
        }
        let size = key.heap_size_bytes();
        if size > self.config.cache_max_bytes {
            return;
        }
        let mut cache = self.cache.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(existing) = cache.lru.put(
            key.clone(),
            CacheEntry {
                value: CachedValue::NotFound(Instant::now()),
                size_bytes: size,
            },
        ) {
            cache.bytes = cache.bytes.saturating_sub(existing.size_bytes);
        } else {
            match key {
                CacheKey::SchemaId(_) => cache.id_count += 1,
                CacheKey::SubjectVersion(..) => cache.subject_count += 1,
            }
        }
        cache.bytes = cache.bytes.saturating_add(size);
        let mut evicted_id = 0u64;
        let mut evicted_subject = 0u64;
        while cache.bytes > self.config.cache_max_bytes
            || cache.lru.len() > self.config.cache_max_entries
        {
            let Some((evicted_key, evicted_entry)) = cache.lru.pop_lru() else {
                break;
            };
            cache.bytes = cache.bytes.saturating_sub(evicted_entry.size_bytes);
            match evicted_key {
                CacheKey::SchemaId(_) => {
                    cache.id_count = cache.id_count.saturating_sub(1);
                    evicted_id += 1;
                }
                CacheKey::SubjectVersion(..) => {
                    cache.subject_count = cache.subject_count.saturating_sub(1);
                    evicted_subject += 1;
                }
            }
        }
        if let Some(stats) = &self.stats {
            stats.set_cache_entries(SchemaRegistryCache::SchemaId, cache.id_count as u64);
            stats.set_cache_entries(
                SchemaRegistryCache::SubjectVersion,
                cache.subject_count as u64,
            );
            stats.record_cache_evictions(SchemaRegistryCache::SchemaId, evicted_id);
            stats.record_cache_evictions(SchemaRegistryCache::SubjectVersion, evicted_subject);
        }
    }

    async fn fetch_once(
        &self,
        key: &CacheKey,
    ) -> Result<Result<RegistrySchema, RetryFailure>, SchemaRegistryError> {
        let url = match key {
            CacheKey::SchemaId(id) => {
                let id_text = id.to_string();
                self.url_for(&["schemas", "ids", &id_text])
            }
            CacheKey::SubjectVersion(subject, version) => {
                let version_text = version.to_string();
                self.url_for(&["subjects", subject, "versions", &version_text])
            }
        }?;
        let permit = self
            .semaphore
            .acquire()
            .await
            .map_err(|_| SchemaRegistryError::Fatal {
                kind: RegistryErrorKind::Connect,
                detail: "семафор HTTP Schema Registry закрыт".into(),
            })?;
        let mut request = self.client.get(url);
        if let Some(auth) = &self.config.basic_auth {
            request = request.basic_auth(&auth.username, Some(&auth.password));
        }
        let response = request.send().await;
        drop(permit);
        let response = match response {
            Ok(response) => response,
            Err(err) => {
                let kind = if err.is_timeout() {
                    RegistryErrorKind::Timeout
                } else {
                    RegistryErrorKind::Connect
                };
                let error = SchemaRegistryError::Temporary {
                    kind,
                    detail: sanitize_detail(&format!("HTTP-запрос не выполнен: {err}")),
                };
                return Ok(Err(RetryFailure {
                    error,
                    retry_after: None,
                }));
            }
        };
        let status = response.status();
        let retry_after = parse_retry_after(response.headers());
        if !status.is_success() {
            let body = read_bounded_body(response, self.config.max_response_bytes).await;
            let (code, message) = match body {
                Ok(bytes) => parse_sr_error_body(&bytes),
                Err(err) => (None, err.to_string()),
            };
            let detail = sanitize_detail(&format!(
                "HTTP {status}{}: {message}",
                code.map_or_else(String::new, |c| format!(" (код {c})"))
            ));
            let error = match status.as_u16() {
                404 => SchemaRegistryError::NotFound {
                    kind: match key {
                        CacheKey::SchemaId(_) => RegistryLookupKind::SchemaId,
                        CacheKey::SubjectVersion(..) => RegistryLookupKind::SubjectVersion,
                    },
                },
                401 => SchemaRegistryError::Fatal {
                    kind: RegistryErrorKind::Unauthorized,
                    detail,
                },
                403 => SchemaRegistryError::Fatal {
                    kind: RegistryErrorKind::Forbidden,
                    detail,
                },
                408 => SchemaRegistryError::Temporary {
                    kind: RegistryErrorKind::Timeout,
                    detail,
                },
                429 => SchemaRegistryError::Temporary {
                    kind: RegistryErrorKind::Http429,
                    detail,
                },
                500..=599 => SchemaRegistryError::Temporary {
                    kind: RegistryErrorKind::Http5xx,
                    detail,
                },
                _ => SchemaRegistryError::Fatal {
                    kind: RegistryErrorKind::UnexpectedStatus,
                    detail,
                },
            };
            let temporary = error.is_temporary();
            return Ok(Err(RetryFailure {
                error,
                retry_after: temporary.then_some(retry_after).flatten(),
            }));
        }
        let bytes = match read_bounded_body(response, self.config.max_response_bytes).await {
            Ok(bytes) => bytes,
            Err(SchemaRegistryError::Temporary { kind, detail }) => {
                return Ok(Err(RetryFailure {
                    error: SchemaRegistryError::Temporary { kind, detail },
                    retry_after: None,
                }));
            }
            Err(err) => return Err(err),
        };
        parse_schema_response(&bytes, key, &self.config)
    }

    fn retry_delay(&self, attempt: u32, retry_after: Option<Duration>) -> Duration {
        let max = self.config.retry_max_backoff;
        if let Some(retry_after) = retry_after {
            return retry_after.min(max);
        }
        let shift = attempt.saturating_sub(1).min(20);
        let factor = 1u64 << shift;
        let capped_nanos = self
            .config
            .retry_initial_backoff
            .as_nanos()
            .saturating_mul(u128::from(factor))
            .min(max.as_nanos());
        let state = self
            .jitter_state
            .fetch_add(0x9E37_79B9_7F4A_7C15, Ordering::Relaxed);
        let mut z = state.wrapping_add(0x9E37_79B9_7F4A_7C15);
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        let rand_u64 = z ^ (z >> 31);
        let jitter_nanos = (u128::from(rand_u64) * capped_nanos) / u128::from(u64::MAX);
        Duration::from_nanos(jitter_nanos as u64)
    }
}

struct RetryFailure {
    error: SchemaRegistryError,
    retry_after: Option<Duration>,
}

#[derive(Debug, Deserialize)]
struct SchemaResponseDto {
    id: Option<u64>,
    #[serde(rename = "schemaType")]
    schema_type: Option<String>,
    schema: Option<String>,
    #[serde(default)]
    references: Vec<ReferenceDto>,
    subject: Option<String>,
    version: Option<u64>,
}

#[derive(Debug, Deserialize)]
struct ReferenceDto {
    name: String,
    subject: String,
    version: u64,
}

#[derive(Debug, Deserialize)]
struct ErrorResponseDto {
    error_code: Option<i64>,
    message: Option<String>,
}

fn parse_schema_response(
    bytes: &[u8],
    key: &CacheKey,
    config: &KafkaSchemaRegistryConfig,
) -> Result<Result<RegistrySchema, RetryFailure>, SchemaRegistryError> {
    let dto: SchemaResponseDto =
        serde_json::from_slice(bytes).map_err(|err| SchemaRegistryError::Fatal {
            kind: RegistryErrorKind::InvalidResponse,
            detail: format!("невалидный JSON-ответ Schema Registry: {err}"),
        })?;
    let raw_definition = dto.schema.ok_or_else(|| SchemaRegistryError::Fatal {
        kind: RegistryErrorKind::InvalidResponse,
        detail: "в ответе Schema Registry отсутствует поле schema".into(),
    })?;
    let format = match dto.schema_type.as_deref() {
        None | Some("AVRO") => SchemaFormat::Avro,
        Some("JSON") => SchemaFormat::JsonSchema,
        Some("PROTOBUF") => SchemaFormat::Protobuf,
        Some(other) => {
            return Ok(Err(RetryFailure {
                error: SchemaRegistryError::InvalidSchema {
                    reason: format!("неподдерживаемый schemaType {other:?}"),
                },
                retry_after: None,
            }));
        }
    };
    if raw_definition.len() > config.max_schema_bytes {
        return Ok(Err(RetryFailure {
            error: SchemaRegistryError::InvalidSchema {
                reason: format!(
                    "размер схемы {} байт превышает лимит {}",
                    raw_definition.len(),
                    config.max_schema_bytes
                ),
            },
            retry_after: None,
        }));
    }

    let mut references = Vec::with_capacity(dto.references.len());
    for reference in dto.references {
        let version = u32::try_from(reference.version).map_err(|_| SchemaRegistryError::Fatal {
            kind: RegistryErrorKind::InvalidResponse,
            detail: format!("некорректная версия reference {:?}", reference.name),
        })?;
        references.push(RegistrySchemaReference {
            name: reference.name,
            subject: reference.subject,
            version,
        });
    }

    let (id, subject, version) = match key {
        CacheKey::SchemaId(id) => {
            if let Some(returned_id) = dto.id
                && returned_id != u64::from(*id)
            {
                return Err(SchemaRegistryError::Fatal {
                    kind: RegistryErrorKind::InvalidResponse,
                    detail: format!("несовпадение ID схемы: запрошен {id}, получен {returned_id}"),
                });
            }
            if dto.subject.is_some() || dto.version.is_some() {
                let version = dto.version.map(u32::try_from).transpose().map_err(|_| {
                    SchemaRegistryError::Fatal {
                        kind: RegistryErrorKind::InvalidResponse,
                        detail: "версия схемы не помещается в u32".into(),
                    }
                })?;
                (
                    SchemaId(u64::from(*id)),
                    dto.subject.map(Into::into),
                    version,
                )
            } else {
                (SchemaId(u64::from(*id)), None, None)
            }
        }
        CacheKey::SubjectVersion(subject, version) => {
            let id = dto.id.ok_or_else(|| SchemaRegistryError::Fatal {
                kind: RegistryErrorKind::InvalidResponse,
                detail: "в ответе subject-version отсутствует корректный id".into(),
            })?;
            let returned_version = dto.version.ok_or_else(|| SchemaRegistryError::Fatal {
                kind: RegistryErrorKind::InvalidResponse,
                detail: "в ответе subject-version отсутствует version".into(),
            })?;
            if dto.subject.as_deref() != Some(subject.as_str())
                || returned_version != u64::from(*version)
            {
                return Err(SchemaRegistryError::Fatal {
                    kind: RegistryErrorKind::InvalidResponse,
                    detail: format!(
                        "несовпадение subject/version: запрошено {subject}:{version}, получено {:?}:{returned_version}",
                        dto.subject
                    ),
                });
            }
            let version =
                u32::try_from(returned_version).map_err(|_| SchemaRegistryError::Fatal {
                    kind: RegistryErrorKind::InvalidResponse,
                    detail: "версия схемы не помещается в u32".into(),
                })?;
            (SchemaId(id), Some(subject.clone().into()), Some(version))
        }
    };

    Ok(Ok(RegistrySchema {
        id,
        format,
        definition: raw_definition.into(),
        references: references.into(),
        subject,
        version,
    }))
}

async fn read_bounded_body(
    response: reqwest::Response,
    limit: usize,
) -> Result<bytes::Bytes, SchemaRegistryError> {
    if let Some(len) = response.content_length()
        && len > limit as u64
    {
        return Err(SchemaRegistryError::Fatal {
            kind: RegistryErrorKind::ResponseTooLarge,
            detail: format!("ответ Schema Registry превышает лимит {limit} байт"),
        });
    }
    let mut stream = response.bytes_stream();
    let mut buf = BytesMut::new();
    while let Some(chunk) = stream.next().await {
        let chunk = chunk.map_err(|err| SchemaRegistryError::Temporary {
            kind: RegistryErrorKind::Connect,
            detail: sanitize_detail(&format!("обрыв тела ответа Schema Registry: {err}")),
        })?;
        if buf.len().saturating_add(chunk.len()) > limit {
            return Err(SchemaRegistryError::Fatal {
                kind: RegistryErrorKind::ResponseTooLarge,
                detail: format!("ответ Schema Registry превышает лимит {limit} байт"),
            });
        }
        buf.extend_from_slice(&chunk);
    }
    Ok(buf.freeze())
}

fn parse_sr_error_body(bytes: &[u8]) -> (Option<i64>, String) {
    if let Ok(dto) = serde_json::from_slice::<ErrorResponseDto>(bytes) {
        if let Some(message) = dto.message {
            return (dto.error_code, message);
        }
        if let Some(code) = dto.error_code {
            return (Some(code), format!("код ошибки Schema Registry {code}"));
        }
    }
    if bytes.is_empty() {
        (None, "пустое тело ошибки".to_owned())
    } else {
        (None, String::from_utf8_lossy(bytes).into_owned())
    }
}

fn parse_retry_after(headers: &reqwest::header::HeaderMap) -> Option<Duration> {
    let raw = headers.get(reqwest::header::RETRY_AFTER)?.to_str().ok()?;
    let seconds = raw.trim().parse::<u64>().ok()?;
    Some(Duration::from_secs(seconds))
}

fn sanitize_detail(raw: &str) -> String {
    let cleaned: String = raw
        .chars()
        .filter(|ch| !ch.is_control() || *ch == ' ')
        .take(512)
        .collect();
    if raw.chars().count() > 512 {
        format!("{cleaned}…")
    } else {
        cleaned
    }
}

fn entry_size(key: &CacheKey, schema: &RegistrySchema) -> usize {
    let refs_size: usize = schema
        .references
        .iter()
        .map(|r| r.name.len() + r.subject.len() + 16)
        .sum();
    schema.definition.len()
        + schema.subject.as_deref().map_or(0, str::len)
        + refs_size
        + key.heap_size_bytes()
}

#[cfg(test)]
mod tests {
    use std::convert::Infallible;
    use std::sync::atomic::AtomicUsize;

    use http_body_util::Full;
    use hyper::body::Bytes as HyperBytes;
    use hyper::server::conn::http1;
    use hyper::service::service_fn;
    use hyper::{Response, StatusCode};
    use hyper_util::rt::TokioIo;
    use tokio::net::TcpListener;

    use super::*;
    #[cfg(feature = "kafka")]
    use crate::telemetry::{KafkaMetrics, MetricsCollector, WireDecodeErrorReason};

    #[derive(Debug, Clone)]
    struct MockRequest {
        path: String,
        authorization: Option<String>,
    }

    struct MockResponse {
        status: u16,
        headers: Vec<(&'static str, String)>,
        body: Vec<u8>,
        delay: Duration,
    }

    impl MockResponse {
        fn json(status: u16, body: impl Into<Vec<u8>>) -> Self {
            Self {
                status,
                headers: vec![("content-type", "application/json".into())],
                body: body.into(),
                delay: Duration::ZERO,
            }
        }

        fn slow(mut self, delay: Duration) -> Self {
            self.delay = delay;
            self
        }
    }

    async fn spawn_mock_server<F>(
        handler: F,
    ) -> (String, Arc<AtomicUsize>, tokio::task::JoinHandle<()>)
    where
        F: Fn(&MockRequest) -> MockResponse + Send + Sync + 'static,
    {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let hits = Arc::new(AtomicUsize::new(0));
        let hits_for_task = Arc::clone(&hits);
        let handler = Arc::new(handler);
        let task = tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    break;
                };
                let handler = Arc::clone(&handler);
                let hits = Arc::clone(&hits_for_task);
                tokio::spawn(async move {
                    let service = service_fn(move |req: hyper::Request<hyper::body::Incoming>| {
                        let handler = Arc::clone(&handler);
                        let hits = Arc::clone(&hits);
                        async move {
                            hits.fetch_add(1, Ordering::Relaxed);
                            let mock = MockRequest {
                                path: req.uri().path().to_owned(),
                                authorization: req
                                    .headers()
                                    .get("authorization")
                                    .and_then(|v| v.to_str().ok())
                                    .map(str::to_owned),
                            };
                            let resp = handler(&mock);
                            if !resp.delay.is_zero() {
                                tokio::time::sleep(resp.delay).await;
                            }
                            let mut builder = Response::builder()
                                .status(StatusCode::from_u16(resp.status).unwrap());
                            for (name, value) in &resp.headers {
                                builder = builder.header(*name, value);
                            }
                            Ok::<_, Infallible>(
                                builder
                                    .body(Full::new(HyperBytes::from(resp.body)))
                                    .unwrap(),
                            )
                        }
                    });
                    let _ = http1::Builder::new()
                        .serve_connection(TokioIo::new(stream), service)
                        .await;
                });
            }
        });
        (format!("http://{addr}"), hits, task)
    }

    fn test_config(url: &str) -> KafkaSchemaRegistryConfig {
        KafkaSchemaRegistryConfig {
            url: url.to_owned(),
            retry_initial_backoff: Duration::from_millis(10),
            retry_max_backoff: Duration::from_millis(50),
            request_timeout: Duration::from_secs(2),
            connect_timeout: Duration::from_millis(500),
            ..KafkaSchemaRegistryConfig::default()
        }
    }

    #[tokio::test]
    async fn by_id_defaults_to_avro_and_subject_version_percent_encodes() {
        let (base, hits, server) = spawn_mock_server(|req| match req.path.as_str() {
            "/prefix/schemas/ids/7" => MockResponse::json(200, br#"{"schema":"{\"type\":\"record\",\"name\":\"E\",\"fields\":[]}"}"#),
            "/prefix/subjects/team%2Fevents-value/versions/3" => MockResponse::json(
                200,
                br#"{"id":9,"subject":"team/events-value","version":3,"schemaType":"JSON","schema":"{\"type\":\"object\"}"}"#,
            ),
            _ => MockResponse::json(404, br#"{"error_code":40401,"message":"not found"}"#),
        })
        .await;
        let cfg = test_config(&format!("{base}/prefix"));
        let client = HttpSchemaRegistry::new(cfg, None).unwrap();

        let schema = client.schema_by_id(7).await.unwrap();
        assert_eq!(schema.id, SchemaId(7));
        assert_eq!(schema.format, SchemaFormat::Avro);
        assert!(schema.subject.is_none() && schema.version.is_none());

        let by_subject = client
            .schema_by_subject_version("team/events-value", 3)
            .await
            .unwrap();
        assert_eq!(by_subject.id, SchemaId(9));
        assert_eq!(by_subject.format, SchemaFormat::JsonSchema);
        assert_eq!(by_subject.version, Some(3));

        // Повторный by_id попадает в кэш, HTTP не вызывается.
        assert!(client.schema_by_id(7).await.is_ok());
        assert_eq!(hits.load(Ordering::Relaxed), 2);
        assert_eq!(client.cached_entries(), (1, 1));
        server.abort();
    }

    #[tokio::test]
    async fn basic_auth_is_sent_and_redacted() {
        let (base, _, server) = spawn_mock_server(|req| {
            assert_eq!(
                req.authorization.as_deref(),
                Some("Basic dXNlcjpzMy1zZWNyZXQ=")
            );
            MockResponse::json(200, br#"{"schema":"{}"}"#)
        })
        .await;
        let mut cfg = test_config(&base);
        cfg.basic_auth = Some(crate::sr_config::KafkaSchemaRegistryBasicAuth {
            username: "user".into(),
            password: "s3-secret".into(),
        });
        let debug = format!("{cfg:?}");
        assert!(!debug.contains("s3-secret"));
        assert!(debug.contains("<redacted>"));
        let client = HttpSchemaRegistry::new(cfg, None).unwrap();
        assert!(client.schema_by_id(1).await.is_ok());
        server.abort();

        let mut remote = test_config("http://192.0.2.10:8081");
        remote.basic_auth = Some(crate::sr_config::KafkaSchemaRegistryBasicAuth {
            username: "u".into(),
            password: "p".into(),
        });
        assert!(HttpSchemaRegistry::new(remote, None).is_err());
    }

    #[tokio::test(start_paused = true)]
    async fn not_found_uses_negative_cache_and_retries_temporary_errors() {
        let (base, hits, server) = spawn_mock_server(|req| match req.path.as_str() {
            "/schemas/ids/1" => {
                MockResponse::json(404, br#"{"error_code":40401,"message":"missing"}"#)
            }
            "/schemas/ids/2" => {
                MockResponse::json(500, br#"{"error_code":50001,"message":"boom"}"#)
            }
            _ => MockResponse::json(404, b"{}"),
        })
        .await;
        let stats = Arc::new(SchemaRegistryStats::new());
        let cfg = test_config(&base);
        let client = HttpSchemaRegistry::new(cfg, Some(Arc::clone(&stats))).unwrap();

        for _ in 0..2 {
            assert!(matches!(
                client.schema_by_id(1).await,
                Err(SchemaRegistryError::NotFound { .. })
            ));
        }
        assert_eq!(
            hits.load(Ordering::Relaxed),
            1,
            "negative cache должен отсечь повторный 404"
        );

        let err = client.schema_by_id(2).await.unwrap_err();
        assert!(err.is_temporary());
        assert_eq!(
            hits.load(Ordering::Relaxed),
            4,
            "500 должен быть повторён 3 раза"
        );
        assert_eq!(
            stats.http_attempts(
                SchemaRegistryOperation::SchemaById,
                SchemaRegistryResult::Http5xx
            ),
            3
        );
        server.abort();
    }

    #[tokio::test]
    async fn retry_after_header_and_fatal_auth_classification() {
        let (base, hits, server) = spawn_mock_server(|req| match req.path.as_str() {
            "/schemas/ids/1" => {
                let mut resp = MockResponse::json(429, b"{}");
                resp.headers.push(("retry-after", "1".into()));
                resp
            }
            "/schemas/ids/2" => {
                let mut resp = MockResponse::json(429, b"{}");
                resp.headers.push(("retry-after", "60".into()));
                resp
            }
            _ => MockResponse::json(401, b"{}"),
        })
        .await;
        let mut cfg = test_config(&base);
        cfg.retry_max_backoff = Duration::from_secs(10);
        let client = HttpSchemaRegistry::new(cfg, None).unwrap();
        let started = tokio::time::Instant::now();
        assert!(client.schema_by_id(1).await.unwrap_err().is_temporary());
        assert!(started.elapsed() >= Duration::from_secs(2));

        let mut capped_cfg = test_config(&base);
        capped_cfg.retry_max_backoff = Duration::from_millis(200);
        let capped = HttpSchemaRegistry::new(capped_cfg, None).unwrap();
        let capped_start = tokio::time::Instant::now();
        assert!(capped.schema_by_id(2).await.unwrap_err().is_temporary());
        assert!(capped_start.elapsed() < Duration::from_secs(2));

        assert!(matches!(
            client.schema_by_id(99).await,
            Err(SchemaRegistryError::Fatal {
                kind: RegistryErrorKind::Unauthorized,
                ..
            })
        ));
        assert_eq!(hits.load(Ordering::Relaxed), 7);
        server.abort();
    }

    #[tokio::test]
    async fn bounded_response_rejects_oversized_content_length_and_stream() {
        let big_body = vec![b'a'; 256];
        let (base, _, server) =
            spawn_mock_server(move |_| MockResponse::json(200, big_body.clone())).await;
        let mut cfg = test_config(&base);
        cfg.max_response_bytes = 128;
        cfg.max_schema_bytes = 64;
        let client = HttpSchemaRegistry::new(cfg, None).unwrap();
        let err = client.schema_by_id(1).await.unwrap_err();
        assert!(matches!(
            err,
            SchemaRegistryError::Fatal {
                kind: RegistryErrorKind::ResponseTooLarge,
                ..
            }
        ));
        server.abort();
    }

    #[tokio::test]
    async fn single_flight_coalesces_concurrent_misses() {
        let (base, hits, server) = spawn_mock_server(|_| {
            MockResponse::json(200, br#"{"schema":"{\"type\":\"object\"}"}"#)
                .slow(Duration::from_millis(100))
        })
        .await;
        let client = HttpSchemaRegistry::new(test_config(&base), None).unwrap();
        let mut tasks = Vec::new();
        for _ in 0..10 {
            let client = client.clone();
            tasks.push(tokio::spawn(async move { client.schema_by_id(42).await }));
        }
        for task in tasks {
            assert!(task.await.unwrap().is_ok());
        }
        assert_eq!(hits.load(Ordering::Relaxed), 1);
        server.abort();
    }

    #[tokio::test]
    async fn lru_enforces_entry_and_byte_limits() {
        let (base, hits, server) = spawn_mock_server(|_| {
            MockResponse::json(
                200,
                br#"{"schema":"{\"type\":\"record\",\"name\":\"E\",\"fields\":[]}"}"#,
            )
        })
        .await;
        let mut cfg = test_config(&base);
        cfg.cache_max_entries = 2;
        cfg.cache_max_bytes = 200;
        let client = HttpSchemaRegistry::new(cfg, None).unwrap();
        for id in [1, 2, 1, 3] {
            assert!(client.schema_by_id(id).await.is_ok());
        }
        assert_eq!(client.cached_entries().0, 2);
        // ID 2 вытеснен по ёмкости/байтам: следующий запрос снова идёт в HTTP (4-й miss).
        assert!(client.schema_by_id(2).await.is_ok());
        assert_eq!(hits.load(Ordering::Relaxed), 4);
        server.abort();
    }

    #[tokio::test]
    async fn resolves_transitive_references_and_stops_cycles() {
        let (base, hits, server) = spawn_mock_server(|req| match req.path.as_str() {
            "/schemas/ids/10" => MockResponse::json(
                200,
                br#"{"schemaType":"PROTOBUF","schema":"import \"a.proto\"; message Root {}","references":[{"name":"a.proto","subject":"a","version":1}]}"#,
            ),
            "/subjects/a/versions/1" => MockResponse::json(
                200,
                br#"{"id":11,"subject":"a","version":1,"schemaType":"PROTOBUF","schema":"import \"b.proto\"; message A {}","references":[{"name":"b.proto","subject":"b","version":1}]}"#,
            ),
            "/subjects/b/versions/1" => MockResponse::json(
                200,
                br#"{"id":12,"subject":"b","version":1,"schemaType":"PROTOBUF","schema":"import \"a.proto\"; message B {}","references":[{"name":"a.proto","subject":"a","version":1}]}"#,
            ),
            _ => MockResponse::json(404, b"{}"),
        })
        .await;
        let client = HttpSchemaRegistry::new(test_config(&base), None).unwrap();
        let root = client.schema_by_id(10).await.unwrap();
        let refs = client.resolve_references(&root).await.unwrap();
        assert_eq!(refs.len(), 2);
        assert_eq!(refs[0].0, "a.proto");
        assert_eq!(refs[1].0, "b.proto");
        assert_eq!(hits.load(Ordering::Relaxed), 3);

        let mut shallow = test_config(&base);
        shallow.max_reference_depth = 1;
        let shallow_client = HttpSchemaRegistry::new(shallow, None).unwrap();
        assert!(matches!(
            shallow_client.resolve_references(&root).await,
            Err(SchemaRegistryError::InvalidSchema { .. })
        ));
        server.abort();
    }

    #[tokio::test]
    async fn invalid_json_is_fatal_and_unknown_type_is_invalid_schema() {
        let (base, _, server) = spawn_mock_server(|req| match req.path.as_str() {
            "/schemas/ids/1" => MockResponse::json(200, b"not-json"),
            _ => MockResponse::json(200, br#"{"schemaType":"THRIFT","schema":"struct X {}"}"#),
        })
        .await;
        let client = HttpSchemaRegistry::new(test_config(&base), None).unwrap();
        assert!(client.schema_by_id(1).await.unwrap_err().is_fatal());
        assert!(matches!(
            client.schema_by_id(2).await,
            Err(SchemaRegistryError::InvalidSchema { .. })
        ));
        server.abort();
    }

    #[tokio::test]
    async fn single_flight_cancellation_removes_key_and_aborts_http() {
        let (base, hits, server) = spawn_mock_server(|req| match req.path.as_str() {
            "/schemas/ids/42" => MockResponse::json(200, br#"{"schema":"{\"type\":\"object\"}"}"#)
                .slow(Duration::from_secs(30)),
            "/schemas/ids/43" => MockResponse::json(200, br#"{"schema":"{\"type\":\"object\"}"}"#),
            _ => MockResponse::json(404, b"{}"),
        })
        .await;
        let mut cfg = test_config(&base);
        cfg.request_timeout = Duration::from_secs(60);
        let client = HttpSchemaRegistry::new(cfg, None).unwrap();

        let first = {
            let client = client.clone();
            tokio::spawn(async move { client.schema_by_id(42).await })
        };
        let second = {
            let client = client.clone();
            tokio::spawn(async move { client.schema_by_id(42).await })
        };
        tokio::time::timeout(Duration::from_secs(3), async {
            while hits.load(Ordering::Relaxed) == 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("HTTP-запрос должен начаться");
        first.abort();
        second.abort();
        let _ = first.await;
        let _ = second.await;

        tokio::time::timeout(Duration::from_secs(3), async {
            while !client
                .inner
                .inflight
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .is_empty()
            {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("после отмены всех waiters ключ inflight должен удаляться");

        // Клиент остаётся работоспособным: новый ключ обслуживается без зависания.
        assert!(client.schema_by_id(43).await.is_ok());
        assert_eq!(hits.load(Ordering::Relaxed), 2);
        server.abort();
    }

    #[tokio::test]
    async fn cancelled_single_flight_does_not_fail_immediate_same_key_caller() {
        let (base, hits, server) = spawn_mock_server(|_| {
            MockResponse::json(200, br#"{"schema":"{\"type\":\"object\"}"}"#)
                .slow(Duration::from_millis(50))
        })
        .await;
        let mut cfg = test_config(&base);
        cfg.request_timeout = Duration::from_secs(60);
        let client = HttpSchemaRegistry::new(cfg, None).unwrap();

        let waiter = {
            let client = client.clone();
            tokio::spawn(async move { client.schema_by_id(77).await })
        };
        tokio::time::timeout(Duration::from_secs(3), async {
            while hits.load(Ordering::Relaxed) == 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("первый HTTP-запрос должен начаться");
        // Отменяем последнего waiter и сразу же запрашиваем тот же ключ: запрос не должен
        // присоединиться к отменяемой задаче и получить Fatal из-за закрытого oneshot.
        waiter.abort();
        let next = {
            let client = client.clone();
            tokio::spawn(async move { client.schema_by_id(77).await })
        };
        let _ = waiter.await;
        let schema = next
            .await
            .expect("задача нового caller не должна паниковать")
            .expect("новый caller того же ключа обязан выполнить отдельный fetch без Fatal");
        assert_eq!(schema.id, SchemaId(77));
        assert_eq!(hits.load(Ordering::Relaxed), 2);
        server.abort();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_join_at_last_waiter_drop_is_atomic() {
        for _ in 0..128 {
            let task = tokio::spawn(std::future::pending::<()>());
            let shared =
                futures_util::future::pending::<Result<Arc<RegistrySchema>, SchemaRegistryError>>()
                    .boxed()
                    .shared();
            let entry = InflightShared::new_for_test(1, shared, task.abort_handle());
            let first = entry.try_waiter().expect("первый waiter регистрируется");
            let barrier = Arc::new(std::sync::Barrier::new(2));
            let dropper = {
                let barrier = Arc::clone(&barrier);
                std::thread::spawn(move || {
                    barrier.wait();
                    drop(first);
                })
            };
            barrier.wait();
            let second = entry.try_waiter();
            dropper.join().unwrap();

            if let Some(second) = second {
                // Join произошёл линеаризуемо до отмены последнего waiter: задача жива.
                tokio::task::yield_now().await;
                assert!(
                    !task.is_finished(),
                    "задача не должна прерываться, пока зарегистрирован новый waiter"
                );
                drop(second);
            } else {
                // Отмена последнего waiter произошла первой: поздний join отклонён, задача прервана.
                assert!(
                    tokio::time::timeout(Duration::from_secs(1), task)
                        .await
                        .unwrap()
                        .unwrap_err()
                        .is_cancelled()
                );
            }
        }
    }

    #[tokio::test]
    async fn negative_lru_accounts_subject_heap_bytes() {
        let (base, hits, server) =
            spawn_mock_server(|_| MockResponse::json(404, br#"{"error_code":40402}"#)).await;
        let mut cfg = test_config(&base);
        cfg.cache_max_entries = 16;
        cfg.cache_max_bytes = std::mem::size_of::<CacheKey>() + 60;
        let client = HttpSchemaRegistry::new(cfg, None).unwrap();

        let long_subject = "s".repeat(256);
        for _ in 0..2 {
            assert!(matches!(
                client.schema_by_subject_version(&long_subject, 1).await,
                Err(SchemaRegistryError::NotFound { .. })
            ));
        }
        assert_eq!(
            hits.load(Ordering::Relaxed),
            2,
            "длинный negative subject превышает байтовый лимит и не должен кэшироваться"
        );

        assert!(client.schema_by_subject_version("short", 1).await.is_err());
        assert!(client.schema_by_subject_version("short", 1).await.is_err());
        assert_eq!(
            hits.load(Ordering::Relaxed),
            3,
            "короткий negative subject помещается в лимит и кэшируется"
        );

        // Две записи по 40 байт heap не помещаются одновременно в 60 байт сверх struct:
        // вторая вытесняет первую.
        let subject_a = "a".repeat(40);
        let subject_b = "b".repeat(40);
        let _ = client.schema_by_subject_version(&subject_a, 1).await;
        let _ = client.schema_by_subject_version(&subject_b, 1).await;
        let _ = client.schema_by_subject_version(&subject_a, 1).await;
        assert_eq!(hits.load(Ordering::Relaxed), 6);
        server.abort();
    }

    #[cfg(feature = "kafka")]
    #[test]
    fn metrics_render_fixed_labels_and_custom_ca_is_validated() {
        let pull_stats = Arc::new(crate::KafkaPullStats::default());
        let metrics = KafkaMetrics::new(pull_stats);
        assert!(metrics.schema_registry_stats().is_none());
        let stats = metrics.enable_schema_registry();
        stats.record_http_attempt(
            SchemaRegistryOperation::SchemaById,
            SchemaRegistryResult::Success,
            Duration::from_millis(7),
        );
        stats.record_cache_hit(SchemaRegistryCache::SchemaId);
        stats.record_unknown_schema();
        stats.record_wire_decode_error(WireDecodeErrorReason::BadMagic);
        let mut rendered = String::new();
        MetricsCollector::collect(&metrics, &mut rendered);
        assert!(rendered.contains(
            "rouse_kafka_schema_registry_requests_total{operation=\"schema_by_id\",result=\"success\"} 1\n"
        ));
        assert!(rendered.contains(
            "rouse_kafka_schema_registry_request_duration_seconds_bucket{operation=\"schema_by_id\",result=\"success\",le=\"0.01\"} 1\n"
        ));
        assert!(rendered.contains(
            "rouse_kafka_schema_registry_request_duration_seconds_bucket{operation=\"schema_by_id\",result=\"success\",le=\"+Inf\"} 1\n"
        ));
        assert!(rendered.contains(
            "rouse_kafka_schema_registry_wire_decode_errors_total{reason=\"bad_magic\"} 1\n"
        ));
        assert!(!rendered.contains("schema_id=\""));

        let cfg = KafkaSchemaRegistryConfig {
            ca_pem: Some("not a pem".into()),
            ..KafkaSchemaRegistryConfig::default()
        };
        assert!(HttpSchemaRegistry::new(cfg, None).is_err());
    }

    #[tokio::test]
    async fn positive_cache_ttl_default_expiry_and_lookup_at_boundary() {
        assert_eq!(
            KafkaSchemaRegistryConfig::default().cache_ttl,
            Duration::from_secs(3_600)
        );
        let (url, hits, handle) = spawn_mock_server(|req| {
            assert_eq!(req.path, "/schemas/ids/7");
            MockResponse::json(200, br#"{"schema":"{\"type\":\"object\"}"}"#)
        })
        .await;
        let cfg = test_config(&url);
        assert_eq!(cfg.cache_ttl, Duration::from_secs(3_600));
        let client = HttpSchemaRegistry::new(cfg, None).unwrap();

        client.schema_by_id(7).await.unwrap();
        client.schema_by_id(7).await.unwrap();
        assert_eq!(
            hits.load(Ordering::Relaxed),
            1,
            "попадание до TTL не делает GET"
        );
        assert_eq!(client.cached_entries(), (1, 0));

        let key = CacheKey::SchemaId(7);
        let now = Instant::now();
        assert!(
            client
                .inner
                .cache_lookup_at(&key, now + Duration::from_secs(3_599))
                .is_some()
        );
        // Ровно на границе TTL запись считается просроченной и удаляется из LRU.
        assert!(
            client
                .inner
                .cache_lookup_at(&key, now + Duration::from_secs(3_600))
                .is_none()
        );
        assert_eq!(client.cached_entries(), (0, 0));

        // Просроченный ключ делает ровно один повторный GET и обновляет срок жизни.
        client.schema_by_id(7).await.unwrap();
        assert_eq!(hits.load(Ordering::Relaxed), 2);
        client.schema_by_id(7).await.unwrap();
        assert_eq!(hits.load(Ordering::Relaxed), 2);
        handle.abort();
    }

    #[tokio::test]
    async fn positive_cache_ttl_zero_never_expires_even_after_long_shift() {
        let (url, hits, handle) = spawn_mock_server(|_| {
            MockResponse::json(200, br#"{"schema":"{\"type\":\"object\"}"}"#)
        })
        .await;
        let mut cfg = test_config(&url);
        cfg.cache_ttl = Duration::ZERO;
        let client = HttpSchemaRegistry::new(cfg, None).unwrap();

        client.schema_by_id(7).await.unwrap();
        assert_eq!(hits.load(Ordering::Relaxed), 1);
        // Отматываем монотонное время загрузки на 10 лет назад.
        {
            let mut cache = client
                .inner
                .cache
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            let entry = cache
                .lru
                .get_mut(&CacheKey::SchemaId(7))
                .expect("запись в кэше");
            if let CachedValue::Found { loaded_at, .. } = &mut entry.value {
                *loaded_at = Instant::now() - Duration::from_secs(10 * 365 * 24 * 3_600);
            } else {
                panic!("ожидался положительный кэш");
            }
        }
        client.schema_by_id(7).await.unwrap();
        assert_eq!(
            hits.load(Ordering::Relaxed),
            1,
            "при cache_ttl = 0 запись не должна истекать по времени"
        );
        handle.abort();
    }

    #[tokio::test]
    async fn positive_cache_single_flight_coalesces_parallel_callers_after_ttl_expiry() {
        let (url, hits, handle) = spawn_mock_server(|_| {
            MockResponse::json(200, br#"{"schema":"{\"type\":\"object\"}"}"#)
                .slow(Duration::from_millis(60))
        })
        .await;
        let cfg = test_config(&url);
        let client = HttpSchemaRegistry::new(cfg, None).unwrap();

        // Прогреваем кэш, затем мгновенно делаем запись просроченной без реального сна.
        client.schema_by_id(9).await.unwrap();
        assert_eq!(hits.load(Ordering::Relaxed), 1);
        {
            let mut cache = client
                .inner
                .cache
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            let entry = cache
                .lru
                .get_mut(&CacheKey::SchemaId(9))
                .expect("запись в кэше");
            if let CachedValue::Found { loaded_at, .. } = &mut entry.value {
                *loaded_at = Instant::now() - Duration::from_secs(7_200);
            }
        }

        let mut tasks = Vec::new();
        for _ in 0..20 {
            let c = client.clone();
            tasks.push(tokio::spawn(async move { c.schema_by_id(9).await }));
        }
        for task in tasks {
            task.await.unwrap().unwrap();
        }
        assert_eq!(
            hits.load(Ordering::Relaxed),
            2,
            "после истечения TTL 20 параллельных вызовов должны дать ровно 1 HTTP GET"
        );
        client.schema_by_id(9).await.unwrap();
        assert_eq!(hits.load(Ordering::Relaxed), 2);
        handle.abort();
    }
}
