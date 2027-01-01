//! Маршрутизация батчей по [`RouteSnapshot`] и адаптивная балансировка неоднородных узлов.
//!
//! - Без `@N` выбирается `default_pool` либо (при явном `ShardPolicy::Hash`) виртуальный бакет
//!   `XXH3-64` от канонического ключа колонок.
//! - С `@N` выбирается строго явный `shards[N]` без скрытого `N % S`; неизвестный `N` —
//!   ошибка [`RouteError::UnknownShard`].
//! - Внутри пула работает Smooth Weighted Round-Robin поверх `NodeFeedback::effective_weight`
//!   с anti-flapping гистерезисом, per-node семафором `max_in_flight`, bounded-очередью,
//!   circuit breaker с half-open пробой и малым exploration-трафиком.
//! - [`RouteHandle`] закрепляет физический пул за батчом на время всех повторных попыток:
//!   горячая смена `RouteSnapshot` перенаправляет новые батчи, а старые in-flight завершаются
//!   на прежнем маршруте.

mod key;
mod node;
mod pool;
pub mod sim;

pub use key::{extract_arrow_shard_key, extract_ipc_shard_key, resolve_ipc_uniform_shard};
pub use node::{CircuitBreakerConfig, CircuitState, NodeMetricsSnapshot, WeightHysteresis};

use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, RwLock};
use std::time::Duration;

use rouse_core::{
    BalancePolicy, BatchMetadata, BundleHash, Compression, DeliveryAck, Generation,
    MissingHashKeyPolicy, PayloadFormat, PinnedRoute, PoolConfig, ReplicaConfig, RequestOutcome,
    RouteError, RouteSnapshot, RouteTarget, ShardPolicy, SnapshotStore,
};
use serde::Serialize;
use thiserror::Error;
use tokio_util::sync::CancellationToken;

use crate::ch_http::{ClickHouseHttpConfig, ClickHouseHttpEgress};
use crate::edge::{AutoEgress, EdgeEgressConfig};
use crate::egress::{Egress, EgressBatch, EgressError};
use node::{NodeFailureKind, NodeRuntime};
use pool::PoolRuntime;

const MAX_CACHED_POOLS: usize = 256;
const KEEP_GENERATIONS: u64 = 2;

/// Object-safe обёртка над [`Egress`] для хранения клиентов реплик за `Arc`.
///
/// Позволяет комбинировать в одном пуле `ClickHouseHttpEgress`, `AutoEgress` и тестовые
/// реализации без изменения RPITIT-контракта [`Egress`].
pub trait DynEgress: Send + Sync {
    /// Отправляет батч в виде boxed future.
    fn send_boxed<'a>(
        &'a self,
        batch: EgressBatch,
    ) -> Pin<Box<dyn Future<Output = Result<DeliveryAck, EgressError>> + Send + 'a>>;
}

impl<T: Egress + ?Sized> DynEgress for T {
    fn send_boxed<'a>(
        &'a self,
        batch: EgressBatch,
    ) -> Pin<Box<dyn Future<Output = Result<DeliveryAck, EgressError>> + Send + 'a>> {
        Box::pin(self.send(batch))
    }
}

/// Фабрика egress-клиента для конкретной реплики пула.
pub type ReplicaClientFactory =
    dyn Fn(&ReplicaConfig, usize) -> Result<Arc<dyn DynEgress>, EgressError> + Send + Sync;

/// Способ создания egress-клиента для узлов пула.
#[derive(Debug, Clone)]
pub enum ReplicaClientConfig {
    /// Прямой HTTP в ClickHouse (поле `url` шаблона заменяется на `ReplicaConfig.endpoint`).
    DirectHttp(ClickHouseHttpConfig),
    /// Автовыбор Rouse Edge / direct HTTP по capability discovery.
    AutoEdge(Box<EdgeEgressConfig>),
}

/// Настройки маршрутизатора и балансировщика.
#[derive(Debug, Clone)]
pub struct RouterConfig {
    /// Параметры адаптивных весов на основе EWMA.
    pub balance: BalancePolicy,
    /// Параметры circuit breaker.
    pub circuit_breaker: CircuitBreakerConfig,
    /// Anti-flapping гистерезис весов.
    pub hysteresis: WeightHysteresis,
    /// Максимум ожидающих батчей в очереди одного узла сверх `max_in_flight`.
    pub max_queued_per_node: usize,
    /// Максимальное время ожидания свободного слота в очереди узла.
    pub queue_wait_timeout: Duration,
    /// Доля exploration-трафика `[0, 1]` для равномерного опроса живых узлов.
    pub exploration_rate: f64,
    /// Рекомендуемый `Retry-After` при переполнении всех узлов пула.
    pub pool_retry_after: Duration,
    /// Переполнять ли выбранную перегруженную реплику на другие свободные узлы того же пула.
    /// Если `false`, батч ждёт/повторяется только на выбранном SWRR-узле (как в Go-эталоне).
    pub allow_pool_overflow: bool,
    /// Шаблон создания egress-клиента реплики.
    pub replica_client: ReplicaClientConfig,
}

impl Default for RouterConfig {
    fn default() -> Self {
        Self {
            balance: BalancePolicy::default(),
            circuit_breaker: CircuitBreakerConfig::default(),
            hysteresis: WeightHysteresis::default(),
            max_queued_per_node: 8,
            queue_wait_timeout: Duration::from_millis(50),
            exploration_rate: 0.02,
            pool_retry_after: Duration::from_millis(100),
            allow_pool_overflow: true,
            replica_client: ReplicaClientConfig::DirectHttp(ClickHouseHttpConfig::new(
                "http://127.0.0.1:8123",
                "default",
                "",
            )),
        }
    }
}

/// Ошибки разрешения маршрута и подготовки клиентов.
#[derive(Debug, Error)]
pub enum RouterError {
    /// Ошибка валидации или разрешения маршрута.
    #[error(transparent)]
    Route(#[from] RouteError),
    /// Не удалось извлечь канонический shard-ключ из колонок батча.
    #[error("некорректный shard-ключ колонки {column:?}: {reason}")]
    InvalidShardKey {
        /// Колонка.
        column: String,
        /// Причина.
        reason: String,
    },
    /// Строки Arrow-батча содержат ключи, отображающиеся в разные физические пулы.
    #[error(
        "смешанные shard-ключи в потоке {stream:?}: строка 0 в пул {first_pool:?}, строка {row} в пул {row_pool:?}"
    )]
    MixedShardKeys {
        /// Логический поток.
        stream: String,
        /// Пул первой строки.
        first_pool: String,
        /// Индекс первой конфликтующей строки.
        row: usize,
        /// Пул конфликтующей строки.
        row_pool: String,
    },
    /// Не удалось создать egress-клиента для реплики.
    #[error("ошибка создания egress-клиента реплики: {0}")]
    Client(String),
    /// Снэпшот, в котором был принят батч без `pinned_route`, уже вытеснен из истории.
    ///
    /// Батч нельзя молча отправлять по новому маршруту или в DLQ — он остаётся Pending.
    #[error(
        "снэпшот маршрута gen={generation:?} hash={bundle_hash} недоступен для старой WAL-записи"
    )]
    RouteSnapshotUnavailable {
        /// Поколение маршрутов из метаданных WAL.
        generation: Generation,
        /// Хеш бандла конфигурации из метаданных WAL.
        bundle_hash: BundleHash,
    },
}

impl From<RouterError> for EgressError {
    fn from(err: RouterError) -> Self {
        // Ошибка маршрута/ключа является постоянной для конкретного батча: повтор без смены
        // конфигурации не поможет, поэтому `DeliveryLoop` переводит её в DLQ с диагностикой.
        Self::Config(err.to_string())
    }
}

impl RouterError {
    /// Преобразует ошибку маршрутизации в диагностируемую причину DLQ.
    pub fn into_dlq_reason(self) -> rouse_store::DlqReason {
        let (category, message) = match &self {
            Self::Route(RouteError::MissingShardKey(_)) => {
                ("shard_key".to_owned(), self.to_string())
            }
            Self::Route(err) => ("route".to_owned(), err.to_string()),
            Self::InvalidShardKey { .. } => ("shard_key".to_owned(), self.to_string()),
            Self::MixedShardKeys { .. } => ("mixed_shard_keys".to_owned(), self.to_string()),
            Self::Client(msg) => ("egress_config".to_owned(), msg.clone()),
            Self::RouteSnapshotUnavailable { .. } => {
                ("route_snapshot".to_owned(), self.to_string())
            }
        };
        rouse_store::DlqReason {
            category,
            http_status: None,
            clickhouse_code: None,
            message,
        }
    }
}

/// Закреплённый за батчом маршрут: удерживает выбранный физический пул при горячем reload.
#[derive(Clone)]
pub struct RouteHandle {
    /// Логический поток без суффикса `@N`.
    pub stream: String,
    /// Идентификатор выбранного пула.
    pub pool_id: String,
    /// Виртуальный бакет при hash-политике.
    pub bucket: Option<u32>,
    pool: Arc<PoolRuntime>,
}

impl RouteHandle {
    /// Возвращает явно заданное сжатие выбранного пула (включая `Compression::None`).
    pub fn compression(&self) -> Compression {
        self.pool.config.compression
    }
}

/// Разрешает и фиксирует маршрут батча на admission (до записи в WAL).
///
/// Для `ShardPolicy::Hash` проверяет однородность всех строк Arrow IPC по целевому пулу
/// и возвращает закреплённый `PinnedRoute` с конфигурацией пула на момент приёма.
pub fn resolve_pinned_route(
    routes: &RouteSnapshot,
    metadata: &BatchMetadata,
    payload: &[u8],
) -> Result<PinnedRoute, RouterError> {
    let (stream, target) = normalize_stream_target(&metadata.stream, metadata.target)?;
    let route = routes
        .streams
        .get(stream)
        .ok_or_else(|| RouteError::UnknownStream(stream.to_owned()))?;
    let (pool_id, bucket) = match target {
        RouteTarget::Shard(shard) => {
            let pool_id = route
                .shards
                .get(&shard)
                .ok_or_else(|| RouteError::UnknownShard {
                    stream: stream.to_owned(),
                    shard,
                })?;
            (pool_id.clone(), None)
        }
        RouteTarget::DefaultPool => match &route.policy {
            ShardPolicy::Explicit => (route.default_pool.clone(), None),
            ShardPolicy::Hash {
                key_columns,
                bucket_count,
                bucket_to_pool,
                missing_key,
            } => {
                let extracted = if metadata.format == PayloadFormat::ArrowIpc && !payload.is_empty()
                {
                    resolve_ipc_uniform_shard(
                        stream,
                        payload,
                        key_columns,
                        *bucket_count,
                        bucket_to_pool,
                    )
                    .map(|(_, bucket)| bucket)
                } else {
                    Err(RouteError::MissingShardKey(key_columns.join(",")).into())
                };
                match extracted {
                    Ok(bucket) => {
                        let pool_id =
                            bucket_to_pool
                                .get(&bucket)
                                .ok_or(RouteError::InvalidHashPolicy {
                                    stream: stream.to_owned(),
                                    reason: "в bucket_to_pool отсутствует бакет",
                                })?;
                        (pool_id.clone(), Some(bucket))
                    }
                    Err(RouterError::Route(RouteError::MissingShardKey(_)))
                        if *missing_key == MissingHashKeyPolicy::FallbackToDefault =>
                    {
                        (route.default_pool.clone(), None)
                    }
                    Err(err) => return Err(err),
                }
            }
        },
    };
    let pool = route
        .pools
        .get(&pool_id)
        .cloned()
        .ok_or_else(|| RouteError::UnknownPool {
            stream: stream.to_owned(),
            pool: pool_id.clone(),
        })?;
    Ok(PinnedRoute {
        pool_id,
        bucket,
        pool,
    })
}

impl std::fmt::Debug for RouteHandle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RouteHandle")
            .field("stream", &self.stream)
            .field("pool_id", &self.pool_id)
            .field("bucket", &self.bucket)
            .field("replicas", &self.pool.config.replicas)
            .finish()
    }
}

struct CachedPool {
    pool: Arc<PoolRuntime>,
    last_generation: u64,
}

/// Метрики одного пула для экспорта.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct PoolMetricsSnapshot {
    /// Логический поток.
    pub stream: String,
    /// Идентификатор пула.
    pub pool_id: String,
    /// Состояние реплик.
    pub replicas: Vec<NodeMetricsSnapshot>,
}

/// Снимок состояния балансировщика для Prometheus/OTLP.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct RouterMetricsSnapshot {
    /// Поколение активного `RouteSnapshot`.
    pub route_generation: u64,
    /// Активные пулы.
    pub pools: Vec<PoolMetricsSnapshot>,
}

/// Маршрутизатор поверх атомарного [`SnapshotStore`] с адаптивным выбором реплик.
pub struct Router {
    store: Arc<SnapshotStore>,
    config: RouterConfig,
    client_factory: Arc<ReplicaClientFactory>,
    pools: RwLock<HashMap<(String, String), CachedPool>>,
    cancel: CancellationToken,
    seed: AtomicU64,
    /// HTTP-клиент пробников `GET /ping` (создаётся лениво только при первом пробнике).
    probe_client: std::sync::OnceLock<reqwest::Client>,
}

impl Router {
    /// Создаёт маршрутизатор со стандартной фабрикой `ClickHouseHttpEgress` / `AutoEgress`.
    pub fn new(store: Arc<SnapshotStore>, config: RouterConfig) -> Self {
        let cancel = CancellationToken::new();
        let factory = build_default_factory(config.replica_client.clone(), cancel.clone());
        Self::with_parts(store, config, Arc::new(factory), cancel)
    }

    /// Создаёт маршрутизатор с пользовательской фабрикой клиентов (например, для тестов).
    pub fn with_client_factory(
        store: Arc<SnapshotStore>,
        config: RouterConfig,
        factory: Arc<ReplicaClientFactory>,
    ) -> Self {
        Self::with_parts(store, config, factory, CancellationToken::new())
    }

    fn with_parts(
        store: Arc<SnapshotStore>,
        config: RouterConfig,
        client_factory: Arc<ReplicaClientFactory>,
        cancel: CancellationToken,
    ) -> Self {
        Self {
            store,
            config,
            client_factory,
            pools: RwLock::new(HashMap::new()),
            cancel,
            seed: AtomicU64::new(0x9E37_79B9_7F4A_7C15),
            probe_client: std::sync::OnceLock::new(),
        }
    }

    /// Лёгкий `GET /ping` к HTTP-эндпоинтам реплик (без INSERT, метрик доставки и учёта в circuit breaker).
    /// Возвращает `true`, если ответила хотя бы одна реплика (состояние пулов выберет её при ретрае).
    pub async fn probe_health(&self) -> bool {
        const PROBE_TIMEOUT: Duration = Duration::from_millis(800);
        const MAX_PROBE_ENDPOINTS: usize = 32;

        let mut endpoints = std::collections::BTreeSet::new();
        {
            let cache = self.pools.read().unwrap_or_else(|e| e.into_inner());
            for entry in cache.values() {
                for node in &entry.pool.nodes {
                    endpoints.insert(node.origin.clone());
                }
            }
        }
        if endpoints.is_empty() {
            let snap = self.snapshot();
            for stream in snap.routes.streams.values() {
                for pool in stream.pools.values() {
                    for replica in &pool.replicas {
                        if let Ok(ep) = rouse_core::normalize_endpoint(&replica.endpoint) {
                            endpoints.insert(ep);
                        }
                    }
                }
            }
        }
        if endpoints.is_empty() {
            return false;
        }
        let auth = match &self.config.replica_client {
            ReplicaClientConfig::DirectHttp(cfg) => {
                Some((cfg.username.clone(), cfg.password.clone()))
            }
            ReplicaClientConfig::AutoEdge(_) => None,
        };
        if self.probe_client.get().is_none()
            && let Ok(client) = reqwest::Client::builder()
                .connect_timeout(PROBE_TIMEOUT)
                .timeout(PROBE_TIMEOUT)
                .build()
        {
            let _ = self.probe_client.set(client);
        }
        let Some(client) = self.probe_client.get() else {
            return false;
        };
        let probes = endpoints
            .into_iter()
            .take(MAX_PROBE_ENDPOINTS)
            .map(|endpoint| {
                let client = client.clone();
                let auth = auth.clone();
                async move {
                    let Some(url) = crate::ch_http::ping_url(&endpoint) else {
                        return false;
                    };
                    let mut req = client.get(url).timeout(PROBE_TIMEOUT);
                    if let Some((user, pass)) = auth {
                        req = req.basic_auth(user, Some(pass));
                    }
                    match req.send().await {
                        Ok(resp) => resp.status().is_success(),
                        Err(_) => false,
                    }
                }
            });
        futures_util::future::join_all(probes)
            .await
            .into_iter()
            .any(|ok| ok)
    }

    /// Останавливает фоновые задачи созданных `AutoEgress` клиентов.
    pub fn shutdown(&self) {
        self.cancel.cancel();
    }

    /// Возвращает активный снимок состояния всех закэшированных пулов.
    pub fn metrics_snapshot(&self) -> RouterMetricsSnapshot {
        let snap = self.store.load();
        let cache = self.pools.read().unwrap_or_else(|e| e.into_inner());
        let mut pools: Vec<PoolMetricsSnapshot> = cache
            .values()
            .filter(|entry| entry.last_generation + KEEP_GENERATIONS >= snap.routes.generation.0)
            .map(|entry| PoolMetricsSnapshot {
                stream: entry.pool.stream.clone(),
                pool_id: entry.pool.pool_id.clone(),
                replicas: entry.pool.nodes.iter().map(|n| n.metrics()).collect(),
            })
            .collect();
        pools.sort_by(|a, b| (&a.stream, &a.pool_id).cmp(&(&b.stream, &b.pool_id)));
        RouterMetricsSnapshot {
            route_generation: snap.routes.generation.0,
            pools,
        }
    }

    /// Разрешает маршрут `(stream, target, shard_key)` в закреплённый [`RouteHandle`].
    ///
    /// Если `target == DefaultPool`, а `stream` содержит суффикс `@N`, суффикс разбирается
    /// как явная цель `Shard(N)`.
    pub fn resolve(
        &self,
        stream: &str,
        target: RouteTarget,
        shard_key: Option<&[u8]>,
    ) -> Result<RouteHandle, RouterError> {
        let (stream, target) = normalize_stream_target(stream, target)?;
        let snap = self.store.load();
        let resolved = snap.routes.resolve_with_key(stream, target, shard_key)?;
        let pool = self.get_or_build_pool(
            stream,
            resolved.pool_id,
            resolved.pool,
            snap.routes.generation.0,
        )?;
        Ok(RouteHandle {
            stream: stream.to_owned(),
            pool_id: resolved.pool_id.to_owned(),
            bucket: resolved.bucket,
            pool,
        })
    }

    /// Возвращает актуальный активный снапшот маршрутов и схем (`Arc` без блокировок).
    pub fn snapshot(&self) -> std::sync::Arc<rouse_core::RuntimeSnapshot> {
        self.store.load_full()
    }

    /// Проверяет наличие потока (без суффикса `@N`) в текущем живом снапшоте маршрутов.
    ///
    /// Не смотрит в `pinned_route` из WAL, закэшированные пулы или закреплённые старые
    /// поколения снапшотов: удалённый из активного конфига маршрут сразу даёт `false`.
    pub fn has_live_stream(&self, stream: &str) -> bool {
        self.store.load().routes.streams.contains_key(stream)
    }

    /// Разрешает маршрут батча по закреплённому `pinned_route` из WAL или по снэпшоту
    /// исходного поколения (для legacy-записей без `pinned_route`).
    pub fn resolve_batch(
        &self,
        metadata: &BatchMetadata,
        payload: &[u8],
    ) -> Result<RouteHandle, RouterError> {
        let (stream, _) = normalize_stream_target(&metadata.stream, metadata.target)?;
        if let Some(pinned) = &metadata.pinned_route {
            let pool = self.get_or_build_pool(
                stream,
                &pinned.pool_id,
                &pinned.pool,
                metadata.route_generation.0,
            )?;
            return Ok(RouteHandle {
                stream: stream.to_owned(),
                pool_id: pinned.pool_id.clone(),
                bucket: pinned.bucket,
                pool,
            });
        }
        // Для записей с явными (generation, bundle_hash), но без pinned_route молчаливый
        // fallback на активный снэпшот запрещён: батч должен остаться Pending с диагностикой.
        let snap = if metadata.route_generation != Generation(0)
            && metadata.bundle_hash != BundleHash::ZERO
        {
            self.store
                .load_pinned(metadata.route_generation, metadata.bundle_hash)
                .ok_or(RouterError::RouteSnapshotUnavailable {
                    generation: metadata.route_generation,
                    bundle_hash: metadata.bundle_hash,
                })?
        } else {
            self.store.load_full()
        };
        let pinned = resolve_pinned_route(&snap.routes, metadata, payload)?;
        let pool = self.get_or_build_pool(
            stream,
            &pinned.pool_id,
            &pinned.pool,
            snap.routes.generation.0,
        )?;
        Ok(RouteHandle {
            stream: stream.to_owned(),
            pool_id: pinned.pool_id,
            bucket: pinned.bucket,
            pool,
        })
    }

    /// Отправляет батч по закреплённому маршруту с учётом результата в `NodeFeedback`.
    pub async fn send(
        &self,
        route: &RouteHandle,
        batch: EgressBatch,
    ) -> Result<DeliveryAck, EgressError> {
        #[cfg(feature = "otel")]
        let batch = if batch.trace_pool().is_none() {
            let parent = batch.trace_context().cloned();
            batch.with_trace(parent, Some(route.pool_id.clone()))
        } else {
            batch
        };
        let guard = route
            .pool
            .acquire(&self.config, &self.cancel)
            .await
            .ok_or_else(|| EgressError::Backpressure {
                retry_after: route.pool.pool_retry_after(&self.config),
                reason: format!(
                    "пул {}::{} перегружен или все реплики временно недоступны",
                    route.stream, route.pool_id
                ),
            })?;
        let node = Arc::clone(guard.node());
        let bytes = batch.payload.len() as u64;
        match node.egress.send_boxed(batch).await {
            Ok(ack) => {
                let outcome = RequestOutcome::Success {
                    service_ns: guard.service_ns(),
                    bytes,
                    queue_delay_ns: guard.queue_delay_ns(),
                };
                guard.complete(outcome, None);
                Ok(ack)
            }
            Err(err) => {
                match &err {
                    EgressError::Transient(_) => {
                        guard.complete(RequestOutcome::Failure, Some(NodeFailureKind::Transport))
                    }
                    EgressError::Backpressure { .. } => {
                        guard.complete(RequestOutcome::Failure, Some(NodeFailureKind::Overload))
                    }
                    EgressError::Permanent { .. }
                    | EgressError::Config(_)
                    | EgressError::Cancelled => {
                        // Ошибка конкретного route/запроса не блокирует origin для других route.
                    }
                }
                Err(err)
            }
        }
    }

    fn get_or_build_pool(
        &self,
        stream: &str,
        pool_id: &str,
        config: &PoolConfig,
        generation: u64,
    ) -> Result<Arc<PoolRuntime>, RouterError> {
        let key = (stream.to_owned(), pool_id.to_owned());
        {
            let mut cache = self.pools.write().unwrap_or_else(|e| e.into_inner());
            if let Some(entry) = cache.get_mut(&key)
                && entry.pool.config == *config
            {
                entry.last_generation = generation;
                return Ok(Arc::clone(&entry.pool));
            }
            if cache.len() >= MAX_CACHED_POOLS {
                let min_gen = generation.saturating_sub(KEEP_GENERATIONS);
                cache.retain(|_, entry| entry.last_generation >= min_gen);
            }
            let previous = cache.get(&key).map(|entry| Arc::clone(&entry.pool));
            let mut reused = HashMap::new();
            if let Some(prev) = &previous {
                for node in &prev.nodes {
                    reused.insert(node.origin.clone(), Arc::clone(node));
                }
            }
            let mut nodes = Vec::with_capacity(config.replicas.len());
            for replica in &config.replicas {
                let endpoint = rouse_core::normalize_endpoint(&replica.endpoint)
                    .map_err(|err| RouterError::Client(err.to_string()))?;
                if let Some(existing) = reused.get(&endpoint)
                    && existing.static_weight == replica.weight
                    && existing.max_in_flight == config.max_in_flight
                {
                    nodes.push(Arc::clone(existing));
                    continue;
                }
                let normalized_replica = ReplicaConfig {
                    endpoint: endpoint.clone(),
                    weight: replica.weight,
                };
                let egress = (self.client_factory)(&normalized_replica, config.max_in_flight)
                    .map_err(|err| RouterError::Client(format!("{endpoint}: {err}")))?;
                nodes.push(Arc::new(NodeRuntime::new(
                    endpoint,
                    replica.weight,
                    config.max_in_flight,
                    self.config.max_queued_per_node,
                    egress,
                    self.config.circuit_breaker.clone(),
                )));
            }
            let pool = Arc::new(PoolRuntime::new(
                stream.to_owned(),
                pool_id.to_owned(),
                config.clone(),
                nodes,
                self.seed.fetch_add(1, Ordering::Relaxed),
            ));
            cache.insert(
                key,
                CachedPool {
                    pool: Arc::clone(&pool),
                    last_generation: generation,
                },
            );
            Ok(pool)
        }
    }
}

fn build_default_factory(
    template: ReplicaClientConfig,
    cancel: CancellationToken,
) -> impl Fn(&ReplicaConfig, usize) -> Result<Arc<dyn DynEgress>, EgressError> + Send + Sync {
    move |replica, max_in_flight| {
        let egress: Arc<dyn DynEgress> = match &template {
            ReplicaClientConfig::DirectHttp(base) => {
                let mut cfg = base.clone();
                cfg.url = replica.endpoint.clone();
                cfg.max_concurrency = max_in_flight;
                Arc::new(ClickHouseHttpEgress::new(cfg)?)
            }
            ReplicaClientConfig::AutoEdge(base) => {
                let mut cfg = (**base).clone();
                cfg.origin = replica.endpoint.clone();
                let mut fallback = cfg
                    .fallback
                    .clone()
                    .unwrap_or_else(|| ClickHouseHttpConfig::new(&replica.endpoint, "default", ""));
                fallback.url = replica.endpoint.clone();
                fallback.max_concurrency = max_in_flight;
                cfg.fallback = Some(fallback);
                let edge = AutoEgress::new(cfg)?;
                Arc::new(ManagedAutoEgress::new(edge, cancel.clone()))
            }
        };
        Ok(egress)
    }
}

/// Обёртка над [`AutoEgress`] с жизненным циклом фонового watcher-задачи.
///
/// Watcher удерживает только `Weak<EdgeEgress>` и дочерний токен отмены. При вытеснении узла из
/// кэша или hot reload последний `Arc` клиента освобождается, `Drop` отменяет watcher, и фоновая
/// задача завершается, не удерживая соединение до остановки всего роутера.
struct ManagedAutoEgress {
    inner: Arc<AutoEgress>,
    watcher_cancel: CancellationToken,
}

impl ManagedAutoEgress {
    fn new(inner: Arc<AutoEgress>, router_cancel: CancellationToken) -> Self {
        let weak_edge = Arc::downgrade(inner.edge());
        let watcher_cancel = router_cancel.child_token();
        let watch_token = watcher_cancel.clone();
        tokio::spawn(async move {
            watch_token.cancelled().await;
            if let Some(edge) = weak_edge.upgrade() {
                edge.shutdown().await;
            }
        });
        Self {
            inner,
            watcher_cancel,
        }
    }
}

impl Egress for ManagedAutoEgress {
    async fn send(&self, batch: EgressBatch) -> Result<DeliveryAck, EgressError> {
        self.inner.send(batch).await
    }
}

impl Drop for ManagedAutoEgress {
    fn drop(&mut self) {
        self.watcher_cancel.cancel();
    }
}

/// Разбирает суффикс `@N` в имени потока, если явный `target` не задан.
pub fn normalize_stream_target(
    stream: &str,
    target: RouteTarget,
) -> Result<(&str, RouteTarget), RouteError> {
    if target != RouteTarget::DefaultPool {
        return Ok((stream, target));
    }
    if let Some((base, suffix)) = stream.rsplit_once('@')
        && !base.is_empty()
        && !suffix.is_empty()
        && suffix.bytes().all(|b| b.is_ascii_digit())
    {
        let shard = suffix
            .parse::<u32>()
            .map_err(|_| RouteError::UnknownShard {
                stream: stream.to_owned(),
                shard: u32::MAX,
            })?;
        return Ok((base, RouteTarget::Shard(shard)));
    }
    Ok((stream, target))
}

/// [`Egress`]-адаптер для передачи маршрутизатора в [`crate::delivery::DeliveryLoop`].
pub struct RouterEgress {
    router: Arc<Router>,
}

impl RouterEgress {
    /// Оборачивает общий `Arc<Router>`.
    pub fn new(router: Arc<Router>) -> Self {
        Self { router }
    }

    /// Возвращает ссылку на маршрутизатор.
    pub fn router(&self) -> &Arc<Router> {
        &self.router
    }
}

impl Egress for RouterEgress {
    async fn send(&self, batch: EgressBatch) -> Result<DeliveryAck, EgressError> {
        let route = self
            .router
            .resolve_batch(&batch.metadata, &batch.payload)
            .map_err(EgressError::from)?;
        self.router.send(&route, batch).await
    }

    async fn probe_health(&self) -> bool {
        self.router.probe_health().await
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicU64, Ordering};

    use rouse_core::{
        BundleHash, Compression, Generation, PoolConfig, ReplicaConfig, RouteSnapshot,
        RuntimeSnapshot, SchemaSnapshot, ShardPolicy, StreamRoute,
    };

    use super::*;

    struct CountingEgress {
        calls: Mutex<Vec<String>>,
        in_flight: AtomicU64,
        max_seen: AtomicU64,
    }

    impl Egress for CountingEgress {
        async fn send(&self, batch: EgressBatch) -> Result<DeliveryAck, EgressError> {
            let cur = self.in_flight.fetch_add(1, Ordering::SeqCst) + 1;
            self.max_seen.fetch_max(cur, Ordering::SeqCst);
            tokio::time::sleep(Duration::from_millis(5)).await;
            self.in_flight.fetch_sub(1, Ordering::SeqCst);
            self.calls
                .lock()
                .unwrap()
                .push(batch.metadata.batch_id.to_string());
            Ok(DeliveryAck::delivered(batch.metadata.batch_id, 1))
        }
    }

    fn snapshot_with_streams(streams: Vec<(&str, StreamRoute)>) -> RuntimeSnapshot {
        RuntimeSnapshot {
            generation: Generation::INITIAL,
            bundle_hash: BundleHash::ZERO,
            routes: RouteSnapshot {
                generation: Generation::INITIAL,
                streams: streams
                    .into_iter()
                    .map(|(name, route)| (name.to_owned(), route))
                    .collect(),
            },
            schemas: SchemaSnapshot {
                generation: Generation::INITIAL,
                schemas: BTreeMap::new(),
            },
            transforms: Vec::new(),
            created_at_unix_ms: 0,
        }
    }

    fn stream_route(
        default_pool: &str,
        shards: &[(u32, &str)],
        pools: &[(&str, &str)],
    ) -> StreamRoute {
        StreamRoute {
            storage: rouse_core::StorageBackend::Disk,
            push_schema: None,
            default_pool: default_pool.to_owned(),
            policy: ShardPolicy::Explicit,
            shards: shards.iter().map(|(n, p)| (*n, (*p).to_owned())).collect(),
            pools: pools
                .iter()
                .map(|(id, ep)| {
                    (
                        (*id).to_owned(),
                        PoolConfig {
                            replicas: vec![ReplicaConfig {
                                endpoint: (*ep).to_owned(),
                                weight: 10,
                            }],
                            compression: Compression::None,
                            max_in_flight: 2,
                        },
                    )
                })
                .collect(),
            max_outbox_bytes: None,
            max_pending_batches: None,
            schema_validation: false,
            batching: None,
            durability: None,
        }
    }

    #[test]
    fn pool_construction_normalizes_endpoint_for_http_egress() {
        let store = Arc::new(SnapshotStore::new(snapshot_with_streams(vec![(
            "db.t",
            stream_route("pa", &[], &[("pa", "127.0.0.1")]),
        )])));
        let seen_urls = Arc::new(Mutex::new(Vec::new()));
        let factory_urls = Arc::clone(&seen_urls);
        let factory: Arc<ReplicaClientFactory> = Arc::new(move |replica, _| {
            let egress: Arc<dyn DynEgress> = Arc::new(crate::ch_http::ClickHouseHttpEgress::new(
                crate::ch_http::ClickHouseHttpConfig::new(&replica.endpoint, "default", ""),
            )?);
            factory_urls.lock().unwrap().push(replica.endpoint.clone());
            Ok(egress)
        });
        let router = Router::with_client_factory(store, RouterConfig::default(), factory);
        router
            .resolve("db.t", RouteTarget::DefaultPool, None)
            .expect("короткий endpoint должен нормализоваться в рабочий URL");
        assert_eq!(
            seen_urls.lock().unwrap().as_slice(),
            ["http://127.0.0.1:8123"]
        );
    }

    #[tokio::test]
    async fn hot_reload_redirects_new_batches_and_pins_in_flight_retries() {
        let store = Arc::new(SnapshotStore::new(snapshot_with_streams(vec![(
            "db.t",
            stream_route(
                "pa",
                &[(1, "pb"), (9, "pb")],
                &[("pa", "http://a:8123"), ("pb", "http://b:8123")],
            ),
        )])));
        let clients: Arc<Mutex<HashMap<String, Arc<CountingEgress>>>> =
            Arc::new(Mutex::new(HashMap::new()));
        let factory_clients = Arc::clone(&clients);
        let factory: Arc<ReplicaClientFactory> = Arc::new(move |replica, _| {
            let mut map = factory_clients.lock().unwrap();
            let client = map
                .entry(replica.endpoint.clone())
                .or_insert_with(|| {
                    Arc::new(CountingEgress {
                        calls: Mutex::new(Vec::new()),
                        in_flight: AtomicU64::new(0),
                        max_seen: AtomicU64::new(0),
                    })
                })
                .clone();
            Ok(client)
        });
        let router = Arc::new(Router::with_client_factory(
            Arc::clone(&store),
            RouterConfig {
                max_queued_per_node: 1,
                ..Default::default()
            },
            factory,
        ));
        let egress = RouterEgress::new(Arc::clone(&router));
        let meta = |target| BatchMetadata {
            batch_id: rouse_core::BatchId::new(),
            bundle_hash: BundleHash::ZERO,
            schema_id: rouse_core::SchemaId(1),
            schema_generation: Generation::INITIAL,
            route_generation: Generation::INITIAL,
            stream: "db.t".into(),
            target,
            format: PayloadFormat::Native,
            compression: Compression::None,
            row_count: 1,
            uncompressed_bytes: 8,
            created_at_unix_ms: 1,
            pinned_route: None,
        };
        let route_a = router
            .resolve("db.t", RouteTarget::DefaultPool, None)
            .unwrap();
        assert_eq!(route_a.pool_id, "pa");
        let route_9 = router.resolve("db.t", RouteTarget::Shard(9), None).unwrap();
        assert_eq!(route_9.pool_id, "pb");
        assert!(matches!(
            router.resolve("db.t", RouteTarget::Shard(2), None),
            Err(RouterError::Route(RouteError::UnknownShard { .. }))
        ));

        // Меняем default на pb: старый handle остаётся на pa, новые батчи идут в pb.
        let mut next = snapshot_with_streams(vec![(
            "db.t",
            stream_route(
                "pb",
                &[(1, "pb"), (9, "pb")],
                &[("pa", "http://a:8123"), ("pb", "http://b:8123")],
            ),
        )]);
        next.generation = Generation(2);
        next.routes.generation = Generation(2);
        store.activate(None, next).unwrap();
        let route_new = router
            .resolve("db.t", RouteTarget::DefaultPool, None)
            .unwrap();
        assert_eq!(route_new.pool_id, "pb");
        assert_eq!(route_a.pool_id, "pa");

        let ack = egress
            .send(EgressBatch::new(
                meta(RouteTarget::DefaultPool),
                bytes::Bytes::from_static(b"12345678"),
                0,
                crate::egress::EgressTarget::DirectHttp,
            ))
            .await
            .unwrap();
        assert!(ack.is_terminal());
        let ack = router
            .send(
                &route_a,
                EgressBatch::new(
                    meta(RouteTarget::DefaultPool),
                    bytes::Bytes::from_static(b"12345678"),
                    0,
                    crate::egress::EgressTarget::DirectHttp,
                ),
            )
            .await
            .unwrap();
        assert!(ack.is_terminal());
        assert_eq!(
            clients.lock().unwrap()["http://a:8123"]
                .calls
                .lock()
                .unwrap()
                .len(),
            1
        );
        assert_eq!(
            clients.lock().unwrap()["http://b:8123"]
                .calls
                .lock()
                .unwrap()
                .len(),
            1
        );
    }

    #[tokio::test]
    async fn saturated_weak_node_returns_backpressure_without_unbounded_queue() {
        let store = Arc::new(SnapshotStore::new(snapshot_with_streams(vec![(
            "db.t",
            stream_route("p", &[], &[("p", "http://slow:8123")]),
        )])));
        let factory: Arc<ReplicaClientFactory> = Arc::new(|_, _| {
            Ok(Arc::new(CountingEgress {
                calls: Mutex::new(Vec::new()),
                in_flight: AtomicU64::new(0),
                max_seen: AtomicU64::new(0),
            }))
        });
        let router = Arc::new(Router::with_client_factory(
            store,
            RouterConfig {
                max_queued_per_node: 2,
                queue_wait_timeout: Duration::from_millis(10),
                ..Default::default()
            },
            factory,
        ));
        let handle = router
            .resolve("db.t", RouteTarget::DefaultPool, None)
            .unwrap();
        let batch = || {
            EgressBatch::new(
                BatchMetadata {
                    batch_id: rouse_core::BatchId::new(),
                    bundle_hash: BundleHash::ZERO,
                    schema_id: rouse_core::SchemaId(1),
                    schema_generation: Generation::INITIAL,
                    route_generation: Generation::INITIAL,
                    stream: "db.t".into(),
                    target: RouteTarget::DefaultPool,
                    format: PayloadFormat::Native,
                    compression: Compression::None,
                    row_count: 1,
                    uncompressed_bytes: 8,
                    created_at_unix_ms: 1,
                    pinned_route: None,
                },
                bytes::Bytes::from_static(b"12345678"),
                0,
                crate::egress::EgressTarget::DirectHttp,
            )
        };
        let mut tasks = Vec::new();
        for _ in 0..12 {
            let r = Arc::clone(&router);
            let h = handle.clone();
            tasks.push(tokio::spawn(async move { r.send(&h, batch()).await }));
        }
        let mut delivered = 0;
        let mut overloaded = 0;
        for task in tasks {
            match task.await.unwrap() {
                Ok(_) => delivered += 1,
                Err(EgressError::Backpressure { .. }) => overloaded += 1,
                Err(other) => panic!("неожиданная ошибка: {other}"),
            }
        }
        // max_in_flight = 2 + max_queued = 2 => максимум 4 успевают за 10 мс, остальные — Backpressure.
        assert_eq!(delivered, 4);
        assert_eq!(overloaded, 8);
        let snap = router.metrics_snapshot();
        let node = &snap.pools[0].replicas[0];
        assert!(node.in_flight <= 2 && node.queue_depth <= 2);
    }

    #[test]
    fn multiple_explicit_shards_and_overflow_shard_share_pool() {
        let route = stream_route(
            "pa",
            &[(1, "pb"), (2, "pb"), (9, "pb")],
            &[("pa", "http://a:8123"), ("pb", "http://b:8123")],
        );
        let snap = RouteSnapshot {
            generation: Generation::INITIAL,
            streams: BTreeMap::from([("db.t".to_owned(), route.clone())]),
        };
        for shard in [1, 2, 9] {
            let resolved = snap
                .resolve_with_key("db.t", RouteTarget::Shard(shard), None)
                .unwrap();
            assert_eq!(resolved.pool_id, "pb");
            assert_eq!(resolved.bucket, None);
        }
        // Нет скрытого `N % S`: шард 3 (вне диапазона) не сворачивается в 0/1.
        assert!(matches!(
            snap.resolve_with_key("db.t", RouteTarget::Shard(3), None),
            Err(RouteError::UnknownShard { .. })
        ));
        // Несколько шардов с общим префиксом в имени стрима (`db.t@9`) нормализуются корректно.
        assert_eq!(
            normalize_stream_target("db.t@9", RouteTarget::DefaultPool).unwrap(),
            ("db.t", RouteTarget::Shard(9))
        );
    }

    #[tokio::test(start_paused = true)]
    async fn circuit_opens_on_transport_failures_and_recovers_via_half_open_probe() {
        struct SwitchableEgress {
            fail: std::sync::atomic::AtomicBool,
            calls: AtomicU64,
        }
        impl Egress for SwitchableEgress {
            async fn send(&self, batch: EgressBatch) -> Result<DeliveryAck, EgressError> {
                self.calls.fetch_add(1, Ordering::SeqCst);
                tokio::time::sleep(Duration::from_millis(2)).await;
                if self.fail.load(Ordering::SeqCst) {
                    Err(EgressError::Transient("connection reset".into()))
                } else {
                    Ok(DeliveryAck::delivered(batch.metadata.batch_id, 1))
                }
            }
        }

        let store = Arc::new(SnapshotStore::new(snapshot_with_streams(vec![(
            "db.t",
            StreamRoute {
                storage: rouse_core::StorageBackend::Disk,
                push_schema: None,
                default_pool: "p".into(),
                policy: ShardPolicy::Explicit,
                shards: BTreeMap::new(),
                pools: BTreeMap::from([(
                    "p".into(),
                    PoolConfig {
                        replicas: vec![
                            ReplicaConfig {
                                endpoint: "http://flaky:8123".into(),
                                weight: 10,
                            },
                            ReplicaConfig {
                                endpoint: "http://healthy:8123".into(),
                                weight: 10,
                            },
                        ],
                        compression: Compression::None,
                        max_in_flight: 4,
                    },
                )]),
                max_outbox_bytes: None,
                max_pending_batches: None,
                schema_validation: false,
                batching: None,
                durability: None,
            },
        )])));
        let flaky = Arc::new(SwitchableEgress {
            fail: std::sync::atomic::AtomicBool::new(true),
            calls: AtomicU64::new(0),
        });
        let healthy = Arc::new(SwitchableEgress {
            fail: std::sync::atomic::AtomicBool::new(false),
            calls: AtomicU64::new(0),
        });
        let flaky_client = Arc::clone(&flaky);
        let healthy_client = Arc::clone(&healthy);
        let factory: Arc<ReplicaClientFactory> = Arc::new(move |replica, _| {
            if replica.endpoint.contains("flaky") {
                Ok(flaky_client.clone())
            } else {
                Ok(healthy_client.clone())
            }
        });
        let router = Arc::new(Router::with_client_factory(
            store,
            RouterConfig {
                exploration_rate: 0.0,
                circuit_breaker: CircuitBreakerConfig {
                    failure_threshold: 2,
                    open_duration: Duration::from_secs(2),
                    max_open_duration: Duration::from_secs(30),
                    half_open_max_calls: 1,
                    successes_to_close: 1,
                },
                hysteresis: WeightHysteresis {
                    recovery_initial_ratio: 0.25,
                    ..Default::default()
                },
                ..Default::default()
            },
            factory,
        ));
        let handle = router
            .resolve("db.t", RouteTarget::DefaultPool, None)
            .unwrap();
        async fn send_one(
            router: &Router,
            handle: &RouteHandle,
        ) -> Result<DeliveryAck, EgressError> {
            router
                .send(
                    handle,
                    EgressBatch::new(
                        BatchMetadata {
                            batch_id: rouse_core::BatchId::new(),
                            bundle_hash: BundleHash::ZERO,
                            schema_id: rouse_core::SchemaId(1),
                            schema_generation: Generation::INITIAL,
                            route_generation: Generation::INITIAL,
                            stream: "db.t".into(),
                            target: RouteTarget::DefaultPool,
                            format: PayloadFormat::Native,
                            compression: Compression::None,
                            row_count: 1,
                            uncompressed_bytes: 4,
                            created_at_unix_ms: 1,
                            pinned_route: None,
                        },
                        bytes::Bytes::from_static(b"test"),
                        0,
                        crate::egress::EgressTarget::DirectHttp,
                    ),
                )
                .await
        }

        // SWRR поочерёдно выбирает flaky и healthy: 2 сбоя flaky открывают цепь.
        for _ in 0..4 {
            let _ = send_one(&router, &handle).await;
        }
        let snap = router.metrics_snapshot();
        let flaky_metrics = snap.pools[0]
            .replicas
            .iter()
            .find(|n| n.origin.contains("flaky"))
            .unwrap();
        assert_eq!(flaky_metrics.circuit_state, CircuitState::Open);
        let calls_after_open = flaky.calls.load(Ordering::SeqCst);

        // Пока цепь открыта, весь трафик уходит на здоровый узел.
        tokio::time::advance(Duration::from_secs(1)).await;
        for _ in 0..10 {
            send_one(&router, &handle).await.unwrap();
        }
        assert_eq!(flaky.calls.load(Ordering::SeqCst), calls_after_open);
        assert_eq!(healthy.calls.load(Ordering::SeqCst), 12);

        // После cooldown и восстановления узла первая же проба закрывает цепь.
        flaky.fail.store(false, Ordering::SeqCst);
        tokio::time::advance(Duration::from_millis(1100)).await;
        for _ in 0..8 {
            send_one(&router, &handle).await.unwrap();
            let snap = router.metrics_snapshot();
            let m = &snap.pools[0].replicas[0];
            if m.circuit_state == CircuitState::Closed {
                assert!(
                    m.effective_weight < 10.0,
                    "вес после восстановления должен быть понижен"
                );
                break;
            }
        }
        let snap = router.metrics_snapshot();
        let recovered = &snap.pools[0].replicas[0];
        assert_eq!(recovered.circuit_state, CircuitState::Closed);
        assert!(recovered.effective_weight < 10.0);
        let weight_after_probe = recovered.effective_weight;

        // Anti-flapping: вес восстанавливается плавно, без мгновенных скачков и осцилляций.
        for _ in 0..20 {
            send_one(&router, &handle).await.unwrap();
        }
        let snap = router.metrics_snapshot();
        let final_weight = snap.pools[0].replicas[0].effective_weight;
        assert!(final_weight > weight_after_probe && final_weight <= 10.0 * 1.01);
        router.shutdown();
    }

    #[tokio::test]
    async fn anti_flapping_hysteresis_dampens_latency_noise() {
        struct NoisyEgress {
            flip: std::sync::atomic::AtomicBool,
        }
        impl Egress for NoisyEgress {
            async fn send(&self, batch: EgressBatch) -> Result<DeliveryAck, EgressError> {
                let slow = self.flip.fetch_xor(true, Ordering::SeqCst);
                tokio::time::sleep(if slow {
                    Duration::from_micros(108)
                } else {
                    Duration::from_micros(100)
                })
                .await;
                Ok(DeliveryAck::delivered(batch.metadata.batch_id, 1))
            }
        }
        let count_weight_changes = |hysteresis: WeightHysteresis| async move {
            let route = StreamRoute {
                storage: rouse_core::StorageBackend::Disk,
                push_schema: None,
                default_pool: "p".into(),
                policy: ShardPolicy::Explicit,
                shards: BTreeMap::new(),
                pools: BTreeMap::from([(
                    "p".into(),
                    PoolConfig {
                        replicas: vec![
                            ReplicaConfig {
                                endpoint: "http://n1:8123".into(),
                                weight: 10,
                            },
                            ReplicaConfig {
                                endpoint: "http://n2:8123".into(),
                                weight: 10,
                            },
                        ],
                        compression: Compression::None,
                        max_in_flight: 2,
                    },
                )]),
                max_outbox_bytes: None,
                max_pending_batches: None,
                schema_validation: false,
                batching: None,
                durability: None,
            };
            let store = Arc::new(SnapshotStore::new(snapshot_with_streams(vec![(
                "db.t", route,
            )])));
            let factory: Arc<ReplicaClientFactory> = Arc::new(|_, _| {
                Ok(Arc::new(NoisyEgress {
                    flip: std::sync::atomic::AtomicBool::new(false),
                }))
            });
            let router = Arc::new(Router::with_client_factory(
                store,
                RouterConfig {
                    exploration_rate: 0.0,
                    hysteresis,
                    ..Default::default()
                },
                factory,
            ));
            let handle = router
                .resolve("db.t", RouteTarget::DefaultPool, None)
                .unwrap();
            let mut changes = 0usize;
            let mut prev = router.metrics_snapshot().pools[0]
                .replicas
                .iter()
                .map(|r| r.effective_weight)
                .collect::<Vec<_>>();
            for _ in 0..60 {
                let _ = router
                    .send(
                        &handle,
                        EgressBatch::new(
                            BatchMetadata {
                                batch_id: rouse_core::BatchId::new(),
                                bundle_hash: BundleHash::ZERO,
                                schema_id: rouse_core::SchemaId(1),
                                schema_generation: Generation::INITIAL,
                                route_generation: Generation::INITIAL,
                                stream: "db.t".into(),
                                target: RouteTarget::DefaultPool,
                                format: PayloadFormat::Native,
                                compression: Compression::None,
                                row_count: 1,
                                uncompressed_bytes: 1024,
                                created_at_unix_ms: 1,
                                pinned_route: None,
                            },
                            bytes::Bytes::from(vec![1u8; 1024]),
                            0,
                            crate::egress::EgressTarget::DirectHttp,
                        ),
                    )
                    .await;
                let cur = router.metrics_snapshot().pools[0]
                    .replicas
                    .iter()
                    .map(|r| r.effective_weight)
                    .collect::<Vec<_>>();
                if cur != prev {
                    changes += 1;
                }
                prev = cur;
            }
            changes
        };
        let with_hysteresis = count_weight_changes(WeightHysteresis {
            ratio: 0.10,
            ..Default::default()
        })
        .await;
        let without_hysteresis = count_weight_changes(WeightHysteresis {
            ratio: 0.0,
            ..Default::default()
        })
        .await;
        assert!(
            with_hysteresis * 2 < without_hysteresis,
            "гистерезис обязан подавлять шумовые изменения весов: with={with_hysteresis} without={without_hysteresis}"
        );
    }

    #[test]
    fn has_live_stream_tracks_only_active_snapshot_not_pools_or_pins() {
        let store = Arc::new(SnapshotStore::new(snapshot_with_streams(vec![(
            "db.t",
            stream_route("pa", &[(1, "pb")], &[("pa", "http://a:8123")]),
        )])));
        let router = Router::new(Arc::clone(&store), RouterConfig::default());
        assert!(router.has_live_stream("db.t"));
        assert!(!router.has_live_stream("db.missing"));
        // Формируем кэш пулов — он не должен влиять на has_live_stream после удаления маршрута.
        let _ = router.resolve("db.t", RouteTarget::DefaultPool, None);
        let mut next = snapshot_with_streams(Vec::new());
        next.generation = Generation(2);
        next.routes.generation = Generation(2);
        store.activate(None, next).unwrap();
        assert!(
            !router.has_live_stream("db.t"),
            "удалённый из живого снапшота поток не должен воскрешаться из кэша пулов"
        );
    }

    #[tokio::test]
    async fn auto_edge_clients_release_background_tasks_on_drop() {
        let cancel = CancellationToken::new();
        let mut cfg = EdgeEgressConfig::new("http://127.0.0.1:9");
        cfg.fallback = Some(ClickHouseHttpConfig::new(
            "http://127.0.0.1:9",
            "default",
            "",
        ));
        let mut weaks = Vec::new();
        for _ in 0..8 {
            // Имитируем серию hot reload: каждый новый клиент заменяет предыдущий.
            let edge = AutoEgress::new(cfg.clone()).unwrap();
            weaks.push(std::sync::Arc::downgrade(edge.edge()));
            let managed = ManagedAutoEgress::new(edge, cancel.clone());
            drop(managed);
        }
        for _ in 0..5 {
            tokio::task::yield_now().await;
        }
        for (idx, weak) in weaks.into_iter().enumerate() {
            assert!(
                weak.upgrade().is_none(),
                "после drop клиента #{idx} фоновый watcher не должен удерживать EdgeEgress"
            );
        }
        cancel.cancel();
    }
}
