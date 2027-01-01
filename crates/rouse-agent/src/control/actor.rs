//! Актор `ConfigManager`: единственный writer для local reload, remote apply и rollback.
//!
//! Порядок remote apply:
//! 1. Идемпотентность (точный повтор активной команды → повторный `Activated` ACK).
//! 2. Проверка манифеста и fencing (`DesiredManifest::validate`); stale/wrong hash не меняют диск/память.
//! 3. Bounded fetch → проверка BLAKE3 → сохранение immutable blob → отчёт `Downloaded`.
//! 4. `RuntimeSnapshot::decode_canonical_bundle` → компиляция схем/VRL (`RuntimePreparer`)
//!    → отчёт `Validated`.
//! 5. Durable `prepared` intent в `state.json`.
//! 6. Один атомарный CAS `SnapshotStore::activate(Some(expected_active_hash), next)`.
//! 7. Durable `active` + `previous_known_good` + очистка `prepared` → отчёт `Activated`.

use std::collections::VecDeque;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use futures_util::Stream;
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

use rouse_codec::InMemorySchemaCache;
use rouse_core::{
    ApplyReport, ApplyState, BundleHash, BundleManifest, DesiredManifest, Generation,
    MAX_CANONICAL_BUNDLE_BYTES, RuntimeSnapshot, SnapshotStore, TransformSpec,
};

use crate::config::{BundleFetcher, ConfigError, verify_bundle_bytes};
use crate::telemetry::Telemetry;

use super::cache::{CacheState, CachedBundle, DiskBundleCache};

/// Максимальное число одновременно ожидающих команд актора.
const COMMAND_CHANNEL_CAPACITY: usize = 32;
/// Ёмкость bounded-очереди исходящих отчётов Control plane (с coalescing по поколению).
const REPORT_QUEUE_CAPACITY: usize = 64;
/// Максимум промежуточных отчётов в одном пакетном вызове `report_batch`.
const REPORT_BATCH_SIZE: usize = 32;

/// Поток желаемых манифестов из источника Control plane.
pub type ManifestWatch = Pin<Box<dyn Stream<Item = Result<DesiredManifest, ConfigError>> + Send>>;

/// Источник желаемых манифестов (HTTP long-poll или NATS KV watch).
pub trait ManifestSource: Send + Sync {
    /// Открывает поток желаемых манифестов до отмены `cancel`.
    fn watch(
        &self,
        cancel: CancellationToken,
    ) -> impl Future<Output = Result<ManifestWatch, ConfigError>> + Send;
}

/// Отправитель отчётов `ApplyReport` (ACK/NACK) в Control plane.
pub trait ControlReporter: Send + Sync {
    /// Отправляет один отчёт о ходе или результате применения бандла.
    fn report(&self, report: ApplyReport) -> impl Future<Output = Result<(), ConfigError>> + Send;

    /// Отправляет пакет отчётов одним вызовом. По умолчанию — последовательная отправка [`Self::report`].
    fn report_batch(
        &self,
        reports: Vec<ApplyReport>,
    ) -> impl Future<Output = Result<(), ConfigError>> + Send {
        async move {
            for report in reports {
                self.report(report).await?;
            }
            Ok(())
        }
    }
}

impl<T: ControlReporter + ?Sized> ControlReporter for Arc<T> {
    async fn report(&self, report: ApplyReport) -> Result<(), ConfigError> {
        (**self).report(report).await
    }
}

/// Подготовитель runtime-артефактов снапшота до атомарного CAS.
pub trait RuntimePreparer: Send + Sync {
    /// Скомпилированные артефакты (реестр схем и программы трансформаций).
    type Prepared: Send + 'static;

    /// Компилирует и проверяет все схемы и трансформации кандидата.
    fn prepare(
        &self,
        next: &RuntimeSnapshot,
    ) -> impl Future<Output = Result<Self::Prepared, ConfigError>> + Send;
}

/// Настройки актора `ConfigManager`.
#[derive(Debug, Clone)]
pub struct ConfigManagerOptions {
    /// Идентификатор агента для `ApplyReport`.
    pub agent_id: String,
    /// Cohort агента (используется для локальных/rollback манифестов).
    pub cohort: String,
    /// Максимальный размер скачиваемого бандла (ограничен 64 MiB).
    pub max_bundle_bytes: u64,
    /// Таймаут скачивания одного бандла.
    pub fetch_timeout: Duration,
    /// Максимальный случайный начальный джиттер перед первой попыткой отправки `Activated` ACK
    /// (равномерно в `0..=report_initial_jitter`, по умолчанию 500 мс). Защищает Control от ACK storm.
    pub report_initial_jitter: Duration,
    /// Начальный backoff повторной отправки отчётов всех состояний (по умолчанию 50 мс).
    pub report_initial_backoff: Duration,
    /// Верхний предел экспоненциального backoff перед добавлением full jitter (по умолчанию 5 с).
    pub report_max_backoff: Duration,
    /// Фиксированный seed генератора джиттера для детерминированных тестов (`None` — энтропия ОС).
    pub report_jitter_seed: Option<u64>,
}

impl Default for ConfigManagerOptions {
    fn default() -> Self {
        Self {
            agent_id: "local-agent".to_owned(),
            cohort: "local".to_owned(),
            max_bundle_bytes: MAX_CANONICAL_BUNDLE_BYTES as u64,
            fetch_timeout: Duration::from_secs(15),
            report_initial_jitter: Duration::from_millis(500),
            report_initial_backoff: Duration::from_millis(50),
            report_max_backoff: Duration::from_secs(5),
            report_jitter_seed: None,
        }
    }
}

impl ConfigManagerOptions {
    fn effective_max_bytes(&self) -> u64 {
        self.max_bundle_bytes
            .clamp(1, MAX_CANONICAL_BUNDLE_BYTES as u64)
    }
}

/// Скомпилированная трансформация в подготовленном снапшоте.
pub enum PreparedTransform {
    /// VRL-программа (фича `vrl`).
    #[cfg(feature = "vrl")]
    Vrl(rouse_codec::vrl_transform::VrlTransform),
}

impl std::fmt::Debug for PreparedTransform {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        #[cfg(feature = "vrl")]
        match self {
            Self::Vrl(transform) => f
                .debug_tuple("Vrl")
                .field(&rouse_codec::Transform::name(transform))
                .finish(),
        }
        #[cfg(not(feature = "vrl"))]
        {
            let _ = f;
            match *self {}
        }
    }
}

/// Артефакты, подготовленные `AgentPreparer` до CAS.
#[derive(Debug)]
pub struct PreparedRuntime {
    /// Подготовленный снапшот.
    pub snapshot: Arc<RuntimeSnapshot>,
    /// Скомпилированный неизменяемый реестр схем.
    pub schemas: InMemorySchemaCache,
    /// Скомпилированные программы трансформаций в порядке объявления.
    pub transforms: Vec<PreparedTransform>,
}

/// Стандартный preparer агента: компилирует схемы через `InMemorySchemaCache::from_snapshot`
/// и VRL через `VrlTransform::compile`.
///
/// При выключенной фиче `schemas` или `vrl` наличие соответствующих артефактов приводит к NACK.
/// Protobuf-шаблоны с текстовым `.proto` компилируются через `RegistrySchemaCompiler` в локальный
/// `DescriptorPool` без обращения к Schema Registry.
#[derive(Debug, Default)]
pub struct AgentPreparer;

impl RuntimePreparer for AgentPreparer {
    type Prepared = PreparedRuntime;

    async fn prepare(&self, next: &RuntimeSnapshot) -> Result<Self::Prepared, ConfigError> {
        next.verify_integrity()?;
        let schemas = compile_schemas(next)?;
        let transforms = compile_transforms(&next.transforms)?;
        Ok(PreparedRuntime {
            snapshot: Arc::new(next.clone()),
            schemas,
            transforms,
        })
    }
}

#[cfg(feature = "schemas")]
fn compile_schemas(next: &RuntimeSnapshot) -> Result<InMemorySchemaCache, ConfigError> {
    InMemorySchemaCache::from_snapshot(&next.schemas, &rouse_codec::RegistrySchemaCompiler)
        .map_err(|err| ConfigError::Prepare(format!("компиляция схемы: {err}")))
}

#[cfg(not(feature = "schemas"))]
fn compile_schemas(next: &RuntimeSnapshot) -> Result<InMemorySchemaCache, ConfigError> {
    if let Some(id) = next.schemas.schemas.keys().next() {
        return Err(ConfigError::Prepare(format!(
            "схема {id} требует фичу schemas, выключенную в этой сборке"
        )));
    }
    Ok(InMemorySchemaCache::new())
}

#[cfg(feature = "vrl")]
fn compile_transforms(specs: &[TransformSpec]) -> Result<Vec<PreparedTransform>, ConfigError> {
    specs
        .iter()
        .map(|spec| {
            rouse_codec::vrl_transform::VrlTransform::compile(&spec.name, &spec.source)
                .map(PreparedTransform::Vrl)
                .map_err(|err| {
                    ConfigError::Prepare(format!("компиляция VRL {:?}: {err}", spec.name))
                })
        })
        .collect()
}

#[cfg(not(feature = "vrl"))]
fn compile_transforms(specs: &[TransformSpec]) -> Result<Vec<PreparedTransform>, ConfigError> {
    if let Some(first) = specs.first() {
        return Err(ConfigError::Prepare(format!(
            "трансформация {:?} требует фичу vrl, выключенную в этой сборке",
            first.name
        )));
    }
    Ok(Vec::new())
}

/// Object-safe адаптер над [`BundleFetcher`] (RPITIT-трейт не является dyn-compatible).
trait DynBundleFetcher: Send + Sync {
    fn fetch<'a>(
        &'a self,
        expected_hash: BundleHash,
        max_bytes: u64,
    ) -> Pin<Box<dyn Future<Output = Result<Bytes, ConfigError>> + Send + 'a>>;
}

impl<T: BundleFetcher + ?Sized> DynBundleFetcher for T {
    fn fetch<'a>(
        &'a self,
        expected_hash: BundleHash,
        max_bytes: u64,
    ) -> Pin<Box<dyn Future<Output = Result<Bytes, ConfigError>> + Send + 'a>> {
        Box::pin(BundleFetcher::fetch(self, expected_hash, max_bytes))
    }
}

/// Object-safe адаптер над [`ControlReporter`].
trait DynControlReporter: Send + Sync {
    fn report<'a>(
        &'a self,
        report: ApplyReport,
    ) -> Pin<Box<dyn Future<Output = Result<(), ConfigError>> + Send + 'a>>;

    fn report_batch<'a>(
        &'a self,
        reports: Vec<ApplyReport>,
    ) -> Pin<Box<dyn Future<Output = Result<(), ConfigError>> + Send + 'a>>;
}

impl<T: ControlReporter + ?Sized> DynControlReporter for T {
    fn report<'a>(
        &'a self,
        report: ApplyReport,
    ) -> Pin<Box<dyn Future<Output = Result<(), ConfigError>> + Send + 'a>> {
        Box::pin(ControlReporter::report(self, report))
    }

    fn report_batch<'a>(
        &'a self,
        reports: Vec<ApplyReport>,
    ) -> Pin<Box<dyn Future<Output = Result<(), ConfigError>> + Send + 'a>> {
        Box::pin(ControlReporter::report_batch(self, reports))
    }
}

enum Command {
    Apply {
        desired: DesiredManifest,
        reply: oneshot::Sender<Result<ApplyReport, ConfigError>>,
    },
    ApplyLocal {
        snapshot: RuntimeSnapshot,
        context: Option<LocalRouteContext>,
        reply: oneshot::Sender<Result<Arc<RuntimeSnapshot>, ConfigError>>,
    },
    Rollback {
        target: RuntimeSnapshot,
        reply: oneshot::Sender<Result<ApplyReport, ConfigError>>,
    },
}

/// Хэндл отправки команд актору `ConfigManager`.
#[derive(Clone)]
pub struct ConfigManagerHandle {
    tx: mpsc::Sender<Command>,
    store: Arc<SnapshotStore>,
}

impl std::fmt::Debug for ConfigManagerHandle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ConfigManagerHandle")
            .field("generation", &self.store.load().generation)
            .finish()
    }
}

impl ConfigManagerHandle {
    /// Атомарный снимок текущего активного состояния.
    pub fn load(&self) -> Arc<RuntimeSnapshot> {
        self.store.load_full()
    }

    /// Применяет удалённый манифест Control plane.
    ///
    /// Доменные отказы (stale generation, неверный `expected_active_hash`, ошибка скачивания,
    /// хеша, графа, схемы или VRL) возвращаются как `Ok(ApplyReport { state: Error, .. })`,
    /// а прежний активный снапшот остаётся нетронутым. `Err` означает остановку актора.
    pub async fn apply(&self, desired: DesiredManifest) -> Result<ApplyReport, ConfigError> {
        let (reply, rx) = oneshot::channel();
        self.tx
            .send(Command::Apply { desired, reply })
            .await
            .map_err(|_| ConfigError::Stopped)?;
        rx.await.map_err(|_| ConfigError::Stopped)?
    }

    /// Применяет локально скомпилированный снапшот через тот же единственный writer.
    pub async fn apply_local(
        &self,
        snapshot: RuntimeSnapshot,
    ) -> Result<Arc<RuntimeSnapshot>, ConfigError> {
        self.apply_local_inner(snapshot, None).await
    }

    /// Применяет локальный снапшот, проверяя preflight контекстом самого кандидата
    /// (`LocalRouteContext` из того же TOML) и обновляя сохранённый контекст только при успехе.
    pub async fn apply_local_with_context(
        &self,
        snapshot: RuntimeSnapshot,
        context: LocalRouteContext,
    ) -> Result<Arc<RuntimeSnapshot>, ConfigError> {
        self.apply_local_inner(snapshot, Some(context)).await
    }

    async fn apply_local_inner(
        &self,
        snapshot: RuntimeSnapshot,
        context: Option<LocalRouteContext>,
    ) -> Result<Arc<RuntimeSnapshot>, ConfigError> {
        let (reply, rx) = oneshot::channel();
        self.tx
            .send(Command::ApplyLocal {
                snapshot,
                context,
                reply,
            })
            .await
            .map_err(|_| ConfigError::Stopped)?;
        rx.await.map_err(|_| ConfigError::Stopped)?
    }

    /// Выполняет откат на семантику `target` через новый бандл с поколением `active + 1`.
    ///
    /// Старые поколения не переиспользуются, поэтому записи WAL и `PinnedRoute` сохраняют
    /// прежние закреплённые маршруты.
    pub async fn rollback(&self, target: &RuntimeSnapshot) -> Result<ApplyReport, ConfigError> {
        let (reply, rx) = oneshot::channel();
        self.tx
            .send(Command::Rollback {
                target: target.clone(),
                reply,
            })
            .await
            .map_err(|_| ConfigError::Stopped)?;
        rx.await.map_err(|_| ConfigError::Stopped)?
    }
}

/// Локальные параметры агента для preflight новых маршрутов до CAS.
///
/// Значения берутся из локального `AgentConfig` и никогда не передаются в Control Plane
/// (URL, логины и пароли Schema Registry остаются только на агенте).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LocalRouteContext {
    /// Имена настроенных в локальном TOML профилей `[schema_registries]`.
    pub schema_registries: std::collections::BTreeSet<String>,
    /// Глобальный потолок `batching.max_buffered_bytes` локального TOML.
    pub max_buffered_bytes: u64,
}

/// Актор управления конфигурацией: сериализует prepare/CAS/recovery и владеет durable state.
pub struct ConfigManager<P: RuntimePreparer> {
    store: Arc<SnapshotStore>,
    cache: DiskBundleCache,
    preparer: P,
    telemetry: Telemetry,
    options: ConfigManagerOptions,
    local_route_context: Option<LocalRouteContext>,
    fetcher: Option<Arc<dyn DynBundleFetcher>>,
    reporter: Option<Arc<dyn DynControlReporter>>,
    active_prepared: Option<P::Prepared>,
    /// Bounded-очередь исходящих отчётов Control plane (coalescing + batching + full-jitter retry).
    report_queue: Arc<ReportQueue>,
}

/// Вспомогательные обёртки `spawn_blocking` для синхронного дискового I/O кэша,
/// чтобы не блокировать runtime-потоки во время работы actor loop.
async fn load_cache_state(cache: &DiskBundleCache) -> Result<CacheState, ConfigError> {
    let cache = cache.clone();
    tokio::task::spawn_blocking(move || cache.load_state())
        .await
        .map_err(|err| ConfigError::Cache(format!("join load_state: {err}")))?
}

async fn persist_cache_state(
    cache: &DiskBundleCache,
    state: CacheState,
) -> Result<(), ConfigError> {
    let cache = cache.clone();
    tokio::task::spawn_blocking(move || cache.persist_state(&state))
        .await
        .map_err(|err| ConfigError::Cache(format!("join persist_state: {err}")))?
}

async fn read_cached_bundle(
    cache: &DiskBundleCache,
    meta: CachedBundle,
) -> Result<RuntimeSnapshot, ConfigError> {
    let cache = cache.clone();
    tokio::task::spawn_blocking(move || cache.load_bundle(&meta))
        .await
        .map_err(|err| ConfigError::Cache(format!("join load_bundle: {err}")))?
}

async fn decode_bundle_blocking(
    bytes: Vec<u8>,
    hash: BundleHash,
    generation: Generation,
    created_at_unix_ms: u64,
) -> Result<RuntimeSnapshot, ConfigError> {
    Ok(tokio::task::spawn_blocking(move || {
        RuntimeSnapshot::decode_canonical_bundle(&bytes, hash, generation, created_at_unix_ms)
    })
    .await
    .map_err(|err| ConfigError::Cache(format!("join decode_canonical_bundle: {err}")))??)
}

/// Режим восстановления состояния из локального кэша бандлов при старте агента.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RecoveryMode {
    /// Прежнее поведение [`ConfigManager::recover`]: активирует кэш в `store`, ошибки кэша фатальны.
    FullCachePreferred,
    /// Старт из локального файла: кэш не активируется поверх файла и его повреждение не роняет старт.
    LocalTomlPreferred,
    /// Аварийный старт при битом файле: лучший валидный known-good кэш поднимается,
    /// но повреждение кэша не роняет старт (`Ok(None)` и инкремент ошибок активации).
    KnownGoodBestEffort,
}

impl<P: RuntimePreparer + 'static> ConfigManager<P> {
    /// Создаёт менеджер поверх открытого кэша и пустого/восстановленного `SnapshotStore`.
    pub fn new(
        store: Arc<SnapshotStore>,
        cache: DiskBundleCache,
        preparer: P,
        telemetry: Telemetry,
        options: ConfigManagerOptions,
    ) -> Self {
        Self {
            store,
            cache,
            preparer,
            telemetry,
            options,
            local_route_context: None,
            fetcher: None,
            reporter: None,
            active_prepared: None,
            report_queue: Arc::new(ReportQueue::default()),
        }
    }

    /// Подключает источник скачивания canonical бандлов.
    pub fn with_fetcher<F: BundleFetcher + 'static>(mut self, fetcher: F) -> Self {
        self.fetcher = Some(Arc::new(fetcher));
        self
    }

    /// Подключает отправителя отчётов `ApplyReport` в Control plane.
    pub fn with_reporter<R: ControlReporter + 'static>(mut self, reporter: R) -> Self {
        self.reporter = Some(Arc::new(reporter));
        self
    }

    /// Задаёт локальный контекст агента для preflight новых маршрутов при `apply_remote`/`apply_local`.
    ///
    /// На путь `recover` (восстановление durable кэша при старте) эта проверка не влияет, чтобы
    /// удаление оператором SR-профиля или уменьшение `max_buffered_bytes` в TOML не роняло старт.
    pub fn with_local_route_context(mut self, context: LocalRouteContext) -> Self {
        self.local_route_context = Some(context);
        self
    }

    /// Проверяет новый снапшот на внутренние ссылки и соответствие локальному контексту агента.
    fn preflight_candidate(&self, next: &RuntimeSnapshot) -> Result<(), ConfigError> {
        self.preflight_candidate_with(next, self.local_route_context.as_ref())
    }

    fn preflight_candidate_with(
        &self,
        next: &RuntimeSnapshot,
        ctx: Option<&LocalRouteContext>,
    ) -> Result<(), ConfigError> {
        for (stream, route) in &next.routes.streams {
            if let Some(ps) = &route.push_schema {
                if let Some(mapping_id) = ps.mapping_schema_id
                    && !next
                        .schemas
                        .schemas
                        .contains_key(&rouse_core::SchemaId(mapping_id))
                {
                    return Err(ConfigError::Prepare(format!(
                        "routes.{stream}.push_schema.mapping_schema_id ссылается на отсутствующую в schemas схему {mapping_id}"
                    )));
                }
                if let Some(ctx) = ctx
                    && let Some(registry) = &ps.registry
                    && !ctx.schema_registries.contains(registry)
                {
                    return Err(ConfigError::Prepare(format!(
                        "routes.{stream}.push_schema.registry ссылается на неизвестный локальный профиль {registry:?} агента"
                    )));
                }
            }
            if let Some(ctx) = ctx
                && let Some(ov) = &route.batching
                && let Some(max_bytes) = ov.max_bytes
                && max_bytes > ctx.max_buffered_bytes
            {
                return Err(ConfigError::Prepare(format!(
                    "routes.{stream}.batching.max_bytes ({max_bytes}) превышает локальный batching.max_buffered_bytes ({})",
                    ctx.max_buffered_bytes
                )));
            }
        }
        Ok(())
    }

    /// Хэндл для чтения активного снапшота до запуска actor loop.
    pub fn snapshot_store(&self) -> Arc<SnapshotStore> {
        Arc::clone(&self.store)
    }

    /// Восстанавливает состояние из `state.json` и `blobs/` до открытия ingest-слушателей.
    ///
    /// - Crash после `prepared` до CAS: повторно проверяет локальный blob и завершает apply.
    /// - Crash после CAS до очистки `prepared`: завершает запись `active`/`previous_known_good`.
    /// - Повреждение `active`: восстанавливает `previous_known_good`.
    /// - Повреждение обоих: возвращает явную ошибку старта (`ConfigError::Recovery`).
    pub async fn recover(&mut self) -> Result<Option<Arc<RuntimeSnapshot>>, ConfigError> {
        self.recover_with(RecoveryMode::FullCachePreferred).await
    }

    /// Восстанавливает состояние из `state.json` и `blobs/` с учётом режима [`RecoveryMode`].
    ///
    /// В режиме [`RecoveryMode::LocalTomlPreferred`] кэш никогда не активируется в `store`
    /// и метод возвращает `Ok(None)`, чтобы вызывающий код активировал снимок локального файла.
    /// Нечитаемый `state.json` сбрасывается в чистое состояние с инкрементом метрики ошибок
    /// активации, чтобы последующий `apply_bootstrap` мог штатно записать `state.json`/`blobs`.
    pub async fn recover_with(
        &mut self,
        mode: RecoveryMode,
    ) -> Result<Option<Arc<RuntimeSnapshot>>, ConfigError> {
        if mode == RecoveryMode::LocalTomlPreferred {
            if let Err(err) = load_cache_state(&self.cache).await {
                tracing::error!(
                    error = %err,
                    "кэш конфигурации повреждён и игнорируется, старт из локального конфига"
                );
                self.telemetry.inc_config_activation_error();
                if let Err(persist_err) =
                    persist_cache_state(&self.cache, CacheState::default()).await
                {
                    tracing::warn!(
                        error = %persist_err,
                        "не удалось перезаписать повреждённый state.json чистым состоянием"
                    );
                }
            }
            return Ok(None);
        }

        if mode == RecoveryMode::KnownGoodBestEffort {
            return match self.recover_full().await {
                Ok(recovered) => Ok(recovered),
                Err(err) => {
                    tracing::error!(
                        error = %err,
                        "known-good кэш конфигурации не восстановлен, старт без кэша маршрутов"
                    );
                    self.telemetry.inc_config_activation_error();
                    // Сбрасываем нечитаемые/битые ссылки state.json, чтобы последующий
                    // apply_bootstrap аварийного или нового снимка не споткнулся о старый журнал.
                    if let Err(persist_err) =
                        persist_cache_state(&self.cache, CacheState::default()).await
                    {
                        tracing::warn!(
                            error = %persist_err,
                            "не удалось сбросить повреждённый state.json после сбоя known-good recovery"
                        );
                    }
                    Ok(None)
                }
            };
        }

        self.recover_full().await
    }

    async fn recover_full(&mut self) -> Result<Option<Arc<RuntimeSnapshot>>, ConfigError> {
        let mut state = load_cache_state(&self.cache).await?;
        let mut recovered: Option<RuntimeSnapshot> = None;
        let mut replaced_corrupt_active = false;

        if let Some(meta) = &state.active {
            match read_cached_bundle(&self.cache, meta.clone()).await {
                Ok(snapshot) => recovered = Some(snapshot),
                Err(err) => {
                    tracing::warn!(
                        error = %err,
                        generation = %meta.generation,
                        "активный бандл в кэше повреждён или отсутствует, проверяем previous_known_good"
                    );
                    match &state.previous_known_good {
                        Some(lkg_meta) => {
                            match read_cached_bundle(&self.cache, lkg_meta.clone()).await {
                                Ok(snapshot) => {
                                    recovered = Some(snapshot);
                                    replaced_corrupt_active = true;
                                }
                                Err(lkg_err) => {
                                    return Err(ConfigError::Recovery(format!(
                                        "повреждены и active gen={} ({err}), и previous_known_good gen={} ({lkg_err})",
                                        meta.generation, lkg_meta.generation
                                    )));
                                }
                            }
                        }
                        None => {
                            return Err(ConfigError::Recovery(format!(
                                "повреждён активный бандл gen={} ({err}), previous_known_good отсутствует",
                                meta.generation
                            )));
                        }
                    }
                }
            }
        }

        if replaced_corrupt_active && let Some(snapshot) = &recovered {
            state.active = Some(CachedBundle::from_snapshot(snapshot));
            state.previous_known_good = None;
            persist_cache_state(&self.cache, state.clone()).await?;
        }

        if let Some(snapshot) = &recovered {
            let prepared = self.preparer.prepare(snapshot).await.map_err(|err| {
                ConfigError::Recovery(format!(
                    "компиляция восстановленного поколения {}: {err}",
                    snapshot.generation
                ))
            })?;
            let active = self.store.activate(None, snapshot.clone())?;
            self.active_prepared = Some(prepared);
            self.telemetry
                .set_config_active_generation(active.generation.0);
            tracing::info!(
                generation = %active.generation,
                hash = %active.bundle_hash,
                replaced_corrupt_active,
                "конфигурация восстановлена из локального кэша"
            );
        }

        if let Some(desired) = state.prepared.clone() {
            let active = self.store.load_full();
            if active.generation == desired.manifest.generation
                && active.bundle_hash == desired.manifest.bundle_hash
            {
                // Крах произошёл после CAS, но до очистки `prepared`.
                state.prepared = None;
                persist_cache_state(&self.cache, state.clone()).await?;
            } else if active.generation.0 < desired.manifest.generation.0 {
                match self.complete_prepared(&desired, &active).await {
                    Ok(next) => {
                        state.previous_known_good = (active.bundle_hash != BundleHash::ZERO)
                            .then(|| CachedBundle::from_snapshot(&active));
                        state.active = Some(CachedBundle::from_snapshot(&next));
                        state.prepared = None;
                        persist_cache_state(&self.cache, state.clone()).await?;
                        recovered = Some((*next).clone());
                    }
                    Err(err) => {
                        tracing::warn!(
                            error = %err,
                            generation = %desired.manifest.generation,
                            "незавершённое намерение prepared отклонено при recovery"
                        );
                        self.telemetry.inc_config_activation_error();
                        state.prepared = None;
                        persist_cache_state(&self.cache, state.clone()).await?;
                    }
                }
            } else {
                state.prepared = None;
                persist_cache_state(&self.cache, state).await?;
            }
        }

        if let Some(snapshot) = &recovered {
            // Переотправляем `Activated` ACK восстановленного поколения: если предыдущий процесс
            // упал или потерял ACK, Control получит его сразу после запуска actor loop.
            let report = self.make_report(
                ApplyState::Activated,
                snapshot.generation,
                snapshot.bundle_hash,
                snapshot,
                Some("восстановлено из локального кэша".to_owned()),
            );
            self.queue_activated(report);
        }

        Ok(recovered.map(Arc::new))
    }

    async fn complete_prepared(
        &mut self,
        desired: &DesiredManifest,
        active: &RuntimeSnapshot,
    ) -> Result<Arc<RuntimeSnapshot>, ConfigError> {
        desired.validate(Some(active))?;
        let cache = self.cache.clone();
        let hash = desired.manifest.bundle_hash;
        let raw = tokio::task::spawn_blocking(move || cache.read_raw(hash))
            .await
            .map_err(|err| ConfigError::Recovery(format!("join read_raw: {err}")))?
            .map_err(|err| ConfigError::Recovery(format!("blob не прошёл проверку: {err}")))?;
        let next = decode_bundle_blocking(
            raw.to_vec(),
            desired.manifest.bundle_hash,
            desired.manifest.generation,
            desired.manifest.created_at_unix_ms,
        )
        .await?;
        let prepared = self.preparer.prepare(&next).await?;
        let activated = self
            .store
            .activate(Some(desired.expected_active_hash), next)?;
        self.active_prepared = Some(prepared);
        self.telemetry
            .set_config_active_generation(activated.generation.0);
        Ok(activated)
    }

    /// Запускает actor loop и возвращает хэндл для команд.
    pub fn spawn(mut self, cancel: CancellationToken) -> (ConfigManagerHandle, JoinHandle<()>)
    where
        P::Prepared: Sync,
    {
        let (tx, mut rx) = mpsc::channel(COMMAND_CHANNEL_CAPACITY);
        let handle = ConfigManagerHandle {
            tx,
            store: Arc::clone(&self.store),
        };
        if let Some(reporter) = &self.reporter {
            tokio::spawn(run_report_worker(
                Arc::clone(reporter),
                Arc::clone(&self.report_queue),
                self.options.clone(),
                cancel.child_token(),
            ));
        }
        let telemetry = self.telemetry.clone();
        let join = tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = cancel.cancelled() => break,
                    cmd = rx.recv() => {
                        let Some(cmd) = cmd else { break };
                        match cmd {
                            Command::Apply { desired, reply } => {
                                let result = self.apply_remote(desired).await;
                                let _ = reply.send(result);
                            }
                            Command::ApplyLocal {
                                snapshot,
                                context,
                                reply,
                            } => {
                                let result = self
                                    .apply_local_snapshot_with_context(snapshot, context)
                                    .await;
                                let _ = reply.send(result);
                            }
                            Command::Rollback { target, reply } => {
                                let result = self.apply_rollback(target).await;
                                let _ = reply.send(result);
                            }
                        }
                    }
                }
            }
            telemetry.set_config_active_generation(self.store.load().generation.0);
        });
        (handle, join)
    }

    fn make_report(
        &self,
        state: ApplyState,
        generation: Generation,
        bundle_hash: BundleHash,
        active: &RuntimeSnapshot,
        detail: Option<String>,
    ) -> ApplyReport {
        ApplyReport {
            agent_id: self.options.agent_id.clone(),
            cohort: self.options.cohort.clone(),
            generation,
            bundle_hash,
            state,
            active_generation: active.generation,
            active_hash: active.bundle_hash,
            detail,
            observed_at_unix_ms: now_unix_ms(),
        }
        .sanitized()
    }

    /// Ставит промежуточный отчёт (`Downloaded`/`Validated`/`Error`) в bounded-очередь без блокировки актора.
    ///
    /// Повтор для того же `(agent_id, generation)` заменяет прежний элемент очереди; при переполнении
    /// вытесняется самый старый промежуточный отчёт, чтобы сетевой шторм не раздувал память.
    fn emit_report(&self, report: &ApplyReport) {
        if self.reporter.is_some() {
            self.report_queue.push_progress(report.clone());
        }
    }

    /// Ставит финальный `Activated` отчёт в очередь надёжной фоновой доставки с джиттером.
    ///
    /// Отправка не блокирует actor loop и не зависит от повторного получения манифеста
    /// через long-poll/ETag. При поступлении более нового поколения ожидающий ACK заменяется.
    fn queue_activated(&self, report: ApplyReport) {
        debug_assert_eq!(report.state, ApplyState::Activated);
        self.report_queue.push_activated(report);
    }

    async fn reject(
        &self,
        active: &RuntimeSnapshot,
        desired: &DesiredManifest,
        error: ConfigError,
    ) -> ApplyReport {
        self.telemetry.inc_config_activation_error();
        let report = self.make_report(
            ApplyState::Error,
            desired.manifest.generation,
            desired.manifest.bundle_hash,
            active,
            Some(error.to_string()),
        );
        self.emit_report(&report);
        report
    }

    async fn apply_remote(&mut self, desired: DesiredManifest) -> Result<ApplyReport, ConfigError> {
        let active = self.store.load_full();
        if active.generation == desired.manifest.generation
            && active.bundle_hash == desired.manifest.bundle_hash
        {
            let mut state = load_cache_state(&self.cache).await?;
            if state.prepared.as_ref() == Some(&desired) {
                state.previous_known_good =
                    state.active.replace(CachedBundle::from_snapshot(&active));
                state.prepared = None;
                persist_cache_state(&self.cache, state.clone()).await?;
            }
            // Целевой `(generation, bundle_hash)` уже активен: отвечаем идемпотентным
            // `Activated` без повторного CAS и без проверки `expected_active_hash`, поскольку
            // Control уже мог обновить персональный fencing-хеш после нашего ACK.
            self.telemetry
                .set_config_active_generation(active.generation.0);
            let report = self.make_report(
                ApplyState::Activated,
                desired.manifest.generation,
                desired.manifest.bundle_hash,
                &active,
                None,
            );
            self.queue_activated(report.clone());
            return Ok(report);
        }

        if let Err(err) = desired.validate(Some(&active)) {
            return Ok(self
                .reject(&active, &desired, ConfigError::Manifest(err))
                .await);
        }

        let max_bytes = self.options.effective_max_bytes();
        let hash = desired.manifest.bundle_hash;
        let cached_raw = {
            let cache = self.cache.clone();
            tokio::task::spawn_blocking(move || {
                if cache.contains_valid(hash) {
                    cache.read_raw(hash).map(Some)
                } else {
                    Ok(None)
                }
            })
            .await
            .map_err(|err| ConfigError::Cache(format!("join read_raw: {err}")))?
        };
        let bytes = match cached_raw {
            Ok(Some(bytes)) => bytes,
            Err(err) => return Ok(self.reject(&active, &desired, err).await),
            Ok(None) => {
                let Some(fetcher) = self.fetcher.clone() else {
                    return Ok(self
                        .reject(
                            &active,
                            &desired,
                            ConfigError::ControlTransport(
                                "remote fetcher не настроен, а бандла нет в локальном кэше"
                                    .to_owned(),
                            ),
                        )
                        .await);
                };
                let timeout = self.options.fetch_timeout;
                let fetched = tokio::time::timeout(timeout, fetcher.fetch(hash, max_bytes)).await;
                let bytes = match fetched {
                    Ok(Ok(bytes)) => bytes,
                    Ok(Err(err)) => return Ok(self.reject(&active, &desired, err).await),
                    Err(_) => {
                        return Ok(self
                            .reject(
                                &active,
                                &desired,
                                ConfigError::ControlTransport(format!(
                                    "таймаут скачивания бандла {timeout:?}"
                                )),
                            )
                            .await);
                    }
                };
                if let Err(err) = verify_bundle_bytes(&bytes, hash, max_bytes) {
                    return Ok(self.reject(&active, &desired, err).await);
                }
                let cache = self.cache.clone();
                let persist_bytes = bytes.clone();
                let persist_result =
                    tokio::task::spawn_blocking(move || cache.put(hash, &persist_bytes)).await;
                match persist_result {
                    Ok(Ok(())) => {}
                    Ok(Err(err)) => return Ok(self.reject(&active, &desired, err).await),
                    Err(err) => {
                        return Ok(self
                            .reject(
                                &active,
                                &desired,
                                ConfigError::Cache(format!("join put: {err}")),
                            )
                            .await);
                    }
                }
                bytes
            }
        };

        self.emit_report(&self.make_report(
            ApplyState::Downloaded,
            desired.manifest.generation,
            hash,
            &active,
            None,
        ));

        let next = match decode_bundle_blocking(
            bytes.to_vec(),
            hash,
            desired.manifest.generation,
            desired.manifest.created_at_unix_ms,
        )
        .await
        {
            Ok(snapshot) => snapshot,
            Err(err) => {
                return Ok(self.reject(&active, &desired, err).await);
            }
        };

        if let Err(err) = self.preflight_candidate(&next) {
            return Ok(self.reject(&active, &desired, err).await);
        }

        let prepared = match self.preparer.prepare(&next).await {
            Ok(prepared) => prepared,
            Err(err) => return Ok(self.reject(&active, &desired, err).await),
        };

        self.emit_report(&self.make_report(
            ApplyState::Validated,
            desired.manifest.generation,
            hash,
            &active,
            None,
        ));

        let mut state = load_cache_state(&self.cache).await?;
        state.prepared = Some(desired.clone());
        if let Err(err) = persist_cache_state(&self.cache, state.clone()).await {
            return Ok(self.reject(&active, &desired, err).await);
        }

        let next_arc = match self
            .store
            .activate(Some(desired.expected_active_hash), next)
        {
            Ok(activated) => activated,
            Err(err) => {
                state.prepared = None;
                let _ = persist_cache_state(&self.cache, state).await;
                return Ok(self
                    .reject(&active, &desired, ConfigError::Snapshot(err))
                    .await);
            }
        };
        self.active_prepared = Some(prepared);

        state.previous_known_good =
            (active.bundle_hash != BundleHash::ZERO).then(|| CachedBundle::from_snapshot(&active));
        state.active = Some(CachedBundle::from_snapshot(&next_arc));
        state.prepared = None;
        if let Err(err) = persist_cache_state(&self.cache, state).await {
            self.telemetry.inc_config_activation_error();
            tracing::error!(error = %err, generation = %next_arc.generation, "CAS выполнен, но не удалось сохранить state.json");
            return Ok(self.make_report(
                ApplyState::Error,
                desired.manifest.generation,
                hash,
                &active,
                Some(format!(
                    "снапшот активирован в памяти, ошибка записи state.json: {err}"
                )),
            ));
        }

        self.telemetry
            .set_config_active_generation(next_arc.generation.0);
        let report = self.make_report(
            ApplyState::Activated,
            next_arc.generation,
            next_arc.bundle_hash,
            &next_arc,
            None,
        );
        self.queue_activated(report.clone());
        Ok(report)
    }

    /// Активирует начальный локальный known-good снапшот при старте (`&mut self`, до `spawn`).
    ///
    /// Использует тот же конвейер prepare → durable `prepared` → CAS → durable `active`,
    /// что и горячий reload через actor loop, но вызывается до открытия сетевых слушателей.
    pub async fn apply_bootstrap(
        &mut self,
        snapshot: RuntimeSnapshot,
    ) -> Result<Arc<RuntimeSnapshot>, ConfigError> {
        self.apply_local_snapshot(snapshot).await
    }

    async fn apply_local_snapshot(
        &mut self,
        snapshot: RuntimeSnapshot,
    ) -> Result<Arc<RuntimeSnapshot>, ConfigError> {
        self.apply_local_snapshot_with_context(snapshot, None).await
    }

    async fn apply_local_snapshot_with_context(
        &mut self,
        mut snapshot: RuntimeSnapshot,
        context: Option<LocalRouteContext>,
    ) -> Result<Arc<RuntimeSnapshot>, ConfigError> {
        let active = self.store.load_full();
        snapshot.bundle_hash = snapshot.compute_bundle_hash()?;
        snapshot.verify_integrity()?;
        // Для локального кандидата preflight проверяется его собственным контекстом;
        // сохранённое поле обновится ниже только после успешного CAS в store.
        if let Err(err) = self.preflight_candidate_with(
            &snapshot,
            context.as_ref().or(self.local_route_context.as_ref()),
        ) {
            self.telemetry.inc_config_activation_error();
            return Err(err);
        }
        if snapshot.generation.0 <= active.generation.0 {
            self.telemetry.inc_config_activation_error();
            return Err(rouse_core::SnapshotError::StaleGeneration {
                active: active.generation,
                candidate: snapshot.generation,
            }
            .into());
        }
        let prepared = self.preparer.prepare(&snapshot).await.inspect_err(|_| {
            self.telemetry.inc_config_activation_error();
        })?;
        let canonical = snapshot.canonical_bytes()?;
        let desired = DesiredManifest {
            manifest: BundleManifest {
                generation: snapshot.generation,
                bundle_hash: snapshot.bundle_hash,
                previous_known_good: None,
                target_cohorts: vec![self.options.cohort.clone()],
                created_at_unix_ms: snapshot.created_at_unix_ms,
            },
            expected_active_hash: active.bundle_hash,
        };
        let cache = self.cache.clone();
        let hash = snapshot.bundle_hash;
        tokio::task::spawn_blocking(move || cache.put(hash, &canonical))
            .await
            .map_err(|err| ConfigError::Cache(format!("join put: {err}")))??;
        let mut state = load_cache_state(&self.cache).await?;
        state.prepared = Some(desired);
        persist_cache_state(&self.cache, state.clone()).await?;
        let activated = match self
            .store
            .activate(Some(active.bundle_hash), snapshot.clone())
        {
            Ok(activated) => activated,
            Err(err) => {
                state.prepared = None;
                let _ = persist_cache_state(&self.cache, state).await;
                self.telemetry.inc_config_activation_error();
                return Err(err.into());
            }
        };
        self.active_prepared = Some(prepared);
        if let Some(ctx) = context {
            self.local_route_context = Some(ctx);
        }
        state.previous_known_good =
            (active.bundle_hash != BundleHash::ZERO).then(|| CachedBundle::from_snapshot(&active));
        state.active = Some(CachedBundle::from_snapshot(&activated));
        state.prepared = None;
        persist_cache_state(&self.cache, state).await?;
        self.telemetry
            .set_config_active_generation(activated.generation.0);
        Ok(activated)
    }

    async fn apply_rollback(
        &mut self,
        target: RuntimeSnapshot,
    ) -> Result<ApplyReport, ConfigError> {
        let active = self.store.load_full();
        let generation = Generation(active.generation.0.saturating_add(1));
        let rolled = match target.rebased(generation, now_unix_ms()) {
            Ok(snapshot) => snapshot,
            Err(err) => {
                self.telemetry.inc_config_activation_error();
                return Err(err.into());
            }
        };
        let canonical = rolled.canonical_bytes()?;
        let desired = DesiredManifest {
            manifest: BundleManifest {
                generation: rolled.generation,
                bundle_hash: rolled.bundle_hash,
                previous_known_good: Some(target.bundle_hash),
                target_cohorts: vec![self.options.cohort.clone()],
                created_at_unix_ms: rolled.created_at_unix_ms,
            },
            expected_active_hash: active.bundle_hash,
        };
        let cache = self.cache.clone();
        let hash = rolled.bundle_hash;
        tokio::task::spawn_blocking(move || cache.put(hash, &canonical))
            .await
            .map_err(|err| ConfigError::Cache(format!("join put: {err}")))??;

        let prepared = match self.preparer.prepare(&rolled).await {
            Ok(prepared) => prepared,
            Err(err) => return Ok(self.reject(&active, &desired, err).await),
        };
        let mut state = load_cache_state(&self.cache).await?;
        state.prepared = Some(desired.clone());
        persist_cache_state(&self.cache, state.clone()).await?;
        let activated = match self
            .store
            .activate(Some(desired.expected_active_hash), rolled.clone())
        {
            Ok(activated) => activated,
            Err(err) => {
                state.prepared = None;
                let _ = persist_cache_state(&self.cache, state).await;
                return Ok(self
                    .reject(&active, &desired, ConfigError::Snapshot(err))
                    .await);
            }
        };
        self.active_prepared = Some(prepared);
        state.previous_known_good =
            (active.bundle_hash != BundleHash::ZERO).then(|| CachedBundle::from_snapshot(&active));
        state.active = Some(CachedBundle::from_snapshot(&activated));
        state.prepared = None;
        persist_cache_state(&self.cache, state).await?;
        self.telemetry
            .set_config_active_generation(activated.generation.0);
        let report = self.make_report(
            ApplyState::Activated,
            activated.generation,
            activated.bundle_hash,
            &activated,
            Some(format!("rollback на семантику {hash}")),
        );
        self.queue_activated(report.clone());
        Ok(report)
    }
}

/// Bounded-очередь исходящих отчётов с coalescing по `(agent_id, cohort, generation)`.
#[derive(Default)]
struct ReportQueue {
    entries: Mutex<VecDeque<ApplyReport>>,
    notify: tokio::sync::Notify,
}

impl ReportQueue {
    fn lock(&self) -> std::sync::MutexGuard<'_, VecDeque<ApplyReport>> {
        self.entries.lock().unwrap_or_else(|err| err.into_inner())
    }

    fn push_progress(&self, report: ApplyReport) {
        {
            let mut entries = self.lock();
            // Промежуточное состояние того же поколения заменяется более свежим на той же позиции.
            if let Some(existing) = entries.iter_mut().find(|item| {
                item.agent_id == report.agent_id
                    && item.cohort == report.cohort
                    && item.generation == report.generation
                    && item.state != ApplyState::Activated
            }) {
                *existing = report;
            } else {
                self.make_room(&mut entries);
                entries.push_back(report);
            }
        }
        self.notify.notify_one();
    }

    fn push_activated(&self, report: ApplyReport) {
        {
            let mut entries = self.lock();
            // Финальная активация поглощает ожидающие промежуточные отчёты своего поколения
            // и заменяет любой более старый неподтверждённый `Activated` этого агента.
            entries.retain(|item| {
                !(item.agent_id == report.agent_id
                    && item.cohort == report.cohort
                    && (item.state == ApplyState::Activated
                        || item.generation == report.generation))
            });
            self.make_room(&mut entries);
            entries.push_back(report);
        }
        self.notify.notify_one();
    }

    /// Освобождает слот перед вставкой: сначала вытесняет самый старый промежуточный отчёт,
    /// затем самый старый `Error`. Ожидающий `Activated` не вытесняется, пока в очереди есть
    /// отчёты других состояний; жёсткий лимит ёмкости соблюдается всегда.
    fn make_room(&self, entries: &mut VecDeque<ApplyReport>) {
        if entries.len() < REPORT_QUEUE_CAPACITY {
            return;
        }
        let evict = entries
            .iter()
            .position(|item| !matches!(item.state, ApplyState::Activated | ApplyState::Error))
            .or_else(|| {
                entries
                    .iter()
                    .position(|item| item.state == ApplyState::Error)
            })
            .or_else(|| {
                tracing::error!(
                    capacity = REPORT_QUEUE_CAPACITY,
                    "очередь Control заполнена только финальными Activated: вытеснен старейший"
                );
                Some(0)
            });
        if let Some(removed) = evict.and_then(|pos| entries.remove(pos)) {
            tracing::warn!(
                generation = %removed.generation,
                state = ?removed.state,
                capacity = REPORT_QUEUE_CAPACITY,
                "очередь отчётов Control переполнена: вытеснен старый отчёт"
            );
        }
    }

    fn pop_front(&self) -> Option<ApplyReport> {
        self.lock().pop_front()
    }

    /// Извлекает до `max` следующих промежуточных отчётов для пакетной отправки одним HTTP-запросом.
    fn drain_progress(&self, max: usize) -> Vec<ApplyReport> {
        let mut entries = self.lock();
        let mut out = Vec::with_capacity(max);
        while out.len() < max {
            if entries
                .front()
                .is_none_or(|item| item.state == ApplyState::Activated)
            {
                break;
            }
            if let Some(item) = entries.pop_front() {
                out.push(item);
            }
        }
        out
    }

    /// Возвращает `true`, если в очереди уже есть `Activated` для указанного поколения.
    fn has_activated_for(&self, reports: &[ApplyReport]) -> bool {
        let entries = self.lock();
        entries.iter().any(|item| {
            item.state == ApplyState::Activated
                && reports.iter().any(|sent| {
                    sent.agent_id == item.agent_id
                        && sent.cohort == item.cohort
                        && sent.generation == item.generation
                })
        })
    }

    /// Возвращает `true`, если в очереди появился `Activated` другого поколения того же агента.
    fn has_newer_activated(&self, current: &ApplyReport) -> bool {
        let entries = self.lock();
        entries.iter().any(|item| {
            item.agent_id == current.agent_id
                && item.cohort == current.cohort
                && item.state == ApplyState::Activated
                && item.generation != current.generation
        })
    }
}

/// Лёгкий детерминированный PRNG (SplitMix64) для джиттера без внешних зависимостей.
#[derive(Debug, Clone)]
struct JitterRng(u64);

impl JitterRng {
    fn new(seed: u64) -> Self {
        Self(seed)
    }

    fn from_entropy() -> Self {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |d| d.as_nanos() as u64);
        Self::new(nanos ^ (u64::from(std::process::id()) << 32) ^ 0x9E37_79B9_7F4A_7C15)
    }

    fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    /// Равномерная задержка в `[0, max]` (full jitter).
    fn full_jitter(&mut self, max: Duration) -> Duration {
        if max.is_zero() {
            return Duration::ZERO;
        }
        let max_nanos = max.as_nanos().min(u128::from(u64::MAX)) as u64;
        let unit = u128::from(self.next_u64() >> 11);
        let nanos = unit * u128::from(max_nanos) / ((1u128 << 53) - 1);
        Duration::from_nanos(nanos as u64)
    }
}

/// Фоновый отправитель отчётов `ApplyReport` с coalescing, пакетной отправкой и full-jitter backoff.
///
/// - `Activated` ACK перед первой попыткой ожидает случайный джиттер `0..=report_initial_jitter`,
///   чтобы одновременно восстановившиеся агенты не создавали синхронный ACK storm.
/// - Любой отчёт (включая `Downloaded`, `Validated`, `Error`) при временной ошибке повторяется
///   через `Uniform(0, min(max_backoff, initial_backoff * 2^attempt))`.
/// - Непрерывные промежуточные отчёты объединяются в один `report_batch` (до 32 элементов).
async fn run_report_worker(
    reporter: Arc<dyn DynControlReporter>,
    queue: Arc<ReportQueue>,
    options: ConfigManagerOptions,
    cancel: CancellationToken,
) {
    let mut rng = options
        .report_jitter_seed
        .map_or_else(JitterRng::from_entropy, JitterRng::new);
    let mut batch: Vec<ApplyReport> = Vec::new();
    let mut attempt = 0u32;
    let mut first_attempt = true;

    'outer: while !cancel.is_cancelled() {
        if batch.is_empty() {
            let Some(next) = queue.pop_front() else {
                tokio::select! {
                    _ = cancel.cancelled() => break,
                    _ = queue.notify.notified() => {}
                }
                continue;
            };
            let is_activated = next.state == ApplyState::Activated;
            batch.push(next);
            if !is_activated {
                batch.extend(queue.drain_progress(REPORT_BATCH_SIZE - 1));
            }
            attempt = 0;
            first_attempt = true;
        }

        let Some(head) = batch.first().cloned() else {
            continue;
        };
        if first_attempt
            && head.state == ApplyState::Activated
            && !options.report_initial_jitter.is_zero()
        {
            let jitter = rng.full_jitter(options.report_initial_jitter);
            tokio::select! {
                _ = cancel.cancelled() => break,
                _ = tokio::time::sleep(jitter) => {}
            }
        }
        first_attempt = false;

        if head.state != ApplyState::Activated && queue.has_activated_for(&batch) {
            // Пока ждали джиттер или перепланирования, финальный Activated уже встал в очередь.
            batch.clear();
            continue;
        }

        let send_result = if batch.len() == 1 {
            reporter.report(head.clone()).await
        } else {
            reporter.report_batch(batch.clone()).await
        };

        match send_result {
            Ok(()) => {
                batch.clear();
            }
            Err(err) => {
                let cap = options.report_max_backoff.min(
                    options
                        .report_initial_backoff
                        .saturating_mul(1u32 << attempt.min(20)),
                );
                let delay = rng.full_jitter(cap);
                tracing::warn!(
                    error = %err,
                    generation = %head.generation,
                    state = ?head.state,
                    attempt,
                    retry_in = ?delay,
                    "не удалось доставить отчёт в Control plane, повтор с full-jitter backoff"
                );
                attempt = attempt.saturating_add(1);
                let is_stale = || {
                    if head.state == ApplyState::Activated {
                        queue.has_newer_activated(&head)
                    } else {
                        queue.has_activated_for(&batch)
                    }
                };
                if is_stale() {
                    // Активация текущего поколения уже в очереди или пришло более новое поколение:
                    // промежуточные ретраи устарели, а старый `Activated` заменяется новым.
                    batch.clear();
                    continue;
                }
                let deadline = tokio::time::Instant::now() + delay;
                loop {
                    if is_stale() {
                        batch.clear();
                        continue 'outer;
                    }
                    let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
                    if remaining.is_zero() {
                        break;
                    }
                    tokio::select! {
                        _ = cancel.cancelled() => break 'outer,
                        _ = tokio::time::sleep(remaining) => break,
                        // Пробуждение по несвязанному отчёту не сбрасывает выбранный full-jitter:
                        // перепроверяем устаревание и досыпаем оставшееся до `deadline`.
                        _ = queue.notify.notified() => {}
                    }
                }
            }
        }
    }
}

fn now_unix_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_report(generation: u64, state: ApplyState) -> ApplyReport {
        let hash = BundleHash::compute(&[generation as u8]);
        ApplyReport {
            agent_id: "agent-1".to_owned(),
            cohort: "canary".to_owned(),
            generation: Generation(generation),
            bundle_hash: hash,
            state,
            active_generation: Generation(generation),
            active_hash: hash,
            detail: None,
            observed_at_unix_ms: now_unix_ms(),
        }
    }

    #[test]
    fn jitter_rng_is_deterministic_and_bounded() {
        let max = Duration::from_millis(500);
        let mut first = JitterRng::new(7);
        let mut second = JitterRng::new(7);
        let mut other = JitterRng::new(8);
        let seq_first: Vec<Duration> = (0..64).map(|_| first.full_jitter(max)).collect();
        let seq_second: Vec<Duration> = (0..64).map(|_| second.full_jitter(max)).collect();
        let seq_other: Vec<Duration> = (0..64).map(|_| other.full_jitter(max)).collect();

        assert_eq!(seq_first, seq_second, "один seed обязан давать один ряд");
        assert_ne!(
            seq_first, seq_other,
            "разные seed обязаны давать разные ряды"
        );
        assert!(seq_first.iter().all(|d| *d <= max));
        assert!(seq_first.windows(2).any(|w| w[0] != w[1]));
        assert_eq!(
            JitterRng::new(1).full_jitter(Duration::ZERO),
            Duration::ZERO
        );
    }

    #[test]
    fn report_queue_coalesces_progress_and_replaces_activated() {
        let queue = ReportQueue::default();
        queue.push_progress(test_report(1, ApplyState::Downloaded));
        queue.push_progress(test_report(1, ApplyState::Validated));
        queue.push_progress(test_report(2, ApplyState::Downloaded));
        assert_eq!(queue.lock().len(), 2);

        queue.push_activated(test_report(2, ApplyState::Activated));
        let entries = queue.lock();
        assert_eq!(entries.len(), 2);
        assert_eq!(entries[0].state, ApplyState::Validated);
        assert_eq!(entries[1].generation, Generation(2));
        drop(entries);

        // Новый Activated вытесняет ещё не подтверждённый Activated предыдущего поколения.
        queue.push_activated(test_report(3, ApplyState::Activated));
        let entries = queue.lock();
        assert_eq!(entries.len(), 2);
        assert_eq!(entries[1].generation, Generation(3));
        drop(entries);

        let drained = queue.drain_progress(10);
        assert_eq!(drained.len(), 1);
        assert_eq!(drained[0].generation, Generation(1));
        assert_eq!(
            queue.pop_front().map(|r| r.state),
            Some(ApplyState::Activated)
        );
        assert!(queue.pop_front().is_none());
    }

    #[test]
    fn report_queue_is_bounded_and_evicts_transient_before_terminal() {
        let queue = ReportQueue::default();
        queue.push_activated(test_report(1, ApplyState::Activated));
        for i in 0..(REPORT_QUEUE_CAPACITY - 1) {
            queue.push_progress(test_report(100 + i as u64, ApplyState::Downloaded));
        }
        assert_eq!(queue.lock().len(), REPORT_QUEUE_CAPACITY);

        queue.push_progress(test_report(999, ApplyState::Validated));
        let entries = queue.lock();
        assert_eq!(entries.len(), REPORT_QUEUE_CAPACITY);
        assert_eq!(entries[0].state, ApplyState::Activated);
        assert_eq!(entries[0].generation, Generation(1));
        assert_eq!(entries.back().map(|r| r.generation), Some(Generation(999)));
    }

    #[test]
    fn report_queue_never_evicts_activated_when_full_of_terminal_reports() {
        let queue = ReportQueue::default();
        queue.push_activated(test_report(1, ApplyState::Activated));
        for i in 0..(REPORT_QUEUE_CAPACITY - 1) {
            queue.push_progress(test_report(100 + i as u64, ApplyState::Error));
        }
        assert_eq!(queue.lock().len(), REPORT_QUEUE_CAPACITY);

        // Новый progress вытесняет старейший Error, а финальный Activated остаётся на месте.
        queue.push_progress(test_report(999, ApplyState::Validated));
        {
            let entries = queue.lock();
            assert_eq!(entries.len(), REPORT_QUEUE_CAPACITY);
            assert_eq!(entries[0].state, ApplyState::Activated);
            assert_eq!(entries[0].generation, Generation(1));
            assert_eq!(entries.back().map(|r| r.generation), Some(Generation(999)));
        }

        // Новый Activated другого поколения заменяет предыдущий Activated и освобождает слот
        // даже в полностью заполненной терминальными отчётами очереди.
        queue.push_activated(test_report(2, ApplyState::Activated));
        let entries = queue.lock();
        assert_eq!(entries.len(), REPORT_QUEUE_CAPACITY);
        assert!(
            entries
                .iter()
                .any(|r| { r.state == ApplyState::Activated && r.generation == Generation(2) })
        );
        assert!(
            !entries
                .iter()
                .any(|r| { r.state == ApplyState::Activated && r.generation == Generation(1) })
        );
    }

    struct FlakyReporter {
        fail_calls: std::sync::atomic::AtomicUsize,
        calls: Mutex<Vec<Vec<ApplyReport>>>,
        delivered: Mutex<Vec<ApplyReport>>,
        entered: Option<Arc<tokio::sync::Notify>>,
        release: Option<Arc<tokio::sync::Notify>>,
    }

    impl FlakyReporter {
        fn new(fail_calls: usize) -> Self {
            Self {
                fail_calls: std::sync::atomic::AtomicUsize::new(fail_calls),
                calls: Mutex::new(Vec::new()),
                delivered: Mutex::new(Vec::new()),
                entered: None,
                release: None,
            }
        }

        fn gated(fail_calls: usize) -> (Self, Arc<tokio::sync::Notify>, Arc<tokio::sync::Notify>) {
            let entered = Arc::new(tokio::sync::Notify::new());
            let release = Arc::new(tokio::sync::Notify::new());
            let reporter = Self {
                entered: Some(Arc::clone(&entered)),
                release: Some(Arc::clone(&release)),
                ..Self::new(fail_calls)
            };
            (reporter, entered, release)
        }
    }

    impl ControlReporter for FlakyReporter {
        async fn report(&self, report: ApplyReport) -> Result<(), ConfigError> {
            ControlReporter::report_batch(self, vec![report]).await
        }

        async fn report_batch(&self, reports: Vec<ApplyReport>) -> Result<(), ConfigError> {
            self.calls
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .push(reports.clone());
            if let Some(entered) = &self.entered {
                entered.notify_one();
            }
            if self
                .fail_calls
                .try_update(
                    std::sync::atomic::Ordering::SeqCst,
                    std::sync::atomic::Ordering::SeqCst,
                    |left| left.checked_sub(1),
                )
                .is_ok()
            {
                if let Some(release) = &self.release {
                    release.notified().await;
                }
                return Err(ConfigError::Parse("временный сбой Control".to_owned()));
            }
            self.delivered
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .extend(reports);
            Ok(())
        }
    }

    fn fast_worker_options(seed: u64) -> ConfigManagerOptions {
        ConfigManagerOptions {
            report_initial_jitter: Duration::from_millis(30),
            report_initial_backoff: Duration::from_millis(5),
            report_max_backoff: Duration::from_millis(20),
            report_jitter_seed: Some(seed),
            ..ConfigManagerOptions::default()
        }
    }

    #[tokio::test]
    async fn report_worker_batches_progress_and_retries_all_states() {
        let reporter = Arc::new(FlakyReporter::new(1));
        let queue = Arc::new(ReportQueue::default());
        // Downloaded + Validated одного поколения схлопываются в Validated, плюс Downloaded второго поколения.
        queue.push_progress(test_report(1, ApplyState::Downloaded));
        queue.push_progress(test_report(1, ApplyState::Validated));
        queue.push_progress(test_report(2, ApplyState::Downloaded));

        let cancel = CancellationToken::new();
        let worker = tokio::spawn(run_report_worker(
            reporter.clone(),
            Arc::clone(&queue),
            fast_worker_options(11),
            cancel.child_token(),
        ));

        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                if reporter.delivered.lock().unwrap().len() == 2 {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap_or_else(|_| {
            panic!(
                "промежуточный батч не доставлен: calls={:?}, delivered={:?}",
                reporter.calls.lock().unwrap(),
                reporter.delivered.lock().unwrap()
            )
        });
        {
            let delivered: Vec<ApplyState> = reporter
                .delivered
                .lock()
                .unwrap()
                .iter()
                .map(|r| r.state)
                .collect();
            assert_eq!(
                delivered,
                vec![ApplyState::Validated, ApplyState::Downloaded]
            );
        }

        queue.push_activated(test_report(1, ApplyState::Activated));
        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                if reporter.delivered.lock().unwrap().len() == 3 {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("Activated обязан быть доставлен");

        {
            let calls = reporter.calls.lock().unwrap();
            assert_eq!(calls.len(), 3);
            assert_eq!(
                calls[0].len(),
                2,
                "промежуточные отчёты уходят одним батчем"
            );
            assert_eq!(calls[1].len(), 2, "при ретрае батч сохраняется");
            assert_eq!(calls[2].len(), 1);
        }
        cancel.cancel();
        worker.await.unwrap();
    }

    #[tokio::test]
    async fn report_worker_drops_stale_progress_retry_after_activation() {
        let (reporter, entered, release) = FlakyReporter::gated(1);
        let reporter = Arc::new(reporter);
        let queue = Arc::new(ReportQueue::default());
        queue.push_progress(test_report(1, ApplyState::Downloaded));

        let cancel = CancellationToken::new();
        let mut options = fast_worker_options(23);
        options.report_initial_backoff = Duration::from_millis(200);
        options.report_max_backoff = Duration::from_millis(400);
        let worker = tokio::spawn(run_report_worker(
            reporter.clone(),
            Arc::clone(&queue),
            options,
            cancel.child_token(),
        ));
        // Первый Downloaded зашёл в сетевой вызов; пока он в полёте, приходит Activated.
        entered.notified().await;
        queue.push_activated(test_report(1, ApplyState::Activated));
        let started = tokio::time::Instant::now();
        release.notify_one();

        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                if reporter
                    .delivered
                    .lock()
                    .unwrap()
                    .iter()
                    .any(|r| r.state == ApplyState::Activated)
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
        })
        .await
        .expect("Activated не должен ждать истечения backoff устаревшего Downloaded");
        assert!(
            started.elapsed() < Duration::from_millis(180),
            "ретрай устаревшего прогресса отброшен при появлении Activated"
        );

        {
            let delivered = reporter.delivered.lock().unwrap();
            assert_eq!(delivered.len(), 1);
            assert_eq!(delivered[0].state, ApplyState::Activated);
        }
        cancel.cancel();
        worker.await.unwrap();
    }

    #[tokio::test]
    async fn report_worker_unrelated_notify_does_not_reset_full_jitter_backoff() {
        let (reporter, entered, release) = FlakyReporter::gated(1);
        let reporter = Arc::new(reporter);
        let queue = Arc::new(ReportQueue::default());
        queue.push_progress(test_report(1, ApplyState::Downloaded));

        let seed = 42;
        let backoff_cap = Duration::from_millis(120);
        let expected_delay = JitterRng::new(seed).full_jitter(backoff_cap);
        assert!(
            expected_delay >= Duration::from_millis(40),
            "для проверки нужен ненулевой backoff: {expected_delay:?}"
        );

        let mut options = fast_worker_options(seed);
        options.report_initial_jitter = Duration::ZERO;
        options.report_initial_backoff = backoff_cap;
        options.report_max_backoff = backoff_cap;
        let cancel = CancellationToken::new();
        let worker = tokio::spawn(run_report_worker(
            reporter.clone(),
            Arc::clone(&queue),
            options,
            cancel.child_token(),
        ));

        entered.notified().await;
        let failed_at = std::time::Instant::now();
        release.notify_one();
        // Пока идёт full-jitter backoff, в очередь попадает несвязанный отчёт (другое поколение).
        tokio::time::sleep(Duration::from_millis(15)).await;
        queue.push_progress(test_report(99, ApplyState::Downloaded));

        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                if reporter.calls.lock().unwrap().len() >= 2 {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
        })
        .await
        .expect("ретрай актуального батча должен состояться");

        let elapsed = failed_at.elapsed();
        assert!(
            elapsed + Duration::from_millis(10) >= expected_delay,
            "чужой Notify не должен сбрасывать или укорачивать backoff: elapsed={elapsed:?}, expected={expected_delay:?}"
        );
        cancel.cancel();
        worker.await.unwrap();
    }

    struct StaticBundles(std::collections::HashMap<BundleHash, Bytes>);

    impl BundleFetcher for StaticBundles {
        async fn fetch(
            &self,
            expected_hash: BundleHash,
            max_bytes: u64,
        ) -> Result<Bytes, ConfigError> {
            let bytes = self
                .0
                .get(&expected_hash)
                .cloned()
                .ok_or_else(|| ConfigError::ControlTransport("bundle не найден".to_owned()))?;
            if bytes.len() as u64 > max_bytes {
                return Err(ConfigError::BundleTooLarge {
                    actual: bytes.len(),
                    limit: max_bytes,
                });
            }
            Ok(bytes)
        }
    }

    fn local_ctx_snapshot(generation: u64) -> RuntimeSnapshot {
        use rouse_core::{
            Compression, PoolConfig, ReplicaConfig, RouteSnapshot, SchemaSnapshot, ShardPolicy,
            StreamRoute,
        };

        let mut pools = std::collections::BTreeMap::new();
        pools.insert(
            "default".to_owned(),
            PoolConfig {
                replicas: vec![ReplicaConfig {
                    endpoint: "http://127.0.0.1:8123".to_owned(),
                    weight: 1,
                }],
                compression: Compression::None,
                max_in_flight: 4,
            },
        );
        let mut streams = std::collections::BTreeMap::new();
        streams.insert(
            "db.t".to_owned(),
            StreamRoute {
                default_pool: "default".to_owned(),
                policy: ShardPolicy::Explicit,
                shards: std::collections::BTreeMap::new(),
                pools,
                max_outbox_bytes: None,
                max_pending_batches: None,
                storage: rouse_core::StorageBackend::Disk,
                push_schema: None,
                schema_validation: false,
                batching: None,
                durability: None,
            },
        );
        let mut snap = RuntimeSnapshot {
            generation: Generation(generation),
            bundle_hash: BundleHash::ZERO,
            routes: RouteSnapshot {
                generation: Generation(generation),
                streams,
            },
            schemas: SchemaSnapshot {
                generation: Generation(generation),
                schemas: std::collections::BTreeMap::new(),
            },
            transforms: Vec::new(),
            created_at_unix_ms: generation * 1_000,
        };
        snap.bundle_hash = snap.compute_bundle_hash().unwrap();
        snap
    }

    fn remote_desired(snapshot: &RuntimeSnapshot, active: &RuntimeSnapshot) -> DesiredManifest {
        DesiredManifest {
            manifest: BundleManifest {
                generation: snapshot.generation,
                bundle_hash: snapshot.bundle_hash,
                previous_known_good: None,
                target_cohorts: vec!["canary".to_owned()],
                created_at_unix_ms: snapshot.created_at_unix_ms,
            },
            expected_active_hash: active.bundle_hash,
        }
    }

    #[tokio::test]
    async fn remote_preflight_unknown_sr_profile_nacks_before_cas_and_keeps_fencing_clean() {
        use rouse_core::{PushSchemaRouteConfig, RouteBatchingOverride};

        let dir = tempfile::tempdir().unwrap();
        let cache = DiskBundleCache::open(dir.path()).unwrap();
        let store = Arc::new(SnapshotStore::default());
        let telemetry = Telemetry::new();

        let ctx = LocalRouteContext {
            schema_registries: ["sr_main".to_owned()].into_iter().collect(),
            max_buffered_bytes: 4_096,
        };

        let v1 = local_ctx_snapshot(1);

        // 1. Неизвестный локальному TOML SR-профиль: NACK (ApplyState::Error) до CAS.
        let mut unknown_sr = local_ctx_snapshot(2);
        unknown_sr
            .routes
            .streams
            .get_mut("db.t")
            .unwrap()
            .push_schema = Some(PushSchemaRouteConfig {
            registry: Some("unknown_profile".to_owned()),
            ..PushSchemaRouteConfig::default()
        });
        unknown_sr.bundle_hash = unknown_sr.compute_bundle_hash().unwrap();

        // 2. max_bytes маршрута выше локального max_buffered_bytes.
        let mut too_big = local_ctx_snapshot(3);
        too_big.routes.streams.get_mut("db.t").unwrap().batching = Some(RouteBatchingOverride {
            max_bytes: Some(8_192),
            ..RouteBatchingOverride::default()
        });
        too_big.bundle_hash = too_big.compute_bundle_hash().unwrap();

        // 3. mapping_schema_id отсутствует в schemas снапшота.
        let mut bad_mapping = local_ctx_snapshot(4);
        bad_mapping
            .routes
            .streams
            .get_mut("db.t")
            .unwrap()
            .push_schema = Some(PushSchemaRouteConfig {
            registry: Some("sr_main".to_owned()),
            mapping_schema_id: Some(999),
            ..PushSchemaRouteConfig::default()
        });
        bad_mapping.bundle_hash = bad_mapping.compute_bundle_hash().unwrap();

        let mut good = local_ctx_snapshot(5);
        good.routes.streams.get_mut("db.t").unwrap().push_schema = Some(PushSchemaRouteConfig {
            registry: Some("sr_main".to_owned()),
            ..PushSchemaRouteConfig::default()
        });
        good.bundle_hash = good.compute_bundle_hash().unwrap();

        let mut bundles = std::collections::HashMap::new();
        for snap in [&v1, &unknown_sr, &too_big, &bad_mapping, &good] {
            bundles.insert(
                snap.bundle_hash,
                Bytes::from(snap.canonical_bytes().unwrap()),
            );
        }

        let mut manager = ConfigManager::new(
            Arc::clone(&store),
            cache.clone(),
            AgentPreparer,
            telemetry.clone(),
            ConfigManagerOptions::default(),
        )
        .with_fetcher(StaticBundles(bundles))
        .with_local_route_context(ctx.clone());

        let first = manager
            .apply_remote(remote_desired(&v1, &store.load_full()))
            .await
            .unwrap();
        assert_eq!(first.state, ApplyState::Activated);
        let v1_active = store.load_full();
        assert_eq!(v1_active.generation, Generation(1));
        assert_eq!(telemetry.config_active_generation(), 1);

        for bad in [&unknown_sr, &too_big, &bad_mapping] {
            let report = manager
                .apply_remote(remote_desired(bad, &v1_active))
                .await
                .unwrap();
            assert_eq!(
                report.state,
                ApplyState::Error,
                "битый бандл: {}",
                bad.bundle_hash
            );
            assert_eq!(report.active_generation, Generation(1));
            assert_eq!(report.active_hash, v1.bundle_hash);
            assert_eq!(store.load().generation, Generation(1));
            assert_eq!(store.load().bundle_hash, v1.bundle_hash);
            assert_eq!(telemetry.config_active_generation(), 1);
        }
        let state = cache.load_state().unwrap();
        assert!(
            state.prepared.is_none(),
            "отказанный бандл не оставляет prepared intent"
        );

        // Следующий валидный бандл с большим generation активируется штатно (fencing не отравлен).
        let ok = manager
            .apply_remote(remote_desired(&good, &v1_active))
            .await
            .unwrap();
        assert_eq!(ok.state, ApplyState::Activated);
        assert_eq!(store.load().generation, Generation(5));
        assert_eq!(store.load().bundle_hash, good.bundle_hash);
        assert_eq!(telemetry.config_active_generation(), 5);

        // Восстановление кэша при старте НЕ проверяет локальные SR-профили: если оператор удалил
        // профиль `sr_main` из нового TOML, агент всё равно поднимает durable active из кэша.
        let fresh_cache = DiskBundleCache::open(dir.path()).unwrap();
        let store2 = Arc::new(SnapshotStore::default());
        let mut recovery_manager = ConfigManager::new(
            Arc::clone(&store2),
            fresh_cache,
            AgentPreparer,
            Telemetry::new(),
            ConfigManagerOptions::default(),
        )
        .with_local_route_context(LocalRouteContext {
            schema_registries: std::collections::BTreeSet::new(),
            max_buffered_bytes: 1_024,
        });
        let recovered = recovery_manager.recover().await.unwrap();
        assert!(
            recovered.is_some(),
            "recover обязан восстановить активный кэш"
        );
        assert_eq!(store2.load().generation, Generation(5));
    }

    fn toml_config_with_stream(generation: u64, stream: &str) -> String {
        format!(
            "generation = {generation}\nlisten_http = \"127.0.0.1:0\"\n\n[routes.\"{stream}\"]\ndefault_pool = \"default\"\npolicy = {{ type = \"explicit\" }}\n\n[routes.\"{stream}\".pools.default]\ncompression = {{ Zstd = {{ level = 3 }} }}\nmax_in_flight = 4\n\n[[routes.\"{stream}\".pools.default.replicas]]\nendpoint = \"http://127.0.0.1:8123\"\nweight = 1\n"
        )
    }

    fn manager_for_cache(
        cache: &DiskBundleCache,
        store: &Arc<SnapshotStore>,
        telemetry: Telemetry,
    ) -> ConfigManager<AgentPreparer> {
        ConfigManager::new(
            Arc::clone(store),
            cache.clone(),
            AgentPreparer,
            telemetry,
            ConfigManagerOptions::default(),
        )
    }

    async fn seed_cache_with_toml(dir: &tempfile::TempDir, generation: u64, stream: &str) {
        use crate::config::ConfigSource as _;
        let cache = DiskBundleCache::open(dir.path()).unwrap();
        let store = Arc::new(SnapshotStore::default());
        let mut seed_manager = manager_for_cache(&cache, &store, Telemetry::new());
        let toml_path = dir.path().join("seed.toml");
        std::fs::write(&toml_path, toml_config_with_stream(generation, stream)).unwrap();
        let source =
            crate::config::LocalConfigSource::new(&toml_path, Arc::new(SnapshotStore::default()));
        let snap = source.load().await.unwrap();
        seed_manager.apply_bootstrap(snap).await.unwrap();
    }

    #[tokio::test]
    async fn recover_with_local_toml_preferred_bootstraps_toml_over_cached_gen5() {
        use crate::config::ConfigSource as _;

        let dir = tempfile::tempdir().unwrap();
        seed_cache_with_toml(&dir, 5, "db.cached_route_a").await;

        let toml_path = dir.path().join("agent.toml");
        std::fs::write(&toml_path, toml_config_with_stream(1, "db.toml_route_b")).unwrap();
        let local_source =
            crate::config::LocalConfigSource::new(&toml_path, Arc::new(SnapshotStore::default()));

        // Проверяем боевую связку main.rs для Static и Auto без [control]: recover_with -> load -> apply_bootstrap.
        for case in ["static", "auto-without-control"] {
            let cache = DiskBundleCache::open(dir.path()).unwrap();
            let store = Arc::new(SnapshotStore::default());
            let mut manager = manager_for_cache(&cache, &store, Telemetry::new());

            let recovered = manager
                .recover_with(RecoveryMode::LocalTomlPreferred)
                .await
                .unwrap_or_else(|err| panic!("{case}: recover_with не должен падать: {err}"));
            assert!(recovered.is_none(), "{case}: кэш не должен возвращаться");

            let initial = local_source.load().await.unwrap();
            let active = manager.apply_bootstrap(initial).await.unwrap();
            assert_eq!(active.generation, Generation(1), "{case}");
            let in_store = store.load_full();
            assert_eq!(in_store.generation, Generation(1), "{case}");
            assert!(in_store.routes.streams.contains_key("db.toml_route_b"));
            assert!(!in_store.routes.streams.contains_key("db.cached_route_a"));
            assert_eq!(
                cache.load_state().unwrap().active.map(|m| m.bundle_hash),
                Some(in_store.bundle_hash),
                "{case}: state.json должен указывать на снапшот TOML"
            );
        }
    }

    #[tokio::test]
    async fn recover_with_local_toml_preferred_survives_broken_state_json_and_keeps_cache_working()
    {
        use crate::config::ConfigSource as _;

        let dir = tempfile::tempdir().unwrap();
        seed_cache_with_toml(&dir, 5, "db.cached_route_a").await;
        std::fs::write(dir.path().join("state.json"), b"{\"active\": broken-json").unwrap();

        // Прежний recover() на том же битом state.json по-прежнему возвращает Err.
        let legacy_cache = DiskBundleCache::open(dir.path()).unwrap();
        let mut legacy_manager = manager_for_cache(
            &legacy_cache,
            &Arc::new(SnapshotStore::default()),
            Telemetry::new(),
        );
        assert!(
            legacy_manager.recover().await.is_err(),
            "FullCachePreferred / recover() обязан сохранять фатальную ошибку битого state.json"
        );

        // Static / LocalTomlPreferred: ошибка не фатальна, метрика растёт, TOML активируется.
        let cache = DiskBundleCache::open(dir.path()).unwrap();
        let store = Arc::new(SnapshotStore::default());
        let telemetry = Telemetry::new();
        let mut manager = manager_for_cache(&cache, &store, telemetry.clone());
        let recovered = manager
            .recover_with(RecoveryMode::LocalTomlPreferred)
            .await
            .expect("битый кэш не должен ронять LocalTomlPreferred");
        assert!(recovered.is_none());
        assert!(store.load_full().routes.streams.is_empty());
        assert!(telemetry.config_activation_errors() >= 1);

        let toml_path = dir.path().join("agent.toml");
        std::fs::write(&toml_path, toml_config_with_stream(1, "db.toml_route_b")).unwrap();
        let source =
            crate::config::LocalConfigSource::new(&toml_path, Arc::new(SnapshotStore::default()));
        let initial = source.load().await.unwrap();
        let active = manager.apply_bootstrap(initial).await.unwrap();
        assert_eq!(active.bundle_hash, store.load_full().bundle_hash);
        assert_eq!(store.load_full().generation, Generation(1));
        assert!(
            store
                .load_full()
                .routes
                .streams
                .contains_key("db.toml_route_b")
        );

        // Кэш остаётся рабочим для следующих снимков.
        let second_path = dir.path().join("agent2.toml");
        std::fs::write(&second_path, toml_config_with_stream(2, "db.toml_route_b")).unwrap();
        let source2 =
            crate::config::LocalConfigSource::new(&second_path, Arc::new(SnapshotStore::default()));
        let second = source2.load().await.unwrap();
        let next = manager.apply_bootstrap(second).await.unwrap();
        assert_eq!(next.generation, Generation(2));
        assert_eq!(
            cache.load_state().unwrap().active.map(|m| m.bundle_hash),
            Some(next.bundle_hash)
        );
    }

    #[tokio::test]
    async fn recover_with_full_cache_preferred_restores_cached_bundle_for_control_plane() {
        let dir = tempfile::tempdir().unwrap();
        seed_cache_with_toml(&dir, 5, "db.cached_route_a").await;

        let cache = DiskBundleCache::open(dir.path()).unwrap();
        let store = Arc::new(SnapshotStore::default());
        let telemetry = Telemetry::new();
        let mut manager = manager_for_cache(&cache, &store, telemetry.clone());

        let recovered = manager
            .recover_with(RecoveryMode::FullCachePreferred)
            .await
            .unwrap()
            .expect("валидный кэш должен восстанавливаться в CP continuity режиме");
        assert_eq!(recovered.generation, Generation(5));
        assert!(recovered.routes.streams.contains_key("db.cached_route_a"));
        assert_eq!(store.load_full().bundle_hash, recovered.bundle_hash);
        assert_eq!(telemetry.config_active_generation(), 5);
    }

    #[tokio::test]
    async fn recover_with_known_good_best_effort_recovers_cache_or_survives_corruption() {
        // (а) Валидный кэш generation=5 восстанавливается в best-effort режиме (ступень 3a).
        let dir = tempfile::tempdir().unwrap();
        seed_cache_with_toml(&dir, 5, "db.cached_route_a").await;
        let cache = DiskBundleCache::open(dir.path()).unwrap();
        let store = Arc::new(SnapshotStore::default());
        let telemetry = Telemetry::new();
        let mut manager = manager_for_cache(&cache, &store, telemetry.clone());
        let recovered = manager
            .recover_with(RecoveryMode::KnownGoodBestEffort)
            .await
            .unwrap();
        assert_eq!(recovered.unwrap().generation, Generation(5));
        assert_eq!(store.load_full().generation, Generation(5));
        assert!(
            store
                .load_full()
                .routes
                .streams
                .contains_key("db.cached_route_a")
        );

        // Далее локальный reload файла с generation=1 (через пересчёт к active+1 и apply_local)
        // побеждает кэшированное generation=5 и проходит verify_integrity.
        let actor_cancel = CancellationToken::new();
        let (handle, task) = manager.spawn(actor_cancel.child_token());
        let file_toml = toml_config_with_stream(1, "db.toml_route_b");
        let file_cfg: crate::config::AgentConfig = toml::from_str(&file_toml).unwrap();
        let file_snap = file_cfg.compile(1_000).unwrap();
        let rebased =
            crate::config::rebase_local_for_recovery(&file_snap, handle.load().generation.0)
                .unwrap();
        assert_eq!(rebased.generation, Generation(6));
        assert_eq!(rebased.routes.generation, Generation(6));
        rebased.verify_integrity().unwrap();
        let active = handle.apply_local(rebased).await.unwrap();
        assert_eq!(active.generation, Generation(6));
        assert!(active.routes.streams.contains_key("db.toml_route_b"));
        assert!(!active.routes.streams.contains_key("db.cached_route_a"));

        drop(handle);
        actor_cancel.cancel();
        let _ = task.await;

        // (б) Битый state.json: KnownGoodBestEffort возвращает Ok(None) без Err,
        // инкрементирует счётчик ошибок активации и оставляет кэш пригодным для apply_bootstrap.
        std::fs::write(dir.path().join("state.json"), b"{not-json").unwrap();
        let store2 = Arc::new(SnapshotStore::default());
        let telemetry2 = Telemetry::new();
        let mut manager2 = manager_for_cache(&cache, &store2, telemetry2.clone());
        let recovered_broken = manager2
            .recover_with(RecoveryMode::KnownGoodBestEffort)
            .await
            .expect("битый кэш не должен возвращать Err в KnownGoodBestEffort");
        assert!(recovered_broken.is_none());
        assert!(telemetry2.config_activation_errors() >= 1);
        assert!(store2.load_full().routes.streams.is_empty());

        let fallback_snap = crate::config::AgentConfig::fallback_default()
            .compile(2_000)
            .unwrap();
        manager2.apply_bootstrap(fallback_snap).await.unwrap();
        assert!(cache.load_state().is_ok());
    }

    #[tokio::test]
    async fn apply_local_with_context_preflights_candidate_and_updates_only_on_success() {
        use rouse_core::{PushSchemaRouteConfig, RouteBatchingOverride};

        let dir = tempfile::tempdir().unwrap();
        let cache = DiskBundleCache::open(dir.path()).unwrap();
        let store = Arc::new(SnapshotStore::default());
        // Имитация контекста, оставшегося от fallback_default (профилей SR нет, маленький лимит).
        let fallback_ctx = LocalRouteContext {
            schema_registries: std::collections::BTreeSet::new(),
            max_buffered_bytes: 4_096,
        };
        let mut manager = manager_for_cache(&cache, &store, Telemetry::new())
            .with_local_route_context(fallback_ctx);
        manager
            .apply_bootstrap(local_ctx_snapshot(1))
            .await
            .unwrap();

        let cancel = CancellationToken::new();
        let (handle, task) = manager.spawn(cancel.child_token());

        let make_candidate = |generation: u64, registry: &str| {
            let mut snap = local_ctx_snapshot(generation);
            let route = snap.routes.streams.get_mut("db.t").unwrap();
            route.push_schema = Some(PushSchemaRouteConfig {
                registry: Some(registry.to_owned()),
                ..PushSchemaRouteConfig::default()
            });
            route.batching = Some(RouteBatchingOverride {
                max_bytes: Some(8_192),
                ..RouteBatchingOverride::default()
            });
            snap.bundle_hash = snap.compute_bundle_hash().unwrap();
            snap
        };

        // Прежний apply_local со старым контекстом действительно отклоняет маршрут с sr_ok.
        let cand2 = make_candidate(2, "sr_ok");
        assert!(
            handle.apply_local(cand2.clone()).await.is_err(),
            "без обновления контекста старый fallback preflight обязан отклонить sr_ok"
        );

        // Новый apply_local_with_context проверяет preflight контекстом кандидата и применяет.
        let ctx_ok = LocalRouteContext {
            schema_registries: ["sr_ok".to_owned()].into_iter().collect(),
            max_buffered_bytes: 16_384,
        };
        let active2 = handle
            .apply_local_with_context(cand2, ctx_ok)
            .await
            .expect("кандидат с sr_ok и max_bytes 8192 проходит против своего контекста");
        assert_eq!(active2.generation, Generation(2));

        // Сохранённый local_route_context обновился при Ok: прежний apply_local (без context)
        // теперь тоже принимает маршрут с sr_ok и max_bytes 8192 (gen=3).
        let active3 = handle
            .apply_local(make_candidate(3, "sr_ok"))
            .await
            .expect("сохранённый контекст должен был обновиться после успешного локального apply");
        assert_eq!(active3.generation, Generation(3));

        // Отказ кандидата (registry absent_profile нет в контексте кандидата sr_other, max_bytes 8192 > 1024):
        // ни снапшот, ни сохранённый local_route_context не меняются.
        let cand4_bad = make_candidate(4, "absent_profile");
        let bad_ctx = LocalRouteContext {
            schema_registries: ["sr_other".to_owned()].into_iter().collect(),
            max_buffered_bytes: 1_024,
        };
        assert!(
            handle
                .apply_local_with_context(cand4_bad, bad_ctx)
                .await
                .is_err()
        );
        assert_eq!(handle.load().generation, Generation(3));
        assert!(
            store.load().routes.streams["db.t"]
                .push_schema
                .as_ref()
                .and_then(|p| p.registry.as_deref())
                == Some("sr_ok")
        );

        // Прежний сохранённый контекст не перезаписан неудачным кандидатом (gen=5 с sr_ok проходит).
        let active5 = handle
            .apply_local(make_candidate(5, "sr_ok"))
            .await
            .unwrap();
        assert_eq!(active5.generation, Generation(5));

        cancel.cancel();
        let _ = task.await;
    }
}
