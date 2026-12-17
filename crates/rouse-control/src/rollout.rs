//! Актор `RolloutEngine`: единственный владелец mutable state публикаций, отчётов и волн.

use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use rouse_core::{
    ApplyReport, ApplyState, BundleHash, BundleManifest, CohortProgress, DesiredManifest,
    Generation, MAX_CANONICAL_BUNDLE_BYTES, MAX_TARGET_COHORTS, ManifestError, RolloutPhase,
    RolloutStatus, RuntimeSnapshot, SnapshotError, sanitize_detail, validate_detail,
};
use serde::{Deserialize, Serialize};
use thiserror::Error;
use tokio::sync::{mpsc, oneshot, watch};
use tokio_util::sync::CancellationToken;

use crate::bundle::{BundleStore, BundleStoreError};
use crate::gates::{
    DynGateSource, GateSpec, MAX_GATES, MAX_PROMQL_CHARS, evaluate_gates_with_telemetry,
};
use crate::telemetry::{RollbackEvent, RolloutPhaseCounts, Telemetry};

/// Максимальная длина идентификатора агента и имени cohort в отчётах.
pub const MAX_AGENT_ID_CHARS: usize = 256;
/// Максимальное число хранимых завершённых rollout в durable state (помимо активных).
pub const MAX_RETAINED_TERMINAL_ROLLOUTS: usize = 512;
/// Жёсткий лимит числа агентов в реестре живости Control.
pub const MAX_TRACKED_AGENTS: usize = 4096;
/// Жёсткий лимит числа cohorts в durable state.
pub const MAX_TRACKED_COHORTS: usize = 1024;
/// Жёсткий лимит числа манифестов в индексе `manifests`.
pub const MAX_TRACKED_MANIFESTS: usize = 1024;
/// Максимальный размер файла `rollout_state.json`, допустимый при загрузке (64 MiB).
pub const MAX_STATE_FILE_BYTES: u64 = 64 << 20;
/// Минимальный интервал сброса на диск одних лишь heartbeat-обновлений живости агента.
const HEARTBEAT_PERSIST_INTERVAL_MS: u64 = 5_000;
const STATE_VERSION: u32 = 1;
const COMMAND_CHANNEL_CAPACITY: usize = 1024;

static STATE_TMP_SEQ: AtomicU64 = AtomicU64::new(1);

fn default_ack_quorum_bps() -> u32 {
    10_000
}
fn default_ack_timeout_ms() -> u64 {
    30_000
}
fn default_observation_window_ms() -> u64 {
    60_000
}
fn default_gate_interval_ms() -> u64 {
    5_000
}
fn default_agent_ttl_ms() -> u64 {
    30_000
}

/// Источник текущего времени (Unix ms) для детерминированных тестов и продакшена.
pub trait Clock: Send + Sync {
    /// Возвращает текущее время в миллисекундах Unix epoch.
    fn now_unix_ms(&self) -> u64;
}

/// Системные часы Unix epoch.
#[derive(Debug, Default)]
pub struct SystemClock;

impl Clock for SystemClock {
    fn now_unix_ms(&self) -> u64 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_millis().min(u64::MAX as u128) as u64)
            .unwrap_or(0)
    }
}

/// Ручные часы для детерминированных тестов таймаутов и окон наблюдения.
#[derive(Debug)]
pub struct ManualClock(AtomicU64);

impl ManualClock {
    /// Создаёт часы со стартовым значением.
    pub const fn new(start_unix_ms: u64) -> Self {
        Self(AtomicU64::new(start_unix_ms))
    }

    /// Сдвигает время вперёд и возвращает новое значение.
    pub fn advance(&self, delta_ms: u64) -> u64 {
        self.0.fetch_add(delta_ms, Ordering::SeqCst) + delta_ms
    }

    /// Устанавливает точное значение времени.
    pub fn set(&self, unix_ms: u64) {
        self.0.store(unix_ms, Ordering::SeqCst);
    }
}

impl Clock for ManualClock {
    fn now_unix_ms(&self) -> u64 {
        self.0.load(Ordering::SeqCst)
    }
}

/// Запрос на публикацию бандла с явным планом волн (`canary` и последующие волны).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PublishRollout {
    /// Манифест целевого бандла.
    pub manifest: BundleManifest,
    /// Волны cohorts: `waves[0]` — canary, `waves[1..]` — следующие этапы.
    /// Объединение волн обязано точно совпадать с `manifest.target_cohorts`.
    pub waves: Vec<Vec<String>>,
    /// Политика кворума, таймаутов, gates и отката.
    #[serde(default)]
    pub policy: RolloutPolicy,
}

/// Политика продвижения rollout.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RolloutPolicy {
    /// Базисные пункты кворума `Activated` (1..=10_000; по умолчанию 10_000 — 100%).
    #[serde(default = "default_ack_quorum_bps")]
    pub ack_quorum_bps: u32,
    /// Максимальное время ожидания живых агентов и кворума `Activated` в волне.
    #[serde(default = "default_ack_timeout_ms")]
    pub ack_timeout_ms: u64,
    /// Длительность непрерывного здорового окна gates после кворума волны.
    #[serde(default = "default_observation_window_ms")]
    pub observation_window_ms: u64,
    /// Период опроса gates во время наблюдения.
    #[serde(default = "default_gate_interval_ms")]
    pub gate_interval_ms: u64,
    /// Время жизни последнего отчёта/heartbeat агента для расчёта `expected`.
    #[serde(default = "default_agent_ttl_ms")]
    pub agent_ttl_ms: u64,
    /// Автоматически откатывать затронутые cohorts на known-good при сбое.
    #[serde(default)]
    pub rollback_on_failure: bool,
    /// Независимые SLI gates из Prometheus.
    #[serde(default)]
    pub gates: Vec<GateSpec>,
}

impl Default for RolloutPolicy {
    fn default() -> Self {
        Self {
            ack_quorum_bps: default_ack_quorum_bps(),
            ack_timeout_ms: default_ack_timeout_ms(),
            observation_window_ms: default_observation_window_ms(),
            gate_interval_ms: default_gate_interval_ms(),
            agent_ttl_ms: default_agent_ttl_ms(),
            rollback_on_failure: false,
            gates: Vec::new(),
        }
    }
}

/// Ошибки публикации, отчётов и выполнения rollout.
#[derive(Debug, Error)]
pub enum RolloutError {
    /// Ошибка контракта манифеста или отчёта.
    #[error(transparent)]
    Manifest(#[from] ManifestError),
    /// Ошибка хранилища бандлов.
    #[error(transparent)]
    Store(#[from] BundleStoreError),
    /// Ошибка целостности снапшота.
    #[error(transparent)]
    Snapshot(#[from] SnapshotError),
    /// План волн не совпадает с `target_cohorts` или содержит пустые/повторные cohorts.
    #[error("некорректный план волн rollout: {0}")]
    InvalidWaves(String),
    /// Некорректные параметры политики rollout.
    #[error("некорректная политика rollout: {0}")]
    InvalidPolicy(String),
    /// Целевой бандл ещё не загружен в `BundleStore`.
    #[error("бандл {0} не найден в BundleStore; сначала выполните PUT /v1/bundles/{0}")]
    BundleNotFound(BundleHash),
    /// Указанное поколение не найдено.
    #[error("поколение {0} не найдено")]
    NotFound(Generation),
    /// Внутренний цикл актора остановлен.
    #[error("внутренний цикл RolloutEngine остановлен")]
    EngineStopped,
    /// В политике заданы gates, но `GateSource` не сконфигурирован при старте Control.
    #[error("gates заданы в политике, но GateSource не сконфигурирован")]
    GatesNotConfigured,
    /// Отчёт агента не прошёл валидацию.
    #[error("некорректный отчёт агента: {0}")]
    InvalidReport(String),
    /// Ошибка сериализации или чтения durable state.
    #[error("ошибка durable state rollout: {0}")]
    State(String),
}

impl From<io::Error> for RolloutError {
    fn from(err: io::Error) -> Self {
        Self::Store(BundleStoreError::Io(err))
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct AgentRecord {
    cohort: String,
    last_seen_ms: u64,
    active_generation: Generation,
    active_hash: BundleHash,
    /// Агент явно сообщил своё активное состояние (через отчёт или heartbeat с хешем).
    #[serde(default)]
    state_reported: bool,
    /// Последнее значение `last_seen_ms`, зафиксированное в `rollout_state.json`.
    #[serde(default)]
    last_persisted_seen_ms: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
enum AgentAck {
    Downloaded,
    Validated,
    Activated,
    Rejected,
}

impl AgentAck {
    const fn rank(self) -> u8 {
        match self {
            Self::Rejected => 0,
            Self::Downloaded => 1,
            Self::Validated => 2,
            Self::Activated => 3,
        }
    }

    const fn from_state(state: ApplyState) -> Self {
        match state {
            ApplyState::Downloaded => Self::Downloaded,
            ApplyState::Validated => Self::Validated,
            ApplyState::Activated => Self::Activated,
            ApplyState::Error => Self::Rejected,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct GateRuntime {
    observation_started_ms: u64,
    last_gate_ok_ms: u64,
    next_gate_poll_ms: u64,
    gate_in_flight: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct RolloutRecord {
    manifest: BundleManifest,
    waves: Vec<Vec<String>>,
    policy: RolloutPolicy,
    status: RolloutStatus,
    wave_index: usize,
    wave_started_ms: u64,
    /// Зафиксированное число живых агентов на старте волны (не уменьшается при отвале агентов).
    expected: BTreeMap<String, u32>,
    /// Ключ `(agent_id, generation, hash)` представлен `agent_id` внутри записи конкретного rollout.
    acks: BTreeMap<String, (String, AgentAck)>,
    gate: Option<GateRuntime>,
    rollback_generation: Option<Generation>,
    /// Если этот rollout — сам откат, здесь хранится поколение исходного сбойного rollout.
    rollback_of: Option<Generation>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
struct CohortRecord {
    desired: Option<DesiredManifest>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct DurableState {
    version: u32,
    latest_generation: Generation,
    known_good: Option<BundleManifest>,
    manifests: BTreeMap<BundleHash, BundleManifest>,
    rollouts: Vec<RolloutRecord>,
    cohorts: BTreeMap<String, CohortRecord>,
    agents: BTreeMap<String, AgentRecord>,
}

impl Default for DurableState {
    fn default() -> Self {
        Self {
            version: STATE_VERSION,
            latest_generation: Generation(0),
            known_good: None,
            manifests: BTreeMap::new(),
            rollouts: Vec::new(),
            cohorts: BTreeMap::new(),
            agents: BTreeMap::new(),
        }
    }
}

/// Желаемое состояние cohort и персональные назначения его живых агентов (для NATS-моста).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CohortDesiredSnapshot {
    /// Имя cohort.
    pub cohort: String,
    /// Общее назначение cohort (`cohorts.<cohort>.desired`).
    pub desired: DesiredManifest,
    /// Персональные назначения живых агентов (`agent_id`, `DesiredManifest` с его `expected_active_hash`).
    pub agents: Vec<(String, DesiredManifest)>,
}

enum Command {
    Publish {
        req: PublishRollout,
        reply: oneshot::Sender<Result<RolloutStatus, RolloutError>>,
    },
    Report {
        report: ApplyReport,
        reply: oneshot::Sender<Result<(), RolloutError>>,
    },
    ReportBatch {
        reports: Vec<ApplyReport>,
        reply: oneshot::Sender<Result<usize, RolloutError>>,
    },
    Status {
        generation: Generation,
        reply: oneshot::Sender<Result<RolloutStatus, RolloutError>>,
    },
    CohortsSnapshot {
        reply: oneshot::Sender<Vec<(String, DesiredManifest)>>,
    },
    DesiredSnapshot {
        reply: oneshot::Sender<Vec<CohortDesiredSnapshot>>,
    },
    Desired {
        cohort: String,
        agent_id: Option<String>,
        active: Option<(Generation, BundleHash)>,
        reply: oneshot::Sender<Result<Option<DesiredManifest>, RolloutError>>,
    },
    Heartbeat {
        agent_id: String,
        cohort: String,
        active: Option<(Generation, BundleHash)>,
        reply: oneshot::Sender<Result<(), RolloutError>>,
    },
    Tick {
        reply: oneshot::Sender<()>,
    },
    GateEvaluated {
        generation: Generation,
        wave_index: usize,
        result: Result<(), String>,
    },
    Shutdown {
        reply: oneshot::Sender<()>,
    },
}

/// Дешёвый клон handle для отправки команд актору `RolloutEngine`.
#[derive(Clone)]
pub struct RolloutHandle {
    tx: mpsc::Sender<Command>,
    changes: watch::Receiver<u64>,
    telemetry: Telemetry,
}

impl std::fmt::Debug for RolloutHandle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RolloutHandle").finish_non_exhaustive()
    }
}

impl RolloutHandle {
    /// Возвращает фасад метрик Control, общий для актора, HTTP API и NATS-моста.
    pub fn telemetry(&self) -> &Telemetry {
        &self.telemetry
    }

    /// Публикует новый rollout. Возвращает статус только после durable записи state и указателей cohorts.
    pub async fn publish(&self, req: PublishRollout) -> Result<RolloutStatus, RolloutError> {
        let (reply, rx) = oneshot::channel();
        self.tx
            .send(Command::Publish { req, reply })
            .await
            .map_err(|_| RolloutError::EngineStopped)?;
        rx.await.map_err(|_| RolloutError::EngineStopped)?
    }

    /// Передаёт отчёт агента (дубликаты идемпотентны, stale поколения игнорируются).
    pub async fn report(&self, report: ApplyReport) -> Result<(), RolloutError> {
        let (reply, rx) = oneshot::channel();
        self.tx
            .send(Command::Report { report, reply })
            .await
            .map_err(|_| RolloutError::EngineStopped)?;
        rx.await.map_err(|_| RolloutError::EngineStopped)?
    }

    /// Передаёт пакет отчётов одной командой актору; durable state сохраняется не более одного раза.
    ///
    /// Возвращает число принятых отчётов.
    pub async fn report_batch(&self, reports: Vec<ApplyReport>) -> Result<usize, RolloutError> {
        let count = reports.len();
        let (reply, rx) = oneshot::channel();
        self.tx
            .send(Command::ReportBatch { reports, reply })
            .await
            .map_err(|_| RolloutError::EngineStopped)?;
        rx.await.map_err(|_| RolloutError::EngineStopped)??;
        Ok(count)
    }

    /// Возвращает статус rollout по поколению.
    pub async fn status(&self, generation: Generation) -> Result<RolloutStatus, RolloutError> {
        let (reply, rx) = oneshot::channel();
        self.tx
            .send(Command::Status { generation, reply })
            .await
            .map_err(|_| RolloutError::EngineStopped)?;
        rx.await.map_err(|_| RolloutError::EngineStopped)?
    }

    /// Возвращает желаемый манифест для cohort; при наличии `agent_id` обновляет heartbeat агента.
    pub async fn desired(
        &self,
        cohort: &str,
        agent_id: Option<&str>,
    ) -> Result<Option<DesiredManifest>, RolloutError> {
        let (reply, rx) = oneshot::channel();
        self.tx
            .send(Command::Desired {
                cohort: cohort.to_owned(),
                agent_id: agent_id.map(str::to_owned),
                active: None,
                reply,
            })
            .await
            .map_err(|_| RolloutError::EngineStopped)?;
        rx.await.map_err(|_| RolloutError::EngineStopped)?
    }

    /// Возвращает желаемый манифест для cohort с регистрацией живости и активного хеша агента.
    pub async fn desired_with_active(
        &self,
        cohort: &str,
        agent_id: &str,
        active: Option<(Generation, BundleHash)>,
    ) -> Result<Option<DesiredManifest>, RolloutError> {
        self.desired_with_active_opt(cohort, Some(agent_id), active)
            .await
    }

    /// Вариант [`Self::desired_with_active`] с опциональным `agent_id` (для HTTP-обработчика).
    pub async fn desired_with_active_opt(
        &self,
        cohort: &str,
        agent_id: Option<&str>,
        active: Option<(Generation, BundleHash)>,
    ) -> Result<Option<DesiredManifest>, RolloutError> {
        let (reply, rx) = oneshot::channel();
        self.tx
            .send(Command::Desired {
                cohort: cohort.to_owned(),
                agent_id: agent_id.map(str::to_owned),
                active,
                reply,
            })
            .await
            .map_err(|_| RolloutError::EngineStopped)?;
        rx.await.map_err(|_| RolloutError::EngineStopped)?
    }

    /// Явный heartbeat агента без отчёта о применении (для регистрации живых агентов в cohort).
    pub async fn heartbeat(&self, agent_id: &str, cohort: &str) -> Result<(), RolloutError> {
        self.heartbeat_with_active(agent_id, cohort, None).await
    }

    /// Heartbeat агента с необязательным указанием текущего активного поколения и хеша.
    pub async fn heartbeat_with_active(
        &self,
        agent_id: &str,
        cohort: &str,
        active: Option<(Generation, BundleHash)>,
    ) -> Result<(), RolloutError> {
        let (reply, rx) = oneshot::channel();
        self.tx
            .send(Command::Heartbeat {
                agent_id: agent_id.to_owned(),
                cohort: cohort.to_owned(),
                active,
                reply,
            })
            .await
            .map_err(|_| RolloutError::EngineStopped)?;
        rx.await.map_err(|_| RolloutError::EngineStopped)?
    }

    /// Возвращает снимок текущих желаемых манифестов всех cohorts (используется NATS-мостом).
    pub async fn cohorts_snapshot(&self) -> Result<Vec<(String, DesiredManifest)>, RolloutError> {
        let (reply, rx) = oneshot::channel();
        self.tx
            .send(Command::CohortsSnapshot { reply })
            .await
            .map_err(|_| RolloutError::EngineStopped)?;
        rx.await.map_err(|_| RolloutError::EngineStopped)
    }

    /// Возвращает желаемые манифесты cohorts вместе с персональными назначениями живых агентов.
    pub async fn desired_snapshot(&self) -> Result<Vec<CohortDesiredSnapshot>, RolloutError> {
        let (reply, rx) = oneshot::channel();
        self.tx
            .send(Command::DesiredSnapshot { reply })
            .await
            .map_err(|_| RolloutError::EngineStopped)?;
        rx.await.map_err(|_| RolloutError::EngineStopped)
    }

    /// Подписывается на счётчик зафиксированных изменений durable state.
    pub fn subscribe_changes(&self) -> watch::Receiver<u64> {
        self.changes.clone()
    }

    /// Принудительно выполняет один тик планировщика (полезно в тестах с [`ManualClock`]).
    pub async fn tick(&self) -> Result<(), RolloutError> {
        let (reply, rx) = oneshot::channel();
        self.tx
            .send(Command::Tick { reply })
            .await
            .map_err(|_| RolloutError::EngineStopped)?;
        rx.await.map_err(|_| RolloutError::EngineStopped)
    }

    /// Останавливает актор и дожидается сохранения состояния.
    pub async fn shutdown(&self) -> Result<(), RolloutError> {
        let (reply, rx) = oneshot::channel();
        self.tx
            .send(Command::Shutdown { reply })
            .await
            .map_err(|_| RolloutError::EngineStopped)?;
        rx.await.map_err(|_| RolloutError::EngineStopped)
    }
}

/// Параметры запуска актора `RolloutEngine`.
pub struct RolloutEngineConfig {
    /// Хранилище canonical бандлов.
    pub store: BundleStore,
    /// Независимый источник SLI-метрик (если `None`, публикация с непустыми gates отклоняется).
    pub gate_source: Option<Arc<dyn DynGateSource>>,
    /// Часы (по умолчанию [`SystemClock`]).
    pub clock: Arc<dyn Clock>,
    /// Период фонового тика (0 отключает фоновый таймер — тики вызываются вручную).
    pub tick_interval: Duration,
}

/// Актор, владеющий всем mutable state rollout и обрабатывающий `Publish/Report/Tick` строго последовательно.
pub struct RolloutEngine {
    store: BundleStore,
    gate_source: Option<Arc<dyn DynGateSource>>,
    clock: Arc<dyn Clock>,
    state_path: PathBuf,
    state: DurableState,
    tx: mpsc::Sender<Command>,
    changes: watch::Sender<u64>,
    telemetry: Telemetry,
}

impl RolloutEngine {
    /// Открывает durable state и запускает актор с периодическим тиком.
    pub fn spawn(
        config: RolloutEngineConfig,
        cancel: CancellationToken,
    ) -> Result<RolloutHandle, RolloutError> {
        Self::spawn_with_telemetry(config, cancel, Telemetry::new())
    }

    /// Открывает durable state и запускает актор с общим фасадом метрик [`Telemetry`].
    pub fn spawn_with_telemetry(
        config: RolloutEngineConfig,
        cancel: CancellationToken,
        telemetry: Telemetry,
    ) -> Result<RolloutHandle, RolloutError> {
        if config.store.max_bytes() > MAX_CANONICAL_BUNDLE_BYTES {
            return Err(RolloutError::InvalidPolicy(
                "max_bytes хранилища превышает MAX_CANONICAL_BUNDLE_BYTES".to_owned(),
            ));
        }
        let state_path = config.store.root().join("rollout_state.json");
        let now = config.clock.now_unix_ms();
        let state = load_state(&state_path, now)?;
        let (tx, mut rx) = mpsc::channel(COMMAND_CHANNEL_CAPACITY);
        let (changes, changes_rx) = watch::channel(0);
        let mut engine = Self {
            store: config.store,
            gate_source: config.gate_source,
            clock: config.clock,
            state_path,
            state,
            tx: tx.clone(),
            changes,
            telemetry,
        };
        engine.prune_state(now);
        engine.update_state_gauges(now);
        let handle_telemetry = engine.telemetry.clone();
        let tick_interval = config.tick_interval;
        tokio::spawn(async move {
            // При рестарте возобновляем незавершённые волны без сброса окна наблюдения.
            // Первый тик восстановления выполняется до обработки команд из очереди.
            let now = engine.clock.now_unix_ms();
            match engine.advance_active(now).await {
                Ok(true) => {
                    if let Err(err) = engine.persist_and_notify().await {
                        tracing::error!(error = %err, "ошибка сохранения state после восстановления");
                    }
                }
                Ok(false) => {}
                Err(err) => {
                    tracing::error!(error = %err, "ошибка восстановления активного rollout");
                }
            }
            engine.update_state_gauges(now);
            let mut ticker = if tick_interval.is_zero() {
                None
            } else {
                Some(tokio::time::interval(tick_interval))
            };
            loop {
                let tick = async {
                    match &mut ticker {
                        Some(timer) => {
                            timer.tick().await;
                        }
                        None => std::future::pending::<()>().await,
                    }
                };
                tokio::select! {
                    _ = cancel.cancelled() => break,
                    () = tick => {
                        let now = engine.clock.now_unix_ms();
                        match engine.advance_active(now).await {
                            Ok(true) => {
                                if let Err(err) = engine.persist_and_notify().await {
                                    tracing::error!(error = %err, "ошибка сохранения durable state на тике");
                                }
                            }
                            Ok(false) => {}
                            Err(err) => tracing::error!(error = %err, "ошибка тика RolloutEngine"),
                        }
                        engine.update_state_gauges(now);
                    }
                    cmd = rx.recv() => {
                        let Some(cmd) = cmd else { break };
                        if engine.handle_command(cmd, cancel.clone()).await {
                            break;
                        }
                    }
                }
            }
            if let Err(err) = engine.persist().await {
                tracing::error!(error = %err, "ошибка финального сохранения durable state");
            }
        });
        Ok(RolloutHandle {
            tx,
            changes: changes_rx,
            telemetry: handle_telemetry,
        })
    }

    async fn handle_command(&mut self, cmd: Command, cancel: CancellationToken) -> bool {
        match cmd {
            Command::Publish { req, reply } => {
                let now = self.clock.now_unix_ms();
                let res = match self.prepare_publish(&req, now).await {
                    Ok(prepared) => match self.publish_inner(req, prepared, now).await {
                        Ok(status) => self.persist_and_notify().await.map(|()| status),
                        Err(err) => Err(err),
                    },
                    Err(err) => Err(err),
                };
                if res.is_ok() {
                    self.update_state_gauges(now);
                }
                let _ = reply.send(res);
            }
            Command::Report { report, reply } => {
                let now = self.clock.now_unix_ms();
                let res = match self.report_inner(report, now).await {
                    Ok(changed) => {
                        if changed {
                            self.persist_and_notify().await
                        } else {
                            Ok(())
                        }
                    }
                    Err(err) => Err(err),
                };
                let _ = reply.send(res);
            }
            Command::ReportBatch { reports, reply } => {
                let now = self.clock.now_unix_ms();
                let count = reports.len();
                // Батч применяется транзакционно: при ошибке любого отчёта откатываем
                // все мутации, сделанные предыдущими элементами пакета.
                let backup = self.state.clone();
                let mut any_changed = false;
                let mut result = Ok(count);
                for report in reports {
                    match self.report_inner(report, now).await {
                        Ok(changed) => any_changed |= changed,
                        Err(err) => {
                            result = Err(err);
                            break;
                        }
                    }
                }
                if result.is_ok()
                    && any_changed
                    && let Err(err) = self.persist_and_notify().await
                {
                    result = Err(err);
                }
                if result.is_err() {
                    self.state = backup;
                }
                let _ = reply.send(result);
            }
            Command::Status { generation, reply } => {
                let res = self
                    .state
                    .rollouts
                    .iter()
                    .find(|r| r.manifest.generation == generation)
                    .map(|r| r.status.clone())
                    .ok_or(RolloutError::NotFound(generation));
                let _ = reply.send(res);
            }
            Command::CohortsSnapshot { reply } => {
                let snapshot = self
                    .state
                    .cohorts
                    .iter()
                    .filter_map(|(cohort, rec)| {
                        rec.desired.clone().map(|desired| (cohort.clone(), desired))
                    })
                    .collect();
                let _ = reply.send(snapshot);
            }
            Command::DesiredSnapshot { reply } => {
                let now = self.clock.now_unix_ms();
                let ttl = self.active_policy().map_or(30_000, |p| p.agent_ttl_ms);
                let snapshot = self
                    .state
                    .cohorts
                    .iter()
                    .filter_map(|(cohort, rec)| {
                        let desired = rec.desired.clone()?;
                        let agents = self
                            .state
                            .agents
                            .iter()
                            .filter(|(_, a)| {
                                &a.cohort == cohort && now.saturating_sub(a.last_seen_ms) <= ttl
                            })
                            .filter_map(|(agent_id, a)| {
                                self.desired_for_agent(cohort, a)
                                    .map(|d| (agent_id.clone(), d))
                            })
                            .collect();
                        Some(CohortDesiredSnapshot {
                            cohort: cohort.clone(),
                            desired,
                            agents,
                        })
                    })
                    .collect();
                let _ = reply.send(snapshot);
            }
            Command::Desired {
                cohort,
                agent_id,
                active,
                reply,
            } => {
                let now = self.clock.now_unix_ms();
                let res = match self.desired_inner(&cohort, agent_id.as_deref(), active, now) {
                    Ok((desired, needs_persist)) => {
                        if needs_persist && let Err(err) = self.persist_and_notify().await {
                            Err(err)
                        } else {
                            Ok(desired)
                        }
                    }
                    Err(err) => Err(err),
                };
                let _ = reply.send(res);
            }
            Command::Heartbeat {
                agent_id,
                cohort,
                active,
                reply,
            } => {
                let now = self.clock.now_unix_ms();
                let res = match self.heartbeat_inner(&agent_id, &cohort, active, now) {
                    Ok(needs_persist) => match self.advance_active(now).await {
                        Ok(advanced) => {
                            if needs_persist || advanced {
                                self.persist_and_notify().await
                            } else {
                                Ok(())
                            }
                        }
                        Err(err) => Err(err),
                    },
                    Err(err) => Err(err),
                };
                let _ = reply.send(res);
            }
            Command::Tick { reply } => {
                let now = self.clock.now_unix_ms();
                let res = match self.advance_active(now).await {
                    Ok(true) => self.persist_and_notify().await,
                    Ok(false) => Ok(()),
                    Err(err) => Err(err),
                };
                if let Err(err) = &res {
                    tracing::warn!(error = %err, "ошибка ручного тика RolloutEngine");
                }
                self.update_state_gauges(now);
                let _ = reply.send(());
            }
            Command::GateEvaluated {
                generation,
                wave_index,
                result,
            } => {
                let now = self.clock.now_unix_ms();
                match self
                    .on_gate_evaluated(generation, wave_index, result, now)
                    .await
                {
                    Ok(true) => {
                        if let Err(err) = self.persist_and_notify().await {
                            tracing::error!(error = %err, "ошибка сохранения после gate evaluation");
                        }
                    }
                    Ok(false) => {}
                    Err(err) => {
                        tracing::error!(error = %err, "ошибка обработки результата gate");
                    }
                }
                self.update_state_gauges(now);
            }
            Command::Shutdown { reply } => {
                let _ = reply.send(());
                cancel.cancel();
                return true;
            }
        }
        false
    }

    /// Выполняет чтение и декодирование бандлов до 64 MiB вне потока актора.
    async fn prepare_publish(
        &self,
        req: &PublishRollout,
        _now_ms: u64,
    ) -> Result<RuntimeSnapshot, RolloutError> {
        let store = self.store.clone();
        let hash = req.manifest.bundle_hash;
        let generation = req.manifest.generation;
        let created_at = req.manifest.created_at_unix_ms;
        let prev_hash = req.manifest.previous_known_good;
        tokio::task::spawn_blocking(move || {
            if let Some(prev) = prev_hash
                && !store.contains(prev)?
            {
                return Err(RolloutError::Store(BundleStoreError::NotFound(prev)));
            }
            store
                .get_snapshot(hash, generation, created_at)
                .map_err(|err| match err {
                    BundleStoreError::NotFound(h) => RolloutError::BundleNotFound(h),
                    other => RolloutError::Store(other),
                })
        })
        .await
        .map_err(|err| RolloutError::State(format!("join чтения бандла: {err}")))?
    }

    async fn publish_inner(
        &mut self,
        req: PublishRollout,
        _target_snapshot: RuntimeSnapshot,
        now_ms: u64,
    ) -> Result<RolloutStatus, RolloutError> {
        req.manifest
            .validate_transition(self.state.manifests.values().max_by_key(|m| m.generation))?;
        validate_waves(&req.manifest.target_cohorts, &req.waves)?;
        validate_policy(&req.policy)?;
        if !req.policy.gates.is_empty() && self.gate_source.is_none() {
            return Err(RolloutError::GatesNotConfigured);
        }
        self.ensure_cohort_capacity(&req.manifest.target_cohorts)?;

        // Новая публикация вытесняет предыдущий незавершённый rollout.
        for existing in &mut self.state.rollouts {
            if !existing.status.phase.is_terminal()
                && existing.manifest.generation != req.manifest.generation
            {
                existing.status.phase = RolloutPhase::Aborted;
                existing.status.reason = Some(format!(
                    "вытеснен более новым поколением {}",
                    req.manifest.generation
                ));
                existing.status.updated_at_unix_ms = now_ms;
                existing.gate = None;
            }
        }

        let waves = req.waves.clone();
        let record = RolloutRecord {
            status: RolloutStatus {
                generation: req.manifest.generation,
                bundle_hash: req.manifest.bundle_hash,
                phase: RolloutPhase::Canary,
                cohorts: req
                    .manifest
                    .target_cohorts
                    .iter()
                    .map(|cohort| CohortProgress {
                        cohort: cohort.clone(),
                        expected: 0,
                        activated: 0,
                        rejected: 0,
                        pending: 0,
                    })
                    .collect(),
                reason: None,
                updated_at_unix_ms: now_ms,
            },
            manifest: req.manifest.clone(),
            waves: waves.clone(),
            policy: req.policy,
            wave_index: 0,
            wave_started_ms: now_ms,
            expected: BTreeMap::new(),
            acks: BTreeMap::new(),
            gate: None,
            rollback_generation: None,
            rollback_of: None,
        };
        self.state.latest_generation = req.manifest.generation;
        self.state
            .manifests
            .insert(record.manifest.bundle_hash, record.manifest.clone());
        self.assign_wave_desired(0, &waves[0], &record.manifest, now_ms);
        self.state.rollouts.push(record);
        self.prune_state(now_ms);
        let _ = self.advance_active(now_ms).await?;
        self.state
            .rollouts
            .last()
            .map(|r| r.status.clone())
            .ok_or_else(|| RolloutError::State("потерян только что созданный rollout".to_owned()))
    }

    async fn report_inner(
        &mut self,
        report: ApplyReport,
        now_ms: u64,
    ) -> Result<bool, RolloutError> {
        report.validate()?;
        validate_name("agent_id", &report.agent_id, MAX_AGENT_ID_CHARS)
            .map_err(RolloutError::InvalidReport)?;
        validate_name("cohort", &report.cohort, MAX_AGENT_ID_CHARS)
            .map_err(RolloutError::InvalidReport)?;

        self.evict_expired_agents(now_ms);
        if !self.state.agents.contains_key(&report.agent_id)
            && self.state.agents.len() >= MAX_TRACKED_AGENTS
        {
            return Err(RolloutError::InvalidReport(format!(
                "превышен лимит отслеживаемых агентов ({MAX_TRACKED_AGENTS})"
            )));
        }

        // Какой fencing-хеш Control назначил бы агенту перед этим отчётом.
        let assigned_expected = self
            .state
            .agents
            .get(&report.agent_id)
            .filter(|a| a.state_reported)
            .map(|a| a.active_hash)
            .or_else(|| {
                self.state
                    .cohorts
                    .get(&report.cohort)
                    .and_then(|c| c.desired.as_ref())
                    .map(|d| d.expected_active_hash)
            })
            .unwrap_or(BundleHash::ZERO);

        // Любой отчёт подтверждает живость агента, но активное состояние в реестре
        // меняется только монотонно по поколению (поздний отчёт старого поколения
        // не откатывает реестр назад).
        let agent = self
            .state
            .agents
            .entry(report.agent_id.clone())
            .or_insert_with(|| AgentRecord {
                cohort: report.cohort.clone(),
                last_seen_ms: now_ms,
                active_generation: Generation(0),
                active_hash: BundleHash::ZERO,
                state_reported: false,
                last_persisted_seen_ms: 0,
            });
        agent.cohort = report.cohort.clone();
        agent.last_seen_ms = now_ms;
        if report.active_generation >= agent.active_generation {
            agent.active_generation = report.active_generation;
            agent.active_hash = report.active_hash;
            agent.state_reported = true;
        }

        let Some(idx) = self
            .state
            .rollouts
            .iter()
            .position(|r| r.manifest.generation == report.generation)
        else {
            return Ok(true); // обновили только реестр агентов
        };
        if self.state.rollouts[idx].manifest.bundle_hash != report.bundle_hash {
            return Ok(true); // чужой хеш — состояние rollout не меняется
        }
        if !self.state.rollouts[idx]
            .manifest
            .target_cohorts
            .contains(&report.cohort)
        {
            // Отчёт (в том числе NACK) из постороннего cohort не влияет на rollout.
            return Ok(true);
        }

        if AgentAck::from_state(report.state) == AgentAck::Rejected
            && self.is_stale_rollback_fencing_nack(idx, &report, assigned_expected)
        {
            tracing::info!(
                agent_id = %report.agent_id,
                generation = %report.generation,
                active_hash = %report.active_hash,
                "отложенный fencing-NACK при автоматическом откате: реестр агента обновлён, откат продолжается"
            );
            return Ok(true);
        }

        let record = &mut self.state.rollouts[idx];
        let incoming = AgentAck::from_state(report.state);
        let entry = record
            .acks
            .entry(report.agent_id.clone())
            .or_insert_with(|| (report.cohort.clone(), incoming));
        let prev = entry.1;
        let next = match (prev, incoming) {
            // NACK липкий для данного поколения; Activated не понижается поздними Downloaded/Validated.
            (AgentAck::Rejected, _) | (_, AgentAck::Rejected) => AgentAck::Rejected,
            (AgentAck::Activated, _) => AgentAck::Activated,
            (a, b) if b.rank() > a.rank() => b,
            (a, _) => a,
        };
        let changed = prev != next;
        entry.1 = next;

        if next == AgentAck::Rejected && !record.status.phase.is_terminal() {
            let reason = report
                .detail
                .as_deref()
                .map(|d| {
                    format!(
                        "NACK от агента {} в cohort {}: {d}",
                        report.agent_id, report.cohort
                    )
                })
                .unwrap_or_else(|| {
                    format!(
                        "NACK от агента {} в cohort {}",
                        report.agent_id, report.cohort
                    )
                });
            self.abort_at(idx, reason, now_ms).await?;
            let _ = self.advance_active(now_ms).await?;
            return Ok(true);
        }
        let advanced = self.advance_active(now_ms).await?;
        Ok(changed || advanced)
    }

    /// Возвращает `(desired, needs_persist)`.
    fn desired_inner(
        &mut self,
        cohort: &str,
        agent_id: Option<&str>,
        active: Option<(Generation, BundleHash)>,
        now_ms: u64,
    ) -> Result<(Option<DesiredManifest>, bool), RolloutError> {
        let needs_persist = match agent_id {
            Some(agent_id) => self.heartbeat_inner(agent_id, cohort, active, now_ms)?,
            None => false,
        };
        let mut desired = agent_id
            .and_then(|id| self.state.agents.get(id))
            .and_then(|agent| self.desired_for_agent(cohort, agent));
        if desired.is_none() {
            desired = self
                .state
                .cohorts
                .get(cohort)
                .and_then(|c| c.desired.clone());
        }
        Ok((desired, needs_persist))
    }

    fn desired_for_agent(&self, cohort: &str, agent: &AgentRecord) -> Option<DesiredManifest> {
        let mut desired = self.state.cohorts.get(cohort)?.desired.clone()?;
        if agent.cohort == cohort && agent.state_reported {
            // В разнородном cohort (например, после частичного сбоя волны) каждый агент
            // получает fencing-хеш относительно своего фактически активного бандла.
            desired.expected_active_hash = agent.active_hash;
        }
        Some(desired)
    }

    /// Обновляет живость агента. Возвращает `true`, если изменения нужно сохранить на диск.
    fn heartbeat_inner(
        &mut self,
        agent_id: &str,
        cohort: &str,
        active: Option<(Generation, BundleHash)>,
        now_ms: u64,
    ) -> Result<bool, RolloutError> {
        validate_name("agent_id", agent_id, MAX_AGENT_ID_CHARS)
            .map_err(RolloutError::InvalidReport)?;
        validate_name("cohort", cohort, MAX_AGENT_ID_CHARS).map_err(RolloutError::InvalidReport)?;
        self.evict_expired_agents(now_ms);
        let existed = self.state.agents.contains_key(agent_id);
        if !existed && self.state.agents.len() >= MAX_TRACKED_AGENTS {
            return Err(RolloutError::InvalidReport(format!(
                "превышен лимит отслеживаемых агентов ({MAX_TRACKED_AGENTS})"
            )));
        }
        let agent = self
            .state
            .agents
            .entry(agent_id.to_owned())
            .or_insert_with(|| AgentRecord {
                cohort: cohort.to_owned(),
                last_seen_ms: now_ms,
                active_generation: Generation(0),
                active_hash: BundleHash::ZERO,
                state_reported: false,
                last_persisted_seen_ms: 0,
            });
        let mut structural_change = !existed;
        if agent.cohort != cohort {
            agent.cohort = cohort.to_owned();
            structural_change = true;
        }
        if let Some((generation, hash)) = active
            && generation >= agent.active_generation
        {
            if agent.active_generation != generation || agent.active_hash != hash {
                structural_change = true;
            }
            agent.active_generation = generation;
            agent.active_hash = hash;
            agent.state_reported = true;
        }
        agent.last_seen_ms = now_ms;
        let due =
            now_ms.saturating_sub(agent.last_persisted_seen_ms) >= HEARTBEAT_PERSIST_INTERVAL_MS;
        Ok(structural_change || due)
    }

    /// Продвигает активный (последний незавершённый) rollout. Возвращает `true`, если state изменился.
    async fn advance_active(&mut self, now_ms: u64) -> Result<bool, RolloutError> {
        loop {
            self.evict_expired_agents(now_ms);
            let Some(idx) = self
                .state
                .rollouts
                .iter()
                .rposition(|r| !r.status.phase.is_terminal())
            else {
                return Ok(false);
            };
            let record = &self.state.rollouts[idx];
            if record.status.phase == RolloutPhase::RollingBack {
                return Ok(false);
            }
            let ttl = record.policy.agent_ttl_ms;
            let ack_timeout = record.policy.ack_timeout_ms;

            // 1. Определяем живых агентов и фиксируем `expected` при старте волны.
            let wave_cohorts: Vec<String> =
                self.state.rollouts[idx].waves[self.state.rollouts[idx].wave_index].clone();
            if self.state.rollouts[idx].expected.is_empty() {
                let mut counts = BTreeMap::new();
                let mut all_non_empty = true;
                for cohort in &wave_cohorts {
                    let live = self
                        .state
                        .agents
                        .values()
                        .filter(|a| {
                            &a.cohort == cohort && now_ms.saturating_sub(a.last_seen_ms) <= ttl
                        })
                        .count()
                        .min(u32::MAX as usize) as u32;
                    if live == 0 {
                        all_non_empty = false;
                    }
                    counts.insert(cohort.clone(), live);
                }
                if all_non_empty {
                    // До фиксации `expected` уточняем fencing-хеш по актуальному составу живых агентов:
                    // первый rollout с локальным LKG получит его хеш, а не ZERO.
                    self.refresh_wave_desired(idx, now_ms);
                    let record = &mut self.state.rollouts[idx];
                    record.expected = counts;
                } else if now_ms.saturating_sub(self.state.rollouts[idx].wave_started_ms)
                    >= ack_timeout
                {
                    let empty: Vec<&str> = counts
                        .iter()
                        .filter(|(_, v)| **v == 0)
                        .map(|(k, _)| k.as_str())
                        .collect();
                    self.abort_at(
                        idx,
                        format!("нет живых агентов (TTL {ttl} мс) в cohorts: {empty:?}"),
                        now_ms,
                    )
                    .await?;
                    return Ok(true);
                } else {
                    return Ok(false);
                }
            }

            // 2. Проверяем кворум Activated по каждому cohort текущей волны.
            let record = &self.state.rollouts[idx];
            let mut all_quorum = true;
            let mut progress = Vec::with_capacity(wave_cohorts.len());
            for cohort in &wave_cohorts {
                let expected = record.expected.get(cohort).copied().unwrap_or(0);
                let mut activated = 0u32;
                let mut rejected = 0u32;
                for (ack_cohort, state) in record.acks.values() {
                    if ack_cohort == cohort {
                        match state {
                            AgentAck::Activated => activated = activated.saturating_add(1),
                            AgentAck::Rejected => rejected = rejected.saturating_add(1),
                            _ => {}
                        }
                    }
                }
                if rejected > 0 {
                    self.abort_at(idx, format!("NACK в cohort {cohort} текущей волны"), now_ms)
                        .await?;
                    return Ok(true);
                }
                let required = required_quorum(expected, record.policy.ack_quorum_bps);
                if activated < required {
                    all_quorum = false;
                }
                progress.push((cohort.clone(), expected, activated, rejected));
            }

            if !all_quorum {
                if now_ms.saturating_sub(record.wave_started_ms) >= ack_timeout {
                    let detail: Vec<String> = progress
                        .iter()
                        .map(|(c, exp, act, _)| format!("{c}: {act}/{exp}"))
                        .collect();
                    self.abort_at(
                        idx,
                        format!("таймаут ожидания ACK кворума ({detail:?})"),
                        now_ms,
                    )
                    .await?;
                    return Ok(true);
                }
                let new_progress = build_progress(
                    &record.status.cohorts,
                    &record.manifest.target_cohorts,
                    &progress,
                );
                let changed = record.status.cohorts != new_progress;
                if changed {
                    let record = &mut self.state.rollouts[idx];
                    record.status.cohorts = new_progress;
                    record.status.updated_at_unix_ms = now_ms;
                }
                return Ok(changed);
            }

            let has_gates = !record.policy.gates.is_empty();
            if !has_gates {
                self.promote_or_complete(idx, now_ms).await?;
                if self.state.rollouts[idx].status.phase.is_terminal() {
                    return Ok(true);
                }
                // Открылась следующая волна: фиксируем её `expected` в этом же цикле без рекурсии.
                continue;
            }

            // Отсутствие GateSource (например, Control перезапущен без prometheus_url) —
            // fail-closed остановка gated rollout без паники.
            let Some(source) = self.gate_source.as_ref().map(Arc::clone) else {
                self.abort_at(
                    idx,
                    "GateSource не сконфигурирован для gated rollout".to_owned(),
                    now_ms,
                )
                .await?;
                return Ok(true);
            };

            // 3. Волна набрала кворум: запускаем/продолжаем окно непрерывного наблюдения gates.
            let record = &mut self.state.rollouts[idx];
            if record.status.phase != RolloutPhase::Observing || record.gate.is_none() {
                record.status.phase = RolloutPhase::Observing;
                record.status.cohorts = build_progress(
                    &record.status.cohorts,
                    &record.manifest.target_cohorts,
                    &progress,
                );
                record.gate = Some(GateRuntime {
                    observation_started_ms: now_ms,
                    last_gate_ok_ms: now_ms,
                    next_gate_poll_ms: now_ms,
                    gate_in_flight: false,
                });
            }
            let record = &self.state.rollouts[idx];
            let Some(gate) = record.gate.as_ref() else {
                return Ok(false);
            };
            let max_gap = record.policy.gate_interval_ms.saturating_mul(3).max(5_000);
            if now_ms.saturating_sub(gate.last_gate_ok_ms) > max_gap {
                let reason = format!(
                    "потеряна непрерывность gate-наблюдения (>{max_gap} мс без успешного опроса)"
                );
                self.abort_at(idx, reason, now_ms).await?;
                return Ok(true);
            }
            let mut spawned = false;
            if now_ms >= gate.next_gate_poll_ms && !gate.gate_in_flight {
                let generation = record.manifest.generation;
                let wave_index = record.wave_index;
                let specs = record.policy.gates.clone();
                let tx = self.tx.clone();
                let telemetry = self.telemetry.clone();
                let gate_interval = record.policy.gate_interval_ms;
                let record = &mut self.state.rollouts[idx];
                if let Some(gate) = &mut record.gate {
                    gate.gate_in_flight = true;
                    gate.next_gate_poll_ms = now_ms.saturating_add(gate_interval);
                }
                spawned = true;
                tokio::spawn(async move {
                    let result = evaluate_gates_with_telemetry(&source, &specs, Some(&telemetry))
                        .await
                        .map_err(|err| err.to_string());
                    let _ = tx
                        .send(Command::GateEvaluated {
                            generation,
                            wave_index,
                            result,
                        })
                        .await;
                });
            }
            return Ok(spawned);
        }
    }

    async fn on_gate_evaluated(
        &mut self,
        generation: Generation,
        wave_index: usize,
        result: Result<(), String>,
        now_ms: u64,
    ) -> Result<bool, RolloutError> {
        let Some(idx) = self
            .state
            .rollouts
            .iter()
            .position(|r| r.manifest.generation == generation)
        else {
            return Ok(false);
        };
        let record = &mut self.state.rollouts[idx];
        if record.wave_index != wave_index
            || record.status.phase != RolloutPhase::Observing
            || record.status.phase.is_terminal()
        {
            return Ok(false);
        }
        if let Some(gate) = &mut record.gate {
            gate.gate_in_flight = false;
        }
        if let Err(err) = result {
            let reason = format!("gate проверка не пройдена: {err}");
            self.abort_at(idx, reason, now_ms).await?;
            let _ = self.advance_active(now_ms).await?;
            return Ok(true);
        }
        if let Some(gate) = &mut record.gate {
            gate.last_gate_ok_ms = now_ms;
        }
        let window_done = record.gate.as_ref().is_some_and(|g| {
            now_ms.saturating_sub(g.observation_started_ms) >= record.policy.observation_window_ms
        });
        if window_done && let Err(err) = self.promote_or_complete(idx, now_ms).await {
            tracing::error!(error = %err, "ошибка продвижения после окна наблюдения");
            self.abort_at(idx, format!("ошибка продвижения: {err}"), now_ms)
                .await?;
            let _ = self.advance_active(now_ms).await?;
        }
        Ok(true)
    }

    async fn promote_or_complete(&mut self, idx: usize, now_ms: u64) -> Result<bool, RolloutError> {
        let record = &self.state.rollouts[idx];
        let wave = record.wave_index;
        let wave_cohorts = &record.waves[wave];
        let mut progress = Vec::with_capacity(wave_cohorts.len());
        for cohort in wave_cohorts {
            let expected = record.expected.get(cohort).copied().unwrap_or(0);
            let mut activated = 0u32;
            let mut rejected = 0u32;
            for (ack_cohort, state) in record.acks.values() {
                if ack_cohort == cohort {
                    match state {
                        AgentAck::Activated => activated = activated.saturating_add(1),
                        AgentAck::Rejected => rejected = rejected.saturating_add(1),
                        _ => {}
                    }
                }
            }
            progress.push((cohort.clone(), expected, activated, rejected));
        }
        let next_wave = wave + 1;
        let record = &mut self.state.rollouts[idx];
        record.status.cohorts = build_progress(
            &record.status.cohorts,
            &record.manifest.target_cohorts,
            &progress,
        );
        record.status.updated_at_unix_ms = now_ms;
        record.gate = None;
        if next_wave < record.waves.len() {
            record.wave_index = next_wave;
            record.wave_started_ms = now_ms;
            record.expected.clear();
            let cohorts = record.waves[next_wave].clone();
            let manifest = record.manifest.clone();
            record.status.phase = RolloutPhase::Promoting;
            self.assign_wave_desired(next_wave, &cohorts, &manifest, now_ms);
            return Ok(true);
        }

        record.status.phase = RolloutPhase::Completed;
        record.status.reason = None;
        let completed_manifest = record.manifest.clone();
        let completed_gen = record.manifest.generation;
        let rollback_of = record.rollback_of;
        self.state.known_good = Some(completed_manifest);
        if let Some(original_gen) = rollback_of
            && let Some(original) = self
                .state
                .rollouts
                .iter_mut()
                .find(|r| r.manifest.generation == original_gen)
        {
            original.status.phase = RolloutPhase::RolledBack;
            original.status.reason = Some(format!(
                "выполнен откат на known-good через поколение {completed_gen}"
            ));
            original.status.updated_at_unix_ms = now_ms;
            self.telemetry.inc_rollback(RollbackEvent::Completed);
        }
        self.prune_state(now_ms);
        Ok(true)
    }

    async fn abort_at(
        &mut self,
        idx: usize,
        reason: String,
        now_ms: u64,
    ) -> Result<(), RolloutError> {
        let (failed_gen, failed_wave, manifest, waves, policy, rollback_of) = {
            let record = &mut self.state.rollouts[idx];
            record.status.phase = RolloutPhase::Aborted;
            record.status.reason = Some(sanitize_detail(&reason));
            record.status.updated_at_unix_ms = now_ms;
            record.gate = None;
            (
                record.manifest.generation,
                record.wave_index,
                record.manifest.clone(),
                record.waves.clone(),
                record.policy.clone(),
                record.rollback_of,
            )
        };
        if let Some(original_gen) = rollback_of {
            // Не удалось выполнить сам откат: помечаем исходный rollout как Failed.
            if let Some(original) = self
                .state
                .rollouts
                .iter_mut()
                .find(|r| r.manifest.generation == original_gen)
            {
                original.status.phase = RolloutPhase::Failed;
                original.status.reason = Some(sanitize_detail(&format!(
                    "откат на known-good завершился ошибкой: {reason}"
                )));
                original.status.updated_at_unix_ms = now_ms;
                self.telemetry.inc_rollback(RollbackEvent::Failed);
            }
        }
        if !policy.rollback_on_failure || rollback_of.is_some() {
            return Ok(());
        }
        let Some(lkg_hash) = manifest.previous_known_good else {
            self.state.rollouts[idx].status.phase = RolloutPhase::Failed;
            self.state.rollouts[idx].status.reason = Some(sanitize_detail(&format!(
                "{reason}; откат невозможен: previous_known_good не задан"
            )));
            return Ok(());
        };
        let Some(lkg_manifest) = self.state.manifests.get(&lkg_hash).cloned() else {
            self.state.rollouts[idx].status.phase = RolloutPhase::Failed;
            self.state.rollouts[idx].status.reason = Some(sanitize_detail(&format!(
                "{reason}; манифест known-good {lkg_hash} отсутствует"
            )));
            return Ok(());
        };
        let next_gen = self.state.latest_generation.next();
        // Чтение LKG, rebased и запись нового canonical бандла до 64 MiB — вне потока актора.
        let store = self.store.clone();
        let rebased_hash = tokio::task::spawn_blocking(move || {
            let snapshot = store.get_snapshot(
                lkg_hash,
                lkg_manifest.generation,
                lkg_manifest.created_at_unix_ms,
            )?;
            let rebased = snapshot.rebased(next_gen, now_ms)?;
            let bytes = rebased.canonical_bytes()?;
            store.put_with_hash(rebased.bundle_hash, &bytes)?;
            Ok::<_, RolloutError>(rebased.bundle_hash)
        })
        .await
        .map_err(|err| RolloutError::State(format!("join подготовки отката: {err}")))??;

        // Откатываем только cohorts волн, которые уже были запущены (0..=failed_wave).
        let affected_waves: Vec<Vec<String>> = waves.into_iter().take(failed_wave + 1).collect();
        let mut affected_cohorts = Vec::new();
        for wave in &affected_waves {
            for cohort in wave {
                if !affected_cohorts.contains(cohort) {
                    affected_cohorts.push(cohort.clone());
                }
            }
        }
        let rollback_manifest = BundleManifest {
            generation: next_gen,
            bundle_hash: rebased_hash,
            previous_known_good: Some(lkg_hash),
            target_cohorts: affected_cohorts,
            created_at_unix_ms: now_ms,
        };
        let rollback_policy = RolloutPolicy {
            // Автоматический откат возвращает ранее проверенный known-good: сбрасываем gates
            // упавшего rollout, чтобы персистентно красная метрика не блокировала возврат.
            // Явная публикация отката через API сохраняет заданные оператором gates.
            gates: Vec::new(),
            rollback_on_failure: false,
            ..policy
        };
        let rollback_req = PublishRollout {
            manifest: rollback_manifest.clone(),
            waves: affected_waves,
            policy: rollback_policy,
        };
        // Откат запускается напрямую через общий внутренний переход (без повторной проверки monotonic,
        // так как next_gen = latest + 1).
        let rollback_record = RolloutRecord {
            status: RolloutStatus {
                generation: next_gen,
                bundle_hash: rebased_hash,
                phase: RolloutPhase::Canary,
                cohorts: rollback_req
                    .manifest
                    .target_cohorts
                    .iter()
                    .map(|cohort| CohortProgress {
                        cohort: cohort.clone(),
                        expected: 0,
                        activated: 0,
                        rejected: 0,
                        pending: 0,
                    })
                    .collect(),
                reason: Some(format!("откат rollout поколения {failed_gen}")),
                updated_at_unix_ms: now_ms,
            },
            manifest: rollback_manifest.clone(),
            waves: rollback_req.waves.clone(),
            policy: rollback_req.policy,
            wave_index: 0,
            wave_started_ms: now_ms,
            expected: BTreeMap::new(),
            acks: BTreeMap::new(),
            gate: None,
            rollback_generation: None,
            rollback_of: Some(failed_gen),
        };
        self.state.latest_generation = next_gen;
        self.state
            .manifests
            .insert(rebased_hash, rollback_manifest.clone());
        self.state.rollouts[idx].status.phase = RolloutPhase::RollingBack;
        self.state.rollouts[idx].rollback_generation = Some(next_gen);
        self.assign_wave_desired(0, &rollback_req.waves[0], &rollback_manifest, now_ms);
        self.state.rollouts.push(rollback_record);
        self.telemetry.inc_rollback(RollbackEvent::Started);
        self.update_state_gauges(now_ms);
        tracing::info!(
            failed_generation = %failed_gen,
            rollback_generation = %next_gen,
            "запущен автоматический откат на known-good бандл"
        );
        Ok(())
    }

    fn assign_wave_desired(
        &mut self,
        _wave_index: usize,
        cohorts: &[String],
        manifest: &BundleManifest,
        now_ms: u64,
    ) {
        let ttl = self.active_policy().map_or(30_000, |p| p.agent_ttl_ms);
        for cohort in cohorts {
            let expected_active_hash =
                self.resolve_cohort_active_hash(cohort, manifest, ttl, now_ms);
            self.state.cohorts.insert(
                cohort.clone(),
                CohortRecord {
                    desired: Some(DesiredManifest {
                        manifest: manifest.clone(),
                        expected_active_hash,
                    }),
                },
            );
        }
    }

    /// Пересчитывает cohort-level `expected_active_hash` до фиксации `expected` текущей волны.
    fn refresh_wave_desired(&mut self, idx: usize, now_ms: u64) {
        let record = &self.state.rollouts[idx];
        let cohorts = record.waves[record.wave_index].clone();
        let manifest = record.manifest.clone();
        let ttl = record.policy.agent_ttl_ms;
        for cohort in cohorts {
            let expected_active_hash =
                self.resolve_cohort_active_hash(&cohort, &manifest, ttl, now_ms);
            if let Some(rec) = self.state.cohorts.get_mut(&cohort)
                && let Some(desired) = &mut rec.desired
            {
                desired.expected_active_hash = expected_active_hash;
            }
        }
    }

    /// Выбирает cohort-level fencing-хеш: если все живые агенты cohort согласованы по активному
    /// хешу, используем фактический активный хеш; иначе — known-good или предыдущий desired.
    /// Для разнородных cohort индивидуальный хеш подставляется в `desired_inner` по `agent_id`.
    fn resolve_cohort_active_hash(
        &self,
        cohort: &str,
        manifest: &BundleManifest,
        ttl: u64,
        now_ms: u64,
    ) -> BundleHash {
        let mut live_hashes = self
            .state
            .agents
            .values()
            .filter(|a| {
                a.cohort == cohort
                    && a.state_reported
                    && now_ms.saturating_sub(a.last_seen_ms) <= ttl
            })
            .map(|a| a.active_hash);
        if let Some(first) = live_hashes.next()
            && first != BundleHash::ZERO
            && live_hashes.all(|h| h == first)
        {
            return first;
        }
        manifest
            .previous_known_good
            .or_else(|| {
                self.state
                    .cohorts
                    .get(cohort)
                    .and_then(|c| c.desired.as_ref())
                    // Не используем хеш уже назначенного текущего манифеста как «предыдущий».
                    .filter(|d| d.manifest.bundle_hash != manifest.bundle_hash)
                    .map(|d| d.manifest.bundle_hash)
            })
            .unwrap_or(BundleHash::ZERO)
    }

    /// Возвращает `true`, если NACK на автоматический откат вызван устаревшей записью реестра:
    /// агент сообщил, что его текущий active — это либо откатываемый бандл, либо сам known-good,
    /// а назначенный ему fencing-хеш был другим. Реестр агента уже обновлён из отчёта, поэтому
    /// следующий опрос `/desired` вернёт корректный `expected_active_hash` для атомарного CAS.
    /// При несовпадении с посторонним бандлом защита от stale-записей сохраняется.
    fn is_stale_rollback_fencing_nack(
        &self,
        idx: usize,
        report: &ApplyReport,
        assigned_expected: BundleHash,
    ) -> bool {
        let record = &self.state.rollouts[idx];
        if record.status.phase.is_terminal() {
            return false;
        }
        let Some(original_gen) = record.rollback_of else {
            return false;
        };
        let failed_hash = self
            .state
            .rollouts
            .iter()
            .find(|r| r.manifest.generation == original_gen)
            .map(|r| r.manifest.bundle_hash);
        let is_known_rollback_base = report.active_hash != BundleHash::ZERO
            && (failed_hash == Some(report.active_hash)
                || record.manifest.previous_known_good == Some(report.active_hash));
        if !is_known_rollback_base {
            return false;
        }
        if report.active_hash != assigned_expected {
            return true;
        }
        // Пока агент отправлял NACK, параллельный опрос `/desired` мог уже обновить реестр
        // до актуального хеша. Повторный NACK из буферизованного старого манифеста распознаём
        // по точному fencing-конфликту с known-good; ошибки самого откатного бандла не скрываем.
        let Some(lkg_hash) = record.manifest.previous_known_good else {
            return false;
        };
        let fencing_detail = format!(
            "ожидаемый активный хеш {lkg_hash} не совпадает с текущим {}",
            report.active_hash
        );
        report.detail.as_deref() == Some(fencing_detail.as_str())
    }

    fn active_policy(&self) -> Option<&RolloutPolicy> {
        self.state
            .rollouts
            .iter()
            .rev()
            .find(|r| !r.status.phase.is_terminal())
            .map(|r| &r.policy)
    }

    fn ensure_cohort_capacity(&self, target: &[String]) -> Result<(), RolloutError> {
        let added = target
            .iter()
            .filter(|cohort| !self.state.cohorts.contains_key(*cohort))
            .count();
        if self.state.cohorts.len().saturating_add(added) > MAX_TRACKED_COHORTS {
            return Err(RolloutError::InvalidWaves(format!(
                "превышен лимит отслеживаемых cohorts ({MAX_TRACKED_COHORTS})"
            )));
        }
        Ok(())
    }

    fn evict_expired_agents(&mut self, now_ms: u64) {
        let ttl = self
            .state
            .rollouts
            .iter()
            .map(|r| r.policy.agent_ttl_ms)
            .max()
            .unwrap_or(30_000);
        // Храним запись агента с запасом (>= 30 минут или 10x максимального TTL политик).
        let retention = ttl.saturating_mul(10).max(1_800_000);
        let before = self.state.agents.len();
        self.state
            .agents
            .retain(|_, a| now_ms.saturating_sub(a.last_seen_ms) <= retention);
        if self.state.agents.len() != before {
            tracing::debug!(
                evicted = before - self.state.agents.len(),
                "удалены истёкшие по TTL записи агентов"
            );
        }
    }

    fn prune_state(&mut self, _now_ms: u64) {
        self.prune_terminal_rollouts();
        self.prune_manifests();
        self.prune_cohorts();
    }

    fn prune_terminal_rollouts(&mut self) {
        let terminal_count = self
            .state
            .rollouts
            .iter()
            .filter(|r| r.status.phase.is_terminal())
            .count();
        if terminal_count <= MAX_RETAINED_TERMINAL_ROLLOUTS {
            return;
        }
        let active_rollback_sources: BTreeSet<Generation> = self
            .state
            .rollouts
            .iter()
            .filter(|r| !r.status.phase.is_terminal())
            .filter_map(|r| r.rollback_of)
            .collect();
        let mut to_remove = terminal_count - MAX_RETAINED_TERMINAL_ROLLOUTS;
        self.state.rollouts.retain(|r| {
            if !r.status.phase.is_terminal()
                || to_remove == 0
                || active_rollback_sources.contains(&r.manifest.generation)
            {
                true
            } else {
                to_remove -= 1;
                false
            }
        });
    }

    /// Удаляет старые неиспользуемые манифесты, сохраняя LKG и все манифесты retained rollouts.
    fn prune_manifests(&mut self) {
        if self.state.manifests.len() <= MAX_TRACKED_MANIFESTS {
            return;
        }
        let mut protected = BTreeSet::new();
        if let Some(lkg) = &self.state.known_good {
            protected.insert(lkg.bundle_hash);
            if let Some(prev) = lkg.previous_known_good {
                protected.insert(prev);
            }
        }
        for record in &self.state.rollouts {
            protected.insert(record.manifest.bundle_hash);
            if let Some(prev) = record.manifest.previous_known_good {
                protected.insert(prev);
            }
        }
        let mut candidates: Vec<(Generation, BundleHash)> = self
            .state
            .manifests
            .iter()
            .filter(|(hash, _)| !protected.contains(hash))
            .map(|(hash, manifest)| (manifest.generation, *hash))
            .collect();
        candidates.sort_by_key(|(generation, _)| *generation);
        let mut excess = self.state.manifests.len() - MAX_TRACKED_MANIFESTS;
        for (_, hash) in candidates {
            if excess == 0 {
                break;
            }
            self.state.manifests.remove(&hash);
            excess -= 1;
        }
    }

    fn prune_cohorts(&mut self) {
        if self.state.cohorts.len() <= MAX_TRACKED_COHORTS {
            return;
        }
        let referenced: BTreeSet<&str> = self
            .state
            .rollouts
            .iter()
            .flat_map(|r| r.manifest.target_cohorts.iter().map(String::as_str))
            .collect();
        let mut excess = self.state.cohorts.len() - MAX_TRACKED_COHORTS;
        self.state.cohorts.retain(|cohort, _| {
            if excess > 0 && !referenced.contains(cohort.as_str()) {
                excess -= 1;
                false
            } else {
                true
            }
        });
    }

    /// Синхронно обновляет gauge метрик из собственного состояния актора.
    /// Вызывается при загрузке state, после publish/rollback/gate evaluation и на тике —
    /// не вызывается на каждый heartbeat и не обращается к каналу актора.
    fn update_state_gauges(&self, now_ms: u64) {
        let ttl = self.active_policy().map_or(30_000, |p| p.agent_ttl_ms);
        let live_agents = self
            .state
            .agents
            .values()
            .filter(|a| now_ms.saturating_sub(a.last_seen_ms) <= ttl)
            .count();
        let mut phases = RolloutPhaseCounts::default();
        let mut active_generation = 0u64;
        for record in &self.state.rollouts {
            let slot = match record.status.phase {
                RolloutPhase::Canary => &mut phases.canary,
                RolloutPhase::Observing => &mut phases.observing,
                RolloutPhase::Promoting => &mut phases.promoting,
                RolloutPhase::RollingBack => &mut phases.rolling_back,
                RolloutPhase::Completed
                | RolloutPhase::Aborted
                | RolloutPhase::RolledBack
                | RolloutPhase::Failed => continue,
            };
            *slot = slot.saturating_add(1);
            active_generation = record.manifest.generation.0;
        }
        self.telemetry.update_rollout_state(
            u64::try_from(live_agents).unwrap_or(u64::MAX),
            u64::try_from(self.state.cohorts.len()).unwrap_or(u64::MAX),
            active_generation,
            phases,
        );
    }

    async fn persist(&self) -> Result<(), RolloutError> {
        let path = self.state_path.clone();
        let snapshot = self.state.clone();
        tokio::task::spawn_blocking(move || save_state(&path, &snapshot))
            .await
            .map_err(|err| RolloutError::State(format!("join записи durable state: {err}")))?
    }

    async fn persist_and_notify(&mut self) -> Result<(), RolloutError> {
        self.persist().await?;
        for agent in self.state.agents.values_mut() {
            agent.last_persisted_seen_ms = agent.last_seen_ms;
        }
        self.changes.send_modify(|rev| *rev = rev.saturating_add(1));
        Ok(())
    }
}

fn required_quorum(expected: u32, bps: u32) -> u32 {
    if expected == 0 {
        return 1;
    }
    let product = u64::from(expected) * u64::from(bps);
    let quorum = product.div_ceil(10_000).max(1);
    quorum.min(u64::from(expected)) as u32
}

fn build_progress(
    previous: &[CohortProgress],
    target_cohorts: &[String],
    wave_progress: &[(String, u32, u32, u32)],
) -> Vec<CohortProgress> {
    target_cohorts
        .iter()
        .map(|cohort| {
            wave_progress
                .iter()
                .find(|(c, _, _, _)| c == cohort)
                .map(|(c, expected, activated, rejected)| {
                    let done = activated.saturating_add(*rejected).min(*expected);
                    CohortProgress {
                        cohort: c.clone(),
                        expected: *expected,
                        activated: *activated,
                        rejected: *rejected,
                        pending: expected.saturating_sub(done),
                    }
                })
                .or_else(|| previous.iter().find(|p| &p.cohort == cohort).cloned())
                .unwrap_or_else(|| CohortProgress {
                    cohort: cohort.clone(),
                    expected: 0,
                    activated: 0,
                    rejected: 0,
                    pending: 0,
                })
        })
        .collect()
}

fn validate_name(field: &str, value: &str, max_chars: usize) -> Result<(), String> {
    if value.trim().is_empty() {
        return Err(format!(
            "{field} не должен быть пустым или состоять из пробелов"
        ));
    }
    let len = value.chars().count();
    if len > max_chars {
        return Err(format!("{field} длиннее {max_chars} символов ({len})"));
    }
    if value.chars().any(char::is_control) {
        return Err(format!("{field} содержит управляющие символы"));
    }
    Ok(())
}

fn validate_waves(target_cohorts: &[String], waves: &[Vec<String>]) -> Result<(), RolloutError> {
    if waves.is_empty() || waves.iter().any(Vec::is_empty) {
        return Err(RolloutError::InvalidWaves(
            "waves не должен быть пустым, и каждая волна обязана содержать хотя бы один cohort"
                .to_owned(),
        ));
    }
    let target: BTreeSet<&str> = target_cohorts.iter().map(String::as_str).collect();
    let mut seen = BTreeSet::new();
    for (idx, wave) in waves.iter().enumerate() {
        for cohort in wave {
            validate_name("cohort", cohort, MAX_AGENT_ID_CHARS)
                .map_err(RolloutError::InvalidWaves)?;
            if !target.contains(cohort.as_str()) {
                return Err(RolloutError::InvalidWaves(format!(
                    "cohort {cohort:?} в волне {idx} отсутствует в target_cohorts"
                )));
            }
            if !seen.insert(cohort.as_str()) {
                return Err(RolloutError::InvalidWaves(format!(
                    "cohort {cohort:?} повторяется в нескольких волнах"
                )));
            }
        }
    }
    if seen.len() != target.len() || seen.len() > MAX_TARGET_COHORTS {
        let missing: Vec<&str> = target.difference(&seen).copied().collect();
        return Err(RolloutError::InvalidWaves(format!(
            "объединение waves не совпадает с target_cohorts; не покрыты: {missing:?}"
        )));
    }
    Ok(())
}

fn validate_policy(policy: &RolloutPolicy) -> Result<(), RolloutError> {
    if !(1..=10_000).contains(&policy.ack_quorum_bps) {
        return Err(RolloutError::InvalidPolicy(format!(
            "ack_quorum_bps ({}) должен быть в диапазоне 1..=10_000",
            policy.ack_quorum_bps
        )));
    }
    if policy.ack_timeout_ms == 0 || policy.agent_ttl_ms == 0 {
        return Err(RolloutError::InvalidPolicy(
            "ack_timeout_ms и agent_ttl_ms должны быть > 0".to_owned(),
        ));
    }
    if !policy.gates.is_empty() && policy.gate_interval_ms == 0 {
        return Err(RolloutError::InvalidPolicy(
            "gate_interval_ms должен быть > 0 при наличии gates".to_owned(),
        ));
    }
    if !policy.gates.is_empty() && policy.observation_window_ms == 0 {
        return Err(RolloutError::InvalidPolicy(
            "observation_window_ms должен быть > 0 при наличии gates".to_owned(),
        ));
    }
    if policy.gates.len() > MAX_GATES {
        return Err(RolloutError::InvalidPolicy(format!(
            "число gates ({}) превышает лимит {MAX_GATES}",
            policy.gates.len()
        )));
    }
    for gate in &policy.gates {
        validate_name("gate.name", &gate.name, MAX_AGENT_ID_CHARS)
            .map_err(RolloutError::InvalidPolicy)?;
        if gate.promql.trim().is_empty() || gate.promql.chars().count() > MAX_PROMQL_CHARS {
            return Err(RolloutError::InvalidPolicy(format!(
                "gate {:?}: пустой или слишком длинный promql",
                gate.name
            )));
        }
        if !gate.max.is_finite() {
            return Err(RolloutError::InvalidPolicy(format!(
                "gate {:?}: max должен быть конечным числом",
                gate.name
            )));
        }
    }
    Ok(())
}

fn load_state(path: &Path, now_ms: u64) -> Result<DurableState, RolloutError> {
    let file = match File::open(path) {
        Ok(file) => file,
        Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(DurableState::default()),
        Err(err) => {
            return Err(RolloutError::State(format!(
                "открытие {}: {err}",
                path.display()
            )));
        }
    };
    if let Ok(meta) = file.metadata()
        && meta.len() > MAX_STATE_FILE_BYTES
    {
        return Err(RolloutError::State(format!(
            "файл {} превышает лимит {MAX_STATE_FILE_BYTES} байт ({})",
            path.display(),
            meta.len()
        )));
    }
    let mut data = Vec::new();
    file.take(MAX_STATE_FILE_BYTES.saturating_add(1))
        .read_to_end(&mut data)
        .map_err(|err| RolloutError::State(format!("чтение {}: {err}", path.display())))?;
    if data.len() as u64 > MAX_STATE_FILE_BYTES {
        return Err(RolloutError::State(format!(
            "файл {} превышает лимит {MAX_STATE_FILE_BYTES} байт",
            path.display()
        )));
    }
    let mut state: DurableState = serde_json::from_slice(&data)
        .map_err(|err| RolloutError::State(format!("разбор {}: {err}", path.display())))?;
    if state.version != STATE_VERSION {
        return Err(RolloutError::State(format!(
            "неподдерживаемая версия durable state {}: {}",
            state.version, STATE_VERSION
        )));
    }
    if state.rollouts.len() > MAX_RETAINED_TERMINAL_ROLLOUTS.saturating_add(2)
        || state.cohorts.len() > MAX_TRACKED_COHORTS
        || state.agents.len() > MAX_TRACKED_AGENTS
    {
        return Err(RolloutError::State(
            "durable state превышает жёсткие лимиты коллекций".to_owned(),
        ));
    }
    // Валидация восстановленных данных: никаких паник на повреждённом state.
    for record in &state.rollouts {
        record.manifest.validate()?;
        record.status.validate()?;
        validate_waves(&record.manifest.target_cohorts, &record.waves)?;
        validate_detail(record.status.reason.as_deref())?;
        if record.wave_index >= record.waves.len() {
            return Err(RolloutError::State(format!(
                "некорректный wave_index у поколения {}",
                record.manifest.generation
            )));
        }
        if record.policy.ack_timeout_ms == 0
            || record.policy.agent_ttl_ms == 0
            || (!record.policy.gates.is_empty() && record.policy.gate_interval_ms == 0)
        {
            return Err(RolloutError::State(format!(
                "нулевые таймауты политики у поколения {}",
                record.manifest.generation
            )));
        }
    }
    let ttl = state
        .rollouts
        .iter()
        .map(|r| r.policy.agent_ttl_ms)
        .max()
        .unwrap_or(30_000);
    let retention = ttl.saturating_mul(10).max(1_800_000);
    state
        .agents
        .retain(|_, a| now_ms.saturating_sub(a.last_seen_ms) <= retention);
    for record in &mut state.rollouts {
        if !record.policy.gates.is_empty() && record.policy.observation_window_ms == 0 {
            // Старый state с нулевым окном всё равно обязан пройти успешную проверку gates.
            record.policy.observation_window_ms = 1;
        }
        if let Some(gate) = &mut record.gate {
            gate.gate_in_flight = false;
        }
    }
    Ok(state)
}

fn save_state(path: &Path, state: &DurableState) -> Result<(), RolloutError> {
    let bytes = serde_json::to_vec(state)
        .map_err(|err| RolloutError::State(format!("сериализация: {err}")))?;
    let dir = path.parent().ok_or_else(|| {
        RolloutError::State("у state-файла нет родительского каталога".to_owned())
    })?;
    let tmp = dir.join(format!(
        ".rollout_state.{}.{}.tmp",
        std::process::id(),
        STATE_TMP_SEQ.fetch_add(1, Ordering::Relaxed)
    ));
    let write_res = (|| -> Result<(), RolloutError> {
        let mut file = OpenOptions::new().create_new(true).write(true).open(&tmp)?;
        file.write_all(&bytes)?;
        file.sync_all()?;
        Ok(())
    })();
    if let Err(err) = write_res {
        let _ = fs::remove_file(&tmp);
        return Err(err);
    }
    fs::rename(&tmp, path)?;
    File::open(dir)?.sync_all()?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn quorum_math_uses_ceil_and_never_exceeds_expected() {
        assert_eq!(required_quorum(3, 10_000), 3);
        assert_eq!(required_quorum(3, 6_667), 3);
        assert_eq!(required_quorum(3, 6_666), 2);
        assert_eq!(required_quorum(2, 5_000), 1);
        assert_eq!(required_quorum(1, 10_000), 1);
        assert_eq!(required_quorum(0, 10_000), 1);
    }

    #[test]
    fn waves_must_cover_exact_target_set_without_duplicates_or_empty() {
        let target = vec!["a".to_owned(), "b".to_owned()];
        assert!(validate_waves(&target, &[vec!["a".into()], vec!["b".into()]]).is_ok());
        assert!(validate_waves(&target, &[vec!["a".into(), "b".into()]]).is_ok());
        assert!(validate_waves(&target, &[vec!["a".into()]]).is_err());
        assert!(
            validate_waves(&target, &[vec!["a".into(), "a".into()], vec!["b".into()]]).is_err()
        );
        assert!(validate_waves(&target, &[vec!["a".into(), "b".into(), "c".into()]]).is_err());
        assert!(validate_waves(&target, &[vec!["a".into()], vec![]]).is_err());
    }

    #[test]
    fn load_state_rejects_oversized_file_without_reading_it_all() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("rollout_state.json");
        let file = File::create(&path).unwrap();
        file.set_len(MAX_STATE_FILE_BYTES + 1).unwrap();
        assert!(matches!(
            load_state(&path, 1_000_000),
            Err(RolloutError::State(_))
        ));
    }

    #[test]
    fn legacy_agent_record_without_new_fields_deserializes() {
        let rec: AgentRecord = serde_json::from_str(
            r#"{"cohort":"canary","last_seen_ms":100,"active_generation":1,"active_hash":"0000000000000000000000000000000000000000000000000000000000000000"}"#,
        )
        .unwrap();
        assert_eq!(rec.cohort, "canary");
        assert!(!rec.state_reported);
        assert_eq!(rec.last_persisted_seen_ms, 0);
    }
}
