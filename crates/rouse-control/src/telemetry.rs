//! Компонентный фасад метрик Rouse Control 2.0 (Prometheus / VictoriaMetrics).
//!
//! Все счётчики и gauge хранятся в lock-free атомиках из `rouse-telemetry`. Допускаются только
//! фиксированные низкокардинальные значения labels из перечислений ниже: сырые пути URL,
//! идентификаторы агентов/cohorts, поколения rollout, имена gates и тексты ошибок не экспортируются.

use std::fmt::Write as _;
use std::sync::Arc;

use rouse_telemetry::{
    Counter, Gauge, MetricsCollector, ProcessCollector, Registry, render_counter_family,
    render_gauge_u64,
};

pub use rouse_telemetry::PROMETHEUS_CONTENT_TYPE;

use crate::gates::GateError;

/// Фиксированные шаблоны HTTP-маршрутов Control (label `route`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HttpRoute {
    /// `GET /v1/health`.
    Health,
    /// `PUT|GET /v1/bundles/{hash}`.
    Bundle,
    /// `POST /v1/rollouts`.
    Rollout,
    /// `GET /v1/rollouts/{generation}`.
    RolloutStatus,
    /// `GET /v1/cohorts/{cohort}/desired`.
    Desired,
    /// `POST /v1/reports`.
    Report,
    /// `POST /v1/reports/batch`.
    ReportBatch,
    /// `POST /v1/agents/heartbeat`.
    Heartbeat,
    /// Любой прочий путь (включая 404).
    Unknown,
}

impl HttpRoute {
    /// Все допустимые значения label `route`.
    pub const ALL: [Self; 9] = [
        Self::Health,
        Self::Bundle,
        Self::Rollout,
        Self::RolloutStatus,
        Self::Desired,
        Self::Report,
        Self::ReportBatch,
        Self::Heartbeat,
        Self::Unknown,
    ];

    /// Возвращает стабильное значение label `route`.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Health => "health",
            Self::Bundle => "bundle",
            Self::Rollout => "rollout",
            Self::RolloutStatus => "rollout_status",
            Self::Desired => "desired",
            Self::Report => "report",
            Self::ReportBatch => "report_batch",
            Self::Heartbeat => "heartbeat",
            Self::Unknown => "unknown",
        }
    }

    /// Классифицирует путь по фиксированному шаблону маршрута без выделения памяти.
    pub fn from_path(path: &str) -> Self {
        match path {
            "/v1/health" => return Self::Health,
            "/v1/rollouts" => return Self::Rollout,
            "/v1/reports" => return Self::Report,
            "/v1/reports/batch" => return Self::ReportBatch,
            "/v1/agents/heartbeat" => return Self::Heartbeat,
            _ => {}
        }
        if let Some(rest) = path.strip_prefix("/v1/bundles/") {
            if !rest.is_empty() && !rest.contains('/') {
                return Self::Bundle;
            }
            return Self::Unknown;
        }
        if let Some(rest) = path.strip_prefix("/v1/rollouts/") {
            if !rest.is_empty() && !rest.contains('/') {
                return Self::RolloutStatus;
            }
            return Self::Unknown;
        }
        if let Some(rest) = path.strip_prefix("/v1/cohorts/") {
            if let Some(cohort) = rest.strip_suffix("/desired")
                && !cohort.is_empty()
                && !cohort.contains('/')
            {
                return Self::Desired;
            }
            return Self::Unknown;
        }
        Self::Unknown
    }
}

/// Класс HTTP-статуса финального ответа (label `code_class`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HttpCodeClass {
    /// 2xx.
    C2xx,
    /// 3xx.
    C3xx,
    /// 4xx.
    C4xx,
    /// 5xx (и прочие нестандартные серверные коды).
    C5xx,
}

impl HttpCodeClass {
    /// Все допустимые значения label `code_class`.
    pub const ALL: [Self; 4] = [Self::C2xx, Self::C3xx, Self::C4xx, Self::C5xx];

    /// Возвращает стабильное значение label `code_class`.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::C2xx => "2xx",
            Self::C3xx => "3xx",
            Self::C4xx => "4xx",
            Self::C5xx => "5xx",
        }
    }

    /// Определяет класс по числовому коду HTTP-статуса.
    pub const fn from_status(status: u16) -> Self {
        match status {
            200..=299 => Self::C2xx,
            300..=399 => Self::C3xx,
            400..=499 => Self::C4xx,
            _ => Self::C5xx,
        }
    }
}

/// Класс ошибки HTTP API Control (label `class`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HttpErrorClass {
    /// Ошибка клиента (4xx).
    Client,
    /// Внутренняя ошибка сервера или недоступность admission semaphore (5xx).
    Server,
    /// Внутренний цикл `RolloutEngine` остановлен.
    EngineStopped,
}

impl HttpErrorClass {
    /// Все допустимые значения label `class` для ошибок HTTP.
    pub const ALL: [Self; 3] = [Self::Client, Self::Server, Self::EngineStopped];

    /// Возвращает стабильное значение label `class`.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Client => "client",
            Self::Server => "server",
            Self::EngineStopped => "engine_stopped",
        }
    }
}

/// Результат одной пакетной проверки SLI gates (label `result`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GateEvaluationResult {
    /// Все gates успешно пройдены.
    Success,
    /// Значение метрики превысило порог `max`.
    ThresholdExceeded,
    /// Нет свежего sample Prometheus.
    Stale,
    /// Некорректный ответ Prometheus или неконечное значение метрики.
    InvalidResponse,
    /// Таймаут опроса Prometheus.
    Timeout,
    /// Транспортная HTTP-ошибка опроса Prometheus.
    Http,
}

impl GateEvaluationResult {
    /// Все допустимые значения label `result`.
    pub const ALL: [Self; 6] = [
        Self::Success,
        Self::ThresholdExceeded,
        Self::Stale,
        Self::InvalidResponse,
        Self::Timeout,
        Self::Http,
    ];

    /// Возвращает стабильное значение label `result`.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Success => "success",
            Self::ThresholdExceeded => "threshold_exceeded",
            Self::Stale => "stale",
            Self::InvalidResponse => "invalid_response",
            Self::Timeout => "timeout",
            Self::Http => "http",
        }
    }

    /// Классифицирует структурную ошибку gate без разбора текста сообщения.
    pub const fn from_error(err: &GateError) -> Self {
        match err {
            GateError::ThresholdExceeded { .. } => Self::ThresholdExceeded,
            GateError::StaleSample { .. } => Self::Stale,
            GateError::InvalidResponse(_) => Self::InvalidResponse,
            GateError::Timeout => Self::Timeout,
            GateError::Http(_) => Self::Http,
        }
    }
}

/// Операция NATS-моста Control (label `operation`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NatsOperation {
    /// Входящий RPC-запрос.
    Rpc,
    /// Приём отчёта из NATS KV.
    Report,
    /// Зеркалирование состояния Control в JetStream.
    Mirror,
    /// Публикация сообщения в NATS.
    Publish,
}

impl NatsOperation {
    /// Все допустимые значения label `operation`.
    pub const ALL: [Self; 4] = [Self::Rpc, Self::Report, Self::Mirror, Self::Publish];

    /// Возвращает стабильное значение label `operation`.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Rpc => "rpc",
            Self::Report => "report",
            Self::Mirror => "mirror",
            Self::Publish => "publish",
        }
    }
}

/// Результат операции NATS-моста (label `result`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NatsOperationResult {
    /// Успешное завершение.
    Success,
    /// Завершение с ошибкой.
    Error,
}

impl NatsOperationResult {
    /// Все допустимые значения label `result`.
    pub const ALL: [Self; 2] = [Self::Success, Self::Error];

    /// Возвращает стабильное значение label `result`.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Success => "success",
            Self::Error => "error",
        }
    }
}

/// Класс ошибки NATS-моста (label `class`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NatsErrorClass {
    /// Ошибка разбора или валидации сообщения/ключа.
    Decode,
    /// Ошибка клиентского подключения NATS.
    Client,
    /// Ошибка JetStream KV / Object Store.
    JetStream,
    /// Ошибка `RolloutHandle` при обработке операции.
    Rollout,
    /// Ошибка публикации сообщения в NATS.
    Publish,
}

impl NatsErrorClass {
    /// Все допустимые значения label `class` для ошибок NATS.
    pub const ALL: [Self; 5] = [
        Self::Decode,
        Self::Client,
        Self::JetStream,
        Self::Rollout,
        Self::Publish,
    ];

    /// Возвращает стабильное значение label `class`.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Decode => "decode",
            Self::Client => "client",
            Self::JetStream => "jetstream",
            Self::Rollout => "rollout",
            Self::Publish => "publish",
        }
    }
}

/// Событие автоматического отката rollout (label `event`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RollbackEvent {
    /// Запись отката успешно создана.
    Started,
    /// Исходный rollout переведён в `RolledBack`.
    Completed,
    /// Сам откат завершился ошибкой.
    Failed,
}

impl RollbackEvent {
    /// Все допустимые значения label `event`.
    pub const ALL: [Self; 3] = [Self::Started, Self::Completed, Self::Failed];

    /// Возвращает стабильное значение label `event`.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Started => "started",
            Self::Completed => "completed",
            Self::Failed => "failed",
        }
    }
}

/// Число активных (незавершённых) rollout в каждой фазе.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct RolloutPhaseCounts {
    /// Rollout в фазе `Canary`.
    pub canary: u64,
    /// Rollout в фазе `Observing`.
    pub observing: u64,
    /// Rollout в фазе `Promoting`.
    pub promoting: u64,
    /// Rollout в фазе `RollingBack`.
    pub rolling_back: u64,
}

const PHASE_LABELS: [&str; 4] = ["canary", "observing", "promoting", "rolling_back"];

struct TelemetryInner {
    agents: Gauge,
    cohorts: Gauge,
    rollout_generation: Gauge,
    rollout_phases: [Gauge; 4],
    rollbacks: [Counter; 3],
    gate_evaluations: [Counter; 6],
    http_requests: [[Counter; 4]; 9],
    http_errors: [[Counter; 3]; 9],
    nats_operations: [[Counter; 2]; 4],
    nats_errors: [[Counter; 5]; 4],
}

impl Default for TelemetryInner {
    fn default() -> Self {
        Self {
            agents: Gauge::new(),
            cohorts: Gauge::new(),
            rollout_generation: Gauge::new(),
            rollout_phases: std::array::from_fn(|_| Gauge::new()),
            rollbacks: std::array::from_fn(|_| Counter::new()),
            gate_evaluations: std::array::from_fn(|_| Counter::new()),
            http_requests: std::array::from_fn(|_| std::array::from_fn(|_| Counter::new())),
            http_errors: std::array::from_fn(|_| std::array::from_fn(|_| Counter::new())),
            nats_operations: std::array::from_fn(|_| std::array::from_fn(|_| Counter::new())),
            nats_errors: std::array::from_fn(|_| std::array::from_fn(|_| Counter::new())),
        }
    }
}

/// Клонированный хэндл реестра метрик Control (разделяется между HTTP, RolloutEngine и NATS).
#[derive(Clone)]
pub struct Telemetry {
    inner: Arc<TelemetryInner>,
    registry: Registry,
}

impl std::fmt::Debug for Telemetry {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Telemetry").finish_non_exhaustive()
    }
}

impl Default for Telemetry {
    fn default() -> Self {
        Self::new()
    }
}

impl Telemetry {
    /// Создаёт реестр метрик Control и регистрирует общий [`ProcessCollector`].
    pub fn new() -> Self {
        let registry = Registry::new();
        registry.register_collector(Arc::new(ProcessCollector::new()));
        Self {
            inner: Arc::new(TelemetryInner::default()),
            registry,
        }
    }

    /// Возвращает общий реестр коллекторов (например, для регистрации дополнительных источников).
    pub fn registry(&self) -> &Registry {
        &self.registry
    }

    /// Регистрирует дополнительный источник метрик.
    pub fn register_collector(&self, collector: Arc<dyn MetricsCollector>) {
        self.registry.register_collector(collector);
    }

    /// Обновляет gauge состояния rollout из снимка `RolloutEngine` (без async-запросов к актору).
    pub fn update_rollout_state(
        &self,
        live_agents: u64,
        cohorts: u64,
        active_generation: u64,
        phases: RolloutPhaseCounts,
    ) {
        self.inner.agents.set(live_agents);
        self.inner.cohorts.set(cohorts);
        self.inner.rollout_generation.set(active_generation);
        self.inner.rollout_phases[0].set(phases.canary);
        self.inner.rollout_phases[1].set(phases.observing);
        self.inner.rollout_phases[2].set(phases.promoting);
        self.inner.rollout_phases[3].set(phases.rolling_back);
    }

    /// Увеличивает счётчик события автоматического отката.
    pub fn inc_rollback(&self, event: RollbackEvent) {
        self.inner.rollbacks[event as usize].inc();
    }

    /// Увеличивает счётчик завершённой пакетной проверки SLI gates.
    pub fn inc_gate_evaluation(&self, result: GateEvaluationResult) {
        self.inner.gate_evaluations[result as usize].inc();
    }

    /// Учитывает один HTTP-запрос Control с финальным кодом ответа.
    pub fn record_http_request(&self, route: HttpRoute, code_class: HttpCodeClass) {
        self.inner.http_requests[route as usize][code_class as usize].inc();
    }

    /// Учитывает один ошибочный HTTP-ответ Control.
    pub fn record_http_error(&self, route: HttpRoute, class: HttpErrorClass) {
        self.inner.http_errors[route as usize][class as usize].inc();
    }

    /// Учитывает результат операции NATS-моста (при ошибке увеличивает оба семейства).
    pub fn record_nats_operation(
        &self,
        operation: NatsOperation,
        result: Result<(), NatsErrorClass>,
    ) {
        match result {
            Ok(()) => self.inner.nats_operations[operation as usize]
                [NatsOperationResult::Success as usize]
                .inc(),
            Err(class) => {
                self.inner.nats_operations[operation as usize][NatsOperationResult::Error as usize]
                    .inc();
                self.inner.nats_errors[operation as usize][class as usize].inc();
            }
        }
    }

    /// Рендерит Prometheus text format 0.0.4 в строку.
    pub fn render_prometheus(&self) -> String {
        let mut out = String::with_capacity(12 << 10);
        self.collect(&mut out);
        out
    }
}

impl MetricsCollector for Telemetry {
    fn collect(&self, out: &mut String) {
        self.registry.render_collectors(out);
        render_gauge_u64(
            out,
            "rouse_control_agents",
            "Число живых агентов Control с учётом TTL текущего rollout",
            &[],
            self.inner.agents.get(),
        );
        render_gauge_u64(
            out,
            "rouse_control_cohorts",
            "Число cohorts, хранящихся в состоянии Control",
            &[],
            self.inner.cohorts.get(),
        );
        render_gauge_u64(
            out,
            "rouse_control_rollout_generation",
            "Поколение последнего активного rollout, 0 если активного rollout нет",
            &[],
            self.inner.rollout_generation.get(),
        );
        let phase_labels: [[(&str, &str); 1]; 4] =
            std::array::from_fn(|idx| [("phase", PHASE_LABELS[idx])]);
        let phase_samples: Vec<(&[(&str, &str)], u64)> = phase_labels
            .iter()
            .enumerate()
            .map(|(idx, labels)| (labels.as_slice(), self.inner.rollout_phases[idx].get()))
            .collect();
        render_gauge_family_u64(
            out,
            "rouse_control_rollouts",
            "Число активных rollout по фазам",
            &phase_samples,
        );
        let rollback_labels: [[(&str, &str); 1]; 3] =
            std::array::from_fn(|idx| [("event", RollbackEvent::ALL[idx].as_str())]);
        let rollback_samples: Vec<(&[(&str, &str)], u64)> = rollback_labels
            .iter()
            .enumerate()
            .map(|(idx, labels)| (labels.as_slice(), self.inner.rollbacks[idx].get()))
            .collect();
        render_counter_family(
            out,
            "rouse_control_rollbacks_total",
            "Число автоматических откатов rollout по событию",
            &rollback_samples,
        );
        let gate_labels: [[(&str, &str); 1]; 6] =
            std::array::from_fn(|idx| [("result", GateEvaluationResult::ALL[idx].as_str())]);
        let gate_samples: Vec<(&[(&str, &str)], u64)> = gate_labels
            .iter()
            .enumerate()
            .map(|(idx, labels)| (labels.as_slice(), self.inner.gate_evaluations[idx].get()))
            .collect();
        render_counter_family(
            out,
            "rouse_control_gate_evaluations_total",
            "Число завершённых пакетных проверок SLI gates по результату",
            &gate_samples,
        );
        let http_request_labels: [[(&str, &str); 2]; 36] = std::array::from_fn(|idx| {
            [
                ("route", HttpRoute::ALL[idx / 4].as_str()),
                ("code_class", HttpCodeClass::ALL[idx % 4].as_str()),
            ]
        });
        let mut http_request_samples = Vec::with_capacity(36);
        for (idx, labels) in http_request_labels.iter().enumerate() {
            http_request_samples.push((
                labels.as_slice(),
                self.inner.http_requests[idx / 4][idx % 4].get(),
            ));
        }
        render_counter_family(
            out,
            "rouse_control_http_requests_total",
            "Число HTTP-запросов Control по шаблону маршрута и классу статуса",
            &http_request_samples,
        );
        let http_error_labels: [[(&str, &str); 2]; 27] = std::array::from_fn(|idx| {
            [
                ("route", HttpRoute::ALL[idx / 3].as_str()),
                ("class", HttpErrorClass::ALL[idx % 3].as_str()),
            ]
        });
        let mut http_error_samples = Vec::with_capacity(27);
        for (idx, labels) in http_error_labels.iter().enumerate() {
            http_error_samples.push((
                labels.as_slice(),
                self.inner.http_errors[idx / 3][idx % 3].get(),
            ));
        }
        render_counter_family(
            out,
            "rouse_control_http_errors_total",
            "Число ошибок HTTP API Control по маршруту и классу",
            &http_error_samples,
        );
        let nats_operation_labels: [[(&str, &str); 2]; 8] = std::array::from_fn(|idx| {
            [
                ("operation", NatsOperation::ALL[idx / 2].as_str()),
                ("result", NatsOperationResult::ALL[idx % 2].as_str()),
            ]
        });
        let mut nats_operation_samples = Vec::with_capacity(8);
        for (idx, labels) in nats_operation_labels.iter().enumerate() {
            nats_operation_samples.push((
                labels.as_slice(),
                self.inner.nats_operations[idx / 2][idx % 2].get(),
            ));
        }
        render_counter_family(
            out,
            "rouse_control_nats_operations_total",
            "Число операций NATS-моста Control по результату",
            &nats_operation_samples,
        );
        let nats_error_labels: [[(&str, &str); 2]; 20] = std::array::from_fn(|idx| {
            [
                ("operation", NatsOperation::ALL[idx / 5].as_str()),
                ("class", NatsErrorClass::ALL[idx % 5].as_str()),
            ]
        });
        let mut nats_error_samples = Vec::with_capacity(20);
        for (idx, labels) in nats_error_labels.iter().enumerate() {
            nats_error_samples.push((
                labels.as_slice(),
                self.inner.nats_errors[idx / 5][idx % 5].get(),
            ));
        }
        render_counter_family(
            out,
            "rouse_control_nats_errors_total",
            "Число ошибок NATS-моста Control по операции и классу",
            &nats_error_samples,
        );
    }
}

/// Рендерит семейство gauge с одним `# HELP` / `# TYPE` (в `rouse-telemetry` есть только одиночный gauge).
fn render_gauge_family_u64(
    out: &mut String,
    name: &str,
    help: &str,
    samples: &[(&[(&str, &str)], u64)],
) {
    let _ = writeln!(out, "# HELP {name} {help}");
    let _ = writeln!(out, "# TYPE {name} gauge");
    for &(labels, value) in samples {
        out.push_str(name);
        out.push('{');
        for (idx, (key, val)) in labels.iter().enumerate() {
            if idx > 0 {
                out.push(',');
            }
            let _ = write!(out, "{key}=\"{val}\"");
        }
        let _ = writeln!(out, "}} {value}");
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeSet;

    #[test]
    fn route_templates_never_expose_raw_paths() {
        assert_eq!(HttpRoute::from_path("/v1/health"), HttpRoute::Health);
        assert_eq!(
            HttpRoute::from_path("/v1/bundles/abcdef"),
            HttpRoute::Bundle
        );
        assert_eq!(HttpRoute::from_path("/v1/rollouts"), HttpRoute::Rollout);
        assert_eq!(
            HttpRoute::from_path("/v1/rollouts/42"),
            HttpRoute::RolloutStatus
        );
        assert_eq!(
            HttpRoute::from_path("/v1/cohorts/canary/desired"),
            HttpRoute::Desired
        );
        assert_eq!(HttpRoute::from_path("/v1/reports"), HttpRoute::Report);
        assert_eq!(
            HttpRoute::from_path("/v1/reports/batch"),
            HttpRoute::ReportBatch
        );
        assert_eq!(
            HttpRoute::from_path("/v1/agents/heartbeat"),
            HttpRoute::Heartbeat
        );
        assert_eq!(HttpRoute::from_path("/metrics"), HttpRoute::Unknown);
        assert_eq!(
            HttpRoute::from_path("/v1/agents/secret-agent-id"),
            HttpRoute::Unknown
        );
        assert_eq!(HttpRoute::from_path("/v1/bundles/"), HttpRoute::Unknown);
        assert_eq!(HttpRoute::from_path("/v1/bundles/a/b"), HttpRoute::Unknown);
    }

    #[test]
    fn render_has_single_help_type_per_family_and_unique_label_sets() {
        let telemetry = Telemetry::new();
        telemetry.update_rollout_state(
            3,
            2,
            7,
            RolloutPhaseCounts {
                canary: 1,
                observing: 1,
                promoting: 0,
                rolling_back: 1,
            },
        );
        telemetry.inc_rollback(RollbackEvent::Started);
        telemetry.inc_gate_evaluation(GateEvaluationResult::Timeout);
        telemetry.record_http_request(HttpRoute::Health, HttpCodeClass::C2xx);
        telemetry.record_http_error(HttpRoute::Unknown, HttpErrorClass::Client);
        telemetry.record_nats_operation(NatsOperation::Rpc, Err(NatsErrorClass::Decode));

        let out = telemetry.render_prometheus();
        assert!(out.ends_with('\n'));
        assert!(out.contains("rouse_control_agents 3\n"));
        assert!(out.contains("rouse_control_cohorts 2\n"));
        assert!(out.contains("rouse_control_rollout_generation 7\n"));
        assert!(out.contains("rouse_control_rollouts{phase=\"canary\"} 1\n"));
        assert!(out.contains("rouse_control_rollouts{phase=\"rolling_back\"} 1\n"));
        assert!(out.contains("rouse_control_rollbacks_total{event=\"started\"} 1\n"));
        assert!(out.contains("rouse_control_gate_evaluations_total{result=\"timeout\"} 1\n"));
        assert!(out.contains("process_uptime_seconds "));

        let mut families = BTreeSet::new();
        let mut series = BTreeSet::new();
        for line in out.lines() {
            if let Some(rest) = line.strip_prefix("# HELP ") {
                let name = rest.split_whitespace().next().unwrap_or("");
                assert!(
                    families.insert(("HELP", name.to_owned())),
                    "дубликат HELP {name}"
                );
                let help = rest[name.len()..].trim();
                assert!(!help.is_empty(), "пустой HELP у {name}");
            } else if let Some(rest) = line.strip_prefix("# TYPE ") {
                let name = rest.split_whitespace().next().unwrap_or("");
                assert!(
                    families.insert(("TYPE", name.to_owned())),
                    "дубликат TYPE {name}"
                );
            } else {
                let key = line.split(' ').next().unwrap_or("");
                assert!(series.insert(key.to_owned()), "дубликат series {key}");
                for forbidden in [
                    "agent_id=",
                    "cohort=",
                    "generation=",
                    "hash=",
                    "bundle_hash=",
                    "gate=",
                    "path=",
                ] {
                    assert!(!key.contains(forbidden), "запрещённый label {forbidden}");
                }
            }
        }
    }
}
