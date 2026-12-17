//! Состояние отдельной реплики: семафор `max_in_flight`, bounded-очередь,
//! EWMA-обратная связь, circuit breaker с half-open пробой и anti-flapping веса.

use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use rouse_core::{BalancePolicy, NodeFeedback, NodeStats, RequestOutcome};
use serde::Serialize;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use crate::router::DynEgress;

/// Настройки circuit breaker узла.
#[derive(Debug, Clone, PartialEq)]
pub struct CircuitBreakerConfig {
    /// Число подряд идущих транспортных ошибок/таймаутов до открытия цепи.
    pub failure_threshold: u32,
    /// Базовое время удержания открытой цепи перед half-open пробой.
    pub open_duration: Duration,
    /// Верхний предел экспоненциально растущего cooldown при неудачных пробах.
    pub max_open_duration: Duration,
    /// Максимум одновременных пробных запросов в состоянии half-open.
    pub half_open_max_calls: u32,
    /// Число успешных пробных запросов для возврата в closed.
    pub successes_to_close: u32,
}

impl Default for CircuitBreakerConfig {
    fn default() -> Self {
        Self {
            failure_threshold: 5,
            open_duration: Duration::from_secs(1),
            max_open_duration: Duration::from_secs(30),
            half_open_max_calls: 1,
            successes_to_close: 1,
        }
    }
}

/// Гистерезис и ограничение скорости изменения весов (anti-flapping).
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct WeightHysteresis {
    /// Относительный порог изменения веса, при котором обновление применяется.
    pub ratio: f64,
    /// Максимальное изменение веса за одно обновление (например, `0.25` — не более ±25%).
    pub max_step_ratio: f64,
    /// Начальный множитель веса после восстановления узла из circuit breaker.
    pub recovery_initial_ratio: f64,
}

impl Default for WeightHysteresis {
    fn default() -> Self {
        Self {
            ratio: 0.10,
            max_step_ratio: 0.25,
            recovery_initial_ratio: 0.25,
        }
    }
}

/// Состояние circuit breaker для экспорта метрик.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum CircuitState {
    /// Цепь замкнута, узел участвует в балансировке.
    Closed,
    /// Цепь разомкнута, трафик на узел не подаётся до истечения cooldown.
    Open,
    /// Разрешена ограниченная half-open проба.
    HalfOpen,
}

/// Класс исхода запроса с точки зрения здоровья узла.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum NodeFailureKind {
    /// Транспортный сбой или таймаут: учитывается в circuit breaker и EWMA успешности.
    Transport,
    /// Перегрузка узла (429 / too many parts): мягко снижает EWMA успешности, не открывая цепь.
    Overload,
}

#[derive(Debug)]
pub(crate) struct CircuitBreaker {
    config: CircuitBreakerConfig,
    state: CircuitState,
    consecutive_failures: u32,
    opened_at: Option<Instant>,
    cooldown: Duration,
    half_open_in_flight: u32,
    half_open_successes: u32,
}

impl CircuitBreaker {
    fn new(config: CircuitBreakerConfig) -> Self {
        Self {
            config,
            state: CircuitState::Closed,
            consecutive_failures: 0,
            opened_at: None,
            cooldown: Duration::ZERO,
            half_open_in_flight: 0,
            half_open_successes: 0,
        }
    }

    /// Проверяет допуск запроса и атомарно резервирует half-open пробу.
    fn try_allow(&mut self, now: Instant, from_queue: bool) -> bool {
        match self.state {
            CircuitState::Closed => true,
            CircuitState::Open => {
                let elapsed = self
                    .opened_at
                    .map_or(Duration::MAX, |opened| now.duration_since(opened));
                if elapsed >= self.cooldown && !from_queue {
                    self.state = CircuitState::HalfOpen;
                    self.half_open_in_flight = 1;
                    self.half_open_successes = 0;
                    return true;
                }
                false
            }
            CircuitState::HalfOpen => {
                if from_queue || self.half_open_in_flight >= self.config.half_open_max_calls {
                    false
                } else {
                    self.half_open_in_flight += 1;
                    true
                }
            }
        }
    }

    /// Цепь считается доступной для выбора кандидатом, если она замкнута, полуоткрыта
    /// либо cooldown открытой цепи истёк и допускается half-open проба.
    fn is_available(&self, now: Instant) -> bool {
        match self.state {
            CircuitState::Closed | CircuitState::HalfOpen => true,
            CircuitState::Open => self
                .opened_at
                .is_some_and(|opened| now.duration_since(opened) >= self.cooldown),
        }
    }

    /// Возвращает `true`, если успешный пробник закрыл цепь.
    fn on_success(&mut self) -> bool {
        self.consecutive_failures = 0;
        if self.state == CircuitState::HalfOpen {
            self.half_open_successes = self.half_open_successes.saturating_add(1);
            if self.half_open_successes >= self.config.successes_to_close.max(1) {
                self.state = CircuitState::Closed;
                self.cooldown = Duration::ZERO;
                return true;
            }
        }
        false
    }

    fn on_transport_failure(&mut self, now: Instant) {
        match self.state {
            CircuitState::HalfOpen => {
                self.reopen(now);
            }
            CircuitState::Closed => {
                self.consecutive_failures = self.consecutive_failures.saturating_add(1);
                if self.consecutive_failures >= self.config.failure_threshold.max(1) {
                    self.cooldown = self.config.open_duration;
                    self.reopen(now);
                }
            }
            CircuitState::Open => {}
        }
    }

    fn reopen(&mut self, now: Instant) {
        if self.state == CircuitState::HalfOpen {
            self.cooldown = self
                .cooldown
                .max(self.config.open_duration)
                .saturating_mul(2)
                .min(self.config.max_open_duration);
        }
        self.state = CircuitState::Open;
        self.opened_at = Some(now);
        self.half_open_in_flight = 0;
        self.half_open_successes = 0;
    }

    fn on_probe_finished(&mut self) {
        if self.state == CircuitState::HalfOpen {
            self.half_open_in_flight = self.half_open_in_flight.saturating_sub(1);
        }
    }
}

struct NodeState {
    feedback: NodeFeedback,
    raw_weight: f64,
    applied_weight: f64,
    recovery_initial_ratio: f64,
    ewma_alpha: f64,
    circuit: CircuitBreaker,
}

impl NodeState {
    fn sync_circuit_flag(&mut self) {
        // Флаг означает активное исключение узла из трафика; после истечения cooldown узел
        // снова участвует в выборе кандидатов для half-open пробы.
        self.feedback.stats.circuit_open =
            self.circuit.state == CircuitState::Open && !self.circuit.is_available(Instant::now());
    }
}

/// Метрики одного узла для экспорта в Prometheus/OTLP.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct NodeMetricsSnapshot {
    /// Адрес origin.
    pub origin: String,
    /// Априорный вес из конфигурации.
    pub static_weight: u32,
    /// Сырое значение `effective_weight` без гистерезиса.
    pub raw_weight: f64,
    /// Применяемый вес после гистерезиса и anti-flapping.
    pub effective_weight: f64,
    /// Число решений маршрутизатора выбрать данный узел первым в кандидатной последовательности.
    pub selections_total: u64,
    /// Текущее число запросов в полёте.
    pub in_flight: u32,
    /// Лимит запросов в полёте.
    pub max_in_flight: u32,
    /// Текущая глубина ожидания в bounded-очереди узла.
    pub queue_depth: u32,
    /// Ёмкость очереди ожидания узла.
    pub queue_capacity: u32,
    /// Состояние circuit breaker.
    pub circuit_state: CircuitState,
    /// Число подряд идущих транспортных сбоев.
    pub consecutive_failures: u32,
    /// EWMA-статистика узла.
    pub stats: NodeStats,
}

/// Реплика пула с собственным семафором, очередью и адаптивной статистикой.
pub(crate) struct NodeRuntime {
    pub origin: String,
    pub static_weight: u32,
    pub egress: Arc<dyn DynEgress>,
    pub max_in_flight: usize,
    pub max_queued: usize,
    limiter: Arc<Semaphore>,
    queue_depth: AtomicU32,
    pub selections: AtomicU64,
    state: Mutex<NodeState>,
}

impl NodeRuntime {
    pub fn new(
        origin: String,
        static_weight: u32,
        max_in_flight: usize,
        max_queued: usize,
        egress: Arc<dyn DynEgress>,
        breaker: CircuitBreakerConfig,
    ) -> Self {
        let base = f64::from(static_weight);
        let feedback = NodeFeedback {
            origin: origin.clone(),
            static_weight,
            stats: NodeStats::default(),
        };
        Self {
            origin,
            static_weight,
            egress,
            max_in_flight,
            max_queued,
            limiter: Arc::new(Semaphore::new(max_in_flight)),
            queue_depth: AtomicU32::new(0),
            selections: AtomicU64::new(0),
            state: Mutex::new(NodeState {
                feedback,
                raw_weight: base,
                applied_weight: base,
                recovery_initial_ratio: 0.25,
                ewma_alpha: 0.2,
                circuit: CircuitBreaker::new(breaker),
            }),
        }
    }

    /// Мгновенная попытка получить слот без постановки в очередь.
    pub fn try_acquire(self: &Arc<Self>, now: Instant) -> Option<InFlightGuard> {
        let permit = self.limiter.clone().try_acquire_owned().ok()?;
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if !state.circuit.try_allow(now, false) {
            state.sync_circuit_flag();
            return None;
        }
        let was_probe = state.circuit.state == CircuitState::HalfOpen;
        state.feedback.stats.in_flight = state.feedback.stats.in_flight.saturating_add(1);
        state.sync_circuit_flag();
        drop(state);
        Some(InFlightGuard {
            node: Arc::clone(self),
            permit: Some(permit),
            was_probe,
            queue_delay: Duration::ZERO,
            service_start: now,
            completed: false,
        })
    }

    /// Постановка в bounded-очередь узла, если нет свободных слотов.
    pub async fn acquire_queued(
        self: &Arc<Self>,
        timeout: Duration,
        cancel: &CancellationToken,
    ) -> Option<InFlightGuard> {
        {
            let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
            if state.circuit.state != CircuitState::Closed
                || state.feedback.stats.queue_depth as usize >= self.max_queued
            {
                return None;
            }
            state.feedback.stats.queue_depth = state.feedback.stats.queue_depth.saturating_add(1);
            self.queue_depth.fetch_add(1, Ordering::Relaxed);
        }
        // RAII-резервация гарантирует декремент queue_depth даже при abort ожидающей задачи.
        let _reservation = QueueReservationGuard {
            node: Arc::clone(self),
        };
        let wait_start = Instant::now();
        let acquired = tokio::select! {
            _ = cancel.cancelled() => None,
            res = tokio::time::timeout(timeout, Arc::clone(&self.limiter).acquire_owned()) => {
                match res {
                    Ok(Ok(permit)) => Some((permit, wait_start.elapsed())),
                    _ => None,
                }
            }
        };
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        state.sync_circuit_flag();
        if let Some((permit, queue_delay)) = acquired {
            if state.circuit.state != CircuitState::Closed {
                return None;
            }
            state.feedback.stats.in_flight = state.feedback.stats.in_flight.saturating_add(1);
            drop(state);
            Some(InFlightGuard {
                node: Arc::clone(self),
                permit: Some(permit),
                was_probe: false,
                queue_delay,
                service_start: Instant::now(),
                completed: false,
            })
        } else {
            None
        }
    }

    /// Обновляет сырую и сглаженную веса узла с учётом медианы пула и гистерезиса.
    pub fn update_weights(
        &self,
        policy: &BalancePolicy,
        median_service_ns_per_mib: Option<f64>,
        hysteresis: &WeightHysteresis,
    ) {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        state.ewma_alpha = policy.ewma_alpha;
        state.sync_circuit_flag();
        let raw = state
            .feedback
            .effective_weight(policy, median_service_ns_per_mib);
        state.raw_weight = raw;
        // Пока cooldown не истёк, открытая цепь не получает трафик. После истечения cooldown
        // узел допускается к SWRR с пониженным весом, чтобы `try_acquire` мог выполнить пробу.
        if state.circuit.state == CircuitState::Open && !state.circuit.is_available(Instant::now())
        {
            state.applied_weight = 0.0;
            return;
        }
        state.recovery_initial_ratio = hysteresis.recovery_initial_ratio.clamp(0.05, 1.0);
        let current = state.applied_weight;
        if current <= 0.0 {
            state.applied_weight = raw * state.recovery_initial_ratio;
            return;
        }
        let rel_change = (raw - current).abs() / current.max(1e-9);
        if rel_change >= hysteresis.ratio {
            let max_up = current * (1.0 + hysteresis.max_step_ratio.max(0.0));
            let max_down = current * (1.0 - hysteresis.max_step_ratio.clamp(0.0, 1.0));
            state.applied_weight = raw.clamp(max_down, max_up);
        }
    }

    pub fn applied_weight(&self) -> f64 {
        self.state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .applied_weight
    }

    pub fn is_available(&self, now: Instant) -> bool {
        self.state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .circuit
            .is_available(now)
    }

    pub fn metrics(&self) -> NodeMetricsSnapshot {
        let state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        NodeMetricsSnapshot {
            origin: self.origin.clone(),
            static_weight: self.static_weight,
            raw_weight: state.raw_weight,
            effective_weight: state.applied_weight,
            selections_total: self.selections.load(Ordering::Relaxed),
            in_flight: state.feedback.stats.in_flight,
            max_in_flight: self.max_in_flight.min(u32::MAX as usize) as u32,
            queue_depth: self.queue_depth.load(Ordering::Relaxed),
            queue_capacity: self.max_queued.min(u32::MAX as usize) as u32,
            circuit_state: state.circuit.state,
            consecutive_failures: state.circuit.consecutive_failures,
            stats: state.feedback.stats.clone(),
        }
    }

    pub fn is_available_for_median(&self, now: Instant, min_samples: u32) -> Option<f64> {
        let state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if state.circuit.is_available(now) && state.feedback.stats.samples >= min_samples {
            let cost = state.feedback.stats.ewma_service_ns_per_mib;
            if cost.is_finite() && cost > 0.0 {
                return Some(cost);
            }
        }
        None
    }
}

/// RAII-пермит запроса: освобождает семафор и счётчики даже при отмене или панике.
pub(crate) struct InFlightGuard {
    node: Arc<NodeRuntime>,
    permit: Option<OwnedSemaphorePermit>,
    was_probe: bool,
    queue_delay: Duration,
    service_start: Instant,
    completed: bool,
}

impl InFlightGuard {
    pub fn node(&self) -> &Arc<NodeRuntime> {
        &self.node
    }

    /// Фиксирует итог запроса в EWMA-статистике и circuit breaker.
    pub fn complete(mut self, outcome: RequestOutcome, failure: Option<NodeFailureKind>) {
        let now = Instant::now();
        let mut state = self.node.state.lock().unwrap_or_else(|e| e.into_inner());
        let recovered = match outcome {
            RequestOutcome::Success { .. } => state.circuit.on_success(),
            RequestOutcome::Failure => {
                if failure == Some(NodeFailureKind::Transport) {
                    state.circuit.on_transport_failure(now);
                }
                false
            }
        };
        if recovered {
            // Плавный возврат восстановившегося узла: вес поднимется ступенями anti-flapping.
            let base = f64::from(self.node.static_weight);
            state.applied_weight = base.min(state.raw_weight) * state.recovery_initial_ratio;
        }
        let alpha = state.ewma_alpha;
        state.feedback.stats.record(outcome, alpha);
        state.sync_circuit_flag();
        drop(state);
        self.release();
    }

    fn release(&mut self) {
        if let Some(permit) = self.permit.take() {
            drop(permit);
        }
        let mut state = self.node.state.lock().unwrap_or_else(|e| e.into_inner());
        state.feedback.stats.in_flight = state.feedback.stats.in_flight.saturating_sub(1);
        if self.was_probe {
            state.circuit.on_probe_finished();
        }
        state.sync_circuit_flag();
        self.completed = true;
    }

    /// Задержка в очереди до начала обслуживания в наносекундах.
    pub fn queue_delay_ns(&self) -> u64 {
        self.queue_delay.as_nanos().min(u128::from(u64::MAX)) as u64
    }

    /// Время обслуживания запроса с момента получения слота в наносекундах.
    pub fn service_ns(&self) -> u64 {
        self.service_start
            .elapsed()
            .as_nanos()
            .min(u128::from(u64::MAX)) as u64
    }
}

impl Drop for InFlightGuard {
    fn drop(&mut self) {
        if !self.completed {
            self.release();
        }
    }
}

/// RAII-резервирование места в bounded-очереди узла: снимает счётчики при любом выходе из
/// `acquire_queued`, включая отмену/abort ожидающего future.
struct QueueReservationGuard {
    node: Arc<NodeRuntime>,
}

impl Drop for QueueReservationGuard {
    fn drop(&mut self) {
        let mut state = self.node.state.lock().unwrap_or_else(|e| e.into_inner());
        state.feedback.stats.queue_depth = state.feedback.stats.queue_depth.saturating_sub(1);
        self.node.queue_depth.fetch_sub(1, Ordering::Relaxed);
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicU64;

    use rouse_core::DeliveryAck;

    use super::*;
    use crate::egress::{Egress, EgressBatch, EgressError};

    struct StubEgress;

    impl Egress for StubEgress {
        async fn send(&self, batch: EgressBatch) -> Result<DeliveryAck, EgressError> {
            Ok(DeliveryAck::delivered(batch.metadata.batch_id, 1))
        }
    }

    #[tokio::test]
    async fn bounded_queue_rejects_excess_and_guard_releases_permit() {
        let node = Arc::new(NodeRuntime::new(
            "n1:8123".into(),
            10,
            1,
            1,
            Arc::new(StubEgress),
            CircuitBreakerConfig::default(),
        ));
        let cancel = CancellationToken::new();
        let now = Instant::now();
        let first = node.try_acquire(now).expect("первый слот свободен");
        assert_eq!(first.node().metrics().in_flight, 1);
        assert!(node.try_acquire(now).is_none(), "второй слот занят");

        let queued = Arc::new(AtomicU64::new(0));
        let q = Arc::clone(&queued);
        let n2 = Arc::clone(&node);
        let handle = tokio::spawn(async move {
            q.fetch_add(1, Ordering::Relaxed);
            n2.acquire_queued(Duration::from_millis(50), &cancel)
                .await
                .is_some()
        });
        tokio::task::yield_now().await;
        assert_eq!(node.metrics().queue_depth, 1);
        assert!(node.try_acquire(Instant::now()).is_none());
        drop(first);
        assert!(
            handle.await.unwrap(),
            "после освобождения пермита очередь проходит"
        );
        let m = node.metrics();
        assert_eq!(m.in_flight, 0);
        assert_eq!(m.queue_depth, 0);
    }

    #[tokio::test]
    async fn circuit_opens_after_threshold_and_recovers_via_half_open() {
        let cfg = CircuitBreakerConfig {
            failure_threshold: 2,
            open_duration: Duration::from_millis(20),
            max_open_duration: Duration::from_millis(80),
            half_open_max_calls: 1,
            successes_to_close: 1,
        };
        let node = Arc::new(NodeRuntime::new(
            "n1:8123".into(),
            10,
            2,
            1,
            Arc::new(StubEgress),
            cfg,
        ));
        for _ in 0..2 {
            let guard = node.try_acquire(Instant::now()).unwrap();
            guard.complete(RequestOutcome::Failure, Some(NodeFailureKind::Transport));
        }
        assert!(node.try_acquire(Instant::now()).is_none());
        assert_eq!(node.metrics().circuit_state, CircuitState::Open);
        tokio::time::sleep(Duration::from_millis(25)).await;
        let probe = node
            .try_acquire(Instant::now())
            .expect("после cooldown разрешена проба");
        assert_eq!(node.metrics().circuit_state, CircuitState::HalfOpen);
        assert!(node.try_acquire(Instant::now()).is_none());
        probe.complete(
            RequestOutcome::Success {
                service_ns: 1_000_000,
                bytes: 1024,
                queue_delay_ns: 0,
            },
            None,
        );
        assert_eq!(node.metrics().circuit_state, CircuitState::Closed);
    }

    #[tokio::test(start_paused = true)]
    async fn aborted_queued_futures_do_not_leak_queue_depth() {
        let node = Arc::new(NodeRuntime::new(
            "n1:8123".into(),
            10,
            1,
            4,
            Arc::new(StubEgress),
            CircuitBreakerConfig::default(),
        ));
        let held = node.try_acquire(Instant::now()).unwrap();
        let cancel = CancellationToken::new();
        let mut handles = Vec::new();
        for _ in 0..4 {
            let n = Arc::clone(&node);
            let c = cancel.clone();
            handles.push(tokio::spawn(async move {
                n.acquire_queued(Duration::from_secs(60), &c).await
            }));
        }
        tokio::task::yield_now().await;
        assert_eq!(node.metrics().queue_depth, 4);
        assert_eq!(node.metrics().stats.queue_depth, 4);

        // Имитируем shutdown/abort ожидающих задач до истечения таймаута.
        for h in &handles {
            h.abort();
        }
        for h in handles {
            assert!(matches!(h.await, Err(ref err) if err.is_cancelled()));
        }
        let m = node.metrics();
        assert_eq!(m.queue_depth, 0);
        assert_eq!(m.stats.queue_depth, 0);

        // После отмены узел снова принимает запросы и не считает фантомную очередь.
        drop(held);
        let guard = node.try_acquire(Instant::now()).expect("слот свободен");
        guard.complete(
            RequestOutcome::Success {
                service_ns: 1_000_000,
                bytes: 1024,
                queue_delay_ns: 0,
            },
            None,
        );
        assert_eq!(node.metrics().in_flight, 0);
        assert_eq!(node.metrics().queue_depth, 0);
    }
}
