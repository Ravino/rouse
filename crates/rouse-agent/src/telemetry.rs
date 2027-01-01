//! Экспорт метрик Prometheus text format без OTel SDK на общих примитивах `rouse-telemetry`.
//!
//! Все счётчики и гистограммы хранятся в lock-free атомиках, а дополнительные источники
//! (`ProcessCollector`, `WalMetrics`, процессный `KafkaMetrics`) рендерятся через `Registry`
//! без удержания блокировки реестра на время вывода. В качестве labels допускаются только
//! фиксированные низкокардинальные значения (`class`, `reason`, `source`, `le`); `agent_id`,
//! `batch_id`, `query_id`, topic/partition, peer id и хеши бандлов не экспортируются.

use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};
use std::time::Duration;

use rouse_codec::native_scan::NativeRejectReason;
use rouse_store::Checkpoint;
use rouse_telemetry::{
    Counter, Gauge, ProcessCollector, Registry, render_counter, render_counter_family,
    render_gauge_f64, render_gauge_family, render_gauge_u64, render_histogram_family,
};

pub use rouse_telemetry::{Histogram, MetricsCollector, PROMETHEUS_CONTENT_TYPE};

/// Фиксированные границы бакетов гистограммы времени попытки доставки (секунды).
pub const DELIVERY_ATTEMPT_BUCKETS: &[f64] = &[
    0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0,
];

/// Фиксированные границы бакетов гистограммы времени ACK ingress (секунды).
pub const INGRESS_ACK_BUCKETS: &[f64] = &[
    0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0,
];

/// Класс ошибки ClickHouse для `rouse_delivery_ch_errors_total`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ChErrorClass {
    /// Постоянная ошибка (4xx / исключение ClickHouse).
    Permanent,
    /// Временная сетевая ошибка или таймаут.
    Transient,
    /// Перегрузка назначения (429 / backpressure).
    Backpressure,
}

/// Причина терминального выброса пакета в «/dev/null» (`rouse_delivery_dropped_total`).
/// Лейбл строго ограничен шестью статическими значениями — без кодов CH и `batch_id`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ValueDropReason {
    /// Ошибка разбора значения / синтаксиса VALUES (коды CH 6 и 62).
    ParseValue,
    /// Ошибка разбора JSON или типа JSON-поля (коды CH 26 и 27).
    ParseJson,
    /// Обрезанный бинарный поток / чтение после EOF (коды CH 32 и 33).
    TruncatedBinary,
    /// `UNKNOWN_TABLE` (код CH 60) при включённом `drop_missing_table`.
    UnknownTable,
    /// `No such column` (код CH 16) при включённом `drop_missing_column`.
    UnknownColumn,
    /// Поток отсутствует в текущем живом конфиге маршрутов агента.
    RouteMissing,
}

impl ValueDropReason {
    /// Все допустимые значения label `reason`.
    pub const ALL: [Self; 6] = [
        Self::ParseValue,
        Self::ParseJson,
        Self::TruncatedBinary,
        Self::UnknownTable,
        Self::UnknownColumn,
        Self::RouteMissing,
    ];

    pub const fn index(self) -> usize {
        match self {
            Self::ParseValue => 0,
            Self::ParseJson => 1,
            Self::TruncatedBinary => 2,
            Self::UnknownTable => 3,
            Self::UnknownColumn => 4,
            Self::RouteMissing => 5,
        }
    }

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::ParseValue => "parse_value",
            Self::ParseJson => "parse_json",
            Self::TruncatedBinary => "truncated_binary",
            Self::UnknownTable => "unknown_table",
            Self::UnknownColumn => "unknown_column",
            Self::RouteMissing => "route_missing",
        }
    }

    /// Сопоставляет числовой код CH из ошибки разбора с bounded причиной.
    pub const fn from_ch_code(code: Option<u32>) -> Self {
        match code {
            Some(26 | 27) => Self::ParseJson,
            Some(32 | 33) => Self::TruncatedBinary,
            _ => Self::ParseValue,
        }
    }
}

/// Причина перехода на origin после неуспешного P2P fetch (`rouse_p2p_cache_misses_total`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum P2pMissReason {
    /// Нет доступных P2P-пиров.
    NoPeers,
    /// Истёк таймаут P2P fetch.
    Timeout,
    /// Сетевая или внутренняя ошибка P2P-транспорта.
    Transport,
    /// Несовпадение хеша или ошибка проверки целостности бандла.
    Integrity,
    /// Превышен допустимый размер бандла.
    Limit,
}

impl P2pMissReason {
    /// Все допустимые значения label `reason`.
    pub const ALL: [Self; 5] = [
        Self::NoPeers,
        Self::Timeout,
        Self::Transport,
        Self::Integrity,
        Self::Limit,
    ];

    /// Значение label `reason` в Prometheus.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::NoPeers => "no_peers",
            Self::Timeout => "timeout",
            Self::Transport => "transport",
            Self::Integrity => "integrity",
            Self::Limit => "limit",
        }
    }
}

/// Источник успешно проверенного бандла (`rouse_p2p_fetch_bytes_total`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum P2pFetchSource {
    /// Получен от P2P-пира без fallback.
    Peer,
    /// Получен от доверенного origin после P2P miss.
    Origin,
}

impl P2pFetchSource {
    /// Все допустимые значения label `source`.
    pub const ALL: [Self; 2] = [Self::Peer, Self::Origin];

    /// Значение label `source` в Prometheus.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Peer => "peer",
            Self::Origin => "origin",
        }
    }
}

struct TelemetryInner {
    ingress_accepted: Counter,
    ingress_deduplicated: Counter,
    ingress_rejected: Counter,
    ingress_backpressure: Counter,
    ingress_ack_duration: Histogram,

    delivery_delivered: Counter,
    delivery_decode_errors: Counter,
    delivery_dlq: Counter,
    delivery_retries: Counter,
    delivery_outbox_errors: Counter,
    delivery_ch_permanent: Counter,
    delivery_ch_transient: Counter,
    delivery_ch_backpressure: Counter,
    delivery_attempt_duration: Histogram,
    delivery_native_dropped: [Counter; 4],
    delivery_native_accepted: Counter,
    delivery_dropped: [Counter; 6],

    wal_pending_batches: Gauge,
    wal_pending_bytes: Gauge,
    wal_dlq_batches: Gauge,
    /// Возраст старейшей неподтверждённой записи в миллисекундах (`0`, если очередь пуста).
    wal_oldest_unacked_age_ms: AtomicI64,

    config_active_generation: Gauge,
    config_quarantine_active: Gauge,
    config_activation_errors: Counter,

    p2p_cache_hits: Counter,
    p2p_cache_misses: [Counter; 5],
    p2p_fetch_bytes: [Counter; 2],
    p2p_origin_fetch_errors: Counter,

    batching_flushes: [Counter; 5],
    batching_open_groups_disk: Gauge,
    batching_open_groups_memory: Gauge,
    batching_buffered_bytes_disk: Gauge,
    batching_buffered_bytes_memory: Gauge,

    registry: Registry,
}

impl Default for TelemetryInner {
    fn default() -> Self {
        Self {
            ingress_accepted: Counter::new(),
            ingress_deduplicated: Counter::new(),
            ingress_rejected: Counter::new(),
            ingress_backpressure: Counter::new(),
            ingress_ack_duration: Histogram::new(INGRESS_ACK_BUCKETS),
            delivery_delivered: Counter::new(),
            delivery_decode_errors: Counter::new(),
            delivery_dlq: Counter::new(),
            delivery_retries: Counter::new(),
            delivery_outbox_errors: Counter::new(),
            delivery_ch_permanent: Counter::new(),
            delivery_ch_transient: Counter::new(),
            delivery_ch_backpressure: Counter::new(),
            delivery_attempt_duration: Histogram::new(DELIVERY_ATTEMPT_BUCKETS),
            delivery_native_dropped: std::array::from_fn(|_| Counter::new()),
            delivery_native_accepted: Counter::new(),
            delivery_dropped: std::array::from_fn(|_| Counter::new()),
            wal_pending_batches: Gauge::new(),
            wal_pending_bytes: Gauge::new(),
            wal_dlq_batches: Gauge::new(),
            wal_oldest_unacked_age_ms: AtomicI64::new(0),
            config_active_generation: Gauge::new(),
            config_quarantine_active: Gauge::new(),
            config_activation_errors: Counter::new(),
            p2p_cache_hits: Counter::new(),
            p2p_cache_misses: std::array::from_fn(|_| Counter::new()),
            p2p_fetch_bytes: std::array::from_fn(|_| Counter::new()),
            p2p_origin_fetch_errors: Counter::new(),
            batching_flushes: std::array::from_fn(|_| Counter::new()),
            batching_open_groups_disk: Gauge::new(),
            batching_open_groups_memory: Gauge::new(),
            batching_buffered_bytes_disk: Gauge::new(),
            batching_buffered_bytes_memory: Gauge::new(),
            registry: Registry::new(),
        }
    }
}

/// Клонированный хэндл реестра метрик агента (разделяется между ingress, delivery и control).
#[derive(Clone)]
pub struct Telemetry {
    inner: Arc<TelemetryInner>,
}

impl Default for Telemetry {
    fn default() -> Self {
        Self::new()
    }
}

impl std::fmt::Debug for Telemetry {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Telemetry").finish_non_exhaustive()
    }
}

impl Telemetry {
    /// Создаёт новый реестр метрик агента и регистрирует `ProcessCollector` ровно один раз.
    pub fn new() -> Self {
        let inner = TelemetryInner::default();
        inner
            .registry
            .register_collector(Arc::new(ProcessCollector::new()));
        Self {
            inner: Arc::new(inner),
        }
    }

    /// Регистрирует дополнительный источник метрик.
    ///
    /// Вызывающий код (composition root) обязан регистрировать каждый процессный коллектор
    /// (`WalMetrics`, `KafkaMetrics`) один раз, чтобы не создавать повторяющиеся samples.
    pub fn register_collector(&self, collector: Arc<dyn MetricsCollector>) {
        self.inner.registry.register_collector(collector);
    }

    /// Увеличивает счётчик успешно принятых батчей.
    pub fn inc_ingress_accepted(&self) {
        self.inner.ingress_accepted.inc();
    }

    /// Увеличивает счётчик дедуплицированных батчей.
    pub fn inc_ingress_deduplicated(&self) {
        self.inner.ingress_deduplicated.inc();
    }

    /// Увеличивает счётчик отклонённых батчей на ingress.
    pub fn inc_ingress_rejected(&self) {
        self.inner.ingress_rejected.inc();
    }

    /// Увеличивает счётчик backpressure на ingress.
    pub fn inc_ingress_backpressure(&self) {
        self.inner.ingress_backpressure.inc();
    }

    /// Записывает время от приёма батча до durable ACK (или дедупликации).
    pub fn observe_ingress_ack(&self, duration: Duration) {
        self.inner.ingress_ack_duration.observe(duration);
    }

    /// Увеличивает счётчик успешно доставленных батчей.
    pub fn inc_delivery_delivered(&self) {
        self.inc_delivery_delivered_by(1);
    }

    /// Увеличивает счётчик успешно доставленных батчей на `count` (пакетное подтверждение).
    pub fn inc_delivery_delivered_by(&self, count: u64) {
        self.inner.delivery_delivered.add(count);
    }

    /// Увеличивает счётчик отброшенных post-WAL фильтром Native пакетов по bounded `reason`.
    pub fn inc_delivery_native_dropped(&self, reason: NativeRejectReason) {
        self.inner.delivery_native_dropped[reason.index()].inc();
    }

    /// Увеличивает счётчик Native пакетов, прошедших post-WAL фильтр в склейку/доставку.
    pub fn inc_delivery_native_accepted(&self) {
        self.inner.delivery_native_accepted.inc();
    }

    /// Увеличивает счётчик выброшенных пакетов на `count` (кадров, только после успешного ack Outbox).
    pub fn inc_delivery_dropped_by(&self, reason: ValueDropReason, count: u64) {
        self.inner.delivery_dropped[reason.index()].add(count);
    }

    /// Текущее значение счётчика выброшенных пакетов для заданного `reason`.
    pub fn delivery_dropped(&self, reason: ValueDropReason) -> u64 {
        self.inner.delivery_dropped[reason.index()].get()
    }

    /// Учитывает флаш группы из буфера coalescer'а по индексу причины (`0..5`).
    pub(crate) fn inc_batching_flush(&self, reason_idx: usize) {
        if let Some(counter) = self.inner.batching_flushes.get(reason_idx) {
            counter.inc();
        }
    }

    /// Обновляет gauges открытых групп и байт буфера для конкретного стора цикла доставки.
    pub(crate) fn set_batching_gauges(
        &self,
        storage: rouse_core::StorageBackend,
        open_groups: usize,
        buffered_bytes: u64,
    ) {
        let groups = u64::try_from(open_groups).unwrap_or(u64::MAX);
        match storage {
            rouse_core::StorageBackend::Disk => {
                self.inner.batching_open_groups_disk.set(groups);
                self.inner.batching_buffered_bytes_disk.set(buffered_bytes);
            }
            rouse_core::StorageBackend::Memory => {
                self.inner.batching_open_groups_memory.set(groups);
                self.inner
                    .batching_buffered_bytes_memory
                    .set(buffered_bytes);
            }
        }
    }

    /// Увеличивает счётчик ошибок декодирования/кодирования при доставке.
    pub fn inc_delivery_decode_error(&self) {
        self.inner.delivery_decode_errors.inc();
    }

    /// Увеличивает счётчик батчей, переведённых в DLQ.
    pub fn inc_delivery_dlq(&self) {
        self.inner.delivery_dlq.inc();
    }

    /// Увеличивает счётчик повторных попыток доставки.
    pub fn inc_delivery_retry(&self) {
        self.inner.delivery_retries.inc();
    }

    /// Увеличивает счётчик ошибок записи чекпоинта Outbox.
    pub fn inc_delivery_outbox_error(&self) {
        self.inner.delivery_outbox_errors.inc();
    }

    /// Записывает ошибку ClickHouse по классу (`permanent`/`transient`/`backpressure`).
    pub fn inc_delivery_ch_error(&self, class: ChErrorClass) {
        let counter = match class {
            ChErrorClass::Permanent => &self.inner.delivery_ch_permanent,
            ChErrorClass::Transient => &self.inner.delivery_ch_transient,
            ChErrorClass::Backpressure => &self.inner.delivery_ch_backpressure,
        };
        counter.inc();
    }

    /// Записывает длительность одной попытки отправки батча в ClickHouse/Edge.
    pub fn observe_delivery_attempt(&self, duration: Duration) {
        self.inner.delivery_attempt_duration.observe(duration);
    }

    /// Обновляет gauges Outbox/WAL (включая durable DLQ) из актуального чекпоинта.
    pub fn update_wal_checkpoint(&self, checkpoint: &Checkpoint, now_unix_ms: u64) {
        self.inner.wal_pending_batches.set(checkpoint.pending_count);
        self.inner.wal_pending_bytes.set(checkpoint.pending_bytes);
        self.inner.wal_dlq_batches.set(checkpoint.dlq_count);
        let age_ms = checkpoint.oldest_unacked_unix_ms.map_or(0i64, |oldest| {
            now_unix_ms.saturating_sub(oldest).min(i64::MAX as u64) as i64
        });
        self.inner
            .wal_oldest_unacked_age_ms
            .store(age_ms, Ordering::Relaxed);
    }

    /// Устанавливает поколение текущего активного снапшота конфигурации.
    pub fn set_config_active_generation(&self, generation: u64) {
        self.inner.config_active_generation.set(generation);
    }

    /// Устанавливает признак активного карантина локального конфига (`1` — карантин/fallback, `0` — валидный файл применён).
    pub fn set_config_quarantine(&self, active: bool) {
        self.inner.config_quarantine_active.set(u64::from(active));
    }

    /// Текущее значение gauge карантина конфигурации (`0` или `1`).
    pub fn config_quarantine_active(&self) -> u64 {
        self.inner.config_quarantine_active.get()
    }

    /// Увеличивает счётчик ошибок активации конфигурации.
    pub fn inc_config_activation_error(&self) {
        self.inner.config_activation_errors.inc();
    }

    /// Текущее значение счётчика ошибок активации конфигурации.
    pub fn config_activation_errors(&self) -> u64 {
        self.inner.config_activation_errors.get()
    }

    /// Текущее активное поколение конфигурации в метриках.
    pub fn config_active_generation(&self) -> u64 {
        self.inner.config_active_generation.get()
    }

    /// Число ошибок декодирования доставки.
    pub fn delivery_decode_errors(&self) -> u64 {
        self.inner.delivery_decode_errors.get()
    }

    /// Число записей в DLQ по метрикам доставки.
    pub fn delivery_dlq(&self) -> u64 {
        self.inner.delivery_dlq.get()
    }

    /// Число доставленных батчей по метрикам.
    pub fn delivery_delivered(&self) -> u64 {
        self.inner.delivery_delivered.get()
    }

    /// Число повторов по метрикам.
    pub fn delivery_retries(&self) -> u64 {
        self.inner.delivery_retries.get()
    }

    /// Учитывает полный бандл, полученный от P2P-пира после проверки целостности.
    pub fn record_p2p_peer_hit(&self, bytes: u64) {
        self.inner.p2p_cache_hits.inc();
        self.inner.p2p_fetch_bytes[P2pFetchSource::Peer as usize].add(bytes);
    }

    /// Учитывает один переход на origin после неуспешного P2P fetch.
    pub fn inc_p2p_cache_miss(&self, reason: P2pMissReason) {
        self.inner.p2p_cache_misses[reason as usize].inc();
    }

    /// Учитывает байты успешно проверенного бандла, полученного от доверенного origin.
    pub fn add_p2p_origin_bytes(&self, bytes: u64) {
        self.inner.p2p_fetch_bytes[P2pFetchSource::Origin as usize].add(bytes);
    }

    /// Учитывает ошибку доверенного origin после неуспешного P2P fetch.
    pub fn inc_p2p_origin_fetch_error(&self) {
        self.inner.p2p_origin_fetch_errors.inc();
    }

    /// Рендерит метрики в Prometheus text exposition format.
    pub fn render_prometheus(&self) -> String {
        let inner = &self.inner;
        let mut out = String::with_capacity(6144);

        render_counter(
            &mut out,
            "rouse_ingress_accepted_total",
            "Total number of accepted ingress batches",
            &[],
            inner.ingress_accepted.get(),
        );
        render_counter(
            &mut out,
            "rouse_ingress_deduplicated_total",
            "Total number of deduplicated ingress batches",
            &[],
            inner.ingress_deduplicated.get(),
        );
        render_counter(
            &mut out,
            "rouse_ingress_rejected_total",
            "Total number of rejected ingress batches",
            &[],
            inner.ingress_rejected.get(),
        );
        render_counter(
            &mut out,
            "rouse_ingress_backpressure_total",
            "Total number of ingress backpressure rejections",
            &[],
            inner.ingress_backpressure.get(),
        );
        render_histogram_family(
            &mut out,
            "rouse_ingress_ack_duration_seconds",
            "Duration from ingress batch receipt to durable WAL acknowledgement",
            &[(&[], &inner.ingress_ack_duration)],
        );

        render_counter(
            &mut out,
            "rouse_delivery_delivered_total",
            "Total number of batches successfully delivered",
            &[],
            inner.delivery_delivered.get(),
        );
        render_counter(
            &mut out,
            "rouse_delivery_decode_errors_total",
            "Total number of batch decode or ClickHouse encode errors during delivery",
            &[],
            inner.delivery_decode_errors.get(),
        );
        render_counter(
            &mut out,
            "rouse_delivery_dlq_total",
            "Total number of batches moved to the dead-letter queue",
            &[],
            inner.delivery_dlq.get(),
        );
        render_counter(
            &mut out,
            "rouse_delivery_retries_total",
            "Total number of delivery retry attempts",
            &[],
            inner.delivery_retries.get(),
        );
        render_counter(
            &mut out,
            "rouse_delivery_outbox_errors_total",
            "Total number of Outbox checkpoint update errors during delivery",
            &[],
            inner.delivery_outbox_errors.get(),
        );

        let permanent_labels = [("class", "permanent")];
        let transient_labels = [("class", "transient")];
        let backpressure_labels = [("class", "backpressure")];
        render_counter_family(
            &mut out,
            "rouse_delivery_ch_errors_total",
            "Total number of ClickHouse delivery errors by class",
            &[
                (&permanent_labels, inner.delivery_ch_permanent.get()),
                (&transient_labels, inner.delivery_ch_transient.get()),
                (&backpressure_labels, inner.delivery_ch_backpressure.get()),
            ],
        );
        render_histogram_family(
            &mut out,
            "rouse_delivery_attempt_duration_seconds",
            "Duration of a single ClickHouse or Edge delivery attempt",
            &[(&[], &inner.delivery_attempt_duration)],
        );
        let native_drop_samples: Vec<_> = NativeRejectReason::ALL
            .iter()
            .map(|reason| {
                (
                    [("reason", reason.as_str())],
                    inner.delivery_native_dropped[reason.index()].get(),
                )
            })
            .collect();
        let native_drop_refs: Vec<_> = native_drop_samples
            .iter()
            .map(|(labels, value)| (labels.as_slice(), *value))
            .collect();
        render_counter_family(
            &mut out,
            "rouse_delivery_native_dropped_total",
            "Total number of post-WAL Native packets dropped by layout filter without CH/DLQ send, by bounded reason",
            &native_drop_refs,
        );
        render_counter(
            &mut out,
            "rouse_delivery_native_accepted_total",
            "Total number of post-WAL Native packets that passed layout filter into coalesce or direct delivery",
            &[],
            inner.delivery_native_accepted.get(),
        );
        let value_drop_samples: Vec<_> = ValueDropReason::ALL
            .iter()
            .map(|reason| {
                (
                    [("reason", reason.as_str())],
                    inner.delivery_dropped[reason.index()].get(),
                )
            })
            .collect();
        let value_drop_refs: Vec<_> = value_drop_samples
            .iter()
            .map(|(labels, value)| (labels.as_slice(), *value))
            .collect();
        render_counter_family(
            &mut out,
            "rouse_delivery_dropped_total",
            "Total number of packets dropped to /dev/null after outbox ack, by bounded reason",
            &value_drop_refs,
        );

        render_gauge_u64(
            &mut out,
            "rouse_wal_pending_batches",
            "Number of unacknowledged batches currently retained in the WAL",
            &[],
            inner.wal_pending_batches.get(),
        );
        render_gauge_u64(
            &mut out,
            "rouse_wal_pending_bytes",
            "Bytes retained by unacknowledged and gap-blocked WAL entries",
            &[],
            inner.wal_pending_bytes.get(),
        );
        render_gauge_f64(
            &mut out,
            "rouse_wal_oldest_unacked_age_seconds",
            "Age in seconds of the oldest unacknowledged WAL batch (0 when empty)",
            &[],
            inner.wal_oldest_unacked_age_ms.load(Ordering::Relaxed) as f64 / 1000.0,
        );
        render_gauge_u64(
            &mut out,
            "rouse_wal_dlq_batches",
            "Текущее число батчей в durable DLQ по контрольной точке WAL",
            &[],
            inner.wal_dlq_batches.get(),
        );

        render_gauge_u64(
            &mut out,
            "rouse_config_active_generation",
            "Generation of the currently active runtime configuration snapshot",
            &[],
            inner.config_active_generation.get(),
        );
        render_gauge_u64(
            &mut out,
            "rouse_config_quarantine_active",
            "Активен ли карантин локального конфига или аварийный снимок (1 — да, 0 — применён валидный файл)",
            &[],
            inner.config_quarantine_active.get(),
        );
        render_counter(
            &mut out,
            "rouse_config_activation_errors_total",
            "Total number of failed configuration activation attempts",
            &[],
            inner.config_activation_errors.get(),
        );

        render_counter(
            &mut out,
            "rouse_p2p_cache_hits_total",
            "Число полных бандлов, успешно полученных от P2P peer без origin fallback",
            &[],
            inner.p2p_cache_hits.get(),
        );
        let miss_samples: Vec<_> = P2pMissReason::ALL
            .iter()
            .enumerate()
            .map(|(idx, reason)| {
                (
                    [("reason", reason.as_str())],
                    inner.p2p_cache_misses[idx].get(),
                )
            })
            .collect();
        let miss_refs: Vec<_> = miss_samples
            .iter()
            .map(|(labels, value)| (labels.as_slice(), *value))
            .collect();
        render_counter_family(
            &mut out,
            "rouse_p2p_cache_misses_total",
            "Число переходов на origin после неуспешного P2P fetch",
            &miss_refs,
        );
        let bytes_samples: Vec<_> = P2pFetchSource::ALL
            .iter()
            .enumerate()
            .map(|(idx, source)| {
                (
                    [("source", source.as_str())],
                    inner.p2p_fetch_bytes[idx].get(),
                )
            })
            .collect();
        let bytes_refs: Vec<_> = bytes_samples
            .iter()
            .map(|(labels, value)| (labels.as_slice(), *value))
            .collect();
        render_counter_family(
            &mut out,
            "rouse_p2p_fetch_bytes_total",
            "Число байт успешно проверенных бандлов по источнику получения",
            &bytes_refs,
        );
        render_counter(
            &mut out,
            "rouse_p2p_origin_fetch_errors_total",
            "Число ошибок доверенного origin после неуспешного P2P fetch",
            &[],
            inner.p2p_origin_fetch_errors.get(),
        );

        const FLUSH_REASONS: [&str; 5] = ["rows", "bytes", "deadline", "pressure", "shutdown"];
        let flush_samples: Vec<_> = FLUSH_REASONS
            .iter()
            .enumerate()
            .map(|(idx, reason)| ([("reason", *reason)], inner.batching_flushes[idx].get()))
            .collect();
        let flush_refs: Vec<_> = flush_samples
            .iter()
            .map(|(labels, value)| (labels.as_slice(), *value))
            .collect();
        render_counter_family(
            &mut out,
            "rouse_batching_flushes_total",
            "Total number of batch groups flushed from the post-WAL coalescer by trigger reason",
            &flush_refs,
        );
        render_gauge_family(
            &mut out,
            "rouse_batching_open_groups",
            "Current number of open groups in the post-WAL coalescer by storage",
            &[
                (
                    &[("storage", "disk")],
                    inner.batching_open_groups_disk.get(),
                ),
                (
                    &[("storage", "memory")],
                    inner.batching_open_groups_memory.get(),
                ),
            ],
        );
        render_gauge_family(
            &mut out,
            "rouse_batching_buffered_bytes",
            "Current sum of input payload bytes in open coalescer groups by storage",
            &[
                (
                    &[("storage", "disk")],
                    inner.batching_buffered_bytes_disk.get(),
                ),
                (
                    &[("storage", "memory")],
                    inner.batching_buffered_bytes_memory.get(),
                ),
            ],
        );

        inner.registry.render_collectors(&mut out);
        out
    }
}

#[cfg(feature = "schemas")]
#[allow(dead_code)] // render/ALL используются коллектором Kafka или задачей A.
mod sr_metrics {
    use std::time::Duration;

    use rouse_telemetry::{
        Counter, Gauge, Histogram, render_counter, render_counter_family, render_gauge_family,
        render_histogram_family,
    };

    /// Границы бакетов длительности HTTP-запросов к Schema Registry (секунды).
    pub const SCHEMA_REGISTRY_DURATION_BUCKETS: &[f64] = &[
        0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0,
    ];

    /// Операция Schema Registry для метрик.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub enum SchemaRegistryOperation {
        /// `GET /schemas/ids/{id}`.
        SchemaById,
        /// `GET /subjects/{subject}/versions/{version}`.
        SubjectVersion,
    }

    impl SchemaRegistryOperation {
        pub(crate) const ALL: [Self; 2] = [Self::SchemaById, Self::SubjectVersion];

        pub(crate) const fn as_str(self) -> &'static str {
            match self {
                Self::SchemaById => "schema_by_id",
                Self::SubjectVersion => "subject_version",
            }
        }
    }

    /// Результат HTTP-попытки запроса к Schema Registry.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub enum SchemaRegistryResult {
        /// Успешный ответ.
        Success,
        /// HTTP 404 / код `40401..=40403`.
        NotFound,
        /// Таймаут или HTTP 408.
        Timeout,
        /// Сетевая/транспортная ошибка или обрыв тела.
        Transport,
        /// HTTP 429.
        Http429,
        /// HTTP 5xx.
        Http5xx,
        /// HTTP 401/403.
        Unauthorized,
        /// Прочий 4xx, невалидный JSON или превышение лимита ответа.
        InvalidResponse,
    }

    impl SchemaRegistryResult {
        pub(crate) const ALL: [Self; 8] = [
            Self::Success,
            Self::NotFound,
            Self::Timeout,
            Self::Transport,
            Self::Http429,
            Self::Http5xx,
            Self::Unauthorized,
            Self::InvalidResponse,
        ];

        pub(crate) const fn as_str(self) -> &'static str {
            match self {
                Self::Success => "success",
                Self::NotFound => "not_found",
                Self::Timeout => "timeout",
                Self::Transport => "transport",
                Self::Http429 => "http_429",
                Self::Http5xx => "http_5xx",
                Self::Unauthorized => "unauthorized",
                Self::InvalidResponse => "invalid_response",
            }
        }
    }

    /// Уровень кэша Schema Registry для метрик.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub enum SchemaRegistryCache {
        /// Raw LRU по `SchemaId`.
        SchemaId,
        /// Raw LRU по `(subject, version)`.
        SubjectVersion,
        /// Скомпилированные remote-декодеры движка.
        Decoder,
    }

    impl SchemaRegistryCache {
        pub(crate) const ALL: [Self; 3] = [Self::SchemaId, Self::SubjectVersion, Self::Decoder];

        pub(crate) const fn as_str(self) -> &'static str {
            match self {
                Self::SchemaId => "schema_id",
                Self::SubjectVersion => "subject_version",
                Self::Decoder => "decoder",
            }
        }
    }

    /// Причина ошибки разбора Confluent framing для метрик.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub enum WireDecodeErrorReason {
        /// Записи не хватило на заголовок.
        ShortHeader,
        /// Нулевой первый байт ожидался, но получен иной.
        BadMagic,
        /// Нулевой ID схемы.
        InvalidSchemaId,
        /// Некорректные индексы Protobuf.
        InvalidMessageIndexes,
        /// Лишние байты после одиночного сообщения.
        TrailingBytes,
    }

    impl WireDecodeErrorReason {
        pub(crate) const ALL: [Self; 5] = [
            Self::ShortHeader,
            Self::BadMagic,
            Self::InvalidSchemaId,
            Self::InvalidMessageIndexes,
            Self::TrailingBytes,
        ];

        pub(crate) const fn as_str(self) -> &'static str {
            match self {
                Self::ShortHeader => "short_header",
                Self::BadMagic => "bad_magic",
                Self::InvalidSchemaId => "invalid_schema_id",
                Self::InvalidMessageIndexes => "invalid_message_indexes",
                Self::TrailingBytes => "trailing_bytes",
            }
        }
    }

    /// Разделяемые lock-free метрики всех клиентов Schema Registry процесса.
    #[derive(Debug)]
    pub struct SchemaRegistryStats {
        requests_total: [[Counter; 8]; 2],
        durations: Box<[[Histogram; 8]; 2]>,
        cache_hits_total: [Counter; 3],
        cache_misses_total: [Counter; 3],
        cache_entries: [Gauge; 3],
        cache_evictions_total: [Counter; 3],
        unknown_schema_total: Counter,
        wire_decode_errors_total: [Counter; 5],
    }

    impl Default for SchemaRegistryStats {
        fn default() -> Self {
            Self::new()
        }
    }

    impl SchemaRegistryStats {
        /// Создаёт набор метрик Schema Registry.
        pub fn new() -> Self {
            Self {
                requests_total: std::array::from_fn(|_| std::array::from_fn(|_| Counter::new())),
                durations: Box::new(std::array::from_fn(|_| {
                    std::array::from_fn(|_| Histogram::new(SCHEMA_REGISTRY_DURATION_BUCKETS))
                })),
                cache_hits_total: std::array::from_fn(|_| Counter::new()),
                cache_misses_total: std::array::from_fn(|_| Counter::new()),
                cache_entries: std::array::from_fn(|_| Gauge::new()),
                cache_evictions_total: std::array::from_fn(|_| Counter::new()),
                unknown_schema_total: Counter::new(),
                wire_decode_errors_total: std::array::from_fn(|_| Counter::new()),
            }
        }

        /// Учитывает фактическую HTTP-попытку (включая ретраи).
        pub fn record_http_attempt(
            &self,
            operation: SchemaRegistryOperation,
            result: SchemaRegistryResult,
            duration: Duration,
        ) {
            let op = operation as usize;
            let res = result as usize;
            self.requests_total[op][res].inc();
            self.durations[op][res].observe(duration);
        }

        /// Учитывает попадание в кэш указанного уровня.
        pub fn record_cache_hit(&self, cache: SchemaRegistryCache) {
            self.cache_hits_total[cache as usize].inc();
        }

        /// Учитывает промах кэша указанного уровня.
        pub fn record_cache_miss(&self, cache: SchemaRegistryCache) {
            self.cache_misses_total[cache as usize].inc();
        }

        /// Обновляет текущее число записей в кэше.
        pub fn set_cache_entries(&self, cache: SchemaRegistryCache, entries: u64) {
            self.cache_entries[cache as usize].set(entries);
        }

        /// Учитывает вытесненные записи кэша.
        pub fn record_cache_evictions(&self, cache: SchemaRegistryCache, count: u64) {
            self.cache_evictions_total[cache as usize].add(count);
        }

        /// Учитывает poison-запись из-за неизвестной/отсутствующей схемы (404).
        pub fn record_unknown_schema(&self) {
            self.unknown_schema_total.inc();
        }

        /// Учитывает ошибку разбора Confluent framing.
        pub fn record_wire_decode_error(&self, reason: WireDecodeErrorReason) {
            self.wire_decode_errors_total[reason as usize].inc();
        }

        /// Число HTTP-попыток по паре `(operation, result)`.
        pub fn http_attempts(
            &self,
            operation: SchemaRegistryOperation,
            result: SchemaRegistryResult,
        ) -> u64 {
            self.requests_total[operation as usize][result as usize].get()
        }

        pub(super) fn render(&self, out: &mut String) {
            let mut request_samples = Vec::with_capacity(16);
            let mut duration_samples = Vec::with_capacity(16);
            for operation in SchemaRegistryOperation::ALL {
                for result in SchemaRegistryResult::ALL {
                    let labels = [
                        ("operation", operation.as_str()),
                        ("result", result.as_str()),
                    ];
                    request_samples.push((
                        labels,
                        self.requests_total[operation as usize][result as usize].get(),
                    ));
                    duration_samples
                        .push((labels, &self.durations[operation as usize][result as usize]));
                }
            }
            let request_refs: Vec<(&[(&str, &str)], u64)> = request_samples
                .iter()
                .map(|(labels, value)| (labels.as_slice(), *value))
                .collect();
            render_counter_family(
                out,
                "rouse_kafka_schema_registry_requests_total",
                "Число фактических HTTP-попыток запросов к Schema Registry",
                &request_refs,
            );
            let duration_refs: Vec<(&[(&str, &str)], &Histogram)> = duration_samples
                .iter()
                .map(|(labels, hist)| (labels.as_slice(), *hist))
                .collect();
            render_histogram_family(
                out,
                "rouse_kafka_schema_registry_request_duration_seconds",
                "Длительность HTTP-попыток запросов к Schema Registry",
                &duration_refs,
            );

            let mut hit_samples = Vec::with_capacity(3);
            let mut miss_samples = Vec::with_capacity(3);
            let mut entry_samples = Vec::with_capacity(3);
            let mut eviction_samples = Vec::with_capacity(3);
            for cache in SchemaRegistryCache::ALL {
                let idx = cache as usize;
                let labels = [("cache", cache.as_str())];
                hit_samples.push((labels, self.cache_hits_total[idx].get()));
                miss_samples.push((labels, self.cache_misses_total[idx].get()));
                entry_samples.push((labels, self.cache_entries[idx].get()));
                eviction_samples.push((labels, self.cache_evictions_total[idx].get()));
            }
            render_counter_family(
                out,
                "rouse_kafka_schema_registry_cache_hits_total",
                "Число попаданий в кэши Schema Registry",
                &to_refs(&hit_samples),
            );
            render_counter_family(
                out,
                "rouse_kafka_schema_registry_cache_misses_total",
                "Число промахов кэшей Schema Registry",
                &to_refs(&miss_samples),
            );
            render_gauge_family(
                out,
                "rouse_kafka_schema_registry_cache_entries",
                "Текущее число записей в кэшах Schema Registry",
                &to_refs(&entry_samples),
            );
            render_counter_family(
                out,
                "rouse_kafka_schema_registry_cache_evictions_total",
                "Число вытесненных записей из кэшей Schema Registry",
                &to_refs(&eviction_samples),
            );
            render_counter(
                out,
                "rouse_kafka_schema_registry_unknown_schema_total",
                "Число poison-записей Kafka из-за неизвестной схемы Schema Registry",
                &[],
                self.unknown_schema_total.get(),
            );
            let mut wire_samples = Vec::with_capacity(5);
            for reason in WireDecodeErrorReason::ALL {
                let labels = [("reason", reason.as_str())];
                wire_samples.push((labels, self.wire_decode_errors_total[reason as usize].get()));
            }
            render_counter_family(
                out,
                "rouse_kafka_schema_registry_wire_decode_errors_total",
                "Число ошибок разбора Confluent wire framing в Kafka",
                &to_refs(&wire_samples),
            );
        }
    }

    fn to_refs<'a>(
        samples: &'a [([(&'static str, &'static str); 1], u64)],
    ) -> Vec<(&'a [(&'static str, &'static str)], u64)> {
        samples.iter().map(|(l, v)| (l.as_slice(), *v)).collect()
    }
}

#[cfg(feature = "kafka")]
mod kafka {
    use std::collections::HashMap;
    use std::sync::atomic::{AtomicI64, AtomicU64, AtomicUsize, Ordering};
    use std::sync::{Arc, PoisonError, RwLock};
    use std::time::{Duration, Instant};

    use rdkafka::statistics::Statistics;
    use rouse_telemetry::{
        Counter, MetricsCollector, render_counter, render_gauge_f64, render_gauge_u64,
    };

    use super::sr_metrics::SchemaRegistryStats;

    #[cfg(all(feature = "arrow", feature = "schemas"))]
    use crate::KafkaPullStats;

    /// Внутренний ключ источника Kafka. Никогда не экспортируется в Prometheus labels.
    pub(crate) type SourceKey = usize;

    /// Последний снимок consumer lag источника по данным librdkafka.
    #[derive(Debug, Clone, Copy)]
    pub(crate) struct LagSnapshot {
        pub sum_records: u64,
        pub max_records: u64,
        pub unknown_partitions: u64,
        pub updated_at: Instant,
    }

    /// Разделяемые метрики одного Kafka-источника.
    ///
    /// In-flight и paused обновляются атомиками из `LagTracker`/actor без блокировок на запись.
    /// Брокерный lag обновляется из callback `ClientContext::stats_raw` раз в секунду.
    #[derive(Debug)]
    pub struct KafkaSourceSlot {
        created_at: Instant,
        in_flight_records: AtomicI64,
        in_flight_bytes: AtomicI64,
        assigned_partitions: AtomicU64,
        paused: AtomicU64,
        lag: RwLock<Option<LagSnapshot>>,
    }

    impl Default for KafkaSourceSlot {
        fn default() -> Self {
            Self {
                created_at: Instant::now(),
                in_flight_records: AtomicI64::new(0),
                in_flight_bytes: AtomicI64::new(0),
                assigned_partitions: AtomicU64::new(0),
                paused: AtomicU64::new(0),
                lag: RwLock::new(None),
            }
        }
    }

    impl KafkaSourceSlot {
        /// Добавляет дельту неподтверждённых записей и их payload-байт.
        pub(crate) fn add_in_flight(&self, records_delta: i64, bytes_delta: i64) {
            self.in_flight_records
                .fetch_add(records_delta, Ordering::Relaxed);
            self.in_flight_bytes
                .fetch_add(bytes_delta, Ordering::Relaxed);
        }

        /// Устанавливает число активно назначенных партиций источника.
        pub(crate) fn set_assigned_partitions(&self, count: u64) {
            self.assigned_partitions.store(count, Ordering::Relaxed);
        }

        /// Устанавливает признак паузы источника по локальному lag backpressure.
        pub(crate) fn set_paused(&self, paused: bool) {
            self.paused.store(u64::from(paused), Ordering::Relaxed);
        }

        /// Разбирает отчёт librdkafka: учитывает партиции `desired=true` и `unknown=false`.
        /// Числовой неотрицательный `consumer_lag` попадает в сумму/максимум независимо от
        /// `fetch_state` (неактивная/`paused` партиция с известным бэклогом не даёт иллюзию
        /// `lag=0` и НЕ увеличивает счётчик неизвестного лага). Отрицательный `consumer_lag`
        /// по-прежнему идёт только в `unknown_partitions`, сохраняя прежний контракт метрики.
        pub(crate) fn record_statistics(&self, stats: &Statistics) {
            let mut sum_records = 0u64;
            let mut max_records = 0u64;
            let mut unknown_partitions = 0u64;
            for topic in stats.topics.values() {
                for partition in topic.partitions.values() {
                    if !partition.desired || partition.unknown {
                        continue;
                    }
                    if partition.consumer_lag >= 0 {
                        let lag = partition.consumer_lag as u64;
                        sum_records = sum_records.saturating_add(lag);
                        max_records = max_records.max(lag);
                    } else {
                        unknown_partitions = unknown_partitions.saturating_add(1);
                    }
                }
            }
            let snapshot = LagSnapshot {
                sum_records,
                max_records,
                unknown_partitions,
                updated_at: Instant::now(),
            };
            *self.lag.write().unwrap_or_else(PoisonError::into_inner) = Some(snapshot);
        }

        fn lag_snapshot(&self) -> Option<LagSnapshot> {
            *self.lag.read().unwrap_or_else(PoisonError::into_inner)
        }
    }

    /// Зарегистрированный источник Kafka. При `Drop` последнего хэндла удаляет вклад источника.
    #[derive(Debug, Clone)]
    pub(crate) struct SourceHandle(Arc<SourceRegistration>);

    impl SourceHandle {
        /// Возвращает атомарные счётчики источника.
        pub(crate) fn slot(&self) -> &Arc<KafkaSourceSlot> {
            &self.0.slot
        }

        /// Возвращает процессный коллектор метрик Kafka.
        pub(crate) fn metrics(&self) -> &Arc<KafkaMetrics> {
            &self.0.metrics
        }
    }

    #[derive(Debug)]
    struct SourceRegistration {
        key: SourceKey,
        slot: Arc<KafkaSourceSlot>,
        metrics: Arc<KafkaMetrics>,
    }

    impl Drop for SourceRegistration {
        fn drop(&mut self) {
            self.metrics
                .inner
                .sources
                .write()
                .unwrap_or_else(PoisonError::into_inner)
                .remove(&self.key);
        }
    }

    #[derive(Debug, Default)]
    struct KafkaMetricsInner {
        sources: RwLock<HashMap<SourceKey, Arc<KafkaSourceSlot>>>,
        next_source_key: AtomicUsize,
        statistics_success: Counter,
        statistics_decode_error: Counter,
        schema_registry: RwLock<Option<Arc<SchemaRegistryStats>>>,
    }

    /// Процессный коллектор метрик всех Kafka pull-источников и движков.
    ///
    /// Регистрируется в `Telemetry` один раз. Агрегирует общий `KafkaPullStats`, локальные
    /// in-flight gauges и последние снимки брокерного lag без topic/partition labels.
    ///
    /// Брокерный `consumer_lag` librdkafka равен `hi_offset - committed_offset`, поэтому
    /// отложенный ручной commit offset увеличивает наблюдаемое значение lag. До первого
    /// успешного отчёта статистики gauges суммы и максимума lag не экспортируются.
    #[derive(Debug)]
    pub struct KafkaMetrics {
        inner: Arc<KafkaMetricsInner>,
        #[cfg(all(feature = "arrow", feature = "schemas"))]
        pull_stats: Arc<KafkaPullStats>,
    }

    impl KafkaMetrics {
        /// Создаёт процессный коллектор поверх общего набора счётчиков pull-движков.
        #[cfg(all(feature = "arrow", feature = "schemas"))]
        pub fn new(pull_stats: Arc<KafkaPullStats>) -> Self {
            Self {
                inner: Arc::new(KafkaMetricsInner::default()),
                pull_stats,
            }
        }

        /// Возвращает общий набор счётчиков pull-движков.
        #[cfg(all(feature = "arrow", feature = "schemas"))]
        pub fn pull_stats(&self) -> Arc<KafkaPullStats> {
            Arc::clone(&self.pull_stats)
        }

        /// Регистрирует новый источник Kafka и возвращает хэндл его удаления при остановке.
        pub(crate) fn register_source(self: &Arc<Self>) -> SourceHandle {
            let key = self.inner.next_source_key.fetch_add(1, Ordering::Relaxed);
            let slot = Arc::new(KafkaSourceSlot::default());
            self.inner
                .sources
                .write()
                .unwrap_or_else(PoisonError::into_inner)
                .insert(key, Arc::clone(&slot));
            SourceHandle(Arc::new(SourceRegistration {
                key,
                slot,
                metrics: Arc::clone(self),
            }))
        }

        /// Учитывает успешно разобранный отчёт статистики librdkafka.
        pub(crate) fn record_statistics(&self, slot: &KafkaSourceSlot, stats: &Statistics) {
            self.inner.statistics_success.inc();
            slot.record_statistics(stats);
        }

        /// Учитывает ошибку разбора JSON-статистики librdkafka.
        pub(crate) fn record_statistics_decode_error(&self) {
            self.inner.statistics_decode_error.inc();
        }

        /// Возвращает суммарное число разобранных отчётов по результату (`success`/`decode_error`).
        pub fn statistics_reports(&self, success: bool) -> u64 {
            if success {
                self.inner.statistics_success.get()
            } else {
                self.inner.statistics_decode_error.get()
            }
        }

        /// Возвращает общий набор метрик Schema Registry, создавая его при первом обращении.
        pub fn enable_schema_registry(&self) -> Arc<SchemaRegistryStats> {
            let mut guard = self
                .inner
                .schema_registry
                .write()
                .unwrap_or_else(PoisonError::into_inner);
            guard
                .get_or_insert_with(|| Arc::new(SchemaRegistryStats::new()))
                .clone()
        }

        /// Возвращает набор метрик Schema Registry, если он был инициализирован.
        pub fn schema_registry_stats(&self) -> Option<Arc<SchemaRegistryStats>> {
            self.inner
                .schema_registry
                .read()
                .unwrap_or_else(PoisonError::into_inner)
                .clone()
        }
    }

    impl MetricsCollector for KafkaMetrics {
        fn collect(&self, out: &mut String) {
            #[cfg(all(feature = "arrow", feature = "schemas"))]
            {
                let stats = &self.pull_stats;
                render_counter(
                    out,
                    "rouse_kafka_records_total",
                    "Число обработанных записей Kafka во всех pull-источниках",
                    &[],
                    stats.records_total(),
                );
                render_counter(
                    out,
                    "rouse_kafka_batches_total",
                    "Число микробатчей Kafka, записанных в WAL",
                    &[],
                    stats.batches_total(),
                );
                render_counter(
                    out,
                    "rouse_kafka_deduplicated_records_total",
                    "Число записей Kafka, пропущенных благодаря durable offsets",
                    &[],
                    stats.deduplicated_records_total(),
                );
                render_counter(
                    out,
                    "rouse_kafka_poison_dlq_total",
                    "Число poison-записей Kafka, перемещённых в ingest DLQ",
                    &[],
                    stats.poison_dlq_total(),
                );
                render_counter(
                    out,
                    "rouse_kafka_backpressure_total",
                    "Число срабатываний backpressure при записи Kafka batch в WAL",
                    &[],
                    stats.backpressure_total(),
                );
                render_counter(
                    out,
                    "rouse_kafka_stale_generation_total",
                    "Число отклонённых fencing-проверкой операций commit Kafka",
                    &[],
                    stats.stale_generation_total(),
                );
                render_counter(
                    out,
                    "rouse_kafka_schema_reloads_total",
                    "Число горячих пересборок реестра декодеров Kafka",
                    &[],
                    stats.schema_reloads_total(),
                );
            }

            let sources = self
                .inner
                .sources
                .read()
                .unwrap_or_else(PoisonError::into_inner);
            let mut in_flight_records = 0i64;
            let mut in_flight_bytes = 0i64;
            let mut assigned_partitions = 0u64;
            let mut paused_sources = 0u64;
            let mut lag_sum = 0u64;
            let mut lag_max = 0u64;
            let mut lag_unknown = 0u64;
            let mut max_age = Duration::ZERO;
            let mut has_snapshot = false;
            for slot in sources.values() {
                in_flight_records = in_flight_records
                    .saturating_add(slot.in_flight_records.load(Ordering::Relaxed).max(0));
                in_flight_bytes = in_flight_bytes
                    .saturating_add(slot.in_flight_bytes.load(Ordering::Relaxed).max(0));
                let assigned = slot.assigned_partitions.load(Ordering::Relaxed);
                assigned_partitions = assigned_partitions.saturating_add(assigned);
                paused_sources =
                    paused_sources.saturating_add(slot.paused.load(Ordering::Relaxed).min(1));
                match slot.lag_snapshot() {
                    Some(snapshot) => {
                        has_snapshot = true;
                        lag_sum = lag_sum.saturating_add(snapshot.sum_records);
                        lag_max = lag_max.max(snapshot.max_records);
                        lag_unknown = lag_unknown.saturating_add(snapshot.unknown_partitions);
                        max_age = max_age.max(snapshot.updated_at.elapsed());
                    }
                    None => {
                        lag_unknown = lag_unknown.saturating_add(assigned);
                        max_age = max_age.max(slot.created_at.elapsed());
                    }
                }
            }

            render_gauge_u64(
                out,
                "rouse_kafka_in_flight_records",
                "Суммарное число прочитанных, но ещё не подтверждённых записей Kafka",
                &[],
                u64::try_from(in_flight_records).unwrap_or(0),
            );
            render_gauge_u64(
                out,
                "rouse_kafka_in_flight_bytes",
                "Суммарный размер payload неподтверждённых записей Kafka",
                &[],
                u64::try_from(in_flight_bytes).unwrap_or(0),
            );
            render_gauge_u64(
                out,
                "rouse_kafka_paused_sources",
                "Число Kafka-источников, приостановленных по локальному lag backpressure",
                &[],
                paused_sources,
            );
            render_gauge_u64(
                out,
                "rouse_kafka_assigned_partitions",
                "Суммарное число назначенных партиций всех Kafka consumers",
                &[],
                assigned_partitions,
            );
            if has_snapshot {
                render_gauge_u64(
                    out,
                    "rouse_kafka_consumer_lag_records",
                    "Сумма известного consumer lag по назначенным партициям Kafka (включая неактивные/paused)",
                    &[],
                    lag_sum,
                );
                render_gauge_u64(
                    out,
                    "rouse_kafka_consumer_lag_max_records",
                    "Максимальный известный consumer lag среди назначенных партиций Kafka",
                    &[],
                    lag_max,
                );
            }
            render_gauge_u64(
                out,
                "rouse_kafka_consumer_lag_unknown_partitions",
                "Число назначенных партиций с неизвестным consumer lag",
                &[],
                lag_unknown,
            );
            if has_snapshot {
                render_gauge_f64(
                    out,
                    "rouse_kafka_statistics_age_seconds",
                    "Максимальный возраст последней успешной статистики librdkafka по источникам",
                    &[],
                    max_age.as_secs_f64(),
                );
            }

            let success_labels = [("result", "success")];
            let decode_error_labels = [("result", "decode_error")];
            rouse_telemetry::render_counter_family(
                out,
                "rouse_kafka_statistics_total",
                "Число отчётов статистики librdkafka по результату разбора",
                &[
                    (&success_labels, self.inner.statistics_success.get()),
                    (
                        &decode_error_labels,
                        self.inner.statistics_decode_error.get(),
                    ),
                ],
            );

            if let Some(registry) = self.schema_registry_stats() {
                registry.render(out);
            }
        }
    }
}

#[cfg(feature = "kafka")]
pub use kafka::KafkaMetrics;
#[cfg(feature = "kafka")]
pub(crate) use kafka::{KafkaSourceSlot, SourceHandle};
#[cfg(feature = "schemas")]
pub use sr_metrics::{
    SCHEMA_REGISTRY_DURATION_BUCKETS, SchemaRegistryCache, SchemaRegistryOperation,
    SchemaRegistryResult, SchemaRegistryStats, WireDecodeErrorReason,
};

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn value_drop_reason_route_missing_is_sixth_bounded_label() {
        assert_eq!(ValueDropReason::ALL.len(), 6);
        assert_eq!(ValueDropReason::RouteMissing.index(), 5);
        assert_eq!(ValueDropReason::RouteMissing.as_str(), "route_missing");
        for (expected_idx, reason) in ValueDropReason::ALL.iter().enumerate() {
            assert_eq!(
                reason.index(),
                expected_idx,
                "индекс reason должен совпадать с позицией"
            );
        }
        for (i, a) in ValueDropReason::ALL.iter().enumerate() {
            for b in &ValueDropReason::ALL[i + 1..] {
                assert_ne!(a.as_str(), b.as_str(), "имена reason уникальны");
            }
        }
        let telemetry = Telemetry::new();
        telemetry.inc_delivery_dropped_by(ValueDropReason::RouteMissing, 3);
        assert_eq!(telemetry.delivery_dropped(ValueDropReason::RouteMissing), 3);
        let out = telemetry.render_prometheus();
        assert!(
            out.contains("rouse_delivery_dropped_total{reason=\"route_missing\"} 3"),
            "метрика route_missing должна рендериться с шестью reason: {out}"
        );
        for reason in ValueDropReason::ALL {
            let needle = format!(
                "rouse_delivery_dropped_total{{reason=\"{}\"}}",
                reason.as_str()
            );
            assert_eq!(
                out.lines().filter(|l| l.starts_with(&needle)).count(),
                1,
                "ровно одна серия метрики для {needle}"
            );
        }
    }

    #[test]
    fn histogram_renders_cumulative_buckets_and_plus_inf() {
        let hist = Histogram::new(&[0.001, 0.01, 0.1]);
        hist.observe(Duration::from_micros(500));
        hist.observe(Duration::from_millis(5));
        hist.observe(Duration::from_millis(50));
        hist.observe(Duration::from_secs(1));
        let mut out = String::new();
        render_histogram_family(&mut out, "test_duration_seconds", "test", &[(&[], &hist)]);
        assert!(out.contains("test_duration_seconds_bucket{le=\"0.001\"} 1\n"));
        assert!(out.contains("test_duration_seconds_bucket{le=\"0.01\"} 2\n"));
        assert!(out.contains("test_duration_seconds_bucket{le=\"0.1\"} 3\n"));
        assert!(out.contains("test_duration_seconds_bucket{le=\"+Inf\"} 4\n"));
        assert!(out.contains("test_duration_seconds_count 4\n"));
        let sum_line = out
            .lines()
            .find(|line| line.starts_with("test_duration_seconds_sum "))
            .expect("строка sum");
        let sum: f64 = sum_line.rsplit(' ').next().unwrap().parse().unwrap();
        assert!((sum - 1.0555).abs() < 1e-9);
    }

    #[test]
    fn config_quarantine_gauge_renders_single_value_without_labels() {
        let telemetry = Telemetry::new();
        let initial = telemetry.render_prometheus();
        assert!(initial.contains("# TYPE rouse_config_quarantine_active gauge"));
        assert_eq!(
            initial
                .lines()
                .filter(|l| l.starts_with("rouse_config_quarantine_active"))
                .filter(|l| !l.starts_with('#'))
                .collect::<Vec<_>>(),
            vec!["rouse_config_quarantine_active 0"]
        );

        telemetry.set_config_quarantine(true);
        let active = telemetry.render_prometheus();
        assert_eq!(telemetry.config_quarantine_active(), 1);
        assert_eq!(
            active
                .lines()
                .filter(|l| !l.starts_with('#') && l.starts_with("rouse_config_quarantine_active"))
                .collect::<Vec<_>>(),
            vec!["rouse_config_quarantine_active 1"]
        );

        telemetry.set_config_quarantine(true);
        telemetry.set_config_quarantine(false);
        let cleared = telemetry.render_prometheus();
        assert_eq!(telemetry.config_quarantine_active(), 0);
        assert_eq!(
            cleared
                .lines()
                .filter(|l| !l.starts_with('#') && l.starts_with("rouse_config_quarantine_active"))
                .collect::<Vec<_>>(),
            vec!["rouse_config_quarantine_active 0"]
        );
    }

    #[test]
    fn telemetry_renders_required_metrics_without_high_cardinality_labels() {
        let telemetry = Telemetry::new();
        telemetry.inc_delivery_decode_error();
        telemetry.inc_delivery_dlq();
        telemetry.inc_delivery_retry();
        telemetry.inc_delivery_ch_error(ChErrorClass::Permanent);
        telemetry.inc_delivery_ch_error(ChErrorClass::Transient);
        telemetry.inc_delivery_ch_error(ChErrorClass::Backpressure);
        telemetry.inc_delivery_ch_error(ChErrorClass::Backpressure);
        telemetry.observe_delivery_attempt(Duration::from_millis(12));
        telemetry.observe_ingress_ack(Duration::from_millis(2));
        telemetry.update_wal_checkpoint(
            &Checkpoint {
                last_sequence: 5,
                contiguous_sequence: 2,
                pending_count: 3,
                dlq_count: 1,
                pending_bytes: 4096,
                oldest_unacked_unix_ms: Some(1_800_000_000_000),
            },
            1_800_000_004_500,
        );
        telemetry.set_config_active_generation(7);
        telemetry.inc_config_activation_error();

        let text = telemetry.render_prometheus();
        for expected in [
            "rouse_delivery_decode_errors_total 1",
            "rouse_delivery_dlq_total 1",
            "rouse_delivery_retries_total 1",
            "rouse_delivery_ch_errors_total{class=\"permanent\"} 1",
            "rouse_delivery_ch_errors_total{class=\"transient\"} 1",
            "rouse_delivery_ch_errors_total{class=\"backpressure\"} 2",
            "rouse_delivery_attempt_duration_seconds_bucket{le=\"0.025\"} 1",
            "rouse_delivery_attempt_duration_seconds_bucket{le=\"0.01\"} 0",
            "rouse_ingress_ack_duration_seconds_bucket{le=\"0.0025\"} 1",
            "rouse_wal_pending_batches 3",
            "rouse_wal_pending_bytes 4096",
            "rouse_wal_oldest_unacked_age_seconds 4.5",
            "rouse_wal_dlq_batches 1",
            "rouse_config_active_generation 7",
            "rouse_config_activation_errors_total 1",
            "process_uptime_seconds ",
        ] {
            assert!(
                text.contains(expected),
                "нет метрики {expected:?} в:\n{text}"
            );
        }
        assert_eq!(
            text.lines()
                .filter(|line| line.starts_with("process_uptime_seconds "))
                .count(),
            1
        );
        for forbidden in ["agent_id", "batch_id", "query_id", "bundle_hash"] {
            assert!(!text.contains(forbidden), "запрещённый label {forbidden}");
        }
    }

    #[cfg(feature = "kafka")]
    #[test]
    fn schema_registry_cache_entries_gauge_renders_single_help_header() {
        use crate::KafkaPullStats;

        let metrics = KafkaMetrics::new(Arc::new(KafkaPullStats::default()));
        let stats = metrics.enable_schema_registry();
        stats.record_cache_miss(SchemaRegistryCache::Decoder);
        stats.record_cache_hit(SchemaRegistryCache::Decoder);
        let mut out = String::new();
        metrics.collect(&mut out);
        assert_eq!(
            out.matches("# HELP rouse_kafka_schema_registry_cache_entries ")
                .count(),
            1,
            "{out}"
        );
        assert_eq!(
            out.matches("# TYPE rouse_kafka_schema_registry_cache_entries gauge\n")
                .count(),
            1,
            "{out}"
        );
        for cache in ["schema_id", "subject_version", "decoder"] {
            assert!(out.contains(&format!(
                "rouse_kafka_schema_registry_cache_entries{{cache=\"{cache}\"}} "
            )));
        }
    }

    #[cfg(all(feature = "kafka", feature = "arrow", feature = "schemas"))]
    #[test]
    fn kafka_metrics_aggregate_lag_and_remove_revoked_sources() {
        use rdkafka::statistics::{Partition, Statistics, Topic};

        use crate::KafkaPullStats;

        let metrics = Arc::new(KafkaMetrics::new(Arc::new(KafkaPullStats::default())));
        let first = metrics.register_source();
        first.slot().set_assigned_partitions(2);
        first.slot().add_in_flight(5, 512);
        first.slot().set_paused(true);

        let mut out = String::new();
        metrics.collect(&mut out);
        assert!(!out.contains("rouse_kafka_consumer_lag_records "), "{out}");
        assert!(
            !out.contains("rouse_kafka_consumer_lag_max_records "),
            "{out}"
        );
        assert!(out.contains("rouse_kafka_consumer_lag_unknown_partitions 2\n"));
        assert!(out.contains("rouse_kafka_in_flight_records 5\n"));
        assert!(out.contains("rouse_kafka_paused_sources 1\n"));

        let partition = |id, desired, unknown, state: &str, lag| Partition {
            partition: id,
            desired,
            unknown,
            fetch_state: state.to_owned(),
            consumer_lag: lag,
            ..Partition::default()
        };
        let mut stats = Statistics::default();
        stats.topics.insert(
            "db.t".to_owned(),
            Topic {
                topic: "db.t".to_owned(),
                partitions: [
                    (0, partition(0, true, false, "active", 7)),
                    (1, partition(1, true, false, "active", -1)),
                    (2, partition(2, false, false, "active", 999)),
                    (3, partition(3, true, true, "none", 42)),
                ]
                .into_iter()
                .collect(),
                ..Topic::default()
            },
        );
        metrics.record_statistics(first.slot(), &stats);
        first.slot().set_paused(false);
        first.slot().add_in_flight(-5, -512);
        first.slot().set_assigned_partitions(1);

        let second = metrics.register_source();
        second.slot().set_assigned_partitions(3);

        out.clear();
        metrics.collect(&mut out);
        assert!(
            out.contains("rouse_kafka_consumer_lag_records 7\n"),
            "{out}"
        );
        assert!(
            out.contains("rouse_kafka_consumer_lag_max_records 7\n"),
            "{out}"
        );
        assert!(
            out.contains("rouse_kafka_consumer_lag_unknown_partitions 4\n"),
            "{out}"
        );
        assert!(out.contains("rouse_kafka_assigned_partitions 4\n"), "{out}");
        assert!(out.contains("rouse_kafka_paused_sources 0\n"), "{out}");
        assert!(
            out.contains("rouse_kafka_statistics_total{result=\"success\"} 1\n"),
            "{out}"
        );

        drop(second);
        out.clear();
        metrics.collect(&mut out);
        assert!(out.contains("rouse_kafka_assigned_partitions 1\n"), "{out}");
        assert!(
            out.contains("rouse_kafka_consumer_lag_unknown_partitions 1\n"),
            "{out}"
        );
        drop(first);
        out.clear();
        metrics.collect(&mut out);
        assert!(!out.contains("rouse_kafka_consumer_lag_records "), "{out}");
        assert!(out.contains("rouse_kafka_in_flight_records 0\n"), "{out}");
    }

    #[cfg(all(feature = "kafka", feature = "arrow", feature = "schemas"))]
    #[test]
    fn kafka_metrics_exposes_lag_and_unknown_for_paused_partitions() {
        use rdkafka::statistics::{Partition, Statistics, Topic};

        use crate::KafkaPullStats;

        let metrics = Arc::new(KafkaMetrics::new(Arc::new(KafkaPullStats::default())));
        let handle = metrics.register_source();
        handle.slot().set_assigned_partitions(3);

        let partition = |id, state: &str, lag| Partition {
            partition: id,
            desired: true,
            unknown: false,
            fetch_state: state.to_owned(),
            consumer_lag: lag,
            ..Partition::default()
        };
        // Сначала только paused-партиция с известным положительным lag: лаг виден в
        // lag_records, но счётчик неизвестного лага остаётся 0 (контракт неизменен).
        let mut single_paused = Statistics::default();
        single_paused.topics.insert(
            "events".to_owned(),
            Topic {
                topic: "events".to_owned(),
                partitions: [(0, partition(0, "paused", 40))].into_iter().collect(),
                ..Topic::default()
            },
        );
        metrics.record_statistics(handle.slot(), &single_paused);
        let mut out = String::new();
        metrics.collect(&mut out);
        assert!(
            out.contains("rouse_kafka_consumer_lag_records 40\n"),
            "{out}"
        );
        assert!(
            out.contains("rouse_kafka_consumer_lag_unknown_partitions 0\n"),
            "paused с известным lag не должен увеличивать unknown_partitions:\n{out}"
        );

        let mut stats = Statistics::default();
        stats.topics.insert(
            "events".to_owned(),
            Topic {
                topic: "events".to_owned(),
                partitions: [
                    (0, partition(0, "paused", 40)),
                    (1, partition(1, "paused", -1)),
                    (2, partition(2, "active", 5)),
                ]
                .into_iter()
                .collect(),
                ..Topic::default()
            },
        );
        metrics.record_statistics(handle.slot(), &stats);

        out.clear();
        metrics.collect(&mut out);
        // Активная партиция (5) + приостановленная с известным lag (40): сумма 45, max 40.
        assert!(
            out.contains("rouse_kafka_consumer_lag_records 45\n"),
            "{out}"
        );
        assert!(
            out.contains("rouse_kafka_consumer_lag_max_records 40\n"),
            "{out}"
        );
        // Только партиция с consumer_lag < 0 увеличивает unknown_partitions.
        assert!(
            out.contains("rouse_kafka_consumer_lag_unknown_partitions 1\n"),
            "{out}"
        );
    }
}
