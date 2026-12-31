//! Фасад метрик Rouse Edge и экспорт Prometheus / VictoriaMetrics text format 0.0.4.
//!
//! На горячем пути используются только атомарные операции `Ordering::Relaxed`. Все значения
//! labels — исчерпывающие enum'ы фиксированной мощности; идентификаторы запросов, батчей,
//! URL и тексты ошибок в метрики не попадают. Активные соединения и стримы учитываются
//! через RAII-гварды, поэтому отмена future, TLS-ошибка и shutdown не завышают gauges.

use std::fmt::Write as _;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use rouse_telemetry::{
    Counter, Histogram, MetricsCollector, ProcessCollector, Registry, render_counter,
    render_counter_family, render_histogram_family,
};

/// Content-Type Prometheus text exposition format 0.0.4.
pub const PROMETHEUS_CONTENT_TYPE: &str = rouse_telemetry::PROMETHEUS_CONTENT_TYPE;

/// Границы бакетов длительности HTTP proxy и первой обработки RouseStream batch (секунды).
pub const REQUEST_DURATION_BUCKETS: &[f64] = &[
    0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0,
    60.0, 120.0, 300.0,
];

const TRANSPORTS: [Transport; 3] = [Transport::Http, Transport::Grpc, Transport::Meow];
const DIRECTIONS: [Direction; 2] = [Direction::Rx, Direction::Tx];
const BACKPRESSURE_REASONS: [BackpressureReason; 4] = [
    BackpressureReason::ConnectionLimit,
    BackpressureReason::AdmissionTimeout,
    BackpressureReason::BufferBytes,
    BackpressureReason::Credits,
];
const UPSTREAM_OPERATIONS: [UpstreamOperation; 3] = [
    UpstreamOperation::Proxy,
    UpstreamOperation::Insert,
    UpstreamOperation::KillQuery,
];
const UPSTREAM_ERROR_CLASSES: [UpstreamErrorClass; 4] = [
    UpstreamErrorClass::Timeout,
    UpstreamErrorClass::Transport,
    UpstreamErrorClass::Http4xx,
    UpstreamErrorClass::Http5xx,
];

/// Транспорт Edge с фиксированными значениями label `transport`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Transport {
    /// HTTP/1.1 и HTTP/2 reverse-proxy.
    Http,
    /// Bidirectional `RouseStream` поверх gRPC/HTTP2.
    Grpc,
    /// Постоянный бинарный `tcp-meow`.
    Meow,
}

impl Transport {
    pub(crate) const fn as_str(self) -> &'static str {
        match self {
            Self::Http => "http",
            Self::Grpc => "grpc",
            Self::Meow => "meow",
        }
    }

    const fn index(self) -> usize {
        match self {
            Self::Http => 0,
            Self::Grpc => 1,
            Self::Meow => 2,
        }
    }
}

/// Транспорт соединения для `rouse_edge_connections` (gRPC делит HTTP-сокеты).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConnectionTransport {
    /// Соединение на общем HTTP/gRPC listener.
    Http,
    /// Соединение на listener `tcp-meow`.
    Meow,
}

impl ConnectionTransport {
    const fn as_str(self) -> &'static str {
        match self {
            Self::Http => "http",
            Self::Meow => "meow",
        }
    }
}

/// Транспорт сессии для `rouse_edge_streams`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StreamTransport {
    /// Сессия gRPC bidi-стрима.
    Grpc,
    /// Сессия поверх TCP-соединения Meow.
    Meow,
}

impl StreamTransport {
    const fn as_str(self) -> &'static str {
        match self {
            Self::Grpc => "grpc",
            Self::Meow => "meow",
        }
    }

    /// Возвращает `None` для HTTP (у HTTP нет RouseStream-сессий).
    pub const fn from_transport(transport: Transport) -> Option<Self> {
        match transport {
            Transport::Grpc => Some(Self::Grpc),
            Transport::Meow => Some(Self::Meow),
            Transport::Http => None,
        }
    }
}

impl From<ConnectionTransport> for Transport {
    fn from(transport: ConnectionTransport) -> Self {
        match transport {
            ConnectionTransport::Http => Self::Http,
            ConnectionTransport::Meow => Self::Meow,
        }
    }
}

impl From<StreamTransport> for Transport {
    fn from(transport: StreamTransport) -> Self {
        match transport {
            StreamTransport::Grpc => Self::Grpc,
            StreamTransport::Meow => Self::Meow,
        }
    }
}

/// Направление передачи для `rouse_edge_bytes_total` и `rouse_edge_messages_total`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Direction {
    /// От клиента к Edge.
    Rx,
    /// От Edge к клиенту.
    Tx,
}

impl Direction {
    const fn as_str(self) -> &'static str {
        match self {
            Self::Rx => "rx",
            Self::Tx => "tx",
        }
    }

    const fn index(self) -> usize {
        match self {
            Self::Rx => 0,
            Self::Tx => 1,
        }
    }
}

/// Причина фактического отказа по лимитам для `rouse_edge_backpressure_total`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BackpressureReason {
    /// Исчерпан лимит одновременных соединений.
    ConnectionLimit,
    /// Истёк таймаут ожидания слота admission.
    AdmissionTimeout,
    /// Исчерпан общий байтовый бюджет буферов.
    BufferBytes,
    /// Выдан `CreditExhausted` по окну неподтверждённых батчей.
    Credits,
}

impl BackpressureReason {
    const fn as_str(self) -> &'static str {
        match self {
            Self::ConnectionLimit => "connection_limit",
            Self::AdmissionTimeout => "admission_timeout",
            Self::BufferBytes => "buffer_bytes",
            Self::Credits => "credits",
        }
    }
}

/// Операция обращения к ClickHouse для `rouse_edge_upstream_errors_total`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UpstreamOperation {
    /// Прямое HTTP-проксирование запроса.
    Proxy,
    /// Выполнение SQL-запроса батча RouseStream (label `insert` сохранён для совместимости метрик).
    Insert,
    /// Выполнение `KILL QUERY ... ASYNC`.
    KillQuery,
}

impl UpstreamOperation {
    const fn as_str(self) -> &'static str {
        match self {
            Self::Proxy => "proxy",
            Self::Insert => "insert",
            Self::KillQuery => "kill_query",
        }
    }
}

/// Класс ошибки обращения к ClickHouse для `rouse_edge_upstream_errors_total`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UpstreamErrorClass {
    /// Таймаут клиента ClickHouse.
    Timeout,
    /// Сетевая ошибка или обрыв соединения.
    Transport,
    /// Клиентский HTTP-статус (4xx) от ClickHouse.
    Http4xx,
    /// Серверный HTTP-статус (5xx) от ClickHouse.
    Http5xx,
}

impl UpstreamErrorClass {
    pub(crate) const fn as_str(self) -> &'static str {
        match self {
            Self::Timeout => "timeout",
            Self::Transport => "transport",
            Self::Http4xx => "http_4xx",
            Self::Http5xx => "http_5xx",
        }
    }

    /// Классифицирует ошибку HTTP-клиента `reqwest`.
    pub fn from_reqwest(err: &reqwest::Error) -> Self {
        if err.is_timeout() {
            Self::Timeout
        } else {
            Self::Transport
        }
    }

    /// Классифицирует неуспешный HTTP-статус ответа ClickHouse (`None` для 1xx–3xx).
    pub fn from_http_status(status: u16) -> Option<Self> {
        match status {
            400..=499 => Some(Self::Http4xx),
            500..=599 => Some(Self::Http5xx),
            _ => None,
        }
    }
}

/// Вид измеряемой операции для `rouse_edge_request_duration_seconds`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DurationOperation {
    /// Полная длительность HTTP proxy-запроса, включая потоковое тело ответа.
    Proxy,
    /// Длительность первой обработки уникального RouseStream batch до готовности ACK.
    StreamBatch,
}

impl DurationOperation {
    const fn as_str(self) -> &'static str {
        match self {
            Self::Proxy => "proxy",
            Self::StreamBatch => "stream_batch",
        }
    }
}

struct TelemetryInner {
    registry: Registry,
    http_connections: AtomicU64,
    meow_connections: AtomicU64,
    grpc_streams: AtomicU64,
    meow_streams: AtomicU64,
    bytes: [[Counter; 2]; 3],
    messages: [[Counter; 2]; 3],
    backpressure: [[Counter; 4]; 3],
    kill_query_requests: Counter,
    upstream_errors: [[Counter; 4]; 3],
    http_proxy_duration: Histogram,
    grpc_stream_duration: Histogram,
    meow_stream_duration: Histogram,
}

impl TelemetryInner {
    fn connection_gauge(&self, transport: ConnectionTransport) -> &AtomicU64 {
        match transport {
            ConnectionTransport::Http => &self.http_connections,
            ConnectionTransport::Meow => &self.meow_connections,
        }
    }

    fn stream_gauge(&self, transport: StreamTransport) -> &AtomicU64 {
        match transport {
            StreamTransport::Grpc => &self.grpc_streams,
            StreamTransport::Meow => &self.meow_streams,
        }
    }

    fn histogram(&self, transport: Transport, operation: DurationOperation) -> &Histogram {
        match (transport, operation) {
            (Transport::Http, DurationOperation::Proxy) => &self.http_proxy_duration,
            (Transport::Grpc, DurationOperation::StreamBatch) => &self.grpc_stream_duration,
            (Transport::Meow, DurationOperation::StreamBatch) => &self.meow_stream_duration,
            (Transport::Http, DurationOperation::StreamBatch) => &self.http_proxy_duration,
            (Transport::Grpc | Transport::Meow, DurationOperation::Proxy) => {
                &self.http_proxy_duration
            }
        }
    }
}

/// Рендерит семейство gauges с общим `transport` и одним `# HELP` / `# TYPE`.
fn render_transport_gauge_family(
    out: &mut String,
    name: &str,
    help: &str,
    samples: &[(&'static str, u64)],
) {
    let _ = writeln!(out, "# HELP {name} {help}");
    let _ = writeln!(out, "# TYPE {name} gauge");
    for &(transport, value) in samples {
        let _ = writeln!(out, "{name}{{transport=\"{transport}\"}} {value}");
    }
}

impl MetricsCollector for TelemetryInner {
    fn collect(&self, out: &mut String) {
        render_transport_gauge_family(
            out,
            "rouse_edge_connections",
            "Число активных принятых соединений Edge по транспорту",
            &[
                (
                    ConnectionTransport::Http.as_str(),
                    self.http_connections.load(Ordering::Relaxed),
                ),
                (
                    ConnectionTransport::Meow.as_str(),
                    self.meow_connections.load(Ordering::Relaxed),
                ),
            ],
        );
        render_transport_gauge_family(
            out,
            "rouse_edge_streams",
            "Число активных сессий RouseStream по транспорту",
            &[
                (
                    StreamTransport::Grpc.as_str(),
                    self.grpc_streams.load(Ordering::Relaxed),
                ),
                (
                    StreamTransport::Meow.as_str(),
                    self.meow_streams.load(Ordering::Relaxed),
                ),
            ],
        );

        let pair_labels: Vec<[(&'static str, &'static str); 2]> = TRANSPORTS
            .iter()
            .flat_map(|&transport| {
                DIRECTIONS.iter().map(move |&direction| {
                    [
                        ("transport", transport.as_str()),
                        ("direction", direction.as_str()),
                    ]
                })
            })
            .collect();
        let bytes_samples: Vec<(&[(&str, &str)], u64)> = pair_labels
            .iter()
            .enumerate()
            .map(|(i, labels)| {
                let transport = TRANSPORTS[i / DIRECTIONS.len()];
                let direction = DIRECTIONS[i % DIRECTIONS.len()];
                (
                    labels.as_slice(),
                    self.bytes[transport.index()][direction.index()].get(),
                )
            })
            .collect();
        let message_samples: Vec<(&[(&str, &str)], u64)> = pair_labels
            .iter()
            .enumerate()
            .map(|(i, labels)| {
                let transport = TRANSPORTS[i / DIRECTIONS.len()];
                let direction = DIRECTIONS[i % DIRECTIONS.len()];
                (
                    labels.as_slice(),
                    self.messages[transport.index()][direction.index()].get(),
                )
            })
            .collect();
        render_counter_family(
            out,
            "rouse_edge_bytes_total",
            "Число байт тел HTTP и кадров RouseStream по направлению, без TCP/TLS-заголовков",
            &bytes_samples,
        );
        render_counter_family(
            out,
            "rouse_edge_messages_total",
            "Число HTTP запросов/ответов и кадров RouseStream по направлению",
            &message_samples,
        );

        let backpressure_labels: Vec<[(&'static str, &'static str); 2]> = TRANSPORTS
            .iter()
            .flat_map(|&transport| {
                BACKPRESSURE_REASONS.iter().map(move |&reason| {
                    [
                        ("transport", transport.as_str()),
                        ("reason", reason.as_str()),
                    ]
                })
            })
            .collect();
        let backpressure_samples: Vec<(&[(&str, &str)], u64)> = backpressure_labels
            .iter()
            .enumerate()
            .map(|(i, labels)| {
                let transport = TRANSPORTS[i / BACKPRESSURE_REASONS.len()];
                let reason = BACKPRESSURE_REASONS[i % BACKPRESSURE_REASONS.len()];
                (
                    labels.as_slice(),
                    self.backpressure[transport.index()][reason as usize].get(),
                )
            })
            .collect();
        render_counter_family(
            out,
            "rouse_edge_backpressure_total",
            "Число отказов Edge из-за исчерпания лимитов",
            &backpressure_samples,
        );

        render_counter(
            out,
            "rouse_edge_kill_query_requests_total",
            "Число запланированных команд KILL QUERY ASYNC к ClickHouse",
            &[],
            self.kill_query_requests.get(),
        );

        let upstream_labels: Vec<[(&'static str, &'static str); 2]> = UPSTREAM_OPERATIONS
            .iter()
            .flat_map(|&operation| {
                UPSTREAM_ERROR_CLASSES.iter().map(move |&class| {
                    [("operation", operation.as_str()), ("class", class.as_str())]
                })
            })
            .collect();
        let upstream_samples: Vec<(&[(&str, &str)], u64)> = upstream_labels
            .iter()
            .enumerate()
            .map(|(i, labels)| {
                let operation = UPSTREAM_OPERATIONS[i / UPSTREAM_ERROR_CLASSES.len()];
                let class = UPSTREAM_ERROR_CLASSES[i % UPSTREAM_ERROR_CLASSES.len()];
                (
                    labels.as_slice(),
                    self.upstream_errors[operation as usize][class as usize].get(),
                )
            })
            .collect();
        render_counter_family(
            out,
            "rouse_edge_upstream_errors_total",
            "Число ошибок обращений Edge к ClickHouse",
            &upstream_samples,
        );

        let duration_labels: [[(&str, &str); 2]; 3] = [
            [
                ("transport", Transport::Http.as_str()),
                ("operation", DurationOperation::Proxy.as_str()),
            ],
            [
                ("transport", Transport::Grpc.as_str()),
                ("operation", DurationOperation::StreamBatch.as_str()),
            ],
            [
                ("transport", Transport::Meow.as_str()),
                ("operation", DurationOperation::StreamBatch.as_str()),
            ],
        ];
        render_histogram_family(
            out,
            "rouse_edge_request_duration_seconds",
            "Длительность HTTP proxy-запроса или первой обработки RouseStream batch",
            &[
                (&duration_labels[0], &self.http_proxy_duration),
                (&duration_labels[1], &self.grpc_stream_duration),
                (&duration_labels[2], &self.meow_stream_duration),
            ],
        );
    }
}

/// Клонированный хэндл реестра метрик процесса Rouse Edge.
#[derive(Clone)]
pub struct Telemetry {
    inner: Arc<TelemetryInner>,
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
    /// Создаёт реестр метрик Edge и регистрирует `ProcessCollector` процесса.
    pub fn new() -> Self {
        let registry = Registry::new();
        registry.register_collector(Arc::new(ProcessCollector::new()));
        let inner = Arc::new(TelemetryInner {
            registry: registry.clone(),
            http_connections: AtomicU64::new(0),
            meow_connections: AtomicU64::new(0),
            grpc_streams: AtomicU64::new(0),
            meow_streams: AtomicU64::new(0),
            bytes: Default::default(),
            messages: Default::default(),
            backpressure: Default::default(),
            kill_query_requests: Counter::new(),
            upstream_errors: Default::default(),
            http_proxy_duration: Histogram::new(REQUEST_DURATION_BUCKETS),
            grpc_stream_duration: Histogram::new(REQUEST_DURATION_BUCKETS),
            meow_stream_duration: Histogram::new(REQUEST_DURATION_BUCKETS),
        });
        registry.register_collector(inner.clone());
        Self { inner }
    }

    /// Рендерит все метрики процесса в Prometheus text format 0.0.4 (заканчивается `\n`).
    pub fn render_prometheus(&self) -> String {
        let mut out = String::with_capacity(16 * 1024);
        self.inner.registry.render_collectors(&mut out);
        out
    }

    /// Регистрирует активное соединение до конца задачи обслуживания (включая TLS handshake).
    pub fn track_connection(&self, transport: ConnectionTransport) -> ConnectionGuard {
        self.inner
            .connection_gauge(transport)
            .fetch_add(1, Ordering::Relaxed);
        ConnectionGuard {
            inner: Arc::clone(&self.inner),
            transport,
        }
    }

    /// Регистрирует активную сессию RouseStream до её завершения по любой причине.
    pub fn track_stream(&self, transport: StreamTransport) -> StreamGuard {
        self.inner
            .stream_gauge(transport)
            .fetch_add(1, Ordering::Relaxed);
        StreamGuard {
            inner: Arc::clone(&self.inner),
            transport,
        }
    }

    /// Добавляет число байт протокольного тела/кадра по направлению.
    #[inline]
    pub fn add_bytes(&self, transport: Transport, direction: Direction, bytes: u64) {
        if bytes > 0 {
            self.inner.bytes[transport.index()][direction.index()].add(bytes);
        }
    }

    /// Увеличивает счётчик сообщений на 1.
    #[inline]
    pub fn inc_message(&self, transport: Transport, direction: Direction) {
        self.inner.messages[transport.index()][direction.index()].inc();
    }

    /// Добавляет число успешно декодированных/закодированных сообщений.
    #[inline]
    pub fn add_messages(&self, transport: Transport, direction: Direction, count: u64) {
        if count > 0 {
            self.inner.messages[transport.index()][direction.index()].add(count);
        }
    }

    /// Фиксирует фактический отказ по лимитам (не каждый poll ожидания).
    #[inline]
    pub fn inc_backpressure(&self, transport: Transport, reason: BackpressureReason) {
        self.inner.backpressure[transport.index()][reason as usize].inc();
    }

    /// Фиксирует постановку команды `KILL QUERY ... ASYNC` к ClickHouse.
    #[inline]
    pub fn inc_kill_query_request(&self) {
        self.inner.kill_query_requests.inc();
    }

    /// Фиксирует ошибку обращения Edge к ClickHouse.
    #[inline]
    pub fn inc_upstream_error(&self, operation: UpstreamOperation, class: UpstreamErrorClass) {
        self.inner.upstream_errors[operation as usize][class as usize].inc();
    }

    /// Записывает наблюдение длительности операции.
    #[inline]
    pub fn observe_duration(
        &self,
        transport: Transport,
        operation: DurationOperation,
        duration: Duration,
    ) {
        self.inner.histogram(transport, operation).observe(duration);
    }
}

/// RAII-гвард активного соединения: уменьшает gauge при любом выходе из задачи.
#[must_use = "gauge уменьшится сразу при drop гварда"]
pub struct ConnectionGuard {
    inner: Arc<TelemetryInner>,
    transport: ConnectionTransport,
}

impl Drop for ConnectionGuard {
    fn drop(&mut self) {
        self.inner
            .connection_gauge(self.transport)
            .fetch_sub(1, Ordering::Relaxed);
    }
}

/// RAII-гвард активной сессии RouseStream.
#[must_use = "gauge уменьшится сразу при drop гварда"]
pub struct StreamGuard {
    inner: Arc<TelemetryInner>,
    transport: StreamTransport,
}

impl Drop for StreamGuard {
    fn drop(&mut self) {
        self.inner
            .stream_gauge(self.transport)
            .fetch_sub(1, Ordering::Relaxed);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn help_type_count(text: &str, metric: &str) -> (usize, usize) {
        let help = format!("# HELP {metric} ");
        let ty = format!("# TYPE {metric} ");
        (
            text.lines().filter(|l| l.starts_with(&help)).count(),
            text.lines().filter(|l| l.starts_with(&ty)).count(),
        )
    }

    #[test]
    fn metric_families_have_single_help_and_type_and_exact_series() {
        let telemetry = Telemetry::new();
        telemetry.add_bytes(Transport::Http, Direction::Rx, 128);
        telemetry.inc_message(Transport::Grpc, Direction::Tx);
        telemetry.inc_backpressure(Transport::Meow, BackpressureReason::Credits);
        telemetry.inc_kill_query_request();
        telemetry.inc_upstream_error(UpstreamOperation::Insert, UpstreamErrorClass::Http5xx);
        telemetry.observe_duration(
            Transport::Http,
            DurationOperation::Proxy,
            Duration::from_millis(5),
        );
        let text = telemetry.render_prometheus();

        for metric in [
            "rouse_edge_connections",
            "rouse_edge_streams",
            "rouse_edge_bytes_total",
            "rouse_edge_messages_total",
            "rouse_edge_backpressure_total",
            "rouse_edge_kill_query_requests_total",
            "rouse_edge_upstream_errors_total",
            "rouse_edge_request_duration_seconds",
        ] {
            assert_eq!(
                help_type_count(&text, metric),
                (1, 1),
                "семейство {metric} обязано иметь ровно один HELP и TYPE"
            );
        }
        assert!(text.contains("rouse_edge_bytes_total{transport=\"http\",direction=\"rx\"} 128\n"));
        assert!(text.contains("rouse_edge_bytes_total{transport=\"meow\",direction=\"tx\"} 0\n"));
        assert!(
            text.contains(
                "rouse_edge_backpressure_total{transport=\"meow\",reason=\"credits\"} 1\n"
            )
        );
        assert!(text.contains(
            "rouse_edge_upstream_errors_total{operation=\"insert\",class=\"http_5xx\"} 1\n"
        ));
        assert!(text.contains(
            "rouse_edge_request_duration_seconds_count{transport=\"http\",operation=\"proxy\"} 1\n"
        ));
        assert!(text.contains("rouse_edge_request_duration_seconds_bucket{transport=\"http\",operation=\"proxy\",le=\"+Inf\"} 1\n"));
        assert!(text.contains("process_uptime_seconds "));
        assert!(text.ends_with('\n'));
    }

    #[test]
    fn guards_restore_gauges_on_drop() {
        let telemetry = Telemetry::new();
        {
            let _http = telemetry.track_connection(ConnectionTransport::Http);
            let _meow = telemetry.track_connection(ConnectionTransport::Meow);
            let _grpc = telemetry.track_stream(StreamTransport::Grpc);
            let text = telemetry.render_prometheus();
            assert!(text.contains("rouse_edge_connections{transport=\"http\"} 1\n"));
            assert!(text.contains("rouse_edge_connections{transport=\"meow\"} 1\n"));
            assert!(text.contains("rouse_edge_streams{transport=\"grpc\"} 1\n"));
            assert!(text.contains("rouse_edge_streams{transport=\"meow\"} 0\n"));
        }
        let text = telemetry.render_prometheus();
        assert!(text.contains("rouse_edge_connections{transport=\"http\"} 0\n"));
        assert!(text.contains("rouse_edge_connections{transport=\"meow\"} 0\n"));
        assert!(text.contains("rouse_edge_streams{transport=\"grpc\"} 0\n"));
    }
}
