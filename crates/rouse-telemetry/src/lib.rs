//! Общие lock-free примитивы, Prometheus text encoder и реестр коллекторов Rouse 2.0.
//!
//! На горячем пути используются только атомарные операции `Ordering::Relaxed` без I/O и блокировок.
//! В качестве labels допускаются только фиксированные низкокардинальные значения из перечислений
//! компонентов (`class`, `transport`, `source`, `le` и т.п.); идентификаторы агентов, батчей,
//! запросов, тем, партиций и хеши бандлов не экспортируются.
//!
//! Опциональная OpenTelemetry-трассировка за Cargo-фичей `otel` расположена в
//! [`otel`], а DTO конфигурации [`OtelConfig`] доступен и без OTel SDK.

#![forbid(unsafe_code)]

use std::fmt::Write as _;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, PoisonError, RwLock};
use std::time::Duration;

pub mod config;
pub mod otel;
pub mod process;

pub use config::{OtelConfig, OtelConfigError, OtelProtocol};
#[cfg(feature = "otel")]
pub use otel::init_tracing;
pub use otel::{OtelError, OtelGuard, OtelSpan, OtelSpanKind};
pub use process::ProcessCollector;

/// Content-Type Prometheus text exposition format 0.0.4.
pub const PROMETHEUS_CONTENT_TYPE: &str = "text/plain; version=0.0.4; charset=utf-8";

/// Монотонный счётчик событий на `AtomicU64`.
#[derive(Debug, Default)]
pub struct Counter(AtomicU64);

impl Counter {
    /// Создаёт счётчик с нулевым значением.
    pub const fn new() -> Self {
        Self(AtomicU64::new(0))
    }

    /// Увеличивает счётчик на 1.
    pub fn inc(&self) {
        self.add(1);
    }

    /// Увеличивает счётчик на `value`.
    pub fn add(&self, value: u64) {
        self.0.fetch_add(value, Ordering::Relaxed);
    }

    /// Возвращает текущее значение счётчика.
    pub fn get(&self) -> u64 {
        self.0.load(Ordering::Relaxed)
    }
}

/// Атомарный gauge на `AtomicU64`.
#[derive(Debug, Default)]
pub struct Gauge(AtomicU64);

impl Gauge {
    /// Создаёт gauge с нулевым значением.
    pub const fn new() -> Self {
        Self(AtomicU64::new(0))
    }

    /// Устанавливает значение gauge.
    pub fn set(&self, value: u64) {
        self.0.store(value, Ordering::Relaxed);
    }

    /// Возвращает текущее значение gauge.
    pub fn get(&self) -> u64 {
        self.0.load(Ordering::Relaxed)
    }
}

/// Фиксированная lock-free гистограмма длительностей (в секундах) с атомарными бакетами.
///
/// Хранит некумулятивные счётчики интервалов `(le[i-1], le[i]]`, переполнение выше последней
/// границы, сумму в наносекундах и общее число наблюдений. Конкурентный scrape не является
/// транзакционным снимком, но каждый счётчик монотонно не убывает.
#[derive(Debug)]
pub struct Histogram {
    buckets: &'static [f64],
    counts: Vec<AtomicU64>,
    overflow: AtomicU64,
    sum_nanos: AtomicU64,
    count: AtomicU64,
}

impl Histogram {
    /// Создаёт гистограмму с верхними границами бакетов в секундах (строго по возрастанию).
    pub fn new(buckets: &'static [f64]) -> Self {
        debug_assert!(
            buckets.windows(2).all(|pair| pair[0] < pair[1]),
            "границы бакетов гистограммы должны строго возрастать"
        );
        Self {
            buckets,
            counts: buckets.iter().map(|_| AtomicU64::new(0)).collect(),
            overflow: AtomicU64::new(0),
            sum_nanos: AtomicU64::new(0),
            count: AtomicU64::new(0),
        }
    }

    /// Записывает одно наблюдение длительности.
    pub fn observe(&self, duration: Duration) {
        let secs = duration.as_secs_f64();
        let idx = self.buckets.partition_point(|&le| secs > le);
        if let Some(bucket) = self.counts.get(idx) {
            bucket.fetch_add(1, Ordering::Relaxed);
        } else {
            self.overflow.fetch_add(1, Ordering::Relaxed);
        }
        let nanos = u64::try_from(duration.as_nanos()).unwrap_or(u64::MAX);
        self.sum_nanos.fetch_add(nanos, Ordering::Relaxed);
        self.count.fetch_add(1, Ordering::Relaxed);
    }

    /// Возвращает суммарное число наблюдений.
    pub fn count(&self) -> u64 {
        self.count.load(Ordering::Relaxed)
    }

    fn render_samples(&self, out: &mut String, name: &str, labels: &[(&str, &str)]) {
        let mut cumulative = 0u64;
        for (idx, &le) in self.buckets.iter().enumerate() {
            cumulative = cumulative.saturating_add(self.counts[idx].load(Ordering::Relaxed));
            if le.is_infinite() {
                continue;
            }
            let le_text = le.to_string();
            out.push_str(name);
            out.push_str("_bucket");
            push_labels(out, labels, Some(("le", &le_text)));
            let _ = writeln!(out, " {cumulative}");
        }
        // При конкурентном `observe` сумма уже прочитанных бакетов может отставать от `count` —
        // это штатная ситуация для lock-free гистограммы, без паник и отрицательных значений.
        let count = cumulative.saturating_add(self.overflow.load(Ordering::Relaxed));
        out.push_str(name);
        out.push_str("_bucket");
        push_labels(out, labels, Some(("le", "+Inf")));
        let _ = writeln!(out, " {count}");
        out.push_str(name);
        out.push_str("_sum");
        push_labels(out, labels, None);
        let _ = writeln!(
            out,
            " {}",
            self.sum_nanos.load(Ordering::Relaxed) as f64 / 1e9
        );
        out.push_str(name);
        out.push_str("_count");
        push_labels(out, labels, None);
        let _ = writeln!(out, " {count}");
    }
}

/// Источник дополнительных метрик (например, [`ProcessCollector`] или компонентный фасад).
pub trait MetricsCollector: Send + Sync {
    /// Дописывает метрики в Prometheus text buffer, заканчивая вывод символом `\n`.
    fn collect(&self, out: &mut String);
}

/// Реестр коллекторов метрик с разделяемым состоянием при клонировании.
///
/// Блокировка `RwLock` удерживается только при регистрации и копировании списка `Arc`
/// на scrape; сами коллекторы вызываются вне блокировки.
#[derive(Clone, Default)]
pub struct Registry {
    collectors: Arc<RwLock<Vec<Arc<dyn MetricsCollector>>>>,
}

impl std::fmt::Debug for Registry {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let len = self
            .collectors
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .len();
        f.debug_struct("Registry")
            .field("collectors", &len)
            .finish()
    }
}

impl Registry {
    /// Создаёт пустой реестр.
    pub fn new() -> Self {
        Self::default()
    }

    /// Регистрирует источник метрик.
    pub fn register_collector(&self, collector: Arc<dyn MetricsCollector>) {
        self.collectors
            .write()
            .unwrap_or_else(PoisonError::into_inner)
            .push(collector);
    }

    /// Рендерит метрики всех зарегистрированных коллекторов вне блокировки реестра.
    pub fn render_collectors(&self, out: &mut String) {
        let collectors = self
            .collectors
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        for collector in &collectors {
            collector.collect(out);
        }
    }
}

/// Рендерит одиночный counter (`_total` в имени sample, `# TYPE ... counter`).
pub fn render_counter(
    out: &mut String,
    name: &str,
    help: &str,
    labels: &[(&str, &str)],
    value: u64,
) {
    render_counter_family(out, name, help, &[(labels, value)]);
}

/// Рендерит семейство counter с фиксированными label-наборами и одним `# HELP` / `# TYPE`.
pub fn render_counter_family(
    out: &mut String,
    name: &str,
    help: &str,
    samples: &[(&[(&str, &str)], u64)],
) {
    let sample_name = counter_sample_name(name);
    let _ = writeln!(out, "# HELP {sample_name} {}", escape_help(help));
    let _ = writeln!(out, "# TYPE {sample_name} counter");
    for &(labels, value) in samples {
        out.push_str(&sample_name);
        push_labels(out, labels, None);
        let _ = writeln!(out, " {value}");
    }
}

/// Рендерит одиночный gauge с целочисленным значением.
pub fn render_gauge_u64(
    out: &mut String,
    name: &str,
    help: &str,
    labels: &[(&str, &str)],
    value: u64,
) {
    render_gauge_family(out, name, help, &[(labels, value)]);
}

/// Рендерит семейство gauge с фиксированными label-наборами и одним `# HELP` / `# TYPE`.
pub fn render_gauge_family(
    out: &mut String,
    name: &str,
    help: &str,
    samples: &[(&[(&str, &str)], u64)],
) {
    let _ = writeln!(out, "# HELP {name} {}", escape_help(help));
    let _ = writeln!(out, "# TYPE {name} gauge");
    for &(labels, value) in samples {
        out.push_str(name);
        push_labels(out, labels, None);
        let _ = writeln!(out, " {value}");
    }
}

/// Рендерит одиночный gauge с плавающим значением (в том числе `+Inf`/`-Inf`/`NaN`).
pub fn render_gauge_f64(
    out: &mut String,
    name: &str,
    help: &str,
    labels: &[(&str, &str)],
    value: f64,
) {
    let _ = writeln!(out, "# HELP {name} {}", escape_help(help));
    let _ = writeln!(out, "# TYPE {name} gauge");
    out.push_str(name);
    push_labels(out, labels, None);
    out.push(' ');
    push_f64(out, value);
    out.push('\n');
}

/// Рендерит семейство histogram с одним `# HELP` и `# TYPE` на все label-наборы.
///
/// Для каждого образца выводятся кумулятивные `_bucket{...,le="..."}`, обязательный
/// `_bucket{...,le="+Inf"}`, `_sum` в секундах и `_count`.
pub fn render_histogram_family(
    out: &mut String,
    name: &str,
    help: &str,
    samples: &[(&[(&str, &str)], &Histogram)],
) {
    let _ = writeln!(out, "# HELP {name} {}", escape_help(help));
    let _ = writeln!(out, "# TYPE {name} histogram");
    for &(labels, histogram) in samples {
        histogram.render_samples(out, name, labels);
    }
}

fn counter_sample_name(name: &str) -> String {
    if name.ends_with("_total") {
        name.to_owned()
    } else {
        format!("{name}_total")
    }
}

fn push_f64(out: &mut String, value: f64) {
    if value.is_nan() {
        out.push_str("NaN");
    } else if value == f64::INFINITY {
        out.push_str("+Inf");
    } else if value == f64::NEG_INFINITY {
        out.push_str("-Inf");
    } else {
        let _ = write!(out, "{value}");
    }
}

fn push_labels(out: &mut String, labels: &[(&str, &str)], extra: Option<(&str, &str)>) {
    if labels.is_empty() && extra.is_none() {
        return;
    }
    out.push('{');
    let mut first = true;
    for &(key, value) in labels {
        if !first {
            out.push(',');
        }
        first = false;
        let _ = write!(out, "{key}=\"");
        push_escaped_label_value(out, value);
        out.push('"');
    }
    if let Some((key, value)) = extra {
        if !first {
            out.push(',');
        }
        let _ = write!(out, "{key}=\"");
        push_escaped_label_value(out, value);
        out.push('"');
    }
    out.push('}');
}

fn push_escaped_label_value(out: &mut String, value: &str) {
    for ch in value.chars() {
        match ch {
            '\\' => out.push_str("\\\\"),
            '"' => out.push_str("\\\""),
            '\n' => out.push_str("\\n"),
            _ => out.push(ch),
        }
    }
}

fn escape_help(help: &str) -> String {
    let mut escaped = String::with_capacity(help.len());
    for ch in help.chars() {
        match ch {
            '\\' => escaped.push_str("\\\\"),
            '\n' => escaped.push_str("\\n"),
            _ => escaped.push(ch),
        }
    }
    escaped
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::thread;

    #[test]
    fn counter_and_gauge_use_relaxed_atomics() {
        let counter = Counter::new();
        assert_eq!(counter.get(), 0);
        counter.inc();
        counter.add(41);
        assert_eq!(counter.get(), 42);

        let gauge = Gauge::new();
        assert_eq!(gauge.get(), 0);
        gauge.set(7);
        assert_eq!(gauge.get(), 7);
    }

    #[test]
    fn histogram_renders_cumulative_buckets_plus_inf_and_seconds_sum() {
        let hist = Histogram::new(&[0.001, 0.01, 0.1]);
        hist.observe(Duration::from_micros(500));
        hist.observe(Duration::from_millis(5));
        hist.observe(Duration::from_millis(50));
        hist.observe(Duration::from_secs(1));
        assert_eq!(hist.count(), 4);

        let mut out = String::new();
        render_histogram_family(
            &mut out,
            "test_duration_seconds",
            "Длительность теста",
            &[(&[], &hist)],
        );
        assert!(out.starts_with(
            "# HELP test_duration_seconds Длительность теста\n# TYPE test_duration_seconds histogram\n"
        ));
        assert!(out.contains("test_duration_seconds_bucket{le=\"0.001\"} 1\n"));
        assert!(out.contains("test_duration_seconds_bucket{le=\"0.01\"} 2\n"));
        assert!(out.contains("test_duration_seconds_bucket{le=\"0.1\"} 3\n"));
        assert!(out.contains("test_duration_seconds_bucket{le=\"+Inf\"} 4\n"));
        assert!(out.contains("test_duration_seconds_count 4\n"));
        assert!(out.ends_with('\n'));
        let sum_line = out
            .lines()
            .find(|line| line.starts_with("test_duration_seconds_sum "))
            .expect("строка sum");
        let sum: f64 = sum_line.rsplit(' ').next().unwrap().parse().unwrap();
        assert!((sum - 1.0555).abs() < 1e-9);
    }

    #[test]
    fn histogram_family_renders_single_help_and_type_for_labeled_samples() {
        let http = Histogram::new(&[0.01, 1.0]);
        let meow = Histogram::new(&[0.01, 1.0]);
        http.observe(Duration::from_millis(5));
        meow.observe(Duration::from_millis(20));
        meow.observe(Duration::from_secs(3));

        let mut out = String::new();
        render_histogram_family(
            &mut out,
            "rouse_edge_request_duration_seconds",
            "Длительность запроса",
            &[
                (&[("transport", "http")], &http),
                (&[("transport", "meow")], &meow),
            ],
        );
        assert_eq!(out.matches("# HELP ").count(), 1);
        assert_eq!(out.matches("# TYPE ").count(), 1);
        assert!(out.contains(
            "rouse_edge_request_duration_seconds_bucket{transport=\"http\",le=\"0.01\"} 1\n"
        ));
        assert!(out.contains(
            "rouse_edge_request_duration_seconds_bucket{transport=\"http\",le=\"+Inf\"} 1\n"
        ));
        assert!(out.contains(
            "rouse_edge_request_duration_seconds_bucket{transport=\"meow\",le=\"+Inf\"} 2\n"
        ));
        assert!(out.contains("rouse_edge_request_duration_seconds_count{transport=\"meow\"} 2\n"));
        assert!(out.contains("rouse_edge_request_duration_seconds_sum{transport=\"meow\"} 3.02\n"));
    }

    #[test]
    fn encoder_escapes_labels_and_help_and_formats_counter_total() {
        let mut out = String::new();
        render_counter(
            &mut out,
            "rouse_example_events",
            "Строка с \\ и\nновой строкой",
            &[("reason", "bad \"quote\" \\ slash\nnext")],
            3,
        );
        assert_eq!(
            out,
            concat!(
                "# HELP rouse_example_events_total Строка с \\\\ и\\nновой строкой\n",
                "# TYPE rouse_example_events_total counter\n",
                "rouse_example_events_total{reason=\"bad \\\"quote\\\" \\\\ slash\\nnext\"} 3\n",
            )
        );

        let mut gauges = String::new();
        render_gauge_u64(&mut gauges, "test_gauge", "Целое", &[], 42);
        render_gauge_f64(&mut gauges, "test_float", "Дробь", &[], 4.5);
        render_gauge_f64(&mut gauges, "test_inf", "Бесконечность", &[], f64::INFINITY);
        assert!(gauges.contains("test_gauge 42\n"));
        assert!(gauges.contains("test_float 4.5\n"));
        assert!(gauges.contains("test_inf +Inf\n"));
        assert!(gauges.ends_with('\n'));
    }

    #[test]
    fn registry_renders_collectors_without_holding_lock() {
        struct ReentrantCollector {
            registry: Registry,
            added: Arc<Counter>,
        }

        impl MetricsCollector for ReentrantCollector {
            fn collect(&self, out: &mut String) {
                // Если бы `render_collectors` держал read-lock, регистрация здесь зависла бы.
                self.registry
                    .register_collector(Arc::new(LateCollector(Arc::clone(&self.added))));
                render_counter(out, "reentrant_total", "Тест", &[], 1);
            }
        }

        struct LateCollector(Arc<Counter>);
        impl MetricsCollector for LateCollector {
            fn collect(&self, out: &mut String) {
                render_counter(out, "late_total", "Поздний", &[], self.0.get());
            }
        }

        let registry = Registry::new();
        let added = Arc::new(Counter::new());
        added.add(9);
        registry.register_collector(Arc::new(ReentrantCollector {
            registry: registry.clone(),
            added,
        }));

        let mut out = String::new();
        registry.render_collectors(&mut out);
        assert!(out.contains("reentrant_total 1\n"));
        assert!(!out.contains("late_total"));

        let mut second = String::new();
        registry.render_collectors(&mut second);
        assert!(second.contains("late_total 9\n"));
    }

    #[test]
    fn concurrent_observe_and_scrape_are_monotonic() {
        let hist = Arc::new(Histogram::new(&[0.0001, 0.001, 0.01]));
        let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let writers: Vec<_> = (0..4)
            .map(|_| {
                let hist = Arc::clone(&hist);
                let stop = Arc::clone(&stop);
                thread::spawn(move || {
                    let mut n = 0;
                    while !stop.load(Ordering::Relaxed) {
                        hist.observe(Duration::from_micros(n % 5_000));
                        n += 1;
                    }
                    n
                })
            })
            .collect();

        let mut previous_count = 0;
        for _ in 0..32 {
            let mut out = String::new();
            render_histogram_family(
                &mut out,
                "concurrent_seconds",
                "Конкурентность",
                &[(&[], &hist)],
            );
            let count: u64 = out
                .lines()
                .find_map(|line| line.strip_prefix("concurrent_seconds_count "))
                .expect("строка count")
                .parse()
                .unwrap();
            let plus_inf: u64 = out
                .lines()
                .find_map(|line| line.strip_prefix("concurrent_seconds_bucket{le=\"+Inf\"} "))
                .expect("строка +Inf")
                .parse()
                .unwrap();
            assert_eq!(count, plus_inf);
            assert!(count >= previous_count);
            previous_count = count;
        }
        stop.store(true, Ordering::Relaxed);
        let expected: u64 = writers.into_iter().map(|w| w.join().unwrap()).sum();
        assert_eq!(hist.count(), expected);
    }
}
