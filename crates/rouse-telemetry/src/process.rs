//! Сбор стандартных метрик процесса из procfs без `unsafe` и `libc`.
//!
//! Чтение `/proc/self/statm` и `/proc/self/fd` выполняется только на scrape. При ошибке чтения
//! соответствующий gauge не экспортируется как ноль, а увеличивает счётчик ошибок по источнику.

use std::io;
use std::time::Instant;

use crate::{Counter, MetricsCollector, render_counter_family, render_gauge_f64, render_gauge_u64};

/// Коллектор метрик `process_*`: uptime, RSS, открытые файловые дескрипторы и ошибки чтения procfs.
#[derive(Debug)]
pub struct ProcessCollector {
    started_at: Instant,
    statm_errors: Counter,
    fd_errors: Counter,
}

impl ProcessCollector {
    /// Создаёт коллектор; uptime отсчитывается от этого момента.
    pub fn new() -> Self {
        Self {
            started_at: Instant::now(),
            statm_errors: Counter::new(),
            fd_errors: Counter::new(),
        }
    }

    fn collect_with(
        &self,
        out: &mut String,
        resident_bytes: io::Result<u64>,
        open_fds: io::Result<u64>,
    ) {
        render_gauge_f64(
            out,
            "process_uptime_seconds",
            "Время работы процесса с инициализации реестра метрик в секундах",
            &[],
            self.started_at.elapsed().as_secs_f64(),
        );
        match resident_bytes {
            Ok(bytes) => render_gauge_u64(
                out,
                "process_resident_memory_bytes",
                "Резидентная память процесса по /proc/self/statm в байтах",
                &[],
                bytes,
            ),
            Err(_) => self.statm_errors.inc(),
        }
        match open_fds {
            Ok(count) => render_gauge_u64(
                out,
                "process_open_fds",
                "Число открытых файловых дескрипторов процесса",
                &[],
                count,
            ),
            Err(_) => self.fd_errors.inc(),
        }
        render_counter_family(
            out,
            "process_metrics_scrape_errors_total",
            "Число ошибок чтения метрик процесса из procfs",
            &[
                (&[("source", "statm")], self.statm_errors.get()),
                (&[("source", "fd")], self.fd_errors.get()),
            ],
        );
    }
}

impl Default for ProcessCollector {
    fn default() -> Self {
        Self::new()
    }
}

impl MetricsCollector for ProcessCollector {
    fn collect(&self, out: &mut String) {
        self.collect_with(out, read_resident_memory_bytes(), count_open_fds());
    }
}

#[cfg(target_os = "linux")]
fn read_resident_memory_bytes() -> io::Result<u64> {
    let statm = std::fs::read_to_string("/proc/self/statm")?;
    parse_resident_bytes(&statm, rustix::param::page_size() as u64).ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            "некорректное поле resident в /proc/self/statm",
        )
    })
}

#[cfg(not(target_os = "linux"))]
fn read_resident_memory_bytes() -> io::Result<u64> {
    Err(io::Error::new(
        io::ErrorKind::Unsupported,
        "/proc/self/statm доступен только на Linux",
    ))
}

fn parse_resident_bytes(statm: &str, page_size: u64) -> Option<u64> {
    let resident_pages: u64 = statm.split_whitespace().nth(1)?.parse().ok()?;
    resident_pages.checked_mul(page_size)
}

fn count_open_fds() -> io::Result<u64> {
    let entries = std::fs::read_dir("/proc/self/fd")?;
    let count = entries.filter_map(Result::ok).count();
    Ok(u64::try_from(count).unwrap_or(u64::MAX))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Registry;
    use std::sync::Arc;
    use std::thread;
    use std::time::Duration;

    fn sample_gauge(text: &str, name: &str) -> Option<f64> {
        text.lines()
            .find_map(|line| line.strip_prefix(name))?
            .trim()
            .parse()
            .ok()
    }

    #[test]
    fn parse_statm_handles_valid_input_malformed_and_overflow() {
        assert_eq!(
            parse_resident_bytes("100 25 10 3 0 5 0\n", 4096),
            Some(102_400)
        );
        assert_eq!(parse_resident_bytes("100", 4096), None);
        assert_eq!(parse_resident_bytes("100 abc 0", 4096), None);
        assert_eq!(parse_resident_bytes("", 4096), None);
        assert_eq!(parse_resident_bytes("1 18446744073709551615 0", 4096), None);
    }

    #[test]
    fn process_collector_reports_growing_uptime_positive_rss_and_fds() {
        let registry = Registry::new();
        registry.register_collector(Arc::new(ProcessCollector::new()));

        let mut first = String::new();
        registry.render_collectors(&mut first);
        thread::sleep(Duration::from_millis(20));
        let mut second = String::new();
        registry.render_collectors(&mut second);

        let uptime1 = sample_gauge(&first, "process_uptime_seconds ").expect("uptime 1");
        let uptime2 = sample_gauge(&second, "process_uptime_seconds ").expect("uptime 2");
        assert!(
            uptime2 > uptime1,
            "uptime должен расти: {uptime1} -> {uptime2}"
        );

        if cfg!(target_os = "linux") {
            let rss = sample_gauge(&second, "process_resident_memory_bytes ").expect("rss");
            assert!(rss > 0.0, "RSS должен быть положительным: {rss}");
            assert!(sample_gauge(&second, "process_open_fds ").expect("fds") >= 0.0);
            assert!(second.contains("process_metrics_scrape_errors_total{source=\"statm\"} 0\n"));
            assert!(second.contains("process_metrics_scrape_errors_total{source=\"fd\"} 0\n"));
        }
        assert!(second.ends_with('\n'));
    }

    #[test]
    fn process_collector_omits_failed_gauges_and_counts_scrape_errors() {
        let collector = ProcessCollector::new();
        let mut out = String::new();
        collector.collect_with(
            &mut out,
            Err(io::Error::new(io::ErrorKind::PermissionDenied, "statm")),
            Err(io::Error::new(io::ErrorKind::NotFound, "fd")),
        );
        assert!(sample_gauge(&out, "process_uptime_seconds ").is_some());
        assert!(!out.contains("process_resident_memory_bytes{"));
        assert!(
            !out.lines()
                .any(|line| line.starts_with("process_resident_memory_bytes "))
        );
        assert!(
            !out.lines()
                .any(|line| line.starts_with("process_open_fds "))
        );
        assert!(out.contains("process_metrics_scrape_errors_total{source=\"statm\"} 1\n"));
        assert!(out.contains("process_metrics_scrape_errors_total{source=\"fd\"} 1\n"));

        let mut recovered = String::new();
        collector.collect_with(&mut recovered, Ok(8192), Ok(5));
        assert!(recovered.contains("process_resident_memory_bytes 8192\n"));
        assert!(recovered.contains("process_open_fds 5\n"));
        assert!(recovered.contains("process_metrics_scrape_errors_total{source=\"statm\"} 1\n"));
        assert!(recovered.contains("process_metrics_scrape_errors_total{source=\"fd\"} 1\n"));
    }
}
