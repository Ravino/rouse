//! Lock-free метрики `fdatasync` для файлов WAL с экспортом в Prometheus.

use std::fs::File;
use std::io;
use std::time::{Duration, Instant};

use rouse_telemetry::{Histogram, MetricsCollector, render_histogram_family};

/// Фиксированные границы бакетов гистограммы длительности `fdatasync` в секундах.
pub(crate) const WAL_SYNC_BUCKETS: &[f64] = &[
    0.00005, 0.0001, 0.00025, 0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0,
    2.5, 5.0, 10.0, 30.0,
];

/// Тип синхронизируемого файла WAL (низкокардинальный label `file`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WalSyncFile {
    /// Активный сегмент `wal-*.seg`.
    Segment,
    /// Журнал дедупликации `dedup.log`.
    Dedup,
    /// Журнал отклонённых батчей `dlq.log`.
    Dlq,
}

impl WalSyncFile {
    /// Все допустимые значения label `file`.
    pub const ALL: [Self; 3] = [Self::Segment, Self::Dedup, Self::Dlq];

    /// Возвращает значение label `file` в Prometheus.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Segment => "segment",
            Self::Dedup => "dedup",
            Self::Dlq => "dlq",
        }
    }
}

/// Разделяемые метрики WAL: по одной гистограмме `fdatasync` на каждый тип файла.
#[derive(Debug)]
pub struct WalMetrics {
    segment_sync: Histogram,
    dedup_sync: Histogram,
    dlq_sync: Histogram,
}

impl Default for WalMetrics {
    fn default() -> Self {
        Self::new()
    }
}

impl WalMetrics {
    /// Создаёт новый набор метрик WAL.
    pub fn new() -> Self {
        Self {
            segment_sync: Histogram::new(WAL_SYNC_BUCKETS),
            dedup_sync: Histogram::new(WAL_SYNC_BUCKETS),
            dlq_sync: Histogram::new(WAL_SYNC_BUCKETS),
        }
    }

    /// Возвращает гистограмму длительности `fdatasync` для указанного файла.
    pub fn histogram(&self, file: WalSyncFile) -> &Histogram {
        match file {
            WalSyncFile::Segment => &self.segment_sync,
            WalSyncFile::Dedup => &self.dedup_sync,
            WalSyncFile::Dlq => &self.dlq_sync,
        }
    }

    /// Регистрирует одно наблюдение длительности `fdatasync`.
    pub fn observe_sync(&self, file: WalSyncFile, duration: Duration) {
        self.histogram(file).observe(duration);
    }

    /// Возвращает общее число измеренных вызовов `fdatasync` для файла (включая ошибки).
    pub fn sync_count(&self, file: WalSyncFile) -> u64 {
        self.histogram(file).count()
    }
}

impl MetricsCollector for WalMetrics {
    fn collect(&self, out: &mut String) {
        let segment_labels = [("file", WalSyncFile::Segment.as_str())];
        let dedup_labels = [("file", WalSyncFile::Dedup.as_str())];
        let dlq_labels = [("file", WalSyncFile::Dlq.as_str())];
        render_histogram_family(
            out,
            "rouse_wal_fdatasync_duration_seconds",
            "Длительность одного вызова fdatasync для файлов WAL",
            &[
                (&segment_labels, &self.segment_sync),
                (&dedup_labels, &self.dedup_sync),
                (&dlq_labels, &self.dlq_sync),
            ],
        );
    }
}

/// Выполняет ровно один `File::sync_data()`, измеряя длительность и при успехе, и при ошибке syscall.
///
/// Вызовы `sync_all()` (синхронизация директорий и метаданных при ротации/создании) сюда не входят.
pub(crate) fn timed_sync_data(
    file: &File,
    metrics: &WalMetrics,
    file_kind: WalSyncFile,
) -> io::Result<()> {
    let started = Instant::now();
    let result = file.sync_data();
    metrics.observe_sync(file_kind, started.elapsed());
    result
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn timed_sync_data_observes_success_and_error_exactly_once() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("sample.log");
        let metrics = WalMetrics::new();
        {
            let file = File::create(&path).unwrap();
            timed_sync_data(&file, &metrics, WalSyncFile::Segment).unwrap();
            assert_eq!(metrics.sync_count(WalSyncFile::Segment), 1);
            assert_eq!(metrics.sync_count(WalSyncFile::Dedup), 0);
            assert_eq!(metrics.sync_count(WalSyncFile::Dlq), 0);
        }

        // На Linux `fsync` над `/dev/null` завершается ошибкой `EINVAL`: ошибка не подавляется,
        // но наблюдение длительности всё равно записывается ровно один раз.
        let dev_null = File::open("/dev/null").unwrap();
        let err = timed_sync_data(&dev_null, &metrics, WalSyncFile::Dedup).unwrap_err();
        assert_eq!(err.raw_os_error(), Some(22));
        assert_eq!(metrics.sync_count(WalSyncFile::Segment), 1);
        assert_eq!(metrics.sync_count(WalSyncFile::Dedup), 1);

        let mut out = String::new();
        metrics.collect(&mut out);
        assert_eq!(
            out.matches("# HELP rouse_wal_fdatasync_duration_seconds")
                .count(),
            1
        );
        assert_eq!(
            out.matches("# TYPE rouse_wal_fdatasync_duration_seconds")
                .count(),
            1
        );
        assert!(out.contains(
            "rouse_wal_fdatasync_duration_seconds_bucket{file=\"segment\",le=\"+Inf\"} 1\n"
        ));
        assert!(out.contains("rouse_wal_fdatasync_duration_seconds_count{file=\"segment\"} 1\n"));
        assert!(out.contains("rouse_wal_fdatasync_duration_seconds_count{file=\"dedup\"} 1\n"));
        assert!(out.contains("rouse_wal_fdatasync_duration_seconds_count{file=\"dlq\"} 0\n"));
        assert_eq!(WAL_SYNC_BUCKETS.len(), 18);
        assert_eq!(
            WalSyncFile::ALL.map(WalSyncFile::as_str),
            ["segment", "dedup", "dlq"]
        );
    }
}
