//! Пакетный приём отчётов `ApplyReport` (`POST /v1/reports/batch`).
//!
//! Позволяет агентам отправлять coalescing-пачки промежуточных отчётов одним HTTP-запросом,
//! не ломая обратную совместимость одиночного `POST /v1/reports`.

use serde::{Deserialize, Serialize};

use rouse_core::ApplyReport;

/// Максимальное число отчётов в одном пакетном запросе.
pub const MAX_REPORT_BATCH_SIZE: usize = 256;

/// Тело запроса `POST /v1/reports/batch`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReportBatchRequest {
    /// Отчёты агентов в порядке применения.
    pub reports: Vec<ApplyReport>,
}

impl ReportBatchRequest {
    /// Проверяет непустоту пакета, лимит размера и санитизацию каждого отчёта.
    pub fn validate(&self) -> Result<(), String> {
        if self.reports.is_empty() {
            return Err("пакет отчётов не должен быть пустым".to_owned());
        }
        if self.reports.len() > MAX_REPORT_BATCH_SIZE {
            return Err(format!(
                "пакет содержит {} отчётов при максимуме {MAX_REPORT_BATCH_SIZE}",
                self.reports.len()
            ));
        }
        for report in &self.reports {
            report.validate().map_err(|err| err.to_string())?;
        }
        Ok(())
    }
}

/// Ответ Control на пакетный запрос отчётов.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReportBatchResponse {
    /// Число принятых отчётов.
    pub accepted: usize,
}

#[cfg(test)]
mod tests {
    use super::*;
    use rouse_core::{ApplyState, BundleHash, Generation};

    fn sample_report() -> ApplyReport {
        ApplyReport {
            agent_id: "agent-1".to_owned(),
            cohort: "canary".to_owned(),
            generation: Generation(2),
            bundle_hash: BundleHash::compute(b"v2"),
            state: ApplyState::Validated,
            active_generation: Generation(1),
            active_hash: BundleHash::compute(b"v1"),
            detail: None,
            observed_at_unix_ms: 1,
        }
    }

    #[test]
    fn batch_rejects_empty_and_oversized_requests() {
        assert!(
            ReportBatchRequest {
                reports: vec![sample_report()]
            }
            .validate()
            .is_ok()
        );
        assert!(
            ReportBatchRequest {
                reports: Vec::new()
            }
            .validate()
            .is_err()
        );
        assert!(
            ReportBatchRequest {
                reports: vec![sample_report(); MAX_REPORT_BATCH_SIZE + 1]
            }
            .validate()
            .is_err()
        );
    }
}
