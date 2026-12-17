use serde::{Deserialize, Serialize};

use crate::error::BalanceError;

/// Результат одной попытки отправки на узел для локальной EWMA-статистики.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RequestOutcome {
    /// Успешная доставка.
    Success {
        /// Время обслуживания запроса в наносекундах.
        service_ns: u64,
        /// Число переданных байт.
        bytes: u64,
        /// Задержка в очереди до начала обслуживания в наносекундах.
        queue_delay_ns: u64,
    },
    /// Временный или транспортный сбой узла.
    Failure,
}

/// Параметры адаптивной балансировки неоднородных узлов (ADR-0003, раздел 5).
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct BalancePolicy {
    /// Минимум наблюдений до включения адаптации (иначе действует статический вес).
    pub min_samples: u32,
    /// Нижняя граница мультипликатора ёмкости.
    pub min_capacity_multiplier: f64,
    /// Верхняя граница мультипликатора ёмкости.
    pub max_capacity_multiplier: f64,
    /// Коэффициент сглаживания EWMA `(0, 1]`.
    pub ewma_alpha: f64,
}

impl Default for BalancePolicy {
    fn default() -> Self {
        Self {
            min_samples: 8,
            min_capacity_multiplier: 0.1,
            max_capacity_multiplier: 4.0,
            ewma_alpha: 0.2,
        }
    }
}

impl BalancePolicy {
    /// Проверяет конечность, неотрицательность множителей, порядок `min <= max` и `alpha`.
    pub fn validate(&self) -> Result<(), BalanceError> {
        if !self.min_capacity_multiplier.is_finite()
            || !self.max_capacity_multiplier.is_finite()
            || self.min_capacity_multiplier < 0.0
            || self.max_capacity_multiplier < 0.0
        {
            return Err(BalanceError::InvalidMultiplier);
        }
        if self.min_capacity_multiplier > self.max_capacity_multiplier {
            return Err(BalanceError::InvalidMultiplierRange {
                min: self.min_capacity_multiplier,
                max: self.max_capacity_multiplier,
            });
        }
        if !self.ewma_alpha.is_finite() || self.ewma_alpha <= 0.0 || self.ewma_alpha > 1.0 {
            return Err(BalanceError::InvalidAlpha(self.ewma_alpha));
        }
        Ok(())
    }
}

/// Скользящая статистика одного origin без изменения доменной модели ClickHouse.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct NodeStats {
    /// Число завершённых наблюдений.
    pub samples: u32,
    /// Текущее число запросов в полёте.
    pub in_flight: u32,
    /// Текущая глубина локальной очереди узла.
    pub queue_depth: u32,
    /// EWMA доли успешных запросов `[0, 1]`.
    pub ewma_success: f64,
    /// EWMA стоимости обслуживания в наносекундах на MiB.
    pub ewma_service_ns_per_mib: f64,
    /// EWMA полезной пропускной способности в байтах/с.
    pub ewma_goodput_bps: f64,
    /// EWMA задержки очереди в наносекундах.
    pub ewma_queue_delay_ns: f64,
    /// Открыт ли circuit breaker (узел временно исключён).
    pub circuit_open: bool,
}

impl Default for NodeStats {
    fn default() -> Self {
        Self {
            samples: 0,
            in_flight: 0,
            queue_depth: 0,
            ewma_success: 1.0,
            ewma_service_ns_per_mib: 0.0,
            ewma_goodput_bps: 0.0,
            ewma_queue_delay_ns: 0.0,
            circuit_open: false,
        }
    }
}

impl NodeStats {
    /// Обновляет EWMA по итогам одного запроса. Значения всегда конечны и неотрицательны.
    pub fn record(&mut self, outcome: RequestOutcome, alpha: f64) {
        let alpha = if alpha.is_finite() {
            alpha.clamp(0.001, 1.0)
        } else {
            0.2
        };
        let first = self.samples == 0;
        self.samples = self.samples.saturating_add(1);
        let success = match outcome {
            RequestOutcome::Success { .. } => 1.0,
            RequestOutcome::Failure => 0.0,
        };
        self.ewma_success = blend(self.ewma_success, success, alpha, first);

        if let RequestOutcome::Success {
            service_ns,
            bytes,
            queue_delay_ns,
        } = outcome
        {
            let mib_ns = (service_ns as f64 * 1_048_576.0 / bytes.max(1) as f64).max(1.0);
            let secs = (service_ns as f64 / 1e9).max(1e-9);
            let bps = bytes as f64 / secs;
            self.ewma_service_ns_per_mib =
                blend(self.ewma_service_ns_per_mib, mib_ns, alpha, first);
            self.ewma_goodput_bps = blend(self.ewma_goodput_bps, bps, alpha, first);
            self.ewma_queue_delay_ns = blend(
                self.ewma_queue_delay_ns,
                queue_delay_ns as f64,
                alpha,
                first,
            );
        }
    }
}

fn blend(current: f64, sample: f64, alpha: f64, first: bool) -> f64 {
    let value = if first || current <= 0.0 {
        sample
    } else {
        (1.0 - alpha) * current + alpha * sample
    };
    if value.is_finite() {
        value.max(0.0)
    } else {
        sample
    }
}

/// Локальная оценка узла: статический вес + динамическая статистика.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct NodeFeedback {
    /// Идентификатор origin (адрес реплики).
    pub origin: String,
    /// Априорный вес из конфигурации.
    pub static_weight: u32,
    /// Измеренная статистика.
    pub stats: NodeStats,
}

impl NodeFeedback {
    /// Вычисляет эффективный вес:
    /// `static_weight * bounded_capacity_multiplier * health_multiplier`.
    ///
    /// При недостатке наблюдений или невалидной политике возвращает статический вес
    /// (никогда не паникует на `NaN` / `min > max`); при открытом circuit breaker — `0.0`.
    pub fn effective_weight(
        &self,
        policy: &BalancePolicy,
        median_service_ns_per_mib: Option<f64>,
    ) -> f64 {
        if self.stats.circuit_open {
            return 0.0;
        }
        let base = f64::from(self.static_weight);
        if policy.validate().is_err()
            || self.stats.samples < policy.min_samples
            || !self.stats.ewma_service_ns_per_mib.is_finite()
            || self.stats.ewma_service_ns_per_mib <= 0.0
        {
            return base;
        }
        let capacity = match median_service_ns_per_mib {
            Some(median) if median.is_finite() && median > 0.0 => {
                (median / self.stats.ewma_service_ns_per_mib).clamp(
                    policy.min_capacity_multiplier,
                    policy.max_capacity_multiplier,
                )
            }
            _ => 1.0,
        };
        let health = if self.stats.ewma_success.is_finite() {
            self.stats.ewma_success.clamp(0.0, 1.0)
        } else {
            1.0
        };
        base * capacity * health
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn adapts_to_heterogeneous_nodes_and_recovers() {
        let policy = BalancePolicy::default();
        let mut strong = NodeFeedback {
            origin: "strong:8123".to_owned(),
            static_weight: 10,
            stats: NodeStats::default(),
        };
        let mut weak = NodeFeedback {
            origin: "weak:8123".to_owned(),
            static_weight: 10,
            stats: NodeStats::default(),
        };
        assert_eq!(strong.effective_weight(&policy, Some(1_000_000.0)), 10.0);

        for _ in 0..20 {
            strong.stats.record(
                RequestOutcome::Success {
                    service_ns: 10_000_000,
                    bytes: 1_048_576,
                    queue_delay_ns: 100,
                },
                policy.ewma_alpha,
            );
            weak.stats.record(
                RequestOutcome::Success {
                    service_ns: 100_000_000,
                    bytes: 1_048_576,
                    queue_delay_ns: 50_000_000,
                },
                policy.ewma_alpha,
            );
        }
        // Медиана кластера — 20 мс/ MiB: сильный узел (10 мс) получает 2x к статическому весу,
        // слабый (100 мс) — 0.2x; отношение весов равно отношению ёмкостей (10:1).
        let median = 20_000_000.0;
        let w_strong = strong.effective_weight(&policy, Some(median));
        let w_weak = weak.effective_weight(&policy, Some(median));
        assert!((w_strong - 20.0).abs() < 1e-9, "strong={w_strong}");
        assert!((w_weak - 2.0).abs() < 1e-9, "weak={w_weak}");
        assert!(w_strong / w_weak >= 9.99 && w_strong / w_weak <= 10.01);
        // При отклонении от медианы в 10 раз мультипликатор ограничен сверху 4.0.
        assert!((strong.effective_weight(&policy, Some(100_000_000.0)) - 40.0).abs() < 1e-9);

        weak.stats.circuit_open = true;
        assert_eq!(weak.effective_weight(&policy, Some(median)), 0.0);
        weak.stats.circuit_open = false;
        weak.stats.ewma_success = 0.0;
        assert_eq!(weak.effective_weight(&policy, Some(median)), 0.0);
    }

    #[test]
    fn ewma_handles_zero_bytes_and_nan_inputs() {
        let mut stats = NodeStats::default();
        stats.record(
            RequestOutcome::Success {
                service_ns: 0,
                bytes: 0,
                queue_delay_ns: 0,
            },
            f64::NAN,
        );
        assert!(stats.ewma_service_ns_per_mib.is_finite());
        assert!(stats.ewma_service_ns_per_mib >= 1.0);
        stats.record(RequestOutcome::Failure, 0.5);
        assert!(stats.ewma_success > 0.0 && stats.ewma_success < 1.0);
    }

    #[test]
    fn balance_policy_rejects_inverted_range_and_non_finite_values() {
        let valid = BalancePolicy::default();
        assert!(valid.validate().is_ok());
        assert!(matches!(
            BalancePolicy {
                min_capacity_multiplier: 5.0,
                max_capacity_multiplier: 2.0,
                ..valid
            }
            .validate(),
            Err(BalanceError::InvalidMultiplierRange { .. })
        ));
        for bad in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY, -0.1] {
            assert!(
                BalancePolicy {
                    min_capacity_multiplier: bad,
                    ..valid
                }
                .validate()
                .is_err(),
                "min={bad}"
            );
            assert!(
                BalancePolicy {
                    max_capacity_multiplier: bad,
                    ..valid
                }
                .validate()
                .is_err(),
                "max={bad}"
            );
        }
        for bad_alpha in [f64::NAN, 0.0, -0.5, 1.5, f64::INFINITY] {
            assert!(
                BalancePolicy {
                    ewma_alpha: bad_alpha,
                    ..valid
                }
                .validate()
                .is_err()
            );
        }
    }

    #[test]
    fn effective_weight_never_panics_on_invalid_programmatic_policy_or_stats() {
        let mut node = NodeFeedback {
            origin: "n1:8123".to_owned(),
            static_weight: 7,
            stats: NodeStats::default(),
        };
        node.stats.record(
            RequestOutcome::Success {
                service_ns: 10_000_000,
                bytes: 1_048_576,
                queue_delay_ns: 0,
            },
            0.2,
        );
        let inverted = BalancePolicy {
            min_capacity_multiplier: 4.0,
            max_capacity_multiplier: 0.5,
            ..BalancePolicy::default()
        };
        assert_eq!(node.effective_weight(&inverted, Some(10_000_000.0)), 7.0);

        let nan_policy = BalancePolicy {
            min_capacity_multiplier: f64::NAN,
            max_capacity_multiplier: f64::INFINITY,
            ..BalancePolicy::default()
        };
        assert_eq!(node.effective_weight(&nan_policy, Some(10_000_000.0)), 7.0);

        node.stats.ewma_service_ns_per_mib = f64::NAN;
        assert_eq!(
            node.effective_weight(&BalancePolicy::default(), Some(10_000_000.0)),
            7.0
        );
        node.stats.ewma_service_ns_per_mib = 10_000_000.0;
        node.stats.ewma_success = f64::NAN;
        let weight = node.effective_weight(&BalancePolicy::default(), Some(10_000_000.0));
        assert!(weight.is_finite() && weight >= 0.0);
    }
}
