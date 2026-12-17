//! Взвешенный выбор реплики внутри пула: Smooth Weighted Round-Robin (SWRR),
//! overflow на свободные узлы при занятом семафоре и jittered exploration.

use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use rouse_core::{BalancePolicy, PoolConfig};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use super::RouterConfig;
use super::node::{InFlightGuard, NodeRuntime};

pub(crate) struct PoolRuntime {
    pub stream: String,
    pub pool_id: String,
    pub config: PoolConfig,
    pub nodes: Vec<std::sync::Arc<NodeRuntime>>,
    swrr: Mutex<SwrrState>,
    rng: AtomicU64,
}

struct SwrrState {
    current: Vec<f64>,
    rr_cursor: usize,
}

impl PoolRuntime {
    pub fn new(
        stream: String,
        pool_id: String,
        config: PoolConfig,
        nodes: Vec<std::sync::Arc<NodeRuntime>>,
        seed: u64,
    ) -> Self {
        let len = nodes.len();
        Self {
            stream,
            pool_id,
            config,
            nodes,
            swrr: Mutex::new(SwrrState {
                current: vec![0.0; len],
                rr_cursor: 0,
            }),
            rng: AtomicU64::new(seed.max(1)),
        }
    }

    /// Ранжирует узлы пула: первым идёт выбранный SWRR/пробный узел, далее кандидаты на overflow.
    pub fn rank_candidates(
        &self,
        balance: &BalancePolicy,
        hysteresis: &super::node::WeightHysteresis,
        exploration_rate: f64,
    ) -> Vec<usize> {
        let now = Instant::now();
        let mut costs: Vec<f64> = self
            .nodes
            .iter()
            .filter_map(|node| node.is_available_for_median(now, balance.min_samples))
            .collect();
        let median = if costs.len() >= 2 {
            costs.sort_by(f64::total_cmp);
            let mid = costs.len() / 2;
            if costs.len().is_multiple_of(2) {
                Some((costs[mid - 1] + costs[mid]) * 0.5)
            } else {
                Some(costs[mid])
            }
        } else {
            None
        };
        for node in &self.nodes {
            node.update_weights(balance, median, hysteresis);
        }

        let available: Vec<usize> = self
            .nodes
            .iter()
            .enumerate()
            .filter(|(_, node)| node.is_available(now))
            .map(|(i, _)| i)
            .collect();
        let unavailable: Vec<usize> = (0..self.nodes.len())
            .filter(|i| !available.contains(i))
            .collect();
        if available.is_empty() {
            return unavailable;
        }

        let mut order = self.swrr_order(&available);
        let rate = exploration_rate.clamp(0.0, 1.0);
        if rate > 0.0 {
            let roll = self.next_unit_f64();
            if roll < rate && available.len() > 1 {
                let idx = (self.next_u64() as usize) % available.len();
                let chosen = available[idx];
                order.retain(|&i| i != chosen);
                order.insert(0, chosen);
            }
        }
        if let Some(&first) = order.first() {
            self.nodes[first].selections.fetch_add(1, Ordering::Relaxed);
        }
        order.extend(unavailable);
        order
    }

    fn swrr_order(&self, available: &[usize]) -> Vec<usize> {
        let weights: Vec<f64> = available
            .iter()
            .map(|&i| self.nodes[i].applied_weight())
            .collect();
        let total: f64 = weights.iter().sum();
        let mut swrr = self.swrr.lock().unwrap_or_else(|e| e.into_inner());
        let n = self.nodes.len();
        let start = swrr.rr_cursor % n.max(1);
        if total <= 0.0 || !total.is_finite() {
            // Все веса обнулились (например, ewma_success = 0): равномерный обход без паники.
            return (0..available.len())
                .map(|k| available[(start + k) % available.len()])
                .collect();
        }
        for (&idx, &weight) in available.iter().zip(weights.iter()) {
            swrr.current[idx] += weight;
        }
        let best_pos = (0..available.len())
            .max_by(|&a, &b| {
                let wa = swrr.current[available[a]];
                let wb = swrr.current[available[b]];
                // При равенстве current_weight выбираем узел, ближайший к курсору обхода.
                let tie_a = (available[a] + n - start) % n;
                let tie_b = (available[b] + n - start) % n;
                wa.total_cmp(&wb).then_with(|| tie_b.cmp(&tie_a))
            })
            .unwrap_or(0);
        let best_idx = available[best_pos];
        swrr.current[best_idx] -= total;
        swrr.rr_cursor = (best_idx + 1) % n;

        let mut ordered: Vec<usize> = Vec::with_capacity(available.len());
        ordered.push(best_idx);
        let mut rest: Vec<usize> = available
            .iter()
            .copied()
            .filter(|&i| i != best_idx)
            .collect();
        rest.sort_by(|&a, &b| {
            let tie_a = (a + n - start) % n;
            let tie_b = (b + n - start) % n;
            swrr.current[b]
                .total_cmp(&swrr.current[a])
                .then_with(|| tie_a.cmp(&tie_b))
        });
        ordered.extend(rest);
        ordered
    }

    pub fn next_u64(&self) -> u64 {
        // SplitMix64: дешёвый локальный PRNG без блокировок и внешних зависимостей.
        let mut z = self
            .rng
            .fetch_add(0x9E37_79B9_7F4A_7C15, Ordering::Relaxed)
            .wrapping_add(0x9E37_79B9_7F4A_7C15);
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    pub fn next_unit_f64(&self) -> f64 {
        ((self.next_u64() >> 11) as f64) / ((1u64 << 53) as f64)
    }

    /// Выбирает узел и захватывает слот: сначала мгновенно у любого свободного узла пула,
    /// затем — через bounded-очередь первого доступного кандидата.
    pub async fn acquire(
        &self,
        config: &RouterConfig,
        cancel: &CancellationToken,
    ) -> Option<InFlightGuard> {
        let order =
            self.rank_candidates(&config.balance, &config.hysteresis, config.exploration_rate);
        let try_count = if config.allow_pool_overflow {
            order.len()
        } else {
            1
        };
        for &idx in order.iter().take(try_count) {
            if let Some(guard) = self.nodes[idx].try_acquire(Instant::now()) {
                return Some(guard);
            }
        }
        let deadline = Instant::now() + config.queue_wait_timeout;
        for &idx in order.iter().take(try_count) {
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                break;
            }
            if let Some(guard) = self.nodes[idx].acquire_queued(remaining, cancel).await {
                return Some(guard);
            }
        }
        None
    }

    pub fn pool_retry_after(&self, config: &RouterConfig) -> Duration {
        config.pool_retry_after.max(Duration::from_millis(1))
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use rouse_core::DeliveryAck;

    use super::*;
    use crate::egress::{Egress, EgressBatch, EgressError};

    struct StubEgress;

    impl Egress for StubEgress {
        async fn send(&self, batch: EgressBatch) -> Result<DeliveryAck, EgressError> {
            Ok(DeliveryAck::delivered(batch.metadata.batch_id, 1))
        }
    }

    #[test]
    fn swrr_distributes_traffic_proportionally_and_smoothly() {
        let pool_cfg = PoolConfig {
            replicas: Vec::new(),
            compression: rouse_core::Compression::None,
            max_in_flight: 8,
        };
        let nodes = vec![
            Arc::new(NodeRuntime::new(
                "strong".into(),
                30,
                8,
                2,
                Arc::new(StubEgress),
                Default::default(),
            )),
            Arc::new(NodeRuntime::new(
                "weak".into(),
                10,
                8,
                2,
                Arc::new(StubEgress),
                Default::default(),
            )),
        ];
        let pool = PoolRuntime::new("db.t".into(), "p".into(), pool_cfg, nodes, 42);
        let mut counts = [0usize; 2];
        let mut sequence = Vec::new();
        for _ in 0..40 {
            let order = pool.rank_candidates(&BalancePolicy::default(), &Default::default(), 0.0);
            counts[order[0]] += 1;
            sequence.push(order[0]);
        }
        assert_eq!(counts, [30, 10]);
        // SWRR не даёт длинных серий: в каждых четырёх выборах есть слабый узел.
        assert!(sequence.windows(4).all(|w| w.contains(&1)));
    }
}
