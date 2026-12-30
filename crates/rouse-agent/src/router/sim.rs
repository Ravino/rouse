//! Детерминированный симулятор неоднородного кластера 30/70.
//!
//! 30% узлов имеют в 5 раз меньшую стоимость обслуживания MiB (больше ёмкость), 70% — слабые,
//! но все узлы имеют одинаковый статический вес. Батчи поступают по открытому расписанию
//! (Poisson-like с джиттером) с интенсивностью выше ёмкости равномерного распределения,
//! но ниже суммарной ёмкости кластера. Симулятор измеряет сходимость доли трафика к ёмкости,
//! goodput, p50/p99 латентности, глубину очереди слабых узлов и стабильность весов.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use rouse_core::{
    BundleHash, Compression, DeliveryAck, Generation, PoolConfig, ReplicaConfig, RouteSnapshot,
    RouteTarget, RuntimeSnapshot, SchemaSnapshot, ShardPolicy, SnapshotStore, StreamRoute,
};
use tokio::sync::Semaphore;
use tokio::time::{Instant, sleep};

use super::{ReplicaClientFactory, Router, RouterConfig};

/// Параметры симуляции кластера 30/70.
#[derive(Debug, Clone)]
pub struct ClusterSimConfig {
    /// Число мощных узлов (30%).
    pub strong_nodes: usize,
    /// Число слабых узлов (70%).
    pub weak_nodes: usize,
    /// Стоимость обслуживания MiB на мощном узле (нс).
    pub strong_ns_per_mib: u64,
    /// Стоимость обслуживания MiB на слабом узле (нс).
    pub weak_ns_per_mib: u64,
    /// Размер одного батча в байтах.
    pub batch_bytes: usize,
    /// Лимит параллелизма на узел.
    pub max_in_flight: usize,
    /// Ёмкость очереди ожидания на узел.
    pub max_queued_per_node: usize,
    /// Интенсивность поступления батчей (батчей/с).
    pub arrival_rate_bps: f64,
    /// Число батчей на прогрев EWMA.
    pub warmup_batches: usize,
    /// Число батчей в измеряемой фазе.
    pub measure_batches: usize,
}

impl Default for ClusterSimConfig {
    fn default() -> Self {
        Self {
            strong_nodes: 3,
            weak_nodes: 7,
            strong_ns_per_mib: 5_000_000,
            weak_ns_per_mib: 25_000_000,
            batch_bytes: 4 * 1024 * 1024,
            max_in_flight: 2,
            max_queued_per_node: 4,
            // При блоке 4 МиБ и max_in_flight=2 ёмкость 3 сильных узлов = 300/с, 7 слабых = 140/с.
            // Равные веса отправляют 70% от 350 = 245/с на слабые (предел 140/с), вызывая очередь.
            arrival_rate_bps: 250.0,
            warmup_batches: 3_000,
            measure_batches: 4_500,
        }
    }
}

/// Статистика одного узла в итоговом отчёте.
#[derive(Debug, Clone)]
pub struct SimNodeReport {
    /// Адрес узла.
    pub origin: String,
    /// Принадлежит ли узел к мощным (30%).
    pub is_strong: bool,
    /// Число решений маршрутизатора в пользу узла (включая повторные попытки).
    pub dispatched: u64,
    /// Число доставленных батчей.
    pub delivered: u64,
    /// Доля принятых байт среди всех узлов пула.
    pub byte_share: f64,
    /// Итоговая EWMA стоимости обслуживания (нс/MiB).
    pub ewma_ns_per_mib: f64,
    /// Итоговый применяемый вес.
    pub effective_weight: f64,
    /// Максимальная наблюдаемая глубина очереди узла.
    pub max_queue_depth: u32,
    /// Коэффициент вариации веса после прогрева (anti-flapping).
    pub post_warmup_weight_cv: f64,
}

/// Итоговый отчёт симуляции.
#[derive(Debug, Clone)]
pub struct ClusterSimReport {
    /// Включена ли адаптация весов.
    pub adaptive: bool,
    /// Доля байт, доставленных мощными узлами (30% узлов).
    pub strong_byte_share: f64,
    /// Доля решений маршрутизатора в пользу мощных узлов.
    pub strong_dispatch_share: f64,
    /// Достигнутая пропускная способность (батчей/с) в измеряемой фазе.
    pub goodput_bps: f64,
    /// Число отказов `Backpressure` от перегруженных узлов.
    pub backpressure_events: u64,
    /// p50 сквозной латентности батча в измеряемой фазе (нс).
    pub p50_latency_ns: u64,
    /// p99 сквозной латентности батча в измеряемой фазе (нс).
    pub p99_latency_ns: u64,
    /// Максимальная глубина очереди на слабых узлах.
    pub max_weak_queue_depth: u32,
    /// Максимальный коэффициент вариации весов после прогрева.
    pub max_weight_cv: f64,
    /// Статистика по узлам.
    pub nodes: Vec<SimNodeReport>,
}

impl ClusterSimReport {
    /// Краткое текстовое резюме для логов и CLI-примера.
    pub fn summary(&self) -> String {
        format!(
            "adaptive={} strong_bytes={:.2}% strong_dispatch={:.2}% goodput={:.1}/s bp={} p50={:.2}ms p99={:.2}ms max_weak_queue={} max_weight_cv={:.4}",
            self.adaptive,
            self.strong_byte_share * 100.0,
            self.strong_dispatch_share * 100.0,
            self.goodput_bps,
            self.backpressure_events,
            self.p50_latency_ns as f64 / 1e6,
            self.p99_latency_ns as f64 / 1e6,
            self.max_weak_queue_depth,
            self.max_weight_cv,
        )
    }
}

struct SimNodeClient {
    cost_ns_per_mib: u64,
    delivered: AtomicU64,
    bytes: AtomicU64,
    rng: AtomicU64,
}

impl crate::router::DynEgress for SimNodeClient {
    fn send_boxed<'a>(
        &'a self,
        batch: crate::egress::EgressBatch,
    ) -> std::pin::Pin<
        Box<
            dyn std::future::Future<Output = Result<DeliveryAck, crate::egress::EgressError>>
                + Send
                + 'a,
        >,
    > {
        Box::pin(async move {
            let mib = batch.payload.len() as f64 / 1_048_576.0;
            let mut z = self
                .rng
                .fetch_add(0x9E37_79B9_7F4A_7C15, Ordering::Relaxed)
                .wrapping_add(0x9E37_79B9_7F4A_7C15);
            z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
            z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
            let jitter_permille = 900 + ((z ^ (z >> 31)) % 200);
            let service_ns = (self.cost_ns_per_mib as f64 * mib) as u64;
            let service = Duration::from_nanos(service_ns.saturating_mul(jitter_permille) / 1000);
            sleep(service).await;
            self.delivered.fetch_add(1, Ordering::Relaxed);
            self.bytes
                .fetch_add(batch.payload.len() as u64, Ordering::Relaxed);
            Ok(DeliveryAck::delivered(batch.metadata.batch_id, 1))
        })
    }
}

fn make_batch(payload: bytes::Bytes, attempt: u32) -> crate::egress::EgressBatch {
    let batch_bytes = payload.len();
    crate::egress::EgressBatch::new(
        rouse_core::BatchMetadata {
            batch_id: rouse_core::BatchId::new(),
            bundle_hash: BundleHash::ZERO,
            schema_id: rouse_core::SchemaId(1),
            schema_generation: Generation::INITIAL,
            route_generation: Generation::INITIAL,
            stream: "db.events".into(),
            target: RouteTarget::DefaultPool,
            format: rouse_core::PayloadFormat::Native,
            compression: Compression::None,
            row_count: 1,
            uncompressed_bytes: batch_bytes as u64,
            created_at_unix_ms: 1,
            pinned_route: None,
        },
        payload,
        attempt,
        crate::egress::EgressTarget::DirectHttp,
    )
}

/// Запускает симуляцию кластера 30/70 и возвращает агрегированный отчёт.
pub async fn run_cluster_simulation(cfg: ClusterSimConfig, adaptive: bool) -> ClusterSimReport {
    let total = cfg.strong_nodes + cfg.weak_nodes;
    let replicas: Vec<ReplicaConfig> = (0..total)
        .map(|i| ReplicaConfig {
            endpoint: if i < cfg.strong_nodes {
                format!("http://strong-{i}:8123")
            } else {
                format!("http://weak-{}:8123", i - cfg.strong_nodes)
            },
            weight: 10,
        })
        .collect();
    let snapshot = RuntimeSnapshot {
        generation: Generation::INITIAL,
        bundle_hash: BundleHash::ZERO,
        routes: RouteSnapshot {
            generation: Generation::INITIAL,
            streams: BTreeMap::from([(
                "db.events".to_owned(),
                StreamRoute {
                    storage: rouse_core::StorageBackend::Disk,
                    push_schema: None,
                    default_pool: "cluster".to_owned(),
                    policy: ShardPolicy::Explicit,
                    shards: BTreeMap::new(),
                    pools: BTreeMap::from([(
                        "cluster".to_owned(),
                        PoolConfig {
                            replicas,
                            compression: Compression::None,
                            max_in_flight: cfg.max_in_flight,
                        },
                    )]),
                    max_outbox_bytes: None,
                    max_pending_batches: None,
                    schema_validation: false,
                    batching: None,
                    durability: None,
                },
            )]),
        },
        schemas: SchemaSnapshot {
            generation: Generation::INITIAL,
            schemas: BTreeMap::new(),
        },
        transforms: Vec::new(),
        created_at_unix_ms: 0,
    };
    let store = Arc::new(SnapshotStore::new(snapshot));
    let clients: Arc<Mutex<Vec<Arc<SimNodeClient>>>> = Arc::new(Mutex::new(Vec::new()));
    let factory_clients = Arc::clone(&clients);
    let strong_cost = cfg.strong_ns_per_mib;
    let weak_cost = cfg.weak_ns_per_mib;
    let factory: Arc<ReplicaClientFactory> = Arc::new(move |replica, _| {
        let is_strong = replica.endpoint.contains("strong-");
        let client = Arc::new(SimNodeClient {
            cost_ns_per_mib: if is_strong { strong_cost } else { weak_cost },
            delivered: AtomicU64::new(0),
            bytes: AtomicU64::new(0),
            rng: AtomicU64::new(replica.weight as u64 + replica.endpoint.len() as u64),
        });
        factory_clients.lock().unwrap().push(Arc::clone(&client));
        Ok(client)
    });
    let mut router_cfg = RouterConfig {
        max_queued_per_node: cfg.max_queued_per_node,
        queue_wait_timeout: Duration::from_millis(2),
        pool_retry_after: Duration::from_millis(1),
        allow_pool_overflow: false,
        ..Default::default()
    };
    if !adaptive {
        router_cfg.balance.min_samples = u32::MAX;
        router_cfg.exploration_rate = 0.0;
    }
    let router = Arc::new(Router::with_client_factory(store, router_cfg, factory));
    let handle = router
        .resolve("db.events", RouteTarget::DefaultPool, None)
        .unwrap();

    let total_batches = cfg.warmup_batches + cfg.measure_batches;
    let warmup_limit = cfg.warmup_batches as u64;
    let latencies: Arc<Mutex<Vec<u64>>> = Arc::new(Mutex::new(Vec::new()));
    let backpressure_events = Arc::new(AtomicU64::new(0));
    let measure_start = Arc::new(tokio::sync::Mutex::new(None));
    let measure_end = Arc::new(tokio::sync::Mutex::new(None));
    let peak_queues: Arc<Mutex<Vec<u32>>> = Arc::new(Mutex::new(vec![0; total]));
    let weight_history: Arc<Mutex<Vec<Vec<f64>>>> = Arc::new(Mutex::new(vec![Vec::new(); total]));
    let in_flight_cap = Arc::new(Semaphore::new(8192));
    let shared_payload = bytes::Bytes::from(vec![0u8; cfg.batch_bytes]);
    let mut tasks = Vec::new();

    let tick = Duration::from_secs_f64(1.0 / cfg.arrival_rate_bps);
    let mut arrival_jitter = 7u64;
    for seq in 0..total_batches as u64 {
        // Детерминированный джиттер интервалов поступления в диапазоне [0.5, 1.5).
        arrival_jitter = arrival_jitter
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        let factor = 0.5 + ((arrival_jitter >> 32) as f64 / (u32::MAX as f64 + 1.0));
        sleep(tick.mul_f64(factor)).await;

        let permit = in_flight_cap.clone().acquire_owned().await.unwrap();
        let router = Arc::clone(&router);
        let handle = handle.clone();
        let payload = shared_payload.clone();
        let latencies = Arc::clone(&latencies);
        let backpressure_events = Arc::clone(&backpressure_events);
        let measure_start = Arc::clone(&measure_start);
        let measure_end = Arc::clone(&measure_end);
        let peak_queues = Arc::clone(&peak_queues);
        let weight_history = Arc::clone(&weight_history);
        tasks.push(tokio::spawn(async move {
            let _permit = permit;
            let start = Instant::now();
            let mut bp = 0u64;
            loop {
                match router
                    .send(&handle, make_batch(payload.clone(), bp.min(1) as u32))
                    .await
                {
                    Ok(_) => break,
                    Err(crate::egress::EgressError::Backpressure { retry_after, .. }) => {
                        bp += 1;
                        sleep(retry_after).await;
                    }
                    Err(err) => panic!("симуляция: неожиданная ошибка доставки: {err}"),
                }
            }
            let elapsed = start.elapsed().as_nanos() as u64;
            backpressure_events.fetch_add(bp, Ordering::Relaxed);
            let snap = router.metrics_snapshot();
            {
                let mut peaks = peak_queues.lock().unwrap();
                for (i, node) in snap.pools[0].replicas.iter().enumerate() {
                    if node.queue_depth > peaks[i] {
                        peaks[i] = node.queue_depth;
                    }
                }
            }
            if seq >= warmup_limit {
                let mut first = measure_start.lock().await;
                if first.is_none() {
                    *first = Some(start);
                }
                drop(first);
                *measure_end.lock().await = Some(Instant::now());
                if seq % 50 == 0 {
                    let mut hist = weight_history.lock().unwrap();
                    for (i, node) in snap.pools[0].replicas.iter().enumerate() {
                        hist[i].push(node.effective_weight);
                    }
                }
                latencies.lock().unwrap().push(elapsed);
            }
        }));
    }
    for task in tasks {
        task.await.unwrap();
    }

    let end = *measure_end.lock().await;
    let window = measure_start.lock().await.map_or(
        cfg.measure_batches as f64 / cfg.arrival_rate_bps,
        |start| {
            let arrivals_span = cfg.measure_batches as f64 / cfg.arrival_rate_bps;
            let last_arrival = start + Duration::from_secs_f64(arrivals_span);
            let end = end.unwrap_or(last_arrival);
            let tail = end.saturating_duration_since(last_arrival).as_secs_f64();
            // Окно поступления плюс неизбежный хвост последнего батча (не ретраи всей фазы).
            arrivals_span + tail.min(1.0)
        },
    );
    let clients = clients.lock().unwrap();
    let total_bytes: u64 = clients
        .iter()
        .map(|c| c.bytes.load(Ordering::Relaxed))
        .sum();
    let strong_bytes: u64 = clients
        .iter()
        .take(cfg.strong_nodes)
        .map(|c| c.bytes.load(Ordering::Relaxed))
        .sum();
    let snap = router.metrics_snapshot();
    let total_dispatched: u64 = snap.pools[0]
        .replicas
        .iter()
        .map(|n| n.selections_total)
        .sum();
    let strong_dispatched: u64 = snap.pools[0]
        .replicas
        .iter()
        .take(cfg.strong_nodes)
        .map(|n| n.selections_total)
        .sum();
    let (nodes, max_weak_queue_depth, max_weight_cv) = {
        let peaks = peak_queues.lock().unwrap();
        let hist = weight_history.lock().unwrap();
        let mut nodes = Vec::with_capacity(total);
        let mut max_weak_queue_depth = 0;
        let mut max_weight_cv = 0.0f64;
        for (i, client) in clients.iter().enumerate() {
            let m = &snap.pools[0].replicas[i];
            let is_strong = i < cfg.strong_nodes;
            if !is_strong {
                max_weak_queue_depth = max_weak_queue_depth.max(peaks[i]);
            }
            let samples = &hist[i];
            let cv = if samples.len() >= 2 {
                let mean = samples.iter().sum::<f64>() / samples.len() as f64;
                let var =
                    samples.iter().map(|v| (v - mean).powi(2)).sum::<f64>() / samples.len() as f64;
                if mean > 0.0 { var.sqrt() / mean } else { 0.0 }
            } else {
                0.0
            };
            max_weight_cv = max_weight_cv.max(cv);
            nodes.push(SimNodeReport {
                origin: m.origin.clone(),
                is_strong,
                dispatched: m.selections_total,
                delivered: client.delivered.load(Ordering::Relaxed),
                byte_share: client.bytes.load(Ordering::Relaxed) as f64 / total_bytes.max(1) as f64,
                ewma_ns_per_mib: m.stats.ewma_service_ns_per_mib,
                effective_weight: m.effective_weight,
                max_queue_depth: peaks[i],
                post_warmup_weight_cv: cv,
            });
        }
        (nodes, max_weak_queue_depth, max_weight_cv)
    };
    let mut lats = latencies.lock().unwrap().clone();
    lats.sort_unstable();
    let percentile = |p: usize| -> u64 {
        if lats.is_empty() {
            0
        } else {
            lats[(lats.len() - 1) * p / 100]
        }
    };
    ClusterSimReport {
        adaptive,
        strong_byte_share: strong_bytes as f64 / total_bytes.max(1) as f64,
        strong_dispatch_share: strong_dispatched as f64 / total_dispatched.max(1) as f64,
        goodput_bps: cfg.measure_batches as f64 / window,
        backpressure_events: backpressure_events.load(Ordering::Relaxed),
        p50_latency_ns: percentile(50),
        p99_latency_ns: percentile(99),
        max_weak_queue_depth,
        max_weight_cv,
        nodes,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn cluster_30_70_converges_to_capacity_with_bounded_queues_and_stable_weights() {
        let cfg = ClusterSimConfig::default();
        let adaptive = run_cluster_simulation(cfg.clone(), true).await;
        let static_base = run_cluster_simulation(cfg, false).await;
        println!("{}", adaptive.summary());
        println!("{}", static_base.summary());

        // При ёмкостях 5:1 и 3 мощных узлах их оптимальная доля = 15 / (15 + 7) = 68.2%.
        // Ограничение мультипликатора 4x даёт ~63% вместо ~30% при статических равных весах.
        assert!(
            adaptive.strong_byte_share >= 0.55,
            "мощные узлы должны получать >=55% трафика: {}",
            adaptive.summary()
        );
        assert!(
            adaptive.strong_dispatch_share >= 0.55,
            "адаптивный балансировщик направляет мощным узлам >=55% решений: {}",
            adaptive.summary()
        );
        assert!(
            adaptive.strong_dispatch_share > static_base.strong_dispatch_share + 0.15,
            "адаптация обязана перераспределять решения маршрутизатора: adaptive={} static={}",
            adaptive.strong_dispatch_share,
            static_base.strong_dispatch_share
        );
        assert!(
            adaptive.backpressure_events.saturating_mul(4) < static_base.backpressure_events,
            "адаптация снижает перегрузки минимум в 4 раза: adaptive={} static={}",
            adaptive.backpressure_events,
            static_base.backpressure_events
        );
        assert!(
            adaptive.p50_latency_ns.saturating_mul(2) < static_base.p50_latency_ns,
            "p50 с адаптацией ({}) должен быть минимум вдвое ниже статики ({})",
            adaptive.p50_latency_ns,
            static_base.p50_latency_ns
        );
        assert!(
            adaptive.p99_latency_ns <= static_base.p99_latency_ns,
            "p99 с адаптацией ({}) не должен быть хуже статики ({})",
            adaptive.p99_latency_ns,
            static_base.p99_latency_ns
        );
        assert!(
            adaptive.max_weak_queue_depth <= 4,
            "очередь слабых узлов ограничена: {}",
            adaptive.max_weak_queue_depth
        );
        assert!(
            adaptive.max_weight_cv < 0.25,
            "anti-flapping: веса после прогрева не осциллируют, cv={}",
            adaptive.max_weight_cv
        );
        for node in &adaptive.nodes {
            if node.is_strong {
                assert!((node.ewma_ns_per_mib - 5_000_000.0).abs() < 500_000.0);
                assert!(node.effective_weight > 10.0);
            } else {
                assert!((node.ewma_ns_per_mib - 25_000_000.0).abs() < 2_000_000.0);
            }
        }
    }
}
