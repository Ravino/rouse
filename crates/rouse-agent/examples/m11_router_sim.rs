//! Пример M11: симуляция неоднородного кластера 30/70 (3 мощных узла против 7 слабых)
//! с адаптивными весами и со статическими равными весами.
//!
//! Запуск:
//! `cargo run -p rouse-agent --example m11_router_sim --features clickhouse`

use rouse_agent::router::sim::{ClusterSimConfig, run_cluster_simulation};

#[tokio::main(flavor = "multi_thread")]
async fn main() {
    let cfg = ClusterSimConfig::default();
    println!(
        "Симуляция M11: {} мощных узла + {} слабых, прогрев {} + замер {} батчей",
        cfg.strong_nodes, cfg.weak_nodes, cfg.warmup_batches, cfg.measure_batches,
    );
    let adaptive = run_cluster_simulation(cfg.clone(), true).await;
    let static_base = run_cluster_simulation(cfg, false).await;
    println!("{}", adaptive.summary());
    for node in &adaptive.nodes {
        println!(
            "  {} strong={} dispatch={} share={:.2}% weight={:.2} ewma_ns_per_mib={:.0}",
            node.origin,
            node.is_strong,
            node.dispatched,
            node.byte_share * 100.0,
            node.effective_weight,
            node.ewma_ns_per_mib,
        );
    }
    println!("{}", static_base.summary());
}
