//! Churn-стресс реального P2P Swarm M14: 3072 уникальных `PeerId` по TCP/TLS/Yamux.
//!
//! Вынесен в отдельный тестовый бинарь, чтобы измерение RSS процесса (`/proc/self/status`)
//! не включало арены памяти параллельно работающих масштабных тестов.

mod common;

use std::sync::Arc;
use std::time::Duration;

use rouse_core::Generation;

use common::{SharedSource, established_tcp_on_port, sample_bundle, spawn_node, vm_rss_bytes};

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn real_swarm_unique_peer_churn_keeps_connections_and_rss_bounded() {
    let (hash, bytes) = sample_bundle(256 * 1024);
    let source = Arc::new(SharedSource::default());
    source.insert(hash, bytes.clone()).await;
    let (seeder, seeder_addr) = spawn_node("eu-1", Vec::new(), Arc::clone(&source), 1, 128).await;
    let seeder_port = seeder_addr
        .split('/')
        .nth(4)
        .and_then(|p| p.parse::<u16>().ok())
        .expect("tcp port в multiaddr");

    // Прогрев: 64 подключения и отключения.
    for batch in 0..64 {
        let peer = spawn_node(
            "eu-1",
            vec![seeder_addr.clone()],
            Arc::new(SharedSource::default()),
            10_000 + batch,
            32,
        )
        .await
        .0;
        peer.shutdown().await;
    }
    tokio::time::sleep(Duration::from_millis(300)).await;
    let baseline_rss = vm_rss_bytes();

    // Churn: 3072 уникальных PeerId волнами по 48 одновременных подключений.
    const TOTAL_CHURN: u32 = 3072;
    const WAVE: u32 = 48;
    let mut max_observed_conns = 0usize;
    let mut accepted = 0usize;
    for wave_start in (0..TOTAL_CHURN).step_by(WAVE as usize) {
        let mut wave = Vec::new();
        for offset in 0..WAVE {
            let (peer, _) = spawn_node(
                "eu-1",
                vec![seeder_addr.clone()],
                Arc::new(SharedSource::default()),
                20_000 + wave_start + offset,
                32,
            )
            .await;
            peer.node.handle.announce(Generation(1), hash).await.ok();
            wave.push(peer);
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
        max_observed_conns = max_observed_conns.max(established_tcp_on_port(seeder_port));
        for peer in wave {
            peer.shutdown().await;
            accepted += 1;
        }
    }
    tokio::time::sleep(Duration::from_millis(500)).await;
    let after_churn_rss = vm_rss_bytes();

    // После 3072 уникальных PeerId узел обязан продолжать обслуживать 64 активных личера.
    let mut active = Vec::new();
    for idx in 0..64u32 {
        let (peer, _) = spawn_node(
            "eu-1",
            vec![seeder_addr.clone()],
            Arc::new(SharedSource::default()),
            90_000 + idx,
            32,
        )
        .await;
        active.push(peer);
    }
    tokio::time::sleep(Duration::from_millis(300)).await;
    let active_conns = established_tcp_on_port(seeder_port);
    max_observed_conns = max_observed_conns.max(active_conns);
    for peer in &active {
        let got = peer.node.handle.fetch(hash, 1 << 20).await.unwrap();
        assert_eq!(got.len(), bytes.len());
    }
    let final_rss = vm_rss_bytes();

    for peer in active {
        peer.shutdown().await;
    }
    seeder.shutdown().await;

    let growth_mib = (after_churn_rss.saturating_sub(baseline_rss)) / (1024 * 1024);
    let total_growth_mib = final_rss.saturating_sub(baseline_rss) / (1024 * 1024);
    eprintln!(
        "M14 CHURN: уникальных PeerId={accepted}, пик ESTABLISHED на сидере={max_observed_conns}, активных в конце={active_conns}, прирост RSS после churn={growth_mib} MiB, итоговый={total_growth_mib} MiB"
    );
    assert_eq!(accepted, TOTAL_CHURN as usize);
    assert!(
        max_observed_conns <= 64,
        "одновременных соединений на сидере больше лимита 64: {max_observed_conns}"
    );
    assert!(
        growth_mib < 96,
        "прирост RSS после churn {TOTAL_CHURN} пиров превысил 96 MiB: {growth_mib} MiB"
    );
}
