//! Масштабная эмуляция P2P offload M14: иерархия региональных relay и логическая модель 3 млн узлов.
//!
//! 1. `hierarchical_relays_emulation_origin_16_regions_offloads_origin` — 1 origin →
//!    16 региональных relay → 256 живых агентов (16 на регион) с бандлом 8 МиБ.
//! 2. `logical_model_three_million_identities_hierarchical_propagation` — **логическая
//!    симуляционная модель** 3 млн identities (не 3 млн живых процессов): волновое
//!    распространение объявлений и чанков по иерархии с лимитом 64 соединения на relay.

mod common;

use std::sync::Arc;
use std::time::{Duration, Instant};

use common::{
    SharedSource, announce_ready, established_tcp_on_port, sample_bundle, spawn_node, vm_rss_bytes,
};

#[tokio::test(flavor = "multi_thread", worker_threads = 16)]
async fn hierarchical_relays_emulation_origin_16_regions_offloads_origin() {
    const REGIONS: u32 = 16;
    const AGENTS_PER_REGION: u32 = 16;
    let (hash, bytes) = sample_bundle(8 * 1024 * 1024);
    let bundle_len = bytes.len();

    let origin_source = Arc::new(SharedSource::default());
    origin_source.insert(hash, bytes.clone()).await;
    let (origin, origin_addr) =
        spawn_node("global", Vec::new(), Arc::clone(&origin_source), 1, 128).await;

    // 1. Шестнадцать региональных relay забирают бандл у origin по P2P и анонсируют в своих регионах.
    let relay_started = Instant::now();
    let mut relays = Vec::new();
    let mut relay_addrs = Vec::new();
    for region in 0..REGIONS {
        let (relay, addr) = spawn_node(
            &format!("region-{region}"),
            vec![origin_addr.clone()],
            Arc::new(SharedSource::default()),
            100 + region,
            128,
        )
        .await;
        relays.push(relay);
        relay_addrs.push(addr);
    }
    tokio::time::sleep(Duration::from_millis(400)).await;
    let mut relay_fetches = Vec::new();
    for relay in &relays {
        let handle = relay.node.handle.clone();
        relay_fetches.push(tokio::spawn(async move {
            let got = handle.fetch(hash, 64 << 20).await.unwrap();
            assert_eq!(got.len(), bundle_len);
        }));
    }
    for task in relay_fetches {
        task.await.unwrap();
    }
    for relay in &relays {
        relay.source.insert(hash, bytes.clone()).await;
    }

    // 2. Запускаем 256 живых агентов (по 16 на регион) до объявления relay,
    // чтобы в gossipsub-сети были подписчики.
    let agents_started = Instant::now();
    let mut agents = Vec::new();
    for (region, relay_addr) in relay_addrs.iter().enumerate() {
        for idx in 0..AGENTS_PER_REGION {
            let seed = 10_000 + (region as u32) * 100 + idx;
            let (agent, _) = spawn_node(
                &format!("region-{region}"),
                vec![relay_addr.clone()],
                Arc::new(SharedSource::default()),
                seed,
                32,
            )
            .await;
            agents.push(agent);
        }
    }
    for relay in &relays {
        announce_ready(&relay.node.handle, 6, hash).await;
    }
    let relay_elapsed = relay_started.elapsed();

    tokio::time::sleep(Duration::from_millis(1200)).await;
    let mut agent_fetches = Vec::new();
    let expected_bytes = bytes.clone();
    for agent in &agents {
        let handle = agent.node.handle.clone();
        let expected = expected_bytes.clone();
        agent_fetches.push(tokio::spawn(async move {
            let got = handle.fetch(hash, 64 << 20).await.unwrap();
            assert_eq!(got, expected);
        }));
    }
    for task in agent_fetches {
        task.await.unwrap();
    }
    let agents_elapsed = agents_started.elapsed();
    let rss_after = vm_rss_bytes();

    let origin_served = origin_source.served_bytes();
    let naive_origin_bytes = (REGIONS * AGENTS_PER_REGION) as usize * bundle_len;
    let peak_conns = established_tcp_on_port(
        origin_addr
            .split('/')
            .nth(4)
            .and_then(|p| p.parse::<u16>().ok())
            .unwrap(),
    );
    eprintln!(
        "M14 SCALE (живые Swarm): 1 origin -> {REGIONS} relays за {relay_elapsed:?} -> {} агентов за {agents_elapsed:?}; origin отдал {} байт ({:.1}x экономия против naive {} байт), пик соединений на origin={peak_conns}, RSS процесса={:.1} MiB",
        agents.len(),
        origin_served,
        naive_origin_bytes as f64 / origin_served.max(1) as f64,
        naive_origin_bytes,
        rss_after as f64 / (1024.0 * 1024.0)
    );

    assert_eq!(
        origin_served,
        REGIONS as usize * bundle_len,
        "origin должен отдать ровно одну копию бандла каждому региональному relay"
    );
    assert!(peak_conns <= 64);

    for agent in agents {
        agent.shutdown().await;
    }
    for relay in relays {
        relay.shutdown().await;
    }
    origin.shutdown().await;
}

/// Логическая симуляционная модель распространения на 3 млн identities.
///
/// **Это НЕ 3 млн живых процессов/Swarm.** Моделируется детерминированное иерархическое
/// дерево `1 origin -> 16 regional relays -> 64 sub-relays/region (1024) -> 2930 agents/sub-relay`
/// (16 × 64 × 2930 = 3 000 320 логических identities) с дискретными раундами доставки,
/// джиттером 0..100 мс на хоп и ограничением `MAX_ESTABLISHED_CONNECTIONS = 64` на узел.
#[tokio::test]
async fn logical_model_three_million_identities_hierarchical_propagation() {
    const REGIONAL_RELAYS: usize = 16;
    const SUBRELAYS_PER_REGION: usize = 64;
    const AGENTS_PER_SUBRELAY: usize = 2930;
    const TOTAL_IDENTITIES: usize = 1
        + REGIONAL_RELAYS
        + REGIONAL_RELAYS * SUBRELAYS_PER_REGION
        + REGIONAL_RELAYS * SUBRELAYS_PER_REGION * AGENTS_PER_SUBRELAY;
    const BUNDLE_BYTES: usize = 8 * 1024 * 1024;
    const MAX_CONNS: usize = 64;

    let started = Instant::now();
    // Храним для каждого логического узла: раунд получения объявления и родителя.
    let mut received_round = vec![u32::MAX; TOTAL_IDENTITIES];
    let mut parent = vec![usize::MAX; TOTAL_IDENTITIES];
    received_round[0] = 0;

    // Хоп 1: origin -> 16 региональных relay.
    let mut rng: u64 = 0x9E37_79B9_7F4A_7C15;
    let mut next_rand = || {
        rng = rng.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = rng;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        (z ^ (z >> 31)) as u32 % 100
    };
    let mut max_round = 0u32;
    for r in 0..REGIONAL_RELAYS {
        let idx = 1 + r;
        received_round[idx] = 1 + next_rand();
        parent[idx] = 0;
        max_round = max_round.max(received_round[idx]);
    }

    // Хоп 2: региональный relay -> 64 sub-relay (каждый relay держит <= 64 соединений).
    let mut subrelay_base = 1 + REGIONAL_RELAYS;
    for r in 0..REGIONAL_RELAYS {
        let relay_idx = 1 + r;
        for s in 0..SUBRELAYS_PER_REGION {
            let idx = subrelay_base + s;
            received_round[idx] = received_round[relay_idx] + 1 + next_rand();
            parent[idx] = relay_idx;
            max_round = max_round.max(received_round[idx]);
        }
        subrelay_base += SUBRELAYS_PER_REGION;
    }

    // Хоп 3: sub-relay -> 2930 агентов волнами по <= 64 одновременных соединений.
    let first_subrelay_idx = 1 + REGIONAL_RELAYS;
    let mut agent_base = first_subrelay_idx + REGIONAL_RELAYS * SUBRELAYS_PER_REGION;
    for s in 0..(REGIONAL_RELAYS * SUBRELAYS_PER_REGION) {
        let sub_idx = first_subrelay_idx + s;
        for a in 0..AGENTS_PER_SUBRELAY {
            let wave = (a / MAX_CONNS) as u32;
            let idx = agent_base + a;
            received_round[idx] = received_round[sub_idx] + 1 + wave + next_rand();
            parent[idx] = sub_idx;
            max_round = max_round.max(received_round[idx]);
        }
        agent_base += AGENTS_PER_SUBRELAY;
    }

    let delivered = received_round.iter().filter(|&&r| r != u32::MAX).count();
    let origin_bytes = REGIONAL_RELAYS * BUNDLE_BYTES;
    let naive_bytes = (TOTAL_IDENTITIES - 1) * BUNDLE_BYTES;
    let model_elapsed = started.elapsed();
    let subrelays = REGIONAL_RELAYS * SUBRELAYS_PER_REGION;
    eprintln!(
        "M14 LOGICAL MODEL (не живые процессы): identities={delivered}, дерево=1->{REGIONAL_RELAYS}->{subrelays} sub-relays, max_sim_rounds={max_round}, origin_bytes={origin_bytes} ({:.0}x меньше naive {naive_bytes}), расчёт модели={model_elapsed:?}",
        naive_bytes as f64 / origin_bytes as f64
    );

    assert_eq!(delivered, TOTAL_IDENTITIES);
    for idx in 1..TOTAL_IDENTITIES {
        assert_ne!(parent[idx], usize::MAX, "узел {idx} не имеет родителя");
        assert!(
            received_round[idx] > received_round[parent[idx]],
            "объявление не должно распространяться против иерархии"
        );
    }
}
