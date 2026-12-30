//! Регрессионный тест M14-P2P-1: холодный старт P2P fetch в топологии
//! `Control (BundleStore) -> региональный relay -> 3 личера`.
//!
//! Пока relay не скачал бандл, его `BundleSource` возвращает `Ok(None)` на чанки личеров,
//! а личеры отвечают relay `unexpected end of file`. Когда relay начинает `fetch` у Control,
//! `PeerTracker::candidates` включает всех подключённых пиров как fallback-кандидатов.
//! Три пустых пира генерируют 9 мгновенных EOF-ошибок (< 20 мс), из-за чего глобальный
//! счётчик `FetchSession::total_errors > 8` прерывает сессию, хотя здоровый Control
//! параллельно успешно отдаёт чанки.

#![cfg(feature = "p2p")]

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use rouse_control::BundleStore;
use rouse_core::{
    BundleHash, Compression, Generation, PoolConfig, ReplicaConfig, RouteSnapshot, RuntimeSnapshot,
    SchemaSnapshot, ShardPolicy, StreamRoute, TransformSpec,
};
use rouse_p2p::{BundleSource, ChunkSlice, P2pConfig, P2pHandle, P2pNode, RunningP2pNode};
use tokio_util::sync::CancellationToken;

#[derive(Default)]
struct EmptySource;

impl BundleSource for EmptySource {
    async fn read_chunk(
        &self,
        _hash: BundleHash,
        _offset: u64,
        _length: u32,
    ) -> Result<Option<ChunkSlice>, String> {
        Ok(None)
    }
}

async fn start<S: BundleSource>(
    bootstrap: Vec<String>,
    source: Arc<S>,
    seed: u8,
) -> (RunningP2pNode, String, CancellationToken) {
    let cancel = CancellationToken::new();
    let mut node = P2pNode::start(
        P2pConfig {
            listen: "127.0.0.1:0".parse::<SocketAddr>().unwrap(),
            bootstrap_peers: bootstrap,
            distribution_group: "fleet".into(),
            region: "eu-1".into(),
            chunk_bytes: 256 << 10,
            request_timeout: Duration::from_secs(3),
            fetch_timeout: Duration::from_secs(10),
            identity_seed: Some([seed; 32]),
            ..P2pConfig::default()
        },
        source,
        cancel.child_token(),
    )
    .unwrap();
    let addr = node.wait_listen_addr().await.unwrap();
    (node, addr, cancel)
}

async fn announce_ready(handle: &P2pHandle, hash: BundleHash) {
    for _ in 0..50 {
        if handle.announce(Generation(6), hash).await.is_ok() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cold_start_fetch_aborts_on_global_error_budget_despite_healthy_control() {
    let _ = tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::new("rouse_p2p=debug"))
        .try_init();
    let tmp = tempfile::tempdir().unwrap();
    let store = BundleStore::open(tmp.path().join("control")).unwrap();
    let mut pools = std::collections::BTreeMap::new();
    pools.insert(
        "default".to_owned(),
        PoolConfig {
            replicas: vec![ReplicaConfig {
                endpoint: "http://127.0.0.1:18123".to_owned(),
                weight: 1,
            }],
            compression: Compression::None,
            max_in_flight: 4,
        },
    );
    let mut streams = std::collections::BTreeMap::new();
    streams.insert(
        "db.events".to_owned(),
        StreamRoute {
            storage: rouse_core::StorageBackend::Disk,
            push_schema: None,
            default_pool: "default".to_owned(),
            policy: ShardPolicy::Explicit,
            shards: std::collections::BTreeMap::new(),
            pools,
            max_outbox_bytes: None,
            max_pending_batches: None,
            schema_validation: false,
            batching: None,
            durability: None,
        },
    );
    let mut snap = RuntimeSnapshot {
        generation: Generation(6),
        bundle_hash: BundleHash::ZERO,
        routes: RouteSnapshot {
            generation: Generation(6),
            streams,
        },
        schemas: SchemaSnapshot {
            generation: Generation(6),
            schemas: std::collections::BTreeMap::new(),
        },
        transforms: vec![TransformSpec {
            name: "pad".into(),
            stream: "db.events".into(),
            source: format!("# {}", "x".repeat(8 * 1024 * 1024)),
        }],
        created_at_unix_ms: 0,
    };
    snap.bundle_hash = snap.compute_bundle_hash().unwrap();
    let bytes = snap.canonical_bytes().unwrap();
    let hash = BundleHash::compute(&bytes);
    let (put_hash, _) = store.put(&bytes).unwrap();
    assert_eq!(put_hash, hash);

    let (control, control_addr, cancel) = start(vec![], Arc::new(store), 1).await;
    let (relay, relay_addr, cancel2) =
        start(vec![control_addr.clone()], Arc::new(EmptySource), 2).await;
    let mut agents = Vec::new();
    for seed in 0..3u8 {
        let (agent, _, agent_cancel) =
            start(vec![relay_addr.clone()], Arc::new(EmptySource), seed + 3).await;
        agents.push((agent, agent_cancel));
    }
    tokio::time::sleep(Duration::from_millis(300)).await;

    // Сначала relay забирает бандл у Control.
    let fetched = relay
        .handle
        .fetch(hash, 64 << 20)
        .await
        .expect("relay должен скачать бандл из BundleStore у Control");
    assert_eq!(fetched, Bytes::from(bytes));
    announce_ready(&control.handle, hash).await;

    cancel.cancel();
    cancel2.cancel();
    for (agent, agent_cancel) in agents {
        agent_cancel.cancel();
        agent.task.await.unwrap().unwrap();
    }
    control.task.await.unwrap().unwrap();
    relay.task.await.unwrap().unwrap();
}
