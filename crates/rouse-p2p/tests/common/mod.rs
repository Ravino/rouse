//! Общие утилиты для нагрузочных тестов `rouse-p2p` M14.

#![allow(dead_code)]

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use bytes::Bytes;
use rouse_core::{BundleHash, Generation};
use rouse_p2p::{BundleSource, ChunkSlice, P2pConfig, P2pHandle, P2pNode, RunningP2pNode};
use tokio::sync::RwLock;
use tokio_util::sync::CancellationToken;

#[derive(Default)]
pub struct SharedSource {
    bundles: RwLock<HashMap<BundleHash, Bytes>>,
    pub reads: AtomicUsize,
    served_bytes: AtomicUsize,
}

impl SharedSource {
    pub async fn insert(&self, hash: BundleHash, bytes: Bytes) {
        self.bundles.write().await.insert(hash, bytes);
    }

    pub fn served_bytes(&self) -> usize {
        self.served_bytes.load(Ordering::SeqCst)
    }
}

impl BundleSource for SharedSource {
    async fn read_chunk(
        &self,
        hash: BundleHash,
        offset: u64,
        length: u32,
    ) -> Result<Option<ChunkSlice>, String> {
        self.reads.fetch_add(1, Ordering::SeqCst);
        let slice = self
            .bundles
            .read()
            .await
            .get(&hash)
            .and_then(|b| ChunkSlice::from_bundle(b, offset, length, b.len() as u64));
        if let Some(slice) = &slice {
            self.served_bytes
                .fetch_add(slice.data.len(), Ordering::SeqCst);
        }
        Ok(slice)
    }
}

pub fn sample_bundle(size: usize) -> (BundleHash, Bytes) {
    let mut data = Vec::with_capacity(size);
    for i in 0..size {
        data.push(((i * 31 + i / 251) % 256) as u8);
    }
    (BundleHash::compute(&data), Bytes::from(data))
}

pub fn vm_rss_bytes() -> u64 {
    let status = std::fs::read_to_string("/proc/self/status").unwrap_or_default();
    status
        .lines()
        .find_map(|line| line.strip_prefix("VmRSS:"))
        .and_then(|rest| rest.split_whitespace().next())
        .and_then(|kb| kb.parse::<u64>().ok())
        .map_or(0, |kb| kb * 1024)
}

/// Число установленных TCP-соединений на локальном порту по `/proc/net/tcp` (state 01).
pub fn established_tcp_on_port(port: u16) -> usize {
    let table = std::fs::read_to_string("/proc/net/tcp").unwrap_or_default();
    table
        .lines()
        .skip(1)
        .filter(|line| {
            let cols: Vec<&str> = line.split_whitespace().collect();
            if cols.len() < 4 || cols[3] != "01" {
                return false;
            }
            cols[1]
                .rsplit_once(':')
                .and_then(|(_, p)| u16::from_str_radix(p, 16).ok())
                == Some(port)
        })
        .count()
}

pub struct TestNode {
    pub node: RunningP2pNode,
    pub source: Arc<SharedSource>,
    cancel: CancellationToken,
}

impl TestNode {
    pub async fn shutdown(self) {
        self.cancel.cancel();
        self.node.task.await.unwrap().unwrap();
    }
}

pub async fn spawn_node(
    region: &str,
    bootstrap: Vec<String>,
    source: Arc<SharedSource>,
    seed: u32,
    max_inbound: usize,
) -> (TestNode, String) {
    let mut seed_bytes = [0u8; 32];
    seed_bytes[..4].copy_from_slice(&seed.to_le_bytes());
    seed_bytes[4] = 1;
    let cancel = CancellationToken::new();
    let mut node = P2pNode::start(
        P2pConfig {
            listen: "127.0.0.1:0".parse::<SocketAddr>().unwrap(),
            bootstrap_peers: bootstrap,
            distribution_group: "fleet".into(),
            region: region.into(),
            chunk_bytes: 256 << 10,
            max_inflight_chunks: 8,
            max_inflight_per_peer: 2,
            max_inbound_concurrent: max_inbound,
            request_timeout: Duration::from_secs(3),
            fetch_timeout: Duration::from_secs(15),
            identity_seed: Some(seed_bytes),
            ..P2pConfig::default()
        },
        Arc::clone(&source),
        cancel.child_token(),
    )
    .unwrap();
    let addr = node.wait_listen_addr().await.unwrap();
    (
        TestNode {
            node,
            source,
            cancel,
        },
        addr,
    )
}

pub async fn announce_ready(handle: &P2pHandle, generation: u64, hash: BundleHash) {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        match handle.announce(Generation(generation), hash).await {
            Ok(()) => break,
            Err(err) => {
                assert!(
                    Instant::now() < deadline,
                    "announce не опубликован за 10 с: {err:?}"
                );
                tokio::time::sleep(Duration::from_millis(40)).await;
            }
        }
    }
}
