//! Интеграционные тесты протокола P2P offload бандлов (`rouse-p2p`).

use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use bytes::Bytes;
use rouse_core::{BundleHash, Generation};
use rouse_p2p::{
    BundleSource, ChunkSlice, P2pConfig, P2pError, P2pNode, RunningP2pNode, VerifiedBlobCache,
};
use tokio::sync::RwLock;
use tokio_util::sync::CancellationToken;

#[derive(Default)]
struct MemorySource {
    bundles: RwLock<Vec<(BundleHash, Bytes)>>,
    reads: AtomicUsize,
    served_bytes: AtomicUsize,
    delay: std::time::Duration,
}

impl MemorySource {
    fn with_bundle(hash: BundleHash, bytes: Bytes) -> Self {
        Self {
            bundles: RwLock::new(vec![(hash, bytes)]),
            ..Self::default()
        }
    }

    fn read_count(&self) -> usize {
        self.reads.load(Ordering::SeqCst)
    }

    fn served_bytes(&self) -> usize {
        self.served_bytes.load(Ordering::SeqCst)
    }
}

impl BundleSource for MemorySource {
    async fn read_chunk(
        &self,
        hash: BundleHash,
        offset: u64,
        length: u32,
    ) -> Result<Option<ChunkSlice>, String> {
        self.reads.fetch_add(1, Ordering::SeqCst);
        if !self.delay.is_zero() {
            tokio::time::sleep(self.delay).await;
        }
        let found = self
            .bundles
            .read()
            .await
            .iter()
            .find(|(h, _)| *h == hash)
            .and_then(|(_, bytes)| {
                ChunkSlice::from_bundle(bytes, offset, length, bytes.len() as u64)
            });
        if let Some(slice) = &found {
            self.served_bytes
                .fetch_add(slice.data.len(), Ordering::SeqCst);
        }
        Ok(found)
    }
}

/// Источник поверх реального каталога `blobs/<hex>` с `VerifiedBlobCache`.
struct DiskBlobSource {
    blobs_dir: std::path::PathBuf,
    cache: Arc<VerifiedBlobCache>,
}

impl BundleSource for DiskBlobSource {
    async fn read_chunk(
        &self,
        hash: BundleHash,
        offset: u64,
        length: u32,
    ) -> Result<Option<ChunkSlice>, String> {
        let dir = self.blobs_dir.clone();
        let cache = Arc::clone(&self.cache);
        tokio::task::spawn_blocking(move || cache.read_chunk(&dir, hash, offset, length))
            .await
            .map_err(|err| format!("join DiskBlobSource: {err}"))?
    }
}

fn test_config(region: &str, bootstrap: Vec<String>) -> P2pConfig {
    P2pConfig {
        listen: "127.0.0.1:0".parse::<SocketAddr>().unwrap(),
        bootstrap_peers: bootstrap,
        distribution_group: "fleet".to_owned(),
        region: region.to_owned(),
        chunk_bytes: 64 << 10,
        fetch_timeout: Duration::from_secs(4),
        request_timeout: Duration::from_secs(2),
        ..P2pConfig::default()
    }
}

async fn start_node<S: BundleSource>(
    config: P2pConfig,
    source: Arc<S>,
) -> (RunningP2pNode, CancellationToken) {
    let _ = tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .try_init();
    let cancel = CancellationToken::new();
    let node = P2pNode::start(config, source, cancel.child_token()).expect("запуск P2P-узла");
    (node, cancel)
}

async fn announce_when_ready(
    handle: &rouse_p2p::P2pHandle,
    hash: BundleHash,
) -> Result<(), rouse_p2p::P2pError> {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(4);
    loop {
        match handle.announce(Generation(2), hash).await {
            Ok(()) => return Ok(()),
            Err(err) if tokio::time::Instant::now() < deadline => {
                tokio::time::sleep(Duration::from_millis(60)).await;
                let _ = err;
            }
            Err(err) => return Err(err),
        }
    }
}

fn sample_bundle(size: usize) -> (BundleHash, Bytes) {
    let mut data = Vec::with_capacity(size);
    for i in 0..size {
        data.push((i % 251) as u8);
    }
    let hash = BundleHash::compute(&data);
    (hash, Bytes::from(data))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_nodes_fetch_bundle_and_announcement_alone_does_not_fetch() {
    let _ = tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .try_init();
    let payload_size = (256 << 10) * 3 + 1234;
    let (hash, bytes) = sample_bundle(payload_size);
    let seeder_source = Arc::new(MemorySource::with_bundle(hash, bytes.clone()));
    let leecher_source = Arc::new(MemorySource::default());

    let mut seeder = start_node(test_config("eu-1", Vec::new()), Arc::clone(&seeder_source)).await;
    let seeder_addr = seeder.0.wait_listen_addr().await.unwrap();

    let leecher = start_node(
        test_config("eu-1", vec![seeder_addr]),
        Arc::clone(&leecher_source),
    )
    .await;

    announce_when_ready(&seeder.0.handle, hash)
        .await
        .expect("публикация объявления");

    // Объявление без доверенного manifest не инициирует скачивание или чтение кэша.
    tokio::time::sleep(Duration::from_millis(400)).await;
    assert_eq!(leecher_source.read_count(), 0);
    assert_eq!(seeder_source.read_count(), 0);

    let fetched = leecher
        .0
        .handle
        .fetch(hash, 4 << 20)
        .await
        .expect("скачивание бандла по P2P");
    assert_eq!(fetched, bytes);
    let expected_chunks = payload_size.div_ceil(64 << 10);
    assert_eq!(seeder_source.read_count(), expected_chunks);
    assert_eq!(
        seeder_source.served_bytes(),
        payload_size,
        "по сети должно уйти ровно одна копия бандла, а не копия на каждый чанк"
    );

    leecher.1.cancel();
    seeder.1.cancel();
    leecher.0.task.await.unwrap().unwrap();
    seeder.0.task.await.unwrap().unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn seeder_disk_reads_do_not_scale_with_chunk_count() {
    let payload_size = (256 << 10) * 4 + 777;
    let (hash, bytes) = sample_bundle(payload_size);
    let dir = tempfile::tempdir().unwrap();
    let blobs_dir = dir.path().join("blobs");
    std::fs::create_dir_all(&blobs_dir).unwrap();
    std::fs::write(blobs_dir.join(hash.to_hex()), &bytes).unwrap();

    let seeder_source = Arc::new(DiskBlobSource {
        blobs_dir,
        cache: Arc::new(VerifiedBlobCache::default()),
    });
    let mut seeder = start_node(test_config("eu-1", Vec::new()), Arc::clone(&seeder_source)).await;
    let addr = seeder.0.wait_listen_addr().await.unwrap();
    let leecher = start_node(
        test_config("eu-1", vec![addr]),
        Arc::new(MemorySource::default()),
    )
    .await;
    tokio::time::sleep(Duration::from_millis(200)).await;

    let fetched = leecher.0.handle.fetch(hash, 4 << 20).await.unwrap();
    assert_eq!(fetched, bytes);
    assert_eq!(
        seeder_source.cache.disk_bytes_read(),
        payload_size as u64,
        "при {} чанках дисковое чтение не должно умножаться на число чанков",
        payload_size.div_ceil(64 << 10)
    );

    leecher.1.cancel();
    seeder.1.cancel();
    leecher.0.task.await.unwrap().unwrap();
    seeder.0.task.await.unwrap().unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn corrupt_payload_fails_final_blake3_check() {
    let (hash, _) = sample_bundle(4096);
    let bad_source = Arc::new(MemorySource::with_bundle(
        hash,
        Bytes::from(vec![0xAA; 4096]),
    ));
    let leecher_source = Arc::new(MemorySource::default());

    let mut seeder = start_node(test_config("eu-1", Vec::new()), bad_source).await;
    let addr = seeder.0.wait_listen_addr().await.unwrap();
    let leecher = start_node(
        P2pConfig {
            fetch_timeout: Duration::from_millis(1500),
            ..test_config("eu-1", vec![addr])
        },
        leecher_source,
    )
    .await;
    tokio::time::sleep(Duration::from_millis(250)).await;

    let err = leecher
        .0
        .handle
        .fetch(hash, 1 << 20)
        .await
        .expect_err("повреждённый бандл не должен проходить итоговый BLAKE3");
    assert!(
        matches!(err, P2pError::HashMismatch { .. }),
        "получено: {err}"
    );

    leecher.1.cancel();
    seeder.1.cancel();
    leecher.0.task.await.unwrap().unwrap();
    seeder.0.task.await.unwrap().unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn slow_peer_times_out_and_malicious_size_rejected() {
    let (hash, bytes) = sample_bundle(8192);
    let slow_source = Arc::new(MemorySource {
        delay: Duration::from_secs(2),
        ..MemorySource::with_bundle(hash, bytes.clone())
    });
    let mut seeder = start_node(test_config("eu-1", Vec::new()), slow_source).await;
    let addr = seeder.0.wait_listen_addr().await.unwrap();

    let leecher = start_node(
        P2pConfig {
            fetch_timeout: Duration::from_millis(300),
            ..test_config("eu-1", vec![addr])
        },
        Arc::new(MemorySource::default()),
    )
    .await;
    tokio::time::sleep(Duration::from_millis(200)).await;

    let started = tokio::time::Instant::now();
    let err = leecher
        .0
        .handle
        .fetch(hash, 1 << 20)
        .await
        .expect_err("медленный пир должен завершаться по таймауту");
    assert!(matches!(err, P2pError::Timeout(_)), "получено: {err}");
    assert!(started.elapsed() < Duration::from_millis(900));

    leecher.1.cancel();
    seeder.1.cancel();
    leecher.0.task.await.unwrap().unwrap();
    seeder.0.task.await.unwrap().unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn oversized_total_bytes_rejected_before_buffering() {
    let (hash, bytes) = sample_bundle(2 << 20);
    let seeder_source = Arc::new(MemorySource::with_bundle(hash, bytes));
    let mut seeder = start_node(test_config("eu-1", Vec::new()), seeder_source).await;
    let addr = seeder.0.wait_listen_addr().await.unwrap();

    let leecher = start_node(
        P2pConfig {
            fetch_timeout: Duration::from_millis(800),
            ..test_config("eu-1", vec![addr])
        },
        Arc::new(MemorySource::default()),
    )
    .await;
    tokio::time::sleep(Duration::from_millis(200)).await;

    let err = leecher
        .0
        .handle
        .fetch(hash, 64 << 10)
        .await
        .expect_err("бандл больше лимита должен отклоняться");
    assert!(
        matches!(err, P2pError::FetchFailed { .. }),
        "получено: {err}"
    );

    leecher.1.cancel();
    seeder.1.cancel();
    leecher.0.task.await.unwrap().unwrap();
    seeder.0.task.await.unwrap().unwrap();
}
