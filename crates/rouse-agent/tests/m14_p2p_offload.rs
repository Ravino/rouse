//! Интеграционные тесты P2P offload бандлов в Rouse Agent:
//! снижение трафика origin, изоляция регионов и обязательный HTTPS fallback без потери known-good.

#![cfg(feature = "p2p")]

use std::collections::HashMap;
use std::convert::Infallible;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use bytes::Bytes;
use http_body_util::Full;
use hyper::header::CONTENT_TYPE;
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Method, Request, Response, StatusCode};
use hyper_util::rt::TokioIo;
use rouse_agent::BundleFetcher;
use rouse_agent::control::{DiskBundleCache, HttpBundleFetcher, HttpTransportConfig};
use rouse_agent::p2p::P2pBundleFetcher;
use rouse_core::{BundleHash, Generation};
use rouse_p2p::{BundleSource, ChunkSlice, P2pConfig, P2pHandle, P2pNode};
use tokio::sync::RwLock;
use tokio_util::sync::CancellationToken;

#[derive(Default)]
struct TestBundleSource {
    bundles: RwLock<HashMap<BundleHash, Bytes>>,
    delay: Duration,
}

impl BundleSource for TestBundleSource {
    async fn read_chunk(
        &self,
        hash: BundleHash,
        offset: u64,
        length: u32,
    ) -> Result<Option<ChunkSlice>, String> {
        if !self.delay.is_zero() {
            tokio::time::sleep(self.delay).await;
        }
        Ok(self
            .bundles
            .read()
            .await
            .get(&hash)
            .and_then(|bytes| ChunkSlice::from_bundle(bytes, offset, length, bytes.len() as u64)))
    }
}

#[derive(Default)]
struct OriginMetrics {
    bundle_requests: AtomicUsize,
    bundle_bytes: AtomicUsize,
}

async fn start_counting_origin(
    bundles: HashMap<String, Vec<u8>>,
    metrics: Arc<OriginMetrics>,
) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                break;
            };
            let bundles = bundles.clone();
            let metrics = Arc::clone(&metrics);
            tokio::spawn(async move {
                let service = service_fn(move |req: Request<hyper::body::Incoming>| {
                    let bundles = bundles.clone();
                    let metrics = Arc::clone(&metrics);
                    async move {
                        if req.method() == Method::GET
                            && req.uri().path().starts_with("/v1/bundles/")
                        {
                            let hash = req.uri().path().trim_start_matches("/v1/bundles/");
                            return Ok::<_, Infallible>(match bundles.get(hash) {
                                Some(bytes) => {
                                    metrics.bundle_requests.fetch_add(1, Ordering::SeqCst);
                                    metrics
                                        .bundle_bytes
                                        .fetch_add(bytes.len(), Ordering::SeqCst);
                                    Response::builder()
                                        .status(StatusCode::OK)
                                        .header(CONTENT_TYPE, "application/octet-stream")
                                        .body(Full::new(Bytes::from(bytes.clone())))
                                        .unwrap()
                                }
                                None => Response::builder()
                                    .status(StatusCode::NOT_FOUND)
                                    .body(Full::new(Bytes::new()))
                                    .unwrap(),
                            });
                        }
                        Ok::<_, Infallible>(
                            Response::builder()
                                .status(StatusCode::NOT_FOUND)
                                .body(Full::new(Bytes::new()))
                                .unwrap(),
                        )
                    }
                });
                let _ = http1::Builder::new()
                    .serve_connection(TokioIo::new(stream), service)
                    .await;
            });
        }
    });
    format!("http://{addr}")
}

fn http_fetcher(base_url: &str) -> HttpBundleFetcher {
    HttpBundleFetcher::new(HttpTransportConfig {
        base_url: base_url.to_owned(),
        agent_id: "agent-test".into(),
        bearer_token: None,
        request_timeout: Duration::from_secs(5),
        poll_interval: Duration::from_millis(20),
    })
    .unwrap()
}

fn p2p_config(region: &str, bootstrap: Vec<String>) -> P2pConfig {
    P2pConfig {
        listen: "127.0.0.1:0".parse::<SocketAddr>().unwrap(),
        bootstrap_peers: bootstrap,
        distribution_group: "fleet".into(),
        region: region.into(),
        chunk_bytes: 64 << 10,
        max_inflight_chunks: 8,
        max_inflight_per_peer: 2,
        fetch_timeout: Duration::from_secs(3),
        request_timeout: Duration::from_secs(1),
        ..P2pConfig::default()
    }
}

async fn start_node<S: BundleSource>(
    config: P2pConfig,
    source: Arc<S>,
) -> (rouse_p2p::RunningP2pNode, CancellationToken) {
    let cancel = CancellationToken::new();
    let node = P2pNode::start(config, source, cancel.child_token()).unwrap();
    (node, cancel)
}

async fn announce_when_ready(handle: &P2pHandle, generation: u64, hash: BundleHash) {
    tokio::time::timeout(Duration::from_secs(4), async {
        loop {
            if handle.announce(Generation(generation), hash).await.is_ok() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(40)).await;
        }
    })
    .await
    .expect("объявление не опубликовано за 4 секунды");
}

fn large_bundle(size: usize) -> (BundleHash, Vec<u8>) {
    let mut data = Vec::with_capacity(size);
    for i in 0..size {
        data.push(((i * 31 + i / 251) % 256) as u8);
    }
    (BundleHash::compute(&data), data)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn healthy_peers_offload_origin_and_announcement_alone_does_not_fetch() {
    let payload_len = 2 * 1024 * 1024 + 777;
    let (hash, bundle_bytes) = large_bundle(payload_len);
    let metrics = Arc::new(OriginMetrics::default());
    let base_url = start_counting_origin(
        HashMap::from([(hash.to_hex(), bundle_bytes.clone())]),
        Arc::clone(&metrics),
    )
    .await;

    let seeder_source = Arc::new(TestBundleSource::default());
    seeder_source
        .bundles
        .write()
        .await
        .insert(hash, Bytes::from(bundle_bytes.clone()));
    let mut seeder = start_node(p2p_config("eu-1", Vec::new()), seeder_source).await;
    let seeder_addr = seeder.0.wait_listen_addr().await.unwrap();

    // Несколько агентов одного региона получают бандл от P2P-сидера, а не с origin.
    const LEECHERS: usize = 4;
    let mut leechers = Vec::new();
    for _ in 0..LEECHERS {
        let source = Arc::new(TestBundleSource::default());
        let node = start_node(p2p_config("eu-1", vec![seeder_addr.clone()]), source).await;
        leechers.push(node);
    }
    announce_when_ready(&seeder.0.handle, 5, hash).await;
    // Повторяем объявление после подключения всех личеров к mesh.
    tokio::time::sleep(Duration::from_millis(150)).await;
    announce_when_ready(&seeder.0.handle, 5, hash).await;
    tokio::time::sleep(Duration::from_millis(150)).await;

    // Одно только объявление не инициирует ни скачивание с origin, ни раздачу.
    assert_eq!(metrics.bundle_requests.load(Ordering::SeqCst), 0);
    assert_eq!(metrics.bundle_bytes.load(Ordering::SeqCst), 0);

    for (idx, leecher) in leechers.iter().enumerate() {
        let fetcher = P2pBundleFetcher::new(
            http_fetcher(&base_url),
            leecher.0.handle.clone(),
            Duration::from_secs(2),
        )
        .unwrap();
        let fetched = fetcher.fetch(hash, 4 << 20).await.unwrap();
        assert_eq!(fetched.len(), payload_len, "лечер #{idx}");
        assert_eq!(fetched.as_ref(), bundle_bytes.as_slice());
    }
    assert_eq!(
        metrics.bundle_requests.load(Ordering::SeqCst),
        0,
        "при здоровых P2P-пирах origin не должен отдавать байты бандла"
    );

    // Контрольный прогон без P2P: каждый агент качает бандл с origin целиком.
    let direct = http_fetcher(&base_url);
    for _ in 0..LEECHERS {
        let fetched = direct.fetch(hash, 4 << 20).await.unwrap();
        assert_eq!(fetched.len(), payload_len);
    }
    assert_eq!(metrics.bundle_requests.load(Ordering::SeqCst), LEECHERS);
    assert_eq!(
        metrics.bundle_bytes.load(Ordering::SeqCst),
        LEECHERS * payload_len,
        "origin-only логика скачивает полный объём {LEECHERS}x{payload_len} байт"
    );

    for leecher in leechers {
        leecher.1.cancel();
        leecher.0.task.await.unwrap().unwrap();
    }
    seeder.1.cancel();
    seeder.0.task.await.unwrap().unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn disk_cache_serves_chunks_without_origin_traffic() {
    let (hash, bundle_bytes) = large_bundle(256 * 1024 + 99);
    let dir = tempfile::tempdir().unwrap();
    let cache = Arc::new(DiskBundleCache::open(dir.path()).unwrap());
    cache.put(hash, &bundle_bytes).unwrap();

    let mut seeder = start_node(p2p_config("eu-1", Vec::new()), Arc::clone(&cache)).await;
    let seeder_addr = seeder.0.wait_listen_addr().await.unwrap();

    let leecher_cache_dir = tempfile::tempdir().unwrap();
    let leecher_cache = Arc::new(DiskBundleCache::open(leecher_cache_dir.path()).unwrap());
    let leecher = start_node(
        p2p_config("eu-1", vec![seeder_addr]),
        Arc::clone(&leecher_cache),
    )
    .await;
    announce_when_ready(&seeder.0.handle, 1, hash).await;
    tokio::time::sleep(Duration::from_millis(150)).await;
    announce_when_ready(&seeder.0.handle, 1, hash).await;

    let fetched = leecher.0.handle.fetch(hash, 1 << 20).await.unwrap();
    assert_eq!(fetched.as_ref(), bundle_bytes.as_slice());
    assert_eq!(
        cache.p2p_disk_bytes_read(),
        bundle_bytes.len() as u64,
        "DiskBundleCache не должен перечитывать весь бандл с диска на каждый чанк"
    );

    leecher.1.cancel();
    seeder.1.cancel();
    leecher.0.task.await.unwrap().unwrap();
    seeder.0.task.await.unwrap().unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn corrupt_or_slow_peer_falls_back_to_origin_without_corrupting_bundle() {
    let (hash, bundle_bytes) = large_bundle(128 * 1024 + 17);
    let metrics = Arc::new(OriginMetrics::default());
    let base_url = start_counting_origin(
        HashMap::from([(hash.to_hex(), bundle_bytes.clone())]),
        Arc::clone(&metrics),
    )
    .await;

    // 1. Пир отдаёт повреждённые байты под ожидаемым хешем: итоговый BLAKE3 отклоняется,
    // выполняется fallback на HTTPS origin.
    let bad_source = Arc::new(TestBundleSource::default());
    bad_source
        .bundles
        .write()
        .await
        .insert(hash, Bytes::from(vec![0xEE; bundle_bytes.len()]));
    let mut bad_seeder = start_node(p2p_config("eu-1", Vec::new()), bad_source).await;
    let bad_addr = bad_seeder.0.wait_listen_addr().await.unwrap();
    let leecher = start_node(
        p2p_config("eu-1", vec![bad_addr]),
        Arc::new(TestBundleSource::default()),
    )
    .await;
    announce_when_ready(&bad_seeder.0.handle, 1, hash).await;
    tokio::time::sleep(Duration::from_millis(150)).await;

    let fetcher = P2pBundleFetcher::new(
        http_fetcher(&base_url),
        leecher.0.handle.clone(),
        Duration::from_millis(800),
    )
    .unwrap();
    let fetched = fetcher.fetch(hash, 1 << 20).await.unwrap();
    assert_eq!(fetched.as_ref(), bundle_bytes.as_slice());
    assert_eq!(metrics.bundle_requests.load(Ordering::SeqCst), 1);

    leecher.1.cancel();
    bad_seeder.1.cancel();
    leecher.0.task.await.unwrap().unwrap();
    bad_seeder.0.task.await.unwrap().unwrap();

    // 2. Медленный пир не укладывается в p2p_timeout: выполняется fallback на origin.
    let slow_source = Arc::new(TestBundleSource {
        delay: Duration::from_secs(3),
        ..TestBundleSource::default()
    });
    slow_source
        .bundles
        .write()
        .await
        .insert(hash, Bytes::from(bundle_bytes.clone()));
    let mut slow_seeder = start_node(p2p_config("eu-1", Vec::new()), slow_source).await;
    let slow_addr = slow_seeder.0.wait_listen_addr().await.unwrap();
    let leecher2 = start_node(
        P2pConfig {
            fetch_timeout: Duration::from_millis(200),
            request_timeout: Duration::from_millis(500),
            ..p2p_config("eu-1", vec![slow_addr])
        },
        Arc::new(TestBundleSource::default()),
    )
    .await;
    announce_when_ready(&slow_seeder.0.handle, 1, hash).await;
    tokio::time::sleep(Duration::from_millis(150)).await;

    let fetcher2 = P2pBundleFetcher::new(
        http_fetcher(&base_url),
        leecher2.0.handle.clone(),
        Duration::from_millis(250),
    )
    .unwrap();
    let fetched = fetcher2.fetch(hash, 1 << 20).await.unwrap();
    assert_eq!(fetched.as_ref(), bundle_bytes.as_slice());
    assert_eq!(metrics.bundle_requests.load(Ordering::SeqCst), 2);

    leecher2.1.cancel();
    slow_seeder.1.cancel();
    leecher2.0.task.await.unwrap().unwrap();
    slow_seeder.0.task.await.unwrap().unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn region_isolation_and_lost_bootstrap_fall_back_to_origin() {
    let (hash, bundle_bytes) = large_bundle(32 * 1024);
    let metrics = Arc::new(OriginMetrics::default());
    let base_url = start_counting_origin(
        HashMap::from([(hash.to_hex(), bundle_bytes.clone())]),
        Arc::clone(&metrics),
    )
    .await;

    // Объявление в eu-1 не попадает в gossipsub-топик us-1.
    let seeder_source = Arc::new(TestBundleSource::default());
    seeder_source
        .bundles
        .write()
        .await
        .insert(hash, Bytes::from(bundle_bytes.clone()));
    let mut seeder = start_node(p2p_config("eu-1", Vec::new()), seeder_source).await;
    let seeder_addr = seeder.0.wait_listen_addr().await.unwrap();
    // Потеря регионального bootstrap-пира (недоступный адрес) приводит к немедленному HTTPS fallback.
    let peer_id = seeder_addr
        .rsplit_once("/p2p/")
        .map(|(_, id)| id)
        .expect("multiaddr содержит /p2p/");
    let dead_addr = format!("/ip4/127.0.0.1/tcp/1/p2p/{peer_id}");
    let other_region = start_node(
        p2p_config("us-1", vec![seeder_addr]),
        Arc::new(TestBundleSource::default()),
    )
    .await;
    // В регионе eu-1 нет подписчиков топика: публикация возвращает ошибку, а в us-1 объявление не доходит.
    let _ = seeder.0.handle.announce(Generation(1), hash).await;
    tokio::time::sleep(Duration::from_millis(250)).await;

    let orphan = start_node(
        p2p_config("us-1", vec![dead_addr]),
        Arc::new(TestBundleSource::default()),
    )
    .await;
    let fetcher = P2pBundleFetcher::new(
        http_fetcher(&base_url),
        orphan.0.handle.clone(),
        Duration::from_millis(300),
    )
    .unwrap();
    let fetched = fetcher.fetch(hash, 1 << 20).await.unwrap();
    assert_eq!(fetched.as_ref(), bundle_bytes.as_slice());
    assert_eq!(metrics.bundle_requests.load(Ordering::SeqCst), 1);

    other_region.1.cancel();
    orphan.1.cancel();
    seeder.1.cancel();
    other_region.0.task.await.unwrap().unwrap();
    orphan.0.task.await.unwrap().unwrap();
    seeder.0.task.await.unwrap().unwrap();
}
