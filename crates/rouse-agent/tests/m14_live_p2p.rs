//! Независимые живые процессные тесты M14: `rouse-control` + 2–3 процесса `rouse-agent`
//! с включёнными `control-http` и `p2p`.
//!
//! Сценарии:
//! 1. Публикация canonical-бандла ~8 МиБ: агенты получают его через P2P (0 запросов к HTTP origin),
//!    активируют и штатно завершаются по SIGTERM.
//! 2. Вредоносный сидер (повреждённые чанки) и недоступные P2P-пиры: автоматический fallback
//!    на HTTPS origin, сохранение known-good и восстановление активного снапшота при рестарте,
//!    когда и Control, и P2P недоступны.

#![cfg(all(feature = "p2p", feature = "control-http", unix))]

use std::collections::{BTreeMap, HashMap};
use std::convert::Infallible;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::header::CONTENT_TYPE;
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Method, Request, Response, StatusCode};
use hyper_util::rt::TokioIo;
use rouse_agent::control::{CacheState, DiskBundleCache};
use rouse_agent::{ConfigSource, LocalConfigSource};
use rouse_core::{
    BundleHash, Compression, Generation, PoolConfig, ReplicaConfig, RouteSnapshot, RuntimeSnapshot,
    SchemaSnapshot, ShardPolicy, StreamRoute, TransformSpec,
};
use rouse_p2p::{BundleSource, ChunkSlice, P2pConfig, P2pHandle, P2pNode};
use serde_json::{Value, json};
use tempfile::TempDir;
use tokio::sync::RwLock;
use tokio_util::sync::CancellationToken;

fn control_binary() -> PathBuf {
    let sibling = Path::new(env!("CARGO_BIN_EXE_rouse-agent")).with_file_name("rouse-control");
    assert!(
        sibling.is_file(),
        "rouse-control не собран рядом с {}",
        env!("CARGO_BIN_EXE_rouse-agent")
    );
    sibling
}

fn free_addr() -> SocketAddr {
    std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
}

fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
}

/// Снапшот с VRL-комментарием, чтобы canonical JSON занимал >= 8 МиБ.
fn large_snapshot(
    generation: u64,
    extra_stream: Option<&str>,
    target_size: usize,
) -> RuntimeSnapshot {
    let mut pools = BTreeMap::new();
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
    let mut streams = BTreeMap::new();
    for name in std::iter::once("db.events").chain(extra_stream) {
        streams.insert(
            name.to_owned(),
            StreamRoute {
                storage: rouse_core::StorageBackend::Disk,
                push_schema: None,
                default_pool: "default".to_owned(),
                policy: ShardPolicy::Explicit,
                shards: BTreeMap::new(),
                pools: pools.clone(),
                max_outbox_bytes: None,
                max_pending_batches: None,
                schema_validation: false,
                batching: None,
                durability: None,
            },
        );
    }
    let base = RuntimeSnapshot {
        generation: Generation(generation),
        bundle_hash: BundleHash::ZERO,
        routes: RouteSnapshot {
            generation: Generation(generation),
            streams,
        },
        schemas: SchemaSnapshot {
            generation: Generation(generation),
            schemas: BTreeMap::new(),
        },
        transforms: Vec::new(),
        created_at_unix_ms: generation * 1_000,
    };
    let base_len = base.canonical_bytes().unwrap().len();
    let padding = target_size.saturating_sub(base_len) + 256;
    let mut snap = base;
    snap.transforms.push(TransformSpec {
        name: "tag-events".to_owned(),
        stream: "db.events".to_owned(),
        source: format!(".tag = \"p2p-live\"\n# {}\n", "x".repeat(padding)),
    });
    snap.bundle_hash = snap.compute_bundle_hash().unwrap();
    let canonical = snap.canonical_bytes().unwrap();
    assert!(
        canonical.len() >= target_size,
        "ожидался бандл >= {target_size} байт, получено {}",
        canonical.len()
    );
    snap
}

struct Proc {
    child: Option<Child>,
    log_path: PathBuf,
    name: String,
}

impl Proc {
    fn spawn(bin: &Path, config_path: &Path, dir: &Path, name: &str, debug: bool) -> Self {
        let log_path = dir.join(format!("{name}.log"));
        let log_file = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&log_path)
            .unwrap();
        let mut cmd = Command::new(bin);
        cmd.arg("--config")
            .arg(config_path)
            .stdin(Stdio::null())
            .stdout(Stdio::from(log_file.try_clone().unwrap()))
            .stderr(Stdio::from(log_file))
            .env(
                "RUST_LOG",
                if debug {
                    "info,rouse_agent=debug,rouse_p2p=debug"
                } else {
                    "info"
                },
            );
        let child = cmd
            .spawn()
            .unwrap_or_else(|err| panic!("запуск {name}: {err}"));
        Self {
            child: Some(child),
            log_path,
            name: name.to_owned(),
        }
    }

    fn logs(&self) -> String {
        std::fs::read_to_string(&self.log_path).unwrap_or_default()
    }

    fn check_alive(&mut self) {
        if let Some(status) = self.child.as_mut().unwrap().try_wait().unwrap() {
            panic!(
                "процесс {} неожиданно завершился ({status}):\n{}",
                self.name,
                self.logs()
            );
        }
    }

    async fn wait_ready(&mut self, client: &reqwest::Client, url: &str) {
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            self.check_alive();
            if let Ok(resp) = client.get(url).send().await
                && resp.status().is_success()
            {
                return;
            }
            assert!(
                Instant::now() < deadline,
                "HTTP {url} не готов за 10 с ({}):\n{}",
                self.name,
                self.logs()
            );
            tokio::time::sleep(Duration::from_millis(30)).await;
        }
    }

    fn sigterm(&mut self) {
        let mut child = self.child.take().unwrap();
        let sent = Command::new("kill")
            .arg("-TERM")
            .arg(child.id().to_string())
            .status()
            .unwrap();
        assert!(sent.success());
        let deadline = Instant::now() + Duration::from_secs(10);
        while Instant::now() < deadline {
            if let Some(status) = child.try_wait().unwrap() {
                assert!(
                    status.success(),
                    "{} завершился с {status} по SIGTERM:\n{}",
                    self.name,
                    self.logs()
                );
                return;
            }
            std::thread::sleep(Duration::from_millis(25));
        }
        let _ = child.kill();
        let _ = child.wait();
        panic!(
            "{} не завершился по SIGTERM за 10 с:\n{}",
            self.name,
            self.logs()
        );
    }
}

impl Drop for Proc {
    fn drop(&mut self) {
        if let Some(mut child) = self.child.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

#[derive(Default)]
struct ProxyMetrics {
    bundle_requests: AtomicUsize,
    bundle_bytes: AtomicUsize,
    block_bundles: AtomicBool,
}

/// HTTP-прокси перед живым `rouse-control`, считающий обращения к `/v1/bundles/*`.
async fn start_origin_proxy(
    upstream: SocketAddr,
    metrics: Arc<ProxyMetrics>,
) -> (SocketAddr, CancellationToken) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let cancel = CancellationToken::new();
    let cancel_task = cancel.clone();
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(10))
        .build()
        .unwrap();
    tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = cancel_task.cancelled() => break,
                accepted = listener.accept() => {
                    let Ok((stream, _)) = accepted else { break };
                    let metrics = Arc::clone(&metrics);
                    let client = client.clone();
                    tokio::spawn(async move {
                        let service = service_fn(move |mut req: Request<hyper::body::Incoming>| {
                            let metrics = Arc::clone(&metrics);
                            let client = client.clone();
                            async move {
                                let path = req.uri().path().to_owned();
                                let is_bundle_get =
                                    req.method() == Method::GET && path.starts_with("/v1/bundles/");
                                if is_bundle_get {
                                    metrics.bundle_requests.fetch_add(1, Ordering::SeqCst);
                                }
                                if is_bundle_get && metrics.block_bundles.load(Ordering::SeqCst) {
                                    return Ok::<_, Infallible>(
                                        Response::builder()
                                            .status(StatusCode::BAD_GATEWAY)
                                            .body(Full::new(Bytes::from("injected origin outage")).map_err(|never| match never {}).boxed())
                                            .unwrap(),
                                    );
                                }
                                let body = match req.body_mut().collect().await {
                                    Ok(collected) => collected.to_bytes(),
                                    Err(_) => {
                                        return Ok(Response::builder()
                                            .status(StatusCode::BAD_REQUEST)
                                            .body(Full::new(Bytes::new()).map_err(|never| match never {}).boxed())
                                            .unwrap());
                                    }
                                };
                                let url = format!("http://{upstream}{path}");
                                let mut forward = client.request(req.method().clone(), url).body(body);
                                for (name, value) in req.headers() {
                                    if name != hyper::header::HOST && name != hyper::header::CONTENT_LENGTH {
                                        forward = forward.header(name, value);
                                    }
                                }
                                match forward.send().await {
                                    Ok(resp) => {
                                        let status = resp.status();
                                        let content_type = resp.headers().get(CONTENT_TYPE).cloned();
                                        let bytes = resp.bytes().await.unwrap_or_default();
                                        if is_bundle_get {
                                            metrics.bundle_bytes.fetch_add(bytes.len(), Ordering::SeqCst);
                                        }
                                        let mut builder = Response::builder().status(status);
                                        if let Some(ct) = content_type {
                                            builder = builder.header(CONTENT_TYPE, ct);
                                        }
                                        Ok(builder.body(Full::new(bytes).map_err(|never| match never {}).boxed()).unwrap())
                                    }
                                    Err(err) => Ok(Response::builder()
                                        .status(StatusCode::BAD_GATEWAY)
                                        .body(Full::new(Bytes::from(err.to_string())).map_err(|never| match never {}).boxed())
                                        .unwrap()),
                                }
                            }
                        });
                        let _ = http1::Builder::new()
                            .serve_connection(TokioIo::new(stream), service)
                            .await;
                    });
                }
            }
        }
    });
    (addr, cancel)
}

#[derive(Clone)]
struct MaliciousSource {
    bundles: Arc<RwLock<HashMap<BundleHash, Bytes>>>,
    /// Повреждать ли байты чанка (итоговый BLAKE3 не совпадёт).
    corrupt_payload: bool,
}

impl BundleSource for MaliciousSource {
    async fn read_chunk(
        &self,
        hash: BundleHash,
        offset: u64,
        length: u32,
    ) -> Result<Option<ChunkSlice>, String> {
        let guard = self.bundles.read().await;
        let bytes = guard.get(&hash);
        let mut slice =
            bytes.and_then(|b| ChunkSlice::from_bundle(b, offset, length, b.len() as u64));
        if self.corrupt_payload
            && let Some(chunk) = &mut slice
        {
            // Повреждаем байты: узел посчитает chunk_blake3 уже под битый чанк,
            // поэтому сработает проверка итогового BLAKE3 всего бандла.
            chunk.data = Bytes::from(vec![0xEE; chunk.data.len()]);
        }
        Ok(slice)
    }
}

struct RunningNode {
    handle: P2pHandle,
    bundles: Arc<RwLock<HashMap<BundleHash, Bytes>>>,
    cancel: CancellationToken,
    task: Option<tokio::task::JoinHandle<Result<(), rouse_p2p::P2pError>>>,
}

impl RunningNode {
    async fn shutdown(mut self) {
        self.cancel.cancel();
        if let Some(task) = self.task.take() {
            let _ = task.await;
        }
    }
}

async fn start_test_node(
    region: &str,
    bootstrap: Vec<String>,
    source: MaliciousSource,
    seed: u8,
) -> (RunningNode, String) {
    let cancel = CancellationToken::new();
    let node = P2pNode::start(
        P2pConfig {
            listen: free_addr(),
            bootstrap_peers: bootstrap,
            distribution_group: "fleet".into(),
            region: region.into(),
            chunk_bytes: 256 << 10,
            fetch_timeout: Duration::from_secs(10),
            request_timeout: Duration::from_secs(3),
            identity_seed: Some([seed; 32]),
            ..P2pConfig::default()
        },
        Arc::new(source.clone()),
        cancel.child_token(),
    )
    .unwrap();
    let mut node = node;
    let addr = node.wait_listen_addr().await.unwrap();
    (
        RunningNode {
            handle: node.handle,
            bundles: Arc::clone(&source.bundles),
            cancel,
            task: Some(node.task),
        },
        addr,
    )
}

impl Drop for RunningNode {
    fn drop(&mut self) {
        self.cancel.cancel();
    }
}

fn control_toml(listen: SocketAddr, bundle_dir: &Path, p2p_port: u16, relay_addr: &str) -> String {
    format!(
        r#"listen = "{listen}"
bundle_dir = "{}"
tick_interval_ms = 50
gate_staleness_secs = 5

[p2p]
listen = "127.0.0.1:{p2p_port}"
bootstrap_peers = ["{relay_addr}"]
distribution_group = "fleet"
region = "eu-1"
chunk_bytes = 262144
announce_interval_ms = 200
"#,
        bundle_dir.display()
    )
}

fn agent_toml(
    listen: (SocketAddr, u16),
    root: &Path,
    local_gen: u64,
    control_url: &str,
    agent_id: &str,
    cohort: &str,
    bootstrap: &[String],
) -> String {
    let (listen_http, p2p_port) = listen;
    let peers = bootstrap
        .iter()
        .map(|p| format!("\"{p}\""))
        .collect::<Vec<_>>()
        .join(", ");
    format!(
        r#"generation = {local_gen}
listen_http = "{listen_http}"
outbox_dir = "{}/wal"
max_outbox_bytes = 67108864

[ingress]
listen_grpc = "{grpc}"

[routes."db.events"]
default_pool = "default"
policy = {{ type = "explicit" }}

[routes."db.events".pools.default]
compression = "None"
max_in_flight = 4

[[routes."db.events".pools.default.replicas]]
endpoint = "http://127.0.0.1:18123"
weight = 1

[control]
url = "{control_url}"
agent_id = "{agent_id}"
cohort = "{cohort}"
state_dir = "{}/control"
poll_interval_ms = 50
fetch_timeout_ms = 8000

[p2p]
listen = "127.0.0.1:{p2p_port}"
bootstrap_peers = [{peers}]
distribution_group = "fleet"
region = "eu-1"
chunk_bytes = 262144
max_inflight_chunks = 8
max_inflight_per_peer = 2
fetch_timeout_ms = 1500
request_timeout_ms = 600
peer_failure_threshold = 2
peer_cooldown_ms = 5000
"#,
        root.display(),
        root.display(),
        grpc = free_addr(),
    )
}

async fn put_bundle(
    client: &reqwest::Client,
    base_url: &str,
    snap: &RuntimeSnapshot,
) -> BundleHash {
    let bytes = snap.canonical_bytes().unwrap();
    let hash = BundleHash::compute(&bytes);
    let resp = client
        .put(format!("{base_url}/v1/bundles/{hash}"))
        .header(reqwest::header::CONTENT_TYPE, "application/json")
        .body(bytes)
        .send()
        .await
        .unwrap();
    assert!(
        resp.status().is_success(),
        "PUT bundle {hash}: {}",
        resp.text().await.unwrap()
    );
    hash
}

async fn publish_rollout(
    client: &reqwest::Client,
    base_url: &str,
    snap: &RuntimeSnapshot,
    previous_known_good: Option<BundleHash>,
    waves: Vec<Vec<&str>>,
) -> BundleHash {
    let hash = put_bundle(client, base_url, snap).await;
    let body = json!({
        "manifest": {
            "generation": snap.generation.0,
            "bundle_hash": hash.to_hex(),
            "previous_known_good": previous_known_good.map(|h| h.to_hex()),
            "target_cohorts": waves.iter().flatten().copied().collect::<Vec<_>>(),
            "created_at_unix_ms": now_ms(),
        },
        "waves": waves,
        "policy": {
            "ack_quorum_bps": 10_000,
            "ack_timeout_ms": 8_000,
            "observation_window_ms": 100,
            "gate_interval_ms": 25,
            "agent_ttl_ms": 15_000,
            "rollback_on_failure": false,
            "gates": [],
        },
    });
    let resp = client
        .post(format!("{base_url}/v1/rollouts"))
        .header(reqwest::header::CONTENT_TYPE, "application/json")
        .body(serde_json::to_vec(&body).unwrap())
        .send()
        .await
        .unwrap();
    assert!(
        resp.status().is_success(),
        "POST /v1/rollouts gen {}: {}",
        snap.generation.0,
        resp.text().await.unwrap()
    );
    hash
}

async fn wait_rollout<F>(
    client: &reqwest::Client,
    base_url: &str,
    generation: u64,
    mut pred: F,
    timeout: Duration,
) -> Value
where
    F: FnMut(&Value) -> bool,
{
    let url = format!("{base_url}/v1/rollouts/{generation}");
    let deadline = Instant::now() + timeout;
    let mut last = Value::Null;
    loop {
        if let Ok(resp) = client.get(&url).send().await
            && resp.status().is_success()
        {
            last = serde_json::from_slice(&resp.bytes().await.unwrap()).unwrap();
            if pred(&last) {
                return last;
            }
        }
        assert!(
            Instant::now() < deadline,
            "rollout {generation} не достиг условия за {timeout:?}; последний статус: {last}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

async fn wait_agent_gen(
    client: &reqwest::Client,
    addr: SocketAddr,
    expected: u64,
    timeout: Duration,
) {
    let deadline = Instant::now() + timeout;
    let mut last_seen = 0;
    loop {
        if let Ok(resp) = client.get(format!("http://{addr}/metrics")).send().await
            && resp.status().is_success()
        {
            let body = resp.text().await.unwrap_or_default();
            last_seen = body
                .lines()
                .find_map(|line| line.strip_prefix("rouse_config_active_generation "))
                .and_then(|v| v.trim().parse::<u64>().ok())
                .unwrap_or(0);
            if last_seen == expected {
                return;
            }
        }
        assert!(
            Instant::now() < deadline,
            "агент {addr} не активировал gen {expected} (текущий {last_seen})"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

fn read_agent_cache(root: &Path) -> CacheState {
    DiskBundleCache::open(root.join("control"))
        .unwrap()
        .load_state()
        .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn live_control_and_three_agents_offload_8mib_via_p2p_and_sigterm() {
    let tmp = TempDir::new().unwrap();
    let client = reqwest::Client::new();

    // 1. Региональный relay с известным PeerId, к которому подключаются Control и 3 агента.
    let relay_bundles = Arc::new(RwLock::new(HashMap::new()));
    let (relay, relay_addr) = start_test_node(
        "eu-1",
        Vec::new(),
        MaliciousSource {
            bundles: Arc::clone(&relay_bundles),
            corrupt_payload: false,
        },
        7,
    )
    .await;

    // 2. Живой процесс rouse-control с [p2p].
    let control_addr = free_addr();
    let control_url = format!("http://{control_addr}");
    let cdir = tmp.path().join("control");
    let ccfg = tmp.path().join("control.toml");
    std::fs::write(
        &ccfg,
        control_toml(control_addr, &cdir, free_addr().port(), &relay_addr),
    )
    .unwrap();
    let mut control = Proc::spawn(&control_binary(), &ccfg, tmp.path(), "control", true);
    control
        .wait_ready(&client, &format!("{control_url}/v1/health"))
        .await;

    // 3. Прокси перед Control для точного подсчёта HTTP-запросов бандла.
    let metrics = Arc::new(ProxyMetrics::default());
    let (proxy_addr, proxy_cancel) = start_origin_proxy(control_addr, Arc::clone(&metrics)).await;
    let proxy_url = format!("http://{proxy_addr}");

    // 4. Региональный relay прогревает бандл 8 МиБ (gen 6) от Control по P2P до подключения агентов.
    //    Холодный старт с одновременным подключением пустых пиров вынесен в регрессионный тест
    //    `m14_control_p2p_repro.rs` (дефект M14-P2P-1: глобальный лимит total_errors > 8).
    let v6 = large_snapshot(6, Some("db.orders"), 8 * 1024 * 1024);
    let v6_bytes = v6.canonical_bytes().unwrap();
    let v6_len = v6_bytes.len();
    let v6_hash = BundleHash::compute(&v6_bytes);
    put_bundle(&client, &control_url, &v6).await;
    let fetched_by_relay = relay
        .handle
        .fetch(v6_hash, 64 << 20)
        .await
        .expect("прогретый relay должен скачать бандл у Control по P2P");
    assert_eq!(fetched_by_relay.len(), v6_len);
    relay
        .bundles
        .write()
        .await
        .insert(v6_hash, fetched_by_relay);

    // 5. Три живых процесса rouse-agent (canary + 2 агента основной волны).
    let v5 = large_snapshot(5, None, 4096);
    let mut agents = Vec::new();
    let mut agent_roots = Vec::new();
    let mut agent_addrs = Vec::new();
    let mut boot_hash = None;
    for (idx, cohort) in [(1, "canary"), (2, "main"), (3, "main")] {
        let addr = free_addr();
        let root = tmp.path().join(format!("a{idx}"));
        std::fs::create_dir_all(&root).unwrap();
        let cfg_path = tmp.path().join(format!("agent{idx}.toml"));
        std::fs::write(
            &cfg_path,
            agent_toml(
                (addr, free_addr().port()),
                &root,
                5,
                &proxy_url,
                &format!("agent-{idx}"),
                cohort,
                std::slice::from_ref(&relay_addr),
            ),
        )
        .unwrap();
        let local_src =
            LocalConfigSource::new(&cfg_path, Arc::new(rouse_core::SnapshotStore::default()));
        let local_hash = local_src.load().await.unwrap().bundle_hash;
        assert_eq!(*boot_hash.get_or_insert(local_hash), local_hash);
        let mut proc = Proc::spawn(
            Path::new(env!("CARGO_BIN_EXE_rouse-agent")),
            &cfg_path,
            &root,
            &format!("agent{idx}"),
            true,
        );
        proc.wait_ready(&client, &format!("http://{addr}/metrics"))
            .await;
        wait_agent_gen(&client, addr, 5, Duration::from_secs(5)).await;
        agents.push(proc);
        agent_roots.push(root);
        agent_addrs.push(addr);
    }

    // Ждём формирования gossipsub mesh между Control, relay и агентами.
    let boot_hash = boot_hash.expect("локальный хеш первого агента");
    tokio::time::sleep(Duration::from_millis(1500)).await;

    // 6. Публикуем canonical-бандл ~8 МиБ (gen 6) в две волны: canary -> main.
    put_bundle(&client, &control_url, &v5).await;
    let started = Instant::now();
    let published_hash = publish_rollout(
        &client,
        &control_url,
        &v6,
        Some(v5.bundle_hash),
        vec![vec!["canary"], vec!["main"]],
    )
    .await;
    assert_eq!(published_hash, v6_hash);
    relay.handle.announce(Generation(6), v6_hash).await.unwrap();

    let done = wait_rollout(
        &client,
        &control_url,
        6,
        |s| s["phase"].as_str() == Some("completed"),
        Duration::from_secs(30),
    )
    .await;
    let elapsed = started.elapsed();
    assert_eq!(done["phase"].as_str(), Some("completed"), "{done}");
    for addr in &agent_addrs {
        wait_agent_gen(&client, *addr, 6, Duration::from_secs(5)).await;
    }

    // Ключевая проверка offload: ни один агент не запросил бандл по HTTP у Control.
    assert_eq!(
        metrics.bundle_requests.load(Ordering::SeqCst),
        0,
        "при живых P2P-пирах HTTP origin не должен отдавать бандл"
    );
    assert_eq!(metrics.bundle_bytes.load(Ordering::SeqCst), 0);

    for (idx, (root, proc)) in agent_roots.iter().zip(agents.iter()).enumerate() {
        let state = read_agent_cache(root);
        assert_eq!(
            state.active.as_ref().map(|a| a.bundle_hash),
            Some(v6_hash),
            "активный бандл агента #{idx}"
        );
        assert_eq!(
            state.previous_known_good.as_ref().map(|a| a.bundle_hash),
            Some(boot_hash),
            "previous_known_good агента #{idx}"
        );
        assert!(
            proc.logs().contains("бандл получен через P2P"),
            "в логах агента #{} нет подтверждения P2P-загрузки:\n{}",
            idx + 1,
            proc.logs()
        );
    }
    eprintln!(
        "M14 LIVE P2P: бандл {} байт распространён на 3 процесса за {elapsed:?}, HTTP origin bytes = 0",
        v6_len
    );

    // 7. SIGTERM для всех агентов и Control — штатный выход с кодом 0.
    for mut proc in agents {
        proc.sigterm();
    }
    control.sigterm();
    relay.shutdown().await;
    proxy_cancel.cancel();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn live_malicious_seeder_and_dead_p2p_fallback_to_https_preserve_known_good() {
    let tmp = TempDir::new().unwrap();
    let client = reqwest::Client::new();

    let (relay, relay_addr) = start_test_node(
        "eu-1",
        Vec::new(),
        MaliciousSource {
            bundles: Arc::new(RwLock::new(HashMap::new())),
            corrupt_payload: false,
        },
        11,
    )
    .await;

    let v6 = large_snapshot(6, Some("db.orders"), 4 * 1024 * 1024);
    let v6_bytes = Bytes::from(v6.canonical_bytes().unwrap());
    let v6_hash = BundleHash::compute(&v6_bytes);
    let malicious_bundles = Arc::new(RwLock::new(HashMap::from([(v6_hash, v6_bytes.clone())])));
    // Вредоносный сидер объявляет нужный хеш и отдаёт повреждённые байты с валидным chunk_blake3.
    let (malicious, malicious_addr) = start_test_node(
        "eu-1",
        vec![relay_addr.clone()],
        MaliciousSource {
            bundles: Arc::clone(&malicious_bundles),
            corrupt_payload: true,
        },
        13,
    )
    .await;

    let control_addr = free_addr();
    let control_url = format!("http://{control_addr}");
    let cdir = tmp.path().join("control");
    let ccfg = tmp.path().join("control.toml");
    std::fs::write(
        &ccfg,
        control_toml(control_addr, &cdir, free_addr().port(), &relay_addr),
    )
    .unwrap();
    let mut control = Proc::spawn(&control_binary(), &ccfg, tmp.path(), "control", true);
    control
        .wait_ready(&client, &format!("{control_url}/v1/health"))
        .await;

    let metrics = Arc::new(ProxyMetrics::default());
    let (proxy_addr, proxy_cancel) = start_origin_proxy(control_addr, Arc::clone(&metrics)).await;
    let proxy_url = format!("http://{proxy_addr}");

    let mut agents = Vec::new();
    let mut agent_roots = Vec::new();
    let mut agent_cfgs = Vec::new();
    let mut agent_addrs = Vec::new();
    for idx in [1, 2] {
        let addr = free_addr();
        let root = tmp.path().join(format!("a{idx}"));
        std::fs::create_dir_all(&root).unwrap();
        let cfg_path = tmp.path().join(format!("agent{idx}.toml"));
        let peers = vec![malicious_addr.clone(), relay_addr.clone()];
        std::fs::write(
            &cfg_path,
            agent_toml(
                (addr, free_addr().port()),
                &root,
                5,
                &proxy_url,
                &format!("agent-{idx}"),
                "main",
                &peers,
            ),
        )
        .unwrap();
        let local_src =
            LocalConfigSource::new(&cfg_path, Arc::new(rouse_core::SnapshotStore::default()));
        let boot_snap = local_src.load().await.unwrap();
        let mut proc = Proc::spawn(
            Path::new(env!("CARGO_BIN_EXE_rouse-agent")),
            &cfg_path,
            &root,
            &format!("agent{idx}"),
            true,
        );
        proc.wait_ready(&client, &format!("http://{addr}/metrics"))
            .await;
        wait_agent_gen(&client, addr, 5, Duration::from_secs(5)).await;
        agents.push(proc);
        agent_roots.push(root);
        agent_cfgs.push((cfg_path, boot_snap));
        agent_addrs.push(addr);
    }

    tokio::time::sleep(Duration::from_millis(1200)).await;
    malicious
        .handle
        .announce(Generation(6), v6_hash)
        .await
        .unwrap();

    put_bundle(&client, &control_url, &agent_cfgs[0].1).await;
    publish_rollout(
        &client,
        &control_url,
        &v6,
        Some(agent_cfgs[0].1.bundle_hash),
        vec![vec!["main"]],
    )
    .await;
    wait_rollout(
        &client,
        &control_url,
        6,
        |s| s["phase"].as_str() == Some("completed"),
        Duration::from_secs(30),
    )
    .await;
    for addr in &agent_addrs {
        wait_agent_gen(&client, *addr, 6, Duration::from_secs(5)).await;
    }

    assert_eq!(
        metrics.bundle_requests.load(Ordering::SeqCst),
        2,
        "оба агента должны уйти на HTTPS origin после повреждённых чанков"
    );
    assert_eq!(
        metrics.bundle_bytes.load(Ordering::SeqCst),
        2 * v6_bytes.len(),
        "origin отдаёт ровно 2 корректные копии бандла"
    );
    for (root, (_, boot_snap)) in agent_roots.iter().zip(agent_cfgs.iter()) {
        let state = read_agent_cache(root);
        assert_eq!(state.active.as_ref().map(|a| a.bundle_hash), Some(v6_hash));
        assert_eq!(
            state.previous_known_good.as_ref().map(|a| a.bundle_hash),
            Some(boot_snap.bundle_hash)
        );
    }
    for mut proc in agents {
        proc.sigterm();
    }

    // Рестарт первого агента при полностью недоступных Control и P2P:
    // он обязан восстановить активный v6 из локального known-good и ответить 202 на ingress.
    control.sigterm();
    relay.shutdown().await;
    malicious.shutdown().await;
    proxy_cancel.cancel();

    let addr = agent_addrs[0];
    let mut restarted = Proc::spawn(
        Path::new(env!("CARGO_BIN_EXE_rouse-agent")),
        &agent_cfgs[0].0,
        &agent_roots[0],
        "agent1-restart",
        false,
    );
    restarted
        .wait_ready(&client, &format!("http://{addr}/metrics"))
        .await;
    wait_agent_gen(&client, addr, 6, Duration::from_secs(5)).await;
    let resp = client
        .post(format!("http://{addr}/v1/batches"))
        .header("x-rouse-table", "db.events")
        .header("x-rouse-format", "native")
        .body(b"known-good-alive".as_slice())
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), reqwest::StatusCode::ACCEPTED);
    restarted.sigterm();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn live_dead_p2p_and_origin_outage_keep_known_good_until_https_recovers() {
    let tmp = TempDir::new().unwrap();
    let client = reqwest::Client::new();

    let control_addr = free_addr();
    let control_url = format!("http://{control_addr}");
    let cdir = tmp.path().join("control");
    let ccfg = tmp.path().join("control.toml");
    // Недоступный bootstrap-пир: P2P fetch завершается ошибкой NoPeers сразу.
    let dead_peer = format!(
        "/ip4/127.0.0.1/tcp/1/p2p/{}",
        "12D3KooWQiW8MzfYwHLJbe9qHWj4w1RskLbEA6ZP6rKvUKTqMUb9"
    );
    std::fs::write(
        &ccfg,
        control_toml(control_addr, &cdir, free_addr().port(), &dead_peer),
    )
    .unwrap();
    let mut control = Proc::spawn(&control_binary(), &ccfg, tmp.path(), "control", false);
    control
        .wait_ready(&client, &format!("{control_url}/v1/health"))
        .await;

    let metrics = Arc::new(ProxyMetrics::default());
    metrics.block_bundles.store(true, Ordering::SeqCst);
    let (proxy_addr, proxy_cancel) = start_origin_proxy(control_addr, Arc::clone(&metrics)).await;
    let proxy_url = format!("http://{proxy_addr}");

    let root = tmp.path().join("a1");
    std::fs::create_dir_all(&root).unwrap();
    let addr = free_addr();
    let cfg_path = tmp.path().join("agent1.toml");
    std::fs::write(
        &cfg_path,
        agent_toml(
            (addr, free_addr().port()),
            &root,
            5,
            &proxy_url,
            "agent-1",
            "main",
            std::slice::from_ref(&dead_peer),
        ),
    )
    .unwrap();
    let mut agent = Proc::spawn(
        Path::new(env!("CARGO_BIN_EXE_rouse-agent")),
        &cfg_path,
        &root,
        "agent1",
        false,
    );
    agent
        .wait_ready(&client, &format!("http://{addr}/metrics"))
        .await;
    wait_agent_gen(&client, addr, 5, Duration::from_secs(5)).await;
    let boot_snap =
        LocalConfigSource::new(&cfg_path, Arc::new(rouse_core::SnapshotStore::default()))
            .load()
            .await
            .unwrap();
    let boot_hash = boot_snap.bundle_hash;

    let v6 = large_snapshot(6, Some("db.orders"), 1024 * 1024);
    put_bundle(&client, &control_url, &boot_snap).await;
    publish_rollout(
        &client,
        &control_url,
        &v6,
        Some(boot_hash),
        vec![vec!["main"]],
    )
    .await;

    // Ждём как минимум одну попытку скачивания: и P2P, и HTTPS origin недоступны.
    let deadline = Instant::now() + Duration::from_secs(5);
    while metrics.bundle_requests.load(Ordering::SeqCst) == 0 {
        if Instant::now() >= deadline {
            panic!("агент не попытался скачать v6 через HTTPS fallback");
        }
        tokio::time::sleep(Duration::from_millis(40)).await;
    }
    tokio::time::sleep(Duration::from_millis(400)).await;

    wait_agent_gen(&client, addr, 5, Duration::from_secs(2)).await;
    let state = read_agent_cache(&root);
    assert_eq!(
        state.active.as_ref().map(|a| a.bundle_hash),
        Some(boot_hash),
        "при сбое и P2P, и origin активный known-good не должен меняться"
    );
    let resp = client
        .post(format!("http://{addr}/v1/batches"))
        .header("x-rouse-table", "db.events")
        .header("x-rouse-format", "native")
        .body(b"still-on-known-good".as_slice())
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), reqwest::StatusCode::ACCEPTED);

    // Восстанавливаем origin: отклонённый rollout 6 остаётся aborted,
    // поэтому публикуем следующее поколение 7 — агент скачивает его по HTTPS.
    metrics.block_bundles.store(false, Ordering::SeqCst);
    let v7 = large_snapshot(7, Some("db.orders"), 1024 * 1024);
    publish_rollout(
        &client,
        &control_url,
        &v7,
        Some(boot_hash),
        vec![vec!["main"]],
    )
    .await;
    wait_rollout(
        &client,
        &control_url,
        7,
        |s| s["phase"].as_str() == Some("completed"),
        Duration::from_secs(20),
    )
    .await;
    wait_agent_gen(&client, addr, 7, Duration::from_secs(5)).await;
    assert_eq!(
        read_agent_cache(&root)
            .active
            .as_ref()
            .map(|a| a.bundle_hash),
        Some(v7.bundle_hash)
    );
    assert!(metrics.bundle_requests.load(Ordering::SeqCst) >= 2);

    agent.sigterm();
    control.sigterm();
    proxy_cancel.cancel();
}
