//! Независимые сквозные интеграционные и fault-тесты M13 на живых OS-процессах
//! `rouse-control` и `rouse-agent` (HTTP Control plane).
//!
//! В отличие от модульных тестов с моками, здесь оба бинарника запускаются как реальные
//! процессы с TCP-слушателями, локальными WAL/BundleStore/DiskBundleCache и реальными сигналами.

#![cfg(all(feature = "control-http", unix))]

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::os::unix::process::ExitStatusExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::time::{Duration, Instant};

use http_body_util::BodyExt;
#[cfg(feature = "control-nats")]
use rouse_agent::control::ManifestSource;
use rouse_agent::control::{CacheState, DiskBundleCache};
use rouse_agent::{ConfigSource, LocalConfigSource};
use rouse_core::{
    BundleHash, Compression, Generation, PoolConfig, ReplicaConfig, RouteSnapshot, RuntimeSnapshot,
    SchemaSnapshot, ShardPolicy, StreamRoute,
};
use serde_json::{Value, json};
use tempfile::TempDir;

fn control_binary() -> Option<PathBuf> {
    let sibling = Path::new(env!("CARGO_BIN_EXE_rouse-agent")).with_file_name("rouse-control");
    sibling.is_file().then_some(sibling)
}

fn free_addr() -> SocketAddr {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    listener.local_addr().unwrap()
}

fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
}

fn sample_snapshot(generation: u64, extra_stream: Option<&str>) -> RuntimeSnapshot {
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
    let mut snap = RuntimeSnapshot {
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
    snap.bundle_hash = snap.compute_bundle_hash().unwrap();
    snap
}

struct Proc {
    child: Option<Child>,
    log_path: PathBuf,
    name: &'static str,
}

impl Proc {
    fn spawn(bin: &Path, config_path: &Path, dir: &Path, name: &'static str) -> Self {
        let log_path = dir.join(format!("{name}.log"));
        let log_file = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&log_path)
            .unwrap();
        let child = Command::new(bin)
            .arg("--config")
            .arg(config_path)
            .stdin(Stdio::null())
            .stdout(Stdio::from(log_file.try_clone().unwrap()))
            .stderr(Stdio::from(log_file))
            .spawn()
            .unwrap_or_else(|err| panic!("запуск {name}: {err}"));
        Self {
            child: Some(child),
            log_path,
            name,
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
                "HTTP {url} не готов за 10 с:\n{}",
                self.logs()
            );
            tokio::time::sleep(Duration::from_millis(30)).await;
        }
    }

    fn sigkill(&mut self) {
        let mut child = self.child.take().unwrap();
        child.kill().unwrap();
        let status = child.wait().unwrap();
        assert_eq!(status.signal(), Some(9), "ожидался SIGKILL: {status}");
    }

    fn sigint(&mut self) {
        let mut child = self.child.take().unwrap();
        let sent = Command::new("kill")
            .arg("-INT")
            .arg(child.id().to_string())
            .status()
            .unwrap();
        assert!(sent.success());
        let deadline = Instant::now() + Duration::from_secs(10);
        while Instant::now() < deadline {
            if let Some(status) = child.try_wait().unwrap() {
                assert!(
                    status.success(),
                    "{} завершился с {status}:\n{}",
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
            "{} не завершился по SIGINT за 10 с:\n{}",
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

fn control_toml(listen: SocketAddr, bundle_dir: &Path, extra: &str) -> String {
    format!(
        "listen = \"{listen}\"\nbundle_dir = \"{}\"\ntick_interval_ms = 50\ngate_staleness_secs = 5\n{extra}\n",
        bundle_dir.display()
    )
}

fn agent_toml(
    listen_http: SocketAddr,
    root: &Path,
    local_gen: u64,
    control_url: &str,
    agent_id: &str,
    cohort: &str,
) -> String {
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
fetch_timeout_ms = 5000
"#,
        root.display(),
        root.display(),
        grpc = free_addr(),
    )
}

async fn wait_http(client: &reqwest::Client, url: &str, timeout: Duration) -> String {
    let deadline = Instant::now() + timeout;
    loop {
        if let Ok(resp) = client.get(url).send().await
            && resp.status().is_success()
        {
            return resp.text().await.unwrap_or_default();
        }
        assert!(
            Instant::now() < deadline,
            "HTTP {url} не готов за {timeout:?}"
        );
        tokio::time::sleep(Duration::from_millis(30)).await;
    }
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
        tokio::time::sleep(Duration::from_millis(40)).await;
    }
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
    extra_policy: Value,
) -> BundleHash {
    let hash = put_bundle(client, base_url, snap).await;
    let mut policy = json!({
        "ack_quorum_bps": 10_000,
        "ack_timeout_ms": 5_000,
        "observation_window_ms": 100,
        "gate_interval_ms": 25,
        "agent_ttl_ms": 15_000,
        "rollback_on_failure": false,
        "gates": [],
    });
    if let (Some(obj), Some(extra)) = (policy.as_object_mut(), extra_policy.as_object()) {
        for (k, v) in extra {
            obj.insert(k.clone(), v.clone());
        }
    }
    let waves: Vec<Vec<&str>> = waves;
    let body = json!({
        "manifest": {
            "generation": snap.generation.0,
            "bundle_hash": hash.to_hex(),
            "previous_known_good": previous_known_good.map(|h| h.to_hex()),
            "target_cohorts": waves.iter().flatten().copied().collect::<Vec<_>>(),
            "created_at_unix_ms": now_ms(),
        },
        "waves": waves,
        "policy": policy,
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

async fn agent_active_gen(client: &reqwest::Client, addr: SocketAddr) -> u64 {
    let body = client
        .get(format!("http://{addr}/metrics"))
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    body.lines()
        .find_map(|line| line.strip_prefix("rouse_config_active_generation "))
        .and_then(|v| v.trim().parse::<u64>().ok())
        .unwrap_or(0)
}

async fn post_batch(
    client: &reqwest::Client,
    addr: SocketAddr,
    stream: &str,
) -> reqwest::StatusCode {
    client
        .post(format!("http://{addr}/v1/batches"))
        .header("x-rouse-table", stream)
        .header("x-rouse-format", "native")
        .body(b"live-e2e".as_slice())
        .send()
        .await
        .unwrap()
        .status()
}

fn read_agent_cache(root: &Path) -> CacheState {
    DiskBundleCache::open(root.join("control"))
        .unwrap()
        .load_state()
        .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn live_http_rollout_canary_main_with_local_lkg_e2e() {
    let Some(control_bin) = control_binary() else {
        eprintln!("бинарь rouse-control не собран — живой E2E пропущен");
        return;
    };
    let tmp = TempDir::new().unwrap();
    let control_addr = free_addr();
    let agent1_addr = free_addr();
    let agent2_addr = free_addr();
    let control_url = format!("http://{control_addr}");
    let client = reqwest::Client::new();

    // 1. Агент canary стартует ДО Control с локальным known-good поколением 5.
    let v5 = sample_snapshot(5, None);
    let cfg1 = tmp.path().join("agent1.toml");
    std::fs::write(
        &cfg1,
        agent_toml(
            agent1_addr,
            &tmp.path().join("a1"),
            5,
            &control_url,
            "agent-1",
            "canary",
        ),
    )
    .unwrap();
    let local_src = LocalConfigSource::new(&cfg1, Arc::new(rouse_core::SnapshotStore::default()));
    let local_snap = local_src.load().await.unwrap();
    assert_eq!(local_snap.bundle_hash, v5.bundle_hash);
    let mut agent1 = Proc::spawn(
        Path::new(env!("CARGO_BIN_EXE_rouse-agent")),
        &cfg1,
        tmp.path(),
        "agent1",
    );
    wait_http(
        &client,
        &format!("http://{agent1_addr}/metrics"),
        Duration::from_secs(10),
    )
    .await;
    assert_eq!(agent_active_gen(&client, agent1_addr).await, 5);
    let boot_cache = read_agent_cache(&tmp.path().join("a1"));
    let boot_hash = boot_cache.active.as_ref().unwrap().bundle_hash;
    assert_eq!(
        boot_hash, v5.bundle_hash,
        "canonical hash локального TOML совпадает"
    );

    // 2. Поднимаем новый Control на loopback: агент регистрируется через poll с active_generation=5.
    let cdir = tmp.path().join("control");
    let ccfg = tmp.path().join("control.toml");
    std::fs::write(&ccfg, control_toml(control_addr, &cdir, "")).unwrap();
    let mut control = Proc::spawn(&control_bin, &ccfg, tmp.path(), "control");
    wait_http(
        &client,
        &format!("{control_url}/v1/health"),
        Duration::from_secs(10),
    )
    .await;

    // Ждём, пока Control узнает активный хеш агента из его периодического poll.
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let state: Value = serde_json::from_str(
            &std::fs::read_to_string(cdir.join("rollout_state.json")).unwrap_or_default(),
        )
        .unwrap_or(Value::Null);
        let matches = state
            .pointer("/agents/agent-1/active_hash")
            .and_then(Value::as_str)
            == Some(boot_hash.to_hex().as_str());
        if matches {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "Control не узнал LKG агента: {state}"
        );
        tokio::time::sleep(Duration::from_millis(40)).await;
    }

    // 3. Публикуем gen 6 (новый маршрут db.orders) с canary + main волнами.
    let v6 = sample_snapshot(6, Some("db.orders"));
    put_bundle(&client, &control_url, &v5).await;
    let v6_hash = publish_rollout(
        &client,
        &control_url,
        &v6,
        Some(v5.bundle_hash),
        vec![vec!["canary"], vec!["main"]],
        Value::Null,
    )
    .await;

    let canary_done = wait_rollout(
        &client,
        &control_url,
        6,
        |s| {
            s["cohorts"][0]["activated"] == 1
                && matches!(
                    s["phase"].as_str(),
                    Some("promoting" | "completed" | "observing")
                )
        },
        Duration::from_secs(8),
    )
    .await;
    assert!(
        matches!(
            canary_done["phase"].as_str(),
            Some("observing" | "promoting" | "completed")
        ),
        "финальная стадия или ошибка: {canary_done}"
    );

    // Поднимаем агента основной волны (тоже с локальным gen 5).
    let cfg2 = tmp.path().join("agent2.toml");
    std::fs::write(
        &cfg2,
        agent_toml(
            agent2_addr,
            &tmp.path().join("a2"),
            5,
            &control_url,
            "agent-2",
            "main",
        ),
    )
    .unwrap();
    let mut agent2 = Proc::spawn(
        Path::new(env!("CARGO_BIN_EXE_rouse-agent")),
        &cfg2,
        tmp.path(),
        "agent2",
    );
    wait_http(
        &client,
        &format!("http://{agent2_addr}/metrics"),
        Duration::from_secs(10),
    )
    .await;

    let final_status = wait_rollout(
        &client,
        &control_url,
        6,
        |s| s["phase"] == "completed",
        Duration::from_secs(10),
    )
    .await;
    assert_eq!(final_status["bundle_hash"], v6_hash.to_hex());
    assert_eq!(final_status["cohorts"][1]["activated"], 1, "{final_status}");

    // 4. Проверяем /metrics и реальный SnapshotStore через HTTP ingest нового маршрута.
    assert_eq!(agent_active_gen(&client, agent1_addr).await, 6);
    assert_eq!(agent_active_gen(&client, agent2_addr).await, 6);
    assert_eq!(
        post_batch(&client, agent1_addr, "db.orders").await,
        reqwest::StatusCode::ACCEPTED,
        "новый маршрут db.orders доступен в SnapshotStore"
    );
    assert_eq!(
        post_batch(&client, agent1_addr, "db.unknown").await,
        reqwest::StatusCode::BAD_REQUEST
    );
    let cache1 = read_agent_cache(&tmp.path().join("a1"));
    assert_eq!(cache1.active.as_ref().unwrap().generation, Generation(6));
    assert_eq!(
        cache1.previous_known_good.as_ref().unwrap().bundle_hash,
        v5.bundle_hash
    );

    agent1.sigint();
    agent2.sigint();
    control.sigint();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn live_offline_restart_and_tampered_bundle_rejected() {
    let Some(control_bin) = control_binary() else {
        eprintln!("бинарь rouse-control не собран — живой E2E пропущен");
        return;
    };
    let tmp = TempDir::new().unwrap();
    let control_addr = free_addr();
    let agent_addr = free_addr();
    let control_url = format!("http://{control_addr}");
    let client = reqwest::Client::new();

    let cdir = tmp.path().join("control");
    let ccfg = tmp.path().join("control.toml");
    std::fs::write(&ccfg, control_toml(control_addr, &cdir, "")).unwrap();
    let mut control = Proc::spawn(&control_bin, &ccfg, tmp.path(), "control");
    wait_http(
        &client,
        &format!("{control_url}/v1/health"),
        Duration::from_secs(10),
    )
    .await;

    let v1 = sample_snapshot(1, None);
    let v2 = sample_snapshot(2, Some("db.orders"));
    put_bundle(&client, &control_url, &v1).await;
    let cfg = tmp.path().join("agent.toml");
    let aroot = tmp.path().join("a1");
    std::fs::write(
        &cfg,
        agent_toml(agent_addr, &aroot, 1, &control_url, "agent-1", "canary"),
    )
    .unwrap();
    let mut agent = Proc::spawn(
        Path::new(env!("CARGO_BIN_EXE_rouse-agent")),
        &cfg,
        tmp.path(),
        "agent",
    );
    wait_http(
        &client,
        &format!("http://{agent_addr}/metrics"),
        Duration::from_secs(10),
    )
    .await;

    publish_rollout(
        &client,
        &control_url,
        &v2,
        Some(v1.bundle_hash),
        vec![vec!["canary"]],
        Value::Null,
    )
    .await;
    wait_rollout(
        &client,
        &control_url,
        2,
        |s| s["phase"] == "completed",
        Duration::from_secs(8),
    )
    .await;
    assert_eq!(agent_active_gen(&client, agent_addr).await, 2);

    // Останавливаем Control (SIGKILL) и перезапускаем агента: active v2 сохраняется офлайн.
    control.sigkill();
    agent.sigkill();
    let mut offline_agent = Proc::spawn(
        Path::new(env!("CARGO_BIN_EXE_rouse-agent")),
        &cfg,
        tmp.path(),
        "agent-offline",
    );
    wait_http(
        &client,
        &format!("http://{agent_addr}/metrics"),
        Duration::from_secs(10),
    )
    .await;
    assert_eq!(agent_active_gen(&client, agent_addr).await, 2);
    assert_eq!(
        post_batch(&client, agent_addr, "db.orders").await,
        reqwest::StatusCode::ACCEPTED
    );
    offline_agent.sigint();

    // Перезапускаем Control на тех же данных и публикуем v3.
    let control2 = Proc::spawn(&control_bin, &ccfg, tmp.path(), "control2");
    wait_http(
        &client,
        &format!("{control_url}/v1/health"),
        Duration::from_secs(10),
    )
    .await;
    let v3 = sample_snapshot(3, Some("db.payments"));
    put_bundle(&client, &control_url, &v3).await;
    let _keep_control = control2;

    // Запускаем прокси, подменяющий байты бандла v3 (HTTP 200, но другой BLAKE3).
    let rules = Arc::new(ProxyRules::default());
    *rules.tamper_bundle.lock().unwrap() = Some(v3.bundle_hash);
    let proxy_addr = spawn_fault_proxy(control_url.clone(), Arc::clone(&rules)).await;
    let proxy_url = format!("http://{proxy_addr}");
    let cfg_proxy = tmp.path().join("agent-proxy.toml");
    std::fs::write(
        &cfg_proxy,
        agent_toml(agent_addr, &aroot, 1, &proxy_url, "agent-1", "canary"),
    )
    .unwrap();
    let mut agent_proxy = Proc::spawn(
        Path::new(env!("CARGO_BIN_EXE_rouse-agent")),
        &cfg_proxy,
        tmp.path(),
        "agent-proxy",
    );
    wait_http(
        &client,
        &format!("http://{agent_addr}/metrics"),
        Duration::from_secs(10),
    )
    .await;

    let body = json!({
        "manifest": {
            "generation": 3,
            "bundle_hash": v3.bundle_hash.to_hex(),
            "previous_known_good": v3.bundle_hash.to_hex(),
            "target_cohorts": ["canary"],
            "created_at_unix_ms": now_ms(),
        },
        "waves": [["canary"]],
        "policy": { "ack_quorum_bps": 10_000, "ack_timeout_ms": 5_000, "agent_ttl_ms": 15_000 },
    });
    // previous_known_good не может равняться целевому хешу — используем v2.
    let mut body = body;
    body["manifest"]["previous_known_good"] = json!(v2.bundle_hash.to_hex());
    let resp = client
        .post(format!("{control_url}/v1/rollouts"))
        .header(reqwest::header::CONTENT_TYPE, "application/json")
        .body(serde_json::to_vec(&body).unwrap())
        .send()
        .await
        .unwrap();
    assert!(resp.status().is_success(), "{}", resp.text().await.unwrap());

    let status = wait_rollout(
        &client,
        &control_url,
        3,
        |s| matches!(s["phase"].as_str(), Some("aborted" | "failed")),
        Duration::from_secs(8),
    )
    .await;
    assert_eq!(status["phase"], "aborted");
    assert!(
        status["reason"]
            .as_str()
            .unwrap_or("")
            .contains("хеш бандла не совпал"),
        "NACK за подменённые байты: {status}"
    );
    assert_eq!(agent_active_gen(&client, agent_addr).await, 2);
    let cache = read_agent_cache(&aroot);
    assert_eq!(cache.active.as_ref().unwrap().generation, Generation(2));
    let metrics = client
        .get(format!("http://{agent_addr}/metrics"))
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert!(
        metrics
            .lines()
            .any(|l| l.starts_with("rouse_config_activation_errors_total ") && !l.ends_with(" 0")),
        "ожидался счётчик ошибок активации:\n{metrics}"
    );

    agent_proxy.sigint();
}

#[derive(Default)]
struct ProxyRules {
    tamper_bundle: std::sync::Mutex<Option<BundleHash>>,
    /// Переписать `expected_active_hash` в ответе `/desired` для указанного поколения.
    wrong_expected_for_gen: std::sync::Mutex<Option<(u64, BundleHash)>>,
    /// Количество отказов 503 для `Activated` ACK заданного поколения.
    fail_activated: std::sync::Mutex<Option<(u64, u32)>>,
    /// Задержка ответа на скачивание бандла (для SIGKILL посреди загрузки).
    slow_bundle: std::sync::Mutex<Option<BundleHash>>,
    /// Задержка доставки `Activated` ACK (генерация, мс) для воспроизведения гонки отката.
    delay_activated_ms: std::sync::Mutex<Option<(u64, u64)>>,
    /// После выдачи бандла задерживать все последующие запросы агента на N мс.
    after_bundle_hold_ms: std::sync::Mutex<Option<(BundleHash, u64)>>,
    bundle_served: std::sync::atomic::AtomicBool,
    /// Задержка ответа desired для заданного поколения (поколение, мс).
    delay_desired_ms: std::sync::Mutex<Option<(u64, u64)>>,
}

async fn spawn_fault_proxy(upstream: String, rules: Arc<ProxyRules>) -> SocketAddr {
    let addr = free_addr();
    let listener = tokio::net::TcpListener::bind(addr).await.unwrap();
    let client = reqwest::Client::new();
    tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                break;
            };
            let upstream = upstream.clone();
            let client = client.clone();
            let rules = Arc::clone(&rules);
            tokio::spawn(async move {
                let svc = hyper::service::service_fn(
                    move |req: hyper::Request<hyper::body::Incoming>| {
                        let upstream = upstream.clone();
                        let client = client.clone();
                        let rules = Arc::clone(&rules);
                        async move {
                            let path_q = req
                                .uri()
                                .path_and_query()
                                .map(|pq| pq.as_str().to_owned())
                                .unwrap_or_default();
                            let method = req.method().clone();
                            let headers = req.headers().clone();
                            let req_bytes = req.into_body().collect().await.unwrap().to_bytes();

                            let mut reqwest_req =
                                client.request(method.clone(), format!("{upstream}{path_q}"));
                            for (name, value) in &headers {
                                if name != hyper::header::HOST
                                    && name != hyper::header::CONTENT_LENGTH
                                {
                                    reqwest_req = reqwest_req.header(name.as_str(), value.clone());
                                }
                            }
                            let after_bundle_hold = *rules.after_bundle_hold_ms.lock().unwrap();
                            if let Some((hash, hold_ms)) = after_bundle_hold {
                                if rules
                                    .bundle_served
                                    .load(std::sync::atomic::Ordering::SeqCst)
                                {
                                    tokio::time::sleep(Duration::from_millis(hold_ms)).await;
                                } else if path_q == format!("/v1/bundles/{hash}") {
                                    rules
                                        .bundle_served
                                        .store(true, std::sync::atomic::Ordering::SeqCst);
                                }
                            }
                            let delay_ack = *rules.delay_activated_ms.lock().unwrap();
                            if let Ok(report) =
                                serde_json::from_slice::<rouse_core::ApplyReport>(&req_bytes)
                                && report.state == rouse_core::ApplyState::Activated
                                && let Some((ack_gen, delay_ms)) = delay_ack
                                && report.generation.0 == ack_gen
                            {
                                tokio::time::sleep(Duration::from_millis(delay_ms)).await;
                            }
                            let resp = reqwest_req.body(req_bytes.clone()).send().await.unwrap();
                            let mut status = resp.status().as_u16();
                            let mut bytes = resp.bytes().await.unwrap().to_vec();

                            if let Some(hash) = *rules.tamper_bundle.lock().unwrap()
                                && path_q == format!("/v1/bundles/{hash}")
                                && !bytes.is_empty()
                            {
                                bytes[0] ^= 0x01;
                            }
                            let slow_bundle = *rules.slow_bundle.lock().unwrap();
                            if let Some(hash) = slow_bundle
                                && path_q == format!("/v1/bundles/{hash}")
                            {
                                tokio::time::sleep(Duration::from_millis(700)).await;
                            }
                            if path_q.starts_with("/v1/cohorts/") {
                                let wrong_expected = *rules.wrong_expected_for_gen.lock().unwrap();
                                let delay_desired = *rules.delay_desired_ms.lock().unwrap();
                                if let Some((expected_gen, wrong_hash)) = wrong_expected
                                    && let Ok(mut desired) =
                                        serde_json::from_slice::<rouse_core::DesiredManifest>(
                                            &bytes,
                                        )
                                    && desired.manifest.generation.0 == expected_gen
                                {
                                    if let Some((dgen, dms)) = delay_desired
                                        && dgen == expected_gen
                                    {
                                        tokio::time::sleep(Duration::from_millis(dms)).await;
                                    }
                                    desired.expected_active_hash = wrong_hash;
                                    bytes = serde_json::to_vec(&desired).unwrap();
                                }
                            }
                            if method == hyper::Method::POST
                                && path_q == "/v1/reports"
                                && let Ok(report) =
                                    serde_json::from_slice::<rouse_core::ApplyReport>(&req_bytes)
                                && report.state == rouse_core::ApplyState::Activated
                            {
                                let mut guard = rules.fail_activated.lock().unwrap();
                                if let Some((ack_gen, count)) = guard.as_mut()
                                    && *ack_gen == report.generation.0
                                    && *count > 0
                                {
                                    *count -= 1;
                                    status = 503;
                                    bytes = b"injected transient outage".to_vec();
                                }
                            }
                            Ok::<_, std::convert::Infallible>(
                                hyper::Response::builder()
                                    .status(status)
                                    .body(http_body_util::Full::new(bytes::Bytes::from(bytes)))
                                    .unwrap(),
                            )
                        }
                    },
                );
                let _ = hyper::server::conn::http1::Builder::new()
                    .serve_connection(hyper_util::rt::TokioIo::new(stream), svc)
                    .await;
            });
        }
    });
    addr
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn live_unhealthy_canary_rolls_back_heterogeneous_cohort() {
    let Some(control_bin) = control_binary() else {
        eprintln!("бинарь rouse-control не собран — живой E2E пропущен");
        return;
    };
    let tmp = TempDir::new().unwrap();
    let control_addr = free_addr();
    let agent_a_addr = free_addr();
    let agent_b_addr = free_addr();
    let control_url = format!("http://{control_addr}");
    let client = reqwest::Client::new();

    let cdir = tmp.path().join("control");
    let ccfg = tmp.path().join("control.toml");
    std::fs::write(&ccfg, control_toml(control_addr, &cdir, "")).unwrap();
    let mut control = Proc::spawn(&control_bin, &ccfg, tmp.path(), "control");
    wait_http(
        &client,
        &format!("{control_url}/v1/health"),
        Duration::from_secs(10),
    )
    .await;

    let v1 = sample_snapshot(1, None);
    let v2 = sample_snapshot(2, Some("db.orders"));
    publish_rollout(
        &client,
        &control_url,
        &v1,
        None,
        vec![vec!["canary"]],
        Value::Null,
    )
    .await;

    let cfg_a = tmp.path().join("agent_a.toml");
    let root_a = tmp.path().join("a");
    std::fs::write(
        &cfg_a,
        agent_toml(agent_a_addr, &root_a, 1, &control_url, "agent-a", "canary"),
    )
    .unwrap();
    let mut agent_a = Proc::spawn(
        Path::new(env!("CARGO_BIN_EXE_rouse-agent")),
        &cfg_a,
        tmp.path(),
        "agent-a",
    );

    // Агент B получает от Control повреждённый fencing-хеш для gen 2 (имитация гонки/устаревшего состояния).
    // Скачивание бандла B задержано, чтобы Activated(v2) ACK агента A гарантированно
    // зарегистрировался в Control до NACK агента B.
    let rules = Arc::new(ProxyRules::default());
    *rules.wrong_expected_for_gen.lock().unwrap() =
        Some((2, BundleHash::compute(b"stale-fencing-hash")));
    *rules.delay_desired_ms.lock().unwrap() = Some((2, 400));
    let proxy_addr = spawn_fault_proxy(control_url.clone(), Arc::clone(&rules)).await;
    let cfg_b = tmp.path().join("agent_b.toml");
    let root_b = tmp.path().join("b");
    std::fs::write(
        &cfg_b,
        agent_toml(
            agent_b_addr,
            &root_b,
            1,
            &format!("http://{proxy_addr}"),
            "agent-b",
            "canary",
        ),
    )
    .unwrap();
    let mut agent_b = Proc::spawn(
        Path::new(env!("CARGO_BIN_EXE_rouse-agent")),
        &cfg_b,
        tmp.path(),
        "agent-b",
    );
    wait_http(
        &client,
        &format!("http://{agent_a_addr}/metrics"),
        Duration::from_secs(10),
    )
    .await;
    wait_http(
        &client,
        &format!("http://{agent_b_addr}/metrics"),
        Duration::from_secs(10),
    )
    .await;
    wait_rollout(
        &client,
        &control_url,
        1,
        |s| s["phase"] == "completed",
        Duration::from_secs(8),
    )
    .await;

    // Публикуем «плохой» v2 с rollback_on_failure = true: A активирует v2, B отвечает NACK.
    publish_rollout(
        &client,
        &control_url,
        &v2,
        Some(v1.bundle_hash),
        vec![vec!["canary"]],
        json!({ "rollback_on_failure": true }),
    )
    .await;

    let rolled_back = wait_rollout(
        &client,
        &control_url,
        2,
        |s| s["phase"] == "rolled_back",
        Duration::from_secs(10),
    )
    .await;
    assert!(
        rolled_back["reason"]
            .as_str()
            .unwrap_or("")
            .contains("откат")
    );

    // Автоматический откат — новое поколение 3 с семантикой v1.
    let rb_status = wait_rollout(
        &client,
        &control_url,
        3,
        |s| s["phase"] == "completed",
        Duration::from_secs(10),
    )
    .await;
    let expected_rb = v1.rebased(Generation(3), 0).unwrap().bundle_hash;
    // created_at_unix_ms в canonical-бандле обнулён, поэтому хеш отката детерминирован.
    assert_eq!(rb_status["bundle_hash"], expected_rb.to_hex());

    // Разнородный cohort (A был на v2, B оставался на v1) сошёлся на gen 3.
    assert_eq!(agent_active_gen(&client, agent_a_addr).await, 3);
    assert_eq!(agent_active_gen(&client, agent_b_addr).await, 3);
    assert_eq!(
        post_batch(&client, agent_a_addr, "db.orders").await,
        reqwest::StatusCode::BAD_REQUEST
    );
    let cache_a = read_agent_cache(&root_a);
    assert_eq!(cache_a.active.as_ref().unwrap().generation, Generation(3));
    assert_eq!(
        cache_a.previous_known_good.as_ref().unwrap().generation,
        Generation(2),
        "agent A должен был активировать v2 до отката v3\nagent A:\n{}\ncontrol:\n{}",
        agent_a.logs(),
        control.logs()
    );

    agent_a.sigint();
    agent_b.sigint();
    control.sigint();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn live_crash_window_recovers_and_delivers_deferred_ack() {
    let Some(control_bin) = control_binary() else {
        eprintln!("бинарь rouse-control не собран — живой E2E пропущен");
        return;
    };
    let tmp = TempDir::new().unwrap();
    let control_addr = free_addr();
    let agent_addr = free_addr();
    let control_url = format!("http://{control_addr}");
    let client = reqwest::Client::new();

    let cdir = tmp.path().join("control");
    let ccfg = tmp.path().join("control.toml");
    std::fs::write(&ccfg, control_toml(control_addr, &cdir, "")).unwrap();
    let mut control = Proc::spawn(&control_bin, &ccfg, tmp.path(), "control");
    wait_http(
        &client,
        &format!("{control_url}/v1/health"),
        Duration::from_secs(10),
    )
    .await;

    let v1 = sample_snapshot(1, None);
    let v2 = sample_snapshot(2, Some("db.orders"));
    put_bundle(&client, &control_url, &v1).await;
    let rules = Arc::new(ProxyRules::default());
    let proxy_addr = spawn_fault_proxy(control_url.clone(), Arc::clone(&rules)).await;

    let cfg = tmp.path().join("agent.toml");
    let aroot = tmp.path().join("a1");
    std::fs::write(
        &cfg,
        agent_toml(
            agent_addr,
            &aroot,
            1,
            &format!("http://{proxy_addr}"),
            "agent-1",
            "canary",
        ),
    )
    .unwrap();
    let mut agent = Proc::spawn(
        Path::new(env!("CARGO_BIN_EXE_rouse-agent")),
        &cfg,
        tmp.path(),
        "agent",
    );
    wait_http(
        &client,
        &format!("http://{agent_addr}/metrics"),
        Duration::from_secs(10),
    )
    .await;

    // Роняем процесс сразу после записи `prepared` (до CAS) либо сразу после CAS до ACK.
    let state_path = aroot.join("control/state.json");
    let watcher = std::thread::spawn(move || {
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            if let Ok(text) = std::fs::read_to_string(&state_path)
                && let Ok(state) = serde_json::from_str::<CacheState>(&text)
            {
                let prepared_gen2 = state
                    .prepared
                    .as_ref()
                    .is_some_and(|d| d.manifest.generation.0 == 2);
                let active_gen2 = state.active.as_ref().is_some_and(|b| b.generation.0 == 2);
                if prepared_gen2 || active_gen2 {
                    return if prepared_gen2 { "prepared" } else { "active" };
                }
            }
            assert!(
                Instant::now() < deadline,
                "агент не дошёл до окна краха gen 2"
            );
            std::thread::sleep(Duration::from_micros(50));
        }
    });

    *rules.fail_activated.lock().unwrap() = Some((2, 10));
    publish_rollout(
        &client,
        &control_url,
        &v2,
        Some(v1.bundle_hash),
        vec![vec!["canary"]],
        json!({ "ack_timeout_ms": 15_000 }),
    )
    .await;
    let window = watcher.join().unwrap();
    agent.sigkill();
    eprintln!("поймано окно краха: {window}");
    let crashed_state = read_agent_cache(&aroot);
    assert!(
        crashed_state
            .prepared
            .as_ref()
            .is_some_and(|d| d.manifest.generation.0 == 2)
            || crashed_state
                .active
                .as_ref()
                .is_some_and(|b| b.generation.0 == 2)
    );

    // Перезапуск: recovery завершает prepared (если CAS не успел) и доставляет отложенный Activated ACK.
    *rules.fail_activated.lock().unwrap() = None;
    let mut restarted = Proc::spawn(
        Path::new(env!("CARGO_BIN_EXE_rouse-agent")),
        &cfg,
        tmp.path(),
        "agent-restarted",
    );
    wait_http(
        &client,
        &format!("http://{agent_addr}/metrics"),
        Duration::from_secs(10),
    )
    .await;
    wait_rollout(
        &client,
        &control_url,
        2,
        |s| s["phase"] == "completed",
        Duration::from_secs(10),
    )
    .await;
    assert_eq!(agent_active_gen(&client, agent_addr).await, 2);
    assert_eq!(
        post_batch(&client, agent_addr, "db.orders").await,
        reqwest::StatusCode::ACCEPTED
    );
    let final_cache = read_agent_cache(&aroot);
    assert!(final_cache.prepared.is_none());
    assert_eq!(
        final_cache.active.as_ref().unwrap().generation,
        Generation(2)
    );
    assert_eq!(
        final_cache.previous_known_good.as_ref().unwrap().generation,
        Generation(1)
    );

    restarted.sigint();
    control.sigint();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn live_prometheus_gate_failure_stops_and_rolls_back() {
    let Some(control_bin) = control_binary() else {
        eprintln!("бинарь rouse-control не собран — живой E2E пропущен");
        return;
    };
    let tmp = TempDir::new().unwrap();
    let control_addr = free_addr();
    let agent_addr = free_addr();
    let prom_addr = free_addr();
    let control_url = format!("http://{control_addr}");
    let client = reqwest::Client::new();

    // Prometheus-совместимый API с переключаемым значением error_rate.
    let prom_value = Arc::new(std::sync::Mutex::new(0.95_f64));
    let prom_value_srv = Arc::clone(&prom_value);
    let prom_listener = tokio::net::TcpListener::bind(prom_addr).await.unwrap();
    tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = prom_listener.accept().await else {
                break;
            };
            let prom_value_srv = Arc::clone(&prom_value_srv);
            tokio::spawn(async move {
                let svc = hyper::service::service_fn(
                    move |_req: hyper::Request<hyper::body::Incoming>| {
                        let val = *prom_value_srv.lock().unwrap();
                        async move {
                            let body = format!(
                                r#"{{"status":"success","data":{{"resultType":"vector","result":[{{"metric":{{}},"value":[{},"{val}"]}}]}}}}"#,
                                std::time::SystemTime::now()
                                    .duration_since(std::time::UNIX_EPOCH)
                                    .unwrap()
                                    .as_secs_f64()
                            );
                            Ok::<_, std::convert::Infallible>(
                                hyper::Response::builder()
                                    .header("content-type", "application/json")
                                    .body(http_body_util::Full::new(bytes::Bytes::from(body)))
                                    .unwrap(),
                            )
                        }
                    },
                );
                let _ = hyper::server::conn::http1::Builder::new()
                    .serve_connection(hyper_util::rt::TokioIo::new(stream), svc)
                    .await;
            });
        }
    });

    let cdir = tmp.path().join("control");
    let ccfg = tmp.path().join("control.toml");
    std::fs::write(
        &ccfg,
        control_toml(
            control_addr,
            &cdir,
            &format!("prometheus_url = \"http://{prom_addr}\""),
        ),
    )
    .unwrap();
    let mut control = Proc::spawn(&control_bin, &ccfg, tmp.path(), "control");
    wait_http(
        &client,
        &format!("{control_url}/v1/health"),
        Duration::from_secs(10),
    )
    .await;

    let v1 = sample_snapshot(1, None);
    let v2 = sample_snapshot(2, Some("db.orders"));
    publish_rollout(
        &client,
        &control_url,
        &v1,
        None,
        vec![vec!["canary"]],
        Value::Null,
    )
    .await;
    let cfg = tmp.path().join("agent.toml");
    std::fs::write(
        &cfg,
        agent_toml(
            agent_addr,
            &tmp.path().join("a1"),
            1,
            &control_url,
            "agent-1",
            "canary",
        ),
    )
    .unwrap();
    let mut agent = Proc::spawn(
        Path::new(env!("CARGO_BIN_EXE_rouse-agent")),
        &cfg,
        tmp.path(),
        "agent",
    );
    wait_http(
        &client,
        &format!("http://{agent_addr}/metrics"),
        Duration::from_secs(10),
    )
    .await;
    wait_rollout(
        &client,
        &control_url,
        1,
        |s| s["phase"] == "completed",
        Duration::from_secs(8),
    )
    .await;

    publish_rollout(
        &client,
        &control_url,
        &v2,
        Some(v1.bundle_hash),
        vec![vec!["canary"]],
        json!({
            "rollback_on_failure": true,
            "observation_window_ms": 400,
            "gate_interval_ms": 50,
            "gates": [{ "name": "error_rate", "promql": "rouse:error_rate", "max": 0.5 }],
        }),
    )
    .await;

    let rolling_back = wait_rollout(
        &client,
        &control_url,
        2,
        |s| s["phase"] == "rolling_back",
        Duration::from_secs(10),
    )
    .await;
    assert!(
        rolling_back["reason"]
            .as_str()
            .unwrap_or("")
            .contains("gate"),
        "{rolling_back}"
    );
    // После отката на known-good деградация уходит — gate отката становится здоровым.
    *prom_value.lock().unwrap() = 0.01;
    wait_rollout(
        &client,
        &control_url,
        2,
        |s| s["phase"] == "rolled_back",
        Duration::from_secs(10),
    )
    .await;
    wait_rollout(
        &client,
        &control_url,
        3,
        |s| s["phase"] == "completed",
        Duration::from_secs(10),
    )
    .await;
    assert_eq!(agent_active_gen(&client, agent_addr).await, 3);
    assert_eq!(
        post_batch(&client, agent_addr, "db.orders").await,
        reqwest::StatusCode::BAD_REQUEST
    );

    agent.sigint();
    control.sigint();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn live_control_sigkill_restart_resumes_observation_and_completes() {
    let Some(control_bin) = control_binary() else {
        eprintln!("бинарь rouse-control не собран — живой E2E пропущен");
        return;
    };
    let tmp = TempDir::new().unwrap();
    let control_addr = free_addr();
    let agent_addr = free_addr();
    let prom_addr = free_addr();
    let control_url = format!("http://{control_addr}");
    let client = reqwest::Client::new();

    let prom_listener = tokio::net::TcpListener::bind(prom_addr).await.unwrap();
    tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = prom_listener.accept().await else {
                break;
            };
            tokio::spawn(async move {
                let svc = hyper::service::service_fn(
                    |_req: hyper::Request<hyper::body::Incoming>| async {
                        let body = format!(
                            r#"{{"status":"success","data":{{"resultType":"vector","result":[{{"metric":{{}},"value":[{},"0.01"]}}]}}}}"#,
                            std::time::SystemTime::now()
                                .duration_since(std::time::UNIX_EPOCH)
                                .unwrap()
                                .as_secs_f64()
                        );
                        Ok::<_, std::convert::Infallible>(
                            hyper::Response::builder()
                                .header("content-type", "application/json")
                                .body(http_body_util::Full::new(bytes::Bytes::from(body)))
                                .unwrap(),
                        )
                    },
                );
                let _ = hyper::server::conn::http1::Builder::new()
                    .serve_connection(hyper_util::rt::TokioIo::new(stream), svc)
                    .await;
            });
        }
    });

    let cdir = tmp.path().join("control");
    let ccfg = tmp.path().join("control.toml");
    std::fs::write(
        &ccfg,
        control_toml(
            control_addr,
            &cdir,
            &format!("prometheus_url = \"http://{prom_addr}\""),
        ),
    )
    .unwrap();
    let mut control = Proc::spawn(&control_bin, &ccfg, tmp.path(), "control");
    wait_http(
        &client,
        &format!("{control_url}/v1/health"),
        Duration::from_secs(10),
    )
    .await;

    let v1 = sample_snapshot(1, None);
    let v2 = sample_snapshot(2, Some("db.orders"));
    publish_rollout(
        &client,
        &control_url,
        &v1,
        None,
        vec![vec!["canary"]],
        Value::Null,
    )
    .await;
    let cfg = tmp.path().join("agent.toml");
    std::fs::write(
        &cfg,
        agent_toml(
            agent_addr,
            &tmp.path().join("a1"),
            1,
            &control_url,
            "agent-1",
            "canary",
        ),
    )
    .unwrap();
    let mut agent = Proc::spawn(
        Path::new(env!("CARGO_BIN_EXE_rouse-agent")),
        &cfg,
        tmp.path(),
        "agent",
    );
    wait_http(
        &client,
        &format!("http://{agent_addr}/metrics"),
        Duration::from_secs(10),
    )
    .await;
    wait_rollout(
        &client,
        &control_url,
        1,
        |s| s["phase"] == "completed",
        Duration::from_secs(8),
    )
    .await;

    publish_rollout(
        &client,
        &control_url,
        &v2,
        Some(v1.bundle_hash),
        vec![vec!["canary"]],
        json!({
            "observation_window_ms": 1_200,
            "gate_interval_ms": 100,
            "ack_timeout_ms": 10_000,
            "gates": [{ "name": "error_rate", "promql": "rouse:error_rate", "max": 0.5 }],
        }),
    )
    .await;
    wait_rollout(
        &client,
        &control_url,
        2,
        |s| s["phase"] == "observing",
        Duration::from_secs(8),
    )
    .await;

    // Крах Control (SIGKILL) посреди окна наблюдения и рестарт на том же bundle_dir.
    control.sigkill();
    let mut control2 = Proc::spawn(&control_bin, &ccfg, tmp.path(), "control2");
    wait_http(
        &client,
        &format!("{control_url}/v1/health"),
        Duration::from_secs(10),
    )
    .await;
    let resumed = wait_rollout(
        &client,
        &control_url,
        2,
        |s| s["phase"] == "completed",
        Duration::from_secs(10),
    )
    .await;
    assert_eq!(resumed["bundle_hash"], v2.bundle_hash.to_hex());
    assert_eq!(agent_active_gen(&client, agent_addr).await, 2);
    assert_eq!(
        post_batch(&client, agent_addr, "db.orders").await,
        reqwest::StatusCode::ACCEPTED
    );

    agent.sigint();
    control2.sigint();
}

#[cfg(feature = "control-nats")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn live_nats_jetstream_agent_and_control_roundtrip() {
    let Ok(nats_url) = std::env::var("ROUSE_TEST_NATS_URL") else {
        eprintln!("ROUSE_TEST_NATS_URL не задан — живой NATS roundtrip пропущен");
        return;
    };
    let Some(control_bin) = control_binary() else {
        eprintln!("бинарь rouse-control не собран — живой NATS E2E пропущен");
        return;
    };
    let tmp = TempDir::new().unwrap();
    let control_addr = free_addr();
    let control_url = format!("http://{control_addr}");
    let client = reqwest::Client::new();

    let cdir = tmp.path().join("control");
    let ccfg = tmp.path().join("control.toml");
    std::fs::write(
        &ccfg,
        control_toml(control_addr, &cdir, &format!("nats_url = \"{nats_url}\"")),
    )
    .unwrap();
    let mut control = Proc::spawn(&control_bin, &ccfg, tmp.path(), "control-nats");
    let health_url = format!("{control_url}/v1/health");
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        if let Some(status) = control.child.as_mut().unwrap().try_wait().unwrap() {
            let logs = control.logs();
            if logs.contains("собран без фичи `control-nats`") {
                eprintln!("rouse-control собран без control-nats — живой NATS roundtrip пропущен");
                return;
            }
            panic!("rouse-control с NATS завершился ({status}):\n{logs}");
        }
        if client
            .get(&health_url)
            .send()
            .await
            .is_ok_and(|r| r.status().is_success())
        {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "Control+NATS не готов за 10 с:\n{}",
            control.logs()
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    // Живой агентский стек: NatsControlPlane + ConfigManager + AgentPreparer + DiskBundleCache.
    let v1 = sample_snapshot(1, None);
    let v2 = sample_snapshot(2, Some("db.orders"));
    put_bundle(&client, &control_url, &v1).await;

    let cache = DiskBundleCache::open(tmp.path().join("agent-state")).unwrap();
    let store = Arc::new(rouse_core::SnapshotStore::default());
    let telemetry = rouse_agent::telemetry::Telemetry::new();
    let fetch_plane = rouse_agent::control::NatsControlPlane::connect(
        &rouse_agent::NatsControlConfig {
            servers: nats_url.clone(),
            kv_bucket: "rouse-control".into(),
            object_bucket: "rouse-bundles".into(),
            token: None,
        },
        "canary",
    )
    .await
    .unwrap()
    .with_agent_id("agent-nats");
    let reporter_plane = rouse_agent::control::NatsControlPlane::connect(
        &rouse_agent::NatsControlConfig {
            servers: nats_url.clone(),
            kv_bucket: "rouse-control".into(),
            object_bucket: "rouse-bundles".into(),
            token: None,
        },
        "canary",
    )
    .await
    .unwrap()
    .with_agent_id("agent-nats");
    let mut manager = rouse_agent::control::ConfigManager::new(
        Arc::clone(&store),
        cache,
        rouse_agent::control::AgentPreparer,
        telemetry,
        rouse_agent::control::ConfigManagerOptions {
            agent_id: "agent-nats".into(),
            cohort: "canary".into(),
            ..Default::default()
        },
    )
    .with_fetcher(fetch_plane)
    .with_reporter(reporter_plane);
    manager.recover().await.unwrap();

    let cancel = tokio_util::sync::CancellationToken::new();
    let (handle, actor_task) = manager.spawn(cancel.child_token());

    let watch_plane = rouse_agent::control::NatsControlPlane::connect(
        &rouse_agent::NatsControlConfig {
            servers: nats_url.clone(),
            kv_bucket: "rouse-control".into(),
            object_bucket: "rouse-bundles".into(),
            token: None,
        },
        "canary",
    )
    .await
    .unwrap()
    .with_agent_id("agent-nats");
    let watch_handle = handle.clone();
    let cancel_watch = cancel.child_token();
    let watch_task = tokio::spawn(async move {
        use futures_util::StreamExt;
        let mut stream = watch_plane.watch(cancel_watch.clone()).await.unwrap();
        while let Some(Ok(desired)) = stream.next().await {
            let _ = watch_handle.apply(desired).await;
        }
    });

    // Волна 1: полный цикл через JetStream KV + Object Store с нулевого состояния.
    publish_rollout(
        &client,
        &control_url,
        &v1,
        None,
        vec![vec!["canary"]],
        Value::Null,
    )
    .await;
    wait_rollout(
        &client,
        &control_url,
        1,
        |s| s["phase"] == "completed",
        Duration::from_secs(15),
    )
    .await;
    assert_eq!(store.load().bundle_hash, v1.bundle_hash);

    // Волна 2: новый маршрут доставляется через NATS Object Store и активируется CAS.
    publish_rollout(
        &client,
        &control_url,
        &v2,
        Some(v1.bundle_hash),
        vec![vec!["canary"]],
        Value::Null,
    )
    .await;
    wait_rollout(
        &client,
        &control_url,
        2,
        |s| s["phase"] == "completed",
        Duration::from_secs(15),
    )
    .await;
    assert_eq!(store.load().generation, Generation(2));
    assert!(store.load().routes.streams.contains_key("db.orders"));

    cancel.cancel();
    watch_task.await.unwrap();
    actor_task.await.unwrap();
    control.sigint();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn live_crash_after_cas_before_ack_recovers_on_restart() {
    let Some(control_bin) = control_binary() else {
        eprintln!("бинарь rouse-control не собран — живой E2E пропущен");
        return;
    };
    let tmp = TempDir::new().unwrap();
    let control_addr = free_addr();
    let agent_addr = free_addr();
    let control_url = format!("http://{control_addr}");
    let client = reqwest::Client::new();

    let cdir = tmp.path().join("control");
    let ccfg = tmp.path().join("control.toml");
    std::fs::write(&ccfg, control_toml(control_addr, &cdir, "")).unwrap();
    let mut control = Proc::spawn(&control_bin, &ccfg, tmp.path(), "control");
    wait_http(
        &client,
        &format!("{control_url}/v1/health"),
        Duration::from_secs(10),
    )
    .await;

    let v1 = sample_snapshot(1, None);
    let v2 = sample_snapshot(2, Some("db.orders"));
    put_bundle(&client, &control_url, &v1).await;
    let rules = Arc::new(ProxyRules::default());
    let proxy_addr = spawn_fault_proxy(control_url.clone(), Arc::clone(&rules)).await;

    let cfg = tmp.path().join("agent.toml");
    let aroot = tmp.path().join("a1");
    std::fs::write(
        &cfg,
        agent_toml(
            agent_addr,
            &aroot,
            1,
            &format!("http://{proxy_addr}"),
            "agent-1",
            "canary",
        ),
    )
    .unwrap();
    let mut agent = Proc::spawn(
        Path::new(env!("CARGO_BIN_EXE_rouse-agent")),
        &cfg,
        tmp.path(),
        "agent",
    );
    wait_http(
        &client,
        &format!("http://{agent_addr}/metrics"),
        Duration::from_secs(10),
    )
    .await;

    // Держим Activated ACK, пока агент уже записал active=gen2 и prepared=None на диск.
    *rules.fail_activated.lock().unwrap() = Some((2, 1));
    let state_path = aroot.join("control/state.json");
    let watcher = std::thread::spawn(move || {
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            if let Ok(text) = std::fs::read_to_string(&state_path)
                && let Ok(state) = serde_json::from_str::<CacheState>(&text)
                && state.active.as_ref().is_some_and(|b| b.generation.0 == 2)
                && state.prepared.is_none()
            {
                return;
            }
            assert!(
                Instant::now() < deadline,
                "агент не дошёл до post-CAS окна gen 2"
            );
            std::thread::sleep(Duration::from_micros(50));
        }
    });

    publish_rollout(
        &client,
        &control_url,
        &v2,
        Some(v1.bundle_hash),
        vec![vec!["canary"]],
        json!({ "ack_timeout_ms": 15_000 }),
    )
    .await;
    watcher.join().unwrap();
    agent.sigkill();

    let crashed = read_agent_cache(&aroot);
    assert_eq!(crashed.active.as_ref().unwrap().generation, Generation(2));
    assert!(crashed.prepared.is_none());

    *rules.fail_activated.lock().unwrap() = None;
    let mut restarted = Proc::spawn(
        Path::new(env!("CARGO_BIN_EXE_rouse-agent")),
        &cfg,
        tmp.path(),
        "agent-restarted",
    );
    wait_http(
        &client,
        &format!("http://{agent_addr}/metrics"),
        Duration::from_secs(10),
    )
    .await;
    wait_rollout(
        &client,
        &control_url,
        2,
        |s| s["phase"] == "completed",
        Duration::from_secs(10),
    )
    .await;
    assert_eq!(agent_active_gen(&client, agent_addr).await, 2);
    assert_eq!(
        post_batch(&client, agent_addr, "db.orders").await,
        reqwest::StatusCode::ACCEPTED
    );

    restarted.sigint();
    control.sigint();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn live_sigkill_mid_bundle_download_recovers_and_applies() {
    let Some(control_bin) = control_binary() else {
        eprintln!("бинарь rouse-control не собран — живой E2E пропущен");
        return;
    };
    let tmp = TempDir::new().unwrap();
    let control_addr = free_addr();
    let agent_addr = free_addr();
    let control_url = format!("http://{control_addr}");
    let client = reqwest::Client::new();

    let cdir = tmp.path().join("control");
    let ccfg = tmp.path().join("control.toml");
    std::fs::write(&ccfg, control_toml(control_addr, &cdir, "")).unwrap();
    let mut control = Proc::spawn(&control_bin, &ccfg, tmp.path(), "control");
    wait_http(
        &client,
        &format!("{control_url}/v1/health"),
        Duration::from_secs(10),
    )
    .await;

    let v1 = sample_snapshot(1, None);
    let v2 = sample_snapshot(2, Some("db.orders"));
    put_bundle(&client, &control_url, &v1).await;
    let rules = Arc::new(ProxyRules::default());
    *rules.slow_bundle.lock().unwrap() = Some(v2.bundle_hash);
    let proxy_addr = spawn_fault_proxy(control_url.clone(), Arc::clone(&rules)).await;

    let cfg = tmp.path().join("agent.toml");
    let aroot = tmp.path().join("a1");
    std::fs::write(
        &cfg,
        agent_toml(
            agent_addr,
            &aroot,
            1,
            &format!("http://{proxy_addr}"),
            "agent-1",
            "canary",
        ),
    )
    .unwrap();
    let mut agent = Proc::spawn(
        Path::new(env!("CARGO_BIN_EXE_rouse-agent")),
        &cfg,
        tmp.path(),
        "agent",
    );
    agent
        .wait_ready(&client, &format!("http://{agent_addr}/metrics"))
        .await;

    publish_rollout(
        &client,
        &control_url,
        &v2,
        Some(v1.bundle_hash),
        vec![vec!["canary"]],
        json!({ "ack_timeout_ms": 15_000 }),
    )
    .await;
    // Убеждаемся, что прокси получил запрос на скачивание gen 2, и убиваем агента посреди загрузки.
    let deadline = Instant::now() + Duration::from_secs(5);
    while !read_agent_cache(&aroot)
        .active
        .as_ref()
        .is_some_and(|b| b.generation.0 == 1)
    {
        assert!(Instant::now() < deadline);
        std::thread::sleep(Duration::from_millis(10));
    }
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(agent_active_gen(&client, agent_addr).await, 1);
    agent.sigkill();

    *rules.slow_bundle.lock().unwrap() = None;
    let mut restarted = Proc::spawn(
        Path::new(env!("CARGO_BIN_EXE_rouse-agent")),
        &cfg,
        tmp.path(),
        "agent-restarted",
    );
    restarted
        .wait_ready(&client, &format!("http://{agent_addr}/metrics"))
        .await;
    wait_rollout(
        &client,
        &control_url,
        2,
        |s| s["phase"] == "completed",
        Duration::from_secs(10),
    )
    .await;
    assert_eq!(agent_active_gen(&client, agent_addr).await, 2);
    assert_eq!(
        post_batch(&client, agent_addr, "db.orders").await,
        reqwest::StatusCode::ACCEPTED
    );

    restarted.sigint();
    control.sigint();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn live_rollback_race_when_peer_nacks_before_activated_ack_arrives() {
    let Some(control_bin) = control_binary() else {
        eprintln!("бинарь rouse-control не собран — живой E2E пропущен");
        return;
    };
    let tmp = TempDir::new().unwrap();
    let control_addr = free_addr();
    let agent_a_addr = free_addr();
    let agent_b_addr = free_addr();
    let control_url = format!("http://{control_addr}");
    let client = reqwest::Client::new();

    let cdir = tmp.path().join("control");
    let ccfg = tmp.path().join("control.toml");
    std::fs::write(&ccfg, control_toml(control_addr, &cdir, "")).unwrap();
    let mut control = Proc::spawn(&control_bin, &ccfg, tmp.path(), "control");
    wait_http(
        &client,
        &format!("{control_url}/v1/health"),
        Duration::from_secs(10),
    )
    .await;

    let v1 = sample_snapshot(1, None);
    let v2 = sample_snapshot(2, Some("db.orders"));
    publish_rollout(
        &client,
        &control_url,
        &v1,
        None,
        vec![vec!["canary"]],
        Value::Null,
    )
    .await;

    // Агент A скачивает v2 сразу, активирует его локально, а прокси удерживает его следующие
    // опросы desired и ACK в течение 1.5 с — Control всё ещё считает активным у A старый H1.
    let rules_a = Arc::new(ProxyRules::default());
    *rules_a.after_bundle_hold_ms.lock().unwrap() = Some((v2.bundle_hash, 1500));
    let proxy_a = spawn_fault_proxy(control_url.clone(), rules_a).await;

    // Агент B получает v2 через 400 мс (когда A уже на v2, но его опросы/ACK удержаны) и отклоняет v2.
    let rules_b = Arc::new(ProxyRules::default());
    *rules_b.wrong_expected_for_gen.lock().unwrap() =
        Some((2, BundleHash::compute(b"stale-fencing")));
    *rules_b.delay_desired_ms.lock().unwrap() = Some((2, 400));
    let proxy_b = spawn_fault_proxy(control_url.clone(), rules_b).await;

    let cfg_a = tmp.path().join("agent_a.toml");
    let cfg_b = tmp.path().join("agent_b.toml");
    std::fs::write(
        &cfg_a,
        agent_toml(
            agent_a_addr,
            &tmp.path().join("a"),
            1,
            &format!("http://{proxy_a}"),
            "agent-a",
            "canary",
        ),
    )
    .unwrap();
    std::fs::write(
        &cfg_b,
        agent_toml(
            agent_b_addr,
            &tmp.path().join("b"),
            1,
            &format!("http://{proxy_b}"),
            "agent-b",
            "canary",
        ),
    )
    .unwrap();
    let mut agent_a = Proc::spawn(
        Path::new(env!("CARGO_BIN_EXE_rouse-agent")),
        &cfg_a,
        tmp.path(),
        "agent-a",
    );
    let mut agent_b = Proc::spawn(
        Path::new(env!("CARGO_BIN_EXE_rouse-agent")),
        &cfg_b,
        tmp.path(),
        "agent-b",
    );
    agent_a
        .wait_ready(&client, &format!("http://{agent_a_addr}/metrics"))
        .await;
    agent_b
        .wait_ready(&client, &format!("http://{agent_b_addr}/metrics"))
        .await;
    wait_rollout(
        &client,
        &control_url,
        1,
        |s| s["phase"] == "completed",
        Duration::from_secs(8),
    )
    .await;

    publish_rollout(
        &client,
        &control_url,
        &v2,
        Some(v1.bundle_hash),
        vec![vec!["canary"]],
        json!({ "rollback_on_failure": true, "ack_timeout_ms": 15_000 }),
    )
    .await;

    // Ожидаемое корректное поведение: оба агента сходятся на rebased v1 (gen 3), rollout 2 -> RolledBack.
    let status = wait_rollout(
        &client,
        &control_url,
        2,
        |s| matches!(s["phase"].as_str(), Some("rolled_back" | "failed")),
        Duration::from_secs(20),
    )
    .await;
    assert_eq!(
        status["phase"], "rolled_back",
        "откат не должен падать из-за гонки с ACK: {status}"
    );
    wait_rollout(
        &client,
        &control_url,
        3,
        |s| s["phase"] == "completed",
        Duration::from_secs(8),
    )
    .await;
    assert_eq!(agent_active_gen(&client, agent_a_addr).await, 3);
    assert_eq!(agent_active_gen(&client, agent_b_addr).await, 3);

    agent_a.sigint();
    agent_b.sigint();
    control.sigint();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn live_local_reload_and_remote_control_share_single_writer() {
    let Some(control_bin) = control_binary() else {
        eprintln!("бинарь rouse-control не собран — живой E2E пропущен");
        return;
    };
    let tmp = TempDir::new().unwrap();
    let control_addr = free_addr();
    let agent_addr = free_addr();
    let control_url = format!("http://{control_addr}");
    let client = reqwest::Client::new();

    let cdir = tmp.path().join("control");
    let ccfg = tmp.path().join("control.toml");
    std::fs::write(&ccfg, control_toml(control_addr, &cdir, "")).unwrap();
    let mut control = Proc::spawn(&control_bin, &ccfg, tmp.path(), "control");
    wait_http(
        &client,
        &format!("{control_url}/v1/health"),
        Duration::from_secs(10),
    )
    .await;

    let v1 = sample_snapshot(1, None);
    let v2 = sample_snapshot(2, Some("db.orders"));
    let v4 = sample_snapshot(4, Some("db.orders"));
    publish_rollout(
        &client,
        &control_url,
        &v1,
        None,
        vec![vec!["canary"]],
        Value::Null,
    )
    .await;

    let cfg = tmp.path().join("agent.toml");
    let initial_toml = agent_toml(
        agent_addr,
        &tmp.path().join("a1"),
        1,
        &control_url,
        "agent-1",
        "canary",
    );
    std::fs::write(&cfg, &initial_toml).unwrap();
    let mut agent = Proc::spawn(
        Path::new(env!("CARGO_BIN_EXE_rouse-agent")),
        &cfg,
        tmp.path(),
        "agent",
    );
    agent
        .wait_ready(&client, &format!("http://{agent_addr}/metrics"))
        .await;
    wait_rollout(
        &client,
        &control_url,
        1,
        |s| s["phase"] == "completed",
        Duration::from_secs(8),
    )
    .await;

    publish_rollout(
        &client,
        &control_url,
        &v2,
        Some(v1.bundle_hash),
        vec![vec!["canary"]],
        Value::Null,
    )
    .await;
    wait_rollout(
        &client,
        &control_url,
        2,
        |s| s["phase"] == "completed",
        Duration::from_secs(8),
    )
    .await;
    assert_eq!(agent_active_gen(&client, agent_addr).await, 2);

    // Локальный hot-reload TOML до gen 3 проходит через тот же ConfigManager.
    let local_toml = initial_toml
        .replace("generation = 1", "generation = 3")
        .replace("db.events", "db.local");
    std::fs::write(&cfg, local_toml).unwrap();
    let deadline = Instant::now() + Duration::from_secs(8);
    while agent_active_gen(&client, agent_addr).await != 3 {
        assert!(
            Instant::now() < deadline,
            "локальный reload до gen 3 не применился:\n{}",
            agent.logs()
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let cache = read_agent_cache(&tmp.path().join("a1"));
    assert_eq!(cache.active.as_ref().unwrap().generation, Generation(3));
    assert_eq!(
        cache.previous_known_good.as_ref().unwrap().generation,
        Generation(2)
    );
    assert_eq!(
        post_batch(&client, agent_addr, "db.local").await,
        reqwest::StatusCode::ACCEPTED
    );
    assert_eq!(
        post_batch(&client, agent_addr, "db.events").await,
        reqwest::StatusCode::BAD_REQUEST
    );

    // Попытка откатиться локальным файлом до gen 2 отклоняется как stale.
    let stale_toml = initial_toml.replace("generation = 1", "generation = 2");
    std::fs::write(&cfg, stale_toml).unwrap();
    tokio::time::sleep(Duration::from_millis(400)).await;
    assert_eq!(agent_active_gen(&client, agent_addr).await, 3);

    // Control узнаёт про активный gen 3 через poll и успешно выкатывает gen 4.
    publish_rollout(
        &client,
        &control_url,
        &v4,
        Some(v2.bundle_hash),
        vec![vec!["canary"]],
        Value::Null,
    )
    .await;
    wait_rollout(
        &client,
        &control_url,
        4,
        |s| s["phase"] == "completed",
        Duration::from_secs(8),
    )
    .await;
    assert_eq!(agent_active_gen(&client, agent_addr).await, 4);
    assert_eq!(
        post_batch(&client, agent_addr, "db.orders").await,
        reqwest::StatusCode::ACCEPTED
    );
    assert_eq!(
        post_batch(&client, agent_addr, "db.local").await,
        reqwest::StatusCode::BAD_REQUEST
    );

    agent.sigint();
    control.sigint();
}
