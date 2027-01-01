//! Интеграционные тесты карантина битого `-c` на старте, fallback и горячего восстановления
//! реального бинаря `rouse-agent` с метрикой `rouse_config_quarantine_active`.

#![cfg(feature = "clickhouse")]

use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::Duration;

use reqwest::StatusCode;
use rouse_agent::control::{BootstrapPaths, save_bootstrap_paths};
use rouse_agent::{ConfigFormat, lint_config_text};

struct ChildGuard {
    child: Child,
    stdout_path: PathBuf,
    stderr_path: PathBuf,
}

impl ChildGuard {
    fn spawn(cfg_path: &Path, work_dir: &Path) -> Self {
        let stdout_path = work_dir.join("agent-stdout.log");
        let stderr_path = work_dir.join("agent-stderr.log");
        let stdout_file = fs::File::create(&stdout_path).expect("создание лог-файла stdout агента");
        let stderr_file = fs::File::create(&stderr_path).expect("создание лог-файла stderr агента");
        let child = Command::new(env!("CARGO_BIN_EXE_rouse-agent"))
            .arg("--config")
            .arg(cfg_path)
            .stdin(Stdio::null())
            .stdout(Stdio::from(stdout_file))
            .stderr(Stdio::from(stderr_file))
            .spawn()
            .expect("запуск бинаря rouse-agent");
        Self {
            child,
            stdout_path,
            stderr_path,
        }
    }

    fn stdout(&self) -> String {
        fs::read_to_string(&self.stdout_path).unwrap_or_default()
    }

    fn all_logs(&self) -> String {
        format!("{}{}", self.stdout(), self.stderr())
    }

    fn is_running(&mut self) -> bool {
        matches!(self.child.try_wait(), Ok(None))
    }

    fn stderr(&self) -> String {
        fs::read_to_string(&self.stderr_path).unwrap_or_default()
    }

    fn stop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

impl Drop for ChildGuard {
    fn drop(&mut self) {
        self.stop();
    }
}

fn free_port() -> u16 {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("свободный порт");
    let port = listener.local_addr().unwrap().port();
    drop(listener);
    port
}

fn metric_present(body: &str, line: &str) -> bool {
    body.lines().any(|l| l.trim() == line)
}

async fn fetch_metrics(client: &reqwest::Client, port: u16) -> Option<String> {
    let resp = client
        .get(format!("http://127.0.0.1:{port}/metrics"))
        .timeout(Duration::from_millis(500))
        .send()
        .await
        .ok()?;
    if !resp.status().is_success() {
        return None;
    }
    resp.text().await.ok()
}

async fn post_batch(client: &reqwest::Client, port: u16, stream: &str) -> StatusCode {
    client
        .post(format!("http://127.0.0.1:{port}/v1/batches"))
        .header("x-rouse-stream", stream)
        .header("x-rouse-format", "json")
        .body("{\"id\":1}\n")
        .timeout(Duration::from_secs(2))
        .send()
        .await
        .expect("HTTP POST /v1/batches")
        .status()
}

fn rejected_files(cfg_path: &Path) -> Vec<PathBuf> {
    let dir = cfg_path.parent().unwrap();
    let prefix = format!(
        "{}.rejected-",
        cfg_path.file_name().unwrap().to_string_lossy()
    );
    let mut found: Vec<_> = fs::read_dir(dir)
        .unwrap()
        .map(|e| e.unwrap().path())
        .filter(|p| {
            p.file_name()
                .is_some_and(|n| n.to_string_lossy().starts_with(&prefix))
        })
        .collect();
    found.sort();
    found
}

fn valid_route_toml(port: u16, outbox_dir: &Path, generation: u64, stream: &str) -> String {
    format!(
        r#"generation = {generation}
listen_http = "127.0.0.1:{port}"
outbox_dir = "{}"

[routes."{stream}"]
default_pool = "default"
policy = {{ type = "explicit" }}

[routes."{stream}".pools.default]
compression = {{ Zstd = {{ level = 3 }} }}
max_in_flight = 4

[[routes."{stream}".pools.default.replicas]]
endpoint = "http://127.0.0.1:8123"
weight = 10
"#,
        outbox_dir.display()
    )
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn quarantine_fallback_then_atomic_valid_toml_recovers_with_http_202() {
    let dir = tempfile::tempdir().unwrap();
    let port = free_port();
    let outbox_dir = dir.path().join("wal");
    let cfg_path = dir.path().join("agent.toml");

    // Семантически битый TOML: batching.max_rows = 0 (пути при этом парсятся и без sidecar).
    let broken = format!(
        "{}\n[batching]\nmax_rows = 0\n",
        valid_route_toml(port, &outbox_dir, 1, "db.bad")
    );
    let check = lint_config_text(&broken, ConfigFormat::Toml).await;
    assert!(
        !check.errors.is_empty(),
        "фикстура обязана быть фатально битой"
    );
    fs::write(&cfg_path, &broken).unwrap();

    let client = reqwest::Client::new();
    let mut child = ChildGuard::spawn(&cfg_path, dir.path());

    // Ждём подъёма HTTP/metrics и gauge карантина 1 (до 8 с, опрос каждые 100 мс).
    let mut quarantined_up = false;
    for _ in 0..80 {
        assert!(
            child.is_running(),
            "агент завершился на карантине: {}",
            child.stderr()
        );
        if let Some(body) = fetch_metrics(&client, port).await
            && metric_present(&body, "rouse_config_quarantine_active 1")
        {
            quarantined_up = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(
        quarantined_up,
        "gauge карантина не стал 1: {}",
        child.stderr()
    );
    assert!(child.is_running(), "агент должен жить на fallback");

    assert!(
        !cfg_path.exists(),
        "битый исходный файл должен быть переименован"
    );
    assert_eq!(
        rejected_files(&cfg_path).len(),
        1,
        "ровно один .rejected-* файл"
    );
    assert!(
        !rouse_agent::control::bootstrap_sidecar_path(&cfg_path).exists(),
        "на старте в карантине без sidecar файл .bootstrap.json НЕ должен создаваться"
    );

    // При пустых живых маршрутах LiveRoute admission отдаёт 400 до записи в WAL.
    let status_fallback = post_batch(&client, port, "db.ok").await;
    assert_eq!(
        status_fallback,
        StatusCode::BAD_REQUEST,
        "fallback должен дать HTTP 400"
    );
    let body_fallback = fetch_metrics(&client, port).await.unwrap();
    assert!(
        metric_present(&body_fallback, "rouse_wal_pending_batches 0"),
        "в WAL не должно быть принятых батчей:\n{body_fallback}"
    );

    // Оператор атомарно кладёт исправный TOML с обычным generation = 1 по исходному пути.
    let good_text = valid_route_toml(port, &outbox_dir, 1, "db.ok");
    let tmp_cfg = dir.path().join("agent.toml.operator-tmp");
    fs::write(&tmp_cfg, &good_text).unwrap();
    fs::rename(&tmp_cfg, &cfg_path).unwrap();

    let mut recovered = false;
    for _ in 0..80 {
        assert!(
            child.is_running(),
            "агент завершился при восстановлении: {}",
            child.stderr()
        );
        if let Some(body) = fetch_metrics(&client, port).await
            && metric_present(&body, "rouse_config_quarantine_active 0")
            && metric_present(&body, "rouse_config_active_generation 2")
        {
            recovered = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(
        recovered,
        "конфиг generation=1 должен примениться с поколением 2 и сбросить gauge:\n{}",
        child.stderr()
    );

    assert_eq!(
        post_batch(&client, port, "db.ok").await,
        StatusCode::ACCEPTED,
        "пуш на восстановленный маршрут db.ok должен приниматься с 202"
    );
    assert!(
        cfg_path.exists(),
        "валидный файл оператора остаётся на месте"
    );
    assert_eq!(
        rejected_files(&cfg_path).len(),
        1,
        "после восстановления новых .rejected-* файлов не должно появиться"
    );
    let sidecar_after = rouse_agent::control::load_bootstrap_paths(&cfg_path)
        .expect("после успешного восстановления из валидного файла sidecar записан");
    assert_eq!(sidecar_after.outbox_dir, outbox_dir);
    assert_eq!(sidecar_after.listen_http.port(), port);

    child.stop();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn unknown_key_at_startup_is_warning_and_not_quarantined() {
    let dir = tempfile::tempdir().unwrap();
    let port = free_port();
    let outbox_dir = dir.path().join("wal");
    let cfg_path = dir.path().join("agent.toml");
    let text = format!(
        "{}\n[batching]\ndrop_missing_tabel = false\n",
        valid_route_toml(port, &outbox_dir, 1, "db.ok")
    );
    let check = lint_config_text(&text, ConfigFormat::Toml).await;
    assert!(check.errors.is_empty(), "{:?}", check.errors);
    assert!(
        !check.warnings.is_empty(),
        "ожидалось предупреждение о неизвестном ключе"
    );
    fs::write(&cfg_path, &text).unwrap();

    let client = reqwest::Client::new();
    let mut child = ChildGuard::spawn(&cfg_path, dir.path());

    let mut up = false;
    for _ in 0..80 {
        assert!(
            child.is_running(),
            "агент завершился при валидном TOML с warning: {}",
            child.stderr()
        );
        if let Some(body) = fetch_metrics(&client, port).await
            && metric_present(&body, "rouse_config_quarantine_active 0")
        {
            up = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(up, "агент не поднялся: {}", child.stderr());
    assert!(
        cfg_path.exists(),
        "файл с неизвестным ключом НЕ должен уходить в карантин"
    );
    assert!(
        rejected_files(&cfg_path).is_empty(),
        "не должно быть .rejected-* файлов"
    );
    assert_eq!(
        post_batch(&client, port, "db.ok").await,
        StatusCode::ACCEPTED
    );
    assert!(
        child.all_logs().contains("drop_missing_tabel"),
        "предупреждение о неизвестном ключе должно быть видно в логе:\n{}",
        child.all_logs()
    );

    child.stop();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn broken_syntax_startup_uses_bootstrap_sidecar_paths() {
    let dir = tempfile::tempdir().unwrap();
    let sidecar_port = free_port();
    let broken_text_port = free_port();
    let sidecar_outbox = dir.path().join("custom-sidecar-outbox");
    let sidecar_state = dir.path().join("custom-sidecar-state");
    let cfg_path = dir.path().join("agent.toml");

    let expected_sidecar_bytes = serde_json::to_vec_pretty(&BootstrapPaths {
        outbox_dir: sidecar_outbox.clone(),
        state_dir: sidecar_state.clone(),
        listen_http: format!("127.0.0.1:{sidecar_port}").parse().unwrap(),
    })
    .unwrap();
    save_bootstrap_paths(
        &cfg_path,
        &BootstrapPaths {
            outbox_dir: sidecar_outbox.clone(),
            state_dir: sidecar_state.clone(),
            listen_http: format!("127.0.0.1:{sidecar_port}").parse().unwrap(),
        },
    )
    .unwrap();
    // Синтаксически сломанный TOML (toml::Value тоже не парсится), порт в тексте другой.
    fs::write(
        &cfg_path,
        format!("listen_http = \"127.0.0.1:{broken_text_port}\"\noutbox_dir = \"/var/lib/rouse/bad\"\nbroken = [\n"),
    )
    .unwrap();

    let client = reqwest::Client::new();
    let mut child = ChildGuard::spawn(&cfg_path, dir.path());

    let mut up = false;
    for _ in 0..80 {
        assert!(
            child.is_running(),
            "агент завершился при sidecar fallback: {}",
            child.stderr()
        );
        if let Some(body) = fetch_metrics(&client, sidecar_port).await
            && metric_present(&body, "rouse_config_quarantine_active 1")
        {
            up = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(
        up,
        "агент не поднялся на порту из sidecar: {}",
        child.stderr()
    );
    assert_eq!(
        fetch_metrics(&client, broken_text_port).await,
        None,
        "порт из битого текста не должен использоваться при наличии sidecar"
    );
    assert!(
        sidecar_outbox.exists(),
        "outbox_dir должен быть создан по пути из sidecar"
    );
    assert!(
        sidecar_state.join("state.json").exists(),
        "state_dir/state.json должен быть в каталоге из sidecar"
    );
    assert_eq!(
        fs::read(rouse_agent::control::bootstrap_sidecar_path(&cfg_path)).unwrap(),
        expected_sidecar_bytes,
        "при старте в карантине байты существующего sidecar должны остаться неизменными"
    );

    child.stop();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn broken_startup_recovers_known_good_cache_routes_from_disk() {
    let dir = tempfile::tempdir().unwrap();
    let port = free_port();
    let outbox_dir = dir.path().join("wal-known-good");
    let cfg_path = dir.path().join("agent.toml");
    let good_a = valid_route_toml(port, &outbox_dir, 1, "db.cached_a");

    // Процесс 1: валидный конфиг A — пишем бандл в кэш и маршрут работает.
    fs::write(&cfg_path, &good_a).unwrap();
    let client = reqwest::Client::new();
    let mut child1 = ChildGuard::spawn(&cfg_path, dir.path());
    let mut up1 = false;
    for _ in 0..80 {
        assert!(
            child1.is_running(),
            "процесс 1 завершился: {}",
            child1.stderr()
        );
        if fetch_metrics(&client, port).await.is_some() {
            up1 = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(up1, "процесс 1 не поднял HTTP: {}", child1.stderr());
    assert_eq!(
        post_batch(&client, port, "db.cached_a").await,
        StatusCode::ACCEPTED
    );

    let state_json = outbox_dir.join("control-cache").join("state.json");
    let blobs_dir = outbox_dir.join("control-cache").join("blobs");
    assert!(state_json.exists(), "state.json кэша записан на диске");
    assert!(
        fs::read_dir(&blobs_dir).unwrap().next().is_some(),
        "blobs/ содержит сохранённый бандл"
    );
    assert!(
        rouse_agent::control::bootstrap_sidecar_path(&cfg_path).exists(),
        "на валидном старте sidecar создан"
    );
    child1.stop();

    // Оператор сломал конфиг по тому же пути (пути те же, плюс фатальный max_rows = 0).
    let broken = format!("{good_a}\n[batching]\nmax_rows = 0\n");
    fs::write(&cfg_path, &broken).unwrap();

    // Процесс 2: старт на битом -c должен поднять маршруты из known-good кэша с gauge = 1.
    let mut child2 = ChildGuard::spawn(&cfg_path, dir.path());
    let mut quarantined_up = false;
    for _ in 0..90 {
        assert!(
            child2.is_running(),
            "процесс 2 завершился: {}",
            child2.all_logs()
        );
        if let Some(body) = fetch_metrics(&client, port).await
            && metric_present(&body, "rouse_config_quarantine_active 1")
        {
            quarantined_up = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(
        quarantined_up,
        "gauge карантина не стал 1: {}",
        child2.all_logs()
    );
    assert!(child2.is_running());

    // Контраст: маршрут из known-good кэша принимается (202), чужой маршрут отвергается (400).
    assert_eq!(
        post_batch(&client, port, "db.cached_a").await,
        StatusCode::ACCEPTED,
        "маршрут db.cached_a из known-good кэша должен давать 202, а не 400 пустого fallback"
    );
    assert_eq!(
        post_batch(&client, port, "db.unknown_stream").await,
        StatusCode::BAD_REQUEST,
        "поток вне маршрутов кэша обязан получать 400 (маршруты не разрешены оптом)"
    );
    assert!(!cfg_path.exists(), "битый файл переименован при рестарте");
    assert_eq!(
        rejected_files(&cfg_path).len(),
        1,
        "один .rejected-* файл битого конфига"
    );

    child2.stop();
}
