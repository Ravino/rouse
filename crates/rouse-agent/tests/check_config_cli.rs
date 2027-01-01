//! Интеграционные тесты чистого офлайн-линтера `rouse-agent --check-config` / `--lint`.

use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use std::sync::atomic::{AtomicU64, Ordering};

static NEXT_DIR: AtomicU64 = AtomicU64::new(0);

struct TestDir(PathBuf);

impl TestDir {
    fn new() -> Self {
        let seq = NEXT_DIR.fetch_add(1, Ordering::Relaxed);
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| d.as_nanos());
        let path = std::env::temp_dir().join(format!(
            "rouse-check-config-{}-{seq}-{nanos}",
            std::process::id()
        ));
        fs::create_dir_all(&path).expect("создание временной папки теста");
        Self(path)
    }

    fn path(&self) -> &Path {
        &self.0
    }

    fn write(&self, name: &str, content: &str) -> PathBuf {
        let path = self.0.join(name);
        fs::write(&path, content).expect("запись конфига теста");
        path
    }
}

impl Drop for TestDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn run_lint(config: &Path, flag: &str) -> Output {
    Command::new(env!("CARGO_BIN_EXE_rouse-agent"))
        .arg("--config")
        .arg(config)
        .arg(flag)
        .output()
        .expect("запуск rouse-agent с ключом линтера")
}

fn valid_toml(outbox_dir: &Path) -> String {
    format!(
        r#"generation = 1
listen_http = "127.0.0.1:13380"
outbox_dir = "{}"

[ingress]
listen_grpc = "127.0.0.1:13381"
max_ingress_bytes = 16777216

[routes."db.events"]
default_pool = "default"
policy = {{ type = "explicit" }}

[routes."db.events".pools.default]
compression = {{ Zstd = {{ level = 3 }} }}
max_in_flight = 8

[[routes."db.events".pools.default.replicas]]
endpoint = "http://127.0.0.1:8123"
weight = 100
"#,
        outbox_dir.display()
    )
}

fn valid_yaml(outbox_dir: &Path) -> String {
    format!(
        "generation: 1\nlisten_http: \"127.0.0.1:13380\"\noutbox_dir: \"{}\"\nroutes:\n  db.events:\n    default_pool: default\n    policy: {{ type: explicit }}\n    pools:\n      default:\n        compression: None\n        max_in_flight: 8\n        replicas:\n          - endpoint: \"http://127.0.0.1:8123\"\n            weight: 100\n",
        outbox_dir.display()
    )
}

fn bad_ch_type_toml(outbox_dir: &Path) -> String {
    format!(
        "{}\n[schemas.7]\nid = 7\ngeneration = 1\nsubject = \"db.events-value\"\nversion = 1\nformat = \"json_schema\"\ndefinition = \"{{\\\"type\\\":\\\"object\\\"}}\"\n[[schemas.7.columns]]\nsource_path = \"id\"\nch_column = \"id\"\nch_type = \"UInt99x\"\nnullable = false\n",
        valid_toml(outbox_dir)
    )
}

#[test]
fn valid_toml_and_yaml_pass_with_both_flags() {
    let dir = TestDir::new();
    let outbox = dir.path().join("nonexistent-outbox");
    let toml_path = dir.write("agent.toml", &valid_toml(&outbox));
    let yaml_path = dir.write("agent.yaml", &valid_yaml(&outbox));

    for path in [&toml_path, &yaml_path] {
        for flag in ["--check-config", "--lint"] {
            let out = run_lint(path, flag);
            assert_eq!(
                out.status.code(),
                Some(0),
                "{flag} для {} должен вернуть 0; stderr: {}",
                path.display(),
                String::from_utf8_lossy(&out.stderr)
            );
            let stdout = String::from_utf8_lossy(&out.stdout);
            assert!(stdout.contains("IS OK!"), "{flag} stdout: {stdout}");
            assert!(stdout.contains("routes: 1"), "{flag} stdout: {stdout}");
            assert!(stdout.contains("hash:"), "{flag} stdout: {stdout}");
            assert!(stdout.contains("file:"), "{flag} stdout: {stdout}");
            assert!(
                out.stderr.is_empty(),
                "stderr линтера должен быть пустым: {out:?}"
            );
        }
    }
    assert!(!outbox.exists(), "линтер не должен создавать outbox_dir");
}

#[test]
fn lint_has_zero_disk_side_effects_and_ignores_planted_cache() {
    let dir = TestDir::new();
    let outbox = dir.path().join("sub").join("outbox");
    let config_path = dir.write("agent.toml", &valid_toml(&outbox));

    // Валидный TOML: старый --lint создавал control-cache/blobs и писал state.json.
    for flag in ["--check-config", "--lint"] {
        let out = run_lint(&config_path, flag);
        assert_eq!(
            out.status.code(),
            Some(0),
            "{}",
            String::from_utf8_lossy(&out.stderr)
        );
        assert!(
            !outbox.exists(),
            "каталог outbox не должен создаваться линтером"
        );
        assert!(
            !dir.path().join("sub").exists(),
            "родительский каталог outbox_dir тоже не должен создаваться"
        );
    }

    // Заранее подложенный кэш (state.json с содержимым-ловушкой + blobs) не должен
    // меняться и не должен «спасать» битый TOML с некорректным ch_type.
    let cache_dir = outbox.join("control-cache");
    let blobs_dir = cache_dir.join("blobs");
    fs::create_dir_all(&blobs_dir).unwrap();
    let sentinel_state = b"{\"sentinel\":\"do-not-overwrite-12345\"}";
    let state_path = cache_dir.join("state.json");
    fs::write(&state_path, sentinel_state).unwrap();
    fs::write(blobs_dir.join("deadbeef"), b"cached-blob-bytes").unwrap();

    let state_mtime_before = fs::metadata(&state_path).unwrap().modified().unwrap();
    let mut before_entries: Vec<_> = fs::read_dir(&cache_dir)
        .unwrap()
        .map(|e| e.unwrap().file_name())
        .collect();
    before_entries.sort();

    let broken_path = dir.write("broken.toml", &bad_ch_type_toml(&outbox));
    for flag in ["--check-config", "--lint"] {
        let out = run_lint(&broken_path, flag);
        assert_eq!(
            out.status.code(),
            Some(1),
            "битый ch_type обязан давать exit 1"
        );
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(stderr.contains("Найдено ошибок:"), "{stderr}");
        assert!(stderr.contains("schemas"), "{stderr}");
        assert_eq!(fs::read(&state_path).unwrap(), sentinel_state);
        assert_eq!(
            fs::metadata(&state_path).unwrap().modified().unwrap(),
            state_mtime_before,
            "mtime state.json не должен меняться"
        );
        assert_eq!(
            fs::read(blobs_dir.join("deadbeef")).unwrap(),
            b"cached-blob-bytes"
        );
        let mut after_entries: Vec<_> = fs::read_dir(&cache_dir)
            .unwrap()
            .map(|e| e.unwrap().file_name())
            .collect();
        after_entries.sort();
        assert_eq!(
            before_entries, after_entries,
            "в кэше не должно появиться файлов"
        );
    }
}

#[test]
fn multiple_independent_errors_are_all_reported() {
    let dir = TestDir::new();
    let mut text = bad_ch_type_toml(&dir.path().join("outbox"));
    text = format!(
        "{text}\n[batching]\nmax_rows = 0\ndrop_missing_tabel = false\n[clickhouse]\ntransprot = \"http\"\n[schema_registries.sr]\nurl = \"http://127.0.0.1:8081\"\nca_pem = \"definitely-not-pem\"\n"
    );
    let path = dir.write("multi.toml", &text);

    for flag in ["--check-config", "--lint"] {
        let out = run_lint(&path, flag);
        assert_eq!(
            out.status.code(),
            Some(1),
            "ожидался чистый exit 1 без сигнала"
        );
        assert!(!String::from_utf8_lossy(&out.stdout).contains("IS OK!"));
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(
            stderr.contains("rouse-agent --check-config: batching.drop_missing_tabel:"),
            "stderr:\n{stderr}"
        );
        assert!(
            stderr.contains("rouse-agent --check-config: clickhouse.transprot:"),
            "stderr:\n{stderr}"
        );
        assert!(stderr.contains("batching.max_rows"), "stderr:\n{stderr}");
        assert!(stderr.contains("Найдено ошибок:"), "stderr:\n{stderr}");
        assert!(
            !stderr.contains("panicked"),
            "линтер не должен паниковать:\n{stderr}"
        );
        assert!(
            !stderr.contains('\x1b'),
            "stderr не должен содержать ANSI-логи:\n{stderr}"
        );

        let lines: Vec<&str> = stderr
            .lines()
            .filter(|l| l.starts_with("rouse-agent --check-config: "))
            .collect();
        let last = stderr.lines().last().unwrap_or_default();
        let count: usize = last
            .strip_prefix("Найдено ошибок: ")
            .and_then(|n| n.parse().ok())
            .expect("последняя строка должна быть 'Найдено ошибок: N'");
        assert_eq!(
            lines.len(),
            count,
            "число строк ошибок должно совпадать с N"
        );

        #[cfg(all(feature = "arrow", feature = "schemas"))]
        {
            assert!(
                stderr.contains("schema_registries.sr.ca_pem"),
                "ожидалась ошибка ca_pem:\n{stderr}"
            );
            assert!(lines.len() >= 4, "минимум 4 ошибки: {lines:?}");
        }
    }
}

#[test]
fn duplicate_route_key_and_shard_suffix_route_key_fail() {
    let dir = TestDir::new();
    let dup_yaml = r#"generation: 1
routes:
  db.events:
    default_pool: default
    policy: { type: explicit }
    pools:
      default:
        compression: None
        max_in_flight: 1
        replicas:
          - endpoint: "http://127.0.0.1:8123"
            weight: 1
  db.events:
    default_pool: other
    policy: { type: explicit }
    pools:
      other:
        compression: None
        max_in_flight: 1
        replicas:
          - endpoint: "http://127.0.0.1:8124"
            weight: 1
"#;
    let dup_path = dir.write("dup.yaml", dup_yaml);
    for flag in ["--check-config", "--lint"] {
        let out = run_lint(&dup_path, flag);
        assert_eq!(
            out.status.code(),
            Some(1),
            "дубль ключа YAML должен дать exit 1"
        );
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(stderr.contains("db.events"), "{stderr}");
        assert!(stderr.contains("Найдено ошибок:"), "{stderr}");
    }

    let at_toml = format!(
        "{}\n[routes.\"db.events@2\"]\ndefault_pool = \"default\"\npolicy = {{ type = \"explicit\" }}\n",
        valid_toml(&dir.path().join("outbox"))
    );
    let at_path = dir.write("at.toml", &at_toml);
    let out = run_lint(&at_path, "--check-config");
    assert_eq!(
        out.status.code(),
        Some(1),
        "ключ маршрута с @ должен дать exit 1"
    );
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(stderr.contains("db.events@2"), "{stderr}");
}

#[test]
fn syntax_error_produces_single_line_entries_matching_count() {
    let dir = TestDir::new();
    let bad_toml = dir.write(
        "syntax.toml",
        "generation = 1\nlisten_http = \"unterminated string\nroutes = [\n",
    );
    let bad_yaml = dir.write("syntax.yaml", "generation: 1\nroutes: [\n  broken: [\n");
    for (path, flag) in [
        (&bad_toml, "--check-config"),
        (&bad_toml, "--lint"),
        (&bad_yaml, "--check-config"),
        (&bad_yaml, "--lint"),
    ] {
        let out = run_lint(path, flag);
        assert_eq!(
            out.status.code(),
            Some(1),
            "синтаксическая ошибка даёт exit 1"
        );
        let stderr = String::from_utf8_lossy(&out.stderr);
        let lines: Vec<&str> = stderr.lines().filter(|l| !l.trim().is_empty()).collect();
        let last = *lines.last().unwrap_or(&"");
        let count: usize = last
            .strip_prefix("Найдено ошибок: ")
            .and_then(|n| n.parse().ok())
            .unwrap_or_else(|| {
                panic!("последняя строка должна быть 'Найдено ошибок: N': {stderr}")
            });
        let prefixed: Vec<&&str> = lines
            .iter()
            .filter(|l| l.starts_with("rouse-agent --check-config: "))
            .collect();
        assert_eq!(
            prefixed.len(),
            count,
            "число строк ошибок должно равняться N:\n{stderr}"
        );
        for line in &lines {
            assert!(
                line.starts_with("rouse-agent --check-config: ")
                    || line.starts_with("Найдено ошибок: "),
                "каждая строка stderr обязана иметь префикс:\n{line}\nвесь stderr:\n{stderr}"
            );
        }
    }
}

#[test]
fn ephemeral_port_zero_passes_cli_linter() {
    let dir = TestDir::new();
    let text = valid_toml(&dir.path().join("outbox"))
        .replace("127.0.0.1:13380", "127.0.0.1:0")
        .replace(
            "listen_grpc = \"127.0.0.1:13381\"",
            "listen_grpc = \"127.0.0.1:0\"",
        );
    let path = dir.write("ephemeral.toml", &text);
    let out = run_lint(&path, "--check-config");
    assert_eq!(
        out.status.code(),
        Some(0),
        "порт 0 должен быть разрешён: {}",
        String::from_utf8_lossy(&out.stderr)
    );
}

#[test]
fn unknown_key_only_fails_strict_cli_lint() {
    let dir = TestDir::new();
    let text = format!(
        "{}\n[batching]\ndrop_missing_tabel = false\n",
        valid_toml(&dir.path().join("outbox"))
    );
    let path = dir.write("unknown.toml", &text);
    let out = run_lint(&path, "--check-config");
    assert_eq!(out.status.code(), Some(1));
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        stderr.contains("rouse-agent --check-config: batching.drop_missing_tabel:"),
        "{stderr}"
    );
    assert!(stderr.contains("Найдено ошибок: 1"), "{stderr}");
}

#[test]
fn zero_generation_and_port_conflict_rejected_by_linter() {
    let dir = TestDir::new();
    let zero_gen =
        valid_toml(&dir.path().join("outbox")).replace("generation = 1", "generation = 0");
    let p = dir.write("zero.toml", &zero_gen);
    let out = run_lint(&p, "--check-config");
    assert_eq!(out.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&out.stderr).contains("generation"));

    let port_conflict = valid_toml(&dir.path().join("outbox")).replace(
        "listen_grpc = \"127.0.0.1:13381\"",
        "listen_grpc = \"0.0.0.0:13380\"",
    );
    let p2 = dir.write("ports.toml", &port_conflict);
    let out2 = run_lint(&p2, "--check-config");
    assert_eq!(out2.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&out2.stderr).contains("ingress.listen_grpc"));
}
