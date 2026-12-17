//! Проверка CLI-валидации секции `[otel]` в `rouse-edge --check_config` и при обычном запуске.

#![forbid(unsafe_code)]

use std::io::Write;
use std::process::Command;

#[test]
fn check_config_rejects_or_accepts_enabled_otel_by_cargo_feature() {
    let mut file = tempfile::NamedTempFile::new().unwrap();
    write!(
        file,
        "listen = \"127.0.0.1:0\"\nupstream = \"http://127.0.0.1:1\"\n[otel]\nenabled = true\nendpoint = \"http://127.0.0.1:4317\"\n"
    )
    .unwrap();
    file.flush().unwrap();

    let out = Command::new(env!("CARGO_BIN_EXE_rouse-edge"))
        .arg("--config")
        .arg(file.path())
        .arg("--check-config")
        .output()
        .unwrap();

    if cfg!(feature = "otel") {
        assert!(
            out.status.success(),
            "сборка с otel должна принимать [otel] enabled=true: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        assert!(String::from_utf8_lossy(&out.stdout).contains("IS OK!"));
    } else {
        assert!(
            !out.status.success(),
            "сборка без otel обязана отклонять [otel] enabled=true"
        );
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(
            stderr.contains("секция [otel] включена, но бинарник собран без Cargo-фичи `otel`"),
            "ожидалась явная ошибка FeatureDisabled, получено: {stderr}"
        );
    }
}

#[cfg(not(feature = "otel"))]
#[test]
fn startup_rejects_enabled_otel_without_check_config() {
    let mut file = tempfile::NamedTempFile::new().unwrap();
    write!(
        file,
        "listen = \"127.0.0.1:0\"\nupstream = \"http://127.0.0.1:1\"\n[otel]\nenabled = true\n"
    )
    .unwrap();
    file.flush().unwrap();

    let out = Command::new(env!("CARGO_BIN_EXE_rouse-edge"))
        .arg("--config")
        .arg(file.path())
        .output()
        .unwrap();
    assert!(!out.status.success());
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        stderr.contains("секция [otel] включена, но бинарник собран без Cargo-фичи `otel`"),
        "ожидалась явная ошибка FeatureDisabled при запуске, получено: {stderr}"
    );
}

#[test]
fn check_config_accepts_disabled_otel_section() {
    let mut file = tempfile::NamedTempFile::new().unwrap();
    write!(
        file,
        "listen = \"127.0.0.1:0\"\nupstream = \"http://127.0.0.1:1\"\n[otel]\nenabled = false\n"
    )
    .unwrap();
    file.flush().unwrap();

    let out = Command::new(env!("CARGO_BIN_EXE_rouse-edge"))
        .arg("--config")
        .arg(file.path())
        .arg("--check-config")
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "enabled=false валиден в обеих сборках: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(String::from_utf8_lossy(&out.stdout).contains("IS OK!"));
}
