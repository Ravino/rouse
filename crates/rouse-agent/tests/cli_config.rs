//! Регрессионная проверка примеров конфигурации `rouse-agent` тем же парсером и компилятором,
//! что и бинарник (`LocalConfigSource::parse_and_compile`), без открытия `outbox_dir` на диске.

#![forbid(unsafe_code)]

use std::sync::Arc;

use rouse_agent::{AgentConfig, ConfigFormat, LocalConfigSource, validate_otel_config};
use rouse_core::{Compression, SnapshotStore};

#[test]
fn example_agent_configs_parse_and_compile_without_fs() {
    let examples = [
        (ConfigFormat::Toml, include_str!("../examples/agent.toml")),
        (ConfigFormat::Yaml, include_str!("../examples/agent.yaml")),
    ];

    for (format, example) in examples {
        let source = LocalConfigSource::new("agent.example", Arc::new(SnapshotStore::default()));
        let snapshot = source
            .parse_and_compile(example, format)
            .unwrap_or_else(|err| panic!("пример {format:?} не прошёл разбор и компиляцию: {err}"));

        let route = snapshot
            .routes
            .streams
            .get("db.events")
            .unwrap_or_else(|| panic!("в примере {format:?} должен быть поток db.events"));
        for pool in ["default", "shard0"] {
            let pool_cfg = route
                .pools
                .get(pool)
                .unwrap_or_else(|| panic!("в примере {format:?} должен быть пул {pool}"));
            assert_eq!(
                pool_cfg.compression,
                Compression::Zstd { level: 3 },
                "в примере {format:?} пул {pool} должен использовать Zstd level 3"
            );
        }
    }
}

#[test]
fn example_agent_configs_validate_optional_sections() {
    let examples = [
        (ConfigFormat::Toml, include_str!("../examples/agent.toml")),
        (ConfigFormat::Yaml, include_str!("../examples/agent.yaml")),
    ];

    for (format, example) in examples {
        let cfg = match format {
            ConfigFormat::Toml => toml::from_str::<AgentConfig>(example)
                .unwrap_or_else(|err| panic!("ошибка разбора TOML-примера: {err}")),
            ConfigFormat::Yaml => serde_yaml::from_str::<AgentConfig>(example)
                .unwrap_or_else(|err| panic!("ошибка разбора YAML-примера: {err}")),
        };

        if let Some(control) = &cfg.control {
            control
                .validate()
                .unwrap_or_else(|err| panic!("control в примере {format:?}: {err}"));
        }
        for entry in &cfg.kafka_pull {
            entry
                .validate()
                .unwrap_or_else(|err| panic!("kafka_pull в примере {format:?}: {err}"));
        }
        if let Some(p2p) = &cfg.p2p {
            p2p.validate()
                .unwrap_or_else(|err| panic!("p2p в примере {format:?}: {err}"));
        }
        validate_otel_config(cfg.otel.as_ref())
            .unwrap_or_else(|err| panic!("otel в примере {format:?}: {err}"));
    }
}
