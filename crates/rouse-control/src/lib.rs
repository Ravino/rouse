//! Опциональный Rouse Control 2.0: content-addressed хранилище бандлов и canary/волновой rollout.
//!
//! Без Control агент полностью работает с локальным TOML/YAML. Remote bundle — только
//! `RuntimeSnapshot::canonical_bytes()` с единым идентификатором `BLAKE3(bytes)`. Rollback
//! оформляется новым манифестом с **более высоким** поколением через `RuntimeSnapshot::rebased`;
//! уменьшение поколения запрещено как replay-защита. Продвижение волн защищено кворумом живых
//! агентов и fail-closed SLI gates из Prometheus-совместимого источника.

#![forbid(unsafe_code)]

use std::net::SocketAddr;
use std::path::PathBuf;

use serde::{Deserialize, Serialize};

pub mod bundle;
pub mod gates;
pub mod http;
#[cfg(feature = "control-nats")]
pub mod nats;
#[cfg(feature = "p2p")]
pub mod p2p;
pub mod report_batch;
pub mod rollout;
pub mod telemetry;

pub use bundle::{
    BundleStore, BundleStoreError, BundleValidator, PutOutcome, SchemaAndTransformValidator,
};
pub use gates::{
    DynGateSource, FnGateSource, GateError, GateSource, GateSpec, MAX_GATES, MAX_PROMQL_CHARS,
    PrometheusGateSource, evaluate_gates, evaluate_gates_with_telemetry,
};
pub use http::{HttpControlConfig, HttpControlError, serve_http};
#[cfg(feature = "control-nats")]
pub use nats::{
    BUNDLE_OBJECT_PREFIX, DESIRED_KEY_PREFIX, NatsControl, NatsControlConfig, NatsControlError,
    REPORT_KEY_V2_MARKER, REPORT_WATCH_FILTER, REPORTS_KEY_PREFIX, bundle_object_name, desired_key,
    personal_desired_key, report_key,
};
pub use report_batch::{MAX_REPORT_BATCH_SIZE, ReportBatchRequest, ReportBatchResponse};
pub use rollout::{
    Clock, CohortDesiredSnapshot, ManualClock, PublishRollout, RolloutEngine, RolloutEngineConfig,
    RolloutError, RolloutHandle, RolloutPolicy, SystemClock,
};
pub use rouse_core::{
    ApplyReport, ApplyState, BundleManifest, CohortProgress, DesiredManifest,
    MAX_CANONICAL_BUNDLE_BYTES, ManifestError, RolloutPhase, RolloutStatus, SnapshotError,
};
pub use telemetry::{PROMETHEUS_CONTENT_TYPE, Telemetry};

#[cfg(test)]
use rouse_core::{BundleHash, Generation};

/// Ошибки Control plane (обратно совместимый алиас [`ManifestError`] из `rouse-core`).
pub type ControlError = ManifestError;

fn default_listen() -> SocketAddr {
    "127.0.0.1:13382".parse().expect("валидный SocketAddr")
}

fn default_bundle_dir() -> PathBuf {
    PathBuf::from("/var/lib/rouse-control/bundles")
}

fn default_max_bundle_bytes() -> u64 {
    MAX_CANONICAL_BUNDLE_BYTES as u64
}

fn default_gate_staleness_secs() -> u64 {
    60
}

fn default_tick_interval_ms() -> u64 {
    500
}

fn default_max_request_bytes() -> usize {
    1 << 20
}

fn default_max_concurrent_requests() -> usize {
    256
}

/// Конфигурация Rouse Control (TOML/YAML).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ControlConfig {
    /// Адрес API Control.
    #[serde(default = "default_listen")]
    pub listen: SocketAddr,
    /// Каталог хранения манифестов/бандлов и durable state rollout.
    #[serde(default = "default_bundle_dir")]
    pub bundle_dir: PathBuf,
    /// Максимальный размер одного бандла (не более 64 MiB).
    #[serde(default = "default_max_bundle_bytes")]
    pub max_bundle_bytes: u64,
    /// Явное подтверждение доверенного TLS reverse proxy для non-loopback plaintext listener.
    #[serde(default)]
    pub trusted_tls_proxy: bool,
    /// Базовый URL Prometheus-совместимого API для fail-closed SLI gates.
    #[serde(default)]
    pub prometheus_url: Option<String>,
    /// Максимальный возраст sample Prometheus (в секундах) до признания устаревшим.
    #[serde(default = "default_gate_staleness_secs")]
    pub gate_staleness_secs: u64,
    /// Период фонового тика планировщика rollout (мс).
    #[serde(default = "default_tick_interval_ms")]
    pub tick_interval_ms: u64,
    /// Максимальный размер JSON-тела запросов API (байт).
    #[serde(default = "default_max_request_bytes")]
    pub max_request_bytes: usize,
    /// Максимум одновременно обрабатываемых HTTP-запросов.
    #[serde(default = "default_max_concurrent_requests")]
    pub max_concurrent_requests: usize,
    /// URL NATS для JetStream KV/Object Store и RPC (требует сборку с фичей `control-nats`).
    #[serde(default)]
    pub nats_url: Option<String>,
    /// Опциональная P2P-раздача бандлов (требует сборку с фичей `p2p`).
    #[serde(default)]
    pub p2p: Option<P2pControlSection>,
}

fn default_p2p_listen() -> SocketAddr {
    "127.0.0.1:13390".parse().expect("валидный SocketAddr")
}

fn default_p2p_group() -> String {
    "default".to_owned()
}

const fn default_p2p_chunk_bytes() -> u32 {
    256 << 10
}

const fn default_p2p_announce_interval_ms() -> u64 {
    5_000
}

/// Секция `[p2p]` конфигурации Rouse Control.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct P2pControlSection {
    /// Адрес P2P TCP/TLS-слушателя.
    #[serde(default = "default_p2p_listen")]
    pub listen: SocketAddr,
    /// Начальные bootstrap-пиры региона (multiaddr с `/p2p/<peer_id>`).
    #[serde(default)]
    pub bootstrap_peers: Vec<String>,
    /// Группа распространения (часть gossipsub-топика).
    #[serde(default = "default_p2p_group")]
    pub distribution_group: String,
    /// Регион развёртывания (часть gossipsub-топика).
    #[serde(default = "default_p2p_group")]
    pub region: String,
    /// Максимальный размер чанка при выдаче (4 KiB..=4 MiB).
    #[serde(default = "default_p2p_chunk_bytes")]
    pub chunk_bytes: u32,
    /// Период сверки rollout-манифестов и повторной публикации объявлений (мс).
    #[serde(default = "default_p2p_announce_interval_ms")]
    pub announce_interval_ms: u64,
}

impl Default for P2pControlSection {
    fn default() -> Self {
        Self {
            listen: default_p2p_listen(),
            bootstrap_peers: Vec::new(),
            distribution_group: default_p2p_group(),
            region: default_p2p_group(),
            chunk_bytes: default_p2p_chunk_bytes(),
            announce_interval_ms: default_p2p_announce_interval_ms(),
        }
    }
}

impl Default for ControlConfig {
    fn default() -> Self {
        Self {
            listen: default_listen(),
            bundle_dir: default_bundle_dir(),
            max_bundle_bytes: default_max_bundle_bytes(),
            trusted_tls_proxy: false,
            prometheus_url: None,
            gate_staleness_secs: default_gate_staleness_secs(),
            tick_interval_ms: default_tick_interval_ms(),
            max_request_bytes: default_max_request_bytes(),
            max_concurrent_requests: default_max_concurrent_requests(),
            nats_url: None,
            p2p: None,
        }
    }
}

impl ControlConfig {
    /// Возвращает пример TOML-конфигурации.
    pub fn default_toml_example() -> &'static str {
        include_str!("../examples/control.toml")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn manifest(generation: u64, previous: Option<BundleHash>) -> BundleManifest {
        BundleManifest {
            generation: Generation(generation),
            bundle_hash: BundleHash::compute(&generation.to_le_bytes()),
            previous_known_good: previous,
            target_cohorts: vec!["canary".to_owned()],
            created_at_unix_ms: generation * 1000,
        }
    }

    #[test]
    fn rollback_requires_higher_generation() {
        let v1 = manifest(1, None);
        let v2 = manifest(2, Some(v1.bundle_hash));
        assert!(v2.validate_transition(Some(&v1)).is_ok());
        // Попытка откатиться через понижение поколения отклоняется.
        let replay = manifest(1, Some(v2.bundle_hash));
        assert!(matches!(
            replay.validate_transition(Some(&v2)),
            Err(ControlError::NonMonotonicGeneration { .. })
        ));
    }

    #[test]
    fn classifies_zero_bundle_hash_and_invalid_rollback_references() {
        let mut zero = manifest(1, None);
        zero.bundle_hash = BundleHash::ZERO;
        assert_eq!(
            zero.validate_transition(None),
            Err(ControlError::InvalidBundleHash)
        );

        let v1 = manifest(1, None);
        let v2 = manifest(2, Some(v1.bundle_hash));
        assert!(v2.validate_transition(None).is_ok());

        let mut zero_prev = manifest(2, Some(BundleHash::ZERO));
        assert_eq!(
            zero_prev.validate_transition(None),
            Err(ControlError::InvalidPreviousHash)
        );
        zero_prev.previous_known_good = Some(zero_prev.bundle_hash);
        assert_eq!(
            zero_prev.validate_transition(None),
            Err(ControlError::InvalidPreviousHash)
        );

        let mut blank_cohort = manifest(3, Some(v1.bundle_hash));
        blank_cohort.target_cohorts = vec![" ".to_owned()];
        assert_eq!(
            blank_cohort.validate_transition(Some(&v2)),
            Err(ControlError::EmptyCohorts)
        );
    }

    #[test]
    fn legacy_config_without_new_fields_deserializes_with_safe_defaults() {
        let cfg: ControlConfig = toml::from_str(
            r#"
listen = "127.0.0.1:13382"
bundle_dir = "/tmp/bundles"
max_bundle_bytes = 67108864
"#,
        )
        .expect("обратно совместимый TOML");
        assert!(!cfg.trusted_tls_proxy);
        assert!(cfg.prometheus_url.is_none());
        assert!(cfg.nats_url.is_none());
        assert_eq!(cfg.tick_interval_ms, 500);
    }
}
