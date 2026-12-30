//! Пример M13: компиляция TOML в canonical bundle, загрузка в Rouse Control и публикация canary rollout.
//!
//! Запуск (при работающем `rouse-control` на `127.0.0.1:13382`):
//! `cargo run -p rouse-control --example m13_rollout`

use std::collections::BTreeMap;
use std::process::ExitCode;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result};
use clap::Parser;
use rouse_control::{DesiredManifest, PublishRollout, RolloutPhase, RolloutPolicy};
use rouse_core::{
    ApplyReport, ApplyState, BundleHash, BundleManifest, Compression, Generation, PoolConfig,
    ReplicaConfig, RolloutStatus, RouteSnapshot, RuntimeSnapshot, SchemaSnapshot, ShardPolicy,
    StreamRoute,
};

#[derive(Debug, Parser)]
#[command(about = "Публикация canonical bundle и canary rollout через HTTP API Rouse Control")]
struct Cli {
    #[arg(long, default_value = "http://127.0.0.1:13382")]
    url: String,
}

fn build_snapshot(generation: u64) -> RuntimeSnapshot {
    let mut pools = BTreeMap::new();
    pools.insert(
        "default".to_owned(),
        PoolConfig {
            replicas: vec![ReplicaConfig {
                endpoint: "http://127.0.0.1:8123".to_owned(),
                weight: 1,
            }],
            compression: Compression::None,
            max_in_flight: 8,
        },
    );
    let mut streams = BTreeMap::new();
    streams.insert(
        "db.events".to_owned(),
        StreamRoute {
            storage: rouse_core::StorageBackend::Disk,
            push_schema: None,
            default_pool: "default".to_owned(),
            policy: ShardPolicy::Explicit,
            shards: BTreeMap::new(),
            pools,
            max_outbox_bytes: None,
            max_pending_batches: None,
            schema_validation: false,
            batching: None,
            durability: None,
        },
    );
    let now_ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0);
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
        created_at_unix_ms: now_ms,
    };
    snap.bundle_hash = snap.compute_bundle_hash().expect("хеш снапшота");
    snap
}

#[tokio::main]
async fn main() -> ExitCode {
    match run(Cli::parse()).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            eprintln!("m13_rollout: {err:#}");
            ExitCode::FAILURE
        }
    }
}

async fn run(cli: Cli) -> Result<()> {
    let client = reqwest::Client::builder().use_rustls_tls().build()?;
    let snap = build_snapshot(1);
    let bytes = snap.canonical_bytes().context("канонический JSON бандла")?;
    let hash = snap.bundle_hash;

    // 1. Загружаем immutable canonical bundle (содержимое адресуется BLAKE3-хешем).
    let put: serde_json::Value = client
        .put(format!("{}/v1/bundles/{hash}", cli.url))
        .body(bytes)
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    println!("бандл загружен: {put}");

    // 2. Регистрируем живых агентов в canary и fleet (heartbeat при опросе desired).
    let _ = client
        .get(format!(
            "{}/v1/cohorts/canary/desired?agent_id=agent-canary-1",
            cli.url
        ))
        .send()
        .await?;
    let _ = client
        .get(format!(
            "{}/v1/cohorts/fleet/desired?agent_id=agent-fleet-1",
            cli.url
        ))
        .send()
        .await?;
    publish_rollout(&client, &cli.url, &snap).await?;
    Ok(())
}

async fn publish_rollout(
    client: &reqwest::Client,
    url: &str,
    snap: &RuntimeSnapshot,
) -> Result<DesiredManifest> {
    let manifest = BundleManifest {
        generation: snap.generation,
        bundle_hash: snap.bundle_hash,
        previous_known_good: None,
        target_cohorts: vec!["canary".to_owned(), "fleet".to_owned()],
        created_at_unix_ms: snap.created_at_unix_ms,
    };
    let policy = RolloutPolicy {
        ack_quorum_bps: 10_000,
        ack_timeout_ms: 30_000,
        observation_window_ms: 60_000,
        gate_interval_ms: 5_000,
        agent_ttl_ms: 30_000,
        rollback_on_failure: true,
        gates: Vec::new(),
    };
    let status: RolloutStatus = client
        .post(format!("{url}/v1/rollouts"))
        .json(&PublishRollout {
            manifest: manifest.clone(),
            waves: vec![vec!["canary".to_owned()], vec!["fleet".to_owned()]],
            policy,
        })
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    println!("rollout опубликован: {status:?}");

    // 3. Агент забирает желаемый манифест, применяет бандл и подтверждает активацию.
    let desired: DesiredManifest = client
        .get(format!("{url}/v1/cohorts/canary/desired"))
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    let report = ApplyReport {
        agent_id: "agent-canary-1".to_owned(),
        cohort: "canary".to_owned(),
        generation: snap.generation,
        bundle_hash: snap.bundle_hash,
        state: ApplyState::Activated,
        active_generation: snap.generation,
        active_hash: snap.bundle_hash,
        detail: None,
        observed_at_unix_ms: snap.created_at_unix_ms,
    };
    let _: serde_json::Value = client
        .post(format!("{url}/v1/reports"))
        .json(&report)
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    tokio::time::sleep(Duration::from_millis(50)).await;
    let status: RolloutStatus = client
        .get(format!("{url}/v1/rollouts/{}", snap.generation))
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    assert_ne!(status.phase, RolloutPhase::Aborted);
    println!("статус после ACK canary: {status:?}");
    Ok(desired)
}
