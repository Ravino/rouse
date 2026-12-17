//! Точка входа `rouse-control`: HTTP API, RolloutEngine, fail-closed Prometheus gates и NATS (опционально).

#![forbid(unsafe_code)]

use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result, bail};
use clap::Parser;
use rouse_control::ControlConfig;
use rouse_control::bundle::BundleStore;
use rouse_control::gates::{DynGateSource, PrometheusGateSource};
use rouse_control::http::{HttpControlConfig, serve_http};
use rouse_control::rollout::{RolloutEngine, RolloutEngineConfig, SystemClock};
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;
use tracing::info;

#[derive(Debug, Parser)]
#[command(
    name = "rouse-control",
    version,
    about = "Опциональный Rouse Control 2.0 — публикация бандлов и rollout"
)]
struct Cli {
    /// Путь к конфигу TOML или YAML.
    #[arg(short, long)]
    config: Option<PathBuf>,
    /// Только проверить конфигурацию и выйти.
    #[arg(long)]
    check_config: bool,
    /// Вывести пример конфигурации по умолчанию.
    #[arg(long)]
    print_default_config: bool,
}

#[tokio::main]
async fn main() -> ExitCode {
    let cli = Cli::parse();
    if cli.print_default_config {
        print!("{}", ControlConfig::default_toml_example());
        return ExitCode::SUCCESS;
    }
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .init();

    let result = run(cli).await;
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            eprintln!("rouse-control: {err:#}");
            ExitCode::FAILURE
        }
    }
}

async fn run(cli: Cli) -> Result<()> {
    let config = match &cli.config {
        Some(path) => {
            let text = std::fs::read_to_string(path)
                .with_context(|| format!("чтение {}", path.display()))?;
            match path.extension().and_then(|e| e.to_str()).unwrap_or("toml") {
                "toml" => toml::from_str(&text).context("разбор TOML")?,
                "yaml" | "yml" => serde_yaml::from_str(&text).context("разбор YAML")?,
                other => bail!("неподдерживаемый формат конфига: {other}"),
            }
        }
        None => ControlConfig::default(),
    };

    let max_bundle_bytes = usize::try_from(config.max_bundle_bytes)
        .context("max_bundle_bytes не помещается в usize")?;
    let http_config = HttpControlConfig {
        listen: config.listen,
        max_bundle_bytes,
        max_request_bytes: config.max_request_bytes,
        max_concurrent_requests: config.max_concurrent_requests,
        trusted_tls_proxy: config.trusted_tls_proxy,
    };
    http_config
        .validate()
        .context("проверка безопасности адреса прослушивания")?;

    if let Some(p2p) = &config.p2p {
        #[cfg(feature = "p2p")]
        {
            p2p.to_p2p_config()?;
        }
        #[cfg(not(feature = "p2p"))]
        {
            let _ = p2p;
            bail!("секция [p2p] задана в конфиге, но rouse-control собран без фичи `p2p`");
        }
    }

    if cli.check_config {
        println!("IS OK!");
        return Ok(());
    }

    let store = BundleStore::with_max_bytes(&config.bundle_dir, max_bundle_bytes)
        .with_context(|| format!("открытие BundleStore в {}", config.bundle_dir.display()))?;

    let gate_source: Option<Arc<dyn DynGateSource>> = match &config.prometheus_url {
        Some(url) => {
            let source = PrometheusGateSource::new(url.clone())
                .with_context(|| format!("создание PrometheusGateSource для {url}"))?
                .with_max_staleness_secs(config.gate_staleness_secs);
            Some(Arc::new(source))
        }
        None => None,
    };

    let cancel = CancellationToken::new();
    let telemetry = rouse_control::Telemetry::new();
    let handle = RolloutEngine::spawn_with_telemetry(
        RolloutEngineConfig {
            store: store.clone(),
            gate_source,
            clock: Arc::new(SystemClock),
            tick_interval: Duration::from_millis(config.tick_interval_ms.max(10)),
        },
        cancel.clone(),
        telemetry,
    )
    .context("запуск RolloutEngine")?;

    #[cfg(feature = "control-nats")]
    if let Some(nats_url) = &config.nats_url {
        let nats_cfg = rouse_control::NatsControlConfig {
            url: nats_url.clone(),
            ..Default::default()
        };
        rouse_control::NatsControl::connect(
            nats_cfg,
            handle.clone(),
            store.clone(),
            cancel.clone(),
        )
        .await
        .context("подключение NATS JetStream")?;
        info!(url = %nats_url, "NATS JetStream мост запущен");
    }
    #[cfg(not(feature = "control-nats"))]
    if config.nats_url.is_some() {
        bail!("в конфигурации задан nats_url, но rouse-control собран без фичи `control-nats`");
    }

    #[cfg(feature = "p2p")]
    let p2p_node = match &config.p2p {
        Some(section) => {
            let p2p_config = section.to_p2p_config()?;
            let node = rouse_p2p::P2pNode::start(
                p2p_config,
                Arc::new(store.clone()),
                cancel.child_token(),
            )
            .context("запуск P2P-узла Control")?;
            let announcer = rouse_control::p2p::spawn_rollout_announcer(
                node.handle.clone(),
                handle.clone(),
                section.announce_interval_ms,
                cancel.child_token(),
            );
            info!(listen = %section.listen, "P2P-раздача бандлов Control запущена");
            Some((node, announcer))
        }
        None => None,
    };

    let listener = TcpListener::bind(config.listen)
        .await
        .with_context(|| format!("привязка HTTP listener {}", config.listen))?;
    let local_addr = listener.local_addr()?;
    info!(listen = %local_addr, "rouse-control HTTP API запущен");

    let shutdown_cancel = cancel.clone();
    tokio::spawn(async move {
        wait_shutdown_signal().await;
        info!("получен сигнал завершения, останавливаем rouse-control");
        shutdown_cancel.cancel();
    });

    serve_http(listener, handle.clone(), store, http_config, cancel.clone())
        .await
        .context("работа HTTP-сервера Control")?;
    let _ = handle.shutdown().await;
    #[cfg(feature = "p2p")]
    if let Some((node, announcer)) = p2p_node {
        announcer.await.ok();
        if let Err(err) = node.task.await {
            tracing::warn!(error = %err, "задача P2P-узла Control завершилась с ошибкой");
        }
    }
    Ok(())
}

async fn wait_shutdown_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        let mut term = signal(SignalKind::terminate()).expect("SIGTERM handler");
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {}
            _ = term.recv() => {}
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}
