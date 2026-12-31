//! Точка входа `rouse-edge`: CLI, TOML/YAML конфигурация и graceful shutdown по SIGINT/SIGTERM.

#![forbid(unsafe_code)]

use std::process::ExitCode;

use anyhow::{Context, Result};
use clap::Parser;
use futures_util::FutureExt;
use rouse_edge::{EdgeConfig, EdgeServer};
use tokio_util::sync::CancellationToken;
use tracing::info;

#[derive(Debug, Parser)]
#[command(
    name = "rouse-edge",
    version,
    about = "Rouse Edge 2.0 — прокси с backpressure перед ClickHouse"
)]
struct Cli {
    /// Путь к конфигу TOML или YAML.
    #[arg(short, long)]
    config: Option<std::path::PathBuf>,
    /// Адрес upstream ClickHouse (по умолчанию http://127.0.0.1:8124).
    #[arg(long, default_value = "http://127.0.0.1:8124")]
    upstream: String,
    /// Адрес прослушивания HTTP + Meow (по умолчанию 0.0.0.0:8123 или listen из конфига).
    #[arg(long)]
    listen: Option<std::net::SocketAddr>,
    /// Только проверить конфигурацию и выйти.
    #[arg(long)]
    check_config: bool,
    /// Вывести пример конфигурации по умолчанию.
    #[arg(long)]
    print_default_config: bool,
}

#[tokio::main]
async fn main() -> ExitCode {
    match run().await {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            eprintln!("rouse-edge: {err:#}");
            ExitCode::FAILURE
        }
    }
}

async fn run() -> Result<()> {
    let cli = Cli::parse();
    if cli.print_default_config {
        print!("{}", EdgeConfig::default_toml_example());
        return Ok(());
    }

    let config = match &cli.config {
        Some(path) => {
            let mut cfg = EdgeConfig::from_path(path).map_err(anyhow::Error::msg)?;
            if let Some(listen) = cli.listen {
                cfg.listen = listen;
                cfg.validate().map_err(anyhow::Error::msg)?;
            }
            cfg
        }
        None => {
            let mut cfg = EdgeConfig::default_with_upstream(&cli.upstream);
            if let Some(listen) = cli.listen {
                cfg.listen = listen;
            }
            cfg.validate().map_err(anyhow::Error::msg)?;
            cfg
        }
    };
    if cli.check_config {
        println!("IS OK!");
        return Ok(());
    }

    let otel_guard = init_tracing(&config)?;
    // Все ошибки после инициализации OTel собираются в общий `result`, чтобы shutdown
    // провайдера выполнялся всегда, а исходная ошибка data plane сохраняла приоритет.
    let result = run_server(config, otel_guard.is_enabled()).await;
    if let Err(err) = otel_guard.shutdown().await {
        tracing::warn!(error = %err, "завершение OpenTelemetry завершилось с ошибкой");
    }
    result
}

async fn run_server(config: EdgeConfig, otel_enabled: bool) -> Result<()> {
    let server = EdgeServer::bind(config.clone())
        .await
        .with_context(|| "запуск Rouse Edge")?;
    let handle = server.handle();
    info!(
        http = %handle.http_addr,
        meow = ?handle.meow_addr,
        upstream = %config.upstream,
        max_concurrent_requests = config.max_concurrent_requests,
        tls = config.tls.is_some(),
        otel = otel_enabled,
        "rouse-edge запущен"
    );

    let cancel = CancellationToken::new();
    let shutdown_signal: std::pin::Pin<Box<dyn std::future::Future<Output = Result<()>>>> =
        async move {
            #[cfg(unix)]
            {
                use tokio::signal::unix::{SignalKind, signal};
                let mut term = signal(SignalKind::terminate()).context("регистрация SIGTERM")?;
                tokio::select! {
                    res = tokio::signal::ctrl_c() => res.context("ожидание SIGINT"),
                    _ = term.recv() => Ok(()),
                }
            }
            #[cfg(not(unix))]
            {
                tokio::signal::ctrl_c().await.context("ожидание Ctrl+C")
            }
        }
        .boxed();
    let server_fut = server.run(cancel.child_token());
    tokio::pin!(server_fut);
    tokio::select! {
        res = &mut server_fut => res.context("работа сервера Rouse Edge"),
        res = shutdown_signal => {
            res?;
            info!("получен сигнал остановки, выполняется graceful shutdown");
            cancel.cancel();
            match tokio::time::timeout(std::time::Duration::from_secs(15), &mut server_fut).await {
                Ok(res) => res.context("работа сервера Rouse Edge"),
                Err(_) => {
                    tracing::warn!("истёк внешний grace timeout остановки Rouse Edge");
                    Ok(())
                }
            }
        }
    }
}

fn init_tracing(config: &EdgeConfig) -> Result<rouse_telemetry::OtelGuard> {
    let filter = tracing_subscriber::EnvFilter::from_default_env();
    #[cfg(feature = "otel")]
    {
        rouse_telemetry::init_tracing(config.otel.as_ref(), "rouse-edge", filter)
            .map_err(Into::into)
    }
    #[cfg(not(feature = "otel"))]
    {
        rouse_edge::validate_otel_config(config.otel.as_ref())?;
        tracing_subscriber::fmt().with_env_filter(filter).init();
        Ok(rouse_telemetry::OtelGuard::disabled())
    }
}
