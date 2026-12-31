//! Точка входа `rouse-agent`: CLI, локальный TOML/YAML-конфиг, Control plane и graceful shutdown.
//!
//! Ingest-слушатели открываются только после завершения восстановления конфигурации
//! (`ConfigManager::recover`) и активации начального known-good снапшота.

#![forbid(unsafe_code)]

use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};
use clap::Parser;
use futures_util::StreamExt;
#[cfg(any(
    not(feature = "control-http"),
    not(feature = "control-nats"),
    not(feature = "p2p")
))]
use rouse_agent::ConfigError;
use rouse_agent::ControlConfig;
#[cfg(any(feature = "control-http", feature = "control-nats"))]
use rouse_agent::control::ManifestSource;
#[cfg(any(feature = "control-http", feature = "control-nats"))]
use rouse_agent::control::ManifestWatch;
use rouse_agent::control::{
    AgentPreparer, ConfigManager, ConfigManagerHandle, ConfigManagerOptions, DiskBundleCache,
};
#[cfg(feature = "clickhouse")]
use rouse_agent::delivery::{DeliveryConfig, DeliveryLoop};
use rouse_agent::ingress::{IngressMetrics, IngressServers, OutboxRouter, PushNormalizer};
#[cfg(feature = "clickhouse")]
use rouse_agent::router::{Router, RouterConfig};
use rouse_agent::telemetry::Telemetry;
use rouse_agent::{ConfigFormat, ConfigSource, LocalConfigSource};
#[cfg(any(feature = "control-http", feature = "control-nats"))]
use rouse_core::BundleHash;
use rouse_core::SnapshotStore;
use rouse_store::{InMemoryOutbox, Outbox, WalConfig, WalOutbox};
use tokio_util::sync::CancellationToken;
use tracing::{info, warn};

#[derive(Debug, Parser)]
#[command(
    name = "rouse-agent",
    version,
    about = "Rouse Agent 2.0 — ingest и надёжная доставка в ClickHouse"
)]
struct Cli {
    /// Путь к локальному конфигу TOML или YAML.
    #[arg(short, long)]
    config: Option<PathBuf>,
    /// Только проверить конфиг и выйти.
    #[arg(long)]
    lint: bool,
    /// Вывести пример конфигурации по умолчанию и выйти.
    #[arg(long, value_name = "FORMAT")]
    print_default_config: Option<FormatArg>,
}

#[derive(Debug, Clone, Copy, clap::ValueEnum)]
enum FormatArg {
    Toml,
    Yaml,
}

#[tokio::main]
async fn main() -> ExitCode {
    match run().await {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            eprintln!("rouse-agent: {err:#}");
            ExitCode::FAILURE
        }
    }
}

async fn run() -> Result<()> {
    let cli = Cli::parse();
    if let Some(format) = cli.print_default_config {
        let example = match format {
            FormatArg::Toml => ConfigFormat::Toml.default_example(),
            FormatArg::Yaml => ConfigFormat::Yaml.default_example(),
        };
        print!("{example}");
        return Ok(());
    }

    let path = cli
        .config
        .unwrap_or_else(|| PathBuf::from("rouse-agent.toml"));
    let local_source = LocalConfigSource::new(&path, Arc::new(SnapshotStore::default()));
    let config = local_source
        .load_agent_config()
        .with_context(|| format!("загрузка конфига {}", path.display()))?;
    config.ingress.validate(config.listen_http)?;
    config.validate()?;

    if let Some(control) = &config.control {
        control.validate()?;
        if control.is_nats() {
            #[cfg(not(feature = "control-nats"))]
            return Err(ConfigError::ControlNatsFeatureDisabled.into());
        } else {
            #[cfg(not(feature = "control-http"))]
            return Err(ConfigError::ControlFeatureDisabled.into());
        }
    }

    for entry in &config.kafka_pull {
        entry.validate()?;
    }
    if let Some(p2p) = &config.p2p {
        p2p.validate()?;
        #[cfg(not(feature = "p2p"))]
        return Err(ConfigError::P2pFeatureDisabled.into());
    }
    if !config.kafka_pull.is_empty() {
        #[cfg(not(feature = "kafka"))]
        return Err(ConfigError::KafkaFeatureDisabled.into());
        #[cfg(all(feature = "kafka", not(all(feature = "arrow", feature = "schemas"))))]
        return Err(rouse_agent::ConfigError::Parse(
            "секция kafka_pull требует фичи kafka, arrow и schemas".to_owned(),
        )
        .into());
    }
    rouse_agent::validate_otel_config(config.otel.as_ref())?;

    let filter = tracing_subscriber::EnvFilter::from_default_env();
    // `init_tracing` устанавливает глобальный subscriber, поэтому вызывается один раз
    // после валидации startup-only секций и строго внутри Tokio runtime. Режим `--lint`
    // проверяет конфиг без создания OTLP exporter и BatchSpanProcessor.
    #[cfg(feature = "otel")]
    let otel_guard = if cli.lint {
        tracing_subscriber::fmt().with_env_filter(filter).init();
        rouse_telemetry::OtelGuard::disabled()
    } else {
        rouse_telemetry::init_tracing(config.otel.as_ref(), "rouse-agent", filter)
            .context("инициализация OpenTelemetry")?
    };
    #[cfg(not(feature = "otel"))]
    tracing_subscriber::fmt().with_env_filter(filter).init();

    let result = run_data_plane(&config, &local_source, &path, cli.lint).await;

    // OTel flush выполняется строго после остановки ingress, Kafka, delivery/router и WAL.
    // Ошибка или таймаут экспорта логируются warn и не меняют итоговый exit code.
    #[cfg(feature = "otel")]
    if let Err(err) = otel_guard.shutdown().await {
        warn!(error = %err, "завершение OpenTelemetry завершилось с ошибкой");
    }
    result
}

async fn run_data_plane(
    config: &rouse_agent::AgentConfig,
    local_source: &LocalConfigSource,
    path: &std::path::Path,
    lint: bool,
) -> Result<()> {
    let telemetry = Telemetry::new();
    let state_dir = config.control.as_ref().map_or_else(
        || config.outbox_dir.join("control-cache"),
        |c| c.state_dir.clone(),
    );
    let cache = DiskBundleCache::open(&state_dir)
        .with_context(|| format!("открытие кэша бандлов {}", state_dir.display()))?;
    let store = Arc::new(SnapshotStore::default());
    let mut manager = ConfigManager::new(
        Arc::clone(&store),
        cache.clone(),
        AgentPreparer,
        telemetry.clone(),
        ConfigManagerOptions {
            agent_id: config
                .control
                .as_ref()
                .map_or_else(|| "local-agent".to_owned(), |c| c.agent_id.clone()),
            cohort: config
                .control
                .as_ref()
                .map_or_else(|| "local".to_owned(), |c| c.cohort.clone()),
            max_bundle_bytes: config
                .control
                .as_ref()
                .map_or(64 << 20, |c| c.max_bundle_bytes),
            fetch_timeout: Duration::from_millis(
                config
                    .control
                    .as_ref()
                    .map_or(15_000, |c| c.fetch_timeout_ms),
            ),
            ..ConfigManagerOptions::default()
        },
    );

    // Recovery выполняется строго до bind HTTP/gRPC/UDP и до открытия WAL.
    let recovered = manager.recover().await?;
    if recovered.is_none() {
        let initial = local_source
            .load()
            .await
            .with_context(|| format!("компиляция начального конфига {}", path.display()))?;
        let active = manager
            .apply_bootstrap(initial)
            .await
            .context("активация начального локального снапшота")?;
        info!(
            generation = %active.generation,
            hash = %active.bundle_hash,
            "активирован начальный локальный known-good снапшот"
        );
    }

    if lint {
        let snapshot = store.load();
        println!("file: {}", path.display());
        println!("generation\t{}", snapshot.generation);
        println!("hash\t{}", snapshot.bundle_hash);
        println!("IS OK!");
        return Ok(());
    }

    let cancel = CancellationToken::new();
    #[cfg(feature = "p2p")]
    let p2p_node = match &config.p2p {
        Some(p2p_section) => {
            let p2p_config = p2p_section.to_p2p_config()?;
            let node = rouse_p2p::P2pNode::start(
                p2p_config,
                Arc::new(cache.clone()),
                cancel.child_token(),
            )?;
            if let Some(snapshot) = &recovered
                && snapshot.bundle_hash != rouse_core::BundleHash::ZERO
            {
                let _ = node
                    .handle
                    .announce(snapshot.generation, snapshot.bundle_hash)
                    .await;
            }
            Some(node)
        }
        None => None,
    };

    if let Some(control) = &config.control {
        #[cfg(feature = "p2p")]
        {
            let p2p_fetch = p2p_node.as_ref().and_then(|node| {
                let section = config.p2p.as_ref()?;
                // Оставляем запас на HTTPS fallback внутри общего `control.fetch_timeout_ms`.
                let timeout = Duration::from_millis(section.fetch_timeout_ms);
                Some((node.handle.clone(), timeout))
            });
            manager = attach_remote_control(manager, control, p2p_fetch, &telemetry).await?;
        }
        #[cfg(not(feature = "p2p"))]
        {
            manager = attach_remote_control(manager, control, (), &telemetry).await?;
        }
    }

    let (handle, mut actor_task) = manager.spawn(cancel.child_token());
    let watch = local_source.watch_snapshots(cancel.child_token()).await?;
    spawn_local_reload(&handle, watch, &telemetry);

    if let Some(control) = &config.control {
        spawn_remote_control(&handle, control, cancel.child_token())?;
    }

    let http_listener = tokio::net::TcpListener::bind(config.listen_http)
        .await
        .with_context(|| format!("bind HTTP ingress {}", config.listen_http))?;
    let mut wal_config = WalConfig::new(config.outbox_dir.clone(), config.max_outbox_bytes);
    wal_config.relaxed_sync_interval =
        Duration::from_millis(config.ingress.relaxed_sync_interval_ms);
    let wal = WalOutbox::open(wal_config)
        .await
        .context("открытие локального WAL")?;
    telemetry.register_collector(wal.metrics());
    let recovered_wal = wal.recover().await?;
    info!(
        pending = recovered_wal.replayable_count,
        contiguous = recovered_wal.checkpoint.contiguous_sequence,
        "локальный WAL восстановлен"
    );
    telemetry.update_wal_checkpoint(&recovered_wal.checkpoint, now_unix_ms());
    spawn_wal_metrics(&wal, &telemetry, cancel.child_token());

    // OutboxRouter и push-нормализатор общие для push ingress и Kafka pull: нормализатор
    // вызывается только push-транспортами до submit*, Kafka пишет уже декодированный Arrow.
    let has_memory_tables = config
        .routes
        .values()
        .any(|r| r.storage == rouse_core::StorageBackend::Memory);
    let memory_outbox = if has_memory_tables {
        Some(Arc::new(InMemoryOutbox::with_limits(
            config.memory_store.max_bytes,
            config.memory_store.max_entries,
            config.memory_store.max_entries.clamp(1_024, 65_536),
        )))
    } else {
        None
    };
    if let Some(mem) = &memory_outbox {
        telemetry.register_collector(mem.clone());
    }

    #[cfg(all(feature = "arrow", feature = "schemas"))]
    let push_normalizer = {
        use std::collections::HashMap;
        let mut clients = HashMap::new();
        let mut sr_configs = HashMap::new();
        for (name, dto) in &config.schema_registries {
            let runtime = dto.to_runtime().map_err(anyhow::Error::msg)?;
            let client = rouse_agent::HttpSchemaRegistry::new(runtime.clone(), None)
                .map_err(anyhow::Error::msg)
                .with_context(|| format!("клиент Schema Registry профиля {name}"))?;
            clients.insert(name.clone(), Arc::new(client));
            sr_configs.insert(name.clone(), runtime);
        }
        PushNormalizer::new().with_registries(clients, sr_configs)
    };
    #[cfg(not(all(feature = "arrow", feature = "schemas")))]
    let push_normalizer = PushNormalizer::new();

    let outbox_router = OutboxRouter::new(wal.clone(), memory_outbox.clone(), Arc::clone(&store))
        .with_normalizer(push_normalizer);

    // Маршрутизатор и фоновая выгрузка Outbox -> ClickHouse (отдельный цикл на физический
    // стор: дисковый WAL и опциональный InMemoryOutbox) поднимаются до приёма трафика.
    #[cfg(feature = "clickhouse")]
    let router = Arc::new(Router::new(
        Arc::clone(&store),
        clickhouse_router_config(config),
    ));
    #[cfg(feature = "clickhouse")]
    let mut delivery_tasks = {
        let delivery = DeliveryLoop::new_with_router(
            Arc::new(wal.clone()),
            Arc::clone(&router),
            DeliveryConfig::default(),
            cancel.child_token(),
        )
        .context("создание цикла доставки дискового Outbox")?
        .with_coalesce(config.batching.clone())
        .with_telemetry(telemetry.clone());
        let mut tasks = vec![tokio::spawn(delivery.run())];
        if let Some(mem) = memory_outbox.clone() {
            let memory_delivery = DeliveryLoop::new_with_router(
                mem.clone(),
                Arc::clone(&router),
                DeliveryConfig::default(),
                cancel.child_token(),
            )
            .context("создание цикла доставки memory Outbox")?
            .with_coalesce(config.batching.clone())
            .with_storage_kind(rouse_core::StorageBackend::Memory)
            .with_telemetry(telemetry.clone());
            tasks.push(tokio::spawn(memory_delivery.run()));
            // Единый процессный переносчик RAM-DLQ -> дисковый WAL DLQ: работает и для push-only
            // memory-маршрутов (без Kafka), независимо от циклов process_records Kafka-движков.
            tasks.push(tokio::spawn(rouse_agent::run_memory_dlq_drainer(
                mem,
                wal.clone(),
                cancel.child_token(),
            )));
        }
        tasks
    };
    #[cfg(not(feature = "clickhouse"))]
    let mut delivery_tasks: Vec<tokio::task::JoinHandle<()>> = Vec::new();

    let mut kafka_tasks =
        spawn_kafka_pull_engines(config, &outbox_router, &store, &telemetry, &cancel).await?;

    let servers = IngressServers::start_with_telemetry(
        http_listener,
        config,
        Arc::clone(&store),
        outbox_router,
        Arc::new(IngressMetrics::default()),
        Some(telemetry.clone()),
        cancel.child_token(),
    )
    .await
    .context("запуск push ingress серверов")?;
    info!(
        listen = %config.listen_http,
        listen_unified = ?config.ingress.listen_unified,
        "rouse-agent запущен (HTTP/gRPC/UDP push ingress + /metrics)"
    );

    let has_kafka_tasks = !kafka_tasks.is_empty();
    let kafka_exit = wait_kafka_tasks(&mut kafka_tasks);
    let mut fatal: Option<anyhow::Error> = None;
    tokio::select! {
        res = wait_shutdown_signal() => {
            res?;
        }
        res = &mut actor_task => {
            fatal = Some(anyhow::anyhow!("актор ConfigManager завершился неожиданно: {res:?}"));
        }
        err = wait_any_delivery(&mut delivery_tasks) => {
            fatal = Some(err);
        }
        err = kafka_exit, if has_kafka_tasks => {
            fatal = Some(err);
        }
    }

    if let Some(err) = &fatal {
        warn!(error = %err, "аварийная остановка rouse-agent");
    } else {
        info!("получен сигнал остановки, начинаем graceful shutdown");
    }

    // Порядок остановки: прекращаем приём трафика -> ждём выгрузку delivery -> останавливаем
    // фоновые задачи роутера -> закрываем WAL.
    cancel.cancel();
    servers.shutdown().await;
    for task in kafka_tasks {
        if let Err(join_err) = task.await {
            warn!(error = %join_err, "задача Kafka pull-движка завершилась с ошибкой при остановке");
        }
    }
    for task in delivery_tasks {
        task.await.context("ожидание завершения цикла доставки")?;
    }
    if let Some(mem) = &memory_outbox {
        match mem.checkpoint().await {
            Ok(checkpoint) if checkpoint.pending_count > 0 => {
                warn!(
                    pending_count = checkpoint.pending_count,
                    "неотправленные кадры InMemoryOutbox потеряны при остановке (memory durability)"
                );
            }
            Ok(_) => {}
            Err(err) => warn!(error = %err, "не удалось прочитать checkpoint InMemoryOutbox"),
        }
    }
    #[cfg(feature = "clickhouse")]
    {
        router.shutdown();
    }
    wal.shutdown().await.context("drain WAL при остановке")?;
    #[cfg(feature = "p2p")]
    if let Some(node) = p2p_node {
        match node.task.await {
            Ok(Ok(())) => {}
            Ok(Err(err)) => warn!(error = %err, "P2P-узел завершился с ошибкой при остановке"),
            Err(err) => warn!(error = %err, "задача P2P-узла прервана при остановке"),
        }
    }
    if let Some(err) = fatal {
        return Err(err);
    }
    info!("rouse-agent остановлен");
    Ok(())
}

async fn wait_any_delivery(tasks: &mut Vec<tokio::task::JoinHandle<()>>) -> anyhow::Error {
    if tasks.is_empty() {
        return std::future::pending().await;
    }
    let (res, idx, _) = futures_util::future::select_all(tasks.iter_mut()).await;
    // Завершившийся JoinHandle нельзя поллить повторно при shutdown — удаляем из списка.
    tasks.remove(idx);
    anyhow::anyhow!("фоновый цикл доставки #{idx} завершился неожиданно: {res:?}")
}

#[cfg(feature = "clickhouse")]
fn clickhouse_router_config(config: &rouse_agent::AgentConfig) -> RouterConfig {
    clickhouse_router_config_from(
        config.clickhouse.transport,
        std::env::var("ROUSE_TRANSPORT").ok().as_deref(),
        std::env::var("ROUSE_CLICKHOUSE_USER").ok(),
        std::env::var("ROUSE_CLICKHOUSE_PASSWORD").ok(),
    )
}

/// Единый параметр транспорта: поле `clickhouse.transport` (`auto|grpc|meow|http`, дефолт `http`)
/// с переопределением одной env-переменной `ROUSE_TRANSPORT`.
#[cfg(feature = "clickhouse")]
fn clickhouse_router_config_from(
    config_transport: rouse_agent::EdgeTransportPreference,
    env_transport: Option<&str>,
    user: Option<String>,
    password: Option<String>,
) -> RouterConfig {
    use rouse_agent::edge::{EdgeEgressConfig, EdgeTransportPreference};
    use rouse_agent::{ClickHouseHttpConfig, ReplicaClientConfig};

    let mut ch = ClickHouseHttpConfig::new("http://127.0.0.1:8123", "default", "");
    if let Some(user) = user {
        ch.username = user;
    }
    if let Some(password) = password {
        ch.password = password;
    }

    let pref = match env_transport.map(str::trim).filter(|s| !s.is_empty()) {
        None => config_transport,
        Some(raw) => match serde_json::from_value::<EdgeTransportPreference>(
            serde_json::Value::String(raw.to_ascii_lowercase()),
        ) {
            Ok(pref) => pref,
            Err(_) => {
                warn!(
                    value = raw,
                    "неизвестный ROUSE_TRANSPORT, используется clickhouse.transport"
                );
                config_transport
            }
        },
    };

    if pref == EdgeTransportPreference::Http {
        return RouterConfig {
            replica_client: ReplicaClientConfig::DirectHttp(ch),
            ..RouterConfig::default()
        };
    }

    let mut edge_cfg = EdgeEgressConfig::new(ch.url.clone());
    edge_cfg.transport = pref;
    // `build_default_factory` подставит `replica.endpoint` и в `origin`, и в `fallback.url`,
    // сохраняя логин/пароль ClickHouse из `fallback`.
    edge_cfg.fallback = Some(ch);
    RouterConfig {
        replica_client: ReplicaClientConfig::AutoEdge(Box::new(edge_cfg)),
        ..RouterConfig::default()
    }
}

#[cfg(all(feature = "kafka", feature = "arrow", feature = "schemas"))]
async fn spawn_kafka_pull_engines(
    config: &rouse_agent::AgentConfig,
    router: &OutboxRouter,
    store: &Arc<SnapshotStore>,
    telemetry: &Telemetry,
    cancel: &CancellationToken,
) -> Result<Vec<tokio::task::JoinHandle<Result<(), rouse_agent::kafka::KafkaSourceError>>>> {
    use std::sync::Arc;

    use rouse_agent::telemetry::{KafkaMetrics, MetricsCollector};
    use rouse_agent::{
        HttpSchemaRegistry, KafkaAutoOffsetReset, KafkaAutoOffsetResetConfig, KafkaPullConfig,
        KafkaPullEngine, KafkaPullStats, KafkaRdkafkaConfig, KafkaSaslMechanism,
        KafkaSaslMechanismConfig, KafkaSchemaRegistryConfig, KafkaSchemaRegistryRuntime,
        KafkaSecurityConfig, KafkaSecurityConfigDto, RdkafkaKafkaSource, SchemaRegistry,
    };
    use rouse_core::SchemaId;

    // Единый коллектор на все engines процесса: регистрируем один раз и разделяем `KafkaPullStats`,
    // чтобы не было повторяющихся одноимённых samples в `/metrics`.
    let kafka_metrics = if config.kafka_pull.is_empty() {
        None
    } else {
        let metrics = Arc::new(KafkaMetrics::new(Arc::new(KafkaPullStats::default())));
        if config
            .kafka_pull
            .iter()
            .any(|entry| entry.schema_registry.is_some())
        {
            metrics.enable_schema_registry();
        }
        let collector: Arc<dyn MetricsCollector> = metrics.clone();
        telemetry.register_collector(collector);
        Some(metrics)
    };
    let pull_stats = kafka_metrics.as_ref().map(|metrics| metrics.pull_stats());
    let mut tasks = Vec::with_capacity(config.kafka_pull.len());
    for entry in &config.kafka_pull {
        let mut source_cfg = KafkaRdkafkaConfig::new(
            entry.bootstrap_servers.clone(),
            entry.group_id.clone(),
            entry.topics.clone(),
        );
        source_cfg.client_id = entry.client_id.clone();
        source_cfg.auto_offset_reset = match entry.auto_offset_reset {
            KafkaAutoOffsetResetConfig::Earliest => KafkaAutoOffsetReset::Earliest,
            KafkaAutoOffsetResetConfig::Latest => KafkaAutoOffsetReset::Latest,
            KafkaAutoOffsetResetConfig::None => KafkaAutoOffsetReset::None,
        };
        source_cfg.session_timeout = Duration::from_millis(entry.session_timeout_ms);
        source_cfg.max_poll_interval = Duration::from_millis(entry.max_poll_interval_ms);
        source_cfg.revocation_timeout = Duration::from_millis(entry.revocation_timeout_ms);
        source_cfg.commit_timeout = Duration::from_millis(entry.commit_timeout_ms);
        source_cfg.lag_limits.max_in_flight_records = entry.lag_limits.max_in_flight_records;
        source_cfg.lag_limits.max_in_flight_bytes = entry.lag_limits.max_in_flight_bytes;
        source_cfg.lag_limits.high_watermark_pct = entry.lag_limits.high_watermark_pct;
        source_cfg.lag_limits.low_watermark_pct = entry.lag_limits.low_watermark_pct;
        source_cfg.lag_limits.channel_capacity = entry.lag_limits.channel_capacity;
        source_cfg.batch_limits.max_records = entry.batch_limits.max_records;
        source_cfg.batch_limits.max_bytes = entry.batch_limits.max_bytes;
        source_cfg.batch_limits.max_wait = Duration::from_millis(entry.batch_limits.max_wait_ms);
        let to_mechanism = |m: KafkaSaslMechanismConfig| match m {
            KafkaSaslMechanismConfig::Plain => KafkaSaslMechanism::Plain,
            KafkaSaslMechanismConfig::ScramSha256 => KafkaSaslMechanism::ScramSha256,
            KafkaSaslMechanismConfig::ScramSha512 => KafkaSaslMechanism::ScramSha512,
        };
        source_cfg.security = match &entry.security {
            KafkaSecurityConfigDto::Plaintext => KafkaSecurityConfig::Plaintext,
            KafkaSecurityConfigDto::SaslPlaintext {
                mechanism,
                username,
                password,
            } => KafkaSecurityConfig::SaslPlaintext {
                mechanism: to_mechanism(*mechanism),
                username: username.clone(),
                password: password.clone(),
            },
            KafkaSecurityConfigDto::SaslSsl {
                mechanism,
                username,
                password,
                ca_pem,
            } => KafkaSecurityConfig::SaslSsl {
                mechanism: to_mechanism(*mechanism),
                username: username.clone(),
                password: password.clone(),
                ca_pem: ca_pem.clone(),
            },
            KafkaSecurityConfigDto::Ssl { ca_pem } => KafkaSecurityConfig::Ssl {
                ca_pem: ca_pem.clone(),
            },
        };

        let source_result = match &kafka_metrics {
            Some(metrics) => RdkafkaKafkaSource::with_metrics(
                source_cfg,
                cancel.child_token(),
                Arc::clone(metrics),
            ),
            None => RdkafkaKafkaSource::with_cancellation(source_cfg, cancel.child_token()),
        };
        let source = Arc::new(
            source_result
                .with_context(|| format!("создание Kafka consumer для потока {}", entry.stream))?,
        );
        let mut pull_cfg = KafkaPullConfig::new(
            entry.stream.clone(),
            entry.group_id.clone(),
            SchemaId(entry.schema_id),
        );
        pull_cfg.explicit_shard = entry.explicit_shard;
        pull_cfg.durability = entry.durability;
        pull_cfg.retry_backoff = Duration::from_millis(entry.retry_backoff_ms);
        pull_cfg.record_format = entry.record_format;
        pull_cfg.record_columns = entry.record_columns.clone();

        // Реестр декодеров строится из активного снапшота (JSON/Avro) и атомарно
        // обновляется при hot reload схем без перезапуска consumer group.
        let sr_config: Option<KafkaSchemaRegistryConfig> = entry
            .schema_registry
            .as_ref()
            .map(|dto| dto.to_runtime())
            .transpose()
            .map_err(anyhow::Error::msg)
            .with_context(|| format!("конфигурация Schema Registry для потока {}", entry.stream))?;
        let sr_stats = kafka_metrics
            .as_ref()
            .and_then(|metrics| metrics.schema_registry_stats());
        let sr_runtime = match sr_config {
            Some(cfg) => {
                let registry = Arc::new(
                    HttpSchemaRegistry::new(cfg.clone(), sr_stats.clone())
                        .map_err(anyhow::Error::msg)
                        .with_context(|| {
                            format!("клиент Schema Registry для потока {}", entry.stream)
                        })?,
                ) as Arc<dyn SchemaRegistry>;
                Some(KafkaSchemaRegistryRuntime {
                    registry,
                    config: cfg,
                    stats: sr_stats,
                })
            }
            None => None,
        };
        let engine = KafkaPullEngine::from_snapshot_with_registry(
            Arc::clone(&source),
            router.clone(),
            Arc::clone(store),
            config.ingress.clone(),
            pull_cfg,
            sr_runtime,
            cancel.child_token(),
        )
        .with_context(|| format!("сборка KafkaPullEngine для потока {}", entry.stream))?;
        let engine = match &pull_stats {
            Some(stats) => engine.with_shared_stats(Arc::clone(stats)),
            None => engine,
        };
        let stream = entry.stream.clone();
        tasks.push(tokio::spawn(async move {
            let result = engine.run().await;
            source.shutdown().await;
            if let Err(ref err) = result {
                warn!(%stream, error = %err, "Kafka pull-движок завершился с ошибкой");
            }
            result
        }));
    }
    Ok(tasks)
}

#[cfg(not(all(feature = "kafka", feature = "arrow", feature = "schemas")))]
async fn spawn_kafka_pull_engines(
    _config: &rouse_agent::AgentConfig,
    _router: &OutboxRouter,
    _store: &Arc<SnapshotStore>,
    _telemetry: &Telemetry,
    _cancel: &CancellationToken,
) -> Result<Vec<tokio::task::JoinHandle<()>>> {
    Ok(Vec::new())
}

#[cfg(all(feature = "kafka", feature = "arrow", feature = "schemas"))]
async fn wait_kafka_tasks(
    tasks: &mut Vec<tokio::task::JoinHandle<Result<(), rouse_agent::kafka::KafkaSourceError>>>,
) -> anyhow::Error {
    if tasks.is_empty() {
        return std::future::pending().await;
    }
    let (res, idx, _) = futures_util::future::select_all(tasks.iter_mut()).await;
    // Завершившуюся задачу удаляем из списка, чтобы не поллить её JoinHandle повторно.
    tasks.remove(idx);
    match res {
        Ok(Ok(())) => anyhow::anyhow!("Kafka pull-движок #{idx} завершился неожиданно"),
        Ok(Err(err)) => anyhow::anyhow!("Kafka pull-движок #{idx} завершился с ошибкой: {err}"),
        Err(join_err) => anyhow::anyhow!("задача Kafka pull-движка #{idx} упала: {join_err}"),
    }
}

#[cfg(not(all(feature = "kafka", feature = "arrow", feature = "schemas")))]
async fn wait_kafka_tasks(tasks: &mut Vec<tokio::task::JoinHandle<()>>) -> anyhow::Error {
    if tasks.is_empty() {
        return std::future::pending().await;
    }
    let (res, idx, _) = futures_util::future::select_all(tasks.iter_mut()).await;
    tasks.remove(idx);
    match res {
        Ok(()) => anyhow::anyhow!("Kafka pull-движок #{idx} завершился неожиданно"),
        Err(join_err) => anyhow::anyhow!("задача Kafka pull-движка #{idx} упала: {join_err}"),
    }
}

/// Ожидает `Ctrl+C` (SIGINT) или, на Unix, `SIGTERM` (штатная остановка systemd/k8s).
async fn wait_shutdown_signal() -> Result<()> {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        let mut term = signal(SignalKind::terminate()).context("обработчик SIGTERM")?;
        tokio::select! {
            res = tokio::signal::ctrl_c() => res.context("ожидание Ctrl+C"),
            _ = term.recv() => Ok(()),
        }
    }
    #[cfg(not(unix))]
    {
        tokio::signal::ctrl_c().await.context("ожидание Ctrl+C")
    }
}

fn spawn_local_reload(
    handle: &ConfigManagerHandle,
    mut watch: rouse_agent::ConfigWatch,
    telemetry: &Telemetry,
) {
    let handle = handle.clone();
    let telemetry = telemetry.clone();
    tokio::spawn(async move {
        while let Some(item) = watch.next().await {
            match item {
                Ok(snapshot) => match handle.apply_local(snapshot).await {
                    Ok(active) => {
                        info!(generation = %active.generation, "применён новый локальный снапшот");
                    }
                    Err(err) => {
                        warn!(error = %err, "локальный reload отклонён");
                    }
                },
                Err(err) => warn!(error = %err, "ошибка чтения локального конфига"),
            }
        }
        telemetry.set_config_active_generation(handle.load().generation.0);
    });
}

fn spawn_wal_metrics(wal: &WalOutbox, telemetry: &Telemetry, cancel: CancellationToken) {
    let wal = wal.clone();
    let telemetry = telemetry.clone();
    tokio::spawn(async move {
        let mut ticker = tokio::time::interval(Duration::from_secs(1));
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tokio::select! {
                _ = cancel.cancelled() => break,
                _ = ticker.tick() => {
                    if let Ok(checkpoint) = wal.checkpoint().await {
                        telemetry.update_wal_checkpoint(&checkpoint, now_unix_ms());
                    }
                }
            }
        }
    });
}

#[cfg(feature = "p2p")]
type P2pFetchOption = Option<(rouse_p2p::P2pHandle, Duration)>;
#[cfg(not(feature = "p2p"))]
type P2pFetchOption = ();

async fn attach_remote_control<P: rouse_agent::control::RuntimePreparer + 'static>(
    manager: ConfigManager<P>,
    control: &ControlConfig,
    p2p: P2pFetchOption,
    telemetry: &Telemetry,
) -> Result<ConfigManager<P>> {
    #[cfg(not(feature = "p2p"))]
    let _ = telemetry;
    if control.is_nats() {
        return attach_nats_control(manager, control, p2p, telemetry).await;
    }
    #[cfg(feature = "control-http")]
    {
        let transport = rouse_agent::control::HttpTransportConfig {
            base_url: control.url.clone(),
            agent_id: control.agent_id.clone(),
            bearer_token: control.token.clone(),
            request_timeout: Duration::from_millis(control.fetch_timeout_ms),
            poll_interval: Duration::from_millis(control.poll_interval_ms),
        };
        let fetcher = rouse_agent::control::HttpBundleFetcher::new(transport.clone())?;
        let reporter = rouse_agent::control::HttpControlReporter::new(transport)?;
        #[cfg(feature = "p2p")]
        if let Some((handle, timeout)) = p2p {
            let offload = rouse_agent::p2p::P2pBundleFetcher::new(fetcher, handle, timeout)?
                .with_telemetry(telemetry.clone());
            return Ok(manager.with_fetcher(offload).with_reporter(reporter));
        }
        Ok(manager.with_fetcher(fetcher).with_reporter(reporter))
    }
    #[cfg(not(feature = "control-http"))]
    {
        let _ = (manager, control, p2p);
        Err(ConfigError::ControlFeatureDisabled.into())
    }
}

#[cfg(feature = "control-nats")]
fn nats_transport_config(control: &ControlConfig) -> rouse_agent::NatsControlConfig {
    rouse_agent::NatsControlConfig {
        servers: control.url.clone(),
        kv_bucket: control.kv_bucket.clone(),
        object_bucket: control.object_bucket.clone(),
        token: control.token.clone(),
    }
}

#[cfg(feature = "control-nats")]
async fn attach_nats_control<P: rouse_agent::control::RuntimePreparer + 'static>(
    manager: ConfigManager<P>,
    control: &ControlConfig,
    p2p: P2pFetchOption,
    telemetry: &Telemetry,
) -> Result<ConfigManager<P>> {
    let plane = Arc::new(
        rouse_agent::control::NatsControlPlane::connect(
            &nats_transport_config(control),
            &control.cohort,
        )
        .await?
        .with_agent_id(&control.agent_id),
    );
    #[cfg(not(feature = "p2p"))]
    let _ = (p2p, telemetry);
    #[cfg(feature = "p2p")]
    if let Some((handle, timeout)) = p2p {
        let offload = rouse_agent::p2p::P2pBundleFetcher::new(Arc::clone(&plane), handle, timeout)?
            .with_telemetry(telemetry.clone());
        return Ok(manager.with_fetcher(offload).with_reporter(plane));
    }
    Ok(manager
        .with_fetcher(Arc::clone(&plane))
        .with_reporter(plane))
}

#[cfg(not(feature = "control-nats"))]
async fn attach_nats_control<P: rouse_agent::control::RuntimePreparer + 'static>(
    _manager: ConfigManager<P>,
    _control: &ControlConfig,
    _p2p: P2pFetchOption,
    _telemetry: &Telemetry,
) -> Result<ConfigManager<P>> {
    Err(ConfigError::ControlNatsFeatureDisabled.into())
}

fn spawn_remote_control(
    handle: &ConfigManagerHandle,
    control: &ControlConfig,
    cancel: CancellationToken,
) -> Result<()> {
    if control.is_nats() {
        return spawn_nats_control(handle, control, cancel);
    }
    #[cfg(feature = "control-http")]
    {
        spawn_http_control(handle, control, cancel)
    }
    #[cfg(not(feature = "control-http"))]
    {
        let _ = (handle, control, cancel);
        Err(ConfigError::ControlFeatureDisabled.into())
    }
}

#[cfg(feature = "control-http")]
fn spawn_http_control(
    handle: &ConfigManagerHandle,
    control: &ControlConfig,
    cancel: CancellationToken,
) -> Result<()> {
    let transport = rouse_agent::control::HttpTransportConfig {
        base_url: control.url.clone(),
        agent_id: control.agent_id.clone(),
        bearer_token: control.token.clone(),
        request_timeout: Duration::from_millis(control.fetch_timeout_ms),
        poll_interval: Duration::from_millis(control.poll_interval_ms),
    };
    let source =
        rouse_agent::control::HttpManifestSource::new(transport.clone(), control.cohort.clone())?;
    let reporter = rouse_agent::control::HttpControlReporter::new(transport)?;
    let handle = handle.clone();
    let watch_handle = handle.clone();
    let source = source.with_active_provider(move || {
        let snapshot = watch_handle.load();
        (snapshot.bundle_hash != BundleHash::ZERO)
            .then_some((snapshot.generation, snapshot.bundle_hash))
    });
    let cohort = control.cohort.clone();
    let agent_id = control.agent_id.clone();
    tokio::spawn(async move {
        // Регистрируем агента и его активный known-good hash до первого rollout
        // (best-effort: offline-старт не блокируется).
        let active = {
            let snapshot = handle.load();
            (snapshot.bundle_hash != BundleHash::ZERO)
                .then_some((snapshot.generation, snapshot.bundle_hash))
        };
        match reporter
            .heartbeat_with_active(&agent_id, &cohort, active)
            .await
        {
            Ok(()) => {
                info!(agent_id = %agent_id, cohort = %cohort, "heartbeat в Control plane отправлен")
            }
            Err(err) => {
                warn!(error = %err, "не удалось отправить начальный heartbeat в Control plane")
            }
        }
        match source.watch(cancel.child_token()).await {
            Ok(stream) => consume_manifests(handle, stream, cohort).await,
            Err(err) => warn!(error = %err, "не удалось открыть watch манифестов Control plane"),
        }
    });
    Ok(())
}

#[cfg(feature = "control-nats")]
fn spawn_nats_control(
    handle: &ConfigManagerHandle,
    control: &ControlConfig,
    cancel: CancellationToken,
) -> Result<()> {
    let nats_config = nats_transport_config(control);
    let agent_id = control.agent_id.clone();
    let cohort = control.cohort.clone();
    let handle = handle.clone();
    let watch_handle = handle.clone();
    tokio::spawn(async move {
        let source =
            match rouse_agent::control::NatsControlPlane::connect(&nats_config, &cohort).await {
                Ok(plane) => plane
                    .with_agent_id(&agent_id)
                    .with_active_provider(move || {
                        let snapshot = watch_handle.load();
                        (snapshot.bundle_hash != BundleHash::ZERO)
                            .then_some((snapshot.generation, snapshot.bundle_hash))
                    }),
                Err(err) => {
                    warn!(error = %err, "не удалось подключиться к NATS Control plane");
                    return;
                }
            };
        if let Err(err) = source.send_heartbeat().await {
            warn!(error = %err, "не удалось отправить начальный NATS heartbeat в Control plane");
        }
        match source.watch(cancel.child_token()).await {
            Ok(stream) => consume_manifests(handle, stream, cohort).await,
            Err(err) => {
                warn!(error = %err, "не удалось открыть NATS watch манифестов Control plane")
            }
        }
    });
    Ok(())
}

#[cfg(not(feature = "control-nats"))]
fn spawn_nats_control(
    _handle: &ConfigManagerHandle,
    _control: &ControlConfig,
    _cancel: CancellationToken,
) -> Result<()> {
    Err(ConfigError::ControlNatsFeatureDisabled.into())
}

#[cfg(any(feature = "control-http", feature = "control-nats"))]
async fn consume_manifests(handle: ConfigManagerHandle, mut stream: ManifestWatch, cohort: String) {
    while let Some(item) = stream.next().await {
        match item {
            Ok(desired) => {
                if !desired
                    .manifest
                    .target_cohorts
                    .iter()
                    .any(|target| target == &cohort)
                {
                    continue;
                }
                match handle.apply(desired).await {
                    Ok(report) => {
                        info!(
                            state = ?report.state,
                            generation = %report.generation,
                            "обработан манифест Control plane"
                        );
                    }
                    Err(err) => warn!(error = %err, "ошибка активации манифеста Control plane"),
                }
            }
            Err(err) => warn!(error = %err, "временная ошибка watch Control plane"),
        }
    }
}

fn now_unix_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
}

#[cfg(test)]
mod tests {
    #[cfg(any(
        feature = "clickhouse",
        all(feature = "kafka", feature = "arrow", feature = "schemas")
    ))]
    use super::*;
    #[cfg(feature = "clickhouse")]
    use rouse_store::Outbox;

    #[cfg(feature = "clickhouse")]
    #[test]
    fn clickhouse_router_config_selects_transport_by_single_param() {
        use rouse_agent::{EdgeTransportPreference, ReplicaClientConfig};

        let default_cfg = clickhouse_router_config_from(
            EdgeTransportPreference::Http,
            None,
            Some("u".into()),
            Some("p".into()),
        );
        let ReplicaClientConfig::DirectHttp(default_ch) = default_cfg.replica_client else {
            panic!("дефолт конфига http должен выбирать безопасный DirectHttp");
        };
        assert_eq!(default_ch.username, "u");
        assert_eq!(default_ch.password, "p");

        for (value, expected) in [
            ("auto", EdgeTransportPreference::Auto),
            ("grpc", EdgeTransportPreference::Grpc),
            ("meow", EdgeTransportPreference::Meow),
        ] {
            // Из конфига без env override.
            let from_cfg = clickhouse_router_config_from(expected, None, None, None);
            let ReplicaClientConfig::AutoEdge(edge) = from_cfg.replica_client else {
                panic!("для {value} из конфига ожидался AutoEdge");
            };
            assert_eq!(edge.transport, expected);
            // Через env override поверх конфига http.
            let from_env = clickhouse_router_config_from(
                EdgeTransportPreference::Http,
                Some(value),
                None,
                None,
            );
            let ReplicaClientConfig::AutoEdge(edge) = from_env.replica_client else {
                panic!("для env {value} ожидался AutoEdge");
            };
            assert_eq!(edge.transport, expected);
        }

        // Env override на http из конфигурационного режима grpc и обратно.
        let direct =
            clickhouse_router_config_from(EdgeTransportPreference::Grpc, Some("http"), None, None);
        assert!(matches!(
            direct.replica_client,
            ReplicaClientConfig::DirectHttp(_)
        ));
        // Неизвестное значение env не ломает конфиг: остаётся значение конфига.
        let fallback_to_cfg = clickhouse_router_config_from(
            EdgeTransportPreference::Meow,
            Some("unknown"),
            None,
            None,
        );
        let ReplicaClientConfig::AutoEdge(edge) = fallback_to_cfg.replica_client else {
            panic!("неизвестный env при meow в конфиге сохраняет meow");
        };
        assert_eq!(edge.transport, EdgeTransportPreference::Meow);
    }

    #[cfg(feature = "clickhouse")]
    #[tokio::test]
    async fn panicking_delivery_task_is_not_joined_twice_and_wal_shuts_down() {
        let dir = tempfile::tempdir().unwrap();
        let wal = WalOutbox::open(WalConfig::new(dir.path(), 64 << 20))
            .await
            .unwrap();
        let cancel = CancellationToken::new();
        let router = Router::new(Arc::new(SnapshotStore::default()), RouterConfig::default());

        let mut delivery_task = Some(tokio::spawn(async {
            panic!("симулированная паника цикла доставки");
        }));
        // Пусть задача успеет завершиться до входа в `select!`.
        tokio::time::sleep(Duration::from_millis(20)).await;

        let mut fatal: Option<anyhow::Error> = None;
        let delivery_exit = async {
            match delivery_task.as_mut() {
                Some(task) => {
                    let res = task.await;
                    delivery_task = None;
                    anyhow::anyhow!("фоновый цикл доставки завершился неожиданно: {res:?}")
                }
                None => std::future::pending::<anyhow::Error>().await,
            }
        };
        tokio::select! {
            res = wait_shutdown_signal() => res.unwrap(),
            err = delivery_exit => fatal = Some(err),
        }
        let err = fatal.expect("паника delivery обязана прервать работу");
        assert!(format!("{err:#}").contains("неожиданно"), "{err:#}");

        cancel.cancel();
        assert!(delivery_task.is_none());
        router.shutdown();
        // Если бы `JoinHandle` остался в `Some`, повторный `await` здесь паникнул бы
        // с `JoinHandle polled after completion` до вызова `wal.shutdown()`.
        wal.shutdown()
            .await
            .expect("WAL должен корректно закрыться");
        assert!(matches!(
            wal.read(
                rouse_store::OutboxCursor::default(),
                rouse_store::ReadLimits::default()
            )
            .await,
            Err(rouse_store::OutboxError::Stopped)
        ));
        drop(wal);
        WalOutbox::open(WalConfig::new(dir.path(), 64 << 20))
            .await
            .expect("после shutdown файлы WAL должны быть освобождены для повторного открытия");
    }

    #[cfg(all(feature = "kafka", feature = "arrow", feature = "schemas"))]
    #[tokio::test]
    async fn completed_kafka_task_is_removed_before_shutdown_join_and_wal_shuts_down() {
        let dir = tempfile::tempdir().unwrap();
        let wal = WalOutbox::open(WalConfig::new(dir.path(), 64 << 20))
            .await
            .unwrap();
        let cancel = CancellationToken::new();

        let child = cancel.child_token();
        let mut kafka_tasks = vec![
            tokio::spawn(async { Ok::<(), rouse_agent::kafka::KafkaSourceError>(()) }),
            tokio::spawn(async move {
                child.cancelled().await;
                Ok(())
            }),
        ];
        tokio::time::sleep(Duration::from_millis(20)).await;

        let mut fatal: Option<anyhow::Error> = None;
        let has_kafka_tasks = !kafka_tasks.is_empty();
        let kafka_exit = wait_kafka_tasks(&mut kafka_tasks);
        tokio::select! {
            res = wait_shutdown_signal() => res.unwrap(),
            err = kafka_exit, if has_kafka_tasks => fatal = Some(err),
        }
        assert!(fatal.is_some());
        assert_eq!(
            kafka_tasks.len(),
            1,
            "завершившаяся Kafka-задача удалена из повторного join"
        );

        cancel.cancel();
        for task in kafka_tasks {
            let _ = task.await;
        }
        wal.shutdown()
            .await
            .expect("WAL должен корректно закрыться");
        assert!(matches!(
            wal.read(
                rouse_store::OutboxCursor::default(),
                rouse_store::ReadLimits::default()
            )
            .await,
            Err(rouse_store::OutboxError::Stopped)
        ));
        drop(wal);
        WalOutbox::open(WalConfig::new(dir.path(), 64 << 20))
            .await
            .expect("после shutdown файлы WAL должны быть освобождены для повторного открытия");
    }
}
