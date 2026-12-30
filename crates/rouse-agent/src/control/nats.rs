//! NATS JetStream KV + Object Store транспорт Control plane за фичей `control-nats`.
//!
//! Публичные типы не раскрывают `async_nats`: наружу экспортируется только конфигурация
//! и `NatsControlPlane`, реализующий [`BundleFetcher`], [`ManifestSource`] и [`ControlReporter`].

use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use futures_util::StreamExt;
use serde::{Deserialize, Serialize};
use tokio::io::AsyncReadExt;
use tokio_stream::wrappers::ReceiverStream;
use tokio_util::sync::CancellationToken;

use rouse_core::{
    ApplyReport, ApplyState, BundleHash, DesiredManifest, Generation, MAX_CANONICAL_BUNDLE_BYTES,
};

use crate::config::{BundleFetcher, ConfigError, verify_bundle_bytes};

use super::actor::{ControlReporter, ManifestSource, ManifestWatch};

const WATCH_CHANNEL_CAPACITY: usize = 16;
const DESIRED_KEY_PREFIX: &str = "cohorts";
const REPORT_SUBJECT_PREFIX: &str = "rouse.reports";
const REPORT_KEY_V2_MARKER: &str = "v2";

type ActiveProvider = Arc<dyn Fn() -> Option<(Generation, BundleHash)> + Send + Sync>;

fn cohort_desired_key(cohort: &str) -> String {
    format!("{DESIRED_KEY_PREFIX}.{cohort}.desired")
}

fn personal_desired_key(cohort: &str, agent_id: &str) -> String {
    format!("{DESIRED_KEY_PREFIX}.{cohort}.agents.{agent_id}.desired")
}

/// Однозначный generation-scoped ключ отчёта без `cohort` в имени (cohort есть в теле отчёта).
fn report_key(report: &ApplyReport) -> String {
    format!(
        "{REPORT_SUBJECT_PREFIX}.{REPORT_KEY_V2_MARKER}.{}.{}",
        report.generation.0, report.agent_id
    )
}

fn is_valid_kv_token(value: &str) -> bool {
    !value.is_empty()
        && !value.chars().any(|c| {
            c.is_whitespace() || matches!(c, '.' | '*' | '>' | '\0' | '/' | '\\' | ':' | '=')
        })
}

/// Выбирает персональный ключ агента с fallback на общий ключ cohort до первого персонального.
struct DesiredKeyFilter {
    cohort_key: String,
    personal_key: Option<String>,
}

impl DesiredKeyFilter {
    fn new(cohort: &str, agent_id: &str) -> Result<Self, ConfigError> {
        if !is_valid_kv_token(cohort) {
            return Err(ConfigError::ControlTransport(format!(
                "некорректный cohort для NATS KV: {cohort:?}"
            )));
        }
        let personal_key = if agent_id.is_empty() {
            None
        } else if is_valid_kv_token(agent_id) {
            Some(personal_desired_key(cohort, agent_id))
        } else {
            return Err(ConfigError::ControlTransport(format!(
                "некорректный agent_id для NATS KV: {agent_id:?}"
            )));
        };
        Ok(Self {
            cohort_key: cohort_desired_key(cohort),
            personal_key,
        })
    }

    fn watch_filter(&self) -> &str {
        self.personal_key.as_deref().unwrap_or(&self.cohort_key)
    }

    /// При заданном `agent_id` принимается только персональный ключ агента; общий ключ cohort
    /// (с чужим `expected_active_hash` в разнородном cohort) игнорируется, включая replay при старте.
    fn accept(&self, key: &str) -> bool {
        match &self.personal_key {
            Some(personal) => key == personal,
            None => key == self.cohort_key,
        }
    }
}

/// Строит отчёт регистрации агента в Control plane. При пустом локальном состоянии
/// отправляется нулевое поколение и хеш `ZERO`, чтобы Control создал персональный desired.
fn build_heartbeat_report(
    agent_id: &str,
    cohort: &str,
    active: Option<(Generation, BundleHash)>,
    observed_at_unix_ms: u64,
) -> ApplyReport {
    let (generation, hash) = active.unwrap_or((Generation(0), BundleHash::ZERO));
    ApplyReport {
        agent_id: agent_id.to_owned(),
        cohort: cohort.to_owned(),
        generation,
        bundle_hash: hash,
        state: ApplyState::Activated,
        active_generation: generation,
        active_hash: hash,
        detail: None,
        observed_at_unix_ms,
    }
}

/// Параметры подключения NATS JetStream (не содержат типов `async_nats`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NatsControlConfig {
    /// Адреса серверов NATS через запятую (например, `nats://127.0.0.1:4222`).
    pub servers: String,
    /// KV-бакет с желаемыми манифестами (`cohorts.<cohort>.desired`) и курсорами отчётов.
    pub kv_bucket: String,
    /// Object Store бакет с canonical бандлами (`bundle-<hex>`).
    pub object_bucket: String,
    /// Необязательный токен аутентификации NATS.
    #[serde(default)]
    pub token: Option<String>,
}

/// Подключённый NATS Control plane: fetcher бандлов, watch манифестов и reporter отчётов.
pub struct NatsControlPlane {
    kv: async_nats::jetstream::kv::Store,
    objects: async_nats::jetstream::object_store::ObjectStore,
    cohort: String,
    agent_id: String,
    active_provider: Option<ActiveProvider>,
}

impl std::fmt::Debug for NatsControlPlane {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("NatsControlPlane")
            .field("cohort", &self.cohort)
            .field("agent_id", &self.agent_id)
            .finish_non_exhaustive()
    }
}

impl NatsControlPlane {
    /// Подключается к NATS и открывает существующие KV и Object Store бакеты.
    pub async fn connect(
        config: &NatsControlConfig,
        cohort: impl Into<String>,
    ) -> Result<Self, ConfigError> {
        let cohort = cohort.into();
        if !is_valid_kv_token(&cohort) {
            return Err(ConfigError::ControlTransport(format!(
                "некорректный cohort для NATS KV: {cohort:?}"
            )));
        }
        if config.servers.trim().is_empty()
            || config.kv_bucket.trim().is_empty()
            || config.object_bucket.trim().is_empty()
        {
            return Err(ConfigError::ControlTransport(
                "nats.servers, kv_bucket и object_bucket не должны быть пустыми".to_owned(),
            ));
        }
        let mut options = async_nats::ConnectOptions::new();
        if let Some(token) = &config.token
            && !token.is_empty()
        {
            options = options.token(token.clone());
        }
        let client = async_nats::connect_with_options(&config.servers, options)
            .await
            .map_err(|err| ConfigError::ControlTransport(format!("NATS connect: {err}")))?;
        let jetstream = async_nats::jetstream::new(client);
        let kv = jetstream
            .get_key_value(&config.kv_bucket)
            .await
            .map_err(|err| {
                ConfigError::ControlTransport(format!("NATS KV {}: {err}", config.kv_bucket))
            })?;
        let objects = jetstream
            .get_object_store(&config.object_bucket)
            .await
            .map_err(|err| {
                ConfigError::ControlTransport(format!(
                    "NATS Object Store {}: {err}",
                    config.object_bucket
                ))
            })?;
        Ok(Self {
            kv,
            objects,
            cohort,
            agent_id: String::new(),
            active_provider: None,
        })
    }

    /// Задаёт идентификатор агента для персонального KV-ключа desired и отчётов.
    pub fn with_agent_id(mut self, agent_id: impl Into<String>) -> Self {
        self.agent_id = agent_id.into();
        self
    }

    /// Задаёт источник текущего активного поколения и хеша для heartbeat при старте watch.
    pub fn with_active_provider<F>(mut self, provider: F) -> Self
    where
        F: Fn() -> Option<(Generation, BundleHash)> + Send + Sync + 'static,
    {
        self.active_provider = Some(Arc::new(provider));
        self
    }

    /// Регистрирует текущий активный known-good снапшот в Control plane (best-effort при старте).
    pub async fn send_heartbeat(&self) -> Result<(), ConfigError> {
        if self.agent_id.is_empty() {
            return Ok(());
        }
        let active = self
            .active_provider
            .as_ref()
            .and_then(|provider| provider());
        let observed_at_unix_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_millis() as u64)
            .unwrap_or(0);
        let report =
            build_heartbeat_report(&self.agent_id, &self.cohort, active, observed_at_unix_ms);
        self.report(report).await
    }
}

impl BundleFetcher for NatsControlPlane {
    async fn fetch(&self, expected_hash: BundleHash, max_bytes: u64) -> Result<Bytes, ConfigError> {
        let limit = max_bytes.min(MAX_CANONICAL_BUNDLE_BYTES as u64);
        let name = format!("bundle-{}", expected_hash.to_hex());
        let mut object = self.objects.get(&name).await.map_err(|err| {
            ConfigError::ControlTransport(format!("Object Store get {name}: {err}"))
        })?;
        if object.info.size as u64 > limit {
            return Err(ConfigError::BundleTooLarge {
                actual: object.info.size,
                limit,
            });
        }
        let mut buf = Vec::with_capacity(object.info.size.min(64 << 10));
        (&mut object)
            .take(limit.saturating_add(1))
            .read_to_end(&mut buf)
            .await
            .map_err(|err| {
                ConfigError::ControlTransport(format!("Object Store read {name}: {err}"))
            })?;
        verify_bundle_bytes(&buf, expected_hash, limit)?;
        Ok(Bytes::from(buf))
    }
}

impl ManifestSource for NatsControlPlane {
    async fn watch(&self, cancel: CancellationToken) -> Result<ManifestWatch, ConfigError> {
        let filter = DesiredKeyFilter::new(&self.cohort, &self.agent_id)?;
        // Сначала регистрируем активный hash в Control plane, затем слушаем персональный ключ.
        if !self.agent_id.is_empty() {
            self.send_heartbeat().await?;
        }
        let watch_filter = filter.watch_filter();
        let mut watch = self
            .kv
            .watch_from_revision(watch_filter, 1)
            .await
            .map_err(|err| {
                ConfigError::ControlTransport(format!("NATS KV watch {watch_filter}: {err}"))
            })?;
        let (tx, rx) = tokio::sync::mpsc::channel(WATCH_CHANNEL_CAPACITY);
        tokio::spawn(async move {
            loop {
                let item = tokio::select! {
                    _ = cancel.cancelled() => break,
                    item = watch.next() => item,
                };
                match item {
                    Some(Ok(entry))
                        if entry.operation == async_nats::jetstream::kv::Operation::Put =>
                    {
                        if !filter.accept(&entry.key) {
                            continue;
                        }
                        let key = &entry.key;
                        match serde_json::from_slice::<DesiredManifest>(&entry.value) {
                            Ok(desired) => {
                                if tx.send(Ok(desired)).await.is_err() {
                                    break;
                                }
                            }
                            Err(err) => {
                                if tx
                                    .send(Err(ConfigError::ControlTransport(format!(
                                        "разбор DesiredManifest из KV {key}: {err}"
                                    ))))
                                    .await
                                    .is_err()
                                {
                                    break;
                                }
                            }
                        }
                    }
                    Some(Ok(_)) => {}
                    Some(Err(err)) => {
                        if tx
                            .send(Err(ConfigError::ControlTransport(format!(
                                "NATS KV watch: {err}"
                            ))))
                            .await
                            .is_err()
                        {
                            break;
                        }
                        tokio::time::sleep(Duration::from_millis(500)).await;
                    }
                    None => break,
                }
            }
        });
        Ok(Box::pin(ReceiverStream::new(rx)))
    }
}

impl ControlReporter for NatsControlPlane {
    async fn report(&self, report: ApplyReport) -> Result<(), ConfigError> {
        if !is_valid_kv_token(&report.agent_id) {
            return Err(ConfigError::ControlTransport(format!(
                "некорректный agent_id для NATS KV: {:?}",
                report.agent_id
            )));
        }
        let key = report_key(&report);
        let payload = serde_json::to_vec(&report.sanitized()).map_err(|err| {
            ConfigError::ControlTransport(format!("сериализация ApplyReport: {err}"))
        })?;
        self.kv
            .put(key, Bytes::from(payload))
            .await
            .map_err(|err| ConfigError::ControlTransport(format!("NATS KV put отчёта: {err}")))?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use rouse_core::{
        BundleManifest, Compression, PoolConfig, ReplicaConfig, RouteSnapshot, RuntimeSnapshot,
        SchemaSnapshot, ShardPolicy, StreamRoute,
    };

    use super::*;
    use crate::control::{AgentPreparer, ConfigManager, ConfigManagerOptions, DiskBundleCache};
    use crate::telemetry::Telemetry;

    fn snapshot(generation: u64) -> RuntimeSnapshot {
        let mut pools = BTreeMap::new();
        pools.insert(
            "default".to_owned(),
            PoolConfig {
                replicas: vec![ReplicaConfig {
                    endpoint: "http://127.0.0.1:8123".to_owned(),
                    weight: 1,
                }],
                compression: Compression::None,
                max_in_flight: 2,
            },
        );
        let mut streams = BTreeMap::new();
        streams.insert(
            "db.t".to_owned(),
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
            created_at_unix_ms: generation * 1000,
        };
        snap.bundle_hash = snap.compute_bundle_hash().unwrap();
        snap
    }

    fn desired_for(snap: &RuntimeSnapshot, expected_active_hash: BundleHash) -> DesiredManifest {
        DesiredManifest {
            manifest: BundleManifest {
                generation: snap.generation,
                bundle_hash: snap.bundle_hash,
                previous_known_good: None,
                target_cohorts: vec!["canary".into()],
                created_at_unix_ms: snap.created_at_unix_ms,
            },
            expected_active_hash,
        }
    }

    #[test]
    fn numeric_cohort_report_key_uses_unambiguous_v2_format() {
        let snap = snapshot(2);
        let report = build_heartbeat_report(
            "agent-1",
            "1",
            Some((snap.generation, snap.bundle_hash)),
            1_700_000_000_000,
        );
        assert_eq!(report_key(&report), "rouse.reports.v2.2.agent-1");
        assert_eq!(
            build_heartbeat_report("agent-1", "1", Some((Generation(0), BundleHash::ZERO)), 0)
                .active_hash,
            BundleHash::ZERO
        );
        let empty = build_heartbeat_report("agent-1", "1", None, 0);
        assert_eq!(empty.generation, Generation(0));
        assert_eq!(empty.active_hash, BundleHash::ZERO);
        assert_eq!(report_key(&empty), "rouse.reports.v2.0.agent-1");
    }

    #[test]
    fn desired_filter_ignores_cohort_fallback_when_agent_id_is_set() {
        let agent_a = DesiredKeyFilter::new("canary", "agent-a").unwrap();
        let agent_b = DesiredKeyFilter::new("canary", "agent-b").unwrap();
        let cohort_key = cohort_desired_key("canary");
        let personal_a = personal_desired_key("canary", "agent-a");
        let personal_b = personal_desired_key("canary", "agent-b");

        assert_eq!(agent_a.watch_filter(), personal_a);
        assert_eq!(agent_b.watch_filter(), personal_b);
        // Replay общего ключа раньше появления персонального не принимается.
        assert!(!agent_a.accept(&cohort_key));
        assert!(!agent_b.accept(&cohort_key));
        assert!(!agent_a.accept(&personal_b));
        assert!(!agent_b.accept(&personal_a));
        assert!(agent_a.accept(&personal_a));
        assert!(agent_b.accept(&personal_b));

        // Клиент без agent_id читает только общий ключ cohort.
        let anonymous = DesiredKeyFilter::new("canary", "").unwrap();
        assert_eq!(anonymous.watch_filter(), cohort_key);
        assert!(anonymous.accept(&cohort_key));
        assert!(!anonymous.accept(&personal_a));

        assert!(DesiredKeyFilter::new("canary", "bad.agent").is_err());
        assert!(DesiredKeyFilter::new("bad.cohort", "agent-a").is_err());
    }

    #[tokio::test]
    async fn heterogeneous_cohort_agents_accept_personal_rollback() {
        let v1 = snapshot(1);
        let v2 = snapshot(2);
        let v3 = snapshot(3);
        let filter_a = DesiredKeyFilter::new("canary", "agent-a").unwrap();
        let filter_b = DesiredKeyFilter::new("canary", "agent-b").unwrap();
        let cohort_key = cohort_desired_key("canary");
        let personal_a = personal_desired_key("canary", "agent-a");
        let personal_b = personal_desired_key("canary", "agent-b");

        let dir_a = tempfile::tempdir().unwrap();
        let dir_b = tempfile::tempdir().unwrap();
        let cache_a = DiskBundleCache::open(dir_a.path()).unwrap();
        let cache_b = DiskBundleCache::open(dir_b.path()).unwrap();
        cache_a
            .put(v3.bundle_hash, &v3.canonical_bytes().unwrap())
            .unwrap();
        cache_b
            .put(v3.bundle_hash, &v3.canonical_bytes().unwrap())
            .unwrap();
        let telemetry_a = Telemetry::new();
        let store_a = Arc::new(rouse_core::SnapshotStore::default());
        let store_b = Arc::new(rouse_core::SnapshotStore::default());
        let mut mgr_a = ConfigManager::new(
            Arc::clone(&store_a),
            cache_a,
            AgentPreparer,
            telemetry_a.clone(),
            ConfigManagerOptions {
                agent_id: "agent-a".into(),
                cohort: "canary".into(),
                ..ConfigManagerOptions::default()
            },
        );
        let mut mgr_b = ConfigManager::new(
            Arc::clone(&store_b),
            cache_b,
            AgentPreparer,
            Telemetry::new(),
            ConfigManagerOptions {
                agent_id: "agent-b".into(),
                cohort: "canary".into(),
                ..ConfigManagerOptions::default()
            },
        );
        mgr_a.apply_bootstrap(v1.clone()).await.unwrap();
        mgr_a.apply_bootstrap(v2.clone()).await.unwrap();
        mgr_b.apply_bootstrap(v1.clone()).await.unwrap();

        let cancel = CancellationToken::new();
        let (handle_a, task_a) = mgr_a.spawn(cancel.child_token());
        let (handle_b, task_b) = mgr_b.spawn(cancel.child_token());

        // Replay сначала отдаёт общий ключ cohort (с fencing-хешем v1, чужим для агента на v2),
        // а затем персональный ключ. Общий ключ отфильтровывается до ConfigManager без NACK.
        let replay = [
            (cohort_key.as_str(), desired_for(&v3, v1.bundle_hash)),
            (personal_a.as_str(), desired_for(&v3, v2.bundle_hash)),
            (personal_b.as_str(), desired_for(&v3, v1.bundle_hash)),
        ];
        let mut accepted_a = 0;
        let mut accepted_b = 0;
        for (key, desired) in replay {
            if filter_a.accept(key) {
                accepted_a += 1;
                assert_eq!(
                    handle_a.apply(desired.clone()).await.unwrap().state,
                    ApplyState::Activated
                );
            }
            if filter_b.accept(key) {
                accepted_b += 1;
                assert_eq!(
                    handle_b.apply(desired).await.unwrap().state,
                    ApplyState::Activated
                );
            }
        }
        assert_eq!(accepted_a, 1);
        assert_eq!(accepted_b, 1);
        assert_eq!(telemetry_a.config_activation_errors(), 0);
        assert_eq!(handle_a.load().bundle_hash, v3.bundle_hash);
        assert_eq!(handle_b.load().bundle_hash, v3.bundle_hash);
        cancel.cancel();
        task_a.await.unwrap();
        task_b.await.unwrap();
    }
}
