//! Опциональная интеграция NATS JetStream (KV + Object Store) за фичей `control-nats`.
//!
//! Все запросы проходят через тот же [`RolloutHandle`], а зеркалирование читает зафиксированное
//! состояние актора — второго оркестратора здесь нет. Типы `async_nats` не выходят в public API.

#![cfg(feature = "control-nats")]

use std::io::Cursor;
use std::time::Duration;

use bytes::Bytes;
use futures_util::StreamExt;
use serde::{Deserialize, Serialize};
use thiserror::Error;
use tokio_util::sync::CancellationToken;

use rouse_core::{ApplyReport, BundleHash, Generation};

use crate::bundle::BundleStore;
use crate::rollout::{PublishRollout, RolloutHandle};
use crate::telemetry::{NatsErrorClass, NatsOperation, Telemetry};

/// Префикс KV-ключа желаемого состояния cohort (`cohorts.<cohort>.desired`).
pub const DESIRED_KEY_PREFIX: &str = "cohorts";
/// Префикс KV-ключей отчётов агентов (`rouse.reports.v2.<generation>.<agent_id>`).
pub const REPORTS_KEY_PREFIX: &str = "rouse.reports";
/// Версионный маркер ключа отчёта без `cohort` в имени.
pub const REPORT_KEY_V2_MARKER: &str = "v2";
/// Фильтр подписки на все отчёты агентов в KV.
pub const REPORT_WATCH_FILTER: &str = "rouse.reports.>";
/// Префикс имени объекта canonical бандла в Object Store (`bundle-<hex>`).
pub const BUNDLE_OBJECT_PREFIX: &str = "bundle-";

/// Формирует KV-ключ желаемого состояния cohort в формате клиента `rouse-agent`.
pub fn desired_key(cohort: &str) -> String {
    format!("{DESIRED_KEY_PREFIX}.{cohort}.desired")
}

/// Формирует персональный KV-ключ желаемого состояния агента в разнородном cohort.
pub fn personal_desired_key(cohort: &str, agent_id: &str) -> String {
    format!("{DESIRED_KEY_PREFIX}.{cohort}.agents.{agent_id}.desired")
}

/// Формирует имя immutable объекта бандла в Object Store в формате клиента `rouse-agent`.
pub fn bundle_object_name(hash: BundleHash) -> String {
    format!("{BUNDLE_OBJECT_PREFIX}{}", hash.to_hex())
}

/// Формирует однозначный KV-ключ отчёта агента `rouse.reports.v2.<generation>.<agent_id>`.
pub fn report_key(generation: Generation, agent_id: &str) -> String {
    format!(
        "{REPORTS_KEY_PREFIX}.{REPORT_KEY_V2_MARKER}.{}.{}",
        generation.0, agent_id
    )
}

/// Проверяет согласованность KV-ключа отчёта с телом [`ApplyReport`].
/// Основной формат — `rouse.reports.v2.<generation>.<agent_id>`.
/// Для legacy `rouse.reports.<cohort>.<agent_id>` сначала проверяется совпадение `cohort`;
/// если он не совпал, ключ интерпретируется как старый `rouse.reports.<generation>.<agent_id>`
/// (чтобы числовой `cohort` вроде `"1"` при поколении `2` не ломал приём отчёта).
fn validate_report_key(key: &str, report: &ApplyReport) -> Result<(), String> {
    let Some(rest) = key
        .strip_prefix(REPORTS_KEY_PREFIX)
        .and_then(|s| s.strip_prefix('.'))
    else {
        return Err(format!(
            "ключ {key:?} не принадлежит префиксу {REPORTS_KEY_PREFIX}"
        ));
    };
    if let Some(v2_rest) = rest
        .strip_prefix(REPORT_KEY_V2_MARKER)
        .and_then(|s| s.strip_prefix('.'))
    {
        return validate_generation_report_key(v2_rest, report);
    }
    if let Some((cohort, agent_id)) = rest.rsplit_once('.')
        && cohort == report.cohort
        && !agent_id.is_empty()
        && agent_id == report.agent_id
    {
        return Ok(());
    }
    if validate_generation_report_key(rest, report).is_ok() {
        return Ok(());
    }
    Err(format!(
        "ключ {key:?} не согласован с cohort={}, generation={} и agent_id={} отчёта",
        report.cohort, report.generation.0, report.agent_id
    ))
}

fn validate_generation_report_key(rest: &str, report: &ApplyReport) -> Result<(), String> {
    let Some((generation_str, agent_id)) = rest.split_once('.') else {
        return Err(format!("некорректный формат ключа отчёта {rest:?}"));
    };
    let generation = generation_str
        .parse::<u64>()
        .map_err(|_| format!("поколение {generation_str:?} в ключе отчёта не является числом"))?;
    if Generation(generation) != report.generation {
        return Err(format!(
            "поколение {generation} в ключе отчёта не совпадает с поколением {}",
            report.generation.0
        ));
    }
    if agent_id.is_empty() || agent_id != report.agent_id {
        return Err(format!(
            "agent_id {agent_id:?} в ключе отчёта не совпадает с {:?}",
            report.agent_id
        ));
    }
    Ok(())
}

/// Настройки NATS JetStream для Rouse Control.
#[derive(Debug, Clone)]
pub struct NatsControlConfig {
    /// Адрес NATS-сервера (`nats://127.0.0.1:4222` или `tls://...`).
    pub url: String,
    /// Имя KV-бакета для желаемых состояний cohorts.
    pub kv_bucket: String,
    /// Имя Object Store бакета для immutable canonical бандлов.
    pub object_bucket: String,
    /// Префикс subject для RPC (`{prefix}.rpc`).
    pub subject_prefix: String,
    /// Queue group для горизонтального масштабирования реплик Control.
    pub queue_group: String,
    /// Необязательный токен аутентификации NATS.
    pub token: Option<String>,
}

impl Default for NatsControlConfig {
    fn default() -> Self {
        Self {
            url: "nats://127.0.0.1:4222".to_owned(),
            kv_bucket: "rouse-control".to_owned(),
            object_bucket: "rouse-bundles".to_owned(),
            subject_prefix: "rouse.control.v1".to_owned(),
            queue_group: "rouse-control".to_owned(),
            token: None,
        }
    }
}

/// Ошибки подключения или синхронизации NATS.
#[derive(Debug, Error)]
pub enum NatsControlError {
    /// Ошибка клиента NATS.
    #[error("ошибка NATS: {0}")]
    Client(String),
    /// Ошибка JetStream KV/Object Store.
    #[error("ошибка JetStream: {0}")]
    JetStream(String),
    /// Ошибка актора rollout.
    #[error(transparent)]
    Rollout(#[from] crate::rollout::RolloutError),
}

/// Запущенный NATS-мост: RPC + зеркалирование состояния `RolloutHandle` в KV/Object Store.
#[derive(Debug)]
pub struct NatsControl;

impl NatsControl {
    /// Подключается к NATS, открывает (или создаёт) бакеты и запускает фоновые задачи до `cancel`.
    pub async fn connect(
        config: NatsControlConfig,
        handle: RolloutHandle,
        store: BundleStore,
        cancel: CancellationToken,
    ) -> Result<Self, NatsControlError> {
        let mut options = async_nats::ConnectOptions::new();
        if let Some(token) = &config.token
            && !token.is_empty()
        {
            options = options.token(token.clone());
        }
        let client = async_nats::connect_with_options(&config.url, options)
            .await
            .map_err(|err| NatsControlError::Client(err.to_string()))?;
        let jetstream = async_nats::jetstream::new(client.clone());

        let kv = match jetstream.get_key_value(&config.kv_bucket).await {
            Ok(kv) => kv,
            Err(_) => jetstream
                .create_key_value(async_nats::jetstream::kv::Config {
                    bucket: config.kv_bucket.clone(),
                    description: "Rouse Control desired cohort manifests".to_owned(),
                    history: 8,
                    ..Default::default()
                })
                .await
                .map_err(|err| NatsControlError::JetStream(err.to_string()))?,
        };
        let objects = match jetstream.get_object_store(&config.object_bucket).await {
            Ok(objects) => objects,
            Err(_) => jetstream
                .create_object_store(async_nats::jetstream::object_store::Config {
                    bucket: config.object_bucket.clone(),
                    description: Some("Rouse Control immutable canonical bundles".to_owned()),
                    ..Default::default()
                })
                .await
                .map_err(|err| NatsControlError::JetStream(err.to_string()))?,
        };

        let rpc_subject = format!("{}.rpc", config.subject_prefix);
        let mut rpc_sub = client
            .queue_subscribe(rpc_subject, config.queue_group.clone())
            .await
            .map_err(|err| NatsControlError::Client(err.to_string()))?;
        let telemetry = handle.telemetry().clone();
        let rpc_handle = handle.clone();
        let rpc_telemetry = telemetry.clone();
        let rpc_cancel = cancel.child_token();
        tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = rpc_cancel.cancelled() => break,
                    msg = rpc_sub.next() => {
                        let Some(msg) = msg else { break };
                        let reply_to = msg.reply.clone();
                        let response = handle_rpc(&rpc_handle, &msg.payload, &rpc_telemetry).await;
                        if let Some(subject) = reply_to {
                            let payload = serde_json::to_vec(&response).unwrap_or_else(|_| {
                                br#"{"error":"serialization failure"}"#.to_vec()
                            });
                            // Семантика RPC не меняется: ошибка публикации ответа игнорируется,
                            // но фиксируется в метриках.
                            let publish_result = client.publish(subject, Bytes::from(payload)).await;
                            rpc_telemetry.record_nats_operation(
                                NatsOperation::Publish,
                                publish_result.map_err(|_| NatsErrorClass::Publish),
                            );
                        }
                    }
                }
            }
        });

        // Чтение отчётов агентов из KV `rouse.reports.v2.<generation>.<agent_id>` через тот же RolloutHandle.
        // Начинаем с начала стрима: повторная доставка идемпотентна, а пропущенные за время простоя
        // отчёты восстанавливаются автоматически.
        let mut reports_watch = kv
            .watch_from_revision(REPORT_WATCH_FILTER, 1)
            .await
            .map_err(|err| NatsControlError::JetStream(format!("watch отчётов: {err}")))?;
        let report_handle = handle.clone();
        let report_telemetry = telemetry.clone();
        let report_cancel = cancel.child_token();
        tokio::spawn(async move {
            loop {
                let item = tokio::select! {
                    _ = report_cancel.cancelled() => break,
                    item = reports_watch.next() => item,
                };
                match item {
                    Some(Ok(entry))
                        if entry.operation == async_nats::jetstream::kv::Operation::Put =>
                    {
                        match serde_json::from_slice::<ApplyReport>(&entry.value) {
                            Ok(report) => {
                                if let Err(err) = validate_report_key(&entry.key, &report) {
                                    report_telemetry.record_nats_operation(
                                        NatsOperation::Report,
                                        Err(NatsErrorClass::Decode),
                                    );
                                    tracing::warn!(key = %entry.key, error = %err, "отклонён отчёт из NATS KV");
                                    continue;
                                }
                                let agent_id = report.agent_id.clone();
                                let generation = report.generation;
                                if let Err(err) = report_handle.report(report.sanitized()).await {
                                    report_telemetry.record_nats_operation(
                                        NatsOperation::Report,
                                        Err(NatsErrorClass::Rollout),
                                    );
                                    tracing::warn!(
                                        %agent_id,
                                        %generation,
                                        error = %err,
                                        "не удалось применить отчёт из NATS KV"
                                    );
                                } else {
                                    report_telemetry
                                        .record_nats_operation(NatsOperation::Report, Ok(()));
                                }
                            }
                            Err(err) => {
                                report_telemetry.record_nats_operation(
                                    NatsOperation::Report,
                                    Err(NatsErrorClass::Decode),
                                );
                                tracing::warn!(key = %entry.key, error = %err, "некорректный JSON ApplyReport в NATS KV");
                            }
                        }
                    }
                    Some(Ok(_)) => {}
                    Some(Err(err)) => {
                        report_telemetry.record_nats_operation(
                            NatsOperation::Report,
                            Err(NatsErrorClass::JetStream),
                        );
                        tracing::warn!(error = %err, "ошибка чтения отчётов из NATS KV");
                        tokio::time::sleep(Duration::from_millis(500)).await;
                    }
                    None => break,
                }
            }
        });

        let mut changes = handle.subscribe_changes();
        let mirror_handle = handle.clone();
        let mirror_telemetry = telemetry;
        let mirror_cancel = cancel.child_token();
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(Duration::from_secs(5));
            loop {
                tokio::select! {
                    _ = mirror_cancel.cancelled() => break,
                    _ = interval.tick() => {}
                    res = changes.changed() => {
                        if res.is_err() {
                            break;
                        }
                    }
                }
                match mirror_once(&kv, &objects, &mirror_handle, &store).await {
                    Ok(()) => mirror_telemetry.record_nats_operation(NatsOperation::Mirror, Ok(())),
                    Err(err) => {
                        mirror_telemetry.record_nats_operation(
                            NatsOperation::Mirror,
                            Err(classify_nats_error(&err)),
                        );
                        tracing::warn!(error = %err, "ошибка зеркалирования состояния Control в NATS");
                    }
                }
            }
        });

        Ok(Self)
    }
}

#[derive(Debug, Deserialize)]
struct RpcRequest {
    op: String,
    payload: serde_json::Value,
}

#[derive(Debug, Serialize)]
#[serde(untagged)]
enum RpcResponse {
    Ok { ok: serde_json::Value },
    Err { error: String },
}

fn classify_nats_error(err: &NatsControlError) -> NatsErrorClass {
    match err {
        NatsControlError::Client(_) => NatsErrorClass::Client,
        NatsControlError::JetStream(_) => NatsErrorClass::JetStream,
        NatsControlError::Rollout(_) => NatsErrorClass::Rollout,
    }
}

fn rpc_error(telemetry: &Telemetry, class: NatsErrorClass, error: String) -> RpcResponse {
    telemetry.record_nats_operation(NatsOperation::Rpc, Err(class));
    RpcResponse::Err { error }
}

async fn handle_rpc(handle: &RolloutHandle, payload: &[u8], telemetry: &Telemetry) -> RpcResponse {
    let req: RpcRequest = match serde_json::from_slice(payload) {
        Ok(req) => req,
        Err(err) => {
            return rpc_error(
                telemetry,
                NatsErrorClass::Decode,
                format!("некорректный RPC-запрос: {err}"),
            );
        }
    };
    let result = match req.op.as_str() {
        "publish" => {
            let pub_req: PublishRollout = match serde_json::from_value(req.payload) {
                Ok(pub_req) => pub_req,
                Err(err) => {
                    return rpc_error(
                        telemetry,
                        NatsErrorClass::Decode,
                        format!("некорректный PublishRollout: {err}"),
                    );
                }
            };
            match handle.publish(pub_req).await {
                Ok(status) => RpcResponse::Ok {
                    ok: serde_json::to_value(status).unwrap_or_default(),
                },
                Err(err) => {
                    return rpc_error(telemetry, NatsErrorClass::Rollout, err.to_string());
                }
            }
        }
        "report" => match serde_json::from_value::<ApplyReport>(req.payload) {
            Ok(report) => match handle.report(report).await {
                Ok(()) => RpcResponse::Ok {
                    ok: serde_json::json!({ "accepted": true }),
                },
                Err(err) => {
                    return rpc_error(telemetry, NatsErrorClass::Rollout, err.to_string());
                }
            },
            Err(err) => {
                return rpc_error(
                    telemetry,
                    NatsErrorClass::Decode,
                    format!("некорректный ApplyReport: {err}"),
                );
            }
        },
        "status" => match serde_json::from_value::<Generation>(req.payload) {
            Ok(generation) => match handle.status(generation).await {
                Ok(status) => RpcResponse::Ok {
                    ok: serde_json::to_value(status).unwrap_or_default(),
                },
                Err(err) => {
                    return rpc_error(telemetry, NatsErrorClass::Rollout, err.to_string());
                }
            },
            Err(err) => {
                return rpc_error(
                    telemetry,
                    NatsErrorClass::Decode,
                    format!("некорректное поколение: {err}"),
                );
            }
        },
        "desired" => match serde_json::from_value::<String>(req.payload) {
            Ok(cohort) => match handle.desired(&cohort, None).await {
                Ok(Some(desired)) => RpcResponse::Ok {
                    ok: serde_json::to_value(desired).unwrap_or_default(),
                },
                Ok(None) => {
                    return rpc_error(
                        telemetry,
                        NatsErrorClass::Rollout,
                        format!("cohort {cohort:?} не найден"),
                    );
                }
                Err(err) => {
                    return rpc_error(telemetry, NatsErrorClass::Rollout, err.to_string());
                }
            },
            Err(err) => {
                return rpc_error(
                    telemetry,
                    NatsErrorClass::Decode,
                    format!("некорректный cohort: {err}"),
                );
            }
        },
        other => {
            return rpc_error(
                telemetry,
                NatsErrorClass::Decode,
                format!("неизвестная операция {other:?}"),
            );
        }
    };
    telemetry.record_nats_operation(NatsOperation::Rpc, Ok(()));
    result
}

async fn mirror_once(
    kv: &async_nats::jetstream::kv::Store,
    objects: &async_nats::jetstream::object_store::ObjectStore,
    handle: &RolloutHandle,
    store: &BundleStore,
) -> Result<(), NatsControlError> {
    let cohorts = handle.desired_snapshot().await?;
    for snapshot in cohorts {
        let desired = snapshot.desired;
        put_bundle_if_missing(objects, store, desired.manifest.bundle_hash).await?;
        if let Some(prev) = desired.manifest.previous_known_good {
            put_bundle_if_missing(objects, store, prev).await?;
        }
        put_kv_cas(kv, &desired_key(&snapshot.cohort), &desired).await?;
        for (agent_id, personal) in snapshot.agents {
            put_kv_cas(
                kv,
                &personal_desired_key(&snapshot.cohort, &agent_id),
                &personal,
            )
            .await?;
        }
    }
    Ok(())
}

async fn put_kv_cas<T: Serialize>(
    kv: &async_nats::jetstream::kv::Store,
    key: &str,
    value: &T,
) -> Result<(), NatsControlError> {
    let bytes = Bytes::from(
        serde_json::to_vec(value)
            .map_err(|err| NatsControlError::JetStream(format!("сериализация KV: {err}")))?,
    );
    // До двух попыток при гонке ревизий с другой репликой Control.
    for _ in 0..2 {
        let existing = kv
            .entry(key.to_owned())
            .await
            .map_err(|err| NatsControlError::JetStream(err.to_string()))?;
        if existing.as_ref().is_some_and(|entry| entry.value == bytes) {
            return Ok(());
        }
        let update: Result<u64, NatsControlError> = match &existing {
            Some(entry) => kv
                .update(key, bytes.clone(), entry.revision)
                .await
                .map_err(|err| NatsControlError::JetStream(err.to_string())),
            None => kv
                .create(key, bytes.clone())
                .await
                .map_err(|err| NatsControlError::JetStream(err.to_string())),
        };
        if update.is_ok() {
            return Ok(());
        }
    }
    Err(NatsControlError::JetStream(format!(
        "конфликт ревизий KV при записи {key}"
    )))
}

async fn put_bundle_if_missing(
    objects: &async_nats::jetstream::object_store::ObjectStore,
    store: &BundleStore,
    hash: BundleHash,
) -> Result<(), NatsControlError> {
    let name = bundle_object_name(hash);
    if objects.info(&name).await.is_ok() {
        return Ok(());
    }
    let Some(bytes) = store
        .get(hash)
        .map_err(|err| NatsControlError::JetStream(err.to_string()))?
    else {
        return Ok(());
    };
    let mut cursor = Cursor::new(bytes);
    let metadata = async_nats::jetstream::object_store::ObjectMetadata {
        name,
        description: Some("Rouse canonical RuntimeSnapshot bundle".to_owned()),
        ..Default::default()
    };
    objects
        .put(metadata, &mut cursor)
        .await
        .map_err(|err| NatsControlError::JetStream(err.to_string()))?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use rouse_core::{ApplyState, DesiredManifest};

    use super::*;

    #[test]
    fn keys_and_object_names_match_rouse_agent_client_contract() {
        assert_eq!(desired_key("canary"), "cohorts.canary.desired");
        assert_eq!(
            personal_desired_key("canary", "agent-1"),
            "cohorts.canary.agents.agent-1.desired"
        );
        let hash = BundleHash::compute(b"canonical-v1");
        assert_eq!(
            bundle_object_name(hash),
            format!("bundle-{}", hash.to_hex())
        );
        assert_eq!(
            report_key(Generation(3), "agent-1"),
            "rouse.reports.v2.3.agent-1"
        );
    }

    #[test]
    fn report_key_validation_accepts_matching_generation_and_rejects_mismatch() {
        let report = ApplyReport {
            agent_id: "agent-1".to_owned(),
            cohort: "canary".to_owned(),
            generation: Generation(3),
            bundle_hash: BundleHash::compute(b"v3"),
            state: ApplyState::Activated,
            active_generation: Generation(3),
            active_hash: BundleHash::compute(b"v3"),
            detail: None,
            observed_at_unix_ms: 100,
        };
        assert!(validate_report_key("rouse.reports.v2.3.agent-1", &report).is_ok());
        assert!(validate_report_key("rouse.reports.v2.4.agent-1", &report).is_err());
        assert!(validate_report_key("rouse.reports.v2.3.other-agent", &report).is_err());
        assert!(validate_report_key("rouse.reports.v2.canary.agent-1", &report).is_err());
        // Обратная совместимость с ключом `<cohort>.<agent_id>`.
        assert!(validate_report_key("rouse.reports.canary.agent-1", &report).is_ok());
        assert!(validate_report_key("rouse.reports.4.agent-1", &report).is_err());
        assert!(validate_report_key("rouse.reports.3.other-agent", &report).is_err());
        assert!(validate_report_key("rouse.reports.fleet.agent-1", &report).is_err());
        assert!(validate_report_key("other.v2.3.agent-1", &report).is_err());
    }

    #[test]
    fn legacy_numeric_cohort_does_not_shadow_generation_interpretation() {
        let numeric_cohort_report = ApplyReport {
            agent_id: "agent-1".to_owned(),
            cohort: "1".to_owned(),
            generation: Generation(2),
            bundle_hash: BundleHash::compute(b"v2"),
            state: ApplyState::Activated,
            active_generation: Generation(2),
            active_hash: BundleHash::compute(b"v2"),
            detail: None,
            observed_at_unix_ms: 100,
        };
        assert!(
            validate_report_key("rouse.reports.1.agent-1", &numeric_cohort_report).is_ok(),
            "cohort-интерпретация совпадает с report.cohort"
        );
        assert!(
            validate_report_key("rouse.reports.2.agent-1", &numeric_cohort_report).is_ok(),
            "при несовпадении cohort пробуется generation-интерпретация"
        );
        assert!(validate_report_key("rouse.reports.v2.2.agent-1", &numeric_cohort_report).is_ok());
        assert!(validate_report_key("rouse.reports.3.agent-1", &numeric_cohort_report).is_err());
    }

    #[test]
    fn desired_and_report_json_roundtrip_matches_client_types() {
        let desired = DesiredManifest {
            manifest: rouse_core::BundleManifest {
                generation: Generation(2),
                bundle_hash: BundleHash::compute(b"v2"),
                previous_known_good: Some(BundleHash::compute(b"v1")),
                target_cohorts: vec!["canary".to_owned()],
                created_at_unix_ms: 2_000,
            },
            expected_active_hash: BundleHash::compute(b"v1"),
        };
        let encoded = serde_json::to_vec(&desired).unwrap();
        let decoded: DesiredManifest = serde_json::from_slice(&encoded).unwrap();
        assert_eq!(decoded, desired);
    }

    #[tokio::test]
    async fn rpc_instrumentation_counts_decode_rollout_and_success_without_changing_responses() {
        let dir = tempfile::tempdir().unwrap();
        let store = crate::bundle::BundleStore::open(dir.path()).unwrap();
        let cancel = CancellationToken::new();
        let handle = crate::rollout::RolloutEngine::spawn(
            crate::rollout::RolloutEngineConfig {
                store,
                gate_source: None,
                clock: std::sync::Arc::new(crate::rollout::SystemClock),
                tick_interval: Duration::ZERO,
            },
            cancel.clone(),
        )
        .unwrap();
        let telemetry = handle.telemetry().clone();

        assert!(matches!(
            handle_rpc(&handle, b"not-json", &telemetry).await,
            RpcResponse::Err { .. }
        ));
        assert!(matches!(
            handle_rpc(&handle, br#"{"op":"unknown","payload":null}"#, &telemetry).await,
            RpcResponse::Err { .. }
        ));
        assert!(matches!(
            handle_rpc(&handle, br#"{"op":"status","payload":99}"#, &telemetry).await,
            RpcResponse::Err { .. }
        ));
        handle.shutdown().await.unwrap();
        assert!(matches!(
            handle_rpc(&handle, br#"{"op":"status","payload":99}"#, &telemetry).await,
            RpcResponse::Err { .. }
        ));

        let out = telemetry.render_prometheus();
        assert!(out.contains(
            "rouse_control_nats_operations_total{operation=\"rpc\",result=\"error\"} 4\n"
        ));
        assert!(out.contains(
            "rouse_control_nats_operations_total{operation=\"rpc\",result=\"success\"} 0\n"
        ));
        assert!(
            out.contains("rouse_control_nats_errors_total{operation=\"rpc\",class=\"decode\"} 2\n")
        );
        assert!(
            out.contains(
                "rouse_control_nats_errors_total{operation=\"rpc\",class=\"rollout\"} 2\n"
            )
        );
    }
}
