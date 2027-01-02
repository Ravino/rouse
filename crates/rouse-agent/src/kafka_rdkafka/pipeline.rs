//! Конвейер Kafka -> Arrow IPC -> WAL + ingest-DLQ -> ручной commit offset.

mod memory_offsets;

use std::collections::{BTreeMap, HashMap};
use std::hash::{Hash, Hasher};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use arc_swap::ArcSwap;
use arrow_array::RecordBatch;
use arrow_select::concat::concat_batches;
use bytes::Bytes;
use lru::LruCache;
use rouse_codec::arrow::{Schema, encode_arrow_ipc, field_ch_type};
use rouse_codec::ch_type::CH_TYPE_METADATA_KEY;
use rouse_codec::confluent::{
    CONFLUENT_HEADER_LEN, ConfluentWireError, parse_confluent_header,
    parse_protobuf_message_indexes,
};
use rouse_codec::{
    AvroCompiledSchema, Decoder, JsonCompiledSchema, ProtobufCompiledSchema,
    compile_registry_proto, decode_raw_lines_arrow, resolve_registry_message_name,
};
use rouse_core::{
    BatchId, BatchMetadata, BundleHash, Compression, Generation, PayloadFormat, RouteTarget,
    RuntimeSnapshot, SchemaDefinition, SchemaFormat, SchemaId, SnapshotStore, StorageBackend,
};
use rouse_store::{DlqReason, Durability, InMemoryOutbox, NewOutboxEntry, Outbox, WalOutbox};
use rouse_telemetry::OtelSpan;
use tokio_util::sync::CancellationToken;

use crate::config::{IngressConfig, KafkaPullFormatConfig};
use crate::ingress::{
    IngestError, IngressCore, IngressMetrics, OutboxRouter, effective_durability,
    parse_route_target,
};
use crate::kafka::{
    KafkaAssignment, KafkaCommitOffset, KafkaOffset, KafkaPartition, KafkaRecord, KafkaRevocation,
    KafkaSource, KafkaSourceError, KafkaSourceEvent, RebalanceEvent, RevocationOutcome,
};
use crate::telemetry::{SchemaRegistryCache, SchemaRegistryStats, WireDecodeErrorReason};

use self::memory_offsets::{
    MEMORY_OFFSET_COMMIT_INTERVAL, MemoryCommitTracker, MemoryListenerRegistration,
    attach_memory_listener,
};
use super::actor::is_terminal_commit_error;
use super::dedup::{KafkaOffsetIndex, OffsetKey};
use super::trace::{self, KafkaCommitLinks};
#[cfg(test)]
use crate::schema_registry::RegistrySchema;
use crate::schema_registry::{SchemaRegistry, SchemaRegistryError};
#[cfg(test)]
use crate::sr_config::KafkaSubjectNameStrategy;
use crate::sr_config::{KafkaSchemaRegistryConfig, KafkaSchemaWireFormat};
use crate::sr_decoder::{
    RemoteDecoder, avro_record_name, compile_remote_decoder, derive_subject, json_record_name,
    select_mapping_template,
};

const SCHEMA_HEADER: &str = "x-rouse-schema-id";

/// Параметры конвейера записи событий Kafka в локальный WAL.
#[derive(Debug, Clone)]
pub struct KafkaPullConfig {
    /// Целевой логический поток (`db.table` или `db.table@N`).
    pub stream: String,
    /// Явный номер шарда при маршрутизации.
    pub explicit_shard: Option<u32>,
    /// Схема по умолчанию для записей без заголовка `x-rouse-schema-id`.
    pub schema_id: SchemaId,
    /// Группа consumer'ов (участвует в детерминированном `BatchId` и ключе журнала дедупликации).
    pub group_id: String,
    /// Режим долговечности записи в WAL.
    pub durability: Durability,
    /// Пауза перед повтором при переполнении WAL или временной ошибке коммита.
    pub retry_backoff: Duration,
    /// Опциональный override формата записей топика (`arrow_ipc` или `raw_lines`).
    pub record_format: Option<KafkaPullFormatConfig>,
    /// Опциональный явный список колонок для проекции записей топика.
    pub record_columns: Option<Vec<String>>,
}

impl KafkaPullConfig {
    /// Создаёт конфигурацию конвейера для указанного потока и схемы.
    pub fn new(
        stream: impl Into<String>,
        group_id: impl Into<String>,
        schema_id: SchemaId,
    ) -> Self {
        Self {
            stream: stream.into(),
            explicit_shard: None,
            schema_id,
            group_id: group_id.into(),
            durability: Durability::GroupSync,
            retry_backoff: Duration::from_millis(200),
            record_format: None,
            record_columns: None,
        }
    }
}

/// Компоненты Schema Registry, подключаемые к `KafkaPullEngine`.
#[derive(Clone)]
pub struct KafkaSchemaRegistryRuntime {
    /// Клиент реестра схем.
    pub registry: Arc<dyn SchemaRegistry>,
    /// Параметры framing и Subject Name Strategy.
    pub config: KafkaSchemaRegistryConfig,
    /// Разделяемые метрики процесса.
    pub stats: Option<Arc<SchemaRegistryStats>>,
}

impl std::fmt::Debug for KafkaSchemaRegistryRuntime {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("KafkaSchemaRegistryRuntime")
            .field("config", &self.config)
            .field("has_stats", &self.stats.is_some())
            .finish_non_exhaustive()
    }
}

/// Счётчики работы Kafka pull-конвейера.
#[derive(Debug, Default)]
pub struct KafkaPullStats {
    records_total: AtomicU64,
    batches_total: AtomicU64,
    deduplicated_records_total: AtomicU64,
    poison_dlq_total: AtomicU64,
    backpressure_total: AtomicU64,
    stale_generation_total: AtomicU64,
    schema_reloads_total: AtomicU64,
    registry_retries_total: AtomicU64,
}

impl KafkaPullStats {
    /// Число обработанных записей Kafka.
    pub fn records_total(&self) -> u64 {
        self.records_total.load(Ordering::Relaxed)
    }

    /// Число записанных в WAL микробатчей.
    pub fn batches_total(&self) -> u64 {
        self.batches_total.load(Ordering::Relaxed)
    }

    /// Число записей, пропущенных при повторном чтении, так как их offsets уже сохранены в WAL.
    pub fn deduplicated_records_total(&self) -> u64 {
        self.deduplicated_records_total.load(Ordering::Relaxed)
    }

    /// Число poison-записей, перемещённых в durable ingest-DLQ.
    pub fn poison_dlq_total(&self) -> u64 {
        self.poison_dlq_total.load(Ordering::Relaxed)
    }

    /// Число срабатываний backpressure при переполнении WAL.
    pub fn backpressure_total(&self) -> u64 {
        self.backpressure_total.load(Ordering::Relaxed)
    }

    /// Число отклонённых по fencing операций commit после rebalance.
    pub fn stale_generation_total(&self) -> u64 {
        self.stale_generation_total.load(Ordering::Relaxed)
    }

    /// Число горячих обновлений реестра декодеров после смены активного снапшота.
    pub fn schema_reloads_total(&self) -> u64 {
        self.schema_reloads_total.load(Ordering::Relaxed)
    }

    /// Число повторов порции из-за временной ошибки Schema Registry (без DLQ и commit).
    pub fn registry_retries_total(&self) -> u64 {
        self.registry_retries_total.load(Ordering::Relaxed)
    }
}

/// Декодер одной записи Kafka в колоночный Arrow `RecordBatch`.
pub trait KafkaRecordDecoder: Send + Sync {
    /// Декодирует payload записи или возвращает описание poison-ошибки.
    fn decode_record(&self, payload: &[u8]) -> Result<RecordBatch, String>;
}

impl<T: Decoder<Batch = RecordBatch>> KafkaRecordDecoder for T {
    fn decode_record(&self, payload: &[u8]) -> Result<RecordBatch, String> {
        self.decode(payload).map_err(|err| err.to_string())
    }
}

/// Декодирует уже готовый Arrow IPC stream из payload записи Kafka.
#[derive(Debug, Default)]
pub struct ArrowIpcRecordDecoder;

impl KafkaRecordDecoder for ArrowIpcRecordDecoder {
    fn decode_record(&self, payload: &[u8]) -> Result<RecordBatch, String> {
        rouse_codec::arrow::decode_arrow_ipc(payload).map_err(|err| err.to_string())
    }
}

/// Одноразовый барьер для детерминированных тестов гонок конвейера (только для тестов).
#[cfg(test)]
type EngineTestHook = Arc<dyn Fn() -> futures_util::future::BoxFuture<'static, ()> + Send + Sync>;

/// Движок чтения из [`KafkaSource`] с записью микробатчей в WAL и ручным продвижением offsets.
///
/// Offset партиции продвигается на `last_durable_offset + 1` только после того, как все записи
/// порции либо сохранены в WAL, либо перемещены в durable ingest-DLQ (poison record).
pub struct KafkaPullEngine<S> {
    source: Arc<S>,
    ingress: IngressCore,
    snapshot_store: Arc<SnapshotStore>,
    decoders: ArcSwap<DecoderRegistry>,
    outbox: WalOutbox,
    config: KafkaPullConfig,
    cancel: CancellationToken,
    stats: Arc<KafkaPullStats>,
    /// Индекс offsets, уже записанных в WAL (открывается лениво при первом батче).
    offsets: Arc<std::sync::Mutex<Option<KafkaOffsetIndex>>>,
    /// Клиент Schema Registry (отсутствует в режиме `Off`/без секции registry).
    registry: Option<Arc<dyn SchemaRegistry>>,
    /// Параметры Confluent framing и выбора mapping-шаблона.
    sr_config: Option<KafkaSchemaRegistryConfig>,
    /// Процессные метрики Schema Registry.
    sr_stats: Option<Arc<SchemaRegistryStats>>,
    #[cfg(test)]
    flushes_before_commit: AtomicU64,
    /// Одноразовый хук между декодированием порции и первым `flush_group` для тестов гонок reload.
    #[cfg(test)]
    after_decode_hook: std::sync::Mutex<Option<EngineTestHook>>,
    /// Одноразовый хук после записи poison-записи в Outbox (точка бывшего зазора перед `mark_dlq`).
    #[cfg(test)]
    after_dlq_append_hook: std::sync::Mutex<Option<EngineTestHook>>,
    /// Общий RAM-стор маршрутизатора (присутствует, если в конфиге есть memory-маршруты).
    memory_outbox: Option<Arc<InMemoryOutbox>>,
    /// Однократный кэш признака `storage = "memory"` для потока этого движка (startup-only поле).
    memory_route: std::sync::OnceLock<bool>,
}

impl<S: KafkaSource> KafkaPullEngine<S> {
    /// Создаёт конвейер поверх открытого [`WalOutbox`] и явного реестра декодеров схем.
    ///
    /// Переданный реестр считается статическим и не перезаписывается при смене снапшота.
    /// Для автоматического горячего обновления схем из [`SnapshotStore`] используйте
    /// [`Self::from_snapshot`].
    pub fn new(
        source: Arc<S>,
        outbox: impl Into<OutboxRouter>,
        snapshot_store: Arc<SnapshotStore>,
        mut ingress_config: IngressConfig,
        decoders: HashMap<SchemaId, Arc<dyn KafkaRecordDecoder>>,
        config: KafkaPullConfig,
        cancel: CancellationToken,
    ) -> Self {
        // Режим долговечности Kafka pull един для обычных батчей и DLQ: иначе `IngressConfig`
        // молча перекрывал бы `KafkaPullConfig::durability` для валидных записей.
        ingress_config.durability = config.durability;
        let outbox_router = outbox.into();
        let memory_outbox = outbox_router.memory().cloned();
        let ingress = IngressCore::new(
            outbox_router.clone(),
            Arc::clone(&snapshot_store),
            ingress_config,
            Arc::new(IngressMetrics::default()),
        );
        Self {
            source,
            ingress,
            snapshot_store,
            decoders: ArcSwap::from_pointee(DecoderRegistry {
                schemas_hash: None,
                decoders: decoders
                    .into_iter()
                    .map(|(id, decoder)| (id, PipelineDecoder::Custom(decoder)))
                    .collect(),
                remote: Arc::new(RemoteDecoderCache::new(1_024, None)),
            }),
            outbox: outbox_router.disk_wal().clone(),
            config,
            cancel,
            stats: Arc::new(KafkaPullStats::default()),
            offsets: Arc::new(std::sync::Mutex::new(None)),
            registry: None,
            sr_config: None,
            sr_stats: None,
            #[cfg(test)]
            flushes_before_commit: AtomicU64::new(0),
            #[cfg(test)]
            after_decode_hook: std::sync::Mutex::new(None),
            #[cfg(test)]
            after_dlq_append_hook: std::sync::Mutex::new(None),
            memory_outbox,
            memory_route: std::sync::OnceLock::new(),
        }
    }

    /// Создаёт конвейер, скомпилировав JSON/Avro декодеры из текущего снапшота конфигурации.
    ///
    /// При изменении содержимого схем в активном `RuntimeSnapshot` реестр декодеров
    /// пересобирается перед обработкой следующей порции записей без перезапуска consumer group
    /// и без потери уже прочитанных сообщений.
    pub fn from_snapshot(
        source: Arc<S>,
        outbox: impl Into<OutboxRouter>,
        snapshot_store: Arc<SnapshotStore>,
        ingress_config: IngressConfig,
        config: KafkaPullConfig,
        cancel: CancellationToken,
    ) -> Result<Self, rouse_codec::CodecError> {
        Self::from_snapshot_with_registry(
            source,
            outbox,
            snapshot_store,
            ingress_config,
            config,
            None,
            cancel,
        )
    }

    /// Создаёт конвейер с поддержкой Confluent/Redpanda Schema Registry.
    ///
    /// При `sr_runtime = None` поведение идентично [`Self::from_snapshot`].
    /// Скомпилированные remote-декодеры кэшируются отдельно от снапшота и инвалидируются
    /// при смене `schemas_content_hash`, а raw HTTP-кэш клиента сохраняется.
    pub fn from_snapshot_with_registry(
        source: Arc<S>,
        outbox: impl Into<OutboxRouter>,
        snapshot_store: Arc<SnapshotStore>,
        ingress_config: IngressConfig,
        config: KafkaPullConfig,
        sr_runtime: Option<KafkaSchemaRegistryRuntime>,
        cancel: CancellationToken,
    ) -> Result<Self, rouse_codec::CodecError> {
        let snapshot = snapshot_store.load_full();
        let decoders = compile_pipeline_decoders(&snapshot.schemas)?;
        let schemas_hash = Some(schemas_content_hash(&snapshot.schemas.schemas));
        let engine = Self::new(
            source,
            outbox,
            snapshot_store,
            ingress_config,
            HashMap::new(),
            config,
            cancel,
        );
        let max_entries = sr_runtime
            .as_ref()
            .map_or(1_024, |rt| rt.config.decoder_cache_max_entries);
        let sr_stats = sr_runtime.as_ref().and_then(|rt| rt.stats.clone());
        let remote = Arc::new(RemoteDecoderCache::new(max_entries, sr_stats.clone()));
        engine.decoders.store(Arc::new(DecoderRegistry {
            schemas_hash,
            decoders,
            remote,
        }));
        let mut engine = engine;
        if let Some(rt) = sr_runtime {
            engine.registry = Some(rt.registry);
            engine.sr_config = Some(rt.config);
            engine.sr_stats = sr_stats;
        }
        Ok(engine)
    }

    /// Возвращает счётчики конвейера.
    pub fn stats(&self) -> Arc<KafkaPullStats> {
        Arc::clone(&self.stats)
    }

    /// Подключает разделяемый процессный набор [`KafkaPullStats`] для агрегации нескольких движков.
    pub fn with_shared_stats(mut self, stats: Arc<KafkaPullStats>) -> Self {
        self.stats = stats;
        self
    }

    /// Запускает цикл обработки событий до отмены `cancel` или остановки источника.
    pub async fn run(&self) -> Result<(), KafkaSourceError> {
        match self.run_loop().await {
            // При graceful shutdown внутренняя операция (commit/flush/next_event) может
            // соревноваться с отменой и вернуть `Stopped` — снаружи это штатная остановка.
            Err(KafkaSourceError::Stopped) if self.cancel.is_cancelled() => Ok(()),
            other => other,
        }
    }

    async fn run_loop(&self) -> Result<(), KafkaSourceError> {
        let (stream, target) = parse_route_target(&self.config.stream, self.config.explicit_shard)
            .map_err(|err| {
                KafkaSourceError::Broker(format!("некорректный маршрут Kafka: {err}"))
            })?;
        // Для memory-маршрута offsets коммитятся только после доставки кадров в ClickHouse
        // (или переноса их DLQ в дисковый WAL) по периодическому тику — без `Notify` и без
        // записи в дисковый `kafka_dedup.log`.
        let memory_setup: Option<(
            Arc<InMemoryOutbox>,
            MemoryCommitTracker,
            MemoryListenerRegistration,
        )> = if self.is_memory_route() {
            self.memory_outbox.clone().map(|mem| {
                let tracker = MemoryCommitTracker::new();
                let reg = attach_memory_listener(&mem, &tracker);
                (mem, tracker, reg)
            })
        } else {
            None
        };
        let mut commit_interval = tokio::time::interval(MEMORY_OFFSET_COMMIT_INTERVAL);
        commit_interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        let mut assignment: Option<KafkaAssignment> = None;
        loop {
            let event = tokio::select! {
                biased;
                _ = self.cancel.cancelled() => break Ok(()),
                _ = commit_interval.tick(), if memory_setup.is_some() => {
                    if let (Some(current), Some((_, tracker, _))) =
                        (assignment.as_ref(), memory_setup.as_ref())
                    {
                        self.memory_commit_tick(current, tracker).await?;
                    }
                    continue;
                }
                ev = self.source.next_event() => ev?,
            };
            let Some(event) = event else {
                break Ok(());
            };
            match event {
                KafkaSourceEvent::Rebalance(RebalanceEvent::Assigned(next)) => {
                    if let Some((_, tracker, _)) = memory_setup.as_ref() {
                        tracker.retain_partitions(&next.partitions);
                    }
                    assignment = Some(next);
                }
                KafkaSourceEvent::Rebalance(RebalanceEvent::Revoked(revocation)) => {
                    if let Some((_, tracker, _)) = memory_setup.as_ref() {
                        // Не коммитим offsets после Revoked: незакоммиченные кадры перечитаются
                        // новым владельцем с последнего закоммиченного на брокере offset.
                        tracker.revoke_partitions(&revocation.assignment.partitions);
                        // При частичном Revoked снимаем только отозванные партиции из assignment:
                        // оставшиеся продолжают участвовать в выборе кандидатов коммита до Assigned.
                        let revoked = &revocation.assignment.partitions;
                        let remaining_empty = if let Some(current) = assignment.as_mut() {
                            current.partitions.retain(|part| !revoked.contains(part));
                            current.partitions.is_empty()
                        } else {
                            false
                        };
                        if remaining_empty {
                            assignment = None;
                        }
                        revocation.complete(RevocationOutcome::Aborted);
                    } else {
                        self.forget_revoked_dedup(&revocation.assignment.partitions)
                            .await?;
                        self.handle_revocation(revocation).await;
                    }
                }
                KafkaSourceEvent::Records(records) => {
                    let Some(current) = assignment.as_ref() else {
                        tracing::warn!(
                            records = records.len(),
                            "порция Kafka получена до назначения партиций"
                        );
                        continue;
                    };
                    self.process_records(
                        current,
                        &stream,
                        &target,
                        &records,
                        memory_setup.as_ref().map(|(_, tracker, _)| tracker),
                    )
                    .await?;
                }
            }
        }
    }

    /// Признак маршрута `storage = "memory"` с общим RAM-стором (кэшируется: `storage` startup-only).
    fn is_memory_route(&self) -> bool {
        *self.memory_route.get_or_init(|| {
            if self.memory_outbox.is_none() {
                return false;
            }
            let Ok((base, _)) = parse_route_target(&self.config.stream, self.config.explicit_shard)
            else {
                return false;
            };
            let snapshot = self.snapshot_store.load();
            snapshot
                .routes
                .streams
                .get(&base)
                .is_some_and(|route| route.storage == StorageBackend::Memory)
        })
    }

    /// Эффективная долговечность WAL для кадров DLQ потока этого consumer'а из текущего снимка маршрутов.
    /// Обычные батчи проходят через `IngressCore::submit*`, который читает `route.durability` из того
    /// же снимка маршрутизации.
    fn wal_dlq_durability(&self) -> Durability {
        let default_d = self.config.durability;
        if let Ok((base, _)) = parse_route_target(&self.config.stream, self.config.explicit_shard) {
            let snapshot = self.snapshot_store.load();
            if let Some(route) = snapshot.routes.streams.get(&base) {
                return effective_durability(route.durability, default_d);
            }
        }
        default_d
    }

    /// Периодический тик memory-режима: коммит разрешённого водяного знака offsets.
    ///
    /// RAM-DLQ сюда не переносится: его выгружает единый процессный drainer (`run_memory_dlq_drainer`),
    /// а после durable записи на диск и `remove_dlq` слушатель `DlqPersisted` сам снимает offsets у
    /// всех владельцев через fan-out — никакой блокировки цикла на дисковом DLQ append и двух drainer'ов.
    async fn memory_commit_tick(
        &self,
        assignment: &KafkaAssignment,
        tracker: &MemoryCommitTracker,
    ) -> Result<(), KafkaSourceError> {
        let commits = tracker.commit_candidates(&assignment.partitions);
        if commits.is_empty() {
            return Ok(());
        }
        self.commit_memory_offsets(assignment, &commits, tracker)
            .await
    }

    async fn commit_memory_offsets(
        &self,
        assignment: &KafkaAssignment,
        commits: &[KafkaCommitOffset],
        tracker: &MemoryCommitTracker,
    ) -> Result<(), KafkaSourceError> {
        // Ограниченный бюджет попыток на один тик: цикл событий быстро возвращается к `next_event()`
        // и обработке `Revoked`, а следующий тик (500 мс) повторит коммит незакоммиченного остатка.
        const MAX_COMMIT_TICK_ATTEMPTS: u32 = 3;
        for attempt in 0..MAX_COMMIT_TICK_ATTEMPTS {
            if self.cancel.is_cancelled() {
                return Ok(());
            }
            match self.source.commit_offsets(assignment, commits).await {
                Ok(()) => {
                    tracker.mark_committed(commits);
                    return Ok(());
                }
                Err(KafkaSourceError::Stopped) if self.cancel.is_cancelled() => return Ok(()),
                Err(KafkaSourceError::Stopped) => return Err(KafkaSourceError::Stopped),
                Err(err) if is_terminal_commit_error(&err) => {
                    if let KafkaSourceError::StaleGeneration { active, candidate } = err {
                        self.stats
                            .stale_generation_total
                            .fetch_add(1, Ordering::Relaxed);
                        tracing::warn!(
                            active,
                            candidate,
                            "memory commit offsets отклонён по fencing после rebalance"
                        );
                    } else {
                        tracing::info!(
                            %err,
                            "memory commit прерван отзывом партиций: возвращаемся к циклу событий"
                        );
                    }
                    return Ok(());
                }
                Err(err) => {
                    tracing::warn!(%err, attempt, "временная ошибка коммита offsets memory-маршрута Kafka");
                    if attempt + 1 < MAX_COMMIT_TICK_ATTEMPTS {
                        let delay = self
                            .config
                            .retry_backoff
                            .min(Duration::from_millis(50))
                            .max(Duration::from_millis(5));
                        tokio::select! {
                            _ = self.cancel.cancelled() => return Ok(()),
                            _ = tokio::time::sleep(delay) => {}
                        }
                    }
                }
            }
        }
        Ok(())
    }

    async fn handle_revocation(&self, revocation: KafkaRevocation) {
        // Каждая порция обрабатывается синхронно до вызова next_event: при получении Revoked
        // все ранее прочитанные записи уже durably записаны в WAL или в DLQ.
        revocation.complete(RevocationOutcome::Appended);
    }

    async fn process_records(
        &self,
        assignment: &KafkaAssignment,
        stream: &str,
        target: &RouteTarget,
        records: &[KafkaRecord],
        memory_tracker: Option<&MemoryCommitTracker>,
    ) -> Result<(), KafkaSourceError> {
        if records.is_empty() {
            return Ok(());
        }
        let record_contexts = trace::extract_record_contexts(records);
        let process_span = trace::start_process_span(records, &record_contexts);
        let mut commit_links = KafkaCommitLinks::default();
        commit_links.push(process_span.context().as_ref());
        let (decoders, snapshot) = self.refresh_decoders_if_needed().await?;
        for _ in records {
            self.stats.records_total.fetch_add(1, Ordering::Relaxed);
        }
        // При `Temporary` ничего из порции не публикуется и не коммитится: после паузы и backoff
        // порция декодируется повторно целиком, а `records_total` не увеличивается повторно.
        let paused_partitions: Vec<KafkaPartition> = assignment.partitions.to_vec();
        let mut attempt = 0u32;
        let (groups, poison) = loop {
            match self
                .decode_batch(
                    &decoders,
                    &snapshot,
                    records,
                    &record_contexts,
                    &process_span,
                    &mut commit_links,
                )
                .await
            {
                Ok(decoded) => break decoded,
                Err(RegistryBatchError::Temporary(err)) => {
                    if self.cancel.is_cancelled() {
                        return Err(KafkaSourceError::Stopped);
                    }
                    attempt = attempt.saturating_add(1);
                    self.stats
                        .registry_retries_total
                        .fetch_add(1, Ordering::Relaxed);
                    tracing::warn!(
                        attempt,
                        %err,
                        "временная ошибка Schema Registry: повтор порции без DLQ и commit"
                    );
                    if !paused_partitions.is_empty() {
                        let _ = self.source.pause(assignment, &paused_partitions).await;
                    }
                    self.sleep_retry().await;
                    if self.cancel.is_cancelled() {
                        return Err(KafkaSourceError::Stopped);
                    }
                    if !paused_partitions.is_empty() {
                        let _ = self.source.resume(assignment, &paused_partitions).await;
                    }
                }
                Err(RegistryBatchError::Fatal(err)) => {
                    process_span.set_error("schema_registry_fatal");
                    tracing::error!(
                        %err,
                        "фатальная ошибка Schema Registry: остановка engine без массового DLQ"
                    );
                    return Err(KafkaSourceError::Broker(format!(
                        "фатальная ошибка Schema Registry: {err}"
                    )));
                }
            }
        };

        #[cfg(test)]
        {
            let hook = self.after_decode_hook.lock().unwrap().take();
            if let Some(hook) = hook {
                hook().await;
            }
        }

        let batch_ctx = BatchContext {
            stream,
            target,
            snapshot: &snapshot,
            process_span: &process_span,
        };
        for (key, group) in groups {
            let outcome = self
                .flush_group(
                    assignment,
                    &batch_ctx,
                    key.schema_id,
                    &group,
                    memory_tracker,
                )
                .await?;
            if let Some(tracker) = memory_tracker
                && matches!(outcome, GroupPersist::DiskDurable)
            {
                // Группа целиком ушла в дисковый WAL/DLQ (минуя RAM): offsets уже durable.
                let offsets: Vec<(KafkaPartition, i64)> = group
                    .iter()
                    .map(|item| (item.record.partition.clone(), item.record.offset.0))
                    .collect();
                tracker.register_resolved(&offsets);
            }
        }
        for (record, schema_id, reason) in poison {
            self.write_poison(record, schema_id, reason).await?;
            if let Some(tracker) = memory_tracker {
                // Poison уже durable записан в дисковый `self.outbox` DLQ — offset разрешён сразу.
                tracker.register_resolved(&[(record.partition.clone(), record.offset.0)]);
            }
        }
        if memory_tracker.is_some() {
            // Коммит только на 500-мс тике и только за доставленные в CH / durable DLQ offsets.
            Ok(())
        } else {
            self.commit_records(assignment, records, &commit_links)
                .await
        }
    }

    /// Декодирует одну порцию записей по согласованной паре реестра декодеров и снапшота.
    async fn decode_batch<'a>(
        &self,
        decoders: &DecoderRegistry,
        snapshot: &RuntimeSnapshot,
        records: &'a [KafkaRecord],
        record_contexts: &[Option<rouse_core::TraceContext>],
        process_span: &OtelSpan,
        commit_links: &mut KafkaCommitLinks,
    ) -> Result<DecodedBatch<'a>, RegistryBatchError> {
        let mut groups: BTreeMap<DecoderGroupKey, Vec<DecodedRecord<'a>>> = BTreeMap::new();
        let mut poison: Vec<(&'a KafkaRecord, Option<SchemaId>, String)> = Vec::new();
        let (mode, header_name) = self
            .sr_config
            .as_ref()
            .map_or((KafkaSchemaWireFormat::Off, SCHEMA_HEADER), |cfg| {
                (cfg.wire_format, cfg.schema_id_header.as_str())
            });
        for (idx, record) in records.iter().enumerate() {
            let decode_span = trace::start_decode_span(
                record,
                record_contexts.get(idx).and_then(Option::as_ref),
                process_span,
                commit_links,
            );
            let (decoded, decoded_schema_id): (
                Result<(RecordBatch, DecoderGroupKey), RemoteDecodeError>,
                Option<SchemaId>,
            ) = if let Some(format) = self.config.record_format {
                let schema_id = match record_schema_id(record, header_name, self.config.schema_id) {
                    Ok(id) => id,
                    Err(message) => {
                        decode_span.set_error("invalid_wire_format");
                        poison.push((record, None, message));
                        continue;
                    }
                };
                let result = match format {
                    KafkaPullFormatConfig::ArrowIpc => decode_arrow_override(
                        &record.payload,
                        schema_id,
                        self.config.record_columns.as_deref(),
                    ),
                    KafkaPullFormatConfig::RawLines => decode_raw_lines_override(
                        &record.payload,
                        schema_id,
                        snapshot,
                        self.config.record_columns.as_deref(),
                    ),
                };
                (result, Some(schema_id))
            } else {
                let wire =
                    match resolve_record_schema(record, mode, header_name, self.config.schema_id) {
                        Ok(wire) => wire,
                        Err((schema_id, wire_err)) => {
                            decode_span.set_error("invalid_wire_format");
                            if let Some(reason) = wire_err.metric_reason()
                                && let Some(stats) = &self.sr_stats
                            {
                                stats.record_wire_decode_error(reason);
                            }
                            poison.push((record, schema_id, wire_err.to_string()));
                            continue;
                        }
                    };
                let key = DecoderGroupKey {
                    schema_id: wire.schema_id,
                    mapping_id: wire.schema_id,
                    message_key: String::new(),
                };
                let decoded = if let Some(remainder) = wire.framed_remainder {
                    if let Some(local) = decoders.decoders.get(&wire.schema_id) {
                        decode_local_framed(
                            local,
                            remainder,
                            &record.partition.topic,
                            self.sr_config.as_ref(),
                        )
                        .map(|(batch, message_key)| (batch, key.with_message_key(message_key)))
                    } else {
                        self.resolve_remote_decoder(
                            decoders,
                            snapshot,
                            record,
                            wire.schema_id,
                            Some(remainder),
                        )
                        .await
                        .and_then(|(decoder, key)| {
                            decode_remote_framed(&decoder, remainder).map(|batch| (batch, key))
                        })
                    }
                } else if let Some(local) = decoders.decoders.get(&wire.schema_id) {
                    local
                        .decode_record(&record.payload)
                        .map(|batch| (batch, key))
                        .map_err(|err| {
                            RemoteDecodeError::Poison(format!("ошибка схемы/декодирования: {err}"))
                        })
                } else {
                    self.resolve_remote_decoder(decoders, snapshot, record, wire.schema_id, None)
                        .await
                        .and_then(|(decoder, key)| {
                            decode_remote_unframed(&decoder, &record.payload)
                                .map(|batch| (batch, key))
                        })
                };
                (decoded, Some(wire.schema_id))
            };
            match decoded {
                Ok((batch, key)) => groups
                    .entry(key)
                    .or_default()
                    .push(DecodedRecord { batch, record }),
                Err(RemoteDecodeError::Registry(err)) => {
                    decode_span.set_error("schema_registry");
                    return Err(err.into());
                }
                Err(RemoteDecodeError::Poison(reason)) => {
                    decode_span.set_error("decode_poison");
                    if let Some(reason_kind) = trailing_bytes_reason(&reason)
                        && let Some(stats) = &self.sr_stats
                    {
                        stats.record_wire_decode_error(reason_kind);
                    }
                    poison.push((record, decoded_schema_id, reason));
                }
            }
        }
        Ok((groups, poison))
    }

    /// Возвращает согласованную пару декодеров и активного снапшота для обработки порции.
    ///
    /// Снапшот загружается один раз на порцию (в задаче `KafkaPullEngine`, а не в poller-потоке
    /// librdkafka). Декодеры пересобираются в `spawn_blocking` только при реальном изменении
    /// содержимого схем (`schemas_content_hash`), поэтому route-only/transform-only reload не
    /// тратит CPU на перекомпиляцию. Пара передаётся в `flush_group` и `IngressCore`, исключая
    /// TOCTOU-гонку между схемой декодирования и метаданными/маршрутом в WAL.
    async fn refresh_decoders_if_needed(
        &self,
    ) -> Result<(Arc<DecoderRegistry>, Arc<RuntimeSnapshot>), KafkaSourceError> {
        let snapshot = self.snapshot_store.load_full();
        let current = self.decoders.load();
        let Some(cached_hash) = current.schemas_hash else {
            // Статический реестр, переданный через `KafkaPullEngine::new`, не перезаписываем.
            return Ok((self.decoders.load_full(), snapshot));
        };
        let next_hash = schemas_content_hash(&snapshot.schemas.schemas);
        if next_hash == cached_hash {
            return Ok((self.decoders.load_full(), snapshot));
        }
        let schemas = snapshot.schemas.clone();
        let sr_stats = self.sr_stats.clone();
        let decoders = tokio::task::spawn_blocking(move || compile_pipeline_decoders(&schemas))
            .await
            .map_err(|err| {
                KafkaSourceError::Broker(format!("задача компиляции схем Kafka прервана: {err}"))
            })?
            .map_err(|err| {
                KafkaSourceError::Broker(format!(
                    "компиляция обновлённых схем Kafka (поколение {}): {err}",
                    snapshot.generation
                ))
            })?;
        let remote = Arc::new(RemoteDecoderCache::new(
            self.sr_config
                .as_ref()
                .map_or(1_024, |cfg| cfg.decoder_cache_max_entries),
            sr_stats,
        ));
        let registry = Arc::new(DecoderRegistry {
            schemas_hash: Some(next_hash),
            decoders,
            remote,
        });
        self.decoders.store(Arc::clone(&registry));
        self.stats
            .schema_reloads_total
            .fetch_add(1, Ordering::Relaxed);
        tracing::info!(
            generation = %snapshot.generation,
            hash = %snapshot.bundle_hash,
            "реестр декодеров схем Kafka обновлён без перезапуска consumer group"
        );
        Ok((registry, snapshot))
    }

    async fn flush_group(
        &self,
        assignment: &KafkaAssignment,
        ctx: &BatchContext<'_>,
        schema_id: SchemaId,
        group: &[DecodedRecord<'_>],
        memory_tracker: Option<&MemoryCommitTracker>,
    ) -> Result<GroupPersist, KafkaSourceError> {
        let BatchContext {
            stream,
            target,
            snapshot,
            process_span,
        } = *ctx;
        let memory_mode = self.is_memory_route();
        // Для memory-маршрута дисковый `kafka_dedup.log` не открывается, не читается и не пишется:
        // единственный источник истины об offsets — коммит на брокере после CH/durable DLQ.
        if !memory_mode {
            self.ensure_offset_index().await?;
        }
        let pending_indices: Vec<usize> = if memory_mode {
            (0..group.len()).collect()
        } else {
            let mut keys: HashMap<&KafkaPartition, OffsetKey> = HashMap::new();
            let candidates: Vec<(usize, OffsetKey, i64)> = group
                .iter()
                .enumerate()
                .map(|(idx, item)| {
                    let key = keys
                        .entry(&item.record.partition)
                        .or_insert_with(|| OffsetKey {
                            group_id: self.config.group_id.clone(),
                            partition: item.record.partition.clone(),
                        });
                    (idx, key.clone(), item.record.offset.0)
                })
                .collect();
            let slot = Arc::clone(&self.offsets);
            tokio::task::spawn_blocking(move || -> Result<Vec<usize>, KafkaSourceError> {
                let mut guard = slot
                    .lock()
                    .map_err(|_| Self::journal_err("блокировка индекса повреждена"))?;
                let index = guard
                    .as_mut()
                    .ok_or_else(|| Self::journal_err("индекс не инициализирован"))?;
                index
                    .refresh()
                    .map_err(|err| Self::journal_err(err.to_string()))?;
                Ok(candidates
                    .into_iter()
                    .filter(|(_, key, offset)| !index.contains(key, *offset))
                    .map(|(idx, _, _)| idx)
                    .collect())
            })
            .await
            .map_err(|err| Self::journal_err(err.to_string()))??
        };
        let skipped = group.len() - pending_indices.len();
        if skipped > 0 {
            self.stats
                .deduplicated_records_total
                .fetch_add(skipped as u64, Ordering::Relaxed);
        }
        if pending_indices.is_empty() {
            return Ok(GroupPersist::DiskDurable);
        }
        let pending: Vec<DecodedRecord<'_>> = pending_indices
            .into_iter()
            .map(|idx| group[idx].clone())
            .collect();
        let group = pending.as_slice();

        let schema = group[0].batch.schema();
        let batches: Vec<RecordBatch> = group.iter().map(|item| item.batch.clone()).collect();
        let merged = concat_batches(&schema, &batches).map_err(|err| {
            KafkaSourceError::Broker(format!("ошибка объединения Arrow-батчей: {err}"))
        })?;
        let payload = encode_arrow_ipc(&merged).map_err(|err| {
            KafkaSourceError::Broker(format!("ошибка кодирования Arrow IPC: {err}"))
        })?;

        let mut dedup_material = Vec::with_capacity(64 + group.len() * 12);
        dedup_material.extend_from_slice(self.config.group_id.as_bytes());
        dedup_material.extend_from_slice(&schema_id.0.to_be_bytes());
        for item in group {
            dedup_material.extend_from_slice(item.record.partition.topic.as_bytes());
            dedup_material.extend_from_slice(&item.record.partition.partition.to_be_bytes());
            dedup_material.extend_from_slice(&item.record.offset.0.to_be_bytes());
        }
        let batch_id = BatchId::from_dedup_key(&dedup_material);

        let metadata = BatchMetadata {
            batch_id,
            bundle_hash: BundleHash::ZERO,
            schema_id,
            schema_generation: Generation::INITIAL,
            route_generation: Generation::INITIAL,
            stream: stream.to_owned(),
            target: *target,
            format: PayloadFormat::ArrowIpc,
            compression: Compression::None,
            row_count: merged.num_rows() as u64,
            uncompressed_bytes: payload.len() as u64,
            created_at_unix_ms: unix_time_ms(),
            pinned_route: None,
        };

        let partitions: Vec<KafkaPartition> = group
            .iter()
            .map(|item| item.record.partition.clone())
            .collect::<std::collections::HashSet<_>>()
            .into_iter()
            .collect();

        // Регистрируем offsets в трекере ДО append в RAM: иначе быстрый DeliveryLoop мог бы
        // доставить кадр (`mark_delivered` -> listener) до регистрации, и событие потерялось бы,
        // а предварительная регистрация после доставки заклинивала watermark навсегда.
        let group_offsets: Vec<(KafkaPartition, i64)> = if memory_mode {
            group
                .iter()
                .map(|item| (item.record.partition.clone(), item.record.offset.0))
                .collect()
        } else {
            Vec::new()
        };
        if memory_mode && let Some(tracker) = memory_tracker {
            tracker.register_batch(batch_id, &group_offsets);
        }

        loop {
            if self.cancel.is_cancelled() {
                return Err(KafkaSourceError::Stopped);
            }
            match self
                .ingress
                .submit_with_snapshot_and_trace(
                    snapshot,
                    metadata.clone(),
                    payload.clone(),
                    Some(process_span),
                )
                .await
            {
                Ok(ack) => {
                    if !memory_mode {
                        if ack.deduplicated {
                            // Повторная вставка не пишет кадр и не делает fdatasync: если исходная
                            // запись была Relaxed, перед commit гарантируем fsync активного сегмента.
                            self.flush_wal_with_retry().await?;
                        }
                        self.mark_group_durable(group).await?;
                    }
                    self.stats.batches_total.fetch_add(1, Ordering::Relaxed);
                    if memory_mode {
                        // `DuplicateBatch` возвращается ТОЛЬКО из `by_batch_id` (Pending): на момент
                        // append оригинал ещё Pending, значит его последующий Delivered/DlqPersisted
                        // произойдёт ПОСЛЕ нашей предварительной register_batch до append и придёт
                        // через listener (DlqPersisted — только после durable записи на диск).
                        // Ручной register_resolved здесь запрещён: для RAM-DLQ он снимал бы offsets
                        // раньше записи DLQ на диск.
                        return Ok(GroupPersist::MemoryBatch);
                    }
                    return Ok(GroupPersist::DiskDurable);
                }
                Err(IngestError::Backpressure { .. }) => {
                    self.stats
                        .backpressure_total
                        .fetch_add(1, Ordering::Relaxed);
                    if !partitions.is_empty() {
                        let _ = self.source.pause(assignment, &partitions).await;
                    }
                    self.sleep_retry().await;
                    if !partitions.is_empty() {
                        let _ = self.source.resume(assignment, &partitions).await;
                    }
                }
                Err(IngestError::Invalid(message)) => {
                    self.write_batch_dlq(
                        metadata,
                        payload,
                        "ingest_rejected",
                        message,
                        process_span.context(),
                    )
                    .await?;
                    // Группа целиком в дисковом DLQ (минуя RAM): её offsets уже durable.
                    return Ok(GroupPersist::DiskDurable);
                }
                Err(IngestError::Unavailable) => {
                    // Транзиентный `Unavailable` (например микрогонка `DuplicateBatch`/`lookup_batch`
                    // или временная недоступность стора) НИКОГДА не должен превращаться в `Stopped`
                    // и фатальный `kafka_exit` всего агента. Идём по штатному retry/backoff пути
                    // (offset не коммитится до доставки группы). При cancel цикл выше выходит в
                    // `Err(Stopped)`, который `run()` на отмене отдаёт как `Ok(())`.
                    tracing::warn!(
                        "ingress временно недоступен (Unavailable) при записи Kafka-батча — повтор с backoff"
                    );
                    self.stats
                        .backpressure_total
                        .fetch_add(1, Ordering::Relaxed);
                    if !partitions.is_empty() {
                        let _ = self.source.pause(assignment, &partitions).await;
                    }
                    self.sleep_retry().await;
                    if !partitions.is_empty() {
                        let _ = self.source.resume(assignment, &partitions).await;
                    }
                }
                Err(err) => {
                    tracing::warn!(%err, "временная ошибка записи Kafka-батча в WAL");
                    self.sleep_retry().await;
                }
            }
        }
    }

    /// Сбрасывает диапазоны `kafka_dedup.log` для отозванных партиций перед освобождением назначения.
    ///
    /// Отзыв/переназначение возвращает чтение к committed offset брокера; записанные ранее в WAL
    /// покрытые диапазоны могут уже не соответствовать содержимому лога после усечения хвоста
    /// при жёстком падении брокера. Незакоммиченный хвост при перечитывании просто попадёт в WAL
    /// повторно (идентичные микробатчи погасит `batch_id`-дедуп WAL), зато новые записи под
    /// переиспользованными offsets никогда не будут молча пропущены до commit.
    async fn forget_revoked_dedup(
        &self,
        partitions: &[KafkaPartition],
    ) -> Result<(), KafkaSourceError> {
        if partitions.is_empty() {
            return Ok(());
        }
        self.ensure_offset_index().await?;
        let keys: Vec<OffsetKey> = partitions
            .iter()
            .map(|partition| OffsetKey {
                group_id: self.config.group_id.clone(),
                partition: partition.clone(),
            })
            .collect();
        let slot = Arc::clone(&self.offsets);
        tokio::task::spawn_blocking(move || -> Result<(), KafkaSourceError> {
            let mut guard = slot
                .lock()
                .map_err(|_| Self::journal_err("блокировка индекса повреждена"))?;
            let index = guard
                .as_mut()
                .ok_or_else(|| Self::journal_err("индекс не инициализирован"))?;
            index
                .forget_partitions(&keys)
                .map_err(|err| Self::journal_err(err.to_string()))
        })
        .await
        .map_err(|err| Self::journal_err(err.to_string()))?
    }

    fn journal_err(message: impl Into<String>) -> KafkaSourceError {
        KafkaSourceError::Broker(format!("журнал дедупликации Kafka: {}", message.into()))
    }

    async fn ensure_offset_index(&self) -> Result<(), KafkaSourceError> {
        {
            let guard = self
                .offsets
                .lock()
                .map_err(|_| Self::journal_err("блокировка индекса повреждена"))?;
            if guard.is_some() {
                return Ok(());
            }
        }
        let dir = self.outbox.dir().to_path_buf();
        // `sync_writes` индекса offsets остаётся привязанным к глобальному `kafka_pull.durability`:
        // если индекс синкается строже WAL маршрута — он только надёжнее; если глобальный `Relaxed`
        // делает индекс несинхронным, а маршрут переопределён в `GroupSync`, то потеря записи индекса
        // при сбое питания лишь повторно прочитает уже durable в WAL кадр, а дедуп `batch_id` в WAL/CH
        // устранит повтор (потери записи нет). Коммит offset происходит только после durable-ACK WAL.
        let sync_writes = self.config.durability == Durability::GroupSync;
        let slot = Arc::clone(&self.offsets);
        tokio::task::spawn_blocking(move || -> Result<(), KafkaSourceError> {
            let index = KafkaOffsetIndex::open(&dir, sync_writes)
                .map_err(|err| Self::journal_err(err.to_string()))?;
            let mut guard = slot
                .lock()
                .map_err(|_| Self::journal_err("блокировка индекса повреждена"))?;
            if guard.is_none() {
                *guard = Some(index);
            }
            Ok(())
        })
        .await
        .map_err(|err| Self::journal_err(err.to_string()))?
    }

    async fn mark_group_durable(
        &self,
        group: &[DecodedRecord<'_>],
    ) -> Result<(), KafkaSourceError> {
        let mut by_partition: HashMap<&KafkaPartition, Vec<i64>> = HashMap::new();
        for item in group {
            by_partition
                .entry(&item.record.partition)
                .or_default()
                .push(item.record.offset.0);
        }
        let mut updates = Vec::with_capacity(by_partition.len());
        for (partition, mut offsets) in by_partition {
            offsets.sort_unstable();
            offsets.dedup();
            let key = OffsetKey {
                group_id: self.config.group_id.clone(),
                partition: partition.clone(),
            };
            let mut start = offsets[0];
            let mut end = start + 1;
            for &offset in &offsets[1..] {
                if offset == end {
                    end += 1;
                } else {
                    updates.push((key.clone(), start, end));
                    start = offset;
                    end = offset + 1;
                }
            }
            updates.push((key, start, end));
        }
        let slot = Arc::clone(&self.offsets);
        tokio::task::spawn_blocking(move || -> Result<(), KafkaSourceError> {
            let mut guard = slot
                .lock()
                .map_err(|_| Self::journal_err("блокировка индекса повреждена"))?;
            let index = guard
                .as_mut()
                .ok_or_else(|| Self::journal_err("индекс не инициализирован"))?;
            index
                .mark_durable_batch(updates)
                .map_err(|err| Self::journal_err(err.to_string()))
        })
        .await
        .map_err(|err| Self::journal_err(err.to_string()))?
    }

    async fn write_batch_dlq(
        &self,
        mut metadata: BatchMetadata,
        payload: Bytes,
        category: &str,
        message: String,
        trace_context: Option<rouse_core::TraceContext>,
    ) -> Result<(), KafkaSourceError> {
        metadata.format = PayloadFormat::RawBytes;
        let reason = DlqReason {
            category: category.to_owned(),
            http_status: None,
            clickhouse_code: None,
            message,
        };
        self.append_dlq_with_retry(metadata, payload, reason, trace_context)
            .await?;
        self.stats.poison_dlq_total.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }

    async fn write_poison(
        &self,
        record: &KafkaRecord,
        schema_id: Option<SchemaId>,
        message: String,
    ) -> Result<(), KafkaSourceError> {
        let mut batch_id_material = Vec::with_capacity(64);
        batch_id_material.extend_from_slice(self.config.group_id.as_bytes());
        batch_id_material.extend_from_slice(record.partition.topic.as_bytes());
        batch_id_material.extend_from_slice(&record.partition.partition.to_be_bytes());
        batch_id_material.extend_from_slice(&record.offset.0.to_be_bytes());
        let batch_id = BatchId::from_dedup_key(&batch_id_material);
        let metadata = BatchMetadata {
            batch_id,
            bundle_hash: BundleHash::ZERO,
            schema_id: schema_id.unwrap_or(self.config.schema_id),
            schema_generation: Generation::INITIAL,
            route_generation: Generation::INITIAL,
            stream: format!("kafka.{}", record.partition.topic),
            target: rouse_core::RouteTarget::DefaultPool,
            format: PayloadFormat::RawBytes,
            compression: Compression::None,
            row_count: 1,
            uncompressed_bytes: record.payload.len() as u64,
            created_at_unix_ms: unix_time_ms(),
            pinned_route: None,
        };
        let reason = DlqReason {
            category: "poison_record".to_owned(),
            http_status: None,
            clickhouse_code: None,
            message,
        };
        self.append_dlq_with_retry(
            metadata,
            record.payload.clone(),
            reason,
            trace::extract_record_context(record),
        )
        .await?;
        self.stats.poison_dlq_total.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }

    async fn append_dlq_with_retry(
        &self,
        metadata: BatchMetadata,
        payload: Bytes,
        reason: DlqReason,
        trace_context: Option<rouse_core::TraceContext>,
    ) -> Result<(), KafkaSourceError> {
        #[cfg(not(feature = "otel"))]
        let _ = trace_context;
        loop {
            if self.cancel.is_cancelled() {
                return Err(KafkaSourceError::Stopped);
            }
            match self
                .outbox
                .append_dlq(
                    NewOutboxEntry {
                        metadata: metadata.clone(),
                        payload: payload.clone(),
                        durability: self.wal_dlq_durability(),
                        table_quota: rouse_store::TableQuota::default(),
                        #[cfg(feature = "otel")]
                        trace_context: trace_context.clone(),
                        columns: Vec::new(),
                        body_kind: rouse_store::BodyKind::default(),
                    },
                    reason.clone(),
                )
                .await
            {
                Ok(_) => {
                    #[cfg(test)]
                    {
                        let hook = self.after_dlq_append_hook.lock().unwrap().take();
                        if let Some(hook) = hook {
                            hook().await;
                        }
                    }
                    return Ok(());
                }
                Err(rouse_store::OutboxError::DuplicateBatch(_)) => {
                    // Повтор после рестарта: запись уже в WAL/DLQ, повторяем mark_dlq идемпотентно.
                    match self
                        .outbox
                        .mark_dlq(metadata.batch_id, reason.clone())
                        .await
                    {
                        Ok(()) => return Ok(()),
                        Err(rouse_store::OutboxError::UnknownBatch(_)) => {
                            self.sleep_retry().await;
                        }
                        Err(err) => {
                            tracing::warn!(%err, "ошибка повторной фиксации DLQ в WAL");
                            self.sleep_retry().await;
                        }
                    }
                }
                Err(rouse_store::OutboxError::StorageFull { .. }) => {
                    self.stats
                        .backpressure_total
                        .fetch_add(1, Ordering::Relaxed);
                    self.sleep_retry().await;
                }
                Err(rouse_store::OutboxError::Stopped) => return Err(KafkaSourceError::Stopped),
                Err(err) => {
                    tracing::warn!(%err, "временная ошибка записи poison-записи в DLQ");
                    self.sleep_retry().await;
                }
            }
        }
    }

    async fn commit_records(
        &self,
        assignment: &KafkaAssignment,
        records: &[KafkaRecord],
        commit_links: &KafkaCommitLinks,
    ) -> Result<(), KafkaSourceError> {
        let mut max_offsets: std::collections::HashMap<KafkaPartition, KafkaOffset> =
            std::collections::HashMap::new();
        for record in records {
            let entry = max_offsets
                .entry(record.partition.clone())
                .or_insert(record.offset);
            if record.offset > *entry {
                *entry = record.offset;
            }
        }
        let mut commits = Vec::with_capacity(max_offsets.len());
        for (partition, offset) in max_offsets {
            commits.push(KafkaCommitOffset::after_record(partition, offset)?);
        }
        // Ограниченный бюджет попыток, как и у memory-маршрута: при 40-секундном outage брокера
        // нельзя держать цикл событий в бесконечном ретрае commit — иначе `Revoked`/`Assigned`
        // застревают в `event_tx`. Незакоммиченные offsets уже durably записаны в WAL/DLQ и
        // будут перечитаны (дедуп по `kafka_dedup.log` не даст повторной записи в WAL), а commit
        // любой следующей порции этой партиции продвинет позицию на брокере за обе.
        const MAX_COMMIT_ATTEMPTS: u32 = 3;
        for attempt in 0..MAX_COMMIT_ATTEMPTS {
            if self.cancel.is_cancelled() {
                return Err(KafkaSourceError::Stopped);
            }
            match self.source.commit_offsets(assignment, &commits).await {
                Ok(()) => {
                    // Спан создаётся строго после успешного commit offsets; ошибки/переполнение
                    // очереди экспорта OTel не влияют на подтверждение смещений.
                    trace::finish_commit_span(records, commit_links);
                    return Ok(());
                }
                Err(KafkaSourceError::Stopped) => return Err(KafkaSourceError::Stopped),
                Err(err) if is_terminal_commit_error(&err) => {
                    if let KafkaSourceError::StaleGeneration { active, candidate } = err {
                        self.stats
                            .stale_generation_total
                            .fetch_add(1, Ordering::Relaxed);
                        tracing::warn!(
                            active,
                            candidate,
                            "commit offsets отклонён по fencing после rebalance"
                        );
                    } else {
                        tracing::info!(
                            %err,
                            "commit прерван отзывом партиций: возвращаемся к циклу событий"
                        );
                    }
                    return Ok(());
                }
                Err(err) => {
                    tracing::warn!(%err, attempt, "временная ошибка ручного commit offsets Kafka");
                    if attempt + 1 < MAX_COMMIT_ATTEMPTS {
                        let delay = self
                            .config
                            .retry_backoff
                            .min(Duration::from_millis(50))
                            .max(Duration::from_millis(5));
                        tokio::select! {
                            _ = self.cancel.cancelled() => return Err(KafkaSourceError::Stopped),
                            _ = tokio::time::sleep(delay) => {}
                        }
                    }
                }
            }
        }
        Ok(())
    }

    async fn flush_wal_with_retry(&self) -> Result<(), KafkaSourceError> {
        loop {
            if self.cancel.is_cancelled() {
                return Err(KafkaSourceError::Stopped);
            }
            match self.outbox.flush().await {
                Ok(()) => {
                    #[cfg(test)]
                    self.flushes_before_commit.fetch_add(1, Ordering::Relaxed);
                    return Ok(());
                }
                Err(rouse_store::OutboxError::Stopped) => return Err(KafkaSourceError::Stopped),
                Err(err) => {
                    tracing::warn!(%err, "временная ошибка fsync WAL перед commit offsets");
                    self.sleep_retry().await;
                }
            }
        }
    }

    async fn sleep_retry(&self) {
        tokio::select! {
            _ = self.cancel.cancelled() => {}
            _ = tokio::time::sleep(self.config.retry_backoff) => {}
        }
    }
}

enum GroupPersist {
    /// Батч записан в `InMemoryOutbox` (или найден в нём как `DuplicateBatch`) — ждёт CH.
    MemoryBatch,
    /// Данные уже на диске (обычный WAL, дисковый DLQ или существующий индекс offsets).
    DiskDurable,
}

#[derive(Clone, Copy)]
struct BatchContext<'a> {
    stream: &'a str,
    target: &'a RouteTarget,
    snapshot: &'a RuntimeSnapshot,
    process_span: &'a OtelSpan,
}

#[derive(Clone)]
struct DecodedRecord<'a> {
    batch: RecordBatch,
    record: &'a KafkaRecord,
}

type DecodedBatch<'a> = (
    BTreeMap<DecoderGroupKey, Vec<DecodedRecord<'a>>>,
    Vec<(&'a KafkaRecord, Option<SchemaId>, String)>,
);

#[derive(Debug, thiserror::Error)]
enum RegistryBatchError {
    #[error("{0}")]
    Temporary(SchemaRegistryError),
    #[error("{0}")]
    Fatal(SchemaRegistryError),
}

impl From<SchemaRegistryError> for RegistryBatchError {
    fn from(err: SchemaRegistryError) -> Self {
        // В `RemoteDecodeError::Registry` попадают только Temporary и Fatal.
        debug_assert!(err.is_temporary() || err.is_fatal());
        if err.is_temporary() {
            Self::Temporary(err)
        } else {
            Self::Fatal(err)
        }
    }
}

enum RemoteDecodeError {
    Registry(SchemaRegistryError),
    Poison(String),
}

impl From<SchemaRegistryError> for RemoteDecodeError {
    fn from(err: SchemaRegistryError) -> Self {
        // NotFound (включая 404 reference) и InvalidSchema (включая лимиты/циклы references)
        // переводят только записи данного schema ID в poison-DLQ, не останавливая engine.
        if err.is_temporary() || err.is_fatal() {
            Self::Registry(err)
        } else {
            debug_assert!(err.is_not_found() || err.is_invalid_schema());
            Self::Poison(err.to_string())
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
struct DecoderGroupKey {
    schema_id: SchemaId,
    /// Идентификатор локального шаблона mapping, выбранного для данного subject.
    mapping_id: SchemaId,
    /// Пустая строка для Avro/JSON и custom-декодеров; полное имя message для Protobuf.
    message_key: String,
}

impl DecoderGroupKey {
    fn with_message_key(&self, message_key: String) -> Self {
        if message_key.is_empty() {
            self.clone()
        } else {
            Self {
                schema_id: self.schema_id,
                mapping_id: self.mapping_id,
                message_key,
            }
        }
    }
}

/// Унифицированный декодер локальной схемы снапшота.
#[derive(Clone)]
enum PipelineDecoder {
    Custom(Arc<dyn KafkaRecordDecoder>),
    Json(Arc<JsonCompiledSchema>),
    Avro(Arc<AvroCompiledSchema>),
    Protobuf {
        schema: Arc<ProtobufCompiledSchema>,
        /// Полное имя сообщения или вычисленный subject (`<topic>-<message>`) из снапшота.
        subject: String,
    },
}

impl KafkaRecordDecoder for PipelineDecoder {
    fn decode_record(&self, payload: &[u8]) -> Result<RecordBatch, String> {
        match self {
            Self::Custom(decoder) => decoder.decode_record(payload),
            Self::Json(schema) => schema.decode_arrow(payload).map_err(|err| err.to_string()),
            Self::Avro(schema) => schema.decode_arrow(payload).map_err(|err| err.to_string()),
            Self::Protobuf { schema, .. } => {
                schema.decode_arrow(payload).map_err(|err| err.to_string())
            }
        }
    }
}

impl PipelineDecoder {
    fn decode_framed(
        &self,
        remainder: &[u8],
        topic: &str,
        sr_cfg: Option<&KafkaSchemaRegistryConfig>,
    ) -> Result<(RecordBatch, String), String> {
        match self {
            Self::Custom(decoder) => decoder
                .decode_record(remainder)
                .map(|batch| (batch, String::new())),
            Self::Json(schema) => schema
                .decode_arrow(remainder)
                .map(|batch| (batch, String::new()))
                .map_err(|err| format!("ошибка схемы/декодирования: {err}")),
            Self::Avro(schema) => schema
                .decode_datum_arrow(remainder)
                .map(|batch| (batch, String::new()))
                .map_err(|err| format!("ошибка схемы/декодирования: {err}")),
            Self::Protobuf { schema, subject } => {
                let (batch, full_name) = schema
                    .decode_confluent_remainder_arrow(remainder)
                    .map_err(|err| format!("ошибка схемы/декодирования: {err}"))?;
                if let Some(cfg) = sr_cfg {
                    let expected = derive_subject(topic, cfg, Some(&full_name))?;
                    if !subject.is_empty() && subject != &expected && subject != &full_name {
                        return Err(format!(
                            "no_mapping: сообщение {full_name} не соответствует subject {subject:?} локальной схемы"
                        ));
                    }
                }
                Ok((batch, full_name))
            }
        }
    }
}

/// Ограниченный кэш скомпилированных remote-декодеров текущего `schemas_hash`.
///
/// Чтение идёт через `ArcSwap` без блокировок; LRU используется только при установке записи.
struct RemoteDecoderCache {
    entries: ArcSwap<std::collections::HashMap<DecoderGroupKey, Arc<RemoteDecoder>>>,
    lru: std::sync::Mutex<LruCache<DecoderGroupKey, ()>>,
    max_entries: usize,
    stats: Option<Arc<SchemaRegistryStats>>,
}

impl RemoteDecoderCache {
    fn new(max_entries: usize, stats: Option<Arc<SchemaRegistryStats>>) -> Self {
        Self {
            entries: ArcSwap::from_pointee(std::collections::HashMap::new()),
            lru: std::sync::Mutex::new(LruCache::unbounded()),
            max_entries: max_entries.max(1),
            stats,
        }
    }

    fn get(&self, key: &DecoderGroupKey) -> Option<Arc<RemoteDecoder>> {
        let found = self.entries.load().get(key).cloned();
        if let Some(stats) = &self.stats {
            if found.is_some() {
                stats.record_cache_hit(SchemaRegistryCache::Decoder);
            } else {
                stats.record_cache_miss(SchemaRegistryCache::Decoder);
            }
        }
        found
    }

    fn insert(&self, key: DecoderGroupKey, decoder: Arc<RemoteDecoder>) {
        let mut lru = self
            .lru
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let mut next = self.entries.load_full().as_ref().clone();
        let evicted = if !lru.contains(&key) && lru.len() >= self.max_entries {
            lru.pop_lru().map(|(old_key, ())| {
                next.remove(&old_key);
            })
        } else {
            None
        };
        next.insert(key.clone(), decoder);
        lru.put(key, ());
        let len = next.len() as u64;
        self.entries.store(Arc::new(next));
        if let Some(stats) = &self.stats {
            if evicted.is_some() {
                stats.record_cache_evictions(SchemaRegistryCache::Decoder, 1);
            }
            stats.set_cache_entries(SchemaRegistryCache::Decoder, len);
        }
    }
}

/// Скомпилированные декодеры схем для конкретного содержимого схем конфигурации.
struct DecoderRegistry {
    /// Хеш содержимого схем (`None` для статического реестра, переданного в `KafkaPullEngine::new`).
    schemas_hash: Option<BundleHash>,
    decoders: HashMap<SchemaId, PipelineDecoder>,
    remote: Arc<RemoteDecoderCache>,
}

struct ResolvedWire<'a> {
    schema_id: SchemaId,
    framed_remainder: Option<&'a [u8]>,
}

#[derive(Debug, thiserror::Error)]
enum WireResolutionError {
    #[error("ошибка Confluent framing ({reason}): {message}")]
    Confluent {
        reason: &'static str,
        message: String,
    },
    #[error("{0}")]
    Header(String),
}

impl WireResolutionError {
    fn metric_reason(&self) -> Option<WireDecodeErrorReason> {
        let Self::Confluent { reason, .. } = self else {
            return None;
        };
        Some(match *reason {
            "short_header" => WireDecodeErrorReason::ShortHeader,
            "bad_magic" => WireDecodeErrorReason::BadMagic,
            "invalid_schema_id" => WireDecodeErrorReason::InvalidSchemaId,
            _ => WireDecodeErrorReason::InvalidMessageIndexes,
        })
    }
}

fn trailing_bytes_reason(message: &str) -> Option<WireDecodeErrorReason> {
    message
        .contains("лишние байты после одиночного сообщения")
        .then_some(WireDecodeErrorReason::TrailingBytes)
}

fn resolve_record_schema<'a>(
    record: &'a KafkaRecord,
    mode: KafkaSchemaWireFormat,
    header_name: &str,
    default_id: SchemaId,
) -> Result<ResolvedWire<'a>, (Option<SchemaId>, WireResolutionError)> {
    if mode != KafkaSchemaWireFormat::Off && record.payload.first() == Some(&0x00) {
        let (id, remainder) = parse_confluent_header(&record.payload).map_err(|err| {
            let reason = err.reason();
            (
                None,
                WireResolutionError::Confluent {
                    reason,
                    message: err.to_string(),
                },
            )
        })?;
        return Ok(ResolvedWire {
            schema_id: SchemaId(u64::from(id)),
            framed_remainder: Some(remainder),
        });
    }
    if mode == KafkaSchemaWireFormat::Required {
        let err = if record.payload.len() < CONFLUENT_HEADER_LEN {
            ConfluentWireError::ShortHeader
        } else {
            ConfluentWireError::BadMagic
        };
        let reason = err.reason();
        return Err((
            None,
            WireResolutionError::Confluent {
                reason,
                message: err.to_string(),
            },
        ));
    }
    let schema_id = record_schema_id(record, header_name, default_id)
        .map_err(|msg| (None, WireResolutionError::Header(msg)))?;
    Ok(ResolvedWire {
        schema_id,
        framed_remainder: None,
    })
}

impl<S: KafkaSource> KafkaPullEngine<S> {
    async fn resolve_remote_decoder(
        &self,
        decoders: &DecoderRegistry,
        snapshot: &RuntimeSnapshot,
        record: &KafkaRecord,
        schema_id: SchemaId,
        framed_remainder: Option<&[u8]>,
    ) -> Result<(RemoteDecoder, DecoderGroupKey), RemoteDecodeError> {
        let (Some(registry), Some(sr_cfg)) = (&self.registry, &self.sr_config) else {
            return Err(RemoteDecodeError::Poison(format!(
                "неизвестная схема {}",
                schema_id.0
            )));
        };
        let id_u32 = u32::try_from(schema_id.0).map_err(|_| {
            if let Some(stats) = &self.sr_stats {
                stats.record_unknown_schema();
            }
            RemoteDecodeError::Poison(format!("неизвестная схема {}", schema_id.0))
        })?;
        let remote_schema = registry.schema_by_id(id_u32).await.map_err(|err| {
            if err.is_not_found()
                && let Some(stats) = &self.sr_stats
            {
                stats.record_unknown_schema();
            }
            RemoteDecodeError::from(err)
        })?;

        let indexes = if remote_schema.format == SchemaFormat::Protobuf {
            if let Some(remainder) = framed_remainder {
                let (indexes, _) = parse_protobuf_message_indexes(remainder).map_err(|err| {
                    if let Some(stats) = &self.sr_stats {
                        stats
                            .record_wire_decode_error(WireDecodeErrorReason::InvalidMessageIndexes);
                    }
                    RemoteDecodeError::Poison(format!("некорректные индексы Protobuf: {err}"))
                })?;
                Some(indexes)
            } else {
                None
            }
        } else {
            None
        };

        let references = if remote_schema.references.is_empty() {
            Vec::new()
        } else {
            registry.resolve_references(&remote_schema).await?
        };
        let record_name = match remote_schema.format {
            SchemaFormat::Protobuf => {
                let root_definition = remote_schema.definition.clone();
                let refs_for_name = references.clone();
                let idx = indexes.clone();
                Some(
                    tokio::task::spawn_blocking(move || {
                        resolve_registry_message_name(
                            &root_definition,
                            &refs_for_name,
                            idx.as_deref(),
                        )
                    })
                    .await
                    .map_err(|err| {
                        RemoteDecodeError::Poison(format!(
                            "задача разбора Protobuf прервана: {err}"
                        ))
                    })?
                    .map_err(|err| {
                        RemoteDecodeError::Poison(format!("invalid_message_indexes: {err}"))
                    })?,
                )
            }
            SchemaFormat::Avro => avro_record_name(&remote_schema.definition),
            SchemaFormat::JsonSchema => json_record_name(&remote_schema.definition),
        };

        let template = select_mapping_template(
            snapshot,
            record,
            &remote_schema,
            sr_cfg,
            record_name.as_deref(),
        )
        .map_err(|reason| {
            if reason.starts_with("no_mapping")
                && let Some(stats) = &self.sr_stats
            {
                stats.record_unknown_schema();
            }
            RemoteDecodeError::Poison(reason)
        })?;
        // Ключ кэша включает конкретный шаблон mapping: один global ID в разных topics/subjects
        // может требовать разные колонки. Для Avro/JSON `message_key` всегда пустой — как при
        // вставке (`RemoteDecoder::message_key`), так и при локальной группировке WAL.
        let cache_key = DecoderGroupKey {
            schema_id,
            mapping_id: template.id,
            message_key: match remote_schema.format {
                SchemaFormat::Protobuf => record_name.clone().unwrap_or_default(),
                SchemaFormat::JsonSchema | SchemaFormat::Avro => String::new(),
            },
        };
        if let Some(cached) = decoders.remote.get(&cache_key) {
            return Ok((cached.as_ref().clone(), cache_key));
        }

        let derived_subject =
            derive_subject(&record.partition.topic, sr_cfg, record_name.as_deref())
                .map_err(RemoteDecodeError::Poison)?;
        let temp_def = SchemaDefinition {
            id: schema_id,
            generation: snapshot.generation,
            format: remote_schema.format,
            subject: remote_schema
                .subject
                .as_ref()
                .map_or(derived_subject, |s| s.to_string()),
            version: remote_schema.version.unwrap_or(0),
            definition: remote_schema.definition.to_string(),
            columns: template.columns.clone(),
        };
        let decoder = tokio::task::spawn_blocking(move || {
            compile_remote_decoder(temp_def, references, indexes)
        })
        .await
        .map_err(|err| {
            RemoteDecodeError::Poison(format!("задача компиляции remote-схемы прервана: {err}"))
        })?
        .map_err(|err| RemoteDecodeError::Poison(format!("invalid_mapping: {err}")))?;
        let decoder = Arc::new(decoder);
        let actual_key = DecoderGroupKey {
            schema_id,
            mapping_id: template.id,
            message_key: decoder.message_key().to_owned(),
        };
        debug_assert_eq!(cache_key, actual_key);
        decoders
            .remote
            .insert(actual_key.clone(), Arc::clone(&decoder));
        Ok((decoder.as_ref().clone(), actual_key))
    }
}

fn decode_local_framed(
    decoder: &PipelineDecoder,
    remainder: &[u8],
    topic: &str,
    sr_cfg: Option<&KafkaSchemaRegistryConfig>,
) -> Result<(RecordBatch, String), RemoteDecodeError> {
    decoder
        .decode_framed(remainder, topic, sr_cfg)
        .map_err(RemoteDecodeError::Poison)
}

fn decode_remote_framed(
    decoder: &RemoteDecoder,
    remainder: &[u8],
) -> Result<RecordBatch, RemoteDecodeError> {
    decoder
        .decode_framed(remainder)
        .map_err(|err| RemoteDecodeError::Poison(format!("ошибка схемы/декодирования: {err}")))
}

fn decode_remote_unframed(
    decoder: &RemoteDecoder,
    payload: &[u8],
) -> Result<RecordBatch, RemoteDecodeError> {
    decoder
        .decode_unframed(payload)
        .map_err(|err| RemoteDecodeError::Poison(format!("ошибка схемы/декодирования: {err}")))
}

/// Вычисляет BLAKE3-хеш полей схем, влияющих на декодирование и маппинг колонок.
///
/// Служебные `generation` в хеш не входят: при route-only или transform-only reload снапшота
/// содержимое схем не меняется, и готовый реестр декодеров переиспользуется.
fn schemas_content_hash(schemas: &BTreeMap<SchemaId, rouse_core::SchemaDefinition>) -> BundleHash {
    let mut canonical = Vec::with_capacity(schemas.len() * 128);
    for (id, def) in schemas {
        canonical.extend_from_slice(&id.0.to_be_bytes());
        canonical.push(match def.format {
            SchemaFormat::JsonSchema => 1,
            SchemaFormat::Avro => 2,
            SchemaFormat::Protobuf => 3,
        });
        canonical.extend_from_slice(&def.version.to_be_bytes());
        for text in [&def.subject, &def.definition] {
            canonical.extend_from_slice(&(text.len() as u64).to_be_bytes());
            canonical.extend_from_slice(text.as_bytes());
        }
        for col in &def.columns {
            for text in [&col.source_path, &col.ch_column, &col.ch_type] {
                canonical.extend_from_slice(&(text.len() as u64).to_be_bytes());
                canonical.extend_from_slice(text.as_bytes());
            }
            canonical.push(u8::from(col.nullable));
        }
    }
    BundleHash::compute(&canonical)
}

fn compile_pipeline_decoders(
    schemas: &rouse_core::SchemaSnapshot,
) -> Result<HashMap<SchemaId, PipelineDecoder>, rouse_codec::CodecError> {
    let mut decoders: HashMap<SchemaId, PipelineDecoder> =
        HashMap::with_capacity(schemas.schemas.len());
    for (id, definition) in &schemas.schemas {
        match definition.format {
            SchemaFormat::JsonSchema => {
                decoders.insert(
                    *id,
                    PipelineDecoder::Json(Arc::new(JsonCompiledSchema::from_definition(
                        definition,
                    )?)),
                );
            }
            SchemaFormat::Avro => {
                decoders.insert(
                    *id,
                    PipelineDecoder::Avro(Arc::new(AvroCompiledSchema::from_definition(
                        definition,
                    )?)),
                );
            }
            SchemaFormat::Protobuf => {
                let file_set = compile_registry_proto(*id, &definition.definition, &[])?;
                // При `TopicRecordName` локальный шаблон хранит вычисленный subject
                // (`<topic>-<message>`), который не является именем сообщения в дескрипторе.
                // Первое top-level сообщение служит только anchor для descriptor pool:
                // при Confluent framing исполняемое сообщение выбирается по wire-индексам.
                let decoder = ProtobufCompiledSchema::from_file_descriptor_set(
                    definition,
                    file_set.clone(),
                    &definition.subject,
                )
                .or_else(|_| {
                    ProtobufCompiledSchema::from_confluent_file_set(definition, file_set, None)
                        .map(|(decoder, _)| decoder)
                })?;
                decoders.insert(
                    *id,
                    PipelineDecoder::Protobuf {
                        schema: Arc::new(decoder),
                        subject: definition.subject.clone(),
                    },
                );
            }
        }
    }
    Ok(decoders)
}

/// Нормализует `rouse:ch_type` метаданные полей Arrow IPC без внешней схемы реестра:
/// если ключа нет — выводит `field_ch_type`, при невозможности вывода возвращает `unsupported_ch_type` poison.
fn ensure_ch_type_metadata(batch: RecordBatch) -> Result<RecordBatch, String> {
    let schema = batch.schema();
    let mut fields = Vec::with_capacity(schema.fields().len());
    for field in schema.fields() {
        let mut metadata = field.metadata().clone();
        if !metadata.contains_key(CH_TYPE_METADATA_KEY) {
            let ch_type = field_ch_type(field.as_ref())
                .map_err(|err| format!("unsupported_ch_type: поле {}: {err}", field.name()))?;
            metadata.insert(CH_TYPE_METADATA_KEY.to_owned(), ch_type.to_string());
        }
        fields.push(field.as_ref().clone().with_metadata(metadata));
    }
    let normalized =
        std::sync::Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone()));
    RecordBatch::try_new(normalized, batch.columns().to_vec())
        .map_err(|err| format!("arrow_ipc: несовместимая схема RecordBatch: {err}"))
}

/// Проекция Arrow `RecordBatch` на явный список колонок `record_columns` (в указанном порядке).
fn project_record_batch(batch: &RecordBatch, columns: &[String]) -> Result<RecordBatch, String> {
    if columns.is_empty() {
        return Err("record_columns: список колонок пуст".to_owned());
    }
    let schema = batch.schema();
    let mut fields = Vec::with_capacity(columns.len());
    let mut arrays = Vec::with_capacity(columns.len());
    for name in columns {
        let idx = schema
            .index_of(name)
            .map_err(|_| format!("record_columns: колонка {name:?} не найдена в Arrow батче"))?;
        fields.push(schema.field(idx).clone());
        arrays.push(batch.column(idx).clone());
    }
    let projected =
        std::sync::Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone()));
    RecordBatch::try_new(projected, arrays)
        .map_err(|err| format!("record_columns: ошибка проекции Arrow: {err}"))
}

/// Отпечаток схемы батча для ключа группы `concat_batches`: разные Arrow-схемы в одном топике
/// никогда не попадают в одну группу до outbox.
fn arrow_schema_fingerprint(batch: &RecordBatch) -> String {
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    for field in batch.schema().fields() {
        field.name().hash(&mut hasher);
        format!("{:?}", field.data_type()).hash(&mut hasher);
        field
            .metadata()
            .get(CH_TYPE_METADATA_KEY)
            .map(String::as_str)
            .hash(&mut hasher);
    }
    format!("{:016x}", hasher.finish())
}

fn decode_arrow_override(
    payload: &[u8],
    schema_id: SchemaId,
    columns: Option<&[String]>,
) -> Result<(RecordBatch, DecoderGroupKey), RemoteDecodeError> {
    let batch = rouse_codec::arrow::decode_arrow_ipc(payload).map_err(|err| {
        RemoteDecodeError::Poison(format!("arrow_ipc: ошибка декодирования: {err}"))
    })?;
    let batch = ensure_ch_type_metadata(batch).map_err(RemoteDecodeError::Poison)?;
    let batch = match columns {
        Some(cols) => project_record_batch(&batch, cols).map_err(RemoteDecodeError::Poison)?,
        None => batch,
    };
    let fingerprint = arrow_schema_fingerprint(&batch);
    Ok((
        batch,
        DecoderGroupKey {
            schema_id,
            mapping_id: SchemaId(0),
            message_key: format!("arrow_ipc:{fingerprint}"),
        },
    ))
}

/// Явный порядок колонок raw-строки по `ch_column` (или `source_path`) из mapping-шаблона.
fn ordered_raw_mapping(
    definition: &SchemaDefinition,
    columns: &[String],
) -> Result<SchemaDefinition, String> {
    if columns.is_empty() {
        return Err("record_columns: список колонок raw_lines пуст".to_owned());
    }
    let mut selected = Vec::with_capacity(columns.len());
    for name in columns {
        let col = definition
            .columns
            .iter()
            .find(|c| &c.ch_column == name)
            .or_else(|| definition.columns.iter().find(|c| &c.source_path == name))
            .ok_or_else(|| {
                format!(
                    "record_columns: колонка {name:?} отсутствует в mapping схемы {}",
                    definition.id.0
                )
            })?;
        selected.push(col.clone());
    }
    let mut out = definition.clone();
    out.columns = selected;
    Ok(out)
}

fn decode_raw_lines_override(
    payload: &[u8],
    schema_id: SchemaId,
    snapshot: &RuntimeSnapshot,
    columns: Option<&[String]>,
) -> Result<(RecordBatch, DecoderGroupKey), RemoteDecodeError> {
    let definition = snapshot.schemas.schemas.get(&schema_id).ok_or_else(|| {
        RemoteDecodeError::Poison(format!(
            "raw_lines: схема {} не найдена в активном снапшоте",
            schema_id.0
        ))
    })?;
    let ordered = match columns {
        Some(cols) => ordered_raw_mapping(definition, cols).map_err(RemoteDecodeError::Poison)?,
        None => definition.clone(),
    };
    let source_paths: Vec<String> = ordered
        .columns
        .iter()
        .map(|col| col.source_path.clone())
        .collect();
    let batch = decode_raw_lines_arrow(&ordered, &source_paths, ',', payload)
        .map_err(|err| RemoteDecodeError::Poison(format!("raw_lines: {err}")))?;
    Ok((
        batch,
        DecoderGroupKey {
            schema_id,
            mapping_id: schema_id,
            message_key: String::new(),
        },
    ))
}

fn record_schema_id(
    record: &KafkaRecord,
    header_name: &str,
    default_id: SchemaId,
) -> Result<SchemaId, String> {
    let mut found: Option<SchemaId> = None;
    for (key, value) in &record.headers {
        if key.eq_ignore_ascii_case(header_name) {
            let text = std::str::from_utf8(value)
                .map_err(|_| format!("заголовок {header_name} не является UTF-8"))?;
            let parsed = text
                .trim()
                .parse::<u64>()
                .map_err(|_| format!("некорректный идентификатор схемы {text:?}"))?;
            if found.is_some_and(|existing| existing != SchemaId(parsed)) {
                return Err(format!("конфликтующие значения заголовка {header_name}"));
            }
            found = Some(SchemaId(parsed));
        }
    }
    Ok(found.unwrap_or(default_id))
}

fn unix_time_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as u64)
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::sync::Mutex;
    use std::time::Duration;

    use rouse_codec::arrow::decode_arrow_ipc;
    use rouse_core::{
        ColumnMapping, Compression, PoolConfig, ReplicaConfig, RuntimeSnapshot, SchemaDefinition,
        SchemaSnapshot, ShardPolicy, StreamRoute,
    };
    use rouse_store::{OutboxCursor, ReadLimits, WalConfig};
    use tokio::sync::{Mutex as AsyncMutex, mpsc};

    use super::*;
    use crate::delivery::{DeliveryConfig, DeliveryLoop};
    use crate::egress::{Egress, EgressBatch, EgressError};
    use crate::kafka::{KafkaCommitOffset, KafkaRevocation};

    struct MockSource {
        events: AsyncMutex<mpsc::UnboundedReceiver<KafkaSourceEvent>>,
        committed: Mutex<Vec<KafkaCommitOffset>>,
        paused: Mutex<usize>,
        resumed: Mutex<usize>,
        commit_error: Mutex<Option<KafkaSourceError>>,
        commit_failures_left: std::sync::atomic::AtomicUsize,
        commit_calls: std::sync::atomic::AtomicUsize,
    }

    impl MockSource {
        fn new(events: mpsc::UnboundedReceiver<KafkaSourceEvent>) -> Self {
            Self {
                events: AsyncMutex::new(events),
                committed: Mutex::new(Vec::new()),
                paused: Mutex::new(0),
                resumed: Mutex::new(0),
                commit_error: Mutex::new(None),
                commit_failures_left: std::sync::atomic::AtomicUsize::new(0),
                commit_calls: std::sync::atomic::AtomicUsize::new(0),
            }
        }
    }

    impl KafkaSource for MockSource {
        async fn next_event(&self) -> Result<Option<KafkaSourceEvent>, KafkaSourceError> {
            Ok(self.events.lock().await.recv().await)
        }

        async fn pause(
            &self,
            assignment: &KafkaAssignment,
            _partitions: &[KafkaPartition],
        ) -> Result<(), KafkaSourceError> {
            assignment.check_generation(1)?;
            *self.paused.lock().unwrap() += 1;
            Ok(())
        }

        async fn resume(
            &self,
            assignment: &KafkaAssignment,
            _partitions: &[KafkaPartition],
        ) -> Result<(), KafkaSourceError> {
            assignment.check_generation(1)?;
            *self.resumed.lock().unwrap() += 1;
            Ok(())
        }

        async fn commit_offsets(
            &self,
            assignment: &KafkaAssignment,
            offsets: &[KafkaCommitOffset],
        ) -> Result<(), KafkaSourceError> {
            assignment.check_generation(1)?;
            self.commit_calls
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            if let Some(err) = self.commit_error.lock().unwrap().take() {
                return Err(err);
            }
            if self
                .commit_failures_left
                .load(std::sync::atomic::Ordering::Relaxed)
                > 0
            {
                self.commit_failures_left
                    .fetch_sub(1, std::sync::atomic::Ordering::Relaxed);
                return Err(KafkaSourceError::Commit(
                    "injected temporary broker commit failure".to_owned(),
                ));
            }
            self.committed.lock().unwrap().extend_from_slice(offsets);
            Ok(())
        }
    }

    fn test_store() -> Arc<SnapshotStore> {
        let mut pools = BTreeMap::new();
        pools.insert(
            "default".to_owned(),
            PoolConfig {
                replicas: vec![ReplicaConfig {
                    endpoint: "http://127.0.0.1:8123".to_owned(),
                    weight: 1,
                }],
                compression: Compression::None,
                max_in_flight: 4,
            },
        );
        let route = StreamRoute {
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
        };
        let mut streams = BTreeMap::new();
        streams.insert("db.events".to_owned(), route);
        let mut schemas = BTreeMap::new();
        schemas.insert(
            SchemaId(1),
            SchemaDefinition {
                id: SchemaId(1),
                generation: Generation::INITIAL,
                format: SchemaFormat::JsonSchema,
                subject: "events-value".to_owned(),
                version: 1,
                definition: r#"{"type":"object","required":["id","name"],"properties":{"id":{"type":"integer"},"name":{"type":"string"}}}"#.to_owned(),
                columns: vec![
                    ColumnMapping {
                        source_path: "id".to_owned(),
                        ch_column: "id".to_owned(),
                        ch_type: "UInt64".to_owned(),
                        nullable: false,
                    },
                    ColumnMapping {
                        source_path: "name".to_owned(),
                        ch_column: "name".to_owned(),
                        ch_type: "String".to_owned(),
                        nullable: false,
                    },
                ],
            },
        );
        schemas.insert(
            SchemaId(2),
            SchemaDefinition {
                id: SchemaId(2),
                generation: Generation::INITIAL,
                format: SchemaFormat::JsonSchema,
                subject: "events-value-v2".to_owned(),
                version: 1,
                definition: r#"{"type":"object","required":["id","value"],"properties":{"id":{"type":"integer"},"value":{"type":"integer"}}}"#.to_owned(),
                columns: vec![
                    ColumnMapping {
                        source_path: "id".to_owned(),
                        ch_column: "id".to_owned(),
                        ch_type: "UInt64".to_owned(),
                        nullable: false,
                    },
                    ColumnMapping {
                        source_path: "value".to_owned(),
                        ch_column: "value".to_owned(),
                        ch_type: "Int64".to_owned(),
                        nullable: false,
                    },
                ],
            },
        );
        let store = SnapshotStore::default();
        let mut snap = RuntimeSnapshot {
            generation: Generation(1),
            bundle_hash: BundleHash::ZERO,
            routes: rouse_core::RouteSnapshot {
                generation: Generation(1),
                streams,
            },
            schemas: SchemaSnapshot {
                generation: Generation(1),
                schemas,
            },
            transforms: Vec::new(),
            created_at_unix_ms: 1_800_000_000_000,
        };
        snap.bundle_hash = snap.compute_bundle_hash().unwrap();
        store.activate(None, snap).unwrap();
        Arc::new(store)
    }

    fn record(offset: i64, payload: &[u8]) -> KafkaRecord {
        KafkaRecord {
            partition: KafkaPartition {
                topic: "events".to_owned(),
                partition: 0,
            },
            offset: KafkaOffset(offset),
            key: None,
            payload: Bytes::copy_from_slice(payload),
            timestamp_ms: None,
            headers: Vec::new(),
        }
    }

    fn record_with_schema(offset: i64, schema_id: u64, payload: &[u8]) -> KafkaRecord {
        let mut record = record(offset, payload);
        record.headers.push((
            SCHEMA_HEADER.to_owned(),
            Bytes::from(schema_id.to_string().into_bytes()),
        ));
        record
    }

    async fn wait_until(mut check: impl FnMut() -> bool) {
        tokio::time::timeout(Duration::from_secs(3), async {
            while !check() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("условие теста не достигнуто");
    }

    #[tokio::test]
    async fn engine_writes_arrow_to_wal_and_moves_poison_to_dlq_before_commit() {
        let dir = tempfile::tempdir().unwrap();
        let mut wal_cfg = WalConfig::new(dir.path(), 8 << 20);
        wal_cfg.max_frame_bytes = 8 << 20;
        let wal = WalOutbox::open(wal_cfg).await.unwrap();
        let (tx, rx) = mpsc::unbounded_channel();
        let source = Arc::new(MockSource::new(rx));
        let cancel = CancellationToken::new();
        let engine = KafkaPullEngine::from_snapshot(
            Arc::clone(&source),
            wal.clone(),
            test_store(),
            IngressConfig::default(),
            KafkaPullConfig::new("db.events", "cg-1", SchemaId(1)),
            cancel.clone(),
        )
        .unwrap();

        tx.send(KafkaSourceEvent::Rebalance(RebalanceEvent::Assigned(
            KafkaAssignment {
                generation: 1,
                partitions: vec![record(0, b"").partition],
            },
        )))
        .unwrap();
        let (revocation, waiter) = KafkaRevocation::new(KafkaAssignment {
            generation: 1,
            partitions: vec![record(0, b"").partition],
        });
        tx.send(KafkaSourceEvent::Rebalance(RebalanceEvent::Revoked(
            revocation,
        )))
        .unwrap();
        tx.send(KafkaSourceEvent::Records(vec![
            record(0, br#"{"id":10,"name":"a"}"#),
            record(1, b"not-json"),
            record(2, br#"{"id":30,"name":"c"}"#),
        ]))
        .unwrap();

        let handle = tokio::spawn(async move { engine.run().await });
        wait_until(|| !source.committed.lock().unwrap().is_empty()).await;
        assert_eq!(waiter.wait().await.unwrap(), RevocationOutcome::Appended);
        cancel.cancel();
        drop(tx);
        handle.await.unwrap().unwrap();

        let entries = wal
            .read(OutboxCursor::default(), ReadLimits::default())
            .await
            .unwrap();
        assert_eq!(entries.len(), 1);
        let batch = decode_arrow_ipc(&entries[0].payload).unwrap();
        assert_eq!(batch.num_rows(), 2);
        let dlq = wal.dlq_entries().await.unwrap();
        assert_eq!(dlq.len(), 1);
        assert_eq!(dlq[0].reason.category, "poison_record");
        assert_eq!(&dlq[0].entry.payload[..], b"not-json");
        {
            let commits = source.committed.lock().unwrap();
            assert_eq!(commits.len(), 1);
            assert_eq!(commits[0].next_offset, KafkaOffset(3));
        }
        wal.shutdown().await.unwrap();
    }

    struct CountingEgress {
        sent: Mutex<Vec<BatchId>>,
    }

    impl Egress for CountingEgress {
        async fn send(&self, batch: EgressBatch) -> Result<rouse_core::DeliveryAck, EgressError> {
            self.sent.lock().unwrap().push(batch.metadata.batch_id);
            Ok(rouse_core::DeliveryAck::delivered(
                batch.metadata.batch_id,
                1,
            ))
        }
    }

    #[tokio::test]
    async fn poison_dlq_is_not_delivered_or_reclassified_by_concurrent_delivery_loop() {
        let dir = tempfile::tempdir().unwrap();
        let wal = WalOutbox::open(test_wal_config(dir.path())).await.unwrap();
        let (tx, rx) = mpsc::unbounded_channel();
        let source = Arc::new(MockSource::new(rx));
        let cancel = CancellationToken::new();
        let engine = KafkaPullEngine::from_snapshot(
            Arc::clone(&source),
            wal.clone(),
            test_store(),
            IngressConfig::default(),
            KafkaPullConfig::new("db.events", "cg-dlq-race", SchemaId(1)),
            cancel.clone(),
        )
        .unwrap();

        let appended = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Notify::new());
        *engine.after_dlq_append_hook.lock().unwrap() = Some(Arc::new({
            let appended = Arc::clone(&appended);
            let release = Arc::clone(&release);
            move || {
                let appended = Arc::clone(&appended);
                let release = Arc::clone(&release);
                Box::pin(async move {
                    appended.notify_one();
                    release.notified().await;
                })
            }
        }));

        let egress = Arc::new(CountingEgress {
            sent: Mutex::new(Vec::new()),
        });
        let delivery = DeliveryLoop::new(
            Arc::new(wal.clone()),
            Arc::clone(&egress),
            DeliveryConfig {
                max_concurrency: 2,
                idle_poll_interval: Duration::from_millis(5),
                ..Default::default()
            },
            cancel.clone(),
        )
        .unwrap();
        let delivery_stats = delivery.stats();
        let delivery_handle = tokio::spawn(delivery.run());

        let handle = tokio::spawn(async move { engine.run().await });
        tx.send(KafkaSourceEvent::Rebalance(RebalanceEvent::Assigned(
            KafkaAssignment {
                generation: 1,
                partitions: vec![record(0, b"").partition],
            },
        )))
        .unwrap();
        tx.send(KafkaSourceEvent::Records(vec![
            record(0, br#"{"id":1,"name":"valid"}"#),
            record(1, b"not-json"),
        ]))
        .unwrap();

        // Ждём записи poison-записи: раньше здесь был зазор между `append` и `mark_dlq`.
        tokio::time::timeout(Duration::from_secs(3), appended.notified())
            .await
            .expect("poison-запись не записана в Outbox");

        // Пока write_poison удерживается на барьере, DeliveryLoop обрабатывает валидный батч.
        // При раздельных append + mark_dlq он также читал poison как Pending и переводил его
        // в DLQ с категорией `unsupported_format` вместо `poison_record`.
        wait_until(|| delivery_stats.delivered() == 1).await;
        tokio::time::sleep(Duration::from_millis(50)).await;
        release.notify_one();

        wait_until(|| {
            source
                .committed
                .lock()
                .unwrap()
                .last()
                .map(|c| c.next_offset)
                == Some(KafkaOffset(2))
        })
        .await;

        cancel.cancel();
        drop(tx);
        handle.await.unwrap().unwrap();
        delivery_handle.await.unwrap();

        assert_eq!(egress.sent.lock().unwrap().len(), 1);
        let dlq = wal.dlq_entries().await.unwrap();
        assert_eq!(dlq.len(), 1);
        assert_eq!(dlq[0].reason.category, "poison_record");
        assert_eq!(&dlq[0].entry.payload[..], b"not-json");
        assert!(
            wal.read(OutboxCursor::default(), ReadLimits::default())
                .await
                .unwrap()
                .is_empty()
        );
        wal.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn engine_pauses_on_wal_full_and_commits_only_after_retry_succeeds() {
        let dir = tempfile::tempdir().unwrap();
        let mut cfg = WalConfig::new(dir.path(), 4096);
        cfg.max_frame_bytes = 4096;
        let wal = WalOutbox::open(cfg).await.unwrap();
        // Заполняем WAL до отказа admission, чтобы первая попытка записи Kafka-батча получила StorageFull.
        let blocker_id = BatchId::new();
        let filler = Bytes::from(vec![b'f'; 3500]);
        wal.append(NewOutboxEntry {
            metadata: BatchMetadata {
                batch_id: blocker_id,
                bundle_hash: BundleHash::ZERO,
                schema_id: SchemaId(1),
                schema_generation: Generation::INITIAL,
                route_generation: Generation::INITIAL,
                stream: "db.events".to_owned(),
                target: rouse_core::RouteTarget::DefaultPool,
                format: PayloadFormat::RawBytes,
                compression: Compression::None,
                row_count: 1,
                uncompressed_bytes: filler.len() as u64,
                created_at_unix_ms: 1,
                pinned_route: None,
            },
            payload: filler,
            durability: Durability::GroupSync,
            table_quota: rouse_store::TableQuota::default(),
            #[cfg(feature = "otel")]
            trace_context: None,
            columns: Vec::new(),
            body_kind: rouse_store::BodyKind::default(),
        })
        .await
        .unwrap();

        let (tx, rx) = mpsc::unbounded_channel();
        let source = Arc::new(MockSource::new(rx));
        let cancel = CancellationToken::new();
        let mut pull_cfg = KafkaPullConfig::new("db.events", "cg-1", SchemaId(1));
        pull_cfg.retry_backoff = Duration::from_millis(20);
        let engine = KafkaPullEngine::from_snapshot(
            Arc::clone(&source),
            wal.clone(),
            test_store(),
            IngressConfig::default(),
            pull_cfg,
            cancel.clone(),
        )
        .unwrap();
        let stats = engine.stats();
        tx.send(KafkaSourceEvent::Rebalance(RebalanceEvent::Assigned(
            KafkaAssignment {
                generation: 1,
                partitions: vec![record(0, b"").partition],
            },
        )))
        .unwrap();
        tx.send(KafkaSourceEvent::Records(vec![record(
            0,
            br#"{"id":1,"name":"hello"}"#,
        )]))
        .unwrap();

        let handle = tokio::spawn(async move { engine.run().await });
        wait_until(|| stats.backpressure_total() > 0 && *source.paused.lock().unwrap() > 0).await;
        assert!(source.committed.lock().unwrap().is_empty());

        wal.mark_delivered(blocker_id).await.unwrap();
        wait_until(|| !source.committed.lock().unwrap().is_empty()).await;
        assert!(*source.resumed.lock().unwrap() > 0);
        assert_eq!(
            source.committed.lock().unwrap()[0].next_offset,
            KafkaOffset(1)
        );
        cancel.cancel();
        drop(tx);
        handle.await.unwrap().unwrap();
        wal.shutdown().await.unwrap();
    }

    fn test_wal_config(dir: &std::path::Path) -> WalConfig {
        let mut cfg = WalConfig::new(dir, 8 << 20);
        cfg.max_frame_bytes = 8 << 20;
        cfg
    }

    #[tokio::test]
    async fn engine_applies_pull_durability_and_flushes_deduplicated_append() {
        let dir = tempfile::tempdir().unwrap();
        let wal = WalOutbox::open(test_wal_config(dir.path())).await.unwrap();
        let (tx, rx) = mpsc::unbounded_channel();
        let source = Arc::new(MockSource::new(rx));
        let cancel = CancellationToken::new();
        // Намеренно задаём разные режимы: pull обязан использовать GroupSync, а не Relaxed из IngressConfig.
        let ingress_cfg = IngressConfig {
            durability: Durability::Relaxed,
            ..IngressConfig::default()
        };
        let pull_cfg = KafkaPullConfig::new("db.events", "cg-dedup", SchemaId(1));
        let engine = Arc::new(
            KafkaPullEngine::from_snapshot(
                Arc::clone(&source),
                wal.clone(),
                test_store(),
                ingress_cfg,
                pull_cfg.clone(),
                cancel.clone(),
            )
            .unwrap(),
        );
        assert_eq!(engine.ingress.durability(), Durability::GroupSync);
        let engine_relaxed = KafkaPullEngine::from_snapshot(
            Arc::clone(&source),
            wal.clone(),
            test_store(),
            IngressConfig::default(),
            KafkaPullConfig {
                durability: Durability::Relaxed,
                ..pull_cfg.clone()
            },
            CancellationToken::new(),
        )
        .unwrap();
        assert_eq!(engine_relaxed.ingress.durability(), Durability::Relaxed);

        let (commit_tx, mut commit_rx) = mpsc::unbounded_channel();
        let engine_run = Arc::clone(&engine);
        let handle = tokio::spawn(async move {
            let res = engine_run.run().await;
            let _ = commit_tx.send(res);
        });
        tx.send(KafkaSourceEvent::Rebalance(RebalanceEvent::Assigned(
            KafkaAssignment {
                generation: 1,
                partitions: vec![record(0, b"").partition],
            },
        )))
        .unwrap();
        tx.send(KafkaSourceEvent::Records(vec![record(
            0,
            br#"{"id":1,"name":"first"}"#,
        )]))
        .unwrap();
        wait_until(|| !source.committed.lock().unwrap().is_empty()).await;
        assert_eq!(engine.flushes_before_commit.load(Ordering::Relaxed), 0);
        // Повторная доставка уже подтверждённого offset после рестарта/сброса группы
        // отсекается индексом диапазонов до обращения к WAL.
        tx.send(KafkaSourceEvent::Records(vec![record(
            0,
            br#"{"id":1,"name":"first"}"#,
        )]))
        .unwrap();
        wait_until(|| source.committed.lock().unwrap().len() == 2).await;
        assert_eq!(engine.stats().deduplicated_records_total(), 1);
        assert_eq!(engine.flushes_before_commit.load(Ordering::Relaxed), 0);
        assert_eq!(engine.stats().batches_total(), 1);

        // Имитация сбоя в окне между записью WAL и журналом offsets: кадр в WAL уже есть,
        // а индекс пуст -> append вернёт DuplicateBatch, и перед commit выполнится явный flush.
        drop(tx);
        cancel.cancel();
        assert!(commit_rx.recv().await.unwrap().is_ok());
        handle.await.unwrap();
        drop(engine);
        std::fs::remove_file(dir.path().join("kafka_dedup.log")).unwrap();

        let (tx2, rx2) = mpsc::unbounded_channel();
        let source2 = Arc::new(MockSource::new(rx2));
        let cancel2 = CancellationToken::new();
        let engine2 = Arc::new(
            KafkaPullEngine::from_snapshot(
                Arc::clone(&source2),
                wal.clone(),
                test_store(),
                IngressConfig::default(),
                KafkaPullConfig::new("db.events", "cg-dedup", SchemaId(1)),
                cancel2.clone(),
            )
            .unwrap(),
        );
        let engine2_run = Arc::clone(&engine2);
        let handle2 = tokio::spawn(async move { engine2_run.run().await });
        tx2.send(KafkaSourceEvent::Rebalance(RebalanceEvent::Assigned(
            KafkaAssignment {
                generation: 1,
                partitions: vec![record(0, b"").partition],
            },
        )))
        .unwrap();
        tx2.send(KafkaSourceEvent::Records(vec![record(
            0,
            br#"{"id":1,"name":"first"}"#,
        )]))
        .unwrap();
        wait_until(|| !source2.committed.lock().unwrap().is_empty()).await;
        assert_eq!(engine2.flushes_before_commit.load(Ordering::Relaxed), 1);
        assert_eq!(engine2.stats().batches_total(), 1);
        cancel2.cancel();
        drop(tx2);
        handle2.await.unwrap().unwrap();

        let entries = wal
            .read(OutboxCursor::default(), ReadLimits::default())
            .await
            .unwrap();
        assert_eq!(entries.len(), 1);
        wal.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn engine_deduplicates_shifted_microbatch_replay_after_restart() {
        let dir = tempfile::tempdir().unwrap();
        let (tx1, rx1) = mpsc::unbounded_channel();
        let source1 = Arc::new(MockSource::new(rx1));
        let cancel1 = CancellationToken::new();
        let pull_cfg = KafkaPullConfig::new("db.events", "cg-shift", SchemaId(1));
        let engine1 = Arc::new(
            KafkaPullEngine::from_snapshot(
                Arc::clone(&source1),
                WalOutbox::open(test_wal_config(dir.path())).await.unwrap(),
                test_store(),
                IngressConfig::default(),
                pull_cfg.clone(),
                cancel1.clone(),
            )
            .unwrap(),
        );
        let engine1_run = Arc::clone(&engine1);
        let handle1 = tokio::spawn(async move { engine1_run.run().await });
        tx1.send(KafkaSourceEvent::Rebalance(RebalanceEvent::Assigned(
            KafkaAssignment {
                generation: 1,
                partitions: vec![record(0, b"").partition],
            },
        )))
        .unwrap();
        tx1.send(KafkaSourceEvent::Records(vec![
            record(0, br#"{"id":10,"name":"a"}"#),
            record(1, br#"{"id":11,"name":"b"}"#),
            record(2, br#"{"id":12,"name":"c"}"#),
        ]))
        .unwrap();
        wait_until(|| !source1.committed.lock().unwrap().is_empty()).await;
        cancel1.cancel();
        drop(tx1);
        assert!(handle1.await.unwrap().is_ok());
        drop(engine1);

        // Повторное открытие того же WAL-каталога: replay offsets 0..=2 + новые 3..=4 одним батчем.
        let wal2 = WalOutbox::open(test_wal_config(dir.path())).await.unwrap();
        let (tx2, rx2) = mpsc::unbounded_channel();
        let source2 = Arc::new(MockSource::new(rx2));
        let cancel2 = CancellationToken::new();
        let engine2 = Arc::new(
            KafkaPullEngine::from_snapshot(
                Arc::clone(&source2),
                wal2.clone(),
                test_store(),
                IngressConfig::default(),
                pull_cfg,
                cancel2.clone(),
            )
            .unwrap(),
        );
        let engine2_run = Arc::clone(&engine2);
        let handle2 = tokio::spawn(async move { engine2_run.run().await });
        tx2.send(KafkaSourceEvent::Rebalance(RebalanceEvent::Assigned(
            KafkaAssignment {
                generation: 1,
                partitions: vec![record(0, b"").partition],
            },
        )))
        .unwrap();
        tx2.send(KafkaSourceEvent::Records(vec![
            record(0, br#"{"id":10,"name":"a"}"#),
            record(1, br#"{"id":11,"name":"b"}"#),
            record(2, br#"{"id":12,"name":"c"}"#),
            record(3, br#"{"id":13,"name":"d"}"#),
            record(4, br#"{"id":14,"name":"e"}"#),
        ]))
        .unwrap();
        wait_until(|| !source2.committed.lock().unwrap().is_empty()).await;
        assert_eq!(engine2.stats().deduplicated_records_total(), 3);

        // Out-of-order offsets 6..=7 при ещё не доставленном 5 не должны отбрасываться.
        tx2.send(KafkaSourceEvent::Records(vec![
            record(6, br#"{"id":16,"name":"g"}"#),
            record(7, br#"{"id":17,"name":"h"}"#),
        ]))
        .unwrap();
        wait_until(|| source2.committed.lock().unwrap().len() == 2).await;
        assert_eq!(engine2.stats().deduplicated_records_total(), 3);
        cancel2.cancel();
        drop(tx2);
        assert!(handle2.await.unwrap().is_ok());

        let entries = wal2
            .read(OutboxCursor::default(), ReadLimits::default())
            .await
            .unwrap();
        // 1 кадр от первого движка + по одному кадру на [3..5) и [6..8); повторные 0..=2 не пишутся.
        assert_eq!(entries.len(), 3);
        let total_rows: usize = entries
            .iter()
            .map(|entry| decode_arrow_ipc(&entry.payload).unwrap().num_rows())
            .sum();
        assert_eq!(total_rows, 7);
        wal2.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn engine_deduplicates_interleaved_schemas_in_same_partition_after_restart() {
        let dir = tempfile::tempdir().unwrap();
        let (tx1, rx1) = mpsc::unbounded_channel();
        let source1 = Arc::new(MockSource::new(rx1));
        let cancel1 = CancellationToken::new();
        let pull_cfg = KafkaPullConfig::new("db.events", "cg-multi-schema", SchemaId(1));
        let wal1 = WalOutbox::open(test_wal_config(dir.path())).await.unwrap();
        let engine1 = Arc::new(
            KafkaPullEngine::from_snapshot(
                Arc::clone(&source1),
                wal1.clone(),
                test_store(),
                IngressConfig::default(),
                pull_cfg.clone(),
                cancel1.clone(),
            )
            .unwrap(),
        );
        let engine1_run = Arc::clone(&engine1);
        let handle1 = tokio::spawn(async move { engine1_run.run().await });
        tx1.send(KafkaSourceEvent::Rebalance(RebalanceEvent::Assigned(
            KafkaAssignment {
                generation: 1,
                partitions: vec![record(0, b"").partition],
            },
        )))
        .unwrap();
        tx1.send(KafkaSourceEvent::Records(vec![
            record_with_schema(0, 1, br#"{"id":1,"name":"a"}"#),
            record_with_schema(1, 2, br#"{"id":2,"value":20}"#),
            record_with_schema(2, 1, br#"{"id":3,"name":"c"}"#),
            record_with_schema(3, 2, br#"{"id":4,"value":40}"#),
        ]))
        .unwrap();
        wait_until(|| !source1.committed.lock().unwrap().is_empty()).await;
        cancel1.cancel();
        drop(tx1);
        assert!(handle1.await.unwrap().is_ok());
        drop(engine1);
        wal1.shutdown().await.unwrap();
        drop(wal1);

        // Повтор после рестарта: offsets 0..=3 приходят с другим чередованием схем + новый offset 4.
        let wal2 = WalOutbox::open(test_wal_config(dir.path())).await.unwrap();
        let (tx2, rx2) = mpsc::unbounded_channel();
        let source2 = Arc::new(MockSource::new(rx2));
        let cancel2 = CancellationToken::new();
        let engine2 = Arc::new(
            KafkaPullEngine::from_snapshot(
                Arc::clone(&source2),
                wal2.clone(),
                test_store(),
                IngressConfig::default(),
                pull_cfg,
                cancel2.clone(),
            )
            .unwrap(),
        );
        let engine2_run = Arc::clone(&engine2);
        let handle2 = tokio::spawn(async move { engine2_run.run().await });
        tx2.send(KafkaSourceEvent::Rebalance(RebalanceEvent::Assigned(
            KafkaAssignment {
                generation: 1,
                partitions: vec![record(0, b"").partition],
            },
        )))
        .unwrap();
        tx2.send(KafkaSourceEvent::Records(vec![
            record_with_schema(0, 2, br#"{"id":1,"value":10}"#),
            record_with_schema(1, 1, br#"{"id":2,"name":"b"}"#),
            record_with_schema(2, 2, br#"{"id":3,"value":30}"#),
            record_with_schema(3, 1, br#"{"id":4,"name":"d"}"#),
            record_with_schema(4, 2, br#"{"id":5,"value":50}"#),
        ]))
        .unwrap();
        wait_until(|| !source2.committed.lock().unwrap().is_empty()).await;
        assert_eq!(engine2.stats().deduplicated_records_total(), 4);
        cancel2.cancel();
        drop(tx2);
        assert!(handle2.await.unwrap().is_ok());

        let entries = wal2
            .read(OutboxCursor::default(), ReadLimits::default())
            .await
            .unwrap();
        // По одному кадру на каждую схему в первом прогоне + один кадр схемы 2 для offset 4.
        assert_eq!(entries.len(), 3);
        let total_rows: usize = entries
            .iter()
            .map(|entry| decode_arrow_ipc(&entry.payload).unwrap().num_rows())
            .sum();
        assert_eq!(total_rows, 5);
        wal2.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn engine_returns_to_event_loop_on_revoked_commit_instead_of_retrying() {
        let dir = tempfile::tempdir().unwrap();
        let wal = WalOutbox::open(test_wal_config(dir.path())).await.unwrap();
        let (tx, rx) = mpsc::unbounded_channel();
        let source = Arc::new(MockSource::new(rx));
        *source.commit_error.lock().unwrap() = Some(KafkaSourceError::Commit(
            "партиция отозвана или не назначена источнику: events:0".to_owned(),
        ));
        let cancel = CancellationToken::new();
        let mut pull_cfg = KafkaPullConfig::new("db.events", "cg-revoke", SchemaId(1));
        pull_cfg.retry_backoff = Duration::from_secs(30);
        let engine = KafkaPullEngine::from_snapshot(
            Arc::clone(&source),
            wal.clone(),
            test_store(),
            IngressConfig::default(),
            pull_cfg,
            cancel.clone(),
        )
        .unwrap();
        let stats = engine.stats();
        let handle = tokio::spawn(async move { engine.run().await });
        let assignment = KafkaAssignment {
            generation: 1,
            partitions: vec![record(0, b"").partition],
        };
        tx.send(KafkaSourceEvent::Rebalance(RebalanceEvent::Assigned(
            assignment.clone(),
        )))
        .unwrap();
        let (revocation, waiter) = KafkaRevocation::new(assignment);
        tx.send(KafkaSourceEvent::Rebalance(RebalanceEvent::Revoked(
            revocation,
        )))
        .unwrap();
        tx.send(KafkaSourceEvent::Records(vec![record(
            0,
            br#"{"id":1,"name":"revoked"}"#,
        )]))
        .unwrap();

        // При отзыве commit завершается без бесконечных ретраев, и токен Revoked подтверждается.
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(2), waiter.wait())
                .await
                .unwrap()
                .unwrap(),
            RevocationOutcome::Appended
        );
        cancel.cancel();
        drop(tx);
        let result = tokio::time::timeout(Duration::from_secs(2), handle)
            .await
            .expect("engine завис в ретраях commit при revoke")
            .unwrap();
        assert!(matches!(result, Ok(()) | Err(KafkaSourceError::Stopped)));
        assert_eq!(stats.stale_generation_total(), 0);
        wal.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn engine_broker_outage_commit_timeout_returns_to_events_and_does_not_lose_rows() {
        let dir = tempfile::tempdir().unwrap();
        let wal = WalOutbox::open(test_wal_config(dir.path())).await.unwrap();
        let (tx, rx) = mpsc::unbounded_channel();
        let source = Arc::new(MockSource::new(rx));
        // Брокер недоступен для commit дольше окна outage: сотни неудачных попыток подряд.
        source
            .commit_failures_left
            .store(1_000, std::sync::atomic::Ordering::Relaxed);
        let cancel = CancellationToken::new();
        let mut pull_cfg = KafkaPullConfig::new("db.events", "cg-outage", SchemaId(1));
        pull_cfg.durability = Durability::GroupSync;
        // Большой backoff: без bounded-бюджета попыток цикл событий завис бы на 30 с на попытку.
        pull_cfg.retry_backoff = Duration::from_secs(30);
        let engine = KafkaPullEngine::from_snapshot(
            Arc::clone(&source),
            wal.clone(),
            test_store(),
            IngressConfig::default(),
            pull_cfg,
            cancel.clone(),
        )
        .unwrap();
        let handle = tokio::spawn(async move { engine.run().await });
        let assignment = KafkaAssignment {
            generation: 1,
            partitions: vec![record(0, b"").partition],
        };
        tx.send(KafkaSourceEvent::Rebalance(RebalanceEvent::Assigned(
            assignment.clone(),
        )))
        .unwrap();
        tx.send(KafkaSourceEvent::Records(vec![
            record(0, br#"{"id":1,"name":"r0"}"#),
            record(1, br#"{"id":2,"name":"r1"}"#),
        ]))
        .unwrap();

        // Пока брокер недоступен: записи 0,1 durably в WAL, commit на брокер НЕ ушёл.
        wait_until(|| {
            source
                .commit_calls
                .load(std::sync::atomic::Ordering::Relaxed)
                >= 3
        })
        .await;
        assert!(source.committed.lock().unwrap().is_empty());

        // Rebalance во время outage и возврат брокера: pipeline обязан дойти до Revoked и Assigned,
        // а не застрять в бесконечном retry commit. Затем Kafka перечитывает с committed=0.
        let (revocation, waiter) = KafkaRevocation::new(assignment.clone());
        tx.send(KafkaSourceEvent::Rebalance(RebalanceEvent::Revoked(
            revocation,
        )))
        .unwrap();
        source
            .commit_failures_left
            .store(0, std::sync::atomic::Ordering::Relaxed);
        tx.send(KafkaSourceEvent::Rebalance(RebalanceEvent::Assigned(
            assignment.clone(),
        )))
        .unwrap();
        tx.send(KafkaSourceEvent::Records(vec![
            record(0, br#"{"id":1,"name":"r0"}"#),
            record(1, br#"{"id":2,"name":"r1"}"#),
            record(2, br#"{"id":3,"name":"r2"}"#),
            record(3, br#"{"id":4,"name":"r3"}"#),
        ]))
        .unwrap();

        assert_eq!(
            tokio::time::timeout(Duration::from_secs(2), waiter.wait())
                .await
                .expect("pipeline застрял в retry commit при outage брокера")
                .unwrap(),
            RevocationOutcome::Appended
        );
        wait_until(|| {
            source
                .committed
                .lock()
                .unwrap()
                .iter()
                .any(|c| c.next_offset == KafkaOffset(4))
        })
        .await;

        // Все строки с id 1..=4 durably присутствуют в WAL до продвижения commit=4: после
        // неудачного commit и Revoke незакоммиченные 0,1 перечитаны и могут дать повторную копию
        // в WAL при сдвиге границ микробатча (at-least-once без потери), но не теряются.
        let mut row_ids: Vec<u64> = Vec::new();
        let entries = wal
            .read(OutboxCursor::default(), ReadLimits::default())
            .await
            .unwrap();
        for entry in entries {
            let b = decode_arrow_ipc(&entry.payload).unwrap();
            for row in 0..b.num_rows() {
                let col = b
                    .column(0)
                    .as_any()
                    .downcast_ref::<arrow_array::UInt64Array>()
                    .unwrap();
                row_ids.push(col.value(row));
            }
        }
        row_ids.sort_unstable();
        for expected_id in 1..=4u64 {
            assert!(
                row_ids.contains(&expected_id),
                "строка id={expected_id} потеряна при outage брокера: {row_ids:?}"
            );
        }

        cancel.cancel();
        drop(tx);
        let _ = tokio::time::timeout(Duration::from_secs(2), handle).await;
        wal.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn engine_forgets_dedup_ranges_on_revoke_so_reused_offsets_are_not_lost() {
        let dir = tempfile::tempdir().unwrap();
        let wal = WalOutbox::open(test_wal_config(dir.path())).await.unwrap();
        let (tx, rx) = mpsc::unbounded_channel();
        let source = Arc::new(MockSource::new(rx));
        let cancel = CancellationToken::new();
        let engine = KafkaPullEngine::from_snapshot(
            Arc::clone(&source),
            wal.clone(),
            test_store(),
            IngressConfig::default(),
            KafkaPullConfig::new("db.events", "cg-reuse", SchemaId(1)),
            cancel.clone(),
        )
        .unwrap();
        let handle = tokio::spawn(async move { engine.run().await });
        let assignment = KafkaAssignment {
            generation: 1,
            partitions: vec![record(0, b"").partition],
        };
        tx.send(KafkaSourceEvent::Rebalance(RebalanceEvent::Assigned(
            assignment.clone(),
        )))
        .unwrap();
        // 0..5 пишутся в WAL и коммитятся; 5..9 пишутся в WAL, но commit недоступен.
        tx.send(KafkaSourceEvent::Records(
            (0..5)
                .map(|i| {
                    record(
                        i,
                        format!(r#"{{"id":{},"name":"old{i}"}}"#, 10 + i).as_bytes(),
                    )
                })
                .collect(),
        ))
        .unwrap();
        wait_until(|| !source.committed.lock().unwrap().is_empty()).await;

        source
            .commit_failures_left
            .store(10, std::sync::atomic::Ordering::Relaxed);
        tx.send(KafkaSourceEvent::Records(
            (5..9)
                .map(|i| {
                    record(
                        i,
                        format!(r#"{{"id":{},"name":"tail{i}"}}"#, 10 + i).as_bytes(),
                    )
                })
                .collect(),
        ))
        .unwrap();
        wait_until(|| {
            source
                .commit_calls
                .load(std::sync::atomic::Ordering::Relaxed)
                >= 4
        })
        .await;

        // Отзыв партиций: offsets 5..9 на брокере НЕ закоммичены.
        let (revocation, waiter) = KafkaRevocation::new(assignment.clone());
        tx.send(KafkaSourceEvent::Rebalance(RebalanceEvent::Revoked(
            revocation,
        )))
        .unwrap();
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(2), waiter.wait())
                .await
                .unwrap()
                .unwrap(),
            RevocationOutcome::Appended
        );

        // Брокер перезапустился и при восстановлении лога усечал хвост 5..9; новые сообщения
        // производителя заняли ТЕ ЖЕ offsets 5..8 с НОВЫМ содержимым (id 100..103).
        source
            .commit_failures_left
            .store(0, std::sync::atomic::Ordering::Relaxed);
        tx.send(KafkaSourceEvent::Rebalance(RebalanceEvent::Assigned(
            assignment.clone(),
        )))
        .unwrap();
        tx.send(KafkaSourceEvent::Records(
            (5..9)
                .map(|i| {
                    record(
                        i,
                        format!(r#"{{"id":{},"name":"new{i}"}}"#, 100 + (i - 5)).as_bytes(),
                    )
                })
                .chain(std::iter::once(record(
                    9,
                    br#"{"id":104,"name":"new-next"}"#,
                )))
                .collect(),
        ))
        .unwrap();

        wait_until(|| {
            source
                .committed
                .lock()
                .unwrap()
                .iter()
                .any(|c| c.next_offset == KafkaOffset(10))
        })
        .await;

        let mut ids: Vec<u64> = Vec::new();
        let mut cursor = OutboxCursor::default();
        loop {
            let page = wal.read(cursor, ReadLimits::default()).await.unwrap();
            if page.is_empty() {
                break;
            }
            cursor.from_sequence = page.last().unwrap().sequence + 1;
            for entry in page {
                let b = decode_arrow_ipc(&entry.payload).unwrap();
                let col = b
                    .column(0)
                    .as_any()
                    .downcast_ref::<arrow_array::UInt64Array>()
                    .unwrap();
                for row in 0..b.num_rows() {
                    ids.push(col.value(row));
                }
            }
        }
        ids.sort_unstable();
        for expected_id in 100..=104u64 {
            assert!(
                ids.contains(&expected_id),
                "новое сообщение id={expected_id} под переиспользованным offset пропущено: {ids:?}"
            );
        }

        cancel.cancel();
        drop(tx);
        let _ = tokio::time::timeout(Duration::from_secs(2), handle).await;
        wal.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn engine_propagates_stopped_commit_error() {
        let dir = tempfile::tempdir().unwrap();
        let wal = WalOutbox::open(test_wal_config(dir.path())).await.unwrap();
        let (tx, rx) = mpsc::unbounded_channel();
        let source = Arc::new(MockSource::new(rx));
        *source.commit_error.lock().unwrap() = Some(KafkaSourceError::Stopped);
        let engine = KafkaPullEngine::from_snapshot(
            Arc::clone(&source),
            wal.clone(),
            test_store(),
            IngressConfig::default(),
            KafkaPullConfig::new("db.events", "cg-stopped", SchemaId(1)),
            CancellationToken::new(),
        )
        .unwrap();
        let handle = tokio::spawn(async move { engine.run().await });
        tx.send(KafkaSourceEvent::Rebalance(RebalanceEvent::Assigned(
            KafkaAssignment {
                generation: 1,
                partitions: vec![record(0, b"").partition],
            },
        )))
        .unwrap();
        tx.send(KafkaSourceEvent::Records(vec![record(
            0,
            br#"{"id":1,"name":"stopped"}"#,
        )]))
        .unwrap();
        let result = tokio::time::timeout(Duration::from_secs(2), handle)
            .await
            .expect("engine не завершился при Stopped")
            .unwrap();
        assert!(matches!(result, Err(KafkaSourceError::Stopped)));
        wal.shutdown().await.unwrap();
    }

    fn json_schema(
        id: u64,
        generation: u64,
        required: &[&str],
        properties: &str,
        columns: &[(&str, &str)],
    ) -> SchemaDefinition {
        let required_json = required
            .iter()
            .map(|field| format!("\"{field}\""))
            .collect::<Vec<_>>()
            .join(",");
        SchemaDefinition {
            id: SchemaId(id),
            generation: Generation(generation),
            format: SchemaFormat::JsonSchema,
            subject: format!("events-v{generation}-{id}"),
            version: u32::try_from(generation).unwrap(),
            definition: format!(
                "{{\"type\":\"object\",\"required\":[{required_json}],\"properties\":{properties}}}"
            ),
            columns: columns
                .iter()
                .map(|(source, ch_type)| ColumnMapping {
                    source_path: (*source).to_owned(),
                    ch_column: (*source).to_owned(),
                    ch_type: (*ch_type).to_owned(),
                    nullable: false,
                })
                .collect(),
        }
    }

    fn activate_v2(store: &SnapshotStore) -> (Generation, rouse_core::BundleHash) {
        let mut next = store.load_full().as_ref().clone();
        next.generation = Generation(2);
        next.routes.generation = Generation(2);
        next.schemas.generation = Generation(2);
        next.bundle_hash = BundleHash::ZERO;
        next.schemas.schemas.insert(
            SchemaId(1),
            json_schema(
                1,
                2,
                &["id", "name", "value"],
                r#"{"id":{"type":"integer"},"name":{"type":"string"},"value":{"type":"integer"}}"#,
                &[("id", "UInt64"), ("name", "String"), ("value", "Int64")],
            ),
        );
        next.schemas.schemas.insert(
            SchemaId(3),
            json_schema(
                3,
                2,
                &["id", "code"],
                r#"{"id":{"type":"integer"},"code":{"type":"string"}}"#,
                &[("id", "UInt64"), ("code", "String")],
            ),
        );
        next.routes
            .streams
            .get_mut("db.events")
            .unwrap()
            .pools
            .get_mut("default")
            .unwrap()
            .replicas[0]
            .endpoint = "http://127.0.0.1:9999".to_owned();
        next.created_at_unix_ms += 1;
        let active = store.activate(None, next).unwrap();
        (active.generation, active.bundle_hash)
    }

    #[tokio::test]
    async fn decoded_batch_keeps_v1_routes_and_metadata_when_v2_activates_before_wal_append() {
        let dir = tempfile::tempdir().unwrap();
        let wal = WalOutbox::open(test_wal_config(dir.path())).await.unwrap();
        let store = test_store();
        let v1_hash = store.load().bundle_hash;
        let (tx, rx) = mpsc::unbounded_channel();
        let source = Arc::new(MockSource::new(rx));
        let cancel = CancellationToken::new();
        let engine = KafkaPullEngine::from_snapshot(
            Arc::clone(&source),
            wal.clone(),
            Arc::clone(&store),
            IngressConfig::default(),
            KafkaPullConfig::new("db.events", "cg-toctou", SchemaId(1)),
            cancel.clone(),
        )
        .unwrap();

        // Барьер срабатывает один раз после декодирования v1-порции и до записи в WAL.
        let decoded = Arc::new(tokio::sync::Notify::new());
        let proceed = Arc::new(tokio::sync::Notify::new());
        *engine.after_decode_hook.lock().unwrap() = Some(Arc::new({
            let decoded = Arc::clone(&decoded);
            let proceed = Arc::clone(&proceed);
            move || {
                let decoded = Arc::clone(&decoded);
                let proceed = Arc::clone(&proceed);
                Box::pin(async move {
                    decoded.notify_one();
                    proceed.notified().await;
                })
            }
        }));

        let handle = tokio::spawn(async move { engine.run().await });
        tx.send(KafkaSourceEvent::Rebalance(RebalanceEvent::Assigned(
            KafkaAssignment {
                generation: 1,
                partitions: vec![record(0, b"").partition],
            },
        )))
        .unwrap();
        tx.send(KafkaSourceEvent::Records(vec![record(
            0,
            br#"{"id":1,"name":"in-flight"}"#,
        )]))
        .unwrap();

        tokio::time::timeout(Duration::from_secs(3), decoded.notified())
            .await
            .expect("порция не декодирована до барьера");
        // Активируем v2 (новая схема и новый endpoint пула), пока v1-порция ждёт записи в WAL.
        let (_, v2_hash) = activate_v2(&store);
        proceed.notify_one();

        wait_until(|| {
            source
                .committed
                .lock()
                .unwrap()
                .last()
                .map(|c| c.next_offset)
                == Some(KafkaOffset(1))
        })
        .await;

        // Вторая порция уже обрабатывается по v2 без хука.
        tx.send(KafkaSourceEvent::Records(vec![record(
            1,
            br#"{"id":2,"name":"after","value":7}"#,
        )]))
        .unwrap();
        wait_until(|| {
            source
                .committed
                .lock()
                .unwrap()
                .last()
                .map(|c| c.next_offset)
                == Some(KafkaOffset(2))
        })
        .await;
        cancel.cancel();
        drop(tx);
        handle.await.unwrap().unwrap();

        let entries = wal
            .read(OutboxCursor::default(), ReadLimits::default())
            .await
            .unwrap();
        assert_eq!(entries.len(), 2);
        let first = &entries[0].metadata;
        assert_eq!(first.schema_generation, Generation(1));
        assert_eq!(first.route_generation, Generation(1));
        assert_eq!(first.bundle_hash, v1_hash);
        assert_eq!(
            first.pinned_route.as_ref().unwrap().pool.replicas[0].endpoint,
            "http://127.0.0.1:8123"
        );
        assert_eq!(
            decode_arrow_ipc(&entries[0].payload).unwrap().num_columns(),
            2
        );

        let second = &entries[1].metadata;
        assert_eq!(second.schema_generation, Generation(2));
        assert_eq!(second.route_generation, Generation(2));
        assert_eq!(second.bundle_hash, v2_hash);
        assert_eq!(
            second.pinned_route.as_ref().unwrap().pool.replicas[0].endpoint,
            "http://127.0.0.1:9999"
        );
        assert_eq!(
            decode_arrow_ipc(&entries[1].payload).unwrap().num_columns(),
            3
        );
        wal.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn route_only_reload_reuses_decoders_and_applies_new_route_metadata() {
        let dir = tempfile::tempdir().unwrap();
        let wal = WalOutbox::open(test_wal_config(dir.path())).await.unwrap();
        let store = test_store();
        let (tx, rx) = mpsc::unbounded_channel();
        let source = Arc::new(MockSource::new(rx));
        let cancel = CancellationToken::new();
        let engine = KafkaPullEngine::from_snapshot(
            Arc::clone(&source),
            wal.clone(),
            Arc::clone(&store),
            IngressConfig::default(),
            KafkaPullConfig::new("db.events", "cg-route-only", SchemaId(1)),
            cancel.clone(),
        )
        .unwrap();
        let stats = engine.stats();

        let mut route_only = store.load_full().as_ref().clone();
        route_only.generation = Generation(2);
        route_only.routes.generation = Generation(2);
        route_only.schemas.generation = Generation(2);
        // Даже смена служебного `generation` внутри SchemaDefinition не меняет хеш содержимого.
        for def in route_only.schemas.schemas.values_mut() {
            def.generation = Generation(2);
        }
        route_only
            .routes
            .streams
            .get_mut("db.events")
            .unwrap()
            .pools
            .get_mut("default")
            .unwrap()
            .replicas[0]
            .endpoint = "http://127.0.0.1:9999".to_owned();
        route_only.bundle_hash = BundleHash::ZERO;
        let v2_hash = store.activate(None, route_only).unwrap().bundle_hash;

        let handle = tokio::spawn(async move { engine.run().await });
        tx.send(KafkaSourceEvent::Rebalance(RebalanceEvent::Assigned(
            KafkaAssignment {
                generation: 1,
                partitions: vec![record(0, b"").partition],
            },
        )))
        .unwrap();
        tx.send(KafkaSourceEvent::Records(vec![record(
            0,
            br#"{"id":1,"name":"same-schema"}"#,
        )]))
        .unwrap();
        wait_until(|| !source.committed.lock().unwrap().is_empty()).await;
        assert_eq!(stats.schema_reloads_total(), 0);
        cancel.cancel();
        drop(tx);
        handle.await.unwrap().unwrap();

        let entries = wal
            .read(OutboxCursor::default(), ReadLimits::default())
            .await
            .unwrap();
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].metadata.schema_generation, Generation(2));
        assert_eq!(entries[0].metadata.route_generation, Generation(2));
        assert_eq!(entries[0].metadata.bundle_hash, v2_hash);
        assert_eq!(
            entries[0]
                .metadata
                .pinned_route
                .as_ref()
                .unwrap()
                .pool
                .replicas[0]
                .endpoint,
            "http://127.0.0.1:9999"
        );
        wal.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn engine_hot_reloads_schemas_without_restarting_or_losing_offsets() {
        let dir = tempfile::tempdir().unwrap();
        let wal = WalOutbox::open(test_wal_config(dir.path())).await.unwrap();
        let store = test_store();
        let (tx, rx) = mpsc::unbounded_channel();
        let source = Arc::new(MockSource::new(rx));
        let cancel = CancellationToken::new();
        let engine = KafkaPullEngine::from_snapshot(
            Arc::clone(&source),
            wal.clone(),
            Arc::clone(&store),
            IngressConfig::default(),
            KafkaPullConfig::new("db.events", "cg-hot", SchemaId(1)),
            cancel.clone(),
        )
        .unwrap();
        let stats = engine.stats();
        let handle = tokio::spawn(async move { engine.run().await });
        tx.send(KafkaSourceEvent::Rebalance(RebalanceEvent::Assigned(
            KafkaAssignment {
                generation: 1,
                partitions: vec![record(0, b"").partition],
            },
        )))
        .unwrap();
        tx.send(KafkaSourceEvent::Records(vec![record(
            0,
            br#"{"id":1,"name":"alpha"}"#,
        )]))
        .unwrap();
        wait_until(|| {
            source
                .committed
                .lock()
                .unwrap()
                .last()
                .map(|c| c.next_offset)
                == Some(KafkaOffset(1))
        })
        .await;
        assert_eq!(stats.schema_reloads_total(), 0);

        // Активируем v2: у схемы 1 появляется обязательная колонка value, добавляется схема 3.
        let (gen_v2, hash_v2) = activate_v2(&store);
        assert_eq!(gen_v2, Generation(2));
        tx.send(KafkaSourceEvent::Records(vec![
            record(1, br#"{"id":2,"name":"beta","value":20}"#),
            record_with_schema(2, 3, br#"{"id":3,"code":"click"}"#),
            // Старая v1-запись без обязательного value становится poison по новой схеме.
            record(3, br#"{"id":4,"name":"old-v1"}"#),
        ]))
        .unwrap();
        wait_until(|| {
            source
                .committed
                .lock()
                .unwrap()
                .last()
                .map(|c| c.next_offset)
                == Some(KafkaOffset(4))
        })
        .await;
        assert_eq!(stats.schema_reloads_total(), 1);

        // Повтор уже записанного offset 1 и новый offset 4 после reload: дедупликация продолжает работать.
        tx.send(KafkaSourceEvent::Records(vec![
            record(1, br#"{"id":2,"name":"beta","value":20}"#),
            record(4, br#"{"id":5,"name":"gamma","value":50}"#),
        ]))
        .unwrap();
        wait_until(|| {
            source
                .committed
                .lock()
                .unwrap()
                .last()
                .map(|c| c.next_offset)
                == Some(KafkaOffset(5))
        })
        .await;
        assert_eq!(stats.deduplicated_records_total(), 1);
        assert_eq!(stats.schema_reloads_total(), 1);

        cancel.cancel();
        drop(tx);
        handle.await.unwrap().unwrap();

        let entries = wal
            .read(OutboxCursor::default(), ReadLimits::default())
            .await
            .unwrap();
        assert_eq!(entries.len(), 4);
        assert_eq!(entries[0].metadata.schema_generation, Generation(1));
        assert_eq!(entries[1].metadata.schema_generation, Generation(2));
        assert_eq!(entries[2].metadata.schema_id, SchemaId(3));
        assert_eq!(entries[2].metadata.schema_generation, Generation(2));

        let v1_batch = decode_arrow_ipc(&entries[0].payload).unwrap();
        assert_eq!(v1_batch.num_columns(), 2);
        assert_eq!(v1_batch.num_rows(), 1);

        let v2_batch = decode_arrow_ipc(&entries[1].payload).unwrap();
        assert_eq!(v2_batch.num_columns(), 3);
        let values = v2_batch
            .column(2)
            .as_any()
            .downcast_ref::<arrow_array::Int64Array>()
            .unwrap();
        assert_eq!(values.value(0), 20);

        let new_schema_batch = decode_arrow_ipc(&entries[2].payload).unwrap();
        let codes = new_schema_batch
            .column(1)
            .as_any()
            .downcast_ref::<arrow_array::StringArray>()
            .unwrap();
        assert_eq!(codes.value(0), "click");

        let dlq = wal.dlq_entries().await.unwrap();
        assert_eq!(dlq.len(), 1);
        assert_eq!(&dlq[0].entry.payload[..], br#"{"id":4,"name":"old-v1"}"#);

        {
            let commits = source.committed.lock().unwrap();
            assert_eq!(
                commits.iter().map(|c| c.next_offset).collect::<Vec<_>>(),
                vec![KafkaOffset(1), KafkaOffset(4), KafkaOffset(5)]
            );
        }
        assert_ne!(hash_v2, BundleHash::ZERO);
        assert!(dir.path().join("kafka_dedup.log").exists());
        wal.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn static_decoder_registry_is_not_overwritten_by_snapshot_reload() {
        let dir = tempfile::tempdir().unwrap();
        let wal = WalOutbox::open(test_wal_config(dir.path())).await.unwrap();
        let store = test_store();
        let v1_decoders: HashMap<SchemaId, Arc<dyn KafkaRecordDecoder>> = {
            let snapshot = store.load();
            compile_pipeline_decoders(&snapshot.schemas)
                .unwrap()
                .into_iter()
                .map(|(id, decoder)| (id, Arc::new(decoder) as Arc<dyn KafkaRecordDecoder>))
                .collect()
        };
        let (tx, rx) = mpsc::unbounded_channel();
        let source = Arc::new(MockSource::new(rx));
        let cancel = CancellationToken::new();
        let engine = KafkaPullEngine::new(
            Arc::clone(&source),
            wal.clone(),
            Arc::clone(&store),
            IngressConfig::default(),
            v1_decoders,
            KafkaPullConfig::new("db.events", "cg-static", SchemaId(1)),
            cancel.clone(),
        );
        let stats = engine.stats();
        let handle = tokio::spawn(async move { engine.run().await });
        activate_v2(&store);
        tx.send(KafkaSourceEvent::Rebalance(RebalanceEvent::Assigned(
            KafkaAssignment {
                generation: 1,
                partitions: vec![record(0, b"").partition],
            },
        )))
        .unwrap();
        tx.send(KafkaSourceEvent::Records(vec![record(
            0,
            br#"{"id":1,"name":"static"}"#,
        )]))
        .unwrap();
        wait_until(|| !source.committed.lock().unwrap().is_empty()).await;
        assert_eq!(stats.schema_reloads_total(), 0);
        assert_eq!(wal.dlq_entries().await.unwrap().len(), 0);
        cancel.cancel();
        drop(tx);
        handle.await.unwrap().unwrap();
        wal.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn uncompilable_hot_schema_fails_batch_without_committing_offset() {
        let dir = tempfile::tempdir().unwrap();
        let wal = WalOutbox::open(test_wal_config(dir.path())).await.unwrap();
        let store = test_store();
        let (tx, rx) = mpsc::unbounded_channel();
        let source = Arc::new(MockSource::new(rx));
        let engine = KafkaPullEngine::from_snapshot(
            Arc::clone(&source),
            wal.clone(),
            Arc::clone(&store),
            IngressConfig::default(),
            KafkaPullConfig::new("db.events", "cg-bad-schema", SchemaId(1)),
            CancellationToken::new(),
        )
        .unwrap();
        let mut bad = store.load_full().as_ref().clone();
        bad.generation = Generation(2);
        bad.routes.generation = Generation(2);
        bad.schemas.generation = Generation(2);
        bad.bundle_hash = BundleHash::ZERO;
        bad.schemas
            .schemas
            .get_mut(&SchemaId(1))
            .unwrap()
            .definition = "{broken-json".to_owned();
        store.activate(None, bad).unwrap();

        let handle = tokio::spawn(async move { engine.run().await });
        tx.send(KafkaSourceEvent::Rebalance(RebalanceEvent::Assigned(
            KafkaAssignment {
                generation: 1,
                partitions: vec![record(0, b"").partition],
            },
        )))
        .unwrap();
        tx.send(KafkaSourceEvent::Records(vec![record(
            0,
            br#"{"id":1,"name":"a"}"#,
        )]))
        .unwrap();
        let result = tokio::time::timeout(Duration::from_secs(3), handle)
            .await
            .expect("engine должен завершиться при ошибке компиляции новой схемы")
            .unwrap();
        assert!(matches!(result, Err(KafkaSourceError::Broker(_))));
        assert!(source.committed.lock().unwrap().is_empty());
        let entries = wal
            .read(OutboxCursor::default(), ReadLimits::default())
            .await
            .unwrap();
        assert!(
            entries.is_empty(),
            "некомпилируемая схема не должна писать батч в WAL"
        );
        assert!(wal.dlq_entries().await.unwrap().is_empty());
        wal.shutdown().await.unwrap();
    }

    // --- SR-3: Confluent wire format, Schema Registry и группировка батчей ---

    use futures_util::future::{BoxFuture, FutureExt};
    use rouse_codec::arrow::decode_arrow_ipc as decode_ipc;
    use sr_test_support::{MockRegistry, sr_config, test_registry_schema, wire_protobuf};

    mod sr_test_support {
        use super::*;
        use crate::schema_registry::{RegistryErrorKind, RegistryLookupKind};
        use std::collections::VecDeque;

        #[derive(Default)]
        struct MockRegistryState {
            schemas: HashMap<u32, Arc<RegistrySchema>>,
            refs: HashMap<(String, u32), Arc<RegistrySchema>>,
            errors: VecDeque<SchemaRegistryError>,
            delay: Option<Duration>,
            calls: usize,
        }

        #[derive(Default)]
        pub struct MockRegistry {
            state: std::sync::Mutex<MockRegistryState>,
        }

        impl MockRegistry {
            pub fn insert_schema(&self, schema: RegistrySchema) {
                let id = u32::try_from(schema.id.0).unwrap();
                self.state
                    .lock()
                    .unwrap()
                    .schemas
                    .insert(id, Arc::new(schema));
            }

            pub fn insert_ref(&self, subject: &str, version: u32, schema: RegistrySchema) {
                self.state
                    .lock()
                    .unwrap()
                    .refs
                    .insert((subject.to_owned(), version), Arc::new(schema));
            }

            pub fn set_delay(&self, delay: Duration) {
                self.state.lock().unwrap().delay = Some(delay);
            }

            pub fn push_error(&self, err: SchemaRegistryError) {
                self.state.lock().unwrap().errors.push_back(err);
            }

            pub fn calls(&self) -> usize {
                self.state.lock().unwrap().calls
            }
        }

        impl SchemaRegistry for MockRegistry {
            fn schema_by_id(
                &self,
                id: u32,
            ) -> BoxFuture<'_, Result<Arc<RegistrySchema>, SchemaRegistryError>> {
                async move {
                    let (delay, err, schema) = {
                        let mut state = self.state.lock().unwrap();
                        state.calls += 1;
                        (
                            state.delay.take(),
                            state.errors.pop_front(),
                            state.schemas.get(&id).cloned(),
                        )
                    };
                    if let Some(err) = err {
                        return Err(err);
                    }
                    if let Some(delay) = delay {
                        tokio::time::sleep(delay).await;
                    }
                    schema.ok_or(SchemaRegistryError::NotFound {
                        kind: RegistryLookupKind::SchemaId,
                    })
                }
                .boxed()
            }

            fn schema_by_subject_version(
                &self,
                subject: &str,
                version: u32,
            ) -> BoxFuture<'_, Result<Arc<RegistrySchema>, SchemaRegistryError>> {
                let subject = subject.to_owned();
                async move {
                    self.state
                        .lock()
                        .unwrap()
                        .refs
                        .get(&(subject, version))
                        .cloned()
                        .ok_or(SchemaRegistryError::NotFound {
                            kind: RegistryLookupKind::SubjectVersion,
                        })
                }
                .boxed()
            }
        }

        pub fn sr_config() -> KafkaSchemaRegistryConfig {
            KafkaSchemaRegistryConfig {
                url: "http://127.0.0.1:8081".to_owned(),
                retry_initial_backoff: Duration::from_millis(1),
                retry_max_backoff: Duration::from_millis(5),
                ..KafkaSchemaRegistryConfig::default()
            }
        }

        pub fn test_registry_schema(
            id: u32,
            format: SchemaFormat,
            subject: &str,
            version: Option<u32>,
            definition: &str,
        ) -> RegistrySchema {
            RegistrySchema {
                id: SchemaId(u64::from(id)),
                format,
                definition: Arc::from(definition),
                references: Arc::from(Vec::new()),
                subject: Some(Arc::from(subject)),
                version,
            }
        }

        pub fn wire_protobuf(id: u32, indexes: &[u32], body: &[u8]) -> Vec<u8> {
            let mut out = vec![0x00];
            out.extend_from_slice(&id.to_be_bytes());
            let mut push_zz = |value: u32| {
                let mut v = (value << 1) ^ (value >> 31);
                loop {
                    let mut byte = (v & 0x7F) as u8;
                    v >>= 7;
                    if v != 0 {
                        byte |= 0x80;
                    }
                    out.push(byte);
                    if v == 0 {
                        break;
                    }
                }
            };
            if indexes == [0] {
                out.push(0);
            } else {
                push_zz(indexes.len() as u32);
                for &idx in indexes {
                    push_zz(idx);
                }
            }
            out.extend_from_slice(body);
            out
        }

        pub fn temporary_error() -> SchemaRegistryError {
            SchemaRegistryError::Temporary {
                kind: RegistryErrorKind::Http5xx,
                detail: "503 Service Unavailable".to_owned(),
            }
        }
    }

    fn sample_snapshot_with_mapping(
        subject: &str,
        format: SchemaFormat,
        definition: &str,
        columns: &[(&str, &str)],
    ) -> Arc<SnapshotStore> {
        let store = test_store();
        let mut snap = store.load_full().as_ref().clone();
        snap.generation = Generation(2);
        snap.routes.generation = Generation(2);
        snap.schemas.generation = Generation(2);
        snap.bundle_hash = BundleHash::ZERO;
        snap.schemas.schemas.insert(
            SchemaId(900),
            SchemaDefinition {
                id: SchemaId(900),
                generation: Generation(1),
                format,
                subject: subject.to_owned(),
                version: 1,
                definition: definition.to_owned(),
                columns: columns
                    .iter()
                    .map(|(path, ty)| ColumnMapping {
                        source_path: (*path).to_owned(),
                        ch_column: (*path).to_owned(),
                        ch_type: (*ty).to_owned(),
                        nullable: false,
                    })
                    .collect(),
            },
        );
        snap.bundle_hash = snap.compute_bundle_hash().unwrap();
        store.activate(None, snap).unwrap();
        store
    }

    #[test]
    fn wire_priority_modes_and_header_conflicts() {
        let framed = [0x00, 0, 0, 0, 42, 0x99, 0x88];
        let mut rec = record(0, &framed);
        rec.headers
            .push((SCHEMA_HEADER.to_owned(), Bytes::from_static(b"7")));
        // Конфликтующий низкоприоритетный header игнорируется при валидном wire ID.
        rec.headers
            .push((SCHEMA_HEADER.to_owned(), Bytes::from_static(b"bad")));
        let wire = resolve_record_schema(
            &rec,
            KafkaSchemaWireFormat::Auto,
            SCHEMA_HEADER,
            SchemaId(1),
        )
        .unwrap();
        assert_eq!(wire.schema_id, SchemaId(42));
        assert_eq!(wire.framed_remainder, Some(&[0x99, 0x88][..]));

        // В режиме Off префикс 0x00 не разбирается, а header должен быть согласованным.
        let mut ok_dup = record(0, br#"{"id":1}"#);
        ok_dup
            .headers
            .push((SCHEMA_HEADER.to_owned(), Bytes::from_static(b"7")));
        ok_dup
            .headers
            .push((SCHEMA_HEADER.to_owned(), Bytes::from_static(b" 7 ")));
        assert_eq!(
            resolve_record_schema(
                &ok_dup,
                KafkaSchemaWireFormat::Off,
                SCHEMA_HEADER,
                SchemaId(1)
            )
            .unwrap()
            .schema_id,
            SchemaId(7)
        );
        ok_dup
            .headers
            .push((SCHEMA_HEADER.to_owned(), Bytes::from_static(b"8")));
        assert!(
            resolve_record_schema(
                &ok_dup,
                KafkaSchemaWireFormat::Off,
                SCHEMA_HEADER,
                SchemaId(1)
            )
            .is_err(),
            "конфликтующие дубликаты заголовка должны отклоняться"
        );

        // Auto: ненулевой первый байт — unframed JSON; повреждённый 0x00 — poison.
        let raw = record(0, br#"{"id":1}"#);
        assert_eq!(
            resolve_record_schema(
                &raw,
                KafkaSchemaWireFormat::Auto,
                SCHEMA_HEADER,
                SchemaId(1)
            )
            .unwrap()
            .schema_id,
            SchemaId(1)
        );
        let broken = record(0, &[0x00, 0, 0]);
        assert!(
            resolve_record_schema(
                &broken,
                KafkaSchemaWireFormat::Auto,
                SCHEMA_HEADER,
                SchemaId(1)
            )
            .is_err()
        );

        // Required: unframed payload отклоняется, даже если header валиден.
        assert!(
            resolve_record_schema(
                &raw,
                KafkaSchemaWireFormat::Required,
                SCHEMA_HEADER,
                SchemaId(1)
            )
            .is_err()
        );
        assert!(
            resolve_record_schema(
                &rec,
                KafkaSchemaWireFormat::Required,
                SCHEMA_HEADER,
                SchemaId(1)
            )
            .is_ok()
        );
    }

    #[tokio::test]
    async fn known_local_confluent_schema_decodes_offline_without_registry() {
        let dir = tempfile::tempdir().unwrap();
        let wal = WalOutbox::open(test_wal_config(dir.path())).await.unwrap();
        let store = test_store();
        let (tx, rx) = mpsc::unbounded_channel();
        let source = Arc::new(MockSource::new(rx));
        let registry = Arc::new(MockRegistry::default());
        let engine = KafkaPullEngine::from_snapshot_with_registry(
            Arc::clone(&source),
            wal.clone(),
            Arc::clone(&store),
            IngressConfig::default(),
            KafkaPullConfig::new("db.events", "cg-local", SchemaId(1)),
            Some(KafkaSchemaRegistryRuntime {
                registry: registry.clone(),
                config: sr_config(),
                stats: None,
            }),
            CancellationToken::new(),
        )
        .unwrap();
        tx.send(KafkaSourceEvent::Rebalance(RebalanceEvent::Assigned(
            KafkaAssignment {
                generation: 1,
                partitions: vec![record(0, b"").partition],
            },
        )))
        .unwrap();
        let mut payload = vec![0x00, 0, 0, 0, 1];
        payload.extend_from_slice(br#"{"id":11,"name":"local"}"#);
        tx.send(KafkaSourceEvent::Records(vec![record(0, &payload)]))
            .unwrap();
        let handle = tokio::spawn(async move { engine.run().await });
        wait_until(|| !source.committed.lock().unwrap().is_empty()).await;
        cancel_and_join(tx, handle).await;

        let entries = wal
            .read(OutboxCursor::default(), ReadLimits::default())
            .await
            .unwrap();
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].metadata.schema_id, SchemaId(1));
        let batch = decode_ipc(&entries[0].payload).unwrap();
        assert_eq!(batch.num_rows(), 1);
        wal.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn remote_unknown_id_writes_dlq_with_wire_id_and_original_payload() {
        let dir = tempfile::tempdir().unwrap();
        let wal = WalOutbox::open(test_wal_config(dir.path())).await.unwrap();
        let store = sample_snapshot_with_mapping(
            "events-value",
            SchemaFormat::JsonSchema,
            r#"{"type":"object","properties":{"id":{"type":"integer"}}}"#,
            &[("id", "UInt64")],
        );
        let registry = Arc::new(MockRegistry::default());
        let (tx, rx) = mpsc::unbounded_channel();
        let source = Arc::new(MockSource::new(rx));
        let engine = KafkaPullEngine::from_snapshot_with_registry(
            Arc::clone(&source),
            wal.clone(),
            store,
            IngressConfig::default(),
            KafkaPullConfig::new("db.events", "cg-404", SchemaId(1)),
            Some(KafkaSchemaRegistryRuntime {
                registry,
                config: sr_config(),
                stats: None,
            }),
            CancellationToken::new(),
        )
        .unwrap();
        tx.send(KafkaSourceEvent::Rebalance(RebalanceEvent::Assigned(
            KafkaAssignment {
                generation: 1,
                partitions: vec![record(0, b"").partition],
            },
        )))
        .unwrap();
        let mut payload = vec![0x00, 0, 0, 0, 55];
        payload.extend_from_slice(br#"{"id":5}"#);
        tx.send(KafkaSourceEvent::Records(vec![record(0, &payload)]))
            .unwrap();
        let handle = tokio::spawn(async move { engine.run().await });
        wait_until(|| !source.committed.lock().unwrap().is_empty()).await;
        cancel_and_join(tx, handle).await;

        let dlq = wal.dlq_entries().await.unwrap();
        assert_eq!(dlq.len(), 1);
        assert_eq!(dlq[0].entry.metadata.schema_id, SchemaId(55));
        assert_eq!(dlq[0].entry.payload.as_ref(), &payload[..]);
        assert!(
            wal.read(OutboxCursor::default(), ReadLimits::default())
                .await
                .unwrap()
                .is_empty()
        );
        wal.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn remote_temporary_error_retries_without_dlq_commit_or_double_count() {
        let dir = tempfile::tempdir().unwrap();
        let wal = WalOutbox::open(test_wal_config(dir.path())).await.unwrap();
        let store = sample_snapshot_with_mapping(
            "events-value",
            SchemaFormat::JsonSchema,
            r#"{"type":"object","properties":{"id":{"type":"integer"}}}"#,
            &[("id", "UInt64")],
        );
        let registry = Arc::new(MockRegistry::default());
        registry.push_error(sr_test_support::temporary_error());
        registry.push_error(sr_test_support::temporary_error());
        registry.insert_schema(test_registry_schema(
            7,
            SchemaFormat::JsonSchema,
            "events-value",
            Some(2),
            r#"{"type":"object","properties":{"id":{"type":"integer"}}}"#,
        ));
        let (tx, rx) = mpsc::unbounded_channel();
        let source = Arc::new(MockSource::new(rx));
        let engine = KafkaPullEngine::from_snapshot_with_registry(
            Arc::clone(&source),
            wal.clone(),
            store,
            IngressConfig::default(),
            KafkaPullConfig::new("db.events", "cg-retry", SchemaId(1)),
            Some(KafkaSchemaRegistryRuntime {
                registry: registry.clone(),
                config: sr_config(),
                stats: None,
            }),
            CancellationToken::new(),
        )
        .unwrap();
        let stats = engine.stats();
        tx.send(KafkaSourceEvent::Rebalance(RebalanceEvent::Assigned(
            KafkaAssignment {
                generation: 1,
                partitions: vec![record(0, b"").partition],
            },
        )))
        .unwrap();
        let mut payload = vec![0x00, 0, 0, 0, 7];
        payload.extend_from_slice(br#"{"id":77}"#);
        tx.send(KafkaSourceEvent::Records(vec![record(0, &payload)]))
            .unwrap();
        let handle = tokio::spawn(async move { engine.run().await });
        wait_until(|| !source.committed.lock().unwrap().is_empty()).await;
        assert!(wal.dlq_entries().await.unwrap().is_empty());
        assert!(*source.paused.lock().unwrap() >= 2);
        assert_eq!(stats.records_total(), 1);
        assert_eq!(stats.registry_retries_total(), 2);
        assert_eq!(registry.calls(), 3);
        cancel_and_join(tx, handle).await;
        wal.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn remote_fatal_auth_stops_engine_without_mass_dlq() {
        let dir = tempfile::tempdir().unwrap();
        let wal = WalOutbox::open(test_wal_config(dir.path())).await.unwrap();
        let store = sample_snapshot_with_mapping(
            "events-value",
            SchemaFormat::JsonSchema,
            r#"{"type":"object","properties":{"id":{"type":"integer"}}}"#,
            &[("id", "UInt64")],
        );
        let registry = Arc::new(MockRegistry::default());
        registry.push_error(SchemaRegistryError::Fatal {
            kind: crate::schema_registry::RegistryErrorKind::Unauthorized,
            detail: "401 Unauthorized".to_owned(),
        });
        let (tx, rx) = mpsc::unbounded_channel();
        let source = Arc::new(MockSource::new(rx));
        let engine = KafkaPullEngine::from_snapshot_with_registry(
            Arc::clone(&source),
            wal.clone(),
            store,
            IngressConfig::default(),
            KafkaPullConfig::new("db.events", "cg-auth", SchemaId(1)),
            Some(KafkaSchemaRegistryRuntime {
                registry,
                config: sr_config(),
                stats: None,
            }),
            CancellationToken::new(),
        )
        .unwrap();
        let handle = tokio::spawn(async move { engine.run().await });
        tx.send(KafkaSourceEvent::Rebalance(RebalanceEvent::Assigned(
            KafkaAssignment {
                generation: 1,
                partitions: vec![record(0, b"").partition],
            },
        )))
        .unwrap();
        let mut payload = vec![0x00, 0, 0, 0, 7];
        payload.extend_from_slice(br#"{"id":77}"#);
        tx.send(KafkaSourceEvent::Records(vec![record(0, &payload)]))
            .unwrap();
        let result = tokio::time::timeout(Duration::from_secs(3), handle)
            .await
            .expect("engine должен остановиться при 401")
            .unwrap();
        assert!(matches!(result, Err(KafkaSourceError::Broker(_))));
        assert!(wal.dlq_entries().await.unwrap().is_empty());
        assert!(source.committed.lock().unwrap().is_empty());
        wal.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn two_protobuf_messages_of_one_schema_id_form_separate_wal_groups() {
        let dir = tempfile::tempdir().unwrap();
        let wal = WalOutbox::open(test_wal_config(dir.path())).await.unwrap();
        let proto = r#"syntax = "proto3"; package demo; message User { uint64 id = 1; string name = 2; } message Order { uint64 id = 1; uint32 quantity = 2; }"#;
        let store = sample_snapshot_with_mapping(
            "demo.User",
            SchemaFormat::Protobuf,
            proto,
            &[("id", "UInt64"), ("name", "String")],
        );
        {
            let mut snap = store.load_full().as_ref().clone();
            snap.generation = Generation(3);
            snap.routes.generation = Generation(3);
            snap.schemas.generation = Generation(3);
            snap.schemas.schemas.insert(
                SchemaId(901),
                SchemaDefinition {
                    id: SchemaId(901),
                    generation: Generation(1),
                    format: SchemaFormat::Protobuf,
                    subject: "demo.Order".to_owned(),
                    version: 1,
                    definition: proto.to_owned(),
                    columns: vec![
                        ColumnMapping {
                            source_path: "id".to_owned(),
                            ch_column: "id".to_owned(),
                            ch_type: "UInt64".to_owned(),
                            nullable: false,
                        },
                        ColumnMapping {
                            source_path: "quantity".to_owned(),
                            ch_column: "quantity".to_owned(),
                            ch_type: "UInt32".to_owned(),
                            nullable: false,
                        },
                    ],
                },
            );
            snap.bundle_hash = snap.compute_bundle_hash().unwrap();
            store.activate(None, snap).unwrap();
        }
        let registry = Arc::new(MockRegistry::default());
        registry.insert_schema(test_registry_schema(
            10,
            SchemaFormat::Protobuf,
            "events-value",
            None,
            proto,
        ));
        let (tx, rx) = mpsc::unbounded_channel();
        let source = Arc::new(MockSource::new(rx));
        let mut sr_cfg = sr_config();
        sr_cfg.subject_name_strategy = KafkaSubjectNameStrategy::RecordName;
        let engine = KafkaPullEngine::from_snapshot_with_registry(
            Arc::clone(&source),
            wal.clone(),
            store,
            IngressConfig::default(),
            KafkaPullConfig::new("db.events", "cg-proto", SchemaId(1)),
            Some(KafkaSchemaRegistryRuntime {
                registry: registry.clone(),
                config: sr_cfg,
                stats: None,
            }),
            CancellationToken::new(),
        )
        .unwrap();
        tx.send(KafkaSourceEvent::Rebalance(RebalanceEvent::Assigned(
            KafkaAssignment {
                generation: 1,
                partitions: vec![record(0, b"").partition],
            },
        )))
        .unwrap();
        // User { id: 7, name: "abc" } и Order { id: 9, quantity: 3 }
        let user = wire_protobuf(10, &[0], &[0x08, 0x07, 0x12, 0x03, b'a', b'b', b'c']);
        let order = wire_protobuf(10, &[1], &[0x08, 0x09, 0x10, 0x03]);
        let user2 = wire_protobuf(10, &[0], &[0x08, 0x0b, 0x12, 0x02, b'd', b'e']);
        tx.send(KafkaSourceEvent::Records(vec![
            record(0, &user),
            record(1, &order),
            record(2, &user2),
        ]))
        .unwrap();
        let handle = tokio::spawn(async move { engine.run().await });
        wait_until(|| !source.committed.lock().unwrap().is_empty()).await;
        assert_eq!(
            registry.calls(),
            3,
            "compiled cache попадает для повторного [0], а raw lookup обслуживается LRU клиента"
        );
        cancel_and_join(tx, handle).await;

        let entries = wal
            .read(OutboxCursor::default(), ReadLimits::default())
            .await
            .unwrap();
        assert_eq!(entries.len(), 2);
        let batches: Vec<_> = entries
            .iter()
            .map(|e| (e.metadata.row_count, decode_ipc(&e.payload).unwrap()))
            .collect();
        let user = batches
            .iter()
            .find(|(_, b)| b.schema().field(1).name() == "name")
            .expect("группа demo.User");
        let order = batches
            .iter()
            .find(|(_, b)| b.schema().field(1).name() == "quantity")
            .expect("группа demo.Order");
        assert_eq!(user.0, 2);
        assert_eq!(order.0, 1);
        assert_eq!(user.1.num_columns(), 2);
        assert_eq!(order.1.num_columns(), 2);
        wal.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn remote_decoders_survive_route_only_reload_and_reset_on_schema_change() {
        let dir = tempfile::tempdir().unwrap();
        let wal = WalOutbox::open(test_wal_config(dir.path())).await.unwrap();
        let store = sample_snapshot_with_mapping(
            "events-value",
            SchemaFormat::JsonSchema,
            r#"{"type":"object","properties":{"id":{"type":"integer"}}}"#,
            &[("id", "UInt64")],
        );
        let registry = Arc::new(MockRegistry::default());
        registry.insert_schema(test_registry_schema(
            7,
            SchemaFormat::JsonSchema,
            "events-value",
            Some(1),
            r#"{"type":"object","properties":{"id":{"type":"integer"}}}"#,
        ));
        let (tx, rx) = mpsc::unbounded_channel();
        let source = Arc::new(MockSource::new(rx));
        let engine = KafkaPullEngine::from_snapshot_with_registry(
            Arc::clone(&source),
            wal.clone(),
            Arc::clone(&store),
            IngressConfig::default(),
            KafkaPullConfig::new("db.events", "cg-reload", SchemaId(1)),
            Some(KafkaSchemaRegistryRuntime {
                registry: registry.clone(),
                config: sr_config(),
                stats: None,
            }),
            CancellationToken::new(),
        )
        .unwrap();
        let before = engine.decoders.load_full();
        // Route-only reload: хеш схем не меняется, Arc реестра и remote-кэш сохраняются.
        let mut route_only = store.load_full().as_ref().clone();
        route_only.generation = Generation(3);
        route_only.routes.generation = Generation(3);
        route_only.bundle_hash = BundleHash::ZERO;
        route_only.created_at_unix_ms += 1;
        store.activate(None, route_only).unwrap();
        let (same, _) = engine.refresh_decoders_if_needed().await.unwrap();
        assert!(Arc::ptr_eq(&before, &same));

        // Изменение схемы: remote compiled cache пересоздаётся, а raw HTTP-кэш клиента сохраняется.
        let mut changed = store.load_full().as_ref().clone();
        changed.generation = Generation(4);
        changed.routes.generation = Generation(4);
        changed.schemas.generation = Generation(4);
        changed.bundle_hash = BundleHash::ZERO;
        changed.schemas.schemas.insert(
            SchemaId(2),
            json_schema(
                2,
                3,
                &["id"],
                r#"{"id":{"type":"integer"}}"#,
                &[("id", "UInt64")],
            ),
        );
        store.activate(None, changed).unwrap();
        let (fresh, _) = engine.refresh_decoders_if_needed().await.unwrap();
        assert!(!Arc::ptr_eq(&before, &fresh));
        assert_eq!(fresh.remote.entries.load().len(), 0);
        let _ = tx;
        let _ = source;
        let _ = wal;
        wal.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn in_flight_batch_keeps_captured_snapshot_during_registry_fetch() {
        let dir = tempfile::tempdir().unwrap();
        let wal = WalOutbox::open(test_wal_config(dir.path())).await.unwrap();
        let store = sample_snapshot_with_mapping(
            "events-value",
            SchemaFormat::JsonSchema,
            r#"{"type":"object","properties":{"id":{"type":"integer"}}}"#,
            &[("id", "UInt64")],
        );
        let old_gen = store.load().generation;
        let old_hash = store.load().bundle_hash;
        let registry = Arc::new(MockRegistry::default());
        registry.set_delay(Duration::from_millis(200));
        registry.insert_schema(test_registry_schema(
            7,
            SchemaFormat::JsonSchema,
            "events-value",
            Some(1),
            r#"{"type":"object","properties":{"id":{"type":"integer"}}}"#,
        ));
        let (tx, rx) = mpsc::unbounded_channel();
        let source = Arc::new(MockSource::new(rx));
        let engine = KafkaPullEngine::from_snapshot_with_registry(
            Arc::clone(&source),
            wal.clone(),
            Arc::clone(&store),
            IngressConfig::default(),
            KafkaPullConfig::new("db.events", "cg-race", SchemaId(1)),
            Some(KafkaSchemaRegistryRuntime {
                registry,
                config: sr_config(),
                stats: None,
            }),
            CancellationToken::new(),
        )
        .unwrap();
        let handle = tokio::spawn(async move { engine.run().await });
        tx.send(KafkaSourceEvent::Rebalance(RebalanceEvent::Assigned(
            KafkaAssignment {
                generation: 1,
                partitions: vec![record(0, b"").partition],
            },
        )))
        .unwrap();
        let mut payload = vec![0x00, 0, 0, 0, 7];
        payload.extend_from_slice(br#"{"id":42}"#);
        tx.send(KafkaSourceEvent::Records(vec![record(0, &payload)]))
            .unwrap();
        tokio::time::sleep(Duration::from_millis(30)).await;
        // Активируем новый снапшот, пока порция ждёт ответ реестра.
        let mut next = store.load_full().as_ref().clone();
        next.generation = Generation(3);
        next.routes.generation = Generation(3);
        next.bundle_hash = BundleHash::ZERO;
        next.created_at_unix_ms += 1;
        let new_gen = next.generation;
        store.activate(None, next).unwrap();
        assert_ne!(new_gen, old_gen);
        wait_until(|| !source.committed.lock().unwrap().is_empty()).await;
        cancel_and_join(tx, handle).await;

        let entries = wal
            .read(OutboxCursor::default(), ReadLimits::default())
            .await
            .unwrap();
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].metadata.schema_generation, old_gen);
        assert_eq!(entries[0].metadata.bundle_hash, old_hash);
        assert_eq!(entries[0].metadata.schema_id, SchemaId(7));
        wal.shutdown().await.unwrap();
    }

    async fn cancel_and_join(
        tx: mpsc::UnboundedSender<KafkaSourceEvent>,
        handle: tokio::task::JoinHandle<Result<(), KafkaSourceError>>,
    ) {
        let (revocation, waiter) = KafkaRevocation::new(KafkaAssignment {
            generation: 1,
            partitions: vec![record(0, b"").partition],
        });
        tx.send(KafkaSourceEvent::Rebalance(RebalanceEvent::Revoked(
            revocation,
        )))
        .unwrap();
        let _ = waiter.wait().await.unwrap();
        drop(tx);
        handle.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn remote_protobuf_references_compile_via_registry() {
        let dir = tempfile::tempdir().unwrap();
        let wal = WalOutbox::open(test_wal_config(dir.path())).await.unwrap();
        let root_proto = r#"syntax = "proto3"; package demo; import "common/id.proto"; message Wrapper { demo.Id id = 1; }"#;
        let ref_proto = r#"syntax = "proto3"; package demo; message Id { uint64 value = 1; }"#;
        let store = sample_snapshot_with_mapping(
            "demo.Wrapper",
            SchemaFormat::Protobuf,
            r#"syntax = "proto3"; package demo; message Wrapper { uint64 id = 1; }"#,
            &[("id.value", "UInt64")],
        );
        let registry = Arc::new(MockRegistry::default());
        let mut root =
            test_registry_schema(11, SchemaFormat::Protobuf, "events-value", None, root_proto);
        root.references = Arc::from(vec![crate::schema_registry::RegistrySchemaReference {
            name: "common/id.proto".to_owned(),
            subject: "common-id".to_owned(),
            version: 1,
        }]);
        registry.insert_schema(root);
        registry.insert_ref(
            "common-id",
            1,
            test_registry_schema(12, SchemaFormat::Protobuf, "common-id", Some(1), ref_proto),
        );
        let (tx, rx) = mpsc::unbounded_channel();
        let source = Arc::new(MockSource::new(rx));
        let mut sr_cfg = sr_config();
        sr_cfg.subject_name_strategy = KafkaSubjectNameStrategy::RecordName;
        let engine = KafkaPullEngine::from_snapshot_with_registry(
            Arc::clone(&source),
            wal.clone(),
            store,
            IngressConfig::default(),
            KafkaPullConfig::new("db.events", "cg-ref", SchemaId(1)),
            Some(KafkaSchemaRegistryRuntime {
                registry,
                config: sr_cfg,
                stats: None,
            }),
            CancellationToken::new(),
        )
        .unwrap();
        tx.send(KafkaSourceEvent::Rebalance(RebalanceEvent::Assigned(
            KafkaAssignment {
                generation: 1,
                partitions: vec![record(0, b"").partition],
            },
        )))
        .unwrap();
        // Wrapper { id: Id { value: 42 } }
        let payload = wire_protobuf(11, &[0], &[0x0a, 0x02, 0x08, 0x2a]);
        tx.send(KafkaSourceEvent::Records(vec![record(0, &payload)]))
            .unwrap();
        let handle = tokio::spawn(async move { engine.run().await });
        wait_until(|| !source.committed.lock().unwrap().is_empty()).await;
        cancel_and_join(tx, handle).await;

        let entries = wal
            .read(OutboxCursor::default(), ReadLimits::default())
            .await
            .unwrap();
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].metadata.row_count, 1);
        wal.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn remote_invalid_schema_and_reference_errors_become_poison_dlq() {
        use crate::schema_registry::RegistrySchemaReference;

        let dir = tempfile::tempdir().unwrap();
        let wal = WalOutbox::open(test_wal_config(dir.path())).await.unwrap();
        let store = sample_snapshot_with_mapping(
            "events-value",
            SchemaFormat::JsonSchema,
            r#"{"type":"object","properties":{"id":{"type":"integer"}}}"#,
            &[("id", "UInt64")],
        );
        let registry = Arc::new(MockRegistry::default());
        // Неподдерживаемый schemaType / oversized схема от клиента реестра.
        registry.push_error(SchemaRegistryError::InvalidSchema {
            reason: "неподдерживаемый schemaType \"THRIFT\"".to_owned(),
        });
        // Ссылка на отсутствующий subject/version (404 внутри references).
        let mut missing_ref = test_registry_schema(
            52,
            SchemaFormat::Protobuf,
            "events-value",
            None,
            "message M {}",
        );
        missing_ref.references = Arc::from(vec![RegistrySchemaReference {
            name: "missing.proto".to_owned(),
            subject: "missing-ref".to_owned(),
            version: 1,
        }]);
        registry.insert_schema(missing_ref);
        // Превышение лимита глубины references (max_reference_depth = 1).
        let mut root = test_registry_schema(
            53,
            SchemaFormat::Protobuf,
            "events-value",
            None,
            "message R {}",
        );
        root.references = Arc::from(vec![RegistrySchemaReference {
            name: "a.proto".to_owned(),
            subject: "chain-a".to_owned(),
            version: 1,
        }]);
        registry.insert_schema(root);
        let mut ref_a = test_registry_schema(
            54,
            SchemaFormat::Protobuf,
            "chain-a",
            Some(1),
            "message A {}",
        );
        ref_a.references = Arc::from(vec![RegistrySchemaReference {
            name: "b.proto".to_owned(),
            subject: "chain-b".to_owned(),
            version: 1,
        }]);
        registry.insert_ref("chain-a", 1, ref_a);
        registry.insert_ref(
            "chain-b",
            1,
            test_registry_schema(
                55,
                SchemaFormat::Protobuf,
                "chain-b",
                Some(1),
                "message B {}",
            ),
        );

        let (tx, rx) = mpsc::unbounded_channel();
        let source = Arc::new(MockSource::new(rx));
        let mut cfg = sr_config();
        cfg.max_reference_depth = 1;
        let engine = KafkaPullEngine::from_snapshot_with_registry(
            Arc::clone(&source),
            wal.clone(),
            store,
            IngressConfig::default(),
            KafkaPullConfig::new("db.events", "cg-invalid", SchemaId(1)),
            Some(KafkaSchemaRegistryRuntime {
                registry,
                config: cfg,
                stats: None,
            }),
            CancellationToken::new(),
        )
        .unwrap();
        tx.send(KafkaSourceEvent::Rebalance(RebalanceEvent::Assigned(
            KafkaAssignment {
                generation: 1,
                partitions: vec![record(0, b"").partition],
            },
        )))
        .unwrap();
        let payloads: Vec<Vec<u8>> = [51u32, 52, 53]
            .into_iter()
            .map(|id| {
                let mut p = vec![0x00];
                p.extend_from_slice(&id.to_be_bytes());
                p.extend_from_slice(br#"{"id":1}"#);
                p
            })
            .collect();
        tx.send(KafkaSourceEvent::Records(vec![
            record(0, &payloads[0]),
            record(1, &payloads[1]),
            record(2, &payloads[2]),
            record_with_schema(3, 1, br#"{"id":10,"name":"ok"}"#),
        ]))
        .unwrap();

        let handle = tokio::spawn(async move { engine.run().await });
        wait_until(|| !source.committed.lock().unwrap().is_empty()).await;
        cancel_and_join(tx, handle).await;

        let dlq = wal.dlq_entries().await.unwrap();
        assert_eq!(
            dlq.len(),
            3,
            "все три ошибки схемы/references должны стать poison"
        );
        for (entry, original) in dlq.iter().zip(payloads.iter()) {
            assert_eq!(entry.entry.payload.as_ref(), original.as_slice());
        }
        let entries = wal
            .read(OutboxCursor::default(), ReadLimits::default())
            .await
            .unwrap();
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].metadata.schema_id, SchemaId(1));
        wal.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn local_protobuf_with_wire_id_parses_message_indexes() {
        let dir = tempfile::tempdir().unwrap();
        let wal = WalOutbox::open(test_wal_config(dir.path())).await.unwrap();
        let proto = r#"syntax = "proto3"; package demo; message User { uint64 id = 1; string name = 2; } message Order { uint64 id = 1; uint32 quantity = 2; }"#;
        let store = sample_snapshot_with_mapping(
            "events-demo.User",
            SchemaFormat::Protobuf,
            proto,
            &[("id", "UInt64"), ("name", "String")],
        );
        {
            let mut snap = store.load_full().as_ref().clone();
            snap.generation = Generation(3);
            snap.routes.generation = Generation(3);
            snap.schemas.generation = Generation(3);
            snap.schemas.schemas.insert(
                SchemaId(5),
                SchemaDefinition {
                    id: SchemaId(5),
                    generation: Generation(1),
                    format: SchemaFormat::Protobuf,
                    subject: "events-demo.User".to_owned(),
                    version: 1,
                    definition: proto.to_owned(),
                    columns: vec![
                        ColumnMapping {
                            source_path: "id".to_owned(),
                            ch_column: "id".to_owned(),
                            ch_type: "UInt64".to_owned(),
                            nullable: false,
                        },
                        ColumnMapping {
                            source_path: "name".to_owned(),
                            ch_column: "name".to_owned(),
                            ch_type: "String".to_owned(),
                            nullable: false,
                        },
                    ],
                },
            );
            snap.bundle_hash = snap.compute_bundle_hash().unwrap();
            store.activate(None, snap).unwrap();
        }
        let registry = Arc::new(MockRegistry::default());
        let (tx, rx) = mpsc::unbounded_channel();
        let source = Arc::new(MockSource::new(rx));
        let mut cfg = sr_config();
        cfg.subject_name_strategy = KafkaSubjectNameStrategy::TopicRecordName;
        let engine = KafkaPullEngine::from_snapshot_with_registry(
            Arc::clone(&source),
            wal.clone(),
            store,
            IngressConfig::default(),
            KafkaPullConfig::new("db.events", "cg-local-pb", SchemaId(5)),
            Some(KafkaSchemaRegistryRuntime {
                registry: registry.clone(),
                config: cfg,
                stats: None,
            }),
            CancellationToken::new(),
        )
        .unwrap();
        tx.send(KafkaSourceEvent::Rebalance(RebalanceEvent::Assigned(
            KafkaAssignment {
                generation: 1,
                partitions: vec![record(0, b"").partition],
            },
        )))
        .unwrap();
        let user = wire_protobuf(5, &[0], &[0x08, 0x07, 0x12, 0x03, b'a', b'b', b'c']);
        let order = wire_protobuf(5, &[1], &[0x08, 0x09, 0x10, 0x03]);
        tx.send(KafkaSourceEvent::Records(vec![
            record(0, &user),
            record(1, &order),
        ]))
        .unwrap();
        let handle = tokio::spawn(async move { engine.run().await });
        wait_until(|| !source.committed.lock().unwrap().is_empty()).await;
        cancel_and_join(tx, handle).await;

        assert_eq!(registry.calls(), 0, "локальный wire ID не ходит в HTTP");
        let entries = wal
            .read(OutboxCursor::default(), ReadLimits::default())
            .await
            .unwrap();
        assert_eq!(entries.len(), 1);
        let batch = decode_ipc(&entries[0].payload).unwrap();
        assert_eq!(batch.num_rows(), 1);
        let dlq = wal.dlq_entries().await.unwrap();
        assert_eq!(dlq.len(), 1);
        assert_eq!(dlq[0].entry.payload.as_ref(), &order[..]);
        wal.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn remote_decoder_cache_separates_mappings_for_same_id_on_two_topics() {
        let dir = tempfile::tempdir().unwrap();
        let wal = WalOutbox::open(test_wal_config(dir.path())).await.unwrap();
        let json_def = r#"{"type":"object","properties":{"id":{"type":"integer"},"name":{"type":"string"},"value":{"type":"integer"}}}"#;
        let store = sample_snapshot_with_mapping(
            "topic_a-value",
            SchemaFormat::JsonSchema,
            json_def,
            &[("id", "UInt64"), ("name", "String")],
        );
        {
            let mut snap = store.load_full().as_ref().clone();
            snap.generation = Generation(3);
            snap.routes.generation = Generation(3);
            snap.schemas.generation = Generation(3);
            snap.schemas.schemas.insert(
                SchemaId(901),
                SchemaDefinition {
                    id: SchemaId(901),
                    generation: Generation(1),
                    format: SchemaFormat::JsonSchema,
                    subject: "topic_b-value".to_owned(),
                    version: 1,
                    definition: json_def.to_owned(),
                    columns: vec![
                        ColumnMapping {
                            source_path: "id".to_owned(),
                            ch_column: "id".to_owned(),
                            ch_type: "UInt64".to_owned(),
                            nullable: false,
                        },
                        ColumnMapping {
                            source_path: "value".to_owned(),
                            ch_column: "value".to_owned(),
                            ch_type: "Int64".to_owned(),
                            nullable: false,
                        },
                    ],
                },
            );
            snap.bundle_hash = snap.compute_bundle_hash().unwrap();
            store.activate(None, snap).unwrap();
        }
        let registry = Arc::new(MockRegistry::default());
        registry.insert_schema(test_registry_schema(
            7,
            SchemaFormat::JsonSchema,
            "topic_a-value",
            None,
            json_def,
        ));
        let (tx, rx) = mpsc::unbounded_channel();
        let source = Arc::new(MockSource::new(rx));
        let engine = KafkaPullEngine::from_snapshot_with_registry(
            Arc::clone(&source),
            wal.clone(),
            store,
            IngressConfig::default(),
            KafkaPullConfig::new("db.events", "cg-topics", SchemaId(1)),
            Some(KafkaSchemaRegistryRuntime {
                registry,
                config: sr_config(),
                stats: None,
            }),
            CancellationToken::new(),
        )
        .unwrap();
        let part_a = KafkaPartition {
            topic: "topic_a".to_owned(),
            partition: 0,
        };
        let part_b = KafkaPartition {
            topic: "topic_b".to_owned(),
            partition: 0,
        };
        tx.send(KafkaSourceEvent::Rebalance(RebalanceEvent::Assigned(
            KafkaAssignment {
                generation: 1,
                partitions: vec![part_a.clone(), part_b.clone()],
            },
        )))
        .unwrap();
        let mut rec_a = record(0, &[0x00, 0, 0, 0, 7]);
        rec_a.partition = part_a.clone();
        rec_a.payload = Bytes::from_static(b"\x00\x00\x00\x00\x07{\"id\":1,\"name\":\"alice\"}");
        let mut rec_b = record(0, &[0x00, 0, 0, 0, 7]);
        rec_b.partition = part_b.clone();
        rec_b.payload = Bytes::from_static(b"\x00\x00\x00\x00\x07{\"id\":2,\"value\":20}");
        tx.send(KafkaSourceEvent::Records(vec![rec_a, rec_b]))
            .unwrap();

        let mut handle = tokio::spawn(async move { engine.run().await });
        tokio::select! {
            res = &mut handle => panic!("engine завершился раньше commit: {res:?}"),
            _ = wait_until(|| !source.committed.lock().unwrap().is_empty()) => {}
        }
        cancel_and_join(tx, handle).await;

        let entries = wal
            .read(OutboxCursor::default(), ReadLimits::default())
            .await
            .unwrap();
        assert_eq!(
            entries.len(),
            2,
            "одинаковый remote ID на разных topics обязан использовать разные mapping"
        );
        let schemas: Vec<Vec<String>> = entries
            .iter()
            .map(|e| {
                decode_ipc(&e.payload)
                    .unwrap()
                    .schema()
                    .fields()
                    .iter()
                    .map(|f| f.name().clone())
                    .collect()
            })
            .collect();
        assert!(schemas.contains(&vec!["id".to_owned(), "name".to_owned()]));
        assert!(schemas.contains(&vec!["id".to_owned(), "value".to_owned()]));
        wal.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn remote_decoder_cache_hits_on_repeated_json_title_and_avro_record() {
        use crate::telemetry::{KafkaMetrics, MetricsCollector, Telemetry};

        for (format, remote_def, local_def, wire_datum) in [
            (
                SchemaFormat::JsonSchema,
                r#"{"title":"Evt","type":"object","properties":{"id":{"type":"integer"}}}"#,
                r#"{"type":"object","properties":{"id":{"type":"integer"}}}"#,
                &b"{\"id\":7}"[..],
            ),
            (
                SchemaFormat::Avro,
                r#"{"type":"record","name":"Evt","fields":[{"name":"id","type":"long"}]}"#,
                r#"{"type":"record","name":"Placeholder","fields":[{"name":"id","type":"long"}]}"#,
                &b"\x0e"[..],
            ),
        ] {
            let dir = tempfile::tempdir().unwrap();
            let wal = WalOutbox::open(test_wal_config(dir.path())).await.unwrap();
            let store = sample_snapshot_with_mapping(
                "events-value",
                format,
                local_def,
                &[("id", "UInt64")],
            );
            let registry = Arc::new(MockRegistry::default());
            registry.insert_schema(test_registry_schema(
                7,
                format,
                "events-value",
                Some(1),
                remote_def,
            ));
            let (tx, rx) = mpsc::unbounded_channel();
            let source = Arc::new(MockSource::new(rx));
            let kafka_metrics = Arc::new(KafkaMetrics::new(Arc::new(KafkaPullStats::default())));
            let stats = kafka_metrics.enable_schema_registry();
            let collector: Arc<dyn MetricsCollector> = kafka_metrics.clone();
            let telemetry = Telemetry::new();
            telemetry.register_collector(collector);
            let engine = KafkaPullEngine::from_snapshot_with_registry(
                Arc::clone(&source),
                wal.clone(),
                store,
                IngressConfig::default(),
                KafkaPullConfig::new("db.events", "cg-cache-hit", SchemaId(1)),
                Some(KafkaSchemaRegistryRuntime {
                    registry,
                    config: sr_config(),
                    stats: Some(stats),
                }),
                CancellationToken::new(),
            )
            .unwrap();
            tx.send(KafkaSourceEvent::Rebalance(RebalanceEvent::Assigned(
                KafkaAssignment {
                    generation: 1,
                    partitions: vec![KafkaPartition {
                        topic: "events".to_owned(),
                        partition: 0,
                    }],
                },
            )))
            .unwrap();
            let mut payload = vec![0x00, 0, 0, 0, 7];
            payload.extend_from_slice(wire_datum);
            let records = (0..2).map(|offset| record(offset, &payload)).collect();
            tx.send(KafkaSourceEvent::Records(records)).unwrap();

            let mut handle = tokio::spawn(async move { engine.run().await });
            tokio::select! {
                res = &mut handle => panic!("engine завершился раньше commit: {res:?}"),
                _ = wait_until(|| !source.committed.lock().unwrap().is_empty()) => {}
            }
            cancel_and_join(tx, handle).await;

            let rendered = telemetry.render_prometheus();
            let decoder_metric = |name: &str| -> u64 {
                rendered
                    .lines()
                    .find(|l| l.starts_with(&format!("{name}{{cache=\"decoder\"}}")))
                    .and_then(|l| l.split_whitespace().last())
                    .and_then(|v| v.parse().ok())
                    .unwrap_or(0)
            };
            assert_eq!(
                decoder_metric("rouse_kafka_schema_registry_cache_hits_total"),
                1,
                "{format:?}: повторная запись обязана попасть в кэш декодеров: {rendered}"
            );
            assert_eq!(
                decoder_metric("rouse_kafka_schema_registry_cache_misses_total"),
                1,
                "{format:?}: компиляция обязана быть ровно одна: {rendered}"
            );
            wal.shutdown().await.unwrap();
        }
    }

    fn memory_test_store() -> Arc<SnapshotStore> {
        let base = test_store();
        let mut snap = (*base.load_full()).clone();
        let mut mem_route = snap.routes.streams.get("db.events").unwrap().clone();
        mem_route.storage = rouse_core::StorageBackend::Memory;
        snap.routes.streams.insert("db.mem".to_owned(), mem_route);
        snap.bundle_hash = snap.compute_bundle_hash().unwrap();
        let store = SnapshotStore::default();
        store.activate(None, snap).unwrap();
        Arc::new(store)
    }

    fn part_zero() -> KafkaPartition {
        record(0, b"").partition
    }

    fn assigned_zero() -> KafkaSourceEvent {
        KafkaSourceEvent::Rebalance(RebalanceEvent::Assigned(KafkaAssignment {
            generation: 1,
            partitions: vec![part_zero()],
        }))
    }

    async fn wait_pending_count(mem: &Arc<rouse_store::InMemoryOutbox>, expected: u64) {
        tokio::time::timeout(Duration::from_secs(4), async {
            while mem.checkpoint().await.unwrap().pending_count != expected {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("pending_count не достиг ожидаемого значения");
    }

    #[tokio::test]
    async fn memory_route_commits_only_delivered_prefix_without_disk_dedup_journal() {
        let dir = tempfile::tempdir().unwrap();
        let wal = WalOutbox::open(test_wal_config(dir.path())).await.unwrap();
        let store = memory_test_store();
        let mem = Arc::new(rouse_store::InMemoryOutbox::with_limits(
            64 << 20,
            10_000,
            1024,
        ));
        let router = OutboxRouter::new(wal.clone(), Some(Arc::clone(&mem)), Arc::clone(&store));
        let (tx, rx) = mpsc::unbounded_channel();
        let source = Arc::new(MockSource::new(rx));
        let cancel = CancellationToken::new();
        let engine = KafkaPullEngine::from_snapshot(
            Arc::clone(&source),
            router,
            Arc::clone(&store),
            IngressConfig::default(),
            KafkaPullConfig::new("db.mem", "cg-mem-prefix", SchemaId(1)),
            cancel.clone(),
        )
        .unwrap();

        tx.send(assigned_zero()).unwrap();
        tx.send(KafkaSourceEvent::Records(vec![
            record_with_schema(0, 1, br#"{"id":10,"name":"a"}"#),
            record_with_schema(1, 2, br#"{"id":20,"value":5}"#),
        ]))
        .unwrap();

        let handle = tokio::spawn(async move { engine.run().await });
        wait_pending_count(&mem, 2).await;

        // Ни один кадр не ушёл в дисковый WAL и журнал дедупликации не открывался.
        assert!(
            wal.read(OutboxCursor::default(), ReadLimits::default())
                .await
                .unwrap()
                .is_empty()
        );
        assert!(!dir.path().join("kafka_dedup.log").exists());
        assert!(!dir.path().join("kafka_dedup.lock").exists());
        assert!(source.committed.lock().unwrap().is_empty());

        let pending = mem
            .read(OutboxCursor::default(), ReadLimits::default())
            .await
            .unwrap();
        let a_id = pending
            .iter()
            .find(|e| e.metadata.schema_id == SchemaId(1))
            .unwrap()
            .metadata
            .batch_id;
        let b_id = pending
            .iter()
            .find(|e| e.metadata.schema_id == SchemaId(2))
            .unwrap()
            .metadata
            .batch_id;

        // Сначала доставлен batch со смещением 1 (за дырой на смещении 0) — коммитить нельзя.
        mem.mark_delivered(b_id).await.unwrap();
        tokio::time::sleep(Duration::from_millis(700)).await;
        assert!(
            source.committed.lock().unwrap().is_empty(),
            "дырка на offset 0 не должна перепрыгиваться"
        );

        // Теперь доставлен и первый батч: следующий тик коммитит next_offset = 2.
        mem.mark_delivered(a_id).await.unwrap();
        wait_until(|| {
            source
                .committed
                .lock()
                .unwrap()
                .last()
                .map(|c| c.next_offset)
                == Some(KafkaOffset(2))
        })
        .await;

        cancel.cancel();
        drop(tx);
        handle.await.unwrap().unwrap();
        wal.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn memory_route_poison_and_ram_dlq_commit_only_after_disk_dlq() {
        let dir = tempfile::tempdir().unwrap();
        let wal = WalOutbox::open(test_wal_config(dir.path())).await.unwrap();
        let store = memory_test_store();
        let mem = Arc::new(rouse_store::InMemoryOutbox::with_limits(
            64 << 20,
            10_000,
            1024,
        ));
        let router = OutboxRouter::new(wal.clone(), Some(Arc::clone(&mem)), Arc::clone(&store));
        let (tx, rx) = mpsc::unbounded_channel();
        let source = Arc::new(MockSource::new(rx));
        let cancel = CancellationToken::new();
        let drainer_cancel = cancel.clone();
        let drainer_mem = Arc::clone(&mem);
        let drainer_wal = wal.clone();
        let drainer_handle = tokio::spawn(crate::delivery::run_memory_dlq_drainer(
            drainer_mem,
            drainer_wal,
            drainer_cancel,
        ));
        let engine = KafkaPullEngine::from_snapshot(
            Arc::clone(&source),
            router,
            Arc::clone(&store),
            IngressConfig::default(),
            KafkaPullConfig::new("db.mem", "cg-mem-dlq", SchemaId(1)),
            cancel.clone(),
        )
        .unwrap();

        tx.send(assigned_zero()).unwrap();
        tx.send(KafkaSourceEvent::Records(vec![
            record(0, br#"{"id":1,"name":"ok"}"#),
            record(1, b"broken-json"),
        ]))
        .unwrap();

        let handle = tokio::spawn(async move { engine.run().await });
        tokio::time::timeout(Duration::from_secs(4), async {
            while wal.dlq_entries().await.unwrap().is_empty()
                || mem.checkpoint().await.unwrap().pending_count != 1
            {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("poison не записан на диск или RAM-батч не появился");

        // Несмотря на durable poison на offset 1, незавершённый RAM offset 0 не пускает коммит.
        tokio::time::sleep(Duration::from_millis(700)).await;
        assert!(source.committed.lock().unwrap().is_empty());

        // Permanent CH ошибка переводит RAM-батч в RAM-DLQ, но offset не коммитится до записи на диск.
        let batch_id = mem
            .read(OutboxCursor::default(), ReadLimits::default())
            .await
            .unwrap()[0]
            .metadata
            .batch_id;
        mem.mark_dlq(
            batch_id,
            DlqReason::clickhouse_permanent(Some(400), Some(16), "bad column".to_owned()),
        )
        .await
        .unwrap();

        wait_until(|| {
            source
                .committed
                .lock()
                .unwrap()
                .last()
                .map(|c| c.next_offset)
                == Some(KafkaOffset(2))
        })
        .await;
        let disk_dlq = wal.dlq_entries().await.unwrap();
        assert_eq!(
            disk_dlq.len(),
            2,
            "poison и перенесённый RAM-DLQ лежат на диске"
        );
        assert!(disk_dlq.iter().all(|e| !e.entry.payload.is_empty()));
        assert!(
            mem.dlq_entries().unwrap().is_empty(),
            "RAM-DLQ опустошён переносом"
        );

        cancel.cancel();
        drop(tx);
        handle.await.unwrap().unwrap();
        drainer_handle.await.unwrap();
        wal.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn memory_route_revoked_aborts_without_commit() {
        let dir = tempfile::tempdir().unwrap();
        let wal = WalOutbox::open(test_wal_config(dir.path())).await.unwrap();
        let store = memory_test_store();
        let mem = Arc::new(rouse_store::InMemoryOutbox::with_limits(
            64 << 20,
            10_000,
            1024,
        ));
        let router = OutboxRouter::new(wal.clone(), Some(Arc::clone(&mem)), Arc::clone(&store));
        let (tx, rx) = mpsc::unbounded_channel();
        let source = Arc::new(MockSource::new(rx));
        let cancel = CancellationToken::new();
        let engine = KafkaPullEngine::from_snapshot(
            Arc::clone(&source),
            router,
            Arc::clone(&store),
            IngressConfig::default(),
            KafkaPullConfig::new("db.mem", "cg-mem-revoke", SchemaId(1)),
            cancel.clone(),
        )
        .unwrap();

        tx.send(assigned_zero()).unwrap();
        tx.send(KafkaSourceEvent::Records(vec![
            record(0, br#"{"id":1,"name":"a"}"#),
            record(1, br#"{"id":2,"name":"b"}"#),
        ]))
        .unwrap();
        let handle = tokio::spawn(async move { engine.run().await });
        wait_pending_count(&mem, 1).await;

        let (revocation, waiter) = KafkaRevocation::new(KafkaAssignment {
            generation: 1,
            partitions: vec![part_zero()],
        });
        tx.send(KafkaSourceEvent::Rebalance(RebalanceEvent::Revoked(
            revocation,
        )))
        .unwrap();
        assert_eq!(waiter.wait().await.unwrap(), RevocationOutcome::Aborted);

        // Даже если старый RAM-батч позже доедет до CH, после Revoked offsets не коммитятся.
        let batch_id = mem
            .read(OutboxCursor::default(), ReadLimits::default())
            .await
            .unwrap()[0]
            .metadata
            .batch_id;
        mem.mark_delivered(batch_id).await.unwrap();
        tokio::time::sleep(Duration::from_millis(700)).await;
        assert!(source.committed.lock().unwrap().is_empty());

        cancel.cancel();
        drop(tx);
        handle.await.unwrap().unwrap();
        wal.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn memory_duplicate_batch_of_pending_original_never_loses_or_early_commits_offsets() {
        let dir = tempfile::tempdir().unwrap();
        let wal = WalOutbox::open(test_wal_config(dir.path())).await.unwrap();
        let store = memory_test_store();
        let mem = Arc::new(rouse_store::InMemoryOutbox::with_limits(
            64 << 20,
            10_000,
            1024,
        ));
        let router = OutboxRouter::new(wal.clone(), Some(Arc::clone(&mem)), Arc::clone(&store));
        let (tx, rx) = mpsc::unbounded_channel();
        let source = Arc::new(MockSource::new(rx));
        let cancel = CancellationToken::new();
        let engine = KafkaPullEngine::from_snapshot(
            Arc::clone(&source),
            router,
            Arc::clone(&store),
            IngressConfig::default(),
            KafkaPullConfig::new("db.mem", "cg-mem-dup", SchemaId(1)),
            cancel.clone(),
        )
        .unwrap();

        tx.send(assigned_zero()).unwrap();
        tx.send(KafkaSourceEvent::Records(vec![
            record(0, br#"{"id":1,"name":"a"}"#),
            record(1, br#"{"id":2,"name":"b"}"#),
        ]))
        .unwrap();
        let handle = tokio::spawn(async move { engine.run().await });
        wait_pending_count(&mem, 1).await;

        // DeliveryLoop в тесте не запущен: RAM-батч Pending. Повторная порция тех же offsets
        // даёт тот же batch_id -> DuplicateBatch + deduplicated=true при Pending оригинале.
        tx.send(KafkaSourceEvent::Records(vec![
            record(0, br#"{"id":1,"name":"a"}"#),
            record(1, br#"{"id":2,"name":"b"}"#),
        ]))
        .unwrap();
        tokio::time::sleep(Duration::from_millis(700)).await;
        assert!(
            source.committed.lock().unwrap().is_empty(),
            "DuplicateBatch незавершённого кадра не должен коммитить offsets раньше CH ACK"
        );

        // Подтверждаем оригинальный RAM-батч: listener обязан разрешить offsets (не зависнуть).
        let batch_id = mem
            .read(OutboxCursor::default(), ReadLimits::default())
            .await
            .unwrap()[0]
            .metadata
            .batch_id;
        mem.mark_delivered(batch_id).await.unwrap();
        wait_until(|| {
            source
                .committed
                .lock()
                .unwrap()
                .last()
                .map(|c| (c.partition.partition, c.next_offset))
                == Some((0, KafkaOffset(2)))
        })
        .await;

        cancel.cancel();
        drop(tx);
        handle.await.unwrap().unwrap();
        wal.shutdown().await.unwrap();
    }

    fn mk_ram_test_entry() -> NewOutboxEntry {
        NewOutboxEntry {
            metadata: BatchMetadata {
                batch_id: BatchId::new(),
                bundle_hash: BundleHash::ZERO,
                schema_id: SchemaId(1),
                schema_generation: Generation::INITIAL,
                route_generation: Generation::INITIAL,
                stream: "db.mem".to_owned(),
                target: RouteTarget::DefaultPool,
                format: PayloadFormat::ArrowIpc,
                compression: Compression::None,
                row_count: 1,
                uncompressed_bytes: 1,
                created_at_unix_ms: 1,
                pinned_route: None,
            },
            payload: Bytes::from_static(b"x"),
            durability: Durability::Relaxed,
            table_quota: rouse_store::TableQuota::default(),
            #[cfg(feature = "otel")]
            trace_context: None,
            columns: Vec::new(),
            body_kind: rouse_store::BodyKind::default(),
        }
    }

    #[tokio::test]
    async fn memory_duplicate_from_ram_dlq_resolves_offsets_only_after_disk_dlq_persist() {
        let outbox = Arc::new(rouse_store::InMemoryOutbox::with_limits(1 << 20, 100, 100));
        let tracker = MemoryCommitTracker::new();
        let _reg = attach_memory_listener(&outbox, &tracker);
        let p = part_zero();
        let part_filter = [p.clone()];

        // Предварительная регистрация (как в flush_group ДО append), затем оригинал в RAM и дубль.
        let e = mk_ram_test_entry();
        let batch_id = e.metadata.batch_id;
        tracker.register_batch(batch_id, &[(p.clone(), 5), (p.clone(), 6)]);
        outbox.append(e).await.unwrap();
        let mut dup = mk_ram_test_entry();
        dup.metadata.batch_id = batch_id;
        let err = outbox.append(dup).await.unwrap_err();
        assert!(matches!(err, rouse_store::OutboxError::DuplicateBatch(_)));

        // Оригинал ушёл в RAM-DLQ ДО записи на диск: is_pending_batch=false, но offsets НЕ разрешены.
        outbox
            .mark_dlq(
                batch_id,
                DlqReason::clickhouse_permanent(Some(400), None, "permanent".into()),
            )
            .await
            .unwrap();
        assert!(
            !outbox.is_pending_batch(batch_id),
            "из активного Pending удалён"
        );
        assert!(
            outbox.lookup_batch(batch_id).await.is_some(),
            "ack ещё виден в кэше"
        );
        assert_eq!(
            tracker.pending_offset_count(),
            2,
            "RAM-DLQ ещё не на диске — offsets висят"
        );
        assert_eq!(
            tracker
                .commit_candidates(&part_filter)
                .first()
                .map(|c| c.next_offset),
            Some(KafkaOffset(5)),
            "кандидат коммита не перескакивает через неразрешённые offsets 5 и 6"
        );

        // Только durable перенос drainer'ом и remove_dlq (`DlqPersisted`) разрешает offsets.
        outbox.remove_dlq(&[batch_id]).unwrap();
        assert_eq!(tracker.pending_offset_count(), 0);
        assert_eq!(
            tracker
                .commit_candidates(&part_filter)
                .first()
                .map(|c| c.next_offset),
            Some(KafkaOffset(7)),
            "после DlqPersisted offsets 5 и 6 вошли в коммит-префикс"
        );
    }

    #[tokio::test]
    async fn memory_delivered_inflight_duplicate_resolves_by_listener_and_post_delivery_is_new_append()
     {
        let outbox = Arc::new(rouse_store::InMemoryOutbox::with_limits(1 << 20, 100, 100));
        let tracker = MemoryCommitTracker::new();
        let _reg = attach_memory_listener(&outbox, &tracker);
        let p = part_zero();
        let part_filter = [p.clone()];

        // Случай дубля ПОСЛЕ регистрации: DuplicateBatch вернулся, пока оригинал Pending, затем
        // оригинал доставлен — событие Delivered после регистрации снимает offsets без ручного resolve.
        let e = mk_ram_test_entry();
        let batch_id = e.metadata.batch_id;
        tracker.register_batch(batch_id, &[(p.clone(), 0), (p.clone(), 1)]);
        outbox.append(e).await.unwrap();
        let mut dup = mk_ram_test_entry();
        dup.metadata.batch_id = batch_id;
        assert!(matches!(
            outbox.append(dup).await.unwrap_err(),
            rouse_store::OutboxError::DuplicateBatch(_)
        ));
        outbox.mark_delivered(batch_id).await.unwrap();
        assert_eq!(tracker.pending_offset_count(), 0);
        assert_eq!(
            tracker
                .commit_candidates(&part_filter)
                .first()
                .map(|c| c.next_offset),
            Some(KafkaOffset(2))
        );

        // Уже Delivered ДО текущего append кадр НЕ даёт DuplicateBatch (by_batch_id только Pending):
        // повторный append идёт как новый RAM-кадр со своим Delivered и закрывает свои offsets сам.
        let e2 = mk_ram_test_entry();
        let id2 = e2.metadata.batch_id;
        outbox.append(e2).await.unwrap();
        outbox.mark_delivered(id2).await.unwrap();
        assert!(
            outbox.lookup_batch(id2).await.is_some(),
            "в кэше ack только для lookup, не для append"
        );
        tracker.register_batch(id2, &[(p.clone(), 2)]);
        let mut again = mk_ram_test_entry();
        again.metadata.batch_id = id2;
        let re_append = outbox
            .append(again)
            .await
            .expect("повтор после Delivered — новый append, не DuplicateBatch");
        assert_ne!(re_append.sequence, 0);
        assert_eq!(tracker.pending_offset_count(), 1);
        outbox.mark_delivered(id2).await.unwrap();
        assert_eq!(
            tracker.pending_offset_count(),
            0,
            "новый Delivered закрывает повторную запись"
        );
        assert_eq!(
            tracker
                .commit_candidates(&part_filter)
                .first()
                .map(|c| c.next_offset),
            Some(KafkaOffset(3))
        );
    }

    #[tokio::test]
    async fn memory_unavailable_ingest_retries_without_engine_exit_until_cancel() {
        let dir = tempfile::tempdir().unwrap();
        let wal = WalOutbox::open(test_wal_config(dir.path())).await.unwrap();
        let store = memory_test_store();
        let mem = Arc::new(rouse_store::InMemoryOutbox::with_limits(
            64 << 20,
            10_000,
            1024,
        ));
        let router = OutboxRouter::new(wal.clone(), Some(Arc::clone(&mem)), Arc::clone(&store));
        let (tx, rx) = mpsc::unbounded_channel();
        let source = Arc::new(MockSource::new(rx));
        let cancel = CancellationToken::new();
        let mut pull_cfg = KafkaPullConfig::new("db.mem", "cg-unavail", SchemaId(1));
        pull_cfg.retry_backoff = Duration::from_millis(5);
        let engine = Arc::new(
            KafkaPullEngine::from_snapshot(
                Arc::clone(&source),
                router,
                Arc::clone(&store),
                IngressConfig::default(),
                pull_cfg,
                cancel.clone(),
            )
            .unwrap(),
        );
        let engine_run = Arc::clone(&engine);
        let handle = tokio::spawn(async move { engine_run.run().await });

        // `InMemoryOutbox::stop` заставляет append возвращать `OutboxError::Stopped`, который
        // `IngressCore` маппит в `IngestError::Unavailable` — тот самый фатальный раньше сценарий.
        mem.stop();
        tx.send(assigned_zero()).unwrap();
        tx.send(KafkaSourceEvent::Records(vec![
            record(0, br#"{"id":1,"name":"a"}"#),
            record(1, br#"{"id":2,"name":"b"}"#),
        ]))
        .unwrap();

        tokio::time::sleep(Duration::from_millis(300)).await;
        assert!(
            !handle.is_finished(),
            "IngestError::Unavailable при отменённом=false не должен завершать движок (kafka_exit)"
        );
        assert!(
            engine.stats().backpressure_total() > 0,
            "Unavailable ушёл в retry/backpressure путь с backoff"
        );
        assert!(
            source.committed.lock().unwrap().is_empty(),
            "offset незаписанной группы не коммитится"
        );

        cancel.cancel();
        drop(tx);
        assert!(
            handle.await.unwrap().is_ok(),
            "при реальной отмене graceful shutdown прежний (Ok)"
        );
        wal.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn memory_commit_tick_has_bounded_attempt_budget_without_blocking_events() {
        let dir = tempfile::tempdir().unwrap();
        let wal = WalOutbox::open(test_wal_config(dir.path())).await.unwrap();
        let (_tx, rx) = mpsc::unbounded_channel();
        let source = Arc::new(MockSource::new(rx));
        source
            .commit_failures_left
            .store(1000, std::sync::atomic::Ordering::Relaxed);
        let cancel = CancellationToken::new();
        let mut pull_cfg = KafkaPullConfig::new("db.mem", "cg-budget", SchemaId(1));
        // Большой retry_backoff: старый бесконечный цикл завис бы здесь на 30 с за одну попытку.
        pull_cfg.retry_backoff = Duration::from_secs(30);
        let engine = KafkaPullEngine::from_snapshot(
            Arc::clone(&source),
            wal.clone(),
            memory_test_store(),
            IngressConfig::default(),
            pull_cfg,
            cancel,
        )
        .unwrap();
        let tracker = MemoryCommitTracker::new();
        let p = part_zero();
        tracker.register_batch(BatchId::new(), &[(p.clone(), 0)]);
        let assignment = KafkaAssignment {
            generation: 1,
            partitions: vec![p],
        };

        // Водяной знак не разрешён (pending offset 0 не снят) — candidates пусты, поэтому
        // проверяем напрямую commit_memory_offsets с непустыми candidates.
        let commits = vec![crate::kafka::KafkaCommitOffset {
            partition: part_zero(),
            next_offset: KafkaOffset(1),
        }];
        tokio::time::timeout(
            Duration::from_secs(2),
            engine.commit_memory_offsets(&assignment, &commits, &tracker),
        )
        .await
        .expect("тик коммита обязан выйти после бюджета попыток, а не висеть")
        .unwrap();
        assert_eq!(
            source
                .commit_calls
                .load(std::sync::atomic::Ordering::Relaxed),
            3,
            "ровно 3 ограниченные попытки за один тик коммита"
        );
        assert!(source.committed.lock().unwrap().is_empty());
        wal.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn memory_partial_revoked_keeps_remaining_partitions_committable() {
        let dir = tempfile::tempdir().unwrap();
        let wal = WalOutbox::open(test_wal_config(dir.path())).await.unwrap();
        let store = memory_test_store();
        let mem = Arc::new(rouse_store::InMemoryOutbox::with_limits(
            64 << 20,
            10_000,
            1024,
        ));
        let router = OutboxRouter::new(wal.clone(), Some(Arc::clone(&mem)), Arc::clone(&store));
        let (tx, rx) = mpsc::unbounded_channel();
        let source = Arc::new(MockSource::new(rx));
        let cancel = CancellationToken::new();
        let engine = KafkaPullEngine::from_snapshot(
            Arc::clone(&source),
            router,
            Arc::clone(&store),
            IngressConfig::default(),
            KafkaPullConfig::new("db.mem", "cg-partial-revoke", SchemaId(1)),
            cancel.clone(),
        )
        .unwrap();

        let p0 = part_zero();
        let p1 = crate::kafka::KafkaPartition {
            topic: "events".to_owned(),
            partition: 1,
        };
        tx.send(KafkaSourceEvent::Rebalance(RebalanceEvent::Assigned(
            KafkaAssignment {
                generation: 1,
                partitions: vec![p0.clone(), p1.clone()],
            },
        )))
        .unwrap();
        let mut r0 = record(0, br#"{"id":1,"name":"a"}"#);
        r0.partition = p0.clone();
        let mut r1 = record(0, br#"{"id":2,"name":"b"}"#);
        r1.partition = p1.clone();
        tx.send(KafkaSourceEvent::Records(vec![r0, r1])).unwrap();
        let handle = tokio::spawn(async move { engine.run().await });
        wait_pending_count(&mem, 1).await;

        // Отзываем ТОЛЬКО партицию 0 — партиция 1 остаётся назначенной и должна коммититься
        // без нового Assigned (старый `assignment = None` блокировал бы это навсегда).
        let (revocation, waiter) = KafkaRevocation::new(KafkaAssignment {
            generation: 1,
            partitions: vec![p0.clone()],
        });
        tx.send(KafkaSourceEvent::Rebalance(RebalanceEvent::Revoked(
            revocation,
        )))
        .unwrap();
        assert_eq!(waiter.wait().await.unwrap(), RevocationOutcome::Aborted);

        // Отмечаем RAM-батч доставленным: p1 разрешён (остался в assignment), p0 отозван.
        let batch_id = mem
            .read(OutboxCursor::default(), ReadLimits::default())
            .await
            .unwrap()[0]
            .metadata
            .batch_id;
        mem.mark_delivered(batch_id).await.unwrap();

        wait_until(|| {
            source
                .committed
                .lock()
                .unwrap()
                .iter()
                .any(|c| c.partition == p1 && c.next_offset == KafkaOffset(1))
        })
        .await;
        assert!(
            source
                .committed
                .lock()
                .unwrap()
                .iter()
                .all(|c| c.partition != p0),
            "offsets отозванной партиции 0 коммититься не должны"
        );

        cancel.cancel();
        drop(tx);
        handle.await.unwrap().unwrap();
        wal.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn arrow_ipc_record_format_separates_schemas_and_normalizes_metadata() {
        let dir = tempfile::tempdir().unwrap();
        let wal = WalOutbox::open(test_wal_config(dir.path())).await.unwrap();
        let store = test_store();
        let snap = store.load_full();
        let def1 = snap.schemas.schemas.get(&SchemaId(1)).unwrap().clone();
        let def2 = snap.schemas.schemas.get(&SchemaId(2)).unwrap().clone();
        let paths1 = vec!["id".to_owned(), "name".to_owned()];
        let paths2 = vec!["id".to_owned(), "value".to_owned()];
        let ipc1a = rouse_codec::arrow::encode_arrow_ipc(
            &rouse_codec::decode_raw_lines_arrow(&def1, &paths1, ',', b"1,alpha\n").unwrap(),
        )
        .unwrap();
        let ipc1b = rouse_codec::arrow::encode_arrow_ipc(
            &rouse_codec::decode_raw_lines_arrow(&def1, &paths1, ',', b"2,beta\n").unwrap(),
        )
        .unwrap();
        let ipc2 = rouse_codec::arrow::encode_arrow_ipc(
            &rouse_codec::decode_raw_lines_arrow(&def2, &paths2, ',', b"7,99\n").unwrap(),
        )
        .unwrap();

        let (tx, rx) = mpsc::unbounded_channel();
        let source = Arc::new(MockSource::new(rx));
        let cancel = CancellationToken::new();
        let mut cfg = KafkaPullConfig::new("db.events", "cg-arrow-ipc", SchemaId(1));
        cfg.record_format = Some(KafkaPullFormatConfig::ArrowIpc);
        let engine = KafkaPullEngine::from_snapshot(
            Arc::clone(&source),
            wal.clone(),
            Arc::clone(&store),
            IngressConfig::default(),
            cfg,
            cancel.clone(),
        )
        .unwrap();

        tx.send(assigned_zero()).unwrap();
        tx.send(KafkaSourceEvent::Records(vec![
            record_with_schema(0, 1, &ipc1a),
            record_with_schema(1, 1, &ipc1b),
            record_with_schema(2, 2, &ipc2),
        ]))
        .unwrap();
        let handle = tokio::spawn(async move { engine.run().await });
        wait_until(|| {
            source
                .committed
                .lock()
                .unwrap()
                .last()
                .map(|c| c.next_offset)
                == Some(KafkaOffset(3))
        })
        .await;
        cancel.cancel();
        drop(tx);
        handle.await.unwrap().unwrap();

        let entries = wal
            .read(OutboxCursor::default(), ReadLimits::default())
            .await
            .unwrap();
        assert_eq!(
            entries.len(),
            2,
            "разные Arrow-схемы не попали в одну группу"
        );
        let mut batches: Vec<RecordBatch> = entries
            .iter()
            .map(|e| decode_arrow_ipc(&e.payload).unwrap())
            .collect();
        batches.sort_by_key(|b| b.num_rows());
        assert_eq!(batches[0].num_rows(), 1);
        assert_eq!(batches[1].num_rows(), 2);
        for batch in &batches {
            for field in batch.schema().fields() {
                assert!(rouse_codec::arrow::field_ch_type(field.as_ref()).is_ok());
            }
        }
        // Проекция `record_columns` для Arrow IPC — одна выбранная колонка в указанном порядке.
        let projected = super::project_record_batch(&batches[1], &["name".to_owned()]).unwrap();
        assert_eq!(projected.num_columns(), 1);
        assert_eq!(projected.schema().field(0).name(), "name");

        wal.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn raw_lines_record_format_decodes_with_reordered_columns_and_poison_dlq() {
        let dir = tempfile::tempdir().unwrap();
        let wal = WalOutbox::open(test_wal_config(dir.path())).await.unwrap();
        let store = test_store();
        let (tx, rx) = mpsc::unbounded_channel();
        let source = Arc::new(MockSource::new(rx));
        let cancel = CancellationToken::new();
        let mut cfg = KafkaPullConfig::new("db.events", "cg-raw-lines", SchemaId(1));
        cfg.record_format = Some(KafkaPullFormatConfig::RawLines);
        cfg.record_columns = Some(vec!["name".to_owned(), "id".to_owned()]);
        let engine = KafkaPullEngine::from_snapshot(
            Arc::clone(&source),
            wal.clone(),
            Arc::clone(&store),
            IngressConfig::default(),
            cfg,
            cancel.clone(),
        )
        .unwrap();

        tx.send(assigned_zero()).unwrap();
        tx.send(KafkaSourceEvent::Records(vec![
            record(0, b"alice,10\n"),
            record(1, b"bob,20\n"),
            record(2, b"onlyonefield\n"),
        ]))
        .unwrap();
        let handle = tokio::spawn(async move { engine.run().await });
        wait_until(|| {
            source
                .committed
                .lock()
                .unwrap()
                .last()
                .map(|c| c.next_offset)
                == Some(KafkaOffset(3))
        })
        .await;
        cancel.cancel();
        drop(tx);
        handle.await.unwrap().unwrap();

        let entries = wal
            .read(OutboxCursor::default(), ReadLimits::default())
            .await
            .unwrap();
        assert_eq!(entries.len(), 1);
        let batch = decode_arrow_ipc(&entries[0].payload).unwrap();
        assert_eq!(batch.num_rows(), 2);
        assert_eq!(batch.schema().field(0).name(), "name");
        assert_eq!(batch.schema().field(1).name(), "id");
        use arrow_array::Array as _;
        let ids = batch
            .column(1)
            .as_any()
            .downcast_ref::<arrow_array::UInt64Array>()
            .unwrap();
        assert_eq!(ids.value(0), 10);
        assert_eq!(ids.value(1), 20);
        let dlq = wal.dlq_entries().await.unwrap();
        assert_eq!(dlq.len(), 1);
        assert_eq!(dlq[0].reason.category, "poison_record");
        assert_eq!(&dlq[0].entry.payload[..], b"onlyonefield\n");

        wal.shutdown().await.unwrap();
    }
}
