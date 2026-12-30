//! Фоновый цикл доставки батчей из локального Outbox/WAL в ClickHouse.
//!
//! При восстановлении читает Arrow IPC напрямую из WAL и кодирует в `Native`/`RowBinary`
//! без обращения к schema registry (типы ClickHouse сохранены в метаданных Arrow-полей).
//! Повторы временных ошибок и перегрузки выполняются с экспоненциальным backoff и джиттером
//! в рамках исходного маршрута с тем же `insert_deduplication_token`. Постоянные ошибки
//! переводят батч в durable DLQ, а незавершённые при shutdown батчи остаются в WAL.

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use bytes::Bytes;
use futures_util::FutureExt;
use rouse_codec::arrow::decode_arrow_ipc;
use rouse_codec::clickhouse::encode_clickhouse_batch;
use rouse_core::{
    AckStatus, BatchId, BatchMetadata, BundleHash, Compression, PayloadFormat, StorageBackend,
};
use rouse_store::{
    BodyKind, DlqReason, Durability, InMemoryOutbox, NewOutboxEntry, Outbox, OutboxEntry,
    OutboxError, ReadLimits, TableQuota, WalOutbox,
};
use rouse_telemetry::{OtelSpan, OtelSpanKind, otel_span};
use tokio::task::JoinSet;
use tokio::time::Instant as TokioInstant;
use tokio_util::sync::CancellationToken;

use crate::egress::{Egress, EgressBatch, EgressError, EgressTarget, InsertFormat};
use crate::telemetry::{ChErrorClass, Telemetry};

mod coalesce;

use self::coalesce::{
    CoalesceAdd, CoalesceBuffer, EffectiveBatching, FlushedGroup, MergedUnitData, is_raw_batchable,
};

/// Верхний предел базовой паузы перед повторным чтением Outbox после исчерпания попыток.
/// Ограничивает шторм запросов к недоступному ClickHouse при небольшом `max_attempts`,
/// не задерживая возобновление доставки на десятки секунд после восстановления CH.
const MAX_PENDING_REREAD_BACKOFF: Duration = Duration::from_secs(5);

/// Верхний предел учёта `retry_after` от ClickHouse/Edge в паузе перед повторным чтением Outbox:
/// не даёт некорректному заголовку `Retry-After` надолго остановить цикл доставки.
const MAX_PENDING_REREAD_RETRY_AFTER: Duration = Duration::from_secs(30);

/// Настройки фоновой доставки из Outbox.
#[derive(Debug, Clone)]
pub struct DeliveryConfig {
    /// Лимиты одного чтения из Outbox.
    pub read_limits: ReadLimits,
    /// Максимум одновременно обрабатываемых батчей.
    pub max_concurrency: usize,
    /// Целевой формат ClickHouse (`Native` или `RowBinary`).
    pub output_format: PayloadFormat,
    /// Сжатие тела HTTP-запроса.
    pub compression: Compression,
    /// Максимум попыток на один батч за один цикл доставки (`0` — до успеха или shutdown).
    /// При исчерпании попыток запись остаётся в Outbox и перечитывается после паузы с backoff.
    pub max_attempts: u32,
    /// Начальная задержка экспоненциального backoff.
    pub initial_backoff: Duration,
    /// Верхний предел экспоненциального backoff (до добавления джиттера).
    pub max_backoff: Duration,
    /// Период опроса Outbox в простое.
    pub idle_poll_interval: Duration,
    /// Время ожидания завершения in-flight батчей при shutdown (по умолчанию 5 с — с запасом до
    /// внешнего SIGINT/SIGTERM/SIGKILL-окна супервизора в 10 с).
    pub shutdown_timeout: Duration,
}

impl Default for DeliveryConfig {
    fn default() -> Self {
        Self {
            read_limits: ReadLimits::default(),
            max_concurrency: 16,
            output_format: PayloadFormat::Native,
            compression: Compression::Zstd { level: 3 },
            max_attempts: 8,
            initial_backoff: Duration::from_millis(100),
            max_backoff: Duration::from_secs(30),
            idle_poll_interval: Duration::from_millis(50),
            shutdown_timeout: Duration::from_secs(5),
        }
    }
}

/// Атомарные счётчики работы цикла доставки.
#[derive(Debug, Default)]
pub struct DeliveryStats {
    delivered: AtomicU64,
    dlq: AtomicU64,
    retries: AtomicU64,
    outbox_errors: AtomicU64,
}

impl DeliveryStats {
    /// Число успешно доставленных батчей.
    pub fn delivered(&self) -> u64 {
        self.delivered.load(Ordering::Relaxed)
    }

    /// Число батчей, переведённых в DLQ.
    pub fn dlq(&self) -> u64 {
        self.dlq.load(Ordering::Relaxed)
    }

    /// Число повторных попыток.
    pub fn retries(&self) -> u64 {
        self.retries.load(Ordering::Relaxed)
    }

    /// Число ошибок фиксации `mark_delivered`/`mark_dlq` в Outbox.
    pub fn outbox_errors(&self) -> u64 {
        self.outbox_errors.load(Ordering::Relaxed)
    }
}

/// Итог обработки одной записи Outbox в фоновой задаче.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum EntryCompletion {
    Delivered,
    Dlq,
    Cancelled,
    /// Запись осталась Pending в Outbox: исчерпаны попытки на временной ошибке/backpressure
    /// либо недоступен маршрут исходного поколения. Требует отката курсора и повторного чтения.
    Pending {
        /// Рекомендованная задержка из последней ошибки backpressure, если она была.
        retry_after: Option<Duration>,
    },
    /// Сбой `mark_delivered`/`mark_dlq`: запись нужно перечитать из Outbox с её позиции.
    OutboxRetry,
    /// Outbox остановлен.
    Stopped,
}

/// Решение о повторе попытки внутри [`deliver_entry`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RetryDecision {
    Continue,
    Exhausted,
    Cancelled,
}

/// Состояние отложенного повторного чтения батчей, оставшихся `Pending` в Outbox.
#[derive(Debug, Default)]
struct PendingReread {
    /// Зависшие неподтверждённые батчи и `retry_after` их последней ошибки.
    stranded: HashMap<BatchId, Option<Duration>>,
    /// Требуется пауза перед следующим чтением Outbox после отката курсора.
    backoff_needed: bool,
    /// Номер подряд идущего цикла повторного чтения без прогресса по зависшим записям.
    round: u32,
}

impl PendingReread {
    /// Рассчитывает паузу перед повторным чтением с учётом роста циклов и `retry_after` зависших батчей.
    fn next_delay(&mut self, initial: Duration, max: Duration) -> Duration {
        let delay = backoff_with_jitter(self.round, initial, max.min(MAX_PENDING_REREAD_BACKOFF));
        self.round = self.round.saturating_add(1);
        self.backoff_needed = false;
        let retry_after = self
            .stranded
            .values()
            .flatten()
            .copied()
            .max()
            .map(|ra| ra.min(MAX_PENDING_REREAD_RETRY_AFTER));
        retry_after.map_or(delay, |ra| ra.max(delay))
    }
}

fn on_task_finished(
    cursor: &mut rouse_store::OutboxCursor,
    pending_ids: &mut HashSet<BatchId>,
    active: &mut usize,
    reread: &mut PendingReread,
    res: Option<Result<(BatchId, u64, EntryCompletion), tokio::task::JoinError>>,
) -> bool {
    *active = active.saturating_sub(1);
    if let Some(Ok((batch_id, sequence, completion))) = res {
        pending_ids.remove(&batch_id);
        match completion {
            EntryCompletion::Stopped => return true,
            EntryCompletion::OutboxRetry => {
                cursor.from_sequence = cursor.from_sequence.min(sequence);
            }
            EntryCompletion::Pending { retry_after } => {
                // Батч остался неподтверждённым в Outbox: возвращаем курсор к его позиции,
                // чтобы без рестарта процесса перечитать запись после паузы с backoff.
                cursor.from_sequence = cursor.from_sequence.min(sequence);
                reread.stranded.insert(batch_id, retry_after);
                reread.backoff_needed = true;
            }
            EntryCompletion::Delivered | EntryCompletion::Dlq => {
                // Успехи других маршрутов не сбрасывают backoff, пока есть зависшие записи.
                reread.stranded.remove(&batch_id);
                if reread.stranded.is_empty() {
                    reread.round = 0;
                }
            }
            EntryCompletion::Cancelled => {
                cursor.from_sequence = cursor.from_sequence.min(sequence);
            }
        }
    }
    false
}

/// Фоновый цикл доставки из [`Outbox`] через [`Egress`].
pub struct DeliveryLoop<O, E> {
    outbox: Arc<O>,
    egress: Arc<E>,
    router: Option<Arc<crate::router::Router>>,
    config: DeliveryConfig,
    cancel: CancellationToken,
    stats: Arc<DeliveryStats>,
    telemetry: Option<Telemetry>,
    coalesce_config: crate::config::BatchingConfig,
    storage_kind: StorageBackend,
}

impl<O, E> DeliveryLoop<O, E>
where
    O: Outbox + 'static,
    E: Egress + 'static,
{
    /// Создаёт цикл доставки с внешним токеном отмены для graceful shutdown.
    pub fn new(
        outbox: Arc<O>,
        egress: Arc<E>,
        config: DeliveryConfig,
        cancel: CancellationToken,
    ) -> Result<Self, EgressError> {
        if config.max_concurrency == 0 {
            return Err(EgressError::Config(
                "delivery max_concurrency должен быть больше нуля".into(),
            ));
        }
        if !matches!(
            config.output_format,
            PayloadFormat::Native | PayloadFormat::RowBinary
        ) {
            return Err(EgressError::Config(format!(
                "delivery output_format должен быть Native или RowBinary, получен {:?}",
                config.output_format
            )));
        }
        Ok(Self {
            outbox,
            egress,
            router: None,
            config,
            cancel,
            stats: Arc::new(DeliveryStats::default()),
            telemetry: None,
            coalesce_config: crate::config::BatchingConfig::default(),
            storage_kind: StorageBackend::Disk,
        })
    }

    /// Подключает общий Prometheus-реестр метрик к циклу доставки.
    pub fn with_telemetry(mut self, telemetry: Telemetry) -> Self {
        self.telemetry = Some(telemetry);
        self
    }

    /// Задаёт параметры post-WAL склейки батчей для цикла доставки.
    pub fn with_coalesce(mut self, config: crate::config::BatchingConfig) -> Self {
        self.coalesce_config = config;
        self
    }

    /// Задаёт бэкенд хранилища цикла (`Disk` или `Memory`) для label `storage` метрик батчера.
    pub fn with_storage_kind(mut self, kind: StorageBackend) -> Self {
        self.storage_kind = kind;
        self
    }

    /// Токен отмены цикла доставки.
    pub fn cancellation_token(&self) -> CancellationToken {
        self.cancel.clone()
    }

    /// Счётчики доставки, DLQ и повторов.
    pub fn stats(&self) -> Arc<DeliveryStats> {
        self.stats.clone()
    }

    /// Запускает цикл до отмены или остановки Outbox и дожидается завершения in-flight задач.
    pub async fn run(mut self) {
        loop {
            if self.coalesce_config.enabled || self.any_route_batching_enabled() {
                self.run_coalescing().await;
                return;
            }
            // Прямой режим работает без задержек батчера и переключается в coalescing при hot-reload
            // маршрутного `batching.enabled = true` (возвратное переключение не требуется: при
            // эффективном `enabled=false` `run_coalescing` доставляет кадры сразу как Direct).
            if !self.run_direct().await {
                return;
            }
        }
    }

    fn any_route_batching_enabled(&self) -> bool {
        self.router.as_ref().is_some_and(|r| {
            r.snapshot()
                .routes
                .streams
                .values()
                .any(|rt| rt.batching.as_ref().and_then(|b| b.enabled) == Some(true))
        })
    }

    /// Прежний прямой режим доставки без post-WAL склейки (`batching.enabled = false`).
    /// Возвращает `true`, если цикл остановлен для перехода в `run_coalescing` из-за маршрутного
    /// override `batching.enabled = true` на hot-reload; `false` — при завершении/shutdown.
    async fn run_direct(&mut self) -> bool {
        let watch_route_batching = !self.coalesce_config.enabled && self.router.is_some();
        let mut switch_to_coalescing = false;
        let mut cursor = rouse_store::OutboxCursor::default();
        let mut pending_ids: HashSet<BatchId> = HashSet::new();
        let mut tasks = JoinSet::new();
        let mut active = 0usize;
        let mut reread = PendingReread::default();
        // Дочерний токен задач: обычная отмена `self.cancel` доходит мгновенно, а при истечении
        // drain-таймаута мы дополнительно отменяем его перед abort, чтобы задачи вышли из сна ретрая.
        let drain_cancel = self.cancel.child_token();

        loop {
            let mut outbox_stopped = false;
            while let Some(res) = tasks.try_join_next() {
                if on_task_finished(
                    &mut cursor,
                    &mut pending_ids,
                    &mut active,
                    &mut reread,
                    Some(res),
                ) {
                    outbox_stopped = true;
                }
            }

            if outbox_stopped || self.cancel.is_cancelled() {
                break;
            }
            if watch_route_batching && self.any_route_batching_enabled() {
                switch_to_coalescing = true;
                break;
            }
            // Таймер включается только при наличии router и выключенной глобальной склейке;
            // иначе select ведёт себя байт-в-байт как прежний `run_direct`.
            let route_check_at = if watch_route_batching {
                Some(TokioInstant::now() + Duration::from_millis(50))
            } else {
                None
            };

            if active >= self.config.max_concurrency {
                tokio::select! {
                    _ = self.cancel.cancelled() => break,
                    _ = sleep_until_opt(route_check_at) => {},
                    res = tasks.join_next() => {
                        if on_task_finished(
                            &mut cursor,
                            &mut pending_ids,
                            &mut active,
                            &mut reread,
                            res,
                        ) {
                            break;
                        }
                    }
                }
                continue;
            }

            if reread.backoff_needed {
                // Пауза перед повторным чтением после исчерпания попыток защищает от busy-loop,
                // а отмена через `cancel` прерывает ожидание немедленно.
                let delay = reread.next_delay(self.config.initial_backoff, self.config.max_backoff);
                tokio::select! {
                    _ = self.cancel.cancelled() => break,
                    _ = sleep_until_opt(route_check_at) => {},
                    _ = tokio::time::sleep(delay) => {}
                }
            }

            // Читаем не больше записей, чем свободных слотов параллелизма: курсор продвигается
            // только для реально запущенных задач, поэтому лишние записи не теряются.
            let free_slots = self.config.max_concurrency - active;
            let read_limits = ReadLimits {
                max_entries: free_slots.min(self.config.read_limits.max_entries),
                ..self.config.read_limits
            };
            let read_res = tokio::select! {
                _ = self.cancel.cancelled() => break,
                _ = sleep_until_opt(route_check_at) => continue,
                res = self.outbox.read(cursor, read_limits) => res,
            };
            let entries = match read_res {
                Ok(entries) => entries,
                Err(rouse_store::OutboxError::Stopped) => break,
                Err(_) => {
                    tokio::select! {
                        _ = self.cancel.cancelled() => break,
                        _ = tokio::time::sleep(self.config.idle_poll_interval) => {}
                    }
                    continue;
                }
            };

            if entries.is_empty() {
                if active == 0 {
                    tokio::select! {
                        _ = self.cancel.cancelled() => break,
                        _ = sleep_until_opt(route_check_at) => {},
                        _ = tokio::time::sleep(self.config.idle_poll_interval) => {}
                    }
                } else {
                    tokio::select! {
                        _ = self.cancel.cancelled() => break,
                        _ = sleep_until_opt(route_check_at) => {},
                        res = tasks.join_next() => {
                            if on_task_finished(
                                &mut cursor,
                                &mut pending_ids,
                                &mut active,
                                &mut reread,
                                res,
                            ) {
                                break;
                            }
                        }
                    }
                }
                continue;
            }

            let mut spawned = 0usize;
            for entry in entries {
                let batch_id = entry.metadata.batch_id;
                let sequence = entry.sequence;
                if !pending_ids.insert(batch_id) {
                    // Уже обрабатывается in-flight задачей: безопасно пропускаем до её завершения.
                    cursor.from_sequence = sequence.saturating_add(1);
                    continue;
                }
                cursor.from_sequence = sequence.saturating_add(1);
                active += 1;
                spawned += 1;
                let outbox = self.outbox.clone();
                let egress = self.egress.clone();
                let config = self.config.clone();
                let cancel = drain_cancel.clone();
                let stats = self.stats.clone();
                let router = self.router.clone();
                let telemetry = self.telemetry.clone();
                tasks.spawn(async move {
                    let observers = DeliveryObservers {
                        stats: &stats,
                        telemetry: telemetry.as_ref(),
                    };
                    let completion = match std::panic::AssertUnwindSafe(deliver_entry(
                        &*outbox,
                        &*egress,
                        router.as_ref(),
                        entry,
                        &config,
                        &cancel,
                        observers,
                    ))
                    .catch_unwind()
                    .await
                    {
                        Ok(completion) => completion,
                        Err(_) => {
                            tracing::error!(
                                %batch_id,
                                sequence,
                                "паника задачи доставки, батч переводится в DLQ"
                            );
                            if let Some(t) = &telemetry {
                                t.inc_delivery_decode_error();
                            }
                            complete_dlq(
                                &*outbox,
                                batch_id,
                                DlqReason {
                                    category: "wal_decode".to_owned(),
                                    http_status: None,
                                    clickhouse_code: None,
                                    message:
                                        "паника внутри задачи декодирования или кодирования батча"
                                            .to_owned(),
                                },
                                &config,
                                &cancel,
                                observers,
                            )
                            .await
                        }
                    };
                    (batch_id, sequence, completion)
                });
            }
            if spawned == 0 && active > 0 {
                tokio::select! {
                    _ = self.cancel.cancelled() => break,
                    _ = sleep_until_opt(route_check_at) => {},
                    res = tasks.join_next() => {
                        if on_task_finished(
                            &mut cursor,
                            &mut pending_ids,
                            &mut active,
                            &mut reread,
                            res,
                        ) {
                            break;
                        }
                    }
                }
            }
        }

        // Graceful shutdown (или переход в coalescing): даём уже отправляемым батчам завершиться
        // или зафиксировать DLQ. Прерванные по таймауту остаются Pending в Outbox и будут перечитаны
        // с начала курсора новым циклом (уже доставленные Outbox.read пропускает).
        let drain = async {
            while active > 0 {
                if tasks.join_next().await.is_none() {
                    break;
                }
                active -= 1;
            }
        };
        if tokio::time::timeout(self.config.shutdown_timeout, drain)
            .await
            .is_err()
        {
            drain_cancel.cancel();
            tasks.abort_all();
            while tasks.join_next().await.is_some() {}
        }
        switch_to_coalescing && !self.cancel.is_cancelled()
    }

    /// Режим post-WAL склейки ArrowIpc и сырых кадров (`batching.enabled` или маршрутный override).
    async fn run_coalescing(&mut self) {
        let co_cfg = self.coalesce_config.clone();
        let default_eff = EffectiveBatching::from_global(&co_cfg);
        let mut eff_cache_gen: Option<(u64, BundleHash)> = None;
        let mut eff_cache: HashMap<String, EffectiveBatching> = HashMap::new();
        let mut cursor = rouse_store::OutboxCursor::default();
        let mut pending_ids: HashSet<BatchId> = HashSet::new();
        let mut task_units: HashMap<tokio::task::Id, (Vec<BatchId>, u64)> = HashMap::new();
        let mut tasks: JoinSet<UnitTaskResult> = JoinSet::new();
        let mut active = 0usize;
        let mut reread = PendingReread::default();
        let mut buffer = CoalesceBuffer::default();
        let mut ready_groups: VecDeque<FlushedGroup> = VecDeque::new();
        // Очередь приоритетных одиночных доставок: fallback после Permanent merged-группы,
        // немедленные Native/0-row кадры и переполнение свободных слотов при прямом спавне.
        // Все id в ней остаются в `pending_ids`, поэтому повторное чтение Outbox их пропускает.
        let mut fallback_queue: VecDeque<OutboxEntry> = VecDeque::new();
        let max_open = co_cfg.max_open_groups.max(1);

        loop {
            let mut stopped = false;
            while let Some(res) = tasks.try_join_next_with_id() {
                if on_unit_task_finished(
                    &mut cursor,
                    &mut pending_ids,
                    &mut task_units,
                    &mut active,
                    &mut reread,
                    &mut fallback_queue,
                    Some(res),
                ) {
                    stopped = true;
                }
            }
            if stopped || self.cancel.is_cancelled() {
                break;
            }

            enqueue_flushed_groups(
                &mut ready_groups,
                buffer.flush_expired(TokioInstant::now()),
                self.telemetry.as_ref(),
            );
            self.update_batching_gauges(&buffer);

            while active < self.config.max_concurrency {
                if let Some(entry) = fallback_queue.pop_front() {
                    active += 1;
                    self.spawn_unit(
                        &mut tasks,
                        &mut task_units,
                        UnitJob::Single(Box::new(entry)),
                        self.cancel.clone(),
                    );
                } else if let Some(group) = ready_groups.pop_front() {
                    active += 1;
                    self.spawn_unit(
                        &mut tasks,
                        &mut task_units,
                        UnitJob::Merged(group),
                        self.cancel.clone(),
                    );
                } else {
                    break;
                }
            }

            let queue_backlog = ready_groups.len() > max_open || fallback_queue.len() > max_open;
            if active >= self.config.max_concurrency || queue_backlog {
                tokio::select! {
                    _ = self.cancel.cancelled() => break,
                    res = tasks.join_next_with_id() => {
                        if on_unit_task_finished(
                            &mut cursor,
                            &mut pending_ids,
                            &mut task_units,
                            &mut active,
                            &mut reread,
                            &mut fallback_queue,
                            res,
                        ) {
                            break;
                        }
                    }
                    _ = sleep_until_opt(buffer.min_deadline()) => {
                        enqueue_flushed_groups(
                            &mut ready_groups,
                            buffer.flush_expired(TokioInstant::now()),
                            self.telemetry.as_ref(),
                        );
                    }
                }
                self.update_batching_gauges(&buffer);
                continue;
            }

            if reread.backoff_needed {
                let delay = reread.next_delay(self.config.initial_backoff, self.config.max_backoff);
                tokio::select! {
                    _ = self.cancel.cancelled() => break,
                    _ = tokio::time::sleep(delay) => {}
                    _ = sleep_until_opt(buffer.min_deadline()) => {}
                }
                enqueue_flushed_groups(
                    &mut ready_groups,
                    buffer.flush_expired(TokioInstant::now()),
                    self.telemetry.as_ref(),
                );
                self.update_batching_gauges(&buffer);
            }

            let read_limits = ReadLimits {
                max_entries: self.config.read_limits.max_entries.max(1),
                max_bytes: self
                    .config
                    .read_limits
                    .max_bytes
                    .min(co_cfg.max_buffered_bytes.max(1))
                    .max(1),
            };
            let read_res = tokio::select! {
                _ = self.cancel.cancelled() => break,
                res = self.outbox.read(cursor, read_limits) => res,
                _ = sleep_until_opt(buffer.min_deadline()) => {
                    enqueue_flushed_groups(
                        &mut ready_groups,
                        buffer.flush_expired(TokioInstant::now()),
                        self.telemetry.as_ref(),
                    );
                    self.update_batching_gauges(&buffer);
                    continue;
                }
            };
            let entries = match read_res {
                Ok(entries) => entries,
                Err(rouse_store::OutboxError::Stopped) => break,
                Err(_) => {
                    tokio::select! {
                        _ = self.cancel.cancelled() => break,
                        _ = tokio::time::sleep(self.config.idle_poll_interval) => {}
                    }
                    self.update_batching_gauges(&buffer);
                    continue;
                }
            };

            if entries.is_empty() {
                tokio::select! {
                    _ = self.cancel.cancelled() => break,
                    res = tasks.join_next_with_id(), if active > 0 => {
                        if on_unit_task_finished(
                            &mut cursor,
                            &mut pending_ids,
                            &mut task_units,
                            &mut active,
                            &mut reread,
                            &mut fallback_queue,
                            res,
                        ) {
                            break;
                        }
                    }
                    _ = tokio::time::sleep(self.config.idle_poll_interval) => {}
                    _ = sleep_until_opt(buffer.min_deadline()) => {}
                }
                enqueue_flushed_groups(
                    &mut ready_groups,
                    buffer.flush_expired(TokioInstant::now()),
                    self.telemetry.as_ref(),
                );
                self.update_batching_gauges(&buffer);
                continue;
            }

            let snap = self.router.as_ref().map(|r| r.snapshot());
            if let Some(snap) = &snap {
                let gen_key = (snap.generation.0, snap.bundle_hash);
                if eff_cache_gen != Some(gen_key) {
                    eff_cache.clear();
                    eff_cache_gen = Some(gen_key);
                }
            }

            for entry in entries {
                cursor.from_sequence = entry.sequence.saturating_add(1);
                if pending_ids.contains(&entry.metadata.batch_id) {
                    // Уже в open_groups/ready_groups/fallback_queue или in-flight задаче.
                    continue;
                }
                pending_ids.insert(entry.metadata.batch_id);

                // Для legacy-записей без pinned_route фиксируем фактический пул/бакет в ключе,
                // чтобы кадры разных hash-бакетов не попали в одну merged группу.
                let mut route_hint = None;
                if (entry.metadata.format == PayloadFormat::ArrowIpc || is_raw_batchable(&entry))
                    && entry.metadata.pinned_route.is_none()
                    && let Some(router) = &self.router
                {
                    match router.resolve_batch(&entry.metadata, &entry.payload) {
                        Ok(route) => {
                            route_hint = Some((route.pool_id.clone(), route.bucket));
                        }
                        Err(_) => {
                            fallback_queue.push_back(entry);
                            continue;
                        }
                    }
                }

                let eff = match &snap {
                    Some(snap) => {
                        if let Some(cached) = eff_cache.get(entry.metadata.stream.as_str()).copied()
                        {
                            cached
                        } else {
                            let stream_key = entry.metadata.stream.as_str();
                            let route = snap.routes.streams.get(stream_key).or_else(|| {
                                stream_key
                                    .rsplit_once('@')
                                    .and_then(|(base, _)| snap.routes.streams.get(base))
                            });
                            let computed = EffectiveBatching::for_route(&co_cfg, route);
                            eff_cache.insert(stream_key.to_owned(), computed);
                            computed
                        }
                    }
                    None => default_eff,
                };

                match buffer.add(entry, &co_cfg, eff, self.config.output_format, route_hint) {
                    CoalesceAdd::Direct(entry) => {
                        self.spawn_or_defer_single(
                            *entry,
                            &mut active,
                            &mut tasks,
                            &mut task_units,
                            &mut fallback_queue,
                        );
                    }
                    CoalesceAdd::Buffered(flushed) => {
                        enqueue_flushed_groups(&mut ready_groups, flushed, self.telemetry.as_ref());
                    }
                    CoalesceAdd::FlushedAndDirect(flushed, entry) => {
                        enqueue_flushed_groups(&mut ready_groups, flushed, self.telemetry.as_ref());
                        self.spawn_or_defer_single(
                            *entry,
                            &mut active,
                            &mut tasks,
                            &mut task_units,
                            &mut fallback_queue,
                        );
                    }
                }
            }
            self.update_batching_gauges(&buffer);
        }

        // Graceful shutdown: выталкиваем все неполные группы и дофлашиваем очереди в пределах
        // shutdown_timeout. Новые задачи drain получают `drain_cancel`, чтобы реально отправить
        // записи; по истечении timeout токен отменяется (retry-sleep выходит сразу), затем abort,
        // а неподтверждённые кадры остаются Pending в Outbox/WAL.
        enqueue_flushed_groups(
            &mut ready_groups,
            buffer.flush_all(),
            self.telemetry.as_ref(),
        );
        self.update_batching_gauges(&buffer);
        let drain_cancel = CancellationToken::new();
        let drain = async {
            let mut drain_active = active;
            loop {
                while drain_active < self.config.max_concurrency
                    && (!fallback_queue.is_empty() || !ready_groups.is_empty())
                {
                    if let Some(entry) = fallback_queue.pop_front() {
                        drain_active += 1;
                        self.spawn_unit(
                            &mut tasks,
                            &mut task_units,
                            UnitJob::Single(Box::new(entry)),
                            drain_cancel.clone(),
                        );
                    } else if let Some(group) = ready_groups.pop_front() {
                        drain_active += 1;
                        self.spawn_unit(
                            &mut tasks,
                            &mut task_units,
                            UnitJob::Merged(group),
                            drain_cancel.clone(),
                        );
                    }
                }
                if drain_active == 0 {
                    break;
                }
                if tasks.join_next().await.is_none() {
                    break;
                }
                drain_active -= 1;
            }
        };
        if tokio::time::timeout(self.config.shutdown_timeout, drain)
            .await
            .is_err()
        {
            drain_cancel.cancel();
            tasks.abort_all();
            while tasks.join_next().await.is_some() {}
        }
    }

    fn update_batching_gauges(&self, buffer: &CoalesceBuffer) {
        if let Some(t) = &self.telemetry {
            let (open_groups, buffered_bytes) = buffer.stats();
            t.set_batching_gauges(self.storage_kind, open_groups, buffered_bytes);
        }
    }

    fn spawn_or_defer_single(
        &self,
        entry: OutboxEntry,
        active: &mut usize,
        tasks: &mut JoinSet<UnitTaskResult>,
        task_units: &mut HashMap<tokio::task::Id, (Vec<BatchId>, u64)>,
        fallback_queue: &mut VecDeque<OutboxEntry>,
    ) {
        if *active < self.config.max_concurrency {
            *active += 1;
            self.spawn_unit(
                tasks,
                task_units,
                UnitJob::Single(Box::new(entry)),
                self.cancel.clone(),
            );
        } else {
            fallback_queue.push_back(entry);
        }
    }

    fn spawn_unit(
        &self,
        tasks: &mut JoinSet<UnitTaskResult>,
        task_units: &mut HashMap<tokio::task::Id, (Vec<BatchId>, u64)>,
        job: UnitJob,
        task_cancel: CancellationToken,
    ) {
        let constituent_ids: Vec<BatchId> = match &job {
            UnitJob::Single(entry) => vec![entry.metadata.batch_id],
            UnitJob::Merged(group) => group
                .entries()
                .iter()
                .map(|e| e.metadata.batch_id)
                .collect(),
        };
        let min_sequence = match &job {
            UnitJob::Single(entry) => entry.sequence,
            UnitJob::Merged(group) => group
                .entries()
                .iter()
                .map(|e| e.sequence)
                .min()
                .unwrap_or(0),
        };
        let first_batch_id = constituent_ids
            .first()
            .copied()
            .unwrap_or_else(BatchId::new);
        let panic_entries: Option<Vec<OutboxEntry>> = match &job {
            UnitJob::Single(_) => None,
            UnitJob::Merged(group) => Some(group.entries().to_vec()),
        };
        let outbox = self.outbox.clone();
        let egress = self.egress.clone();
        let config = self.config.clone();
        let router = self.router.clone();
        let stats = self.stats.clone();
        let telemetry = self.telemetry.clone();
        let sequence_for_log = match &job {
            UnitJob::Single(entry) => entry.sequence,
            UnitJob::Merged(group) => group.entries().first().map_or(0, |e| e.sequence),
        };

        let task_info = (constituent_ids.clone(), min_sequence);
        let abort = tasks.spawn(async move {
            let observers = DeliveryObservers {
                stats: &stats,
                telemetry: telemetry.as_ref(),
            };
            let completion = match std::panic::AssertUnwindSafe(async {
                match &job {
                    UnitJob::Single(entry) => {
                        deliver_unit(
                            &*outbox,
                            &*egress,
                            router.as_ref(),
                            DeliverUnitBatch {
                                entries: std::slice::from_ref(entry.as_ref()),
                                pre_encoded: None,
                                is_merged: false,
                            },
                            &config,
                            &task_cancel,
                            observers,
                        )
                        .await
                    }
                    UnitJob::Merged(group) => match group.encode(config.output_format) {
                        Ok(data) => {
                            deliver_unit(
                                &*outbox,
                                &*egress,
                                router.as_ref(),
                                DeliverUnitBatch {
                                    entries: group.entries(),
                                    pre_encoded: Some(data),
                                    is_merged: true,
                                },
                                &config,
                                &task_cancel,
                                observers,
                            )
                            .await
                        }
                        Err(_) => UnitCompletion::Fallback(group.entries().to_vec()),
                    },
                }
            })
            .catch_unwind()
            .await
            {
                Ok(completion) => completion,
                Err(_) => {
                    tracing::error!(
                        batch_id = %first_batch_id,
                        sequence = sequence_for_log,
                        merged = panic_entries.is_some(),
                        "паника задачи доставки"
                    );
                    if let Some(t) = &telemetry {
                        t.inc_delivery_decode_error();
                    }
                    if let Some(entries) = panic_entries {
                        // Для merged группы неизвестный синтетический batch_id никогда не пишется в DLQ:
                        // отдаём исходные кадры в одиночный fallback, где виновник получит свой DLQ.
                        UnitCompletion::Fallback(entries)
                    } else {
                        from_entry_completion(
                            complete_dlq(
                                &*outbox,
                                first_batch_id,
                                DlqReason {
                                    category: "wal_decode".to_owned(),
                                    http_status: None,
                                    clickhouse_code: None,
                                    message:
                                        "паника внутри задачи декодирования или кодирования батча"
                                            .to_owned(),
                                },
                                &config,
                                &task_cancel,
                                observers,
                            )
                            .await,
                        )
                    }
                }
            };
            (constituent_ids, min_sequence, completion)
        });
        task_units.insert(abort.id(), task_info);
    }
}

impl<O> DeliveryLoop<O, crate::router::RouterEgress>
where
    O: Outbox + 'static,
{
    /// Создаёт цикл доставки с маршрутизацией по активному `RouteSnapshot`.
    ///
    /// Пул и shard-ключ из Arrow-колонок фиксируются один раз на батч до перекодирования,
    /// поэтому повторные попытки не меняют выбранный pool/shard при горячем reload.
    pub fn new_with_router(
        outbox: Arc<O>,
        router: Arc<crate::router::Router>,
        config: DeliveryConfig,
        cancel: CancellationToken,
    ) -> Result<Self, EgressError> {
        let egress = Arc::new(crate::router::RouterEgress::new(Arc::clone(&router)));
        let mut loop_ = Self::new(outbox, egress, config, cancel)?;
        loop_.router = Some(router);
        Ok(loop_)
    }
}

/// Наблюдатели исходов доставки (счётчики `DeliveryStats` и Prometheus-метрики).
#[derive(Clone, Copy)]
struct DeliveryObservers<'a> {
    stats: &'a DeliveryStats,
    telemetry: Option<&'a Telemetry>,
}

/// Работа задачи в режиме coalescing: одиночная запись (без повторной склейки) или merged группа.
enum UnitJob {
    Single(Box<OutboxEntry>),
    Merged(FlushedGroup),
}

type UnitTaskResult = (Vec<BatchId>, u64, UnitCompletion);

#[derive(Debug)]
enum UnitCompletion {
    Delivered,
    Dlq,
    Cancelled,
    Pending {
        retry_after: Option<Duration>,
    },
    OutboxRetry,
    Stopped,
    /// Merged группа получила `Permanent`/`Config` (или не смогла склеиться): исходные кадры
    /// возвращаются без `mark_delivered`/`mark_dlq` для персонального одиночного прохода.
    Fallback(Vec<OutboxEntry>),
}

fn from_entry_completion(completion: EntryCompletion) -> UnitCompletion {
    match completion {
        EntryCompletion::Delivered => UnitCompletion::Delivered,
        EntryCompletion::Dlq => UnitCompletion::Dlq,
        EntryCompletion::Cancelled => UnitCompletion::Cancelled,
        EntryCompletion::Pending { retry_after } => UnitCompletion::Pending { retry_after },
        EntryCompletion::OutboxRetry => UnitCompletion::OutboxRetry,
        EntryCompletion::Stopped => UnitCompletion::Stopped,
    }
}

fn enqueue_flushed_groups(
    ready_groups: &mut VecDeque<FlushedGroup>,
    flushed: Vec<FlushedGroup>,
    telemetry: Option<&Telemetry>,
) {
    for group in flushed {
        if let Some(t) = telemetry {
            t.inc_batching_flush(group.reason.index());
        }
        ready_groups.push_back(group);
    }
}

async fn sleep_until_opt(deadline: Option<TokioInstant>) {
    match deadline {
        Some(at) => tokio::time::sleep_until(at).await,
        None => std::future::pending::<()>().await,
    }
}

fn on_unit_task_finished(
    cursor: &mut rouse_store::OutboxCursor,
    pending_ids: &mut HashSet<BatchId>,
    task_units: &mut HashMap<tokio::task::Id, (Vec<BatchId>, u64)>,
    active: &mut usize,
    reread: &mut PendingReread,
    fallback_queue: &mut VecDeque<OutboxEntry>,
    res: Option<Result<(tokio::task::Id, UnitTaskResult), tokio::task::JoinError>>,
) -> bool {
    let res = match res {
        Some(res) => res,
        None => return false,
    };
    *active = active.saturating_sub(1);
    let (ids, min_sequence, completion) = match res {
        Ok((task_id, (ids, min_sequence, completion))) => {
            task_units.remove(&task_id);
            (ids, min_sequence, completion)
        }
        Err(join_err) => {
            // Точечно по id упавшей задачи: снимаем из pending ТОЛЬКО её кадры и откатываем курсор
            // только на её min sequence. Чужие in-flight задачи и их pending_ids остаются нетронутыми.
            if let Some((failed_ids, failed_min_seq)) = task_units.remove(&join_err.id())
                && !failed_ids.is_empty()
            {
                for id in failed_ids {
                    pending_ids.remove(&id);
                    reread.stranded.remove(&id);
                }
                cursor.from_sequence = cursor.from_sequence.min(failed_min_seq);
                reread.backoff_needed = true;
            }
            return false;
        }
    };
    match completion {
        UnitCompletion::Stopped => {
            for id in ids {
                pending_ids.remove(&id);
            }
            return true;
        }
        UnitCompletion::Fallback(entries) => {
            // Их batch_id остаются в `pending_ids`, пока записи лежат в `fallback_queue`:
            // откат курсора других задач не заберёт их повторно из Outbox.
            for entry in entries {
                fallback_queue.push_back(entry);
            }
            return false;
        }
        UnitCompletion::OutboxRetry => {
            for id in &ids {
                pending_ids.remove(id);
            }
            cursor.from_sequence = cursor.from_sequence.min(min_sequence);
        }
        UnitCompletion::Pending { retry_after } => {
            for id in &ids {
                pending_ids.remove(id);
            }
            cursor.from_sequence = cursor.from_sequence.min(min_sequence);
            for id in ids {
                reread.stranded.insert(id, retry_after);
            }
            reread.backoff_needed = true;
        }
        UnitCompletion::Delivered | UnitCompletion::Dlq => {
            for id in &ids {
                pending_ids.remove(id);
                reread.stranded.remove(id);
            }
            if reread.stranded.is_empty() {
                reread.round = 0;
            }
        }
        UnitCompletion::Cancelled => {
            for id in &ids {
                pending_ids.remove(id);
                reread.stranded.remove(id);
            }
            cursor.from_sequence = cursor.from_sequence.min(min_sequence);
            reread.backoff_needed = true;
        }
    }
    false
}

struct DeliverUnitBatch<'a> {
    entries: &'a [OutboxEntry],
    pre_encoded: Option<MergedUnitData>,
    is_merged: bool,
}

async fn deliver_unit<O: Outbox + ?Sized, E: Egress + ?Sized>(
    outbox: &O,
    egress: &E,
    router: Option<&Arc<crate::router::Router>>,
    unit: DeliverUnitBatch<'_>,
    config: &DeliveryConfig,
    cancel: &CancellationToken,
    observers: DeliveryObservers<'_>,
) -> UnitCompletion {
    let DeliverUnitBatch {
        entries,
        pre_encoded,
        is_merged,
    } = unit;
    let Some(first) = entries.first() else {
        return UnitCompletion::Cancelled;
    };
    let mut representative = first;
    for entry in entries {
        if entry.sequence < representative.sequence {
            representative = entry;
        }
    }
    let constituent_ids: Vec<BatchId> = entries.iter().map(|e| e.metadata.batch_id).collect();
    let first_batch_id = first.metadata.batch_id;

    // Родитель merged спана — trace_context записи с минимальным sequence в группе.
    #[cfg(feature = "otel")]
    let parent = representative.trace_context.as_ref();
    #[cfg(not(feature = "otel"))]
    let parent: Option<&rouse_core::TraceContext> = None;
    let delivery = otel_span!(OtelSpanKind::Internal, "rouse.delivery", parent);
    if delivery.is_active() {
        let span_batch_id = pre_encoded
            .as_ref()
            .map_or(first_batch_id, |d| d.metadata.batch_id);
        delivery.set_string("rouse.batch_id", span_batch_id.to_string());
        delivery.set_str("rouse.stream", &first.metadata.stream);
        delivery.set_u64("rouse.sequence", representative.sequence);
    }

    let DeliveryObservers { telemetry, .. } = observers;
    let route = if let Some(router) = router {
        let (route_meta, route_payload): (&BatchMetadata, &[u8]) = match &pre_encoded {
            Some(data) if data.metadata.pinned_route.is_some() => {
                (&data.metadata, data.payload.as_ref())
            }
            // Legacy-группа без pinned_route: ключ уже гарантирует совпадение pool_id/bucket
            // у всех записей, поэтому маршрут разрешается по исходному Arrow кадру репрезентанта.
            Some(_) => (&representative.metadata, representative.payload.as_ref()),
            None => (&first.metadata, first.payload.as_ref()),
        };
        match router.resolve_batch(route_meta, route_payload) {
            Ok(route) => {
                if delivery.is_active() {
                    delivery.set_str("rouse.pool", &route.pool_id);
                }
                Some(route)
            }
            Err(err @ crate::router::RouterError::RouteSnapshotUnavailable { .. }) => {
                tracing::warn!(
                    batch_id = %first_batch_id,
                    error = %err,
                    "маршрут исходного поколения недоступен; кадры оставлены в Outbox Pending"
                );
                return UnitCompletion::Pending { retry_after: None };
            }
            Err(err) => {
                if is_merged {
                    return UnitCompletion::Fallback(entries.to_vec());
                }
                return from_entry_completion(
                    complete_dlq(
                        outbox,
                        first_batch_id,
                        err.into_dlq_reason(),
                        config,
                        cancel,
                        observers,
                    )
                    .await,
                );
            }
        }
    } else {
        None
    };

    let delivery_ctx = delivery.context();
    let prepared = match pre_encoded {
        Some(data) => Ok(PreparedPayload {
            body: data.payload,
            metadata: data.metadata,
            columns: data.columns,
            insert_format: data.insert_format,
            skip_empty_insert: data.skip_empty_insert,
        }),
        None => prepare_payload(first, config.output_format, delivery_ctx.as_ref()),
    };
    let prepared = match prepared {
        Ok(prepared) => prepared,
        Err(reason) => {
            delivery.set_error("payload_prepare");
            if matches!(reason.category.as_str(), "wal_decode" | "clickhouse_encode")
                && let Some(t) = telemetry
            {
                t.inc_delivery_decode_error();
            }
            if is_merged {
                // Битый/неподдерживаемый merged состав не отравляет группу в DLQ: раздаём поодиночно.
                return UnitCompletion::Fallback(entries.to_vec());
            }
            return from_entry_completion(
                complete_dlq(outbox, first_batch_id, reason, config, cancel, observers).await,
            );
        }
    };
    let mut metadata = prepared.metadata;
    metadata.compression = route
        .as_ref()
        .map_or(config.compression, crate::router::RouteHandle::compression);
    if prepared.skip_empty_insert {
        // Только проверенный пустой декодированный Arrow батч подтверждается без INSERT.
        // Сырые кадры (даже с row_count == 0) всегда отправляются в ClickHouse.
        return from_entry_completion(
            complete_unit_ids(outbox, &constituent_ids, config, cancel, observers).await,
        );
    }

    let payload = prepared.body;
    let columns = prepared.columns;
    let insert_format = prepared.insert_format;
    let mut attempt = 0u32;
    loop {
        if cancel.is_cancelled() {
            return UnitCompletion::Cancelled;
        }
        let batch = EgressBatch::new(
            metadata.clone(),
            payload.clone(),
            attempt,
            EgressTarget::DirectHttp,
        );
        let batch = match &columns {
            Some(cols) => batch.with_columns(cols.clone()),
            None => batch,
        };
        let batch = match insert_format {
            Some(format) => batch.with_insert_format(format),
            None => batch,
        };
        #[cfg(feature = "otel")]
        let batch = batch.with_trace(
            delivery_ctx.clone(),
            route.as_ref().map(|route| route.pool_id.clone()),
        );
        let attempt_started = std::time::Instant::now();
        let send_result = match (&router, &route) {
            (Some(router), Some(route)) => router.send(route, batch).await,
            _ => egress.send(batch).await,
        };
        if let Some(t) = telemetry {
            t.observe_delivery_attempt(attempt_started.elapsed());
        }
        match send_result {
            Ok(ack) => match ack.status {
                AckStatus::Delivered => {
                    return from_entry_completion(
                        complete_unit_ids(outbox, &constituent_ids, config, cancel, observers)
                            .await,
                    );
                }
                AckStatus::Permanent => {
                    delivery.set_error("permanent_ack");
                    if let Some(t) = telemetry {
                        t.inc_delivery_ch_error(ChErrorClass::Permanent);
                    }
                    if is_merged {
                        return UnitCompletion::Fallback(entries.to_vec());
                    }
                    let reason = DlqReason::clickhouse_permanent(
                        ack.http_status,
                        ack.clickhouse_code,
                        ack.message,
                    );
                    return from_entry_completion(
                        complete_dlq(outbox, first_batch_id, reason, config, cancel, observers)
                            .await,
                    );
                }
                AckStatus::Cancelled => return UnitCompletion::Cancelled,
                AckStatus::Retryable => {
                    if let Some(t) = telemetry {
                        t.inc_delivery_ch_error(ChErrorClass::Transient);
                    }
                    match retry_or_stop(
                        attempt,
                        config,
                        cancel,
                        observers,
                        None,
                        &delivery,
                        "retryable_ack",
                    )
                    .await
                    {
                        RetryDecision::Continue => {}
                        RetryDecision::Cancelled => return UnitCompletion::Cancelled,
                        RetryDecision::Exhausted => {
                            return UnitCompletion::Pending { retry_after: None };
                        }
                    }
                }
            },
            Err(EgressError::Permanent {
                http_status,
                code,
                message,
            }) => {
                delivery.set_error("permanent");
                if let Some(t) = telemetry {
                    t.inc_delivery_ch_error(ChErrorClass::Permanent);
                }
                if is_merged {
                    return UnitCompletion::Fallback(entries.to_vec());
                }
                let reason = DlqReason::clickhouse_permanent(http_status, code, message);
                return from_entry_completion(
                    complete_dlq(outbox, first_batch_id, reason, config, cancel, observers).await,
                );
            }
            Err(EgressError::Config(message)) => {
                delivery.set_error("config");
                if is_merged {
                    return UnitCompletion::Fallback(entries.to_vec());
                }
                let reason = DlqReason {
                    category: "egress_config".to_owned(),
                    http_status: None,
                    clickhouse_code: None,
                    message,
                };
                return from_entry_completion(
                    complete_dlq(outbox, first_batch_id, reason, config, cancel, observers).await,
                );
            }
            Err(EgressError::Cancelled) => return UnitCompletion::Cancelled,
            Err(err @ EgressError::Backpressure { .. }) if err.is_too_many_partitions_block() => {
                // Code 252 `Too many partitions for single INSERT block`: сервер гарантированно
                // не записал ни одного part'а, а повтор того же состава снова превысит лимит 100.
                delivery.set_error("too_many_partitions_block");
                if is_merged {
                    if let Some(t) = telemetry {
                        t.inc_delivery_ch_error(ChErrorClass::Backpressure);
                    }
                    return UnitCompletion::Fallback(entries.to_vec());
                }
                // Одиночный кадр сам содержит >100 партиций: повтор тех же неизменных байт число
                // партиций не уменьшит, поэтому уводим кадр в durable DLQ вместо вечного retry.
                if let Some(t) = telemetry {
                    t.inc_delivery_ch_error(ChErrorClass::Permanent);
                }
                tracing::warn!(
                    batch_id = %first_batch_id,
                    "одиночный INSERT отклонён Code 252 Too many partitions: кадр переводится в durable DLQ"
                );
                let reason = DlqReason::clickhouse_permanent(None, Some(252), err.to_string());
                return from_entry_completion(
                    complete_dlq(outbox, first_batch_id, reason, config, cancel, observers).await,
                );
            }
            Err(err @ (EgressError::Backpressure { .. } | EgressError::Transient(_))) => {
                let error_type = err.error_type();
                let retry_after = match &err {
                    EgressError::Backpressure { retry_after, .. } => {
                        if let Some(t) = telemetry {
                            t.inc_delivery_ch_error(ChErrorClass::Backpressure);
                        }
                        Some(*retry_after)
                    }
                    EgressError::Transient(_) => {
                        if let Some(t) = telemetry {
                            t.inc_delivery_ch_error(ChErrorClass::Transient);
                        }
                        None
                    }
                    _ => None,
                };
                match retry_or_stop(
                    attempt,
                    config,
                    cancel,
                    observers,
                    retry_after,
                    &delivery,
                    error_type,
                )
                .await
                {
                    RetryDecision::Continue => {}
                    RetryDecision::Cancelled => return UnitCompletion::Cancelled,
                    RetryDecision::Exhausted => {
                        return UnitCompletion::Pending { retry_after };
                    }
                }
            }
        }
        attempt = attempt.saturating_add(1);
    }
}

async fn deliver_entry<O: Outbox + ?Sized, E: Egress + ?Sized>(
    outbox: &O,
    egress: &E,
    router: Option<&Arc<crate::router::Router>>,
    entry: OutboxEntry,
    config: &DeliveryConfig,
    cancel: &CancellationToken,
    observers: DeliveryObservers<'_>,
) -> EntryCompletion {
    // После Outbox.read родителем служит сохранённый в WAL контекст `wal_append`;
    // для legacy-записей v1 без контекста создаётся новый root.
    #[cfg(feature = "otel")]
    let parent = entry.trace_context.as_ref();
    #[cfg(not(feature = "otel"))]
    let parent: Option<&rouse_core::TraceContext> = None;
    let delivery = otel_span!(OtelSpanKind::Internal, "rouse.delivery", parent);
    if delivery.is_active() {
        delivery.set_string("rouse.batch_id", entry.metadata.batch_id.to_string());
        delivery.set_str("rouse.stream", &entry.metadata.stream);
        delivery.set_u64("rouse.sequence", entry.sequence);
    }

    let DeliveryObservers { telemetry, .. } = observers;
    let batch_id = entry.metadata.batch_id;
    let route = if let Some(router) = router {
        match router.resolve_batch(&entry.metadata, &entry.payload) {
            Ok(route) => {
                if delivery.is_active() {
                    delivery.set_str("rouse.pool", &route.pool_id);
                }
                Some(route)
            }
            Err(err @ crate::router::RouterError::RouteSnapshotUnavailable { .. }) => {
                tracing::warn!(
                    batch_id = %batch_id,
                    error = %err,
                    "маршрут исходного поколения недоступен; батч оставлен в Outbox Pending"
                );
                return EntryCompletion::Pending { retry_after: None };
            }
            Err(err) => {
                return complete_dlq(
                    outbox,
                    batch_id,
                    err.into_dlq_reason(),
                    config,
                    cancel,
                    observers,
                )
                .await;
            }
        }
    } else {
        None
    };
    let delivery_ctx = delivery.context();
    let prepared = match prepare_payload(&entry, config.output_format, delivery_ctx.as_ref()) {
        Ok(prepared) => prepared,
        Err(reason) => {
            delivery.set_error("payload_prepare");
            if matches!(reason.category.as_str(), "wal_decode" | "clickhouse_encode")
                && let Some(t) = telemetry
            {
                t.inc_delivery_decode_error();
            }
            return complete_dlq(outbox, batch_id, reason, config, cancel, observers).await;
        }
    };
    let mut metadata = prepared.metadata;
    metadata.compression = route
        .as_ref()
        .map_or(config.compression, crate::router::RouteHandle::compression);
    if prepared.skip_empty_insert {
        // Пустой INSERT в Native ClickHouse 25.8 отклоняет с Code 62 (Empty query).
        // Подтверждаем без INSERT только реально пустой декодированный Arrow батч;
        // сырые форматы отправляются в Egress всегда, даже при row_count == 0.
        return complete_delivered(outbox, batch_id, config, cancel, observers).await;
    }

    let payload = prepared.body;
    let columns = prepared.columns;
    let insert_format = prepared.insert_format;
    let mut attempt = 0u32;
    loop {
        if cancel.is_cancelled() {
            return EntryCompletion::Cancelled;
        }
        let batch = EgressBatch::new(
            metadata.clone(),
            payload.clone(),
            attempt,
            EgressTarget::DirectHttp,
        );
        let batch = match &columns {
            Some(cols) => batch.with_columns(cols.clone()),
            None => batch,
        };
        let batch = match insert_format {
            Some(format) => batch.with_insert_format(format),
            None => batch,
        };
        #[cfg(feature = "otel")]
        let batch = batch.with_trace(
            delivery_ctx.clone(),
            route.as_ref().map(|route| route.pool_id.clone()),
        );
        let attempt_started = std::time::Instant::now();
        let send_result = match (&router, &route) {
            (Some(router), Some(route)) => router.send(route, batch).await,
            _ => egress.send(batch).await,
        };
        if let Some(t) = telemetry {
            t.observe_delivery_attempt(attempt_started.elapsed());
        }
        match send_result {
            Ok(ack) => match ack.status {
                AckStatus::Delivered => {
                    return complete_delivered(outbox, batch_id, config, cancel, observers).await;
                }
                AckStatus::Permanent => {
                    delivery.set_error("permanent_ack");
                    if let Some(t) = telemetry {
                        t.inc_delivery_ch_error(ChErrorClass::Permanent);
                    }
                    let reason = DlqReason::clickhouse_permanent(
                        ack.http_status,
                        ack.clickhouse_code,
                        ack.message,
                    );
                    return complete_dlq(outbox, batch_id, reason, config, cancel, observers).await;
                }
                AckStatus::Cancelled => return EntryCompletion::Cancelled,
                AckStatus::Retryable => {
                    if let Some(t) = telemetry {
                        t.inc_delivery_ch_error(ChErrorClass::Transient);
                    }
                    match retry_or_stop(
                        attempt,
                        config,
                        cancel,
                        observers,
                        None,
                        &delivery,
                        "retryable_ack",
                    )
                    .await
                    {
                        RetryDecision::Continue => {}
                        RetryDecision::Cancelled => return EntryCompletion::Cancelled,
                        RetryDecision::Exhausted => {
                            return EntryCompletion::Pending { retry_after: None };
                        }
                    }
                }
            },
            Err(EgressError::Permanent {
                http_status,
                code,
                message,
            }) => {
                delivery.set_error("permanent");
                if let Some(t) = telemetry {
                    t.inc_delivery_ch_error(ChErrorClass::Permanent);
                }
                let reason = DlqReason::clickhouse_permanent(http_status, code, message);
                return complete_dlq(outbox, batch_id, reason, config, cancel, observers).await;
            }
            Err(EgressError::Config(message)) => {
                delivery.set_error("config");
                let reason = DlqReason {
                    category: "egress_config".to_owned(),
                    http_status: None,
                    clickhouse_code: None,
                    message,
                };
                return complete_dlq(outbox, batch_id, reason, config, cancel, observers).await;
            }
            Err(EgressError::Cancelled) => return EntryCompletion::Cancelled,
            Err(err @ EgressError::Backpressure { .. }) if err.is_too_many_partitions_block() => {
                // Одиночный кадр с >100 партиций: повтор тех же байт не уменьшит число партиций —
                // durable DLQ с явным кодом 252 вместо бесконечного Backpressure retry.
                delivery.set_error("too_many_partitions_block");
                if let Some(t) = telemetry {
                    t.inc_delivery_ch_error(ChErrorClass::Permanent);
                }
                tracing::warn!(
                    batch_id = %batch_id,
                    "одиночный INSERT отклонён Code 252 Too many partitions: кадр переводится в durable DLQ"
                );
                let reason = DlqReason::clickhouse_permanent(None, Some(252), err.to_string());
                return complete_dlq(outbox, batch_id, reason, config, cancel, observers).await;
            }
            Err(err @ (EgressError::Backpressure { .. } | EgressError::Transient(_))) => {
                let error_type = err.error_type();
                let retry_after = match &err {
                    EgressError::Backpressure { retry_after, .. } => {
                        if let Some(t) = telemetry {
                            t.inc_delivery_ch_error(ChErrorClass::Backpressure);
                        }
                        Some(*retry_after)
                    }
                    EgressError::Transient(_) => {
                        if let Some(t) = telemetry {
                            t.inc_delivery_ch_error(ChErrorClass::Transient);
                        }
                        None
                    }
                    _ => None,
                };
                match retry_or_stop(
                    attempt,
                    config,
                    cancel,
                    observers,
                    retry_after,
                    &delivery,
                    error_type,
                )
                .await
                {
                    RetryDecision::Continue => {}
                    RetryDecision::Cancelled => return EntryCompletion::Cancelled,
                    RetryDecision::Exhausted => return EntryCompletion::Pending { retry_after },
                }
            }
        }
        attempt = attempt.saturating_add(1);
    }
}

async fn complete_unit_ids<O: Outbox + ?Sized>(
    outbox: &O,
    batch_ids: &[BatchId],
    config: &DeliveryConfig,
    cancel: &CancellationToken,
    observers: DeliveryObservers<'_>,
) -> EntryCompletion {
    if batch_ids.len() == 1 {
        complete_delivered(outbox, batch_ids[0], config, cancel, observers).await
    } else {
        complete_delivered_many(outbox, batch_ids, config, cancel, observers).await
    }
}

async fn complete_delivered<O: Outbox + ?Sized>(
    outbox: &O,
    batch_id: BatchId,
    config: &DeliveryConfig,
    cancel: &CancellationToken,
    observers: DeliveryObservers<'_>,
) -> EntryCompletion {
    let DeliveryObservers { stats, telemetry } = observers;
    match outbox.mark_delivered(batch_id).await {
        Ok(()) => {
            stats.delivered.fetch_add(1, Ordering::Relaxed);
            if let Some(t) = telemetry {
                t.inc_delivery_delivered_by(1);
            }
            EntryCompletion::Delivered
        }
        Err(rouse_store::OutboxError::Stopped) => EntryCompletion::Stopped,
        Err(_) => {
            stats.outbox_errors.fetch_add(1, Ordering::Relaxed);
            if let Some(t) = telemetry {
                t.inc_delivery_outbox_error();
            }
            wait_after_outbox_error(config, cancel).await
        }
    }
}

async fn complete_delivered_many<O: Outbox + ?Sized>(
    outbox: &O,
    batch_ids: &[BatchId],
    config: &DeliveryConfig,
    cancel: &CancellationToken,
    observers: DeliveryObservers<'_>,
) -> EntryCompletion {
    let DeliveryObservers { stats, telemetry } = observers;
    if batch_ids.is_empty() {
        return EntryCompletion::Delivered;
    }
    match outbox.mark_delivered_many(batch_ids).await {
        Ok(()) => {
            let count = u64::try_from(batch_ids.len()).unwrap_or(u64::MAX);
            stats.delivered.fetch_add(count, Ordering::Relaxed);
            if let Some(t) = telemetry {
                t.inc_delivery_delivered_by(count);
            }
            EntryCompletion::Delivered
        }
        Err(rouse_store::OutboxError::Stopped) => EntryCompletion::Stopped,
        Err(_) => {
            // Курсор откатывается на min_sequence в on_unit_task_finished, а из уже подтверждённых
            // кадров Outbox.read пропускает Delivered: ни один кадр не теряется и не зависает.
            stats.outbox_errors.fetch_add(1, Ordering::Relaxed);
            if let Some(t) = telemetry {
                t.inc_delivery_outbox_error();
            }
            wait_after_outbox_error(config, cancel).await
        }
    }
}

async fn complete_dlq<O: Outbox + ?Sized>(
    outbox: &O,
    batch_id: BatchId,
    reason: DlqReason,
    config: &DeliveryConfig,
    cancel: &CancellationToken,
    observers: DeliveryObservers<'_>,
) -> EntryCompletion {
    let DeliveryObservers { stats, telemetry } = observers;
    // INSERT в ClickHouse уже вернул Permanent: повторно INSERT не отправляем ни при каком сбое
    // `mark_dlq`. Ретраим ТОЛЬКО запись в DLQ с коротким backoff, пока переносчик не освободит RAM-DLQ.
    let mut backoff = config
        .initial_backoff
        .max(Duration::from_millis(1))
        .min(Duration::from_millis(20));
    loop {
        match outbox.mark_dlq(batch_id, reason.clone()).await {
            Ok(()) => {
                stats.dlq.fetch_add(1, Ordering::Relaxed);
                if let Some(t) = telemetry {
                    t.inc_delivery_dlq();
                }
                return EntryCompletion::Dlq;
            }
            Err(rouse_store::OutboxError::Stopped) => return EntryCompletion::Stopped,
            Err(_) => {
                stats.outbox_errors.fetch_add(1, Ordering::Relaxed);
                if let Some(t) = telemetry {
                    t.inc_delivery_outbox_error();
                }
                tokio::select! {
                    _ = cancel.cancelled() => return EntryCompletion::Cancelled,
                    _ = tokio::time::sleep(backoff) => {}
                }
                backoff = (backoff * 2).min(Duration::from_millis(100));
            }
        }
    }
}

async fn wait_after_outbox_error(
    config: &DeliveryConfig,
    cancel: &CancellationToken,
) -> EntryCompletion {
    let delay = backoff_with_jitter(0, config.initial_backoff, config.max_backoff);
    tokio::select! {
        _ = cancel.cancelled() => EntryCompletion::Cancelled,
        _ = tokio::time::sleep(delay) => EntryCompletion::OutboxRetry,
    }
}

async fn retry_or_stop(
    attempt: u32,
    config: &DeliveryConfig,
    cancel: &CancellationToken,
    observers: DeliveryObservers<'_>,
    retry_after: Option<Duration>,
    delivery: &OtelSpan,
    error_type: &'static str,
) -> RetryDecision {
    let DeliveryObservers { stats, telemetry } = observers;
    if config.max_attempts > 0 && attempt.saturating_add(1) >= config.max_attempts {
        return RetryDecision::Exhausted;
    }
    stats.retries.fetch_add(1, Ordering::Relaxed);
    if let Some(t) = telemetry {
        t.inc_delivery_retry();
    }
    let exp = backoff_with_jitter(attempt, config.initial_backoff, config.max_backoff);
    let delay = retry_after.map_or(exp, |ra| ra.max(exp));
    #[cfg(not(feature = "otel"))]
    let _ = (delivery, error_type);
    #[cfg(feature = "otel")]
    if delivery.is_active() {
        let _guard = delivery.enter();
        tracing::event!(
            name: "retry_scheduled",
            target: "rouse",
            tracing::Level::INFO,
            {
                "rouse.attempt" = u64::from(attempt),
                "retry_delay_ms" = u64::try_from(delay.as_millis()).unwrap_or(u64::MAX),
                "error.type" = error_type,
            }
        );
    }
    tokio::select! {
        _ = cancel.cancelled() => RetryDecision::Cancelled,
        _ = tokio::time::sleep(delay) => RetryDecision::Continue,
    }
}

fn backoff_with_jitter(attempt: u32, initial: Duration, max: Duration) -> Duration {
    let shift = attempt.min(20);
    let base_ms = initial
        .as_millis()
        .saturating_mul(1u128 << shift)
        .min(max.as_millis().max(1));
    // Детерминированный по батчу/времени джиттер в диапазоне [0.5, 1.5) без лишнего мьютекса.
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0u128, |d| u128::from(d.subsec_nanos()));
    let factor_permille = 500 + (nanos.wrapping_mul(2654435761) % 1000) as u64;
    Duration::from_millis((base_ms as u64).saturating_mul(factor_permille) / 1000)
}

/// Период опроса RAM-DLQ процессным переносчиком (компактный и быстрый перенос без нагрузки на CPU).
const MEMORY_DLQ_POLL_INTERVAL: Duration = Duration::from_millis(50);

/// Один неразрушающий проход переноса RAM-DLQ в дисковый `WalOutbox` DLQ.
///
/// Запись удаляется из `memory` (и снимает offsets через `OutboxCompletion::DlqPersisted`) только после
/// успешного `disk.append_dlq` (или подтверждённого дубликата `DuplicateBatch`). При отмене `cancel`
/// или ошибке записи недописанный остаток и текущий элемент остаются в RAM-DLQ нетронутыми.
/// Возвращает число удалённых из RAM-DLQ записей.
async fn persist_memory_dlq_once(
    memory: &InMemoryOutbox,
    disk: &WalOutbox,
    max_items: usize,
    cancel: Option<&CancellationToken>,
) -> usize {
    let items = match memory.peek_dlq(max_items.max(1)) {
        Ok(items) => items,
        Err(_) => return 0,
    };
    let mut persisted = 0usize;
    for item in items {
        if cancel.is_some_and(CancellationToken::is_cancelled) {
            break;
        }
        let batch_id = item.entry.metadata.batch_id;
        let new_entry = NewOutboxEntry {
            metadata: item.entry.metadata,
            payload: item.entry.payload,
            columns: item.entry.columns,
            body_kind: item.entry.body_kind,
            durability: Durability::GroupSync,
            table_quota: TableQuota::default(),
            #[cfg(feature = "otel")]
            trace_context: item.entry.trace_context,
        };
        match disk.append_dlq(new_entry, item.reason).await {
            Ok(_) | Err(OutboxError::DuplicateBatch(_)) => match memory.remove_dlq(&[batch_id]) {
                Ok(removed) => persisted = persisted.saturating_add(removed),
                Err(_) => break,
            },
            Err(OutboxError::Stopped) => break,
            Err(err) => {
                tracing::warn!(%err, %batch_id, "перенос RAM-DLQ в дисковый WAL DLQ отложен: ошибка записи");
                break;
            }
        }
    }
    persisted
}

/// Единый процессный переносчик общего `InMemoryOutbox` RAM-DLQ в дисковый `WalOutbox` DLQ.
///
/// Работает независимо от Kafka-движков (в т.ч. для push-only memory-маршрутов), пробуждается каждые
/// 50 мс. При отмене `cancel` выполняет финальный перенос с жёстким дедлайном 2 с (WAL в `main.rs`
/// закрывается только после завершения `delivery_tasks`, куда входит и эта задача).
pub async fn run_memory_dlq_drainer(
    memory: Arc<InMemoryOutbox>,
    disk: WalOutbox,
    cancel: CancellationToken,
) {
    let mut interval = tokio::time::interval(MEMORY_DLQ_POLL_INTERVAL);
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        tokio::select! {
            _ = cancel.cancelled() => break,
            _ = interval.tick() => {}
        }
        persist_memory_dlq_once(&memory, &disk, 128, Some(&cancel)).await;
    }

    let deadline = TokioInstant::now() + Duration::from_secs(2);
    loop {
        if TokioInstant::now() >= deadline {
            break;
        }
        let persisted = persist_memory_dlq_once(&memory, &disk, 256, None).await;
        if persisted == 0 {
            break;
        }
    }
}

struct PreparedPayload {
    body: Bytes,
    metadata: BatchMetadata,
    columns: Option<Arc<[String]>>,
    insert_format: Option<InsertFormat>,
    /// Истина ТОЛЬКО для декодированного Arrow батча с 0 строк (CH отклоняет пустой Native Code 62).
    skip_empty_insert: bool,
}

fn prepare_payload(
    entry: &OutboxEntry,
    target_format: PayloadFormat,
    parent: Option<&rouse_core::TraceContext>,
) -> Result<PreparedPayload, DlqReason> {
    let encode = otel_span!(OtelSpanKind::Internal, "rouse.delivery.encode", parent);
    encode.set_str(
        "rouse.format",
        crate::ingress::payload_format_name(target_format),
    );
    let mut metadata = entry.metadata.clone();

    if entry.body_kind == BodyKind::ValuesTuples {
        // Готовые кортежи `VALUES`: никакого Arrow-кодера, сырые байты напрямую в `FORMAT Values`.
        let trimmed = crate::ingress::trim_values_chunk(&entry.payload);
        let start = trimmed.as_ptr() as usize - entry.payload.as_ptr() as usize;
        let body = if trimmed.len() == entry.payload.len() {
            entry.payload.clone()
        } else {
            entry.payload.slice(start..start + trimmed.len())
        };
        let columns = if entry.columns.is_empty() {
            None
        } else {
            Some(entry.columns.clone().into())
        };
        metadata.format = PayloadFormat::RawBytes;
        metadata.uncompressed_bytes = body.len() as u64;
        if encode.is_active() {
            encode.set_u64("rouse.row_count", metadata.row_count);
        }
        return Ok(PreparedPayload {
            body,
            metadata,
            columns,
            insert_format: Some(InsertFormat::Values),
            skip_empty_insert: false,
        });
    }

    if metadata.format == PayloadFormat::RowBinary || metadata.format == PayloadFormat::JsonEachRow
    {
        let insert_format = if metadata.format == PayloadFormat::JsonEachRow {
            Some(InsertFormat::JsonEachRow)
        } else {
            None
        };
        let columns = if entry.columns.is_empty() {
            None
        } else {
            Some(entry.columns.clone().into())
        };
        metadata.uncompressed_bytes = entry.payload.len() as u64;
        if encode.is_active() {
            encode.set_u64("rouse.row_count", metadata.row_count);
        }
        return Ok(PreparedPayload {
            body: entry.payload.clone(),
            metadata,
            columns,
            insert_format,
            skip_empty_insert: false,
        });
    }

    if metadata.format == PayloadFormat::Native {
        metadata.uncompressed_bytes = entry.payload.len() as u64;
        if encode.is_active() {
            encode.set_u64("rouse.row_count", metadata.row_count);
        }
        return Ok(PreparedPayload {
            body: entry.payload.clone(),
            metadata,
            columns: None,
            insert_format: None,
            skip_empty_insert: false,
        });
    }
    if metadata.format != PayloadFormat::ArrowIpc {
        encode.set_error("unsupported_format");
        return Err(DlqReason {
            category: "unsupported_format".to_owned(),
            http_status: None,
            clickhouse_code: None,
            message: format!(
                "формат {:?} не поддерживается для доставки в ClickHouse",
                metadata.format
            ),
        });
    }
    let batch = decode_arrow_ipc(&entry.payload).map_err(|err| {
        encode.set_error("wal_decode");
        DlqReason {
            category: "wal_decode".to_owned(),
            http_status: None,
            clickhouse_code: None,
            message: format!("не удалось декодировать Arrow IPC из WAL: {err}"),
        }
    })?;
    // Порядок колонок в теле `FORMAT Native`/`RowBinary` = порядок полей RecordBatch.
    let columns: Arc<[String]> = batch
        .schema()
        .fields()
        .iter()
        .map(|f| f.name().clone())
        .collect::<Vec<_>>()
        .into();
    let encoded =
        encode_clickhouse_batch(&batch, target_format, Compression::None).map_err(|err| {
            encode.set_error("clickhouse_encode");
            DlqReason {
                category: "clickhouse_encode".to_owned(),
                http_status: None,
                clickhouse_code: None,
                message: format!("не удалось закодировать батч в ClickHouse: {err}"),
            }
        })?;
    metadata.format = target_format;
    metadata.row_count = encoded.rows;
    metadata.uncompressed_bytes = encoded.uncompressed_len as u64;
    if encode.is_active() {
        encode.set_u64("rouse.row_count", metadata.row_count);
    }
    Ok(PreparedPayload {
        body: encoded.body,
        metadata,
        columns: Some(columns),
        insert_format: None,
        skip_empty_insert: encoded.rows == 0,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::egress::Egress;
    use rouse_codec::arrow::{arrow_schema_for, encode_arrow_ipc};
    use rouse_core::{BatchId, BundleHash, Generation, RouteTarget, SchemaId};
    use rouse_store::{Durability, InMemoryOutbox, NewOutboxEntry};
    use std::sync::Mutex;

    fn sample_arrow_ipc() -> Bytes {
        let def = rouse_core::SchemaDefinition {
            id: SchemaId(1),
            generation: Generation::INITIAL,
            format: rouse_core::SchemaFormat::JsonSchema,
            subject: "s".into(),
            version: 1,
            definition: "{}".into(),
            columns: vec![rouse_core::ColumnMapping {
                source_path: "id".into(),
                ch_column: "id".into(),
                ch_type: "LowCardinality(String)".into(),
                nullable: false,
            }],
        };
        let schema = arrow_schema_for(&def).unwrap();
        let col = arrow_array::StringArray::from(vec!["a"]);
        let batch =
            arrow_array::RecordBatch::try_new(schema, vec![std::sync::Arc::new(col)]).unwrap();
        encode_arrow_ipc(&batch).unwrap()
    }

    fn no_coalesce() -> crate::config::BatchingConfig {
        crate::config::BatchingConfig {
            enabled: false,
            ..Default::default()
        }
    }

    fn meta(batch_id: BatchId) -> BatchMetadata {
        BatchMetadata {
            batch_id,
            bundle_hash: BundleHash::ZERO,
            schema_id: SchemaId(1),
            schema_generation: Generation::INITIAL,
            route_generation: Generation::INITIAL,
            stream: "db.t".into(),
            target: RouteTarget::DefaultPool,
            format: PayloadFormat::ArrowIpc,
            compression: Compression::None,
            row_count: 1,
            uncompressed_bytes: 0,
            created_at_unix_ms: 1,
            pinned_route: None,
        }
    }

    #[derive(Default)]
    struct MockEgress {
        calls: Mutex<Vec<(BatchId, String, String, u32)>>,
        attempts: AtomicU64,
        fail_times: AtomicU64,
        permanent: std::sync::atomic::AtomicBool,
    }

    impl Egress for MockEgress {
        async fn send(&self, batch: EgressBatch) -> Result<rouse_core::DeliveryAck, EgressError> {
            self.attempts.fetch_add(1, Ordering::Relaxed);
            let n = self.fail_times.load(Ordering::Relaxed);
            if self.permanent.load(Ordering::Relaxed) {
                return Err(EgressError::Permanent {
                    http_status: Some(404),
                    code: Some(60),
                    message: "unknown table".into(),
                });
            }
            if n > 0 {
                self.fail_times.fetch_sub(1, Ordering::Relaxed);
                return Err(EgressError::Transient("temporary".into()));
            }
            self.calls.lock().unwrap().push((
                batch.metadata.batch_id,
                batch.dedup_token,
                batch.query_id,
                batch.attempt,
            ));
            Ok(rouse_core::DeliveryAck::delivered(
                batch.metadata.batch_id,
                1,
            ))
        }
    }

    #[tokio::test]
    async fn delivers_arrow_ipc_from_wal_without_registry_and_retries() {
        let outbox = Arc::new(InMemoryOutbox::new(1 << 20));
        let egress = Arc::new(MockEgress::default());
        let id = BatchId::new();
        outbox
            .append(NewOutboxEntry {
                metadata: meta(id),
                payload: sample_arrow_ipc(),
                durability: Durability::Relaxed,
                table_quota: rouse_store::TableQuota::default(),
                #[cfg(feature = "otel")]
                trace_context: None,
                columns: Vec::new(),
                body_kind: rouse_store::BodyKind::default(),
            })
            .await
            .unwrap();
        egress.fail_times.store(2, Ordering::Relaxed);
        let cancel = CancellationToken::new();
        let loop_ = DeliveryLoop::new(
            outbox.clone(),
            egress.clone(),
            DeliveryConfig {
                initial_backoff: Duration::from_millis(1),
                idle_poll_interval: Duration::from_millis(5),
                ..Default::default()
            },
            cancel.clone(),
        )
        .unwrap()
        .with_coalesce(no_coalesce());
        let stats = loop_.stats();
        let handle = tokio::spawn(loop_.run());
        for _ in 0..100 {
            if stats.delivered() == 1 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        cancel.cancel();
        handle.await.unwrap();
        assert_eq!(stats.delivered(), 1);
        assert_eq!(stats.retries(), 2);
        assert_eq!(outbox.checkpoint().await.unwrap().pending_count, 0);
        let calls = egress.calls.lock().unwrap();
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0].0, id);
        assert_eq!(calls[0].1, id.dedup_token());
    }

    #[tokio::test]
    async fn permanent_error_moves_batch_to_dlq() {
        let outbox = Arc::new(InMemoryOutbox::new(1 << 20));
        let egress = Arc::new(MockEgress::default());
        egress.permanent.store(true, Ordering::Relaxed);
        let id = BatchId::new();
        outbox
            .append(NewOutboxEntry {
                metadata: meta(id),
                payload: sample_arrow_ipc(),
                durability: Durability::Relaxed,
                table_quota: rouse_store::TableQuota::default(),
                #[cfg(feature = "otel")]
                trace_context: None,
                columns: Vec::new(),
                body_kind: rouse_store::BodyKind::default(),
            })
            .await
            .unwrap();
        let cancel = CancellationToken::new();
        let loop_ = DeliveryLoop::new(
            outbox.clone(),
            egress,
            DeliveryConfig {
                idle_poll_interval: Duration::from_millis(5),
                ..Default::default()
            },
            cancel.clone(),
        )
        .unwrap()
        .with_coalesce(no_coalesce());
        let stats = loop_.stats();
        let handle = tokio::spawn(loop_.run());
        for _ in 0..100 {
            if stats.dlq() == 1 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        cancel.cancel();
        handle.await.unwrap();
        assert_eq!(stats.dlq(), 1);
        let cp = outbox.checkpoint().await.unwrap();
        assert_eq!(cp.dlq_count, 1);
        assert_eq!(cp.pending_count, 0);
    }

    struct PanicEgress;

    impl Egress for PanicEgress {
        async fn send(&self, _batch: EgressBatch) -> Result<rouse_core::DeliveryAck, EgressError> {
            panic!("injected egress panic");
        }
    }

    #[tokio::test]
    async fn panicking_task_moves_batch_to_dlq_without_stranding_pending() {
        let outbox = Arc::new(InMemoryOutbox::new(1 << 20));
        let id = BatchId::new();
        outbox
            .append(NewOutboxEntry {
                metadata: meta(id),
                payload: sample_arrow_ipc(),
                durability: Durability::Relaxed,
                table_quota: rouse_store::TableQuota::default(),
                #[cfg(feature = "otel")]
                trace_context: None,
                columns: Vec::new(),
                body_kind: rouse_store::BodyKind::default(),
            })
            .await
            .unwrap();
        let cancel = CancellationToken::new();
        let loop_ = DeliveryLoop::new(
            outbox.clone(),
            Arc::new(PanicEgress),
            DeliveryConfig {
                idle_poll_interval: Duration::from_millis(5),
                ..Default::default()
            },
            cancel.clone(),
        )
        .unwrap()
        .with_coalesce(no_coalesce());
        let stats = loop_.stats();
        let handle = tokio::spawn(loop_.run());
        for _ in 0..100 {
            if stats.dlq() == 1 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        cancel.cancel();
        handle.await.unwrap();
        assert_eq!(stats.dlq(), 1);
        assert_eq!(stats.delivered(), 0);
        let cp = outbox.checkpoint().await.unwrap();
        assert_eq!(cp.dlq_count, 1);
        assert_eq!(cp.pending_count, 0);
    }

    #[tokio::test]
    async fn zero_row_batch_is_delivered_without_egress_call() {
        let outbox = Arc::new(InMemoryOutbox::new(1 << 20));
        let def = rouse_core::SchemaDefinition {
            id: SchemaId(1),
            generation: Generation::INITIAL,
            format: rouse_core::SchemaFormat::JsonSchema,
            subject: "s".into(),
            version: 1,
            definition: "{}".into(),
            columns: vec![rouse_core::ColumnMapping {
                source_path: "id".into(),
                ch_column: "id".into(),
                ch_type: "LowCardinality(String)".into(),
                nullable: false,
            }],
        };
        let schema = arrow_schema_for(&def).unwrap();
        let col = arrow_array::StringArray::from(Vec::<&str>::new());
        let batch =
            arrow_array::RecordBatch::try_new(schema, vec![std::sync::Arc::new(col)]).unwrap();
        assert_eq!(batch.num_rows(), 0);
        let id = BatchId::new();
        let mut metadata = meta(id);
        metadata.row_count = 0;
        outbox
            .append(NewOutboxEntry {
                metadata,
                payload: encode_arrow_ipc(&batch).unwrap(),
                durability: Durability::Relaxed,
                table_quota: rouse_store::TableQuota::default(),
                #[cfg(feature = "otel")]
                trace_context: None,
                columns: Vec::new(),
                body_kind: rouse_store::BodyKind::default(),
            })
            .await
            .unwrap();
        let egress = Arc::new(MockEgress::default());
        let cancel = CancellationToken::new();
        let loop_ = DeliveryLoop::new(
            outbox.clone(),
            egress.clone(),
            DeliveryConfig {
                idle_poll_interval: Duration::from_millis(5),
                ..Default::default()
            },
            cancel.clone(),
        )
        .unwrap()
        .with_coalesce(no_coalesce());
        let stats = loop_.stats();
        let handle = tokio::spawn(loop_.run());
        for _ in 0..100 {
            if stats.delivered() == 1 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        cancel.cancel();
        handle.await.unwrap();
        assert_eq!(stats.delivered(), 1);
        assert_eq!(stats.dlq(), 0);
        assert!(egress.calls.lock().unwrap().is_empty());
        assert_eq!(outbox.checkpoint().await.unwrap().pending_count, 0);
    }

    #[tokio::test]
    async fn native_passthrough_with_zero_row_count_is_sent_to_egress() {
        for enabled in [false, true] {
            let outbox = Arc::new(InMemoryOutbox::new(1 << 20));
            let id = BatchId::new();
            let mut metadata = meta(id);
            metadata.format = PayloadFormat::Native;
            metadata.row_count = 0;
            let body = Bytes::from_static(b"native-payload-without-row-count");
            outbox
                .append(NewOutboxEntry {
                    metadata,
                    payload: body.clone(),
                    durability: Durability::Relaxed,
                    table_quota: rouse_store::TableQuota::default(),
                    #[cfg(feature = "otel")]
                    trace_context: None,
                    columns: Vec::new(),
                    body_kind: rouse_store::BodyKind::default(),
                })
                .await
                .unwrap();
            let egress = Arc::new(MockEgress::default());
            let cancel = CancellationToken::new();
            let loop_ = DeliveryLoop::new(
                outbox.clone(),
                egress.clone(),
                DeliveryConfig {
                    idle_poll_interval: Duration::from_millis(2),
                    ..Default::default()
                },
                cancel.clone(),
            )
            .unwrap()
            .with_coalesce(crate::config::BatchingConfig {
                enabled,
                ..Default::default()
            });
            let stats = loop_.stats();
            let handle = tokio::spawn(loop_.run());
            for _ in 0..200 {
                if stats.delivered() == 1 {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
            cancel.cancel();
            handle.await.unwrap();
            assert_eq!(stats.delivered(), 1, "enabled={enabled}");
            assert_eq!(stats.dlq(), 0);
            assert_eq!(outbox.checkpoint().await.unwrap().pending_count, 0);
            let calls = egress.calls.lock().unwrap();
            assert_eq!(calls.len(), 1);
            assert_eq!(calls[0].0, id);
            assert_eq!(calls[0].1, id.dedup_token());
        }
    }

    #[tokio::test]
    async fn multiple_batches_all_delivered_with_max_concurrency_one() {
        let outbox = Arc::new(InMemoryOutbox::new(1 << 20));
        let egress = Arc::new(MockEgress::default());
        let mut ids = Vec::new();
        for _ in 0..6 {
            let id = BatchId::new();
            ids.push(id);
            outbox
                .append(NewOutboxEntry {
                    metadata: meta(id),
                    payload: sample_arrow_ipc(),
                    durability: Durability::Relaxed,
                    table_quota: rouse_store::TableQuota::default(),
                    #[cfg(feature = "otel")]
                    trace_context: None,
                    columns: Vec::new(),
                    body_kind: rouse_store::BodyKind::default(),
                })
                .await
                .unwrap();
        }
        let cancel = CancellationToken::new();
        let loop_ = DeliveryLoop::new(
            outbox.clone(),
            egress.clone(),
            DeliveryConfig {
                max_concurrency: 1,
                read_limits: ReadLimits {
                    max_entries: 16,
                    max_bytes: 1 << 20,
                },
                idle_poll_interval: Duration::from_millis(5),
                ..Default::default()
            },
            cancel.clone(),
        )
        .unwrap()
        .with_coalesce(no_coalesce());
        let stats = loop_.stats();
        let handle = tokio::spawn(loop_.run());
        for _ in 0..200 {
            if stats.delivered() == 6 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        cancel.cancel();
        handle.await.unwrap();
        assert_eq!(stats.delivered(), 6);
        assert_eq!(outbox.checkpoint().await.unwrap().pending_count, 0);
        let calls = egress.calls.lock().unwrap();
        let delivered_ids: HashSet<BatchId> = calls.iter().map(|c| c.0).collect();
        assert_eq!(delivered_ids, ids.into_iter().collect::<HashSet<_>>());
    }

    struct FlakyOutbox<O> {
        inner: Arc<O>,
        fail_delivered: AtomicU64,
        fail_dlq: AtomicU64,
        storage_full_dlq: bool,
    }

    impl<O: Outbox> Outbox for FlakyOutbox<O> {
        async fn append(
            &self,
            entry: NewOutboxEntry,
        ) -> Result<rouse_store::OutboxAck, rouse_store::OutboxError> {
            self.inner.append(entry).await
        }

        async fn read(
            &self,
            cursor: rouse_store::OutboxCursor,
            limits: ReadLimits,
        ) -> Result<Vec<OutboxEntry>, rouse_store::OutboxError> {
            self.inner.read(cursor, limits).await
        }

        async fn mark_delivered(&self, batch_id: BatchId) -> Result<(), rouse_store::OutboxError> {
            let n = self.fail_delivered.load(Ordering::Relaxed);
            if n > 0 {
                self.fail_delivered.fetch_sub(1, Ordering::Relaxed);
                return Err(rouse_store::OutboxError::Codec("injected failure".into()));
            }
            self.inner.mark_delivered(batch_id).await
        }

        async fn mark_dlq(
            &self,
            batch_id: BatchId,
            reason: DlqReason,
        ) -> Result<(), rouse_store::OutboxError> {
            let n = self.fail_dlq.load(Ordering::Relaxed);
            if n > 0 {
                self.fail_dlq.fetch_sub(1, Ordering::Relaxed);
                if self.storage_full_dlq {
                    return Err(rouse_store::OutboxError::StorageFull {
                        requested: 1,
                        available: 0,
                    });
                }
                return Err(rouse_store::OutboxError::Codec("injected failure".into()));
            }
            self.inner.mark_dlq(batch_id, reason).await
        }

        async fn checkpoint(&self) -> Result<rouse_store::Checkpoint, rouse_store::OutboxError> {
            self.inner.checkpoint().await
        }

        async fn recover(&self) -> Result<rouse_store::RecoveryState, rouse_store::OutboxError> {
            self.inner.recover().await
        }
    }

    #[tokio::test]
    async fn mark_delivered_failure_retries_without_losing_batch() {
        let outbox = Arc::new(FlakyOutbox {
            inner: Arc::new(InMemoryOutbox::new(1 << 20)),
            fail_delivered: AtomicU64::new(2),
            fail_dlq: AtomicU64::new(0),
            storage_full_dlq: false,
        });
        let id = BatchId::new();
        outbox
            .append(NewOutboxEntry {
                metadata: meta(id),
                payload: sample_arrow_ipc(),
                durability: Durability::Relaxed,
                table_quota: rouse_store::TableQuota::default(),
                #[cfg(feature = "otel")]
                trace_context: None,
                columns: Vec::new(),
                body_kind: rouse_store::BodyKind::default(),
            })
            .await
            .unwrap();
        let cancel = CancellationToken::new();
        let loop_ = DeliveryLoop::new(
            outbox.clone(),
            Arc::new(MockEgress::default()),
            DeliveryConfig {
                initial_backoff: Duration::from_millis(1),
                idle_poll_interval: Duration::from_millis(5),
                ..Default::default()
            },
            cancel.clone(),
        )
        .unwrap()
        .with_coalesce(no_coalesce());
        let stats = loop_.stats();
        let handle = tokio::spawn(loop_.run());
        for _ in 0..200 {
            if stats.delivered() == 1 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        cancel.cancel();
        handle.await.unwrap();
        assert_eq!(stats.outbox_errors(), 2);
        assert_eq!(stats.delivered(), 1);
        assert_eq!(outbox.checkpoint().await.unwrap().pending_count, 0);
    }

    #[tokio::test]
    async fn mark_dlq_failure_retries_without_losing_batch_and_without_reinsert() {
        let outbox = Arc::new(FlakyOutbox {
            inner: Arc::new(InMemoryOutbox::new(1 << 20)),
            fail_delivered: AtomicU64::new(0),
            fail_dlq: AtomicU64::new(2),
            storage_full_dlq: false,
        });
        let id = BatchId::new();
        outbox
            .append(NewOutboxEntry {
                metadata: meta(id),
                payload: sample_arrow_ipc(),
                durability: Durability::Relaxed,
                table_quota: rouse_store::TableQuota::default(),
                #[cfg(feature = "otel")]
                trace_context: None,
                columns: Vec::new(),
                body_kind: rouse_store::BodyKind::default(),
            })
            .await
            .unwrap();
        let cancel = CancellationToken::new();
        let egress = Arc::new(MockEgress {
            permanent: std::sync::atomic::AtomicBool::new(true),
            ..Default::default()
        });
        let loop_ = DeliveryLoop::new(
            outbox.clone(),
            egress.clone(),
            DeliveryConfig {
                initial_backoff: Duration::from_millis(1),
                idle_poll_interval: Duration::from_millis(5),
                ..Default::default()
            },
            cancel.clone(),
        )
        .unwrap()
        .with_coalesce(no_coalesce());
        let stats = loop_.stats();
        let handle = tokio::spawn(loop_.run());
        for _ in 0..200 {
            if stats.dlq() == 1 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        cancel.cancel();
        handle.await.unwrap();
        assert_eq!(stats.outbox_errors(), 2);
        assert_eq!(stats.dlq(), 1);
        assert_eq!(stats.delivered(), 0);
        assert_eq!(
            egress.attempts.load(Ordering::Relaxed),
            1,
            "ошибка персистентности DLQ ретраит только mark_dlq, INSERT в CH отправлен ровно 1 раз"
        );
        assert_eq!(outbox.checkpoint().await.unwrap().pending_count, 0);
    }

    struct RecordingOutbox {
        inner: InMemoryOutbox,
        reads: Mutex<Vec<(std::time::Instant, u64)>>,
    }

    impl Outbox for RecordingOutbox {
        async fn append(
            &self,
            entry: NewOutboxEntry,
        ) -> Result<rouse_store::OutboxAck, rouse_store::OutboxError> {
            self.inner.append(entry).await
        }

        async fn read(
            &self,
            cursor: rouse_store::OutboxCursor,
            limits: ReadLimits,
        ) -> Result<Vec<OutboxEntry>, rouse_store::OutboxError> {
            self.reads
                .lock()
                .unwrap()
                .push((std::time::Instant::now(), cursor.from_sequence));
            self.inner.read(cursor, limits).await
        }

        async fn mark_delivered(&self, batch_id: BatchId) -> Result<(), rouse_store::OutboxError> {
            self.inner.mark_delivered(batch_id).await
        }

        async fn mark_dlq(
            &self,
            batch_id: BatchId,
            reason: DlqReason,
        ) -> Result<(), rouse_store::OutboxError> {
            self.inner.mark_dlq(batch_id, reason).await
        }

        async fn checkpoint(&self) -> Result<rouse_store::Checkpoint, rouse_store::OutboxError> {
            self.inner.checkpoint().await
        }

        async fn recover(&self) -> Result<rouse_store::RecoveryState, rouse_store::OutboxError> {
            self.inner.recover().await
        }
    }

    /// Egress, который `fail_times` раз возвращает временные ошибки/backpressure для
    /// `fail_batch` (или для всех батчей, если `None`), затем отвечает успехом.
    struct RecoveringEgress {
        fail_batch: Option<BatchId>,
        fail_times: AtomicU64,
        backpressure: bool,
        calls: Mutex<Vec<(std::time::Instant, BatchId, u32)>>,
    }

    impl Egress for RecoveringEgress {
        async fn send(&self, batch: EgressBatch) -> Result<rouse_core::DeliveryAck, EgressError> {
            let batch_id = batch.metadata.batch_id;
            let should_fail = self.fail_batch.is_none_or(|id| id == batch_id)
                && self.fail_times.load(Ordering::Relaxed) > 0;
            if should_fail {
                self.fail_times.fetch_sub(1, Ordering::Relaxed);
                self.calls.lock().unwrap().push((
                    std::time::Instant::now(),
                    batch_id,
                    batch.attempt,
                ));
                return Err(if self.backpressure {
                    EgressError::Backpressure {
                        retry_after: Duration::ZERO,
                        reason: "soak backpressure".into(),
                    }
                } else {
                    EgressError::Transient("soak outage".into())
                });
            }
            self.calls
                .lock()
                .unwrap()
                .push((std::time::Instant::now(), batch_id, batch.attempt));
            Ok(rouse_core::DeliveryAck::delivered(batch_id, 1))
        }
    }

    /// Регрессия SOAK-1: батч, исчерпавший `max_attempts` на временной ошибке, не осиротевал
    /// бы после отката курсора без отдельной паузы — проверяем перечитывание и отсутствие busy-loop.
    #[tokio::test]
    async fn exhausted_attempts_roll_back_cursor_and_redeliver_after_pause() {
        for backpressure in [false, true] {
            let outbox = Arc::new(RecordingOutbox {
                inner: InMemoryOutbox::new(1 << 20),
                reads: Mutex::new(Vec::new()),
            });
            let mut ids = Vec::new();
            for _ in 0..3 {
                let id = BatchId::new();
                ids.push(id);
                outbox
                    .append(NewOutboxEntry {
                        metadata: meta(id),
                        payload: sample_arrow_ipc(),
                        durability: Durability::Relaxed,
                        table_quota: rouse_store::TableQuota::default(),
                        #[cfg(feature = "otel")]
                        trace_context: None,
                        columns: Vec::new(),
                        body_kind: rouse_store::BodyKind::default(),
                    })
                    .await
                    .unwrap();
            }
            // Все 3 попытки первого батча падают, остальные батчи доставляются сразу.
            let egress = Arc::new(RecoveringEgress {
                fail_batch: Some(ids[0]),
                fail_times: AtomicU64::new(3),
                backpressure,
                calls: Mutex::new(Vec::new()),
            });
            let cancel = CancellationToken::new();
            let loop_ = DeliveryLoop::new(
                outbox.clone(),
                egress.clone(),
                DeliveryConfig {
                    max_concurrency: 2,
                    max_attempts: 3,
                    initial_backoff: Duration::from_millis(80),
                    max_backoff: Duration::from_millis(200),
                    idle_poll_interval: Duration::from_millis(5),
                    ..Default::default()
                },
                cancel.clone(),
            )
            .unwrap()
            .with_coalesce(no_coalesce());
            let stats = loop_.stats();
            let handle = tokio::spawn(loop_.run());
            for _ in 0..400 {
                if stats.delivered() == 3 {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            cancel.cancel();
            handle.await.unwrap();

            assert_eq!(stats.delivered(), 3, "backpressure={backpressure}");
            assert_eq!(stats.dlq(), 0);
            assert_eq!(
                stats.retries(),
                2,
                "перечитывание Outbox не должно накручивать retries_total без новых попыток"
            );
            assert_eq!(outbox.checkpoint().await.unwrap().pending_count, 0);

            let calls = egress.calls.lock().unwrap();
            let failed_batch_calls: Vec<_> =
                calls.iter().filter(|(_, id, _)| *id == ids[0]).collect();
            assert_eq!(
                failed_batch_calls.len(),
                4,
                "3 неудачные попытки + 1 успешная после повторного чтения из Outbox"
            );
            assert_eq!(
                failed_batch_calls[0].2, 0,
                "счётчик attempt начинается заново"
            );
            assert_eq!(failed_batch_calls[3].2, 0);
            let reread_gap = failed_batch_calls[3]
                .0
                .duration_since(failed_batch_calls[2].0);
            assert!(
                reread_gap >= Duration::from_millis(30),
                "между исчерпанием попыток и повторным чтением обязана быть пауза: {reread_gap:?}"
            );
            // Остальные батчи доставлены ровно один раз, несмотря на откат курсора к seq=1.
            for id in &ids[1..] {
                assert_eq!(
                    calls.iter().filter(|(_, call_id, _)| call_id == id).count(),
                    1
                );
            }
            let reads = outbox.reads.lock().unwrap();
            assert!(
                reads.iter().any(|(_, from_seq)| *from_seq == 1),
                "курсор должен откатиться к sequence=1 исчерпавшего попытки батча"
            );
        }
    }

    /// Отмена во время паузы перед повторным чтением после исчерпания попыток завершает цикл
    /// немедленно, а батч остаётся неподтверждённым в Outbox.
    #[tokio::test]
    async fn cancel_during_pending_reread_backoff_exits_promptly() {
        let outbox = Arc::new(RecordingOutbox {
            inner: InMemoryOutbox::new(1 << 20),
            reads: Mutex::new(Vec::new()),
        });
        let id = BatchId::new();
        outbox
            .append(NewOutboxEntry {
                metadata: meta(id),
                payload: sample_arrow_ipc(),
                durability: Durability::Relaxed,
                table_quota: rouse_store::TableQuota::default(),
                #[cfg(feature = "otel")]
                trace_context: None,
                columns: Vec::new(),
                body_kind: rouse_store::BodyKind::default(),
            })
            .await
            .unwrap();
        let egress = Arc::new(RecoveringEgress {
            fail_batch: None,
            fail_times: AtomicU64::new(u64::MAX),
            backpressure: true,
            calls: Mutex::new(Vec::new()),
        });
        let cancel = CancellationToken::new();
        let loop_ = DeliveryLoop::new(
            outbox.clone(),
            egress.clone(),
            DeliveryConfig {
                max_concurrency: 1,
                max_attempts: 1,
                initial_backoff: Duration::from_secs(30),
                max_backoff: Duration::from_secs(30),
                idle_poll_interval: Duration::from_millis(5),
                ..Default::default()
            },
            cancel.clone(),
        )
        .unwrap()
        .with_coalesce(no_coalesce());
        let stats = loop_.stats();
        let handle = tokio::spawn(loop_.run());
        for _ in 0..100 {
            if !egress.calls.lock().unwrap().is_empty() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        assert_eq!(egress.calls.lock().unwrap().len(), 1);
        // Даём циклу войти в 30-секундную паузу перед повторным чтением.
        tokio::time::sleep(Duration::from_millis(20)).await;
        let started = std::time::Instant::now();
        cancel.cancel();
        tokio::time::timeout(Duration::from_millis(500), handle)
            .await
            .expect("cancel обязан прервать паузу перед повторным чтением Outbox")
            .unwrap();
        assert!(
            started.elapsed() < Duration::from_millis(500),
            "выход по cancel занял слишком много времени: {:?}",
            started.elapsed()
        );
        assert_eq!(stats.delivered(), 0);
        assert_eq!(stats.retries(), 0);
        assert_eq!(egress.calls.lock().unwrap().len(), 1);
        assert_eq!(outbox.checkpoint().await.unwrap().pending_count, 1);
    }

    /// Egress для `start_paused = true`: фиксирует `tokio::time::Instant` и отвечает backpressure.
    struct PausedClockEgress {
        fail_batch: Mutex<Option<BatchId>>,
        remaining_failures: AtomicU64,
        retry_after: Duration,
        calls: Mutex<Vec<(tokio::time::Instant, BatchId)>>,
    }

    impl Egress for PausedClockEgress {
        async fn send(&self, batch: EgressBatch) -> Result<rouse_core::DeliveryAck, EgressError> {
            let id = batch.metadata.batch_id;
            self.calls
                .lock()
                .unwrap()
                .push((tokio::time::Instant::now(), id));
            let should_fail = *self.fail_batch.lock().unwrap() == Some(id)
                && self.remaining_failures.load(Ordering::Relaxed) > 0;
            if should_fail {
                self.remaining_failures.fetch_sub(1, Ordering::Relaxed);
                return Err(EgressError::Backpressure {
                    retry_after: self.retry_after,
                    reason: "paused backpressure".into(),
                });
            }
            Ok(rouse_core::DeliveryAck::delivered(id, 1))
        }
    }

    async fn append_test_entry(outbox: &InMemoryOutbox, id: BatchId) {
        outbox
            .append(NewOutboxEntry {
                metadata: meta(id),
                payload: sample_arrow_ipc(),
                durability: Durability::Relaxed,
                table_quota: rouse_store::TableQuota::default(),
                #[cfg(feature = "otel")]
                trace_context: None,
                columns: Vec::new(),
                body_kind: rouse_store::BodyKind::default(),
            })
            .await
            .unwrap();
    }

    /// При смешанной нагрузке успех другого батча не сбрасывает рост backoff зависшего батча,
    /// а после восстановления зависшего батча серия циклов начинается заново с начальной паузы.
    #[tokio::test(start_paused = true)]
    async fn pending_reread_backoff_grows_despite_unrelated_success() {
        let outbox = Arc::new(InMemoryOutbox::new(1 << 20));
        let failing = BatchId::new();
        let healthy = BatchId::new();
        append_test_entry(&outbox, failing).await;
        append_test_entry(&outbox, healthy).await;

        let egress = Arc::new(PausedClockEgress {
            fail_batch: Mutex::new(Some(failing)),
            remaining_failures: AtomicU64::new(6),
            retry_after: Duration::ZERO,
            calls: Mutex::new(Vec::new()),
        });
        let cancel = CancellationToken::new();
        let loop_ = DeliveryLoop::new(
            outbox.clone(),
            egress.clone(),
            DeliveryConfig {
                max_concurrency: 2,
                max_attempts: 1,
                initial_backoff: Duration::from_millis(100),
                max_backoff: Duration::from_millis(800),
                idle_poll_interval: Duration::from_millis(5),
                ..Default::default()
            },
            cancel.clone(),
        )
        .unwrap()
        .with_coalesce(no_coalesce());
        let stats = loop_.stats();
        let handle = tokio::spawn(loop_.run());
        tokio::time::sleep(Duration::from_secs(10)).await;
        assert_eq!(stats.delivered(), 2, "оба батча должны быть доставлены");

        // После восстановления `failing` новый сбой `next` снова стартует с малой паузы.
        let next = BatchId::new();
        *egress.fail_batch.lock().unwrap() = Some(next);
        egress.remaining_failures.store(2, Ordering::Relaxed);
        append_test_entry(&outbox, next).await;
        tokio::time::sleep(Duration::from_secs(1)).await;
        cancel.cancel();
        handle.await.unwrap();
        assert_eq!(stats.delivered(), 3);
        assert_eq!(outbox.checkpoint().await.unwrap().pending_count, 0);

        let calls = egress.calls.lock().unwrap();
        let times_of = |target: BatchId| -> Vec<tokio::time::Instant> {
            calls
                .iter()
                .filter_map(|(at, id)| (*id == target).then_some(*at))
                .collect()
        };
        let failing_times = times_of(failing);
        assert_eq!(failing_times.len(), 7);
        // Раунд 3 -> 4: базовая пауза 800 мс (400..1199 мс); при сбросе от `healthy` было бы 50..149 мс.
        let late_gap = failing_times[4].duration_since(failing_times[3]);
        assert!(
            late_gap >= Duration::from_millis(400),
            "backoff зависшего батча не должен сбрасываться успехами другого батча: {late_gap:?}"
        );
        assert!(
            times_of(healthy).len() == 1,
            "успешный батч не перечитывался повторно"
        );

        let next_times = times_of(next);
        assert_eq!(next_times.len(), 3);
        let first_reset_gap = next_times[1].duration_since(next_times[0]);
        assert!(
            first_reset_gap < Duration::from_millis(200),
            "после разрешения всех зависших батчей backoff начинается заново: {first_reset_gap:?}"
        );
    }

    /// Пауза перечитывания учитывает `retry_after` последней ошибки backpressure
    /// (`max(backoff, retry_after)`), ограничивая чрезмерно большой `Retry-After` сверху.
    #[tokio::test(start_paused = true)]
    async fn pending_reread_honors_backpressure_retry_after_with_cap() {
        for (retry_after, min_gap, max_gap) in [
            (
                Duration::from_millis(400),
                Duration::from_millis(400),
                Duration::from_secs(1),
            ),
            (
                Duration::from_secs(60),
                MAX_PENDING_REREAD_RETRY_AFTER,
                MAX_PENDING_REREAD_RETRY_AFTER + Duration::from_secs(1),
            ),
        ] {
            let outbox = Arc::new(InMemoryOutbox::new(1 << 20));
            let id = BatchId::new();
            append_test_entry(&outbox, id).await;
            let egress = Arc::new(PausedClockEgress {
                fail_batch: Mutex::new(Some(id)),
                remaining_failures: AtomicU64::new(1),
                retry_after,
                calls: Mutex::new(Vec::new()),
            });
            let cancel = CancellationToken::new();
            let loop_ = DeliveryLoop::new(
                outbox.clone(),
                egress.clone(),
                DeliveryConfig {
                    max_concurrency: 1,
                    max_attempts: 1,
                    initial_backoff: Duration::from_millis(10),
                    max_backoff: Duration::from_millis(50),
                    idle_poll_interval: Duration::from_millis(5),
                    ..Default::default()
                },
                cancel.clone(),
            )
            .unwrap()
            .with_coalesce(no_coalesce());
            let stats = loop_.stats();
            let handle = tokio::spawn(loop_.run());
            tokio::time::sleep(Duration::from_secs(32)).await;
            cancel.cancel();
            handle.await.unwrap();

            assert_eq!(stats.delivered(), 1);
            let calls = egress.calls.lock().unwrap();
            assert_eq!(calls.len(), 2);
            let gap = calls[1].0.duration_since(calls[0].0);
            assert!(
                gap >= min_gap && gap <= max_gap,
                "retry_after={retry_after:?}: ожидалась пауза в [{min_gap:?}, {max_gap:?}], получено {gap:?}"
            );
        }
    }
    #[tokio::test]
    async fn memory_dlq_partial_persist_failure_keeps_unwritten_in_ram_without_duplicates() {
        let dir = tempfile::tempdir().unwrap();
        let mut wal_cfg = rouse_store::WalConfig::new(dir.path(), 16 << 20);
        wal_cfg.max_segment_bytes = 4 << 20;
        wal_cfg.max_frame_bytes = 2_000;
        let wal = WalOutbox::open(wal_cfg).await.unwrap();
        let mem = InMemoryOutbox::new(1 << 20);

        // Три RAM-DLQ элемента: 1-й и 3-й маленькие, 2-й — больше max_frame_bytes WAL.
        let e1 = OutboxEntry {
            metadata: meta(BatchId::new()),
            payload: Bytes::from(vec![b'a'; 8]),
            sequence: 1,
            #[cfg(feature = "otel")]
            trace_context: None,
            columns: Vec::new(),
            body_kind: rouse_store::BodyKind::default(),
        };
        let mut m1 = e1.metadata.clone();
        m1.format = PayloadFormat::RawBytes;
        let mut m2 = m1.clone();
        m2.batch_id = BatchId::new();
        let mut m3 = m1.clone();
        m3.batch_id = BatchId::new();
        let ids = [m1.batch_id, m2.batch_id, m3.batch_id];
        for (m, payload) in [(m1, 8usize), (m2, 64 * 1024), (m3, 8)] {
            mem.append_dlq(
                NewOutboxEntry {
                    metadata: m,
                    payload: Bytes::from(vec![b'x'; payload]),
                    durability: Durability::GroupSync,
                    table_quota: TableQuota::default(),
                    #[cfg(feature = "otel")]
                    trace_context: None,
                    columns: Vec::new(),
                    body_kind: rouse_store::BodyKind::default(),
                },
                DlqReason::clickhouse_permanent(Some(400), None, "bad".into()),
            )
            .await
            .unwrap();
        }
        assert_eq!(mem.dlq_entries().unwrap().len(), 3);

        // Сбой на 2-м элементе из 3: 1-й записан на диск и убран из RAM, 2-й и 3-й остались в RAM.
        let persisted = persist_memory_dlq_once(&mem, &wal, 16, None).await;
        assert_eq!(persisted, 1);
        let disk_dlq = wal.dlq_entries().await.unwrap();
        assert_eq!(disk_dlq.len(), 1);
        assert_eq!(disk_dlq[0].entry.metadata.batch_id, ids[0]);
        let still_ram = mem.dlq_entries().unwrap();
        assert_eq!(still_ram.len(), 2);
        assert_eq!(still_ram[0].entry.metadata.batch_id, ids[1]);
        assert_eq!(still_ram[1].entry.metadata.batch_id, ids[2]);
        assert_eq!(
            still_ram[0].entry.payload.len(),
            64 * 1024,
            "payload 2-го не потерян"
        );
        // Повторный проход не дублирует 1-й на диске и не создаёт дублей в by_batch_id/квотах.
        let again = persist_memory_dlq_once(&mem, &wal, 16, None).await;
        assert_eq!(again, 0);
        assert_eq!(wal.dlq_entries().await.unwrap().len(), 1);
        assert_eq!(mem.dlq_entries().unwrap().len(), 2);
        for id in &ids {
            assert!(
                !mem.is_pending_batch(*id),
                "DLQ-записи не дублируются в активном by_batch_id/Pending"
            );
        }
        let cp = mem.checkpoint().await.unwrap();
        assert_eq!(cp.pending_count, 0);
        assert_eq!(cp.pending_bytes, 0);

        // Отмена до записи не удаляет ничего из RAM-DLQ.
        let cancel = CancellationToken::new();
        cancel.cancel();
        let n = persist_memory_dlq_once(&mem, &wal, 16, Some(&cancel)).await;
        assert_eq!(n, 0);
        assert_eq!(mem.dlq_entries().unwrap().len(), 2);
        assert_eq!(wal.dlq_entries().await.unwrap().len(), 1);
        wal.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn push_only_memory_permanent_dlq_lands_on_disk_wal_without_kafka_and_one_insert() {
        let dir = tempfile::tempdir().unwrap();
        let wal = WalOutbox::open(rouse_store::WalConfig::new(dir.path(), 128 << 20))
            .await
            .unwrap();
        // RAM-DLQ ёмкостью 1: второй mark_dlq гарантированно получает StorageFull, пока drainer
        // не перенесёт первую запись на диск. Kafka-движков и их тиков в тесте НЕТ (push-only).
        let mem = Arc::new(InMemoryOutbox::with_limits(16 << 20, 100, 1));
        let outbox_for_loop = Arc::new(FlakyOutbox {
            inner: mem.clone(),
            fail_delivered: AtomicU64::new(0),
            fail_dlq: AtomicU64::new(3),
            storage_full_dlq: true,
        });
        for _ in 0..2 {
            outbox_for_loop
                .append(NewOutboxEntry {
                    metadata: meta(BatchId::new()),
                    payload: sample_arrow_ipc(),
                    durability: Durability::Relaxed,
                    table_quota: TableQuota::default(),
                    #[cfg(feature = "otel")]
                    trace_context: None,
                    columns: Vec::new(),
                    body_kind: rouse_store::BodyKind::default(),
                })
                .await
                .unwrap();
        }
        let cancel = CancellationToken::new();
        let drainer = tokio::spawn(run_memory_dlq_drainer(
            mem.clone(),
            wal.clone(),
            cancel.clone(),
        ));
        let egress = Arc::new(MockEgress {
            permanent: std::sync::atomic::AtomicBool::new(true),
            ..Default::default()
        });
        let loop_ = DeliveryLoop::new(
            outbox_for_loop.clone(),
            egress.clone(),
            DeliveryConfig {
                initial_backoff: Duration::from_millis(2),
                idle_poll_interval: Duration::from_millis(2),
                ..Default::default()
            },
            cancel.clone(),
        )
        .unwrap()
        .with_coalesce(no_coalesce());
        let stats = loop_.stats();
        let handle = tokio::spawn(loop_.run());

        tokio::time::timeout(Duration::from_secs(5), async {
            while stats.dlq() < 2 || wal.dlq_entries().await.unwrap().len() < 2 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("оба Permanent кадра обязаны попасть в дисковый WAL DLQ через процессный drainer");

        cancel.cancel();
        handle.await.unwrap();
        drainer.await.unwrap();
        assert_eq!(
            egress.attempts.load(Ordering::Relaxed),
            2,
            "INSERT в ClickHouse отправляется ровно один раз на кадр, повторные INSERT отсутствуют"
        );
        assert_eq!(stats.dlq(), 2);
        assert_eq!(stats.delivered(), 0);
        let disk_dlq = wal.dlq_entries().await.unwrap();
        assert_eq!(disk_dlq.len(), 2);
        assert!(
            mem.dlq_entries().unwrap().is_empty(),
            "RAM-DLQ перенесён на диск"
        );
        assert_eq!(mem.checkpoint().await.unwrap().pending_count, 0);
        wal.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn unit_task_cancelled_and_join_error_roll_back_cursor_for_reread() {
        let cancelled_id = BatchId::new();
        let h1 = tokio::spawn(async {});
        let tid1 = h1.id();
        let _ = h1.await;
        let mut task_units = HashMap::from([(tid1, (vec![cancelled_id], 7u64))]);

        let mut cursor = rouse_store::OutboxCursor { from_sequence: 12 };
        let mut pending_ids = HashSet::from([cancelled_id]);
        let mut active = 1usize;
        let mut reread = PendingReread::default();
        let mut fallback = VecDeque::new();
        on_unit_task_finished(
            &mut cursor,
            &mut pending_ids,
            &mut task_units,
            &mut active,
            &mut reread,
            &mut fallback,
            Some(Ok((
                tid1,
                (vec![cancelled_id], 7, UnitCompletion::Cancelled),
            ))),
        );
        assert_eq!(
            cursor.from_sequence, 7,
            "Cancelled откатывает курсор на sequence задачи"
        );
        assert!(
            pending_ids.is_empty(),
            "id снят из pending для повторного чтения"
        );
        assert!(
            reread.backoff_needed,
            "повторное чтение идёт через backoff без busy-loop"
        );
        assert!(task_units.is_empty());
    }

    #[tokio::test]
    async fn join_error_rolls_back_only_failed_task_ids_and_keeps_task_b() {
        let id_a = BatchId::new();
        let id_b = BatchId::new();

        let h_a = tokio::spawn(async { panic!("crash A") });
        let tid_a = h_a.id();
        let join_err = h_a.await.unwrap_err();
        assert_eq!(join_err.id(), tid_a);

        let h_b = tokio::spawn(async {});
        let tid_b = h_b.id();
        let _ = h_b.await;

        let mut task_units =
            HashMap::from([(tid_a, (vec![id_a], 4u64)), (tid_b, (vec![id_b], 9u64))]);
        let mut pending_ids = HashSet::from([id_a, id_b]);
        let mut cursor = rouse_store::OutboxCursor { from_sequence: 15 };
        let mut active = 2usize;
        let mut reread = PendingReread::default();
        let mut fallback = VecDeque::new();

        on_unit_task_finished(
            &mut cursor,
            &mut pending_ids,
            &mut task_units,
            &mut active,
            &mut reread,
            &mut fallback,
            Some(Err(join_err)),
        );

        assert!(!pending_ids.contains(&id_a));
        assert_eq!(cursor.from_sequence, 4);
        assert!(reread.backoff_needed);
        assert_eq!(active, 1);
        assert!(pending_ids.contains(&id_b), "pending_ids задачи B сохранён");
        assert!(
            task_units.contains_key(&tid_b),
            "мета-инфо задачи B сохранено"
        );
        assert!(!task_units.contains_key(&tid_a));
    }
}
