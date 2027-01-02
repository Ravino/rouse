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
use rouse_codec::native_scan::{NativeRejectReason, scan_native};
use rouse_core::{
    AckStatus, BatchId, BatchMetadata, BundleHash, Compression, DeliveryAck, PayloadFormat,
    StorageBackend,
};
use rouse_store::{
    BodyKind, DlqReason, Durability, InMemoryOutbox, NewOutboxEntry, Outbox, OutboxEntry,
    OutboxError, ReadLimits, TableQuota, WalOutbox,
};
use rouse_telemetry::{OtelSpan, OtelSpanKind, otel_span};
use tokio::task::JoinSet;
use tokio::time::Instant as TokioInstant;
use tokio_util::sync::CancellationToken;

use crate::egress::{
    Egress, EgressBatch, EgressError, EgressTarget, InsertFormat, is_deferred_retry_ch_error,
    is_non_partition_code_252, is_value_parse_failure,
};
use crate::telemetry::{ChErrorClass, Telemetry, ValueDropReason};

mod coalesce;
mod code252;
mod probe;

use self::probe::{DEFAULT_PROBE_INTERVAL, RereadProbe};

use self::coalesce::{
    CoalesceAdd, CoalesceBuffer, EffectiveBatching, FlushedGroup, MergedUnitData, SplitLayout,
    SplitSlice, append_len_prefixed, is_raw_batchable,
};

/// Окна rate-limit логов отброшенных Native пакетов: не чаще 1 строки в секунду на `reason` на процесс.
static NATIVE_DROP_LOG_WINDOW_SEC: [AtomicU64; 4] = [
    AtomicU64::new(0),
    AtomicU64::new(0),
    AtomicU64::new(0),
    AtomicU64::new(0),
];

/// Окна rate-limit логов выброшенных в «/dev/null» мусорных пакетов доставки: 1 строка/с на `reason`.
static VALUE_DROP_LOG_WINDOW_SEC: [AtomicU64; 6] = [
    AtomicU64::new(0),
    AtomicU64::new(0),
    AtomicU64::new(0),
    AtomicU64::new(0),
    AtomicU64::new(0),
    AtomicU64::new(0),
];

struct DroppedNative {
    batch_id: BatchId,
    sequence: u64,
    reason: NativeRejectReason,
    offset: usize,
    payload_len: usize,
    stream: String,
}

fn is_native_wire(entry: &OutboxEntry) -> bool {
    entry.body_kind == BodyKind::Standard && entry.metadata.format == PayloadFormat::Native
}

fn should_log_in_window(slot: &AtomicU64) -> bool {
    let now_sec = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_secs());
    if now_sec == 0 {
        return false;
    }
    let prev = slot.load(Ordering::Relaxed);
    now_sec > prev
        && slot
            .compare_exchange(prev, now_sec, Ordering::Relaxed, Ordering::Relaxed)
            .is_ok()
}

fn should_log_native_drop(reason: NativeRejectReason) -> bool {
    should_log_in_window(&NATIVE_DROP_LOG_WINDOW_SEC[reason.index()])
}

fn should_log_value_drop(reason: ValueDropReason) -> bool {
    should_log_in_window(&VALUE_DROP_LOG_WINDOW_SEC[reason.index()])
}

/// Верхний предел базовой паузы перед повторным чтением Outbox после исчерпания попыток.
/// Ограничивает шторм запросов к недоступному ClickHouse при небольшом `max_attempts`,
/// не задерживая возобновление доставки на десятки секунд после восстановления CH.
const MAX_PENDING_REREAD_BACKOFF: Duration = Duration::from_secs(5);

/// Верхний предел учёта `retry_after` от ClickHouse/Edge в паузе перед повторным чтением Outbox:
/// не даёт некорректному заголовку `Retry-After` надолго остановить цикл доставки.
const MAX_PENDING_REREAD_RETRY_AFTER: Duration = Duration::from_secs(30);

/// Максимальное число неудачных отправок узлов дерева дробления, включая исходную попытку корня.
/// При достижении бюджета новые узлы не отправляются: остаток уходит в одиночный `fallback_queue`.
const MAX_SPLIT_FAILED_NODES: usize = 128;

/// Домен дедуп-токена подкуска из ≥2 исходных кадров (не пересекается с доменами склейки).
const SPLIT_TOKEN_DOMAIN: &[u8] = b"rouse-split-subset-v1\0";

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
    /// Максимум попыток на один узел дерева 252-сплиттера за один цикл (`0` — до успеха или shutdown).
    /// Корневые одиночные и merged батчи при временных ошибках/backpressure не спят в задаче:
    /// сразу переходят в `Pending` и повторяются отложенным перечитыванием Outbox без занятия слота.
    pub max_attempts: u32,
    /// Начальная задержка экспоненциального backoff.
    pub initial_backoff: Duration,
    /// Верхний предел экспоненциального backoff (до добавления джиттера).
    pub max_backoff: Duration,
    /// `true` (дефолт): код 60 `UNKNOWN_TABLE` после маршрутизации выбрасывается в «/dev/null»
    /// без ретрая и DLQ; `false` — отложенный экспоненциальный ретрай через reread.
    pub drop_missing_table: bool,
    /// `true` (дефолт): код 16 `No such column` выбрасывается в «/dev/null» без ретрая и DLQ;
    /// `false` — прежний путь `Permanent` → DLQ (одиночно или через Fallback для merged).
    pub drop_missing_column: bool,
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
            drop_missing_table: true,
            drop_missing_column: true,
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

/// Запись ожидания одного зависшего кадра до его собственного срока повторной попытки (`due`).
#[derive(Debug, Clone, Copy)]
struct StrandedWait {
    sequence: u64,
    due: TokioInstant,
    /// Назначена ли уже конкретная пауза для этой волны ожидания.
    scheduled: bool,
    /// Кадр уже возвращён в работу (прочитан и принят в буфер/очередь/задачу) на эту попытку.
    queued: bool,
    /// Индекс следующего раунда экспоненциального backoff этого кадра.
    next_round: u32,
    /// Раннее пробуждение по `/ping` уже использовано для текущего эпизода зависания.
    /// Сбрасывается только снятием записи из `stranded` (`clear_stranded`), чтобы успешный `/ping`
    /// при падающем `INSERT` не превращал backoff в регулярный шторм ретраев.
    probe_wake_used: bool,
}

/// Состояние отложенного повторного чтения батчей, оставшихся `Pending` в Outbox.
///
/// Не блокирует главный цикл глобальной паузой: каждый зависший кадр хранит свой `due`
/// (`max(экспоненциальный backoff его раунда, retry_after)`), а цикл продолжает реапить чужие
/// задачи, склеивать буфер и читать новые записи Outbox.
#[derive(Debug, Default)]
struct PendingReread {
    /// Зависшие неподтверждённые батчи и `retry_after` их последней ошибки.
    stranded: HashMap<BatchId, Option<Duration>>,
    /// Информационный флаг наличия отложенного повтора (глобального сна по нему больше нет).
    backoff_needed: bool,
    /// Максимальный раунд активных зависших кадров (диагностика; сбрасывается в 0 при пустом stranded).
    round: u32,
    due: HashMap<BatchId, StrandedWait>,
}

impl PendingReread {
    fn add_stranded(&mut self, id: BatchId, sequence: u64, retry_after: Option<Duration>) {
        self.stranded.insert(id, retry_after);
        match self.due.get_mut(&id) {
            Some(w) => {
                w.sequence = sequence;
                w.scheduled = false;
                w.queued = false;
            }
            None => {
                self.due.insert(
                    id,
                    StrandedWait {
                        sequence,
                        due: TokioInstant::now(),
                        scheduled: false,
                        queued: false,
                        next_round: 0,
                        probe_wake_used: false,
                    },
                );
            }
        }
    }

    fn clear_stranded(&mut self, id: BatchId) {
        self.stranded.remove(&id);
        self.due.remove(&id);
    }

    fn clear_if_idle(&mut self) {
        if self.stranded.is_empty() {
            self.round = 0;
        }
    }

    /// Вычисляет задержку раунда `round` для кадра с учётом `retry_after` и капов.
    fn delay_for_round(
        round: u32,
        initial: Duration,
        max: Duration,
        retry_after: Option<Duration>,
    ) -> Duration {
        let base_cap = max.min(MAX_PENDING_REREAD_BACKOFF);
        let exp = backoff_with_jitter(round, initial, base_cap).min(base_cap);
        let ra = retry_after.map(|r| r.min(MAX_PENDING_REREAD_RETRY_AFTER));
        ra.map_or(exp, |r| r.max(exp))
    }

    /// Назначает `due` для новых/перерегистрированных `stranded` кадров (один раз на волну ошибки).
    fn prepare(&mut self, now: TokioInstant, initial: Duration, max: Duration) {
        for (id, ra) in &self.stranded {
            if let Some(w) = self.due.get_mut(id)
                && !w.scheduled
            {
                w.due = now + Self::delay_for_round(w.next_round, initial, max, *ra);
                w.next_round = w.next_round.saturating_add(1);
                w.scheduled = true;
            }
        }
        self.round = self.due.values().map(|w| w.next_round).max().unwrap_or(0);
    }

    /// Перед чтением Outbox откатывает курсор только к уже наступившим `due` и ещё не поставленным в работу.
    fn rewind_due_cursor(&self, cursor: &mut rouse_store::OutboxCursor, now: TokioInstant) {
        let min_seq = self
            .due
            .values()
            .filter(|w| w.scheduled && !w.queued && w.due <= now)
            .map(|w| w.sequence)
            .min();
        if let Some(seq) = min_seq {
            cursor.from_sequence = cursor.from_sequence.min(seq);
        }
    }

    /// Фильтр на чтении: `true` означает пропустить кадр (он ещё ждёт своего `due` либо уже в работе).
    fn skip_not_due(&mut self, batch_id: &BatchId, now: TokioInstant) -> bool {
        match self.due.get_mut(batch_id) {
            Some(w) => {
                if w.queued || now < w.due {
                    true
                } else {
                    w.queued = true;
                    false
                }
            }
            None => false,
        }
    }

    /// Ближайший дедлайн пробуждения при пустом чтении: `min(ближайший due, ограниченный poll)`.
    /// Без ожидающих непоставленных кадров — обычный `idle_poll`, без горячего busy-spin.
    fn next_wake_at(&self, now: TokioInstant, idle_poll: Duration) -> TokioInstant {
        let nearest_due = self
            .due
            .values()
            .filter(|w| w.scheduled && !w.queued)
            .map(|w| w.due)
            .min();
        match nearest_due {
            Some(due) => {
                let poll_cap = idle_poll
                    .max(Duration::from_millis(25))
                    .min(Duration::from_millis(200));
                due.min(now + poll_cap)
            }
            None => now + idle_poll,
        }
    }

    /// Есть ли кадры с будущим `due`, которым ещё разрешено одно раннее пробуждение по `/ping`.
    fn has_probe_candidates(&self, now: TokioInstant) -> bool {
        self.due
            .values()
            .any(|w| w.scheduled && !w.queued && !w.probe_wake_used && w.due > now)
    }

    /// Переносит `due` кандидатов на ближайшее время с малым разбросом, помечая их `probe_wake_used`.
    /// Уже взятие в работу (`queued`), уже наступившие `due` и уже будившиеся ранее кадры не трогает.
    fn apply_probe_wake(&mut self, now: TokioInstant) -> usize {
        let mut woken = 0usize;
        for w in self.due.values_mut() {
            if w.scheduled && !w.queued && !w.probe_wake_used && w.due > now {
                w.due = now + probe_wake_jitter();
                w.probe_wake_used = true;
                woken += 1;
            }
        }
        woken
    }
}

/// Небольшой разброс (0..250 мс) при раннем пробуждении группы кадров по `/ping`.
fn probe_wake_jitter() -> Duration {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0u32, |d| d.subsec_nanos());
    Duration::from_millis(u64::from(nanos % 250))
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
                reread.clear_stranded(batch_id);
                cursor.from_sequence = cursor.from_sequence.min(sequence);
            }
            EntryCompletion::Pending { retry_after } => {
                // Батч остался неподтверждённым в Outbox: отложим его повтор до собственного due.
                cursor.from_sequence = cursor.from_sequence.min(sequence);
                reread.add_stranded(batch_id, sequence, retry_after);
                reread.backoff_needed = true;
            }
            EntryCompletion::Delivered | EntryCompletion::Dlq => {
                // Успехи других маршрутов не сбрасывают backoff, пока есть зависшие записи.
                reread.clear_stranded(batch_id);
            }
            EntryCompletion::Cancelled => {
                reread.clear_stranded(batch_id);
                cursor.from_sequence = cursor.from_sequence.min(sequence);
            }
        }
        reread.clear_if_idle();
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
    probe_interval: Duration,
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
            probe_interval: DEFAULT_PROBE_INTERVAL,
        })
    }

    /// Подключает общий Prometheus-реестр метрик к циклу доставки.
    pub fn with_telemetry(mut self, telemetry: Telemetry) -> Self {
        self.telemetry = Some(telemetry);
        self
    }

    /// Задаёт параметры post-WAL склейки батчей для цикла доставки.
    pub fn with_coalesce(mut self, config: crate::config::BatchingConfig) -> Self {
        // Пробрасываем флаги политики из секции [batching] конфига в DeliveryConfig обоих режимов.
        self.config.drop_missing_table = config.drop_missing_table;
        self.config.drop_missing_column = config.drop_missing_column;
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
        let mut probe = RereadProbe::new(self.probe_interval);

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

            // Пробник опрашивается до busy-ветки `active >= max_concurrency`, чтобы зависшие INSERT
            // не блокировали обработку уже готового ответа `/ping`. `prepare`/`poll` идемпотентны.
            reread.prepare(
                TokioInstant::now(),
                self.config.initial_backoff,
                self.config.max_backoff,
            );
            if probe.poll(&*self.egress, &mut reread, TokioInstant::now()) > 0 {
                tracing::debug!(
                    "ClickHouse отвечает на /ping: досрочное пробуждение отложенных ретраев"
                );
            }

            if active >= self.config.max_concurrency {
                let probe_wake_at = probe.wake_at(TokioInstant::now());
                tokio::select! {
                    _ = self.cancel.cancelled() => break,
                    _ = sleep_until_opt(route_check_at) => {},
                    _ = sleep_until_opt(probe_wake_at) => {},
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

            reread.rewind_due_cursor(&mut cursor, TokioInstant::now());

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
                let reread_wake =
                    reread.next_wake_at(TokioInstant::now(), self.config.idle_poll_interval);
                if active == 0 {
                    tokio::select! {
                        _ = self.cancel.cancelled() => break,
                        _ = sleep_until_opt(route_check_at) => {},
                        _ = tokio::time::sleep_until(reread_wake) => {}
                    }
                } else {
                    tokio::select! {
                        _ = self.cancel.cancelled() => break,
                        _ = sleep_until_opt(route_check_at) => {},
                        _ = tokio::time::sleep_until(reread_wake) => {},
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
            let mut dropped: Vec<DroppedNative> = Vec::new();
            for entry in entries {
                let batch_id = entry.metadata.batch_id;
                let sequence = entry.sequence;
                cursor.from_sequence = sequence.saturating_add(1);
                if is_native_wire(&entry) {
                    match scan_native(&entry.payload) {
                        Ok(_) => {
                            if let Some(t) = &self.telemetry {
                                t.inc_delivery_native_accepted();
                            }
                        }
                        Err(scan_err) => {
                            dropped.push(DroppedNative {
                                batch_id,
                                sequence,
                                reason: scan_err.reason,
                                offset: scan_err.offset,
                                payload_len: entry.payload.len(),
                                stream: entry.metadata.stream.clone(),
                            });
                            continue;
                        }
                    }
                }
                if reread.skip_not_due(&batch_id, TokioInstant::now()) {
                    // Кадр ждёт своего due (пауза не занимает слот и не мешает остальным записям).
                    continue;
                }
                if !pending_ids.insert(batch_id) {
                    // Уже обрабатывается in-flight задачей: безопасно пропускаем до её завершения.
                    continue;
                }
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
            if let Some(min_seq) = self.ack_dropped_native(&dropped).await {
                cursor.from_sequence = cursor.from_sequence.min(min_seq);
            }
            if spawned == 0 && active > 0 {
                let reread_wake =
                    reread.next_wake_at(TokioInstant::now(), self.config.idle_poll_interval);
                tokio::select! {
                    _ = self.cancel.cancelled() => break,
                    _ = sleep_until_opt(route_check_at) => {},
                    _ = tokio::time::sleep_until(reread_wake) => {},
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
        let mut probe = RereadProbe::new(self.probe_interval);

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

            // Как и в `run_direct`, пробник живёт и на busy-ветках занятых слотов/бэклога очереди.
            reread.prepare(
                TokioInstant::now(),
                self.config.initial_backoff,
                self.config.max_backoff,
            );
            if probe.poll(&*self.egress, &mut reread, TokioInstant::now()) > 0 {
                tracing::debug!(
                    "ClickHouse отвечает на /ping: досрочное пробуждение отложенных ретраев"
                );
            }

            let queue_backlog = ready_groups.len() > max_open || fallback_queue.len() > max_open;
            if active >= self.config.max_concurrency || queue_backlog {
                let probe_wake_at = probe.wake_at(TokioInstant::now());
                tokio::select! {
                    _ = self.cancel.cancelled() => break,
                    _ = sleep_until_opt(probe_wake_at) => {},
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

            reread.rewind_due_cursor(&mut cursor, TokioInstant::now());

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
                let reread_wake =
                    reread.next_wake_at(TokioInstant::now(), self.config.idle_poll_interval);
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
                    _ = tokio::time::sleep_until(reread_wake) => {}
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

            let mut dropped_native: Vec<DroppedNative> = Vec::new();
            for entry in entries {
                cursor.from_sequence = entry.sequence.saturating_add(1);
                if pending_ids.contains(&entry.metadata.batch_id) {
                    // Уже в open_groups/ready_groups/fallback_queue или in-flight задаче.
                    continue;
                }
                if is_native_wire(&entry) {
                    match scan_native(&entry.payload) {
                        Ok(_) => {
                            if let Some(t) = &self.telemetry {
                                t.inc_delivery_native_accepted();
                            }
                        }
                        Err(scan_err) => {
                            dropped_native.push(DroppedNative {
                                batch_id: entry.metadata.batch_id,
                                sequence: entry.sequence,
                                reason: scan_err.reason,
                                offset: scan_err.offset,
                                payload_len: entry.payload.len(),
                                stream: entry.metadata.stream.clone(),
                            });
                            continue;
                        }
                    }
                }
                if reread.skip_not_due(&entry.metadata.batch_id, TokioInstant::now()) {
                    // Зависший кадр ещё не достиг своего due — не ставим его ни в буфер, ни в задачу.
                    continue;
                }
                pending_ids.insert(entry.metadata.batch_id);

                // Для legacy-записей без pinned_route фиксируем фактический пул/бакет в ключе,
                // чтобы кадры разных hash-бакетов не попали в одну merged группу.
                let mut route_hint = None;
                if (entry.metadata.format == PayloadFormat::ArrowIpc
                    || is_raw_batchable(&entry)
                    || is_native_wire(&entry))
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
            if let Some(min_seq) = self.ack_dropped_native(&dropped_native).await {
                cursor.from_sequence = cursor.from_sequence.min(min_seq);
                reread.backoff_needed = true;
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

    /// Терминально снимает отброшенные фильтром Native кадры из Outbox через `mark_delivered_many`
    /// (тот же путь, что у доставленных: снимает запись из `memory`, продвигает WAL checkpoint,
    /// идемпотентно помечает Delivered в WAL и через `completion_listener` снимает Kafka offsets).
    ///
    /// Возвращает `None`, если все кадры сняты (и метрики `dropped` увеличены ровно на 1 на кадр).
    /// При отмене/останове/невозможности записи в Outbox возвращает `Some(min_sequence)` ещё не
    /// подтверждённых кадров для отката курсора — они остаются `Pending` и будут перечитаны позже.
    async fn ack_dropped_native(&self, dropped: &[DroppedNative]) -> Option<u64> {
        if dropped.is_empty() {
            return None;
        }
        let mut min_seq = dropped.iter().map(|d| d.sequence).min().unwrap_or(0);
        let ids: Vec<BatchId> = dropped.iter().map(|d| d.batch_id).collect();
        loop {
            match self.outbox.mark_delivered_many(&ids).await {
                Ok(()) => {
                    for d in dropped {
                        if let Some(t) = &self.telemetry {
                            t.inc_delivery_native_dropped(d.reason);
                        }
                        if should_log_native_drop(d.reason) {
                            tracing::warn!(
                                batch_id = %d.batch_id,
                                sequence = d.sequence,
                                stream = %d.stream,
                                reason = d.reason.as_str(),
                                offset = d.offset,
                                payload_bytes = d.payload_len,
                                "native пакет отброшен post-WAL фильтром доставки без отправки в CH/DLQ"
                            );
                        }
                    }
                    return None;
                }
                Err(OutboxError::Stopped) => return Some(min_seq),
                Err(_) => {
                    min_seq = dropped.iter().map(|d| d.sequence).min().unwrap_or(min_seq);
                    if let Some(t) = &self.telemetry {
                        t.inc_delivery_outbox_error();
                    }
                    match wait_after_outbox_error(&self.config, &self.cancel).await {
                        EntryCompletion::OutboxRetry => continue,
                        _ => return Some(min_seq),
                    }
                }
            }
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
        let max_sequence = match &job {
            UnitJob::Single(entry) => entry.sequence,
            UnitJob::Merged(group) => group
                .entries()
                .iter()
                .map(|e| e.sequence)
                .max()
                .unwrap_or(min_sequence),
        };
        let first_batch_id = constituent_ids
            .first()
            .copied()
            .unwrap_or_else(BatchId::new);
        let is_merged_job = matches!(&job, UnitJob::Merged(_));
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
            let mut split_progress: Option<SplitProgress> = None;
            let outcome = std::panic::AssertUnwindSafe(async {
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
                            &mut split_progress,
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
                                &mut split_progress,
                            )
                            .await
                        }
                        Err(_) => UnitCompletion::Fallback(group.entries().to_vec()),
                    },
                }
            })
            .catch_unwind()
            .await;
            match outcome {
                Ok(completion) => {
                    if let Some(progress) = split_progress {
                        (
                            progress.unresolved_ids,
                            progress.resolved_ids,
                            progress.min_unresolved_sequence,
                            completion,
                        )
                    } else {
                        (constituent_ids, Vec::new(), min_sequence, completion)
                    }
                }
                Err(_) => {
                    tracing::error!(
                        batch_id = %first_batch_id,
                        sequence = sequence_for_log,
                        merged = is_merged_job,
                        "паника задачи доставки"
                    );
                    if let Some(t) = &telemetry {
                        t.inc_delivery_decode_error();
                    }
                    if is_merged_job {
                        // Merged задача могла успеть подтвердить листья в WAL как Delivered:
                        // вычитываем фактически Pending кадры группы из Outbox, чтобы в
                        // reread.stranded попали ТОЛЬКО недоставленные кадры (уже Delivered не
                        // должны вечно держать reread.round повышенным). Если Pending не осталось —
                        // обычный Delivered-учёт снимает constituent_ids из pending_ids.
                        match unresolved_after_merged_panic(
                            &*outbox,
                            &constituent_ids,
                            min_sequence,
                            max_sequence,
                        )
                        .await
                        {
                            Some((unresolved, already_resolved, min_unresolved))
                                if unresolved.is_empty() =>
                            {
                                (
                                    Vec::new(),
                                    already_resolved,
                                    min_unresolved,
                                    UnitCompletion::Delivered,
                                )
                            }
                            Some((unresolved, already_resolved, min_unresolved)) => (
                                unresolved,
                                already_resolved,
                                min_unresolved,
                                UnitCompletion::Pending {
                                    retry_after: None,
                                },
                            ),
                            None => (
                                constituent_ids,
                                Vec::new(),
                                min_sequence,
                                UnitCompletion::Pending {
                                    retry_after: None,
                                },
                            ),
                        }
                    } else {
                        (
                            constituent_ids,
                            Vec::new(),
                            min_sequence,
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
                            ),
                        )
                    }
                }
            }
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

/// `(ids, resolved_ids, min_sequence, completion)`:
/// - `ids` — нерешённые кадры задачи для веток `completion`;
/// - `resolved_ids` — кадры, уже закоммиченные в Outbox как `Delivered` (инкрементальные ack листьев).
type UnitTaskResult = (Vec<BatchId>, Vec<BatchId>, u64, UnitCompletion);

/// Частичный прогресс задачи после инкрементального подтверждения листьев сплиттера в Outbox.
struct SplitProgress {
    resolved_ids: Vec<BatchId>,
    unresolved_ids: Vec<BatchId>,
    min_unresolved_sequence: u64,
}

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

/// Сверяет исходные кадры merged группы после паники с фактическим статусом `Pending` в Outbox.
///
/// Возвращает `(unresolved_ids, already_delivered_ids, min_unresolved_sequence)`. Постраничное
/// чтение от `group_min_sequence` защищено тем же `Outbox::read` (пропускающим `Delivered`/`Dlq`),
/// поэтому в `reread.stranded` никогда не попадают уже закрытые в WAL кадры. `None` — ошибка
/// чтения Outbox: вызывающий использует консервативный откат по всем исходным кадрам группы.
async fn unresolved_after_merged_panic<O: Outbox + ?Sized>(
    outbox: &O,
    constituent_ids: &[BatchId],
    group_min_sequence: u64,
    group_max_sequence: u64,
) -> Option<(Vec<BatchId>, Vec<BatchId>, u64)> {
    let target: HashSet<BatchId> = constituent_ids.iter().copied().collect();
    let mut from_sequence = group_min_sequence;
    let mut pending_sequences: HashMap<BatchId, u64> = HashMap::new();
    loop {
        let entries = outbox
            .read(
                rouse_store::OutboxCursor { from_sequence },
                ReadLimits {
                    max_entries: constituent_ids.len().max(1),
                    max_bytes: u64::MAX,
                },
            )
            .await
            .ok()?;
        let Some(last_seq) = entries.last().map(|entry| entry.sequence) else {
            break;
        };
        for entry in entries {
            if target.contains(&entry.metadata.batch_id) {
                pending_sequences.insert(entry.metadata.batch_id, entry.sequence);
            }
        }
        // Кадры группы лежат в [group_min_sequence, group_max_sequence]: как только страница
        // покрыла последний sequence группы (или страница пуста), дальше кадры группы искать негде.
        if last_seq >= group_max_sequence {
            break;
        }
        from_sequence = last_seq.saturating_add(1);
    }

    let unresolved_ids: Vec<BatchId> = constituent_ids
        .iter()
        .copied()
        .filter(|id| pending_sequences.contains_key(id))
        .collect();
    let min_unresolved_sequence = unresolved_ids
        .iter()
        .filter_map(|id| pending_sequences.get(id))
        .min()
        .copied()
        .unwrap_or(u64::MAX);
    let already_delivered_ids: Vec<BatchId> = constituent_ids
        .iter()
        .copied()
        .filter(|id| !pending_sequences.contains_key(id))
        .collect();
    Some((
        unresolved_ids,
        already_delivered_ids,
        min_unresolved_sequence,
    ))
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
    let (ids, resolved_ids, min_sequence, completion) = match res {
        Ok((task_id, (ids, resolved_ids, min_sequence, completion))) => {
            task_units.remove(&task_id);
            (ids, resolved_ids, min_sequence, completion)
        }
        Err(join_err) => {
            // Точечно по id упавшей задачи: снимаем из pending ТОЛЬКО её кадры и откатываем курсор
            // только на её min sequence. Чужие in-flight задачи и их pending_ids остаются нетронутыми.
            if let Some((failed_ids, failed_min_seq)) = task_units.remove(&join_err.id())
                && !failed_ids.is_empty()
            {
                for id in failed_ids {
                    pending_ids.remove(&id);
                    reread.clear_stranded(id);
                }
                cursor.from_sequence = cursor.from_sequence.min(failed_min_seq);
                reread.backoff_needed = true;
            }
            reread.clear_if_idle();
            return false;
        }
    };
    for id in resolved_ids {
        pending_ids.remove(&id);
        reread.clear_stranded(id);
    }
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
            reread.clear_if_idle();
            return false;
        }
        UnitCompletion::OutboxRetry => {
            for id in &ids {
                pending_ids.remove(id);
                reread.clear_stranded(*id);
            }
            cursor.from_sequence = cursor.from_sequence.min(min_sequence);
        }
        UnitCompletion::Pending { retry_after } => {
            for id in &ids {
                pending_ids.remove(id);
            }
            cursor.from_sequence = cursor.from_sequence.min(min_sequence);
            for id in ids {
                reread.add_stranded(id, min_sequence, retry_after);
            }
            reread.backoff_needed = true;
        }
        UnitCompletion::Delivered | UnitCompletion::Dlq => {
            for id in &ids {
                pending_ids.remove(id);
                reread.clear_stranded(*id);
            }
        }
        UnitCompletion::Cancelled => {
            for id in &ids {
                pending_ids.remove(id);
                reread.clear_stranded(*id);
            }
            cursor.from_sequence = cursor.from_sequence.min(min_sequence);
            reread.backoff_needed = true;
        }
    }
    reread.clear_if_idle();
    false
}

struct DeliverUnitBatch<'a> {
    entries: &'a [OutboxEntry],
    pre_encoded: Option<MergedUnitData>,
    is_merged: bool,
}

#[allow(clippy::too_many_arguments)]
async fn deliver_unit<O: Outbox + ?Sized, E: Egress + ?Sized>(
    outbox: &O,
    egress: &E,
    router: Option<&Arc<crate::router::Router>>,
    unit: DeliverUnitBatch<'_>,
    config: &DeliveryConfig,
    cancel: &CancellationToken,
    observers: DeliveryObservers<'_>,
    split_out: &mut Option<SplitProgress>,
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
    if let Some(router) = router {
        let mut missing: Vec<&OutboxEntry> = Vec::new();
        let mut live: Vec<OutboxEntry> = Vec::new();
        for entry in entries {
            if has_live_route(router, &entry.metadata) {
                live.push(entry.clone());
            } else {
                missing.push(entry);
            }
        }
        if !missing.is_empty() {
            let missing_ids: Vec<BatchId> = missing.iter().map(|e| e.metadata.batch_id).collect();
            let first_missing = missing[0];
            let completion = drop_route_missing_entries(
                outbox,
                &missing_ids,
                first_missing.sequence,
                &first_missing.metadata.stream,
                config,
                cancel,
                observers,
            )
            .await;
            if live.is_empty() || completion != EntryCompletion::Delivered {
                return from_entry_completion(completion);
            }
            // Страховка для смешанного юнита: снятые кадры помечаем resolved_ids, чтобы цикл
            // убрал их из pending_ids, а кадры живых потоков ушли в штатный одиночный Fallback.
            *split_out = Some(SplitProgress {
                resolved_ids: missing_ids,
                unresolved_ids: live.iter().map(|e| e.metadata.batch_id).collect(),
                min_unresolved_sequence: live.iter().map(|e| e.sequence).min().unwrap_or(0),
            });
            return UnitCompletion::Fallback(live);
        }
    }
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
    let mut split_layout = None;
    let prepared = match pre_encoded {
        Some(data) => {
            split_layout = data.split_layout;
            Ok(PreparedPayload {
                body: data.payload,
                metadata: data.metadata,
                columns: data.columns,
                insert_format: data.insert_format,
                skip_empty_insert: data.skip_empty_insert,
            })
        }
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
    let stream_name = route
        .as_ref()
        .map_or(metadata.stream.as_str(), |r| r.stream.as_str());
    let (drop_missing_table, drop_missing_column) = effective_drop_flags(
        router,
        stream_name,
        metadata.target,
        config.drop_missing_table,
        config.drop_missing_column,
    );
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
    let attempt = 0u32;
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
    let batch =
        batch.with_values_interpret_expressions(first.body_kind == BodyKind::ValuesTuplesInterpret);
    let batch = if is_merged {
        batch.with_pinned_insert_block()
    } else {
        batch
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
        Ok(ack) => {
            if !matches!(ack.status, AckStatus::Delivered | AckStatus::Cancelled) {
                if let Some(drop_reason) = missing_drop_reason(
                    ack.clickhouse_code,
                    drop_missing_table,
                    drop_missing_column,
                ) {
                    if let Some(t) = telemetry {
                        t.inc_delivery_ch_error(ChErrorClass::Permanent);
                    }
                    delivery.set_error("missing_schema_drop_ack");
                    let seq = entries.first().map_or(0, |e| e.sequence);
                    return from_entry_completion(
                        drop_missing_entries(
                            outbox,
                            &constituent_ids,
                            seq,
                            drop_reason,
                            ack.clickhouse_code,
                            config,
                            cancel,
                            observers,
                        )
                        .await,
                    );
                }
                // Стрим Edge передаёт 242/Max query size с AckStatus::Permanent: не DLQ, а отложенный ретрай.
                if is_deferred_retry_ch_error(ack.clickhouse_code, &ack.message) {
                    if let Some(t) = telemetry {
                        t.inc_delivery_ch_error(ChErrorClass::Transient);
                    }
                    delivery.set_error("deferred_retry_ack");
                    let delay =
                        note_deferred_retry(observers, None, config, &delivery, "transient");
                    return UnitCompletion::Pending { retry_after: delay };
                }
                // Code 252 кроме лимита партиций INSERT-блока (Too many parts и прочий 252):
                // отложенный экспоненциальный ретрай без сплита и без DLQ (как при недоступности CH).
                if is_non_partition_code_252(ack.clickhouse_code, &ack.message) {
                    if let Some(t) = telemetry {
                        t.inc_delivery_ch_error(ChErrorClass::Backpressure);
                    }
                    delivery.set_error("too_many_parts_deferred_retry");
                    let delay =
                        note_deferred_retry(observers, None, config, &delivery, "backpressure");
                    return UnitCompletion::Pending { retry_after: delay };
                }
                if is_value_parse_failure(ack.clickhouse_code, &ack.message) {
                    delivery.set_error("value_parse_ack");
                    return handle_unit_value_parse(
                        outbox,
                        egress,
                        router,
                        route.as_ref(),
                        ValueParseUnit {
                            entries,
                            root_body: &payload,
                            split_layout,
                            base_metadata: &metadata,
                            columns: columns.clone(),
                            insert_format,
                            is_merged,
                            code: ack.clickhouse_code,
                        },
                        config,
                        cancel,
                        observers,
                        &delivery,
                        split_out,
                    )
                    .await;
                }
            }
            match ack.status {
                AckStatus::Delivered => from_entry_completion(
                    complete_unit_ids(outbox, &constituent_ids, config, cancel, observers).await,
                ),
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
                    from_entry_completion(
                        complete_dlq(outbox, first_batch_id, reason, config, cancel, observers)
                            .await,
                    )
                }
                AckStatus::Cancelled => UnitCompletion::Cancelled,
                AckStatus::Retryable => {
                    if let Some(t) = telemetry {
                        t.inc_delivery_ch_error(ChErrorClass::Transient);
                    }
                    let delay =
                        note_deferred_retry(observers, None, config, &delivery, "transient");
                    UnitCompletion::Pending { retry_after: delay }
                }
            }
        }
        Err(EgressError::Permanent {
            http_status,
            code,
            message,
        }) => {
            if let Some(drop_reason) =
                missing_drop_reason(code, drop_missing_table, drop_missing_column)
            {
                if let Some(t) = telemetry {
                    t.inc_delivery_ch_error(ChErrorClass::Permanent);
                }
                delivery.set_error("missing_schema_drop");
                let seq = entries.first().map_or(0, |e| e.sequence);
                return from_entry_completion(
                    drop_missing_entries(
                        outbox,
                        &constituent_ids,
                        seq,
                        drop_reason,
                        code,
                        config,
                        cancel,
                        observers,
                    )
                    .await,
                );
            }
            if is_deferred_retry_ch_error(code, &message) {
                if let Some(t) = telemetry {
                    t.inc_delivery_ch_error(ChErrorClass::Transient);
                }
                delivery.set_error("deferred_retry_permanent");
                let delay = note_deferred_retry(observers, None, config, &delivery, "transient");
                return UnitCompletion::Pending { retry_after: delay };
            }
            if is_non_partition_code_252(code, &message) {
                if let Some(t) = telemetry {
                    t.inc_delivery_ch_error(ChErrorClass::Backpressure);
                }
                delivery.set_error("too_many_parts_deferred_retry");
                let delay = note_deferred_retry(observers, None, config, &delivery, "backpressure");
                return UnitCompletion::Pending { retry_after: delay };
            }
            if is_value_parse_failure(code, &message) {
                delivery.set_error("value_parse");
                return handle_unit_value_parse(
                    outbox,
                    egress,
                    router,
                    route.as_ref(),
                    ValueParseUnit {
                        entries,
                        root_body: &payload,
                        split_layout,
                        base_metadata: &metadata,
                        columns: columns.clone(),
                        insert_format,
                        is_merged,
                        code,
                    },
                    config,
                    cancel,
                    observers,
                    &delivery,
                    split_out,
                )
                .await;
            }
            delivery.set_error("permanent");
            if let Some(t) = telemetry {
                t.inc_delivery_ch_error(ChErrorClass::Permanent);
            }
            if is_merged {
                return UnitCompletion::Fallback(entries.to_vec());
            }
            let reason = DlqReason::clickhouse_permanent(http_status, code, message);
            from_entry_completion(
                complete_dlq(outbox, first_batch_id, reason, config, cancel, observers).await,
            )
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
            from_entry_completion(
                complete_dlq(outbox, first_batch_id, reason, config, cancel, observers).await,
            )
        }
        Err(EgressError::Cancelled) => UnitCompletion::Cancelled,
        Err(err @ EgressError::Backpressure { .. }) if err.is_too_many_partitions_block() => {
            // Code 252 `Too many partitions for single INSERT block`: сервер гарантированно
            // не записал ни одного part'а, а повтор того же состава снова превысит лимит 100.
            delivery.set_error("too_many_partitions_block");
            if is_merged {
                if let Some(t) = telemetry {
                    t.inc_delivery_ch_error(ChErrorClass::Backpressure);
                }
                if entries.len() >= 2
                    && let Some(layout) = split_layout
                {
                    let outcome = run_split_tree(
                        outbox,
                        egress,
                        router,
                        route.as_ref(),
                        SplitTreeInput {
                            entries,
                            root_body: payload,
                            layout,
                            base_metadata: &metadata,
                            columns: columns.clone(),
                            insert_format,
                            max_failed_nodes: MAX_SPLIT_FAILED_NODES,
                        },
                        config,
                        cancel,
                        observers,
                        &delivery,
                    )
                    .await;
                    *split_out = Some(outcome.progress);
                    return outcome.completion;
                }
                return UnitCompletion::Fallback(entries.to_vec());
            }
            // Одиночный кадр: сначала пробуем разрезать тело по строкам внутри самого кадра.
            // Разрез подтверждает исходный batch_id только после полного покрытия и не шлёт его в DLQ по 252.
            if let Some(ec) = code252::run_row_split_252(
                outbox,
                egress,
                code252::RowSplitContext {
                    entry: first,
                    root_body: &payload,
                    base_metadata: &metadata,
                    columns: &columns,
                    insert_format,
                    router,
                    route: route.as_ref(),
                    delivery: &delivery,
                    err_text: &err.to_string(),
                },
                config,
                cancel,
                observers,
            )
            .await
            {
                return from_entry_completion(ec);
            }
            // Тело/формат не поддерживает срез строк (или <2 строк): прежний безопасный DLQ по Code 252.
            if let Some(t) = telemetry {
                t.inc_delivery_ch_error(ChErrorClass::Permanent);
            }
            tracing::warn!(
                batch_id = %first_batch_id,
                "одиночный INSERT отклонён Code 252 Too many partitions: кадр переводится в durable DLQ"
            );
            let reason = DlqReason::clickhouse_permanent(None, Some(252), err.to_string());
            from_entry_completion(
                complete_dlq(outbox, first_batch_id, reason, config, cancel, observers).await,
            )
        }
        Err(err @ (EgressError::Backpressure { .. } | EgressError::Transient(_))) => {
            // Временная ошибка / перегрузка / 60 / 242 / Max query size / таймаут: освобождаем слот
            // немедленно, повтор идёт через reread.stranded с экспоненциальной паузой цикла.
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
            delivery.set_error(err.error_type());
            let delay =
                note_deferred_retry(observers, retry_after, config, &delivery, err.error_type());
            UnitCompletion::Pending { retry_after: delay }
        }
    }
}

/// Расчёт базовой паузы отложенного ретрая (учитывает `retry_after` сервера и стартовый backoff).
/// Фиксирует постановку кадров в отложенный ретрай (метрики/счётчики) и возвращает `retry_after`
/// для `Pending` (слот задачи освобождается сразу, пауза выдерживается перед повторным `Outbox.read`).
fn note_deferred_retry(
    observers: DeliveryObservers<'_>,
    retry_after: Option<Duration>,
    config: &DeliveryConfig,
    delivery: &OtelSpan,
    error_type: &'static str,
) -> Option<Duration> {
    observers.stats.retries.fetch_add(1, Ordering::Relaxed);
    if let Some(t) = observers.telemetry {
        t.inc_delivery_retry();
    }
    let delay =
        PendingReread::delay_for_round(0, config.initial_backoff, config.max_backoff, retry_after);
    #[cfg(feature = "otel")]
    if delivery.is_active() {
        let _guard = delivery.enter();
        tracing::event!(
            name: "retry_scheduled",
            target: "rouse",
            tracing::Level::INFO,
            {
                "rouse.attempt" = 0u64,
                "retry_delay_ms" = u64::try_from(delay.as_millis()).unwrap_or(u64::MAX),
                "error.type" = error_type,
            }
        );
    }
    #[cfg(not(feature = "otel"))]
    let _ = (delivery, error_type, delay);
    retry_after
}

/// Терминально снимает выброшенные кадры из Outbox через `mark_delivered_many` (тот же путь,
/// что `ack_dropped_native` и подтверждение доставленных: WAL checkpoint, `Delivered` идемпотентно,
/// Kafka offsets через completion listener). Повторяет только запись WAL при сбое, без INSERT.
async fn ack_dropped_value_ids<O: Outbox + ?Sized>(
    outbox: &O,
    batch_ids: &[BatchId],
    config: &DeliveryConfig,
    cancel: &CancellationToken,
    observers: DeliveryObservers<'_>,
) -> EntryCompletion {
    loop {
        match outbox.mark_delivered_many(batch_ids).await {
            Ok(()) => return EntryCompletion::Delivered,
            Err(OutboxError::Stopped) => return EntryCompletion::Stopped,
            Err(_) => {
                observers
                    .stats
                    .outbox_errors
                    .fetch_add(1, Ordering::Relaxed);
                if let Some(t) = observers.telemetry {
                    t.inc_delivery_outbox_error();
                }
                match wait_after_outbox_error(config, cancel).await {
                    EntryCompletion::OutboxRetry => continue,
                    other => return other,
                }
            }
        }
    }
}

/// Учёт выброшенного кадра СТРОГО после успешного `mark_delivered_many` (не дублируется при ретраях ack).
fn record_value_drop(
    observers: DeliveryObservers<'_>,
    reason: ValueDropReason,
    batch_id: BatchId,
    sequence: u64,
    count: u64,
    code: Option<u32>,
) {
    if let Some(t) = observers.telemetry {
        t.inc_delivery_dropped_by(reason, count);
    }
    if should_log_value_drop(reason) {
        tracing::warn!(
            batch_id = %batch_id,
            sequence,
            reason = reason.as_str(),
            dropped_count = count,
            clickhouse_code = ?code,
            "пакеты выброшены без DLQ по политике ошибок доставки и сняты с Outbox"
        );
    }
}

/// Эффективная пара `(drop_missing_table, drop_missing_column)` для потока: глобальные `base_*`
/// переопределяются `RouteBatchingOverride` из **активного** живого `RouteSnapshot` (маршрутный
/// override подхватывается на лету после `SnapshotStore::activate` без рестарта `DeliveryLoop`).
/// Поток нормализуется от суффикса `@N` так же, как при поиске маршрута в `Router`.
fn effective_drop_flags(
    router: Option<&Arc<crate::router::Router>>,
    stream: &str,
    target: rouse_core::RouteTarget,
    base_table: bool,
    base_column: bool,
) -> (bool, bool) {
    let Some(router) = router else {
        return (base_table, base_column);
    };
    let stream_name = crate::router::normalize_stream_target(stream, target)
        .map(|(name, _)| name)
        .unwrap_or(stream);
    let snap = router.snapshot();
    snap.routes
        .streams
        .get(stream_name)
        .and_then(|route| route.batching.as_ref())
        .map_or((base_table, base_column), |ov| {
            ov.effective_drop_missing(base_table, base_column)
        })
}

/// Причина выброса отсутствующей таблицы/колонки при включённом соответствующем флаге.
fn missing_drop_reason(
    code: Option<u32>,
    drop_missing_table: bool,
    drop_missing_column: bool,
) -> Option<ValueDropReason> {
    match code {
        Some(60) if drop_missing_table => Some(ValueDropReason::UnknownTable),
        Some(16) if drop_missing_column => Some(ValueDropReason::UnknownColumn),
        _ => None,
    }
}

struct ValueParseUnit<'a> {
    entries: &'a [OutboxEntry],
    root_body: &'a Bytes,
    split_layout: Option<SplitLayout>,
    base_metadata: &'a BatchMetadata,
    columns: Option<Arc<[String]>>,
    insert_format: Option<InsertFormat>,
    is_merged: bool,
    code: Option<u32>,
}

#[allow(clippy::too_many_arguments)]
async fn handle_unit_value_parse<O: Outbox + ?Sized, E: Egress + ?Sized>(
    outbox: &O,
    egress: &E,
    router: Option<&Arc<crate::router::Router>>,
    route: Option<&crate::router::RouteHandle>,
    unit: ValueParseUnit<'_>,
    config: &DeliveryConfig,
    cancel: &CancellationToken,
    observers: DeliveryObservers<'_>,
    delivery: &OtelSpan,
    split_out: &mut Option<SplitProgress>,
) -> UnitCompletion {
    if let Some(t) = observers.telemetry {
        t.inc_delivery_ch_error(ChErrorClass::Permanent);
    }
    let ValueParseUnit {
        entries,
        root_body,
        split_layout,
        base_metadata,
        columns,
        insert_format,
        is_merged,
        code,
    } = unit;
    let Some(first) = entries.first() else {
        return UnitCompletion::Cancelled;
    };
    if !is_merged || entries.len() == 1 {
        // Одиночный кадр с ошибкой разбора доказанно мусорен — без повторных попыток и без DLQ.
        return from_entry_completion(
            drop_single_value_entry(
                outbox,
                first,
                code,
                ValueDropReason::from_ch_code(code),
                config,
                cancel,
                observers,
            )
            .await,
        );
    }
    if let Some(layout) = split_layout {
        let outcome = run_value_parse_window(
            outbox,
            egress,
            router,
            route,
            ValueWindowInput {
                entries,
                root_body: root_body.clone(),
                layout,
                base_metadata,
                columns,
                insert_format,
            },
            config,
            cancel,
            observers,
            delivery,
        )
        .await;
        *split_out = Some(outcome.progress);
        return outcome.completion;
    }
    // Нет геометрии разреза: страховка через прежний одиночный проход (каждый битый отбросится).
    UnitCompletion::Fallback(entries.to_vec())
}

async fn drop_single_value_entry<O: Outbox + ?Sized>(
    outbox: &O,
    entry: &OutboxEntry,
    code: Option<u32>,
    reason: ValueDropReason,
    config: &DeliveryConfig,
    cancel: &CancellationToken,
    observers: DeliveryObservers<'_>,
) -> EntryCompletion {
    let batch_id = entry.metadata.batch_id;
    drop_missing_entries(
        outbox,
        &[batch_id],
        entry.sequence,
        reason,
        code,
        config,
        cancel,
        observers,
    )
    .await
}

/// Терминальный выброс списка кадров через `mark_delivered_many` (ретраится только запись WAL).
/// Метрика растёт на число выброшенных кадров ровно один раз — только после успешного ack Outbox.
#[allow(clippy::too_many_arguments)]
async fn drop_missing_entries<O: Outbox + ?Sized>(
    outbox: &O,
    batch_ids: &[BatchId],
    first_sequence: u64,
    reason: ValueDropReason,
    code: Option<u32>,
    config: &DeliveryConfig,
    cancel: &CancellationToken,
    observers: DeliveryObservers<'_>,
) -> EntryCompletion {
    let completion = ack_dropped_value_ids(outbox, batch_ids, config, cancel, observers).await;
    if completion == EntryCompletion::Delivered && !batch_ids.is_empty() {
        let first_id = batch_ids.first().copied().unwrap_or_else(BatchId::new);
        let count = u64::try_from(batch_ids.len()).unwrap_or(u64::MAX);
        record_value_drop(observers, reason, first_id, first_sequence, count, code);
    }
    completion
}

/// Поток кадра присутствует в текущем живом снапшоте маршрутов (без учёта `pinned_route` из WAL).
fn has_live_route(router: &crate::router::Router, metadata: &BatchMetadata) -> bool {
    crate::router::normalize_stream_target(&metadata.stream, metadata.target)
        .ok()
        .is_some_and(|(stream, _)| router.has_live_stream(stream))
}

/// Терминально снимает кадры с маршрутом, удалённым из живого конфига, в «чёрную дыру»:
/// только `mark_delivered_many` через [`ack_dropped_value_ids`] (ретрай WAL-ack без INSERT),
/// без `complete_dlq`/DLQ и без учёта в доставленных. Метрика `route_missing` — после ack Outbox.
async fn drop_route_missing_entries<O: Outbox + ?Sized>(
    outbox: &O,
    batch_ids: &[BatchId],
    first_sequence: u64,
    stream: &str,
    config: &DeliveryConfig,
    cancel: &CancellationToken,
    observers: DeliveryObservers<'_>,
) -> EntryCompletion {
    let completion = ack_dropped_value_ids(outbox, batch_ids, config, cancel, observers).await;
    if completion == EntryCompletion::Delivered && !batch_ids.is_empty() {
        let count = u64::try_from(batch_ids.len()).unwrap_or(u64::MAX);
        if let Some(t) = observers.telemetry {
            t.inc_delivery_dropped_by(ValueDropReason::RouteMissing, count);
        }
        tracing::warn!(
            batch_id = %batch_ids[0],
            sequence = first_sequence,
            stream = %stream,
            dropped_count = batch_ids.len(),
            "маршрут отсутствует в живом конфиге: пакеты сняты с Outbox без вставки и DLQ"
        );
    }
    completion
}

struct ValueWindowInput<'a> {
    entries: &'a [OutboxEntry],
    root_body: Bytes,
    layout: SplitLayout,
    base_metadata: &'a BatchMetadata,
    columns: Option<Arc<[String]>>,
    insert_format: Option<InsertFormat>,
}

enum WindowStep {
    Delivered,
    ParseFail(Option<u32>),
    Retry {
        retry_after: Option<Duration>,
        class: ChErrorClass,
    },
    DropMissing(ValueDropReason, Option<u32>),
    FallbackPermanent,
    Cancelled,
}

fn classify_window_result(
    res: &Result<DeliveryAck, EgressError>,
    drop_table: bool,
    drop_col: bool,
) -> WindowStep {
    match res {
        Ok(ack) => match ack.status {
            AckStatus::Delivered => WindowStep::Delivered,
            AckStatus::Cancelled => WindowStep::Cancelled,
            AckStatus::Permanent | AckStatus::Retryable => {
                if let Some(reason) = missing_drop_reason(ack.clickhouse_code, drop_table, drop_col)
                {
                    return WindowStep::DropMissing(reason, ack.clickhouse_code);
                }
                if is_deferred_retry_ch_error(ack.clickhouse_code, &ack.message) {
                    return WindowStep::Retry {
                        retry_after: None,
                        class: ChErrorClass::Transient,
                    };
                }
                if is_non_partition_code_252(ack.clickhouse_code, &ack.message) {
                    return WindowStep::Retry {
                        retry_after: None,
                        class: ChErrorClass::Backpressure,
                    };
                }
                if is_value_parse_failure(ack.clickhouse_code, &ack.message) {
                    return WindowStep::ParseFail(ack.clickhouse_code);
                }
                if ack.status == AckStatus::Permanent {
                    WindowStep::FallbackPermanent
                } else {
                    WindowStep::Retry {
                        retry_after: None,
                        class: ChErrorClass::Transient,
                    }
                }
            }
        },
        Err(EgressError::Cancelled) => WindowStep::Cancelled,
        Err(EgressError::Config(_)) => WindowStep::FallbackPermanent,
        Err(err) if err.is_too_many_partitions_block() => WindowStep::Retry {
            retry_after: None,
            class: ChErrorClass::Backpressure,
        },
        Err(EgressError::Permanent { code, message, .. }) => {
            if let Some(reason) = missing_drop_reason(*code, drop_table, drop_col) {
                return WindowStep::DropMissing(reason, *code);
            }
            if is_deferred_retry_ch_error(*code, message) {
                WindowStep::Retry {
                    retry_after: None,
                    class: ChErrorClass::Transient,
                }
            } else if is_non_partition_code_252(*code, message) {
                WindowStep::Retry {
                    retry_after: None,
                    class: ChErrorClass::Backpressure,
                }
            } else if is_value_parse_failure(*code, message) {
                WindowStep::ParseFail(*code)
            } else {
                WindowStep::FallbackPermanent
            }
        }
        Err(EgressError::Backpressure { retry_after, .. }) => WindowStep::Retry {
            retry_after: Some(*retry_after),
            class: ChErrorClass::Backpressure,
        },
        Err(EgressError::Transient(_)) => WindowStep::Retry {
            retry_after: None,
            class: ChErrorClass::Transient,
        },
    }
}

/// Адаптивное дробление окном для ошибок разбора данных (`is_value_parse_failure`) — общее для
/// всех `SplitLayout` (`Values`, `RowBinary`, `JSONEachRow`, `Native`, `Arrow`).
///
/// Инварианты:
/// - `pos` монотонно растёт, обработано ровно префикс `[0, pos)` (`resolved`); окно `[pos, end)`;
/// - при ошибке парсинга окно `>= 2` кадров делится пополам (`chunk /= 2`) на той же `pos`;
/// - окно из 1 кадра с ошибкой парсинга — доказанный мусор: снимается `mark_delivered_many` без
///   повторного INSERT и без DLQ, метрика растёт только после успешного ack Outbox;
/// - успех двигает `pos = end` и возвращает окно к удвоенному размеру (не выше `max_window_cap = n`);
/// - любая другая ошибка (Backpressure/Transient/Max query size/60/242/Too many parts) выводит из
///   цикла с `Pending`: доставленные `< pos` уже ack в Outbox, недоставленный хвост остаётся Pending
///   и уходит в отложенный ретрай без занятого слота. Цикл конечен, т.к. `chunk >= 1` и `pos` растёт.
#[allow(clippy::too_many_arguments)]
async fn run_value_parse_window<O: Outbox + ?Sized, E: Egress + ?Sized>(
    outbox: &O,
    egress: &E,
    router: Option<&Arc<crate::router::Router>>,
    route: Option<&crate::router::RouteHandle>,
    input: ValueWindowInput<'_>,
    config: &DeliveryConfig,
    cancel: &CancellationToken,
    observers: DeliveryObservers<'_>,
    delivery: &OtelSpan,
) -> SplitTreeOutcome {
    let ValueWindowInput {
        entries,
        root_body,
        layout,
        base_metadata,
        columns,
        insert_format,
    } = input;
    let n = entries.len();
    let mut resolved = vec![false; n];
    let mut resolved_ids: Vec<BatchId> = Vec::new();
    let mut pos = 0usize;
    let mut chunk = (n / 2).max(1);
    let max_window_cap = n.max(1);
    let mut windows_ok = 0usize;
    let mut dropped = 0usize;
    let mut early_completion: Option<UnitCompletion> = None;
    let format_tag = leaf_format_tag(insert_format, base_metadata.format);
    let stream = base_metadata.stream.as_str();
    let telemetry = observers.telemetry;

    while pos < n {
        if cancel.is_cancelled() {
            early_completion = Some(UnitCompletion::Cancelled);
            break;
        }
        let end = pos.saturating_add(chunk).min(n);
        let (body, row_count) =
            match build_split_node_body(&layout, &root_body, entries, pos, end, base_metadata) {
                SplitBodyBuild::Ready(body, count) => (body, count),
                SplitBodyBuild::Unresolvable => break,
                SplitBodyBuild::Empty => {
                    match ack_delivered_window_ids(
                        outbox, entries, pos, end, config, cancel, observers,
                    )
                    .await
                    {
                        Some(done) => {
                            early_completion = Some(done);
                            break;
                        }
                        None => {
                            mark_window_resolved(
                                &mut resolved,
                                &mut resolved_ids,
                                entries,
                                pos,
                                end,
                            );
                            pos = end;
                            chunk = (chunk * 2).min(max_window_cap);
                            continue;
                        }
                    }
                }
            };

        let mut metadata = base_metadata.clone();
        metadata.batch_id =
            split_subset_batch_id(&entries[pos..end], stream, format_tag, columns.as_deref());
        metadata.row_count = row_count;
        metadata.uncompressed_bytes = body.len() as u64;

        let batch = EgressBatch::new(metadata, body, 0, EgressTarget::DirectHttp)
            .with_pinned_insert_block();
        let batch = match &columns {
            Some(cols) => batch.with_columns(cols.clone()),
            None => batch,
        };
        let batch = match insert_format {
            Some(format) => batch.with_insert_format(format),
            None => batch,
        };
        let batch = batch.with_values_interpret_expressions(
            entries
                .iter()
                .any(|e| e.body_kind == BodyKind::ValuesTuplesInterpret),
        );
        #[cfg(feature = "otel")]
        let batch = batch.with_trace(delivery.context(), route.map(|r| r.pool_id.clone()));
        #[cfg(not(feature = "otel"))]
        let _ = delivery;

        let attempt_started = std::time::Instant::now();
        let send_result = match (router, route) {
            (Some(router), Some(route)) => router.send(route, batch).await,
            _ => egress.send(batch).await,
        };
        if let Some(t) = telemetry {
            t.observe_delivery_attempt(attempt_started.elapsed());
        }

        let (drop_table, drop_col) = effective_drop_flags(
            router,
            route.map_or(base_metadata.stream.as_str(), |r| r.stream.as_str()),
            base_metadata.target,
            config.drop_missing_table,
            config.drop_missing_column,
        );
        match classify_window_result(&send_result, drop_table, drop_col) {
            WindowStep::Delivered => {
                if let Some(done) =
                    ack_delivered_window_ids(outbox, entries, pos, end, config, cancel, observers)
                        .await
                {
                    early_completion = Some(done);
                    break;
                }
                mark_window_resolved(&mut resolved, &mut resolved_ids, entries, pos, end);
                windows_ok += 1;
                pos = end;
                chunk = (chunk * 2).min(max_window_cap);
            }
            WindowStep::ParseFail(code) => {
                if end - pos >= 2 {
                    chunk = (chunk / 2).max(1);
                    continue;
                }
                let entry = &entries[pos];
                match drop_single_value_entry(
                    outbox,
                    entry,
                    code,
                    ValueDropReason::from_ch_code(code),
                    config,
                    cancel,
                    observers,
                )
                .await
                {
                    EntryCompletion::Delivered => {
                        resolved[pos] = true;
                        resolved_ids.push(entry.metadata.batch_id);
                        dropped += 1;
                        pos += 1;
                        chunk = (chunk * 2).min(max_window_cap);
                    }
                    EntryCompletion::Cancelled => {
                        early_completion = Some(UnitCompletion::Cancelled);
                        break;
                    }
                    EntryCompletion::Stopped => {
                        early_completion = Some(UnitCompletion::Stopped);
                        break;
                    }
                    _ => {
                        early_completion = Some(UnitCompletion::OutboxRetry);
                        break;
                    }
                }
            }
            WindowStep::Retry { retry_after, class } => {
                if let Some(t) = telemetry {
                    t.inc_delivery_ch_error(class);
                }
                let delay = note_deferred_retry(
                    observers,
                    retry_after,
                    config,
                    delivery,
                    if class == ChErrorClass::Backpressure {
                        "backpressure"
                    } else {
                        "transient"
                    },
                );
                early_completion = Some(UnitCompletion::Pending { retry_after: delay });
                break;
            }
            WindowStep::DropMissing(reason, code) => {
                delivery.set_error("missing_schema_drop_window");
                if let Some(t) = telemetry {
                    t.inc_delivery_ch_error(ChErrorClass::Permanent);
                }
                let mut rem_ids = Vec::new();
                let mut rem_idx = Vec::new();
                let mut first_seq = entries.first().map_or(0, |e| e.sequence);
                for (k, done) in resolved.iter().enumerate() {
                    if !*done {
                        if rem_idx.is_empty() {
                            first_seq = entries[k].sequence;
                        }
                        rem_idx.push(k);
                        rem_ids.push(entries[k].metadata.batch_id);
                    }
                }
                match drop_missing_entries(
                    outbox, &rem_ids, first_seq, reason, code, config, cancel, observers,
                )
                .await
                {
                    EntryCompletion::Delivered => {
                        for k in rem_idx {
                            resolved[k] = true;
                        }
                        resolved_ids.extend(rem_ids);
                        break;
                    }
                    EntryCompletion::Cancelled => {
                        early_completion = Some(UnitCompletion::Cancelled);
                        break;
                    }
                    EntryCompletion::Stopped => {
                        early_completion = Some(UnitCompletion::Stopped);
                        break;
                    }
                    _ => {
                        early_completion = Some(UnitCompletion::OutboxRetry);
                        break;
                    }
                }
            }
            WindowStep::FallbackPermanent => {
                delivery.set_error("permanent");
                if let Some(t) = telemetry {
                    t.inc_delivery_ch_error(ChErrorClass::Permanent);
                }
                break;
            }
            WindowStep::Cancelled => {
                early_completion = Some(UnitCompletion::Cancelled);
                break;
            }
        }
    }

    let mut unresolved_ids: Vec<BatchId> = Vec::new();
    let mut min_unresolved_sequence = u64::MAX;
    for (k, entry) in entries.iter().enumerate() {
        if !resolved[k] {
            unresolved_ids.push(entry.metadata.batch_id);
            min_unresolved_sequence = min_unresolved_sequence.min(entry.sequence);
        }
    }
    let all_resolved = unresolved_ids.is_empty();
    let completion = match early_completion {
        Some(completion) => completion,
        None if all_resolved => UnitCompletion::Delivered,
        None => {
            let unresolved_entries: Vec<OutboxEntry> = entries
                .iter()
                .zip(&resolved)
                .filter(|(_, done)| !**done)
                .map(|(entry, _)| entry.clone())
                .collect();
            UnitCompletion::Fallback(unresolved_entries)
        }
    };
    if windows_ok > 0 || dropped > 0 {
        tracing::info!(
            group_id = %base_metadata.batch_id,
            total_chunks = n,
            windows_delivered = windows_ok,
            dropped_garbage = dropped,
            unresolved_chunks = unresolved_ids.len(),
            "merged batch value parse adaptive window finished"
        );
    }
    SplitTreeOutcome {
        completion,
        progress: SplitProgress {
            resolved_ids,
            unresolved_ids,
            min_unresolved_sequence,
        },
    }
}

fn mark_window_resolved(
    resolved: &mut [bool],
    resolved_ids: &mut Vec<BatchId>,
    entries: &[OutboxEntry],
    start: usize,
    end: usize,
) {
    for flag in &mut resolved[start..end] {
        *flag = true;
    }
    resolved_ids.extend(entries[start..end].iter().map(|e| e.metadata.batch_id));
}

/// Подтверждает окно `entries[start..end]` через `complete_delivered_many` (ретрай только WAL ack).
/// Возвращает `None` при успехе, либо `Some(completion)` для досрочного выхода из окна.
async fn ack_delivered_window_ids<O: Outbox + ?Sized>(
    outbox: &O,
    entries: &[OutboxEntry],
    start: usize,
    end: usize,
    config: &DeliveryConfig,
    cancel: &CancellationToken,
    observers: DeliveryObservers<'_>,
) -> Option<UnitCompletion> {
    let ids: Vec<BatchId> = entries[start..end]
        .iter()
        .map(|e| e.metadata.batch_id)
        .collect();
    loop {
        match complete_delivered_many(outbox, &ids, config, cancel, observers).await {
            EntryCompletion::Delivered => return None,
            EntryCompletion::OutboxRetry => continue,
            EntryCompletion::Cancelled => return Some(UnitCompletion::Cancelled),
            EntryCompletion::Stopped => return Some(UnitCompletion::Stopped),
            EntryCompletion::Dlq | EntryCompletion::Pending { .. } => {
                return Some(UnitCompletion::OutboxRetry);
            }
        }
    }
}

struct SplitTreeInput<'a> {
    entries: &'a [OutboxEntry],
    root_body: Bytes,
    layout: SplitLayout,
    base_metadata: &'a BatchMetadata,
    columns: Option<Arc<[String]>>,
    insert_format: Option<InsertFormat>,
    max_failed_nodes: usize,
}

struct SplitTreeOutcome {
    completion: UnitCompletion,
    progress: SplitProgress,
}

enum NodeStep {
    Delivered,
    Split252,
    Unresolvable,
    Exhausted { retry_after: Option<Duration> },
    Cancelled,
}

fn leaf_format_tag(insert_format: Option<InsertFormat>, format: PayloadFormat) -> &'static str {
    match insert_format {
        Some(format) => format.sql_name(),
        None => match format {
            PayloadFormat::RowBinary => "RowBinary",
            PayloadFormat::JsonEachRow => "JSONEachRow",
            _ => "Native",
        },
    }
}

/// Детерминированный `batch_id` подкуска: исходный `batch_id` для 1 кадра и BLAKE3-128 от домена,
/// потока/формата/колонок и отсортированных исходных `batch_id` — для подкуска из ≥2 кадров.
/// Не зависит от глубины узла в дереве, порядка обхода и номера попытки `attempt`.
fn split_subset_batch_id(
    subset: &[OutboxEntry],
    stream: &str,
    format_tag: &str,
    columns: Option<&[String]>,
) -> BatchId {
    let Some(first) = subset.first() else {
        return BatchId::new();
    };
    if subset.len() == 1 {
        return first.metadata.batch_id;
    }
    let mut ids: Vec<[u8; 16]> = subset
        .iter()
        .map(|entry| *entry.metadata.batch_id.as_bytes())
        .collect();
    ids.sort_unstable();
    let cols_len: usize = columns
        .map(|cols| cols.iter().map(|c| 8 + c.len()).sum())
        .unwrap_or(0);
    let mut material = Vec::with_capacity(
        SPLIT_TOKEN_DOMAIN.len() + 16 + stream.len() + format_tag.len() + cols_len + ids.len() * 16,
    );
    material.extend_from_slice(SPLIT_TOKEN_DOMAIN);
    material.extend_from_slice(&(ids.len() as u64).to_le_bytes());
    append_len_prefixed(&mut material, stream.as_bytes());
    append_len_prefixed(&mut material, format_tag.as_bytes());
    let num_columns = columns.map_or(0u64, |cols| u64::try_from(cols.len()).unwrap_or(u64::MAX));
    material.extend_from_slice(&num_columns.to_le_bytes());
    if let Some(cols) = columns {
        for col in cols.iter() {
            append_len_prefixed(&mut material, col.as_bytes());
        }
    }
    for id in &ids {
        material.extend_from_slice(id);
    }
    BatchId::from_dedup_key(&material)
}

fn range_row_count(entries: &[OutboxEntry], i: usize, j: usize) -> u64 {
    let mut sum = 0u64;
    for entry in &entries[i..j] {
        if entry.metadata.row_count == 0 {
            return 0;
        }
        sum = sum.saturating_add(entry.metadata.row_count);
    }
    sum
}

/// Итеративный LIFO-обход бинарного дерева разрезов `[i, j)` внутри одной задачи доставки.
///
/// Не запускает вложенных задач Tokio, не пишет подкуски в WAL и не вызывает `mark_dlq`:
/// - успешный подкусок сразу подтверждается `mark_delivered_many` по **исходным** `batch_id` кадров;
/// - делится только `is_too_many_partitions_block()` и только узел с ≥2 кадрами при остатке бюджета;
/// - `Too many parts`/`Transient` повторяются с тем же токеном подкуска; при исчерпании `max_attempts`
///   всё дерево останавливается и возвращает `Pending` по всем неподтверждённым кадрам;
/// - `Permanent`/`Config` подузла не дробятся и попадают в `Fallback` (одиночный проход изолирует poison);
/// - разбиение пополам по числу кадров ограничивает стек `O(log N)` и глубину `ceil(log2 N)`.
#[allow(clippy::too_many_arguments)]
async fn run_split_tree<O: Outbox + ?Sized, E: Egress + ?Sized>(
    outbox: &O,
    egress: &E,
    router: Option<&Arc<crate::router::Router>>,
    route: Option<&crate::router::RouteHandle>,
    input: SplitTreeInput<'_>,
    config: &DeliveryConfig,
    cancel: &CancellationToken,
    observers: DeliveryObservers<'_>,
    delivery: &OtelSpan,
) -> SplitTreeOutcome {
    let SplitTreeInput {
        entries,
        root_body,
        layout,
        base_metadata,
        columns,
        insert_format,
        max_failed_nodes,
    } = input;
    let n = entries.len();
    if n < 2 {
        return SplitTreeOutcome {
            completion: UnitCompletion::Fallback(entries.to_vec()),
            progress: SplitProgress {
                resolved_ids: Vec::new(),
                unresolved_ids: entries.iter().map(|e| e.metadata.batch_id).collect(),
                min_unresolved_sequence: entries.first().map_or(u64::MAX, |e| e.sequence),
            },
        };
    }
    // Для Arrow и Native срезы строятся из сохранённых дескрипторов, закодированное тело корня не нужно.
    let root_body = match &layout {
        SplitLayout::Arrow { .. } | SplitLayout::Native(_) => {
            drop(root_body);
            Bytes::new()
        }
        _ => root_body,
    };
    let format_tag = leaf_format_tag(insert_format, base_metadata.format);
    let stream = base_metadata.stream.as_str();

    let mut resolved = vec![false; n];
    let mut resolved_ids: Vec<BatchId> = Vec::new();
    // Неудачная попытка корня уже произошла в deliver_unit до входа в дерево.
    let mut failed_nodes = 1usize;
    let mut leaves_ok = 0usize;
    let mut early_completion: Option<UnitCompletion> = None;
    let mid_root = n / 2;
    // Верх стека — левая половина корня: левое поддерево обходится первым, стек держит ≤ O(log N) пар.
    let mut stack: Vec<(usize, usize)> = Vec::with_capacity(32);
    stack.push((mid_root, n));
    stack.push((0, mid_root));

    while let Some((i, j)) = stack.pop() {
        if cancel.is_cancelled() {
            early_completion = Some(UnitCompletion::Cancelled);
            break;
        }
        if failed_nodes >= max_failed_nodes {
            // Бюджет неудачных узлов исчерпан: ни текущий, ни отложенные узлы больше не отправляем.
            break;
        }

        let step = send_split_node(
            egress,
            router,
            route,
            entries,
            &layout,
            &root_body,
            base_metadata,
            columns.clone(),
            insert_format,
            format_tag,
            stream,
            i,
            j,
            config,
            cancel,
            observers,
            delivery,
        )
        .await;

        match step {
            NodeStep::Delivered => {
                let leaf_ids: Vec<BatchId> = entries[i..j]
                    .iter()
                    .map(|entry| entry.metadata.batch_id)
                    .collect();
                // INSERT в CH уже выполнен: при сбое WAL повторяем ТОЛЬКО mark_delivered_many
                // (идемпотентно по Delivered), никогда не пересылая INSERT повторно.
                loop {
                    match complete_delivered_many(outbox, &leaf_ids, config, cancel, observers)
                        .await
                    {
                        EntryCompletion::Delivered => break,
                        EntryCompletion::OutboxRetry => continue,
                        EntryCompletion::Cancelled => {
                            early_completion = Some(UnitCompletion::Cancelled);
                            break;
                        }
                        EntryCompletion::Stopped => {
                            early_completion = Some(UnitCompletion::Stopped);
                            break;
                        }
                        EntryCompletion::Dlq | EntryCompletion::Pending { .. } => {
                            early_completion = Some(UnitCompletion::OutboxRetry);
                            break;
                        }
                    }
                }
                if early_completion.is_some() {
                    break;
                }
                for flag in &mut resolved[i..j] {
                    *flag = true;
                }
                resolved_ids.extend(leaf_ids);
                leaves_ok += 1;
            }
            NodeStep::Split252 => {
                failed_nodes += 1;
                if j - i >= 2 {
                    let mid = i + (j - i) / 2;
                    stack.push((mid, j));
                    stack.push((i, mid));
                }
            }
            NodeStep::Unresolvable => {
                failed_nodes += 1;
            }
            NodeStep::Exhausted { retry_after } => {
                early_completion = Some(UnitCompletion::Pending { retry_after });
                break;
            }
            NodeStep::Cancelled => {
                early_completion = Some(UnitCompletion::Cancelled);
                break;
            }
        }
    }

    let mut unresolved_ids: Vec<BatchId> = Vec::new();
    let mut min_unresolved_sequence = u64::MAX;
    for (k, entry) in entries.iter().enumerate() {
        if !resolved[k] {
            unresolved_ids.push(entry.metadata.batch_id);
            min_unresolved_sequence = min_unresolved_sequence.min(entry.sequence);
        }
    }
    let all_resolved = unresolved_ids.is_empty();
    let completion = match early_completion {
        Some(completion) => completion,
        None if all_resolved => UnitCompletion::Delivered,
        None => {
            let unresolved_entries: Vec<OutboxEntry> = entries
                .iter()
                .zip(&resolved)
                .filter(|(_, done)| !**done)
                .map(|(entry, _)| entry.clone())
                .collect();
            UnitCompletion::Fallback(unresolved_entries)
        }
    };
    if leaves_ok > 0 || failed_nodes > 1 {
        tracing::info!(
            group_id = %base_metadata.batch_id,
            total_chunks = n,
            leaves_delivered = leaves_ok,
            failed_nodes,
            unresolved_chunks = unresolved_ids.len(),
            "merged batch adaptive partition split finished"
        );
    }
    SplitTreeOutcome {
        completion,
        progress: SplitProgress {
            resolved_ids,
            unresolved_ids,
            min_unresolved_sequence,
        },
    }
}

enum SplitBodyBuild {
    Ready(Bytes, u64),
    /// Пустой срез Arrow (0 строк): подтверждается без INSERT.
    Empty,
    Unresolvable,
}

/// Общая сборка тела подкуска `[i, j)` из `SplitLayout` (используется и деревом 252, и окном парсинга).
fn build_split_node_body(
    layout: &SplitLayout,
    root_body: &Bytes,
    entries: &[OutboxEntry],
    i: usize,
    j: usize,
    base_metadata: &BatchMetadata,
) -> SplitBodyBuild {
    let Some(slice) = layout.slice(root_body, i, j) else {
        return SplitBodyBuild::Unresolvable;
    };
    let (body, row_count) = match slice {
        SplitSlice::Native(bytes, count) => (bytes, count),
        SplitSlice::Raw(bytes) => {
            let count = if j - i == 1 {
                entries.get(i).map_or(0, |e| e.metadata.row_count)
            } else {
                range_row_count(entries, i, j)
            };
            (bytes, count)
        }
        SplitSlice::Arrow(batch) => {
            if batch.num_rows() == 0 {
                return SplitBodyBuild::Empty;
            }
            match encode_clickhouse_batch(&batch, base_metadata.format, Compression::None) {
                Ok(encoded) => (encoded.body, encoded.rows),
                Err(err) => {
                    tracing::warn!(error = %err, "кодирование подкуска Arrow не удалось; кадры уходят в одиночный fallback");
                    return SplitBodyBuild::Unresolvable;
                }
            }
        }
    };
    SplitBodyBuild::Ready(body, row_count)
}

/// Одна структурная отправка узла дерева с транспортными ретраями (`retry_or_stop`) внутри узла.
/// Кодирует тело только текущего узла (не промежуточных предков при спуске влево — один раз на узел).
#[allow(clippy::too_many_arguments)]
async fn send_split_node<E: Egress + ?Sized>(
    egress: &E,
    router: Option<&Arc<crate::router::Router>>,
    route: Option<&crate::router::RouteHandle>,
    entries: &[OutboxEntry],
    layout: &SplitLayout,
    root_body: &Bytes,
    base_metadata: &BatchMetadata,
    columns: Option<Arc<[String]>>,
    insert_format: Option<InsertFormat>,
    format_tag: &str,
    stream: &str,
    i: usize,
    j: usize,
    config: &DeliveryConfig,
    cancel: &CancellationToken,
    observers: DeliveryObservers<'_>,
    delivery: &OtelSpan,
) -> NodeStep {
    let (body, row_count) =
        match build_split_node_body(layout, root_body, entries, i, j, base_metadata) {
            SplitBodyBuild::Ready(body, count) => (body, count),
            SplitBodyBuild::Empty => return NodeStep::Delivered,
            SplitBodyBuild::Unresolvable => return NodeStep::Unresolvable,
        };

    let mut metadata = base_metadata.clone();
    let columns_slice = columns.as_deref();
    metadata.batch_id = split_subset_batch_id(&entries[i..j], stream, format_tag, columns_slice);
    metadata.row_count = row_count;
    metadata.uncompressed_bytes = body.len() as u64;

    let telemetry = observers.telemetry;
    let delivery_ctx = delivery.context();
    #[cfg(not(feature = "otel"))]
    let _ = &delivery_ctx;
    let mut attempt = 0u32;
    loop {
        if cancel.is_cancelled() {
            return NodeStep::Cancelled;
        }
        let batch = EgressBatch::new(
            metadata.clone(),
            body.clone(),
            attempt,
            EgressTarget::DirectHttp,
        )
        .with_pinned_insert_block();
        let batch = match &columns {
            Some(cols) => batch.with_columns(cols.clone()),
            None => batch,
        };
        let batch = match insert_format {
            Some(format) => batch.with_insert_format(format),
            None => batch,
        };
        let batch = batch.with_values_interpret_expressions(
            entries
                .iter()
                .any(|e| e.body_kind == BodyKind::ValuesTuplesInterpret),
        );
        #[cfg(feature = "otel")]
        let batch = batch.with_trace(
            delivery_ctx.clone(),
            route.map(|route| route.pool_id.clone()),
        );
        let attempt_started = std::time::Instant::now();
        let send_result = match (router, route) {
            (Some(router), Some(route)) => router.send(route, batch).await,
            _ => egress.send(batch).await,
        };
        if let Some(t) = telemetry {
            t.observe_delivery_attempt(attempt_started.elapsed());
        }
        match send_result {
            Ok(ack) => match ack.status {
                AckStatus::Delivered => return NodeStep::Delivered,
                AckStatus::Permanent => {
                    if is_non_partition_code_252(ack.clickhouse_code, &ack.message) {
                        if let Some(t) = telemetry {
                            t.inc_delivery_ch_error(ChErrorClass::Backpressure);
                        }
                        match retry_or_stop(
                            attempt,
                            config,
                            cancel,
                            observers,
                            None,
                            delivery,
                            "backpressure",
                        )
                        .await
                        {
                            RetryDecision::Continue => {}
                            RetryDecision::Cancelled => return NodeStep::Cancelled,
                            RetryDecision::Exhausted => {
                                return NodeStep::Exhausted { retry_after: None };
                            }
                        }
                    } else {
                        if let Some(t) = telemetry {
                            t.inc_delivery_ch_error(ChErrorClass::Permanent);
                        }
                        return NodeStep::Unresolvable;
                    }
                }
                AckStatus::Cancelled => return NodeStep::Cancelled,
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
                        delivery,
                        "retryable_ack",
                    )
                    .await
                    {
                        RetryDecision::Continue => {}
                        RetryDecision::Cancelled => return NodeStep::Cancelled,
                        RetryDecision::Exhausted => {
                            return NodeStep::Exhausted { retry_after: None };
                        }
                    }
                }
            },
            Err(EgressError::Permanent {
                ref code,
                ref message,
                ..
            }) if is_non_partition_code_252(*code, message) => {
                if let Some(t) = telemetry {
                    t.inc_delivery_ch_error(ChErrorClass::Backpressure);
                }
                match retry_or_stop(
                    attempt,
                    config,
                    cancel,
                    observers,
                    None,
                    delivery,
                    "backpressure",
                )
                .await
                {
                    RetryDecision::Continue => {}
                    RetryDecision::Cancelled => return NodeStep::Cancelled,
                    RetryDecision::Exhausted => return NodeStep::Exhausted { retry_after: None },
                }
            }
            Err(EgressError::Permanent { .. }) => {
                if let Some(t) = telemetry {
                    t.inc_delivery_ch_error(ChErrorClass::Permanent);
                }
                return NodeStep::Unresolvable;
            }
            Err(EgressError::Config(_)) => return NodeStep::Unresolvable,
            Err(EgressError::Cancelled) => return NodeStep::Cancelled,
            Err(err) if err.is_too_many_partitions_block() => {
                if let Some(t) = telemetry {
                    t.inc_delivery_ch_error(ChErrorClass::Backpressure);
                }
                return NodeStep::Split252;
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
                    delivery,
                    error_type,
                )
                .await
                {
                    RetryDecision::Continue => {}
                    RetryDecision::Cancelled => return NodeStep::Cancelled,
                    RetryDecision::Exhausted => return NodeStep::Exhausted { retry_after },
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
    if let Some(router) = router
        && !has_live_route(router, &entry.metadata)
    {
        return drop_route_missing_entries(
            outbox,
            std::slice::from_ref(&batch_id),
            entry.sequence,
            &entry.metadata.stream,
            config,
            cancel,
            observers,
        )
        .await;
    }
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
    let stream_name = route
        .as_ref()
        .map_or(metadata.stream.as_str(), |r| r.stream.as_str());
    let (drop_missing_table, drop_missing_column) = effective_drop_flags(
        router,
        stream_name,
        metadata.target,
        config.drop_missing_table,
        config.drop_missing_column,
    );
    if prepared.skip_empty_insert {
        // Пустой INSERT в Native ClickHouse 25.8 отклоняет с Code 62 (Empty query).
        // Подтверждаем без INSERT только реально пустой декодированный Arrow батч;
        // сырые форматы отправляются в Egress всегда, даже при row_count == 0.
        return complete_delivered(outbox, batch_id, config, cancel, observers).await;
    }

    let payload = prepared.body;
    let columns = prepared.columns;
    let insert_format = prepared.insert_format;
    let attempt = 0u32;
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
    let batch =
        batch.with_values_interpret_expressions(entry.body_kind == BodyKind::ValuesTuplesInterpret);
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
        Ok(ack) => {
            if !matches!(ack.status, AckStatus::Delivered | AckStatus::Cancelled) {
                if let Some(drop_reason) = missing_drop_reason(
                    ack.clickhouse_code,
                    drop_missing_table,
                    drop_missing_column,
                ) {
                    if let Some(t) = telemetry {
                        t.inc_delivery_ch_error(ChErrorClass::Permanent);
                    }
                    return drop_single_value_entry(
                        outbox,
                        &entry,
                        ack.clickhouse_code,
                        drop_reason,
                        config,
                        cancel,
                        observers,
                    )
                    .await;
                }
                if is_deferred_retry_ch_error(ack.clickhouse_code, &ack.message) {
                    if let Some(t) = telemetry {
                        t.inc_delivery_ch_error(ChErrorClass::Transient);
                    }
                    let delay =
                        note_deferred_retry(observers, None, config, &delivery, "transient");
                    return EntryCompletion::Pending { retry_after: delay };
                }
                if is_non_partition_code_252(ack.clickhouse_code, &ack.message) {
                    if let Some(t) = telemetry {
                        t.inc_delivery_ch_error(ChErrorClass::Backpressure);
                    }
                    delivery.set_error("too_many_parts_deferred_retry");
                    let delay =
                        note_deferred_retry(observers, None, config, &delivery, "backpressure");
                    return EntryCompletion::Pending { retry_after: delay };
                }
                if is_value_parse_failure(ack.clickhouse_code, &ack.message) {
                    if let Some(t) = telemetry {
                        t.inc_delivery_ch_error(ChErrorClass::Permanent);
                    }
                    return drop_single_value_entry(
                        outbox,
                        &entry,
                        ack.clickhouse_code,
                        ValueDropReason::from_ch_code(ack.clickhouse_code),
                        config,
                        cancel,
                        observers,
                    )
                    .await;
                }
            }
            match ack.status {
                AckStatus::Delivered => {
                    complete_delivered(outbox, batch_id, config, cancel, observers).await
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
                    complete_dlq(outbox, batch_id, reason, config, cancel, observers).await
                }
                AckStatus::Cancelled => EntryCompletion::Cancelled,
                AckStatus::Retryable => {
                    if let Some(t) = telemetry {
                        t.inc_delivery_ch_error(ChErrorClass::Transient);
                    }
                    let delay =
                        note_deferred_retry(observers, None, config, &delivery, "transient");
                    EntryCompletion::Pending { retry_after: delay }
                }
            }
        }
        Err(EgressError::Permanent {
            http_status,
            code,
            message,
        }) => {
            if let Some(drop_reason) =
                missing_drop_reason(code, drop_missing_table, drop_missing_column)
            {
                if let Some(t) = telemetry {
                    t.inc_delivery_ch_error(ChErrorClass::Permanent);
                }
                return drop_single_value_entry(
                    outbox,
                    &entry,
                    code,
                    drop_reason,
                    config,
                    cancel,
                    observers,
                )
                .await;
            }
            if is_deferred_retry_ch_error(code, &message) {
                if let Some(t) = telemetry {
                    t.inc_delivery_ch_error(ChErrorClass::Transient);
                }
                let delay = note_deferred_retry(observers, None, config, &delivery, "transient");
                return EntryCompletion::Pending { retry_after: delay };
            }
            if is_non_partition_code_252(code, &message) {
                if let Some(t) = telemetry {
                    t.inc_delivery_ch_error(ChErrorClass::Backpressure);
                }
                delivery.set_error("too_many_parts_deferred_retry");
                let delay = note_deferred_retry(observers, None, config, &delivery, "backpressure");
                return EntryCompletion::Pending { retry_after: delay };
            }
            if is_value_parse_failure(code, &message) {
                if let Some(t) = telemetry {
                    t.inc_delivery_ch_error(ChErrorClass::Permanent);
                }
                return drop_single_value_entry(
                    outbox,
                    &entry,
                    code,
                    ValueDropReason::from_ch_code(code),
                    config,
                    cancel,
                    observers,
                )
                .await;
            }
            delivery.set_error("permanent");
            if let Some(t) = telemetry {
                t.inc_delivery_ch_error(ChErrorClass::Permanent);
            }
            let reason = DlqReason::clickhouse_permanent(http_status, code, message);
            complete_dlq(outbox, batch_id, reason, config, cancel, observers).await
        }
        Err(EgressError::Config(message)) => {
            delivery.set_error("config");
            let reason = DlqReason {
                category: "egress_config".to_owned(),
                http_status: None,
                clickhouse_code: None,
                message,
            };
            complete_dlq(outbox, batch_id, reason, config, cancel, observers).await
        }
        Err(EgressError::Cancelled) => EntryCompletion::Cancelled,
        Err(err @ EgressError::Backpressure { .. }) if err.is_too_many_partitions_block() => {
            delivery.set_error("too_many_partitions_block");
            if let Some(ec) = code252::run_row_split_252(
                outbox,
                egress,
                code252::RowSplitContext {
                    entry: &entry,
                    root_body: &payload,
                    base_metadata: &metadata,
                    columns: &columns,
                    insert_format,
                    router,
                    route: route.as_ref(),
                    delivery: &delivery,
                    err_text: &err.to_string(),
                },
                config,
                cancel,
                observers,
            )
            .await
            {
                return ec;
            }
            // Нерезаемый по строкам формат/однострочный кадр: прежний durable DLQ с кодом 252.
            if let Some(t) = telemetry {
                t.inc_delivery_ch_error(ChErrorClass::Permanent);
            }
            tracing::warn!(
                batch_id = %batch_id,
                "одиночный INSERT отклонён Code 252 Too many partitions (формат не режется по строкам): кадр переводится в durable DLQ"
            );
            let reason = DlqReason::clickhouse_permanent(None, Some(252), err.to_string());
            complete_dlq(outbox, batch_id, reason, config, cancel, observers).await
        }
        Err(err @ (EgressError::Backpressure { .. } | EgressError::Transient(_))) => {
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
            delivery.set_error(err.error_type());
            let delay =
                note_deferred_retry(observers, retry_after, config, &delivery, err.error_type());
            EntryCompletion::Pending { retry_after: delay }
        }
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

    if entry.body_kind.is_values_tuples() {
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
                    http_status: Some(400),
                    code: Some(20),
                    message: "generic permanent fixture (non-16/60)".into(),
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
            // Структурно валидный мультиблочный Native пакет с разными наборами колонок (Direct passthrough):
            // битый мусор теперь отсекается post-WAL фильтром доставки, поэтому фикстура обязана быть валидной.
            let block = |name: &[u8], val: u64| {
                let mut b = vec![1u8, 1u8, name.len() as u8];
                b.extend_from_slice(name);
                b.push(6);
                b.extend_from_slice(b"UInt64");
                b.extend_from_slice(&val.to_le_bytes());
                b
            };
            let mut raw = block(b"a", 7);
            raw.extend_from_slice(&block(b"b", 9));
            let body = Bytes::from(raw);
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
                3,
                "отложенный ретрай учитывается один раз на каждую неудачную попытку без сна в слоте"
            );
            assert_eq!(outbox.checkpoint().await.unwrap().pending_count, 0);

            let calls = egress.calls.lock().unwrap();
            let failed_batch_calls: Vec<_> =
                calls.iter().filter(|(_, id, _)| *id == ids[0]).collect();
            assert_eq!(
                failed_batch_calls.len(),
                4,
                "3 неудачные попытки (по одной за цикл reread) + 1 успешная после перечитывания Outbox"
            );
            assert_eq!(
                failed_batch_calls[0].2, 0,
                "счётчик attempt начинается заново после перечитывания"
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
        assert_eq!(
            stats.retries(),
            1,
            "один отложенный ретрай запланирован до паузы; повторного INSERT после cancel нет"
        );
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
                (vec![cancelled_id], Vec::new(), 7, UnitCompletion::Cancelled),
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

    // --- Тесты адаптивного сплиттера Code 252 (Too many partitions) ---

    fn err_252_partitions() -> EgressError {
        EgressError::Backpressure {
            retry_after: Duration::from_millis(1),
            reason: "CH http=500 code=Some(252): Code: 252. DB::Exception: Too many partitions for single INSERT block (more than 100). The limit is controlled by 'max_partitions_per_insert_block' setting. (TOO_MANY_PARTS)".to_owned(),
        }
    }

    fn make_raw_entry(id: BatchId, seq: u64, k: usize, part: usize) -> OutboxEntry {
        OutboxEntry {
            metadata: BatchMetadata {
                batch_id: id,
                bundle_hash: BundleHash::ZERO,
                schema_id: SchemaId(1),
                schema_generation: Generation::INITIAL,
                route_generation: Generation::INITIAL,
                stream: "db.parts".to_owned(),
                target: RouteTarget::DefaultPool,
                format: PayloadFormat::RawBytes,
                compression: Compression::None,
                row_count: 1,
                uncompressed_bytes: 0,
                created_at_unix_ms: 1,
                pinned_route: None,
            },
            payload: Bytes::from(format!("({k},{part})")),
            sequence: seq,
            #[cfg(feature = "otel")]
            trace_context: None,
            columns: vec!["k".to_owned(), "p".to_owned()],
            body_kind: BodyKind::ValuesTuples,
        }
    }

    fn encode_values_group(entries: &[OutboxEntry]) -> MergedUnitData {
        let cfg = crate::config::BatchingConfig {
            enabled: true,
            max_rows: 100_000,
            max_bytes: 64 << 20,
            max_wait_ms: 1000,
            ..Default::default()
        };
        let eff = EffectiveBatching::from_global(&cfg);
        let mut buffer = CoalesceBuffer::default();
        for entry in entries {
            let res = buffer.add(entry.clone(), &cfg, eff, PayloadFormat::Native, None);
            assert!(
                matches!(res, CoalesceAdd::Buffered(ref v) if v.is_empty()),
                "кадр должен попасть в открытую группу без преждевременного флаша"
            );
        }
        let flushed = buffer.flush_all();
        assert_eq!(flushed.len(), 1, "все кадры склеились в одну группу");
        flushed[0]
            .encode(PayloadFormat::Native)
            .expect("кодирование merged группы")
    }

    fn parse_values_frames(body: &[u8]) -> Vec<usize> {
        let s = std::str::from_utf8(body).expect("utf8 Values");
        let inner = s
            .strip_prefix('(')
            .and_then(|r| r.strip_suffix(')'))
            .unwrap_or_else(|| panic!("срез не начинается с ( и не кончается ): {s:?}"));
        inner
            .split("),(")
            .map(|pair| {
                let (k, _) = pair
                    .split_once(',')
                    .unwrap_or_else(|| panic!("кортеж без запятой: {pair:?} в {s:?}"));
                k.parse::<usize>().expect("номер кадра")
            })
            .collect()
    }

    #[derive(Clone)]
    struct SplitMockRules {
        limit: usize,
        force_252_frames: Vec<usize>,
        perm_frames: Vec<usize>,
        transient_frames: Vec<usize>,
        too_many_parts_times: usize,
        transient_times: usize,
        always_252_multi: bool,
    }

    impl Default for SplitMockRules {
        fn default() -> Self {
            Self {
                limit: usize::MAX,
                force_252_frames: Vec::new(),
                perm_frames: Vec::new(),
                transient_frames: Vec::new(),
                too_many_parts_times: 0,
                transient_times: 0,
                always_252_multi: false,
            }
        }
    }

    #[derive(Debug, Clone)]
    struct SplitCall {
        batch_id: BatchId,
        token: String,
        query_id: String,
        attempt: u32,
        pin: bool,
        frame_ids: Vec<usize>,
    }

    struct SplitMockEgress {
        rules: Mutex<SplitMockRules>,
        calls: Mutex<Vec<SplitCall>>,
        ok_frames: Mutex<Vec<usize>>,
    }

    impl SplitMockEgress {
        fn new(rules: SplitMockRules) -> Self {
            Self {
                rules: Mutex::new(rules),
                calls: Mutex::new(Vec::new()),
                ok_frames: Mutex::new(Vec::new()),
            }
        }

        fn call_count(&self) -> usize {
            self.calls.lock().unwrap().len()
        }
    }

    impl Egress for SplitMockEgress {
        async fn send(&self, batch: EgressBatch) -> Result<rouse_core::DeliveryAck, EgressError> {
            let mut rules = self.rules.lock().unwrap();
            let s = std::str::from_utf8(&batch.payload).unwrap();
            let frame_ids = parse_values_frames(&batch.payload);
            let mut parts = HashSet::new();
            for pair in s[1..s.len() - 1].split("),(") {
                let p: usize = pair.split_once(',').unwrap().1.parse().unwrap();
                parts.insert(p);
            }
            self.calls.lock().unwrap().push(SplitCall {
                batch_id: batch.metadata.batch_id,
                token: batch.dedup_token.clone(),
                query_id: batch.query_id.clone(),
                attempt: batch.attempt,
                pin: batch.pin_single_insert_block,
                frame_ids: frame_ids.clone(),
            });

            if rules.too_many_parts_times > 0 {
                rules.too_many_parts_times -= 1;
                return Err(EgressError::Backpressure {
                    retry_after: Duration::from_millis(1),
                    reason: "Code: 252. DB::Exception: Too many parts (300 with average size of 1 KiB) in table 'db.parts'".into(),
                });
            }
            if rules.transient_times > 0 {
                rules.transient_times -= 1;
                return Err(EgressError::Transient("mock http timeout".into()));
            }
            let has_force_252 = frame_ids.iter().any(|k| rules.force_252_frames.contains(k));
            if (rules.always_252_multi && frame_ids.len() >= 2)
                || parts.len() > rules.limit
                || has_force_252
            {
                return Err(err_252_partitions());
            }
            if frame_ids.iter().any(|k| rules.perm_frames.contains(k)) {
                return Err(EgressError::Permanent {
                    http_status: Some(400),
                    // Код 20 — generic Permanent вне флагов 16/60 и парсинга: сохраняет проверку
                    // пути Permanent->Fallback в дереве 252 и прочих fallback-тестов.
                    code: Some(20),
                    message: "generic permanent fixture".into(),
                });
            }
            if frame_ids.iter().any(|k| rules.transient_frames.contains(k)) {
                return Err(EgressError::Transient("injected transient outage".into()));
            }
            self.ok_frames.lock().unwrap().extend(&frame_ids);
            Ok(rouse_core::DeliveryAck::delivered(
                batch.metadata.batch_id,
                frame_ids.len() as u64,
            ))
        }
    }

    async fn append_entries(outbox: &InMemoryOutbox, entries: &[OutboxEntry]) {
        for e in entries {
            outbox
                .append(NewOutboxEntry {
                    metadata: e.metadata.clone(),
                    payload: e.payload.clone(),
                    durability: Durability::Relaxed,
                    table_quota: TableQuota::default(),
                    #[cfg(feature = "otel")]
                    trace_context: None,
                    columns: e.columns.clone(),
                    body_kind: e.body_kind,
                })
                .await
                .expect("append в InMemoryOutbox");
        }
    }

    fn test_delivery_config() -> DeliveryConfig {
        DeliveryConfig {
            max_attempts: 3,
            initial_backoff: Duration::from_millis(1),
            max_backoff: Duration::from_millis(2),
            compression: Compression::None,
            ..Default::default()
        }
    }

    fn test_observers<'a>(stats: &'a DeliveryStats) -> DeliveryObservers<'a> {
        DeliveryObservers {
            stats,
            telemetry: None,
        }
    }

    #[test]
    fn split_subset_tokens_are_deterministic_distinct_and_set_addressed() {
        let n = 128usize;
        let entries: Vec<OutboxEntry> = (0..n)
            .map(|k| make_raw_entry(BatchId::from_bytes([(k * 2) as u8; 16]), k as u64 + 1, k, k))
            .collect();
        let cols: Vec<String> = vec!["k".into(), "p".into()];
        let cols_opt = Some(cols.as_slice());

        let subset = &entries[10..30];
        let id_a = split_subset_batch_id(subset, "db.parts", "Values", cols_opt);
        let mut reordered: Vec<OutboxEntry> = subset.iter().rev().cloned().collect();
        reordered.rotate_left(7);
        let id_b = split_subset_batch_id(&reordered, "db.parts", "Values", cols_opt);
        assert_eq!(
            id_a, id_b,
            "токен подкуска не зависит от порядка кадров внутри хеша"
        );
        let mut tokens = HashSet::new();
        let mut query_ids = HashSet::new();
        for attempt in 0..5 {
            let b = EgressBatch::new(
                {
                    let mut m = subset[0].metadata.clone();
                    m.batch_id = id_a;
                    m
                },
                Bytes::from_static(b"payload"),
                attempt,
                EgressTarget::DirectHttp,
            );
            tokens.insert(b.dedup_token);
            query_ids.insert(b.query_id);
        }
        assert_eq!(tokens.len(), 1, "retry подкуска сохраняет токен");
        assert_eq!(query_ids.len(), 5, "каждый retry имеет новый query_id");

        let single = split_subset_batch_id(&entries[7..8], "db.parts", "Values", cols_opt);
        assert_eq!(single, entries[7].metadata.batch_id);
        assert_eq!(
            single.dedup_token(),
            entries[7].metadata.batch_id.dedup_token()
        );

        let original_tokens: HashSet<String> = entries
            .iter()
            .map(|e| e.metadata.batch_id.dedup_token())
            .collect();
        let mut all_multi_tokens = HashSet::new();
        let mut state = 0x9E3779B97F4A7C15u64;
        for _ in 0..10_000 {
            let mut next_rand = || {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                state
            };
            let a_start = (next_rand() as usize) % n;
            let a_len = 1 + (next_rand() as usize) % 16;
            let a_end = (a_start + a_len).min(n);
            let b_start = (next_rand() as usize) % n;
            let b_end = (b_start + 5).min(n);
            if a_start >= a_end || b_start >= b_end {
                continue;
            }
            let ta =
                split_subset_batch_id(&entries[a_start..a_end], "db.parts", "Values", cols_opt);
            let tb =
                split_subset_batch_id(&entries[b_start..b_end], "db.parts", "Values", cols_opt);
            if a_start != b_start || a_end != b_end {
                assert_ne!(ta.dedup_token(), tb.dedup_token());
            }
            let t_sub = ta.dedup_token();
            if a_end - a_start >= 2 {
                assert!(!original_tokens.contains(&t_sub));
                all_multi_tokens.insert(t_sub);
            }
        }
        assert!(all_multi_tokens.len() > 1_000);
    }

    struct ScenarioResult {
        completion_kind: &'static str,
        all_ids: Vec<BatchId>,
        progress_resolved: Vec<BatchId>,
        pending_ids_after: HashSet<BatchId>,
        fallback_after: Vec<BatchId>,
        reread_from_zero: Vec<BatchId>,
        cursor_after: u64,
        stranded_after: HashSet<BatchId>,
        ok_frames: Vec<usize>,
        node_sends: usize,
        max_interval_depth: usize,
        root_call_count: usize,
        min_unresolved_sequence: u64,
        tokens_used: Vec<String>,
        query_ids: HashSet<String>,
        root_attempts: Vec<u32>,
    }

    async fn run_deliver_merged_scenario(
        part_of_frame: &[usize],
        rules: SplitMockRules,
        cfg: DeliveryConfig,
    ) -> ScenarioResult {
        let n = part_of_frame.len();
        let outbox = Arc::new(InMemoryOutbox::new(64 << 20));
        let entries: Vec<OutboxEntry> = (0..n)
            .map(|k| make_raw_entry(BatchId::new(), k as u64 + 1, k, part_of_frame[k]))
            .collect();
        append_entries(&outbox, &entries).await;
        let data = encode_values_group(&entries);
        let root_id = data.metadata.batch_id;
        let mock = Arc::new(SplitMockEgress::new(rules));
        let cancel = CancellationToken::new();
        let stats = DeliveryStats::default();
        let mut split_out = None;
        let completion = deliver_unit(
            &*outbox,
            &*mock,
            None,
            DeliverUnitBatch {
                entries: &entries,
                pre_encoded: Some(data),
                is_merged: true,
            },
            &cfg,
            &cancel,
            test_observers(&stats),
            &mut split_out,
        )
        .await;

        let all_ids: Vec<BatchId> = entries.iter().map(|e| e.metadata.batch_id).collect();
        let (progress_resolved, progress_unresolved, min_seq) = match split_out {
            Some(p) => (p.resolved_ids, p.unresolved_ids, p.min_unresolved_sequence),
            None if matches!(completion, UnitCompletion::Delivered) => {
                (all_ids.clone(), Vec::new(), u64::MAX)
            }
            None => (Vec::new(), all_ids.clone(), entries[0].sequence),
        };
        let completion_kind = match &completion {
            UnitCompletion::Delivered => "delivered",
            UnitCompletion::Fallback(_) => "fallback",
            UnitCompletion::Pending { .. } => "pending",
            UnitCompletion::Dlq => "dlq",
            UnitCompletion::Cancelled => "cancelled",
            UnitCompletion::OutboxRetry => "outbox_retry",
            UnitCompletion::Stopped => "stopped",
        };

        // Полный проход учёта задачи в run_coalescing: resolved_ids вычитаются pre-step'ом.
        let mut cursor = rouse_store::OutboxCursor {
            from_sequence: (n as u64).saturating_add(100),
        };
        let mut pending_ids: HashSet<BatchId> =
            entries.iter().map(|e| e.metadata.batch_id).collect();
        let mut task_units = HashMap::new();
        let mut active = 1usize;
        let mut reread = PendingReread::default();
        let mut fallback_queue = VecDeque::new();
        let done_handle = tokio::spawn(async {});
        let done_tid = done_handle.id();
        done_handle.await.unwrap();
        on_unit_task_finished(
            &mut cursor,
            &mut pending_ids,
            &mut task_units,
            &mut active,
            &mut reread,
            &mut fallback_queue,
            Some(Ok((
                done_tid,
                (
                    progress_unresolved.clone(),
                    progress_resolved.clone(),
                    min_seq,
                    completion,
                ),
            ))),
        );
        let reread_from_zero = outbox
            .read(
                rouse_store::OutboxCursor { from_sequence: 0 },
                ReadLimits {
                    max_entries: 10_000,
                    max_bytes: 1 << 24,
                },
            )
            .await
            .unwrap()
            .into_iter()
            .map(|e| e.metadata.batch_id)
            .collect::<Vec<_>>();

        let calls = mock.calls.lock().unwrap().clone();
        let mut intervals: Vec<(usize, usize)> = calls
            .iter()
            .map(|c| {
                let lo = *c.frame_ids.iter().min().unwrap();
                let hi = *c.frame_ids.iter().max().unwrap();
                assert_eq!(
                    hi - lo + 1,
                    c.frame_ids.len(),
                    "узел — непрерывный диапазон индексов кадров"
                );
                (lo, hi + 1)
            })
            .collect();
        intervals.sort_unstable();
        intervals.dedup();
        let mut max_depth = 0usize;
        for k in 0..n {
            let depth = intervals
                .iter()
                .filter(|(lo, hi)| *lo <= k && k < *hi)
                .count();
            max_depth = max_depth.max(depth);
        }
        let root_call_count = calls.iter().filter(|c| c.batch_id == root_id).count();
        let root_attempts: Vec<u32> = calls
            .iter()
            .filter(|c| c.batch_id == root_id)
            .map(|c| c.attempt)
            .collect();
        assert!(
            calls.iter().all(|c| c.pin),
            "каждый INSERT в дереве пинит один блок"
        );

        ScenarioResult {
            completion_kind,
            all_ids,
            progress_resolved,
            pending_ids_after: pending_ids,
            fallback_after: fallback_queue.iter().map(|e| e.metadata.batch_id).collect(),
            reread_from_zero,
            cursor_after: cursor.from_sequence,
            stranded_after: reread.stranded.keys().copied().collect(),
            ok_frames: mock.ok_frames.lock().unwrap().clone(),
            node_sends: calls.len(),
            max_interval_depth: max_depth,
            root_call_count,
            min_unresolved_sequence: min_seq,
            tokens_used: calls.iter().map(|c| c.token.clone()).collect(),
            query_ids: calls.iter().map(|c| c.query_id.clone()).collect(),
            root_attempts,
        }
    }

    #[test]
    fn prop_split_tree_covers_every_frame_once_with_wal_and_fallback_consistency() {
        let strategy = (
            proptest::collection::vec(0usize..200, 2..80usize),
            1usize..40,
            proptest::option::of(0usize..79),
        );
        let config = proptest::test_runner::Config {
            cases: 96,
            failure_persistence: None,
            ..Default::default()
        };
        let mut runner = proptest::test_runner::TestRunner::new(config);
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        runner
            .run(&strategy, |(part_ids, limit_raw, perm_seed)| {
                let n = part_ids.len();
                let limit = limit_raw.max(1);
                let mut rules = SplitMockRules {
                    limit,
                    ..Default::default()
                };
                if let Some(seed) = perm_seed {
                    rules.perm_frames.push(seed % n);
                }
                let cfg = test_delivery_config();
                let r = rt.block_on(run_deliver_merged_scenario(&part_ids, rules, cfg));

                // Множества кадров не пересекаются: Delivered в WAL == ровно принятым мок-CH кадрам.
                let ok_set: HashSet<usize> = r.ok_frames.iter().copied().collect();
                assert_eq!(
                    ok_set.len(),
                    r.ok_frames.len(),
                    "ни один кадр не вставлен дважды"
                );
                let ok_batch_ids: HashSet<BatchId> = ok_set.iter().map(|&k| r.all_ids[k]).collect();
                let resolved_set: HashSet<BatchId> = r.progress_resolved.iter().copied().collect();
                assert_eq!(
                    resolved_set, ok_batch_ids,
                    "кадры, помеченные Delivered в WAL, в точности равны вставленным в CH"
                );

                // При limit >= 1, N < 80 и отсутствии транспортных ошибок завершается дерево
                // (Delivered при полном успехе или Fallback с остатком poison-кадров).
                assert!(r.completion_kind == "delivered" || r.completion_kind == "fallback");
                assert!(
                    r.reread_from_zero
                        .iter()
                        .all(|id| !resolved_set.contains(id))
                );
                let fallback_set: HashSet<BatchId> = r.fallback_after.iter().copied().collect();
                assert_eq!(fallback_set.len(), r.fallback_after.len());
                assert!(resolved_set.is_disjoint(&fallback_set));
                assert_eq!(resolved_set.len() + fallback_set.len(), n);

                // Каждый исходный кадр входит ровно в одно из множеств: вставленный лист или Fallback.
                let mut union_ids: HashSet<BatchId> = resolved_set.clone();
                union_ids.extend(fallback_set.iter().copied());
                assert_eq!(
                    union_ids,
                    r.all_ids.iter().copied().collect::<HashSet<_>>(),
                    "Resolved ∪ Unresolved(Fallback) = все исходные кадры"
                );
                assert_eq!(r.reread_from_zero.len(), fallback_set.len());
                assert_eq!(
                    r.reread_from_zero.iter().collect::<HashSet<_>>(),
                    fallback_set.iter().collect(),
                    "Outbox.read возвращает ровно кадры, оставшиеся в fallback"
                );
                assert_eq!(
                    r.pending_ids_after.iter().collect::<HashSet<_>>(),
                    fallback_set.iter().collect(),
                    "pending_ids содержит только id кадров в fallback_queue (нет утечек)"
                );
                if r.completion_kind == "delivered" {
                    assert!(fallback_set.is_empty());
                    assert_eq!(ok_set.len(), n);
                    assert!(r.reread_from_zero.is_empty());
                    assert!(r.pending_ids_after.is_empty());
                } else if let Some(seed) = perm_seed {
                    let poison_id = r.all_ids[seed % n];
                    assert!(fallback_set.contains(&poison_id));
                    assert!(!ok_batch_ids.contains(&poison_id));
                }

                assert_eq!(
                    r.root_call_count, 1,
                    "корень не повторяется тем же составом"
                );
                let ceil_log2 = usize::BITS as usize - (n - 1).leading_zeros() as usize;
                assert!(
                    r.max_interval_depth <= ceil_log2 + 1,
                    "глубина {} <= ceil(log2 N) + 1 ({}) при N={}",
                    r.max_interval_depth,
                    ceil_log2 + 1,
                    n
                );
                assert!(
                    r.node_sends < 2 * n,
                    "HTTP отправок узлов {} < 2N ({})",
                    r.node_sends,
                    2 * n
                );
                Ok(())
            })
            .expect("proptest партиционного дробления");
    }

    #[tokio::test]
    async fn split_budget_exhaustion_keeps_resolved_leaves_out_of_fallback() {
        // N=32, limit=8: левое поддерево из 2 листьев по 8 кадров успевает, затем бюджет
        // неудачных узлов (max_failed_nodes=3 включая корень) исчерпывается — правая часть
        // целиком уходит в Fallback один раз, левая уже Delivered и не повторяется.
        let n = 32usize;
        let outbox = Arc::new(InMemoryOutbox::new(64 << 20));
        let entries: Vec<OutboxEntry> = (0..n)
            .map(|k| make_raw_entry(BatchId::new(), k as u64 + 1, k, k))
            .collect();
        append_entries(&outbox, &entries).await;
        let data = encode_values_group(&entries);
        let root_body = data.payload.clone();
        let layout = data.split_layout.expect("split layout");
        let cfg = test_delivery_config();
        let cancel = CancellationToken::new();
        let stats = DeliveryStats::default();
        let mock = SplitMockEgress::new(SplitMockRules {
            limit: 8,
            ..Default::default()
        });
        let delivery = otel_span!(
            OtelSpanKind::Internal,
            "rouse.delivery",
            Option::<&rouse_core::TraceContext>::None
        );
        let outcome = run_split_tree(
            &*outbox,
            &mock,
            None,
            None,
            SplitTreeInput {
                entries: &entries,
                root_body,
                layout,
                base_metadata: &data.metadata,
                columns: data.columns.clone(),
                insert_format: data.insert_format,
                max_failed_nodes: 3,
            },
            &cfg,
            &cancel,
            test_observers(&stats),
            &delivery,
        )
        .await;

        assert!(matches!(outcome.completion, UnitCompletion::Fallback(_)));
        assert_eq!(
            mock.call_count(),
            4,
            "в дереве отправлено ровно 2 неудачных узла + 2 успешных листа, после failed_nodes=3 остановка"
        );
        assert_eq!(
            outcome.progress.resolved_ids,
            entries[0..16]
                .iter()
                .map(|e| e.metadata.batch_id)
                .collect::<Vec<_>>()
        );
        let unresolved_ids: HashSet<BatchId> =
            outcome.progress.unresolved_ids.iter().copied().collect();
        assert_eq!(unresolved_ids.len(), 16);
        assert!(
            unresolved_ids.is_disjoint(
                &outcome
                    .progress
                    .resolved_ids
                    .iter()
                    .copied()
                    .collect::<HashSet<_>>()
            )
        );
        if let UnitCompletion::Fallback(rem) = &outcome.completion {
            let rem_ids: Vec<BatchId> = rem.iter().map(|e| e.metadata.batch_id).collect();
            assert_eq!(
                rem_ids,
                entries[16..32]
                    .iter()
                    .map(|e| e.metadata.batch_id)
                    .collect::<Vec<_>>(),
                "Fallback содержит ровно нерешённые правые 16 кадров в исходном порядке"
            );
            assert!(rem_ids.iter().all(|id| unresolved_ids.contains(id)));
        }
        // Все 16 кадров левого поддерева уже Delivered в WAL и не читаются повторно.
        let pending_in_wal = outbox
            .read(
                rouse_store::OutboxCursor { from_sequence: 0 },
                ReadLimits {
                    max_entries: 1000,
                    max_bytes: 1 << 24,
                },
            )
            .await
            .unwrap();
        assert_eq!(pending_in_wal.len(), 16);
        assert!(
            pending_in_wal
                .iter()
                .all(|e| unresolved_ids.contains(&e.metadata.batch_id))
        );
        let ok_frames = mock.ok_frames.lock().unwrap().clone();
        assert_eq!(
            ok_frames.len(),
            16,
            "каждый кадр левых листьев вставлен в CH ровно 1 раз"
        );
        assert!(ok_frames.iter().all(|k| *k < 16));
    }

    #[tokio::test]
    async fn split_left_delivered_right_transient_exhausted_pending_reads_only_right() {
        let part_of_frame: Vec<usize> = (0..8).collect();
        let mut cfg = test_delivery_config();
        cfg.max_attempts = 3;
        let r = run_deliver_merged_scenario(
            &part_of_frame,
            SplitMockRules {
                limit: 4,
                transient_frames: vec![4, 5, 6, 7],
                ..Default::default()
            },
            cfg,
        )
        .await;

        assert_eq!(r.completion_kind, "pending");
        assert_eq!(
            r.progress_resolved,
            r.all_ids[0..4].to_vec(),
            "левая половина инкрементально подтверждена Delivered"
        );
        assert!(
            r.fallback_after.is_empty(),
            "transient-остаток не уходит в fallback_queue"
        );
        assert!(
            r.pending_ids_after.is_empty(),
            "Pending снимает unresolved из pending_ids"
        );
        let right_set: HashSet<BatchId> = r.all_ids[4..8].iter().copied().collect();
        assert_eq!(
            r.stranded_after, right_set,
            "reread.stranded содержит только правые кадры"
        );
        assert_eq!(
            r.reread_from_zero.iter().copied().collect::<HashSet<_>>(),
            right_set,
            "Outbox.read возвращает только недоставленный правый остаток (левый Delivered пропускается)"
        );
        assert_eq!(
            r.cursor_after, 5,
            "курсор откатился на min sequence правого остатка"
        );
        assert_eq!(
            r.min_unresolved_sequence, 5,
            "min sequence нерешённых кадров = sequence кадра 4"
        );
        let mut ok_sorted = r.ok_frames.clone();
        ok_sorted.sort_unstable();
        assert_eq!(
            ok_sorted,
            vec![0, 1, 2, 3],
            "CH успешно получил только левые кадры и по 1 разу"
        );
    }

    #[tokio::test]
    async fn split_left_delivered_right_permanent_fallback_only_right_and_no_left_resend() {
        let n = 8usize;
        let outbox = Arc::new(InMemoryOutbox::new(64 << 20));
        let entries: Vec<OutboxEntry> = (0..n)
            .map(|k| make_raw_entry(BatchId::new(), k as u64 + 1, k, k))
            .collect();
        append_entries(&outbox, &entries).await;
        let data = encode_values_group(&entries);
        let mock = Arc::new(SplitMockEgress::new(SplitMockRules {
            limit: 4,
            perm_frames: vec![4],
            ..Default::default()
        }));
        let cfg = test_delivery_config();
        let cancel = CancellationToken::new();
        let stats = DeliveryStats::default();
        let mut split_out = None;
        let completion = deliver_unit(
            &*outbox,
            &*mock,
            None,
            DeliverUnitBatch {
                entries: &entries,
                pre_encoded: Some(data),
                is_merged: true,
            },
            &cfg,
            &cancel,
            test_observers(&stats),
            &mut split_out,
        )
        .await;
        let progress = split_out.expect("частичный прогресс записан");
        let UnitCompletion::Fallback(rem) = completion else {
            panic!("ожидался Fallback, получено {completion:?}");
        };
        let rem_ids: Vec<BatchId> = rem.iter().map(|e| e.metadata.batch_id).collect();
        assert_eq!(
            rem_ids,
            entries[4..8]
                .iter()
                .map(|e| e.metadata.batch_id)
                .collect::<Vec<_>>(),
            "Fallback содержит только правый остаток"
        );
        assert_eq!(
            progress.resolved_ids,
            entries[0..4]
                .iter()
                .map(|e| e.metadata.batch_id)
                .collect::<Vec<_>>()
        );

        let mut cursor2 = rouse_store::OutboxCursor { from_sequence: 100 };
        let mut pending_ids2: HashSet<BatchId> =
            entries.iter().map(|e| e.metadata.batch_id).collect();
        let mut reread = PendingReread::default();
        let mut task_units = HashMap::new();
        let mut active = 1usize;
        let mut fallback_queue2 = VecDeque::new();
        let h = tokio::spawn(async {});
        let tid = h.id();
        h.await.unwrap();
        on_unit_task_finished(
            &mut cursor2,
            &mut pending_ids2,
            &mut task_units,
            &mut active,
            &mut reread,
            &mut fallback_queue2,
            Some(Ok((
                tid,
                (
                    progress.unresolved_ids.clone(),
                    progress.resolved_ids.clone(),
                    progress.min_unresolved_sequence,
                    UnitCompletion::Fallback(rem.clone()),
                ),
            ))),
        );
        let expected_right_ids: HashSet<BatchId> =
            entries[4..8].iter().map(|e| e.metadata.batch_id).collect();
        assert_eq!(
            pending_ids2, expected_right_ids,
            "после pre-step resolved удалены из pending_ids, остались только id правого fallback"
        );
        assert_eq!(fallback_queue2.len(), 4);

        // Дофлашиваем fallback одиночным путём (как run_coalescing делает через UnitJob::Single).
        mock.rules.lock().unwrap().perm_frames.clear();
        for entry in fallback_queue2 {
            let mut entry_split = None;
            let one = deliver_unit(
                &*outbox,
                &*mock,
                None,
                DeliverUnitBatch {
                    entries: std::slice::from_ref(&entry),
                    pre_encoded: None,
                    is_merged: false,
                },
                &cfg,
                &cancel,
                test_observers(&stats),
                &mut entry_split,
            )
            .await;
            assert!(matches!(one, UnitCompletion::Delivered));
            pending_ids2.remove(&entry.metadata.batch_id);
        }
        assert!(pending_ids2.is_empty());
        assert_eq!(outbox.checkpoint().await.unwrap().pending_count, 0);

        // Левые кадры 0..4 присутствуют только в двух вызовах: корне и левом листе (ни одной повторной отправки).
        let left_resend_calls = mock
            .calls
            .lock()
            .unwrap()
            .iter()
            .filter(|c| {
                c.frame_ids.iter().any(|k| *k < 4)
                    && !(c.frame_ids.len() == n) // корень
                    && !(c.frame_ids.len() == 4 && c.frame_ids[0] == 0) // левый лист
            })
            .count();
        assert_eq!(
            left_resend_calls, 0,
            "кадры левого листа ни разу не отправлены в Egress повторно"
        );
        let mut all_ok = mock.ok_frames.lock().unwrap().clone();
        all_ok.sort_unstable();
        assert_eq!(
            all_ok,
            (0..8).collect::<Vec<usize>>(),
            "все 8 кадров в итоге в CH по 1 разу"
        );
    }

    struct PanicRightAfterLeftEgress {
        left_done: AtomicU64,
        panicked: AtomicU64,
        left_resent: std::sync::atomic::AtomicBool,
        accepted: Mutex<Vec<usize>>,
    }

    impl Egress for PanicRightAfterLeftEgress {
        async fn send(&self, batch: EgressBatch) -> Result<rouse_core::DeliveryAck, EgressError> {
            let frame_ids = parse_values_frames(&batch.payload);
            let left_done = self.left_done.load(Ordering::SeqCst) == 1;
            if left_done && frame_ids.iter().any(|k| *k < 4) {
                self.left_resent.store(true, Ordering::SeqCst);
            }
            if !left_done && frame_ids.iter().any(|k| *k >= 4) {
                return Err(err_252_partitions());
            }
            if left_done {
                if self.panicked.swap(1, Ordering::SeqCst) == 0 {
                    panic!("injected right subtree panic");
                }
                self.accepted.lock().unwrap().extend(&frame_ids);
                return Ok(rouse_core::DeliveryAck::delivered(
                    batch.metadata.batch_id,
                    frame_ids.len() as u64,
                ));
            }
            self.accepted.lock().unwrap().extend(&frame_ids);
            self.left_done.store(1, Ordering::SeqCst);
            Ok(rouse_core::DeliveryAck::delivered(
                batch.metadata.batch_id,
                frame_ids.len() as u64,
            ))
        }
    }

    #[tokio::test]
    async fn split_panic_after_left_ack_does_not_redeliver_left_from_wal() {
        let outbox = Arc::new(InMemoryOutbox::new(64 << 20));
        let entries: Vec<OutboxEntry> = (0..8)
            .map(|k| make_raw_entry(BatchId::new(), k as u64 + 1, k, k))
            .collect();
        append_entries(&outbox, &entries).await;

        let mock = Arc::new(PanicRightAfterLeftEgress {
            left_done: AtomicU64::new(0),
            panicked: AtomicU64::new(0),
            left_resent: std::sync::atomic::AtomicBool::new(false),
            accepted: Mutex::new(Vec::new()),
        });
        let cancel = CancellationToken::new();
        let loop_ = DeliveryLoop::new(
            outbox.clone(),
            mock.clone(),
            DeliveryConfig {
                max_concurrency: 1,
                initial_backoff: Duration::from_millis(2),
                max_backoff: Duration::from_millis(5),
                idle_poll_interval: Duration::from_millis(2),
                compression: Compression::None,
                ..Default::default()
            },
            cancel.clone(),
        )
        .unwrap()
        .with_coalesce(crate::config::BatchingConfig {
            enabled: true,
            max_rows: 8,
            max_wait_ms: 25,
            ..Default::default()
        });
        let stats = loop_.stats();
        let handle = tokio::spawn(loop_.run());
        for _ in 0..400 {
            if stats.delivered() == 8 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        cancel.cancel();
        handle.await.unwrap();

        assert_eq!(
            stats.delivered(),
            8,
            "4 левых листом + 4 правых после перечитывания"
        );
        assert_eq!(stats.dlq(), 0);
        assert!(
            !mock.left_resent.load(Ordering::SeqCst),
            "ни один кадр левого листа НЕ отправлен повторно после его подтверждения в WAL"
        );
        let mut accepted = mock.accepted.lock().unwrap().clone();
        accepted.sort_unstable();
        assert_eq!(
            accepted,
            (0..8).collect::<Vec<usize>>(),
            "мок-CH принял каждый из 8 кадров ровно один раз (нет дублей при панике правой ветви)"
        );
        assert_eq!(outbox.checkpoint().await.unwrap().pending_count, 0);
        assert!(
            outbox
                .read(
                    rouse_store::OutboxCursor { from_sequence: 0 },
                    ReadLimits {
                        max_entries: 100,
                        max_bytes: 1 << 20
                    }
                )
                .await
                .unwrap()
                .is_empty(),
            "Outbox.read не возвращает уже доставленные кадры"
        );
    }

    #[tokio::test]
    async fn split_single_oversized_partition_frame_hits_dlq_once_via_single_fallback() {
        let outbox = Arc::new(InMemoryOutbox::new(64 << 20));
        let entries: Vec<OutboxEntry> = (0..8)
            .map(|k| make_raw_entry(BatchId::new(), k as u64 + 1, k, k))
            .collect();
        append_entries(&outbox, &entries).await;
        let mock = Arc::new(SplitMockEgress::new(SplitMockRules {
            limit: 4,
            force_252_frames: vec![3],
            ..Default::default()
        }));
        let cancel = CancellationToken::new();
        let loop_ = DeliveryLoop::new(
            outbox.clone(),
            mock.clone(),
            DeliveryConfig {
                max_concurrency: 2,
                initial_backoff: Duration::from_millis(2),
                max_backoff: Duration::from_millis(5),
                idle_poll_interval: Duration::from_millis(2),
                compression: Compression::None,
                ..Default::default()
            },
            cancel.clone(),
        )
        .unwrap()
        .with_coalesce(crate::config::BatchingConfig {
            enabled: true,
            max_rows: 8,
            max_wait_ms: 25,
            ..Default::default()
        });
        let stats = loop_.stats();
        let handle = tokio::spawn(loop_.run());
        for _ in 0..400 {
            if stats.dlq() == 1 && stats.delivered() == 7 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        cancel.cancel();
        handle.await.unwrap();

        assert_eq!(stats.delivered(), 7);
        assert_eq!(stats.dlq(), 1);
        assert_eq!(
            stats.retries(),
            0,
            "252 partitions никогда не идёт в retry_or_stop"
        );
        assert_eq!(outbox.checkpoint().await.unwrap().pending_count, 0);
        let dlq = outbox.dlq_entries().unwrap();
        assert_eq!(dlq.len(), 1);
        assert_eq!(dlq[0].reason.clickhouse_code, Some(252));
        let mut ok = mock.ok_frames.lock().unwrap().clone();
        ok.sort_unstable();
        assert_eq!(ok, vec![0, 1, 2, 4, 5, 6, 7]);
        let single_frame3_calls = mock
            .calls
            .lock()
            .unwrap()
            .iter()
            .filter(|c| c.frame_ids == vec![3])
            .count();
        assert_eq!(
            single_frame3_calls, 2,
            "1 раз как лист дерева (не разделился, не DLQ внутри дерева) и 1 раз в одиночном fallback перед DLQ"
        );
    }

    struct StreamAckMockEgress {
        code: Option<u32>,
        message: &'static str,
        status: AckStatus,
        failures: AtomicU64,
        seen: AtomicU64,
    }

    impl Egress for StreamAckMockEgress {
        async fn send(&self, batch: EgressBatch) -> Result<rouse_core::DeliveryAck, EgressError> {
            self.seen.fetch_add(1, Ordering::Relaxed);
            if self.failures.load(Ordering::Relaxed) > 0 {
                self.failures.fetch_sub(1, Ordering::Relaxed);
                return Ok(rouse_core::DeliveryAck {
                    batch_id: batch.metadata.batch_id,
                    status: self.status,
                    rows_written: 0,
                    http_status: Some(if self.status == AckStatus::Permanent {
                        400
                    } else {
                        500
                    }),
                    clickhouse_code: self.code,
                    message: self.message.to_owned(),
                });
            }
            Ok(rouse_core::DeliveryAck::delivered(
                batch.metadata.batch_id,
                1,
            ))
        }
    }

    #[tokio::test]
    async fn edge_stream_ok_ack_codes_route_to_deferred_retry_or_value_drop() {
        // Отложенный ретрай (Pending) для 242, Max query size, generic Retryable и для 60 при drop_missing_table=false.
        for (code, msg, status, drop_table) in [
            (
                Some(60u32),
                "Table does not exist",
                AckStatus::Permanent,
                false,
            ),
            (
                Some(242u32),
                "Table is in readonly mode",
                AckStatus::Permanent,
                true,
            ),
            (
                Some(62u32),
                "Code: 62. DB::Exception: Max query size exceeded",
                AckStatus::Permanent,
                true,
            ),
            (None, "retryable transport", AckStatus::Retryable, true),
        ] {
            let outbox = InMemoryOutbox::new(1 << 20);
            let id = BatchId::new();
            append_test_entry(&outbox, id).await;
            let egress = StreamAckMockEgress {
                code,
                message: msg,
                status,
                failures: AtomicU64::new(u64::MAX - 1),
                seen: AtomicU64::new(0),
            };
            let cancel = CancellationToken::new();
            let stats = DeliveryStats::default();
            let telemetry = Telemetry::new();
            let observers = DeliveryObservers {
                stats: &stats,
                telemetry: Some(&telemetry),
            };
            let entries = outbox
                .read(
                    rouse_store::OutboxCursor::default(),
                    ReadLimits {
                        max_entries: 1,
                        max_bytes: 1 << 20,
                    },
                )
                .await
                .unwrap();
            let mut split_out = None;
            let dcfg = DeliveryConfig {
                drop_missing_table: drop_table,
                ..Default::default()
            };
            let c = deliver_unit(
                &outbox,
                &egress,
                None,
                DeliverUnitBatch {
                    entries: &entries,
                    pre_encoded: None,
                    is_merged: false,
                },
                &dcfg,
                &cancel,
                observers,
                &mut split_out,
            )
            .await;
            assert!(
                matches!(c, UnitCompletion::Pending { .. }),
                "code {code:?} status {status:?} -> Pending, получено {c:?}"
            );
            assert_eq!(
                egress.seen.load(Ordering::Relaxed),
                1,
                "ровно 1 попытка внутри задачи без сна"
            );
            assert_eq!(outbox.checkpoint().await.unwrap().pending_count, 1);
            assert_eq!(outbox.checkpoint().await.unwrap().dlq_count, 0);
            assert_eq!(telemetry.delivery_dropped(ValueDropReason::UnknownTable), 0);
        }

        // Дефолтные флаги (true): 60 и 16 из Ok(Ack) стрима Edge (в т.ч. 16 по числовому коду на любом status) -> выброс без DLQ/ретрая.
        for (code, status, reason) in [
            (
                Some(60u32),
                AckStatus::Permanent,
                ValueDropReason::UnknownTable,
            ),
            (
                Some(60u32),
                AckStatus::Retryable,
                ValueDropReason::UnknownTable,
            ),
            (
                Some(16u32),
                AckStatus::Permanent,
                ValueDropReason::UnknownColumn,
            ),
        ] {
            let outbox = InMemoryOutbox::new(1 << 20);
            let id = BatchId::new();
            append_test_entry(&outbox, id).await;
            let egress = StreamAckMockEgress {
                code,
                message: "missing schema object",
                status,
                failures: AtomicU64::new(10),
                seen: AtomicU64::new(0),
            };
            let cancel = CancellationToken::new();
            let stats = DeliveryStats::default();
            let telemetry = Telemetry::new();
            let observers = DeliveryObservers {
                stats: &stats,
                telemetry: Some(&telemetry),
            };
            let entries = outbox
                .read(
                    rouse_store::OutboxCursor::default(),
                    ReadLimits {
                        max_entries: 1,
                        max_bytes: 1 << 20,
                    },
                )
                .await
                .unwrap();
            let mut split_out = None;
            let c = deliver_unit(
                &outbox,
                &egress,
                None,
                DeliverUnitBatch {
                    entries: &entries,
                    pre_encoded: None,
                    is_merged: false,
                },
                &DeliveryConfig::default(),
                &cancel,
                observers,
                &mut split_out,
            )
            .await;
            assert!(
                matches!(c, UnitCompletion::Delivered),
                "drop single -> Delivered completion учёта"
            );
            assert_eq!(
                egress.seen.load(Ordering::Relaxed),
                1,
                "1 INSERT попытка и ни одного повтора"
            );
            assert_eq!(outbox.checkpoint().await.unwrap().pending_count, 0);
            assert_eq!(outbox.checkpoint().await.unwrap().dlq_count, 0);
            assert_eq!(telemetry.delivery_dropped(reason), 1);
        }

        // code 32 от стрима Edge -> выброс одиночного мусора (не влияется флагами 60/16).
        for status in [AckStatus::Permanent, AckStatus::Retryable] {
            let outbox = InMemoryOutbox::new(1 << 20);
            let id = BatchId::new();
            append_test_entry(&outbox, id).await;
            let egress = StreamAckMockEgress {
                code: Some(32),
                message: "Attempt to read after EOF",
                status,
                failures: AtomicU64::new(5),
                seen: AtomicU64::new(0),
            };
            let cancel = CancellationToken::new();
            let stats = DeliveryStats::default();
            let telemetry = Telemetry::new();
            let observers = DeliveryObservers {
                stats: &stats,
                telemetry: Some(&telemetry),
            };
            let entries = outbox
                .read(
                    rouse_store::OutboxCursor::default(),
                    ReadLimits {
                        max_entries: 1,
                        max_bytes: 1 << 20,
                    },
                )
                .await
                .unwrap();
            let mut split_out = None;
            let c = deliver_unit(
                &outbox,
                &egress,
                None,
                DeliverUnitBatch {
                    entries: &entries,
                    pre_encoded: None,
                    is_merged: false,
                },
                &DeliveryConfig::default(),
                &cancel,
                observers,
                &mut split_out,
            )
            .await;
            assert!(matches!(c, UnitCompletion::Delivered));
            assert_eq!(egress.seen.load(Ordering::Relaxed), 1);
            assert_eq!(outbox.checkpoint().await.unwrap().pending_count, 0);
            assert_eq!(outbox.checkpoint().await.unwrap().dlq_count, 0);
            assert_eq!(
                telemetry.delivery_dropped(ValueDropReason::TruncatedBinary),
                1
            );
        }
    }

    #[test]
    fn drop_missing_flags_serde_defaults_and_with_coalesce_propagation() {
        use crate::config::BatchingConfig;
        // Дефолты serde без ключей (TOML и YAML): оба true.
        let b_toml_def: BatchingConfig = toml::from_str("").unwrap();
        assert!(b_toml_def.drop_missing_table && b_toml_def.drop_missing_column);
        let b_yaml_def: BatchingConfig = serde_yaml::from_str("{}").unwrap();
        assert!(b_yaml_def.drop_missing_table && b_yaml_def.drop_missing_column);
        assert!(
            BatchingConfig::default().drop_missing_table
                && BatchingConfig::default().drop_missing_column
        );
        assert!(
            DeliveryConfig::default().drop_missing_table
                && DeliveryConfig::default().drop_missing_column
        );

        let b_toml_false: BatchingConfig =
            toml::from_str("drop_missing_table = false\ndrop_missing_column = false\n").unwrap();
        assert!(!b_toml_false.drop_missing_table && !b_toml_false.drop_missing_column);
        let b_yaml_false: BatchingConfig =
            serde_yaml::from_str("drop_missing_table: false\ndrop_missing_column: false\n")
                .unwrap();
        assert!(!b_yaml_false.drop_missing_table && !b_yaml_false.drop_missing_column);
        // Односторонние комбинации.
        let b_only_col: BatchingConfig = toml::from_str("drop_missing_column = false\n").unwrap();
        assert!(b_only_col.drop_missing_table && !b_only_col.drop_missing_column);

        let outbox = Arc::new(InMemoryOutbox::new(1 << 20));
        let cancel = CancellationToken::new();
        let loop_ = DeliveryLoop::new(
            outbox,
            Arc::new(MockEgress::default()),
            DeliveryConfig::default(),
            cancel,
        )
        .unwrap();
        assert!(loop_.config.drop_missing_table && loop_.config.drop_missing_column);
        let loop_false = loop_.with_coalesce(b_toml_false);
        assert!(!loop_false.config.drop_missing_table && !loop_false.config.drop_missing_column);
        assert!(!loop_false.coalesce_config.drop_missing_table);
        let loop_mixed = loop_false.with_coalesce(b_only_col);
        assert!(loop_mixed.config.drop_missing_table && !loop_mixed.config.drop_missing_column);
        let loop_def_again = loop_mixed.with_coalesce(BatchingConfig::default());
        assert!(
            loop_def_again.config.drop_missing_table && loop_def_again.config.drop_missing_column
        );
    }

    #[tokio::test]
    async fn outbox_retry_clears_queued_stranded_due_for_immediate_reread() {
        let now = TokioInstant::now();
        // 1) Прямой путь on_task_finished: F в pending_ids, due/stranded с queued=true, пришёл OutboxRetry.
        {
            let f = BatchId::new();
            let mut reread = PendingReread::default();
            reread.add_stranded(f, 7, Some(Duration::from_secs(20)));
            reread.prepare(now, Duration::from_millis(20), Duration::from_secs(5));
            // Кадр дозрел и взят в работу -> queued=true, добавлен в pending_ids задачей.
            assert!(!reread.skip_not_due(&f, now + Duration::from_secs(21)));
            let mut pending_ids = HashSet::from([f]);
            let mut cursor = rouse_store::OutboxCursor { from_sequence: 100 };
            let mut active = 1usize;

            on_task_finished(
                &mut cursor,
                &mut pending_ids,
                &mut active,
                &mut reread,
                Some(Ok((f, 7, EntryCompletion::OutboxRetry))),
            );

            assert!(pending_ids.is_empty());
            assert!(reread.stranded.is_empty(), "OutboxRetry очистил stranded");
            assert!(
                reread.due.is_empty(),
                "OutboxRetry очистил due (queued не завис)"
            );
            assert_eq!(reread.round, 0, "stranded пуст — round сброшен");
            assert!(cursor.from_sequence <= 7, "курсор откатился к кадру");
            assert!(
                !reread.skip_not_due(&f, TokioInstant::now()),
                "при следующем чтении F НЕ пропускается — доступен для повтора"
            );

            // Последующий успешный ack штатно завершает кадр.
            pending_ids.insert(f);
            active = 1;
            let stopped = on_task_finished(
                &mut cursor,
                &mut pending_ids,
                &mut active,
                &mut reread,
                Some(Ok((f, 7, EntryCompletion::Delivered))),
            );
            assert!(!stopped && pending_ids.is_empty() && reread.due.is_empty());
        }

        // 2) Coalescing on_unit_task_finished: частичный resolved_ids + OutboxRetry по unresolved F.
        {
            let f = BatchId::new();
            let g = BatchId::new();
            let mut reread = PendingReread::default();
            reread.add_stranded(f, 11, Some(Duration::from_secs(20)));
            reread.add_stranded(g, 12, Some(Duration::from_secs(20)));
            reread.prepare(now, Duration::from_millis(20), Duration::from_secs(5));
            assert!(!reread.skip_not_due(&f, now + Duration::from_secs(21)));
            assert!(!reread.skip_not_due(&g, now + Duration::from_secs(21)));
            let mut pending_ids = HashSet::from([f, g]);
            let mut task_units = HashMap::new();
            let mut cursor = rouse_store::OutboxCursor { from_sequence: 200 };
            let mut active = 1usize;
            let mut fallback = VecDeque::new();
            let handle = tokio::spawn(async {});
            let tid = handle.id();
            handle.await.unwrap();
            task_units.insert(tid, (vec![f, g], 11));

            on_unit_task_finished(
                &mut cursor,
                &mut pending_ids,
                &mut task_units,
                &mut active,
                &mut reread,
                &mut fallback,
                Some(Ok((
                    tid,
                    (vec![f], vec![g], 11, UnitCompletion::OutboxRetry),
                ))),
            );

            assert!(pending_ids.is_empty(), "оба id сняты из pending_ids");
            assert!(reread.stranded.is_empty() && reread.due.is_empty());
            assert_eq!(reread.round, 0);
            assert!(cursor.from_sequence <= 11);
            assert!(!reread.skip_not_due(&f, TokioInstant::now()));
            assert!(!reread.skip_not_due(&g, TokioInstant::now()));
        }
    }

    #[test]
    fn pending_reread_per_entry_due_backoff_and_no_global_block() {
        let initial = Duration::from_millis(100);
        let max = Duration::from_secs(2);
        for round in 0..12u32 {
            let d = PendingReread::delay_for_round(round, initial, max, None);
            let base_ms = (100u64 * (1u64 << round)).min(2000);
            let upper_ms = (base_ms * 3 / 2).min(2000);
            assert!(
                d >= Duration::from_millis(base_ms / 2) && d <= Duration::from_millis(upper_ms),
                "round {round}: {d:?} вне [{}, {upper_ms}] мс",
                base_ms / 2
            );
            assert!(d <= max);
        }
        let ra = PendingReread::delay_for_round(0, initial, max, Some(Duration::from_millis(900)));
        assert!(ra >= Duration::from_millis(900));
        let capped =
            PendingReread::delay_for_round(0, initial, max, Some(Duration::from_secs(120)));
        assert_eq!(capped, MAX_PENDING_REREAD_RETRY_AFTER);

        let now = TokioInstant::now();
        let a = BatchId::new();
        let b = BatchId::new();
        let mut reread = PendingReread {
            backoff_needed: true,
            ..Default::default()
        };
        reread.add_stranded(a, 5, Some(Duration::from_secs(20)));
        reread.add_stranded(b, 6, None);
        reread.prepare(now, initial, max);

        // До due ни один зависший кадр не возвращается в курсор и пропускается при чтении.
        let mut cursor = rouse_store::OutboxCursor { from_sequence: 100 };
        reread.rewind_due_cursor(&mut cursor, now);
        assert_eq!(cursor.from_sequence, 100);
        assert!(reread.skip_not_due(&a, now));
        assert!(reread.skip_not_due(&b, now));
        let wake = reread.next_wake_at(now, Duration::from_millis(1));
        assert!(wake <= now + Duration::from_millis(200));

        // После due кадр берётся в работу ровно один раз до завершения его задачи.
        let later = now + Duration::from_secs(20) + Duration::from_millis(10);
        assert!(!reread.skip_not_due(&b, later));
        assert!(reread.skip_not_due(&b, later));
        reread.rewind_due_cursor(&mut cursor, later);
        assert_eq!(
            cursor.from_sequence, 5,
            "курсор откатился только к due кадру a (seq=5)"
        );

        reread.clear_stranded(a);
        reread.clear_stranded(b);
        reread.clear_if_idle();
        assert!(reread.stranded.is_empty() && reread.due.is_empty());
        assert_eq!(reread.round, 0);
    }

    struct RetryAfter20Egress {
        stuck_calls: AtomicU64,
        initial_ok_calls: AtomicU64,
        new_ok_calls: AtomicU64,
        other_calls: AtomicU64,
    }

    impl Egress for RetryAfter20Egress {
        async fn send(&self, batch: EgressBatch) -> Result<rouse_core::DeliveryAck, EgressError> {
            match batch.metadata.stream.as_str() {
                "db.stuck" => {
                    self.stuck_calls.fetch_add(1, Ordering::Relaxed);
                    Err(EgressError::Backpressure {
                        retry_after: Duration::from_secs(20),
                        reason: "injected Retry-After 20s on stuck table".into(),
                    })
                }
                "db.ok" => {
                    self.initial_ok_calls.fetch_add(1, Ordering::Relaxed);
                    Ok(rouse_core::DeliveryAck::delivered(
                        batch.metadata.batch_id,
                        batch.metadata.row_count,
                    ))
                }
                "db.new_ok" => {
                    self.new_ok_calls.fetch_add(1, Ordering::Relaxed);
                    Ok(rouse_core::DeliveryAck::delivered(
                        batch.metadata.batch_id,
                        batch.metadata.row_count,
                    ))
                }
                _ => {
                    self.other_calls.fetch_add(1, Ordering::Relaxed);
                    Ok(rouse_core::DeliveryAck::delivered(
                        batch.metadata.batch_id,
                        batch.metadata.row_count,
                    ))
                }
            }
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn reread_retry_after_20s_does_not_block_healthy_tasks_reads_or_spin() {
        for coalesce in [false, true] {
            let outbox = Arc::new(RecordingOutbox {
                inner: InMemoryOutbox::new(16 << 20),
                reads: Mutex::new(Vec::new()),
            });
            let append_stream = |stream: &str| {
                let outbox = outbox.clone();
                let mut m = meta(BatchId::new());
                m.stream = stream.to_owned();
                async move {
                    outbox
                        .append(NewOutboxEntry {
                            metadata: m,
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
            };
            for _ in 0..6 {
                append_stream("db.stuck").await;
            }
            for _ in 0..4 {
                append_stream("db.ok").await;
            }

            let egress = Arc::new(RetryAfter20Egress {
                stuck_calls: AtomicU64::new(0),
                initial_ok_calls: AtomicU64::new(0),
                new_ok_calls: AtomicU64::new(0),
                other_calls: AtomicU64::new(0),
            });
            let cancel = CancellationToken::new();
            let loop_ = DeliveryLoop::new(
                outbox.clone(),
                egress.clone(),
                DeliveryConfig {
                    max_concurrency: 4,
                    initial_backoff: Duration::from_millis(20),
                    max_backoff: Duration::from_secs(30),
                    idle_poll_interval: Duration::from_millis(3),
                    compression: Compression::None,
                    ..Default::default()
                },
                cancel.clone(),
            )
            .unwrap()
            .with_coalesce(crate::config::BatchingConfig {
                enabled: coalesce,
                max_rows: 1,
                max_wait_ms: 5,
                ..Default::default()
            });
            let stats = loop_.stats();
            let handle = tokio::spawn(loop_.run());

            // Ждём, пока все 6 stuck кадров получили 20s Backpressure и вернулись в Pending,
            // а все 4 стартовых здоровых доставлены (слоты освобождены и задачи реапнуты).
            let deadline = TokioInstant::now() + Duration::from_secs(4);
            loop {
                let cp = outbox.checkpoint().await.unwrap();
                if cp.pending_count == 6 && stats.delivered() == 4 {
                    break;
                }
                assert!(
                    TokioInstant::now() < deadline,
                    "coalesce={coalesce}: ожидание исходного Pending=6: cp={cp:?} delivered={}",
                    stats.delivered()
                );
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            let stuck_baseline = egress.stuck_calls.load(Ordering::Relaxed);
            assert!(stuck_baseline >= 6);

            // Во время 20-секундной паузы добавляем 20 НОВЫХ здоровых кадров другого маршрута.
            for _ in 0..20 {
                append_stream("db.new_ok").await;
            }
            let phase_start = TokioInstant::now();
            loop {
                let cp = outbox.checkpoint().await.unwrap();
                if egress.new_ok_calls.load(Ordering::Relaxed) == 20 && cp.pending_count == 6 {
                    break;
                }
                assert!(
                    TokioInstant::now() < phase_start + Duration::from_secs(4),
                    "coalesce={coalesce}: новые здоровые кадры заблокированы 20s паузой: new_ok={} cp={:?}",
                    egress.new_ok_calls.load(Ordering::Relaxed),
                    cp
                );
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            assert_eq!(
                egress.stuck_calls.load(Ordering::Relaxed),
                stuck_baseline,
                "stuck НЕ повторялся раньше своих 20 с"
            );
            assert_eq!(
                egress.initial_ok_calls.load(Ordering::Relaxed),
                4,
                "стартовые ok не переотправлялись"
            );

            // 500 мс холостого окна с далёким due: нет busy-spin чтениями и нет новых попыток stuck.
            let reads_before = outbox.reads.lock().unwrap().len();
            tokio::time::sleep(Duration::from_millis(500)).await;
            let reads_delta = outbox.reads.lock().unwrap().len() - reads_before;
            assert!(
                reads_delta < 60,
                "coalesce={coalesce}: горячий холостой цикл за 500 мс сделал {reads_delta} чтений Outbox"
            );
            assert_eq!(egress.stuck_calls.load(Ordering::Relaxed), stuck_baseline);
            assert_eq!(egress.other_calls.load(Ordering::Relaxed), 0);
            eprintln!(
                "FACT reread20s coalesce={coalesce} phase2_ms={} idle_reads_500ms={reads_delta} stuck_baseline={stuck_baseline}",
                phase_start.elapsed().as_millis()
            );

            // Отмена закрывает цикл сразу, без ожидания остатка 20-секундной паузы.
            cancel.cancel();
            tokio::time::timeout(Duration::from_millis(800), handle)
                .await
                .expect("cancel обязан закрыть DeliveryLoop быстро, не дожидаясь 20 с")
                .unwrap();
        }
    }

    #[tokio::test]
    async fn split_triggers_strictly_only_on_partitions_252() {
        // Корень merged при Too many parts / Transient не делится и не спит в слоте:
        // с 1-й ошибки уходит в Pending (отложенный ретрай через reread), токен группы неизменен.
        let parts: Vec<usize> = (0..6).collect();
        let r_ok = run_deliver_merged_scenario(
            &parts,
            SplitMockRules {
                limit: 10,
                too_many_parts_times: 2,
                ..Default::default()
            },
            test_delivery_config(),
        )
        .await;
        assert_eq!(r_ok.completion_kind, "pending");
        assert_eq!(
            r_ok.root_call_count, 1,
            "1 попытка корня за цикл задачи без дробления; повтор через reread"
        );
        assert_eq!(r_ok.root_attempts, vec![0]);
        assert_eq!(
            r_ok.tokens_used.iter().collect::<HashSet<_>>().len(),
            1,
            "один и тот же merged dedup_token на ретраях Too many parts"
        );
        assert_eq!(r_ok.query_ids.len(), 1);
        assert_eq!(r_ok.node_sends, 1);
        assert!(r_ok.fallback_after.is_empty());

        // 2) Постоянный Too many parts: Pending без Fallback и без mark_delivered (деления не было).
        let r_bp = run_deliver_merged_scenario(
            &parts,
            SplitMockRules {
                limit: 10,
                too_many_parts_times: 10,
                ..Default::default()
            },
            test_delivery_config(),
        )
        .await;
        assert_eq!(r_bp.completion_kind, "pending");
        assert_eq!(
            r_bp.root_call_count, 1,
            "1 попытка корня за цикл, деления не было"
        );
        assert_eq!(r_bp.root_attempts, vec![0]);
        assert_eq!(r_bp.tokens_used.iter().collect::<HashSet<_>>().len(), 1);
        assert!(r_bp.progress_resolved.is_empty());
        assert!(r_bp.fallback_after.is_empty());
        assert_eq!(
            r_bp.reread_from_zero.len(),
            6,
            "все 6 кадров остались Pending в WAL"
        );

        // 3) Transient/таймаут сети -> отложенный Pending retry merged, не дробление.
        let r_tr = run_deliver_merged_scenario(
            &parts,
            SplitMockRules {
                limit: 10,
                transient_times: 10,
                ..Default::default()
            },
            test_delivery_config(),
        )
        .await;
        assert_eq!(r_tr.completion_kind, "pending");
        assert_eq!(r_tr.root_call_count, 1);
        assert_eq!(r_tr.tokens_used.iter().collect::<HashSet<_>>().len(), 1);
        assert!(r_tr.progress_resolved.is_empty());

        // 4) Прочий Permanent code 16 на корне merged -> прежний Fallback всех N кадров, без сплиттера.
        let r_perm = run_deliver_merged_scenario(
            &parts,
            SplitMockRules {
                limit: 10,
                perm_frames: (0..6).collect(),
                ..Default::default()
            },
            test_delivery_config(),
        )
        .await;
        assert_eq!(r_perm.completion_kind, "fallback");
        assert_eq!(
            r_perm.node_sends, 1,
            "только 1 HTTP запрос корня, никакого дерева"
        );
        assert_eq!(
            r_perm.fallback_after, r_perm.all_ids,
            "Fallback получает все исходные кадры в исходном порядке"
        );
        assert!(r_perm.progress_resolved.is_empty());
        assert_eq!(
            r_perm.pending_ids_after.iter().collect::<HashSet<_>>(),
            r_perm.all_ids.iter().collect::<HashSet<_>>()
        );

        // 5) Одиночный кадр с 252 partitions НЕ запускает дерево и уходит в DLQ ровно один раз.
        let outbox = Arc::new(InMemoryOutbox::new(64 << 20));
        let one_entry = vec![make_raw_entry(BatchId::new(), 1, 0, 0)];
        append_entries(&outbox, &one_entry).await;
        let mock = Arc::new(SplitMockEgress::new(SplitMockRules {
            limit: 0, // 0 лимита: любая партиция превышает — но проверяем guard is_merged=false
            ..Default::default()
        }));
        let cancel = CancellationToken::new();
        let stats = DeliveryStats::default();
        let mut split_out = None;
        let completion = deliver_unit(
            &*outbox,
            &*mock,
            None,
            DeliverUnitBatch {
                entries: &one_entry,
                pre_encoded: None,
                is_merged: false,
            },
            &test_delivery_config(),
            &cancel,
            test_observers(&stats),
            &mut split_out,
        )
        .await;
        assert!(matches!(completion, UnitCompletion::Dlq));
        assert_eq!(
            mock.call_count(),
            1,
            "одиночный 252 partitions не ретраится"
        );
        assert!(split_out.is_none());
        assert_eq!(outbox.dlq_entries().unwrap().len(), 1);
    }

    #[derive(Clone, Copy)]
    enum TooManyPartsMockKind {
        Backpressure,
        PermanentErr,
        PermanentAck,
    }

    struct TooManyPartsMock {
        kind: TooManyPartsMockKind,
        reason: &'static str,
        fail_until: std::sync::Mutex<Option<std::time::Instant>>,
        fail_calls_left: AtomicU64,
        calls: AtomicU64,
        timestamps: std::sync::Mutex<Vec<std::time::Instant>>,
        sent_bodies: std::sync::Mutex<Vec<Bytes>>,
        inserted_ids: std::sync::Mutex<Vec<usize>>,
    }

    impl TooManyPartsMock {
        fn new(kind: TooManyPartsMockKind, reason: &'static str, fail_calls: u64) -> Self {
            Self {
                kind,
                reason,
                fail_until: std::sync::Mutex::new(None),
                fail_calls_left: AtomicU64::new(fail_calls),
                calls: AtomicU64::new(0),
                timestamps: std::sync::Mutex::new(Vec::new()),
                sent_bodies: std::sync::Mutex::new(Vec::new()),
                inserted_ids: std::sync::Mutex::new(Vec::new()),
            }
        }
    }

    impl Egress for TooManyPartsMock {
        async fn send(&self, batch: EgressBatch) -> Result<rouse_core::DeliveryAck, EgressError> {
            self.calls.fetch_add(1, Ordering::Relaxed);
            self.timestamps
                .lock()
                .unwrap()
                .push(std::time::Instant::now());
            self.sent_bodies.lock().unwrap().push(batch.payload.clone());
            let by_time = self
                .fail_until
                .lock()
                .unwrap()
                .is_some_and(|until| std::time::Instant::now() < until);
            let by_count = self.fail_calls_left.load(Ordering::Relaxed) > 0;
            if by_count {
                self.fail_calls_left.fetch_sub(1, Ordering::Relaxed);
            }
            if by_time || by_count {
                return match self.kind {
                    TooManyPartsMockKind::Backpressure => Err(EgressError::Backpressure {
                        retry_after: Duration::from_millis(1),
                        reason: self.reason.to_owned(),
                    }),
                    TooManyPartsMockKind::PermanentErr => Err(EgressError::Permanent {
                        http_status: Some(400),
                        code: Some(252),
                        message: self.reason.to_owned(),
                    }),
                    TooManyPartsMockKind::PermanentAck => Ok(rouse_core::DeliveryAck {
                        batch_id: batch.metadata.batch_id,
                        status: AckStatus::Permanent,
                        rows_written: 0,
                        http_status: Some(400),
                        clickhouse_code: Some(252),
                        message: self.reason.to_owned(),
                    }),
                };
            }
            let ids = parse_values_tuples_first_col(&batch.payload);
            self.inserted_ids.lock().unwrap().extend(&ids);
            Ok(rouse_core::DeliveryAck::delivered(
                batch.metadata.batch_id,
                ids.len() as u64,
            ))
        }
    }

    fn parse_values_tuples_first_col(body: &[u8]) -> Vec<usize> {
        std::str::from_utf8(body)
            .expect("utf8 Values")
            .split("),(")
            .map(|pair| {
                let pair = pair.trim_matches(|c| c == '(' || c == ')');
                pair.split_once(',')
                    .expect("кортеж без запятой")
                    .0
                    .parse()
                    .expect("числовой id")
            })
            .collect()
    }

    #[tokio::test]
    async fn too_many_parts_252_never_splits_or_goes_to_dlq_in_unit_paths() {
        const PARTS_TOTAL_MSG: &str = "Code: 252. DB::Exception: Too many parts (100006) in all partitions in total in table 'm_db.t_part252' (TOO_MANY_PARTS)";
        const MERGES_MSG: &str = "Code: 252. DB::Exception: Too many parts (300). Merges are processing significantly slower than inserts";
        const MORE_THAN_PARTS_MSG: &str =
            "Code: 252. DB::Exception: Too many parts: more than 300 active parts in partition";

        for (kind, reason) in [
            (TooManyPartsMockKind::Backpressure, PARTS_TOTAL_MSG),
            (TooManyPartsMockKind::Backpressure, MERGES_MSG),
            (TooManyPartsMockKind::Backpressure, MORE_THAN_PARTS_MSG),
            (TooManyPartsMockKind::PermanentErr, PARTS_TOTAL_MSG),
            (TooManyPartsMockKind::PermanentAck, PARTS_TOTAL_MSG),
        ] {
            for is_merged in [false, true] {
                let outbox = Arc::new(InMemoryOutbox::new(64 << 20));
                let entries = if is_merged {
                    let a = make_multirow_values_entry(BatchId::new(), 130, false);
                    let mut b = make_multirow_values_entry(BatchId::new(), 120, false);
                    b.sequence = a.sequence + 1;
                    b.payload = Bytes::from(
                        (130..250)
                            .map(|k| format!("({k},{})", k % 120))
                            .collect::<Vec<_>>()
                            .join(","),
                    );
                    vec![a, b]
                } else {
                    vec![make_multirow_values_entry(BatchId::new(), 250, false)]
                };
                append_entries(&outbox, &entries).await;
                let mock = Arc::new(TooManyPartsMock::new(kind, reason, 5));
                let cancel = CancellationToken::new();
                let stats = DeliveryStats::default();
                let mut split_out = None;

                if is_merged {
                    let data = encode_values_group(&entries);
                    let expected_sent = data.payload.clone();
                    let completion = deliver_unit(
                        &*outbox,
                        &*mock,
                        None,
                        DeliverUnitBatch {
                            entries: &entries,
                            pre_encoded: Some(data),
                            is_merged: true,
                        },
                        &test_delivery_config(),
                        &cancel,
                        test_observers(&stats),
                        &mut split_out,
                    )
                    .await;
                    assert!(
                        matches!(completion, UnitCompletion::Pending { .. }),
                        "merged {reason}: ожидался Pending без Fallback/DLQ, получено {completion:?}"
                    );
                    assert_eq!(
                        mock.sent_bodies.lock().unwrap().as_slice(),
                        [expected_sent],
                        "merged корень повторяется целиком без разреза: {reason}"
                    );
                } else {
                    let expected_sent = entries[0].payload.clone();
                    let completion = deliver_entry(
                        &*outbox,
                        &*mock,
                        None,
                        entries[0].clone(),
                        &test_delivery_config(),
                        &cancel,
                        test_observers(&stats),
                    )
                    .await;
                    assert!(
                        matches!(completion, EntryCompletion::Pending { .. }),
                        "одиночный {reason}: ожидался Pending без DLQ, получено {completion:?}"
                    );
                    assert_eq!(
                        mock.sent_bodies.lock().unwrap().as_slice(),
                        [expected_sent],
                        "run_row_split_252 не вызывался — срезов нет: {reason}"
                    );
                }

                assert_eq!(
                    mock.calls.load(Ordering::Relaxed),
                    1,
                    "никаких повторных/срезовых отправок за один цикл задачи: {reason}"
                );
                assert_eq!(stats.dlq(), 0);
                assert_eq!(stats.delivered(), 0);
                assert!(outbox.dlq_entries().unwrap().is_empty());
                assert_eq!(
                    outbox.checkpoint().await.unwrap().pending_count,
                    entries.len() as u64
                );
            }
        }

        // Любой прочий Code 252 без лимита партиций INSERT-блока — тоже отложенный ретрай.
        let other = TooManyPartsMock::new(
            TooManyPartsMockKind::Backpressure,
            "Code: 252. DB::Exception: TOO_MANY_PARTS",
            1,
        );
        let outbox = Arc::new(InMemoryOutbox::new(64 << 20));
        let entry = make_multirow_values_entry(BatchId::new(), 150, false);
        append_entries(&outbox, std::slice::from_ref(&entry)).await;
        let stats = DeliveryStats::default();
        let completion = deliver_entry(
            &*outbox,
            &other,
            None,
            entry.clone(),
            &test_delivery_config(),
            &CancellationToken::new(),
            test_observers(&stats),
        )
        .await;
        assert!(matches!(completion, EntryCompletion::Pending { .. }));
        assert_eq!(
            other.sent_bodies.lock().unwrap().as_slice(),
            [entry.payload]
        );
        assert!(outbox.dlq_entries().unwrap().is_empty());
    }

    #[tokio::test]
    async fn too_many_parts_252_loop_backoff_retries_without_dlq_and_delivers_once() {
        let outbox = Arc::new(InMemoryOutbox::new(64 << 20));
        let entry = make_multirow_values_entry(BatchId::new(), 240, false);
        append_entries(&outbox, std::slice::from_ref(&entry)).await;

        let mock = Arc::new(TooManyPartsMock::new(
            TooManyPartsMockKind::Backpressure,
            "Code: 252. DB::Exception: Too many parts (100006) in all partitions in total in table 'm_db.t_part252' (TOO_MANY_PARTS)",
            0,
        ));
        *mock.fail_until.lock().unwrap() =
            Some(std::time::Instant::now() + Duration::from_millis(600));

        let cancel = CancellationToken::new();
        let loop_ = DeliveryLoop::new(
            outbox.clone(),
            mock.clone(),
            DeliveryConfig {
                max_concurrency: 2,
                initial_backoff: Duration::from_millis(10),
                max_backoff: Duration::from_millis(100),
                idle_poll_interval: Duration::from_millis(2),
                compression: Compression::None,
                ..Default::default()
            },
            cancel.clone(),
        )
        .unwrap()
        .with_coalesce(crate::config::BatchingConfig {
            enabled: false,
            ..Default::default()
        });
        let stats = loop_.stats();
        let handle = tokio::spawn(loop_.run());

        // В середине окна отказов 252 Too many parts: ни ack, ни DLQ, кадр ждёт в Outbox.
        tokio::time::sleep(Duration::from_millis(350)).await;
        assert_eq!(stats.dlq(), 0, "во время отказа Too many parts нет DLQ");
        assert_eq!(
            stats.delivered(),
            0,
            "во время отказа нет преждевременного ack"
        );
        assert!(outbox.dlq_entries().unwrap().is_empty());
        assert_eq!(outbox.checkpoint().await.unwrap().pending_count, 1);

        // Ждём успешной доставки после «переваривания» частей CH.
        let mut delivered_ok = false;
        for _ in 0..300 {
            if stats.delivered() == 1 {
                delivered_ok = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        tokio::time::sleep(Duration::from_millis(150)).await;
        cancel.cancel();
        handle.await.unwrap();

        assert!(
            delivered_ok,
            "кадр обязан доставиться после восстановления CH"
        );
        assert_eq!(
            stats.delivered(),
            1,
            "подтверждение исходного кадра ровно один раз"
        );
        assert_eq!(stats.dlq(), 0);
        assert!(outbox.dlq_entries().unwrap().is_empty());
        assert_eq!(outbox.checkpoint().await.unwrap().pending_count, 0);

        let bodies = mock.sent_bodies.lock().unwrap();
        assert!(
            bodies.len() >= 4,
            "за окно отказа должно быть несколько повторных попыток: {}",
            bodies.len()
        );
        assert!(
            bodies.iter().all(|b| b == &entry.payload),
            "каждая попытка отправляла исходный кадр целиком без row-split"
        );
        let mut inserted = mock.inserted_ids.lock().unwrap().clone();
        inserted.sort_unstable();
        assert_eq!(
            inserted,
            (0..240).collect::<Vec<_>>(),
            "все строки вставлены ровно один раз (при стабильном dedup_token), без потерь"
        );

        let timestamps = mock.timestamps.lock().unwrap();
        let gaps: Vec<Duration> = timestamps.windows(2).map(|w| w[1] - w[0]).collect();
        assert!(
            gaps.len() >= 3,
            "нужны интервалы повторов для проверки backoff"
        );
        assert!(
            *gaps.last().unwrap() > gaps[0],
            "экспоненциальный backoff должен расти: первый интервал {:?}, последний {:?}",
            gaps[0],
            gaps.last().unwrap()
        );
    }

    /// Парсит значения первого столбца каждого кортежа `(id, p)` из тела `FORMAT Values`.
    fn parse_values_first_col(body: &[u8]) -> Vec<usize> {
        let mut ids = Vec::new();
        let mut depth = 0usize;
        let mut start = 0usize;
        for (i, &b) in body.iter().enumerate() {
            match b {
                b'(' => {
                    if depth == 0 {
                        start = i + 1;
                    }
                    depth += 1;
                }
                b')' => {
                    depth = depth.saturating_sub(1);
                    if depth == 0 {
                        let inner = &body[start..i];
                        let first = inner
                            .split(|c| *c == b',' || *c == b' ')
                            .next()
                            .unwrap_or(&[]);
                        ids.push(
                            std::str::from_utf8(first)
                                .expect("utf8")
                                .parse()
                                .expect("id"),
                        );
                    }
                }
                _ => {}
            }
        }
        ids
    }

    struct Row252PartitionMock {
        max_partitions: usize,
        partitions_count: usize,
        transient_calls: std::sync::atomic::AtomicUsize,
        always_252_row: Option<usize>,
        tokens: Mutex<Vec<String>>,
        ok_tokens: Mutex<Vec<String>>,
        query_ids: Mutex<Vec<String>>,
        interpret_flags: Mutex<Vec<bool>>,
        insert_formats: Mutex<Vec<Option<InsertFormat>>>,
        columns_seen: Mutex<Vec<Option<Vec<String>>>>,
        pins_seen: Mutex<Vec<bool>>,
        slice_sizes: Mutex<Vec<usize>>,
        poison_single_attempts: std::sync::atomic::AtomicUsize,
        poison_attempts: std::sync::atomic::AtomicUsize,
        inserted_ids: Mutex<Vec<usize>>,
    }

    impl Row252PartitionMock {
        fn new(max_partitions: usize, partitions_count: usize) -> Self {
            Self {
                max_partitions,
                partitions_count,
                transient_calls: std::sync::atomic::AtomicUsize::new(0),
                always_252_row: None,
                tokens: Mutex::new(Vec::new()),
                ok_tokens: Mutex::new(Vec::new()),
                query_ids: Mutex::new(Vec::new()),
                interpret_flags: Mutex::new(Vec::new()),
                insert_formats: Mutex::new(Vec::new()),
                columns_seen: Mutex::new(Vec::new()),
                pins_seen: Mutex::new(Vec::new()),
                slice_sizes: Mutex::new(Vec::new()),
                poison_single_attempts: std::sync::atomic::AtomicUsize::new(0),
                poison_attempts: std::sync::atomic::AtomicUsize::new(0),
                inserted_ids: Mutex::new(Vec::new()),
            }
        }
    }

    impl Egress for Row252PartitionMock {
        async fn send(&self, batch: EgressBatch) -> Result<rouse_core::DeliveryAck, EgressError> {
            self.tokens.lock().unwrap().push(batch.dedup_token.clone());
            self.query_ids.lock().unwrap().push(batch.query_id.clone());
            self.interpret_flags
                .lock()
                .unwrap()
                .push(batch.values_interpret_expressions);
            self.insert_formats
                .lock()
                .unwrap()
                .push(batch.insert_format);
            self.columns_seen
                .lock()
                .unwrap()
                .push(batch.columns.as_ref().map(|c| c.to_vec()));
            self.pins_seen
                .lock()
                .unwrap()
                .push(batch.pin_single_insert_block);
            let ids = parse_values_first_col(&batch.payload);
            self.slice_sizes.lock().unwrap().push(ids.len());
            let parts: HashSet<usize> = ids.iter().map(|id| id % self.partitions_count).collect();
            let poison_252 = self.always_252_row.is_some_and(|r| ids.contains(&r));
            if parts.len() > self.max_partitions || poison_252 {
                if poison_252 {
                    self.poison_attempts.fetch_add(1, Ordering::Relaxed);
                    if ids.len() == 1 {
                        self.poison_single_attempts.fetch_add(1, Ordering::Relaxed);
                    }
                }
                return Err(err_252_partitions());
            }
            if self.transient_calls.load(Ordering::Relaxed) > 0
                && self.transient_calls.fetch_sub(1, Ordering::Relaxed) > 0
            {
                return Err(EgressError::Transient("injected slice transient".into()));
            }
            let n = ids.len() as u64;
            self.ok_tokens
                .lock()
                .unwrap()
                .push(batch.dedup_token.clone());
            self.inserted_ids.lock().unwrap().extend(ids);
            Ok(rouse_core::DeliveryAck::delivered(
                batch.metadata.batch_id,
                n,
            ))
        }
    }

    fn make_multirow_values_entry(id: BatchId, rows: usize, interpret: bool) -> OutboxEntry {
        let mut body = String::with_capacity(rows * 10);
        for k in 0..rows {
            if k > 0 {
                body.push(',');
            }
            body.push_str(&format!("({k},{})", k % 120));
        }
        OutboxEntry {
            metadata: BatchMetadata {
                batch_id: id,
                bundle_hash: BundleHash::ZERO,
                schema_id: SchemaId(1),
                schema_generation: Generation::INITIAL,
                route_generation: Generation::INITIAL,
                stream: "db.parts".to_owned(),
                target: RouteTarget::DefaultPool,
                format: PayloadFormat::RawBytes,
                compression: Compression::None,
                row_count: rows as u64,
                uncompressed_bytes: body.len() as u64,
                created_at_unix_ms: 1,
                pinned_route: None,
            },
            payload: Bytes::from(body),
            sequence: 1,
            #[cfg(feature = "otel")]
            trace_context: None,
            columns: vec!["id".to_owned(), "p".to_owned()],
            body_kind: if interpret {
                BodyKind::ValuesTuplesInterpret
            } else {
                BodyKind::ValuesTuples
            },
        }
    }

    #[tokio::test]
    async fn code_252_single_frame_row_split_unit_delivers_all_rows_without_dlq() {
        let outbox = Arc::new(InMemoryOutbox::new(64 << 20));
        let entry = make_multirow_values_entry(BatchId::new(), 2000, false);
        append_entries(&outbox, std::slice::from_ref(&entry)).await;
        let mock = Arc::new(Row252PartitionMock::new(100, 120));
        let cancel = CancellationToken::new();
        let stats = DeliveryStats::default();
        let mut split_out = None;
        let completion = deliver_unit(
            &*outbox,
            &*mock,
            None,
            DeliverUnitBatch {
                entries: std::slice::from_ref(&entry),
                pre_encoded: None,
                is_merged: false,
            },
            &test_delivery_config(),
            &cancel,
            test_observers(&stats),
            &mut split_out,
        )
        .await;
        assert!(
            matches!(completion, UnitCompletion::Delivered),
            "ожидался Delivered, получено {completion:?}"
        );
        assert_eq!(stats.dlq(), 0, "кадр не должен уходить в DLQ");
        assert_eq!(outbox.dlq_entries().unwrap().len(), 0);
        assert_eq!(
            outbox.checkpoint().await.unwrap().pending_count,
            0,
            "исходный кадр подтверждён в Outbox после полного покрытия"
        );
        let mut inserted = mock.inserted_ids.lock().unwrap().clone();
        inserted.sort_unstable();
        assert_eq!(
            inserted.len(),
            2000,
            "ни одна строка не потеряна и не вставлена повторно"
        );
        assert_eq!(inserted, (0..2000usize).collect::<Vec<_>>());
    }

    #[tokio::test]
    async fn code_252_single_frame_row_split_deliver_entry_without_coalesce() {
        let outbox = Arc::new(InMemoryOutbox::new(64 << 20));
        let entry = make_multirow_values_entry(BatchId::new(), 2000, false);
        let id = entry.metadata.batch_id;
        append_entries(&outbox, std::slice::from_ref(&entry)).await;
        let mock = Arc::new(Row252PartitionMock::new(100, 120));
        let cancel = CancellationToken::new();
        let stats = DeliveryStats::default();
        let completion = deliver_entry(
            &*outbox,
            &*mock,
            None,
            entry.clone(),
            &test_delivery_config(),
            &cancel,
            test_observers(&stats),
        )
        .await;
        assert!(
            matches!(completion, EntryCompletion::Delivered),
            "{completion:?}"
        );
        assert_eq!(stats.dlq(), 0);
        assert_eq!(outbox.dlq_entries().unwrap().len(), 0);
        assert_eq!(outbox.checkpoint().await.unwrap().pending_count, 0);
        let mut inserted = mock.inserted_ids.lock().unwrap().clone();
        inserted.sort_unstable();
        assert_eq!(inserted, (0..2000usize).collect::<Vec<_>>());
        assert_eq!(id, entry.metadata.batch_id);
    }

    #[tokio::test]
    async fn code_252_row_split_loop_modes_deliver_merged_residue_and_single() {
        // Режим 1: run_direct (coalesce выключен). Режим 2: run_coalescing, где merged группа
        // падает на дереве и однокадровый остаток (кадр на 2000 строк) доезжает через fallback_queue
        // и внутренний row split без потери кадров группы.
        for coalesce_enabled in [false, true] {
            let outbox = Arc::new(InMemoryOutbox::new(64 << 20));
            let big = make_multirow_values_entry(BatchId::new(), 2000, false);
            append_entries(&outbox, std::slice::from_ref(&big)).await;
            let mut extra_ids = Vec::new();
            if coalesce_enabled {
                for k in 2000..2002usize {
                    let mut small = make_multirow_values_entry(BatchId::new(), 1, false);
                    small.payload = Bytes::from(format!("({k},{})", k % 120));
                    append_entries(&outbox, std::slice::from_ref(&small)).await;
                    extra_ids.push(k);
                }
            }
            let mock = Arc::new(Row252PartitionMock::new(100, 120));
            let cancel = CancellationToken::new();
            let cfg = DeliveryConfig {
                initial_backoff: Duration::from_millis(1),
                max_backoff: Duration::from_millis(2),
                idle_poll_interval: Duration::from_millis(5),
                ..test_delivery_config()
            };
            let loop_ = DeliveryLoop::new(outbox.clone(), mock.clone(), cfg, cancel.clone())
                .unwrap()
                .with_coalesce(crate::config::BatchingConfig {
                    enabled: coalesce_enabled,
                    max_rows: 10_000,
                    max_bytes: 64 << 20,
                    max_wait_ms: 20,
                    ..Default::default()
                });
            let stats = loop_.stats();
            let handle = tokio::spawn(loop_.run());
            let deadline = std::time::Instant::now() + Duration::from_secs(10);
            while std::time::Instant::now() < deadline {
                let pending = outbox.checkpoint().await.unwrap().pending_count;
                if pending == 0 && stats.dlq() == 0 && stats.delivered() >= 1 {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            cancel.cancel();
            handle.await.unwrap();

            assert_eq!(stats.dlq(), 0, "coalesce={coalesce_enabled}: DLQ пуст");
            assert_eq!(outbox.dlq_entries().unwrap().len(), 0);
            assert_eq!(outbox.checkpoint().await.unwrap().pending_count, 0);
            let mut inserted = mock.inserted_ids.lock().unwrap().clone();
            inserted.sort_unstable();
            let mut expected: Vec<usize> = (0..2000usize).collect();
            expected.extend(extra_ids);
            assert_eq!(
                inserted, expected,
                "coalesce={coalesce_enabled}: все строки вставлены ровно один раз"
            );
        }
    }

    #[tokio::test]
    async fn code_252_row_split_preserves_interpret_format_columns_and_slice_tokens() {
        let outbox = Arc::new(InMemoryOutbox::new(64 << 20));
        let entry = make_multirow_values_entry(BatchId::new(), 2000, true);
        append_entries(&outbox, std::slice::from_ref(&entry)).await;
        let mock = Arc::new(Row252PartitionMock::new(100, 120));
        // Две первые отправки срезов падают transient — проверяем сохранение токена на retry.
        mock.transient_calls.store(2, Ordering::Relaxed);
        let cfg = DeliveryConfig {
            compression: Compression::Zstd { level: 3 },
            max_attempts: 8,
            initial_backoff: Duration::from_millis(1),
            max_backoff: Duration::from_millis(2),
            ..test_delivery_config()
        };
        let cancel = CancellationToken::new();
        let stats = DeliveryStats::default();
        let mut split_out = None;
        let completion = deliver_unit(
            &*outbox,
            &*mock,
            None,
            DeliverUnitBatch {
                entries: std::slice::from_ref(&entry),
                pre_encoded: None,
                is_merged: false,
            },
            &cfg,
            &cancel,
            test_observers(&stats),
            &mut split_out,
        )
        .await;
        assert!(
            matches!(completion, UnitCompletion::Delivered),
            "{completion:?}"
        );
        assert_eq!(stats.dlq(), 0);
        assert_eq!(outbox.checkpoint().await.unwrap().pending_count, 0);

        let interpret = mock.interpret_flags.lock().unwrap();
        assert!(!interpret.is_empty() && interpret.iter().all(|&v| v));
        let formats = mock.insert_formats.lock().unwrap();
        assert!(formats.iter().all(|f| *f == Some(InsertFormat::Values)));
        let cols = mock.columns_seen.lock().unwrap();
        assert!(
            cols.iter()
                .all(|c| *c == Some(vec!["id".to_owned(), "p".to_owned()]))
        );
        let pins = mock.pins_seen.lock().unwrap();
        assert!(
            pins.len() > 1 && pins[1..].iter().all(|&p| p),
            "подкуски пинят один INSERT-блок (корень одиночного кадра без пина)"
        );

        // Все успешные срезы имеют разные уникальные dedup-токены; query_id уникален на каждую попытку.
        let ok_tokens = mock.ok_tokens.lock().unwrap();
        assert_eq!(
            ok_tokens.iter().collect::<HashSet<_>>().len(),
            ok_tokens.len(),
            "ни один успешно вставленный срез не отправлен повторно"
        );
        let tokens = mock.tokens.lock().unwrap();
        let root_token = entry.metadata.batch_id.dedup_token();
        let slice_attempts: Vec<&String> = tokens.iter().filter(|t| **t != root_token).collect();
        assert!(
            slice_attempts.len() > ok_tokens.len(),
            "были retry подкусков"
        );
        for t in &slice_attempts {
            assert!(
                ok_tokens.contains(t),
                "retry относится к существующему срезу"
            );
        }
        let qids = mock.query_ids.lock().unwrap();
        assert_eq!(qids.iter().collect::<HashSet<_>>().len(), qids.len());

        let mut inserted = mock.inserted_ids.lock().unwrap().clone();
        inserted.sort_unstable();
        assert_eq!(inserted, (0..2000usize).collect::<Vec<_>>());
    }

    #[tokio::test]
    async fn code_252_row_split_retries_partial_transient_without_loss() {
        let outbox = Arc::new(InMemoryOutbox::new(64 << 20));
        let entry = make_multirow_values_entry(BatchId::new(), 2000, false);
        append_entries(&outbox, std::slice::from_ref(&entry)).await;
        let mock = Arc::new(Row252PartitionMock::new(100, 120));
        mock.transient_calls.store(3, Ordering::Relaxed);
        let cfg = DeliveryConfig {
            max_attempts: 8,
            initial_backoff: Duration::from_millis(1),
            max_backoff: Duration::from_millis(2),
            ..test_delivery_config()
        };
        let cancel = CancellationToken::new();
        let stats = DeliveryStats::default();
        let completion = deliver_entry(
            &*outbox,
            &*mock,
            None,
            entry,
            &cfg,
            &cancel,
            test_observers(&stats),
        )
        .await;
        assert!(
            matches!(completion, EntryCompletion::Delivered),
            "{completion:?}"
        );
        assert_eq!(stats.dlq(), 0);
        assert_eq!(
            stats.retries(),
            3,
            "3 transient ретрая выполнены внутри куска"
        );
        assert_eq!(outbox.checkpoint().await.unwrap().pending_count, 0);
        let mut inserted = mock.inserted_ids.lock().unwrap().clone();
        inserted.sort_unstable();
        assert_eq!(inserted, (0..2000usize).collect::<Vec<_>>());
    }

    #[tokio::test]
    async fn code_252_row_split_never_splits_single_row_and_keeps_frame_pending() {
        let outbox = Arc::new(InMemoryOutbox::new(64 << 20));
        let entry = make_multirow_values_entry(BatchId::new(), 2000, false);
        append_entries(&outbox, std::slice::from_ref(&entry)).await;
        let mut mock_inner = Row252PartitionMock::new(100, 120);
        mock_inner.always_252_row = Some(777);
        let mock = Arc::new(mock_inner);
        let cfg = DeliveryConfig {
            max_attempts: 4,
            initial_backoff: Duration::from_millis(1),
            max_backoff: Duration::from_millis(2),
            ..test_delivery_config()
        };
        let cancel = CancellationToken::new();
        let stats = DeliveryStats::default();
        let mut split_out = None;
        let completion = deliver_unit(
            &*outbox,
            &*mock,
            None,
            DeliverUnitBatch {
                entries: std::slice::from_ref(&entry),
                pre_encoded: None,
                is_merged: false,
            },
            &cfg,
            &cancel,
            test_observers(&stats),
            &mut split_out,
        )
        .await;
        assert!(
            matches!(completion, UnitCompletion::Pending { .. }),
            "застрявший на 252 кусок <=N строк оставляет кадр Pending, а не DLQ: {completion:?}"
        );
        assert_eq!(stats.dlq(), 0);
        assert_eq!(outbox.dlq_entries().unwrap().len(), 0);
        assert_eq!(
            outbox.checkpoint().await.unwrap().pending_count,
            1,
            "частично покрытый исходный кадр НЕ помечен mark_delivered"
        );
        let poison_attempts = mock.poison_attempts.load(Ordering::Relaxed);
        assert!(
            (2..=4).contains(&poison_attempts),
            "1 корень + <=3 попыток куска <=N строк при повторном 252: {poison_attempts}"
        );
        let sizes = mock.slice_sizes.lock().unwrap();
        assert!(
            sizes.len() > 1 && sizes[1..].iter().all(|&n| (1..=100).contains(&n)),
            "все подкуски после корня имеют 1..=100 строк, кусок <=N не делится дальше: {:?}",
            &sizes[1..]
        );
        assert_eq!(
            mock.poison_single_attempts.load(Ordering::Relaxed),
            0,
            "кусок <=N строк не дробится дальше на 1-строчные при Code 252"
        );
        let inserted = mock.inserted_ids.lock().unwrap();
        assert_eq!(
            inserted.iter().collect::<HashSet<_>>().len(),
            inserted.len(),
            "уже успешно доставленные в этом прогоне строки не переотправлялись"
        );
        assert!(tokens_count_bounded(&mock), "вызовы ограничены и конечны");
    }

    fn tokens_count_bounded(mock: &Row252PartitionMock) -> bool {
        mock.tokens.lock().unwrap().len() < 500
    }

    struct MissingTable252Mock;

    impl Egress for MissingTable252Mock {
        async fn send(&self, _batch: EgressBatch) -> Result<rouse_core::DeliveryAck, EgressError> {
            Err(EgressError::Permanent {
                http_status: Some(404),
                code: Some(60),
                message: "Code: 60. Unknown table".into(),
            })
        }
    }

    #[tokio::test]
    async fn code_252_row_split_respects_drop_missing_table_flag_on_slices() {
        // Первый INSERT целиком получает 252, но срезы получают 60: флаг drop_missing_table
        // выбрасывает кадр по политике unknown_table, а не в DLQ и без бесконечного сплита.
        let outbox = Arc::new(InMemoryOutbox::new(64 << 20));
        let entry = make_multirow_values_entry(BatchId::new(), 500, false);
        append_entries(&outbox, std::slice::from_ref(&entry)).await;
        struct RootThen60(AtomicU64);
        impl Egress for RootThen60 {
            async fn send(
                &self,
                _batch: EgressBatch,
            ) -> Result<rouse_core::DeliveryAck, EgressError> {
                if self.0.fetch_add(1, Ordering::Relaxed) == 0 {
                    return Err(err_252_partitions());
                }
                MissingTable252Mock.send(_batch).await
            }
        }
        let mock = RootThen60(AtomicU64::new(0));
        let cancel = CancellationToken::new();
        let stats = DeliveryStats::default();
        let mut split_out = None;
        let completion = deliver_unit(
            &*outbox,
            &mock,
            None,
            DeliverUnitBatch {
                entries: std::slice::from_ref(&entry),
                pre_encoded: None,
                is_merged: false,
            },
            &test_delivery_config(),
            &cancel,
            test_observers(&stats),
            &mut split_out,
        )
        .await;
        assert!(
            matches!(completion, UnitCompletion::Delivered),
            "{completion:?}"
        );
        assert_eq!(stats.dlq(), 0);
        assert_eq!(outbox.dlq_entries().unwrap().len(), 0);
        assert_eq!(outbox.checkpoint().await.unwrap().pending_count, 0);
    }

    struct JsonRowMock {
        inserted: Mutex<Vec<usize>>,
        tokens: Mutex<Vec<String>>,
    }

    impl Egress for JsonRowMock {
        async fn send(&self, batch: EgressBatch) -> Result<rouse_core::DeliveryAck, EgressError> {
            assert_eq!(batch.insert_format, Some(InsertFormat::JsonEachRow));
            let text = std::str::from_utf8(&batch.payload).unwrap();
            let mut ids = Vec::new();
            for line in text.lines().filter(|l| !l.trim().is_empty()) {
                let first = line
                    .trim()
                    .trim_start_matches('{')
                    .trim_start_matches("\"id\":");
                let num: String = first.chars().take_while(|c| c.is_ascii_digit()).collect();
                ids.push(num.parse::<usize>().expect("json id"));
            }
            let parts: HashSet<usize> = ids.iter().map(|id| id % 120).collect();
            if parts.len() > 100 {
                return Err(err_252_partitions());
            }
            let n = ids.len() as u64;
            self.tokens.lock().unwrap().push(batch.dedup_token);
            self.inserted.lock().unwrap().extend(ids);
            Ok(rouse_core::DeliveryAck::delivered(
                batch.metadata.batch_id,
                n,
            ))
        }
    }

    #[tokio::test]
    async fn code_252_row_split_json_each_row_delivers_all_rows() {
        let outbox = Arc::new(InMemoryOutbox::new(64 << 20));
        let id = BatchId::new();
        let mut lines = String::new();
        for k in 0..1500usize {
            lines.push_str(&format!("{{\"id\":{k},\"p\":{}}}\n", k % 120));
        }
        let entry = OutboxEntry {
            metadata: BatchMetadata {
                batch_id: id,
                bundle_hash: BundleHash::ZERO,
                schema_id: SchemaId(1),
                schema_generation: Generation::INITIAL,
                route_generation: Generation::INITIAL,
                stream: "db.json_parts".to_owned(),
                target: RouteTarget::DefaultPool,
                format: PayloadFormat::JsonEachRow,
                compression: Compression::None,
                row_count: 1500,
                uncompressed_bytes: lines.len() as u64,
                created_at_unix_ms: 1,
                pinned_route: None,
            },
            payload: Bytes::from(lines),
            sequence: 1,
            #[cfg(feature = "otel")]
            trace_context: None,
            columns: vec!["id".to_owned(), "p".to_owned()],
            body_kind: BodyKind::Standard,
        };
        append_entries(&outbox, std::slice::from_ref(&entry)).await;
        let mock = Arc::new(JsonRowMock {
            inserted: Mutex::new(Vec::new()),
            tokens: Mutex::new(Vec::new()),
        });
        let cancel = CancellationToken::new();
        let stats = DeliveryStats::default();
        let completion = deliver_entry(
            &*outbox,
            &*mock,
            None,
            entry,
            &test_delivery_config(),
            &cancel,
            test_observers(&stats),
        )
        .await;
        assert!(
            matches!(completion, EntryCompletion::Delivered),
            "{completion:?}"
        );
        assert_eq!(stats.dlq(), 0);
        assert_eq!(outbox.checkpoint().await.unwrap().pending_count, 0);
        let mut inserted = mock.inserted.lock().unwrap().clone();
        inserted.sort_unstable();
        assert_eq!(inserted, (0..1500usize).collect::<Vec<_>>());
        let tokens = mock.tokens.lock().unwrap();
        assert_eq!(tokens.iter().collect::<HashSet<_>>().len(), tokens.len());
    }

    struct RowCount252Mock {
        rows_ok: Mutex<u64>,
        tokens: Mutex<HashSet<String>>,
    }

    impl Egress for RowCount252Mock {
        async fn send(&self, batch: EgressBatch) -> Result<rouse_core::DeliveryAck, EgressError> {
            if batch.metadata.row_count > 100 {
                return Err(err_252_partitions());
            }
            *self.rows_ok.lock().unwrap() += batch.metadata.row_count;
            assert!(self.tokens.lock().unwrap().insert(batch.dedup_token));
            Ok(rouse_core::DeliveryAck::delivered(
                batch.metadata.batch_id,
                batch.metadata.row_count,
            ))
        }
    }

    #[tokio::test]
    async fn code_252_row_split_arrow_frame_and_unsplittable_rowbinary_fallback() {
        use arrow_array::UInt64Array;
        use arrow_schema::{DataType, Field, Schema};
        let mut schema_meta = std::collections::HashMap::new();
        schema_meta.insert(
            rouse_codec::ch_type::CH_TYPE_METADATA_KEY.to_owned(),
            "UInt64".to_owned(),
        );
        let field = Field::new("id", DataType::UInt64, false).with_metadata(schema_meta);
        let schema = std::sync::Arc::new(Schema::new(vec![field]));
        let vals: Vec<u64> = (0..1500u64).collect();
        let batch = arrow_array::RecordBatch::try_new(
            schema,
            vec![std::sync::Arc::new(UInt64Array::from(vals))],
        )
        .unwrap();
        let payload = encode_arrow_ipc(&batch).unwrap();
        let outbox = Arc::new(InMemoryOutbox::new(64 << 20));
        let entry = OutboxEntry {
            metadata: BatchMetadata {
                batch_id: BatchId::new(),
                bundle_hash: BundleHash::ZERO,
                schema_id: SchemaId(1),
                schema_generation: Generation::INITIAL,
                route_generation: Generation::INITIAL,
                stream: "db.arrow_parts".to_owned(),
                target: RouteTarget::DefaultPool,
                format: PayloadFormat::ArrowIpc,
                compression: Compression::None,
                row_count: 1500,
                uncompressed_bytes: payload.len() as u64,
                created_at_unix_ms: 1,
                pinned_route: None,
            },
            payload,
            sequence: 1,
            #[cfg(feature = "otel")]
            trace_context: None,
            columns: vec!["id".to_owned()],
            body_kind: BodyKind::Standard,
        };
        append_entries(&outbox, std::slice::from_ref(&entry)).await;
        let mock = Arc::new(RowCount252Mock {
            rows_ok: Mutex::new(0),
            tokens: Mutex::new(HashSet::new()),
        });
        let cancel = CancellationToken::new();
        let stats = DeliveryStats::default();
        let cfg = DeliveryConfig {
            output_format: PayloadFormat::Native,
            ..test_delivery_config()
        };
        let completion = deliver_entry(
            &*outbox,
            &*mock,
            None,
            entry,
            &cfg,
            &cancel,
            test_observers(&stats),
        )
        .await;
        assert!(
            matches!(completion, EntryCompletion::Delivered),
            "{completion:?}"
        );
        assert_eq!(*mock.rows_ok.lock().unwrap(), 1500);
        assert_eq!(stats.dlq(), 0);
        assert_eq!(outbox.checkpoint().await.unwrap().pending_count, 0);

        // Нерезаемый сырой RowBinary кадр с >1 строкой: среза без схемы нет -> прежний DLQ по 252.
        struct Always252Egress;
        impl Egress for Always252Egress {
            async fn send(&self, _b: EgressBatch) -> Result<rouse_core::DeliveryAck, EgressError> {
                Err(err_252_partitions())
            }
        }
        let rb_outbox = Arc::new(InMemoryOutbox::new(64 << 20));
        let rb_entry = OutboxEntry {
            metadata: BatchMetadata {
                batch_id: BatchId::new(),
                bundle_hash: BundleHash::ZERO,
                schema_id: SchemaId(1),
                schema_generation: Generation::INITIAL,
                route_generation: Generation::INITIAL,
                stream: "db.rb".to_owned(),
                target: RouteTarget::DefaultPool,
                format: PayloadFormat::RowBinary,
                compression: Compression::None,
                row_count: 500,
                uncompressed_bytes: 10,
                created_at_unix_ms: 1,
                pinned_route: None,
            },
            payload: Bytes::from_static(b"\x01\x00\x02\x00\x03\x00"),
            sequence: 1,
            #[cfg(feature = "otel")]
            trace_context: None,
            columns: vec!["a".into()],
            body_kind: BodyKind::Standard,
        };
        append_entries(&rb_outbox, std::slice::from_ref(&rb_entry)).await;
        let rb_mock = Arc::new(Always252Egress);
        let rb_stats = DeliveryStats::default();
        let rb_completion = deliver_entry(
            &*rb_outbox,
            &*rb_mock,
            None,
            rb_entry,
            &test_delivery_config(),
            &cancel,
            test_observers(&rb_stats),
        )
        .await;
        assert!(
            matches!(rb_completion, EntryCompletion::Dlq),
            "{rb_completion:?}"
        );
        assert_eq!(rb_outbox.dlq_entries().unwrap().len(), 1);
        assert_eq!(rb_stats.dlq(), 1);
    }

    struct MultiBlockNative252Mock {
        rows_ok: Mutex<u64>,
        slices_rows: Mutex<Vec<u64>>,
    }

    impl Egress for MultiBlockNative252Mock {
        async fn send(&self, batch: EgressBatch) -> Result<rouse_core::DeliveryAck, EgressError> {
            let scan = scan_native(&batch.payload).expect("valid Native block");
            let rows = scan.total_rows;
            self.slices_rows.lock().unwrap().push(rows);
            if rows > 100 {
                return Err(err_252_partitions());
            }
            *self.rows_ok.lock().unwrap() += rows;
            Ok(rouse_core::DeliveryAck::delivered(
                batch.metadata.batch_id,
                rows,
            ))
        }
    }

    #[tokio::test]
    async fn code_252_row_split_multi_block_native_slices_by_blocks() {
        use arrow_array::UInt64Array;
        use arrow_schema::{DataType, Field, Schema};
        let mut schema_meta = std::collections::HashMap::new();
        schema_meta.insert(
            rouse_codec::ch_type::CH_TYPE_METADATA_KEY.to_owned(),
            "UInt64".to_owned(),
        );
        let field = Field::new("p", DataType::UInt64, false).with_metadata(schema_meta);
        let schema = std::sync::Arc::new(Schema::new(vec![field]));
        let mut native_buf = Vec::new();
        for b in 0..10usize {
            let vals: Vec<u64> = (0..40u64).map(|r| (b * 40) as u64 + r).collect();
            let batch = arrow_array::RecordBatch::try_new(
                schema.clone(),
                vec![std::sync::Arc::new(UInt64Array::from(vals))],
            )
            .unwrap();
            let encoded = rouse_codec::clickhouse::encode_clickhouse_batch(
                &batch,
                PayloadFormat::Native,
                Compression::None,
            )
            .unwrap();
            native_buf.extend_from_slice(&encoded.body);
        }
        let native_bytes = Bytes::from(native_buf);
        assert_eq!(scan_native(&native_bytes).unwrap().blocks.len(), 10);

        let outbox = Arc::new(InMemoryOutbox::new(64 << 20));
        let entry = OutboxEntry {
            metadata: BatchMetadata {
                batch_id: BatchId::new(),
                bundle_hash: BundleHash::ZERO,
                schema_id: SchemaId(1),
                schema_generation: Generation::INITIAL,
                route_generation: Generation::INITIAL,
                stream: "db.native_parts".to_owned(),
                target: RouteTarget::DefaultPool,
                format: PayloadFormat::Native,
                compression: Compression::None,
                row_count: 400,
                uncompressed_bytes: native_bytes.len() as u64,
                created_at_unix_ms: 1,
                pinned_route: None,
            },
            payload: native_bytes,
            sequence: 1,
            #[cfg(feature = "otel")]
            trace_context: None,
            columns: Vec::new(),
            body_kind: BodyKind::Standard,
        };
        append_entries(&outbox, std::slice::from_ref(&entry)).await;
        let mock = Arc::new(MultiBlockNative252Mock {
            rows_ok: Mutex::new(0),
            slices_rows: Mutex::new(Vec::new()),
        });
        let cancel = CancellationToken::new();
        let stats = DeliveryStats::default();
        let completion = deliver_entry(
            &*outbox,
            &*mock,
            None,
            entry,
            &test_delivery_config(),
            &cancel,
            test_observers(&stats),
        )
        .await;
        assert!(
            matches!(completion, EntryCompletion::Delivered),
            "{completion:?}"
        );
        assert_eq!(*mock.rows_ok.lock().unwrap(), 400);
        {
            let slices = mock.slices_rows.lock().unwrap();
            assert_eq!(slices[0], 400, "первый вызов — исходный кадр целиком");
            assert!(slices[1..].iter().all(|&r| r > 0 && r <= 100));
        }
        assert_eq!(outbox.checkpoint().await.unwrap().pending_count, 0);
        assert_eq!(stats.dlq(), 0);
    }

    struct Root252ArrowEgress {
        calls: Mutex<Vec<(BatchId, u64, bool, Compression)>>,
    }

    impl Egress for Root252ArrowEgress {
        async fn send(&self, batch: EgressBatch) -> Result<rouse_core::DeliveryAck, EgressError> {
            let mut calls = self.calls.lock().unwrap();
            calls.push((
                batch.metadata.batch_id,
                batch.metadata.row_count,
                batch.pin_single_insert_block,
                batch.metadata.compression,
            ));
            if calls.len() == 1 {
                return Err(err_252_partitions());
            }
            Ok(rouse_core::DeliveryAck::delivered(
                batch.metadata.batch_id,
                batch.metadata.row_count,
            ))
        }
    }

    #[tokio::test]
    async fn split_arrow_merged_encodes_only_leaf_blocks_and_acks_constituent_ids() {
        use arrow_array::UInt64Array;
        use arrow_schema::{DataType, Field, Schema};
        let mut schema_meta = std::collections::HashMap::new();
        schema_meta.insert(
            rouse_codec::ch_type::CH_TYPE_METADATA_KEY.to_owned(),
            "UInt64".to_owned(),
        );
        let field = Field::new("p", DataType::UInt64, false).with_metadata(schema_meta);
        let schema = std::sync::Arc::new(Schema::new(vec![field]));

        let outbox = Arc::new(InMemoryOutbox::new(64 << 20));
        let mut entries = Vec::new();
        for k in 0..6usize {
            let vals: Vec<u64> = (0..10).map(|r| (k * 100 + r) as u64).collect();
            let batch = arrow_array::RecordBatch::try_new(
                schema.clone(),
                vec![std::sync::Arc::new(UInt64Array::from(vals))],
            )
            .unwrap();
            let payload = encode_arrow_ipc(&batch).unwrap();
            let id = BatchId::new();
            let mut metadata = BatchMetadata {
                batch_id: id,
                bundle_hash: BundleHash::ZERO,
                schema_id: SchemaId(1),
                schema_generation: Generation::INITIAL,
                route_generation: Generation::INITIAL,
                stream: "db.arrow_parts".to_owned(),
                target: RouteTarget::DefaultPool,
                format: PayloadFormat::ArrowIpc,
                compression: Compression::None,
                row_count: 10,
                uncompressed_bytes: payload.len() as u64,
                created_at_unix_ms: 1,
                pinned_route: None,
            };
            metadata.format = PayloadFormat::ArrowIpc;
            let entry = OutboxEntry {
                metadata,
                payload,
                sequence: k as u64 + 1,
                #[cfg(feature = "otel")]
                trace_context: None,
                columns: vec!["p".to_owned()],
                body_kind: BodyKind::Standard,
            };
            outbox
                .append(NewOutboxEntry {
                    metadata: entry.metadata.clone(),
                    payload: entry.payload.clone(),
                    durability: Durability::Relaxed,
                    table_quota: TableQuota::default(),
                    #[cfg(feature = "otel")]
                    trace_context: None,
                    columns: entry.columns.clone(),
                    body_kind: entry.body_kind,
                })
                .await
                .unwrap();
            entries.push(entry);
        }

        let bcfg = crate::config::BatchingConfig {
            enabled: true,
            max_rows: 1000,
            max_bytes: 64 << 20,
            max_wait_ms: 1000,
            ..Default::default()
        };
        let eff = EffectiveBatching::from_global(&bcfg);
        let mut buffer = CoalesceBuffer::default();
        for e in &entries {
            let _ = buffer.add(e.clone(), &bcfg, eff, PayloadFormat::Native, None);
        }
        let flushed = buffer.flush_all();
        assert_eq!(flushed.len(), 1);
        let group_entries = flushed[0].entries().to_vec();
        let data = flushed[0].encode(PayloadFormat::Native).unwrap();
        assert!(data.split_layout.is_some());
        let root_id = data.metadata.batch_id;
        let constituent_ids: Vec<BatchId> =
            group_entries.iter().map(|e| e.metadata.batch_id).collect();

        let mock = Root252ArrowEgress {
            calls: Mutex::new(Vec::new()),
        };
        let cfg = DeliveryConfig {
            output_format: PayloadFormat::Native,
            compression: Compression::Zstd { level: 3 },
            ..test_delivery_config()
        };
        let cancel = CancellationToken::new();
        let stats = DeliveryStats::default();
        let mut split_out = None;
        let completion = deliver_unit(
            &*outbox,
            &mock,
            None,
            DeliverUnitBatch {
                entries: &group_entries,
                pre_encoded: Some(data),
                is_merged: true,
            },
            &cfg,
            &cancel,
            test_observers(&stats),
            &mut split_out,
        )
        .await;
        assert!(matches!(completion, UnitCompletion::Delivered));
        let progress = split_out.expect("прогресс дерева записан");
        assert!(progress.unresolved_ids.is_empty());
        assert_eq!(
            progress.resolved_ids, constituent_ids,
            "в mark_delivered_many уходят только исходные constituent batch_id в исходном порядке"
        );
        assert_eq!(outbox.checkpoint().await.unwrap().pending_count, 0);

        let calls = mock.calls.lock().unwrap();
        assert_eq!(
            calls.len(),
            3,
            "корень 252 + 2 успешных листа без лишних запросов"
        );
        assert_eq!(calls[0].0, root_id);
        assert_ne!(
            calls[1].0, calls[2].0,
            "у разных листьев разные dedup-токены/batch_id"
        );
        for c in calls.iter() {
            assert!(
                c.2,
                "все merged попытки включая корень имеют pin_single_insert_block"
            );
            assert_eq!(
                c.3,
                Compression::Zstd { level: 3 },
                "лист наследует compression маршрута (кодируется с None внутри дерева)"
            );
        }
        assert_eq!(
            calls[1].1 + calls[2].1,
            60,
            "row_count листьев = число строк среза"
        );
        assert_eq!(calls[1].1, 30);
        assert_eq!(calls[2].1, 30);
    }

    struct TinyPageOutbox {
        inner: InMemoryOutbox,
    }

    impl Outbox for TinyPageOutbox {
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
            self.inner
                .read(
                    cursor,
                    ReadLimits {
                        max_entries: limits.max_entries.min(3),
                        max_bytes: limits.max_bytes,
                    },
                )
                .await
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

    #[tokio::test]
    async fn split_panic_after_partial_ack_excludes_delivered_from_reread_stranded() {
        // Страница read ограничена 3 записями, чтобы проверить и постраничный обход хелпера.
        let outbox = TinyPageOutbox {
            inner: InMemoryOutbox::new(64 << 20),
        };
        let entries: Vec<OutboxEntry> = (0..10)
            .map(|k| make_raw_entry(BatchId::new(), k as u64 + 1, k, k))
            .collect();
        for e in &entries {
            outbox
                .append(NewOutboxEntry {
                    metadata: e.metadata.clone(),
                    payload: e.payload.clone(),
                    durability: Durability::Relaxed,
                    table_quota: TableQuota::default(),
                    #[cfg(feature = "otel")]
                    trace_context: None,
                    columns: e.columns.clone(),
                    body_kind: e.body_kind,
                })
                .await
                .unwrap();
        }
        let constituent_ids: Vec<BatchId> = entries.iter().map(|e| e.metadata.batch_id).collect();

        // Первые 6 кадров уже Delivered в WAL, остальные 4 остались Pending — паника случилась дальше.
        outbox
            .mark_delivered_many(&constituent_ids[..6])
            .await
            .unwrap();

        let (unresolved, already_resolved, min_unresolved) =
            unresolved_after_merged_panic(&outbox, &constituent_ids, 1, 10)
                .await
                .expect("read после паники успешно");
        assert_eq!(unresolved, constituent_ids[6..].to_vec());
        assert_eq!(already_resolved, constituent_ids[..6].to_vec());
        assert_eq!(min_unresolved, entries[6].sequence);

        // Проходим штатный учёт on_unit_task_finished из ветки паники (Pending по unresolved).
        let mut cursor = rouse_store::OutboxCursor { from_sequence: 500 };
        let mut pending_ids: HashSet<BatchId> = constituent_ids.iter().copied().collect();
        let mut task_units = HashMap::new();
        let mut active = 1usize;
        let mut reread = PendingReread {
            round: 5, // очередь уже накапливала backoff до паники
            ..Default::default()
        };
        let mut fallback_queue = VecDeque::new();
        on_unit_task_finished(
            &mut cursor,
            &mut pending_ids,
            &mut task_units,
            &mut active,
            &mut reread,
            &mut fallback_queue,
            Some(Ok((
                tokio::spawn(async {}).id(),
                (
                    unresolved.clone(),
                    already_resolved.clone(),
                    min_unresolved,
                    UnitCompletion::Pending { retry_after: None },
                ),
            ))),
        );

        let unresolved_set: HashSet<BatchId> = unresolved.iter().copied().collect();
        assert_eq!(
            reread.stranded.keys().copied().collect::<HashSet<_>>(),
            unresolved_set,
            "в reread.stranded только реально Pending кадры, ни одного уже Delivered"
        );
        assert!(
            reread
                .stranded
                .keys()
                .all(|id| !constituent_ids[..6].contains(id))
        );
        assert!(
            pending_ids.is_empty(),
            "Pending-ветка снимает unresolved с pending_ids (они перечитываются из Outbox)"
        );
        let reread_entries = outbox
            .inner
            .read(
                rouse_store::OutboxCursor {
                    from_sequence: cursor.from_sequence,
                },
                ReadLimits::default(),
            )
            .await
            .unwrap();
        assert_eq!(
            reread_entries
                .iter()
                .map(|e| e.metadata.batch_id)
                .collect::<HashSet<_>>(),
            unresolved_set,
            "Outbox.read после отката курсора возвращает только недоставленные кадры"
        );

        // Доставляем остаток: stranded пустеет и round сбрасывается в 0 (backoff не держится).
        on_unit_task_finished(
            &mut cursor,
            &mut pending_ids,
            &mut task_units,
            &mut active,
            &mut reread,
            &mut fallback_queue,
            Some(Ok((
                tokio::spawn(async {}).id(),
                (
                    unresolved.clone(),
                    Vec::new(),
                    u64::MAX,
                    UnitCompletion::Delivered,
                ),
            ))),
        );
        assert!(reread.stranded.is_empty());
        assert_eq!(
            reread.round, 0,
            "пустой stranded сбрасывает накопленный round backoff"
        );

        // Случай, когда к панике Delivered уже ВСЯ группа: ветка возвращает Delivered и полностью чистит учёт.
        outbox
            .mark_delivered_many(&constituent_ids[6..])
            .await
            .unwrap();
        let (unresolved2, resolved2, min2) = unresolved_after_merged_panic(
            &outbox,
            &constituent_ids,
            entries.first().map_or(1, |e| e.sequence),
            entries.last().map_or(1, |e| e.sequence),
        )
        .await
        .unwrap();
        assert!(unresolved2.is_empty());
        pending_ids = constituent_ids.iter().copied().collect();
        on_unit_task_finished(
            &mut cursor,
            &mut pending_ids,
            &mut task_units,
            &mut active,
            &mut reread,
            &mut fallback_queue,
            Some(Ok((
                tokio::spawn(async {}).id(),
                (Vec::new(), resolved2, min2, UnitCompletion::Delivered),
            ))),
        );
        assert!(
            pending_ids.is_empty(),
            "Delivered-учёт снимает все исходные id из pending_ids"
        );
        assert!(reread.stranded.is_empty());
    }

    struct PingProbeEgress {
        healthy: std::sync::atomic::AtomicBool,
        always_fail: std::sync::atomic::AtomicBool,
        fail_retry_after: Option<Duration>,
        deliver_calls: AtomicU64,
        ping_calls: AtomicU64,
        deliver_at: Mutex<Vec<TokioInstant>>,
        ping_active: AtomicU64,
        max_ping_active: AtomicU64,
        hang_ping: std::sync::atomic::AtomicBool,
    }

    impl PingProbeEgress {
        fn new(healthy: bool, fail_retry_after: Option<Duration>) -> Self {
            Self {
                healthy: std::sync::atomic::AtomicBool::new(healthy),
                always_fail: std::sync::atomic::AtomicBool::new(false),
                fail_retry_after,
                deliver_calls: AtomicU64::new(0),
                ping_calls: AtomicU64::new(0),
                deliver_at: Mutex::new(Vec::new()),
                ping_active: AtomicU64::new(0),
                max_ping_active: AtomicU64::new(0),
                hang_ping: std::sync::atomic::AtomicBool::new(false),
            }
        }

        fn send_fails(&self) -> bool {
            self.always_fail.load(Ordering::Relaxed) || !self.healthy.load(Ordering::Relaxed)
        }
    }

    impl Egress for PingProbeEgress {
        async fn send(&self, batch: EgressBatch) -> Result<rouse_core::DeliveryAck, EgressError> {
            self.deliver_calls.fetch_add(1, Ordering::Relaxed);
            self.deliver_at.lock().unwrap().push(TokioInstant::now());
            if self.send_fails() {
                return Err(match self.fail_retry_after {
                    Some(retry_after) => EgressError::Backpressure {
                        retry_after,
                        reason: "probe test backpressure".into(),
                    },
                    None => EgressError::Transient("probe test transient".into()),
                });
            }
            Ok(rouse_core::DeliveryAck::delivered(
                batch.metadata.batch_id,
                1,
            ))
        }

        async fn probe_health(&self) -> bool {
            self.ping_calls.fetch_add(1, Ordering::Relaxed);
            let active = self.ping_active.fetch_add(1, Ordering::Relaxed) + 1;
            self.max_ping_active.fetch_max(active, Ordering::Relaxed);
            if self.hang_ping.load(Ordering::Relaxed) {
                std::future::pending::<()>().await;
            }
            tokio::task::yield_now().await;
            self.ping_active.fetch_sub(1, Ordering::Relaxed);
            self.healthy.load(Ordering::Relaxed)
        }
    }

    fn probe_test_loop(
        outbox: Arc<InMemoryOutbox>,
        egress: Arc<PingProbeEgress>,
        coalesce: bool,
        cancel: CancellationToken,
    ) -> DeliveryLoop<InMemoryOutbox, PingProbeEgress> {
        DeliveryLoop::new(
            outbox,
            egress,
            DeliveryConfig {
                max_concurrency: 4,
                max_attempts: 1,
                initial_backoff: Duration::from_millis(100),
                max_backoff: Duration::from_secs(30),
                idle_poll_interval: Duration::from_millis(10),
                ..Default::default()
            },
            cancel,
        )
        .unwrap()
        .with_coalesce(crate::config::BatchingConfig {
            enabled: coalesce,
            ..Default::default()
        })
    }

    /// После восстановления CH (`GET /ping` → 200) кадры с далёким `due` уходят за секунды,
    /// а не ждут остаток штатной паузы (здесь `Retry-After`/`due` держат их ещё ~25 с).
    #[tokio::test(start_paused = true)]
    async fn probe_wake_resumes_wal_delivery_early_after_ch_recovery() {
        for coalesce in [false, true] {
            let outbox = Arc::new(InMemoryOutbox::new(1 << 20));
            let id = BatchId::new();
            append_test_entry(&outbox, id).await;
            let egress = Arc::new(PingProbeEgress::new(false, Some(Duration::from_secs(30))));
            let cancel = CancellationToken::new();
            let loop_ = probe_test_loop(outbox.clone(), egress.clone(), coalesce, cancel.clone());
            let stats = loop_.stats();
            let handle = tokio::spawn(loop_.run());

            tokio::time::sleep(Duration::from_secs(5)).await;
            assert_eq!(
                stats.delivered(),
                0,
                "coalesce={coalesce}: при лежачем CH доставки нет"
            );
            let pings_while_down = egress.ping_calls.load(Ordering::Relaxed);
            assert!(
                pings_while_down >= 1,
                "на длинном backoff пробники /ping запускались"
            );
            assert_eq!(
                egress.max_ping_active.load(Ordering::Relaxed),
                1,
                "пробники строго single-flight"
            );

            // CH ожил: /ping начинает возвращать 200, но штатный due кадра ещё через ~25 с.
            egress.healthy.store(true, Ordering::Relaxed);
            let recovered_at = TokioInstant::now();
            tokio::time::sleep(Duration::from_secs(5)).await;

            assert_eq!(
                stats.delivered(),
                1,
                "coalesce={coalesce}: доставка обязана стартовать сразу после восстановления CH"
            );
            assert_eq!(
                outbox.checkpoint().await.unwrap().pending_count,
                0,
                "coalesce={coalesce}: outbox ack выполнен"
            );
            let resume_after = {
                let times = egress.deliver_at.lock().unwrap();
                assert_eq!(
                    times.len(),
                    2,
                    "одна неудачная попытка и одна досрочная успешная"
                );
                times[1].duration_since(recovered_at)
            };
            cancel.cancel();
            handle.await.unwrap();
            assert!(
                resume_after <= Duration::from_secs(4),
                "coalesce={coalesce}: возобновление заняло {resume_after:?}, ожидалось ≤4 с (штатный due ещё ~25 с)"
            );
        }
    }

    /// `/ping` всегда OK, а INSERT всегда падает: не более одного досрочного пробуждения на эпизод
    /// зависания, дальше попытки идут строго по растущему экспоненциальному backoff и без опроса `/ping`.
    #[tokio::test(start_paused = true)]
    async fn probe_wake_does_not_storm_when_ping_ok_but_insert_fails() {
        let outbox = Arc::new(InMemoryOutbox::new(1 << 20));
        append_test_entry(&outbox, BatchId::new()).await;
        let egress = Arc::new(PingProbeEgress::new(true, None));
        egress.always_fail.store(true, Ordering::Relaxed);
        let cancel = CancellationToken::new();
        let mut loop_ = probe_test_loop(outbox.clone(), egress.clone(), false, cancel.clone());
        loop_.config.max_backoff = Duration::from_secs(2);
        loop_.probe_interval = Duration::from_millis(20);
        let handle = tokio::spawn(loop_.run());

        let window = Duration::from_secs(60);
        tokio::time::sleep(window).await;
        cancel.cancel();
        handle.await.unwrap();

        let calls = egress.deliver_calls.load(Ordering::Relaxed);
        // Верхняя оценка попыток обычного backoff с минимальным джиттером 0.5 за 60 с.
        let min_gap_ms = |round: u32| -> u64 {
            let base_ms = (100u64 * (1u64 << round.min(20))).min(2000);
            base_ms / 2
        };
        let mut budget_ms = window.as_millis() as u64;
        let mut pure_backoff_max = 1u64;
        for round in 0..100u32 {
            let g = min_gap_ms(round);
            if budget_ms < g {
                break;
            }
            budget_ms -= g;
            pure_backoff_max += 1;
        }
        assert!(calls >= 20, "ретраи вообще шли: {calls}");
        assert!(
            calls <= pure_backoff_max + 1,
            "шторм ретраев: {calls} вызовов deliver за 60 с при обычном backoff ≤ {pure_backoff_max} (+1 допустим)"
        );
        assert!(
            egress.ping_calls.load(Ordering::Relaxed) <= 2,
            "после израсходованного раннего пробуждения /ping больше не опрашивается: {} вызовов",
            egress.ping_calls.load(Ordering::Relaxed)
        );

        // После первой ранней попытки (индекс 1) все интервалы растут по раундам backoff, а не 20 мс.
        let times = egress.deliver_at.lock().unwrap();
        assert!(times.len() as u64 == calls);
        for i in 2..times.len() {
            let round = u32::try_from(i - 1).unwrap();
            let min_expected_ms = min_gap_ms(round).saturating_sub(2);
            let gap = times[i].duration_since(times[i - 1]).as_millis() as u64;
            assert!(
                gap >= min_expected_ms,
                "gap #{i} = {gap} мс меньше экспоненциального минимума {min_expected_ms} мс (раунд {round})"
            );
        }
        let tail_gaps: Vec<u64> = (times.len().saturating_sub(10)..times.len())
            .map(|i| times[i].duration_since(times[i - 1]).as_millis() as u64)
            .collect();
        let tail_mean_ms = tail_gaps.iter().sum::<u64>() as f64 / tail_gaps.len() as f64;
        assert!(
            tail_mean_ms >= 800.0,
            "хвостовые интервалы должны вырасти к потолку backoff, а не к периоду пробника: {tail_mean_ms:.0} мс"
        );
    }

    /// Здоровый поток доставки не порождает ни одного пробника `/ping`.
    #[tokio::test(start_paused = true)]
    async fn probe_not_called_on_healthy_delivery() {
        let outbox = Arc::new(InMemoryOutbox::new(1 << 20));
        for _ in 0..5 {
            append_test_entry(&outbox, BatchId::new()).await;
        }
        let egress = Arc::new(PingProbeEgress::new(true, None));
        let cancel = CancellationToken::new();
        let mut loop_ = probe_test_loop(outbox.clone(), egress.clone(), true, cancel.clone());
        loop_.probe_interval = Duration::from_millis(20);
        let stats = loop_.stats();
        let handle = tokio::spawn(loop_.run());

        tokio::time::sleep(Duration::from_secs(5)).await;
        assert_eq!(stats.delivered(), 5);
        assert_eq!(
            egress.ping_calls.load(Ordering::Relaxed),
            0,
            "на здоровом потоке пробники запрещены"
        );
        assert_eq!(outbox.checkpoint().await.unwrap().pending_count, 0);
        cancel.cancel();
        handle.await.unwrap();
    }

    /// Отмена цикла мгновенно прерывает ожидание даже с зависшим `/ping`, без второго параллельного пробника.
    #[tokio::test(start_paused = true)]
    async fn probe_hung_ping_single_flight_and_cancel_clean() {
        let outbox = Arc::new(InMemoryOutbox::new(1 << 20));
        append_test_entry(&outbox, BatchId::new()).await;
        let egress = Arc::new(PingProbeEgress::new(true, None));
        egress.always_fail.store(true, Ordering::Relaxed);
        egress.hang_ping.store(true, Ordering::Relaxed);
        let cancel = CancellationToken::new();
        let mut loop_ = probe_test_loop(outbox, egress.clone(), false, cancel.clone());
        loop_.probe_interval = Duration::from_millis(20);
        let handle = tokio::spawn(loop_.run());

        tokio::time::sleep(Duration::from_secs(2)).await;
        assert_eq!(
            egress.ping_calls.load(Ordering::Relaxed),
            1,
            "один зависший пробник"
        );
        cancel.cancel();
        tokio::time::timeout(Duration::from_secs(2), handle)
            .await
            .expect("цикл доставки обязан выйти без ожидания зависшего /ping")
            .unwrap();
    }

    #[test]
    fn pending_reread_probe_wake_once_per_episode_and_reset_on_clear() {
        let now = TokioInstant::now();
        let a = BatchId::new();
        let b = BatchId::new();
        let mut reread = PendingReread::default();
        reread.add_stranded(a, 1, None);
        reread.add_stranded(b, 2, None);
        reread.prepare(now, Duration::from_millis(100), Duration::from_secs(30));
        let original_due_a = reread.due[&a].due;
        assert!(original_due_a > now);
        assert!(reread.has_probe_candidates(now));

        assert_eq!(reread.apply_probe_wake(now), 2);
        assert!(!reread.has_probe_candidates(now));
        assert_eq!(reread.apply_probe_wake(now + Duration::from_millis(1)), 0);

        // Неудачный ретрай после раннего пробуждения не возвращает право на повторное раннее пробуждение.
        reread.due.get_mut(&a).unwrap().queued = true;
        reread.add_stranded(a, 1, None);
        reread.prepare(
            now + Duration::from_secs(1),
            Duration::from_millis(100),
            Duration::from_secs(30),
        );
        assert!(reread.due[&a].probe_wake_used);
        assert!(!reread.has_probe_candidates(now + Duration::from_secs(1)));

        // Полное снятие из stranded (Delivered/Dlq) завершает эпизод: новый сбой снова допускает одно пробуждение.
        reread.clear_stranded(a);
        reread.add_stranded(a, 1, None);
        reread.prepare(
            now + Duration::from_secs(2),
            Duration::from_millis(100),
            Duration::from_secs(30),
        );
        assert!(!reread.due[&a].probe_wake_used);
        assert!(reread.has_probe_candidates(now + Duration::from_secs(2)));
    }

    struct BusySlotProbeEgress {
        a_id: BatchId,
        b_id: BatchId,
        a_attempts: AtomicU64,
        b_started: std::sync::atomic::AtomicBool,
        b_finished: std::sync::atomic::AtomicBool,
        b_release: tokio::sync::Notify,
        ping_completed: AtomicU64,
    }

    impl Egress for BusySlotProbeEgress {
        async fn send(&self, batch: EgressBatch) -> Result<rouse_core::DeliveryAck, EgressError> {
            let id = batch.metadata.batch_id;
            if id == self.a_id {
                if self.a_attempts.fetch_add(1, Ordering::Relaxed) == 0 {
                    return Err(EgressError::Backpressure {
                        retry_after: Duration::from_secs(30),
                        reason: "busy slot probe test".into(),
                    });
                }
                return Ok(rouse_core::DeliveryAck::delivered(id, 1));
            }
            assert_eq!(id, self.b_id);
            self.b_started.store(true, Ordering::Relaxed);
            self.b_release.notified().await;
            self.b_finished.store(true, Ordering::Relaxed);
            Ok(rouse_core::DeliveryAck::delivered(id, 1))
        }

        async fn probe_health(&self) -> bool {
            tokio::task::yield_now().await;
            self.ping_completed.fetch_add(1, Ordering::Relaxed);
            true
        }
    }

    /// Все слоты (`max_concurrency = 1`) заняты висящим `INSERT` батча B, кадр A ждёт отложенного
    /// ретрая через ~30 с: завершение пробника `/ping` обрабатывается циклом и без `join_next` задачи B.
    #[tokio::test(start_paused = true)]
    async fn probe_progresses_while_delivery_slot_busy_with_slow_insert() {
        let outbox = Arc::new(InMemoryOutbox::new(1 << 20));
        let a = BatchId::new();
        let b = BatchId::new();
        append_test_entry(&outbox, a).await;
        append_test_entry(&outbox, b).await;
        let egress = Arc::new(BusySlotProbeEgress {
            a_id: a,
            b_id: b,
            a_attempts: AtomicU64::new(0),
            b_started: std::sync::atomic::AtomicBool::new(false),
            b_finished: std::sync::atomic::AtomicBool::new(false),
            b_release: tokio::sync::Notify::new(),
            ping_completed: AtomicU64::new(0),
        });
        let cancel = CancellationToken::new();
        let loop_ = DeliveryLoop::new(
            outbox,
            egress.clone(),
            DeliveryConfig {
                max_concurrency: 1,
                max_attempts: 1,
                initial_backoff: Duration::from_millis(100),
                max_backoff: Duration::from_secs(30),
                idle_poll_interval: Duration::from_millis(10),
                ..Default::default()
            },
            cancel.clone(),
        )
        .unwrap()
        .with_coalesce(no_coalesce());
        let stats = loop_.stats();
        let handle = tokio::spawn(loop_.run());

        // За 5 с пробник успевает запуститься и завершиться, хотя слот всё ещё держит зависший INSERT B.
        tokio::time::sleep(Duration::from_secs(5)).await;
        assert!(
            egress.b_started.load(Ordering::Relaxed),
            "INSERT B запущен и занимает слот"
        );
        assert!(
            !egress.b_finished.load(Ordering::Relaxed),
            "INSERT B должен всё ещё висеть на момент проверки"
        );
        assert!(
            egress.ping_completed.load(Ordering::Relaxed) >= 1,
            "ответ /ping обработан при занятом слоте без ожидания join_next"
        );

        // Освобождаем слот: `due` кадра A уже перенесено пробником на прошлый момент, ретрай идёт сразу.
        egress.b_release.notify_one();
        tokio::time::sleep(Duration::from_secs(2)).await;
        assert_eq!(
            stats.delivered(),
            2,
            "после освобождения слота оба батча доставлены без паузы 30 с"
        );
        assert_eq!(egress.a_attempts.load(Ordering::Relaxed), 2);

        cancel.cancel();
        handle.await.unwrap();
    }

    /// Частичный успех unit-задачи (`resolved_ids` доставлены, остаток `Pending`) не сбрасывает
    /// `probe_wake_used` у оставшихся кадров: следующий `/ping` OK их досрочно не будит.
    #[tokio::test(start_paused = true)]
    async fn unit_task_partial_pending_keeps_probe_wake_used_until_clear() {
        let now = TokioInstant::now();
        let a = BatchId::new();
        let b = BatchId::new();
        let mut reread = PendingReread::default();
        reread.add_stranded(a, 10, None);
        reread.add_stranded(b, 11, None);
        reread.prepare(now, Duration::from_millis(100), Duration::from_secs(30));
        assert_eq!(reread.apply_probe_wake(now), 2);

        let mut cursor = rouse_store::OutboxCursor { from_sequence: 50 };
        let mut pending_ids: HashSet<BatchId> = HashSet::from([a, b]);
        let mut task_units = HashMap::new();
        let mut active = 1usize;
        let mut fallback_queue = VecDeque::new();
        let handle = tokio::spawn(async {});
        let task_id = handle.id();
        task_units.insert(task_id, (vec![a], 10));
        handle.await.unwrap();

        let stopped = on_unit_task_finished(
            &mut cursor,
            &mut pending_ids,
            &mut task_units,
            &mut active,
            &mut reread,
            &mut fallback_queue,
            Some(Ok((
                task_id,
                (
                    vec![a],
                    vec![b],
                    10,
                    UnitCompletion::Pending {
                        retry_after: Some(Duration::from_secs(20)),
                    },
                ),
            ))),
        );
        assert!(!stopped);
        assert!(
            reread.stranded.contains_key(&a),
            "незавершённый кадр a остался в stranded"
        );
        assert!(
            !reread.stranded.contains_key(&b),
            "доставленный b снят из stranded"
        );
        assert!(
            reread.due[&a].probe_wake_used,
            "частичный успех группы не сбрасывает probe_wake_used у оставшегося Pending-кадра"
        );

        let after = TokioInstant::now();
        reread.prepare(after, Duration::from_millis(100), Duration::from_secs(30));
        assert!(reread.due[&a].due >= after + Duration::from_secs(19));
        assert!(!reread.has_probe_candidates(after));
        assert_eq!(
            reread.apply_probe_wake(after),
            0,
            "повторный /ping OK не будит кадр досрочно"
        );
    }

    struct EndpointRecordingEgress {
        endpoint: String,
        sent: Arc<Mutex<Vec<(String, BatchId)>>>,
    }

    impl Egress for EndpointRecordingEgress {
        async fn send(&self, batch: EgressBatch) -> Result<rouse_core::DeliveryAck, EgressError> {
            self.sent
                .lock()
                .unwrap()
                .push((self.endpoint.clone(), batch.metadata.batch_id));
            Ok(rouse_core::DeliveryAck::delivered(
                batch.metadata.batch_id,
                1,
            ))
        }
    }

    fn live_stream_route(pool_id: &str, endpoint: &str) -> rouse_core::StreamRoute {
        rouse_core::StreamRoute {
            default_pool: pool_id.to_owned(),
            policy: rouse_core::ShardPolicy::Explicit,
            shards: std::collections::BTreeMap::new(),
            pools: std::collections::BTreeMap::from([(
                pool_id.to_owned(),
                rouse_core::PoolConfig {
                    replicas: vec![rouse_core::ReplicaConfig {
                        endpoint: endpoint.to_owned(),
                        weight: 1,
                    }],
                    compression: Compression::None,
                    max_in_flight: 4,
                },
            )]),
            max_outbox_bytes: None,
            max_pending_batches: None,
            storage: StorageBackend::Disk,
            push_schema: None,
            schema_validation: false,
            batching: None,
            durability: None,
        }
    }

    fn live_routes_snapshot(
        generation: u64,
        streams: &[(&str, rouse_core::StreamRoute)],
    ) -> rouse_core::RuntimeSnapshot {
        rouse_core::RuntimeSnapshot {
            generation: Generation(generation),
            bundle_hash: BundleHash::ZERO,
            routes: rouse_core::RouteSnapshot {
                generation: Generation(generation),
                streams: streams
                    .iter()
                    .map(|(k, v)| ((*k).to_owned(), v.clone()))
                    .collect(),
            },
            schemas: rouse_core::SchemaSnapshot {
                generation: Generation(generation),
                schemas: std::collections::BTreeMap::new(),
            },
            transforms: Vec::new(),
            created_at_unix_ms: 1,
        }
    }

    fn router_with_recording_replicas(
        store: Arc<rouse_core::SnapshotStore>,
        sent: &Arc<Mutex<Vec<(String, BatchId)>>>,
    ) -> Arc<crate::router::Router> {
        let sent_for_factory = Arc::clone(sent);
        let factory: Arc<crate::router::ReplicaClientFactory> =
            Arc::new(move |replica: &rouse_core::ReplicaConfig, _| {
                let endpoint = replica.endpoint.clone();
                let sent = Arc::clone(&sent_for_factory);
                let egress: Arc<dyn crate::router::DynEgress> =
                    Arc::new(EndpointRecordingEgress { endpoint, sent });
                Ok(egress)
            });
        Arc::new(crate::router::Router::with_client_factory(
            store,
            crate::router::RouterConfig::default(),
            factory,
        ))
    }

    fn raw_row_entry(
        stream: &str,
        id: BatchId,
        pin_from: &rouse_core::RouteSnapshot,
    ) -> NewOutboxEntry {
        let mut metadata = meta(id);
        metadata.stream = stream.to_owned();
        metadata.format = PayloadFormat::RowBinary;
        metadata.pinned_route = crate::router::resolve_pinned_route(pin_from, &metadata, b"r").ok();
        NewOutboxEntry {
            metadata,
            payload: Bytes::from_static(b"row-payload"),
            durability: Durability::Relaxed,
            table_quota: TableQuota::default(),
            #[cfg(feature = "otel")]
            trace_context: None,
            columns: Vec::new(),
            body_kind: BodyKind::Standard,
        }
    }

    async fn wait_outbox_drained(outbox: &InMemoryOutbox) {
        for _ in 0..200 {
            let pending = outbox.checkpoint().await.unwrap().pending_count;
            if pending == 0 {
                // Даём возможному фоновому повтору задачи тоже исполниться (не должен).
                tokio::time::sleep(Duration::from_millis(30)).await;
                assert_eq!(outbox.checkpoint().await.unwrap().pending_count, 0);
                return;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        panic!("Outbox не опустел за отведённое время");
    }

    #[tokio::test]
    async fn removed_live_route_is_dropped_without_egress_or_dlq_in_direct_and_coalescing() {
        for coalescing in [false, true] {
            let pin_snap = live_routes_snapshot(
                1,
                &[(
                    "db.removed_t",
                    live_stream_route("default", "http://old-pool:8123"),
                )],
            );
            let store = Arc::new(rouse_core::SnapshotStore::new(live_routes_snapshot(
                2,
                &[(
                    "db.alive_t",
                    live_stream_route("default", "http://alive-pool:8123"),
                )],
            )));
            let outbox = Arc::new(InMemoryOutbox::new(64 << 20));
            let id1 = BatchId::new();
            let id2 = BatchId::new();
            let e1 = raw_row_entry("db.removed_t", id1, &pin_snap.routes);
            assert!(e1.metadata.pinned_route.is_some());
            // Второй кадр — legacy без pinned_route: раньше завис бы в RouteSnapshotUnavailable/Pending.
            let mut e2 = raw_row_entry("db.removed_t", id2, &pin_snap.routes);
            e2.metadata.pinned_route = None;
            e2.metadata.route_generation = Generation(99);
            e2.metadata.bundle_hash = BundleHash::from_bytes([7u8; 32]);
            outbox.append(e1).await.unwrap();
            outbox.append(e2).await.unwrap();

            let sent = Arc::new(Mutex::new(Vec::new()));
            let router = router_with_recording_replicas(store, &sent);
            let telemetry = Telemetry::new();
            let cancel = CancellationToken::new();
            let cfg = DeliveryConfig {
                idle_poll_interval: Duration::from_millis(5),
                initial_backoff: Duration::from_millis(1),
                ..Default::default()
            };
            let loop_ = DeliveryLoop::new_with_router(outbox.clone(), router, cfg, cancel.clone())
                .unwrap()
                .with_coalesce(crate::config::BatchingConfig {
                    enabled: coalescing,
                    max_rows: 2,
                    max_wait_ms: 10,
                    ..Default::default()
                })
                .with_telemetry(telemetry.clone());
            let stats = loop_.stats();
            let handle = tokio::spawn(loop_.run());

            wait_outbox_drained(&outbox).await;
            cancel.cancel();
            handle.await.unwrap();

            assert_eq!(
                sent.lock().unwrap().len(),
                0,
                "coalescing={coalescing}: кадры удалённого маршрута не должны уходить в egress/старый pinned пул"
            );
            assert_eq!(outbox.checkpoint().await.unwrap().pending_count, 0);
            assert!(
                outbox.dlq_entries().unwrap().is_empty(),
                "DLQ должен быть пуст"
            );
            assert_eq!(stats.dlq(), 0);
            assert_eq!(
                stats.delivered(),
                0,
                "снятие в чёрную дыру не считается вставкой в CH"
            );
            assert_eq!(
                telemetry.delivery_dropped(ValueDropReason::RouteMissing),
                2,
                "coalescing={coalescing}: route_missing должен вырасти ровно на число кадров (2)"
            );
            for other in ValueDropReason::ALL {
                if other != ValueDropReason::RouteMissing {
                    assert_eq!(telemetry.delivery_dropped(other), 0);
                }
            }
        }
    }

    #[tokio::test]
    async fn live_route_delivers_normally_with_pinned_route_and_ignores_removed_sibling() {
        // pinned_route указывает на старый пул old_pool, живой маршрут db.alive_t — на new_pool.
        let mut pin_snap = live_routes_snapshot(
            1,
            &[(
                "db.alive_t",
                live_stream_route("old_pool", "http://old-pool:8123"),
            )],
        );
        let store = Arc::new(rouse_core::SnapshotStore::new(live_routes_snapshot(
            2,
            &[(
                "db.alive_t",
                live_stream_route("new_pool", "http://new-pool:8123"),
            )],
        )));
        // Закреплённый маршрут для db.removed_t (которого уже нет в живом снапшоте).
        pin_snap.routes.streams.insert(
            "db.removed_t".to_owned(),
            live_stream_route("old_pool", "http://removed-pool:8123"),
        );

        let outbox = Arc::new(InMemoryOutbox::new(64 << 20));
        let alive_ids = [BatchId::new(), BatchId::new()];
        for id in alive_ids {
            outbox
                .append(raw_row_entry("db.alive_t", id, &pin_snap.routes))
                .await
                .unwrap();
        }
        let removed_id = BatchId::new();
        outbox
            .append(raw_row_entry("db.removed_t", removed_id, &pin_snap.routes))
            .await
            .unwrap();

        let sent = Arc::new(Mutex::new(Vec::new()));
        let router = router_with_recording_replicas(Arc::clone(&store), &sent);
        let telemetry = Telemetry::new();
        let cancel = CancellationToken::new();
        let loop_ = DeliveryLoop::new_with_router(
            outbox.clone(),
            router,
            DeliveryConfig {
                idle_poll_interval: Duration::from_millis(5),
                initial_backoff: Duration::from_millis(1),
                ..Default::default()
            },
            cancel.clone(),
        )
        .unwrap()
        .with_coalesce(no_coalesce())
        .with_telemetry(telemetry.clone());
        let stats = loop_.stats();
        let handle = tokio::spawn(loop_.run());
        wait_outbox_drained(&outbox).await;
        cancel.cancel();
        handle.await.unwrap();

        {
            let recorded = sent.lock().unwrap();
            assert_eq!(
                recorded.len(),
                2,
                "оба кадра живого маршрута доставлены ровно по разу"
            );
            for id in alive_ids {
                assert!(
                    recorded
                        .iter()
                        .any(|(ep, bid)| ep == "http://old-pool:8123" && *bid == id),
                    "живой маршрут сохраняет прежний pinned_route пул old-pool: {recorded:?}"
                );
            }
            assert!(
                !recorded.iter().any(|(_, bid)| *bid == removed_id),
                "кадр удалённого маршрута не отправлялся"
            );
        }
        assert_eq!(outbox.checkpoint().await.unwrap().pending_count, 0);
        assert!(outbox.dlq_entries().unwrap().is_empty());
        assert_eq!(stats.delivered(), 2);
        assert_eq!(telemetry.delivery_dropped(ValueDropReason::RouteMissing), 1);
    }

    #[tokio::test]
    async fn deliver_unit_mixed_group_drops_only_missing_stream_entries() {
        let store = Arc::new(rouse_core::SnapshotStore::new(live_routes_snapshot(
            2,
            &[(
                "db.alive_t",
                live_stream_route("default", "http://alive-pool:8123"),
            )],
        )));
        let pin_snap = live_routes_snapshot(
            1,
            &[
                (
                    "db.alive_t",
                    live_stream_route("default", "http://alive-pool:8123"),
                ),
                (
                    "db.removed_t",
                    live_stream_route("default", "http://removed-pool:8123"),
                ),
            ],
        );
        let outbox = Arc::new(InMemoryOutbox::new(64 << 20));
        let removed_id = BatchId::new();
        let alive_id = BatchId::new();
        let removed = raw_row_entry("db.removed_t", removed_id, &pin_snap.routes);
        let alive = raw_row_entry("db.alive_t", alive_id, &pin_snap.routes);
        outbox.append(removed.clone()).await.unwrap();
        outbox.append(alive.clone()).await.unwrap();
        let entries = [
            outbox
                .read(
                    rouse_store::OutboxCursor::default(),
                    ReadLimits {
                        max_entries: 10,
                        max_bytes: 1 << 20,
                    },
                )
                .await
                .unwrap()
                .into_iter()
                .find(|e| e.metadata.batch_id == removed_id)
                .unwrap(),
            outbox
                .read(
                    rouse_store::OutboxCursor::default(),
                    ReadLimits {
                        max_entries: 10,
                        max_bytes: 1 << 20,
                    },
                )
                .await
                .unwrap()
                .into_iter()
                .find(|e| e.metadata.batch_id == alive_id)
                .unwrap(),
        ];

        let sent = Arc::new(Mutex::new(Vec::new()));
        let router = router_with_recording_replicas(store, &sent);
        let telemetry = Telemetry::new();
        let stats = DeliveryStats::default();
        let cancel = CancellationToken::new();
        let mut split_out = None;
        let completion = deliver_unit(
            &*outbox,
            &*Arc::new(MockEgress::default()),
            Some(&router),
            DeliverUnitBatch {
                entries: &entries,
                pre_encoded: None,
                is_merged: true,
            },
            &DeliveryConfig::default(),
            &cancel,
            DeliveryObservers {
                stats: &stats,
                telemetry: Some(&telemetry),
            },
            &mut split_out,
        )
        .await;
        assert!(
            matches!(completion, UnitCompletion::Fallback(ref f) if f.len() == 1 && f[0].metadata.batch_id == alive_id)
        );
        let progress = split_out.expect("resolved_ids снятых кадров должны быть переданы в учёт");
        assert_eq!(progress.resolved_ids, vec![removed_id]);
        assert_eq!(progress.unresolved_ids, vec![alive_id]);
        assert_eq!(telemetry.delivery_dropped(ValueDropReason::RouteMissing), 1);
        assert_eq!(outbox.checkpoint().await.unwrap().pending_count, 1);
        assert!(outbox.dlq_entries().unwrap().is_empty());
    }

    // --- Маршрутные (per-route) горячие override флагов drop_missing_table / drop_missing_column ---

    struct DropFlagChMock {
        url: String,
        attempts: Arc<AtomicU64>,
        cancel: CancellationToken,
    }

    impl Drop for DropFlagChMock {
        fn drop(&mut self) {
            self.cancel.cancel();
        }
    }

    impl DropFlagChMock {
        async fn start(code: u32) -> Self {
            use http_body_util::{BodyExt, Full};
            use hyper::{Request, Response};
            use hyper_util::rt::TokioIo;
            use std::convert::Infallible;

            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let attempts = Arc::new(AtomicU64::new(0));
            let cancel = CancellationToken::new();
            let child = cancel.child_token();
            let att = Arc::clone(&attempts);
            tokio::spawn(async move {
                loop {
                    let accepted = tokio::select! {
                        _ = child.cancelled() => break,
                        r = listener.accept() => r,
                    };
                    let Ok((stream, _)) = accepted else { break };
                    let att = Arc::clone(&att);
                    tokio::spawn(async move {
                        let svc = hyper::service::service_fn(
                            move |req: Request<hyper::body::Incoming>| {
                                let att = Arc::clone(&att);
                                async move {
                                    let (parts, body) = req.into_parts();
                                    let _ = body.collect().await;
                                    if parts.uri.path() == "/ping" {
                                        return Ok::<_, Infallible>(
                                            Response::builder()
                                                .status(200)
                                                .body(Full::new(Bytes::from_static(b"Ok.")))
                                                .unwrap(),
                                        );
                                    }
                                    att.fetch_add(1, Ordering::Relaxed);
                                    let (status, text): (u16, &str) = if code == 60 {
                                        (
                                            404,
                                            "Code: 60. DB::Exception: Unknown table 'db.t' (UNKNOWN_TABLE)",
                                        )
                                    } else {
                                        (
                                            500,
                                            "Code: 16. DB::Exception: No such column 'id' (NO_SUCH_COLUMN_IN_TABLE)",
                                        )
                                    };
                                    Ok(Response::builder()
                                        .status(status)
                                        .header("x-clickhouse-exception-code", code.to_string())
                                        .body(Full::new(Bytes::from(text)))
                                        .unwrap())
                                }
                            },
                        );
                        let _ = hyper::server::conn::http1::Builder::new()
                            .serve_connection(TokioIo::new(stream), svc)
                            .await;
                    });
                }
            });
            Self {
                url: format!("http://{addr}"),
                attempts,
                cancel,
            }
        }
    }

    fn drop_test_stream_route(
        endpoint: &str,
        batching: Option<rouse_core::RouteBatchingOverride>,
    ) -> rouse_core::StreamRoute {
        rouse_core::StreamRoute {
            default_pool: "default".to_owned(),
            policy: rouse_core::ShardPolicy::Explicit,
            shards: std::collections::BTreeMap::new(),
            pools: [(
                "default".to_owned(),
                rouse_core::PoolConfig {
                    replicas: vec![rouse_core::ReplicaConfig {
                        endpoint: endpoint.to_owned(),
                        weight: 1,
                    }],
                    compression: Compression::None,
                    max_in_flight: 8,
                },
            )]
            .into_iter()
            .collect(),
            max_outbox_bytes: None,
            max_pending_batches: None,
            storage: rouse_core::StorageBackend::Disk,
            push_schema: None,
            schema_validation: false,
            batching,
            durability: None,
        }
    }

    fn drop_test_snapshot(
        generation: u64,
        endpoint: &str,
        streams: &[(&str, Option<rouse_core::RouteBatchingOverride>)],
    ) -> rouse_core::RuntimeSnapshot {
        rouse_core::RuntimeSnapshot {
            generation: Generation(generation),
            bundle_hash: BundleHash::ZERO,
            routes: rouse_core::RouteSnapshot {
                generation: Generation(generation),
                streams: streams
                    .iter()
                    .map(|(name, ov)| {
                        (
                            (*name).to_owned(),
                            drop_test_stream_route(endpoint, ov.clone()),
                        )
                    })
                    .collect(),
            },
            schemas: rouse_core::SchemaSnapshot {
                generation: Generation(generation),
                schemas: std::collections::BTreeMap::new(),
            },
            transforms: Vec::new(),
            created_at_unix_ms: generation,
        }
    }

    async fn append_drop_test_entries(outbox: &InMemoryOutbox, stream: &str, n: usize) {
        for i in 0..n {
            let id = BatchId::new();
            let body = format!("({i})");
            outbox
                .append(NewOutboxEntry {
                    metadata: BatchMetadata {
                        batch_id: id,
                        bundle_hash: BundleHash::ZERO,
                        schema_id: SchemaId(0),
                        schema_generation: Generation::INITIAL,
                        route_generation: Generation::INITIAL,
                        stream: stream.to_owned(),
                        target: RouteTarget::DefaultPool,
                        format: PayloadFormat::RawBytes,
                        compression: Compression::None,
                        row_count: 1,
                        uncompressed_bytes: body.len() as u64,
                        created_at_unix_ms: 1,
                        pinned_route: None,
                    },
                    payload: Bytes::from(body),
                    durability: Durability::Relaxed,
                    table_quota: rouse_store::TableQuota::default(),
                    #[cfg(feature = "otel")]
                    trace_context: None,
                    columns: vec!["id".to_owned()],
                    body_kind: rouse_store::BodyKind::ValuesTuples,
                })
                .await
                .unwrap();
        }
    }

    fn spawn_drop_test_loop(
        outbox: Arc<InMemoryOutbox>,
        store: Arc<rouse_core::SnapshotStore>,
        ch_url: &str,
        base_table: bool,
        base_col: bool,
        coalesce: bool,
    ) -> (tokio::task::JoinHandle<()>, CancellationToken, Telemetry) {
        let cancel = CancellationToken::new();
        let telemetry = Telemetry::new();
        let router = Arc::new(crate::router::Router::new(
            store,
            crate::router::RouterConfig {
                replica_client: crate::router::ReplicaClientConfig::DirectHttp(
                    crate::ch_http::ClickHouseHttpConfig::new(ch_url, "default", ""),
                ),
                ..Default::default()
            },
        ));
        let loop_ = DeliveryLoop::new_with_router(
            outbox,
            router,
            DeliveryConfig {
                compression: Compression::None,
                idle_poll_interval: Duration::from_millis(5),
                initial_backoff: Duration::from_millis(25),
                max_backoff: Duration::from_millis(100),
                drop_missing_table: base_table,
                drop_missing_column: base_col,
                ..Default::default()
            },
            cancel.clone(),
        )
        .unwrap()
        .with_coalesce(crate::config::BatchingConfig {
            enabled: coalesce,
            max_rows: 100,
            max_wait_ms: 15,
            drop_missing_table: base_table,
            drop_missing_column: base_col,
            ..Default::default()
        })
        .with_telemetry(telemetry.clone());
        let handle = tokio::spawn(loop_.run());
        (handle, cancel, telemetry)
    }

    async fn wait_drop_flag(what: &str, mut cond: impl FnMut() -> bool) {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(8);
        while !cond() {
            if tokio::time::Instant::now() >= deadline {
                panic!("таймаут ожидания: {what}");
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    fn route_drop_ov(
        table: Option<bool>,
        col: Option<bool>,
    ) -> Option<rouse_core::RouteBatchingOverride> {
        Some(rouse_core::RouteBatchingOverride {
            drop_missing_table: table,
            drop_missing_column: col,
            ..Default::default()
        })
    }

    #[test]
    fn effective_drop_flags_reads_live_snapshot_and_normalizes_shard_stream() {
        let ch_url = "http://127.0.0.1:18123";
        let store = Arc::new(rouse_core::SnapshotStore::default());
        store
            .activate(
                None,
                drop_test_snapshot(
                    1,
                    ch_url,
                    &[("db.keep_t", route_drop_ov(Some(false), Some(true)))],
                ),
            )
            .unwrap();
        let router = Arc::new(crate::router::Router::new(
            store,
            crate::router::RouterConfig::default(),
        ));
        // Суффикс шарда @0 в metadata.stream и явный target Shard(0) ссылаются на базовый маршрут.
        assert_eq!(
            effective_drop_flags(
                Some(&router),
                "db.keep_t@0",
                RouteTarget::DefaultPool,
                true,
                false
            ),
            (false, true)
        );
        assert_eq!(
            effective_drop_flags(
                Some(&router),
                "db.keep_t",
                RouteTarget::Shard(0),
                true,
                false
            ),
            (false, true)
        );
        // Незаданный поток или отсутствующий router -> глобальная база.
        assert_eq!(
            effective_drop_flags(
                Some(&router),
                "db.other",
                RouteTarget::DefaultPool,
                true,
                false
            ),
            (true, false)
        );
        assert_eq!(
            effective_drop_flags(None, "db.keep_t", RouteTarget::DefaultPool, true, false),
            (true, false)
        );

        // TOML формат `[routes."db.t".batching]` подтверждён десериализацией секции в RouteBatchingOverride.
        let toml_val: toml::Value = toml::from_str(
            "[routes.\"db.t\".batching]\ndrop_missing_table = false\ndrop_missing_column = false\n",
        )
        .unwrap();
        let ov: rouse_core::RouteBatchingOverride = toml_val["routes"]["db.t"]["batching"]
            .clone()
            .try_into()
            .unwrap();
        assert_eq!(ov.effective_drop_missing(true, true), (false, false));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn route_drop_missing_table_override_vs_global_in_direct_and_coalesce() {
        for coalesce in [false, true] {
            // Сценарий 1: глобально drop=true, на маршруте override Some(false) -> НЕ выбрасывается, ретраится.
            {
                let ch = DropFlagChMock::start(60).await;
                let store = Arc::new(rouse_core::SnapshotStore::default());
                store
                    .activate(
                        None,
                        drop_test_snapshot(
                            1,
                            &ch.url,
                            &[
                                ("db.keep_t", route_drop_ov(Some(false), None)),
                                ("db.plain", None),
                            ],
                        ),
                    )
                    .unwrap();
                let outbox = Arc::new(InMemoryOutbox::new(64 << 20));
                append_drop_test_entries(&outbox, "db.keep_t", 2).await;
                let (handle, cancel, telemetry) = spawn_drop_test_loop(
                    Arc::clone(&outbox),
                    Arc::clone(&store),
                    &ch.url,
                    true,
                    true,
                    coalesce,
                );
                // Ждём минимум 2 обращения к CH на кадр (исходная попытка + отложенный ретрай).
                wait_drop_flag(
                    "ретраи override=false при глобальном true",
                    || ch.attempts.load(Ordering::Relaxed) >= 4,
                )
                .await;
                tokio::time::sleep(Duration::from_millis(80)).await;
                let cp = outbox.checkpoint().await.unwrap();
                assert_eq!(
                    cp.dlq_count, 0,
                    "coalesce={coalesce}: override=false не в DLQ"
                );
                assert_eq!(
                    cp.pending_count, 2,
                    "coalesce={coalesce}: кадры override=false живы в Outbox"
                );
                assert_eq!(
                    telemetry.delivery_dropped(ValueDropReason::UnknownTable),
                    0,
                    "coalesce={coalesce}: unknown_table drop метрика не растёт"
                );
                cancel.cancel();
                handle.await.unwrap();
            }

            // Сценарий 2: глобально drop=false, на маршруте override Some(true) -> выбрасывается в drop.
            {
                let ch = DropFlagChMock::start(60).await;
                let store = Arc::new(rouse_core::SnapshotStore::default());
                store
                    .activate(
                        None,
                        drop_test_snapshot(
                            1,
                            &ch.url,
                            &[
                                ("db.drop_t", route_drop_ov(Some(true), None)),
                                ("db.keep_t", None),
                            ],
                        ),
                    )
                    .unwrap();
                let outbox = Arc::new(InMemoryOutbox::new(64 << 20));
                append_drop_test_entries(&outbox, "db.drop_t", 3).await;
                // Поток без override наследует глобальный false -> тоже остаётся ретраиться.
                append_drop_test_entries(&outbox, "db.keep_t", 1).await;
                let (handle, cancel, telemetry) = spawn_drop_test_loop(
                    Arc::clone(&outbox),
                    Arc::clone(&store),
                    &ch.url,
                    false,
                    true,
                    coalesce,
                );
                wait_drop_flag(
                    "drop по override=true при глобальном false",
                    || telemetry.delivery_dropped(ValueDropReason::UnknownTable) == 3,
                )
                .await;
                wait_drop_flag(
                    "повторный ретрай наследующего маршрута",
                    || ch.attempts.load(Ordering::Relaxed) >= 5,
                )
                .await;
                tokio::time::sleep(Duration::from_millis(100)).await;
                let cp = outbox.checkpoint().await.unwrap();
                assert_eq!(cp.dlq_count, 0, "coalesce={coalesce}: drop без DLQ");
                assert_eq!(
                    cp.pending_count, 1,
                    "coalesce={coalesce}: только поток без override остаётся Pending"
                );
                assert_eq!(telemetry.delivery_dropped(ValueDropReason::UnknownTable), 3);
                let prom = telemetry.render_prometheus();
                assert!(
                    prom.contains("rouse_delivery_dropped_total{reason=\"unknown_table\"} 3"),
                    "prometheus unknown_table=3 ожидался, coalesce={coalesce}"
                );
                cancel.cancel();
                handle.await.unwrap();
            }
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn route_drop_missing_table_hot_reload_via_snapshot_store_without_restart() {
        for coalesce in [false, true] {
            let ch = DropFlagChMock::start(60).await;
            let store = Arc::new(rouse_core::SnapshotStore::default());
            store
                .activate(
                    None,
                    drop_test_snapshot(
                        1,
                        &ch.url,
                        &[("db.hot_t", route_drop_ov(Some(true), None))],
                    ),
                )
                .unwrap();
            let hash1 = store.load().bundle_hash;
            let outbox = Arc::new(InMemoryOutbox::new(64 << 20));
            let (handle, cancel, telemetry) = spawn_drop_test_loop(
                Arc::clone(&outbox),
                Arc::clone(&store),
                &ch.url,
                true,
                true,
                coalesce,
            );

            // 1) Пакет 1: route override Some(true) -> выброшен в drop.
            append_drop_test_entries(&outbox, "db.hot_t", 2).await;
            wait_drop_flag(
                "первый пакет выброшен до hot-reload",
                || telemetry.delivery_dropped(ValueDropReason::UnknownTable) == 2,
            )
            .await;
            let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
            while outbox.checkpoint().await.unwrap().pending_count != 0 {
                assert!(tokio::time::Instant::now() < deadline);
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            let attempts_after_drop = ch.attempts.load(Ordering::Relaxed);

            // 2) На том же живом SnapshotStore и БЕЗ рестарта DeliveryLoop активируем gen 2 с Some(false).
            store
                .activate(
                    Some(hash1),
                    drop_test_snapshot(
                        2,
                        &ch.url,
                        &[("db.hot_t", route_drop_ov(Some(false), None))],
                    ),
                )
                .unwrap();
            let hash2 = store.load().bundle_hash;
            assert_ne!(
                hash1, hash2,
                "bundle_hash обязан измениться от route batching"
            );

            append_drop_test_entries(&outbox, "db.hot_t", 2).await;
            // Второй пакет должен уйти в ретрай (несколько попыток INSERT) и остаться Pending.
            wait_drop_flag(
                "второй пакет ретраится после hot-reload override=false",
                || ch.attempts.load(Ordering::Relaxed) >= attempts_after_drop + 4,
            )
            .await;
            tokio::time::sleep(Duration::from_millis(80)).await;
            let cp = outbox.checkpoint().await.unwrap();
            assert_eq!(
                telemetry.delivery_dropped(ValueDropReason::UnknownTable),
                2,
                "coalesce={coalesce}: после hot-reload override=false второй пакет НЕ выброшен"
            );
            assert_eq!(cp.pending_count, 2);
            assert_eq!(cp.dlq_count, 0);

            // 3) Обратный hot-reload gen 3: override снова None -> наследует глобальный true, кадры снимаются.
            store
                .activate(
                    Some(hash2),
                    drop_test_snapshot(3, &ch.url, &[("db.hot_t", None)]),
                )
                .unwrap();
            let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
            while telemetry.delivery_dropped(ValueDropReason::UnknownTable) != 4 {
                assert!(
                    tokio::time::Instant::now() < deadline,
                    "coalesce={coalesce}: третий пакет обязан выброситься после отката override"
                );
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            let cp = outbox.checkpoint().await.unwrap();
            assert_eq!(cp.pending_count, 0);
            assert_eq!(cp.dlq_count, 0);

            cancel.cancel();
            handle.await.unwrap();
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn route_drop_missing_column_override_vs_global_in_direct_and_coalesce() {
        for coalesce in [false, true] {
            // Глобально drop_column=true: override Some(false) отменяет выброс (уходит в прежний путь DLQ),
            // поток без override выбрасывается по unknown_column.
            {
                let ch = DropFlagChMock::start(16).await;
                let store = Arc::new(rouse_core::SnapshotStore::default());
                store
                    .activate(
                        None,
                        drop_test_snapshot(
                            1,
                            &ch.url,
                            &[
                                ("db.col_keep", route_drop_ov(None, Some(false))),
                                ("db.col_drop", None),
                            ],
                        ),
                    )
                    .unwrap();
                let outbox = Arc::new(InMemoryOutbox::new(64 << 20));
                append_drop_test_entries(&outbox, "db.col_keep", 2).await;
                append_drop_test_entries(&outbox, "db.col_drop", 2).await;
                let (handle, cancel, telemetry) = spawn_drop_test_loop(
                    Arc::clone(&outbox),
                    Arc::clone(&store),
                    &ch.url,
                    true,
                    true,
                    coalesce,
                );
                wait_drop_flag(
                    "override=false по 16 уходит не-drop путём, наследник выброшен",
                    || telemetry.delivery_dropped(ValueDropReason::UnknownColumn) == 2,
                )
                .await;
                let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
                while outbox.checkpoint().await.unwrap().dlq_count != 2 {
                    assert!(tokio::time::Instant::now() < deadline);
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
                let cp = outbox.checkpoint().await.unwrap();
                assert_eq!(cp.pending_count, 0);
                assert_eq!(cp.dlq_count, 2);
                assert_eq!(
                    telemetry.delivery_dropped(ValueDropReason::UnknownColumn),
                    2
                );
                assert_eq!(telemetry.delivery_dropped(ValueDropReason::UnknownTable), 0);
                cancel.cancel();
                handle.await.unwrap();
            }

            // Глобально drop_column=false, на маршруте override Some(true) -> код 16 выбрасывается в drop.
            {
                let ch = DropFlagChMock::start(16).await;
                let store = Arc::new(rouse_core::SnapshotStore::default());
                store
                    .activate(
                        None,
                        drop_test_snapshot(
                            1,
                            &ch.url,
                            &[("db.col_drop", route_drop_ov(None, Some(true)))],
                        ),
                    )
                    .unwrap();
                let outbox = Arc::new(InMemoryOutbox::new(64 << 20));
                append_drop_test_entries(&outbox, "db.col_drop", 2).await;
                let (handle, cancel, telemetry) = spawn_drop_test_loop(
                    Arc::clone(&outbox),
                    Arc::clone(&store),
                    &ch.url,
                    true,
                    false,
                    coalesce,
                );
                wait_drop_flag(
                    "override=true по 16 выбрасывает вопреки глобальному false",
                    || telemetry.delivery_dropped(ValueDropReason::UnknownColumn) == 2,
                )
                .await;
                tokio::time::sleep(Duration::from_millis(60)).await;
                let cp = outbox.checkpoint().await.unwrap();
                assert_eq!(cp.dlq_count, 0);
                assert_eq!(cp.pending_count, 0);
                assert_eq!(
                    telemetry.delivery_dropped(ValueDropReason::UnknownColumn),
                    2
                );
                cancel.cancel();
                handle.await.unwrap();
            }
        }
    }

    struct Root252Then60Replica {
        calls: AtomicU64,
    }

    impl Egress for Root252Then60Replica {
        async fn send(&self, _batch: EgressBatch) -> Result<rouse_core::DeliveryAck, EgressError> {
            if self.calls.fetch_add(1, Ordering::Relaxed) == 0 {
                return Err(err_252_partitions());
            }
            Err(EgressError::Permanent {
                http_status: Some(404),
                code: Some(60),
                message: "Code: 60. Unknown table".into(),
            })
        }
    }

    async fn run_252_then_slice60_case(
        base_table: bool,
        route_table: Option<bool>,
    ) -> (bool, u64, u64, u64, u64) {
        let outbox = Arc::new(InMemoryOutbox::new(64 << 20));
        let entry = make_multirow_values_entry(BatchId::new(), 500, false);
        append_entries(&outbox, std::slice::from_ref(&entry)).await;

        let store = Arc::new(rouse_core::SnapshotStore::default());
        store
            .activate(
                None,
                drop_test_snapshot(
                    1,
                    "http://127.0.0.1:1",
                    &[("db.parts", route_drop_ov(route_table, None))],
                ),
            )
            .unwrap();
        let replica: Arc<dyn crate::router::DynEgress> = Arc::new(Root252Then60Replica {
            calls: AtomicU64::new(0),
        });
        let factory: Arc<crate::router::ReplicaClientFactory> =
            Arc::new(move |_cfg, _idx| Ok(Arc::clone(&replica)));
        let router = Arc::new(crate::router::Router::with_client_factory(
            store,
            crate::router::RouterConfig::default(),
            factory,
        ));
        // Переиспользуем корневой egress для одиночного мока не нужен: путь с router идёт в replica.
        let fallback_egress = Root252Then60Replica {
            calls: AtomicU64::new(1000),
        };

        let cancel = CancellationToken::new();
        let stats = DeliveryStats::default();
        let telemetry = Telemetry::new();
        let mut dcfg = test_delivery_config();
        dcfg.drop_missing_table = base_table;
        let observers = DeliveryObservers {
            stats: &stats,
            telemetry: Some(&telemetry),
        };
        let mut split_out = None;
        let completion = deliver_unit(
            &*outbox,
            &fallback_egress,
            Some(&router),
            DeliverUnitBatch {
                entries: std::slice::from_ref(&entry),
                pre_encoded: None,
                is_merged: false,
            },
            &dcfg,
            &cancel,
            observers,
            &mut split_out,
        )
        .await;
        let cp = outbox.checkpoint().await.unwrap();
        (
            matches!(completion, UnitCompletion::Pending { .. }),
            cp.pending_count,
            cp.dlq_count,
            telemetry.delivery_dropped(ValueDropReason::UnknownTable),
            stats.dlq(),
        )
    }

    #[tokio::test]
    async fn code_252_slices_respect_route_drop_missing_override_both_directions() {
        // 1) Глобальный drop_missing_table=true, но route override Some(false):
        // 252 на корне -> срезы получают 60 -> кадр НЕ выбрасывается в unknown_table, остаётся Pending.
        let (is_pending, pending, dlq, dropped, stats_dlq) =
            run_252_then_slice60_case(true, Some(false)).await;
        assert!(
            is_pending && pending == 1 && dlq == 0 && stats_dlq == 0 && dropped == 0,
            "override=false на срезах 252->60 обязан оставить кадр Pending без выброса, \
             факт: is_pending={is_pending} pending={pending} dlq={dlq} dropped_unknown_table={dropped}"
        );

        // 2) Наоборот: глобальный false, route override Some(true) -> срезы 60 выбрасываются по unknown_table.
        let (is_pending2, pending2, dlq2, dropped2, stats_dlq2) =
            run_252_then_slice60_case(false, Some(true)).await;
        assert!(
            !is_pending2 && pending2 == 0 && dlq2 == 0 && stats_dlq2 == 0 && dropped2 == 1,
            "override=true на срезах 252->60 обязан выбросить кадр в unknown_table, \
             факт: is_pending={is_pending2} pending={pending2} dropped_unknown_table={dropped2}"
        );

        // 3) Контроль без override (None) при глобальном true: прежнее поведение выброса сохранено.
        let (is_pending3, pending3, _dlq3, dropped3, _s3) =
            run_252_then_slice60_case(true, None).await;
        assert!(
            !is_pending3 && pending3 == 0 && dropped3 == 1,
            "при override=None и глобальном true выброс обязан сохраняться, \
             факт: is_pending={is_pending3} pending={pending3} dropped={dropped3}"
        );
    }
}
