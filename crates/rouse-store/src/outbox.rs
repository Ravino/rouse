use std::future::Future;

use bytes::Bytes;
use serde::{Deserialize, Serialize};

use rouse_core::{BatchId, BatchMetadata};

use crate::error::OutboxError;

/// Режим долговечности при `append`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Durability {
    /// Групповой `fdatasync` перед подтверждением клиенту (режим по умолчанию).
    GroupSync,
    /// Явно ослабленный режим без гарантии пережить потерю питания.
    Relaxed,
}

/// Per-table квоты на объём и число незавершённых записей в WAL.
///
/// Квоты передаются вместе с записью из актуального снимка маршрутов и не сохраняются
/// в кадре WAL: формат кадров v1/v2 и `BatchMetadata` не меняются.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct TableQuota {
    /// Максимальный объём незавершённых кадров потока в байтах (`None` или `Some(0)` — без лимита).
    pub max_outbox_bytes: Option<u64>,
    /// Максимальное число незавершённых батчей потока (`None` или `Some(0)` — без лимита).
    pub max_pending_batches: Option<usize>,
}

/// Вид сырого тела кадра для доставки и склейки (не путать с `PayloadFormat`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
#[repr(u8)]
pub enum BodyKind {
    /// Стандартная интерпретация по `metadata.format` (ArrowIpc/Native/старый RawBytes/...).
    #[default]
    Standard = 0,
    /// Кортежи ClickHouse `VALUES` (`(...),(...)`), payload хранится как `PayloadFormat::RawBytes`.
    ValuesTuples = 1,
    /// Те же кортежи `VALUES`, но с явным клиентским переопределением
    /// `input_format_values_interpret_expressions=1` для URL ClickHouse.
    ///
    /// Хранится в том же байте `body_kind` расширения v3/v4 (`2`), поэтому дефолтные кадры
    /// (`Standard = 0` и `ValuesTuples = 1`) остаются побайтово неизменными.
    ValuesTuplesInterpret = 2,
}

impl BodyKind {
    /// `true` для любого сырого тела `FORMAT Values` (с переопределением выражений или без).
    pub const fn is_values_tuples(self) -> bool {
        matches!(self, Self::ValuesTuples | Self::ValuesTuplesInterpret)
    }
}

/// Параметры записи нового батча в Outbox.
#[derive(Debug, Clone)]
pub struct NewOutboxEntry {
    /// Неизменяемые метаданные батча.
    pub metadata: BatchMetadata,
    /// Нормализованный колоночный payload (первоначально Arrow IPC).
    pub payload: Bytes,
    /// Упорядоченный список колонок тела (`Vec::new()` — порядок колонок таблицы CH).
    pub columns: Vec<String>,
    /// Вид тела кадра для доставки и склейки.
    pub body_kind: BodyKind,
    /// Требуемый режим долговечности.
    pub durability: Durability,
    /// Квоты потока на момент приёма (только для in-memory admission, в WAL не сериализуются).
    pub table_quota: TableQuota,
    /// W3C trace-контекст, сохраняемый sidecar-блоком WAL frame v2.
    #[cfg(feature = "otel")]
    pub trace_context: Option<rouse_core::TraceContext>,
}

/// Подтверждение записи батча в Outbox.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OutboxAck {
    /// Идентификатор батча.
    pub batch_id: BatchId,
    /// Монотонный номер записи (позиция в журнале).
    pub sequence: u64,
    /// Фактически записанный объём кадра в байтах.
    pub frame_bytes: u64,
    /// Применённый режим долговечности.
    pub durability: Durability,
}

/// Запись Outbox при чтении по курсору.
#[derive(Debug, Clone)]
pub struct OutboxEntry {
    /// Метаданные.
    pub metadata: BatchMetadata,
    /// Payload.
    pub payload: Bytes,
    /// Номер записи.
    pub sequence: u64,
    /// Упорядоченный список колонок тела (`Vec::new()` — порядок колонок таблицы CH).
    pub columns: Vec<String>,
    /// Вид тела кадра для доставки и склейки.
    pub body_kind: BodyKind,
    /// Восстановленный из WAL frame v2 trace-контекст (для кадров v1 — `None`).
    #[cfg(feature = "otel")]
    pub trace_context: Option<rouse_core::TraceContext>,
}

/// Позиция чтения в Outbox (непрозрачный курсор).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct OutboxCursor {
    /// Начать чтение с этого порядкового номера (включительно).
    pub from_sequence: u64,
}

impl Default for OutboxCursor {
    fn default() -> Self {
        Self { from_sequence: 1 }
    }
}

/// Ограничения одного чтения по курсору.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReadLimits {
    /// Максимум записей за вызов.
    pub max_entries: usize,
    /// Максимум суммарных байт payload.
    pub max_bytes: u64,
}

impl Default for ReadLimits {
    fn default() -> Self {
        Self {
            max_entries: 128,
            max_bytes: 8 << 20,
        }
    }
}

/// Причина перевода батча в DLQ.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DlqReason {
    /// Класс ошибки (например, `clickhouse_permanent`, `poison_record`).
    pub category: String,
    /// HTTP-статус ClickHouse, если применимо.
    pub http_status: Option<u16>,
    /// Код исключения ClickHouse (например, 16/55/60).
    pub clickhouse_code: Option<u32>,
    /// Санитизированное описание.
    pub message: String,
}

impl DlqReason {
    /// Создаёт причину DLQ по постоянной ошибке ClickHouse.
    pub fn clickhouse_permanent(
        http_status: Option<u16>,
        code: Option<u32>,
        message: String,
    ) -> Self {
        Self {
            category: "clickhouse_permanent".to_owned(),
            http_status,
            clickhouse_code: code,
            message,
        }
    }
}

/// Запись в DLQ с возможностью наблюдаемого решения оператора.
#[derive(Debug, Clone)]
pub struct DlqEntry {
    /// Исходная запись.
    pub entry: OutboxEntry,
    /// Причина отклонения.
    pub reason: DlqReason,
}

/// Состояние непрерывного чекпоинта Outbox.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Checkpoint {
    /// Максимальный выданный порядковый номер.
    pub last_sequence: u64,
    /// Непрерывный префикс завершённых записей: все `sequence <= contiguous_sequence`
    /// доставлены или переведены в DLQ и могут быть удалены retention'ом.
    pub contiguous_sequence: u64,
    /// Число ещё не подтверждённых батчей (ни доставленных, ни переведённых в DLQ).
    pub pending_count: u64,
    /// Общее число записей, переведённых в DLQ.
    pub dlq_count: u64,
    /// Занятый объём всех удерживаемых записей в байтах (включая разрешённые до gap).
    pub pending_bytes: u64,
    /// Временная метка самой старой незавершённой записи (Unix ms), если есть.
    pub oldest_unacked_unix_ms: Option<u64>,
}

/// Итог восстановления после перезапуска.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RecoveryState {
    /// Восстановленный чекпоинт.
    pub checkpoint: Checkpoint,
    /// Число записей, подлежащих повторной отправке.
    pub replayable_count: u64,
    /// Число карантинных сегментов/записей.
    pub quarantined_count: u64,
}

/// Контракт локального Outbox.
///
/// `append` подтверждает запись клиенту только после выбранной долговечности (по умолчанию
/// group `fdatasync`). `mark_delivered` и `mark_dlq` двигают `contiguous_sequence` строго
/// по непрерывному префиксу: успешная отправка батча 2 при незавершённом батче 1 не даёт
/// retention удалить батч 1.
///
/// [`Self::append_dlq`] записывает батч сразу в DLQ, не делая его видимым для обычного чтения.
pub trait Outbox: Send + Sync {
    /// Записывает батч и возвращает подтверждение после обеспечения долговечности.
    fn append(
        &self,
        entry: NewOutboxEntry,
    ) -> impl Future<Output = Result<OutboxAck, OutboxError>> + Send;

    /// Записывает батч и атомарно переводит его в durable DLQ с указанной причиной.
    ///
    /// В отличие от раздельных [`Self::append`] и [`Self::mark_dlq`] исключает гонку,
    /// при которой фоновый цикл доставки успевает прочитать запись как обычный `Pending`-батч
    /// и перезаписать категорию DLQ. Дисковый WAL выполняет обе операции одной командой
    /// actor'а без изменения формата кадров.
    fn append_dlq(
        &self,
        entry: NewOutboxEntry,
        reason: DlqReason,
    ) -> impl Future<Output = Result<OutboxAck, OutboxError>> + Send {
        async move {
            let ack = self.append(entry).await?;
            self.mark_dlq(ack.batch_id, reason).await?;
            Ok(ack)
        }
    }

    /// Читает записи начиная с курсора для асинхронной доставки.
    fn read(
        &self,
        cursor: OutboxCursor,
        limits: ReadLimits,
    ) -> impl Future<Output = Result<Vec<OutboxEntry>, OutboxError>> + Send;

    /// Отмечает батч успешно доставленным в ClickHouse.
    fn mark_delivered(
        &self,
        batch_id: BatchId,
    ) -> impl Future<Output = Result<(), OutboxError>> + Send;

    /// Пакетно подтверждает доставленные батчи. Семантика доставки та же, что у повторных
    /// `mark_delivered`, но реализация Outbox может зафиксировать пачку атомарно одной записью
    /// журнала и одним `fdatasync`.
    /// Пустой список — мгновенный `Ok(())`.
    fn mark_delivered_many(
        &self,
        batch_ids: &[BatchId],
    ) -> impl Future<Output = Result<(), OutboxError>> + Send {
        async move {
            for &batch_id in batch_ids {
                self.mark_delivered(batch_id).await?;
            }
            Ok(())
        }
    }

    /// Возвращает подтверждение уже известного батча по `batch_id`, если он присутствует в Outbox.
    ///
    /// Используется при обработке `OutboxError::DuplicateBatch` для идемпотентного ACK.
    /// Реализация по умолчанию возвращает `None`.
    fn lookup_batch(&self, batch_id: BatchId) -> impl Future<Output = Option<OutboxAck>> + Send {
        async move {
            let _ = batch_id;
            None
        }
    }

    /// Переводит батч с постоянной ошибкой в durable DLQ и поднимает сигнал тревоги.
    fn mark_dlq(
        &self,
        batch_id: BatchId,
        reason: DlqReason,
    ) -> impl Future<Output = Result<(), OutboxError>> + Send;

    /// Возвращает текущее состояние непрерывного чекпоинта.
    fn checkpoint(&self) -> impl Future<Output = Result<Checkpoint, OutboxError>> + Send;

    /// Восстанавливает состояние после рестарта без пересчёта маршрутов по новой схеме.
    fn recover(&self) -> impl Future<Output = Result<RecoveryState, OutboxError>> + Send;
}
