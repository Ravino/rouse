use thiserror::Error;

use rouse_core::BatchId;

/// Ошибки Outbox/WAL.
#[derive(Debug, Error)]
pub enum OutboxError {
    /// Недостаточно места на диске или в памяти; клиент получает retryable backpressure.
    #[error("переполнен Outbox: запрошено {requested} байт, доступно {available}")]
    StorageFull {
        /// Запрошенный объём.
        requested: u64,
        /// Доступный остаток.
        available: u64,
    },
    /// Outbox остановлен.
    #[error("Outbox остановлен")]
    Stopped,
    /// Каталог WAL уже открыт другим экземпляром `WalOutbox`.
    #[error("каталог Outbox/WAL {0} уже заблокирован другим процессом")]
    Locked(std::path::PathBuf),
    /// Батч с таким ID уже записан; возвращается идемпотентный результат.
    #[error("дубликат batch_id {0}")]
    DuplicateBatch(BatchId),
    /// Батч не найден по идентификатору.
    #[error("батч {0} не найден в Outbox")]
    UnknownBatch(BatchId),
    /// Повреждён кадр посередине сегмента (quarantine, а не молчаливый пропуск).
    #[error("повреждён кадр WAL на смещении {offset}: {reason}")]
    CorruptFrame {
        /// Смещение в сегменте.
        offset: u64,
        /// Причина.
        reason: String,
    },
    /// Некорректный курсор чтения.
    #[error("некорректный курсор чтения: {0}")]
    InvalidCursor(String),
    /// Ошибка ввода-вывода.
    #[error("ошибка ввода-вывода Outbox: {0}")]
    Io(#[from] std::io::Error),
    /// Ошибка сериализации метаданных.
    #[error("ошибка кодирования метаданных: {0}")]
    Codec(String),
    /// Переполнение арифметики при расчёте размера кадра WAL.
    #[error("размер кадра WAL превысил допустимый диапазон u64")]
    FrameOverflow,
    /// Не удалось откатить хвост журнала или переоткрыть файл после атомарной замены;
    /// WAL переводится в fail-stop режим.
    #[error("фатальная ошибка состояния журнала WAL: {0}")]
    Broken(String),
    /// Недопустимый переход состояния записи Outbox (например, `Dlq -> Delivered`).
    #[error("недопустимый переход записи {batch_id} из состояния {current} в {requested}")]
    InvalidTransition {
        /// Идентификатор батча.
        batch_id: BatchId,
        /// Текущее состояние.
        current: &'static str,
        /// Запрошенное состояние.
        requested: &'static str,
    },
}
