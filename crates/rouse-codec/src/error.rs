use thiserror::Error;

use rouse_core::SchemaId;

/// Ошибки компиляции схем и декодирования.
#[derive(Debug, Error)]
pub enum CodecError {
    /// Неизвестная схема.
    #[error("неизвестная схема {0}")]
    UnknownSchema(SchemaId),
    /// Ошибка компиляции схемы при prepare.
    #[error("ошибка компиляции схемы {id}: {reason}")]
    CompileSchema {
        /// Идентификатор схемы.
        id: SchemaId,
        /// Причина.
        reason: String,
    },
    /// Ошибка валидации или разбора входного сообщения.
    #[error("ошибка декодирования: {0}")]
    Decode(String),
    /// Входной кадр превысил максимально допустимый размер.
    #[error("размер кадра {actual} превысил лимит {limit} байт")]
    FrameTooLarge {
        /// Фактический размер.
        actual: usize,
        /// Лимит.
        limit: usize,
    },
    /// Входной буфер не соответствует схеме.
    #[error("сообщение не прошло валидацию схемы: {0}")]
    Validation(String),
    /// После одиночного бинарного сообщения остались непрочитанные байты.
    #[error("лишние байты после одиночного сообщения: {trailing} байт")]
    TrailingBytes {
        /// Число непрочитанных байт.
        trailing: usize,
    },
    /// Ошибка кодирования колоночного батча (Arrow IPC, ClickHouse Native/RowBinary, сжатие).
    #[error("ошибка кодирования: {0}")]
    Encode(String),
}

/// Ошибки компиляции и исполнения трансформаций.
#[derive(Debug, Error)]
pub enum TransformError {
    /// Программа не скомпилировалась или содержит недетерминированные/запрещённые операции.
    #[error("ошибка компиляции трансформации {name:?}: {reason}")]
    Compile {
        /// Имя программы.
        name: String,
        /// Диагностика компилятора.
        reason: String,
    },
    /// Превышен лимит ресурсов.
    #[error("трансформация {name:?} превысила лимит {resource}: {detail}")]
    LimitExceeded {
        /// Имя программы.
        name: String,
        /// Вид ресурса (`bytes`, `rows`, `time`).
        resource: &'static str,
        /// Подробности.
        detail: String,
    },
    /// Ошибка исполнения на конкретном батче (маршрутизируется по error policy, не ретраится вслепую).
    #[error("ошибка исполнения трансформации {name:?}: {reason}")]
    Runtime {
        /// Имя программы.
        name: String,
        /// Причина.
        reason: String,
    },
    /// Исчерпаны воркеры и очередь общего пула исполнения (retryable backpressure).
    #[error("пул исполнения трансформации {name:?} перегружен: повторите попытку позже")]
    Overloaded {
        /// Имя программы.
        name: String,
    },
}

impl TransformError {
    /// Возвращает `true`, если ошибка является временной перегрузкой и допускает retry.
    pub fn is_retryable(&self) -> bool {
        matches!(self, Self::Overloaded { .. })
    }
}
