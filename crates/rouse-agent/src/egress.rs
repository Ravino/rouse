use std::future::Future;
use std::time::Duration;

use bytes::Bytes;
use serde::{Deserialize, Serialize};
use thiserror::Error;

use rouse_core::{BatchMetadata, DeliveryAck, TraceContext};

/// Целевой канал доставки батча.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum EgressTarget {
    /// Прямой HTTP POST в ClickHouse (`wait_end_of_query=1`).
    DirectHttp,
    /// Bidirectional RouseStream через Rouse Edge.
    RouseEdge,
}

/// Формат `FORMAT ...` в SQL INSERT для ClickHouse.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InsertFormat {
    /// ClickHouse `FORMAT Native` (блочный формат с заголовками).
    Native,
    /// ClickHouse `FORMAT RowBinary` (позиционный поток строк).
    RowBinary,
    /// ClickHouse `FORMAT Values` (кортежи `(…),(…)`).
    Values,
    /// ClickHouse `FORMAT JSONEachRow` (NDJSON).
    JsonEachRow,
}

impl InsertFormat {
    /// Имя формата в SQL `FORMAT ...`.
    pub const fn sql_name(self) -> &'static str {
        match self {
            Self::Native => "Native",
            Self::RowBinary => "RowBinary",
            Self::Values => "Values",
            Self::JsonEachRow => "JSONEachRow",
        }
    }
}

/// Неизменяемый батч для одной попытки доставки.
///
/// При повторе (`attempt + 1`) `batch_id` и `dedup_token` сохраняются, а `query_id`
/// генерируется заново на каждую попытку.
#[derive(Debug, Clone)]
pub struct EgressBatch {
    /// Метаданные батча, зафиксированные в WAL.
    pub metadata: BatchMetadata,
    /// Полезная нагрузка (Native, RowBinary, Values или JSONEachRow для ClickHouse).
    pub payload: Bytes,
    /// Явный упорядоченный список колонок для `INSERT INTO table (col1, col2, ...)`
    /// (`None` — INSERT без списка колонок, например для `Native` passthrough или порядка таблицы).
    pub columns: Option<std::sync::Arc<[String]>>,
    /// Явный формат `FORMAT ...` в SQL: имеет приоритет над `metadata.format` и означает,
    /// что `payload` уже содержит готовые сырые байты этого формата (Arrow-кодер не вызывается).
    pub insert_format: Option<InsertFormat>,
    /// Эффективное значение URL-параметра ClickHouse `input_format_values_interpret_expressions`
    /// для итогового `FORMAT Values` (`false` — `0` по умолчанию, `true` — `1` по явному выбору клиента).
    /// На итоговые форматы, отличные от `Values`, не влияет (параметр не добавляется).
    pub values_interpret_expressions: bool,
    /// Фиксирует склейку всего INSERT в ровно один блок на стороне sink ClickHouse
    /// (`min_insert_block_size_rows`/`bytes` в SQL `SETTINGS`): ошибка 252 проверяется до записи
    /// любого part'а, исключая частичный коммит ранних блоков большого merged батча.
    pub pin_single_insert_block: bool,
    /// Стабильный `insert_deduplication_token`.
    pub dedup_token: String,
    /// Номер попытки доставки (0 — первая).
    pub attempt: u32,
    /// Уникальный per-attempt `query_id`.
    pub query_id: String,
    /// Выбранный канал доставки.
    pub target: EgressTarget,
    /// Родительский W3C-контекст спана `rouse.delivery` (только с фичей `otel`).
    #[cfg(feature = "otel")]
    pub trace_context: Option<TraceContext>,
    /// Идентификатор пула маршрутизации для атрибута `rouse.pool` (только с фичей `otel`).
    #[cfg(feature = "otel")]
    pub trace_pool: Option<String>,
}

impl EgressBatch {
    /// Создаёт попытку отправки батча.
    pub fn new(
        metadata: BatchMetadata,
        payload: Bytes,
        attempt: u32,
        target: EgressTarget,
    ) -> Self {
        let dedup_token = metadata.batch_id.dedup_token();
        let query_id = format!("rouse-{dedup_token}-{attempt}-{}", BatchIdGen::next());
        Self {
            metadata,
            payload,
            columns: None,
            insert_format: None,
            values_interpret_expressions: false,
            pin_single_insert_block: false,
            dedup_token,
            attempt,
            query_id,
            target,
            #[cfg(feature = "otel")]
            trace_context: None,
            #[cfg(feature = "otel")]
            trace_pool: None,
        }
    }

    /// Задаёт явный список колонок INSERT в порядке колонок `payload`.
    pub fn with_columns(mut self, columns: std::sync::Arc<[String]>) -> Self {
        self.columns = Some(columns);
        self
    }

    /// Задаёт явный `FORMAT ...` для уже готового сырого `payload`.
    pub fn with_insert_format(mut self, format: InsertFormat) -> Self {
        self.insert_format = Some(format);
        self
    }

    /// Задаёт значение URL-параметра `input_format_values_interpret_expressions` для `FORMAT Values`.
    pub fn with_values_interpret_expressions(mut self, interpret: bool) -> Self {
        self.values_interpret_expressions = interpret;
        self
    }

    /// Включает SQL `SETTINGS` склейку одного блока INSERT для атомарного отказа по лимиту партиций.
    pub fn with_pinned_insert_block(mut self) -> Self {
        self.pin_single_insert_block = true;
        self
    }

    /// Привязывает контекст родительского спана `rouse.delivery` и пул маршрутизации.
    ///
    /// Без фичи `otel` метод не сохраняет аргументы и не изменяет размер структуры.
    pub fn with_trace(self, context: Option<TraceContext>, pool: Option<String>) -> Self {
        #[cfg(feature = "otel")]
        {
            let mut batch = self;
            batch.trace_context = context;
            batch.trace_pool = pool;
            batch
        }
        #[cfg(not(feature = "otel"))]
        {
            let _ = (context, pool);
            self
        }
    }

    /// Возвращает родительский W3C-контекст `rouse.delivery`, если фича `otel` включена.
    pub fn trace_context(&self) -> Option<&TraceContext> {
        #[cfg(feature = "otel")]
        {
            self.trace_context.as_ref()
        }
        #[cfg(not(feature = "otel"))]
        {
            None
        }
    }

    /// Возвращает идентификатор пула для trace-атрибутов, если фича `otel` включена.
    pub fn trace_pool(&self) -> Option<&str> {
        #[cfg(feature = "otel")]
        {
            self.trace_pool.as_deref()
        }
        #[cfg(not(feature = "otel"))]
        {
            None
        }
    }
}

struct BatchIdGen;

impl BatchIdGen {
    fn next() -> String {
        use std::sync::atomic::{AtomicU64, Ordering};
        static SEQ: AtomicU64 = AtomicU64::new(0);
        // У UUIDv7 первые 8 hex-символов — метка времени (не меняется десятки секунд): брать их
        // под суффикс query_id нельзя. Берём случайный хвост UUID и монотонный счётчик процесса.
        let seq = SEQ.fetch_add(1, Ordering::Relaxed);
        let hex = rouse_core::BatchId::new().dedup_token();
        format!("{}{seq:016x}", &hex[16..])
    }
}

/// Типизированная ошибка отправки.
#[derive(Debug, Error)]
pub enum EgressError {
    /// Перегрузка Edge или ClickHouse: повторить позже с backoff + jitter в том же pool/shard.
    #[error("перегрузка назначения, повтор через {retry_after:?}: {reason}")]
    Backpressure {
        /// Рекомендуемая задержка перед повтором.
        retry_after: Duration,
        /// Причина (санитизированная).
        reason: String,
    },
    /// Временная сетевая/транспортная ошибка или таймаут.
    #[error("временная ошибка доставки: {0}")]
    Transient(String),
    /// Постоянная ошибка ClickHouse: батч переводится в DLQ, а не пропускается молча.
    #[error("постоянная ошибка ClickHouse (код {code:?}): {message}")]
    Permanent {
        /// HTTP-статус, если известен.
        http_status: Option<u16>,
        /// Код исключения ClickHouse.
        code: Option<u32>,
        /// Санитизированное сообщение.
        message: String,
    },
    /// Отмена запроса (например, при shutdown до получения ACK).
    #[error("доставка отменена")]
    Cancelled,
    /// Ошибка конфигурации назначения.
    #[error("ошибка конфигурации egress: {0}")]
    Config(String),
}

impl EgressError {
    /// Возвращает `true`, если ошибку допустимо повторить в рамках исходного pool/shard.
    pub fn is_retryable(&self) -> bool {
        matches!(self, Self::Backpressure { .. } | Self::Transient(_))
    }

    /// Возвращает `true`, если батч следует перевести в DLQ.
    pub fn is_permanent(&self) -> bool {
        matches!(self, Self::Permanent { .. })
    }

    /// Возвращает `true` только для специфического Code 252
    /// `Too many partitions for single INSERT block` (блок не записан в CH вовсе),
    /// в отличие от временного `Too many parts` с тем же числовым кодом.
    pub fn is_too_many_partitions_block(&self) -> bool {
        matches!(
            self,
            Self::Backpressure { reason, .. } if is_partition_block_252_message(reason)
        )
    }

    /// Возвращает `true` только для ошибки разбора значений/формата данных CH
    /// (см. [`is_value_parse_failure`]), которую доставка изолирует дроблением окна
    /// и выбросом доказанного одиночного мусора вместо DLQ.
    pub fn is_value_parse_failure(&self) -> bool {
        match self {
            Self::Permanent { code, message, .. } => is_value_parse_failure(*code, message),
            _ => false,
        }
    }

    /// Возвращает стабильный класс ошибки для атрибута `error.type` (без текста ошибки).
    pub const fn error_type(&self) -> &'static str {
        match self {
            Self::Backpressure { .. } => "backpressure",
            Self::Transient(_) => "transient",
            Self::Permanent { .. } => "permanent",
            Self::Cancelled => "cancelled",
            Self::Config(_) => "config",
        }
    }
}

/// Признак ошибки разбора данных ClickHouse, для которой безопасно дробление окна и выброс одиночного мусора:
/// `6` (`CANNOT_PARSE_TEXT`), `26`/`27` (JSON/тип поля), `32` (`ATTEMPT_TO_READ_AFTER_EOF`),
/// `33` (`CANNOT_READ_ALL_DATA`) и `62` (`SYNTAX_ERROR`, кроме текста `Max query size exceeded`).
/// На живом CH 26.12 при `async_insert=0` все эти отказы оставляют 0 строк в таблице
/// (проверено для 6/62/33 с пином блока, с малым `min_insert_block_size_rows` и без пина).
pub fn is_value_parse_failure(code: Option<u32>, message: &str) -> bool {
    match code {
        Some(6 | 26 | 27 | 32 | 33) => true,
        Some(62) => !message.contains("Max query size exceeded"),
        _ => false,
    }
}

/// Признак текста Code 252 о превышении лимита партиций одного INSERT-блока
/// (`Too many partitions for single INSERT block` либо `Too many partitions` + `INSERT block`).
/// Сообщения `Too many parts ...` (превышение числа частей, временная нагрузка на мержи)
/// сюда намеренно не относятся, даже если в тексте встречается `more than`.
pub fn is_partition_block_252_message(message: &str) -> bool {
    !message.contains("Too many parts")
        && message.contains("Too many partitions")
        && message.contains("INSERT block")
}

/// Признак Code 252, который НЕ является лимитом партиций одного INSERT-блока
/// (`Too many parts ...` и любой прочий Code 252): такие ошибки повторяются отложенно
/// с экспоненциальным backoff без разреза по строкам и без DLQ.
pub fn is_non_partition_code_252(code: Option<u32>, message: &str) -> bool {
    code == Some(252) && !is_partition_block_252_message(message)
}

/// Ошибки CH, которые НЕ являются мусором и НЕ уходят в DLQ, а повторяются отложенно:
/// `60` (`UNKNOWN_TABLE`), `242` (`TABLE_IS_READ_ONLY`) и текст `Max query size exceeded`
/// (приходит с кодом 62, но устраняется ростом лимита/повтором, а не выбросом данных).
pub fn is_deferred_retry_ch_error(code: Option<u32>, message: &str) -> bool {
    matches!(code, Some(60 | 242)) || message.contains("Max query size exceeded")
}

/// Контракт отправки одного неизменяемого батча.
pub trait Egress: Send + Sync {
    /// Отправляет батч и возвращает подтверждение ClickHouse или типизированную ошибку.
    fn send(
        &self,
        batch: EgressBatch,
    ) -> impl Future<Output = Result<DeliveryAck, EgressError>> + Send;

    /// Лёгкая проверка доступности назначения (`GET /ping`) без `INSERT` и без метрик доставки.
    /// По умолчанию не поддерживается (`false`), и цикл доставки полагается только на штатный backoff.
    fn probe_health(&self) -> impl Future<Output = bool> + Send {
        async { false }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rouse_core::{
        BatchId, BundleHash, Compression, Generation, PayloadFormat, RouteTarget, SchemaId,
    };

    fn meta() -> BatchMetadata {
        BatchMetadata {
            batch_id: BatchId::new(),
            bundle_hash: BundleHash::ZERO,
            schema_id: SchemaId(1),
            schema_generation: Generation::INITIAL,
            route_generation: Generation::INITIAL,
            stream: "db.t".to_owned(),
            target: RouteTarget::DefaultPool,
            format: PayloadFormat::Native,
            compression: Compression::Zstd { level: 3 },
            row_count: 10,
            uncompressed_bytes: 100,
            created_at_unix_ms: 1,
            pinned_route: None,
        }
    }

    #[test]
    fn retry_keeps_dedup_token_but_rotates_query_id() {
        let first = EgressBatch::new(
            meta(),
            Bytes::from_static(b"x"),
            0,
            EgressTarget::DirectHttp,
        );
        let retry = EgressBatch::new(
            first.metadata.clone(),
            Bytes::from_static(b"x"),
            1,
            EgressTarget::RouseEdge,
        );
        assert_eq!(first.metadata.batch_id, retry.metadata.batch_id);
        assert_eq!(first.dedup_token, retry.dedup_token);
        assert_ne!(first.query_id, retry.query_id);
        assert!(first.columns.is_none());
        let cols: std::sync::Arc<[String]> = vec!["A".to_owned(), "C".to_owned()].into();
        let with_cols = first.clone().with_columns(cols.clone());
        assert_eq!(with_cols.columns.as_deref(), Some(&*cols));
        assert!(
            EgressError::Backpressure {
                retry_after: Duration::from_millis(50),
                reason: "429".into()
            }
            .is_retryable()
        );
        assert!(
            EgressError::Permanent {
                http_status: Some(404),
                code: Some(60),
                message: "unknown table".into()
            }
            .is_permanent()
        );
        assert!(!first.pin_single_insert_block);
        assert!(
            first
                .clone()
                .with_pinned_insert_block()
                .pin_single_insert_block
        );
        assert!(!first.values_interpret_expressions);
        assert!(
            first
                .with_values_interpret_expressions(true)
                .values_interpret_expressions
        );
    }

    #[test]
    fn too_many_partitions_block_is_strictly_partition_limit_backpressure() {
        let parts = EgressError::Backpressure {
            retry_after: Duration::from_millis(10),
            reason: "CH http=500 code=Some(252): Code: 252. Too many parts (301 with average size)"
                .into(),
        };
        assert!(!parts.is_too_many_partitions_block());
        let partitions = EgressError::Backpressure {
            retry_after: Duration::from_millis(10),
            reason: "CH http=500 code=Some(252): Too many partitions for single INSERT block (more than 100)".into(),
        };
        assert!(partitions.is_too_many_partitions_block());
        assert!(!is_non_partition_code_252(
            Some(252),
            &partitions.to_string()
        ));

        for parts_text in [
            "Code: 252. DB::Exception: Too many parts (100006) in all partitions in total in table 'm_db.t_part252'",
            "Code: 252. DB::Exception: Too many parts (300). Merges are processing significantly slower than inserts",
            "Code: 252. DB::Exception: Too many parts: more than 300 active parts in partition",
        ] {
            assert!(!is_partition_block_252_message(parts_text));
            assert!(is_non_partition_code_252(Some(252), parts_text));
            assert!(!is_non_partition_code_252(Some(60), parts_text));
            let err = EgressError::Backpressure {
                retry_after: Duration::from_millis(250),
                reason: parts_text.to_owned(),
            };
            assert!(!err.is_too_many_partitions_block());
            assert!(matches!(err, EgressError::Backpressure { .. }));
        }

        let variant = EgressError::Backpressure {
            retry_after: Duration::from_millis(250),
            reason: "CH code=Some(252): Too many partitions (more than 50) in INSERT block".into(),
        };
        assert!(variant.is_too_many_partitions_block());

        let permanent = EgressError::Permanent {
            http_status: Some(500),
            code: Some(252),
            message: "Too many partitions for single INSERT block".into(),
        };
        assert!(!permanent.is_too_many_partitions_block());
    }

    #[test]
    fn value_parse_failure_and_deferred_retry_predicates() {
        for code in [6, 26, 27, 32, 33] {
            assert!(is_value_parse_failure(Some(code), "any message"));
            assert!(!is_deferred_retry_ch_error(Some(code), "any message"));
        }
        assert!(is_value_parse_failure(
            Some(62),
            "Code: 62. DB::Exception: Syntax error"
        ));
        assert!(!is_value_parse_failure(
            Some(62),
            "Code: 62. DB::Exception: Max query size exceeded"
        ));
        for other in [None, Some(16), Some(159), Some(252), Some(60), Some(242)] {
            assert!(!is_value_parse_failure(other, "text"));
        }
        assert!(is_deferred_retry_ch_error(Some(60), "unknown table"));
        assert!(is_deferred_retry_ch_error(Some(242), "readonly"));
        assert!(is_deferred_retry_ch_error(
            Some(62),
            "Max query size exceeded"
        ));
        assert!(!is_deferred_retry_ch_error(Some(16), "no such column"));

        let perm32 = EgressError::Permanent {
            http_status: Some(500),
            code: Some(32),
            message: "Attempt to read after EOF".into(),
        };
        assert!(perm32.is_value_parse_failure());
        assert!(!perm32.is_retryable());
    }
}
