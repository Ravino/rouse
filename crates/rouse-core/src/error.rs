use thiserror::Error;

use crate::{BundleHash, Generation, SchemaId};

/// Ошибки базовых доменных типов.
#[derive(Debug, Error)]
pub enum CoreError {
    /// Некорректная длина идентификатора или хеша.
    #[error("некорректная длина {field}: ожидалось {expected} байт, получено {actual}")]
    InvalidLength {
        /// Название поля.
        field: &'static str,
        /// Ожидаемая длина.
        expected: usize,
        /// Фактическая длина.
        actual: usize,
    },
    /// Некорректное шестнадцатеричное представление.
    #[error("некорректная hex-строка для {field}")]
    InvalidHex {
        /// Название поля.
        field: &'static str,
    },
    /// Некорректный UUID.
    #[error("некорректный BatchId: {0}")]
    InvalidBatchId(String),
    /// Обрезанный бинарный буфер.
    #[error("неожиданный конец буфера на позиции {offset}")]
    UnexpectedEof {
        /// Позиция чтения.
        offset: usize,
    },
    /// Неизвестная версия бинарного формата.
    #[error("неподдерживаемая версия формата {0}")]
    UnsupportedVersion(u8),
    /// Неизвестный тег перечисления в бинарном формате.
    #[error("неизвестный тег {value} в поле {field}")]
    InvalidTag {
        /// Название поля.
        field: &'static str,
        /// Значение тега.
        value: u8,
    },
    /// Некорректный UTF-8 в строковом поле.
    #[error("некорректный UTF-8 в поле {field}")]
    InvalidUtf8 {
        /// Название поля.
        field: &'static str,
    },
    /// Повреждённая контрольная сумма или хеш содержимого.
    #[error("несовпадение контрольной суммы")]
    ChecksumMismatch,
    /// Строковое поле превысило лимит бинарного формата (например, `u16::MAX`).
    #[error("поле {field:?} имеет длину {actual} байт, максимум {max}")]
    FieldTooLong {
        /// Название поля.
        field: &'static str,
        /// Максимальная длина в байтах.
        max: usize,
        /// Фактическая длина в байтах.
        actual: usize,
    },
}

/// Ошибки валидации и разрешения маршрутов.
#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum RouteError {
    /// Поток не описан в конфигурации.
    #[error("неизвестный поток {0:?}")]
    UnknownStream(String),
    /// Пустой список реплик пула.
    #[error("пул {pool:?} потока {stream:?} не содержит реплик")]
    EmptyPool {
        /// Поток.
        stream: String,
        /// Пул.
        pool: String,
    },
    /// Нулевой статический вес реплики.
    #[error("реплика {endpoint:?} пула {pool:?} имеет нулевой вес")]
    ZeroWeight {
        /// Пул.
        pool: String,
        /// Адрес реплики.
        endpoint: String,
    },
    /// Дубликат адреса реплики в одном пуле.
    #[error("дубликат адреса реплики {endpoint:?} в пуле {pool:?}")]
    DuplicateEndpoint {
        /// Пул.
        pool: String,
        /// Адрес реплики.
        endpoint: String,
    },
    /// Некорректный адрес реплики ClickHouse.
    #[error("некорректный адрес реплики {endpoint:?}: {reason}")]
    InvalidEndpoint {
        /// Исходный адрес реплики.
        endpoint: String,
        /// Причина ошибки валидации.
        reason: &'static str,
    },
    /// Переполнение суммы весов пула (`u32`).
    #[error("переполнение суммы весов пула {0:?}")]
    WeightOverflow(String),
    /// Неизвестный логический шард `@N` (скрытое `N % S` не применяется).
    #[error("неизвестный шард {shard} для потока {stream:?}")]
    UnknownShard {
        /// Поток.
        stream: String,
        /// Запрошенный шард.
        shard: u32,
    },
    /// Ссылка на несуществующий пул.
    #[error("поток {stream:?} ссылается на неизвестный пул {pool:?}")]
    UnknownPool {
        /// Поток.
        stream: String,
        /// Пул.
        pool: String,
    },
    /// Некорректная политика хеширования.
    #[error("некорректная hash-политика потока {stream:?}: {reason}")]
    InvalidHashPolicy {
        /// Поток.
        stream: String,
        /// Причина.
        reason: &'static str,
    },
    /// В строке отсутствует обязательное поле shard-ключа.
    #[error("отсутствует поле shard-ключа {0:?}")]
    MissingShardKey(String),
    /// Нулевой лимит параллелизма реплики в пуле.
    #[error("пул {pool:?} потока {stream:?} должен иметь max_in_flight > 0")]
    ZeroMaxInFlight {
        /// Поток.
        stream: String,
        /// Пул.
        pool: String,
    },
    /// Некорректное значение дополнительного поля маршрута потока.
    #[error("некорректное поле {field} маршрута {stream:?}: {reason}")]
    InvalidField {
        /// Поток.
        stream: String,
        /// Имя поля маршрута.
        field: &'static str,
        /// Причина ошибки валидации.
        reason: &'static str,
    },
}

/// Ошибки атомарной смены снапшотов конфигурации.
#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum SnapshotError {
    /// Поколение кандидата не больше активного (replay-защита / fencing).
    #[error("устаревшее поколение снапшота: кандидат {candidate}, активное {active}")]
    StaleGeneration {
        /// Активное поколение.
        active: Generation,
        /// Поколение кандидата.
        candidate: Generation,
    },
    /// Хеш активного снапшота не совпал с ожидаемым (`expected_active_hash`).
    #[error("конфликт активного снапшота: ожидался {expected}, фактически {actual}")]
    ActiveHashMismatch {
        /// Ожидаемый хеш.
        expected: BundleHash,
        /// Фактический хеш.
        actual: BundleHash,
    },
    /// Некорректный снапшот маршрутов.
    #[error(transparent)]
    Route(#[from] RouteError),
    /// Неизвестная схема в определении трансформации или маршрута.
    #[error("неизвестная схема {0}")]
    UnknownSchema(SchemaId),
    /// Трансформация ссылается на неизвестный поток.
    #[error("неизвестный поток {0:?} в трансформации")]
    UnknownTransformStream(String),
    /// Ошибка сериализации канонического содержимого.
    #[error("ошибка канонического представления снапшота: {0}")]
    Canonicalize(String),
    /// Поколение маршрутов не совпадает с поколением снапшота.
    #[error("поколение маршрутов {routes} не совпадает с поколением снапшота {snapshot}")]
    RouteGenerationMismatch {
        /// Поколение снапшота.
        snapshot: Generation,
        /// Поколение маршрутов.
        routes: Generation,
    },
    /// Ключ карты схем не совпадает с `SchemaDefinition::id`.
    #[error("ключ схемы {key} не совпадает с идентификатором определения {definition}")]
    SchemaIdMismatch {
        /// Ключ в `SchemaSnapshot::schemas`.
        key: SchemaId,
        /// Идентификатор внутри `SchemaDefinition`.
        definition: SchemaId,
    },
    /// Размер canonical bundle превысил лимит.
    #[error("размер canonical bundle {actual} байт превысил лимит {max} байт")]
    BundleTooLarge {
        /// Фактический размер в байтах.
        actual: usize,
        /// Максимальный размер в байтах.
        max: usize,
    },
    /// Сырой BLAKE3-хеш скачанных байтов не совпал с доверенным хешем манифеста.
    #[error("хеш canonical bundle не совпал: ожидался {expected}, фактически {actual}")]
    BundleHashMismatch {
        /// Ожидаемый хеш из манифеста.
        expected: BundleHash,
        /// Фактический BLAKE3-хеш байтов.
        actual: BundleHash,
    },
    /// Байты не являются каноническим JSON (`canonical_bytes`).
    #[error("бандл не является каноническим JSON: {0}")]
    NonCanonicalBundle(&'static str),
    /// Ошибка синтаксического разбора JSON canonical bundle.
    #[error("ошибка разбора JSON canonical bundle: {0}")]
    BundleDecode(String),
    /// Поколение внутри canonical bundle не совпало с ожидаемым поколением манифеста.
    #[error("поколение бандла {actual} не совпадает с ожидаемым {expected}")]
    BundleGenerationMismatch {
        /// Поколение из манифеста.
        expected: Generation,
        /// Поколение внутри бандла.
        actual: Generation,
    },
}

impl SnapshotError {
    /// Возвращает `true`, если ошибка связана с гонкой или устаревшей командой.
    pub fn is_fencing(&self) -> bool {
        matches!(
            self,
            Self::StaleGeneration { .. } | Self::ActiveHashMismatch { .. }
        )
    }
}

/// Ошибки контрактов Control plane (манифесты, команды активации и отчёты агентов).
///
/// В `rouse-control` доступен под обратно совместимым именем `ControlError`.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum ManifestError {
    /// Немонотонное поколение манифеста.
    #[error("поколение {candidate} не больше предыдущего {previous}")]
    NonMonotonicGeneration {
        /// Предыдущее поколение.
        previous: Generation,
        /// Поколение кандидата.
        candidate: Generation,
    },
    /// Нулевой или совпадающий с текущим хеш бандла.
    #[error("нулевой или некорректный хеш бандла")]
    InvalidBundleHash,
    /// Нулевая, совпадающая с текущим или активным known-good ссылка на предыдущий бандл.
    #[error("некорректная ссылка на предыдущий бандл")]
    InvalidPreviousHash,
    /// Пустой список целевых cohorts или пустое имя cohort.
    #[error("target_cohorts не должен быть пустым, а имя cohort — состоять из пробелов")]
    EmptyCohorts,
    /// Число целевых cohorts превысило лимит.
    #[error("число target_cohorts ({actual}) превысило лимит {max}")]
    TooManyCohorts {
        /// Фактическое число cohorts.
        actual: usize,
        /// Максимальное число cohorts.
        max: usize,
    },
    /// Повторяющееся имя cohort в `target_cohorts`.
    #[error("дубликат cohort {cohort:?} в target_cohorts")]
    DuplicateCohort {
        /// Имя повторяющегося cohort.
        cohort: String,
    },
    /// Поколение манифеста не положительное (нулевое зарезервировано за пустым начальным store).
    #[error("некорректное поколение манифеста {generation}: ожидалось >= 1")]
    InvalidGeneration {
        /// Некорректное поколение.
        generation: Generation,
    },
    /// Нулевой `expected_active_hash` при уже инициализированном активном снапшоте.
    #[error("expected_active_hash не должен быть нулевым при активном снапшоте")]
    MissingExpectedActiveHash,
    /// Ожидаемый активный хеш команды не совпал с текущим активным хешем.
    #[error("ожидаемый активный хеш {expected} не совпадает с текущим {actual}")]
    ActiveHashMismatch {
        /// Ожидаемый активный хеш.
        expected: BundleHash,
        /// Фактический активный хеш.
        actual: BundleHash,
    },
    /// Диагностическое описание превысило максимальную длину.
    #[error("длина detail ({actual} символов) превысила лимит {max}")]
    DetailTooLong {
        /// Фактическая длина в символах.
        actual: usize,
        /// Максимальная длина в символах.
        max: usize,
    },
    /// Диагностическое описание содержит управляющие символы.
    #[error("detail содержит управляющие символы")]
    ControlCharInDetail,
}

/// Ошибки валидации политики адаптивной балансировки.
#[derive(Debug, Clone, PartialEq, thiserror::Error)]
pub enum BalanceError {
    /// Множители ёмкости должны быть конечными и неотрицательными.
    #[error("множители ёмкости должны быть конечными и неотрицательными")]
    InvalidMultiplier,
    /// Нижняя граница множителя превышает верхнюю.
    #[error("min_capacity_multiplier ({min}) больше max_capacity_multiplier ({max})")]
    InvalidMultiplierRange {
        /// Нижняя граница.
        min: f64,
        /// Верхняя граница.
        max: f64,
    },
    /// Коэффициент сглаживания EWMA вне диапазона `(0, 1]` или не конечен.
    #[error("ewma_alpha ({0}) должен быть конечным числом в диапазоне (0, 1]")]
    InvalidAlpha(f64),
}
