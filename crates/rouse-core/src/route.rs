use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};
use xxhash_rust::xxh3::xxh3_64;

use crate::batch::{Compression, RouteTarget};
use crate::error::RouteError;
use crate::id::Generation;

/// Статический снимок маршрутов потоков на конкретное поколение.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RouteSnapshot {
    /// Поколение конфигурации маршрутов.
    pub generation: Generation,
    /// Потоки по имени (`db.table`).
    #[serde(deserialize_with = "deserialize_unique_stream_routes")]
    pub streams: BTreeMap<String, StreamRoute>,
}

impl RouteSnapshot {
    /// Проверяет целостность графа маршрутов: существование пулов, веса и отсутствие дублей.
    pub fn validate(&self) -> Result<(), RouteError> {
        for (name, route) in &self.streams {
            if name.contains('@') {
                return Err(RouteError::InvalidField {
                    stream: name.clone(),
                    field: "key",
                    reason: "ключ маршрута не должен содержать '@' — суффикс шарда @N указывается в запросе, а ключ routes задаётся без него",
                });
            }
            route.validate(name)?;
        }
        Ok(())
    }

    /// Разрешает пул для потока и выбранной цели.
    ///
    /// Без `@N` выбирается `default_pool`; с `@N` — строго явное отображение `shards[N]`
    /// без неявного взятия остатка по модулю.
    pub fn resolve(&self, stream: &str, target: RouteTarget) -> Result<&PoolConfig, RouteError> {
        let route = self
            .streams
            .get(stream)
            .ok_or_else(|| RouteError::UnknownStream(stream.to_owned()))?;
        route.resolve(stream, target)
    }

    /// Проверяет маршрут на admission (до декодирования Arrow IPC в WAL).
    ///
    /// Проверяет существование потока и явного `@N`, а также целостность hash-политики,
    /// но не требует shard-ключ: для `ShardPolicy::Hash` ключ извлекается позже из колонок батча.
    pub fn resolve_admission(
        &self,
        stream: &str,
        target: RouteTarget,
    ) -> Result<&PoolConfig, RouteError> {
        let route = self
            .streams
            .get(stream)
            .ok_or_else(|| RouteError::UnknownStream(stream.to_owned()))?;
        route.resolve_admission(stream, target)
    }

    /// Разрешает маршрут с учётом опциональной политики `ShardPolicy::Hash` и канонического
    /// shard-ключа.
    ///
    /// Явный `@N` всегда имеет приоритет и не требует `shard_key`. Без `@N` при политике `Hash`
    /// вычисляется `XXH3-64` от канонического ключа и выбирается виртуальный бакет
    /// `hash % bucket_count`. Если ключ отсутствует, применяется [`MissingHashKeyPolicy`].
    pub fn resolve_with_key(
        &self,
        stream: &str,
        target: RouteTarget,
        shard_key: Option<&[u8]>,
    ) -> Result<ResolvedRoute<'_>, RouteError> {
        let route = self
            .streams
            .get(stream)
            .ok_or_else(|| RouteError::UnknownStream(stream.to_owned()))?;
        route.resolve_with_key(stream, target, shard_key)
    }
}

/// Десериализует карту маршрутов через `MapAccess` с явным отклонением повторных ключей.
///
/// Штатный `BTreeMap` при дубле ключа в JSON/YAML молча оставляет последнее значение (last-wins).
/// Функция общая для `AgentConfig.routes` и `RouteSnapshot.streams`; `Serialize` не затрагивается,
/// поэтому канонические байты и хеши валидных бандлов не меняются.
pub fn deserialize_unique_stream_routes<'de, D>(
    deserializer: D,
) -> Result<BTreeMap<String, StreamRoute>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    struct RoutesVisitor;

    impl<'de> serde::de::Visitor<'de> for RoutesVisitor {
        type Value = BTreeMap<String, StreamRoute>;

        fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("map маршрутов routes с уникальными ключами")
        }

        fn visit_map<M>(self, mut map: M) -> Result<Self::Value, M::Error>
        where
            M: serde::de::MapAccess<'de>,
        {
            let mut routes = BTreeMap::new();
            while let Some(key) = map.next_key::<String>()? {
                if routes.contains_key(&key) {
                    return Err(serde::de::Error::custom(format!(
                        "повторяющийся ключ маршрута routes.{key} (duplicate route key): ключи маршрутов должны быть уникальны"
                    )));
                }
                let route = map.next_value::<StreamRoute>()?;
                routes.insert(key, route);
            }
            Ok(routes)
        }
    }

    deserializer.deserialize_map(RoutesVisitor)
}

/// Маршрут одного логического потока.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StreamRoute {
    /// Пул по умолчанию (когда клиент не указал `@N`).
    pub default_pool: String,
    /// Политика выбора шарда.
    pub policy: ShardPolicy,
    /// Явное отображение логического `@N` в пул (несколько N могут указывать на один пул).
    #[serde(default)]
    pub shards: BTreeMap<u32, String>,
    /// Физические пулы реплик.
    pub pools: BTreeMap<String, PoolConfig>,
    /// Максимальный объём незавершённых записей потока в WAL в байтах.
    ///
    /// `None` и `Some(0)` означают отсутствие per-table лимита по байтам (остаётся только
    /// глобальный `max_outbox_bytes` агента). Поле опущено при сериализации для `None`,
    /// чтобы canonical JSON и BLAKE3-хеши существующих бандлов не менялись.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_outbox_bytes: Option<u64>,
    /// Максимальное число незавершённых батчей потока в WAL.
    ///
    /// `None` и `Some(0)` отключают per-table лимит по числу батчей. При сериализации `None`
    /// опускается для обратной совместимости canonical JSON.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_pending_batches: Option<usize>,
    /// Бэкенд Outbox для потока (`disk` по умолчанию или `memory`, **startup-only**).
    ///
    /// `Disk` опускается при сериализации для сохранения canonical JSON и `bundle_hash`.
    #[serde(default, skip_serializing_if = "StorageBackend::is_disk")]
    pub storage: StorageBackend,
    /// Опциональные настройки нормализации push-схем и SR для потока (reloadable).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub push_schema: Option<PushSchemaRouteConfig>,
    /// Проверка схемой и нормализация push в `ArrowIpc` (`false` по умолчанию — сырой passthrough).
    ///
    /// `false` опускается при сериализации, сохраняя canonical JSON и `bundle_hash`.
    #[serde(default, skip_serializing_if = "is_false")]
    pub schema_validation: bool,
    /// Переопределения порогов post-WAL склейки для этого маршрута (reloadable).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub batching: Option<RouteBatchingOverride>,
    /// Переопределение долговечности WAL для маршрута (reloadable).
    ///
    /// `None` наследует глобальный `ingress.durability` и опускается при сериализации,
    /// чтобы canonical JSON и `bundle_hash` существующих бандлов не менялись.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub durability: Option<RouteDurability>,
}

fn is_false(b: &bool) -> bool {
    !*b
}

/// Переопределения порогов post-WAL склейки для одного маршрута (reloadable).
/// `None` у поля означает «взять значение из глобального `[batching]`».
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct RouteBatchingOverride {
    /// `Some(false)` отключает склейку только для этого маршрута (`Direct` одиночная доставка).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub enabled: Option<bool>,
    /// Порог числа строк группы (`Some(v)` с `v > 0`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_rows: Option<u64>,
    /// Порог суммарного размера входных кадров группы в байтах (`Some(v)` с `v > 0`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_bytes: Option<u64>,
    /// Максимальное время ожидания кадра в группе в миллисекундах (`Some(v)` с `v > 0`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_wait_ms: Option<u64>,
    /// Маршрутное переопределение `batching.drop_missing_table` (reloadable): при `None`
    /// используется глобальная настройка `batching.drop_missing_table`; при `Some(v)` переопределяет
    /// её для этого потока/таблицы; `false` означает не выбрасывать кадры при ошибке отсутствия
    /// таблицы CH (код `60`), а откладывать ретрай на диске (WAL).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub drop_missing_table: Option<bool>,
    /// Маршрутное переопределение `batching.drop_missing_column` (reloadable): при `None`
    /// используется глобальная настройка `batching.drop_missing_column`; при `Some(v)` переопределяет
    /// её для этого потока/таблицы; `false` означает не выбрасывать кадры при ошибке отсутствия
    /// колонки CH (код `16`) сразу по флагу (для кода `16` далее действует общая ошибочная политика).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub drop_missing_column: Option<bool>,
}

impl RouteBatchingOverride {
    /// Возвращает эффективную пару `(drop_missing_table, drop_missing_column)`.
    ///
    /// Каждое поле независимо берётся по правилу `field.unwrap_or(base)` — точно так же,
    /// как `max_rows`/`max_bytes`/`max_wait_ms` поверх глобального `[batching]`.
    /// Поле `enabled` этой структуры управляет только склейкой post-WAL групп и НЕ отключает
    /// остальные поля override: при `enabled == Some(false)` заданные `drop_missing_*` применяются.
    pub fn effective_drop_missing(&self, base_table: bool, base_column: bool) -> (bool, bool) {
        (
            self.drop_missing_table.unwrap_or(base_table),
            self.drop_missing_column.unwrap_or(base_column),
        )
    }

    fn validate(&self, stream: &str) -> Result<(), RouteError> {
        for (field, value) in [
            ("batching.max_rows", self.max_rows),
            ("batching.max_bytes", self.max_bytes),
            ("batching.max_wait_ms", self.max_wait_ms),
        ] {
            if value == Some(0) {
                return Err(RouteError::InvalidField {
                    stream: stream.to_owned(),
                    field,
                    reason: "должно быть > 0 (или не задано)",
                });
            }
        }
        Ok(())
    }
}

/// Бэкенд локального Outbox, в который пишутся батчи маршрута.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum StorageBackend {
    /// Дисковый `WalOutbox` (поведение по умолчанию).
    #[default]
    Disk,
    /// В памяти `InMemoryOutbox` (`Durability::Relaxed`, ограниченные лимиты RAM).
    Memory,
}

impl StorageBackend {
    /// Возвращает `true`, если выбран дисковый бэкенд (используется `skip_serializing_if`).
    pub fn is_disk(&self) -> bool {
        matches!(self, Self::Disk)
    }
}

/// Режим долговечности записи маршрута в WAL (строковые значения совпадают с `rouse_store::Durability`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
pub enum RouteDurability {
    /// Групповой `fdatasync` сегмента WAL до отправки ACK клиенту.
    #[default]
    GroupSync,
    /// Запись в page cache ОС и немедленный ACK без ожидания `fdatasync`.
    Relaxed,
}

/// Режим Confluent wire framing для push-запросов маршрута.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PushWireFormat {
    /// Сырой формат без Confluent-заголовка.
    Off,
    /// Автоопределение `0x00 + u32 BE` с fallback на сырой формат.
    Auto,
    /// Обязательный Confluent-заголовок в каждом теле.
    Required,
}

/// Настройки схемы и маппинга для нормализации push-запросов маршрута.
///
/// Все поля опциональны и не сериализуются при `None`, сохраняя canonical JSON старых бандлов.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct PushSchemaRouteConfig {
    /// Имя профиля из `AgentConfig.schema_registries`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub registry: Option<String>,
    /// Явный ID локальной схемы-шаблона маппинга колонок из `schemas` снапшота.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mapping_schema_id: Option<u64>,
    /// ID схемы по умолчанию при отсутствии `X-Rouse-Schema-Id` и Confluent-заголовка.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_schema_id: Option<u64>,
    /// Переопределение режима Confluent wire framing для маршрута.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub wire_format: Option<PushWireFormat>,
    /// Явный subject для поиска шаблона маппинга колонок.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub subject: Option<String>,
    /// Исходное поле (`ch_column` или `source_path`) для одноколоночного `raw` формата.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub raw_source_path: Option<String>,
}

impl PushSchemaRouteConfig {
    fn validate(&self, stream: &str) -> Result<(), RouteError> {
        for (field, value) in [
            ("registry", self.registry.as_deref()),
            ("subject", self.subject.as_deref()),
            ("raw_source_path", self.raw_source_path.as_deref()),
        ] {
            if let Some(value) = value
                && value.trim().is_empty()
            {
                return Err(RouteError::InvalidField {
                    stream: stream.to_owned(),
                    field,
                    reason: "строка не должна быть пустой или состоять из пробелов",
                });
            }
        }
        Ok(())
    }
}

impl StreamRoute {
    fn validate(&self, name: &str) -> Result<(), RouteError> {
        if let Some(push_schema) = &self.push_schema {
            push_schema.validate(name)?;
        }
        if let Some(batching) = &self.batching {
            batching.validate(name)?;
        }
        if !self.pools.contains_key(&self.default_pool) {
            return Err(RouteError::UnknownPool {
                stream: name.to_owned(),
                pool: self.default_pool.clone(),
            });
        }
        for pool_id in self.shards.values() {
            if !self.pools.contains_key(pool_id) {
                return Err(RouteError::UnknownPool {
                    stream: name.to_owned(),
                    pool: pool_id.clone(),
                });
            }
        }
        if let ShardPolicy::Hash {
            key_columns,
            bucket_count,
            bucket_to_pool,
            ..
        } = &self.policy
        {
            if key_columns.is_empty() || *bucket_count == 0 {
                return Err(RouteError::InvalidHashPolicy {
                    stream: name.to_owned(),
                    reason: "key_columns и bucket_count обязаны быть непустыми",
                });
            }
            if bucket_to_pool.len() != usize::try_from(*bucket_count).unwrap_or(usize::MAX) {
                return Err(RouteError::InvalidHashPolicy {
                    stream: name.to_owned(),
                    reason: "bucket_to_pool должен содержать ровно bucket_count записей",
                });
            }
            if bucket_to_pool.keys().any(|bucket| *bucket >= *bucket_count) {
                return Err(RouteError::InvalidHashPolicy {
                    stream: name.to_owned(),
                    reason: "ключ bucket_to_pool обязан находиться в диапазоне 0..bucket_count",
                });
            }
            for pool_id in bucket_to_pool.values() {
                if !self.pools.contains_key(pool_id) {
                    return Err(RouteError::UnknownPool {
                        stream: name.to_owned(),
                        pool: pool_id.clone(),
                    });
                }
            }
        }
        for (pool_id, pool) in &self.pools {
            pool.validate(name, pool_id)?;
        }
        Ok(())
    }

    /// Разрешает целевой пул без скрытого modulo-переназначения.
    pub fn resolve(&self, name: &str, target: RouteTarget) -> Result<&PoolConfig, RouteError> {
        self.resolve_with_key(name, target, None)
            .map(|resolved| resolved.pool)
    }

    /// Проверяет существование цели на admission без требования hash-ключа.
    pub fn resolve_admission(
        &self,
        name: &str,
        target: RouteTarget,
    ) -> Result<&PoolConfig, RouteError> {
        if let RouteTarget::Shard(shard) = target {
            let pool_id = self
                .shards
                .get(&shard)
                .ok_or_else(|| RouteError::UnknownShard {
                    stream: name.to_owned(),
                    shard,
                })?;
            return self
                .pools
                .get(pool_id)
                .ok_or_else(|| RouteError::UnknownPool {
                    stream: name.to_owned(),
                    pool: pool_id.clone(),
                });
        }
        self.validate(name)?;
        Ok(&self.pools[&self.default_pool])
    }

    /// Разрешает маршрут с явным каноническим shard-ключом.
    pub fn resolve_with_key(
        &self,
        name: &str,
        target: RouteTarget,
        shard_key: Option<&[u8]>,
    ) -> Result<ResolvedRoute<'_>, RouteError> {
        let (pool_id, bucket) = match target {
            RouteTarget::Shard(shard) => {
                let pool_id = self
                    .shards
                    .get(&shard)
                    .ok_or_else(|| RouteError::UnknownShard {
                        stream: name.to_owned(),
                        shard,
                    })?;
                (pool_id.as_str(), None)
            }
            RouteTarget::DefaultPool => match &self.policy {
                ShardPolicy::Explicit => (self.default_pool.as_str(), None),
                ShardPolicy::Hash {
                    key_columns,
                    bucket_count,
                    bucket_to_pool,
                    missing_key,
                } => match shard_key.filter(|key| !key.is_empty()) {
                    Some(key) => {
                        let bucket = shard_key_bucket(key, *bucket_count)?;
                        let pool_id =
                            bucket_to_pool
                                .get(&bucket)
                                .ok_or(RouteError::InvalidHashPolicy {
                                    stream: name.to_owned(),
                                    reason: "в bucket_to_pool отсутствует бакет",
                                })?;
                        (pool_id.as_str(), Some(bucket))
                    }
                    None => match missing_key {
                        MissingHashKeyPolicy::Error => {
                            return Err(RouteError::MissingShardKey(key_columns.join(",")));
                        }
                        MissingHashKeyPolicy::FallbackToDefault => {
                            (self.default_pool.as_str(), None)
                        }
                    },
                },
            },
        };
        let pool = self
            .pools
            .get(pool_id)
            .ok_or_else(|| RouteError::UnknownPool {
                stream: name.to_owned(),
                pool: pool_id.to_owned(),
            })?;
        Ok(ResolvedRoute {
            pool_id,
            pool,
            bucket,
        })
    }
}

/// Результат разрешения маршрута батча в конкретный физический пул.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ResolvedRoute<'a> {
    /// Идентификатор выбранного пула.
    pub pool_id: &'a str,
    /// Конфигурация пула.
    pub pool: &'a PoolConfig,
    /// Виртуальный бакет при автоматическом хешировании.
    pub bucket: Option<u32>,
}

/// Политика выбора шарда внутри потока.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ShardPolicy {
    /// Только `default_pool` и явные `@N`. Неизвестный `@N` — ошибка `UnknownShard`.
    Explicit,
    /// Опциональный автоматический выбор по XXH3-64 от канонического shard-ключа в виртуальные
    /// бакеты; применяется только при отсутствии `@N`.
    Hash {
        /// Поля shard-ключа в порядке схемы.
        key_columns: Vec<String>,
        /// Число виртуальных бакетов (`> 0`).
        bucket_count: u32,
        /// Отображение бакета в физический пул.
        bucket_to_pool: BTreeMap<u32, String>,
        /// Поведение при отсутствии shard-ключа для батча без `@N`.
        #[serde(default)]
        missing_key: MissingHashKeyPolicy,
    },
}

/// Поведение автоматической hash-политики, когда shard-ключ не передан.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MissingHashKeyPolicy {
    /// Отклонить батч с понятной ошибкой [`RouteError::MissingShardKey`].
    #[default]
    Error,
    /// Явно настроенный fallback на `default_pool`.
    FallbackToDefault,
}

/// Типизированное значение поля канонического shard-ключа.
///
/// Каноническое представление сохраняет порядок колонок из схемы, добавляет length-prefix
/// к имени колонки и значению, а также различает типы (`Int(1)`, `UInt(1)` и `Text("1")`
/// дают разные ключи).
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum ShardKeyValue<'a> {
    /// SQL/CH `NULL`.
    Null,
    /// Булево значение.
    Bool(bool),
    /// Знаковое целое.
    Int(i64),
    /// Беззнаковое целое.
    UInt(u64),
    /// 128-битное знаковое целое.
    Int128(i128),
    /// 128-битное беззнаковое целое.
    UInt128(u128),
    /// Число с плавающей точкой (нормализуется `-0.0` в `0.0`, NaN — в канонический NaN).
    Float(f64),
    /// Произвольные байты (`FixedString`, `Binary`).
    Bytes(&'a [u8]),
    /// UTF-8 строка.
    Text(&'a str),
    /// Календарная дата `Date32` в днях от Unix epoch (отличается от обычного `Int32`).
    Date32(i32),
    /// Метка времени с явной единицей измерения (в секундах/миллисекундах/микросекундах/наносекундах).
    Timestamp {
        /// Единица времени Arrow/ClickHouse.
        unit: TimeUnit,
        /// Значение в указанной единице.
        value: i64,
    },
    /// Десятичное число `Decimal128` с явными precision и scale.
    Decimal128 {
        /// Точность (число значащих цифр).
        precision: u8,
        /// Масштаб (число цифр после запятой).
        scale: i8,
        /// Немасштабированное целочисленное значение.
        value: i128,
    },
}

/// Единица измерения времени для канонического ключа `Timestamp`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum TimeUnit {
    /// Секунды.
    Second = 0,
    /// Миллисекунды.
    Millisecond = 1,
    /// Микросекунды.
    Microsecond = 2,
    /// Наносекунды.
    Nanosecond = 3,
}

impl ShardKeyValue<'_> {
    const fn tag(self) -> u8 {
        match self {
            Self::Null => 0,
            Self::Bool(false) => 1,
            Self::Bool(true) => 2,
            Self::Int(_) => 3,
            Self::UInt(_) => 4,
            Self::Float(_) => 5,
            Self::Bytes(_) => 6,
            Self::Text(_) => 7,
            Self::Int128(_) => 8,
            Self::UInt128(_) => 9,
            Self::Date32(_) => 10,
            Self::Timestamp { .. } => 11,
            Self::Decimal128 { .. } => 12,
        }
    }

    fn payload_len(self) -> usize {
        match self {
            Self::Null | Self::Bool(_) => 0,
            Self::Date32(_) => 4,
            Self::Int(_) | Self::UInt(_) | Self::Float(_) => 8,
            Self::Timestamp { .. } => 1 + 8,
            Self::Int128(_) | Self::UInt128(_) => 16,
            Self::Decimal128 { .. } => 1 + 1 + 16,
            Self::Bytes(b) => b.len(),
            Self::Text(s) => s.len(),
        }
    }

    fn write_payload(self, out: &mut Vec<u8>) {
        match self {
            Self::Null | Self::Bool(_) => {}
            Self::Int(v) => out.extend_from_slice(&v.to_le_bytes()),
            Self::UInt(v) => out.extend_from_slice(&v.to_le_bytes()),
            Self::Int128(v) => out.extend_from_slice(&v.to_le_bytes()),
            Self::UInt128(v) => out.extend_from_slice(&v.to_le_bytes()),
            Self::Date32(v) => out.extend_from_slice(&v.to_le_bytes()),
            Self::Timestamp { unit, value } => {
                out.push(unit as u8);
                out.extend_from_slice(&value.to_le_bytes());
            }
            Self::Decimal128 {
                precision,
                scale,
                value,
            } => {
                out.push(precision);
                out.push(scale as u8);
                out.extend_from_slice(&value.to_le_bytes());
            }
            Self::Float(v) => {
                let normalized = if v.is_nan() {
                    f64::NAN
                } else if v == 0.0 {
                    0.0
                } else {
                    v
                };
                out.extend_from_slice(&normalized.to_bits().to_le_bytes());
            }
            Self::Bytes(b) => out.extend_from_slice(b),
            Self::Text(s) => out.extend_from_slice(s.as_bytes()),
        }
    }
}

/// Кодирует канонический shard-ключ из значений колонок в порядке `columns`.
///
/// Формат каждого поля: `u32 LE len(column) | column | u8 tag | u32 LE len(payload) | payload`.
/// Такое представление однозначно для любых наборов колонок и не допускает склейки строк.
pub fn encode_shard_key(
    columns: &[String],
    values: &[ShardKeyValue<'_>],
) -> Result<Vec<u8>, RouteError> {
    if columns.is_empty() || columns.len() != values.len() {
        return Err(RouteError::InvalidHashPolicy {
            stream: String::new(),
            reason: "число значений shard-ключа должно совпадать с числом key_columns",
        });
    }
    let total: usize = columns
        .iter()
        .zip(values.iter())
        .map(|(col, val)| 4 + col.len() + 1 + 4 + val.payload_len())
        .sum();
    let mut out = Vec::with_capacity(total);
    for (col, val) in columns.iter().zip(values.iter()) {
        let col_len = u32::try_from(col.len()).map_err(|_| RouteError::InvalidHashPolicy {
            stream: String::new(),
            reason: "имя колонки shard-ключа превышает u32::MAX",
        })?;
        let payload_len =
            u32::try_from(val.payload_len()).map_err(|_| RouteError::InvalidHashPolicy {
                stream: String::new(),
                reason: "значение shard-ключа превышает u32::MAX",
            })?;
        out.extend_from_slice(&col_len.to_le_bytes());
        out.extend_from_slice(col.as_bytes());
        out.push(val.tag());
        out.extend_from_slice(&payload_len.to_le_bytes());
        val.write_payload(&mut out);
    }
    Ok(out)
}

/// Вычисляет номер виртуального бакета `XXH3-64(key) % bucket_count`.
pub fn shard_key_bucket(canonical_key: &[u8], bucket_count: u32) -> Result<u32, RouteError> {
    if bucket_count == 0 {
        return Err(RouteError::InvalidHashPolicy {
            stream: String::new(),
            reason: "bucket_count должен быть больше нуля",
        });
    }
    Ok((xxh3_64(canonical_key) % u64::from(bucket_count)) as u32)
}

/// Кодирует значения колонок и сразу возвращает виртуальный бакет.
pub fn bucket_for_values(
    columns: &[String],
    values: &[ShardKeyValue<'_>],
    bucket_count: u32,
) -> Result<u32, RouteError> {
    let key = encode_shard_key(columns, values)?;
    shard_key_bucket(&key, bucket_count)
}

/// Закреплённый на admission маршрут батча, сохраняемый в WAL.
///
/// Гарантирует, что retry после hot reload (в том числе 65+ поколений) и рестарта процесса
/// отправит батч в тот же пул и на те же реплики, где было принято решение.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PinnedRoute {
    /// Идентификатор выбранного пула в `StreamRoute::pools`.
    pub pool_id: String,
    /// Виртуальный бакет (`Some` для `ShardPolicy::Hash`, `None` для explicit/default).
    pub bucket: Option<u32>,
    /// Конфигурация пула на момент приёма батча.
    pub pool: PoolConfig,
}

/// Пул реплик одного физического шарда.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PoolConfig {
    /// Реплики с ненулевыми статическими весами.
    pub replicas: Vec<ReplicaConfig>,
    /// Сжатие INSERT по умолчанию для пула.
    pub compression: Compression,
    /// Лимит одновременно выполняемых запросов на каждую реплику.
    pub max_in_flight: usize,
}

impl PoolConfig {
    fn validate(&self, stream: &str, pool: &str) -> Result<(), RouteError> {
        if self.replicas.is_empty() {
            return Err(RouteError::EmptyPool {
                stream: stream.to_owned(),
                pool: pool.to_owned(),
            });
        }
        if self.max_in_flight == 0 {
            return Err(RouteError::ZeroMaxInFlight {
                stream: stream.to_owned(),
                pool: pool.to_owned(),
            });
        }
        let mut seen = BTreeSet::new();
        let mut total_weight = 0u32;
        for replica in &self.replicas {
            if replica.weight == 0 {
                return Err(RouteError::ZeroWeight {
                    pool: pool.to_owned(),
                    endpoint: redact_endpoint(&replica.endpoint),
                });
            }
            let canonical = normalize_endpoint(&replica.endpoint)?;
            if !seen.insert(endpoint_dedup_key(&canonical)) {
                return Err(RouteError::DuplicateEndpoint {
                    pool: pool.to_owned(),
                    endpoint: redact_endpoint(&replica.endpoint),
                });
            }
            total_weight = total_weight
                .checked_add(replica.weight)
                .ok_or_else(|| RouteError::WeightOverflow(pool.to_owned()))?;
        }
        Ok(())
    }
}

/// Порт HTTP-интерфейса ClickHouse по умолчанию для короткой записи без порта.
const DEFAULT_CLICKHOUSE_HTTP_PORT: u16 = 8123;

/// Нормализует адрес реплики ClickHouse в полный HTTP(S) URL.
///
/// Запись без схемы дополняется схемой `http://` и портом `8123`, если порт явно не задан:
/// - `"127.0.0.1"` / `"ch-01.internal"` → `"http://127.0.0.1:8123"` / `"http://ch-01.internal:8123"`;
/// - `"ch-01.internal:9000"` → `"http://ch-01.internal:9000"`;
/// - `"127.0.0.1:8123/ "` → `"http://127.0.0.1:8123/"`;
/// - `"::1"` / `"[::1]"` → `"http://[::1]:8123"`, `"[::1]:9000"` → `"http://[::1]:9000"`.
///
/// Адреса с явной схемой `http://` или `https://` проверяются и возвращаются как есть
/// (включая явные порты 80/443/8443 и пути). Пустые адреса, пробелы внутри хоста,
/// неподдерживаемые схемы, невалидные IP и порты вне `1..=65535` отклоняются.
pub fn normalize_endpoint(endpoint: &str) -> Result<String, RouteError> {
    let trimmed = endpoint.trim();
    if trimmed.is_empty() {
        return Err(invalid_endpoint(endpoint, "пустой адрес"));
    }
    if trimmed.chars().any(|c| c.is_whitespace() || c.is_control()) {
        return Err(invalid_endpoint(
            endpoint,
            "адрес содержит пробелы или управляющие символы",
        ));
    }

    if let Some(scheme_end) = trimmed.find("://") {
        let scheme = &trimmed[..scheme_end];
        if scheme.eq_ignore_ascii_case("http") || scheme.eq_ignore_ascii_case("https") {
            let (authority, _) = split_authority(&trimmed[scheme_end + 3..]);
            validate_authority(endpoint, authority, None)?;
            return Ok(trimmed.to_owned());
        }
        return Err(invalid_endpoint(
            endpoint,
            "поддерживаются только схемы http:// и https://",
        ));
    }

    let (authority, suffix) = split_authority(trimmed);
    let host_port = validate_authority(endpoint, authority, Some(DEFAULT_CLICKHOUSE_HTTP_PORT))?;
    Ok(format!("http://{host_port}{suffix}"))
}

fn invalid_endpoint(endpoint: &str, reason: &'static str) -> RouteError {
    RouteError::InvalidEndpoint {
        endpoint: redact_endpoint(endpoint),
        reason,
    }
}

/// Маскирует `userinfo@` перед сохранением endpoint в ошибку:
/// пароль из строки подключения не должен попадать в логи через `Display` ошибки.
fn redact_endpoint(endpoint: &str) -> String {
    let authority_start = match endpoint.find("://") {
        Some(idx) => idx + 3,
        None => 0,
    };
    // Fail-closed: ищем последний '@' по всему хвосту после схемы без обрезки по '/', '?' или '#',
    // чтобы сырой разделитель в пароле не позволил логину или паролю попасть в логи.
    match endpoint[authority_start..].rfind('@') {
        Some(at) => {
            let mut redacted = String::with_capacity(endpoint.len());
            redacted.push_str(&endpoint[..authority_start]);
            redacted.push_str("<redacted>@");
            redacted.push_str(&endpoint[authority_start + at + 1..]);
            redacted
        }
        None => endpoint.to_owned(),
    }
}

/// Отделяет authority от пути, query или fragment.
fn split_authority(rest: &str) -> (&str, &str) {
    match rest.find(['/', '?', '#']) {
        Some(idx) => (&rest[..idx], &rest[idx..]),
        None => (rest, ""),
    }
}

/// Ключ поиска дублей: без схемы, хвостовых `/` и с учётом нечувствительности к регистру.
fn endpoint_dedup_key(canonical: &str) -> String {
    let without_scheme = match canonical.find("://") {
        Some(idx)
            if canonical[..idx].eq_ignore_ascii_case("http")
                || canonical[..idx].eq_ignore_ascii_case("https") =>
        {
            &canonical[idx + 3..]
        }
        _ => canonical,
    };
    without_scheme.trim_end_matches('/').to_ascii_lowercase()
}

/// Проверяет authority вида `[userinfo@]host[:port]` и подставляет `default_port`, если задан.
fn validate_authority(
    original: &str,
    authority: &str,
    default_port: Option<u16>,
) -> Result<String, RouteError> {
    if authority.is_empty() {
        return Err(invalid_endpoint(original, "отсутствует хост"));
    }
    let (prefix, host_port) = match authority.rfind('@') {
        Some(idx) => {
            let (userinfo, rest) = authority.split_at(idx);
            if userinfo.is_empty()
                || rest.len() <= 1
                || userinfo.contains('@')
                || !userinfo.bytes().all(|b| b.is_ascii_graphic())
            {
                return Err(invalid_endpoint(original, "некорректные учётные данные"));
            }
            (&authority[..=idx], &rest[1..])
        }
        None => ("", authority),
    };

    if let Some(after_open) = host_port.strip_prefix('[') {
        let close = after_open
            .find(']')
            .ok_or_else(|| invalid_endpoint(original, "незакрытая скобка IPv6-адреса"))?;
        let ipv6 = &after_open[..close];
        if ipv6.parse::<std::net::Ipv6Addr>().is_err() {
            return Err(invalid_endpoint(original, "некорректный IPv6-адрес"));
        }
        let tail = &after_open[close + 1..];
        if tail.is_empty() {
            return match default_port {
                Some(port) => Ok(format!("{prefix}[{ipv6}]:{port}")),
                None => Ok(format!("{prefix}[{ipv6}]")),
            };
        }
        if let Some(port) = tail.strip_prefix(':') {
            validate_port(original, port)?;
            return Ok(format!("{prefix}[{ipv6}]:{port}"));
        }
        return Err(invalid_endpoint(
            original,
            "некорректный суффикс после IPv6-адреса",
        ));
    }

    let colon_count = host_port.bytes().filter(|&b| b == b':').count();
    match colon_count {
        0 => {
            validate_hostname(original, host_port)?;
            match default_port {
                Some(port) => Ok(format!("{prefix}{host_port}:{port}")),
                None => Ok(format!("{prefix}{host_port}")),
            }
        }
        1 => {
            let (host, port) = host_port
                .split_once(':')
                .ok_or_else(|| invalid_endpoint(original, "некорректный host:port"))?;
            validate_hostname(original, host)?;
            validate_port(original, port)?;
            Ok(format!("{prefix}{host_port}"))
        }
        _ => {
            if host_port.parse::<std::net::Ipv6Addr>().is_err() {
                return Err(invalid_endpoint(
                    original,
                    "некорректный адрес или IPv6 с портом без квадратных скобок",
                ));
            }
            match default_port {
                Some(port) => Ok(format!("{prefix}[{host_port}]:{port}")),
                None => Err(invalid_endpoint(
                    original,
                    "IPv6-адрес в URL со схемой должен быть в квадратных скобках",
                )),
            }
        }
    }
}

fn validate_hostname(original: &str, host: &str) -> Result<(), RouteError> {
    if host.is_empty() {
        return Err(invalid_endpoint(original, "отсутствует хост"));
    }
    if host.parse::<std::net::Ipv4Addr>().is_ok() {
        return Ok(());
    }
    if host.bytes().all(|b| b.is_ascii_digit() || b == b'.') {
        return Err(invalid_endpoint(original, "некорректный IPv4-адрес"));
    }
    let valid_labels = host.len() <= 253
        && host
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'.' | b'_'))
        && host.split('.').all(|label| {
            !label.is_empty()
                && label.len() <= 63
                && !label.starts_with('-')
                && !label.ends_with('-')
        });
    if !valid_labels {
        return Err(invalid_endpoint(original, "некорректное DNS-имя хоста"));
    }
    Ok(())
}

fn validate_port(original: &str, port: &str) -> Result<(), RouteError> {
    if port.is_empty() || port.len() > 5 || !port.bytes().all(|b| b.is_ascii_digit()) {
        return Err(invalid_endpoint(
            original,
            "некорректный порт (ожидается 1..=65535)",
        ));
    }
    match port.parse::<u16>() {
        Ok(1..=65535) => Ok(()),
        _ => Err(invalid_endpoint(
            original,
            "некорректный порт (ожидается 1..=65535)",
        )),
    }
}

/// Одна реплика ClickHouse.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReplicaConfig {
    /// HTTP-адрес узла ClickHouse или Rouse Edge.
    ///
    /// Допускается короткая запись без схемы `http://`: голый IPv4 или DNS-имя без порта
    /// (`"127.0.0.1"`, `"ch-01.internal"`) дополняются портом `8123`
    /// (`"http://127.0.0.1:8123"`). Явные порт и путь сохраняются
    /// (`"ch-01.internal:9000"`, `"127.0.0.1:8123/"`), а IPv6 записывается как `"::1"`,
    /// `"[::1]"` или `"[::1]:9000"`. Явные схемы `http://` и `https://` используются без изменений.
    pub endpoint: String,
    /// Априорная ёмкость (ненулевой вес).
    pub weight: u32,
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_route() -> RouteSnapshot {
        let mut shards = BTreeMap::new();
        shards.insert(0, "p0".to_owned());
        shards.insert(1, "p1".to_owned());
        shards.insert(2, "p1".to_owned());
        let mut pools = BTreeMap::new();
        for (id, port) in [("default", 8123), ("p0", 8123), ("p1", 8124)] {
            pools.insert(
                id.to_owned(),
                PoolConfig {
                    replicas: vec![ReplicaConfig {
                        endpoint: format!("http://127.0.0.1:{port}"),
                        weight: 10,
                    }],
                    compression: Compression::Zstd { level: 3 },
                    max_in_flight: 8,
                },
            );
        }
        let mut streams = BTreeMap::new();
        streams.insert(
            "db.events".to_owned(),
            StreamRoute {
                storage: crate::StorageBackend::Disk,
                push_schema: None,
                default_pool: "default".to_owned(),
                policy: ShardPolicy::Explicit,
                shards,
                pools,
                max_outbox_bytes: None,
                max_pending_batches: None,
                schema_validation: false,
                batching: None,
                durability: None,
            },
        );
        RouteSnapshot {
            generation: Generation::INITIAL,
            streams,
        }
    }

    #[test]
    fn durability_override_serde_and_canonical_compatibility() {
        let mut snap = crate::RuntimeSnapshot {
            generation: Generation::INITIAL,
            bundle_hash: crate::BundleHash::ZERO,
            routes: sample_route(),
            schemas: crate::SchemaSnapshot {
                generation: Generation::INITIAL,
                schemas: BTreeMap::new(),
            },
            transforms: Vec::new(),
            created_at_unix_ms: 0,
        };
        let route = snap.routes.streams.get("db.events").unwrap();
        let json = serde_json::to_string(route).unwrap();
        assert!(!json.contains("\"durability\""));
        let parsed: StreamRoute = serde_json::from_str(&json).unwrap();
        assert_eq!(parsed.durability, None);

        // Канонический JSON и bundle_hash маршрута без override побайтово совпадают с форматом
        // без поля `durability` (ключ опускается на том же месте порядка полей структуры).
        let canonical = snap.canonical_bytes().unwrap();
        let canonical_str = std::str::from_utf8(&canonical).unwrap();
        assert!(!canonical_str.contains("\"durability\""));
        let hash_without = snap.compute_bundle_hash().unwrap();
        assert_eq!(hash_without, crate::BundleHash::compute(&canonical));

        // Строковые варианты совпадают с `Durability` в WAL.
        for (text, expected) in [
            ("\"Relaxed\"", RouteDurability::Relaxed),
            ("\"GroupSync\"", RouteDurability::GroupSync),
        ] {
            let mut v: serde_json::Value = serde_json::from_str(&json).unwrap();
            v["durability"] = serde_json::from_str(text).unwrap();
            let r: StreamRoute = serde_json::from_value(v.clone()).unwrap();
            assert_eq!(r.durability, Some(expected));
            v["durability"] = serde_json::Value::Null;
            let r_null: StreamRoute = serde_json::from_value(v).unwrap();
            assert_eq!(r_null.durability, None);
        }

        snap.routes.streams.get_mut("db.events").unwrap().durability =
            Some(RouteDurability::Relaxed);
        let with_override = snap.compute_bundle_hash().unwrap();
        assert_ne!(with_override, hash_without);
    }

    #[test]
    fn default_and_explicit_shards_have_no_hidden_modulo() {
        let snap = sample_route();
        snap.validate().unwrap();
        assert_eq!(
            snap.resolve("db.events", RouteTarget::DefaultPool)
                .unwrap()
                .replicas[0]
                .endpoint,
            "http://127.0.0.1:8123"
        );
        // Несколько логических N указывают на один физический пул.
        assert_eq!(
            snap.resolve("db.events", RouteTarget::Shard(2)).unwrap(),
            snap.resolve("db.events", RouteTarget::Shard(1)).unwrap()
        );
        assert!(matches!(
            snap.resolve("db.events", RouteTarget::Shard(3)),
            Err(RouteError::UnknownShard { .. })
        ));
    }

    #[test]
    fn rejects_zero_duplicate_and_overflowing_weights() {
        let mut snap = sample_route();
        let route = snap.streams.get_mut("db.events").unwrap();
        route
            .pools
            .get_mut("default")
            .unwrap()
            .replicas
            .push(ReplicaConfig {
                endpoint: "127.0.0.1:8123/".to_owned(),
                weight: 5,
            });
        assert!(matches!(
            snap.validate(),
            Err(RouteError::DuplicateEndpoint { .. })
        ));

        let route = snap.streams.get_mut("db.events").unwrap();
        route.pools.get_mut("default").unwrap().replicas = vec![
            ReplicaConfig {
                endpoint: "a:8123".to_owned(),
                weight: u32::MAX,
            },
            ReplicaConfig {
                endpoint: "b:8123".to_owned(),
                weight: 1,
            },
        ];
        assert!(matches!(
            snap.validate(),
            Err(RouteError::WeightOverflow(_))
        ));

        snap.streams
            .get_mut("db.events")
            .unwrap()
            .pools
            .get_mut("default")
            .unwrap()
            .replicas[0]
            .weight = 0;
        assert!(matches!(
            snap.validate(),
            Err(RouteError::ZeroWeight { .. })
        ));
    }

    #[test]
    fn rejects_zero_max_in_flight() {
        let mut snap = sample_route();
        snap.streams
            .get_mut("db.events")
            .unwrap()
            .pools
            .get_mut("default")
            .unwrap()
            .max_in_flight = 0;
        assert!(matches!(
            snap.validate(),
            Err(RouteError::ZeroMaxInFlight { .. })
        ));
    }

    #[test]
    fn normalizes_short_and_explicit_endpoints() {
        let cases = [
            ("127.0.0.1", "http://127.0.0.1:8123"),
            ("ch-01.internal", "http://ch-01.internal:8123"),
            ("localhost:8123", "http://localhost:8123"),
            ("ch-01.internal:9000", "http://ch-01.internal:9000"),
            ("127.0.0.1:8123/ ", "http://127.0.0.1:8123/"),
            ("ch-01.internal/edge", "http://ch-01.internal:8123/edge"),
            ("::1", "http://[::1]:8123"),
            ("::1:9000", "http://[::1:9000]:8123"),
            ("[::1]", "http://[::1]:8123"),
            ("[::1]:9000", "http://[::1]:9000"),
            ("[2001:db8::1]/edge", "http://[2001:db8::1]:8123/edge"),
            ("ch?x=1", "http://ch:8123?x=1"),
            ("ch:9000#fragment", "http://ch:9000#fragment"),
            ("[::1]?x=1", "http://[::1]:8123?x=1"),
            (
                "user:pass@ch:9000/path?q=1#frag",
                "http://user:pass@ch:9000/path?q=1#frag",
            ),
            (
                "http://user:pass@ch:9000/path?q=1#frag",
                "http://user:pass@ch:9000/path?q=1#frag",
            ),
            ("http://127.0.0.1", "http://127.0.0.1"),
            ("http://127.0.0.1:8123/ ", "http://127.0.0.1:8123/"),
            ("http://ch:80/path", "http://ch:80/path"),
            ("https://ch:8443/", "https://ch:8443/"),
            ("https://ch:443", "https://ch:443"),
            ("https://[::1]:8443/path", "https://[::1]:8443/path"),
            ("HTTP://ch:8123", "HTTP://ch:8123"),
            ("HTTPS://CH", "HTTPS://CH"),
        ];
        for (input, expected) in cases {
            assert_eq!(
                normalize_endpoint(input).unwrap(),
                expected,
                "неверная нормализация для {input:?}"
            );
        }
    }

    #[test]
    fn rejects_invalid_endpoints() {
        let invalid = [
            "",
            "   ",
            "http://",
            "https://",
            "ch host",
            "ch\t01",
            "ch\n01",
            ":8123",
            "ch:",
            "ch:abc",
            "ch:0",
            "ch:70000",
            "[::1",
            "[not-ipv6]",
            "[::1]extra",
            "::gg",
            "999.999.1.1",
            "ftp://ch:21",
            "ch@@bad",
            "http://::1",
            "http://::1:8123",
        ];
        for input in invalid {
            assert!(
                matches!(
                    normalize_endpoint(input),
                    Err(RouteError::InvalidEndpoint { .. })
                ),
                "ожидалась ошибка валидации для {input:?}"
            );
        }

        let mut snap = sample_route();
        snap.streams
            .get_mut("db.events")
            .unwrap()
            .pools
            .get_mut("default")
            .unwrap()
            .replicas[0]
            .endpoint = "ch:99999".to_owned();
        assert!(matches!(
            snap.validate(),
            Err(RouteError::InvalidEndpoint { .. })
        ));
    }

    #[test]
    fn redacts_userinfo_in_endpoint_errors() {
        for input in [
            "user:supersecret@ch:99999",
            "http://user:supersecret@ch:99999",
            "https://user:supersecret@ch:abc",
        ] {
            let err = normalize_endpoint(input).unwrap_err();
            let rendered = err.to_string();
            assert!(
                !rendered.contains("supersecret") && !rendered.contains(input),
                "секрет утёк в ошибку: {rendered}"
            );
            assert!(
                rendered.contains("<redacted>@ch:"),
                "ожидалась маскировка userinfo: {rendered}"
            );
        }

        let mut snap = sample_route();
        {
            let replicas = &mut snap
                .streams
                .get_mut("db.events")
                .unwrap()
                .pools
                .get_mut("default")
                .unwrap()
                .replicas;
            replicas[0].endpoint = "http://user:supersecret@ch:8123".to_owned();
            replicas.push(ReplicaConfig {
                endpoint: "http://user:supersecret@CH:8123/".to_owned(),
                weight: 1,
            });
        }
        let dup_err = snap.validate().unwrap_err();
        let rendered = dup_err.to_string();
        assert!(matches!(dup_err, RouteError::DuplicateEndpoint { .. }));
        assert!(
            !rendered.contains("supersecret"),
            "секрет в DuplicateEndpoint: {rendered}"
        );

        snap.streams
            .get_mut("db.events")
            .unwrap()
            .pools
            .get_mut("default")
            .unwrap()
            .replicas[1]
            .weight = 0;
        let zero_err = snap.validate().unwrap_err();
        let rendered = zero_err.to_string();
        assert!(matches!(zero_err, RouteError::ZeroWeight { .. }));
        assert!(
            !rendered.contains("supersecret"),
            "секрет в ZeroWeight: {rendered}"
        );
    }

    #[test]
    fn redacts_userinfo_with_raw_delimiters_in_password() {
        for input in [
            "http://superuser:supersecret/frag@ch:99999",
            "http://superuser:supersecret?frag@ch:99999",
            "https://superuser:supersecret#frag@ch:99999",
        ] {
            let err = normalize_endpoint(input).unwrap_err();
            let rendered = err.to_string();
            for secret_part in ["superuser", "supersecret", "secret", "frag"] {
                assert!(
                    !rendered.contains(secret_part),
                    "фрагмент {secret_part:?} утёк в ошибку: {rendered}"
                );
            }
            assert!(rendered.contains("<redacted>@ch:99999"));
        }
    }

    #[test]
    fn deduplicates_endpoints_by_canonical_form() {
        let mut snap = sample_route();
        let replicas = &mut snap
            .streams
            .get_mut("db.events")
            .unwrap()
            .pools
            .get_mut("default")
            .unwrap()
            .replicas;
        replicas[0].endpoint = "ch".to_owned();
        replicas.push(ReplicaConfig {
            endpoint: "HTTP://CH:8123/".to_owned(),
            weight: 1,
        });
        assert!(matches!(
            snap.validate(),
            Err(RouteError::DuplicateEndpoint { .. })
        ));

        snap.streams
            .get_mut("db.events")
            .unwrap()
            .pools
            .get_mut("default")
            .unwrap()
            .replicas[1]
            .endpoint = "http://ch:8124".to_owned();
        snap.validate().unwrap();
    }

    #[test]
    fn hash_policy_requires_complete_in_range_bucket_map() {
        let mut snap = sample_route();
        let mut buckets = BTreeMap::new();
        buckets.insert(0, "p0".to_owned());
        buckets.insert(2, "p1".to_owned());
        snap.streams.get_mut("db.events").unwrap().policy = ShardPolicy::Hash {
            key_columns: vec!["user_id".to_owned()],
            bucket_count: 3,
            bucket_to_pool: buckets.clone(),
            missing_key: MissingHashKeyPolicy::default(),
        };
        assert!(matches!(
            snap.validate(),
            Err(RouteError::InvalidHashPolicy { .. })
        ));

        buckets.insert(1, "p1".to_owned());
        snap.streams.get_mut("db.events").unwrap().policy = ShardPolicy::Hash {
            key_columns: vec!["user_id".to_owned()],
            bucket_count: 3,
            bucket_to_pool: buckets.clone(),
            missing_key: MissingHashKeyPolicy::default(),
        };
        snap.validate().unwrap();

        buckets.insert(3, "p0".to_owned());
        snap.streams.get_mut("db.events").unwrap().policy = ShardPolicy::Hash {
            key_columns: vec!["user_id".to_owned()],
            bucket_count: 3,
            bucket_to_pool: buckets,
            missing_key: MissingHashKeyPolicy::default(),
        };
        assert!(matches!(
            snap.validate(),
            Err(RouteError::InvalidHashPolicy { .. })
        ));
    }

    #[test]
    fn canonical_key_is_length_prefixed_and_type_tagged() {
        let cols = vec!["a".to_owned(), "b".to_owned()];
        let k1 = encode_shard_key(
            &cols,
            &[ShardKeyValue::Text("ab"), ShardKeyValue::Text("c")],
        )
        .unwrap();
        let k2 = encode_shard_key(
            &cols,
            &[ShardKeyValue::Text("a"), ShardKeyValue::Text("bc")],
        )
        .unwrap();
        assert_ne!(k1, k2, "length-prefix обязан разделять границы полей");

        let int_key = encode_shard_key(&["x".into()], &[ShardKeyValue::Int(1)]).unwrap();
        let uint_key = encode_shard_key(&["x".into()], &[ShardKeyValue::UInt(1)]).unwrap();
        let text_key = encode_shard_key(&["x".into()], &[ShardKeyValue::Text("1")]).unwrap();
        assert_ne!(int_key, uint_key);
        assert_ne!(uint_key, text_key);

        // -0.0 и +0.0 канонически равны, разные порядки колонок — различны.
        let neg_zero = encode_shard_key(&["f".into()], &[ShardKeyValue::Float(-0.0)]).unwrap();
        let pos_zero = encode_shard_key(&["f".into()], &[ShardKeyValue::Float(0.0)]).unwrap();
        assert_eq!(neg_zero, pos_zero);
        let swapped = encode_shard_key(
            &["b".to_owned(), "a".to_owned()],
            &[ShardKeyValue::Text("c"), ShardKeyValue::Text("ab")],
        )
        .unwrap();
        assert_ne!(k1, swapped);
    }

    #[test]
    fn hash_policy_routes_by_bucket_and_respects_missing_key_policy() {
        let mut snap = sample_route();
        let mut buckets = BTreeMap::new();
        buckets.insert(0, "default".to_owned());
        buckets.insert(1, "p0".to_owned());
        buckets.insert(2, "p1".to_owned());
        let route = snap.streams.get_mut("db.events").unwrap();
        route.policy = ShardPolicy::Hash {
            key_columns: vec!["user_id".into()],
            bucket_count: 3,
            bucket_to_pool: buckets,
            missing_key: MissingHashKeyPolicy::Error,
        };
        route.shards.insert(7, "p1".to_owned());

        let key = encode_shard_key(&["user_id".into()], &[ShardKeyValue::UInt(42)]).unwrap();
        let expected_bucket = shard_key_bucket(&key, 3).unwrap();
        let resolved = snap
            .resolve_with_key("db.events", RouteTarget::DefaultPool, Some(&key))
            .unwrap();
        assert_eq!(resolved.bucket, Some(expected_bucket));

        // Явный @N имеет приоритет и не требует shard_key.
        let explicit = snap
            .resolve_with_key("db.events", RouteTarget::Shard(7), None)
            .unwrap();
        assert_eq!(explicit.pool_id, "p1");
        assert_eq!(explicit.bucket, None);

        assert!(matches!(
            snap.resolve_with_key("db.events", RouteTarget::DefaultPool, None),
            Err(RouteError::MissingShardKey(_))
        ));

        snap.streams.get_mut("db.events").unwrap().policy = ShardPolicy::Hash {
            key_columns: vec!["user_id".into()],
            bucket_count: 3,
            bucket_to_pool: BTreeMap::from([
                (0, "default".into()),
                (1, "p0".into()),
                (2, "p1".into()),
            ]),
            missing_key: MissingHashKeyPolicy::FallbackToDefault,
        };
        let fallback = snap
            .resolve_with_key("db.events", RouteTarget::DefaultPool, None)
            .unwrap();
        assert_eq!(fallback.pool_id, "default");
        assert_eq!(fallback.bucket, None);
    }

    #[test]
    fn virtual_bucket_remap_moves_only_keys_of_remapped_buckets() {
        let bucket_count = 256u32;
        let col = ["tenant".into()];
        let initial_map: BTreeMap<u32, String> = (0..bucket_count)
            .map(|b| {
                let pool = if b < 128 { "pool_a" } else { "pool_b" };
                (b, pool.to_owned())
            })
            .collect();
        let mut remapped_map = initial_map.clone();
        // Переносим 16 бакетов (12,5% от диапазона pool_b) на новую реплику.
        for b in 128..144 {
            remapped_map.insert(b, "pool_c".into());
        }

        let mut unchanged_same = 0usize;
        let mut changed = 0usize;
        let mut c_received = 0usize;
        for id in 0..10_000u64 {
            let key = encode_shard_key(&col, &[ShardKeyValue::UInt(id)]).unwrap();
            let bucket = shard_key_bucket(&key, bucket_count).unwrap();
            let before = &initial_map[&bucket];
            let after = &remapped_map[&bucket];
            if before == after {
                unchanged_same += 1;
            } else {
                changed += 1;
                assert_eq!(before, "pool_b");
                assert_eq!(after, "pool_c");
            }
            if after == "pool_c" {
                c_received += 1;
            }
        }
        assert_eq!(unchanged_same + changed, 10_000);
        assert_eq!(c_received, changed);
        // При наивном `hash % 2 -> hash % 3` переехало бы ~50% ключей; виртуальные бакеты
        // перемещают только долю перенастроенных бакетов (~6,25% трафика).
        assert!(changed < 1_000, "переехало {changed} из 10_000 ключей");
    }

    #[test]
    fn canonical_key_distinguishes_temporal_units_and_decimal_scale() {
        let col = ["k".into()];
        let ts_s = encode_shard_key(
            &col,
            &[ShardKeyValue::Timestamp {
                unit: TimeUnit::Second,
                value: 1_700_000_000,
            }],
        )
        .unwrap();
        let ts_ms = encode_shard_key(
            &col,
            &[ShardKeyValue::Timestamp {
                unit: TimeUnit::Millisecond,
                value: 1_700_000_000,
            }],
        )
        .unwrap();
        let ts_us = encode_shard_key(
            &col,
            &[ShardKeyValue::Timestamp {
                unit: TimeUnit::Microsecond,
                value: 1_700_000_000,
            }],
        )
        .unwrap();
        let plain_int = encode_shard_key(&col, &[ShardKeyValue::Int(1_700_000_000)]).unwrap();
        assert_ne!(ts_s, ts_ms);
        assert_ne!(ts_ms, ts_us);
        assert_ne!(ts_s, plain_int);

        let dec_a = encode_shard_key(
            &col,
            &[ShardKeyValue::Decimal128 {
                precision: 10,
                scale: 2,
                value: 12345,
            }],
        )
        .unwrap();
        let dec_b = encode_shard_key(
            &col,
            &[ShardKeyValue::Decimal128 {
                precision: 18,
                scale: 4,
                value: 12345,
            }],
        )
        .unwrap();
        let dec_c = encode_shard_key(
            &col,
            &[ShardKeyValue::Decimal128 {
                precision: 10,
                scale: 3,
                value: 12345,
            }],
        )
        .unwrap();
        assert_ne!(dec_a, dec_b);
        assert_ne!(dec_a, dec_c);
        assert_ne!(
            dec_a,
            encode_shard_key(&col, &[ShardKeyValue::Int128(12345)]).unwrap()
        );
        let date = encode_shard_key(&col, &[ShardKeyValue::Date32(19_000)]).unwrap();
        assert_ne!(
            date,
            encode_shard_key(&col, &[ShardKeyValue::Int(19_000)]).unwrap()
        );
    }

    #[test]
    fn table_quotas_keep_legacy_canonical_json_and_hash_unchanged() {
        let mut snap = sample_route();
        let legacy_json = serde_json::to_string(&snap).unwrap();
        assert!(!legacy_json.contains("max_outbox_bytes"));
        assert!(!legacy_json.contains("max_pending_batches"));

        // Старый бандл без новых полей десериализуется с None и сериализуется байт-в-байт.
        let mut from_legacy: RouteSnapshot = serde_json::from_str(&legacy_json).unwrap();
        assert_eq!(from_legacy, snap);
        assert_eq!(serde_json::to_string(&from_legacy).unwrap(), legacy_json);

        // Явный JSON null эквивалентен отсутствию поля и не меняет canonical JSON.
        from_legacy
            .streams
            .get_mut("db.events")
            .unwrap()
            .max_outbox_bytes = None;
        from_legacy
            .streams
            .get_mut("db.events")
            .unwrap()
            .max_pending_batches = None;
        assert_eq!(serde_json::to_string(&from_legacy).unwrap(), legacy_json);

        let hash_of = |routes: RouteSnapshot| {
            crate::RuntimeSnapshot {
                generation: routes.generation,
                bundle_hash: crate::BundleHash::ZERO,
                routes,
                schemas: crate::SchemaSnapshot {
                    generation: Generation::INITIAL,
                    schemas: BTreeMap::new(),
                },
                transforms: Vec::new(),
                created_at_unix_ms: 1_800_000_000_000,
            }
            .compute_bundle_hash()
            .unwrap()
        };
        let legacy_hash = hash_of(snap.clone());
        assert_eq!(hash_of(from_legacy), legacy_hash);

        // Some(0) и положительные квоты валидны, сериализуются и меняют хеш бандла.
        let route = snap.streams.get_mut("db.events").unwrap();
        route.max_outbox_bytes = Some(0);
        route.max_pending_batches = Some(0);
        snap.validate().unwrap();
        let zero_json = serde_json::to_string(&snap).unwrap();
        assert!(zero_json.contains("\"max_outbox_bytes\":0"));
        assert!(zero_json.contains("\"max_pending_batches\":0"));
        assert_ne!(hash_of(snap.clone()), legacy_hash);

        let route = snap.streams.get_mut("db.events").unwrap();
        route.max_outbox_bytes = Some(1 << 20);
        route.max_pending_batches = Some(128);
        snap.validate().unwrap();
        let positive: RouteSnapshot =
            serde_json::from_str(&serde_json::to_string(&snap).unwrap()).unwrap();
        assert_eq!(positive, snap);
        assert_ne!(hash_of(positive), legacy_hash);
    }

    #[test]
    fn storage_and_push_schema_keep_legacy_canonical_json_and_hash() {
        let mut snap = sample_route();
        let legacy_json = serde_json::to_string(&snap).unwrap();
        assert!(!legacy_json.contains("storage"));
        assert!(!legacy_json.contains("push_schema"));

        let mut from_legacy: RouteSnapshot = serde_json::from_str(&legacy_json).unwrap();
        assert_eq!(from_legacy, snap);
        assert_eq!(
            from_legacy.streams["db.events"].storage,
            StorageBackend::Disk
        );
        assert_eq!(from_legacy.streams["db.events"].push_schema, None);

        let hash_of = |routes: RouteSnapshot| {
            crate::RuntimeSnapshot {
                generation: routes.generation,
                bundle_hash: crate::BundleHash::ZERO,
                routes,
                schemas: crate::SchemaSnapshot {
                    generation: Generation::INITIAL,
                    schemas: BTreeMap::new(),
                },
                transforms: Vec::new(),
                created_at_unix_ms: 1_800_000_000_000,
            }
            .compute_bundle_hash()
            .unwrap()
        };
        let legacy_hash = hash_of(snap.clone());
        assert_eq!(hash_of(from_legacy.clone()), legacy_hash);

        // Явные дефолтные значения не меняют сериализованное представление.
        from_legacy.streams.get_mut("db.events").unwrap().storage = StorageBackend::Disk;
        from_legacy
            .streams
            .get_mut("db.events")
            .unwrap()
            .push_schema = None;
        assert_eq!(serde_json::to_string(&from_legacy).unwrap(), legacy_json);

        let route = snap.streams.get_mut("db.events").unwrap();
        route.storage = StorageBackend::Memory;
        route.push_schema = Some(PushSchemaRouteConfig {
            registry: Some("main".to_owned()),
            subject: Some("db.events-value".to_owned()),
            ..PushSchemaRouteConfig::default()
        });
        snap.validate().unwrap();
        let non_default_json = serde_json::to_string(&snap).unwrap();
        assert!(non_default_json.contains("\"storage\":\"memory\""));
        assert!(non_default_json.contains("\"push_schema\""));
        assert_ne!(hash_of(snap.clone()), legacy_hash);

        // Пустые строки в push_schema отклоняются валидацией маршрута.
        snap.streams.get_mut("db.events").unwrap().push_schema = Some(PushSchemaRouteConfig {
            subject: Some("   ".to_owned()),
            ..PushSchemaRouteConfig::default()
        });
        assert!(matches!(
            snap.validate(),
            Err(RouteError::InvalidField { .. })
        ));
    }

    #[test]
    fn batching_override_and_schema_validation_keep_legacy_json_hash_and_validate_positive() {
        let mut snap = sample_route();
        let legacy_json = serde_json::to_string(&snap).unwrap();
        assert!(!legacy_json.contains("batching"));
        assert!(!legacy_json.contains("schema_validation"));

        let from_legacy: RouteSnapshot = serde_json::from_str(&legacy_json).unwrap();
        assert_eq!(from_legacy, snap);
        let route_ref = &from_legacy.streams["db.events"];
        assert!(!route_ref.schema_validation);
        assert_eq!(route_ref.batching, None);

        let hash_of = |routes: RouteSnapshot| {
            crate::RuntimeSnapshot {
                generation: routes.generation,
                bundle_hash: crate::BundleHash::ZERO,
                routes,
                schemas: crate::SchemaSnapshot {
                    generation: Generation::INITIAL,
                    schemas: BTreeMap::new(),
                },
                transforms: Vec::new(),
                created_at_unix_ms: 1_800_000_000_000,
            }
            .compute_bundle_hash()
            .unwrap()
        };
        let legacy_hash = hash_of(snap.clone());
        assert_eq!(hash_of(from_legacy), legacy_hash);

        // Явные дефолты сериализуются байт-в-байт как прежний JSON.
        let explicit_default = snap.streams.get_mut("db.events").unwrap();
        explicit_default.schema_validation = false;
        explicit_default.batching = None;
        assert_eq!(serde_json::to_string(&snap).unwrap(), legacy_json);
        assert_eq!(hash_of(snap.clone()), legacy_hash);

        // Валидный override (`enabled = Some(false)` валидно; пороги только > 0).
        {
            let route = snap.streams.get_mut("db.events").unwrap();
            route.batching = Some(RouteBatchingOverride {
                enabled: Some(false),
                max_rows: Some(500),
                max_bytes: Some(1 << 20),
                max_wait_ms: Some(25),
                ..RouteBatchingOverride::default()
            });
        }
        snap.validate().unwrap();
        let custom_json = serde_json::to_string(&snap).unwrap();
        assert!(custom_json.contains("\"batching\""));
        assert!(custom_json.contains("\"enabled\":false"));
        assert!(!custom_json.contains("schema_validation"));
        assert_ne!(hash_of(snap.clone()), legacy_hash);
        let roundtrip: RouteSnapshot = serde_json::from_str(&custom_json).unwrap();
        assert_eq!(roundtrip, snap);

        for field in ["max_rows", "max_bytes", "max_wait_ms"] {
            let mut ov = RouteBatchingOverride {
                enabled: Some(false),
                ..RouteBatchingOverride::default()
            };
            match field {
                "max_rows" => ov.max_rows = Some(0),
                "max_bytes" => ov.max_bytes = Some(0),
                "max_wait_ms" => ov.max_wait_ms = Some(0),
                _ => unreachable!(),
            }
            snap.streams.get_mut("db.events").unwrap().batching = Some(ov);
            assert!(
                matches!(
                    snap.validate(),
                    Err(RouteError::InvalidField { field: f, .. }) if f == format!("batching.{field}")
                ),
                "нулевой порог {field} обязан отклоняться"
            );
        }

        // `enabled = Some(false)` без порогов валиден и явно присутствует в JSON.
        snap.streams.get_mut("db.events").unwrap().batching = Some(RouteBatchingOverride {
            enabled: Some(false),
            ..RouteBatchingOverride::default()
        });
        snap.validate().unwrap();
        assert!(
            serde_json::to_string(&snap)
                .unwrap()
                .contains("\"batching\":{\"enabled\":false}")
        );

        snap.streams.get_mut("db.events").unwrap().schema_validation = true;
        assert!(
            serde_json::to_string(&snap)
                .unwrap()
                .contains("\"schema_validation\":true")
        );
        snap.validate().unwrap();
    }

    #[test]
    fn route_key_with_at_sign_rejected_but_request_suffix_allowed() {
        let mut snap = sample_route();
        snap.validate().unwrap();
        assert!(
            snap.resolve("db.events", RouteTarget::Shard(1)).is_ok(),
            "запрос с суффиксом @1 для обычного ключа маршрута обязан разрешаться"
        );

        let route = snap.streams.remove("db.events").unwrap();
        snap.streams.insert("db.events@1".to_owned(), route);
        match snap.validate() {
            Err(RouteError::InvalidField { stream, field, .. }) => {
                assert_eq!(stream, "db.events@1");
                assert_eq!(field, "key");
            }
            other => panic!("ключ маршрута с '@' обязан отклоняться: {other:?}"),
        }
    }

    #[test]
    fn streams_type_deserializer_rejects_duplicate_keys_in_raw_json() {
        let snap = sample_route();
        let canonical = serde_json::to_string(&snap).unwrap();
        let decoded: RouteSnapshot = serde_json::from_str(&canonical).unwrap();
        assert_eq!(decoded, snap);

        let route_json = serde_json::to_string(&snap.streams["db.events"]).unwrap();
        let raw_dup = format!(
            "{{\"generation\":1,\"streams\":{{\"db.events\":{route_json},\"db.events\":{route_json}}}}}"
        );
        let err = serde_json::from_str::<RouteSnapshot>(&raw_dup)
            .expect_err("дубль ключа streams на уровне типа обязан отклоняться");
        assert!(
            err.to_string().contains("повторяющийся ключ маршрута"),
            "неожиданный текст ошибки: {err}"
        );
    }

    #[test]
    fn route_batching_drop_missing_override_inheritance_and_enabled_semantics() {
        // (а) None наследует базу в обе стороны.
        let empty = RouteBatchingOverride::default();
        assert_eq!(empty.effective_drop_missing(true, false), (true, false));
        assert_eq!(empty.effective_drop_missing(false, true), (false, true));

        // (б) Асимметричная база и частичный Some: table и column не переставляются местами.
        let only_table_false = RouteBatchingOverride {
            drop_missing_table: Some(false),
            ..RouteBatchingOverride::default()
        };
        assert_eq!(
            only_table_false.effective_drop_missing(true, false),
            (false, false)
        );
        assert_eq!(
            only_table_false.effective_drop_missing(false, true),
            (false, true)
        );
        let only_col_false = RouteBatchingOverride {
            drop_missing_column: Some(false),
            ..RouteBatchingOverride::default()
        };
        assert_eq!(
            only_col_false.effective_drop_missing(true, true),
            (true, false)
        );
        assert_eq!(
            only_col_false.effective_drop_missing(false, false),
            (false, false)
        );

        // (в) enabled = Some(false) управляет только склейкой и не гасит drop_missing override
        // (как и для max_rows/max_wait_ms, которые берутся через unwrap_or независимо от enabled).
        let direct_with_drop = RouteBatchingOverride {
            enabled: Some(false),
            max_rows: Some(10),
            drop_missing_table: Some(false),
            drop_missing_column: Some(true),
            ..RouteBatchingOverride::default()
        };
        assert_eq!(
            direct_with_drop.effective_drop_missing(true, false),
            (false, true)
        );
        let direct_inherit = RouteBatchingOverride {
            enabled: Some(false),
            ..RouteBatchingOverride::default()
        };
        assert_eq!(
            direct_inherit.effective_drop_missing(false, true),
            (false, true)
        );
    }

    #[test]
    fn route_batching_drop_missing_omitted_in_json() {
        // (г) Без новых полей сериализация побайтово совпадает со старым набором полей.
        let legacy_fields = RouteBatchingOverride {
            enabled: Some(false),
            max_rows: Some(500),
            max_bytes: Some(1 << 20),
            max_wait_ms: Some(25),
            drop_missing_table: None,
            drop_missing_column: None,
        };
        let json = String::from_utf8(serde_json::to_vec(&legacy_fields).unwrap()).unwrap();
        assert!(!json.contains("drop_missing"));
        assert_eq!(
            json,
            "{\"enabled\":false,\"max_rows\":500,\"max_bytes\":1048576,\"max_wait_ms\":25}"
        );
        assert_eq!(
            serde_json::to_string(&RouteBatchingOverride::default()).unwrap(),
            "{}"
        );
    }
}
