use serde::{Deserialize, Serialize};

use crate::error::CoreError;
use crate::id::{BatchId, BundleHash, Generation, SchemaId};
use crate::route::PinnedRoute;

const MAGIC: [u8; 2] = *b"RB";
const VERSION: u8 = 2;
const MIN_SUPPORTED_VERSION: u8 = 1;

/// Логический выбор шарда при приёме батча.
///
/// Решение фиксируется в метаданных и не пересчитывается при replay из WAL.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum RouteTarget {
    /// Без суффикса `@N` — пул по умолчанию.
    DefaultPool,
    /// Явный логический шард `@N` (без скрытого `N % S`).
    Shard(u32),
}

/// Формат полезной нагрузки батча.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum PayloadFormat {
    /// Колоночный Arrow IPC (канонический формат внутри агента и WAL).
    ArrowIpc,
    /// ClickHouse `FORMAT Native` для прямой HTTP-отправки.
    Native,
    /// ClickHouse `FORMAT RowBinary`.
    RowBinary,
    /// JSONEachRow (ingress/отладка).
    JsonEachRow,
    /// Неинтерпретированный поток байтов.
    RawBytes,
}

/// Сжатие тела INSERT.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Compression {
    /// Без сжатия.
    None,
    /// Zstd со стандартным HTTP `Content-Encoding: zstd`.
    Zstd {
        /// Уровень сжатия zstd.
        level: i32,
    },
    /// LZ4 (низколатентный профиль).
    Lz4,
}

/// Неизменяемые метаданные батча, сохраняемые в WAL вместе с payload.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BatchMetadata {
    /// Стабильный идентификатор батча / токен дедупликации.
    pub batch_id: BatchId,
    /// Хеш бандла конфигурации, на котором принято решение.
    pub bundle_hash: BundleHash,
    /// Идентификатор схемы.
    pub schema_id: SchemaId,
    /// Поколение схемы.
    pub schema_generation: Generation,
    /// Поколение маршрутов.
    pub route_generation: Generation,
    /// Логический поток (`db.table`).
    pub stream: String,
    /// Выбранный логический шард или default pool.
    pub target: RouteTarget,
    /// Формат payload.
    pub format: PayloadFormat,
    /// Сжатие payload.
    pub compression: Compression,
    /// Число строк в батче.
    pub row_count: u64,
    /// Размер несжатого payload в байтах.
    pub uncompressed_bytes: u64,
    /// Время создания (Unix epoch, миллисекунды).
    pub created_at_unix_ms: u64,
    /// Закреплённый на admission маршрут (пул, бакет и реплики), сохраняемый в WAL.
    /// Отсутствует только у записей, созданных до появления поля или вне push-ingress.
    #[serde(default)]
    pub pinned_route: Option<PinnedRoute>,
}

impl BatchMetadata {
    /// Максимальная длина имени потока в бинарном заголовке (`u16::MAX` байт).
    pub const MAX_STREAM_BYTES: usize = u16::MAX as usize;
    /// Максимальная длина `pool_id` и endpoint'а реплики в закреплённом маршруте.
    pub const MAX_ROUTE_STR_BYTES: usize = u16::MAX as usize;

    /// Валидирует поля метаданных перед кодированием.
    pub fn validate(&self) -> Result<(), CoreError> {
        if self.stream.len() > Self::MAX_STREAM_BYTES {
            return Err(CoreError::FieldTooLong {
                field: "stream",
                max: Self::MAX_STREAM_BYTES,
                actual: self.stream.len(),
            });
        }
        if let Some(pinned) = &self.pinned_route {
            if pinned.pool_id.len() > Self::MAX_ROUTE_STR_BYTES {
                return Err(CoreError::FieldTooLong {
                    field: "pinned_route.pool_id",
                    max: Self::MAX_ROUTE_STR_BYTES,
                    actual: pinned.pool_id.len(),
                });
            }
            if pinned.pool.replicas.len() > u32::MAX as usize {
                return Err(CoreError::FieldTooLong {
                    field: "pinned_route.pool.replicas",
                    max: u32::MAX as usize,
                    actual: pinned.pool.replicas.len(),
                });
            }
            for replica in &pinned.pool.replicas {
                if replica.endpoint.len() > Self::MAX_ROUTE_STR_BYTES {
                    return Err(CoreError::FieldTooLong {
                        field: "pinned_route.pool.replicas.endpoint",
                        max: Self::MAX_ROUTE_STR_BYTES,
                        actual: replica.endpoint.len(),
                    });
                }
            }
        }
        Ok(())
    }

    /// Возвращает точный размер бинарного представления в байтах.
    pub fn encoded_len(&self) -> Result<usize, CoreError> {
        self.validate()?;
        let compression_len = match self.compression {
            Compression::Zstd { .. } => 5,
            Compression::None | Compression::Lz4 => 1,
        };
        let target_len = match self.target {
            RouteTarget::DefaultPool => 1,
            RouteTarget::Shard(_) => 5,
        };
        // magic(2) + version(1) + id(16) + hash(32) + 3*u64(24) + stream_len(2)
        // + target + format(1) + compression + row_count(8) + bytes(8) + ts(8) + pinned_route
        let base = 3 + 16 + 32 + 24 + 2 + self.stream.len() + target_len + 1 + compression_len + 24;
        Ok(base + self.pinned_route_encoded_len())
    }

    fn pinned_route_encoded_len(&self) -> usize {
        let Some(pinned) = &self.pinned_route else {
            return 1;
        };
        let compression_len = match pinned.pool.compression {
            Compression::Zstd { .. } => 5,
            Compression::None | Compression::Lz4 => 1,
        };
        let bucket_len = if pinned.bucket.is_some() { 5 } else { 1 };
        let replicas_len: usize = pinned
            .pool
            .replicas
            .iter()
            .map(|r| 2 + r.endpoint.len() + 4)
            .sum();
        // tag(1) + pool_id_len(2) + pool_id + bucket + compression + max_in_flight(8) + count(4) + replicas
        1 + 2 + pinned.pool_id.len() + bucket_len + compression_len + 8 + 4 + replicas_len
    }

    /// Кодирует заголовок в компактный детерминированный бинарный формат (без аллокаций
    /// сверх ёмкости `out`). При ошибке валидации буфер `out` не изменяется.
    pub fn encode(&self, out: &mut Vec<u8>) -> Result<(), CoreError> {
        self.validate()?;
        let stream_len = u16::try_from(self.stream.len()).map_err(|_| CoreError::FieldTooLong {
            field: "stream",
            max: Self::MAX_STREAM_BYTES,
            actual: self.stream.len(),
        })?;
        out.reserve(self.encoded_len()?);
        out.extend_from_slice(&MAGIC);
        out.push(VERSION);
        out.extend_from_slice(self.batch_id.as_bytes());
        out.extend_from_slice(self.bundle_hash.as_bytes());
        out.extend_from_slice(&self.schema_id.0.to_le_bytes());
        out.extend_from_slice(&self.schema_generation.0.to_le_bytes());
        out.extend_from_slice(&self.route_generation.0.to_le_bytes());
        out.extend_from_slice(&stream_len.to_le_bytes());
        out.extend_from_slice(&self.stream.as_bytes()[..usize::from(stream_len)]);
        match self.target {
            RouteTarget::DefaultPool => out.push(0),
            RouteTarget::Shard(shard) => {
                out.push(1);
                out.extend_from_slice(&shard.to_le_bytes());
            }
        }
        out.push(match self.format {
            PayloadFormat::ArrowIpc => 0,
            PayloadFormat::Native => 1,
            PayloadFormat::RowBinary => 2,
            PayloadFormat::JsonEachRow => 3,
            PayloadFormat::RawBytes => 4,
        });
        match self.compression {
            Compression::None => out.push(0),
            Compression::Lz4 => out.push(1),
            Compression::Zstd { level } => {
                out.push(2);
                out.extend_from_slice(&level.to_le_bytes());
            }
        }
        out.extend_from_slice(&self.row_count.to_le_bytes());
        out.extend_from_slice(&self.uncompressed_bytes.to_le_bytes());
        out.extend_from_slice(&self.created_at_unix_ms.to_le_bytes());
        match &self.pinned_route {
            None => out.push(0),
            Some(pinned) => {
                out.push(1);
                let pool_id_len =
                    u16::try_from(pinned.pool_id.len()).map_err(|_| CoreError::FieldTooLong {
                        field: "pinned_route.pool_id",
                        max: Self::MAX_ROUTE_STR_BYTES,
                        actual: pinned.pool_id.len(),
                    })?;
                out.extend_from_slice(&pool_id_len.to_le_bytes());
                out.extend_from_slice(&pinned.pool_id.as_bytes()[..usize::from(pool_id_len)]);
                match pinned.bucket {
                    None => out.push(0),
                    Some(bucket) => {
                        out.push(1);
                        out.extend_from_slice(&bucket.to_le_bytes());
                    }
                }
                match pinned.pool.compression {
                    Compression::None => out.push(0),
                    Compression::Lz4 => out.push(1),
                    Compression::Zstd { level } => {
                        out.push(2);
                        out.extend_from_slice(&level.to_le_bytes());
                    }
                }
                let max_in_flight = u64::try_from(pinned.pool.max_in_flight).map_err(|_| {
                    CoreError::FieldTooLong {
                        field: "pinned_route.pool.max_in_flight",
                        max: u64::MAX as usize,
                        actual: pinned.pool.max_in_flight,
                    }
                })?;
                out.extend_from_slice(&max_in_flight.to_le_bytes());
                let replicas_len = u32::try_from(pinned.pool.replicas.len()).map_err(|_| {
                    CoreError::FieldTooLong {
                        field: "pinned_route.pool.replicas",
                        max: u32::MAX as usize,
                        actual: pinned.pool.replicas.len(),
                    }
                })?;
                out.extend_from_slice(&replicas_len.to_le_bytes());
                for replica in &pinned.pool.replicas {
                    let endpoint_len = u16::try_from(replica.endpoint.len()).map_err(|_| {
                        CoreError::FieldTooLong {
                            field: "pinned_route.pool.replicas.endpoint",
                            max: Self::MAX_ROUTE_STR_BYTES,
                            actual: replica.endpoint.len(),
                        }
                    })?;
                    out.extend_from_slice(&endpoint_len.to_le_bytes());
                    out.extend_from_slice(
                        &replica.endpoint.as_bytes()[..usize::from(endpoint_len)],
                    );
                    out.extend_from_slice(&replica.weight.to_le_bytes());
                }
            }
        }
        Ok(())
    }

    /// Декодирует один заголовок из начала `input`, возвращая значение и число прочитанных байт.
    pub fn decode(input: &[u8]) -> Result<(Self, usize), CoreError> {
        let mut cursor = 0usize;
        let magic = read_array::<2>(input, &mut cursor)?;
        if magic != MAGIC {
            return Err(CoreError::ChecksumMismatch);
        }
        let version = read_u8(input, &mut cursor)?;
        if !(MIN_SUPPORTED_VERSION..=VERSION).contains(&version) {
            return Err(CoreError::UnsupportedVersion(version));
        }
        let batch_id = BatchId::from_bytes(read_array::<16>(input, &mut cursor)?);
        let bundle_hash = BundleHash::from_bytes(read_array::<32>(input, &mut cursor)?);
        let schema_id = SchemaId(read_u64(input, &mut cursor)?);
        let schema_generation = Generation(read_u64(input, &mut cursor)?);
        let route_generation = Generation(read_u64(input, &mut cursor)?);
        let stream_len = usize::from(u16::from_le_bytes(read_array::<2>(input, &mut cursor)?));
        let stream_bytes = read_bytes(input, &mut cursor, stream_len)?;
        let stream = String::from_utf8(stream_bytes.to_vec())
            .map_err(|_| CoreError::InvalidUtf8 { field: "stream" })?;
        let target = match read_u8(input, &mut cursor)? {
            0 => RouteTarget::DefaultPool,
            1 => RouteTarget::Shard(u32::from_le_bytes(read_array::<4>(input, &mut cursor)?)),
            value => {
                return Err(CoreError::InvalidTag {
                    field: "target",
                    value,
                });
            }
        };
        let format = match read_u8(input, &mut cursor)? {
            0 => PayloadFormat::ArrowIpc,
            1 => PayloadFormat::Native,
            2 => PayloadFormat::RowBinary,
            3 => PayloadFormat::JsonEachRow,
            4 => PayloadFormat::RawBytes,
            value => {
                return Err(CoreError::InvalidTag {
                    field: "format",
                    value,
                });
            }
        };
        let compression = match read_u8(input, &mut cursor)? {
            0 => Compression::None,
            1 => Compression::Lz4,
            2 => Compression::Zstd {
                level: i32::from_le_bytes(read_array::<4>(input, &mut cursor)?),
            },
            value => {
                return Err(CoreError::InvalidTag {
                    field: "compression",
                    value,
                });
            }
        };
        let row_count = read_u64(input, &mut cursor)?;
        let uncompressed_bytes = read_u64(input, &mut cursor)?;
        let created_at_unix_ms = read_u64(input, &mut cursor)?;
        let pinned_route = if version >= 2 {
            decode_pinned_route(input, &mut cursor)?
        } else {
            None
        };
        Ok((
            Self {
                batch_id,
                bundle_hash,
                schema_id,
                schema_generation,
                route_generation,
                stream,
                target,
                format,
                compression,
                row_count,
                uncompressed_bytes,
                created_at_unix_ms,
                pinned_route,
            },
            cursor,
        ))
    }
}

fn decode_pinned_route(input: &[u8], cursor: &mut usize) -> Result<Option<PinnedRoute>, CoreError> {
    match read_u8(input, cursor)? {
        0 => Ok(None),
        1 => {
            let pool_id = read_string(input, cursor, "pinned_route.pool_id")?;
            let bucket = match read_u8(input, cursor)? {
                0 => None,
                1 => Some(u32::from_le_bytes(read_array::<4>(input, cursor)?)),
                value => {
                    return Err(CoreError::InvalidTag {
                        field: "pinned_route.bucket",
                        value,
                    });
                }
            };
            let compression = match read_u8(input, cursor)? {
                0 => Compression::None,
                1 => Compression::Lz4,
                2 => Compression::Zstd {
                    level: i32::from_le_bytes(read_array::<4>(input, cursor)?),
                },
                value => {
                    return Err(CoreError::InvalidTag {
                        field: "pinned_route.pool.compression",
                        value,
                    });
                }
            };
            let raw_max_in_flight = read_u64(input, cursor)?;
            let max_in_flight =
                usize::try_from(raw_max_in_flight).map_err(|_| CoreError::FieldTooLong {
                    field: "pinned_route.pool.max_in_flight",
                    max: usize::MAX,
                    actual: usize::try_from(raw_max_in_flight).unwrap_or(usize::MAX),
                })?;
            let replicas_count = u32::from_le_bytes(read_array::<4>(input, cursor)?) as usize;
            let mut replicas = Vec::with_capacity(replicas_count.min(1024));
            for _ in 0..replicas_count {
                let endpoint = read_string(input, cursor, "pinned_route.pool.replicas.endpoint")?;
                let weight = u32::from_le_bytes(read_array::<4>(input, cursor)?);
                replicas.push(crate::route::ReplicaConfig { endpoint, weight });
            }
            Ok(Some(PinnedRoute {
                pool_id,
                bucket,
                pool: crate::route::PoolConfig {
                    replicas,
                    compression,
                    max_in_flight,
                },
            }))
        }
        value => Err(CoreError::InvalidTag {
            field: "pinned_route",
            value,
        }),
    }
}

fn read_string(input: &[u8], cursor: &mut usize, field: &'static str) -> Result<String, CoreError> {
    let len = usize::from(u16::from_le_bytes(read_array::<2>(input, cursor)?));
    let bytes = read_bytes(input, cursor, len)?;
    String::from_utf8(bytes.to_vec()).map_err(|_| CoreError::InvalidUtf8 { field })
}

fn read_bytes<'a>(input: &'a [u8], cursor: &mut usize, len: usize) -> Result<&'a [u8], CoreError> {
    let end = cursor
        .checked_add(len)
        .ok_or(CoreError::UnexpectedEof { offset: *cursor })?;
    let slice = input
        .get(*cursor..end)
        .ok_or(CoreError::UnexpectedEof { offset: *cursor })?;
    *cursor = end;
    Ok(slice)
}

fn read_array<const N: usize>(input: &[u8], cursor: &mut usize) -> Result<[u8; N], CoreError> {
    let slice = read_bytes(input, cursor, N)?;
    let mut arr = [0u8; N];
    arr.copy_from_slice(slice);
    Ok(arr)
}

fn read_u8(input: &[u8], cursor: &mut usize) -> Result<u8, CoreError> {
    Ok(read_array::<1>(input, cursor)?[0])
}

fn read_u64(input: &[u8], cursor: &mut usize) -> Result<u64, CoreError> {
    Ok(u64::from_le_bytes(read_array::<8>(input, cursor)?))
}

/// Прикладной кредит на неподтверждённые батчи (по количеству и байтам).
///
/// Не зависит от выбранного транспорта (gRPC/HTTP2 или TCP Meow) и ограничивает память Edge.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct CreditGrant {
    /// Максимум батчей в полёте.
    pub max_in_flight_batches: u32,
    /// Максимум байт payload в полёте.
    pub max_in_flight_bytes: u64,
    /// Порядковый номер гранта в рамках сессии.
    pub sequence: u64,
}

impl CreditGrant {
    /// Проверяет, что кредит ненулевой по обоим измерениям.
    pub const fn is_valid(&self) -> bool {
        self.max_in_flight_batches > 0 && self.max_in_flight_bytes > 0
    }
}

/// Итоговый статус доставки батча в ClickHouse.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum AckStatus {
    /// ClickHouse подтвердил запись (`wait_end_of_query=1`).
    Delivered,
    /// Временная ошибка: допустим retry в пределах исходного pool/shard.
    Retryable,
    /// Постоянная ошибка (например, коды 16/55/60): батч переводится в DLQ, а не пропускается.
    Permanent,
    /// Отправка отменена до получения подтверждения.
    Cancelled,
}

/// Подтверждение доставки одного батча от Egress или Edge.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeliveryAck {
    /// Идентификатор подтверждаемого батча.
    pub batch_id: BatchId,
    /// Класс результата.
    pub status: AckStatus,
    /// Число записанных строк (при `Delivered`).
    pub rows_written: u64,
    /// HTTP-статус ответа ClickHouse, если известен.
    pub http_status: Option<u16>,
    /// Код исключения ClickHouse (`X-ClickHouse-Exception-Code`), если известен.
    pub clickhouse_code: Option<u32>,
    /// Санитизированное диагностическое сообщение.
    pub message: String,
}

impl DeliveryAck {
    /// Создаёт успешное подтверждение.
    pub fn delivered(batch_id: BatchId, rows_written: u64) -> Self {
        Self {
            batch_id,
            status: AckStatus::Delivered,
            rows_written,
            http_status: Some(200),
            clickhouse_code: None,
            message: String::new(),
        }
    }

    /// Признак окончательного результата (`Delivered` или `Permanent`), после которого
    /// автоматический retry не выполняется.
    pub fn is_terminal(&self) -> bool {
        matches!(self.status, AckStatus::Delivered | AckStatus::Permanent)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_meta() -> BatchMetadata {
        BatchMetadata {
            batch_id: BatchId::new(),
            bundle_hash: BundleHash::compute(b"bundle-1"),
            schema_id: SchemaId(42),
            schema_generation: Generation(3),
            route_generation: Generation(7),
            stream: "analytics.events@2".to_owned(),
            target: RouteTarget::Shard(2),
            format: PayloadFormat::ArrowIpc,
            compression: Compression::Zstd { level: 3 },
            row_count: 1000,
            uncompressed_bytes: 65536,
            created_at_unix_ms: 1_800_000_000_000,
            pinned_route: Some(PinnedRoute {
                pool_id: "shard_a".to_owned(),
                bucket: Some(3),
                pool: crate::route::PoolConfig {
                    replicas: vec![
                        crate::route::ReplicaConfig {
                            endpoint: "http://127.0.0.1:18123".to_owned(),
                            weight: 15,
                        },
                        crate::route::ReplicaConfig {
                            endpoint: "http://127.0.0.1:18124".to_owned(),
                            weight: 5,
                        },
                    ],
                    compression: Compression::Zstd { level: 3 },
                    max_in_flight: 8,
                },
            }),
        }
    }

    #[test]
    fn binary_header_roundtrip_preserves_decisions() {
        let meta = sample_meta();
        let mut buf = Vec::with_capacity(meta.encoded_len().unwrap());
        meta.encode(&mut buf).unwrap();
        assert_eq!(buf.len(), meta.encoded_len().unwrap());
        let (decoded, read) = BatchMetadata::decode(&buf).unwrap();
        assert_eq!(read, buf.len());
        assert_eq!(decoded, meta);
    }

    #[test]
    fn default_pool_encoded_len_matches_exact_wire_size() {
        let mut meta = sample_meta();
        meta.target = RouteTarget::DefaultPool;
        meta.compression = Compression::None;
        let mut buf = Vec::new();
        meta.encode(&mut buf).unwrap();
        assert_eq!(buf.len(), meta.encoded_len().unwrap());
        let (decoded, read) = BatchMetadata::decode(&buf).unwrap();
        assert_eq!(read, buf.len());
        assert_eq!(decoded.target, RouteTarget::DefaultPool);
        assert_eq!(decoded, meta);
    }

    #[test]
    fn oversize_stream_is_rejected_without_truncation_or_partial_write() {
        let mut meta = sample_meta();
        meta.stream = "a".repeat(BatchMetadata::MAX_STREAM_BYTES + 1);
        assert!(matches!(
            meta.encoded_len(),
            Err(CoreError::FieldTooLong {
                field: "stream",
                ..
            })
        ));
        let mut buf = vec![0xAA];
        assert!(matches!(
            meta.encode(&mut buf),
            Err(CoreError::FieldTooLong {
                field: "stream",
                ..
            })
        ));
        assert_eq!(buf, vec![0xAA], "при ошибке буфер не должен изменяться");
    }

    #[test]
    fn utf8_boundary_at_u16_max_is_exact_and_never_splits_codepoint() {
        let mut meta = sample_meta();
        // 3-байтный символ '€' ровно на границе 65535 байт.
        meta.stream = format!("{}€", "a".repeat(BatchMetadata::MAX_STREAM_BYTES - 3));
        meta.target = RouteTarget::DefaultPool;
        meta.compression = Compression::None;
        let expected_len = meta.encoded_len().unwrap();
        assert_eq!(
            expected_len,
            104 + BatchMetadata::MAX_STREAM_BYTES + meta.pinned_route_encoded_len()
        );
        let mut buf = Vec::new();
        meta.encode(&mut buf).unwrap();
        assert_eq!(buf.len(), expected_len);
        assert_eq!(BatchMetadata::decode(&buf).unwrap().0.stream, meta.stream);

        // Ещё один байт — уже переполнение, но целый символ целиком не должен попасть в обрезку.
        meta.stream = format!("{}€", "a".repeat(BatchMetadata::MAX_STREAM_BYTES - 2));
        assert_eq!(meta.stream.len(), BatchMetadata::MAX_STREAM_BYTES + 1);
        assert!(matches!(
            meta.encode(&mut Vec::new()),
            Err(CoreError::FieldTooLong { actual, .. }) if actual == BatchMetadata::MAX_STREAM_BYTES + 1
        ));
    }

    #[test]
    fn binary_header_rejects_truncated_and_unknown_version() {
        let mut buf = Vec::new();
        sample_meta().encode(&mut buf).unwrap();
        for cut in [0, 2, 3, 10, buf.len() - 1] {
            assert!(BatchMetadata::decode(&buf[..cut]).is_err(), "cut={cut}");
        }
        let mut bad = buf.clone();
        bad[2] = 99;
        assert!(matches!(
            BatchMetadata::decode(&bad),
            Err(CoreError::UnsupportedVersion(99))
        ));
    }

    #[test]
    fn v1_header_decodes_with_empty_pinned_route() {
        let mut meta = sample_meta();
        meta.pinned_route = None;
        let mut buf = Vec::new();
        meta.encode(&mut buf).unwrap();
        // Отбрасываем trailing-байт pinned_route v2 и помечаем заголовок как v1.
        buf.pop();
        buf[2] = 1;
        let (decoded, read) = BatchMetadata::decode(&buf).unwrap();
        assert_eq!(read, buf.len());
        assert_eq!(decoded.pinned_route, None);
        assert_eq!(decoded.stream, meta.stream);
    }

    #[test]
    fn ack_terminal_classification() {
        let id = BatchId::new();
        assert!(DeliveryAck::delivered(id, 10).is_terminal());
        let mut ack = DeliveryAck::delivered(id, 0);
        ack.status = AckStatus::Retryable;
        assert!(!ack.is_terminal());
        ack.status = AckStatus::Permanent;
        assert!(ack.is_terminal());
    }
}
