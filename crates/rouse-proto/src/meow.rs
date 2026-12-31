//! Бинарный протокол `tcp-meow`: компактный length-delimited framing поверх постоянного
//! TCP (опционально TLS) соединения без WebSocket-оверхеда и лишних round trips.
//!
//! Формат кадра на проводе:
//! - `u32 LE body_len` — длина тела кадра вместе с байтом `tag` (без 4 байт префикса);
//! - `u8 tag` — тип сообщения ([`TAG_BATCH`], [`TAG_CREDITS`], ...);
//! - тело сообщения с фиксированным порядком полей в little-endian.
//!
//! Клиент при подключении отправляет 4-байтный магический префикс [`MAGIC`] (`RSM1`),
//! после чего сервер сразу выдаёт прикладной кредит [`MeowFrame::Grant`].

use bytes::{BufMut, Bytes, BytesMut};
use rouse_core::{AckStatus, BatchId, BatchMetadata, CreditGrant, DeliveryAck};
use thiserror::Error;

/// Магический префикс протокола `tcp-meow` (версия 1).
pub const MAGIC: [u8; 4] = *b"RSM1";
/// Размер заголовка длины кадра.
pub const LENGTH_PREFIX_SIZE: usize = 4;
/// Максимальный размер строки/сообщения внутри кадра.
const MAX_STR_LEN: usize = u16::MAX as usize;

/// Тег кадра: батч от агента к Edge.
pub const TAG_BATCH: u8 = 1;
/// Тег кадра: прикладной кредит от агента к Edge (резерв).
pub const TAG_CREDITS: u8 = 2;
/// Тег кадра: отмена запроса.
pub const TAG_CANCEL: u8 = 3;
/// Тег кадра: heartbeat.
pub const TAG_HEARTBEAT: u8 = 4;
/// Тег кадра: подтверждение доставки ClickHouse.
pub const TAG_ACK: u8 = 5;
/// Тег кадра: выдача прикладного кредита Edge -> Agent.
pub const TAG_GRANT: u8 = 6;
/// Тег кадра: ошибка уровня кадра или стрима.
pub const TAG_STREAM_ERROR: u8 = 7;

/// Сообщения протокола `tcp-meow`.
///
/// `Batch` хранит `BatchMetadata` и `Bytes` инлайн без лишнего heap-бокса на горячем пути;
/// кадры перемещаются через `mpsc` по значению.
#[allow(clippy::large_enum_variant)]
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MeowFrame {
    /// Батч с метаданными и (возможно сжатым) payload.
    Batch {
        /// Порядковый номер кадра в сессии.
        sequence: u64,
        /// Метаданные батча.
        metadata: BatchMetadata,
        /// Полезная нагрузка.
        payload: Bytes,
        /// Готовый SQL INSERT от агента (Edge выполняет как есть без разбора формата).
        sql_query: String,
        /// Дополнительные URL-параметры запроса к ClickHouse (`query` и прочие системные
        /// параметры добавляет Edge сам).
        query_params: Vec<(String, String)>,
    },
    /// Запрос/обновление кредита со стороны клиента (зарезервировано).
    Credits(CreditGrant),
    /// Отмена выполняющегося запроса.
    Cancel {
        /// Идентификатор батча.
        batch_id: BatchId,
        /// Порядковый номер кадра.
        sequence: u64,
        /// Идентификатор запроса ClickHouse.
        query_id: String,
    },
    /// Проверка живости соединения.
    Heartbeat {
        /// Порядковый номер кадра.
        sequence: u64,
        /// Метка времени отправителя (Unix epoch, мс).
        unix_ms: u64,
    },
    /// Подтверждение доставки батча от ClickHouse.
    Ack {
        /// Порядковый номер подтверждаемого `Batch`.
        sequence: u64,
        /// Результат доставки.
        ack: DeliveryAck,
    },
    /// Прикладной кредит на неподтверждённые батчи и байты.
    Grant(CreditGrant),
    /// Ошибка кадра или стрима.
    StreamError {
        /// Порядковый номер кадра (0 — весь стрим).
        sequence: u64,
        /// Машиночитаемый код ошибки.
        code: String,
        /// Повторяема ли ошибка.
        retryable: bool,
        /// Санитизированное сообщение.
        message: String,
    },
}

/// Ошибки кодирования/декодирования кадров `tcp-meow`.
#[derive(Debug, Error, PartialEq, Eq)]
pub enum MeowCodecError {
    /// Недостаточно байт для декодирования кадра.
    #[error("неполный кадр tcp-meow")]
    Incomplete,
    /// Длина кадра превышает допустимый максимум или меньше минимальной (1 байт тега).
    #[error("некорректная длина кадра tcp-meow: {0}")]
    InvalidLength(u32),
    /// Неизвестный тег сообщения.
    #[error("неизвестный тег кадра tcp-meow: {0}")]
    UnknownTag(u8),
    /// Некорректное значение enum статуса.
    #[error("неизвестный статус ACK: {0}")]
    InvalidStatus(u8),
    /// Некорректный кредит.
    #[error("некорректный кредит в кадре tcp-meow")]
    InvalidCredits,
    /// Некорректные метаданные батча.
    #[error("некорректные метаданные батча: {0}")]
    Metadata(String),
    /// Поле превышает `u16::MAX`.
    #[error("поле {0} длиннее 65535 байт")]
    FieldTooLong(&'static str),
    /// Некорректный UTF-8.
    #[error("некорректный UTF-8 в поле {0}")]
    Utf8(&'static str),
}

impl MeowFrame {
    /// Оценивает размер тела кадра (без 4-байтного префикса длины).
    pub fn body_len(&self) -> usize {
        match self {
            Self::Batch {
                metadata,
                payload,
                sql_query,
                query_params,
                ..
            } => {
                1 + 8
                    + 4
                    + metadata.encoded_len().unwrap_or(0)
                    + 4
                    + payload.len()
                    + 4
                    + sql_query.len()
                    + 4
                    + query_params
                        .iter()
                        .map(|(k, v)| 4 + k.len() + 4 + v.len())
                        .sum::<usize>()
            }
            Self::Credits(_) | Self::Grant(_) => 1 + 4 + 8 + 8,
            Self::Cancel { query_id, .. } => 1 + 16 + 8 + 2 + query_id.len(),
            Self::Heartbeat { .. } => 1 + 8 + 8,
            Self::Ack { ack, .. } => 1 + 16 + 8 + 1 + 8 + 2 + 4 + 2 + ack.message.len(),
            Self::StreamError { code, message, .. } => {
                1 + 8 + 1 + 2 + code.len() + 2 + message.len()
            }
        }
    }

    /// Кодирует кадр в `out`, добавляя `u32 LE` префикс длины и тело.
    pub fn encode(&self, out: &mut BytesMut) -> Result<(), MeowCodecError> {
        self.encode_with_scratch(out, &mut Vec::new())
    }

    /// Кодирует кадр с переиспользуемым scratch-буфером метаданных (без аллокаций на кадр).
    pub fn encode_with_scratch(
        &self,
        out: &mut BytesMut,
        meta_scratch: &mut Vec<u8>,
    ) -> Result<(), MeowCodecError> {
        let body_len = self.body_len();
        let len_u32 =
            u32::try_from(body_len).map_err(|_| MeowCodecError::InvalidLength(u32::MAX))?;
        match self {
            Self::Cancel { query_id, .. } if query_id.len() > MAX_STR_LEN => {
                return Err(MeowCodecError::FieldTooLong("query_id"));
            }
            Self::Ack { ack, .. } if ack.message.len() > MAX_STR_LEN => {
                return Err(MeowCodecError::FieldTooLong("message"));
            }
            Self::StreamError { code, message, .. }
                if code.len() > MAX_STR_LEN || message.len() > MAX_STR_LEN =>
            {
                return Err(MeowCodecError::FieldTooLong("code/message"));
            }
            _ => {}
        }

        out.reserve(LENGTH_PREFIX_SIZE + body_len);
        out.put_u32_le(len_u32);
        match self {
            Self::Batch {
                sequence,
                metadata,
                payload,
                sql_query,
                query_params,
            } => {
                out.put_u8(TAG_BATCH);
                out.put_u64_le(*sequence);
                meta_scratch.clear();
                metadata
                    .encode(meta_scratch)
                    .map_err(|e| MeowCodecError::Metadata(e.to_string()))?;
                out.put_u32_le(meta_scratch.len() as u32);
                out.extend_from_slice(meta_scratch);
                out.put_u32_le(payload.len() as u32);
                out.extend_from_slice(payload);
                let sql_len = u32::try_from(sql_query.len())
                    .map_err(|_| MeowCodecError::InvalidLength(u32::MAX))?;
                out.put_u32_le(sql_len);
                out.extend_from_slice(sql_query.as_bytes());
                let params_len = u32::try_from(query_params.len())
                    .map_err(|_| MeowCodecError::InvalidLength(u32::MAX))?;
                out.put_u32_le(params_len);
                for (key, value) in query_params {
                    let klen = u32::try_from(key.len())
                        .map_err(|_| MeowCodecError::InvalidLength(u32::MAX))?;
                    let vlen = u32::try_from(value.len())
                        .map_err(|_| MeowCodecError::InvalidLength(u32::MAX))?;
                    out.put_u32_le(klen);
                    out.extend_from_slice(key.as_bytes());
                    out.put_u32_le(vlen);
                    out.extend_from_slice(value.as_bytes());
                }
            }
            Self::Credits(grant) | Self::Grant(grant) => {
                let tag = if matches!(self, Self::Credits(_)) {
                    TAG_CREDITS
                } else {
                    TAG_GRANT
                };
                out.put_u8(tag);
                out.put_u32_le(grant.max_in_flight_batches);
                out.put_u64_le(grant.max_in_flight_bytes);
                out.put_u64_le(grant.sequence);
            }
            Self::Cancel {
                batch_id,
                sequence,
                query_id,
            } => {
                out.put_u8(TAG_CANCEL);
                out.extend_from_slice(batch_id.as_bytes());
                out.put_u64_le(*sequence);
                out.put_u16_le(query_id.len() as u16);
                out.extend_from_slice(query_id.as_bytes());
            }
            Self::Heartbeat { sequence, unix_ms } => {
                out.put_u8(TAG_HEARTBEAT);
                out.put_u64_le(*sequence);
                out.put_u64_le(*unix_ms);
            }
            Self::Ack { sequence, ack } => {
                out.put_u8(TAG_ACK);
                out.extend_from_slice(ack.batch_id.as_bytes());
                out.put_u64_le(*sequence);
                out.put_u8(match ack.status {
                    AckStatus::Delivered => 1,
                    AckStatus::Retryable => 2,
                    AckStatus::Permanent => 3,
                    AckStatus::Cancelled => 4,
                });
                out.put_u64_le(ack.rows_written);
                out.put_u16_le(ack.http_status.unwrap_or(0));
                out.put_u32_le(ack.clickhouse_code.unwrap_or(0));
                out.put_u16_le(ack.message.len() as u16);
                out.extend_from_slice(ack.message.as_bytes());
            }
            Self::StreamError {
                sequence,
                code,
                retryable,
                message,
            } => {
                out.put_u8(TAG_STREAM_ERROR);
                out.put_u64_le(*sequence);
                out.put_u8(u8::from(*retryable));
                out.put_u16_le(code.len() as u16);
                out.extend_from_slice(code.as_bytes());
                out.put_u16_le(message.len() as u16);
                out.extend_from_slice(message.as_bytes());
            }
        }
        Ok(())
    }

    /// Декодирует один кадр (включая 4-байтный префикс длины) из `input`.
    ///
    /// Возвращает `Ok(None)`, если в буфере ещё недостаточно байт для полного кадра.
    pub fn decode(
        input: &[u8],
        max_body_len: usize,
    ) -> Result<Option<(Self, usize)>, MeowCodecError> {
        if input.len() < LENGTH_PREFIX_SIZE {
            return Ok(None);
        }
        let body_len = u32::from_le_bytes([input[0], input[1], input[2], input[3]]) as usize;
        if body_len < 1 || body_len > max_body_len {
            return Err(MeowCodecError::InvalidLength(body_len as u32));
        }
        if input.len() < LENGTH_PREFIX_SIZE + body_len {
            return Ok(None);
        }
        let mut cursor = LENGTH_PREFIX_SIZE;
        let tag = read_u8(input, &mut cursor)?;
        let frame = match tag {
            TAG_BATCH => {
                let sequence = read_u64(input, &mut cursor)?;
                let meta_len = read_u32(input, &mut cursor)? as usize;
                let meta_bytes = read_slice(input, &mut cursor, meta_len)?;
                let (metadata, used) = BatchMetadata::decode(meta_bytes)
                    .map_err(|e| MeowCodecError::Metadata(e.to_string()))?;
                if used != meta_len {
                    return Err(MeowCodecError::Metadata("лишние байты в заголовке".into()));
                }
                let payload_len = read_u32(input, &mut cursor)? as usize;
                let payload = Bytes::copy_from_slice(read_slice(input, &mut cursor, payload_len)?);
                let sql_len = read_u32(input, &mut cursor)? as usize;
                let sql_query = read_string(input, &mut cursor, sql_len, "sql_query")?;
                let params_count = read_u32(input, &mut cursor)? as usize;
                // Каждый параметр занимает минимум 8 байт длины: проверка до аллокации цикла.
                let remaining = (LENGTH_PREFIX_SIZE + body_len).saturating_sub(cursor);
                if params_count > remaining / 8 {
                    return Err(MeowCodecError::Incomplete);
                }
                let mut query_params = Vec::with_capacity(params_count);
                for _ in 0..params_count {
                    let klen = read_u32(input, &mut cursor)? as usize;
                    let key = read_string(input, &mut cursor, klen, "query_param_key")?;
                    let vlen = read_u32(input, &mut cursor)? as usize;
                    let value = read_string(input, &mut cursor, vlen, "query_param_value")?;
                    query_params.push((key, value));
                }
                Self::Batch {
                    sequence,
                    metadata,
                    payload,
                    sql_query,
                    query_params,
                }
            }
            TAG_CREDITS | TAG_GRANT => {
                let max_in_flight_batches = read_u32(input, &mut cursor)?;
                let max_in_flight_bytes = read_u64(input, &mut cursor)?;
                let sequence = read_u64(input, &mut cursor)?;
                let grant = CreditGrant {
                    max_in_flight_batches,
                    max_in_flight_bytes,
                    sequence,
                };
                if !grant.is_valid() {
                    return Err(MeowCodecError::InvalidCredits);
                }
                if tag == TAG_CREDITS {
                    Self::Credits(grant)
                } else {
                    Self::Grant(grant)
                }
            }
            TAG_CANCEL => {
                let batch_id = BatchId::from_slice(read_slice(input, &mut cursor, 16)?)
                    .map_err(|e| MeowCodecError::Metadata(e.to_string()))?;
                let sequence = read_u64(input, &mut cursor)?;
                let qlen = usize::from(read_u16(input, &mut cursor)?);
                let query_id = read_string(input, &mut cursor, qlen, "query_id")?;
                Self::Cancel {
                    batch_id,
                    sequence,
                    query_id,
                }
            }
            TAG_HEARTBEAT => {
                let sequence = read_u64(input, &mut cursor)?;
                let unix_ms = read_u64(input, &mut cursor)?;
                Self::Heartbeat { sequence, unix_ms }
            }
            TAG_ACK => {
                let batch_id = BatchId::from_slice(read_slice(input, &mut cursor, 16)?)
                    .map_err(|e| MeowCodecError::Metadata(e.to_string()))?;
                let sequence = read_u64(input, &mut cursor)?;
                let status = match read_u8(input, &mut cursor)? {
                    1 => AckStatus::Delivered,
                    2 => AckStatus::Retryable,
                    3 => AckStatus::Permanent,
                    4 => AckStatus::Cancelled,
                    other => return Err(MeowCodecError::InvalidStatus(other)),
                };
                let rows_written = read_u64(input, &mut cursor)?;
                let http_raw = read_u16(input, &mut cursor)?;
                let code_raw = read_u32(input, &mut cursor)?;
                let msg_len = usize::from(read_u16(input, &mut cursor)?);
                let message = read_string(input, &mut cursor, msg_len, "message")?;
                Self::Ack {
                    sequence,
                    ack: DeliveryAck {
                        batch_id,
                        status,
                        rows_written,
                        http_status: (http_raw != 0).then_some(http_raw),
                        clickhouse_code: (code_raw != 0).then_some(code_raw),
                        message,
                    },
                }
            }
            TAG_STREAM_ERROR => {
                let sequence = read_u64(input, &mut cursor)?;
                let retryable = read_u8(input, &mut cursor)? != 0;
                let code_len = usize::from(read_u16(input, &mut cursor)?);
                let code = read_string(input, &mut cursor, code_len, "code")?;
                let msg_len = usize::from(read_u16(input, &mut cursor)?);
                let message = read_string(input, &mut cursor, msg_len, "message")?;
                Self::StreamError {
                    sequence,
                    code,
                    retryable,
                    message,
                }
            }
            other => return Err(MeowCodecError::UnknownTag(other)),
        };
        if cursor != LENGTH_PREFIX_SIZE + body_len {
            return Err(MeowCodecError::InvalidLength(body_len as u32));
        }
        Ok(Some((frame, cursor)))
    }
}

fn read_slice<'a>(
    input: &'a [u8],
    cursor: &mut usize,
    len: usize,
) -> Result<&'a [u8], MeowCodecError> {
    let end = cursor.checked_add(len).ok_or(MeowCodecError::Incomplete)?;
    let slice = input.get(*cursor..end).ok_or(MeowCodecError::Incomplete)?;
    *cursor = end;
    Ok(slice)
}

fn read_array<const N: usize>(input: &[u8], cursor: &mut usize) -> Result<[u8; N], MeowCodecError> {
    let slice = read_slice(input, cursor, N)?;
    let mut arr = [0u8; N];
    arr.copy_from_slice(slice);
    Ok(arr)
}

fn read_u8(input: &[u8], cursor: &mut usize) -> Result<u8, MeowCodecError> {
    Ok(read_array::<1>(input, cursor)?[0])
}

fn read_u16(input: &[u8], cursor: &mut usize) -> Result<u16, MeowCodecError> {
    Ok(u16::from_le_bytes(read_array::<2>(input, cursor)?))
}

fn read_u32(input: &[u8], cursor: &mut usize) -> Result<u32, MeowCodecError> {
    Ok(u32::from_le_bytes(read_array::<4>(input, cursor)?))
}

fn read_u64(input: &[u8], cursor: &mut usize) -> Result<u64, MeowCodecError> {
    Ok(u64::from_le_bytes(read_array::<8>(input, cursor)?))
}

fn read_string(
    input: &[u8],
    cursor: &mut usize,
    len: usize,
    field: &'static str,
) -> Result<String, MeowCodecError> {
    let bytes = read_slice(input, cursor, len)?;
    String::from_utf8(bytes.to_vec()).map_err(|_| MeowCodecError::Utf8(field))
}

#[cfg(test)]
mod tests {
    use super::*;
    use rouse_core::{BundleHash, Compression, Generation, PayloadFormat, RouteTarget, SchemaId};

    fn sample_meta() -> BatchMetadata {
        BatchMetadata {
            batch_id: BatchId::new(),
            bundle_hash: BundleHash::compute(b"bundle"),
            schema_id: SchemaId(7),
            schema_generation: Generation(2),
            route_generation: Generation(3),
            stream: "db.events".into(),
            target: RouteTarget::Shard(4),
            format: PayloadFormat::RowBinary,
            compression: Compression::Zstd { level: 3 },
            row_count: 128,
            uncompressed_bytes: 4096,
            created_at_unix_ms: 1_800_000_000_000,
            pinned_route: None,
        }
    }

    #[test]
    fn all_frame_types_roundtrip_and_partial_reads() {
        let frames = vec![
            MeowFrame::Batch {
                sequence: 42,
                metadata: sample_meta(),
                payload: Bytes::from_static(b"compressed-payload"),
                sql_query:
                    "INSERT INTO `db`.`events` (`b`,`a`) SETTINGS insert_deduplication_token = 'abc' FORMAT Values"
                        .into(),
                query_params: vec![
                    ("log_comment".into(), "rouse_trace=ab;rouse_span=cd".into()),
                    ("max_partitions_per_insert_block".into(), "500".into()),
                    ("парам".into(), "значение=с&плюс+".into()),
                ],
            },
            MeowFrame::Grant(CreditGrant {
                max_in_flight_batches: 64,
                max_in_flight_bytes: 1 << 20,
                sequence: 1,
            }),
            MeowFrame::Cancel {
                batch_id: BatchId::new(),
                sequence: 43,
                query_id: "q-123".into(),
            },
            MeowFrame::Heartbeat {
                sequence: 44,
                unix_ms: 123456,
            },
            MeowFrame::Ack {
                sequence: 42,
                ack: DeliveryAck {
                    batch_id: BatchId::new(),
                    status: AckStatus::Permanent,
                    rows_written: 0,
                    http_status: Some(404),
                    clickhouse_code: Some(60),
                    message: "unknown table".into(),
                },
            },
            MeowFrame::StreamError {
                sequence: 45,
                code: "CreditExhausted".into(),
                retryable: true,
                message: "limit".into(),
            },
        ];
        for frame in frames {
            let mut buf = BytesMut::new();
            frame.encode(&mut buf).unwrap();
            assert_eq!(buf.len(), LENGTH_PREFIX_SIZE + frame.body_len());
            // Ни один префикс не даёт ложного успешного декодирования.
            for cut in 0..buf.len() {
                assert_eq!(
                    MeowFrame::decode(&buf[..cut], 1 << 20).unwrap(),
                    None,
                    "cut={cut}"
                );
            }
            let (decoded, used) = MeowFrame::decode(&buf, 1 << 20).unwrap().unwrap();
            assert_eq!(used, buf.len());
            assert_eq!(decoded, frame);
        }
    }

    #[test]
    fn batch_sql_and_params_respect_max_body_len() {
        let frame = MeowFrame::Batch {
            sequence: 1,
            metadata: sample_meta(),
            payload: Bytes::from_static(b"1234"),
            sql_query: "INSERT INTO db.t FORMAT Values".into(),
            query_params: vec![("k".into(), "v".into())],
        };
        let mut buf = BytesMut::new();
        frame.encode(&mut buf).unwrap();
        assert!(
            MeowFrame::decode(&buf, frame.body_len()).unwrap().is_some(),
            "ровно body_len проходит"
        );
        assert_eq!(
            MeowFrame::decode(&buf, frame.body_len() - 1),
            Err(MeowCodecError::InvalidLength(frame.body_len() as u32))
        );
        // Повреждённый счётчик параметров отклоняется без большой предаллокации.
        let mut broken = buf.to_vec();
        let sql = "INSERT INTO db.t FORMAT Values";
        let tail_len = 4 + sql.len() + 4 + (4 + 1 + 4 + 1);
        let count_offset = broken.len() - tail_len + 4 + sql.len();
        broken[count_offset..count_offset + 4].copy_from_slice(&u32::MAX.to_le_bytes());
        assert_eq!(
            MeowFrame::decode(&broken, 1 << 20),
            Err(MeowCodecError::Incomplete)
        );
    }

    #[test]
    fn rejects_oversized_frame_before_allocation() {
        let mut buf = BytesMut::new();
        buf.put_u32_le(100_000_000);
        buf.put_u8(TAG_BATCH);
        assert_eq!(
            MeowFrame::decode(&buf, 4096),
            Err(MeowCodecError::InvalidLength(100_000_000))
        );
    }
}
