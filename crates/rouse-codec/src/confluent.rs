//! Разбор Confluent wire format: заголовок `0x00 + u32 BE` и индексы сообщений Protobuf.

use thiserror::Error;

/// Магический байт Confluent wire format.
pub const CONFLUENT_MAGIC_BYTE: u8 = 0x00;

/// Длина заголовка Confluent: 1 байт magic + 4 байта big-endian schema ID.
pub const CONFLUENT_HEADER_LEN: usize = 5;

/// Максимальное число индексов вложенного сообщения Protobuf.
pub const MAX_PROTOBUF_MESSAGE_INDEXES: usize = 64;

/// Ошибка разбора Confluent framing.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
pub enum ConfluentWireError {
    /// Записи не хватило на 5-байтовый заголовок.
    #[error("усечённый Confluent-заголовок")]
    ShortHeader,

    /// Первый байт не равен `0x00` при обязательном Confluent framing.
    #[error("неверный magic-байт Confluent-заголовка (ожидался 0x00)")]
    BadMagic,

    /// Нулевой идентификатор схемы не назначается Schema Registry.
    #[error("нулевой идентификатор схемы Confluent")]
    InvalidSchemaId,

    /// Некорректный массив индексов вложенного сообщения Protobuf.
    #[error("некорректные индексы сообщения Protobuf: {0}")]
    InvalidMessageIndexes(&'static str),
}

impl ConfluentWireError {
    /// Стабильная низкокардинальная метка причины для метрик.
    pub const fn reason(self) -> &'static str {
        match self {
            Self::ShortHeader => "short_header",
            Self::BadMagic => "bad_magic",
            Self::InvalidSchemaId => "invalid_schema_id",
            Self::InvalidMessageIndexes(_) => "invalid_message_indexes",
        }
    }
}

/// Разбирает строгий Confluent-заголовок (`0x00` + unsigned `u32` big-endian, `id > 0`).
///
/// Возвращает идентификатор схемы и оставшиеся байты payload без выделения памяти.
pub fn parse_confluent_header(payload: &[u8]) -> Result<(u32, &[u8]), ConfluentWireError> {
    if payload.len() < CONFLUENT_HEADER_LEN {
        return Err(ConfluentWireError::ShortHeader);
    }
    if payload[0] != CONFLUENT_MAGIC_BYTE {
        return Err(ConfluentWireError::BadMagic);
    }
    let id = u32::from_be_bytes([payload[1], payload[2], payload[3], payload[4]]);
    if id == 0 {
        return Err(ConfluentWireError::InvalidSchemaId);
    }
    Ok((id, &payload[CONFLUENT_HEADER_LEN..]))
}

/// Разбирает индексы сообщения Protobuf, следующие за 5-байтовым Confluent-заголовком.
///
/// Согласно спецификации Confluent, массив индексов кодируется zig-zag varint длиной и
/// zig-zag varint индексами; единственный байт `0x00` — оптимизация для корневого `[0]`.
/// Возвращает путь в дереве дескрипторов и оставшиеся байты одного сообщения.
pub fn parse_protobuf_message_indexes(
    mut payload: &[u8],
) -> Result<(Vec<u32>, &[u8]), ConfluentWireError> {
    let (count, used) = read_zigzag_varint(payload)?;
    payload = &payload[used..];
    if count == 0 {
        return Ok((vec![0], payload));
    }
    let count = usize::try_from(count)
        .map_err(|_| ConfluentWireError::InvalidMessageIndexes("переполнение длины массива"))?;
    if count > MAX_PROTOBUF_MESSAGE_INDEXES {
        return Err(ConfluentWireError::InvalidMessageIndexes(
            "слишком много индексов (максимум 64)",
        ));
    }
    let mut indexes = Vec::with_capacity(count.min(16));
    for _ in 0..count {
        let (index, used) = read_zigzag_varint(payload)?;
        payload = &payload[used..];
        indexes.push(index);
    }
    Ok((indexes, payload))
}

/// Читает канонический zig-zag varint в диапазоне неотрицательного `u32`.
fn read_zigzag_varint(payload: &[u8]) -> Result<(u32, usize), ConfluentWireError> {
    if payload.is_empty() {
        return Err(ConfluentWireError::InvalidMessageIndexes(
            "неожиданный конец varint",
        ));
    }
    let mut encoded = 0u32;
    for (idx, &byte) in payload.iter().take(5).enumerate() {
        if idx == 4 && (byte & 0xF0) != 0 {
            return Err(ConfluentWireError::InvalidMessageIndexes(
                "переполнение varint u32",
            ));
        }
        encoded |= u32::from(byte & 0x7F) << (idx * 7);
        if byte & 0x80 == 0 {
            if idx > 0 && byte == 0 {
                return Err(ConfluentWireError::InvalidMessageIndexes(
                    "неканонический varint",
                ));
            }
            if encoded & 1 != 0 {
                return Err(ConfluentWireError::InvalidMessageIndexes(
                    "отрицательный индекс сообщения",
                ));
            }
            return Ok((encoded >> 1, idx + 1));
        }
    }
    Err(ConfluentWireError::InvalidMessageIndexes(
        "слишком длинный varint",
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn header_parses_big_endian_golden_vector() {
        let payload = [0x00, 0x01, 0x02, 0x03, 0x04, 0xAA, 0xBB];
        let (id, rest) = parse_confluent_header(&payload).unwrap();
        assert_eq!(id, 0x0102_0304);
        assert_eq!(rest, &[0xAA, 0xBB]);
        assert_eq!(
            parse_confluent_header(&[0, 0, 0, 0, 1]).unwrap(),
            (1, &[][..])
        );
    }

    #[test]
    fn header_rejects_short_bad_magic_and_zero_id() {
        for short in [&[][..], &[0][..], &[0, 0, 0, 0][..]] {
            assert_eq!(
                parse_confluent_header(short),
                Err(ConfluentWireError::ShortHeader)
            );
        }
        assert_eq!(
            parse_confluent_header(&[1, 0, 0, 0, 1]),
            Err(ConfluentWireError::BadMagic)
        );
        assert_eq!(
            parse_confluent_header(&[0, 0, 0, 0, 0]),
            Err(ConfluentWireError::InvalidSchemaId)
        );
        assert_eq!(ConfluentWireError::ShortHeader.reason(), "short_header");
        assert_eq!(ConfluentWireError::BadMagic.reason(), "bad_magic");
        assert_eq!(
            ConfluentWireError::InvalidSchemaId.reason(),
            "invalid_schema_id"
        );
    }

    #[test]
    fn protobuf_indexes_root_optimization_and_nested_golden_vector() {
        // Корневое сообщение `[0]` с пустым телом.
        let (indexes, body) = parse_protobuf_message_indexes(&[0x00]).unwrap();
        assert_eq!(indexes, vec![0]);
        assert!(body.is_empty());

        // Путь `[0, 1, 2]`: длина 3 -> zig-zag 6 (`0x06`), индексы 0, 1, 2 -> `00 02 04`.
        let (indexes, body) =
            parse_protobuf_message_indexes(&[0x06, 0x00, 0x02, 0x04, 0xDE, 0xAD]).unwrap();
        assert_eq!(indexes, vec![0, 1, 2]);
        assert_eq!(body, &[0xDE, 0xAD]);

        // Многобайтовый индекс 64 -> zig-zag 128 (`0x80 0x01`).
        let (indexes, _) = parse_protobuf_message_indexes(&[0x02, 0x80, 0x01]).unwrap();
        assert_eq!(indexes, vec![64]);
    }

    #[test]
    fn protobuf_indexes_reject_malformed_varints_and_limits() {
        let too_many = {
            let mut v = vec![0x82, 0x01]; // zig-zag(65)
            v.extend(std::iter::repeat_n(0x00, 65));
            v
        };
        assert!(matches!(
            parse_protobuf_message_indexes(&too_many),
            Err(ConfluentWireError::InvalidMessageIndexes(_))
        ));

        for bad in [
            &[][..],                                     // обрыв до длины
            &[0x04, 0x00][..],                           // обрыв второго индекса
            &[0x01][..],                                 // отрицательная длина (-1)
            &[0x02, 0x03][..],                           // отрицательный индекс (-2)
            &[0x80, 0x00][..],                           // неканонический ноль длины
            &[0x02, 0x80, 0x00][..],                     // неканонический ноль индекса
            &[0x82, 0x00][..],                           // неканоническая длина 1
            &[0x02, 0xFF, 0xFF, 0xFF, 0xFF, 0x10],       // переполнение u32 в 5-м байте
            &[0x02, 0x80, 0x80, 0x80, 0x80, 0x80, 0x00], // шестибайтовый varint
        ] {
            assert!(
                matches!(
                    parse_protobuf_message_indexes(bad),
                    Err(ConfluentWireError::InvalidMessageIndexes(_))
                ),
                "ожидалась ошибка для {bad:02x?}"
            );
        }
    }
}
