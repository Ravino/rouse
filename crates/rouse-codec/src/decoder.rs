use serde_json::Value;

use rouse_core::SchemaId;

use crate::error::CodecError;

/// Скомпилированный декодер: преобразует бинарный кадр в колоночный батч.
///
/// Ассоциированный тип [`Decoder::Batch`] позволяет использовать `arrow_array::RecordBatch`
/// при включённой фиче `arrow` без обязательной зависимости Arrow в минимальной сборке.
pub trait Decoder: Send + Sync {
    /// Тип результирующего колоночного батча.
    type Batch: Send;

    /// Схема, по которой скомпилирован декодер.
    fn schema_id(&self) -> SchemaId;

    /// Декодирует один входной кадр.
    fn decode(&self, payload: &[u8]) -> Result<Self::Batch, CodecError>;
}

/// Простой декодер JSONEachRow (NDJSON) в сырой вектор значений.
///
/// Служит эталоном контракта и fallback-форматом до подключения Arrow-маппинга в M9.
#[derive(Debug, Clone)]
pub struct JsonLinesDecoder {
    schema_id: SchemaId,
    max_frame_bytes: usize,
}

impl JsonLinesDecoder {
    /// Создаёт декодер с лимитом размера кадра.
    pub fn new(schema_id: SchemaId, max_frame_bytes: usize) -> Self {
        Self {
            schema_id,
            max_frame_bytes,
        }
    }
}

impl Decoder for JsonLinesDecoder {
    type Batch = Vec<Value>;

    fn schema_id(&self) -> SchemaId {
        self.schema_id
    }

    fn decode(&self, payload: &[u8]) -> Result<Self::Batch, CodecError> {
        if payload.len() > self.max_frame_bytes {
            return Err(CodecError::FrameTooLarge {
                actual: payload.len(),
                limit: self.max_frame_bytes,
            });
        }
        let text = std::str::from_utf8(payload).map_err(|e| CodecError::Decode(e.to_string()))?;
        let mut rows = Vec::new();
        for (idx, line) in text.lines().enumerate() {
            let line = line.trim();
            if line.is_empty() {
                continue;
            }
            let row: Value = serde_json::from_str(line)
                .map_err(|e| CodecError::Decode(format!("строка {}: {e}", idx + 1)))?;
            if !row.is_object() {
                return Err(CodecError::Validation(format!(
                    "строка {}: ожидался JSON-объект",
                    idx + 1
                )));
            }
            rows.push(row);
        }
        Ok(rows)
    }
}

/// Бинарный декодер-заглушка для сырых кадров (например, уже нормализованный Arrow IPC).
#[derive(Debug, Clone)]
pub struct RawBatchDecoder {
    schema_id: SchemaId,
}

impl RawBatchDecoder {
    /// Создаёт декодер сырого батча.
    pub const fn new(schema_id: SchemaId) -> Self {
        Self { schema_id }
    }
}

impl Decoder for RawBatchDecoder {
    type Batch = bytes::Bytes;

    fn schema_id(&self) -> SchemaId {
        self.schema_id
    }

    fn decode(&self, payload: &[u8]) -> Result<Self::Batch, CodecError> {
        Ok(bytes::Bytes::copy_from_slice(payload))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn json_lines_decoder_validates_objects_and_limits() {
        let decoder = JsonLinesDecoder::new(SchemaId(1), 128);
        let rows = decoder.decode(b"{\"id\":1}\n\n{\"id\":2}\n").unwrap();
        assert_eq!(rows.len(), 2);
        assert!(decoder.decode(b"[1,2]").is_err());
        assert!(matches!(
            decoder.decode(&[b' '; 256]),
            Err(CodecError::FrameTooLarge { .. })
        ));
    }
}
