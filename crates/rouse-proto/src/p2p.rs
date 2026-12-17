//! Wire-контракты опционального P2P offload бандлов конфигурации (`/rouse/bundle/1`).
//!
//! Gossipsub переносит только компактные [`BundleAnnouncement`] (не более 128 байт в
//! сериализованном виде). Запрос и выдача чанков выполняются по протоколу request-response
//! [`BUNDLE_PROTOCOL`]. Ни одно из этих сообщений не является доверенным manifest:
//! итоговый набор байтов обязан совпасть по BLAKE3 с хешем из доверенного Control plane.

use bytes::Bytes;
use prost::Message;
use rouse_core::{BundleHash, Generation};
use thiserror::Error;

use crate::v1;

/// Имя протокола request-response для выдачи чанков canonical-бандлов.
pub const BUNDLE_PROTOCOL: &str = "/rouse/bundle/1";

/// Максимальный размер сериализованного объявления в gossipsub (включая envelope).
pub const MAX_ANNOUNCEMENT_BYTES: usize = 128;

/// Доменный разделитель для content-based message ID объявлений.
pub const ANNOUNCEMENT_ID_DOMAIN: &[u8] = b"rouse-p2p-announcement-v1";

/// Ошибки разбора и валидации P2P wire-сообщений.
#[derive(Debug, Error)]
pub enum P2pWireError {
    /// Ошибка разбора protobuf или нарушения доменного ограничения.
    #[error("некорректное P2P сообщение: {0}")]
    Decode(#[from] prost::DecodeError),
    /// Нулевой хеш бандла недопустим в P2P-протоколе.
    #[error("нулевой bundle_hash в P2P сообщении")]
    ZeroHash,
    /// Размер сериализованного сообщения превысил протокольный лимит.
    #[error("размер P2P сообщения {actual} превысил лимит {limit}")]
    TooLarge {
        /// Фактический размер в байтах.
        actual: usize,
        /// Максимально допустимый размер.
        limit: usize,
    },
    /// Размер чанка или ответа противоречит лимитам протокола.
    #[error("некорректный размер чанка: {0}")]
    InvalidChunk(String),
}

/// Объявление о доступности immutable-бандла в региональном gossipsub-топике.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BundleAnnouncement {
    /// Поколение конфигурации.
    pub generation: Generation,
    /// BLAKE3-хеш canonical-бандла.
    pub bundle_hash: BundleHash,
}

impl BundleAnnouncement {
    /// Создаёт объявление, отклоняя нулевой хеш.
    pub fn new(generation: Generation, bundle_hash: BundleHash) -> Result<Self, P2pWireError> {
        if bundle_hash == BundleHash::ZERO {
            return Err(P2pWireError::ZeroHash);
        }
        Ok(Self {
            generation,
            bundle_hash,
        })
    }

    /// Сериализует объявление в protobuf, проверяя лимит [`MAX_ANNOUNCEMENT_BYTES`].
    pub fn encode(&self) -> Result<Vec<u8>, P2pWireError> {
        let msg = v1::BundleAnnouncement {
            generation: self.generation.0,
            bundle_hash: self.bundle_hash.as_bytes().to_vec(),
        };
        let len = msg.encoded_len();
        if len > MAX_ANNOUNCEMENT_BYTES {
            return Err(P2pWireError::TooLarge {
                actual: len,
                limit: MAX_ANNOUNCEMENT_BYTES,
            });
        }
        Ok(msg.encode_to_vec())
    }

    /// Разбирает и валидирует объявление из gossipsub payload.
    pub fn decode(bytes: &[u8]) -> Result<Self, P2pWireError> {
        if bytes.len() > MAX_ANNOUNCEMENT_BYTES {
            return Err(P2pWireError::TooLarge {
                actual: bytes.len(),
                limit: MAX_ANNOUNCEMENT_BYTES,
            });
        }
        let msg = v1::BundleAnnouncement::decode(bytes)?;
        let hash = BundleHash::from_slice(&msg.bundle_hash)
            .map_err(|err| P2pWireError::InvalidChunk(err.to_string()))?;
        Self::new(Generation(msg.generation), hash)
    }

    /// Вычисляет детерминированный content-based message ID для дедупликации gossipsub.
    ///
    /// `BLAKE3(domain || protocol || topic || generation_le || bundle_hash)`.
    pub fn message_id(&self, topic: &str) -> [u8; 32] {
        let mut hasher = blake3::Hasher::new();
        hasher.update(ANNOUNCEMENT_ID_DOMAIN);
        hasher.update(BUNDLE_PROTOCOL.as_bytes());
        hasher.update(&(topic.len() as u64).to_le_bytes());
        hasher.update(topic.as_bytes());
        hasher.update(&self.generation.0.to_le_bytes());
        hasher.update(self.bundle_hash.as_bytes());
        *hasher.finalize().as_bytes()
    }
}

/// Запрос чанка canonical-бандла.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ChunkRequest {
    /// BLAKE3-хеш запрашиваемого бандла.
    pub bundle_hash: BundleHash,
    /// Смещение чанка от начала бандла в байтах.
    pub offset: u64,
    /// Максимальное число байт в чанке.
    pub length: u32,
}

impl ChunkRequest {
    /// Создаёт запрос чанка, проверяя ненулевой хеш и положительную длину.
    pub fn new(bundle_hash: BundleHash, offset: u64, length: u32) -> Result<Self, P2pWireError> {
        if bundle_hash == BundleHash::ZERO {
            return Err(P2pWireError::ZeroHash);
        }
        if length == 0 {
            return Err(P2pWireError::InvalidChunk(
                "длина чанка должна быть > 0".to_owned(),
            ));
        }
        Ok(Self {
            bundle_hash,
            offset,
            length,
        })
    }

    /// Сериализует запрос в protobuf.
    pub fn encode(&self) -> Vec<u8> {
        v1::ChunkRequest {
            bundle_hash: self.bundle_hash.as_bytes().to_vec(),
            offset: self.offset,
            length: self.length,
        }
        .encode_to_vec()
    }

    /// Разбирает запрос из protobuf.
    pub fn decode(bytes: &[u8]) -> Result<Self, P2pWireError> {
        let msg = v1::ChunkRequest::decode(bytes)?;
        let hash = BundleHash::from_slice(&msg.bundle_hash)
            .map_err(|err| P2pWireError::InvalidChunk(err.to_string()))?;
        Self::new(hash, msg.offset, msg.length)
    }
}

/// Ответ с чанком canonical-бандла и его BLAKE3-хешем.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChunkResponse {
    /// Смещение чанка от начала бандла.
    pub offset: u64,
    /// Байты чанка.
    pub data: Bytes,
    /// BLAKE3-хеш байтов `data`.
    pub chunk_blake3: BundleHash,
    /// Полный размер canonical-бандла в байтах.
    pub total_bytes: u64,
    /// Признак последнего чанка бандла.
    pub eof: bool,
}

impl ChunkResponse {
    /// Создаёт ответ, вычисляя `chunk_blake3` от переданных данных.
    pub fn new(offset: u64, data: Bytes, total_bytes: u64, eof: bool) -> Self {
        let chunk_blake3 = BundleHash::compute(&data);
        Self {
            offset,
            data,
            chunk_blake3,
            total_bytes,
            eof,
        }
    }

    /// Проверяет целостность чанка по вложенному `chunk_blake3`.
    pub fn verify_chunk(&self) -> Result<(), P2pWireError> {
        let actual = BundleHash::compute(&self.data);
        if actual != self.chunk_blake3 {
            return Err(P2pWireError::InvalidChunk(format!(
                "BLAKE3 чанка не совпал: ожидался {}, получен {actual}",
                self.chunk_blake3
            )));
        }
        Ok(())
    }

    /// Сериализует ответ в protobuf.
    pub fn encode(&self) -> Vec<u8> {
        v1::ChunkResponse {
            offset: self.offset,
            data: self.data.to_vec(),
            chunk_blake3: self.chunk_blake3.as_bytes().to_vec(),
            total_bytes: self.total_bytes,
            eof: self.eof,
        }
        .encode_to_vec()
    }

    /// Разбирает ответ из protobuf и проверяет BLAKE3 чанка.
    pub fn decode(bytes: &[u8]) -> Result<Self, P2pWireError> {
        let msg = v1::ChunkResponse::decode(bytes)?;
        let hash = BundleHash::from_slice(&msg.chunk_blake3)
            .map_err(|err| P2pWireError::InvalidChunk(err.to_string()))?;
        let response = Self {
            offset: msg.offset,
            data: Bytes::from(msg.data),
            chunk_blake3: hash,
            total_bytes: msg.total_bytes,
            eof: msg.eof,
        };
        response.verify_chunk()?;
        Ok(response)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn announcement_roundtrip_and_deterministic_id() {
        let hash = BundleHash::compute(b"bundle-v1");
        let ann = BundleAnnouncement::new(Generation(7), hash).unwrap();
        let encoded = ann.encode().unwrap();
        assert!(encoded.len() <= MAX_ANNOUNCEMENT_BYTES);
        let decoded = BundleAnnouncement::decode(&encoded).unwrap();
        assert_eq!(decoded, ann);
        assert_eq!(ann.message_id("region-a"), ann.message_id("region-a"));
        assert_ne!(ann.message_id("region-a"), ann.message_id("region-b"));
    }

    #[test]
    fn zero_hash_and_oversize_announcement_rejected() {
        assert!(BundleAnnouncement::new(Generation(1), BundleHash::ZERO).is_err());
        let mut msg = v1::BundleAnnouncement {
            generation: 1,
            bundle_hash: vec![1; 32],
        };
        let bytes = msg.encode_to_vec();
        assert!(BundleAnnouncement::decode(&bytes).is_ok());
        msg.bundle_hash = vec![1; 256];
        assert!(matches!(
            BundleAnnouncement::decode(&msg.encode_to_vec()),
            Err(P2pWireError::TooLarge { .. })
        ));
    }

    #[test]
    fn chunk_response_detects_corruption() {
        let resp = ChunkResponse::new(0, Bytes::from_static(b"hello"), 10, false);
        let encoded = resp.encode();
        let mut decoded = ChunkResponse::decode(&encoded).unwrap();
        assert_eq!(decoded, resp);
        decoded.data = Bytes::from_static(b"hellO");
        let mut bad = decoded.encode();
        // Подменяем байт данных в закодированном сообщении.
        let pos = bad.iter().position(|b| *b == b'h').unwrap();
        bad[pos] = b'H';
        assert!(matches!(
            ChunkResponse::decode(&bad),
            Err(P2pWireError::InvalidChunk(_))
        ));
    }
}
