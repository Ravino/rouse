use std::fmt;
use std::str::FromStr;

use serde::{Deserialize, Deserializer, Serialize, Serializer};
use uuid::Uuid;

use crate::error::CoreError;

/// Стабильный 128-битный идентификатор батча.
///
/// Генерируется как UUIDv7 (сортируется по времени) либо детерминированно из ключа дедупликации
/// через BLAKE3. Используется как `insert_deduplication_token` при повторах доставки.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct BatchId([u8; 16]);

impl BatchId {
    /// Создаёт новый UUIDv7-батч.
    pub fn new() -> Self {
        Self(*Uuid::now_v7().as_bytes())
    }

    /// Создаёт идентификатор из 16 байт.
    pub const fn from_bytes(bytes: [u8; 16]) -> Self {
        Self(bytes)
    }

    /// Создаёт идентификатор из среза строго длиной 16 байт.
    pub fn from_slice(bytes: &[u8]) -> Result<Self, CoreError> {
        let arr: [u8; 16] = bytes.try_into().map_err(|_| CoreError::InvalidLength {
            field: "batch_id",
            expected: 16,
            actual: bytes.len(),
        })?;
        Ok(Self(arr))
    }

    /// Детерминированный идентификатор из клиентского ключа дедупликации.
    pub fn from_dedup_key(key: &[u8]) -> Self {
        let digest = blake3::hash(key);
        let mut bytes = [0u8; 16];
        bytes.copy_from_slice(&digest.as_bytes()[..16]);
        Self(bytes)
    }

    /// Возвращает байтовое представление.
    pub const fn as_bytes(&self) -> &[u8; 16] {
        &self.0
    }

    /// Возвращает стабильный токен дедупликации ClickHouse (32 hex-символа).
    pub fn dedup_token(&self) -> String {
        let mut out = String::with_capacity(32);
        for b in &self.0 {
            use std::fmt::Write;
            let _ = write!(out, "{b:02x}");
        }
        out
    }

    /// Возвращает UUID-представление.
    pub fn as_uuid(&self) -> Uuid {
        Uuid::from_bytes(self.0)
    }
}

impl Default for BatchId {
    fn default() -> Self {
        Self::new()
    }
}

impl fmt::Debug for BatchId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("BatchId").field(&self.as_uuid()).finish()
    }
}

impl fmt::Display for BatchId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.as_uuid().fmt(f)
    }
}

impl FromStr for BatchId {
    type Err = CoreError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let uuid = Uuid::parse_str(s).map_err(|e| CoreError::InvalidBatchId(e.to_string()))?;
        Ok(Self(*uuid.as_bytes()))
    }
}

impl Serialize for BatchId {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&self.to_string())
    }
}

impl<'de> Deserialize<'de> for BatchId {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let s = String::deserialize(deserializer)?;
        s.parse().map_err(serde::de::Error::custom)
    }
}

/// BLAKE3-хеш канонического бандла конфигурации (32 байта).
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct BundleHash([u8; 32]);

impl BundleHash {
    /// Нулевой хеш (используется до первой публикации).
    pub const ZERO: Self = Self([0u8; 32]);

    /// Вычисляет BLAKE3-хеш байтов.
    pub fn compute(bytes: &[u8]) -> Self {
        Self(*blake3::hash(bytes).as_bytes())
    }

    /// Создаёт хеш из массива 32 байт.
    pub const fn from_bytes(bytes: [u8; 32]) -> Self {
        Self(bytes)
    }

    /// Создаёт хеш из среза строго длиной 32 байта.
    pub fn from_slice(bytes: &[u8]) -> Result<Self, CoreError> {
        let arr: [u8; 32] = bytes.try_into().map_err(|_| CoreError::InvalidLength {
            field: "bundle_hash",
            expected: 32,
            actual: bytes.len(),
        })?;
        Ok(Self(arr))
    }

    /// Возвращает байтовое представление.
    pub const fn as_bytes(&self) -> &[u8; 32] {
        &self.0
    }

    /// Возвращает 64-символьное hex-представление.
    pub fn to_hex(&self) -> String {
        self.0.iter().map(|b| format!("{b:02x}")).collect()
    }

    /// Разбирает 64-символьную hex-строку.
    pub fn from_hex(s: &str) -> Result<Self, CoreError> {
        if s.len() != 64 {
            return Err(CoreError::InvalidLength {
                field: "bundle_hash_hex",
                expected: 64,
                actual: s.len(),
            });
        }
        let mut bytes = [0u8; 32];
        for (idx, chunk) in s.as_bytes().as_chunks::<2>().0.iter().enumerate() {
            let hi = hex_nibble(chunk[0]).ok_or(CoreError::InvalidHex {
                field: "bundle_hash",
            })?;
            let lo = hex_nibble(chunk[1]).ok_or(CoreError::InvalidHex {
                field: "bundle_hash",
            })?;
            bytes[idx] = (hi << 4) | lo;
        }
        Ok(Self(bytes))
    }
}

fn hex_nibble(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

impl fmt::Debug for BundleHash {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "BundleHash({})", self.to_hex())
    }
}

impl fmt::Display for BundleHash {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.to_hex())
    }
}

impl Serialize for BundleHash {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&self.to_hex())
    }
}

impl<'de> Deserialize<'de> for BundleHash {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let s = String::deserialize(deserializer)?;
        Self::from_hex(&s).map_err(serde::de::Error::custom)
    }
}

/// Идентификатор схемы (совместим с числовыми ID Schema Registry).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct SchemaId(pub u64);

impl SchemaId {
    /// Создаёт идентификатор схемы.
    pub const fn new(id: u64) -> Self {
        Self(id)
    }
}

impl fmt::Display for SchemaId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

impl From<u32> for SchemaId {
    fn from(value: u32) -> Self {
        Self(u64::from(value))
    }
}

impl From<u64> for SchemaId {
    fn from(value: u64) -> Self {
        Self(value)
    }
}

/// Монотонно растущее поколение конфигурации или схемы (fencing).
#[derive(
    Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize,
)]
#[serde(transparent)]
pub struct Generation(pub u64);

impl Generation {
    /// Начальное поколение.
    pub const INITIAL: Self = Self(1);

    /// Возвращает следующее поколение (с насыщением на `u64::MAX`).
    pub const fn next(self) -> Self {
        Self(self.0.saturating_add(1))
    }

    /// Проверяет, что поколение строго новее `other`.
    pub const fn is_newer_than(self, other: Self) -> bool {
        self.0 > other.0
    }
}

impl fmt::Display for Generation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn batch_id_roundtrip_and_deterministic_dedup() {
        let a = BatchId::from_dedup_key(b"tenant-42:event-7");
        let b = BatchId::from_dedup_key(b"tenant-42:event-7");
        assert_eq!(a, b);
        assert_ne!(a, BatchId::from_dedup_key(b"tenant-42:event-8"));

        let parsed: BatchId = a.to_string().parse().unwrap();
        assert_eq!(parsed, a);
        assert_eq!(BatchId::from_slice(a.as_bytes()).unwrap(), a);
        assert!(BatchId::from_slice(&[0u8; 15]).is_err());
    }

    #[test]
    fn batch_id_serde_is_readable_string() {
        let id = BatchId::new();
        let json = serde_json::to_string(&id).unwrap();
        assert_eq!(serde_json::from_str::<BatchId>(&json).unwrap(), id);
    }

    #[test]
    fn bundle_hash_hex_roundtrip() {
        let hash = BundleHash::compute(b"canonical bundle");
        let parsed = BundleHash::from_hex(&hash.to_hex()).unwrap();
        assert_eq!(parsed, hash);
        assert!(BundleHash::from_hex("zz").is_err());
        assert!(BundleHash::from_hex("abcd").is_err());
    }
}
