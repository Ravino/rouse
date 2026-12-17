//! Источник байтов immutable-бандлов для раздачи через P2P.

use std::future::Future;

use bytes::Bytes;
use rouse_core::BundleHash;

/// Срез immutable-бандла, прочитанный из локального хранилища.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChunkSlice {
    /// Байты диапазона `[offset, offset + data.len())`.
    pub data: Bytes,
    /// Полный размер canonical-бандла в байтах.
    pub total_bytes: u64,
    /// `true`, если диапазон заканчивается на границе бандла.
    pub eof: bool,
}

impl ChunkSlice {
    /// Создаёт срез по байтам, смещению и полному размеру бандла.
    #[must_use]
    pub fn new(data: Bytes, offset: u64, total_bytes: u64) -> Self {
        let end = offset.saturating_add(data.len() as u64);
        Self {
            data,
            total_bytes,
            eof: end == total_bytes,
        }
    }

    /// Нарезает диапазон из уже проверенных байтов бандла без копирования.
    ///
    /// Возвращает `None`, если `offset >= total_bytes` или `total_bytes == 0`.
    pub fn from_bundle(bytes: &Bytes, offset: u64, length: u32, total_bytes: u64) -> Option<Self> {
        let start = usize::try_from(offset).ok()?;
        if start >= bytes.len() {
            return None;
        }
        let end = offset.saturating_add(u64::from(length)).min(total_bytes);
        let end_usize = usize::try_from(end).ok()?.min(bytes.len());
        Some(Self::new(
            bytes.slice(start..end_usize),
            offset,
            total_bytes,
        ))
    }
}

/// Адаптер локального хранилища бандлов (кэш агента или `BundleStore` Control).
///
/// Реализация обязана гарантировать целостность байтов по `hash`: либо проверить
/// BLAKE3 всего бандла перед нарезкой, либо использовать однократную верификацию
/// при открытии файла с ограниченным по байтам кэшем (см. [`crate::VerifiedBlobCache`]),
/// не перечитывая и не перехешируя весь бандл на каждый чанк.
pub trait BundleSource: Send + Sync + 'static {
    /// Возвращает диапазон `[offset, offset + length)` бандла по BLAKE3-хешу
    /// или `None`, если бандл неизвестен / смещение за пределами файла.
    ///
    /// Вызывающий код гарантирует `0 < length <= 4 MiB`.
    fn read_chunk(
        &self,
        hash: BundleHash,
        offset: u64,
        length: u32,
    ) -> impl Future<Output = Result<Option<ChunkSlice>, String>> + Send;
}
