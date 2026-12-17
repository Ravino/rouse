//! Ограниченный по байтам кэш верифицированных immutable blob-файлов.
//!
//! Бандлы в `DiskBundleCache` и `BundleStore` записываются атомарно по адресу `<blobs>/<hex>`
//! и неизменяемы. Кэш читает и проверяет BLAKE3 файла один раз при первом открытии,
//! после чего отдаёт диапазоны из памяти. При каждом обращении сверяется `FileStamp`
//! (размер, mtime, а на Unix — `dev`/`ino`): при подмене или перезаписи файла на диске
//! запись инвалидируется и файл верифицируется заново.
//!
//! Бандлы, превышающие `max_bytes`, не удерживаются в памяти: кэш сохраняет открытый
//! дескриптор уже проверенного inode и читает диапазоны через `pread` (не более
//! [`MAX_OVERSIZED_OPEN_FILES`] одновременно открытых файлов).

use std::collections::HashMap;
use std::fs::File;
use std::io::Read;
#[cfg(not(unix))]
use std::io::{Seek, SeekFrom};
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::SystemTime;

use bytes::Bytes;
use rouse_core::{BundleHash, MAX_CANONICAL_BUNDLE_BYTES};

use crate::config::MAX_CHUNK_BYTES;
use crate::source::ChunkSlice;

/// Бюджет кэша верифицированных бандлов в памяти по умолчанию (32 MiB).
pub const DEFAULT_VERIFIED_CACHE_BYTES: usize = 32 << 20;
const MAX_CACHED_BLOBS: usize = 8;
const MAX_OVERSIZED_OPEN_FILES: usize = 2;

/// Снимок идентичности файла для защиты от подмены содержимого между чанками.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct FileStamp {
    len: u64,
    modified: Option<SystemTime>,
    #[cfg(unix)]
    dev: u64,
    #[cfg(unix)]
    ino: u64,
}

impl FileStamp {
    fn from_metadata(meta: &std::fs::Metadata) -> Self {
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            Self {
                len: meta.len(),
                modified: meta.modified().ok(),
                dev: meta.dev(),
                ino: meta.ino(),
            }
        }
        #[cfg(not(unix))]
        Self {
            len: meta.len(),
            modified: meta.modified().ok(),
        }
    }
}

#[derive(Debug)]
enum BlobStorage {
    Memory(Bytes),
    OpenFile(Arc<File>),
}

#[derive(Debug)]
struct CachedBlob {
    stamp: FileStamp,
    storage: BlobStorage,
    last_used: u64,
}

#[derive(Debug, Default)]
struct CacheInner {
    entries: HashMap<BundleHash, CachedBlob>,
    bytes_used: usize,
    tick: u64,
    disk_bytes_read: u64,
}

impl CacheInner {
    fn remove(&mut self, hash: &BundleHash) {
        if let Some(removed) = self.entries.remove(hash)
            && let BlobStorage::Memory(bytes) = removed.storage
        {
            self.bytes_used = self.bytes_used.saturating_sub(bytes.len());
        }
    }

    fn evict_one_lru(&mut self) -> bool {
        let Some((&victim, _)) = self.entries.iter().min_by_key(|(_, blob)| blob.last_used) else {
            return false;
        };
        self.remove(&victim);
        true
    }
}

/// Потокобезопасный кэш верифицированных blob-файлов с жёстким лимитом памяти.
///
/// Блокирующий: вызывать из `tokio::task::spawn_blocking`.
#[derive(Debug, Clone)]
pub struct VerifiedBlobCache {
    max_bytes: usize,
    inner: Arc<Mutex<CacheInner>>,
}

impl Default for VerifiedBlobCache {
    fn default() -> Self {
        Self::new(DEFAULT_VERIFIED_CACHE_BYTES)
    }
}

impl VerifiedBlobCache {
    /// Создаёт кэш с лимитом суммарного объёма удерживаемых в памяти бандлов.
    #[must_use]
    pub fn new(max_bytes: usize) -> Self {
        Self {
            max_bytes,
            inner: Arc::new(Mutex::new(CacheInner::default())),
        }
    }

    /// Суммарное число байт, прочитанных с диска (диагностика и проверка отсутствия амплификации).
    #[must_use]
    pub fn disk_bytes_read(&self) -> u64 {
        self.inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .disk_bytes_read
    }

    /// Читает диапазон immutable-бандла, верифицируя весь файл по BLAKE3 не более одного раза
    /// на неизменную версию файла.
    pub fn read_chunk(
        &self,
        blobs_dir: &Path,
        hash: BundleHash,
        offset: u64,
        length: u32,
    ) -> Result<Option<ChunkSlice>, String> {
        if hash == BundleHash::ZERO {
            return Ok(None);
        }
        if length == 0
            || length > MAX_CHUNK_BYTES
            || offset.checked_add(u64::from(length)).is_none()
        {
            return Err(format!(
                "некорректный диапазон offset={offset}, length={length}"
            ));
        }
        let path = blobs_dir.join(hash.to_hex());
        let mut file = match File::open(&path) {
            Ok(file) => file,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                // Файл удалён: сразу освобождаем открытый дескриптор oversized-бандла,
                // чтобы не удерживать удалённый inode до случайного вытеснения по LRU.
                self.inner
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .remove(&hash);
                return Ok(None);
            }
            Err(err) => return Err(format!("открытие {}: {err}", path.display())),
        };
        let stamp = FileStamp::from_metadata(
            &file
                .metadata()
                .map_err(|err| format!("metadata {}: {err}", path.display()))?,
        );
        if stamp.len == 0 || stamp.len > MAX_CANONICAL_BUNDLE_BYTES as u64 {
            return Err(format!(
                "недопустимый размер blob {}: {}",
                path.display(),
                stamp.len
            ));
        }

        {
            let mut inner = self
                .inner
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            inner.tick = inner.tick.wrapping_add(1);
            let tick = inner.tick;
            if let Some(cached) = inner.entries.get_mut(&hash) {
                if cached.stamp == stamp {
                    cached.last_used = tick;
                    return match &cached.storage {
                        BlobStorage::Memory(bytes) => {
                            Ok(ChunkSlice::from_bundle(bytes, offset, length, stamp.len))
                        }
                        BlobStorage::OpenFile(file) => {
                            let file = Arc::clone(file);
                            drop(inner);
                            return read_open_file_range(&file, &path, stamp, offset, length)
                                .map(Some);
                        }
                    };
                }
                // Файл изменился на диске: инвалидируем запись перед повторной верификацией.
                inner.remove(&hash);
            }
        }

        let mut bytes = Vec::with_capacity(
            usize::try_from(stamp.len)
                .map_err(|_| format!("размер blob {} не помещается в usize", path.display()))?,
        );
        (&mut file)
            .take(stamp.len + 1)
            .read_to_end(&mut bytes)
            .map_err(|err| format!("чтение {}: {err}", path.display()))?;
        {
            let mut inner = self
                .inner
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            inner.disk_bytes_read = inner.disk_bytes_read.saturating_add(bytes.len() as u64);
        }
        let current_stamp = FileStamp::from_metadata(
            &file
                .metadata()
                .map_err(|err| format!("повторный metadata {}: {err}", path.display()))?,
        );
        if current_stamp != stamp || bytes.len() as u64 != stamp.len {
            return Err(format!("blob {} изменился во время чтения", path.display()));
        }
        let actual = BundleHash::compute(&bytes);
        if actual != hash {
            return Err(format!(
                "BLAKE3 blob {} не совпадает с ожидаемым ({actual})",
                path.display()
            ));
        }

        let mut inner = self
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        inner.tick = inner.tick.wrapping_add(1);
        let tick = inner.tick;
        let slice = if bytes.len() <= self.max_bytes {
            let shared = Bytes::from(bytes);
            let slice = ChunkSlice::from_bundle(&shared, offset, length, stamp.len);
            while (inner.entries.len() >= MAX_CACHED_BLOBS
                || inner.bytes_used.saturating_add(shared.len()) > self.max_bytes)
                && inner.evict_one_lru()
            {}
            inner.bytes_used += shared.len();
            inner.entries.insert(
                hash,
                CachedBlob {
                    stamp,
                    storage: BlobStorage::Memory(shared),
                    last_used: tick,
                },
            );
            slice
        } else {
            let file = Arc::new(file);
            let slice = read_open_file_range(&file, &path, stamp, offset, length)?;
            let open_count = inner
                .entries
                .values()
                .filter(|b| matches!(b.storage, BlobStorage::OpenFile(_)))
                .count();
            if open_count >= MAX_OVERSIZED_OPEN_FILES {
                let oldest_open = inner
                    .entries
                    .iter()
                    .filter(|(_, b)| matches!(b.storage, BlobStorage::OpenFile(_)))
                    .min_by_key(|(_, b)| b.last_used)
                    .map(|(&h, _)| h);
                if let Some(victim) = oldest_open {
                    inner.remove(&victim);
                }
            }
            while inner.entries.len() >= MAX_CACHED_BLOBS && inner.evict_one_lru() {}
            inner.entries.insert(
                hash,
                CachedBlob {
                    stamp,
                    storage: BlobStorage::OpenFile(file),
                    last_used: tick,
                },
            );
            Some(slice)
        };
        Ok(slice)
    }
}

fn read_open_file_range(
    file: &File,
    path: &Path,
    expected: FileStamp,
    offset: u64,
    length: u32,
) -> Result<ChunkSlice, String> {
    let meta = file
        .metadata()
        .map_err(|err| format!("metadata открытого blob {}: {err}", path.display()))?;
    if FileStamp::from_metadata(&meta) != expected {
        return Err(format!(
            "верифицированный blob {} изменён на диске; запрошена повторная верификация",
            path.display()
        ));
    }
    let total = expected.len;
    let slice_len = length.min(total.saturating_sub(offset) as u32) as usize;
    if slice_len == 0 {
        return Err(format!(
            "смещение {offset} за границами blob {}",
            path.display()
        ));
    }
    let mut buf = vec![0u8; slice_len];

    #[cfg(unix)]
    {
        use std::os::unix::fs::FileExt;
        file.read_exact_at(&mut buf, offset)
            .map_err(|err| format!("pread {}: {err}", path.display()))?;
    }
    #[cfg(not(unix))]
    {
        // Переоткрываем по пути и сверяем штамп, чтобы не доверять подменённому inode.
        let mut reopened = File::open(path)
            .map_err(|err| format!("повторное открытие {}: {err}", path.display()))?;
        let meta = reopened
            .metadata()
            .map_err(|err| format!("metadata {}: {err}", path.display()))?;
        if FileStamp::from_metadata(&meta) != expected {
            return Err(format!("blob {} подменён на диске", path.display()));
        }
        reopened
            .seek(SeekFrom::Start(offset))
            .map_err(|err| format!("seek {}: {err}", path.display()))?;
        let mut limited = reopened.take(slice_len as u64);
        let mut exact = Vec::with_capacity(slice_len);
        limited
            .read_to_end(&mut exact)
            .map_err(|err| format!("чтение диапазона {}: {err}", path.display()))?;
        if exact.len() != slice_len {
            return Err(format!("короткое чтение диапазона {}", path.display()));
        }
        buf = exact;
    }

    Ok(ChunkSlice::new(Bytes::from(buf), offset, total))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn write_blob(blobs_dir: &Path, hash: BundleHash, data: &[u8]) {
        std::fs::create_dir_all(blobs_dir).unwrap();
        std::fs::write(blobs_dir.join(hash.to_hex()), data).unwrap();
    }

    #[test]
    fn range_reads_verify_once_and_detect_disk_tampering() {
        let dir = tempfile::tempdir().unwrap();
        let blobs = dir.path().join("blobs");
        let data: Vec<u8> = (0..(1 << 20)).map(|i| (i % 251) as u8).collect();
        let hash = BundleHash::compute(&data);
        write_blob(&blobs, hash, &data);

        let cache = VerifiedBlobCache::default();
        let mut assembled = Vec::new();
        for chunk in 0..16u32 {
            let slice = cache
                .read_chunk(&blobs, hash, u64::from(chunk) * 65536, 65536)
                .unwrap()
                .unwrap();
            assert!(!slice.eof || chunk == 15);
            assembled.extend_from_slice(&slice.data);
        }
        assert_eq!(assembled, data);
        assert_eq!(
            cache.disk_bytes_read(),
            data.len() as u64,
            "16 чанков должны читать бандл с диска один раз, а не 16 раз"
        );

        // Подмена байтов на диске обнаруживается по штампу и BLAKE3.
        let mut corrupted = data.clone();
        corrupted[0] ^= 0xFF;
        write_blob(&blobs, hash, &corrupted);
        let err = cache.read_chunk(&blobs, hash, 0, 65536).unwrap_err();
        assert!(err.contains("BLAKE3"), "получено: {err}");
        assert_eq!(cache.disk_bytes_read(), 2 * data.len() as u64);
    }

    #[test]
    fn oversized_blob_uses_bounded_open_file_without_disk_amplification() {
        let dir = tempfile::tempdir().unwrap();
        let blobs = dir.path().join("blobs");
        let data = vec![0x5A; 256 << 10];
        let hash = BundleHash::compute(&data);
        write_blob(&blobs, hash, &data);

        let cache = VerifiedBlobCache::new(4096);
        for chunk in 0..4u32 {
            let slice = cache
                .read_chunk(&blobs, hash, u64::from(chunk) * 65536, 65536)
                .unwrap()
                .unwrap();
            assert_eq!(slice.data.len(), 65536);
        }
        assert_eq!(cache.disk_bytes_read(), data.len() as u64);
        assert_eq!(
            cache
                .inner
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .bytes_used,
            0,
            "бандл больше бюджета не должен удерживаться в памяти"
        );
    }

    #[test]
    fn deleted_oversized_blob_drops_open_file_entry_immediately() {
        let dir = tempfile::tempdir().unwrap();
        let blobs = dir.path().join("blobs");
        let data = vec![0x33; 256 << 10];
        let hash = BundleHash::compute(&data);
        write_blob(&blobs, hash, &data);

        let cache = VerifiedBlobCache::new(4096);
        assert!(cache.read_chunk(&blobs, hash, 0, 65536).unwrap().is_some());
        assert!(
            cache
                .inner
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .entries
                .contains_key(&hash)
        );

        std::fs::remove_file(blobs.join(hash.to_hex())).unwrap();
        assert!(cache.read_chunk(&blobs, hash, 0, 65536).unwrap().is_none());
        assert!(
            !cache
                .inner
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .entries
                .contains_key(&hash),
            "после удаления файла запись OpenFile и дескриптор должны освобождаться сразу"
        );
    }
}
