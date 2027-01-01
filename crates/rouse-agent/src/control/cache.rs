//! Дисковый immutable-кэш canonical бандлов и журнал состояния агента.
//!
//! Структура каталога `state_dir`:
//! - `blobs/<hex>` — неизменяемые canonical JSON байты, адресуемые BLAKE3-хешем;
//! - `state.json` — `{ active, previous_known_good, prepared }` с атомарной записью
//!   `tmp -> sync_all -> rename -> fsync(dir)`.
//!
//! Все операции синхронные и блокирующие: актор вызывает их через `spawn_blocking`,
//! а при старте они выполняются до открытия сетевых слушателей.

use std::fs::{File, OpenOptions};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};

use bytes::Bytes;
use serde::{Deserialize, Serialize};

use rouse_core::{
    BundleHash, DesiredManifest, Generation, MAX_CANONICAL_BUNDLE_BYTES, RuntimeSnapshot,
};

use crate::config::ConfigError;
use crate::config::verify_bundle_bytes;

const MAX_STATE_JSON_BYTES: u64 = 4 << 20;

/// Ссылка на сохранённый canonical бандл в `blobs/<hex>`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CachedBundle {
    /// Поколение бандла.
    pub generation: Generation,
    /// BLAKE3-хеш canonical байтов (имя файла в `blobs/`).
    pub bundle_hash: BundleHash,
    /// Время создания из манифеста (восстанавливается в `RuntimeSnapshot`).
    pub created_at_unix_ms: u64,
}

impl CachedBundle {
    /// Создаёт запись кэша из активного снапшота.
    pub const fn from_snapshot(snapshot: &RuntimeSnapshot) -> Self {
        Self {
            generation: snapshot.generation,
            bundle_hash: snapshot.bundle_hash,
            created_at_unix_ms: snapshot.created_at_unix_ms,
        }
    }
}

/// Durable-состояние `state.json`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct CacheState {
    /// Текущий активный бандл.
    pub active: Option<CachedBundle>,
    /// Предыдущий известный рабочий бандл (known-good для восстановления при повреждении active).
    pub previous_known_good: Option<CachedBundle>,
    /// Намерение применить бандл, записанное до CAS в `SnapshotStore`.
    pub prepared: Option<DesiredManifest>,
}

/// Локальный кэш бандлов с атомарным журналом `state.json`.
#[derive(Debug, Clone)]
pub struct DiskBundleCache {
    root: PathBuf,
    blobs_dir: PathBuf,
    #[cfg(feature = "p2p")]
    p2p_cache: rouse_p2p::VerifiedBlobCache,
}

impl DiskBundleCache {
    /// Открывает (или создаёт) каталог кэша и удаляет временные `.tmp`-файлы прерванных записей.
    pub fn open(root: impl Into<PathBuf>) -> Result<Self, ConfigError> {
        let root = root.into();
        let blobs_dir = root.join("blobs");
        std::fs::create_dir_all(&blobs_dir).map_err(|source| ConfigError::Io {
            path: blobs_dir.clone(),
            source,
        })?;
        remove_if_exists(&root.join("state.json.tmp"))?;
        let entries = std::fs::read_dir(&blobs_dir).map_err(|source| ConfigError::Io {
            path: blobs_dir.clone(),
            source,
        })?;
        for entry in entries {
            let entry = entry.map_err(|source| ConfigError::Io {
                path: blobs_dir.clone(),
                source,
            })?;
            if entry
                .file_name()
                .to_str()
                .is_some_and(|name| name.starts_with(".tmp-"))
            {
                remove_if_exists(&entry.path())?;
            }
        }
        for entry in std::fs::read_dir(&root).map_err(|source| ConfigError::Io {
            path: root.clone(),
            source,
        })? {
            let entry = entry.map_err(|source| ConfigError::Io {
                path: root.clone(),
                source,
            })?;
            if entry
                .file_name()
                .to_str()
                .is_some_and(|name| name.starts_with(".tmp-state.json-"))
            {
                remove_if_exists(&entry.path())?;
            }
        }
        Ok(Self {
            root,
            blobs_dir,
            #[cfg(feature = "p2p")]
            p2p_cache: rouse_p2p::VerifiedBlobCache::default(),
        })
    }

    /// Каталог immutable blob-файлов кэша.
    #[cfg(feature = "p2p")]
    pub(crate) fn blobs_dir(&self) -> &Path {
        &self.blobs_dir
    }

    /// Кэш верифицированных blob-файлов для диапазонной раздачи по P2P.
    #[cfg(feature = "p2p")]
    pub(crate) fn p2p_cache(&self) -> &rouse_p2p::VerifiedBlobCache {
        &self.p2p_cache
    }

    /// Суммарное число байт, прочитанных с диска при P2P-раздаче (диагностика).
    #[cfg(feature = "p2p")]
    #[must_use]
    pub fn p2p_disk_bytes_read(&self) -> u64 {
        self.p2p_cache.disk_bytes_read()
    }

    /// Корневой каталог кэша.
    pub fn root(&self) -> &Path {
        &self.root
    }

    /// Читает и разбирает `state.json` (при отсутствии возвращает пустое состояние).
    pub fn load_state(&self) -> Result<CacheState, ConfigError> {
        let path = self.root.join("state.json");
        let bytes = match read_bounded(&path, MAX_STATE_JSON_BYTES) {
            Ok(bytes) => bytes,
            Err(ConfigError::Io { source, .. })
                if source.kind() == std::io::ErrorKind::NotFound =>
            {
                return Ok(CacheState::default());
            }
            Err(err) => return Err(err),
        };
        serde_json::from_slice(&bytes).map_err(|err| {
            ConfigError::Cache(format!("некорректный JSON в {}: {err}", path.display()))
        })
    }

    /// Атомарно сохраняет `state.json` с `fsync` файла и каталога.
    pub fn persist_state(&self, state: &CacheState) -> Result<(), ConfigError> {
        let bytes = serde_json::to_vec_pretty(state)
            .map_err(|err| ConfigError::Cache(format!("сериализация state.json: {err}")))?;
        atomic_write(&self.root.join("state.json"), &bytes)
    }

    /// Сохраняет immutable-бандл по хешу.
    ///
    /// Повторная запись существующего `<hex>` успешна только при побайтовом совпадении;
    /// расхождение байтов означает повреждение кэша и отклоняется.
    pub fn put(&self, hash: BundleHash, bytes: &[u8]) -> Result<(), ConfigError> {
        verify_bundle_bytes(bytes, hash, MAX_CANONICAL_BUNDLE_BYTES as u64)?;
        if bytes.is_empty() {
            return Err(ConfigError::Cache("пустой canonical bundle".to_owned()));
        }
        let target = self.blobs_dir.join(hash.to_hex());
        if target.exists() {
            return verify_existing_blob(&target, bytes);
        }
        let tmp = self
            .blobs_dir
            .join(format!(".tmp-{}-{}", hash.to_hex(), std::process::id()));
        remove_if_exists(&tmp)?;
        let result = write_synced(&tmp, bytes);
        if let Err(err) = result {
            let _ = std::fs::remove_file(&tmp);
            return Err(err);
        }
        // `hard_link` атомарно завершается ошибкой `AlreadyExists`, если бандл уже записан:
        // даже гонка двух писателей никогда не перезапишет существующий бандл другим содержимым.
        let link_result = std::fs::hard_link(&tmp, &target);
        let _ = std::fs::remove_file(&tmp);
        match link_result {
            Ok(()) => sync_dir(&self.blobs_dir),
            Err(err) if err.kind() == std::io::ErrorKind::AlreadyExists => {
                verify_existing_blob(&target, bytes)
            }
            Err(source) => Err(ConfigError::Io {
                path: target,
                source,
            }),
        }
    }

    /// Проверяет наличие и целостность бандла в кэше, возвращая `true`, если он готов.
    pub fn contains_valid(&self, hash: BundleHash) -> bool {
        let path = self.blobs_dir.join(hash.to_hex());
        read_bounded(&path, MAX_CANONICAL_BUNDLE_BYTES as u64)
            .is_ok_and(|bytes| BundleHash::compute(&bytes) == hash)
    }

    /// Читает сырые canonical-байты по хешу с проверкой BLAKE3.
    pub fn read_raw(&self, hash: BundleHash) -> Result<Bytes, ConfigError> {
        let path = self.blobs_dir.join(hash.to_hex());
        let bytes = read_bounded(&path, MAX_CANONICAL_BUNDLE_BYTES as u64)?;
        if bytes.len() > MAX_CANONICAL_BUNDLE_BYTES {
            return Err(ConfigError::BundleTooLarge {
                actual: bytes.len(),
                limit: MAX_CANONICAL_BUNDLE_BYTES as u64,
            });
        }
        verify_bundle_bytes(&bytes, hash, MAX_CANONICAL_BUNDLE_BYTES as u64)?;
        Ok(Bytes::from(bytes))
    }

    /// Читает бандл и проверяет canonical-декодирование, поколение, граф и semantic hash.
    pub fn load_bundle(&self, meta: &CachedBundle) -> Result<RuntimeSnapshot, ConfigError> {
        let path = self.blobs_dir.join(meta.bundle_hash.to_hex());
        let bytes = read_bounded(&path, MAX_CANONICAL_BUNDLE_BYTES as u64)?;
        if bytes.len() > MAX_CANONICAL_BUNDLE_BYTES {
            return Err(ConfigError::BundleTooLarge {
                actual: bytes.len(),
                limit: MAX_CANONICAL_BUNDLE_BYTES as u64,
            });
        }
        Ok(RuntimeSnapshot::decode_canonical_bundle(
            &bytes,
            meta.bundle_hash,
            meta.generation,
            meta.created_at_unix_ms,
        )?)
    }
}

fn verify_existing_blob(path: &Path, expected: &[u8]) -> Result<(), ConfigError> {
    let existing = read_bounded(path, MAX_CANONICAL_BUNDLE_BYTES as u64)?;
    if existing == expected {
        Ok(())
    } else {
        Err(ConfigError::Cache(format!(
            "кэшированный бандл {} не совпадает побайтово с новыми байтами того же хеша",
            path.display()
        )))
    }
}

pub(crate) fn atomic_write(target: &Path, bytes: &[u8]) -> Result<(), ConfigError> {
    let parent = target.parent().ok_or_else(|| {
        ConfigError::Cache(format!("нет родительского каталога у {}", target.display()))
    })?;
    let tmp = parent.join(format!(
        ".tmp-{}-{}",
        target
            .file_name()
            .and_then(|name| name.to_str())
            .unwrap_or("state"),
        std::process::id()
    ));
    remove_if_exists(&tmp)?;
    let result = write_synced(&tmp, bytes).and_then(|()| {
        std::fs::rename(&tmp, target).map_err(|source| ConfigError::Io {
            path: target.to_path_buf(),
            source,
        })
    });
    if let Err(err) = result {
        let _ = std::fs::remove_file(&tmp);
        return Err(err);
    }
    sync_dir(parent)
}

fn write_synced(path: &Path, bytes: &[u8]) -> Result<(), ConfigError> {
    let mut file = OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .open(path)
        .map_err(|source| ConfigError::Io {
            path: path.to_path_buf(),
            source,
        })?;
    file.write_all(bytes).map_err(|source| ConfigError::Io {
        path: path.to_path_buf(),
        source,
    })?;
    file.sync_all().map_err(|source| ConfigError::Io {
        path: path.to_path_buf(),
        source,
    })
}

fn sync_dir(path: &Path) -> Result<(), ConfigError> {
    File::open(path)
        .and_then(|dir| dir.sync_all())
        .map_err(|source| ConfigError::Io {
            path: path.to_path_buf(),
            source,
        })
}

fn read_bounded(path: &Path, max_bytes: u64) -> Result<Vec<u8>, ConfigError> {
    let file = File::open(path).map_err(|source| ConfigError::Io {
        path: path.to_path_buf(),
        source,
    })?;
    let mut limited = file.take(max_bytes.saturating_add(1));
    let mut buf = Vec::new();
    limited
        .read_to_end(&mut buf)
        .map_err(|source| ConfigError::Io {
            path: path.to_path_buf(),
            source,
        })?;
    Ok(buf)
}

fn remove_if_exists(path: &Path) -> Result<(), ConfigError> {
    match std::fs::remove_file(path) {
        Ok(()) => Ok(()),
        Err(source) if source.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(source) => Err(ConfigError::Io {
            path: path.to_path_buf(),
            source,
        }),
    }
}

/// Не-секретные пути старта для восстановления путей WAL и `listen_http` при битом конфиге.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BootstrapPaths {
    /// Каталог локального Outbox/WAL.
    pub outbox_dir: PathBuf,
    /// Каталог durable-состояния и кэша бандлов (`state_dir`).
    pub state_dir: PathBuf,
    /// Адрес HTTP ingest/метрик последнего рабочего старта.
    pub listen_http: std::net::SocketAddr,
}

/// Путь sidecar-файла `<config>.bootstrap.json` рядом с локальным конфигом.
pub fn bootstrap_sidecar_path(config_path: &Path) -> PathBuf {
    let mut name = config_path.as_os_str().to_os_string();
    name.push(".bootstrap.json");
    PathBuf::from(name)
}

/// Читает sidecar `<config>.bootstrap.json` (при отсутствии или повреждении возвращает `None`).
pub fn load_bootstrap_paths(config_path: &Path) -> Option<BootstrapPaths> {
    let bytes = std::fs::read(bootstrap_sidecar_path(config_path)).ok()?;
    serde_json::from_slice(&bytes).ok()
}

/// Атомарно записывает sidecar `<config>.bootstrap.json` через `atomic_write` с fsync.
pub fn save_bootstrap_paths(config_path: &Path, paths: &BootstrapPaths) -> Result<(), ConfigError> {
    let bytes = serde_json::to_vec_pretty(paths)
        .map_err(|err| ConfigError::Cache(format!("сериализация bootstrap sidecar: {err}")))?;
    atomic_write(&bootstrap_sidecar_path(config_path), &bytes)
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use rouse_core::{
        Compression, PoolConfig, ReplicaConfig, RouteSnapshot, ShardPolicy, StreamRoute,
    };

    use super::*;

    fn snapshot(generation: u64) -> RuntimeSnapshot {
        let mut pools = BTreeMap::new();
        pools.insert(
            "default".to_owned(),
            PoolConfig {
                replicas: vec![ReplicaConfig {
                    endpoint: "http://127.0.0.1:8123".to_owned(),
                    weight: 1,
                }],
                compression: Compression::None,
                max_in_flight: 4,
            },
        );
        let mut streams = BTreeMap::new();
        streams.insert(
            "db.t".to_owned(),
            StreamRoute {
                storage: rouse_core::StorageBackend::Disk,
                push_schema: None,
                default_pool: "default".to_owned(),
                policy: ShardPolicy::Explicit,
                shards: BTreeMap::new(),
                pools,
                max_outbox_bytes: None,
                max_pending_batches: None,
                schema_validation: false,
                batching: None,
                durability: None,
            },
        );
        let mut snap = RuntimeSnapshot {
            generation: Generation(generation),
            bundle_hash: BundleHash::ZERO,
            routes: RouteSnapshot {
                generation: Generation(generation),
                streams,
            },
            schemas: rouse_core::SchemaSnapshot {
                generation: Generation(generation),
                schemas: BTreeMap::new(),
            },
            transforms: Vec::new(),
            created_at_unix_ms: generation * 1000,
        };
        snap.bundle_hash = snap.compute_bundle_hash().unwrap();
        snap
    }

    #[test]
    fn put_is_idempotent_only_for_identical_bytes_and_detects_corruption() {
        let dir = tempfile::tempdir().unwrap();
        let cache = DiskBundleCache::open(dir.path()).unwrap();
        let snap = snapshot(1);
        let bytes = snap.canonical_bytes().unwrap();
        let hash = snap.bundle_hash;

        cache.put(hash, &bytes).unwrap();
        cache.put(hash, &bytes).unwrap();
        assert!(cache.contains_valid(hash));
        let loaded = cache
            .load_bundle(&CachedBundle::from_snapshot(&snap))
            .unwrap();
        assert_eq!(loaded.bundle_hash, hash);
        assert_eq!(loaded.created_at_unix_ms, 1000);

        // Повреждённый файл в `blobs/<hex>` не перезаписывается молча при повторном put.
        let blob_path = dir.path().join("blobs").join(hash.to_hex());
        std::fs::write(&blob_path, b"corrupted on disk").unwrap();
        assert!(cache.put(hash, &bytes).is_err());
        assert!(!cache.contains_valid(hash));
        assert!(
            cache
                .load_bundle(&CachedBundle::from_snapshot(&snap))
                .is_err()
        );
    }

    #[test]
    fn open_cleans_stale_tmp_files_and_state_roundtrips() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(dir.path().join("blobs")).unwrap();
        std::fs::write(dir.path().join("state.json.tmp"), b"partial").unwrap();
        std::fs::write(dir.path().join(".tmp-state.json-99999"), b"partial").unwrap();
        std::fs::write(dir.path().join("blobs/.tmp-deadbeef-1"), b"partial").unwrap();
        let state = CacheState {
            active: Some(CachedBundle::from_snapshot(&snapshot(2))),
            previous_known_good: Some(CachedBundle::from_snapshot(&snapshot(1))),
            prepared: None,
        };
        {
            let cache = DiskBundleCache::open(dir.path()).unwrap();
            cache.persist_state(&state).unwrap();
            drop(cache);
        }
        assert!(!dir.path().join("state.json.tmp").exists());
        assert!(!dir.path().join(".tmp-state.json-99999").exists());
        let cache = DiskBundleCache::open(dir.path()).unwrap();
        assert!(!dir.path().join("blobs/.tmp-deadbeef-1").exists());
        let restored = cache.load_state().unwrap();
        assert_eq!(restored.active.unwrap().generation, Generation(2));
        assert_eq!(
            restored.previous_known_good.unwrap().generation,
            Generation(1)
        );
    }
}
