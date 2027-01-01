//! Иммутабельное content-addressed хранилище canonical бандлов (`blobs/<hex>`).

use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use bytes::Bytes;
#[cfg(feature = "schemas")]
use rouse_codec::{RegistrySchemaCompiler, SchemaCompiler};
use rouse_core::{
    BundleHash, Generation, MAX_CANONICAL_BUNDLE_BYTES, RuntimeSnapshot, SnapshotError,
};
use thiserror::Error;

static TMP_COUNTER: AtomicU64 = AtomicU64::new(1);

/// Ошибки записи, чтения и валидации canonical бандлов.
#[derive(Debug, Error)]
pub enum BundleStoreError {
    /// Ошибка файловой системы.
    #[error("ошибка ввода-вывода хранилища бандлов: {0}")]
    Io(#[from] io::Error),
    /// Байты не прошли проверку каноничности или схем/трансформаций.
    #[error("некорректный canonical bundle: {0}")]
    InvalidBundle(String),
    /// Ошибка проверки целостности снапшота.
    #[error("снапшот бандла: {0}")]
    Snapshot(#[from] SnapshotError),
    /// Сырой BLAKE3 байтов не совпал с ожидаемым хешем (URL или манифестом).
    #[error(
        "BLAKE3 байтов не совпадает с ожидаемым хешем: ожидался {expected}, фактически {actual}"
    )]
    HashMismatch {
        /// Ожидаемый хеш.
        expected: BundleHash,
        /// Фактический хеш содержимого.
        actual: BundleHash,
    },
    /// Иммутабельный бандл с таким хешем уже существует, но байты отличаются.
    #[error("бандл {0} уже существует с другим содержимым")]
    Conflict(BundleHash),
    /// Бандл отсутствует в хранилище.
    #[error("бандл {0} не найден в хранилище")]
    NotFound(BundleHash),
    /// Попытка записать бандл с нулевым хешем.
    #[error("нулевой хеш запрещён для записи бандла")]
    ZeroHash,
}

/// Результат записи бандла в [`BundleStore`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PutOutcome {
    /// Бандл записан впервые.
    Created,
    /// Идентичный бандл уже существовал (побайтовое совпадение).
    AlreadyPresent,
}

/// Дополнительная валидация скомпилированных артефактов бандла (схемы и VRL).
pub trait BundleValidator: Send + Sync {
    /// Проверяет снапшот после проверки canonical JSON и целостности графа.
    fn validate(&self, snapshot: &RuntimeSnapshot) -> Result<(), BundleStoreError>;
}

/// Валидатор по умолчанию: проверяет граф/маппинг схем через `RuntimeSnapshot::validate`,
/// компилирует JSON/Avro/Protobuf-схемы (при включённой фиче `schemas`) и VRL (при фиче `vrl`).
#[derive(Debug, Default)]
pub struct SchemaAndTransformValidator;

impl BundleValidator for SchemaAndTransformValidator {
    fn validate(&self, snapshot: &RuntimeSnapshot) -> Result<(), BundleStoreError> {
        validate_schemas(snapshot)?;
        validate_transforms(snapshot)
    }
}

#[cfg(feature = "schemas")]
fn validate_schemas(snapshot: &RuntimeSnapshot) -> Result<(), BundleStoreError> {
    let compiler = RegistrySchemaCompiler;
    for definition in snapshot.schemas.schemas.values() {
        compiler.compile(definition).map_err(|err| {
            BundleStoreError::InvalidBundle(format!(
                "схема {} ({:?}): {err}",
                definition.subject, definition.id
            ))
        })?;
    }
    Ok(())
}

#[cfg(not(feature = "schemas"))]
fn validate_schemas(snapshot: &RuntimeSnapshot) -> Result<(), BundleStoreError> {
    // Структурная валидация схем и колонок уже выполнена в `snapshot.validate()`.
    // Полная компиляция JSON/Avro/Protobuf включается фичей `schemas`, чтобы минимальная
    // сборка Control не тянула apache-avro, jsonschema и prost-reflect.
    let _ = snapshot;
    Ok(())
}

#[cfg(feature = "vrl")]
fn validate_transforms(snapshot: &RuntimeSnapshot) -> Result<(), BundleStoreError> {
    for transform in &snapshot.transforms {
        rouse_codec::vrl_transform::VrlTransform::compile(&transform.name, &transform.source)
            .map_err(|err| {
                BundleStoreError::InvalidBundle(format!(
                    "VRL-трансформация {:?}: {err}",
                    transform.name
                ))
            })?;
    }
    Ok(())
}

#[cfg(not(feature = "vrl"))]
fn validate_transforms(snapshot: &RuntimeSnapshot) -> Result<(), BundleStoreError> {
    if snapshot.transforms.is_empty() {
        Ok(())
    } else {
        Err(BundleStoreError::InvalidBundle(
            "rouse-control собран без фичи `vrl`, трансформации не поддерживаются".to_owned(),
        ))
    }
}

/// Иммутабельное хранилище canonical JSON бандлов на локальной файловой системе.
///
/// Запись атомарна: временный файл в том же каталоге -> `sync_all` -> `hard_link`
/// без перезаписи -> `fsync` каталога. `hard_link` гарантирует, что даже гонка двух
/// писателей никогда не перезапишет существующий бандл другим содержимым.
#[derive(Clone)]
pub struct BundleStore {
    inner: Arc<BundleStoreInner>,
}

struct BundleStoreInner {
    root: PathBuf,
    blobs_dir: PathBuf,
    max_bytes: usize,
    validator: Arc<dyn BundleValidator>,
    #[cfg(feature = "p2p")]
    p2p_cache: rouse_p2p::VerifiedBlobCache,
}

impl std::fmt::Debug for BundleStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BundleStore")
            .field("root", &self.inner.root)
            .field("max_bytes", &self.inner.max_bytes)
            .finish_non_exhaustive()
    }
}

impl BundleStore {
    /// Открывает хранилище с лимитом [`MAX_CANONICAL_BUNDLE_BYTES`] и стандартным валидатором.
    pub fn open(root: impl Into<PathBuf>) -> Result<Self, BundleStoreError> {
        Self::with_options(
            root,
            MAX_CANONICAL_BUNDLE_BYTES,
            Arc::new(SchemaAndTransformValidator),
        )
    }

    /// Открывает хранилище с заданным лимитом размера бандла.
    pub fn with_max_bytes(
        root: impl Into<PathBuf>,
        max_bytes: usize,
    ) -> Result<Self, BundleStoreError> {
        Self::with_options(root, max_bytes, Arc::new(SchemaAndTransformValidator))
    }

    /// Открывает хранилище с пользовательским валидатором артефактов.
    pub fn with_options(
        root: impl Into<PathBuf>,
        max_bytes: usize,
        validator: Arc<dyn BundleValidator>,
    ) -> Result<Self, BundleStoreError> {
        if max_bytes == 0 || max_bytes > MAX_CANONICAL_BUNDLE_BYTES {
            return Err(BundleStoreError::InvalidBundle(format!(
                "max_bundle_bytes ({max_bytes}) должен быть в диапазоне 1..={MAX_CANONICAL_BUNDLE_BYTES}"
            )));
        }
        let root = root.into();
        let blobs_dir = root.join("blobs");
        fs::create_dir_all(&blobs_dir)?;
        sync_dir(&root)?;
        Ok(Self {
            inner: Arc::new(BundleStoreInner {
                root,
                blobs_dir,
                max_bytes,
                validator,
                #[cfg(feature = "p2p")]
                p2p_cache: rouse_p2p::VerifiedBlobCache::default(),
            }),
        })
    }

    /// Каталог blob-файлов хранилища.
    #[cfg(feature = "p2p")]
    pub(crate) fn blobs_dir(&self) -> &Path {
        &self.inner.blobs_dir
    }

    /// Кэш верифицированных blob-файлов для диапазонной раздачи по P2P.
    #[cfg(feature = "p2p")]
    pub(crate) fn p2p_cache(&self) -> &rouse_p2p::VerifiedBlobCache {
        &self.inner.p2p_cache
    }

    /// Корневой каталог хранилища.
    pub fn root(&self) -> &Path {
        &self.inner.root
    }

    /// Максимально допустимый размер одного бандла в байтах.
    pub fn max_bytes(&self) -> usize {
        self.inner.max_bytes
    }

    /// Проверяет размер, хеш, каноничность JSON и целостность бандла без записи на диск.
    pub fn validate_bytes(
        &self,
        expected_hash: BundleHash,
        bytes: &[u8],
    ) -> Result<(), BundleStoreError> {
        if expected_hash == BundleHash::ZERO {
            return Err(BundleStoreError::ZeroHash);
        }
        if bytes.len() > self.inner.max_bytes {
            return Err(BundleStoreError::Snapshot(SnapshotError::BundleTooLarge {
                actual: bytes.len(),
                max: self.inner.max_bytes,
            }));
        }
        let actual = BundleHash::compute(bytes);
        if actual != expected_hash {
            return Err(BundleStoreError::HashMismatch {
                expected: expected_hash,
                actual,
            });
        }
        let snapshot: RuntimeSnapshot = serde_json::from_slice(bytes).map_err(|err| {
            BundleStoreError::InvalidBundle(format!("разбор JSON canonical bundle: {err}"))
        })?;
        if snapshot.bundle_hash != BundleHash::ZERO || snapshot.created_at_unix_ms != 0 {
            return Err(BundleStoreError::Snapshot(
                SnapshotError::NonCanonicalBundle(
                    "поля bundle_hash и created_at_unix_ms в canonical bundle должны быть нулевыми",
                ),
            ));
        }
        let canonical = snapshot.canonical_bytes()?;
        if canonical != bytes {
            return Err(BundleStoreError::Snapshot(
                SnapshotError::NonCanonicalBundle(
                    "каноническая сериализация не совпадает с исходными байтами бандла",
                ),
            ));
        }
        snapshot.validate()?;
        self.inner.validator.validate(&snapshot)?;
        Ok(())
    }

    /// Сохраняет canonical бандл, вычисляя его BLAKE3-хеш.
    pub fn put(&self, bytes: &[u8]) -> Result<(BundleHash, PutOutcome), BundleStoreError> {
        let hash = BundleHash::compute(bytes);
        self.put_with_hash(hash, bytes)
    }

    /// Сохраняет canonical бандл и проверяет совпадение BLAKE3 с `expected_hash`.
    ///
    /// Повторный `put` успешен только при побайтовом совпадении содержимого.
    pub fn put_with_hash(
        &self,
        expected_hash: BundleHash,
        bytes: &[u8],
    ) -> Result<(BundleHash, PutOutcome), BundleStoreError> {
        self.validate_bytes(expected_hash, bytes)?;
        let hex = expected_hash.to_hex();
        let final_path = self.inner.blobs_dir.join(&hex);
        if let Some(existing) = read_if_exists(&final_path, self.inner.max_bytes)? {
            verify_existing(expected_hash, &existing, bytes)?;
            return Ok((expected_hash, PutOutcome::AlreadyPresent));
        }

        let tmp_path = self.inner.blobs_dir.join(format!(
            ".{hex}.{}.{}.tmp",
            std::process::id(),
            TMP_COUNTER.fetch_add(1, Ordering::Relaxed)
        ));
        let write_result = (|| -> Result<(), BundleStoreError> {
            let mut tmp = OpenOptions::new()
                .create_new(true)
                .write(true)
                .open(&tmp_path)?;
            tmp.write_all(bytes)?;
            tmp.sync_all()?;
            Ok(())
        })();
        if let Err(err) = write_result {
            let _ = fs::remove_file(&tmp_path);
            return Err(err);
        }

        // hard_link атомарно завершается ошибкой AlreadyExists, если бандл уже записан.
        let link_result = fs::hard_link(&tmp_path, &final_path);
        let _ = fs::remove_file(&tmp_path);
        match link_result {
            Ok(()) => {
                sync_dir(&self.inner.blobs_dir)?;
                Ok((expected_hash, PutOutcome::Created))
            }
            Err(err) if err.kind() == io::ErrorKind::AlreadyExists => {
                let existing =
                    read_if_exists(&final_path, self.inner.max_bytes)?.ok_or_else(|| {
                        BundleStoreError::InvalidBundle(format!(
                            "бандл {hex} исчез после конфликта записи"
                        ))
                    })?;
                verify_existing(expected_hash, &existing, bytes)?;
                Ok((expected_hash, PutOutcome::AlreadyPresent))
            }
            Err(err) => Err(BundleStoreError::Io(err)),
        }
    }

    /// Читает бандл по хешу, проверяя размер и BLAKE3 при чтении с диска.
    pub fn get(&self, hash: BundleHash) -> Result<Option<Bytes>, BundleStoreError> {
        if hash == BundleHash::ZERO {
            return Ok(None);
        }
        let path = self.inner.blobs_dir.join(hash.to_hex());
        let Some(data) = read_if_exists(&path, self.inner.max_bytes)? else {
            return Ok(None);
        };
        let actual = BundleHash::compute(&data);
        if actual != hash {
            return Err(BundleStoreError::HashMismatch {
                expected: hash,
                actual,
            });
        }
        Ok(Some(Bytes::from(data)))
    }

    /// Проверяет наличие бандла в хранилище.
    pub fn contains(&self, hash: BundleHash) -> Result<bool, BundleStoreError> {
        Ok(self.get(hash)?.is_some())
    }

    /// Читает и декодирует бандл в [`RuntimeSnapshot`] с восстановлением хеша и времени манифеста.
    pub fn get_snapshot(
        &self,
        hash: BundleHash,
        generation: Generation,
        created_at_unix_ms: u64,
    ) -> Result<RuntimeSnapshot, BundleStoreError> {
        let bytes = self.get(hash)?.ok_or(BundleStoreError::NotFound(hash))?;
        Ok(RuntimeSnapshot::decode_canonical_bundle(
            &bytes,
            hash,
            generation,
            created_at_unix_ms,
        )?)
    }
}

fn verify_existing(
    hash: BundleHash,
    existing: &[u8],
    candidate: &[u8],
) -> Result<(), BundleStoreError> {
    if existing == candidate {
        Ok(())
    } else {
        Err(BundleStoreError::Conflict(hash))
    }
}

fn read_if_exists(path: &Path, max_bytes: usize) -> Result<Option<Vec<u8>>, BundleStoreError> {
    let file = match File::open(path) {
        Ok(file) => file,
        Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(err) => return Err(BundleStoreError::Io(err)),
    };
    let limit = max_bytes.saturating_add(1) as u64;
    let mut data = Vec::with_capacity(max_bytes.min(64 << 10));
    file.take(limit).read_to_end(&mut data)?;
    if data.len() > max_bytes {
        return Err(BundleStoreError::Snapshot(SnapshotError::BundleTooLarge {
            actual: data.len(),
            max: max_bytes,
        }));
    }
    Ok(Some(data))
}

fn sync_dir(dir: &Path) -> Result<(), BundleStoreError> {
    File::open(dir)?.sync_all()?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use rouse_core::{PoolConfig, ReplicaConfig, RouteSnapshot, ShardPolicy, StreamRoute};
    use tempfile::tempdir;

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
                compression: rouse_core::Compression::None,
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
        snap.bundle_hash = snap.compute_bundle_hash().expect("хеш");
        snap
    }

    #[test]
    fn put_get_is_immutable_and_checks_canonical_bytes() {
        let dir = tempdir().expect("tempdir");
        let store = BundleStore::open(dir.path()).expect("store");
        let snap = snapshot(1);
        let bytes = snap.canonical_bytes().expect("canonical");

        let (hash, outcome) = store.put(&bytes).expect("первый put");
        assert_eq!(hash, snap.bundle_hash);
        assert_eq!(outcome, PutOutcome::Created);

        let (_, outcome) = store.put(&bytes).expect("повторный put");
        assert_eq!(outcome, PutOutcome::AlreadyPresent);
        assert_eq!(
            store.get(hash).expect("get").as_deref(),
            Some(bytes.as_slice())
        );

        // Неканонический (pretty) JSON отклоняется даже при совпадающем хеше URL.
        let value: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        let pretty = serde_json::to_vec_pretty(&value).unwrap();
        let pretty_hash = BundleHash::compute(&pretty);
        assert!(matches!(
            store.put_with_hash(pretty_hash, &pretty),
            Err(BundleStoreError::Snapshot(
                SnapshotError::NonCanonicalBundle(_)
            ))
        ));

        // Заполненные поля bundle_hash/created_at_unix_ms тоже отклоняются.
        let populated = serde_json::to_vec(&snap).unwrap();
        assert!(matches!(
            store.put_with_hash(BundleHash::compute(&populated), &populated),
            Err(BundleStoreError::Snapshot(
                SnapshotError::NonCanonicalBundle(_)
            ))
        ));

        // Неверный хеш в URL и превышение лимита размера.
        assert!(matches!(
            store.put_with_hash(BundleHash::compute(b"other"), &bytes),
            Err(BundleStoreError::HashMismatch { .. })
        ));
        let small = BundleStore::with_max_bytes(dir.path(), 16).expect("small store");
        assert!(matches!(
            small.put(&bytes),
            Err(BundleStoreError::Snapshot(
                SnapshotError::BundleTooLarge { .. }
            ))
        ));
    }

    #[test]
    fn corrupted_blob_is_detected_on_read() {
        let dir = tempdir().expect("tempdir");
        let store = BundleStore::open(dir.path()).expect("store");
        let bytes = snapshot(1).canonical_bytes().unwrap();
        let hash = BundleHash::compute(&bytes);
        store.put_with_hash(hash, &bytes).unwrap();

        fs::write(dir.path().join("blobs").join(hash.to_hex()), b"tampered").unwrap();
        assert!(matches!(
            store.get(hash),
            Err(BundleStoreError::HashMismatch { .. })
        ));
    }

    #[test]
    fn put_rejects_at_sign_route_key_and_accepts_plain_key() {
        let dir = tempdir().expect("tempdir");
        let store = BundleStore::open(dir.path()).expect("store");

        let mut bad = snapshot(2);
        let route = bad.routes.streams.remove("db.t").unwrap();
        bad.routes.streams.insert("db.events@1".to_owned(), route);
        bad.bundle_hash = bad.compute_bundle_hash().unwrap();
        let bad_bytes = bad.canonical_bytes().unwrap();
        let bad_hash = BundleHash::compute(&bad_bytes);
        let res = store.put_with_hash(bad_hash, &bad_bytes);
        assert!(
            matches!(res, Err(BundleStoreError::Snapshot(_))),
            "бандл с '@' в ключе маршрута обязан отклоняться: {res:?}"
        );
        assert!(
            store.get(bad_hash).unwrap().is_none(),
            "битый бандл не сохранён"
        );

        let mut good = snapshot(2);
        let route = good.routes.streams.remove("db.t").unwrap();
        good.routes.streams.insert("db.events".to_owned(), route);
        good.bundle_hash = good.compute_bundle_hash().unwrap();
        let good_bytes = good.canonical_bytes().unwrap();
        let (hash, outcome) = store
            .put(&good_bytes)
            .expect("обычный ключ без '@' принимается");
        assert_eq!(hash, good.bundle_hash);
        assert_eq!(outcome, PutOutcome::Created);
    }
}
