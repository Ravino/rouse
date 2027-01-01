use std::collections::VecDeque;
use std::sync::Arc;

use arc_swap::{ArcSwap, Guard};
use serde::{Deserialize, Serialize};

use crate::error::SnapshotError;
use crate::id::{BundleHash, Generation};
use crate::route::RouteSnapshot;
use crate::schema::SchemaSnapshot;

/// Максимальный размер canonical bundle в байтах (64 MiB, согласовано с `ControlConfig`).
pub const MAX_CANONICAL_BUNDLE_BYTES: usize = 64 << 20;

/// Декларативное описание трансформации, компилируемой при подготовке снапшота.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TransformSpec {
    /// Уникальное имя трансформации.
    pub name: String,
    /// Поток, к которому применяется трансформация.
    pub stream: String,
    /// Исходный код программы (например, VRL).
    pub source: String,
}

/// Полный неизменяемый снимок конфигурации агента.
///
/// Содержит согласованные версии маршрутов и схем, поэтому новые батчи никогда не видят
/// частично применённую конфигурацию.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RuntimeSnapshot {
    /// Монотонное поколение бандла.
    pub generation: Generation,
    /// BLAKE3-хеш канонического содержимого (с обнулённым полем `bundle_hash`).
    pub bundle_hash: BundleHash,
    /// Маршруты.
    pub routes: RouteSnapshot,
    /// Схемы.
    pub schemas: SchemaSnapshot,
    /// Трансформации.
    pub transforms: Vec<TransformSpec>,
    /// Время создания снапшота (Unix epoch, миллисекунды).
    pub created_at_unix_ms: u64,
}

impl RuntimeSnapshot {
    /// Валидирует внутреннюю согласованность маршрутов, схем и трансформаций.
    pub fn validate(&self) -> Result<(), SnapshotError> {
        if self.routes.generation != self.generation {
            return Err(SnapshotError::RouteGenerationMismatch {
                snapshot: self.generation,
                routes: self.routes.generation,
            });
        }
        self.routes.validate()?;
        self.schemas.validate()?;
        for transform in &self.transforms {
            if !self.routes.streams.contains_key(&transform.stream) {
                return Err(SnapshotError::UnknownTransformStream(
                    transform.stream.clone(),
                ));
            }
        }
        Ok(())
    }

    /// Возвращает каноническое сериализованное представление для вычисления BLAKE3-хеша.
    ///
    /// Поля `bundle_hash` и `created_at_unix_ms` обнуляются: хеш является чистой функцией
    /// смысловой конфигурации `(generation, routes, schemas, transforms)` и не зависит от
    /// миллисекунды парсинга или формата файла (TOML vs YAML).
    pub fn canonical_bytes(&self) -> Result<Vec<u8>, SnapshotError> {
        let mut view = self.clone();
        view.bundle_hash = BundleHash::ZERO;
        view.created_at_unix_ms = 0;
        serde_json::to_vec(&view).map_err(|e| SnapshotError::Canonicalize(e.to_string()))
    }

    /// Вычисляет BLAKE3-хеш канонического содержимого.
    pub fn compute_bundle_hash(&self) -> Result<BundleHash, SnapshotError> {
        Ok(BundleHash::compute(&self.canonical_bytes()?))
    }

    /// Проверяет валидацию и совпадение сохранённого хеша с каноническим содержимым.
    pub fn verify_integrity(&self) -> Result<(), SnapshotError> {
        self.validate()?;
        let actual = self.compute_bundle_hash()?;
        if actual != self.bundle_hash {
            return Err(SnapshotError::ActiveHashMismatch {
                expected: self.bundle_hash,
                actual,
            });
        }
        Ok(())
    }

    /// Декодирует и проверяет remote canonical bundle по доверенному хешу и поколению.
    ///
    /// Этапы проверки:
    /// 1. Размер байтов не превышает [`MAX_CANONICAL_BUNDLE_BYTES`].
    /// 2. Сырой BLAKE3-хеш байтов равен `expected_hash`.
    /// 3. JSON разбирается в [`RuntimeSnapshot`], его `generation` равно `expected_generation`,
    ///    а поля `bundle_hash` и `created_at_unix_ms` обнулены (каноническая форма).
    /// 4. Повторный `compute_bundle_hash()` совпадает с `expected_hash` — это исключает
    ///    нестандартное форматирование JSON или неоднозначную сериализацию.
    /// 5. Восстанавливает `bundle_hash` и `created_at_unix_ms` из манифеста и вызывает
    ///    [`Self::verify_integrity`] (граф маршрутов/пулов, схемы, трансформации, semantic hash).
    pub fn decode_canonical_bundle(
        bytes: &[u8],
        expected_hash: BundleHash,
        expected_generation: Generation,
        created_at_unix_ms: u64,
    ) -> Result<Self, SnapshotError> {
        if bytes.len() > MAX_CANONICAL_BUNDLE_BYTES {
            return Err(SnapshotError::BundleTooLarge {
                actual: bytes.len(),
                max: MAX_CANONICAL_BUNDLE_BYTES,
            });
        }
        let raw_hash = BundleHash::compute(bytes);
        if raw_hash != expected_hash {
            return Err(SnapshotError::BundleHashMismatch {
                expected: expected_hash,
                actual: raw_hash,
            });
        }
        let mut snapshot: Self = serde_json::from_slice(bytes)
            .map_err(|err| SnapshotError::BundleDecode(err.to_string()))?;
        if snapshot.generation != expected_generation {
            return Err(SnapshotError::BundleGenerationMismatch {
                expected: expected_generation,
                actual: snapshot.generation,
            });
        }
        if snapshot.bundle_hash != BundleHash::ZERO || snapshot.created_at_unix_ms != 0 {
            return Err(SnapshotError::NonCanonicalBundle(
                "поля bundle_hash и created_at_unix_ms в canonical bundle должны быть нулевыми",
            ));
        }
        let semantic_hash = snapshot.compute_bundle_hash()?;
        if semantic_hash != expected_hash {
            return Err(SnapshotError::NonCanonicalBundle(
                "каноническая сериализация не совпадает с исходными байтами бандла",
            ));
        }
        snapshot.bundle_hash = expected_hash;
        snapshot.created_at_unix_ms = created_at_unix_ms;
        snapshot.verify_integrity()?;
        Ok(snapshot)
    }

    /// Создаёт новый бандл с семантикой текущего снапшота и новым поколением (rollback).
    ///
    /// Обновляет `generation` у снапшота, маршрутов, схем и каждой `SchemaDefinition`,
    /// пересчитывает BLAKE3-хеш и проверяет [`Self::verify_integrity`].
    pub fn rebased(
        &self,
        generation: Generation,
        created_at_unix_ms: u64,
    ) -> Result<Self, SnapshotError> {
        let mut next = self.clone();
        next.generation = generation;
        next.routes.generation = generation;
        next.schemas.generation = generation;
        for schema in next.schemas.schemas.values_mut() {
            schema.generation = generation;
        }
        next.created_at_unix_ms = created_at_unix_ms;
        next.bundle_hash = next.compute_bundle_hash()?;
        next.verify_integrity()?;
        Ok(next)
    }
}

/// Атомарный держатель активного [`RuntimeSnapshot`] на `ArcSwap`.
///
/// Читатели на горячем пути получают `Arc` без блокировок. Запись сериализуется через
/// compare-and-swap с проверкой поколения и ожидаемого хеша (fencing устаревших команд).
/// Максимум удерживаемых предыдущих поколений снэпшотов для in-flight/retry батчей из WAL
/// (для записей без `BatchMetadata::pinned_route`).
const RETIRED_SNAPSHOTS_LIMIT: usize = 64;

/// Единое атомарное состояние активного и вытесненных снэпшотов.
///
/// Обновляется одним CAS: читатель никогда не увидит новый активный снэпшот без уже
/// добавленного в историю предыдущего поколения.
struct SnapshotHistory {
    active: Arc<RuntimeSnapshot>,
    retired: VecDeque<Arc<RuntimeSnapshot>>,
}

pub struct SnapshotStore {
    history: ArcSwap<SnapshotHistory>,
}

/// Защищённая ссылка на активный снэпшот без лишнего атомарного refcount.
pub struct SnapshotGuard(Guard<Arc<SnapshotHistory>>);

impl std::ops::Deref for SnapshotGuard {
    type Target = RuntimeSnapshot;

    fn deref(&self) -> &Self::Target {
        &self.0.active
    }
}

impl SnapshotStore {
    /// Создаёт хранилище с начальным снапшотом.
    pub fn new(initial: RuntimeSnapshot) -> Self {
        Self {
            history: ArcSwap::from_pointee(SnapshotHistory {
                active: Arc::new(initial),
                retired: VecDeque::new(),
            }),
        }
    }

    /// Возвращает защищённую ссылку на активный снапшот без лишнего ref-count.
    pub fn load(&self) -> SnapshotGuard {
        SnapshotGuard(self.history.load())
    }

    /// Возвращает клон `Arc` активного снапшота (например, чтобы удержать старую версию
    /// до окончательного дренажа её WAL).
    pub fn load_full(&self) -> Arc<RuntimeSnapshot> {
        Arc::clone(&self.history.load().active)
    }

    /// Возвращает снэпшот конкретного поколения и хеша бандла, если он активен или ещё удерживается
    /// в истории для незавершённых батчей WAL.
    pub fn load_pinned(
        &self,
        generation: Generation,
        bundle_hash: BundleHash,
    ) -> Option<Arc<RuntimeSnapshot>> {
        let history = self.history.load();
        if history.active.generation == generation && history.active.bundle_hash == bundle_hash {
            return Some(Arc::clone(&history.active));
        }
        history
            .retired
            .iter()
            .find(|snap| snap.generation == generation && snap.bundle_hash == bundle_hash)
            .cloned()
    }

    /// Атомарно активирует новый снапшот.
    ///
    /// - `expected_active`: если задан, обязан совпадать с хешом текущего активного снапшота.
    /// - `next.generation` обязано быть строго больше активного поколения.
    /// - Перед публикацией выполняются валидация и проверка канонического BLAKE3-хеша.
    ///
    /// Возвращает установленный `Arc<RuntimeSnapshot>`.
    pub fn activate(
        &self,
        expected_active: Option<BundleHash>,
        mut next: RuntimeSnapshot,
    ) -> Result<Arc<RuntimeSnapshot>, SnapshotError> {
        next.validate()?;
        let canonical = next.compute_bundle_hash()?;
        if next.bundle_hash != BundleHash::ZERO && next.bundle_hash != canonical {
            return Err(SnapshotError::ActiveHashMismatch {
                expected: next.bundle_hash,
                actual: canonical,
            });
        }
        next.bundle_hash = canonical;
        let next = Arc::new(next);

        loop {
            let current = self.history.load();
            if let Some(expected) = expected_active
                && current.active.bundle_hash != expected
            {
                return Err(SnapshotError::ActiveHashMismatch {
                    expected,
                    actual: current.active.bundle_hash,
                });
            }
            if !next.generation.is_newer_than(current.active.generation) {
                return Err(SnapshotError::StaleGeneration {
                    active: current.active.generation,
                    candidate: next.generation,
                });
            }
            let mut retired = current.retired.clone();
            retired.push_front(Arc::clone(&current.active));
            retired.truncate(RETIRED_SNAPSHOTS_LIMIT);
            let candidate = Arc::new(SnapshotHistory {
                active: Arc::clone(&next),
                retired,
            });
            let prev = self.history.compare_and_swap(&current, candidate);
            if Arc::ptr_eq(&prev, &current) {
                return Ok(next);
            }
        }
    }
}

impl Default for SnapshotStore {
    /// Создаёт пустое хранилище с нулевым поколением, чтобы первый снапшот
    /// с `Generation::INITIAL` мог быть активирован через [`Self::activate`].
    fn default() -> Self {
        Self::new(RuntimeSnapshot {
            generation: Generation(0),
            bundle_hash: BundleHash::ZERO,
            routes: RouteSnapshot {
                generation: Generation(0),
                streams: Default::default(),
            },
            schemas: SchemaSnapshot {
                generation: Generation::INITIAL,
                schemas: Default::default(),
            },
            transforms: Vec::new(),
            created_at_unix_ms: 0,
        })
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use super::*;
    use crate::Compression;
    use crate::route::{PoolConfig, ReplicaConfig, ShardPolicy, StreamRoute};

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
                storage: crate::StorageBackend::Disk,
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
        RuntimeSnapshot {
            generation: Generation(generation),
            bundle_hash: BundleHash::ZERO,
            routes: RouteSnapshot {
                generation: Generation(generation),
                streams,
            },
            schemas: SchemaSnapshot {
                generation: Generation::INITIAL,
                schemas: BTreeMap::new(),
            },
            transforms: Vec::new(),
            created_at_unix_ms: generation * 1000,
        }
    }

    #[test]
    fn concurrent_activation_never_exposes_new_active_without_previous_retired() {
        use std::sync::Barrier;
        use std::sync::atomic::{AtomicBool, Ordering};

        let store = Arc::new(SnapshotStore::new(snapshot(1)));
        let stop = Arc::new(AtomicBool::new(false));
        let barrier = Arc::new(Barrier::new(4));
        let mut readers = Vec::new();
        for _ in 0..3 {
            let store = Arc::clone(&store);
            let stop = Arc::clone(&stop);
            let barrier = Arc::clone(&barrier);
            readers.push(std::thread::spawn(move || {
                barrier.wait();
                while !stop.load(Ordering::Acquire) {
                    let history = store.history.load();
                    let current_gen = history.active.generation.0;
                    if current_gen > 1 {
                        let prev = history
                            .retired
                            .iter()
                            .find(|snap| snap.generation.0 == current_gen - 1);
                        assert!(
                            prev.is_some(),
                            "активен {current_gen}, но {} отсутствует в retired",
                            current_gen - 1
                        );
                    }
                }
            }));
        }
        barrier.wait();
        for generation in 2..=300 {
            store.activate(None, snapshot(generation)).unwrap();
        }
        stop.store(true, Ordering::Release);
        for reader in readers {
            reader.join().unwrap();
        }
    }

    #[test]
    fn activation_is_atomic_and_fences_stale_or_mismatched_commands() {
        let store = SnapshotStore::default();
        let first = store.activate(None, snapshot(1)).unwrap();
        assert_eq!(store.load().generation, Generation(1));
        assert_eq!(first.bundle_hash, first.compute_bundle_hash().unwrap());

        // Устаревшее поколение отклоняется даже при совпадающем хеше.
        let stale = store
            .activate(Some(first.bundle_hash), snapshot(1))
            .unwrap_err();
        assert!(stale.is_fencing());
        assert_eq!(store.load().generation, Generation(1));

        // Неверный expected_active_hash отклоняется.
        let wrong = store
            .activate(Some(BundleHash::ZERO), snapshot(2))
            .unwrap_err();
        assert!(wrong.is_fencing());

        // Валидная команда переключает снапшот одним CAS; старый Arc остаётся читаемым.
        let second = store
            .activate(Some(first.bundle_hash), snapshot(2))
            .unwrap();
        assert_eq!(store.load().generation, Generation(2));
        assert_eq!(first.generation, Generation(1));
        assert_ne!(first.bundle_hash, second.bundle_hash);

        // После reload старое поколение по-прежнему доступно для закреплённых батчей WAL.
        let pinned = store
            .load_pinned(first.generation, first.bundle_hash)
            .expect("старый снэпшот удерживается для retry");
        assert!(Arc::ptr_eq(&pinned, &first));
        assert!(
            store
                .load_pinned(Generation(99), first.bundle_hash)
                .is_none()
        );
    }

    #[test]
    fn concurrent_readers_never_observe_partial_snapshot() {
        let store = Arc::new(SnapshotStore::default());
        let mut handles = Vec::new();
        for _ in 0..4 {
            let store = Arc::clone(&store);
            handles.push(std::thread::spawn(move || {
                for _ in 0..200 {
                    let snap = store.load();
                    assert_eq!(snap.routes.generation, snap.generation);
                }
            }));
        }
        for generation in 1..=50 {
            store.activate(None, snapshot(generation)).unwrap();
        }
        for handle in handles {
            handle.join().unwrap();
        }
        assert_eq!(store.load().generation, Generation(50));
    }

    #[test]
    fn activation_rejects_mismatched_route_generation_before_cas() {
        let store = SnapshotStore::default();
        store.activate(None, snapshot(1)).unwrap();
        let mut mismatched = snapshot(2);
        mismatched.routes.generation = Generation(1);
        assert!(matches!(
            store.activate(None, mismatched),
            Err(SnapshotError::RouteGenerationMismatch {
                snapshot: Generation(2),
                routes: Generation(1),
            })
        ));
        assert_eq!(store.load().generation, Generation(1));
    }

    #[test]
    fn activation_rejects_schema_map_key_mismatch_before_cas() {
        let store = SnapshotStore::default();
        store.activate(None, snapshot(1)).unwrap();
        let mut mismatched = snapshot(2);
        mismatched.schemas.schemas.insert(
            crate::SchemaId(10),
            crate::SchemaDefinition {
                id: crate::SchemaId(11),
                generation: Generation::INITIAL,
                format: crate::SchemaFormat::JsonSchema,
                subject: "events".to_owned(),
                version: 1,
                definition: "{}".to_owned(),
                columns: vec![crate::ColumnMapping {
                    source_path: "id".to_owned(),
                    ch_column: "id".to_owned(),
                    ch_type: "UInt64".to_owned(),
                    nullable: false,
                }],
            },
        );
        assert!(matches!(
            store.activate(None, mismatched),
            Err(SnapshotError::SchemaIdMismatch {
                key: crate::SchemaId(10),
                definition: crate::SchemaId(11),
            })
        ));
        assert_eq!(store.load().generation, Generation(1));
    }

    fn rich_snapshot(generation: u64) -> RuntimeSnapshot {
        let mut snap = snapshot(generation);
        snap.schemas.generation = Generation(generation);
        snap.schemas.schemas.insert(
            crate::SchemaId(7),
            crate::SchemaDefinition {
                id: crate::SchemaId(7),
                generation: Generation(generation),
                format: crate::SchemaFormat::JsonSchema,
                subject: "events".to_owned(),
                version: 1,
                definition: r#"{"type":"object"}"#.to_owned(),
                columns: vec![crate::ColumnMapping {
                    source_path: "id".to_owned(),
                    ch_column: "id".to_owned(),
                    ch_type: "UInt64".to_owned(),
                    nullable: false,
                }],
            },
        );
        snap.transforms.push(TransformSpec {
            name: "normalize".to_owned(),
            stream: "db.t".to_owned(),
            source: ". = .".to_owned(),
        });
        snap.bundle_hash = snap.compute_bundle_hash().unwrap();
        snap.verify_integrity().unwrap();
        snap
    }

    #[test]
    fn canonical_bundle_roundtrip_restores_hash_and_manifest_timestamp() {
        let original = rich_snapshot(3);
        let bytes = original.canonical_bytes().unwrap();
        let expected_hash = BundleHash::compute(&bytes);
        assert_eq!(expected_hash, original.bundle_hash);

        let decoded = RuntimeSnapshot::decode_canonical_bundle(
            &bytes,
            expected_hash,
            Generation(3),
            1_800_000_123_456,
        )
        .unwrap();
        assert_eq!(decoded.bundle_hash, expected_hash);
        assert_eq!(decoded.created_at_unix_ms, 1_800_000_123_456);
        assert_eq!(decoded.canonical_bytes().unwrap(), bytes);
        decoded.verify_integrity().unwrap();

        // Нулевое поколение начального пустого снапшота также согласованно декодируется.
        let empty = snapshot(0);
        let empty_bytes = empty.canonical_bytes().unwrap();
        let empty_hash = BundleHash::compute(&empty_bytes);
        let decoded_empty =
            RuntimeSnapshot::decode_canonical_bundle(&empty_bytes, empty_hash, Generation(0), 0)
                .unwrap();
        assert_eq!(decoded_empty.generation, Generation(0));
    }

    #[test]
    fn canonical_bundle_rejects_hash_generation_size_and_graph_mismatch() {
        let snap = rich_snapshot(2);
        let bytes = snap.canonical_bytes().unwrap();
        let hash = BundleHash::compute(&bytes);

        let mut tampered = bytes.clone();
        tampered[0] = b' ';
        assert!(matches!(
            RuntimeSnapshot::decode_canonical_bundle(&tampered, hash, Generation(2), 10),
            Err(SnapshotError::BundleHashMismatch { .. })
        ));
        assert!(matches!(
            RuntimeSnapshot::decode_canonical_bundle(&bytes, BundleHash::ZERO, Generation(2), 10),
            Err(SnapshotError::BundleHashMismatch { .. })
        ));
        assert!(matches!(
            RuntimeSnapshot::decode_canonical_bundle(&bytes, hash, Generation(3), 10),
            Err(SnapshotError::BundleGenerationMismatch {
                expected: Generation(3),
                actual: Generation(2),
            })
        ));
        assert!(matches!(
            RuntimeSnapshot::decode_canonical_bundle(
                b"{not json",
                BundleHash::compute(b"{not json"),
                Generation(2),
                10
            ),
            Err(SnapshotError::BundleDecode(_))
        ));
        assert!(matches!(
            RuntimeSnapshot::decode_canonical_bundle(
                &vec![b' '; MAX_CANONICAL_BUNDLE_BYTES + 1],
                hash,
                Generation(2),
                10,
            ),
            Err(SnapshotError::BundleTooLarge {
                actual,
                max: MAX_CANONICAL_BUNDLE_BYTES,
            }) if actual == MAX_CANONICAL_BUNDLE_BYTES + 1
        ));

        // Невалидный граф пулов внутри корректно подписанного canonical bundle.
        let mut bad_route = rich_snapshot(2);
        bad_route
            .routes
            .streams
            .get_mut("db.t")
            .unwrap()
            .default_pool = "missing".to_owned();
        bad_route.bundle_hash = bad_route.compute_bundle_hash().unwrap();
        let bad_bytes = bad_route.canonical_bytes().unwrap();
        assert!(matches!(
            RuntimeSnapshot::decode_canonical_bundle(
                &bad_bytes,
                bad_route.bundle_hash,
                Generation(2),
                10,
            ),
            Err(SnapshotError::Route(crate::RouteError::UnknownPool { .. }))
        ));
    }

    #[test]
    fn canonical_bundle_rejects_non_canonical_json_even_with_matching_raw_hash() {
        let snap = rich_snapshot(2);
        let canonical = snap.canonical_bytes().unwrap();

        // Красиво отформатированный JSON семантически эквивалентен, но не является canonical_bytes.
        let value: serde_json::Value = serde_json::from_slice(&canonical).unwrap();
        let pretty = serde_json::to_vec_pretty(&value).unwrap();
        assert!(matches!(
            RuntimeSnapshot::decode_canonical_bundle(
                &pretty,
                BundleHash::compute(&pretty),
                Generation(2),
                10,
            ),
            Err(SnapshotError::NonCanonicalBundle(_))
        ));

        // Ненулевые bundle_hash / created_at_unix_ms внутри JSON запрещены.
        let mut populated = snap.clone();
        let populated_bytes = serde_json::to_vec(&populated).unwrap();
        assert!(matches!(
            RuntimeSnapshot::decode_canonical_bundle(
                &populated_bytes,
                BundleHash::compute(&populated_bytes),
                Generation(2),
                10,
            ),
            Err(SnapshotError::NonCanonicalBundle(_))
        ));
        populated.bundle_hash = BundleHash::ZERO;
        populated.created_at_unix_ms = 42;
        let ts_bytes = serde_json::to_vec(&populated).unwrap();
        assert!(matches!(
            RuntimeSnapshot::decode_canonical_bundle(
                &ts_bytes,
                BundleHash::compute(&ts_bytes),
                Generation(2),
                10,
            ),
            Err(SnapshotError::NonCanonicalBundle(_))
        ));
    }

    #[test]
    fn rebased_rollback_updates_all_generations_and_activates_as_new_bundle() {
        let v1 = rich_snapshot(1);
        let store = SnapshotStore::new(v1.clone());
        let v2 = rich_snapshot(2);
        store.activate(Some(v1.bundle_hash), v2).unwrap();

        // Откат на семантику v1 оформляется новым поколением 3 и новым хешем.
        let rolled_back = v1.rebased(Generation(3), 1_800_000_999_000).unwrap();
        assert_eq!(rolled_back.generation, Generation(3));
        assert_eq!(rolled_back.routes.generation, Generation(3));
        assert_eq!(rolled_back.schemas.generation, Generation(3));
        for schema in rolled_back.schemas.schemas.values() {
            assert_eq!(schema.generation, Generation(3));
        }
        assert_eq!(rolled_back.created_at_unix_ms, 1_800_000_999_000);
        assert_ne!(rolled_back.bundle_hash, v1.bundle_hash);
        assert_ne!(rolled_back.bundle_hash, store.load().bundle_hash);
        rolled_back.verify_integrity().unwrap();

        let hash = rolled_back.bundle_hash;
        let bytes = rolled_back.canonical_bytes().unwrap();
        let decoded = RuntimeSnapshot::decode_canonical_bundle(
            &bytes,
            hash,
            Generation(3),
            1_800_000_999_000,
        )
        .unwrap();
        assert_eq!(decoded, rolled_back);

        let active_hash = store.load().bundle_hash;
        store.activate(Some(active_hash), rolled_back).unwrap();
        assert_eq!(store.load().generation, Generation(3));
        let pinned = store.load_pinned(Generation(1), v1.bundle_hash).unwrap();
        assert_eq!(pinned.as_ref(), &v1);
    }

    #[test]
    fn canonical_golden_bytes_and_hash_unchanged_for_route_streams() {
        let mut empty = snapshot(5);
        empty.routes.streams.clear();
        empty.schemas.schemas.clear();
        empty.created_at_unix_ms = 5_000;
        let empty_bytes = empty.canonical_bytes().unwrap();
        let empty_str = String::from_utf8(empty_bytes.clone()).unwrap();
        let zero_hex = "0".repeat(64);
        assert_eq!(
            empty_str,
            format!(
                "{{\"generation\":5,\"bundle_hash\":\"{zero_hex}\",\"routes\":{{\"generation\":5,\"streams\":{{}}}},\"schemas\":{{\"generation\":1,\"schemas\":{{}}}},\"transforms\":[],\"created_at_unix_ms\":0}}"
            )
        );
        let empty_hash = empty.compute_bundle_hash().unwrap();
        assert_eq!(
            empty_hash.to_hex(),
            "ed6c2866a48269193f75fd318abbbd44d62b1e2e35785b9b5922467a2f70ad6b"
        );
        empty.bundle_hash = empty_hash;
        let decoded_empty = RuntimeSnapshot::decode_canonical_bundle(
            &empty_bytes,
            empty_hash,
            Generation(5),
            5_000,
        )
        .unwrap();
        assert_eq!(decoded_empty, empty);
        assert_eq!(decoded_empty.canonical_bytes().unwrap(), empty_bytes);

        let mut populated = snapshot(5);
        populated.schemas.schemas.insert(
            crate::SchemaId(7),
            crate::SchemaDefinition {
                id: crate::SchemaId(7),
                generation: Generation(1),
                format: crate::SchemaFormat::JsonSchema,
                subject: "db.t-value".to_owned(),
                version: 1,
                definition: "{\"type\":\"object\"}".to_owned(),
                columns: vec![crate::ColumnMapping {
                    source_path: "id".to_owned(),
                    ch_column: "id".to_owned(),
                    ch_type: "UInt64".to_owned(),
                    nullable: false,
                }],
            },
        );
        populated.transforms.push(TransformSpec {
            name: "t1".to_owned(),
            stream: "db.t".to_owned(),
            source: ".x = 1".to_owned(),
        });
        populated.created_at_unix_ms = 5_000;
        let populated_bytes = populated.canonical_bytes().unwrap();
        let populated_str = String::from_utf8(populated_bytes.clone()).unwrap();
        let route_json = serde_json::to_string(&populated.routes.streams["db.t"]).unwrap();
        let schema_json =
            serde_json::to_string(&populated.schemas.schemas[&crate::SchemaId(7)]).unwrap();
        let transform_json = serde_json::to_string(&populated.transforms[0]).unwrap();
        assert_eq!(
            populated_str,
            format!(
                "{{\"generation\":5,\"bundle_hash\":\"{zero_hex}\",\"routes\":{{\"generation\":5,\"streams\":{{\"db.t\":{route_json}}}}},\"schemas\":{{\"generation\":1,\"schemas\":{{\"7\":{schema_json}}}}},\"transforms\":[{transform_json}],\"created_at_unix_ms\":0}}"
            )
        );
        let populated_hash = populated.compute_bundle_hash().unwrap();
        assert_eq!(
            populated_hash.to_hex(),
            "e7f5800b6ea199cb36e072d045a290212ed3960bf64e287b5184a971951976f2"
        );
        populated.bundle_hash = populated_hash;
        let decoded_populated = RuntimeSnapshot::decode_canonical_bundle(
            &populated_bytes,
            populated_hash,
            Generation(5),
            5_000,
        )
        .unwrap();
        assert_eq!(decoded_populated, populated);
        assert_eq!(
            decoded_populated.canonical_bytes().unwrap(),
            populated_bytes
        );
    }

    #[test]
    fn canonical_bundle_with_at_sign_stream_key_rejected() {
        let mut bad = snapshot(2);
        let route = bad.routes.streams.remove("db.t").unwrap();
        bad.routes.streams.insert("db.events@1".to_owned(), route);
        bad.bundle_hash = bad.compute_bundle_hash().unwrap();
        assert!(bad.validate().is_err());
        assert!(bad.verify_integrity().is_err());
        let bytes = bad.canonical_bytes().unwrap();
        let raw_hash = BundleHash::compute(&bytes);
        assert!(
            RuntimeSnapshot::decode_canonical_bundle(&bytes, raw_hash, Generation(2), 2_000)
                .is_err()
        );
    }
}
