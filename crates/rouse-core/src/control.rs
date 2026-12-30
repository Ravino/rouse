//! Общие типы и контракты Control plane Rouse 2.0 (без I/O и сетевых зависимостей).
//!
//! Remote bundle — это только [`RuntimeSnapshot::canonical_bytes`], поэтому
//! `BLAKE3(bytes) == BundleManifest::bundle_hash == RuntimeSnapshot::compute_bundle_hash`.
//! Rollback оформляется новым манифестом с более высоким поколением, ссылающимся на прежний
//! known-good бандл через [`RuntimeSnapshot::rebased`]; уменьшение поколения запрещено.

use std::collections::BTreeSet;

use serde::{Deserialize, Serialize};

use crate::error::ManifestError;
use crate::id::{BundleHash, Generation};
use crate::snapshot::RuntimeSnapshot;

/// Максимальное число целевых cohorts в одном манифесте или статусе rollout.
pub const MAX_TARGET_COHORTS: usize = 256;

/// Максимальная длина диагностического поля `detail` / `reason` (в символах Unicode).
pub const MAX_DETAIL_CHARS: usize = 1024;

/// Неизменяемый манифест бандла конфигурации.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BundleManifest {
    /// Монотонное поколение (`>= 1`).
    pub generation: Generation,
    /// BLAKE3-хеш canonical bundle из доверенного канала.
    pub bundle_hash: BundleHash,
    /// Предыдущий known-good хеш (обязателен для rollback).
    pub previous_known_good: Option<BundleHash>,
    /// Целевые группы rollout/canary (непустые, уникальные, не более [`MAX_TARGET_COHORTS`]).
    pub target_cohorts: Vec<String>,
    /// Время создания манифеста (Unix ms).
    pub created_at_unix_ms: u64,
}

impl BundleManifest {
    /// Проверяет инварианты самого манифеста без привязки к предыдущему состоянию.
    ///
    /// Существование бандла, на который ссылается `previous_known_good`, проверяет
    /// владелец хранилища бандлов (`BundleStore` в Control).
    pub fn validate(&self) -> Result<(), ManifestError> {
        if self.bundle_hash == BundleHash::ZERO {
            return Err(ManifestError::InvalidBundleHash);
        }
        if self.target_cohorts.is_empty()
            || self
                .target_cohorts
                .iter()
                .any(|cohort| cohort.trim().is_empty())
        {
            return Err(ManifestError::EmptyCohorts);
        }
        if self.target_cohorts.len() > MAX_TARGET_COHORTS {
            return Err(ManifestError::TooManyCohorts {
                actual: self.target_cohorts.len(),
                max: MAX_TARGET_COHORTS,
            });
        }
        let mut seen = BTreeSet::new();
        for cohort in &self.target_cohorts {
            if !seen.insert(cohort.as_str()) {
                return Err(ManifestError::DuplicateCohort {
                    cohort: cohort.clone(),
                });
            }
        }
        if let Some(rollback_to) = self.previous_known_good
            && (rollback_to == BundleHash::ZERO || rollback_to == self.bundle_hash)
        {
            return Err(ManifestError::InvalidPreviousHash);
        }
        if self.generation < Generation::INITIAL {
            return Err(ManifestError::InvalidGeneration {
                generation: self.generation,
            });
        }
        Ok(())
    }

    /// Проверяет корректность перехода от предыдущего манифеста.
    ///
    /// Поколение кандидата обязано быть строго больше `previous.generation`.
    pub fn validate_transition(&self, previous: Option<&Self>) -> Result<(), ManifestError> {
        self.validate()?;
        if let Some(prev) = previous
            && !self.generation.is_newer_than(prev.generation)
        {
            return Err(ManifestError::NonMonotonicGeneration {
                previous: prev.generation,
                candidate: self.generation,
            });
        }
        Ok(())
    }
}

/// Команда желаемого состояния для агента: манифест + ожидаемый активный хеш для CAS.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DesiredManifest {
    /// Целевой манифест бандла.
    pub manifest: BundleManifest,
    /// Ожидаемый активный хеш. Нулевой допустим только для начального пустого store.
    pub expected_active_hash: BundleHash,
}

impl DesiredManifest {
    /// Проверяет манифест и fencing-команду относительно текущего активного снапшота.
    ///
    /// - `active == None` или снапшот с `bundle_hash == BundleHash::ZERO` — начальный store:
    ///   `expected_active_hash` обязан быть `BundleHash::ZERO`.
    /// - Для непустого активного снапшота `expected_active_hash` обязан быть ненулевым и равным
    ///   `active.bundle_hash`, а поколение манифеста — строго новее `active.generation`.
    pub fn validate(&self, active: Option<&RuntimeSnapshot>) -> Result<(), ManifestError> {
        self.manifest.validate()?;
        let initialized = active.filter(|snap| snap.bundle_hash != BundleHash::ZERO);
        match initialized {
            None => {
                if self.expected_active_hash != BundleHash::ZERO {
                    return Err(ManifestError::ActiveHashMismatch {
                        expected: self.expected_active_hash,
                        actual: BundleHash::ZERO,
                    });
                }
            }
            Some(snap) => {
                if self.expected_active_hash == BundleHash::ZERO {
                    return Err(ManifestError::MissingExpectedActiveHash);
                }
                if self.expected_active_hash != snap.bundle_hash {
                    return Err(ManifestError::ActiveHashMismatch {
                        expected: self.expected_active_hash,
                        actual: snap.bundle_hash,
                    });
                }
            }
        }
        if let Some(snap) = active
            && !self.manifest.generation.is_newer_than(snap.generation)
        {
            return Err(ManifestError::NonMonotonicGeneration {
                previous: snap.generation,
                candidate: self.manifest.generation,
            });
        }
        Ok(())
    }
}

/// Состояние применения бандла агентом.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ApplyState {
    /// Бандл скачан и прошёл проверку BLAKE3.
    Downloaded,
    /// Бандл декодирован, проверен и подготовлен (prepare завершён до CAS).
    Validated,
    /// Снапшот атомарно активирован.
    Activated,
    /// Применение отклонено или завершилось ошибкой (NACK).
    Error,
}

/// Отчёт агента о ходе или результате применения бандла.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ApplyReport {
    /// Идентификатор агента.
    pub agent_id: String,
    /// Cohort, в котором находится агент.
    pub cohort: String,
    /// Поколение применяемого бандла.
    pub generation: Generation,
    /// Хеш применяемого бандла.
    pub bundle_hash: BundleHash,
    /// Состояние применения.
    pub state: ApplyState,
    /// Поколение текущего активного снапшота агента.
    pub active_generation: Generation,
    /// Хеш текущего активного снапшота агента.
    pub active_hash: BundleHash,
    /// Санитизированное диагностическое описание (до [`MAX_DETAIL_CHARS`] символов без control chars).
    pub detail: Option<String>,
    /// Время наблюдения на агенте (Unix ms).
    pub observed_at_unix_ms: u64,
}

impl ApplyReport {
    /// Проверяет, что `detail` не длиннее [`MAX_DETAIL_CHARS`] символов и не содержит control chars.
    pub fn validate(&self) -> Result<(), ManifestError> {
        validate_detail(self.detail.as_deref())
    }

    /// Возвращает отчёт с санитизированным `detail` (см. [`sanitize_detail`]).
    pub fn sanitized(mut self) -> Self {
        self.detail = self
            .detail
            .as_deref()
            .map(sanitize_detail)
            .filter(|text| !text.trim().is_empty());
        self
    }

    /// Устанавливает диагностическое описание, очищая его от control chars и ограничивая длину.
    pub fn with_detail(mut self, detail: impl AsRef<str>) -> Self {
        let cleaned = sanitize_detail(detail.as_ref());
        self.detail = (!cleaned.trim().is_empty()).then_some(cleaned);
        self
    }
}

/// Фаза выполнения rollout.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RolloutPhase {
    /// Канареечная волна.
    Canary,
    /// Окно наблюдения здоровья текущей волны.
    Observing,
    /// Продвижение на следующую волну cohorts.
    Promoting,
    /// Все целевые cohorts успешно активировали бандл.
    Completed,
    /// Rollout остановлен (NACK, таймаут или нездоровые gates).
    Aborted,
    /// Выполняется откат на known-good через новый бандл.
    RollingBack,
    /// Откат завершён.
    RolledBack,
    /// Rollout завершился неустранимой ошибкой.
    Failed,
}

impl RolloutPhase {
    /// Возвращает `true`, если rollout завершён и больше не продвигается автоматически.
    pub const fn is_terminal(self) -> bool {
        matches!(
            self,
            Self::Completed | Self::Aborted | Self::RolledBack | Self::Failed
        )
    }
}

/// Прогресс активации бандла внутри одного cohort.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CohortProgress {
    /// Имя cohort.
    pub cohort: String,
    /// Ожидаемое число живых агентов в cohort.
    pub expected: u32,
    /// Число агентов, активировавших бандл.
    pub activated: u32,
    /// Число агентов, отклонивших бандл (NACK).
    pub rejected: u32,
    /// Число агентов, ещё не подтвердивших активацию.
    pub pending: u32,
}

/// Статус rollout для конкретного поколения и хеша бандла.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RolloutStatus {
    /// Поколение бандла.
    pub generation: Generation,
    /// Хеш бандла.
    pub bundle_hash: BundleHash,
    /// Текущая фаза rollout.
    pub phase: RolloutPhase,
    /// Прогресс по целевым cohorts.
    pub cohorts: Vec<CohortProgress>,
    /// Причина остановки или отката (bounded/sanitized, до [`MAX_DETAIL_CHARS`] символов).
    pub reason: Option<String>,
    /// Время последнего обновления статуса (Unix ms).
    pub updated_at_unix_ms: u64,
}

impl RolloutStatus {
    /// Проверяет число cohorts и ограничения на `reason`.
    pub fn validate(&self) -> Result<(), ManifestError> {
        if self.cohorts.len() > MAX_TARGET_COHORTS {
            return Err(ManifestError::TooManyCohorts {
                actual: self.cohorts.len(),
                max: MAX_TARGET_COHORTS,
            });
        }
        validate_detail(self.reason.as_deref())
    }

    /// Возвращает статус с санитизированным полем `reason`.
    pub fn sanitized(mut self) -> Self {
        self.reason = self
            .reason
            .as_deref()
            .map(sanitize_detail)
            .filter(|text| !text.trim().is_empty());
        self
    }
}

/// Очищает диагностический текст от управляющих символов и ограничивает длину [`MAX_DETAIL_CHARS`].
///
/// Переводы строк, табуляции и управляющие последовательности (например, ANSI-escape)
/// заменяются пробелом, чтобы текст ошибки агента нельзя было использовать для инъекции
/// в терминал оператора или структуру логов.
pub fn sanitize_detail(detail: &str) -> String {
    detail
        .chars()
        .map(|ch| if ch.is_control() { ' ' } else { ch })
        .take(MAX_DETAIL_CHARS)
        .collect()
}

/// Проверяет, что диагностическое поле не превышает [`MAX_DETAIL_CHARS`] символов
/// и не содержит управляющих символов.
pub fn validate_detail(detail: Option<&str>) -> Result<(), ManifestError> {
    if let Some(text) = detail {
        let actual = text.chars().count();
        if actual > MAX_DETAIL_CHARS {
            return Err(ManifestError::DetailTooLong {
                actual,
                max: MAX_DETAIL_CHARS,
            });
        }
        if text.chars().any(char::is_control) {
            return Err(ManifestError::ControlCharInDetail);
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use super::*;
    use crate::{Compression, PoolConfig, ReplicaConfig, RouteSnapshot, ShardPolicy, StreamRoute};

    fn manifest(generation: u64, previous: Option<BundleHash>) -> BundleManifest {
        BundleManifest {
            generation: Generation(generation),
            bundle_hash: BundleHash::compute(&generation.to_le_bytes()),
            previous_known_good: previous,
            target_cohorts: vec!["canary".to_owned(), "fleet".to_owned()],
            created_at_unix_ms: generation * 1000,
        }
    }

    fn active_snapshot(generation: u64) -> RuntimeSnapshot {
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
        let mut snap = RuntimeSnapshot {
            generation: Generation(generation),
            bundle_hash: BundleHash::ZERO,
            routes: RouteSnapshot {
                generation: Generation(generation),
                streams,
            },
            schemas: crate::SchemaSnapshot {
                generation: Generation(generation),
                schemas: BTreeMap::new(),
            },
            transforms: Vec::new(),
            created_at_unix_ms: generation * 1000,
        };
        snap.bundle_hash = snap.compute_bundle_hash().expect("хеш снапшота");
        snap
    }

    #[test]
    fn rollback_requires_higher_generation() {
        let v1 = manifest(1, None);
        let v2 = manifest(2, Some(v1.bundle_hash));
        assert!(v2.validate_transition(Some(&v1)).is_ok());
        let replay = manifest(1, Some(v2.bundle_hash));
        assert!(matches!(
            replay.validate_transition(Some(&v2)),
            Err(ManifestError::NonMonotonicGeneration { .. })
        ));
    }

    #[test]
    fn classifies_zero_bundle_hash_and_invalid_rollback_references() {
        let mut zero = manifest(1, None);
        zero.bundle_hash = BundleHash::ZERO;
        assert_eq!(
            zero.validate_transition(None),
            Err(ManifestError::InvalidBundleHash)
        );

        let v1 = manifest(1, None);
        let v2 = manifest(2, Some(v1.bundle_hash));
        assert!(v2.validate_transition(None).is_ok());

        let mut zero_prev = manifest(2, Some(BundleHash::ZERO));
        assert_eq!(
            zero_prev.validate_transition(None),
            Err(ManifestError::InvalidPreviousHash)
        );
        zero_prev.previous_known_good = Some(zero_prev.bundle_hash);
        assert_eq!(
            zero_prev.validate_transition(None),
            Err(ManifestError::InvalidPreviousHash)
        );

        let mut blank_cohort = manifest(3, Some(v1.bundle_hash));
        blank_cohort.target_cohorts = vec![" ".to_owned()];
        assert_eq!(
            blank_cohort.validate_transition(Some(&v2)),
            Err(ManifestError::EmptyCohorts)
        );
    }

    #[test]
    fn cohorts_must_be_bounded_unique_and_generation_positive() {
        let mut empty = manifest(1, None);
        empty.target_cohorts = Vec::new();
        assert_eq!(empty.validate(), Err(ManifestError::EmptyCohorts));

        let mut dup = manifest(1, None);
        dup.target_cohorts = vec!["canary".to_owned(), "canary".to_owned()];
        assert_eq!(
            dup.validate(),
            Err(ManifestError::DuplicateCohort {
                cohort: "canary".to_owned()
            })
        );

        let mut too_many = manifest(1, None);
        too_many.target_cohorts = (0..=MAX_TARGET_COHORTS).map(|i| format!("c{i}")).collect();
        assert_eq!(
            too_many.validate(),
            Err(ManifestError::TooManyCohorts {
                actual: MAX_TARGET_COHORTS + 1,
                max: MAX_TARGET_COHORTS,
            })
        );

        let zero_gen = manifest(0, None);
        assert_eq!(
            zero_gen.validate(),
            Err(ManifestError::InvalidGeneration {
                generation: Generation(0)
            })
        );
    }

    #[test]
    fn desired_manifest_allows_zero_expected_hash_only_for_initial_store() {
        let initial = DesiredManifest {
            manifest: manifest(1, None),
            expected_active_hash: BundleHash::ZERO,
        };
        assert!(initial.validate(None).is_ok());

        let default_store = crate::SnapshotStore::default();
        assert!(initial.validate(Some(&default_store.load())).is_ok());

        let active = active_snapshot(1);
        let missing_expected = DesiredManifest {
            manifest: manifest(2, Some(active.bundle_hash)),
            expected_active_hash: BundleHash::ZERO,
        };
        assert_eq!(
            missing_expected.validate(Some(&active)),
            Err(ManifestError::MissingExpectedActiveHash)
        );

        let wrong_expected = DesiredManifest {
            manifest: manifest(2, Some(active.bundle_hash)),
            expected_active_hash: BundleHash::compute(b"other"),
        };
        assert_eq!(
            wrong_expected.validate(Some(&active)),
            Err(ManifestError::ActiveHashMismatch {
                expected: wrong_expected.expected_active_hash,
                actual: active.bundle_hash,
            })
        );

        let valid = DesiredManifest {
            manifest: manifest(2, Some(active.bundle_hash)),
            expected_active_hash: active.bundle_hash,
        };
        assert!(valid.validate(Some(&active)).is_ok());

        let stale = DesiredManifest {
            manifest: manifest(1, Some(active.bundle_hash)),
            expected_active_hash: active.bundle_hash,
        };
        assert_eq!(
            stale.validate(Some(&active)),
            Err(ManifestError::NonMonotonicGeneration {
                previous: Generation(1),
                candidate: Generation(1),
            })
        );
    }

    fn sample_report(detail: Option<String>) -> ApplyReport {
        ApplyReport {
            agent_id: "agent-1".to_owned(),
            cohort: "canary".to_owned(),
            generation: Generation(2),
            bundle_hash: BundleHash::compute(b"v2"),
            state: ApplyState::Error,
            active_generation: Generation(1),
            active_hash: BundleHash::compute(b"v1"),
            detail,
            observed_at_unix_ms: 1_800_000_000_000,
        }
    }

    #[test]
    fn apply_report_detail_is_bounded_and_sanitized() {
        let valid = sample_report(Some("schema mismatch".to_owned()));
        assert!(valid.validate().is_ok());

        let long = "ё".repeat(MAX_DETAIL_CHARS + 1);
        let too_long = sample_report(Some(long.clone()));
        assert_eq!(
            too_long.validate(),
            Err(ManifestError::DetailTooLong {
                actual: MAX_DETAIL_CHARS + 1,
                max: MAX_DETAIL_CHARS,
            })
        );

        let with_ansi = sample_report(Some("\u{1b}[31merror\u{1b}[0m\nnext\tline".to_owned()));
        assert_eq!(
            with_ansi.validate(),
            Err(ManifestError::ControlCharInDetail)
        );

        let cleaned = with_ansi.sanitized();
        assert!(cleaned.validate().is_ok());
        assert_eq!(cleaned.detail.as_deref(), Some(" [31merror [0m next line"));

        let truncated = sample_report(Some(long)).sanitized();
        let text = truncated.detail.as_deref().expect("detail после очистки");
        assert_eq!(text.chars().count(), MAX_DETAIL_CHARS);
        assert!(truncated.validate().is_ok());

        let whitespace_only = sample_report(Some("\n\r\t".to_owned())).sanitized();
        assert_eq!(whitespace_only.detail, None);
    }

    #[test]
    fn control_contract_types_serde_roundtrip() {
        let report = sample_report(Some("ok".to_owned()));
        let json = serde_json::to_string(&report).expect("сериализация отчёта");
        assert!(json.contains("\"state\":\"error\""));
        let decoded: ApplyReport = serde_json::from_str(&json).expect("десериализация отчёта");
        assert_eq!(decoded, report);

        for (phase, expected) in [
            (RolloutPhase::Canary, "\"canary\""),
            (RolloutPhase::Observing, "\"observing\""),
            (RolloutPhase::Promoting, "\"promoting\""),
            (RolloutPhase::Completed, "\"completed\""),
            (RolloutPhase::Aborted, "\"aborted\""),
            (RolloutPhase::RollingBack, "\"rolling_back\""),
            (RolloutPhase::RolledBack, "\"rolled_back\""),
            (RolloutPhase::Failed, "\"failed\""),
        ] {
            assert_eq!(serde_json::to_string(&phase).expect("фаза"), expected);
            assert_eq!(
                serde_json::from_str::<RolloutPhase>(expected).expect("разбор фазы"),
                phase
            );
        }
        assert!(RolloutPhase::Completed.is_terminal());
        assert!(RolloutPhase::Aborted.is_terminal());
        assert!(RolloutPhase::RolledBack.is_terminal());
        assert!(RolloutPhase::Failed.is_terminal());
        assert!(!RolloutPhase::Canary.is_terminal());
        assert!(!RolloutPhase::Observing.is_terminal());
        assert!(!RolloutPhase::Promoting.is_terminal());
        assert!(!RolloutPhase::RollingBack.is_terminal());
    }
}
