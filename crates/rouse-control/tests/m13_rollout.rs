//! Интеграционные тесты M13: волны rollout, ACK/NACK, gates, откат и восстановление после рестарта.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use rouse_control::{
    BundleStore, DynGateSource, FnGateSource, ManualClock, PublishRollout, RolloutEngine,
    RolloutEngineConfig, RolloutError, RolloutHandle, RolloutPolicy,
};
use rouse_core::{
    ApplyReport, ApplyState, BundleHash, BundleManifest, Compression, Generation, ManifestError,
    PoolConfig, ReplicaConfig, RolloutPhase, RouteSnapshot, RuntimeSnapshot, SchemaSnapshot,
    ShardPolicy, StreamRoute,
};
use tempfile::tempdir;
use tokio_util::sync::CancellationToken;

fn snapshot(generation: u64) -> RuntimeSnapshot {
    let mut pools = BTreeMap::new();
    pools.insert(
        "default".to_owned(),
        PoolConfig {
            replicas: vec![ReplicaConfig {
                endpoint: format!("http://127.0.0.1:{}", 8123 + generation),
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
        schemas: SchemaSnapshot {
            generation: Generation(generation),
            schemas: BTreeMap::new(),
        },
        transforms: Vec::new(),
        created_at_unix_ms: generation * 1000,
    };
    snap.bundle_hash = snap.compute_bundle_hash().expect("хеш снапшота");
    snap
}

fn manifest(
    snap: &RuntimeSnapshot,
    previous: Option<BundleHash>,
    cohorts: &[&str],
) -> BundleManifest {
    BundleManifest {
        generation: snap.generation,
        bundle_hash: snap.bundle_hash,
        previous_known_good: previous,
        target_cohorts: cohorts.iter().map(|s| (*s).to_owned()).collect(),
        created_at_unix_ms: snap.created_at_unix_ms,
    }
}

fn report(agent: &str, cohort: &str, snap: &RuntimeSnapshot, state: ApplyState) -> ApplyReport {
    ApplyReport {
        agent_id: agent.to_owned(),
        cohort: cohort.to_owned(),
        generation: snap.generation,
        bundle_hash: snap.bundle_hash,
        state,
        active_generation: snap.generation,
        active_hash: snap.bundle_hash,
        detail: None,
        observed_at_unix_ms: snap.created_at_unix_ms,
    }
}

fn healthy_gates() -> Arc<dyn DynGateSource> {
    Arc::new(FnGateSource::new(|_promql: &str| async { Ok(Some(0.05)) }))
}

struct TestEnv {
    _dir: tempfile::TempDir,
    store: BundleStore,
    clock: Arc<ManualClock>,
    cancel: CancellationToken,
    handle: RolloutHandle,
}

impl TestEnv {
    fn new(gates: Option<Arc<dyn DynGateSource>>) -> Self {
        let dir = tempdir().expect("tempdir");
        let store = BundleStore::open(dir.path()).expect("store");
        let clock = Arc::new(ManualClock::new(1_000_000));
        let (handle, cancel) = Self::spawn(&store, &clock, gates);
        Self {
            _dir: dir,
            store,
            clock,
            cancel,
            handle,
        }
    }

    fn spawn(
        store: &BundleStore,
        clock: &Arc<ManualClock>,
        gates: Option<Arc<dyn DynGateSource>>,
    ) -> (RolloutHandle, CancellationToken) {
        let cancel = CancellationToken::new();
        let handle = RolloutEngine::spawn(
            RolloutEngineConfig {
                store: store.clone(),
                gate_source: gates,
                clock: Arc::clone(clock) as Arc<dyn rouse_control::Clock>,
                tick_interval: Duration::ZERO,
            },
            cancel.clone(),
        )
        .expect("spawn engine");
        (handle, cancel)
    }

    async fn advance(&self, delta_ms: u64) {
        self.clock.advance(delta_ms);
        // Даём spawned gate-задачам завершиться и поставить GateEvaluated в очередь актора.
        tokio::time::sleep(Duration::from_millis(10)).await;
        self.handle.tick().await.expect("tick");
        tokio::time::sleep(Duration::from_millis(5)).await;
        self.handle.tick().await.expect("tick after gates");
    }

    async fn shutdown(self) {
        self.cancel.cancel();
        let _ = self.handle.shutdown().await;
    }
}

#[tokio::test]
async fn canary_wave_promotes_only_after_full_healthy_window_and_keeps_fleet_untouched() {
    let env = TestEnv::new(Some(healthy_gates()));
    let v1 = snapshot(1);
    env.store.put(&v1.canonical_bytes().unwrap()).unwrap();
    env.handle.heartbeat("c1", "canary").await.unwrap();
    env.handle.heartbeat("c2", "canary").await.unwrap();
    env.handle.heartbeat("f1", "fleet").await.unwrap();

    let policy = RolloutPolicy {
        ack_quorum_bps: 10_000,
        ack_timeout_ms: 5_000,
        observation_window_ms: 1_000,
        gate_interval_ms: 200,
        agent_ttl_ms: 5_000,
        rollback_on_failure: false,
        gates: vec![rouse_control::GateSpec {
            name: "err_ratio".to_owned(),
            promql: "sum(rate(errors[1m]))".to_owned(),
            max: 0.1,
        }],
    };
    let status = env
        .handle
        .publish(PublishRollout {
            manifest: manifest(&v1, None, &["canary", "fleet"]),
            waves: vec![vec!["canary".to_owned()], vec!["fleet".to_owned()]],
            policy,
        })
        .await
        .expect("publish");
    assert_eq!(status.phase, RolloutPhase::Canary);
    assert_eq!(status.cohorts[0].expected, 2);
    assert_eq!(status.cohorts[1].expected, 0);

    // До кворума canary fleet ещё не получает новый манифест.
    assert!(env.handle.desired("fleet", None).await.unwrap().is_none());
    let canary_desired = env.handle.desired("canary", None).await.unwrap().unwrap();
    assert_eq!(canary_desired.expected_active_hash, BundleHash::ZERO);

    env.handle
        .report(report("c1", "canary", &v1, ApplyState::Activated))
        .await
        .unwrap();
    // Дубликат Activated идемпотентен.
    env.handle
        .report(report("c1", "canary", &v1, ApplyState::Activated))
        .await
        .unwrap();
    let status = env.handle.status(Generation(1)).await.unwrap();
    assert_eq!(status.phase, RolloutPhase::Canary);
    assert_eq!(status.cohorts[0].activated, 1);

    // Второй ACK открывает окно наблюдения, но fleet всё ещё не тронут.
    env.handle
        .report(report("c2", "canary", &v1, ApplyState::Activated))
        .await
        .unwrap();
    let status = env.handle.status(Generation(1)).await.unwrap();
    assert_eq!(status.phase, RolloutPhase::Observing);
    assert!(env.handle.desired("fleet", None).await.unwrap().is_none());

    env.advance(500).await;
    assert_eq!(
        env.handle.status(Generation(1)).await.unwrap().phase,
        RolloutPhase::Observing
    );
    env.advance(600).await;
    let status = env.handle.status(Generation(1)).await.unwrap();
    assert_eq!(status.phase, RolloutPhase::Promoting);
    let fleet_desired = env.handle.desired("fleet", None).await.unwrap().unwrap();
    assert_eq!(fleet_desired.manifest.generation, Generation(1));

    env.handle
        .report(report("f1", "fleet", &v1, ApplyState::Activated))
        .await
        .unwrap();
    // У финальной волны тоже есть окно наблюдения gates.
    assert_eq!(
        env.handle.status(Generation(1)).await.unwrap().phase,
        RolloutPhase::Observing
    );
    env.advance(1_100).await;
    let status = env.handle.status(Generation(1)).await.unwrap();
    assert_eq!(status.phase, RolloutPhase::Completed);
    assert_eq!(
        status.cohorts[0].activated, 2,
        "прогресс canary сохраняется"
    );
    assert_eq!(status.cohorts[1].activated, 1);
    env.shutdown().await;
}

#[tokio::test]
async fn reports_are_monotonic_and_stale_generation_does_not_affect_active_rollout() {
    let env = TestEnv::new(None);
    let v1 = snapshot(1);
    let v2 = snapshot(2);
    env.store.put(&v1.canonical_bytes().unwrap()).unwrap();
    env.store.put(&v2.canonical_bytes().unwrap()).unwrap();
    env.handle.heartbeat("a1", "canary").await.unwrap();

    let policy = RolloutPolicy {
        ack_timeout_ms: 5_000,
        agent_ttl_ms: 10_000,
        ..RolloutPolicy::default()
    };
    env.handle
        .publish(PublishRollout {
            manifest: manifest(&v1, None, &["canary"]),
            waves: vec![vec!["canary".to_owned()]],
            policy: policy.clone(),
        })
        .await
        .unwrap();
    env.handle
        .report(report("a1", "canary", &v1, ApplyState::Activated))
        .await
        .unwrap();
    assert_eq!(
        env.handle.status(Generation(1)).await.unwrap().phase,
        RolloutPhase::Completed
    );

    env.handle
        .publish(PublishRollout {
            manifest: manifest(&v2, Some(v1.bundle_hash), &["canary"]),
            waves: vec![vec!["canary".to_owned()]],
            policy,
        })
        .await
        .unwrap();

    // Поздний Downloaded для уже активированного поколения 1 не влияет на поколение 2.
    env.handle
        .report(report("a1", "canary", &v1, ApplyState::Downloaded))
        .await
        .unwrap();
    assert_eq!(
        env.handle.status(Generation(2)).await.unwrap().phase,
        RolloutPhase::Canary
    );

    // Активируем v2, после чего поздний Downloaded для v2 не понижает Activated.
    env.handle
        .report(report("a1", "canary", &v2, ApplyState::Activated))
        .await
        .unwrap();
    env.handle
        .report(report("a1", "canary", &v2, ApplyState::Downloaded))
        .await
        .unwrap();
    assert_eq!(
        env.handle.status(Generation(2)).await.unwrap().phase,
        RolloutPhase::Completed
    );

    // Невалидный detail (control chars) отклоняется через ApplyReport::validate().
    let mut bad = report("a1", "canary", &v2, ApplyState::Error);
    bad.detail = Some("\u{1b}[31mboom".to_owned());
    assert!(matches!(
        env.handle.report(bad).await,
        Err(RolloutError::Manifest(ManifestError::ControlCharInDetail))
    ));
    env.shutdown().await;
}

#[tokio::test]
async fn missing_live_agents_or_ack_timeout_aborts_rollout() {
    let env = TestEnv::new(None);
    let v1 = snapshot(1);
    env.store.put(&v1.canonical_bytes().unwrap()).unwrap();
    env.handle.heartbeat("c1", "canary").await.unwrap();

    let policy = RolloutPolicy {
        ack_timeout_ms: 1_000,
        agent_ttl_ms: 1_500,
        ..RolloutPolicy::default()
    };
    env.handle
        .publish(PublishRollout {
            manifest: manifest(&v1, None, &["canary", "fleet"]),
            waves: vec![vec!["canary".to_owned()], vec!["fleet".to_owned()]],
            policy,
        })
        .await
        .unwrap();

    // В `fleet` нет живых агентов, но до неё ещё нужно пройти canary: активируем canary.
    env.handle
        .report(report("c1", "canary", &v1, ApplyState::Activated))
        .await
        .unwrap();
    let status = env.handle.status(Generation(1)).await.unwrap();
    assert_eq!(status.phase, RolloutPhase::Promoting);

    // Спустя ack_timeout_ms в `fleet` так и не появился живой агент -> fail-closed abort.
    env.advance(1_100).await;
    let status = env.handle.status(Generation(1)).await.unwrap();
    assert_eq!(status.phase, RolloutPhase::Aborted);
    assert!(status.reason.as_deref().unwrap_or("").contains("fleet"));

    // Отдельный случай: живой агент есть, но ACK не пришёл вовремя.
    let v2 = snapshot(2);
    env.store.put(&v2.canonical_bytes().unwrap()).unwrap();
    env.handle.heartbeat("c1", "canary").await.unwrap();
    env.handle
        .publish(PublishRollout {
            manifest: manifest(&v2, None, &["canary"]),
            waves: vec![vec!["canary".to_owned()]],
            policy: RolloutPolicy {
                ack_timeout_ms: 500,
                agent_ttl_ms: 2_000,
                ..RolloutPolicy::default()
            },
        })
        .await
        .unwrap();
    env.advance(600).await;
    let status = env.handle.status(Generation(2)).await.unwrap();
    assert_eq!(status.phase, RolloutPhase::Aborted);
    assert!(status.reason.as_deref().unwrap_or("").contains("таймаут"));
    env.shutdown().await;
}

#[tokio::test]
async fn nack_triggers_rebased_rollback_for_affected_cohorts_and_replay_is_rejected() {
    let env = TestEnv::new(None);
    let v1 = snapshot(1);
    let v2 = snapshot(2);
    env.store.put(&v1.canonical_bytes().unwrap()).unwrap();
    env.store.put(&v2.canonical_bytes().unwrap()).unwrap();
    env.handle.heartbeat("c1", "canary").await.unwrap();
    env.handle.heartbeat("f1", "fleet").await.unwrap();

    let policy = RolloutPolicy {
        ack_timeout_ms: 5_000,
        agent_ttl_ms: 10_000,
        rollback_on_failure: true,
        ..RolloutPolicy::default()
    };
    // v1 раскатывается на оба cohort и становится known-good.
    env.handle
        .publish(PublishRollout {
            manifest: manifest(&v1, None, &["canary", "fleet"]),
            waves: vec![vec!["canary".to_owned()], vec!["fleet".to_owned()]],
            policy: RolloutPolicy {
                rollback_on_failure: false,
                ..policy.clone()
            },
        })
        .await
        .unwrap();
    for (agent, cohort) in [("c1", "canary"), ("f1", "fleet")] {
        env.handle
            .report(report(agent, cohort, &v1, ApplyState::Activated))
            .await
            .unwrap();
    }
    assert_eq!(
        env.handle.status(Generation(1)).await.unwrap().phase,
        RolloutPhase::Completed
    );

    // v2 падает с NACK на canary-волне.
    env.handle
        .publish(PublishRollout {
            manifest: manifest(&v2, Some(v1.bundle_hash), &["canary", "fleet"]),
            waves: vec![vec!["canary".to_owned()], vec!["fleet".to_owned()]],
            policy,
        })
        .await
        .unwrap();
    let mut nack = report("c1", "canary", &v2, ApplyState::Error);
    nack.detail = Some("schema incompatible".to_owned());
    // Агент отклонил v2 и продолжает работать на предыдущем активном бандле v1.
    nack.active_generation = v1.generation;
    nack.active_hash = v1.bundle_hash;
    env.handle.report(nack).await.unwrap();

    let failed = env.handle.status(Generation(2)).await.unwrap();
    assert_eq!(failed.phase, RolloutPhase::RollingBack);

    // Появился новый манифест поколения 3 (rebased v1) с новым хешем и previous_known_good = v1.
    let rollback = env.handle.status(Generation(3)).await.unwrap();
    assert_eq!(rollback.phase, RolloutPhase::Canary);
    assert_ne!(rollback.bundle_hash, v1.bundle_hash);
    assert_ne!(rollback.bundle_hash, v2.bundle_hash);
    let rb_manifest = env.handle.desired("canary", None).await.unwrap().unwrap();
    assert_eq!(rb_manifest.manifest.generation, Generation(3));
    assert_eq!(
        rb_manifest.manifest.previous_known_good,
        Some(v1.bundle_hash)
    );
    assert_eq!(
        rb_manifest.manifest.target_cohorts,
        vec!["canary".to_owned()]
    );
    assert_eq!(rb_manifest.expected_active_hash, v1.bundle_hash);
    let rb_snap = env
        .store
        .get_snapshot(rollback.bundle_hash, Generation(3), 0)
        .unwrap();
    assert_eq!(rb_snap.routes.streams, v1.routes.streams);
    assert_eq!(rb_snap.routes.generation, Generation(3));
    assert_eq!(rb_snap.generation, Generation(3));

    // fleet не затронут сбоем canary и остаётся на v1.
    assert_eq!(
        env.handle
            .desired("fleet", None)
            .await
            .unwrap()
            .unwrap()
            .manifest,
        manifest(&v1, None, &["canary", "fleet"])
    );

    // Завершаем откат активацией поколения 3.
    env.handle
        .report(report("c1", "canary", &rb_snap, ApplyState::Activated))
        .await
        .unwrap();
    assert_eq!(
        env.handle.status(Generation(3)).await.unwrap().phase,
        RolloutPhase::Completed
    );
    assert_eq!(
        env.handle.status(Generation(2)).await.unwrap().phase,
        RolloutPhase::RolledBack
    );

    // Повторный replay старого поколения 2 отклоняется монотонностью.
    let replay = env
        .handle
        .publish(PublishRollout {
            manifest: manifest(&v2, Some(v1.bundle_hash), &["canary"]),
            waves: vec![vec!["canary".to_owned()]],
            policy: RolloutPolicy::default(),
        })
        .await;
    assert!(matches!(
        replay,
        Err(RolloutError::Manifest(
            ManifestError::NonMonotonicGeneration { .. }
        ))
    ));
    env.shutdown().await;
}

#[tokio::test]
async fn control_restart_preserves_rollout_and_observation_window() {
    let env = TestEnv::new(Some(healthy_gates()));
    let v1 = snapshot(1);
    env.store.put(&v1.canonical_bytes().unwrap()).unwrap();
    env.handle.heartbeat("c1", "canary").await.unwrap();
    env.handle
        .publish(PublishRollout {
            manifest: manifest(&v1, None, &["canary"]),
            waves: vec![vec!["canary".to_owned()]],
            policy: RolloutPolicy {
                observation_window_ms: 2_000,
                gate_interval_ms: 200,
                gates: vec![rouse_control::GateSpec {
                    name: "err_ratio".to_owned(),
                    promql: "rate(errors[1m])".to_owned(),
                    max: 0.1,
                }],
                ..RolloutPolicy::default()
            },
        })
        .await
        .unwrap();
    env.handle
        .report(report("c1", "canary", &v1, ApplyState::Activated))
        .await
        .unwrap();
    assert_eq!(
        env.handle.status(Generation(1)).await.unwrap().phase,
        RolloutPhase::Observing
    );
    env.advance(1_200).await;
    assert_eq!(
        env.handle.status(Generation(1)).await.unwrap().phase,
        RolloutPhase::Observing
    );
    env.handle.shutdown().await.unwrap();

    // Перезапускаем Control в том же каталоге без сдвига часов.
    let (handle2, cancel2) = TestEnv::spawn(&env.store, &env.clock, Some(healthy_gates()));
    assert_eq!(
        handle2.status(Generation(1)).await.unwrap().phase,
        RolloutPhase::Observing
    );
    env.clock.advance(900);
    tokio::time::sleep(Duration::from_millis(10)).await;
    handle2.tick().await.unwrap();
    tokio::time::sleep(Duration::from_millis(5)).await;
    handle2.tick().await.unwrap();
    assert_eq!(
        handle2.status(Generation(1)).await.unwrap().phase,
        RolloutPhase::Completed
    );
    cancel2.cancel();
    let _ = handle2.shutdown().await;
    env.cancel.cancel();
}

#[tokio::test]
async fn first_rollout_with_local_lkg_recomputes_expected_hash_before_wave_start() {
    let env = TestEnv::new(None);
    let v1 = snapshot(1);
    let v2 = snapshot(2);
    env.store.put(&v1.canonical_bytes().unwrap()).unwrap();
    env.store.put(&v2.canonical_bytes().unwrap()).unwrap();

    // Публикуем v2 до регистрации агентов: cohort-level хеш пока нулевой.
    env.handle
        .publish(PublishRollout {
            manifest: manifest(&v2, None, &["canary"]),
            waves: vec![vec!["canary".to_owned()]],
            policy: RolloutPolicy::default(),
        })
        .await
        .unwrap();
    let initial = env.handle.desired("canary", None).await.unwrap().unwrap();
    assert_eq!(initial.expected_active_hash, BundleHash::ZERO);

    // Затем агенты сообщают, что локально у них активирован LKG v1.
    env.handle
        .report(report("a1", "canary", &v1, ApplyState::Activated))
        .await
        .unwrap();
    env.handle
        .heartbeat_with_active("a2", "canary", Some((Generation(1), v1.bundle_hash)))
        .await
        .unwrap();
    env.advance(100).await;

    let updated = env.handle.desired("canary", None).await.unwrap().unwrap();
    assert_eq!(updated.expected_active_hash, v1.bundle_hash);
    let per_agent = env
        .handle
        .desired_with_active("canary", "a2", None)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(per_agent.expected_active_hash, v1.bundle_hash);
    env.shutdown().await;
}

#[tokio::test]
async fn heterogeneous_cohort_rollback_gives_each_agent_its_expected_active_hash() {
    let env = TestEnv::new(None);
    let v1 = snapshot(1);
    let v2 = snapshot(2);
    env.store.put(&v1.canonical_bytes().unwrap()).unwrap();
    env.store.put(&v2.canonical_bytes().unwrap()).unwrap();
    for agent in ["a", "b"] {
        env.handle
            .heartbeat_with_active(agent, "canary", Some((Generation(1), v1.bundle_hash)))
            .await
            .unwrap();
    }

    let policy = RolloutPolicy {
        ack_timeout_ms: 5_000,
        agent_ttl_ms: 10_000,
        rollback_on_failure: false,
        ..RolloutPolicy::default()
    };
    env.handle
        .publish(PublishRollout {
            manifest: manifest(&v1, None, &["canary"]),
            waves: vec![vec!["canary".to_owned()]],
            policy: policy.clone(),
        })
        .await
        .unwrap();
    for agent in ["a", "b"] {
        env.handle
            .report(report(agent, "canary", &v1, ApplyState::Activated))
            .await
            .unwrap();
    }
    assert_eq!(
        env.handle.status(Generation(1)).await.unwrap().phase,
        RolloutPhase::Completed
    );

    // v2: A активирует v2, а B отклоняет v2 и остаётся на v1.
    env.handle
        .publish(PublishRollout {
            manifest: manifest(&v2, Some(v1.bundle_hash), &["canary"]),
            waves: vec![vec!["canary".to_owned()]],
            policy: RolloutPolicy {
                rollback_on_failure: true,
                ..policy
            },
        })
        .await
        .unwrap();
    env.handle
        .report(report("a", "canary", &v2, ApplyState::Activated))
        .await
        .unwrap();
    let mut nack_b = report("b", "canary", &v2, ApplyState::Error);
    nack_b.active_generation = v1.generation;
    nack_b.active_hash = v1.bundle_hash;
    env.handle.report(nack_b).await.unwrap();

    let rb_status = env.handle.status(Generation(3)).await.unwrap();
    assert_eq!(rb_status.phase, RolloutPhase::Canary);
    let rb_snap = env
        .store
        .get_snapshot(rb_status.bundle_hash, Generation(3), 0)
        .unwrap();

    // Каждый агент получает fencing-хеш относительно своего активного снапшота.
    let for_a = env
        .handle
        .desired_with_active("canary", "a", None)
        .await
        .unwrap()
        .unwrap();
    let for_b = env
        .handle
        .desired_with_active("canary", "b", None)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(for_a.manifest, for_b.manifest);
    assert_eq!(for_a.expected_active_hash, v2.bundle_hash);
    assert_eq!(for_b.expected_active_hash, v1.bundle_hash);
    assert_eq!(for_a.manifest.bundle_hash, rb_snap.bundle_hash);

    env.handle
        .report(report("a", "canary", &rb_snap, ApplyState::Activated))
        .await
        .unwrap();
    env.handle
        .report(report("b", "canary", &rb_snap, ApplyState::Activated))
        .await
        .unwrap();
    assert_eq!(
        env.handle.status(Generation(3)).await.unwrap().phase,
        RolloutPhase::Completed
    );
    assert_eq!(
        env.handle.status(Generation(2)).await.unwrap().phase,
        RolloutPhase::RolledBack
    );
    env.shutdown().await;
}

#[tokio::test]
async fn unrelated_cohort_nack_is_ignored_and_agent_active_state_is_monotonic() {
    let env = TestEnv::new(None);
    let v1 = snapshot(1);
    let v2 = snapshot(2);
    env.store.put(&v1.canonical_bytes().unwrap()).unwrap();
    env.store.put(&v2.canonical_bytes().unwrap()).unwrap();
    for (agent, cohort) in [("c1", "canary"), ("c2", "canary"), ("x1", "other")] {
        env.handle.heartbeat(agent, cohort).await.unwrap();
    }

    let policy = RolloutPolicy {
        ack_timeout_ms: 5_000,
        agent_ttl_ms: 10_000,
        rollback_on_failure: true,
        ..RolloutPolicy::default()
    };
    env.handle
        .publish(PublishRollout {
            manifest: manifest(&v1, None, &["canary"]),
            waves: vec![vec!["canary".to_owned()]],
            policy: policy.clone(),
        })
        .await
        .unwrap();
    for agent in ["c1", "c2"] {
        env.handle
            .report(report(agent, "canary", &v1, ApplyState::Activated))
            .await
            .unwrap();
    }

    env.handle
        .publish(PublishRollout {
            manifest: manifest(&v2, Some(v1.bundle_hash), &["canary"]),
            waves: vec![vec!["canary".to_owned()]],
            policy,
        })
        .await
        .unwrap();

    // NACK и ACK из постороннего cohort `other` не влияют на rollout `canary`.
    env.handle
        .report(report("x1", "other", &v2, ApplyState::Error))
        .await
        .unwrap();
    env.handle
        .report(report("x1", "other", &v2, ApplyState::Activated))
        .await
        .unwrap();
    let status = env.handle.status(Generation(2)).await.unwrap();
    assert_eq!(status.phase, RolloutPhase::Canary);
    assert_eq!(status.cohorts[0].activated, 0);

    // c1 активировал v2, после чего пришёл поздний Downloaded для v1.
    env.handle
        .report(report("c1", "canary", &v2, ApplyState::Activated))
        .await
        .unwrap();
    env.handle
        .report(report("c1", "canary", &v1, ApplyState::Downloaded))
        .await
        .unwrap();
    assert_eq!(
        env.handle.status(Generation(2)).await.unwrap().phase,
        RolloutPhase::Canary
    );

    // c2 отклоняет v2 -> запускается откат; запись c1 в реестре не откатилась на v1.
    let mut nack_c2 = report("c2", "canary", &v2, ApplyState::Error);
    nack_c2.active_generation = v1.generation;
    nack_c2.active_hash = v1.bundle_hash;
    env.handle.report(nack_c2).await.unwrap();

    let for_c1 = env
        .handle
        .desired_with_active("canary", "c1", None)
        .await
        .unwrap()
        .unwrap();
    let for_c2 = env
        .handle
        .desired_with_active("canary", "c2", None)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(for_c1.manifest.generation, Generation(3));
    assert_eq!(for_c1.expected_active_hash, v2.bundle_hash);
    assert_eq!(for_c2.expected_active_hash, v1.bundle_hash);
    env.shutdown().await;
}

#[tokio::test]
async fn agent_registry_enforces_cap_and_evicts_expired_agents() {
    fn agent_json() -> serde_json::Value {
        serde_json::json!({
            "cohort": "canary",
            "last_seen_ms": 1_000_000,
            "active_generation": 0,
            "active_hash": "0000000000000000000000000000000000000000000000000000000000000000"
        })
    }

    // Предзаполняем реестр почти до лимита, чтобы не писать 4096 файлов состояния подряд.
    let dir = tempdir().unwrap();
    let store = BundleStore::open(dir.path()).unwrap();
    let agents: serde_json::Map<String, serde_json::Value> = (0
        ..rouse_control::rollout::MAX_TRACKED_AGENTS - 1)
        .map(|i| (format!("agent-{i}"), agent_json()))
        .collect();
    let state = serde_json::json!({
        "version": 1,
        "latest_generation": 0,
        "known_good": null,
        "manifests": {},
        "rollouts": [],
        "cohorts": {},
        "agents": agents,
    });
    std::fs::write(
        dir.path().join("rollout_state.json"),
        serde_json::to_vec(&state).unwrap(),
    )
    .unwrap();

    let clock = Arc::new(ManualClock::new(1_000_000));
    let (handle, cancel) = TestEnv::spawn(&store, &clock, None);
    handle.heartbeat("agent-last", "canary").await.unwrap();
    assert!(matches!(
        handle.heartbeat("overflow", "canary").await,
        Err(RolloutError::InvalidReport(_))
    ));
    // Существующий агент продолжает обновляться даже при заполненном реестре.
    handle.heartbeat("agent-0", "canary").await.unwrap();

    // После истечения TTL удержания записи агентов вытесняются.
    clock.advance(1_800_001);
    handle.tick().await.unwrap();
    handle.heartbeat("overflow", "canary").await.unwrap();
    cancel.cancel();
    let _ = handle.shutdown().await;

    // Повреждённый state с превышением лимита коллекций отклоняется при старте.
    let dir2 = tempdir().unwrap();
    let store2 = BundleStore::open(dir2.path()).unwrap();
    let agents: serde_json::Map<String, serde_json::Value> = (0
        ..=rouse_control::rollout::MAX_TRACKED_AGENTS)
        .map(|i| (format!("a-{i}"), agent_json()))
        .collect();
    let state = serde_json::json!({
        "version": 1,
        "latest_generation": 0,
        "known_good": null,
        "manifests": {},
        "rollouts": [],
        "cohorts": {},
        "agents": agents,
    });
    std::fs::write(
        dir2.path().join("rollout_state.json"),
        serde_json::to_vec(&state).unwrap(),
    )
    .unwrap();
    let cancel2 = CancellationToken::new();
    let res = RolloutEngine::spawn(
        RolloutEngineConfig {
            store: store2,
            gate_source: None,
            clock: Arc::new(ManualClock::new(1_000_000)),
            tick_interval: Duration::ZERO,
        },
        cancel2.clone(),
    );
    assert!(matches!(res, Err(RolloutError::State(_))));
    cancel2.cancel();
}

#[tokio::test]
async fn delayed_activated_ack_race_does_not_abort_rollback_with_stale_fencing_hash() {
    let env = TestEnv::new(None);
    let v1 = snapshot(1);
    let v2 = snapshot(2);
    env.store.put(&v1.canonical_bytes().unwrap()).unwrap();
    env.store.put(&v2.canonical_bytes().unwrap()).unwrap();

    env.handle.heartbeat("agent-a", "canary").await.unwrap();
    env.handle.heartbeat("agent-b", "canary").await.unwrap();
    env.handle
        .publish(PublishRollout {
            manifest: manifest(&v1, None, &["canary"]),
            waves: vec![vec!["canary".to_owned()]],
            policy: RolloutPolicy::default(),
        })
        .await
        .unwrap();
    env.handle
        .report(report("agent-a", "canary", &v1, ApplyState::Activated))
        .await
        .unwrap();
    env.handle
        .report(report("agent-b", "canary", &v1, ApplyState::Activated))
        .await
        .unwrap();
    assert_eq!(
        env.handle.status(Generation(1)).await.unwrap().phase,
        RolloutPhase::Completed
    );

    // agent-a уже выполнил CAS на v2 локально, но его Activated(v2) ещё не дошёл до Control.
    env.handle
        .publish(PublishRollout {
            manifest: manifest(&v2, Some(v1.bundle_hash), &["canary"]),
            waves: vec![vec!["canary".to_owned()]],
            policy: RolloutPolicy {
                rollback_on_failure: true,
                ..RolloutPolicy::default()
            },
        })
        .await
        .unwrap();
    let mut nack_b = report("agent-b", "canary", &v2, ApplyState::Error);
    nack_b.active_generation = Generation(1);
    nack_b.active_hash = v1.bundle_hash;
    nack_b.detail = Some("v2 invalid".to_owned());
    env.handle.report(nack_b).await.unwrap();

    assert_eq!(
        env.handle.status(Generation(2)).await.unwrap().phase,
        RolloutPhase::RollingBack
    );
    let rollback_gen = Generation(3);
    let rebased_v1 = v1
        .clone()
        .rebased(rollback_gen, 3_000)
        .unwrap()
        .compute_bundle_hash()
        .unwrap();

    // agent-a получает откат с устаревшим expected_active_hash = H1 и отвечает fencing-NACK,
    // сообщая о фактически активном у него бандле H2.
    let fencing_detail = ManifestError::ActiveHashMismatch {
        expected: v1.bundle_hash,
        actual: v2.bundle_hash,
    }
    .to_string();
    let mut nack_a = report("agent-a", "canary", &v2, ApplyState::Error);
    nack_a.generation = rollback_gen;
    nack_a.bundle_hash = rebased_v1;
    nack_a.active_generation = Generation(2);
    nack_a.active_hash = v2.bundle_hash;
    nack_a.detail = Some(fencing_detail.clone());
    env.handle.report(nack_a.clone()).await.unwrap();

    assert_eq!(
        env.handle.status(rollback_gen).await.unwrap().phase,
        RolloutPhase::Canary,
        "отложенный fencing-NACK не должен прерывать автоматический откат"
    );
    assert_eq!(
        env.handle.status(Generation(2)).await.unwrap().phase,
        RolloutPhase::RollingBack
    );

    // Повторный опрос desired возвращает agent-a его актуальный expected_active_hash = H2.
    let desired_a = env
        .handle
        .desired("canary", Some("agent-a"))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(desired_a.manifest.bundle_hash, rebased_v1);
    assert_eq!(desired_a.expected_active_hash, v2.bundle_hash);

    // Повторный NACK из буферизованного старого ответа /desired (expected = H1) тоже идемпотентен,
    // даже если параллельный опрос уже обновил реестр до H2.
    env.handle.report(nack_a).await.unwrap();
    assert_eq!(
        env.handle.status(rollback_gen).await.unwrap().phase,
        RolloutPhase::Canary,
        "повторный NACK из буферизованного манифеста не прерывает откат"
    );

    env.handle
        .report(report("agent-a", "canary", &v2, ApplyState::Activated))
        .await
        .unwrap();
    env.handle
        .report(report(
            "agent-a",
            "canary",
            &v1.clone().rebased(rollback_gen, 3_000).unwrap(),
            ApplyState::Activated,
        ))
        .await
        .unwrap();
    env.handle
        .report(report(
            "agent-b",
            "canary",
            &v1.clone().rebased(rollback_gen, 3_000).unwrap(),
            ApplyState::Activated,
        ))
        .await
        .unwrap();
    assert_eq!(
        env.handle.status(rollback_gen).await.unwrap().phase,
        RolloutPhase::Completed
    );
    assert_eq!(
        env.handle.status(Generation(2)).await.unwrap().phase,
        RolloutPhase::RolledBack
    );

    env.shutdown().await;
}

#[tokio::test]
async fn rollback_still_aborts_on_nack_with_unrelated_active_hash() {
    let gate = healthy_gates();
    let env = TestEnv::new(Some(gate));
    let v1 = snapshot(1);
    let v2 = snapshot(2);
    env.store.put(&v1.canonical_bytes().unwrap()).unwrap();
    env.store.put(&v2.canonical_bytes().unwrap()).unwrap();
    env.handle.heartbeat("agent-a", "canary").await.unwrap();

    env.handle
        .publish(PublishRollout {
            manifest: manifest(&v1, None, &["canary"]),
            waves: vec![vec!["canary".to_owned()]],
            policy: RolloutPolicy::default(),
        })
        .await
        .unwrap();
    env.handle
        .report(report("agent-a", "canary", &v1, ApplyState::Activated))
        .await
        .unwrap();
    env.advance(30_000).await;
    assert_eq!(
        env.handle.status(Generation(1)).await.unwrap().phase,
        RolloutPhase::Completed
    );

    env.handle
        .publish(PublishRollout {
            manifest: manifest(&v2, Some(v1.bundle_hash), &["canary"]),
            waves: vec![vec!["canary".to_owned()]],
            policy: RolloutPolicy {
                rollback_on_failure: true,
                gates: vec![rouse_control::GateSpec {
                    name: "err".to_owned(),
                    promql: "rate(errors[1m])".to_owned(),
                    max: 0.1,
                }],
                observation_window_ms: 1_000,
                ..RolloutPolicy::default()
            },
        })
        .await
        .unwrap();
    env.handle
        .report(report("agent-a", "canary", &v2, ApplyState::Error))
        .await
        .unwrap();
    assert_eq!(
        env.handle.status(Generation(3)).await.unwrap().phase,
        RolloutPhase::Canary
    );

    // NACK с посторонним active_hash по-прежнему прерывает откат (защита от stale-записей).
    let unrelated = BundleHash::compute(b"unrelated");
    let mut nack = report("agent-a", "canary", &v2, ApplyState::Error);
    nack.generation = Generation(3);
    nack.bundle_hash = env
        .handle
        .desired("canary", None)
        .await
        .unwrap()
        .unwrap()
        .manifest
        .bundle_hash;
    nack.active_hash = unrelated;
    env.handle.report(nack).await.unwrap();
    assert_eq!(
        env.handle.status(Generation(3)).await.unwrap().phase,
        RolloutPhase::Aborted
    );
    assert_eq!(
        env.handle.status(Generation(2)).await.unwrap().phase,
        RolloutPhase::Failed
    );

    env.shutdown().await;
}

#[tokio::test]
async fn automatic_rollback_clears_failed_gates_but_explicit_rollback_keeps_them() {
    let red_gate = Arc::new(FnGateSource::new(|_promql: &str| async { Ok(Some(0.95)) }));
    let env = TestEnv::new(Some(red_gate));
    let v1 = snapshot(1);
    let v2 = snapshot(2);
    env.store.put(&v1.canonical_bytes().unwrap()).unwrap();
    env.store.put(&v2.canonical_bytes().unwrap()).unwrap();
    env.handle.heartbeat("agent-a", "canary").await.unwrap();

    env.handle
        .publish(PublishRollout {
            manifest: manifest(&v1, None, &["canary"]),
            waves: vec![vec!["canary".to_owned()]],
            policy: RolloutPolicy::default(),
        })
        .await
        .unwrap();
    env.handle
        .report(report("agent-a", "canary", &v1, ApplyState::Activated))
        .await
        .unwrap();
    assert_eq!(
        env.handle.status(Generation(1)).await.unwrap().phase,
        RolloutPhase::Completed
    );

    let red_policy = RolloutPolicy {
        rollback_on_failure: true,
        observation_window_ms: 500,
        gate_interval_ms: 50,
        gates: vec![rouse_control::GateSpec {
            name: "err".to_owned(),
            promql: "rate(errors[1m])".to_owned(),
            max: 0.1,
        }],
        ..RolloutPolicy::default()
    };
    env.handle
        .publish(PublishRollout {
            manifest: manifest(&v2, Some(v1.bundle_hash), &["canary"]),
            waves: vec![vec!["canary".to_owned()]],
            policy: red_policy.clone(),
        })
        .await
        .unwrap();
    env.handle
        .report(report("agent-a", "canary", &v2, ApplyState::Error))
        .await
        .unwrap();

    // Автоматический откат на known-good завершается даже при персистентно красной метрике.
    let rebased_v1 = v1.clone().rebased(Generation(3), 1_000_000).unwrap();
    env.handle
        .report(report(
            "agent-a",
            "canary",
            &rebased_v1,
            ApplyState::Activated,
        ))
        .await
        .unwrap();
    env.advance(1_000).await;
    assert_eq!(
        env.handle.status(Generation(3)).await.unwrap().phase,
        RolloutPhase::Completed
    );
    assert_eq!(
        env.handle.status(Generation(2)).await.unwrap().phase,
        RolloutPhase::RolledBack
    );

    // Явная публикация отката через API сохраняет gates оператора и останавливается по красной метрике.
    let v4 = snapshot(4);
    env.store.put(&v4.canonical_bytes().unwrap()).unwrap();
    env.handle
        .publish(PublishRollout {
            manifest: manifest(&v4, Some(rebased_v1.bundle_hash), &["canary"]),
            waves: vec![vec!["canary".to_owned()]],
            policy: RolloutPolicy {
                rollback_on_failure: false,
                ..red_policy
            },
        })
        .await
        .unwrap();
    env.handle
        .report(report("agent-a", "canary", &v4, ApplyState::Activated))
        .await
        .unwrap();
    env.advance(100).await;
    assert_eq!(
        env.handle.status(Generation(4)).await.unwrap().phase,
        RolloutPhase::Aborted
    );

    env.shutdown().await;
}
