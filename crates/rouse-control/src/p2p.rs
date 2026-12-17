//! P2P-раздача опубликованных бандлов из Rouse Control (фича `p2p`).
//!
//! Control наблюдает за изменениями durable state rollout (`RolloutHandle::subscribe_changes`),
//! получает желаемые манифесты cohorts и публикует компактные gossipsub-объявления.
//! Байты canonical-бандлов раздаются по протоколу `/rouse/bundle/1` из [`BundleStore`].

use std::time::Duration;

use rouse_core::BundleHash;
use rouse_p2p::{BundleSource, ChunkSlice, P2pConfig, P2pHandle};
use thiserror::Error;
use tokio_util::sync::CancellationToken;
use tracing::{debug, warn};

use crate::P2pControlSection;
use crate::bundle::BundleStore;
use crate::rollout::RolloutHandle;

/// Ошибки конфигурации и запуска P2P в Control.
#[derive(Debug, Error)]
pub enum ControlP2pError {
    /// Некорректная секция `[p2p]`.
    #[error("некорректная конфигурация [p2p]: {0}")]
    InvalidConfig(String),
    /// Ошибка запуска P2P-узла.
    #[error(transparent)]
    Node(#[from] rouse_p2p::P2pError),
}

impl P2pControlSection {
    /// Проверяет параметры секции и строит транспортную конфигурацию P2P-узла.
    pub fn to_p2p_config(&self) -> Result<P2pConfig, ControlP2pError> {
        if self.announce_interval_ms == 0 {
            return Err(ControlP2pError::InvalidConfig(
                "announce_interval_ms должен быть > 0".to_owned(),
            ));
        }
        let cfg = P2pConfig {
            listen: self.listen,
            bootstrap_peers: self.bootstrap_peers.clone(),
            distribution_group: self.distribution_group.clone(),
            region: self.region.clone(),
            chunk_bytes: self.chunk_bytes,
            ..P2pConfig::default()
        };
        cfg.validate()
            .map_err(|err| ControlP2pError::InvalidConfig(err.to_string()))?;
        Ok(cfg)
    }
}

impl BundleSource for BundleStore {
    async fn read_chunk(
        &self,
        hash: BundleHash,
        offset: u64,
        length: u32,
    ) -> Result<Option<ChunkSlice>, String> {
        let store = self.clone();
        tokio::task::spawn_blocking(move || {
            store
                .p2p_cache()
                .read_chunk(store.blobs_dir(), hash, offset, length)
        })
        .await
        .map_err(|err| format!("join BundleStore::read_chunk: {err}"))?
    }
}

/// Запускает фоновую публикацию объявлений о бандлах из активных rollout-манифестов.
///
/// Объявления дедуплицируются по `(generation, bundle_hash)` локально и по content-based
/// message ID в gossipsub. Повторная сверка по таймеру восстанавливает состояние после
/// рестарта узла или временной потери mesh-связности.
pub fn spawn_rollout_announcer(
    handle: P2pHandle,
    rollout: RolloutHandle,
    interval_ms: u64,
    cancel: CancellationToken,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let mut changes = rollout.subscribe_changes();
        let mut ticker = tokio::time::interval(Duration::from_millis(interval_ms));
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        let mut announced = std::collections::HashSet::new();

        loop {
            tokio::select! {
                _ = cancel.cancelled() => break,
                res = changes.changed() => {
                    if res.is_err() {
                        break;
                    }
                }
                _ = ticker.tick() => {}
            }
            match rollout.cohorts_snapshot().await {
                Ok(snapshot) => {
                    for (_, desired) in snapshot {
                        let manifest = desired.manifest;
                        if announced.contains(&(manifest.generation, manifest.bundle_hash)) {
                            continue;
                        }
                        match handle
                            .announce(manifest.generation, manifest.bundle_hash)
                            .await
                        {
                            Ok(()) => {
                                debug!(
                                    generation = %manifest.generation,
                                    hash = %manifest.bundle_hash,
                                    "Control опубликовал P2P-объявление о бандле"
                                );
                                announced.insert((manifest.generation, manifest.bundle_hash));
                                if announced.len() > 256 {
                                    announced.clear();
                                }
                            }
                            Err(err) => {
                                warn!(error = %err, "не удалось опубликовать P2P-объявление Control");
                            }
                        }
                    }
                }
                Err(err) => warn!(error = %err, "ошибка чтения rollout snapshot для P2P"),
            }
        }
    })
}
