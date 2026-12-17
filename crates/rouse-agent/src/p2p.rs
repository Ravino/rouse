//! P2P offload бандлов конфигурации для Rouse Agent (фича `p2p`).
//!
//! [`P2pBundleFetcher`] выполняет ограниченный по времени fetch проверенных чанков
//! у P2P-пиров, а при таймауте, отсутствии пиров или ошибке целостности обязательно
//! переключается на доверенный HTTPS/NATS источник (`origin`). Доверенный manifest
//! по-прежнему поступает только через существующий Control watch.

use std::time::Duration;

use bytes::Bytes;
use rouse_core::{BundleHash, MAX_CANONICAL_BUNDLE_BYTES};
use rouse_p2p::{BundleSource, ChunkSlice, P2pError, P2pHandle};
use tracing::{debug, warn};

use crate::config::{BundleFetcher, ConfigError, verify_bundle_bytes};
use crate::control::DiskBundleCache;
use crate::telemetry::{P2pMissReason, Telemetry};

impl BundleSource for DiskBundleCache {
    async fn read_chunk(
        &self,
        hash: BundleHash,
        offset: u64,
        length: u32,
    ) -> Result<Option<ChunkSlice>, String> {
        let cache = self.clone();
        tokio::task::spawn_blocking(move || {
            cache
                .p2p_cache()
                .read_chunk(cache.blobs_dir(), hash, offset, length)
        })
        .await
        .map_err(|err| format!("join read_chunk: {err}"))?
    }
}

/// Обёртка над доверенным `BundleFetcher` с опциональным P2P offload.
///
/// Порядок скачивания: P2P fetch с таймаутом `p2p_timeout` → обязательный HTTPS/NATS
/// fallback → `verify_bundle_bytes`. P2P-объявления никогда не инициируют fetch
/// или активацию без команды `ConfigManager` по доверенному manifest.
#[derive(Debug)]
pub struct P2pBundleFetcher<O: BundleFetcher> {
    origin: O,
    p2p: P2pHandle,
    p2p_timeout: Duration,
    telemetry: Option<Telemetry>,
}

impl<O: BundleFetcher> P2pBundleFetcher<O> {
    /// Создаёт fetcher с доверенным `origin` и таймаутом P2P-попытки.
    pub fn new(origin: O, p2p: P2pHandle, p2p_timeout: Duration) -> Result<Self, ConfigError> {
        if p2p_timeout.is_zero() {
            return Err(ConfigError::Parse(
                "p2p.fetch_timeout_ms должен быть > 0".to_owned(),
            ));
        }
        Ok(Self {
            origin,
            p2p,
            p2p_timeout,
            telemetry: None,
        })
    }

    /// Подключает реестр метрик агента (additive builder).
    pub fn with_telemetry(mut self, telemetry: Telemetry) -> Self {
        self.telemetry = Some(telemetry);
        self
    }

    /// Возвращает доступ к доверенному origin-fetcher.
    pub fn origin(&self) -> &O {
        &self.origin
    }
}

/// Сопоставляет ошибку P2P fetch фиксированной низкокардинальной причине fallback.
fn miss_reason(err: &P2pError) -> P2pMissReason {
    match err {
        P2pError::NoPeers(_) => P2pMissReason::NoPeers,
        P2pError::Timeout(_) => P2pMissReason::Timeout,
        P2pError::BundleTooLarge { .. } => P2pMissReason::Limit,
        P2pError::HashMismatch { .. } => P2pMissReason::Integrity,
        P2pError::Config(_)
        | P2pError::Build(_)
        | P2pError::Swarm(_)
        | P2pError::Stopped
        | P2pError::FetchFailed { .. } => P2pMissReason::Transport,
    }
}

impl<O: BundleFetcher> BundleFetcher for P2pBundleFetcher<O> {
    async fn fetch(&self, expected_hash: BundleHash, max_bytes: u64) -> Result<Bytes, ConfigError> {
        let limit = max_bytes.min(MAX_CANONICAL_BUNDLE_BYTES as u64);
        if limit == 0 {
            return Err(ConfigError::BundleTooLarge { actual: 1, limit });
        }

        let attempt =
            tokio::time::timeout(self.p2p_timeout, self.p2p.fetch(expected_hash, limit)).await;
        let reason = match attempt {
            Ok(Ok(bytes)) => match verify_bundle_bytes(&bytes, expected_hash, limit) {
                Ok(()) => {
                    debug!(hash = %expected_hash, bytes = bytes.len(), "бандл получен через P2P");
                    if let Some(telemetry) = &self.telemetry {
                        telemetry.record_p2p_peer_hit(bytes.len() as u64);
                    }
                    return Ok(bytes);
                }
                Err(err) => {
                    warn!(hash = %expected_hash, error = %err, "P2P-бандл не прошёл проверку, переходим на origin");
                    P2pMissReason::Integrity
                }
            },
            Ok(Err(err)) => {
                let reason = miss_reason(&err);
                debug!(hash = %expected_hash, error = %err, "P2P fetch завершился ошибкой, переходим на origin");
                reason
            }
            Err(_) => {
                warn!(hash = %expected_hash, timeout = ?self.p2p_timeout, "таймаут P2P fetch, переходим на origin");
                P2pMissReason::Timeout
            }
        };

        // Ровно один miss на каждый переход к origin, независимо от числа опрошенных пиров.
        if let Some(telemetry) = &self.telemetry {
            telemetry.inc_p2p_cache_miss(reason);
        }
        let bytes = match self.origin.fetch(expected_hash, limit).await {
            Ok(bytes) => bytes,
            Err(err) => {
                if let Some(telemetry) = &self.telemetry {
                    telemetry.inc_p2p_origin_fetch_error();
                }
                return Err(err);
            }
        };
        if let Err(err) = verify_bundle_bytes(&bytes, expected_hash, limit) {
            if let Some(telemetry) = &self.telemetry {
                telemetry.inc_p2p_origin_fetch_error();
            }
            return Err(err);
        }
        if let Some(telemetry) = &self.telemetry {
            telemetry.add_p2p_origin_bytes(bytes.len() as u64);
        }
        Ok(bytes)
    }
}
