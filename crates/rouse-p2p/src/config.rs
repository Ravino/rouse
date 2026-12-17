//! Конфигурация P2P-узла offload бандлов.

use std::net::SocketAddr;
use std::time::Duration;

use thiserror::Error;

/// Ошибки валидации конфигурации P2P.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum P2pConfigError {
    /// Пустая distribution group или region.
    #[error("distribution_group и region не должны быть пустыми")]
    EmptyScope,
    /// Некорректный размер чанка.
    #[error("chunk_bytes ({0}) должен быть в диапазоне 4 KiB..=4 MiB")]
    InvalidChunkBytes(u32),
    /// Нулевые лимиты параллелизма или таймауты.
    #[error("лимиты inflight-чанков и таймауты P2P должны быть > 0")]
    ZeroLimits,
    /// Некорректный bootstrap-адрес multiaddr.
    #[error("некорректный bootstrap multiaddr {0:?}: {1}")]
    InvalidBootstrap(String, String),
    /// Повреждённый seed идентичности узла.
    #[error("identity_seed должен состоять из 32 байт")]
    InvalidIdentitySeed,
}

/// Максимальный размер одного чанка бандла (4 MiB).
pub const MAX_CHUNK_BYTES: u32 = 4 << 20;
/// Минимальный размер одного чанка бандла (4 KiB).
pub const MIN_CHUNK_BYTES: u32 = 4 << 10;

/// Параметры запуска P2P-узла.
#[derive(Debug, Clone)]
pub struct P2pConfig {
    /// Адрес прослушивания P2P TCP/TLS.
    pub listen: SocketAddr,
    /// Начальные bootstrap-пиры (multiaddr с `/p2p/<peer_id>`).
    pub bootstrap_peers: Vec<String>,
    /// Группа распространения (изоляция gossipsub-топика).
    pub distribution_group: String,
    /// Регион развёртывания (изоляция gossipsub-топика и scope чанков).
    pub region: String,
    /// Размер чанка при исходящих запросах и выдаче.
    pub chunk_bytes: u32,
    /// Максимум одновременных chunk-запросов на один fetch.
    pub max_inflight_chunks: usize,
    /// Максимум одновременных chunk-запросов к одному пиру.
    pub max_inflight_per_peer: usize,
    /// Максимум одновременных входящих чтений бандлов с диска для раздачи.
    pub max_inbound_concurrent: usize,
    /// Общий таймаут P2P fetch до перехода на HTTPS fallback.
    pub fetch_timeout: Duration,
    /// Таймаут одного request-response запроса.
    pub request_timeout: Duration,
    /// Максимальный размер staging-буфера сборки бандла в памяти.
    pub max_staging_bytes: usize,
    /// Порог ошибок пира до временной блокировки.
    pub peer_failure_threshold: u32,
    /// Длительность временной блокировки пира после превышения порога ошибок.
    pub peer_cooldown: Duration,
    /// Опциональный 32-байтный seed Ed25519 для стабильного PeerId.
    pub identity_seed: Option<[u8; 32]>,
}

impl Default for P2pConfig {
    fn default() -> Self {
        Self {
            listen: "127.0.0.1:13390".parse().expect("валидный SocketAddr"),
            bootstrap_peers: Vec::new(),
            distribution_group: "default".to_owned(),
            region: "default".to_owned(),
            chunk_bytes: 256 << 10,
            max_inflight_chunks: 8,
            max_inflight_per_peer: 2,
            max_inbound_concurrent: 32,
            fetch_timeout: Duration::from_secs(3),
            request_timeout: Duration::from_millis(1500),
            max_staging_bytes: 64 << 20,
            peer_failure_threshold: 3,
            peer_cooldown: Duration::from_secs(30),
            identity_seed: None,
        }
    }
}

impl P2pConfig {
    /// Валидирует лимиты и bootstrap-адреса до открытия сетевых сокетов.
    pub fn validate(&self) -> Result<(), P2pConfigError> {
        if self.distribution_group.trim().is_empty() || self.region.trim().is_empty() {
            return Err(P2pConfigError::EmptyScope);
        }
        if !(MIN_CHUNK_BYTES..=MAX_CHUNK_BYTES).contains(&self.chunk_bytes) {
            return Err(P2pConfigError::InvalidChunkBytes(self.chunk_bytes));
        }
        if self.max_inflight_chunks == 0
            || self.max_inflight_per_peer == 0
            || self.max_inbound_concurrent == 0
            || self.fetch_timeout.is_zero()
            || self.request_timeout.is_zero()
            || self.max_staging_bytes == 0
            || self.peer_failure_threshold == 0
        {
            return Err(P2pConfigError::ZeroLimits);
        }
        for addr in &self.bootstrap_peers {
            addr.parse::<libp2p::Multiaddr>()
                .map_err(|err| P2pConfigError::InvalidBootstrap(addr.clone(), err.to_string()))?;
        }
        if self.identity_seed.is_some_and(|seed| seed == [0u8; 32]) {
            return Err(P2pConfigError::InvalidIdentitySeed);
        }
        Ok(())
    }

    /// Имя приватного gossipsub-топика для distribution group и региона.
    pub fn topic_name(&self) -> String {
        format!(
            "rouse/bundle/v1/{}/{}",
            self.distribution_group, self.region
        )
    }

    /// Проверяет, что суммарный параллелизм fetch ограничен разумным пределом.
    pub(crate) fn effective_inflight(&self) -> usize {
        self.max_inflight_chunks.min(256)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validates_limits_and_isolates_topic_by_group_and_region() {
        let mut cfg = P2pConfig::default();
        assert_eq!(cfg.validate(), Ok(()));
        assert_ne!(
            cfg.topic_name(),
            P2pConfig {
                region: "us-1".into(),
                ..cfg.clone()
            }
            .topic_name()
        );

        cfg.chunk_bytes = MIN_CHUNK_BYTES - 1;
        assert!(matches!(
            cfg.validate(),
            Err(P2pConfigError::InvalidChunkBytes(_))
        ));
        cfg.chunk_bytes = MAX_CHUNK_BYTES + 1;
        assert!(matches!(
            cfg.validate(),
            Err(P2pConfigError::InvalidChunkBytes(_))
        ));

        let mut cfg = P2pConfig {
            max_inflight_per_peer: 0,
            ..P2pConfig::default()
        };
        assert_eq!(cfg.validate(), Err(P2pConfigError::ZeroLimits));
        cfg.max_inflight_per_peer = 1;
        cfg.identity_seed = Some([0u8; 32]);
        assert_eq!(cfg.validate(), Err(P2pConfigError::InvalidIdentitySeed));
        cfg.identity_seed = Some([7u8; 32]);
        assert_eq!(cfg.validate(), Ok(()));
        cfg.region = "  ".into();
        assert_eq!(cfg.validate(), Err(P2pConfigError::EmptyScope));
    }
}
