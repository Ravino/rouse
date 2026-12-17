//! Типы ошибок P2P offload бандлов.

use rouse_core::BundleHash;
use thiserror::Error;

use crate::config::P2pConfigError;

/// Ошибки запуска и работы P2P-узла.
#[derive(Debug, Error)]
pub enum P2pError {
    /// Ошибка конфигурации.
    #[error(transparent)]
    Config(#[from] P2pConfigError),
    /// Ошибка сборки транспорта или Swarm.
    #[error("ошибка инициализации libp2p: {0}")]
    Build(String),
    /// Ошибка сетевого цикла Swarm.
    #[error("ошибка сетевого цикла P2P: {0}")]
    Swarm(String),
    /// P2P-узел остановлен.
    #[error("P2P-узел остановлен")]
    Stopped,
    /// Нет доступных (не заблокированных) P2P-пиров.
    #[error("нет доступных P2P-пиров для скачивания бандла {0}")]
    NoPeers(BundleHash),
    /// Превышен общий таймаут P2P fetch.
    #[error("таймаут P2P скачивания бандла {0}")]
    Timeout(BundleHash),
    /// Все пиры вернули ошибки или повреждённые чанки.
    #[error("не удалось скачать бандл {hash}: {reason}")]
    FetchFailed {
        /// Запрашиваемый хеш бандла.
        hash: BundleHash,
        /// Причина отказа.
        reason: String,
    },
    /// Размер бандла превысил допустимый лимит.
    #[error("размер бандла {actual} превысил лимит {limit}")]
    BundleTooLarge {
        /// Фактический размер.
        actual: u64,
        /// Максимально допустимый размер.
        limit: u64,
    },
    /// Итоговый BLAKE3 собранного бандла не совпал с ожидаемым.
    #[error("хеш собранного бандла не совпал: ожидался {expected}, получен {actual}")]
    HashMismatch {
        /// Ожидаемый хеш из доверенного manifest.
        expected: BundleHash,
        /// Вычисленный хеш собранных байтов.
        actual: BundleHash,
    },
}

impl P2pError {
    pub(crate) fn from_wire(err: rouse_proto::p2p::P2pWireError) -> Self {
        Self::Swarm(err.to_string())
    }
}
