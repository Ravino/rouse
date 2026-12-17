//! Конечный автомат скачивания и проверки canonical-бандла по чанкам.

use std::collections::{HashMap, HashSet};

use bytes::{Bytes, BytesMut};
use libp2p::PeerId;
use libp2p::request_response::OutboundRequestId;
use rouse_core::{BundleHash, MAX_CANONICAL_BUNDLE_BYTES};
use rouse_proto::p2p::{ChunkRequest, ChunkResponse};
use tokio::sync::oneshot;
use tokio::time::Instant;

use crate::config::P2pConfig;
use crate::error::P2pError;

const MAX_CHUNKS_PER_BUNDLE: usize = 65_536;
const MAX_CHUNK_ATTEMPTS: u32 = 3;

/// Ошибка проверки чанка: фатальная для сессии или специфичная для пира.
#[derive(Debug)]
pub(crate) enum ChunkValidationError {
    /// Нарушены глобальные инварианты размера бандла; повтор у других пиров бессмыслен.
    Fatal(String),
    /// Некорректный ответ конкретного пира; можно повторить запрос у другого пира.
    Peer(String),
}

impl ChunkValidationError {
    pub(crate) fn into_reason(self) -> String {
        match self {
            Self::Fatal(reason) | Self::Peer(reason) => reason,
        }
    }
}

/// Параметры отправленного chunk-запроса.
#[derive(Debug, Clone, Copy)]
pub(crate) struct PendingChunk {
    /// Идентификатор сессии скачивания.
    pub session_id: u64,
    /// Индекс чанка в staging-буфере.
    pub chunk_idx: usize,
    /// Пир, которому отправлен запрос.
    pub peer: PeerId,
    /// Запрошенное смещение.
    pub offset: u64,
    /// Запрошенная длина.
    pub length: u32,
}

/// Состояние одной операции `fetch(expected_hash, max_bytes)`.
pub(crate) struct FetchSession {
    /// Ожидаемый BLAKE3-хеш canonical-бандла.
    pub hash: BundleHash,
    /// Общий дедлайн операции.
    pub deadline: Instant,
    /// Эффективный лимит размера (`min(max_bytes, max_staging_bytes, 64 MiB)`).
    pub limit: u64,
    /// Размер чанка в байтах.
    pub chunk_bytes: u32,
    /// Максимум одновременных запросов на сессию.
    pub max_inflight: usize,
    /// Максимум одновременных запросов к одному пиру.
    pub max_per_peer: usize,
    /// Полный размер бандла (узнаётся из первого валидного ответа).
    pub total_bytes: Option<u64>,
    /// Буфер чанков (`None`, пока чанк не получен и не проверен).
    pub chunks: Vec<Option<Bytes>>,
    /// Активные запросы по индексу чанка.
    pub inflight: HashMap<usize, OutboundRequestId>,
    /// Число неудачных попыток по каждому чанку.
    pub attempts: Vec<u32>,
    /// Суммарное число ошибочных ответов в сессии (защита от повторных невалидных заголовков).
    pub total_errors: u32,
    /// Суммарное число полученных и проверенных байтов.
    pub received_bytes: u64,
    /// Пиры, участвовавшие в скачивании (для учёта ошибки финального хеша).
    pub peers_used: HashSet<PeerId>,
    /// Пиры, исключённые из текущей сессии (нет данных, таймаут или повреждённый ответ).
    pub excluded_peers: HashSet<PeerId>,
    /// Канал возврата результата вызывающему коду.
    pub reply: oneshot::Sender<Result<Bytes, P2pError>>,
}

impl FetchSession {
    /// Создаёт сессию скачивания с проверкой входных лимитов.
    pub(crate) fn new(
        hash: BundleHash,
        max_bytes: u64,
        config: &P2pConfig,
        reply: oneshot::Sender<Result<Bytes, P2pError>>,
        now: Instant,
    ) -> Result<Self, P2pError> {
        if hash == BundleHash::ZERO {
            return Err(P2pError::FetchFailed {
                hash,
                reason: "нулевой bundle_hash".to_owned(),
            });
        }
        let limit = max_bytes
            .min(config.max_staging_bytes as u64)
            .min(MAX_CANONICAL_BUNDLE_BYTES as u64);
        if max_bytes == 0 || limit == 0 {
            return Err(P2pError::BundleTooLarge { actual: 1, limit });
        }
        Ok(Self {
            hash,
            deadline: now + config.fetch_timeout,
            limit,
            chunk_bytes: config.chunk_bytes,
            max_inflight: config.effective_inflight(),
            max_per_peer: config.max_inflight_per_peer,
            total_bytes: None,
            chunks: Vec::new(),
            inflight: HashMap::new(),
            attempts: Vec::new(),
            total_errors: 0,
            received_bytes: 0,
            peers_used: HashSet::new(),
            excluded_peers: HashSet::new(),
            reply,
        })
    }

    /// Инициализирует ограниченный staging-буфер по `total_bytes` из первого ответа.
    pub(crate) fn ensure_capacity(&mut self, total_bytes: u64) -> Result<(), String> {
        if let Some(known) = self.total_bytes {
            if known != total_bytes {
                return Err(format!(
                    "total_bytes изменился в ходе скачивания: {known} -> {total_bytes}"
                ));
            }
            return Ok(());
        }
        if total_bytes == 0 {
            return Err("пустой canonical bundle".to_owned());
        }
        if total_bytes > self.limit {
            return Err(format!(
                "размер бандла {total_bytes} превысил лимит {}",
                self.limit
            ));
        }
        let num_chunks = usize::try_from(total_bytes.div_ceil(u64::from(self.chunk_bytes)))
            .map_err(|_| "число чанков не помещается в usize".to_owned())?;
        if num_chunks == 0 || num_chunks > MAX_CHUNKS_PER_BUNDLE {
            return Err(format!("недопустимое число чанков {num_chunks}"));
        }
        self.total_bytes = Some(total_bytes);
        self.chunks = vec![None; num_chunks];
        self.attempts = vec![0; num_chunks];
        Ok(())
    }

    /// Проверяет диапазон, выравнивание, EOF и BLAKE3 чанка перед записью в staging-буфер.
    ///
    /// Возвращает индекс чанка. Повторный ответ на уже сохранённый чанк игнорируется.
    pub(crate) fn validate_chunk(
        &mut self,
        pending: &PendingChunk,
        response: &ChunkResponse,
    ) -> Result<Option<usize>, ChunkValidationError> {
        if response.offset != pending.offset {
            return Err(ChunkValidationError::Peer(format!(
                "смещение ответа {} не совпадает с запросом {}",
                response.offset, pending.offset
            )));
        }
        self.ensure_capacity(response.total_bytes)
            .map_err(ChunkValidationError::Fatal)?;
        let total = self.total_bytes.unwrap_or(0);
        let data_len = response.data.len() as u64;
        if data_len == 0 || data_len > u64::from(pending.length) {
            return Err(ChunkValidationError::Peer(format!(
                "недопустимый размер чанка {data_len} при запросе {}",
                pending.length
            )));
        }
        let end = response
            .offset
            .checked_add(data_len)
            .ok_or_else(|| ChunkValidationError::Peer("переполнение смещения чанка".to_owned()))?;
        if end > total {
            return Err(ChunkValidationError::Peer(format!(
                "чанк выходит за границы бандла ({end} > {total})"
            )));
        }
        let expected_eof = end == total;
        if response.eof != expected_eof {
            return Err(ChunkValidationError::Peer(format!(
                "некорректный флаг eof={} при end={end}, total={total}",
                response.eof
            )));
        }
        if !expected_eof && data_len != u64::from(pending.length) {
            return Err(ChunkValidationError::Peer(format!(
                "нефинальный чанк укорочен ({data_len} < {})",
                pending.length
            )));
        }
        if !response.offset.is_multiple_of(u64::from(self.chunk_bytes)) {
            return Err(ChunkValidationError::Peer(format!(
                "смещение чанка {} не выровнено по {}",
                response.offset, self.chunk_bytes
            )));
        }
        let idx = usize::try_from(response.offset / u64::from(self.chunk_bytes)).map_err(|_| {
            ChunkValidationError::Peer("индекс чанка не помещается в usize".to_owned())
        })?;
        if idx != pending.chunk_idx {
            return Err(ChunkValidationError::Peer(format!(
                "индекс чанка {idx} не совпадает с ожидаемым {}",
                pending.chunk_idx
            )));
        }
        let slot = self
            .chunks
            .get_mut(idx)
            .ok_or_else(|| ChunkValidationError::Peer(format!("индекс чанка {idx} вне буфера")))?;
        if slot.is_some() {
            return Ok(None);
        }
        response
            .verify_chunk()
            .map_err(|err| ChunkValidationError::Peer(err.to_string()))?;
        *slot = Some(response.data.clone());
        self.received_bytes = self.received_bytes.saturating_add(data_len);
        Ok(Some(idx))
    }

    /// Возвращает `true`, когда все чанки собраны.
    pub(crate) fn is_complete(&self) -> bool {
        self.total_bytes.is_some()
            && self.received_bytes == self.total_bytes.unwrap_or(u64::MAX)
            && !self.chunks.is_empty()
            && self.chunks.iter().all(Option::is_some)
    }

    /// Склеивает чанки и проверяет итоговый BLAKE3-хеш до возврата вызывающему коду.
    pub(crate) fn assemble(&self) -> Result<Bytes, P2pError> {
        let total =
            usize::try_from(self.total_bytes.unwrap_or(0)).map_err(|_| P2pError::FetchFailed {
                hash: self.hash,
                reason: "размер бандла не помещается в usize".to_owned(),
            })?;
        let mut buf = BytesMut::with_capacity(total);
        for slot in &self.chunks {
            let chunk = slot.as_ref().ok_or_else(|| P2pError::FetchFailed {
                hash: self.hash,
                reason: "бандл собран не полностью".to_owned(),
            })?;
            buf.extend_from_slice(chunk);
        }
        let bytes = buf.freeze();
        let actual = BundleHash::compute(&bytes);
        if actual != self.hash {
            return Err(P2pError::HashMismatch {
                expected: self.hash,
                actual,
            });
        }
        Ok(bytes)
    }

    /// Регистрирует жёсткую ошибку чанка (таймаут, сбой транспорта или повреждение ответа).
    ///
    /// «Мягкие» промахи пира без данных (`ConnectionClosed` / EOF) сюда не попадают:
    /// такой пир просто исключается из кандидатов текущей сессии. Бюджет жёстких ошибок
    /// масштабируется от числа задействованных пиров, чтобы пустые или сбойные соседи
    /// не прерывали сессию при наличии здорового источника.
    pub(crate) fn note_hard_error(&mut self, idx: usize) -> Result<(), P2pError> {
        self.total_errors = self.total_errors.saturating_add(1);
        let budget =
            8u32.saturating_add(u32::try_from(self.peers_used.len() / 2).unwrap_or(u32::MAX));
        if self.total_errors > budget {
            return Err(P2pError::FetchFailed {
                hash: self.hash,
                reason: "слишком много ошибочных ответов от P2P-пиров".to_owned(),
            });
        }
        if let Some(attempts) = self.attempts.get_mut(idx) {
            *attempts = attempts.saturating_add(1);
            if *attempts > MAX_CHUNK_ATTEMPTS {
                return Err(P2pError::FetchFailed {
                    hash: self.hash,
                    reason: format!(
                        "чанк #{idx} не удалось получить за {MAX_CHUNK_ATTEMPTS} попытки"
                    ),
                });
            }
        }
        Ok(())
    }

    /// Строит запрос для чанка по его индексу.
    pub(crate) fn request_for(&self, idx: usize) -> Option<ChunkRequest> {
        let total = self.total_bytes.unwrap_or(u64::from(self.chunk_bytes));
        let offset = (idx as u64).checked_mul(u64::from(self.chunk_bytes))?;
        if offset >= total && self.total_bytes.is_some() {
            return None;
        }
        let remaining = total.saturating_sub(offset);
        let length = u32::try_from(remaining.min(u64::from(self.chunk_bytes))).ok()?;
        ChunkRequest::new(self.hash, offset, length).ok()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::P2pConfig;

    fn session() -> (FetchSession, oneshot::Receiver<Result<Bytes, P2pError>>) {
        let (tx, rx) = oneshot::channel();
        let cfg = P2pConfig {
            chunk_bytes: 4096,
            ..P2pConfig::default()
        };
        let s = FetchSession::new(BundleHash::compute(b"test"), 8192, &cfg, tx, Instant::now())
            .unwrap();
        (s, rx)
    }

    #[test]
    fn rejects_malicious_total_size_before_allocation() {
        let (mut s, _rx) = session();
        let pending = PendingChunk {
            session_id: 1,
            chunk_idx: 0,
            peer: PeerId::random(),
            offset: 0,
            length: 4096,
        };
        let resp = ChunkResponse::new(0, Bytes::from(vec![1u8; 4096]), 64 << 20, false);
        assert!(s.validate_chunk(&pending, &resp).is_err());
        assert!(s.chunks.is_empty());
    }

    #[test]
    fn detects_eof_and_corruption_violations() {
        let (mut s, _rx) = session();
        let pending = PendingChunk {
            session_id: 1,
            chunk_idx: 0,
            peer: PeerId::random(),
            offset: 0,
            length: 4096,
        };
        let mut resp = ChunkResponse::new(0, Bytes::from(vec![1u8; 100]), 100, false);
        assert!(s.validate_chunk(&pending, &resp).is_err());
        resp.eof = true;
        resp.chunk_blake3 = BundleHash::compute(b"wrong");
        assert!(s.validate_chunk(&pending, &resp).is_err());
        resp.chunk_blake3 = BundleHash::compute(&resp.data);
        assert_eq!(s.validate_chunk(&pending, &resp).unwrap(), Some(0));
        assert!(s.is_complete());
    }

    #[test]
    fn short_non_final_chunk_rejected() {
        let (mut s, _rx) = session();
        let pending = PendingChunk {
            session_id: 1,
            chunk_idx: 0,
            peer: PeerId::random(),
            offset: 0,
            length: 4096,
        };
        let resp = ChunkResponse::new(0, Bytes::from(vec![1u8; 100]), 8192, false);
        assert!(s.validate_chunk(&pending, &resp).is_err());
    }
}
