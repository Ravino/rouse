//! Учёт P2P-пиров: соединения, объявления, квоты параллелизма и локальный failure score.

use std::collections::HashMap;
use std::time::Duration;

use libp2p::PeerId;
use rouse_core::{BundleHash, Generation};
use tokio::time::Instant;

/// Максимальное число одновременно отслеживаемых записей о пирах.
pub(crate) const MAX_TRACKED_PEERS: usize = 512;
/// Максимальное число одновременно подключённых пиров (защита от churn-флуда входящими соединениями).
pub(crate) const MAX_ESTABLISHED_CONNECTIONS: usize = 64;
/// Время хранения отключённого пира без активных запросов до вытеснения.
pub(crate) const DISCONNECTED_TTL: Duration = Duration::from_secs(120);

#[derive(Debug)]
struct PeerState {
    established: u32,
    failures: u32,
    quarantined_until: Option<Instant>,
    outbound_inflight: usize,
    inbound_inflight: usize,
    announced: HashMap<BundleHash, Generation>,
    last_seen: Instant,
    disconnected_at: Option<Instant>,
}

impl PeerState {
    fn new(now: Instant) -> Self {
        Self {
            established: 0,
            failures: 0,
            quarantined_until: None,
            outbound_inflight: 0,
            inbound_inflight: 0,
            announced: HashMap::new(),
            last_seen: now,
            disconnected_at: Some(now),
        }
    }

    /// Запись нельзя вытеснять, пока живо хотя бы одно соединение или есть активные запросы.
    fn is_evictable(&self) -> bool {
        self.established == 0 && self.outbound_inflight == 0 && self.inbound_inflight == 0
    }

    fn is_expired(&self, now: Instant) -> bool {
        self.is_evictable()
            && self
                .disconnected_at
                .is_some_and(|at| now.duration_since(at) >= DISCONNECTED_TTL)
    }
}

/// Внутренний реестр состояния пиров региона.
#[derive(Debug, Default)]
pub(crate) struct PeerTracker {
    peers: HashMap<PeerId, PeerState>,
    connected_count: usize,
}

impl PeerTracker {
    /// Регистрирует открытое соединение.
    ///
    /// Возвращает `false`, если превышен лимит одновременных подключений или размер реестра
    /// (вызывающий код обязан закрыть соединение). Учитывает множественные соединения к одному пиру.
    pub(crate) fn on_connected(
        &mut self,
        peer: PeerId,
        num_established: u32,
        now: Instant,
    ) -> bool {
        let num_established = num_established.max(1);
        if let Some(state) = self.peers.get_mut(&peer)
            && state.established > 0
        {
            state.established = num_established;
            state.last_seen = now;
            return true;
        }
        if self.connected_count >= MAX_ESTABLISHED_CONNECTIONS {
            return false;
        }
        self.make_room(now);
        if self.peers.len() >= MAX_TRACKED_PEERS {
            return false;
        }
        let state = self
            .peers
            .entry(peer)
            .or_insert_with(|| PeerState::new(now));
        state.established = num_established;
        state.disconnected_at = None;
        state.last_seen = now;
        self.connected_count += 1;
        true
    }

    /// Обрабатывает закрытие соединения.
    ///
    /// Пир считается отключённым только когда `remaining_established == 0`.
    /// Счётчики `outbound_inflight` / `inbound_inflight` не обнуляются: живые запросы
    /// продолжают удерживать квоту до своего завершения или таймаута.
    pub(crate) fn on_disconnected(
        &mut self,
        peer: PeerId,
        remaining_established: u32,
        now: Instant,
    ) {
        let Some(state) = self.peers.get_mut(&peer) else {
            return;
        };
        state.last_seen = now;
        if remaining_established > 0 {
            state.established = remaining_established;
            return;
        }
        if state.established > 0 {
            state.established = 0;
            state.disconnected_at = Some(now);
            self.connected_count = self.connected_count.saturating_sub(1);
        }
    }

    /// Вытесняет отключённые записи по TTL и (при переполнении) по LRU.
    /// Пиры с активными соединениями или in-flight запросами никогда не вытесняются.
    pub(crate) fn evict_expired(&mut self, now: Instant) {
        self.peers.retain(|_, state| !state.is_expired(now));
    }

    /// Освобождает место в реестре перед добавлением нового пира.
    fn make_room(&mut self, now: Instant) {
        if self.peers.len() < MAX_TRACKED_PEERS {
            return;
        }
        self.evict_expired(now);
        while self.peers.len() >= MAX_TRACKED_PEERS {
            let victim = self
                .peers
                .iter()
                .filter(|(_, state)| state.is_evictable())
                .min_by_key(|(_, state)| state.last_seen)
                .map(|(&peer, _)| peer);
            let Some(victim) = victim else {
                break;
            };
            self.peers.remove(&victim);
        }
    }

    fn touch_or_insert(&mut self, peer: PeerId, now: Instant) -> Option<&mut PeerState> {
        if !self.peers.contains_key(&peer) {
            self.make_room(now);
            if self.peers.len() >= MAX_TRACKED_PEERS {
                return None;
            }
        }
        let state = self
            .peers
            .entry(peer)
            .or_insert_with(|| PeerState::new(now));
        state.last_seen = now;
        Some(state)
    }

    pub(crate) fn on_announcement(
        &mut self,
        peer: PeerId,
        generation: Generation,
        hash: BundleHash,
        now: Instant,
    ) {
        let Some(state) = self.touch_or_insert(peer, now) else {
            return;
        };
        state.announced.insert(hash, generation);
        // Храним только последние 16 объявленных бандлов на пира, чтобы не раздувать память.
        if state.announced.len() > 16 {
            let oldest = state
                .announced
                .iter()
                .min_by_key(|(_, generation)| generation.0)
                .map(|(h, _)| *h);
            if let Some(oldest) = oldest {
                state.announced.remove(&oldest);
            }
        }
    }

    pub(crate) fn is_available(&self, peer: PeerId, now: Instant) -> bool {
        self.peers.get(&peer).is_some_and(|s| {
            s.established > 0 && !s.quarantined_until.is_some_and(|until| until > now)
        })
    }

    /// Возвращает кандидатов для скачивания: сначала пиры, объявившие этот бандл.
    pub(crate) fn candidates(&self, hash: BundleHash, now: Instant) -> Vec<PeerId> {
        let mut preferred = Vec::new();
        let mut fallback = Vec::new();
        for (&peer, state) in &self.peers {
            if state.established == 0 || state.quarantined_until.is_some_and(|until| until > now) {
                continue;
            }
            if state.announced.contains_key(&hash) {
                preferred.push(peer);
            } else {
                fallback.push(peer);
            }
        }
        preferred.extend(fallback);
        preferred
    }

    pub(crate) fn try_acquire_outbound(&mut self, peer: PeerId, limit: usize) -> bool {
        let Some(state) = self.peers.get_mut(&peer) else {
            return false;
        };
        if state.established == 0 || state.outbound_inflight >= limit {
            return false;
        }
        state.outbound_inflight += 1;
        state.last_seen = Instant::now();
        true
    }

    pub(crate) fn release_outbound(&mut self, peer: PeerId) {
        if let Some(state) = self.peers.get_mut(&peer) {
            state.outbound_inflight = state.outbound_inflight.saturating_sub(1);
        }
    }

    pub(crate) fn try_acquire_inbound(&mut self, peer: PeerId, limit: usize) -> bool {
        let Some(state) = self.peers.get_mut(&peer) else {
            return false;
        };
        if state.established == 0 || state.inbound_inflight >= limit {
            return false;
        }
        state.inbound_inflight += 1;
        state.last_seen = Instant::now();
        true
    }

    pub(crate) fn release_inbound(&mut self, peer: PeerId) {
        if let Some(state) = self.peers.get_mut(&peer) {
            state.inbound_inflight = state.inbound_inflight.saturating_sub(1);
        }
    }

    pub(crate) fn record_failure(
        &mut self,
        peer: PeerId,
        threshold: u32,
        cooldown: Duration,
        now: Instant,
    ) {
        let Some(state) = self.touch_or_insert(peer, now) else {
            return;
        };
        state.failures = state.failures.saturating_add(1);
        if state.failures >= threshold {
            state.quarantined_until = Some(now + cooldown);
            state.failures = 0;
        }
    }

    pub(crate) fn record_success(&mut self, peer: PeerId) {
        if let Some(state) = self.peers.get_mut(&peer) {
            state.failures = 0;
            state.last_seen = Instant::now();
        }
    }

    #[cfg(test)]
    fn len(&self) -> usize {
        self.peers.len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn failure_threshold_quarantines_and_success_resets() {
        let mut tracker = PeerTracker::default();
        let p1 = PeerId::random();
        let p2 = PeerId::random();
        let hash = BundleHash::compute(b"v1");
        let now = Instant::now();
        assert!(tracker.on_connected(p1, 1, now));
        assert!(tracker.on_connected(p2, 1, now));
        tracker.on_announcement(p1, Generation(2), hash, now);
        assert_eq!(tracker.candidates(hash, now), vec![p1, p2]);

        tracker.record_failure(p1, 2, Duration::from_secs(30), now);
        assert!(tracker.is_available(p1, now));
        tracker.record_failure(p1, 2, Duration::from_secs(30), now);
        assert!(!tracker.is_available(p1, now));
        assert_eq!(tracker.candidates(hash, now), vec![p2]);
        assert!(tracker.is_available(p1, now + Duration::from_secs(31)));
    }

    #[test]
    fn unique_peer_churn_keeps_tracker_and_connections_bounded() {
        let mut tracker = PeerTracker::default();
        let now = Instant::now();
        let mut simultaneous = 0usize;
        for _ in 0..(MAX_ESTABLISHED_CONNECTIONS + 10) {
            if tracker.on_connected(PeerId::random(), 1, now) {
                simultaneous += 1;
            }
        }
        assert_eq!(simultaneous, MAX_ESTABLISHED_CONNECTIONS);
        assert_eq!(tracker.connected_count, MAX_ESTABLISHED_CONNECTIONS);

        let mut tracker = PeerTracker::default();
        for idx in 0..(MAX_TRACKED_PEERS * 6) {
            let peer = PeerId::random();
            assert!(tracker.on_connected(peer, 1, now));
            tracker.on_announcement(peer, Generation(1), BundleHash::compute(&[idx as u8]), now);
            tracker.on_disconnected(peer, 0, now);
        }
        assert_eq!(tracker.connected_count, 0);
        assert!(tracker.len() <= MAX_TRACKED_PEERS);
    }

    #[test]
    fn eviction_spares_connected_and_inflight_peers() {
        let mut tracker = PeerTracker::default();
        let now = Instant::now();
        for _ in 0..MAX_TRACKED_PEERS {
            let peer = PeerId::random();
            tracker.on_connected(peer, 1, now);
            tracker.on_disconnected(peer, 0, now);
        }
        let busy = PeerId::random();
        let active = PeerId::random();
        tracker.on_disconnected(busy, 0, now - DISCONNECTED_TTL - Duration::from_secs(1));
        assert!(tracker.on_connected(busy, 1, now - DISCONNECTED_TTL - Duration::from_secs(1)));
        assert!(tracker.try_acquire_outbound(busy, 2));
        tracker.on_disconnected(busy, 0, now - DISCONNECTED_TTL - Duration::from_secs(1));
        assert!(tracker.on_connected(active, 1, now));

        let later = now + DISCONNECTED_TTL + Duration::from_secs(2);
        tracker.evict_expired(later);
        assert!(tracker.peers.contains_key(&busy));
        assert!(tracker.peers.contains_key(&active));

        tracker.release_outbound(busy);
        tracker.evict_expired(later);
        assert!(!tracker.peers.contains_key(&busy));
        assert!(tracker.peers.contains_key(&active));
    }

    #[test]
    fn multiple_connections_and_reconnect_preserve_live_inflight_counters() {
        let mut tracker = PeerTracker::default();
        let peer = PeerId::random();
        let now = Instant::now();
        assert!(tracker.on_connected(peer, 2, now));
        assert!(tracker.try_acquire_outbound(peer, 1));

        // Закрылось одно из двух соединений: пир остаётся доступным, а in-flight запрос жив.
        tracker.on_disconnected(peer, 1, now);
        assert!(tracker.is_available(peer, now));
        assert!(!tracker.try_acquire_outbound(peer, 1));

        // Реконнект не должен обнулять счётчик ещё не завершённого запроса.
        assert!(tracker.on_connected(peer, 2, now));
        assert!(!tracker.try_acquire_outbound(peer, 1));
        tracker.release_outbound(peer);
        assert!(tracker.try_acquire_outbound(peer, 1));
    }
}
