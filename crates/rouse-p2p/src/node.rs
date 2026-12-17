//! P2P-узел: сборка libp2p Swarm, gossipsub announcements и chunk request-response.

use std::collections::HashMap;
use std::net::IpAddr;
use std::sync::Arc;

use bytes::Bytes;
use futures_util::StreamExt;
use libp2p::core::multiaddr::Protocol;
use libp2p::gossipsub::{self, MessageAuthenticity, ValidationMode};
use libp2p::identify;
use libp2p::identity::{Keypair, ed25519};
use libp2p::request_response::{self, OutboundRequestId};
use libp2p::swarm::{NetworkBehaviour, Swarm, SwarmEvent};
use libp2p::{Multiaddr, PeerId, SwarmBuilder};
use rouse_core::{BundleHash, Generation};
use tokio::sync::{Semaphore, mpsc, oneshot, watch};
use tokio::time::{Instant, interval};
use tokio_util::sync::CancellationToken;

use crate::codec::ChunkCodec;
use crate::config::P2pConfig;
use crate::error::P2pError;
use crate::fetch::{FetchSession, PendingChunk};
use crate::peer::PeerTracker;
use crate::source::BundleSource;

const COMMAND_CHANNEL_CAPACITY: usize = 64;
const INTERNAL_EVENT_CAPACITY: usize = 128;
const EXPIRY_TICK_MS: u64 = 50;

/// Команды, отправляемые из [`P2pHandle`] в сетевой цикл Swarm.
enum NodeCommand {
    /// Опубликовать объявление о доступности бандла.
    Announce {
        /// Поколение бандла.
        generation: Generation,
        /// BLAKE3-хеш бандла.
        hash: BundleHash,
        /// Канал подтверждения публикации.
        reply: oneshot::Sender<Result<(), P2pError>>,
    },
    /// Запросить бандл у пиров.
    Fetch {
        /// Ожидаемый BLAKE3-хеш.
        expected_hash: BundleHash,
        /// Максимально допустимый размер.
        max_bytes: u64,
        /// Канал возврата байтов.
        reply: oneshot::Sender<Result<Bytes, P2pError>>,
    },
}

/// Клонированный дескриптор запущенного P2P-узла.
///
/// Публичные методы не раскрывают типы `libp2p`.
#[derive(Clone)]
pub struct P2pHandle {
    commands: mpsc::Sender<NodeCommand>,
}

impl std::fmt::Debug for P2pHandle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("P2pHandle").finish_non_exhaustive()
    }
}

impl P2pHandle {
    /// Публикует объявление о доступности бандла в региональном gossipsub-топике.
    pub async fn announce(&self, generation: Generation, hash: BundleHash) -> Result<(), P2pError> {
        let (reply, rx) = oneshot::channel();
        self.commands
            .send(NodeCommand::Announce {
                generation,
                hash,
                reply,
            })
            .await
            .map_err(|_| P2pError::Stopped)?;
        rx.await.map_err(|_| P2pError::Stopped)?
    }

    /// Скачивает бандл у P2P-пиров с проверкой чанков и итогового BLAKE3-хеша.
    ///
    /// При отсутствии пиров, таймауте или ошибке целостности возвращает ошибку;
    /// вызывающий код обязан выполнить fallback на доверенный HTTPS origin.
    pub async fn fetch(
        &self,
        expected_hash: BundleHash,
        max_bytes: u64,
    ) -> Result<Bytes, P2pError> {
        let (reply, rx) = oneshot::channel();
        self.commands
            .send(NodeCommand::Fetch {
                expected_hash,
                max_bytes,
                reply,
            })
            .await
            .map_err(|_| P2pError::Stopped)?;
        rx.await.map_err(|_| P2pError::Stopped)?
    }
}

/// Запущенный P2P-узел и задача его сетевого цикла.
pub struct RunningP2pNode {
    /// Дескриптор для отправки команд узлу.
    pub handle: P2pHandle,
    /// Фоновая задача обработки событий Swarm.
    pub task: tokio::task::JoinHandle<Result<(), P2pError>>,
    listen_addr_rx: watch::Receiver<Option<String>>,
}

impl RunningP2pNode {
    /// Ожидает открытие TCP-слушателя и возвращает multiaddr с `/p2p/<peer_id>`.
    pub async fn wait_listen_addr(&mut self) -> Result<String, P2pError> {
        let wait = async {
            loop {
                if let Some(addr) = self.listen_addr_rx.borrow().clone() {
                    return Ok(addr);
                }
                if self.listen_addr_rx.changed().await.is_err() {
                    return Err(P2pError::Stopped);
                }
            }
        };
        tokio::time::timeout(std::time::Duration::from_secs(5), wait)
            .await
            .map_err(|_| P2pError::Swarm("таймаут открытия P2P listener".to_owned()))?
    }
}

/// Внутреннее поведение libp2p: gossipsub, chunk request-response и identify.
#[derive(NetworkBehaviour)]
pub(crate) struct NodeBehaviour {
    gossipsub: gossipsub::Behaviour,
    chunks: request_response::Behaviour<ChunkCodec>,
    identify: identify::Behaviour,
}

/// Внутренние события от фоновых задач чтения диска в сетевой цикл Swarm.
enum InternalEvent {
    /// Чанк прочитан и готов к отправке.
    InboundReady {
        /// Пир-получатель.
        peer: PeerId,
        /// Канал ответа request-response.
        channel: request_response::ResponseChannel<rouse_proto::p2p::ChunkResponse>,
        /// Подготовленный ответ.
        response: rouse_proto::p2p::ChunkResponse,
    },
    /// Чтение чанка завершилось ошибкой или превысило лимит.
    InboundFailed {
        /// Пир-запросчик.
        peer: PeerId,
    },
}

/// Обработчик жизненного цикла P2P-узла.
pub struct P2pNode;

impl P2pNode {
    /// Запускает P2P-узел: слушает TCP/TLS и обрабатывает gossipsub и chunk-запросы до отмены.
    ///
    /// Конфигурационные ошибки возвращаются синхронно (fail fast); сетевые сбои отдельных
    /// пиров обрабатываются в фоне через failure score и не останавливают узел.
    pub fn start<S: BundleSource>(
        config: P2pConfig,
        source: Arc<S>,
        cancel: CancellationToken,
    ) -> Result<RunningP2pNode, P2pError> {
        config.validate()?;
        let mut swarm = Self::build_swarm(&config)?;
        let listen_addr = listen_multiaddr(&config);
        swarm
            .listen_on(listen_addr)
            .map_err(|err| P2pError::Build(err.to_string()))?;

        for peer in &config.bootstrap_peers {
            let addr: Multiaddr = peer
                .parse()
                .map_err(|err: libp2p::multiaddr::Error| P2pError::Build(err.to_string()))?;
            if let Err(err) = swarm.dial(addr) {
                tracing::warn!(peer = %peer, error = %err, "не удалось инициировать P2P-подключение к bootstrap-пиру");
            }
        }

        let (tx, mut rx) = mpsc::channel(COMMAND_CHANNEL_CAPACITY);
        let (internal_tx, mut internal_rx) = mpsc::channel(INTERNAL_EVENT_CAPACITY);
        let (listen_addr_tx, listen_addr_rx) = watch::channel(None);
        let handle = P2pHandle { commands: tx };
        let topic = gossipsub::IdentTopic::new(config.topic_name());
        let inbound_limiter = Arc::new(Semaphore::new(config.max_inbound_concurrent));

        let task = tokio::spawn(async move {
            run_event_loop(
                &mut swarm,
                &config,
                source,
                &topic,
                inbound_limiter,
                &listen_addr_tx,
                &internal_tx,
                &mut internal_rx,
                &mut rx,
                cancel,
            )
            .await
        });

        Ok(RunningP2pNode {
            handle,
            task,
            listen_addr_rx,
        })
    }

    /// Собирает Swarm для конфигурации узла.
    fn build_swarm(config: &P2pConfig) -> Result<Swarm<NodeBehaviour>, P2pError> {
        let identity = match config.identity_seed {
            Some(mut seed) => {
                let secret = ed25519::SecretKey::try_from_bytes(&mut seed)
                    .map_err(|err| P2pError::Build(err.to_string()))?;
                Keypair::from(ed25519::Keypair::from(secret))
            }
            None => Keypair::generate_ed25519(),
        };
        let public_key = identity.public();
        let topic = gossipsub::IdentTopic::new(config.topic_name());
        let topic_name = config.topic_name();

        // Само объявление ограничено 128 байтами (`MAX_ANNOUNCEMENT_BYTES`), но весь
        // gossipsub RPC-кадр включает подпись, PeerId и имя топика (~250 байт).
        const MAX_GOSSIP_RPC_FRAME_BYTES: usize = 1024;
        let mut gs_config = gossipsub::ConfigBuilder::default();
        gs_config
            .validation_mode(ValidationMode::Strict)
            .max_transmit_size(MAX_GOSSIP_RPC_FRAME_BYTES)
            .message_id_fn(move |msg| {
                if let Ok(ann) = rouse_proto::p2p::BundleAnnouncement::decode(&msg.data) {
                    return gossipsub::MessageId::from(ann.message_id(&topic_name).to_vec());
                }
                let fallback = blake3::hash(&msg.data);
                gossipsub::MessageId::from(fallback.as_bytes().to_vec())
            });
        let gs_config = gs_config
            .build()
            .map_err(|err| P2pError::Build(err.to_string()))?;
        let mut gossipsub =
            gossipsub::Behaviour::new(MessageAuthenticity::Signed(identity.clone()), gs_config)
                .map_err(|err| P2pError::Build(err.to_owned()))?;
        gossipsub
            .subscribe(&topic)
            .map_err(|err| P2pError::Build(err.to_string()))?;

        let rr_config = request_response::Config::default()
            .with_request_timeout(config.request_timeout)
            .with_max_concurrent_streams(config.effective_inflight() * 4);
        let chunks = request_response::Behaviour::with_codec(
            ChunkCodec::new(config.chunk_bytes),
            [(
                rouse_proto::p2p::BUNDLE_PROTOCOL,
                request_response::ProtocolSupport::Full,
            )],
            rr_config,
        );
        let identify = identify::Behaviour::new(identify::Config::new(
            "/rouse/identify/1".to_owned(),
            public_key,
        ));

        Ok(SwarmBuilder::with_existing_identity(identity)
            .with_tokio()
            .with_tcp(
                libp2p::tcp::Config::default(),
                libp2p::tls::Config::new,
                libp2p::yamux::Config::default,
            )
            .map_err(|err| P2pError::Build(err.to_string()))?
            .with_behaviour(|_| NodeBehaviour {
                gossipsub,
                chunks,
                identify,
            })
            .map_err(|err: std::convert::Infallible| -> P2pError { match err {} })
            .map_err(|err| P2pError::Build(err.to_string()))?
            .build())
    }
}

/// Состояние сетевого цикла Swarm.
struct EventLoopState {
    tracker: PeerTracker,
    sessions: HashMap<u64, FetchSession>,
    pending: HashMap<OutboundRequestId, PendingChunk>,
    next_session_id: u64,
}

impl EventLoopState {
    fn new() -> Self {
        Self {
            tracker: PeerTracker::default(),
            sessions: HashMap::new(),
            pending: HashMap::new(),
            next_session_id: 1,
        }
    }

    /// Запускает сессию скачивания, выбирая доступных кандидатов.
    fn start_fetch(
        &mut self,
        swarm: &mut Swarm<NodeBehaviour>,
        config: &P2pConfig,
        expected_hash: BundleHash,
        max_bytes: u64,
        reply: oneshot::Sender<Result<Bytes, P2pError>>,
    ) {
        let now = Instant::now();
        if expected_hash == BundleHash::ZERO || max_bytes == 0 {
            let limit = max_bytes
                .min(config.max_staging_bytes as u64)
                .min(rouse_core::MAX_CANONICAL_BUNDLE_BYTES as u64);
            let _ = reply.send(Err(P2pError::BundleTooLarge { actual: 1, limit }));
            return;
        }
        let session = match FetchSession::new(expected_hash, max_bytes, config, reply, now) {
            Ok(session) => session,
            Err(err) => {
                tracing::debug!(error = %err, "отклонена сессия P2P fetch");
                return;
            }
        };
        if self.tracker.candidates(expected_hash, now).is_empty() {
            let _ = session.reply.send(Err(P2pError::NoPeers(expected_hash)));
            return;
        }
        let session_id = self.next_session_id;
        self.next_session_id = self.next_session_id.wrapping_add(1);
        self.sessions.insert(session_id, session);
        self.schedule_session(swarm, session_id);
    }

    /// Возвращает кандидатов сессии, исключая пиров, уже отказавших в этой сессии.
    fn session_candidates(
        tracker: &PeerTracker,
        session: &FetchSession,
        now: Instant,
    ) -> Vec<PeerId> {
        tracker
            .candidates(session.hash, now)
            .into_iter()
            .filter(|peer| !session.excluded_peers.contains(peer))
            .collect()
    }

    /// Завершает сессию ошибкой, если все доступные пиры уже исключены.
    fn fail_if_no_candidates(&mut self, session_id: u64, now: Instant) -> bool {
        let exhausted = self.sessions.get(&session_id).is_some_and(|session| {
            Self::session_candidates(&self.tracker, session, now).is_empty()
        });
        if exhausted && let Some(session) = self.sessions.remove(&session_id) {
            let _ = session.reply.send(Err(P2pError::FetchFailed {
                hash: session.hash,
                reason: "ни один доступный P2P-пир не отдал запрашиваемый бандл".to_owned(),
            }));
        }
        exhausted
    }

    /// Планирует chunk-запросы с учётом `max_inflight_chunks` и `max_inflight_per_peer`.
    fn schedule_session(&mut self, swarm: &mut Swarm<NodeBehaviour>, session_id: u64) {
        let Some(session) = self.sessions.get_mut(&session_id) else {
            return;
        };
        let now = Instant::now();
        let candidates = Self::session_candidates(&self.tracker, session, now);
        if candidates.is_empty() {
            return;
        }

        let range = session.total_bytes.map_or(0..1, |total| {
            0..usize::try_from(total.div_ceil(u64::from(session.chunk_bytes))).unwrap_or(0)
        });
        for idx in range {
            if session.inflight.len() >= session.max_inflight {
                break;
            }
            if session.chunks.get(idx).is_some_and(Option::is_some)
                || session.inflight.contains_key(&idx)
            {
                continue;
            }
            let attempts = session.attempts.get(idx).copied().unwrap_or(0);
            let rotated: Vec<PeerId> = candidates
                .iter()
                .cycle()
                .skip(attempts as usize % candidates.len())
                .take(candidates.len())
                .copied()
                .collect();
            let Some(peer) = rotated
                .into_iter()
                .find(|&p| self.tracker.try_acquire_outbound(p, session.max_per_peer))
            else {
                continue;
            };
            let Some(req) = session.request_for(idx) else {
                self.tracker.release_outbound(peer);
                continue;
            };
            session.peers_used.insert(peer);
            let request_id = swarm.behaviour_mut().chunks.send_request(&peer, req);
            session.inflight.insert(idx, request_id);
            self.pending.insert(
                request_id,
                PendingChunk {
                    session_id,
                    chunk_idx: idx,
                    peer,
                    offset: req.offset,
                    length: req.length,
                },
            );
        }
    }

    /// Обрабатывает успешный ответ чанка.
    fn on_chunk_response(
        &mut self,
        swarm: &mut Swarm<NodeBehaviour>,
        config: &P2pConfig,
        request_id: OutboundRequestId,
        response: rouse_proto::p2p::ChunkResponse,
    ) {
        let Some(pending) = self.pending.remove(&request_id) else {
            return;
        };
        self.tracker.release_outbound(pending.peer);
        let Some(session) = self.sessions.get_mut(&pending.session_id) else {
            return;
        };
        session.inflight.remove(&pending.chunk_idx);
        let now = Instant::now();
        match session.validate_chunk(&pending, &response) {
            Ok(Some(_)) => {
                self.tracker.record_success(pending.peer);
                if session.is_complete() {
                    let result = session.assemble();
                    if let Err(P2pError::HashMismatch { .. }) = &result {
                        for &peer in &session.peers_used {
                            self.tracker.record_failure(
                                peer,
                                config.peer_failure_threshold,
                                config.peer_cooldown,
                                now,
                            );
                        }
                    }
                    let session = self
                        .sessions
                        .remove(&pending.session_id)
                        .expect("сессия существует");
                    let _ = session.reply.send(result);
                } else {
                    self.schedule_session(swarm, pending.session_id);
                }
            }
            Ok(None) => {}
            Err(err @ crate::fetch::ChunkValidationError::Fatal(_)) => {
                let reason = err.into_reason();
                tracing::debug!(peer = %pending.peer, error = %reason, "фатальная ошибка P2P-бандла");
                self.tracker.record_failure(
                    pending.peer,
                    config.peer_failure_threshold,
                    config.peer_cooldown,
                    now,
                );
                let session = self
                    .sessions
                    .remove(&pending.session_id)
                    .expect("сессия существует");
                let _ = session.reply.send(Err(P2pError::FetchFailed {
                    hash: session.hash,
                    reason,
                }));
            }
            Err(err @ crate::fetch::ChunkValidationError::Peer(_)) => {
                tracing::debug!(peer = %pending.peer, error = %err.into_reason(), "отклонён некорректный чанк P2P");
                self.fail_chunk(swarm, config, pending, now);
            }
        }
    }

    /// Обрабатывает сетевую ошибку или таймаут исходящего chunk-запроса.
    fn on_outbound_failure(
        &mut self,
        swarm: &mut Swarm<NodeBehaviour>,
        config: &P2pConfig,
        request_id: OutboundRequestId,
        error: request_response::OutboundFailure,
    ) {
        let Some(pending) = self.pending.remove(&request_id) else {
            return;
        };
        self.tracker.release_outbound(pending.peer);
        let Some(session) = self.sessions.get_mut(&pending.session_id) else {
            return;
        };
        session.inflight.remove(&pending.chunk_idx);
        let now = Instant::now();
        if is_candidate_miss(&error) {
            // Пустой источник закрыл канал без ответа: пир просто не сидер.
            // Исключаем его только из текущей сессии, не накручивая жёсткий бюджет ошибок.
            session.excluded_peers.insert(pending.peer);
            tracing::debug!(peer = %pending.peer, "P2P-пир не имеет бандла, исключён из кандидатов сессии");
            if !self.fail_if_no_candidates(pending.session_id, now) {
                self.schedule_session(swarm, pending.session_id);
            }
            return;
        }
        tracing::debug!(peer = %pending.peer, error = %error, "жёсткая ошибка P2P chunk-запроса");
        self.fail_chunk(swarm, config, pending, now);
    }

    /// Учитывает жёсткую ошибку чанка в failure score пира и повторяет запрос с другого пира.
    fn fail_chunk(
        &mut self,
        swarm: &mut Swarm<NodeBehaviour>,
        config: &P2pConfig,
        pending: PendingChunk,
        now: Instant,
    ) {
        self.tracker.record_failure(
            pending.peer,
            config.peer_failure_threshold,
            config.peer_cooldown,
            now,
        );
        let failed = self.sessions.get_mut(&pending.session_id).map(|session| {
            session.inflight.remove(&pending.chunk_idx);
            session.excluded_peers.insert(pending.peer);
            session.note_hard_error(pending.chunk_idx)
        });
        match failed {
            Some(Ok(())) => {
                if !self.fail_if_no_candidates(pending.session_id, now) {
                    self.schedule_session(swarm, pending.session_id);
                }
            }
            Some(Err(err)) => {
                if let Some(session) = self.sessions.remove(&pending.session_id) {
                    let _ = session.reply.send(Err(err));
                }
            }
            None => {}
        }
    }

    /// Завершает просроченные сессии скачивания.
    fn expire_sessions(&mut self, now: Instant) {
        let expired: Vec<u64> = self
            .sessions
            .iter()
            .filter(|(_, session)| session.deadline <= now)
            .map(|(&id, _)| id)
            .collect();
        for id in expired {
            if let Some(session) = self.sessions.remove(&id) {
                let pending_ids: Vec<OutboundRequestId> = self
                    .pending
                    .iter()
                    .filter(|(_, pending)| pending.session_id == id)
                    .map(|(&req_id, pending)| {
                        self.tracker.release_outbound(pending.peer);
                        req_id
                    })
                    .collect();
                for req_id in pending_ids {
                    self.pending.remove(&req_id);
                }
                let _ = session.reply.send(Err(P2pError::Timeout(session.hash)));
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn run_event_loop<S: BundleSource>(
    swarm: &mut Swarm<NodeBehaviour>,
    config: &P2pConfig,
    source: Arc<S>,
    topic: &gossipsub::IdentTopic,
    inbound_limiter: Arc<Semaphore>,
    listen_addr_tx: &watch::Sender<Option<String>>,
    internal_tx: &mpsc::Sender<InternalEvent>,
    internal_rx: &mut mpsc::Receiver<InternalEvent>,
    commands: &mut mpsc::Receiver<NodeCommand>,
    cancel: CancellationToken,
) -> Result<(), P2pError> {
    let mut state = EventLoopState::new();
    let mut expiry_tick = interval(std::time::Duration::from_millis(EXPIRY_TICK_MS));
    expiry_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let local_peer_id = *swarm.local_peer_id();

    loop {
        tokio::select! {
            _ = cancel.cancelled() => break,
            event = swarm.select_next_some() => {
                if let SwarmEvent::NewListenAddr { address, .. } = &event
                    && listen_addr_tx.borrow().is_none()
                {
                    let full = address.clone().with(Protocol::P2p(local_peer_id));
                    let _ = listen_addr_tx.send(Some(full.to_string()));
                }
                handle_swarm_event(swarm, config, &source, &inbound_limiter, internal_tx, &mut state, event).await;
            }
            internal = internal_rx.recv() => {
                if let Some(InternalEvent::InboundReady { peer, channel, response }) = internal {
                    state.tracker.release_inbound(peer);
                    if swarm.behaviour_mut().chunks.send_response(channel, response).is_err() {
                        tracing::debug!(%peer, "пир отключился до отправки ответа с чанком");
                    }
                } else if let Some(InternalEvent::InboundFailed { peer }) = internal {
                    state.tracker.release_inbound(peer);
                }
            }
            cmd = commands.recv() => {
                let Some(cmd) = cmd else { break };
                match cmd {
                    NodeCommand::Announce { generation, hash, reply } => {
                        let result = (|| -> Result<(), P2pError> {
                            let ann = rouse_proto::p2p::BundleAnnouncement::new(generation, hash)
                                .map_err(P2pError::from_wire)?;
                            let bytes = ann.encode().map_err(P2pError::from_wire)?;
                            swarm.behaviour_mut().gossipsub.publish(topic.clone(), bytes)
                                .map(|_| ())
                                .or_else(|err| match err {
                                    // Повторное объявление того же (generation, hash) уже опубликовано.
                                    gossipsub::PublishError::Duplicate => Ok(()),
                                    other => Err(P2pError::Swarm(other.to_string())),
                                })
                        })();
                        let _ = reply.send(result);
                    }
                    NodeCommand::Fetch { expected_hash, max_bytes, reply } => {
                        state.start_fetch(swarm, config, expected_hash, max_bytes, reply);
                    }
                }
            }
            _ = expiry_tick.tick() => {
                let now = Instant::now();
                state.expire_sessions(now);
                state.tracker.evict_expired(now);
            }
        }
    }
    Ok(())
}

async fn handle_swarm_event<S: BundleSource>(
    swarm: &mut Swarm<NodeBehaviour>,
    config: &P2pConfig,
    source: &Arc<S>,
    inbound_limiter: &Arc<Semaphore>,
    internal_tx: &mpsc::Sender<InternalEvent>,
    state: &mut EventLoopState,
    event: SwarmEvent<NodeBehaviourEvent>,
) {
    match event {
        SwarmEvent::ConnectionEstablished {
            peer_id,
            num_established,
            ..
        } => {
            if !state
                .tracker
                .on_connected(peer_id, num_established.get(), Instant::now())
            {
                tracing::debug!(%peer_id, "отклонено P2P-соединение сверх лимита одновременных подключений");
                let _ = swarm.disconnect_peer_id(peer_id);
            }
        }
        SwarmEvent::ConnectionClosed {
            peer_id,
            num_established,
            ..
        } => {
            state
                .tracker
                .on_disconnected(peer_id, num_established, Instant::now());
        }
        SwarmEvent::Behaviour(NodeBehaviourEvent::Gossipsub(gossipsub::Event::Message {
            propagation_source,
            message,
            ..
        })) => match rouse_proto::p2p::BundleAnnouncement::decode(&message.data) {
            Ok(ann) => {
                tracing::debug!(
                    peer = %propagation_source,
                    generation = %ann.generation,
                    hash = %ann.bundle_hash,
                    "получено P2P объявление о бандле (без активации)"
                );
                state.tracker.on_announcement(
                    propagation_source,
                    ann.generation,
                    ann.bundle_hash,
                    Instant::now(),
                );
            }
            Err(err) => {
                tracing::debug!(peer = %propagation_source, error = %err, "отброшено некорректное P2P объявление");
            }
        },
        SwarmEvent::Behaviour(NodeBehaviourEvent::Chunks(event)) => match event {
            request_response::Event::Message {
                peer,
                message:
                    request_response::Message::Request {
                        channel, request, ..
                    },
                ..
            } => {
                let now = Instant::now();
                if !state.tracker.is_available(peer, now)
                    || !valid_inbound_request(&request, config.chunk_bytes)
                {
                    state.tracker.record_failure(
                        peer,
                        config.peer_failure_threshold,
                        config.peer_cooldown,
                        now,
                    );
                    return;
                }
                let Ok(permit) = Arc::clone(inbound_limiter).try_acquire_owned() else {
                    return;
                };
                if !state
                    .tracker
                    .try_acquire_inbound(peer, config.max_inflight_per_peer)
                {
                    return;
                }
                let source = Arc::clone(source);
                let tx = internal_tx.clone();
                tokio::spawn(async move {
                    let _permit = permit;
                    let result = source
                        .read_chunk(request.bundle_hash, request.offset, request.length)
                        .await;
                    let response = result.ok().flatten().map(|slice| {
                        rouse_proto::p2p::ChunkResponse::new(
                            request.offset,
                            slice.data,
                            slice.total_bytes,
                            slice.eof,
                        )
                    });
                    let event = match response {
                        Some(response) => InternalEvent::InboundReady {
                            peer,
                            channel,
                            response,
                        },
                        None => InternalEvent::InboundFailed { peer },
                    };
                    let _ = tx.send(event).await;
                });
            }
            request_response::Event::Message {
                message:
                    request_response::Message::Response {
                        request_id,
                        response,
                    },
                ..
            } => state.on_chunk_response(swarm, config, request_id, response),
            request_response::Event::OutboundFailure {
                request_id, error, ..
            } => state.on_outbound_failure(swarm, config, request_id, error),
            _ => {}
        },
        _ => {}
    }
}

fn is_candidate_miss(error: &request_response::OutboundFailure) -> bool {
    match error {
        // Пир закрыл подпоток без ответа (пустой BundleSource / NotFound).
        request_response::OutboundFailure::ConnectionClosed => true,
        request_response::OutboundFailure::Io(err) => {
            err.kind() == std::io::ErrorKind::UnexpectedEof
        }
        _ => false,
    }
}

fn valid_inbound_request(request: &rouse_proto::p2p::ChunkRequest, chunk_bytes: u32) -> bool {
    request.bundle_hash != BundleHash::ZERO
        && request.length > 0
        && request.length <= chunk_bytes
        && request.offset.is_multiple_of(u64::from(chunk_bytes))
        && request
            .offset
            .checked_add(u64::from(request.length))
            .is_some()
}

fn listen_multiaddr(config: &P2pConfig) -> Multiaddr {
    let ip = match config.listen.ip() {
        IpAddr::V4(v4) => Protocol::Ip4(v4),
        IpAddr::V6(v6) => Protocol::Ip6(v6),
    };
    Multiaddr::empty()
        .with(ip)
        .with(Protocol::Tcp(config.listen.port()))
}

#[cfg(test)]
mod tests {
    use rouse_proto::p2p::ChunkRequest;

    use super::*;

    #[test]
    fn inbound_request_alignment_and_bounds() {
        let hash = BundleHash::compute(b"bundle");
        assert!(valid_inbound_request(
            &ChunkRequest::new(hash, 0, 4096).unwrap(),
            4096
        ));
        assert!(!valid_inbound_request(
            &ChunkRequest::new(hash, 1, 4096).unwrap(),
            4096
        ));
        assert!(!valid_inbound_request(
            &ChunkRequest::new(hash, 0, 8192).unwrap(),
            4096
        ));
        assert!(!valid_inbound_request(
            &ChunkRequest::new(hash, u64::MAX - 10, 4096).unwrap(),
            4096
        ));
    }
}
