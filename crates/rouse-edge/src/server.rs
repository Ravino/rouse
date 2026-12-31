//! Сервер Rouse Edge: совместный HTTP/1.1 + HTTP/2 (gRPC) слушатель, TCP Meow слушатель,
//! опциональный TLS (rustls) и graceful shutdown по токену отмены.

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use http_body_util::Full;
use hyper::body::Bytes;
use hyper::header::{CONTENT_TYPE, HeaderValue};
use hyper::service::service_fn;
use hyper::{Method, Request, Response};
use hyper_util::rt::{TokioExecutor, TokioIo};
use hyper_util::server::conn::auto::Builder as AutoBuilder;
use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use rustls_pki_types::pem::{Error as PemError, PemObject};
use thiserror::Error;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Semaphore;
use tokio::task::JoinSet;
use tokio_rustls::TlsAcceptor;
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;
use tracing::{debug, info, warn};

use crate::grpc::{EdgeGrpcService, is_grpc_request, serve_grpc};
use crate::meow::serve_meow_connection_with_telemetry;
use crate::proxy::{EdgeBody, proxy_http_with_telemetry};
use crate::session::SessionLimits;
use crate::telemetry::{
    BackpressureReason, ConnectionTransport, PROMETHEUS_CONTENT_TYPE, Telemetry, Transport,
};
use crate::{EdgeCapabilities, EdgeConfig, UpstreamClient};

const CAPABILITIES_PATH: &str = "/.well-known/rouse-edge";
/// Путь экспорта метрик Prometheus / VictoriaMetrics.
pub const METRICS_PATH: &str = "/metrics";
const DEFAULT_SHUTDOWN_GRACE: Duration = Duration::from_secs(5);
const MEOW_PREFACE_TIMEOUT: Duration = Duration::from_secs(10);
const PARTIAL_MEOW_PEEK_DELAY: Duration = Duration::from_millis(2);

/// Ошибки запуска сервера Rouse Edge.
#[derive(Debug, Error)]
pub enum EdgeServerError {
    /// Ошибка конфигурации.
    #[error("некорректная конфигурация Edge: {0}")]
    Config(String),
    /// Ошибка привязки сокета.
    #[error("ошибка bind {addr}: {source}")]
    Bind {
        /// Адрес прослушивания.
        addr: SocketAddr,
        /// Исходная ошибка ОС.
        source: std::io::Error,
    },
    /// Ошибка инициализации upstream.
    #[error(transparent)]
    Upstream(#[from] crate::UpstreamError),
    /// Ошибка загрузки TLS.
    #[error("ошибка TLS: {0}")]
    Tls(String),
}

#[derive(Clone)]
struct TlsState {
    acceptor: TlsAcceptor,
}

/// Запущенный сервер Rouse Edge с возможностью graceful shutdown.
pub struct EdgeServer {
    config: EdgeConfig,
    capabilities: EdgeCapabilities,
    upstream: Arc<UpstreamClient>,
    http_listener: TcpListener,
    meow_listener: Option<TcpListener>,
    meow_addr: Option<SocketAddr>,
    tls: Option<TlsState>,
    telemetry: Telemetry,
}

/// Фактические адреса запущенного сервера.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EdgeServerHandle {
    /// Адрес HTTP/gRPC/capability слушателя.
    pub http_addr: SocketAddr,
    /// Адрес TCP Meow слушателя (если включён).
    pub meow_addr: Option<SocketAddr>,
}

impl EdgeServer {
    /// Привязывает слушатели и готовит сервер к запуску с единым `Telemetry` процесса.
    pub async fn bind(config: EdgeConfig) -> Result<Self, EdgeServerError> {
        Self::bind_with_telemetry(config, Telemetry::new()).await
    }

    /// Привязывает слушатели с явно переданным реестром метрик (для composition root).
    pub async fn bind_with_telemetry(
        config: EdgeConfig,
        telemetry: Telemetry,
    ) -> Result<Self, EdgeServerError> {
        config.validate().map_err(EdgeServerError::Config)?;
        let http_listener =
            TcpListener::bind(config.listen)
                .await
                .map_err(|source| EdgeServerError::Bind {
                    addr: config.listen,
                    source,
                })?;
        let http_addr = http_listener
            .local_addr()
            .map_err(|source| EdgeServerError::Bind {
                addr: config.listen,
                source,
            })?;

        let meow_listener = match config.listen_meow {
            Some(addr) => {
                let listener = TcpListener::bind(addr)
                    .await
                    .map_err(|source| EdgeServerError::Bind { addr, source })?;
                Some(listener)
            }
            None => None,
        };
        let meow_addr = match &meow_listener {
            Some(l) => Some(l.local_addr().map_err(|source| EdgeServerError::Bind {
                addr: config.listen_meow.unwrap_or(config.listen),
                source,
            })?),
            // Без TLS Meow обслуживается на общем HTTP-слушателе по префиксу RSM1.
            None if config.tls.is_none() => Some(http_addr),
            None => None,
        };

        let tls = match &config.tls {
            Some(tls_cfg) => Some(TlsState {
                acceptor: build_tls_acceptor(tls_cfg)?,
            }),
            None => None,
        };
        let upstream = UpstreamClient::new_with_telemetry(&config, telemetry.clone())?;
        let mut capabilities = config.capabilities();
        let mut features = capabilities.features.clone();
        features.insert("http_addr".to_owned(), http_addr.to_string());
        if let Some(addr) = meow_addr {
            features.insert("meow_addr".to_owned(), addr.to_string());
        }
        capabilities.features = features;

        Ok(Self {
            config,
            capabilities,
            upstream,
            http_listener,
            meow_listener,
            meow_addr,
            tls,
            telemetry,
        })
    }

    /// Возвращает хэндл реестра метрик этого сервера.
    pub fn telemetry(&self) -> Telemetry {
        self.telemetry.clone()
    }

    /// Возвращает адреса привязанных слушателей.
    pub fn handle(&self) -> EdgeServerHandle {
        EdgeServerHandle {
            http_addr: self
                .http_listener
                .local_addr()
                .expect("listener local_addr"),
            meow_addr: self.meow_addr,
        }
    }

    /// Запускает сервер до отмены `cancel`, затем выполняет graceful shutdown активных запросов.
    pub async fn run(self, cancel: CancellationToken) -> Result<(), EdgeServerError> {
        let handle = self.handle();
        let limits = SessionLimits {
            max_in_flight_batches: self.config.max_in_flight_batches,
            max_in_flight_bytes: self.config.max_in_flight_bytes,
            max_batch_bytes: self.config.max_batch_bytes,
        };
        let retry_after = self.config.retry_after_secs;
        let grpc_service = EdgeGrpcService::with_telemetry(
            self.capabilities.clone(),
            Arc::clone(&self.upstream),
            limits,
            cancel.child_token(),
            self.telemetry.clone(),
        )
        .into_server();

        let tracker = TaskTracker::new();
        let conn_sem = Arc::new(Semaphore::new(50_000));
        let mut meow_tasks = JoinSet::new();

        let meow_fut = async {
            let Some(listener) = self.meow_listener else {
                return;
            };
            loop {
                tokio::select! {
                    _ = cancel.cancelled() => break,
                    accepted = listener.accept() => {
                        let Ok((stream, _peer)) = accepted else { continue };
                        let Ok(permit) = Arc::clone(&conn_sem).try_acquire_owned() else {
                            self.telemetry.inc_backpressure(
                                Transport::Meow,
                                BackpressureReason::ConnectionLimit,
                            );
                            debug!("исчерпан лимит соединений Edge");
                            continue;
                        };
                        let conn_guard = self.telemetry.track_connection(ConnectionTransport::Meow);
                        let upstream = Arc::clone(&self.upstream);
                        let telemetry = self.telemetry.clone();
                        let tls = self.tls.clone();
                        let child = cancel.child_token();
                        meow_tasks.spawn(async move {
                            let _permit = permit;
                            let _conn_guard = conn_guard;
                            if let Err(err) = serve_meow_io(stream, tls, upstream, limits, child, telemetry).await {
                                debug!(error = %err, "tcp-meow соединение завершено с ошибкой");
                            }
                        });
                    }
                }
            }
        };

        let http_ctx = HttpIoContext {
            caps: self.capabilities.clone(),
            upstream: Arc::clone(&self.upstream),
            retry_after,
            grpc: grpc_service.clone(),
            telemetry: self.telemetry.clone(),
        };
        let http_fut = async {
            loop {
                tokio::select! {
                    _ = cancel.cancelled() => break,
                    accepted = self.http_listener.accept() => {
                        let Ok((stream, peer)) = accepted else { continue };
                        let Ok(permit) = Arc::clone(&conn_sem).try_acquire_owned() else {
                            self.telemetry.inc_backpressure(
                                Transport::Http,
                                BackpressureReason::ConnectionLimit,
                            );
                            continue;
                        };
                        let http_ctx = http_ctx.clone();
                        let tls = self.tls.clone();
                        let child = cancel.child_token();
                        tokio::spawn(tracker.track_future(async move {
                            let _permit = permit;
                            if let Some(tls) = tls {
                                let _conn_guard =
                                    http_ctx.telemetry.track_connection(ConnectionTransport::Http);
                                let tls_stream = match tls.acceptor.accept(stream).await {
                                    Ok(s) => s,
                                    Err(err) => {
                                        debug!(%peer, error = %err, "TLS handshake не удался");
                                        return;
                                    }
                                };
                                http_ctx.serve(tls_stream, peer, child).await;
                                return;
                            }
                            match peek_meow_preface(&stream, &child).await {
                                SocketPreface::Meow => {
                                    let _conn_guard = http_ctx
                                        .telemetry
                                        .track_connection(ConnectionTransport::Meow);
                                    if let Err(err) = serve_meow_io(
                                        stream,
                                        None,
                                        Arc::clone(&http_ctx.upstream),
                                        limits,
                                        child,
                                        http_ctx.telemetry.clone(),
                                    )
                                    .await
                                    {
                                        debug!(%peer, error = %err, "tcp-meow соединение на общем порту завершено с ошибкой");
                                    }
                                }
                                SocketPreface::Http => {
                                    let _conn_guard =
                                        http_ctx.telemetry.track_connection(ConnectionTransport::Http);
                                    http_ctx.serve(stream, peer, child).await;
                                }
                                SocketPreface::Close => {}
                            }
                        }));
                    }
                }
            }
        };

        tokio::join!(http_fut, meow_fut);
        tracker.close();
        let drain = async {
            let _ = tracker.wait().await;
            while meow_tasks.join_next().await.is_some() {}
        };
        if tokio::time::timeout(DEFAULT_SHUTDOWN_GRACE, drain)
            .await
            .is_err()
        {
            warn!("таймаут graceful shutdown Edge: принудительная отмена активных стримов");
            cancel.cancel();
        }
        info!(http = %handle.http_addr, "rouse-edge остановлен");
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SocketPreface {
    Meow,
    Http,
    Close,
}

/// Определяет протокол сокета по префиксу `RSM1` через `peek` (байты остаются в сокете).
/// Медленный/молчащий клиент ограничен `MEOW_PREFACE_TIMEOUT` и не блокирует cancel.
async fn peek_meow_preface(stream: &TcpStream, cancel: &CancellationToken) -> SocketPreface {
    let magic = rouse_proto::meow::MAGIC;
    let probe = async {
        let mut buf = [0u8; 4];
        loop {
            let n = match stream.peek(&mut buf).await {
                Ok(n) => n,
                Err(_) => return SocketPreface::Close,
            };
            if n == 0 {
                return SocketPreface::Close;
            }
            if buf[..n] == magic[..n] {
                if n == magic.len() {
                    return SocketPreface::Meow;
                }
                tokio::time::sleep(PARTIAL_MEOW_PEEK_DELAY).await;
                continue;
            }
            return SocketPreface::Http;
        }
    };
    tokio::select! {
        _ = cancel.cancelled() => SocketPreface::Close,
        res = tokio::time::timeout(MEOW_PREFACE_TIMEOUT, probe) => {
            res.unwrap_or(SocketPreface::Close)
        }
    }
}

#[derive(Clone)]
struct HttpIoContext {
    caps: EdgeCapabilities,
    upstream: Arc<UpstreamClient>,
    retry_after: u64,
    grpc: rouse_proto::v1::rouse_edge_server::RouseEdgeServer<EdgeGrpcService>,
    telemetry: Telemetry,
}

impl HttpIoContext {
    async fn serve<I>(&self, io: I, peer: SocketAddr, child: CancellationToken)
    where
        I: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static,
    {
        let caps = self.caps.clone();
        let upstream = Arc::clone(&self.upstream);
        let retry_after = self.retry_after;
        let telemetry = self.telemetry.clone();
        let grpc = self.grpc.clone();
        let builder = AutoBuilder::new(TokioExecutor::new());
        let svc = service_fn(move |req| {
            let caps = caps.clone();
            let upstream = Arc::clone(&upstream);
            let telemetry = telemetry.clone();
            let mut grpc = grpc.clone();
            async move {
                handle_http_request(req, caps, upstream, retry_after, &mut grpc, telemetry).await
            }
        });
        let mut conn = Box::pin(builder.serve_connection_with_upgrades(TokioIo::new(io), svc));
        tokio::select! {
            res = conn.as_mut() => {
                if let Err(err) = res {
                    debug!(%peer, error = %err, "HTTP соединение завершено с ошибкой");
                }
            }
            _ = child.cancelled() => {
                conn.as_mut().graceful_shutdown();
                let _ = tokio::time::timeout(DEFAULT_SHUTDOWN_GRACE, conn).await;
            }
        }
    }
}

async fn handle_http_request(
    req: Request<hyper::body::Incoming>,
    capabilities: EdgeCapabilities,
    upstream: Arc<UpstreamClient>,
    retry_after: u64,
    grpc: &mut rouse_proto::v1::rouse_edge_server::RouseEdgeServer<EdgeGrpcService>,
    telemetry: Telemetry,
) -> Result<Response<EdgeBody>, std::convert::Infallible> {
    if req.method() == Method::GET && req.uri().path() == CAPABILITIES_PATH {
        let body = serde_json::to_vec(&capabilities).unwrap_or_else(|_| b"{}".to_vec());
        let mut resp = Response::new(EdgeBody::Full(Full::new(Bytes::from(body))));
        resp.headers_mut().insert(
            CONTENT_TYPE,
            HeaderValue::from_static("application/json; charset=utf-8"),
        );
        return Ok(resp);
    }
    if req.method() == Method::GET && req.uri().path() == METRICS_PATH {
        // Scrape не учитывается в собственных bytes/messages/duration счётчиках.
        let body = telemetry.render_prometheus();
        let mut resp = Response::new(EdgeBody::Full(Full::new(Bytes::from(body))));
        resp.headers_mut().insert(
            CONTENT_TYPE,
            HeaderValue::from_static(PROMETHEUS_CONTENT_TYPE),
        );
        return Ok(resp);
    }
    if is_grpc_request(&req) {
        let resp = serve_grpc(grpc, req).await;
        return Ok(resp.map(EdgeBody::Grpc));
    }
    Ok(proxy_http_with_telemetry(upstream, req, retry_after, telemetry).await)
}

async fn serve_meow_io(
    stream: TcpStream,
    tls: Option<TlsState>,
    upstream: Arc<UpstreamClient>,
    limits: SessionLimits,
    cancel: CancellationToken,
    telemetry: Telemetry,
) -> Result<(), crate::EdgeError> {
    if let Some(tls) = tls {
        let tls_stream = tls
            .acceptor
            .accept(stream)
            .await
            .map_err(|err| crate::EdgeError::Closed(format!("TLS accept: {err}")))?;
        serve_meow_connection_with_telemetry(tls_stream, upstream, limits, cancel, telemetry).await
    } else {
        serve_meow_connection_with_telemetry(stream, upstream, limits, cancel, telemetry).await
    }
}

fn build_tls_acceptor(config: &crate::EdgeTlsConfig) -> Result<TlsAcceptor, EdgeServerError> {
    let certs = load_certs(&config.cert_path)?;
    let key = load_key(&config.key_path)?;
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let builder = rustls::ServerConfig::builder_with_provider(Arc::clone(&provider))
        .with_safe_default_protocol_versions()
        .map_err(|err| EdgeServerError::Tls(format!("protocol versions: {err}")))?;
    let server_config = if let Some(ca_path) = &config.client_ca_path {
        let mut roots = rustls::RootCertStore::empty();
        for cert in load_certs(ca_path)? {
            roots
                .add(cert)
                .map_err(|err| EdgeServerError::Tls(format!("CA cert: {err}")))?;
        }
        let verifier =
            rustls::server::WebPkiClientVerifier::builder_with_provider(Arc::new(roots), provider)
                .build()
                .map_err(|err| EdgeServerError::Tls(format!("client verifier: {err}")))?;
        builder
            .with_client_cert_verifier(verifier)
            .with_single_cert(certs, key)
    } else {
        builder.with_no_client_auth().with_single_cert(certs, key)
    }
    .map_err(|err| EdgeServerError::Tls(format!("server config: {err}")))?;
    Ok(TlsAcceptor::from(Arc::new(server_config)))
}

fn load_certs(path: &std::path::Path) -> Result<Vec<CertificateDer<'static>>, EdgeServerError> {
    let certs: Vec<_> = CertificateDer::pem_file_iter(path)
        .map_err(|err| EdgeServerError::Tls(format!("{}: {err}", path.display())))?
        .collect::<Result<_, _>>()
        .map_err(|err| EdgeServerError::Tls(format!("PEM certs: {err}")))?;
    if certs.is_empty() {
        return Err(EdgeServerError::Tls(format!(
            "нет сертификатов в {}",
            path.display()
        )));
    }
    Ok(certs)
}

fn load_key(path: &std::path::Path) -> Result<PrivateKeyDer<'static>, EdgeServerError> {
    PrivateKeyDer::from_pem_file(path).map_err(|err| match err {
        PemError::Io(io_err) => EdgeServerError::Tls(format!("{}: {io_err}", path.display())),
        PemError::NoItemsFound => {
            EdgeServerError::Tls(format!("нет приватного ключа в {}", path.display()))
        }
        other => EdgeServerError::Tls(format!("PEM key: {other}")),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn bind_ephemeral_ports_reports_actual_addrs() {
        let mut cfg = EdgeConfig::default_with_upstream("http://127.0.0.1:8123");
        cfg.listen = "127.0.0.1:0".parse().unwrap();
        cfg.listen_meow = Some("127.0.0.1:0".parse().unwrap());
        let server = EdgeServer::bind(cfg).await.unwrap();
        let handle = server.handle();
        assert_ne!(handle.http_addr.port(), 0);
        assert_ne!(handle.meow_addr.unwrap().port(), 0);
        let cancel = CancellationToken::new();
        let task = tokio::spawn(server.run(cancel.clone()));
        cancel.cancel();
        tokio::time::timeout(Duration::from_secs(3), task)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
    }

    #[tokio::test]
    async fn default_non_tls_reports_shared_meow_addr_and_capabilities() {
        let mut cfg = EdgeConfig::default_with_upstream("http://127.0.0.1:8124");
        cfg.listen = "127.0.0.1:0".parse().unwrap();
        assert_eq!(cfg.listen_meow, None);
        let server = EdgeServer::bind(cfg).await.unwrap();
        let handle = server.handle();
        assert_eq!(handle.meow_addr, Some(handle.http_addr));
        assert!(
            server
                .capabilities
                .transports
                .contains(&"tcp-meow".to_owned())
        );
        assert_eq!(
            server.capabilities.features.get("meow_addr"),
            Some(&handle.http_addr.to_string())
        );
    }

    #[tokio::test]
    async fn tls_without_listen_meow_disables_tcp_meow() {
        let dir = tempfile::tempdir().unwrap();
        let cert_path = dir.path().join("server.pem");
        let key_path = dir.path().join("server.key");
        let rcgen::CertifiedKey { cert, signing_key } =
            rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
        std::fs::write(&cert_path, cert.pem()).unwrap();
        std::fs::write(&key_path, signing_key.serialize_pem()).unwrap();

        let mut cfg = EdgeConfig::default_with_upstream("http://127.0.0.1:8124");
        cfg.listen = "127.0.0.1:0".parse().unwrap();
        cfg.listen_meow = None;
        cfg.tls = Some(crate::EdgeTlsConfig {
            cert_path,
            key_path,
            client_ca_path: None,
        });
        let server = EdgeServer::bind(cfg).await.unwrap();
        assert_eq!(server.handle().meow_addr, None);
        assert!(
            !server
                .capabilities
                .transports
                .contains(&"tcp-meow".to_owned())
        );
        assert!(!server.capabilities.features.contains_key("meow_addr"));
    }

    #[test]
    fn tls_pem_loaders_accept_valid_pair_and_reject_empty_or_broken() {
        let dir = tempfile::tempdir().unwrap();
        let cert_path = dir.path().join("server.pem");
        let key_path = dir.path().join("server.key");
        let rcgen::CertifiedKey { cert, signing_key } =
            rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
        std::fs::write(&cert_path, cert.pem()).unwrap();
        std::fs::write(&key_path, signing_key.serialize_pem()).unwrap();

        assert_eq!(load_certs(&cert_path).unwrap().len(), 1);
        assert!(load_key(&key_path).is_ok());
        let cfg = crate::EdgeTlsConfig {
            cert_path: cert_path.clone(),
            key_path: key_path.clone(),
            client_ca_path: Some(cert_path.clone()),
        };
        assert!(build_tls_acceptor(&cfg).is_ok());

        // Пустые PEM-файлы не содержат ни сертификатов, ни ключа.
        std::fs::write(&cert_path, b"").unwrap();
        std::fs::write(&key_path, b"").unwrap();
        assert!(load_certs(&cert_path).is_err());
        assert!(load_key(&key_path).is_err());

        // Повреждённый PEM приводит к ошибке парсинга.
        std::fs::write(&cert_path, b"-----BEGIN CERTIFICATE-----\n!!!\n").unwrap();
        std::fs::write(&key_path, b"-----BEGIN PRIVATE KEY-----\n!!!\n").unwrap();
        assert!(load_certs(&cert_path).is_err());
        assert!(load_key(&key_path).is_err());
    }
}
