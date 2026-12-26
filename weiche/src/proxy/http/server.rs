//! serve downstream HTTP/1 and HTTP/2 connections on their owning runtime.
use super::super::super::{
    log,
    traffic::{Flow, Protocol},
};
use super::super::{
    admission::Permit,
    config::RuntimeConfig,
    io::{AcceptedTls, Io, TlsIo},
    net::tcp,
    tls::ServerTls,
    worker::{HttpListener, Task, Worker},
};
use super::router::{Hosts, Router};
use super::{ProxyService, RequestBody, access::RequestGuard};
use asyncband::shutdown::{self, ShutdownWatch};
use futures::{FutureExt, stream};
use http::Request;
use serde::{Deserialize, Serialize};
use std::{
    io,
    net::SocketAddr,
    rc::Rc,
    sync::Arc,
    time::{Duration, Instant},
};
use stellio::{
    net::TcpStream,
    time::{timeout, timeout_at},
};
use tokio::sync::watch;
use weiche_http::{Exchange, Service};

/// identity shared by the socket, its live connections and the active router.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Binding {
    /// local socket address including the IPv4 or IPv6 bind address.
    pub address: SocketAddr,
    /// advertised port of the listener.
    pub port: u16,
    /// identity of the gateway that accepted the connection.
    pub gateway_uid: String,
    /// namespaced Gateway identity retained even on a pre-routing failure.
    pub gateway_namespace: Arc<str>,
    pub gateway: Arc<str>,
    /// whether the listener terminates TLS.
    pub tls: bool,
}

/// terminating identities and virtual hosts sharing a downstream socket.
#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Listener {
    pub binding: Binding,
    /// ordered from most to least specific SNI hostname.
    pub tls: Vec<Arc<ServerTls>>,
    /// every reserved listener hostname, including those with no attached rules.
    pub routes: Hosts<Router>,
}

impl Listener {
    /// prefer an exact SNI, then the longest wildcard, then an unrestricted listener.
    pub fn order_certificates(&mut self) {
        self.tls.sort_by_key(|tls| {
            let name = &tls.hostname;
            std::cmp::Reverse((!name.is_empty() && !name.starts_with("*."), name.len()))
        });
    }
}

/// downstream HTTP/1 and HTTP/2 server configured for one worker.
pub struct Server {
    /// worker-local routes and connection pools.
    pub service: Rc<ProxyService>,
    /// settings used after TCP admission, independent of listener ownership.
    nodelay: bool,
    /// bound incomplete TLS handshakes.
    handshake: Duration,
    engine: weiche_http::Server,
    /// time allowed to finish each request head.
    header: Duration,
}

impl Server {
    /// configure protocol limits on cleartext and ALPN-selected servers.
    pub fn new(service: ProxyService, config: &RuntimeConfig) -> Self {
        Self {
            engine: weiche_http::Server::new(
                config.http_max_headers,
                config.http_max_buffer,
                config.http2_max_concurrent_streams,
                config.http_header_timeout,
                config.downstream_idle_timeout,
                config.connection_drain_timeout,
            ),
            service: Rc::new(service),
            nodelay: config.tcp.nodelay,
            handshake: config.tls_handshake_timeout,
            header: config.http_header_timeout,
        }
    }
}

impl Worker {
    /// bind an HTTP socket and watch its certificate table until the accept loop drains.
    pub fn bind_http(
        &self,
        address: SocketAddr,
        listener: &Listener,
    ) -> io::Result<(HttpListener, Task)> {
        let socket = tcp::listen(address, &self.runtime.tcp, self.id)?;
        let binding = Rc::new(listener.binding.clone());
        let (certs, mut rx) = watch::channel(Rc::from(listener.tls.as_slice()));
        let http = HttpListener { binding: binding.clone(), certs };
        let admission = self.admission.clone();
        let server = self.server.clone();
        let protocol = self.proxy_protocol.clone();
        let drain = self.runtime.worker_drain_timeout;
        let task = async move {
            let (stop, guard) = shutdown::new();
            let guard = guard.into_watch();
            let mut connections = stream::FuturesUnordered::new();
            let result = tcp::accept(
                &admission,
                socket,
                &mut rx,
                &mut connections,
                |accepted, certs, permit| {
                    server.clone().serve(
                        binding.clone(),
                        certs.borrow().clone(),
                        accepted,
                        protocol.get(),
                        permit,
                        guard.clone(),
                    )
                },
            )
            .await;
            stop.request_shutdown();
            (result, tcp::drain(connections, drain))
        };
        Ok((http, task.boxed_local()))
    }
}

impl Server {
    /// retain admission through HTTP serving and any subsequent tunnel.
    async fn serve(
        self: Rc<Self>,
        listener: Rc<Binding>,
        certs: Rc<[Arc<ServerTls>]>,
        (stream, peer): (TcpStream, SocketAddr),
        proxy_protocol: bool,
        permit: Permit,
        guard: ShutdownWatch,
    ) {
        if guard.is_shutdown_requested() {
            return;
        }
        if let Err(error) = stream.set_nodelay(self.nodelay) {
            log!(
                warn,
                "failed to set tcp nodelay",
                peer = peer.to_string(),
                error = error.to_string()
            );
            return;
        }
        let negotiate = async {
            let peer = tcp::client_addr(
                &stream,
                peer,
                proxy_protocol,
                tcp::PROXY_HEADER_TIMEOUT,
            )
            .await
            .ok()?;
            if !listener.tls {
                let first = Instant::now() + self.header;
                let h2 = timeout_at(first, tcp::http2(&stream)).await.ok()?.ok()?;
                return Some((
                    peer,
                    Io::downstream(stream, Flow::http(Protocol::Http)),
                    h2,
                    None,
                    first,
                ));
            }
            let handshake = accept_tls(stream, &certs);
            let (stream, selected) = match timeout(self.handshake, handshake).await {
                Ok(Ok(stream)) => stream,
                Ok(Err(error)) => {
                    log!(
                        debug,
                        "tls handshake failed",
                        peer = peer.to_string(),
                        error = error.to_string()
                    );
                    return None;
                }
                Err(_) => {
                    log!(debug, "tls handshake timed out", peer = peer.to_string());
                    return None;
                }
            };
            let h2 = stream.negotiated_alpn() == Some(b"h2");
            Some((
                peer,
                Io::tls(stream),
                h2,
                Some(selected),
                Instant::now() + self.header,
            ))
        };
        let negotiated = tokio::select! {
            biased;
            _ = guard.shutdown_requested() => return,
            result = negotiate => result,
        };
        let Some((peer, stream, h2, tls_listener, first)) = negotiated else { return };
        drop(certs);
        let handler = Handler {
            service: &self.service,
            listener: &listener,
            tls_listener: tls_listener.as_deref(),
        };
        let result = if h2 {
            self.engine.serve_http2(stream, &handler, peer, &guard, first).await
        } else {
            self.engine.serve_http1(stream, &handler, peer, &guard, first).await
        };
        // a switched HTTP/1 connection keeps its admission slot through tunnel EOF.
        drop(permit);
        if let Err(error) = result {
            log!(
                debug,
                "http connection ended",
                peer = peer.to_string(),
                error = error.to_string()
            );
        }
    }
}

/// bind the routing context to one negotiated TCP or QUIC connection.
pub struct Handler<'a> {
    pub service: &'a ProxyService,
    pub listener: &'a Binding,
    pub tls_listener: Option<&'a str>,
}

impl Service for Handler<'_> {
    fn invalid_request(&self, peer: SocketAddr, request: &Request<()>) {
        drop(RequestGuard::new(
            self.service.metrics.as_ref(),
            self.listener,
            peer,
            request,
        ));
    }

    fn call(
        &self,
        peer: SocketAddr,
        request: Request<RequestBody>,
    ) -> impl Future<Output = io::Result<(Exchange, impl FnOnce())>> {
        let mut guard = RequestGuard::new(
            self.service.metrics.as_ref(),
            self.listener,
            peer,
            &request,
        );
        async move {
            let exchange = self
                .service
                .call(self.listener, self.tls_listener, peer, request, &mut guard)
                .await?;
            let status = exchange.status();
            Ok((exchange, move || guard.finish(status)))
        }
    }
}

/// a listener without a hostname also accepts clients that omit SNI.
async fn accept_tls(
    stream: TcpStream,
    certs: &[Arc<ServerTls>],
) -> io::Result<(TlsIo, String)> {
    let handshake = AcceptedTls::accept(stream, Flow::http(Protocol::Https)).await?;
    let tls = ServerTls::for_sni(certs, handshake.client_hello().server_name())
        .ok_or_else(|| io::Error::other("SNI does not match a listener hostname"))?;
    Ok((handshake.into_stream(tls.config()).await?, tls.hostname.clone()))
}
