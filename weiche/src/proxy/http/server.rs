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
use super::{ProxyService, RequestBody, access::Access, h1, h2, wire::continue_response};
use asyncband::shutdown::{self, ShutdownWatch};
use futures::{
    FutureExt, StreamExt, TryFutureExt,
    future::{Fuse, FusedFuture},
    stream,
};
use http::Request;
use http_kit_h1::Limits;
use serde::{Deserialize, Serialize};
use std::{
    io,
    net::SocketAddr,
    rc::Rc,
    sync::Arc,
    time::{Duration, Instant},
};
use stellio::{
    self as runtime,
    net::TcpStream,
    time::{sleep_until, timeout, timeout_at},
};
use tokio::sync::watch;

/// identity shared by the socket, its live connections and the active router.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Binding {
    /// local socket address including the IPv4 or IPv6 bind address.
    pub address: SocketAddr,
    /// advertised port of the listener.
    pub port: u16,
    /// identity of the gateway that accepted the connection.
    pub gateway_uid: String,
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
    /// allow active exchanges to finish after shutdown.
    drain: Duration,
    /// HTTP/1 server with upgrade support.
    http1: Limits,
    /// time allowed to finish each request head.
    header: Duration,
    /// time allowed between requests.
    idle: Duration,
    /// HTTP/2 server with per-stream informational responses.
    http2: h2::Server,
}

impl Server {
    /// configure protocol limits on cleartext and ALPN-selected servers.
    pub fn new(service: ProxyService, config: &RuntimeConfig) -> Self {
        let http2 =
            h2::Server::new(config.http2_max_concurrent_streams, config.http_max_buffer);
        let http1 = h1::limits(config.http_max_headers, config.http_max_buffer);
        Self {
            http1,
            service: Rc::new(service),
            nodelay: config.tcp.nodelay,
            handshake: config.tls_handshake_timeout,
            drain: config.connection_drain_timeout,
            http2,
            header: config.http_header_timeout,
            idle: config.downstream_idle_timeout,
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
        let drain = self.drain;
        let owner = Owner { _permit: permit, tls_listener, drain, guard, first };
        let result = if h2 {
            self.serve_http2(stream, &listener, peer, &owner).await
        } else {
            self.serve_http1(stream, &listener, peer, &owner).await
        };
        if let Err(error) = result {
            log!(
                debug,
                "http connection ended",
                peer = peer.to_string(),
                error = error.to_string()
            );
        }
    }

    /// process pipelined requests in order, draining only the active exchange.
    async fn serve_http1(
        &self,
        io: Io,
        listener: &Binding,
        peer: SocketAddr,
        owner: &Owner,
    ) -> anyhow::Result<()> {
        let mut socket = h1::Socket::new(io, self.http1.clone());
        let mut stopping = std::pin::pin!(owner.guard.shutdown_requested());
        let mut first = Some(owner.first);
        let mut close_by = None;
        loop {
            let next = tokio::select! {
                biased;
                _ = &mut stopping => break,
                request = async {
                    let end = match first.take() {
                        Some(end) => end,
                        None => {
                            // idle expiry follows the same bounded FIN path as peer EOF.
                            match timeout(self.idle, socket.prefetch()).await {
                                Ok(Ok(true)) => {}
                                Ok(Err(error)) => return Err(error),
                                _ => return Ok(None),
                            }
                            Instant::now() + self.header
                        }
                    };
                    timeout_at(end, socket.request()).await?
                } => request?,
            };
            let Some((mut info, request)) = next else { break };
            let mut active = std::pin::pin!(async {
                let metric = self.service.measure(info.version);
                let mut access = Access::start(peer, &request);
                let mut exchange = {
                    let mut route = std::pin::pin!(self.service.call(
                        listener,
                        owner.tls_listener.as_deref(),
                        peer,
                        request.map(RequestBody::Incoming),
                        access.as_mut(),
                    ));
                    // only look ahead when the upload no longer owns the reader.
                    tokio::select! {
                        biased;
                        result = &mut route => result?,
                        more = socket.prefetch(), if socket.finished() => {
                            // FIN ends the request side only. the peer can still
                            // read the current response (RFC 9112 §9.6).
                            info.keep_alive &= more?;
                            route.await?
                        }
                    }
                };
                let tunnel = exchange.tunnel.take();
                let close = owner.guard.is_shutdown_requested();
                let status = exchange.response.status();
                if let Some(access) = access {
                    access.responded(status);
                }
                let keep_alive = exchange
                    .deliver(
                        || metric.finish(status),
                        async |response| socket.respond(&info, response, close).await,
                    )
                    .await?;
                if let Some(tunnel) = tunnel {
                    tunnel.relay(&mut socket).await?;
                }
                Ok::<_, anyhow::Error>(keep_alive)
            });
            tokio::select! {
                result = &mut active => if !result? { break },
                _ = &mut stopping => {
                    let end = Instant::now() + owner.drain;
                    close_by = Some(end);
                    let _ = timeout_at(end, active).await;
                    break;
                }
            }
        }
        let end = close_by.unwrap_or_else(|| Instant::now() + owner.drain);
        timeout_at(end, socket.close()).await??;
        Ok(())
    }

    /// keep polling the connection while individual streams wait for capacity.
    async fn serve_http2(
        &self,
        io: Io,
        listener: &Binding,
        peer: SocketAddr,
        owner: &Owner,
    ) -> anyhow::Result<()> {
        let mut connection = self.http2.serve(io);
        let mut stopping = std::pin::pin!(owner.guard.shutdown_requested());
        let mut streams = stream::FuturesUnordered::new();
        let mut idle = std::pin::pin!(sleep_until(owner.first).fuse());
        let mut cutoff = std::pin::pin!(Fuse::terminated());
        loop {
            // process available DATA and trailers before a newly accepted
            // request chooses framing. never wait for another socket read.
            tokio::select! {
                biased;
                _ = &mut stopping, if cutoff.is_terminated() => {
                    connection.shutdown();
                    cutoff.as_mut().set(runtime::time::sleep(owner.drain).fuse());
                }
                _ = &mut cutoff => return Ok(()),
                _ = &mut idle => return Ok(()),
                next = connection.accept() => {
                    let Some((request, respond)) = next? else { return Ok(()) };
                    idle.as_mut().set(Fuse::terminated());
                    streams.push(self.request_http2(listener, peer, owner, request, respond).unwrap_or_else(move |error| {
                        log!(debug, "http/2 stream ended", peer = peer.to_string(), error = error.to_string());
                    }));
                }
                Some(()) = streams.next(), if !streams.is_empty() => {
                    if streams.is_empty() {
                        idle.as_mut().set(sleep_until(Instant::now() + self.idle).fuse());
                    }
                },
            }
        }
    }

    /// cancel routing on peer reset and keep the stream budget through delivery.
    async fn request_http2(
        &self,
        listener: &Binding,
        peer: SocketAddr,
        owner: &Owner,
        request: Request<h2::Receive>,
        stream: h2::Respond,
    ) -> anyhow::Result<()> {
        let metric = self.service.measure(request.version());
        let mut access = Access::start(peer, &request);
        let request = request.map(RequestBody::http2);
        let mut interim = continue_response(&request);
        let exchange = {
            let mut route = std::pin::pin!(self.service.call(
                listener,
                owner.tls_listener.as_deref(),
                peer,
                request,
                access.as_mut()
            ));
            loop {
                tokio::select! {
                    biased;
                    _ = stream.failed() => return Ok(()),
                    result = &mut route => break result?,
                    Some(response) = std::future::ready(interim.take()), if interim.is_some() => {
                        stream.inform(response)?;
                    }
                }
            }
        };
        let status = exchange.response.status();
        if let Some(access) = access {
            access.responded(status);
        }
        exchange
            .deliver(|| metric.finish(status), |response| stream.respond(response))
            .await
    }
}

/// admission and listener shutdown state shared with an upgraded connection.
struct Owner {
    /// hostname pattern selected during TLS negotiation, including the empty catch-all.
    tls_listener: Option<String>,
    /// keep the downstream capacity reserved through tunnel EOF.
    _permit: Permit,
    /// observe shutdown while the listener owns the connection task.
    guard: ShutdownWatch,
    /// grace period for a tunnel that is still transferring bytes.
    drain: Duration,
    /// protocol detection and initial request share this deadline.
    first: Instant,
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
