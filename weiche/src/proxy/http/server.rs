//! serve downstream HTTP/1 and HTTP/2 connections on their owning runtime.
use super::super::super::log;
use super::super::{
    super::ir::{Binding, Listener, ServerTls},
    admission::Permit,
    config::RuntimeConfig,
    io::{AcceptedTls, Io, TlsIo},
    net::tcp,
    worker::{HttpListener, Task, Worker},
};
use super::{ProxyService, RequestBody, access::Access, h1, h2, wire::continue_response};
use futures::{
    FutureExt, StreamExt, TryFutureExt,
    future::{Fuse, FusedFuture},
    stream,
};
use http::Request;
use http_kit_h1::Limits;
use std::{io, net::SocketAddr, rc::Rc, sync::Arc, time::Duration};
use stellio::{
    self as runtime,
    net::TcpStream,
    time::{timeout, timeout_at},
};
use tokio::io::AsyncWriteExt;
use tokio::sync::watch;

/// downstream HTTP/1 and HTTP/2 server configured for one worker.
pub struct Server {
    /// worker-local routes and connection pools.
    pub service: Rc<ProxyService>,
    /// HTTP/1 server with upgrade support.
    http1: Limits,
    /// HTTP/2 server with per-stream informational responses.
    http2: h2::Server,
}

impl Server {
    /// configure protocol limits on cleartext and ALPN-selected servers.
    pub fn new(service: ProxyService, config: &RuntimeConfig) -> Self {
        let http2 =
            h2::Server::new(config.http2_max_concurrent_streams, config.http_max_buffer);
        let http1 = h1::limits(config);
        Self { http1, service: Rc::new(service), http2 }
    }
}

impl Worker {
    /// bind an HTTP socket and watch its certificate table until the accept loop drains.
    pub fn bind_http(
        self: &Rc<Self>,
        address: SocketAddr,
        listener: &Listener,
    ) -> io::Result<(HttpListener, Task)> {
        let socket = tcp::listen(address, &self.runtime.tcp, self.id)?;
        let binding = Rc::new(listener.binding());
        let (certs, mut rx) = watch::channel(Rc::from(listener.tls.as_slice()));
        let http = HttpListener { binding: binding.clone(), certs };
        let worker = self.clone();
        let task = async move {
            let (connections, _) = watch::channel(false);
            // track active connections and tunnels through listener shutdown.
            tcp::accept(
                &worker.admission,
                &socket,
                &mut rx,
                &mut stream::empty::<()>(),
                |accepted, certs, permit, _| {
                    let connection = worker.clone().serve(
                        binding.clone(),
                        certs.borrow().clone(),
                        accepted,
                        worker.proxy_protocol.get(),
                        permit,
                        connections.subscribe(),
                    );
                    runtime::spawn(connection).detach();
                },
            )
            .await?;
            connections.send_replace(true);
            let _ =
                timeout(worker.runtime.worker_drain_timeout, connections.closed()).await;
            Ok(())
        };
        Ok((http, task.boxed_local()))
    }

    /// retain admission through HTTP serving and any subsequent tunnel.
    pub async fn serve(
        self: Rc<Self>,
        listener: Rc<Binding>,
        certs: Rc<[Arc<ServerTls>]>,
        (stream, peer): (TcpStream, SocketAddr),
        proxy_protocol: bool,
        permit: Permit,
        mut shutdown: watch::Receiver<bool>,
    ) {
        if *shutdown.borrow() || shutdown.has_changed().unwrap_or(true) {
            return;
        }
        if let Err(error) = stream.set_nodelay(self.runtime.tcp.nodelay) {
            log!(
                warn,
                "failed to set tcp nodelay",
                peer = peer.to_string(),
                error = error.to_string()
            );
            return;
        }
        let peer = tokio::select! {
            _ = shutdown.changed() => return,
            result = tcp::client_addr(&stream, peer, proxy_protocol, tcp::PROXY_HEADER_TIMEOUT) => match result {
                Ok(peer) => peer,
                Err(_) => return,
            },
        };
        let (stream, h2, tls_listener) = if listener.tls {
            let (stream, selected) = tokio::select! {
                _ = shutdown.changed() => return,
                result = timeout(self.runtime.tls_handshake_timeout, accept_tls(stream, &certs)) => match result {
                    Ok(Ok(stream)) => stream,
                    Ok(Err(error)) => {
                        log!(debug, "tls handshake failed", peer = peer.to_string(), error = error.to_string());
                        return;
                    }
                    Err(_) => {
                        log!(debug, "tls handshake timed out", peer = peer.to_string());
                        return;
                    }
                },
            };
            let h2 = stream.negotiated_alpn() == Some(b"h2");
            (Io::tls(stream), h2, Some(selected))
        } else {
            let h2 = tokio::select! {
                _ = shutdown.changed() => return,
                result = tcp::http2(&stream) => match result {
                    Ok(h2) => h2,
                    Err(_) => return,
                },
            };
            (Io::downstream(stream), h2, None)
        };
        drop(certs);
        let drain = self.runtime.connection_drain_timeout;
        let owner = Owner {
            _permit: permit,
            tls_listener,
            drain,
            shutdown: shutdown.clone(),
        };
        let result = if h2 {
            self.server
                .serve_http2(stream, &listener, peer, &owner, shutdown)
                .await
        } else {
            self.server
                .serve_http1(stream, &listener, peer, &owner, shutdown)
                .await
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
}

impl Server {
    /// process pipelined requests in order, draining only the active exchange.
    async fn serve_http1(
        &self,
        io: Io,
        listener: &Binding,
        peer: SocketAddr,
        owner: &Owner,
        mut shutdown: watch::Receiver<bool>,
    ) -> anyhow::Result<()> {
        let mut socket = h1::Socket::new(io, self.http1.clone());
        loop {
            let next = tokio::select! {
                biased;
                _ = shutdown.changed() => break,
                request = socket.request() => request?,
            };
            let Some((mut info, request)) = next else { break };
            let mut active = std::pin::pin!(async {
                let metric = self.service.measure(info.version);
                let mut access = Access::start(peer, &request);
                let exchange = {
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
                        more = socket.readable(), if socket.finished() => {
                            // FIN ends the request side only. the peer can still
                            // read the current response (RFC 9112 §9.6).
                            info.keep_alive &= more?;
                            route.await?
                        }
                    }
                };
                let status = exchange.response.status();
                if let Some(access) = access {
                    access.responded(status);
                }
                let close = *owner.shutdown.borrow();
                let write = socket.respond(&info, exchange.response, close);
                let keep_alive = match exchange.deadline {
                    Some(end) => timeout_at(end, write).await?,
                    None => write.await,
                }?;
                metric.finish(status);
                if let Some(tunnel) = exchange.tunnel {
                    tunnel.relay(&mut socket).await?;
                }
                Ok::<_, anyhow::Error>(keep_alive)
            });
            tokio::select! {
                result = &mut active => if !result? { break },
                _ = shutdown.changed() => {
                    let _ = timeout(owner.drain, active).await;
                    break;
                }
            }
        }
        socket.shutdown().await?;
        Ok(())
    }

    /// keep polling the connection while individual streams wait for capacity.
    async fn serve_http2(
        &self,
        io: Io,
        listener: &Binding,
        peer: SocketAddr,
        owner: &Owner,
        mut shutdown: watch::Receiver<bool>,
    ) -> anyhow::Result<()> {
        let mut connection = self.http2.serve(io);
        let mut streams = stream::FuturesUnordered::new();
        let mut cutoff = std::pin::pin!(Fuse::terminated());
        loop {
            // process available DATA and trailers before a newly accepted
            // request chooses framing. never wait for another socket read.
            tokio::select! {
                biased;
                _ = shutdown.changed(), if cutoff.is_terminated() => {
                    connection.shutdown();
                    cutoff.as_mut().set(runtime::time::sleep(owner.drain).fuse());
                }
                _ = &mut cutoff => return Ok(()),
                next = connection.accept() => {
                    let Some((request, respond)) = next? else { return Ok(()) };
                    streams.push(self.request_http2(listener, peer, owner, request, respond).unwrap_or_else(move |error| {
                        log!(debug, "http/2 stream ended", peer = peer.to_string(), error = error.to_string());
                    }));
                }
                Some(()) = streams.next(), if !streams.is_empty() => {},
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
        let write = stream.respond(exchange.response);
        match exchange.deadline {
            Some(end) => timeout_at(end, write).await?,
            None => write.await,
        }?;
        metric.finish(status);
        Ok(())
    }
}

/// admission and listener shutdown state shared with an upgraded connection.
struct Owner {
    /// hostname pattern selected during TLS negotiation, including the empty catch-all.
    tls_listener: Option<String>,
    /// keep the downstream capacity reserved through tunnel EOF.
    _permit: Permit,
    /// observe removal of the accepting listener.
    shutdown: watch::Receiver<bool>,
    /// grace period for a tunnel that is still transferring bytes.
    drain: Duration,
}

/// a listener without a hostname also accepts clients that omit SNI.
async fn accept_tls(
    stream: TcpStream,
    certs: &[Arc<ServerTls>],
) -> io::Result<(TlsIo, String)> {
    let handshake = AcceptedTls::accept(stream).await?;
    let tls = ServerTls::for_sni(certs, handshake.client_hello().server_name())
        .ok_or_else(|| io::Error::other("SNI does not match a listener hostname"))?;
    Ok((handshake.into_stream(tls.config()).await?, tls.hostname.clone()))
}
