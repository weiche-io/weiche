//! serve downstream HTTP/1 and HTTP/2 connections on their owning runtime.
use super::super::super::log;
use super::super::{
    super::ir::{Binding, Listener, ServerTls},
    admission::Permit,
    config::RuntimeConfig,
    io::{AcceptedTls, Io, TlsIo},
    net::tcp,
    stopped,
    up::Tunnel,
    worker::{HttpListener, Task, Worker},
};
use super::{
    ProxyService, RequestBody,
    access::Access,
    h2::{Receive, send},
    timing::MeasuredBody,
    wire::continue_response,
};
use bytes::Bytes;
use futures::{
    FutureExt, StreamExt, TryFutureExt,
    future::{Fuse, FusedFuture},
    stream,
};
use h2::{
    RecvStream,
    server::{Builder, SendResponse},
};
use http::{Request, Response};
use hyper::body::Body;
use hyper::{server::conn::http1, service::service_fn};
use hyper_util::rt::TokioIo;
use std::{future::poll_fn, io, net::SocketAddr, rc::Rc, sync::Arc, time::Duration};
use stellio::{
    self as runtime,
    net::TcpStream,
    time::{timeout, timeout_at},
};
use tokio::sync::watch;

/// downstream HTTP/1 and HTTP/2 server configured for one worker.
pub struct Server {
    /// worker-local routes and connection pools.
    pub service: Rc<ProxyService>,
    /// HTTP/1 server with upgrade support.
    http1: http1::Builder,
    /// HTTP/2 server with per-stream informational responses.
    http2: Builder,
}

impl Server {
    /// configure protocol limits on cleartext and ALPN-selected servers.
    pub fn new(service: ProxyService, config: &RuntimeConfig) -> Self {
        let mut http2 = Builder::new();
        http2
            .max_concurrent_streams(config.http2_max_concurrent_streams)
            .max_send_buffer_size(config.http_max_buffer)
            .max_header_list_size(config.http_max_buffer as u32);
        let mut http1 = http1::Builder::new();
        http1
            .max_headers(config.http_max_headers)
            .max_buf_size(config.http_max_buffer);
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
            // hyper connections run independently so upgraded tunnels can finish draining.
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
        let owner = Rc::new(Owner {
            _permit: permit,
            tls_listener,
            shutdown: shutdown.clone(),
            drain,
        });
        if h2 {
            if let Err(error) = self
                .server
                .serve_http2(stream, &listener, peer, &owner, shutdown)
                .await
            {
                log!(
                    debug,
                    "http/2 connection ended",
                    peer = peer.to_string(),
                    error = error.to_string()
                );
            }
            return;
        }
        let service = service_fn(|request| {
            let version = request.version();
            let metric = self.server.service.measure(version);
            let mut access = Access::start(peer, &request);
            let service = self.server.service.clone();
            let listener = listener.clone();
            let owner = owner.clone();
            async move {
                let exchange = service
                    .call(
                        &listener,
                        owner.tls_listener.as_deref(),
                        peer,
                        request.map(RequestBody::Incoming),
                        access.as_mut(),
                    )
                    .await?;
                if let Some(access) = access {
                    access.responded(exchange.response.status());
                }
                if let Some(tunnel) = exchange.tunnel {
                    runtime::spawn(owner.relay(tunnel)).detach();
                }
                Ok::<_, io::Error>(MeasuredBody::wrap(exchange.response, metric))
            }
        });
        let mut connection = std::pin::pin!(
            self.server.http1.serve_connection(stream, service).with_upgrades()
        );
        tokio::select! {
            result = &mut connection => {
                if let Err(error) = result {
                    log!(debug, "http connection ended", peer = peer.to_string(), error = error.to_string());
                }
            }
            _ = shutdown.changed() => {
                connection.as_mut().graceful_shutdown();
                let _ = timeout(drain, connection).await;
            }
        }
    }
}

impl Server {
    /// keep polling the connection while individual streams wait for capacity.
    async fn serve_http2(
        &self,
        io: Io,
        listener: &Binding,
        peer: SocketAddr,
        owner: &Owner,
        mut shutdown: watch::Receiver<bool>,
    ) -> anyhow::Result<()> {
        let mut connection = tokio::select! {
            _ = shutdown.changed() => return Ok(()),
            result = self.http2.handshake(TokioIo::new(io)) => result?,
        };
        let mut streams = stream::FuturesUnordered::new();
        let mut cutoff = std::pin::pin!(Fuse::terminated());
        loop {
            tokio::select! {
                _ = shutdown.changed(), if cutoff.is_terminated() => {
                    connection.graceful_shutdown();
                    cutoff.as_mut().set(runtime::time::sleep(owner.drain).fuse());
                }
                _ = &mut cutoff => return Ok(()),
                Some(()) = streams.next(), if !streams.is_empty() => {},
                next = connection.accept() => {
                    let Some((request, respond)) = next.transpose()? else { return Ok(()) };
                    streams.push(self.request_http2(listener, peer, owner, request, respond).unwrap_or_else(move |error| {
                        log!(debug, "http/2 stream ended", peer = peer.to_string(), error = error.to_string());
                    }));
                }
            }
        }
    }

    /// cancel routing on peer reset and keep the stream budget through delivery.
    async fn request_http2(
        &self,
        listener: &Binding,
        peer: SocketAddr,
        owner: &Owner,
        request: Request<RecvStream>,
        mut respond: SendResponse<Bytes>,
    ) -> anyhow::Result<()> {
        let metric = self.service.measure(request.version());
        let mut access = Access::start(peer, &request);
        let (mut head, stream) = request.into_parts();
        let body = Receive::new(stream, &mut head.headers);
        let request = Request::from_parts(head, RequestBody::http2(body));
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
                    _ = poll_fn(|cx| respond.poll_reset(cx)) => return Ok(()),
                    result = &mut route => break result?,
                    Some(response) = std::future::ready(interim.take()), if interim.is_some() => {
                        respond.send_informational(response)?;
                    }
                }
            }
        };
        let status = exchange.response.status();
        if let Some(access) = access {
            access.responded(status);
        }
        let (head, body) = exchange.response.into_parts();
        let empty = body.is_end_stream();
        let tx = respond.send_response(Response::from_parts(head, ()), empty)?;
        if !empty {
            let write = send(tx, body);
            match exchange.deadline {
                Some(end) => timeout_at(end, write).await?,
                None => write.await,
            }?;
        }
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

impl Owner {
    /// relay locally and preserve the listener's normal drain interval on shutdown.
    async fn relay(self: Rc<Self>, tunnel: Tunnel) {
        let mut relay = std::pin::pin!(tunnel.relay());
        let result = tokio::select! {
            result = &mut relay => result,
            _ = stopped(self.shutdown.clone()) => match timeout(self.drain, relay).await {
                Ok(result) => result,
                Err(_) => return,
            },
        };
        if let Err(error) = result {
            log!(debug, "http tunnel ended", error = error.to_string());
        }
    }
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
