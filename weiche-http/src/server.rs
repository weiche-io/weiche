//! drive pipelined requests, multiplexed streams and graceful connection shutdown.
use super::{Exchange, RequestBody, h1, h2, io::Io, wire::continue_response};
use asyncband::shutdown::ShutdownWatch;
use futures::{
    FutureExt, StreamExt, TryFutureExt,
    future::{Fuse, FusedFuture},
    stream,
};
use http::{Method, Request};
use http_kit_h1::Limits;
use std::{
    io,
    net::SocketAddr,
    time::{Duration, Instant},
};
use stellio::{
    self as runtime,
    time::{sleep_until, timeout, timeout_at},
};

/// a worker-local request handler. the callback runs only after the downstream
/// codec accepts the whole response. cancellation drops it without calling it.
pub trait Service {
    /// observe a decoded request rejected by HTTP/3 framing before routing.
    fn invalid_request(&self, _peer: SocketAddr, _request: &Request<()>) {}

    /// a peer reset can drop the returned future before its first poll.
    fn call(
        &self,
        peer: SocketAddr,
        request: Request<RequestBody>,
    ) -> impl Future<Output = io::Result<(Exchange, impl FnOnce())>>;
}

/// choose framing after application filters using the original downstream head.
/// construct the handler synchronously so an immediate reset is observable.
pub(super) fn route(
    service: &impl Service,
    peer: SocketAddr,
    request: Request<RequestBody>,
) -> impl Future<Output = io::Result<(Exchange, impl FnOnce())>> {
    let version = request.version();
    let head = request.method() == Method::HEAD;
    service.call(peer, request).map_ok(move |(mut exchange, complete)| {
        exchange.prepare(version, head);
        (exchange, complete)
    })
}

/// protocol limits shared by the connections of a worker.
pub struct Server {
    http1: Limits,
    http2: h2::Server,
    header: Duration,
    idle: Duration,
    drain: Duration,
}

impl Server {
    /// use the same header and buffering limits on all connections.
    pub fn new(
        max_headers: usize,
        max_buffer: usize,
        max_streams: u32,
        header: Duration,
        idle: Duration,
        drain: Duration,
    ) -> Self {
        Self {
            http1: h1::limits(max_headers, max_buffer),
            http2: h2::Server::new(max_streams, max_buffer),
            header,
            idle,
            drain,
        }
    }

    /// process pipelined requests in order, draining only the active exchange.
    pub async fn serve_http1(
        &self,
        io: Io,
        service: &impl Service,
        peer: SocketAddr,
        stopping: &ShutdownWatch,
        first: Instant,
    ) -> anyhow::Result<()> {
        let mut socket = h1::Socket::new(io, self.http1.clone());
        let mut shutdown = std::pin::pin!(stopping.shutdown_requested());
        let mut first = Some(first);
        let mut close_by = None;
        loop {
            let next = tokio::select! {
                biased;
                _ = &mut shutdown => break,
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
                let (exchange, complete) = {
                    let mut route = std::pin::pin!(route(
                        service,
                        peer,
                        request.map(RequestBody::from)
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
                let close = stopping.is_shutdown_requested();
                let (keep_alive, tunnel) = exchange
                    .deliver_with_tunnel(complete, async |response| {
                        socket.respond(&info, response, close).await
                    })
                    .await?;
                if let Some(tunnel) = tunnel {
                    tunnel.relay(&mut socket).await?;
                }
                Ok::<_, anyhow::Error>(keep_alive)
            });
            tokio::select! {
                result = &mut active => if !result? { break },
                _ = &mut shutdown => {
                    let end = Instant::now() + self.drain;
                    close_by = Some(end);
                    let _ = timeout_at(end, active).await;
                    break;
                }
            }
        }
        let end = close_by.unwrap_or_else(|| Instant::now() + self.drain);
        timeout_at(end, socket.close()).await??;
        Ok(())
    }

    /// keep polling the connection while individual streams wait for capacity.
    pub async fn serve_http2(
        &self,
        io: Io,
        service: &impl Service,
        peer: SocketAddr,
        stopping: &ShutdownWatch,
        first: Instant,
    ) -> anyhow::Result<()> {
        let mut connection = self.http2.serve(io);
        let mut shutdown = std::pin::pin!(stopping.shutdown_requested());
        let mut streams = stream::FuturesUnordered::new();
        let mut idle = std::pin::pin!(sleep_until(first).fuse());
        let mut cutoff = std::pin::pin!(Fuse::terminated());
        loop {
            // process available DATA and trailers before a newly accepted
            // request chooses framing. never wait for another socket read.
            tokio::select! {
                biased;
                _ = &mut shutdown, if cutoff.is_terminated() => {
                    connection.shutdown();
                    cutoff.as_mut().set(runtime::time::sleep(self.drain).fuse());
                }
                _ = &mut cutoff => return Ok(()),
                _ = &mut idle => return Ok(()),
                next = connection.accept() => {
                    let Some((request, respond)) = next? else { return Ok(()) };
                    idle.as_mut().set(Fuse::terminated());
                    streams.push(Self::request_http2(service, peer, request, respond).unwrap_or_else(move |error| {
                        tracing::debug!(%peer, %error, "http/2 stream ended");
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
        service: &impl Service,
        peer: SocketAddr,
        request: Request<h2::Receive>,
        stream: h2::Respond,
    ) -> anyhow::Result<()> {
        let request = request.map(RequestBody::http2);
        let mut interim = continue_response(&request);
        let (exchange, complete) = {
            let mut route = std::pin::pin!(route(service, peer, request));
            loop {
                tokio::select! {
                    biased;
                    _ = stream.stopped() => return Ok(()),
                    result = &mut route => break result?,
                    Some(response) = std::future::ready(interim.take()), if interim.is_some() => {
                        stream.inform(response)?;
                    }
                }
            }
        };
        exchange.deliver(complete, |response| stream.respond(response)).await
    }
}
