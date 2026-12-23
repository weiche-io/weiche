//! request dispatch and conservative retry over the worker's connection pool.
use super::super::{
    RequestBody, ResponseBody,
    body::ResponseKind,
    h1::{self, Reply},
};
use super::{
    super::Protocol,
    deadline::TimedBody,
    http1::{Lease, ResponseSlot},
    http2::Http2Lease,
    pool::{ConnectionPool, Endpoint},
    upgrade::{Tunnel, Upgrade},
};
use bytes::Bytes;
use futures::future::LocalBoxFuture;
use http::{HeaderMap, Request, Response, StatusCode, Version};
use http_body_util::Full;
use std::{
    future::poll_fn,
    io,
    mem::DropGuard,
    pin::{Pin, pin},
    rc::{Rc, Weak},
    task::Poll,
    time::{Duration, Instant},
};

/// HTTP/1 stops at response EOF. an HTTP/2 stream can outlive the response.
pub enum Upload {
    Http1(Weak<h1::Upload>),
    Http2 {
        writer: LocalBoxFuture<'static, anyhow::Result<()>>,
        _lease: Rc<Http2Lease>,
        grace: Duration,
    },
}

impl Upload {
    /// only HTTP/2 permits the upload to continue after response delivery.
    pub async fn finish(self, deadline: Option<Instant>) {
        if let Self::Http2 { writer, grace, _lease } = self {
            let end = Instant::now() + grace;
            let end = deadline.map_or(end, |limit| end.min(limit));
            let _ = stellio::time::timeout_at(end, writer).await;
        }
    }

    /// never retain the HTTP/1 writer across a yield. the response can release
    /// its lease before the downstream transport finishes flushing.
    async fn progress(&mut self) {
        match self {
            Self::Http1(writer) => {
                poll_fn(|cx| {
                    let Some(writer) = writer.upgrade() else { return Poll::Ready(()) };
                    writer.borrow_mut().as_mut().poll(cx)
                })
                .await
            }
            Self::Http2 { writer, .. } => {
                let _ = writer.await;
            }
        }
    }
}

/// a switched connection cannot simultaneously have an HTTP upload.
enum Pending {
    None,
    Upload(Upload),
    Tunnel(Box<Tunnel>),
}

/// a response and all remaining work for its exchange. filters may edit
/// headers, but only delivery can consume the body and its live upload.
pub struct Exchange {
    response: Response<ResponseBody>,
    pending: Pending,
    deadline: Option<Instant>,
}

impl Exchange {
    /// retain the upload until the response is delivered or abandoned.
    pub(super) fn upstream(
        response: Response<ResponseBody>,
        upload: Option<Upload>,
        deadline: Option<Instant>,
    ) -> Self {
        Self {
            response,
            pending: upload.map_or(Pending::None, Pending::Upload),
            deadline,
        }
    }

    /// response selected for delivery or retry.
    pub fn status(&self) -> StatusCode {
        self.response.status()
    }

    /// apply response filters before the downstream codec chooses framing.
    pub fn headers_mut(&mut self) -> &mut HeaderMap {
        self.response.headers_mut()
    }

    /// use the original downstream method and version after routing.
    pub(crate) fn prepare(&mut self, version: Version, head: bool) {
        super::super::wire::prepare_response(&mut self.response, version, head);
        // filters may have stripped the negotiated hop-by-hop fields.
        if let Pending::Tunnel(tunnel) = &self.pending {
            tunnel.restore(self.response.headers_mut());
        }
    }

    /// an informational response can still be blocked when the upstream replies.
    pub(crate) async fn interim<T>(
        &mut self,
        write: Pin<&mut impl Future<Output = T>>,
    ) -> io::Result<T> {
        Self::write(write, &mut self.pending, self.deadline).await
    }

    /// poll the request writer even while a downstream write stalls. a late
    /// upload error cannot replace the response already selected for delivery.
    async fn write<T>(
        mut write: Pin<&mut impl Future<Output = T>>,
        pending: &mut Pending,
        end: Option<Instant>,
    ) -> io::Result<T> {
        // keep the downstream future in one place across the upload race and timer.
        let drive = async {
            if let Pending::Upload(active) = pending {
                tokio::select! {
                    result = &mut write => return result,
                    _ = active.progress() => *pending = Pending::None,
                }
            }
            write.as_mut().await
        };
        match end {
            Some(end) => stellio::time::timeout_at(end, drive).await,
            None => Ok(drive.await),
        }
    }

    /// complete accounting when the downstream codec accepts the final frame.
    pub async fn deliver<T>(
        self,
        complete: impl FnOnce(),
        send: impl AsyncFnOnce(Response<ResponseBody>) -> anyhow::Result<T>,
    ) -> anyhow::Result<T> {
        self.deliver_with_tunnel(complete, send)
            .await
            .map(|(result, _)| result)
    }

    /// transfer a switched socket to the HTTP/1 driver only after a successful 101.
    pub(crate) async fn deliver_with_tunnel<T>(
        mut self,
        complete: impl FnOnce(),
        send: impl AsyncFnOnce(Response<ResponseBody>) -> anyhow::Result<T>,
    ) -> anyhow::Result<(T, Option<Box<Tunnel>>)> {
        let result =
            Self::write(pin!(send(self.response)), &mut self.pending, self.deadline)
                .await??;
        complete();
        match self.pending {
            Pending::Tunnel(tunnel) => return Ok((result, Some(tunnel))),
            Pending::Upload(upload) => upload.finish(self.deadline).await,
            Pending::None => {}
        }
        Ok((result, None))
    }

    /// complete a local response without an upstream transport or attempt deadline.
    pub fn local(status: StatusCode, content: impl Into<Bytes>) -> Self {
        let body = Full::new(content.into());
        let mut response = Response::new(ResponseBody(ResponseKind::Full(body)));
        *response.status_mut() = status;
        Self { response, pending: Pending::None, deadline: None }
    }
}

/// admission preserves the protocol's ownership rules until the first poll.
pub enum Sender<'a> {
    /// an idle socket can be returned untouched or replaced after a stale write.
    Http1 {
        pool: &'a ConnectionPool,
        endpoint: &'a Rc<Endpoint>,
        lease: DropGuard<Lease, fn(Lease)>,
    },
    /// one independent stream on a shared connection.
    Http2(Rc<Http2Lease>),
}

impl ConnectionPool {
    /// reserve a sender before inspecting any downstream body frames.
    pub async fn admit<'a>(
        &'a self,
        endpoint: &'a Rc<Endpoint>,
        reuse: bool,
    ) -> anyhow::Result<Sender<'a>> {
        match endpoint.origin.protocol {
            Protocol::Http1 => {
                let lease = self.acquire(endpoint.clone(), reuse).await?;
                Ok(Sender::Http1 {
                    pool: self,
                    endpoint,
                    lease: DropGuard::new(lease, Lease::recycle),
                })
            }
            Protocol::Http2 => Ok(Sender::Http2(self.acquire_http2(endpoint).await?)),
        }
    }
}

impl Sender<'_> {
    /// take ownership on first poll and restore only a provably unsent upload.
    pub async fn send(
        self,
        pending: &mut Option<Request<RequestBody>>,
        upgrade: &mut Option<Upgrade>,
        end: Option<Instant>,
        replace_stale: bool,
    ) -> anyhow::Result<Exchange> {
        match self {
            Self::Http1 { pool, endpoint, lease } => {
                let mut lease = DropGuard::dismiss(lease);
                loop {
                    match lease.socket().send(pending).await {
                        Ok(response) => return lease.response(response, upgrade, end),
                        Err(error) => {
                            if !replace_stale || !lease.reused || pending.is_none() {
                                return Err(error);
                            }
                            drop(lease);
                            lease = pool.acquire(endpoint.clone(), false).await?;
                        }
                    }
                }
            }
            Self::Http2(lease) => lease.send(pending, end).await,
        }
    }
}

impl Lease {
    /// a successful upgrade transfers the socket to the tunnel instead of the body.
    fn response(
        self,
        Reply { response, keep_alive, upload }: Reply,
        upgrade: &mut Option<Upgrade>,
        end: Option<Instant>,
    ) -> anyhow::Result<Exchange> {
        if response.status() == StatusCode::SWITCHING_PROTOCOLS {
            let offer = upgrade
                .take()
                .ok_or_else(|| anyhow::anyhow!("unexpected backend upgrade"))?;
            let tunnel = offer.accept(&response, self)?;
            // all bytes after a 101 belong to the tunnel.
            return Ok(Exchange {
                response: response
                    .map(|_| ResponseBody(ResponseKind::Full(Full::default()))),
                pending: Pending::Tunnel(Box::new(tunnel)),
                deadline: end,
            });
        }
        let writer = upload.as_ref().map(|writer| Upload::Http1(Rc::downgrade(writer)));
        let slot = if keep_alive && upload.is_none() {
            ResponseSlot::Reuse(self)
        } else {
            ResponseSlot::Close { _lease: self, _upload: upload }
        };
        let response = response.map(|body| {
            ResponseBody(ResponseKind::Http1(TimedBody::new(body, slot, end)))
        });
        Ok(Exchange::upstream(response, writer, end))
    }
}
