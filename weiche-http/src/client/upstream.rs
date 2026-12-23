//! request dispatch and conservative retry over the worker's connection pool.
use super::super::{
    RequestBody, ResponseBody,
    body::ResponseKind,
    h1::{self, Reply},
};
use super::{
    super::Protocol,
    deadline::TimedBody,
    http1::{Lease, PooledBody},
    http2::Http2Lease,
    pool::{ConnectionPool, Endpoint},
    upgrade::{Tunnel, Upgrade},
};
use bytes::Bytes;
use futures::future::LocalBoxFuture;
use http::{Request, Response, StatusCode};
use http_body_util::Full;
use std::{
    future::poll_fn,
    io,
    mem::DropGuard,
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

/// a response with its streaming budget and optional upgraded transport.
pub struct Exchange {
    /// downstream response with its local payload or leased backend body.
    pub response: Response<ResponseBody>,
    /// dedicated connection after a validated switching response.
    pub(crate) tunnel: Option<Tunnel>,
    /// an early response can still have a live request writer.
    pub(super) upload: Option<Upload>,
    /// absolute cutoff for streaming and flushing the response.
    pub(super) deadline: Option<Instant>,
}

impl Exchange {
    /// reapply the negotiated fields after the caller has filtered the response.
    pub fn restore_upgrade(&mut self) {
        if let Some(tunnel) = &self.tunnel {
            tunnel.restore(self.response.headers_mut());
        }
    }

    /// an informational response can still be blocked when the upstream replies.
    pub(crate) async fn interim<T>(
        &mut self,
        write: impl Future<Output = T>,
    ) -> io::Result<T> {
        Self::write(write, &mut self.upload, self.deadline).await
    }

    /// poll the request writer even while a downstream write stalls. a late
    /// upload error cannot replace the response already selected for delivery.
    async fn write<T>(
        write: impl Future<Output = T>,
        upload: &mut Option<Upload>,
        end: Option<Instant>,
    ) -> io::Result<T> {
        let write = async {
            let mut write = std::pin::pin!(write);
            if let Some(active) = upload {
                tokio::select! {
                    result = &mut write => return result,
                    _ = active.progress() => *upload = None,
                }
            }
            write.await
        };
        match end {
            Some(end) => stellio::time::timeout_at(end, write).await,
            None => Ok(write.await),
        }
    }

    /// complete accounting when the downstream codec accepts the final frame.
    pub async fn deliver<T>(
        mut self,
        complete: impl FnOnce(),
        send: impl AsyncFnOnce(Response<ResponseBody>) -> anyhow::Result<T>,
    ) -> anyhow::Result<T> {
        let write = send(self.response);
        let result = Self::write(write, &mut self.upload, self.deadline).await??;
        complete();
        if let Some(upload) = self.upload {
            upload.finish(self.deadline).await;
        }
        Ok(result)
    }

    /// complete a local response without an upstream transport or attempt deadline.
    pub fn local(status: StatusCode, content: impl Into<Bytes>) -> Self {
        let body = Full::new(content.into());
        let mut response = Response::new(ResponseBody(ResponseKind::Full(body)));
        *response.status_mut() = status;
        Self {
            response,
            tunnel: None,
            upload: None,
            deadline: None,
        }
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
        mut self,
        Reply { response, keep_alive, upload }: Reply,
        upgrade: &mut Option<Upgrade>,
        end: Option<Instant>,
    ) -> anyhow::Result<Exchange> {
        let writer = upload.as_ref().map(|writer| Upload::Http1(Rc::downgrade(writer)));
        self.upload = upload;
        let (response, tunnel) = if response.status() == StatusCode::SWITCHING_PROTOCOLS {
            let offer = upgrade
                .take()
                .ok_or_else(|| anyhow::anyhow!("unexpected backend upgrade"))?;
            let tunnel = offer.accept(&response, self)?;
            (response.map(PooledBody::upgraded), Some(tunnel))
        } else {
            (PooledBody::attach(response, self, keep_alive), None)
        };
        Ok(Exchange {
            response: response
                .map(|body| ResponseBody(ResponseKind::Http1(TimedBody::new(body, end)))),
            tunnel,
            upload: writer,
            deadline: end,
        })
    }
}
