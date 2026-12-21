//! request dispatch and conservative retry over the worker's connection pool.
use super::super::http::{RequestBody, ResponseBody, wire::decode_response};
use super::{
    super::super::ir::Protocol,
    deadline::TimedBody,
    http1::Lease,
    http2::Http2Lease,
    pool::{ConnectionPool, Endpoint, PooledBody},
    upgrade::{Tunnel, Upgrade},
};
use bytes::Bytes;
use http::{Request, Response, StatusCode};
use http_body_util::Full;
use hyper::body::Incoming;
use std::{mem::DropGuard, rc::Rc, time::Instant};

/// a response with its streaming budget and optional upgraded transport.
pub struct Exchange {
    /// downstream response with its local payload or leased backend body.
    pub response: Response<ResponseBody>,
    /// dedicated connection after a validated switching response.
    pub tunnel: Option<Tunnel>,
    /// absolute cutoff for streaming and flushing the response.
    pub deadline: Option<Instant>,
}

impl Exchange {
    /// complete a local response without an upstream transport or attempt deadline.
    pub fn local(status: StatusCode, content: impl Into<Bytes>) -> Self {
        let body = Full::new(content.into());
        let mut response = Response::new(ResponseBody::Full(body));
        *response.status_mut() = status;
        Self { response, tunnel: None, deadline: None }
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
        match endpoint.key.protocol {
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
                    match lease.send(pending, end).await {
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
    /// decode response framing before the socket can become idle.
    async fn send(
        &mut self,
        pending: &mut Option<Request<RequestBody>>,
        end: Option<Instant>,
    ) -> anyhow::Result<Response<Incoming>> {
        let request = pending
            .take()
            .expect("pending upload")
            .map(|body| TimedBody::new(body, end));
        let mut response = match self.sender().try_send_request(request).await {
            Ok(response) => response,
            Err(mut error) => {
                // hyper returns a message only if it never dispatched it.
                if let Some(request) = error.take_message() {
                    let (head, body) = request.into_parts();
                    *pending = Some(Request::from_parts(head, body.into_inner()?));
                }
                return Err(error.into_error().into());
            }
        };
        decode_response(response.headers_mut())?;
        Ok(response)
    }

    /// a successful upgrade transfers the driver to the tunnel instead of the body.
    fn response(
        self,
        mut response: Response<Incoming>,
        upgrade: &mut Option<Upgrade>,
        end: Option<Instant>,
    ) -> anyhow::Result<Exchange> {
        let (response, tunnel) = if response.status() == StatusCode::SWITCHING_PROTOCOLS {
            let offer = upgrade
                .take()
                .ok_or_else(|| anyhow::anyhow!("unexpected backend upgrade"))?;
            let tunnel = offer.accept(&mut response, self)?;
            (response.map(PooledBody::upgraded), Some(tunnel))
        } else {
            (PooledBody::attach(response, self), None)
        };
        Ok(Exchange {
            response: response.map(|body| ResponseBody::Http1(TimedBody::new(body, end))),
            tunnel,
            deadline: end,
        })
    }
}
