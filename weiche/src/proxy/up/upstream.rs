//! request dispatch and conservative retry over the worker's connection pool.
use super::super::http::{RequestBody, ResponseBody};
use super::{
    super::super::ir::Protocol,
    deadline::TimedBody,
    http1::Lease,
    http2::Http2Lease,
    pool::{ConnectionPool, Endpoint, PooledBody, ResponseLease},
    upgrade::{Tunnel, Upgrade},
};
use bytes::Bytes;
use http::{Request, Response, StatusCode};
use http_body_util::Full;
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

    /// use the same attempt cutoff for backend frames and the downstream flush.
    fn upstream(
        response: Response<PooledBody>,
        tunnel: Option<Tunnel>,
        deadline: Option<Instant>,
    ) -> Self {
        Self {
            response: response
                .map(|body| ResponseBody::Upstream(TimedBody::new(body, deadline))),
            tunnel,
            deadline,
        }
    }
}

/// a reserved sender bound to the endpoint that supplied it.
pub struct Sender<'a> {
    pool: &'a ConnectionPool,
    endpoint: &'a Rc<Endpoint>,
    /// until dispatch even a cancelled or malformed request leaves the sender clean.
    lease: DropGuard<ResponseLease, fn(ResponseLease)>,
}

impl ConnectionPool {
    /// reserve a sender before inspecting any downstream body frames.
    pub async fn admit<'a>(
        &'a self,
        endpoint: &'a Rc<Endpoint>,
        reuse: bool,
    ) -> anyhow::Result<Sender<'a>> {
        let lease = match endpoint.key.protocol {
            Protocol::Http1 => {
                ResponseLease::Http1(self.acquire(endpoint.clone(), reuse).await?)
            }
            Protocol::Http2 => ResponseLease::Http2(self.acquire_http2(endpoint).await?),
        };
        Ok(Sender {
            pool: self,
            endpoint,
            lease: DropGuard::new(lease, ResponseLease::release),
        })
    }
}

impl Sender<'_> {
    /// without a route retry policy, replace one stale sender under the same deadline.
    pub async fn send(
        self,
        pending: &mut Option<Request<RequestBody>>,
        upgrade: &mut Option<Upgrade>,
        end: Option<Instant>,
        mut recover_stale: bool,
    ) -> anyhow::Result<Exchange> {
        let Self { pool, endpoint, lease } = self;
        let mut lease = DropGuard::dismiss(lease);
        loop {
            let response = match lease {
                ResponseLease::Http1(sender) => {
                    Self::http1(sender, pending, upgrade, end).await?
                }
                ResponseLease::Http2(sender) => {
                    Self::http2(sender, endpoint, pending, end).await?
                }
            };
            if let Some(exchange) = response {
                return Ok(exchange);
            }
            if !recover_stale {
                anyhow::bail!("backend closed before dispatch");
            }
            recover_stale = false;
            lease = DropGuard::dismiss(pool.admit(endpoint, false).await?.lease);
        }
    }

    /// retain the connection slot across an HTTP/1 protocol switch.
    async fn http1(
        mut lease: Lease,
        pending: &mut Option<Request<RequestBody>>,
        upgrade: &mut Option<Upgrade>,
        end: Option<Instant>,
    ) -> anyhow::Result<Option<Exchange>> {
        let request = pending.take().expect("request available for dispatch");
        let request = request.map(|body| TimedBody::new(body, end));
        let mut response = match lease.sender().try_send_request(request).await {
            Ok(response) => response,
            Err(mut error) => {
                // hyper returns the message only when no bytes were dispatched.
                if let Some(request) = error.take_message() {
                    let (parts, body) = request.into_parts();
                    *pending = Some(Request::from_parts(parts, body.into_inner()?));
                    if lease.reused {
                        return Ok(None);
                    }
                }
                return Err(error.into_error().into());
            }
        };
        let (response, tunnel) = if response.status() == StatusCode::SWITCHING_PROTOCOLS {
            let offer = upgrade
                .take()
                .ok_or_else(|| anyhow::anyhow!("unexpected backend upgrade"))?;
            let tunnel = offer.accept(&mut response, lease)?;
            (response.map(PooledBody::upgraded), Some(tunnel))
        } else {
            (response.map(|b| PooledBody::new(b, ResponseLease::Http1(lease))), None)
        };
        Ok(Some(Exchange::upstream(response, tunnel, end)))
    }

    /// retire a stale HTTP/2 sender before retrying an undispatched stream.
    async fn http2(
        lease: Http2Lease,
        endpoint: &Endpoint,
        pending: &mut Option<Request<RequestBody>>,
        end: Option<Instant>,
    ) -> anyhow::Result<Option<Exchange>> {
        let request = pending.take().expect("request available for dispatch");
        match lease
            .sender()
            .try_send_request(request.map(|body| lease.upload(body, end)))
            .await
        {
            Ok(response) => Ok(Some(Exchange::upstream(
                response.map(|b| PooledBody::new(b, ResponseLease::Http2(lease))),
                None,
                end,
            ))),
            Err(mut error) => {
                let Some(request) = error.take_message() else {
                    return Err(error.into_error().into());
                };
                endpoint.retire_http2(&lease);
                let (parts, body) = request.into_parts();
                *pending = Some(Request::from_parts(parts, body.into_inner()?));
                Ok(None)
            }
        }
    }
}
