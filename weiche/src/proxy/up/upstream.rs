//! request dispatch and conservative retry over the worker's connection pool.
use super::super::http::{RequestBody, ResponseBody};
use super::{
    super::super::ir::Protocol,
    deadline::{Deadlines, TimedBody},
    pool::{ConnectionPool, Endpoint, PooledBody, ResponseLease},
    upgrade::{Tunnel, Upgrade},
};
use bytes::Bytes;
use http::{Request, Response, StatusCode};
use http_body_util::Full;
use std::{rc::Rc, time::Instant};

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
    pub fn local(status: StatusCode, text: &'static str) -> Self {
        let body = Full::new(Bytes::from_static(text.as_bytes()));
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

impl ConnectionPool {
    /// leave the request with the caller until a sender accepts it. without a
    /// route retry policy, transparently replace one stale pooled connection.
    pub async fn send(
        &self,
        endpoint: Rc<Endpoint>,
        pending: &mut Option<Request<RequestBody>>,
        upgrade: &mut Option<Upgrade>,
        budget: Deadlines,
        recover_stale: bool,
    ) -> anyhow::Result<Exchange> {
        let end = budget.attempt();
        budget
            .dispatch(end, async {
                for first in [true, false] {
                    let response = match endpoint.key.protocol {
                        Protocol::Http2 => self.http2(&endpoint, pending, end).await?,
                        Protocol::Http1 => {
                            self.http1(endpoint.clone(), pending, upgrade, first, end)
                                .await?
                        }
                    };
                    if let Some(exchange) = response {
                        return Ok(exchange);
                    }
                    // a configured route accounts for stale senders in its own retry budget.
                    if !recover_stale {
                        break;
                    }
                }
                anyhow::bail!("backend closed before dispatch")
            })
            .await
    }

    /// dial a fresh connection for every upgrade, retaining its slot across the switch.
    async fn http1(
        &self,
        endpoint: Rc<Endpoint>,
        pending: &mut Option<Request<RequestBody>>,
        upgrade: &mut Option<Upgrade>,
        first: bool,
        end: Option<Instant>,
    ) -> anyhow::Result<Option<Exchange>> {
        let mut lease = self.acquire(endpoint, first && upgrade.is_none()).await?;
        // acquiring a lease can fail or time out without touching a streaming upload.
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
        &self,
        endpoint: &Endpoint,
        pending: &mut Option<Request<RequestBody>>,
        end: Option<Instant>,
    ) -> anyhow::Result<Option<Exchange>> {
        let lease = self.acquire_http2(endpoint).await?;
        // the caller retains the original body until admission and dialing succeed.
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
