//! request dispatch and conservative retry over the worker's connection pool.
use super::super::http::{RequestBody, ResponseBody, wire::decode_response};
use super::{
    super::super::ir::Protocol,
    deadline::TimedBody,
    pool::{ConnectionPool, Endpoint, PooledBody, ResponseLease},
    upgrade::{Tunnel, Upgrade},
};
use bytes::Bytes;
use http::{Request, Response, StatusCode};
use http_body_util::Full;
use hyper::client::conn::TrySendError;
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

/// hyper only returns a request when the sender never dispatched it.
enum Outcome {
    /// the peer returned response headers.
    Response(Exchange),
    /// the upload and its framing are intact.
    Unsent(Request<RequestBody>, hyper::Error),
}

impl Outcome {
    /// only an undispatched request can shed the current attempt's timer and guard.
    fn failed<G: 'static>(
        mut error: TrySendError<Request<TimedBody<RequestBody, G>>>,
    ) -> anyhow::Result<Self> {
        let Some(request) = error.take_message() else {
            return Err(error.into_error().into());
        };
        let (head, body) = request.into_parts();
        let request = Request::from_parts(head, body.into_inner()?);
        Ok(Self::Unsent(request, error.into_error()))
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
    /// replace one stale sender when the route has no retry policy of its own.
    pub async fn send(
        self,
        pending: &mut Option<Request<RequestBody>>,
        upgrade: &mut Option<Upgrade>,
        end: Option<Instant>,
        recover: bool,
    ) -> anyhow::Result<Exchange> {
        let mut sender = self;
        let mut recover = recover
            && match &*sender.lease {
                ResponseLease::Http1(lease) => lease.reused,
                ResponseLease::Http2(_) => true,
            };
        loop {
            let pool = sender.pool;
            let endpoint = sender.endpoint;
            // leave ownership with the route until this future actually runs.
            let request = pending.take().expect("pending upload");
            match sender.dispatch(request, upgrade, end).await? {
                Outcome::Response(exchange) => return Ok(exchange),
                Outcome::Unsent(request, error) => {
                    *pending = Some(request);
                    if !recover {
                        return Err(error.into());
                    }
                    recover = false;
                    sender = pool.admit(endpoint, false).await?;
                }
            }
        }
    }

    /// dispatch once, retaining the lease across the response or protocol switch.
    async fn dispatch(
        self,
        request: Request<RequestBody>,
        upgrade: &mut Option<Upgrade>,
        end: Option<Instant>,
    ) -> anyhow::Result<Outcome> {
        let mut lease = DropGuard::dismiss(self.lease);
        let mut response = match &mut lease {
            ResponseLease::Http1(lease) => {
                let request = request.map(|body| TimedBody::new(body, end));
                match lease.sender().try_send_request(request).await {
                    Ok(mut response) => {
                        decode_response(response.headers_mut())?;
                        response
                    }
                    Err(error) => return Outcome::failed(error),
                }
            }
            ResponseLease::Http2(lease) => {
                let request = request.map(|body| lease.upload(body, end));
                match lease.sender().try_send_request(request).await {
                    Ok(response) => response,
                    Err(error) => {
                        // retire the shared sender before another stream can select it.
                        if error.message().is_some() {
                            self.endpoint.retire_http2(lease);
                        }
                        return Outcome::failed(error);
                    }
                }
            }
        };
        let (response, tunnel) = match lease {
            ResponseLease::Http1(lease)
                if response.status() == StatusCode::SWITCHING_PROTOCOLS =>
            {
                let offer = upgrade
                    .take()
                    .ok_or_else(|| anyhow::anyhow!("unexpected backend upgrade"))?;
                let tunnel = offer.accept(&mut response, lease)?;
                (response.map(PooledBody::upgraded), Some(tunnel))
            }
            lease => (PooledBody::attach(response, lease), None),
        };
        Ok(Outcome::Response(Exchange::upstream(response, tunnel, end)))
    }
}
