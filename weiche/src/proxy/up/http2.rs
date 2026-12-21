//! a shared HTTP/2 connection and its active request and response streams.
use super::{
    super::http::{
        RequestBody, ResponseBody,
        h2::{Receive, send},
    },
    connector::Connected,
    deadline::TimedBody,
    pool::{ConnectionPool, Endpoint, Slot},
    upstream::Exchange,
};
use bytes::Bytes;
use futures::FutureExt;
use h2::client::SendRequest;
use http::{Request, Response};
use hyper::body::Body;
use std::{
    cell::Cell,
    mem::DropGuard,
    rc::Rc,
    time::{Duration, Instant},
};
use stellio::{self as runtime, time::timeout_at};

impl ConnectionPool {
    /// acquire stream capacity or open a new HTTP/2 transport.
    pub async fn acquire_http2(
        &self,
        endpoint: &Endpoint,
    ) -> anyhow::Result<Rc<Http2Lease>> {
        loop {
            let changed = self.watch_capacity(endpoint)?;
            if let Some(lease) = self.reuse_http2(endpoint) {
                return Ok(lease);
            }
            if !endpoint.connecting.get()
                && let Some(slot) = self.try_reserve()
            {
                endpoint.connecting.set(true);
                let _connecting = DropGuard::new(endpoint, |endpoint| {
                    endpoint.connecting.set(false);
                    endpoint.budget.changed.notify_waiters();
                });
                // an existing connection can regain capacity while a
                // new socket is still waiting on TCP, TLS or SETTINGS.
                let transport = tokio::select! {
                    biased;
                    lease = self.wait_http2(endpoint) => return lease,
                    result = self.dial(endpoint, self.connect_http2(endpoint)) => result?,
                };
                let connection = Rc::new(Http2Connection {
                    transport,
                    slot,
                    active: Cell::new(0),
                    idle_since: Cell::new(Instant::now()),
                });
                endpoint.http2.borrow_mut().push(connection.clone());
                return Ok(connection.lease());
            }
            changed.await;
        }
    }

    async fn wait_http2(&self, endpoint: &Endpoint) -> anyhow::Result<Rc<Http2Lease>> {
        loop {
            self.watch_capacity(endpoint)?.await;
            if let Some(lease) = self.reuse_http2(endpoint) {
                return Ok(lease);
            }
        }
    }

    fn reuse_http2(&self, endpoint: &Endpoint) -> Option<Rc<Http2Lease>> {
        endpoint.prune(self.idle_timeout);
        endpoint
            .http2
            .borrow()
            .iter()
            .find(|connection| {
                let peer = connection.transport.sender.current_max_send_streams();
                connection.active.get() < peer.min(self.max_streams)
            })
            .map(Http2Connection::lease)
    }
}

/// shared HTTP/2 upstream connection and its active stream counter.
pub struct Http2Connection {
    /// multiplexed sender and its worker driver.
    transport: Connected<SendRequest<Bytes>>,
    /// reservation for the underlying connection.
    slot: Slot,
    /// streams with either upload or response still active.
    active: Cell<usize>,
    /// last time the final stream completed.
    idle_since: Cell<Instant>,
}

impl Http2Connection {
    /// check whether the connection closed or sat idle past timeout.
    pub fn expired(&self, timeout: Duration) -> bool {
        // a fresh handle has no pending open. readiness reports GOAWAY
        // even while existing streams are still draining.
        self.transport
            .sender
            .clone()
            .ready()
            .now_or_never()
            .is_some_and(|r| r.is_err())
            || self.idle_since().is_some_and(|since| since.elapsed() >= timeout)
    }

    /// return when the last active stream finished, or None while streams are active.
    pub fn idle_since(&self) -> Option<Instant> {
        (self.active.get() == 0).then(|| self.idle_since.get())
    }

    /// reserve a stream slot across both halves.
    fn lease(self: &Rc<Self>) -> Rc<Http2Lease> {
        self.active.set(self.active.get() + 1);
        Rc::new(Http2Lease { connection: self.clone() })
    }
}

/// the connection remains live while either half is still transferring frames.
pub struct Http2Lease {
    /// shared transport retained by the upload and the response.
    connection: Rc<Http2Connection>,
}

impl Drop for Http2Lease {
    fn drop(&mut self) {
        let connection = &self.connection;
        let remaining = connection.active.get() - 1;
        connection.active.set(remaining);
        if remaining == 0 {
            connection.idle_since.set(Instant::now());
        }
        connection.slot.budget.changed.notify_waiters();
    }
}

impl Http2Lease {
    /// open the stream on this worker without handing it to a dispatch queue.
    pub async fn send(
        self: Rc<Self>,
        pending: &mut Option<Request<RequestBody>>,
        end: Option<Instant>,
    ) -> anyhow::Result<Exchange> {
        let mut sender = self.connection.transport.sender.clone().ready().await?;
        let (head, body) = pending.take().expect("pending upload").into_parts();
        let empty = body.is_end_stream();
        let (mut response, stream) =
            sender.send_request(Request::from_parts(head, ()), empty)?;
        let response = if empty {
            response.await?
        } else {
            // a dropped attempt cancels its upload. only after receiving a
            // final response can a duplex upload outlive the header deadline.
            let lease = self.clone();
            let mut upload = runtime::spawn(async move {
                let _lease = lease;
                let write = send(stream, body);
                match end {
                    Some(end) => timeout_at(end, write).await?,
                    None => write.await,
                }
            });
            tokio::select! {
                biased;
                result = &mut response => {
                    let response = result?;
                    upload.detach();
                    response
                }
                result = &mut upload => {
                    result??;
                    response.await?
                }
            }
        };
        let (mut head, stream) = response.into_parts();
        let body = Receive::new(stream, &mut head.headers);
        let body = ResponseBody::Http2(TimedBody::guarded(body, self, end));
        Ok(Exchange {
            response: Response::from_parts(head, body),
            tunnel: None,
            deadline: end,
        })
    }
}
