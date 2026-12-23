//! a shared HTTP/2 connection and its active request and response streams.
use super::{
    super::{RequestBody, ResponseBody, body::ResponseKind, h2},
    deadline::TimedBody,
    pool::{ConnectionPool, Endpoint, Slot},
    upstream::{Exchange, Upload},
};
use futures::TryFutureExt;
use http::Request;
use http_body::Body;
use std::{
    cell::Cell,
    mem::DropGuard,
    rc::{Rc, Weak},
    time::{Duration, Instant},
};
use stellio as runtime;

/// the stream owns the reservation for both directions of the exchange.
pub type Http2Body = TimedBody<h2::Incoming<Http2Lease>, ()>;

enum Admission {
    Reuse(Http2Lease),
    Wait,
    Dial,
}

impl ConnectionPool {
    /// acquire stream capacity or open a new HTTP/2 transport.
    pub async fn acquire_http2(
        &self,
        endpoint: &Rc<Endpoint>,
    ) -> anyhow::Result<Http2Lease> {
        loop {
            let changed = self.watch_capacity(endpoint)?;
            let admission = self.http2_admission(endpoint);
            if let Admission::Reuse(lease) = admission {
                return Ok(lease);
            }
            if !matches!(admission, Admission::Dial) || endpoint.connecting.get() {
                changed.await;
                continue;
            }
            if let Some(slot) = self.try_reserve() {
                endpoint.connecting.set(true);
                let _connecting = DropGuard::new(endpoint, |endpoint| {
                    endpoint.connecting.set(false);
                    endpoint.changed.notify_waiters();
                });
                // an existing connection can regain capacity while a
                // new socket is still waiting on TCP, TLS or SETTINGS.
                let dial = self.connect_http2(endpoint, slot);
                let connection = tokio::select! {
                    biased;
                    lease = self.wait_http2(endpoint) => return lease,
                    result = endpoint.dial(self.config.connect_timeout, dial) => result?,
                };
                endpoint.http2.borrow_mut().push(connection.clone());
                return Ok(connection.lease());
            }
            self.wait_slot(changed).await;
        }
    }

    /// the socket reservation follows the handshake into the live connection.
    async fn connect_http2(
        &self,
        endpoint: &Rc<Endpoint>,
        slot: Slot,
    ) -> anyhow::Result<Rc<Http2Connection>> {
        let io = (endpoint.origin.open)().await?;
        let owner = Rc::downgrade(endpoint);
        let address = endpoint.origin.address;
        let (sender, driver) = h2::connect(io, self.config.max_buffer, move || {
            if let Some(endpoint) = owner.upgrade() {
                endpoint.http2.borrow_mut().retain(|c| !c.sender.closing());
                endpoint.refresh();
                endpoint.changed.notify_waiters();
            }
        })
        .await?;
        let driver = driver.unwrap_or_else(move |error| {
            tracing::debug!(%address, %error, "upstream HTTP/2 connection ended");
        });
        Ok(Rc::new(Http2Connection {
            sender,
            _driver: runtime::spawn(driver),
            _slot: slot,
            endpoint: Rc::downgrade(endpoint),
            upload_drain: self.config.upload_drain,
            active: Cell::new(0),
            idle_since: Cell::new(Instant::now()),
        }))
    }

    async fn wait_http2(&self, endpoint: &Rc<Endpoint>) -> anyhow::Result<Http2Lease> {
        loop {
            self.watch_capacity(endpoint)?.await;
            if let Admission::Reuse(lease) = self.http2_admission(endpoint) {
                return Ok(lease);
            }
        }
    }

    fn http2_admission(&self, endpoint: &Rc<Endpoint>) -> Admission {
        let before = endpoint.http2.borrow().len();
        endpoint
            .http2
            .borrow_mut()
            .retain(|c| !c.expired(self.config.idle_timeout));
        if endpoint.http2.borrow().len() != before {
            endpoint.refresh();
        }
        let mut admission = Admission::Dial;
        for connection in endpoint.http2.borrow().iter() {
            match connection.sender.capacity() {
                h2::Capacity::Ready
                    if connection.active.get() < self.config.max_streams as usize =>
                {
                    return Admission::Reuse(connection.lease());
                }
                // use another ready connection if possible, but do not bypass
                // transport backpressure by opening a fresh socket.
                h2::Capacity::Blocked => admission = Admission::Wait,
                _ => {}
            }
        }
        admission
    }
}

/// shared HTTP/2 upstream connection and its active stream counter.
pub struct Http2Connection {
    /// multiplexed sender and its worker driver.
    sender: h2::Client<Http2Lease>,
    _driver: runtime::Task<()>,
    /// reservation for the underlying connection.
    _slot: Slot,
    /// notify only the generation that owns this transport.
    endpoint: Weak<Endpoint>,
    /// grace period for a writer that outlives downstream delivery.
    upload_drain: Duration,
    /// streams with either upload or response still active.
    active: Cell<usize>,
    /// last time the final stream completed.
    idle_since: Cell<Instant>,
}

impl Http2Connection {
    /// check whether the connection closed or sat idle past timeout.
    pub fn expired(&self, timeout: Duration) -> bool {
        self.sender.closing()
            || self.idle_since().is_some_and(|since| since.elapsed() >= timeout)
    }

    /// return when the last active stream finished, or None while streams are active.
    pub fn idle_since(&self) -> Option<Instant> {
        (self.active.get() == 0).then(|| self.idle_since.get())
    }

    /// reserve a stream slot across both halves.
    fn lease(self: &Rc<Self>) -> Http2Lease {
        let active = self.active.get();
        self.active.set(active + 1);
        if active == 0
            && let Some(endpoint) = self.endpoint.upgrade()
        {
            endpoint.refresh();
        }
        Http2Lease { connection: self.clone() }
    }
}

/// reserve one local slot before open, then transfer it into the protocol stream.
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
        if let Some(endpoint) = connection.endpoint.upgrade() {
            if remaining == 0 && !endpoint.retired.is_set() {
                endpoint.reclaimable();
            }
            endpoint.changed.notify_waiters();
        }
    }
}

impl Http2Lease {
    /// open the stream on this worker without handing it to a dispatch queue.
    pub async fn send(
        self,
        pending: &mut Option<Request<RequestBody>>,
        end: Option<Instant>,
    ) -> anyhow::Result<Exchange> {
        let grace = self.connection.upload_drain;
        let (sender, reader, body) =
            self.connection.sender.clone().open(pending, self)?;
        let mut response = std::pin::pin!(reader.response());
        let mut writer = None;
        let response = if body.is_end_stream() {
            drop(sender);
            response.await?
        } else {
            // admission already times this entire attempt through response
            // headers. keep the upload here until the two halves diverge.
            let mut upload = Box::pin(async move { sender.send(body).await });
            tokio::select! {
                biased;
                // preserve the upload error when its reset also wakes the reader.
                result = &mut upload => {
                    result?;
                    response.await?
                }
                result = &mut response => {
                    let response = result?;
                    writer = Some(Upload::Http2 { writer: upload, grace });
                    response
                }
            }
        };
        let response = response
            .map(|body| ResponseBody(ResponseKind::Http2(TimedBody::new(body, (), end))));
        Ok(Exchange::upstream(response, writer, end))
    }
}
