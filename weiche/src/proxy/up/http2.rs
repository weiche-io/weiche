//! a shared HTTP/2 connection and its active request and response streams.
use super::{
    super::http::{RequestBody, ResponseBody, h2},
    connector::Connected,
    deadline::TimedBody,
    pool::{ConnectionPool, Endpoint, Slot},
    upstream::Exchange,
};
use futures::future::LocalBoxFuture;
use http::{Request, Response};
use http_body::Body;
use std::{
    cell::Cell,
    mem::DropGuard,
    rc::{Rc, Weak},
    time::{Duration, Instant},
};
use stellio::time::timeout_at;

enum Admission {
    Reuse(Rc<Http2Lease>),
    Wait,
    Dial,
}

impl ConnectionPool {
    /// acquire stream capacity or open a new HTTP/2 transport.
    pub async fn acquire_http2(
        &self,
        endpoint: &Endpoint,
    ) -> anyhow::Result<Rc<Http2Lease>> {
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
                let transport = tokio::select! {
                    biased;
                    lease = self.wait_http2(endpoint) => return lease,
                    result = endpoint.dial(self.tcp.connect_timeout, self.connect_http2(endpoint)) => result?,
                };
                let connection = Rc::new(Http2Connection {
                    transport,
                    _slot: slot,
                    endpoint: endpoint.weak.clone(),
                    upload_drain: self.upload_drain,
                    active: Cell::new(0),
                    idle_since: Cell::new(Instant::now()),
                });
                endpoint.http2.borrow_mut().push(connection.clone());
                return Ok(connection.lease());
            }
            self.wait_slot(changed).await;
        }
    }

    async fn wait_http2(&self, endpoint: &Endpoint) -> anyhow::Result<Rc<Http2Lease>> {
        loop {
            self.watch_capacity(endpoint)?.await;
            if let Admission::Reuse(lease) = self.http2_admission(endpoint) {
                return Ok(lease);
            }
        }
    }

    fn http2_admission(&self, endpoint: &Endpoint) -> Admission {
        let before = endpoint.http2.borrow().len();
        endpoint.http2.borrow_mut().retain(|c| !c.expired(self.idle_timeout));
        if endpoint.http2.borrow().len() != before {
            endpoint.refresh();
        }
        let mut admission = Admission::Dial;
        for connection in endpoint.http2.borrow().iter() {
            match connection.transport.sender.capacity() {
                h2::Capacity::Ready if connection.active.get() < self.max_streams => {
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
    transport: Connected,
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
    /// a closing driver can no longer admit new streams.
    pub fn closed(&self) -> bool {
        self.transport.sender.closing()
    }

    /// check whether the connection closed or sat idle past timeout.
    pub fn expired(&self, timeout: Duration) -> bool {
        self.closed() || self.idle_since().is_some_and(|since| since.elapsed() >= timeout)
    }

    /// return when the last active stream finished, or None while streams are active.
    pub fn idle_since(&self) -> Option<Instant> {
        (self.active.get() == 0).then(|| self.idle_since.get())
    }

    /// reserve a stream slot across both halves.
    fn lease(self: &Rc<Self>) -> Rc<Http2Lease> {
        let active = self.active.get();
        self.active.set(active + 1);
        if active == 0
            && let Some(endpoint) = self.endpoint.upgrade()
        {
            endpoint.refresh();
        }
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
        if let Some(endpoint) = connection.endpoint.upgrade() {
            if remaining == 0 && !endpoint.retired.is_set() {
                endpoint.reclaimable();
            }
            endpoint.changed.notify_waiters();
        }
    }
}

/// keep the pinned writer and stream reservation across early response headers.
pub struct Upload {
    pub writer: LocalBoxFuture<'static, anyhow::Result<()>>,
    _lease: Rc<Http2Lease>,
    grace: Duration,
}

impl Upload {
    /// after the response flush, bound the remaining upload even on untimed routes.
    pub async fn finish(self, deadline: Option<Instant>) {
        let end = Instant::now() + self.grace;
        let end = deadline.map_or(end, |limit| end.min(limit));
        let _ = timeout_at(end, self.writer).await;
    }
}

impl Http2Lease {
    /// open the stream on this worker without handing it to a dispatch queue.
    pub async fn send(
        self: Rc<Self>,
        pending: &mut Option<Request<RequestBody>>,
        end: Option<Instant>,
    ) -> anyhow::Result<Exchange> {
        let (stream, body) = self.connection.transport.sender.open(pending)?;
        let mut response = std::pin::pin!(stream.receive());
        let mut writer = None;
        let response = if body.is_end_stream() {
            response.await?
        } else {
            // admission already times this entire attempt through response
            // headers. keep the upload here until the two halves diverge.
            let sender = stream.clone();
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
                    writer = Some(Upload {
                        writer: upload,
                        _lease: self.clone(),
                        grace: self.connection.upload_drain,
                    });
                    response
                }
            }
        };
        let (head, body) = response.into_parts();
        let body = ResponseBody::Http2(TimedBody::guarded(body, self, end));
        Ok(Exchange {
            response: Response::from_parts(head, body),
            tunnel: None,
            upload: writer,
            deadline: end,
        })
    }
}
