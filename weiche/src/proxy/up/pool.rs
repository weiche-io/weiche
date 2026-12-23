//! worker-local connection capacity, endpoint generations and response leases.

use super::{
    super::{
        admission::{EndpointKey, Protocol},
        config::{RuntimeConfig, TcpConfig},
        http::h1::{self, Incoming},
    },
    http1::{Connection, Lease},
    http2::Http2Connection,
};
use asyncband::event::ManualResetEvent;
use bytes::Bytes;
use http::Response;
use http_body::{Body, Frame, SizeHint};
use http_kit_h1::Limits;
use std::{
    cell::{Cell, RefCell},
    collections::{BTreeMap, HashMap, HashSet},
    pin::Pin,
    rc::{Rc, Weak},
    task::{Context, Poll},
    time::{Duration, Instant},
};
use stellio as runtime;
use tokio::sync::{Notify, futures::Notified};

/// worker-wide connection slot counter and admission notifications.
#[derive(Default)]
pub struct Budget {
    /// number of slots currently reserved.
    live: Cell<usize>,
    /// only dials blocked on the global socket limit wait here.
    available: Notify,
    /// one entry per endpoint with a reclaimable transport.
    oldest: RefCell<BTreeMap<(Instant, usize), Weak<Endpoint>>>,
    /// wake the expiry task when an earlier deadline appears.
    earlier: Notify,
}

/// exclusive reservation released when the transport is dropped.
pub struct Slot {
    /// shared socket capacity on this worker.
    budget: Rc<Budget>,
}
impl Drop for Slot {
    /// release the socket slot and wake pending requests.
    fn drop(&mut self) {
        self.budget.live.set(self.budget.live.get() - 1);
        self.budget.available.notify_one();
    }
}

/// one generation of a resolved upstream endpoint.
pub struct Endpoint {
    /// immutable address, protocol and TLS identity.
    pub key: EndpointKey,
    /// stays set for this generation, even if the same address returns.
    pub retired: ManualResetEvent,
    /// idle reusable HTTP/1 connections.
    pub idle: RefCell<BTreeMap<(Instant, usize), Connection>>,
    /// distinguish returns that share a clock tick.
    pub serial: Cell<usize>,
    /// current position in the worker expiry index.
    indexed: Cell<Option<Instant>>,
    /// weak reference for expiry and transport callbacks.
    pub weak: Weak<Endpoint>,
    /// transport changes are local to this generation.
    pub changed: Notify,
    /// multiplexed HTTP/2 transports.
    pub http2: RefCell<Vec<Rc<Http2Connection>>>,
    /// whether an HTTP/2 handshake is already in progress.
    pub connecting: Cell<bool>,
    /// shared socket capacity on this worker.
    budget: Rc<Budget>,
}

impl Endpoint {
    /// stop new handshakes and release idle transports for this generation.
    fn retire(&self) {
        self.retired.set();
        self.idle.borrow_mut().clear();
        self.http2.borrow_mut().clear();
        self.refresh();
        self.changed.notify_waiters();
    }

    /// retirement wins a tie with a completed handshake on this worker.
    pub async fn dial<T>(
        &self,
        timeout: Duration,
        handshake: impl Future<Output = anyhow::Result<T>>,
    ) -> anyhow::Result<T> {
        tokio::select! {
            biased;
            _ = self.retired.wait() => anyhow::bail!("backend was removed while connecting"),
            result = runtime::time::timeout(timeout, handshake) => result?,
        }
    }

    /// move just this generation in the expiry index after an idle transition.
    pub fn refresh(&self) {
        let since = self.oldest_idle().map(|(time, _)| time);
        let previous = self.indexed.replace(since);
        if since == previous {
            return;
        }
        let id = self.weak.as_ptr() as usize;
        let mut index = self.budget.oldest.borrow_mut();
        if let Some(old) = previous {
            index.remove(&(old, id));
        }
        if let Some(time) = since {
            let earlier =
                index.first_key_value().is_none_or(|(&(first, _), _)| time < first);
            index.insert((time, id), self.weak.clone());
            if earlier {
                self.budget.earlier.notify_one();
            }
        }
    }

    /// wake a dial that can now reclaim a socket from another endpoint.
    pub fn reclaimable(&self) {
        self.refresh();
        self.budget.available.notify_one();
    }

    /// find the oldest idle socket and its index in the protocol's connection list.
    fn oldest_idle(&self) -> Option<(Instant, usize)> {
        match self.key.protocol {
            Protocol::Http1 => self
                .idle
                .borrow()
                .first_key_value()
                .map(|(&(since, _), _)| (since, 0)),
            Protocol::Http2 => self
                .http2
                .borrow()
                .iter()
                .enumerate()
                .filter_map(|(index, connection)| {
                    connection.idle_since().map(|since| (since, index))
                })
                .min(),
        }
    }

    /// remove the selected idle connection.
    fn evict_idle(&self, index: usize) {
        match self.key.protocol {
            Protocol::Http1 => {
                self.idle.borrow_mut().pop_first();
            }
            Protocol::Http2 => {
                self.http2.borrow_mut().swap_remove(index);
            }
        }
        self.refresh();
    }
}

impl Budget {
    /// expiry and admission share the same oldest-first victim.
    fn oldest(&self) -> Option<(Instant, Rc<Endpoint>)> {
        let index = self.oldest.borrow();
        let (&(time, _), endpoint) = index.first_key_value()?;
        Some((time, endpoint.upgrade()?))
    }

    /// release one idle socket without scanning unrelated routes.
    fn evict(&self) {
        if let Some((_, endpoint)) = self.oldest()
            && let Some((_, index)) = endpoint.oldest_idle()
        {
            endpoint.evict_idle(index);
        }
    }

    /// sleep until the first expiry, with no timer when the pool is empty.
    async fn expire(&self, timeout: Duration) {
        loop {
            let Some((since, _)) = self.oldest() else {
                self.earlier.notified().await;
                continue;
            };
            if since.elapsed() >= timeout {
                self.evict();
                continue;
            }
            tokio::select! {
                _ = runtime::time::sleep_until(since + timeout) => {},
                _ = self.earlier.notified() => {},
            }
        }
    }
}

/// bounded worker-local pool of active endpoint generations.
pub struct ConnectionPool {
    /// current connection state keyed by endpoint identity.
    endpoints: RefCell<HashMap<EndpointKey, Rc<Endpoint>>>,
    /// maximum simultaneous socket reservations.
    limit: usize,
    /// connection settings for new backend sockets.
    pub tcp: TcpConfig,
    /// maximum active streams per HTTP/2 connection.
    pub max_streams: usize,
    /// maximum idle age before a connection expires.
    pub idle_timeout: Duration,
    /// maximum time for the last upload bytes after an early response.
    pub upload_drain: Duration,
    /// maximum HTTP connection buffer size for fresh handshakes.
    pub max_buffer: usize,
    /// HTTP/1 response head and trailer limits.
    pub http1: Limits,
    /// shared socket capacity on this worker.
    budget: Rc<Budget>,
    /// whether the worker has stopped accepting new connections.
    closed: Cell<bool>,
    /// task expiring idle transports.
    reaper: RefCell<Option<runtime::Task<()>>>,
}

impl ConnectionPool {
    /// initialize socket budgets and schedule idle eviction.
    pub fn new(config: &RuntimeConfig) -> Rc<Self> {
        let pool = Rc::new(Self {
            endpoints: RefCell::new(HashMap::new()),
            limit: config.upstream_connections_per_worker.get(),
            tcp: config.tcp,
            max_streams: config.http2_max_concurrent_streams as usize,
            idle_timeout: config.upstream_idle_timeout,
            upload_drain: config.connection_drain_timeout,
            max_buffer: config.http_max_buffer,
            http1: h1::limits(config.http_max_headers, config.http_max_buffer),
            budget: Rc::new(Budget::default()),
            closed: Cell::new(false),
            reaper: RefCell::new(None),
        });
        let budget = pool.budget.clone();
        let timeout = pool.idle_timeout;
        *pool.reaper.borrow_mut() = Some(runtime::spawn(async move {
            budget.expire(timeout).await;
        }));
        pool
    }

    /// retain connections only for endpoints reachable through active routes.
    #[expect(
        clippy::mutable_key_type,
        reason = "TLS session caches do not participate in endpoint key equality or hashing"
    )]
    pub fn reconcile(&self, allowed: &HashSet<EndpointKey>) {
        let mut endpoints = self.endpoints.borrow_mut();
        endpoints.retain(|address, endpoint| {
            if allowed.contains(address) {
                true
            } else {
                // leases retain this disabled generation across address removal/re-addition.
                endpoint.retire();
                false
            }
        });
        for key in allowed {
            endpoints.entry(key.clone()).or_insert_with(|| {
                Rc::new_cyclic(|weak| Endpoint {
                    weak: weak.clone(),
                    indexed: Cell::new(None),
                    serial: Cell::new(0),
                    changed: Notify::new(),
                    key: key.clone(),
                    retired: ManualResetEvent::new(),
                    idle: RefCell::default(),
                    http2: RefCell::new(Vec::new()),
                    connecting: Cell::new(false),
                    budget: self.budget.clone(),
                })
            });
        }
    }

    /// look up the current generation for a selected address.
    pub fn endpoint(&self, key: EndpointKey) -> Option<Rc<Endpoint>> {
        self.endpoints.borrow().get(&key).cloned()
    }

    /// retire all endpoint generations.
    pub fn close(&self) {
        self.closed.set(true);
        self.reaper.borrow_mut().take();
        for endpoint in self.endpoints.borrow().values() {
            endpoint.retire();
        }
    }

    /// watch the global budget only after a dial actually fails to reserve.
    pub async fn wait_slot(&self, local: Notified<'_>) {
        tokio::select! {
            biased;
            _ = local => {},
            _ = self.budget.available.notified() => {},
        }
    }

    /// subscribe to capacity changes while the endpoint is still usable.
    pub fn watch_capacity<'a>(
        &self,
        endpoint: &'a Endpoint,
    ) -> anyhow::Result<Notified<'a>> {
        // retirement may have already woken the waiters for this endpoint.
        anyhow::ensure!(
            !self.closed.get() && !endpoint.retired.is_set(),
            "backend was removed or pool closed"
        );
        // notify_waiters covers changes after creation, even before the first poll.
        Ok(endpoint.changed.notified())
    }

    /// reserve a free slot after evicting an idle socket if necessary.
    pub fn try_reserve(&self) -> Option<Slot> {
        if self.budget.live.get() == self.limit {
            self.budget.evict();
        }
        let live = self.budget.live.get();
        if live >= self.limit {
            return None;
        }
        self.budget.live.set(live + 1);
        Some(Slot { budget: self.budget.clone() })
    }
}

impl Drop for ConnectionPool {
    /// retire endpoint generations when the worker releases its pool.
    fn drop(&mut self) {
        self.close();
    }
}

/// upstream body retaining capacity until framing completes.
pub struct PooledBody {
    /// incoming body carrying data and trailers.
    body: Incoming,
    /// live transport guard until EOF or error.
    lease: Option<Lease>,
    /// both sides agreed to keep this connection open.
    reusable: bool,
}

impl PooledBody {
    /// upgraded transports hand their connection lease to the tunnel.
    pub fn upgraded(body: Incoming) -> Self {
        Self { body, lease: None, reusable: false }
    }

    /// attach the lease and release it immediately for empty bodies.
    pub fn attach(
        response: Response<Incoming>,
        lease: Lease,
        reusable: bool,
    ) -> Response<Self> {
        let (head, body) = response.into_parts();
        let mut body = Self { body, lease: Some(lease), reusable };
        // responses to HEAD, status 204 and empty bodies may never be polled by the downstream.
        if body.body.is_end_stream() {
            body.complete();
        }
        Response::from_parts(head, body)
    }

    /// return capacity after the final data or trailer frame.
    fn complete(&mut self) {
        if let Some(lease) = self.lease.take()
            && self.reusable
        {
            lease.recycle();
        }
    }
}

impl Body for PooledBody {
    type Data = Bytes;
    type Error = std::io::Error;

    /// release the response lease on completion or failure.
    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Self::Error>>> {
        let frame = Pin::new(&mut self.body).poll_frame(cx);
        match &frame {
            Poll::Ready(Some(Err(_))) => {
                self.lease.take();
            }
            Poll::Ready(None) => self.complete(),
            Poll::Ready(Some(Ok(frame)))
                if frame.is_trailers() || self.body.is_end_stream() =>
            {
                self.complete()
            }
            _ => {}
        }
        frame
    }

    /// report whether the upstream body has finished.
    fn is_end_stream(&self) -> bool {
        self.body.is_end_stream()
    }

    /// forward the size estimate of the upstream response.
    fn size_hint(&self) -> SizeHint {
        self.body.size_hint()
    }
}
