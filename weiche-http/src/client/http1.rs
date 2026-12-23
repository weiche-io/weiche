//! exclusive HTTP/1 leases and idle connection reuse.
use super::{
    super::h1::{Socket, Upload},
    deadline::ResponseLease,
    pool::{ConnectionPool, Endpoint, Slot},
};
use std::{
    cell::Cell,
    future::poll_fn,
    rc::{Rc, Weak},
    task::{Poll, Waker},
    time::Instant,
};
use stellio as runtime;

/// a transport and its exclusive connection slot.
pub struct Connection {
    /// upstream HTTP/1 socket and its read-ahead buffer.
    socket: Socket,
    /// reserved worker capacity.
    _slot: Slot,
    /// start monitoring only if this socket actually reaches keep-alive.
    watch: Option<Watch>,
}

/// one task per reusable transport. a queued wake can arrive after checkout.
struct Monitor {
    /// only a socket in the idle index may be read by this task.
    key: Cell<Option<(Instant, usize)>>,
    /// resume the task when the next exchange returns the socket.
    parked: Cell<Option<Waker>>,
}

/// only the socket owns the task handle. the task shares just its monitor state.
struct Watch {
    monitor: Rc<Monitor>,
    /// eviction cancels the monitor without holding the transport alive.
    _task: runtime::Task<()>,
}

impl Watch {
    /// the task owns neither the connection nor its endpoint generation.
    fn new(endpoint: Weak<Endpoint>) -> Self {
        let monitor = Rc::new(Monitor { key: Cell::default(), parked: Cell::default() });
        let watch = monitor.clone();
        let task = runtime::spawn(poll_fn(move |cx| {
            watch.parked.set(Some(cx.waker().clone()));
            let Some(key) = watch.key.get() else { return Poll::Pending };
            let Some(endpoint) = endpoint.upgrade() else { return Poll::Ready(()) };
            // EOF, unsolicited data and errors all invalidate an idle socket.
            let ready = endpoint.idle.borrow()[&key].socket.poll_prefetch(cx);
            if ready.is_pending() {
                return Poll::Pending;
            }
            endpoint.idle.borrow_mut().remove(&key);
            endpoint.refresh();
            Poll::Ready(())
        }));
        Self { monitor, _task: task }
    }
}

impl Endpoint {
    /// rearm the same monitor and receive across consecutive exchanges.
    fn put(self: &Rc<Self>, mut connection: Connection) {
        if self.retired.is_set() || !connection.socket.finished() {
            return;
        }
        let id = self.serial.get().wrapping_add(1);
        self.serial.set(id);
        let key = (Instant::now(), id);
        let watch = connection
            .watch
            .get_or_insert_with(|| Watch::new(Rc::downgrade(self)));
        watch.monitor.key.set(Some(key));
        let wake = watch.monitor.parked.take();
        self.idle.borrow_mut().insert(key, connection);
        if let Some(wake) = wake {
            wake.wake();
        }
        self.changed.notify_one();
        self.reclaimable();
    }
}

impl ConnectionPool {
    /// reuse an idle socket when permitted or dial within the worker budget.
    pub async fn acquire(
        &self,
        endpoint: Rc<Endpoint>,
        reuse: bool,
    ) -> anyhow::Result<Lease> {
        loop {
            let changed = self.watch_capacity(&endpoint)?;
            let idle = if reuse { endpoint.idle.borrow_mut().pop_last() } else { None };
            if let Some(((since, _), connection)) = idle {
                // disarm before polling so a queued watcher cannot steal a response.
                connection.watch.as_ref().unwrap().monitor.key.set(None);
                endpoint.refresh();
                // the CQE can beat the scheduled watcher. claim the same receive
                // before sending anything on a potentially closed transport.
                let socket = &connection.socket;
                if since.elapsed() < self.config.idle_timeout
                    && poll_fn(|cx| Poll::Ready(socket.poll_prefetch(cx).is_pending()))
                        .await
                {
                    drop(changed);
                    return Ok(Lease { connection, endpoint, reused: true });
                }
                continue;
            }
            if let Some(slot) = self.try_reserve() {
                drop(changed);
                let io = endpoint
                    .dial(self.config.connect_timeout, (endpoint.origin.open)())
                    .await?;
                let socket = Socket::new(io, self.http1.clone());
                let connection = Connection { socket, _slot: slot, watch: None };
                return Ok(Lease { connection, endpoint, reused: false });
            }
            self.wait_slot(changed).await;
        }
    }
}

/// exclusive ownership of an HTTP/1 connection.
pub struct Lease {
    /// exclusive upstream connection.
    connection: Connection,
    /// endpoint generation to which this connection belongs.
    endpoint: Rc<Endpoint>,
    /// whether this request acquired an idle socket.
    pub reused: bool,
}

impl Lease {
    /// borrow the connection for one exchange or an upgraded tunnel.
    pub fn socket(&mut self) -> &mut Socket {
        &mut self.connection.socket
    }

    /// only a complete exchange can release its transport for another request.
    pub fn recycle(self) {
        self.endpoint.put(self.connection);
    }
}

/// a response either returns a reusable socket or closes it with any pending upload.
pub enum ResponseSlot {
    Reuse(Lease),
    Close { _lease: Lease, _upload: Option<Rc<Upload>> },
}

impl ResponseLease for ResponseSlot {
    fn complete(self) {
        if let Self::Reuse(lease) = self {
            lease.recycle();
        }
    }
}
