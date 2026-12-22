//! exclusive HTTP/1 leases and idle connection reuse.
use super::{
    super::http::h1::{Socket, Upload},
    connector::open,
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
    watch: Option<Rc<Watch>>,
}

/// one task per reusable transport. a queued wake can arrive after checkout.
struct Watch {
    /// only a socket in the idle index may be read by this task.
    key: Cell<Option<(Instant, usize)>>,
    /// resume the task when the next exchange returns the socket.
    parked: Cell<Option<Waker>>,
    /// eviction cancels the monitor without holding the transport alive.
    _task: runtime::Task<()>,
}

impl Watch {
    /// the task owns neither the connection nor its endpoint generation.
    fn new(endpoint: Weak<Endpoint>) -> Rc<Self> {
        Rc::new_cyclic(|weak: &Weak<Self>| {
            let weak = weak.clone();
            let task = runtime::spawn(poll_fn(move |cx| {
                let Some(watch) = weak.upgrade() else { return Poll::Ready(()) };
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
            Self {
                key: Cell::default(),
                parked: Cell::default(),
                _task: task,
            }
        })
    }
}

impl Endpoint {
    /// rearm the same monitor and receive across consecutive exchanges.
    fn put(&self, mut connection: Connection) {
        if self.retired.is_set() || !connection.socket.finished() {
            return;
        }
        let id = self.serial.get().wrapping_add(1);
        self.serial.set(id);
        let key = (Instant::now(), id);
        let watch = connection.watch.get_or_insert_with(|| Watch::new(self.weak.clone()));
        watch.key.set(Some(key));
        let wake = watch.parked.take();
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
                connection.watch.as_ref().unwrap().key.set(None);
                endpoint.refresh();
                // the CQE can beat the scheduled watcher. claim the same receive
                // before sending anything on a potentially closed transport.
                let socket = &connection.socket;
                if since.elapsed() < self.idle_timeout
                    && poll_fn(|cx| Poll::Ready(socket.poll_prefetch(cx).is_pending()))
                        .await
                {
                    drop(changed);
                    return Ok(Lease {
                        connection,
                        endpoint,
                        reused: true,
                        upload: None,
                    });
                }
                continue;
            }
            if let Some(slot) = self.try_reserve() {
                drop(changed);
                let io = endpoint
                    .dial(self.tcp.connect_timeout, open(&endpoint.key, &self.tcp))
                    .await?;
                let socket = Socket::new(io, self.http1.clone());
                let connection = Connection { socket, _slot: slot, watch: None };
                return Ok(Lease { connection, endpoint, reused: false, upload: None });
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
    /// cancel a concurrent upload when the response is abandoned.
    pub upload: Option<Rc<Upload>>,
}

impl Lease {
    /// borrow the connection for one exchange or an upgraded tunnel.
    pub fn socket(&mut self) -> &mut Socket {
        &mut self.connection.socket
    }

    /// only a complete exchange can release its transport for another request.
    pub fn recycle(self) {
        if self.upload.is_none() {
            self.endpoint.put(self.connection);
        }
    }
}
