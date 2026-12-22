//! exclusive HTTP/1 leases and idle connection reuse.
use super::{
    super::http::h1::Socket,
    connector::open,
    pool::{ConnectionPool, Endpoint, Slot},
};
use std::{future::poll_fn, task::Poll};
use std::{rc::Rc, time::Instant};
use stellio as runtime;

/// a transport and its exclusive connection slot.
struct Connection {
    /// upstream HTTP/1 socket and its read-ahead buffer.
    socket: Socket,
    /// reserved worker capacity.
    _slot: Slot,
}

/// idle HTTP/1 connection waiting for reuse or expiration.
pub struct Idle {
    /// exclusive upstream connection.
    connection: Connection,
    /// checkout or eviction cancels just the watcher, preserving the socket receive.
    _watch: runtime::Task<()>,
}

impl Endpoint {
    /// unsolicited bytes, EOF and errors all invalidate an idle connection.
    fn put(&self, connection: Connection) {
        if self.retired.is_set() || !connection.socket.finished() {
            return;
        }
        let socket = connection.socket.clone();
        let endpoint = self.weak.clone();
        let id = self.serial.get().wrapping_add(1);
        self.serial.set(id);
        let key = (Instant::now(), id);
        let watch = runtime::spawn(async move {
            let _ = socket.readable().await;
            if let Some(endpoint) = endpoint.upgrade() {
                endpoint.idle.borrow_mut().remove(&key);
                endpoint.refresh();
            }
        });
        self.idle.borrow_mut().insert(key, Idle { connection, _watch: watch });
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
            if let Some(((since, _), idle)) = idle {
                endpoint.refresh();
                drop(idle._watch);
                // the CQE can beat the scheduled watcher. claim the same receive
                // before sending anything on a potentially closed transport.
                let socket = &idle.connection.socket;
                if since.elapsed() < self.idle_timeout
                    && poll_fn(|cx| Poll::Ready(socket.poll_readable(cx).is_pending()))
                        .await
                {
                    drop(changed);
                    return Ok(Lease {
                        connection: idle.connection,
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
                let connection = Connection { socket, _slot: slot };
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
    pub upload: Option<runtime::Task<()>>,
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
