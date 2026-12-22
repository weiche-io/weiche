//! exclusive HTTP/1 leases and idle connection reuse.
use super::{
    super::http::h1::Socket,
    connector::open,
    pool::{ConnectionPool, Endpoint, Slot},
};
use futures::FutureExt;
use std::{
    rc::Rc,
    time::{Duration, Instant},
};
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
    /// instant at which the connection became idle.
    pub since: Instant,
}

impl Idle {
    /// check whether this idle connection is still open and within the idle timeout.
    pub fn reusable(&self, timeout: Duration) -> bool {
        // EOF, errors and unsolicited bytes all invalidate an idle HTTP/1 socket.
        self.since.elapsed() < timeout
            && self.connection.socket.readable().now_or_never().is_none()
    }
}

impl Endpoint {
    /// publish a reusable connection and notify waiting requests.
    fn put(&self, connection: Connection) {
        // arm the idle receive while returning the lease. a newly submitted
        // operation cannot report EOF on its first poll.
        if !self.retired.is_set()
            && connection.socket.finished()
            && connection.socket.readable().now_or_never().is_none()
        {
            self.idle
                .borrow_mut()
                .push(Idle { connection, since: Instant::now() });
            self.budget.changed.notify_waiters();
        }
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
            let idle = if reuse { endpoint.idle.borrow_mut().pop() } else { None };
            if let Some(idle) = idle {
                if idle.reusable(self.idle_timeout) {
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
                let io = endpoint.dial(open(&endpoint.key, &self.tcp)).await?;
                let socket = Socket::new(io, self.http1.clone());
                let connection = Connection { socket, _slot: slot };
                return Ok(Lease { connection, endpoint, reused: false, upload: None });
            }
            changed.await;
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
