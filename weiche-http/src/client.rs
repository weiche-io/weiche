//! upstream HTTP transports, pooling and request dispatch.
mod connector;
mod dispatch;
pub use dispatch::{Dispatch, Failure, Retry};
mod deadline;
mod http1;
mod http2;
mod pool;
mod upgrade;
mod upstream;

pub use deadline::{Deadlines, TimedBody, Timeouts};
pub use http2::Http2Lease;
pub use pool::{Client, PooledBody};
pub use upgrade::Upgrade;
pub use upstream::Exchange;

use super::{Protocol, io::Io};
use futures::future::LocalBoxFuture;
use std::{net::SocketAddr, num::NonZeroUsize, time::Duration};

/// transport factory retained for a single generation of an upstream.
pub struct Origin {
    address: SocketAddr,
    protocol: Protocol,
    open: Box<dyn Fn() -> LocalBoxFuture<'static, anyhow::Result<Io>>>,
}

impl Origin {
    /// defer connection setup until the pool has reserved a socket slot.
    pub fn new<F: Future<Output = anyhow::Result<Io>> + 'static>(
        address: SocketAddr,
        protocol: Protocol,
        open: impl Fn() -> F + 'static,
    ) -> Self {
        Self {
            address,
            protocol,
            open: Box::new(move || Box::pin(open())),
        }
    }
}

/// limits shared by all upstream origins on one worker.
pub struct PoolConfig {
    pub max_connections: NonZeroUsize,
    pub max_streams: u32,
    pub max_headers: usize,
    pub max_buffer: usize,
    pub connect_timeout: Duration,
    pub idle_timeout: Duration,
    pub upload_drain: Duration,
}
