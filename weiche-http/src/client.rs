//! upstream HTTP transports, pooling and request dispatch.
mod connector;
mod deadline;
mod dispatch;
mod http1;
mod http2;
mod pool;
mod upgrade;
mod upstream;

pub use deadline::{Deadlines, TimedBody, Timeouts};
pub use dispatch::{Dispatch, Failure, Retry};
pub use http1::ResponseSlot;
pub use http2::Http2Lease;
pub use pool::Client;
pub use upgrade::{InvalidUpgrade, Upgrade};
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
    /// total socket budget across all origins.
    pub max_connections: NonZeroUsize,
    /// local ceiling on concurrent streams per HTTP/2 connection.
    pub max_streams: u32,
    /// maximum HTTP/1 field count.
    pub max_headers: usize,
    /// head size, output watermark and optional replay limit in bytes.
    pub max_buffer: usize,
    /// TCP, TLS and protocol negotiation share this timeout.
    pub connect_timeout: Duration,
    /// maximum idle age of a reusable connection.
    pub idle_timeout: Duration,
    /// grace period for a pending HTTP/2 upload after delivery.
    pub upload_drain: Duration,
}
