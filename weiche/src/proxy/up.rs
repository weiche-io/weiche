//! upstream HTTP transports, pooling and request dispatch.
mod connector;
mod deadline;
mod http1;
mod http2;
mod pool;
mod upgrade;
mod upstream;

pub use deadline::{Deadlines, TimedBody, Timeouts};
pub use http2::Http2Lease;
pub use pool::{ConnectionPool, PooledBody};
pub use upgrade::Upgrade;
pub use upstream::Exchange;
