//! worker-local HTTP execution on Stellio.
//!
//! give [Server] a negotiated TCP connection and a [Service]. for QUIC, pass
//! the same service to [h3::Session]. each connection drives its streams and
//! cancels outstanding handlers on close. the service can inspect the status
//! and edit response headers. after it returns, the server applies the original
//! request method and protocol version and restores any negotiated upgrade.
//! only a successful HTTP/1 switching response transfers the socket to a tunnel.
//!
//! use one [Client] per worker. [Client::reconcile] associates caller-defined
//! keys with transport factories. include protocol and TLS identity in the key
//! so a configuration change cannot recycle a socket across trust boundaries.
//! [Client::send] performs one attempt and returns the outcome separately from
//! the ability to replay the body. the caller chooses whether to retry.
//!
//! return the entire [Exchange] to the server or call [Exchange::deliver] so
//! an early response can make progress alongside a pending request upload.
//! dropping the exchange cancels that work. downstream completion indicates
//! codec acceptance, which can precede the HTTP/2 driver's socket flush.
mod batch;
mod body;
mod client;
pub mod h1;
mod h2;
pub mod h3;
pub mod io;
mod replay;
mod server;
mod upload;
pub mod wire;

pub use body::{RequestBody, ResponseBody};
pub use client::{
    Client, Deadlines, Dispatch, Exchange, Failure, InvalidUpgrade, Origin, PoolConfig,
    Retry, Timeouts, Upgrade,
};
use serde::{Deserialize, Serialize};
pub use server::{Server, Service};
use std::rc::Rc;

/// per-connection events reported to an optional observer.
#[derive(Clone, Copy)]
pub enum Event {
    Up,
    Down,
    UpEof,
    DownEof,
    Request,
    Response,
}

/// no callback or heap allocation is required for unobserved connections.
#[derive(Clone, Default)]
pub struct Trace(Option<Rc<dyn Fn(Event, usize)>>);

impl Trace {
    pub fn new(record: impl Fn(Event, usize) + 'static) -> Self {
        Self(Some(Rc::new(record)))
    }

    fn record(&self, event: Event, bytes: usize) {
        if let Some(record) = &self.0 {
            record(event, bytes);
        }
    }

    fn read(&self, bytes: usize) {
        self.record(if bytes == 0 { Event::UpEof } else { Event::Up }, bytes);
    }
}

/// supported upstream HTTP wire protocols.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum Protocol {
    /// use HTTP/1.1 for upstream requests.
    #[default]
    Http1,
    /// use HTTP/2 for upstream requests.
    Http2,
}
