//! HTTP protocol execution on a single Stellio worker.
mod batch;
pub mod h1;
mod h2;
mod server;
pub use server::{Server, Service};
pub mod h3;
pub mod io;
pub mod wire;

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

mod body;
mod client;
mod replay;
mod upload;
pub use body::{RequestBody, ResponseBody};
pub use client::{
    Client, Deadlines, Dispatch, Exchange, Failure, Origin, PoolConfig, Retry, Timeouts,
    Upgrade,
};
use serde::{Deserialize, Serialize};

/// supported upstream HTTP wire protocols.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum Protocol {
    /// use HTTP/1.1 for upstream requests.
    #[default]
    Http1,
    /// use HTTP/2 for upstream requests.
    Http2,
}
