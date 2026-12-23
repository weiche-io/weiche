//! HTTP protocol execution on a single Stellio worker.
mod batch;
pub mod h1;
pub mod h2;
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

    pub fn record(&self, event: Event, bytes: usize) {
        if let Some(record) = &self.0 {
            record(event, bytes);
        }
    }

    fn read(&self, bytes: usize) {
        self.record(if bytes == 0 { Event::UpEof } else { Event::Up }, bytes);
    }
}
