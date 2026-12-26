//! bounded worker queues and a single owner for process stdout.
mod metrics;
mod output;
mod writer;

use super::proxy::http::access::Event;
use crossbeam_queue::ArrayQueue;
pub use metrics::render;
use std::{
    io,
    mem::DropGuard,
    sync::{
        OnceLock,
        atomic::{
            AtomicBool, AtomicU64,
            Ordering::{Relaxed, Release, SeqCst},
        },
        mpsc,
    },
    thread,
};
use tracing_subscriber::EnvFilter;

/// one fixed-capacity access queue per HTTP worker, allocated on first use.
const ACCESS_CAPACITY: usize = 512;
/// reserve separate space for operational events even during a traffic spike.
const DIAGNOSTIC_CAPACITY: usize = 1024;

/// the process installs one subscriber and one writer for its entire role.
static LOGS: OnceLock<Logs> = OnceLock::new();

/// independent queues prevent a busy worker from consuming another worker's slots.
struct Logs {
    access: Box<[OnceLock<Queue<Event>>]>,
    operational: Queue<Box<[u8]>>,
    /// producers only signal the writer when it has exhausted all queues.
    writer: thread::Thread,
    idle: AtomicBool,
    stopping: AtomicBool,
    /// only the writer updates these totals, once per successful batch.
    access_written: AtomicU64,
    operational_written: AtomicU64,
    /// stdout batches that could not be delivered completely.
    write_errors: AtomicU64,
}

/// count rejected records locally so a saturated queue never blocks a worker.
struct Queue<T> {
    events: ArrayQueue<T>,
    dropped: AtomicU64,
}

impl<T> Queue<T> {
    /// allocate the ring once, without a per-event queue node.
    fn new(capacity: usize) -> Self {
        Self {
            events: ArrayQueue::new(capacity),
            dropped: AtomicU64::new(0),
        }
    }
}

impl Logs {
    /// preserve older records and release the rejected event immediately.
    fn push<T>(&self, queue: &Queue<T>, event: T) {
        if queue.events.push(event).is_err() {
            queue.dropped.fetch_add(1, Relaxed);
        } else if self.idle.load(SeqCst) {
            // the token survives a wake between the last queue check and park.
            self.writer.unpark();
        }
    }
}

/// transfer ownership of a completed exchange to its worker's queue.
pub fn access(worker: usize, event: Event) {
    if let Some(logs) = LOGS.get() {
        let queue = logs.access[worker].get_or_init(|| Queue::new(ACCESS_CAPACITY));
        logs.push(queue, event);
    }
}

/// tracing formats one complete JSON line per write, including its newline.
struct Diagnostic(&'static Logs);

impl io::Write for Diagnostic {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.0.push(&self.0.operational, bytes.into());
        Ok(bytes.len())
    }

    /// the writer owns flushing for both event types.
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// start before any producers and join after the role and all its workers exit.
pub fn init(cpu: Option<usize>, workers: usize) -> anyhow::Result<impl Drop> {
    let output = output::Output::open()?;
    let (ready, started) = mpsc::channel();
    let handle = thread::Builder::new().name("weiche-log".into()).spawn(move || {
        // report affinity failures to the launcher before accepting traffic.
        if let Some(cpu) = cpu
            && let Err(error) = super::affinity::pin(cpu)
        {
            let _ = ready.send(Err(error));
            return;
        }
        let logs = LOGS.get_or_init(|| Logs {
            access: (0..workers).map(|_| OnceLock::new()).collect(),
            operational: Queue::new(DIAGNOSTIC_CAPACITY),
            writer: thread::current(),
            idle: AtomicBool::new(false),
            stopping: AtomicBool::new(false),
            access_written: AtomicU64::new(0),
            operational_written: AtomicU64::new(0),
            write_errors: AtomicU64::new(0),
        });
        if ready.send(Ok(logs)).is_ok() {
            writer::run(logs, output);
        }
    })?;
    let guard = DropGuard::new(handle, |handle| {
        if let Some(logs) = LOGS.get() {
            logs.stopping.store(true, Release);
            handle.thread().unpark();
        }
        if handle.join().is_err() {
            eprintln!("weiche: log writer panicked");
        }
    });
    let logs = started.recv()??;
    let filter =
        EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    tracing_subscriber::fmt()
        .json()
        .with_env_filter(filter)
        .with_writer(move || Diagnostic(logs))
        .try_init()
        .map_err(anyhow::Error::msg)?;
    Ok(guard)
}
