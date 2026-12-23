//! optional, payload-free downstream timing. only the background thread owns files.
mod config;
mod memory;
pub use memory::render_workers;
mod relay;
pub use relay::{Activity, Steering};
mod research;
use super::proxy::{admission::Admission, net::steering::Directory};
pub use research::driver_label;
mod storage;
pub use config::Config;

use crossbeam_queue::ArrayQueue;
use std::{
    env,
    fmt::Write,
    io,
    path::PathBuf,
    sync::{
        Arc, Mutex, OnceLock,
        atomic::{
            AtomicBool, AtomicU32, AtomicU64,
            Ordering::{Acquire, Relaxed, Release},
        },
    },
    thread::{self, JoinHandle},
    time::{Instant, SystemTime, UNIX_EPOCH},
};

/// one recorder for the lifetime of the proxy process. controllers never initialize it.
static RECORDER: OnceLock<Recorder> = OnceLock::new();

/// closed vocabulary shared by the writer and the offline decoder.
macro_rules! codes {
    ($name:ident, $($variant:ident => $text:literal),+) => {
        #[doc = concat!("stable v1 ",stringify!($name)," codes, in wire order.")]
        #[derive(Clone, Copy)]
        #[repr(u8)]
        pub enum $name {
            $(#[doc=$text] $variant,)+
        }
        impl $name {
            /// reject unknown codes rather than silently mislabel measurements.
            fn decode(code: u8) -> io::Result<&'static str> {
                [$($text),+].get(code as usize).copied().ok_or_else(|| io::ErrorKind::InvalidData.into())
            }
        }
    }
}

codes!(Protocol, Tcp=>"tcp", Passthrough=>"tls_passthrough", Http=>"http",
    Https=>"https", Udp=>"udp", H3=>"h3");
codes!(Event, Open=>"open", Up=>"up", Down=>"down", UpEof=>"up_eof",
    DownEof=>"down_eof", Close=>"close", Request=>"request", Response=>"response");

/// live capture settings and bounded handoff from all Stellio workers.
struct Recorder {
    /// global admission counters, including unsampled traffic.
    admission: Arc<Admission>,
    /// resident workers and their live reservation ledgers.
    directory: Arc<Directory>,
    /// monotonic origin shared across workers.
    start: Instant,
    /// the process owns the writer until it joins or the proxy exits on timeout.
    writer: Mutex<Option<JoinHandle<()>>>,
    /// requested settings shared only by the snapshot subscription and storage thread.
    requested: Mutex<Option<Config>>,
    /// zero disables sampling, a fresh generation fences existing flows on each change.
    active: AtomicU64,
    /// published by the writer before activating each capture interval.
    every: AtomicU32,
    /// process-local identifier allocator, independent of network addresses.
    next: AtomicU64,
    /// tag queued rows to keep late completions out of a later capture interval.
    queue: ArrayQueue<(u64, [u8; 32])>,
    /// separate queue so a slow JSON encoder never displaces v1 records.
    points: ArrayQueue<(u64, relay::Point)>,
    /// lost relay observations, independent of missing timing records.
    missed: AtomicU64,
    /// records rejected by a full queue or lost on a storage error.
    dropped: AtomicU64,
    /// complete rows accepted by the filesystem.
    written: AtomicU64,
    /// failed filesystem operations.
    errors: AtomicU64,
    /// stop accepting events and drain the tail on proxy shutdown.
    stop: AtomicBool,
}

/// sampled state shared across the halves of a connection or HTTP/3 session.
struct Selected {
    /// destination queue, always valid for the lifetime of the process.
    recorder: &'static Recorder,
    /// interval that admitted this flow. never resume a partially observed flow.
    generation: u64,
    /// opaque identifier local to this run.
    id: u64,
    /// allocate sequence numbers before enqueueing so gaps remain visible.
    seq: AtomicU64,
    /// downstream protocol, without address, listener or route names.
    protocol: Protocol,
}

impl Selected {
    /// timestamp a successful transfer without inspecting its payload.
    fn record(&self, event: Event, bytes: usize) {
        let r = self.recorder;
        // disabling capture also revokes long-lived streams and UDP peers.
        if r.active.load(Acquire) != self.generation {
            return;
        }
        let mut row = [0; 32];
        row[..8].copy_from_slice(&(r.start.elapsed().as_nanos() as u64).to_le_bytes());
        row[8..16].copy_from_slice(&self.id.to_le_bytes());
        row[16..24].copy_from_slice(&self.seq.fetch_add(1, Relaxed).to_le_bytes());
        row[24..28].copy_from_slice(&(bytes as u32).to_le_bytes());
        row[28] = self.protocol as u8;
        row[29] = event as u8;
        if r.queue.push((self.generation, row)).is_err() {
            r.dropped.fetch_add(1, Relaxed);
        }
    }
}

impl Drop for Selected {
    /// cancellation and errors close a flow even without a clean EOF.
    fn drop(&mut self) {
        self.record(Event::Close, 0);
    }
}

/// an empty handle adds no allocation, clock read or queue operation.
#[derive(Clone, Default)]
pub struct Flow(Option<Arc<Selected>>);

impl Flow {
    /// adapt sampled HTTP traffic without allocating for unsampled connections.
    pub fn http(protocol: Protocol) -> weiche_http::Trace {
        use weiche_http::Event as Http;
        let Some(selected) = Self::open(protocol).0 else { return Default::default() };
        weiche_http::Trace::new(move |event, bytes| {
            let event = match event {
                Http::Up => Event::Up,
                Http::Down => Event::Down,
                Http::UpEof => Event::UpEof,
                Http::DownEof => Event::DownEof,
                Http::Request => Event::Request,
                Http::Response => Event::Response,
            };
            selected.record(event, bytes);
        })
    }

    /// select once at admission, before either direction starts.
    pub fn open(protocol: Protocol) -> Self {
        let Some(r) = RECORDER.get() else { return Self::default() };
        let generation = r.active.load(Acquire);
        if generation == 0 || fastrand::u32(..r.every.load(Relaxed)) != 0 {
            return Self::default();
        }
        let selected = Arc::new(Selected {
            recorder: r,
            generation,
            id: r.next.fetch_add(1, Relaxed),
            seq: AtomicU64::new(0),
            protocol,
        });
        selected.record(Event::Open, 0);
        Self(Some(selected))
    }

    /// record a direction or lifecycle marker, including zero-byte datagrams.
    pub fn record(&self, event: Event, bytes: usize) {
        if let Some(s) = &self.0 {
            s.record(event, bytes);
        }
    }

    /// a zero-byte stream read signals an upload half-close.
    pub fn read(&self, bytes: usize) {
        self.record(if bytes == 0 { Event::UpEof } else { Event::Up }, bytes);
    }
}

/// expose aggregate health without introducing per-connection labels.
pub fn render(out: &mut String) {
    if let Some(r) = RECORDER.get() {
        let _ = writeln!(
            out,
            "# HELP weiche_traffic_active Whether a sampling interval is active."
        );
        let _ = writeln!(out, "# TYPE weiche_traffic_active gauge");
        let _ = writeln!(
            out,
            "weiche_traffic_active {}",
            u8::from(r.active.load(Acquire) != 0)
        );
        for (name, counter, help) in [
            ("events_written", &r.written, "Timing events written to storage."),
            (
                "events_dropped",
                &r.dropped,
                "Timing events lost to queue pressure or storage failure.",
            ),
            (
                "research_dropped",
                &r.missed,
                "Relay observations lost to queue pressure or storage failure.",
            ),
            ("storage_errors", &r.errors, "Failed timing storage operations."),
        ] {
            let _ = writeln!(out, "# HELP weiche_traffic_{name}_total {help}");
            let _ = writeln!(
                out,
                "# TYPE weiche_traffic_{name}_total counter\nweiche_traffic_{name}_total {}",
                counter.load(Relaxed)
            );
        }
    }
}

/// the operator may relocate storage. a directory alone never enables capture.
fn directory() -> PathBuf {
    env::var_os("WEICHE_TRAFFIC_DIR")
        .filter(|s| !s.is_empty())
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("/var/lib/weiche-traffic"))
}

/// supervise one lazy writer across Gateway updates and worker shutdown.
pub struct Capture {
    /// global admission counters, including unsampled traffic.
    admission: Arc<Admission>,
    /// resident workers and their live reservation ledgers.
    directory: Arc<Directory>,
    /// keep storage off the worker CPUs when possible.
    cpu: usize,
}

impl Capture {
    /// the disabled path needs no queue, file or background thread.
    pub fn new(cpu: usize, admission: Arc<Admission>, directory: Arc<Directory>) -> Self {
        Self { cpu, admission, directory }
    }

    /// called serially by the snapshot subscription, independently of listener revisions.
    pub fn apply(&self, next: Option<Config>) -> io::Result<()> {
        if next.is_none() && RECORDER.get().is_none() {
            return Ok(());
        }
        let r = RECORDER.get_or_init(|| Recorder {
            start: Instant::now(),
            admission: self.admission.clone(),
            directory: self.directory.clone(),
            requested: Mutex::new(None),
            writer: Mutex::new(None),
            active: AtomicU64::new(0),
            every: AtomicU32::new(1),
            next: AtomicU64::new(1),
            queue: ArrayQueue::new(16384),
            points: ArrayQueue::new(1024),
            missed: AtomicU64::new(0),
            dropped: AtomicU64::new(0),
            written: AtomicU64::new(0),
            errors: AtomicU64::new(0),
            stop: AtomicBool::new(false),
        });
        let mut current = r.requested.lock().unwrap();
        // an unrelated route update must not split flows or start a file.
        if *current == next {
            return Ok(());
        }
        let mut owner = r.writer.lock().unwrap();
        if owner.is_none() {
            let cpu = self.cpu;
            let epoch = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map_err(io::Error::other)?
                .as_micros() as u64;
            let writer = thread::Builder::new().name("weiche-traffic".into()).spawn(
                move || {
                    let _ = super::affinity::pin(cpu);
                    super::logging::prepare_thread();
                    storage::run(r, directory(), epoch);
                },
            )?;
            *owner = Some(writer);
        }
        r.active.store(0, Release);
        *current = next;
        owner.as_ref().unwrap().thread().unpark();
        Ok(())
    }
}

impl Drop for Capture {
    /// stop publication after the watch and workers have relinquished capture.
    fn drop(&mut self) {
        let Some(r) = RECORDER.get() else { return };
        // synchronize with the writer publishing a new generation during shutdown.
        let mut current = r.requested.lock().unwrap();
        *current = None;
        r.stop.store(true, Release);
        r.active.store(0, Release);
        drop(current);
        if let Some(writer) = r.writer.lock().unwrap().as_ref() {
            writer.thread().unpark();
        }
    }
}

/// called only at proxy process exit, after all workers and their rings retire.
/// a blocked file syscall cannot be cancelled by dropping a Rust thread handle.
/// keep it in the process recorder on timeout and fail the exiting process.
pub fn join_writer() -> io::Result<()> {
    let Some(r) = RECORDER.get() else { return Ok(()) };
    let mut owner = r.writer.lock().unwrap();
    let Some(writer) = owner.as_ref() else { return Ok(()) };
    let deadline = Instant::now() + std::time::Duration::from_millis(500);
    while !writer.is_finished() {
        // a stalled volume must not prevent the proxy process from exiting.
        if Instant::now() >= deadline {
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "traffic writer did not stop within 500 ms",
            ));
        }
        thread::sleep(std::time::Duration::from_millis(2));
    }
    owner
        .take()
        .unwrap()
        .join()
        .map_err(|_| io::Error::other("traffic writer panicked"))?;
    super::log!(
        info,
        "traffic recorder stopped",
        written = r.written.load(Relaxed),
        dropped = r.dropped.load(Relaxed),
        errors = r.errors.load(Relaxed),
        drained = true
    );
    Ok(())
}

/// export the full history without installing a shell or opening a listener.
pub fn export() -> anyhow::Result<()> {
    storage::export(&directory())?;
    Ok(())
}

/// export performance measurements keyed to the retained v1 traffic.
pub fn research() -> anyhow::Result<()> {
    storage::export_research(&directory())?;
    Ok(())
}
