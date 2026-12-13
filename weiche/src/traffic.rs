//! optional, payload-free downstream timing. only the background thread owns files.
mod storage;

use anyhow::Context;
use crossbeam_queue::ArrayQueue;
use std::{
    env,
    fmt::Write,
    io,
    path::PathBuf,
    sync::{
        Arc, OnceLock,
        atomic::{
            AtomicBool, AtomicU64,
            Ordering::{Relaxed, Release},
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

/// immutable capture settings and bounded handoff from all Compio workers.
struct Recorder {
    /// monotonic origin shared across workers.
    start: Instant,
    /// one independent selection per flow, never per packet.
    every: u32,
    /// process-local identifier allocator, independent of network addresses.
    next: AtomicU64,
    /// fixed-width records awaiting a batch write.
    queue: ArrayQueue<[u8; 32]>,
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
        let mut row = [0; 32];
        row[..8].copy_from_slice(&(r.start.elapsed().as_nanos() as u64).to_le_bytes());
        row[8..16].copy_from_slice(&self.id.to_le_bytes());
        row[16..24].copy_from_slice(&self.seq.fetch_add(1, Relaxed).to_le_bytes());
        row[24..28].copy_from_slice(&(bytes as u32).to_le_bytes());
        row[28] = self.protocol as u8;
        row[29] = event as u8;
        if r.stop.load(Relaxed) || r.queue.push(row).is_err() {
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
    /// select once at admission, before either direction starts.
    pub fn open(protocol: Protocol) -> Self {
        let Some(r) = RECORDER.get() else { return Self::default() };
        if fastrand::u32(..r.every) != 0 {
            return Self::default();
        }
        let selected = Arc::new(Selected {
            recorder: r,
            id: r.next.fetch_add(1, Relaxed),
            seq: AtomicU64::new(0),
            protocol,
        });
        selected.record(Event::Open, 0);
        Self(Some(selected))
    }

    /// preserve the original copy path for unsampled TCP connections.
    pub fn sampled(&self) -> bool {
        self.0.is_some()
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
        for (name, counter, help) in [
            ("events_written", &r.written, "Timing events written before rotation."),
            (
                "events_dropped",
                &r.dropped,
                "Timing events lost to queue pressure or storage failure.",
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

/// positive, bounded startup limits from the platform-controlled pod template.
fn limit(key: &str, default: u32, max: u32) -> anyhow::Result<u32> {
    let Some(raw) = env::var_os(key) else { return Ok(default) };
    let value = raw
        .to_string_lossy()
        .parse::<u32>()
        .with_context(|| format!("invalid integer for {key}"))?;
    // zero sampling divisors panic and excess retention can exhaust the pod.
    anyhow::ensure!((1..=max).contains(&value), "{key} must be in 1..={max}");
    Ok(value)
}

/// directory is the single opt-in switch. do not create any state when absent.
fn directory() -> Option<PathBuf> {
    env::var_os("WEICHE_TRAFFIC_DIR")
        .filter(|s| !s.is_empty())
        .map(PathBuf::from)
}

/// owns the background writer only while proxy workers are alive.
pub struct Guard(JoinHandle<()>);

/// initialize sampling once, before the first listener starts accepting traffic.
pub fn start(cpu: usize) -> anyhow::Result<Option<Guard>> {
    let Some(dir) = directory() else { return Ok(None) };
    let every = limit("WEICHE_TRAFFIC_SAMPLE_EVERY", 100, u32::MAX)?;
    let count = limit("WEICHE_TRAFFIC_SEGMENTS", 8, 256)? as usize;
    let bytes = limit("WEICHE_TRAFFIC_SEGMENT_MIB", 16, 1024)? as usize * (1 << 20);
    let epoch = SystemTime::now().duration_since(UNIX_EPOCH)?.as_micros() as u64;
    let r = Recorder {
        start: Instant::now(),
        every,
        next: AtomicU64::new(1),
        queue: ArrayQueue::new(16384),
        dropped: AtomicU64::new(0),
        written: AtomicU64::new(0),
        errors: AtomicU64::new(0),
        stop: AtomicBool::new(false),
    };
    RECORDER
        .set(r)
        .map_err(|_| anyhow::anyhow!("traffic recorder already started"))?;
    let recorder = RECORDER.get().unwrap();
    let handle =
        thread::Builder::new().name("weiche-traffic".into()).spawn(move || {
            let _ = super::affinity::pin(cpu);
            super::logging::prepare_thread();
            storage::run(recorder, dir, count, bytes, epoch);
        })?;
    Ok(Some(Guard(handle)))
}

impl Drop for Guard {
    /// allow a bounded drain without letting a stalled volume block proxy exit.
    fn drop(&mut self) {
        let r = RECORDER.get().unwrap();
        r.stop.store(true, Release);
        self.0.thread().unpark();
        let deadline = Instant::now() + std::time::Duration::from_millis(500);
        while !self.0.is_finished() && Instant::now() < deadline {
            thread::sleep(std::time::Duration::from_millis(2));
        }
        super::log!(
            info,
            "traffic recorder stopped",
            written = r.written.load(Relaxed),
            dropped = r.dropped.load(Relaxed),
            errors = r.errors.load(Relaxed),
            drained = self.0.is_finished()
        );
    }
}

/// export the retained window without installing a shell or opening a listener.
pub fn export() -> anyhow::Result<()> {
    let path =
        directory().ok_or_else(|| anyhow::anyhow!("WEICHE_TRAFFIC_DIR is not set"))?;
    storage::export(&path)?;
    Ok(())
}
