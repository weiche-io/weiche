//! fixed 32-byte little-endian headers and records. one directory per pod.
use super::{Config, Event, Protocol, Recorder};
use std::{
    fs::{self, File, OpenOptions},
    io::{self, BufRead, BufReader, BufWriter, Read, Write},
    os::unix::fs::{DirBuilderExt, OpenOptionsExt},
    path::{Path, PathBuf},
    sync::atomic::Ordering::{Acquire, Relaxed, Release},
    thread,
    time::Duration,
};

/// format version identifies both the event layout and the code tables.
const MAGIC: &[u8; 8] = b"WEITR001";
/// each physical write holds at most this many bytes.
const BATCH: usize = 64 * 1024;

/// names sort in creation order even across container restarts.
fn name(index: u64) -> String {
    format!("traffic-{index:020}.wct")
}

/// keep each research log next to its v1 timing file.
fn sidecar(dir: &Path, index: u64) -> PathBuf {
    dir.join(name(index)).with_extension("wcr")
}

/// enumerate only regular files in this recorder's reserved namespace.
fn segments(dir: &Path) -> io::Result<Vec<u64>> {
    let mut entries = Vec::new();
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        let file = entry.file_name();
        if let Some(text) = file.to_str()
            && let Some(n) =
                text.strip_prefix("traffic-").and_then(|s| s.strip_suffix(".wct"))
            && let Ok(index) = n.parse::<u64>()
            && name(index) == text
            && entry.file_type()?.is_file()
        {
            entries.push(index);
        }
    }
    entries.sort_unstable();
    Ok(entries)
}

/// one append-only pair per uninterrupted capture interval. create a new
/// pair on recovery so a torn record cannot desynchronize subsequent rows.
struct Journal {
    events: File,
    metrics: File,
}

impl Journal {
    /// exclusive creation protects earlier samples, including a partial pair
    /// from a crash or a previous writer that ran out of space.
    fn open(dir: &Path, header: &[u8; 32]) -> io::Result<Self> {
        fs::DirBuilder::new().recursive(true).mode(0o700).create(dir)?;
        let last = segments(dir)?.last().copied().unwrap_or(0);
        let mut create = OpenOptions::new();
        create.write(true).create_new(true).mode(0o600);
        for index in last.saturating_add(1)..=u64::MAX {
            if sidecar(dir, index).try_exists()? {
                continue;
            }
            let mut events = create.open(dir.join(name(index)))?;
            events.write_all(header)?;
            let metrics = create.open(sidecar(dir, index))?;
            return Ok(Self { events, metrics });
        }
        Err(io::Error::other("traffic file index exhausted"))
    }

    /// the bounded queues absorb transient storage stalls off the worker.
    fn append(&mut self, data: &[u8], research: &[u8]) -> io::Result<()> {
        self.events.write_all(data)?;
        self.metrics.write_all(research)
    }
}

/// finish one capture before publishing the next. never hold the policy lock over I/O.
pub fn run(r: &Recorder, dir: PathBuf, epoch: u64) {
    let mut generation = 0;
    loop {
        let current = r.requested.lock().unwrap();
        if r.stop.load(Acquire) {
            return;
        }
        let Some(config) = *current else {
            drop(current);
            thread::park();
            continue;
        };
        generation += 1;
        r.every.store(config.every.get(), Relaxed);
        r.active.store(generation, Release);
        drop(current);
        drain(r, &dir, config, epoch, generation);
    }
}

/// drain the lock-free queue in batches and back off on a broken volume.
fn drain(r: &Recorder, dir: &Path, config: Config, epoch: u64, generation: u64) {
    let every = config.every.get();
    let mut header = [0; 32];
    header[..8].copy_from_slice(MAGIC);
    header[8..16].copy_from_slice(&fastrand::u64(..).to_le_bytes());
    header[16..24].copy_from_slice(&epoch.to_le_bytes());
    header[24..28].copy_from_slice(&every.to_le_bytes());
    // create an empty, exportable directory even before the first sample arrives.
    // log the first failure in an outage. keep counting while the volume is down.
    let mut unavailable = false;
    let mut report = |error: Option<&io::Error>| {
        if let Some(error) = error {
            r.errors.fetch_add(1, Relaxed);
            if !unavailable {
                super::super::log!(
                    warn,
                    "traffic storage unavailable",
                    error = error.to_string()
                );
            }
        }
        unavailable = error.is_some();
    };
    let mut journal = Journal::open(dir, &header).inspect_err(|e| report(Some(e))).ok();
    let run = format!("{:016x}", word(&header, 8));
    let mut meter = super::research::Meter::new(r);
    let mut measurements = Vec::with_capacity(BATCH);
    let mut profiles = std::collections::HashMap::new();
    let mut batch = Vec::with_capacity(BATCH);
    loop {
        batch.clear();
        measurements.clear();
        while batch.len() < BATCH
            && let Some((owner, row)) = r.queue.pop()
        {
            // a producer may have been preempted between observing the old policy
            // and enqueueing a row. never attach that row to another run.
            if owner == generation {
                meter.count(&row);
                batch.extend_from_slice(&row);
            } else {
                r.dropped.fetch_add(1, Relaxed);
            }
        }
        let mut points = 0;
        while measurements.len() < BATCH
            && let Some((owner, point)) = r.points.pop()
        {
            // avoid relabelling old observations during a hot policy change.
            if owner == generation {
                point.write(&run, r, epoch, &mut profiles, &mut measurements);
                points += 1;
            } else {
                r.missed.fetch_add(1, Relaxed);
            }
        }
        let last = r.active.load(Acquire) != generation
            && r.queue.is_empty()
            && r.points.is_empty();
        meter.flush(r, &run, epoch, last, &mut measurements);
        if batch.is_empty() && measurements.is_empty() {
            thread::park_timeout(Duration::from_millis(10));
            continue;
        }
        let result = (|| {
            if journal.is_none() {
                journal = Some(Journal::open(dir, &header)?);
            }
            journal.as_mut().unwrap().append(&batch, &measurements)
        })();
        let events = (batch.len() / 32) as u64;
        report(result.as_ref().err());
        match result {
            Ok(()) => {
                r.written.fetch_add(events, Relaxed);
            }
            Err(_) => {
                journal = None;
                r.dropped.fetch_add(events, Relaxed);
                r.missed.fetch_add(points, Relaxed);
                if r.active.load(Acquire) == generation {
                    thread::park_timeout(Duration::from_secs(1));
                }
            }
        }
        if last {
            break;
        }
    }
}

/// decode a little-endian integer from a fixed-width header or record.
fn word(row: &[u8; 32], offset: usize) -> u64 {
    u64::from_le_bytes(row[offset..offset + 8].try_into().unwrap())
}

/// export each file's current complete prefix. an external archive may move a listed
/// segment before it opens. an already open file remains readable after unlink.
pub fn export(dir: &Path) -> io::Result<()> {
    let mut out = BufWriter::new(io::stdout().lock());
    for index in segments(dir)? {
        let file = match OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NOFOLLOW)
            .open(dir.join(name(index)))
        {
            Ok(file) => file,
            Err(e) if e.kind() == io::ErrorKind::NotFound => continue,
            Err(e) => return Err(e),
        };
        let rows = file.metadata()?.len() / 32;
        // a concurrent writer or an interrupted process may leave a partial tail.
        if rows < 2 {
            continue;
        }
        let mut reader = BufReader::new(file);
        let mut row = [0; 32];
        reader.read_exact(&mut row)?;
        if &row[..8] != MAGIC {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "unknown traffic format",
            ));
        }
        let run = word(&row, 8);
        let start_us = word(&row, 16);
        let sample_every = u32::from_le_bytes(row[24..28].try_into().unwrap());
        for _ in 1..rows {
            reader.read_exact(&mut row)?;
            let t = word(&row, 0);
            let flow = word(&row, 8);
            let seq = word(&row, 16);
            let bytes = u32::from_le_bytes(row[24..28].try_into().unwrap());
            let protocol = Protocol::decode(row[28])?;
            let event = Event::decode(row[29])?;
            writeln!(
                out,
                r#"{{"v":1,"run":"{run:016x}","start_us":{start_us},"t_ns":{t},"flow":{flow},"seq":{seq},"protocol":"{protocol}","event":"{event}","bytes":{bytes},"sample_every":{sample_every}}}"#
            )?;
        }
    }
    out.flush()
}

/// copy only complete JSON lines from the size seen at open. a live writer
/// can grow the file or disappear between directory listing and open.
pub fn export_research(dir: &Path) -> io::Result<()> {
    let mut out = BufWriter::new(io::stdout().lock());
    for index in segments(dir)? {
        let file = match OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
            .open(sidecar(dir, index))
        {
            Ok(file) => file,
            Err(e) if e.kind() == io::ErrorKind::NotFound => continue,
            Err(e) => return Err(e),
        };
        let len = file.metadata()?.len();
        let mut reader = BufReader::new(file.take(len));
        let mut line = Vec::new();
        loop {
            line.clear();
            reader.read_until(b'\n', &mut line)?;
            // never report a partial line as a successful measurement.
            if !line.ends_with(b"\n") {
                break;
            }
            out.write_all(&line)?;
        }
    }
    out.flush()
}
