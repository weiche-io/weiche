//! fixed 32-byte little-endian headers and records. one directory per pod.
use super::{Config, Event, Protocol, Recorder};
use std::{
    collections::VecDeque,
    fs::{self, File, OpenOptions},
    io::{self, BufReader, BufWriter, Read, Write},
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

/// enumerate only regular files in this recorder's reserved namespace.
fn segments(dir: &Path) -> io::Result<VecDeque<u64>> {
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
    Ok(entries.into())
}

/// retained file indices and the current append-only segment.
struct Window {
    /// includes the current file until rotation.
    entries: VecDeque<u64>,
    /// bytes available for complete event records.
    remaining: usize,
    /// one writer exclusively owns the current file.
    file: Option<File>,
}

impl Window {
    /// recover retention state after restart or a transient volume error.
    fn open(dir: &Path, config: Config) -> io::Result<Self> {
        fs::DirBuilder::new().recursive(true).mode(0o700).create(dir)?;
        // a smaller live budget must also cover files from previous intervals.
        let mut entries = VecDeque::new();
        for index in segments(dir)? {
            let path = dir.join(name(index));
            if fs::metadata(&path)?.len() > config.bytes as u64 {
                fs::remove_file(path)?;
            } else {
                entries.push_back(index);
            }
        }
        while entries.len() > config.count {
            fs::remove_file(dir.join(name(entries.pop_front().unwrap())))?;
        }
        Ok(Self { entries, remaining: 0, file: None })
    }

    /// evict before creating the next file. never overwrite an active inode.
    fn append(
        &mut self,
        dir: &Path,
        count: usize,
        size: usize,
        header: &[u8; 32],
        data: &[u8],
    ) -> io::Result<()> {
        if self.remaining < data.len() {
            self.file = None;
            let index = self
                .entries
                .back()
                .copied()
                .unwrap_or(0)
                .checked_add(1)
                .ok_or_else(|| io::Error::other("traffic segment index exhausted"))?;
            while self.entries.len() >= count {
                fs::remove_file(dir.join(name(self.entries.pop_front().unwrap())))?;
            }
            let mut file = OpenOptions::new()
                .write(true)
                .create_new(true)
                .mode(0o600)
                .open(dir.join(name(index)))?;
            file.write_all(header)?;
            self.file = Some(file);
            self.entries.push_back(index);
            self.remaining = size - header.len();
        }
        self.file.as_mut().unwrap().write_all(data)?;
        self.remaining -= data.len();
        Ok(())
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
        r.every.store(config.every, Relaxed);
        r.active.store(generation, Release);
        drop(current);
        drain(r, &dir, config, epoch, generation);
    }
}

/// drain the lock-free queue in batches and back off on a broken volume.
fn drain(r: &Recorder, dir: &Path, config: Config, epoch: u64, generation: u64) {
    let Config { every, count, bytes: size } = config;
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
    let mut window = Window::open(dir, config).inspect_err(|e| report(Some(e))).ok();
    let mut batch = Vec::with_capacity(BATCH);
    loop {
        batch.clear();
        while batch.len() < BATCH
            && let Some((owner, row)) = r.queue.pop()
        {
            // a producer may have been preempted between observing the old policy
            // and enqueueing a row. never attach that row to another run.
            if owner == generation {
                batch.extend_from_slice(&row);
            } else {
                r.dropped.fetch_add(1, Relaxed);
            }
        }
        if batch.is_empty() {
            if r.active.load(Acquire) != generation && r.queue.is_empty() {
                break;
            }
            thread::park_timeout(Duration::from_millis(10));
            continue;
        }
        let result = (|| {
            if window.is_none() {
                window = Some(Window::open(dir, config)?);
            }
            window.as_mut().unwrap().append(dir, count, size, &header, &batch)
        })();
        let events = (batch.len() / 32) as u64;
        report(result.as_ref().err());
        match result {
            Ok(()) => {
                r.written.fetch_add(events, Relaxed);
            }
            Err(_) => {
                window = None;
                r.dropped.fetch_add(events, Relaxed);
                if r.active.load(Acquire) == generation {
                    thread::park_timeout(Duration::from_secs(1));
                }
            }
        }
    }
}

/// decode a little-endian integer from a fixed-width header or record.
fn word(row: &[u8; 32], offset: usize) -> u64 {
    u64::from_le_bytes(row[offset..offset + 8].try_into().unwrap())
}

/// export each file's current complete prefix. rotation may retire a listed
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
