//! measure live runs on the writer. a CPU counter has process or
//! host scope, never a speculative attribution to one request.
use super::{
    Event, Recorder,
    memory::{Totals, memory, snapshot},
};
use serde_json::json;
use std::{collections::HashMap, fs, sync::atomic::Ordering::Relaxed, time::Duration};
use stellio::{Driver, host::busy_ticks};

/// stable driver labels shared by traces, metrics and worker logs.
pub fn driver_label(driver: Driver) -> &'static str {
    match driver {
        Driver::Splice => "splice-4k",
        Driver::BpfSplice => "bpf-splice-64k",
        Driver::Multishot => "bpf-multishot-drained",
    }
}

/// missing or reset counters cannot be interpreted as free CPU time.
fn delta(current: Option<u64>, previous: Option<u64>) -> Option<u64> {
    current?.checked_sub(previous?)
}

/// cumulative readings taken off the data plane.
struct Reading {
    /// monotonic time relative to the same origin as v1 rows.
    time: Duration,
    /// all threads in this process.
    process: Option<u64>,
    /// host user, system and interrupt time, including unrelated activity.
    host: Option<u64>,
    /// cgroup v2 CPU consumption, when the pod has a private cgroup namespace.
    usage: Option<u64>,
    /// cgroup v2 quota pressure.
    throttled: Option<u64>,
}

impl Reading {
    /// use null on hosts without a particular measurement interface.
    fn read(r: &Recorder) -> Self {
        let mut time = libc::timespec { tv_sec: 0, tv_nsec: 0 };
        // safety: the syscall writes exactly one timespec on success.
        let rc =
            unsafe { libc::clock_gettime(libc::CLOCK_PROCESS_CPUTIME_ID, &mut time) };
        let cpu = fs::read_to_string("/sys/fs/cgroup/cpu.stat").unwrap_or_default();
        let value = |field| {
            cpu.lines().find_map(|line| {
                let (key, n) = line.split_once(' ')?;
                (key == field).then(|| n.parse().ok()).flatten()
            })
        };
        Self {
            time: r.start.elapsed(),
            process: (rc == 0)
                .then(|| time.tv_sec as u64 * 1_000_000_000 + time.tv_nsec as u64),
            host: busy_ticks().ok(),
            usage: value("usage_usec"),
            throttled: value("throttled_usec"),
        }
    }
}

/// bounded per-interval traffic aggregates, including open connections.
pub struct Meter {
    /// previous CPU readings for this generation only.
    before: Reading,
    /// last ring publication for each worker seen in this run.
    worker_totals: HashMap<usize, Totals>,
    /// cumulative numbers of selected opens and closes.
    active: i64,
    /// counts since the previous flush.
    opened: u64,
    /// observed transfer counts in the two directions.
    transfers: [u64; 2],
    /// bytes by v1 protocol and direction, without extrapolating sampling.
    bytes: [[u64; 2]; 6],
    /// retain a model name without copying hostnames or serial numbers.
    model: Option<String>,
    /// identify the running kernel, even during a pending upgrade.
    kernel: Option<String>,
}

impl Meter {
    /// never attribute samples across a policy change.
    pub fn new(r: &Recorder) -> Self {
        let model = fs::read_to_string("/proc/cpuinfo").ok().and_then(|cpu| {
            cpu.lines().find_map(|line| {
                let (key, name) = line.split_once(':')?;
                (key.trim() == "model name").then(|| name.trim().to_owned())
            })
        });
        Self {
            before: Reading::read(r),
            worker_totals: HashMap::new(),
            active: 0,
            opened: 0,
            transfers: [0; 2],
            bytes: [[0; 2]; 6],
            model,
            kernel: fs::read_to_string("/proc/sys/kernel/osrelease")
                .ok()
                .map(|s| s.trim().to_owned()),
        }
    }

    /// each record is consumed exactly once, independent of flow lifetime.
    pub fn count(&mut self, row: &[u8; 32]) {
        let event = row[29];
        if event == Event::Open as u8 {
            self.opened += 1;
            self.active += 1;
        } else if event == Event::Close as u8 {
            self.active -= 1;
        } else if event == Event::Up as u8 || event == Event::Down as u8 {
            let lane = usize::from(event == Event::Down as u8);
            self.transfers[lane] += 1;
            self.bytes[row[28] as usize][lane] +=
                u64::from(u32::from_le_bytes(row[24..28].try_into().unwrap()));
        }
    }

    /// emit one interval at a time. record the actual duration, even on
    /// shutdown or after a volume stall, so rates have a valid denominator.
    pub fn flush(
        &mut self,
        r: &Recorder,
        run: &str,
        epoch: u64,
        last: bool,
        out: &mut Vec<u8>,
    ) {
        if !last && r.start.elapsed() - self.before.time < Duration::from_secs(1) {
            return;
        }
        let after = Reading::read(r);
        let elapsed = after.time - self.before.time;
        let total: u64 = self.bytes.iter().flatten().sum();
        // safety: sysconf takes a constant name without dereferencing pointers.
        let hz = unsafe { libc::sysconf(libc::_SC_CLK_TCK) };
        let row = json!({
            "v":2, "kind":"window", "run":run, "start_us":epoch, "t_ns":after.time.as_nanos() as u64,
            "elapsed_ns":elapsed.as_nanos() as u64, "last":last, "runtime":"stellio",
            "kernel":self.kernel, "cpu_model":self.model, "policy":"capacity",
            "memory": memory(), "workers": snapshot(&r.directory, &mut self.worker_totals),
            "sample_every":r.every.load(Relaxed),
            "host_busy_ticks":delta(after.host,self.before.host), "ticks_per_second":hz,
            "process_cpu_ns":delta(after.process,self.before.process),
            "cgroup_usage_us":delta(after.usage,self.before.usage),
            "cgroup_throttled_us":delta(after.throttled,self.before.throttled),
            "live":r.admission.live(), "limit":r.admission.limit(), "rejected_total":r.admission.rejected(),
            "sampled_open":self.active, "sampled_new":self.opened, "sampled_transfers":self.transfers,
            "sampled_bytes":self.bytes, "sampled_bps":8.0 * total as f64 / elapsed.as_secs_f64(),
            "research_dropped_total":r.missed.load(Relaxed),
            "dropped_total":r.dropped.load(Relaxed), "storage_errors_total":r.errors.load(Relaxed),
        });
        serde_json::to_writer(&mut *out, &row).unwrap();
        out.push(b'\n');
        self.before = after;
        self.opened = 0;
        self.bytes = [[0; 2]; 6];
        self.transfers = [0; 2];
    }
}
