//! lock-free per-worker metrics and Prometheus text exposition.
pub mod server;

use http::{StatusCode, Version};
pub use server::{listen_addr, serve};
use std::{
    fmt::Write as _,
    sync::{
        Arc,
        atomic::{AtomicI64, AtomicU64, Ordering},
    },
    time::Instant,
};

/// fixed downstream HTTP protocol labels.
const PROTOCOLS: [&str; 3] = ["http1", "http2", "http3"];

/// fixed HTTP status class labels, including cancelled requests.
const STATUSES: [&str; 6] = ["1xx", "2xx", "3xx", "4xx", "5xx", "cancelled"];

/// latency histogram bucket upper bounds in nanoseconds.
const BUCKETS_NS: [u64; 12] = [
    500_000,
    1_000_000,
    2_500_000,
    5_000_000,
    10_000_000,
    25_000_000,
    50_000_000,
    100_000_000,
    250_000_000,
    500_000_000,
    1_000_000_000,
    5_000_000_000,
];

/// string forms matching BUCKETS_NS in seconds.
const BUCKETS_LE: [&str; 12] = [
    "0.0005", "0.001", "0.0025", "0.005", "0.01", "0.025", "0.05", "0.1", "0.25", "0.5",
    "1", "5",
];

/// map an HTTP version to its fixed protocol label index.
fn protocol_index(version: Version) -> usize {
    match version {
        Version::HTTP_3 => 2,
        Version::HTTP_2 => 1,
        _ => 0,
    }
}

/// map an optional HTTP status to its fixed status class label index.
fn status_index(status: Option<StatusCode>) -> usize {
    match status.as_ref().map(StatusCode::as_u16) {
        Some(100..=199) => 0,
        Some(200..=299) => 1,
        Some(300..=399) => 2,
        Some(400..=499) => 3,
        Some(500..=599) => 4,
        _ => 5,
    }
}

/// single-writer worker shard padded to avoid cross-core cache-line bouncing.
#[repr(align(64))]
pub struct WorkerMetrics {
    /// requests started minus finished on this worker.
    in_flight: AtomicI64,
    /// completed requests indexed by [protocol][status_class].
    requests: [[AtomicU64; 6]; 3],
    /// non-cumulative latency bucket counts indexed by [protocol][bucket].
    buckets: [[AtomicU64; 12]; 3],
    /// total request duration in nanoseconds indexed by [protocol].
    duration_ns: [AtomicU64; 3],
    /// upstream HTTP retry attempts issued by this worker.
    retries: AtomicU64,
}

impl Default for WorkerMetrics {
    fn default() -> Self {
        Self {
            in_flight: AtomicI64::new(0),
            requests: std::array::from_fn(|_| std::array::from_fn(|_| AtomicU64::new(0))),
            buckets: std::array::from_fn(|_| std::array::from_fn(|_| AtomicU64::new(0))),
            duration_ns: std::array::from_fn(|_| AtomicU64::new(0)),
            retries: AtomicU64::new(0),
        }
    }
}

impl WorkerMetrics {
    /// start tracking one downstream HTTP request on this worker.
    pub fn start_request(self: &Arc<Self>, version: Version) -> RequestGuard {
        self.in_flight.fetch_add(1, Ordering::Relaxed);
        RequestGuard {
            shard: self.clone(),
            protocol: protocol_index(version),
            start: Instant::now(),
            status: None,
        }
    }

    /// record one upstream HTTP retry attempt.
    pub fn retry(&self) {
        self.retries.fetch_add(1, Ordering::Relaxed);
    }
}

/// RAII guard ensuring cancelled HTTP requests still update in-flight and status counts.
pub struct RequestGuard {
    shard: Arc<WorkerMetrics>,
    protocol: usize,
    start: Instant,
    status: Option<StatusCode>,
}

impl RequestGuard {
    /// record the selected downstream response status.
    pub fn finish(&mut self, status: StatusCode) {
        self.status = Some(status);
    }
}

impl Drop for RequestGuard {
    fn drop(&mut self) {
        let elapsed = self.start.elapsed().as_nanos().min(u64::MAX as u128) as u64;
        self.shard.in_flight.fetch_sub(1, Ordering::Relaxed);
        self.shard.requests[self.protocol][status_index(self.status)]
            .fetch_add(1, Ordering::Relaxed);
        self.shard.duration_ns[self.protocol].fetch_add(elapsed, Ordering::Relaxed);
        if let Some(bucket) = BUCKETS_NS.iter().position(|&bound| elapsed <= bound) {
            self.shard.buckets[self.protocol][bucket].fetch_add(1, Ordering::Relaxed);
        }
    }
}

/// control-plane metrics registry for the gateway controller.
#[derive(Default)]
pub struct ControlMetrics {
    leader: AtomicU64,
    reconciles_ok: AtomicU64,
    reconciles_err: AtomicU64,
    gateways_total: AtomicU64,
    gateways_accepted: AtomicU64,
    gateways_programmed: AtomicU64,
}

impl ControlMetrics {
    /// record whether this controller replica holds the writer lease.
    pub fn set_leader(&self, leader: bool) {
        self.leader.store(u64::from(leader), Ordering::Relaxed);
    }

    /// record the outcome and gateway counts of one reconcile pass.
    pub fn reconciled(&self, ok: bool, total: usize, accepted: usize, programmed: usize) {
        if ok {
            self.reconciles_ok.fetch_add(1, Ordering::Relaxed);
        } else {
            self.reconciles_err.fetch_add(1, Ordering::Relaxed);
        }
        self.gateways_total.store(total as u64, Ordering::Relaxed);
        self.gateways_accepted.store(accepted as u64, Ordering::Relaxed);
        self.gateways_programmed.store(programmed as u64, Ordering::Relaxed);
    }

    /// render all controller metrics in Prometheus text exposition format.
    pub fn render(&self) -> String {
        let mut out = String::with_capacity(1024);
        let _ = writeln!(
            out,
            "# HELP weiche_control_leader Whether this controller replica holds the lease."
        );
        let _ = writeln!(out, "# TYPE weiche_control_leader gauge");
        let _ = writeln!(
            out,
            "weiche_control_leader {}",
            self.leader.load(Ordering::Relaxed)
        );
        let _ = writeln!(
            out,
            "# HELP weiche_control_reconciles_total Total controller reconcile passes."
        );
        let _ = writeln!(out, "# TYPE weiche_control_reconciles_total counter");
        let _ = writeln!(
            out,
            "weiche_control_reconciles_total{{result=\"ok\"}} {}",
            self.reconciles_ok.load(Ordering::Relaxed)
        );
        let _ = writeln!(
            out,
            "weiche_control_reconciles_total{{result=\"error\"}} {}",
            self.reconciles_err.load(Ordering::Relaxed)
        );
        let _ =
            writeln!(out, "# HELP weiche_control_gateways Observed Gateways by status.");
        let _ = writeln!(out, "# TYPE weiche_control_gateways gauge");
        let _ = writeln!(
            out,
            "weiche_control_gateways{{state=\"total\"}} {}",
            self.gateways_total.load(Ordering::Relaxed)
        );
        let _ = writeln!(
            out,
            "weiche_control_gateways{{state=\"accepted\"}} {}",
            self.gateways_accepted.load(Ordering::Relaxed)
        );
        let _ = writeln!(
            out,
            "weiche_control_gateways{{state=\"programmed\"}} {}",
            self.gateways_programmed.load(Ordering::Relaxed)
        );
        out
    }
}
