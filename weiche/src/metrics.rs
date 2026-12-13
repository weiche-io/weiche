//! lock-free per-worker metrics and Prometheus text exposition.
pub mod server;

use http::{StatusCode, Version};
pub use server::{listen_addr, start};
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
    /// response outcomes indexed by [protocol][status_class].
    requests: [[AtomicU64; 6]; 3],
    /// non-cumulative completed response buckets, including the overflow bucket.
    buckets: [[AtomicU64; BUCKETS_NS.len() + 1]; 3],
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

/// track a request until the codec completes its response or the stream ends early.
pub struct RequestGuard {
    shard: Arc<WorkerMetrics>,
    protocol: usize,
    start: Instant,
    status: Option<StatusCode>,
}

impl RequestGuard {
    /// complete the timed downstream response with its encoded status.
    pub fn finish(mut self, status: StatusCode) {
        self.status = Some(status);
    }
}

impl Drop for RequestGuard {
    fn drop(&mut self) {
        self.shard.in_flight.fetch_sub(1, Ordering::Relaxed);
        self.shard.requests[self.protocol][status_index(self.status)]
            .fetch_add(1, Ordering::Relaxed);
        // like Envoy's request timer, only a completed response supplies a latency sample.
        if self.status.is_none() {
            return;
        }
        let elapsed = self.start.elapsed().as_nanos().min(u64::MAX as u128) as u64;
        self.shard.duration_ns[self.protocol].fetch_add(elapsed, Ordering::Relaxed);
        let bucket = BUCKETS_NS
            .iter()
            .position(|&bound| elapsed <= bound)
            .unwrap_or(BUCKETS_NS.len());
        self.shard.buckets[self.protocol][bucket].fetch_add(1, Ordering::Relaxed);
    }
}

/// shared proxy metrics registry aggregated only on Prometheus scrapes.
pub struct ProxyMetrics {
    /// one cache-line-aligned shard per Stellio worker.
    workers: Box<[Arc<WorkerMetrics>]>,
    /// last applied gateway snapshot revision.
    snapshot_revision: AtomicU64,
    /// successful snapshot reloads.
    snapshot_reloads_ok: AtomicU64,
    /// failed snapshot reloads.
    snapshot_reloads_err: AtomicU64,
    /// 1 when all workers have bound the active snapshot, else 0.
    ready: AtomicU64,
}

impl ProxyMetrics {
    /// allocate one metric shard per worker thread.
    pub fn new(workers: usize) -> Arc<Self> {
        let shards = (0..workers)
            .map(|_| Arc::new(WorkerMetrics::default()))
            .collect::<Vec<_>>()
            .into_boxed_slice();
        Arc::new(Self {
            workers: shards,
            snapshot_revision: AtomicU64::new(0),
            snapshot_reloads_ok: AtomicU64::new(0),
            snapshot_reloads_err: AtomicU64::new(0),
            ready: AtomicU64::new(0),
        })
    }

    /// return the shard owned by the given worker index.
    pub fn worker(&self, id: usize) -> Arc<WorkerMetrics> {
        self.workers[id].clone()
    }

    /// record a snapshot reload outcome and revision.
    pub fn snapshot_reloaded(&self, revision: Option<usize>) {
        if let Some(rev) = revision {
            self.snapshot_revision.store(rev as u64, Ordering::Relaxed);
            self.snapshot_reloads_ok.fetch_add(1, Ordering::Relaxed);
        } else {
            self.snapshot_reloads_err.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// record whether the proxy readiness marker is active.
    pub fn set_ready(&self, ready: bool) {
        self.ready.store(u64::from(ready), Ordering::Relaxed);
    }

    /// render all proxy metrics in Prometheus text exposition format.
    pub fn render(
        &self,
        active_conns: usize,
        conn_limit: usize,
        rejected_conns: u64,
        directory: &super::proxy::net::steering::Directory,
    ) -> String {
        let mut out = String::with_capacity(4096);
        let mut in_flight: i64 = 0;
        let mut requests = [[0u64; 6]; 3];
        let mut buckets = [[0u64; BUCKETS_NS.len() + 1]; 3];
        let mut duration_ns = [0u64; 3];
        let mut retries = 0u64;
        for shard in &self.workers {
            in_flight += shard.in_flight.load(Ordering::Relaxed);
            retries += shard.retries.load(Ordering::Relaxed);
            for p in 0..3 {
                duration_ns[p] += shard.duration_ns[p].load(Ordering::Relaxed);
                for s in 0..6 {
                    requests[p][s] += shard.requests[p][s].load(Ordering::Relaxed);
                }
                for (total, local) in buckets[p].iter_mut().zip(&shard.buckets[p]) {
                    *total += local.load(Ordering::Relaxed);
                }
            }
        }
        let _ = writeln!(
            out,
            "# HELP weiche_http_requests_total Downstream HTTP request outcomes, including cancelled streams."
        );
        let _ = writeln!(out, "# TYPE weiche_http_requests_total counter");
        for (p, proto) in PROTOCOLS.iter().enumerate() {
            for (s, status) in STATUSES.iter().enumerate() {
                let _ = writeln!(
                    out,
                    "weiche_http_requests_total{{protocol=\"{proto}\",status=\"{status}\"}} {}",
                    requests[p][s]
                );
            }
        }
        let _ = writeln!(
            out,
            "# HELP weiche_http_request_duration_seconds Time from request handling to downstream response encoding for completed requests."
        );
        let _ = writeln!(out, "# TYPE weiche_http_request_duration_seconds histogram");
        for (p, proto) in PROTOCOLS.iter().enumerate() {
            let mut cumulative = 0u64;
            for (b, le) in BUCKETS_LE.iter().enumerate() {
                cumulative += buckets[p][b];
                let _ = writeln!(
                    out,
                    "weiche_http_request_duration_seconds_bucket{{protocol=\"{proto}\",le=\"{le}\"}} {cumulative}"
                );
            }
            // derive count and +Inf from the same bucket reads as the finite buckets.
            let total = cumulative + buckets[p][BUCKETS_NS.len()];
            let _ = writeln!(
                out,
                "weiche_http_request_duration_seconds_bucket{{protocol=\"{proto}\",le=\"+Inf\"}} {total}"
            );
            let _ = writeln!(
                out,
                "weiche_http_request_duration_seconds_sum{{protocol=\"{proto}\"}} {:.9}",
                duration_ns[p] as f64 / 1e9
            );
            let _ = writeln!(
                out,
                "weiche_http_request_duration_seconds_count{{protocol=\"{proto}\"}} {total}"
            );
        }
        let _ = writeln!(
            out,
            "# HELP weiche_http_requests_in_flight Currently executing HTTP requests."
        );
        let _ = writeln!(out, "# TYPE weiche_http_requests_in_flight gauge");
        let _ = writeln!(out, "weiche_http_requests_in_flight {}", in_flight.max(0));
        let _ = writeln!(
            out,
            "# HELP weiche_upstream_retries_total Total upstream HTTP retry attempts."
        );
        let _ = writeln!(out, "# TYPE weiche_upstream_retries_total counter");
        let _ = writeln!(out, "weiche_upstream_retries_total {retries}");
        let _ = writeln!(
            out,
            "# HELP weiche_downstream_connections_active Active downstream connection permits."
        );
        let _ = writeln!(out, "# TYPE weiche_downstream_connections_active gauge");
        let _ = writeln!(out, "weiche_downstream_connections_active {active_conns}");
        let _ = writeln!(
            out,
            "# HELP weiche_downstream_connections_limit Maximum downstream connection permits."
        );
        let _ = writeln!(out, "# TYPE weiche_downstream_connections_limit gauge");
        let _ = writeln!(out, "weiche_downstream_connections_limit {conn_limit}");
        let _ = writeln!(
            out,
            "# HELP weiche_downstream_connections_rejected_total Downstream connections rejected by admission limit."
        );
        let _ =
            writeln!(out, "# TYPE weiche_downstream_connections_rejected_total counter");
        let _ = writeln!(
            out,
            "weiche_downstream_connections_rejected_total {rejected_conns}"
        );
        let _ = writeln!(
            out,
            "# HELP weiche_snapshot_revision Last applied gateway snapshot revision."
        );
        let _ = writeln!(out, "# TYPE weiche_snapshot_revision gauge");
        let _ = writeln!(
            out,
            "weiche_snapshot_revision {}",
            self.snapshot_revision.load(Ordering::Relaxed)
        );
        let _ = writeln!(
            out,
            "# HELP weiche_snapshot_reloads_total Total gateway snapshot reload attempts."
        );
        let _ = writeln!(out, "# TYPE weiche_snapshot_reloads_total counter");
        let _ = writeln!(
            out,
            "weiche_snapshot_reloads_total{{result=\"ok\"}} {}",
            self.snapshot_reloads_ok.load(Ordering::Relaxed)
        );
        let _ = writeln!(
            out,
            "weiche_snapshot_reloads_total{{result=\"error\"}} {}",
            self.snapshot_reloads_err.load(Ordering::Relaxed)
        );
        let _ = writeln!(out, "# HELP weiche_ready Whether the proxy is ready to serve.");
        let _ = writeln!(out, "# TYPE weiche_ready gauge");
        let _ = writeln!(out, "weiche_ready {}", self.ready.load(Ordering::Relaxed));
        super::traffic::render_issuers(&mut out, directory);
        super::traffic::render(&mut out);
        out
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
