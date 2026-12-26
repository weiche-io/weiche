//! record HTTP outcomes on the worker handling the request.
use http::{StatusCode, Version};
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};
/// fixed downstream HTTP protocol labels.
pub const PROTOCOLS: [&str; 3] = ["http1", "http2", "http3"];

/// fixed HTTP status class labels, including cancelled requests.
pub const STATUSES: [&str; 6] = ["1xx", "2xx", "3xx", "4xx", "5xx", "cancelled"];

/// latency histogram bucket upper bounds in nanoseconds.
pub const BUCKETS_NS: [u64; 12] = [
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
pub const BUCKETS_LE: [&str; 12] = [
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
    pub in_flight: AtomicI64,
    /// response outcomes indexed by [protocol][status_class].
    pub requests: [[AtomicU64; 6]; 3],
    /// non-cumulative completed response buckets, including the overflow bucket.
    pub buckets: [[AtomicU64; BUCKETS_NS.len() + 1]; 3],
    /// total request duration in nanoseconds indexed by [protocol].
    pub duration_ns: [AtomicU64; 3],
    /// upstream HTTP retry attempts issued by this worker.
    pub retries: AtomicU64,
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
    /// called synchronously when the downstream request guard is created.
    pub fn start_request(&self) {
        self.in_flight.fetch_add(1, Ordering::Relaxed);
    }

    /// share the access event's outcome and elapsed time. only completed
    /// responses contribute a sample to the latency histogram.
    pub fn finish_request(
        &self,
        version: Version,
        status: Option<StatusCode>,
        elapsed: u64,
    ) {
        let protocol = protocol_index(version);
        self.in_flight.fetch_sub(1, Ordering::Relaxed);
        self.requests[protocol][status_index(status)].fetch_add(1, Ordering::Relaxed);
        if status.is_none() {
            return;
        }
        self.duration_ns[protocol].fetch_add(elapsed, Ordering::Relaxed);
        let bucket = BUCKETS_NS
            .iter()
            .position(|&bound| elapsed <= bound)
            .unwrap_or(BUCKETS_NS.len());
        self.buckets[protocol][bucket].fetch_add(1, Ordering::Relaxed);
    }

    /// record one upstream HTTP retry attempt.
    pub fn retry(&self) {
        self.retries.fetch_add(1, Ordering::Relaxed);
    }
}
