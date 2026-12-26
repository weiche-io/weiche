//! count each request exactly once under its selected resource or unmatched.
use super::{ProxyMetrics, Route};
use http::{StatusCode, Version};
use std::{
    fmt::Write as _,
    sync::{
        Arc,
        atomic::{AtomicI64, AtomicU64, Ordering},
    },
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
#[derive(Debug, Default)]
#[repr(align(64))]
pub struct WorkerMetrics {
    /// worker index used to select the matching shard on a route.
    id: usize,
    /// requests started minus finished on this worker.
    in_flight: AtomicI64,
    /// response outcomes indexed by [protocol][status_class].
    requests: [[AtomicU64; 6]; 3],
    /// non-cumulative completed response buckets, including the overflow bucket.
    buckets: [AtomicU64; BUCKETS_NS.len() + 1],
    /// total completed duration across protocols in nanoseconds.
    duration_ns: AtomicU64,
    /// upstream HTTP retry attempts issued by this worker.
    retries: AtomicU64,
}

impl WorkerMetrics {
    /// called synchronously when the downstream request guard is created.
    pub fn start_request(&self) {
        self.in_flight.fetch_add(1, Ordering::Relaxed);
    }

    /// move the in-flight permit before any asynchronous forwarding.
    pub fn matched(&self, shards: &Shards) -> Arc<Self> {
        self.in_flight.fetch_sub(1, Ordering::Relaxed);
        let next = shards[self.id].clone();
        next.start_request();
        next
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
        self.duration_ns.fetch_add(elapsed, Ordering::Relaxed);
        let bucket = BUCKETS_NS
            .iter()
            .position(|&bound| elapsed <= bound)
            .unwrap_or(BUCKETS_NS.len());
        self.buckets[bucket].fetch_add(1, Ordering::Relaxed);
    }

    /// record one upstream HTTP retry attempt.
    pub fn retry(&self) {
        self.retries.fetch_add(1, Ordering::Relaxed);
    }
}

/// snapshots share the shard array. individual requests own their worker shard.
pub type Shards = Arc<[Arc<WorkerMetrics>]>;

/// allocate only on configuration changes, never while serving a request.
pub fn shards(workers: usize) -> Shards {
    (0..workers)
        .map(|id| Arc::new(WorkerMetrics { id, ..Default::default() }))
        .collect()
}

/// keep retired counters until old worker views and delivery callbacks drain.
fn live(shards: &Shards) -> bool {
    Arc::strong_count(shards) > 1 || shards.iter().any(|s| Arc::strong_count(s) > 1)
}

impl ProxyMetrics {
    /// map snapshot-local indices back to stable names across hot reloads.
    pub fn bind_routes(&self, routes: &[Arc<Route>]) -> Vec<Shards> {
        let Some(unmatched) = &self.unmatched else { return Vec::new() };
        let mut registry = self.routes.lock().unwrap();
        let slots = routes
            .iter()
            .map(|route| {
                registry
                    .entry(route.clone())
                    .or_insert_with(|| shards(unmatched.len()))
                    .clone()
            })
            .collect();
        // bound retention even when the metrics endpoint is never scraped.
        registry.retain(|_, s| live(s));
        slots
    }

    /// release the registry before walking worker counters or formatting samples.
    pub fn render_routes(&self, out: &mut String) {
        let Some(unmatched) = &self.unmatched else { return };
        let mut rows = vec![(None, unmatched.clone())];
        self.routes.lock().unwrap().retain(|route, s| {
            let keep = live(s);
            rows.push((Some(route.clone()), s.clone()));
            keep
        });
        let samples: Vec<_> = rows
            .into_iter()
            .map(|(route, row)| Sample::read(route.as_deref(), &row))
            .collect();
        out.push_str("# HELP weiche_route_requests_total Downstream outcomes by matched Gateway API route, including cancellations.\n# TYPE weiche_route_requests_total counter\n");
        for s in &samples {
            for (p, proto) in PROTOCOLS.iter().enumerate() {
                for (i, status) in STATUSES.iter().enumerate() {
                    let _ = writeln!(
                        out,
                        "weiche_route_requests_total{{{},protocol=\"{proto}\",status=\"{status}\"}} {}",
                        s.labels, s.requests[p][i]
                    );
                }
            }
        }
        out.push_str("# HELP weiche_route_request_duration_seconds Completed downstream requests through response encoding.\n# TYPE weiche_route_request_duration_seconds histogram\n");
        for s in &samples {
            let mut total = 0;
            for (le, count) in BUCKETS_LE.into_iter().chain(["+Inf"]).zip(s.buckets) {
                total += count;
                let _ = writeln!(
                    out,
                    "weiche_route_request_duration_seconds_bucket{{{},le=\"{le}\"}} {total}",
                    s.labels
                );
            }
            let _ = writeln!(
                out,
                "weiche_route_request_duration_seconds_sum{{{}}} {:.9}",
                s.labels,
                s.duration_ns as f64 / 1e9
            );
            let _ = writeln!(
                out,
                "weiche_route_request_duration_seconds_count{{{}}} {total}",
                s.labels
            );
        }
        out.push_str("# HELP weiche_route_requests_in_flight Downstream requests still executing.\n# TYPE weiche_route_requests_in_flight gauge\n");
        for s in &samples {
            let _ = writeln!(
                out,
                "weiche_route_requests_in_flight{{{}}} {}",
                s.labels, s.in_flight
            );
        }
        out.push_str("# HELP weiche_route_retries_total Additional upstream attempts dispatched.\n# TYPE weiche_route_retries_total counter\n");
        for s in &samples {
            let _ =
                writeln!(out, "weiche_route_retries_total{{{}}} {}", s.labels, s.retries);
        }
    }
}

/// one scrape's values for a resource across all workers.
#[derive(Default)]
struct Sample {
    labels: String,
    requests: [[u64; 6]; 3],
    buckets: [u64; BUCKETS_NS.len() + 1],
    duration_ns: u64,
    in_flight: i64,
    retries: u64,
}

impl Sample {
    /// aggregate disjoint buckets once for consistent count and overflow values.
    fn read(route: Option<&Route>, row: &Shards) -> Self {
        // Kubernetes resource names cannot contain quotes, backslashes or newlines.
        let labels = match route {
            Some(r) => format!(
                r#"route_kind="{}",route_namespace="{}",route="{}""#,
                r.kind, r.namespace, r.name
            ),
            None => r#"route_kind="unmatched",route_namespace="-",route="-""#.into(),
        };
        let mut sample = Self { labels, ..Default::default() };
        for worker in row.iter() {
            sample.in_flight += worker.in_flight.load(Ordering::Relaxed);
            sample.retries += worker.retries.load(Ordering::Relaxed);
            sample.duration_ns = sample
                .duration_ns
                .wrapping_add(worker.duration_ns.load(Ordering::Relaxed));
            for (sum, counter) in sample
                .requests
                .iter_mut()
                .flatten()
                .zip(worker.requests.iter().flatten())
            {
                *sum += counter.load(Ordering::Relaxed);
            }
            for (sum, counter) in sample.buckets.iter_mut().zip(&worker.buckets) {
                *sum += counter.load(Ordering::Relaxed);
            }
        }
        sample
    }
}
