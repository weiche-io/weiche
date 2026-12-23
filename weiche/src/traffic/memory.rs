//! process totals covering every routed TCP connection, independent of sampling.
use super::Steering;
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};

/// publish relaxed counters together with the other research windows.
macro_rules! totals {
    ($($name:ident),*) => {
        $(
            #[doc = concat!("process total for ", stringify!($name), ".")]
            static $name: AtomicU64 = AtomicU64::new(0);
        )*
        /// cumulative counts. admissions and outcomes may fall in different windows.
        pub fn memory() -> serde_json::Value {
            serde_json::json!({$(stringify!($name).to_ascii_lowercase(): $name.load(Relaxed)),*})
        }
    }
}

totals!(
    CAPACITY_REJECTED,
    ADMISSIONS,
    HANDOFFS,
    COMPLETED,
    PEER_CLOSED,
    SETUP_FAILED,
    RELAY_FAILED,
    CANCELLED,
    RELEASED,
    OCCUPIED_NS
);

impl Steering {
    /// no worker had both quota and space to accept this transfer.
    pub fn rejected() {
        CAPACITY_REJECTED.fetch_add(1, Relaxed);
    }

    /// count every reservation, including upstream setup and queued handoffs.
    pub fn admit(self) {
        ADMISSIONS.fetch_add(1, Relaxed);
        if self.ingress != self.owner {
            HANDOFFS.fetch_add(1, Relaxed);
        }
    }
}

/// terminal outcomes are mutually exclusive, including cancellations before setup.
pub fn finish(state: &str) {
    let total = match state {
        "ok" => &COMPLETED,
        "peer_closed" => &PEER_CLOSED,
        "setup_failed" => &SETUP_FAILED,
        "relay_failed" => &RELAY_FAILED,
        "cancelled" => &CANCELLED,
        _ => unreachable!(),
    };
    total.fetch_add(1, Relaxed);
}

/// count the lifetime of the reservation including asynchronous cancellation.
pub fn release(ns: u64) {
    RELEASED.fetch_add(1, Relaxed);
    OCCUPIED_NS.fetch_add(ns, Relaxed);
}

/// cumulative readings on one ring. retain integer precision across windows.
#[derive(Clone, Copy, serde::Serialize)]
pub struct Totals {
    /// all successful data completions.
    data_cqes: u64,
    /// data already in the CQ one turn ago.
    carried_cqes: u64,
    /// data already in the CQ two turns ago.
    twice_cqes: u64,
    /// sum of observed minimum waiting times.
    queue_wait_floor_ns: u64,
}

impl Totals {
    /// omit the first delta and never extrapolate across a reset.
    fn since(self, before: Self) -> Option<Self> {
        Some(Self {
            data_cqes: self.data_cqes.checked_sub(before.data_cqes)?,
            carried_cqes: self.carried_cqes.checked_sub(before.carried_cqes)?,
            twice_cqes: self.twice_cqes.checked_sub(before.twice_cqes)?,
            queue_wait_floor_ns: self
                .queue_wait_floor_ns
                .checked_sub(before.queue_wait_floor_ns)?,
        })
    }
}

/// keep baselines local to one recording generation.
pub fn snapshot(
    directory: &super::Directory,
    previous: &mut HashMap<usize, Totals>,
) -> serde_json::Value {
    let mut multishot = 0;
    let mut splice = 0;
    let workers: Vec<_> = directory
        .handles()
        .map(|(id, handle)| {
            let capacity = handle.capacity();
            let stats = handle.telemetry();
            let p = stats.pressure;
            let totals = Totals {
                data_cqes: stats.data_cqes,
                carried_cqes: stats.carried_cqes,
                twice_cqes: stats.twice_cqes,
                queue_wait_floor_ns: stats.queue_wait_floor_ns,
            };
            let delta =
                previous.insert(id, totals).and_then(|before| totals.since(before));
            match handle.driver() {
                stellio::Driver::Multishot => multishot += 1,
                stellio::Driver::Splice | stellio::Driver::BpfSplice => splice += 1,
            }
            serde_json::json!({
                "id":id, "strategy":super::driver_label(handle.driver()),
                "fallback":handle.setup_error().is_some(),
                "setup_error":handle.setup_error().map(ToString::to_string),
                "capacity":capacity.capacity, "limit":capacity.limit,
                "reserved":capacity.reserved, "running":capacity.running, "ready":p.ready,
                "delay_us":p.delay_us, "stalled":p.stalled,
                "sample_age_ms":p.sample_age_ms, "data_cqes":stats.data_cqes,
                "carried_cqes":stats.carried_cqes, "twice_cqes":stats.twice_cqes,
                "queue_wait_floor_ns":stats.queue_wait_floor_ns, "delta":delta,
            })
        })
        .collect();
    serde_json::json!({ "multishot":multishot, "splice":splice, "issuers":workers })
}

/// expose overload and actual worker capacity even when capture is disabled.
pub fn render_workers(out: &mut String, directory: &super::Directory) {
    use std::fmt::Write;
    let _ = writeln!(
        out,
        "# HELP weiche_relay_capacity_rejected_total Routed connections rejected before upstream setup."
    );
    let _ = writeln!(out, "# TYPE weiche_relay_capacity_rejected_total counter");
    let _ = writeln!(
        out,
        "weiche_relay_capacity_rejected_total {}",
        CAPACITY_REJECTED.load(Relaxed)
    );
    // take a single snapshot per worker and keep each metric family together.
    let snapshots: Vec<_> = directory
        .handles()
        .map(|(i, h)| (i, h, h.capacity(), h.telemetry()))
        .collect();
    let _ = writeln!(
        out,
        "# HELP weiche_relay_issuer_info Resident relay driver and fallback status."
    );
    let _ = writeln!(out, "# TYPE weiche_relay_issuer_info gauge");
    for (id, handle, _, _) in &snapshots {
        let _ = writeln!(
            out,
            r#"weiche_relay_issuer_info{{worker="{id}",driver="{}",fallback="{}"}} 1"#,
            super::driver_label(handle.driver()),
            handle.setup_error().is_some()
        );
    }
    // stale readings remain unknown. zero would claim an observed idle worker.
    macro_rules! metric {
        ($kind:literal, $name:literal, $help:literal, |$cap:pat_param, $stats:pat_param| $value:expr) => {{
            let name = concat!("weiche_relay_issuer_", $name);
            let _ = writeln!(out, "# HELP {name} {}", $help);
            let _ = writeln!(out, "# TYPE {name} {}", $kind);
            for (id, _, $cap, $stats) in &snapshots {
                if let Some(value) = $value {
                    let _ = writeln!(out, r#"{name}{{worker="{id}"}} {value}"#);
                }
            }
        }};
    }
    metric!("gauge", "capacity", "Physical relay slots.", |p, _| Some(p.capacity));
    metric!("gauge", "limit", "Current admission limit.", |p, _| Some(p.limit));
    metric!("gauge", "reserved", "Reservations including setup and drain.", |p, _| Some(
        p.reserved
    ));
    metric!("gauge", "running", "Physical relays awaiting completion.", |p, _| Some(
        p.running
    ));
    metric!(
        "gauge",
        "sample_age_ms",
        "Age of the last snapshot in milliseconds.",
        |_, p| p.pressure.sample_age_ms
    );
    metric!("gauge", "ready", "Peak queued Rust tasks.", |_, p| p.pressure.ready);
    metric!(
        "gauge",
        "delay_us",
        "Peak Rust wake to poll delay in microseconds.",
        |_, p| p.pressure.delay_us
    );
    metric!("gauge", "stalled", "Relays with a backpressured direction.", |_, p| p
        .pressure
        .stalled);
    metric!("counter", "data_cqes_total", "Successful data completions.", |_, p| Some(
        p.data_cqes
    ));
    metric!(
        "counter",
        "carried_cqes_total",
        "Data completions queued across a turn.",
        |_, p| Some(p.carried_cqes)
    );
    metric!(
        "counter",
        "twice_cqes_total",
        "Data completions queued across two turns.",
        |_, p| Some(p.twice_cqes)
    );
    metric!(
        "counter",
        "queue_wait_floor_ns_total",
        "Cumulative minimum CQ wait in nanoseconds.",
        |_, p| Some(p.queue_wait_floor_ns)
    );
}
