//! report producer backpressure separately from stdout failures.
use super::LOGS;
use std::{fmt::Write as _, sync::atomic::Ordering::Relaxed};

/// expose operational logs on both roles and access logs on proxies only.
pub fn render(out: &mut String) {
    let Some(logs) = LOGS.get() else { return };
    // aggregate worker queues only at scrape time, without allocating idle queues.
    let mut depth = 0;
    let mut dropped = 0;
    for queue in logs.access.iter().filter_map(|slot| slot.get()) {
        depth += queue.events.len();
        dropped += queue.dropped.load(Relaxed);
    }
    let mut samples =
        |name: &str, kind: &str, help: &str, operational: u64, access: u64| {
            let _ = writeln!(out, "# HELP {name} {help}\n# TYPE {name} {kind}");
            let _ = writeln!(out, "{name}{{kind=\"operational\"}} {operational}");
            if !logs.access.is_empty() {
                let _ = writeln!(out, "{name}{{kind=\"access\"}} {access}");
            }
        };
    samples(
        "weiche_log_queue_depth",
        "gauge",
        "Records waiting for the log writer.",
        logs.operational.events.len() as u64,
        depth as u64,
    );
    samples(
        "weiche_log_records_dropped_total",
        "counter",
        "Records rejected by full log queues.",
        logs.operational.dropped.load(Relaxed),
        dropped,
    );
    samples(
        "weiche_log_records_written_total",
        "counter",
        "Records in batches fully written to stdout.",
        logs.operational_written.load(Relaxed),
        logs.access_written.load(Relaxed),
    );
    out.push_str("# HELP weiche_log_write_errors_total Log batches that failed to write completely to stdout.\n# TYPE weiche_log_write_errors_total counter\n");
    let _ = writeln!(
        out,
        "weiche_log_write_errors_total {}",
        logs.write_errors.load(Relaxed)
    );
}
