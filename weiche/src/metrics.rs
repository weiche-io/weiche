//! lock-free per-worker metrics and Prometheus text exposition.
pub mod server;

mod route;
use super::proxy::http::router::Route;
pub use route::{Shards, WorkerMetrics};
pub use server::{listen_addr, start};
use std::{
    collections::BTreeMap,
    fmt::Write as _,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
};

/// shared proxy metrics registry aggregated only on Prometheus scrapes.
pub struct ProxyMetrics {
    /// requests that never selected a rule, including early resets.
    unmatched: Option<Shards>,
    /// only snapshot publication and scrapes need the resource index.
    routes: Mutex<BTreeMap<Arc<Route>, Shards>>,
    /// last applied gateway snapshot revision.
    snapshot_revision: AtomicU64,
    /// successful snapshot reloads.
    snapshot_reloads_ok: AtomicU64,
    /// snapshots rejected during decoding.
    snapshot_reloads_err: AtomicU64,
    /// workers that scheduled a retry after failing to bind a listener.
    bind_retries: AtomicU64,
    /// live controller stream, independent of retained data-plane readiness.
    connected: AtomicU64,
    /// a nonempty desired snapshot has not yet reached all workers.
    pending: AtomicU64,
    /// 1 when all workers have bound the active snapshot, else 0.
    ready: AtomicU64,
}

impl ProxyMetrics {
    /// omit HTTP shards entirely when proxy metrics are disabled.
    pub fn new(workers: usize, enabled: bool) -> Arc<Self> {
        Arc::new(Self {
            unmatched: enabled.then(|| route::shards(workers)),
            routes: Mutex::default(),
            snapshot_revision: AtomicU64::new(0),
            snapshot_reloads_ok: AtomicU64::new(0),
            snapshot_reloads_err: AtomicU64::new(0),
            connected: AtomicU64::new(0),
            pending: AtomicU64::new(0),
            bind_retries: AtomicU64::new(0),
            ready: AtomicU64::new(0),
        })
    }

    /// return the shard owned by the given worker index.
    pub fn worker(&self, id: usize) -> Option<Arc<WorkerMetrics>> {
        self.unmatched.as_ref().map(|row| row[id].clone())
    }

    /// count each fully acknowledged routing revision once, including across reconnects.
    pub fn snapshot_state(&self, desired: Option<usize>, serving: Option<usize>) {
        self.pending.store(u64::from(desired != serving), Ordering::Relaxed);
        if let Some(rev) = serving
            && self.snapshot_revision.swap(rev as u64, Ordering::Relaxed) != rev as u64
        {
            self.snapshot_reloads_ok.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// count an undecodable snapshot independently of transport reconnects.
    pub fn snapshot_rejected(&self) {
        self.snapshot_reloads_err.fetch_add(1, Ordering::Relaxed);
    }

    /// report each worker reconciliation that needs to retry a bind.
    pub fn bind_retry(&self) {
        self.bind_retries.fetch_add(1, Ordering::Relaxed);
    }

    /// reflect the lifetime of the authenticated subscription.
    pub fn set_connected(&self, connected: bool) {
        self.connected.store(u64::from(connected), Ordering::Relaxed);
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
        self.render_routes(&mut out);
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
            "# HELP weiche_snapshot_reloads_total Fully bound local revisions or snapshot decode failures."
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
        out.push_str("# HELP weiche_controller_connected Whether the proxy has an authenticated controller stream.\n# TYPE weiche_controller_connected gauge\n");
        let _ = writeln!(
            out,
            "weiche_controller_connected {}",
            self.connected.load(Ordering::Relaxed)
        );
        out.push_str("# HELP weiche_snapshot_pending Whether a desired routing revision is awaiting workers.\n# TYPE weiche_snapshot_pending gauge\n");
        let _ = writeln!(
            out,
            "weiche_snapshot_pending {}",
            self.pending.load(Ordering::Relaxed)
        );
        out.push_str("# HELP weiche_listener_bind_retries_total Worker reconciliations requiring another listener bind attempt.\n# TYPE weiche_listener_bind_retries_total counter\n");
        let _ = writeln!(
            out,
            "weiche_listener_bind_retries_total {}",
            self.bind_retries.load(Ordering::Relaxed)
        );
        let _ = writeln!(out, "# HELP weiche_ready Whether the proxy is ready to serve.");
        let _ = writeln!(out, "# TYPE weiche_ready gauge");
        let _ = writeln!(out, "weiche_ready {}", self.ready.load(Ordering::Relaxed));
        super::traffic::render_workers(&mut out, directory);
        super::traffic::render(&mut out);
        super::logging::render(&mut out);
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
    /// immutable parent decisions from the latest completed compilation.
    route_conditions: Mutex<Arc<str>>,
}

impl ControlMetrics {
    /// record whether this controller replica holds the writer lease.
    pub fn set_leader(&self, leader: bool) {
        self.leader.store(u64::from(leader), Ordering::Relaxed);
        if !leader {
            self.set_route_conditions(String::new());
        }
    }

    /// replace all parents at once so removed routes disappear on the next scrape.
    pub fn set_route_conditions(&self, conditions: String) {
        let text = conditions.into();
        *self.route_conditions.lock().unwrap() = text;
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
        let conditions = self.route_conditions.lock().unwrap().clone();
        out.push_str("# HELP weiche_control_route_condition Gateway API route parent condition from the latest compilation.\n# TYPE weiche_control_route_condition gauge\n");
        out.push_str(&conditions);
        super::logging::render(&mut out);
        out
    }
}
