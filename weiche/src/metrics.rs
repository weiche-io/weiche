//! Prometheus text exposition for the gateway controller.
pub mod server;

pub use server::{listen_addr, serve};
use std::{
    fmt::Write as _,
    sync::atomic::{AtomicU64, Ordering},
};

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
