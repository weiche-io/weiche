//! apply controller snapshots and acknowledge only fully bound revisions.
use super::{
    super::{
        control::ProxySettings,
        ir::{GatewaySnapshot, Revision},
        log,
        metrics::ProxyMetrics,
        traffic::Capture,
    },
    config,
    net::WorkerGroupState,
    subscription::{self, Update},
};
use anyhow::Context;
use asyncband::shutdown::ShutdownWatch;
use std::{fs, io, mem::DropGuard, sync::Arc, time::Duration};
use tokio::{
    sync::{mpsc, watch},
    time::{Instant, sleep, sleep_until},
};

/// allow time for the kubelet to project new credentials after a leader change.
const MAX_STALE: Duration = Duration::from_secs(180);
/// full snapshot version reported to the controller and kubelet.
const READY: &str = "/run/weiche/ready";

/// kubelet exec probe, including the applied local revision for diagnostics.
pub fn ready() -> anyhow::Result<()> {
    println!("{}", fs::read_to_string(READY).context("listeners pending")?);
    Ok(())
}

/// withdraw the readiness marker until all workers acknowledge the new revision.
fn pending() -> io::Result<()> {
    match fs::remove_file(READY) {
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
        result => result,
    }
}

/// bind a complete frame and its listener identity to a local worker revision.
#[derive(Clone)]
struct Version {
    digest: String,
    listeners: String,
    revision: Revision,
}

/// last fully installed configuration and the deadline for a route-only reload.
#[derive(Default)]
struct Readiness {
    serving: Option<Version>,
    deadline: Option<Instant>,
}

impl Readiness {
    /// publish a version only after every worker reports successful admission.
    fn update(&mut self, desired: Option<&Version>, workers: &[Option<Revision>]) {
        // a missing listener on any worker invalidates the old revision immediately.
        let Some(next) = desired.filter(|_| workers.iter().all(Option::is_some)) else {
            *self = Self::default();
            return;
        };
        if workers.iter().all(|&rev| rev == Some(next.revision)) {
            self.serving = Some(next.clone());
            self.deadline = None;
            return;
        }
        // allow one probe period for route-only changes. further updates
        // must not extend a stalled worker's deadline.
        let now = Instant::now();
        let until = self.deadline.get_or_insert(now + Duration::from_secs(1));
        if now >= *until
            || self
                .serving
                .as_ref()
                .is_none_or(|old| old.listeners != next.listeners)
        {
            *self = Self::default();
        }
    }

    /// a stalled worker may never wake the monitor with another report.
    async fn expired(&self) {
        match self.deadline {
            Some(until) => sleep_until(until).await,
            None => std::future::pending().await,
        }
    }
}

/// apply the latest authenticated snapshot without opening a Kubernetes client.
pub async fn run(
    settings: ProxySettings,
    mut tx: config::Writer,
    mut workers: watch::Receiver<WorkerGroupState>,
    metrics: Arc<ProxyMetrics>,
    stop: ShutdownWatch,
    traffic: Arc<Capture>,
) -> anyhow::Result<()> {
    pending()?;
    // workers may still be draining when the watch exits on an error.
    let _withdraw = DropGuard::new(&metrics, |metrics| {
        metrics.set_ready(false);
        if let Err(error) = pending() {
            log!(error, "could not withdraw readiness", error = error.to_string());
        }
    });
    let pod = fs::read_to_string("/etc/weiche/pod-uid").context("read proxy pod UID")?;
    let (updates, mut incoming) = mpsc::channel(1);
    let (ack, reports) = watch::channel(None);
    let connection =
        subscription::follow(&settings.gateway_uid, pod.trim(), updates, reports);
    let shutdown = super::super::shutdown();
    let stop = stop.shutdown_requested();
    let stale = sleep(MAX_STALE);
    tokio::pin!(connection, stop, shutdown, stale);
    let mut desired = None;
    let mut readiness = Readiness::default();
    loop {
        let update = tokio::select! {
            _ = &mut shutdown => break,
            _ = &mut stop => break,
            _ = &mut connection => break,
            change = workers.changed() => {
                change.context("worker reports stopped")?;
                None
            }
            _ = readiness.expired() => None,
            _ = &mut stale, if desired.is_some() => {
                // withdraw readiness and drain the workers before kubelet restarts us.
                log!(warn, "controller unavailable, shutting down with expired snapshot");
                break;
            }
            next = incoming.recv() => {
                stale.as_mut().reset(Instant::now() + MAX_STALE);
                next
            }
        };
        match update {
            Some(Update::Snapshot(digest, snapshot)) => {
                if let Err(error) = traffic.apply(snapshot.capture) {
                    log!(
                        warn,
                        "could not start traffic capture",
                        error = error.to_string()
                    );
                }
                let serving = !snapshot.gateway.is_empty();
                let revision = tx.publish(snapshot.gateway);
                metrics.snapshot_reloaded(Some(revision));
                desired = serving.then_some(Version {
                    digest,
                    listeners: snapshot.listeners,
                    revision,
                });
            }
            Some(Update::Withdraw) => {
                traffic.apply(None)?;
                tx.publish(GatewaySnapshot::default());
                desired = None;
            }
            Some(Update::Heartbeat) => continue,
            None => {}
        }
        readiness.update(desired.as_ref(), &workers.borrow_and_update());
        let next = readiness.serving.as_ref().map(|v| &v.digest);
        if ack.borrow().as_ref() != next {
            if let Some(version) = next {
                fs::write("/run/weiche/ready.tmp", version)?;
                fs::rename("/run/weiche/ready.tmp", READY)?;
            } else {
                pending()?;
            }
            metrics.set_ready(next.is_some());
            ack.send_replace(next.cloned());
        }
    }
    Ok(())
}
