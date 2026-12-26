//! follow one leader stream, reloading the mounted identity on every reconnect.
use super::super::{
    distribution::{self, HEARTBEAT, Identity, MAX_SNAPSHOT, REVOKED, Snapshot},
    log,
    metrics::ProxyMetrics,
};
use std::time::Duration;
use tokio::{
    sync::{mpsc, watch},
    time::{sleep, timeout},
};

/// only a new snapshot or an explicit withdrawal changes the data plane.
pub enum Update {
    Snapshot(String, Box<Snapshot>),
    Withdraw,
}

/// keep I/O and retries independent of worker readiness and shutdown.
pub async fn follow(
    uid: &str,
    pod: &str,
    updates: mpsc::Sender<Update>,
    mut ack: watch::Receiver<Option<String>>,
    metrics: &ProxyMetrics,
) -> ! {
    loop {
        if let Err(error) = session(uid, pod, &updates, &mut ack, metrics).await {
            log!(warn, "controller disconnected", error = error.to_string());
        }
        // stagger reconnects when a leader change refreshes every projected identity.
        sleep(Duration::from_millis(fastrand::u64(1000..3000))).await;
    }
}

async fn session(
    uid: &str,
    pod: &str,
    updates: &mpsc::Sender<Update>,
    ack: &mut watch::Receiver<Option<String>>,
    metrics: &ProxyMetrics,
) -> anyhow::Result<()> {
    let mut stream = timeout(Duration::from_secs(5), Identity::connect(uid)).await??;
    distribution::write(&mut stream, pod.as_bytes()).await?;
    metrics.set_connected(true);
    let _connected = std::mem::DropGuard::new(metrics, |m| m.set_connected(false));
    let (mut reader, mut writer) = tokio::io::split(stream);
    let receive = async {
        loop {
            let bytes = distribution::read(&mut reader, MAX_SNAPSHOT).await?;
            let next = match bytes.as_slice() {
                // heartbeats only keep the transport alive.
                [] => continue,
                REVOKED => {
                    updates.send(Update::Withdraw).await?;
                    return Ok(());
                }
                _ => Update::Snapshot(
                    distribution::version(&bytes),
                    rmp_serde::from_slice(&bytes)
                        .inspect_err(|_| metrics.snapshot_rejected())?,
                ),
            };
            updates.send(next).await?;
        }
    };
    let send = async {
        loop {
            let current = ack.borrow_and_update().clone().unwrap_or_default();
            distribution::write(&mut writer, current.as_bytes()).await?;
            tokio::select! {
                changed = ack.changed() => changed?,
                _ = sleep(HEARTBEAT) => {}
            }
        }
    };
    tokio::select! { result = receive => result, result = send => result }
}
