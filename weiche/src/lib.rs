//! gateway configuration, control plane and worker-local data plane.

#[cfg(not(target_os = "linux"))]
compile_error!("weiche supports only Linux");

pub mod affinity;
pub mod control;
pub mod ir;
pub mod logging;
pub mod metrics;
pub mod proxy;
pub mod traffic;

/// wait for Kubernetes termination or a foreground interrupt.
pub async fn shutdown() -> anyhow::Result<()> {
    use tokio::signal::unix::{SignalKind, signal};
    let mut terminate = signal(SignalKind::terminate())?;
    let mut interrupt = signal(SignalKind::interrupt())?;
    tokio::select! {
        _ = terminate.recv() => {},
        _ = interrupt.recv() => {},
    }
    Ok(())
}
