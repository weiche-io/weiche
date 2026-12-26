//! dispatch the controller, proxy, readiness probe and timing export commands.

#[cfg(not(target_os = "linux"))]
compile_error!("weiche supports only Linux");

mod affinity;
mod control;
mod distribution;
mod logging;
mod metrics;
mod proxy;
mod traffic;

use self::{
    control::ProxySettings,
    proxy::{Placement, config::RuntimeConfig},
};
use anyhow::{Context, bail};
use mimalloc::MiMalloc;

/// serve worker-local allocations through mimalloc's per-thread heaps.
#[global_allocator]
static ALLOCATOR: MiMalloc = MiMalloc;

/// configure logging and start the requested process role.
fn main() -> anyhow::Result<()> {
    // select AWS-LC before kube or backend TLS starts.
    rustls::crypto::aws_lc_rs::default_provider()
        .install_default()
        .expect("install the TLS provider at startup");
    let args: Vec<_> = std::env::args().skip(1).collect();
    match args.as_slice() {
        [role] if role == "controller" => {
            let _logs = logging::init(None, 0)?;
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()?
                .block_on(control::run())
        }
        [role] if role == "proxy" => {
            let settings = ProxySettings::load()?;
            let runtime = RuntimeConfig::for_proxy(&settings)?;
            let placement = Placement::detect(runtime.workers)?;
            let cpu = placement.worker_cpu(0);
            affinity::pin(cpu)?;
            let _logs =
                logging::init(Some(placement.background_cpu()), runtime.workers.get())?;
            let mut io = proxy::runtime(&runtime, 0).context("create proxy runtime")?;
            tracing::info!(
                workers = runtime.workers.get(),
                cpu = cpu,
                background_cpu = placement.background_cpu(),
                runtime = "stellio",
                "starting data plane"
            );
            let proxy = io.block_on(proxy::run(settings, runtime, placement));
            drop(io);
            // join the recorder even if the supervisor or its issuer failed.
            let writer = traffic::join_writer();
            proxy??;
            writer.context("shut down traffic capture")
        }
        [role] if role == "ready" => proxy::ready(),
        [role] if role == "trace" => traffic::export(),
        [role] if role == "research" => traffic::research(),
        _ => bail!("usage: weiche controller | proxy | ready | trace | research"),
    }
}

/// wait for Kubernetes termination or a foreground interrupt.
async fn shutdown() -> anyhow::Result<()> {
    use tokio::signal::unix::{SignalKind, signal};
    let mut terminate = signal(SignalKind::terminate())?;
    let mut interrupt = signal(SignalKind::interrupt())?;
    tokio::select! {
        _ = terminate.recv() => {},
        _ = interrupt.recv() => {},
    }
    Ok(())
}
