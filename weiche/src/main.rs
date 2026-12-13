//! dispatch the controller, proxy, readiness probe and timing export commands.
use anyhow::{Context, bail};
use mimalloc::MiMalloc;
use weiche::{
    affinity,
    control::{self, ProxySettings},
    log, logging,
    proxy::{self, Placement, config::RuntimeConfig},
};

/// serve worker-local allocations through mimalloc's per-thread heaps.
#[global_allocator]
static ALLOCATOR: MiMalloc = MiMalloc;

/// configure logging and start the requested process role.
fn main() -> anyhow::Result<()> {
    // compio-quic also enables ring. select AWS-LC before kube or backend TLS starts.
    rustls::crypto::aws_lc_rs::default_provider()
        .install_default()
        .expect("install the TLS provider at startup");
    let args: Vec<_> = std::env::args().skip(1).collect();
    match args.as_slice() {
        [role] if role == "controller" => {
            let _logs = logging::init(None)?;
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
            let _logs = logging::init(Some(placement.background_cpu()))?;
            let io = proxy::runtime().context("create proxy runtime")?;
            log!(
                info,
                "starting data plane",
                workers = runtime.workers.get(),
                cpu = cpu,
                background_cpu = placement.background_cpu(),
                driver = format!("{:?}", io.driver_type())
            );
            io.block_on(proxy::run(settings, runtime, placement))
        }
        [role] if role == "ready" => proxy::ready(),
        [role] if role == "trace" => weiche::traffic::export(),
        _ => bail!("usage: weiche controller | proxy | ready | trace"),
    }
}
