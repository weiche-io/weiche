//! supervise the gateway watch and its worker-local compio data planes.
pub mod admission;
pub mod config;
pub mod http;
mod io;
pub mod net;
mod up;
mod watch;
mod worker;

use super::affinity::{self, Affinity};
use super::control::ProxySettings;
use super::ir::GatewaySnapshot;
use super::log;
use super::metrics::{self, ProxyMetrics};
use admission::Admission;
use anyhow::Context;
use compio::{driver::ProactorBuilder, runtime::Runtime};
use config::RuntimeConfig;
pub use io::PlainIo;
use net::ListenerGroup;
use std::{mem::DropGuard, num::NonZeroUsize, sync::Arc, thread};
use tokio::sync::{
    oneshot,
    watch::{Receiver, Sender, channel},
};
pub use watch::ready;

/// place proxy workers on the allowed CPU set captured before pinning worker zero.
pub struct Placement {
    /// full mask inherited by the process, also used by the Kubernetes watch.
    allowed: Affinity,
    /// logical CPUs available to the data plane in ascending order.
    worker_cpus: Vec<usize>,
    /// logical CPU shared by logging and metrics.
    background: usize,
}

impl Placement {
    /// capture the deployment's existing affinity and cpuset restrictions.
    pub fn detect(workers: NonZeroUsize) -> anyhow::Result<Self> {
        let allowed = Affinity::current().context("read proxy CPU affinity")?;
        let mut cpus: Vec<_> = allowed.cpus().collect();
        let background = cpus[cpus.len() - 1];
        // reserve a CPU only when every worker can still have its own CPU.
        if cpus.len() > workers.get() {
            cpus.pop();
        }
        Ok(Self { allowed, worker_cpus: cpus, background })
    }

    /// use the last allowed CPU for logs and metrics.
    pub fn background_cpu(&self) -> usize {
        self.background
    }

    /// assign each worker a CPU, cycling if the override exceeds the allowed mask.
    pub fn worker_cpu(&self, id: usize) -> usize {
        self.worker_cpus[id % self.worker_cpus.len()]
    }
}

/// build a thread-local compio io_uring runtime tuned for one worker thread.
pub fn runtime() -> std::io::Result<Runtime> {
    let mut proactor = ProactorBuilder::new();
    proactor
        .capacity(4096)
        .single_issuer(true)
        .defer_taskrun(true)
        .coop_taskrun(true);
    match Runtime::builder().with_proactor(proactor).build() {
        Ok(rt) => Ok(rt),
        Err(error) if error.kind() == std::io::ErrorKind::InvalidInput => {
            log!(
                warn,
                "tuned io_uring flags unsupported, falling back to defaults",
                error = error.to_string()
            );
            Runtime::new()
        }
        Err(error) => Err(error),
    }
}

/// wait for process shutdown or the shutdown sender to close.
pub async fn stopped(mut shutdown: Receiver<bool>) {
    if !*shutdown.borrow_and_update() {
        let _ = shutdown.changed().await;
    }
}

/// completion signal and result of one supervised OS thread.
struct ProxyThread {
    /// wakes the caller's runtime when the thread exits or unwinds.
    finished: oneshot::Receiver<()>,
    /// retains the result or panic until the supervisor joins.
    handle: thread::JoinHandle<anyhow::Result<()>>,
}

/// threads that share a shutdown signal with the worker on the caller's runtime.
struct Threads {
    /// stopping any member wakes the entire group.
    stop: Sender<bool>,
    /// join every started thread, including after a partial startup failure.
    handles: Vec<ProxyThread>,
}

impl Threads {
    /// signal the group on return or unwind and retain the result for the supervisor.
    fn spawn(
        &mut self,
        name: String,
        run: impl FnOnce() -> anyhow::Result<()> + Send + 'static,
    ) -> anyhow::Result<()> {
        let stop = self.stop.clone();
        let (done, finished) = oneshot::channel();
        let handle = thread::Builder::new()
            .name(name.clone())
            .spawn(move || {
                let _on_exit = DropGuard::new((stop, done), |(stop, done)| {
                    stop.send_replace(true);
                    let _ = done.send(());
                });
                run()
            })
            .with_context(|| format!("spawn {name}"))?;
        self.handles.push(ProxyThread { finished, handle });
        Ok(())
    }

    /// request shutdown, join all threads and report each failure with its origin.
    async fn join(mut self, local: anyhow::Result<()>) -> anyhow::Result<()> {
        self.stop.send_replace(true);
        let mut errors: Vec<_> = local.err().into_iter().collect();
        for ProxyThread { finished, handle } in self.handles.drain(..) {
            // keep driving worker zero's runtime while other workers drain.
            let _ = finished.await;
            let name = handle.thread().name().unwrap_or("proxy thread").to_owned();
            let result = handle
                .join()
                .unwrap_or_else(|_| Err(anyhow::anyhow!("thread panicked")));
            if let Err(error) = result.context(name) {
                errors.push(error);
            }
        }
        match errors.len() {
            0 => Ok(()),
            1 => Err(errors.pop().unwrap()),
            _ => anyhow::bail!(
                "{}",
                errors
                    .iter()
                    .map(|error| format!("{error:#}"))
                    .collect::<Vec<_>>()
                    .join("; ")
            ),
        }
    }
}

impl Drop for Threads {
    /// wake the watch and workers if the caller drops the supervisor future.
    fn drop(&mut self) {
        self.stop.send_replace(true);
    }
}

/// start the watch on Tokio, run worker zero locally and join the other compio workers.
pub async fn run(
    settings: ProxySettings,
    policy: RuntimeConfig,
    placement: Placement,
) -> anyhow::Result<()> {
    let traffic = Arc::new(super::traffic::Capture::new(placement.background_cpu()));
    let policy = Arc::new(policy);
    let (writer, reader) = config::channel(GatewaySnapshot::default());
    let (listeners, state) = ListenerGroup::new(policy.workers.get());
    let (stop, shutdown) = channel(false);
    let mut threads = Threads { stop, handles: Vec::new() };
    let admission = Arc::new(Admission::new(policy.downstream_connections_global.get()));
    let metrics = ProxyMetrics::new(policy.workers.get());
    let watch_metrics = metrics.clone();
    let metrics_registry = metrics.clone();
    let metrics_admission = admission.clone();
    let _metrics = metrics::start(
        policy.metrics_addr,
        Some(placement.background_cpu()),
        move || {
            metrics_registry.render(
                metrics_admission.live(),
                metrics_admission.limit(),
                metrics_admission.rejected(),
            )
        },
    )?;
    let watch_traffic = traffic.clone();
    let watch_stop = shutdown.clone();
    let watch_affinity = placement.allowed.clone();
    threads.spawn("weiche-proxy-watch".into(), move || {
        // threads inherit worker zero's CPU, so restore the watch's original mask.
        watch_affinity
            .apply()
            .context("restore Kubernetes watch CPU affinity")?;
        super::logging::prepare_thread();
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .context("create control-plane Tokio runtime")?
            .block_on(watch::run(
                settings,
                writer,
                state,
                watch_metrics,
                watch_stop,
                watch_traffic,
            ))
    })?;

    let listeners = Arc::new(listeners);
    for id in 1..policy.workers.get() {
        // construct the worker-local future on its owning runtime.
        let config = reader.clone();
        let policy = policy.clone();
        let admission = admission.clone();
        let listeners = listeners.clone();
        let worker_metrics = metrics.worker(id);
        let stop = shutdown.clone();
        let cpu = placement.worker_cpu(id);
        let started = threads.spawn(format!("weiche-worker-{id}"), move || {
            affinity::pin(cpu)?;
            super::logging::prepare_thread();
            let io = runtime().context("create worker compio runtime")?;
            log!(
                info,
                "starting compio worker",
                worker = id,
                cpu = cpu,
                driver = format!("{:?}", io.driver_type())
            );
            io.block_on(worker::run(
                id,
                config,
                policy,
                admission,
                listeners,
                worker_metrics,
                stop,
            ))
        });
        if started.is_err() {
            return threads.join(started).await;
        }
    }
    let result = worker::run(
        0,
        reader,
        policy,
        admission,
        listeners.clone(),
        metrics.worker(0),
        shutdown,
    )
    .await;
    threads.join(result.context("worker 0")).await
}
