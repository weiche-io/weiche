//! supervise the snapshot subscription and its Stellio workers.
pub mod admission;
pub mod config;
mod driver;
pub mod http;
use weiche_http::io;
pub mod net;
mod subscription;
pub mod tls;

mod watch;
mod worker;

use super::affinity::{self, Affinity};
use super::control::ProxySettings;
use super::metrics::{self, ProxyMetrics};
use admission::Admission;
use anyhow::Context;
use asyncband::shutdown::{self, Shutdown, ShutdownGuard, ShutdownWatch};
use config::RuntimeConfig;
use net::ListenerGroup;
use std::{mem::DropGuard, num::NonZeroUsize, sync::Arc, thread};
use stellio::{MAX_RELAYS, Runtime};
pub use watch::ready;

/// place proxy workers on the allowed CPU set captured before pinning worker zero.
pub struct Placement {
    /// full mask inherited by the process, also used by the snapshot subscription.
    allowed: Affinity,
    /// allowed CPUs in worker assignment order, spreading across cores first.
    worker_cpus: Vec<usize>,
    /// logical CPU shared by logging and metrics.
    background: usize,
}

impl Placement {
    /// capture the deployment's existing affinity and cpuset restrictions.
    pub fn detect(workers: NonZeroUsize) -> anyhow::Result<Self> {
        let allowed = Affinity::current().context("read proxy CPU affinity")?;
        let mut worker_cpus = allowed.worker_order();
        // reserving the highest CPU up front could take the only allowed
        // thread on a core. share a CPU only when all of them have workers.
        let background = worker_cpus
            .iter()
            .skip(workers.get())
            .max()
            .or_else(|| worker_cpus.iter().max())
            .copied()
            .expect("nonempty CPU affinity mask");
        worker_cpus.truncate(workers.get());
        Ok(Self { allowed, worker_cpus, background })
    }

    /// use the highest spare CPU for logs and metrics when one is available.
    pub fn background_cpu(&self) -> usize {
        self.background
    }

    /// assign each worker a CPU, cycling if the override exceeds the allowed mask.
    pub fn worker_cpu(&self, id: usize) -> usize {
        self.worker_cpus[id % self.worker_cpus.len()]
    }
}

/// create one runtime for the entire data plane on this CPU.
pub fn runtime(config: &RuntimeConfig, id: usize) -> std::io::Result<Runtime> {
    use stellio::Driver::{BpfSplice, Multishot, Splice};
    // keep the gateway's mix of receive and splice workers local to deployment.
    const CYCLE: [stellio::Driver; 4] = [Multishot, BpfSplice, Multishot, Splice];
    // an invalid worker would advertise another issuer's share of the global budget.
    if id >= config.workers.get() {
        return Err(std::io::ErrorKind::InvalidInput.into());
    }
    Runtime::builder()
        .capacity(slots(config, id))
        .prefer(CYCLE[id % CYCLE.len()])
        .build()
}

/// share a single slot budget across connection handoffs and resident rings.
fn slots(config: &RuntimeConfig, id: usize) -> usize {
    let global = config.downstream_connections_global.get();
    let workers = config.workers.get();
    // each worker may use pinned descriptors. split the process-wide
    // budget including any remainder before creating the resident rings.
    let slots = global / workers + usize::from(id < global % workers);
    slots.clamp(1, MAX_RELAYS)
}

/// dropping an unpolled Shutdown alone would strand peers on cancellation or unwind.
pub fn stop_on_exit(stop: Shutdown) -> impl Drop {
    DropGuard::new(stop, |stop| stop.request_shutdown())
}

/// threads that share a shutdown signal with the worker on the caller's runtime.
struct Threads {
    stop: Shutdown,
    /// retain results and panics, including after a partial startup failure.
    handles: Vec<thread::JoinHandle<anyhow::Result<()>>>,
}

impl Threads {
    /// signal the group on return or unwind and retain the result for the supervisor.
    fn spawn(
        &mut self,
        guard: &ShutdownGuard,
        name: String,
        run: impl FnOnce(ShutdownWatch) -> anyhow::Result<()> + Send + 'static,
    ) -> anyhow::Result<()> {
        let stop = self.stop.clone();
        let guard = guard.clone();
        let handle = thread::Builder::new()
            .name(name.clone())
            .spawn(move || {
                let _on_exit = stop_on_exit(stop);
                run(guard.watch())
            })
            .with_context(|| format!("spawn {name}"))?;
        self.handles.push(handle);
        Ok(())
    }

    /// request shutdown, join all threads and report each failure with its origin.
    async fn join(
        mut self,
        guard: ShutdownGuard,
        local: anyhow::Result<()>,
    ) -> anyhow::Result<()> {
        // keep driving worker zero while the other threads drain their runtimes.
        drop(guard);
        (&mut self.stop).await;
        let mut errors: Vec<_> = local.err().into_iter().collect();
        for handle in self.handles.drain(..) {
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
    /// a failed issuer can drop the supervisor before or during its async join.
    fn drop(&mut self) {
        self.stop.request_shutdown();
        for handle in self.handles.drain(..) {
            let _ = handle.join();
        }
    }
}

/// start the watch on Tokio, run worker zero locally and join the other Stellio workers.
pub async fn run(
    settings: ProxySettings,
    policy: RuntimeConfig,
    placement: Placement,
) -> anyhow::Result<()> {
    let policy = Arc::new(policy);
    let metrics = ProxyMetrics::new(policy.workers.get(), policy.metrics_addr.is_some());
    let (writer, reader) = config::channel(metrics.clone());
    let (listeners, state) = ListenerGroup::new(policy.workers.get());
    let admission = Arc::new(Admission::new(policy.downstream_connections_global.get()));
    let traffic = Arc::new(super::traffic::Capture::new(
        placement.background_cpu(),
        admission.clone(),
        listeners.steering.clone(),
    ));
    let watch_metrics = metrics.clone();
    let metrics_registry = metrics.clone();
    let metrics_directory = listeners.steering.clone();
    let metrics_admission = admission.clone();
    let _metrics = metrics::start(
        policy.metrics_addr,
        Some(placement.background_cpu()),
        move || {
            metrics_registry.render(
                metrics_admission.live(),
                metrics_admission.limit(),
                metrics_admission.rejected(),
                &metrics_directory,
            )
        },
    )?;
    let watch_traffic = traffic.clone();
    let (stop, guard) = shutdown::new();
    let mut threads = Threads { stop, handles: Vec::new() };
    let watch_affinity = placement.allowed.clone();
    threads.spawn(&guard, "weiche-proxy-watch".into(), move |stop| {
        // threads inherit worker zero's CPU, so restore the watch's original mask.
        watch_affinity
            .apply()
            .context("restore snapshot subscription CPU affinity")?;
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .context("create control-plane Tokio runtime")?
            .block_on(watch::run(
                settings,
                writer,
                state,
                watch_metrics,
                stop,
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
        let worker_metrics = metrics.clone();
        let cpu = placement.worker_cpu(id);
        let started = threads.spawn(&guard, format!("weiche-worker-{id}"), move |stop| {
            affinity::pin(cpu)?;
            let mut io = runtime(&policy, id).context("create Stellio worker")?;
            io.block_on(worker::run(
                id,
                config,
                policy,
                admission,
                listeners,
                worker_metrics,
                stop,
            ))?
        });
        if started.is_err() {
            return threads.join(guard, started).await;
        }
    }
    let result = worker::run(
        0,
        reader,
        policy,
        admission,
        listeners.clone(),
        metrics,
        guard.watch(),
    )
    .await;
    threads.join(guard, result.context("worker 0")).await
}

/// match an exact, wildcard or unrestricted hostname.
pub fn hostname_matches(pattern: &str, host: &str) -> bool {
    pattern.is_empty()
        || pattern == host
        || pattern.strip_prefix("*.").is_some_and(|suffix| {
            host.strip_suffix(suffix)
                .is_some_and(|prefix| prefix.len() > 1 && prefix.ends_with('.'))
        })
}
