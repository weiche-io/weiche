//! compile this gateway's configuration and acknowledge it after all local workers bind.
use super::super::log;
use super::{
    super::{
        control::{GatewayWatch, Plan, ProxySettings, requested_addresses},
        ir::{GatewaySnapshot, Revision},
        metrics::ProxyMetrics,
        traffic::{Capture, Config},
    },
    config,
    net::WorkerGroupState,
    stopped,
};
use anyhow::{Context, ensure};
use k8s_openapi::api::{core::v1::ConfigMap, rbac::v1::RoleBinding};
use kube::{
    Api, Client, ResourceExt,
    api::{Patch, PatchParams},
    runtime::reflector::ObjectRef,
};
use serde_json::json;
use std::{fs, io, mem::DropGuard, sync::Arc, time::Duration};
use tokio::{
    sync::watch,
    time::{Instant, sleep_until},
};

/// readiness marker containing the last applied local revision.
const READY: &str = "/run/weiche/ready";

/// annotation accepting optional PROXY protocol v1 and v2 headers on a Gateway.
/// enabled TCP listeners must be reachable only by trusted peers.
const PROXY_PROTOCOL: &str = "weiche.io/proxy-protocol";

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

/// pair the local publication with the listener version known to the controller.
#[derive(Clone)]
struct Version {
    listeners: String,
    revision: Revision,
}

impl Version {
    fn publish(
        snapshot: GatewaySnapshot,
        tx: &mut config::Writer,
    ) -> anyhow::Result<Self> {
        let listeners = snapshot.listener_version()?;
        Ok(Self { listeners, revision: tx.publish(snapshot) })
    }
}

/// last fully installed configuration and the deadline for a route-only reload.
#[derive(Default)]
struct Readiness {
    serving: Option<Version>,
    deadline: Option<Instant>,
}

impl Readiness {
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

/// a withdrawn Helm namespace binding also withdraws permission to serve cached routes.
async fn authorized(
    bindings: &Api<RoleBinding>,
    binding_name: &str,
) -> anyhow::Result<bool> {
    match bindings.get_opt(binding_name).await {
        Ok(binding) => Ok(binding.is_some_and(|b| {
            b.role_ref.kind == "ClusterRole" && b.role_ref.name == binding_name
        })),
        Err(kube::Error::Api(e)) if e.code == 403 => Ok(false),
        Err(e) => Err(e.into()),
    }
}

/// keep API latency out of the worker readiness loop. coalesce revisions while
/// a patch is in flight and refresh the latest acknowledgement after a failure.
async fn report(
    bindings: &Api<RoleBinding>,
    binding_name: &str,
    reports: &Api<ConfigMap>,
    name: &str,
    pod: &str,
    mut updates: watch::Receiver<Option<String>>,
) {
    let mut refresh = tokio::time::interval(Duration::from_secs(15));
    // a restarted container shares the pod uid and may inherit a stale entry.
    let mut cleared = false;
    loop {
        tokio::select! {
            change = updates.changed() => if change.is_err() { return },
            _ = refresh.tick() => {
                match authorized(bindings, binding_name).await {
                    Ok(false) => {
                        log!(info, "gateway namespace authorization withdrawn");
                        return;
                    }
                    Ok(true) => {}
                    Err(error) => {
                        log!(warn, "could not refresh namespace authorization", error = error.to_string());
                        continue;
                    }
                }
            }
        }
        let next = updates.borrow_and_update().clone();
        // a ready pod must periodically restore an entry removed by compaction.
        if next.is_none() && cleared {
            continue;
        }
        let patch = json!({"data":{(pod):next}});
        let result = reports
            .patch(name, &PatchParams::default(), &Patch::Merge(patch))
            .await;
        // a failed request may still have reached the API server.
        cleared = next.is_none() && result.is_ok();
        if let Err(error) = result {
            log!(warn, "could not acknowledge snapshot", error = error.to_string());
        }
    }
}

/// watch this gateway's inputs and compile them independently on each proxy pod.
pub async fn run(
    settings: ProxySettings,
    mut tx: config::Writer,
    mut workers: watch::Receiver<WorkerGroupState>,
    metrics: Arc<ProxyMetrics>,
    stop: watch::Receiver<bool>,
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
    let client = Client::try_default().await?;
    let ns = client.default_namespace();
    let pod_uid =
        fs::read_to_string("/etc/weiche/pod-uid").context("read proxy pod UID")?;
    let name = settings.gateway_name.as_str();
    let binding_name = settings.provisioner_binding.as_str();
    let bindings = Api::<RoleBinding>::namespaced(client.clone(), ns);
    // a pod may start after the platform has withdrawn permission to serve this namespace.
    ensure!(
        authorized(&bindings, binding_name).await?,
        "gateway namespace authorization withdrawn"
    );
    let reports = Api::<ConfigMap>::namespaced(client.clone(), ns);
    let resources = GatewayWatch::new(client.clone(), Some((ns, name)));
    let stores = resources.stores();
    let (changed, mut changes) = watch::channel(());
    tokio::spawn(resources.run(changed));
    let gateway_ref = ObjectRef::new(name).within(ns);
    let mut desired: Option<Version> = None;
    let mut readiness = Readiness::default();
    let mut local = None;
    let (ack, updates) = watch::channel(None);
    let reporting =
        report(&bindings, binding_name, &reports, name, pod_uid.trim(), updates);
    tokio::pin!(reporting);
    let shutdown = super::super::shutdown();
    let stop = stopped(stop);
    tokio::pin!(stop, shutdown);
    tokio::select! {
        _ = &mut shutdown => return Ok(()),
        _ = &mut stop => return Ok(()),
        ready = stores.wait_until_ready() => ready?,
    }
    let mut reload = true;
    loop {
        if reload {
            changes.mark_unchanged();
            let mut snapshot = GatewaySnapshot::default();
            let mut capture = None;
            if let Some(gateway) = stores.gateways.get(&gateway_ref)
                // the pod belongs to one Gateway instance, even across same-name recreation.
                && gateway.uid().as_deref() == Some(&settings.gateway_uid)
                && stores.manages(&gateway)
                && requested_addresses(&gateway, &settings.service).is_ok()
            {
                let mut plan = Plan::new(gateway, true);
                if plan.eligible() {
                    snapshot = plan.compile(&stores, settings.bind_address);
                    capture = Config::parse(plan.gateway.annotations()).unwrap_or_else(
                        |error| {
                            log!(
                                warn,
                                "ignoring invalid traffic trace settings",
                                error = error.to_string()
                            );
                            None
                        },
                    );
                    // only an explicit opt-in lets peers supply their own connection identity.
                    snapshot.proxy_protocol = plan
                        .gateway
                        .annotations()
                        .get(PROXY_PROTOCOL)
                        .is_some_and(|value| value == "true");
                }
            }
            // metadata-only changes can leave the compiled listener revision unchanged.
            // revoke capture if the Gateway is gone or no longer belongs to this pod.
            if let Err(error) = traffic.apply(capture) {
                log!(warn, "could not start traffic capture", error = error.to_string());
            }
            if snapshot.is_empty() {
                desired = None;
                tx.publish(snapshot);
            } else {
                match Version::publish(snapshot, &mut tx) {
                    Ok(next) => {
                        if desired
                            .as_ref()
                            .is_none_or(|old| old.revision != next.revision)
                        {
                            metrics.snapshot_reloaded(Some(next.revision));
                        }
                        desired = Some(next);
                    }
                    Err(error) => {
                        // the old revision cannot acknowledge an unpublished configuration.
                        desired = None;
                        metrics.snapshot_reloaded(None);
                        log!(
                            error,
                            "could not publish gateway configuration",
                            error = error.to_string()
                        );
                    }
                }
            }
        }
        readiness.update(desired.as_ref(), &workers.borrow_and_update());
        let next_local = readiness.serving.as_ref().map(|v| v.revision);
        if local != next_local {
            if let Some(revision) = next_local {
                fs::write("/run/weiche/ready.tmp", revision.to_string())?;
                fs::rename("/run/weiche/ready.tmp", READY)?;
            } else {
                pending()?;
            }
            metrics.set_ready(next_local.is_some());
            local = next_local;
        }
        let next_ack = readiness.serving.as_ref().map(|v| &v.listeners);
        if ack.borrow().as_ref() != next_ack {
            ack.send_replace(next_ack.cloned());
        }
        reload = false;
        tokio::select! {
            _ = &mut shutdown => break,
            _ = &mut stop => break,
            change = workers.changed() => { change.context("worker reports stopped")?; }
            change = changes.changed() => {
                change.context("gateway watches stopped")?;
                reload = true;
            }
            _ = &mut reporting => break,
            _ = readiness.expired() => {},
        }
    }
    Ok(())
}
