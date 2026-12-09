//! compile this gateway's configuration and acknowledge it after all local workers bind.
use super::super::log;
use super::{
    super::{
        control::{GatewayWatch, Plan, ServiceSettings, requested_addresses},
        ir::{GatewaySnapshot, Transport},
        metrics::ProxyMetrics,
    },
    config,
    net::{WorkerGroupState, WorkerStatus},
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
use std::{
    collections::BTreeSet, env, fs, io, net::SocketAddr, sync::Arc, time::Duration,
};
use tokio::sync::watch;

/// readiness marker containing the last applied local revision.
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

/// snapshot identity and exact set of sockets that every worker must bind.
struct Desired {
    /// gateway-owned listener digest acknowledged back to the controller.
    listeners: String,
    /// local publication sequence reported by workers.
    revision: usize,
    /// expected transport and address pairs.
    sockets: BTreeSet<(Transport, SocketAddr)>,
}

impl Desired {
    /// publish the locally compiled configuration to the workers.
    fn apply(
        snapshot: GatewaySnapshot,
        tx: &mut config::Writer,
        http3: bool,
    ) -> anyhow::Result<Self> {
        let listeners = snapshot.listener_version()?;
        let mut sockets: BTreeSet<_> = snapshot.streams.keys().copied().collect();
        sockets.extend(snapshot.tls.keys().map(|&addr| (Transport::Tcp, addr)));
        for (&addr, routes) in &snapshot.sockets {
            sockets.insert((Transport::Tcp, addr));
            if http3 && !routes.listener.tls.is_empty() {
                sockets.insert((Transport::Udp, addr));
            }
        }
        Ok(Self { listeners, revision: tx.publish(snapshot), sockets })
    }

    /// check every expected socket against its worker acknowledgements.
    fn applied(&self, workers: &[WorkerStatus]) -> bool {
        !workers.is_empty()
            && workers.iter().all(|worker| {
                worker.revision == self.revision && self.sockets == worker.bound
            })
    }
}

/// default RoleBinding and ClusterRole name granting namespace authorization.
const DEFAULT_PROVISIONER_BINDING: &str = "weiche-gateway-provisioner";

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

/// watch this gateway's inputs and compile them independently on each proxy pod.
pub async fn run(
    name: String,
    http3: bool,
    mut tx: config::Writer,
    mut workers: watch::Receiver<WorkerGroupState>,
    metrics: Arc<ProxyMetrics>,
    stop: watch::Receiver<bool>,
) -> anyhow::Result<()> {
    pending()?;
    let client = Client::try_default().await?;
    let ns = client.default_namespace();
    let pod = env::var("POD_UID").context("missing pod UID")?;
    let uid = env::var("WEICHE_GATEWAY_UID").context("missing gateway UID")?;
    let class_name =
        env::var("WEICHE_GATEWAY_CLASS").context("missing gateway class name")?;
    let controller_name = env::var("WEICHE_GATEWAY_CONTROLLER")
        .context("missing gateway controller name")?;
    let bind = env::var("WEICHE_BIND_ADDRESS")?
        .parse()
        .context("invalid gateway bind address")?;
    let service: ServiceSettings =
        serde_json::from_str(&env::var("WEICHE_GATEWAY_SERVICE")?)
            .context("invalid gateway service settings")?;
    let binding_name = env::var("WEICHE_PROVISIONER_BINDING")
        .ok()
        .filter(|v| !v.is_empty())
        .unwrap_or_else(|| DEFAULT_PROVISIONER_BINDING.to_owned());
    let bindings = Api::<RoleBinding>::namespaced(client.clone(), ns);
    // a pod may start after the platform has withdrawn permission to serve this namespace.
    ensure!(
        authorized(&bindings, &binding_name).await?,
        "gateway namespace authorization withdrawn"
    );
    let reports = Api::<ConfigMap>::namespaced(client.clone(), ns);
    let resources = GatewayWatch::new(client.clone(), Some((ns, &name)));
    let stores = resources.stores();
    let (changed, mut changes) = watch::channel(());
    tokio::spawn(resources.run(changed));
    let gateway_ref = ObjectRef::new(&name).within(ns);
    let mut desired: Option<Desired> = None;
    let mut serving = None;
    let mut local = None;
    let mut reported = None;
    let mut refresh_due = false;
    let mut refresh = tokio::time::interval(Duration::from_secs(15));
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
            if let Some(gateway) = stores.gateways.get(&gateway_ref)
                // the pod belongs to one Gateway instance, even across same-name recreation.
                && gateway.uid().as_deref() == Some(&uid)
                && stores.manages(&gateway, &class_name, &controller_name)
                && requested_addresses(&gateway, &service).is_ok()
            {
                let mut plan = Plan::new(gateway, true);
                if plan.eligible() {
                    snapshot = plan.compile(&stores, bind);
                }
            }
            if snapshot.is_empty() {
                desired = None;
                tx.publish(snapshot);
            } else {
                match Desired::apply(snapshot, &mut tx, http3) {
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
        {
            let group = workers.borrow();
            match &desired {
                Some(next) if next.applied(&group) => {
                    serving = Some((next.revision, next.listeners.clone()));
                }
                // keep the last acknowledgement while workers converge on a nonempty snapshot.
                Some(next)
                    if !next.sockets.is_empty()
                        && !group.is_empty()
                        && group.iter().all(|w| !w.bound.is_empty()) => {}
                _ => serving = None,
            }
        }
        let next_local = serving.as_ref().map(|(revision, _)| *revision);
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
        let next_ack = serving.as_ref().map(|(_, listeners)| listeners.clone());
        if reported != next_ack || (refresh_due && next_ack.is_some()) {
            refresh_due = false;
            let patch = json!({"data":{(&pod):next_ack}});
            match reports
                .patch(&name, &PatchParams::default(), &Patch::Merge(patch))
                .await
            {
                Ok(_) => reported = next_ack,
                Err(e) => {
                    log!(warn, "could not acknowledge snapshot", error = e.to_string())
                }
            }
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
            _ = refresh.tick() => {
                match authorized(&bindings, &binding_name).await {
                    Ok(false) => { log!(info, "gateway namespace authorization withdrawn"); break; }
                    Ok(true) => refresh_due = true,
                    Err(error) => log!(warn, "could not refresh namespace authorization", error = error.to_string()),
                }
            }
        }
    }
    pending()?;
    Ok(())
}
