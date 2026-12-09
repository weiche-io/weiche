//! consume this gateway's snapshot and acknowledge it after all local workers bind.
use super::super::log;
use super::{
    super::{
        ir::{
            GatewaySnapshot, Transport,
            wire::{self, CHUNK_KEY, MANIFEST_KEY, SNAPSHOT_KEY, SnapshotManifest},
        },
        metrics::ProxyMetrics,
    },
    config,
    net::{WorkerGroupState, WorkerStatus},
    stopped,
};
use anyhow::{Context, ensure};
use futures::StreamExt;
use k8s_openapi::api::{
    core::v1::{ConfigMap, Secret},
    rbac::v1::RoleBinding,
};
use kube::{
    Api, Client, ResourceExt,
    api::{Patch, PatchParams},
    runtime::{
        WatchStreamExt,
        reflector::{self, ObjectRef},
        watcher,
        watcher::Event,
    },
};
use serde_json::json;
use std::{
    collections::{BTreeSet, HashMap},
    fs, io,
    net::SocketAddr,
    sync::Arc,
    time::Duration,
};
use tokio::sync::watch;

/// readiness marker containing the last applied snapshot digest.
const READY: &str = "/run/weiche/ready";

/// kubelet exec probe, including the applied configuration digest for diagnostics.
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
    /// full snapshot digest written to the local readiness marker for diagnostics.
    version: String,
    /// gateway-owned listener digest acknowledged back to the controller.
    listeners: String,
    /// local publication sequence reported by workers.
    revision: usize,
    /// expected transport and address pairs.
    sockets: BTreeSet<(Transport, SocketAddr)>,
}

/// load an inline or chunked snapshot and return its payload and digest.
async fn load_payload(
    secret: &Secret,
    secrets: &Api<Secret>,
    cache: &mut HashMap<String, Vec<u8>>,
) -> anyhow::Result<(Vec<u8>, String)> {
    let data = secret.data.as_ref().context("missing snapshot data")?;
    if let Some(bytes) = data.get(SNAPSHOT_KEY) {
        cache.clear();
        return Ok((bytes.0.clone(), wire::version(&bytes.0)));
    }
    let manifest_bytes = &data.get(MANIFEST_KEY).context("missing snapshot payload")?.0;
    let manifest = SnapshotManifest::decode(manifest_bytes)?;
    let mut payload = Vec::new();
    for chunk_name in &manifest.chunks {
        if !cache.contains_key(chunk_name) {
            let chunk_secret = secrets
                .get(chunk_name)
                .await
                .with_context(|| format!("fetch snapshot chunk {chunk_name}"))?;
            let chunk_bytes = chunk_secret
                .data
                .and_then(|mut d| d.remove(CHUNK_KEY))
                .with_context(|| format!("missing chunk payload in {chunk_name}"))?
                .0;
            cache.insert(chunk_name.clone(), chunk_bytes);
        }
        payload.extend_from_slice(&cache[chunk_name]);
    }
    let version = wire::version(&payload);
    // verify the reassembled bytes match the manifest digest before decoding.
    ensure!(version == manifest.version, "reassembled snapshot digest mismatch");
    let active: BTreeSet<&str> = manifest.chunks.iter().map(String::as_str).collect();
    cache.retain(|k, _| active.contains(k.as_str()));
    Ok((payload, version))
}

impl Desired {
    /// decode the snapshot and publish its listener configuration to the workers.
    fn apply(
        bytes: &[u8],
        version: String,
        tx: &mut config::Writer,
        http3: bool,
    ) -> anyhow::Result<Self> {
        let snapshot = GatewaySnapshot::decode(bytes)?;
        let listeners = snapshot.listener_version()?;
        let mut sockets: BTreeSet<_> = snapshot.streams.keys().copied().collect();
        sockets.extend(snapshot.tls.keys().map(|&addr| (Transport::Tcp, addr)));
        for (&addr, routes) in &snapshot.sockets {
            sockets.insert((Transport::Tcp, addr));
            if http3 && !routes.listener.tls.is_empty() {
                sockets.insert((Transport::Udp, addr));
            }
        }
        Ok(Self {
            version,
            listeners,
            revision: tx.publish(snapshot),
            sockets,
        })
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

/// watch only the named Secret; transient API errors leave the last valid snapshot serving.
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
    let pod = std::env::var("POD_UID").context("missing pod UID")?;
    let binding_name = std::env::var("WEICHE_PROVISIONER_BINDING")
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
    let secrets = Api::<Secret>::namespaced(client.clone(), ns);
    let (store, writer) = reflector::store();
    let filter = watcher::Config::default().fields(&format!("metadata.name={name}"));
    let stream =
        reflector::reflector(writer, watcher(secrets.clone(), filter)).default_backoff();
    tokio::pin!(stream);
    let secret_ref = ObjectRef::new(&name).within(ns);
    let mut chunk_cache: HashMap<String, Vec<u8>> = HashMap::new();
    let mut pending_reload = false;
    let mut desired: Option<Desired> = None;
    let mut serving = None;
    let mut local = None;
    let mut reported = None;
    let mut refresh_due = false;
    let mut refresh = tokio::time::interval(Duration::from_secs(15));
    let shutdown = super::super::shutdown();
    let stop = stopped(stop);
    tokio::pin!(stop, shutdown);
    loop {
        {
            let group = workers.borrow();
            match &desired {
                Some(next) if next.applied(&group) => {
                    serving = Some((next.version.clone(), next.listeners.clone()));
                }
                // keep the last acknowledgement while workers converge on a nonempty snapshot.
                Some(next)
                    if !next.sockets.is_empty()
                        && !group.is_empty()
                        && group.iter().all(|w| !w.bound.is_empty()) => {}
                _ => serving = None,
            }
        }
        let next_local = serving.as_ref().map(|(version, _)| version.clone());
        if local != next_local {
            if let Some(version) = &next_local {
                fs::write("/run/weiche/ready.tmp", version)?;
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
        let mut reload = false;
        tokio::select! {
            _ = &mut shutdown => break,
            _ = &mut stop => break,
            change = workers.changed() => { change.context("worker reports stopped")?; }
            _ = tokio::time::sleep(Duration::from_secs(1)), if pending_reload => {
                reload = true;
            }
            _ = refresh.tick() => {
                match authorized(&bindings, &binding_name).await {
                    Ok(false) => { log!(info, "gateway namespace authorization withdrawn"); break; }
                    Ok(true) => refresh_due = true,
                    Err(error) => log!(warn, "could not refresh namespace authorization", error = error.to_string()),
                }
            }
            event = stream.next() => match event.context("snapshot watch stopped")? {
                Ok(Event::Apply(_) | Event::Delete(_) | Event::InitDone) => {
                    reload = true;
                }
                Ok(Event::Init | Event::InitApply(_)) => {}
                Err(e) => log!(warn, "snapshot watch interrupted", error = e.to_string()),
            }
        }
        if reload {
            match store.get(&secret_ref) {
                None => {
                    chunk_cache.clear();
                    pending_reload = false;
                    desired = None;
                    tx.publish(GatewaySnapshot::default());
                }
                Some(secret) => {
                    match load_payload(&secret, &secrets, &mut chunk_cache).await {
                        Ok((bytes, version)) => {
                            pending_reload = false;
                            if desired
                                .as_ref()
                                .is_none_or(|current| current.version != version)
                            {
                                match Desired::apply(&bytes, version, &mut tx, http3) {
                                    Ok(next) => {
                                        metrics.snapshot_reloaded(Some(next.revision));
                                        desired = Some(next);
                                    }
                                    Err(e) => {
                                        metrics.snapshot_reloaded(None);
                                        log!(
                                            error,
                                            "invalid proxy snapshot",
                                            error = e.to_string(),
                                            secret = secret.name_any()
                                        );
                                    }
                                }
                            }
                        }
                        Err(e) => {
                            // keep the last valid snapshot serving across transient chunk fetch races.
                            pending_reload = true;
                            metrics.snapshot_reloaded(None);
                            log!(
                                warn,
                                "could not load proxy snapshot",
                                error = e.to_string(),
                                secret = secret.name_any()
                            );
                        }
                    }
                }
            }
        }
    }
    pending()?;
    Ok(())
}
