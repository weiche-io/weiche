//! hold the Kubernetes writer lease while compiling and reconciling gateway workloads.
use super::super::{
    distribution::PORT,
    log,
    metrics::{self, ControlMetrics},
};
use super::{
    GatewayStores, GatewayWatch, Inputs,
    authority::Authority,
    config::Settings,
    hub::Hub,
    provision::{self, Applied},
    service::{Plan, Programming},
    status::{update_gateway, update_status},
};
use anyhow::Context;
use k8s_openapi::api::rbac::v1::RoleBinding;
use kube::{Api, Client, ResourceExt};
use kube_lease_manager::LeaseManagerBuilder;
use std::{
    collections::{BTreeSet, HashMap},
    net::{IpAddr, SocketAddr},
    sync::Arc,
    time::Duration,
};
use tokio::{
    net::TcpListener,
    sync::watch,
    time::{Instant, sleep_until},
};

/// start resource watches and reconcile while holding the writer lease.
pub async fn run() -> anyhow::Result<()> {
    let settings = Settings::load()?;
    let authority = Authority::load().context("load controller credentials")?;
    let metrics = Arc::new(ControlMetrics::default());
    let registry = metrics.clone();
    let _metrics =
        metrics::start(metrics::listen_addr()?, None, move || registry.render())?;
    let options = &settings.installation;
    let mut lease_config = kube::Config::infer().await?;
    let client = Client::try_from(lease_config.clone())?;
    let namespace = client.default_namespace().to_owned();
    // bound lease requests independently of long-lived watches.
    lease_config.connect_timeout = Some(Duration::from_secs(2));
    lease_config.read_timeout = Some(Duration::from_secs(2));
    lease_config.write_timeout = Some(Duration::from_secs(2));
    let lease =
        LeaseManagerBuilder::new(Client::try_from(lease_config)?, &options.lease_name)
            .with_namespace(namespace)
            .with_identity(
                std::env::var("POD_UID").context("missing controller pod UID")?,
            )
            .with_duration(15)
            .with_grace(8)
            .build()
            .await?;
    let resources = GatewayWatch::new(client.clone());
    let stores = resources.stores();
    let (tx, rx) = watch::channel(());
    let election = async {
        let mut leader = false;
        loop {
            tokio::select! {
                biased;
                next = lease.changed() => {
                    leader = next.context("controller lease lost or unavailable")?;
                    metrics.set_leader(leader);
                    log!(info, "controller lease changed", leader = leader);
                }
                result = lead(&client, &stores, &settings, &metrics, rx.clone(), &authority), if leader => return result,
            }
        }
    };
    let result = tokio::select! {
        result = election => result,
        _ = resources.run(tx) => anyhow::bail!("gateway watches stopped"),
        _ = super::super::shutdown() => Ok(()),
    };
    let _ = tokio::time::timeout(Duration::from_secs(2), lease.release()).await;
    result
}

/// wait for all initial lists and publish changes while elected.
async fn lead(
    client: &Client,
    stores: &GatewayStores,
    settings: &Settings,
    metrics: &ControlMetrics,
    changes: watch::Receiver<()>,
    authority: &Authority,
) -> anyhow::Result<()> {
    stores.wait_until_ready().await?;
    let ip: IpAddr = std::env::var("POD_IP")
        .context("missing controller pod IP")?
        .parse()?;
    let listener = TcpListener::bind(("::", PORT)).await?;
    let hub = Hub::new(SocketAddr::new(ip, PORT), authority);
    tokio::select! {
        result = hub.serve(&listener) => result,
        result = reconcile(client, stores, settings, metrics, changes, &hub) => result,
    }
}

/// keep the namespace grant independent of tenant-controlled gateway objects.
async fn authorized(
    client: &Client,
    namespace: &str,
    name: &str,
) -> anyhow::Result<bool> {
    let bindings = Api::<RoleBinding>::namespaced(client.clone(), namespace);
    match bindings.get_opt(name).await {
        Ok(binding) => Ok(binding.is_some_and(|b| {
            b.role_ref.kind == "ClusterRole" && b.role_ref.name == name
        })),
        Err(kube::Error::Api(e)) if e.code == 403 => Ok(false),
        Err(error) => Err(error.into()),
    }
}

/// reconcile on resource changes and live version confirmations.
async fn reconcile(
    client: &Client,
    stores: &GatewayStores,
    settings: &Settings,
    metrics: &ControlMetrics,
    mut changes: watch::Receiver<()>,
    hub: &Hub<'_>,
) -> anyhow::Result<()> {
    let mut applied = Applied::default();
    let mut previous = None;
    let mut allowed = BTreeSet::new();
    let mut refresh = Instant::now();
    loop {
        changes.mark_unchanged();
        applied.expire();
        if Instant::now() >= refresh {
            // a removed Helm grant revokes established streams as well as new pods.
            for ns in &settings.namespaces {
                match authorized(client, ns, &settings.installation.provisioner_binding)
                    .await
                {
                    Ok(true) => {
                        allowed.insert(ns.as_str());
                    }
                    Ok(false) => {
                        allowed.remove(ns.as_str());
                    }
                    Err(error) => log!(
                        warn,
                        "could not refresh namespace authorization",
                        namespace = ns.as_str(),
                        error = error.to_string()
                    ),
                }
            }
            refresh = Instant::now() + Duration::from_secs(15);
        }
        let resources = stores.snapshot();
        let inputs = Inputs::new(&resources);
        let mut plans = Vec::new();
        let mut reports = HashMap::new();
        let mut retry = false;
        for gateway in &resources.gateways {
            if !inputs.manages(gateway) {
                continue;
            }
            let permitted = gateway
                .metadata
                .namespace
                .as_deref()
                .is_some_and(|ns| allowed.contains(ns));
            let mut plan = Plan::new(gateway.clone(), permitted);
            if !plan.eligible() {
                plans.push(plan);
                continue;
            }
            let snapshot = plan.compile(&inputs, settings.bind_address, &mut reports);
            if let Err(error) = provision::reconcile(
                client,
                stores,
                settings,
                &mut applied,
                &mut plan,
                snapshot,
                hub,
            )
            .await
            {
                log!(
                    warn,
                    "could not reconcile gateway workload",
                    gateway = plan.gateway.name_any(),
                    error = error.to_string()
                );
                plan.programming = Programming::NoResources;
                retry = true;
            }
            plans.push(plan);
            // give lease renewal and watch delivery time during a large cached resync.
            tokio::task::yield_now().await;
        }
        drop(inputs);
        let active = plans
            .iter()
            .filter(|p| p.eligible())
            .filter_map(|p| p.gateway.uid())
            .collect();
        if previous.as_ref() != Some(&active) {
            hub.retain(&active)?;
            previous = Some(active);
        }
        if let Err(error) = update_status(client, &resources, &mut plans, reports).await {
            log!(warn, "could not update gateway status", error = error.to_string());
            retry = true;
        }
        if let Err(error) =
            provision::retired(client, &resources, settings, &plans, &mut applied).await
        {
            log!(warn, "could not retire gateway resources", error = error.to_string());
            retry = true;
        }
        drop(resources);
        let accepted = plans.iter().filter(|p| p.accepted()).count();
        let total = plans.len();
        let mut programmed = plans.iter().filter(|p| p.programmed()).count();
        metrics.reconciled(!retry, total, accepted, programmed);
        let mut serving: HashMap<_, _> = plans
            .into_iter()
            .filter(|p| matches!(p.programming, Programming::Published { .. }))
            .filter_map(|p| Some((p.gateway.uid()?, p)))
            .collect();
        let mut deadline = refresh;
        if retry {
            deadline = deadline.min(Instant::now() + Duration::from_secs(1));
        }
        'observe: loop {
            let pending = tokio::select! {
                biased;
                change = changes.changed() => {
                    change.context("gateway watches stopped")?;
                    break;
                }
                _ = sleep_until(deadline) => break,
                pending = hub.changed() => pending,
            };
            let mut ok = true;
            for uid in pending {
                // a full pass resamples all workers, including the rest of this batch.
                if changes.has_changed()? || Instant::now() >= deadline {
                    break 'observe;
                }
                let Some(plan) = serving.get_mut(&uid) else { continue };
                let was_ready = plan.programmed();
                let addresses = std::mem::take(&mut plan.addresses);
                if let Err(error) = provision::observe(
                    stores,
                    settings.installation.service.addresses.typ,
                    plan,
                ) {
                    log!(
                        warn,
                        "could not observe gateway",
                        gateway = uid.as_str(),
                        error = error.to_string()
                    );
                    ok = false;
                }
                if plan.programmed() == was_ready && plan.addresses == addresses {
                    continue;
                }
                programmed =
                    programmed - usize::from(was_ready) + usize::from(plan.programmed());
                if let Err(error) = update_gateway(client, plan).await {
                    log!(
                        warn,
                        "could not update gateway status",
                        gateway = uid.as_str(),
                        error = error.to_string()
                    );
                    ok = false;
                }
            }
            metrics.reconciled(ok, total, accepted, programmed);
            if !ok {
                deadline = deadline.min(Instant::now() + Duration::from_secs(1));
            }
        }
    }
}
