//! hold the Kubernetes writer lease while compiling and reconciling gateway workloads.
use super::super::{
    log,
    metrics::{self, ControlMetrics},
};
use super::{
    GatewayStores, GatewayWatch,
    config::Settings,
    provision::{self, Applied},
    service::Plan,
    status::update_status,
};
use anyhow::Context;
use kube::{Client, ResourceExt};
use kube_lease_manager::LeaseManagerBuilder;
use std::{sync::Arc, time::Duration};
use tokio::sync::watch;

/// start resource watches and reconcile while holding the writer lease.
pub async fn run() -> anyhow::Result<()> {
    let settings = Settings::load()?;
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
    let resources = GatewayWatch::new(client.clone(), None);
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
                result = lead(&client, &stores, &settings, &metrics, rx.clone()), if leader => return result,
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
    mut changes: watch::Receiver<()>,
) -> anyhow::Result<()> {
    let options = &settings.installation;
    stores.wait_until_ready().await?;
    let mut applied = Applied::default();
    loop {
        changes.mark_unchanged();
        applied.expire();
        let mut plans = Vec::new();
        let mut retry = false;
        for gateway in stores.gateways.state() {
            if !stores.manages(
                &gateway,
                &options.gateway_class_name,
                &options.controller_name,
            ) {
                continue;
            }
            let allowed =
                settings.namespaces.contains(&gateway.namespace().unwrap_or_default());
            let mut plan = Plan::new(gateway, allowed);
            if !plan.eligible() {
                plans.push(plan);
                continue;
            }
            let snapshot = plan.compile(stores, settings.bind_address);
            if let Err(error) = provision::reconcile(
                client,
                stores,
                settings,
                &mut applied,
                &mut plan,
                &snapshot,
            )
            .await
            {
                log!(
                    warn,
                    "could not reconcile gateway workload",
                    gateway = plan.gateway.name_any(),
                    error = error.to_string()
                );
                plan.issue = Some(
                    "could not provision proxy resources; see controller logs".into(),
                );
                retry = true;
            }
            plans.push(plan);
            // give lease renewal and watch delivery time during a large cached resync.
            tokio::task::yield_now().await;
        }
        if let Err(error) =
            provision::proxy_readers(client, &options.proxy_reader_binding, &plans).await
        {
            log!(warn, "could not authorize proxy readers", error = error.to_string());
            retry = true;
        }
        if let Err(error) = update_status(client, stores, options, &plans).await {
            log!(warn, "could not update gateway status", error = error.to_string());
            retry = true;
        }
        if let Err(error) =
            provision::retired(client, stores, settings, &plans, &mut applied).await
        {
            log!(warn, "could not retire gateway resources", error = error.to_string());
            retry = true;
        }
        let accepted = plans.iter().filter(|p| p.accepted()).count();
        let programmed = plans.iter().filter(|p| p.programmed && p.accepted()).count();
        metrics.reconciled(!retry, plans.len(), accepted, programmed);
        tokio::select! {
            change = changes.changed() => {change.context("gateway watches stopped")?;}
            _ = tokio::time::sleep(Duration::from_secs(if retry {1} else {30})) => {}
        }
    }
}
