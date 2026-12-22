//! reconcile Gateway-owned resources in platform-approved namespaces.
use super::{
    super::{
        distribution::{self, Snapshot},
        log,
        proxy::config::GatewaySnapshot,
        traffic::Config,
    },
    GatewayStores, Resources,
    config::{ServiceType, Settings},
    hub::Hub,
    manifest::{Target, identity_name, requested_addresses},
    service::{Plan, Programming, Rejection, controlled_by},
};
use anyhow::{Context, ensure};
use k8s_openapi::api::{
    apps::v1::Deployment,
    core::v1::{Secret, Service},
};
use kube::{
    Api, Client, Resource, ResourceExt,
    api::{
        ApiResource, DeleteParams, DynamicObject, Patch, PatchParams, PostParams,
        Preconditions,
    },
    runtime::reflector::ObjectRef,
};
use serde::Serialize;
use serde_json::json;
use std::{
    collections::BTreeMap,
    time::{Duration, Instant},
};

/// cache manifest digests until the next drift check.
#[derive(Default)]
pub struct Applied(
    /// last successful digest and apply time by namespace, resource name and kind.
    BTreeMap<(String, String, String), (String, Instant)>,
);

impl Applied {
    /// forget cached applies after the drift check interval.
    pub fn expire(&mut self) {
        self.0.retain(|_, (_, at)| at.elapsed() < Duration::from_secs(30));
    }

    /// forget retired resources so an eligible gateway can recreate them immediately.
    fn forget(&mut self, namespace: &str, name: &str) {
        self.0
            .retain(|(ns, resource, _), _| ns != namespace || resource != name);
    }

    /// create or update fields owned by this gateway.
    async fn ensure<K: Resource<DynamicType = ()> + Serialize>(
        &mut self,
        client: &Client,
        target: &Target<'_>,
        manifest: K,
    ) -> anyhow::Result<()> {
        let name = manifest.name_any();
        let kind = ApiResource::erase::<K>(&());
        let mut fields = serde_json::to_value(manifest)?;
        fields["apiVersion"] = json!(kind.api_version);
        fields["kind"] = json!(kind.kind);
        let key = (target.namespace.to_owned(), name.clone(), kind.kind.clone());
        let digest = distribution::version(&serde_json::to_vec(&fields)?);
        if self.0.get(&key).is_some_and(|(old, _)| old == &digest) {
            return Ok(());
        }
        let ns = target.namespace;
        let name = name.as_str();
        let api = Api::<DynamicObject>::namespaced_with(client.clone(), ns, &kind);
        if let Some(old) = api.get_opt(name).await? {
            // a forced apply would otherwise take over an unrelated object with the same name.
            ensure!(
                controlled_by(&old, &target.owner.uid),
                "{} {ns}/{name} has another owner",
                kind.kind
            );
            // pin the checked object across replacement while allowing other field managers
            // to update their own fields on this workload.
            let uid = old.uid().context("missing workload uid")?;
            fields["metadata"]["uid"] = json!(uid);
            let params = PatchParams::apply("weiche");
            // replace the chart's pod template and the listener ports as units.
            // SSA manages the remaining fields, including shared resource metadata.
            let exact = match kind.kind.as_str() {
                "Deployment" => Some("template"),
                "Service" => Some("ports"),
                _ => None,
            };
            if let Some(key) = exact {
                let value = fields["spec"].as_object_mut().and_then(|s| s.remove(key));
                let mut patch = json!({"metadata":{"uid":uid}, "spec":{(key):value}});
                let patch = if key == "template" {
                    patch["spec"][key]["$patch"] = json!("replace");
                    Patch::Strategic(patch)
                } else {
                    Patch::Merge(patch)
                };
                api.patch(name, &params, &patch).await?;
            }
            api.patch(name, &params.force(), &Patch::Apply(fields)).await?;
        } else {
            let params = PostParams {
                field_manager: Some("weiche".into()),
                ..Default::default()
            };
            api.create(&params, &serde_json::from_value(fields)?).await?;
        }
        self.0.insert(key, (digest, Instant::now()));
        Ok(())
    }
}

/// publish one resolved snapshot and check every ready replica against that version.
pub async fn reconcile(
    client: &Client,
    stores: &GatewayStores,
    settings: &Settings,
    applied: &mut Applied,
    plan: &mut Plan,
    mut gateway: GatewaySnapshot,
    hub: &Hub<'_>,
) -> anyhow::Result<()> {
    let options = &settings.installation;
    let g = &plan.gateway;
    let ns = g.namespace().context("missing gateway namespace")?;
    let uid = g.uid().context("missing gateway uid")?;
    let requested_ips = requested_addresses(g, &options.service.addresses)
        .inspect_err(|error| {
            plan.programming = Programming::AddressNotUsable(error.to_string());
        })
        .ok();
    let mut owner = g.controller_owner_ref(&()).context("missing gateway owner")?;
    owner.block_owner_deletion = None;
    let target = Target {
        namespace: &ns,
        instance: &options.release,
        owner: &owner,
        infra: g.spec.infrastructure.as_ref(),
    };
    // an invalid address must not leave a previous, reachable configuration installed.
    if requested_ips.is_none() {
        gateway = GatewaySnapshot::default();
    }
    let capture = Config::parse(g.annotations()).unwrap_or_else(|error| {
        log!(warn, "ignoring invalid traffic trace settings", error = error.to_string());
        None
    });
    let serving = !gateway.is_empty();
    let snapshot = Snapshot {
        listeners: gateway.listener_version()?,
        gateway,
        capture: if serving { capture } else { None },
    };
    let (identity, publication) = hub.publish(&uid, &snapshot)?;
    applied.ensure(client, &target, target.identity(identity)).await?;
    // keep the workload definition and Service address while no listener can be bound.
    let replicas = if serving { settings.replicas } else { 0 };
    applied
        .ensure(client, &target, target.deployment(settings, replicas)?)
        .await?;
    let Some(ips) = requested_ips else { return Ok(()) };
    let ports = plan.ports(options.http3);
    if !ports.is_empty()
        && let Err(error) = applied
            .ensure(client, &target, target.service(ports, &options.service, &ips))
            .await
    {
        // kubernetes rejects out-of-range or already-allocated static clusterIPs with 422.
        if !ips.is_empty()
            && matches!(
                error.downcast_ref::<kube::Error>(),
                Some(kube::Error::Api(status)) if status.code == 422
            )
        {
            plan.programming = Programming::AddressNotUsable(error.to_string());
            return Ok(());
        }
        return Err(error);
    }
    if serving && plan.accepted() {
        plan.programming = Programming::Published { publication, ready: false };
    }
    observe(stores, options.service.addresses.typ, plan)
}

/// sample live serving state without changing the published revision.
pub fn observe(
    stores: &GatewayStores,
    typ: ServiceType,
    plan: &mut Plan,
) -> anyhow::Result<()> {
    plan.addresses.clear();
    if let Programming::Published { ready, .. } = &mut plan.programming {
        *ready = false;
    }
    let g = &plan.gateway;
    let ns = g.namespace().context("missing gateway namespace")?;
    let uid = g.uid().context("missing gateway uid")?;
    let Some(service) = stores
        .services
        .get(&ObjectRef::new(&g.name_any()).within(&ns))
        .filter(|service| controlled_by(service.as_ref(), &uid))
    else {
        return Ok(());
    };
    plan.addresses = if typ == ServiceType::LoadBalancer {
        service
            .status
            .as_ref()
            .and_then(|s| s.load_balancer.as_ref()?.ingress.as_deref())
            .unwrap_or_default()
            .iter()
            .flat_map(|i| {
                i.ip.iter()
                    .map(|v| ("IPAddress".into(), v.clone()))
                    .chain(i.hostname.iter().map(|v| ("Hostname".into(), v.clone())))
            })
            .collect()
    } else {
        service
            .spec
            .as_ref()
            .and_then(|s| s.cluster_ips.as_deref())
            .unwrap_or_default()
            .iter()
            .map(|ip| ("IPAddress".into(), ip.clone()))
            .collect()
    };
    let Programming::Published { publication, ready } = &mut plan.programming else {
        return Ok(());
    };
    let service_uid = service.uid().context("missing service uid")?;
    let mut seen = false;
    let mut all_current = true;
    for slice in stores.endpoint_slices.state_filter(|slice| {
        slice.metadata.namespace.as_deref() == Some(&ns)
            && slice.metadata.deletion_timestamp.is_none()
            && slice.owner_references().iter().any(|r| r.uid == service_uid)
    }) {
        for ep in slice.endpoints.iter().flatten() {
            let pod = ep.target_ref.as_ref().and_then(|r| r.uid.as_ref());
            // a service can still route to an endpoint with unspecified readiness.
            // every eligible endpoint must identify a pod running these listeners.
            if ep
                .conditions
                .as_ref()
                .is_some_and(|c| c.ready == Some(false) || c.terminating == Some(true))
            {
                continue;
            }
            seen = true;
            all_current &= pod.is_some_and(|uid| publication.current(uid));
        }
    }
    *ready = !plan.addresses.is_empty() && seen && all_current;
    Ok(())
}

/// delete the observed resource only while its gateway ownership still matches.
async fn remove(
    client: &Client,
    kind: ApiResource,
    ns: &str,
    name: &str,
    owner_uid: &str,
) -> anyhow::Result<()> {
    let api = Api::<DynamicObject>::namespaced_with(client.clone(), ns, &kind);
    let Some(obj) = api.get_opt(name).await? else { return Ok(()) };
    if controlled_by(&obj, owner_uid) {
        let params = DeleteParams {
            preconditions: Some(Preconditions {
                uid: obj.uid(),
                resource_version: obj.resource_version(),
            }),
            ..Default::default()
        };
        match api.delete(name, &params).await {
            Err(kube::Error::Api(e)) if e.code == 404 => {}
            result => {
                result?;
            }
        }
    }
    Ok(())
}

/// remove this installation's resources for gateways that lost their class or eligibility.
pub async fn retired(
    client: &Client,
    resources: &Resources,
    settings: &Settings,
    plans: &[Plan],
    applied: &mut Applied,
) -> anyhow::Result<()> {
    let options = &settings.installation;
    for identity in &resources.identities {
        let labels = identity.labels();
        let label = |key: &str| labels.get(key).map(String::as_str);
        if label("app.kubernetes.io/managed-by") != Some("weiche")
            || label("app.kubernetes.io/instance").unwrap_or("weiche") != options.release
        {
            continue;
        }
        let Some(owner) = identity.owner_references().iter().find(|r| {
            r.controller == Some(true)
                && r.kind == "Gateway"
                && r.api_version == "gateway.networking.k8s.io/v1"
        }) else {
            continue;
        };
        let name = owner.name.clone();
        let ns = identity.namespace().unwrap_or_default();
        if !settings.namespaces.contains(&ns)
            || identity.name_any() != identity_name(&owner.uid)
            || plans.iter().any(|p| {
                matches!(p.rejection, None | Some(Rejection::NamespaceNotAllowed))
                    && p.gateway.uid().as_deref() == Some(&owner.uid)
            })
        {
            continue;
        }
        // kubernetes garbage-collects workloads for deleted gateways.
        if !resources.gateways.iter().any(|g| {
            g.uid().as_deref() == Some(&owner.uid)
                && g.metadata.deletion_timestamp.is_none()
        }) {
            continue;
        }
        applied.forget(&ns, &name);
        for kind in
            [ApiResource::erase::<Deployment>(&()), ApiResource::erase::<Service>(&())]
        {
            remove(client, kind, &ns, &name, &owner.uid).await?;
        }
        // keep the identity marker until workload deletion succeeds.
        let secret = identity.name_any();
        applied.forget(&ns, &secret);
        remove(client, ApiResource::erase::<Secret>(&()), &ns, &secret, &owner.uid)
            .await?;
    }
    Ok(())
}
