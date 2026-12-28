//! report gateway and route conditions for the applied worker revision.
use super::{
    CONTROLLER_NAME, Inputs, Resources,
    compile::RouteReports,
    resolve::RefError,
    service::{Plan, Programming, Rejection},
    tls::TlsError,
};
use k8s_openapi::NamespaceResourceScope;
use kube::{
    Api, Client, Resource, ResourceExt,
    api::{Patch, PatchParams},
    runtime::reflector::ObjectRef,
};
use serde::{Serialize, de::DeserializeOwned};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, HashMap},
    fmt::Write as _,
};

/// condition type, truth value, reason and user-facing message.
type Cond<'a> = (&'a str, bool, &'a str, &'a str);

/// report a reference failure or the corresponding success message.
fn resolved<'a>(error: Option<&'a TlsError>, message: &'a str) -> Cond<'a> {
    match error {
        Some(e) => ("ResolvedRefs", false, e.reason, &e.message),
        None => ("ResolvedRefs", true, "ResolvedRefs", message),
    }
}

/// borrow status entries, treating a missing list as empty.
fn entries<'a>(status: &'a Value, key: &str) -> &'a [Value] {
    status[key].as_array().map_or(&[], Vec::as_slice)
}

/// identify attachment status entries this controller can replace.
fn owns_attachment(entry: &Value) -> bool {
    entry["controllerName"] == CONTROLLER_NAME
}

/// replace owned entries in place so independent controllers keep the same list order.
fn merge_attachments(
    previous: &[Value],
    field: &str,
    owns: impl Fn(&Value) -> bool,
    mut updated: BTreeMap<String, Value>,
) -> Vec<Value> {
    let mut attachments: Vec<_> = previous
        .iter()
        .filter_map(|entry| {
            if owns(entry) {
                updated.remove(&entry[field].to_string())
            } else {
                Some(entry.clone())
            }
        })
        .collect();
    attachments.extend(updated.into_values());
    attachments
}

/// retain transition times for unchanged truth values and preserve foreign conditions.
fn stamp_conditions(
    previous: Option<&Value>,
    generation: Option<i64>,
    desired: &[Cond<'_>],
) -> Value {
    let old = entries(previous.unwrap_or(&Value::Null), "conditions");
    let mut conditions = Vec::new();
    for &(kind, truth, reason, message) in desired {
        let status = if truth { "True" } else { "False" };
        let time = old
            .iter()
            .find(|c| c["type"] == kind && c["status"] == status)
            .and_then(|c| c.get("lastTransitionTime"))
            .cloned()
            .unwrap_or_else(|| {
                json!(
                    chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, true)
                )
            });
        conditions.push(json!({
            "type": kind, "status": status, "reason": reason, "message": message,
            "observedGeneration": generation.unwrap_or(1), "lastTransitionTime": time,
        }));
    }
    for previous in old {
        if previous["type"].as_str().is_some_and(|t| {
            t.contains('/') && !conditions.iter().any(|c| c["type"] == t)
        }) {
            conditions.push(previous.clone());
        }
    }
    Value::Array(conditions)
}

/// scope a status request to the namespace observed by the reflector.
fn namespaced<K: Resource<DynamicType = (), Scope = NamespaceResourceScope>>(
    client: &Client,
    resource: &K,
) -> Api<K> {
    Api::namespaced(
        client.clone(),
        resource.meta().namespace.as_deref().unwrap_or_default(),
    )
}

/// apply changed status with optimistic concurrency.
async fn patch_status<K>(
    api: Api<K>,
    resource: &K,
    status: Option<&impl Serialize>,
    update: impl FnOnce(&mut Value),
) -> anyhow::Result<Option<K>>
where
    K: Resource<DynamicType = ()> + Clone + std::fmt::Debug + DeserializeOwned,
{
    let old = status.map_or_else(|| Ok(json!({})), serde_json::to_value)?;
    let mut desired = old.clone();
    update(&mut desired);
    if old == desired {
        return Ok(None);
    }
    let patch = json!({"metadata":{"resourceVersion": resource.resource_version()}, "status":desired});
    let updated = api
        .patch_status(&resource.name_any(), &PatchParams::default(), &Patch::Merge(patch))
        .await?;
    Ok(Some(updated))
}

/// the next acknowledgement can arrive before the reflector sees our own write.
pub async fn update_gateway(client: &Client, plan: &mut Plan) -> anyhow::Result<()> {
    let g = plan.gateway.as_ref();
    if let Some(updated) =
        patch_status(namespaced(client, g), g, g.status.as_ref(), |old| {
            gateway_status(plan, old)
        })
        .await?
    {
        plan.gateway = updated.into();
    }
    Ok(())
}

/// supported Gateway API features in the order published on GatewayClass.
const FEATURES: &[&str] = &[
    "BackendTLSPolicy",
    "BackendTLSPolicySANValidation",
    "GRPCRoute",
    "GRPCRouteNamedRouteRule",
    "GRPCRouteRequestHeaderModifier",
    "Gateway",
    "GatewayHTTPListenerIsolation",
    "GatewayHTTPSListenerDetectMisdirectedRequests",
    "GatewayInfrastructure",
    "GatewayPort8080",
    "GatewayRouteHostnameIntersectionPrecedence",
    "GatewayStaticAddresses",
    "HTTPRoute",
    "HTTPRoute303RedirectStatusCode",
    "HTTPRoute307RedirectStatusCode",
    "HTTPRoute308RedirectStatusCode",
    "HTTPRouteBackendProtocolH2C",
    "HTTPRouteBackendProtocolWebSocket",
    "HTTPRouteBackendRequestHeaderModification",
    "HTTPRouteBackendTimeout",
    "HTTPRouteBackendURLRewrite",
    "HTTPRouteCORS",
    "HTTPRouteDestinationPortMatching",
    "HTTPRouteHostRewrite",
    "HTTPRouteMethodMatching",
    "HTTPRouteNamedRouteRule",
    "HTTPRouteParentRefPort",
    "HTTPRoutePathRedirect",
    "HTTPRoutePathRewrite",
    "HTTPRoutePortRedirect",
    "HTTPRouteQueryParamMatching",
    "HTTPRouteRequestTimeout",
    "HTTPRouteResponseHeaderModification",
    "HTTPRouteRetryCodes",
    "HTTPRouteRetryConnectionError",
    "HTTPRouteSchemeRedirect",
    "ReferenceGrant",
    "TCPRoute",
    "TLSRoute",
    "UDPRoute",
];

/// patch only changed conditions, preserving their transition times.
pub async fn update_status(
    client: &Client,
    resources: &Resources,
    plans: &mut [Plan],
    reports: RouteReports<'_>,
) -> anyhow::Result<()> {
    for class in &resources.gateway_classes {
        // gateway API requires status only for classes naming this controller.
        if class.spec.controller_name != CONTROLLER_NAME {
            continue;
        }
        patch_status(
            Api::all(client.clone()),
            class.as_ref(),
            class.status.as_ref(),
            |status| {
                let accepted = class.spec.parameters_ref.is_none();
                let (reason, message) = if accepted {
                    ("Accepted", "Weiche gateway controller")
                } else {
                    ("InvalidParameters", "gateway class parametersRef is not supported")
                };
                status["conditions"] = stamp_conditions(
                    Some(status),
                    class.metadata.generation,
                    &[("Accepted", accepted, reason, message)],
                );
                status["supportedFeatures"] =
                    FEATURES.iter().map(|name| json!({"name":name})).collect();
            },
        )
        .await?;
    }
    for plan in plans.iter_mut() {
        update_gateway(client, plan).await?;
    }
    update_policies(client, resources, plans).await?;

    /// publish parent conditions for each supported route kind.
    macro_rules! routes {
        ($($store:ident),+) => { $(
            for route in &resources.$store {
                let r = route.as_ref();
                patch_status(namespaced(client, r), r, r.status.as_ref(), |old| {
                    let parents = r.spec.parent_refs.as_deref().unwrap_or_default();
                    route_status(old, &r.metadata, parents, &reports)
                }).await?;
            }
        )+ };
    }
    routes!(http_routes, grpc_routes, tcp_routes, tls_routes, udp_routes);
    Ok(())
}

/// merge parent conditions for any route kind while preserving foreign controller entries.
fn route_status<P: Serialize>(
    old: &mut Value,
    meta: &kube::core::ObjectMeta,
    parents: &[P],
    reports: &RouteReports<'_>,
) {
    let old_parents = entries(old, "parents");
    let mut updated = BTreeMap::new();
    for (index, parent) in parents.iter().enumerate() {
        let Some(report) = reports.get(&(meta.uid.as_deref(), index)) else { continue };
        let parent = serde_json::to_value(parent).expect("parent reference serializes");
        let previous = old_parents
            .iter()
            .find(|p| owns_attachment(p) && p["parentRef"] == parent);
        let refs_message = match report.refs_error {
            None => "backend references resolved",
            Some(RefError::InvalidTlsPolicy) => {
                "the referenced Service has an invalid BackendTLSPolicy"
            }
            Some(_) => "backend reference is missing, unsupported or not permitted",
        };
        let refs_reason = report.refs_error.map_or("ResolvedRefs", RefError::reason);
        let mut conditions: Vec<Cond> = vec![
            ("Accepted", report.accepted, report.reason, report.message),
            ("ResolvedRefs", report.refs_error.is_none(), refs_reason, refs_message),
        ];
        if let Some(message) = &report.partially_invalid {
            conditions.push(("PartiallyInvalid", true, "UnsupportedValue", message));
        }
        let conditions = stamp_conditions(previous, meta.generation, &conditions);
        updated.insert(
            parent.to_string(),
            json!({
                "controllerName": CONTROLLER_NAME,
                "parentRef": parent,
                "conditions": conditions,
            }),
        );
    }
    let parents = merge_attachments(old_parents, "parentRef", owns_attachment, updated);
    if !parents.is_empty() || !old_parents.is_empty() {
        *old = json!({"parents":parents});
    }
}

/// default programming condition message for gateways and their listeners.
const READINESS: &str = "proxy listener readiness";

/// publish independent listener status and the address actually assigned by Kubernetes.
fn gateway_status(plan: &Plan, status: &mut Value) {
    let gateway = &plan.gateway;
    let generation = gateway.metadata.generation;
    let accepted = plan.accepted();
    let all_valid = plan.listeners.iter().all(|l| l.accepted);
    let (reason, message) = match plan.rejection {
        Some(Rejection::NamespaceNotAllowed) => (
            "NamespaceNotAllowed",
            "gateway namespace is outside the configured deployment scope",
        ),
        Some(Rejection::InvalidParameters) => {
            ("InvalidParameters", "gateway infrastructure parametersRef is not supported")
        }
        Some(Rejection::UnsupportedAddress) => {
            ("UnsupportedAddress", "only IPAddress gateway addresses are supported")
        }
        None => (
            if all_valid { "Accepted" } else { "ListenersNotValid" },
            "evaluated gateway listeners",
        ),
    };
    let (ready_reason, ready_message) = match &plan.programming {
        Programming::Published { ready: true, .. } => ("Programmed", READINESS),
        Programming::Pending | Programming::Published { ready: false, .. } => {
            ("Pending", READINESS)
        }
        Programming::AddressNotUsable(message) => ("AddressNotUsable", message.as_str()),
        Programming::NoResources => {
            ("NoResources", "could not provision proxy resources; see controller logs")
        }
    };
    status["conditions"] = stamp_conditions(
        Some(status),
        generation,
        &[
            ("Accepted", accepted, reason, message),
            ("Programmed", plan.programmed(), ready_reason, ready_message),
        ],
    );
    status["addresses"] = plan
        .addresses
        .iter()
        .map(|(kind, value)| json!({"type":kind,"value":value}))
        .collect();
    let mut statuses = Vec::new();
    for (l, report) in gateway.spec.listeners.iter().zip(&plan.listeners) {
        let previous = entries(status, "listeners").iter().find(|v| v["name"] == l.name);
        let bound = plan.programmed() && report.accepted;
        let error = report.refs_error.as_ref();
        let kinds: Vec<_> = report
            .supported_kinds
            .iter()
            .map(|kind| json!({"group":"gateway.networking.k8s.io", "kind":kind}))
            .collect();
        let conflict = report.conflict.unwrap_or("NoConflicts");
        let ready = if bound { "Programmed" } else { "Pending" };
        statuses.push(json!({
            "name": l.name, "attachedRoutes": report.attached, "supportedKinds": kinds,
            "conditions": stamp_conditions(previous, generation, &[
                ("Accepted", report.accepted, report.reason, &report.message),
                ("Programmed", bound, ready, READINESS),
                resolved(error, "listener references resolved"),
                ("Conflicted", report.conflict.is_some(), conflict, "listener distinctness"),
            ]),
        }));
    }
    status["listeners"] = Value::Array(statuses);
}

/// publish all gateway ancestors for a policy against a single observed resource version.
async fn update_policies(
    client: &Client,
    resources: &Resources,
    plans: &[Plan],
) -> anyhow::Result<()> {
    let mut reports = HashMap::<_, BTreeMap<_, _>>::new();
    for plan in plans {
        let gateway =
            (plan.gateway.namespace().unwrap_or_default(), plan.gateway.name_any());
        for (policy, report) in &plan.policies {
            reports.entry(policy).or_default().insert(gateway.clone(), report);
        }
    }
    for policy in &resources.tls_policies {
        let key = ObjectRef::from_obj(policy.as_ref());
        let reports = reports.remove(&key).unwrap_or_default();
        let p = policy.as_ref();
        patch_status(namespaced(client, p), p, p.status.as_ref(), |old| {
            let entries = entries(old, "ancestors");
            if reports.is_empty() && !entries.iter().any(owns_attachment) {
                return;
            }
            let mut updated = BTreeMap::new();
            for ((namespace, name), report) in reports {
                let ancestor = json!({
                    "group": "gateway.networking.k8s.io", "kind": "Gateway",
                    "name": name, "namespace": namespace
                });
                let previous = entries.iter().find(|entry| {
                    owns_attachment(entry) && entry["ancestorRef"] == ancestor
                });
                let error = report.as_ref().err();
                let (reason, refs_error) = match error.map(|e| e.reason) {
                    Some("InvalidCACertificateRef" | "InvalidKind") => {
                        ("NoValidCACertificate", error)
                    }
                    Some("TargetNotFound") => ("TargetNotFound", error),
                    other => (other.unwrap_or("Accepted"), None),
                };
                let message =
                    error.map_or("backend TLS policy applied", |e| e.message.as_str());
                updated.insert(
                    ancestor.to_string(),
                    json!({
                        "ancestorRef": ancestor,
                        "controllerName": CONTROLLER_NAME,
                        "conditions": stamp_conditions(previous, p.metadata.generation, &[
                            ("Accepted", error.is_none(), reason, message),
                            resolved(refs_error, "policy references resolved"),
                        ])
                    }),
                );
            }
            let ancestors =
                merge_attachments(entries, "ancestorRef", owns_attachment, updated);
            *old = json!({"ancestors":ancestors});
        })
        .await?;
    }
    Ok(())
}

/// expose the same parent decisions as status, including resources with no
/// routable rules. the parent index distinguishes separate references to the
/// same Gateway, while section and port identify the listener constraints.
pub fn route_conditions(inputs: &Inputs<'_>, reports: &RouteReports<'_>) -> String {
    let mut out = String::new();
    macro_rules! collect {
        ($store:ident, $kind:literal) => {
            for (gateway, parents) in &inputs.$store {
                let namespace = gateway.namespace.as_deref().unwrap_or_default();
                for &(route, index, parent) in parents {
                    let key = (route.metadata.uid.as_deref(), index);
                    let Some(report) = reports.get(&key) else { continue };
                    let source = route.metadata.namespace.as_deref().unwrap_or_default();
                    let name = route.metadata.name.as_deref().unwrap_or_default();
                    // escape a rejected parent section before including it in the exposition.
                    let section = parent.section_name.as_deref().unwrap_or("-")
                        .replace('\\', "\\\\").replace('"', "\\\"").replace('\n', "\\n");
                    let port = parent.port.map_or_else(|| "-".into(), |p| p.to_string());
                    for (condition, truth) in [
                        ("Accepted", report.accepted),
                        ("ResolvedRefs", report.refs_error.is_none()),
                        ("PartiallyInvalid", report.partially_invalid.is_some()),
                    ] {
                        let _ = writeln!(
                            out,
                            r#"weiche_control_route_condition{{gateway_namespace="{}",gateway="{}",route_kind="{}",route_namespace="{}",route="{}",parent_index="{}",section="{}",port="{}",condition="{}"}} {}"#,
                            namespace, gateway.name, $kind, source, name, index, section,
                            port, condition, u8::from(truth)
                        );
                    }
                }
            }
        };
    }
    collect!(http_routes, "HTTPRoute");
    collect!(grpc_routes, "GRPCRoute");
    out
}
