//! compile attached routes independently for each listener.
use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
};

use super::super::proxy::{
    hostname_matches,
    http::router::{Action, Http, Route, Router},
    net::route::{SniRoutes, StreamRoute, Transport},
    tls::ServerTls,
};
use super::{
    Inputs, ResolveError,
    resolve::{Clusters, RefError},
    tls::{Policies, TlsError, listener_tls, passthrough},
};
use kube::{Resource, ResourceExt, runtime::reflector::ObjectRef};
use weiche_gtwapi::v1::gateways::{
    Gateway, GatewayListeners, GatewayListenersAllowedRoutesNamespacesFrom as From,
};

/// the route UID and parent position refer to the same immutable inputs at status time.
pub type RouteReports<'a> = HashMap<(Option<&'a str>, usize), RouteReport>;

/// best listener decision for one route parent.
pub struct RouteReport {
    /// whether the controller accepted this attachment or listener.
    pub accepted: bool,
    /// gateway API reason for the condition.
    pub reason: &'static str,
    /// backend reference failure reported on this parent.
    pub refs_error: Option<RefError>,
    /// explanation required when valid rules survive alongside invalid rules.
    pub partially_invalid: Option<String>,
    /// description published with the condition.
    pub message: &'static str,
}

/// socket configuration consumed when assembling the Gateway snapshot.
pub enum Binding {
    /// HTTP and gRPC rules with optional TLS termination.
    Http { tls: Option<Arc<ServerTls>>, routes: Router },
    /// TLS passthrough routes keyed by original hostname.
    Passthrough(SniRoutes),
    /// oldest eligible route on a TCP or UDP socket.
    Stream(Transport, Option<StreamRoute>),
}

/// listener and attachment decisions retained for status publication.
#[derive(Default)]
pub struct ListenerReport {
    /// listener reference validation failure.
    pub refs_error: Option<TlsError>,
    /// protocol or hostname collision on the listener port.
    pub conflict: Option<&'static str>,
    /// route kinds permitted by the protocol and listener policy.
    pub supported_kinds: Vec<&'static str>,
    /// distinct routes accepted by this listener, regardless of parent count.
    pub attached: usize,
    /// whether the controller accepted this attachment or listener.
    pub accepted: bool,
    /// gateway API reason for the condition.
    pub reason: &'static str,
    /// description published with the condition.
    pub message: String,
}

/// evaluate all route parents, even when this listener cannot be bound.
pub fn compile<'a>(
    inputs: &Inputs<'a>,
    gateway: &Gateway,
    l: &GatewayListeners,
    policies: &mut Policies<'a>,
    clusters: &mut Clusters,
    reports: &mut RouteReports<'a>,
) -> (ListenerReport, Option<Binding>) {
    let namespace = gateway.namespace().unwrap_or_default();
    let kinds = l
        .allowed_routes
        .as_ref()
        .and_then(|r| r.kinds.as_deref())
        .unwrap_or_default();
    let transport = Transport::for_protocol(&l.protocol);
    let (protocol_kinds, mut binding): (&[&str], _) = match l.protocol.as_str() {
        "HTTP" | "HTTPS" => (
            &["HTTPRoute", "GRPCRoute"],
            Some(Binding::Http { tls: None, routes: Router::default() }),
        ),
        "TLS" if passthrough(l) => {
            (&["TLSRoute"], Some(Binding::Passthrough(SniRoutes::default())))
        }
        "TCP" => (&["TCPRoute"], Some(Binding::Stream(transport, None))),
        "UDP" => (&["UDPRoute"], Some(Binding::Stream(transport, None))),
        _ => (&[], None),
    };
    let raw = matches!(binding, Some(Binding::Stream(..)));
    let mut result = ListenerReport { reason: "Invalid", ..Default::default() };
    let mut invalid_kinds = false;
    if kinds.is_empty() {
        result.supported_kinds.extend_from_slice(protocol_kinds);
    }
    for k in kinds {
        if k.group.as_deref().is_none_or(|g| g == "gateway.networking.k8s.io")
            && let Some(&kind) = protocol_kinds.iter().find(|kind| **kind == k.kind)
        {
            if !result.supported_kinds.contains(&kind) {
                result.supported_kinds.push(kind);
            }
        } else {
            invalid_kinds = true;
        }
    }
    let mut peers = gateway.spec.listeners.iter().filter(|other| {
        other.name != l.name
            && other.port == l.port
            && Transport::for_protocol(&other.protocol) == transport
    });
    let mixed = l.protocol == "TLS"
        && peers
            .clone()
            .any(|other| other.protocol == "TLS" && passthrough(other) != passthrough(l));
    result.conflict =
        if mixed || peers.clone().any(|other| other.protocol != l.protocol || raw) {
            Some("ProtocolConflict")
        } else if peers.any(|other| {
            other
                .hostname
                .as_deref()
                .unwrap_or_default()
                .eq_ignore_ascii_case(l.hostname.as_deref().unwrap_or_default())
        }) {
            Some("HostnameConflict")
        } else {
            None
        };
    if result.conflict.is_some() && (mixed || !protocol_kinds.is_empty()) {
        result.reason = if mixed { "ProtocolConflict" } else { "Conflicted" };
        result.message =
            "listeners have conflicting protocols or hostnames on this port".into();
    } else if gateway.spec.tls.is_some() {
        result.message = "unsupported gateway-wide TLS options".into();
    } else {
        match listener_tls(inputs, &namespace, l) {
            Ok(tls) => {
                result.accepted = true;
                result.reason = "Accepted";
                let prefix = if raw { "" } else { "selected " };
                result.message = format!("{prefix}{} listener is valid", l.protocol);
                if let Some(Binding::Http { tls: cert, .. }) = &mut binding {
                    *cert = tls;
                }
            }
            Err(error) => {
                result.message = error.message.clone();
                if matches!(error.reason, "InvalidCertificateRef" | "RefNotPermitted") {
                    result.refs_error = Some(error);
                } else {
                    result.reason = error.reason;
                }
            }
        }
    }
    if result.refs_error.is_none() && !protocol_kinds.is_empty() && invalid_kinds {
        result.refs_error = Some(TlsError {
            reason: "InvalidRouteKinds",
            message: "listener contains unsupported Route kinds".into(),
        });
    }
    // rejected listeners still report reference failures but never publish backend material.
    let mut discarded = Clusters::default();
    let clusters = if result.accepted { clusters } else { &mut discarded };
    let host = l.hostname.as_deref().unwrap_or_default().to_ascii_lowercase();
    let attachment = Attachment {
        inputs,
        listener: l,
        namespace: &namespace,
        supported_kinds: &result.supported_kinds,
    };
    let key = ObjectRef::from_obj(gateway);
    let mut attached = HashSet::new();
    /// evaluate only parents that name this gateway, in route precedence order.
    macro_rules! collect {
        ($store:ident, $payload:pat, |$r:ident, $report:ident| $bind:expr, $unattached:expr) => {
            for &($r, index, p) in inputs.$store.get(&key).into_iter().flatten() {
                let matches = p.section_name.as_deref().is_none_or(|n| n == l.name)
                    && p.port.is_none_or(|port| port == l.port);
                let bind = match &mut binding {
                    Some($payload) => Some(|$report: &mut RouteReport| $bind),
                    _ => None,
                };
                let report = attachment.attach($r, matches, bind, || $unattached);
                let uid = $r.metadata.uid.as_deref();
                if report.accepted {
                    attached.insert(uid);
                }
                let parent = (uid, index);
                if reports.get(&parent).is_none_or(|old| report.rank() > old.rank()) {
                    reports.insert(parent, report);
                }
            }
        };
    }
    /// adapt HTTP and gRPC rule lists to the same hostname and rule precedence.
    macro_rules! http {
        ($store:ident, $resolve:ident, $kind:literal) => {
            collect!(
                $store,
                Binding::Http { routes, .. },
                |r, report| {
                    let ns = r.metadata.namespace.as_deref().unwrap_or_default();
                    let route = Arc::new(Route {
                        kind: $kind.into(),
                        namespace: ns.into(),
                        name: r.name_any(),
                    });
                    bind_rules(
                        &host,
                        routes,
                        report,
                        r.spec.hostnames.as_deref(),
                        r.spec.rules.as_deref().unwrap_or_default(),
                        |rule, report| {
                            let (matches, action) =
                                inputs.$resolve(ns, rule, policies, clusters, report)?;
                            Ok((matches, clusters.route(route.clone()), action))
                        },
                    )
                },
                None
            );
        };
    }
    http!(http_routes, resolve_http, "HTTPRoute");
    http!(grpc_routes, resolve_grpc, "GRPCRoute");
    collect!(
        tcp_routes,
        Binding::Stream(_, route),
        |r, report| {
            route.get_or_insert(inputs.resolve_tcp(r, report)?);
            Ok(())
        },
        None
    );
    collect!(
        tls_routes,
        Binding::Passthrough(routes),
        |r, report| {
            let hosts = intersecting_hosts(&host, &r.spec.hostnames, report);
            if !hosts.is_empty() {
                routes.add(hosts, inputs.resolve_tls(r, report)?);
            }
            Ok(())
        },
        inputs.tls_ref_error(r)
    );
    collect!(
        udp_routes,
        Binding::Stream(_, route),
        |r, report| {
            route.get_or_insert(inputs.resolve_udp(r, report)?);
            Ok(())
        },
        None
    );
    result.attached = attached.len();
    if !result.accepted {
        binding = None;
    }
    (result, binding)
}

/// listener context shared by parent matching and route attachment.
struct Attachment<'a> {
    /// caches used for namespace grants and backend lookups.
    inputs: &'a Inputs<'a>,
    /// namespace of the selected gateway.
    namespace: &'a str,
    /// listener receiving routes from permitted namespaces.
    listener: &'a GatewayListeners,
    /// route kinds permitted on this listener.
    supported_kinds: &'a [&'static str],
}

impl RouteReport {
    /// prefer acceptance, then the closest listener, surfacing any unresolved references.
    fn rank(&self) -> (bool, u8, bool) {
        let matched = match self.reason {
            "NoMatchingParent" => 0,
            "NotAllowedByListeners" => 1,
            "NoMatchingListenerHostname" => 2,
            _ => 3,
        };
        (self.accepted, matched, self.refs_error.is_some())
    }

    /// mark an attachment as unaccepted.
    fn reject(&mut self, reason: &'static str, message: &'static str) {
        self.accepted = false;
        self.reason = reason;
        self.message = message;
    }
    /// record the first unresolved backend reference.
    pub fn unresolved(&mut self, error: RefError) {
        self.refs_error.get_or_insert(error);
    }
}
/// listener selection happens first, so preserve each original route hostname for ranking.
fn intersecting_hosts(
    listener_host: &str,
    hostnames: &[String],
    report: &mut RouteReport,
) -> Vec<String> {
    let hosts: Vec<_> = hostnames
        .iter()
        .map(String::as_str)
        .chain(hostnames.is_empty().then_some(""))
        .map(str::to_ascii_lowercase)
        .filter(|route| {
            hostname_matches(listener_host, route)
                || hostname_matches(route, listener_host)
        })
        .collect();
    if hosts.is_empty() {
        report.reject(
            "NoMatchingListenerHostname",
            "route and listener hostnames do not intersect",
        );
    }
    hosts
}

/// attach HTTP and gRPC rules using their original hostnames within the selected listener.
fn bind_rules<R>(
    listener_host: &str,
    routes: &mut Router,
    report: &mut RouteReport,
    hostnames: Option<&[String]>,
    rules: &[R],
    mut resolve: impl FnMut(
        &R,
        &mut RouteReport,
    ) -> Result<(Vec<Http>, usize, Action), ResolveError>,
) -> Result<(), ResolveError> {
    let hosts = intersecting_hosts(listener_host, hostnames.unwrap_or_default(), report);
    if hosts.is_empty() {
        return Ok(());
    }
    let mut dropped = Vec::new();
    let mut rejection = None;
    for (index, rule) in rules.iter().enumerate() {
        let (matches, route, action) = match resolve(rule, report) {
            Ok(rule) => rule,
            Err(error) => {
                dropped.push(format!("rules[{index}] ({})", error.reason()));
                rejection.get_or_insert(error);
                continue;
            }
        };
        routes.add(&hosts, matches, route, index, action);
    }
    if let Some(error) = rejection {
        if dropped.len() == rules.len() {
            return Err(error);
        }
        report.partially_invalid = Some(format!("Dropped Rule: {}", dropped.join(", ")));
    }
    Ok(())
}

impl Attachment<'_> {
    /// evaluate a gateway parent against this listener and bind an eligible route.
    fn attach<R: Resource<DynamicType = ()>>(
        &self,
        route: &R,
        matches: bool,
        bind: Option<impl FnOnce(&mut RouteReport) -> Result<(), ResolveError>>,
        unattached: impl FnOnce() -> Option<RefError>,
    ) -> RouteReport {
        let source = route.meta().namespace.as_deref().unwrap_or_default();
        let mut report = RouteReport {
            accepted: true,
            reason: "Accepted",
            message: "route attached to listener",
            refs_error: None,
            partially_invalid: None,
        };
        if !matches {
            report.reject("NoMatchingParent", "listener does not match parentRef");
        } else if let Some(bind) = bind
            && self.supported_kinds.contains(&R::kind(&()).as_ref())
            && allows_route(self.inputs, self.listener, self.namespace, source)
        {
            if let Err(error) = bind(&mut report) {
                report.reject(error.reason(), "unsupported route rule");
            }
        } else {
            report.reject(
                "NotAllowedByListeners",
                "listener does not allow this route namespace or kind",
            );
        }
        if !report.accepted
            && let Some(error) = unattached()
        {
            report.unresolved(error);
        }
        report
    }
}

/// check listener namespace policy against the route namespace.
fn allows_route(
    inputs: &Inputs<'_>,
    l: &GatewayListeners,
    namespace: &str,
    source: &str,
) -> bool {
    let policy = l.allowed_routes.as_ref().and_then(|r| r.namespaces.as_ref());
    match policy.and_then(|n| n.from.as_ref()) {
        Some(From::All) => true,
        Some(From::Selector) => {
            let Some(selector) = policy.and_then(|n| n.selector.as_ref()) else {
                return false;
            };
            let Some(ns) = inputs.namespaces.get(&ObjectRef::new(source)) else {
                return false;
            };
            let labels = ns.labels();
            selector
                .match_labels
                .iter()
                .flatten()
                .all(|(k, v)| labels.get(k) == Some(v))
                && selector.match_expressions.iter().flatten().all(|e| {
                    let value = labels.get(&e.key);
                    let listed =
                        value.is_some_and(|v| e.values.iter().flatten().any(|w| w == v));
                    match e.operator.as_str() {
                        "In" => listed,
                        "NotIn" => !listed,
                        "Exists" => value.is_some(),
                        "DoesNotExist" => value.is_none(),
                        _ => false,
                    }
                })
        }
        _ => source == namespace,
    }
}
