//! compile one Gateway and expose its proxy pods at the declared listener ports.
use super::{
    super::proxy::{
        config::GatewaySnapshot,
        http::server::{Binding as HttpBinding, Listener},
        net::route::{StreamListener, TlsSocket, Transport},
    },
    Inputs,
    compile::{Binding, ListenerReport, RouteReports, compile},
    hub::Publication,
    resolve::Clusters,
    tls::{Policies, PolicyReports},
};
use kube::ResourceExt;
use std::{
    collections::BTreeSet,
    net::{IpAddr, SocketAddr},
    sync::Arc,
};
use weiche_gtwapi::v1::gateways::Gateway;

/// label identifying the gateway that owns a workload.
pub const OWNER: &str = "weiche.io/gateway-uid";

/// standard Gateway API label for resources provisioned for a Gateway.
pub const GATEWAY_NAME: &str = "gateway.networking.k8s.io/gateway-name";

/// check the controller owner reference before using a provisioned resource.
pub fn controlled_by(resource: &impl ResourceExt, uid: &str) -> bool {
    resource
        .owner_references()
        .iter()
        .any(|r| r.controller == Some(true) && r.uid == uid)
}

/// first reason the gateway cannot own a proxy workload.
#[derive(Clone, Copy)]
pub enum Rejection {
    /// the installation has no grant to manage this namespace.
    NamespaceNotAllowed,
    /// infrastructure parameters are unsupported.
    InvalidParameters,
    /// only static IP addresses are supported.
    UnsupportedAddress,
}

/// current worker readiness or the provisioning failure that prevented it.
pub enum Programming {
    /// waiting for a listener, service address or identifiable ready endpoints.
    Pending,
    /// the published revision and the pods currently serving this Gateway.
    Published { publication: Publication, pods: Vec<String>, ready: bool },
    /// invalid or unavailable requested address, with the public explanation.
    AddressNotUsable(String),
    /// workload reconciliation failed and will be retried.
    NoResources,
}

/// controller decisions and the observed serving state for this Gateway.
pub struct Plan {
    /// gateway observed during this reconciliation.
    pub gateway: Arc<Gateway>,
    /// address types and values published on the gateway.
    pub addresses: Vec<(String, String)>,
    /// gateway eligibility evaluated before touching any workloads.
    pub rejection: Option<Rejection>,
    /// worker readiness and provisioning failures.
    pub programming: Programming,
    /// attachment and reference results for each listener.
    pub listeners: Vec<ListenerReport>,
    /// one backend TLS policy decision per Gateway ancestor.
    pub policies: PolicyReports,
}

impl Plan {
    /// start a plan for the observed gateway.
    pub fn new(gateway: Arc<Gateway>, allowed: bool) -> Self {
        let rejection = if !allowed {
            Some(Rejection::NamespaceNotAllowed)
        } else if gateway
            .spec
            .infrastructure
            .as_ref()
            .is_some_and(|i| i.parameters_ref.is_some())
        {
            Some(Rejection::InvalidParameters)
        } else if gateway
            .spec
            .addresses
            .iter()
            .flatten()
            .any(|addr| addr.r#type.as_deref().unwrap_or("IPAddress") != "IPAddress")
        {
            Some(Rejection::UnsupportedAddress)
        } else {
            None
        };
        Self {
            gateway,
            addresses: vec![],
            rejection,
            programming: Programming::Pending,
            listeners: vec![],
            policies: PolicyReports::new(),
        }
    }

    /// group eligible routes by socket and listener hostname.
    pub fn compile<'a>(
        &mut self,
        inputs: &Inputs<'a>,
        bind: IpAddr,
        reports: &mut RouteReports<'a>,
    ) -> GatewaySnapshot {
        let gateway = &self.gateway;
        let uid = gateway.uid().unwrap_or_default();
        let mut snapshot = GatewaySnapshot::default();
        let mut policies = Policies::default();
        let mut clusters = Clusters::default();
        self.listeners.clear();
        for listener in &gateway.spec.listeners {
            let address = SocketAddr::new(bind, listener.port);
            let (report, binding) =
                compile(inputs, gateway, listener, &mut policies, &mut clusters, reports);
            self.listeners.push(report);
            let hostname =
                || listener.hostname.as_deref().unwrap_or_default().to_ascii_lowercase();
            match binding {
                None => continue,
                Some(Binding::Stream(transport, route)) => {
                    snapshot.streams.insert(
                        (transport, address),
                        StreamListener {
                            gateway_uid: uid.clone(),
                            route: Arc::new(route.unwrap_or_default()),
                        },
                    );
                }
                Some(Binding::Passthrough(routes)) => {
                    let socket = snapshot.tls.entry(address).or_insert_with(|| {
                        Arc::new(TlsSocket {
                            gateway_uid: uid.clone(),
                            hosts: Default::default(),
                        })
                    });
                    Arc::make_mut(socket).hosts.insert(hostname(), routes);
                }
                Some(Binding::Http { tls, mut routes }) => {
                    let socket =
                        snapshot.sockets.entry(address).or_insert_with(|| Listener {
                            binding: HttpBinding {
                                address,
                                port: listener.port,
                                gateway_uid: uid.clone(),
                                gateway_namespace: gateway
                                    .namespace()
                                    .unwrap_or_default()
                                    .into(),
                                gateway: gateway.name_any().into(),
                                tls: tls.is_some(),
                            },
                            tls: vec![],
                            routes: Default::default(),
                        });
                    socket.tls.extend(tls);
                    routes.listener = listener.name.as_str().into();
                    routes.rank();
                    *socket.routes.entry(&hostname()) = routes;
                }
            }
        }
        snapshot.clusters = clusters.specs;
        snapshot.routes = clusters.routes;
        self.policies = policies.reports;
        // only an explicit opt-in lets trusted TCP peers supply connection identity.
        snapshot.proxy_protocol = gateway
            .annotations()
            .get("weiche.io/proxy-protocol")
            .is_some_and(|v| v == "true");
        for socket in snapshot.sockets.values_mut() {
            socket.order_certificates();
        }
        snapshot
    }

    /// check whether the gateway can own a proxy workload.
    pub fn eligible(&self) -> bool {
        self.rejection.is_none()
    }

    /// check that the gateway is eligible and has at least one accepted listener.
    pub fn accepted(&self) -> bool {
        self.eligible() && self.listeners.iter().any(|l| l.accepted)
    }

    /// check whether every serving worker has applied this configuration.
    pub fn programmed(&self) -> bool {
        matches!(self.programming, Programming::Published { ready: true, .. })
    }

    /// reserve supported listener ports even while a certificate or route is pending.
    pub fn ports(&self, http3: bool) -> Vec<(Transport, u16)> {
        let mut ports = BTreeSet::new();
        for listener in &self.gateway.spec.listeners {
            let transport = match listener.protocol.as_str() {
                "UDP" => Transport::Udp,
                "TCP" | "HTTP" | "HTTPS" | "TLS" => Transport::Tcp,
                _ => continue,
            };
            ports.insert((transport, listener.port));
            if http3 && listener.protocol == "HTTPS" {
                ports.insert((Transport::Udp, listener.port));
            }
        }
        ports.into_iter().collect()
    }
}
