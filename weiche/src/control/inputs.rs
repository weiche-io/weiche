//! immutable lookup tables borrowed from one reconciliation's resources.
use super::{
    BackendTlsPolicy, ConfigMap, EndpointSlice, Gateway, GatewayClass, GrpcRoute,
    HttpRoute, Namespace, ObjectRef, ReferenceGrant, Resource, Resources, Secret,
    Service, TcpRoute, TlsRoute, UdpRoute,
};
use std::{collections::HashMap, sync::Arc};
use weiche_gtwapi::v1::{
    grpcroutes::GrpcRouteParentRefs, httproutes::HttpRouteParentRefs,
    tcproutes::TcpRouteParentRefs, tlsroutes::TlsRouteParentRefs,
    udproutes::UdpRouteParentRefs,
};

type ByName<'a, K> = HashMap<ObjectRef<K>, &'a K>;
type ByGateway<'a, R, P> = HashMap<ObjectRef<Gateway>, Vec<(&'a R, usize, &'a P)>>;
type ByService<'a, K> = HashMap<ObjectRef<Service>, Vec<&'a K>>;

pub struct Inputs<'a> {
    pub gateway_classes: ByName<'a, GatewayClass>,
    pub http_routes: ByGateway<'a, HttpRoute, HttpRouteParentRefs>,
    pub grpc_routes: ByGateway<'a, GrpcRoute, GrpcRouteParentRefs>,
    pub tcp_routes: ByGateway<'a, TcpRoute, TcpRouteParentRefs>,
    pub tls_routes: ByGateway<'a, TlsRoute, TlsRouteParentRefs>,
    pub udp_routes: ByGateway<'a, UdpRoute, UdpRouteParentRefs>,
    pub secrets: ByName<'a, Secret>,
    pub namespaces: ByName<'a, Namespace>,
    pub grants: HashMap<&'a str, Vec<&'a ReferenceGrant>>,
    pub config_maps: ByName<'a, ConfigMap>,
    pub tls_policies: ByService<'a, BackendTlsPolicy>,
    pub services: ByName<'a, Service>,
    pub endpoint_slices: ByService<'a, EndpointSlice>,
}

fn by_name<K: Resource<DynamicType = ()>>(objects: &[Arc<K>]) -> ByName<'_, K> {
    objects
        .iter()
        .map(|k| (ObjectRef::from_obj(k.as_ref()), k.as_ref()))
        .collect()
}

/// break creation time ties by namespace and name before indexing parents.
fn oldest_first<R: Resource>(routes: &[Arc<R>]) -> Vec<&R> {
    let mut routes: Vec<_> = routes.iter().map(Arc::as_ref).collect();
    routes.sort_by_key(|r| {
        let m = r.meta();
        (&m.creation_timestamp, &m.namespace, &m.name)
    });
    routes
}

impl<'a> Inputs<'a> {
    pub fn new(resources: &'a Resources) -> Self {
        /// retain every Gateway parent, including separate section and port references.
        macro_rules! parents {
            ($field:ident) => {{
                let mut index = ByGateway::new();
                for route in oldest_first(&resources.$field) {
                    let source = route.metadata.namespace.as_deref().unwrap_or_default();
                    for (position, p) in
                        route.spec.parent_refs.iter().flatten().enumerate()
                    {
                        if p.group
                            .as_deref()
                            .is_none_or(|g| g == "gateway.networking.k8s.io")
                            && p.kind.as_deref().is_none_or(|k| k == "Gateway")
                        {
                            let ns = p.namespace.as_deref().unwrap_or(source);
                            let key = ObjectRef::new(&p.name).within(ns);
                            index.entry(key).or_default().push((route, position, p));
                        }
                    }
                }
                index
            }};
        }
        let mut grants = HashMap::<_, Vec<_>>::new();
        for grant in &resources.grants {
            if let Some(ns) = grant.metadata.namespace.as_deref()
                && grant.metadata.deletion_timestamp.is_none()
            {
                grants.entry(ns).or_default().push(grant.as_ref());
            }
        }
        let mut endpoint_slices = ByService::new();
        for slice in &resources.endpoint_slices {
            let metadata = &slice.metadata;
            if let Some(ns) = metadata.namespace.as_deref()
                && let Some(name) = metadata
                    .labels
                    .as_ref()
                    .and_then(|l| l.get("kubernetes.io/service-name"))
                && metadata.deletion_timestamp.is_none()
                && matches!(slice.address_type.as_str(), "IPv4" | "IPv6")
            {
                let key = ObjectRef::new(name).within(ns);
                endpoint_slices.entry(key).or_default().push(slice.as_ref());
            }
        }
        let mut tls_policies = ByService::new();
        for policy in &resources.tls_policies {
            let Some(ns) = policy.metadata.namespace.as_deref() else { continue };
            if policy.metadata.deletion_timestamp.is_some() {
                continue;
            }
            for target in &policy.spec.target_refs {
                if target.group.is_empty() && target.kind == "Service" {
                    let key = ObjectRef::new(&target.name).within(ns);
                    let policies = tls_policies.entry(key).or_default();
                    // a policy can name several ports of the same Service.
                    if !policies.last().is_some_and(|&p| std::ptr::eq(p, policy.as_ref()))
                    {
                        policies.push(policy.as_ref());
                    }
                }
            }
        }
        Self {
            gateway_classes: by_name(&resources.gateway_classes),
            http_routes: parents!(http_routes),
            grpc_routes: parents!(grpc_routes),
            tcp_routes: parents!(tcp_routes),
            tls_routes: parents!(tls_routes),
            udp_routes: parents!(udp_routes),
            secrets: by_name(&resources.secrets),
            namespaces: by_name(&resources.namespaces),
            grants,
            config_maps: by_name(&resources.config_maps),
            services: by_name(&resources.services),
            tls_policies,
            endpoint_slices,
        }
    }
}
