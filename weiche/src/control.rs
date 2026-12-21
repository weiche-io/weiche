//! maintain Kubernetes watches and their live resource caches.
mod authority;
mod compile;
mod config;
mod filters;
mod hub;
mod manifest;
mod provision;
mod reconcile;
mod resolve;
mod service;
mod status;
mod tls;

use super::log;
pub use compile::{Compiled, compile};
pub use config::ProxySettings;
pub use manifest::requested_addresses;
pub use reconcile::run;
pub use resolve::ResolveError;
pub use service::Plan;

use futures::{
    StreamExt,
    stream::{BoxStream, select_all},
};
use k8s_openapi::api::{
    core::v1::{ConfigMap, Namespace, Secret, Service},
    discovery::v1::EndpointSlice,
};
use kube::{
    Api, Client, Resource, ResourceExt,
    runtime::{
        WatchStreamExt,
        reflector::{self, ObjectRef, Store},
        watcher,
    },
};
use serde::de::DeserializeOwned;
use std::{fmt::Debug, future::ready};
use tokio::sync::watch;
use weiche_gtwapi::v1::{
    backendtlspolicies::BackendTlsPolicy, gatewayclasses::GatewayClass,
    gateways::Gateway, grpcroutes::GrpcRoute, httproutes::HttpRoute,
    referencegrants::ReferenceGrant, tcproutes::TcpRoute, tlsroutes::TlsRoute,
    udproutes::UdpRoute,
};

/// controller identity in every GatewayClass managed by weiche.
pub const CONTROLLER_NAME: &str = "weiche.io/gateway-controller";

/// register each watched kind once for both reflector setup and initial readiness.
macro_rules! stores {
    ($(#[doc = $doc:literal] $field:ident: $kind:ty $(=> $selector:literal)?),+ $(,)?) => {
        /// live, eventually consistent snapshots maintained by the reflectors.
        #[derive(Clone)]
        pub struct GatewayStores {
            /// gateways in scope for this controller or proxy.
            pub gateways: Store<Gateway>,
            $(#[doc = $doc] pub $field: Store<$kind>,)+
        }

        impl GatewayStores {
            /// wait for every reflector to publish its initial list.
            pub async fn wait_until_ready(&self) -> anyhow::Result<()> {
                tokio::try_join!(self.gateways.wait_until_ready(), $(self.$field.wait_until_ready()),+)?;
                Ok(())
            }
        }

        impl GatewayWatch {
            /// watch one gateway for a proxy or all gateways for the controller.
            pub fn new(client: Client, gateway: Option<(&str, &str)>) -> Self {
                let mut watches = Vec::new();
                let config = watcher::Config::default();
                let gateways = match gateway {
                    Some((namespace, name)) => cache(
                        Api::namespaced(client.clone(), namespace),
                        config.fields(&format!("metadata.name={name}")), &mut watches,
                    ),
                    None => cache(Api::all(client.clone()), config, &mut watches),
                };
                let stores = GatewayStores {
                    gateways,
                    $($field: cache(Api::all(client.clone()),
                        watcher::Config::default()$(.fields($selector))?, &mut watches),)+
                };
                Self { stores, watches }
            }
        }
    };
}

stores! {
    /// gateway classes used to identify owned gateways.
    gateway_classes: GatewayClass,
    /// watched routes for HTTP and HTTPS listeners.
    http_routes: HttpRoute,
    /// watched gRPC routes available for listener attachment.
    grpc_routes: GrpcRoute,
    /// watched routes for TCP listeners.
    tcp_routes: TcpRoute,
    /// watched routes for TLS listeners.
    tls_routes: TlsRoute,
    /// watched routes for UDP listeners.
    udp_routes: UdpRoute,
    /// certificate chains and keys for terminating TLS.
    secrets: Secret => "type=kubernetes.io/tls",
    /// namespace labels used by listener selectors.
    namespaces: Namespace,
    /// permissions for references into another namespace.
    grants: ReferenceGrant,
    /// certificate authorities referenced by backend policies.
    config_maps: ConfigMap,
    /// authentication policies attached to backend Services.
    tls_policies: BackendTlsPolicy,
    /// backend Services and their declared ports.
    services: Service,
    /// addresses and ports of ready backends.
    endpoint_slices: EndpointSlice,
}

/// maintains resource caches shared by controller and proxy reconciliation.
/// uses reflectors directly because these watches have no per-object reconcile.
pub struct GatewayWatch {
    /// resource stores shared with the compiler.
    stores: GatewayStores,
    /// watch streams that update the stores.
    watches: Vec<BoxStream<'static, ()>>,
}
impl GatewayWatch {
    /// clone the read handles for reconciliation.
    pub fn stores(&self) -> GatewayStores {
        self.stores.clone()
    }

    /// notify the compiler after a reflector commits an update to a visible store.
    pub async fn run(self, changes: watch::Sender<()>) {
        log!(info, "starting kubernetes resource watches");
        select_all(self.watches)
            .for_each(|()| {
                changes.send_replace(());
                ready(())
            })
            .await;
        log!(info, "kubernetes resource watches stopped");
    }
}

/// watch one resource type and signal after applying changes.
fn cache<K>(
    api: Api<K>,
    config: watcher::Config,
    watches: &mut Vec<BoxStream<'static, ()>>,
) -> Store<K>
where
    K: Resource<DynamicType = ()>
        + Clone
        + Debug
        + DeserializeOwned
        + Send
        + Sync
        + 'static,
{
    let (reader, writer) = reflector::store();
    let stream = reflector::reflector(writer, watcher::watcher(api, config))
        .default_backoff()
        .filter_map(|result| {
            ready(match result {
                Ok(
                    watcher::Event::Apply(resource) | watcher::Event::Delete(resource),
                ) => {
                    log!(
                        debug,
                        "observed resource change",
                        kind = K::kind(&()),
                        namespace = resource.namespace().unwrap_or_default(),
                        name = resource.name_any()
                    );
                    Some(())
                }
                Ok(watcher::Event::InitDone) => Some(()),
                Ok(watcher::Event::Init | watcher::Event::InitApply(_)) => None,
                Err(error) => {
                    log!(
                        error,
                        "kubernetes resource watch failed",
                        kind = K::kind(&()),
                        error = error.to_string()
                    );
                    None
                }
            })
        })
        .boxed();
    watches.push(stream);
    reader
}

impl GatewayStores {
    /// check whether the gateway references a live class that weiche can serve.
    pub fn manages(&self, gateway: &Gateway) -> bool {
        gateway.metadata.deletion_timestamp.is_none()
            && self
                .gateway_classes
                .get(&ObjectRef::new(&gateway.spec.gateway_class_name))
                .is_some_and(|class| {
                    class.spec.controller_name == CONTROLLER_NAME
                        && class.spec.parameters_ref.is_none()
                        && class.metadata.deletion_timestamp.is_none()
                })
    }

    /// authorize a core resource reference using grants in the target namespace.
    pub fn permits(
        &self,
        from: &str,
        source_kind: &str,
        target: &str,
        kind: &str,
        name: &str,
    ) -> bool {
        from == target
            || self.grants.state().iter().any(|grant| {
                grant.metadata.namespace.as_deref() == Some(target)
                    && grant.metadata.deletion_timestamp.is_none()
                    && grant.spec.from.iter().any(|r| {
                        r.group == "gateway.networking.k8s.io"
                            && r.kind == source_kind
                            && r.namespace == from
                    })
                    && grant.spec.to.iter().any(|r| {
                        r.group.is_empty()
                            && r.kind == kind
                            && r.name.as_deref().is_none_or(|n| n == name)
                    })
            })
    }
}
