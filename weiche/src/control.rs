//! maintain Kubernetes watches and their live resource caches.
mod authority;
mod compile;
mod config;
mod filters;
mod hub;
mod inputs;
mod manifest;
mod provision;
mod reconcile;
mod resolve;
mod service;
mod status;
mod tls;

use super::log;
pub use config::ProxySettings;
use inputs::Inputs;
pub use reconcile::run;
pub use resolve::ResolveError;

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
    core::PartialObjectMeta,
    runtime::{
        WatchStreamExt,
        reflector::{self, ObjectRef, Store},
        watcher,
    },
};
use serde::de::DeserializeOwned;
use std::{fmt::Debug, future::ready, sync::Arc};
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
            $(#[doc = $doc] pub $field: Store<$kind>,)+
        }

        /// same object versions for every compiler lookup and optimistic status patch.
        pub struct Resources {
            $(#[doc = $doc] pub $field: Vec<Arc<$kind>>,)+
        }

        impl GatewayStores {
            /// capture without yielding to the reflector task or retaining store locks.
            pub fn snapshot(&self) -> Resources {
                Resources { $($field: self.$field.state(),)+ }
            }

            /// wait for every reflector to publish its initial list.
            pub async fn wait_until_ready(&self) -> anyhow::Result<()> {
                tokio::try_join!($(self.$field.wait_until_ready()),+)?;
                Ok(())
            }
        }

        impl GatewayWatch {
            /// only controllers subscribe to Kubernetes configuration resources.
            pub fn new(client: Client) -> Self {
                let mut watches = Vec::new();
                let stores = GatewayStores {
                    $($field: cache(Api::all(client.clone()),
                        watcher::Config::default()$(.fields($selector))?, &mut watches),)+
                };
                Self { stores, watches }
            }
        }
    };
}

stores! {
    /// gateways considered for this installation.
    gateways: Gateway,
    /// retirement markers without the client credentials.
    identities: PartialObjectMeta<Secret> => "type=weiche.io/identity",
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

/// maintains the live resource caches used at the beginning of each pass.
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
    let (reader, mut writer) = reflector::store::<K>();
    let previous = reader.clone();
    let gateway_api = K::group(&()) == Gateway::group(&());
    let stream = watcher::watcher(api, config)
        .default_backoff()
        .filter_map(move |result| {
            // Gateway API status writes advance resourceVersion without changing
            // the compiler inputs. Service status still drives address discovery.
            let status_only = if gateway_api
                && let Ok(watcher::Event::Apply(g)) = &result
                && let Some(old) = previous.get(&ObjectRef::from_obj(g))
            {
                let (a, b) = (old.meta(), g.meta());
                a.uid == b.uid
                    && b.generation.is_some()
                    && a.generation == b.generation
                    && a.annotations == b.annotations
                    && a.labels == b.labels
                    && a.deletion_timestamp == b.deletion_timestamp
                    && a.deletion_grace_period_seconds == b.deletion_grace_period_seconds
                    && a.finalizers == b.finalizers
                    && a.owner_references == b.owner_references
            } else {
                false
            };
            if let Ok(event) = &result {
                writer.apply_watcher_event(event);
            }
            if status_only {
                return ready(None);
            }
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

impl Inputs<'_> {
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
            || self.grants.get(target).into_iter().flatten().any(|grant| {
                grant.spec.from.iter().any(|r| {
                    r.group == "gateway.networking.k8s.io"
                        && r.kind == source_kind
                        && r.namespace == from
                }) && grant.spec.to.iter().any(|r| {
                    r.group.is_empty()
                        && r.kind == kind
                        && r.name.as_deref().is_none_or(|n| n == name)
                })
            })
    }
}
