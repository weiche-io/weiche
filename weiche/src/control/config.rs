//! read platform installation settings for gateway proxy workloads.
use super::CONTROLLER_NAME;
use anyhow::{Context, ensure};
use k8s_openapi::api::core::v1::PodTemplateSpec;
use serde::{Deserialize, Deserializer, Serialize, de::Error};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs::File,
    net::IpAddr,
    num::NonZeroU16,
};

/// declare each setting's accepted spellings together with its wire representation.
macro_rules! setting {
    ($($(#[$doc:meta])* $name:ident {
        $($variant:ident = $wire:literal $(| $alias:literal)?),+
    })+) => { $(
        $(#[$doc])*
        #[derive(Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
        #[serde(try_from = "String")]
        pub enum $name {
            $(#[doc = concat!("use the `", $wire, "` setting.")]
              $variant),+
        }
        impl TryFrom<String> for $name {
            /// error returned for an unknown setting.
            type Error = &'static str;
            /// accept only a string spelling of this setting.
            fn try_from(raw: String) -> Result<Self, Self::Error> {
                match raw.as_str() {
                    $($wire $(| $alias)? => Ok(Self::$variant),)+
                    _ => Err(concat!("unsupported ", stringify!($name))),
                }
            }
        }
        impl $name {
            /// return the spelling expected by the proxy or Kubernetes API.
            pub fn as_str(self) -> &'static str {
                match self { $(Self::$variant => $wire),+ }
            }
        }
    )+ };
}

setting! {
    /// exposure of a gateway Service.
    ServiceType {
        ClusterIP = "ClusterIP" | "",
        LoadBalancer = "LoadBalancer", NodePort = "NodePort"
    }
    /// stack allocation policy for a gateway Service.
    #[expect(clippy::enum_variant_names, reason = "use the Kubernetes policy names")]
    IpFamilyPolicy {
        SingleStack = "SingleStack", PreferDualStack = "PreferDualStack",
        RequireDualStack = "RequireDualStack"
    }
    /// address family allocated to a gateway Service.
    IpFamily { IPv4 = "IPv4", IPv6 = "IPv6" }
    /// scope of externally received Service traffic.
    ExternalTrafficPolicy { Cluster = "Cluster", Local = "Local" }
}

/// accept null, an omitted setting or Helm's empty string for an optional override.
fn optional<'de, T: TryFrom<String>, D: Deserializer<'de>>(
    d: D,
) -> Result<Option<T>, D::Error>
where
    T::Error: std::fmt::Display,
{
    Option::<String>::deserialize(d)?
        .filter(|s| !s.is_empty())
        .map(T::try_from)
        .transpose()
        .map_err(D::Error::custom)
}

/// keep the serde schema and its installation defaults in the same field declarations.
macro_rules! defaults {
    (#[doc = $doc:literal] $name:ident {
        $($(#[$attr:meta])* $field:ident: $ty:ty = $value:expr),+ $(,)?
    }) => {
        #[doc = $doc]
        #[derive(Deserialize)]
        #[serde(default, rename_all = "camelCase")]
        pub struct $name {
            $($(#[$attr])* pub $field: $ty,)+
        }
        impl Default for $name {
            /// use the platform defaults for omitted fields.
            fn default() -> Self {
                Self { $($field: $value,)+ }
            }
        }
    };
}

/// service address policy used by both the controller and the proxy.
#[derive(Clone, Deserialize, Serialize)]
#[serde(default, rename_all = "camelCase")]
pub struct ServiceAddresses {
    /// gateway Service type (`ClusterIP`, `LoadBalancer`, or `NodePort`).
    #[serde(rename = "type")]
    pub typ: ServiceType,
    /// gateway IP family policy (`SingleStack`, `PreferDualStack`, or `RequireDualStack`).
    pub ip_family_policy: IpFamilyPolicy,
    /// optional ordered IP families (`IPv4`, `IPv6`).
    pub ip_families: Vec<IpFamily>,
}

impl Default for ServiceAddresses {
    /// use a ClusterIP Service with Kubernetes-selected address families.
    fn default() -> Self {
        Self {
            typ: ServiceType::ClusterIP,
            ip_family_policy: IpFamilyPolicy::PreferDualStack,
            ip_families: Vec::new(),
        }
    }
}

defaults! {
    /// platform networking defaults for provisioned Gateway Services.
    ServiceSettings {
        /// address policy kept flat in the installation settings file.
        #[serde(flatten)]
        addresses: ServiceAddresses = ServiceAddresses::default(),
        /// optional external traffic policy (`Cluster` or `Local`) for LoadBalancer or NodePort.
        #[serde(deserialize_with = "optional")]
        external_traffic_policy: Option<ExternalTrafficPolicy> = None,
        /// default annotations merged onto every Gateway Service.
        annotations: BTreeMap<String, String> = BTreeMap::new(),
    }
}

defaults! {
    /// optional platform configuration shared by the controller and proxy workloads.
    Installation {
        /// release instance name used to isolate multi-release workloads.
        release: String = "weiche".into(),
        /// the only gateway class managed by this installation.
        gateway_class_name: String = "weiche".into(),
        /// gateway class controller name matched by this controller.
        controller_name: String = CONTROLLER_NAME.into(),
        /// coordination Lease name used for leader election.
        lease_name: String = "weiche-controller".into(),
        /// provisioner RoleBinding and ClusterRole name checked by proxies.
        provisioner_binding: String = "weiche-gateway-provisioner".into(),
        /// installation ClusterRoleBinding whose subjects may watch gateway configuration.
        proxy_reader_binding: String = "weiche-proxy-readers".into(),
        /// networking defaults for every Gateway Service.
        service: ServiceSettings = ServiceSettings::default(),
        /// opt-in downstream HTTP/3 configuration for this installation.
        http3: bool = false,
    }
}

/// installation policy supplied by the platform, outside of tenant-writable Gateway specs.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Settings {
    /// platform defaults accepted alongside the required workload settings.
    #[serde(flatten)]
    pub installation: Installation,
    /// local IP address bound by proxy listeners.
    pub bind_address: IpAddr,
    /// advertised HTTP/3 port when different from the listener port.
    pub http3_port: Option<NonZeroU16>,
    /// port for dual-stack proxy metrics when enabled.
    pub metrics_port: Option<NonZeroU16>,
    /// namespaces authorized to host Gateway proxy workloads.
    pub namespaces: BTreeSet<String>,
    /// native pod template rendered by the platform chart.
    pub pod_template: PodTemplateSpec,
    /// desired proxy Deployment replica count.
    pub replicas: i32,
}

impl Settings {
    /// read and validate platform installation settings from `/etc/weiche/proxy.json`.
    pub fn load() -> anyhow::Result<Self> {
        let settings: Self =
            serde_json::from_reader(File::open("/etc/weiche/proxy.json")?)?;
        let installation = &settings.installation;
        let service = &installation.service;
        // a broken platform setting would affect every gateway managed by this controller.
        ensure!(
            !installation.release.is_empty()
                && !installation.gateway_class_name.is_empty()
                && !installation.controller_name.is_empty()
                && !installation.lease_name.is_empty()
                && !installation.provisioner_binding.is_empty()
                && !installation.proxy_reader_binding.is_empty()
                && !settings.namespaces.is_empty()
                && settings.replicas >= 0,
            "invalid proxy installation settings"
        );
        let families = service.addresses.ip_families.as_slice();
        // a Service can request each family once, in primary-first order.
        ensure!(
            families.len() <= 1 || matches!(families, [a, b] if a != b),
            "invalid gateway service ipFamilies"
        );
        // dual-stack Services can leave the secondary family to Kubernetes.
        ensure!(
            service.addresses.ip_family_policy != IpFamilyPolicy::SingleStack
                || families.len() <= 1,
            "gateway service ipFamilies conflicts with ipFamilyPolicy"
        );
        // the provisioned ClusterIP Service has no externally facing address for this policy.
        ensure!(
            service.external_traffic_policy.is_none()
                || service.addresses.typ != ServiceType::ClusterIP,
            "invalid gateway service externalTrafficPolicy"
        );
        Ok(settings)
    }
}

/// startup configuration placed on each Gateway's proxy pod by the controller.
#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ProxySettings {
    /// name of the Gateway in the proxy pod's namespace.
    pub gateway_name: String,
    /// identity of the Gateway that owns this workload.
    pub gateway_uid: String,
    /// the gateway class managed by this installation.
    pub gateway_class_name: String,
    /// expected controller name of the gateway class.
    pub controller_name: String,
    /// provisioner RoleBinding checked when serving the Gateway.
    pub provisioner_binding: String,
    /// local bind address for the Gateway's listeners.
    pub bind_address: IpAddr,
    /// desired Service address policy for validating static Gateway addresses.
    pub service: ServiceAddresses,
    /// whether HTTPS listeners also serve HTTP/3.
    pub http3: bool,
    /// externally advertised HTTP/3 port override.
    pub http3_port: Option<NonZeroU16>,
    /// port for dual-stack proxy metrics when enabled.
    pub metrics_port: Option<NonZeroU16>,
}

impl ProxySettings {
    /// read the configuration projected from the controller-owned pod annotation.
    pub fn load() -> anyhow::Result<Self> {
        let file = File::open("/etc/weiche/proxy.json")
            .context("open proxy startup settings")?;
        serde_json::from_reader(file).context("decode proxy startup settings")
    }
}
