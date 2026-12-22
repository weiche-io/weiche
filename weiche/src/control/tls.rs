//! resolve listener certificates and Service TLS policies against the current compilation inputs.
//! terminating HTTPS listeners use one kubernetes.io/tls Secret with tls.crt and tls.key.
//! cross-namespace references require a ReferenceGrant from the Secret namespace.
//! a BackendTLSPolicy selects a Service or named port, its SNI and peer identities, and either
//! one ConfigMap containing ca.crt or the process's system trust store.
use super::{
    super::proxy::{
        admission::Protocol,
        tls::{BackendTls, ServerTls, SubjectAltName},
    },
    Inputs,
    resolve::RefError,
};
use k8s_openapi::api::core::v1::Service;
use kube::{ResourceExt, runtime::reflector::ObjectRef};
use regex::Regex;
use rustls::pki_types::{CertificateDer, DnsName, pem::PemObject};
use std::{
    collections::HashMap,
    net::{Ipv4Addr, Ipv6Addr},
    sync::{Arc, LazyLock, OnceLock},
};
use weiche_gtwapi::v1::{
    backendtlspolicies::{
        BackendTlsPolicy, BackendTlsPolicyValidationSubjectAltNames as San,
        BackendTlsPolicyValidationSubjectAltNamesType as SanType,
    },
    gateways::{GatewayListeners, GatewayListenersTlsMode},
};

/// condition reason and message, safe to publish in resource status.
#[derive(Clone, Debug)]
pub struct TlsError {
    /// gateway API condition reason.
    pub reason: &'static str,
    /// description suitable for inclusion in status.
    pub message: String,
}

impl TlsError {
    /// construct a reportable TLS configuration error.
    fn new(reason: &'static str, message: impl Into<String>) -> Self {
        Self { reason, message: message.into() }
    }
}

/// identify listeners that forward the original TLS session without a certificate.
pub fn passthrough(listener: &GatewayListeners) -> bool {
    matches!(
        listener.tls.as_ref().and_then(|tls| tls.mode.as_ref()),
        Some(GatewayListenersTlsMode::Passthrough)
    )
}

/// validate listener settings and resolve the single core certificate reference.
pub fn listener_tls(
    inputs: &Inputs<'_>,
    namespace: &str,
    listener: &GatewayListeners,
) -> Result<Option<Arc<ServerTls>>, TlsError> {
    let invalid = |message| TlsError::new("InvalidCertificateRef", message);
    let fail = |reason, message| Err(TlsError::new(reason, message));
    let hostname = listener.hostname.as_deref().unwrap_or_default();
    let tls = match (listener.protocol.as_str(), &listener.tls) {
        ("TLS", Some(tls)) if passthrough(listener) => {
            if tls.options.as_ref().is_some_and(|options| !options.is_empty()) {
                return fail("UnsupportedValue", "unsupported passthrough TLS options");
            }
            // the gateway API ignores certificateRefs in passthrough mode.
            return Ok(None);
        }
        ("TLS", _) => {
            return fail("UnsupportedValue", "TLS listeners require passthrough mode");
        }
        ("TCP" | "UDP", None) if hostname.is_empty() => return Ok(None),
        ("TCP" | "UDP", _) => {
            return fail(
                "Invalid",
                "raw transport listeners require an empty hostname and no TLS configuration",
            );
        }
        ("HTTP", None) => return Ok(None),
        ("HTTPS", Some(tls)) => tls,
        ("HTTPS", None) => return Err(invalid("HTTPS requires a certificate reference")),
        ("HTTP", Some(_)) => return fail("Invalid", "HTTP does not accept TLS settings"),
        _ => return fail("UnsupportedProtocol", "unsupported gateway listener protocol"),
    };
    if matches!(tls.mode, Some(GatewayListenersTlsMode::Passthrough))
        || tls.options.as_ref().is_some_and(|options| !options.is_empty())
    {
        return fail("Invalid", "HTTPS requires TLS termination with default options");
    }
    let [reference] = tls.certificate_refs.as_deref().unwrap_or_default() else {
        return Err(invalid("HTTPS requires one TLS Secret reference"));
    };
    let group = reference.group.as_deref().unwrap_or("");
    let kind = reference.kind.as_deref().unwrap_or("Secret");
    let target = reference.namespace.as_deref().unwrap_or(namespace);
    if !group.is_empty() || kind != "Secret" {
        return Err(invalid("certificate reference must name a core Secret"));
    }
    if !inputs.permits(namespace, "Gateway", target, kind, &reference.name) {
        return fail(
            "RefNotPermitted",
            "certificate reference requires a ReferenceGrant in the Secret namespace",
        );
    }
    let secret = inputs
        .secrets
        .get(&ObjectRef::new(&reference.name).within(target))
        .filter(|s| {
            s.metadata.deletion_timestamp.is_none()
                && s.type_.as_deref() == Some("kubernetes.io/tls")
        })
        .ok_or_else(|| {
            invalid("referenced TLS Secret is missing or has the wrong type")
        })?;
    let field = |name: &str| Some(secret.data.as_ref()?.get(name)?.0.as_slice());
    let cert =
        field("tls.crt").ok_or_else(|| invalid("TLS Secret is missing tls.crt"))?;
    let key = field("tls.key").ok_or_else(|| invalid("TLS Secret is missing tls.key"))?;
    ServerTls::from_pem(hostname, cert, key)
        .map(|tls| Some(Arc::new(tls)))
        .map_err(|_| invalid("invalid certificate chain or mismatched private key"))
}

/// one result per BackendTLSPolicy for the Gateway's ancestor status.
pub type PolicyReports = HashMap<ObjectRef<BackendTlsPolicy>, Result<(), TlsError>>;

/// a missing section also invalidates ResolvedRefs, even on an unsupported multi-target
/// policy. a selected policy's result takes precedence over conflicts on other ports.
/// break ties by diagnostic so reordering targetRefs cannot change the message.
fn record(
    reports: &mut PolicyReports,
    key: ObjectRef<BackendTlsPolicy>,
    result: Result<(), TlsError>,
) {
    fn priority(result: &Result<(), TlsError>) -> (u8, &str, &str) {
        match result {
            Err(e) if e.reason == "TargetNotFound" => (0, e.reason, &e.message),
            Err(e) if e.reason == "Conflicted" => (3, e.reason, &e.message),
            Err(e) => (1, e.reason, &e.message),
            Ok(()) => (2, "", ""),
        }
    }
    if reports.get(&key).is_none_or(|old| priority(&result) < priority(old)) {
        reports.insert(key, result);
    }
}

/// decisions and prepared trust settings shared by all listeners on one Gateway.
#[derive(Default)]
pub struct Policies<'a> {
    /// results retained after the Gateway snapshot has been built.
    pub reports: PolicyReports,
    /// a Service port selects the same policy for HTTP and gRPC.
    selected:
        HashMap<(ObjectRef<Service>, Option<&'a str>), Option<&'a BackendTlsPolicy>>,
    /// the selected policy needs separate ALPN settings per upstream protocol.
    configs: HashMap<
        (ObjectRef<BackendTlsPolicy>, Protocol),
        Result<Arc<BackendTls>, TlsError>,
    >,
}

impl<'a> Policies<'a> {
    /// resolve each Service port once and fail closed on an invalid winning policy.
    pub fn backend(
        &mut self,
        inputs: &Inputs<'a>,
        namespace: &str,
        service: &Service,
        port: Option<&'a str>,
        protocol: Protocol,
    ) -> Result<Option<Arc<BackendTls>>, RefError> {
        let key = ObjectRef::from_obj(service);
        let Some(candidates) = inputs.tls_policies.get(&key) else { return Ok(None) };
        let selected = self.selected.entry((key, port)).or_insert_with(|| {
            select(candidates, namespace, service, port, &mut self.reports)
        });
        let Some(policy) = *selected else { return Ok(None) };
        let key = ObjectRef::from_obj(policy);
        let tls = self.configs.entry((key.clone(), protocol)).or_insert_with(|| {
            let tls = policy_tls(inputs, namespace, policy, protocol).map(Arc::new);
            record(
                &mut self.reports,
                key,
                tls.as_ref().map(|_| ()).map_err(Clone::clone),
            );
            tls
        });
        tls.clone().map(Some).map_err(|_| RefError::InvalidTlsPolicy)
    }
}

/// prefer a named port, then the oldest policy and lexical name in this namespace.
fn select<'a>(
    policies: &[&'a BackendTlsPolicy],
    namespace: &str,
    service: &Service,
    port: Option<&str>,
    reports: &mut PolicyReports,
) -> Option<&'a BackendTlsPolicy> {
    let name = service.name_any();
    let ports = service
        .spec
        .as_ref()
        .and_then(|spec| spec.ports.as_deref())
        .unwrap_or_default();
    let mut candidates = Vec::new();
    for &policy in policies {
        let mut exact = false;
        let mut general = false;
        // inspect every section even when an earlier target already matched.
        for target in policy.spec.target_refs.iter().filter(|target| {
            target.group.is_empty() && target.kind == "Service" && target.name == name
        }) {
            match target.section_name.as_deref() {
                None => general = true,
                Some(section) if Some(section) == port => exact = true,
                Some(section)
                    if !ports.iter().any(|p| p.name.as_deref() == Some(section)) =>
                {
                    let message =
                        format!("Service {namespace}/{name} has no port named {section}");
                    record(
                        reports,
                        ObjectRef::from_obj(policy),
                        Err(TlsError::new("TargetNotFound", message)),
                    );
                }
                Some(_) => {}
            }
        }
        if exact || general {
            candidates.push((!exact, policy));
        }
    }
    candidates.sort_unstable_by_key(|(general, p)| {
        (*general, &p.metadata.creation_timestamp, &p.metadata.name)
    });
    let ((_, policy), others) = candidates.split_first()?;
    for (_, other) in others {
        record(
            reports,
            ObjectRef::from_obj(*other),
            Err(TlsError::new(
                "Conflicted",
                "another policy takes precedence on this Service port",
            )),
        );
    }
    Some(policy)
}

/// check the RFC 3986 components of a URI identity without normalizing its bytes.
fn absolute_uri(value: &str) -> bool {
    // an absolute identity needs a scheme and a nonempty scheme-specific part.
    // percent escapes and the query and fragment delimiters are significant.
    static URI: LazyLock<Regex> = LazyLock::new(|| {
        let pchar = r"(?:[A-Za-z0-9._~!$&'()*+,;=:@-]|%[0-9A-Fa-f]{2})";
        let path = format!(r"(?:{pchar}|/)*");
        let query = format!(r"(?:{pchar}|[/?])*");
        Regex::new(&format!(
            r"\A[A-Za-z][A-Za-z0-9+.-]*:(?<part>(?://(?<authority>[^/?#]*))?{path}(?:\?{query})?(?:#{query})?)\z"
        )).expect("static URI grammar")
    });
    // gateway API requires a DNS name or IP address in hierarchical authorities.
    static AUTHORITY: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(concat!(
            r"\A(?:(?:[A-Za-z0-9._~!$&'()*+,;=:-]|%[0-9A-Fa-f]{2})*@)?",
            r"(?<host>[A-Za-z0-9.-]+|\[[0-9A-Fa-f:.]+\])(?::[0-9]*)?\z",
        ))
        .expect("static URI authority grammar")
    });
    let Some(uri) = URI.captures(value) else { return false };
    let Some(authority) = uri.name("authority") else {
        return !uri["part"].is_empty();
    };
    let Some(authority) = AUTHORITY.captures(authority.as_str()) else { return false };
    let host = &authority["host"];
    match host.strip_prefix('[').and_then(|h| h.strip_suffix(']')) {
        Some(ip) => ip.parse::<Ipv6Addr>().is_ok(),
        None => host.parse::<Ipv4Addr>().is_ok() || DnsName::try_from(host).is_ok(),
    }
}

/// resolve the tagged identity without allowing an invalid entry to widen trust.
fn subject_alt_name(san: &San) -> Result<SubjectAltName, TlsError> {
    // the CRD treats an empty unused member of this tagged union as absent.
    let hostname = san.hostname.as_deref().filter(|v| !v.is_empty());
    let uri = san.uri.as_deref().filter(|v| !v.is_empty());
    match (&san.r#type, hostname, uri) {
        (SanType::Hostname, Some(host), None) => {
            // the wildcard, when present, occupies a complete leftmost DNS label.
            let wildcard = host.strip_prefix("*.");
            let dns = DnsName::try_from(wildcard.unwrap_or(host))
                .map_err(|_| {
                    TlsError::new(
                        "Invalid",
                        "subjectAltNames hostname must be a DNS name",
                    )
                })?
                .to_owned();
            Ok(if wildcard.is_some() {
                SubjectAltName::Wildcard(dns)
            } else {
                SubjectAltName::Hostname(dns)
            })
        }
        (SanType::Uri, None, Some(uri)) => {
            // keep the validated spelling for exact URI SAN matching.
            if !absolute_uri(uri) {
                return Err(TlsError::new(
                    "Invalid",
                    "subjectAltNames URI must be absolute",
                ));
            }
            Ok(SubjectAltName::Uri(uri.to_owned()))
        }
        _ => Err(TlsError::new(
            "Invalid",
            "subjectAltNames must supply the value selected by type",
        )),
    }
}

/// construct a verifier only from the trust source selected by the policy.
fn policy_tls(
    inputs: &Inputs<'_>,
    namespace: &str,
    policy: &BackendTlsPolicy,
    protocol: Protocol,
) -> Result<BackendTls, TlsError> {
    let validation = &policy.spec.validation;
    // additional targets and implementation-specific options cannot be enforced.
    if policy.spec.target_refs.len() != 1
        || policy.spec.options.as_ref().is_some_and(|opts| !opts.is_empty())
    {
        return Err(TlsError::new(
            "Invalid",
            "supported policies have one Service target and default options",
        ));
    }
    let hostname = DnsName::try_from(validation.hostname.as_str()).map_err(|_| {
        TlsError::new("Invalid", "validation.hostname must be a DNS hostname")
    })?;
    // a supplied list must authorize at least one identity. an empty list must
    // not silently grant access using the SNI hostname.
    let names: Arc<[_]> = match validation.subject_alt_names.as_deref() {
        None => Arc::default(),
        Some([]) => return Err(TlsError::new("Invalid", "subjectAltNames is empty")),
        Some(names) => names.iter().map(subject_alt_name).collect::<Result<_, _>>()?,
    };
    let refs = validation.ca_certificate_refs.as_deref().unwrap_or_default();
    match (refs, validation.well_known_ca_certificates.as_deref().unwrap_or("")) {
        ([reference], "") => {
            if !reference.group.is_empty() || reference.kind != "ConfigMap" {
                return Err(TlsError::new(
                    "InvalidKind",
                    format!("CA reference {} must be a core ConfigMap", reference.name),
                ));
            }
            let invalid = |why: &str| {
                TlsError::new(
                    "InvalidCACertificateRef",
                    format!("ConfigMap {namespace}/{}: {why}", reference.name),
                )
            };
            let map = inputs
                .config_maps
                .get(&ObjectRef::new(&reference.name).within(namespace))
                .filter(|map| map.metadata.deletion_timestamp.is_none())
                .ok_or_else(|| invalid("not found"))?;
            let pem = map
                .data
                .as_ref()
                .and_then(|data| data.get("ca.crt"))
                .map(String::as_bytes)
                .or_else(|| {
                    map.binary_data
                        .as_ref()?
                        .get("ca.crt")
                        .map(|value| value.0.as_slice())
                })
                .ok_or_else(|| invalid("ca.crt is missing"))?;
            let roots = CertificateDer::pem_slice_iter(pem)
                .collect::<Result<Vec<_>, _>>()
                .map_err(|_| invalid("malformed PEM"))?;
            BackendTls::new(hostname, &roots, protocol, names)
                .map_err(|e| invalid(&e.to_string()))
        }
        ([], "System") => {
            /// system trust anchors shared by policies that request system validation.
            static ROOTS: OnceLock<Vec<CertificateDer<'static>>> = OnceLock::new();
            let roots =
                ROOTS.get_or_init(|| rustls_native_certs::load_native_certs().certs);
            BackendTls::new(hostname, roots, protocol, names)
                .map_err(|e| TlsError::new("Invalid", e.to_string()))
        }
        _ => Err(TlsError::new(
            "Invalid",
            "choose one CA ConfigMap or wellKnownCACertificates: System",
        )),
    }
}
