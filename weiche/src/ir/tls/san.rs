//! verify the backend's certificate chain and one of its configured leaf identities.
use compio::tls::rustls::{
    CertificateError, DigitallySignedStruct, Error, OtherError, RootCertStore,
    SignatureScheme,
    client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier},
    crypto::{WebPkiSupportedAlgorithms, verify_tls12_signature, verify_tls13_signature},
    pki_types::{CertificateDer, DnsName, ServerName, UnixTime},
};
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use webpki::{EndEntityCert, KeyUsage};

/// encode DNS names as strings while retaining their parsed type across handshakes.
pub mod dns {
    use super::DnsName;
    use serde::{Deserialize, Deserializer, Serializer, de::Error};

    /// keep the original string representation on the snapshot wire.
    pub fn serialize<S: Serializer>(name: &DnsName<'_>, s: S) -> Result<S::Ok, S::Error> {
        s.serialize_str(name.as_ref())
    }

    /// reconstruct the DNS identity from a snapshot.
    pub fn deserialize<'de, D: Deserializer<'de>>(
        d: D,
    ) -> Result<DnsName<'static>, D::Error> {
        DnsName::try_from(String::deserialize(d)?).map_err(D::Error::custom)
    }
}

/// leaf identities accepted independently of the hostname sent in SNI.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum SubjectAltName {
    /// a reference DNS name, including certificates with a valid wildcard SAN.
    Hostname(#[serde(with = "dns")] DnsName<'static>),
    /// a policy wildcard authorizes a single DNS label under the suffix.
    Wildcard(#[serde(with = "dns")] DnsName<'static>),
    /// exact URI identity, including its scheme and path.
    Uri(String),
}

impl SubjectAltName {
    /// tag names in the pool fingerprint so changing the SAN type retires connections.
    pub fn fingerprint(&self) -> [&[u8]; 2] {
        match self {
            Self::Hostname(name) => [b"dns", name.as_ref().as_bytes()],
            Self::Wildcard(suffix) => [b"wildcard", suffix.as_ref().as_bytes()],
            Self::Uri(uri) => [b"uri", uri.as_bytes()],
        }
    }

    /// match only SANs of the requested type on the authenticated end entity.
    fn matches(&self, leaf: &EndEntityCert<'_>) -> bool {
        match self {
            Self::Hostname(name) => leaf
                .verify_is_valid_for_subject_name(&ServerName::DnsName(name.borrow()))
                .is_ok(),
            Self::Wildcard(suffix) => leaf.valid_dns_names().any(|name| {
                // a wildcard must occupy a whole label and cannot cross a dot.
                name.split_once('.').is_some_and(|(_, domain)| {
                    domain.eq_ignore_ascii_case(suffix.as_ref())
                })
            }),
            Self::Uri(uri) => leaf.valid_uri_names().any(|presented| presented == uri),
        }
    }
}

/// use the configured roots and provider with an explicit set of reference identities.
#[derive(Debug)]
pub struct Verifier {
    /// trust anchors selected by the policy.
    pub roots: RootCertStore,
    /// algorithms for chain and handshake signature verification.
    pub algorithms: WebPkiSupportedAlgorithms,
    /// any one of these SANs authenticates the backend.
    pub names: Arc<[SubjectAltName]>,
}

impl ServerCertVerifier for Verifier {
    /// authenticate server usage, validity and chain before checking the leaf SANs.
    fn verify_server_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        intermediates: &[CertificateDer<'_>],
        _sni: &ServerName<'_>,
        _ocsp: &[u8],
        now: UnixTime,
    ) -> Result<ServerCertVerified, Error> {
        let leaf = EndEntityCert::try_from(end_entity)
            .map_err(|_| CertificateError::BadEncoding)?;
        leaf.verify_for_usage(
            self.algorithms.all,
            &self.roots.roots,
            intermediates,
            now,
            KeyUsage::server_auth(),
            None,
            None,
        )
        .map_err(|error| CertificateError::Other(OtherError(Arc::new(error))))?;
        // an explicit list replaces the SNI identity, even when the SNI would match.
        if self.names.iter().any(|name| name.matches(&leaf)) {
            Ok(ServerCertVerified::assertion())
        } else {
            Err(CertificateError::NotValidForName.into())
        }
    }

    /// verify proof of private key possession during a TLS 1.2 handshake.
    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, Error> {
        verify_tls12_signature(message, cert, dss, &self.algorithms)
    }

    /// verify proof of private key possession during a TLS 1.3 handshake.
    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, Error> {
        verify_tls13_signature(message, cert, dss, &self.algorithms)
    }

    /// advertise the same algorithms used to check handshake signatures.
    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.algorithms.supported_schemes()
    }
}
