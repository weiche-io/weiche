//! ephemeral credentials scoped to one elected writer.
use super::super::distribution::{ALPN, Identity, SERVER};
use rcgen::{
    BasicConstraints, CertificateParams, CertifiedIssuer, DnType,
    ExtendedKeyUsagePurpose, IsCa, KeyPair, KeyUsagePurpose,
};
use rustls::{
    RootCertStore, ServerConfig, pki_types::PrivatePkcs8KeyDer,
    server::WebPkiClientVerifier,
};
use std::{net::SocketAddr, sync::Arc};
use time::{Duration, OffsetDateTime};
use tokio_rustls::TlsAcceptor;

/// the signing key never leaves the elected controller.
pub struct Authority(CertifiedIssuer<'static, KeyPair>);

/// backdate for small differences between node clocks and renew before expiry.
fn parameters(name: &str) -> anyhow::Result<CertificateParams> {
    let mut params = CertificateParams::new(Vec::new())?;
    params.distinguished_name.push(DnType::CommonName, name);
    params.use_authority_key_identifier_extension = true;
    params.key_usages = vec![KeyUsagePurpose::DigitalSignature];
    let now = OffsetDateTime::now_utc();
    params.not_before = now - Duration::minutes(5);
    params.not_after = now + Duration::days(1);
    Ok(params)
}

impl Authority {
    /// require client certificates under this private root and only negotiate TLS 1.3.
    pub fn new() -> anyhow::Result<(Self, TlsAcceptor)> {
        let mut ca = parameters("weiche controller authority")?;
        ca.is_ca = IsCa::Ca(BasicConstraints::Constrained(0));
        ca.key_usages = vec![KeyUsagePurpose::KeyCertSign];
        let issuer = CertifiedIssuer::self_signed(ca, KeyPair::generate()?)?;
        let mut roots = RootCertStore::empty();
        roots.add(issuer.der().clone())?;
        let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
        let verifier = WebPkiClientVerifier::builder_with_provider(
            Arc::new(roots),
            provider.clone(),
        )
        .build()?;
        let mut params = parameters(SERVER)?;
        params.subject_alt_names = vec![rcgen::SanType::DnsName(SERVER.try_into()?)];
        params.extended_key_usages = vec![ExtendedKeyUsagePurpose::ServerAuth];
        let key = KeyPair::generate()?;
        let cert = params.signed_by(&key, &issuer)?;
        let mut tls = ServerConfig::builder_with_provider(provider)
            .with_protocol_versions(&[&rustls::version::TLS13])?
            .with_client_cert_verifier(verifier)
            .with_single_cert(
                vec![cert.der().clone()],
                PrivatePkcs8KeyDer::from(key.serialize_der()).into(),
            )?;
        tls.alpn_protocols = vec![ALPN.to_vec()];
        Ok((Self(issuer), TlsAcceptor::from(Arc::new(tls))))
    }

    /// client-only leaf, matched byte for byte to the registered gateway on admission.
    pub fn issue(&self, address: SocketAddr, uid: &str) -> anyhow::Result<Identity> {
        let mut params = parameters(uid)?;
        params.extended_key_usages = vec![ExtendedKeyUsagePurpose::ClientAuth];
        let key = KeyPair::generate()?;
        let cert = params.signed_by(&key, &self.0)?;
        Ok(Identity {
            gateway: uid.to_owned(),
            address,
            root: self.0.der().to_vec(),
            certificate: cert.der().to_vec(),
            key: key.serialize_der(),
        })
    }
}
