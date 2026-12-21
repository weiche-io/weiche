//! keep the controller's trust root and leaf keys in its memory-backed pod volume.
use super::super::distribution::{ALPN, Identity, SERVER};
use anyhow::ensure;
use rcgen::{
    BasicConstraints, CertificateParams, DnType, ExtendedKeyUsagePurpose, IsCa, Issuer,
    KeyPair, KeyUsagePurpose,
};
use rustls::{
    RootCertStore, ServerConfig, pki_types::PrivatePkcs8KeyDer,
    server::WebPkiClientVerifier,
};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use std::{
    collections::BTreeSet,
    fs,
    io::{self, Write},
    net::SocketAddr,
    os::unix::fs::OpenOptionsExt,
    path::Path,
    sync::Arc,
};
use tokio_rustls::TlsAcceptor;

/// only the controller mounts this emptyDir.
const DIRECTORY: &str = "/run/weiche";
/// distinguish client keys from the pod's own credentials.
const CLIENT: &str = "gateway-";

/// the signing key never leaves the controller pod.
pub struct Authority {
    issuer: Issuer<'static, KeyPair>,
    root: Vec<u8>,
    /// require a client certificate under this pod's root.
    pub acceptor: TlsAcceptor,
}

/// preserve the original signed DER as well as its PKCS#8 key across restarts.
#[derive(Serialize, Deserialize)]
struct Credential {
    certificate: Vec<u8>,
    key: Vec<u8>,
}

/// the controller has one writer. publish a complete file before using a new key.
fn load<T: Serialize + DeserializeOwned>(
    name: &str,
    generate: impl FnOnce() -> anyhow::Result<T>,
) -> anyhow::Result<T> {
    let path = Path::new(DIRECTORY).join(name);
    match fs::read(&path) {
        Ok(bytes) => return Ok(rmp_serde::from_slice(&bytes)?),
        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
        Err(error) => return Err(error.into()),
    }
    let value = generate()?;
    let tmp = Path::new(DIRECTORY).join(".pending");
    let mut file = fs::File::options()
        .write(true)
        .create(true)
        .truncate(true)
        .mode(0o600)
        .open(&tmp)?;
    file.write_all(&rmp_serde::to_vec(&value)?)?;
    fs::rename(tmp, path)?;
    Ok(value)
}

/// use the library's long validity window. the pod and gateway lifetimes bound trust.
fn parameters(name: &str) -> CertificateParams {
    let mut params = CertificateParams::default();
    params.distinguished_name.push(DnType::CommonName, name);
    params.use_authority_key_identifier_extension = true;
    params.key_usages = vec![KeyUsagePurpose::DigitalSignature];
    params
}

impl Credential {
    /// sign a fresh leaf with a distinct key for each role and gateway.
    fn sign(params: CertificateParams, issuer: &Issuer<KeyPair>) -> anyhow::Result<Self> {
        let key = KeyPair::generate()?;
        let cert = params.signed_by(&key, issuer)?;
        Ok(Self {
            certificate: cert.der().to_vec(),
            key: key.serialize_der(),
        })
    }
}

impl Authority {
    /// load both controller credentials before entering the election.
    pub fn load() -> anyhow::Result<Self> {
        let mut ca = parameters("weiche controller authority");
        ca.is_ca = IsCa::Ca(BasicConstraints::Constrained(0));
        ca.key_usages = vec![KeyUsagePurpose::KeyCertSign];
        let (root, server): (Credential, Credential) = load("controller", || {
            let key = KeyPair::generate()?;
            let root = Credential {
                certificate: ca.self_signed(&key)?.der().to_vec(),
                key: key.serialize_der(),
            };
            let mut params = parameters(SERVER);
            params.subject_alt_names = vec![rcgen::SanType::DnsName(SERVER.try_into()?)];
            params.extended_key_usages = vec![ExtendedKeyUsagePurpose::ServerAuth];
            let server = Credential::sign(params, &Issuer::from_params(&ca, key))?;
            Ok((root, server))
        })?;
        let issuer = Issuer::new(ca, KeyPair::try_from(root.key.as_slice())?);
        let mut roots = RootCertStore::empty();
        roots.add(root.certificate.clone().into())?;
        let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
        let verifier = WebPkiClientVerifier::builder_with_provider(
            Arc::new(roots),
            provider.clone(),
        )
        .build()?;
        let mut tls = ServerConfig::builder_with_provider(provider)
            .with_protocol_versions(&[&rustls::version::TLS13])?
            .with_client_cert_verifier(verifier)
            .with_single_cert(
                vec![server.certificate.into()],
                PrivatePkcs8KeyDer::from(server.key).into(),
            )?;
        tls.alpn_protocols = vec![ALPN.to_vec()];
        Ok(Self {
            issuer,
            root: root.certificate,
            acceptor: TlsAcceptor::from(Arc::new(tls)),
        })
    }

    /// restore a gateway's original leaf without trusting tenant-writable Secrets.
    pub fn identity(&self, address: SocketAddr, uid: &str) -> anyhow::Result<Identity> {
        // a gateway UID from the API must stay inside the pod credential directory.
        ensure!(!uid.contains('/'), "invalid gateway UID");
        let client = load(&format!("{CLIENT}{uid}"), || {
            let mut params = parameters(uid);
            params.extended_key_usages = vec![ExtendedKeyUsagePurpose::ClientAuth];
            Credential::sign(params, &self.issuer)
        })?;
        Ok(Identity {
            gateway: uid.to_owned(),
            address,
            root: self.root.clone(),
            certificate: client.certificate,
            key: client.key,
        })
    }

    /// forget retired identities even if a gateway disappeared between terms.
    pub fn retain(&self, active: &BTreeSet<String>) -> io::Result<()> {
        for entry in fs::read_dir(DIRECTORY)? {
            let entry = entry?;
            if let Some(uid) = entry.file_name().to_string_lossy().strip_prefix(CLIENT)
                && !active.contains(uid)
            {
                fs::remove_file(entry.path())?;
            }
        }
        Ok(())
    }
}
