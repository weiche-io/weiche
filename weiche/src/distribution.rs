//! one authenticated stream per proxy. snapshots travel downstream, versions upstream.
use super::{proxy::config::GatewaySnapshot, traffic::Config};
use anyhow::{Context, ensure};
use ring::digest::{SHA256, digest};
use rustls::{
    ClientConfig, RootCertStore,
    pki_types::{CertificateDer, PrivatePkcs8KeyDer, ServerName},
};
use serde::{Deserialize, Serialize};
use std::{fs, net::SocketAddr, sync::Arc, time::Duration};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt},
    net::TcpStream,
    time::timeout,
};
use tokio_rustls::{TlsConnector, client::TlsStream};

/// a distinct protocol name prevents interpreting an incompatible frame format.
pub const ALPN: &[u8] = b"weiche/3";
/// server name verified against the private root even when dialing a pod IP.
pub const SERVER: &str = "controller.weiche";
/// control listener advertised with the leader pod address.
pub const PORT: u16 = 9443;
/// projected key containing the entire client identity.
pub const IDENTITY: &str = "identity.v1";
/// separate control identities from tenant TLS Secrets.
pub const SECRET: &str = "weiche.io/identity";
/// keep idle streams live without resending the routing table.
pub const HEARTBEAT: Duration = Duration::from_secs(10);
/// bound a stalled peer to three heartbeat intervals.
const TIMEOUT: Duration = Duration::from_secs(30);
/// maximum encoded routing table accepted by a proxy.
pub const MAX_SNAPSHOT: usize = 64 * 1024 * 1024;
/// sent only for a revoked gateway, never for a transient disconnect.
pub const REVOKED: &[u8] = b"withdraw";

/// one atomic projection of the leader address, trust root and gateway client identity.
#[derive(Serialize, Deserialize)]
pub struct Identity {
    /// gateway UID assigned by the controller.
    pub gateway: String,
    /// current leader socket.
    pub address: SocketAddr,
    /// issuing CA certificate in DER format.
    pub root: Vec<u8>,
    /// gateway client certificate in DER format.
    pub certificate: Vec<u8>,
    /// client signing key in PKCS#8 format.
    pub key: Vec<u8>,
}

impl Identity {
    /// read the complete projected file on each reconnect, including after election.
    pub async fn connect(uid: &str) -> anyhow::Result<TlsStream<TcpStream>> {
        let bytes = fs::read("/etc/weiche-control/identity.v1")?;
        let id: Self =
            rmp_serde::from_slice(&bytes).context("decode proxy credentials")?;
        // a mis-mounted credential must never connect a pod to a different gateway.
        ensure!(id.gateway == uid, "control identity belongs to another gateway");
        let mut roots = RootCertStore::empty();
        roots.add(CertificateDer::from(id.root))?;
        let mut tls = ClientConfig::builder_with_provider(
            rustls::crypto::aws_lc_rs::default_provider().into(),
        )
        .with_protocol_versions(&[&rustls::version::TLS13])?
        .with_root_certificates(roots)
        .with_client_auth_cert(
            vec![id.certificate.into()],
            PrivatePkcs8KeyDer::from(id.key).into(),
        )?;
        tls.alpn_protocols = vec![ALPN.to_vec()];
        let socket = TcpStream::connect(id.address).await?;
        let stream = TlsConnector::from(Arc::new(tls))
            .connect(ServerName::try_from(SERVER)?, socket)
            .await?;
        // both peers must agree on the snapshot framing before any payload is sent.
        ensure!(
            stream.get_ref().1.alpn_protocol() == Some(ALPN),
            "control protocol mismatch"
        );
        Ok(stream)
    }
}

/// only the controller interprets Gateway API objects and annotations.
#[derive(Serialize, Deserialize)]
pub struct Snapshot {
    /// resolved forwarding and TLS configuration.
    pub gateway: GatewaySnapshot,
    /// listener identity retained through route-only updates.
    pub listeners: String,
    /// optional timing policy for this gateway.
    pub capture: Option<Config>,
}

impl Snapshot {
    /// encode the agreed field order without repeating keys for every rule.
    pub fn encode(&self) -> anyhow::Result<Vec<u8>> {
        let payload = rmp_serde::to_vec(self)?;
        // refuse a configuration that would exceed the proxy's frame budget.
        ensure!(payload.len() <= MAX_SNAPSHOT, "gateway snapshot too large");
        Ok(payload)
    }
}

/// read a complete length-prefixed frame within one heartbeat deadline.
pub async fn read(
    reader: &mut (impl AsyncRead + Unpin),
    limit: usize,
) -> anyhow::Result<Vec<u8>> {
    timeout(TIMEOUT, async {
        let len = reader.read_u32().await? as usize;
        // bound allocations before reading from a remote peer.
        ensure!(len <= limit, "oversized control frame");
        let mut payload = vec![0; len];
        reader.read_exact(&mut payload).await?;
        Ok(payload)
    })
    .await?
}

/// empty frames are heartbeats downstream and pending readiness upstream.
pub async fn write(
    writer: &mut (impl AsyncWrite + Unpin),
    bytes: &[u8],
) -> anyhow::Result<()> {
    timeout(TIMEOUT, async {
        writer.write_u32(u32::try_from(bytes.len())?).await?;
        writer.write_all(bytes).await?;
        writer.flush().await?;
        Ok(())
    })
    .await?
}

impl GatewaySnapshot {
    /// hash only gateway-owned listener bindings, certificates and reserved hostnames.
    pub fn listener_version(&self) -> anyhow::Result<String> {
        let sockets: Vec<_> = self
            .sockets
            .values()
            .map(|s| (&s.binding, &s.tls, s.routes.names().collect::<Vec<_>>()))
            .collect();
        let streams: Vec<_> = self
            .streams
            .iter()
            .map(|(key, s)| (key, s.gateway_uid.as_str()))
            .collect();
        let tls: Vec<_> = self
            .tls
            .iter()
            .map(|(addr, t)| {
                let hosts: Vec<_> = t.hosts.keys().map(String::as_str).collect();
                (addr, t.gateway_uid.as_str(), hosts)
            })
            .collect();
        let bytes = rmp_serde::to_vec(&(&sockets, &streams, &tls))?;
        Ok(version(&bytes))
    }
}

/// a content digest survives controller restarts and is comparable across pods.
pub fn version(payload: &[u8]) -> String {
    digest(&SHA256, payload)
        .as_ref()
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}
