//! apply the gateway's TCP and TLS settings when the HTTP pool needs a socket.
use super::super::{
    admission::{EndpointKey, Protocol},
    config::TcpConfig,
    net::tcp,
};
use anyhow::ensure;
use rustls::pki_types::ServerName;
use weiche_http::{
    Origin,
    io::{Io, TlsIo},
};

/// retain the full endpoint identity for future dials in this generation.
pub fn origin(key: &EndpointKey, tcp: TcpConfig) -> Origin {
    let key = key.clone();
    Origin::new(key.address, key.protocol, move || {
        let key = key.clone();
        async move { open(&key, &tcp).await }
    })
}

/// open TCP and negotiate backend TLS when configured.
async fn open(endpoint: &EndpointKey, tcp: &TcpConfig) -> anyhow::Result<Io> {
    let stream = tcp::connect(endpoint.address, tcp).await?;
    let Some(tls) = &endpoint.tls else { return Ok(Io::plain(stream)) };
    let name = ServerName::DnsName(tls.hostname.clone());
    let stream = TlsIo::connect(stream, name, tls.config()).await?;
    // the HTTP/2 client sends its preface immediately and requires h2 on TLS connections.
    ensure!(
        endpoint.protocol != Protocol::Http2 || stream.negotiated_alpn() == Some(b"h2"),
        "backend did not negotiate h2"
    );
    Ok(Io::tls(stream))
}
