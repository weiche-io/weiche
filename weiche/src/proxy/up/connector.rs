//! upstream HTTP client handshakes and connections on the owning Stellio runtime.
use super::super::super::log;
use super::{
    super::{
        admission::{EndpointKey, Protocol},
        config::TcpConfig,
        http::h2,
        io::{Io, TlsIo},
        net::tcp,
    },
    pool::{ConnectionPool, Endpoint},
};
use anyhow::ensure;
use futures::TryFutureExt;
use rustls::pki_types::ServerName;
use stellio as runtime;

/// request sender paired with its worker-local connection driver.
pub struct Connected {
    /// client handle for dispatching requests.
    pub sender: h2::Client,
    /// cancelling a lease also cancels its driver on the owning runtime.
    _driver: runtime::Task<()>,
}

impl ConnectionPool {
    /// keep the first request out of the codec until the peer advertises capacity.
    pub async fn connect_http2(&self, endpoint: &Endpoint) -> anyhow::Result<Connected> {
        let io = open(&endpoint.key, &self.tcp).await?;
        let owner = endpoint.weak.clone();
        let address = endpoint.key.address;
        let (sender, driver) = h2::connect(io, self.max_buffer, move || {
            if let Some(endpoint) = owner.upgrade() {
                endpoint.http2.borrow_mut().retain(|c| !c.closed());
                endpoint.refresh();
                endpoint.changed.notify_waiters();
            }
        })
        .await?;
        let driver = driver.unwrap_or_else(move |error| {
            log!(
                debug,
                "upstream HTTP/2 connection ended",
                address = address.to_string(),
                error = error.to_string()
            );
        });
        Ok(Connected { sender, _driver: runtime::spawn(driver) })
    }
}

/// open TCP and negotiate backend TLS when configured.
pub async fn open(endpoint: &EndpointKey, tcp: &TcpConfig) -> anyhow::Result<Io> {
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
