//! upstream HTTP client handshakes and connections on the owning Stellio runtime.
use super::super::super::log;
use super::{
    super::{
        super::ir::Protocol,
        admission::EndpointKey,
        config::TcpConfig,
        http::RequestBody,
        io::{Io, TlsIo},
        net::tcp,
    },
    deadline::TimedBody,
    pool::{ConnectionPool, Endpoint},
};
use anyhow::ensure;
use bytes::Bytes;
use futures::TryFutureExt;
use h2::client as http2;
use hyper::client::conn::http1;
use hyper_util::rt::TokioIo;
use rustls::pki_types::ServerName;
use std::{future::poll_fn, pin::Pin, task::Poll};
use stellio as runtime;

/// request sender paired with its worker-local connection driver.
pub struct Connected<S = http1::SendRequest<TimedBody<RequestBody>>> {
    /// client handle for dispatching requests.
    pub sender: S,
    /// cancelling a lease also cancels its driver on the owning runtime.
    _driver: runtime::Task<()>,
}

impl ConnectionPool {
    /// perform an HTTP/1 handshake with upgrade support.
    pub async fn connect(&self, endpoint: &EndpointKey) -> anyhow::Result<Connected> {
        let (sender, connection) = http1::Builder::new()
            .max_buf_size(self.max_buffer)
            .handshake(open(endpoint, &self.tcp).await?)
            .await?;
        let address = endpoint.address;
        let driver = connection.with_upgrades().unwrap_or_else(move |error| {
            log!(
                debug,
                "upstream connection ended",
                address = address.to_string(),
                error = error.to_string()
            );
        });
        Ok(Connected { sender, _driver: runtime::spawn(driver) })
    }

    /// wait for peer SETTINGS before handing out the first stream reservation.
    pub async fn connect_http2(
        &self,
        endpoint: &Endpoint,
    ) -> anyhow::Result<Connected<http2::SendRequest<Bytes>>> {
        let io = open(&endpoint.key, &self.tcp).await?;
        let (sender, mut connection) = http2::Builder::new()
            .enable_push(false)
            .initial_max_send_streams(0)
            .max_send_buffer_size(self.max_buffer)
            .max_header_list_size(self.max_buffer as u32)
            .handshake(TokioIo::new(io))
            .await?;
        // h2 permits queueing requests beyond the peer limit. retain the
        // request in admission instead so its deadline can still cancel it.
        poll_fn(|cx| {
            if let Poll::Ready(result) = Pin::new(&mut connection).poll(cx) {
                result?;
                return Poll::Ready(Err(anyhow::anyhow!(
                    "backend closed during HTTP/2 handshake"
                )));
            }
            if sender.current_max_send_streams() > 0 {
                Poll::Ready(Ok(()))
            } else {
                Poll::Pending
            }
        })
        .await?;
        let budget = endpoint.budget.clone();
        let address = endpoint.key.address;
        let mut limit = sender.current_max_send_streams();
        let driver = poll_fn(move |cx| {
            let result = Pin::new(&mut connection).poll(cx);
            let updated = connection.max_concurrent_send_streams();
            // a SETTINGS increase can unblock a waiter without ending a stream.
            if result.is_ready() || limit != updated {
                limit = updated;
                budget.changed.notify_waiters();
            }
            result
        })
        .unwrap_or_else(move |error| {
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
