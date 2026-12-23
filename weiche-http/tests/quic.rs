//! exercise the HTTP/3 session independently of the gateway's UDP steering.
use bytes::{Buf, Bytes};
use h3::error::{Code, StreamError};
use http::{Request, StatusCode, Version};
use http_body_util::BodyExt;
use quinn::{
    Endpoint,
    crypto::rustls::{QuicClientConfig, QuicServerConfig},
};
use rustls::{ClientConfig, RootCertStore, ServerConfig, pki_types::PrivatePkcs8KeyDer};
use std::{
    cell::Cell,
    io,
    net::{Ipv6Addr, SocketAddr},
    sync::Arc,
    time::Duration,
};
use weiche_http::{Exchange, RequestBody, Service, Trace, h3::Session};

/// negotiate h3 with an ephemeral loopback identity trusted only by this test.
fn endpoints() -> anyhow::Result<(Endpoint, Endpoint)> {
    let identity = rcgen::generate_simple_self_signed(vec!["localhost".to_owned()])?;
    let key = PrivatePkcs8KeyDer::from(identity.signing_key.serialize_der());
    let mut roots = RootCertStore::empty();
    roots.add(identity.cert.der().clone())?;
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let mut server = ServerConfig::builder_with_provider(provider.clone())
        .with_protocol_versions(&[&rustls::version::TLS13])?
        .with_no_client_auth()
        .with_single_cert(vec![identity.cert.into()], key.into())?;
    server.alpn_protocols = vec![b"h3".to_vec()];
    let mut client = ClientConfig::builder_with_provider(provider)
        .with_protocol_versions(&[&rustls::version::TLS13])?
        .with_root_certificates(roots)
        .with_no_client_auth();
    client.alpn_protocols = server.alpn_protocols.clone();
    let address = (Ipv6Addr::LOCALHOST, 0).into();
    let server =
        quinn::ServerConfig::with_crypto(Arc::new(QuicServerConfig::try_from(server)?));
    let mut endpoint = Endpoint::client(address)?;
    // force a large response through multiple rounds of QUIC stream credit.
    let mut transport = quinn::TransportConfig::default();
    transport.stream_receive_window(16384u32.into());
    let mut client =
        quinn::ClientConfig::new(Arc::new(QuicClientConfig::try_from(client)?));
    client.transport_config(Arc::new(transport));
    endpoint.set_default_client_config(client);
    Ok((Endpoint::server(server, address)?, endpoint))
}

#[derive(Default)]
struct Echo {
    rejected: Cell<usize>,
}

impl Service for Echo {
    fn invalid_request(&self, _: SocketAddr, request: &Request<()>) {
        assert_eq!(request.uri().path(), "/invalid");
        self.rejected.set(self.rejected.get() + 1);
    }

    async fn call(
        &self,
        _: SocketAddr,
        request: Request<RequestBody>,
    ) -> io::Result<(Exchange, impl FnOnce())> {
        assert_eq!(request.version(), Version::HTTP_3);
        let bytes = request.into_body().collect().await?.to_bytes();
        Ok((Exchange::local(StatusCode::OK, bytes), || {}))
    }
}

async fn session(
    service: &impl Service,
    transfer: impl AsyncFnOnce(
        h3::client::SendRequest<h3_quinn::OpenStreams, Bytes>,
    ) -> anyhow::Result<()>,
) -> anyhow::Result<()> {
    let (server, client) = endpoints()?;
    let limit = Duration::from_secs(5);
    let serve = async {
        let connection = server.accept().await.unwrap().await?;
        Session::new(connection, 16384)
            .await?
            .serve(service, Trace::default(), std::future::pending(), limit)
            .await;
        anyhow::bail!("HTTP/3 session closed before reply")
    };
    let request = async {
        let conn = client.connect(server.local_addr()?, "localhost")?.await?;
        let (mut driver, sender) =
            h3::client::new(h3_quinn::Connection::new(conn)).await?;
        tokio::select! {
            result = transfer(sender) => result,
            error = driver.wait_idle() => Err(error.into()),
        }
    };
    tokio::select! {
        result = serve => result,
        result = tokio::time::timeout(limit, request) => result?,
    }
}

#[tokio::test(flavor = "current_thread")]
async fn empty_data_does_not_end_an_http3_upload() -> anyhow::Result<()> {
    session(&Echo::default(), async |mut sender| {
        let request = Request::post("https://localhost/")
            .header("content-length", "4")
            .body(())?;
        let mut stream = sender.send_request(request).await?;
        stream.send_data(Bytes::from_static(b"ab")).await?;
        stream.send_data(Bytes::new()).await?;
        stream.send_data(Bytes::from_static(b"cd")).await?;
        stream.finish().await?;
        assert_eq!(stream.recv_response().await?.status(), StatusCode::OK);
        let mut body = Vec::new();
        while let Some(mut data) = stream.recv_data().await? {
            body.extend_from_slice(&data.copy_to_bytes(data.remaining()));
        }
        assert_eq!(body, b"abcd");
        Ok::<_, anyhow::Error>(())
    })
    .await
}

#[tokio::test(flavor = "current_thread")]
async fn malformed_http3_length_resets_only_its_stream() -> anyhow::Result<()> {
    let service = Echo::default();
    session(&service, async |mut sender| {
        let request = Request::post("https://localhost/invalid")
            .header("content-length", "invalid")
            .body(())?;
        let mut stream = sender.send_request(request).await?;
        // RFC 9114 §4.1.2 requires a stream error for a malformed message.
        assert!(matches!(
            stream.recv_response().await,
            Err(StreamError::RemoteTerminate { code: Code::H3_MESSAGE_ERROR, .. })
        ));
        assert_eq!(service.rejected.get(), 1);
        let request = Request::get("https://localhost/").body(())?;
        let mut stream = sender.send_request(request).await?;
        stream.finish().await?;
        assert_eq!(stream.recv_response().await?.status(), StatusCode::OK);
        Ok(())
    })
    .await
}

#[derive(Default)]
struct Stall {
    started: tokio::sync::Notify,
    cancelled: tokio::sync::Notify,
}

impl Service for Stall {
    async fn call(
        &self,
        _: SocketAddr,
        request: Request<RequestBody>,
    ) -> io::Result<(Exchange, impl FnOnce())> {
        let stall = request.uri().path() == "/stall";
        request.into_body().collect().await?;
        if stall {
            let _guard =
                std::mem::DropGuard::new(&self.cancelled, |notify| notify.notify_one());
            self.started.notify_one();
            std::future::pending::<()>().await;
        }
        Ok((Exchange::local(StatusCode::OK, "fine"), || {}))
    }
}

#[tokio::test(flavor = "current_thread")]
async fn http3_stop_sending_cancels_routing_after_request_fin() -> anyhow::Result<()> {
    let service = Stall::default();
    session(&service, async |mut sender| {
        let mut first = sender
            .send_request(Request::get("https://localhost/stall").body(())?)
            .await?;
        first.finish().await?;
        service.started.notified().await;
        first.stop_sending(Code::H3_REQUEST_CANCELLED);
        let mut other = sender
            .send_request(Request::get("https://localhost/").body(())?)
            .await?;
        other.finish().await?;
        assert_eq!(other.recv_response().await?.status(), StatusCode::OK);
        // the session timeout bounds this wait while the connection stays open.
        service.cancelled.notified().await;
        Ok(())
    })
    .await
}

/// the completion callback also witnesses cancellation when it is dropped unused.
#[derive(Default)]
struct Large {
    cancelled: tokio::sync::Notify,
    delivered: Cell<usize>,
}

impl Service for Large {
    async fn call(
        &self,
        _: SocketAddr,
        _: Request<RequestBody>,
    ) -> io::Result<(Exchange, impl FnOnce())> {
        let guard = std::mem::DropGuard::new(&self.cancelled, |event| event.notify_one());
        let data = (0..512 * 1024).map(|n| n as u8).collect::<Vec<_>>();
        Ok((Exchange::local(StatusCode::OK, data), move || {
            std::mem::DropGuard::dismiss(guard);
            self.delivered.set(self.delivered.get() + 1);
        }))
    }
}

#[tokio::test(flavor = "current_thread")]
async fn http3_cancels_a_blocked_write_and_delivers_the_next_stream() -> anyhow::Result<()>
{
    let service = Large::default();
    session(&service, async |mut sender| {
        let mut blocked = sender
            .send_request(Request::get("https://localhost/blocked").body(())?)
            .await?;
        blocked.finish().await?;
        // the body cannot fit the peer's stream window until the client reads.
        assert_eq!(blocked.recv_response().await?.status(), StatusCode::OK);
        blocked.stop_sending(Code::H3_REQUEST_CANCELLED);
        service.cancelled.notified().await;
        assert_eq!(service.delivered.get(), 0);

        let mut next = sender
            .send_request(Request::get("https://localhost/next").body(())?)
            .await?;
        next.finish().await?;
        assert_eq!(next.recv_response().await?.status(), StatusCode::OK);
        let mut received = Vec::new();
        while let Some(mut data) = next.recv_data().await? {
            received.extend_from_slice(&data.copy_to_bytes(data.remaining()));
        }
        // a short write must preserve the frame cursor across credit updates.
        assert_eq!(received.len(), 512 * 1024);
        assert!(received.iter().enumerate().all(|(i, &byte)| byte == i as u8));
        assert_eq!(service.delivered.get(), 1);
        Ok(())
    })
    .await
}
