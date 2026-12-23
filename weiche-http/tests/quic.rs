//! exercise the HTTP/3 session independently of the gateway's UDP steering.
use bytes::{Buf, Bytes};
use http::{Request, StatusCode, Version};
use http_body_util::BodyExt;
use quinn::{
    Endpoint,
    crypto::rustls::{QuicClientConfig, QuicServerConfig},
};
use rustls::{ClientConfig, RootCertStore, ServerConfig, pki_types::PrivatePkcs8KeyDer};
use std::{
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
    endpoint.set_default_client_config(quinn::ClientConfig::new(Arc::new(
        QuicClientConfig::try_from(client)?,
    )));
    Ok((Endpoint::server(server, address)?, endpoint))
}

struct Echo;

impl Service for Echo {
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

#[tokio::test(flavor = "current_thread")]
async fn empty_data_does_not_end_an_http3_upload() -> anyhow::Result<()> {
    let (server, client) = endpoints()?;
    let limit = Duration::from_secs(5);
    let serve = async {
        let connection = server.accept().await.unwrap().await?;
        Session::new(connection, 16384)
            .await?
            .serve(&Echo, Trace::default(), std::future::pending(), limit)
            .await;
        anyhow::bail!("HTTP/3 session closed before reply")
    };
    let request = async {
        let conn = client.connect(server.local_addr()?, "localhost")?.await?;
        let (mut driver, mut sender) =
            h3::client::new(h3_quinn::Connection::new(conn)).await?;
        let transfer = async {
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
        };
        tokio::select! {
            result = transfer => result,
            error = driver.wait_idle() => Err(error.into()),
        }
    };
    tokio::select! {
        result = serve => result,
        result = tokio::time::timeout(limit, request) => result?,
    }
}
