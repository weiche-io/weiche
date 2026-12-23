//! exercise real HTTP peers on a single Stellio worker, without a Kubernetes cluster.
use asyncband::shutdown;
use bytes::Bytes;
use http::{Request, StatusCode, Version, header};
use http_body_util::BodyExt;
use std::{
    io,
    net::{Ipv6Addr, SocketAddr},
    time::{Duration, Instant},
};
use stellio::{
    Runtime,
    net::{TcpListener, TcpStream},
    time::timeout,
};
use weiche_http::{
    Client, Deadlines, Dispatch, Exchange, Origin, PoolConfig, Protocol, RequestBody,
    Server, Service, io::Io,
};

const LIMIT: Duration = Duration::from_secs(5);

fn run(test: impl Future<Output = ()>) {
    let mut runtime = Runtime::builder()
        .capacity(1)
        .prefer(stellio::Driver::Splice)
        .build()
        .unwrap();
    runtime
        .block_on(async { timeout(LIMIT, test).await.expect("stalled HTTP peer") })
        .unwrap();
}

fn listen() -> TcpListener {
    TcpListener::bind((Ipv6Addr::LOCALHOST, 0).into()).unwrap()
}

fn client() -> Client<()> {
    Client::new(PoolConfig {
        max_connections: 1.try_into().unwrap(),
        max_streams: 2,
        max_headers: 64,
        max_buffer: 16384,
        connect_timeout: LIMIT,
        idle_timeout: LIMIT,
        upload_drain: LIMIT,
    })
}

fn connect(client: &Client<()>, address: SocketAddr, protocol: Protocol) {
    client.reconcile(&[()].into(), |_| {
        Origin::new(address, protocol, move || async move {
            Ok(Io::plain(TcpStream::connect(address).await?))
        })
    });
}

fn post(client: &Client<()>, protocol: Protocol, bytes: Bytes) -> Dispatch {
    let request = match protocol {
        Protocol::Http1 => Request::post("/").header(header::HOST, "localhost"),
        Protocol::Http2 => Request::post("http://localhost/").version(Version::HTTP_2),
    };
    client.dispatch(request.body(bytes.into()).unwrap(), None, false)
}

fn budget() -> Deadlines {
    Deadlines::new(Instant::now(), Default::default())
}

struct Echo(Option<tokio::sync::Barrier>);

impl Service for Echo {
    async fn call(
        &self,
        _: SocketAddr,
        request: Request<RequestBody>,
    ) -> io::Result<(Exchange, impl FnOnce())> {
        if let Some(barrier) = &self.0 {
            // require both streams to be open before consuming either body.
            barrier.wait().await;
        }
        let bytes = request.into_body().collect().await?.to_bytes();
        Ok((Exchange::local(StatusCode::OK, bytes), || {}))
    }
}

/// accept exactly once. a second dial instead of reuse cannot complete this test.
async fn serve_one(listener: &TcpListener, protocol: Protocol, service: &impl Service) {
    let (socket, peer) = listener.accept().await.unwrap();
    let (_stop, guard) = shutdown::new();
    let guard = guard.into_watch();
    let server = Server::new(64, 16384, 2, LIMIT, LIMIT, LIMIT);
    let first = Instant::now() + LIMIT;
    let io = Io::plain(socket);
    match protocol {
        Protocol::Http1 => server.serve_http1(io, service, peer, &guard, first).await,
        Protocol::Http2 => server.serve_http2(io, service, peer, &guard, first).await,
    }
    .unwrap();
}

async fn echo(client: &Client<()>, protocol: Protocol, bytes: Bytes) {
    let dispatch = post(client, protocol, bytes.clone());
    let (result, _) = client.send(&(), dispatch, budget(), false).await;
    let response = result.unwrap().response;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.into_body().collect().await.unwrap().to_bytes(), bytes);
}

#[test]
fn http1_reuses_a_connection_after_consuming_the_body() {
    run(async {
        let listener = listen();
        let client = client();
        connect(&client, listener.local_addr().unwrap(), Protocol::Http1);
        let service = Echo(None);
        tokio::select! {
            _ = serve_one(&listener, Protocol::Http1, &service) => panic!("unexpected close"),
            _ = async {
                echo(&client, Protocol::Http1, Bytes::from_static(b"first")).await;
                echo(&client, Protocol::Http1, Bytes::from_static(b"second")).await;
            } => {}
        }
    });
}

#[test]
fn http2_multiplexes_bodies_larger_than_the_flow_control_window() {
    run(async {
        let listener = listen();
        let client = client();
        connect(&client, listener.local_addr().unwrap(), Protocol::Http2);
        let service = Echo(Some(tokio::sync::Barrier::new(2)));
        tokio::select! {
            _ = serve_one(&listener, Protocol::Http2, &service) => panic!("unexpected close"),
            _ = async {
                // both streams need repeated WINDOW_UPDATEs in each direction.
                futures::join!(
                    echo(&client, Protocol::Http2, Bytes::from(vec![1; 512 * 1024])),
                    echo(&client, Protocol::Http2, Bytes::from(vec![2; 512 * 1024])),
                );
            } => {}
        }
    });
}
