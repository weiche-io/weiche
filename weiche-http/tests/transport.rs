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

/// supply just the downstream head. the caller controls when the body becomes readable.
async fn pending_upload() -> (TcpStream, Request<RequestBody>) {
    let listener = listen();
    let source = TcpStream::connect(listener.local_addr().unwrap()).await.unwrap();
    let (socket, _) = listener.accept().await.unwrap();
    source
        .write_all(b"POST / HTTP/1.1\r\nHost: localhost\r\nContent-Length: 4\r\n\r\n")
        .await
        .unwrap();
    let mut downstream =
        weiche_http::h1::Socket::new(Io::plain(socket), Default::default());
    let (_, request) = downstream.request().await.unwrap().unwrap();
    (source, request.map(RequestBody::from))
}

/// wait until the upstream has received all headers and can reply early.
async fn accept_head(listener: &TcpListener) -> TcpStream {
    let (socket, _) = listener.accept().await.unwrap();
    let mut head = Vec::new();
    while !head.ends_with(b"\r\n\r\n") {
        let mut byte = [0];
        socket.read_exact(&mut byte).await.unwrap();
        head.push(byte[0]);
    }
    socket
}

#[test]
fn early_http1_reply_keeps_the_upload_running_during_delivery() {
    run(async {
        let (source, request) = pending_upload().await;
        let listener = listen();
        let client = client();
        connect(&client, listener.local_addr().unwrap(), Protocol::Http1);
        let upstream = async {
            let socket = accept_head(&listener).await;
            socket
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 4\r\n\r\n")
                .await
                .unwrap();
            // a response that depends on the remaining upload must not deadlock.
            let mut bytes = [0; 4];
            socket.read_exact(&mut bytes).await.unwrap();
            assert_eq!(&bytes, b"body");
            socket.write_all(b"done").await.unwrap();
        };
        let proxy = async {
            let dispatch = client.dispatch(request, None, true);
            let (result, retry) = client.send(&(), dispatch, budget(), false).await;
            let exchange = result.unwrap();
            // the backend responded before the first byte was recorded.
            assert!(retry.request().is_none());
            source.write_all(b"body").await.unwrap();
            let completed = std::cell::Cell::new(false);
            let bytes = exchange
                .deliver(
                    || completed.set(true),
                    async |response| Ok(response.into_body().collect().await?.to_bytes()),
                )
                .await
                .unwrap();
            assert_eq!(&bytes[..], b"done");
            assert!(completed.get());
        };
        futures::join!(upstream, proxy);
    });
}

#[test]
fn abandoning_an_http1_response_releases_the_slot_but_discards_the_socket() {
    run(async {
        let listener = listen();
        let client = client();
        connect(&client, listener.local_addr().unwrap(), Protocol::Http1);
        let upstream = async {
            let socket = accept_head(&listener).await;
            socket
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 8\r\n\r\n")
                .await
                .unwrap();
            // an abandoned body cannot be confused with the next response.
            assert_eq!(socket.read(&mut [0]).await.unwrap(), 0);
            serve_one(&listener, Protocol::Http1, &Echo(None)).await;
        };
        let requests = async {
            let first = post(&client, Protocol::Http1, Bytes::new());
            let (result, _) = client.send(&(), first, budget(), false).await;
            drop(result.unwrap());
            echo(&client, Protocol::Http1, Bytes::from_static(b"new socket")).await;
        };
        tokio::select! {
            _ = upstream => panic!("unexpected close"),
            _ = requests => {}
        }
    });
}

#[test]
fn retirement_cancels_a_pending_dial_and_preserves_the_unsent_request() {
    run(async {
        let client = client();
        let listener = listen();
        let address = listener.local_addr().unwrap();
        let dispatch = post(&client, Protocol::Http1, Bytes::from_static(b"unsent"));
        client.reconcile(&[()].into(), |_| {
            Origin::new(address, Protocol::Http1, std::future::pending)
        });
        let send = client.send(&(), dispatch, budget(), false);
        let mut send = std::pin::pin!(send);
        // poll through reservation before removing this generation.
        assert!(futures::poll!(&mut send).is_pending());
        client.reconcile(&Default::default(), |_| unreachable!());
        let (result, retry) = send.await;
        assert!(matches!(result, Err(weiche_http::Failure::Unsent(_))));
        connect(&client, address, Protocol::Http1);
        let service = Echo(None);
        tokio::select! {
            _ = serve_one(&listener, Protocol::Http1, &service) => panic!("unexpected close"),
            _ = async {
                let next = retry.request().unwrap();
                let (result, _) = client.send(&(), next, budget(), false).await;
                let body = result.unwrap().response.into_body();
                let bytes = body.collect().await.unwrap().to_bytes();
                assert_eq!(&bytes[..], b"unsent");
            } => {}
        }
    });
}

#[derive(Default)]
struct Stalled {
    started: tokio::sync::Notify,
    cancelled: tokio::sync::Notify,
}

impl Service for Stalled {
    async fn call(
        &self,
        _: SocketAddr,
        request: Request<RequestBody>,
    ) -> io::Result<(Exchange, impl FnOnce())> {
        let bytes = request.into_body().collect().await?.to_bytes();
        if bytes == "stall" {
            let _guard =
                std::mem::DropGuard::new(&self.cancelled, |event| event.notify_one());
            self.started.notify_one();
            std::future::pending::<()>().await;
        }
        Ok((Exchange::local(StatusCode::OK, bytes), || {}))
    }
}

#[test]
fn cancelling_one_http2_stream_resets_its_handler_and_keeps_the_connection() {
    run(async {
        let listener = listen();
        let client = client();
        connect(&client, listener.local_addr().unwrap(), Protocol::Http2);
        let service = Stalled::default();
        let requests = async {
            let first = post(&client, Protocol::Http2, Bytes::from_static(b"stall"));
            tokio::select! {
                _ = client.send(&(), first, budget(), false) => panic!("expected a pending request"),
                _ = service.started.notified() => {}
            }
            // dropping the client attempt must wake the remote handler via RST_STREAM.
            service.cancelled.notified().await;
            echo(&client, Protocol::Http2, Bytes::from_static(b"still open")).await;
        };
        tokio::select! {
            _ = serve_one(&listener, Protocol::Http2, &service) => panic!("unexpected close"),
            _ = requests => {}
        }
    });
}

#[test]
fn failed_downstream_delivery_does_not_report_success() {
    let exchange = Exchange::local(StatusCode::OK, "hello");
    let result = futures::executor::block_on(exchange.deliver(
        || panic!("failed delivery reported as complete"),
        async |_| Err::<(), _>(io::Error::from(io::ErrorKind::BrokenPipe).into()),
    ));
    assert_eq!(
        result.unwrap_err().downcast::<io::Error>().unwrap().kind(),
        io::ErrorKind::BrokenPipe
    );
}

/// keep the receive half alive while the server sends a complete early response.
struct Early(tokio::sync::mpsc::UnboundedSender<RequestBody>);

impl Service for Early {
    async fn call(
        &self,
        _: SocketAddr,
        request: Request<RequestBody>,
    ) -> io::Result<(Exchange, impl FnOnce())> {
        self.0.send(request.into_body()).unwrap();
        Ok((Exchange::local(StatusCode::ACCEPTED, "accepted"), || {}))
    }
}

#[test]
fn early_http2_reply_drains_the_upload_after_response_delivery() {
    run(async {
        let (source, request) = pending_upload().await;
        let request = Request::post("http://localhost/")
            .version(Version::HTTP_2)
            .body(request.into_body())
            .unwrap();
        let listener = listen();
        let client = client();
        connect(&client, listener.local_addr().unwrap(), Protocol::Http2);
        let (send, mut receive) = tokio::sync::mpsc::unbounded_channel();
        let service = Early(send);
        let delivered = tokio::sync::Notify::new();
        let proxy = async {
            let dispatch = client.dispatch(request, None, true);
            let (result, retry) = client.send(&(), dispatch, budget(), false).await;
            let exchange = result.unwrap();
            assert_eq!(exchange.response.status(), StatusCode::ACCEPTED);
            assert!(retry.request().is_none());
            exchange
                .deliver(
                    || delivered.notify_one(),
                    async |response| {
                        let body = response.into_body().collect().await?.to_bytes();
                        assert_eq!(body, "accepted");
                        Ok(())
                    },
                )
                .await
                .unwrap();
        };
        let upload = async {
            // only start uploading after the downstream has received the final reply.
            delivered.notified().await;
            source.write_all(b"body").await.unwrap();
            let body = receive.recv().await.unwrap().collect().await.unwrap().to_bytes();
            assert_eq!(body, "body");
        };
        tokio::select! {
            _ = serve_one(&listener, Protocol::Http2, &service) => panic!("unexpected close"),
            _ = async { futures::join!(proxy, upload); } => {}
        }
    });
}
