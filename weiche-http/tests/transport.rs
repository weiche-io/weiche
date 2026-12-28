//! exercise real HTTP peers on a single Stellio worker, without a Kubernetes cluster.
use asyncband::shutdown;
use bytes::Bytes;
use http::{Request, StatusCode, Version, header};
use http_body_util::BodyExt;
use rustls::{ClientConfig, RootCertStore, ServerConfig, pki_types::PrivatePkcs8KeyDer};
use std::{
    io,
    net::{Ipv6Addr, SocketAddr},
    sync::Arc,
    time::{Duration, Instant},
};
use stellio::{
    Runtime,
    net::{TcpListener, TcpStream},
    time::timeout,
};
use weiche_http::{
    Client, Deadlines, Dispatch, Exchange, Origin, PoolConfig, Protocol, RequestBody,
    Server, Service, Timeouts, Trace, Upgrade,
    io::{AcceptedTls, Io, TlsIo},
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
    limited_client(1, 2)
}

fn limited_client(connections: usize, max_streams: u32) -> Client<()> {
    Client::new(PoolConfig {
        max_connections: connections.try_into().unwrap(),
        max_streams,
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

/// always drive pending requests while reading their replies.
async fn collect(exchange: Exchange) -> Bytes {
    exchange
        .deliver(|| {}, async |res| Ok(res.into_body().collect().await?.to_bytes()))
        .await
        .unwrap()
}

async fn echo(client: &Client<()>, protocol: Protocol, bytes: Bytes) {
    let dispatch = post(client, protocol, bytes.clone());
    let (result, _) = client.send(&(), dispatch, budget(), false).await;
    let exchange = result.unwrap();
    assert_eq!(exchange.status(), StatusCode::OK);
    assert_eq!(collect(exchange).await, bytes);
}

#[test]
fn tls_handshake_preserves_the_first_request_and_allows_reuse() {
    run(async {
        // trust only this loopback peer, using the same TLS provider on both ends.
        let identity =
            rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
        let key = PrivatePkcs8KeyDer::from(identity.signing_key.serialize_der());
        let mut roots = RootCertStore::empty();
        roots.add(identity.cert.der().clone()).unwrap();
        let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
        let mut server = ServerConfig::builder_with_provider(provider.clone())
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_no_client_auth()
            .with_single_cert(vec![identity.cert.into()], key.into())
            .unwrap();
        server.alpn_protocols = vec![b"http/1.1".to_vec()];
        let mut config = ClientConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_root_certificates(roots)
            .with_no_client_auth();
        config.alpn_protocols = server.alpn_protocols.clone();
        let config = Arc::new(config);
        let listener = listen();
        let addr = listener.local_addr().unwrap();
        let client = client();
        client.reconcile(&[()].into(), |_| {
            let config = config.clone();
            Origin::new(addr, Protocol::Http1, move || {
                let config = config.clone();
                async move {
                    let socket = TcpStream::connect(addr).await?;
                    let name = "localhost".try_into().unwrap();
                    Ok(Io::tls(TlsIo::connect(socket, name, config).await?))
                }
            })
        });
        let serve = async {
            let (socket, peer) = listener.accept().await.unwrap();
            let hello = AcceptedTls::accept(socket, Trace::default()).await.unwrap();
            let stream = hello.into_stream(Arc::new(server)).await.unwrap();
            // the HTTP codec must agree with the protocol negotiated on this socket.
            assert_eq!(stream.negotiated_alpn(), Some(b"http/1.1".as_slice()));
            let (_stop, guard) = shutdown::new();
            let guard = guard.into_watch();
            let server = Server::new(64, 16384, 2, LIMIT, LIMIT, LIMIT);
            server
                .serve_http1(
                    Io::tls(stream),
                    &Echo(None),
                    peer,
                    &guard,
                    Instant::now() + LIMIT,
                )
                .await
                .unwrap();
        };
        tokio::select! {
            _ = serve => panic!("unexpected close"),
            _ = async {
                echo(&client, Protocol::Http1, Bytes::from_static(b"!")).await;
                echo(&client, Protocol::Http1, Bytes::from(vec![7; 32768])).await;
            } => {}
        }
    });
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

/// preconnect so the first poll submits the head without waiting for a dial.
fn preconnected(stream: TcpStream) -> Client<()> {
    let client = client();
    let address = stream.peer_addr().unwrap();
    let stream = std::rc::Rc::new(std::cell::Cell::new(Some(stream)));
    client.reconcile(&[()].into(), |_| {
        let stream = stream.clone();
        Origin::new(address, Protocol::Http1, move || {
            // a second dial would hide the loss of the reusable connection.
            let stream = stream.take().expect("unexpected redial");
            async move { Ok(Io::plain(stream)) }
        })
    });
    client
}

#[test]
fn http1_sends_ready_data_with_the_head_and_reuses_the_socket() {
    run(async {
        let listener = listen();
        let stream = TcpStream::connect(listener.local_addr().unwrap()).await.unwrap();
        let (peer, _) = listener.accept().await.unwrap();
        let client = preconnected(stream);

        for size in [1, 4096] {
            let bytes = Bytes::from(vec![b'x'; size]);
            let request = post(&client, Protocol::Http1, bytes.clone());
            let mut send = std::pin::pin!(client.send(&(), request, budget(), false));
            // without a second poll the peer can only see the first submission.
            assert!(futures::poll!(&mut send).is_pending());
            let head = read_head(&peer).await;
            assert!(head.contains(&format!("content-length: {size}\r\n")));
            let mut data = vec![0; size];
            peer.read_exact(&mut data).await.unwrap();
            assert_eq!(data, bytes);
            peer.write_all(b"HTTP/1.1 204 No Content\r\n\r\n").await.unwrap();
            send.await.0.unwrap();
        }
    });
}

#[test]
fn http1_response_gathers_ready_data_but_never_waits_to_send_the_head() {
    run(async {
        let listener = listen();
        let peer = TcpStream::connect(listener.local_addr().unwrap()).await.unwrap();
        let (stream, _) = listener.accept().await.unwrap();
        let mut socket =
            weiche_http::h1::Socket::new(Io::plain(stream), Default::default());
        for ready in [true, false] {
            peer.write_all(b"GET / HTTP/1.1\r\nHost: localhost\r\n\r\n")
                .await
                .unwrap();
            let (info, _) = socket.request().await.unwrap().unwrap();
            let (source, pending) = pending_upload().await;
            let body = if ready {
                RequestBody::from(Bytes::from_static(b"data"))
            } else {
                pending.into_body()
            };
            let response = http::Response::new(body);
            let mut send = std::pin::pin!(socket.respond(&info, response, false));
            // the first submission must contain the head in both cases.
            assert!(futures::poll!(&mut send).is_pending());
            let head = read_head(&peer).await;
            assert!(head.contains("content-length: 4\r\n"));
            let mut data = [0; 4];
            if ready {
                // a separate body submission would stall without another poll.
                peer.read_exact(&mut data).await.unwrap();
                assert!(send.await.unwrap());
            } else {
                // the response source cannot proceed until the head is delivered.
                source.write_all(b"data").await.unwrap();
                assert!(send.await.unwrap());
                peer.read_exact(&mut data).await.unwrap();
            }
            assert_eq!(&data, b"data");
        }
    });
}

#[test]
fn http1_reuses_the_socket_when_reply_and_final_write_are_ready_together() {
    run(async {
        let listener = listen();
        let stream = TcpStream::connect(listener.local_addr().unwrap()).await.unwrap();
        let (peer, _) = listener.accept().await.unwrap();
        let client = preconnected(stream);

        for response in [
            b"HTTP/1.1 204 No Content\r\n\r\n".as_slice(),
            b"HTTP/1.1 204 No Content\r\nConnection: close\r\n\r\n",
        ] {
            // stay above the coalescing limit to exercise the separate final write.
            let request = post(&client, Protocol::Http1, Bytes::from(vec![1; 4097]));
            let mut send = std::pin::pin!(client.send(&(), request, budget(), false));
            // submit the head and then the body. leave the final write completion
            // unobserved until the peer has read the body and replied.
            assert!(futures::poll!(&mut send).is_pending());
            read_head(&peer).await;
            assert!(futures::poll!(&mut send).is_pending());
            peer.read_exact(&mut [0; 4097]).await.unwrap();
            peer.write_all(response).await.unwrap();
            let (reply, _) = send.await;
            // an empty response must release its lease without a body poll.
            assert_eq!(reply.unwrap().status(), StatusCode::NO_CONTENT);
        }
        // a successful final write cannot override the peer's explicit close.
        assert_eq!(peer.read(&mut [0]).await.unwrap(), 0);
    });
}

#[test]
fn empty_responses_release_capacity_before_delivery() {
    for protocol in [Protocol::Http1, Protocol::Http2] {
        run(async {
            let listener = listen();
            let client = client();
            connect(&client, listener.local_addr().unwrap(), protocol);
            let service = Echo(None);
            let requests = async {
                // keep both exchanges alive. a third request needs the socket or
                // one of the two stream slots even though nobody polled a body.
                let mut replies = Vec::new();
                for _ in 0..2 {
                    let request = post(&client, protocol, Bytes::new());
                    let (reply, _) = client.send(&(), request, budget(), false).await;
                    replies.push(reply.unwrap());
                }
                echo(&client, protocol, Bytes::from_static(b"next")).await;
                for reply in replies {
                    assert!(collect(reply).await.is_empty());
                }
            };
            tokio::select! {
                _ = serve_one(&listener, protocol, &service) => panic!("unexpected close"),
                _ = requests => {}
            }
        });
    }
}

#[test]
fn http1_releases_the_socket_on_trailers_without_an_eof_poll() {
    run(async {
        let listener = listen();
        let client = client();
        connect(&client, listener.local_addr().unwrap(), Protocol::Http1);
        let peer = async {
            let socket = accept_head(&listener).await;
            socket.write_all(b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nTrailer: checksum\r\n\r\n0\r\nchecksum: ok\r\n\r\n").await.unwrap();
            read_head(&socket).await;
            socket.write_all(b"HTTP/1.1 204 No Content\r\n\r\n").await.unwrap();
            socket
        };
        let requests = async {
            let first = post(&client, Protocol::Http1, Bytes::new());
            let (reply, _) = client.send(&(), first, budget(), false).await;
            reply
                .unwrap()
                .deliver(
                    || {},
                    async |reply| {
                        let mut body = reply.into_body();
                        let trailers =
                            body.frame().await.unwrap()?.into_trailers().unwrap();
                        assert_eq!(trailers["checksum"], "ok");
                        // the first body is still alive and a second dial cannot succeed.
                        let second = post(&client, Protocol::Http1, Bytes::new());
                        let (reply, _) = client.send(&(), second, budget(), false).await;
                        assert_eq!(reply.unwrap().status(), StatusCode::NO_CONTENT);
                        drop(body);
                        Ok(())
                    },
                )
                .await
                .unwrap();
        };
        futures::join!(peer, requests);
    });
}

#[test]
fn http2_capacity_goes_to_the_oldest_live_waiter() {
    run(async {
        let listener = listen();
        let client = limited_client(1, 1);
        connect(&client, listener.local_addr().unwrap(), Protocol::Http2);
        let requests = async {
            let send = |data| {
                let request = post(&client, Protocol::Http2, Bytes::from_static(data));
                Box::pin(client.send(&(), request, budget(), false))
            };
            let held = send(b"held").await.0.unwrap();
            let mut cancelled = send(b"cancelled");
            let mut first = send(b"first");
            let mut last = send(b"last");
            // queue all three behind the only lease, then cancel the head.
            assert!(futures::poll!(&mut cancelled).is_pending());
            assert!(futures::poll!(&mut first).is_pending());
            assert!(futures::poll!(&mut last).is_pending());
            drop(cancelled);
            assert_eq!(collect(held).await, "held");
            // deliberately poll in reverse order after capacity becomes available.
            let reply = tokio::select! {
                biased;
                _ = &mut last => panic!("newer request overtook the first waiter"),
                (reply, _) = &mut first => reply.unwrap(),
            };
            assert_eq!(collect(reply).await, "first");
            assert_eq!(collect(last.await.0.unwrap()).await, "last");
        };
        tokio::select! {
            _ = serve_one(&listener, Protocol::Http2, &Echo(None)) => panic!("unexpected close"),
            _ = requests => {}
        }
    });
}

#[test]
fn retiring_http2_wakes_waiters_without_polling_the_dialer() {
    run(async {
        let client = client();
        let address = listen().local_addr().unwrap();
        client.reconcile(&[()].into(), |_| {
            Origin::new(address, Protocol::Http2, std::future::pending)
        });
        let send = || {
            let request = post(&client, Protocol::Http2, Bytes::from_static(b"data"));
            client.send(&(), request, budget(), false)
        };
        let mut dial = std::pin::pin!(send());
        let mut queued = std::pin::pin!(send());
        // neither request has sent bytes when this generation is removed.
        assert!(futures::poll!(&mut dial).is_pending());
        assert!(futures::poll!(&mut queued).is_pending());
        client.reconcile(&Default::default(), |_| unreachable!());
        let (result, retry) = queued.await;
        assert!(matches!(result, Err(weiche_http::Failure::Unsent(_))));
        assert!(retry.request().is_some());
    });
}

#[test]
fn http2_reuse_cancels_the_losing_handshake_and_frees_its_slot() {
    run(async {
        let listener = listen();
        let client = limited_client(2, 1);
        connect(&client, listener.local_addr().unwrap(), Protocol::Http2);
        let service = Echo(None);
        let requests = async {
            let request = || post(&client, Protocol::Http2, Bytes::from_static(b"held"));
            let (first, _) = client.send(&(), request(), budget(), false).await;
            let mut held = first.unwrap();
            // a second round needs the reservation released by the first losing dial.
            for _ in 0..2 {
                let release = async {
                    let (socket, _) = listener.accept().await.unwrap();
                    // withhold SETTINGS until the original connection has capacity.
                    socket.read_exact(&mut [0; 24]).await.unwrap();
                    assert_eq!(collect(held).await, b"held"[..]);
                    // cancellation must close the new socket after its preface.
                    while socket.read(&mut [0; 256]).await.unwrap() != 0 {}
                };
                let send = client.send(&(), request(), budget(), false);
                let ((next, _), ()) = futures::join!(send, release);
                held = next.unwrap();
            }
            assert_eq!(collect(held).await, b"held"[..]);
        };
        tokio::select! {
            _ = serve_one(&listener, Protocol::Http2, &service) => panic!("unexpected close"),
            _ = requests => {}
        }
    });
}

#[test]
fn http2_open_failure_releases_the_only_reservation() {
    run(async {
        let listener = listen();
        let client = limited_client(1, 1);
        connect(&client, listener.local_addr().unwrap(), Protocol::Http2);
        let requests = async {
            // the codec rejects a missing authority after admission, before stream creation.
            let request = Request::get("/")
                .version(Version::HTTP_2)
                .body(Bytes::new().into())
                .unwrap();
            let dispatch = client.dispatch(request, None, false);
            let (result, retry) = client.send(&(), dispatch, budget(), false).await;
            let Err(weiche_http::Failure::Unsent(error)) = result else {
                panic!("invalid head entered the transport")
            };
            assert!(matches!(
                error.downcast_ref::<http_kit_h2::Error>(),
                Some(http_kit_h2::Error::MissingAuthority)
            ));
            assert!(retry.request().is_some());
            echo(&client, Protocol::Http2, Bytes::from_static(b"next")).await;
        };
        tokio::select! {
            _ = serve_one(&listener, Protocol::Http2, &Echo(None)) => panic!("unexpected close"),
            _ = requests => {}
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
    downstream_upload(b"POST / HTTP/1.1\r\nHost: localhost\r\nContent-Length: 4\r\n\r\n")
        .await
}

/// relay the same pending downstream body over an HTTP/2 stream.
async fn pending_http2_upload() -> (TcpStream, Request<RequestBody>) {
    let (source, request) = pending_upload().await;
    let request = Request::post("http://localhost/")
        .version(Version::HTTP_2)
        .body(request.into_body())
        .unwrap();
    (source, request)
}

/// leave body frames under the control of a real downstream writer.
async fn downstream_upload(head: &[u8]) -> (TcpStream, Request<RequestBody>) {
    let listener = listen();
    let source = TcpStream::connect(listener.local_addr().unwrap()).await.unwrap();
    let (socket, _) = listener.accept().await.unwrap();
    source.write_all(head).await.unwrap();
    let mut downstream =
        weiche_http::h1::Socket::new(Io::plain(socket), Default::default());
    let (_, request) = downstream.request().await.unwrap().unwrap();
    (source, request.map(RequestBody::from))
}

#[test]
fn http1_failed_first_write_returns_the_complete_unrecorded_upload() {
    run(async {
        let listener = listen();
        let stream = TcpStream::connect(listener.local_addr().unwrap()).await.unwrap();
        let (_peer, _) = listener.accept().await.unwrap();
        // reject the first submission before the socket can accept any bytes.
        stream.shutdown(std::net::Shutdown::Write).await.unwrap();
        let failed = preconnected(stream);
        let (_source, request) = downstream_upload(
            b"POST / HTTP/1.1\r\nHost: localhost\r\nContent-Length: 4\r\n\r\nbody",
        )
        .await;
        let dispatch = failed.dispatch(request, None, false);
        let (result, retry) = failed.send(&(), dispatch, budget(), false).await;
        // no recorder can mask a lost frame when the first write fails.
        assert!(matches!(result, Err(weiche_http::Failure::Unsent(_))));
        let target = listen();
        let client = client();
        connect(&client, target.local_addr().unwrap(), Protocol::Http1);
        let retry = retry.request().expect("unsent body");
        tokio::select! {
            _ = serve_one(&target, Protocol::Http1, &Echo(None)) => panic!("unexpected close"),
            _ = async {
                let (reply, _) = client.send(&(), retry, budget(), false).await;
                assert_eq!(collect(reply.unwrap()).await, "body");
            } => {}
        }
    });
}

#[test]
fn http1_split_upload_streams_and_records_the_first_frame_once() {
    run(async {
        let (source, request) = downstream_upload(
            b"POST / HTTP/1.1\r\nHost: localhost\r\nContent-Length: 4\r\n\r\nab",
        )
        .await;
        let listener = listen();
        let client = client();
        connect(&client, listener.local_addr().unwrap(), Protocol::Http1);
        let upstream = async {
            let (peer, _) = listener.accept().await.unwrap();
            for attempt in 0..2 {
                read_head(&peer).await;
                let mut data = [0; 4];
                peer.read_exact(&mut data[..2]).await.unwrap();
                // require forward progress before the rest of the upload exists.
                if attempt == 0 {
                    source.write_all(b"cd").await.unwrap();
                }
                peer.read_exact(&mut data[2..]).await.unwrap();
                // a duplicated prefix would corrupt either the live stream or replay.
                assert_eq!(&data, b"abcd");
                peer.write_all(b"HTTP/1.1 204 No Content\r\n\r\n").await.unwrap();
            }
        };
        let proxy = async {
            let dispatch = client.dispatch(request, None, true);
            let (reply, retry) = client.send(&(), dispatch, budget(), false).await;
            reply.unwrap();
            let replay = retry.request().expect("complete capture");
            client.send(&(), replay, budget(), false).await.0.unwrap();
        };
        futures::join!(upstream, proxy);
    });
}

struct CheckTrailers;

impl Service for CheckTrailers {
    async fn call(
        &self,
        _: SocketAddr,
        request: Request<RequestBody>,
    ) -> io::Result<(Exchange, impl FnOnce())> {
        let body = request.into_body().collect().await?;
        // retries must preserve the trailing section as well as the payload.
        assert_eq!(body.trailers().unwrap()["checksum"], "ok");
        Ok((Exchange::local(StatusCode::OK, body.to_bytes()), || {}))
    }
}

#[test]
fn streamed_replays_preserve_trailers_and_never_publish_a_prefix() {
    run(async {
        let listener = listen();
        let client = client();
        connect(&client, listener.local_addr().unwrap(), Protocol::Http1);
        let requests = async {
            // chunked framing hides the length until the recorder sees DATA.
            for size in [16384, 16385] {
                let (source, request) = downstream_upload(
                    b"POST / HTTP/1.1\r\nHost: localhost\r\nTransfer-Encoding: chunked\r\nTrailer: checksum\r\n\r\n",
                ).await;
                let bytes = Bytes::from(vec![b'x'; size]);
                let mut wire = format!("{size:x}\r\n").into_bytes();
                wire.extend_from_slice(&bytes);
                wire.extend_from_slice(b"\r\n0\r\nchecksum: ok\r\n\r\n");
                source.write_all(&wire).await.unwrap();
                let mut dispatch = client.dispatch(request, None, true);
                for _ in 0..3 {
                    let (reply, retry) =
                        client.send(&(), dispatch, budget(), false).await;
                    // crossing the capture limit must not truncate the live request.
                    assert_eq!(collect(reply.unwrap()).await, bytes);
                    if size > 16384 {
                        assert!(retry.request().is_none());
                        break;
                    }
                    dispatch = retry.request().expect("complete bounded capture");
                }
            }
        };
        tokio::select! {
            _ = serve_one(&listener, Protocol::Http1, &CheckTrailers) => panic!("unexpected close"),
            _ = requests => {}
        }
    });
}

/// wait until the upstream has received all headers and can reply early.
async fn accept_head(listener: &TcpListener) -> TcpStream {
    let (socket, _) = listener.accept().await.unwrap();
    read_head(&socket).await;
    socket
}

/// leave any bytes following the header section in the socket.
async fn read_head(socket: &TcpStream) -> String {
    let mut head = Vec::new();
    while !head.ends_with(b"\r\n\r\n") {
        let mut byte = [0];
        socket.read_exact(&mut byte).await.unwrap();
        head.push(byte[0]);
    }
    String::from_utf8(head).unwrap().to_ascii_lowercase()
}

#[test]
fn http1_head_preserves_the_length_without_corrupting_the_next_reply() {
    run(async {
        let listener = listen();
        let requests = async {
            let socket =
                TcpStream::connect(listener.local_addr().unwrap()).await.unwrap();
            socket.write_all(b"HEAD / HTTP/1.1\r\nHost: localhost\r\n\r\nGET / HTTP/1.1\r\nHost: localhost\r\n\r\n").await.unwrap();
            // HEAD advertises the GET length but the next byte starts a new reply.
            let first = read_head(&socket).await;
            assert!(first.starts_with("http/1.1 413 "));
            assert!(first.contains("\r\ncontent-length: 7\r\n"));
            assert!(read_head(&socket).await.starts_with("http/1.1 413 "));
            let mut body = [0; 7];
            socket.read_exact(&mut body).await.unwrap();
            assert_eq!(&body, b"too big");
        };
        tokio::select! {
            _ = serve_one(&listener, Protocol::Http1, &Refuse) => panic!("unexpected close"),
            _ = requests => {}
        }
    });
}

struct Forward(Client<()>);

impl Service for Forward {
    async fn call(
        &self,
        _: SocketAddr,
        request: Request<RequestBody>,
    ) -> io::Result<(Exchange, impl FnOnce())> {
        let offer = Upgrade::request(&request, Protocol::Http1).unwrap();
        let dispatch = self.0.dispatch(request, offer, false);
        let (result, _) = self.0.send(&(), dispatch, budget(), false).await;
        let mut exchange = result.unwrap();
        // simulate a gateway filter stripping hop-by-hop fields.
        exchange.headers_mut().remove(header::CONNECTION);
        exchange.headers_mut().remove(header::UPGRADE);
        Ok((exchange, || {}))
    }
}

#[test]
fn http1_upgrade_preserves_negotiation_and_read_ahead_in_both_directions() {
    run(async {
        let backend = listen();
        let proxy = listen();
        let service = Forward(client());
        connect(&service.0, backend.local_addr().unwrap(), Protocol::Http1);
        // both peers send payload with their headers so either codec can read ahead.
        let upstream = async {
            let socket = accept_head(&backend).await;
            socket.write_all(b"HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: chat\r\n\r\npong").await.unwrap();
            let mut bytes = [0; 4];
            socket.read_exact(&mut bytes).await.unwrap();
            assert_eq!(&bytes, b"ping");
            socket
        };
        let downstream = async {
            let socket = TcpStream::connect(proxy.local_addr().unwrap()).await.unwrap();
            socket.write_all(b"GET / HTTP/1.1\r\nHost: localhost\r\nConnection: Upgrade\r\nUpgrade: chat\r\n\r\nping").await.unwrap();
            let head = read_head(&socket).await;
            assert!(head.starts_with("http/1.1 101 "));
            assert!(head.contains("\r\nconnection: upgrade\r\n"));
            assert!(head.contains("\r\nupgrade: chat\r\n"));
            let mut bytes = [0; 4];
            socket.read_exact(&mut bytes).await.unwrap();
            assert_eq!(&bytes, b"pong");
            socket
        };
        tokio::select! {
            _ = serve_one(&proxy, Protocol::Http1, &service) => panic!("unexpected close"),
            _ = async { futures::join!(downstream, upstream) } => {}
        }
    });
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
                let bytes = collect(result.unwrap()).await;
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
        let client = limited_client(1, 1);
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

/// report whether delivery invoked its callback or dropped it on cancellation.
struct LargeReply(tokio::sync::mpsc::UnboundedSender<bool>);

impl Service for LargeReply {
    async fn call(
        &self,
        _: SocketAddr,
        _: Request<RequestBody>,
    ) -> io::Result<(Exchange, impl FnOnce())> {
        let done = std::mem::DropGuard::new(false, |done| self.0.send(done).unwrap());
        let response = Exchange::local(StatusCode::OK, vec![1; 512 * 1024]);
        Ok((response, move || {
            let mut done = done;
            *done = true;
        }))
    }
}

#[test]
fn http2_reset_after_headers_cancels_delivery_and_preserves_the_next_stream() {
    run(async {
        let listener = listen();
        let client = limited_client(1, 1);
        connect(&client, listener.local_addr().unwrap(), Protocol::Http2);
        let (send, mut outcomes) = tokio::sync::mpsc::unbounded_channel();
        let service = LargeReply(send);
        let requests = async {
            let request = || post(&client, Protocol::Http2, Bytes::new());
            let (reply, _) = client.send(&(), request(), budget(), false).await;
            let reply = reply.unwrap();
            // headers alone cannot complete a response larger than the receive window.
            assert_eq!(reply.status(), StatusCode::OK);
            assert!(outcomes.try_recv().is_err());
            drop(reply);
            assert!(!outcomes.recv().await.unwrap());

            // the reset must free both the local slot and the peer's connection credit.
            let (reply, _) = client.send(&(), request(), budget(), false).await;
            assert_eq!(collect(reply.unwrap()).await.len(), 512 * 1024);
            assert!(outcomes.recv().await.unwrap());
        };
        tokio::select! {
            _ = serve_one(&listener, Protocol::Http2, &service) => panic!("unexpected close"),
            _ = requests => {}
        }
    });
}

#[test]
fn expired_http2_body_cannot_win_the_write_race_or_hold_the_only_slot() {
    run(async {
        let listener = listen();
        let client = limited_client(1, 1);
        connect(&client, listener.local_addr().unwrap(), Protocol::Http2);
        let requests = async {
            let request = post(&client, Protocol::Http2, Bytes::from_static(b"late"));
            let start = Instant::now();
            let limit = Duration::from_millis(500);
            let deadline = Deadlines::new(
                start,
                Timeouts { request: Some(limit), ..Default::default() },
            );
            let (reply, _) = client.send(&(), request, deadline, false).await;
            let reply = reply.unwrap();
            // both the timer and the buffered frame are ready on the first write poll.
            stellio::time::sleep_until(start + limit).await;
            let error = reply
                .deliver(
                    || panic!("expired response reported as complete"),
                    async |response| {
                        response.into_body().collect().await?;
                        Ok(())
                    },
                )
                .await
                .unwrap_err();
            // timeout must release the lease without retiring the multiplexed socket.
            assert_eq!(
                error.downcast_ref::<io::Error>().unwrap().kind(),
                io::ErrorKind::TimedOut
            );
            echo(&client, Protocol::Http2, Bytes::from_static(b"next")).await;
        };
        tokio::select! {
            _ = serve_one(&listener, Protocol::Http2, &Echo(None)) => panic!("unexpected close"),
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
        let (source, request) = pending_http2_upload().await;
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
            assert_eq!(exchange.status(), StatusCode::ACCEPTED);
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

#[test]
fn cancelling_a_draining_http2_upload_releases_the_only_stream() {
    run(async {
        let (_source, request) = pending_http2_upload().await;
        let listener = listen();
        let client = limited_client(1, 1);
        connect(&client, listener.local_addr().unwrap(), Protocol::Http2);
        let (send, mut receive) = tokio::sync::mpsc::unbounded_channel();
        let service = Early(send);
        let requests = async {
            let dispatch = client.dispatch(request, None, false);
            let (result, _) = client.send(&(), dispatch, budget(), false).await;
            let delivered = tokio::sync::Notify::new();
            let reply = result.unwrap().deliver(
                || delivered.notify_one(),
                async |reply| {
                    reply.into_body().collect().await?;
                    Ok(())
                },
            );
            // discard the exchange while only the pending upload holds the stream.
            tokio::select! {
                _ = delivered.notified() => {}
                _ = reply => panic!("upload ended before its source was ready"),
            }
            // the peer must observe cancellation and the same socket must be reusable.
            assert!(receive.recv().await.unwrap().collect().await.is_err());
            let next = post(&client, Protocol::Http2, Bytes::new());
            let (result, _) = client.send(&(), next, budget(), false).await;
            assert_eq!(collect(result.unwrap()).await, "accepted");
        };
        tokio::select! {
            _ = serve_one(&listener, Protocol::Http2, &service) => panic!("unexpected close"),
            _ = requests => {}
        }
    });
}

#[test]
fn retired_http2_connection_drains_the_last_upload_before_replacement() {
    run(async {
        let (source, request) = pending_http2_upload().await;
        let old = listen();
        let new = listen();
        let client = limited_client(1, 1);
        connect(&client, old.local_addr().unwrap(), Protocol::Http2);
        let (send, mut receive) = tokio::sync::mpsc::unbounded_channel();
        let service = Early(send);
        let requests = async {
            let dispatch = client.dispatch(request, None, false);
            let (result, _) = client.send(&(), dispatch, budget(), false).await;
            let delivered = tokio::sync::Notify::new();
            let reply = result.unwrap().deliver(
                || delivered.notify_one(),
                async |reply| {
                    reply.into_body().collect().await?;
                    Ok(())
                },
            );
            let mut reply = std::pin::pin!(reply);
            tokio::select! {
                _ = delivered.notified() => {}
                _ = &mut reply => panic!("upload ended before its source was ready"),
            }
            // the upload is now the sole owner of a retired transport.
            client.reconcile(&Default::default(), |_| unreachable!());
            let dialed = std::rc::Rc::new(std::cell::Cell::new(false));
            let address = new.local_addr().unwrap();
            client.reconcile(&[()].into(), |_| {
                let dialed = dialed.clone();
                Origin::new(address, Protocol::Http2, move || {
                    dialed.set(true);
                    async move { Ok(Io::plain(TcpStream::connect(address).await?)) }
                })
            });
            let mut next = std::pin::pin!(echo(
                &client,
                Protocol::Http2,
                Bytes::from_static(b"next")
            ));
            assert!(futures::poll!(&mut next).is_pending());
            assert!(!dialed.get(), "retirement released a socket still in use");
            source.write_all(b"body").await.unwrap();
            let body = receive.recv().await.unwrap();
            let (result, data, ()) = futures::join!(reply, body.collect(), next);
            result.unwrap();
            // END_STREAM must reach the old peer even when no new request can reuse it.
            assert_eq!(data.unwrap().to_bytes(), "body");
        };
        let replacement = Echo(None);
        tokio::select! {
            _ = serve_one(&new, Protocol::Http2, &replacement) => panic!("unexpected close"),
            _ = async { futures::join!(serve_one(&old, Protocol::Http2, &service), requests); } => {}
        }
    });
}

struct Refuse;

impl Service for Refuse {
    async fn call(
        &self,
        _: SocketAddr,
        request: Request<RequestBody>,
    ) -> io::Result<(Exchange, impl FnOnce())> {
        drop(request);
        Ok((Exchange::local(StatusCode::PAYLOAD_TOO_LARGE, "too big"), || {}))
    }
}

#[test]
fn http2_preserves_a_complete_reply_when_the_peer_stops_the_upload() {
    run(async {
        let (_source, request) = pending_http2_upload().await;
        let listener = listen();
        let client = client();
        connect(&client, listener.local_addr().unwrap(), Protocol::Http2);
        let attempt = async {
            let dispatch = client.dispatch(request, None, false);
            let (reply, _) = client.send(&(), dispatch, budget(), false).await;
            // RFC 9113 §8.1 preserves the complete response after NO_ERROR.
            let reply = reply.unwrap();
            assert_eq!(reply.status(), StatusCode::PAYLOAD_TOO_LARGE);
            let bytes = collect(reply).await;
            assert_eq!(bytes, b"too big"[..]);
            // serve_one accepts only once. the reset must leave the connection usable.
            let next = post(&client, Protocol::Http2, Bytes::new());
            let (reply, _) = client.send(&(), next, budget(), false).await;
            assert_eq!(collect(reply.unwrap()).await, b"too big"[..]);
        };
        tokio::select! {
            _ = serve_one(&listener, Protocol::Http2, &Refuse) => panic!("unexpected close"),
            _ = attempt => {}
        }
    });
}

#[test]
fn idle_http1_eof_is_observed_without_checkout() {
    run(async {
        let listener = listen();
        let address = listener.local_addr().unwrap();
        let client = client();
        let eof = std::rc::Rc::new(tokio::sync::Notify::new());
        client.reconcile(&[()].into(), |_| {
            let eof = eof.clone();
            Origin::new(address, Protocol::Http1, move || {
                let eof = eof.clone();
                async move {
                    let trace = weiche_http::Trace::new(move |event, _| {
                        if matches!(event, weiche_http::Event::UpEof) {
                            eof.notify_one();
                        }
                    });
                    Ok(Io::downstream(TcpStream::connect(address).await?, trace))
                }
            })
        });
        let idle = tokio::sync::Notify::new();
        let server = async {
            let socket = accept_head(&listener).await;
            socket
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n")
                .await
                .unwrap();
            idle.notified().await;
            drop(socket);
        };
        let request = async {
            echo(&client, Protocol::Http1, Bytes::new()).await;
            idle.notify_one();
            // checkout cannot help when no further request arrives.
            eof.notified().await;
        };
        futures::join!(server, request);
    });
}

/// take one complete frame from the peer, including any control payload.
async fn h2_frame(socket: &TcpStream) -> (u8, u8, u32, Vec<u8>) {
    let mut head = [0; 9];
    socket.read_exact(&mut head).await.unwrap();
    let len = u32::from_be_bytes([0, head[0], head[1], head[2]]);
    let mut payload = vec![0; len as usize];
    socket.read_exact(&mut payload).await.unwrap();
    (head[3], head[4], u32::from_be_bytes(head[5..].try_into().unwrap()), payload)
}

/// send specific frame sequences, including malformed ones a codec would reject.
async fn send_h2(socket: &TcpStream, kind: u8, flags: u8, id: u32, payload: &[u8]) {
    let mut frame = Vec::from(&(payload.len() as u32).to_be_bytes()[1..]);
    frame.extend([kind, flags]);
    frame.extend(id.to_be_bytes());
    frame.extend(payload);
    socket.write_all(&frame).await.unwrap();
}

#[test]
fn http2_flushes_goaway_before_reporting_a_connection_error() {
    run(async {
        let listener = listen();
        let address = listener.local_addr().unwrap();
        let server = async {
            let (socket, peer) = listener.accept().await.unwrap();
            let (_stop, guard) = shutdown::new();
            let server = Server::new(64, 16384, 2, LIMIT, LIMIT, LIMIT);
            let error = server
                .serve_http2(
                    Io::plain(socket),
                    &Echo(None),
                    peer,
                    &guard.into_watch(),
                    Instant::now() + LIMIT,
                )
                .await
                .unwrap_err();
            // flushing queued control frames must preserve the original protocol error.
            assert!(matches!(
                error.downcast_ref::<http_kit_h2::Error>(),
                Some(http_kit_h2::Error::Protocol {
                    reason: http_kit_h2::Reason::PROTOCOL_ERROR,
                    ..
                })
            ));
        };
        let peer = async {
            let socket = TcpStream::connect(address).await.unwrap();
            // a PING with a nonzero stream id after the initial SETTINGS is illegal.
            socket.write_all(b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n").await.unwrap();
            send_h2(&socket, 4, 0, 0, &[]).await;
            send_h2(&socket, 6, 0, 1, &[0; 8]).await;
            loop {
                if let (7, _, 0, bytes) = h2_frame(&socket).await {
                    // the peer must see GOAWAY(PROTOCOL_ERROR) before EOF.
                    assert_eq!(bytes[4..8], 1u32.to_be_bytes());
                    break;
                }
            }
        };
        futures::join!(server, peer);
    });
}

#[test]
fn http2_stream_credit_resumes_one_upload_while_the_other_is_reset() {
    run(async {
        let listener = listen();
        let client = client();
        connect(&client, listener.local_addr().unwrap(), Protocol::Http2);
        let peer = async {
            let (socket, _) = listener.accept().await.unwrap();
            socket.read_exact(&mut [0; 24]).await.unwrap();
            // SETTINGS_INITIAL_WINDOW_SIZE = 0. connection credit remains available.
            send_h2(&socket, 4, 0, 0, &[0, 4, 0, 0, 0, 0]).await;
            let mut ids = Vec::new();
            while ids.len() < 2 {
                let (kind, _, id, _) = h2_frame(&socket).await;
                // neither request has stream credit yet.
                assert_ne!(kind, 0);
                if kind == 1 {
                    ids.push(id);
                }
            }
            // grant only the second stream one byte. no other frame can wake it.
            send_h2(&socket, 8, 0, ids[1], &1u32.to_be_bytes()).await;
            // the granted byte finishes exactly the selected upload.
            assert_eq!(h2_frame(&socket).await, (0, 1, ids[1], b"x".to_vec()));
            // reply 200 to the second request and cancel the still-blocked first.
            send_h2(&socket, 1, 5, ids[1], &[0x88]).await;
            send_h2(&socket, 3, 0, ids[0], &8u32.to_be_bytes()).await;
            std::future::pending::<()>().await;
        };
        let requests = async {
            use futures::{StreamExt, stream::FuturesUnordered};
            // give each request its own waker so polling a sibling cannot resume it.
            let mut sends = FuturesUnordered::new();
            for _ in 0..2 {
                let request = post(&client, Protocol::Http2, Bytes::from_static(b"x"));
                sends.push(client.send(&(), request, budget(), false));
            }
            let (a, _) = sends.next().await.unwrap();
            let (b, _) = sends.next().await.unwrap();
            // admission order is independent of which caller completes first.
            let (Ok(reply), Err(weiche_http::Failure::Dispatched(error))) =
                (if a.is_ok() { (a, b) } else { (b, a) })
            else {
                panic!("unexpected stream outcomes")
            };
            assert_eq!(reply.status(), StatusCode::OK);
            assert!(matches!(
                error.downcast_ref::<http_kit_h2::Error>(),
                Some(http_kit_h2::Error::StreamReset(http_kit_h2::Reason::CANCEL))
            ));
        };
        tokio::select! { _ = peer => unreachable!(), _ = requests => {} }
    });
}

#[test]
fn http2_no_error_before_headers_fails_the_attempt() {
    incomplete_reply(false);
}

#[test]
fn http2_no_error_after_partial_data_fails_the_body() {
    incomplete_reply(true);
}

/// control which half has already observed headers when the peer resets.
fn incomplete_reply(partial: bool) {
    run(async {
        let consumed = tokio::sync::Notify::new();
        let (_source, request) = pending_http2_upload().await;
        let listener = listen();
        let client = client();
        connect(&client, listener.local_addr().unwrap(), Protocol::Http2);
        let peer = async {
            let (socket, _) = listener.accept().await.unwrap();
            // a fresh connection starts with the client preface and server SETTINGS.
            socket.read_exact(&mut [0; 24]).await.unwrap();
            send_h2(&socket, 4, 0, 0, &[]).await;
            loop {
                if let (1, _, id, _) = h2_frame(&socket).await {
                    if partial {
                        // indexed :status 200 followed by DATA without END_STREAM.
                        send_h2(&socket, 1, 4, id, &[0x88]).await;
                        send_h2(&socket, 0, 0, id, b"x").await;
                        consumed.notified().await;
                    }
                    // NO_ERROR without response END_STREAM cannot complete the exchange.
                    send_h2(&socket, 3, 0, id, &[0; 4]).await;
                    std::future::pending::<()>().await;
                }
            }
        };
        let attempt = async {
            let dispatch = client.dispatch(request, None, false);
            let (reply, _) = client.send(&(), dispatch, budget(), false).await;
            if partial {
                let exchange = reply.unwrap();
                let result = exchange
                    .deliver(
                        || panic!("incomplete response counted as delivered"),
                        async |reply| {
                            let mut body = reply.into_body();
                            let data = body.frame().await.unwrap()?.into_data().unwrap();
                            assert_eq!(data, b"x"[..]);
                            consumed.notify_one();
                            body.collect().await?;
                            Ok(())
                        },
                    )
                    .await;
                // the selected response must end in an error, never a clean EOF.
                let error = result.unwrap_err();
                let cause = error.downcast_ref::<io::Error>().unwrap().get_ref().unwrap();
                assert!(matches!(
                    cause.downcast_ref::<http_kit_h2::Error>(),
                    Some(http_kit_h2::Error::StreamReset(http_kit_h2::Reason::NO_ERROR))
                ));
                return;
            }
            let Err(weiche_http::Failure::Dispatched(error)) = reply else {
                panic!("expected a failed attempt")
            };
            assert!(matches!(
                error.downcast_ref::<http_kit_h2::Error>(),
                Some(http_kit_h2::Error::StreamReset(http_kit_h2::Reason::NO_ERROR))
            ));
        };
        tokio::select! { _ = peer => unreachable!(), _ = attempt => {} }
    });
}
