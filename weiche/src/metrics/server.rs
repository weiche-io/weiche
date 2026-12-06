//! serve Prometheus scrapes over a dual-stack HTTP/1.1 listener.
use super::super::{affinity, log, proxy::PlainIo};
use anyhow::Context;
use bytes::Bytes;
use compio::{
    driver::{DriverType, ProactorBuilder},
    net::TcpListener,
    runtime::{Runtime, spawn},
    time::{sleep, timeout},
};
use http::{Method, Request, Response, StatusCode, header};
use http_body_util::Full;
use hyper::{body::Incoming, server::conn::http1, service::service_fn};
use socket2::{Domain, Protocol, Socket, Type};
use std::{
    convert::Infallible,
    env::{self, VarError},
    future::ready,
    mem::DropGuard,
    net::SocketAddr,
    rc::Rc,
    sync::mpsc,
    thread,
    time::Duration,
};
use tokio::sync::oneshot;

/// Prometheus text exposition content type.
const CONTENT_TYPE: &str = "text/plain; version=0.0.4; charset=utf-8";

/// parse the optional WEICHE_METRICS_ADDR listen socket address.
pub fn listen_addr() -> anyhow::Result<Option<SocketAddr>> {
    match env::var("WEICHE_METRICS_ADDR") {
        Ok(raw) if raw.trim().is_empty() => Ok(None),
        Ok(raw) => Ok(Some(raw.parse().context("invalid WEICHE_METRICS_ADDR")?)),
        Err(VarError::NotPresent) => Ok(None),
        Err(error) => Err(error.into()),
    }
}

/// bind a dual-stack TCP listener for the Prometheus /metrics endpoint.
fn bind(addr: SocketAddr) -> std::io::Result<TcpListener> {
    let domain = if addr.is_ipv6() { Domain::IPV6 } else { Domain::IPV4 };
    let socket = Socket::new(domain, Type::STREAM, Some(Protocol::TCP))?;
    socket.set_reuse_address(true)?;
    if addr.is_ipv6() {
        socket.set_only_v6(false)?;
    }
    socket.bind(&addr.into())?;
    socket.listen(64)?;
    TcpListener::from_std(socket.into())
}

/// start the optional Compio listener and join its thread when the role exits.
pub fn start(
    addr: Option<SocketAddr>,
    cpu: Option<usize>,
    render: impl Fn() -> String + Send + 'static,
) -> anyhow::Result<Option<impl Drop>> {
    let Some(addr) = addr else { return Ok(None) };
    let (stop, shutdown) = oneshot::channel();
    let (bound, started) = mpsc::channel();
    let worker = thread::Builder::new()
        .name("weiche-metrics".into())
        .spawn(move || {
            let setup = || -> anyhow::Result<_> {
                if let Some(cpu) = cpu {
                    affinity::pin(cpu)?;
                }
                // controller pods can run under a seccomp profile that blocks io_uring.
                let mut proactor = ProactorBuilder::new();
                proactor.driver_type(DriverType::Poll);
                let io = Runtime::builder().with_proactor(proactor).build()?;
                let listener = io
                    .enter(|| bind(addr))
                    .with_context(|| format!("bind metrics listener on {addr}"))?;
                Ok((io, listener))
            };
            match setup() {
                Ok((io, listener)) => {
                    let _ = bound.send(Ok(()));
                    log!(info, "serving prometheus metrics", address = addr.to_string());
                    io.block_on(async {
                        tokio::select! {
                            biased;
                            _ = shutdown => {},
                            _ = serve(listener, render) => {},
                        }
                    });
                }
                Err(error) => {
                    let _ = bound.send(Err(error));
                }
            }
        })
        .context("spawn metrics worker")?;
    let guard = DropGuard::new((stop, worker), |(stop, worker)| {
        let _ = stop.send(());
        let _ = worker.join();
    });
    // report a failed bind before the role begins serving requests or reconciling.
    started.recv().context("start metrics listener")??;
    Ok(Some(guard))
}

/// accept scrapes on Compio and reuse the proxy's plain HTTP transport.
async fn serve(listener: TcpListener, render: impl Fn() -> String + 'static) {
    let render = Rc::new(render);
    let service = service_fn(move |req: Request<Incoming>| {
        let response = match (req.method(), req.uri().path()) {
            (&Method::GET | &Method::HEAD, "/metrics") => {
                let body = if req.method() == Method::HEAD {
                    Bytes::new()
                } else {
                    Bytes::from(render())
                };
                Response::builder()
                    .status(StatusCode::OK)
                    .header(header::CONTENT_TYPE, CONTENT_TYPE)
                    .body(Full::new(body))
            }
            (&Method::GET | &Method::HEAD, _) => Response::builder()
                .status(StatusCode::NOT_FOUND)
                .body(Full::new(Bytes::new())),
            _ => Response::builder()
                .status(StatusCode::METHOD_NOT_ALLOWED)
                .body(Full::new(Bytes::new())),
        }
        .expect("valid metrics response");
        ready(Ok::<_, Infallible>(response))
    });
    loop {
        let stream =
            match listener.accept().await.and_then(|(stream, _)| PlainIo::new(stream)) {
                Ok(stream) => stream,
                Err(error) => {
                    log!(warn, "metrics accept failed", error = error.to_string());
                    sleep(Duration::from_millis(100)).await;
                    continue;
                }
            };
        let service = service.clone();
        spawn(async move {
            let _ = timeout(
                Duration::from_secs(5),
                http1::Builder::new().serve_connection(stream, service),
            )
            .await;
        })
        .detach();
    }
}
