//! serve Prometheus scrapes over a dual-stack HTTP/1.1 listener.
use super::super::{
    affinity, log,
    proxy::{Io, http::h1},
};
use anyhow::Context as _;
use bytes::Bytes;
use futures::{StreamExt, stream};
use http::{Method, Response, StatusCode, header};
use http_body_util::Full;
use socket2::{Domain, Protocol, Socket, Type};
use std::{
    env::{self, VarError},
    io,
    mem::DropGuard,
    net::SocketAddr,
    sync::mpsc,
    thread,
    time::Duration,
};
use stellio::{
    Runtime,
    net::TcpListener,
    time::{sleep, timeout},
};
use tokio::sync::oneshot;

/// Prometheus text exposition content type.
const CONTENT_TYPE: &str = "text/plain; version=0.0.4; charset=utf-8";
/// bound stalled request headers while allowing idle connections to be reused.
const HEADER_READ_TIMEOUT: Duration = Duration::from_secs(5);
/// back off on persistent accept errors such as descriptor exhaustion.
const ACCEPT_RETRY: Duration = Duration::from_millis(100);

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
fn bind(addr: SocketAddr) -> io::Result<TcpListener> {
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

/// start the optional listener on an io_uring thread joined at role shutdown.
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
                // an unavailable io_uring driver disables the optional exporter.
                // metrics needs no relays. reserve the minimum relay budget so
                // its idle ring cannot consume the gateway's locked descriptor pages.
                let io = match Runtime::with_capacity(1) {
                    Ok(io) => io,
                    Err(error)
                        if matches!(
                            error.kind(),
                            io::ErrorKind::PermissionDenied | io::ErrorKind::Unsupported
                        ) =>
                    {
                        log!(
                            warn,
                            "metrics disabled because io_uring is unavailable",
                            error = error.to_string()
                        );
                        return Ok(None);
                    }
                    Err(error) => {
                        return Err(error).context("create metrics io_uring runtime");
                    }
                };
                let listener = bind(addr)
                    .with_context(|| format!("bind metrics listener on {addr}"))?;
                Ok(Some((io, listener)))
            };
            match setup() {
                Ok(Some((mut io, listener))) => {
                    let _ = bound.send(Ok(true));
                    log!(info, "serving prometheus metrics", address = addr.to_string());
                    if let Err(error) = io.block_on(async {
                        tokio::select! {
                            biased;
                            _ = shutdown => {},
                            _ = serve(listener, render) => {},
                        }
                    }) {
                        log!(warn, "metrics runtime stopped", error = error.to_string());
                    }
                }
                Ok(None) => {
                    let _ = bound.send(Ok(false));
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
    // report bind failures before the role starts serving traffic or reconciling.
    let listening = started.recv().context("start metrics listener")??;
    Ok(listening.then_some(guard))
}

/// accept scrapes on Stellio and reuse the proxy's plain HTTP transport.
async fn serve(listener: TcpListener, render: impl Fn() -> String + 'static) {
    let connections = stream::unfold(listener, |listener| async move {
        loop {
            match listener.accept().await {
                Ok((stream, _)) => return Some((Io::plain(stream), listener)),
                Err(error) => {
                    log!(warn, "metrics accept failed", error = error.to_string());
                    sleep(ACCEPT_RETRY).await;
                }
            }
        }
    });
    connections
        .for_each_concurrent(None, |stream| async {
            let _ = serve_connection(stream, &render).await;
        })
        .await;
}

/// bound the first request and each subsequent header, excluding idle time.
async fn serve_connection(io: Io, render: &impl Fn() -> String) -> anyhow::Result<()> {
    let mut socket = h1::Socket::new(io, Default::default());
    while let Some((info, req)) = timeout(HEADER_READ_TIMEOUT, socket.request()).await?? {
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
        if !socket.respond(&info, response, false).await? || !socket.readable().await? {
            break;
        }
    }
    timeout(HEADER_READ_TIMEOUT, socket.close()).await??;
    Ok(())
}
