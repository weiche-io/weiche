//! serve Prometheus scrapes over a dual-stack HTTP/1.1 listener.
use super::super::log;
use anyhow::Context;
use bytes::Bytes;
use http::{Method, Request, Response, StatusCode, header};
use http_body_util::Full;
use hyper::{body::Incoming, server::conn::http1, service::service_fn};
use hyper_util::rt::TokioIo;
use socket2::{Domain, Protocol, Socket, Type};
use std::{
    env::{self, VarError},
    net::SocketAddr,
    sync::Arc,
    time::Duration,
};
use tokio::{net::TcpListener, sync::watch};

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
fn bind(addr: SocketAddr) -> anyhow::Result<TcpListener> {
    let domain = if addr.is_ipv6() { Domain::IPV6 } else { Domain::IPV4 };
    let socket = Socket::new(domain, Type::STREAM, Some(Protocol::TCP))?;
    socket.set_reuse_address(true)?;
    if addr.is_ipv6() {
        let _ = socket.set_only_v6(false);
    }
    socket.set_nonblocking(true)?;
    socket.bind(&addr.into())?;
    socket.listen(64)?;
    Ok(TcpListener::from_std(socket.into())?)
}

/// serve Prometheus scrapes on the configured address until shutdown is signalled.
pub async fn serve(
    addr: SocketAddr,
    render: Arc<dyn Fn() -> String + Send + Sync>,
    mut stop: watch::Receiver<bool>,
) -> anyhow::Result<()> {
    let listener =
        bind(addr).with_context(|| format!("bind metrics listener on {addr}"))?;
    log!(info, "serving prometheus metrics", address = addr.to_string());
    loop {
        let stream = tokio::select! {
            biased;
            _ = stop.changed() => if *stop.borrow_and_update() { break } else { continue },
            accepted = listener.accept() => match accepted {
                Ok((stream, _)) => stream,
                Err(error) => {
                    log!(warn, "metrics accept failed", error = error.to_string());
                    tokio::time::sleep(Duration::from_millis(100)).await;
                    continue;
                }
            }
        };
        let render = render.clone();
        tokio::spawn(async move {
            let service = service_fn(move |req: Request<Incoming>| {
                let render = render.clone();
                async move {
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
                    Ok::<_, std::convert::Infallible>(response)
                }
            });
            let _ = tokio::time::timeout(
                Duration::from_secs(5),
                http1::Builder::new().serve_connection(TokioIo::new(stream), service),
            )
            .await;
        });
    }
    Ok(())
}
