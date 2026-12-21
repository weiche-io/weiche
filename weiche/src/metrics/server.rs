//! serve Prometheus scrapes over a dual-stack HTTP/1.1 listener.
use super::super::{
    affinity, log,
    proxy::{Alarm, PlainIo},
};
use anyhow::Context as _;
use bytes::Bytes;
use http::{Method, Request, Response, StatusCode, header};
use http_body_util::Full;
use hyper::{
    body::{Body as _, Incoming},
    rt::{Read, ReadBuf, ReadBufCursor, Write},
    server::conn::http1,
    service::service_fn,
};
use socket2::{Domain, Protocol, Socket, Type};
use std::{
    cell::RefCell,
    convert::Infallible,
    env::{self, VarError},
    future::{Future, poll_fn, ready},
    io::{self, IoSlice},
    mem::DropGuard,
    net::SocketAddr,
    pin::{Pin, pin},
    rc::Rc,
    sync::mpsc,
    task::{Context, Poll, ready},
    thread,
    time::{Duration, Instant},
};
use stellio::{Runtime, net::TcpListener, spawn, time::sleep};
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
                // metrics uses readiness only. reserve the minimum relay budget so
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
    let render = Rc::new(render);
    loop {
        let stream = match listener.accept().await {
            Ok((stream, _)) => hyper_util::rt::TokioIo::new(PlainIo::new(stream)),
            Err(error) => {
                log!(warn, "metrics accept failed", error = error.to_string());
                sleep(ACCEPT_RETRY).await;
                continue;
            }
        };
        spawn(serve_connection(stream, render.clone())).detach();
    }
}

/// track reads on the metrics socket until hyper parses a request header.
struct ScrapeIo<'a> {
    stream: hyper_util::rt::TokioIo<PlainIo>,
    reads: &'a RefCell<ReadState>,
}

struct ReadState {
    header: HeaderRead,
    /// last bytes received, including any pipelined bytes read with a header.
    tail: [u8; 3],
}

/// distinguish an idle keep-alive read from an in-flight header or response.
enum HeaderRead {
    Idle,
    Reading(Alarm),
    Responding { bodyless: bool },
}

impl Read for ScrapeIo<'_> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        mut buf: ReadBufCursor<'_>,
    ) -> Poll<io::Result<()>> {
        // safety: plain reads only initialize bytes in the cursor's unfilled region.
        let mut read = ReadBuf::uninit(unsafe { buf.as_mut() });
        ready!(Pin::new(&mut self.stream).poll_read(cx, read.unfilled()))?;
        let received = read.filled();
        let mut reads = self.reads.borrow_mut();
        let tail_len = reads.tail.len();
        let end = &received[received.len().saturating_sub(tail_len)..];
        reads.tail.rotate_left(end.len());
        reads.tail[tail_len - end.len()..].copy_from_slice(end);
        // idle keep-alive reads wait for input before starting another deadline.
        if !received.is_empty() && matches!(reads.header, HeaderRead::Idle) {
            reads.header =
                HeaderRead::Reading(Alarm::at(Instant::now() + HEADER_READ_TIMEOUT));
        }
        let len = received.len();
        // safety: the inner read initialized exactly the prefix reported by `filled`.
        unsafe { buf.advance(len) };
        Poll::Ready(Ok(()))
    }
}

impl Write for ScrapeIo<'_> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.stream).poll_write(cx, buf)
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.stream).poll_write_vectored(cx, bufs)
    }

    fn is_write_vectored(&self) -> bool {
        self.stream.is_write_vectored()
    }

    fn poll_flush(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<io::Result<()>> {
        ready!(Pin::new(&mut self.stream).poll_flush(cx))?;
        let mut reads = self.reads.borrow_mut();
        if let HeaderRead::Responding { bodyless } = reads.header {
            // after a bodyless request, bytes beyond the last header terminator
            // can already be buffered in hyper as part of the next request.
            let partial_header =
                bodyless && reads.tail != *b"\n\r\n" && !reads.tail.ends_with(b"\n\n");
            reads.header = if partial_header {
                HeaderRead::Reading(Alarm::at(Instant::now() + HEADER_READ_TIMEOUT))
            } else {
                HeaderRead::Idle
            };
        }
        Poll::Ready(Ok(()))
    }

    fn poll_shutdown(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_shutdown(cx)
    }
}

/// serve one HTTP/1.1 connection and cancel reads that stall mid-header.
async fn serve_connection(
    stream: hyper_util::rt::TokioIo<PlainIo>,
    render: Rc<impl Fn() -> String>,
) {
    // require the first request to arrive promptly on a newly accepted socket.
    let reads = RefCell::new(ReadState {
        header: HeaderRead::Reading(Alarm::at(Instant::now() + HEADER_READ_TIMEOUT)),
        tail: [0; 3],
    });
    let io = ScrapeIo { stream, reads: &reads };
    let service = service_fn(|req: Request<Incoming>| {
        reads.borrow_mut().header =
            HeaderRead::Responding { bodyless: req.body().is_end_stream() };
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
    // hyper's header timeout also runs while a keep-alive socket is idle.
    let mut connection = pin!(
        http1::Builder::new()
            .header_read_timeout(None)
            .serve_connection(io, service)
    );
    poll_fn(|cx| {
        if connection.as_mut().poll(cx).is_ready() {
            return Poll::Ready(());
        }
        if let HeaderRead::Reading(timer) = &mut reads.borrow_mut().header {
            ready!(Pin::new(timer).poll(cx));
            return Poll::Ready(());
        }
        Poll::Pending
    })
    .await;
}
