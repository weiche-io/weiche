//! accept Gateway TCP connections and relay streams with bidirectional half-close.
mod protocol;

use super::super::super::{
    log,
    traffic::{Event, Flow, Protocol},
};
use super::super::{
    super::ir::{StreamRoute, TlsSocket},
    admission::Permit,
    config::{RuntimeConfig, TcpConfig},
    worker::{Task, Worker},
};
pub use super::listen_tcp as listen;
use compio::{
    BufResult,
    buf::{IntoInner, IoBuf, IoBufExt, IoBufMut},
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, copy},
    net::{TcpListener, TcpStream},
    runtime::time::timeout,
    tls::rustls::pki_types::DnsName,
};
use futures::{FutureExt, Stream, StreamExt, stream::FuturesUnordered};
use std::{io, net::SocketAddr, rc::Rc, sync::Arc, time::Duration};
use tokio::sync::watch;

/// bound the time a PROXY header can hold a downstream admission permit.
pub const PROXY_HEADER_TIMEOUT: Duration = Duration::from_secs(5);
/// give a TCP peer time to send a header before connecting to a server-first backend.
pub const SERVER_FIRST_PROBE: Duration = Duration::from_millis(250);

/// prepare a downstream TCP stream and return its effective client address.
pub async fn client_addr(
    stream: &mut TcpStream,
    peer: SocketAddr,
    proxy_protocol: bool,
    first_byte_timeout: Duration,
) -> io::Result<SocketAddr> {
    if !proxy_protocol {
        return Ok(peer);
    }
    protocol::read(stream, peer, first_byte_timeout)
        .await
        .inspect_err(|error| {
            log!(
                debug,
                "proxy protocol header failed",
                peer = peer.to_string(),
                error = error.to_string()
            );
        })
}

/// serve a stream socket and keep the worker resources alive in its accept loop.
pub fn serve<T: 'static>(
    worker: &Rc<Worker>,
    socket: TcpListener,
    mut routes: watch::Receiver<T>,
    first_byte_timeout: Duration,
    forward: impl AsyncFn(TcpStream, watch::Receiver<T>, &RuntimeConfig) -> io::Result<()>
    + 'static,
) -> Task {
    let worker = worker.clone();
    async move {
        let mut connections = FuturesUnordered::new();
        let result = accept(
            &worker,
            socket,
            &mut routes,
            &mut connections,
            |(mut client, peer), routes, permit, tasks| {
                let routes = routes.clone();
                let forward = &forward;
                let config = &worker.runtime;
                let proxy_protocol = worker.proxy_protocol.get();
                tasks.push(async move {
                    let _permit = permit;
                    if client_addr(&mut client, peer, proxy_protocol, first_byte_timeout)
                        .await
                        .is_ok()
                    {
                        let _ = forward(client, routes, config).await;
                    }
                });
            },
        )
        .await;
        let _ = timeout(worker.runtime.connection_drain_timeout, async {
            while connections.next().await.is_some() {}
        })
        .await;
        result
    }
    .boxed_local()
}

/// keep the same compio accept pending across route changes and connection completions.
pub async fn accept<T, S: Stream + Unpin>(
    worker: &Worker,
    socket: TcpListener,
    routes: &mut watch::Receiver<T>,
    tasks: &mut S,
    mut admit: impl FnMut((TcpStream, SocketAddr), &watch::Receiver<T>, Permit, &mut S),
) -> io::Result<()> {
    let mut accepting = std::pin::pin!(socket.accept());
    loop {
        let pair = tokio::select! {
            biased;
            changed = routes.changed() => {
                if changed.is_err() { return Ok(()) }
                continue;
            }
            // both task streams have an exact size, including the empty HTTP queue.
            Some(_) = tasks.next(), if tasks.size_hint().1 != Some(0) => continue,
            result = &mut accepting => result?,
        };
        accepting.set(socket.accept());
        if let Some(permit) = worker.admission.acquire() {
            admit(pair, routes, permit, tasks);
        }
    }
}

/// select the backend for an opaque TCP stream before opening its upstream connection.
pub async fn forward(
    client: TcpStream,
    routes: watch::Receiver<Arc<StreamRoute>>,
    config: &RuntimeConfig,
) -> io::Result<()> {
    let Some(address) = routes.borrow().select() else { return Ok(()) };
    relay(client, address, &config.tcp, Vec::new(), Flow::open(Protocol::Tcp)).await
}

/// open a backend stream with the same TCP policy for raw and HTTP connections.
pub async fn connect(address: SocketAddr, tcp: &TcpConfig) -> io::Result<TcpStream> {
    let stream = timeout(tcp.connect_timeout, TcpStream::connect(address))
        .await
        .map_err(|_| io::ErrorKind::TimedOut)??;
    stream.set_nodelay(tcp.nodelay)?;
    Ok(stream)
}

/// observe only the downstream Compio half so each byte is counted once.
struct Observed<'a, T>(&'a mut T, &'a Flow);

impl<T: AsyncRead> AsyncRead for Observed<'_, T> {
    /// include the original reads used to parse a fragmented ClientHello.
    async fn read<B: IoBufMut>(&mut self, buf: B) -> BufResult<usize, B> {
        let result = self.0.read(buf).await;
        if let Ok(n) = result.0 {
            self.1.read(n);
        }
        result
    }
}

impl<T: AsyncWrite> AsyncWrite for Observed<'_, T> {
    /// count only the bytes accepted by this write, including short writes.
    async fn write<B: IoBuf>(&mut self, buf: B) -> BufResult<usize, B> {
        let result = self.0.write(buf).await;
        if let Ok(n) = result.0
            && n != 0
        {
            self.1.record(Event::Down, n);
        }
        result
    }
    /// preserve the copy helper's flush behavior.
    async fn flush(&mut self) -> io::Result<()> {
        self.0.flush().await
    }
    /// report the downstream FIN after a successful half-close.
    async fn shutdown(&mut self) -> io::Result<()> {
        self.0.shutdown().await?;
        self.1.record(Event::DownEof, 0);
        Ok(())
    }
}

/// send any consumed prefix verbatim before relaying both halves of the stream.
async fn relay(
    client: TcpStream,
    address: SocketAddr,
    tcp: &TcpConfig,
    prefix: Vec<u8>,
    trace: Flow,
) -> io::Result<()> {
    client.set_nodelay(tcp.nodelay)?;
    let mut upstream = connect(address, tcp).await?;
    if !prefix.is_empty() {
        upstream.write_all(prefix).await.0?;
    }
    let (mut cr, mut cw) = client.split();
    let (mut ur, mut uw) = upstream.split();
    // compio copy flushes and shuts down its writer at EOF while the reverse copy continues.
    if trace.sampled() {
        let mut reader = Observed(&mut cr, &trace);
        let mut writer = Observed(&mut cw, &trace);
        futures::try_join!(copy(&mut reader, &mut uw), copy(&mut ur, &mut writer))?;
    } else {
        futures::try_join!(copy(&mut cr, &mut uw), copy(&mut ur, &mut cw))?;
    }
    Ok(())
}

/// maximum bytes retained on the wire, including all handshake record headers.
const MAX_FLIGHT: usize = 16 * 1024 + 5;

/// inspect SNI under the handshake deadline, then select from the current listener table.
pub async fn passthrough(
    mut client: TcpStream,
    routes: watch::Receiver<Arc<TlsSocket>>,
    config: &RuntimeConfig,
) -> io::Result<()> {
    let trace = Flow::open(Protocol::Passthrough);
    let mut reader = Observed(&mut client, &trace);
    let (prefix, host) = timeout(config.tls_handshake_timeout, client_hello(&mut reader))
        .await
        .map_err(|_| io::ErrorKind::TimedOut)??;
    if routes.has_changed().is_err() {
        return Ok(());
    }
    let Some(address) = routes.borrow().select(&host) else { return Ok(()) };
    relay(client, address, &config.tcp, prefix, trace).await
}

/// assemble the first handshake across records while retaining every byte for replay.
async fn client_hello(reader: &mut impl AsyncRead) -> io::Result<(Vec<u8>, String)> {
    let invalid = io::ErrorKind::InvalidData;
    let mut wire = Vec::new();
    let mut hello = Vec::new();
    loop {
        let BufResult(read, header) = reader.read_exact([0; 5]).await;
        read?;
        let [22, 3, 0..=3, high, low] = header else { return Err(invalid.into()) };
        let size = usize::from(u16::from_be_bytes([high, low]));
        let start = wire.len() + header.len();
        let end = start + size;
        if size == 0 || end > MAX_FLIGHT {
            return Err(invalid.into());
        }
        wire.reserve(header.len() + size);
        wire.extend_from_slice(&header);
        let BufResult(read, record) = reader.read_exact(wire.slice(start..end)).await;
        read?;
        wire = record.into_inner();
        hello.extend_from_slice(&wire[start..end]);
        if hello[0] != 1 {
            return Err(invalid.into());
        }
        if let [_, a, b, c, body @ ..] = hello.as_slice() {
            let size = u32::from_be_bytes([0, *a, *b, *c]) as usize;
            if size + 4 > MAX_FLIGHT - 5 {
                return Err(invalid.into());
            }
            if let Some(body) = body.get(..size) {
                let host = server_name(body).ok_or(invalid)?;
                return Ok((wire, host.to_owned()));
            }
        }
    }
}

/// consume a two-byte length and its complete payload.
fn vector<'a>(bytes: &mut &'a [u8]) -> Option<&'a [u8]> {
    let len = u16::from_be_bytes(*bytes.split_off(..2)?.as_array()?);
    bytes.split_off(..usize::from(len))
}

/// extract the DNS host_name from a complete ClientHello, validating all vector boundaries.
fn server_name(mut body: &[u8]) -> Option<&str> {
    let [3, 0..=3] = body.split_off(..2)? else { return None };
    body.split_off(..32)?; // skip random.
    let session = usize::from(*body.split_off_first()?);
    if session > 32 {
        return None;
    }
    body.split_off(..session)?;
    let ciphers = vector(&mut body)?;
    if ciphers.is_empty() || !ciphers.len().is_multiple_of(2) {
        return None;
    }
    let compression = usize::from(*body.split_off_first()?);
    if compression == 0 {
        return None;
    }
    body.split_off(..compression)?;
    if body.is_empty() {
        return Some("");
    }
    let mut extensions = vector(&mut body)?;
    if !body.is_empty() {
        return None;
    }
    let mut hostname = None;
    while !extensions.is_empty() {
        let kind = extensions.split_off(..2)?;
        let mut data = vector(&mut extensions)?;
        if kind != [0, 0] {
            continue;
        }
        let mut names = vector(&mut data)?;
        if names.is_empty() || !data.is_empty() || hostname.is_some() {
            return None;
        }
        hostname = Some("");
        while !names.is_empty() {
            let kind = *names.split_off_first()?;
            let name = vector(&mut names)?;
            if kind == 0 {
                if hostname != Some("") {
                    return None;
                }
                let name = std::str::from_utf8(name).ok()?;
                DnsName::try_from(name).ok()?;
                hostname = Some(name);
            }
        }
    }
    Some(hostname.unwrap_or(""))
}
