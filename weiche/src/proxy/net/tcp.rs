//! accept Gateway TCP connections and relay streams with bidirectional half-close.
mod protocol;
use super::steering::Ingress;
pub use protocol::http2;

use super::super::super::{
    log,
    traffic::{Flow, Protocol},
};
use super::super::{
    admission::{Admission, Permit},
    config::{RuntimeConfig, TcpConfig},
    net::route::{StreamRoute, TlsSocket},
    worker::{Drain, Task, Worker},
};
pub use super::listen_tcp as listen;
use bytes::{Bytes, BytesMut};
use futures::{FutureExt, StreamExt, stream::FuturesUnordered};
use rustls::pki_types::DnsName;
use std::{io, net::SocketAddr, rc::Rc, sync::Arc, time::Duration};
use stellio::{
    net::{BufResult, TcpListener, TcpStream},
    time,
};
use tokio::sync::watch;

/// bound the time a PROXY header can hold a downstream admission permit.
pub const PROXY_HEADER_TIMEOUT: Duration = Duration::from_secs(5);
/// give a TCP peer time to send a header before connecting to a server-first backend.
pub const SERVER_FIRST_PROBE: Duration = Duration::from_millis(250);

/// prepare a downstream TCP stream and return its effective client address.
pub async fn client_addr(
    stream: &TcpStream,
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

/// bind and drive the accept loop on this worker.
pub fn serve<T: 'static>(
    worker: &Worker,
    address: SocketAddr,
    mut routes: watch::Receiver<T>,
    first_byte_timeout: Duration,
    forward: impl AsyncFn(
        Ingress,
        TcpStream,
        watch::Receiver<T>,
        &RuntimeConfig,
    ) -> io::Result<()>
    + 'static,
) -> io::Result<Task> {
    let socket = listen(address, &worker.runtime.tcp, worker.id)?;
    let config = worker.runtime.clone();
    let admission = worker.admission.clone();
    let protocol_enabled = worker.proxy_protocol.clone();
    let directory = worker.group.steering.clone();
    let id = worker.id;
    Ok(async move {
        let mut connections = FuturesUnordered::new();
        let forward = Rc::new(forward);
        let result = accept(
            &admission,
            socket,
            &mut routes,
            &mut connections,
            |(client, peer), routes, permit| {
                let routes = routes.clone();
                let config = config.clone();
                let forward = forward.clone();
                let enabled = protocol_enabled.get();
                let directory = directory.clone();
                let accepted = std::time::Instant::now();
                async move {
                    let Ok(_) =
                        client_addr(&client, peer, enabled, first_byte_timeout).await
                    else {
                        return;
                    };
                    let ingress = Ingress { directory, id, permit, accepted };
                    if let Err(error) = forward(ingress, client, routes, &config).await {
                        log!(
                            debug,
                            "stream relay failed",
                            peer = peer.to_string(),
                            error = error.to_string()
                        );
                    }
                }
            },
        )
        .await;
        (result, drain(connections, config.connection_drain_timeout))
    }
    .boxed_local())
}

/// the worker polls this alongside replacement listeners, under its own cutoff.
pub fn drain<F: Future<Output = ()> + 'static>(
    mut connections: FuturesUnordered<F>,
    grace: Duration,
) -> Option<Drain> {
    if connections.is_empty() {
        return None;
    }
    let end = std::time::Instant::now() + grace;
    Some(
        async move {
            let _ = time::timeout_at(end, async {
                while connections.next().await.is_some() {}
            })
            .await;
        }
        .boxed_local(),
    )
}

/// linux may surface a pending connection's network error from accept(2).
fn peer_error(error: &io::Error) -> bool {
    let Some(code) = error.raw_os_error() else { return false };
    [
        libc::ECONNABORTED,
        libc::ECONNRESET,
        libc::ETIMEDOUT,
        libc::ENETDOWN,
        libc::EPROTO,
        libc::ENOPROTOOPT,
        libc::EHOSTDOWN,
        libc::ENONET,
        libc::EHOSTUNREACH,
        libc::EOPNOTSUPP,
        libc::ENETUNREACH,
    ]
    .contains(&code)
}

/// own the socket only while accepting. a retired listener must leave the
/// reuseport group before the caller drains its established connections.
pub async fn accept<T, F: Future<Output = ()>>(
    admission: &Arc<Admission>,
    listener: TcpListener,
    routes: &mut watch::Receiver<T>,
    connections: &mut FuturesUnordered<F>,
    mut admit: impl FnMut((TcpStream, SocketAddr), &watch::Receiver<T>, Permit) -> F,
) -> io::Result<()> {
    let mut accepting = std::pin::pin!(listener.accept());
    let mut accepted = 0;
    loop {
        let result = tokio::select! {
            biased;
            changed = routes.changed() => {
                if changed.is_err() { return Ok(()) }
                continue;
            }
            Some(()) = connections.next(), if !connections.is_empty() => continue,
            result = &mut accepting => result,
        };
        accepting.set(listener.accept());
        match result {
            Ok(pair) => {
                if let Some(permit) = admission.acquire() {
                    connections.push(admit(pair, routes, permit));
                }
            }
            // count failed peers against the same fairness budget as new connections.
            Err(error) if peer_error(&error) => {}
            Err(error) => return Err(error),
        }
        // a full backlog must not starve handshake, timer and cancellation tasks.
        accepted += 1;
        if accepted == 32 {
            accepted = 0;
            stellio::yield_now().await;
        }
    }
}

/// select the backend for an opaque TCP stream before opening its upstream connection.
pub async fn forward(
    ingress: Ingress,
    client: TcpStream,
    routes: watch::Receiver<Arc<StreamRoute>>,
    config: &RuntimeConfig,
) -> io::Result<()> {
    let Some(address) = routes.borrow().select() else { return Ok(()) };
    ingress
        .relay(client, address, config.tcp, Bytes::new(), Flow::open(Protocol::Tcp))
        .await
}

/// open an upstream on the current worker.
pub async fn connect(address: SocketAddr, tcp: &TcpConfig) -> io::Result<TcpStream> {
    let stream =
        time::timeout(tcp.connect_timeout, TcpStream::connect(address)).await??;
    stream.set_nodelay(tcp.nodelay)?;
    Ok(stream)
}

/// maximum bytes retained on the wire, including all handshake record headers.
const MAX_FLIGHT: usize = 16 * 1024 + 5;

/// inspect SNI under the handshake deadline, then select from the current listener table.
pub async fn passthrough(
    ingress: Ingress,
    client: TcpStream,
    routes: watch::Receiver<Arc<TlsSocket>>,
    config: &RuntimeConfig,
) -> io::Result<()> {
    let trace = Flow::open(Protocol::Passthrough);
    let (prefix, host) =
        time::timeout(config.tls_handshake_timeout, client_hello(&client, &trace))
            .await
            .map_err(|_| io::ErrorKind::TimedOut)??;
    if routes.has_changed().is_err() {
        return Ok(());
    }
    let Some(address) = routes.borrow().select(&host) else { return Ok(()) };
    ingress.relay(client, address, config.tcp, prefix, trace).await
}

/// account for the original reads, including a truncated handshake. the
/// upstream replay must not count these bytes a second time.
async fn read_prefix(
    reader: &TcpStream,
    mut wire: BytesMut,
    end: usize,
    trace: &Flow,
) -> io::Result<BytesMut> {
    wire.reserve(end - wire.len());
    while wire.len() < end {
        let remaining = end - wire.len();
        let BufResult(result, buf) = reader.recv_limit(wire, remaining).await;
        wire = buf;
        let n = result?;
        trace.read(n);
        // only a complete TLS record can be replayed upstream.
        if n == 0 {
            return Err(io::ErrorKind::UnexpectedEof.into());
        }
    }
    Ok(wire)
}

/// assemble a fragmented handshake only when the first record is incomplete.
async fn client_hello(reader: &TcpStream, trace: &Flow) -> io::Result<(Bytes, String)> {
    let invalid = io::ErrorKind::InvalidData;
    let mut wire = BytesMut::with_capacity(1024);
    let mut fragments = Vec::new();
    loop {
        let start = wire.len() + 5;
        if start > MAX_FLIGHT {
            return Err(invalid.into());
        }
        wire = read_prefix(reader, wire, start, trace).await?;
        let [22, 3, 0..=3, high, low] = wire[start - 5..start] else {
            return Err(invalid.into());
        };
        let size = usize::from(u16::from_be_bytes([high, low]));
        let end = start + size;
        if size == 0 || end > MAX_FLIGHT {
            return Err(invalid.into());
        }
        wire = read_prefix(reader, wire, end, trace).await?;
        let payload = &wire[start..end];
        let hello = if fragments.is_empty() {
            payload
        } else {
            fragments.extend_from_slice(payload);
            fragments.as_slice()
        };
        if hello[0] != 1 {
            return Err(invalid.into());
        }
        if let [_, a, b, c, body @ ..] = hello {
            let size = u32::from_be_bytes([0, *a, *b, *c]) as usize;
            if size + 4 > MAX_FLIGHT - 5 {
                return Err(invalid.into());
            }
            if let Some(body) = body.get(..size) {
                let host = server_name(body).ok_or(invalid)?.to_owned();
                return Ok((wire.freeze(), host));
            }
        }
        if fragments.is_empty() {
            fragments.extend_from_slice(payload);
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
