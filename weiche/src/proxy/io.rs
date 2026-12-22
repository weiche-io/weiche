//! drive HTTP and TLS with owned TCP completions on the local worker.
mod handshake;
mod tls;
mod transport;

pub use handshake::AcceptedTls;
pub use tls::TlsIo;

use super::super::traffic::{Event, Flow, Protocol};
use bytes::BytesMut;
use std::{
    io,
    net::Shutdown,
    pin::Pin,
    task::{Context, Poll, ready},
};
use stellio::net::{Recv, TcpStream};

/// outstanding receive retained across protocol events, timeouts and writer wakes.
#[derive(Default)]
pub struct Receiver(Option<Recv>);

impl Receiver {
    /// lend only the unused tail. the codec can still consume its existing prefix
    /// while the kernel fills the next window.
    fn receive(
        &mut self,
        cx: &mut Context<'_>,
        socket: &TcpStream,
        buf: &mut BytesMut,
        window: usize,
    ) -> Poll<io::Result<usize>> {
        let pending = self.0.get_or_insert_with(|| {
            buf.reserve(window);
            socket.recv_limit(buf.split_off(buf.len()), window)
        });
        let result = ready!(Pin::new(pending).poll(cx));
        self.0 = None;
        let (tail, n) = result?;
        buf.unsplit(tail);
        Poll::Ready(Ok(n))
    }
}

/// worker-local HTTP transport covering plain TCP and encrypted records.
pub enum Io {
    /// cleartext socket with optional downstream accounting and a live receive.
    Plain(TcpStream, Flow, Receiver),
    /// rustls session with independent ciphertext operations.
    Tls(Box<TlsIo>),
}

impl Io {
    /// build a plain HTTP transport over an established socket.
    pub fn plain(stream: TcpStream) -> Self {
        Self::Plain(stream, Flow::default(), Receiver::default())
    }

    /// keep upstream connections and metrics sockets outside downstream sampling.
    pub fn downstream(stream: TcpStream) -> Self {
        Self::Plain(stream, Flow::open(Protocol::Http), Receiver::default())
    }

    /// retain handshake read-ahead for the HTTP codec.
    pub fn tls(stream: TlsIo) -> Self {
        Self::Tls(Box::new(stream))
    }

    /// append a completed receive or buffered TLS plaintext to the codec window.
    pub fn receive(
        &mut self,
        cx: &mut Context<'_>,
        buf: &mut BytesMut,
        window: usize,
    ) -> Poll<io::Result<usize>> {
        match self {
            Self::Tls(tls) => tls.plaintext(cx, buf, window),
            Self::Plain(socket, flow, rx) => {
                let n = ready!(rx.receive(cx, socket, buf, window))?;
                flow.read(n);
                Poll::Ready(Ok(n))
            }
        }
    }

    /// drain close_notify before handing the caller an independent FIN operation.
    pub fn finish(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<io::Result<impl Future<Output = io::Result<()>> + use<>>> {
        let (socket, flow) = match self {
            Self::Tls(tls) => (ready!(tls.close_notify(cx))?, Flow::default()),
            Self::Plain(socket, flow, _) => (&*socket, flow.clone()),
        };
        let shutdown = socket.shutdown(Shutdown::Write);
        Poll::Ready(Ok(async move {
            match shutdown.await {
                Err(e) if e.kind() == io::ErrorKind::NotConnected => {}
                result => result?,
            }
            flow.record(Event::DownEof, 0);
            Ok(())
        }))
    }
}
