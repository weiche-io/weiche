//! adapt Stellio sockets for worker-local HTTP and TLS connections.
mod handshake;
mod tls;
mod transport;

pub use handshake::AcceptedTls;
pub use tls::TlsIo;

use super::super::traffic::{Event, Flow, Protocol};
use std::{
    io::{self, IoSlice},
    pin::Pin,
    task::{Context, Poll, ready},
};
use stellio::net::TcpStream;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

/// worker-local HTTP transport covering plain TCP and io_uring TLS connections.
pub enum Io {
    /// cleartext socket with optional downstream accounting.
    Plain(TcpStream, Flow),
    /// encrypted socket adapter.
    Tls(Box<TlsIo>),
}

impl Io {
    /// build a plain HTTP transport over an established socket.
    pub fn plain(stream: TcpStream) -> Self {
        Self::Plain(stream, Flow::default())
    }

    /// keep upstream connections and metrics sockets outside downstream sampling.
    pub fn downstream(stream: TcpStream) -> Self {
        Self::Plain(stream, Flow::open(Protocol::Http))
    }

    /// wrap a completed io_uring TLS transport.
    pub fn tls(stream: TlsIo) -> Self {
        Self::Tls(Box::new(stream))
    }
}

impl AsyncRead for Io {
    /// measure only the newly filled bytes. TLS accounts for ciphertext separately.
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Self::Tls(tls) => Pin::new(tls).poll_read(cx, buf),
            Self::Plain(stream, flow) => {
                let before = buf.filled().len();
                // an empty destination cannot distinguish a no-op from EOF.
                if buf.remaining() != 0 {
                    ready!(Pin::new(stream).poll_read(cx, buf))?;
                    flow.read(buf.filled().len() - before);
                }
                Poll::Ready(Ok(()))
            }
        }
    }
}

impl AsyncWrite for Io {
    /// record only bytes accepted by the transport.
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        match self.get_mut() {
            Self::Tls(tls) => Pin::new(tls).poll_write(cx, buf),
            Self::Plain(stream, flow) => sent(flow, Pin::new(stream).poll_write(cx, buf)),
        }
    }

    /// preserve gathering writes for both HTTP transports.
    fn poll_write_vectored(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        match self.get_mut() {
            Self::Tls(tls) => Pin::new(tls).poll_write_vectored(cx, bufs),
            Self::Plain(stream, flow) => {
                sent(flow, Pin::new(stream).poll_write_vectored(cx, bufs))
            }
        }
    }

    /// both TCP and rustls implement vectored writes.
    fn is_write_vectored(&self) -> bool {
        true
    }

    /// flush pending records before completing an exchange.
    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Self::Tls(tls) => Pin::new(tls).poll_flush(cx),
            Self::Plain(stream, _) => Pin::new(stream).poll_flush(cx),
        }
    }

    /// record the cleartext FIN after write shutdown succeeds.
    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Self::Tls(tls) => Pin::new(tls).poll_shutdown(cx),
            Self::Plain(stream, flow) => {
                ready!(Pin::new(stream).poll_shutdown(cx))?;
                flow.record(Event::DownEof, 0);
                Poll::Ready(Ok(()))
            }
        }
    }
}

/// omit empty stream writes from the downstream trace.
fn sent(flow: &Flow, result: Poll<io::Result<usize>>) -> Poll<io::Result<usize>> {
    let n = ready!(result)?;
    if n > 0 {
        flow.record(Event::Down, n);
    }
    Poll::Ready(Ok(n))
}
