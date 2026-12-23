//! drive HTTP and TLS with owned TCP completions on the local worker.
mod handshake;
mod tls;
mod transport;

pub use handshake::AcceptedTls;
pub use tls::TlsIo;

use super::{Event, Trace};
use bytes::BytesMut;
use std::{
    cell::RefCell,
    future::poll_fn,
    io,
    pin::Pin,
    rc::Rc,
    task::{Context, Poll, ready},
};
use stellio::net::{self, BufResult, Recv, TcpStream};

/// outstanding receive retained across protocol events, timeouts and writer wakes.
#[derive(Default)]
pub(crate) struct Receiver(Option<Recv>);

impl Receiver {
    /// move an empty window directly into the receive. when the codec still
    /// owns a prefix, lend only the spare tail until the completion arrives.
    fn receive(
        &mut self,
        cx: &mut Context<'_>,
        socket: &net::Reader,
        buf: &mut BytesMut,
        window: usize,
    ) -> Poll<io::Result<usize>> {
        let pending = self.0.get_or_insert_with(|| {
            buf.reserve(window);
            let tail = if buf.is_empty() {
                std::mem::take(buf)
            } else {
                buf.split_off(buf.len())
            };
            socket.recv_limit(tail, window)
        });
        let BufResult(result, tail) = ready!(Pin::new(pending).poll(cx));
        self.0 = None;
        buf.unsplit(tail);
        Poll::Ready(result)
    }
}

/// only encrypted directions share mutable state, since a read can emit records.
pub struct Io {
    /// receive window and any pending operation.
    pub(crate) reader: Reader,
    /// one independent output direction.
    pub(crate) writer: Writer,
}

/// a codec keeps its receive across idle watches and exchange boundaries.
pub(crate) enum Reader {
    Plain(net::Reader, Trace, Receiver),
    Tls(transport::Input, Rc<RefCell<tls::Session>>),
}

/// each HTTP encoder owns its pending batch separately.
pub(crate) enum Writer {
    Plain(net::Writer, Trace),
    Tls(Rc<RefCell<tls::Session>>),
}

impl Io {
    /// build a plain HTTP transport over an established socket.
    pub fn plain(stream: TcpStream) -> Self {
        Self::tcp(stream, Trace::default())
    }

    /// keep upstream connections and metrics sockets outside downstream sampling.
    pub fn downstream(stream: TcpStream, trace: Trace) -> Self {
        Self::tcp(stream, trace)
    }

    fn tcp(stream: TcpStream, flow: Trace) -> Self {
        let (reader, writer) = stream.into_split();
        Self {
            reader: Reader::Plain(reader, flow.clone(), Receiver::default()),
            writer: Writer::Plain(writer, flow),
        }
    }

    /// retain handshake read-ahead for the HTTP codec.
    pub fn tls(stream: TlsIo) -> Self {
        let tls = Rc::new(RefCell::new(stream.session));
        Self {
            reader: Reader::Tls(stream.input, tls.clone()),
            writer: Writer::Tls(tls),
        }
    }
}

impl Reader {
    /// append a completed receive or buffered TLS plaintext to the codec window.
    pub fn receive(
        &mut self,
        cx: &mut Context<'_>,
        buf: &mut BytesMut,
        window: usize,
    ) -> Poll<io::Result<usize>> {
        match self {
            Self::Tls(input, tls) => tls.borrow_mut().plaintext(input, cx, buf, window),
            Self::Plain(socket, flow, rx) => {
                let n = ready!(rx.receive(cx, socket, buf, window))?;
                flow.read(n);
                Poll::Ready(Ok(n))
            }
        }
    }
}

impl Writer {
    /// flush close_notify before submitting FIN without borrowing the TLS session.
    pub async fn shutdown(&self) -> io::Result<()> {
        let shutdown = match self {
            Self::Tls(tls) => {
                poll_fn(|cx| {
                    tls.borrow_mut().close_notify(cx).map_ok(|writer| writer.shutdown())
                })
                .await?
            }
            Self::Plain(writer, _) => writer.shutdown(),
        };
        match shutdown.await {
            Err(e) if e.kind() == io::ErrorKind::NotConnected => {}
            result => result?,
        }
        if let Self::Plain(_, flow) = self {
            flow.record(Event::DownEof, 0);
        }
        Ok(())
    }
}
