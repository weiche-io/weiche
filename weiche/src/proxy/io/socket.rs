//! plain HTTP transport on a worker-local nonblocking socket.
use super::super::super::traffic::{Event, Flow};
use std::{
    io::{self, IoSlice},
    pin::Pin,
    task::{Context, Poll, ready},
};
use stellio::net::TcpStream;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

/// keep independent read and write registrations across polls.
pub struct PlainIo {
    /// one worker owns both readiness registrations.
    socket: TcpStream,
    /// empty for the backend pool and metrics.
    pub trace: Flow,
}

impl PlainIo {
    /// adopt the stream without duplicating the file descriptor.
    pub fn new(stream: TcpStream) -> Self {
        Self { socket: stream, trace: Flow::default() }
    }
}

impl AsyncRead for PlainIo {
    /// receive directly into the unfilled portion of the read buffer.
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let before = buf.filled().len();
        // an empty destination cannot distinguish a no-op from peer EOF.
        if buf.remaining() != 0 {
            ready!(Pin::new(&mut self.socket).poll_read(cx, buf))?;
            self.trace.read(buf.filled().len() - before);
        }
        Poll::Ready(Ok(()))
    }
}

impl AsyncWrite for PlainIo {
    /// report only bytes accepted by the socket.
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let n = ready!(Pin::new(&mut self.socket).poll_write(cx, buf))?;
        if n > 0 {
            self.trace.record(Event::Down, n);
        }
        Poll::Ready(Ok(n))
    }

    /// send multiple slices in the same syscall.
    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        let n = ready!(Pin::new(&mut self.socket).poll_write_vectored(cx, bufs))?;
        if n > 0 {
            self.trace.record(Event::Down, n);
        }
        Poll::Ready(Ok(n))
    }

    fn is_write_vectored(&self) -> bool {
        self.socket.is_write_vectored()
    }

    /// forward flush without recording additional bytes.
    fn poll_flush(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.socket).poll_flush(cx)
    }

    /// record FIN only after the socket has completed write shutdown.
    fn poll_shutdown(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<io::Result<()>> {
        ready!(Pin::new(&mut self.socket).poll_shutdown(cx))?;
        self.trace.record(Event::DownEof, 0);
        Poll::Ready(Ok(()))
    }
}
