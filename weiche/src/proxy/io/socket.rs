//! plain HTTP transport on a worker-local nonblocking socket.
use super::super::super::traffic::{Event, Flow};
use socket2::SockRef;
use std::{
    io::{self, IoSlice, Write as _},
    net::{self, Shutdown},
    pin::Pin,
    task::{Context, Poll, ready},
};
use stellio::net::{PollSocket, TcpStream};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

/// keep independent read and write registrations across polls.
pub struct PlainIo {
    /// one worker owns both readiness registrations.
    socket: PollSocket<net::TcpStream>,
    /// empty for the backend pool and metrics.
    pub trace: Flow,
}

impl PlainIo {
    /// adopt the stream without duplicating the file descriptor.
    pub fn new(stream: TcpStream) -> Self {
        Self { socket: stream.into_poll(), trace: Flow::default() }
    }
}

impl AsyncRead for PlainIo {
    /// receive directly into the unfilled portion of the read buffer.
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        if buf.remaining() == 0 {
            return Poll::Ready(Ok(()));
        }
        let n = ready!(self.socket.poll_read(cx, |socket| {
            // safety: recv only writes the uninitialized region during this call.
            SockRef::from(socket).recv(unsafe { buf.unfilled_mut() })
        }))?;
        // safety: recv initialized exactly the prefix it reported.
        unsafe { buf.assume_init(n) };
        buf.advance(n);
        self.trace.read(n);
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
        let n = ready!(self.socket.poll_write(cx, |mut socket| socket.write(buf)))?;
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
        let n =
            ready!(self.socket.poll_write(cx, |mut socket| socket.write_vectored(bufs)))?;
        if n > 0 {
            self.trace.record(Event::Down, n);
        }
        Poll::Ready(Ok(n))
    }

    fn is_write_vectored(&self) -> bool {
        true
    }

    /// the adapter never retains user data across polls.
    fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }

    /// close only the write half, keeping the read half available for tunnels.
    fn poll_shutdown(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        let result = match self.socket.get_ref().shutdown(Shutdown::Write) {
            Err(e) if e.kind() == io::ErrorKind::NotConnected => Ok(()),
            other => other,
        };
        if result.is_ok() {
            self.trace.record(Event::DownEof, 0);
        }
        Poll::Ready(result)
    }
}
