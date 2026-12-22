//! adapt rustls plaintext on the same Stellio socket as the handshake.
use super::transport::Transport;
use bytes::BytesMut;
use rustls::Connection;
use std::{
    future::poll_fn,
    io::{self, BufRead, IoSlice, Write},
    sync::Arc,
    task::{Context, Poll, ready},
};
use stellio::net::TcpStream;

/// convert a rustls protocol failure to an invalid-data socket error.
pub fn tls_error(error: rustls::Error) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, error)
}

/// worker-local TLS stream with owned io_uring operations.
pub struct TlsIo {
    /// buffered ciphertext and the underlying socket.
    transport: Transport,
    /// rustls session owning decrypted application data.
    conn: Connection,
    /// whether close_notify has been queued.
    closing: bool,
    /// terminal record error preserved across subsequent reads.
    read_error: Option<Arc<io::Error>>,
}

impl TlsIo {
    /// send the final flight, or a queued fatal alert, before handing the socket back.
    pub async fn handshake(transport: Transport, conn: Connection) -> io::Result<Self> {
        let mut stream = Self { transport, conn, closing: false, read_error: None };
        let result: io::Result<()> = async {
            stream.conn.process_new_packets().map_err(tls_error)?;
            while stream.conn.is_handshaking() {
                poll_fn(|cx| stream.poll_output(cx, false)).await?;
                if !poll_fn(|cx| stream.poll_packet(cx)).await?
                    && stream.conn.is_handshaking()
                {
                    return Err(io::ErrorKind::UnexpectedEof.into());
                }
            }
            Ok(())
        }
        .await;
        let sent = poll_fn(|cx| stream.poll_output(cx, false)).await;
        result?;
        sent?;
        Ok(stream)
    }

    /// return the ALPN protocol negotiated during the TLS handshake.
    pub fn negotiated_alpn(&self) -> Option<&[u8]> {
        self.conn.alpn_protocol()
    }

    /// feed one record fragment to rustls, reporting EOF or close_notify to the handshake.
    fn poll_packet(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<bool>> {
        ready!(self.transport.poll_input(cx))?;
        let n = self.conn.read_tls(&mut self.transport.input)?;
        let state = self.conn.process_new_packets().map_err(tls_error)?;
        Poll::Ready(Ok(n != 0 && !state.peer_has_closed()))
    }

    /// drive pending writes from either half without making reads wait on backpressure.
    pub fn poll_output(
        &mut self,
        cx: &mut Context<'_>,
        from_read: bool,
    ) -> Poll<io::Result<()>> {
        self.transport.poll_send(cx, from_read, |buf| {
            while self.conn.wants_write() {
                self.conn.write_tls(buf)?;
            }
            Ok(())
        })
    }

    /// allow rustls to buffer the next records while the previous send is in flight.
    pub fn write_plaintext(
        &mut self,
        cx: &mut Context<'_>,
        bufs: &[IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        if self.closing {
            return Poll::Ready(Err(io::ErrorKind::BrokenPipe.into()));
        }
        self.transport.check_send()?;
        let mut n = self.conn.writer().write_vectored(bufs)?;
        if n == 0 {
            // rustls has reached its record buffer limit. make room before accepting more.
            let sent = self.poll_output(cx, false)?;
            n = self.conn.writer().write_vectored(bufs)?;
            if n == 0 {
                ready!(sent);
            }
        } else if n >= 32 * 1024 {
            // submit a large batch now. report late send failures on the next poll.
            let _ = self.poll_output(cx, false);
        }
        Poll::Ready(Ok(n))
    }

    /// consume decrypted bytes before asking the kernel for more records.
    pub fn plaintext(
        &mut self,
        cx: &mut Context<'_>,
        buf: &mut BytesMut,
        window: usize,
    ) -> Poll<io::Result<usize>> {
        loop {
            // a peer can send a final reply after closing its read half.
            let _ = self.poll_output(cx, true);
            if let Some(error) = &self.read_error {
                return Poll::Ready(Err(io::Error::new(error.kind(), error.clone())));
            }
            let mut reader = self.conn.reader();
            match reader.fill_buf() {
                Ok(chunk) => {
                    let n = chunk.len().min(window);
                    buf.extend_from_slice(&chunk[..n]);
                    reader.consume(n);
                    return Poll::Ready(Ok(n));
                }
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => {}
                Err(error) => return Poll::Ready(Err(error)),
            }
            if let Err(error) = ready!(self.poll_packet(cx)) {
                self.read_error = Some(Arc::new(error));
            }
        }
    }

    /// send the alert once and wait for the final ciphertext completion.
    pub fn close_notify(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<&TcpStream>> {
        if !self.closing {
            self.conn.send_close_notify();
            self.closing = true;
        }
        ready!(self.poll_output(cx, false))?;
        Poll::Ready(Ok(&self.transport.socket))
    }
}
