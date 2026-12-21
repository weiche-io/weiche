//! drive the HTTP/2 state machine on the socket's owning Stellio worker.
use super::super::super::io::Io;
use super::Connection;
use bytes::{Buf, Bytes, BytesMut};
use http_kit_h2::{
    Error,
    proto::{ProtoConn, ProtoEvent, Side},
};
use hyper_util::rt::TokioIo;
use std::{
    future::{pending, poll_fn},
    io::{self, IoSlice},
    pin::Pin,
    rc::Rc,
    task::{Context, Poll, ready},
    time::Instant,
};
use stellio::time::sleep_until;
use tokio::io::{AsyncReadExt, AsyncWrite, ReadHalf, WriteHalf, split};

/// keep partial reads and writes across polls of individual requests.
pub struct Driver<S: Side> {
    pub connection: Rc<Connection<S>>,
    reader: ReadHalf<TokioIo<Io>>,
    writer: WriteHalf<TokioIo<Io>>,
    input: BytesMut,
    output: Vec<Bytes>,
    flush: bool,
    terminal: Option<Result<(), Error>>,
}

impl<S: Side> Driver<S> {
    pub fn new(io: Io, proto: ProtoConn<S>, limit: usize) -> Self {
        let (reader, writer) = split(TokioIo::new(io));
        Self {
            connection: Rc::new(Connection::new(proto, limit)),
            reader,
            writer,
            input: BytesMut::new(),
            output: Vec::new(),
            flush: false,
            terminal: None,
        }
    }

    /// drain pending frames before EOF, including GOAWAY on protocol errors.
    pub async fn next(
        &mut self,
        drained: impl Fn(&ProtoConn<S>) -> bool,
    ) -> Result<Option<ProtoEvent>, Error> {
        let conn = &self.connection;
        loop {
            if self.terminal.is_none() {
                let result =
                    conn.proto.borrow_mut().poll_recv(&mut self.input, Instant::now());
                match result {
                    Ok(Some(event)) => return Ok(Some(event)),
                    Ok(None) => {
                        let proto = conn.proto.borrow();
                        if drained(&proto)
                            || (proto.is_peer_goaway()
                                && proto.active_stream_count() == 0)
                        {
                            self.terminal = Some(Ok(()));
                        }
                    }
                    Err(error) => self.terminal = Some(Err(error)),
                }
            }
            if self.terminal.is_some() {
                conn.close();
            }
            if self.output.is_empty() {
                conn.take_output(&mut self.output);
                self.flush |= !self.output.is_empty();
            }
            if !self.flush
                && let Some(result) = self.terminal.take()
            {
                return result.map(|()| None);
            }
            let read = self.terminal.is_none() && conn.buffer_control();
            // DATA slices can retain the backing allocation. without reserving
            // a fresh read window BytesMut can fall back to 64-byte reads.
            if read {
                self.input.reserve(16 * 1024);
            }
            let deadline = conn.proto.borrow().next_deadline();
            // TLS flush and TCP writes can stall while the peer awaits a read.
            // keep both directions live, including the protocol clock.
            tokio::select! {
                biased;
                result = poll_fn(|cx| write(cx, &mut self.writer, &mut self.output)), if self.flush => {
                    self.flush = !result?;
                }
                _ = async {
                    match deadline {
                        Some(end) => sleep_until(end).await,
                        None => pending().await,
                    }
                }, if self.terminal.is_none() => {
                    if let Err(error) = conn.proto.borrow_mut().poll_timeout(Instant::now()) {
                        self.terminal = Some(Err(error));
                    }
                }
                result = self.reader.read_buf(&mut self.input), if read => {
                    if result? == 0 {
                        self.terminal = Some(conn.proto.borrow_mut().on_eof(self.input.is_empty()));
                    }
                }
                _ = conn.dirty.notified() => {}
            }
        }
    }
}

impl<S: Side> Drop for Driver<S> {
    fn drop(&mut self) {
        self.connection.close();
    }
}

/// write frame headers and payloads together without flattening them.
fn write(
    cx: &mut Context<'_>,
    writer: &mut WriteHalf<TokioIo<Io>>,
    output: &mut Vec<Bytes>,
) -> Poll<io::Result<bool>> {
    let mut writer = Pin::new(writer);
    if output.is_empty() {
        return writer.poll_flush(cx).map_ok(|()| true);
    }
    let mut slices = [IoSlice::new(&[]); 64];
    let count = slices.len().min(output.len());
    for (slice, bytes) in slices.iter_mut().zip(output.iter()) {
        *slice = IoSlice::new(bytes);
    }
    let mut n = ready!(writer.as_mut().poll_write_vectored(cx, &slices[..count]))?;
    // a zero write on nonempty buffers means the transport stopped accepting data.
    if n == 0 {
        return Poll::Ready(Err(io::ErrorKind::WriteZero.into()));
    }
    let mut consumed = 0;
    for bytes in output.iter_mut() {
        if n < bytes.len() {
            bytes.advance(n);
            break;
        }
        n -= bytes.len();
        consumed += 1;
    }
    output.drain(..consumed);
    Poll::Ready(Ok(false))
}
