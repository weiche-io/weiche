//! drive the HTTP/2 state machine on the socket's owning Stellio worker.
use super::super::io::Io;
use super::{super::batch::Batch, Connection, Side};
use bytes::BytesMut;
use http_kit_h2::{
    Error,
    proto::{ProtoConn, ProtoEvent},
};
use std::{
    future::{pending, poll_fn},
    rc::Rc,
    time::Instant,
};
use stellio::time::sleep_until;

/// keep partial reads and writes across polls of individual requests.
pub struct Driver<S: Side> {
    /// protocol state shared with the live streams.
    pub connection: Rc<Connection<S>>,
    /// one connection drives both directions and all TLS record output.
    io: Io,
    /// unconsumed frame bytes.
    input: BytesMut,
    /// current write, independent of newly staged frames.
    output: Batch,
}

impl<S: Side> Driver<S> {
    /// attach the codec to the transport on this worker.
    pub fn new(io: Io, proto: ProtoConn<S>, limit: usize) -> Self {
        Self {
            connection: Rc::new(Connection::new(proto, limit)),
            io,
            input: BytesMut::new(),
            output: Batch::default(),
        }
    }

    /// drain pending frames before EOF, including GOAWAY on protocol errors.
    pub async fn next(
        &mut self,
        drained: impl Fn(&ProtoConn<S>) -> bool,
    ) -> Result<Option<ProtoEvent>, Error> {
        let conn = &self.connection;
        loop {
            let full = conn.output.borrow().full();
            if conn.terminal.get().is_none() && !full {
                let result =
                    conn.update(|proto| proto.poll_recv(&mut self.input, Instant::now()));
                match result {
                    Ok(Some(event)) => return Ok(Some(event)),
                    Ok(None) => {
                        let proto = conn.proto.borrow();
                        if drained(&proto)
                            || (proto.is_peer_goaway()
                                && proto.active_stream_count() == 0)
                        {
                            conn.close(Ok(()));
                        }
                    }
                    Err(error) => conn.close(Err(error)),
                }
            }
            conn.output.borrow_mut().begin(&mut self.output);
            let terminal = conn.terminal.get();
            if self.output.is_empty()
                && let Some(result) = terminal
            {
                return result.clone().map(|()| None);
            }
            let read = terminal.is_none() && !conn.output.borrow().full();
            // taking a full batch can expose buffered frames. process those
            // before waiting for any new socket activity.
            if full && read {
                continue;
            }
            let deadline = conn.proto.borrow().next_deadline();
            // TLS flush and TCP writes can stall while the peer awaits a read.
            // keep both directions live, including the protocol clock.
            tokio::select! {
                biased;
                _ = async {
                    match deadline {
                        Some(end) => sleep_until(end).await,
                        None => pending().await,
                    }
                }, if terminal.is_none() => {
                    if let Err(error) = conn.update(|proto| proto.poll_timeout(Instant::now())) {
                        conn.close(Err(error));
                    }
                }
                result = poll_fn(|cx| self.output.poll_write(cx, &self.io.writer)),
                    if !self.output.is_empty() => {
                    result?;
                    conn.flushed();
                }
                result = poll_fn(|cx| self.io.reader.receive(cx, &mut self.input, 16 * 1024)),
                    if read => {
                    if result? == 0 {
                        let result = conn.proto.borrow_mut().on_eof(self.input.is_empty());
                        conn.close(result);
                    }
                }
                _ = conn.dirty.notified() => {}
            }
        }
    }
}

impl<S: Side> Drop for Driver<S> {
    fn drop(&mut self) {
        self.connection.close(Err(Error::ConnectionClosed));
    }
}
