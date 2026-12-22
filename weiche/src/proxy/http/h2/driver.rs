//! drive the HTTP/2 state machine on the socket's owning Stellio worker.
use super::super::super::io::Io;
use super::{super::batch::Batch, Connection};
use bytes::BytesMut;
use http_kit_h2::{
    Error,
    proto::{ProtoConn, ProtoEvent, Side},
};
use std::{
    future::{pending, poll_fn},
    io,
    rc::Rc,
    task::Poll,
    time::Instant,
};
use stellio::time::sleep_until;

/// a completed write releases codec credit. a zero receive signals peer EOF.
enum Progress {
    /// the entire output batch reached the transport.
    Flushed,
    /// bytes appended to the input window.
    Received(usize),
}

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
    /// result to publish after flushing final control frames.
    terminal: Option<Result<(), Error>>,
}

impl<S: Side> Driver<S> {
    /// attach the codec to the transport on this worker.
    pub fn new(io: Io, proto: ProtoConn<S>, limit: usize) -> Self {
        Self {
            connection: Rc::new(Connection::new(proto, limit)),
            io,
            input: BytesMut::new(),
            output: Batch::default(),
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
            if self.terminal.is_none() && !conn.output.borrow().full() {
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
                            self.terminal = Some(Ok(()));
                        }
                    }
                    Err(error) => self.terminal = Some(Err(error)),
                }
            }
            if self.terminal.is_some() {
                conn.close();
            }
            conn.output.borrow_mut().begin(&mut self.output);
            if self.output.is_empty()
                && let Some(result) = self.terminal.take()
            {
                return result.map(|()| None);
            }
            let read = self.terminal.is_none() && !conn.output.borrow().full();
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
                }, if self.terminal.is_none() => {
                    if let Err(error) = conn.update(|proto| proto.poll_timeout(Instant::now())) {
                        self.terminal = Some(Err(error));
                    }
                }
                result = poll_fn(|cx| {
                    if !self.output.is_empty()
                        && let Poll::Ready(result) = self.output.poll_write(cx, &self.io.writer)
                    {
                        return Poll::Ready(result.map(|()| Progress::Flushed));
                    }
                    if read {
                        return self.io.reader.receive(cx, &mut self.input, 16 * 1024).map_ok(Progress::Received);
                    }
                    Poll::<io::Result<Progress>>::Pending
                }) => match result? {
                    Progress::Flushed => conn.flushed(),
                    Progress::Received(0) => self.terminal = Some(conn.proto.borrow_mut().on_eof(self.input.is_empty())),
                    Progress::Received(_) => {}
                },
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
