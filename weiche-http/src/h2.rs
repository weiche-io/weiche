//! the HTTP/2 boundary for both sides of the proxy. the codec owns framing,
//! stream state and flow control. the worker owns sockets and cancellation.
mod connection;
mod driver;
mod inbox;
mod output;
mod stream;

use super::{client::Http2Lease, io::Io};
use bytes::Bytes;
use connection::Connection;
use driver::Driver;
use http::{Request, Response};
use http_body::Body;
use http_kit_h2::{
    ClientConfig, Error, Reason, ServerConfig,
    proto::{self, ClientSide, ProtoConn, ProtoEvent, ServerSide},
};
use std::{cell::Cell, future::poll_fn, rc::Rc, task::Poll, time::Instant};
use stream::{Stream, Writer};

/// each codec side fixes what its two stream halves must retain until drop.
pub trait Side: proto::Side {
    type State;
    fn reset_reason(state: &Self::State) -> Reason;
}

impl Side for ClientSide {
    type State = Http2Lease;

    fn reset_reason(_: &Http2Lease) -> Reason {
        Reason::CANCEL
    }
}

impl Side for ServerSide {
    type State = Cell<Reason>;

    fn reset_reason(reason: &Cell<Reason>) -> Reason {
        reason.get()
    }
}

pub type Receive = stream::Receive<ServerSide>;
pub type Incoming = stream::Receive<ClientSide>;
pub type Respond = Writer<ServerSide>;

/// published only after the peer grants the first stream.
pub type Client = Rc<Sender>;

/// distinguish a peer concurrency limit from local write backpressure.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Capacity {
    Ready,
    Full,
    Blocked,
}

pub struct Sender {
    connection: Rc<Connection<ClientSide>>,
    waiting: Cell<Option<Capacity>>,
}

/// only upstream protocol errors establish that a dispatched request was
/// unprocessed. downstream body errors stay wrapped in io::Error.
pub fn rejected(error: &anyhow::Error) -> bool {
    matches!(
        error.downcast_ref::<Error>(),
        Some(Error::StreamReset(Reason::REFUSED_STREAM) | Error::RequestRejected)
    )
}

/// configure downstream protocol limits once for the worker.
pub struct Server {
    config: ServerConfig,
    buffer: usize,
}

impl Server {
    pub fn new(streams: u32, buffer: usize) -> Self {
        let mut config = ServerConfig::default();
        config.enable_connect_protocol = false;
        config.limits.max_concurrent_streams = Some(streams);
        config.limits.max_header_list_size = buffer as u32;
        Self { config, buffer }
    }

    pub fn serve(&self, io: Io) -> Driver<ServerSide> {
        Driver::new(io, ProtoConn::new_server(&self.config, Instant::now()), self.buffer)
    }
}

impl Driver<ServerSide> {
    pub fn shutdown(&self) {
        self.connection
            .update(|proto| proto.initiate_graceful_shutdown(Instant::now()));
    }

    /// hand a validated request to the service before parsing its DATA.
    pub async fn accept(&mut self) -> Result<Option<(Request<Receive>, Respond)>, Error> {
        while let Some(event) = self.next(ProtoConn::is_gracefully_drained).await? {
            if let ProtoEvent::Request {
                stream_id,
                mut parts,
                end_stream,
                content_length,
            } = event
            {
                let (writer, reader) = Stream::open(
                    &self.connection,
                    stream_id,
                    end_stream,
                    Cell::new(Reason::INTERNAL_ERROR),
                );
                let body = reader.with_headers(&mut parts.headers, content_length);
                return Ok(Some((Request::from_parts(parts, body), writer)));
            }
            self.connection.dispatch(event);
        }
        Ok(None)
    }
}

impl Writer<ServerSide> {
    pub fn inform(&self, response: Response<()>) -> Result<(), Error> {
        let (head, ()) = response.into_parts();
        self.0.conn.update(|proto| proto.send_informational(self.0.id, &head))
    }

    pub async fn respond<B: Body<Data = Bytes, Error = std::io::Error> + Unpin>(
        self,
        response: Response<B>,
    ) -> anyhow::Result<()> {
        let (head, body) = response.into_parts();
        let empty = body.is_end_stream();
        self.0.conn.update(|proto| {
            proto.send_response(self.0.id, &head, body.size_hint().exact(), empty, None)
        })?;
        if !empty {
            self.send(body).await?;
        }
        // after a complete reply we can decline the rest of the request body.
        self.0.state.set(Reason::NO_ERROR);
        Ok(())
    }
}

/// complete SETTINGS before reserving the first stream. cancellation here
/// drops just the socket, with the original request still in admission.
pub async fn connect(
    io: Io,
    limit: usize,
    changed: impl Fn(),
) -> Result<(Client, impl Future<Output = Result<(), Error>>), Error> {
    let mut config = ClientConfig::default();
    config.limits.max_header_list_size = limit as u32;
    let mut driver =
        Driver::new(io, ProtoConn::new_client(&config, Instant::now()), limit);
    let sender = Rc::new(Sender {
        connection: driver.connection.clone(),
        waiting: Cell::new(None),
    });
    let mut drive = Box::pin(async move {
        while let Some(event) = driver.next(|_| false).await? {
            driver.connection.dispatch(event);
        }
        Ok::<(), Error>(())
    });

    // poll through SETTINGS and the initial flush before handing the same
    // driver to the pool. no request has entered the codec at this point.
    poll_fn(|cx| match drive.as_mut().poll(cx) {
        Poll::Ready(result) => Poll::Ready(result.and(Err(Error::ConnectionClosed))),
        Poll::Pending if sender.state() == Capacity::Ready => Poll::Ready(Ok(())),
        Poll::Pending => Poll::Pending,
    })
    .await?;

    let client = sender.clone();
    let run = poll_fn(move |cx| {
        let result = drive.as_mut().poll(cx);
        // local END_STREAM, remote frames and write completion can all
        // restore capacity. observe the actual state after driving I/O.
        if result.is_ready()
            || client
                .waiting
                .get()
                .is_some_and(|previous| client.closing() || previous != client.state())
        {
            client.waiting.set(None);
            changed();
        }
        result
    });
    Ok((sender, run))
}

impl Sender {
    pub fn closing(&self) -> bool {
        self.connection.closed.get() || self.connection.proto.borrow().is_closing()
    }

    fn state(&self) -> Capacity {
        let proto = self.connection.proto.borrow();
        if self.connection.output.borrow().room() == 0 {
            Capacity::Blocked
        } else if proto.is_handshake_complete()
            && proto.can_open_stream()
            && !self.connection.closed.get()
        {
            Capacity::Ready
        } else {
            Capacity::Full
        }
    }

    /// subscribe a failed lookup to the next change in admission policy.
    pub fn capacity(&self) -> Capacity {
        let state = self.state();
        self.waiting.set((state != Capacity::Ready).then_some(state));
        state
    }

    pub fn open<B: Body>(
        &self,
        pending: &mut Option<Request<B>>,
        lease: Http2Lease,
    ) -> Result<(Writer<ClientSide>, Incoming, B), Error> {
        let (head, body) = pending.take().expect("pending upload").into_parts();
        let result = self.connection.update(|proto| {
            proto.open_request(&head, body.size_hint().exact(), body.is_end_stream())
        });
        match result {
            Ok(id) => {
                let (writer, reader) = Stream::open(&self.connection, id, false, lease);
                Ok((writer, reader, body))
            }
            Err(error) => {
                *pending = Some(Request::from_parts(head, body));
                Err(error)
            }
        }
    }
}
