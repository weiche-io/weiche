//! the HTTP/2 boundary for both sides of the proxy. the codec owns framing,
//! stream state and flow control. the worker owns sockets and cancellation.
mod connection;
mod driver;
mod inbox;
mod output;
mod stream;

use super::{super::io::Io, RequestBody, ResponseBody};
use connection::Connection;
use driver::Driver;
use http::{Request, Response};
use http_kit_h2::{
    ClientConfig, Error, Reason, ServerConfig,
    proto::{ClientSide, ProtoConn, ProtoEvent, ServerSide},
};
use hyper::body::Body;
use std::{rc::Rc, time::Instant};
use stream::Stream;

pub type Receive = stream::Receive<ServerSide>;
pub type Incoming = stream::Receive<ClientSide>;
pub type Respond = Rc<Stream<ServerSide>>;
pub type Client = Rc<Connection<ClientSide>>;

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
                let stream = Stream::new(&self.connection, stream_id, end_stream);
                let body =
                    Receive::new(stream.clone(), &mut parts.headers, content_length);
                return Ok(Some((Request::from_parts(parts, body), stream)));
            }
            self.connection.dispatch(event);
        }
        Ok(None)
    }
}

impl Stream<ServerSide> {
    pub fn inform(&self, response: Response<()>) -> Result<(), Error> {
        let (head, ()) = response.into_parts();
        self.conn.update(|proto| proto.send_informational(self.id, &head))
    }

    pub async fn respond(&self, response: Response<ResponseBody>) -> anyhow::Result<()> {
        let (head, body) = response.into_parts();
        let empty = body.is_end_stream();
        self.conn.update(|proto| {
            proto.send_response(self.id, &head, body.size_hint().exact(), empty, None)
        })?;
        if !empty {
            self.send(body).await?;
        }
        self.replied.set(true);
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
    let client = driver.connection.clone();
    while !client.available() {
        let Some(event) = driver.next(|_| false).await? else {
            return Err(Error::ConnectionClosed);
        };
        client.dispatch(event);
    }
    let run = async move {
        let result = driver.run(&changed).await;
        drop(driver);
        changed();
        result
    };
    Ok((client, run))
}

impl Driver<ClientSide> {
    async fn run(&mut self, changed: impl Fn()) -> Result<(), Error> {
        use ProtoEvent::*;
        while let Some(event) = self.next(|_| false).await? {
            // a stream can finish on the wire while the downstream still
            // holds its response lease. wake admissions at both boundaries.
            let capacity = matches!(
                event,
                Response { end_stream: true, .. }
                    | Data { end_stream: true, .. }
                    | Trailers { .. }
                    | StreamReset { .. }
                    | StreamError { .. }
                    | SendWindowAvailable { stream_id: None }
                    | GoAway { .. }
            );
            self.connection.dispatch(event);
            if capacity {
                changed();
            }
        }
        Ok(())
    }
}

impl Connection<ClientSide> {
    pub fn closing(&self) -> bool {
        self.closed.get() || self.proto.borrow().is_closing()
    }

    /// the codec permits speculative streams before the initial SETTINGS.
    pub fn available(&self) -> bool {
        let proto = self.proto.borrow();
        !self.closed.get() && proto.is_handshake_complete() && proto.can_open_stream()
    }

    pub fn open(
        self: &Rc<Self>,
        pending: &mut Option<Request<RequestBody>>,
    ) -> Result<(Rc<Stream<ClientSide>>, RequestBody), Error> {
        let (head, body) = pending.take().expect("pending upload").into_parts();
        let result = self.update(|proto| {
            proto.open_request(&head, body.size_hint().exact(), body.is_end_stream())
        });
        match result {
            Ok(id) => Ok((Stream::new(self, id, false), body)),
            Err(error) => {
                *pending = Some(Request::from_parts(head, body));
                Err(error)
            }
        }
    }
}
