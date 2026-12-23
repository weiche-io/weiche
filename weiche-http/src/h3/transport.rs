//! expose Quinn's per-request STOP_SENDING before handing the stream to h3.
//! h3-quinn still owns the unidirectional control and QPACK streams.
use bytes::{Buf, Bytes};
use futures::{
    StreamExt,
    stream::{self, LocalBoxStream},
};
use h3::{
    error::{Code, ConnectionError as SessionError},
    frame::FrameStream,
    quic::{
        self, ConnectionErrorIncoming as ConnectionError,
        StreamErrorIncoming as StreamError, StreamId, WriteBuf,
    },
    server::RequestResolver,
    stream::BufRecvStream,
};
use quinn::{Connection, ReadError, RecvStream, SendStream, VarInt, WriteError};
use std::{
    future::poll_fn,
    pin::{Pin, pin},
    sync::Arc,
    task::{Context, Poll, ready},
};

/// one accept future stays registered while the session services other streams.
pub struct Transport {
    control: h3_quinn::Connection,
    connection: Connection,
    incoming:
        LocalBoxStream<'static, Result<(SendStream, RecvStream), quinn::ConnectionError>>,
}

impl Transport {
    pub fn new(connection: Connection) -> Self {
        let incoming = stream::unfold(connection.clone(), |conn| async move {
            Some((conn.accept_bi().await, conn))
        })
        .boxed_local();
        Self {
            control: h3_quinn::Connection::new(connection.clone()),
            connection,
            incoming,
        }
    }
}

impl quic::Connection<Bytes> for Transport {
    type RecvStream = h3_quinn::RecvStream;
    type OpenStreams = Self;

    fn poll_accept_recv(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<Result<Self::RecvStream, ConnectionError>> {
        quic::Connection::<Bytes>::poll_accept_recv(&mut self.control, cx)
    }

    fn poll_accept_bidi(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<Result<Self::BidiStream, ConnectionError>> {
        let (send, recv) = ready!(self.incoming.poll_next_unpin(cx))
            .expect("continuous QUIC accept")
            .map_err(connection_error)?;
        Poll::Ready(Ok(RequestStream { send, pending: None, recv: Receive(recv) }))
    }

    fn opener(&self) -> Self {
        Self::new(self.connection.clone())
    }
}

impl quic::OpenStreams<Bytes> for Transport {
    type BidiStream = RequestStream<Receive>;
    type SendStream = h3_quinn::SendStream<Bytes>;

    fn poll_open_bidi(
        &mut self,
        _: &mut Context<'_>,
    ) -> Poll<Result<Self::BidiStream, StreamError>> {
        // RFC 9114 §6.1 reserves initiation of request streams for clients.
        Poll::Ready(Err(StreamError::ConnectionErrorIncoming {
            connection_error: ConnectionError::InternalError(
                "server cannot initiate an HTTP/3 request".into(),
            ),
        }))
    }

    fn poll_open_send(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<Result<Self::SendStream, StreamError>> {
        quic::OpenStreams::<Bytes>::poll_open_send(&mut self.control, cx)
    }

    fn close(&mut self, code: Code, reason: &[u8]) {
        quic::OpenStreams::<Bytes>::close(&mut self.control, code, reason);
    }
}

fn connection_error(error: quinn::ConnectionError) -> ConnectionError {
    match error {
        quinn::ConnectionError::ApplicationClosed(close) => {
            ConnectionError::ApplicationClose { error_code: close.error_code.into() }
        }
        quinn::ConnectionError::ConnectionClosed(close) => {
            ConnectionError::ConnectionClosed { error_code: close.error_code.into() }
        }
        quinn::ConnectionError::TimedOut => ConnectionError::Timeout,
        error => ConnectionError::Undefined(Arc::new(error)),
    }
}

/// keep the send cursor across short writes and the split at request headers.
pub struct RequestStream<R> {
    send: SendStream,
    pending: Option<WriteBuf<Bytes>>,
    recv: R,
}

/// obtain the stop signal before h3 takes exclusive ownership of the stream.
/// use the same resolver and final GOAWAY as h3's regular accept path.
pub async fn accept(
    http: &mut h3::server::Connection<Transport, Bytes>,
) -> Result<
    Option<(RequestResolver<Transport, Bytes>, impl Future<Output = ()> + use<>)>,
    SessionError,
> {
    let Some(stream) = poll_fn(|cx| http.poll_accept_request_stream(cx)).await? else {
        http.shutdown(0).await?;
        return Ok(None);
    };
    let stopped = stream.send.stopped();
    let resolver = http.create_resolver(FrameStream::new(BufRecvStream::new(stream)));
    let cancelled = async move {
        // an acknowledged FIN must not cancel an outstanding upstream upload.
        if let Ok(None) = stopped.await {
            std::future::pending().await
        }
    };
    Ok(Some((resolver, cancelled)))
}

impl quic::BidiStream<Bytes> for RequestStream<Receive> {
    type SendStream = RequestStream<()>;
    type RecvStream = Receive;

    fn split(self) -> (Self::SendStream, Receive) {
        (RequestStream { send: self.send, pending: self.pending, recv: () }, self.recv)
    }
}

impl<R> quic::SendStream<Bytes> for RequestStream<R> {
    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), StreamError>> {
        if let Some(frame) = &mut self.pending {
            while frame.has_remaining() {
                let n = ready!(Pin::new(&mut self.send).poll_write(cx, frame.chunk()))
                    .map_err(|error| match error {
                        WriteError::Stopped(code) => {
                            StreamError::StreamTerminated { error_code: code.into() }
                        }
                        WriteError::ConnectionLost(error) => {
                            StreamError::ConnectionErrorIncoming {
                                connection_error: connection_error(error),
                            }
                        }
                        error => StreamError::Unknown(Box::new(error)),
                    })?;
                frame.advance(n);
            }
            self.pending = None;
        }
        Poll::Ready(Ok(()))
    }

    fn send_data<T: Into<WriteBuf<Bytes>>>(
        &mut self,
        data: T,
    ) -> Result<(), StreamError> {
        // never overwrite a partially sent frame if the caller skips poll_ready.
        if self.pending.is_some() {
            return Err(StreamError::ConnectionErrorIncoming {
                connection_error: ConnectionError::InternalError(
                    "HTTP/3 write still pending".into(),
                ),
            });
        }
        self.pending = Some(data.into());
        Ok(())
    }

    fn poll_finish(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), StreamError>> {
        ready!(self.poll_ready(cx))?;
        Poll::Ready(
            self.send
                .finish()
                .map_err(|error| StreamError::Unknown(Box::new(error))),
        )
    }

    fn reset(&mut self, code: u64) {
        let _ = self.send.reset(VarInt::from_u64(code).expect("HTTP/3 error code"));
    }

    fn send_id(&self) -> StreamId {
        u64::from(self.send.id()).try_into().expect("QUIC stream id")
    }
}

/// ordered reads leave the stream available for immediate STOP_SENDING on drop.
pub struct Receive(RecvStream);

impl quic::RecvStream for Receive {
    type Buf = Bytes;

    fn poll_data(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<Result<Option<Bytes>, StreamError>> {
        // read_chunk is cancellation-safe and registers the waker on the stream.
        let read = pin!(self.0.read_chunk(usize::MAX, true));
        read.poll(cx).map_ok(|chunk| chunk.map(|c| c.bytes)).map_err(
            |error| match error {
                ReadError::Reset(code) => {
                    StreamError::StreamTerminated { error_code: code.into() }
                }
                ReadError::ConnectionLost(error) => {
                    StreamError::ConnectionErrorIncoming {
                        connection_error: connection_error(error),
                    }
                }
                error => StreamError::Unknown(Box::new(error)),
            },
        )
    }

    fn stop_sending(&mut self, code: u64) {
        let _ = self.0.stop(VarInt::from_u64(code).expect("HTTP/3 error code"));
    }

    fn recv_id(&self) -> StreamId {
        u64::from(self.0.id()).try_into().expect("QUIC stream id")
    }
}

impl quic::RecvStream for RequestStream<Receive> {
    type Buf = Bytes;

    fn poll_data(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<Result<Option<Bytes>, StreamError>> {
        self.recv.poll_data(cx)
    }

    fn stop_sending(&mut self, code: u64) {
        self.recv.stop_sending(code);
    }

    fn recv_id(&self) -> StreamId {
        self.recv.recv_id()
    }
}
