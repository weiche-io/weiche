//! independent HTTP/2 halves share the stream lifetime and reset signal.
use super::{super::wire::strip_hop_headers, Connection, inbox::Inbox};
use bytes::Bytes;
use http::{HeaderMap, Response, header, response::Parts};
use http_body::{Body, Frame, SizeHint};
use http_body_util::BodyExt;
use http_kit_h2::{
    Error, Reason, StreamId,
    proto::{ClientSide, Side},
};
use std::{
    cell::{Cell, RefCell},
    future::poll_fn,
    io,
    mem::DropGuard,
    pin::Pin,
    rc::{Rc, Weak},
    task::{Context, Poll, Waker},
};

/// the connection delivers frames through a weak link to the live reader.
#[derive(Default)]
struct Input {
    /// upstream headers waiting for the request owner.
    head: Cell<Option<(Parts, Option<u64>)>>,
    /// queued DATA and trailers belong exclusively to the receive half.
    inbox: RefCell<Inbox>,
    /// only END_STREAM completes this body.
    ended: Cell<bool>,
    /// response head and body are read sequentially.
    reader: Cell<Option<Waker>>,
}

impl Input {
    /// publish the message boundary before waking the reader.
    fn wake(&self, end: bool) {
        self.ended.set(end);
        if let Some(reader) = self.reader.take() {
            reader.wake();
        }
    }
}

/// both halves keep the protocol stream alive. the driver holds a weak index.
pub struct Stream<S: Side> {
    pub conn: Rc<Connection<S>>,
    pub id: StreamId,
    pub replied: Cell<bool>,
    /// a writer cannot retain an abandoned response or request body.
    input: Weak<Input>,
    /// the first reset is visible in both directions.
    failure: RefCell<Option<Error>>,
    /// only the writer can be waiting for reset while sending or routing.
    writer: Cell<Option<Waker>>,
}

/// unique owner of the outgoing message.
pub struct Writer<S: Side>(pub Rc<Stream<S>>);

impl<S: Side> Stream<S> {
    /// an END_STREAM request needs no receive allocation or frame queue.
    pub fn open(
        conn: &Rc<Connection<S>>,
        id: StreamId,
        ended: bool,
    ) -> (Writer<S>, Receive<S>) {
        let input = (!ended).then(Rc::<Input>::default);
        let stream = Rc::new(Self {
            conn: conn.clone(),
            id,
            replied: Cell::default(),
            input: input.as_ref().map(Rc::downgrade).unwrap_or_default(),
            failure: RefCell::default(),
            writer: Cell::default(),
        });
        conn.streams.borrow_mut().insert(id, Rc::downgrade(&stream));
        let receive = Receive { stream: stream.clone(), input, remaining: None };
        (Writer(stream), receive)
    }

    /// deliver headers only while the response is still wanted.
    pub fn response(&self, parts: Parts, length: Option<u64>, end: bool) {
        if let Some(input) = self.input.upgrade() {
            input.head.set(Some((parts, length)));
            input.wake(end);
        }
    }

    /// DATA received after the body was discarded must not consume window credit.
    pub fn push(&self, frame: Frame<Bytes>, end: bool) {
        if let Some(input) = self.input.upgrade() {
            input.inbox.borrow_mut().push(frame);
            input.wake(end);
        } else if let Some(data) = frame.data_ref() {
            self.release(data.len());
        }
    }

    fn release(&self, bytes: usize) {
        if bytes != 0 {
            self.conn.update(|proto| proto.release_recv_capacity(self.id, bytes));
        }
    }

    /// propagate a peer reset or connection failure to both halves.
    pub fn fail(&self, error: Error) {
        self.failure.borrow_mut().get_or_insert(error);
        if let Some(input) = self.input.upgrade() {
            input.wake(input.ended.get());
        }
        if let Some(writer) = self.writer.take() {
            writer.wake();
        }
    }

    /// an upload can fail after the other half already delivered headers.
    fn cancel(&self) {
        self.conn.update(|proto| proto.send_reset(self.id, Reason::CANCEL));
        self.fail(Error::StreamReset(Reason::CANCEL));
    }
}

impl<S: Side> Writer<S> {
    /// observe failure during routing or a blocked body upload.
    pub async fn failed(&self) -> Error {
        poll_fn(|cx| {
            if let Some(error) = self.0.failure.borrow().clone() {
                return Poll::Ready(error);
            }
            self.0.writer.set(Some(cx.waker().clone()));
            Poll::Pending
        })
        .await
    }

    /// reset on cancellation, timeout or source error, including while
    /// waiting for DATA or blocked by the peer's flow-control window.
    pub async fn send(
        &self,
        mut body: impl Body<Data = Bytes, Error = io::Error> + Unpin,
    ) -> anyhow::Result<()> {
        let guard = DropGuard::new(&*self.0, Stream::cancel);
        let write = async {
            loop {
                let (mut data, end) = match body.frame().await.transpose()? {
                    None => (Bytes::new(), true),
                    Some(frame) => match frame.into_data() {
                        Ok(bytes) => (bytes, body.is_end_stream()),
                        Err(frame) => {
                            let Ok(mut fields) = frame.into_trailers() else { continue };
                            strip_hop_headers(&mut fields);
                            self.0.conn.update(|proto| {
                                proto.send_trailers(self.0.id, &fields)
                            })?;
                            break;
                        }
                    },
                };
                while !self.0.conn.data(self.0.id, &mut data, end)? {
                    self.0.conn.writable.notified().await;
                }
                if end {
                    break;
                }
            }
            Ok::<_, anyhow::Error>(())
        };
        tokio::select! {
            biased;
            error = self.failed() => return Err(error.into()),
            result = write => result?,
        }
        DropGuard::dismiss(guard);
        Ok(())
    }
}

impl<S: Side> Drop for Writer<S> {
    fn drop(&mut self) {
        self.0.writer.take();
    }
}

impl<S: Side> Drop for Stream<S> {
    fn drop(&mut self) {
        self.conn.streams.borrow_mut().remove(&self.id);
        // the protocol machine ignores resets for completed streams. a
        // server may decline the rest of an upload after its final reply.
        let reason = if S::IS_CLIENT {
            Reason::CANCEL
        } else if self.replied.get() {
            Reason::NO_ERROR
        } else {
            Reason::INTERNAL_ERROR
        };
        self.conn.update(|proto| proto.send_reset(self.id, reason));
    }
}

/// the reader alone owns the response head and unconsumed frames.
pub struct Receive<S: Side> {
    /// release credit or cancel the stream even if the writer has finished.
    stream: Rc<Stream<S>>,
    /// absent for a request that ended with its headers.
    input: Option<Rc<Input>>,
    /// Content-Length is a size hint. only END_STREAM finishes a message.
    remaining: Option<u64>,
}

impl Receive<ClientSide> {
    /// transfer the existing input to the body after the final response head.
    pub async fn response(self) -> Result<Response<Self>, Error> {
        let input = self.input.as_ref().expect("pending response");
        let (mut head, length) = poll_fn(|cx| {
            if let Some(head) = input.head.take() {
                return Poll::Ready(Ok(head));
            }
            if let Some(error) = self.stream.failure.borrow().clone() {
                return Poll::Ready(Err(error));
            }
            input.reader.set(Some(cx.waker().clone()));
            Poll::Pending
        })
        .await?;
        let body = self.with_headers(&mut head.headers, length);
        Ok(Response::from_parts(head, body))
    }
}

impl<S: Side> Receive<S> {
    /// the decoder checks duplicate lengths for equality. pass on one field.
    pub fn with_headers(
        mut self,
        headers: &mut HeaderMap,
        remaining: Option<u64>,
    ) -> Self {
        if headers.get_all(header::CONTENT_LENGTH).iter().nth(1).is_some() {
            headers
                .insert(header::CONTENT_LENGTH, headers[header::CONTENT_LENGTH].clone());
        }
        self.remaining = remaining;
        self
    }
}

impl<S: Side> Drop for Receive<S> {
    fn drop(&mut self) {
        let Some(input) = self.input.take() else { return };
        let ended = input.ended.get();
        let unread = input.inbox.borrow().unread();
        drop(input);
        // abandoning an upstream response must interrupt any duplex upload.
        if S::IS_CLIENT && !ended {
            self.stream.cancel();
        }
        self.stream.release(unread);
    }
}

impl<S: Side> Body for Receive<S> {
    type Data = Bytes;
    type Error = Error;

    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Error>>> {
        let this = self.get_mut();
        let stream = &this.stream;
        let Some(input) = &this.input else { return Poll::Ready(None) };
        if let Some(frame) = input.inbox.borrow_mut().pop() {
            if let Some(data) = frame.data_ref() {
                stream.release(data.len());
                if let Some(left) = &mut this.remaining {
                    *left = left.saturating_sub(data.len() as u64);
                }
            }
            return Poll::Ready(Some(Ok(frame)));
        }
        if input.ended.get() {
            return Poll::Ready(None);
        }
        if let Some(error) = stream.failure.borrow().clone() {
            return Poll::Ready(Some(Err(error)));
        }
        input.reader.set(Some(cx.waker().clone()));
        Poll::Pending
    }

    fn is_end_stream(&self) -> bool {
        self.input
            .as_ref()
            .is_none_or(|input| input.ended.get() && input.inbox.borrow().is_empty())
    }

    fn size_hint(&self) -> SizeHint {
        if self.is_end_stream() {
            return SizeHint::with_exact(0);
        }
        self.remaining.map(SizeHint::with_exact).unwrap_or_default()
    }
}
