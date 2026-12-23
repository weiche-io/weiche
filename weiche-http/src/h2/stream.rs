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
    cell::{Cell, OnceCell, RefCell},
    future::poll_fn,
    io,
    mem::DropGuard,
    pin::Pin,
    rc::Rc,
    task::{Context, Poll, Waker},
};

/// the receive half takes this storage when it leaves the stream.
#[derive(Default)]
struct Input {
    /// upstream headers waiting for the request owner.
    head: Option<(Parts, Option<u64>)>,
    /// queued DATA and trailers belong exclusively to the receive half.
    inbox: Inbox,
    /// only END_STREAM completes this body.
    ended: bool,
    /// response head and body are read sequentially.
    reader: Option<Waker>,
}

impl Input {
    /// publish the message boundary before waking the reader.
    fn wake(&mut self, end: bool) {
        self.ended = end;
        if let Some(reader) = self.reader.take() {
            reader.wake();
        }
    }
}

/// both halves keep the protocol stream alive. the driver holds a weak index.
pub struct Stream<S: Side, L = ()> {
    pub conn: Rc<Connection<S, L>>,
    pub id: StreamId,
    pub replied: Cell<bool>,
    /// a writer cannot retain an abandoned response or request body.
    input: RefCell<Option<Box<Input>>>,
    /// only a completed response permits the peer to stop just the upload.
    stopped: OnceCell<Result<(), Error>>,
    /// only the writer can be waiting for reset while sending or routing.
    writer: Cell<Option<Waker>>,
    /// release admission after the last half unregisters the stream and queues its reset.
    _lease: L,
}

/// unique owner of the outgoing message.
pub struct Writer<S: Side, L = ()>(pub Rc<Stream<S, L>>);

impl<S: Side, L> Stream<S, L> {
    /// an END_STREAM request needs no receive allocation or frame queue.
    pub fn open(
        conn: &Rc<Connection<S, L>>,
        id: StreamId,
        ended: bool,
        lease: L,
    ) -> (Writer<S, L>, Receive<S, L>) {
        let stream = Rc::new(Self {
            conn: conn.clone(),
            id,
            replied: Cell::default(),
            input: RefCell::new((!ended).then(Box::default)),
            stopped: OnceCell::new(),
            writer: Cell::default(),
            _lease: lease,
        });
        conn.streams.borrow_mut().insert(id, Rc::downgrade(&stream));
        let receive = Receive { stream: stream.clone(), remaining: None };
        (Writer(stream), receive)
    }

    /// deliver headers only while the response is still wanted.
    pub fn response(&self, parts: Parts, length: Option<u64>, end: bool) {
        if let Some(input) = self.input.borrow_mut().as_mut() {
            input.head = Some((parts, length));
            input.wake(end);
        }
    }

    /// DATA received after the body was discarded must not consume window credit.
    pub fn push(&self, frame: Frame<Bytes>, end: bool) {
        if let Some(input) = self.input.borrow_mut().as_mut() {
            input.inbox.push(frame);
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

    /// classify the reset when it arrives, before either half runs again.
    pub fn reset(&self, reason: Reason) {
        // RFC 9113 §8.1 preserves a complete reply when the server stops the upload.
        if S::IS_CLIENT
            && reason == Reason::NO_ERROR
            && self.input.borrow().as_ref().is_some_and(|input| input.ended)
        {
            let _ = self.stopped.set(Ok(()));
            self.wake_writer();
        } else {
            self.fail(Error::StreamReset(reason));
        }
    }

    /// a terminal error wakes both halves, including a reader waiting for headers.
    pub fn fail(&self, error: Error) {
        let _ = self.stopped.set(Err(error));
        if let Some(input) = self.input.borrow_mut().as_mut() {
            input.wake(input.ended);
        }
        self.wake_writer();
    }

    /// the only writer waits for both stream credit and cancellation.
    pub fn wake_writer(&self) {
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

impl<S: Side, L> Writer<S, L> {
    /// observe failure during routing or a blocked body upload.
    pub async fn stopped(&self) -> Result<(), Error> {
        poll_fn(|cx| {
            if let Some(result) = self.0.stopped.get() {
                return Poll::Ready(result.clone());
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
                self.0.conn.data(self.0.id, &mut data, end).await?;
                if end {
                    break;
                }
            }
            // an early response can leave this writer as the driver's last owner.
            if S::IS_CLIENT {
                self.0.conn.flush_upload().await;
            }
            Ok::<_, anyhow::Error>(())
        };
        tokio::select! {
            biased;
            result = self.stopped() => result?,
            result = write => result?,
        }
        DropGuard::dismiss(guard);
        Ok(())
    }
}

impl<S: Side, L> Drop for Writer<S, L> {
    fn drop(&mut self) {
        self.0.writer.take();
    }
}

impl<S: Side, L> Drop for Stream<S, L> {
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
pub struct Receive<S: Side, L = ()> {
    /// release credit or cancel the stream even if the writer has finished.
    stream: Rc<Stream<S, L>>,
    /// Content-Length is a size hint. only END_STREAM finishes a message.
    remaining: Option<u64>,
}

impl<L> Receive<ClientSide, L> {
    /// transfer the existing input to the body after the final response head.
    pub async fn response(self) -> Result<Response<Self>, Error> {
        let (mut head, length) = poll_fn(|cx| {
            let mut slot = self.stream.input.borrow_mut();
            let input = slot.as_mut().expect("pending response");
            if let Some(head) = input.head.take() {
                return Poll::Ready(Ok(head));
            }
            if let Some(Err(error)) = self.stream.stopped.get().cloned() {
                return Poll::Ready(Err(error));
            }
            input.reader = Some(cx.waker().clone());
            Poll::Pending
        })
        .await?;
        let body = self.with_headers(&mut head.headers, length);
        Ok(Response::from_parts(head, body))
    }
}

impl<S: Side, L> Receive<S, L> {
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

impl<S: Side, L> Drop for Receive<S, L> {
    fn drop(&mut self) {
        let Some(input) = self.stream.input.take() else { return };
        let ended = input.ended;
        let unread = input.inbox.unread();
        drop(input);
        // abandoning an upstream response must interrupt any duplex upload.
        if S::IS_CLIENT && !ended {
            self.stream.cancel();
        }
        self.stream.release(unread);
    }
}

impl<S: Side, L> Body for Receive<S, L> {
    type Data = Bytes;
    type Error = Error;

    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Error>>> {
        let this = self.get_mut();
        let stream = &this.stream;
        let mut slot = stream.input.borrow_mut();
        let Some(input) = slot.as_mut() else { return Poll::Ready(None) };
        if let Some(frame) = input.inbox.pop() {
            if let Some(data) = frame.data_ref() {
                stream.release(data.len());
                if let Some(left) = &mut this.remaining {
                    *left = left.saturating_sub(data.len() as u64);
                }
            }
            return Poll::Ready(Some(Ok(frame)));
        }
        if input.ended {
            return Poll::Ready(None);
        }
        if let Some(Err(error)) = stream.stopped.get().cloned() {
            return Poll::Ready(Some(Err(error)));
        }
        input.reader = Some(cx.waker().clone());
        Poll::Pending
    }

    fn is_end_stream(&self) -> bool {
        self.stream
            .input
            .borrow()
            .as_ref()
            .is_none_or(|input| input.ended && input.inbox.is_empty())
    }

    fn size_hint(&self) -> SizeHint {
        if self.is_end_stream() {
            return SizeHint::with_exact(0);
        }
        self.remaining.map(SizeHint::with_exact).unwrap_or_default()
    }
}
