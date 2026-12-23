//! independent HTTP/2 halves share the stream lifetime and reset signal.
use super::{super::wire::strip_hop_headers, Connection, Side, inbox::Inbox};
use bytes::Bytes;
use http::{HeaderMap, Response, header, response::Parts};
use http_body::{Body, Frame, SizeHint};
use http_body_util::BodyExt;
use http_kit_h2::{Error, Reason, StreamId, proto::ClientSide};
use std::{
    cell::{OnceCell, RefCell},
    future::poll_fn,
    io,
    mem::DropGuard,
    pin::Pin,
    rc::Rc,
    task::{Context, Poll, Waker, ready},
};
use tokio::sync::Notify;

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
pub struct Stream<S: Side> {
    pub conn: Rc<Connection<S>>,
    pub id: StreamId,
    /// the client's reservation or the server's reset reason, never both.
    pub state: S::State,
    /// a writer cannot retain an abandoned response or request body.
    input: RefCell<Option<Box<Input>>>,
    /// only a completed response permits the peer to stop just the upload.
    stopped: OnceCell<Result<(), Error>>,
    /// a reset interrupts routing or upload. stream credit unblocks DATA only.
    pub writable: Notify,
}

/// unique owner of the outgoing message.
pub struct Writer<S: Side>(pub Rc<Stream<S>>);

impl<S: Side> Stream<S> {
    /// an END_STREAM request needs no receive allocation or frame queue.
    pub fn open(
        conn: &Rc<Connection<S>>,
        id: StreamId,
        ended: bool,
        state: S::State,
    ) -> (Writer<S>, Receive<S>) {
        let stream = Rc::new(Self {
            conn: conn.clone(),
            id,
            state,
            input: RefCell::new((!ended).then(Box::default)),
            stopped: OnceCell::new(),
            writable: Notify::new(),
        });
        conn.streams.borrow_mut().insert(id, Rc::downgrade(&stream));
        let receive = Receive { stream: stream.clone(), remaining: None };
        (Writer(stream), receive)
    }

    /// one reader takes the final headers, then frames. deliver queued input
    /// and a complete message boundary before considering a later reset.
    fn poll_read<T>(
        &self,
        cx: &mut Context<'_>,
        take: impl FnOnce(&mut Input) -> Option<T>,
    ) -> Poll<Result<Option<T>, Error>> {
        let mut slot = self.input.borrow_mut();
        let Some(input) = slot.as_mut() else { return Poll::Ready(Ok(None)) };
        if let Some(item) = take(input) {
            return Poll::Ready(Ok(Some(item)));
        }
        if input.ended {
            return Poll::Ready(Ok(None));
        }
        if let Some(Err(error)) = self.stopped.get() {
            return Poll::Ready(Err(error.clone()));
        }
        input.reader = Some(cx.waker().clone());
        Poll::Pending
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

    /// resolve the first terminal event before either half runs again.
    pub fn stop(&self, error: Error) {
        let mut slot = self.input.borrow_mut();
        // a completed response survives NO_ERROR (RFC 9113 §8.1). a dropped
        // incomplete reader already cancelled the upload and recorded that error.
        let outcome = if S::IS_CLIENT
            && matches!(error, Error::StreamReset(Reason::NO_ERROR))
            && slot.as_ref().is_none_or(|input| input.ended)
        {
            Ok(())
        } else {
            Err(error)
        };
        if self.stopped.set(outcome).is_ok() {
            if let Some(input) = slot.as_mut() {
                input.wake(input.ended);
            }
            self.writable.notify_waiters();
        }
    }

    /// an upload can fail after the other half already delivered headers.
    fn cancel(&self) {
        // a peer reset or a previous cancellation already closed this stream.
        if self.stopped.get().is_none() {
            self.conn.update(|proto| proto.send_reset(self.id, Reason::CANCEL));
            self.stop(Error::StreamReset(Reason::CANCEL));
        }
    }
}

impl<S: Side> Writer<S> {
    /// observe failure during routing or a blocked body upload.
    pub async fn stopped(&self) -> Result<(), Error> {
        loop {
            if let Some(result) = self.0.stopped.get() {
                return result.clone();
            }
            self.0.writable.notified().await;
        }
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
                // either window can block DATA. a stream update must not wake
                // unrelated writers, and a batch flush can free space for all.
                while !self.0.conn.try_data(self.0.id, &mut data, end)? {
                    tokio::select! {
                        _ = self.0.writable.notified() => {}
                        _ = self.0.conn.writable.notified() => {}
                    }
                }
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

impl<S: Side> Drop for Stream<S> {
    fn drop(&mut self) {
        self.conn.streams.borrow_mut().remove(&self.id);
        // the codec ignores resets for completed streams. release the client's
        // reservation only after unregistering and queuing any necessary reset.
        if self.stopped.get().is_none() {
            let reason = S::reset_reason(&self.state);
            self.conn.update(|proto| proto.send_reset(self.id, reason));
        }
    }
}

/// the reader alone owns the response head and unconsumed frames.
pub struct Receive<S: Side> {
    /// release credit or cancel the stream even if the writer has finished.
    stream: Rc<Stream<S>>,
    /// Content-Length is a size hint. only END_STREAM finishes a message.
    remaining: Option<u64>,
}

impl Receive<ClientSide> {
    /// transfer the existing input to the body after the final response head.
    pub async fn response(self) -> Result<Response<Self>, Error> {
        let (mut head, length) =
            poll_fn(|cx| self.stream.poll_read(cx, |i| i.head.take()))
                .await?
                .ok_or(Error::ConnectionClosed)?;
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

impl<S: Side> Body for Receive<S> {
    type Data = Bytes;
    type Error = Error;

    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Error>>> {
        let this = self.get_mut();
        let frame = ready!(this.stream.poll_read(cx, |i| i.inbox.pop()))?;
        if let Some(data) = frame.as_ref().and_then(Frame::data_ref) {
            this.stream.release(data.len());
            if let Some(left) = &mut this.remaining {
                *left = left.saturating_sub(data.len() as u64);
            }
        }
        Poll::Ready(frame.map(Ok))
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
