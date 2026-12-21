//! one HTTP/2 exchange, shared by independent sending and receiving halves.
use super::{super::wire::strip_hop_headers, Connection, inbox::Inbox};
use bytes::Bytes;
use http::{HeaderMap, Response, header, response::Parts};
use http_body_util::BodyExt;
use http_kit_h2::{
    Error, Reason, StreamId,
    proto::{ClientSide, Side},
};
use hyper::body::{Body, Frame, SizeHint};
use std::{
    cell::{Cell, RefCell},
    future::poll_fn,
    io,
    mem::DropGuard,
    pin::Pin,
    rc::Rc,
    task::{Context, Poll, Waker},
};
use tokio::sync::Notify;

/// only the caller and the body own a stream. the driver keeps a weak index.
pub struct Stream<S: Side> {
    pub conn: Rc<Connection<S>>,
    pub id: StreamId,
    pub replied: Cell<bool>,
    head: Cell<Option<(Parts, Option<u64>)>>,
    inbox: RefCell<Option<Inbox>>,
    ended: Cell<bool>,
    reader: Cell<Option<Waker>>,
    failure: RefCell<Option<Error>>,
    reset: Notify,
}

impl<S: Side> Stream<S> {
    pub fn new(conn: &Rc<Connection<S>>, id: StreamId, ended: bool) -> Rc<Self> {
        let stream = Rc::new(Self {
            conn: conn.clone(),
            id,
            replied: Cell::default(),
            head: Cell::default(),
            inbox: RefCell::new(Some(Inbox::default())),
            ended: Cell::new(ended),
            reader: Cell::default(),
            failure: RefCell::default(),
            reset: Notify::new(),
        });
        conn.streams.borrow_mut().insert(id, Rc::downgrade(&stream));
        stream
    }

    pub fn response(&self, parts: Parts, length: Option<u64>, end: bool) {
        self.head.set(Some((parts, length)));
        self.wake(end);
    }

    pub fn push(&self, frame: Frame<Bytes>, end: bool) {
        if let Some(inbox) = self.inbox.borrow_mut().as_mut() {
            inbox.push(frame);
        } else if let Some(data) = frame.data_ref() {
            self.release(data.len());
        }
        self.wake(end);
    }

    fn release(&self, bytes: usize) {
        if bytes != 0 {
            self.conn.update(|proto| proto.release_recv_capacity(self.id, bytes));
        }
    }

    /// the response can outlive its request body. release queued credit
    /// immediately and return future DATA to the window without buffering it.
    fn discard(&self) {
        self.reader.take();
        if let Some(inbox) = self.inbox.take() {
            self.release(inbox.unread());
        }
    }

    fn wake(&self, end: bool) {
        self.ended.set(end);
        if let Some(reader) = self.reader.take() {
            reader.wake();
        }
    }

    pub fn fail(&self, error: Error) {
        self.failure.borrow_mut().get_or_insert(error);
        self.wake(self.ended.get());
        self.reset.notify_waiters();
    }

    /// an upload can fail after the other half already delivered headers.
    fn cancel(&self) {
        self.conn.update(|proto| proto.send_reset(self.id, Reason::CANCEL));
        self.fail(Error::StreamReset(Reason::CANCEL));
    }

    pub async fn failed(&self) -> Error {
        loop {
            if let Some(error) = self.failure.borrow().clone() {
                return error;
            }
            self.reset.notified().await;
        }
    }

    /// reset on cancellation, timeout or source error, including while
    /// waiting for DATA or blocked by the peer's flow-control window.
    pub async fn send(
        &self,
        mut body: impl Body<Data = Bytes, Error = io::Error> + Unpin,
    ) -> anyhow::Result<()> {
        let guard = DropGuard::new(self, |stream| stream.cancel());
        let write = async {
            loop {
                let (mut data, end) = match body.frame().await.transpose()? {
                    None => (Bytes::new(), true),
                    Some(frame) => match frame.into_data() {
                        Ok(bytes) => (bytes, body.is_end_stream()),
                        Err(frame) => {
                            let Ok(mut fields) = frame.into_trailers() else { continue };
                            strip_hop_headers(&mut fields);
                            self.conn
                                .update(|proto| proto.send_trailers(self.id, &fields))?;
                            break;
                        }
                    },
                };
                while !self.conn.data(self.id, &mut data, end)? {
                    self.conn.writable.notified().await;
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
        // a cancelled attempt may never have taken its response body.
        self.discard();
    }
}

impl Stream<ClientSide> {
    pub async fn receive(
        self: &Rc<Self>,
    ) -> Result<Response<Receive<ClientSide>>, Error> {
        let (mut head, length) = poll_fn(|cx| {
            if let Some(head) = self.head.take() {
                return Poll::Ready(Ok(head));
            }
            if let Some(error) = self.failure.borrow().clone() {
                return Poll::Ready(Err(error));
            }
            self.reader.set(Some(cx.waker().clone()));
            Poll::Pending
        })
        .await?;
        let body = Receive::new(self.clone(), &mut head.headers, length);
        Ok(Response::from_parts(head, body))
    }
}

/// Content-Length is a size hint. only END_STREAM finishes a message.
pub struct Receive<S: Side> {
    stream: Rc<Stream<S>>,
    remaining: Option<u64>,
}

impl<S: Side> Receive<S> {
    pub fn new(
        stream: Rc<Stream<S>>,
        headers: &mut HeaderMap,
        remaining: Option<u64>,
    ) -> Self {
        // the decoder checks duplicate lengths for equality. pass on one field.
        if headers.get_all(header::CONTENT_LENGTH).iter().nth(1).is_some() {
            headers
                .insert(header::CONTENT_LENGTH, headers[header::CONTENT_LENGTH].clone());
        }
        Self { stream, remaining }
    }
}

impl<S: Side> Drop for Receive<S> {
    fn drop(&mut self) {
        // abandoning an upstream response must interrupt any duplex upload.
        if S::IS_CLIENT && !self.stream.ended.get() {
            self.stream.cancel();
        }
        self.stream.discard();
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
        if let Some(frame) = stream.inbox.borrow_mut().as_mut().and_then(Inbox::pop) {
            if let Some(data) = frame.data_ref() {
                stream.release(data.len());
                if let Some(left) = &mut this.remaining {
                    *left = left.saturating_sub(data.len() as u64);
                }
            }
            return Poll::Ready(Some(Ok(frame)));
        }
        if stream.ended.get() {
            return Poll::Ready(None);
        }
        if let Some(error) = stream.failure.borrow().clone() {
            return Poll::Ready(Some(Err(error)));
        }
        stream.reader.set(Some(cx.waker().clone()));
        Poll::Pending
    }

    fn is_end_stream(&self) -> bool {
        self.stream.ended.get()
            && self.stream.inbox.borrow().as_ref().is_none_or(Inbox::is_empty)
    }

    fn size_hint(&self) -> SizeHint {
        if self.is_end_stream() {
            return SizeHint::with_exact(0);
        }
        self.remaining.map(SizeHint::with_exact).unwrap_or_default()
    }
}
