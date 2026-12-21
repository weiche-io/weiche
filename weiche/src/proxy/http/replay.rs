//! retain a bounded replay only as the first backend consumes the downstream upload.
use super::{ProxyError, RequestBody, wire::prepare_upload};
use bytes::{Bytes, BytesMut};
use http::{HeaderMap, Request, request::Parts};
use hyper::body::{Body, Frame, SizeHint};
use std::{
    cell::OnceCell,
    io,
    pin::Pin,
    rc::Rc,
    task::{Context, Poll, ready},
};

/// an unsent request and the optional recording for later attempts.
pub struct Pending {
    /// a sender takes this at dispatch and can return it if no bytes were sent.
    pub request: Option<Request<RequestBody>>,
    /// a returned request keeps its framing; a newly buffered replay needs its own.
    prepared: bool,
    /// capture the original upload at most once.
    limit: Option<usize>,
    replay: Option<Replay>,
}

impl Pending {
    /// leave the downstream stream untouched until a sender is available.
    pub fn new(request: Request<RequestBody>, limit: Option<usize>) -> Self {
        Self {
            request: Some(request),
            prepared: false,
            limit,
            replay: None,
        }
    }

    /// frame the request before wrapping its body for recording.
    pub fn prepare(&mut self) -> Result<(), ProxyError> {
        if self.prepared {
            return Ok(());
        }
        let mut request = prepare_upload(self.request.take().expect("pending upload"))?;
        if let Some(limit) = self.limit.take() {
            (request, self.replay) = Replay::track(request, limit);
        }
        self.request = Some(request);
        self.prepared = true;
        Ok(())
    }

    /// reuse an undispatched request or reconstruct a fully captured upload.
    pub fn retry(&mut self) -> bool {
        if self.request.is_none() {
            self.request = self.replay.as_ref().and_then(Replay::request);
            self.prepared = false;
        }
        self.request.is_some()
    }
}

/// the filtered request head and a complete copy of its upload, once available.
struct Replay {
    /// transformations run once, before capture.
    head: Parts,
    /// an early response, oversized upload or body error leaves this empty.
    finished: Rc<OnceCell<Buffered>>,
}

impl Replay {
    /// observe the first upload without delaying dispatch or reading ahead.
    fn track(
        request: Request<RequestBody>,
        limit: usize,
    ) -> (Request<RequestBody>, Option<Self>) {
        // a known oversized body can still be sent untouched after a failed dial.
        if request.body().size_hint().lower() > limit as u64 {
            return (request, None);
        }
        let (head, body) = request.into_parts();
        let finished = Rc::new(OnceCell::new());
        // hyper need never poll an empty upload, so mark it complete at selection time.
        let body = if body.is_end_stream() {
            finished.set(Buffered::default()).ok();
            body
        } else {
            RequestBody::Recording(Recording {
                source: Box::new(body),
                bytes: Some(BytesMut::new()),
                limit,
                finished: finished.clone(),
            })
        };
        let replay = Self { head: head.clone(), finished };
        (Request::from_parts(head, body), Some(replay))
    }

    /// rebuild the request only after all data and trailers have been observed.
    fn request(&self) -> Option<Request<RequestBody>> {
        Some(Request::from_parts(
            self.head.clone(),
            RequestBody::Buffered(self.finished.get()?.clone()),
        ))
    }
}

/// immutable upload shared by retries, with an independent frame cursor per attempt.
#[derive(Clone, Default)]
pub struct Buffered {
    /// remaining data, backed by the shared capture allocation.
    bytes: Bytes,
    /// trailing fields sent after data.
    trailers: Option<HeaderMap>,
}

impl Body for Buffered {
    type Data = Bytes;
    type Error = io::Error;

    /// emit the complete payload then its original trailers.
    fn poll_frame(
        mut self: Pin<&mut Self>,
        _: &mut Context<'_>,
    ) -> Poll<Option<io::Result<Frame<Bytes>>>> {
        let frame = if self.bytes.is_empty() {
            self.trailers.take().map(Frame::trailers)
        } else {
            Some(Frame::data(std::mem::take(&mut self.bytes)))
        };
        Poll::Ready(frame.map(Ok))
    }

    /// trailers keep the stream open after the final data.
    fn is_end_stream(&self) -> bool {
        self.bytes.is_empty() && self.trailers.is_none()
    }

    /// preserve chunked framing when an HTTP/1 replay carries trailers.
    fn size_hint(&self) -> SizeHint {
        if self.trailers.is_some() {
            SizeHint::default()
        } else {
            SizeHint::with_exact(self.bytes.len() as u64)
        }
    }
}

/// forward each original frame immediately while the upload fits the capture budget.
pub struct Recording {
    /// downstream transport still owns flow control and validation.
    source: Box<RequestBody>,
    /// discarded as soon as the body exceeds the limit.
    bytes: Option<BytesMut>,
    /// maximum retained payload per request.
    limit: usize,
    /// publish the immutable replay at end of stream.
    finished: Rc<OnceCell<Buffered>>,
}

impl Body for Recording {
    type Data = Bytes;
    type Error = io::Error;

    /// keep streaming an oversized body and never publish a truncated capture.
    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<io::Result<Frame<Bytes>>>> {
        let this = self.get_mut();
        let frame = ready!(Pin::new(&mut *this.source).poll_frame(cx));
        let Some(bytes) = &mut this.bytes else { return Poll::Ready(frame) };
        let trailers = match &frame {
            Some(Err(_)) => {
                this.bytes = None;
                return Poll::Ready(frame);
            }
            Some(Ok(received)) => {
                if let Some(data) = received.data_ref() {
                    // untrusted streaming bodies have no reliable upper size bound.
                    if data.len() > this.limit - bytes.len() {
                        this.bytes = None;
                        return Poll::Ready(frame);
                    }
                    bytes.extend_from_slice(data);
                }
                received.trailers_ref()
            }
            None => None,
        };
        // some transports finish on the last data frame and never poll for EOF.
        if trailers.is_some() || frame.is_none() || this.source.is_end_stream() {
            let body = Buffered {
                bytes: bytes.split().freeze(),
                trailers: trailers.cloned(),
            };
            this.finished.set(body).ok();
            this.bytes = None;
        }
        Poll::Ready(frame)
    }

    /// preserve downstream completion on the first attempt.
    fn is_end_stream(&self) -> bool {
        self.source.is_end_stream()
    }

    /// preserve downstream framing on the first attempt.
    fn size_hint(&self) -> SizeHint {
        self.source.size_hint()
    }
}
