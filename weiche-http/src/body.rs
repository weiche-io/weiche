//! adapt worker-local transport bodies for proxy dispatch.
use super::{
    client::ResponseSlot,
    h1::Incoming,
    h2::{self, Receive},
    h3,
    replay::{Buffered, Recording},
    upload::Upload,
};
use bytes::Bytes;
use futures::FutureExt;
use http_body::{Body, Frame, SizeHint};
use http_body_util::{BodyExt, Full};
use std::{
    io,
    pin::Pin,
    task::{Context, Poll, ready},
    time::Instant,
};

/// upload received from the downstream transport.
pub struct RequestBody {
    pub(crate) source: RequestKind,
    /// a split first frame already seen by the recorder, with its original length hint.
    first: Option<Box<(u64, Frame<Bytes>)>>,
    /// a streaming upload has at most one recorder, regardless of retry count.
    pub(crate) recording: Option<Box<Recording>>,
}

pub enum RequestKind {
    /// HTTP/1 already has a message boundary enforced by its decoder.
    Incoming(Incoming),
    /// HTTP/2 or HTTP/3 stream whose end is independent of its DATA length.
    Stream(Upload),
    /// complete upload from a previous attempt.
    Buffered(Buffered),
}

/// transport codecs validate their own DATA and trailing fields.
pub enum Source {
    /// HTTP/2 receive stream.
    Http2(Receive),
    /// HTTP/3 receive stream.
    Http3(h3::Upload),
}

impl From<Incoming> for RequestBody {
    fn from(body: Incoming) -> Self {
        Self::new(RequestKind::Incoming(body))
    }
}

impl RequestBody {
    pub(crate) fn new(source: RequestKind) -> Self {
        Self { source, first: None, recording: None }
    }

    /// take a complete fixed-length upload without waiting for DATA or FIN.
    pub(crate) fn ready_data(&mut self, length: u64) -> io::Result<Option<Bytes>> {
        let Some(Some(frame)) = self.frame().now_or_never() else {
            return Ok(None);
        };
        let frame = frame?;
        // only a single DATA frame matching Content-Length can go straight
        // onto the wire. leave all other framing to the streaming encoder.
        if self.is_end_stream()
            && frame.data_ref().is_some_and(|data| data.len() as u64 == length)
        {
            return Ok(frame.into_data().ok());
        }
        self.first = Some(Box::new((length, frame)));
        Ok(None)
    }

    /// expose validated HTTP/2 frames to the framing adapter.
    pub(crate) fn http2(body: Receive) -> Self {
        Self::new(RequestKind::Stream(Upload::new(Source::Http2(body))))
    }

    /// defer reading QUIC streams until admission.
    pub(crate) fn http3(body: h3::Upload) -> Self {
        Self::new(RequestKind::Stream(Upload::new(Source::Http3(body))))
    }
}

impl Body for RequestBody {
    type Data = Bytes;
    type Error = io::Error;

    /// the source alone drives framing and flow control.
    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<io::Result<Frame<Bytes>>>> {
        let this = self.get_mut();
        // returning a peeked frame through the recorder again would duplicate it.
        if let Some(first) = this.first.take() {
            return Poll::Ready(Some(Ok(first.1)));
        }
        let frame = ready!(Pin::new(&mut this.source).poll_frame(cx));
        if let Some(recording) = this.recording.take() {
            this.recording =
                recording.observe(frame.as_ref(), this.source.is_end_stream());
        }
        Poll::Ready(frame)
    }

    fn is_end_stream(&self) -> bool {
        self.first.is_none() && self.source.is_end_stream()
    }

    fn size_hint(&self) -> SizeHint {
        match &self.first {
            Some(first) => SizeHint::with_exact(first.0),
            None => self.source.size_hint(),
        }
    }
}

/// an absent source has already released its stream or connection.
pub struct ResponseBody {
    pub(crate) source: Option<ResponseKind>,
    /// one deadline covers interim writes, delivery and any trailing upload.
    pub(crate) deadline: Option<Instant>,
}

pub enum ResponseKind {
    /// local response with a known length.
    Full(Full<Bytes>),
    /// the stream already holds its lease across both directions.
    Http2(h2::Incoming),
    /// only a complete response can return this socket to the pool.
    Http1(Incoming, ResponseSlot),
}

impl ResponseBody {
    /// an empty response may never be polled by the downstream codec.
    pub(crate) fn new(source: ResponseKind, deadline: Option<Instant>) -> Self {
        let mut body = Self { source: Some(source), deadline };
        if body.is_end_stream() {
            body.complete();
        }
        body
    }

    fn complete(&mut self) {
        if let Some(ResponseKind::Http1(_, ResponseSlot::Reuse(lease))) =
            self.source.take()
        {
            lease.recycle();
        }
    }
}

impl Body for ResponseBody {
    type Data = Bytes;
    type Error = io::Error;

    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<io::Result<Frame<Bytes>>>> {
        let this = self.get_mut();
        let Some(body) = &mut this.source else { return Poll::Ready(None) };
        // timeout_at polls the write first. never yield a frame past its deadline.
        if this.deadline.is_some_and(|end| Instant::now() >= end) {
            this.source = None;
            return Poll::Ready(Some(Err(io::ErrorKind::TimedOut.into())));
        }
        let frame = ready!(Pin::new(&mut *body).poll_frame(cx));
        // trailers and final DATA may be the last poll before downstream delivery.
        match &frame {
            Some(Err(_)) => this.source = None,
            Some(Ok(f)) if !f.is_trailers() && !body.is_end_stream() => {}
            _ => this.complete(),
        }
        Poll::Ready(frame)
    }

    fn is_end_stream(&self) -> bool {
        self.source.as_ref().is_none_or(Body::is_end_stream)
    }

    fn size_hint(&self) -> SizeHint {
        self.source
            .as_ref()
            .map_or_else(|| SizeHint::with_exact(0), Body::size_hint)
    }
}

/// preserve I/O errors and convert only bodies with a foreign error type.
macro_rules! forward_body {
    ($kind:ident, $($variant:ident $(=> $convert:path)?),+) => {
        impl Body for $kind {
            type Data = Bytes;
            type Error = io::Error;

            /// preserve data and trailer frames from the active body.
            fn poll_frame(
                self: Pin<&mut Self>,
                cx: &mut Context<'_>,
            ) -> Poll<Option<Result<Frame<Bytes>, io::Error>>> {
                match self.get_mut() {
                    $(Self::$variant(body, ..) => Pin::new(body).poll_frame(cx)$(.map_err($convert))?,)+
                }
            }

            /// report whether the active body has finished.
            fn is_end_stream(&self) -> bool {
                match self {
                    $(Self::$variant(body, ..) => body.is_end_stream(),)+
                }
            }

            /// preserve the active body's framing estimate.
            fn size_hint(&self) -> SizeHint {
                match self {
                    $(Self::$variant(body, ..) => body.size_hint(),)+
                }
            }
        }
    };
}

forward_body!(Source, Http2 => io::Error::other, Http3);
forward_body!(RequestKind, Incoming, Stream, Buffered);
forward_body!(ResponseKind, Full => io::Error::other, Http1, Http2 => io::Error::other);
