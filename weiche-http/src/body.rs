//! adapt worker-local transport bodies for proxy dispatch.
use super::{
    client::{Http2Lease, ResponseSlot, TimedBody},
    h1::Incoming,
    h2::{Incoming as Http2Body, Receive},
    h3,
    replay::{Buffered, Recording},
    upload::Upload,
};
use bytes::Bytes;
use http_body::{Body, Frame, SizeHint};
use http_body_util::Full;
use std::{
    io,
    pin::Pin,
    rc::Rc,
    task::{Context, Poll, ready},
};

/// upload received from the downstream transport.
pub struct RequestBody {
    pub(crate) source: RequestKind,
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
        Self { source, recording: None }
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
        let frame = ready!(Pin::new(&mut this.source).poll_frame(cx));
        if let Some(recording) = this.recording.take() {
            this.recording =
                recording.observe(frame.as_ref(), this.source.is_end_stream());
        }
        Poll::Ready(frame)
    }

    fn is_end_stream(&self) -> bool {
        self.source.is_end_stream()
    }

    fn size_hint(&self) -> SizeHint {
        self.source.size_hint()
    }
}

/// downstream response with either a complete local payload or a leased upstream body.
pub struct ResponseBody(pub(crate) ResponseKind);

pub enum ResponseKind {
    /// local response with a known length.
    Full(
        /// buffered bytes for the response.
        Full<Bytes>,
    ),
    /// one stream whose upload may still be in progress.
    Http2(TimedBody<Http2Body, Rc<Http2Lease>>),
    /// HTTP/1 response with an exclusive lease.
    Http1(
        /// leased body with its attempt deadline.
        TimedBody<Incoming, ResponseSlot>,
    ),
}

/// preserve I/O errors and convert only bodies with a foreign error type.
macro_rules! forward_body {
    ($name:ident $(.$field:tt)? as $kind:ident, $($variant:ident $(=> $convert:path)?),+) => {
        impl Body for $name {
            type Data = Bytes;
            type Error = io::Error;

            /// preserve data and trailer frames from the active body.
            fn poll_frame(
                self: Pin<&mut Self>,
                cx: &mut Context<'_>,
            ) -> Poll<Option<Result<Frame<Bytes>, io::Error>>> {
                match &mut self.get_mut()$(.$field)? {
                    $($kind::$variant(body) => Pin::new(body).poll_frame(cx)$(.map_err($convert))?,)+
                }
            }

            /// report whether the active body has finished.
            fn is_end_stream(&self) -> bool {
                match &self$(.$field)? {
                    $($kind::$variant(body) => body.is_end_stream(),)+
                }
            }

            /// preserve the active body's framing estimate.
            fn size_hint(&self) -> SizeHint {
                match &self$(.$field)? {
                    $($kind::$variant(body) => body.size_hint(),)+
                }
            }
        }
    };
}

forward_body!(Source as Source, Http2 => io::Error::other, Http3);
forward_body!(RequestKind as RequestKind, Incoming, Stream, Buffered);
forward_body!(ResponseBody.0 as ResponseKind, Full => io::Error::other, Http1, Http2);
