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
    task::{Context, Poll},
};

/// upload received from the downstream transport.
pub struct RequestBody(pub(crate) RequestKind);

pub enum RequestKind {
    /// HTTP/1 already has a message boundary enforced by its decoder.
    Incoming(Incoming),
    /// HTTP/2 or HTTP/3 stream whose end is independent of its DATA length.
    Stream(Upload),
    /// pass through the first upload while retaining a bounded copy.
    Recording(Recording),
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
        Self(RequestKind::Incoming(body))
    }
}

impl RequestBody {
    /// expose validated HTTP/2 frames to the framing adapter.
    pub(crate) fn http2(body: Receive) -> Self {
        Self(RequestKind::Stream(Upload::new(Source::Http2(body))))
    }

    /// defer reading QUIC streams until admission.
    pub(crate) fn http3(body: h3::Upload) -> Self {
        Self(RequestKind::Stream(Upload::new(Source::Http3(body))))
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
forward_body!(RequestBody.0 as RequestKind, Incoming, Stream, Recording, Buffered);
forward_body!(ResponseBody.0 as ResponseKind, Full => io::Error::other, Http1, Http2);
