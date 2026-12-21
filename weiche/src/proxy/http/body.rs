//! adapt worker-local transport bodies for proxy dispatch.
use super::super::{
    net::h3,
    up::{Http2Lease, PooledBody, TimedBody},
};
use super::{
    h2::{Incoming as Http2Body, Receive},
    replay::{Buffered, Recording},
    upload::Upload,
};
use bytes::Bytes;
use http_body::{Body, Frame, SizeHint};
use http_body_util::Full;
use hyper::body::Incoming;
use std::{
    io,
    pin::Pin,
    rc::Rc,
    task::{Context, Poll},
};

/// upload received from the downstream transport.
pub enum RequestBody {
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

impl RequestBody {
    /// expose validated HTTP/2 frames to the framing adapter.
    pub fn http2(body: Receive) -> Self {
        Self::Stream(Upload::new(Source::Http2(body)))
    }

    /// defer reading QUIC streams until admission.
    pub fn http3(body: h3::Upload) -> Self {
        Self::Stream(Upload::new(Source::Http3(body)))
    }
}

/// downstream response with either a complete local payload or a leased upstream body.
pub enum ResponseBody {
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
        TimedBody<PooledBody>,
    ),
}

/// forward inline body variants and normalize the first variant's transport error.
macro_rules! forward_body {
    ($name:ident, $first:ident, $($rest:ident),+) => {
        impl Body for $name {
            type Data = Bytes;
            type Error = io::Error;

            /// preserve data and trailer frames from the active body.
            fn poll_frame(
                self: Pin<&mut Self>,
                cx: &mut Context<'_>,
            ) -> Poll<Option<Result<Frame<Bytes>, io::Error>>> {
                match self.get_mut() {
                    Self::$first(body) => {
                        Pin::new(body).poll_frame(cx).map_err(io::Error::other)
                    }
                    $(Self::$rest(body) => Pin::new(body).poll_frame(cx),)+
                }
            }

            /// report whether the active body has finished.
            fn is_end_stream(&self) -> bool {
                match self {
                    Self::$first(body) => body.is_end_stream(),
                    $(Self::$rest(body) => body.is_end_stream(),)+
                }
            }

            /// preserve the active body's framing estimate.
            fn size_hint(&self) -> SizeHint {
                match self {
                    Self::$first(body) => body.size_hint(),
                    $(Self::$rest(body) => body.size_hint(),)+
                }
            }
        }
    };
}

forward_body!(Source, Http2, Http3);
forward_body!(RequestBody, Incoming, Stream, Recording, Buffered);
forward_body!(ResponseBody, Full, Http1, Http2);
