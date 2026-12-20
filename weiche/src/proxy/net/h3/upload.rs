//! poll the HTTP/3 receive stream on demand for the upstream request body.
use super::{
    Event, Flow,
    fields::{self, ContentLength},
};
use bytes::{Buf, Bytes};
use h3::{error::Code, server::RequestStream};
use h3_quinn::RecvStream;
use http::{HeaderMap, HeaderValue, Method, header};
use http_body_util::BodyExt;
use hyper::body::{Body, Frame};
use std::{
    io,
    pin::Pin,
    task::{Context, Poll, ready},
};
use tokio::sync::oneshot;

/// receive half of a request that still has frames to deliver.
struct Receiving {
    /// share the connection id across the independently owned upload and reply.
    trace: Flow,
    /// owns the peer's stream until completion or body cancellation.
    stream: RequestStream<RecvStream, Bytes>,
    /// present during DATA, then cleared while waiting for trailers and FIN.
    data: Option<ContentLength>,
    /// fixed-length HTTP/1 uploads hold their last chunk until the stream is valid.
    last: Option<Bytes>,
    /// wake the response writer to reset a malformed message.
    reject: oneshot::Sender<()>,
}

impl Receiving {
    /// check the declared length before handing each DATA chunk to the backend.
    fn poll_data(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<Option<Bytes>>> {
        let Some(length) = &mut self.data else { return Poll::Ready(Ok(None)) };
        while let Some(mut chunk) =
            ready!(self.stream.poll_recv_data(cx)).map_err(io::Error::other)?
        {
            let size = chunk.remaining();
            // empty DATA frames do not determine whether the request has content.
            if size == 0 {
                continue;
            }
            length.consume(size)?;
            self.trace.record(Event::Up, size);
            let data = chunk.copy_to_bytes(size);
            // hyper stops polling at Content-Length. check for excess DATA and
            // validate the trailing section before letting it finish the request.
            if let Some(last) = &mut self.last
                && length.remaining() == Some(0)
            {
                *last = data;
                continue;
            }
            return Poll::Ready(Ok(Some(data)));
        }
        length.finish()?;
        self.data = None;
        Poll::Ready(Ok(None))
    }
}

/// upstream-owned HTTP/3 upload, released after trailers, EOF or an error.
pub struct Upload {
    /// keep the QUIC stream out of the shared request body's inline storage.
    receiving: Option<Box<Receiving>>,
    /// first frame, if checking for FIN encountered DATA or trailers instead.
    first: Option<Frame<Bytes>>,
}

impl Upload {
    /// signal the response writer separately from the body error delivered to Hyper.
    pub fn new(
        stream: RequestStream<RecvStream, Bytes>,
        length: ContentLength,
        trace: Flow,
    ) -> (Self, oneshot::Receiver<()>) {
        let (reject, malformed) = oneshot::channel();
        let receiving = Receiving {
            trace,
            stream,
            data: Some(length),
            last: None,
            reject,
        };
        (Self { receiving: Some(Box::new(receiving)), first: None }, malformed)
    }

    /// distinguish an empty HTTP/3 request from an upload before writing HTTP/1.1.
    pub async fn needs_chunked(
        &mut self,
        method: &Method,
        headers: &mut HeaderMap,
    ) -> io::Result<bool> {
        let receiving = self.receiving.as_mut().expect("undispatched HTTP/3 upload");
        let length = receiving.data.as_ref().and_then(ContentLength::remaining);
        // only the original length is authoritative, even after header filters.
        if let Some(length @ 1..) = length {
            if !headers.contains_key(header::CONTENT_LENGTH) {
                return Ok(true);
            }
            headers.insert(header::CONTENT_LENGTH, length.into());
            receiving.last = Some(Bytes::new());
            return Ok(false);
        }
        // do not delay an open upload or a client waiting for 100 Continue.
        if headers.contains_key(header::EXPECT)
            || (length.is_none() && !matches!(*method, Method::GET | Method::HEAD))
        {
            return Ok(true);
        }
        // HTTP/3 has no END_STREAM flag on HEADERS. only a validated FIN lets
        // hyper skip polling the upload, even when Content-Length is zero.
        self.first = self.frame().await.transpose()?;
        if self.first.is_some() {
            return Ok(true);
        }
        if length == Some(0) && headers.contains_key(header::CONTENT_LENGTH) {
            headers.insert(header::CONTENT_LENGTH, HeaderValue::from_static("0"));
        } else {
            headers.remove(header::CONTENT_LENGTH);
        }
        Ok(false)
    }
}

impl Drop for Upload {
    /// allow the client to keep an early response when the proxy skips the remaining upload.
    fn drop(&mut self) {
        if let Some(receiving) = &mut self.receiving {
            receiving.stream.stop_sending(Code::H3_NO_ERROR);
        }
    }
}

impl Body for Upload {
    type Data = Bytes;
    type Error = io::Error;

    /// poll one frame with the backend's waker and release the stream at its end.
    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<io::Result<Frame<Bytes>>>> {
        if let Some(frame) = self.first.take() {
            return Poll::Ready(Some(Ok(frame)));
        }
        let Some(receiving) = &mut self.receiving else { return Poll::Ready(None) };
        let terminal = match ready!(receiving.poll_data(cx)) {
            Ok(Some(data)) => return Poll::Ready(Some(Ok(Frame::data(data)))),
            Ok(None) => ready!(receiving.stream.poll_recv_trailers(cx))
                .map_err(io::Error::other)
                .and_then(|trailers| trailers.map(fields::trailers).transpose()),
            Err(error) => Err(error),
        };
        let mut receiving = self.receiving.take().expect("active HTTP/3 upload");
        match terminal {
            Ok(trailers) => {
                // unannounced trailers cannot follow a fixed-length HTTP/1 body.
                let frame = receiving
                    .last
                    .map(Frame::data)
                    .or_else(|| trailers.map(Frame::trailers));
                Poll::Ready(frame.map(Ok))
            }
            Err(error) => {
                if error.kind() == io::ErrorKind::InvalidData {
                    receiving.stream.stop_sending(Code::H3_MESSAGE_ERROR);
                    let _ = receiving.reject.send(());
                }
                Poll::Ready(Some(Err(error)))
            }
        }
    }

    /// report completion after trailers, EOF or an error.
    fn is_end_stream(&self) -> bool {
        self.first.is_none() && self.receiving.is_none()
    }
}
