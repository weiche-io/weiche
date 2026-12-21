//! poll the HTTP/3 receive stream on demand for the upstream request body.
use super::{
    Event, Flow,
    fields::{self, ContentLength},
};
use bytes::{Buf, Bytes};
use futures::FutureExt;
use h3::{
    error::{Code, StreamError},
    server::RequestStream,
};
use h3_quinn::RecvStream;
use http::HeaderMap;
use http_body_util::BodyExt;
use hyper::body::{Body, Frame, SizeHint};
use std::{
    io,
    pin::Pin,
    task::{Context, Poll, ready},
};
use tokio::sync::oneshot;

/// malformed fields decoded by h3 require the same stream reset as a bad
/// content length, even when the first read reaches trailers (RFC 9114 §4.1.2).
fn receive_error(error: StreamError) -> io::Error {
    match error {
        StreamError::StreamError { code: Code::H3_MESSAGE_ERROR, .. } => {
            io::Error::new(io::ErrorKind::InvalidData, error)
        }
        _ => io::Error::other(error),
    }
}

/// a fixed-length consumer can stop polling as soon as the last byte arrives.
enum Delivery {
    /// forward each frame immediately, including any trailers.
    Streaming,
    /// the last DATA frame must wait for validation of the entire message.
    Fixed,
    /// all declared bytes arrived, but the peer has yet to finish the stream.
    Last(Bytes),
}

/// receive half of a request that still has frames to deliver.
struct Receiving {
    /// share the connection id across the independently owned upload and reply.
    trace: Flow,
    /// owns the peer's stream until completion or body cancellation.
    stream: RequestStream<RecvStream, Bytes>,
    /// present during DATA, then cleared while waiting for trailers and FIN.
    data: Option<ContentLength>,
    /// when the consumer can safely observe the end of the message.
    delivery: Delivery,
    /// wake the response writer to reset a malformed message.
    reject: oneshot::Sender<()>,
}

impl Receiving {
    /// check the declared length before handing each DATA chunk to the backend.
    fn poll_data(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<Option<Bytes>>> {
        let Some(length) = &mut self.data else { return Poll::Ready(Ok(None)) };
        while let Some(mut chunk) =
            ready!(self.stream.poll_recv_data(cx)).map_err(receive_error)?
        {
            let size = chunk.remaining();
            length.consume(size)?;
            self.trace.record(Event::Up, size);
            if size == 0 {
                continue;
            }
            let data = chunk.copy_to_bytes(size);
            // validate excess DATA and trailers before completing a fixed-length body.
            if matches!(self.delivery, Delivery::Fixed) && length.remaining() == Some(0) {
                self.delivery = Delivery::Last(data);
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
    /// validate the initial fields and report later framing errors to the response writer.
    pub fn new(
        mut stream: RequestStream<RecvStream, Bytes>,
        headers: &HeaderMap,
        trace: Flow,
    ) -> Result<(Self, oneshot::Receiver<()>), Code> {
        let length = ContentLength::parse(headers)
            .inspect_err(|&code| stream.stop_sending(code))?;
        let (reject, malformed) = oneshot::channel();
        let receiving = Receiving {
            trace,
            stream,
            data: Some(length),
            delivery: Delivery::Streaming,
            reject,
        };
        let upload = Self { receiving: Some(Box::new(receiving)), first: None };
        Ok((upload, malformed))
    }

    /// inspect the stream only after admission. a positive length rules out
    /// immediate EOF, but an open zero-length stream may still carry trailers.
    pub fn start(&mut self, fixed: bool) -> io::Result<()> {
        let Some(stream) = &mut self.receiving else { return Ok(()) };
        match stream.data.as_ref().and_then(ContentLength::remaining) {
            Some(1..) if fixed => stream.delivery = Delivery::Fixed,
            Some(1..) => {}
            _ => {
                if let Some(frame) = self.frame().now_or_never() {
                    self.first = frame.transpose()?;
                }
            }
        }
        Ok(())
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
                .map_err(receive_error)
                .and_then(|trailers| trailers.map(fields::trailers).transpose()),
            Err(error) => Err(error),
        };
        let mut receiving = self.receiving.take().expect("active HTTP/3 upload");
        match terminal {
            Ok(trailers) => {
                // unannounced trailers cannot follow a fixed-length HTTP/1 body.
                let frame = match receiving.delivery {
                    Delivery::Last(data) => Some(Frame::data(data)),
                    _ => trailers.map(Frame::trailers),
                };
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

    /// advertise only a length the consumer can use to terminate the upload.
    fn size_hint(&self) -> SizeHint {
        let Some(stream) = &self.receiving else { return SizeHint::default() };
        let size = match &stream.delivery {
            Delivery::Streaming => None,
            Delivery::Fixed => stream.data.as_ref().and_then(ContentLength::remaining),
            Delivery::Last(data) => Some(data.len() as u64),
        };
        size.map(SizeHint::with_exact).unwrap_or_default()
    }
}
