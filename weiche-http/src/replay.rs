//! retain a bounded replay only as the first backend consumes the downstream upload.
use super::{RequestBody, body::RequestKind};
use bytes::{Bytes, BytesMut};
use http::{HeaderMap, Request, request::Parts};
use http_body::{Body, Frame, SizeHint};
use std::{
    cell::OnceCell,
    io,
    pin::Pin,
    rc::Rc,
    task::{Context, Poll},
};

/// publish the filtered head and complete body together, at most once.
pub struct Replay {
    head: Parts,
    finished: OnceCell<Buffered>,
}

impl Replay {
    /// capture only after admission, without reading ahead.
    pub fn track(
        request: Request<RequestBody>,
        limit: usize,
    ) -> (Request<RequestBody>, Option<Rc<Self>>) {
        let (head, mut body) = request.into_parts();
        let ready = match &body.source {
            // trailers can hide the payload length from size_hint.
            RequestKind::Buffered(buffer) if buffer.bytes.len() <= limit => {
                Some(buffer.clone())
            }
            RequestKind::Buffered(_) => return (Request::from_parts(head, body), None),
            _ if body.size_hint().lower() > limit as u64 => {
                return (Request::from_parts(head, body), None);
            }
            _ if body.is_end_stream() => Some(Buffered::default()),
            _ => None,
        };
        let replay = Rc::new(Self { head: head.clone(), finished: OnceCell::new() });
        if let Some(buffer) = ready {
            replay.finished.set(buffer).ok();
        } else {
            body.recording = Some(Box::new(Recording {
                bytes: BytesMut::new(),
                limit,
                replay: replay.clone(),
            }));
        }
        (Request::from_parts(head, body), Some(replay))
    }

    /// clone the head only after the entire capture is available.
    pub fn request(&self) -> Option<Request<RequestBody>> {
        let body = self.finished.get()?.clone();
        Some(Request::from_parts(
            self.head.clone(),
            RequestBody::new(RequestKind::Buffered(body)),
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

/// only incomplete streams need a mutable capture buffer.
pub struct Recording {
    bytes: BytesMut,
    limit: usize,
    replay: Rc<Replay>,
}

impl Recording {
    /// retain the recorder only while the capture is both valid and incomplete.
    pub fn observe(
        mut self: Box<Self>,
        frame: Option<&io::Result<Frame<Bytes>>>,
        ended: bool,
    ) -> Option<Box<Self>> {
        let trailers = match frame {
            Some(Err(_)) => return None,
            Some(Ok(frame)) => {
                if let Some(data) = frame.data_ref() {
                    // an untrusted streaming body can exceed its initial size hint.
                    if data.len() > self.limit - self.bytes.len() {
                        return None;
                    }
                    self.bytes.extend_from_slice(data);
                }
                if !ended && !frame.is_trailers() {
                    return Some(self);
                }
                frame.trailers_ref().cloned()
            }
            None => None,
        };
        // a final data frame or trailers may be the last poll of this upload.
        let body = Buffered { bytes: self.bytes.freeze(), trailers };
        self.replay.finished.set(body).ok();
        None
    }
}

impl From<Bytes> for RequestBody {
    /// build an already complete upload without requiring a downstream socket.
    fn from(bytes: Bytes) -> Self {
        Self::new(RequestKind::Buffered(Buffered { bytes, trailers: None }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use http_body_util::BodyExt;

    #[test]
    fn buffered_retries_share_the_payload_before_the_first_poll() {
        let bytes = Bytes::from(vec![42; 1024]);
        let request = Request::new(RequestBody::from(bytes.clone()));
        let (first, replay) = Replay::track(request, bytes.len());
        // a complete upload needs no recorder or read-ahead, even on early rejection.
        assert!(first.body().recording.is_none());
        let replay = replay.unwrap();
        for _ in 0..2 {
            let mut body = replay.request().unwrap().into_body();
            let frame = futures::executor::block_on(body.frame()).unwrap().unwrap();
            let data = frame.into_data().unwrap();
            // each attempt owns its cursor into the same backing allocation.
            assert_eq!(data.as_ptr(), bytes.as_ptr());
            assert_eq!(data, bytes);
        }
    }

    #[test]
    fn buffered_trailers_cannot_hide_an_oversized_payload() {
        let body = Buffered {
            bytes: Bytes::from_static(b"12345"),
            trailers: Some(HeaderMap::new()),
        };
        // a replay with trailers has no fixed framing length.
        let request = Request::new(RequestBody::new(RequestKind::Buffered(body)));
        let (_, replay) = Replay::track(request, 4);
        assert!(replay.is_none());
    }
}
