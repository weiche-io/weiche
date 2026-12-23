//! stream HTTP/1 data and trailers directly from the connection buffer.
use super::{Input, Socket};
use bytes::Bytes;
use http_body::{Body, Frame, SizeHint};
use http_kit_h1::proto::{BodyDecoder, BodyKind, Decoded};
use std::{
    cell::RefCell,
    io,
    pin::Pin,
    rc::Rc,
    task::{Context, Poll, ready},
};

/// the only reader until the current message reaches its boundary.
pub struct Incoming {
    input: Option<Rc<RefCell<Input>>>,
    fixed: bool,
}

impl Socket {
    pub(super) fn incoming(&self, kind: BodyKind) -> Incoming {
        let decoder = BodyDecoder::new(kind);
        let input = (!decoder.is_done()).then(|| self.input.clone());
        self.input.borrow_mut().decoder = decoder;
        Incoming { input, fixed: matches!(kind, BodyKind::Length(_)) }
    }
}

impl Input {
    /// drive the decoder until it emits a frame or needs another receive completion.
    fn poll_decode(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<Decoded>> {
        loop {
            if let Some(frame) = self
                .decoder
                .decode(&mut self.buf, &self.limits)
                .map_err(io::Error::other)?
            {
                return Poll::Ready(Ok(frame));
            }
            if ready!(self.poll_more(cx))? == 0 {
                return Poll::Ready(
                    self.decoder
                        .decode_eof(&mut self.buf, &self.limits)
                        .map_err(io::Error::other),
                );
            }
        }
    }
}

impl Body for Incoming {
    type Data = Bytes;
    type Error = io::Error;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<io::Result<Frame<Bytes>>>> {
        let Some(input) = &self.input else { return Poll::Ready(None) };
        let result = ready!(input.borrow_mut().poll_decode(cx));
        if result.is_err() || input.borrow().decoder.is_done() {
            self.input = None;
        }
        Poll::Ready(match result {
            Ok(Decoded::Data(data)) => Some(Ok(Frame::data(data))),
            Ok(Decoded::Trailers(headers)) => Some(Ok(Frame::trailers(headers))),
            Ok(Decoded::End) => None,
            Err(error) => Some(Err(error)),
        })
    }

    fn is_end_stream(&self) -> bool {
        self.input.is_none()
    }

    fn size_hint(&self) -> SizeHint {
        match &self.input {
            None => SizeHint::with_exact(0),
            Some(input) if self.fixed => SizeHint::with_exact(
                input.borrow().decoder.raw_run().expect("fixed body"),
            ),
            Some(_) => SizeHint::default(),
        }
    }
}
