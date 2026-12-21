//! adapt independent DATA and end-of-stream signals to the chosen upstream framing.
use super::body::Source;
use bytes::Bytes;
use futures::FutureExt;
use http_body_util::BodyExt;
use hyper::body::{Body, Frame, SizeHint};
use std::{
    io,
    pin::Pin,
    task::{Context, Poll, ready},
};

/// a stream whose declared length alone does not imply completion.
pub struct Upload {
    /// the transport owns validation and flow control.
    source: Source,
    /// a fixed-length consumer stops polling after the declared bytes.
    fixed: bool,
    /// the first streaming frame or the last fixed-length frame.
    held: Option<Frame<Bytes>>,
}

impl Upload {
    /// do not read before a backend sender is available.
    pub fn new(source: Source) -> Self {
        Self { source, fixed: false, held: None }
    }

    /// inspect only immediately available frames. an open stream of length
    /// zero can still carry trailers and must keep streaming framing.
    pub fn start(&mut self, fixed: bool) -> io::Result<()> {
        if matches!(self.source.size_hint().exact(), Some(1..)) {
            self.fixed = fixed;
        } else if !self.source.is_end_stream()
            && let Some(Some(frame)) = self.frame().now_or_never()
        {
            self.held = Some(frame?);
        }
        Ok(())
    }
}

impl Body for Upload {
    type Data = Bytes;
    type Error = io::Error;

    /// for a fixed-length consumer observe FIN before handing over the last
    /// bytes. trailing fields cannot be encoded after a fixed-length body.
    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<io::Result<Frame<Bytes>>>> {
        let this = &mut *self;
        if !this.fixed
            && let Some(frame) = this.held.take()
        {
            return Poll::Ready(Some(Ok(frame)));
        }
        loop {
            let frame = ready!(Pin::new(&mut this.source).poll_frame(cx)).transpose()?;
            let Some(data) = frame.as_ref().and_then(Frame::data_ref) else {
                return Poll::Ready(this.held.take().or(frame).map(Ok));
            };
            if data.is_empty() {
                continue;
            }
            if this.fixed
                && this.source.size_hint().exact() == Some(0)
                && !this.source.is_end_stream()
            {
                this.held = frame;
                continue;
            }
            return Poll::Ready(frame.map(Ok));
        }
    }

    /// buffered frames remain observable even after transport EOF.
    fn is_end_stream(&self) -> bool {
        self.held.is_none() && self.source.is_end_stream()
    }

    /// count retained data while the terminal signal is pending.
    fn size_hint(&self) -> SizeHint {
        match &self.held {
            Some(frame) if self.fixed => {
                SizeHint::with_exact(frame.data_ref().expect("held DATA").len() as u64)
            }
            Some(_) => SizeHint::default(),
            None => self.source.size_hint(),
        }
    }
}
