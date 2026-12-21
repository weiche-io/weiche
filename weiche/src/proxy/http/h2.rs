//! HTTP/2 stream adapters shared by client and server.
use super::wire::strip_hop_headers;
use bytes::Bytes;
use h2::{RecvStream, SendStream};
use http::{HeaderMap, header};
use http_body_util::BodyExt;
use hyper::body::{Body, Frame, SizeHint};
use std::{
    future::poll_fn,
    io,
    pin::Pin,
    task::{Context, Poll, ready},
};

/// h2 validates the declared size, including duplicate values, as frames arrive.
pub struct Receive {
    /// DATA and trailers for one request or response.
    stream: RecvStream,
    /// track the size hint independently of END_STREAM.
    remaining: Option<u64>,
}

impl Receive {
    /// expose a single decimal field to other protocols.
    pub fn new(stream: RecvStream, headers: &mut HeaderMap) -> Self {
        let remaining = headers
            .get(header::CONTENT_LENGTH)
            .and_then(|value| value.to_str().ok()?.parse::<u64>().ok());
        if let Some(length) = remaining
            && headers.get_all(header::CONTENT_LENGTH).iter().nth(1).is_some()
        {
            headers.insert(header::CONTENT_LENGTH, length.into());
        }
        Self { stream, remaining }
    }
}

impl Body for Receive {
    type Data = Bytes;
    type Error = h2::Error;

    /// return window credit only once the next hop takes a chunk.
    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Self::Error>>> {
        if let Some(data) = ready!(self.stream.poll_data(cx)).transpose()? {
            self.stream.flow_control().release_capacity(data.len())?;
            if let Some(left) = &mut self.remaining {
                // HEAD and 304 lengths can describe a representation instead of DATA.
                *left = left.saturating_sub(data.len() as u64);
            }
            return Poll::Ready(Some(Ok(Frame::data(data))));
        }
        let trailers = ready!(self.stream.poll_trailers(cx))?;
        Poll::Ready(trailers.map(|fields| Ok(Frame::trailers(fields))))
    }

    fn is_end_stream(&self) -> bool {
        self.stream.is_end_stream()
    }

    fn size_hint(&self) -> SizeHint {
        if self.is_end_stream() {
            return SizeHint::with_exact(0);
        }
        self.remaining.map(SizeHint::with_exact).unwrap_or_default()
    }
}

/// forward with bounded buffering even if the peer stops reading. a reset
/// must interrupt a wait for the next frame as well as a flow-control stall.
pub async fn send(
    mut stream: SendStream<Bytes>,
    mut body: impl Body<Data = Bytes, Error = io::Error> + Unpin,
) -> anyhow::Result<()> {
    loop {
        let frame = tokio::select! {
            biased;
            reset = poll_fn(|cx| stream.poll_reset(cx)) => anyhow::bail!("HTTP/2 stream reset: {:?}", reset?),
            frame = body.frame() => frame.transpose()?,
        };
        let Some(frame) = frame else {
            stream.send_data(Bytes::new(), true)?;
            return Ok(());
        };
        let mut data = match frame.into_data() {
            Ok(data) => data,
            Err(frame) => {
                if let Ok(mut fields) = frame.into_trailers() {
                    strip_hop_headers(&mut fields);
                    stream.send_trailers(fields)?;
                    return Ok(());
                }
                continue;
            }
        };
        let end = body.is_end_stream();
        while !data.is_empty() {
            stream.reserve_capacity(data.len());
            if stream.capacity() == 0 {
                poll_fn(|cx| stream.poll_capacity(cx))
                    .await
                    .transpose()?
                    .ok_or_else(|| io::Error::from(io::ErrorKind::BrokenPipe))?;
                continue;
            }
            let chunk = data.split_to(stream.capacity().min(data.len()));
            stream.send_data(chunk, end && data.is_empty())?;
            if end && data.is_empty() {
                return Ok(());
            }
        }
    }
}
