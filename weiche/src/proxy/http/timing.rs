//! keep the request measurement with the downstream Hyper response encoder.
use super::super::super::metrics::RequestGuard;
use super::ResponseBody;
use bytes::{Buf, Bytes};
use http::{Response, StatusCode, Version};
use hyper::body::{Body, Frame, SizeHint};
use std::{
    cell::Cell,
    io,
    pin::Pin,
    task::{Context, Poll, ready},
};

/// response body whose request guard follows Hyper's terminal frame.
pub struct MeasuredBody {
    /// original body and its upstream lease.
    body: ResponseBody,
    /// pending request unless its guard already moved to the last data frame.
    metric: Option<RequestGuard>,
    /// downstream status reported when framing finishes.
    status: StatusCode,
    /// whether HTTP/1 suppresses the payload while keeping the original size hint.
    headers_only: bool,
    /// whether Hyper observed a terminal signal that carries no data buffer.
    terminal: Cell<bool>,
}

impl MeasuredBody {
    /// attach the measurement without changing Hyper's body hints or framing.
    pub fn wrap(
        response: Response<ResponseBody>,
        metric: RequestGuard,
        version: Version,
        head: bool,
    ) -> Response<Self> {
        let status = response.status();
        let headers_only = version != Version::HTTP_2
            && (head
                || status.is_informational()
                || matches!(status, StatusCode::NO_CONTENT | StatusCode::NOT_MODIFIED));
        response.map(|body| Self {
            body,
            metric: Some(metric),
            status,
            headers_only,
            terminal: Cell::new(false),
        })
    }
}

impl Body for MeasuredBody {
    type Data = MeasuredData;
    type Error = io::Error;

    /// keep the guard in the final payload while flow control can stall its encoding.
    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        let frame = match ready!(Pin::new(&mut self.body).poll_frame(cx)) {
            Some(Ok(frame)) => frame,
            Some(Err(error)) => {
                self.metric.take();
                return Poll::Ready(Some(Err(error)));
            }
            None => {
                self.terminal.set(true);
                return Poll::Ready(None);
            }
        };
        if frame.is_trailers() {
            self.terminal.set(true);
        }
        let frame = frame.map_data(|bytes| {
            let final_payload = !bytes.is_empty() && self.body.is_end_stream();
            let metric = if final_payload {
                self.metric.take().map(|metric| (metric, self.status))
            } else {
                None
            };
            MeasuredData { bytes, metric }
        });
        Poll::Ready(Some(Ok(frame)))
    }

    /// observe header-only responses and empty final frames when Hyper encodes them.
    fn is_end_stream(&self) -> bool {
        let end = self.body.is_end_stream();
        if end || self.headers_only {
            self.terminal.set(true);
        }
        end
    }

    /// preserve content lengths, including representation lengths on HEAD.
    fn size_hint(&self) -> SizeHint {
        self.body.size_hint()
    }
}

impl Drop for MeasuredBody {
    fn drop(&mut self) {
        if self.terminal.get()
            && let Some(metric) = self.metric.take()
        {
            metric.finish(self.status);
        }
    }
}

/// zero-copy data that can carry a request through buffering in Hyper's encoder.
pub struct MeasuredData {
    /// remaining payload bytes.
    bytes: Bytes,
    /// request guard and status attached only to the last nonempty data frame.
    metric: Option<(RequestGuard, StatusCode)>,
}

impl MeasuredData {
    /// finish after the codec consumes the payload; dropping it first cancels the sample.
    fn finish_if_consumed(&mut self) {
        if self.bytes.is_empty()
            && let Some((metric, status)) = self.metric.take()
        {
            metric.finish(status);
        }
    }
}

impl Buf for MeasuredData {
    fn remaining(&self) -> usize {
        self.bytes.remaining()
    }

    fn chunk(&self) -> &[u8] {
        self.bytes.chunk()
    }

    fn advance(&mut self, count: usize) {
        self.bytes.advance(count);
        self.finish_if_consumed();
    }

    fn copy_to_bytes(&mut self, count: usize) -> Bytes {
        let bytes = self.bytes.copy_to_bytes(count);
        self.finish_if_consumed();
        bytes
    }
}
