//! absolute deadlines shared by admission, dispatch and body streaming.
use http_body::{Body, Frame, SizeHint};
use serde::{Deserialize, Serialize};
use std::{
    io,
    pin::{Pin, pin},
    task::{Context, Poll},
    time::{Duration, Instant},
};
use stellio as runtime;

/// independent request and per-attempt budgets, with zero disabling a budget.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Timeouts {
    /// maximum time across all attempts and body frames.
    pub request: Option<Duration>,
    /// maximum time for a single backend exchange.
    pub backend_request: Option<Duration>,
}

/// the request deadline survives retries while each attempt gets a fresh backend budget.
#[derive(Clone, Copy)]
pub struct Deadlines {
    /// absolute deadline for the whole exchange.
    request: Option<Instant>,
    /// duration measured from the beginning of each attempt.
    backend: Option<Duration>,
    /// legacy header-only deadline for routes without configured timeouts.
    headers: Option<Instant>,
}

impl Deadlines {
    /// preserve the original header-only default on unconfigured routes.
    pub fn new(start: Instant, timeouts: Timeouts) -> Self {
        Self {
            request: timeouts.request.filter(|d| !d.is_zero()).map(|d| start + d),
            backend: timeouts.backend_request.filter(|d| !d.is_zero()),
            headers: (timeouts == Timeouts::default())
                .then(|| start + Duration::from_secs(10)),
        }
    }

    /// limit a single attempt by the time remaining in the request.
    pub(super) fn attempt(self) -> Option<Instant> {
        self.request
            .into_iter()
            .chain(self.backend.map(|d| Instant::now() + d))
            .min()
    }

    /// charge the backoff to the overall request or default header deadline.
    pub async fn backoff(self, delay: Duration) -> anyhow::Result<()> {
        self.dispatch(self.request, async {
            runtime::time::sleep(delay).await;
            Ok(())
        })
        .await
    }

    /// wait for response headers, giving an expired deadline precedence over a body error.
    pub(super) async fn dispatch<T>(
        self,
        attempt: Option<Instant>,
        send: impl Future<Output = anyhow::Result<T>>,
    ) -> anyhow::Result<T> {
        let Some(end) = attempt.or(self.headers) else { return send.await };
        let expired = || anyhow::Error::from(io::Error::from(io::ErrorKind::TimedOut));
        if Instant::now() >= end {
            return Err(expired());
        }
        match runtime::time::timeout_at(end, pin!(send)).await {
            Ok(result) if Instant::now() < end => result,
            _ => Err(expired()),
        }
    }
}

/// only a successful message boundary permits HTTP/1 connection reuse.
/// failures and cancellation simply drop the lease.
pub trait ResponseLease {
    fn complete(self);
}

/// HTTP/2 already owns its reservation inside the stream.
impl ResponseLease for () {
    fn complete(self) {}
}

/// the exchange timer covers the entire downstream write, including periods
/// when flow control prevents polling the body. check the same deadline here
/// before yielding a frame because timeout_at polls the write first.
pub struct TimedBody<B, G> {
    /// release both the reader and its lease on completion or cancellation.
    active: Option<(B, G)>,
    /// absolute request or backend deadline, if configured.
    end: Option<Instant>,
}

impl<B: Body, G: ResponseLease> TimedBody<B, G> {
    /// an empty body may never be polled by the downstream codec.
    pub fn new(body: B, lease: G, end: Option<Instant>) -> Self {
        let active = if body.is_end_stream() {
            lease.complete();
            None
        } else {
            Some((body, lease))
        };
        Self { active, end }
    }
}

impl<B, G> Body for TimedBody<B, G>
where
    B: Body + Unpin,
    G: ResponseLease + Unpin,
    B::Error: Into<Box<dyn std::error::Error + Send + Sync>>,
{
    type Data = B::Data;
    type Error = io::Error;

    /// a late frame must not win a tie with the deadline.
    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<B::Data>, io::Error>>> {
        let this = self.get_mut();
        let Some((body, _)) = &mut this.active else { return Poll::Ready(None) };
        if this.end.is_some_and(|end| Instant::now() >= end) {
            this.active = None;
            return Poll::Ready(Some(Err(io::ErrorKind::TimedOut.into())));
        }
        let frame = std::task::ready!(Pin::new(&mut *body).poll_frame(cx));
        // the final data frame or trailers can be the last poll of this body.
        match &frame {
            Some(Err(_)) => this.active = None,
            Some(Ok(f)) if !f.is_trailers() && !body.is_end_stream() => {}
            _ => {
                let (_, lease) = this.active.take().expect("active response");
                lease.complete();
            }
        }
        Poll::Ready(frame.map(|r| r.map_err(io::Error::other)))
    }

    /// report completion from the current storage state.
    fn is_end_stream(&self) -> bool {
        self.active.as_ref().is_none_or(|(body, _)| body.is_end_stream())
    }

    /// forward the available body's size estimate.
    fn size_hint(&self) -> SizeHint {
        self.active
            .as_ref()
            .map_or_else(|| SizeHint::with_exact(0), |(body, _)| body.size_hint())
    }
}
