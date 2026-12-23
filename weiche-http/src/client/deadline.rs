//! absolute deadlines shared by admission, dispatch and body streaming.
use serde::{Deserialize, Serialize};
use std::{
    io,
    pin::pin,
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
