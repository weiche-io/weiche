//! retry a selected HTTP rule within its request deadline and additional attempt budget.
use super::{
    super::up::Outcome,
    Access, Cluster, Exchange, ProxyError, ProxyService, RequestBody, Selection, Upgrade,
    replay::Replay,
    wire::{prepare_upload, timed_out},
};
use http::Request;

/// a peer's REFUSED_STREAM guarantees that it did not process this HTTP/2 request.
fn refused_stream(error: &anyhow::Error) -> bool {
    // a downstream upload failure can also contain an h2 reset. only a transport
    // error from the upstream sender establishes that replay is safe.
    error.downcast_ref::<hyper::Error>().is_some_and(|e| !e.is_user())
        && error
            .chain()
            .filter_map(|cause| cause.downcast_ref::<h2::Error>())
            .any(|e| {
                e.is_remote()
                    && e.is_reset()
                    && e.reason() == Some(h2::Reason::REFUSED_STREAM)
            })
}

/// an upload the route still owns, before handing it to a sender.
enum Next {
    /// start the original stream or frame a complete replay.
    New(Request<RequestBody>, Option<usize>),
    /// hyper returned the framed request with its recorder intact.
    Returned(Request<RequestBody>),
}

impl Next {
    /// only the original stream carries a capture budget.
    fn prepare(
        self,
        replay: &mut Option<Replay>,
    ) -> Result<Request<RequestBody>, ProxyError> {
        match self {
            Self::Returned(request) => Ok(request),
            Self::New(request, limit) => {
                let request = prepare_upload(request)?;
                let Some(limit) = limit else { return Ok(request) };
                let (request, recording) = Replay::track(request, limit);
                *replay = recording;
                Ok(request)
            }
        }
    }
}

impl ProxyService {
    /// select a fresh endpoint of the same weighted Service for each route attempt.
    pub async fn dispatch(
        &self,
        cluster: &Cluster,
        request: Request<RequestBody>,
        mut upgrade: Option<Upgrade>,
        selection: &Selection,
        mut access: Option<&mut Access>,
    ) -> Result<Exchange, ProxyError> {
        let policy = selection.retry.as_deref();
        let mut remaining = policy.map_or(0, |p| p.attempts);
        let idempotent = request.method().is_idempotent();
        let budget = selection.budget;
        // upgrades own a single transport and can only retry before dispatch.
        let capture =
            (remaining > 0 && upgrade.is_none()).then_some(self.pool.max_buffer);
        let mut next = Next::New(request, capture);
        let mut replay = None;
        loop {
            let key = cluster.select().ok_or(ProxyError::NoEndpoints)?;
            let endpoint = self.pool.endpoint(key).ok_or(ProxyError::NoEndpoints)?;
            let address = endpoint.key.address;
            if let Some(access) = access.as_deref_mut() {
                access.forwarding(&endpoint.key);
            }
            // connection setup and response headers share one absolute deadline.
            let end = budget.attempt();
            let admission = self.pool.admit(&endpoint, upgrade.is_none());
            let (result, unsent) = match budget.dispatch(end, admission).await {
                Err(error) => (Err(error), Some(next)),
                Ok(sender) => {
                    let request = next.prepare(&mut replay)?;
                    let send = sender.send(request, &mut upgrade, end, policy.is_none());
                    match budget.dispatch(end, send).await {
                        Ok(Outcome::Response(exchange)) => (Ok(exchange), None),
                        Ok(Outcome::Unsent(request, error)) => {
                            (Err(error.into()), Some(Next::Returned(request)))
                        }
                        Err(error) => (Err(error), None),
                    }
                }
            };
            let retry = policy.filter(|p| {
                remaining > 0
                    && match &result {
                        // a listed status is an explicit rejection under the selected rule.
                        Ok(exchange) => {
                            p.codes.contains(&exchange.response.status().as_u16())
                        }
                        // an untouched request is safe for any method. after dispatch a
                        // timeout is ambiguous, so only idempotent requests may be repeated.
                        Err(error) => {
                            unsent.is_some()
                                || refused_stream(error)
                                || (idempotent && timed_out(error))
                        }
                    }
            });
            if let Some(retry) = retry
                && let Some(request) = unsent
                    .or_else(|| replay.as_ref()?.request().map(|r| Next::New(r, None)))
            {
                // release this response stream and its pool capacity before sleeping.
                drop(result);
                next = request;
                self.metrics.retry();
                remaining -= 1;
                budget.backoff(retry.backoff).await.map_err(|_| ProxyError::Timeout)?;
                continue;
            }
            return result.map_err(|error| ProxyError::backend(address, error));
        }
    }
}
