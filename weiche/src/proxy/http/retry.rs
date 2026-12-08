//! retry a selected HTTP rule within its request deadline and additional attempt budget.
use super::{
    Access, Cluster, Exchange, ProxyError, ProxyService, RequestBody, Selection, Upgrade,
    replay::Replay, wire::timed_out,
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
        // an upgrade owns a single downstream connection. only retry it before dispatch.
        let (request, replay) = if remaining > 0 && upgrade.is_none() {
            Replay::track(request, self.pool.max_buffer)
        } else {
            (request, None)
        };
        let mut pending = Some(request);
        loop {
            let key = cluster.select().ok_or(ProxyError::NoEndpoints)?;
            let endpoint = self.pool.endpoint(key).ok_or(ProxyError::NoEndpoints)?;
            let address = endpoint.key.address;
            if let Some(access) = access.as_deref_mut() {
                access.forwarding(&endpoint.key);
            }
            let result = self
                .pool
                .send(
                    endpoint,
                    &mut pending,
                    &mut upgrade,
                    selection.budget,
                    policy.is_none(),
                )
                .await;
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
                            pending.is_some()
                                || refused_stream(error)
                                || (idempotent && timed_out(error))
                        }
                    }
            });
            if let Some(retry) = retry
                && let Some(next) = pending.take().or_else(|| replay.as_ref()?.request())
            {
                // release this response stream and its pool capacity before sleeping.
                drop(result);
                self.metrics.retry();
                pending = Some(next);
                remaining -= 1;
                selection
                    .budget
                    .backoff(retry.backoff)
                    .await
                    .map_err(|_| ProxyError::Timeout)?;
                continue;
            }
            return result.map_err(|error| ProxyError::backend(address, error));
        }
    }
}
