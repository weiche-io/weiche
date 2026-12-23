//! apply the selected rule's retry policy to transport outcomes.
use super::{
    Access, Cluster, Exchange, ProxyError, ProxyService, RequestBody, Selection, Upgrade,
    wire::timed_out,
};
use http::Request;
use weiche_http::Failure;

impl ProxyService {
    /// select a fresh endpoint of the same weighted Service for each route attempt.
    pub async fn dispatch(
        &self,
        cluster: &Cluster,
        request: Request<RequestBody>,
        upgrade: Option<Upgrade>,
        selection: &Selection,
        mut access: Option<&mut Access>,
    ) -> Result<Exchange, ProxyError> {
        let policy = selection.retry.as_deref();
        let mut remaining = policy.map_or(0, |p| p.attempts);
        let idempotent = request.method().is_idempotent();
        let budget = selection.budget;
        let mut next = self.pool.dispatch(request, upgrade, remaining > 0);
        loop {
            let key = cluster.select().ok_or(ProxyError::NoEndpoints)?;
            if let Some(access) = access.as_deref_mut() {
                access.forwarding(&key);
            }
            let (result, retry_body) =
                self.pool.send(&key, next, budget, policy.is_none()).await;
            let retry = policy.filter(|p| {
                remaining > 0
                    && match &result {
                        // a listed status is an explicit rejection under the selected rule.
                        Ok(exchange) => {
                            p.codes.contains(&exchange.response.status().as_u16())
                        }
                        // an untouched request is safe for any method. after dispatch a
                        // timeout is ambiguous, so only idempotent requests may be repeated.
                        Err(Failure::Unsent(_) | Failure::Rejected(_)) => true,
                        Err(Failure::Dispatched(error)) => idempotent && timed_out(error),
                        Err(Failure::Upload(_) | Failure::Unavailable) => false,
                    }
            });
            if let Some(retry) = retry
                && let Some(request) = retry_body.request()
            {
                // release this response stream and its pool capacity before sleeping.
                drop(result);
                next = request;
                self.metrics.retry();
                remaining -= 1;
                budget.backoff(retry.backoff).await.map_err(|_| ProxyError::Timeout)?;
                continue;
            }
            return result.map_err(|error| match error {
                Failure::Unavailable => ProxyError::NoEndpoints,
                Failure::Upload(error) => ProxyError::Upload(error),
                Failure::Unsent(error)
                | Failure::Rejected(error)
                | Failure::Dispatched(error) => ProxyError::backend(key.address, error),
            });
        }
    }
}
