//! own the HTTP/2 connection driver until its final lease is released.
use super::{
    super::h2,
    pool::{ConnectionPool, Endpoint},
};
use futures::TryFutureExt;
use std::rc::Rc;
use stellio as runtime;

/// request sender paired with its worker-local connection driver.
pub struct Connected {
    /// client handle for dispatching requests.
    pub sender: h2::Client,
    /// cancelling a lease also cancels its driver on the owning runtime.
    _driver: runtime::Task<()>,
}

impl ConnectionPool {
    /// keep the first request out of the codec until the peer advertises capacity.
    pub async fn connect_http2(
        &self,
        endpoint: &Rc<Endpoint>,
    ) -> anyhow::Result<Connected> {
        let io = (endpoint.origin.open)().await?;
        let owner = Rc::downgrade(endpoint);
        let address = endpoint.origin.address;
        let (sender, driver) = h2::connect(io, self.max_buffer, move || {
            if let Some(endpoint) = owner.upgrade() {
                endpoint.http2.borrow_mut().retain(|c| !c.closed());
                endpoint.refresh();
                endpoint.changed.notify_waiters();
            }
        })
        .await?;
        let driver = driver.unwrap_or_else(move |error| {
            tracing::debug!(%address, %error, "upstream HTTP/2 connection ended");
        });
        Ok(Connected { sender, _driver: runtime::spawn(driver) })
    }
}
