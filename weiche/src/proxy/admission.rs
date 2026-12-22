//! select worker-local endpoints and bound downstream connection admission.
use super::tls::BackendTls;
use serde::{Deserialize, Serialize};
use std::{
    cell::Cell,
    net::SocketAddr,
    sync::{
        Arc,
        atomic::{AtomicU64, AtomicUsize, Ordering},
    },
};

/// membership and wire protocol shared by rules targeting the same upstream.
#[derive(Clone, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct ClusterSpec {
    /// ready backend endpoint addresses.
    pub endpoints: Vec<SocketAddr>,
    /// upstream HTTP wire protocol spoken by the backend.
    pub protocol: Protocol,
    /// optional authentication settings for upstream TLS.
    pub tls: Option<Arc<BackendTls>>,
}

/// supported upstream HTTP wire protocols.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum Protocol {
    /// use HTTP/1.1 for upstream requests.
    #[default]
    Http1,
    /// use HTTP/2 for upstream requests.
    Http2,
}

/// identity of a pooled upstream transport.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct EndpointKey {
    /// backend socket address.
    pub address: SocketAddr,
    /// application protocol expected by the backend.
    pub protocol: Protocol,
    /// optional server identity and trust configuration.
    pub tls: Option<Arc<BackendTls>>,
}

/// worker-local round-robin state shared by routes with the same membership and protocol.
pub struct Cluster {
    /// resolved endpoints and transport policy.
    pub spec: Arc<ClusterSpec>,
    /// next position in the round-robin rotation.
    cursor: Cell<usize>,
}

impl Cluster {
    /// start endpoint selection at the first member.
    pub fn new(spec: Arc<ClusterSpec>) -> Self {
        Self { spec, cursor: Cell::new(0) }
    }

    /// advance the rotation and select a member when available.
    pub fn select(&self) -> Option<EndpointKey> {
        let endpoints = &self.spec.endpoints;
        if endpoints.is_empty() {
            return None;
        }
        let index = self.cursor.get();
        self.cursor.set(index.wrapping_add(1));
        Some(self.endpoint(endpoints[index % endpoints.len()]))
    }

    /// identify a member with the protocol and TLS settings used to pool its connections.
    pub fn endpoint(&self, address: SocketAddr) -> EndpointKey {
        EndpointKey {
            address,
            protocol: self.spec.protocol,
            tls: self.spec.tls.clone(),
        }
    }
}

/// global cap shared by the TCP listeners of all workers.
pub struct Admission {
    /// number of outstanding connection permits.
    live: AtomicUsize,
    /// maximum number of concurrent permits.
    limit: usize,
    /// total connections rejected because the limit was reached.
    rejected: AtomicU64,
}

impl Admission {
    /// start a shared admission budget with no outstanding permits.
    pub fn new(limit: usize) -> Self {
        Self {
            live: AtomicUsize::new(0),
            limit,
            rejected: AtomicU64::new(0),
        }
    }
    /// admit a connection for the lifetime of its permit.
    pub fn acquire(self: &Arc<Self>) -> Option<Permit> {
        match self.live.try_update(Ordering::Relaxed, Ordering::Relaxed, |n| {
            (n < self.limit).then_some(n + 1)
        }) {
            Ok(_) => Some(Permit(self.clone())),
            Err(_) => {
                self.rejected.fetch_add(1, Ordering::Relaxed);
                None
            }
        }
    }

    /// current number of active downstream connection permits.
    pub fn live(&self) -> usize {
        self.live.load(Ordering::Relaxed)
    }

    /// maximum configured downstream connection permits.
    pub fn limit(&self) -> usize {
        self.limit
    }

    /// total downstream connections rejected at admission.
    pub fn rejected(&self) -> u64 {
        self.rejected.load(Ordering::Relaxed)
    }
}

/// returns the connection slot when dropped, including on cancellation.
pub struct Permit(
    /// shared budget credited when this permit drops.
    Arc<Admission>,
);
impl Drop for Permit {
    /// return the connection or flow reservation to the global budget.
    fn drop(&mut self) {
        self.0.live.fetch_sub(1, Ordering::Relaxed);
    }
}
