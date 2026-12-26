//! record one access event for each parsed downstream HTTP request.
mod json;
pub use json::Clock;

use super::super::{
    super::{logging, metrics::WorkerMetrics},
    admission::EndpointKey,
};
use super::{ProxyService, router::Route, server::Binding, wire::ProxyError};
use chrono::{DateTime, Utc};
use http::{Method, Request, StatusCode, Uri, Version};
use std::{net::SocketAddr, sync::Arc, time::Instant};

/// one lifetime for the in-flight gauge, request counters and optional access log.
/// dropping the routing future or delivery callback records a cancellation.
pub struct RequestGuard {
    /// current worker shard, retained until delivery even after a reload.
    pub metrics: Option<Arc<WorkerMetrics>>,
    version: Version,
    start: Instant,
    status: Option<StatusCode>,
    /// backend identity can change on each attempt.
    pub access: Option<Access>,
}

impl RequestGuard {
    /// start before the handler's first poll so an immediate reset is counted.
    pub fn new<B>(
        service: &ProxyService,
        listener: &Binding,
        peer: SocketAddr,
        request: &Request<B>,
    ) -> Self {
        let start = Instant::now();
        if let Some(metrics) = &service.metrics {
            metrics.start_request();
        }
        Self {
            metrics: service.metrics.clone(),
            version: request.version(),
            start,
            status: None,
            access: Access::start(service.worker, listener, peer, request),
        }
    }

    /// retain local failures even when gRPC maps them to HTTP 200.
    pub fn error(
        &mut self,
        error: ProxyError,
        grpc: bool,
    ) -> std::io::Result<weiche_http::Exchange> {
        if let Some(access) = &mut self.access {
            access.outcome = error.reason();
        }
        error.response(grpc)
    }

    /// the downstream codec accepted the final frame. a tunnel or a remaining
    /// upload may continue independently after this callback.
    pub fn finish(mut self, status: StatusCode) {
        self.status = Some(status);
    }
}

impl Drop for RequestGuard {
    fn drop(&mut self) {
        let elapsed = self.start.elapsed().as_nanos().min(u64::MAX as u128) as u64;
        if let Some(metrics) = &self.metrics {
            metrics.finish_request(self.version, self.status, elapsed);
        }
        if let Some(access) = self.access.take() {
            logging::access(
                access.worker,
                Event {
                    access,
                    version: self.version,
                    status: self.status,
                    duration_ns: elapsed,
                },
            );
        }
    }
}

/// fields retained only when access logging is enabled.
pub struct Access {
    /// producer queue receiving the completed event.
    worker: usize,
    /// remote endpoint at request arrival.
    peer: SocketAddr,
    /// original downstream method.
    method: Method,
    /// original target, from which only the path is logged.
    uri: Uri,
    /// wall-clock request start time.
    started: DateTime<Utc>,
    /// original Gateway and selected listener section.
    gateway_namespace: Arc<str>,
    gateway: Arc<str>,
    pub listener: Option<Arc<str>>,
    /// selected resource, independent of the optional metrics exporter.
    pub route: Option<Arc<Route>>,
    /// zero-based position in the original resource.
    pub rule_index: Option<usize>,
    /// routing decision or final upstream response.
    pub outcome: &'static str,
    /// additional attempts that reached dispatch.
    pub retries: u64,
    /// namespace/name of the selected Service reference.
    pub service_name: Option<Arc<str>>,
    /// actual transport scheme and socket supplied to the upstream pool.
    endpoint: Option<(SocketAddr, bool)>,
}

impl Access {
    /// capture the original request before any routing or header normalization.
    fn start<B>(
        worker: usize,
        listener: &Binding,
        peer: SocketAddr,
        request: &Request<B>,
    ) -> Option<Self> {
        tracing::event_enabled!(target: "weiche::access", tracing::Level::INFO,
            message, timestamp, gateway_namespace, gateway, listener, route_kind,
            route_namespace, route, rule_index, backend_namespace, backend,
            backend_addr, backend_tls, client_addr, method, path, protocol,
            status, outcome, retries, duration_ns)
        .then(|| Self {
            worker,
            peer,
            method: request.method().clone(),
            uri: request.uri().clone(),
            started: Utc::now(),
            gateway_namespace: listener.gateway_namespace.clone(),
            gateway: listener.gateway.clone(),
            listener: None,
            route: None,
            rule_index: None,
            outcome: "local",
            retries: 0,
            service_name: None,
            endpoint: None,
        })
    }

    /// retain the attempted endpoint across connection errors and cancellation.
    pub fn forwarding(&mut self, endpoint: &EndpointKey) {
        self.endpoint = Some((endpoint.address, endpoint.tls.is_some()));
    }
}

/// all data needed to serialize an access event after request delivery.
pub struct Event {
    access: Access,
    version: Version,
    status: Option<StatusCode>,
    duration_ns: u64,
}
