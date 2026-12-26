//! record one access event for each parsed downstream HTTP request.
mod address;

use super::super::{
    super::{
        logging::{self, Argument, Timestamp},
        metrics::WorkerMetrics,
    },
    admission::EndpointKey,
};
use super::{router::Route, server::Binding, wire::ProxyError};
use address::Address;
use http::{Method, Request, StatusCode, Uri, Version};
use insomnilog::{Logger, log_info};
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
        metrics: Option<&Arc<WorkerMetrics>>,
        listener: &Binding,
        peer: SocketAddr,
        request: &Request<B>,
    ) -> Self {
        let start = Instant::now();
        if let Some(metrics) = metrics {
            metrics.start_request();
        }
        Self {
            metrics: metrics.cloned(),
            version: request.version(),
            start,
            status: None,
            access: Access::start(listener, peer, request),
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
        if let Some(access) = &self.access {
            access.write(self, elapsed);
        }
    }
}

/// fields retained only when access logging is enabled.
pub struct Access {
    /// shared output for this enabled event.
    logger: &'static Logger,
    /// remote endpoint at request arrival.
    peer: SocketAddr,
    /// original downstream method.
    method: Method,
    /// original target, from which only the path is logged.
    uri: Uri,
    /// wall-clock request start time.
    started: Timestamp,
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
        listener: &Binding,
        peer: SocketAddr,
        request: &Request<B>,
    ) -> Option<Self> {
        let logger = logging::LOGGER.get()?;
        logging::event_enabled!(target: "weiche::access", logging::Level::INFO,
            message, timestamp, gateway_namespace, gateway, listener, route_kind,
            route_namespace, route, rule_index, backend_namespace, backend,
            backend_addr, backend_tls, client_addr, method, path, protocol,
            status, outcome, retries, duration_ns)
        .then(|| Self {
            logger,
            peer,
            method: request.method().clone(),
            uri: request.uri().clone(),
            started: Timestamp::now(),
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

    /// a partial downstream response has no completed status, even after headers.
    fn write(&self, guard: &RequestGuard, duration: u64) {
        let protocol = match guard.version {
            Version::HTTP_09 => "HTTP/0.9",
            Version::HTTP_10 => "HTTP/1.0",
            Version::HTTP_11 => "HTTP/1.1",
            Version::HTTP_2 => "HTTP/2.0",
            Version::HTTP_3 => "HTTP/3.0",
            _ => "HTTP/?",
        };
        let route = self.route.as_deref();
        let mut index = itoa::Buffer::new();
        let rule = self.rule_index.map_or("null", |i| index.format(i));
        let backend = self.service_name.as_deref().and_then(|s| s.split_once('/'));
        let tls = self
            .endpoint
            .map_or("null", |(_, tls)| if tls { "true" } else { "false" });
        let status = guard.status.as_ref().map_or("null", StatusCode::as_str);
        let outcome = if guard.status.is_none() { "cancelled" } else { self.outcome };
        log_info!(
            self.logger,
            concat!(
                r#"{"timestamp":"{}","level":"INFO","target":"weiche::access","message":"http request","#,
                r#""gateway_namespace":{},"gateway":{},"listener":{},"#,
                r#""route_kind":{},"route_namespace":{},"route":{},"rule_index":{},"#,
                r#""backend_namespace":{},"backend":{},"backend_addr":{},"backend_tls":{},"#,
                r#""client_addr":{},"method":{},"path":{},"protocol":"{}","#,
                r#""status":{},"outcome":"{}","retries":{},"duration_ns":{}}"#
            ),
            self.started,
            self.gateway_namespace.argument(),
            self.gateway.argument(),
            self.listener.as_deref().argument(),
            route.map(|r| r.kind.as_str()).argument(),
            route.map(|r| r.namespace.as_str()).argument(),
            route.map(|r| r.name.as_str()).argument(),
            rule,
            backend.map(|b| b.0).argument(),
            backend.map(|b| b.1).argument(),
            Address(self.endpoint.map(|e| e.0)),
            tls,
            Address(Some(self.peer)),
            self.method.as_str().argument(),
            self.uri.path().argument(),
            protocol,
            status,
            outcome,
            self.retries,
            duration
        );
    }
}
