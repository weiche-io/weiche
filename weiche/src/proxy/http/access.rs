//! record one access event for each parsed downstream HTTP request.
mod address;

use super::super::{
    super::{
        logging::{self, Argument, Timestamp},
        metrics::WorkerMetrics,
    },
    admission::EndpointKey,
};
use address::Address;
use http::{Method, Request, StatusCode, Uri, Version};
use insomnilog::{Logger, log_info};
use std::{net::SocketAddr, sync::Arc, time::Instant};

/// one lifetime for the in-flight gauge, request counters and optional access log.
/// dropping the routing future or delivery callback records a cancellation.
pub struct RequestGuard {
    /// current worker shard, retained until delivery even after a reload.
    pub metrics: Arc<WorkerMetrics>,
    version: Version,
    start: Instant,
    status: Option<StatusCode>,
    /// backend identity can change on each attempt.
    pub access: Option<Access>,
}

impl RequestGuard {
    /// start before the handler's first poll so an immediate reset is counted.
    pub fn new<B>(
        metrics: &Arc<WorkerMetrics>,
        peer: SocketAddr,
        request: &Request<B>,
    ) -> Self {
        let start = Instant::now();
        metrics.start_request();
        Self {
            metrics: metrics.clone(),
            version: request.version(),
            start,
            status: None,
            access: Access::start(peer, request),
        }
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
        self.metrics.finish_request(self.version, self.status, elapsed);
        if let Some(access) = &self.access {
            access.write(self.version, self.status, elapsed);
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
    /// wall-clock start time reported as StartUTC.
    started: Timestamp,
    /// namespace/name of the resolved Service selected for forwarding.
    pub service_name: Option<Arc<str>>,
    /// actual transport scheme and socket supplied to the upstream pool.
    endpoint: Option<(SocketAddr, bool)>,
}

impl Access {
    /// capture the original request before any routing or header normalization.
    fn start<B>(peer: SocketAddr, request: &Request<B>) -> Option<Self> {
        let logger = logging::LOGGER.get()?;
        logging::event_enabled!(target: "weiche::access", logging::Level::INFO,
            message, StartUTC, ClientAddr, RequestMethod, RequestPath, RequestProtocol,
            ServiceName, ServiceAddr, ServiceURL, DownstreamStatus, Duration)
        .then(|| Self {
            logger,
            peer,
            method: request.method().clone(),
            uri: request.uri().clone(),
            started: Timestamp::now(),
            service_name: None,
            endpoint: None,
        })
    }

    /// retain the attempted endpoint across connection errors and cancellation.
    pub fn forwarding(&mut self, endpoint: &EndpointKey) {
        self.endpoint = Some((endpoint.address, endpoint.tls.is_some()));
    }

    /// a partial downstream response has no completed status, even after headers.
    fn write(&self, version: Version, status: Option<StatusCode>, duration: u64) {
        let protocol = match version {
            Version::HTTP_09 => "HTTP/0.9",
            Version::HTTP_10 => "HTTP/1.0",
            Version::HTTP_11 => "HTTP/1.1",
            Version::HTTP_2 => "HTTP/2.0",
            Version::HTTP_3 => "HTTP/3.0",
            _ => "HTTP/?",
        };
        let status = status.as_ref().map_or("null", StatusCode::as_str);
        log_info!(
            self.logger,
            concat!(
                r#"{"level":"INFO","target":"weiche::access","message":"http request","#,
                r#""StartUTC":"{}","ClientAddr":{},"RequestMethod":{},"RequestPath":{},"#,
                r#""RequestProtocol":"{}","ServiceName":{},"ServiceAddr":{},"#,
                r#""DownstreamStatus":{},"Duration":{}}"#
            ),
            self.started,
            Address::Client(self.peer),
            self.method.as_str().argument(),
            self.uri.path().argument(),
            protocol,
            self.service_name.as_deref().argument(),
            Address::Service(self.endpoint),
            status,
            duration
        );
    }
}
