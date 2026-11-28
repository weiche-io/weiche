//! record one access event for each parsed downstream HTTP request.
use super::super::{
    super::logging::{self, Argument, Timestamp},
    admission::EndpointKey,
};
use http::{Method, Request, StatusCode, Uri, Version};
use insomnilog::{Logger, log_info};
use std::{net::SocketAddr, sync::Arc, time::Instant};

/// fields retained until response selection or cancellation.
pub struct Access {
    /// shared output for this enabled event.
    logger: &'static Logger,
    /// remote endpoint at request arrival.
    peer: SocketAddr,
    /// original downstream method.
    method: Method,
    /// original target, from which only the path is logged.
    uri: Uri,
    /// negotiated downstream protocol.
    version: Version,
    /// monotonic start of request handling.
    start: Instant,
    /// wall-clock start time reported as StartUTC.
    started: Timestamp,
    /// namespace/name of the resolved Service selected for forwarding.
    pub service_name: Option<Arc<str>>,
    /// actual transport scheme and socket supplied to the upstream pool.
    endpoint: Option<(&'static str, SocketAddr)>,
    /// selected status, absent if request handling is cancelled.
    status: Option<StatusCode>,
}

impl Access {
    /// capture the original request before any routing or header normalization.
    pub fn start<B>(peer: SocketAddr, request: &Request<B>) -> Option<Self> {
        let logger = logging::LOGGER.get()?;
        logging::event_enabled!(target: "weiche::access", logging::Level::INFO,
            message, StartUTC, ClientAddr, RequestMethod, RequestPath, RequestProtocol,
            ServiceName, ServiceAddr, ServiceURL, DownstreamStatus, Duration)
        .then(|| Self {
            logger,
            peer,
            method: request.method().clone(),
            uri: request.uri().clone(),
            version: request.version(),
            start: Instant::now(),
            started: Timestamp::now(),
            service_name: None,
            endpoint: None,
            status: None,
        })
    }

    /// retain the attempted endpoint across connection errors and cancellation.
    pub fn forwarding(&mut self, endpoint: &EndpointKey) {
        let scheme = if endpoint.tls.is_some() { "https" } else { "http" };
        self.endpoint = Some((scheme, endpoint.address));
    }

    /// finish the record as soon as the proxy selects its downstream response.
    pub fn responded(mut self, status: StatusCode) {
        self.status = Some(status);
    }
}

impl Drop for Access {
    /// queue one flat JSON object, including when the request future is cancelled.
    fn drop(&mut self) {
        let duration = self.start.elapsed().as_nanos() as u64;
        let client = self.peer.to_string();
        let protocol = format!("{:?}", self.version);
        let (address, url) = self
            .endpoint
            .map(|(scheme, addr)| {
                let address = addr.to_string();
                let url = format!("{scheme}://{address}");
                (address, url)
            })
            .unzip();
        let status = self.status.as_ref().map_or("null", StatusCode::as_str);
        log_info!(
            self.logger,
            concat!(
                r#"{"level":"INFO","target":"weiche::access","message":"http request","#,
                r#""StartUTC":"{}","ClientAddr":"{}","RequestMethod":{},"RequestPath":{},"#,
                r#""RequestProtocol":"{}","ServiceName":{},"ServiceAddr":{},"ServiceURL":{},"#,
                r#""DownstreamStatus":{},"Duration":{}}"#
            ),
            self.started,
            client.as_str(),
            self.method.as_str().argument(),
            self.uri.path().argument(),
            protocol.as_str(),
            self.service_name.as_deref().argument(),
            address.as_deref().argument(),
            url.as_deref().argument(),
            status,
            duration
        );
    }
}
