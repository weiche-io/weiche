//! serialize a borrowed view of the request on the log writer thread.
use super::{DateTime, Event, Utc, Version};
use chrono::SecondsFormat;
use serde::Serialize;
use std::{fmt::Write as _, net::SocketAddr};

/// cache calendar conversion across records without rounding the arrival time.
#[derive(Default)]
pub struct Clock {
    second: Option<i64>,
    timestamp: String,
}

impl Clock {
    /// update the fractional part even when workers finish out of order.
    fn format(&mut self, start: DateTime<Utc>) -> &str {
        let second = start.timestamp();
        if self.second != Some(second) {
            self.second = Some(second);
            self.timestamp = start.to_rfc3339_opts(SecondsFormat::Secs, true);
            self.timestamp.pop();
            self.timestamp.push('.');
        } else {
            // replace the previous six decimal places and UTC marker.
            self.timestamp.truncate(self.timestamp.len() - 7);
        }
        let _ = write!(self.timestamp, "{:06}Z", start.timestamp_subsec_micros());
        &self.timestamp
    }
}

/// keep the wire schema separate from the owned event and omit query strings.
#[derive(Serialize)]
struct Record<'a> {
    timestamp: &'a str,
    level: &'static str,
    target: &'static str,
    message: &'static str,
    gateway_namespace: &'a str,
    gateway: &'a str,
    listener: Option<&'a str>,
    route_kind: Option<&'a str>,
    route_namespace: Option<&'a str>,
    route: Option<&'a str>,
    rule_index: Option<usize>,
    backend_namespace: Option<&'a str>,
    backend: Option<&'a str>,
    backend_addr: Option<SocketAddr>,
    backend_tls: Option<bool>,
    client_addr: SocketAddr,
    method: &'a str,
    path: &'a str,
    protocol: &'static str,
    status: Option<u16>,
    outcome: &'static str,
    retries: u64,
    duration_ns: u64,
}

impl Event {
    /// encode directly into the batch without allocating a JSON object or line.
    pub fn write(&self, clock: &mut Clock, out: &mut Vec<u8>) {
        let a = &self.access;
        let route = a.route.as_deref();
        let backend = a.service_name.as_deref().and_then(|s| s.split_once('/'));
        let protocol = match self.version {
            Version::HTTP_09 => "HTTP/0.9",
            Version::HTTP_10 => "HTTP/1.0",
            Version::HTTP_11 => "HTTP/1.1",
            Version::HTTP_2 => "HTTP/2.0",
            Version::HTTP_3 => "HTTP/3.0",
            _ => "HTTP/?",
        };
        let record = Record {
            timestamp: clock.format(a.started),
            level: "INFO",
            target: "weiche::access",
            message: "http request",
            gateway_namespace: &a.gateway_namespace,
            gateway: &a.gateway,
            listener: a.listener.as_deref(),
            route_kind: route.map(|r| r.kind.as_str()),
            route_namespace: route.map(|r| r.namespace.as_str()),
            route: route.map(|r| r.name.as_str()),
            rule_index: a.rule_index,
            backend_namespace: backend.map(|b| b.0),
            backend: backend.map(|b| b.1),
            backend_addr: a.endpoint.map(|e| e.0),
            backend_tls: a.endpoint.map(|e| e.1),
            client_addr: a.peer,
            method: a.method.as_str(),
            path: a.uri.path(),
            protocol,
            status: self.status.map(|s| s.as_u16()),
            outcome: if self.status.is_some() { a.outcome } else { "cancelled" },
            retries: a.retries,
            duration_ns: self.duration_ns,
        };
        // the schema contains only JSON scalars and Vec writes are infallible.
        serde_json::to_writer(&mut *out, &record).expect("serialize access log scalars");
        out.push(b'\n');
    }
}
