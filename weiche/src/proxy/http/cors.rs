//! evaluate cross-origin requests against the selected rule or backend policy.
use super::super::hostname_matches;
use http::uri::Authority;
use serde::{Deserialize, Serialize};
use std::net::Ipv6Addr;

use super::wire::{header_tokens, single};
use http::{HeaderMap, HeaderName, HeaderValue, Method, header::*};

/// allowed origin or origin pattern, with a normalized host and effective port.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Origin {
    /// any serialized origin, including the opaque origin.
    Any,
    /// exact or wildcard host restricted to a scheme and port.
    Host {
        /// whether the scheme is HTTPS.
        https: bool,
        /// lowercase DNS pattern, IPv4 address, or canonical IPv6 literal.
        host: String,
        /// explicit or scheme-default port.
        port: u16,
    },
}

impl Origin {
    /// parse a serialized HTTP origin or a Gateway API wildcard pattern.
    pub fn parse(value: &str) -> Option<Self> {
        if value == "*" {
            return Some(Self::Any);
        }
        let (scheme, authority) = value.split_once("://")?;
        let https = match scheme {
            "http" => false,
            "https" => true,
            _ => return None,
        };
        let authority: Authority = authority.parse().ok()?;
        let host = authority.host();
        let port = match authority.as_str().strip_prefix(host)? {
            "" if https => 443,
            "" => 80,
            tail => {
                let digits = tail.strip_prefix(':')?;
                if digits.len() > 5 || !digits.bytes().all(|b| b.is_ascii_digit()) {
                    return None;
                }
                digits.parse::<u16>().ok().filter(|p| *p > 0)?
            }
        };
        let host = if let Some(ip) =
            host.strip_prefix('[').and_then(|ip| ip.strip_suffix(']'))
        {
            format!("[{}]", ip.parse::<Ipv6Addr>().ok()?)
        } else {
            let name = host.strip_prefix("*.").unwrap_or(host);
            if host != "*"
                && !name.split('.').all(|label| {
                    !label.is_empty()
                        && label.len() <= 63
                        && !label.starts_with('-')
                        && !label.ends_with('-')
                        && label.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-')
                })
            {
                return None;
            }
            host.to_ascii_lowercase()
        };
        Some(Self::Host { https, host, port })
    }

    /// compare parsed origins, including greedy label wildcards with an exact port.
    pub fn matches(&self, origin: &Self) -> bool {
        match (self, origin) {
            (Self::Any, _) => true,
            (
                Self::Host { https, host, port },
                Self::Host { https: scheme, host: name, port: number },
            ) => {
                https == scheme
                    && port == number
                    && (host == "*" || hostname_matches(host, name))
            }
            _ => false,
        }
    }
}

/// resolved fields of a rule or backend reference CORS filter.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Cors {
    /// accepted origins with effective ports.
    pub origins: Vec<Origin>,
    /// case-sensitive methods or a single wildcard.
    pub methods: Vec<String>,
    /// allowed request header names or a single wildcard.
    pub headers: Vec<String>,
    /// response headers exposed to browser scripts.
    pub expose: Vec<String>,
    /// allow the browser to send credentials.
    pub credentials: bool,
    /// preflight cache lifetime in seconds.
    pub max_age: u32,
}

/// identify a preflight by the presence of both Fetch request fields.
fn preflight(method: &Method, headers: &HeaderMap) -> bool {
    method == Method::OPTIONS
        && headers.contains_key(ORIGIN)
        && headers.contains_key(ACCESS_CONTROL_REQUEST_METHOD)
}

/// supply the intended method when evaluating a method-specific CORS route.
pub fn requested_method<'a>(method: &Method, headers: &'a HeaderMap) -> Option<&'a str> {
    if !preflight(method, headers) {
        return None;
    }
    single(headers, ACCESS_CONTROL_REQUEST_METHOD)?.to_str().ok()
}

/// check the origin before reflecting the original spelling to the client.
fn allowed_origin<'a>(policy: &Cors, headers: &'a HeaderMap) -> Option<&'a HeaderValue> {
    let origin = single(headers, ORIGIN)?;
    let value = origin.to_str().ok()?;
    let allowed = if value == "null" {
        policy.origins.contains(&Origin::Any)
    } else {
        if value.contains('*') {
            return None;
        }
        let actual = Origin::parse(value)?;
        policy.origins.iter().any(|pattern| pattern.matches(&actual))
    };
    allowed.then_some(origin)
}

/// write a nonempty list of validated response header tokens.
fn list(headers: &mut HeaderMap, name: HeaderName, values: &[impl AsRef<str>]) {
    if !values.is_empty() {
        let value = values.iter().map(AsRef::as_ref).collect::<Vec<_>>().join(", ");
        if let Ok(value) = HeaderValue::from_str(&value) {
            headers.insert(name, value);
        }
    }
}

/// authorize every requested header and the proposed method before granting a preflight.
fn allow_preflight(
    policy: &Cors,
    request: &HeaderMap,
    response: &mut HeaderMap,
) -> Option<()> {
    let method = single(request, ACCESS_CONTROL_REQUEST_METHOD)?;
    Method::from_bytes(method.as_bytes()).ok()?;
    let method_name = method.to_str().ok()?;
    let any_method = policy.methods.iter().any(|m| m == "*");
    if method_name == "*" {
        return None;
    }
    if !matches!(method_name, "GET" | "HEAD" | "POST")
        && !any_method
        && !policy.methods.iter().any(|m| m == method_name)
    {
        return None;
    }
    let any_header = policy.headers.iter().any(|h| h == "*");
    let mut names = Vec::new();
    for field in request.get_all(ACCESS_CONTROL_REQUEST_HEADERS) {
        for name in field.to_str().ok()?.split(',').map(str::trim) {
            let name = name.parse::<HeaderName>().ok()?;
            if name == "*" {
                return None;
            }
            if !any_header
                && !policy.headers.iter().any(|h| h.eq_ignore_ascii_case(name.as_str()))
            {
                return None;
            }
            names.push(name);
        }
    }
    if any_method {
        response.insert(ACCESS_CONTROL_ALLOW_METHODS, method.clone());
    } else {
        list(response, ACCESS_CONTROL_ALLOW_METHODS, &policy.methods);
    }
    if !names.is_empty() {
        if any_header {
            list(response, ACCESS_CONTROL_ALLOW_HEADERS, &names);
        } else {
            list(response, ACCESS_CONTROL_ALLOW_HEADERS, &policy.headers);
        }
    }
    response.insert(ACCESS_CONTROL_MAX_AGE, policy.max_age.into());
    Some(())
}

/// policy decisions retained while the request is forwarded or redirected.
pub struct Decision {
    /// send an empty local response instead of contacting the backend.
    pub preflight: bool,
    /// authoritative CORS fields derived from the original request.
    headers: HeaderMap,
    /// expand a credentialed expose wildcard against the final response headers.
    expose_all: bool,
}

impl Decision {
    /// evaluate the original headers before request modifiers run.
    pub fn new(policy: &Cors, method: &Method, request: &HeaderMap) -> Self {
        let mut result = Self {
            preflight: preflight(method, request),
            headers: HeaderMap::new(),
            expose_all: false,
        };
        let Some(origin) = allowed_origin(policy, request) else { return result };
        if result.preflight
            && allow_preflight(policy, request, &mut result.headers).is_none()
        {
            return result;
        }
        result.headers.insert(ACCESS_CONTROL_ALLOW_ORIGIN, origin.clone());
        if policy.credentials {
            result.headers.insert(
                ACCESS_CONTROL_ALLOW_CREDENTIALS,
                HeaderValue::from_static("true"),
            );
        }
        result.expose_all = policy.credentials && policy.expose.iter().any(|h| h == "*");
        if !result.expose_all {
            list(&mut result.headers, ACCESS_CONTROL_EXPOSE_HEADERS, &policy.expose);
        }
        result
    }

    /// merge cache keys and replace upstream CORS fields after response modifiers.
    pub fn apply(self, response: &mut HeaderMap) {
        for name in [
            ACCESS_CONTROL_ALLOW_ORIGIN,
            ACCESS_CONTROL_ALLOW_CREDENTIALS,
            ACCESS_CONTROL_ALLOW_METHODS,
            ACCESS_CONTROL_ALLOW_HEADERS,
            ACCESS_CONTROL_EXPOSE_HEADERS,
            ACCESS_CONTROL_MAX_AGE,
        ] {
            response.remove(name);
        }
        vary(response, "Origin");
        if self.preflight {
            vary(response, "Access-Control-Request-Method");
            vary(response, "Access-Control-Request-Headers");
        }
        response.extend(self.headers);
        if self.expose_all {
            let names: Vec<_> = response
                .keys()
                .filter(|k| !matches!(k.as_str(), "set-cookie" | "set-cookie2" | "*"))
                .cloned()
                .collect();
            list(response, ACCESS_CONTROL_EXPOSE_HEADERS, &names);
        }
    }
}

/// append a missing cache key, preserving existing lines, token casing and Vary: *.
fn vary(headers: &mut HeaderMap, key: &'static str) {
    let present =
        header_tokens(headers, VARY).any(|v| v == "*" || v.eq_ignore_ascii_case(key));
    if !present {
        headers.append(VARY, HeaderValue::from_static(key));
    }
}
