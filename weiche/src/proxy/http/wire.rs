//! translate HTTP wire formats and produce local HTTP and gRPC responses.
use super::super::super::log;
use super::super::{
    super::ir::{ClusterSpec, Protocol},
    up::Exchange,
};
use super::{RequestBody, ResponseBody};
use http::{
    HeaderMap, HeaderName, HeaderValue, Method, Request, Response, StatusCode, Uri,
    Version, header,
    request::Parts,
    uri::{Authority, PathAndQuery, Scheme},
};
use http_body::Body;
use std::{io, net::SocketAddr, time::SystemTime};

/// routing, upload and forwarding errors for a single request.
pub enum ProxyError {
    /// the downstream codec could not read the upload before dispatch.
    Upload(io::Error),
    /// the client sent malformed framing while the backend was reading the upload.
    InvalidBody(StatusCode),
    /// the HTTP/1 decoder removed chunking but cannot remove other codings.
    UnsupportedCoding,
    /// request URI cannot be represented for the selected hop.
    InvalidTarget,
    /// unsupported tunnel method or handshake.
    UnsupportedUpgrade,
    /// missing, ambiguous or malformed request authority.
    InvalidHost,
    /// the diagnostic hop count was ambiguous or not a decimal integer.
    InvalidMaxForwards,
    /// no HTTPS listener on this binding matches the request authority.
    NoHttpsListener,
    /// the authority selects a different listener from the TLS handshake.
    Misdirected,
    /// no attached route matches the request.
    NoRoute,
    /// selected reference has no valid backend.
    InvalidBackend,
    /// backend has no available addresses.
    NoEndpoints,
    /// backend connection or request failed.
    Upstream,
    /// the request or backend attempt expired before headers.
    Timeout,
}

/// recognize native gRPC media types with an optional codec suffix and parameters.
pub fn is_grpc<B>(request: &Request<B>) -> bool {
    matches!(request.version(), Version::HTTP_2 | Version::HTTP_3)
        && request.method() == http::Method::POST
        && request
            .headers()
            .get(header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .is_some_and(|v| {
                let media = v.split(';').next().unwrap_or("").trim();
                let base = media.split_once('+').map_or(media, |(base, _)| base);
                base.eq_ignore_ascii_case("application/grpc")
            })
}

/// identify the deadline error shared by upstream dispatch and backoff.
pub fn timed_out(error: &anyhow::Error) -> bool {
    error
        .downcast_ref::<io::Error>()
        .is_some_and(|e| e.kind() == io::ErrorKind::TimedOut)
}

impl ProxyError {
    /// distinguish an expired dispatch from a failed backend transport.
    pub fn backend(address: SocketAddr, error: anyhow::Error) -> Self {
        // HTTP/1 upload errors travel through the body as I/O errors. a malformed
        // upstream head comes directly from the client codec and remains a 502.
        if let Some(parse) = error
            .downcast_ref::<io::Error>()
            .and_then(io::Error::get_ref)
            .and_then(|cause| cause.downcast_ref::<http_kit_h1::ParseError>())
        {
            Self::InvalidBody(parse.status().unwrap_or(StatusCode::BAD_REQUEST))
        } else if timed_out(&error) {
            Self::Timeout
        } else {
            log!(
                warn,
                "http backend request failed",
                address = address.to_string(),
                error = error.to_string()
            );
            Self::Upstream
        }
    }

    /// leave stream errors to the downstream codec and translate HTTP or gRPC errors.
    pub fn response(self, grpc: bool) -> io::Result<Exchange> {
        use StatusCode as S;
        let (status, text, grpc_code) = match self {
            Self::Upload(error) => return Err(error),
            Self::InvalidBody(status) => (status, "invalid request body\n", None),
            Self::UnsupportedCoding => {
                (S::NOT_IMPLEMENTED, "unsupported transfer coding\n", None)
            }
            Self::InvalidTarget => (S::BAD_REQUEST, "invalid request target\n", None),
            Self::UnsupportedUpgrade => {
                (S::NOT_IMPLEMENTED, "unsupported upgrade or CONNECT request\n", None)
            }
            Self::InvalidHost => (
                S::BAD_REQUEST,
                "a valid, consistent Host or :authority is required\n",
                None,
            ),
            Self::InvalidMaxForwards => (S::BAD_REQUEST, "invalid Max-Forwards\n", None),
            Self::NoHttpsListener => (S::NOT_FOUND, "no matching HTTPS listener\n", None),
            Self::Misdirected => (S::MISDIRECTED_REQUEST, "misdirected request\n", None),
            Self::NoRoute => (S::NOT_FOUND, "no matching HTTPRoute\n", Some("12")),
            Self::InvalidBackend => (
                S::INTERNAL_SERVER_ERROR,
                "HTTPRoute has an invalid backend reference\n",
                Some("14"),
            ),
            Self::NoEndpoints => {
                (S::SERVICE_UNAVAILABLE, "Service has no ready endpoints\n", Some("14"))
            }
            Self::Upstream => (S::BAD_GATEWAY, "backend request failed\n", Some("14")),
            Self::Timeout => (S::GATEWAY_TIMEOUT, "request timed out\n", Some("4")),
        };
        if grpc && let Some(code) = grpc_code {
            let mut exchange = Exchange::local(S::OK, "");
            *exchange.response.version_mut() = Version::HTTP_2;
            let headers = exchange.response.headers_mut();
            headers.insert(
                header::CONTENT_TYPE,
                HeaderValue::from_static("application/grpc"),
            );
            headers.insert("grpc-status", HeaderValue::from_static(code));
            return Ok(exchange);
        }
        let mut exchange = Exchange::local(status, text);
        exchange.response.headers_mut().insert(
            header::CONTENT_TYPE,
            HeaderValue::from_static("text/plain; charset=utf-8"),
        );
        Ok(exchange)
    }
}

/// retrieve an unambiguous singleton field.
pub fn single(headers: &HeaderMap, name: HeaderName) -> Option<&HeaderValue> {
    let mut values = headers.get_all(name).iter();
    let value = values.next()?;
    values.next().is_none().then_some(value)
}

/// the codec removes one chunked coding. stripping any other coding would
/// silently change the payload delivered to the next hop (RFC 9112 §6.1).
pub fn decoded(headers: &HeaderMap) -> bool {
    !headers.contains_key(header::TRANSFER_ENCODING)
        || single(headers, header::TRANSFER_ENCODING)
            .is_some_and(|v| v.as_bytes().trim_ascii().eq_ignore_ascii_case(b"chunked"))
}

/// translate HTTP/1 response framing before filters or connection reuse.
pub fn decode_response(headers: &mut HeaderMap) -> anyhow::Result<()> {
    anyhow::ensure!(decoded(headers), "unsupported backend transfer coding");
    // transfer coding overrides a conflicting length (RFC 9112 §6.3).
    if headers.contains_key(header::TRANSFER_ENCODING) {
        headers.remove(header::CONTENT_LENGTH);
        return Ok(());
    }
    // identical decimal lengths may be combined into one field. a list
    // cannot be forwarded as a decimal length, even on HEAD and 304.
    let mut length = None;
    let mut repeated = false;
    for field in headers.get_all(header::CONTENT_LENGTH) {
        for token in field.to_str()?.split(',') {
            let token = token.trim_matches([' ', '\t']);
            anyhow::ensure!(
                token.bytes().all(|b| b.is_ascii_digit()),
                "invalid backend length"
            );
            let value = token.parse::<u64>()?;
            if let Some(previous) = length.replace(value) {
                anyhow::ensure!(previous == value, "conflicting backend lengths");
                repeated = true;
            }
        }
    }
    if repeated && let Some(length) = length {
        headers.insert(header::CONTENT_LENGTH, length.into());
    }
    Ok(())
}

/// multiplexed clients can wait for permission before sending DATA. HTTP/1
/// handles the expectation when parsing the head (RFC 9110 §10.1.1).
pub fn continue_response(request: &Request<RequestBody>) -> Option<Response<()>> {
    if request.body().is_end_stream()
        || !header_tokens(request.headers(), header::EXPECT)
            .any(|expect| expect.eq_ignore_ascii_case("100-continue"))
    {
        return None;
    }
    let mut response = Response::new(());
    *response.status_mut() = StatusCode::CONTINUE;
    *response.version_mut() = request.version();
    Some(response)
}

/// undo cookie splitting before routing or forwarding (RFC 9113 §8.2.3, RFC 9114 §4.2.1).
pub fn join_cookies(headers: &mut HeaderMap) {
    let cookies = headers.get_all(header::COOKIE);
    let mut fields = cookies.iter();
    // only split fields need a new value. preserve their order and raw bytes.
    let (Some(first), Some(second)) = (fields.next(), fields.next()) else {
        return;
    };
    // count one separator between fields, with none after the last.
    let len = cookies.iter().map(|field| field.len() + 2).sum::<usize>() - 2;
    let mut joined = Vec::with_capacity(len);
    joined.extend_from_slice(first.as_bytes());
    for field in std::iter::once(second).chain(fields) {
        joined.extend_from_slice(b"; ");
        joined.extend_from_slice(field.as_bytes());
    }
    let mut cookie =
        HeaderValue::try_from(joined).expect("valid cookie fields and delimiter");
    cookie.set_sensitive(true);
    headers.insert(header::COOKIE, cookie);
}

/// parse the single Host field used by HTTP/1 or supplied by a route filter.
pub fn host_authority(headers: &HeaderMap) -> Result<Authority, ProxyError> {
    let value = single(headers, header::HOST).ok_or(ProxyError::InvalidHost)?;
    let authority =
        Authority::try_from(value.as_bytes()).map_err(|_| ProxyError::InvalidHost)?;
    let host = authority.host();
    let port = authority.as_str().strip_prefix(host).ok_or(ProxyError::InvalidHost)?;
    if host.is_empty()
        || authority.as_str().contains(['@', ','])
        || (!port.is_empty() && (!port.starts_with(':') || authority.port().is_none()))
    {
        return Err(ProxyError::InvalidHost);
    }
    Ok(authority)
}

/// restore the original authority when hop-by-hop fields or filters removed Host.
pub fn supply_host(
    headers: &mut HeaderMap,
    authority: &Authority,
) -> Result<(), ProxyError> {
    if let http::header::Entry::Vacant(host) = headers.entry(header::HOST) {
        host.insert(
            HeaderValue::from_str(authority.as_str())
                .map_err(|_| ProxyError::InvalidHost)?,
        );
    }
    Ok(())
}

/// expose :authority to header matches and reject conflicting downstream identities.
pub fn normalize_authority<B>(request: &mut Request<B>) -> Result<Authority, ProxyError> {
    if !request.headers().contains_key(header::HOST)
        && let Some(authority) = request.uri().authority()
    {
        let value = HeaderValue::from_str(authority.as_str())
            .map_err(|_| ProxyError::InvalidHost)?;
        request.headers_mut().insert(header::HOST, value);
    }
    let host = host_authority(request.headers())?;
    if request.uri().authority().is_some_and(|authority| authority != &host) {
        return Err(ProxyError::InvalidHost);
    }
    Ok(host)
}

/// encode the filtered target and headers without reading the upload.
pub fn prepare_request(
    request: &mut Parts,
    authority: Authority,
    backend: &ClusterSpec,
    downstream_tls: bool,
    grpc: bool,
    trailers: bool,
    path: Option<PathAndQuery>,
) -> Result<(), ProxyError> {
    let headers = &mut request.headers;
    if trailers || grpc {
        headers.insert(header::TE, HeaderValue::from_static("trailers"));
    }
    let mut uri = std::mem::take(&mut request.uri).into_parts();
    uri.path_and_query = path.or(uri.path_and_query);
    uri.path_and_query
        .get_or_insert_with(|| PathAndQuery::from_static("/"));
    match backend.protocol {
        Protocol::Http1 => {
            request.version = Version::HTTP_11;
            supply_host(headers, &authority)?;
            uri.scheme = None;
            uri.authority = None;
            if trailers {
                headers.insert(header::CONNECTION, HeaderValue::from_static("TE"));
            }
        }
        Protocol::Http2 => {
            request.version = Version::HTTP_2;
            // encode authority once; some HTTP/2 servers reject a duplicate Host field.
            headers.remove(header::HOST);
            if grpc || uri.scheme.is_none() {
                let tls = if grpc { backend.tls.is_some() } else { downstream_tls };
                uri.scheme = Some(if tls { Scheme::HTTPS } else { Scheme::HTTP });
            }
            uri.authority = Some(authority);
        }
    }
    request.uri = Uri::from_parts(uri).map_err(|_| ProxyError::InvalidTarget)?;
    Ok(())
}

/// choose framing for a new upload or a completed replay.
pub fn prepare_upload(
    request: Request<RequestBody>,
) -> Result<Request<RequestBody>, ProxyError> {
    let (mut head, mut body) = request.into_parts();
    let http1 = head.version == Version::HTTP_11;
    let headers = &mut head.headers;
    let trailers = headers.contains_key(header::TRAILER);
    if let RequestBody::Stream(upload) = &mut body {
        upload.start(http1 && !trailers).map_err(ProxyError::Upload)?;
    }
    if !http1 {
        return Ok(Request::from_parts(head, body));
    }

    if body.is_end_stream() {
        // FIN rules out any announced trailers (RFC 9110 §6.6.2). a replay
        // can also be known empty after the first attempt streamed chunked.
        headers.remove(header::TRAILER);
        headers.remove(header::TRANSFER_ENCODING);
        // preserve explicit lengths and frame empty submissions (RFC 9110 §8.6).
        if headers.contains_key(header::CONTENT_LENGTH)
            || matches!(head.method, Method::POST | Method::PUT | Method::PATCH)
        {
            headers.insert(header::CONTENT_LENGTH, HeaderValue::from_static("0"));
        }
    } else if !trailers && let Some(length @ 1..) = body.size_hint().exact() {
        // prefer the known body length even if a filter removed the field (RFC 9112 §6.3).
        headers.remove(header::TRANSFER_ENCODING);
        headers.insert(header::CONTENT_LENGTH, length.into());
    } else {
        // even an unsized GET or HEAD can carry DATA or trailing fields.
        set_chunked(headers);
    }
    Ok(Request::from_parts(head, body))
}

/// transfer coding and content length are mutually exclusive (RFC 9112 §6.2).
fn set_chunked(headers: &mut HeaderMap) {
    headers.remove(header::CONTENT_LENGTH);
    headers.insert(header::TRANSFER_ENCODING, HeaderValue::from_static("chunked"));
}

/// choose downstream framing after all response filters, including for local errors.
pub fn prepare_response(
    response: &mut Response<ResponseBody>,
    version: Version,
    head: bool,
) {
    *response.version_mut() = version;
    // a recipient with a clock supplies a missing Date before forwarding
    // (RFC 9110 §6.6.1). local responses take the same path.
    response.headers_mut().entry(header::DATE).or_insert_with(|| {
        httpdate::fmt_http_date(SystemTime::now()).parse().expect("HTTP date")
    });
    let status = response.status();
    let no_length = status.is_informational() || status == StatusCode::NO_CONTENT;
    if no_length || head || status == StatusCode::NOT_MODIFIED {
        // HEAD and 304 can describe the representation length (RFC 9110 §8.6).
        if no_length {
            response.headers_mut().remove(header::CONTENT_LENGTH);
        } else if head
            && let ResponseBody::Full(body) = response.body()
            && let Some(len @ 1..) = body.size_hint().exact()
        {
            response.headers_mut().insert(header::CONTENT_LENGTH, len.into());
        }
        // end the stream at the headers even when the codec has no request method.
        *response.body_mut() = ResponseBody::Full(Default::default());
    } else if version == Version::HTTP_11
        && response.headers().contains_key(header::TRAILER)
        && !response.body().is_end_stream()
    {
        // HTTP/1.1 needs chunked encoding to carry the trailing section.
        set_chunked(response.headers_mut());
    }
}

/// visit comma-separated header tokens in wire order, skipping non-text field lines.
pub fn header_tokens(
    headers: &HeaderMap,
    name: HeaderName,
) -> impl Iterator<Item = &str> {
    headers
        .get_all(name)
        .iter()
        .filter_map(|v| v.to_str().ok())
        .flat_map(|v| v.split(','))
        .map(str::trim)
}

/// remove connection-specific fields and fields nominated by this hop.
pub fn strip_hop_headers(headers: &mut HeaderMap) {
    let nominated: Vec<_> = header_tokens(headers, header::CONNECTION)
        .filter_map(|name| name.parse::<HeaderName>().ok())
        .collect();
    for name in nominated {
        headers.remove(name);
    }
    for name in [
        "connection",
        "keep-alive",
        "proxy-authenticate",
        "proxy-authorization",
        "proxy-connection",
        "te",
        "transfer-encoding",
        "upgrade",
    ] {
        headers.remove(name);
    }
}
