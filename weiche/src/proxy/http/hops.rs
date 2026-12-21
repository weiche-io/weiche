//! record the received protocol and honor diagnostic hop limits (RFC 9110 §7.6).
use super::{Exchange, ProxyError, wire::single};
use http::{HeaderValue, Method, Request, StatusCode, Version, header, request::Parts};

/// inspect the original count before a route can change or remove it.
pub fn max_forwards<B>(request: &Request<B>) -> Result<Option<u64>, ProxyError> {
    if !matches!(*request.method(), Method::OPTIONS | Method::TRACE)
        || !request.headers().contains_key(header::MAX_FORWARDS)
    {
        return Ok(None);
    }
    // a single 1*DIGIT value is required. a sign or a list is not a hop count.
    let value = single(request.headers(), header::MAX_FORWARDS)
        .and_then(|v| v.to_str().ok())
        .filter(|v| !v.is_empty() && v.bytes().all(|b| b.is_ascii_digit()))
        .ok_or(ProxyError::InvalidMaxForwards)?;
    // larger decimal values still exceed the supported outgoing limit after decrement.
    Ok(Some(value.parse().unwrap_or(u64::MAX)))
}

/// finalize this hop once, after filters and before upstream conversion or retries.
pub fn forward(request: &mut Parts, limit: Option<u64>) {
    let headers = &mut request.headers;
    if let Some(limit) = limit {
        let next = (limit - 1).min(u64::from(u32::MAX));
        headers.insert(header::MAX_FORWARDS, next.into());
    } else if matches!(request.method, Method::OPTIONS | Method::TRACE) {
        // a proxy must not originate a missing limit (RFC 9110 §9.3.7).
        headers.remove(header::MAX_FORWARDS);
    }
    // use a pseudonym instead of disclosing an internal hostname.
    let via = match request.version {
        Version::HTTP_10 => "1.0 weiche",
        Version::HTTP_2 => "2.0 weiche",
        Version::HTTP_3 => "3.0 weiche",
        _ => "1.1 weiche",
    };
    headers.append(header::VIA, HeaderValue::from_static(via));
}

/// act as the final recipient when Max-Forwards reaches zero.
pub fn respond<B>(request: &Request<B>) -> Exchange {
    if request.method() == Method::OPTIONS {
        return Exchange::local(StatusCode::NO_CONTENT, "");
    }
    // restrict TRACE to the hop diagnostics. credentials can also occur in
    // query parameters and arbitrary extension fields (RFC 9110 §9.3.8).
    let mut message =
        format!("TRACE {} {:?}\r\n", request.uri().path(), request.version())
            .into_bytes();
    for name in [header::HOST, header::MAX_FORWARDS, header::VIA] {
        for value in request.headers().get_all(&name) {
            message.extend_from_slice(name.as_str().as_bytes());
            message.extend_from_slice(b": ");
            message.extend_from_slice(value.as_bytes());
            message.extend_from_slice(b"\r\n");
        }
    }
    message.extend_from_slice(b"\r\n");
    let mut reply = Exchange::local(StatusCode::OK, message);
    reply
        .response
        .headers_mut()
        .insert(header::CONTENT_TYPE, HeaderValue::from_static("message/http"));
    reply
}
