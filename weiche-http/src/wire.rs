//! common HTTP field rules.
use super::{
    RequestBody, ResponseBody,
    body::{RequestKind, ResponseKind},
};
use http::{
    HeaderMap, HeaderName, HeaderValue, Method, Request, Response, StatusCode, Version,
    header,
};
use http_body::Body;
use std::{io, time::SystemTime};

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

/// choose framing for a new upload or a completed replay.
pub(crate) fn prepare_upload(
    request: Request<RequestBody>,
) -> io::Result<Request<RequestBody>> {
    let (mut head, mut body) = request.into_parts();
    let http1 = head.version == Version::HTTP_11;
    let headers = &mut head.headers;
    let trailers = headers.contains_key(header::TRAILER);
    if let RequestKind::Stream(upload) = &mut body.source {
        upload.start(http1 && !trailers)?;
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
pub(crate) fn prepare_response(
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
            && let ResponseKind::Full(body) = &response.body().0
            && let Some(len @ 1..) = body.size_hint().exact()
        {
            response.headers_mut().insert(header::CONTENT_LENGTH, len.into());
        }
        // end the stream at the headers even when the codec has no request method.
        response.body_mut().0 = ResponseKind::Full(Default::default());
    } else if version == Version::HTTP_11
        && response.headers().contains_key(header::TRAILER)
        && !response.body().is_end_stream()
    {
        // HTTP/1.1 needs chunked encoding to carry the trailing section.
        set_chunked(response.headers_mut());
    }
}

/// multiplexed clients can wait for permission before sending DATA. HTTP/1
/// handles the expectation when parsing the head (RFC 9110 §10.1.1).
pub(crate) fn continue_response(request: &Request<RequestBody>) -> Option<Response<()>> {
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

/// only a downstream body decoder wraps a parse error in an I/O error.
pub fn upload_status(error: &anyhow::Error) -> Option<StatusCode> {
    error
        .downcast_ref::<io::Error>()?
        .get_ref()?
        .downcast_ref::<http_kit_h1::ParseError>()
        .map(|parse| parse.status().unwrap_or(StatusCode::BAD_REQUEST))
}
