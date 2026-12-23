//! common HTTP field rules.
use http::{HeaderMap, HeaderName, HeaderValue, header};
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
