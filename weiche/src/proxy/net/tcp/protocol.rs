//! consume a required PROXY protocol header without reading application bytes.
use compio::{
    BufResult,
    buf::{IntoInner, IoBufExt},
    io::AsyncReadExt,
    net::TcpStream,
};
use std::{
    io,
    net::{IpAddr, Ipv6Addr, SocketAddr},
};

/// maximum v1 line length including its CRLF.
const V1_MAX: usize = 107;
/// bytes after the first CR in the v2 signature.
const V2_SIGNATURE_TAIL: [u8; 11] = *b"\n\r\n\0\r\nQUIT\n";

/// report a malformed PROXY header.
fn invalid() -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, "invalid PROXY protocol header")
}

/// read either supported version, using the socket peer for addressless headers.
pub async fn read(stream: &mut TcpStream, peer: SocketAddr) -> io::Result<SocketAddr> {
    let BufResult(result, [first]) = stream.read_exact([0; 1]).await;
    result?;
    // only the two protocol signatures can start a connection on this listener.
    match first {
        b'P' => read_v1(stream, peer).await,
        b'\r' => read_v2(stream, peer).await,
        _ => Err(invalid()),
    }
}

/// peek for CRLF so bytes following a v1 header remain on the socket.
async fn read_v1(stream: &mut TcpStream, peer: SocketAddr) -> io::Result<SocketAddr> {
    let mut line = [0; V1_MAX];
    line[0] = b'P';
    let mut used = 1;
    // a header without CRLF within the protocol's length limit is malformed.
    while used < line.len() {
        let BufResult(result, peeked) = stream.peek(line.slice(used..)).await;
        line = peeked.into_inner();
        let count = result?;
        // an EOF before the line terminator would leave the header incomplete.
        if count == 0 {
            return Err(io::ErrorKind::UnexpectedEof.into());
        }
        let available = used + count;
        let newline = line[used..available].iter().position(|&byte| byte == b'\n');
        let end = newline.map_or(available, |offset| used + offset + 1);
        let BufResult(result, consumed) = stream.read_exact(line.slice(used..end)).await;
        result?;
        line = consumed.into_inner();
        if newline.is_some() {
            return parse_v1(&line[..end], peer).ok_or_else(invalid);
        }
        used = end;
    }
    Err(invalid())
}

/// decode the v1 signature, addresses and ports using the declared family.
fn parse_v1(line: &[u8], peer: SocketAddr) -> Option<SocketAddr> {
    // the wire format requires this signature and a complete CRLF terminator.
    let line = line.strip_prefix(b"PROXY ")?.strip_suffix(b"\r\n")?;
    let mut fields = line.split(|&byte| byte == b' ');
    let family = fields.next()?;
    // v1 defines any bytes after UNKNOWN as opaque connection information.
    if family == b"UNKNOWN" {
        return Some(peer);
    }
    let source = std::str::from_utf8(fields.next()?).ok()?.parse::<IpAddr>().ok()?;
    let target = std::str::from_utf8(fields.next()?).ok()?.parse::<IpAddr>().ok()?;
    let port = parse_port(fields.next()?)?;
    parse_port(fields.next()?)?;
    // the TCP4 and TCP6 forms carry exactly four fields with matching address families.
    match (family, source, target, fields.next()) {
        (b"TCP4", IpAddr::V4(_), IpAddr::V4(_), None)
        | (b"TCP6", IpAddr::V6(_), IpAddr::V6(_), None) => {
            Some(SocketAddr::new(source, port))
        }
        _ => None,
    }
}

/// parse the v1 decimal port grammar and enforce its unsigned 16-bit range.
fn parse_port(raw: &[u8]) -> Option<u16> {
    // the protocol allows decimal digits only, with no redundant leading zero.
    if !raw.iter().all(u8::is_ascii_digit) || (raw.len() > 1 && raw[0] == b'0') {
        return None;
    }
    std::str::from_utf8(raw).ok()?.parse().ok()
}

/// read the v2 address block and discard any remaining header bytes.
async fn read_v2(stream: &mut TcpStream, peer: SocketAddr) -> io::Result<SocketAddr> {
    let BufResult(result, [signature @ .., command, family, high, low]) =
        stream.read_exact([0; 15]).await;
    result?;
    // the fixed header must match the binary v2 signature before using its length.
    if signature != V2_SIGNATURE_TAIL {
        return Err(invalid());
    }
    // the LOCAL command and recognized non-TCP families use the socket peer.
    let address_size = match (command, family) {
        (0x20, _) | (0x21, 0x00) => 0,
        (0x21, 0x11 | 0x12) => 12,
        (0x21, 0x21 | 0x22) => 36,
        (0x21, 0x31 | 0x32) => 216,
        _ => return Err(invalid()), // v2 reserves all other commands and combinations.
    };
    let length = usize::from(u16::from_be_bytes([high, low]));
    // the advertised block must contain all fields for its address family.
    if length < address_size {
        return Err(invalid());
    }
    let (source, consumed) = match (command, family) {
        (0x21, 0x11) => {
            let BufResult(result, [ip @ .., _, _, _, _, high, low, _, _]) =
                stream.read_exact([0; 12]).await;
            result?;
            (SocketAddr::from((ip, u16::from_be_bytes([high, low]))), 12)
        }
        (0x21, 0x21) => {
            let BufResult(result, address) = stream.read_exact([0; 36]).await;
            result?;
            let ip = Ipv6Addr::from(std::array::from_fn(|index| address[index]));
            let port = u16::from_be_bytes([address[32], address[33]]);
            (SocketAddr::from((ip, port)), 36)
        }
        _ => (peer, 0),
    };
    let mut remaining = length - consumed;
    // v2 permits skipping TLVs, and a fixed buffer bounds memory for large headers.
    let mut scratch = [0; 1024];
    while remaining != 0 {
        let count = remaining.min(scratch.len());
        let BufResult(result, discarded) =
            stream.read_exact(scratch.slice(..count)).await;
        result?;
        scratch = discarded.into_inner();
        remaining -= count;
    }
    Ok(source)
}
