//! detect and consume an optional PROXY header without reading application bytes.
use super::PROXY_HEADER_TIMEOUT;
use std::{
    io,
    mem::DropGuard,
    net::{IpAddr, Ipv6Addr, SocketAddr},
    os::fd::AsRawFd,
    time::{Duration, Instant},
};
use stellio::{net::TcpStream, time::timeout_at};

/// identifying bytes before the v1 address family.
const V1_SIGNATURE: &[u8] = b"PROXY ";
/// maximum v1 line length including its CRLF.
const V1_MAX: usize = 107;
/// the complete v2 signature.
const V2_SIGNATURE: &[u8] = b"\r\n\r\n\0\r\nQUIT\n";

/// report a malformed PROXY header.
fn invalid() -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, "invalid PROXY protocol header")
}

/// keep the socket peer when no complete PROXY signature is found.
pub async fn read(
    stream: &TcpStream,
    peer: SocketAddr,
    first_byte_timeout: Duration,
) -> io::Result<SocketAddr> {
    let deadline = Instant::now() + PROXY_HEADER_TIMEOUT;
    let probe = Instant::now() + first_byte_timeout;
    let mut bytes = [0; V2_SIGNATURE.len()];
    let Ok(result) = timeout_at(probe, stream.peek(&mut bytes)).await else {
        return Ok(peer);
    };
    let used = result?;
    let signature = match bytes[..used].first() {
        Some(b'P') => V1_SIGNATURE,
        Some(b'\r') => V2_SIGNATURE,
        _ => return Ok(peer),
    };

    if !timeout_at(deadline, matches(stream, signature, &mut bytes, used))
        .await
        .unwrap_or(Ok(false))?
    {
        return Ok(peer);
    }
    // a recognized signature commits the connection to parsing its header.
    match signature {
        V1_SIGNATURE => timeout_at(deadline, read_v1(stream, peer)).await,
        _ => timeout_at(deadline, read_v2(stream, peer)).await,
    }?
}

/// detect the cleartext HTTP/2 preface without consuming bytes from either codec.
pub async fn http2(stream: &TcpStream) -> io::Result<bool> {
    const PREFACE: &[u8] = b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n";
    let mut bytes = [0; PREFACE.len()];
    let used = stream.peek(&mut bytes).await?;
    matches(stream, PREFACE, &mut bytes, used).await
}

/// a partial prefix can span TCP segments, even on a loopback connection.
async fn matches(
    stream: &TcpStream,
    signature: &[u8],
    bytes: &mut [u8],
    mut used: usize,
) -> io::Result<bool> {
    while used < signature.len() && signature.starts_with(&bytes[..used]) {
        // peek leaves the old bytes readable. wait for one more byte or EOF.
        // restore the watermark before the application reads from the socket.
        set_low_water(stream, used as libc::c_int + 1)?;
        let _restore = DropGuard::new(stream, |stream| {
            let _ = set_low_water(stream, 1);
        });
        stream.readable().await?;
        let count = stream.peek(bytes).await?;
        // a readable socket without additional bytes has reached EOF.
        if count <= used {
            return Ok(false);
        }
        used = count;
    }
    Ok(bytes[..used].starts_with(signature))
}

/// set the Linux TCP receive watermark used by readiness polling.
fn set_low_water(stream: &impl AsRawFd, size: libc::c_int) -> io::Result<()> {
    // safety: stream owns the live fd and the argument is a full socket option int.
    let result = unsafe {
        libc::setsockopt(
            stream.as_raw_fd(),
            libc::SOL_SOCKET,
            libc::SO_RCVLOWAT,
            (&raw const size).cast(),
            size_of_val(&size) as libc::socklen_t,
        )
    };
    if result == 0 { Ok(()) } else { Err(io::Error::last_os_error()) }
}

/// peek for CRLF so bytes following a v1 header remain on the socket.
async fn read_v1(stream: &TcpStream, peer: SocketAddr) -> io::Result<SocketAddr> {
    let mut line = [0; V1_MAX];
    let mut used = 0;
    // a header without CRLF within the protocol's length limit is malformed.
    while used < line.len() {
        let count = stream.peek(&mut line[used..]).await?;
        // an EOF before the line terminator would leave the header incomplete.
        if count == 0 {
            return Err(io::ErrorKind::UnexpectedEof.into());
        }
        let available = used + count;
        let newline = line[used..available].iter().position(|&byte| byte == b'\n');
        let end = newline.map_or(available, |offset| used + offset + 1);
        stream.read_exact(&mut line[used..end]).await?;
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
    let line = line.strip_prefix(V1_SIGNATURE)?.strip_suffix(b"\r\n")?;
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
async fn read_v2(stream: &TcpStream, peer: SocketAddr) -> io::Result<SocketAddr> {
    let mut header = [0; 16];
    stream.read_exact(&mut header).await?;
    let [.., command, family, high, low] = header;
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
            let mut address = [0; 12];
            stream.read_exact(&mut address).await?;
            let [ip @ .., _, _, _, _, high, low, _, _] = address;
            (SocketAddr::from((ip, u16::from_be_bytes([high, low]))), 12)
        }
        (0x21, 0x21) => {
            let mut address = [0; 36];
            stream.read_exact(&mut address).await?;
            let ip = Ipv6Addr::from(std::array::from_fn(|index| address[index]));
            let port = u16::from_be_bytes([address[32], address[33]]);
            (SocketAddr::from((ip, port)), 36)
        }
        _ => (peer, 0),
    };
    let mut remaining = length - consumed;
    // v2 permits skipping TLVs, and a fixed buffer bounds memory for large headers.
    let mut scratch = vec![0; remaining.min(1024)];
    while remaining != 0 {
        let count = remaining.min(scratch.len());
        stream.read_exact(&mut scratch[..count]).await?;
        remaining -= count;
    }
    Ok(source)
}
