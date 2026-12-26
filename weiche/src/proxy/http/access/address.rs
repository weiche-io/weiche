//! carry access log addresses as bytes until the logging thread renders them.
use insomnilog::{CustomEncode, Decoder};
use std::{
    fmt,
    net::{Ipv6Addr, SocketAddr, SocketAddrV6},
};

const HEADER: usize = size_of::<u16>();
const IPV4: usize = 4;
const IPV6: usize = 16;

/// a peer or optional backend endpoint, formatted on the logging thread.
pub struct Address(pub Option<SocketAddr>);

// safety: the payload contains a native-endian port and either four IPv4
// octets or sixteen IPv6 octets followed by a native-endian scope ID.
// an absent endpoint writes zero bytes.
unsafe impl CustomEncode for Address {
    fn payload_size(&self) -> usize {
        let Some(addr) = self.0 else { return 0 };
        HEADER
            + match addr {
                SocketAddr::V4(_) => IPV4,
                SocketAddr::V6(_) => IPV6 + size_of::<u32>(),
            }
    }

    unsafe fn encode_payload(&self, dst: *mut u8) {
        let Some(addr) = self.0 else { return };
        unsafe {
            dst.cast::<u16>().write_unaligned(addr.port());
            let ip = dst.add(HEADER);
            match addr {
                SocketAddr::V4(addr) => ip.cast::<[u8; IPV4]>().write(addr.ip().octets()),
                SocketAddr::V6(addr) => {
                    ip.cast::<[u8; IPV6]>().write(addr.ip().octets());
                    ip.add(IPV6).cast::<u32>().write_unaligned(addr.scope_id());
                }
            }
        }
    }

    fn decoder() -> Decoder {
        |bytes, out| {
            if bytes.is_empty() {
                return out.write_str("null");
            }
            // use fixed-size arrays to reconstruct the socket without reading padding.
            let (port, ip) = bytes.split_first_chunk().ok_or(fmt::Error)?;
            let port = u16::from_ne_bytes(*port);
            let addr = match *ip {
                [a, b, c, d] => SocketAddr::from(([a, b, c, d], port)),
                _ => {
                    let (ip, scope) = ip.split_first_chunk().ok_or(fmt::Error)?;
                    let scope =
                        u32::from_ne_bytes(scope.try_into().map_err(|_| fmt::Error)?);
                    SocketAddrV6::new(Ipv6Addr::from(*ip), port, 0, scope).into()
                }
            };
            write!(out, r#""{addr}""#)
        }
    }
}
