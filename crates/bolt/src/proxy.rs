//! Who a client is: networks, connections per address, and the PROXY protocol, with which a proxy
//! says whose connection it passes on. Only version 2, only from networks that are configured,
//! and there it is required: <https://www.haproxy.org/download/3.2/doc/proxy-protocol.txt>.
use std::collections::HashMap;
use std::net::{IpAddr, Ipv6Addr, SocketAddr};
use std::sync::{Arc, Mutex, PoisonError};

use tokio::io::{AsyncRead, AsyncReadExt};

use crate::metrics::Closed;

const SIGNATURE: [u8; 12] = *b"\r\n\r\n\0\r\nQUIT\n";
/// What a proxy adds after the addresses is read and ignored; more than this is no header.
const MAX_REST: usize = 4096;

/// The header of a proxy that speaks for itself, such as its health check: the address of the
/// connection holds.
pub const LOCAL_HEADER: [u8; 16] = *b"\r\n\r\n\0\r\nQUIT\n\x20\0\0\0";

/// The client that the header at the start of `stream` names. Anything else than a header that
/// is understood is an error.
pub(crate) async fn client(
    stream: &mut (impl AsyncRead + Unpin),
    peer: SocketAddr,
) -> std::io::Result<SocketAddr> {
    let wrong = || std::io::Error::new(std::io::ErrorKind::InvalidData, Closed::ProxyHeader);
    let mut head = [0u8; 16];
    stream.read_exact(&mut head).await?;
    let rest = usize::from(u16::from_be_bytes([head[14], head[15]]));
    if head[..12] != SIGNATURE || rest > MAX_REST {
        return Err(wrong());
    }
    let mut body = vec![0u8; rest];
    stream.read_exact(&mut body).await?;
    let port = |at: usize| u16::from_be_bytes([body[at], body[at + 1]]);
    match (head[12], head[13]) {
        // LOCAL
        (0x20, _) => Ok(peer),
        // PROXY, TCP over IPv4: source, destination, source port, destination port.
        (0x21, 0x11) if rest >= 12 => {
            let source: [u8; 4] = body[..4].try_into().expect("four bytes");
            Ok((source, port(8)).into())
        }
        // The same over IPv6.
        (0x21, 0x21) if rest >= 36 => {
            let source: [u8; 16] = body[..16].try_into().expect("sixteen bytes");
            Ok((IpAddr::from(source).to_canonical(), port(32)).into())
        }
        _ => Err(wrong()),
    }
}

/// An address, or a network such as `10.0.0.0/8`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Network {
    address: IpAddr,
    bits: u8,
}

/// The first `bits` of an address, and its size.
fn prefix(address: IpAddr, bits: u8) -> (u128, u8) {
    let (value, size) = match address {
        IpAddr::V4(v4) => (u128::from(v4.to_bits()), 32),
        IpAddr::V6(v6) => (v6.to_bits(), 128),
    };
    let rest = u32::from(size.max(bits) - bits);
    let kept = value.checked_shr(rest).unwrap_or(0);
    (kept.checked_shl(rest).unwrap_or(0), size)
}

impl Network {
    pub fn contains(&self, address: IpAddr) -> bool {
        prefix(address.to_canonical(), self.bits) == prefix(self.address, self.bits)
    }
}

impl std::str::FromStr for Network {
    type Err = String;

    fn from_str(text: &str) -> Result<Self, String> {
        let (address, bits) = match text.split_once('/') {
            Some((address, bits)) => (address, Some(bits)),
            None => (text, None),
        };
        let wrong = |why: &str| format!("{text:?} is not an address or network: {why}");
        let address: IpAddr = address.parse().map_err(|_| wrong("no IP address"))?;
        let size = prefix(address, 0).1;
        let bits = match bits {
            Some(bits) => bits.parse().ok().filter(|bits| *bits <= size),
            None => Some(size),
        };
        let bits = bits.ok_or_else(|| wrong("the number after / is too large or no number"))?;
        if address.to_canonical() != address {
            return Err(wrong("write the IPv4 address"));
        }
        if prefix(address, bits) != prefix(address, size) {
            return Err(wrong("it has bits set after the network part"));
        }
        Ok(Self { address, bits })
    }
}

impl std::fmt::Display for Network {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}/{}", self.address, self.bits)
    }
}

/// The connections each address has open.
#[derive(Clone, Default)]
pub(crate) struct PerPeer(Arc<Mutex<HashMap<IpAddr, usize>>>);

/// One of the connections of an address, until it is dropped.
pub(crate) struct Seat(PerPeer, IpAddr);

impl PerPeer {
    /// `None` if the address has `limit` connections already.
    pub(crate) fn sit(&self, client: IpAddr, limit: usize) -> Option<Seat> {
        let client = match client.to_canonical() {
            // One IPv6 host has a whole /64 to itself.
            v6 @ IpAddr::V6(_) => Ipv6Addr::from_bits(prefix(v6, 64).0).into(),
            v4 => v4,
        };
        let mut open = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        let count = open.entry(client).or_default();
        if *count >= limit {
            return None;
        }
        *count += 1;
        Some(Seat(self.clone(), client))
    }
}

impl Drop for Seat {
    fn drop(&mut self) {
        let mut open = self.0 .0.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(count) = open.get_mut(&self.1) {
            *count -= 1;
            if *count == 0 {
                open.remove(&self.1);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn header(command: u8, family: u8, body: &[u8]) -> Vec<u8> {
        let mut header = SIGNATURE.to_vec();
        header.extend([command, family]);
        header.extend(u16::try_from(body.len()).unwrap().to_be_bytes());
        header.extend(body);
        header
    }

    #[tokio::test]
    async fn a_header_names_the_client_and_anything_else_is_refused() {
        let peer: SocketAddr = "10.0.0.2:4000".parse().unwrap();
        let v4 = [203, 0, 113, 9, 10, 0, 0, 3, 0xC8, 0x18, 0x1E, 0x07];
        let mut v6 = [0u8; 36];
        v6[..16].copy_from_slice(&"2001:db8::9".parse::<Ipv6Addr>().unwrap().octets());
        v6[32..34].copy_from_slice(&[0xC8, 0x18]);
        let mut more = v4.to_vec();
        more.extend([0xEA, 0, 1, 7]);
        for (header, client) in [
            (header(0x21, 0x11, &v4), "203.0.113.9:51224"),
            (header(0x21, 0x11, &more), "203.0.113.9:51224"),
            (header(0x21, 0x21, &v6), "[2001:db8::9]:51224"),
            (LOCAL_HEADER.to_vec(), "10.0.0.2:4000"),
        ] {
            let mut stream = header.as_slice().chain(&b"next"[..]);
            let named = super::client(&mut stream, peer).await.unwrap();
            assert_eq!(named.to_string(), client);
            let mut next = String::new();
            stream.read_to_string(&mut next).await.unwrap();
            assert_eq!(next, "next", "only the header is read");
        }
        let mut old_signature = header(0x21, 0x11, &v4);
        old_signature[0] = b'P';
        for (what, header) in [
            ("bolt", crate::handshake::MAGIC.repeat(5)),
            (
                "version 1",
                b"PROXY TCP4 203.0.113.9 10.0.0.3 51224 7687\r\n".to_vec(),
            ),
            ("signature", old_signature),
            ("version 3", header(0x31, 0x11, &v4)),
            ("command", header(0x22, 0x11, &v4)),
            ("unspecified", header(0x21, 0x00, &v4)),
            ("udp", header(0x21, 0x12, &v4)),
            ("unix", header(0x21, 0x31, &[0; 216])),
            ("short", header(0x21, 0x11, &v4[..11])),
            ("short v6", header(0x21, 0x21, &v6[..35])),
            ("long", header(0x20, 0x00, &[0; MAX_REST + 1])),
        ] {
            let error = super::client(&mut header.as_slice(), peer)
                .await
                .unwrap_err();
            assert_eq!(Closed::of(&error), Closed::ProxyHeader, "{what}");
        }
    }

    #[test]
    fn a_network_holds_its_addresses_only() {
        let holds = |network: &str, address: &str| {
            network
                .parse::<Network>()
                .unwrap()
                .contains(address.parse().unwrap())
        };
        assert!(holds("10.0.0.0/8", "10.255.0.1"));
        assert!(holds("10.0.0.0/8", "::ffff:10.1.2.3"));
        assert!(!holds("10.0.0.0/8", "11.0.0.1"));
        assert!(!holds("10.0.0.0/8", "a00::1"));
        assert!(holds("192.0.2.7", "192.0.2.7") && !holds("192.0.2.7", "192.0.2.8"));
        assert!(holds("0.0.0.0/0", "192.0.2.8") && !holds("0.0.0.0/0", "2001:db8::1"));
        assert!(holds("::/0", "2001:db8::1") && !holds("::/0", "192.0.2.8"));
        assert!(holds("2001:db8::/32", "2001:db8:1::1"));
        for bad in [
            "",
            "proxy",
            "10.0.0.1/8",
            "10.0.0.0/33",
            "::/129",
            "10.0.0.0/",
            "::ffff:10.0.0.1",
        ] {
            assert!(bad.parse::<Network>().is_err(), "{bad}");
        }
    }

    #[test]
    fn an_address_has_as_many_connections_as_the_limit() {
        let peers = PerPeer::default();
        let sit = |client: &str| peers.sit(client.parse().unwrap(), 2);
        let first = sit("192.0.2.1").unwrap();
        let _second = sit("::ffff:192.0.2.1").unwrap();
        assert!(sit("192.0.2.1").is_none());
        let _other = sit("192.0.2.2").unwrap();
        let _v6 = (sit("2001:db8::1").unwrap(), sit("2001:db8::2").unwrap());
        assert!(sit("2001:db8::3").is_none(), "one /64 is one host");
        drop(first);
        assert!(sit("192.0.2.1").is_some());
        drop((_second, _other, _v6));
        assert!(peers.0.lock().unwrap().is_empty());
    }
}
