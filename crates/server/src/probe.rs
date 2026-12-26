//! A small Bolt client for container and orchestrator health checks.

use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::sync::Arc;
use std::time::{Duration, Instant};

use brainwire_bolt::chunk::encode_message;
use brainwire_bolt::handshake::MAGIC;
use brainwire_bolt::packstream::{pack, unpack_with_limit, PackValue};
use brainwire_bolt::session::{PROBE_AGENT, PROBE_QUERY};
use clap::ValueEnum;

const MAX_PROBE_RESPONSE: usize = 64 * 1024;
// Requested owned PackStream storage per response, independent of aggregate wire caps.
const MAX_DECODED_RESPONSE: usize = 32 * 1024 * 1024;

#[derive(Debug, Clone, Copy, ValueEnum)]
pub enum Mode {
    /// Complete a Bolt handshake and login without touching RocksDB.
    Live,
    /// Complete Bolt version negotiation and HELLO only; needs no credential, so it
    /// works against a protected server. Proves the listener answers, not query readiness.
    Handshake,
    /// Run a read-only query through the default database.
    Ready,
}

pub fn run(address: &str, mode: Mode, timeout_ms: u64, proxy_protocol: bool) -> Result<(), String> {
    let who = Who {
        agent: PROBE_AGENT,
        proxy_protocol,
    };
    if !(1..=30_000).contains(&timeout_ms) {
        return Err("--timeout-ms must be between 1 and 30000".into());
    }
    if matches!(mode, Mode::Handshake) {
        BoltClient::hello(
            parse_address(address)?,
            timeout_ms,
            MAX_PROBE_RESPONSE,
            client_tls()?,
            who,
        )?;
        return Ok(());
    }
    let mut client = BoltClient::connect_as(who, address, timeout_ms, MAX_PROBE_RESPONSE)?;
    if matches!(mode, Mode::Ready) {
        client.send(
            0x10,
            vec![
                PackValue::String(PROBE_QUERY.into()),
                PackValue::Map(vec![]),
                PackValue::Map(vec![]),
            ],
        )?;
        success(client.receive()?)?;
        client.send(0x3f, vec![PackValue::Map(vec![])])?;
        match client.receive()? {
            PackValue::Struct { tag: 0x71, fields }
                if fields == vec![PackValue::List(vec![PackValue::Int(1)])] => {}
            other => return Err(format!("unexpected probe record: {other:?}")),
        }
        success(client.receive()?)?;
    }
    Ok(())
}

/// How a client begins: its name in HELLO, and the header of a proxy or none.
#[derive(Clone, Copy)]
struct Who {
    agent: &'static str,
    proxy_protocol: bool,
}

/// The two bounded, synchronous read-only clients share framing and deadlines.
pub(crate) struct BoltClient {
    stream: Box<dyn Transport + Send>,
    deadline: Instant,
    remaining_wire: usize,
}

impl BoltClient {
    pub(crate) fn connect(address: &str, timeout_ms: u64, max_wire: usize) -> Result<Self, String> {
        let who = Who {
            agent: "brainwire/",
            proxy_protocol: false,
        };
        Self::connect_as(who, address, timeout_ms, max_wire)
    }

    fn connect_as(
        who: Who,
        address: &str,
        timeout_ms: u64,
        max_wire: usize,
    ) -> Result<Self, String> {
        let address = parse_address(address)?;
        let credentials = crate::client_auth::Credentials::load()?;
        let tls = client_tls()?;
        if credentials.is_some()
            && tls.is_none()
            && !is_loopback_endpoint(address)
            && std::env::var_os("BRAINWIRE_ALLOW_PLAINTEXT_BOLT_AUTH").as_deref()
                != Some(std::ffi::OsStr::new("1"))
        {
            return Err("refusing to send Bolt credentials over plaintext to a non-loopback address. Configure BRAINWIRE_BOLT_TLS_CA_FILE, use a loopback tunnel endpoint, or set BRAINWIRE_ALLOW_PLAINTEXT_BOLT_AUTH=1 only after verifying network encryption".into());
        }
        let mut client = Self::hello(address, timeout_ms, max_wire, tls, who)?;
        let auth = credentials
            .as_ref()
            .map(|credentials| credentials.logon())
            .unwrap_or(PackValue::Map(vec![]));
        client.send(0x6a, vec![auth])?;
        success(client.receive()?).map_err(|_| "Bolt authentication failed".to_string())?;
        Ok(client)
    }

    /// Version negotiation and HELLO, before any authentication.
    fn hello(
        address: SocketAddr,
        timeout_ms: u64,
        max_wire: usize,
        tls: Option<Arc<rustls::ClientConfig>>,
        who: Who,
    ) -> Result<Self, String> {
        let timeout = Duration::from_millis(timeout_ms);
        let deadline = Instant::now() + timeout;
        let stream = TcpStream::connect_timeout(&address, timeout)
            .map_err(|e| format!("cannot connect to {address}: {e}"))?;
        let mut socket = DeadlineSocket { stream, deadline };
        if who.proxy_protocol {
            let sent = socket.write_all(&brainwire_bolt::proxy::LOCAL_HEADER);
            sent.map_err(|e| format!("Bolt request write: {e}"))?;
        }
        let stream: Box<dyn Transport + Send> = if let Some(config) = tls {
            let name = rustls::pki_types::ServerName::IpAddress(address.ip().to_canonical().into());
            let mut connection = rustls::ClientConnection::new(config, name)
                .map_err(|e| format!("cannot start Bolt TLS: {e}"))?;
            connection
                .complete_io(&mut socket)
                .map_err(|e| format!("Bolt TLS handshake failed: {e}"))?;
            Box::new(rustls::StreamOwned::new(connection, socket))
        } else {
            Box::new(socket)
        };
        let mut client = Self {
            stream,
            deadline,
            remaining_wire: max_wire,
        };
        let mut greeting = [0u8; 20];
        greeting[..4].copy_from_slice(&MAGIC);
        greeting[4..8].copy_from_slice(&[0, 0, 4, 5]);
        client.write(&greeting)?;
        let mut version = [0u8; 4];
        client.read(&mut version)?;
        if version != [0, 0, 4, 5] {
            return Err(format!("unexpected Bolt version response: {version:?}"));
        }
        // A full server keeps places for who says it is a probe.
        let agent = format!("{}{}", who.agent, env!("CARGO_PKG_VERSION"));
        client.send(
            0x01,
            vec![PackValue::Map(vec![(
                "user_agent".into(),
                PackValue::String(agent),
            )])],
        )?;
        success(client.receive()?)?;
        Ok(client)
    }

    fn timeout(&self) -> Result<Duration, String> {
        remaining(self.deadline).map_err(|e| e.to_string())
    }

    fn write(&mut self, mut bytes: &[u8]) -> Result<(), String> {
        while !bytes.is_empty() {
            match self.stream.write(bytes) {
                Ok(0) => return Err("Bolt request write: connection closed".into()),
                Ok(n) => bytes = &bytes[n..],
                Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
                Err(e)
                    if matches!(
                        e.kind(),
                        std::io::ErrorKind::TimedOut | std::io::ErrorKind::WouldBlock
                    ) =>
                {
                    return Err("Bolt request deadline exceeded".into());
                }
                Err(e) => return Err(format!("Bolt request write: {e}")),
            }
        }
        self.stream
            .flush()
            .map_err(|e| format!("Bolt request flush: {e}"))?;
        self.timeout()?;
        Ok(())
    }

    fn read(&mut self, mut bytes: &mut [u8]) -> Result<(), String> {
        if bytes.len() > self.remaining_wire {
            return Err("Bolt response exceeds wire limit".into());
        }
        while !bytes.is_empty() {
            match self.stream.read(bytes) {
                Ok(0) => return Err("Bolt response read: connection closed".into()),
                Ok(n) => {
                    self.remaining_wire -= n;
                    bytes = &mut bytes[n..];
                }
                Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
                Err(e)
                    if matches!(
                        e.kind(),
                        std::io::ErrorKind::TimedOut | std::io::ErrorKind::WouldBlock
                    ) =>
                {
                    return Err("Bolt request deadline exceeded".into());
                }
                Err(e) => return Err(format!("Bolt response read: {e}")),
            }
        }
        self.timeout()?;
        Ok(())
    }

    pub(crate) fn send(&mut self, tag: u8, fields: Vec<PackValue>) -> Result<(), String> {
        let mut body = Vec::new();
        pack(&PackValue::Struct { tag, fields }, &mut body);
        self.write(&encode_message(&body))
    }

    pub(crate) fn receive(&mut self) -> Result<PackValue, String> {
        let mut body = Vec::new();
        loop {
            let mut size = [0u8; 2];
            self.read(&mut size)?;
            let size = usize::from(u16::from_be_bytes(size));
            if size == 0 {
                if !body.is_empty() {
                    break;
                }
                // The server is alive and still at it. The deadline and the wire limit hold.
                continue;
            }
            if size > self.remaining_wire {
                return Err("Bolt response exceeds wire limit".into());
            }
            let start = body.len();
            body.resize(start + size, 0);
            self.read(&mut body[start..])?;
        }
        decode_response(&body, MAX_DECODED_RESPONSE)
    }

    pub(crate) fn finish(&mut self) -> Result<(), String> {
        // GOODBYE closes the server side, so delayed extra records cannot race a peek.
        self.send(0x02, vec![])?;
        loop {
            match self.stream.read(&mut [0u8; 1]) {
                Ok(0) => {
                    self.timeout()?;
                    return Ok(());
                }
                Ok(_) => return Err("trailing Bolt response after result completion".into()),
                Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
                Err(e)
                    if matches!(
                        e.kind(),
                        std::io::ErrorKind::TimedOut | std::io::ErrorKind::WouldBlock
                    ) =>
                {
                    return Err("Bolt request deadline exceeded".into());
                }
                Err(e) => return Err(format!("Bolt response completion: {e}")),
            }
        }
    }
}

trait Transport: Read + Write {}
impl<T: Read + Write> Transport for T {}

struct DeadlineSocket {
    stream: TcpStream,
    deadline: Instant,
}

fn remaining(deadline: Instant) -> std::io::Result<Duration> {
    deadline
        .checked_duration_since(Instant::now())
        .filter(|duration| !duration.is_zero())
        .ok_or_else(|| {
            std::io::Error::new(
                std::io::ErrorKind::TimedOut,
                "Bolt request deadline exceeded",
            )
        })
}

// rustls can issue several socket operations inside one outer read or write.
impl Read for DeadlineSocket {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        self.stream
            .set_read_timeout(Some(remaining(self.deadline)?))?;
        self.stream.read(buf)
    }
}

impl Write for DeadlineSocket {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.stream
            .set_write_timeout(Some(remaining(self.deadline)?))?;
        self.stream.write(buf)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        self.stream.flush()
    }
}

fn client_tls() -> Result<Option<Arc<rustls::ClientConfig>>, String> {
    use rustls::pki_types::{pem::PemObject, CertificateDer};
    let Some(path) = std::env::var_os("BRAINWIRE_BOLT_TLS_CA_FILE") else {
        return Ok(None);
    };
    let mut pem = crate::config::read_tls_pem(std::path::Path::new(&path))
        .map_err(|e| format!("Bolt TLS CA file: {e}"))?;
    let mut roots = rustls::RootCertStore::empty();
    for cert in CertificateDer::pem_reader_iter(&mut pem) {
        roots
            .add(cert.map_err(|_| "invalid Bolt TLS CA PEM")?)
            .map_err(|_| "invalid Bolt TLS CA certificate")?;
    }
    if roots.is_empty() {
        return Err("Bolt TLS CA file contains no certificates".into());
    }
    let tls = rustls::ClientConfig::builder_with_provider(Arc::new(
        rustls::crypto::ring::default_provider(),
    ))
    .with_safe_default_protocol_versions()
    .map_err(|_| "invalid Bolt TLS protocol configuration")?
    .with_root_certificates(roots)
    .with_no_client_auth();
    Ok(Some(Arc::new(tls)))
}

fn parse_address(address: &str) -> Result<SocketAddr, String> {
    address
        .parse()
        .map_err(|e| format!("invalid Bolt address: {e}"))
}

fn is_loopback_endpoint(address: SocketAddr) -> bool {
    address.ip().to_canonical().is_loopback()
}

fn decode_response(body: &[u8], decoded_limit: usize) -> Result<PackValue, String> {
    let mut input = body;
    let value = unpack_with_limit(&mut input, decoded_limit)
        .map_err(|e| format!("invalid Bolt response: {e}"))?;
    if !input.is_empty() {
        return Err("trailing bytes in Bolt response".into());
    }
    Ok(value)
}

pub(crate) fn success(response: PackValue) -> Result<PackValue, String> {
    match response {
        PackValue::Struct {
            tag: 0x70,
            mut fields,
        } if fields.len() == 1 => {
            let metadata = fields.remove(0);
            if let PackValue::Map(entries) = &metadata {
                let mut keys = std::collections::HashSet::new();
                if entries.iter().all(|(key, _)| keys.insert(key)) {
                    return Ok(metadata);
                }
            }
            Err("invalid Bolt SUCCESS metadata".into())
        }
        PackValue::Struct { tag: 0x7f, fields } => {
            let detail = fields.first().and_then(|metadata| metadata.get("message"));
            let message = match detail {
                Some(PackValue::String(message)) => message
                    .chars()
                    .take(400)
                    .flat_map(char::escape_default)
                    .collect::<String>(),
                _ => "server rejected request".into(),
            };
            Err(format!("Bolt failure: {message}"))
        }
        _ => Err("unexpected Bolt response (expected SUCCESS)".into()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::TcpListener;

    #[test]
    fn authenticated_endpoint_recognizes_only_loopback_without_a_network() {
        for (address, loopback) in [
            ("127.0.0.1:7687", true),
            ("127.1.2.3:7687", true),
            ("10.0.0.1:7687", false),
            ("192.0.2.1:7687", false),
            ("169.254.1.1:7687", false),
            ("0.0.0.0:7687", false),
            ("[::1]:7687", true),
            ("[::]:7687", false),
            ("[2001:db8::1]:7687", false),
            ("[fe80::1%3]:7687", false),
            ("[::ffff:127.0.0.1]:7687", true),
            ("[::ffff:192.0.2.1]:7687", false),
            ("[::ffff:0.0.0.0]:7687", false),
        ] {
            assert_eq!(
                is_loopback_endpoint(parse_address(address).unwrap()),
                loopback,
                "{address}"
            );
        }
    }

    #[test]
    fn repeated_empty_chunks_cannot_hold_a_probe_open_forever() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let writer = std::thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            // A minute of signs of life, an answer, and then nothing but those.
            stream.write_all(&[0; 34]).unwrap();
            stream.write_all(&[0, 3, 0xb1, 0x70, 0xa0, 0, 0]).unwrap();
            let _ = stream.write_all(&[0; MAX_PROBE_RESPONSE + 2]);
        });
        let stream = TcpStream::connect(addr).unwrap();
        let deadline = Instant::now() + Duration::from_secs(1);
        let mut client = BoltClient {
            stream: Box::new(DeadlineSocket { stream, deadline }),
            deadline,
            remaining_wire: MAX_PROBE_RESPONSE,
        };
        success(client.receive().unwrap()).unwrap();
        assert!(client.receive().unwrap_err().contains("wire limit"));
        writer.join().unwrap();
    }
    #[test]
    fn response_decode_bounds_scalar_amplification_before_owned_allocation() {
        let count = MAX_DECODED_RESPONSE / std::mem::size_of::<PackValue>() + 1;
        let mut bytes = vec![0xd6];
        bytes.extend_from_slice(&(count as u32).to_be_bytes());
        bytes.resize(5 + count, 0xc0);
        assert!(bytes.len() < 4 * 1024 * 1024);
        assert!(decode_response(&bytes, MAX_DECODED_RESPONSE)
            .unwrap_err()
            .contains("allocation budget"));
    }

    #[test]
    fn response_decode_accepts_exact_storage_boundary_and_rejects_trailing_bytes() {
        let mut bytes = Vec::new();
        let value = PackValue::Struct {
            tag: 0x71,
            fields: vec![PackValue::List(vec![PackValue::String("a".into())])],
        };
        pack(&value, &mut bytes);
        let budget = 2 * std::mem::size_of::<PackValue>() + 1;
        assert_eq!(decode_response(&bytes, budget).unwrap(), value);
        assert!(decode_response(&bytes, budget - 1)
            .unwrap_err()
            .contains("allocation budget"));
        bytes.push(0xc0);
        assert!(decode_response(&bytes, budget)
            .unwrap_err()
            .contains("trailing bytes"));
        assert!(
            decode_response(&[0xd6, 0xff, 0xff, 0xff, 0xff], MAX_DECODED_RESPONSE)
                .unwrap_err()
                .contains("truncated")
        );
    }
}
