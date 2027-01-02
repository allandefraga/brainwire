//! The connection between a primary and its standby (experimental, docs/standby.md). It carries
//! whole graphs, so a peer proves two things before anything else is read from it: a certificate
//! of the trusted authority that names the configured host, and the shared token. Plain TCP is
//! confined to loopback.
//!
//! A frame is `length (4) protocol (2) kind (1) zero (1) epoch (8)`, big endian, and `length`
//! bytes. That layout does not change, so that any two versions can tell each other apart.

use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering::SeqCst};
use std::sync::Arc;
use std::time::Duration;

use serde::{de::DeserializeOwned, Deserialize, Serialize};
use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Semaphore;

use crate::network::{
    accept_peer, accept_tls, connect, endpoint, peer_verifier, read_body, read_token, tls_configs,
    verify_name, Stream, TlsConfigs, TlsFiles, TransportError,
};

pub const PROTOCOL: u16 = 1;
/// The largest body of a frame. What is larger goes in several.
pub const MAX_FRAME: usize = 1 << 20;
/// A peer gets this long to send or take one whole frame, however slowly it does.
pub const FRAME_DEADLINE: Duration = Duration::from_secs(20);
/// How often a side that needs time says that it is still working.
const STILL_WORKING: Duration = Duration::from_secs(5);
/// TLS handshake and first frame together.
const HELLO_DEADLINE: Duration = Duration::from_secs(5);
const MAX_HELLO: usize = 4 << 10;
/// Peers that proved nothing yet, and peers that did.
const MAX_PENDING: usize = 64;
const MAX_CONNECTIONS: usize = 16;

const HELLO: u8 = 1;
const WELCOME: u8 = 2;
const REFUSED: u8 = 3;
/// Nothing to read; the answer is still being made.
const WAIT: u8 = 4;
/// Part of a JSON message; the last part has the kind `MESSAGE`.
const PART: u8 = 5;
const MESSAGE: u8 = 6;
/// Raw bytes that the last message announced.
const DATA: u8 = 7;

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum LinkError {
    #[error(transparent)]
    Transport(#[from] TransportError),
    /// The peer's own words, which hold no secret.
    #[error("refused by the peer: {0}")]
    Refused(String),
    #[error("the peer speaks version {0} of the standby protocol, this server version {PROTOCOL}: run the same release on both")]
    Version(u16),
    #[error("the peer is at epoch {theirs}, this server at {ours}")]
    Epoch { theirs: u64, ours: u64 },
}

const PROTOCOL_ERROR: LinkError = LinkError::Transport(TransportError::Protocol);

pub struct LinkSettings {
    cluster_id: String,
    peer: String,
    host: String,
    token: String,
    /// Rises with each promotion; both sides must be at the same one.
    epoch: AtomicU64,
    verifier: Option<Arc<rustls::client::WebPkiServerVerifier>>,
    tls: Option<TlsConfigs>,
}

/// Without the token and the keys.
impl std::fmt::Debug for LinkSettings {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LinkSettings")
            .field("cluster_id", &self.cluster_id)
            .field("peer", &self.peer)
            .field("epoch", &self.epoch.load(SeqCst))
            .field("tls", &self.tls.is_some())
            .finish_non_exhaustive()
    }
}

#[derive(Serialize, Deserialize)]
struct Hello {
    cluster_id: String,
    token: String,
    release: String,
}

#[derive(Serialize, Deserialize)]
struct Welcome {
    release: String,
}

impl LinkSettings {
    /// `peer` is the other server's `host:port`: whom the standby calls, and the name that the
    /// other side's certificate must have.
    pub fn load(
        cluster_id: String,
        peer: &str,
        token_file: &Path,
        tls: Option<&TlsFiles>,
        epoch: u64,
    ) -> Result<Self, TransportError> {
        if cluster_id.is_empty() || cluster_id.len() > 128 {
            return Err(TransportError::Configuration("invalid cluster ID"));
        }
        let (peer, host, loopback) = endpoint(peer)?;
        if !loopback && tls.is_none() {
            return Err(TransportError::Configuration(
                "non-loopback peers require mutual TLS",
            ));
        }
        Ok(LinkSettings {
            cluster_id,
            peer,
            host,
            token: read_token(token_file)?,
            epoch: epoch.into(),
            verifier: tls.map(peer_verifier).transpose()?,
            tls: tls.map(tls_configs).transpose()?,
        })
    }

    /// For a standby that starts empty: it joins the pair at the epoch it finds.
    pub fn join(&self, epoch: u64) {
        self.epoch.store(epoch, SeqCst);
    }

    /// Call the peer and prove who this is.
    pub async fn call(&self, release: &str) -> Result<Connection, LinkError> {
        self.call_at(self.epoch.load(SeqCst), release).await
    }

    /// [`Self::call`] as a server at `epoch` would: the answer to [`LinkError::Epoch`] comes
    /// before the token is looked at, so this shows that the peer is of the same pair.
    pub async fn call_at(&self, epoch: u64, release: &str) -> Result<Connection, LinkError> {
        let hello = async {
            let stream = connect(&self.peer, self.tls.as_ref()).await?;
            let mut connection = Connection::new(stream, epoch);
            let hello = Hello {
                cluster_id: self.cluster_id.clone(),
                token: self.token.clone(),
                release: release.to_owned(),
            };
            connection.send(HELLO, &json(&hello)?).await?;
            let (kind, body) = connection.frame(MAX_HELLO).await?;
            if kind != WELCOME {
                return Err(PROTOCOL_ERROR);
            }
            connection.release = parse::<Welcome>(&body)?.release;
            Ok(connection)
        };
        // Name resolution and connect too: a machine that is gone answers nothing at all.
        tokio::time::timeout(HELLO_DEADLINE * 2, hello)
            .await
            .map_err(|_| TransportError::Timeout)?
    }

    async fn accept(&self, stream: TcpStream, release: &str) -> Result<Connection, LinkError> {
        let (stream, certificates) = accept_tls(stream, self.tls.as_ref()).await?;
        let mut connection = Connection::new(stream, self.epoch.load(SeqCst));
        if let Some(verifier) = &self.verifier {
            let named = verify_name(verifier, certificates.as_deref(), self.host.clone());
            if let Err(error) = named {
                let why = "the certificate does not name the configured peer";
                return Err(connection.refuse(why, error.into()).await);
            }
        }
        let hello = match connection.frame(MAX_HELLO).await {
            Ok((HELLO, body)) => parse::<Hello>(&body)?,
            Ok(_) => return Err(PROTOCOL_ERROR),
            // It learns this server's version and epoch from the header of the answer.
            Err(error @ (LinkError::Version(_) | LinkError::Epoch { .. })) => {
                return Err(connection.refuse(&error.to_string(), error.clone()).await)
            }
            Err(error) => return Err(error),
        };
        let digest = |token: &str| -> [u8; 32] { Sha256::digest(token.as_bytes()).into() };
        if !bool::from(digest(&hello.token).ct_eq(&digest(&self.token)))
            || hello.cluster_id != self.cluster_id
        {
            let error = TransportError::Authentication.into();
            return Err(connection.refuse("wrong token or cluster ID", error).await);
        }
        connection.release = hello.release;
        let welcome = Welcome {
            release: release.to_owned(),
        };
        connection.send(WELCOME, &json(&welcome)?).await?;
        Ok(connection)
    }

    /// Answer peers until `listener` fails. `handle` gets only peers that proved who they are;
    /// `rejected` hears why others were turned away. Both sides of it are bounded, so whoever
    /// can only reach the port costs a fixed amount, and nothing here is part of a commit.
    pub async fn serve<F>(
        self: Arc<Self>,
        listener: TcpListener,
        release: &'static str,
        handle: impl Fn(Connection) -> F + Clone + Send + 'static,
        rejected: impl Fn(LinkError) + Clone + Send + 'static,
    ) -> Result<(), TransportError>
    where
        F: std::future::Future<Output = ()> + Send + 'static,
    {
        let local = listener
            .local_addr()
            .map_err(|_| TransportError::Unreachable)?;
        if self.tls.is_none() && !local.ip().is_loopback() {
            return Err(TransportError::Configuration(
                "plaintext listener must bind loopback",
            ));
        }
        let pending = Arc::new(Semaphore::new(MAX_PENDING));
        let proven = Arc::new(Semaphore::new(MAX_CONNECTIONS));
        // Dropped with this future: no connection outlives the listener.
        let mut tasks = tokio::task::JoinSet::new();
        loop {
            let stream = tokio::select! {
                stream = accept_peer(&listener) => stream,
                _ = tasks.join_next(), if !tasks.is_empty() => continue,
            };
            let Ok(Some(stream)) = stream else {
                // Out of file descriptors, most likely: not a reason to spin, nor to stop.
                tokio::time::sleep(Duration::from_millis(100)).await;
                continue;
            };
            let Ok(place) = pending.clone().try_acquire_owned() else {
                continue;
            };
            let (settings, proven) = (self.clone(), proven.clone());
            let (handle, rejected) = (handle.clone(), rejected.clone());
            tasks.spawn(async move {
                let accepted =
                    tokio::time::timeout(HELLO_DEADLINE, settings.accept(stream, release))
                        .await
                        .unwrap_or(Err(TransportError::Timeout.into()));
                drop(place);
                match (accepted, proven.try_acquire_owned()) {
                    (Ok(connection), Ok(_place)) => handle(connection).await,
                    (Ok(_), Err(_)) => rejected(TransportError::Overloaded.into()),
                    (Err(error), _) => rejected(error),
                }
            });
        }
    }
}

fn json(value: &impl Serialize) -> Result<Vec<u8>, LinkError> {
    serde_json::to_vec(value).map_err(|_| PROTOCOL_ERROR)
}

fn parse<T: DeserializeOwned>(body: &[u8]) -> Result<T, LinkError> {
    serde_json::from_slice(body).map_err(|_| PROTOCOL_ERROR)
}

pub struct Connection {
    stream: Stream,
    epoch: u64,
    /// The release the peer runs.
    pub release: String,
}

impl Connection {
    pub(crate) fn new(stream: Stream, epoch: u64) -> Self {
        Connection {
            stream,
            epoch,
            release: String::new(),
        }
    }

    pub(crate) async fn refuse(&mut self, why: &str, error: LinkError) -> LinkError {
        let _ = self.send(REFUSED, why.as_bytes()).await;
        error
    }

    async fn send(&mut self, kind: u8, body: &[u8]) -> Result<(), LinkError> {
        let mut header = [0; 16];
        header[..4].copy_from_slice(&(body.len() as u32).to_be_bytes());
        header[4..6].copy_from_slice(&PROTOCOL.to_be_bytes());
        header[6] = kind;
        header[8..].copy_from_slice(&self.epoch.to_be_bytes());
        let write = async {
            self.stream.write_all(&header).await?;
            self.stream.write_all(body).await?;
            self.stream.flush().await
        };
        tokio::time::timeout(FRAME_DEADLINE, write)
            .await
            .map_err(|_| TransportError::Timeout)?
            .map_err(|_| TransportError::Unreachable.into())
    }

    /// The next frame that says something, of at most `limit` bytes. Its memory grows with what
    /// arrives, not with what the header announces.
    async fn frame(&mut self, limit: usize) -> Result<(u8, Vec<u8>), LinkError> {
        loop {
            let read = async {
                let mut header = [0; 16];
                let read = self.stream.read_exact(&mut header).await;
                read.map_err(|_| TransportError::Unreachable)?;
                let part = |from: usize, to: usize| &header[from..to];
                let length = u32::from_be_bytes(part(0, 4).try_into().expect("4 bytes"));
                let protocol = u16::from_be_bytes(part(4, 6).try_into().expect("2 bytes"));
                let epoch = u64::from_be_bytes(part(8, 16).try_into().expect("8 bytes"));
                if protocol != PROTOCOL {
                    return Err(LinkError::Version(protocol));
                }
                if epoch != self.epoch {
                    return Err(LinkError::Epoch {
                        theirs: epoch,
                        ours: self.epoch,
                    });
                }
                if length as usize > limit {
                    return Err(TransportError::TooLarge.into());
                }
                let body = match length {
                    0 => Vec::new(),
                    length => read_body(&mut self.stream, length as usize).await?,
                };
                Ok((header[6], body))
            };
            let (kind, body) = tokio::time::timeout(FRAME_DEADLINE, read)
                .await
                .map_err(|_| TransportError::Timeout)??;
            match kind {
                WAIT => {}
                REFUSED => {
                    let words = String::from_utf8_lossy(&body);
                    // For a log line and a status, whatever the peer sent.
                    let plain = words
                        .chars()
                        .filter(|c| !c.is_control())
                        .take(300)
                        .collect();
                    return Err(LinkError::Refused(plain));
                }
                _ => return Ok((kind, body)),
            }
        }
    }

    /// Send one JSON message, in as many frames as it takes.
    pub async fn say(&mut self, message: &impl Serialize) -> Result<(), LinkError> {
        let body = json(message)?;
        let mut parts = body.chunks(MAX_FRAME).peekable();
        while let Some(part) = parts.next() {
            let kind = if parts.peek().is_some() {
                PART
            } else {
                MESSAGE
            };
            self.send(kind, part).await?;
        }
        Ok(())
    }

    /// The next JSON message, of at most `limit` bytes.
    pub async fn hear<T: DeserializeOwned>(&mut self, limit: usize) -> Result<T, LinkError> {
        let mut body = Vec::new();
        loop {
            let left = limit.saturating_sub(body.len());
            let (kind, part) = self.frame(left.min(MAX_FRAME)).await?;
            body.extend(part);
            match kind {
                PART => {}
                MESSAGE => return parse(&body),
                _ => return Err(PROTOCOL_ERROR),
            }
        }
    }

    /// Send raw bytes that a message announced.
    pub async fn give(&mut self, bytes: &[u8]) -> Result<(), LinkError> {
        for part in bytes.chunks(MAX_FRAME) {
            self.send(DATA, part).await?;
        }
        Ok(())
    }

    /// The next raw bytes, never empty and never more than `left`.
    pub async fn take(&mut self, left: u64) -> Result<Vec<u8>, LinkError> {
        let limit = usize::try_from(left).map_or(MAX_FRAME, |left| left.min(MAX_FRAME));
        match self.frame(limit).await? {
            (DATA, bytes) if !bytes.is_empty() => Ok(bytes),
            _ => Err(PROTOCOL_ERROR),
        }
    }

    /// The result of `work`, telling the peer meanwhile that it is not forgotten.
    pub async fn while_working<T>(
        &mut self,
        work: impl std::future::Future<Output = T>,
    ) -> Result<T, LinkError> {
        tokio::pin!(work);
        loop {
            tokio::select! {
                done = &mut work => return Ok(done),
                () = tokio::time::sleep(STILL_WORKING) => self.send(WAIT, &[]).await?,
            }
        }
    }
}
