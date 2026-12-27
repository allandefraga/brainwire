//! How available the database is (docs/availability.md): one server, a standby or three voters.
//!
//! The settings are ordinary keys of `config.rs`: `availability.*`, `standby.*` and `quorum.*`.
//! The files of `--standby-config` and `--cluster-config` are read into the same keys, so one
//! place checks them all.

use std::fmt;
use std::path::{Path, PathBuf};
use std::str::FromStr;

use serde::Deserialize;

use crate::cluster::{bounded_read, Peer, TlsConfig};
use crate::config::Field;
use crate::size::ByteSize;
use crate::standby::Role;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub(crate) enum Mode {
    #[default]
    Off,
    Standby,
    Quorum,
}

impl fmt::Display for Mode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Mode::Off => "off",
            Mode::Standby => "standby",
            Mode::Quorum => "quorum",
        })
    }
}

impl FromStr for Mode {
    type Err = String;

    fn from_str(text: &str) -> Result<Self, String> {
        [Mode::Off, Mode::Standby, Mode::Quorum]
            .into_iter()
            .find(|mode| mode.to_string() == text)
            .ok_or_else(|| "must be off, standby or quorum".into())
    }
}

/// This voter's number; 0 is unset.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub(crate) struct NodeId(pub u64);

impl fmt::Display for NodeId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.0 {
            0 => f.write_str("<unset>"),
            id => id.fmt(f),
        }
    }
}

impl FromStr for NodeId {
    type Err = String;

    /// A number from 1, or the name of a StatefulSet's pod: `brainwire-0` is voter 1.
    fn from_str(text: &str) -> Result<Self, String> {
        let id = match text.rsplit_once('-') {
            Some((name, ordinal)) if !name.is_empty() => {
                ordinal.parse().ok().and_then(|n: u64| n.checked_add(1))
            }
            _ => text.parse().ok().filter(|id| *id != 0),
        };
        id.map(NodeId).ok_or_else(|| {
            "must be a number from 1, or a pod name that ends in its ordinal (NAME-0 is voter 1)"
                .into()
        })
    }
}

/// The voters, `ID=HOST:PORT` or `ID=HOST:PORT/BOLT_HOST:PORT`, separated by commas.
#[derive(Debug, Clone, PartialEq, Default)]
pub(crate) struct Peers(pub Vec<Peer>);

impl fmt::Display for Peers {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.0.is_empty() {
            return f.write_str("<unset>");
        }
        let mut peers: Vec<_> = self.0.iter().collect();
        peers.sort_by_key(|peer| peer.id);
        for (at, peer) in peers.into_iter().enumerate() {
            let comma = if at == 0 { "" } else { "," };
            write!(f, "{comma}{}={}", peer.id, peer.address)?;
            if let Some(bolt) = &peer.bolt_address {
                write!(f, "/{bolt}")?;
            }
        }
        Ok(())
    }
}

impl FromStr for Peers {
    type Err = String;

    fn from_str(text: &str) -> Result<Self, String> {
        let peer = |text: &str| {
            let (id, addresses) = text.trim().split_once('=')?;
            let (address, bolt) = match addresses.split_once('/') {
                Some((address, bolt)) => (address, Some(bolt.trim().to_owned())),
                None => (addresses, None),
            };
            Some(Peer {
                id: id.trim().parse().ok()?,
                address: address.trim().to_owned(),
                bolt_address: bolt,
            })
        };
        text.split(',')
            .map(|one| {
                peer(one).ok_or_else(|| {
                    format!(
                        "{one:?} is not a voter: write ID=HOST:PORT, or \
                         ID=HOST:PORT/BOLT_HOST:PORT, separated by commas"
                    )
                })
            })
            .collect::<Result<_, _>>()
            .map(Peers)
    }
}

/// What both modes need: who belongs together, and the private link between the servers.
#[derive(Debug, Clone, PartialEq, Default)]
pub(crate) struct AvailabilitySection {
    pub mode: Mode,
    pub cluster_id: String,
    /// Where the other servers reach this one, `IP:PORT`.
    pub listen: String,
    pub token_file: Option<PathBuf>,
    pub tls_cert_file: Option<PathBuf>,
    pub tls_key_file: Option<PathBuf>,
    pub tls_ca_file: Option<PathBuf>,
}

impl AvailabilitySection {
    pub fn fields(&mut self) -> [(&'static str, Field<'_>); 7] {
        [
            ("availability.mode", Field::Other(&mut self.mode)),
            ("availability.cluster_id", Field::Text(&mut self.cluster_id)),
            ("availability.listen", Field::Text(&mut self.listen)),
            ("availability.token_file", Field::File(&mut self.token_file)),
            (
                "availability.tls_cert_file",
                Field::File(&mut self.tls_cert_file),
            ),
            (
                "availability.tls_key_file",
                Field::File(&mut self.tls_key_file),
            ),
            (
                "availability.tls_ca_file",
                Field::File(&mut self.tls_ca_file),
            ),
        ]
    }

    pub fn token_file(&self) -> Result<PathBuf, String> {
        self.token_file
            .clone()
            .ok_or_else(|| missing("availability.token_file", self.mode))
    }

    pub fn tls(&self) -> Result<Option<TlsConfig>, String> {
        match (&self.tls_cert_file, &self.tls_key_file, &self.tls_ca_file) {
            (None, None, None) => Ok(None),
            (Some(cert), Some(key), Some(ca)) => Ok(Some(TlsConfig {
                cert: cert.clone(),
                key: key.clone(),
                ca: ca.clone(),
            })),
            _ => Err("availability.tls_cert_file, availability.tls_key_file and \
                      availability.tls_ca_file must be configured together"
                .into()),
        }
    }
}

pub(crate) fn missing(key: &str, mode: Mode) -> String {
    format!("availability.mode = {mode} needs {key}")
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct StandbySection {
    /// `primary` or `standby`.
    pub role: String,
    /// `HOST:PORT` of the other server.
    pub peer: String,
    pub retention_secs: u64,
    pub min_free: ByteSize,
    pub check_mib_per_sec: u64,
}

impl Default for StandbySection {
    fn default() -> Self {
        StandbySection {
            role: String::new(),
            peer: String::new(),
            retention_secs: 3600,
            min_free: ByteSize(10 << 30),
            check_mib_per_sec: 4,
        }
    }
}

impl StandbySection {
    pub fn fields(&mut self) -> [(&'static str, Field<'_>); 5] {
        [
            ("standby.role", Field::Text(&mut self.role)),
            ("standby.peer", Field::Text(&mut self.peer)),
            (
                "standby.retention_secs",
                Field::U64(&mut self.retention_secs),
            ),
            ("standby.min_free", Field::Size(&mut self.min_free)),
            (
                "standby.check_mib_per_sec",
                Field::U64(&mut self.check_mib_per_sec),
            ),
        ]
    }

    pub fn role(&self) -> Result<Role, String> {
        match self.role.as_str() {
            "primary" => Ok(Role::Primary),
            "standby" => Ok(Role::Standby),
            _ => Err("standby.role must be primary or standby".into()),
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct QuorumSection {
    pub node_id: NodeId,
    pub peers: Peers,
    /// The replication log is cut from half of this on, and writes wait at it.
    pub max_log: ByteSize,
    pub heartbeat_ms: u64,
    /// A voter that hears no leader for this long, up to twice, stands for election.
    pub election_timeout_ms: u64,
    /// How long a leader that stops waits for the next one.
    pub hand_over_ms: u64,
}

impl Default for QuorumSection {
    fn default() -> Self {
        QuorumSection {
            node_id: NodeId::default(),
            peers: Peers::default(),
            max_log: ByteSize(1 << 30),
            heartbeat_ms: 100,
            election_timeout_ms: 500,
            hand_over_ms: 3000,
        }
    }
}

impl QuorumSection {
    pub fn fields(&mut self) -> [(&'static str, Field<'_>); 6] {
        [
            ("quorum.node_id", Field::Other(&mut self.node_id)),
            ("quorum.peers", Field::Other(&mut self.peers)),
            ("quorum.max_log", Field::Size(&mut self.max_log)),
            ("quorum.heartbeat_ms", Field::U64(&mut self.heartbeat_ms)),
            (
                "quorum.election_timeout_ms",
                Field::U64(&mut self.election_timeout_ms),
            ),
            ("quorum.hand_over_ms", Field::U64(&mut self.hand_over_ms)),
        ]
    }
}

/// The file of `--cluster-config`.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ClusterFile {
    node_id: u64,
    cluster_id: String,
    listen: String,
    peers: Vec<Peer>,
    token_file: PathBuf,
    tls: Option<TlsConfig>,
    max_log_bytes: Option<u64>,
    heartbeat_ms: Option<u64>,
    election_timeout_ms: Option<u64>,
    hand_over_ms: Option<u64>,
}

/// The file of `--standby-config`.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct StandbyFile {
    role: Role,
    cluster_id: String,
    listen: Option<String>,
    peer: String,
    token_file: PathBuf,
    tls: Option<TlsConfig>,
    retention_secs: Option<u64>,
    min_free: Option<ByteSize>,
    check_mib_per_sec: Option<u64>,
}

/// What a file of `--cluster-config` or `--standby-config` says, as the keys of `config.rs`.
pub(crate) fn read_file(mode: Mode, path: &Path) -> Result<Vec<(&'static str, String)>, String> {
    let show = path.display();
    let bytes = bounded_read(path, 64 << 10).map_err(|e| format!("{show}: {e}"))?;
    let text = std::str::from_utf8(&bytes).map_err(|_| format!("{show} is not UTF-8"))?;
    let bad = |e: toml::de::Error| format!("{show}: {}", e.message());
    let mut found = vec![("availability.mode", mode.to_string())];
    let mut add = |key, value: Option<String>| found.extend(value.map(|value| (key, value)));
    let number = |value: Option<u64>| value.map(|value| value.to_string());
    let shown = |path: &Path| Some(path.display().to_string());
    let (cluster_id, listen, token_file, tls) = if mode == Mode::Quorum {
        let file: ClusterFile = toml::from_str(text).map_err(bad)?;
        add("quorum.node_id", Some(file.node_id.to_string()));
        add("quorum.peers", Some(Peers(file.peers).to_string()));
        add("quorum.max_log", number(file.max_log_bytes));
        add("quorum.heartbeat_ms", number(file.heartbeat_ms));
        add(
            "quorum.election_timeout_ms",
            number(file.election_timeout_ms),
        );
        add("quorum.hand_over_ms", number(file.hand_over_ms));
        (
            file.cluster_id,
            Some(file.listen),
            file.token_file,
            file.tls,
        )
    } else {
        let file: StandbyFile = toml::from_str(text).map_err(bad)?;
        let role = match file.role {
            Role::Primary => "primary",
            Role::Standby => "standby",
        };
        add("standby.role", Some(role.into()));
        add("standby.peer", Some(file.peer));
        add("standby.retention_secs", number(file.retention_secs));
        add(
            "standby.min_free",
            file.min_free.map(|size| size.0.to_string()),
        );
        add("standby.check_mib_per_sec", number(file.check_mib_per_sec));
        (file.cluster_id, file.listen, file.token_file, file.tls)
    };
    add("availability.cluster_id", Some(cluster_id));
    add("availability.listen", listen);
    add("availability.token_file", shown(&token_file));
    if let Some(tls) = tls {
        add("availability.tls_cert_file", shown(&tls.cert));
        add("availability.tls_key_file", shown(&tls.key));
        add("availability.tls_ca_file", shown(&tls.ca));
    }
    Ok(found)
}
