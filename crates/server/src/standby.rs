//! `serve --standby-config`: a second server that keeps a copy of every stored graph close behind
//! this one (experimental, docs/standby.md). Off unless `availability.mode` is `standby`.

mod copy;
mod definitions;
mod primary;
mod promote;

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime};

use brainwire_replication::link::LinkSettings;
use brainwire_replication::network::TlsFiles;
use brainwire_store::standby::Place;
use serde::{Deserialize, Serialize};

use crate::availability::{self, Mode};
use crate::cluster::TlsConfig;
use crate::config::Config;
use crate::size::ByteSize;

pub(crate) use copy::Standby;
pub(crate) use primary::{prepare, stop_or_replaced, Primary};
pub(crate) use promote::promote;

pub(crate) const RELEASE: &str = env!("CARGO_PKG_VERSION");
/// Which side of which pair a data directory belongs to.
const MARKER: &str = ".brainwire-standby.json";
/// Begins the directory name of a copy that is still arriving.
pub(crate) const ARRIVING: &str = ".arriving-";
/// Checkpoints on their way to the standby: hard links, cleaned at each start.
pub(crate) const SEEDS_DIR: &str = ".standby-seeds";
const STATUS: &str = ".standby-status.json";
const STATUS_EVERY: Duration = Duration::from_secs(2);
/// A status older than this was left by a server that does not run any more.
const RUNNING_MS: u64 = 10_000;
/// A new pair begins here; each promotion adds one (promote.rs).
const FIRST_EPOCH: u64 = 1;
/// How often the primary asks the other server whether it was promoted.
const FENCE_EVERY: Duration = Duration::from_secs(5);
/// Log records in one answer, and rows in one content check.
const PAGE: usize = 4 << 20;
/// A commit larger than this does not go over the link: the graph is copied again.
const MAX_RECORD: u64 = 256 << 20;
const MAX_ASK: usize = 4 << 20;
const MAX_ANSWER: usize = 64 << 20;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub(crate) enum Role {
    Primary,
    Standby,
}

/// The settings of `availability.mode = standby`, checked.
#[derive(Clone)]
pub(crate) struct StandbyConfig {
    pub role: Role,
    pub cluster_id: String,
    /// Where the primary waits for the standby; only the primary has one.
    pub listen: Option<std::net::SocketAddr>,
    /// `host:port` of the other server. The standby calls it; its certificate must name the host.
    pub peer: String,
    pub token_file: PathBuf,
    pub tls: Option<TlsConfig>,
    /// The primary keeps log files this long for a standby that is away,
    pub retention_secs: u64,
    /// but gives them up while the volume has less free space than this.
    pub min_free: ByteSize,
    /// How fast the standby compares the content of both sides; 0 is never.
    pub check_mib_per_sec: u32,
}

impl StandbyConfig {
    pub(crate) fn of(config: &Config) -> Result<Self, String> {
        let (shared, own) = (&config.availability, &config.standby);
        if shared.mode != Mode::Standby {
            return Err("this server is not one of a primary and a standby: set \
                 BRAINWIRE_AVAILABILITY_MODE=standby and the BRAINWIRE_STANDBY_* settings, or \
                 name a file with --standby-config"
                .into());
        }
        let role = own.role()?;
        for (key, unset) in [
            ("availability.cluster_id", shared.cluster_id.is_empty()),
            (
                "availability.listen (on the primary)",
                role == Role::Primary && shared.listen.is_empty(),
            ),
            ("standby.peer", own.peer.is_empty()),
        ] {
            if unset {
                return Err(availability::missing(key, shared.mode));
            }
        }
        // A standby listens once it was promoted: until then its address is only checked.
        let listen = match shared.listen.as_str() {
            "" => None,
            at => Some(
                at.parse()
                    .map_err(|_| "availability.listen must be IP:PORT")?,
            ),
        };
        if own.retention_secs == 0 || own.check_mib_per_sec > 1024 {
            return Err(
                "standby.retention_secs must be above 0 and standby.check_mib_per_sec at most 1024"
                    .into(),
            );
        }
        Ok(Self {
            role,
            cluster_id: shared.cluster_id.clone(),
            listen: listen.filter(|_| role == Role::Primary),
            peer: own.peer.clone(),
            token_file: shared.token_file()?,
            tls: shared.tls()?,
            retention_secs: own.retention_secs,
            min_free: own.min_free,
            check_mib_per_sec: own.check_mib_per_sec as u32,
        })
    }

    /// The same, and that the secrets its settings name can be used.
    pub(crate) fn ready(config: &Config) -> Result<Self, String> {
        let pair = Self::of(config)?;
        pair.link(FIRST_EPOCH)?;
        Ok(pair)
    }

    fn link(&self, epoch: u64) -> Result<LinkSettings, String> {
        let tls = self.tls.as_ref().map(|tls| TlsFiles {
            cert: tls.cert.clone(),
            key: tls.key.clone(),
            ca: tls.ca.clone(),
        });
        let id = self.cluster_id.clone();
        LinkSettings::load(id, &self.peer, &self.token_file, tls.as_ref(), epoch)
            .map_err(|e| format!("standby configuration: {e}"))
    }
}

#[derive(PartialEq, Serialize, Deserialize)]
pub(crate) struct Marker {
    version: u8,
    role: Role,
    cluster_id: String,
    epoch: u64,
    /// Made with the primary's data directory. A standby keeps to the first one it met, so an
    /// empty disk under the primary's name takes no copy away.
    instance: Option<String>,
    /// On a primary: the later epoch its standby was seen at. It serves no more.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    fenced: Option<u64>,
}

impl Marker {
    fn refuse_fenced(&self, data_dir: &Path) -> Result<(), String> {
        let Some(epoch) = self.fenced else {
            return Ok(());
        };
        Err(format!(
            "{} was replaced: its standby was promoted (epoch {epoch}, this one is at {}). Do not \
             write here: keep the directory to look at, and start this server as the standby \
             with an empty one",
            data_dir.display(),
            self.epoch
        ))
    }
}

fn read_marker(data_dir: &Path) -> Result<Option<Marker>, String> {
    let path = data_dir.join(MARKER);
    let text = match std::fs::read(&path) {
        Ok(text) => text,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(format!("cannot read {}: {e}", path.display())),
    };
    let marker: Marker = serde_json::from_slice(&text)
        .map_err(|_| format!("{} is damaged or of a newer release", path.display()))?;
    if marker.version != 1 {
        return Err(format!("{} is of a newer release", path.display()));
    }
    Ok(Some(marker))
}

/// Held on a data directory by the server of a pair that uses it, and by a promotion.
fn hold(data_dir: &Path) -> Result<std::fs::File, String> {
    let show = data_dir.display();
    std::fs::create_dir_all(data_dir).map_err(|e| format!("cannot create {show}: {e}"))?;
    let file = std::fs::File::open(data_dir).map_err(|e| format!("cannot open {show}: {e}"))?;
    // A program that another thread starts holds a copy of the lock for an instant.
    for _ in 0..200 {
        if file.try_lock().is_ok() {
            return Ok(file);
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    Err(format!(
        "{show} is in use: stop the server that runs on it first"
    ))
}

fn write_marker(data_dir: &Path, marker: &Marker) -> Result<(), String> {
    let text = serde_json::to_vec_pretty(marker).map_err(|e| e.to_string())?;
    replace(&data_dir.join(MARKER), &text, true)
}

fn replace(path: &Path, text: &[u8], durable: bool) -> Result<(), String> {
    let partial = path.with_extension("tmp");
    let write = || {
        let mut file = std::fs::File::create(&partial)?;
        std::io::Write::write_all(&mut file, text)?;
        if durable {
            file.sync_all()?;
        }
        std::fs::rename(&partial, path)?;
        if durable {
            std::fs::File::open(path.parent().unwrap_or(Path::new(".")))?.sync_all()?;
        }
        Ok(())
    };
    write().map_err(|e: std::io::Error| format!("cannot write {}: {e}", path.display()))
}

/// The marker of `data_dir` for this start, made at the first one.
fn claim_directory(data_dir: &Path, config: &StandbyConfig) -> Result<Marker, String> {
    if let Some(marker) = read_marker(data_dir)? {
        if marker.role != config.role || marker.cluster_id != config.cluster_id {
            return Err(format!(
                "{} is the {:?} of cluster {:?}, not the {:?} of {:?}. Only `brainwire standby \
                 promote` makes a standby the primary; a primary becomes a standby with an empty \
                 directory",
                data_dir.display(),
                marker.role,
                marker.cluster_id,
                config.role,
                config.cluster_id
            ));
        }
        marker.refuse_fenced(data_dir)?;
        return Ok(marker);
    }
    let own = || Ok::<_, String>(!stored(data_dir)?.is_empty() || definitions::any(data_dir)?);
    if config.role == Role::Standby && own()? {
        return Err(format!(
            "{} has graphs of its own: a standby starts with an empty directory",
            data_dir.display()
        ));
    }
    let instance = (config.role == Role::Primary).then(|| uuid::Uuid::new_v4().to_string());
    let marker = Marker {
        version: 1,
        role: config.role,
        cluster_id: config.cluster_id.clone(),
        epoch: FIRST_EPOCH,
        instance,
        fenced: None,
    };
    write_marker(data_dir, &marker)?;
    Ok(marker)
}

/// A standby's directory holds copies: opening one as a database ends its following.
pub(crate) fn refuse_standby_directory(data_dir: &Path) -> Result<(), String> {
    match read_marker(data_dir)? {
        Some(marker) if marker.role == Role::Standby => Err(format!(
            "{} belongs to a standby; use it with availability.mode = standby (serve \
             --standby-config) only, or promote it",
            data_dir.display()
        )),
        Some(marker) => marker.refuse_fenced(data_dir),
        None => Ok(()),
    }
}

/// Names under `data_dir` that are a graph, or may be one.
fn stored(data_dir: &Path) -> Result<Vec<String>, String> {
    let list = || -> std::io::Result<Vec<String>> {
        let mut names = Vec::new();
        for entry in std::fs::read_dir(data_dir)? {
            let entry = entry?;
            let name = entry.file_name().to_string_lossy().into_owned();
            if crate::databases::valid_name(&name) && entry.file_type()?.is_dir() {
                names.push(name);
            }
        }
        Ok(names)
    };
    list().map_err(|e| format!("cannot list {}: {e}", data_dir.display()))
}

/// What the standby asks.
#[derive(Serialize, Deserialize)]
enum Ask {
    /// What changed since the last answer on this connection; waits a second for something to.
    Watch,
    Pull {
        graph: String,
        identity: String,
        after: u64,
    },
    Seed {
        graph: String,
    },
    Check {
        graph: String,
        from: Place,
    },
    /// The definitions of virtual graphs, unless they are those of this digest.
    Definitions {
        have: String,
    },
}

#[derive(Serialize, Deserialize)]
enum Answer {
    Graphs {
        instance: String,
        /// These are all; a graph that is not here is gone.
        complete: bool,
        /// Identity and last sequence; without them the graph cannot be read now.
        changed: BTreeMap<String, Option<(String, u64)>>,
        gone: Vec<String>,
    },
    /// Followed by the records.
    Page {
        identity: String,
        families: BTreeMap<u32, String>,
        latest: u64,
        sizes: Vec<u64>,
    },
    /// Followed by the files, then `Digests`.
    Seed {
        identity: String,
        files: Vec<(String, u64)>,
    },
    Digests(BTreeMap<String, String>),
    Checked {
        sequence: u64,
        next: Option<Place>,
        rows: u64,
        bytes: u64,
        hash: String,
    },
    Definitions(definitions::Definitions),
    SeedAgain(String),
    /// Not now: ask again.
    Unavailable(String),
}

pub(crate) fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as u64)
}

/// What the running server last wrote for `brainwire standby status`.
#[derive(Clone, Default, Serialize, Deserialize)]
pub(crate) struct Status {
    pub role: Option<Role>,
    pub release: String,
    pub written_ms: u64,
    pub connected: bool,
    pub peer_release: String,
    /// When the other side last answered (on the standby) or asked (on the primary).
    pub contact_ms: Option<u64>,
    /// Why there is no connection.
    pub error: Option<String>,
    pub graphs: BTreeMap<String, GraphStatus>,
    pub seeds: u64,
    pub checked_bytes: u64,
    pub mismatches: u64,
    #[serde(default)]
    pub epoch: u64,
    /// Definitions of virtual graphs that the primary did not send, and why.
    #[serde(default)]
    pub left_out: BTreeMap<String, String>,
    /// SHA-256 of the primary's access policy file; empty without one. None until it was told.
    #[serde(default)]
    pub policy: Option<String>,
}

#[derive(Clone, Default, Serialize, Deserialize)]
pub(crate) struct GraphStatus {
    pub state: String,
    pub sequence: u64,
    pub latest: u64,
    /// The copy has every commit that the primary had made by then, on this server's clock.
    pub holds_until_ms: Option<u64>,
    /// Why a whole new copy is needed: the present one stays at an earlier moment.
    #[serde(default)]
    pub stale: Option<String>,
    pub error: Option<String>,
}

impl GraphStatus {
    pub(crate) fn lag_seconds(&self, now: u64) -> Option<f64> {
        Some(now.saturating_sub(self.holds_until_ms?) as f64 / 1e3)
    }

    pub(crate) fn behind(&self) -> u64 {
        self.latest.saturating_sub(self.sequence)
    }
}

fn write_status(data_dir: &Path, status: &Status) {
    let text = serde_json::to_vec(status).unwrap_or_default();
    if let Err(e) = replace(&data_dir.join(STATUS), &text, false) {
        eprintln!("warning: standby: {e}");
    }
}

fn read_status(data_dir: &Path) -> Option<Status> {
    serde_json::from_slice(&std::fs::read(data_dir.join(STATUS)).ok()?).ok()
}

/// What `brainwire status` needs to know of a data directory.
pub(crate) struct View {
    pub role: Option<Role>,
    /// The epoch of the server that took this one's place.
    pub replaced_at: Option<u64>,
    /// What a server that runs now says.
    pub fresh: Option<Status>,
}

pub(crate) fn view(data_dir: &Path) -> Result<View, String> {
    let marker = read_marker(data_dir)?;
    let recent = |s: &Status| now_ms().saturating_sub(s.written_ms) <= RUNNING_MS;
    Ok(View {
        role: marker.as_ref().map(|marker| marker.role),
        replaced_at: marker.and_then(|marker| marker.fenced),
        fresh: read_status(data_dir).filter(recent),
    })
}

/// `brainwire standby status`. Fails when the server is not running or has no connection, so a
/// script can tell.
pub(crate) fn print_status(data_dir: &Path, json: bool) -> Result<(), String> {
    let status = read_status(data_dir).ok_or_else(|| {
        format!(
            "no standby status in {}: no server ran there with availability.mode = standby \
             (--standby-config)",
            data_dir.display()
        )
    })?;
    let now = now_ms();
    if json {
        println!(
            "{}",
            serde_json::to_string(&status).map_err(|e| e.to_string())?
        );
    } else {
        print!("{}", describe(&status, now));
    }
    let age = now.saturating_sub(status.written_ms) / 1000;
    if age > 10 {
        return Err(format!(
            "the server last wrote this {age} s ago: it is not running"
        ));
    }
    if !status.connected {
        let why = status.error.unwrap_or_else(|| "it did not call yet".into());
        return Err(format!("not connected to the other side: {why}"));
    }
    Ok(())
}

fn describe(status: &Status, now: u64) -> String {
    use std::fmt::Write;
    let ago = |ms: u64| format!("{:.1} s ago", now.saturating_sub(ms) as f64 / 1e3);
    let mut out = String::new();
    let role = match status.role {
        Some(Role::Primary) => "primary",
        _ => "standby",
    };
    let _ = writeln!(
        out,
        "{role} {} at epoch {}, other side {}, last contact {}",
        status.release,
        status.epoch,
        if status.peer_release.is_empty() {
            "unknown"
        } else {
            &status.peer_release
        },
        status.contact_ms.map_or("never".into(), ago),
    );
    if status.role == Some(Role::Primary) {
        return out;
    }
    let _ = writeln!(
        out,
        "copies made {}, compared {} MiB, differences found {}",
        status.seeds,
        status.checked_bytes >> 20,
        status.mismatches
    );
    let _ = writeln!(
        out,
        "{:<32} {:<10} {:>12} {:>10}",
        "GRAPH", "STATE", "OPERATIONS", "LAG"
    );
    for (name, graph) in &status.graphs {
        let lag = graph
            .lag_seconds(now)
            .map_or("unknown".into(), |s| format!("{s:.1} s"));
        let _ = write!(
            out,
            "{name:<32} {:<10} {:>12} {lag:>10}",
            graph.state,
            graph.behind()
        );
        let _ = writeln!(
            out,
            "{}",
            graph
                .error
                .as_ref()
                .map_or(String::new(), |e| format!("  {e}"))
        );
    }
    for (name, why) in &status.left_out {
        let _ = writeln!(out, "virtual graph definition {name} is not copied: {why}");
    }
    out
}

/// Either side of the link, for the metrics.
#[derive(Clone)]
pub(crate) enum Side {
    Primary(std::sync::Arc<Primary>),
    Standby(std::sync::Weak<copy::Shared>),
}

impl Side {
    pub(crate) fn status(&self) -> Option<Status> {
        match self {
            Side::Primary(primary) => Some(primary.status()),
            Side::Standby(shared) => Some(shared.upgrade()?.status()),
        }
    }
}

#[cfg(test)]
#[path = "standby/tests.rs"]
mod tests;
