//! `brainwire status`: what this server is, whether it is healthy, who leads, how far behind the
//! others are, and the next step when something is wrong. The same command for every mode
//! (docs/availability.md). It reads and asks, and changes nothing.

use std::fmt::Write;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::path::Path;

use serde::Serialize;

use crate::availability::Mode;
use crate::cluster::{self, ClusterConfig, Sample};
use crate::config::{self, Config};
use crate::standby::{self, Role};

#[derive(Clone, Copy, PartialEq, Serialize)]
#[serde(rename_all = "lowercase")]
enum Health {
    Healthy,
    /// It serves, and something needs a hand before the next fault.
    Degraded,
    Down,
}

#[derive(Serialize)]
struct Problem {
    what: String,
    next: String,
}

/// One of the three voters.
#[derive(Serialize)]
struct Voter {
    id: u64,
    address: String,
    state: String,
    /// Operations it has not applied yet, of those the voters that answered know of.
    behind: Option<u64>,
}

/// A graph on the standby.
#[derive(Serialize)]
struct Copy {
    graph: String,
    state: String,
    behind: u64,
    /// The age of the copy.
    seconds: Option<f64>,
}

#[derive(Serialize)]
struct Report {
    mode: String,
    this: String,
    health: Health,
    /// Where queries go; `None` when nobody takes them, or nobody here can tell.
    leader: Option<String>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    voters: Vec<Voter>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    copies: Vec<Copy>,
    problems: Vec<Problem>,
}

impl Report {
    fn new(mode: Mode, this: String) -> Self {
        Report {
            mode: mode.to_string(),
            this,
            health: Health::Healthy,
            leader: None,
            voters: Vec::new(),
            copies: Vec::new(),
            problems: Vec::new(),
        }
    }

    fn problem(&mut self, health: Health, what: impl Into<String>, next: impl Into<String>) {
        if self.health != Health::Down {
            self.health = health;
        }
        self.problems.push(Problem {
            what: what.into(),
            next: next.into(),
        });
    }

    fn text(&self) -> String {
        let mut out = String::new();
        let health = match self.health {
            Health::Healthy => "healthy",
            Health::Degraded => "degraded: it serves, and needs a hand",
            Health::Down => "down",
        };
        let leader = self.leader.as_deref().unwrap_or("not known");
        for (name, value) in [
            ("mode", self.mode.as_str()),
            ("this server", &self.this),
            ("health", health),
            ("leader", leader),
        ] {
            let _ = writeln!(out, "{name:<12} {value}");
        }
        if !self.voters.is_empty() {
            let _ = writeln!(
                out,
                "\n{:<6} {:<16} {:>8}  ADDRESS",
                "VOTER", "STATE", "BEHIND"
            );
        }
        for voter in &self.voters {
            let behind = voter.behind.map_or("-".into(), |n| n.to_string());
            let (id, state, address) = (voter.id, &voter.state, &voter.address);
            let _ = writeln!(out, "{id:<6} {state:<16} {behind:>8}  {address}");
        }
        if !self.copies.is_empty() {
            let _ = writeln!(
                out,
                "\n{:<32} {:<10} {:>8} {:>10}",
                "GRAPH", "STATE", "BEHIND", "AGE"
            );
        }
        for copy in &self.copies {
            let age = copy
                .seconds
                .map_or("unknown".into(), |s| format!("{s:.1} s"));
            let (graph, state, behind) = (&copy.graph, &copy.state, copy.behind);
            let _ = writeln!(out, "{graph:<32} {state:<10} {behind:>8} {age:>10}");
        }
        for problem in &self.problems {
            let _ = writeln!(
                out,
                "\nproblem      {}\nnext         {}",
                problem.what, problem.next
            );
        }
        out
    }
}

pub(crate) fn run(
    file: Option<&Path>,
    mode_file: Option<(Mode, &Path)>,
    json: bool,
) -> Result<(), String> {
    let config = config::load_here(file, mode_file)?.config;
    let report = match config.availability.mode {
        Mode::Off => single(&config),
        Mode::Standby => pair(&config)?,
        Mode::Quorum => quorum(&config, &ClusterConfig::of(&config)?)?,
    };
    if json {
        let text = serde_json::to_string(&report).map_err(|e| e.to_string())?;
        println!("{text}");
    } else {
        print!("{}", report.text());
    }
    match report.health {
        Health::Healthy => Ok(()),
        Health::Degraded => Err("this server needs a hand".into()),
        Health::Down => Err("this server or its group is down".into()),
    }
}

/// Whether the Bolt port of this server answers on this machine.
fn answers(config: &Config, queries: bool) -> Result<(), String> {
    let mut at: SocketAddr = config
        .server
        .listen
        .parse()
        .map_err(|_| "server.listen is no address")?;
    if at.ip().is_unspecified() {
        at.set_ip(match at.ip() {
            IpAddr::V4(_) => Ipv4Addr::LOCALHOST.into(),
            IpAddr::V6(_) => Ipv6Addr::LOCALHOST.into(),
        });
    }
    // A login needs a credential of its own; without one, that the server answers is enough.
    let login =
        config.server.auth_file.is_none() || std::env::var_os("BRAINWIRE_BOLT_AUTH_FILE").is_some();
    let mode = if queries && login {
        crate::probe::Mode::Ready
    } else {
        crate::probe::Mode::Handshake
    };
    let mut proxies = config.server.proxy_protocol_from.iter();
    let proxied = proxies.any(|network| network.contains(at.ip()));
    crate::probe::run(&at.to_string(), mode, 3000, proxied).map_err(|e| format!("{at}: {e}"))
}

fn clients(report: &mut Report, config: &Config, queries: bool) {
    let Err(why) = answers(config, queries) else {
        return;
    };
    let tls = config.server.tls_cert_file.is_some()
        && std::env::var_os("BRAINWIRE_BOLT_TLS_CA_FILE").is_none();
    let next = if tls {
        "the server uses TLS: set BRAINWIRE_BOLT_TLS_CA_FILE and ask again"
    } else {
        "start it with `brainwire serve` and these settings; if it runs, read its log"
    };
    report.problem(
        Health::Down,
        format!("no answer for clients at {why}"),
        next,
    );
}

fn single(config: &Config) -> Report {
    let mut report = Report::new(Mode::Off, "a single server".into());
    clients(&mut report, config, true);
    if report.health == Health::Healthy {
        report.leader = Some("this server".into());
    }
    report
}

fn pair(config: &Config) -> Result<Report, String> {
    let role = config.standby.role()?;
    let peer = &config.standby.peer;
    let view = standby::view(&config.server.data_dir)?;
    let named = if role == Role::Primary {
        "primary"
    } else {
        "standby"
    };
    let mut report = Report::new(
        Mode::Standby,
        format!("the {named} of {:?}", config.availability.cluster_id),
    );
    if let Some(epoch) = view.replaced_at {
        report.problem(
            Health::Down,
            format!("the other server was promoted (epoch {epoch}) and took the place of this one"),
            "keep this data directory to look at, and start this server as the standby with an \
             empty one: BRAINWIRE_STANDBY_ROLE=standby",
        );
        return Ok(report);
    }
    if let Some(held) = view.role.filter(|held| *held != role) {
        let (held, next) = match held {
            Role::Primary => (
                "primary",
                "set BRAINWIRE_STANDBY_ROLE=primary: it was promoted",
            ),
            Role::Standby => (
                "standby",
                "set BRAINWIRE_STANDBY_ROLE=standby, or make it the primary with `brainwire \
                 standby promote`",
            ),
        };
        report.problem(
            Health::Down,
            format!("its data directory is the {held}'s and its settings say {named}"),
            next,
        );
        return Ok(report);
    }
    clients(&mut report, config, role == Role::Primary);
    report.leader = Some(match role {
        Role::Primary if report.health == Health::Healthy => "this server".into(),
        Role::Primary => return Ok(report),
        Role::Standby => format!("the primary, {peer}"),
    });
    let Some(status) = view.fresh else {
        if report.health == Health::Healthy {
            report.problem(
                Health::Down,
                "the server that runs here says nothing of a pair",
                "start it with these settings",
            );
        }
        return Ok(report);
    };
    let now = standby::now_ms();
    for (graph, copy) in &status.graphs {
        report.copies.push(Copy {
            graph: graph.clone(),
            state: copy.state.clone(),
            behind: copy.behind(),
            seconds: copy.lag_seconds(now),
        });
        if let Some(why) = copy.stale.as_ref().or(copy.error.as_ref()) {
            let what = format!("the copy of graph {graph} does not advance: {why}");
            let next = "it is tried again by itself; if this stays, read the logs of both servers";
            report.problem(Health::Degraded, what, next);
        }
    }
    if !status.connected {
        let why = status.error.unwrap_or_else(|| "it did not call yet".into());
        let (what, next) = match role {
            Role::Primary => (
                format!("the standby does not follow: {why}"),
                "see whether the standby at the other side runs and reaches this server: \
                 `brainwire status` there says more"
                    .to_owned(),
            ),
            Role::Standby => (
                format!("the primary does not answer: {why}"),
                format!(
                    "bring {peer} back. If it is lost: keep it off, stop this server, run \
                     `brainwire standby promote`, set BRAINWIRE_STANDBY_ROLE=primary, start it \
                     and send the clients here"
                ),
            ),
        };
        report.problem(Health::Degraded, what, next);
    }
    Ok(report)
}

fn quorum(config: &Config, cluster: &ClusterConfig) -> Result<Report, String> {
    let own = cluster.node_id;
    let samples: Vec<_> = cluster::sample(cluster)?
        .into_iter()
        .map(|(id, _, sample)| (id, sample))
        .collect();
    let provisioned = cluster::provisioned(&config.server.data_dir);
    let mut report = quorum_report(cluster, provisioned, &samples);
    let ours = samples.iter().find(|(id, _)| *id == own);
    if matches!(ours, Some((_, Sample::Status(status))) if status.running) {
        // One of three: the others go on without it.
        if let Err(why) = answers(config, false) {
            let what = format!("no answer for clients at {why}");
            report.problem(Health::Degraded, what, "read the log of this server");
        }
    }
    Ok(report)
}

fn quorum_report(cluster: &ClusterConfig, provisioned: bool, samples: &[(u64, Sample)]) -> Report {
    let own = cluster.node_id;
    let of = |sample: &'_ Sample| match sample {
        Sample::Status(status) if status.running => Some(status.clone()),
        _ => None,
    };
    let running: Vec<_> = samples
        .iter()
        .filter_map(|(id, sample)| Some((*id, of(sample)?)))
        .collect();
    // One that was cut off may still believe that it leads, in an earlier term.
    let leader = running
        .iter()
        .filter(|(_, status)| status.state == "Leader")
        .max_by_key(|(_, status)| status.current_term)
        .map(|(id, _)| *id);
    let followed = running.iter().filter(|(_, s)| s.leader == leader).count();
    let leader = leader.filter(|_| followed >= 2);
    let newest = running.iter().filter_map(|(_, s)| s.committed_index).max();

    let mut report = Report::new(
        Mode::Quorum,
        format!("voter {own} of {:?}", cluster.cluster_id),
    );
    report.leader = leader.map(|id| match id == own {
        true => format!("this server, voter {id}"),
        false => format!("voter {id}"),
    });
    for (id, sample) in samples {
        let peer = cluster.peers.iter().find(|peer| peer.id == *id);
        let status = of(sample);
        let state = match (sample, &status) {
            (_, Some(status)) if status.membership.is_empty() => "not initialized".into(),
            (_, Some(status)) => status.state.to_lowercase(),
            (Sample::Status(_), None) => "stopped".into(),
            (Sample::Invalid, _) => "another cluster".into(),
            (Sample::Unavailable, _) => "no answer".into(),
        };
        let applied = status.map(|status| status.last_applied.unwrap_or(0));
        report.voters.push(Voter {
            id: *id,
            address: peer.map(|peer| peer.address.clone()).unwrap_or_default(),
            state,
            behind: applied.map(|applied| newest.unwrap_or(0).saturating_sub(applied)),
        });
    }

    if !running.is_empty() && running.iter().all(|(_, s)| s.membership.is_empty()) {
        let missing: Vec<_> = samples
            .iter()
            .filter(|(id, _)| running.iter().all(|(up, _)| up != id))
            .map(|(id, _)| id.to_string())
            .collect();
        let next = if missing.is_empty() {
            "run `brainwire cluster init --schemas FILE` once, on one voter".to_owned()
        } else {
            format!(
                "start voter {} (`brainwire cluster provision` once on its empty data directory, \
                 then `brainwire serve`), then run `brainwire cluster init --schemas FILE` once",
                missing.join(" and ")
            )
        };
        report.problem(Health::Down, "the cluster was never initialized", next);
        return report;
    }
    // The faults of single voters matter as much as what is left without them.
    let harm = if leader.is_some() {
        Health::Degraded
    } else {
        Health::Down
    };
    for (id, sample) in samples {
        let here = if *id == own { " (this server)" } else { "" };
        match sample {
            Sample::Unavailable if *id == own && !provisioned => report.problem(
                harm,
                format!("voter {id}{here} has no data"),
                "if this voter lost its disk, run `brainwire cluster replace` here, then \
                 `brainwire serve`. Only for a new cluster: `brainwire cluster provision`",
            ),
            Sample::Unavailable => report.problem(
                harm,
                format!("voter {id}{here} does not answer"),
                format!(
                    "start voter {id}, or see whether its address is reached from here. If its \
                     disk is lost: `brainwire cluster replace` there, on an empty data directory"
                ),
            ),
            Sample::Invalid => report.problem(
                harm,
                format!("voter {id}{here} answers as something else"),
                "give all voters the same cluster_id and peers, and each its own node_id",
            ),
            Sample::Status(status) if !status.running => {
                let issue = status.running_issue.as_deref().unwrap_or("stopped");
                report.problem(
                    harm,
                    format!("voter {id}{here} stopped taking part: {issue}"),
                    format!(
                        "read its log and restart voter {id}; if that repeats, empty its data \
                         directory and run `brainwire cluster replace` there"
                    ),
                );
            }
            Sample::Status(status) if leader.is_some() && status.leader != leader => report
                .problem(
                    harm,
                    format!("voter {id}{here} does not follow the leader"),
                    "ask again in a few seconds. If it stays so, see whether the voters reach \
                     each other",
                ),
            Sample::Status(status) if status.log_bytes >= status.max_log_bytes / 10 * 8 => {
                report.problem(
                    harm,
                    format!("the replication log of voter {id}{here} is nearly full"),
                    "bring back the voter that is away or behind, or raise BRAINWIRE_QUORUM_MAX_LOG \
                     on all voters",
                );
            }
            Sample::Status(_) => {}
        }
    }
    if leader.is_none() {
        let next = if running.len() < 2 {
            "two of the three voters must run: start one more"
        } else {
            "an election takes a few seconds: ask again. If it stays so, see whether the voters \
             reach each other"
        };
        report.problem(Health::Down, "no voter leads: no reads and no writes", next);
    }
    report
}

#[cfg(test)]
mod tests {
    use super::*;
    use brainwire_replication::network::ClusterStatus;

    fn cluster() -> ClusterConfig {
        ClusterConfig {
            node_id: 1,
            cluster_id: "test".into(),
            listen: "127.0.0.1:19001".into(),
            peers: "1=a:1,2=b:1,3=c:1"
                .parse::<crate::availability::Peers>()
                .unwrap()
                .0,
            token_file: "unused".into(),
            tls: None,
            max_log_bytes: 1 << 30,
            heartbeat_ms: 100,
            election_timeout_ms: 500,
            hand_over_ms: 3000,
        }
    }

    fn voter(id: u64, leader: Option<u64>, applied: u64) -> (u64, Sample) {
        let state = if leader == Some(id) {
            "Leader"
        } else {
            "Follower"
        };
        let status = ClusterStatus {
            cluster_id: "test".into(),
            node_id: id,
            state: state.into(),
            current_term: 3,
            leader,
            last_log_index: Some(applied),
            last_applied: Some(applied),
            committed_index: Some(applied),
            membership: vec![1, 2, 3],
            log_bytes: 0,
            max_log_bytes: 1 << 30,
            log_remaining_bytes: 1 << 30,
            running: true,
            running_issue: None,
            purged_index: None,
        };
        (id, Sample::Status(Box::new(status)))
    }

    fn change(mut voter: (u64, Sample), edit: impl Fn(&mut ClusterStatus)) -> (u64, Sample) {
        if let Sample::Status(status) = &mut voter.1 {
            edit(status);
        }
        voter
    }

    #[test]
    fn three_voters_that_agree_are_healthy_and_a_late_one_is_told() {
        let samples = [
            voter(1, Some(2), 90),
            voter(2, Some(2), 100),
            voter(3, Some(2), 100),
        ];
        let report = quorum_report(&cluster(), true, &samples);
        assert!(report.health == Health::Healthy && report.problems.is_empty());
        assert_eq!(report.leader.as_deref(), Some("voter 2"));
        assert_eq!(report.voters[0].behind, Some(10));
        assert!(report.text().contains("voter 1 of \"test\""));
    }

    #[test]
    fn each_fault_has_its_next_step() {
        let gone = |id| (id, Sample::Unavailable);
        let up = |id, leader| voter(id, leader, 5);
        let fresh = |id| {
            change(up(id, None), |s| {
                s.membership.clear();
                (s.last_applied, s.committed_index) = (None, None);
            })
        };
        let broken = |id| {
            change(up(id, Some(1)), |s| {
                (s.running, s.running_issue) = (false, Some("storage_error".into()));
            })
        };
        let full = |id| change(up(id, Some(1)), |s| s.log_bytes = s.max_log_bytes);
        let old_leader = change(up(3, Some(3)), |s| s.current_term = 2);
        use Health::{Degraded, Down};
        for (samples, provisioned, health, next) in [
            (
                [up(1, Some(1)), up(2, Some(1)), gone(3)],
                true,
                Degraded,
                "start voter 3",
            ),
            (
                [gone(1), up(2, Some(2)), up(3, Some(2))],
                false,
                Degraded,
                "cluster replace",
            ),
            (
                [up(1, Some(1)), up(2, Some(1)), broken(3)],
                true,
                Degraded,
                "restart voter 3",
            ),
            (
                [full(1), up(2, Some(1)), up(3, Some(1))],
                true,
                Degraded,
                "MAX_LOG",
            ),
            (
                [up(1, Some(1)), up(2, Some(1)), (3, Sample::Invalid)],
                true,
                Degraded,
                "cluster_id",
            ),
            // It leads nobody: that is no leader.
            (
                [up(1, Some(1)), gone(2), gone(3)],
                true,
                Down,
                "start one more",
            ),
            (
                [up(1, None), up(2, None), up(3, None)],
                true,
                Down,
                "ask again",
            ),
            (
                [fresh(1), fresh(2), fresh(3)],
                true,
                Down,
                "run `brainwire cluster init",
            ),
            (
                [fresh(1), gone(2), gone(3)],
                true,
                Down,
                "start voter 2 and 3",
            ),
        ] {
            let report = quorum_report(&cluster(), provisioned, &samples);
            assert!(report.health == health, "{}", report.text());
            assert!(
                report.problems.iter().any(|p| p.next.contains(next)),
                "{}",
                report.text()
            );
        }
        let split = [up(1, Some(1)), up(2, Some(1)), old_leader];
        let report = quorum_report(&cluster(), true, &split);
        assert_eq!(report.leader.as_deref(), Some("this server, voter 1"));
        assert!(report.health == Degraded && report.problems.len() == 1);
    }
}
