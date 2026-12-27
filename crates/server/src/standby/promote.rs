//! `brainwire standby promote`: this copy becomes the primary. The rewritten marker is the only
//! change, one rename, so a stop at any moment leaves a standby or a promoted server for all
//! graphs alike. The next `serve` then opens each graph as a database, which ends its following,
//! and goes on with those that are left if it is stopped in between.

use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::sync::Mutex;

use brainwire_replication::link::LinkError;
use brainwire_replication::network::TransportError;
use brainwire_store::standby::{Follower, StandbyError};
use brainwire_virtual::{catalog, mapping::SourceSpec};

use super::*;

/// Graphs opened at once to see that they open.
const OPENS: usize = 8;

pub(crate) fn promote(config: &Config, pair: &StandbyConfig, force: bool) -> Result<(), String> {
    let data_dir = &config.server.data_dir;
    let show = data_dir.display();
    let marker = read_marker(data_dir)?.ok_or(format!(
        "{show} belongs to no pair of a primary and a standby"
    ))?;
    if marker.cluster_id != pair.cluster_id {
        let (here, asked) = (&marker.cluster_id, &pair.cluster_id);
        return Err(format!("{show} is of cluster {here:?}, not {asked:?}"));
    }
    let start = "Next: start this server with a standby configuration of role = \"primary\" \
                 (BRAINWIRE_STANDBY_ROLE=primary), then send the clients here";
    let unfenced = marker.role == Role::Primary && marker.fenced.is_none();
    if unfenced && !force {
        let epoch = marker.epoch;
        println!(
            "{show} is the primary already, at epoch {epoch}: nothing was changed. {start}.\n\
             If another directory of this pair was ever promoted, run this again with --force: a \
             primary that never met the promoted server does not know it, and that one fences \
             this directory when it is started, and the commits made here are lost. --force \
             raises the epoch above whatever the other directory holds"
        );
        return Ok(());
    }
    if marker.role == Role::Standby && marker.instance.is_none() {
        return Err(format!(
            "{show} never met its primary: there is nothing to promote"
        ));
    }
    let _held = hold(data_dir)?;
    if read_marker(data_dir)?.as_ref() != Some(&marker) {
        return Err(format!("{show} was changed meanwhile: look again"));
    }
    // What this server needs beside the copies: the files that its configuration names.
    crate::credentials::Credentials::load(config)?;

    let mut problems = Vec::new();
    let mut closed = Vec::new();
    if marker.role == Role::Standby {
        closed = copies(config, &mut problems)?;
    }
    if let Some(why) = answers(pair, marker.epoch)? {
        problems.push(format!(
            "the primary at {} still answers ({why}): stop it first",
            pair.peer
        ));
    }
    let left_behind = match marker.role {
        Role::Primary if unfenced => {
            "THE OTHER DIRECTORY OF THIS PAIR HAS TO BE OFF, and stay off: this one takes its \
             place at a later epoch, and commits made there are lost"
        }
        Role::Standby => {
            "THE OLD PRIMARY HAS TO BE OFF, and stay off: nothing here can stop it. Commits that it \
             made after the positions above are lost, also those its clients were told of"
        }
        Role::Primary => {
            "This directory was replaced by a promoted standby. THE PROMOTED SERVER HAS TO BE OFF, \
             and stay off. Commits made there are lost"
        }
    };
    println!("{left_behind}.");
    if !problems.is_empty() {
        println!("Problems:");
        for problem in &problems {
            println!("  - {problem}");
        }
        if !force {
            return Err("not promoted, nothing was changed; --force promotes all the same".into());
        }
    }
    let epoch = next_epoch(&marker, unfenced)?;
    // Before the one rename: a stop in between leaves a standby, which copies these again.
    for name in &closed {
        Follower::close(&data_dir.join(name)).map_err(|e| format!("graph {name}: {e}"))?;
    }
    let promoted = Marker {
        role: Role::Primary,
        epoch,
        instance: Some(uuid::Uuid::new_v4().to_string()),
        fenced: None,
        ..marker
    };
    write_marker(data_dir, &promoted)?;
    println!("Promoted: {show} is the primary, at epoch {epoch}. {start}.");
    Ok(())
}

/// The epoch of a promotion. An unfenced primary never saw the other directory, which may hold any
/// epoch: the time in seconds is above what ordinary promotions reach, and the next one adds 1.
fn next_epoch(marker: &Marker, unfenced: bool) -> Result<u64, String> {
    let above = marker.epoch.max(marker.fenced.unwrap_or(0));
    let next = above
        .checked_add(1)
        .ok_or("the epoch cannot be raised any more")?;
    Ok(if unfenced {
        next.max(now_ms() / 1000)
    } else {
        next
    })
}

/// How the other server answers, if it does. Anything but silence counts: one that turns this
/// server away is running, too.
fn answers(pair: &StandbyConfig, epoch: u64) -> Result<Option<String>, String> {
    let link = pair.link(epoch)?;
    let wait = Duration::from_secs(3);
    let mut runtime = tokio::runtime::Builder::new_current_thread();
    let runtime = runtime.enable_all().build().map_err(|e| e.to_string())?;
    runtime.block_on(async {
        for tried in 0..3 {
            if tried > 0 {
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
            let call = link.call(RELEASE);
            match tokio::time::timeout(wait, call).await {
                Ok(Ok(connection)) => return Ok(Some(format!("release {}", connection.release))),
                Err(_)
                | Ok(Err(LinkError::Transport(
                    TransportError::Unreachable | TransportError::Timeout,
                ))) => {}
                Ok(Err(e)) => return Ok(Some(e.to_string())),
            }
        }
        // Too busy to answer, or hanging: the machine is there.
        let port = tokio::time::timeout(wait, tokio::net::TcpStream::connect(&pair.peer)).await;
        Ok(matches!(port, Ok(Ok(_))).then(|| "its port is open".into()))
    })
}

/// Say of every copy what it holds, and of everything else what this server will not have.
pub(super) fn copies(config: &Config, problems: &mut Vec<String>) -> Result<Vec<String>, String> {
    let data_dir = &config.server.data_dir;
    let now = now_ms();
    let status = read_status(data_dir).filter(|status| status.role == Some(Role::Standby));
    if status.is_none() {
        problems.push(
            "the standby's own status is missing: how old the copies are, and whether the primary \
             has more graphs, is not known"
                .into(),
        );
    }
    let status = status.unwrap_or_default();
    let names = stored(data_dir)?;
    // Each is opened as it will be, only without ending its following.
    let resources = crate::databases::resources(config)?;
    let (next, opened) = (AtomicUsize::new(0), Mutex::new(BTreeMap::new()));
    std::thread::scope(|scope| {
        for _ in 0..OPENS.min(names.len()) {
            scope.spawn(|| {
                while let Some(name) = names.get(next.fetch_add(1, Relaxed)) {
                    let path = data_dir.join(name);
                    let copy = Follower::open(&path, &resources).map(|copy| copy.sequence());
                    let mut opened = opened.lock().unwrap_or_else(|p| p.into_inner());
                    // Only what is marked closed is kept from being served; what cannot be read
                    // stops the server.
                    let closes = |e: &StandbyError| {
                        matches!(e, StandbyError::SeedAgain(_)) && std::fs::read_dir(&path).is_ok()
                    };
                    let copy = copy.map_err(|e| (closes(&e), e.to_string()));
                    opened.insert(name.as_str(), copy);
                }
            });
        }
    });
    let opened = opened.into_inner().unwrap_or_else(|p| p.into_inner());
    println!("{:<32} {:>14}  AGE", "GRAPH", "POSITION");
    let mut closed = Vec::new();
    for (name, copy) in &opened {
        let position = match copy {
            Ok(position) => position,
            Err((closes, why)) => {
                if *closes {
                    println!("{name:<32} {:>14}  will not be served", "-");
                    problems.push(format!("graph {name} will not be served: {why}"));
                    closed.push((*name).to_owned());
                } else {
                    println!("{name:<32} {:>14}  cannot be opened", "-");
                    problems.push(format!(
                        "graph {name} cannot be opened ({why}): move this directory away, or the \
                         server will not start"
                    ));
                }
                if **name == config.server.default_database {
                    let without =
                        "it is the default graph, without which the server does not start";
                    problems.push(without.into());
                }
                continue;
            }
        };
        let known = status.graphs.get(*name).cloned().unwrap_or_default();
        let age = known.lag_seconds(now).map_or(
            "unknown: it was never level with the primary".to_owned(),
            |s| format!("holds what the primary had {s:.0} s ago"),
        );
        let missing = known.latest.saturating_sub(*position);
        let missing = match missing {
            0 => String::new(),
            n => format!("; {n} later operations were seen and are missing"),
        };
        println!("{name:<32} {position:>14}  {age}{missing}");
        if let Some(why) = known.stale {
            problems.push(format!(
                "graph {name} stays at an old moment: a new copy of it was due and did not arrive \
                 ({why})"
            ));
        }
    }
    for name in status.graphs.keys() {
        if !opened.contains_key(name.as_str()) {
            problems.push(format!(
                "graph {name} was never copied whole: it will be missing"
            ));
        }
    }
    if !opened.contains_key(config.server.default_database.as_str()) {
        problems.push(format!(
            "there is no copy of the default graph {:?}: the server would make an empty one",
            config.server.default_database
        ));
    }
    let own = definitions::policy_digest(config.server.auth_file.as_deref())?;
    if status.policy.is_some_and(|policy| policy != own) {
        problems.push(
            "the access policy file here (server.auth_file) is not the one the primary had: who \
             may log in or read may differ"
                .into(),
        );
    }
    virtual_graphs(data_dir, &status.left_out)?;
    Ok(closed)
}

/// What the operator has to see to; none of it keeps the stored graphs from being served.
fn virtual_graphs(data_dir: &Path, left_out: &BTreeMap<String, String>) -> Result<(), String> {
    for (name, why) in left_out {
        println!("note: definition of virtual graph {name} is missing: {why}");
    }
    if definitions::any(data_dir)? && !cfg!(feature = "virtual-duckdb-engine") {
        println!("note: there are virtual graphs, and this build cannot serve any");
    }
    for name in definitions::names(&catalog::definitions_dir(data_dir))? {
        let Ok(mapping) = catalog::load_one(data_dir, &name) else {
            println!("note: definition of virtual graph {name} does not load");
            continue;
        };
        let source = &mapping.source;
        if source.needs_credentials() {
            println!(
                "note: virtual graph {name} reads {}: its credentials are not copied, set them \
                 here",
                source.kind()
            );
        }
        if let SourceSpec::DuckDb { path } = source {
            if !path.exists() {
                println!("note: virtual graph {name}: its source file is not on this server");
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn at(epoch: u64, fenced: Option<u64>) -> Marker {
        Marker {
            version: 1,
            role: Role::Primary,
            cluster_id: "one".into(),
            epoch,
            instance: None,
            fenced,
        }
    }

    #[test]
    fn a_forced_epoch_is_above_the_clock_and_the_next_one_adds_one() {
        let forced = next_epoch(&at(1, None), true).unwrap();
        assert!(forced > 1_000_000_000);
        assert_eq!(next_epoch(&at(forced, None), false).unwrap(), forced + 1);
        assert_eq!(next_epoch(&at(forced, None), true).unwrap(), forced + 1);
        assert_eq!(next_epoch(&at(1, Some(7)), false).unwrap(), 8);
    }

    #[test]
    fn the_epoch_never_overflows() {
        assert!(next_epoch(&at(u64::MAX, None), true).is_err());
        assert!(next_epoch(&at(1, Some(u64::MAX)), false).is_err());
    }
}
