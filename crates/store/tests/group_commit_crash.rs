//! Commits acknowledged by concurrent writers, whose commits share group
//! writes, survive forced termination of the writer process.

use std::collections::HashSet;
use std::io::{BufRead, BufReader};
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use brainwire_store::db::{Database, Resources, StoreConfig};
use brainwire_store::graph::{check_invariants, find_by_entity_id};

#[test]
fn concurrent_acknowledged_commits_survive_kill_and_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let mut acknowledged: Vec<u64> = Vec::new();
    let mut sequences = HashSet::new();
    for round in 0..3u64 {
        let mut child = Command::new(env!("CARGO_BIN_EXE_crash_writer"))
            .arg(dir.path())
            .arg((round * 1_000_000).to_string())
            .args(["--threads", "6"])
            .stdout(Stdio::piped())
            .spawn()
            .expect("spawn writer");
        let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
        let deadline = Instant::now() + Duration::from_secs(60);
        let mut round_acks = 0;
        while round_acks < 300 {
            assert!(Instant::now() < deadline, "round {round}: writer stalled");
            let line = lines.next().expect("acknowledgment").expect("read line");
            let (number, sequence) = line.split_once(' ').expect("number and sequence");
            acknowledged.push(number.parse().unwrap());
            let sequence: u64 = sequence.parse().unwrap();
            assert!(
                sequences.insert(sequence),
                "sequence {sequence} acknowledged twice"
            );
            round_acks += 1;
        }
        child.kill().expect("kill writer");
        child.wait().expect("reap writer");

        let res = Resources::new(StoreConfig::for_tests());
        let db = Database::open(dir.path(), &res).expect("reopen after SIGKILL");
        check_invariants(&db).unwrap_or_else(|e| panic!("round {round}: {e}"));
        let durable = db.commit_sequence().expect("tracked sequence");
        assert!(sequences.iter().all(|&sequence| sequence <= durable));
        let customer = db
            .catalog()
            .unwrap()
            .unwrap()
            .node_type("Customer")
            .unwrap()
            .id;
        let txn = db.begin();
        for number in &acknowledged {
            let found = find_by_entity_id(&txn, &format!("c:{number}"), Some(customer)).unwrap();
            assert_eq!(
                found.len(),
                1,
                "round {round}: acknowledged c:{number} missing"
            );
        }
    }
}
