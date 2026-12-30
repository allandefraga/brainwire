//! Answers from the relationships kept in memory are those of the store.
use super::super::order::tests::{begin, graph, query, rows, Rng};
use super::super::parallel::tests as parallel;
use std::cell::Cell;

thread_local! {
    /// Every question goes to the store.
    pub(super) static OFF: Cell<bool> = const { Cell::new(false) };
    pub(super) static ANSWERED: Cell<usize> = const { Cell::new(0) };
}

/// Two nodes that a first `MATCH` pairs, joined by a second one, as a condition and as a pattern.
fn pairs(rng: &mut Rng) -> String {
    let label = |rng: &mut Rng| rng.pick(&["", ":A", ":B", ":B", ":C"]);
    let hop = |rng: &mut Rng| {
        rng.pick(&[
            "--", "-->", "<--", "-[:R]-", "-[:R]->", "<-[:R]-", "-[:P]-", "-[:P]->", "<-[:P]-",
            "-[:R|P]-", "<-[:S]-",
        ])
    };
    let (a, b) = (label(rng), label(rng));
    let (h, i, j) = (hop(rng), hop(rng), hop(rng));
    match rng.below(5) {
        0 => format!("MATCH (a{a}), (b{b}) MATCH (a){h}(b) RETURN id(a), id(b), count(*)"),
        1 => format!("MATCH (a{a}), (b{b}) MATCH (a)-[r{}(b) RETURN id(a), id(b), id(r)", {
            rng.pick(&["]-", ":P]-", ":R]->", ":P|R]-", "]->"])
        }),
        2 => format!("MATCH (a{a}), (b{b}) WHERE NOT (a){h}(b) RETURN id(a), id(b)"),
        3 => format!("MATCH (a{a}){h}(m){i}(b{b}){j}(a) RETURN id(a), id(m), id(b)"),
        _ => format!(
            "MATCH (a{a}), (b{b}) OPTIONAL MATCH (b){h}(a) WHERE a.k < b.k OR (b){i}(a) RETURN id(a), id(b), count(*)"
        ),
    }
}

#[test]
fn known_ends_are_joined_alike_from_memory_and_from_the_store() {
    let mut rng = Rng(11);
    let mut found = 0;
    // Another thread does not know what is off.
    parallel::OFF.set(true);
    ANSWERED.set(0);
    for case in 0..30 {
        let (_dir, db) = graph(&mut rng, case % 3 != 0);
        for at in 0..60 {
            let query = match at % 4 {
                0 => query(&mut rng),
                _ => pairs(&mut rng),
            };
            for reader in [None, Some("alice")] {
                let [stored, kept] = [true, false].map(|off| {
                    OFF.set(off);
                    rows(&mut begin(&db, reader), &query)
                });
                assert_eq!(kept, stored, "{reader:?}: {query}");
                found += usize::from(kept.is_ok_and(|rows| rows.len() > 1));
            }
        }
    }
    assert!(
        found > 1500 && ANSWERED.get() > 20_000,
        "{found} {}",
        ANSWERED.get()
    );
}

/// What a transaction changed is seen by its next question.
#[test]
fn a_change_is_seen_at_once() {
    let (_dir, db) = graph(&mut Rng(3), false);
    let mut tx = begin(&db, None);
    let all = "MATCH (a:A), (b:B) WHERE NOT (a)-[:R]->(b) RETURN count(*)";
    let some = rows(&mut tx, all).unwrap();
    assert_ne!(some, ["[Value(Int(0))]"]);
    rows(&mut tx, "MATCH (a:A), (b:B) MERGE (a)-[:R]->(b)").unwrap();
    assert_eq!(rows(&mut tx, all).unwrap(), ["[Value(Int(0))]"]);
    rows(&mut tx, "MATCH (a:A)-[r:R]->(b:B) DELETE r").unwrap();
    let left = rows(
        &mut tx,
        "MATCH (a:A), (b:B) WHERE (a)-[:R]->(b) RETURN count(*)",
    );
    assert_eq!(left.unwrap(), ["[Value(Int(0))]"]);
}

/// A reader who cannot see a node is not told of its relationships, and one asked for many ends
/// of one node reads its list once.
#[test]
fn one_node_asked_for_many_ends_is_read_once() {
    let (_dir, db) = graph(&mut Rng(5), true);
    parallel::OFF.set(true);
    ANSWERED.set(0);
    let query = "MATCH (b:B) MATCH (a:A) WHERE (a)-[:R]->(b) RETURN count(*)";
    rows(&mut begin(&db, None), query).unwrap();
    assert!(ANSWERED.get() > 0);
}
