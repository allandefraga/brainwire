//! Rows that share a walk get what each would by itself.
use super::super::order::tests::{begin, graph, rows, Rng};
use super::super::parallel::tests as parallel;
use std::cell::Cell;

thread_local! {
    /// Every row is matched step by step.
    pub(super) static OFF: Cell<bool> = const { Cell::new(false) };
    pub(super) static MET: Cell<usize> = const { Cell::new(0) };
}

/// Pairs of nodes (or of a node and nothing), and what lies between them.
fn between(rng: &mut Rng) -> String {
    let label = |rng: &mut Rng| rng.pick(&["", "", ":A", ":B", ":B", ":C"]);
    let hop = |rng: &mut Rng| {
        rng.pick(&[
            "--",
            "-->",
            "<--",
            "-[:R]-",
            "-[:R]->",
            "<-[:R]-",
            "-[:P]-",
            "<-[:P]-",
            "-[:R|P]-",
            "-[:S]-",
            "<-[:T]-",
            "-[:R*0..2]-",
            "-[:P*1..2]->",
        ])
    };
    let mut query = format!("MATCH (a{}) ", label(rng));
    query += rng.pick(&["MATCH (b) ", "MATCH (b:B) ", "OPTIONAL MATCH (a)--(b) "]);
    query += rng.pick(&["", "", "WITH a, b, a.k AS x "]);
    let named = query.contains("AS x");
    query += rng.pick(&["MATCH ", "OPTIONAL MATCH "]);
    query += &format!("(a){}(m{})", hop(rng), label(rng));
    let far = rng.below(3) == 0;
    if far {
        query += &format!("{}(n{})", hop(rng), label(rng));
    }
    query += rng.pick(&[
        "--(b)",
        "-->(b)",
        "<-[:R]-(b)",
        "-[:P]-(b)",
        "<-[:P]-(b)",
        "-[r:P]->(b)",
        "-->(b:B)",
    ]);
    let mut tests = vec![];
    for _ in 0..rng.below(3) {
        tests.push(match rng.below(6) {
            0 => "m.k = 1",
            1 => "m.j < a.j",
            2 => "m.k <> b.k",
            3 if named => "m.k >= x",
            4 => "(m.j = 1 OR b.j = 1)",
            _ => "1 / m.k > 0",
        });
    }
    if !tests.is_empty() {
        query += &format!(" WHERE {}", tests.join(" AND "));
    }
    query += " RETURN id(a), id(b), id(m)";
    query += if query.contains("[r:") { ", id(r)" } else { "" };
    query + if far { ", id(n)" } else { "" }
}

#[test]
fn rows_that_share_a_walk_get_what_each_would_alone() {
    let mut rng = Rng(21);
    let (mut found, mut failed) = (0, 0);
    // Another thread does not know what is off.
    parallel::OFF.set(true);
    MET.set(0);
    for case in 0..40 {
        let (_dir, db) = graph(&mut rng, case % 3 != 0);
        for _ in 0..50 {
            let query = between(&mut rng);
            for reader in [None, Some("alice")] {
                let [alone, shared] = [true, false].map(|off| {
                    OFF.set(off);
                    rows(&mut begin(&db, reader), &query)
                });
                assert_eq!(shared, alone, "{reader:?}: {query}");
                failed += usize::from(shared.is_err());
                found += usize::from(shared.is_ok_and(|rows| rows.len() > 1));
            }
        }
    }
    let met = MET.get();
    assert!(
        found > 1500 && failed > 100 && met > 20_000,
        "{found} {failed} {met}"
    );
}

#[test]
fn a_walk_is_made_again_after_a_change() {
    let (_dir, db) = graph(&mut Rng(3), false);
    let mut tx = begin(&db, None);
    let all = "MATCH (a:B), (b:B) MATCH (a)-[:R]->(m)-[:S]->(c)<-[:S]-(b) RETURN count(*)";
    rows(&mut tx, all).unwrap();
    rows(&mut tx, "MATCH (:B)-[s:S]->() DELETE s").unwrap();
    assert_eq!(rows(&mut tx, all).unwrap(), ["[Value(Int(0))]"]);
}
