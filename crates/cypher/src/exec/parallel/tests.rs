//! Shared out or not, a query gives the same rows in the same order, or the same error.
use super::super::order::tests::{begin, graph, query, rows, Rng};
use super::super::run::hop_tests::hub;
use super::{AtomicUsize, Lanes, Ordering};
use std::cell::Cell;

thread_local! {
    /// One thread does it all.
    pub(in crate::exec) static OFF: Cell<bool> = const { Cell::new(false) };
    /// Queries whose rows, or whose scan, were shared out.
    pub(super) static SHARED: Cell<usize> = const { Cell::new(0) };
    /// Pieces of a scan beyond one for each thread.
    pub(in crate::exec) static LEFT: Cell<usize> = const { Cell::new(0) };
}

/// A few hops from a few nodes, and something that gathers the rows.
fn gathered(rng: &mut Rng) -> String {
    let start = rng.pick(&[
        "MATCH (a:A {k: 1}) ",
        "MATCH (a:B) ",
        "MATCH (a:B {entity_id: 'b1'}) ",
        "MATCH (a)-[:P]->(z) WITH a ",
        "MATCH (z:B) WITH collect(z) AS all UNWIND all AS a ",
        "UNWIND [1, 2, 0] AS x MATCH (a:B {k: x}) ",
        "MATCH (z:B) WITH count(z) AS all WITH all + 1 AS all MATCH (a:A) ",
        "MATCH (z:B) WITH collect(z) AS all CALL { WITH all UNWIND all AS a MATCH (a)--(b)--(c) RETURN a, count(c) AS cs } ",
    ]);
    let hop = |rng: &mut Rng| {
        rng.pick(&[
            "--",
            "-->",
            "<--",
            "-[:R]-",
            "-[:P]-",
            "<-[:P]-",
            "-[:R*0..2]-",
            "-[:S]-",
        ])
    };
    let mut query = start.to_string();
    query += rng.pick(&["MATCH ", "MATCH ", "OPTIONAL MATCH "]);
    query += &format!("(a){}(m){}(n)", hop(rng), hop(rng));
    if rng.below(2) == 0 {
        query += &format!("{}(o)", hop(rng));
    }
    query += rng.pick(&[
        "",
        "",
        " WHERE m.k <> n.k",
        " WHERE 1 / m.k > 0",
        " WHERE NOT (a)--(n)",
    ]);
    query += rng.pick(&[
        "",
        "",
        " MATCH (n)--(p)",
        " OPTIONAL MATCH (n)-[:P]->(p) WHERE p.k = 1",
    ]);
    query
        + rng.pick(&[
            " RETURN id(m), count(*)",
            " RETURN collect(id(n)), collect(DISTINCT m.k), min(n.j)",
            " RETURN a.k, count(DISTINCT m), max(id(n)), percentileDisc(n.k, 0.5)",
            " RETURN id(m) AS i, id(n) AS j ORDER BY n.k DESC, i LIMIT 7",
            " WITH a, m, sum(n.j * 0.1) AS s, count(*) AS c RETURN id(a), id(m), s, c",
            " RETURN n.k, sum(m.k), avg(m.j * 0.1)",
            " WITH n, count(*) AS c WHERE c > 1 RETURN id(n), c",
        ])
}

#[test]
fn no_more_threads_are_taken_than_there_are_cpus() {
    let busy = AtomicUsize::new(0);
    let first = Lanes::take(&busy, 8, 10).expect("all free");
    assert!(Lanes::take(&busy, 8, 10).is_none());
    drop(first);
    assert!(Lanes::take(&busy, 8, 10).is_some());
    assert_eq!(busy.load(Ordering::Relaxed), 0);
}

#[test]
fn a_scan_after_a_with_is_shared_out() {
    let mut rng = Rng(7);
    let (_dir, db) = graph(&mut rng, true);
    let before = "MATCH (z) WITH count(z) AS all WITH all * 2 AS all MATCH (a:A)--(b) ";
    for (after, shares) in [
        ("RETURN all, a.k, count(b), sum(b.k)", true),
        // Shared out, and then left to one thread.
        ("RETURN all, sum(0.1)", true),
        ("RETURN all, a.k, avg(b.k)", false),
    ] {
        let query = format!("{before}{after}");
        for reader in [None, Some("alice")] {
            let [one, many] = [true, false].map(|off| {
                OFF.set(off);
                SHARED.set(0);
                rows(&mut begin(&db, reader), &query)
            });
            assert!(one.is_ok(), "{one:?}");
            assert_eq!(many, one, "{reader:?}: {query}");
            assert_eq!(SHARED.get() > 0, shares, "{query}");
        }
    }
}

#[test]
fn pieces_of_a_scan_come_back_in_its_order() {
    let (_dir, db) = hub();
    for (query, pieces) in [
        ("MATCH (l:L)-[:NEXT]->(m) RETURN l, count(m), max(m.n * 0.1)", true),
        // When a thread spills decides the last digit of these.
        ("MATCH (l:L)-[:NEXT]->(m) RETURN l, count(m), sum(m.n * 0.1)", false),
        ("MATCH (l:L)--(m) WITH l, collect(m.n) AS ns RETURN l.n, ns", true),
        // The first of two errors, wherever its thread is.
        ("MATCH (l:L)-[:NEXT]->(m) RETURN l, max(CASE WHEN l.n < 60 THEN 1 / (l.n - 40) ELSE date(l.n) END)", true),
        // Groups that two pieces would share, so memory would be taken for both.
        ("MATCH (l:L)-[:NEXT]->(m) RETURN l.n % 7, count(m)", false),
    ] {
        LEFT.set(0);
        let [one, many] = [true, false].map(|off| {
            OFF.set(off);
            rows(&mut begin(&db, None), query)
        });
        assert_eq!(many, one, "{query}");
        assert_eq!(LEFT.get() > 0, pieces, "{query}");
    }
}

#[test]
fn a_name_given_to_another_node_is_not_the_key_of_the_scan() {
    let (_dir, db) = hub();
    for query in [
        "MATCH (a:L)<-[:HAS]-(b) WITH b AS a RETURN a, sum(0.1)",
        "MATCH (a:L)<-[:HAS]-(b) WITH b MATCH (b)-[:HAS]->(a) RETURN a, sum(0.1)",
    ] {
        LEFT.set(0);
        let [one, many] = [true, false].map(|off| {
            OFF.set(off);
            rows(&mut begin(&db, None), query)
        });
        assert_eq!(many, one, "{query}");
        assert_eq!(LEFT.get(), 0, "{query}");
    }
}

#[test]
fn what_a_restricted_reader_adds_up_does_not_show_the_size_of_the_label() {
    let mut rng = Rng(7);
    let (_dir, db) = graph(&mut rng, true);
    for (after, shares) in [
        ("sum(b.k)", true),
        // Shared out, and then left to one thread.
        ("sum(0.1)", true),
        ("avg(0.1)", false),
    ] {
        let query = format!("MATCH (a:A)--(b) UNWIND range(1, 9) AS i RETURN {after}");
        let [one, many] = [true, false].map(|off| {
            OFF.set(off);
            SHARED.set(0);
            rows(&mut begin(&db, Some("alice")), &query)
        });
        assert!(one.is_ok(), "{one:?}");
        assert_eq!(many, one, "{query}");
        assert_eq!(SHARED.get() > 0, shares, "{query}");
    }
}

#[test]
fn rows_shared_out_add_up_to_what_one_thread_finds() {
    let mut rng = Rng(31);
    let (mut found, mut failed) = (0, 0);
    SHARED.set(0);
    for case in 0..30 {
        let (_dir, db) = graph(&mut rng, case % 3 != 0);
        for at in 0..50 {
            let query = match at % 4 {
                0 => query(&mut rng),
                _ => gathered(&mut rng),
            };
            for reader in [None, Some("alice")] {
                let [one, many] = [true, false].map(|off| {
                    OFF.set(off);
                    rows(&mut begin(&db, reader), &query)
                });
                assert_eq!(many, one, "{reader:?}: {query}");
                failed += usize::from(many.is_err());
                found += usize::from(many.is_ok_and(|rows| rows.len() > 1));
            }
        }
    }
    let shared = SHARED.get();
    assert!(
        found > 800 && failed > 200 && shared > 1000,
        "{found} {failed} {shared}"
    );
}
