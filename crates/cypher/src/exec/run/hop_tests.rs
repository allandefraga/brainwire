//! What a hop copies and reads for the nodes it comes to.
use super::super::order::tests::{begin, graph, rows, Rng};
use super::super::parallel::tests as parallel;
use brainwire_store::db::{Database, Resources, StoreConfig};
use std::cell::Cell;

thread_local! {
    /// Conditions stay where they are written and nothing is read ahead.
    pub(in crate::exec) static OFF: Cell<bool> = const { Cell::new(false) };
    pub(super) static COPIED: Cell<usize> = const { Cell::new(0) };
    pub(super) static AHEAD: Cell<usize> = const { Cell::new(0) };
    pub(super) static SIFTED: Cell<usize> = const { Cell::new(0) };
    pub(super) static PAST: Cell<usize> = const { Cell::new(0) };
    pub(super) static ROWS: Cell<usize> = const { Cell::new(0) };
}

/// `hub` with 100 leaves of `n` 0 to 99, each joined to the next.
pub(in crate::exec) fn hub() -> (tempfile::TempDir, Database) {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path(), &Resources::new(StoreConfig::for_tests())).unwrap();
    let schema = r#"{"version":"1","nodes":[{"label":"H"},{"label":"L","properties":["n"]}],"edges":[
        {"type":"HAS","from":{"label":"H"},"to":{"label":"L"}},
        {"type":"NEXT","from":{"label":"L"},"to":{"label":"L"}}]}"#;
    db.apply_ontology(&serde_json::from_str(schema).unwrap())
        .unwrap();
    let mut tx = begin(&db, None);
    for query in [
        "CREATE (:H {entity_id: 'hub'})",
        "UNWIND range(0, 99) AS i CREATE (:L {entity_id: toString(i), n: i})",
        "MATCH (h:H), (l:L) CREATE (h)-[:HAS]->(l)",
        "MATCH (l:L), (m:L) WHERE m.n = l.n + 1 CREATE (l)-[:NEXT]->(m)",
    ] {
        rows(&mut tx, query).unwrap();
    }
    tx.commit().unwrap();
    drop(tx);
    parallel::OFF.set(true);
    (dir, db)
}

fn copied(db: &Database, query: &str, answer: &str) -> usize {
    COPIED.set(0);
    let found = rows(&mut begin(db, None), query).unwrap();
    assert_eq!(found, [format!("[Value(Int({answer}))]")], "{query}");
    COPIED.get()
}

#[test]
fn only_a_row_that_passes_is_copied() {
    let (_dir, db) = hub();
    let here = "MATCH (h:H)-[:HAS]->(l) WHERE l.n < 3 RETURN sum(l.n)";
    assert_eq!(copied(&db, here, "3"), 3);
    let later = "MATCH (h:H)-[:HAS]->(l) WITH h, l WHERE l.n < 3 RETURN sum(l.n)";
    assert_eq!(copied(&db, later, "3"), 3);
    // A value of its own is worked out first, for each.
    let new = "MATCH (h:H)-[:HAS]->(l) WITH l.n AS n WHERE n < 3 RETURN sum(n)";
    assert_eq!(copied(&db, new, "3"), 100);
    // An optional hop has a row where nothing passes.
    let none = "MATCH (h:H) OPTIONAL MATCH (h)-[:HAS]->(l) WITH h, l WHERE l.n < 0 RETURN count(*)";
    assert_eq!(copied(&db, none, "0"), 100);
}

#[test]
fn the_next_hop_is_read_ahead_while_most_nodes_take_it() {
    let (_dir, db) = hub();
    let ahead = |query: &str, answer: &str| {
        AHEAD.set(0);
        copied(&db, query, answer);
        AHEAD.get()
    };
    let all = "MATCH (h:H {entity_id: 'hub'})-[:HAS]->(l)-[:NEXT]->(m) RETURN sum(m.n)";
    assert_eq!(ahead(all, "4950"), 100_usize.div_ceil(super::HOP_BATCH));
    let one =
        "MATCH (h:H {entity_id: 'hub'})-[:HAS]->(l)-[:NEXT]->(m) WHERE l.n = 7 RETURN sum(m.n)";
    assert_eq!(ahead(one, "8"), 0);
    let last = "MATCH (h:H {entity_id: 'hub'})-[:HAS]->(l) RETURN sum(l.n)";
    assert_eq!(ahead(last, "4950"), 0);
}

#[test]
fn what_fails_a_condition_is_left_out_before_reading_ahead() {
    let (_dir, db) = hub();
    // The hop is taken twice: the first tells how many pass.
    let twice =
        "UNWIND [1, 2] AS i MATCH (h:H {entity_id: 'hub'})-[:HAS]->(l)-[:HAS|NEXT*0..]->(m)";
    for (after, sifts) in [
        ("WHERE l.n % 3 = 0 AND m.n > 90 RETURN i, l.n, m.n", true),
        ("WHERE l.n = 7 RETURN i, l.n, m.n", false),
        // It is not the same when asked again.
        ("WHERE rand() * l.n < 30 RETURN count(*) > 0", false),
        ("WHERE datetime.realtime().month * l.n < 400 AND l.n < 30 RETURN count(*) > 0", false),
        // Fails at the node 10 of the second: after the rows before it, or not at all.
        ("WHERE l.n % 2 = 0 AND 1 / (l.n - 10 + 200 * (2 - i)) >= 0 RETURN i, l.n, m.n", true),
        ("WHERE l.n % 2 = 0 AND 1 / (l.n - 10 + 200 * (2 - i)) >= 0 RETURN i, l.n, m.n LIMIT 3000", true),
    ] {
        let query = format!("{twice} {after}");
        SIFTED.set(0);
        let [plain, sifted] = [true, false].map(|off| {
            OFF.set(off);
            rows(&mut begin(&db, None), &query)
        });
        assert_eq!(sifted, plain, "{query}");
        assert_eq!(plain.is_err(), query.ends_with("- i)) >= 0 RETURN i, l.n, m.n"));
        assert_eq!(SIFTED.get() > 0, sifts, "{query}");
    }
}

#[test]
fn a_condition_judged_sooner_and_a_hop_read_ahead_change_no_answer() {
    let mut rng = Rng(33);
    let (mut found, mut failed) = (0, 0);
    parallel::OFF.set(true);
    AHEAD.set(0);
    SIFTED.set(0);
    for case in 0..40 {
        let (_dir, db) = graph(&mut rng, case % 3 != 0);
        for _ in 0..50 {
            let hop = |rng: &mut Rng| rng.pick(&["--", "--", "-->", "<--", "-[:R]-", "-[:P]-"]);
            let start = rng.pick(&["(a {entity_id: 'b0'})", "(a:B)", "(a)"]);
            let first = rng.pick(&["MATCH", "MATCH", "MATCH", "OPTIONAL MATCH"]);
            let next = match rng.below(4) {
                0 => rng.pick(&["-[:R|P*0..2]->", "-[:R*1..3]->", "<-[:P*0..3]-"]),
                _ => hop(&mut rng),
            };
            let mut query = format!("{first} {start}{}(b){next}(c)", hop(&mut rng));
            query += rng.pick(&["", "", "--(d)", "--(a)", " WHERE b.k > 0"]);
            query += rng.pick(&[
                " WITH a, b, c",
                " WITH c, a, b",
                " WITH *",
                " WITH a, c, b.k AS b",
                " WITH DISTINCT a, b, c",
                " WITH a, b, c LIMIT 7",
                " WITH b AS a, a AS b, c",
            ]);
            query += rng.pick(&[
                "",
                " WHERE c.k = 1",
                " WHERE a.k < c.j",
                " WHERE (c)--(a)",
                " WHERE 1 / c.k > 0",
                " WHERE c.k IN [0, null]",
            ]);
            query += " RETURN a, b, c";
            query += rng.pick(&["", "", " LIMIT 5"]);
            for reader in [None, Some("alice")] {
                let [plain, sooner] = [true, false].map(|off| {
                    OFF.set(off);
                    rows(&mut begin(&db, reader), &query)
                });
                assert_eq!(sooner, plain, "{reader:?}: {query}");
                failed += usize::from(plain.is_err());
                found += usize::from(plain.is_ok_and(|rows| rows.len() > 1));
            }
        }
    }
    let ahead = AHEAD.get();
    assert!(
        found > 1000 && failed > 50 && ahead > 500 && SIFTED.get() > 50,
        "{found} {failed} {ahead} {}",
        SIFTED.get()
    );
}

#[test]
fn relationships_read_together_are_those_read_one_by_one() {
    let mut rng = Rng(35);
    let (mut found, mut failed) = (0, 0);
    parallel::OFF.set(true);
    ROWS.set(0);
    for case in 0..40 {
        let (_dir, db) = graph(&mut rng, case % 3 != 0);
        for at in 0..40 {
            let hop = |rng: &mut Rng, name: &str| {
                let hop = rng.pick(&["-[_]-", "-[_:P]-", "-[_:P]->", "<-[_:P]-", "-[_:P|R]-"]);
                hop.replace('_', name)
            };
            let mut query = format!("MATCH (a:B){}(b)", hop(&mut rng, "r"));
            query += &format!("{}(c)", hop(&mut rng, "s"));
            query += rng.pick(&[
                "",
                " WHERE r.at <> 'k3'",
                " WHERE r.at < s.at",
                " WHERE s.at > 'k2' AND b.k > 0",
                " WHERE 1 / (size(s.at) - 2) < 1",
            ]);
            query += rng.pick(&[
                " RETURN id(a), id(b), r.at, id(c)",
                " RETURN id(b), s.at, properties(r)",
                " RETURN id(a), max(s.at), count(r.at)",
            ]);
            for reader in [None, Some("alice")] {
                let [plain, together] = [true, false].map(|off| {
                    OFF.set(off);
                    let mut tx = begin(&db, reader);
                    if at % 4 == 0 && reader.is_none() {
                        rows(&mut tx, "MATCH ()-[r:P]->() WHERE r.at > 'k4' DELETE r").unwrap();
                    }
                    rows(&mut tx, &query)
                });
                assert_eq!(together, plain, "{reader:?}: {query}");
                failed += usize::from(plain.is_err());
                found += usize::from(plain.is_ok_and(|rows| rows.len() > 1));
            }
        }
    }
    let read = ROWS.get();
    assert!(
        found > 800 && failed > 20 && read > 800,
        "{found} {failed} {read}"
    );
}

#[test]
fn a_page_leaves_out_only_what_is_past_it() {
    let mut rng = Rng(37);
    let (mut found, mut failed) = (0, 0);
    parallel::OFF.set(true);
    PAST.set(0);
    for case in 0..40 {
        let (_dir, db) = graph(&mut rng, case % 3 != 0);
        for _ in 0..40 {
            let mut query = String::from(rng.pick(&["", "MATCH (z:B) CALL { WITH z "]));
            let inside = !query.is_empty();
            query += rng.pick(&[
                "MATCH (a)--(b)--(c)",
                "MATCH (a:B)-[:P]-(b)<-[:R]-(c)",
                "MATCH (a)-[:P]-(b)-[:S]-(c)",
                "MATCH (a) MATCH (a)-[:R|P]-(b)--(c)",
                "MATCH (a)--(b) OPTIONAL MATCH (b)--(c)",
                "MATCH (a:B), (b:C), (a)--(c)--(b)",
            ]);
            query += rng.pick(&["", "", " WHERE c.k >= 1", " WITH * WHERE a.k < c.j"]);
            if inside {
                query += rng.pick(&["", " WITH * WHERE a = z"]);
            }
            query += rng.pick(&[
                " RETURN c.k AS x, id(a) AS i, id(b) AS j",
                " RETURN c.k AS x, a.k AS i, b.entity_id AS j",
                " RETURN c.k AS x, a.j AS i, coalesce(c.j, a.k) AS j",
                " RETURN a.k AS x, c.j AS i, b.k AS j",
                " RETURN 6 / c.k AS x, a.j AS i, b.j AS j",
                " RETURN c.entity_id AS x, 1 / a.j AS i, b.j AS j",
            ]);
            query += rng.pick(&[
                " ORDER BY x",
                " ORDER BY x DESC, i",
                " ORDER BY x, j DESC, i",
                " ORDER BY c.k",
                " ORDER BY c.j DESC, x",
                " ORDER BY c.j + 1",
            ]);
            query += rng.pick(&[" LIMIT 3", " LIMIT 1", " SKIP 2 LIMIT 4", " LIMIT 0"]);
            if inside {
                query += " } RETURN id(z), x, i, j";
            }
            for reader in [None, Some("alice")] {
                let [plain, page] = [true, false].map(|off| {
                    OFF.set(off);
                    rows(&mut begin(&db, reader), &query)
                });
                assert_eq!(page, plain, "{reader:?}: {query}");
                failed += usize::from(plain.is_err());
                found += usize::from(plain.is_ok_and(|rows| !rows.is_empty()));
            }
        }
    }
    let past = PAST.get();
    assert!(
        found > 1000 && failed > 50 && past > 5000,
        "{found} {failed} {past}"
    );
}
