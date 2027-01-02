//! What is read ahead, left out before that, or shared out by pieces changes no answer: random
//! queries over hubs larger than a batch, for readers of all, of some nodes and of some tables,
//! and after writes of the same transaction. `AHEAD_WORLDS=n` and `AHEAD_SEED=n` explore further.
use super::super::order::tests::{rows, Rng};
use super::super::parallel::tests as parallel;
use super::hop_tests::{AHEAD, OFF, SIFTED};
use crate::QueryTransaction;
use brainwire_core::acl::{ReadVisibility, TableScope};
use brainwire_store::db::{Database, Resources, StoreConfig};

fn env(name: &str, or: u64) -> u64 {
    std::env::var(name).map_or(or, |n| n.parse().unwrap())
}

fn policy(which: usize) -> Option<ReadVisibility> {
    let alice = ReadVisibility {
        principals: vec!["alice".into()],
        ..Default::default()
    };
    match which {
        0 => None,
        1 => Some(alice),
        2 => Some(ReadVisibility {
            table_scope: Some(TableScope {
                names: vec!["t1".into()],
                allow: true,
            }),
            ..alice
        }),
        _ => Some(ReadVisibility {
            denied_tables: vec!["t2".into()],
            allow_all: true,
            ..alice
        }),
    }
}

fn open(db: &Database, which: usize) -> QueryTransaction<'_> {
    let tx = QueryTransaction::begin(db).unwrap();
    match policy(which) {
        None => tx,
        Some(p) => tx.with_read_visibility(p).unwrap(),
    }
}

/// `extra` hidden nodes after the others of the label.
fn world(rng: &mut Rng, extra: usize) -> (tempfile::TempDir, Database) {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path(), &Resources::new(StoreConfig::for_tests())).unwrap();
    db.set_id_key(brainwire_core::ids::IdKey::new([7; 16]));
    let edge = |ty: &str, from: &str, to: &str| {
        format!(
            r#"{{"type":"{ty}","from":{{"label":"{from}"}},"to":{{"label":"{to}"}},"properties":["at"]}}"#
        )
    };
    let schema = format!(
        r#"{{"version":"1","nodes":[{{"label":"H","properties":["k"]}},{{"label":"B","properties":["k","j","s"]}}],"edges":[{},{},{},{}]}}"#,
        edge("HAS", "H", "B"),
        edge("T", "B", "B"),
        edge("P", "B", "B"),
        edge("U", "B", "H")
    );
    db.apply_ontology(&serde_json::from_str(&schema).unwrap())
        .unwrap();
    let mut tx = open(&db, 0);
    let mut go = |q: String| {
        rows(&mut tx, &q).unwrap_or_else(|e| panic!("{e}: {q}"));
    };
    let n = 40 + rng.below(60);
    let src = |rng: &mut Rng| {
        rng.pick(&[
            "['t1']",
            "['t1']",
            "['t1']",
            "['t2']",
            "['t1','t2']",
            "['*']",
            "[]",
        ])
    };
    let mut acl = vec![];
    for h in 0..3 {
        go(format!("CREATE (:H {{entity_id: 'h{h}', k: {h}}})"));
        acl.push(format!(
            "{{label:'H', entityId:'h{h}', allow:['alice'], sources:['t1']}}"
        ));
    }
    let mut nodes = vec![];
    for i in 0..n + extra {
        let hid = i >= n || rng.below(4) == 0;
        let (k, j, s) = match i >= n {
            true => (0, 0, 0),
            false => (rng.below(6), rng.below(20), rng.below(30)),
        };
        nodes.push(format!("{{e:'b{i}', k:{k}, j:{j}, s:'x{s}'}}"));
        let sources = if i >= n { "['t2']" } else { src(rng) };
        let sources = if sources == "[]" { "['t3']" } else { sources };
        acl.push(format!(
            "{{label:'B', entityId:'b{i}', allow:['{}'], sources:{sources}}}",
            if hid { "bob" } else { "alice" }
        ));
    }
    go(format!(
        "UNWIND [{}] AS r CREATE (:B {{entity_id:r.e, k:r.k, j:r.j, s:r.s}})",
        nodes.join(",")
    ));
    let mut edges: Vec<(&str, String)> = vec![];
    let mut put = |rng: &mut Rng, ty: &'static str, a: String, b: String| {
        let at = rng.below(9);
        let written = match rng.below(6) {
            0 => "null",
            _ => src(rng),
        };
        edges.push((ty, format!("{{a:'{a}', b:'{b}', at:'k{at}', s:{written}}}")));
    };
    for i in 0..n {
        for h in 0..2 {
            if rng.below(8) > 0 {
                put(rng, "HAS", format!("h{h}"), format!("b{i}"));
            }
        }
        if i > 0 && rng.below(6) > 0 {
            let to = rng.below(i);
            put(rng, "T", format!("b{i}"), format!("b{to}"));
        }
        if rng.below(20) == 0 {
            put(rng, "T", format!("b{i}"), format!("b{i}"));
        }
        if rng.below(20) == 0 {
            let to = rng.below(n);
            put(rng, "T", format!("b{i}"), format!("b{to}"));
        }
        if rng.below(3) == 0 {
            put(rng, "U", format!("b{i}"), "h2".into());
        }
        // The first have most of them.
        for _ in 0..rng.below(3) + if i < 4 { 40 } else { 0 } {
            let to = rng.below(n);
            put(rng, "P", format!("b{i}"), format!("b{to}"));
        }
        if rng.below(12) == 0 {
            put(rng, "P", format!("b{i}"), format!("b{i}"));
        }
    }
    for (ty, a, b) in [
        ("HAS", "H", "B"),
        ("T", "B", "B"),
        ("P", "B", "B"),
        ("U", "B", "H"),
    ] {
        let of: Vec<_> = edges
            .iter()
            .filter(|(t, _)| *t == ty)
            .map(|(_, e)| e.clone())
            .collect();
        for bare in [true, false] {
            let of: Vec<_> = of
                .iter()
                .filter(|e| e.contains("s:null") == bare)
                .cloned()
                .collect();
            let sources = if bare { "" } else { ", acl_sources:r.s" };
            go(format!("UNWIND [{}] AS r MATCH (a:{a} {{entity_id:r.a}}), (b:{b} {{entity_id:r.b}}) CREATE (a)-[:{ty} {{at:r.at{sources}}}]->(b)", of.join(",")));
        }
    }
    go(format!(
        "CALL db.setNodeAcls([{}]) YIELD updated RETURN updated",
        acl.join(",")
    ));
    tx.commit().unwrap();
    drop(tx);
    (dir, db)
}

const WRITES: [&str; 6] = [
    "MATCH (l:B) WHERE l.k = 2 SET l.k = 1, l.s = 'x1'",
    "MATCH (l:B)-[r:T]->() WHERE l.k = 1 DELETE r",
    "MATCH (l:B {k: 4}) DETACH DELETE l",
    "MATCH (l:B {k: 3}), (m:B {k: 5}) CREATE (l)-[:P {at: 'k9'}]->(m)",
    "MATCH (h:H {entity_id:'h1'}) MATCH (l:B) CREATE (h)-[:HAS {at:'k1'}]->(l)",
    "MATCH (h:H)-[r:HAS]->(l) WHERE l.j < 6 DELETE r",
];

fn chain(rng: &mut Rng) -> String {
    let ty = rng.pick(&["T", "T", "T", "HAS|T", "T|U"]);
    let len = rng.pick(&[
        "*0..", "*0..0", "*2..2", "*", "*1..2", "*0..1", "*3..", "*..3", "*0..9", "*1..1",
    ]);
    // Undirected without an end is too much where there are several.
    let both = matches!(
        len,
        "*0..0" | "*2..2" | "*1..2" | "*0..1" | "*..3" | "*1..1"
    );
    match rng.below(if both { 3 } else { 2 }) {
        0 => format!("-[c:{ty}{len}]->"),
        1 => format!("<-[c:{ty}{len}]-"),
        _ => format!("-[c:{ty}{len}]-"),
    }
}

fn asked(rng: &mut Rng) -> String {
    let mut q = rng
        .pick(&[
            "UNWIND [1, 2, 3] AS i ",
            "UNWIND [1, 2, 3] AS i ",
            "UNWIND [2, 0, 1] AS i ",
            "MATCH (x:H) WITH x, x.k AS i ",
            "WITH 1 AS i ",
        ])
        .to_string();
    q += rng.pick(&["MATCH ", "MATCH ", "MATCH ", "OPTIONAL MATCH "]);
    let props = rng.pick(&["", "", "", "", " {k: i}", " {k: 1}", " {s: 'x1', k: 6 / i}"]);
    let label = rng.pick(&["", ":B", ":B", ":H"]);
    q += &match rng.below(5) {
        0 | 1 => format!("(h:H)-[r:HAS]->(l{label}{props})"),
        2 => format!("(h:B)-[r:P]-(l{label}{props})"),
        3 => format!("(h:B {{k: i}})-[r]-(l{label}{props})"),
        _ => format!(
            "(h:H)-[r:HAS{}]->(l{label}{props})",
            rng.pick(&["", " {at: 'k1'}", " {at: 'k' + i}"])
        ),
    };
    q += &match rng.below(5) {
        0 => rng
            .pick(&["-[c:T]->", "-[c:P]-", "--", "<-[c:P]-", "-[c]-"])
            .to_string(),
        _ => chain(rng),
    };
    q += rng.pick(&[
        "(m)",
        "(m)",
        "(m)",
        "(m:B)",
        "(m {k: 2})",
        "(l)",
        "(h)",
        "(m)-[d:U]->(n)",
        "(m)-[d:P]->(n)",
        "(m)<-[d:HAS]-(n:H)",
    ]);
    let mut tests = vec![];
    for _ in 0..rng.below(3) {
        tests.push(rng.pick(&[
            "l.k < 3",
            "l.k < 3",
            "l.k % 2 = i % 2",
            "l.s STARTS WITH 'x1'",
            "l.s =~ 'x1.*'",
            "l.k IN [i, 2]",
            "l.k IN [1, 2, null]",
            "6 / l.k > 1",
            "10 / (l.j - 7) < 5",
            "date(l.s) IS NULL",
            "r.at < 'k5'",
            "r.at <> l.s",
            "1 / (size(r.at) - 2 + l.k) >= 0",
            "(l)-[:P]->()",
            "NOT (l)-->(:H)",
            "COUNT { (l)--() } > 4",
            "EXISTS { MATCH (l)-->(q) WHERE q.k = i }",
            "size([x IN range(0, l.k) WHERE x > i]) > 1",
            "randomUUID() <> l.s",
            "rand() < 2 AND l.k < 4",
            "timestamp() > l.k AND l.j < 9",
            "datetime() > datetime('2020-01-01') AND l.j < 9",
            "id(l) % 3 = 0",
            "elementId(l) <> 'x' AND l.k > 2",
            "keys(l) IS NOT NULL AND l.k < 4",
            "properties(l).k < 3",
            "labels(l) = ['B'] AND l.k < 3",
            "startNode(r) = h AND l.k > 1",
            "m.k > 1",
            "6 / m.k > 1",
            "size(c) < 3",
            "h.k = l.k",
            "l.k = 1 OR 1 / (l.k - 5) < 0",
            "none(x IN [l.k] WHERE x > 2)",
            "l[('k')] < 3",
            "reduce(a = 0, x IN [l.k, i] | a + x) < 4",
        ]));
    }
    if q.contains(")--(") || q.contains("(l)") && q.contains("--") {
        tests.retain(|t| *t != "size(c) < 3");
    }
    if !q.contains("[c") {
        tests.retain(|t| *t != "size(c) < 3");
    }
    if !tests.is_empty() {
        q += &format!(
            " WHERE {}",
            tests.join(rng.pick(&[" AND ", " AND ", " OR "]))
        );
    }
    let m = if q.contains("(m") { "m" } else { "l" };
    q += &match rng.below(9) {
        0 | 1 => format!(" RETURN i, id(h), id(r), id(l), id({m})"),
        2 => format!(
            " RETURN i, h, r, l, {m}.s LIMIT {}",
            rng.pick(&["1", "7", "60", "500"])
        ),
        3 => format!(" RETURN id(l), id({m}) ORDER BY {m}.k DESC LIMIT 7"),
        4 => format!(" WITH l, {m} AS m, count(*) AS n RETURN l.s, m.k, n"),
        5 => " RETURN l, sum(l.j * 0.1), collect(r.at)".to_string(),
        6 => format!(" RETURN 1 / (l.j - 3), {m}.k"),
        7 => format!(
            " WITH i, l, {m} AS m WHERE m.k > 0 MATCH (m)-[:T*0..1]->(z) RETURN i, id(l), id(z)"
        ),
        _ => format!(" RETURN count(*), count(DISTINCT {m}), sum({m}.k), sum({m}.j * 0.1)"),
    };
    q
}

#[test]
fn a_chain_read_ahead_gives_the_rows_of_one_that_is_not() {
    let mut rng = Rng(env("AHEAD_SEED", 1) << 32);
    parallel::OFF.set(true);
    let (mut found, mut failed, mut bad) = (0, 0, 0);
    for _ in 0..env("AHEAD_WORLDS", 2) {
        let (_dir, db) = world(&mut rng, 0);
        for _ in 0..60 {
            let query = asked(&mut rng);
            let write = (rng.below(4) == 0).then(|| rng.pick(&WRITES));
            for which in 0..4 {
                let write = write.filter(|_| which == 0);
                let [plain, on] = [true, false].map(|off| {
                    OFF.set(off);
                    let mut tx = open(&db, which);
                    if let Some(write) = write {
                        rows(&mut tx, write).unwrap();
                    }
                    rows(&mut tx, &query)
                });
                if on != plain {
                    bad += 1;
                    let short = |r: &Result<Vec<String>, String>| {
                        r.as_ref()
                            .map(|r| (r.len(), r.iter().take(3).cloned().collect::<Vec<_>>()))
                            .map_err(Clone::clone)
                    };
                    eprintln!(
                        "DIFF {which} {write:?}: {query}\n  off {:?}\n  on {:?}",
                        short(&plain),
                        short(&on)
                    );
                    assert!(bad < 8);
                }
                match &plain {
                    Err(_) => {
                        failed += 1;
                    }
                    Ok(r) => found += usize::from(r.len() > 1),
                }
            }
        }
    }
    eprintln!(
        "found {found} failed {failed} ahead {} sifted {}",
        AHEAD.get(),
        SIFTED.get()
    );
    assert_eq!(bad, 0);
}

fn grouped(rng: &mut Rng) -> String {
    let mut q = rng
        .pick(&[
            "MATCH (a:B)",
            "MATCH (a:B)",
            "MATCH (a)",
            "MATCH (z:H) WITH count(z) AS t MATCH (a:B)",
        ])
        .to_string();
    q += rng.pick(&[
        "-[r:P]-(b)",
        "-[r:P]->(b)",
        "-[r:T]-(b)",
        "-[r]-(b)",
        "-[r:P]-(b)-[:T*0..]->(c)",
        "<-[r:T*0..]-(b)",
        "-[r:P]-(b)<-[:T*0..2]-(c)",
    ]);
    q += rng.pick(&[
        "",
        "",
        " WHERE a.k < 4",
        " WHERE b.k > 1",
        " WHERE 6 / a.k > 0",
        " WHERE 6 / (a.j - 3) < 99",
        " WHERE 1 / (b.j - 19) < 9 ",
    ]);
    q += rng.pick(&[
        "",
        "",
        "",
        " WITH b AS a, a AS b",
        " WITH a, b",
        " WITH a AS b, b AS a",
        " WITH b MATCH (b)-[:P]-(a)",
        " WITH b AS c, a WITH c AS b, a",
        " WITH a, b WHERE a <> b",
        " OPTIONAL MATCH (a)-[:U]->(u)",
        " UNWIND [1, 2] AS w",
        " MATCH (b)-[:P]-(e)",
    ]);
    let aggs = |rng: &mut Rng| {
        rng.pick(&[
            "count(*)",
            "count(DISTINCT b)",
            "sum(b.j)",
            "sum(b.j * 0.1)",
            "sum(1.0 / (1 + b.j))",
            "collect(b.s)",
            "collect(DISTINCT b.k)",
            "avg(b.j * 0.1)",
            "min(b.s)",
            "percentileCont(b.j, 0.3)",
            "stdev(b.j)",
            "sum(0.1)",
            "max(1 / (b.j - 7))",
        ])
    };
    let (x, y) = (aggs(rng), aggs(rng));
    q + &match rng.below(7) {
        0 | 1 => format!(" RETURN a, {x}, {y}"),
        2 => format!(" RETURN b.k, a, {x}"),
        3 => format!(" RETURN a, {x} AS x ORDER BY a.k, x LIMIT 5"),
        4 => format!(" WITH a, {x} AS x, {y} AS y RETURN a.s, x, y"),
        5 => format!(" WITH a, {x} AS x WHERE a.k > 1 MATCH (a)-[:P]-(z) RETURN a, x, count(z)"),
        _ => format!(" RETURN b, {x}, {y}"),
    }
}

#[test]
fn a_scan_in_pieces_gives_the_rows_of_one_thread() {
    let mut rng = Rng(env("AHEAD_SEED", 1) << 32 | 7);
    let (mut found, mut failed, mut bad) = (0, 0, 0);
    parallel::LEFT.set(0);
    let mut bads = vec![];
    for _ in 0..env("AHEAD_WORLDS", 2) {
        let extra = rng.below(80);
        let (_dir, db) = world(&mut rng, extra);
        for _ in 0..60 {
            let query = grouped(&mut rng);
            for which in 0..4 {
                let [plain, on] = [true, false].map(|off| {
                    OFF.set(off);
                    parallel::OFF.set(off);
                    rows(&mut open(&db, which), &query)
                });
                if on != plain {
                    bad += 1;
                    let at = plain
                        .as_ref()
                        .ok()
                        .zip(on.as_ref().ok())
                        .and_then(|(p, o)| p.iter().zip(o).find(|(p, o)| p != o));
                    if bads.len() < 12 {
                        bads.push(format!(
                            "DIFF {which}: {query}\n  {at:?} {:?} {:?}",
                            plain.as_ref().err(),
                            on.as_ref().err()
                        ));
                    }
                }
                failed += usize::from(plain.is_err());
                found += usize::from(plain.is_ok_and(|r| r.len() > 1));
            }
        }
    }
    eprintln!("{}", bads.join("\n"));
    eprintln!(
        "found {found} failed {failed} left {} bad {bad}",
        parallel::LEFT.get()
    );
    assert_eq!(bad, 0);
}

/// The same visible graph with more and more hidden nodes in the label.
#[test]
fn how_many_nodes_are_hidden_shows_in_no_answer() {
    let mut bads = 0;
    for seed in 0..env("AHEAD_WORLDS", 2) {
        let seed = env("AHEAD_SEED", 1) * 1000 + seed;
        let worlds = [0, 13, 60, 200].map(|extra| world(&mut Rng(seed), extra));
        let mut rng = Rng(seed ^ 99);
        OFF.set(false);
        parallel::OFF.set(false);
        for at in 0..80 {
            let query = if at % 2 == 0 {
                grouped(&mut rng)
            } else {
                asked(&mut rng)
            };
            for which in 1..4 {
                let all: Vec<_> = worlds
                    .iter()
                    .map(|(_, db)| rows(&mut open(db, which), &query))
                    .collect();
                if all.iter().any(|a| a != &all[0]) {
                    bads += 1;
                    if bads < 8 {
                        let o = all.iter().find(|a| *a != &all[0]).unwrap();
                        let d = all[0]
                            .as_ref()
                            .ok()
                            .zip(o.as_ref().ok())
                            .and_then(|(p, o)| p.iter().zip(o).find(|(p, o)| p != o));
                        eprintln!(
                            "SIZE {which}: {query}\n {d:?} {:?} {:?}",
                            all[0].as_ref().err(),
                            o.as_ref().err()
                        );
                    }
                }
            }
        }
    }
    assert_eq!(bads, 0);
}
