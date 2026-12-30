//! Whatever the order and the starts, a `MATCH` gives the same rows: random queries over random
//! graphs are planned as written, by chance, and as the engine does.
use crate::{Out, QueryTransaction};
use brainwire_core::acl::{NodeAcl, ReadVisibility};
use brainwire_core::value::Value;
use brainwire_store::db::{Database, Resources, StoreConfig};
use brainwire_store::graph::{merge_edge, merge_keyed_edge, merge_node, set_node_acl};
use std::cell::Cell;
use std::collections::BTreeMap;

#[derive(Clone, Copy, PartialEq)]
enum Choice {
    Engine,
    /// The first pattern left, from its first node of the best access.
    Written,
    Chance(u64),
}

thread_local! {
    static CHOICE: Cell<Choice> = const { Cell::new(Choice::Engine) };
}

pub(super) fn chosen(len: usize, written: impl Fn() -> usize) -> Option<usize> {
    CHOICE.with(|choice| match choice.get() {
        Choice::Engine => None,
        Choice::Written => Some(written()),
        Choice::Chance(state) => {
            let mut rng = Rng(state);
            let at = rng.below(len);
            choice.set(Choice::Chance(rng.0));
            Some(at)
        }
    })
}

pub(in crate::exec) struct Rng(pub u64);

impl Rng {
    pub fn below(&mut self, n: usize) -> usize {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        ((z ^ (z >> 31)) % n as u64) as usize
    }
    pub fn pick(&mut self, items: &[&'static str]) -> &'static str {
        items[self.below(items.len())]
    }
}

/// Nodes named `a0`, `b0`...; `hidden` ones are for bob only.
pub(in crate::exec) fn graph(rng: &mut Rng, hidden: bool) -> (tempfile::TempDir, Database) {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path(), &Resources::new(StoreConfig::for_tests())).unwrap();
    let schema = r#"{"version":"1","nodes":[
        {"label":"A","properties":["k","j"],"indexed_fields":["k"]},
        {"label":"B","properties":["k","j"]},{"label":"C","properties":["k","j"]}],"edges":[
        {"type":"R","from":{"label":"A"},"to":{"label":"B"}},
        {"type":"R","from":{"label":"B"},"to":{"label":"B"}},
        {"type":"S","from":{"label":"B"},"to":{"label":"C"}},
        {"type":"T","from":{"label":"C"},"to":{"label":"A"}},
        {"type":"P","from":{"label":"B"},"to":{"label":"B"},"properties":["at"],
         "merge_key_fields":["at"]}]}"#;
    let catalog = db
        .apply_ontology(&serde_json::from_str(schema).unwrap())
        .unwrap();
    let mut tx = db.begin();
    let mut nodes: BTreeMap<&str, Vec<_>> = BTreeMap::new();
    // One label is often much larger than another, so the counts have something to say.
    for label in ["A", "B", "C"] {
        for i in 0..1 + rng.below(10) {
            let small = |rng: &mut Rng| Value::Int(rng.below(3) as i64);
            let props = BTreeMap::from([("k".into(), small(rng)), ("j".into(), small(rng))]);
            let name = format!("{}{i}", label.to_lowercase());
            let id = merge_node(&mut tx, &catalog, label, &name, &props).unwrap();
            let reader = if hidden && rng.below(3) == 0 {
                "bob"
            } else {
                "alice"
            };
            let acl = NodeAcl {
                allow: vec![reader.into()],
                ..NodeAcl::default()
            };
            set_node_acl(&mut tx, id, &acl).unwrap();
            nodes.entry(label).or_default().push(id);
        }
    }
    for (ty, from, to) in [
        ("R", "A", "B"),
        ("R", "B", "B"),
        ("S", "B", "C"),
        ("T", "C", "A"),
    ] {
        for _ in 0..rng.below(14) {
            let from = nodes[from][rng.below(nodes[from].len())];
            let to = nodes[to][rng.below(nodes[to].len())];
            merge_edge(&mut tx, &catalog, from, ty, to, &BTreeMap::new()).unwrap();
        }
    }
    // Several from one node to another, and from a node to itself.
    for at in 0..rng.below(14) {
        let [from, to] = [0; 2].map(|_| nodes["B"][rng.below(nodes["B"].len())]);
        let props = BTreeMap::from([("at".into(), Value::Str(format!("k{at}")))]);
        let control = |_| Ok::<(), brainwire_store::graph::GraphError>(());
        merge_keyed_edge(&mut tx, &catalog, from, "P", to, false, &props, control).unwrap();
    }
    tx.commit().unwrap();
    (dir, db)
}

const VARS: [&str; 5] = ["u", "v", "w", "x", "y"];

fn node(rng: &mut Rng, used: &mut Vec<&'static str>) -> String {
    let var = rng.pick(&VARS);
    let var = if rng.below(6) == 0 { "" } else { var };
    if !var.is_empty() && !used.contains(&var) {
        used.push(var);
    }
    let label = rng.pick(&["", "", ":A", ":B", ":C", ":A|B", ":B|C"]);
    let props = rng.pick(&[
        "",
        "",
        "",
        " {k: 1}",
        " {entity_id: 'b1'}",
        " {k: $k, j: 0}",
    ]);
    format!("({var}{label}{props})")
}

/// Patterns that share variables, a filter on some of them, maybe behind what a first `MATCH`
/// binds, and every variable counted.
pub(in crate::exec) fn query(rng: &mut Rng) -> String {
    let mut used = vec![];
    let mut query = String::new();
    if rng.below(2) == 0 {
        query += rng.pick(&[
            "MATCH (u:A {k: 1}) ",
            "MATCH (v:B) WITH v, 1 AS one ",
            "MATCH (u:C)-->(v) ",
            "MATCH (y:B {entity_id: 'b1'}) ",
        ]);
        used.extend(VARS.iter().filter(|v| query.contains(&format!("({v}"))));
    }
    query += rng.pick(&["MATCH ", "MATCH ", "OPTIONAL MATCH "]);
    let mut paths = vec![];
    for at in 0..1 + rng.below(3) {
        query += if at > 0 { ", " } else { "" };
        if rng.below(5) == 0 {
            query += &format!("p{at} = ");
            paths.push(format!("length(p{at})"));
        }
        query += &node(rng, &mut used);
        for _ in 0..rng.below(3) {
            query += rng.pick(&[
                "-[:R]->",
                "<-[:R]-",
                "-->",
                "<-[:S]-",
                "-[:S]->",
                "--",
                "-[:P]-",
                "-[:T]->",
                "-[:R*1..2]->",
                "<-[:R*0..2]-",
            ]);
            query += &node(rng, &mut used);
        }
    }
    let var = |rng: &mut Rng, used: &[&'static str]| match used.is_empty() {
        true => "$k + 0".into(),
        false => format!("{}.{}", rng.pick(used), rng.pick(&["k", "j"])),
    };
    let tests: Vec<String> = (0..rng.below(4))
        .map(|_| {
            let (a, b) = (var(rng, &used), var(rng, &used));
            match rng.below(6) {
                0 => format!("{a} = {b}"),
                1 => format!("{a} IN [0, $k, null]"),
                2 => format!("({a} > 0 OR {b} = 1)"),
                3 => format!("{a} <> 2"),
                4 if used.len() > 1 => format!(
                    "{}({})-->({})",
                    rng.pick(&["", "NOT "]),
                    rng.pick(&used),
                    rng.pick(&used)
                ),
                _ => format!("{a} = 1"),
            }
        })
        .collect();
    if !tests.is_empty() {
        query += &format!(" WHERE {}", tests.join(" AND "));
    }
    let ids = used.iter().map(|v| format!("{v}.entity_id AS {v}"));
    let columns: Vec<String> = ids.chain(paths).chain(["count(*) AS n".into()]).collect();
    format!("{query} RETURN {}", columns.join(", "))
}

pub(in crate::exec) fn begin<'d>(db: &'d Database, reader: Option<&str>) -> QueryTransaction<'d> {
    let tx = QueryTransaction::begin(db).unwrap();
    let Some(reader) = reader else {
        return tx;
    };
    let policy = ReadVisibility {
        principals: vec![reader.into()],
        ..Default::default()
    };
    tx.with_read_visibility(policy).unwrap()
}

fn answer(
    db: &Database,
    reader: Option<&str>,
    query: &str,
    choice: Choice,
) -> Result<Vec<String>, String> {
    let mut tx = begin(db, reader);
    CHOICE.with(|c| c.set(choice));
    let rows = rows(&mut tx, query);
    CHOICE.with(|c| c.set(Choice::Engine));
    let mut rows = rows?;
    rows.sort();
    Ok(rows)
}

/// The rows of `query` in the order they come.
pub(in crate::exec) fn rows(tx: &mut QueryTransaction, query: &str) -> Result<Vec<String>, String> {
    let out = tx.run(query, &BTreeMap::from([("k".into(), Value::Int(1))]));
    let row = |row: Vec<Out>| format!("{row:?}");
    Ok(out
        .map_err(|e| e.to_string())?
        .rows
        .into_iter()
        .map(row)
        .collect())
}

#[test]
fn a_match_gives_the_same_rows_in_any_order_from_any_start() {
    let cases = std::env::var("PLAN_ORDER_CASES").map_or(1500, |n| n.parse().unwrap());
    let mut rng = Rng(std::env::var("PLAN_ORDER_SEED").map_or(1, |n| n.parse().unwrap()));
    let (mut found, mut moved) = (0, 0);
    for case in 0..cases / 50 {
        let (_dir, db) = graph(&mut rng, case % 4 != 0);
        for _ in 0..50 {
            let query = query(&mut rng);
            for reader in [None, Some("alice")] {
                let written = answer(&db, reader, &query, Choice::Written);
                let engine = answer(&db, reader, &query, Choice::Engine);
                assert_eq!(engine, written, "{reader:?}: {query}");
                let any = Choice::Chance(rng.below(1 << 30) as u64);
                assert_eq!(
                    answer(&db, reader, &query, any),
                    written,
                    "{reader:?} by chance: {query}"
                );
                found += usize::from(written.as_ref().is_ok_and(|rows| rows.len() > 1));
                let explain = format!("EXPLAIN {query}");
                moved += usize::from(
                    answer(&db, reader, &explain, Choice::Written)
                        != answer(&db, reader, &explain, Choice::Engine),
                );
            }
        }
    }
    // The queries answer something, and the engine does choose.
    assert!(found > cases / 5 && moved > cases / 10, "{found} {moved}");
}

/// What a restricted reader cannot see must not choose its plan: it is the same with more hidden
/// nodes, while a reader of everything starts where there is less to read.
#[test]
fn the_plan_of_a_restricted_reader_does_not_follow_the_counts() {
    let plans = |extra: usize| {
        let (_dir, db) = graph(&mut Rng(3), true);
        let catalog = db.catalog().unwrap().unwrap();
        let mut tx = db.begin();
        for i in 0..extra {
            let id =
                merge_node(&mut tx, &catalog, "B", &format!("x{i}"), &BTreeMap::new()).unwrap();
            let acl = NodeAcl {
                allow: vec!["bob".into()],
                ..NodeAcl::default()
            };
            set_node_acl(&mut tx, id, &acl).unwrap();
        }
        tx.commit().unwrap();
        let query = "EXPLAIN MATCH (b:B)-[:S]->(c:C) RETURN count(*)";
        [Some("alice"), None].map(|reader| answer(&db, reader, query, Choice::Engine).unwrap())
    };
    let (few, many) = (plans(0), plans(500));
    assert_eq!(few[0], many[0]);
    assert_ne!(few[1], many[1]);
}
