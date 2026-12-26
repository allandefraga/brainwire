//! Every query is asked three times: of a label with an index on `p`, of one with the same nodes
//! and no index, and of the first after a WITH, which leaves the ordered index out.
use super::SERVED;
use crate::{ExecError, ExecutionLimits, Out, QueryMemoryPool, QueryTransaction};
use brainwire_core::acl::{NodeAcl, PropertyRule, ReadVisibility};
use brainwire_core::temporal::{Temporal, Zone};
use brainwire_core::{schema::GraphMapping, value::Value};
use brainwire_store::db::{Database, Resources, StoreConfig};
use brainwire_store::graph::{check_invariants, merge_node, set_node_acl};
use brainwire_store::txn::{Cf, Txn};
use std::collections::BTreeMap;
use std::sync::Arc;

type Params = BTreeMap<String, Value>;
type Answer = Result<Vec<Vec<Out>>, String>;

/// One node: `p`, `k` and who reads it. `None` leaves the property out.
struct Doc(Option<Value>, i64, &'static str);

/// `older`: the index has the form of v0.45.
fn setup(older: bool) -> (tempfile::TempDir, Database) {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path(), &Resources::new(StoreConfig::for_tests())).unwrap();
    let schema: GraphMapping = serde_json::from_str(
        r#"{"version":"1","nodes":[
            {"label":"D","properties":["p","k"],"indexed_fields":["p"]},
            {"label":"E","properties":["p","k"]}],"edges":[]}"#,
    )
    .unwrap();
    let mut catalog = db.apply_ontology(&schema).unwrap();
    if older {
        catalog.node_types[0].extended_indexes.clear();
        let mut tx = db.begin();
        let bytes = serde_json::to_vec(&catalog).unwrap();
        tx.put(Cf::Meta, b"catalog".to_vec(), bytes);
        tx.commit().unwrap();
    }
    (dir, db)
}

fn write(db: &Database, tx: &mut Txn<'_>, docs: &[Doc], from: usize) {
    let catalog = db.catalog().unwrap().unwrap();
    for label in ["D", "E"] {
        for (i, Doc(p, k, reader)) in docs.iter().enumerate() {
            let mut props = Params::from([("k".into(), Value::Int(*k))]);
            props.extend(p.clone().map(|p| ("p".into(), p)));
            let name = format!("n{:05}", from + i);
            let id = merge_node(tx, &catalog, label, &name, &props).unwrap();
            let acl = NodeAcl {
                allow: vec![(*reader).into()],
                ..NodeAcl::default()
            };
            set_node_acl(tx, id, &acl).unwrap();
        }
    }
}

fn load(older: bool, docs: &[Doc]) -> (tempfile::TempDir, Database) {
    let (dir, db) = setup(older);
    let mut tx = db.begin();
    write(&db, &mut tx, docs, 0);
    tx.commit().unwrap();
    check_invariants(&db).unwrap();
    (dir, db)
}

fn reader(name: &str) -> ReadVisibility {
    ReadVisibility {
        principals: vec![name.into()],
        ..ReadVisibility::default()
    }
}

/// The answer of `query`, which must be the same all three ways, and whether an ordered index
/// gave it. `L` stands for the label.
fn ask(tx: &mut QueryTransaction<'_>, query: &str, params: &Params) -> (Answer, bool) {
    let mut run = |query: &str| -> Answer {
        tx.run(query, params)
            .map(|out| out.rows)
            .map_err(|e| e.to_string())
    };
    let before = SERVED.with(|served| served.get());
    let answer = run(&query.replace(":L", ":D"));
    let served = SERVED.with(|served| served.get()) - before;
    let text = |answer: &Answer| format!("{answer:?}");
    let scanned = run(&query.replace(":L", ":E"));
    assert_eq!(text(&answer), text(&scanned), "{query} {params:?}");
    let usual = run(&format!("WITH 1 AS one {}", query.replace(":L", ":D")));
    assert_eq!(text(&answer), text(&usual), "{query} {params:?}");
    assert_eq!(SERVED.with(|n| n.get()), before + served, "{query}");
    (answer, served > 0)
}

fn names(answer: Answer) -> Vec<String> {
    let name = |row: Vec<Out>| match &row[0] {
        Out::Value(Value::Str(name)) => name.clone(),
        other => panic!("{other:?}"),
    };
    answer.unwrap().into_iter().map(name).collect()
}

/// The first column, and whether an ordered index gave it.
fn page(db: &Database, who: Option<ReadVisibility>, query: &str) -> (Vec<String>, bool) {
    let mut tx = QueryTransaction::begin(db).unwrap();
    if let Some(who) = who {
        tx = tx.with_read_visibility(who).unwrap();
    }
    let (answer, served) = ask(&mut tx, query, &Params::new());
    (names(answer), served)
}

fn served(db: &Database, query: &str) -> bool {
    page(db, None, query).1
}

fn docs(values: impl IntoIterator<Item = Value>) -> Vec<Doc> {
    let doc = |p| Doc(Some(p), 0, "ana");
    values.into_iter().map(doc).collect()
}

fn n(these: &[usize]) -> Vec<String> {
    these.iter().map(|i| format!("n{i:05}")).collect()
}

struct Rng(u64);
impl Rng {
    fn below(&mut self, n: usize) -> usize {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        ((z ^ (z >> 31)) % n as u64) as usize
    }
    fn pick<'a, T>(&mut self, items: &'a [T]) -> &'a T {
        &items[self.below(items.len())]
    }
}

fn numbers() -> Vec<Value> {
    let ints = [i64::MIN, i64::MIN + 1, -7, -1, 0, 1, 2, 7, 1 << 53];
    let floats = [
        -0.0,
        0.5,
        -0.5,
        1.0,
        1.5,
        -1.5,
        -1.25,
        1e-300,
        9_007_199_254_740_992.0,
        9.3e18,
        -9.3e18,
        1e300,
        -1e300,
        f64::INFINITY,
        f64::NEG_INFINITY,
    ];
    let more = [(1 << 53) + 1, i64::MAX - 1, i64::MAX];
    let ints = ints.into_iter().chain(more).map(Value::Int);
    ints.chain(floats.map(Value::Float)).collect()
}

fn texts() -> Vec<Value> {
    let head = "a".repeat(255);
    let mut texts: Vec<String> = ["", "a", "a\0", "a\u{1}", "ab", "b", "\u{e9}"]
        .map(String::from)
        .to_vec();
    for end in [
        "", "a", "aa", "ab", "a\0", "a\0b", "aZ long", "b", "b1", "b0",
    ] {
        texts.push(format!("{head}{end}"));
    }
    texts.into_iter().map(Value::Str).collect()
}

fn instants() -> Vec<Value> {
    let mut all = vec![];
    let zones = ["America/Sao_Paulo", "Europe/Berlin", "UTC"].map(Zone::read);
    for seconds in [-1, 0, 1, 1_700_000_000] {
        for (offset, zone) in [(0, None), (-10_800, None), (3_600, None)]
            .into_iter()
            .chain(zones.map(|zone| (0, zone)))
        {
            let offset = zone.map_or(offset, |zone: Zone| zone.offset_at(seconds).unwrap());
            all.push(Temporal::DateTime {
                seconds,
                nanos: 5,
                offset,
                zone,
            });
        }
        all.push(Temporal::LocalDateTime { seconds, nanos: 5 });
        all.push(Temporal::Date(seconds.clamp(-9, 9)));
        for offset in [0, 3_600, -3_600] {
            all.push(Temporal::Time {
                nanos: 43_200_000_000_000 + i64::from(offset) * 1_000_000_000 + seconds.min(9),
                offset,
            });
        }
        all.push(Temporal::LocalTime(seconds.clamp(0, 9)));
    }
    all.into_iter().map(Value::Temporal).collect()
}

/// What an index has no order for.
fn others() -> Vec<Value> {
    let hours = |days, seconds| {
        Value::Temporal(Temporal::Duration {
            months: 0,
            days,
            seconds,
            nanos: 0,
        })
    };
    vec![
        Value::List(vec![]),
        Value::List(vec![Value::Null]),
        Value::List(vec![Value::Int(1), Value::Str("a".into())]),
        Value::List((0..300).map(Value::Int).collect()),
        Value::Map(Params::from([("a".into(), Value::Int(1))])),
        Value::Float(f64::NAN),
        hours(1, 0),
        hours(0, 90_000),
    ]
}

fn a_query(rng: &mut Rng) -> String {
    let mut tests = vec![];
    match rng.below(9) {
        0 | 1 => {}
        2 | 3 => tests.push("n.p IS NOT NULL".to_string()),
        4 | 5 => tests.push(format!("n.p {} $a", rng.pick(&["<", "<=", ">", ">="]))),
        6 => tests.push("n.p >= $a AND $b > n.p".into()),
        7 => tests.push("n.p STARTS WITH $a".into()),
        _ => tests.push("n.p = $a".into()),
    }
    if rng.below(3) == 0 {
        let more = ["n.k = 1", "n.k > 90", "n.k IS NOT NULL OR n.p > 1"];
        tests.push(format!("({})", rng.pick(&more)));
    }
    let test = match tests.is_empty() {
        true => String::new(),
        false => format!("WHERE {}", tests.join(" AND ")),
    };
    let way = *rng.pick(&["", " DESC"]);
    let then = *rng.pick(&["", ", id", ", id DESC", ", k, id DESC", ", k DESC"]);
    let page = match rng.below(4) {
        0 => format!("SKIP {} LIMIT {}", rng.below(5), rng.below(9)),
        _ => format!("LIMIT {}", rng.below(12)),
    };
    let columns = "n.entity_id AS id, n.k AS k, n.p AS p";
    match rng.below(12) {
        0 => format!("MATCH (n:L) {test} RETURN DISTINCT n.p AS p ORDER BY p{way} {page}"),
        1 => format!("MATCH (n:L) {test} RETURN n.p AS p, count(*) ORDER BY p{way} {page}"),
        2 => format!("OPTIONAL MATCH (n:L) {test} RETURN {columns} ORDER BY p{way}{then} {page}"),
        3 => format!("MATCH (n:L) {test} WITH n, n.entity_id AS id, n.k AS k ORDER BY n.p{way}{then} {page} RETURN id, n.p"),
        4 => format!("MATCH (n:L) {test} RETURN n.entity_id AS id, n.k AS p, n.p AS k ORDER BY p{way}, id {page}"),
        5 => format!("MATCH (n:L) {test} RETURN n.entity_id AS id, n.k AS k ORDER BY n.p{way}{then} {page}"),
        6 => format!("MATCH (n:L) {test} RETURN n.entity_id AS id, n.p AS n, n.k AS k ORDER BY n{way}{then} {page}"),
        7 => format!("MATCH (n:L) {test} WITH {{p: n.k}} AS n, n.entity_id AS id, n.k AS k ORDER BY n.p{way}, id {page} RETURN id"),
        8 => format!("MATCH (n:L) {test} RETURN {columns} ORDER BY n.p IS NULL{way}, id {page}"),
        _ => format!("MATCH (n:L) {test} RETURN {columns} ORDER BY p{way}{then} {page}"),
    }
}

/// Random graphs, pages and readers; `TOPK_CASES` and `TOPK_SEED` explore further.
#[test]
fn random_pages_answer_alike_with_and_without_the_index() {
    let env = |name: &str, default: u64| {
        let value = std::env::var(name).ok().and_then(|v| v.parse().ok());
        value.unwrap_or(default)
    };
    let first = env("TOPK_SEED", 1);
    let (mut asked, mut by_index) = (0, 0);
    for seed in first..first + env("TOPK_CASES", 60) {
        let mut rng = Rng(seed);
        let mut pool = match rng.below(6) {
            0 | 1 => numbers(),
            2 => texts(),
            3 => instants(),
            _ => [
                numbers(),
                texts(),
                instants(),
                vec![Value::Bool(true), Value::Bool(false)],
            ]
            .concat(),
        };
        if rng.below(3) == 0 {
            pool.extend(others());
        }
        let (nulls, crowd) = (rng.below(3), [40, 40, 300][rng.below(3)]);
        let doc = |rng: &mut Rng| {
            let p = match rng.below(12) {
                0 if nulls > 0 => None,
                1 if nulls > 1 => Some(Value::Null),
                _ => Some(rng.pick(&pool).clone()),
            };
            Doc(p, rng.below(3) as i64, rng.pick(&["ana", "bob", "bob"]))
        };
        let mut docs: Vec<Doc> = (0..crowd).map(|_| doc(&mut rng)).collect();
        let (_dir, db) = load(rng.below(4) == 0, &docs);
        for who in ["", "ana"] {
            let mut tx = QueryTransaction::begin(&db).unwrap();
            if who.is_empty() {
                // Of its own, not committed: more nodes, others moved and others gone.
                docs = (0..crowd / 4).map(|_| doc(&mut rng)).collect();
                write(&db, tx.txn.as_mut().unwrap(), &docs, crowd * 7 / 8);
                for label in ["D", "E"] {
                    let gone =
                        format!("MATCH (n:{label}) WHERE n.entity_id < 'n00006' DETACH DELETE n");
                    tx.run(&gone, &Params::new()).unwrap();
                }
            } else {
                tx = tx.with_read_visibility(reader(who)).unwrap();
            }
            for _ in 0..40 {
                let params = Params::from(["a", "b"].map(|n| (n.into(), rng.pick(&pool).clone())));
                let query = a_query(&mut rng);
                by_index += usize::from(ask(&mut tx, &query, &params).1);
                asked += 1;
            }
        }
    }
    eprintln!("{by_index} of {asked} from the index");
    assert!(by_index * 7 > asked, "{by_index} of {asked}");
}

const ASC: &str = "RETURN n.entity_id ORDER BY n.p LIMIT 3";
const DESC: &str = "RETURN n.entity_id ORDER BY n.p DESC LIMIT 3";

#[test]
fn nodes_without_a_value_come_where_null_does() {
    let mut all = docs((0..9).map(Value::Int));
    all.extend([Doc(None, 0, "ana"), Doc(Some(Value::Null), 0, "ana")]);
    let (_dir, db) = load(false, &all);
    let ask = |query: String| page(&db, None, &query);
    assert_eq!(ask(format!("MATCH (n:L) {ASC}")), (n(&[0, 1, 2]), true));
    // They come first here, and the index has no entry that says so.
    assert_eq!(ask(format!("MATCH (n:L) {DESC}")), (n(&[9, 10, 8]), false));
    let with = |test: &str| format!("MATCH (n:L) WHERE {test} {DESC}");
    let last = (n(&[8, 7, 6]), true);
    assert_eq!(ask(with("n.p IS NOT NULL")), last);
    assert_eq!(ask(with("n.p > 1")), last);
    assert_eq!(ask(with("n.k IS NOT NULL")).0, n(&[9, 10, 8]));
    // Fewer values than rows: null fills the page, unless the query leaves it out.
    let rows = "RETURN n.entity_id ORDER BY n.p SKIP 7 LIMIT 5";
    assert_eq!(
        ask(format!("MATCH (n:L) {rows}")),
        (n(&[7, 8, 9, 10]), false)
    );
    let rest = ask(format!("MATCH (n:L) WHERE n.p IS NOT NULL {rows}"));
    assert_eq!(rest, (n(&[7, 8]), true));
}

#[test]
fn every_node_tied_with_the_last_row_is_read() {
    let doc = |i: i64| Doc(Some(Value::Int(i / 10)), -i, "ana");
    let (_dir, db) = load(false, &(0..40).map(doc).collect::<Vec<_>>());
    for (way, best) in [("", [9, 8]), (" DESC", [39, 38])] {
        let query =
            format!("MATCH (n:L) WHERE n.p >= 0 RETURN n.entity_id ORDER BY n.p{way}, n.k LIMIT 2");
        assert_eq!(page(&db, None, &query), (n(&best), true));
    }
    // Equal in every key: the order of a scan, both ways.
    assert_eq!(
        page(&db, None, &format!("MATCH (n:L) WHERE n.p > 0 {DESC}")),
        (n(&[30, 31, 32]), true)
    );
}

#[test]
fn a_value_without_an_order_in_the_index_leaves_the_page_to_a_scan() {
    for other in others() {
        let mut all = docs((0..9).map(Value::Int));
        all.push(Doc(Some(other.clone()), 0, "bob"));
        let (_dir, db) = load(false, &all);
        let not_null = |page: &str| format!("MATCH (n:L) WHERE n.p IS NOT NULL {page}");
        for query in [format!("MATCH (n:L) {ASC}"), not_null(ASC), not_null(DESC)] {
            assert!(!served(&db, &query), "{other:?}: {query}");
            // To a reader who is not shown the node it is not there.
            assert!(
                page(&db, Some(reader("ana")), &query).1,
                "{other:?}: {query}"
            );
        }
        assert!(served(&db, &format!("MATCH (n:L) WHERE n.p < 7 {DESC}")));
    }
}

#[test]
fn values_of_any_type_come_in_the_order_of_the_language() {
    let every = [
        numbers(),
        instants(),
        texts(),
        vec![Value::Bool(true), Value::Bool(false)],
    ]
    .concat();
    for (values, older) in [
        (&every, false),
        (&numbers(), true),
        (&texts(), true),
        (&instants(), true),
    ] {
        let (_dir, db) = load(older, &docs(values.clone()));
        let mut tx = QueryTransaction::begin(&db).unwrap();
        for way in ["", " DESC"] {
            for skip in 0..values.len() {
                let page = format!("RETURN n.entity_id ORDER BY n.p{way} SKIP {skip} LIMIT 1");
                let query = format!("MATCH (n:L) WHERE n.p IS NOT NULL {page}");
                // An index of v0.45 leaves out values, so it only answers for a range.
                let served = ask(&mut tx, &query, &Params::new()).1;
                assert_eq!(served, !older && skip < 64, "{query}");
                let query = format!("MATCH (n:L) WHERE n.p >= $a AND n.p <= $b {page}");
                let bounds = [&values[skip], &values[(skip * 7) % values.len()]];
                let bounds = ["a", "b"].into_iter().zip(bounds);
                let _ = ask(
                    &mut tx,
                    &query,
                    &bounds.map(|(n, v)| (n.into(), v.clone())).collect(),
                );
            }
        }
    }
    // The infinities are not in the index of v0.45.
    let (_dir, db) = load(true, &docs([1.5, f64::INFINITY, 2.5].map(Value::Float)));
    let (rows, served) = page(&db, None, &format!("MATCH (n:L) WHERE n.p > 1 {DESC}"));
    assert_eq!((rows, served), (n(&[1, 2, 0]), false));
}

#[test]
fn only_a_plain_page_of_one_label_reads_the_index_in_order() {
    let (_dir, db) = load(false, &docs((0..9).map(Value::Int)));
    for (query, by_index) in [
        (
            "MATCH (n:L) RETURN n.entity_id AS id, n.p AS p ORDER BY p LIMIT 3",
            true,
        ),
        (
            "MATCH (n:L) RETURN n.entity_id AS id, n.p AS n ORDER BY n LIMIT 3",
            true,
        ),
        (
            "MATCH (n:L) WHERE 3 <= n.p RETURN n.entity_id ORDER BY n.p SKIP 1 LIMIT 3",
            true,
        ),
        (
            "MATCH (n:L) WITH n ORDER BY n.p LIMIT 3 RETURN n.entity_id, n.k",
            true,
        ),
        (
            "MATCH (n:L) WHERE n.k = 0 RETURN n.entity_id ORDER BY n.p LIMIT 3",
            true,
        ),
        ("MATCH (n:L) RETURN n.entity_id ORDER BY n.p LIMIT 0", false),
        ("MATCH (n:L) RETURN n.entity_id ORDER BY n.p", false),
        (
            "MATCH (n:L) RETURN n.entity_id ORDER BY n.k, n.p LIMIT 3",
            false,
        ),
        (
            "MATCH (n:L) RETURN n.entity_id ORDER BY -n.p LIMIT 3",
            false,
        ),
        (
            "MATCH (n:L) RETURN DISTINCT n.p ORDER BY n.p LIMIT 3",
            false,
        ),
        (
            "MATCH (n:L) RETURN n.p, count(*) ORDER BY n.p LIMIT 3",
            false,
        ),
        (
            "OPTIONAL MATCH (n:L) WHERE n.p > 20 RETURN n.p ORDER BY n.p LIMIT 3",
            false,
        ),
        (
            "UNWIND [2, 1] AS x MATCH (n:L) WHERE n.p > x RETURN n.p ORDER BY n.p LIMIT 3",
            false,
        ),
        ("MATCH (m:E) WITH count(*) - 5 AS x MATCH (n:L) WHERE n.p > 0 AND n.k < x RETURN n.p ORDER BY n.p LIMIT 3", false),
        (
            "MATCH (n:L), (m:L) RETURN n.p ORDER BY n.p, m.p LIMIT 3",
            false,
        ),
        // The name of the node may stand for something else by the time rows are sorted.
        (
            "MATCH (n:L) WITH {p: -n.p} AS n ORDER BY n.p LIMIT 3 RETURN n.p",
            false,
        ),
        (
            "MATCH (n:L) RETURN n.k AS p, n.p AS q ORDER BY p, q LIMIT 3",
            false,
        ),
    ] {
        let mut tx = QueryTransaction::begin(&db).unwrap();
        let answer = ask(&mut tx, query, &Params::new());
        assert_eq!((answer.0.is_ok(), answer.1), (true, by_index), "{query}");
    }
    let mut tx = QueryTransaction::begin(&db).unwrap();
    let page = Params::from([("s".into(), Value::Int(2)), ("l".into(), Value::Int(3))]);
    let (answer, by_index) = ask(
        &mut tx,
        "MATCH (n:L) RETURN n.entity_id ORDER BY n.p SKIP $s LIMIT $l",
        &page,
    );
    assert_eq!((names(answer), by_index), (n(&[2, 3, 4]), true));
}

#[test]
fn a_page_reads_its_own_writes_its_snapshot_and_no_index_under_construction() {
    let (_dir, db) = load(false, &docs((0..9).map(Value::Int)));
    let query = format!("MATCH (n:L) {ASC}");
    let mut own = QueryTransaction::begin(&db).unwrap();
    let mut old = QueryTransaction::begin(&db).unwrap();
    for label in ["D", "E"] {
        for write in [
            "MATCH (n:L {entity_id: 'n00000'}) SET n.p = 100",
            "MATCH (n:L {entity_id: 'n00001'}) DELETE n",
            "CREATE (:L {entity_id: 'n1', p: 2.5, k: 0})",
        ] {
            own.run(&write.replace(":L", &format!(":{label}")), &Params::new())
                .unwrap();
        }
    }
    let new = ["n00002", "n1", "n00003"].map(String::from).to_vec();
    let (answer, served) = ask(&mut own, &query, &Params::new());
    assert_eq!((names(answer), served), (new.clone(), true));
    own.commit().unwrap();
    let (answer, served) = ask(&mut old, &query, &Params::new());
    assert_eq!((names(answer), served), (n(&[0, 1, 2]), true));
    assert_eq!(page(&db, None, &query), (new.clone(), true));

    let mut ddl = QueryTransaction::begin(&db).unwrap();
    ddl.run("CREATE INDEX late FOR (n:D) ON (n.k)", &Params::new())
        .unwrap();
    ddl.commit().unwrap();
    let by_k = "MATCH (n:L) WHERE n.k IS NOT NULL RETURN n.entity_id ORDER BY n.k, n.p LIMIT 3";
    assert_eq!(page(&db, None, by_k), (new.clone(), false));
    db.build_pending_indexes().unwrap();
    assert_eq!(page(&db, None, by_k), (new, true));
}

/// 200 nodes hidden from `ana` come before her 20.
fn mostly_hidden() -> Vec<Doc> {
    let doc = |i: i64| {
        Doc(
            Some(Value::Int(i)),
            i % 7,
            if i < 200 { "bob" } else { "ana" },
        )
    };
    (0..220).map(doc).collect()
}

#[test]
fn a_walk_that_finds_too_little_ends_and_answers_the_same() {
    let (_dir, db) = load(false, &mostly_hidden());
    let ana = || Some(reader("ana"));
    let ask = |query: &str| page(&db, ana(), query);
    assert_eq!(
        ask(&format!("MATCH (n:L) WHERE n.p >= 0 {ASC}")),
        (n(&[200, 201, 202]), false)
    );
    assert_eq!(
        ask(&format!("MATCH (n:L) WHERE n.p >= 0 {DESC}")),
        (n(&[219, 218, 217]), true)
    );
    assert_eq!(ask(&format!("MATCH (n:L) WHERE n.p < 200 {ASC}")).0, n(&[]));
    // The same bound for rows that a filter rejects, and for one long tie.
    assert_eq!(
        page(&db, None, &format!("MATCH (n:L) WHERE n.k > 9 {ASC}")),
        (vec![], false)
    );
    let (_dir, db) = load(false, &docs((0..200).map(|i| Value::Bool(i % 2 == 0))));
    assert_eq!(
        page(&db, None, &format!("MATCH (n:L) {ASC}")),
        (n(&[1, 3, 5]), false)
    );
}

/// An answer or an error must not tell a reader that a walk met many hidden nodes.
#[test]
fn hidden_nodes_do_not_decide_between_an_answer_and_an_error() {
    let mut full = mostly_hidden();
    for (i, Doc(p, ..)) in full.iter_mut().enumerate() {
        *p = Some(Value::Str(format!("{i:03}")));
    }
    // One visible row past the page is too large for the limit below.
    full[219].0 = Some(Value::Str("x".repeat(100_000)));
    let left: Vec<Doc> = full.drain(200..).collect();
    full.extend(left.iter().map(|Doc(p, k, who)| Doc(p.clone(), *k, who)));
    let ((_a, full), (_b, never)) = (load(false, &full), load(false, &left));
    let limits = ExecutionLimits {
        memory_bytes: 96 << 10,
        timeout: None,
    };
    for query in [
        "MATCH (n:D) RETURN n.p + 0 ORDER BY n.p DESC LIMIT 3",
        "MATCH (n:D) WHERE 1 / (n.k - 1) < 9 RETURN n.p ORDER BY n.p LIMIT 1",
        "MATCH (n:D) WHERE n.p <> 'a' RETURN n.p ORDER BY n.p LIMIT 3",
        "MATCH (n:D) RETURN n.p ORDER BY n.p LIMIT 3",
        "MATCH (n:D) RETURN n.p ORDER BY n.p LIMIT 30",
        "MATCH (n:D) WHERE n.p <> 'a' RETURN -n.p ORDER BY n.p LIMIT 3",
    ] {
        let answer = |db: &Database| {
            let pool = Arc::new(QueryMemoryPool::new(1 << 20));
            let tx = QueryTransaction::begin_with_pool(db, limits, pool).unwrap();
            let mut tx = tx.with_read_visibility(reader("ana")).unwrap();
            let rows = tx.run(query, &Params::new()).map(|out| out.rows);
            format!("{:?}", rows.map_err(|e| e.to_string()))
        };
        assert_eq!(answer(&full), answer(&never), "{query}");
    }
}

#[test]
fn a_hidden_value_is_null_wherever_the_index_has_it() {
    let (_dir, db) = load(false, &docs((0..9).map(Value::Int)));
    let mut tx = db.begin();
    let catalog = db.catalog().unwrap().unwrap();
    for (label, i) in ["D", "E"]
        .into_iter()
        .flat_map(|l| (0..9).map(move |i| (l, i)))
    {
        let ty = catalog.node_type(label).unwrap().id;
        let name = format!("n{i:05}");
        let id = brainwire_store::graph::find_by_entity_id(&tx, &name, Some(ty)).unwrap()[0];
        let acl = NodeAcl {
            allow: vec!["ana".into()],
            sources: vec![if i < 2 { "hr.pay" } else { "crm.clients" }.into()],
            ..NodeAcl::default()
        };
        set_node_acl(&mut tx, id, &acl).unwrap();
    }
    tx.commit().unwrap();
    let rule = PropertyRule {
        tables: vec!["hr.pay".into()],
        writer: None,
    };
    let policy = ReadVisibility {
        property_scope: Some(
            BTreeMap::from([("p".to_string(), rule)])
                .try_into()
                .unwrap(),
        ),
        ..reader("ana")
    };
    let ask = |query: &str| page(&db, Some(policy.clone()), query);
    assert_eq!(ask(&format!("MATCH (n:L) {ASC}")), (n(&[2, 3, 4]), true));
    assert_eq!(ask(&format!("MATCH (n:L) {DESC}")).0, n(&[0, 1, 8]));
    // Its row is not asked anything else either: with no value there it is not in the index.
    let failing = "MATCH (n:D) WHERE 1 / (toInteger(right(n.entity_id, 1)) - 1) < 9 AND n.p >= 0";
    let mut tx = QueryTransaction::begin(&db).unwrap();
    tx = tx.with_read_visibility(policy.clone()).unwrap();
    let every = "RETURN n.entity_id";
    for end in [ASC, every] {
        assert!(tx.run(&format!("{failing} {end}"), &Params::new()).is_ok());
    }
}

#[test]
fn a_page_stops_at_its_last_row_and_at_the_time_limit() {
    let (_dir, db) = load(false, &docs((0..50).map(Value::Int)));
    let mut late = QueryTransaction::begin(&db).unwrap();
    late = late.with_deadline(std::time::Instant::now());
    let ran = late.run(&format!("MATCH (n:D) {ASC}"), &Params::new());
    assert!(matches!(ran, Err(ExecError::TimedOut)), "{ran:?}");
    // A record past the page that cannot be read.
    let mut tx = db.begin();
    let id = brainwire_store::graph::find_by_entity_id(&tx, "n00030", None).unwrap()[0];
    tx.put(Cf::Node, id.0.to_be_bytes().to_vec(), vec![]);
    tx.commit().unwrap();
    let ask = |query: &str| {
        let mut tx = QueryTransaction::begin(&db).unwrap();
        tx.run(query, &Params::new()).map(|out| out.rows.len())
    };
    assert_eq!(ask(&format!("MATCH (n:D) {ASC}")).unwrap(), 3);
    assert_eq!(
        ask(&format!("MATCH (n:D) WHERE n.p > 30 {DESC}")).unwrap(),
        3
    );
    assert!(ask("MATCH (n:D) RETURN n.p ORDER BY n.p LIMIT 40").is_err());
}

/// A page in entity id order of the nodes a list names: whether the label or the index is read
/// depends on hidden nodes, and nothing but time may tell.
#[test]
fn hidden_nodes_do_not_show_in_how_a_page_of_a_list_is_read() {
    let list = |word: &str| Some(Value::List(vec![Value::Str(word.into())]));
    let shown = (0..52).map(|i| match i {
        3 => Doc(list("a"), 1, "ana"),
        // A later row that fails.
        4 => Doc(list("a"), 0, "ana"),
        _ => Doc(list("b"), 1, "ana"),
    });
    let shown: Vec<Doc> = shown.collect();
    let hidden: Vec<Doc> = (0..300).map(|_| Doc(list("a"), 1, "bob")).collect();
    let (never, full) = (load(false, &shown), load(false, &shown));
    let mut tx = full.1.begin();
    write(&full.1, &mut tx, &hidden, 52);
    tx.commit().unwrap();
    for db in [&never.1, &full.1] {
        let mut tx = db.begin();
        // An id after every key that stands for no id, which is null and comes last.
        for name in ["~none", "\u{e9}"] {
            let props = Params::from([
                ("p".into(), list("a").unwrap()),
                ("k".into(), Value::Int(1)),
            ]);
            let catalog = db.catalog().unwrap().unwrap();
            let id = merge_node(&mut tx, &catalog, "D", name, &props).unwrap();
            let allow = vec!["ana".into()];
            let acl = NodeAcl {
                allow,
                ..NodeAcl::default()
            };
            set_node_acl(&mut tx, id, &acl).unwrap();
        }
        tx.commit().unwrap();
    }
    let run = |db: &Database, query: &str| {
        let before = SERVED.with(|served| served.get());
        let tx = QueryTransaction::begin(db).unwrap();
        let mut tx = tx.with_read_visibility(reader("ana")).unwrap();
        let rows = tx.run(query, &Params::new()).map(|out| out.rows);
        let rows = format!("{:?}", rows.map_err(|e| e.to_string()));
        (rows, SERVED.with(|served| served.get()) - before)
    };
    let page = "ORDER BY n.entity_id";
    for (query, by_label) in [
        (
            format!("MATCH (n:D) WHERE 'a' IN n.p RETURN n.entity_id {page} LIMIT 1"),
            1,
        ),
        (
            format!(
                "MATCH (n:D) WHERE 'a' IN n.p AND 1 / n.k > 0 RETURN n.entity_id {page} LIMIT 1"
            ),
            1,
        ),
        (
            format!("MATCH (n:D) WHERE 'a' IN n.p RETURN n.entity_id {page} LIMIT 3"),
            0,
        ),
    ] {
        let ((with, served), (without, _)) = (run(&full.1, &query), run(&never.1, &query));
        assert_eq!(with, without, "{query}");
        assert!(with.starts_with("Ok"), "{query}: {with}");
        assert_eq!(served, by_label, "{query}");
        let explain = format!("EXPLAIN {query}");
        let plan = run(&full.1, &explain).0;
        assert_eq!(plan, run(&never.1, &explain).0);
        assert!(
            plan.contains("IndexHas(p) or EntityRange, chosen at run time"),
            "{plan}"
        );
    }
}

/// A range that names a large part of a label is scanned, and hidden nodes count for that: the
/// rows outside the range must not raise their errors then.
#[test]
fn hidden_nodes_do_not_decide_whether_a_range_raises_an_error() {
    let int = |i| Some(Value::Int(i));
    let shown = [
        Doc(int(-1), 0, "ana"),
        Doc(int(1), 1, "ana"),
        Doc(int(2), 1, "ana"),
    ];
    let hidden: Vec<Doc> = (0..17_000).map(|_| Doc(int(3), 1, "bob")).collect();
    let (never, full) = (load(false, &shown), load(false, &shown));
    let mut tx = full.1.begin();
    write(&full.1, &mut tx, &hidden, shown.len());
    tx.commit().unwrap();
    for db in [&never.1, &full.1] {
        let tx = QueryTransaction::begin(db).unwrap();
        let mut tx = tx.with_read_visibility(reader("ana")).unwrap();
        let query = "MATCH (n:D) WHERE 12 / n.k > 3 AND n.p >= 0 RETURN n.p AS p ORDER BY p";
        let rows = tx.run(query, &Params::new()).unwrap().rows;
        assert_eq!(format!("{rows:?}"), "[[Value(Int(1))], [Value(Int(2))]]");
    }
}

/// Only what the index was asked for goes first: a condition it did not answer keeps its place.
#[test]
fn a_filter_no_index_answers_is_not_moved_before_one_that_fails_no_row() {
    let int = |i| Some(Value::Int(i));
    let (_dir, db) = load(false, &[Doc(int(1), 1, "ana"), Doc(int(5), 1, "ana")]);
    let run = |query: &str| {
        let mut tx = QueryTransaction::begin(&db).unwrap();
        tx.run(query, &Params::new()).map(|out| out.rows.len())
    };
    for tests in [
        "n.k = 99 AND n.p >= -5 AND n.p <> 1 / z",
        "n.p >= -5 AND n.k = 99 AND n.p <> 1 / z",
        "n.p <> 1 / z AND n.p > 7",
    ] {
        let query = format!("WITH 0 AS z MATCH (n:D) WHERE {tests} RETURN n");
        assert_eq!(run(&query).unwrap(), 0, "{query}");
    }
    let query = "WITH 0 AS z MATCH (n:D {k: 1 / z}) WHERE n.p > 7 RETURN n";
    assert_eq!(run(query).unwrap(), 0);
    let query = "WITH 0 AS z MATCH (n:D {k: 1 / z}) WHERE n.p > 3 RETURN n";
    run(query).unwrap_err();
}

/// A sum is judged whole: a part of it, which is what one thread or one order of the rows gives,
/// may not fit.
#[test]
fn a_sum_fails_only_when_the_whole_of_it_does_not_fit() {
    let (_dir, db) = load(false, &[]);
    let sum = |list: &str| {
        let mut tx = QueryTransaction::begin(&db).unwrap();
        let query = format!("WITH 9223372036854775807 AS m UNWIND {list} AS x RETURN sum(x)");
        tx.run(&query, &Params::new())
            .map(|out| format!("{:?}", out.rows))
    };
    let max = format!("[[Value(Int({}))]]", i64::MAX);
    for list in ["[m, 1, -1]", "[1, m, -1]", "[-1, m, m, 1, -m]"] {
        assert_eq!(sum(list).unwrap(), max, "{list}");
    }
    for list in ["[m, 1]", "[-m, -m]"] {
        let error = sum(list).unwrap_err().to_string();
        assert!(error.contains("integer overflow in sum"), "{list}: {error}");
    }
}
