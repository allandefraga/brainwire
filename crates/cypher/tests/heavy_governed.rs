//! Whole-graph relationship queries for restricted readers: they stream relationships and judge
//! nodes a page at a time, on one or several workers. Every answer, and the order of rows
//! nobody sorted, must be what judging each node and relationship on its own gives.
use brainwire_core::acl::{NodeAcl, ReadVisibility, TableScope};
use brainwire_core::ids::NodeId;
use brainwire_core::value::Value;
use brainwire_cypher::{Out, QueryTransaction};
use brainwire_store::db::{Database, Resources, StoreConfig};
use brainwire_store::graph::{merge_edge, merge_node, set_node_acl};
use std::collections::{BTreeMap, BTreeSet};

struct Node {
    id: NodeId,
    n: i64,
    acl: Option<NodeAcl>,
}
struct Edge {
    from: usize,
    to: usize,
    w: i64,
    sources: Option<&'static str>,
}
struct Fixture {
    _dir: tempfile::TempDir,
    db: Database,
    a: Vec<Node>,
    b: Vec<Node>,
    /// A to B, and B to A.
    r: Vec<Edge>,
    s: Vec<Edge>,
}

fn strings(items: &[&str]) -> Vec<String> {
    items.iter().map(|s| s.to_string()).collect()
}

/// Allow lists, denies that beat them, connectors, table names, and no ACL row at all.
fn acl(i: i64) -> Option<NodeAcl> {
    let acl = |allow: &[&str], deny: &[&str], connectors: &[&str], sources: &[&str]| {
        Some(NodeAcl {
            allow: strings(allow),
            deny: strings(deny),
            connector_ids: strings(connectors),
            source_table: None,
            sources: strings(sources),
        })
    };
    match i % 9 {
        0 => acl(&["alice"], &[], &["c1"], &["s.t1"]),
        1 => acl(&["bob"], &[], &["c1"], &["s.t1"]),
        2 => acl(&["alice", "bob"], &["alice"], &["c1"], &["s.t1"]),
        3 => acl(&["alice", "bob"], &[], &["c2"], &["s.t2"]),
        4 => acl(&["alice"], &[], &["c1", "c2"], &["s.t1", "s.t2"]),
        5 => acl(&["alice", "bob"], &[], &[], &["s.t2"]),
        6 => acl(&[], &[], &["c2"], &["s.t1"]),
        7 => acl(&["alice", "bob"], &[], &["c1"], &[]),
        _ => None,
    }
}

fn fixture(a: i64, b: i64) -> Fixture {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path(), &Resources::new(StoreConfig::for_tests())).unwrap();
    let catalog = db
        .apply_ontology(
            &serde_json::from_value(serde_json::json!({"version": "1",
                "nodes": [{"label": "A", "properties": ["n", "e"]}, {"label": "B", "properties": ["n", "e"]}],
                "edges": [
                    {"type": "R", "from": {"label": "A"}, "to": {"label": "B"}, "properties": ["w"]},
                    {"type": "S", "from": {"label": "B"}, "to": {"label": "A"}, "properties": ["w"]}]}))
            .unwrap(),
        )
        .unwrap();
    let nodes = |label: &str, count: i64, shift: i64| -> Vec<Node> {
        let mut out = vec![];
        for first in (0..count).step_by(5_000) {
            let mut tx = db.begin();
            for n in first..(first + 5_000).min(count) {
                let key = format!("{label}{n}");
                let props = BTreeMap::from([("n".into(), Value::Int(n))]);
                let id = merge_node(&mut tx, &catalog, label, &key, &props).unwrap();
                let acl = acl(n / 3 + n + shift);
                if let Some(acl) = &acl {
                    set_node_acl(&mut tx, id, acl).unwrap();
                }
                out.push(Node { id, n, acl });
            }
            tx.commit().unwrap();
        }
        out
    };
    let (a, b) = (nodes("A", a, 0), nodes("B", b, 4));
    let edges = |ty: &str, from: &[Node], to: &[Node], every: usize| -> Vec<Edge> {
        let mut out = vec![];
        for (chunk, owners) in from.chunks(5_000).enumerate() {
            let mut tx = db.begin();
            for at in 0..owners.len() {
                let i = chunk * 5_000 + at;
                if i % every != 0 {
                    continue;
                }
                for hop in 0..1 + i % 3 {
                    let edge = Edge {
                        from: i,
                        to: (i * 7 + hop * 13) % to.len(),
                        w: ((i * 31 + hop) % 1009) as i64,
                        sources: [None, Some("s.t1"), Some("s.t2")][(i + hop) % 3],
                    };
                    let mut props = BTreeMap::from([("w".into(), Value::Int(edge.w))]);
                    if let Some(table) = edge.sources {
                        let tables = Value::List(vec![Value::Str(table.into())]);
                        props.insert("acl_sources".into(), tables);
                    }
                    let (src, dst) = (from[edge.from].id, to[edge.to].id);
                    merge_edge(&mut tx, &catalog, src, ty, dst, &props).unwrap();
                    out.push(edge);
                }
            }
            tx.commit().unwrap();
        }
        out
    };
    let r = edges("R", &a, &b, 2);
    let s = edges("S", &b, &a, 1);
    Fixture {
        _dir: dir,
        db,
        a,
        b,
        r,
        s,
    }
}

/// The relationships `policy` may see, in stored order, judged one by one.
fn seen<'f>(
    policy: &ReadVisibility,
    edges: &'f [Edge],
    from: &'f [Node],
    to: &'f [Node],
) -> Vec<(&'f Node, &'f Node, i64)> {
    let node = |node: &Node| policy.is_visible(node.acl.as_ref(), false);
    let mut out: Vec<_> = edges
        .iter()
        .filter(|e| node(&from[e.from]) && node(&to[e.to]))
        .filter(|e| {
            e.sources
                .is_none_or(|t| policy.reads_tables(&[t.to_string()]))
        })
        .map(|e| (&from[e.from], &to[e.to], e.w))
        .collect();
    out.sort_by_key(|(from, to, _)| (from.id, to.id));
    out
}

fn ints(rows: Vec<Vec<Out>>) -> Vec<Vec<i64>> {
    let int = |v: Out| match v {
        Out::Value(Value::Int(n)) => vec![n],
        Out::Value(Value::Null) => vec![i64::MIN],
        Out::Value(Value::Str(s)) => vec![i64::from(s.as_bytes()[0])],
        Out::Value(Value::List(items)) => items
            .into_iter()
            .map(|v| match v {
                Value::Int(n) => n,
                other => panic!("{other:?}"),
            })
            .collect(),
        other => panic!("{other:?}"),
    };
    rows.into_iter()
        .map(|row| row.into_iter().flat_map(int).collect())
        .collect()
}

fn policies() -> Vec<(&'static str, ReadVisibility)> {
    let reader = |principals: &[&str]| ReadVisibility {
        principals: strings(principals),
        ..Default::default()
    };
    let scope = |names: &[&str], allow| {
        Some(TableScope {
            names: strings(names),
            allow,
        })
    };
    vec![
        ("alice", reader(&["alice"])),
        (
            "bob on connector 1",
            ReadVisibility {
                allowed_connectors: Some(strings(&["c1"])),
                ..reader(&["bob"])
            },
        ),
        (
            "strict, connector 2 open",
            ReadVisibility {
                allowed_connectors: Some(strings(&["c1", "c2"])),
                open_connectors: strings(&["c2"]),
                entry_strict: true,
                ..reader(&["alice"])
            },
        ),
        (
            "without table 1",
            ReadVisibility {
                table_scope: scope(&["s.t1"], false),
                ..reader(&["alice", "bob"])
            },
        ),
        (
            "all rows of table 1, but denied",
            ReadVisibility {
                allow_all: true,
                table_scope: scope(&["s.t1"], true),
                ..reader(&["alice"])
            },
        ),
        ("nobody", reader(&["carol"])),
        (
            "deny all",
            ReadVisibility {
                deny_all: true,
                ..reader(&["alice"])
            },
        ),
    ]
}

fn check(f: &Fixture) {
    for (name, policy) in policies() {
        let run = |query: &str| {
            let mut tx = QueryTransaction::begin(&f.db)
                .unwrap()
                .with_read_visibility(policy.clone())
                .unwrap();
            ints(tx.run(query, &BTreeMap::new()).unwrap().rows)
        };
        let r = seen(&policy, &f.r, &f.a, &f.b);
        let s = seen(&policy, &f.s, &f.b, &f.a);

        let expected: Vec<Vec<i64>> = [(b'R', &r), (b'S', &s)]
            .iter()
            .filter(|(_, seen)| !seen.is_empty())
            .map(|(ty, seen)| vec![i64::from(*ty), seen.len() as i64])
            .collect();
        for query in [
            "MATCH ()-[r]->() RETURN type(r) AS t, count(r) AS c ORDER BY t",
            "MATCH ()<-[r]-() RETURN type(r) AS t, count(r) AS c ORDER BY t",
        ] {
            assert_eq!(run(query), expected, "{name}: {query}");
        }

        // Rows nobody sorted keep the stored order, the owners' properties with them.
        let expected: Vec<Vec<i64>> = r.iter().map(|(a, b, w)| vec![a.n, b.n, *w]).collect();
        for query in [
            "MATCH (a:A)-[r:R]->(b:B) RETURN a.n, b.n, r.w",
            "MATCH (a:A)-[r]->(b) RETURN a.n, b.n, r.w",
            "MATCH (a:A)-[r:R]->(b) WITH a, b, r RETURN a.n, b.n, r.w",
        ] {
            assert!(run(query) == expected, "{name}: {query}");
        }
        assert_eq!(
            run("MATCH (a:A)<-[r:S]-(b:B) RETURN count(a), sum(a.n), sum(r.w)"),
            vec![vec![
                s.len() as i64,
                s.iter().map(|(_, a, _)| a.n).sum(),
                s.iter().map(|(.., w)| w).sum(),
            ]],
            "{name}"
        );

        let distinct: BTreeSet<i64> = r.iter().map(|(_, b, _)| b.n).collect();
        let mut first_seen = vec![];
        let mut known = BTreeSet::new();
        for (_, b, _) in &r {
            if known.insert(b.n) {
                first_seen.push(b.n);
            }
        }
        assert_eq!(
            run(
                "MATCH (a:A)-[r:R]->(b:B) RETURN count(r), count(DISTINCT b.n), \
                 sum(DISTINCT b.n), min(r.w), max(r.w)"
            ),
            vec![vec![
                r.len() as i64,
                distinct.len() as i64,
                distinct.iter().sum(),
                r.iter().map(|(.., w)| *w).min().unwrap_or(i64::MIN),
                r.iter().map(|(.., w)| *w).max().unwrap_or(i64::MIN),
            ]],
            "{name}"
        );
        assert!(
            run("MATCH (a:A)-[:R]->(b:B) RETURN collect(DISTINCT b.n)") == vec![first_seen],
            "{name}: first-seen order"
        );

        let mut groups = BTreeMap::<i64, (i64, BTreeSet<i64>)>::new();
        for (a, b, w) in &r {
            let group = groups.entry(b.n).or_default();
            group.0 += w;
            group.1.insert(a.n % 5);
        }
        let expected: Vec<Vec<i64>> = groups
            .iter()
            .map(|(k, (sum, kinds))| vec![*k, *sum, kinds.len() as i64])
            .collect();
        assert!(
            run("MATCH (a:A)-[r:R]->(b:B) RETURN b.n AS k, sum(r.w), count(DISTINCT a.n % 5) ORDER BY k")
                == expected,
            "{name}: groups"
        );

        let mut top: Vec<_> = r.iter().filter(|(.., w)| *w > 500).collect();
        top.sort_by_key(|(a, b, w)| (-w, a.n, b.n));
        let expected: Vec<Vec<i64>> = top
            .iter()
            .take(50)
            .map(|(a, b, w)| vec![a.n, b.n, *w])
            .collect();
        assert_eq!(
            run(
                "MATCH (a:A)-[r:R]->(b:B) WHERE r.w > 500 RETURN a.n AS x, b.n AS y, r.w AS w \
                 ORDER BY w DESC, x, y LIMIT 50"
            ),
            expected,
            "{name}"
        );

        // Two hops: the middle node hidden, or a relationship of a table it may not read.
        let mut second = BTreeMap::<i64, i64>::new();
        for (b, _, _) in &s {
            *second.entry(b.n).or_default() += 1;
        }
        let paths: i64 = r
            .iter()
            .map(|(_, b, _)| second.get(&b.n).copied().unwrap_or(0))
            .sum();
        assert_eq!(
            run("MATCH (a:A)-[:R]->(b:B)-[:S]->(c:A) RETURN count(c)"),
            vec![vec![paths]],
            "{name}"
        );
    }
}

#[test]
fn one_worker_matches_judging_each_relationship() {
    check(&fixture(6_000, 2_500));
}

#[test]
fn several_workers_match_judging_each_relationship() {
    check(&fixture(50_500, 2_500));
}

#[test]
fn a_governed_query_stops_at_its_deadline() {
    use std::time::{Duration, Instant};
    let f = fixture(50_500, 50_500);
    let query = "MATCH (a:A)-[r:R]->(b:B) RETURN count(r)";
    let alice = ReadVisibility {
        principals: strings(&["alice"]),
        ..Default::default()
    };
    let tx = || {
        QueryTransaction::begin(&f.db)
            .unwrap()
            .with_read_visibility(alice.clone())
            .unwrap()
    };
    let whole = || {
        let started = Instant::now();
        tx().run(query, &BTreeMap::new()).unwrap();
        started.elapsed()
    };
    // The first run fills the caches, and what follows is several times faster.
    whole();
    let whole = whole().min(whole());
    for part in [20, 8, 3] {
        let started = Instant::now();
        let result = tx()
            .with_deadline(started + whole / part)
            .run(query, &BTreeMap::new());
        assert!(matches!(result, Err(brainwire_cypher::ExecError::TimedOut)));
        // Generous: a busy machine may double a run, a swallowed deadline took 15 times one.
        assert!(started.elapsed() < whole * 2 + Duration::from_millis(200));
    }
}

/// Damage the orphan scan repairs: a node's row is lost, its relationships and maybe its ACL
/// row are not. Whoever reads, such a node does not exist.
#[test]
fn relationships_of_a_lost_node_stay_hidden() {
    use brainwire_store::txn::Cf;
    let f = fixture(6_000, 2_500);
    let mut tx = f.db.begin();
    let lost: BTreeSet<NodeId> = f.b.iter().step_by(7).map(|b| b.id).collect();
    for (at, id) in lost.iter().enumerate() {
        tx.delete(Cf::Node, id.0.to_be_bytes().to_vec());
        if at % 2 == 0 {
            tx.delete(Cf::Acl, id.0.to_be_bytes().to_vec());
        }
    }
    tx.commit().unwrap();
    let open = ReadVisibility {
        allow_all: true,
        principals: strings(&["alice"]),
        ..Default::default()
    };
    for (name, policy) in policies().into_iter().chain([("open", open)]) {
        let r: Vec<_> = seen(&policy, &f.r, &f.a, &f.b)
            .into_iter()
            .filter(|(_, b, _)| !lost.contains(&b.id))
            .collect();
        for (query, expected) in [
            ("MATCH (a:A)-[r:R]->(b:B) RETURN count(r)", r.len() as i64),
            ("MATCH (b:B)<-[r:R]-(a:A) RETURN count(r)", r.len() as i64),
            ("MATCH (a:A)-[r:R]->(b:B) RETURN count(b.n)", r.len() as i64),
            (
                "MATCH (a:A)-[r:R]->(b:B) RETURN sum(b.n)",
                r.iter().map(|(_, b, _)| b.n).sum(),
            ),
        ] {
            let mut tx = QueryTransaction::begin(&f.db)
                .unwrap()
                .with_read_visibility(policy.clone())
                .unwrap();
            let rows = ints(tx.run(query, &BTreeMap::new()).unwrap().rows);
            assert_eq!(rows, vec![vec![expected]], "{name}: {query}");
        }
    }
}

/// Distinct values of several workers: an order of their own could overflow a sum half way, or
/// round a float another way each time.
#[test]
fn distinct_sums_do_not_depend_on_the_workers() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path(), &Resources::new(StoreConfig::for_tests())).unwrap();
    let catalog = db
        .apply_ontology(
            &serde_json::from_value(serde_json::json!({"version": "1",
                "nodes": [{"label": "A", "properties": ["k", "f"]}], "edges": []}))
            .unwrap(),
        )
        .unwrap();
    let count = 60_000i64;
    for first in (0..count).step_by(10_000) {
        let mut tx = db.begin();
        for n in first..first + 10_000 {
            let k = if n % 2 == 0 {
                i64::MAX / 4 - n
            } else {
                n - 1 - i64::MAX / 4 - 1
            };
            let f = (n as f64 + 0.1) * 10f64.powi((n % 30) as i32 - 15);
            let props =
                BTreeMap::from([("k".into(), Value::Int(k)), ("f".into(), Value::Float(f))]);
            merge_node(&mut tx, &catalog, "A", &format!("a{n}"), &props).unwrap();
        }
        tx.commit().unwrap();
    }
    let run = |query: &str| {
        let mut tx = QueryTransaction::begin(&db).unwrap();
        tx.run(query, &BTreeMap::new()).unwrap().rows
    };
    assert_eq!(
        run("MATCH (a:A) RETURN sum(DISTINCT a.k), count(DISTINCT a.k)"),
        vec![vec![
            Out::Value(Value::Int(-count / 2)),
            Out::Value(Value::Int(count)),
        ]]
    );
    let floats = "MATCH (a:A) RETURN sum(DISTINCT a.f), avg(DISTINCT a.f), stdev(DISTINCT a.f)";
    let once = run(floats);
    for _ in 0..4 {
        assert_eq!(run(floats), once);
    }
}

/// Rows too wide to read a page of them (a long text, an embedding): judged one by one, with
/// the same answers.
#[test]
fn wide_rows_give_the_same_answers() {
    let mut f = fixture(3_000, 2_500);
    let mut tx = f.db.begin();
    let catalog = f.db.catalog().unwrap().unwrap();
    let wide = Value::List((0..300).map(|i| Value::Float(i as f64 / 7.0)).collect());
    for (label, nodes) in [("A", &mut f.a), ("B", &mut f.b)] {
        for node in nodes.iter_mut() {
            let props =
                BTreeMap::from([("n".into(), Value::Int(node.n)), ("e".into(), wide.clone())]);
            let id = merge_node(
                &mut tx,
                &catalog,
                label,
                &format!("{label}{}", node.n),
                &props,
            );
            assert_eq!(id.unwrap(), node.id);
        }
    }
    tx.commit().unwrap();
    check(&f);
}
