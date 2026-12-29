//! The compact projection behind `algo.*` and `graph.*`: on random small graphs every answer is
//! the one of a slow reference over what the reader sees, and memory stays near four bytes per
//! relationship and direction.
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use brainwire_core::{
    acl::{ReadVisibility, TableScope},
    schema::GraphMapping,
    value::Value,
};
use brainwire_cypher::{
    execute, execute_with_limits, ExecutionLimits, Out, QueryAccess, QueryMemoryPool,
    QueryTransaction,
};
use brainwire_store::{
    db::{Database, Resources, StoreConfig},
    graph,
};

struct Rng(u64);
impl Rng {
    fn below(&mut self, n: usize) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 % n as u64) as usize
    }
}

fn open() -> (tempfile::TempDir, Database) {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path(), &Resources::new(StoreConfig::for_tests())).unwrap();
    let mapping: GraphMapping = serde_json::from_value(serde_json::json!({
        "version": "1",
        "nodes": [{"label":"P"}],
        "edges": [
            {"type":"T","from":{"label":"P"},"to":{"label":"P"},"properties":["w"]},
            {"type":"U","from":{"label":"P"},"to":{"label":"P"},"properties":["w"]}
        ]
    }))
    .unwrap();
    db.apply_ontology(&mapping).unwrap();
    (dir, db)
}

/// What a reader sees: nodes in id order, and `(from, to, weight)` by place.
struct Seen {
    nodes: Vec<usize>,
    edges: Vec<(usize, usize, f64)>,
}

impl Seen {
    fn out(&self) -> Vec<BTreeSet<usize>> {
        let mut out = vec![BTreeSet::new(); self.nodes.len()];
        self.edges.iter().for_each(|e| {
            out[e.0].insert(e.1);
        });
        out
    }
    fn around(&self) -> Vec<BTreeSet<usize>> {
        let mut around = vec![BTreeSet::new(); self.nodes.len()];
        for &(a, b, _) in self.edges.iter().filter(|e| e.0 != e.1) {
            around[a].insert(b);
            around[b].insert(a);
        }
        around
    }
    fn components(&self) -> Vec<usize> {
        let mut found: Vec<usize> = (0..self.nodes.len()).collect();
        for _ in &self.nodes {
            for &(a, b, _) in &self.edges {
                let low = found[a].min(found[b]);
                (found[a], found[b]) = (low, low);
            }
        }
        found
    }
    fn labels(&self, rounds: usize) -> Vec<usize> {
        let mut label: Vec<usize> = (0..self.nodes.len()).collect();
        for _ in 0..rounds {
            let mut next = label.clone();
            for (v, next) in next.iter_mut().enumerate() {
                let mut votes = BTreeMap::new();
                for &(a, b, _) in &self.edges {
                    if a == v {
                        *votes.entry(label[b]).or_insert(0) += 1;
                    }
                    if b == v {
                        *votes.entry(label[a]).or_insert(0) += 1;
                    }
                }
                let most = votes.values().max().copied();
                if let Some((l, _)) = votes.iter().find(|(_, n)| Some(**n) == most) {
                    *next = *l;
                }
            }
            label = next;
        }
        label
    }
    /// The iteration as the engine did it before, in the same order: equal to the last bit.
    fn ranks(&self, rounds: usize, tolerance: f64) -> Vec<f64> {
        let (n, out) = (self.nodes.len() as f64, self.out());
        let mut rank = vec![1.0 / n; self.nodes.len()];
        for _ in 0..rounds {
            let sinks: f64 = (0..rank.len())
                .filter(|v| out[*v].is_empty())
                .map(|v| rank[v])
                .sum();
            let mut next = vec![(1.0 - 0.85) / n + 0.85 * sinks / n; rank.len()];
            for (v, to) in out.iter().enumerate() {
                for &w in to {
                    next[w] += 0.85 * rank[v] * (1.0 / to.len() as f64);
                }
            }
            let change: f64 = rank.iter().zip(&next).map(|(a, b)| (a - b).abs()).sum();
            rank = next;
            if tolerance > 0.0 && change <= tolerance {
                break;
            }
        }
        rank
    }
    /// Triangles, and the clustering coefficient with and without direction.
    fn triangles(&self) -> Vec<(i64, f64, f64)> {
        let (around, out) = (self.around(), self.out());
        let of = |v: usize| {
            let d = around[v].len() as f64;
            let (mut closed, mut joined) = (0, 0);
            for &a in &around[v] {
                for &b in &around[v] {
                    closed += i64::from(a < b && around[a].contains(&b));
                    joined += i64::from(a != b && out[a].contains(&b));
                }
            }
            if d < 2.0 {
                return (closed, 0.0, 0.0);
            }
            let pairs = d * (d - 1.0);
            (closed, 2.0 * closed as f64 / pairs, joined as f64 / pairs)
        };
        (0..self.nodes.len()).map(of).collect()
    }
    fn cores(&self) -> Vec<i64> {
        let around = self.around();
        let mut core = vec![0; self.nodes.len()];
        for k in 1..=self.nodes.len() {
            let mut kept: BTreeSet<usize> = (0..self.nodes.len()).collect();
            while let Some(v) = kept
                .iter()
                .copied()
                .find(|v| around[*v].intersection(&kept).count() < k)
            {
                kept.remove(&v);
            }
            kept.into_iter().for_each(|v| core[v] = k as i64);
        }
        core
    }
    fn distances(&self, from: usize, weigh: impl Fn(f64) -> f64) -> Vec<f64> {
        let mut far = vec![f64::INFINITY; self.nodes.len()];
        far[from] = 0.0;
        for _ in &self.nodes {
            for &(a, b, w) in &self.edges {
                far[b] = far[b].min(far[a] + weigh(w));
            }
        }
        far
    }
}

/// Rows `[place, numbers...]` of a call, by place.
fn call(db: &Database, reader: &ReadVisibility, query: &str) -> Vec<(usize, Vec<Value>)> {
    let access = QueryAccess {
        write: false,
        instance_admin: false,
    };
    let mut tx = QueryTransaction::begin(db)
        .unwrap()
        .with_read_visibility(reader.clone())
        .unwrap();
    let out = tx
        .run_with_access(query, &BTreeMap::new(), access)
        .unwrap_or_else(|e| panic!("{query}: {e}"));
    let mut rows: Vec<_> = out
        .rows
        .into_iter()
        .map(|row| {
            let mut values = row.into_iter().map(|v| match v {
                Out::Value(v) => v,
                other => panic!("{other:?}"),
            });
            let Some(Value::Str(name)) = values.next() else {
                panic!("a name first")
            };
            (name.parse().unwrap(), values.collect())
        })
        .collect();
    rows.sort_by_key(|r: &(usize, _)| r.0);
    rows
}

#[test]
fn every_algorithm_matches_a_slow_reference_for_each_reader() {
    let (mut restricted, mut hidden_ends) = (0, 0);
    for seed in 1..=30u64 {
        let mut rng = Rng(seed * 7919);
        let (_dir, db) = open();
        let n = 2 + rng.below(11);
        // Node 0 is always seen: it is where the searches start.
        let secret: Vec<bool> = (0..n).map(|v| v > 0 && rng.below(4) == 0).collect();
        for (v, secret) in secret.iter().enumerate() {
            let connector = if *secret { "c1" } else { "c0" };
            for q in [
                format!("CREATE (:P {{entity_id:'{v}'}})"),
                format!("CALL db.setNodeAcl({{label:'P', entityId:'{v}', allow:['reader'], connectorIds:['{connector}'], sources:['pub.items']}}) YIELD updated RETURN updated"),
            ] {
                execute(&db, &q, &BTreeMap::new()).unwrap_or_else(|e| panic!("{q}: {e}"));
            }
        }
        let mut edges = BTreeMap::new();
        for _ in 0..rng.below(4 * n) {
            let key = (rng.below(n), rng.below(2), rng.below(n));
            edges.insert(key, (rng.below(9) as f64 / 10.0, rng.below(4) == 0));
        }
        for (&(a, t, b), (w, secret)) in &edges {
            let ty = ["T", "U"][t];
            let sources = if *secret {
                ", acl_sources:['secret.links']"
            } else {
                ""
            };
            let q = format!("MATCH (a:P {{entity_id:'{a}'}}), (b:P {{entity_id:'{b}'}}) CREATE (a)-[:{ty} {{w:{w:?}{sources}}}]->(b)");
            execute(&db, &q, &BTreeMap::new()).unwrap_or_else(|e| panic!("{q}: {e}"));
        }
        let everything = ReadVisibility {
            allow_all: true,
            ..Default::default()
        };
        let some = ReadVisibility {
            principals: vec!["reader".into()],
            allowed_connectors: Some(vec!["c0".into()]),
            table_scope: Some(TableScope {
                names: vec!["secret.links".into()],
                allow: false,
            }),
            ..Default::default()
        };
        for (reader, all) in [(everything, true), (some, false)] {
            let nodes: Vec<usize> = (0..n).filter(|v| all || !secret[*v]).collect();
            let place = |v: usize| nodes.iter().position(|x| *x == v);
            let seen = Seen {
                edges: edges
                    .iter()
                    .filter(|(_, (_, secret))| all || !secret)
                    .filter_map(|(&(a, _, b), (w, _))| Some((place(a)?, place(b)?, *w)))
                    .collect(),
                nodes: nodes.clone(),
            };
            restricted += usize::from(seen.edges.len() < edges.len());
            hidden_ends += usize::from(nodes.len() < n);
            let ask = |q: &str| {
                let rows = call(&db, &reader, q);
                let named: Vec<usize> = rows.iter().map(|r| r.0).collect();
                (named, rows.into_iter().map(|r| r.1).collect::<Vec<_>>())
            };
            let float = |v: &Value| match v {
                Value::Float(f) => *f,
                Value::Int(n) => *n as f64,
                other => panic!("{other:?}"),
            };
            let check = |q: &str, expected: Vec<Vec<f64>>| {
                let (named, rows) = ask(q);
                assert_eq!(named, nodes, "seed {seed} all {all}: {q}");
                let rows: Vec<Vec<f64>> =
                    rows.iter().map(|r| r.iter().map(float).collect()).collect();
                assert_eq!(rows, expected, "seed {seed} all {all}: {q}");
            };
            // The label of a group is the id of one of its nodes: shown here by name.
            let grouped = |q: &str, expected: Vec<usize>| {
                let (named, rows) = ask(q);
                assert_eq!(named, nodes, "{q}");
                let ids: Vec<Value> = rows.iter().map(|r| r[1].clone()).collect();
                let found: Vec<_> = rows
                    .iter()
                    .map(|r| ids.iter().position(|id| *id == r[0]).unwrap())
                    .collect();
                assert_eq!(found, expected, "seed {seed} all {all}: {q}");
            };
            let one = |values: Vec<f64>| values.into_iter().map(|v| vec![v]).collect::<Vec<_>>();
            grouped("CALL algo.WCC() YIELD node, componentId RETURN node.entity_id, componentId, id(node)", seen.components());
            grouped("CALL graph.wcc() YIELD node, component RETURN node.entity_id, id(component), id(node)", seen.components());
            for rounds in [1, 3] {
                grouped(&format!("CALL algo.labelPropagation({{maxIterations:{rounds}}}) YIELD node, communityId RETURN node.entity_id, communityId, id(node)"), seen.labels(rounds));
            }
            check(
                "CALL algo.pageRank(null, null) YIELD node, score RETURN node.entity_id, score",
                one(seen.ranks(100, 1e-4)),
            );
            let triangles = seen.triangles();
            check("CALL algo.triangleCount() YIELD node, triangles, coefficient RETURN node.entity_id, triangles, coefficient", triangles.iter().map(|t| vec![t.0 as f64, t.1]).collect());
            check("CALL algo.triangleCount({directed:true}) YIELD node, triangles, coefficient RETURN node.entity_id, triangles, coefficient", triangles.iter().map(|t| vec![t.0 as f64, t.2]).collect());
            check(
                "CALL algo.kCore() YIELD node, coreValue RETURN node.entity_id, coreValue",
                one(seen.cores().iter().map(|c| *c as f64).collect()),
            );
            for (q, far) in [
                ("CALL graph.reachable({source:'0', sourceLabel:'P', maxDepth:1000}) YIELD node, depth RETURN node.entity_id, depth", seen.distances(0, |_| 1.0)),
                ("CALL graph.distances({source:'0', sourceLabel:'P'}) YIELD node, distance RETURN node.entity_id, distance", seen.distances(0, |_| 1.0)),
                ("CALL graph.distances({source:'0', sourceLabel:'P', weightProperty:'w'}) YIELD node, distance RETURN node.entity_id, distance", seen.distances(0, |w| w)),
            ] {
                let (named, rows) = ask(q);
                let reached: Vec<_> = (0..nodes.len()).filter(|v| far[*v].is_finite()).collect();
                assert_eq!(named, reached.iter().map(|v| nodes[*v]).collect::<Vec<_>>(), "seed {seed} all {all}: {q}");
                for (row, v) in rows.iter().zip(reached) {
                    assert!((float(&row[0]) - far[v]).abs() < 1e-12, "seed {seed} all {all}: {q}");
                }
            }
        }
    }
    assert!(restricted > 10 && hidden_ends > 10);
}

#[test]
fn distances_refuse_what_they_cannot_add_up_and_a_source_nobody_sees() {
    let (_dir, db) = open();
    let none = BTreeMap::new();
    execute(&db, "CREATE (:P {entity_id:'a'})-[:T {w:-1}]->(:P {entity_id:'b'})-[:U {w:'x'}]->(:P {entity_id:'c'})", &none).unwrap();
    let ask = |options: &str| {
        execute(
            &db,
            &format!("CALL graph.distances({{{options}}}) YIELD node, distance RETURN count(node)"),
            &none,
        )
        .map(|o| o.rows)
        .map_err(|e| e.to_string())
    };
    let from = "source:'a', sourceLabel:'P'";
    assert_eq!(ask(from).unwrap(), [[Out::Value(Value::Int(3))]]);
    for (options, message) in [
        (
            format!("{from}, relationship:'T', weightProperty:'w'"),
            "non-negative",
        ),
        (
            format!("{from}, relationship:'U', weightProperty:'w'"),
            "must be numeric",
        ),
        (
            "source:'z', sourceLabel:'P'".into(),
            "source node not found",
        ),
        ("sourceLabel:'P'".into(), "source is required"),
        (format!("{from}, maxDepth:3"), "unknown option maxDepth"),
        (format!("{from}, maxNodes:2"), "maxNodes"),
        (format!("{from}, maxRelationships:1"), "maxRelationships"),
    ] {
        let error = ask(&options).unwrap_err();
        assert!(error.contains(message), "{options}: {error}");
    }
}

/// Bytes the query pool lent at most, per relationship: the difference between two graphs with
/// the same nodes.
#[test]
fn a_relationship_costs_a_few_bytes() {
    let n = 400;
    let sizes = [1 << 15, 1 << 16];
    let graphs: Vec<_> = sizes
        .iter()
        .map(|size| {
            let (dir, db) = open();
            let catalog = db.catalog().unwrap().unwrap();
            let none = BTreeMap::new();
            let mut tx = db.begin();
            let ids: Vec<_> = (0..n)
                .map(|v| graph::merge_node(&mut tx, &catalog, "P", &v.to_string(), &none).unwrap())
                .collect();
            for e in 0..*size {
                // Every pair once, spread over the nodes.
                let (a, b) = (e % n, (e / n + e % n * 7) % n);
                graph::merge_edge(&mut tx, &catalog, ids[a], "T", ids[b], &none).unwrap();
            }
            tx.commit().unwrap();
            (dir, db)
        })
        .collect();
    for (query, most) in [
        ("CALL algo.WCC() YIELD node RETURN count(node)", 5.0),
        ("CALL algo.pageRank(null, null) YIELD node RETURN count(node)", 5.0),
        ("CALL algo.labelPropagation() YIELD node RETURN count(node)", 9.0),
        ("CALL algo.kCore() YIELD node RETURN count(node)", 9.0),
        // And each pair of neighbours once.
        ("CALL algo.triangleCount() YIELD node RETURN count(node)", 14.0),
        ("CALL graph.wcc({maxRelationships:10000000}) YIELD node RETURN count(node)", 9.0),
        ("CALL graph.pagerank({maxRelationships:10000000}) YIELD node RETURN count(node)", 9.0),
        ("CALL graph.distances({source:'0', sourceLabel:'P', maxRelationships:10000000}) YIELD node RETURN count(node)", 13.5),
    ] {
        let peaks: Vec<_> = graphs
            .iter()
            .map(|(_, db)| {
                let pool = Arc::new(QueryMemoryPool::new(1 << 30));
                let mut tx = QueryTransaction::begin_with_pool(db, ExecutionLimits::default(), Arc::clone(&pool)).unwrap();
                tx.run(query, &BTreeMap::new()).unwrap();
                let peak = pool.usage().peak_bytes;
                // What was charged is also what a limit admits.
                let limits = ExecutionLimits { memory_bytes: peak, timeout: None };
                execute_with_limits(db, query, &BTreeMap::new(), limits).unwrap();
                peak as f64
            })
            .collect();
        let each = (peaks[1] - peaks[0]) / (sizes[1] - sizes[0]) as f64;
        println!("{query}: {each:.2} bytes per relationship");
        assert!(each > 0.0 && each <= most, "{query}: {each:.2} bytes per relationship");
    }
}
