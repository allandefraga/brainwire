//! Louvain, node similarity, triangles, k-core, closeness, FastRP and eigenvector centrality,
//! each against a slow, obvious reference written here, on random small graphs with self
//! loops, parallel relationships, isolated nodes, two separate parts and no nodes at all.
#![allow(clippy::needless_range_loop)]
use std::collections::BTreeMap;

use brainwire_core::{schema::GraphMapping, value::Value};
use brainwire_cypher::{
    execute, ExecError, ExecutionLimits, Out, QueryMemoryPool, QueryTransaction,
    QueryTransactionState,
};
use brainwire_store::db::{Database, Resources, StoreConfig};

struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }
    fn below(&mut self, n: usize) -> usize {
        (self.next() % n.max(1) as u64) as usize
    }
}

/// Nodes `n0..`, and relationships `(from, to, weight)`.
#[derive(Clone, Debug)]
struct G {
    n: usize,
    edges: Vec<(usize, usize, i64, usize)>,
}

/// One of: anything goes; two parts that never meet; a few nodes with every other isolated.
fn random(seed: u64) -> G {
    let mut rng = Rng(seed * 7919 + 17);
    let n = rng.below(10);
    let (mut edges, shape) = (vec![], rng.below(3));
    let m = if n == 0 { 0 } else { rng.below(2 * n + 4) };
    for _ in 0..m {
        let (a, b) = match shape {
            0 => (rng.below(n), rng.below(n)),
            1 => {
                let half = (n / 2).max(1);
                let part = rng.below(2) * half;
                let size = if part == 0 { half } else { n - half };
                if size == 0 {
                    continue;
                }
                (part + rng.below(size), part + rng.below(size))
            }
            _ => (rng.below(n.div_ceil(2)), rng.below(n.div_ceil(2))),
        };
        edges.push((a, b, 1 + rng.below(3) as i64, rng.below(2)));
    }
    // One relationship of a type joins two nodes; a second type is what makes it parallel.
    let mut seen = std::collections::BTreeSet::new();
    edges.retain(|e| seen.insert((e.0, e.1, e.3)));
    G { n, edges }
}

fn open() -> (tempfile::TempDir, Database) {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path(), &Resources::new(StoreConfig::for_tests())).unwrap();
    let mapping: GraphMapping = serde_json::from_value(serde_json::json!({
        "version": "1",
        "nodes": [{"label":"P","properties":["emb"]}],
        "edges": [
            {"type":"T","from":{"label":"P"},"to":{"label":"P"},"properties":["w"]},
            {"type":"U","from":{"label":"P"},"to":{"label":"P"},"properties":["w"]}
        ]
    }))
    .unwrap();
    db.apply_ontology(&mapping).unwrap();
    (dir, db)
}

fn load(g: &G) -> (tempfile::TempDir, Database) {
    let (dir, db) = open();
    if g.n > 0 {
        let nodes: Vec<String> = (0..g.n)
            .map(|i| format!("(:P {{entity_id:'n{i}'}})"))
            .collect();
        execute(
            &db,
            &format!("CREATE {}", nodes.join(",")),
            &BTreeMap::new(),
        )
        .unwrap();
    }
    for (a, b, w, t) in &g.edges {
        let t = ["T", "U"][*t];
        let q = format!("MATCH (a:P {{entity_id:'n{a}'}}), (b:P {{entity_id:'n{b}'}}) CREATE (a)-[:{t} {{w:{w}}}]->(b)");
        execute(&db, &q, &BTreeMap::new()).unwrap();
    }
    (dir, db)
}

fn show(out: &Out) -> String {
    match out {
        Out::Value(Value::Str(s)) => s.clone(),
        Out::Value(Value::Int(n)) => n.to_string(),
        Out::Value(Value::Float(f)) => format!("{f:.12}"),
        Out::Value(Value::Null) => "null".into(),
        Out::Value(Value::List(items)) => format!(
            "[{}]",
            items
                .iter()
                .map(|v| show(&Out::Value(v.clone())))
                .collect::<Vec<_>>()
                .join(",")
        ),
        other => format!("{other:?}"),
    }
}

fn query(db: &Database, q: &str) -> Result<Vec<Vec<String>>, String> {
    execute(db, q, &BTreeMap::new())
        .map(|o| {
            o.rows
                .iter()
                .map(|r| r.iter().map(show).collect())
                .collect()
        })
        .map_err(|e| e.to_string())
}

fn rows(db: &Database, q: &str) -> Vec<Vec<String>> {
    query(db, q).unwrap_or_else(|e| panic!("{q}: {e}"))
}

fn index(name: &str) -> usize {
    name[1..].parse().unwrap()
}

// ---- Louvain ----

/// The modularity of a partition, from the definition, on a dense matrix.
fn modularity_ref(g: &G, weighted: bool, comm: &[i64]) -> f64 {
    let n = g.n;
    let mut a = vec![vec![0.0f64; n]; n];
    for &(u, v, w, _) in &g.edges {
        let w = if weighted { w as f64 } else { 1.0 };
        if u == v {
            a[u][u] += 2.0 * w;
        } else {
            a[u][v] += w;
            a[v][u] += w;
        }
    }
    let k: Vec<f64> = a.iter().map(|r| r.iter().sum()).collect();
    let m2: f64 = k.iter().sum();
    if m2 == 0.0 {
        return 0.0;
    }
    let mut q = 0.0;
    for i in 0..n {
        for j in 0..n {
            if comm[i] == comm[j] {
                q += a[i][j] - k[i] * k[j] / m2;
            }
        }
    }
    q / m2
}

fn louvain(db: &Database, weighted: bool) -> Vec<(usize, i64, f64)> {
    let opts = if weighted {
        "{weightAttribute:'w'}"
    } else {
        "{}"
    };
    let mut r: Vec<_> = rows(db, &format!("CALL algo.louvain({opts}) YIELD node, communityId, modularity RETURN node.entity_id, communityId, modularity"))
        .into_iter()
        .map(|r| (index(&r[0]), r[1].parse().unwrap(), r[2].parse().unwrap()))
        .collect();
    r.sort_by_key(|r| r.0);
    r
}

#[test]
fn louvain_keeps_its_invariants_on_random_graphs() {
    for seed in 0..60 {
        let g = random(seed);
        let (_d, db) = load(&g);
        for weighted in [false, true] {
            let got = louvain(&db, weighted);
            assert_eq!(got.len(), g.n, "{seed} {g:?}");
            if g.n == 0 {
                continue;
            }
            let comm: Vec<i64> = got.iter().map(|r| r.1).collect();
            let q = got[0].2;
            assert!(got.iter().all(|r| r.2 == q), "one modularity for all rows");
            let want = modularity_ref(&g, weighted, &comm);
            assert!(
                (q - want).abs() < 1e-9,
                "seed {seed} {weighted} {comm:?} {g:?}: {q} vs {want}"
            );
            let separate: Vec<i64> = (0..g.n as i64).collect();
            assert!(
                q >= modularity_ref(&g, weighted, &separate) - 1e-9,
                "seed {seed} worse than all separate"
            );
            // The same data gives the same answer, in the same database and in a fresh one.
            assert_eq!(got, louvain(&db, weighted));
            let (_e, again) = load(&g);
            assert_eq!(got, louvain(&again, weighted), "seed {seed}");
        }
    }
}

#[test]
fn louvain_finds_planted_communities() {
    // Three cliques of five, each pair of neighbouring ones joined by one relationship.
    let mut edges = vec![];
    for c in 0..3 {
        for i in 0..5 {
            for j in i + 1..5 {
                edges.push((c * 5 + i, c * 5 + j, 1, 0));
            }
        }
    }
    edges.push((4, 5, 1, 0));
    edges.push((9, 10, 1, 0));
    let g = G { n: 15, edges };
    let (_d, db) = load(&g);
    let got = louvain(&db, false);
    for c in 0..3 {
        assert!((0..5).all(|i| got[c * 5 + i].1 == got[c * 5].1), "{got:?}");
    }
    assert_eq!(
        got.iter()
            .map(|r| r.1)
            .collect::<std::collections::BTreeSet<_>>()
            .len(),
        3
    );
}

#[test]
fn louvain_on_two_triangles_joined_by_one_relationship() {
    // m = 7; each triangle holds 3 relationships and degree 7: Q = 2 * (6/14 - (7/14)^2) = 5/14.
    let g = G {
        n: 6,
        edges: [(0, 1), (1, 2), (2, 0), (3, 4), (4, 5), (5, 3), (2, 3)]
            .map(|(a, b)| (a, b, 1, 0))
            .to_vec(),
    };
    let (_d, db) = load(&g);
    let got = louvain(&db, false);
    assert!((got[0].2 - 5.0 / 14.0).abs() < 1e-12, "{got:?}");
    assert!(got[0].1 == got[1].1 && got[1].1 == got[2].1);
    assert!(got[3].1 == got[4].1 && got[4].1 == got[5].1 && got[0].1 != got[3].1);
}

#[test]
fn louvain_refuses_what_it_cannot_use() {
    let (_d, db) = load(&random(3));
    for bad in [
        "{maxLevels:0}",
        "{maxIterations:0}",
        "{nope:1}",
        "{weightAttribute:'missing'}",
    ] {
        assert!(
            query(
                &db,
                &format!("CALL algo.louvain({bad}) YIELD node RETURN node")
            )
            .is_err(),
            "{bad}"
        );
    }
}

// ---- Node similarity ----

fn out_sets(g: &G) -> Vec<std::collections::BTreeSet<usize>> {
    let mut sets = vec![std::collections::BTreeSet::new(); g.n];
    for &(a, b, ..) in &g.edges {
        sets[a].insert(b);
    }
    sets
}

/// Every pair, one by one: Jaccard of the out-neighbour sets, as a list of (node1, node2, score).
fn similarity_ref(
    g: &G,
    top: usize,
    cutoff: f64,
    degree_cutoff: usize,
) -> Vec<(usize, usize, f64)> {
    let sets = out_sets(g);
    let mut all = vec![];
    for u in 0..g.n {
        let mut mine = vec![];
        for v in 0..g.n {
            if u == v || sets[u].len() < degree_cutoff || sets[v].len() < degree_cutoff {
                continue;
            }
            let common = sets[u].intersection(&sets[v]).count() as f64;
            let union = sets[u].union(&sets[v]).count() as f64;
            let s = common / (sets[u].len() as f64 + sets[v].len() as f64 - common);
            assert!((s - common / union).abs() < 1e-12);
            if common > 0.0 && s >= cutoff {
                mine.push((u, v, s));
            }
        }
        mine.sort_by(|a, b| b.2.total_cmp(&a.2).then(a.1.cmp(&b.1)));
        mine.truncate(top);
        all.extend(mine);
    }
    all
}

fn similarity(db: &Database, options: &str) -> Result<Vec<(usize, usize, f64)>, String> {
    query(db, &format!("CALL algo.nodeSimilarity({options}) YIELD node1, node2, similarity RETURN node1.entity_id, node2.entity_id, similarity"))
        .map(|r| r.iter().map(|r| (index(&r[0]), index(&r[1]), r[2].parse().unwrap())).collect())
}

#[test]
fn node_similarity_matches_the_pairwise_reference() {
    for seed in 0..60 {
        let g = random(seed + 1000);
        let (_d, db) = load(&g);
        for (top, cutoff, degree) in [
            (10, 0.0, 1),
            (1, 0.0, 1),
            (2, 0.3, 1),
            (100, 0.0, 2),
            (3, 0.5, 2),
        ] {
            let got = similarity(
                &db,
                &format!("{{topK:{top}, similarityCutoff:{cutoff}, degreeCutoff:{degree}}}"),
            )
            .unwrap();
            let want = similarity_ref(&g, top, cutoff, degree);
            assert_eq!(
                got.len(),
                want.len(),
                "seed {seed} {g:?} {top} {cutoff} {degree}"
            );
            for (a, b) in got.iter().zip(&want) {
                assert!(
                    a.0 == b.0 && a.1 == b.1 && (a.2 - b.2).abs() < 1e-9,
                    "seed {seed} {g:?}: {a:?} vs {b:?}"
                );
            }
        }
    }
}

#[test]
fn node_similarity_on_a_small_example() {
    // a -> {x, y, z}, b -> {y, z, w}: two shared of four in all, so 1/2; c -> {x}: 1/3 with a.
    let g = G {
        n: 7,
        edges: [(0, 3), (0, 4), (0, 5), (1, 4), (1, 5), (1, 6), (2, 3)]
            .map(|(a, b)| (a, b, 1, 0))
            .to_vec(),
    };
    let (_d, db) = load(&g);
    let got = similarity(&db, "{topK:1}").unwrap();
    assert_eq!(
        got.iter().map(|r| (r.0, r.1)).collect::<Vec<_>>(),
        [(0, 1), (1, 0), (2, 0)]
    );
    assert!(
        (got[0].2 - 0.5).abs() < 1e-12 && (got[2].2 - 1.0 / 3.0).abs() < 1e-12,
        "{got:?}"
    );
}

#[test]
fn node_similarity_refuses_bad_options() {
    let (_d, db) = load(&random(5));
    for bad in [
        "{topK:0}",
        "{degreeCutoff:0}",
        "{similarityCutoff:2}",
        "{similarityCutoff:-0.1}",
        "{nope:1}",
    ] {
        assert!(similarity(&db, bad).is_err(), "{bad}");
    }
}

// ---- Triangle count and clustering coefficient ----

/// The simple undirected graph: no loops, one neighbour once.
fn neighbours(g: &G) -> Vec<std::collections::BTreeSet<usize>> {
    let mut sets = vec![std::collections::BTreeSet::new(); g.n];
    for &(a, b, ..) in &g.edges {
        if a != b {
            sets[a].insert(b);
            sets[b].insert(a);
        }
    }
    sets
}

fn triangles(db: &Database) -> Vec<(i64, f64)> {
    let mut r: Vec<_> = rows(db, "CALL algo.triangleCount() YIELD node, triangles, coefficient RETURN node.entity_id, triangles, coefficient")
        .into_iter()
        .map(|r| (index(&r[0]), r[1].parse().unwrap(), r[2].parse().unwrap()))
        .collect();
    r.sort_by_key(|r| r.0);
    r.into_iter().map(|r| (r.1, r.2)).collect()
}

#[test]
fn triangles_match_the_triple_loop() {
    for seed in 0..60 {
        let g = random(seed + 2000);
        let (_d, db) = load(&g);
        let adj = neighbours(&g);
        let got = triangles(&db);
        assert_eq!(got.len(), g.n);
        for v in 0..g.n {
            let mut t = 0;
            for a in 0..g.n {
                for b in a + 1..g.n {
                    if a != v
                        && b != v
                        && adj[v].contains(&a)
                        && adj[v].contains(&b)
                        && adj[a].contains(&b)
                    {
                        t += 1;
                    }
                }
            }
            let d = adj[v].len() as f64;
            let c = if d < 2.0 {
                0.0
            } else {
                t as f64 / (d * (d - 1.0) / 2.0)
            };
            assert_eq!(got[v].0, t, "seed {seed} node {v} {g:?}");
            assert!(
                (got[v].1 - c).abs() < 1e-9,
                "seed {seed} node {v}: {} vs {c}",
                got[v].1
            );
        }
    }
}

#[test]
fn triangles_on_a_small_example() {
    // 0-1-2 is a triangle, 3 hangs off 2: node 2 has 3 neighbours and 1 triangle, 1/3.
    let g = G {
        n: 4,
        edges: [(0, 1), (1, 2), (2, 0), (2, 3)]
            .map(|(a, b)| (a, b, 1, 0))
            .to_vec(),
    };
    let (_d, db) = load(&g);
    let got = triangles(&db);
    assert_eq!(got.iter().map(|r| r.0).collect::<Vec<_>>(), [1, 1, 1, 0]);
    assert!(
        (got[0].1 - 1.0).abs() < 1e-12 && (got[2].1 - 1.0 / 3.0).abs() < 1e-12 && got[3].1 == 0.0
    );
}

// ---- K-core ----

#[test]
fn k_core_matches_repeated_peeling() {
    for seed in 0..60 {
        let g = random(seed + 3000);
        let (_d, db) = load(&g);
        let adj = neighbours(&g);
        // The k-core is what is left after removing nodes of fewer than k neighbours until none is.
        let mut want = vec![0usize; g.n];
        for k in 1..=g.n {
            let mut alive = vec![true; g.n];
            loop {
                let weak = (0..g.n)
                    .find(|&v| alive[v] && adj[v].iter().filter(|&&u| alive[u]).count() < k);
                match weak {
                    Some(v) => alive[v] = false,
                    None => break,
                }
            }
            for v in 0..g.n {
                if alive[v] {
                    want[v] = k;
                }
            }
        }
        let mut got: Vec<_> = rows(
            &db,
            "CALL algo.kCore() YIELD node, coreValue RETURN node.entity_id, coreValue",
        )
        .into_iter()
        .map(|r| (index(&r[0]), r[1].parse::<usize>().unwrap()))
        .collect();
        got.sort();
        assert_eq!(
            got.into_iter().map(|r| r.1).collect::<Vec<_>>(),
            want,
            "seed {seed} {g:?}"
        );
    }
}

#[test]
fn k_core_on_a_small_example() {
    // A square with one diagonal (2-core) and a tail of two nodes (1-core), one isolated node.
    let g = G {
        n: 7,
        edges: [(0, 1), (1, 2), (2, 3), (3, 0), (0, 2), (3, 4), (4, 5)]
            .map(|(a, b)| (a, b, 1, 0))
            .to_vec(),
    };
    let (_d, db) = load(&g);
    let got = rows(&db, "CALL algo.kCore() YIELD node, coreValue RETURN node.entity_id, coreValue ORDER BY node.entity_id");
    assert_eq!(
        got.iter().map(|r| r[1].as_str()).collect::<Vec<_>>(),
        ["2", "2", "2", "2", "1", "1", "0"]
    );
}

// ---- Closeness ----

fn closeness(db: &Database, faust: bool) -> Vec<(f64, usize)> {
    let mut r: Vec<_> = rows(db, &format!("CALL algo.closeness({{wassermanFaust:{faust}}}) YIELD node, score, reachable RETURN node.entity_id, score, reachable"))
        .into_iter()
        .map(|r| (index(&r[0]), r[1].parse().unwrap(), r[2].parse().unwrap()))
        .collect();
    r.sort_by_key(|r| r.0);
    r.into_iter().map(|r| (r.1, r.2)).collect()
}

#[test]
fn closeness_matches_floyd_warshall() {
    for seed in 0..60 {
        let g = random(seed + 4000);
        let (_d, db) = load(&g);
        let n = g.n;
        let inf = usize::MAX / 4;
        let mut d = vec![vec![inf; n]; n];
        for i in 0..n {
            d[i][i] = 0;
        }
        for &(a, b, ..) in &g.edges {
            d[a][b] = d[a][b].min(1);
        }
        for k in 0..n {
            for i in 0..n {
                for j in 0..n {
                    d[i][j] = d[i][j].min(d[i][k] + d[k][j]);
                }
            }
        }
        for faust in [false, true] {
            let got = closeness(&db, faust);
            assert_eq!(got.len(), n);
            for u in 0..n {
                let reach: Vec<usize> = (0..n)
                    .filter(|&v| v != u && d[u][v] < inf)
                    .map(|v| d[u][v])
                    .collect();
                let (r, s) = (reach.len() as f64, reach.iter().sum::<usize>() as f64);
                let want = match (reach.is_empty(), faust) {
                    (true, _) => 0.0,
                    (_, false) => r / s,
                    (_, true) => (r / (n - 1) as f64) * (r / s),
                };
                assert!(
                    (got[u].0 - want).abs() < 1e-9,
                    "seed {seed} node {u} {faust}: {} vs {want} {g:?}",
                    got[u].0
                );
                assert_eq!(got[u].1, reach.len());
            }
        }
    }
}

#[test]
fn closeness_on_a_path_with_an_isolated_node() {
    // a -> b -> c, and d alone. From a: distances 1 and 2, so 2/3 by default and
    // (2/3) * (2/3) = 4/9 with the Wasserman-Faust factor for the 3 other nodes.
    let g = G {
        n: 4,
        edges: [(0, 1), (1, 2)].map(|(a, b)| (a, b, 1, 0)).to_vec(),
    };
    let (_d, db) = load(&g);
    let (plain, faust) = (closeness(&db, false), closeness(&db, true));
    assert!((plain[0].0 - 2.0 / 3.0).abs() < 1e-12 && (faust[0].0 - 4.0 / 9.0).abs() < 1e-12);
    assert_eq!((plain[2].0, plain[3].0), (0.0, 0.0));
    assert!((plain[1].0 - 1.0).abs() < 1e-12);
}

// ---- FastRP ----

fn fast_rp(db: &Database, options: &str) -> Vec<Vec<f64>> {
    let mut r: Vec<_> = rows(
        db,
        &format!(
            "CALL algo.fastRP({options}) YIELD node, embedding RETURN node.entity_id, embedding"
        ),
    )
    .into_iter()
    .map(|r| {
        let v = r[1].trim_matches(|c| c == '[' || c == ']');
        (
            index(&r[0]),
            v.split(',')
                .filter(|s| !s.is_empty())
                .map(|s| s.parse().unwrap())
                .collect::<Vec<f64>>(),
        )
    })
    .collect();
    r.sort_by_key(|r| r.0);
    r.into_iter().map(|r| r.1).collect()
}

fn norm(v: &[f64]) -> f64 {
    v.iter().map(|x| x * x).sum::<f64>().sqrt()
}

#[test]
fn fast_rp_is_seeded_unit_length_and_the_size_asked() {
    for seed in 0..30 {
        let g = random(seed + 5000);
        let (_d, db) = load(&g);
        let adj = neighbours(&g);
        let a = fast_rp(&db, "{embeddingDimension:24, randomSeed:7}");
        assert_eq!(a.len(), g.n);
        for (v, e) in a.iter().enumerate() {
            assert_eq!(e.len(), 24);
            // Nothing within reach: nothing to embed.
            if adj[v].is_empty() {
                assert_eq!(norm(e), 0.0, "seed {seed} node {v}");
            } else {
                assert!(
                    (norm(e) - 1.0).abs() < 1e-6 || norm(e) == 0.0,
                    "{seed} {v} {}",
                    norm(e)
                );
            }
        }
        assert_eq!(a, fast_rp(&db, "{embeddingDimension:24, randomSeed:7}"));
        let (_e, again) = load(&g);
        assert_eq!(a, fast_rp(&again, "{embeddingDimension:24, randomSeed:7}"));
        if adj.iter().any(|s| !s.is_empty()) {
            assert_ne!(a, fast_rp(&db, "{embeddingDimension:24, randomSeed:8}"));
        }
    }
}

#[test]
fn fast_rp_on_a_path_follows_the_neighbour_averages() {
    // a - b - c. One step gives a and c the start of b, and b the mean of the starts of a and c;
    // two steps give b its own start back. So with weights [1] a and c agree, and the second step
    // of b is the first of a.
    let g = G {
        n: 3,
        edges: [(0, 1), (1, 2)].map(|(a, b)| (a, b, 1, 0)).to_vec(),
    };
    let (_d, db) = load(&g);
    let one = fast_rp(&db, "{embeddingDimension:64, iterationWeights:[1]}");
    let two = fast_rp(&db, "{embeddingDimension:64, iterationWeights:[0, 1]}");
    assert_eq!(one[0], one[2]);
    assert_ne!(one[0], one[1]);
    for (x, y) in one[0].iter().zip(&two[1]) {
        assert!((x - y).abs() < 1e-6);
    }
    // The weights add the steps up: [3, 4] is the unit vector along 3 * first + 4 * second.
    let (first, second) = (one, two);
    let mixed = fast_rp(&db, "{embeddingDimension:64, iterationWeights:[3, 4]}");
    for v in 0..3 {
        let mut want: Vec<f64> = (0..64)
            .map(|j| 3.0 * first[v][j] + 4.0 * second[v][j])
            .collect();
        let n = norm(&want);
        want.iter_mut().for_each(|x| *x /= n);
        for j in 0..64 {
            assert!((mixed[v][j] - want[j]).abs() < 1e-5, "node {v}");
        }
    }
}

#[test]
fn fast_rp_embeddings_can_be_stored_and_searched() {
    let g = G {
        n: 6,
        edges: [(0, 1), (1, 2), (2, 3), (3, 4), (4, 5), (2, 4)]
            .map(|(a, b)| (a, b, 1, 0))
            .to_vec(),
    };
    let (_d, db) = load(&g);
    rows(&db, "CREATE VECTOR INDEX emb IF NOT EXISTS FOR (p:P) ON (p.emb) OPTIONS {indexConfig: {`vector.dimensions`: 32, `vector.similarity_function`: 'cosine'}}");
    db.build_pending_indexes().unwrap();
    rows(
        &db,
        "CALL algo.fastRP({embeddingDimension:32}) YIELD node, embedding SET node.emb = embedding",
    );
    for v in 0..6 {
        let found = rows(&db, &format!("MATCH (p:P {{entity_id:'n{v}'}}) CALL db.index.vector.queryNodes('emb', 1, p.emb) YIELD node RETURN node.entity_id"));
        assert_eq!(found, [[format!("n{v}")]]);
    }
}

#[test]
fn fast_rp_refuses_bad_options() {
    let (_d, db) = load(&random(5));
    for bad in [
        "{embeddingDimension:0}",
        "{embeddingDimension:5000}",
        "{iterationWeights:[]}",
        "{iterationWeights:[-1]}",
        "{iterationWeights:'a'}",
        "{iterationWeights:[1e308]}",
        "{normalizationStrength:1e308}",
        "{normalizationStrength:-11}",
        "{randomSeed:'x'}",
        "{nope:1}",
    ] {
        assert!(
            query(
                &db,
                &format!("CALL algo.fastRP({bad}) YIELD node RETURN node")
            )
            .is_err(),
            "{bad}"
        );
    }
}

// ---- Eigenvector centrality ----

fn eigenvector(db: &Database, options: &str) -> Vec<f64> {
    let mut r: Vec<_> = rows(db, &format!("CALL algo.eigenvectorCentrality({options}) YIELD node, score RETURN node.entity_id, score"))
        .into_iter()
        .map(|r| (index(&r[0]), r[1].parse().unwrap()))
        .collect();
    r.sort_by_key(|r| r.0);
    r.into_iter().map(|r| r.1).collect()
}

/// `rounds` steps of x <- (A^T + I) x on a dense matrix, normalised each time.
fn eigenvector_ref(g: &G, weighted: bool, rounds: usize) -> Vec<f64> {
    let n = g.n;
    let mut a = vec![vec![0.0f64; n]; n];
    for &(u, v, w, _) in &g.edges {
        a[u][v] += if weighted { w as f64 } else { 1.0 };
    }
    let mut x = vec![1.0 / (n as f64).sqrt(); n];
    for _ in 0..rounds {
        let mut y = x.clone();
        for v in 0..n {
            for u in 0..n {
                y[v] += a[u][v] * x[u];
            }
        }
        let norm = norm(&y);
        x = y.iter().map(|v| v / norm).collect();
    }
    x
}

#[test]
fn eigenvector_matches_the_dense_iteration() {
    for seed in 0..60 {
        let g = random(seed + 6000);
        let (_d, db) = load(&g);
        for weighted in [false, true] {
            let w = if weighted {
                ", weightAttribute:'w'"
            } else {
                ""
            };
            let got = eigenvector(&db, &format!("{{maxIterations:25, tolerance:0{w}}}"));
            assert_eq!(got.len(), g.n);
            if g.n == 0 {
                continue;
            }
            let want = eigenvector_ref(&g, weighted, 25);
            for v in 0..g.n {
                assert!(
                    (got[v] - want[v]).abs() < 1e-9,
                    "seed {seed} {weighted} node {v}: {} vs {} {g:?}",
                    got[v],
                    want[v]
                );
            }
        }
    }
}

#[test]
fn eigenvector_of_a_path_is_known() {
    // The path a - b - c, both ways: the leading eigenvector of its adjacency matrix is
    // (1, sqrt 2, 1) / 2.
    let g = G {
        n: 3,
        edges: [(0, 1), (1, 0), (1, 2), (2, 1)]
            .map(|(a, b)| (a, b, 1, 0))
            .to_vec(),
    };
    let (_d, db) = load(&g);
    let got = eigenvector(&db, "{maxIterations:1000, tolerance:1e-13}");
    let want = [0.5, 0.5 * 2f64.sqrt(), 0.5];
    for v in 0..3 {
        assert!((got[v] - want[v]).abs() < 1e-9, "{got:?}");
    }
}

#[test]
fn eigenvector_refuses_bad_options() {
    let (_d, db) = load(&random(5));
    for bad in [
        "{maxIterations:0}",
        "{tolerance:-1}",
        "{weightAttribute:'missing'}",
        "{nope:1}",
    ] {
        assert!(
            query(
                &db,
                &format!("CALL algo.eigenvectorCentrality({bad}) YIELD node RETURN node")
            )
            .is_err(),
            "{bad}"
        );
    }
}

const CALLS: [(&str, &str); 7] = [
    ("algo.louvain()", "node"),
    ("algo.nodeSimilarity()", "node1"),
    ("algo.triangleCount()", "node"),
    ("algo.kCore()", "node"),
    ("algo.closeness()", "node"),
    ("algo.fastRP({embeddingDimension: 8})", "node"),
    ("algo.eigenvectorCentrality()", "node"),
];

#[test]
fn every_call_ends_at_its_deadline_and_gives_its_memory_back() {
    use std::{sync::Arc, time::Duration};
    let (_dir, db) = load(&random(5));
    for (call, field) in CALLS {
        let query = format!("CALL {call} YIELD {field} RETURN {field}.entity_id");
        let pool = Arc::new(QueryMemoryPool::new(1 << 20));
        let limits = ExecutionLimits {
            memory_bytes: 1 << 20,
            timeout: Some(Duration::ZERO),
        };
        let mut tx = QueryTransaction::begin_with_pool(&db, limits, Arc::clone(&pool)).unwrap();
        let out = tx.run(&query, &BTreeMap::new());
        assert!(matches!(out, Err(ExecError::TimedOut)), "{call}");
        assert_eq!(tx.state(), QueryTransactionState::Failed);
        assert_eq!(pool.usage().reserved_bytes, 0, "{call}");
    }
}

#[test]
fn a_transaction_sees_its_own_writes_and_nobody_else_does() {
    let none = BTreeMap::new();
    let (_dir, db) = open();
    let mut tx = QueryTransaction::begin(&db).unwrap();
    // A triangle with a tail: every call has a row for each of its nodes.
    tx.run(
        "UNWIND range(0, 3) AS i CREATE (:P {entity_id: toString(i)})",
        &none,
    )
    .unwrap();
    tx.run(
        "UNWIND [['0','1'],['1','2'],['2','0'],['3','0']] AS e \
         MATCH (a:P {entity_id: e[0]}), (b:P {entity_id: e[1]}) CREATE (a)-[:T]->(b)",
        &none,
    )
    .unwrap();
    for (call, field) in CALLS {
        let query = format!("CALL {call} YIELD {field} RETURN count({field}) AS n");
        // Only 2 and 3 have a neighbour in common (0).
        let own = if field == "node1" { 2 } else { 4 };
        let rows = tx.run(&query, &none).unwrap().rows;
        assert_eq!(rows, vec![vec![Out::Value(Value::Int(own))]], "{call}");
        let rows = execute(&db, &query, &none).unwrap().rows;
        assert_eq!(rows, vec![vec![Out::Value(Value::Int(0))]], "{call}");
    }
}

#[test]
fn a_weight_too_big_to_add_up_is_refused() {
    let none = BTreeMap::new();
    let (_dir, db) = open();
    let make = "CREATE (:P {entity_id: 'a'})-[:T {w: 1e308}]->(:P {entity_id: 'b'})";
    execute(&db, make, &none).unwrap();
    for name in ["louvain", "eigenvectorCentrality"] {
        let call = |options: &str| {
            let query = format!("CALL algo.{name}({options}) YIELD node RETURN count(node)");
            execute(&db, &query, &none)
        };
        let error = call("{weightAttribute: 'w'}").unwrap_err().to_string();
        assert!(error.contains("at most 1e100"), "{error}");
        call("").unwrap();
    }
}
