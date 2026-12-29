//! What the query budget charges for `algo.*` covers what the process really allocates.
use brainwire_core::{schema::GraphMapping, value::Value};
use brainwire_cypher::{execute, execute_with_limits, ExecError, ExecutionLimits};
use brainwire_store::db::{Database, Resources, StoreConfig};
use std::{
    alloc::{GlobalAlloc, Layout, System},
    cell::Cell,
    collections::BTreeMap,
};

thread_local! {
    static LIVE: Cell<isize> = const { Cell::new(0) };
    static PEAK: Cell<isize> = const { Cell::new(0) };
}

fn grow(bytes: isize) {
    let _ = LIVE.try_with(|live| {
        live.set(live.get() + bytes);
        let _ = PEAK.try_with(|peak| peak.set(peak.get().max(live.get())));
    });
}

struct Observed;

#[global_allocator]
static ALLOCATOR: Observed = Observed;

unsafe impl GlobalAlloc for Observed {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        grow(layout.size() as isize);
        unsafe { System.alloc(layout) }
    }
    unsafe fn dealloc(&self, pointer: *mut u8, layout: Layout) {
        grow(-(layout.size() as isize));
        unsafe { System.dealloc(pointer, layout) }
    }
    unsafe fn realloc(&self, pointer: *mut u8, layout: Layout, size: usize) -> *mut u8 {
        grow(size as isize - layout.size() as isize);
        unsafe { System.realloc(pointer, layout, size) }
    }
}

/// The most this thread held while `query` ran, and the smallest budget that admits it.
fn measure(db: &Database, query: &str) -> (usize, usize) {
    let run = |memory_bytes: usize| {
        let limits = ExecutionLimits {
            memory_bytes,
            timeout: None,
        };
        match execute_with_limits(db, query, &BTreeMap::new(), limits) {
            Ok(_) => true,
            Err(ExecError::MemoryLimit { .. }) => false,
            Err(error) => panic!("{query}: {error}"),
        }
    };
    let before = LIVE.get();
    PEAK.set(before);
    assert!(run(4 << 30));
    let held = (PEAK.get() - before) as usize;
    let (mut low, mut high) = (0, 4 << 30);
    while high - low > high / 64 {
        let middle = low + (high - low) / 2;
        if run(middle) {
            high = middle;
        } else {
            low = middle;
        }
    }
    (held, high)
}

#[test]
fn the_budget_covers_what_algorithms_allocate() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path(), &Resources::new(StoreConfig::for_tests())).unwrap();
    let mapping: GraphMapping = serde_json::from_value(serde_json::json!({
        "version": "1",
        "nodes": [{"label":"P","properties":["n"],"indexed_fields":["n"]}],
        "edges": [{"type":"T","from":{"label":"P"},"to":{"label":"P"},"properties":["w"]},
                  {"type":"HUB","from":{"label":"P"},"to":{"label":"P"},"properties":["w"]}]
    }))
    .unwrap();
    db.apply_ontology(&mapping).unwrap();
    let size =
        |name: &str, default: i64| std::env::var(name).map_or(default, |v| v.parse().unwrap());
    let (nodes, degree) = (size("NODES", 1500), size("DEGREE", 6));
    let mut from = 0;
    while from < nodes {
        let p = BTreeMap::from([
            ("a".to_string(), Value::Int(from)),
            ("b".to_string(), Value::Int((from + 5000).min(nodes) - 1)),
        ]);
        execute(
            &db,
            "UNWIND range($a, $b) AS i CREATE (:P {entity_id: toString(i), n: i})",
            &p,
        )
        .unwrap();
        from += 5000;
    }
    for d in 1..=degree {
        let mut from = 0;
        while from < nodes {
            let p = BTreeMap::from([
                ("a".to_string(), Value::Int(from)),
                ("b".to_string(), Value::Int((from + 5000).min(nodes) - 1)),
                ("d".to_string(), Value::Int(d * d * 7)),
                ("n".to_string(), Value::Int(nodes)),
            ]);
            execute(&db, "UNWIND range($a, $b) AS i MATCH (a:P {entity_id: toString(i)}), (b:P {entity_id: toString((i * 3 + $d) % $n)}) CREATE (a)-[:T {w: 1}]->(b)", &p).unwrap();
            from += 5000;
        }
    }
    // Every node shares the neighbour 0: each is similar to all the others.
    let hub = "MATCH (a:P), (b:P {entity_id: '0'}) CREATE (a)-[:HUB {w: 1}]->(b)";
    execute(&db, hub, &BTreeMap::new()).unwrap();
    // What the first call of a thread sets up for the ones after it is not part of any.
    execute(
        &db,
        "CALL algo.WCC() YIELD node RETURN count(node)",
        &BTreeMap::new(),
    )
    .unwrap();
    let mut short = vec![];
    for call in [
        "algo.WCC() YIELD node, componentId",
        "algo.pageRank(null, null) YIELD node, score",
        "algo.labelPropagation() YIELD node, communityId",
        "algo.louvain({weightAttribute: 'w'}) YIELD node, communityId, modularity",
        "algo.nodeSimilarity({topK: 5}) YIELD node1, node2, similarity",
        "algo.nodeSimilarity({relationshipTypes: ['HUB'], topK: 1}) YIELD node1, node2, similarity",
        "algo.triangleCount() YIELD node, triangles, coefficient",
        "algo.kCore() YIELD node, coreValue",
        "algo.closeness() YIELD node, score, reachable",
        "algo.fastRP({embeddingDimension: 16}) YIELD node, embedding",
        "algo.eigenvectorCentrality({weightAttribute: 'w'}) YIELD node, score",
        "algo.betweenness({samplingSize: 1, samplingSeed: 3}) YIELD node, score",
        "algo.MSF({weightAttribute: 'w'}) YIELD edges, nodes",
        "algo.MSF({relationshipTypes: ['NONE']}) YIELD edges, nodes",
        "algo.maxFlow({sourceNodes: [a], targetNodes: [b], relationshipTypes: ['T'], capacityProperty: 'w'}) YIELD maxFlow",
        "algo.BFS(a, -1, null) YIELD nodes, edges",
    ] {
        let ends = "MATCH (a:P {entity_id: '1'}), (b:P {entity_id: '2'})";
        let started = std::time::Instant::now();
        let (held, charged) = measure(&db, &format!("{ends} CALL {call} RETURN count(*)"));
        println!("{call}: held {held} charged {charged} ratio {:.2} {:?}", charged as f64 / held as f64, started.elapsed());
        if charged < held {
            short.push(call);
        }
    }
    assert!(short.is_empty(), "charged less than held: {short:?}");
}
