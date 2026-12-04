//! Differential oracle for the native BM25 full-text index.
//!
//! The oracle never calls an index internal. From the live node rows it builds
//! its own postings (a plain `HashMap`), counts N, df, tf, field lengths and
//! avgdl from scratch, scores with the spec's BM25F formula, filters with
//! `ReadVisibility::is_visible` on each node's ACL, sorts by (score desc, node
//! id asc) and pages. Only tokenization is shared (the public analyzer).
//!
//! `PROPTEST_CASES=n` overrides the default case count (CI: 64).

use std::collections::{BTreeMap, HashMap};
use std::path::Path;

use brainwire_core::acl::{NodeAcl, ReadVisibility};
use brainwire_core::fulltext::{tokens, Analyzer};
use brainwire_core::schema::{FulltextIndex, FulltextState, GraphMapping};
use brainwire_core::value::Value;
use brainwire_cypher::{execute, Out, QueryAccess, QueryTransaction};
use brainwire_store::db::{Database, Resources, StoreConfig};
use brainwire_store::fulltext::{audit, recount};
use brainwire_store::replicated_apply::{apply, ApplyLimits, Batch};
use brainwire_store::txn::Cf;
use proptest::prelude::*;

const FIELDS: [&str; 3] = ["title", "body", "tags"];
const MAPPING: &str = r#"{"version":"1","nodes":[{"label":"Ticket",
    "properties":["title","body","tags"]}]}"#;
const ONTOLOGY: &str = r#"{"version":"1","nodes":[{"label":"Ticket",
    "properties":["title","body","tags"],"fulltext_fields":["title","body","tags"]}]}"#;
const K1: f64 = 1.2;
const B: f64 = 0.75;

/// Words usable in queries: accented, unaccented, NFC and NFD spellings.
const VOCAB: [&str; 30] = [
    "ação",
    "acao",
    "São",
    "Sa\u{303}o",
    "coração",
    "coracao",
    "falha",
    "deploy",
    "rollback",
    "relatório",
    "relatorio",
    "the",
    "de",
    "não",
    "nao",
    "über",
    "uber",
    "résumé",
    "resume",
    "café",
    "cafe",
    "Ñandú",
    "nandu",
    "straße",
    "strasse",
    "Æther",
    "server",
    "erro",
    "cliente",
    "pedido",
];
/// Document-only extras: punctuation-only, a hyphenated and a numeric token.
/// Queries draw the first `QUERY_EXTRA` of them (`!!!` is query syntax).
const EXTRA: [&str; 3] = ["e-mail", "3.14", "!!!"];
const QUERY_EXTRA: usize = 2;
const ABSENT: [&str; 3] = ["zzzz", "qqqq", "xxxx"];
const D1: &str = "knowledge-doc:1111111111111111111111111111111111111111111111111111111111111111";
const D2: &str = "knowledge-doc:2222222222222222222222222222222222222222222222222222222222222222";
const PRINCIPALS: [&str; 5] = ["p1", "p2", "p3", D1, D2];
const CONNECTORS: [&str; 3] = ["c1", "c2", "c3"];

fn cases(default: u32) -> u32 {
    std::env::var("PROPTEST_CASES")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

/// Fixed by default so a CI failure replays; `BW_ORACLE_SEED=<u64>` explores.
fn seed() -> u64 {
    std::env::var("BW_ORACLE_SEED")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(0x0005_eedf_7b25)
}

fn config() -> ProptestConfig {
    let seed = seed();
    eprintln!("fulltext oracle: seed {seed} (BW_ORACLE_SEED to change)");
    ProptestConfig {
        cases: cases(64),
        rng_seed: proptest::test_runner::RngSeed::Fixed(seed),
        failure_persistence: None,
        ..ProptestConfig::default()
    }
}

// ---------------------------------------------------------------- generation

#[derive(Clone, Debug)]
enum Pv {
    Str(String),
    Int(i64),
    Absent,
}

#[derive(Clone, Debug)]
struct AclSpec {
    allow: Vec<String>,
    deny: Vec<String>,
    connectors: Vec<String>,
}

#[derive(Clone, Debug)]
enum Op {
    Create {
        vals: [Pv; 3],
        acl: Option<AclSpec>,
    },
    Set {
        pick: usize,
        field: usize,
        v: Pv,
    },
    Delete {
        pick: usize,
    },
    Acl {
        pick: usize,
        acl: AclSpec,
    },
    /// Drop the index if declared, create it otherwise (DDL legs only).
    Index {
        build_now: bool,
    },
}

#[derive(Clone, Debug)]
struct QuerySpec {
    clauses: Vec<(usize, u8)>,
    skip: usize,
    limit: usize,
    with_options: bool,
}

fn word() -> impl Strategy<Value = &'static str> {
    let n = VOCAB.len() + EXTRA.len();
    // The smaller of two draws skews toward early words so document
    // frequencies differ.
    (0..n, 0..n).prop_map(|(a, b)| {
        let i = a.min(b);
        if i < VOCAB.len() {
            VOCAB[i]
        } else {
            EXTRA[i - VOCAB.len()]
        }
    })
}

fn text() -> impl Strategy<Value = String> {
    prop::collection::vec(word(), 0..14).prop_map(|w| w.join(" "))
}

fn pv() -> impl Strategy<Value = Pv> {
    prop_oneof![
        14 => text().prop_map(Pv::Str),
        2 => Just(Pv::Absent),
        1 => (-5i64..5).prop_map(Pv::Int),
    ]
}

fn pick_some(pool: &'static [&'static str], max: usize) -> impl Strategy<Value = Vec<String>> {
    prop::collection::vec(0..pool.len(), 0..=max).prop_map(move |ix| {
        let mut out: Vec<String> = ix.into_iter().map(|i| pool[i].to_string()).collect();
        out.sort();
        out.dedup();
        out
    })
}

fn acl_spec() -> impl Strategy<Value = AclSpec> {
    (
        pick_some(&PRINCIPALS, 3),
        pick_some(&PRINCIPALS[..2], 1),
        pick_some(&CONNECTORS, 2),
    )
        .prop_map(|(allow, deny, connectors)| AclSpec {
            allow,
            deny,
            connectors,
        })
}

fn op() -> impl Strategy<Value = Op> {
    prop_oneof![
        8 => ([pv(), pv(), pv()], prop::option::weighted(0.7, acl_spec()))
            .prop_map(|(vals, acl)| Op::Create { vals, acl }),
        5 => (any::<usize>(), 0..3usize, pv())
            .prop_map(|(pick, field, v)| Op::Set { pick, field, v }),
        2 => any::<usize>().prop_map(|pick| Op::Delete { pick }),
        2 => (any::<usize>(), acl_spec()).prop_map(|(pick, acl)| Op::Acl { pick, acl }),
        1 => any::<bool>().prop_map(|build_now| Op::Index { build_now }),
    ]
}

fn ops() -> impl Strategy<Value = Vec<Op>> {
    prop::collection::vec(op(), 1..110)
}

fn query() -> impl Strategy<Value = QuerySpec> {
    (
        prop::collection::vec(
            (
                0..VOCAB.len() + QUERY_EXTRA + ABSENT.len(),
                prop_oneof![6 => Just(0u8), 2 => Just(1u8), 2 => Just(2u8)],
            ),
            1..=4,
        ),
        0..=5usize,
        1..=10usize,
        any::<bool>(),
    )
        .prop_map(|(clauses, skip, limit, with_options)| QuerySpec {
            clauses,
            skip,
            limit,
            with_options,
        })
}

fn queries() -> impl Strategy<Value = Vec<QuerySpec>> {
    prop::collection::vec(query(), 3)
}

fn analyzer() -> impl Strategy<Value = Analyzer> {
    prop_oneof![
        Just(Analyzer::StandardFolding),
        Just(Analyzer::StandardNoStopWords)
    ]
}

fn query_word(i: usize) -> &'static str {
    let all = VOCAB.len() + QUERY_EXTRA;
    if i < VOCAB.len() {
        VOCAB[i]
    } else if i < all {
        EXTRA[i - VOCAB.len()]
    } else {
        ABSENT[i - all]
    }
}

/// Query text: occurrence 0 = term, 1 = `+term`, 2 = `-term`. A query needs a
/// positive term, so a query without one gets its first clause demoted to a
/// plain term.
fn normalize(spec: &QuerySpec) -> Vec<(usize, u8)> {
    let mut clauses = spec.clauses.clone();
    if clauses.iter().all(|c| c.1 == 2) {
        clauses[0].1 = 0;
    }
    clauses
}

fn query_text(clauses: &[(usize, u8)]) -> String {
    clauses
        .iter()
        .map(|&(w, occur)| {
            let prefix = ["", "+", "-"][occur as usize];
            format!("{prefix}{}", query_word(w))
        })
        .collect::<Vec<_>>()
        .join(" ")
}

/// Readers: unrestricted, see-nothing, partial, delegated (connectors, open
/// connectors, entry-strict) and document grants.
fn readers() -> Vec<Option<ReadVisibility>> {
    let principals = |p: &[&str]| p.iter().map(|s| s.to_string()).collect::<Vec<_>>();
    vec![
        None,
        Some(ReadVisibility {
            deny_all: true,
            ..Default::default()
        }),
        Some(ReadVisibility {
            allow_all: true,
            ..Default::default()
        }),
        Some(ReadVisibility {
            principals: principals(&["p1"]),
            ..Default::default()
        }),
        Some(ReadVisibility::default()),
        Some(ReadVisibility {
            principals: principals(&["p2", "p3"]),
            allowed_connectors: Some(principals(&["c1", "c2"])),
            open_connectors: principals(&["c1"]),
            entry_strict: true,
            ..Default::default()
        }),
        Some(ReadVisibility {
            principals: principals(&["p1", "p2"]),
            allowed_connectors: Some(principals(&["c1"])),
            ..Default::default()
        }),
        Some(ReadVisibility {
            principals: principals(&["p1"]),
            knowledge_grants: Some(principals(&[D1])),
            ..Default::default()
        }),
    ]
}

// ------------------------------------------------------------------ writing

/// Where statements go: straight to one store, or prepared on a leader and
/// applied to leader and follower as replicated batches.
enum Env<'a> {
    Direct(&'a Database),
    Replicated(&'a Database, &'a Database),
}

impl Env<'_> {
    fn run(&self, q: &str, params: &BTreeMap<String, Value>) {
        match self {
            Env::Direct(db) => {
                execute(db, q, params).unwrap_or_else(|e| panic!("{q}: {e}"));
            }
            Env::Replicated(leader, follower) => {
                let limits = ApplyLimits::default();
                let mut tx = QueryTransaction::begin(leader)
                    .unwrap()
                    .with_replicated_ids();
                tx.run(q, params).unwrap_or_else(|e| panic!("{q}: {e}"));
                if let Some(p) = tx.prepare_replication().unwrap() {
                    let batch = Batch::from_canonical_bytes(&p.batch, limits).unwrap();
                    apply(follower, &batch, limits).unwrap();
                    apply(leader, &batch, limits).unwrap();
                }
            }
        }
    }
}

fn value(v: &Pv) -> Option<Value> {
    match v {
        Pv::Str(s) => Some(Value::Str(s.clone())),
        Pv::Int(i) => Some(Value::Int(*i)),
        Pv::Absent => None,
    }
}

fn acl_params(eid: &str, acl: &AclSpec) -> BTreeMap<String, Value> {
    let list = |v: &[String]| Value::List(v.iter().cloned().map(Value::Str).collect());
    BTreeMap::from([(
        "a".into(),
        Value::Map(BTreeMap::from([
            ("label".into(), Value::Str("Ticket".into())),
            ("entityId".into(), Value::Str(eid.into())),
            ("allow".into(), list(&acl.allow)),
            ("deny".into(), list(&acl.deny)),
            ("connectorIds".into(), list(&acl.connectors)),
        ])),
    )])
}

const SET_ACL: &str = "CALL db.setNodeAcl($a) YIELD updated RETURN updated";
const DDL: &str = "CREATE FULLTEXT INDEX tk FOR (t:Ticket) ON EACH [t.title, t.body, t.tags]";

fn create_index(db: &Database, analyzer: Analyzer, build_now: bool) {
    let options = format!(
        " OPTIONS {{indexConfig: {{`fulltext.analyzer`: '{}'}}}}",
        analyzer.name()
    );
    execute(db, &format!("{DDL}{options}"), &BTreeMap::new()).unwrap();
    if build_now {
        db.build_pending_indexes().unwrap();
    }
}

/// Plays a write sequence. `ddl` is the database that owns the index DDL ops
/// (`None` ignores them).
fn play(env: &Env, ddl: Option<(&Database, Analyzer)>, ops: &[Op]) {
    let mut live: Vec<String> = Vec::new();
    let mut next = 0u32;
    let mut index_declared = false;
    for op in ops {
        match op {
            Op::Create { vals, acl } => {
                let eid = format!("e{next}");
                next += 1;
                let mut params = BTreeMap::from([("e".into(), Value::Str(eid.clone()))]);
                let mut props = vec!["entity_id: $e".to_string()];
                for (i, v) in vals.iter().enumerate() {
                    if let Some(v) = value(v) {
                        params.insert(format!("p{i}"), v);
                        props.push(format!("{}: $p{i}", FIELDS[i]));
                    }
                }
                env.run(
                    &format!("CREATE (:Ticket {{{}}})", props.join(", ")),
                    &params,
                );
                if let Some(acl) = acl {
                    env.run(SET_ACL, &acl_params(&eid, acl));
                }
                live.push(eid);
            }
            Op::Set { pick, field, v } if !live.is_empty() => {
                let eid = live[pick % live.len()].clone();
                let f = FIELDS[*field];
                let mut params = BTreeMap::from([("e".into(), Value::Str(eid))]);
                match value(v) {
                    Some(v) => {
                        params.insert("v".into(), v);
                        env.run(
                            &format!("MATCH (t:Ticket {{entity_id: $e}}) SET t.{f} = $v"),
                            &params,
                        );
                    }
                    None => env.run(
                        &format!("MATCH (t:Ticket {{entity_id: $e}}) REMOVE t.{f}"),
                        &params,
                    ),
                }
            }
            Op::Delete { pick } if !live.is_empty() => {
                let eid = live.remove(pick % live.len());
                env.run(
                    "MATCH (t:Ticket {entity_id: $e}) DETACH DELETE t",
                    &BTreeMap::from([("e".into(), Value::Str(eid))]),
                );
            }
            Op::Acl { pick, acl } if !live.is_empty() => {
                let eid = live[pick % live.len()].clone();
                env.run(SET_ACL, &acl_params(&eid, acl));
            }
            Op::Index { build_now } => {
                if let Some((db, analyzer)) = ddl {
                    if index_declared {
                        execute(db, "DROP INDEX tk", &BTreeMap::new()).unwrap();
                        db.build_pending_indexes().unwrap();
                    } else {
                        create_index(db, analyzer, *build_now);
                    }
                    index_declared = !index_declared;
                }
            }
            _ => {}
        }
    }
    if let Some((db, analyzer)) = ddl {
        if !index_declared {
            create_index(db, analyzer, true);
        }
        db.build_pending_indexes().unwrap();
    }
}

// ------------------------------------------------------------------- oracle

struct Doc {
    id: u64,
    acl: Option<NodeAcl>,
    /// Kept tokens per indexed field, in field order.
    toks: [Vec<String>; 3],
}

fn read_docs(db: &Database, analyzer: Analyzer) -> Vec<Doc> {
    let out = execute(
        db,
        "MATCH (t:Ticket) RETURN id(t), t.entity_id, t.title, t.body, t.tags",
        &BTreeMap::new(),
    )
    .unwrap();
    let mut eids = Vec::new();
    let mut docs = Vec::new();
    for row in out.rows {
        let Out::Value(Value::Int(id)) = &row[0] else {
            panic!("id")
        };
        let Out::Value(Value::Str(eid)) = &row[1] else {
            panic!("entity id")
        };
        let field = |i: usize| match &row[2 + i] {
            Out::Value(Value::Str(s)) => tokens(analyzer, s).collect::<Vec<_>>(),
            _ => Vec::new(), // only strings are indexed
        };
        eids.push(Value::Map(BTreeMap::from([
            ("label".into(), Value::Str("Ticket".into())),
            ("entityId".into(), Value::Str(eid.clone())),
        ])));
        docs.push((
            eid.clone(),
            Doc {
                id: *id as u64,
                acl: None,
                toks: [field(0), field(1), field(2)],
            },
        ));
    }
    let acls = execute(
        db,
        "CALL db.nodeAcls($refs) YIELD entityId, allow, deny, connectorIds, sourceTable, sources \
         RETURN entityId, allow, deny, connectorIds, sourceTable, sources",
        &BTreeMap::from([("refs".into(), Value::List(eids))]),
    )
    .unwrap();
    let strs = |o: &Out| match o {
        Out::Value(Value::List(v)) => v
            .iter()
            .map(|x| match x {
                Value::Str(s) => s.clone(),
                other => panic!("{other:?}"),
            })
            .collect::<Vec<_>>(),
        other => panic!("{other:?}"),
    };
    let mut by_eid: HashMap<String, NodeAcl> = HashMap::new();
    for row in acls.rows {
        let Out::Value(Value::Str(eid)) = &row[0] else {
            panic!("acl entity id")
        };
        by_eid.insert(
            eid.clone(),
            NodeAcl {
                allow: strs(&row[1]),
                deny: strs(&row[2]),
                connector_ids: strs(&row[3]),
                source_table: match &row[4] {
                    Out::Value(Value::Str(s)) => Some(s.clone()),
                    _ => None,
                },
                sources: strs(&row[5]),
            },
        );
    }
    docs.into_iter()
        .map(|(eid, mut d)| {
            d.acl = by_eid.remove(&eid);
            d
        })
        .collect()
}

/// Corpus statistics from scratch: documents with a kept token, and per field
/// the documents holding tokens and the token total.
fn corpus(docs: &[Doc]) -> (u64, [(u64, u64); 3]) {
    let mut n = 0;
    let mut f = [(0u64, 0u64); 3];
    for d in docs {
        if d.toks.iter().any(|t| !t.is_empty()) {
            n += 1;
        }
        for (i, t) in d.toks.iter().enumerate() {
            if !t.is_empty() {
                f[i].0 += 1;
                f[i].1 += t.len() as u64;
            }
        }
    }
    (n, f)
}

/// The full ranking (visible documents only) for `clauses`, best first; `None`
/// when no positive term survives (`+a -a`), which the engine refuses.
fn rank(
    docs: &[Doc],
    analyzer: Analyzer,
    clauses: &[(usize, u8)],
    policy: &Option<ReadVisibility>,
) -> Option<Vec<(u64, f64)>> {
    // term -> occurrence; a repeated term keeps the strongest (2 > 1 > 0).
    let mut query: BTreeMap<String, u8> = BTreeMap::new();
    for &(w, occur) in clauses {
        for t in tokens(analyzer, query_word(w)) {
            let e = query.entry(t).or_insert(occur);
            *e = (*e).max(occur);
        }
    }
    if query.values().all(|&o| o == 2) {
        return None;
    }
    // postings: term -> doc index -> tf per field
    let mut postings: HashMap<&str, HashMap<usize, [u32; 3]>> = HashMap::new();
    for (i, d) in docs.iter().enumerate() {
        for (f, toks) in d.toks.iter().enumerate() {
            for t in toks {
                postings.entry(t).or_default().entry(i).or_default()[f] += 1;
            }
        }
    }
    let (n, fs) = corpus(docs);
    let avgdl = |f: usize| {
        if fs[f].0 == 0 {
            1.0
        } else {
            fs[f].1 as f64 / fs[f].0 as f64
        }
    };
    let df = |t: &str| postings.get(t).map_or(0, |p| p.len());
    let mut scored = Vec::new();
    for (i, d) in docs.iter().enumerate() {
        let has = |t: &str| postings.get(t).is_some_and(|p| p.contains_key(&i));
        let must_ok = query.iter().all(|(t, &o)| o != 1 || has(t));
        let not_hit = query.iter().any(|(t, &o)| o == 2 && has(t));
        let positive = query.iter().any(|(t, &o)| o != 2 && has(t));
        if !must_ok || not_hit || !positive {
            continue;
        }
        let mut score = 0.0f64;
        for (t, &o) in &query {
            if o == 2 || !has(t) {
                continue;
            }
            let dfv = df(t);
            let big_n = n as f64;
            let idf = (1.0 + (big_n - dfv as f64 + 0.5) / (dfv as f64 + 0.5)).ln();
            let tf = postings[t.as_str()][&i];
            let mut sat = 0.0;
            for f in 0..3 {
                if tf[f] > 0 {
                    let len = d.toks[f].len() as f64;
                    let tf = f64::from(tf[f]);
                    sat += tf * (K1 + 1.0) / (tf + K1 * (1.0 - B + B * len / avgdl(f)));
                }
            }
            score += idf * sat;
        }
        let visible = policy
            .as_ref()
            .is_none_or(|p| p.is_visible(d.acl.as_ref(), false));
        if visible {
            scored.push((d.id, score));
        }
    }
    scored.sort_by(|a, b| b.1.total_cmp(&a.1).then(a.0.cmp(&b.0)));
    Some(scored)
}

fn near(a: f64, b: f64, eps: f64) -> bool {
    (a - b).abs() <= eps * a.abs().max(b.abs()).max(1e-300)
}

/// Scores agree within 1e-9 relative: the implementation and the oracle sum
/// the same terms in possibly different order, so they differ by a few ulps
/// (1e-16 relative), and 1e-9 is far above that and far below any real
/// scoring difference. Ids must match in order, except inside a run of oracle
/// scores that agree within 1e-12 (equal mathematically, unequal in the last
/// bits): the order there is a rounding accident, so any permutation is
/// accepted. Bit-equal oracle scores are exact ties and never excused: ids
/// must be ascending among them.
fn compare(what: &str, full: &[(u64, f64)], skip: usize, limit: usize, got: &[(u64, f64)]) {
    let want: Vec<(u64, f64)> = full.iter().skip(skip).take(limit).copied().collect();
    let fail = |why: &str| -> ! {
        panic!("{what}: {why}\n oracle (page) {want:?}\n got           {got:?}\n oracle (full) {full:?}")
    };
    if want.len() != got.len() {
        fail("page length differs");
    }
    // Position of every id in the full ranking, and its tie-run.
    let pos: HashMap<u64, usize> = full.iter().enumerate().map(|(i, e)| (e.0, i)).collect();
    for (i, (g, w)) in got.iter().zip(&want).enumerate() {
        if !near(g.1, w.1, 1e-9) {
            fail(&format!("score differs at {i}"));
        }
        if g.0 != w.0 {
            let Some(&p) = pos.get(&g.0) else {
                fail(&format!("id {} not in the oracle ranking", g.0))
            };
            if full[p].1 == w.1 || !near(full[p].1, w.1, 1e-12) || !near(g.1, full[p].1, 1e-9) {
                fail(&format!("id differs at {i}"));
            }
        }
    }
    for pair in got.windows(2) {
        if pair[0].1 == pair[1].1 && pair[0].0 > pair[1].0 {
            fail("bit-equal scores out of id order");
        }
        if pair[0].1 < pair[1].1 {
            fail("scores not descending");
        }
    }
}

fn index_of(db: &Database) -> FulltextIndex {
    let catalog = db.catalog().unwrap().unwrap();
    let ty = catalog.node_type("Ticket").unwrap();
    assert_eq!(ty.fulltext.len(), 1);
    assert_eq!(ty.fulltext[0].state, FulltextState::Ready);
    ty.fulltext[0].clone()
}

fn run_query(
    db: &Database,
    index: &str,
    spec: &QuerySpec,
    clauses: &[(usize, u8)],
    policy: &Option<ReadVisibility>,
) -> Result<Vec<(u64, f64)>, String> {
    let options = if spec.with_options {
        format!(", {{skip: {}, limit: {}}}", spec.skip, spec.limit)
    } else {
        String::new()
    };
    let q = format!(
        "CALL db.index.fulltext.queryNodes('{index}', $q{options}) YIELD node, score RETURN id(node), score"
    );
    let params = BTreeMap::from([("q".into(), Value::Str(query_text(clauses)))]);
    let out = match policy {
        None => execute(db, &q, &params).map_err(|e| e.to_string())?,
        Some(p) => {
            let mut tx = QueryTransaction::begin(db)
                .unwrap()
                .with_read_visibility(p.clone())
                .unwrap();
            let out = tx
                .run_with_access(
                    &q,
                    &params,
                    QueryAccess {
                        write: false,
                        instance_admin: false,
                    },
                )
                .map_err(|e| e.to_string())?;
            tx.commit().unwrap();
            out
        }
    };
    Ok(out
        .rows
        .into_iter()
        .map(|row| match &row[..] {
            [Out::Value(Value::Int(id)), Out::Value(Value::Float(s))] => (*id as u64, *s),
            other => panic!("row {other:?}"),
        })
        .collect())
}

/// Every check against one open store: audit, statistics equal `recount` and
/// the oracle's own counts, and every query under every reader.
fn check(what: &str, db: &Database, analyzer: Analyzer, qs: &[QuerySpec]) {
    audit(db).unwrap_or_else(|e| panic!("{what}: audit: {e}"));
    let index = index_of(db);
    let stats = db.fulltext_stats(index.id);
    assert_eq!(
        stats,
        recount(&db.begin(), &index).unwrap(),
        "{what}: stats vs recount"
    );
    let docs = read_docs(db, analyzer);
    let (n, fs) = corpus(&docs);
    assert_eq!(stats.documents, n, "{what}: documents");
    assert_eq!(stats.truncated, 0, "{what}: truncated");
    for (f, field) in stats.fields.iter().enumerate() {
        assert_eq!((field.documents, field.length), fs[f], "{what}: field {f}");
    }
    for (ri, policy) in readers().iter().enumerate() {
        for spec in qs {
            let clauses = normalize(spec);
            let what = format!("{what} reader {ri} query {:?}", query_text(&clauses));
            let got = run_query(db, &index.name, spec, &clauses, policy);
            let Some(full) = rank(&docs, analyzer, &clauses, policy) else {
                let e = got.expect_err(&format!("{what}: expected a refusal"));
                assert!(e.contains("no positive term"), "{what}: {e}");
                continue;
            };
            let got = got.unwrap_or_else(|e| panic!("{what}: {e}"));
            let (skip, limit) = if spec.with_options {
                (spec.skip, spec.limit)
            } else {
                (0, 1000)
            };
            compare(&what, &full, skip, limit, &got);
        }
    }
}

fn open_at(path: &Path, res: &Resources) -> Database {
    Database::open(path, res).unwrap()
}

fn fresh(ontology: Option<&str>) -> (tempfile::TempDir, Resources, Database) {
    let dir = tempfile::tempdir().unwrap();
    let res = Resources::new(StoreConfig::for_tests());
    let db = open_at(dir.path(), &res);
    let mapping: GraphMapping = serde_json::from_str(ontology.unwrap_or(MAPPING)).unwrap();
    db.apply_ontology(&mapping).unwrap();
    if ontology.is_some() {
        db.build_pending_indexes().unwrap();
    }
    (dir, res, db)
}

// -------------------------------------------------------------------- tests

proptest! {
    #![proptest_config(config())]

    #[test]
    fn queries_match_the_brute_force_oracle(
        ops in ops(), qs in queries(), analyzer in analyzer(),
    ) {
        let (dir, res, db) = fresh(None);
        play(&Env::Direct(&db), Some((&db, analyzer)), &ops);
        check("after writes", &db, analyzer, &qs);
        drop(db);
        let db = open_at(dir.path(), &res);
        check("after reopen", &db, analyzer, &qs);
    }

    #[test]
    fn the_oracle_holds_after_reopen_checkpoint_and_replicated_apply(
        ops in ops(), qs in queries(), analyzer in analyzer(),
    ) {
        // Folding goes through the ontology declaration, no-stop-words
        // through DDL applied to both stores before the replicated writes.
        let (ldir, lres, leader) = fresh((analyzer == Analyzer::StandardFolding).then_some(ONTOLOGY));
        let (fdir, fres, follower) = fresh((analyzer == Analyzer::StandardFolding).then_some(ONTOLOGY));
        if analyzer != Analyzer::StandardFolding {
            create_index(&leader, analyzer, true);
            create_index(&follower, analyzer, true);
        }
        play(&Env::Replicated(&leader, &follower), None, &ops);
        check("leader", &leader, analyzer, &qs);
        check("replicated follower", &follower, analyzer, &qs);
        // A checkpoint of the leader, opened as its own store.
        let cp = ldir.path().with_extension("checkpoint");
        leader.checkpoint_with_sequence(&cp).unwrap();
        let copy = open_at(&cp, &lres);
        check("checkpoint", &copy, analyzer, &qs);
        drop(copy);
        std::fs::remove_dir_all(&cp).unwrap();
        // Both reopened.
        drop(leader);
        drop(follower);
        check("leader reopened", &open_at(ldir.path(), &lres), analyzer, &qs);
        check("follower reopened", &open_at(fdir.path(), &fres), analyzer, &qs);
    }

    #[test]
    fn build_equals_incremental(ops in ops(), qs in queries(), analyzer in analyzer()) {
        // `a` declares the index first and keeps it current by writes; `b`
        // runs the same writes with no index (same node ids), then declares
        // it over the final data and builds online.
        let (_da, _ra, a) = fresh(None);
        let (_db, _rb, b) = fresh(None);
        create_index(&a, analyzer, true);
        play(&Env::Direct(&a), None, &ops);
        play(&Env::Direct(&b), None, &ops);
        create_index(&b, analyzer, true);
        let keys = |db: &Database| db.begin().scan_prefix(Cf::Idx, &[0xFF, b'f']).unwrap();
        prop_assert_eq!(keys(&a), keys(&b));
        check("incremental", &a, analyzer, &qs);
        check("built", &b, analyzer, &qs);
    }
}
