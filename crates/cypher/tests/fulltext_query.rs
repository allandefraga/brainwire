use std::collections::BTreeMap;
use std::time::Duration;

use brainwire_core::acl::ReadVisibility;
use brainwire_core::schema::GraphMapping;
use brainwire_core::value::Value;
use brainwire_cypher::{
    execute, execute_with_limits, ExecError, ExecutionLimits, Out, QueryAccess, QueryOutput,
    QueryTransaction,
};
use brainwire_store::db::{Database, Resources, StoreConfig};

const MAPPING: &str = r#"{"version":"1",
 "nodes":[{"label":"Ticket","properties":["title","body"]},{"label":"Agent","properties":["name"]}],
 "edges":[{"type":"ASSIGNED","from":{"label":"Ticket"},"to":{"label":"Agent"}}]}"#;

fn open() -> (tempfile::TempDir, Database) {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path(), &Resources::new(StoreConfig::for_tests())).unwrap();
    let mapping: GraphMapping = serde_json::from_str(MAPPING).unwrap();
    db.apply_ontology(&mapping).unwrap();
    (dir, db)
}

fn run(db: &Database, query: &str) -> QueryOutput {
    execute(db, query, &BTreeMap::new()).unwrap_or_else(|e| panic!("{query}: {e}"))
}

/// `tickets` on title and body, built over whatever exists.
fn index(db: &Database) {
    run(
        db,
        "CREATE FULLTEXT INDEX tickets FOR (t:Ticket) ON EACH [t.title, t.body]",
    );
    db.build_pending_indexes().unwrap();
}

/// Creates tickets in the given order (so node ids follow it).
fn tickets(db: &Database, docs: &[(&str, &str, &str)]) {
    let rows = docs
        .iter()
        .map(|(id, title, body)| {
            Value::Map(BTreeMap::from([
                ("id".into(), Value::Str((*id).into())),
                ("title".into(), Value::Str((*title).into())),
                ("body".into(), Value::Str((*body).into())),
            ]))
        })
        .collect();
    let params = BTreeMap::from([("rows".into(), Value::List(rows))]);
    execute(
        db,
        "UNWIND $rows AS r CREATE (:Ticket {entity_id: r.id, title: r.title, body: r.body})",
        &params,
    )
    .unwrap();
}

fn call(index: &str, options: &str) -> String {
    let options = if options.is_empty() {
        String::new()
    } else {
        format!(", {options}")
    };
    format!("CALL db.index.fulltext.queryNodes('{index}', $q{options}) YIELD node, score RETURN node.entity_id, score")
}

fn params(q: &str) -> BTreeMap<String, Value> {
    BTreeMap::from([("q".into(), Value::Str(q.into()))])
}

fn hits_of(output: QueryOutput) -> Vec<(String, f64)> {
    output
        .rows
        .into_iter()
        .map(|row| match &row[..] {
            [Out::Value(Value::Str(id)), Out::Value(Value::Float(score))] => (id.clone(), *score),
            other => panic!("unexpected row {other:?}"),
        })
        .collect()
}

fn hits(db: &Database, q: &str, options: &str) -> Vec<(String, f64)> {
    hits_of(
        execute(db, &call("tickets", options), &params(q)).unwrap_or_else(|e| panic!("{q}: {e}")),
    )
}

fn ids(hits: &[(String, f64)]) -> Vec<&str> {
    hits.iter().map(|(id, _)| id.as_str()).collect()
}

fn idf(n: f64, df: f64) -> f64 {
    (1.0 + (n - df + 0.5) / (df + 0.5)).ln()
}

fn sat(tf: f64, len: f64, avgdl: f64) -> f64 {
    tf * 2.2 / (tf + 1.2 * (1.0 - 0.75 + 0.75 * len / avgdl))
}

fn close(actual: f64, expected: f64) {
    assert!(
        ((actual - expected) / expected).abs() <= 1e-12,
        "{actual} != {expected}"
    );
}

fn restricted(
    db: &Database,
    policy: ReadVisibility,
    query: &str,
) -> Result<QueryOutput, ExecError> {
    let mut txn = QueryTransaction::begin(db)?.with_read_visibility(policy)?;
    let out = txn.run_with_access(
        query,
        &BTreeMap::new(),
        QueryAccess {
            write: false,
            instance_admin: false,
        },
    )?;
    txn.commit()?;
    Ok(out)
}

fn alice() -> ReadVisibility {
    ReadVisibility {
        principals: vec!["alice".into()],
        ..Default::default()
    }
}

fn allow_alice(db: &Database, ids: &[String]) {
    let entries = ids
        .iter()
        .map(|id| format!("{{label:'Ticket', entityId:'{id}', allow:['alice']}}"))
        .collect::<Vec<_>>()
        .join(",");
    run(
        db,
        &format!("CALL db.setNodeAcls([{entries}]) YIELD updated RETURN updated"),
    );
}

#[test]
fn scores_equal_the_bm25f_formula() {
    let (_dir, db) = open();
    tickets(
        &db,
        &[
            ("d1", "falha no deploy", "o deploy falhou com falha grave"),
            ("d2", "rollback do deploy", "rollback concluido"),
            ("d3", "falha de rede", "sem relacao"),
        ],
    );
    index(&db);
    // N = 3; title: 3 documents, 9 tokens; body: 3 documents, 10 tokens.
    let (n, title_avg, body_avg) = (3.0, 9.0 / 3.0, 10.0 / 3.0);
    // falha: d1 (title tf 1 len 3, body tf 1 len 6), d3 (title tf 1 len 3); deploy: d1 alike, d2 title.
    let (idf_falha, idf_deploy) = (idf(n, 2.0), idf(n, 2.0));
    let d1 = (idf_falha + idf_deploy) * (sat(1.0, 3.0, title_avg) + sat(1.0, 6.0, body_avg));
    let d2 = idf_deploy * sat(1.0, 3.0, title_avg);
    let d3 = idf_falha * sat(1.0, 3.0, title_avg);
    let got = hits(&db, "falha deploy", "");
    // d2 and d3 tie exactly: lower node id (d2) first.
    assert_eq!(ids(&got), ["d1", "d2", "d3"]);
    assert_eq!(got[1].1, got[2].1);
    for ((_, score), expected) in got.iter().zip([d1, d2, d3]) {
        close(*score, expected);
    }
    assert_eq!(ids(&hits(&db, "falha +deploy", "")), ["d1", "d2"]);
    assert_eq!(ids(&hits(&db, "falha deploy -rollback", "")), ["d1", "d3"]);
    assert_eq!(ids(&hits(&db, "+rede +deploy", "")), Vec::<&str>::new());
    assert_eq!(ids(&hits(&db, "+rede -rollback", "")), ["d3"]);
    // An absent term: required empties the result, optional matches nothing.
    assert!(hits(&db, "+nosuch falha", "").is_empty());
    assert!(hits(&db, "nosuch", "").is_empty());
    // `grave` is only in d1's body, `rede` only in d3's title.
    assert_eq!(ids(&hits(&db, "deploy -grave", "")), ["d2"]);
    assert_eq!(ids(&hits(&db, "falha -rede", "")), ["d1"]);
}

#[test]
fn a_wide_index_with_many_terms_runs_within_its_charge() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path(), &Resources::new(StoreConfig::for_tests())).unwrap();
    let fields: Vec<String> = (0..16).map(|f| format!("f{f}")).collect();
    let mapping: GraphMapping = serde_json::from_value(serde_json::json!({
        "version": "1", "nodes": [{"label": "Wide", "properties": fields}]
    }))
    .unwrap();
    db.apply_ontology(&mapping).unwrap();
    // 300 documents (more than one cursor refill), each with all 32 terms in all 16 fields.
    let text: String = (0..32).map(|t| format!("w{t} ")).collect();
    let row = Value::Map(
        fields
            .iter()
            .map(|f| (f.clone(), Value::Str(text.clone())))
            .collect(),
    );
    let rows = BTreeMap::from([("rows".into(), Value::List(vec![row; 300]))]);
    let sets: Vec<String> = fields.iter().map(|f| format!("{f}: r.{f}")).collect();
    execute(
        &db,
        &format!(
            "UNWIND range(0, 299) AS i WITH i, $rows[i] AS r CREATE (:Wide {{entity_id: toString(i), {}}})",
            sets.join(", ")
        ),
        &rows,
    )
    .unwrap();
    let on: Vec<String> = fields.iter().map(|f| format!("n.{f}")).collect();
    run(
        &db,
        &format!(
            "CREATE FULLTEXT INDEX wide FOR (n:Wide) ON EACH [{}]",
            on.join(", ")
        ),
    );
    db.build_pending_indexes().unwrap();
    let out = execute_with_limits(
        &db,
        &call("wide", ""),
        &params(text.trim()),
        ExecutionLimits {
            memory_bytes: 4 << 20,
            ..Default::default()
        },
    )
    .unwrap();
    assert_eq!(out.rows.len(), 300);
}

#[test]
fn an_unaccented_query_finds_accented_text() {
    let (_dir, db) = open();
    let nfd = "a\u{0063}\u{0327}a\u{0303}o";
    tickets(&db, &[("t", nfd, "")]);
    index(&db);
    for q in ["acao", "AÇÃO", "ação"] {
        assert_eq!(ids(&hits(&db, q, "")), ["t"], "{q}");
    }
    run(&db, "CREATE FULLTEXT INDEX plain FOR (t:Ticket) ON EACH [t.title] OPTIONS {indexConfig: {`fulltext.analyzer`: 'standard-no-stop-words'}}");
    db.build_pending_indexes().unwrap();
    assert!(execute(&db, &call("plain", ""), &params("acao"))
        .unwrap()
        .rows
        .is_empty());
}

#[test]
fn skip_and_limit_page_one_ranking() {
    let (_dir, db) = open();
    // tf of `alpha` is 1..=5 and the title length 1..=11, so scores vary.
    let docs: Vec<(String, String, usize, usize)> = (0..1001)
        .map(|i| {
            let tf = i % 5 + 1;
            let filler = i % 7;
            let title = [vec!["alpha"; tf], vec!["x"; filler]].concat().join(" ");
            (format!("d{i}"), title, tf, tf + filler)
        })
        .collect();
    let refs: Vec<(&str, &str, &str)> = docs
        .iter()
        .map(|(id, title, _, _)| (id.as_str(), title.as_str(), ""))
        .collect();
    tickets(&db, &refs);
    index(&db);
    let all = hits(&db, "alpha", "");
    assert_eq!(all.len(), 1000);
    let fifteen = hits(&db, "alpha", "{limit: 15}");
    assert_eq!(fifteen[..], all[..15]);
    assert_eq!(
        hits(&db, "alpha", "{skip: 10, limit: 5}")[..],
        fifteen[10..15]
    );
    assert_eq!(hits(&db, "alpha", "{skip: 995, limit: 10}")[..], {
        let mut tail = all[995..].to_vec();
        tail.push(hits(&db, "alpha", "{skip: 1000, limit: 1}")[0].clone());
        tail
    });
    // Single positive term: df counted while merging; scores still match the formula.
    let n = 1001.0;
    let avgdl = docs.iter().map(|d| d.3 as f64).sum::<f64>() / n;
    let by_id: BTreeMap<&str, (usize, usize)> = docs
        .iter()
        .map(|(id, _, tf, len)| (id.as_str(), (*tf, *len)))
        .collect();
    for (id, score) in &all {
        let (tf, len) = by_id[id.as_str()];
        close(*score, idf(n, n) * sat(tf as f64, len as f64, avgdl));
    }
    for pair in all.windows(2) {
        assert!(pair[0].1 >= pair[1].1);
    }
}

#[test]
fn refusals_are_stable_and_read_nothing() {
    let (_dir, db) = open();
    tickets(&db, &[("t", "alpha", "beta")]);
    index(&db);
    run(
        &db,
        "CREATE FULLTEXT INDEX pending FOR (t:Ticket) ON EACH [t.body]",
    );
    let refuse = |index: &str, q: &str, options: &str| {
        execute(&db, &call(index, options), &params(q)).unwrap_err()
    };
    let syntax = |q: &str, message: &str| match refuse("tickets", q, "") {
        ExecError::Unsupported(m) => assert_eq!(m, message),
        other => panic!("{q}: {other:?}"),
    };
    syntax(
        "alpha \"beta",
        "fulltext query syntax not supported: phrase without its closing quote at offset 6; supported: words, \"a phrase\", prefix*, fuzzy~, +required, -excluded",
    );
    syntax(
        "al*a",
        "fulltext query syntax not supported: wildcard at offset 2; supported: words, \"a phrase\", prefix*, fuzzy~, +required, -excluded",
    );
    let semantic =
        |index: &str, q: &str, options: &str, message: &str| match refuse(index, q, options) {
            ExecError::Statement {
                code: "Neo.ClientError.Statement.SemanticError",
                message: m,
            } => assert_eq!(m, message, "{q} {options}"),
            other => panic!("{q} {options}: {other:?}"),
        };
    let many: Vec<String> = (0..33).map(|i| format!("t{i}")).collect();
    semantic(
        "tickets",
        "-alpha",
        "",
        "fulltext query has no positive term",
    );
    semantic(
        "tickets",
        &"a".repeat(4097),
        "",
        "fulltext query exceeds 4096 bytes",
    );
    semantic(
        "tickets",
        &many.join(" "),
        "",
        "fulltext query has more than 32 distinct terms",
    );
    semantic(
        "tickets",
        "alpha",
        "{analyzer: 'x'}",
        "unknown option analyzer for db.index.fulltext.queryNodes; supported: skip, limit",
    );
    for limit in ["{limit: 0}", "{limit: 10001}", "{limit: 'ten'}"] {
        semantic(
            "tickets",
            "alpha",
            limit,
            "limit must be between 1 and 10000; page with skip and limit",
        );
    }
    semantic(
        "tickets",
        "alpha",
        "{skip: 9000, limit: 1001}",
        "skip + limit must not exceed 10000; page with skip and limit",
    );
    semantic(
        "tickets",
        "alpha",
        "{skip: 9500}",
        "skip + limit must not exceed 10000; page with skip and limit",
    );
    semantic(
        "tickets",
        "alpha",
        "{skip: -1}",
        "skip must be a non-negative integer",
    );
    semantic("missing", "alpha", "", "no full-text index named missing");
    semantic("pending", "alpha", "", "index pending is populating (0%)");
    // The edges of the window are accepted.
    assert_eq!(hits(&db, "alpha", "{skip: 9999, limit: 1}").len(), 0);
    assert_eq!(hits(&db, "alpha", "{skip: 0, limit: 10000}").len(), 1);
}

#[test]
fn hidden_documents_never_take_a_result_slot() {
    let (_dir, db) = open();
    // 50 hidden documents (tf 3) outrank 20 visible ones (tf 1, growing length).
    let mut docs: Vec<(String, String)> = (0..50)
        .map(|i| (format!("h{i}"), "zeta zeta zeta".to_string()))
        .collect();
    docs.extend((0..20).map(|i| {
        (
            format!("v{i:02}"),
            [vec!["zeta"], vec!["x"; i]].concat().join(" "),
        )
    }));
    let refs: Vec<(&str, &str, &str)> = docs
        .iter()
        .map(|(id, title)| (id.as_str(), title.as_str(), ""))
        .collect();
    tickets(&db, &refs);
    index(&db);
    let visible: Vec<String> = (0..20).map(|i| format!("v{i:02}")).collect();
    allow_alice(&db, &visible);
    let query = "CALL db.index.fulltext.queryNodes('tickets', 'zeta', {limit: 10}) YIELD node, score RETURN node.entity_id, score";
    let open_top = hits_of(run(&db, query));
    assert!(open_top.iter().all(|(id, _)| id.starts_with('h')));
    let got = hits_of(restricted(&db, alice(), query).unwrap());
    assert_eq!(
        ids(&got),
        visible[..10].iter().map(String::as_str).collect::<Vec<_>>()
    );
    let none = ReadVisibility {
        allow_all: true,
        deny_all: true,
        ..Default::default()
    };
    assert!(restricted(&db, none, query).unwrap().rows.is_empty());

    // A reader who sees 1% of 1,000 matching documents gets all 10 of them.
    let (_dir, db) = open();
    let docs: Vec<(String, String)> = (0..1000)
        .map(|i| (format!("d{i:04}"), format!("omega {}", "x ".repeat(i % 9))))
        .collect();
    let refs: Vec<(&str, &str, &str)> = docs
        .iter()
        .map(|(id, title)| (id.as_str(), title.as_str(), ""))
        .collect();
    tickets(&db, &refs);
    index(&db);
    let mine: Vec<String> = (0..10).map(|i| format!("d{:04}", i * 100 + 37)).collect();
    allow_alice(&db, &mine);
    let query = "CALL db.index.fulltext.queryNodes('tickets', 'omega') YIELD node, score RETURN node.entity_id, score";
    let got = hits_of(restricted(&db, alice(), query).unwrap());
    let mut got_ids: Vec<&str> = ids(&got);
    got_ids.sort();
    assert_eq!(got_ids, mine.iter().map(String::as_str).collect::<Vec<_>>());
    // A restricted reader's IDF counts only the documents it sees (M3): rarer, so higher.
    let all: BTreeMap<String, f64> = hits_of(run(&db, query)).into_iter().collect();
    for (id, score) in &got {
        assert!(*score > all[id], "{id}");
    }
}

/// M3: a restricted reader's scores do not tell whether hidden documents hold a term.
#[test]
fn hidden_documents_with_a_term_do_not_move_a_restricted_score() {
    let score = |hidden_word: &str, count: usize| {
        let (_dir, db) = open();
        let mut docs = vec![("v".to_string(), "acme merger".to_string())];
        docs.extend((0..count).map(|i| (format!("h{i}"), format!("{hidden_word} memo"))));
        let refs: Vec<(&str, &str, &str)> = docs
            .iter()
            .map(|(id, title)| (id.as_str(), title.as_str(), ""))
            .collect();
        tickets(&db, &refs);
        index(&db);
        allow_alice(&db, &["v".to_string()]);
        let query = "CALL db.index.fulltext.queryNodes('tickets', 'acme merger') YIELD node, score RETURN node.entity_id, score";
        hits_of(restricted(&db, alice(), query).unwrap())
    };
    let (with, without) = (score("merger", 5), score("plain", 5));
    assert_eq!(with.len(), 1);
    assert_eq!(with, without);
    assert_eq!(with, score("a much longer hidden text", 12));
    assert_eq!(with, score("", 0));
}

#[test]
fn budget_refusals_return_no_rows() {
    let (_dir, db) = open();
    tickets(&db, &[("t", "alpha", "")]);
    index(&db);
    let query = call("tickets", "");
    let memory = execute_with_limits(
        &db,
        &query,
        &params("alpha"),
        ExecutionLimits {
            memory_bytes: 1_024,
            ..Default::default()
        },
    );
    assert!(
        matches!(memory, Err(ExecError::MemoryLimit { .. })),
        "{memory:?}"
    );
    let timeout = execute_with_limits(
        &db,
        &query,
        &params("alpha"),
        ExecutionLimits {
            timeout: Some(Duration::ZERO),
            ..Default::default()
        },
    );
    assert!(matches!(timeout, Err(ExecError::TimedOut)), "{timeout:?}");
}

#[test]
fn a_write_transaction_sees_its_own_documents() {
    let (_dir, db) = open();
    tickets(&db, &[("old", "alpha beta", "")]);
    index(&db);
    let mut txn = QueryTransaction::begin(&db).unwrap();
    txn.run(
        "CREATE (:Ticket {entity_id: 'new', title: 'alpha'})",
        &BTreeMap::new(),
    )
    .unwrap();
    let got = hits_of(txn.run(&call("tickets", ""), &params("alpha")).unwrap());
    // N = 2, df = 2, title avgdl = 3 / 2.
    assert_eq!(ids(&got), ["new", "old"]);
    close(got[0].1, idf(2.0, 2.0) * sat(1.0, 1.0, 1.5));
    close(got[1].1, idf(2.0, 2.0) * sat(1.0, 2.0, 1.5));
    txn.rollback();
    assert_eq!(ids(&hits(&db, "alpha", "")), ["old"]);
}

#[test]
fn yielded_nodes_flow_into_the_rest_of_the_query() {
    let (_dir, db) = open();
    run(&db, "CREATE (:Ticket {entity_id: 't1', title: 'disk full'})-[:ASSIGNED]->(:Agent {entity_id: 'a1', name: 'Ana'}), (:Ticket {entity_id: 't2', title: 'disk slow'})");
    index(&db);
    let out = run(&db, "CALL db.index.fulltext.queryNodes('tickets', 'disk') YIELD node, score MATCH (node)-[:ASSIGNED]->(a:Agent) RETURN node.entity_id, a.name");
    assert_eq!(
        out.rows,
        vec![vec![
            Out::Value(Value::Str("t1".into())),
            Out::Value(Value::Str("Ana".into()))
        ]]
    );
}
