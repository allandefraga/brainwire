//! Differential proof of the visible-subgraph property, over every axis of `ReadVisibility`: a
//! restricted reader is answered as if what the policy hides had never been there.
//!
//! Each case builds one random graph three times. The first keeps everything and is read under a
//! random policy. The other two are the oracle: this file decides, with its own few lines of
//! rules, what the policy hides. In the second it is deleted, so every id must agree too; the
//! third never held it, so the ids agree by what they name. Both are read by a reader who may
//! see all that is left. Every query must give the same answer, or the same error, on the three.
//!
//! `PROPERTY_ACL_CASES=n` and `PROPERTY_ACL_SEED=n` explore further.
use std::collections::BTreeMap;
use std::sync::Arc;

use brainwire_core::acl::{PropertyRule, ReadVisibility, TableScope};
use brainwire_core::{ids::IdKey, schema::GraphMapping, temporal::Temporal, value::Value};
use brainwire_cypher::{
    execute, ExecutionLimits, LazyRun, Out, QueryAccess, QueryMemoryPool, QueryTransaction,
    RunOutput,
};
use brainwire_store::db::{Database, Resources, StoreConfig};

const TABLES: [&str; 4] = ["crm.clients", "erp.orders", "hr.people", "lake.events"];
const NODE_PROPS: [&str; 10] = [
    "d",
    "document_id",
    "l",
    "x",
    "s",
    "t",
    "term",
    "title",
    "v",
    "z",
];
const EDGE_PROPS: [&str; 4] = ["w", "s", "title", "z"];
/// Readers of one graph. Each has its own grants and refusals on every node.
const USERS: [&str; 4] = ["u", "ana", "group:sales", "user:7"];
const CONNECTORS: [&str; 3] = ["crm:1", "erp:1", "drive:1"];
/// Document grants, each named by a digit that fills its token.
const GRANTS: [&str; 2] = ["a", "b"];
const WORDS: [&str; 6] = ["alpha", "beta", "gamma", "delta", "alps", "beta max"];

/// Paths of any length of which only the ends are told, or only that there is one. Two nodes a
/// reader sees, joined only through one they do not see, are not joined for them.
const PATH_ENDS: [&str; 6] = [
    "MATCH (a)-[*1..3]->(b) RETURN DISTINCT b",
    "MATCH (a:A)-[*1..3]-(b) RETURN a.entity_id, count(DISTINCT b)",
    "MATCH p = (a)-[*1..3]->(b) RETURN a.entity_id, b.entity_id, min(length(p))",
    "MATCH (a), (b:B) WHERE (a)-[*1..3]->(b) RETURN a.entity_id, b.entity_id",
    "MATCH (a) WHERE EXISTS { (a)-[*2..3]-(:B) } RETURN a.entity_id",
    "MATCH (a) WHERE (a)-[*2..2]->(:A) RETURN a.entity_id",
];

struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }
    fn below(&mut self, n: usize) -> usize {
        (self.next() % n as u64) as usize
    }
    fn one_in(&mut self, n: usize) -> bool {
        self.below(n) == 0
    }
    fn pick<'a, T>(&mut self, items: &'a [T]) -> &'a T {
        &items[self.below(items.len())]
    }
    /// Some of the first `n` numbers.
    fn some(&mut self, n: usize) -> Vec<usize> {
        (0..n).filter(|_| self.one_in(3)).collect()
    }
    fn some_tables(&mut self) -> Vec<usize> {
        self.some(TABLES.len())
    }
    /// One of the spellings of a table that name the same one.
    fn spell(&mut self, table: usize) -> String {
        let name = TABLES[table];
        match self.below(4) {
            0 => name.to_uppercase(),
            1 => name.replace('.', "/"),
            2 => format!("\"{}\"", name.replace('.', "\".\"")),
            _ => name.to_string(),
        }
    }
}

/// The tables that wrote an element: some of [`TABLES`], maybe with the marker `*`.
#[derive(Clone, Debug, Default)]
struct Written {
    tables: Vec<usize>,
    star: bool,
}

impl Written {
    fn random(rng: &mut Rng) -> Self {
        let mut tables = rng.some_tables();
        if tables.is_empty() && !rng.one_in(6) {
            tables.push(rng.below(TABLES.len()));
        }
        Self {
            tables,
            star: rng.one_in(10),
        }
    }
    fn known(&self) -> bool {
        !self.tables.is_empty() && !self.star
    }
    fn spelled(&self, rng: &mut Rng) -> Vec<Value> {
        let mut names: Vec<Value> = self
            .tables
            .iter()
            .map(|&t| Value::Str(rng.spell(t)))
            .collect();
        if self.star {
            names.push(Value::Str("*".into()));
        }
        names
    }
}

type Props = BTreeMap<String, Value>;

#[derive(Clone, Debug)]
struct Node {
    label: &'static str,
    props: Props,
    written: Written,
    title_from: Option<usize>,
    allowed: [bool; 4],
    denied: [bool; 4],
    connectors: Vec<usize>,
    grants: Vec<usize>,
    /// Not loaded: the graph is what a reader sees of a larger one.
    gone: bool,
}

#[derive(Clone, Debug)]
struct Edge {
    kind: &'static str,
    from: usize,
    to: usize,
    gone: bool,
    props: Props,
    /// `None`: it declares no `acl_sources`.
    written: Option<Written>,
    title_from: Option<usize>,
}

struct Graph {
    nodes: Vec<Node>,
    edges: Vec<Edge>,
}

fn word(rng: &mut Rng) -> Value {
    Value::Str((*rng.pick(&WORDS)).into())
}

/// The table a title came from, or a value that names none.
fn title_from(rng: &mut Rng, props: &mut Props) -> Option<usize> {
    let (stored, table) = match rng.below(8) {
        0 => return None,
        1 => ("*".to_string(), None),
        2 => (String::new(), None),
        _ => {
            let table = rng.below(TABLES.len());
            (rng.spell(table), Some(table))
        }
    };
    props.insert("title_from".into(), Value::Str(stored));
    table
}

fn graph(rng: &mut Rng, count: usize) -> Graph {
    let nodes: Vec<Node> = (0..count)
        .map(|_| {
            let mut props = Props::new();
            let text = |rng: &mut Rng| {
                let n = 1 + rng.below(4);
                let words: Vec<&str> = (0..n).map(|_| *rng.pick(&WORDS)).collect();
                Value::Str(words.join(" "))
            };
            if !rng.one_in(5) {
                props.insert("x".into(), Value::Int(rng.below(5) as i64));
            }
            if !rng.one_in(5) {
                props.insert("s".into(), word(rng));
            }
            if !rng.one_in(5) {
                props.insert("t".into(), text(rng));
            }
            if !rng.one_in(3) {
                props.insert("term".into(), word(rng));
            }
            if !rng.one_in(5) {
                props.insert("title".into(), text(rng));
            }
            if !rng.one_in(4) {
                let axis = |rng: &mut Rng| Value::Float(rng.below(9) as f64 - 4.5);
                props.insert("v".into(), Value::List(vec![axis(rng), axis(rng)]));
            }
            if rng.one_in(2) {
                props.insert("z".into(), Value::Bool(rng.one_in(2)));
            }
            if !rng.one_in(4) {
                let n = rng.below(4);
                props.insert("l".into(), Value::List((0..n).map(|_| word(rng)).collect()));
            }
            if !rng.one_in(4) {
                // 2026-01-01 to 2026-01-05.
                let day = 20_454 + rng.below(5) as i64;
                props.insert("d".into(), Value::Temporal(Temporal::Date(day)));
            }
            let title_from = title_from(rng, &mut props);
            // One with a grant and no `document_id` is a document as well.
            let document = rng.one_in(4);
            if document && !rng.one_in(4) {
                props.insert("document_id".into(), word(rng));
            }
            Node {
                label: if rng.one_in(3) { "B" } else { "A" },
                props,
                written: Written::random(rng),
                title_from,
                allowed: std::array::from_fn(|_| !rng.one_in(6)),
                denied: std::array::from_fn(|_| rng.one_in(12)),
                connectors: rng.some(CONNECTORS.len()),
                grants: if document {
                    rng.some(GRANTS.len())
                } else {
                    vec![]
                },
                gone: false,
            }
        })
        .collect();
    // One of a type between two nodes, so the oracle can name each.
    // An algorithm refuses a graph where one weight is missing.
    let weighted = rng.one_in(2);
    let mut placed = std::collections::BTreeSet::new();
    let edges = (0..(count * 2).min(400))
        .filter_map(|_| {
            let mut props = Props::new();
            if weighted || !rng.one_in(5) {
                props.insert("w".into(), Value::Int(rng.below(5) as i64));
            }
            if rng.one_in(2) {
                props.insert("s".into(), word(rng));
            }
            if rng.one_in(2) {
                props.insert("title".into(), word(rng));
            }
            if rng.one_in(3) {
                props.insert("z".into(), Value::Int(rng.below(3) as i64));
            }
            let title_from = title_from(rng, &mut props);
            let kind = if rng.one_in(3) { "S" } else { "R" };
            let (from, to) = (rng.below(nodes.len()), rng.below(nodes.len()));
            let written = (!rng.one_in(5)).then(|| Written::random(rng));
            placed.insert((kind, from, to)).then_some(Edge {
                kind,
                from,
                to,
                gone: false,
                props,
                written,
                title_from,
            })
        })
        .collect();
    Graph { nodes, edges }
}

/// The policy as this file reads it.
#[derive(Clone, Debug, Default)]
struct Rules {
    user: usize,
    allow_all: bool,
    /// Names and whether they are the readable ones.
    scope: Option<(Vec<usize>, bool)>,
    denied: Vec<usize>,
    props: BTreeMap<String, (Vec<usize>, bool)>,
    /// Connectors allowed and open to all.
    connectors: Option<(Vec<usize>, Vec<usize>)>,
    strict: bool,
    grants: Option<Vec<usize>>,
}

impl Rules {
    fn random(rng: &mut Rng, user: usize) -> Self {
        let mut props = BTreeMap::new();
        for name in NODE_PROPS.iter().chain(&EDGE_PROPS) {
            let (tables, writer) = (rng.some_tables(), *name == "title" && !rng.one_in(3));
            if rng.one_in(3) || (tables.is_empty() && !writer) {
                continue;
            }
            props.insert(name.to_string(), (tables, writer));
        }
        Self {
            user,
            allow_all: rng.one_in(4),
            scope: (!rng.one_in(4)).then(|| (rng.some_tables(), rng.one_in(3))),
            denied: if rng.one_in(3) {
                vec![rng.below(TABLES.len())]
            } else {
                vec![]
            },
            props,
            connectors: rng.one_in(3).then(|| {
                let mut allowed = rng.some(CONNECTORS.len());
                allowed.push(rng.below(CONNECTORS.len()));
                (allowed, rng.some(CONNECTORS.len()))
            }),
            strict: rng.one_in(3),
            grants: rng.one_in(3).then(|| rng.some(GRANTS.len())),
        }
    }

    fn reads(&self, table: usize) -> bool {
        !self.denied.contains(&table)
            && match &self.scope {
                None => true,
                Some((names, true)) => names.contains(&table),
                Some((names, false)) => !names.contains(&table),
            }
    }

    fn engaged(&self) -> bool {
        self.scope
            .as_ref()
            .is_some_and(|(names, allow)| *allow || !names.is_empty())
    }

    fn sees(&self, written: &Written) -> bool {
        let denied = !self.denied.is_empty()
            && (!written.known() || written.tables.iter().any(|t| self.denied.contains(t)));
        !denied && (!self.engaged() || written.tables.iter().any(|&t| self.reads(t)))
    }

    fn sees_node(&self, node: &Node) -> bool {
        if !self.sees(&node.written) || node.denied[self.user] {
            return false;
        }
        if let Some(held) = &self.grants {
            if !node.grants.is_empty() || node.props.contains_key("document_id") {
                return node.grants.iter().any(|g| held.contains(g));
            }
        }
        let row = node.allowed[self.user];
        self.allow_all
            || match &self.connectors {
                None => row,
                Some(_) if node.connectors.is_empty() => row && !self.strict,
                Some((allowed, open)) => {
                    node.connectors.iter().any(|c| allowed.contains(c))
                        && (row || node.connectors.iter().all(|c| open.contains(c)))
                }
            }
    }

    fn sees_edge(&self, edge: &Edge, nodes: &[Node]) -> bool {
        self.sees_node(&nodes[edge.from])
            && self.sees_node(&nodes[edge.to])
            && self.sees_tables_of(edge)
    }

    fn sees_tables_of(&self, edge: &Edge) -> bool {
        match &edge.written {
            None => self.denied.is_empty(),
            Some(written) => self.sees(written),
        }
    }

    /// Whether some path of up to three relationships joins two nodes the reader sees, and every
    /// such path between these two goes through a node they do not see.
    fn hides_a_way(&self, graph: &Graph) -> bool {
        let ends = |shown: &dyn Fn(&Edge) -> bool| {
            let shown = graph.edges.iter().filter(|e| shown(e));
            let hops: Vec<_> = shown.map(|e| (e.from, e.to)).collect();
            let mut ends: std::collections::BTreeSet<_> = hops.iter().copied().collect();
            for _ in 0..2 {
                let further = |&(a, b): &(usize, usize)| {
                    let next = hops.iter().filter(move |hop| hop.0 == b);
                    next.map(move |hop| (a, hop.1))
                };
                let further: Vec<_> = ends.iter().flat_map(further).collect();
                ends.extend(further);
            }
            ends
        };
        let all = ends(&|e| self.sees_tables_of(e));
        let seen = ends(&|e| self.sees_edge(e, &graph.nodes));
        let sees = |node: usize| self.sees_node(&graph.nodes[node]);
        all.difference(&seen).any(|&(a, b)| sees(a) && sees(b))
    }

    fn hides(&self, name: &str, written: &Written, title_from: Option<usize>) -> bool {
        let Some((tables, writer)) = self.props.get(name) else {
            return false;
        };
        let by_table = !tables.is_empty()
            && (!written.known() || written.tables.iter().any(|t| tables.contains(t)));
        by_table || (*writer && !title_from.is_some_and(|t| self.reads(t)))
    }

    fn policy(&self, rng: &mut Rng) -> ReadVisibility {
        let mut spell =
            |tables: &[usize]| -> Vec<String> { tables.iter().map(|&t| rng.spell(t)).collect() };
        let props: BTreeMap<String, PropertyRule> = self
            .props
            .iter()
            .map(|(name, (tables, writer))| {
                let rule = PropertyRule {
                    tables: spell(tables),
                    writer: writer.then(|| "title_from".to_string()),
                };
                (name.clone(), rule)
            })
            .collect();
        ReadVisibility {
            allow_all: self.allow_all,
            principals: vec![USERS[self.user].into()],
            table_scope: self.scope.as_ref().map(|(names, allow)| TableScope {
                names: spell(names),
                allow: *allow,
            }),
            denied_tables: spell(&self.denied),
            property_scope: Some(props.try_into().unwrap()),
            allowed_connectors: self.connectors.as_ref().map(|c| connectors(&c.0)),
            open_connectors: self
                .connectors
                .as_ref()
                .map_or(vec![], |c| connectors(&c.1)),
            entry_strict: self.strict,
            knowledge_grants: self.grants.as_deref().map(grants),
            ..Default::default()
        }
    }
}

fn connectors(these: &[usize]) -> Vec<String> {
    these.iter().map(|&c| CONNECTORS[c].into()).collect()
}

fn grants(these: &[usize]) -> Vec<String> {
    let token = |&g: &usize| format!("knowledge-doc:{}", GRANTS[g].repeat(64));
    these.iter().map(token).collect()
}

/// What is left of `graph` for the reader of `rules`: the rest is marked as gone.
fn visible(graph: &Graph, rules: &Rules) -> Graph {
    let (mut nodes, mut edges) = (graph.nodes.clone(), graph.edges.clone());
    for edge in &mut edges {
        edge.gone = !rules.sees_edge(edge, &graph.nodes);
        let written = edge.written.take().unwrap_or_default();
        let from = edge.title_from;
        edge.props.retain(|p, _| !rules.hides(p, &written, from));
    }
    for node in &mut nodes {
        node.gone = !rules.sees_node(node);
        let (written, from) = (std::mem::take(&mut node.written), node.title_from);
        node.props.retain(|p, _| !rules.hides(p, &written, from));
        node.allowed = std::array::from_fn(|user| user == rules.user);
        node.denied = [false; 4];
        node.connectors.clear();
        node.grants.clear();
    }
    Graph { nodes, edges }
}

fn run(db: &Database, query: &str, params: &BTreeMap<String, Value>) {
    execute(db, query, params).unwrap_or_else(|e| panic!("{query}: {e}"));
}

fn rows(name: &str, rows: Vec<Value>) -> BTreeMap<String, Value> {
    BTreeMap::from([(name.to_string(), Value::List(rows))])
}

fn map(fields: Vec<(&str, Value)>) -> Value {
    Value::Map(fields.into_iter().map(|(k, v)| (k.into(), v)).collect())
}

fn load(graph: &Graph, rng: &mut Rng) -> (tempfile::TempDir, Database) {
    let dir = tempfile::tempdir().unwrap();
    let resources = Resources::new(StoreConfig::for_tests());
    let mut db = Database::open(dir.path(), &resources).unwrap();
    db.enable_relationship_index_format(&resources).unwrap();
    // The ids shown are those of one store: what is compared is what they stand for.
    db.set_id_key(IdKey::new([7; 16]));
    // `z` is not declared, so it is stored beside the columns; on a `B` nor is `document_id`.
    let node = |label: &str| {
        let mut declared = vec!["d", "x", "s", "t", "term", "title", "title_from", "v", "l"];
        declared.extend((label == "A").then_some("document_id"));
        serde_json::json!({"label": label, "properties": declared,
            "indexed_fields": if label == "A" { vec!["d", "x", "s", "term", "l"] } else { vec![] }})
    };
    let mut edges = vec![];
    for kind in ["R", "S"] {
        for from in ["A", "B"] {
            for to in ["A", "B"] {
                edges.push(serde_json::json!({"type": kind, "from": {"label": from},
                    "to": {"label": to}, "properties": ["w","s","title","title_from"]}));
            }
        }
    }
    let mapping: GraphMapping = serde_json::from_value(serde_json::json!({
        "version": "1", "nodes": [node("A"), node("B")], "edges": edges}))
    .unwrap();
    db.apply_ontology(&mapping).unwrap();
    let none = BTreeMap::new();
    for ddl in [
        "CREATE FULLTEXT INDEX words FOR (n:A) ON EACH [n.t, n.s, n.title]",
        "CREATE VECTOR INDEX near FOR (n:A) ON (n.v) OPTIONS \
         {indexConfig: {`vector.dimensions`: 2, `vector.similarity_function`: 'euclidean'}}",
        "CREATE INDEX r_w FOR ()-[r:R]-() ON (r.w)",
        "CREATE INDEX r_s FOR ()-[r:R]-() ON (r.s)",
    ] {
        run(&db, ddl, &none);
    }
    for label in ["A", "B"] {
        let these = |with: &dyn Fn(usize, &Node) -> Value| {
            graph
                .nodes
                .iter()
                .enumerate()
                .filter(|(_, n)| n.label == label && !n.gone)
                .map(|(i, n)| with(i, n))
                .collect::<Vec<_>>()
        };
        let data = these(&|i, n| {
            map(vec![
                ("id", Value::Str(format!("n{i}"))),
                ("p", Value::Map(n.props.clone())),
            ])
        });
        for batch in data.chunks(5000) {
            run(
                &db,
                &format!("UNWIND $rows AS r CREATE (n:{label} {{entity_id: r.id}}) SET n += r.p"),
                &rows("rows", batch.to_vec()),
            );
        }
        let names: Vec<Vec<Value>> = graph.nodes.iter().map(|n| n.written.spelled(rng)).collect();
        let list = |names: Vec<String>| Value::List(names.into_iter().map(Value::Str).collect());
        let who = |yes: &[bool; 4]| -> Vec<String> {
            let named = USERS.iter().zip(yes).filter(|(_, yes)| **yes);
            named.map(|(user, _)| (*user).into()).collect()
        };
        let acls = these(&|i, n| {
            map(vec![
                ("label", Value::Str(label.into())),
                ("entityId", Value::Str(format!("n{i}"))),
                ("allow", list([who(&n.allowed), grants(&n.grants)].concat())),
                ("deny", list(who(&n.denied))),
                ("connectorIds", list(connectors(&n.connectors))),
                ("sources", Value::List(names[i].clone())),
            ])
        });
        for batch in acls.chunks(1000) {
            run(
                &db,
                "CALL db.setNodeAcls($rows) YIELD updated RETURN updated",
                &rows("rows", batch.to_vec()),
            );
        }
    }
    for edge in graph.edges.iter().filter(|e| !e.gone) {
        let mut props = edge.props.clone();
        if let Some(written) = &edge.written {
            props.insert("acl_sources".into(), Value::List(written.spelled(rng)));
        }
        let (a, b) = (&graph.nodes[edge.from], &graph.nodes[edge.to]);
        run(
            &db,
            &format!(
                "MATCH (a:{} {{entity_id:'n{}'}}), (b:{} {{entity_id:'n{}'}}) \
                 CREATE (a)-[r:{} {{{}}}]->(b)",
                a.label,
                edge.from,
                b.label,
                edge.to,
                edge.kind,
                props
                    .keys()
                    .map(|p| format!("{p}: $p.{p}"))
                    .collect::<Vec<_>>()
                    .join(", ")
            ),
            &BTreeMap::from([("p".to_string(), Value::Map(props))]),
        );
    }
    db.build_pending_indexes().unwrap();
    (dir, db)
}

/// Removes from `db` what `rules` hides, keeping every id, and opens the rest to its reader.
fn filter(db: &Database, graph: &Graph, rules: &Rules) {
    let none = BTreeMap::new();
    for edge in &graph.edges {
        let hidden = !rules.sees_edge(edge, &graph.nodes);
        let written = edge.written.clone().unwrap_or_default();
        let gone: Vec<&str> = EDGE_PROPS
            .into_iter()
            .filter(|p| edge.props.contains_key(*p) && rules.hides(p, &written, edge.title_from))
            .collect();
        let what = if hidden {
            "DELETE r".to_string()
        } else if gone.is_empty() {
            continue;
        } else {
            gone.iter()
                .map(|p| format!("SET r.{p} = null"))
                .collect::<Vec<_>>()
                .join(" ")
        };
        run(
            db,
            &format!(
                "MATCH ({{entity_id:'n{}'}})-[r:{}]->({{entity_id:'n{}'}}) {what}",
                edge.from, edge.kind, edge.to
            ),
            &none,
        );
    }
    let mut hidden_nodes = vec![];
    let mut gone: BTreeMap<String, Vec<Value>> = BTreeMap::new();
    for (i, node) in graph.nodes.iter().enumerate() {
        let id = Value::Str(format!("n{i}"));
        if !rules.sees_node(node) {
            hidden_nodes.push(id);
            continue;
        }
        for p in NODE_PROPS {
            if node.props.contains_key(p) && rules.hides(p, &node.written, node.title_from) {
                gone.entry(p.into()).or_default().push(id.clone());
            }
        }
    }
    for label in ["A", "B"] {
        for (p, ids) in &gone {
            run(
                db,
                &format!("UNWIND $ids AS id MATCH (n:{label} {{entity_id:id}}) SET n.{p} = null"),
                &rows("ids", ids.clone()),
            );
        }
        run(
            db,
            &format!("UNWIND $ids AS id MATCH (n:{label} {{entity_id:id}}) DETACH DELETE n"),
            &rows("ids", hidden_nodes.clone()),
        );
        let left: Vec<Value> = graph
            .nodes
            .iter()
            .enumerate()
            .filter(|(_, n)| n.label == label && rules.sees_node(n))
            .map(|(i, _)| {
                map(vec![
                    ("label", Value::Str(label.into())),
                    ("entityId", Value::Str(format!("n{i}"))),
                    (
                        "allow",
                        Value::List(vec![Value::Str(USERS[rules.user].into())]),
                    ),
                ])
            })
            .collect();
        for batch in left.chunks(1000) {
            run(
                db,
                "CALL db.setNodeAcls($rows) YIELD updated RETURN updated",
                &rows("rows", batch.to_vec()),
            );
        }
    }
}

#[derive(Clone, Copy)]
enum How {
    Rows,
    Pages,
    Lazy,
}

/// The rows as text, in the order they came, or the error.
fn answer(
    db: &Database,
    policy: &ReadVisibility,
    query: &str,
    how: How,
) -> Result<Vec<String>, String> {
    let rows = ask(db, policy, query, how)?;
    Ok(rows.iter().map(|row| format!("{row:?}")).collect())
}

fn ask(
    db: &Database,
    policy: &ReadVisibility,
    query: &str,
    how: How,
) -> Result<Vec<Vec<Out>>, String> {
    let access = QueryAccess {
        write: true, // so that it is the policy which refuses a write
        instance_admin: false,
    };
    let params = BTreeMap::new();
    let mut tx = QueryTransaction::begin(db)
        .unwrap()
        .with_read_visibility(policy.clone())
        .unwrap();
    let mut rows: Vec<Vec<Out>> = vec![];
    let result = match how {
        How::Rows => tx
            .run_with_access(query, &params, access)
            .map(|out| rows = out.rows),
        How::Pages => match tx.run_streaming_with_access(query, &params, access) {
            Err(e) => Err(e),
            Ok(RunOutput::Ready(out)) => {
                rows = out.rows;
                Ok(())
            }
            Ok(RunOutput::Stream(mut stream)) => loop {
                match tx.fetch(&mut stream, 3) {
                    Err(e) => break Err(e),
                    Ok(page) if page.is_empty() => break Ok(()),
                    Ok(page) => rows.extend(page),
                }
            },
        },
        How::Lazy => {
            let mut lazy = vec![];
            let ran =
                tx.run_lazy_with_access(query, &params, access, &mut |_| true, &mut |row, _| {
                    lazy.push(row);
                    true
                });
            match ran {
                Err(e) => Err(e),
                Ok(LazyRun::Streamed) => {
                    rows = lazy;
                    Ok(())
                }
                Ok(LazyRun::Output(RunOutput::Ready(out))) => {
                    rows = out.rows;
                    Ok(())
                }
                Ok(LazyRun::Output(RunOutput::Stream(mut stream))) => {
                    tx.fetch(&mut stream, usize::MAX).map(|page| rows = page)
                }
            }
        }
    };
    result.map_err(|e| e.to_string())?;
    Ok(rows)
}

/// What each id a reader is shown stands for: the numbers of two stores differ, not these.
struct Names(BTreeMap<String, String>);

impl Names {
    fn of(db: &Database, policy: &ReadVisibility) -> Self {
        let nodes = "MATCH (n) RETURN toString(id(n)), n.entity_id";
        let edges =
            "MATCH (a)-[r]->(b) RETURN toString(id(r)), a.entity_id + type(r) + b.entity_id";
        let mut names = BTreeMap::new();
        for query in [nodes, edges] {
            for row in ask(db, policy, query, How::Rows).unwrap() {
                let [Out::Value(Value::Str(id)), Out::Value(Value::Str(name))] = &row[..] else {
                    panic!("{row:?}")
                };
                assert_eq!(
                    names.insert(id.clone(), format!("<{name}>")),
                    None,
                    "one id twice"
                );
            }
        }
        Self(names)
    }

    /// `text` with a name for each id. What is shown has 10 digits or more, and no value has.
    fn put(&self, text: &str) -> String {
        let mut out = String::new();
        let mut rest = text;
        while let Some(at) = rest.find(|c: char| c.is_ascii_digit()) {
            out += &rest[..at];
            let end = rest[at..].find(|c: char| !c.is_ascii_digit());
            let end = at + end.unwrap_or(rest.len() - at);
            out += self.0.get(&rest[at..end]).map_or(&rest[at..end], |n| n);
            rest = &rest[end..];
        }
        out + rest
    }
}

/// Queries with a random literal in some of them.
fn queries(rng: &mut Rng, nodes: usize) -> Vec<String> {
    let k = rng.below(5);
    let k2 = rng.below(5);
    let (w, w2) = (*rng.pick(&WORDS[..5]), *rng.pick(&WORDS[..5]));
    let (a, b) = (rng.below(nodes), rng.below(nodes));
    let p = *rng.pick(&NODE_PROPS);
    let e = *rng.pick(&EDGE_PROPS);
    let mut all: Vec<String> = [
        // Properties and whole elements.
        "MATCH (n) RETURN n",
        "MATCH (n) RETURN n.entity_id, n.x, n.s, n.t, n.term, n.title, n.v, n.z, n.title_from",
        "MATCH (n) RETURN n.entity_id, keys(n), properties(n), n{.*}, n{.x, .title}",
        "MATCH (n) UNWIND keys(n) AS k RETURN k, count(*), collect(n[k])",
        "MATCH ()-[r]->() RETURN r",
        "MATCH ()-[r]->() RETURN type(r), r.w, r.s, r.title, r.z, keys(r), properties(r)",
        "MATCH p = (a)-[*1..2]->(b) RETURN p",
        "MATCH p = (a:A)-[r:R]->(b) RETURN [a, r, b], {n: a, r: r}, nodes(p), relationships(p)",
        "MATCH (a:A)-[r]->(b) RETURN collect(a), collect(r), collect(b.title)",
        "MATCH (a) RETURN [x IN [a] | x.x], reduce(s = '', y IN [a] | s + coalesce(y.s, '-'))",
        // Aggregates, order and grouping.
        "MATCH (n:A) RETURN count(*), count(n), count(n.x), sum(n.x), min(n.s), max(n.x), avg(n.x), collect(n.term)",
        "MATCH (n:A) RETURN n.x, count(*)",
        "MATCH (n) RETURN DISTINCT n.title, n.z",
        "MATCH (n:A) RETURN n.x, n.entity_id ORDER BY n.x, n.entity_id",
        "MATCH (n:A) RETURN n.entity_id ORDER BY n.title DESC, n.entity_id LIMIT 3",
        "MATCH (n:A) WITH n ORDER BY n.s, n.entity_id SKIP 1 LIMIT 4 RETURN n.entity_id, n.s ORDER BY n.s, n.entity_id",
        "MATCH ()-[r]->() RETURN count(*), count(r), count(r.w), sum(r.w), max(r.s)",
        "MATCH ()-[r:R]->() RETURN count(r)",
        "MATCH (a:A)-[r]->() RETURN type(r), count(*), collect(DISTINCT r.title)",
        "MATCH (n:B) RETURN count(n)",
        "MATCH (n) RETURN count(DISTINCT n.x), count(DISTINCT n.v)",
        // Traversal.
        "MATCH (a:A)-[r:R]->(b)-[q]->(c) RETURN a.entity_id, r.w, b.x, q.w, c.title",
        "MATCH (a:A) OPTIONAL MATCH (a)-[r:S]->(b:B) RETURN a.entity_id, r.w, b.s",
        "MATCH (a)-[r]-(b) WHERE a.x = b.x RETURN a.entity_id, b.entity_id, r.w",
        "MATCH (a:A) MATCH (b:A {x: a.x}) RETURN a.entity_id, b.entity_id",
        "MATCH (a:A) RETURN a.entity_id, indegree(a), outdegree(a), outdegree(a, 'R')",
        "MATCH (a:A) RETURN a.entity_id, size([(a)-[r]->(b) | b.x]), COUNT { (a)-->() }",
        "MATCH (a:A) WHERE EXISTS { MATCH (a)-[r:R]->(b) WHERE b.x > 1 } RETURN a.entity_id",
        "MATCH (a:A) WHERE NOT (a)-->() RETURN a.entity_id",
        // Procedures.
        "CALL graph.degree() YIELD node, outDegree, inDegree RETURN node.entity_id, outDegree, inDegree",
        "CALL graph.project() YIELD nodeCount, relationshipCount RETURN nodeCount, relationshipCount",
        "CALL graph.pagerank({weightProperty: 'w'}) YIELD node, score RETURN node.entity_id, score",
        "CALL graph.wcc() YIELD node, component RETURN node.entity_id, component",
        "CALL algo.WCC() YIELD node, componentId RETURN node, componentId",
        "CALL algo.MSF({weightAttribute: 'w'}) YIELD edges, nodes RETURN edges, nodes",
        "CALL algo.betweenness({samplingSeed: 7}) YIELD node, score RETURN node.entity_id, score",
        "CALL algo.HarmonicCentrality({}) YIELD node, score RETURN node.entity_id, score",
        "CALL algo.labelPropagation({}) YIELD node, communityId RETURN node.entity_id, communityId",
        "CALL algo.louvain({weightAttribute: 'w'}) YIELD node, communityId, modularity RETURN node.entity_id, communityId, modularity",
        "CALL algo.nodeSimilarity({topK: 3}) YIELD node1, node2, similarity RETURN node1.entity_id, node2.entity_id, similarity",
        "CALL algo.triangleCount() YIELD node, triangles, coefficient RETURN node.entity_id, triangles, coefficient",
        "CALL algo.triangleCount({directed: true}) YIELD node, coefficient RETURN node.entity_id, coefficient",
        "CALL algo.kCore() YIELD node, coreValue RETURN node.entity_id, coreValue",
        "CALL algo.closeness({wassermanFaust: true}) YIELD node, score, reachable RETURN node.entity_id, score, reachable",
        "CALL algo.fastRP({embeddingDimension: 8, randomSeed: 3}) YIELD node, embedding RETURN node.entity_id, embedding",
        "CALL algo.eigenvectorCentrality({weightAttribute: 'w'}) YIELD node, score RETURN node.entity_id, score",
        "CALL algo.pageRank(null, 'R') YIELD node, score RETURN node, score",
        "CALL graph.scc() YIELD node, component RETURN node.entity_id, component",
        // Scopes of their own.
        "MATCH (a:A) CALL { WITH a MATCH (a)-[r]->(b) RETURN count(b.x) AS n, max(r.w) AS w } RETURN a.entity_id, n, w",
        "MATCH (a:A) RETURN a.x AS v UNION MATCH (b:B) RETURN b.x AS v",
        "MATCH (a:A) WITH a.s AS s, collect(a) AS all UNWIND all AS one RETURN s, one.title, one.entity_id",
        "MATCH (a:A) RETURN a.entity_id, size(a.t), toUpper(a.s), a.x + 1, a.v[0], a.x = a.x, a.t CONTAINS 'a'",
        "MATCH (a), (b) WHERE a.title = b.title AND a.entity_id < b.entity_id RETURN a.entity_id, b.entity_id",
        "EXPLAIN MATCH (n:A {x: 1})-[r:R {w: 1}]->(b) WHERE n.s = 'alpha' RETURN n, r.w",
        // Subqueries, quantifiers and the other aggregates.
        "MATCH (a:A) RETURN a.entity_id, COUNT { MATCH (a)-[r]->(b) WHERE b.x IS NULL OR r.w > 1 }, COLLECT { MATCH (a)-[]->(b) RETURN b.title ORDER BY b.title }",
        "MATCH (a:A) WHERE COUNT { (a)--() } > 1 RETURN a.entity_id",
        "MATCH (a) WHERE NOT EXISTS { MATCH (a)-->(b) WHERE NOT EXISTS { MATCH (b)-->(a) } } RETURN a.entity_id",
        "MATCH (a:A) CALL { WITH a MATCH (a)-[:R]->(b) RETURN b.s AS s UNION MATCH (c:B) RETURN c.s AS s } RETURN a.entity_id, s",
        "MATCH (a)-[r]->(b) WITH a, collect(r.w) AS w, collect(b.x) AS x WHERE any(i IN w WHERE i > 1) OR all(i IN x WHERE i < 3) RETURN a.entity_id, none(i IN x WHERE i = 2), single(i IN w WHERE i = 1)",
        "MATCH (n:A) RETURN stDev(n.x), percentileCont(n.x, 0.5), percentileDisc(n.x, 0.9)",
        "MATCH p = (a:A)-[*0..2]->(b) RETURN a.entity_id, [n IN nodes(p) | n.x], [r IN relationships(p) | r.w], length(p)",
        "MATCH (a:A)-[:R]->(b), (a)-[:S]->(c) RETURN a.entity_id, b.entity_id, c.entity_id",
        // Dates.
        "MATCH (n) RETURN n.entity_id, n.d, n.d.year, n.d + duration('P1M'), toString(n.d)",
        "MATCH (n:A) RETURN min(n.d), max(n.d), count(DISTINCT n.d)",
        "MATCH (n:A) WHERE n.d > date('2026-01-02') RETURN n.entity_id ORDER BY n.d, n.entity_id",
        "MATCH (a:A)-[]->(b) RETURN a.entity_id, b.entity_id, duration.inDays(a.d, b.d).days",
        // A hop between two nodes already named, and one that closes a cycle.
        "MATCH (a:A)-[r:R]->(b) MATCH (a)-[q]->(b) RETURN a.entity_id, b.entity_id, type(q), q.w",
        "MATCH (a), (b) WHERE (a)-[:R]->(b) RETURN a.entity_id, b.entity_id",
        "MATCH (a)-[r:R]->(b)-[q:R]->(c)-[t:S]->(a) RETURN a.entity_id, b.entity_id, c.entity_id, t.w",
        "MATCH (a)-[]->(b) WHERE NOT (b)-[]->(a) RETURN a.entity_id, b.entity_id",
        // Ids, shown and sent back.
        "MATCH (n) RETURN n.entity_id, id(n), elementId(n)",
        "MATCH ()-[r]->() RETURN id(r), elementId(r), id(startNode(r)), r",
        "MATCH (n:A) WITH id(n) AS i MATCH (m) WHERE id(m) = i RETURN m",
        "MATCH (n) WITH elementId(n) AS i MATCH (m) WHERE elementId(m) = i RETURN m.entity_id",
        "MATCH (n:A) WHERE id(n) > 0 RETURN n.entity_id ORDER BY id(n) LIMIT 3",
        "MATCH (n) RETURN n.entity_id ORDER BY elementId(n) DESC",
        "UNWIND range(0, 40) AS i MATCH (n) WHERE id(n) = i + 4398046511104 RETURN n",
        // What comes next to an id: with ids in sequence, the gaps would tell what is hidden.
        "MATCH (n) WITH id(n) + 1 AS i MATCH (m) WHERE id(m) = i RETURN m",
        // The first rows of an answer nothing orders.
        "MATCH (n) RETURN n.entity_id LIMIT 3",
        "MATCH (a:A)-[r]->(b) RETURN a.entity_id, type(r), b.entity_id SKIP 1 LIMIT 3",
        "MATCH (n:A) WITH n LIMIT 4 RETURN collect(n.x)",
        // A page read from an index in order.
        "MATCH (n:A) RETURN n.entity_id, n.x ORDER BY n.x, n.entity_id LIMIT 3",
        "MATCH (n:A) WHERE n.x IS NOT NULL RETURN n ORDER BY n.x DESC, n.term SKIP 1 LIMIT 3",
        "MATCH (n:A) WHERE n.s >= 'b' AND n.x > 1 RETURN n.entity_id, n.s ORDER BY n.s DESC LIMIT 2",
        "MATCH (n:A) WHERE n.d IS NOT NULL WITH n ORDER BY n.d DESC LIMIT 2 RETURN n.entity_id, n.d",
        "MATCH (n:A) RETURN n.entity_id ORDER BY n.l LIMIT 2",
        "MATCH (n:A) RETURN n.entity_id, 12 / n.x ORDER BY n.s DESC LIMIT 1",
        "MATCH (n:A) WHERE n.s >= 'a' RETURN n.entity_id, 12 / n.x ORDER BY n.s LIMIT 1",
        "MATCH (n:A) WHERE 12 / n.x > 3 AND n.s STARTS WITH 'al' RETURN n.entity_id ORDER BY n.s LIMIT 1",
        // A value only a hidden row has must not raise its error.
        "MATCH (n) RETURN 12 / n.x",
        "MATCH (n:A) WHERE 12 / n.x > 3 RETURN n.entity_id",
        "MATCH (n:A) WHERE n.x = 0 AND 12 / n.x > 3 RETURN n.entity_id",
        "MATCH ()-[r]->() RETURN sum(12 / r.w)",
        "MATCH (n) WHERE date(n.s) = n.d RETURN n.entity_id",
        // Plans, and the rest of what describes the graph.
        "EXPLAIN MATCH (a:A)-[r]->(b:B) RETURN count(*)",
        "EXPLAIN MATCH (a)-[r:R]->(b:A) WHERE b.x > 1 AND a.s = 'beta' RETURN a, b ORDER BY id(a) LIMIT 2",
        "CALL db.counts()",
        "CALL db.nodeAcls([{label: 'A', entityId: 'n0'}])",
        "CALL graph.project() YIELD scannedRelationshipCount RETURN scannedRelationshipCount",
        // Refused alike, and nothing of the values said.
        "MATCH (n:A) RETURN n.s + 1 - n.x",
        "MATCH (n) RETURN sum(n.s)",
    ]
    .map(String::from)
    .into();
    // A write is refused before it looks at the graph, whether what it names is there or not.
    all.extend(
        [
            "CREATE (n:A {entity_id: 'n#'})",
            "MERGE (n:A {entity_id: 'n#'}) RETURN n",
            "MATCH (n {entity_id: 'n#'}) DELETE n",
            "MATCH (n {entity_id: 'n#'}) DETACH DELETE n",
            "MATCH (n {entity_id: 'n#'}) SET n.x = 1 RETURN count(n)",
            "MATCH (a {entity_id: 'n#'}), (b) MERGE (a)-[r:R]->(b) RETURN count(r)",
            "CALL db.setNodeAcl({label: 'A', entityId: 'n#', allow: []})",
        ]
        .map(|q| q.replace('#', &a.to_string())),
    );
    all.extend([
        // Index anchors, each with and without a hidden value behind it.
        format!("MATCH (n:A {{x: {k}}}) RETURN n.entity_id, n.x"),
        format!("MATCH (n:A) WHERE n.x = {k} RETURN n"),
        format!("MATCH (n:A) WHERE n.x IN [{k}, {k2}] RETURN n.entity_id"),
        format!("MATCH (n:A) WHERE n.entity_id IN ['n{a}', 'n{b}', 'n0', 'n1'] RETURN n.entity_id, n.x"),
        "UNWIND ['n0', 'n1', 'n2', 'n3'] AS i MATCH (n:A {entity_id: i}) RETURN i, n.x".into(),
        format!("MATCH (n:A) WHERE n.x > {k} RETURN n.entity_id"),
        format!("MATCH (n:A) WHERE n.x >= {k} AND n.x < {} RETURN count(*)", k + 2),
        format!("MATCH (n:A) WHERE n.s = '{w}' RETURN n.entity_id"),
        "MATCH (n:A) WHERE n.s STARTS WITH 'al' RETURN n.entity_id, n.s".into(),
        format!("MATCH (n:A) WHERE n.s <> '{w}' OR n.x = {k} RETURN n.entity_id"),
        format!("MATCH (n:A) WHERE NOT n.x = {k} RETURN n.entity_id"),
        format!("MATCH (n:A) WHERE '{w}' IN n.l RETURN n.entity_id, n.l"),
        format!("MATCH (n:A) WHERE '{w}' IN n.l AND n.x = {k} RETURN count(*)"),
        format!("MATCH (n:A) WHERE '{w}' IN n.l RETURN n.entity_id ORDER BY n.entity_id LIMIT 2"),
        // An index or a scan, by what the graph holds: which rows the error may come from is fixed.
        format!("MATCH (n:A) WHERE 12 / n.x > 3 AND '{w}' IN n.l RETURN n.entity_id"),
        format!("MATCH (n:A) WHERE 12 / n.x > 3 AND n.s = '{w}' RETURN n.entity_id"),
        format!("MATCH (n:A) WHERE 12 / n.x > 3 AND n.s STARTS WITH '{w}' RETURN n.entity_id"),
        format!("MATCH (n:A) WHERE 12 / n.x > 3 AND n.s IN ['{w}', 'zz'] RETURN n.entity_id"),
        format!("MATCH (n:A) WHERE 12 / n.x > 3 AND n.d >= date('2026-01-0{}') RETURN n.entity_id", k + 1),
        // The label in order or the index, whichever is short: a later row must not raise its error.
        format!("MATCH (n:A) WHERE '{w}' IN n.l AND 12 / n.x > 3 RETURN n.entity_id ORDER BY n.entity_id LIMIT 1"),
        format!("MATCH (n:A) WHERE '{w}' IN n.l RETURN n.entity_id, n.x ORDER BY n.entity_id SKIP 1 LIMIT 3"),
        format!("MATCH (n:A) WHERE '{w}' IN n.l RETURN n.entity_id ORDER BY id(n) SKIP 1 LIMIT 2"),
        format!("MATCH (n:A) WHERE n.x = {k} RETURN n.entity_id ORDER BY n.entity_id LIMIT 2"),
        format!("MATCH (n:A) WHERE n.l = ['{w}'] RETURN n.entity_id"),
        "MATCH (n:A) UNWIND n.l AS l RETURN l, count(*)".into(),
        format!("MATCH (n) WHERE n.{p} IS NULL RETURN n.entity_id"),
        format!("MATCH (n) WHERE n.{p} IS NOT NULL RETURN n.entity_id, n['{p}'], exists(n.{p})"),
        format!("MATCH (n) WITH n.{p} AS v, n RETURN v, collect(n.entity_id)"),
        format!("MATCH (n {{entity_id: 'n{a}'}}) RETURN n, n.{p}"),
        format!("UNWIND [{k}, {k2}] AS i MATCH (n:A {{x: i}}) RETURN i, n.entity_id"),
        format!("MATCH ()-[r:R]->() WHERE r.w = {k} RETURN r"),
        format!("MATCH (a:A)-[r:R {{w: {k}}}]->(b) RETURN a.entity_id, b.entity_id"),
        format!("MATCH ()-[r:R]->() WHERE r.w > {k} RETURN count(r)"),
        format!("MATCH ()-[r:R]->() WHERE r.w > {k} RETURN r.w ORDER BY r.w"),
        format!("MATCH ()-[r:R]->() WHERE r.s = '{w}' RETURN r"),
        format!("MATCH ()-[r]->() WHERE r.{e} IS NULL RETURN count(*)"),
        format!("MATCH ()-[r]->() WHERE r['{e}'] IS NOT NULL RETURN r.{e}"),
        format!("MATCH (a)-[r*1..3 {{w: {k}}}]->(b) RETURN count(*)"),
        format!("MATCH (n) WHERE CASE WHEN n.x = {k} THEN true ELSE false END RETURN n.entity_id"),
        format!("MATCH (a {{entity_id:'n{a}'}})-[r]->(b {{entity_id:'n{b}'}}) RETURN type(r), r"),
        format!("MATCH (a:A {{entity_id:'n{a}'}}), (b {{entity_id:'n{b}'}}) OPTIONAL MATCH (a)-[r:R]-(b) RETURN a.x, r.w, b.x"),
        format!("MATCH (b {{entity_id:'n{b}'}}) MATCH (a)-[r:S]->(b) RETURN a.entity_id, r.{e}"),
        format!("MATCH (n:A) WHERE n.d = date('2026-01-0{}') RETURN n.entity_id", k + 1),
        // Paths.
        format!("MATCH (a {{entity_id:'n{a}'}}), (b {{entity_id:'n{b}'}}) MATCH p = shortestPath((a)-[*1..4]->(b)) RETURN length(p)"),
        format!("MATCH (a {{entity_id:'n{a}'}}), (b {{entity_id:'n{b}'}}) MATCH p = allShortestPaths((a)-[*1..4]-(b)) RETURN p"),
        format!("MATCH (a {{entity_id:'n{a}'}}), (b {{entity_id:'n{b}'}}) CALL algo.SPpaths({{sourceNode:a, targetNode:b, weightProp:'w', pathCount:0, maxLen:3}}) YIELD path, pathWeight RETURN path, pathWeight"),
        format!("MATCH (a {{entity_id:'n{a}'}}) CALL algo.BFS(a, 3, null) YIELD nodes, edges RETURN nodes, edges"),
        format!("MATCH (a {{entity_id:'n{a}'}}), (b {{entity_id:'n{b}'}}) CALL algo.maxFlow({{sourceNodes:[a], targetNodes:[b], relationshipTypes:['R'], capacityProperty:'w'}}) YIELD maxFlow RETURN maxFlow"),
        format!("MATCH (a {{entity_id:'n{a}'}}) CALL algo.SSpaths({{sourceNode:a, weightProp:'w', pathCount:0, maxLen:2}}) YIELD path, pathWeight RETURN path, pathWeight"),
        format!("CALL graph.distances({{source: 'n{a}', sourceLabel: 'A', weightProperty: 'w'}}) YIELD node, distance RETURN node, distance"),
        format!("CALL graph.reachable({{source: 'n{a}', sourceLabel: 'A', maxDepth: 3}}) YIELD node, depth RETURN node, depth"),
        // Text, vectors and ranking.
        format!("CALL db.index.fulltext.queryNodes('words', '{w}') YIELD node, score RETURN node, score"),
        format!("CALL db.index.fulltext.queryNodes('words', '{w} {w2}') YIELD node, score RETURN node.entity_id, score"),
        format!("CALL db.index.fulltext.queryNodes('words', '+{w} -{w2}') YIELD node, score RETURN node.entity_id, score"),
        format!("CALL db.index.fulltext.queryNodes('words', '+{w} +{w2}') YIELD node, score RETURN node.entity_id, score"),
        "CALL db.index.fulltext.queryNodes('words', 'al*') YIELD node, score RETURN node.entity_id, score".into(),
        format!("CALL db.index.fulltext.queryNodes('words', '{w}x~') YIELD node, score RETURN node.entity_id, score"),
        format!("CALL db.index.fulltext.queryNodes('words', '{w2} +{w}~1') YIELD node, score RETURN node.entity_id, score"),
        "CALL db.index.fulltext.queryNodes('words', '\"beta max\"') YIELD node, score RETURN node.entity_id, score".into(),
        "CALL db.index.fulltext.queryNodes('words', '\"beta max\" -alpha') YIELD node, score RETURN node.entity_id, score".into(),
        format!("CALL db.index.fulltext.queryNodes('words', '{w}', {{limit: 2}}) YIELD node, score RETURN node.entity_id, score"),
        format!("CALL db.index.vector.queryNodes('near', 3, [{k}.0, {k2}.0]) YIELD node, score RETURN node, score"),
        format!("CALL db.idx.vector.queryNodes('A', 'v', 50, vecf32([{k}.0, 1.0])) YIELD node, score RETURN node.entity_id, score"),
        format!("CALL db.context.query({{text: '{w} {w2}'}}) YIELD node, score, via, capped RETURN node, score, via, capped"),
        format!("CALL db.context.query({{vector: [{k}.0, {k2}.0], maxPerType: 1, maxHops: 2}}) YIELD node, score, via, capped RETURN node.entity_id, score, via, capped"),
        format!("CALL db.context.query({{text: '{w}', vector: [{k}.0, 1.0], maxNodes: 2, limit: 5}}) YIELD node, score, via, capped RETURN node.entity_id, score, [n IN nodes(via) | n.entity_id], capped"),
        format!("CALL db.context.query({{text: '{w}', labels: ['B'], maxPerType: 2, limit: 4}}) YIELD node, score, via, capped RETURN node.entity_id, score, via, capped"),
        format!("CALL db.context.query({{text: '{w} {w2}', maxBytes: {}}}) YIELD node, score, capped RETURN node.entity_id, score, capped", 20 + 60 * k),
        format!("CALL knowledge.rank({{label: 'A', term: '{w}'}}) YIELD node, score RETURN node.entity_id, score"),
        format!("CALL knowledge.rank({{label: 'A', term: '{w}', maxCandidates: 1}}) YIELD node RETURN node.entity_id"),
    ]);
    // Last, so that a seed still asks the others as it did before these.
    all.extend(PATH_ENDS.map(String::from));
    all
}

fn number(name: &str, default: u64) -> u64 {
    std::env::var(name)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

/// A policy as it arrives: through JSON.
fn as_sent(policy: &ReadVisibility) -> ReadVisibility {
    serde_json::from_str(&serde_json::to_string(policy).unwrap()).unwrap()
}

fn reads_all_that_is_left(rules: &Rules) -> ReadVisibility {
    ReadVisibility {
        principals: vec![USERS[rules.user].into()],
        ..Default::default()
    }
}

/// Compares one graph under one policy; returns how many queries ran, how many answers held rows,
/// how many the policy made differ from the unrestricted answer, and how many of those are of
/// [`PATH_ENDS`] on a graph where a hidden node is the only way between two visible ones.
fn compare(seed: u64, nodes: usize) -> (usize, usize, usize, usize) {
    let mut rng = Rng(seed);
    let graph = graph(&mut rng, nodes);
    let rules = Rules::random(&mut rng, seed as usize % USERS.len());
    let (_full_dir, full) = load(&graph, &mut rng);
    let (_left_dir, left) = load(&graph, &mut rng);
    filter(&left, &graph, &rules);
    let (_never_dir, never) = load(&visible(&graph, &rules), &mut rng);
    let policy = as_sent(&rules.policy(&mut rng));
    let everyone = reads_all_that_is_left(&rules);
    let everything = ReadVisibility {
        allow_all: true,
        ..Default::default()
    };
    let (shown, original) = (Names::of(&full, &policy), Names::of(&never, &everyone));
    let (mut ran, mut with_rows, mut changed, mut ends) = (0, 0, 0, 0);
    let hides_a_way = rules.hides_a_way(&graph);
    // Work in the square of the nodes says nothing more on a large graph.
    let square = [
        "(b:A {x: a.x})",
        "(a), (b) WHERE",
        "(a), (b:B) WHERE",
        "HarmonicCentrality",
        "algo.closeness",
        "UNION MATCH (c:B)",
    ];
    // Where several rows fail, the thread that is first says which: any quoted value will do.
    let answer = |db: &Database, policy: &ReadVisibility, query: &str, how: How| {
        let rows = answer(db, policy, query, how);
        rows.map_err(|e| match nodes > 1000 {
            true => e.split('"').step_by(2).collect::<Vec<_>>().join("\"\""),
            false => e,
        })
    };
    for query in queries(&mut rng, nodes) {
        if nodes > 1000 && square.iter().any(|q| query.contains(q)) {
            continue;
        }
        let how = *rng.pick(&[How::Rows, How::Pages, How::Lazy]);
        let got = answer(&full, &policy, &query, how);
        let want = answer(&left, &everyone, &query, how);
        let context = || {
            format!(
                "seed {seed}: {query}\n{rules:?}\n{:#?}",
                graph.nodes.iter().take(20).enumerate().collect::<Vec<_>>()
            )
        };
        assert_eq!(got, want, "{}", context());
        // Its plan is that of the query, the schema and the policy.
        if !query.starts_with("EXPLAIN") {
            let explain = format!("EXPLAIN {query}");
            let plan = answer(&full, &policy, &explain, how);
            assert_eq!(
                plan,
                answer(&left, &everyone, &explain, how),
                "{}",
                context()
            );
            assert_eq!(
                plan,
                answer(&never, &everyone, &explain, how),
                "{}",
                context()
            );
        }
        // Ids are in no order, so what they order differs from store to store.
        if !["ORDER BY id(", "ORDER BY elementId("]
            .iter()
            .any(|o| query.contains(o))
        {
            let named = |answer: &Result<Vec<String>, String>, names: &Names| {
                let rows = answer.as_ref().map_err(|e| names.put(e))?;
                Ok::<Vec<_>, String>(rows.iter().map(|row| names.put(row)).collect())
            };
            let fresh = answer(&never, &everyone, &query, how);
            assert_eq!(
                named(&got, &shown),
                named(&fresh, &original),
                "never: {}",
                context()
            );
        }
        if let (Err(e), true) = (&want, std::env::var("PROPERTY_ACL_ERRORS").is_ok()) {
            eprintln!("refused alike: {query}: {e}");
        }
        ran += 1;
        with_rows += usize::from(want.as_ref().is_ok_and(|rows| !rows.is_empty()));
        let differs = answer(&full, &everything, &query, how) != got;
        changed += usize::from(differs);
        ends += usize::from(differs && hides_a_way && PATH_ENDS.contains(&query.as_str()));
    }
    (ran, with_rows, changed, ends)
}

#[test]
fn a_policy_answers_as_if_what_it_hides_were_not_there() {
    let cases = number("PROPERTY_ACL_CASES", 24);
    let first = number("PROPERTY_ACL_SEED", 1);
    let mut total = (0, 0, 0, 0);
    for seed in first..first + cases {
        let (ran, rows, changed, ends) = compare(seed, 6 + (seed as usize * 7) % 30);
        total = (
            total.0 + ran,
            total.1 + rows,
            total.2 + changed,
            total.3 + ends,
        );
    }
    eprintln!(
        "property acl oracle: {cases} graphs, {total:?} (compared, with rows, changed, path ends with a way hidden)"
    );
    // The comparison says something only when the answers do.
    assert!(total.1 * 3 > total.0, "too many empty answers: {total:?}");
    assert!(
        total.2 * 3 > total.0,
        "the policies hide too little: {total:?}"
    );
    assert!(
        total.3 * 3 > cases as usize * PATH_ENDS.len(),
        "the policies hide too few paths: {total:?}"
    );
}

/// What the server keeps in memory for one reader (rows, relationship lists, access lists) must
/// never answer another: four of them, with policies of their own, ask the same graph at once.
#[test]
fn four_readers_at_once_each_see_only_their_own() {
    let first = number("PROPERTY_ACL_SEED", 1);
    let mut apart = 0;
    for seed in first..first + number("PROPERTY_ACL_READERS", 6) {
        let mut rng = Rng(500_000 + seed);
        let nodes = 8 + (seed as usize * 7) % 30;
        let graph = graph(&mut rng, nodes);
        let (_dir, full) = load(&graph, &mut rng);
        let asked = queries(&mut rng, nodes);
        let readers: Vec<_> = (0..USERS.len())
            .map(|user| {
                let rules = Rules::random(&mut rng, user);
                let (dir, left) = load(&graph, &mut rng);
                filter(&left, &graph, &rules);
                let policy = as_sent(&rules.policy(&mut rng));
                let order = rng.below(asked.len());
                (rules, dir, left, policy, order)
            })
            .collect();
        let start = std::sync::Barrier::new(readers.len());
        let answers: Vec<Vec<_>> = std::thread::scope(|scope| {
            let threads: Vec<_> = readers
                .iter()
                .map(|(rules, _, left, policy, order)| {
                    let (start, full, asked) = (&start, &full, &asked);
                    scope.spawn(move || {
                        let everyone = reads_all_that_is_left(rules);
                        let mut answers = vec![Ok(vec![]); asked.len()];
                        start.wait();
                        // Twice: the second time from what the first ones left in memory.
                        for i in 0..asked.len() * 2 {
                            let at = (order + i) % asked.len();
                            let how = [How::Rows, How::Pages, How::Lazy][i % 3];
                            let query = &asked[at];
                            let got = answer(full, policy, query, how);
                            let want = answer(left, &everyone, query, how);
                            assert_eq!(got, want, "seed {seed}: {query}\n{rules:?}");
                            answers[at] = got;
                        }
                        answers
                    })
                })
                .collect();
            threads.into_iter().map(|t| t.join().unwrap()).collect()
        });
        apart += (0..asked.len())
            .filter(|&q| answers.iter().any(|a| a[q] != answers[0][q]))
            .count();
    }
    eprintln!("four readers: {apart} questions with different answers");
    assert!(apart > 100, "the readers see too much alike: {apart}");
}

/// Runs `query` under a memory limit of its own in a large pool: what it had reserved at most, and
/// its error.
fn limited(
    db: &Database,
    policy: &ReadVisibility,
    query: &str,
    memory_bytes: usize,
) -> (usize, Option<String>) {
    let limits = ExecutionLimits {
        memory_bytes,
        ..Default::default()
    };
    let pool = Arc::new(QueryMemoryPool::new(256 << 20));
    let mut tx = QueryTransaction::begin_with_pool(db, limits, Arc::clone(&pool))
        .unwrap()
        .with_read_visibility(policy.clone())
        .unwrap();
    let access = QueryAccess {
        write: false,
        instance_admin: false,
    };
    let result = tx.run_with_access(query, &BTreeMap::new(), access);
    (pool.usage().peak_bytes, result.err().map(|e| e.to_string()))
}

/// A limit counts what its reader sees: with a few visible nodes among many hidden ones, no
/// query asks for more memory than without those, but for a fixed amount, and none has another plan.
#[test]
fn hidden_data_does_not_use_up_a_limit() {
    let mut rng = Rng(number("PROPERTY_ACL_SEED", 1));
    let few = 12;
    let mut graph = graph(&mut rng, number("PROPERTY_ACL_HIDDEN", 30_000) as usize);
    let rules = Rules {
        connectors: Some((vec![0], vec![])),
        ..Default::default()
    };
    for (i, node) in graph.nodes.iter_mut().enumerate() {
        (node.allowed[0], node.denied[0]) = (i < few, i >= few);
        node.connectors = vec![0];
    }
    // Hidden ones hang from a visible one, both ways.
    for i in few..3000 {
        let (from, to) = if i % 2 == 0 { (0, i) } else { (i, 1) };
        graph.edges.push(Edge {
            kind: "R",
            from,
            to,
            gone: false,
            props: Props::from([("w".into(), Value::Int(1))]),
            written: None,
            title_from: None,
        });
    }
    let (_full_dir, full) = load(&graph, &mut rng);
    let (_never_dir, never) = load(&visible(&graph, &rules), &mut rng);
    let (policy, everyone) = (rules.policy(&mut rng), reads_all_that_is_left(&rules));
    let mut over = vec![];
    for query in queries(&mut rng, few) {
        let (enough, without) = limited(&never, &everyone, &query, 256 << 20);
        let (_, with) = limited(&full, &policy, &query, enough + (8 << 10));
        if with != without {
            over.push(format!("{with:?} for {without:?}: {query}"));
        }
        let explain = format!("EXPLAIN {}", query.trim_start_matches("EXPLAIN "));
        let plan = |db, policy| answer(db, policy, &explain, How::Rows);
        let (with, without) = (plan(&full, &policy), plan(&never, &everyone));
        if with != without {
            over.push(format!("{with:?} for {without:?}: {explain}"));
        }
    }
    assert!(over.is_empty(), "{}\n{}", over.len(), over.join("\n"));
}

/// `visible` nodes of a label with indexes, the same for every number of `hidden` ones among them:
/// the reader is not told of those, by principal, nor of some relationships and of the label `F`,
/// by table. Without `keep` none of what is hidden was ever stored. `zero` says which nodes make
/// `12 / n.k` fail (none, few, many, the last alone), and `low` puts every `p` they see below 0.
fn crowd(
    rng: &mut Rng,
    (visible, hidden): (usize, usize),
    (zero, low): (u64, bool),
    keep: bool,
) -> (tempfile::TempDir, Database) {
    let dir = tempfile::tempdir().unwrap();
    let resources = Resources::new(StoreConfig::for_tests());
    let mut db = Database::open(dir.path(), &resources).unwrap();
    db.enable_relationship_index_format(&resources).unwrap();
    let to = ["D", "E", "F"].map(|to| {
        serde_json::json!({"type": "R", "from": {"label": "D"}, "to": {"label": to}, "properties": ["w"]})
    });
    let mapping: GraphMapping = serde_json::from_value(serde_json::json!({"version": "1", "nodes": [
        {"label": "D", "properties": ["p", "k", "s", "l", "big"], "indexed_fields": ["p", "l", "s"]},
        {"label": "E", "properties": ["p"], "indexed_fields": ["p"]},
        {"label": "F", "properties": ["p"]}], "edges": to}))
    .unwrap();
    db.apply_ontology(&mapping).unwrap();
    run(
        &db,
        "CREATE INDEX r_w FOR ()-[r:R]-() ON (r.w)",
        &BTreeMap::new(),
    );
    let (mut nodes, mut acls) = (vec![], vec![]);
    let mut put = |label: &str, id: String, props: Vec<(&str, Value)>, user: &str, table: &str| {
        let text = |t: &str| Value::Str(t.into());
        nodes.push((
            label.to_string(),
            map(vec![("id", text(&id)), ("p", map(props))]),
        ));
        acls.push(map(vec![
            ("label", text(label)),
            ("entityId", text(&id)),
            ("allow", Value::List(vec![text(user)])),
            ("sources", Value::List(vec![text(table)])),
        ]));
    };
    let doc = |p, k, s: &str, big| {
        let list = Value::List(vec![Value::Str(s[..1].into())]);
        vec![
            ("p", Value::Int(p)),
            ("k", Value::Int(k)),
            ("s", Value::Str(s.into())),
            ("l", list),
            ("big", Value::Int(big)),
        ]
    };
    for i in 0..visible {
        let k = match zero {
            0 => 1,
            1 => i64::from(!rng.one_in(50)),
            2 => rng.below(3) as i64,
            _ => i64::from(i + 1 < visible),
        };
        let p = match rng.below(12) as i64 - 3 {
            p if low => -1 - p.abs(),
            // The last node is also the last by `p`.
            p if i + 1 < visible => p,
            _ => 9,
        };
        // The sum fits in the order of the nodes, and that of the last ones does not.
        let big = [-(1 << 62), -(1 << 62), 0, 1 << 62][if i < 2 {
            i
        } else {
            2 + usize::from(i + 3 >= visible)
        }];
        put(
            "D",
            format!("v{i:05}"),
            doc(p, k, rng.pick(&WORDS), big),
            "u",
            TABLES[0],
        );
        for j in (0..hidden / visible).filter(|_| keep) {
            put(
                "D",
                format!("h{i:05}-{j}"),
                doc(3, 0, "alpha", 1 << 62),
                "ana",
                TABLES[0],
            );
        }
    }
    if keep {
        put(
            "E",
            "e".into(),
            vec![("p", Value::Int(1))],
            "ana",
            TABLES[0],
        );
        put("F", "f".into(), vec![("p", Value::Int(1))], "u", TABLES[2]);
    }
    for label in ["D", "E", "F"] {
        let these: Vec<Value> = nodes
            .iter()
            .filter(|(of, _)| of == label)
            .map(|(_, n)| n.clone())
            .collect();
        for batch in these.chunks(5000) {
            let make =
                format!("UNWIND $rows AS r CREATE (n:{label} {{entity_id: r.id}}) SET n += r.p");
            run(&db, &make, &rows("rows", batch.to_vec()));
        }
    }
    for batch in acls.chunks(5000) {
        run(
            &db,
            "CALL db.setNodeAcls($rows) YIELD updated RETURN count(*)",
            &rows("rows", batch.to_vec()),
        );
    }
    let mut edges = vec![];
    let mut edge = |from: usize, to: String, w: i64, table: &str| {
        edges.push(map(vec![
            ("a", Value::Str(format!("v{from:05}"))),
            ("b", Value::Str(to)),
            ("w", Value::Int(w)),
            ("t", Value::List(vec![Value::Str(table.into())])),
        ]));
    };
    for i in 0..visible {
        let (to, w) = match (rng.below(visible), rng.below(9) as i64) {
            // One that leads to the last node, below the values asked for.
            (_, w) if i == 1 => (visible - 1, w.min(3)),
            other => other,
        };
        // The first node has only relationships the reader is not shown.
        let shown = i == 1 || i > 0 && !rng.one_in(4);
        if shown || keep {
            edge(i, format!("v{to:05}"), w, TABLES[if shown { 0 } else { 2 }]);
        }
        if keep && hidden >= visible {
            edge(i, format!("h{i:05}-0"), 7, TABLES[0]);
        }
    }
    run(
        &db,
        "UNWIND $rows AS r MATCH (a:D {entity_id: r.a}), (b:D {entity_id: r.b}) \
         CREATE (a)-[e:R {w: r.w, acl_sources: r.t}]->(b)",
        &rows("rows", edges),
    );
    db.build_pending_indexes().unwrap();
    (dir, db)
}

/// Queries with an expression that can fail, beside what an index answers and before and after it.
fn failing(rng: &mut Rng) -> String {
    let z = *rng.pick(&[
        "",
        "WITH 0 AS z ",
        // The rows before the MATCH are all there first: only then do threads share a scan.
        "WITH DISTINCT 0 AS z ",
        "UNWIND [0] AS z ",
        "WITH 1 AS z ",
    ]);
    let one = |rng: &mut Rng, all: &[&str]| loop {
        let this = *rng.pick(all);
        if !z.is_empty() || !this.contains('z') {
            return this.to_string();
        }
    };
    let props = [
        "",
        "",
        "",
        " {k: 1 / z}",
        " {k: 1 / z, p: 3}",
        " {p: 3, k: 1 / z}",
        " {p: 1 / z}",
    ];
    if rng.one_in(6) {
        // Where the way to read is picked by how much there is, and only a late row fails.
        let test = *rng.pick(&["n.p >= -5", "n.s >= 'a'", "n.p IS NOT NULL", "true"]);
        let page = 66 + rng.below(130);
        return match rng.below(5) {
            4 => format!(
                "WITH DISTINCT 0 AS z MATCH (n:D)-[r:R]->(m:D {{k: 1 / z}}) WHERE r.w > {} \
                 RETURN count(*)",
                5 + rng.below(6)
            ),
            0 => format!(
                "MATCH (n:D) WHERE {test} RETURN 12 / n.k AS x, n.p ORDER BY n.p LIMIT {page}"
            ),
            1 => format!("MATCH (n:D) WHERE {test} RETURN sum(n.big)"),
            2 => "MATCH (n:D) WHERE right(n.entity_id, 3) IN ['000', '199'] AND 12 / n.k > 3 \
                  RETURN n.p ORDER BY n.p LIMIT 0"
                .into(),
            _ => format!(
                "MATCH (n:D)-[r:R]->(m:D) WHERE 12 / m.k > 3 AND r.w > {} RETURN count(*)",
                3 + rng.below(6)
            ),
        };
    }
    if rng.one_in(4) {
        // Relationships, and a label nothing of which the reader sees.
        let pattern = one(
            rng,
            &[
                "(n:D)-[r:R]->(m:D {k: 1 / z})",
                "(n:D {entity_id: 'v00000'})-[r:R]->(m {k: 1 / z})",
                "(n:D {entity_id: 'v00000'})-[r:R]->({k: 1 / z})",
                "(n)-[r:R {w: 7}]->(m {k: 1 / z})",
                "(n:D)-[r:R {w: 1 / z}]->(m:D)",
                "(n)-[r:R]->(m)",
                "(n:D)-[r:R]->(m)",
                "(n:D)-[r:R*1..2]->(m:D {k: 1 / z})",
                "(m:D)<-[r:R]-(n:D {k: 1 / z})",
                "(n:D {k: 1 / z}), (m:E)",
                "(n:D {k: 1 / z}), (m:F)",
                "(n:D {k: 1 / z}), (m:E {p: 1})",
                "(n:D), (m:E {p: 1 / z})",
                "(n:D)-[r:R]->(m:F {p: 1 / z})",
            ],
        );
        let mut tests: Vec<String> = (0..rng.below(3))
            .map(|_| {
                one(
                    rng,
                    &["12 / n.k > 3", "n.k <> 1 / z", "n.p >= 0", "n.p = 5"],
                )
            })
            .collect();
        if pattern.contains("->(m") && !pattern.contains('*') {
            tests.extend((0..rng.below(3)).map(|_| {
                one(
                    rng,
                    &[
                        "r.w = 7",
                        "r.w > 5",
                        "r.w <> 1 / z",
                        "12 / m.k > 3",
                        "12 / r.w > 3",
                        "m.p = 3",
                    ],
                )
            }));
        }
        let test = if tests.is_empty() {
            String::new()
        } else {
            format!(" WHERE {}", tests.join(" AND "))
        };
        let optional = if rng.one_in(4) { "OPTIONAL " } else { "" };
        let back = *rng.pick(&["count(*)", "n.entity_id, m.entity_id", "count(m)"]);
        return format!("{z}{optional}MATCH {pattern}{test} RETURN {back}");
    }
    let props = one(rng, &props);
    let mut tests: Vec<String> = (0..1 + rng.below(3))
        .map(|_| {
            one(
                rng,
                &[
                    "n.p >= 0",
                    "n.p >= -5",
                    "n.p > 2 AND n.p < 9",
                    "n.p = 3",
                    "n.p = 5",
                    "n.p IN [3, 4]",
                    "'a' IN n.l",
                    "n.s STARTS WITH 'al'",
                    "n.s >= 'b'",
                    "n.p IS NOT NULL",
                    "n.p >= 1 / z",
                    "n.p = 1 / z",
                    "n.p < 1 / z",
                    "n.p IN [1 / z]",
                    "1 / z IN n.l",
                ],
            )
        })
        .collect();
    for _ in 0..rng.below(3) {
        let test = one(
            rng,
            &[
                "n.p <> 1 / z",
                "n.p <> 12 / n.k",
                "n.s CONTAINS toString(1 / z)",
                "n.s =~ toString(1 / z)",
                "n.s ENDS WITH toString(1 / z)",
                "12 / n.k > 3",
                "n.k = 99",
                "n.k = 1 / z",
            ],
        );
        tests.insert(rng.below(tests.len() + 1), test);
    }
    if rng.one_in(8) {
        tests.clear();
    }
    let test = if tests.is_empty() {
        String::new()
    } else {
        format!(" WHERE {}", tests.join(" AND "))
    };
    let page = *rng.pick(&["0", "1", "3", "70", "100", "190", "250"]);
    let back = match rng.below(9) {
        0 => "n.entity_id".into(),
        1 => "count(*), sum(n.big)".into(),
        2 => "n.p, count(*), max(12 / n.k)".into(),
        3 => "count(12 / n.k) LIMIT 0".into(),
        4 => format!("n.p, 12 / n.k AS x ORDER BY n.p LIMIT {page}"),
        5 => format!("n.entity_id, n.s ORDER BY n.s DESC LIMIT {page}"),
        6 => format!("12 / n.k AS x, n.entity_id ORDER BY n.entity_id LIMIT {page}"),
        7 => format!("n.p, n.entity_id ORDER BY 12 / n.k, n.p, n.entity_id LIMIT {page}"),
        _ => format!("12 / n.k AS x, n.p ORDER BY n.p LIMIT {page}"),
    };
    let query = format!("MATCH (n:D{props}){test} RETURN {back}");
    match rng.below(8) {
        0 => format!("{z}OPTIONAL {query}"),
        1 if !z.is_empty() && !back.contains("n.p,") && !back.contains(", n.") => {
            let inner = format!("MATCH (n:D{props}){test}");
            format!("{z}RETURN COUNT {{ {inner} RETURN n }}")
        }
        _ => format!("{z}{query}"),
    }
}

/// Whether a query fails is part of its answer: it depends on no node the reader cannot see, nor
/// on how many there are. The numbers are those at which another way to read takes over: the first
/// rows from an index, a wide range left to a scan, and several threads.
#[test]
fn hidden_nodes_do_not_decide_whether_an_expression_fails() {
    let seed = number("PROPERTY_ACL_SEED", 1);
    let policy = ReadVisibility {
        principals: vec!["u".into()],
        table_scope: Some(TableScope {
            names: vec![TABLES[0].into()],
            allow: true,
        }),
        ..Default::default()
    };
    let mut wrong = vec![];
    let (mut ran, mut failed) = (0, 0);
    for (nodes, zero, low) in [
        ((3, 17_001), 2, true),
        ((200, 3_000), 3, false),
        ((200, 17_000), 1, true),
        ((200, 60_000), 3, false),
    ] {
        let what = ((zero + seed - 1) % 4, low != seed.is_multiple_of(2));
        let seed = seed * 100_000 + nodes.1 as u64;
        let began = std::time::Instant::now();
        let (_full_dir, full) = crowd(&mut Rng(seed), nodes, what, true);
        let (_never_dir, never) = crowd(&mut Rng(seed), nodes, what, false);
        eprintln!("{nodes:?} loaded {:?}", began.elapsed());
        let mut rng = Rng(seed);
        for _ in 0..number("PROPERTY_ACL_FAILING", 300) {
            let query = failing(&mut rng);
            let ask = |db: &Database| {
                let mut rows = answer(db, &policy, &query, How::Rows)?;
                if !query.contains("ORDER BY") {
                    rows.sort();
                }
                Ok::<_, String>(rows)
            };
            let (got, want) = (ask(&full), ask(&never));
            ran += 1;
            failed += usize::from(want.is_err());
            if got != want {
                let short = |a: &Result<Vec<String>, String>| {
                    format!("{a:?}").chars().take(120).collect::<String>()
                };
                wrong.push(format!(
                    "{nodes:?}: {query}\n    {} for {}",
                    short(&got),
                    short(&want)
                ));
            }
        }
    }
    eprintln!("{ran} queries, {failed} fail, {} differ", wrong.len());
    assert!(
        failed * 5 > ran && failed * 5 < ran * 4,
        "{failed} of {ran}"
    );
    assert!(wrong.is_empty(), "{}\n{}", wrong.len(), wrong.join("\n"));
}

/// Enough nodes for parallel scans and for verdicts judged a page at a time.
#[test]
#[ignore = "50,000 nodes twice: minutes in a debug build"]
fn a_large_graph_answers_alike_in_parallel() {
    for seed in 1..=number("PROPERTY_ACL_LARGE", 2) {
        eprintln!("{:?}", compare(1_000_000 + seed, 78_000));
    }
}
