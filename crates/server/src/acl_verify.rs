//! `brainwire acl verify`: is a restricted login answered as if what it may not see had never
//! been there? (docs/node-acl.md, "The property, and where it ends")
//!
//! Two checkpoints of the graph are made beside it, with hard links. One stays whole. From the
//! other [`judge`], which shares no code with the engine's own judge, deletes what is hidden.
//! Each query is asked three ways: the whole copy as the login, the reduced copy as a reader of
//! all that is left (these two have to agree), and the whole copy as that same reader: when that
//! answer differs too, the query depends on what is hidden, and would notice a missing check.
use std::collections::BTreeMap;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::time::Duration;

use brainwire_core::acl::ReadVisibility;
use brainwire_core::ids::{NodeId, TypeId};
use brainwire_core::schema::{Catalog, Column};
use brainwire_core::value::Value;
use brainwire_core::{codec::Row, threads};
use brainwire_cypher::ast::{Clause, Expr, Query, SubqueryKind};
use brainwire_cypher::exec::hybrid::query_exprs;
use brainwire_cypher::lexer::statements;
use brainwire_cypher::{
    explain_prefix, only_reads, ExecError, ExecutionLimits, Out, QueryAccess, QueryTransaction,
    RunOutput,
};
use brainwire_store::db::Database;
use brainwire_store::graph::{self, GraphError};
use brainwire_store::txn::{Cf, Txn};
use serde_json::json;
use sha2::{Digest, Sha256};

use crate::config::Config;
use crate::databases::{resources, Databases};

mod judge;
#[cfg(test)]
mod tests;

use judge::{Acl, Judge, Tables};

pub(crate) const DIFFERENT: i32 = 3;
pub(crate) const NOTHING_TESTED: i32 = 4;

pub fn run(
    name: &str,
    login: &str,
    visibility: Option<&Path>,
    queries: Option<&Path>,
    json: bool,
    config: Option<&Path>,
) -> Result<i32, String> {
    let config = crate::config::load_here(config, None)?.config;
    let report = verify(&config, name, login, visibility, queries, None)?;
    let text = if json {
        format!("{:#}\n", report.json())
    } else {
        report.text()
    };
    std::io::stdout()
        .lock()
        .write_all(text.as_bytes())
        .map_err(|e| format!("output: {e}"))?;
    Ok(report.code())
}

/// `instead`: a policy for the engine other than the login's, for the test that a wrong one is
/// noticed.
fn verify(
    config: &Config,
    name: &str,
    login: &str,
    visibility: Option<&Path>,
    queries: Option<&Path>,
    instead: Option<ReadVisibility>,
) -> Result<Report, String> {
    brainwire_cypher::limit_query_text(
        usize::try_from(config.server.max_query_text.0).unwrap_or(usize::MAX),
    );
    let data_dir = &config.server.data_dir;
    if brainwire_virtual::catalog::exists(data_dir, name)
        || brainwire_virtual::hybrid::load(data_dir, name).map_or(true, |found| found.is_some())
    {
        return Err(format!(
            "{name:?} is a virtual or a hybrid graph; acl verify tests stored graphs only, \
             because it cannot take rows away from a live table"
        ));
    }
    let (policy, judge) = reader(config, name, login, visibility)?;
    let policy = instead.unwrap_or(policy);
    let asked = queries.map(read_questions).transpose()?;

    // Open until the end: its lock keeps a server, and another run, away from the work directory.
    let source = Databases::open_existing(config, name)?;
    let work = Work::new(data_dir.join(format!(".acl-verify-{name}")))?;
    let store = |e: brainwire_store::db::StoreError| format!("cannot copy {name}: {e}");
    let (whole, left) = (work.0.join("whole"), work.0.join("left"));
    let commit = source.checkpoint_with_sequence(&whole).map_err(store)?;
    source.checkpoint(&left).map_err(store)?;
    let resources = resources(config)?;
    let open = |path: &Path| {
        let db = Database::open_existing(path, &resources).map_err(store)?;
        db.build_pending_indexes()
            .map_err(|e| format!("cannot build an index: {e}"))?;
        Ok::<_, String>(db)
    };
    let whole = open(&whole)?;
    let catalog = whole.catalog().map_err(store)?;
    let catalog = catalog.ok_or_else(|| format!("{name} is empty"))?;
    let stats = whole.stats().map_err(store)?;
    let left = open(&left)?;
    // The ids a restricted reader is shown depend on it.
    left.set_id_key(whole.id_key());
    let hidden = Reducer::new(&left, &catalog, &judge)
        .reduce()
        .map_err(|e| format!("cannot delete what is hidden from the copy: {e}"))?;

    let questions = match asked {
        Some(asked) => asked,
        None => made_from(&catalog, &hidden, &judge),
    };
    // Who may see all there is, and yet is shown ids and refused writes as a restricted reader
    // is. Nothing denies a principal nobody else ever heard of.
    let everything = ReadVisibility {
        allow_all: true,
        principals: vec![uuid::Uuid::new_v4().to_string()],
        ..Default::default()
    };
    let limits = ExecutionLimits {
        timeout: Some(Duration::from_millis(config.server.query_timeout_ms)),
        memory_bytes: usize::try_from(config.memory.query.0)
            .map_err(|_| "memory.query exceeds platform address size")?,
    };
    let test = Test {
        whole: &whole,
        left: &left,
        reader: &policy,
        everything: &everything,
        limits,
        // Above this many rows a statement may be split between threads.
        threads: stats.nodes.max(stats.edges) >= 256,
    };
    let results = questions
        .into_iter()
        .map(|question| test.ask(question))
        .collect();
    let digest = Sha256::digest(serde_json::to_vec(&policy).map_err(|e| e.to_string())?);
    Ok(Report {
        graph: name.into(),
        login: login.into(),
        policy: digest.iter().map(|b| format!("{b:02x}")).collect(),
        commit,
        nodes: (stats.nodes, hidden.nodes),
        edges: (stats.edges, hidden.edges),
        properties: hidden.properties,
        results,
    })
}

/// The policy of `login` as the server resolves it, and the same one for [`Judge`]. For a
/// `visibility_delegate` it is the one in the file `visibility`, as a transaction would send it.
fn reader(
    config: &Config,
    graph: &str,
    login: &str,
    visibility: Option<&Path>,
) -> Result<(ReadVisibility, Judge), String> {
    let path = config.server.auth_file.as_deref();
    let path = path.ok_or("server.auth_file is not set: there is no login to test")?;
    let file = crate::credentials::read_file(path, "authentication policy")?;
    let raw: serde_json::Value =
        serde_json::from_slice(&file.concat()).map_err(|_| "invalid authentication policy file")?;
    let principal = crate::credentials::parse_policy(file)?
        .principal(login)
        .filter(|principal| principal.access(graph).is_some())
        .ok_or_else(|| format!("the policy file has no login {login:?} that reads {graph:?}"))?;
    let sent = match (principal.visibility_delegate, visibility) {
        (true, Some(path)) => Some(sent_visibility(path)?),
        (true, None) => {
            return Err(format!(
                "{login:?} sends the visibility of its caller with each transaction, so the \
                 policy file does not say what it reads: give one caller's with --visibility"
            ))
        }
        (false, Some(_)) => {
            return Err(format!(
                "{login:?} may not send a visibility: it reads under its own, so --visibility \
                 would test what the server refuses"
            ))
        }
        (false, None) => None,
    };
    let unrestricted = || format!("{login:?} reads everything: there is nothing to test");
    let (policy, raw) = match sent {
        Some(sent) => sent,
        None => (
            principal.node_visibility.ok_or_else(unrestricted)?,
            raw["principals"]
                .as_array()
                .and_then(|all| all.iter().find(|p| p["id"] == login))
                .map(|p| p["node_visibility"].clone())
                .ok_or("invalid authentication policy file")?,
        ),
    };
    let judge = Judge::new(raw)?;
    if judge.reads_everything() {
        return Err(unrestricted());
    }
    Ok((policy, judge))
}

/// What a delegate would send as `tx_metadata.brainwire_visibility`, checked as the server does.
fn sent_visibility(path: &Path) -> Result<(ReadVisibility, serde_json::Value), String> {
    let error = |e: &dyn std::fmt::Display| format!("visibility {}: {e}", path.display());
    let text = std::fs::read(path).map_err(|e| error(&e))?;
    let policy: ReadVisibility = serde_json::from_slice(&text).map_err(|e| error(&e))?;
    policy.validate().map_err(|e| error(&e))?;
    let raw = serde_json::from_slice(&text).map_err(|e| error(&e))?;
    Ok((policy, raw))
}

/// The directory of the copies, gone when this is dropped.
struct Work(PathBuf);

impl Work {
    fn new(path: PathBuf) -> Result<Self, String> {
        let error = |e| format!("cannot make the work directory {}: {e}", path.display());
        // Left by a run that was killed; nobody else has the graph open.
        if path.exists() {
            std::fs::remove_dir_all(&path).map_err(error)?;
        }
        let mut dir = std::fs::DirBuilder::new();
        #[cfg(unix)]
        std::os::unix::fs::DirBuilderExt::mode(&mut dir, 0o700);
        dir.create(&path).map_err(error)?;
        Ok(Self(path))
    }
}

impl Drop for Work {
    fn drop(&mut self) {
        if let Err(e) = std::fs::remove_dir_all(&self.0) {
            eprintln!("warning: remove {} by hand: {e}", self.0.display());
        }
    }
}

/// One bit for each node id of a label: 125 KB for a million nodes.
#[derive(Default)]
struct Bits(BTreeMap<TypeId, Vec<u64>>);

impl Bits {
    fn set(&mut self, id: NodeId) {
        let words = self.0.entry(id.type_id()).or_default();
        let at = (id.seq() / 64) as usize;
        if words.len() <= at {
            words.resize(at + 1, 0);
        }
        words[at] |= 1 << (id.seq() % 64);
    }

    fn has(&self, id: NodeId) -> bool {
        let word = |words: &Vec<u64>| words.get((id.seq() / 64) as usize).copied();
        self.0.get(&id.type_id()).and_then(word).unwrap_or(0) & (1 << (id.seq() % 64)) != 0
    }
}

/// What was deleted, and some of it to ask for.
#[derive(Default)]
struct Hidden {
    nodes: u64,
    edges: u64,
    properties: u64,
    /// The first hidden node of each label: its key and its properties.
    samples: BTreeMap<TypeId, (String, BTreeMap<String, Value>)>,
    /// Two visible nodes that something hidden joins: their labels and keys.
    apart: Option<[(String, String); 2]>,
}

/// Writes in transactions of bounded size.
struct Writer<'db> {
    db: &'db Database,
    txn: Option<Txn<'db>>,
}

impl<'db> Writer<'db> {
    const BYTES: usize = 16 << 20;

    fn write(
        &mut self,
        change: impl FnOnce(&mut Txn<'db>) -> Result<(), GraphError>,
    ) -> Result<(), GraphError> {
        let txn = self.txn.get_or_insert_with(|| self.db.begin());
        change(txn)?;
        if txn.estimated_memory_bytes() > Self::BYTES {
            self.flush()?;
        }
        Ok(())
    }

    fn flush(&mut self) -> Result<(), GraphError> {
        if let Some(txn) = self.txn.take() {
            txn.commit()?;
        }
        Ok(())
    }
}

/// Property `name` of a stored row: a declared one is a column, or beside them if it was
/// written before it was declared.
fn property<'r>(row: &'r Row, columns: &[Column], name: &str) -> Option<&'r Value> {
    let column = columns.iter().find(|c| c.name == name);
    column
        .and_then(|c| row.columns.get(&c.id))
        .or_else(|| row.extra.get(name))
        .filter(|value| !matches!(value, Value::Null))
}

struct Reducer<'a> {
    db: &'a Database,
    catalog: &'a Catalog,
    judge: &'a Judge,
    gone: Bits,
    hidden: Hidden,
}

impl<'a> Reducer<'a> {
    fn new(db: &'a Database, catalog: &'a Catalog, judge: &'a Judge) -> Self {
        Self {
            db,
            catalog,
            judge,
            gone: Bits::default(),
            hidden: Hidden::default(),
        }
    }

    /// Deletes what is hidden. The relationships go before the nodes, so that a node with
    /// millions of them does not make one transaction of that size.
    fn reduce(mut self) -> Result<Hidden, GraphError> {
        self.nodes()?;
        self.edges()?;
        let mut writer = self.writer();
        for (ty, words) in &self.gone.0 {
            for (at, word) in words.iter().enumerate() {
                for bit in (0..64).filter(|bit| word & (1 << bit) != 0) {
                    let id = NodeId::new(0, *ty, at as u64 * 64 + bit)?;
                    writer.write(|txn| graph::detach_delete(txn, id))?;
                }
            }
        }
        writer.flush()?;
        Ok(self.hidden)
    }

    fn writer(&self) -> Writer<'a> {
        Writer {
            db: self.db,
            txn: None,
        }
    }

    /// The hidden ones among the properties the policy has a rule for, each set to null.
    fn hidden_properties(
        &self,
        row: &Row,
        columns: &[Column],
        tables: &Tables,
    ) -> BTreeMap<String, Value> {
        let value = |name: &str| property(row, columns, name);
        self.judge
            .ruled()
            .filter(|name| value(name).is_some() && self.judge.hides(name, tables, value))
            .map(|name| (name.to_owned(), Value::Null))
            .collect()
    }

    fn nodes(&mut self) -> Result<(), GraphError> {
        let mut writer = self.writer();
        let all = (NodeId(0), NodeId(u64::MAX));
        graph::visit_nodes_in_range_with_acl::<GraphError>(
            &self.db.begin(),
            all.0,
            all.1,
            |id, bytes, acl| {
                let node =
                    graph::node_from_bytes_with_control::<GraphError>(id, bytes, |_| Ok(()))?;
                let ty = self
                    .catalog
                    .node_types
                    .iter()
                    .find(|t| t.id == id.type_id());
                let columns = ty.map_or(&[][..], |ty| &ty.columns);
                let acl = Acl::read(acl).map_err(GraphError::Catalog)?;
                let document = property(&node.row, columns, "document_id").is_some();
                if !self.judge.sees_node(&acl, document) {
                    self.gone.set(id);
                    self.hidden.nodes += 1;
                    self.hidden.samples.entry(id.type_id()).or_insert_with(|| {
                        let of = |c: &Column| {
                            let value = property(&node.row, columns, &c.name)?;
                            Some((c.name.clone(), value.clone()))
                        };
                        (node.entity_id, columns.iter().filter_map(of).collect())
                    });
                    return Ok(());
                }
                let gone = self.hidden_properties(&node.row, columns, &acl.tables());
                if gone.is_empty() {
                    return Ok(());
                }
                self.hidden.properties += gone.len() as u64;
                writer.write(|txn| graph::update_node(txn, self.catalog, id, &gone))
            },
        )?;
        writer.flush()
    }

    fn edges(&mut self) -> Result<(), GraphError> {
        let mut writer = self.writer();
        // A visible neighbour of some hidden nodes, until one of them has two.
        let mut beside: BTreeMap<NodeId, NodeId> = BTreeMap::new();
        let mut apart: Option<(NodeId, NodeId)> = None;
        let snapshot = self.db.begin();
        graph::visit_edges_in_range::<GraphError>(
            &snapshot,
            Cf::Out,
            NodeId(0),
            NodeId(u64::MAX),
            &[],
            |from, edge, bytes| {
                let ty = self
                    .catalog
                    .edge_types
                    .iter()
                    .find(|t| t.id == edge.edge_type)
                    .ok_or_else(|| GraphError::Catalog("a relationship has no type".into()))?;
                let ends = (self.gone.has(from), self.gone.has(edge.other));
                let row = graph::decode_edge_row_with_control::<GraphError>(bytes, |_| Ok(()))?;
                let tables = Tables::declared(property(&row, &ty.columns, "acl_sources"));
                if ends == (false, false) && self.judge.sees_edge(tables.as_ref()) {
                    let tables = tables.unwrap_or_else(Tables::unknown);
                    let gone = self.hidden_properties(&row, &ty.columns, &tables);
                    if gone.is_empty() {
                        return Ok(());
                    }
                    self.hidden.properties += gone.len() as u64;
                    return writer.write(|txn| {
                        let (to, id) = (edge.other, edge.id);
                        graph::update_edge_with_id(txn, self.catalog, from, &ty.name, to, id, &gone)
                    });
                }
                if apart.is_none() {
                    let pair = match ends {
                        (false, false) => Some((from, edge.other)),
                        (true, true) => None,
                        (hidden, _) => {
                            let (gone, seen) = match hidden {
                                true => (from, edge.other),
                                false => (edge.other, from),
                            };
                            let known = beside.len() < 1000;
                            let first = known.then(|| *beside.entry(gone).or_insert(seen));
                            first.or(beside.get(&gone).copied()).map(|n| (n, seen))
                        }
                    };
                    apart = pair.filter(|(a, b)| a != b);
                }
                self.hidden.edges += 1;
                writer.write(|txn| {
                    graph::delete_edge(txn, from, edge.edge_type, edge.other, edge.id).map(|_| ())
                })
            },
        )?;
        writer.flush()?;
        if let Some((a, b)) = apart {
            let named = |id: NodeId| {
                let node = graph::get_node(&snapshot, id)?.ok_or(GraphError::NodeNotFound(id))?;
                let ty = self
                    .catalog
                    .node_types
                    .iter()
                    .find(|t| t.id == id.type_id());
                let label = ty.map(|t| t.label.clone()).unwrap_or_default();
                Ok::<_, GraphError>((label, node.entity_id))
            };
            self.hidden.apart = Some([named(a)?, named(b)?]);
        }
        Ok(())
    }
}

struct Question {
    /// What is printed: never a value of the graph.
    name: String,
    text: String,
    params: BTreeMap<String, Value>,
}

fn read_questions(path: &Path) -> Result<Vec<Question>, String> {
    let text = std::fs::read_to_string(path)
        .map_err(|e| format!("cannot read {}: {e}", path.display()))?;
    let statements = statements(&text).map_err(|e| format!("{}: {e}", path.display()))?;
    let mut questions = vec![];
    for text in statements {
        let number = questions.len() + 1;
        let error = |why: String| format!("query {number}: {why}");
        let query = brainwire_cypher::parse(explain_prefix(text).unwrap_or(text))
            .map_err(|e| error(e.to_string()))?;
        if !only_reads(&query) {
            return Err(error(
                "it writes; acl verify asks only queries that read".into(),
            ));
        }
        if every(&query).1.iter().any(|e| matches!(e, Expr::Param(_))) {
            return Err(error("write its parameters as values".into()));
        }
        let line = text.split_whitespace().collect::<Vec<_>>().join(" ");
        questions.push(Question {
            name: format!("{number}: {line}"),
            text: text.to_owned(),
            params: BTreeMap::new(),
        });
    }
    if questions.is_empty() {
        return Err(format!("{} has no query", path.display()));
    }
    Ok(questions)
}

/// Every query in `query`, itself and those inside its expressions, and every expression.
fn every(query: &Query) -> (Vec<&Query>, Vec<&Expr>) {
    let (mut queries, mut exprs) = (vec![query], vec![]);
    let mut open = query_exprs(query);
    while let Some(expr) = open.pop() {
        exprs.push(expr);
        open.extend(expr.children());
        match expr {
            Expr::Subquery { query, .. } => {
                queries.push(query);
                open.extend(query_exprs(query));
            }
            Expr::Exists(pattern, _) => open.extend(pattern.props().into_iter().map(|(_, e)| e)),
            _ => {}
        }
    }
    (queries, exprs)
}

/// Labels and relationship types asked about, and properties of each. More say little more.
const NAMES: usize = 20;
const PROPERTIES: usize = 4;

/// Questions about the names of the schema, most of which hidden data would answer otherwise.
fn made_from(catalog: &Catalog, hidden: &Hidden, judge: &Judge) -> Vec<Question> {
    let mut all = vec![];
    let quoted = |name: &str| format!("`{}`", name.replace('`', "``"));
    let mut ask = |name: String, text: String, params: &[(&str, Value)]| {
        let params = params.iter().map(|(k, v)| (k.to_string(), v.clone()));
        all.push(Question {
            name,
            text,
            params: params.collect(),
        });
    };
    // The properties with a rule first.
    let asked = |columns: &[Column]| {
        let shown = |name: &&str| !name.to_ascii_lowercase().starts_with("acl_");
        let ruled = judge.ruled().collect::<Vec<_>>();
        let mut names: Vec<_> = columns
            .iter()
            .map(|c| c.name.as_str())
            .filter(shown)
            .collect();
        names.sort_by_key(|name| !ruled.contains(name));
        names.truncate(PROPERTIES);
        names.into_iter().map(str::to_owned).collect::<Vec<_>>()
    };
    let text = |text: &str| Value::Str(text.into());
    ask(
        "count of all nodes".into(),
        "MATCH (n) RETURN count(n)".into(),
        &[],
    );
    // Labels with something hidden first.
    let mut labels: Vec<_> = catalog.node_types.iter().collect();
    labels.sort_by_key(|ty| !hidden.samples.contains_key(&ty.id));
    for ty in labels.into_iter().take(NAMES) {
        let (label, l) = (&ty.label, quoted(&ty.label));
        ask(
            format!("count of {label}"),
            format!("MATCH (n:{l}) RETURN count(n)"),
            &[],
        );
        ask(
            format!("first 100 {label} by key"),
            format!("MATCH (n:{l}) RETURN n ORDER BY n.entity_id LIMIT 100"),
            &[],
        );
        for name in asked(&ty.columns) {
            let p = format!("n.{}", quoted(&name));
            ask(
                format!("aggregates of {label}.{name}"),
                format!("MATCH (n:{l}) RETURN count({p}), count(DISTINCT {p}), min({p}), max({p})"),
                &[],
            );
        }
        ask(
            format!("{label} without a neighbour"),
            format!("MATCH (n:{l}) WHERE NOT (n)--() RETURN count(n)"),
            &[],
        );
        let missing = text("brainwire-acl-verify: no such key");
        let find = format!("MATCH (n:{l} {{entity_id: $key}}) RETURN n");
        ask(
            format!("{label} by a key that does not exist"),
            find.clone(),
            &[("key", missing)],
        );
        let Some((key, properties)) = hidden.samples.get(&ty.id) else {
            continue;
        };
        let key = [("key", text(key))];
        ask(format!("{label} by a hidden key"), find, &key);
        ask(
            format!("an expression that fails for one hidden {label}"),
            format!("MATCH (n:{l}) RETURN sum(1 / CASE WHEN n.entity_id = $key THEN 0 ELSE 1 END)"),
            &key,
        );
        for index in &ty.fulltext {
            let word = |field: &String| match properties.get(field)? {
                Value::Str(value) => value
                    .split(|c: char| !c.is_alphanumeric())
                    .max_by_key(|w| w.len()),
                _ => None,
            };
            let Some(word) = index.fields.iter().find_map(word).filter(|w| !w.is_empty()) else {
                continue;
            };
            ask(
                format!(
                    "full-text search in {} for a word of a hidden {label}",
                    index.name
                ),
                "CALL db.index.fulltext.queryNodes($index, $word) YIELD node, score \
                 RETURN node.entity_id, score ORDER BY score DESC, node.entity_id LIMIT 100"
                    .into(),
                &[("index", text(&index.name)), ("word", text(word))],
            );
        }
        for index in &ty.vector {
            let Some(vector @ Value::List(_)) = properties.get(&index.property) else {
                continue;
            };
            ask(
                format!("vector search in {} for a hidden {label}", index.name),
                "CALL db.index.vector.queryNodes($index, 10, $vector) YIELD node, score \
                 RETURN node.entity_id, score ORDER BY score DESC, node.entity_id"
                    .into(),
                &[("index", text(&index.name)), ("vector", vector.clone())],
            );
        }
    }
    for ty in catalog.edge_types.iter().take(NAMES) {
        let (name, t) = (&ty.name, quoted(&ty.name));
        ask(
            format!("count of {name}"),
            format!("MATCH ()-[r:{t}]->() RETURN count(r)"),
            &[],
        );
        ask(
            format!("first 100 {name} by keys"),
            format!(
                "MATCH (a)-[r:{t}]->(b) RETURN a.entity_id, r, b.entity_id \
                 ORDER BY a.entity_id, b.entity_id, id(r) LIMIT 100"
            ),
            &[],
        );
        ask(
            format!("100 highest degrees of {name}"),
            format!(
                "MATCH (a)-[r:{t}]->() RETURN a.entity_id, count(r) AS degree \
                 ORDER BY degree DESC, a.entity_id LIMIT 100"
            ),
            &[],
        );
        for property in asked(&ty.columns) {
            let p = format!("r.{}", quoted(&property));
            ask(
                format!("aggregates of {name}.{property}"),
                format!("MATCH ()-[r:{t}]->() RETURN count({p}), count(DISTINCT {p}), min({p}), max({p})"),
                &[],
            );
        }
    }
    if let Some([(la, a), (lb, b)]) = &hidden.apart {
        let (la, lb) = (quoted(la), quoted(lb));
        let keys = [("a", text(a)), ("b", text(b))];
        ask(
            "nodes within 2 hops of one beside something hidden".into(),
            format!(
                "MATCH (a:{la} {{entity_id: $a}})-[*1..2]-(n) RETURN count(DISTINCT n), count(*)"
            ),
            &keys[..1],
        );
        ask(
            "shortest path between two nodes that something hidden joins".into(),
            format!(
                "MATCH (a:{la} {{entity_id: $a}}), (b:{lb} {{entity_id: $b}}) \
                 MATCH p = shortestPath((a)-[*1..3]-(b)) RETURN length(p)"
            ),
            &keys,
        );
    }
    all
}

/// A row as two digests: as it is, and with its computed floats rounded.
type RowDigest = [[u8; 16]; 2];

enum Answer {
    Rows(Vec<RowDigest>),
    Failed(String),
    /// Out of time or of memory.
    Stopped,
}

fn digest(row: &[Out]) -> RowDigest {
    let hash = |text: &str| {
        let digest = Sha256::digest(text.as_bytes());
        *digest.first_chunk().expect("32 bytes")
    };
    let text = format!("{row:?}");
    let exact = hash(&text);
    if !text.contains("Float(") {
        return [exact; 2];
    }
    let row: Vec<Out> = row.iter().map(rounded).collect();
    [exact, hash(&format!("{row:?}"))]
}

fn rounded(out: &Out) -> Out {
    fn value(v: &Value) -> Value {
        match v {
            Value::Float(f) => Value::Float(format!("{f:.9e}").parse().unwrap_or(*f)),
            Value::List(items) => Value::List(items.iter().map(value).collect()),
            Value::Map(items) => {
                Value::Map(items.iter().map(|(k, v)| (k.clone(), value(v))).collect())
            }
            other => other.clone(),
        }
    }
    match out {
        Out::Value(v) => Out::Value(value(v)),
        Out::List(items) => Out::List(items.iter().map(rounded).collect()),
        Out::Map(items) => Out::Map(items.iter().map(|(k, v)| (k.clone(), rounded(v))).collect()),
        stored => stored.clone(),
    }
}

#[derive(Debug, Clone, PartialEq)]
enum Verdict {
    Same,
    Different(String),
    /// And why.
    Open(&'static str),
}

struct Asked {
    name: String,
    verdict: Verdict,
    /// Hidden data changes the answer.
    sensitive: bool,
}

struct Test<'a> {
    whole: &'a Database,
    left: &'a Database,
    reader: &'a ReadVisibility,
    everything: &'a ReadVisibility,
    limits: ExecutionLimits,
    threads: bool,
}

impl Test<'_> {
    fn ask(&self, question: Question) -> Asked {
        let Question { name, text, params } = question;
        let run = |db, policy, text: &str| answer(db, policy, text, &params, self.limits);
        let (explains, body) = match explain_prefix(&text) {
            Some(body) => (true, body),
            None => (false, &text[..]),
        };
        let query = brainwire_cypher::parse(body).ok();
        let ordered = query.as_ref().is_some_and(|query| {
            query.unions.is_empty()
                && matches!(query.clauses.last(), Some(Clause::Return(p)) if !p.order.is_empty())
        });
        let stops_early = query.as_ref().is_some_and(|query| {
            every(query).1.iter().any(|e| {
                matches!(e, Expr::Exists(..))
                    || matches!(
                        e,
                        Expr::Subquery {
                            kind: SubqueryKind::Exists,
                            ..
                        }
                    )
            })
        });
        let compare = |a: &Answer, b: &Answer| compare(a, b, ordered, stops_early, self.threads);

        let plan = format!("EXPLAIN {body}");
        let plans = compare(
            &run(self.whole, self.reader, &plan),
            &run(self.left, self.everything, &plan),
        );
        let done = |verdict, sensitive| Asked {
            name: name.clone(),
            verdict,
            sensitive,
        };
        if let Verdict::Different(_) = plans {
            return done(
                Verdict::Different("the plan (EXPLAIN) differs".into()),
                false,
            );
        }
        if explains {
            return done(plans, false);
        }
        if let Some(why) = query.as_ref().and_then(undefined) {
            return done(Verdict::Open(why), false);
        }
        let want = run(self.left, self.everything, &text);
        let mut verdict = compare(&run(self.whole, self.reader, &text), &want);
        if matches!(verdict, Verdict::Different(_)) {
            // The clock, or a random choice: then the same question does not agree with itself.
            let again = run(self.left, self.everything, &text);
            if compare(&again, &want) != Verdict::Same {
                verdict = Verdict::Open("its answer changes from one run to the next");
            }
        }
        let sensitive = verdict == Verdict::Same
            && matches!(
                compare(&run(self.whole, self.everything, &text), &want),
                Verdict::Different(_)
            );
        done(verdict, sensitive)
    }
}

/// Why the answer of `query` is not defined by what its reader may see, if it is not: the limits
/// docs/node-acl.md lists.
fn undefined(query: &Query) -> Option<&'static str> {
    let (queries, exprs) = every(query);
    for clause in queries.iter().flat_map(|query| query.deep_clauses()) {
        match clause {
            Clause::With(p) | Clause::Return(p)
                if p.order.is_empty() && (p.limit.is_some() || p.skip.is_some()) =>
            {
                return Some("LIMIT or SKIP without ORDER BY: which rows it keeps is not defined");
            }
            Clause::Call { name, .. }
                if name.starts_with("dbms.")
                    || name.starts_with("db.meta.")
                    || matches!(
                        &name[..],
                        "db.labels"
                            | "db.relationshipTypes"
                            | "db.propertyKeys"
                            | "db.schema"
                            | "db.indexes"
                            | "db.showIndexes"
                            | "db.constraints"
                            | "db.showConstraints"
                            | "db.commitState"
                    ) =>
            {
                return Some("it describes the server or the schema, whose names are not hidden");
            }
            _ => {}
        }
    }
    let random =
        |e: &&Expr| matches!(e, Expr::Call { name, .. } if name == "rand" || name == "randomuuid");
    let random = exprs.iter().any(random);
    random.then_some("its answer changes from one run to the next")
}

fn answer(
    db: &Database,
    policy: &ReadVisibility,
    text: &str,
    params: &BTreeMap<String, Value>,
    limits: ExecutionLimits,
) -> Answer {
    let access = QueryAccess {
        write: false,
        instance_admin: false,
    };
    let run = || -> Result<Vec<RowDigest>, ExecError> {
        let mut tx = QueryTransaction::begin_with_limits(db, limits)?
            .read_only()
            .with_read_visibility(policy.clone())?;
        let mut rows = vec![];
        match tx.run_streaming_with_access(text, params, access)? {
            RunOutput::Ready(out) => rows.extend(out.rows.iter().map(|row| digest(row))),
            RunOutput::Stream(mut stream) => {
                while stream.remaining() > 0 {
                    let page = tx.fetch(&mut stream, 1000)?;
                    rows.extend(page.iter().map(|row| digest(row)));
                }
            }
        }
        Ok(rows)
    };
    match run() {
        Ok(rows) => Answer::Rows(rows),
        Err(
            ExecError::TimedOut
            | ExecError::Spill(_)
            | ExecError::MemoryLimit { .. }
            | ExecError::MemoryPoolExhausted { .. }
            | ExecError::ProcessMemoryLimit { .. },
        ) => Answer::Stopped,
        Err(e) => match e.to_string() {
            text if text.contains(threads::NO_THREADS) => Answer::Stopped,
            text => Answer::Failed(text),
        },
    }
}

/// `stops_early`: the query holds an `EXISTS`. `threads`: several may have shared a scan.
fn compare(a: &Answer, b: &Answer, ordered: bool, stops_early: bool, threads: bool) -> Verdict {
    let (a, b) = match (a, b) {
        (Answer::Stopped, _) | (_, Answer::Stopped) => {
            return Verdict::Open("it reached server.query_timeout_ms or memory.query")
        }
        (Answer::Failed(a), Answer::Failed(b)) => {
            let unquoted = |e: &str| e.split('"').step_by(2).collect::<String>();
            return if a == b {
                Verdict::Same
            } else if threads && unquoted(a) == unquoted(b) {
                Verdict::Open("both fail; which failing row threads meet first is not defined")
            } else {
                Verdict::Different("both fail, with different errors".into())
            };
        }
        (Answer::Rows(a), Answer::Rows(b)) => (a, b),
        _ if stops_early => {
            return Verdict::Open("one fails, and which rows an EXISTS reads is not defined")
        }
        (Answer::Failed(_), _) => return Verdict::Different("only the login gets an error".into()),
        (_, Answer::Failed(_)) => {
            return Verdict::Different("only the graph without hidden data gives an error".into())
        }
    };
    if ordered && a == b {
        return Verdict::Same;
    }
    // The rows of each side the other lacks.
    let lacking = |as_shown: usize| {
        let mut counts: BTreeMap<[u8; 16], i64> = BTreeMap::new();
        a.iter()
            .for_each(|row| *counts.entry(row[as_shown]).or_default() += 1);
        b.iter()
            .for_each(|row| *counts.entry(row[as_shown]).or_default() -= 1);
        let more: i64 = counts.values().filter(|n| **n > 0).sum();
        let less: i64 = counts.values().filter(|n| **n < 0).sum();
        (more, -less)
    };
    match lacking(0) {
        (0, 0) if ordered => Verdict::Different("the same rows in another order".into()),
        (0, 0) => Verdict::Same,
        _ if threads && lacking(1) == (0, 0) => {
            Verdict::Open("the last bits of a float depend on how threads share a scan")
        }
        (more, less) => Verdict::Different(format!(
            "{more} row(s) only the login gets, {less} row(s) it should get and does not"
        )),
    }
}

struct Report {
    graph: String,
    login: String,
    policy: String,
    commit: Option<u64>,
    /// All, and hidden.
    nodes: (u64, u64),
    edges: (u64, u64),
    properties: u64,
    results: Vec<Asked>,
}

const NOT_COVERED: &str = "queries that were not asked; how long an answer takes and the memory \
    it needs; names of labels, types and properties; live tables";

impl Report {
    fn count(&self, test: impl Fn(&Asked) -> bool) -> usize {
        self.results.iter().filter(|r| test(r)).count()
    }

    fn different(&self) -> usize {
        self.count(|r| matches!(r.verdict, Verdict::Different(_)))
    }

    fn code(&self) -> i32 {
        match (self.different(), self.count(|r| r.sensitive)) {
            (0, 0) => NOTHING_TESTED,
            (0, _) => 0,
            _ => DIFFERENT,
        }
    }

    fn conclusion(&self) -> &'static str {
        match self.code() {
            0 => "no difference found by these queries",
            NOTHING_TESTED => {
                "NOTHING WAS TESTED: no query that can be compared depends on what is hidden from \
                 this login, so a missing permission check would not have been noticed"
            }
            _ => "DIFFERENCE FOUND: this login is not answered as if hidden data did not exist",
        }
    }

    fn json(&self) -> serde_json::Value {
        let results = self.results.iter().map(|r| {
            let (verdict, why) = match &r.verdict {
                Verdict::Same => ("same", None),
                Verdict::Different(why) => ("different", Some(&why[..])),
                Verdict::Open(why) => ("not_comparable", Some(*why)),
            };
            json!({"query": r.name, "result": verdict, "sensitive": r.sensitive, "detail": why})
        });
        json!({
            "database": self.graph,
            "login": self.login,
            "engine_version": env!("CARGO_PKG_VERSION"),
            "commit_sequence": self.commit.map(|n| n.to_string()),
            "policy_sha256": self.policy,
            "nodes": {"all": self.nodes.0, "hidden": self.nodes.1},
            "relationships": {"all": self.edges.0, "hidden": self.edges.1},
            "hidden_properties": self.properties,
            "queries": results.collect::<Vec<_>>(),
            "same": self.count(|r| r.verdict == Verdict::Same),
            "different": self.different(),
            "not_comparable": self.count(|r| matches!(r.verdict, Verdict::Open(_))),
            "sensitive": self.count(|r| r.sensitive),
            "exit_code": self.code(),
            "conclusion": self.conclusion(),
            "not_covered": NOT_COVERED,
        })
    }

    fn text(&self) -> String {
        let mut out = format!(
            "graph {} read as {}\nengine {}, commit {}, policy sha256 {}\n\
             hidden: {} of {} nodes, {} of {} relationships, {} properties of visible ones\n\n",
            self.graph,
            self.login,
            env!("CARGO_PKG_VERSION"),
            self.commit.map_or("unknown".into(), |n| n.to_string()),
            self.policy,
            self.nodes.1,
            self.nodes.0,
            self.edges.1,
            self.edges.0,
            self.properties,
        );
        for r in &self.results {
            let (verdict, why) = match &r.verdict {
                Verdict::Same if r.sensitive => ("same, sensitive", String::new()),
                Verdict::Same => ("same", String::new()),
                Verdict::Different(why) => ("DIFFERENT", format!("\n{:17}{why}", "")),
                Verdict::Open(why) => ("not comparable", format!("\n{:17}{why}", "")),
            };
            out += &format!("{verdict:<17}{}{why}\n", r.name);
        }
        out + &format!(
            "\n{} queries: {} same, {} different, {} not comparable; {} sensitive (hidden data \
             would change the answer)\n{}\nThis is a test, not a proof. Not covered: {NOT_COVERED}.\n",
            self.results.len(),
            self.count(|r| r.verdict == Verdict::Same),
            self.different(),
            self.count(|r| matches!(r.verdict, Verdict::Open(_))),
            self.count(|r| r.sensitive),
            self.conclusion(),
        )
    }
}
