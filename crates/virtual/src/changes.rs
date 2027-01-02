//! `CALL db.changes(from[, to[, limit]])` on a virtual graph over DuckLake: the nodes and
//! relationships added, changed and removed between two snapshots.
//!
//! The answer is the difference between the two graphs the reader can read at those snapshots:
//! each side is the translator's own `MATCH … RETURN` SQL, permissions included, and DuckDB joins
//! the two by key.
// ponytail: compares the tables whole. Narrowing both sides to the keys of the lake's change feed
// was measured and slower (1M rows: 0.9 s against 0.6 s for one snapshot, 1.3 s against 0.55 s
// for 49), as the sides are scanned either way. Worth another look for tables whose join spills.
use crate::discovery;
use crate::duck::{quote, refuse, SourceTxn};
use crate::error::VirtualError;
use crate::graph::Types;
use crate::mapping::{AclColumns, AclField, SnapshotSpec, VirtualMapping};
use crate::sql::render_expr;
use crate::translate::{col, entity_id_sql, translate, OutputColumn, TranslateOptions};
use brainwire_core::acl::ReadVisibility;
use brainwire_core::value::Value;
use brainwire_cypher::ast::{Clause, Expr, Projection, Query, ReturnItem, YieldItem};
use brainwire_cypher::ExternalQueryBudget;
use std::collections::BTreeMap;

const PROCEDURE: &str = "db.changes";
/// The parameter that carries the rows into the rest of the statement: not a name Cypher can write.
pub(crate) const ROWS: &str = "db.changes()";
const FIELDS: [&str; 6] = ["change", "kind", "type", "key", "properties", "total"];
const DEFAULT_LIMIT: u64 = 1_000;
const MAX_LIMIT: u64 = 100_000;
pub(crate) struct Request {
    pub from: SnapshotSpec,
    pub to: SnapshotSpec,
    pub limit: u64,
    /// The statement with the call replaced by `UNWIND $rows`.
    pub query: Query,
}

pub(crate) fn is_changes(c: &Clause) -> bool {
    matches!(c, Clause::Call { name, .. } if name == PROCEDURE)
}

pub(crate) fn parse(
    query: &Query,
    params: &BTreeMap<String, Value>,
) -> Result<Request, VirtualError> {
    let [Clause::Call {
        args,
        yields,
        where_,
        ..
    }, rest @ ..] = query.clauses.as_slice()
    else {
        return Err(refuse("CALL db.changes(...) starts its statement"));
    };
    if !query.unions.is_empty() || !rest.iter().all(discovery::projects) {
        return Err(refuse(
            "after CALL db.changes(...) only YIELD, WHERE, WITH and RETURN may follow",
        ));
    }
    let arg = |i: usize| match args.get(i) {
        None => Ok(Value::Null),
        Some(Expr::Literal(v)) => Ok(v.clone()),
        Some(Expr::Param(p)) => params.get(p).cloned().ok_or_else(|| {
            VirtualError::Procedure(brainwire_cypher::ExecError::ParameterMissing(p.clone()))
        }),
        Some(_) => Err(refuse("db.changes takes literals or parameters")),
    };
    let from = arg(0)?;
    if from == Value::Null || args.len() > 3 {
        return Err(refuse(
            "db.changes(from, to, limit): from is a snapshot version or a date; to and limit are \
             optional",
        ));
    }
    let at = |v: Value| SnapshotSpec::from_value(&v).map_err(refuse);
    let to = match arg(1)? {
        Value::Null => SnapshotSpec::Latest,
        v => at(v)?,
    };
    let limit = match arg(2)? {
        Value::Null => DEFAULT_LIMIT,
        Value::Int(n) if (0..=MAX_LIMIT as i64).contains(&n) => n as u64,
        _ => {
            return Err(refuse(format!(
                "the limit of db.changes is between 0 and {MAX_LIMIT}"
            )))
        }
    };
    let all: Vec<YieldItem> = FIELDS
        .iter()
        .map(|f| YieldItem {
            field: (*f).into(),
            alias: (*f).into(),
        })
        .collect();
    let yields = if yields.is_empty() { &all } else { yields };
    if let Some(y) = yields.iter().find(|y| !FIELDS.contains(&y.field.as_str())) {
        return Err(refuse(format!(
            "db.changes yields {}, not {:?}",
            FIELDS.join(", "),
            y.field
        )));
    }
    let project = |item: &dyn Fn(&YieldItem) -> Expr, where_: Option<Expr>| Projection {
        distinct: false,
        star: false,
        items: yields
            .iter()
            .map(|y| ReturnItem {
                expr: item(y),
                alias: Some(y.alias.clone()),
                text: y.alias.clone(),
            })
            .collect(),
        order: vec![],
        skip: None,
        limit: None,
        where_,
    };
    let row = || Box::new(Expr::Var(ROWS.into()));
    let mut clauses = vec![
        Clause::Unwind {
            expr: Expr::Param(ROWS.into()),
            var: ROWS.into(),
        },
        Clause::With(project(
            &|y| Expr::Prop(row(), y.field.clone()),
            where_.clone(),
        )),
    ];
    if rest.is_empty() {
        clauses.push(Clause::Return(project(
            &|y| Expr::Var(y.alias.clone()),
            None,
        )));
    }
    clauses.extend(rest.iter().cloned());
    Ok(Request {
        from: at(from)?,
        to,
        limit,
        query: Query {
            clauses,
            unions: vec![],
        },
    })
}

/// One table of the lake at a version.
struct At {
    id: i64,
    /// Column ids by name; an id survives a rename.
    columns: BTreeMap<String, i64>,
}

fn at(txn: &mut SourceTxn, table: &str, version: u64) -> Result<Option<At>, VirtualError> {
    let (schema, name) = match table.split('.').collect::<Vec<_>>().as_slice() {
        [t] => ("main".to_string(), t.to_string()),
        [s, t] | [_, s, t] => (s.to_string(), t.to_string()),
        _ => return Ok(None),
    };
    let valid = |t: &str| {
        format!(
            "{t}.begin_snapshot <= {version} AND ({t}.end_snapshot IS NULL OR \
             {t}.end_snapshot > {version})"
        )
    };
    let mut found: Option<At> = None;
    txn.for_each(
        &format!(
            "SELECT t.table_id::BIGINT, c.column_name, c.column_id::BIGINT \
             FROM __ducklake_metadata_lake.ducklake_table t \
             JOIN __ducklake_metadata_lake.ducklake_schema s ON s.schema_id = t.schema_id \
             JOIN __ducklake_metadata_lake.ducklake_column c ON c.table_id = t.table_id \
             WHERE c.parent_column IS NULL AND {} AND {} AND {} \
             AND lower(s.schema_name) = lower({}) AND lower(t.table_name) = lower({})",
            valid("t"),
            valid("s"),
            valid("c"),
            quote(&schema),
            quote(&name)
        ),
        &[],
        &mut |row: Vec<Value>| {
            if let [Value::Int(id), Value::Str(column), Value::Int(cid)] = row.as_slice() {
                found
                    .get_or_insert_with(|| At {
                        id: *id,
                        columns: BTreeMap::new(),
                    })
                    .columns
                    .insert(column.clone(), *cid);
            }
            Ok::<_, VirtualError>(())
        },
    )?;
    Ok(found)
}

/// Whether a table with this id was there at `version`, under any name.
fn existed(txn: &mut SourceTxn, id: i64, version: u64) -> Result<bool, VirtualError> {
    let mut found = false;
    txn.for_each(
        &format!(
            "SELECT 1 FROM __ducklake_metadata_lake.ducklake_table WHERE table_id = {id} \
             AND begin_snapshot <= {version} AND (end_snapshot IS NULL OR end_snapshot > {version})"
        ),
        &[],
        &mut |_: Vec<Value>| {
            found = true;
            Ok::<_, VirtualError>(())
        },
    )?;
    Ok(found)
}

/// The mapping's table `name` as it was at one side: `None` for a table that did not exist.
struct Then<'a> {
    of: &'a str,
    now: &'a At,
    then: &'a At,
}

impl Then<'_> {
    /// What the column was called, if the table had it.
    fn column(&self, name: &str) -> Option<String> {
        if self.now.id != self.then.id {
            return self.then.columns.contains_key(name).then(|| name.into());
        }
        let id = self
            .now
            .columns
            .iter()
            .find(|(c, _)| c.eq_ignore_ascii_case(name))?
            .1;
        self.then
            .columns
            .iter()
            .find_map(|(c, i)| (i == id).then(|| c.clone()))
    }

    fn all(&self, names: &mut [String]) -> Result<(), VirtualError> {
        for n in names {
            *n = self.needed(n)?;
        }
        Ok(())
    }

    fn needed(&self, name: &str) -> Result<String, VirtualError> {
        self.column(name).ok_or_else(|| {
            refuse(format!(
                "\"{}\" had no column for its key, ends or permissions at one of the snapshots",
                self.of
            ))
        })
    }

    /// The mapped properties the table had, key columns under the name they have now.
    fn properties(&self, props: &mut BTreeMap<String, String>, key: &[String]) {
        for k in key {
            props.entry(k.clone()).or_insert_with(|| k.clone());
        }
        *props = std::mem::take(props)
            .into_iter()
            .filter_map(|(n, c)| Some((n, self.column(&c)?)))
            .collect();
    }

    fn acl(&self, acl: &mut AclColumns) -> Result<(), VirtualError> {
        fn list<T>(t: &Then<'_>, f: Option<&mut AclField<T>>) -> Result<(), VirtualError> {
            if let Some(AclField::Column(c)) = f {
                *c = t.needed(c)?;
            }
            Ok(())
        }
        list(self, Some(&mut acl.allow))?;
        list(self, acl.deny.as_mut())?;
        list(self, acl.connector_ids.as_mut())?;
        list(self, acl.source_table.as_mut())?;
        list(self, acl.sources.as_mut())?;
        if let Some(c) = &mut acl.document_id {
            *c = self.needed(c)?;
        }
        Ok(())
    }
}

/// One side of the comparison: the mapping as the tables were at `version`.
struct Side {
    mapping: VirtualMapping,
    options: TranslateOptions,
}

/// SQL giving `k`, `s`, `t` (an edge's ends) and one column per name of `props` for every node
/// or relationship of the pattern the reader can read; `None` when the side has no such table.
fn side_sql(
    side: &Side,
    item: &Item<'_>,
    props: &[String],
) -> Result<Option<String>, VirtualError> {
    let exists = match item.rel {
        false => side.mapping.nodes.iter().any(|n| n.label == item.name),
        true => side.mapping.edges.iter().any(|e| e.rel_type == item.name),
    };
    if !exists {
        return Ok(None);
    }
    let quoted = |s: &str| format!("`{}`", s.replace('`', "``"));
    let text = match item.ends {
        None => format!("MATCH (x:{}) RETURN x", quoted(item.name)),
        Some((s, t)) => format!(
            "MATCH (:{})-[x:{}]->(:{}) RETURN x",
            quoted(s),
            quoted(item.name),
            quoted(t)
        ),
    };
    let parsed = brainwire_cypher::parse(&text)
        .map_err(|e| VirtualError::Mapping(format!("{}: {e}", item.name)))?;
    let t = translate(&parsed, &side.mapping, &BTreeMap::new(), &side.options)
        .map_err(crate::graph::translate_error)?;
    let id = |from: usize, width: usize| {
        render_expr(&entity_id_sql(
            (from..from + width)
                .map(|i| col("x", &format!("c{i}")))
                .collect(),
        ))
    };
    let null = || "NULL::VARCHAR".to_string();
    let (key, ends, names, first) = match t.columns.as_slice() {
        [OutputColumn::Node {
            key_width, props, ..
        }] => (id(0, *key_width), [null(), null()], props, *key_width),
        [OutputColumn::Rel {
            key_width, props, ..
        }] => {
            let e = side.mapping.edge(item.name).expect("the edge matched");
            let (s, t) = (e.source.columns.len(), e.target.columns.len());
            (
                id(0, *key_width),
                [id(*key_width, s), id(key_width + s, t)],
                props,
                key_width + s + t,
            )
        }
        _ => unreachable!("one node or relationship is returned"),
    };
    let values: String = props
        .iter()
        .enumerate()
        .map(|(i, p)| {
            let from = names.iter().position(|n| n == p);
            let value = from.map_or("NULL".into(), |at| format!("x.c{}", first + at));
            format!(", {value} AS p{i}")
        })
        .collect();
    let [s, e] = ends;
    Ok(Some(format!(
        "SELECT {key} AS k, {s} AS s, {e} AS t{values} FROM ({}) AS x",
        inline(&t.sql, &t.binds)
    )))
}

/// `sql` with its text binds (`$1`, `$2`, constant ACL fields: a bare pattern has no other) as
/// literals: both sides sit in one statement.
fn inline(sql: &str, binds: &[Value]) -> String {
    let mut parts = sql.split('$');
    let mut out = parts.next().unwrap_or_default().to_string();
    for part in parts {
        let digits = part.bytes().take_while(u8::is_ascii_digit).count();
        let bind = part[..digits].parse::<usize>().ok();
        match bind.and_then(|n| binds.get(n.checked_sub(1)?)) {
            Some(Value::Str(s)) => out += &quote(s),
            // Left as it was: DuckDB refuses a parameter nobody gives.
            _ => {
                out.push('$');
                out += &part[..digits];
            }
        }
        out += &part[digits..];
    }
    out
}

struct Item<'a> {
    name: &'a str,
    rel: bool,
    table: &'a str,
    ends: Option<(&'a str, &'a str)>,
    /// Exposed properties, sorted.
    props: Vec<String>,
}

/// The rows of `CALL db.changes`: at most `limit`, by kind, type, key and change, each with the
/// number of all the changes there are.
pub(crate) fn rows(
    txn: &mut SourceTxn,
    mapping: &VirtualMapping,
    visibility: Option<&ReadVisibility>,
    r: &Request,
    budget: &ExternalQueryBudget,
) -> Result<Value, VirtualError> {
    let Some(here) = txn.snapshot() else {
        return Err(refuse(
            "db.changes compares two snapshots of a ducklake source: this graph's source keeps \
             none",
        ));
    };
    let latest = txn.latest().unwrap_or(here);
    let from = txn.resolve(r.from)?;
    let to = match r.to {
        SnapshotSpec::Latest => here,
        at => txn.resolve(at)?,
    };
    if to > here {
        return Err(refuse(
            "db.changes cannot look past the snapshot this transaction reads",
        ));
    }
    if from > to {
        return Err(refuse("db.changes(from, to): from is after to"));
    }
    let nodes = mapping.nodes.iter().map(|n| Item {
        name: &n.label,
        rel: false,
        table: &n.table,
        ends: None,
        props: names(&n.properties, &n.key),
    });
    let edges = mapping.edges.iter().map(|e| Item {
        name: &e.rel_type,
        rel: true,
        table: &e.table,
        ends: Some((&e.source.label, &e.target.label)),
        props: names(&e.properties, &e.key),
    });
    let items: Vec<Item<'_>> = nodes.chain(edges).collect();
    let mut tables: BTreeMap<&str, [Option<At>; 3]> = BTreeMap::new();
    for i in &items {
        if !tables.contains_key(i.table) {
            let found = [
                at(txn, i.table, here)?,
                at(txn, i.table, from)?,
                at(txn, i.table, to)?,
            ];
            let [now, sides @ ..] = &found;
            for (s, version) in sides.iter().zip([from, to]) {
                if let Some(id) = now.as_ref().map(|n| n.id) {
                    if s.as_ref().map(|s| s.id) != Some(id) && existed(txn, id, version)? {
                        return Err(refuse(format!(
                            "the table of \"{}\" had another name at one of the snapshots",
                            i.name
                        )));
                    }
                }
            }
            tables.insert(i.table, found);
        }
    }
    let side = |version: u64, which: usize| -> Result<Side, VirtualError> {
        let mut m = mapping.clone();
        let then = |of: &str, table: &str| -> Result<Option<(&At, &At)>, VirtualError> {
            match &tables[table] {
                [None, ..] => Err(refuse(format!("the table of \"{of}\" is not in the lake"))),
                [Some(now), sides @ ..] => Ok(sides[which].as_ref().map(|then| (now, then))),
            }
        };
        let mut nodes = vec![];
        for mut n in std::mem::take(&mut m.nodes) {
            let Some((now, at)) = then(&n.label, &n.table)? else {
                continue;
            };
            let of = n.label.clone();
            let t = Then {
                of: &of,
                now,
                then: at,
            };
            t.properties(&mut n.properties, &n.key);
            t.all(&mut n.key)?;
            if let Some(acl) = &mut n.acl {
                t.acl(acl)?;
            }
            // The rule reads these columns of the table as it is now too.
            if visibility.is_some() && version != latest {
                let has = txn.columns_at(&n.table, Some(latest)).unwrap_or_default();
                let acl = n.acl.iter().flat_map(|a| a.columns());
                if !n
                    .key
                    .iter()
                    .chain(acl)
                    .all(|c| has.iter().any(|(h, _)| h == c))
                {
                    return Err(refuse(format!(
                        "the key or permission columns of \"{of}\" changed since: a reader under \
                         row permissions cannot look that far back"
                    )));
                }
            }
            nodes.push(n);
        }
        let mut edges = vec![];
        for mut e in std::mem::take(&mut m.edges) {
            let Some((now, at)) = then(&e.rel_type, &e.table)? else {
                continue;
            };
            let has = |label: &str| nodes.iter().any(|n| n.label == label);
            if !has(&e.source.label) || !has(&e.target.label) {
                continue;
            }
            let of = e.rel_type.clone();
            let t = Then {
                of: &of,
                now,
                then: at,
            };
            t.properties(&mut e.properties, &e.key);
            t.all(&mut e.key)?;
            t.all(&mut e.source.columns)?;
            t.all(&mut e.target.columns)?;
            edges.push(e);
        }
        (m.nodes, m.edges) = (nodes, edges);
        let mut types = Types::default();
        for table in m
            .nodes
            .iter()
            .map(|n| &n.table)
            .chain(m.edges.iter().map(|e| &e.table))
        {
            types.insert(table, txn.columns_at(table, Some(version))?);
        }
        let options = TranslateOptions {
            visibility_filter: visibility.is_some(),
            visibility: visibility.cloned(),
            snapshot: Some(version),
            then_and_now: version != latest,
            now: Some(latest),
            column_types: types.column_types,
            temporal: types.temporal,
            ..Default::default()
        };
        Ok(Side {
            mapping: m,
            options,
        })
    };
    let (a, b) = (side(from, 0)?, side(to, 1)?);
    txn.execute(
        "CREATE OR REPLACE TEMP TABLE bw_changes(change VARCHAR, kind VARCHAR, type VARCHAR, \
         key VARCHAR, properties VARCHAR[])",
    )?;
    for item in &items {
        budget.check().map_err(crate::graph::exec)?;
        if from == to {
            break;
        }
        let (Some(x), Some(y)) = (
            side_sql(&a, item, &item.props)?,
            side_sql(&b, item, &item.props)?,
        ) else {
            // The table is on one side only.
            let (sql, change) = match side_sql(&a, item, &item.props)? {
                Some(sql) => (sql, "removed"),
                None => match side_sql(&b, item, &item.props)? {
                    Some(sql) => (sql, "added"),
                    None => continue,
                },
            };
            txn.execute(&format!(
                "INSERT INTO temp.bw_changes SELECT DISTINCT '{change}', {}, {}, k, \
                 []::VARCHAR[] FROM ({sql})",
                quote(kind(item)),
                quote(item.name)
            ))?;
            continue;
        };
        let mut names: Vec<(String, String)> = vec![];
        if item.rel {
            names.push(("startNode".into(), "s".into()));
            names.push(("endNode".into(), "t".into()));
        }
        names.extend(
            item.props
                .iter()
                .enumerate()
                .map(|(i, p)| (p.clone(), format!("p{i}"))),
        );
        let differ: Vec<String> = names
            .iter()
            .map(|(n, c)| {
                format!(
                    "CASE WHEN a.{c} IS DISTINCT FROM b.{c} THEN {} END",
                    quote(n)
                )
            })
            .collect();
        txn.execute(&format!(
            "INSERT INTO temp.bw_changes SELECT DISTINCT change, {}, {}, k, properties FROM ( \
             SELECT CASE WHEN a.k IS NULL THEN 'added' WHEN b.k IS NULL THEN 'removed' \
             ELSE 'changed' END AS change, coalesce(a.k, b.k) AS k, \
             CASE WHEN a.k IS NULL OR b.k IS NULL THEN []::VARCHAR[] \
             ELSE list_filter([{}]::VARCHAR[], lambda x: x IS NOT NULL) END AS properties \
             FROM ({x}) AS a FULL JOIN ({y}) AS b \
             ON a.k = b.k) WHERE change <> 'changed' OR len(properties) > 0",
            quote(kind(item)),
            quote(item.name),
            differ.join(", ")
        ))?;
    }
    let mut out = vec![];
    txn.for_each(
        &format!(
            "SELECT change, kind, type, key, properties, (SELECT count(*) FROM temp.bw_changes) \
             FROM temp.bw_changes ORDER BY kind, type, key, change LIMIT {}",
            r.limit
        ),
        &[],
        &mut |row: Vec<Value>| {
            budget
                .charge(crate::duck::row_bytes(&row) + 512)
                .map_err(crate::graph::exec)?;
            out.push(Value::Map(
                FIELDS.iter().map(|f| (*f).to_string()).zip(row).collect(),
            ));
            Ok::<_, VirtualError>(())
        },
    )?;
    txn.execute("DROP TABLE temp.bw_changes")?;
    Ok(Value::List(out))
}

fn kind(i: &Item<'_>) -> &'static str {
    if i.rel {
        "relationship"
    } else {
        "node"
    }
}

fn names(props: &BTreeMap<String, String>, key: &[String]) -> Vec<String> {
    discovery::properties(props, key)
        .into_iter()
        .map(|(n, _)| n)
        .collect()
}
