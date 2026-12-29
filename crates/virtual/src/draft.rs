//! `brainwire vgraph draft`: a first mapping for a source nobody mapped yet, from its declared
//! keys and otherwise from names checked against the data. It writes nothing and its notes hold
//! names and counts, never values.
use crate::duck::{ColumnType, DuckOptions, DuckSource, SourceTxn};
use crate::error::VirtualError;
use crate::mapping::{EdgeTable, Endpoint, SourceSpec, VertexTable, VirtualMapping};
use crate::sql::quote_ident;
use brainwire_core::value::Value;
use std::collections::{BTreeMap, BTreeSet};

/// Name fragments of columns never read, proposed or checked.
const SECRETS: [&str; 19] = [
    "password",
    "passwd",
    "passphrase",
    "pwd",
    "senha",
    "secret",
    "token",
    "apikey",
    "api_key",
    "accesskey",
    "access_key",
    "privatekey",
    "private_key",
    "credential",
    "salt",
    "cvv",
    "ssn",
    "card_number",
    "session_key",
];
/// Columns that name a row of their own table.
const OWN: [&str; 8] = [
    "parent",
    "manager",
    "supervisor",
    "boss",
    "reports_to",
    "reply_to",
    "superior",
    "gerente",
];
/// Share of values found in the target below which a name is taken as misleading.
const MIN_SHARE: f64 = 0.5;
/// Distinct values checked per column: beyond it, every k-th by hash.
const SAMPLE: u64 = 1_000_000;
/// Two-column keys tried per table without a single-column one.
const MAX_PAIRS: usize = 15;

pub struct Draft {
    pub mapping: VirtualMapping,
    /// One line per key, relationship and thing left out, with the reason.
    pub notes: Vec<String>,
}

struct T {
    name: String,
    base: String,
    label: String,
    /// Usable columns, in the table's order.
    columns: Vec<(String, ColumnType)>,
    rows: u64,
    key: Vec<String>,
}

struct Link {
    from: usize,
    columns: Vec<String>,
    to: usize,
    confidence: &'static str,
    why: String,
}

fn secret(column: &str) -> bool {
    let c = column.to_lowercase();
    SECRETS.iter().any(|s| c.contains(s))
}

fn count(txn: &mut SourceTxn, sql: &str) -> Result<Vec<u64>, VirtualError> {
    let rows = txn.query(sql, &[], &mut |_| Ok(()))?;
    Ok(rows
        .first()
        .into_iter()
        .flatten()
        .map(|v| match v {
            Value::Int(n) => *n as u64,
            _ => 0,
        })
        .collect())
}

fn table_sql(name: &str) -> String {
    let parts: Vec<String> = name.split('.').map(quote_ident).collect();
    parts.join(".")
}

fn list(columns: &[String], prefix: &str) -> String {
    let c: Vec<String> = columns
        .iter()
        .map(|c| format!("{prefix}{}", quote_ident(c)))
        .collect();
    c.join(", ")
}

fn present(columns: &[String], prefix: &str) -> String {
    let c: Vec<String> = columns
        .iter()
        .map(|c| format!("{prefix}{} IS NOT NULL", quote_ident(c)))
        .collect();
    c.join(" AND ")
}

/// `companies` -> `company`, `boxes` -> `box`, `orders` -> `order`; `status` stays.
fn singular(s: &str) -> String {
    let end = |x: &str| s.strip_suffix(x);
    if let Some(r) = end("ies").filter(|r| r.len() > 1) {
        return format!("{r}y");
    }
    if ["sses", "xes", "ches", "shes"]
        .iter()
        .any(|x| s.ends_with(x))
    {
        return s[..s.len() - 2].into();
    }
    match end("s") {
        Some(r) if r.len() > 1 && !["ss", "us", "is"].iter().any(|x| s.ends_with(x)) => r.into(),
        _ => s.into(),
    }
}

/// `CustomerID` and `customerId` as `customer_id`.
fn snake(s: &str) -> String {
    let c: Vec<char> = s.chars().collect();
    let mut out = String::new();
    for (i, ch) in c.iter().enumerate() {
        let before = i > 0 && (c[i - 1].is_lowercase() || c[i - 1].is_ascii_digit());
        let word =
            i > 0 && c[i - 1].is_uppercase() && c.get(i + 1).is_some_and(|n| n.is_lowercase());
        if ch.is_uppercase() && (before || word) {
            out.push('_');
        }
        out.extend(ch.to_lowercase());
    }
    out
}

/// A table's name without schema and warehouse prefixes, singular.
fn base(table: &str) -> String {
    let t = snake(table.rsplit('.').next().unwrap_or(table));
    let t = ["tbl_", "tb_", "dim_", "fact_", "fct_", "stg_"]
        .iter()
        .find_map(|p| t.strip_prefix(p))
        .unwrap_or(&t);
    singular(t)
}

/// What a column refers to by its name: `customer_id`, `id_customer` -> `customer`.
fn referred(column: &str) -> Option<String> {
    let c = snake(column);
    let stem = ["_id", "_key", "_code", "_fk", "_uuid", "_no", "_ref"]
        .iter()
        .find_map(|s| c.strip_suffix(s))
        .or_else(|| {
            ["id_", "fk_", "cod_"]
                .iter()
                .find_map(|p| c.strip_prefix(p))
        })?;
    (!stem.is_empty()).then(|| singular(stem))
}

fn camel(s: &str) -> String {
    s.split('_')
        .filter(|p| !p.is_empty())
        .map(|p| p[..1].to_uppercase() + &p[1..])
        .collect()
}

fn keyable(t: &ColumnType) -> bool {
    matches!(
        t,
        ColumnType::Integer | ColumnType::String | ColumnType::Temporal
    )
}

fn names(v: &Value) -> Vec<String> {
    match v {
        Value::Str(s) => s.split('\u{1f}').map(String::from).collect(),
        _ => vec![],
    }
}

/// Rows, and rows and distinct values with every column of `key` set.
fn unique(txn: &mut SourceTxn, t: &T, key: &[String]) -> Result<bool, VirtualError> {
    let sql = format!(
        "SELECT count(*), (SELECT count(*) FROM (SELECT DISTINCT {} FROM {} WHERE {})) FROM {}",
        list(key, ""),
        table_sql(&t.name),
        present(key, ""),
        table_sql(&t.name)
    );
    let n = count(txn, &sql)?;
    Ok(n[0] == n[1])
}

/// Distinct values of `columns`, and how many of them `to` has in its key.
fn found(
    txn: &mut SourceTxn,
    from: &T,
    columns: &[String],
    to: &T,
) -> Result<(u64, u64), VirtualError> {
    let every = from.rows / SAMPLE + 1;
    let sample = match every {
        1 => String::new(),
        k => format!(" AND hash({}) % {k} = 0", list(columns, "")),
    };
    let on: Vec<String> = to
        .key
        .iter()
        .zip(columns)
        .map(|(k, c)| format!("r.{} = l.{}", quote_ident(k), quote_ident(c)))
        .collect();
    let sql = format!(
        "SELECT count(*), count(*) FILTER (EXISTS (SELECT 1 FROM {} AS r WHERE {})) \
         FROM (SELECT DISTINCT {} FROM {} WHERE {}{sample}) AS l",
        table_sql(&to.name),
        on.join(" AND "),
        list(columns, ""),
        table_sql(&from.name),
        present(columns, "")
    );
    let n = count(txn, &sql)?;
    Ok((n[0], n[1]))
}

/// The tables of the source, by the names a mapping uses.
fn tables(spec: &SourceSpec, txn: &mut SourceTxn) -> Result<Vec<String>, VirtualError> {
    if let SourceSpec::Files { tables, .. } = spec {
        return Ok(tables.keys().cloned().collect());
    }
    let mut out = vec![];
    txn.for_each(
        "SELECT CASE table_schema WHEN 'main' THEN table_name \
         ELSE table_schema || '.' || table_name END FROM information_schema.tables \
         WHERE table_catalog = current_database() AND table_type = 'BASE TABLE' ORDER BY 1",
        &[],
        &mut |row: Vec<Value>| {
            out.extend(row.iter().flat_map(names));
            Ok::<_, VirtualError>(())
        },
    )?;
    Ok(out)
}

pub fn draft(spec: &SourceSpec, options: &DuckOptions) -> Result<Draft, VirtualError> {
    match spec {
        SourceSpec::DuckDb { path } if path.is_dir() => {
            return Err(VirtualError::Mapping(
                "draft reads one DuckDB file at a time; name a file of the directory".into(),
            ))
        }
        SourceSpec::DuckDb { .. } | SourceSpec::DuckLake { .. } | SourceSpec::Files { .. } => {}
        _ => {
            return Err(VirtualError::Mapping(
                "draft reads duckdb, ducklake and files sources".into(),
            ))
        }
    }
    let source = DuckSource::open(spec, options)?;
    let mut txn = source.begin(None)?;
    let mut notes = vec![];
    let mut all: Vec<T> = vec![];
    let ident = crate::mapping::is_ident;
    for name in tables(spec, &mut txn)? {
        if !name.split('.').all(ident) {
            notes.push(format!("skipped table {name}: not a plain identifier"));
            continue;
        }
        let mut columns = vec![];
        for (c, ty) in txn.columns(&name)? {
            if secret(&c) {
                notes.push(format!("skipped {name}.{c}: its name looks like a secret"));
            } else if c.to_lowercase().starts_with("acl_") {
                notes.push(format!(
                    "skipped {name}.{c}: permissions are yours to map (\"governed\" and \"acl\"); \
                     until then readers under row permissions see nothing"
                ));
            } else if !ident(&c) {
                notes.push(format!("skipped {name}.{c}: not a plain identifier"));
            } else if matches!(ty, ColumnType::Other(_)) {
                notes.push(format!("skipped {name}.{c}: its type is not supported"));
            } else {
                columns.push((c, ty));
            }
        }
        let rows = count(
            &mut txn,
            &format!("SELECT count(*) FROM {}", table_sql(&name)),
        )?[0];
        all.push(T {
            base: base(&name),
            label: String::new(),
            name,
            columns,
            rows,
            key: vec![],
        });
    }
    let (primary, foreign) = declared(spec, &mut txn, &all)?;
    for (i, t) in all.iter_mut().enumerate() {
        t.key = find_key(&mut txn, t, primary.get(&i), &mut notes)?;
    }
    all.retain(|t| {
        if t.key.is_empty() {
            notes.push(format!(
                "skipped table {}: no column or pair of columns is a key (unique, never null)",
                t.name
            ));
        }
        !t.key.is_empty()
    });
    label(&mut all);
    let links = find_links(&mut txn, &all, &foreign, &mut notes)?;
    let mapping = mapping(spec, &all, links, &mut notes);
    mapping
        .validate()
        .map_err(|e| VirtualError::Mapping(format!("the draft is not a valid mapping: {e}")))?;
    Ok(Draft { mapping, notes })
}

/// Declared foreign keys by table name: columns, target table, its columns.
type Foreign = BTreeMap<String, Vec<(Vec<String>, String, Vec<String>)>>;

/// Declared primary keys (by position in `all`) and foreign keys. Only a DuckDB file has them.
fn declared(
    spec: &SourceSpec,
    txn: &mut SourceTxn,
    all: &[T],
) -> Result<(BTreeMap<usize, Vec<String>>, Foreign), VirtualError> {
    let (mut primary, mut foreign) = (BTreeMap::new(), Foreign::new());
    if !matches!(spec, SourceSpec::DuckDb { .. }) {
        return Ok((primary, foreign));
    }
    let sep = "chr(31)";
    let name = |schema: &str, table: &str| {
        format!("CASE {schema} WHEN 'main' THEN {table} ELSE {schema} || '.' || {table} END")
    };
    // A foreign key names its target without a schema: it is in the table's own.
    let sql = format!(
        "SELECT constraint_type, {}, array_to_string(constraint_column_names, {sep}), \
         CASE WHEN referenced_table IS NULL THEN NULL ELSE {} END, \
         array_to_string(referenced_column_names, {sep}) FROM duckdb_constraints() \
         WHERE database_name = current_database() \
         AND constraint_type IN ('PRIMARY KEY', 'FOREIGN KEY') ORDER BY ALL",
        name("schema_name", "table_name"),
        name("schema_name", "referenced_table"),
    );
    txn.for_each(&sql, &[], &mut |row: Vec<Value>| {
        let [Value::Str(kind), Value::Str(table), columns, target, target_columns] = row.as_slice()
        else {
            return Ok(());
        };
        let columns = names(columns);
        if columns.iter().any(|c| secret(c)) {
            return Ok(());
        }
        if kind == "PRIMARY KEY" {
            if let Some(i) = all.iter().position(|t| t.name == *table) {
                primary.insert(i, columns);
            }
        } else if let Value::Str(target) = target {
            foreign.entry(table.clone()).or_default().push((
                columns,
                target.clone(),
                names(target_columns),
            ));
        }
        Ok::<_, VirtualError>(())
    })?;
    Ok((primary, foreign))
}

fn find_key(
    txn: &mut SourceTxn,
    t: &T,
    primary: Option<&Vec<String>>,
    notes: &mut Vec<String>,
) -> Result<Vec<String>, VirtualError> {
    let ty = |c: &str| t.columns.iter().find(|(n, _)| n == c).map(|(_, t)| t);
    if let Some(key) = primary.filter(|k| k.iter().all(|c| ty(c).is_some_and(keyable))) {
        notes.push(format!("key {}({}): declared", t.name, key.join(", ")));
        return Ok(key.clone());
    }
    let usable: Vec<&String> = t
        .columns
        .iter()
        .filter(|(_, t)| keyable(t))
        .map(|(c, _)| c)
        .collect();
    // By name first: the row's own identifier, then another table's, then the rest in order.
    let rank = |c: &str| {
        let s = snake(c);
        match referred(c) {
            _ if ["id", "uuid", "key", "code", "codigo"].contains(&s.as_str()) => 0,
            Some(r) if r == t.base => 0,
            Some(_) => 1,
            None => 2,
        }
    };
    let mut singles = usable.clone();
    singles.sort_by_key(|c| rank(c));
    let empty = t.rows == 0;
    for c in &singles {
        if empty && rank(c) > 0 {
            break;
        }
        let key = vec![(*c).clone()];
        if unique(txn, t, &key)? {
            let why = match (empty, rank(c)) {
                (true, _) => "by its name; low confidence, the table has no rows",
                (_, 0) => "by its name; every row has one and none repeats",
                _ => "no row repeats it; check that this is its identity, not a coincidence",
            };
            notes.push(format!("key {}({c}): {why}", t.name));
            return Ok(key);
        }
    }
    let parts: Vec<&&String> = singles.iter().filter(|c| rank(c) < 2).collect();
    let pairs = parts.iter().enumerate().flat_map(|(i, a)| {
        parts[i + 1..]
            .iter()
            .map(move |b| [(**a).clone(), (**b).clone()])
    });
    for pair in pairs.take(MAX_PAIRS) {
        let key = pair.to_vec();
        if unique(txn, t, &key)? {
            let why = match empty {
                true => "by their names; low confidence, the table has no rows",
                false => "no row repeats the pair",
            };
            notes.push(format!("key {}({}): {why}", t.name, key.join(", ")));
            return Ok(key);
        }
    }
    Ok(vec![])
}

fn label(all: &mut [T]) {
    let short: Vec<String> = all.iter().map(|t| camel(&t.base)).collect();
    let mut used = BTreeSet::new();
    for (i, t) in all.iter_mut().enumerate() {
        let twice = short.iter().filter(|s| **s == short[i]).count() > 1;
        let mut l = match twice {
            true => camel(&snake(&t.name.replace('.', "_"))),
            false => short[i].clone(),
        };
        while l.is_empty() || !l.starts_with(|c: char| c.is_ascii_alphabetic()) {
            l = format!("T{l}");
        }
        while !used.insert(l.clone()) {
            l.push('_');
        }
        t.label = l;
    }
}

fn find_links(
    txn: &mut SourceTxn,
    all: &[T],
    foreign: &Foreign,
    notes: &mut Vec<String>,
) -> Result<Vec<Link>, VirtualError> {
    let mut links: Vec<Link> = vec![];
    for (i, t) in all.iter().enumerate() {
        let mut taken: BTreeSet<&str> = BTreeSet::new();
        for (columns, target, target_columns) in foreign.get(&t.name).into_iter().flatten() {
            let Some(to) = all.iter().position(|r| r.name == *target) else {
                continue;
            };
            // Endpoint columns follow the order of the target's key.
            let ordered: Option<Vec<String>> = all[to]
                .key
                .iter()
                .map(|k| {
                    let at = target_columns
                        .iter()
                        .position(|c| c.eq_ignore_ascii_case(k))?;
                    columns.get(at).cloned()
                })
                .collect();
            let Some(ordered) = ordered.filter(|o| o.len() == columns.len()) else {
                notes.push(format!(
                    "left out {}({}) -> {target}: the foreign key does not name its primary key",
                    t.name,
                    columns.join(", ")
                ));
                continue;
            };
            taken.extend(
                t.columns
                    .iter()
                    .map(|(c, _)| c.as_str())
                    .filter(|c| columns.iter().any(|x| x == c)),
            );
            links.push(Link {
                from: i,
                columns: ordered,
                to,
                confidence: "high",
                why: "declared foreign key".into(),
            });
        }
        // Another table's whole composite key, under its own names.
        for (j, r) in all.iter().enumerate() {
            let has =
                |c: &String| t.columns.iter().any(|(n, _)| n == c) && !taken.contains(c.as_str());
            if j == i || r.key.len() < 2 || !r.key.iter().all(has) || (t.key == r.key && j > i) {
                continue;
            }
            let (n, hit) = found(txn, t, &r.key, r)?;
            let at = format!("{}({}) -> {}", t.name, r.key.join(", "), r.name);
            propose(
                &mut links,
                notes,
                &at,
                (i, r.key.clone(), j),
                "has its whole key",
                (n, hit),
                true,
            );
        }
        for (c, ty) in &t.columns {
            if taken.contains(c.as_str()) || !keyable(ty) || *ty == ColumnType::Temporal {
                continue;
            }
            let single = |r: &T| {
                r.key.len() == 1 && r.columns.iter().any(|(n, k)| *n == r.key[0] && k == ty)
            };
            let own_key = |j: usize| j == i && t.key == [c.clone()];
            // `customer` alone too, where a table has that name.
            let stem = referred(c).or_else(|| {
                let whole = singular(&snake(c));
                all.iter().any(|r| r.base == whole).then_some(whole)
            });
            let name = |j: usize, r: &T| -> Option<(u8, &'static str)> {
                let stem = stem.as_deref()?;
                if own_key(j) || !single(r) {
                    return None;
                }
                if stem == r.base {
                    return Some((0, "is named after the table"));
                }
                if r.key[0].eq_ignore_ascii_case(c) {
                    return Some((1, "has the name of its key"));
                }
                if j == i
                    && OWN
                        .iter()
                        .any(|o| stem == *o || stem.ends_with(&format!("_{o}")))
                {
                    return Some((2, "names a row of the same table"));
                }
                if stem.ends_with(&format!("_{}", r.base)) || r.base.ends_with(&format!("_{stem}"))
                {
                    return Some((3, "is named after the table, in part"));
                }
                None
            };
            let mut by_name: Vec<(u8, usize, &'static str)> = all
                .iter()
                .enumerate()
                .filter_map(|(j, r)| name(j, r).map(|(rank, why)| (rank, j, why)))
                .collect();
            by_name.sort();
            let columns = vec![c.clone()];
            if let Some(&(rank, j, why)) = by_name.first() {
                let seen = found(txn, t, &columns, &all[j])?;
                let at = format!("{}({c}) -> {}", t.name, all[j].name);
                if propose(
                    &mut links,
                    notes,
                    &at,
                    (i, columns.clone(), j),
                    why,
                    seen,
                    rank < 2,
                ) {
                    continue;
                }
            }
            if stem.is_none() || own_key(i) {
                continue;
            }
            // No table has the name: the values alone. Text that matches one table's keys only is
            // evidence; small integers match any table numbered from one.
            let mut fits = vec![];
            for (j, r) in all.iter().enumerate() {
                if j != i && single(r) && !by_name.first().is_some_and(|b| b.1 == j) {
                    let (n, hit) = found(txn, t, &columns, r)?;
                    if n > 0 && n == hit {
                        fits.push((j, n));
                    }
                }
            }
            match fits.as_slice() {
                [] => {}
                [(j, n)] if *ty == ColumnType::String && *n >= 3 => links.push(Link {
                    from: i,
                    columns,
                    to: *j,
                    confidence: "medium",
                    why: format!(
                        "all {n} values are keys of that table only; the name says nothing"
                    ),
                }),
                fits => notes.push(format!(
                    "undecided {}({c}): its values are all keys of {}; no name says which",
                    t.name,
                    fits.iter()
                        .map(|(j, _)| all[*j].name.as_str())
                        .collect::<Vec<_>>()
                        .join(", ")
                )),
            }
        }
    }
    Ok(links)
}

/// Adds the link its name suggests unless the data says otherwise; whether it was added.
fn propose(
    links: &mut Vec<Link>,
    notes: &mut Vec<String>,
    at: &str,
    (from, columns, to): (usize, Vec<String>, usize),
    name: &str,
    (n, hit): (u64, u64),
    strong: bool,
) -> bool {
    let share = hit as f64 / n.max(1) as f64;
    if n > 0 && share < MIN_SHARE {
        notes.push(format!(
            "left out {at}: it {name}, but only {hit} of {n} values are there"
        ));
        return false;
    }
    let (confidence, seen) = match n {
        0 => ("low", "it holds no values to check".to_string()),
        _ => {
            let c = match (share >= 0.99, share >= 0.9, strong) {
                (true, _, true) => "high",
                (true, _, false) | (_, true, true) => "medium",
                _ => "low",
            };
            (c, format!("{hit} of {n} values are there"))
        }
    };
    links.push(Link {
        from,
        columns,
        to,
        confidence,
        why: format!("it {name}; {seen}"),
    });
    true
}

fn mapping(
    spec: &SourceSpec,
    all: &[T],
    links: Vec<Link>,
    notes: &mut Vec<String>,
) -> VirtualMapping {
    // A table that is only two links (its key is their columns, and nothing refers to it) is a
    // relationship.
    let joins: BTreeSet<usize> = (0..all.len())
        .filter(|&i| {
            let own: Vec<&Link> = links.iter().filter(|l| l.from == i).collect();
            let columns: BTreeSet<&String> = own.iter().flat_map(|l| &l.columns).collect();
            own.len() == 2
                && !links.iter().any(|l| l.to == i)
                && columns == all[i].key.iter().collect()
        })
        .collect();
    let properties = |t: &T, except: &[&String]| -> BTreeMap<String, String> {
        t.columns
            .iter()
            .filter(|(c, _)| !except.contains(&c) && c != "entity_id")
            .map(|(c, _)| (c.clone(), c.clone()))
            .collect()
    };
    let nodes = (0..all.len())
        .filter(|i| !joins.contains(i))
        .map(|i| VertexTable {
            label: all[i].label.clone(),
            table: all[i].name.clone(),
            key: all[i].key.clone(),
            properties: properties(&all[i], &[]),
            acl: None,
        })
        .collect();
    let mut edges: Vec<EdgeTable> = vec![];
    let end = |l: &Link| Endpoint {
        label: all[l.to].label.clone(),
        columns: l.columns.clone(),
    };
    let upper = |s: &str| snake(s).to_uppercase();
    let type_of = |l: &Link| match l.columns.as_slice() {
        [c] => referred(c).map_or_else(|| upper(c), |r| r.to_uppercase()),
        _ => all[l.to].base.to_uppercase(),
    };
    let mut used = BTreeSet::new();
    let mut name = |short: String, long: String| {
        let mut n = if used.contains(&short) { long } else { short };
        while !used.insert(n.clone()) {
            n.push('_');
        }
        n
    };
    let singles: Vec<&Link> = links.iter().filter(|l| !joins.contains(&l.from)).collect();
    for l in &singles {
        let t = &all[l.from];
        let short = type_of(l);
        let long = format!("{}_{short}", upper(&t.base));
        let twice = singles.iter().filter(|o| type_of(o) == short).count() > 1;
        let rel_type = name(if twice { long.clone() } else { short }, long);
        notes.push(format!(
            "{} confidence: (:{})-[:{rel_type}]->(:{}) by {}({}): {}",
            l.confidence,
            t.label,
            all[l.to].label,
            t.name,
            l.columns.join(", "),
            l.why
        ));
        edges.push(EdgeTable {
            rel_type,
            table: t.name.clone(),
            key: t.key.clone(),
            source: Endpoint {
                label: t.label.clone(),
                columns: t.key.clone(),
            },
            target: end(l),
            properties: BTreeMap::new(),
            sources: None,
        });
    }
    for &i in &joins {
        let own: Vec<&Link> = links.iter().filter(|l| l.from == i).collect();
        let t = &all[i];
        let short = upper(&t.base);
        let rel_type = name(short.clone(), format!("{short}_LINK"));
        let ends: Vec<&String> = own.iter().flat_map(|l| &l.columns).collect();
        for l in &own {
            notes.push(format!(
                "{} confidence: (:{})-[:{rel_type}]->(:{}) by {}, a table of pairs, on ({}): {}",
                l.confidence,
                all[own[0].to].label,
                all[own[1].to].label,
                t.name,
                l.columns.join(", "),
                l.why
            ));
        }
        edges.push(EdgeTable {
            rel_type,
            table: t.name.clone(),
            key: t.key.clone(),
            source: end(own[0]),
            target: end(own[1]),
            properties: properties(t, &ends),
            sources: None,
        });
    }
    VirtualMapping {
        version: "1".into(),
        source: spec.clone(),
        governed: false,
        cache: false,
        nodes,
        edges,
        credentials: None,
    }
}
