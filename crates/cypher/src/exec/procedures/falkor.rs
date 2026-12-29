//! Procedures under FalkorDB's names: `algo.*` (see `algo`) and a few catalog calls,
//! all read-only and judged by the reader's visibility like every other read.
use super::*;
use crate::procnames::{self, ArgType};
use val::Val;

mod catalog_list {
    /// Procedures a reader may call, with their mode. Keep in step with `QueryAccess::authorize`
    /// (a test checks each name is callable without write or administrator access).
    pub const READ: &[&str] = &[
        "db.schema",
        "db.indexes",
        "db.showIndexes",
        "db.commitState",
        "db.counts",
        "db.labels",
        "db.relationshipTypes",
        "db.propertyKeys",
        "db.index.fulltext.queryNodes",
        "db.index.fulltext.listAvailableAnalyzers",
        "dbms.components",
        "graph.project",
        "graph.degree",
        "graph.reachable",
        "graph.shortestPath",
        "graph.distances",
        "graph.pagerank",
        "graph.wcc",
        "graph.scc",
        "knowledge.rank",
    ];
}

pub(super) fn fields(name: &str) -> Option<&'static [&'static str]> {
    #[cfg(debug_assertions)]
    if let Some(table) = crate::tck::table(name) {
        return Some(table.fields);
    }
    algo::fields(name).or(match name {
        "db.constraints" => Some(&["type", "label", "properties", "entitytype", "status"]),
        "db.showConstraints" => Some(procnames::SHOW_CONSTRAINTS),
        "db.meta.stats" => Some(&[
            "labels",
            "relTypes",
            "relCount",
            "nodeCount",
            "labelCount",
            "relTypeCount",
            "propertyKeyCount",
        ]),
        "dbms.procedures" => Some(&["name", "mode"]),
        "dbms.functions" => Some(&["name"]),
        "db.idx.fulltext.queryNodes" | vector::NEO4J | vector::FALKORDB => Some(&["node", "score"]),
        context::NAME => Some(&["node", "score", "via", "capped"]),
        _ => None,
    })
}

pub(super) fn validate(name: &str, args: &[Expr], ctx: &Context<'_, '_>) -> Result<(), ExecError> {
    let declared = procnames::arguments(name).unwrap_or_default();
    let (min, max) = match name {
        n if n.starts_with("algo.") => algo::arity(n),
        _ => (declared.len(), declared.len()),
    };
    if (min..=max).contains(&args.len()) {
        for (arg, (label, kind)) in args.iter().zip(declared) {
            if *kind == ArgType::Any || reads_row(arg) {
                continue;
            }
            typed(name, label, *kind, &eval::eval(arg, &[], ctx)?)
                .map_err(|m| ExecError::statement(super::super::SYNTAX, m))?;
        }
        return Ok(());
    }
    Err(semantic(if max == 0 {
        format!("{name} takes no arguments")
    } else {
        let count = match min == max {
            true => min.to_string(),
            false => format!("{min} to {max}"),
        };
        let s = if max == 1 { "" } else { "s" };
        format!("{name} takes {count} argument{s}, got {}", args.len())
    })
    .at_compile_time())
}

/// The message for an argument of the wrong type.
fn typed(name: &str, label: &str, kind: ArgType, value: &Val) -> Result<(), String> {
    let wanted = match (kind, value) {
        (_, Val::Null)
        | (ArgType::Any, _)
        | (ArgType::String, Val::Str(_))
        | (ArgType::Integer | ArgType::Number, Val::Int(_))
        | (ArgType::Number, Val::Float(_)) => return Ok(()),
        (ArgType::String, _) => "a string",
        (ArgType::Integer, _) => "an integer",
        (ArgType::Number, _) => "a number",
    };
    Err(format!("{name}: {label} must be {wanted}"))
}

/// `db.idx.fulltext.queryNodes(label, query)`: the one full-text index of `label`.
fn fulltext_by_label(
    ctx: &Context<'_, '_>,
    values: &[Val],
    bind: &dyn Fn(Vec<Binding>) -> Result<Bindings, ExecError>,
) -> Result<Vec<Bindings>, ExecError> {
    let [Val::Str(label), Val::Str(query)] = values else {
        return Err(semantic(
            "db.idx.fulltext.queryNodes takes a label and a query string",
        ));
    };
    let ty = ctx
        .catalog
        .node_type(label)
        .ok_or_else(|| semantic(format!("unknown label {label}")))?;
    let index = match ty.fulltext.as_slice() {
        [] => {
            return Err(semantic(format!(
                "no full-text index on label {label}; create one with CREATE FULLTEXT INDEX <name> FOR (n:{label}) ON EACH [n.property]"
            )))
        }
        [only] => only,
        many => {
            let names: Vec<_> = many.iter().map(|i| i.name.as_str()).collect();
            return Err(semantic(format!(
                "label {label} has several full-text indexes ({}); call db.index.fulltext.queryNodes with one name",
                names.join(", ")
            )));
        }
    };
    let args = [
        Expr::Literal(Value::Str(index.name.clone())),
        Expr::Literal(Value::Str(query.clone())),
    ];
    fulltext::run(&args, ctx, bind)
}

fn meta_stats(
    ctx: &Context<'_, '_>,
    bind: &dyn Fn(Vec<Binding>) -> Result<Bindings, ExecError>,
) -> Result<Vec<Bindings>, ExecError> {
    // Exact tracked counts, only for a reader that sees every node (as `db.counts`).
    let (mut labels, mut types) = (BTreeMap::new(), BTreeMap::new());
    let (mut nodes, mut rels) = (Some(0i64), Some(0i64));
    for row in counts(ctx)? {
        let (Value::Str(kind), Value::Str(name), count) = (&row[0], &row[1], &row[2]) else {
            continue;
        };
        let count = match count {
            Value::Int(n) => Some(*n),
            _ => None,
        };
        let (total, map) = if kind == "node" {
            (&mut nodes, &mut labels)
        } else {
            (&mut rels, &mut types)
        };
        *total = total.zip(count).map(|(a, b)| a.saturating_add(b));
        map.insert(name.clone(), count.map_or(Value::Null, Value::Int));
    }
    let keys = super::run(
        "db.propertyKeys",
        &[],
        &[YieldItem {
            field: "propertyKey".into(),
            alias: "propertyKey".into(),
        }],
        ctx,
    )?
    .len();
    let total = |n: Option<i64>| value(n.map_or(Value::Null, Value::Int));
    Ok(vec![bind(vec![
        value(Value::Map(labels.clone())),
        value(Value::Map(types.clone())),
        total(rels),
        total(nodes),
        int(labels.len()),
        int(types.len()),
        int(keys),
    ])?])
}

pub(super) fn run(
    name: &str,
    args: &[Expr],
    yields: &[YieldItem],
    ctx: &Context<'_, '_>,
    row: &[Val],
) -> Result<Vec<Bindings>, ExecError> {
    let available = fields(name).expect("validated procedure");
    let bind = |values: Vec<Binding>| -> Result<Bindings, ExecError> {
        let out: Bindings = yields
            .iter()
            .map(|item| {
                let at = available
                    .iter()
                    .position(|field| *field == item.field)
                    .expect("validated field");
                values[at].clone()
            })
            .collect();
        ctx.budget.row(&out)?;
        Ok(out)
    };
    let values = args
        .iter()
        .map(|a| eval::eval(a, row, ctx))
        .collect::<Result<Vec<_>, _>>()?;
    for (value, (label, kind)) in values
        .iter()
        .zip(procnames::arguments(name).unwrap_or_default())
    {
        typed(name, label, *kind, value)
            .map_err(|m| ExecError::statement(super::super::TYPE, m))?;
    }
    #[cfg(debug_assertions)]
    if let Some(table) = crate::tck::table(name) {
        let values: Vec<_> = values
            .into_iter()
            .map(Val::into_value)
            .collect::<Result<_, _>>()?;
        let rows = table.call(&values).into_iter();
        return rows
            .map(|row| bind(row.into_iter().map(value).collect()))
            .collect();
    }
    match name {
        // No constraint can be declared; the key `entity_id` of every label is not one.
        "db.constraints" | "db.showConstraints" => Ok(vec![]),
        "db.meta.stats" => meta_stats(ctx, &bind),
        "dbms.procedures" => procnames::ALGO
            .iter()
            .chain(procnames::CATALOG)
            .chain(catalog_list::READ)
            .collect::<BTreeSet<_>>()
            .into_iter()
            .map(|n| {
                bind(vec![
                    value(Value::Str((*n).into())),
                    value(Value::Str("READ".into())),
                ])
            })
            .collect(),
        "dbms.functions" => crate::functions::callable()
            .collect::<BTreeSet<_>>()
            .into_iter()
            .map(|n| bind(vec![value(Value::Str(n.into()))]))
            .collect(),
        "db.idx.fulltext.queryNodes" => fulltext_by_label(ctx, &values, &bind),
        vector::NEO4J | vector::FALKORDB => vector::run(name, &values, ctx, &bind),
        context::NAME => context::run(&values, ctx, &bind),
        _ => algo::run(name, &values, ctx, &bind),
    }
}
