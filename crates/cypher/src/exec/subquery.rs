//! Subqueries: `EXISTS { }`, `COUNT { }`, `COLLECT { }` (also a pattern comprehension) inside
//! expressions and `CALL { }` between clauses. Each is planned once, with the outer variables
//! it reads as bound ones, so a pattern that starts at an outer node is anchored on that node.
//! It then runs once per row with the pattern executor and the projections of any query part.
use super::plan::*;
use super::run::{accumulate, retain_union_key, stream, Emit, Flow, Row, Rows};
use super::val::Val;
use super::*;
use crate::ast::{Imports, SubqueryKind};
use std::collections::HashSet;

fn semantic(message: impl Into<String>) -> ExecError {
    ExecError::Semantic(message.into())
}

pub(super) struct SubPlan {
    pub parts: Vec<SubPart>,
    /// Plain `UNION`: each distinct row once.
    distinct: bool,
}

pub(super) struct SubPart {
    pub part: Part,
    /// Slots copied from the outer row.
    imports: Vec<usize>,
    /// The imports outlive a `WITH` that does not name them (all but a leading `WITH`'s).
    keeps: bool,
}

/// What the part of a query being planned stands in.
pub(super) enum Place<'s> {
    /// The only part of the query.
    Single,
    /// A branch of the query's `UNION`.
    Union,
    /// A subquery that sees these outer variables.
    Subquery {
        scope: &'s Scope,
        keeps: bool,
        /// `EXISTS` and `COUNT` need no `RETURN`.
        returns: bool,
    },
}

/// The pattern of `EXISTS { pattern }`, and its names with no value in `scope`, when a pattern
/// predicate answers the same: more than one relationship (it remembers where there is no way
/// on), from an end the row holds (the plan finds others by index), and nothing else asked.
fn bare<'q>(
    kind: SubqueryKind,
    query: &'q Query,
    scope: &Scope,
) -> Option<(&'q Pattern, Vec<String>)> {
    let (
        SubqueryKind::Exists,
        [],
        [Clause::Match {
            optional: false,
            patterns,
            where_: None,
        }],
    ) = (kind, query.unions.as_slice(), query.clauses.as_slice())
    else {
        return None;
    };
    let [pattern] = patterns.as_slice() else {
        return None;
    };
    let (last, end) = pattern.hops.last()?;
    let held = |node: &NodePat| node.var.as_ref().is_some_and(|v| scope.contains_key(v));
    let mut new = vec![];
    pattern_vars(pattern, &mut new);
    new.retain(|name| !scope.contains_key(name));
    // A new name used twice is a condition a predicate does not check.
    let distinct = new.iter().collect::<BTreeSet<_>>().len() == new.len();
    (pattern.path.is_none()
        && pattern.shortest.is_none()
        && (pattern.hops.len() > 1 || last.length.is_some())
        && (held(&pattern.start) || held(end))
        && distinct)
        .then_some((pattern, new))
}

impl Planner<'_, '_, '_> {
    /// Plans every subquery of `e`; `scope` is what `e` sees.
    pub(super) fn plan_subqueries(&mut self, e: &Expr, scope: &Scope) -> Result<(), ExecError> {
        let inside = |planner: &mut Self, names: &[&String], es: &[&Expr]| {
            let mut scope = scope.clone();
            for name in names {
                scope.insert((*name).clone(), Kind::Any);
            }
            es.iter()
                .try_for_each(|e| planner.plan_subqueries(e, &scope))
        };
        match e {
            Expr::Subquery { kind, id, query } => {
                // An aggregate's argument is validated again on its own.
                if self.vars.subqueries.contains_key(&id.0) {
                    return Ok(());
                }
                let returns = *kind == SubqueryKind::Collect;
                let plan = self.subquery(query, scope, &Imports::All, returns)?;
                if returns && plan.parts[0].part.columns.len() != 1 {
                    return Err(semantic("COLLECT { } must return exactly one column"));
                }
                self.vars.subqueries.insert(id.0, (*kind, plan));
                if let Some((pattern, new)) = bare(*kind, query, scope) {
                    let new = new.into_iter().map(|name| (id.0, name));
                    self.vars.free.extend(new);
                    self.vars.bare.insert(id.0, pattern.clone());
                }
                Ok(())
            }
            Expr::Exists(pattern, _) => pattern
                .props()
                .into_iter()
                .try_for_each(|(_, e)| self.plan_subqueries(e, scope)),
            Expr::ListComp {
                var,
                list,
                filter,
                map,
            } => {
                let body: Vec<&Expr> = filter.iter().chain(map).map(|e| &**e).collect();
                inside(self, &[var], &body)?;
                self.plan_subqueries(list, scope)
            }
            Expr::Quantifier {
                var,
                list,
                predicate,
                ..
            } => {
                inside(self, &[var], &[predicate])?;
                self.plan_subqueries(list, scope)
            }
            Expr::Reduce {
                acc,
                init,
                var,
                list,
                expr,
            } => {
                inside(self, &[acc, var], &[expr])?;
                self.plan_subqueries(init, scope)?;
                self.plan_subqueries(list, scope)
            }
            other => other
                .children()
                .into_iter()
                .try_for_each(|e| self.plan_subqueries(e, scope)),
        }
    }

    /// `CALL { ... }`: its operator, the columns it returns joining `scope`.
    pub(super) fn call_subquery(
        &mut self,
        imports: &Imports,
        query: &Query,
        scope: &mut Scope,
    ) -> Result<Op, ExecError> {
        let plan = self.subquery(query, scope, imports, true)?;
        for name in &plan.parts[0].part.columns {
            if scope.insert(name.clone(), Kind::Any).is_some() {
                return Err(semantic(format!(
                    "variable {name} is already declared in the outer scope: return it under another name"
                )));
            }
        }
        Ok(Op::Subquery(Box::new(plan)))
    }

    fn subquery(
        &mut self,
        query: &Query,
        outer: &Scope,
        imports: &Imports,
        returns: bool,
    ) -> Result<SubPlan, ExecError> {
        let keeps = *imports != Imports::With;
        let mut parts: Vec<SubPart> = vec![];
        let branches = std::iter::once(&query.clauses).chain(query.unions.iter().map(|(_, c)| c));
        for clauses in branches {
            let mut clauses = clauses.as_slice();
            let names: Vec<String> = match imports {
                Imports::All => outer.keys().cloned().collect(),
                Imports::Names(names) => names.clone(),
                Imports::With => match clauses.split_first() {
                    Some((Clause::With(projection), rest)) => match importing(projection, outer)? {
                        Some(names) => {
                            clauses = rest;
                            names
                        }
                        None => vec![],
                    },
                    _ => vec![],
                },
            };
            let mut scope = Scope::new();
            for name in names {
                let kind = *outer
                    .get(&name)
                    .ok_or_else(|| semantic(format!("unknown variable {name}")))?;
                scope.insert(name, kind);
            }
            let part = self.part(
                clauses,
                Place::Subquery {
                    scope: &scope,
                    keeps,
                    returns,
                },
            )?;
            let ops = &part.ops;
            // What the pattern check of the whole query does not see: an unlabeled node.
            if ops
                .iter()
                .any(|op| matches!(op, Op::Remote(_) | Op::Alternatives(_)))
            {
                return Err(super::hybrid::predicate_refusal());
            }
            // The parser takes read clauses only.
            if ops
                .iter()
                .any(|op| op.is_write() || matches!(op, Op::Call { .. }))
            {
                return Err(semantic("a subquery only takes read clauses"));
            }
            if parts
                .first()
                .is_some_and(|first| first.part.columns != part.columns)
            {
                return Err(semantic(
                    "all UNION branches must return the same column names",
                ));
            }
            // Only what the subquery names is copied for each row. A list variable gets its
            // slot here: the expression around the subquery is planned after it.
            let mut named = BTreeSet::new();
            clause_vars(clauses, &mut named);
            let imports = scope
                .keys()
                .filter(|name| named.contains(*name))
                .map(|name| self.vars.add(name))
                .collect();
            parts.push(SubPart {
                part,
                imports,
                keeps,
            });
        }
        if query.unions.windows(2).any(|pair| pair[0].0 != pair[1].0) {
            return Err(semantic("UNION and UNION ALL cannot be mixed in one query"));
        }
        Ok(SubPlan {
            parts,
            distinct: query.unions.first().is_some_and(|(all, _)| !all),
        })
    }
}

/// The variables a leading `WITH` of `CALL { }` imports, or `None` for an ordinary `WITH`.
fn importing(projection: &Projection, outer: &Scope) -> Result<Option<Vec<String>>, ExecError> {
    let plain = !projection.distinct
        && projection.order.is_empty()
        && projection.skip.is_none()
        && projection.limit.is_none()
        && projection.where_.is_none();
    let names: Option<Vec<String>> = projection
        .items
        .iter()
        .map(|item| match &item.expr {
            Expr::Var(name) if item.name() == name => Some(name.clone()),
            _ => None,
        })
        .collect();
    if let Some(mut names) = names.filter(|_| plain) {
        if projection.star {
            names.extend(outer.keys().cloned());
        }
        return Ok(Some(names));
    }
    let mut read = BTreeSet::new();
    for item in &projection.items {
        free_vars(&item.expr, &mut read);
    }
    if projection.star || read.iter().any(|name| outer.contains_key(name)) {
        return Err(semantic(
            "the WITH that imports outer variables into CALL { } can only name them",
        ));
    }
    Ok(None)
}

/// Every variable name `clauses` mention, bound there or outside.
pub(super) fn clause_vars<'q>(
    clauses: impl IntoIterator<Item = &'q Clause>,
    out: &mut BTreeSet<String>,
) {
    for clause in clauses {
        match clause {
            Clause::Match {
                patterns, where_, ..
            } => {
                for pattern in patterns {
                    let mut names = vec![];
                    pattern_vars(pattern, &mut names);
                    out.extend(names);
                    out.extend(pattern.path.clone());
                    for (_, e) in pattern.props() {
                        free_vars(e, out);
                    }
                }
                where_.iter().for_each(|e| free_vars(e, out));
            }
            Clause::Unwind { expr, var } => {
                free_vars(expr, out);
                out.insert(var.clone());
            }
            Clause::With(p) | Clause::Return(p) => {
                for item in &p.items {
                    free_vars(&item.expr, out);
                    out.extend(item.alias.clone());
                }
                let rest = p.order.iter().map(|sort| &sort.expr).chain(&p.where_);
                rest.for_each(|e| free_vars(e, out));
            }
            Clause::Subquery { imports, query } => {
                if let Imports::Names(names) = imports {
                    out.extend(names.iter().cloned());
                }
                clause_vars(query.all_clauses(), out);
            }
            // The parser allows no other clause in a subquery.
            _ => {}
        }
    }
}

/// Runs `plan` for one outer row; `emit` gets each result as a row of slots.
fn run(
    ctx: &Context<'_, '_>,
    plan: &SubPlan,
    outer: &[Val],
    emit: &mut dyn FnMut(&Part, Row) -> Result<(), Flow>,
) -> Result<(), Flow> {
    // A parallel worker's share is of the outer query's scan, never of one in here.
    let ctx = &Context {
        partition: None,
        ..*ctx
    };
    let mut held = 0i64;
    let mut seen = plan.distinct.then(HashSet::new);
    let mut each = |part: &Part, row: Row, held: &mut i64| {
        if let Some(seen) = &mut seen {
            let key: Row = part.outputs.iter().map(|slot| row[*slot].clone()).collect();
            let bytes = Budget::row_bytes(&key);
            if retain_union_key(seen, key, ctx.budget)?.is_none() {
                return Ok(());
            }
            *held += bytes as i64;
        }
        emit(part, row)
    };
    let result = plan
        .parts
        .iter()
        .try_for_each(|sub| run_part(ctx, sub, outer, &mut held, &mut each));
    // What sorting, grouping and DISTINCT kept for this row goes with it.
    ctx.budget.release(held.max(0) as usize);
    result
}

fn run_part(
    ctx: &Context<'_, '_>,
    sub: &SubPart,
    outer: &[Val],
    held: &mut i64,
    emit: &mut dyn FnMut(&Part, Row, &mut i64) -> Result<(), Flow>,
) -> Result<(), Flow> {
    let _scope = ctx.budget.scope();
    let import = |row: &mut Row| {
        for &slot in &sub.imports {
            row[slot] = outer.get(slot).cloned().unwrap_or(Val::Null);
        }
    };
    let mut first = vec![Val::Null; ctx.vars.len()];
    import(&mut first);
    ctx.budget.row(&first)?;
    let ops = &sub.part.ops;
    let mut input = Rows::from(vec![first]);
    let mut start = 0;
    while let Some(end) = (start..ops.len()).find(|&i| ops[i].blocking()) {
        let Op::Project(projection) = &ops[end] else {
            unreachable!("a subquery only reads")
        };
        let before = ctx.budget.working() as i64;
        let acc = accumulate(ctx, &ops[start..end], projection, &mut || {
            next_row(ctx, &mut input, start > 0 && sub.keeps, &import)
        })?;
        input = acc.finish(ctx)?;
        *held += ctx.budget.working() as i64 - before;
        start = end + 1;
    }
    loop {
        // Reading a spilled result gives its buffers back as it goes.
        let before = ctx.budget.working() as i64;
        let row = next_row(ctx, &mut input, start > 0 && sub.keeps, &import)?;
        *held += ctx.budget.working() as i64 - before;
        let Some(row) = row else { break };
        let _scope = ctx.budget.scope();
        stream(ctx, &ops[start..], row, &mut |row| {
            emit(&sub.part, row, held)
        })?;
    }
    Ok(())
}

/// The next row of `input`; grouping keeps only its own columns, so the imports come back.
fn next_row(
    ctx: &Context<'_, '_>,
    input: &mut Rows,
    again: bool,
    import: &dyn Fn(&mut Row),
) -> Result<Option<Row>, ExecError> {
    let mut row = input.next(ctx.budget)?;
    if let Some(row) = row.as_mut().filter(|_| again) {
        import(row);
    }
    Ok(row)
}

/// `CALL { ... }` for one row: each result row joined to it.
pub(super) fn join(
    ctx: &Context<'_, '_>,
    plan: &SubPlan,
    row: Row,
    emit: &mut Emit<'_>,
) -> Result<(), Flow> {
    run(ctx, plan, &row, &mut |part, mut inner| {
        let _scope = ctx.budget.scope();
        let mut next = row.clone();
        for &slot in &part.outputs {
            next[slot] = std::mem::replace(&mut inner[slot], Val::Null);
        }
        ctx.budget.row(&next)?;
        emit(next)
    })
}

/// The value of a subquery expression for one row.
pub(super) fn value(ctx: &Context<'_, '_>, id: usize, row: &[Val]) -> Result<Val, ExecError> {
    if let Some(pattern) = ctx.vars.bare.get(&id) {
        return super::pattern::exists(ctx, row, pattern, SubqueryId(id)).map(Val::Bool);
    }
    let (kind, plan) = ctx
        .vars
        .subqueries
        .get(&id)
        .ok_or_else(|| semantic("a subquery is not supported here"))?;
    let mut count = 0i64;
    let mut values = vec![];
    let mut held = 0;
    let result = run(ctx, plan, row, &mut |part, mut row| {
        count += 1;
        match kind {
            SubqueryKind::Exists => return Err(Flow::Stop),
            SubqueryKind::Count => {}
            SubqueryKind::Collect => {
                let value = std::mem::replace(&mut row[part.outputs[0]], Val::Null);
                // Room for the vector's slack too, as in a list comprehension.
                let bytes = value.bytes().saturating_add(3 * std::mem::size_of::<Val>());
                ctx.budget.retain(bytes)?;
                held += bytes;
                values.push(value);
            }
        }
        Ok(())
    });
    ctx.budget.release(held);
    match result {
        Ok(()) | Err(Flow::Stop) => {}
        Err(Flow::Error(error)) => return Err(error),
    }
    Ok(match kind {
        SubqueryKind::Exists => Val::Bool(count > 0),
        SubqueryKind::Count => Val::Int(count),
        SubqueryKind::Collect => Val::List(values),
    })
}
