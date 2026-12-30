//! Subqueries: `EXISTS { }`, `COUNT { }`, `COLLECT { }` (also a pattern comprehension) inside
//! expressions and `CALL { }` between clauses. Each is planned once, with the outer variables
//! it reads as bound ones, so a pattern that starts at an outer node is anchored on that node.
//! It then runs once per row with the pattern executor and the projections of any query part.
use super::plan::*;
use super::run::{
    accumulate, clear_caches, finish, retain_union_key, stream, Accumulator, Emit, Env, Flow, Row,
    Rows,
};
use super::val::Val;
use super::*;
use crate::ast::{Batches, Imports, OnError, SetItem, SubqueryKind};
use std::collections::HashSet;
use std::time::Instant;

fn semantic(message: impl Into<String>) -> ExecError {
    ExecError::Semantic(message.into())
}

pub(super) struct SubPlan {
    pub parts: Vec<SubPart>,
    /// Plain `UNION`: each distinct row once.
    distinct: bool,
    /// `IN TRANSACTIONS`.
    pub batches: Option<BatchPlan>,
}

pub(super) struct BatchPlan {
    rows: usize,
    on_error: OnError,
    /// Slot of `REPORT STATUS AS s`.
    status: Option<usize>,
}

impl SubPlan {
    pub fn writes(&self) -> bool {
        self.parts
            .iter()
            .any(|sub| sub.part.ops.iter().any(Op::is_write))
    }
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
    ) -> Result<SubPlan, ExecError> {
        let plan = self.subquery(query, scope, imports, true)?;
        for name in &plan.parts[0].part.columns {
            if scope.insert(name.clone(), Kind::Any).is_some() {
                return Err(semantic(format!(
                    "variable {name} is already declared in the outer scope: return it under another name"
                )));
            }
        }
        Ok(plan)
    }

    pub(super) fn batches(
        &mut self,
        batches: &Batches,
        scope: &mut Scope,
    ) -> Result<BatchPlan, ExecError> {
        let rows = match &batches.rows {
            None => 1000,
            Some(rows) => {
                self.expr(rows, &Scope::new(), false)?;
                eval::limit(rows, self.ctx)
                    .ok()
                    .filter(|rows| *rows > 0)
                    .ok_or_else(|| semantic("OF n ROWS needs a positive integer"))?
            }
        };
        let status = batches.status.as_ref().map(|name| {
            if scope.insert(name.clone(), Kind::Any).is_some() {
                return Err(semantic(format!("variable {name} is already bound")));
            }
            Ok(self.vars.add(name))
        });
        Ok(BatchPlan {
            rows,
            on_error: batches.on_error,
            status: status.transpose()?,
        })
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
            // Procedures that change or export the database stand alone; on a hybrid graph, the
            // checks of the others look at the query's own clauses.
            if let Some(Op::Call { name, .. }) = ops.iter().find(|op| {
                matches!(op, Op::Call { name, .. }
                    if op.blocking() || name == "db.checkpoint" || self.ctx.hybrid.is_some())
            }) {
                return Err(semantic(format!("{name} cannot be called in a subquery")));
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
            batches: None,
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
                patterns.iter().for_each(|p| named(p, out));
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
            Clause::Subquery { imports, query, .. } => {
                if let Imports::Names(names) = imports {
                    out.extend(names.iter().cloned());
                }
                clause_vars(query.all_clauses(), out);
            }
            Clause::Call {
                args,
                yields,
                where_,
                ..
            } => {
                args.iter().chain(where_).for_each(|e| free_vars(e, out));
                out.extend(yields.iter().map(|item| item.alias.clone()));
            }
            Clause::Create(patterns) => patterns.iter().for_each(|p| named(p, out)),
            Clause::Merge {
                pattern,
                on_create,
                on_match,
            } => {
                named(pattern, out);
                set_vars(on_create, out);
                set_vars(on_match, out);
            }
            Clause::Set(items) | Clause::Remove(items) => set_vars(items, out),
            Clause::Delete { targets, .. } => targets.iter().for_each(|e| free_vars(e, out)),
        }
    }
}

fn named(pattern: &Pattern, out: &mut BTreeSet<String>) {
    let mut names = vec![];
    pattern_vars(pattern, &mut names);
    out.extend(names);
    out.extend(pattern.path.clone());
    for (_, e) in pattern.props() {
        free_vars(e, out);
    }
}

fn set_vars(items: &[SetItem], out: &mut BTreeSet<String>) {
    for item in items {
        let (var, value) = match item {
            SetItem::Prop { var, value, .. }
            | SetItem::Replace { var, value }
            | SetItem::Merge { var, value } => (var, Some(value)),
            SetItem::Labels { var, .. } => (var, None),
        };
        out.insert(var.clone());
        value.into_iter().for_each(|e| free_vars(e, out));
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
        let again = start > 0 && sub.keeps;
        let segment = &ops[start..end];
        let shared = match again {
            true => None,
            false => super::parallel::project(ctx, segment, projection, input.held())?,
        };
        input = match shared {
            Some(rows) => rows,
            None => accumulate(ctx, segment, projection, &mut || {
                next_row(ctx, &mut input, again, &import)
            })?
            .finish(ctx)?,
        };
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

/// `CALL { ... }` that writes, once per row: each run reads what the ones before it wrote. One
/// without `RETURN` hands its row on as it is.
pub(super) fn write(
    txn: &mut Txn<'_>,
    env: &Env<'_>,
    plan: &SubPlan,
    rows: Vec<Row>,
    wrote: &mut bool,
) -> Result<Vec<Row>, ExecError> {
    let budget = env.budget;
    let mut out = vec![];
    for row in rows {
        let (held, staged) = (budget.working(), txn.estimated_memory_bytes());
        let scope = budget.scope();
        let mut seen = plan.distinct.then(HashSet::new);
        let mut found = vec![];
        for sub in &plan.parts {
            for produced in write_part(txn, env, sub, &row, wrote)? {
                let produced = match &mut seen {
                    Some(seen) => retain_union_key(seen, produced, budget)?,
                    None => Some(produced),
                };
                found.extend(produced);
            }
        }
        drop(scope);
        // What the run kept goes with its row; what it staged stays until the commit.
        budget.release(budget.working().saturating_sub(held));
        budget.charge(txn.estimated_memory_bytes().saturating_sub(staged))?;
        let part = &plan.parts[0].part;
        if part.columns.is_empty() {
            out.push(row);
            continue;
        }
        for produced in found {
            let mut next = row.clone();
            for (&slot, value) in part.outputs.iter().zip(produced) {
                next[slot] = value;
            }
            budget.retain_row(&next)?;
            out.push(next);
        }
    }
    Ok(out)
}

/// `CALL { ... } IN TRANSACTIONS`: runs `segment` over `input` and the subquery over what comes
/// out of it, a batch at a time, each in a transaction of its own that commits before the next
/// begins. The rows before it are read from the snapshot of `txn`; it then moves to one that
/// has every batch. Without `keep` the rows go nowhere, and are not kept.
pub(super) fn in_transactions(
    txn: &mut Txn<'_>,
    env: &Env<'_>,
    segment: &[Op],
    plan: &SubPlan,
    mut input: Rows,
    keep: bool,
) -> Result<Rows, ExecError> {
    let batches = plan.batches.as_ref().expect("a subquery in transactions");
    let (db, budget) = (txn.database(), env.budget);
    let reader = std::mem::replace(txn, db.begin());
    let ctx = &env.ctx(&reader);
    let mut catalog = reader.get(Cf::Meta, b"catalog")?;
    // The rows before it and the batches read different snapshots: a cache each.
    let mut own = Env {
        newer: env.newer.clone(),
        cache: NodeCache::default(),
        in_sets: eval::InSets::new(env.param_vals),
        ..*env
    };
    let everything = ProjectPlan {
        items: vec![],
        aggregate: None,
        distinct: false,
        order: vec![],
        skip: None,
        limit: None,
        where_: None,
        presorted: false,
        by_entity: false,
        page: None,
    };
    let mut out = Accumulator::new(&everything, ctx)?;
    let mut changes = Changes::default();
    let mut stopped = false;
    let mut began = Instant::now();
    let mut commit = |rows: &[Row]| -> Result<(Vec<Row>, u64), ExecError> {
        let mut again = 0;
        let turn = Instant::now() + brainwire_store::txn::TURN;
        let turn = budget.deadline().map_or(turn, |end| turn.min(end));
        let mut txn = db.begin();
        loop {
            follow(&txn, &mut catalog, &mut own)?;
            let _scope = budget.scope();
            let mut wrote = false;
            let done = write(&mut txn, &own, plan, rows.to_vec(), &mut wrote)?;
            // What a commit takes: see `reserve_write_materialization`.
            budget.charge(txn.estimated_memory_bytes().saturating_mul(3))?;
            let made = txn.take_changes();
            if !wrote {
                return Ok((done, 0));
            }
            txn.depend(Cf::Meta, b"catalog");
            // Another writer has these nodes, or changed them: this batch, and only it, runs
            // again after it.
            if again < 10 && !txn.claim() {
                again += 1;
                txn = txn.restart(turn, &|| budget.check_deadline().is_err());
                budget.check_deadline()?;
                continue;
            }
            match txn.commit().map_err(ExecError::from) {
                Ok(sequence) => {
                    changes.add(&made);
                    return Ok((done, sequence));
                }
                Err(ExecError::Conflict) if again < 10 => {
                    again += 1;
                    txn = db.begin();
                }
                Err(error) => return Err(error),
            }
        }
    };
    let mut flush = |rows: Vec<Row>| -> Result<(), ExecError> {
        let held = budget.working();
        let result = if stopped { None } else { Some(commit(&rows)) };
        let (mut done, started, committed, error) = match result {
            Some(Ok((done, sequence))) => (done, true, Some(sequence), None),
            Some(Err(error))
                if batches.on_error == OnError::Fail
                    || matches!(
                        error,
                        ExecError::TimedOut | ExecError::Graph(GraphError::Store(_))
                    ) =>
            {
                return Err(error);
            }
            // The rows go on without what the subquery would have returned.
            failed => {
                stopped = batches.on_error == OnError::Break;
                (rows, failed.is_some(), None, failed.and_then(Result::err))
            }
        };
        budget.release(budget.working().saturating_sub(held));
        // The execution timeout is for one batch: what is committed is not lost to it.
        budget.extend_deadline(began.elapsed());
        began = Instant::now();
        if !keep {
            return Ok(());
        }
        if let Some(slot) = batches.status {
            let text = |text: Option<String>| text.map_or(Val::Null, Val::Str);
            let status = Val::Map(BTreeMap::from([
                ("started".into(), Val::Bool(started)),
                ("committed".into(), Val::Bool(committed.is_some())),
                (
                    "transactionId".into(),
                    text(committed.map(|n| n.to_string())),
                ),
                ("errorMessage".into(), text(error.map(|e| e.to_string()))),
            ]));
            done.iter_mut().for_each(|row| row[slot] = status.clone());
        }
        done.into_iter()
            .try_for_each(|row| finish(out.push(ctx, row)))
    };
    let mut waiting: Vec<Row> = vec![];
    let mut bytes = 0;
    while let Some(row) = input.next(budget)? {
        finish(stream(ctx, segment, row, &mut |row| {
            budget.retain_row(&row)?;
            bytes += Budget::row_bytes(&row);
            waiting.push(row);
            if waiting.len() == batches.rows {
                budget.release(std::mem::take(&mut bytes));
                flush(std::mem::take(&mut waiting))?;
            }
            Ok(())
        }))?;
    }
    if !waiting.is_empty() {
        budget.release(bytes);
        flush(waiting)?;
    }
    let out = out.finish(ctx)?;
    *txn = db.begin();
    if keep {
        follow(txn, &mut catalog, &mut own)?;
        if let Some(newer) = own.newer.take() {
            // Only a second subquery of the query finds a different one here.
            let newer = env.newer.get_or_init(|| newer.clone()) == &newer;
            newer.then_some(()).ok_or(ExecError::Conflict)?;
        }
    }
    txn.add_changes(&changes);
    Ok(out)
}

/// Goes on with the catalog `txn` reads when only indexes changed since `seen`, or types and
/// properties were added: an access by an index that is gone reads the label instead, and a
/// write keeps the entries of a new one.
fn follow(txn: &Txn<'_>, seen: &mut Option<Vec<u8>>, env: &mut Env<'_>) -> Result<(), ExecError> {
    let now = txn.get(Cf::Meta, b"catalog")?;
    if now == *seen {
        return Ok(());
    }
    let newer = super::load_catalog(txn)?;
    // ponytail: any other change ends the query; plan it again if that is asked for.
    if env.hybrid.is_some() || !newer.extends(env.catalog()) {
        return Err(ExecError::Conflict);
    }
    env.newer = std::sync::Arc::unwrap_or_clone(newer).into();
    *seen = now;
    Ok(())
}

/// [`run_part`] for a part that may write: the values of its columns.
fn write_part(
    txn: &mut Txn<'_>,
    env: &Env<'_>,
    sub: &SubPart,
    outer: &[Val],
    wrote: &mut bool,
) -> Result<Vec<Row>, ExecError> {
    let import = |row: &mut Row| {
        for &slot in &sub.imports {
            row[slot] = outer[slot].clone();
        }
    };
    let mut first = vec![Val::Null; env.vars.len()];
    import(&mut first);
    env.budget.row(&first)?;
    let ops = &sub.part.ops;
    let mut input = Rows::from(vec![first]);
    let mut start = 0;
    loop {
        clear_caches(env);
        let end = (start..ops.len()).find(|&i| ops[i].blocking());
        let again = start > 0 && sub.keeps;
        let segment = &ops[start..end.unwrap_or(ops.len())];
        if let Some(Op::Project(projection)) = end.map(|end| &ops[end]) {
            let ctx = &env.ctx(txn);
            let acc = accumulate(ctx, segment, projection, &mut || {
                next_row(ctx, &mut input, again, &import)
            })?;
            input = acc.finish(ctx)?;
        } else {
            let mut rows = vec![];
            let ctx = &env.ctx(txn);
            while let Some(row) = next_row(ctx, &mut input, again, &import)? {
                finish(stream(ctx, segment, row, &mut |mut row| {
                    if end.is_none() {
                        row = sub.part.outputs.iter().map(|&at| row[at].clone()).collect();
                    }
                    env.budget.retain_row(&row)?;
                    rows.push(row);
                    Ok(())
                }))?;
            }
            let Some(end) = end else {
                return Ok(rows);
            };
            input = super::write::apply(txn, env, &ops[end], rows, wrote)?.into();
        }
        start = end.expect("the last segment returned") + 1;
    }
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
        SubqueryKind::Collect => Val::List(values.into()),
    })
}
