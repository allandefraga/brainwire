//! Expression evaluation over a slot row.
use super::val::{compare, equals, PathVal, Val};
use super::*;
use crate::strict;
use std::cmp::Ordering;
use std::collections::{BTreeSet, HashMap, HashSet};
use std::hash::{BuildHasher, Hasher};

/// A value of a type the operator or function does not take.
pub(super) fn mismatch(message: impl Into<String>) -> ExecError {
    ExecError::statement(TYPE, message)
}

fn semantic(message: impl Into<String>) -> ExecError {
    ExecError::Semantic(message.into())
}

// Admission estimate includes bounded compiler/cache work, not allocator RSS.
const REGEX_TEMPORARY_BYTES: usize = 1 << 20;
const REGEX_PATTERN_BYTES: usize = 4096;
const REGEX_PROGRAM_BYTES: usize = 64 << 10;

#[cfg(test)]
std::thread_local! { static REGEX_COMPILATIONS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) }; }

mod fns_parity;

/// Admits `bytes` of a value before any of it is allocated: every function and operator that
/// builds something as large as the caller's data asks here first. [`call`] and [`arith`] end the
/// admission with their scope and charge the finished value in its place, so `bytes` is what that
/// value takes and never more.
fn admit(ctx: &Context<'_, '_>, bytes: usize) -> Result<(), ExecError> {
    ctx.budget.charge(bytes)?;
    ctx.budget.check_deadline()
}

/// A copy of `s`, admitted first.
fn copy(s: &str, ctx: &Context<'_, '_>) -> Result<Val, ExecError> {
    admit(ctx, s.len())?;
    Ok(Val::Str(s.to_owned()))
}

/// A text whose length is known only at its end. Its buffer is admitted each time before it
/// grows, to at most twice the text.
struct Growing<'t, 'c, 'b> {
    out: String,
    ctx: &'t Context<'c, 'b>,
}
impl<'t, 'c, 'b> Growing<'t, 'c, 'b> {
    fn new(ctx: &'t Context<'c, 'b>) -> Self {
        Self {
            out: String::new(),
            ctx,
        }
    }
    fn push(&mut self, s: &str) -> Result<(), ExecError> {
        let (length, capacity) = (self.out.len() + s.len(), self.out.capacity());
        if length > capacity {
            let grown = length.max(capacity.saturating_mul(2));
            admit(self.ctx, grown - capacity)?;
            self.out.reserve_exact(grown - self.out.len());
        }
        self.out.push_str(s);
        Ok(())
    }
    fn done(mut self) -> Val {
        self.out.shrink_to_fit();
        Val::Str(self.out)
    }
}

fn compile_regex(pattern: &str) -> Result<regex_automata::meta::Regex, ExecError> {
    compile_regex_mode(pattern, true)
}

/// `anchored`: match the whole text (`=~`); otherwise search for matches inside it.
fn compile_regex_mode(
    pattern: &str,
    anchored: bool,
) -> Result<regex_automata::meta::Regex, ExecError> {
    #[cfg(test)]
    REGEX_COMPILATIONS.with(|count| count.set(count.get() + 1));
    // Validate before adding anchors: raw text could escape the wrapper or
    // consume its closing delimiter with an extended-mode trailing comment.
    // Printing the parsed AST removes comments while preserving literal escapes.
    let parsed = regex_syntax::ast::parse::ParserBuilder::new()
        .nest_limit(64)
        .octal(false)
        .build()
        .parse(pattern)
        .map_err(|_| semantic("invalid or unsupported regular expression"))?;
    let pattern = if anchored {
        format!(r"\A(?:{parsed})\z")
    } else {
        format!("(?:{parsed})")
    };
    regex_automata::meta::Regex::builder()
        .configure(
            regex_automata::meta::Regex::config()
                .nfa_size_limit(Some(REGEX_PROGRAM_BYTES))
                .onepass_size_limit(Some(REGEX_PROGRAM_BYTES))
                .hybrid_cache_capacity(REGEX_PROGRAM_BYTES)
                .dfa(false)
                .backtrack(false)
                .utf8_empty(true),
        )
        .syntax(
            regex_automata::util::syntax::Config::new()
                .nest_limit(64)
                .utf8(true),
        )
        .build(&pattern)
        .map_err(|_| semantic("invalid, unsupported or oversized regular expression"))
}

fn regex_match(text: &str, pattern: &str, ctx: &Context<'_, '_>) -> Result<bool, ExecError> {
    if pattern.len() > REGEX_PATTERN_BYTES {
        return Err(semantic(
            "regular expression exceeds the 4096-byte pattern limit",
        ));
    }
    ctx.budget.check_deadline()?;
    if let Some(matches) = ctx.budget.cached_regex_match(pattern, text) {
        ctx.budget.check_deadline()?;
        return Ok(matches);
    }
    let credit = REGEX_TEMPORARY_BYTES + pattern.len() + 256;
    if ctx.budget.regex_cache_empty() && ctx.budget.try_retain_cache(credit, 0)? {
        let regex = compile_regex(pattern)?;
        ctx.budget.check_deadline()?;
        let matches = regex.is_match(text.as_bytes());
        ctx.budget.store_regex(pattern.to_owned(), regex, credit);
        ctx.budget.check_deadline()?;
        return Ok(matches);
    }
    // No room to keep it: the other pattern kept for speed must not take the room to compile it.
    ctx.budget.drop_search_regex();
    let _scope = ctx.budget.scope();
    ctx.budget.charge(REGEX_TEMPORARY_BYTES)?;
    let regex = compile_regex(pattern)?;
    ctx.budget.check_deadline()?;
    let matches = regex.is_match(text.as_bytes());
    ctx.budget.check_deadline()?;
    Ok(matches)
}

/// Out of line: inlined into `eval` it would grow the stack frame of every nested call.
#[inline(never)]
fn text_match(a: Val, op: TextOp, b: Val, ctx: &Context<'_, '_>) -> Result<Val, ExecError> {
    Ok(match (a, b) {
        (Val::Str(a), Val::Str(b)) => Val::Bool(match op {
            TextOp::StartsWith => a.starts_with(&b),
            TextOp::EndsWith => a.ends_with(&b),
            TextOp::Contains => a.contains(&b),
            TextOp::Regex => regex_match(&a, &b, ctx)?,
        }),
        // A bad pattern fails whatever the left side holds.
        (_, Val::Str(b)) if op == TextOp::Regex => {
            regex_match("", &b, ctx)?;
            Val::Null
        }
        _ => Val::Null,
    })
}

/// Fails on a regular expression no row can change, before any row is read: whether the
/// query fails must not depend on a row that holds a text to match.
pub(super) fn check_regexes(expr: &Expr, ctx: &Context<'_, '_>) -> Result<(), ExecError> {
    match expr {
        Expr::Text(_, TextOp::Regex, pattern) => check_regex(pattern, true, ctx)?,
        Expr::Call { name, args, .. }
            if args.len() > 1 && (name == "string.matchregex" || name == "string.replaceregex") =>
        {
            check_regex(&args[1], false, ctx)?
        }
        Expr::Exists(pattern, _) => {
            for (_, value) in pattern.props() {
                check_regexes(value, ctx)?;
            }
        }
        _ => {}
    }
    expr.children()
        .into_iter()
        .try_for_each(|child| check_regexes(child, ctx))
}

/// Out of line, so a deep expression does not hold this frame at every level.
#[inline(never)]
fn check_regex(pattern: &Expr, anchored: bool, ctx: &Context<'_, '_>) -> Result<(), ExecError> {
    if !plan::row_independent(pattern) {
        return Ok(());
    }
    // Any other problem of the pattern expression is reported where it is evaluated.
    let Ok(Val::Str(pattern)) = eval(pattern, &[], ctx) else {
        return Ok(());
    };
    if !anchored {
        fns_parity::check_length(&pattern)?;
        fns_parity::search_regex(&pattern, ctx.budget)?;
    } else if ctx.budget.regex_cache_empty() || pattern.len() > REGEX_PATTERN_BYTES {
        regex_match("", &pattern, ctx)?;
    } else if !ctx.budget.holds_regex(&pattern) {
        let _scope = ctx.budget.scope();
        ctx.budget.charge(REGEX_TEMPORARY_BYTES)?;
        compile_regex(&pattern)?;
    }
    Ok(())
}

pub(super) fn type_error(what: &str, value: &Val) -> ExecError {
    mismatch(format!("{what} does not accept {}", value.type_name()))
}

pub(super) fn truth(value: Option<bool>) -> Val {
    value.map(Val::Bool).unwrap_or(Val::Null)
}

/// `true`, `false` or unknown (`None`) for a predicate result.
pub(super) fn boolean(value: Val) -> Result<Option<bool>, ExecError> {
    match value {
        Val::Null => Ok(None),
        Val::Bool(b) => Ok(Some(b)),
        other => Err(mismatch(format!(
            "expected boolean or null, found {}",
            other.type_name()
        ))),
    }
}

/// Evaluate a row-independent expression (procedure arguments, SKIP, LIMIT).
pub(super) fn constant(expr: &Expr, ctx: &Context<'_, '_>) -> Result<Value, ExecError> {
    eval(expr, &[], ctx)?.into_value()
}

/// Neo4j's error for an integer division or modulo by zero.
pub(super) fn by_zero() -> ExecError {
    ExecError::statement(ARITHMETIC, "/ by zero")
}

pub(super) fn predicate(
    expr: &Expr,
    row: &[Val],
    ctx: &Context<'_, '_>,
) -> Result<bool, ExecError> {
    Ok(boolean(eval(expr, row, ctx)?)? == Some(true))
}

fn var<'r>(name: &str, row: &'r [Val], ctx: &Context<'_, '_>) -> Result<&'r Val, ExecError> {
    ctx.vars
        .slot(name)
        .and_then(|slot| row.get(slot))
        .ok_or_else(|| semantic(format!("unknown variable {name}")))
}

/// Bind `name` in a copy of `row` (list comprehension and reduce scopes).
fn with_var(
    row: &[Val],
    name: &str,
    value: Val,
    ctx: &Context<'_, '_>,
) -> Result<Vec<Val>, ExecError> {
    let slot = ctx
        .vars
        .slot(name)
        .ok_or_else(|| semantic(format!("unknown variable {name}")))?;
    // Admit the deep copy and any slot-vector growth before allocating either.
    ctx.budget.row(row)?;
    if slot >= row.len() {
        ctx.budget.charge(
            slot.saturating_add(1)
                .max(row.len().saturating_mul(2))
                .max(4)
                .saturating_mul(std::mem::size_of::<Val>()),
        )?;
    }
    let mut next = row.to_vec();
    if next.len() <= slot {
        next.resize(slot + 1, Val::Null);
    }
    next[slot] = value;
    Ok(next)
}

/// `a < b <= c`: like the `AND` of its pairs, with each operand evaluated once. Out of line:
/// `eval` recurses, and its frame must stay small.
#[inline(never)]
fn chain(
    first: &Expr,
    rest: &[(CmpOp, Expr)],
    row: &[Val],
    ctx: &Context<'_, '_>,
) -> Result<Val, ExecError> {
    let mut left = eval(first, row, ctx)?;
    let mut all = Some(true);
    for (op, right) in rest {
        let right = eval(right, row, ctx)?;
        all = match (all, cmp(&left, *op, &right)) {
            (Some(false), _) | (_, Some(false)) => Some(false),
            (Some(true), Some(true)) => Some(true),
            _ => None,
        };
        left = right;
    }
    Ok(truth(all))
}

pub(super) fn eval(expr: &Expr, row: &[Val], ctx: &Context<'_, '_>) -> Result<Val, ExecError> {
    let value = match expr {
        Expr::Literal(v) => {
            ctx.budget.charge(budget::value_bytes(v))?;
            Val::from(v)
        }
        Expr::Param(name) => {
            if let Some(value) = ctx.param_vals.and_then(|vals| vals.get(name)) {
                ctx.budget.charge(value.bytes())?;
                return Ok(value.clone());
            }
            let value = ctx
                .params
                .get(name)
                .ok_or_else(|| ExecError::ParameterMissing(name.clone()))?;
            ctx.budget.charge(budget::value_bytes(value))?;
            Val::from(value)
        }
        Expr::Var(name) => {
            let value = var(name, row, ctx)?;
            ctx.budget.charge(value.bytes())?;
            return Ok(value.clone());
        }
        Expr::Prop(base, name) => match base.as_ref() {
            // Read through a variable without copying the whole map or row value.
            Expr::Var(variable) => borrowed_property(var(variable, row, ctx)?, name, ctx)?,
            base => property(eval(base, row, ctx)?, name, ctx)?,
        },
        Expr::Call {
            name,
            distinct: _,
            args,
        } => return call(name, args, row, ctx),
        Expr::CountStar => {
            return Err(ExecError::Unsupported(
                "aggregates are only supported in WITH and RETURN items".into(),
            ));
        }
        Expr::List(items) => Val::List(
            items
                .iter()
                .map(|e| eval(e, row, ctx))
                .collect::<Result<_, _>>()?,
        ),
        Expr::Map(items) => Val::Map(
            items
                .iter()
                .map(|(k, e)| Ok((k.clone(), eval(e, row, ctx)?)))
                .collect::<Result<_, ExecError>>()?,
        ),
        Expr::Cmp(a, op, b) => {
            let (a, b) = (eval(a, row, ctx)?, eval(b, row, ctx)?);
            return Ok(truth(cmp(&a, *op, &b)));
        }
        Expr::Chain(first, rest) => return chain(first, rest, row, ctx),
        Expr::Arith(a, op, b) => arith(eval(a, row, ctx)?, *op, eval(b, row, ctx)?, ctx)?,
        Expr::Neg(a) => match eval(a, row, ctx)? {
            Val::Null => Val::Null,
            Val::Int(i) => Val::Int(
                i.checked_neg()
                    .ok_or_else(|| ExecError::statement(ARITHMETIC, "integer overflow"))?,
            ),
            Val::Float(f) => Val::Float(-f),
            other => return Err(type_error("unary minus", &other)),
        },
        Expr::Text(a, op, b) => text_match(eval(a, row, ctx)?, *op, eval(b, row, ctx)?, ctx)?,
        Expr::IsNull(a, negated) => {
            let null = eval(a, row, ctx)?.is_null();
            Val::Bool(null != *negated)
        }
        Expr::In(a, b) => {
            let value = eval(a, row, ctx)?;
            // Nor is the list of a variable.
            if let Expr::Var(name) = b.as_ref() {
                return is_member(&value, var(name, row, ctx)?, ctx);
            }
            // A parameter list is borrowed, not copied, for every row.
            if let Expr::Param(name) = b.as_ref() {
                if let Some(list) = ctx.param_vals.and_then(|vals| vals.get(name)) {
                    if let (Val::Str(text), Some(sets), Val::List(items)) =
                        (&value, ctx.in_sets, list)
                    {
                        if let Some(found) = sets.contains(name, items, text, ctx.budget)? {
                            return Ok(found);
                        }
                    }
                    return is_member(&value, list, ctx);
                }
            }
            is_member(&value, &eval(b, row, ctx)?, ctx)?
        }
        Expr::And(a, b) | Expr::Or(a, b) | Expr::Xor(a, b) => {
            // Evaluate both operands: invalid operand types must not be hidden by short circuiting.
            let a = boolean(eval(a, row, ctx)?)?;
            let b = boolean(eval(b, row, ctx)?)?;
            truth(match expr {
                Expr::And(..) => match (a, b) {
                    (Some(false), _) | (_, Some(false)) => Some(false),
                    (Some(true), Some(true)) => Some(true),
                    _ => None,
                },
                Expr::Or(..) => match (a, b) {
                    (Some(true), _) | (_, Some(true)) => Some(true),
                    (Some(false), Some(false)) => Some(false),
                    _ => None,
                },
                _ => a.zip(b).map(|(a, b)| a != b),
            })
        }
        Expr::Not(a) => truth(boolean(eval(a, row, ctx)?)?.map(|v| !v)),
        Expr::HasLabels(a, labels) => match eval(a, row, ctx)? {
            Val::Null => Val::Null,
            Val::Node(id) => {
                let label = graph::label_of(ctx, id)?;
                Val::Bool(labels.iter().all(|l| *l == *label))
            }
            Val::Rel(rel) => {
                let ty = graph::type_of(ctx, &rel)?;
                Val::Bool(labels.iter().all(|l| *l == *ty))
            }
            other => return Err(type_error("a label predicate", &other)),
        },
        Expr::Index(base, index) => match base.as_ref() {
            Expr::Var(name) => borrowed_index(var(name, row, ctx)?, eval(index, row, ctx)?, ctx)?,
            _ => index_value(eval(base, row, ctx)?, eval(index, row, ctx)?, ctx)?,
        },
        Expr::Slice(base, from, to) => {
            let base = eval(base, row, ctx)?;
            let bound = |e: &Option<Box<Expr>>| -> Result<Option<Val>, ExecError> {
                e.as_ref().map(|e| eval(e, row, ctx)).transpose()
            };
            slice(base, bound(from)?, bound(to)?, ctx)?
        }
        Expr::Case {
            operand,
            whens,
            otherwise,
        } => {
            let operand = operand.as_ref().map(|e| eval(e, row, ctx)).transpose()?;
            for (when, then) in whens {
                let hit = match &operand {
                    Some(value) => equals(value, &eval(when, row, ctx)?) == Some(true),
                    None => predicate(when, row, ctx)?,
                };
                if hit {
                    return eval(then, row, ctx);
                }
            }
            match otherwise {
                Some(e) => return eval(e, row, ctx),
                None => Val::Null,
            }
        }
        Expr::ListComp { .. }
        | Expr::Quantifier { .. }
        | Expr::Reduce { .. }
        | Expr::MapProjection { .. } => return over_items(expr, row, ctx),
        Expr::Exists(pattern, at) => Val::Bool(pattern::exists(ctx, row, pattern, *at)?),
        Expr::Subquery { id, .. } => subquery::value(ctx, id.0, row)?,
    };
    ctx.budget.charge(value.bytes())?;
    Ok(value)
}

/// The expressions that bind a variable per item. Their locals stay out of the frame of [`eval`],
/// which every level of a nested expression pays for.
#[inline(never)]
fn over_items(expr: &Expr, row: &[Val], ctx: &Context<'_, '_>) -> Result<Val, ExecError> {
    let value = match expr {
        Expr::ListComp {
            var,
            list,
            filter,
            map,
        } => {
            // Input and accumulated output are live during construction. Replace
            // those credits with the completed value's generic charge below.
            let _scope = ctx.budget.scope();
            let items = match eval(list, row, ctx)? {
                Val::Null => return Ok(Val::Null),
                Val::List(items) => items,
                other => return Err(type_error("a list comprehension", &other)),
            };
            let mut out = Vec::new();
            for item in items {
                let mapped = {
                    let _scope = ctx.budget.scope();
                    ctx.budget.charge(item.bytes())?;
                    let scoped = with_var(row, var, item.clone(), ctx)?;
                    if let Some(filter) = filter {
                        if !predicate(filter, &scoped, ctx)? {
                            continue;
                        }
                    }
                    match map {
                        Some(map) => eval(map, &scoped, ctx)?,
                        None => item,
                    }
                };
                // The selected value survives the binding scope. Keep its credit
                // and allow for Vec slack/reallocation before appending it.
                ctx.budget.charge(
                    mapped
                        .bytes()
                        .saturating_add(3 * std::mem::size_of::<Val>()),
                )?;
                out.push(mapped);
            }
            Val::List(out.into())
        }
        Expr::Quantifier {
            kind,
            var,
            list,
            predicate: test,
        } => {
            let items = match eval(list, row, ctx)? {
                Val::Null => return Ok(Val::Null),
                Val::List(items) => items,
                other => return Err(type_error("a list predicate", &other)),
            };
            let (mut hits, mut misses, mut unknown) = (0usize, 0usize, false);
            for item in &items {
                let _scope = ctx.budget.scope();
                ctx.budget.tick()?;
                ctx.budget.charge(item.bytes())?;
                let scoped = with_var(row, var, item.clone(), ctx)?;
                match boolean(eval(test, &scoped, ctx)?)? {
                    Some(true) => hits += 1,
                    Some(false) => misses += 1,
                    None => unknown = true,
                }
            }
            truth(match kind {
                Quantifier::All if misses > 0 => Some(false),
                Quantifier::Any | Quantifier::None if hits > 0 => Some(*kind == Quantifier::Any),
                Quantifier::Single if hits > 1 => Some(false),
                _ if unknown => None,
                Quantifier::All => Some(true),
                Quantifier::Any => Some(false),
                Quantifier::None => Some(true),
                Quantifier::Single => Some(hits == 1),
            })
        }
        Expr::Reduce {
            acc,
            init,
            var,
            list,
            expr,
        } => {
            let mut value = eval(init, row, ctx)?;
            let items = match eval(list, row, ctx)? {
                Val::Null => return Ok(Val::Null),
                Val::List(items) => items,
                other => return Err(type_error("reduce", &other)),
            };
            for item in items {
                let _scope = ctx.budget.scope();
                // The previous accumulator survives the preceding iteration's
                // scope; account for it while producing its replacement.
                ctx.budget.charge(value.bytes())?;
                let scoped = with_var(row, acc, value, ctx)?;
                let scoped = with_var(&scoped, var, item, ctx)?;
                value = eval(expr, &scoped, ctx)?;
            }
            value
        }
        Expr::MapProjection { var: name, items } => {
            let _scope = ctx.budget.scope();
            let base = var(name, row, ctx)?;
            if base.is_null() {
                return Ok(Val::Null);
            }
            let mut out = BTreeMap::new();
            for item in items {
                match item {
                    MapItem::Prop(key) => {
                        let value = borrowed_property(base, key, ctx)?;
                        ctx.budget
                            .charge(key.len().saturating_add(128).saturating_add(value.bytes()))?;
                        out.insert(key.clone(), value);
                    }
                    MapItem::AllProps => {
                        if let Val::Map(all) = properties(base, ctx)? {
                            for (key, value) in all {
                                ctx.budget.charge(
                                    key.len().saturating_add(128).saturating_add(value.bytes()),
                                )?;
                                out.insert(key, value);
                            }
                        }
                    }
                    MapItem::Entry(key, e) => {
                        let value = eval(e, row, ctx)?;
                        ctx.budget.charge(key.len().saturating_add(128))?;
                        out.insert(key.clone(), value);
                    }
                }
            }
            Val::Map(out)
        }
        _ => return Err(semantic("not an expression over items")),
    };
    ctx.budget.charge(value.bytes())?;
    Ok(value)
}

/// Borrow the owner and admit the selected value before copying its payload.
fn borrowed_property(base: &Val, name: &str, ctx: &Context<'_, '_>) -> Result<Val, ExecError> {
    match base {
        Val::Map(map) => match map.get(name) {
            Some(value) => {
                let _scope = ctx.budget.scope();
                ctx.budget.charge(value.bytes())?;
                Ok(value.clone())
            }
            None => Ok(Val::Null),
        },
        Val::Node(id) => Ok(Val::from(graph::node_property(ctx, *id, name)?)),
        Val::Rel(edge) => Ok(Val::from(graph::edge_property(ctx, edge, name)?)),
        Val::Temporal(t) => temporal::component(t, name),
        Val::Null => Ok(Val::Null),
        other => Err(mismatch(format!(
            "property access needs a node, relationship or map, found {}",
            other.type_name()
        ))),
    }
}

pub(super) fn property(base: Val, name: &str, ctx: &Context<'_, '_>) -> Result<Val, ExecError> {
    Ok(match base {
        Val::Node(id) => Val::from(graph::node_property(ctx, id, name)?),
        Val::Rel(edge) => Val::from(graph::edge_property(ctx, &edge, name)?),
        Val::Map(mut map) => map.remove(name).unwrap_or(Val::Null),
        Val::Temporal(t) => temporal::component(&t, name)?,
        Val::Null => Val::Null,
        other => {
            return Err(mismatch(format!(
                "property access needs a node, relationship or map, found {}",
                other.type_name()
            )));
        }
    })
}

fn properties(base: &Val, ctx: &Context<'_, '_>) -> Result<Val, ExecError> {
    Ok(match base {
        Val::Node(id) => {
            let mut props = graph::node_out(ctx, *id)?.props;
            // Virtual identity remains available explicitly and in whole-node output.
            props.remove("entity_id");
            Val::from(Value::Map(props))
        }
        Val::Rel(edge) => Val::from(Value::Map(graph::edge_props(ctx, edge)?)),
        Val::Map(map) => {
            let _scope = ctx.budget.scope();
            ctx.budget.charge(base.bytes())?;
            Val::Map(map.clone())
        }
        Val::Null => Val::Null,
        other => return Err(type_error("properties", other)),
    })
}

pub(super) fn cmp(a: &Val, op: CmpOp, b: &Val) -> Option<bool> {
    if a.is_null() || b.is_null() {
        return None;
    }
    match op {
        CmpOp::Eq => equals(a, b),
        CmpOp::Ne => equals(a, b).map(|eq| !eq),
        _ => {
            // Lists compare element-wise; other cross-type comparisons are unknown. NaN is a
            // number that orders against no number: false, not unknown.
            let numbers = |a: &Val, b: &Val| {
                matches!(
                    (a, b),
                    (Val::Int(_) | Val::Float(_), Val::Int(_) | Val::Float(_))
                )
            };
            let Some(ord) = compare(a, b) else {
                return numbers(a, b).then_some(false);
            };
            // Durations are only equal or not: `<=` of equal ones is true, `<` is unknown.
            let durations = matches!(
                (a, b),
                (
                    Val::Temporal(brainwire_core::temporal::Temporal::Duration { .. }),
                    Val::Temporal(brainwire_core::temporal::Temporal::Duration { .. })
                )
            );
            if durations && matches!(op, CmpOp::Lt | CmpOp::Gt) {
                return None;
            }
            Some(match op {
                CmpOp::Lt => ord.is_lt(),
                CmpOp::Le => ord.is_le(),
                CmpOp::Gt => ord.is_gt(),
                _ => ord.is_ge(),
            })
        }
    }
}

/// Lists at least this long may be probed through a hash index.
const IN_SET_MIN: usize = 32;

/// Probes answered by a linear scan before a list is indexed. Building the
/// index costs about as much as 15 scans of a short list, so a list probed
/// only a few times (a point query) never pays for it.
const IN_SET_PROBES: usize = 16;

/// Hash index over the members of one list: chains of positions, keyed by the member's hash,
/// so nothing is copied from the list.
struct ListIndex {
    hasher: std::hash::RandomState,
    head: HashMap<u64, u32>,
    next: Vec<u32>,
    has_null: bool,
    /// What the budget retains for it.
    credit: usize,
}

struct InSlot {
    probes: std::sync::atomic::AtomicUsize,
    /// `None` once the budget refused the index: callers keep scanning.
    index: std::sync::OnceLock<Option<ListIndex>>,
    /// Index builds attempted (the charge is taken once per build).
    builds: std::sync::atomic::AtomicUsize,
}

/// Hash indexes of large `IN $param` lists, shared by every worker of one
/// query. The slots are created with the query; an index is built by the
/// first probe past `IN_SET_PROBES` and charged to that probe's budget.
/// Only string probes use it, and the answer matches `membership`: a string
/// equals another string only, and a null member makes a miss unknown.
#[derive(Default)]
pub(super) struct InSets(HashMap<String, InSlot>);

impl ListIndex {
    /// An optional cache: `None` when the budget does not admit it, and the
    /// caller scans the list as it would without an index.
    fn build(items: &[Val], budget: &Budget<'_>) -> Result<Option<Self>, ExecError> {
        // Head table, chain and slack, per member.
        let credit = items.len().saturating_mul(48).saturating_add(256);
        if !budget.try_retain_cache(credit, 0)? {
            return Ok(None);
        }
        let mut index = ListIndex {
            hasher: Default::default(),
            head: HashMap::new(),
            next: vec![u32::MAX; items.len()],
            has_null: false,
            credit,
        };
        for (i, item) in items.iter().enumerate() {
            if i % 8192 == 0 {
                budget.tick()?;
            }
            if item.is_null() {
                index.has_null = true;
                continue;
            }
            let slot = index.head.entry(index.hash(item)).or_insert(u32::MAX);
            index.next[i] = std::mem::replace(slot, i as u32);
        }
        Ok(Some(index))
    }

    fn hash(&self, value: &Val) -> u64 {
        let mut state = self.hasher.build_hasher();
        val::hash_val(value, &mut state);
        state.finish()
    }

    /// What [`membership`] answers for a value with no null inside, given its hash and which
    /// members it equals.
    fn find(&self, items: &[Val], hash: u64, equal: impl Fn(&Val) -> bool) -> Val {
        let mut at = self.head.get(&hash).copied().unwrap_or(u32::MAX);
        while at != u32::MAX {
            if equal(&items[at as usize]) {
                return Val::Bool(true);
            }
            at = self.next[at as usize];
        }
        truth(if self.has_null { None } else { Some(false) })
    }
}

impl InSets {
    #[cfg(test)]
    fn builds(&self, name: &str) -> usize {
        self.0[name]
            .builds
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    pub(super) fn new(params: &BTreeMap<String, Val>) -> Self {
        InSets(
            params
                .iter()
                .filter(|(_, v)| matches!(v, Val::List(l) if l.len() >= IN_SET_MIN && l.len() < u32::MAX as usize))
                .map(|(k, _)| {
                    let slot = InSlot {
                        probes: Default::default(),
                        index: Default::default(),
                        builds: Default::default(),
                    };
                    (k.clone(), slot)
                })
                .collect(),
        )
    }

    /// `None` means the caller should scan the list.
    fn contains(
        &self,
        name: &str,
        items: &[Val],
        text: &str,
        budget: &Budget<'_>,
    ) -> Result<Option<Val>, ExecError> {
        let Some(slot) = self.0.get(name) else {
            return Ok(None);
        };
        let index = match slot.index.get() {
            Some(index) => index,
            None => {
                if slot
                    .probes
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed)
                    < IN_SET_PROBES
                {
                    return Ok(None);
                }
                // One worker builds and charges; the others wait for it.
                let mut failed = None;
                let built = slot.index.get_or_init(|| {
                    slot.builds
                        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    ListIndex::build(items, budget).unwrap_or_else(|e| {
                        failed = Some(e);
                        None
                    })
                });
                if let Some(error) = failed {
                    return Err(error);
                }
                built
            }
        };
        let Some(index) = index else {
            return Ok(None);
        };
        let mut hash = index.hasher.build_hasher();
        val::hash_str(text, &mut hash);
        Ok(Some(index.find(
            items,
            hash.finish(),
            |item| matches!(item, Val::Str(s) if s == text),
        )))
    }
}

/// How many lists a worker keeps an index of: a condition may test a few at a time.
const LISTS_KEPT: usize = 8;

struct ListSlot {
    list: val::ListId,
    probes: usize,
    /// `Some(None)` once the budget refused the index: the list is scanned.
    index: Option<Option<ListIndex>>,
}

/// Hash indexes of the lists a worker keeps testing `IN` against and that rows carry, such as
/// one collected before a `MATCH`. In the worker's budget, which is charged for them.
#[derive(Default)]
pub(super) struct ListSets {
    slots: Vec<ListSlot>,
    /// The slot that the next new list takes when all are taken.
    oldest: usize,
}

impl ListSets {
    /// `None` means the caller should scan the list.
    fn contains(
        &mut self,
        value: &Val,
        list: &val::List,
        budget: &Budget<'_>,
    ) -> Result<Option<Val>, ExecError> {
        let Some(slot) = self.slots.iter_mut().find(|slot| list.is(&slot.list)) else {
            let new = ListSlot {
                list: list.id(),
                probes: 1,
                index: None,
            };
            if self.slots.len() < LISTS_KEPT {
                self.slots.push(new);
            } else {
                let old = std::mem::replace(&mut self.slots[self.oldest], new);
                self.oldest = (self.oldest + 1) % LISTS_KEPT;
                if let Some(Some(index)) = old.index {
                    let credit = index.credit;
                    drop(index);
                    budget.release_cache(credit);
                }
            }
            return Ok(None);
        };
        if slot.index.is_none() {
            slot.probes += 1;
            if slot.probes <= IN_SET_PROBES {
                return Ok(None);
            }
            slot.index = Some(ListIndex::build(list, budget)?);
        }
        let Some(Some(index)) = &slot.index else {
            return Ok(None);
        };
        let hash = index.hash(value);
        Ok(Some(index.find(list, hash, |item| {
            equals(value, item) == Some(true)
        })))
    }
}

/// [`membership`], by hash when `list` is long and tested again and again.
fn is_member(value: &Val, list: &Val, ctx: &Context<'_, '_>) -> Result<Val, ExecError> {
    if let Val::List(items) = list {
        // What is inside a list or a map may be null, which makes the answer unknown.
        let plain = !matches!(value, Val::Null | Val::List(_) | Val::Map(_) | Val::Path(_));
        if plain && (IN_SET_MIN..u32::MAX as usize).contains(&items.len()) {
            let mut sets = ctx.budget.list_sets.borrow_mut();
            if let Some(found) = sets.contains(value, items, ctx.budget)? {
                return Ok(found);
            }
        }
    }
    membership(value, list)
}

/// Cypher list membership: true on an equal element; otherwise null when the value
/// or any element is null (the answer is unknown), else false. A null list is null.
fn membership(value: &Val, list: &Val) -> Result<Val, ExecError> {
    let items = match list {
        Val::Null => return Ok(Val::Null),
        Val::List(items) => items,
        other => return Err(type_error("IN", other)),
    };
    if value.is_null() && !items.is_empty() {
        return Ok(Val::Null);
    }
    let mut unknown = false;
    for item in items {
        match equals(value, item) {
            Some(true) => return Ok(Val::Bool(true)),
            None => unknown = true,
            Some(false) => {}
        }
    }
    Ok(truth(if unknown { None } else { Some(false) }))
}

fn float(v: &Val) -> Option<f64> {
    match v {
        Val::Int(i) => Some(*i as f64),
        Val::Float(f) => Some(*f),
        _ => None,
    }
}

fn fits_integer(value: f64) -> bool {
    // i64::MAX rounds up to 2^63 as f64, so the upper bound must be exclusive.
    (i64::MIN as f64..-(i64::MIN as f64)).contains(&value)
}

// Cypher keeps ties towards +infinity at precision zero, and away from zero
// at positive precision. Splitting the scale avoids overflowing 10^precision.
pub fn round_number(x: f64, precision: u32) -> f64 {
    if !x.is_finite() || precision > 324 {
        return x;
    }
    if precision == 0 {
        let lower = x.floor();
        return if x - lower >= 0.5 { lower + 1.0 } else { lower };
    }
    // Scaling must not perturb a value that already fits the requested decimal
    // precision. Rust's shortest decimal representation round-trips to x.
    if x.to_string()
        .split_once('.')
        .is_none_or(|(_, fraction)| fraction.len() <= precision as usize)
    {
        return x;
    }
    let scale = 10f64.powi(precision.min(308) as i32);
    let extra = 10f64.powi(precision.saturating_sub(308) as i32);
    let scaled = (x * scale) * extra;
    if scaled.is_finite() {
        scaled.round() / extra / scale
    } else {
        // Overflow here means the requested decimal place is finer than x can represent.
        x
    }
}

fn arith(a: Val, op: ArithOp, b: Val, ctx: &Context<'_, '_>) -> Result<Val, ExecError> {
    if a.is_null() || b.is_null() {
        return Ok(Val::Null);
    }
    let _scope = ctx.budget.scope();
    let joined = |mut a: String, b: &str| {
        admit(ctx, a.len().saturating_add(b.len()))?;
        a.reserve_exact(b.len());
        a.push_str(b);
        Ok::<_, ExecError>(Val::Str(a))
    };
    let slots = |n: usize| admit(ctx, n.saturating_mul(std::mem::size_of::<Val>()));
    let overflow = || ExecError::statement(ARITHMETIC, "integer overflow");
    Ok(match (op, a, b) {
        (ArithOp::Add, Val::List(mut a), Val::List(b)) => {
            slots(a.len() + b.len())?;
            a.reserve_exact(b.len());
            a.extend(b);
            Val::List(a)
        }
        (ArithOp::Add, Val::List(mut a), b) => {
            slots(a.len() + 1)?;
            a.reserve_exact(1);
            a.push(b);
            Val::List(a)
        }
        (ArithOp::Add, a, Val::List(b)) => {
            slots(b.len() + 1)?;
            let mut out = Vec::with_capacity(b.len() + 1);
            out.push(a);
            out.extend(b);
            Val::List(out.into())
        }
        (op, a, b) if matches!(a, Val::Temporal(_)) || matches!(b, Val::Temporal(_)) => {
            temporal::arith(&a, op, &b)?
        }
        (ArithOp::Add, Val::Str(a), Val::Str(b)) => joined(a, &b)?,
        (ArithOp::Add, Val::Str(a), b) => joined(a, &text(&b)?)?,
        (ArithOp::Add, a, Val::Str(b)) => joined(text(&a)?, &b)?,
        (op, Val::Int(a), Val::Int(b)) => match op {
            ArithOp::Add => Val::Int(a.checked_add(b).ok_or_else(overflow)?),
            ArithOp::Sub => Val::Int(a.checked_sub(b).ok_or_else(overflow)?),
            ArithOp::Mul => Val::Int(a.checked_mul(b).ok_or_else(overflow)?),
            ArithOp::Div | ArithOp::Mod if b == 0 => return Err(by_zero()),
            ArithOp::Div => Val::Int(a.checked_div(b).ok_or_else(overflow)?),
            // As Java (Neo4j): `i64::MIN % -1` is 0, not an overflow.
            ArithOp::Mod => Val::Int(a.wrapping_rem(b)),
            ArithOp::Pow => Val::Float((a as f64).powf(b as f64)),
        },
        (op, a, b) => {
            let (Some(x), Some(y)) = (float(&a), float(&b)) else {
                return Err(mismatch(format!(
                    "cannot apply arithmetic to {} and {}",
                    a.type_name(),
                    b.type_name()
                )));
            };
            Val::Float(match op {
                ArithOp::Add => x + y,
                ArithOp::Sub => x - y,
                ArithOp::Mul => x * y,
                ArithOp::Div => x / y,
                ArithOp::Mod => x % y,
                ArithOp::Pow => x.powf(y),
            })
        }
    })
}

/// String form used by `+` concatenation and `toString`.
fn text(v: &Val) -> Result<String, ExecError> {
    Ok(match v {
        Val::Str(s) => s.clone(),
        Val::Int(i) => i.to_string(),
        Val::Float(f) => float_text(*f),
        Val::Bool(b) => b.to_string(),
        other => return Err(type_error("string conversion", other)),
    })
}

/// A float as Java's `Double.toString` (Neo4j's `toString`): shortest round-trip digits,
/// `1.0E20` / `1.0E-4` outside `[1e-3, 1e7)`, at least one fraction digit otherwise.
pub fn float_text(f: f64) -> String {
    if f.is_infinite() {
        return if f > 0.0 { "Infinity" } else { "-Infinity" }.into();
    }
    if f.is_nan() {
        return "NaN".into();
    }
    let a = f.abs();
    if a == 0.0 || (1e-3..1e7).contains(&a) {
        let t = f.to_string();
        return if t.contains('.') { t } else { t + ".0" };
    }
    // Rust's `{:e}` is `1e20` / `1.5e-5`: Java writes the mantissa with a fraction digit.
    let t = format!("{f:e}");
    let (m, e) = t.split_once('e').unwrap_or((&t, "0"));
    let m = if m.contains('.') {
        m.to_string()
    } else {
        format!("{m}.0")
    };
    format!("{m}E{e}")
}

#[cfg(test)]
#[test]
fn float_text_is_java_double_to_string() {
    for (f, want) in [
        (1e20, "1.0E20"),
        (1e7, "1.0E7"),
        (1234567.0, "1234567.0"),
        (1.5, "1.5"),
        (-0.0, "-0.0"),
        (0.001, "0.001"),
        (0.0001, "1.0E-4"),
        (-1.25e-5, "-1.25E-5"),
        (123456789.0, "1.23456789E8"),
        (f64::NAN, "NaN"),
    ] {
        assert_eq!(float_text(f), want);
    }
}

fn borrowed_index(base: &Val, index: Val, ctx: &Context<'_, '_>) -> Result<Val, ExecError> {
    match (base, index) {
        (Val::Null, _) | (_, Val::Null) => Ok(Val::Null),
        (Val::List(items), Val::Int(i)) => {
            let len = items.len() as i64;
            let at = if i < 0 { len + i } else { i };
            if (0..len).contains(&at) {
                let value = &items[at as usize];
                let _scope = ctx.budget.scope();
                ctx.budget.charge(value.bytes())?;
                Ok(value.clone())
            } else {
                Ok(Val::Null)
            }
        }
        (base @ (Val::Map(_) | Val::Node(_) | Val::Rel(_)), Val::Str(key)) => {
            borrowed_property(base, &key, ctx)
        }
        (base, index) => Err(mismatch(format!(
            "cannot index {} with {}",
            base.type_name(),
            index.type_name()
        ))),
    }
}

fn index_value(base: Val, index: Val, ctx: &Context<'_, '_>) -> Result<Val, ExecError> {
    Ok(match (base, index) {
        (Val::Null, _) | (_, Val::Null) => Val::Null,
        (Val::List(items), Val::Int(i)) => {
            let len = items.len() as i64;
            let at = if i < 0 { len + i } else { i };
            if (0..len).contains(&at) {
                items.into_iter().nth(at as usize).unwrap_or(Val::Null)
            } else {
                Val::Null
            }
        }
        (base @ (Val::Map(_) | Val::Node(_) | Val::Rel(_)), Val::Str(key)) => {
            property(base, &key, ctx)?
        }
        (base, index) => {
            return Err(mismatch(format!(
                "cannot index {} with {}",
                base.type_name(),
                index.type_name()
            )));
        }
    })
}

fn slice(
    base: Val,
    from: Option<Val>,
    to: Option<Val>,
    ctx: &Context<'_, '_>,
) -> Result<Val, ExecError> {
    let items = match base {
        Val::Null => return Ok(Val::Null),
        Val::List(items) => items,
        other => return Err(type_error("slicing", &other)),
    };
    let len = items.len() as i64;
    let bound = |v: Option<Val>, default: i64| -> Result<Option<i64>, ExecError> {
        match v {
            None => Ok(Some(default)),
            Some(Val::Null) => Ok(None),
            Some(Val::Int(i)) => Ok(Some(if i < 0 { (len + i).max(0) } else { i.min(len) })),
            Some(other) => Err(type_error("a slice bound", &other)),
        }
    };
    let (Some(from), Some(to)) = (bound(from, 0)?, bound(to, len)?) else {
        return Ok(Val::Null);
    };
    Ok(Val::List(if from >= to {
        Default::default()
    } else {
        let count = (to - from) as usize;
        let _scope = ctx.budget.scope();
        admit(ctx, count.saturating_mul(std::mem::size_of::<Val>()))?;
        // Collect may reuse the entire input allocation for a tiny slice.
        let mut out = Vec::with_capacity(count);
        out.extend(items.into_iter().skip(from as usize).take(count));
        out.into()
    }))
}

fn int_arg(v: &Val, what: &str) -> Result<Option<i64>, ExecError> {
    match v {
        Val::Null => Ok(None),
        Val::Int(i) => Ok(Some(*i)),
        Val::Float(f) if f.fract() == 0.0 => Ok(Some(*f as i64)),
        other => Err(type_error(what, other)),
    }
}

fn str_arg<'v>(v: &'v Val, what: &str) -> Result<Option<&'v str>, ExecError> {
    match v {
        Val::Null => Ok(None),
        Val::Str(s) => Ok(Some(s)),
        other => Err(type_error(what, other)),
    }
}

/// `range(..)` of these expressions, one number at a time.
pub(super) fn range(
    args: &[Expr],
    row: &[Val],
    ctx: &Context<'_, '_>,
) -> Result<impl Iterator<Item = Val>, ExecError> {
    let args = args.iter().map(|arg| eval(arg, row, ctx));
    let (_, values) = range_values(&args.collect::<Result<Vec<_>, _>>()?)?;
    Ok(values)
}

/// How many values `range(from, to[, step])` has, and the values one by one.
fn range_values(args: &[Val]) -> Result<(u128, impl Iterator<Item = Val>), ExecError> {
    let name = "range";
    arity(name, args, 2, 3)?;
    let bound = |v: &Val| match v {
        Val::Null | Val::Int(_) => int_arg(v, name),
        Val::Float(f) if f.fract() == 0.0 => int_arg(v, name),
        v => Err(ExecError::statement(
            ARGUMENT,
            format!("range does not accept {}", v.type_name()),
        )),
    };
    let step = match args.get(2) {
        Some(v) => {
            bound(v)?.ok_or_else(|| ExecError::statement(ARGUMENT, "range step cannot be null"))?
        }
        None => 1,
    };
    let (Some(from), Some(to)) = (bound(&args[0])?, bound(&args[1])?) else {
        return Err(ExecError::statement(
            ARGUMENT,
            "range bounds cannot be null",
        ));
    };
    if step == 0 {
        return Err(ExecError::statement(ARGUMENT, "range step cannot be zero"));
    }
    let count = if (step > 0 && from > to) || (step < 0 && from < to) {
        0
    } else {
        ((to as i128 - from as i128) / step as i128 + 1) as u128
    };
    let (from, step) = (i128::from(from), i128::from(step));
    let values = (0..count).map(move |n| Val::Int((from + n as i128 * step) as i64));
    Ok((count, values))
}

fn arity(name: &str, args: &[Val], min: usize, max: usize) -> Result<(), ExecError> {
    if args.len() < min || args.len() > max {
        return Err(semantic(format!("wrong number of arguments for {name}")));
    }
    Ok(())
}

fn call(name: &str, args: &[Expr], row: &[Val], ctx: &Context<'_, '_>) -> Result<Val, ExecError> {
    if crate::ast::AGGREGATES.contains(&name) {
        return Err(ExecError::Unsupported(
            "aggregates are only supported in WITH and RETURN items".into(),
        ));
    }
    if name == "coalesce" {
        for argument in args {
            let value = eval(argument, row, ctx)?;
            if !value.is_null() {
                return Ok(value);
            }
        }
        return Ok(Val::Null);
    }
    let values = args
        .iter()
        .map(|e| eval(e, row, ctx))
        .collect::<Result<Vec<_>, _>>()?;
    let result = {
        let _scope = ctx.budget.scope();
        function(name, values, ctx)?
    };
    ctx.budget.charge(result.bytes())?;
    Ok(result)
}

/// What `trim` takes off: the whitespace of Java, as other Cypher engines do. It leaves the
/// no-break spaces, which a text has on purpose, and takes the four ASCII separators.
fn blank(c: char) -> bool {
    matches!(c, '\u{1c}'..='\u{1f}')
        || c.is_whitespace() && !matches!(c, '\u{85}' | '\u{a0}' | '\u{2007}' | '\u{202f}')
}

fn numeric_boolean_conversion(name: &str, value: Val) -> Result<Val, ExecError> {
    Ok(match name {
        "tointeger" | "tointegerornull" => match value {
            Val::Int(i) => Val::Int(i),
            Val::Float(f) if fits_integer(f) => Val::Int(f.trunc() as i64),
            Val::Bool(b) => Val::Int(i64::from(b)),
            Val::Str(s) => s
                .trim()
                .parse::<i64>()
                .ok()
                .or_else(|| {
                    s.trim()
                        .parse::<f64>()
                        .ok()
                        .filter(|f| f.is_finite() && f.abs() < 9.2e18)
                        .map(|f| f.trunc() as i64)
                })
                .map(Val::Int)
                .unwrap_or(Val::Null),
            Val::Null => Val::Null,
            _ if name == "tointegerornull" => Val::Null,
            other => return Err(type_error("toInteger", &other)),
        },
        "tofloat" | "tofloatornull" => match value {
            Val::Int(i) => Val::Float(i as f64),
            Val::Float(f) => Val::Float(f),
            Val::Str(s) => {
                let s = s.trim();
                // Rust also reads `inf`, `nan` and any case of them, which are words here.
                let spelled = matches!(s.trim_start_matches(['+', '-']), "NaN" | "Infinity");
                (spelled || s.bytes().any(|b| b.is_ascii_digit()))
                    .then(|| s.parse().ok())
                    .flatten()
                    .map_or(Val::Null, Val::Float)
            }
            Val::Null => Val::Null,
            _ if name == "tofloatornull" => Val::Null,
            other => return Err(type_error("toFloat", &other)),
        },
        "toboolean" | "tobooleanornull" => match value {
            Val::Bool(b) => Val::Bool(b),
            Val::Str(s) if s.trim().eq_ignore_ascii_case("true") => Val::Bool(true),
            Val::Str(s) if s.trim().eq_ignore_ascii_case("false") => Val::Bool(false),
            Val::Str(_) => Val::Null,
            Val::Int(i) => Val::Bool(i != 0),
            Val::Null => Val::Null,
            _ if name == "tobooleanornull" => Val::Null,
            other => return Err(type_error("toBoolean", &other)),
        },
        _ => unreachable!("known numeric/boolean conversion"),
    })
}

fn split_parts<'a>(
    parts: impl Iterator<Item = &'a str> + Clone,
    ctx: &Context<'_, '_>,
) -> Result<Val, ExecError> {
    // Admit borrowed pieces before allocating; call() charges the completed value.
    let _scope = ctx.budget.scope();
    ctx.budget.charge(std::mem::size_of::<Val>())?;
    let mut count = 0usize;
    for part in parts.clone() {
        ctx.budget
            .charge(part.len().saturating_add(std::mem::size_of::<Val>()))?;
        count = count
            .checked_add(1)
            .filter(|count| *count <= isize::MAX as usize / std::mem::size_of::<Val>())
            .ok_or_else(|| semantic("split output size overflow"))?;
    }
    ctx.budget.check_deadline()?;
    let mut output = Vec::with_capacity(count);
    for part in parts {
        ctx.budget.tick()?;
        output.push(Val::Str(part.to_string()));
    }
    ctx.budget.check_deadline()?;
    Ok(Val::List(output.into()))
}

/// Where the character `n` of `s` begins; the end of `s` when it has no more than `n`.
fn char_offset(s: &str, n: usize) -> usize {
    s.char_indices().nth(n).map_or(s.len(), |(at, _)| at)
}

const NO_MAPS: &str = "a property cannot hold a map or a list of maps";

/// Whether a map is in `value`, other than the one that `point()` makes.
fn holds_map(value: &Val) -> bool {
    match value {
        Val::Map(map) => {
            !(map.len() == 2
                && ["latitude", "longitude"]
                    .iter()
                    .all(|k| map.contains_key(*k)))
        }
        Val::List(items) => items.iter().any(holds_map),
        _ => false,
    }
}

fn function(name: &str, mut args: Vec<Val>, ctx: &Context<'_, '_>) -> Result<Val, ExecError> {
    let one = |args: &[Val]| arity(name, args, 1, 1);
    Ok(match name {
        strict::INTEGER | strict::PROPERTY | strict::PROPERTIES | strict::NOT_NULL => {
            let value = args.swap_remove(0);
            let refused = match (name, &value) {
                (strict::INTEGER, Val::Float(_)) => Some((ARGUMENT, "range() takes integers")),
                (strict::NOT_NULL, Val::Null) => Some((
                    SEMANTIC,
                    "a relationship cannot be merged on a property that is null",
                )),
                (strict::PROPERTY, value) if holds_map(value) => Some((TYPE, NO_MAPS)),
                (strict::PROPERTIES, Val::Map(map)) if map.values().any(holds_map) => {
                    Some((TYPE, NO_MAPS))
                }
                _ => None,
            };
            if let Some((code, message)) = refused {
                return Err(ExecError::statement(code, format!("{message} (strict)")));
            }
            value
        }
        "nullif" => {
            arity(name, &args, 2, 2)?;
            if equals(&args[0], &args[1]) == Some(true) {
                Val::Null
            } else {
                args.swap_remove(0)
            }
        }
        "id" => {
            one(&args)?;
            match &args[0] {
                Val::Null => Val::Null,
                Val::Node(id) => Val::Int(graph::shown_id(ctx, *id).0 as i64),
                Val::Rel(rel) => Val::Int(graph::shown_rel(ctx, rel)),
                other => return Err(type_error("id", other)),
            }
        }
        "elementid" => {
            one(&args)?;
            match &args[0] {
                Val::Null => Val::Null,
                Val::Node(id) if super::hybrid::is_virtual(*id) => {
                    Val::Str(super::hybrid::element_id(ctx, *id)?)
                }
                Val::Rel(rel) if super::hybrid::is_virtual_rel(rel) => {
                    Val::Str(super::hybrid::rel_element_id(ctx, rel)?)
                }
                Val::Node(id) => Val::Str(graph::shown_id(ctx, *id).element_id()),
                Val::Rel(rel) => Val::Str(graph::shown_rel_element(ctx, rel)),
                other => return Err(type_error("elementId", other)),
            }
        }
        "labels" => {
            one(&args)?;
            match args[0] {
                Val::Null => Val::Null,
                // The id alone gives the label; only a query that wrote can have deleted the node.
                Val::Node(id)
                    if ctx.txn.estimated_memory_bytes() > 0
                        && !super::hybrid::is_virtual(id)
                        && !brainwire_store::graph::node_exists(ctx.txn, id)? =>
                {
                    return Err(graph::deleted("node"));
                }
                Val::Node(id) => {
                    Val::List(vec![Val::Str(graph::label_of(ctx, id)?.to_string())].into())
                }
                ref other => return Err(type_error("labels", other)),
            }
        }
        "type" => {
            one(&args)?;
            match &args[0] {
                Val::Null => Val::Null,
                Val::Rel(rel) => Val::Str(graph::type_of(ctx, rel)?.to_string()),
                other => return Err(type_error("type", other)),
            }
        }
        "properties" => {
            one(&args)?;
            match args.pop().unwrap() {
                map @ Val::Map(_) => map,
                base => properties(&base, ctx)?,
            }
        }
        "keys" => {
            one(&args)?;
            let map = match args.pop().unwrap() {
                map @ Val::Map(_) => map,
                base => properties(&base, ctx)?,
            };
            match map {
                Val::Map(map) => Val::List(map.into_keys().map(Val::Str).collect()),
                _ => Val::Null,
            }
        }
        "startnode" | "endnode" => {
            one(&args)?;
            match &args[0] {
                Val::Null => Val::Null,
                Val::Rel(rel) => Val::Node(if name == "startnode" {
                    rel.source
                } else {
                    rel.target
                }),
                other => return Err(type_error(name, other)),
            }
        }
        "nodes" | "relationships" | "length" => {
            one(&args)?;
            let slots = |n: usize| admit(ctx, n.saturating_mul(std::mem::size_of::<Val>()));
            match &args[0] {
                Val::Null => Val::Null,
                Val::Path(path) => match name {
                    "nodes" => {
                        slots(path.nodes.len())?;
                        Val::List(path.nodes.iter().copied().map(Val::Node).collect())
                    }
                    "relationships" => {
                        slots(path.rels.len())?;
                        Val::List(path.rels.iter().copied().map(Val::Rel).collect())
                    }
                    _ => Val::Int(path.rels.len() as i64),
                },
                other => return Err(type_error(name, other)),
            }
        }
        "size" => {
            one(&args)?;
            // Inspect the admitted argument without cloning its nested payload.
            match &args[0] {
                Val::Null => Val::Null,
                Val::List(items) => Val::Int(items.len() as i64),
                Val::Str(s) => Val::Int(s.chars().count() as i64),
                other => return Err(type_error("size", other)),
            }
        }
        "isempty" => {
            one(&args)?;
            match &args[0] {
                Val::Null => Val::Null,
                Val::List(items) => Val::Bool(items.is_empty()),
                Val::Str(s) => Val::Bool(s.is_empty()),
                Val::Map(m) => Val::Bool(m.is_empty()),
                other => return Err(type_error("isEmpty", other)),
            }
        }
        "exists" => {
            one(&args)?;
            Val::Bool(!args[0].is_null())
        }
        "tolower" | "toupper" | "lower" | "upper" => {
            one(&args)?;
            let Some(text) = str_arg(&args[0], name)? else {
                return Ok(Val::Null);
            };
            // Unicode maps at most three scalars (12 bytes); allow String capacity growth too.
            let allocation = text
                .len()
                .checked_mul(24)
                .ok_or_else(|| semantic("case conversion size overflow"))?;
            ctx.budget.charge(allocation)?;
            Val::Str(if matches!(name, "tolower" | "lower") {
                text.to_lowercase()
            } else {
                text.to_uppercase()
            })
        }
        "tostring" | "tostringornull" => {
            one(&args)?;
            match args.pop().unwrap() {
                Val::Null => Val::Null,
                Val::Temporal(t) => Val::Str(t.to_string()),
                v @ Val::Str(_) => v,
                v @ (Val::Int(_) | Val::Float(_) | Val::Bool(_)) => Val::Str(text(&v)?),
                _ if name == "tostringornull" => Val::Null,
                other => return Err(type_error("toString", &other)),
            }
        }
        "tointeger" | "tointegerornull" | "tofloat" | "tofloatornull" | "toboolean"
        | "tobooleanornull" => {
            one(&args)?;
            numeric_boolean_conversion(name, args.pop().unwrap())?
        }
        "tobooleanlist" | "tointegerlist" | "tofloatlist" => {
            one(&args)?;
            match args.pop().unwrap() {
                Val::Null => Val::Null,
                Val::List(mut items) => {
                    let scalar = match name {
                        "tobooleanlist" => "tobooleanornull",
                        "tointegerlist" => "tointegerornull",
                        _ => "tofloatornull",
                    };
                    for item in items.iter_mut() {
                        ctx.budget.check_deadline()?;
                        let value = std::mem::replace(item, Val::Null);
                        *item = numeric_boolean_conversion(scalar, value)?;
                    }
                    Val::List(items)
                }
                other => return Err(type_error(name, &other)),
            }
        }
        "trim" | "ltrim" | "rtrim" => {
            one(&args)?;
            let Some(s) = str_arg(&args[0], name)? else {
                return Ok(Val::Null);
            };
            let kept = match name {
                "trim" => s.trim_matches(blank),
                "ltrim" => s.trim_start_matches(blank),
                _ => s.trim_end_matches(blank),
            };
            copy(kept, ctx)?
        }
        "replace" => {
            arity(name, &args, 3, 3)?;
            match (
                str_arg(&args[0], name)?,
                str_arg(&args[1], name)?,
                str_arg(&args[2], name)?,
            ) {
                (Some(s), Some(from), Some(to)) => {
                    let mut bytes = s.len();
                    let mut matched = false;
                    for _ in s.match_indices(from) {
                        ctx.budget.tick()?;
                        matched = true;
                        bytes = bytes
                            .checked_sub(from.len())
                            .and_then(|n| n.checked_add(to.len()))
                            .filter(|n| *n <= isize::MAX as usize)
                            .ok_or_else(|| semantic("replacement output size overflow"))?;
                    }
                    ctx.budget.check_deadline()?;
                    if !matched {
                        return Ok(args.remove(0));
                    }
                    let _scope = ctx.budget.scope();
                    ctx.budget
                        .charge(bytes.saturating_add(std::mem::size_of::<Val>()))?;
                    // Exact capacity avoids unaccounted geometric growth on expanding replacements.
                    let mut replaced = String::with_capacity(bytes);
                    let mut after = 0;
                    for (start, _) in s.match_indices(from) {
                        ctx.budget.tick()?;
                        replaced.push_str(&s[after..start]);
                        replaced.push_str(to);
                        after = start + from.len();
                    }
                    replaced.push_str(&s[after..]);
                    ctx.budget.check_deadline()?;
                    Val::Str(replaced)
                }
                _ => Val::Null,
            }
        }
        "substring" => {
            arity(name, &args, 2, 3)?;
            let Some(s) = str_arg(&args[0], name)? else {
                return Ok(Val::Null);
            };
            let Some(start) = int_arg(&args[1], name)? else {
                return Ok(Val::Null);
            };
            let length = match args.get(2) {
                Some(v) => match int_arg(v, name)? {
                    Some(n) => Some(n),
                    None => return Ok(Val::Null),
                },
                None => None,
            };
            if start < 0 || length.is_some_and(|n| n < 0) {
                return Err(ExecError::statement(
                    ARGUMENT,
                    "substring bounds must be nonnegative",
                ));
            }
            let s = &s[char_offset(s, start as usize)..];
            let end = length.map_or(s.len(), |n| char_offset(s, n as usize));
            copy(&s[..end], ctx)?
        }
        "left" | "right" => {
            arity(name, &args, 2, 2)?;
            let (Some(s), Some(n)) = (str_arg(&args[0], name)?, int_arg(&args[1], name)?) else {
                return Ok(Val::Null);
            };
            if n < 0 {
                return Err(ExecError::statement(
                    ARGUMENT,
                    format!("{name} length must be nonnegative"),
                ));
            }
            let count = s.chars().count();
            let n = (n as usize).min(count);
            let kept = if name == "left" {
                &s[..char_offset(s, n)]
            } else {
                &s[char_offset(s, count - n)..]
            };
            copy(kept, ctx)?
        }
        "split" => {
            arity(name, &args, 2, 2)?;
            match (str_arg(&args[0], name)?, str_arg(&args[1], name)?) {
                (Some(s), Some(sep)) => {
                    if sep.is_empty() {
                        split_parts(
                            s.char_indices()
                                .map(|(start, character)| &s[start..start + character.len_utf8()]),
                            ctx,
                        )?
                    } else {
                        split_parts(s.split(sep), ctx)?
                    }
                }
                _ => Val::Null,
            }
        }
        "reverse" => {
            one(&args)?;
            match args.pop().unwrap() {
                Val::Null => Val::Null,
                Val::Str(s) => {
                    admit(ctx, s.len())?;
                    let mut out = String::with_capacity(s.len());
                    out.extend(s.chars().rev());
                    Val::Str(out)
                }
                Val::List(mut items) => {
                    items.reverse();
                    Val::List(items)
                }
                other => return Err(type_error("reverse", &other)),
            }
        }
        "round" => {
            arity(name, &args, 1, 2)?;
            if args.iter().any(Val::is_null) {
                Val::Null
            } else {
                let x = float(&args[0]).ok_or_else(|| type_error(name, &args[0]))?;
                let precision = args
                    .get(1)
                    .map(|value| int_arg(value, name))
                    .transpose()?
                    .flatten()
                    .unwrap_or(0);
                let precision = u32::try_from(precision)
                    .ok()
                    .filter(|precision| *precision <= i32::MAX as u32)
                    .ok_or_else(|| {
                        ExecError::statement(
                            ARGUMENT,
                            "round precision must be between 0 and 2147483647",
                        )
                    })?;
                Val::Float(round_number(x, precision))
            }
        }
        "abs" | "ceil" | "floor" | "sqrt" | "sign" | "exp" | "log" | "log10" => {
            arity(name, &args, 1, 2)?;
            match (name, &args[0]) {
                (_, Val::Null) => Val::Null,
                ("abs", Val::Int(i)) => Val::Int(
                    i.checked_abs()
                        .ok_or_else(|| ExecError::statement(ARITHMETIC, "integer overflow"))?,
                ),
                ("sign", Val::Int(i)) => Val::Int(i.signum()),
                (_, v) => {
                    let Some(x) = float(v) else {
                        return Err(type_error(name, v));
                    };
                    match name {
                        "abs" => Val::Float(x.abs()),
                        "ceil" => Val::Float(x.ceil()),
                        "floor" => Val::Float(x.floor()),
                        "sqrt" => Val::Float(x.sqrt()),
                        "sign" => Val::Int(if x > 0.0 {
                            1
                        } else if x < 0.0 {
                            -1
                        } else {
                            0
                        }),
                        "exp" => Val::Float(x.exp()),
                        "log" => Val::Float(x.ln()),
                        _ => Val::Float(x.log10()),
                    }
                }
            }
        }
        "head" | "last" | "tail" => {
            one(&args)?;
            match args.pop().unwrap() {
                Val::Null => Val::Null,
                Val::List(mut items) => match name {
                    "head" => items.first().cloned().unwrap_or(Val::Null),
                    "last" => items.last().cloned().unwrap_or(Val::Null),
                    _ => {
                        if !items.is_empty() {
                            items.remove(0);
                        }
                        Val::List(items)
                    }
                },
                other => return Err(type_error(name, &other)),
            }
        }
        "range" => {
            let (count, values) = range_values(&args)?;
            ctx.budget.charge(
                usize::try_from(count)
                    .unwrap_or(usize::MAX)
                    .saturating_mul(std::mem::size_of::<Val>()),
            )?;
            Val::List(values.collect())
        }
        "pi" => Val::Float(std::f64::consts::PI),
        "e" => Val::Float(std::f64::consts::E),
        "rand" => {
            // The low half of a random UUID holds 62 random bits under its two variant bits.
            let random = uuid::Uuid::new_v4().as_u128() as u64 & (u64::MAX >> 11);
            Val::Float(random as f64 / (1u64 << 53) as f64)
        }
        "timestamp" => {
            arity(name, &args, 0, 0)?;
            let now = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map_err(|_| semantic("clock before the epoch"))?;
            Val::Int(now.as_millis() as i64)
        }
        "valuetype" => {
            one(&args)?;
            Val::Str(
                match &args[0] {
                    Val::Null => "NULL",
                    Val::Bool(_) => "BOOLEAN NOT NULL",
                    Val::Int(_) => "INTEGER NOT NULL",
                    Val::Float(_) => "FLOAT NOT NULL",
                    Val::Str(_) => "STRING NOT NULL",
                    Val::Bytes(_) => "BYTEARRAY NOT NULL",
                    Val::List(_) => "LIST<ANY> NOT NULL",
                    Val::Map(_) => "MAP NOT NULL",
                    Val::Node(_) => "NODE NOT NULL",
                    Val::Rel(_) => "RELATIONSHIP NOT NULL",
                    Val::Path(_) => "PATH NOT NULL",
                    Val::Temporal(t) => temporal::value_type(t),
                }
                .into(),
            )
        }
        _ if crate::functions::extra(name) => return fns_parity::call(name, args, ctx),
        _ => temporal::call(name, &args, ctx)?
            .ok_or_else(|| ExecError::Unsupported(format!("function {name}")))?,
    })
}

/// Assemble a path value from bound pattern slots (`rels` entries may be lists).
pub(super) fn path(nodes: &[NodeId], rels: &[Val]) -> Result<Val, ExecError> {
    let mut path = PathVal {
        nodes: vec![nodes[0]],
        rels: vec![],
    };
    for (index, rel) in rels.iter().enumerate() {
        let segment: Vec<Relationship> = match rel {
            Val::Rel(rel) => vec![*rel],
            Val::List(items) => items
                .iter()
                .map(|item| match item {
                    Val::Rel(rel) => Ok(*rel),
                    _ => Err(semantic("path segment is not a relationship")),
                })
                .collect::<Result<_, _>>()?,
            _ => return Ok(Val::Null),
        };
        let mut current = *path.nodes.last().expect("start node");
        for rel in segment {
            current = if rel.source == current {
                rel.target
            } else {
                rel.source
            };
            path.rels.push(rel);
            path.nodes.push(current);
        }
        if current != nodes[index + 1] {
            return Err(semantic("path does not connect its nodes"));
        }
    }
    Ok(Val::Path(Box::new(path)))
}

pub(super) fn keys_cmp(a: &[Val], b: &[Val], descending: &[bool]) -> Ordering {
    for ((x, y), desc) in a.iter().zip(b).zip(descending) {
        let ord = val::sort_cmp(x, y);
        let ord = if *desc { ord.reverse() } else { ord };
        if ord.is_ne() {
            return ord;
        }
    }
    Ordering::Equal
}

/// A nonnegative integer for SKIP and LIMIT.
pub(super) fn limit(expr: &Expr, ctx: &Context<'_, '_>) -> Result<usize, ExecError> {
    match constant(expr, ctx)? {
        Value::Int(n) if n >= 0 => {
            usize::try_from(n).map_err(|_| semantic("LIMIT exceeds platform capacity"))
        }
        _ => Err(ExecError::statement(
            SYNTAX,
            "SKIP and LIMIT need a nonnegative integer",
        )),
    }
}

#[cfg(test)]
mod regex_cache_tests {
    use super::*;
    use brainwire_store::db::{Resources, StoreConfig};

    #[test]
    fn repeated_constant_pattern_compiles_once_for_ten_thousand_rows() {
        let dir = tempfile::tempdir().unwrap();
        let db = Database::open(dir.path(), &Resources::new(StoreConfig::for_tests())).unwrap();
        REGEX_COMPILATIONS.with(|count| count.set(0));
        let output = execute(
            &db,
            "UNWIND range(1,10000) AS n WITH n WHERE 'abc' =~ 'a.*' RETURN count(*)",
            &BTreeMap::new(),
        )
        .unwrap();
        assert_eq!(output.rows, vec![vec![Out::Value(Value::Int(10000))]]);
        assert_eq!(REGEX_COMPILATIONS.with(|count| count.get()), 1);
    }

    #[test]
    fn repeated_search_pattern_compiles_once_for_both_string_regex_functions() {
        let dir = tempfile::tempdir().unwrap();
        let db = Database::open(dir.path(), &Resources::new(StoreConfig::for_tests())).unwrap();
        REGEX_COMPILATIONS.with(|count| count.set(0));
        let output = execute(
            &db,
            "UNWIND range(1,1000) AS n RETURN count(string.matchRegEx('a1b2', '[0-9]')), \
             count(string.replaceRegEx('a1b2', '[0-9]', 'x'))",
            &BTreeMap::new(),
        )
        .unwrap();
        assert_eq!(
            output.rows,
            vec![vec![
                Out::Value(Value::Int(1000)),
                Out::Value(Value::Int(1000))
            ]]
        );
        assert_eq!(REGEX_COMPILATIONS.with(|count| count.get()), 1);
    }

    #[test]
    fn a_kept_search_pattern_is_charged_and_given_back() {
        let budget = Budget::new(
            ExecutionLimits {
                memory_bytes: 3 << 20,
                timeout: None,
            },
            None,
        );
        fns_parity::search_regex("a", &budget).unwrap();
        let kept = budget.retained();
        assert!(kept > REGEX_TEMPORARY_BYTES, "{kept}");
        fns_parity::search_regex("a", &budget).unwrap();
        assert_eq!(budget.retained(), kept);
        // Another pattern replaces it, a bad one leaves nothing behind.
        fns_parity::search_regex("b", &budget).unwrap();
        assert_eq!(budget.retained(), kept);
        assert!(fns_parity::search_regex("[", &budget).is_err());
        assert_eq!(budget.retained(), 0);
        // With no room to keep it the pattern still works.
        let small = Budget::new(
            ExecutionLimits {
                memory_bytes: REGEX_TEMPORARY_BYTES + 100,
                timeout: None,
            },
            None,
        );
        fns_parity::search_regex("a", &small).unwrap();
        assert_eq!(small.retained(), 0);
    }

    #[cfg(test)]
    mod in_index {
        use super::super::*;
        use crate::exec::budget::ExecutionLimits;

        fn setup(n: usize) -> (BTreeMap<String, Val>, InSets) {
            let list = Val::List((0..n).map(|i| Val::Str(format!("m{i}"))).collect());
            let params = BTreeMap::from([("l".to_string(), list)]);
            let sets = InSets::new(&params);
            (params, sets)
        }
        fn budget(bytes: usize) -> Budget<'static> {
            Budget::new(
                ExecutionLimits {
                    memory_bytes: bytes,
                    timeout: None,
                },
                None,
            )
        }
        fn probe(
            sets: &InSets,
            params: &BTreeMap<String, Val>,
            b: &Budget<'_>,
            t: &str,
        ) -> Option<Val> {
            let Val::List(items) = &params["l"] else {
                unreachable!()
            };
            sets.contains("l", items, t, b).unwrap()
        }

        #[test]
        fn index_is_built_and_charged_once_across_workers() {
            let (params, sets) = setup(100);
            std::thread::scope(|scope| {
                for _ in 0..8 {
                    scope.spawn(|| {
                        let b = budget(1 << 20);
                        for _ in 0..200 {
                            probe(&sets, &params, &b, "m7");
                        }
                    });
                }
            });
            assert_eq!(sets.builds("l"), 1);
            let b = budget(1 << 20);
            assert!(matches!(
                probe(&sets, &params, &b, "m7"),
                Some(Val::Bool(true))
            ));
            assert!(matches!(
                probe(&sets, &params, &b, "zz"),
                Some(Val::Bool(false))
            ));
        }

        #[test]
        fn a_refused_charge_falls_back_to_scanning_and_is_not_retried() {
            let (params, sets) = setup(100);
            let tiny = budget(100);
            for _ in 0..100 {
                assert!(probe(&sets, &params, &tiny, "m7").is_none());
            }
            assert_eq!(sets.builds("l"), 1);
            // The refusal is remembered: a roomy budget does not build later.
            let roomy = budget(1 << 20);
            assert!(probe(&sets, &params, &roomy, "m7").is_none());
            assert_eq!(sets.builds("l"), 1);
        }

        fn found(b: &Budget<'_>, value: Val, list: &val::List) -> Option<Val> {
            b.list_sets.borrow_mut().contains(&value, list, b).unwrap()
        }

        #[test]
        fn lists_of_rows_are_indexed_once_charged_and_given_back() {
            let b = budget(1 << 20);
            let list: val::List = (0..100).map(Val::Int).collect();
            for _ in 0..IN_SET_PROBES {
                assert!(found(&b, Val::Int(7), &list).is_none());
            }
            assert_eq!(b.retained(), 0);
            for _ in 0..3 {
                // Any row's copy is the same list.
                assert_eq!(
                    found(&b, Val::Float(7.0), &list.clone()),
                    Some(truth(Some(true)))
                );
                assert_eq!(found(&b, Val::Int(-1), &list), Some(truth(Some(false))));
                assert_eq!(b.retained(), 100 * 48 + 256);
            }
            // A changed copy is another list.
            let mut changed = list.clone();
            changed.push(Val::Null);
            for _ in 0..IN_SET_PROBES {
                assert!(found(&b, Val::Int(-1), &changed).is_none());
            }
            assert_eq!(found(&b, Val::Int(-1), &changed), Some(Val::Null));
            assert_eq!(found(&b, Val::Int(-1), &list), Some(truth(Some(false))));
            // Others take the places of both.
            for n in 0..LISTS_KEPT {
                found(
                    &b,
                    Val::Int(0),
                    &(0..100 + n as i64).map(Val::Int).collect(),
                );
            }
            assert_eq!(b.retained(), 0);
        }

        #[test]
        fn a_refused_list_index_is_not_retried() {
            let b = budget(100);
            let list: val::List = (0..100).map(Val::Int).collect();
            for _ in 0..100 {
                assert!(found(&b, Val::Int(7), &list).is_none());
            }
            assert_eq!(b.retained(), 0);
        }
    }
}
