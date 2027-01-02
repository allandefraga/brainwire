//! `CYPHER strict=true`: refuses what openCypher refuses and Brainwire otherwise answers.
//!
//! What the text decides is refused here, over the tree and before any plan, so it depends on no
//! data. What a value decides is asked where the value is made: the parser puts [`INTEGER`],
//! [`PROPERTY`], [`PROPERTIES`] or [`NOT_NULL`] around it. Those are functions no query can name,
//! and like every function they only get what the reader may see.

use std::collections::{hash_map::DefaultHasher, HashSet};
use std::fmt::Write;
use std::hash::Hasher;

use crate::ast::*;
use crate::parser::ParseError;

/// A bound or the step of `range()`: not a float.
pub(crate) const INTEGER: &str = "strict integer";
/// The value of one property: not a map, nor a list with one.
pub(crate) const PROPERTY: &str = "strict property";
/// A map or an entity whose properties are written, each as [`PROPERTY`].
pub(crate) const PROPERTIES: &str = "strict properties";
/// A property a relationship is merged on.
pub(crate) const NOT_NULL: &str = "strict not null";

fn refuse<T>(offset: usize, message: impl Into<String>) -> Result<T, ParseError> {
    Err(ParseError {
        message: message.into(),
        offset,
    })
}

fn is_aggregate(e: &Expr) -> bool {
    matches!(e, Expr::CountStar)
        || matches!(e, Expr::Call { name, .. } if AGGREGATES.contains(&name.as_str()))
}

/// Equal for equal expressions: a long query has too many to compare each with each.
fn fingerprint(e: &Expr) -> u64 {
    struct Hashed(DefaultHasher);
    impl Write for Hashed {
        fn write_str(&mut self, text: &str) -> std::fmt::Result {
            self.0.write(text.as_bytes());
            Ok(())
        }
    }
    let mut hashed = Hashed(DefaultHasher::new());
    let _ = write!(hashed, "{e:?}");
    hashed.0.finish()
}

/// The columns and the order of a `WITH` or `RETURN` that begins at `offset`. `bare` has the place
/// of every pattern written without `exists()`.
pub(crate) fn projection(
    p: &Projection,
    bare: &HashSet<usize>,
    offset: usize,
) -> Result<(), ParseError> {
    if p.items.iter().any(|item| shows_pattern(&item.expr, bare)) {
        return refuse(
            offset,
            "a pattern is a condition, not a column: write exists((a)-->(b)), or \
             [path = (a)-->(b) | path] for the paths",
        );
    }
    let sorts = p.order.iter().map(|sort| &sort.expr);
    let sorts: Vec<&Expr> = sorts.filter(|e| e.has_aggregate()).collect();
    let (mut computed, mut asked, mut columns) = (vec![], vec![], HashSet::new());
    if !sorts.is_empty() {
        p.items
            .iter()
            .for_each(|item| aggregates(&item.expr, &mut computed));
        sorts.iter().for_each(|e| aggregates(e, &mut asked));
        columns = p.items.iter().map(|item| fingerprint(&item.expr)).collect();
    }
    let computed: HashSet<u64> = computed.into_iter().map(fingerprint).collect();
    if !asked
        .into_iter()
        .all(|e| computed.contains(&fingerprint(e)))
    {
        return refuse(
            offset,
            "ORDER BY can only use an aggregate that is also returned",
        );
    }
    // Beside an aggregate, a value of the group is a column that is a variable or a property.
    let mut keys = Keys {
        names: HashSet::new(),
        props: HashSet::new(),
        star: p.star,
    };
    for item in p.items.iter().filter(|item| !item.expr.has_aggregate()) {
        match &item.expr {
            Expr::Var(name) => drop(keys.names.insert(name)),
            Expr::Prop(base, key) => {
                if let Expr::Var(name) = &**base {
                    keys.props.insert((name, key));
                }
            }
            _ => {}
        }
    }
    let mut ambiguous = p
        .items
        .iter()
        .any(|item| item.expr.has_aggregate() && !keys.hold(&item.expr, &mut vec![]));
    keys.names.extend(p.items.iter().map(ReturnItem::name));
    ambiguous |= sorts
        .into_iter()
        .any(|e| !columns.contains(&fingerprint(e)) && !keys.hold(e, &mut vec![]));
    if ambiguous {
        return refuse(
            offset,
            "beside an aggregate, only a variable or a property that is a column of its own can be \
             used: compute the expression in a WITH first",
        );
    }
    Ok(())
}

/// Whether a bare pattern makes the value of `e`, rather than being a condition inside it.
fn shows_pattern(e: &Expr, bare: &HashSet<usize>) -> bool {
    let shows = |e: &Expr| shows_pattern(e, bare);
    match e {
        Expr::Exists(_, at) => bare.contains(&at.0),
        Expr::ListComp { list, map, .. } => shows(list) || map.as_deref().is_some_and(shows),
        Expr::Quantifier { list, .. } => shows(list),
        Expr::Case {
            operand: None,
            whens,
            otherwise,
        } => whens.iter().any(|(_, then)| shows(then)) || otherwise.as_deref().is_some_and(shows),
        e => e.children().into_iter().any(shows),
    }
}

/// The aggregates of `e`, outermost first.
fn aggregates<'q>(e: &'q Expr, out: &mut Vec<&'q Expr>) {
    if is_aggregate(e) {
        out.push(e);
    } else {
        e.children().into_iter().for_each(|e| aggregates(e, out));
    }
}

/// What a projection groups by that an expression beside an aggregate may use.
struct Keys<'q> {
    names: HashSet<&'q str>,
    props: HashSet<(&'q str, &'q str)>,
    /// Every variable is a column.
    star: bool,
}

impl Keys<'_> {
    /// Whether all that `e` reads outside its aggregates is a key or a name of its own.
    fn hold<'e>(&self, e: &'e Expr, locals: &mut Vec<&'e str>) -> bool {
        let known = |name: &str, locals: &[&str]| {
            self.star || locals.contains(&name) || self.names.contains(name)
        };
        match e {
            e if is_aggregate(e) => true,
            Expr::Var(name) => known(name, locals),
            Expr::Prop(base, key) if matches!(&**base, Expr::Var(name) if !locals.contains(&name.as_str()) && self.props.contains(&(name.as_str(), key.as_str()))) => {
                true
            }
            Expr::MapProjection { var, .. } if !known(var, locals) => false,
            e => {
                let mut held = true;
                each_child(e, locals, &mut |e, locals| {
                    held = held && self.hold(e, locals)
                });
                held
            }
        }
    }
}

/// `f` on each direct part of `e`, with the names that `e` gives that part.
fn each_child<'q>(
    e: &'q Expr,
    locals: &mut Vec<&'q str>,
    f: &mut dyn FnMut(&'q Expr, &mut Vec<&'q str>),
) {
    let outside = locals.len();
    match e {
        Expr::ListComp {
            var,
            list,
            filter,
            map,
        } => {
            f(list, locals);
            locals.push(var);
            filter.iter().chain(map).for_each(|e| f(e, locals));
        }
        Expr::Quantifier {
            var,
            list,
            predicate,
            ..
        } => {
            f(list, locals);
            locals.push(var);
            f(predicate, locals);
        }
        Expr::Reduce {
            acc,
            init,
            var,
            list,
            expr,
        } => {
            f(init, locals);
            f(list, locals);
            locals.extend([acc.as_str(), var]);
            f(expr, locals);
        }
        e => e.children().into_iter().for_each(|e| f(e, locals)),
    }
    locals.truncate(outside);
}

/// The variables a clause can read.
struct Scope<'o, 'q> {
    names: HashSet<&'q str>,
    /// Around a subquery, whose clauses see all of it.
    outer: Option<&'o Scope<'o, 'o>>,
}

impl<'q> Scope<'_, 'q> {
    fn has(&self, name: &str) -> bool {
        self.names.contains(name) || self.outer.is_some_and(|outer| outer.has(name))
    }

    fn bind(&mut self, pattern: &'q Pattern) {
        self.names.extend(pattern.path.as_deref());
        self.names.extend(names(pattern));
    }
}

/// The variables of a pattern's nodes and relationships.
fn names(pattern: &Pattern) -> impl Iterator<Item = &str> {
    let hops = pattern
        .hops
        .iter()
        .flat_map(|(rel, node)| [&rel.var, &node.var]);
    std::iter::once(&pattern.start.var)
        .chain(hops)
        .filter_map(|name| name.as_deref())
}

/// Refuses a pattern in an expression that names a variable nothing has bound.
pub(crate) fn scopes(query: &Query) -> Result<(), ParseError> {
    branches(query, None).map(drop)
}

/// The columns, which are the same in every branch.
fn branches<'q>(
    query: &'q Query,
    outer: Option<&Scope<'_, '_>>,
) -> Result<HashSet<&'q str>, ParseError> {
    for (_, clauses) in &query.unions {
        part(clauses, outer)?;
    }
    part(&query.clauses, outer)
}

/// The columns, if the last clause is a `RETURN`.
fn part<'q>(
    clauses: &'q [Clause],
    outer: Option<&Scope<'_, '_>>,
) -> Result<HashSet<&'q str>, ParseError> {
    let mut scope = Scope {
        names: HashSet::new(),
        outer,
    };
    for clause in clauses {
        match clause {
            Clause::Call {
                args,
                yields,
                where_,
                ..
            } => {
                exprs(args, &scope)?;
                scope.names.extend(yields.iter().map(|y| y.alias.as_str()));
                exprs(where_, &scope)?;
            }
            Clause::Match {
                patterns, where_, ..
            } => {
                patterns.iter().for_each(|p| scope.bind(p));
                in_patterns(patterns, &scope)?;
                exprs(where_, &scope)?;
            }
            Clause::Create(patterns) => {
                patterns.iter().for_each(|p| scope.bind(p));
                in_patterns(patterns, &scope)?;
            }
            Clause::Merge {
                pattern,
                on_create,
                on_match,
            } => {
                scope.bind(pattern);
                in_patterns(std::slice::from_ref(pattern), &scope)?;
                exprs(
                    on_create.iter().chain(on_match).filter_map(set_value),
                    &scope,
                )?;
            }
            Clause::Set(items) | Clause::Remove(items) => {
                exprs(items.iter().filter_map(set_value), &scope)?;
            }
            Clause::Delete { targets, .. } => exprs(targets, &scope)?,
            Clause::Unwind { expr, var } => {
                exprs([expr], &scope)?;
                scope.names.insert(var);
            }
            Clause::With(p) | Clause::Return(p) => {
                exprs(p.items.iter().map(|item| &item.expr), &scope)?;
                let columns = p.items.iter().map(ReturnItem::name);
                scope.names.extend(columns.clone());
                exprs(
                    p.order.iter().map(|sort| &sort.expr).chain(&p.where_),
                    &scope,
                )?;
                if !p.star {
                    scope.names = columns.collect();
                }
            }
            Clause::Subquery {
                imports,
                query,
                batches,
            } => {
                let columns = match imports {
                    Imports::All => branches(query, Some(&scope))?,
                    Imports::Names(names) => {
                        let names = names.iter().map(String::as_str).collect();
                        branches(query, Some(&Scope { names, outer: None }))?
                    }
                    // Each branch sees what the `WITH` it begins with names.
                    Imports::With => {
                        let all = |clauses: &[Clause]| {
                            matches!(&clauses[0], Clause::With(p) if p.star).then_some(&scope)
                        };
                        for (_, clauses) in &query.unions {
                            part(clauses, all(clauses))?;
                        }
                        part(&query.clauses, all(&query.clauses))?
                    }
                };
                scope.names.extend(columns);
                scope
                    .names
                    .extend(batches.iter().filter_map(|b| b.status.as_deref()));
            }
        }
    }
    Ok(match clauses.last() {
        Some(Clause::Return(_)) => scope.names,
        _ => HashSet::new(),
    })
}

fn set_value(item: &SetItem) -> Option<&Expr> {
    match item {
        SetItem::Prop { value, .. }
        | SetItem::Replace { value, .. }
        | SetItem::Merge { value, .. } => Some(value),
        SetItem::Labels { .. } => None,
    }
}

fn in_patterns(patterns: &[Pattern], scope: &Scope<'_, '_>) -> Result<(), ParseError> {
    let values = patterns.iter().flat_map(|p| p.props());
    exprs(values.map(|(_, value)| value), scope)
}

fn exprs<'e>(
    exprs: impl IntoIterator<Item = &'e Expr>,
    scope: &Scope<'_, '_>,
) -> Result<(), ParseError> {
    exprs
        .into_iter()
        .try_for_each(|e| expr(e, scope, &mut vec![]))
}

fn expr<'q>(
    e: &'q Expr,
    scope: &Scope<'_, '_>,
    locals: &mut Vec<&'q str>,
) -> Result<(), ParseError> {
    match e {
        Expr::Exists(pattern, at) => {
            let new = names(pattern).find(|name| !locals.contains(name) && !scope.has(name));
            if let Some(name) = new {
                return refuse(
                    at.0,
                    format!(
                        "variable {name} is not defined, and a pattern in an expression cannot \
                         define it: write EXISTS {{ pattern }}"
                    ),
                );
            }
            pattern
                .props()
                .into_iter()
                .try_for_each(|(_, e)| expr(e, scope, locals))
        }
        Expr::Subquery { query, .. } => branches(
            query,
            Some(&Scope {
                names: locals.iter().copied().collect(),
                outer: Some(scope),
            }),
        )
        .map(drop),
        e => {
            let mut result = Ok(());
            each_child(e, locals, &mut |e, locals| {
                if result.is_ok() {
                    result = expr(e, scope, locals);
                }
            });
            result
        }
    }
}
