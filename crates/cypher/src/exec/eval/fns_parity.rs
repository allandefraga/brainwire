//! Scalar functions added for FalkorDB parity: strings, lists, math, JSON, points, vectors and
//! the governed `inDegree` / `outDegree` / `hasLabels`. A child of `eval`, reached by one
//! dispatch line there; the names and arities live in `crate::functions::EXTRA`.
use super::super::val::{equals, sort_cmp, Key, Val};
use super::*;
use brainwire_core::ids::EdgeTypeId;
use brainwire_core::temporal::Kind;
use brainwire_core::vector::{coordinate, Similarity};
use brainwire_store::txn::Cf;

const EARTH_RADIUS_M: f64 = 6_378_140.0;

fn is_point(map: &BTreeMap<String, Val>) -> bool {
    map.len() == 2 && map.contains_key("latitude") && map.contains_key("longitude")
}

fn list_arg(v: Val, what: &str) -> Result<Option<Vec<Val>>, ExecError> {
    match v {
        Val::Null => Ok(None),
        Val::List(items) => Ok(Some(items.into_vec())),
        other => Err(type_error(what, &other)),
    }
}

fn num(v: &Val, what: &str) -> Result<Option<f64>, ExecError> {
    match v {
        Val::Null => Ok(None),
        Val::Int(i) => Ok(Some(*i as f64)),
        Val::Float(f) => Ok(Some(*f)),
        other => Err(type_error(what, other)),
    }
}

fn bool_arg(args: &[Val], at: usize, default: bool, what: &str) -> Result<Option<bool>, ExecError> {
    match args.get(at) {
        None => Ok(Some(default)),
        Some(Val::Null) => Ok(None),
        Some(Val::Bool(b)) => Ok(Some(*b)),
        Some(other) => Err(type_error(what, other)),
    }
}

/// A position into a list of `len` items: negative counts from the end. `extra` is 1 for an
/// insert (one past the end is a valid slot), 0 for a remove.
fn position(index: i64, len: usize, extra: i64) -> Option<usize> {
    let len = len as i64;
    let at = if index < 0 {
        len + extra + index
    } else {
        index
    };
    (0..len + extra).contains(&at).then_some(at as usize)
}

fn json(v: &Val, out: &mut Growing<'_, '_, '_>) -> Result<(), ExecError> {
    out.ctx.budget.tick()?;
    match v {
        Val::Null => out.push("null")?,
        Val::Bool(b) => out.push(if *b { "true" } else { "false" })?,
        Val::Int(i) => out.push(&i.to_string())?,
        Val::Float(f) if f.is_finite() => out.push(&f.to_string())?,
        Val::Float(_) => out.push("null")?,
        Val::Str(s) => json_string(s, out)?,
        Val::List(items) => {
            out.push("[")?;
            for (i, item) in items.iter().enumerate() {
                if i > 0 {
                    out.push(",")?;
                }
                json(item, out)?;
            }
            out.push("]")?;
        }
        Val::Map(map) => {
            out.push("{")?;
            for (i, (k, item)) in map.iter().enumerate() {
                if i > 0 {
                    out.push(",")?;
                }
                json_string(k, out)?;
                out.push(":")?;
                json(item, out)?;
            }
            out.push("}")?;
        }
        Val::Temporal(t) => json_string(&t.to_string(), out)?,
        other => return Err(type_error("toJSON", other)),
    }
    if out.out.len() > 64 << 20 {
        return Err(semantic("toJSON output is too large"));
    }
    Ok(())
}

fn json_string(s: &str, out: &mut Growing<'_, '_, '_>) -> Result<(), ExecError> {
    out.push("\"")?;
    let mut plain = 0;
    for (at, c) in s.char_indices() {
        let code;
        let escaped = match c {
            '"' => "\\\"",
            '\\' => "\\\\",
            '\n' => "\\n",
            '\r' => "\\r",
            '\t' => "\\t",
            c if (c as u32) < 0x20 => {
                code = format!("\\u{:04x}", c as u32);
                &code
            }
            _ => continue,
        };
        out.push(&s[plain..at])?;
        out.push(escaped)?;
        plain = at + c.len_utf8();
    }
    out.push(&s[plain..])?;
    out.push("\"")
}

fn vector(v: &Val, what: &str) -> Result<Option<Vec<f64>>, ExecError> {
    let Val::List(items) = v else {
        return if v.is_null() {
            Ok(None)
        } else {
            Err(type_error(what, v))
        };
    };
    items
        .iter()
        .map(|x| match x {
            Val::Int(i) => Ok(*i as f64),
            Val::Float(f) => Ok(*f),
            other => Err(type_error(what, other)),
        })
        .collect::<Result<Vec<_>, _>>()
        .map(Some)
}

type VectorPair = (Vec<f64>, Vec<f64>);

fn vector_pair(args: &[Val], what: &str) -> Result<Option<VectorPair>, ExecError> {
    let (Some(a), Some(b)) = (vector(&args[0], what)?, vector(&args[1], what)?) else {
        return Ok(None);
    };
    if a.len() != b.len() {
        return Err(semantic(format!(
            "{what} needs vectors of the same dimension"
        )));
    }
    Ok(Some((a, b)))
}

fn point_parts(v: &Val, what: &str) -> Result<Option<(f64, f64)>, ExecError> {
    match v {
        Val::Null => Ok(None),
        Val::Map(m) if is_point(m) => match (&m["latitude"], &m["longitude"]) {
            (Val::Float(a), Val::Float(b)) => Ok(Some((*a, *b))),
            _ => Err(type_error(what, v)),
        },
        other => Err(type_error(what, other)),
    }
}

/// Edges of `node` the reader may see, whose other end it may see, in one direction.
fn degree(
    ctx: &Context<'_, '_>,
    node: NodeId,
    cf: Cf,
    types: &BTreeSet<EdgeTypeId>,
    all_types: bool,
) -> Result<i64, ExecError> {
    let mut count = 0i64;
    let mut each = |edge: brainwire_store::graph::EdgeRef| -> Result<(), ExecError> {
        ctx.budget.tick()?;
        let (source, target) = if cf == Cf::Out {
            (node, edge.other)
        } else {
            (edge.other, node)
        };
        let rel = Relationship {
            source,
            target,
            edge_type: edge.edge_type,
            id: edge.id,
        };
        let _scope = ctx.budget.scope();
        if graph::visible(ctx, edge.other)? && graph::edge_visible(ctx, &rel)? {
            count += 1;
        }
        Ok(())
    };
    if all_types {
        brainwire_store::graph::visit_edges::<ExecError>(ctx.txn, cf, node, &mut each)?;
    } else {
        for ty in types {
            brainwire_store::graph::visit_edges_of_type::<ExecError>(
                ctx.txn, cf, node, *ty, &mut each,
            )?;
        }
    }
    Ok(count)
}

fn degree_fn(name: &str, args: &[Val], ctx: &Context<'_, '_>) -> Result<Val, ExecError> {
    let id = match &args[0] {
        Val::Null => return Ok(Val::Null),
        Val::Node(id) => *id,
        other => return Err(type_error(name, other)),
    };
    // A node the reader cannot see reveals nothing, not even a zero.
    if !graph::visible(ctx, id)? {
        return Ok(Val::Null);
    }
    // A set: a type named twice counts once.
    let mut types = BTreeSet::new();
    for t in &args[1..] {
        match t {
            Val::Str(s) => types.extend(ctx.catalog.edge_type(s).map(|t| t.id)),
            Val::Null => {}
            other => return Err(type_error(name, other)),
        }
    }
    let cf = if name == "outdegree" { Cf::Out } else { Cf::In };
    Ok(Val::Int(degree(ctx, id, cf, &types, args.len() == 1)?))
}

fn take(args: &mut [Val], i: usize) -> Val {
    std::mem::replace(&mut args[i], Val::Null)
}

fn regex_arg<'a>(args: &'a [Val], at: usize, what: &str) -> Result<Option<&'a str>, ExecError> {
    let pattern = str_arg(&args[at], what)?;
    pattern.map(check_length).transpose()?;
    Ok(pattern)
}

pub(super) fn check_length(pattern: &str) -> Result<(), ExecError> {
    if pattern.len() > REGEX_PATTERN_BYTES {
        return Err(semantic(
            "regular expression exceeds the 4096-byte pattern limit",
        ));
    }
    Ok(())
}

/// The unanchored regex for `pattern`: the previous row's when the pattern repeats, else
/// compiled. The one kept for the next row counts against the query budget, as `=~`'s does.
pub(super) fn search_regex(
    pattern: &str,
    budget: &Budget<'_>,
) -> Result<regex_automata::meta::Regex, ExecError> {
    if let Some(regex) = budget.cached_search_regex(pattern) {
        return Ok(regex);
    }
    budget.drop_search_regex();
    let credit = REGEX_TEMPORARY_BYTES + pattern.len() + 256;
    let keep = budget.try_retain_cache(credit, 0)?;
    let _scope = budget.scope();
    if !keep {
        budget.charge(REGEX_TEMPORARY_BYTES)?;
    }
    let regex = compile_regex_mode(pattern, false).inspect_err(|_| {
        if keep {
            budget.release_cache(credit);
        }
    })?;
    if keep {
        budget.store_search_regex(pattern, &regex, credit);
    }
    Ok(regex)
}

/// Kept out of line: inlined into `function` it would grow the stack frame of every nested call.
#[inline(never)]
pub(super) fn call(
    name: &str,
    mut args: Vec<Val>,
    ctx: &Context<'_, '_>,
) -> Result<Val, ExecError> {
    Ok(match name {
        "||" => match (&args[0], &args[1]) {
            (Val::Null, _) | (_, Val::Null) => Val::Null,
            (Val::Str(a), Val::Str(b)) => {
                admit(ctx, a.len() + b.len())?;
                Val::Str([a.as_str(), b].concat())
            }
            (Val::Str(_), other) | (other, _) => return Err(type_error("||", other)),
        },
        "string.join" => {
            let Some(items) = list_arg(take(&mut args, 0), name)? else {
                return Ok(Val::Null);
            };
            let delimiter = match args.get(1) {
                None => "",
                Some(Val::Str(s)) => s.as_str(),
                Some(Val::Null) => return Ok(Val::Null),
                Some(other) => return Err(type_error(name, other)),
            };
            // Measured, admitted, then built at its exact size.
            let mut bytes = 0usize;
            for (i, item) in items.iter().enumerate() {
                ctx.budget.tick()?;
                let Val::Str(s) = item else {
                    return Err(type_error(name, item));
                };
                bytes += s.len() + if i > 0 { delimiter.len() } else { 0 };
                if bytes > (64 << 20) {
                    return Err(semantic("string.join output is too large"));
                }
            }
            admit(ctx, bytes)?;
            let mut out = String::with_capacity(bytes);
            for (i, item) in items.iter().enumerate() {
                ctx.budget.tick()?;
                if i > 0 {
                    out.push_str(delimiter);
                }
                if let Val::Str(s) = item {
                    out.push_str(s);
                }
            }
            Val::Str(out)
        }
        "string.matchregex" => {
            let (text, pattern) = (str_arg(&args[0], name)?, regex_arg(&args, 1, name)?);
            // Checked before the text is: a bad pattern fails whatever the text holds.
            let regex = pattern.map(|p| search_regex(p, ctx.budget)).transpose()?;
            let (Some(text), Some(regex)) = (text, regex) else {
                return Ok(Val::Null);
            };
            let groups = regex
                .group_info()
                .group_len(regex_automata::PatternID::ZERO);
            let mut matches = vec![];
            for caps in regex.captures_iter(text) {
                // Nested groups may each repeat the whole text.
                let spans = || (0..groups).map(|g| caps.get_group(g));
                let bytes = spans().flatten().map(|span| span.range().len());
                ctx.budget.charge(
                    bytes
                        .sum::<usize>()
                        .saturating_add((groups + 1) * std::mem::size_of::<Val>()),
                )?;
                let row = spans().map(|span| match span {
                    Some(span) => Val::Str(text[span.range()].to_string()),
                    None => Val::Null,
                });
                matches.push(Val::List(row.collect()));
            }
            ctx.budget.check_deadline()?;
            Val::List(matches.into())
        }
        "string.replaceregex" => {
            let (text, pattern, with) = (
                str_arg(&args[0], name)?,
                regex_arg(&args, 1, name)?,
                str_arg(&args[2], name)?,
            );
            let regex = pattern.map(|p| search_regex(p, ctx.budget)).transpose()?;
            let (Some(text), Some(regex), Some(with)) = (text, regex, with) else {
                return Ok(Val::Null);
            };
            let mut out = Growing::new(ctx);
            let mut last = 0;
            for m in regex.find_iter(text) {
                ctx.budget.tick()?;
                out.push(&text[last..m.start()])?;
                out.push(with)?;
                last = m.end();
            }
            out.push(&text[last..])?;
            ctx.budget.check_deadline()?;
            out.done()
        }
        "tostringlist" => match take(&mut args, 0) {
            Val::Null => Val::Null,
            Val::List(items) => Val::List(
                items
                    .into_iter()
                    .map(|v| match v {
                        Val::Str(_) => Ok(v),
                        Val::Int(_) | Val::Float(_) | Val::Bool(_) => {
                            let v = Val::Str(text(&v)?);
                            ctx.budget.charge(v.bytes())?;
                            Ok(v)
                        }
                        _ => Ok(Val::Null),
                    })
                    .collect::<Result<_, ExecError>>()?,
            ),
            other => return Err(type_error(name, &other)),
        },
        "intern" => take(&mut args, 0),
        "btrim" => {
            let Some(s) = str_arg(&args[0], name)? else {
                return Ok(Val::Null);
            };
            let kept = match args.get(1) {
                None => s.trim_matches(super::blank),
                Some(Val::Null) => return Ok(Val::Null),
                Some(Val::Str(chars)) => {
                    // One by one: `collect` would make room for as many as the text is long.
                    let mut set = HashSet::new();
                    for c in chars.chars() {
                        set.insert(c);
                    }
                    s.trim_matches(|c| set.contains(&c))
                }
                Some(other) => return Err(type_error(name, other)),
            };
            copy(kept, ctx)?
        }
        "char_length" | "character_length" => match str_arg(&args[0], name)? {
            None => Val::Null,
            Some(s) => Val::Int(s.chars().count() as i64),
        },
        "typeof" => Val::Str(
            match &args[0] {
                Val::Null => "Null",
                Val::Bool(_) => "Boolean",
                Val::Int(_) => "Integer",
                Val::Float(_) => "Float",
                Val::Str(_) => "String",
                Val::Bytes(_) => "ByteArray",
                Val::List(_) => "List",
                Val::Map(m) if is_point(m) => "Point",
                Val::Map(_) => "Map",
                Val::Node(_) => "Node",
                Val::Rel(_) => "Edge",
                Val::Path(_) => "Path",
                Val::Temporal(t) => match t.kind() {
                    Some(Kind::Date) => "Date",
                    Some(Kind::LocalTime | Kind::Time) => "Time",
                    Some(Kind::LocalDateTime | Kind::DateTime) => "Datetime",
                    None => "Duration",
                },
            }
            .into(),
        ),
        "haslabels" => {
            let id = match &args[0] {
                Val::Null => return Ok(Val::Null),
                Val::Node(id) => *id,
                other => return Err(type_error(name, other)),
            };
            let Some(wanted) = list_arg(take(&mut args, 1), name)? else {
                return Ok(Val::Null);
            };
            let label = graph::label_of(ctx, id)?;
            let mut all = true;
            for w in &wanted {
                match w {
                    Val::Str(w) => all &= *w == *label,
                    other => return Err(type_error(name, other)),
                }
            }
            Val::Bool(all)
        }
        "list.sort" => {
            let Some(mut items) = list_arg(take(&mut args, 0), name)? else {
                return Ok(Val::Null);
            };
            let Some(ascending) = bool_arg(&args, 1, true, name)? else {
                return Ok(Val::Null);
            };
            // What a stable sort works in.
            ctx.budget
                .charge_work(items.len().saturating_mul(std::mem::size_of::<Val>()))?;
            ctx.budget.check_deadline()?;
            items.sort_by(|a, b| {
                let o = sort_cmp(a, b);
                if ascending {
                    o
                } else {
                    o.reverse()
                }
            });
            ctx.budget.check_deadline()?;
            Val::List(items.into())
        }
        "list.dedup" => {
            let Some(items) = list_arg(take(&mut args, 0), name)? else {
                return Ok(Val::Null);
            };
            // Sort positions by value, keep the first occurrence of each run of equals.
            ctx.budget.charge_work(
                items
                    .len()
                    .saturating_mul(2 * std::mem::size_of::<usize>() + 1),
            )?;
            let mut order: Vec<usize> = (0..items.len()).collect();
            ctx.budget.check_deadline()?;
            order.sort_by(|&a, &b| sort_cmp(&items[a], &items[b]).then(a.cmp(&b)));
            let mut keep = vec![false; items.len()];
            let mut previous: Option<usize> = None;
            for &i in &order {
                ctx.budget.tick()?;
                let same = previous.is_some_and(|p| {
                    (items[p].is_null() && items[i].is_null())
                        || equals(&items[p], &items[i]) == Some(true)
                });
                if !same {
                    keep[i] = true;
                    previous = Some(i);
                }
            }
            Val::List(
                items
                    .into_iter()
                    .zip(keep)
                    .filter_map(|(v, k)| k.then_some(v))
                    .collect(),
            )
        }
        "list.remove" => {
            let Some(mut items) = list_arg(take(&mut args, 0), name)? else {
                return Ok(Val::Null);
            };
            let Val::Int(index) = args[1] else {
                return if args[1].is_null() {
                    Ok(Val::Null)
                } else {
                    Err(type_error(name, &args[1]))
                };
            };
            let count = match args.get(2) {
                None => 1,
                Some(Val::Int(c)) => *c,
                Some(Val::Null) => return Ok(Val::Null),
                Some(other) => return Err(type_error(name, other)),
            };
            if let (Some(at), true) = (position(index, items.len(), 0), count > 0) {
                let end = at.saturating_add(count as usize).min(items.len());
                items.drain(at..end);
            }
            Val::List(items.into())
        }
        "list.insert" | "list.insertlistelements" => {
            let many = name == "list.insertlistelements";
            let Some(mut items) = list_arg(take(&mut args, 0), name)? else {
                return Ok(Val::Null);
            };
            let Val::Int(index) = args[if many { 2 } else { 1 }] else {
                let bad = &args[if many { 2 } else { 1 }];
                return if bad.is_null() {
                    Ok(Val::Null)
                } else {
                    Err(type_error(name, bad))
                };
            };
            let Some(duplicates) = bool_arg(&args, 3, true, name)? else {
                return Ok(Val::Null);
            };
            let mut new = if many {
                match list_arg(take(&mut args, 1), name)? {
                    Some(v) => v,
                    None => return Ok(Val::List(items.into())),
                }
            } else {
                match take(&mut args, 2) {
                    Val::Null => return Ok(Val::List(items.into())),
                    v => vec![v],
                }
            };
            let Some(at) = position(index, items.len(), 1) else {
                return Ok(Val::List(items.into()));
            };
            if !duplicates {
                admit(ctx, items.iter().chain(&new).map(Val::bytes).sum())?;
                ctx.budget
                    .charge_work(items.len().saturating_mul(std::mem::size_of::<Val>()))?;
                let mut seen = HashSet::with_capacity(items.len());
                for v in &items {
                    ctx.budget.tick()?;
                    seen.insert(Key(vec![v.clone()]));
                }
                let mut fresh = Vec::with_capacity(new.len());
                for v in new {
                    ctx.budget.tick()?;
                    // A value that does not equal itself (null inside, NaN) is no duplicate.
                    if seen.insert(Key(vec![v.clone()])) || equals(&v, &v) != Some(true) {
                        fresh.push(v);
                    }
                }
                new = fresh;
            }
            admit(ctx, new.iter().map(Val::bytes).sum())?;
            items.reserve_exact(new.len());
            items.splice(at..at, new);
            Val::List(items.into())
        }
        "pow" | "atan2" => match (num(&args[0], name)?, num(&args[1], name)?) {
            (Some(a), Some(b)) => Val::Float(if name == "pow" { a.powf(b) } else { a.atan2(b) }),
            _ => Val::Null,
        },
        "sin" | "cos" | "tan" | "cot" | "asin" | "acos" | "atan" | "degrees" | "radians"
        | "haversin" | "log2" => match num(&args[0], name)? {
            None => Val::Null,
            Some(x) => Val::Float(match name {
                "sin" => x.sin(),
                "cos" => x.cos(),
                "tan" => x.tan(),
                "cot" => 1.0 / x.tan(),
                "asin" => x.asin(),
                "acos" => x.acos(),
                "atan" => x.atan(),
                "degrees" => x.to_degrees(),
                "radians" => x.to_radians(),
                "haversin" => (1.0 - x.cos()) / 2.0,
                _ => x.log2(),
            }),
        },
        "isnan" => match num(&args[0], name)? {
            None => Val::Null,
            Some(x) => Val::Bool(x.is_nan()),
        },
        "randomuuid" => Val::Str(uuid::Uuid::new_v4().to_string()),
        "tojson" => {
            let mut out = Growing::new(ctx);
            json(&args[0], &mut out)?;
            out.done()
        }
        "point" => {
            let Val::Map(m) = &args[0] else {
                return if args[0].is_null() {
                    Ok(Val::Null)
                } else {
                    Err(type_error(name, &args[0]))
                };
            };
            let part = |key: &str, limit: f64| -> Result<f64, ExecError> {
                match m.get(key) {
                    Some(v @ (Val::Int(_) | Val::Float(_))) => {
                        let x = num(v, name)?.unwrap_or(f64::NAN);
                        if x.abs() <= limit {
                            Ok(x)
                        } else {
                            Err(semantic(format!("point {key} is out of range")))
                        }
                    }
                    _ => Err(semantic("point needs numeric latitude and longitude")),
                }
            };
            if m.len() != 2 {
                return Err(semantic("point accepts only latitude and longitude"));
            }
            Val::Map(BTreeMap::from([
                ("latitude".to_string(), Val::Float(part("latitude", 90.0)?)),
                (
                    "longitude".to_string(),
                    Val::Float(part("longitude", 180.0)?),
                ),
            ]))
        }
        "distance" => {
            let (Some((la1, lo1)), Some((la2, lo2))) =
                (point_parts(&args[0], name)?, point_parts(&args[1], name)?)
            else {
                return Ok(Val::Null);
            };
            let (p1, p2) = (la1.to_radians(), la2.to_radians());
            let h = ((p2 - p1) / 2.0).sin().powi(2)
                + p1.cos() * p2.cos() * ((lo2 - lo1).to_radians() / 2.0).sin().powi(2);
            Val::Float(2.0 * EARTH_RADIUS_M * h.sqrt().min(1.0).asin())
        }
        "vecf32" => match vector(&args[0], name)? {
            None => Val::Null,
            Some(v) => {
                admit(ctx, v.len() * std::mem::size_of::<Val>())?;
                Val::List(
                    v.into_iter()
                        .map(|x| Val::Float(f64::from(x as f32)))
                        .collect(),
                )
            }
        },
        "vec.euclideandistance" | "vec.cosinedistance" => match vector_pair(&args, name)? {
            None => Val::Null,
            Some((a, b)) => {
                ctx.budget.check_deadline()?;
                if name == "vec.euclideandistance" {
                    Val::Float(
                        a.iter()
                            .zip(&b)
                            .map(|(x, y)| (x - y).powi(2))
                            .sum::<f64>()
                            .sqrt(),
                    )
                } else {
                    let dot: f64 = a.iter().zip(&b).map(|(x, y)| x * y).sum();
                    let (na, nb) = (
                        a.iter().map(|x| x * x).sum::<f64>().sqrt(),
                        b.iter().map(|x| x * x).sum::<f64>().sqrt(),
                    );
                    Val::Float(if na == 0.0 || nb == 0.0 {
                        1.0
                    } else {
                        1.0 - dot / (na * nb)
                    })
                }
            }
        },
        "vector.similarity.cosine" | "vector.similarity.euclidean" => {
            let Some((a, b)) = vector_pair(&args, name)? else {
                return Ok(Val::Null);
            };
            ctx.budget.check_deadline()?;
            let similarity = if name == "vector.similarity.cosine" {
                Similarity::Cosine
            } else {
                Similarity::Euclidean
            };
            let single = |v: Vec<f64>| -> Result<Vec<f32>, ExecError> {
                v.into_iter()
                    .map(coordinate)
                    .collect::<Option<Vec<f32>>>()
                    .filter(|v| !v.is_empty() && similarity.accepts(v))
                    .ok_or_else(|| {
                        semantic(format!(
                            "{name} needs vectors that are finite in 32 bits, not empty and, for cosine, not all zeros"
                        ))
                    })
            };
            Val::Float(similarity.score(&single(a)?, &single(b)?))
        }
        "indegree" | "outdegree" => degree_fn(name, &args, ctx)?,
        _ => return Err(ExecError::Unsupported(format!("function {name}"))),
    })
}
