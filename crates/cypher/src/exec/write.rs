//! Write operators. Each runs over every row of its segment: expressions are
//! evaluated against the transaction first, then the mutation is staged.
use super::eval::eval;
use super::plan::*;
use super::run::{Env, Flow, Row};
use super::val::{PathVal, Val};
use super::*;
use brainwire_store::graph as store;

fn semantic(message: impl Into<String>) -> ExecError {
    ExecError::Semantic(message.into())
}

/// Charge the overlay growth of staged writes to the query guard.
struct Overlay {
    bytes: usize,
}
impl Overlay {
    fn charge(&mut self, txn: &Txn<'_>, env: &Env<'_>) -> Result<(), ExecError> {
        let now = txn.estimated_memory_bytes();
        env.budget.charge(now.saturating_sub(self.bytes))?;
        self.bytes = now;
        Ok(())
    }
}

fn with_edge_write_budget<R>(
    env: &Env<'_>,
    props: &BTreeMap<String, Value>,
    mutation: impl FnOnce(&mut dyn FnMut(usize) -> Result<(), ExecError>) -> Result<R, ExecError>,
) -> Result<R, ExecError> {
    let _scope = env.budget.scope();
    if !props.is_empty() {
        // The write clones this patch and encodes it while the row is live.
        env.budget
            .charge(budget::map_bytes(props).saturating_mul(4))?;
    }
    let mut peak = 0usize;
    mutation(&mut |bytes| {
        // Key lookups and the row decode run in sequence.
        env.budget.charge(bytes.saturating_sub(peak))?;
        peak = peak.max(bytes);
        Ok(())
    })
}

/// A write clause over at least this many rows reads nodes and primary keys past the block
/// cache (`Txn::set_cold_reads`): a bulk load touches each once and must not evict what
/// queries keep hot. Smaller writes, and every query read, still fill the cache.
pub const BULK_WRITE_ROWS: usize = 1_000;

pub(super) fn apply(
    txn: &mut Txn<'_>,
    env: &Env<'_>,
    op: &Op,
    rows: Vec<Row>,
    wrote: &mut bool,
) -> Result<Vec<Row>, ExecError> {
    let previous = txn.set_cold_reads(rows.len() >= BULK_WRITE_ROWS);
    let result = apply_rows(txn, env, op, rows, wrote);
    txn.set_cold_reads(previous);
    result
}

fn apply_rows(
    txn: &mut Txn<'_>,
    env: &Env<'_>,
    op: &Op,
    rows: Vec<Row>,
    wrote: &mut bool,
) -> Result<Vec<Row>, ExecError> {
    let mut overlay = Overlay {
        bytes: txn.estimated_memory_bytes(),
    };
    match op {
        Op::Create(patterns) => {
            let mut out = vec![];
            for mut row in rows {
                for pattern in patterns {
                    write_pattern(txn, env, pattern, &mut row, true, true, &mut overlay)?;
                    *wrote = true;
                }
                out.push(row);
            }
            Ok(out)
        }
        Op::Merge {
            pattern,
            on_create,
            on_match,
        } => {
            let mut out = vec![];
            for mut row in rows {
                if let ([node], []) = (&pattern.nodes[..], &pattern.rels[..]) {
                    let found = existing(txn, env, node, &row)?;
                    if !found.is_empty() {
                        for id in found {
                            let mut row = row.clone();
                            row[node.slot] = Val::Node(id);
                            if let Some(path) = pattern.path {
                                row[path] = Val::Path(Box::new(PathVal {
                                    nodes: vec![id],
                                    rels: vec![],
                                }));
                            }
                            if !on_match.is_empty() {
                                *wrote |= set_items(txn, env, on_match, &row, &mut overlay)?;
                            }
                            env.budget.row(&row)?;
                            out.push(row);
                        }
                        continue;
                    }
                }
                let track = !on_create.is_empty() || !on_match.is_empty();
                let created =
                    write_pattern(txn, env, pattern, &mut row, false, track, &mut overlay)?;
                *wrote = true;
                let items = if created { on_create } else { on_match };
                if !items.is_empty() {
                    set_items(txn, env, items, &row, &mut overlay)?;
                }
                out.push(row);
            }
            Ok(out)
        }
        Op::Set(items) => {
            for row in &rows {
                *wrote |= set_items(txn, env, items, row, &mut overlay)?;
            }
            Ok(rows)
        }
        Op::Subquery(plan) => super::subquery::write(txn, env, plan, rows, wrote),
        Op::Delete { detach, targets } => {
            delete(txn, env, *detach, targets, &rows, wrote, &mut overlay)?;
            Ok(rows)
        }
        Op::Call {
            name, args, slots, ..
        } if name == ASSERT_NODE_STATE => {
            let (label, entity_id, expected) =
                procedures::node_state_arguments(args, &env_ctx(env, txn))?;
            let ty = env
                .catalog()
                .node_type(&label)
                .ok_or(ExecError::PreconditionFailed)?;
            // Cover both dependency keys and transient lookup key copies.
            env.budget.charge(384 + 3 * entity_id.len())?;
            if !store::guard_node_state::<ExecError>(txn, ty, &entity_id, &expected, |bytes| {
                env.budget.check_deadline()?;
                env.budget.charge(bytes)
            })? {
                return Err(ExecError::PreconditionFailed);
            }
            let mut rows = rows;
            for row in &mut rows {
                row[slots[0]] = Val::Bool(true);
            }
            Ok(rows)
        }
        Op::Call {
            name,
            args,
            yields,
            slots,
            ..
        } if name == "db.setNodeAcl" || name == "db.setNodeAcls" => {
            let mut out = vec![];
            for row in rows {
                let (stamps, produced) = {
                    let ctx = env_ctx(env, txn);
                    if name == "db.setNodeAcl" {
                        let (id, acl, produced) = procedures::prepare_node_acl(args, yields, &ctx)?;
                        (vec![(id, acl)], produced)
                    } else {
                        procedures::prepare_node_acls(args, yields, &ctx)?
                    }
                };
                for (id, acl) in &stamps {
                    store::set_node_acl(txn, *id, acl)?;
                }
                overlay.charge(txn, env)?;
                *wrote = true;
                for produced in produced {
                    let mut next = row.clone();
                    for (value, slot) in produced.into_iter().zip(slots) {
                        next[*slot] = value;
                    }
                    out.push(next);
                }
            }
            Ok(out)
        }
        Op::Call { name, args, .. } => {
            let values = args
                .iter()
                .map(|arg| super::eval::constant(arg, &env_ctx(env, txn)))
                .collect::<Result<Vec<_>, _>>()?;
            procedures::admin(txn, name, &values)?;
            *wrote = true;
            Ok(vec![])
        }
        _ => unreachable!("only write operators are applied"),
    }
}

fn env_ctx<'t, 'db>(env: &'t Env<'_>, txn: &'t Txn<'db>) -> Context<'t, 'db> {
    Context {
        txn,
        catalog: env.catalog(),
        params: env.params,
        budget: env.budget,
        visibility: env.visibility,
        checkpoint_dir: env.checkpoint_dir,
        vars: env.vars,
        cache: None,
        param_vals: Some(env.param_vals),
        in_sets: Some(&env.in_sets),
        partition: None,
        hybrid: None,
    }
}

fn props(
    env: &Env<'_>,
    txn: &Txn<'_>,
    row: &[Val],
    items: &[(String, Expr)],
) -> Result<BTreeMap<String, Value>, ExecError> {
    let ctx = env_ctx(env, txn);
    items
        .iter()
        .map(|(name, e)| Ok((name.clone(), eval(e, row, &ctx)?.into_value()?)))
        .collect()
}

/// A stable entity id for a node merged without one: its label-local property map.
fn derived_entity_id(props: &BTreeMap<String, Value>) -> Result<String, ExecError> {
    fn json(value: &Value) -> serde_json::Value {
        match value {
            Value::Null => serde_json::Value::Null,
            Value::Bool(b) => (*b).into(),
            Value::Int(i) => (*i).into(),
            Value::Float(f) => serde_json::Number::from_f64(*f)
                .map(serde_json::Value::Number)
                .unwrap_or_else(|| f.to_string().into()),
            Value::Str(s) => s.clone().into(),
            // Refused by the store.
            Value::Bytes(_) => serde_json::Value::Null,
            Value::List(items) => items.iter().map(json).collect(),
            Value::Map(map) => map.iter().map(|(k, v)| (k.clone(), json(v))).collect(),
            // Not the text alone, which is another value.
            Value::Temporal(t) => serde_json::json!({ t.type_name(): t.to_string() }),
        }
    }
    // At least what the JSON text takes: properties far too large are refused before they are
    // copied.
    fn least(value: &Value) -> usize {
        match value {
            Value::Str(s) => s.len(),
            Value::List(items) => items.iter().map(least).sum(),
            Value::Map(map) => map.iter().map(|(k, v)| k.len() + least(v)).sum(),
            _ => 1,
        }
    }
    let too_large =
        || semantic("MERGE without entity_id: properties too large to identify the node");
    if props.iter().map(|(k, v)| k.len() + least(v)).sum::<usize>() > 1000 {
        return Err(too_large());
    }
    let text = serde_json::to_string(&json(&Value::Map(props.clone())))
        .map_err(|e| semantic(e.to_string()))?;
    if text.len() > 1000 {
        return Err(too_large());
    }
    Ok(format!("~{text}"))
}

/// The nodes a MERGE without an `entity_id` finds: all those with its label and properties. One
/// that an earlier MERGE of the same properties created is found by its id, and ends the search.
fn existing(
    txn: &Txn<'_>,
    env: &Env<'_>,
    node: &WriteNode,
    row: &Row,
) -> Result<Vec<NodeId>, ExecError> {
    let Some(find) = &node.find else {
        return Ok(vec![]);
    };
    let ctx = env_ctx(env, txn);
    let ty = node
        .label
        .as_deref()
        .and_then(|label| env.catalog().node_type(label))
        .expect("validated label");
    let values = props(env, txn, row, &node.props)?;
    if let Some((name, _)) = values.iter().find(|(_, value)| **value == Value::Null) {
        // Nothing equals null: every run would create one more node.
        return Err(ExecError::statement(
            super::SEMANTIC,
            format!("cannot merge a node by {name}: its value is null"),
        ));
    }
    for id in store::find_by_entity_id(txn, &derived_entity_id(&values)?, Some(ty.id))? {
        let same = values.iter().try_fold(true, |same, (name, want)| {
            Ok::<_, ExecError>(same && graph::node_property(&ctx, id, name)? == *want)
        })?;
        if same {
            return Ok(vec![id]);
        }
    }
    let mut found = vec![];
    let result = super::run::run_match(&ctx, find, row.clone(), &mut |row| {
        if let Val::Node(id) = row[node.slot] {
            ctx.budget.charge(std::mem::size_of::<NodeId>())?;
            found.push(id);
        }
        Ok(())
    });
    match result {
        Err(Flow::Error(error)) => Err(error),
        _ => Ok(found),
    }
}

fn generated_entity_id() -> String {
    format!("~{}", uuid::Uuid::new_v4())
}

/// Create or merge one pattern; returns whether anything was created.
fn write_pattern(
    txn: &mut Txn<'_>,
    env: &Env<'_>,
    pattern: &WritePattern,
    row: &mut Row,
    create: bool,
    track_created: bool,
    overlay: &mut Overlay,
) -> Result<bool, ExecError> {
    let mut created = false;
    let mut ids = vec![];
    for node in &pattern.nodes {
        if node.bound {
            match &row[node.slot] {
                Val::Node(id) => ids.push(*id),
                Val::Null => {
                    return Err(semantic("cannot write a relationship to a null node"));
                }
                other => {
                    return Err(semantic(format!(
                        "expected a node, found {}",
                        other.type_name()
                    )));
                }
            }
            continue;
        }
        // In a longer pattern each node is found on its own: the one written first.
        if let Some(id) = existing(txn, env, node, row)?.into_iter().min() {
            row[node.slot] = Val::Node(id);
            ids.push(id);
            continue;
        }
        let label = node.label.as_deref().expect("planned label");
        let ty = env.catalog().node_type(label).expect("validated label");
        let mut values = props(env, txn, row, &node.props)?;
        let entity_id = match values.remove("entity_id") {
            Some(Value::Str(entity_id)) => entity_id,
            Some(_) => return Err(semantic("entity_id needs a string")),
            None if create => generated_entity_id(),
            // The id is taken when the node an earlier MERGE created changed since.
            None => {
                let derived = derived_entity_id(&values)?;
                if store::find_by_entity_id(txn, &derived, Some(ty.id))?.is_empty() {
                    derived
                } else {
                    generated_entity_id()
                }
            }
        };
        // A plain MERGE needs no existence probe: merge_node upserts.
        let exists =
            track_created && !store::find_by_entity_id(txn, &entity_id, Some(ty.id))?.is_empty();
        if create && exists {
            return Err(ExecError::ConstraintViolation(format!(
                "{label} entity_id {entity_id} already exists"
            )));
        }
        created |= !exists;
        let id = store::merge_node(txn, env.catalog(), label, &entity_id, &values)?;
        overlay.charge(txn, env)?;
        row[node.slot] = Val::Node(id);
        ids.push(id);
    }
    for (index, rel) in pattern.rels.iter().enumerate() {
        let (a, b) = (ids[index], ids[index + 1]);
        let (source, target) = match rel.direction {
            Direction::In => (b, a),
            _ => (a, b),
        };
        let values = props(env, txn, row, &rel.props)?;
        let ty = env
            .catalog()
            .edge_type(&rel.rel_type)
            .expect("validated type");
        if !ty.merge_key_fields.is_empty() {
            if create {
                return Err(semantic(
                    "CREATE is not supported for keyed relationship types; use MERGE",
                ));
            }
            for field in &ty.merge_key_fields {
                if !matches!(values.get(field), Some(Value::Str(value)) if !value.is_empty()) {
                    return Err(semantic(format!(
                        "relationship merge key {field} requires a nonempty string"
                    )));
                }
            }
            let (source, target, id, was_created) =
                with_edge_write_budget(env, &values, |control| {
                    store::merge_keyed_edge::<ExecError>(
                        txn,
                        env.catalog(),
                        source,
                        &rel.rel_type,
                        target,
                        rel.direction == Direction::Both,
                        &values,
                        control,
                    )
                })?;
            created |= was_created;
            overlay.charge(txn, env)?;
            row[rel.slot] = Val::Rel(Relationship {
                source,
                target,
                edge_type: ty.id,
                id,
            });
            continue;
        }
        let id = brainwire_core::ids::EdgeId::MERGED;
        let (source, target) = if rel.direction == Direction::Both
            && source != target
            && !store::edge_exists(txn, (source, ty.id, target, id))?
            && store::edge_exists(txn, (target, ty.id, source, id))?
        {
            (target, source)
        } else {
            (source, target)
        };
        created |= with_edge_write_budget(env, &values, |control| {
            store::merge_edge_with_outcome(
                txn,
                env.catalog(),
                source,
                &rel.rel_type,
                target,
                &values,
                Some(control),
            )
        })?;
        overlay.charge(txn, env)?;
        row[rel.slot] = Val::Rel(Relationship {
            source,
            target,
            edge_type: ty.id,
            id,
        });
    }
    if let Some(slot) = pattern.path {
        let rels: Vec<Val> = pattern.rels.iter().map(|r| row[r.slot].clone()).collect();
        row[slot] = eval::path(&ids, &rels)?;
    }
    Ok(created)
}

enum Target {
    Node(NodeId),
    Rel(Relationship),
}

/// Apply SET/REMOVE items for one row, one store write per entity.
fn set_items(
    txn: &mut Txn<'_>,
    env: &Env<'_>,
    items: &[SetPlan],
    row: &[Val],
    overlay: &mut Overlay,
) -> Result<bool, ExecError> {
    let mut changes: Vec<(Target, BTreeMap<String, Value>)> = vec![];
    {
        let ctx = env_ctx(env, txn);
        for item in items {
            let slot = match item {
                SetPlan::Prop { slot, .. }
                | SetPlan::Replace { slot, .. }
                | SetPlan::Merge { slot, .. }
                | SetPlan::Labels { slot, .. } => *slot,
            };
            let target = match &row[slot] {
                Val::Null => continue,
                Val::Node(id) => Target::Node(*id),
                Val::Rel(rel) => Target::Rel(*rel),
                other => {
                    return Err(semantic(format!(
                        "SET needs a node or relationship, found {}",
                        other.type_name()
                    )));
                }
            };
            let mut values = BTreeMap::new();
            match item {
                SetPlan::Prop { prop, value, .. } => {
                    values.insert(prop.clone(), eval(value, row, &ctx)?.into_value()?);
                }
                SetPlan::Replace { value, .. } | SetPlan::Merge { value, .. } => {
                    let map = match eval(value, row, &ctx)? {
                        Val::Map(map) => map
                            .into_iter()
                            .map(|(k, v)| Ok((k, v.into_value()?)))
                            .collect::<Result<BTreeMap<_, _>, ExecError>>()?,
                        Val::Node(id) => graph::node_out(&ctx, id)?.props,
                        Val::Rel(rel) => graph::edge_props(&ctx, &rel)?,
                        Val::Null => BTreeMap::new(),
                        other => {
                            return Err(semantic(format!(
                                "SET needs a map, found {}",
                                other.type_name()
                            )));
                        }
                    };
                    if matches!(item, SetPlan::Replace { .. }) {
                        let current = match &target {
                            Target::Node(id) => graph::node_out(&ctx, *id)?.props,
                            Target::Rel(rel) => graph::edge_props(&ctx, rel)?,
                        };
                        for key in current.into_keys() {
                            if key != "entity_id" {
                                values.insert(key, Value::Null);
                            }
                        }
                    }
                    values.extend(map);
                    values.remove("entity_id");
                }
                SetPlan::Labels { labels, remove, .. } => {
                    let Target::Node(id) = target else {
                        return Err(semantic("labels belong to nodes"));
                    };
                    let label = graph::label_of(&ctx, id)?;
                    if labels.iter().any(|l| (*l == *label) == *remove) {
                        return Err(ExecError::Unsupported(
                            "a node's label is fixed when it is created".into(),
                        ));
                    }
                    continue;
                }
            }
            match changes.iter_mut().find(|(t, _)| match (t, &target) {
                (Target::Node(a), Target::Node(b)) => a == b,
                (Target::Rel(a), Target::Rel(b)) => a == b,
                _ => false,
            }) {
                Some((_, existing)) => existing.extend(values),
                None => changes.push((target, values)),
            }
        }
    }
    let wrote = !changes.is_empty();
    for (target, values) in changes {
        match target {
            Target::Node(id) => store::update_node(txn, env.catalog(), id, &values)?,
            Target::Rel(rel) => {
                let keyed = env
                    .catalog()
                    .edge_types
                    .iter()
                    .find(|ty| ty.id == rel.edge_type)
                    .is_some_and(|ty| !ty.merge_key_fields.is_empty());
                if !keyed && rel.id != brainwire_core::ids::EdgeId::MERGED {
                    return Err(ExecError::Unsupported(
                        "SET on a relationship created outside MERGE".into(),
                    ));
                }
                let name = {
                    let ctx = env_ctx(env, txn);
                    graph::type_of(&ctx, &rel)?.to_string()
                };
                if !store::edge_exists(txn, (rel.source, rel.edge_type, rel.target, rel.id))? {
                    continue;
                }
                with_edge_write_budget(env, &values, |control| {
                    store::update_edge_with_control(
                        txn,
                        env.catalog(),
                        &name,
                        (rel.source, rel.target, rel.id),
                        &values,
                        Some(control),
                    )
                })?;
            }
        }
        overlay.charge(txn, env)?;
    }
    Ok(wrote)
}

fn delete(
    txn: &mut Txn<'_>,
    env: &Env<'_>,
    detach: bool,
    targets: &[Expr],
    rows: &[Row],
    wrote: &mut bool,
    overlay: &mut Overlay,
) -> Result<(), ExecError> {
    let mut nodes = BTreeSet::new();
    let mut rels = BTreeSet::new();
    {
        let ctx = env_ctx(env, txn);
        fn collect(
            value: Val,
            nodes: &mut BTreeSet<NodeId>,
            rels: &mut BTreeSet<Relationship>,
        ) -> Result<(), ExecError> {
            match value {
                Val::Null => {}
                Val::Node(id) => {
                    nodes.insert(id);
                }
                Val::Rel(rel) => {
                    rels.insert(rel);
                }
                Val::Path(path) => {
                    nodes.extend(path.nodes);
                    rels.extend(path.rels);
                }
                Val::List(items) => {
                    for item in items {
                        collect(item, nodes, rels)?;
                    }
                }
                other => {
                    return Err(ExecError::Semantic(format!(
                        "DELETE needs a node, relationship or path, found {}",
                        other.type_name()
                    )));
                }
            }
            Ok(())
        }
        for row in rows {
            for target in targets {
                env.budget.check_deadline()?;
                collect(eval(target, row, &ctx)?, &mut nodes, &mut rels)?;
            }
        }
    }
    for rel in rels {
        *wrote |= store::delete_edge(txn, rel.source, rel.edge_type, rel.target, rel.id)?;
        overlay.charge(txn, env)?;
    }
    for id in nodes {
        if !store::node_exists(txn, id)? {
            continue;
        }
        if !detach && has_relationship(txn, id)? {
            return Err(ExecError::ConstraintViolation(format!(
                "cannot delete node {} because it still has relationships; use DETACH DELETE",
                id.element_id()
            )));
        }
        {
            let _scope = env.budget.scope();
            store::detach_delete_with_control(txn, env.catalog(), id, |bytes| {
                env.budget.charge(bytes)
            })?;
        }
        overlay.charge(txn, env)?;
        *wrote = true;
    }
    Ok(())
}

fn has_relationship(txn: &Txn<'_>, id: NodeId) -> Result<bool, ExecError> {
    for cf in [brainwire_store::txn::Cf::Out, brainwire_store::txn::Cf::In] {
        match store::visit_edges::<Flow>(txn, cf, id, |_| Err(Flow::Stop)) {
            Ok(()) => {}
            Err(Flow::Stop) => return Ok(true),
            Err(Flow::Error(error)) => return Err(error),
        }
    }
    Ok(false)
}
