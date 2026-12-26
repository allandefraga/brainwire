//! `MATCH (n:L) ... ORDER BY n.p LIMIT k` from an index on `p`: read in order, and only until
//! `k` rows are found and every node tied with the last of them was seen. The rows go through
//! the usual filters and the usual sort, so later ORDER BY keys and ties need nothing here.
//! `ORDER BY n.entity_id` is read from the label in that order in the same way, when
//! [`ProjectPlan::by_entity`] leaves the choice to this moment.
use super::*;
use brainwire_store::graph::Placed;
use std::cell::RefCell;

#[cfg(test)]
mod tests;

#[cfg(test)]
thread_local! {
    /// How many queries an ordered index answered.
    static SERVED: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

struct TopK<'p> {
    ty: &'p brainwire_core::schema::NodeType,
    field: &'p str,
    node: &'p NodeStep,
    filters: &'p [Expr],
    projection: &'p ProjectPlan,
    /// No row can have null here, which the index leaves out.
    never_null: bool,
}

/// Runs `segment` over `input`, into the projection that ends it.
pub(super) fn project(
    ctx: &Context<'_, '_>,
    segment: &[Op],
    projection: &ProjectPlan,
    input: Rows,
) -> Result<Rows, ExecError> {
    let top = TopK::new(ctx, segment, projection, input.held());
    let patience = top.as_ref().and_then(|top| top.patience(ctx));
    let (Some(top), Some(mut left)) = (top, patience) else {
        return project_rows(ctx, segment, projection, input);
    };
    if let Some(rows) = top.walk(ctx, &mut left) {
        return Ok(rows);
    }
    match project_rows(ctx, segment, projection, input) {
        // Whether the walk went to its end depends on nodes that a restricted reader is not
        // shown, so it must not decide between an answer and an error (of a row past the page).
        Err(error)
            if left == 0
                && graph::id_key(ctx).is_some()
                && !matches!(error, ExecError::TimedOut) =>
        {
            top.walk(ctx, &mut usize::MAX.clone()).ok_or(error)
        }
        result => result,
    }
}

impl<'p> TopK<'p> {
    fn new(
        ctx: &Context<'p, '_>,
        segment: &'p [Op],
        projection: &'p ProjectPlan,
        input: &[Row],
    ) -> Option<Self> {
        let ([Op::Match(matched)], [row]) = (segment, input) else {
            return None;
        };
        let [Step {
            kind: StepKind::Anchor(node),
            filters,
        }] = matched.steps.as_slice()
        else {
            return None;
        };
        if matched.optional
            || !matched.pre.is_empty()
            || node.bound
            || projection.aggregate.is_some()
            || projection.distinct
            || projection.presorted
            || projection.limit.is_none()
            || ctx.hybrid.is_some()
            || !row.iter().all(Val::is_null)
        {
            return None;
        }
        let [label] = node.labels.as_slice() else {
            return None;
        };
        let ty = ctx.catalog.node_type(label)?;
        if projection.by_entity {
            return Some(Self {
                ty,
                field: "entity_id",
                node,
                filters,
                projection,
                never_null: true,
            });
        }
        let is_node = |e: &Expr| matches!(e, Expr::Var(v) if ctx.vars.slot(v) == Some(node.slot));
        let property = |e: &'p Expr| match e {
            Expr::Prop(base, field) if is_node(base) => Some(field.as_str()),
            _ => None,
        };
        let (by, descending) = projection.order.first()?;
        let column = |slot| projection.items.iter().find(|(_, to)| Some(*to) == slot);
        let field = match by {
            Expr::Var(name) => property(&column(ctx.vars.slot(name))?.0)?,
            // ORDER BY reads the columns first: one may have taken the name of the node.
            _ if column(Some(node.slot)).is_some_and(|(e, _)| !is_node(e)) => return None,
            by => property(by)?,
        };
        let not_null =
            |e: &'p Expr| matches!(e, Expr::IsNull(e, true) if property(e) == Some(field));
        let never_null = match &node.access {
            Access::Scan => filters.iter().any(not_null),
            Access::IndexRange { field: by, .. } | Access::IndexPrefix(by, _) if by == field => {
                true
            }
            _ => return None,
        };
        // Null comes first in descending order.
        (ty.index_online(field) && (never_null || !*descending)).then_some(Self {
            ty,
            field,
            node,
            filters,
            projection,
            never_null,
        })
    }

    /// How many index entries to read before the usual plan takes over: a small part of what
    /// that plan reads, and none for a page larger than that. Rejected and hidden nodes count,
    /// and so do ties. `None`: there is no page to read, whatever the graph holds.
    fn patience(&self, ctx: &Context<'_, '_>) -> Option<usize> {
        let count = |e: &Option<Expr>| e.as_ref().map_or(Ok(0), |e| eval::limit(e, ctx)).ok();
        let limit = count(&self.projection.limit).filter(|limit| *limit > 0)?;
        let keep = limit.saturating_add(count(&self.projection.skip)?);
        if self.projection.by_entity {
            let first = label_first(ctx, self.node, self.projection);
            return Some(if first { usize::MAX } else { 0 });
        }
        let nodes = store::node_seq_bound(ctx.txn, self.ty.id).ok()? as usize;
        let patience = keep.saturating_mul(4).saturating_add(1024);
        let patience = patience.min((nodes / 16).max(64));
        Some(if keep <= patience { patience } else { 0 })
    }

    /// The rows, or `None` when the index alone does not give them, `left` entries were not
    /// enough, or a row failed: the usual plan then says what the answer is.
    fn walk(&self, ctx: &Context<'_, '_>, left: &mut usize) -> Option<Rows> {
        let row = vec![Val::Null; ctx.vars.len()];
        let (mut lower, mut upper, mut prefix) = (None, None, None);
        match &self.node.access {
            Access::IndexRange { .. } => match Lookup::new(ctx, &self.node.access, &row) {
                Ok(Some(Lookup::Range(_, from, to))) => (lower, upper) = (from, to),
                _ => return None,
            },
            Access::IndexPrefix(_, text) => match eval(text, &row, ctx) {
                Ok(Val::Str(text)) => prefix = Some(text),
                _ => return None,
            },
            _ => {}
        }
        let descending = self.projection.order[0].1;
        let hides = ctx.visibility.and_then(|policy| policy.property_rules());
        let hides = hides.is_some_and(|rules| rules.rule(self.field).is_some());
        let acc = RefCell::new(Accumulator::new(self.projection, ctx).ok()?);
        let keep = acc.borrow().out.keep;
        let mut complete = false;
        let mut walk = |candidate: &mut NodeCandidate<'_>| {
            let mut visit = |id, placed| {
                ctx.budget.tick()?;
                if placed == Placed::Next && acc.borrow().kept >= keep {
                    complete = true;
                    return Err(Flow::Stop);
                }
                *left = left.checked_sub(1).ok_or(Flow::Stop)?;
                // A value the reader is not shown is null to it, wherever the index has it.
                if (hides || placed == Placed::Unordered)
                    && (!graph::visible(ctx, id)?
                        || graph::node_property(ctx, id, self.field)? == Value::Null)
                {
                    return Ok(());
                }
                if placed == Placed::Unordered {
                    return Err(Flow::Stop);
                }
                candidate(id, None)
            };
            if self.projection.by_entity {
                store::visit_entities_from::<Flow>(ctx.txn, "", |key, ty, id| {
                    match ty == self.ty.id {
                        // The key of a node made without an id, which reads as null.
                        true if key.starts_with('~') && graph::visible(ctx, id)? => {
                            return Err(Flow::Stop)
                        }
                        true => visit(id, Placed::Next)?,
                        false => ctx.budget.tick()?,
                    }
                    Ok(true)
                })?;
                complete = true;
                return Ok(());
            }
            let all = store::visit_index_ordered::<Flow>(
                ctx.txn,
                self.ty,
                self.field,
                lower.as_ref(),
                upper.as_ref(),
                prefix.as_deref(),
                descending,
                visit,
            )?;
            complete = all && (self.never_null || acc.borrow().kept >= keep);
            Ok(())
        };
        let mut emit = |row: Row| {
            // Rows equal in every key come out in the order of a scan.
            let Val::Node(NodeId(position)) = row[self.node.slot] else {
                unreachable!("the anchor binds a node");
            };
            acc.borrow_mut().push_at(ctx, row, position)
        };
        let walked = anchor(
            ctx,
            self.node,
            self.filters,
            row,
            Some(&mut walk),
            &mut emit,
        );
        let failed = matches!(walked, Err(Flow::Error(_)));
        let acc = acc.into_inner();
        // Rows on disk mean too little memory for them: leave that to the usual plan too.
        if failed || !complete || !acc.out.runs.is_empty() {
            ctx.budget.release(acc.out.bytes);
            return None;
        }
        #[cfg(test)]
        SERVED.with(|served| served.set(served.get() + 1));
        acc.finish(ctx).ok()
    }
}
