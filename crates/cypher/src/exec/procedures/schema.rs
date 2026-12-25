//! Bounded catalog inspection; never visits node or relationship instance data.
use super::*;

const MAX_NODE_TYPES: usize = 4096;
const MAX_SIGNATURES: usize = 4096;
const MAX_STRING_BYTES: usize = 1 << 20;
const MAX_ENTRIES: usize = 65536;

fn property(name: &str, node: bool) -> bool {
    !name
        .as_bytes()
        .get(..4)
        .is_some_and(|p| p.eq_ignore_ascii_case(b"acl_"))
        && (!node || name != "entity_id")
}

fn endpoint<'a>(
    ctx: &Context<'_, '_>,
    labels: &BTreeMap<brainwire_core::ids::TypeId, &'a str>,
    id: brainwire_core::ids::TypeId,
) -> Result<&'a str, ExecError> {
    ctx.budget.check_deadline()?;
    labels.get(&id).copied().ok_or_else(|| {
        StoreError::Corrupt("schema found a relationship signature with a missing endpoint".into())
            .into()
    })
}

#[derive(Default)]
struct Size {
    strings: usize,
    entries: usize,
}
impl Size {
    fn add(&mut self, strings: &[&str], entries: usize) -> Result<(), ExecError> {
        self.strings = strings
            .iter()
            .fold(self.strings, |n, s| n.saturating_add(s.len()));
        self.entries = self.entries.saturating_add(entries);
        if self.strings > MAX_STRING_BYTES {
            return Err(semantic("db.schema exceeds the 1 MiB schema string limit"));
        }
        if self.entries > MAX_ENTRIES {
            return Err(semantic(
                "db.schema exceeds the 65536 collection entry limit",
            ));
        }
        Ok(())
    }
}

fn property_types_size(
    ctx: &Context<'_, '_>,
    size: &mut Size,
    columns: &[brainwire_core::schema::Column],
    node: bool,
) -> Result<(), ExecError> {
    let mut typed = false;
    for column in columns {
        ctx.budget.check_deadline()?;
        if let Some(kind) = column
            .property_type
            .filter(|_| property(&column.name, node))
        {
            if !typed {
                size.add(&["propertyTypes"], 1)?;
                typed = true;
            }
            size.add(&[&column.name, kind.name()], 1)?;
        }
    }
    Ok(())
}

fn add_property_types(
    ctx: &Context<'_, '_>,
    fields: &mut BTreeMap<String, Value>,
    columns: &[brainwire_core::schema::Column],
    node: bool,
) -> Result<(), ExecError> {
    let mut properties = BTreeMap::new();
    for column in columns {
        ctx.budget.check_deadline()?;
        if let Some(kind) = column
            .property_type
            .filter(|_| property(&column.name, node))
        {
            properties.insert(column.name.clone(), Value::Str(kind.name().into()));
        }
    }
    if !properties.is_empty() {
        fields.insert("propertyTypes".into(), Value::Map(properties));
    }
    Ok(())
}

/// The `synonyms` and `propertyDescriptions` that a type declares, charged before they are built.
fn meaning_size(
    ctx: &Context<'_, '_>,
    size: &mut Size,
    synonyms: &[String],
    columns: &[brainwire_core::schema::Column],
    node: bool,
) -> Result<(), ExecError> {
    if !synonyms.is_empty() {
        size.add(&["synonyms"], 1)?;
        for name in synonyms {
            ctx.budget.check_deadline()?;
            size.add(&[name], 1)?;
        }
    }
    let mut described = false;
    for column in columns {
        ctx.budget.check_deadline()?;
        let text = column.description.as_ref();
        if let Some(text) = text.filter(|_| property(&column.name, node)) {
            if !described {
                size.add(&["propertyDescriptions"], 1)?;
                described = true;
            }
            size.add(&[&column.name, text], 1)?;
        }
    }
    Ok(())
}

fn add_meaning(
    ctx: &Context<'_, '_>,
    fields: &mut BTreeMap<String, Value>,
    synonyms: &[String],
    columns: &[brainwire_core::schema::Column],
    node: bool,
) -> Result<(), ExecError> {
    if !synonyms.is_empty() {
        let names = synonyms.iter().cloned().map(Value::Str).collect();
        fields.insert("synonyms".into(), Value::List(names));
    }
    let mut texts = BTreeMap::new();
    for column in columns {
        ctx.budget.check_deadline()?;
        let text = column.description.as_ref();
        if let Some(text) = text.filter(|_| property(&column.name, node)) {
            texts.insert(column.name.clone(), Value::Str(text.clone()));
        }
    }
    if !texts.is_empty() {
        fields.insert("propertyDescriptions".into(), Value::Map(texts));
    }
    Ok(())
}

/// `virtual`, `sourceKind` and (for an attached graph) `graph` on a virtual entry; a
/// relationship's `source` is already its start label.
fn mark(fields: &mut BTreeMap<String, Value>, source: &str, graph: Option<&str>) {
    fields.insert("virtual".into(), Value::Bool(true));
    fields.insert("sourceKind".into(), Value::Str(source.into()));
    if let Some(graph) = graph {
        fields.insert("graph".into(), Value::Str(graph.into()));
    }
}

pub(super) fn values(ctx: &Context<'_, '_>, yield_count: usize) -> Result<Vec<Binding>, ExecError> {
    ctx.budget.check_deadline()?;
    // A hybrid graph's readable attached graphs, listed after the stored types.
    let attached = ctx
        .hybrid
        .map(|run| run.readable_schemas())
        .unwrap_or_default();
    let attached_nodes: usize = attached.iter().map(|(_, s)| s.nodes.len()).sum();
    if ctx.catalog.node_types.len().saturating_add(attached_nodes) > MAX_NODE_TYPES {
        return Err(semantic("db.schema exceeds the 4096 node type limit"));
    }
    let mut labels = BTreeMap::new();
    for ty in &ctx.catalog.edge_types {
        ctx.budget.check_deadline()?;
        if !ty.signatures.is_empty() {
            // Cover temporary tree nodes before allocation; labels remain borrowed.
            ctx.budget.charge(
                1024usize.saturating_add(ctx.catalog.node_types.len().saturating_mul(128)),
            )?;
            for node in &ctx.catalog.node_types {
                ctx.budget.check_deadline()?;
                // Match the former linear lookup for malformed duplicate IDs.
                labels.entry(node.id).or_insert(node.label.as_str());
            }
            break;
        }
    }
    let mut size = Size::default();
    size.add(&["version", "nodes", "relationships", "indexesReady"], 4)?;
    for ty in &ctx.catalog.node_types {
        ctx.budget.check_deadline()?;
        size.add(
            &[
                "label",
                "properties",
                "indexedFields",
                &ty.label,
                "entity_id",
            ],
            5,
        )?;
        if let Some(description) = &ty.description {
            size.add(&["description", description], 1)?;
        }
        property_types_size(ctx, &mut size, &ty.columns, true)?;
        meaning_size(ctx, &mut size, &ty.synonyms, &ty.columns, true)?;
        for column in &ty.columns {
            ctx.budget.check_deadline()?;
            if property(&column.name, true) {
                size.add(&[&column.name], 1)?;
            }
        }
        for name in &ty.indexed {
            ctx.budget.check_deadline()?;
            size.add(&[name], 1)?;
        }
    }
    let mut signatures = 0usize;
    for ty in &ctx.catalog.edge_types {
        ctx.budget.check_deadline()?;
        signatures = signatures.saturating_add(ty.signatures.len());
        if signatures > MAX_SIGNATURES {
            return Err(semantic(
                "db.schema exceeds the 4096 relationship signature limit",
            ));
        }
        for &(source, target) in &ty.signatures {
            ctx.budget.check_deadline()?;
            size.add(
                &[
                    "name",
                    "source",
                    "target",
                    "properties",
                    &ty.name,
                    endpoint(ctx, &labels, source)?,
                    endpoint(ctx, &labels, target)?,
                ],
                5,
            )?;
            if let Some(description) = &ty.description {
                size.add(&["description", description], 1)?;
            }
            property_types_size(ctx, &mut size, &ty.columns, false)?;
            meaning_size(ctx, &mut size, &ty.synonyms, &ty.columns, false)?;
            if !ty.merge_key_fields.is_empty() {
                size.add(&["mergeKeyFields"], 1)?;
                for field in &ty.merge_key_fields {
                    ctx.budget.check_deadline()?;
                    size.add(&[field], 1)?;
                }
            }
            for column in &ty.columns {
                ctx.budget.check_deadline()?;
                if property(&column.name, false) {
                    size.add(&[&column.name], 1)?;
                }
            }
        }
    }
    for (graph, schema) in &attached {
        for (label, props) in &schema.nodes {
            ctx.budget.check_deadline()?;
            size.add(
                &[
                    label,
                    graph,
                    &schema.source,
                    "virtual",
                    "sourceKind",
                    "graph",
                ],
                8,
            )?;
            for p in props {
                size.add(&[p], 1)?;
            }
        }
        signatures = signatures.saturating_add(schema.relationships.len());
        if signatures > MAX_SIGNATURES {
            return Err(semantic(
                "db.schema exceeds the 4096 relationship signature limit",
            ));
        }
        for (name, source, target, props) in &schema.relationships {
            ctx.budget.check_deadline()?;
            size.add(&[name, source, target, graph, &schema.source], 8)?;
            for p in props {
                size.add(&[p], 1)?;
            }
        }
    }
    if let Some(source) = &ctx.catalog.virtual_source {
        let entries = ctx.catalog.node_types.len().saturating_add(signatures);
        size.add(&[source], entries.saturating_mul(2))?;
    }
    // Cover collection/map overhead and string data, including the copies made
    // when YIELD aliases bind these values. Normal binding/output accounting
    // remains in force. This conservative reservation is not an RSS bound.
    let bytes = 4096usize
        .saturating_add(size.entries.saturating_mul(256))
        .saturating_add(size.strings.saturating_mul(2))
        .saturating_mul(yield_count.saturating_add(1));
    ctx.budget.charge(bytes)?;

    let visible = super::visible_schema(ctx, true)?;
    let mut nodes = Vec::with_capacity(ctx.catalog.node_types.len());
    for ty in &ctx.catalog.node_types {
        if visible.as_ref().is_some_and(|v| !v.nodes.contains(&ty.id)) {
            continue;
        }
        ctx.budget.check_deadline()?;
        let mut props = vec![Value::Str("entity_id".into())];
        for column in &ty.columns {
            ctx.budget.check_deadline()?;
            if property(&column.name, true) {
                props.push(Value::Str(column.name.clone()));
            }
        }
        let mut indexed = Vec::with_capacity(ty.indexed.len());
        for name in &ty.indexed {
            ctx.budget.check_deadline()?;
            indexed.push(Value::Str(name.clone()));
        }
        let mut fields = BTreeMap::from([
            ("label".into(), Value::Str(ty.label.clone())),
            ("properties".into(), Value::List(props)),
            ("indexedFields".into(), Value::List(indexed)),
        ]);
        if let Some(description) = &ty.description {
            fields.insert("description".into(), Value::Str(description.clone()));
        }
        add_property_types(ctx, &mut fields, &ty.columns, true)?;
        add_meaning(ctx, &mut fields, &ty.synonyms, &ty.columns, true)?;
        if let Some(source) = &ctx.catalog.virtual_source {
            mark(&mut fields, source, None);
        }
        nodes.push(Value::Map(fields));
    }
    for (graph, schema) in &attached {
        for (label, props) in &schema.nodes {
            ctx.budget.check_deadline()?;
            let props = std::iter::once("entity_id")
                .chain(props.iter().map(String::as_str))
                .map(|p| Value::Str(p.into()))
                .collect();
            let mut fields = BTreeMap::from([
                ("label".into(), Value::Str(label.clone())),
                ("properties".into(), Value::List(props)),
                ("indexedFields".into(), Value::List(vec![])),
            ]);
            mark(&mut fields, &schema.source, Some(graph));
            nodes.push(Value::Map(fields));
        }
    }
    let mut relationships = Vec::with_capacity(signatures);
    for ty in &ctx.catalog.edge_types {
        ctx.budget.check_deadline()?;
        for &(source, target) in &ty.signatures {
            if visible
                .as_ref()
                .is_some_and(|v| !v.edges.contains(&(ty.id, source, target)))
            {
                continue;
            }
            ctx.budget.check_deadline()?;
            let mut props = Vec::new();
            for column in &ty.columns {
                ctx.budget.check_deadline()?;
                if property(&column.name, false) {
                    props.push(Value::Str(column.name.clone()));
                }
            }
            let mut fields = BTreeMap::from([
                ("name".into(), Value::Str(ty.name.clone())),
                (
                    "source".into(),
                    Value::Str(endpoint(ctx, &labels, source)?.into()),
                ),
                (
                    "target".into(),
                    Value::Str(endpoint(ctx, &labels, target)?.into()),
                ),
                ("properties".into(), Value::List(props)),
            ]);
            if let Some(description) = &ty.description {
                fields.insert("description".into(), Value::Str(description.clone()));
            }
            add_property_types(ctx, &mut fields, &ty.columns, false)?;
            add_meaning(ctx, &mut fields, &ty.synonyms, &ty.columns, false)?;
            if !ty.merge_key_fields.is_empty() {
                let mut keys = Vec::with_capacity(ty.merge_key_fields.len());
                for field in &ty.merge_key_fields {
                    ctx.budget.check_deadline()?;
                    keys.push(Value::Str(field.clone()));
                }
                fields.insert("mergeKeyFields".into(), Value::List(keys));
            }
            if let Some(source) = &ctx.catalog.virtual_source {
                mark(&mut fields, source, None);
            }
            relationships.push(Value::Map(fields));
        }
    }
    for (graph, schema) in &attached {
        for (name, source, target, props) in &schema.relationships {
            ctx.budget.check_deadline()?;
            let mut fields = BTreeMap::from([
                ("name".into(), Value::Str(name.clone())),
                ("source".into(), Value::Str(source.clone())),
                ("target".into(), Value::Str(target.clone())),
                (
                    "properties".into(),
                    Value::List(props.iter().map(|p| Value::Str(p.clone())).collect()),
                ),
            ]);
            mark(&mut fields, &schema.source, Some(graph));
            relationships.push(Value::Map(fields));
        }
    }
    let ready = brainwire_store::graph::scalar_indexes_ready(ctx.txn)?;
    Ok(vec![
        value(Value::Int(ctx.catalog.version.into())),
        value(Value::List(nodes)),
        value(Value::List(relationships)),
        value(Value::Bool(ready)),
    ])
}
