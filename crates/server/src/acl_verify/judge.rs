//! Who may see what, written from the rules in docs/node-acl.md and from nothing else.
//!
//! `brainwire acl verify` compares the engine with a graph this file reduced. It calls none of
//! the engine's visibility functions, not even to compare two table names: a rule both sides
//! shared would agree with itself, right or wrong. A policy or an ACL with a field this file does
//! not know is refused by `deny_unknown_fields`.
use std::collections::{BTreeMap, HashSet};

use brainwire_core::value::Value;
use serde::Deserialize;

type Names = HashSet<String>;

#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct Written {
    allow_all: bool,
    deny_all: bool,
    principals: Names,
    allowed_connectors: Option<Names>,
    open_connectors: Names,
    entry_strict: bool,
    knowledge_grants: Option<Names>,
    table_scope: Option<Scope>,
    denied_tables: Names,
    property_scope: Option<BTreeMap<String, Rule>>,
}

#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct Scope {
    names: Names,
    allow: bool,
}

#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct Rule {
    tables: Names,
    writer: Option<String>,
}

/// The private ACL of a node, as it is stored.
#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub(super) struct Acl {
    allow: Vec<String>,
    deny: Vec<String>,
    connector_ids: Vec<String>,
    source_table: Option<String>,
    sources: Vec<String>,
}

impl Acl {
    /// From its stored form: a version byte, then JSON. A node without one has an empty ACL.
    pub(super) fn read(stored: Option<&[u8]>) -> Result<Self, String> {
        match stored {
            None => Ok(Self::default()),
            Some([1, json @ ..]) => serde_json::from_slice(json)
                .map_err(|_| "a node has an ACL that cannot be judged separately".into()),
            Some(_) => Err("a node has an ACL of a version that cannot be judged".into()),
        }
    }

    pub(super) fn tables(&self) -> Tables {
        Tables::named(&self.sources)
    }
}

/// The tables that wrote an element.
pub(super) struct Tables {
    named: Vec<String>,
    /// It has some, and none is the marker `*`.
    all_known: bool,
}

/// One spelling per table: no spaces around it, no quotes, `/` read as `.`, lower case.
fn spelling(name: &str) -> String {
    let bare = name.trim_matches(' ').replace(['"', '`'], "");
    bare.replace('/', ".")
        .chars()
        .flat_map(char::to_lowercase)
        .collect()
}

impl Tables {
    fn named(names: &[String]) -> Self {
        let mut named: Vec<String> = names.iter().map(|name| spelling(name)).collect();
        let all = named.len();
        named.retain(|name| !name.is_empty() && name != "*");
        Self {
            all_known: all > 0 && named.len() == all,
            named,
        }
    }

    /// Those a relationship declares in `acl_sources`; `None` when it declares nothing. A value
    /// that is not a list of names declares tables nobody knows.
    pub(super) fn declared(value: Option<&Value>) -> Option<Self> {
        let names = match value {
            None | Some(Value::Null) => return None,
            Some(Value::Str(name)) => vec![name.clone()],
            Some(Value::List(items)) => items
                .iter()
                .map(|item| match item {
                    Value::Str(name) => Some(name.clone()),
                    _ => None,
                })
                .collect::<Option<_>>()
                .unwrap_or_default(),
            Some(_) => vec![],
        };
        Some(Self::named(&names))
    }

    /// Those of an element that names none.
    pub(super) fn unknown() -> Self {
        Self::named(&[])
    }

    fn any_in(&self, these: &Names) -> bool {
        self.named.iter().any(|name| these.contains(name))
    }
}

/// The policy of one reader.
pub(super) struct Judge(Written);

impl Judge {
    /// `policy` is the `node_visibility` object as the policy file has it.
    pub(super) fn new(policy: serde_json::Value) -> Result<Self, String> {
        let mut rules: Written = serde_json::from_value(policy).map_err(|e| {
            format!("this policy has a part that acl verify cannot judge by itself: {e}")
        })?;
        let respell = |names: &mut Names| *names = names.iter().map(|n| spelling(n)).collect();
        respell(&mut rules.denied_tables);
        if let Some(scope) = &mut rules.table_scope {
            respell(&mut scope.names);
        }
        for rule in rules.property_scope.iter_mut().flat_map(|p| p.values_mut()) {
            respell(&mut rule.tables);
        }
        Ok(Self(rules))
    }

    /// Whether nothing could be hidden from this reader, in any graph.
    pub(super) fn reads_everything(&self) -> bool {
        let rules = &self.0;
        let scope = |s: &Scope| s.allow || !s.names.is_empty();
        rules.allow_all
            && !rules.deny_all
            && rules.principals.is_empty()
            && rules.knowledge_grants.is_none()
            && rules.denied_tables.is_empty()
            && !rules.table_scope.as_ref().is_some_and(scope)
            && self.ruled().next().is_none()
    }

    /// The table axis, for a node or for a relationship that declares its tables.
    pub(super) fn reads(&self, tables: &Tables) -> bool {
        let denied = &self.0.denied_tables;
        if !denied.is_empty() && (!tables.all_known || tables.any_in(denied)) {
            return false;
        }
        match &self.0.table_scope {
            Some(scope) if scope.allow => tables.any_in(&scope.names),
            // Blocking no table restricts nothing.
            Some(scope) if !scope.names.is_empty() => {
                tables.named.iter().any(|name| !scope.names.contains(name))
            }
            _ => true,
        }
    }

    /// A relationship between two visible nodes; `None`: it declares no tables.
    pub(super) fn sees_edge(&self, tables: Option<&Tables>) -> bool {
        match tables {
            None => self.0.denied_tables.is_empty(),
            Some(tables) => self.reads(tables),
        }
    }

    pub(super) fn sees_node(&self, acl: &Acl, has_document_id: bool) -> bool {
        let rules = &self.0;
        let any = |names: &[String], of: &Names| names.iter().any(|name| of.contains(name));
        if rules.deny_all || any(&acl.deny, &rules.principals) || !self.reads(&acl.tables()) {
            return false;
        }
        if let Some(grants) = &rules.knowledge_grants {
            let of_documents =
                |t: &String| t.starts_with("doc_props__") || t.starts_with("clean/doc_props__");
            let document = has_document_id
                || acl.allow.iter().any(|a| a.starts_with("knowledge-doc:"))
                || acl
                    .sources
                    .iter()
                    .chain(&acl.source_table)
                    .any(of_documents);
            if document {
                return any(&acl.allow, grants);
            }
        }
        if rules.allow_all {
            return true;
        }
        let row = any(&acl.allow, &rules.principals);
        match &rules.allowed_connectors {
            // Nobody in particular reads no ordinary row, open to all or not.
            _ if rules.principals.is_empty() => false,
            None => row,
            Some(_) if acl.connector_ids.is_empty() => row && !rules.entry_strict,
            Some(allowed) => {
                let open = |c: &String| rules.open_connectors.contains(c);
                any(&acl.connector_ids, allowed) && (row || acl.connector_ids.iter().all(open))
            }
        }
    }

    /// The properties the policy has a rule for.
    pub(super) fn ruled(&self) -> impl Iterator<Item = &str> {
        self.0.property_scope.iter().flatten().map(|(p, _)| &p[..])
    }

    /// Whether property `name` of an element that `tables` wrote is hidden; `value` reads the
    /// others of it.
    pub(super) fn hides<'v>(
        &self,
        name: &str,
        tables: &Tables,
        value: impl Fn(&str) -> Option<&'v Value>,
    ) -> bool {
        let Some(rule) = self.0.property_scope.as_ref().and_then(|p| p.get(name)) else {
            return false;
        };
        if !rule.tables.is_empty() && (!tables.all_known || tables.any_in(&rule.tables)) {
            return true;
        }
        rule.writer.as_ref().is_some_and(|by| match value(by) {
            Some(Value::Str(table)) => {
                let writer = Tables::named(std::slice::from_ref(table));
                !writer.all_known || !self.reads(&writer)
            }
            _ => true,
        })
    }
}
