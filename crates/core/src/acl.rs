//! Private, bounded node ACL metadata and read-visibility policy evaluation.
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};

/// Five lists of 5000 entries of 256 bytes each (plus JSON quoting/commas) fit with headroom.
pub const MAX_ACL_BYTES: usize = 8 * 1024 * 1024;
pub const MAX_ACL_ITEMS: usize = 5000;
pub const MAX_ACL_TEXT_BYTES: usize = 256;
const GRANT_PREFIX: &str = "knowledge-doc:";

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct NodeAcl {
    pub allow: Vec<String>,
    pub deny: Vec<String>,
    pub connector_ids: Vec<String>,
    pub source_table: Option<String>,
    pub sources: Vec<String>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ReadVisibility {
    pub allow_all: bool,
    pub deny_all: bool,
    pub principals: Vec<String>,
    pub allowed_connectors: Option<Vec<String>>,
    pub open_connectors: Vec<String>,
    pub entry_strict: bool,
    pub knowledge_grants: Option<Vec<String>>,
    /// The table axis: which source tables the reader may read. `None`: not engaged.
    pub table_scope: Option<TableScope>,
    /// Tables that hide every node and relationship they wrote, whatever other table wrote it
    /// too and whatever else grants it. While the list is not empty, an element whose tables
    /// are not all known is hidden.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub denied_tables: Vec<String>,
    /// Properties hidden by the table that wrote them; a hidden property reads as null.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub property_scope: Option<PropertyScope>,
}

/// The optional fields of [`ReadVisibility`] a server announces in `dbms.components()`: a
/// policy that carries one is refused by a server that does not know it.
pub const POLICY_FEATURES: [&str; 2] = ["denied_tables", "property_scope"];

/// When one property is hidden: the element came from one of `tables` (or its tables are not
/// all known), or the table its property `writer` names is missing or not readable. Either is
/// enough.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct PropertyRule {
    pub tables: Vec<String>,
    pub writer: Option<String>,
}

/// Property name to [`PropertyRule`], for nodes and relationships of any label or type.
/// Checked when it is built, and cheap to clone and compare: the read path does both.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(
    try_from = "BTreeMap<String, PropertyRule>",
    into = "BTreeMap<String, PropertyRule>"
)]
pub struct PropertyScope(Arc<Vec<HiddenProperty>>);

/// One rule of a [`PropertyScope`], its tables in [`canonical_table`] form.
#[derive(Debug, PartialEq, Eq)]
pub struct HiddenProperty {
    name: String,
    tables: BTreeSet<String>,
    pub writer: Option<String>,
}

/// Table names of all the rules of one [`PropertyScope`] together.
pub const MAX_PROPERTY_TABLES: usize = 100_000;

impl TryFrom<BTreeMap<String, PropertyRule>> for PropertyScope {
    type Error = AclError;

    fn try_from(rules: BTreeMap<String, PropertyRule>) -> Result<Self, AclError> {
        let mut tables = 0;
        let mut scope = Vec::with_capacity(rules.len());
        for (name, rule) in rules {
            list(&rule.tables)?;
            tables += rule.tables.len();
            // `entity_id` is the identity, and `acl_*` reads as null for everyone.
            let reserved = |name: &str| {
                name == "entity_id"
                    || name
                        .get(..4)
                        .is_some_and(|start| start.eq_ignore_ascii_case("acl_"))
            };
            if !text(&name)
                || reserved(&name)
                || rule.writer.as_deref().is_some_and(|w| !text(w))
                || (rule.tables.is_empty() && rule.writer.is_none())
                || tables > MAX_PROPERTY_TABLES
            {
                return Err(AclError::InvalidPropertyScope);
            }
            scope.push(HiddenProperty {
                name,
                tables: rule.tables.iter().map(|t| canonical_table(t)).collect(),
                writer: rule.writer,
            });
        }
        if scope.len() > MAX_ACL_ITEMS {
            return Err(AclError::InvalidPropertyScope);
        }
        Ok(Self(Arc::new(scope)))
    }
}

impl From<PropertyScope> for BTreeMap<String, PropertyRule> {
    fn from(scope: PropertyScope) -> Self {
        let rule = |rule: &HiddenProperty| PropertyRule {
            tables: rule.tables.iter().cloned().collect(),
            writer: rule.writer.clone(),
        };
        scope.0.iter().map(|r| (r.name.clone(), rule(r))).collect()
    }
}

impl PropertyScope {
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// The rule of property `name`.
    pub fn rule(&self, name: &str) -> Option<&HiddenProperty> {
        // Kept in name order (it was built from a `BTreeMap`).
        let at = self
            .0
            .binary_search_by(|r| r.name.as_str().cmp(name))
            .ok()?;
        Some(&self.0[at])
    }
}

impl HiddenProperty {
    /// Whether the tables that wrote an element hide this property of it.
    pub fn hidden_by(&self, tables: &ElementTables) -> bool {
        !self.tables.is_empty()
            && tables
                .0
                .as_ref()
                .is_none_or(|tables| tables.iter().any(|t| self.tables.contains(t)))
    }
}

/// The tables that wrote an element, in [`canonical_table`] form; none when not all are known.
#[derive(Debug)]
pub struct ElementTables(Option<Vec<String>>);

impl ElementTables {
    pub fn new(sources: &[String]) -> Self {
        Self(tables_known(sources).then(|| sources.iter().map(|t| canonical_table(t)).collect()))
    }
}

/// Every table that wrote the element is named: it has some, and none is the marker `*`.
fn tables_known(sources: &[String]) -> bool {
    !sources.is_empty()
        && sources.iter().all(|t| {
            let mut name = canonical_chars(t).peekable();
            name.peek().is_some() && !name.eq(UNTRACKED_TABLE.chars())
        })
}

/// Tables a reader may read, judged on a node's `sources` (its table names, as stored).
/// `allow`: only `names`; else every table but `names`. Both sides are compared in
/// [`canonical_table`] form; the untracked marker `*` is never a name. A node (or relationship)
/// is readable when ANY one of its tables is, as the platform's other backends judge the union
/// of a merged entity's tables; a node without tables, or with only `*`, is unreadable while
/// the scope restricts anything.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct TableScope {
    pub names: Vec<String>,
    pub allow: bool,
}

/// The untracked-table marker: never a readable name.
const UNTRACKED_TABLE: &str = "*";

impl TableScope {
    /// Restricts something (`allow: false` without names is every table).
    pub fn engaged(&self) -> bool {
        self.allow || !self.names.is_empty()
    }

    /// ANY one of `tables` is readable (never `*`, never an empty list).
    pub fn reads_any(&self, tables: &[String]) -> bool {
        tables.iter().any(|t| {
            !canonical_chars(t).eq(UNTRACKED_TABLE.chars())
                && self
                    .names
                    .iter()
                    .any(|n| canonical_chars(n).eq(canonical_chars(t)))
                    == self.allow
        })
    }
}

/// [`canonical_table`] without allocating: the stored read path judges every candidate.
fn canonical_chars(name: &str) -> impl Iterator<Item = char> + '_ {
    // Spaces only, as DuckDB's `trim`, so the SQL renderer reads the same name.
    name.trim_matches(' ')
        .chars()
        .filter(|c| !matches!(c, '"' | '`'))
        .map(|c| if c == '/' { '.' } else { c })
        .flat_map(char::to_lowercase)
}

/// One spelling per table: trimmed of spaces, without `"` or backtick quoting, `/` read as `.`, lower
/// case. `"Fabric"."S"."Atendente"`, `fabric/s/atendente` and ` fabric.s.atendente ` are one
/// table. A policy and a node stamped by different writers compare in this form, so a spelling
/// drift never reopens a blocked table. A missing catalog prefix is a different name.
pub fn canonical_table(name: &str) -> String {
    canonical_chars(name).collect()
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum AclError {
    #[error("ACL lists require at most 5000 nonempty strings of at most 256 bytes")]
    InvalidList,
    #[error("encoded ACL exceeds 8 MiB")]
    TooLarge,
    #[error("knowledge grants require knowledge-doc: followed by 64 lowercase hex characters")]
    InvalidGrant,
    #[error("property_scope maps up to 5000 property names, never entity_id or acl_*, to tables or a writer property")]
    InvalidPropertyScope,
    #[error("ACL encoding failed: {0}")]
    Encoding(String),
}

fn text(value: &str) -> bool {
    !value.is_empty() && value.len() <= MAX_ACL_TEXT_BYTES
}
fn list(values: &[String]) -> Result<(), AclError> {
    if values.len() > MAX_ACL_ITEMS || values.iter().any(|value| !text(value)) {
        return Err(AclError::InvalidList);
    }
    Ok(())
}
/// A document grant token: `knowledge-doc:` and 64 lowercase hex characters.
pub fn is_knowledge_grant(value: &str) -> bool {
    grant(value)
}
fn grant(value: &str) -> bool {
    value.strip_prefix(GRANT_PREFIX).is_some_and(|suffix| {
        suffix.len() == 64
            && suffix
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    })
}
fn document_source(value: &str) -> bool {
    value.starts_with("doc_props__") || value.starts_with("clean/doc_props__")
}
fn overlap(left: &[String], right: &[String]) -> bool {
    let (small, large) = if left.len() <= right.len() {
        (left, right)
    } else {
        (right, left)
    };
    if small.len() <= 8 {
        return small.iter().any(|item| large.contains(item));
    }
    // Large lists: one hash set instead of a quadratic scan.
    let set: std::collections::HashSet<&str> = large.iter().map(String::as_str).collect();
    small.iter().any(|item| set.contains(item.as_str()))
}

impl NodeAcl {
    pub fn validate(&self) -> Result<(), AclError> {
        for values in [&self.allow, &self.deny, &self.connector_ids, &self.sources] {
            list(values)?;
        }
        if self
            .source_table
            .as_deref()
            .is_some_and(|value| !text(value))
        {
            return Err(AclError::InvalidList);
        }
        let bytes = serde_json::to_vec(self).map_err(|e| AclError::Encoding(e.to_string()))?;
        if bytes.len().saturating_add(1) > MAX_ACL_BYTES {
            return Err(AclError::TooLarge);
        }
        Ok(())
    }
}

impl ReadVisibility {
    pub fn validate(&self) -> Result<(), AclError> {
        for values in [&self.principals, &self.open_connectors, &self.denied_tables] {
            list(values)?;
        }
        if let Some(values) = &self.allowed_connectors {
            list(values)?;
        }
        if let Some(values) = &self.knowledge_grants {
            list(values)?;
            if values.iter().any(|value| !grant(value)) {
                return Err(AclError::InvalidGrant);
            }
        }
        if let Some(scope) = &self.table_scope {
            list(&scope.names)?;
        }
        Ok(())
    }

    /// The table axis restricts this reader (see [`TableScope`] and `denied_tables`).
    pub fn tables_engaged(&self) -> bool {
        self.table_scope.as_ref().is_some_and(TableScope::engaged) || !self.denied_tables.is_empty()
    }

    /// May the node with table names `sources` be read on the table axis? Always, when the
    /// axis is not engaged.
    pub fn reads_tables(&self, sources: &[String]) -> bool {
        if !self.denied_tables.is_empty() {
            let denied = |t: &String| {
                self.denied_tables
                    .iter()
                    .any(|d| canonical_chars(d).eq(canonical_chars(t)))
            };
            if !tables_known(sources) || sources.iter().any(denied) {
                return false;
            }
        }
        match &self.table_scope {
            Some(scope) if scope.engaged() => scope.reads_any(sources),
            _ => true,
        }
    }

    /// The property rules, when there are any.
    pub fn property_rules(&self) -> Option<&PropertyScope> {
        self.property_scope.as_ref().filter(|s| !s.is_empty())
    }

    /// The policy judges single properties, or denies tables: only stored elements, whose
    /// writers are recorded, can be read under it.
    pub fn needs_recorded_writers(&self) -> bool {
        self.property_rules().is_some() || !self.denied_tables.is_empty()
    }

    /// May the reader see what the table an element names as a property's writer wrote? Never
    /// when it names none.
    pub fn reads_writer(&self, table: Option<&str>) -> bool {
        table.is_some_and(|t| {
            let table = [t.to_owned()];
            tables_known(&table) && self.reads_tables(&table)
        })
    }

    /// True when [`Self::is_visible`] holds for every node whatever its ACL:
    /// No principal can match a deny, and no document or table checks apply.
    pub fn sees_everything(&self) -> bool {
        self.allow_all
            && self.principals.is_empty()
            && !self.deny_all
            && self.knowledge_grants.is_none()
            && !self.tables_engaged()
            && self.property_rules().is_none()
    }

    /// A matching deny takes precedence over every positive grant.
    /// Callers validate metadata before evaluating; absent metadata is row-denied.
    pub fn is_visible(&self, acl: Option<&NodeAcl>, has_document_id: bool) -> bool {
        self.is_visible_by(acl, has_document_id, |names| {
            overlap(&self.principals, names)
        })
    }

    /// [`Self::is_visible`] for a caller with a faster way to tell whether any of `names` is
    /// one of `principals`.
    pub fn is_visible_by(
        &self,
        acl: Option<&NodeAcl>,
        has_document_id: bool,
        is_principal: impl Fn(&[String]) -> bool,
    ) -> bool {
        if self.deny_all {
            return false;
        }
        let empty = NodeAcl::default();
        let acl = acl.unwrap_or(&empty);
        if is_principal(&acl.deny) {
            return false;
        }
        if let Some(grants) = &self.knowledge_grants {
            if acl
                .allow
                .iter()
                .any(|value| value.starts_with(GRANT_PREFIX))
                || acl.source_table.as_deref().is_some_and(document_source)
                || acl.sources.iter().any(|value| document_source(value))
                || has_document_id
            {
                return grants.iter().all(|value| grant(value))
                    && overlap(&acl.allow, grants)
                    && self.reads_tables(&acl.sources);
            }
        }
        // The table axis binds every branch, `allow_all` and document grants included.
        if !self.reads_tables(&acl.sources) {
            return false;
        }
        if self.allow_all {
            return true;
        }
        if self.principals.is_empty() {
            return false;
        }
        let row = is_principal(&acl.allow);
        let Some(allowed) = &self.allowed_connectors else {
            return row;
        };
        if acl.connector_ids.is_empty() {
            return !self.entry_strict && row;
        }
        if !overlap(&acl.connector_ids, allowed) {
            return false;
        }
        if !self.open_connectors.is_empty()
            && acl
                .connector_ids
                .iter()
                .all(|c| self.open_connectors.contains(c))
        {
            return true;
        }
        row
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn values(items: &[&str]) -> Vec<String> {
        items.iter().map(|s| (*s).into()).collect()
    }
    #[test]
    fn only_allow_all_without_deny_or_grants_sees_everything() {
        let mut policy = ReadVisibility {
            allow_all: true,
            ..ReadVisibility::default()
        };
        assert!(policy.sees_everything());
        assert!(policy.is_visible(None, true));
        policy.knowledge_grants = Some(vec![]);
        assert!(!policy.sees_everything());
        policy.knowledge_grants = None;
        policy.deny_all = true;
        assert!(!policy.sees_everything());
        assert!(!ReadVisibility::default().sees_everything());
    }

    #[test]
    fn a_denied_table_hides_what_it_touched_and_what_is_not_known() {
        let acl = |sources: &[&str]| NodeAcl {
            sources: values(sources),
            ..NodeAcl::default()
        };
        let policy = ReadVisibility {
            allow_all: true,
            denied_tables: values(&["crm.clients"]),
            ..Default::default()
        };
        assert!(policy.validate().is_ok());
        assert!(policy.tables_engaged() && !policy.sees_everything());
        assert!(policy.is_visible(Some(&acl(&["erp.orders"])), false));
        for hidden in [
            &["crm.clients"][..],
            &["erp.orders", "\"CRM\"/Clients"],
            &["erp.orders", "*"],
            &["erp.orders", " "],
            &[],
        ] {
            assert!(!policy.is_visible(Some(&acl(hidden)), false), "{hidden:?}");
        }
        assert!(!policy.is_visible(None, false));
        // Beside a table scope, a readable table does not lift the deny.
        let both = ReadVisibility {
            table_scope: Some(TableScope {
                names: values(&["erp.orders", "crm.clients"]),
                allow: true,
            }),
            ..policy
        };
        assert!(both.is_visible(Some(&acl(&["erp.orders"])), false));
        assert!(!both.is_visible(Some(&acl(&["erp.orders", "crm.clients"])), false));
    }

    #[test]
    fn a_property_rule_hides_by_table_and_by_writer() {
        let policy: ReadVisibility = serde_json::from_str(
            r#"{"allow_all":true,
                "table_scope":{"names":["crm.clients"],"allow":false},
                "property_scope":{
                    "city":{"tables":["\"CRM\".Clients"]},
                    "title":{"writer":"title_from"}}}"#,
        )
        .unwrap();
        assert!(!ReadVisibility {
            table_scope: None,
            ..policy.clone()
        }
        .sees_everything());
        let scope = policy.property_rules().unwrap();
        assert!(scope.rule("name").is_none());
        let (city, title) = (scope.rule("city").unwrap(), scope.rule("title").unwrap());
        assert_eq!(title.writer.as_deref(), Some("title_from"));
        let hides = |sources: &[&str], rule: &HiddenProperty| {
            rule.hidden_by(&ElementTables::new(&values(sources)))
        };
        assert!(hides(&["erp.orders", "crm.clients"], city));
        assert!(!hides(&["erp.orders"], city));
        // What wrote the element is not all known.
        assert!(hides(&["erp.orders", "*"], city) && hides(&[], city));
        assert!(!hides(&["crm.clients"], title) && !hides(&[], title));
        assert!(policy.reads_writer(Some("erp.orders")));
        for writer in [None, Some(""), Some("*"), Some("crm/clients")] {
            assert!(!policy.reads_writer(writer), "{writer:?}");
        }
        let text = serde_json::to_string(&policy).unwrap();
        assert_eq!(
            serde_json::from_str::<ReadVisibility>(&text).unwrap(),
            policy
        );
        for refused in [
            r#"{"entity_id":{"tables":["a"]}}"#,
            r#"{"ACL_x":{"tables":["a"]}}"#,
            r#"{"p":{}}"#,
            r#"{"p":{"tables":[""]}}"#,
            r#"{"p":{"writer":""}}"#,
            r#"{"p":{"tables":["a"],"more":1}}"#,
        ] {
            assert!(
                serde_json::from_str::<PropertyScope>(refused).is_err(),
                "{refused}"
            );
        }
    }

    #[test]
    fn explicit_deny_disables_the_allow_all_shortcut() {
        let reader = ReadVisibility {
            allow_all: true,
            principals: values(&["user", "team"]),
            ..Default::default()
        };
        let acl = NodeAcl {
            allow: values(&["team"]),
            deny: values(&["user"]),
            ..Default::default()
        };
        assert!(!reader.sees_everything());
        assert!(!reader.is_visible(Some(&acl), false));
    }

    #[test]
    fn truth_table_preserves_entry_open_deny_and_missing_provenance() {
        let mut acl = NodeAcl {
            allow: values(&["user"]),
            connector_ids: values(&["jira"]),
            ..NodeAcl::default()
        };
        let mut policy = ReadVisibility {
            principals: values(&["user"]),
            ..ReadVisibility::default()
        };
        assert!(policy.is_visible(Some(&acl), false));
        assert!(!policy.is_visible(None, false));
        acl.deny = values(&["user"]);
        assert!(!policy.is_visible(Some(&acl), false));
        policy.allowed_connectors = Some(values(&["jira"]));
        policy.open_connectors = values(&["jira"]);
        assert!(!policy.is_visible(Some(&acl), false));
        acl.connector_ids.push("closed".into());
        assert!(!policy.is_visible(Some(&acl), false));
        acl.connector_ids = values(&["JIRA"]);
        assert!(!policy.is_visible(Some(&acl), false));
        acl.connector_ids.clear();
        acl.deny.clear();
        assert!(policy.is_visible(Some(&acl), false));
        policy.entry_strict = true;
        assert!(!policy.is_visible(Some(&acl), false));
        policy.allow_all = true;
        assert!(policy.is_visible(None, false));
        policy.deny_all = true;
        assert!(!policy.is_visible(Some(&acl), false));
    }
    #[test]
    fn the_table_axis_hides_a_node_none_of_whose_tables_is_readable() {
        let acl = |sources: &[&str]| NodeAcl {
            allow: values(&["user"]),
            sources: values(sources),
            ..NodeAcl::default()
        };
        let scope = |names: &[&str], allow| ReadVisibility {
            principals: values(&["user"]),
            table_scope: Some(TableScope {
                names: values(names),
                allow,
            }),
            ..ReadVisibility::default()
        };
        // Blocked list: ANY readable table makes the node readable (the owner's decision, as
        // the platform's other backends judge it); any spelling of a table is that table (M1).
        let blocked = scope(&["fabric.s.atendente"], false);
        assert!(blocked.is_visible(Some(&acl(&["redshift.s.pedido"])), false));
        for spelling in [
            "Fabric.S.Atendente",
            "fabric/s/atendente",
            "\"Fabric\".\"S\".\"Atendente\"",
            " fabric.s.atendente ",
            "`fabric`.`s`.`atendente`",
        ] {
            assert!(
                !blocked.is_visible(Some(&acl(&[spelling])), false),
                "{spelling}"
            );
            let policy = scope(&[spelling], false);
            assert!(
                !policy.is_visible(Some(&acl(&["fabric.s.atendente"])), false),
                "{spelling}"
            );
        }
        assert!(blocked.is_visible(Some(&acl(&["fabric.s.atendente", "clean.x"])), false));
        assert!(blocked.is_visible(Some(&acl(&["clean.x", "*"])), false));
        assert!(!blocked.is_visible(Some(&acl(&["fabric.s.atendente", "*"])), false));
        assert!(!blocked.is_visible(Some(&acl(&["*"])), false));
        assert!(!blocked.is_visible(Some(&acl(&[])), false));
        // Allowed list.
        let allowed = scope(&["clean.x"], true);
        assert!(allowed.is_visible(Some(&acl(&["clean.x"])), false));
        assert!(!allowed.is_visible(Some(&acl(&["clean.y"])), false));
        // Not engaged: a blocked list without names, or no scope.
        assert!(scope(&[], false).is_visible(Some(&acl(&[])), false));
        assert!(!scope(&[], true).is_visible(Some(&acl(&["clean.x"])), false));
        assert!(allowed.is_visible(Some(&acl(&["clean.x", "clean.y"])), false));
        assert!(!allowed.is_visible(Some(&acl(&["clean.y", "clean.z"])), false));
        // The row rule still applies, and the table axis binds allow_all too (M2).
        let mut other = acl(&["clean.x"]);
        other.allow = values(&["someone"]);
        assert!(!allowed.is_visible(Some(&other), false));
        let all = ReadVisibility {
            allow_all: true,
            ..scope(&["clean.x"], true)
        };
        assert!(!all.sees_everything());
        assert!(!all.is_visible(Some(&acl(&["clean.y"])), false));
        assert!(all.is_visible(Some(&acl(&["clean.x"])), false));
        // ... and the document-grant branch without principals (M2).
        let token = format!("knowledge-doc:{}", "b".repeat(64));
        let granted = ReadVisibility {
            knowledge_grants: Some(vec![token.clone()]),
            table_scope: Some(TableScope {
                names: values(&["docs.board"]),
                allow: false,
            }),
            ..ReadVisibility::default()
        };
        let doc = |table: &str| NodeAcl {
            allow: vec![token.clone()],
            sources: values(&[table]),
            ..NodeAcl::default()
        };
        assert!(!granted.is_visible(Some(&doc("docs.board")), true));
        assert!(granted.is_visible(Some(&doc("docs.public")), true));
        assert!(serde_json::from_str::<ReadVisibility>(
            r#"{"principals":["u"],"table_scope":{"names":["a"],"allow":false}}"#
        )
        .is_ok());
        assert!(ReadVisibility {
            table_scope: Some(TableScope {
                names: vec![String::new()],
                allow: false
            }),
            ..ReadVisibility::default()
        }
        .validate()
        .is_err());
    }

    /// The multi-table rule is ANY (owner decision, 2026-12-15): the four cases.
    #[test]
    fn a_multi_table_node_is_readable_when_any_of_its_tables_is() {
        let node = |sources: &[&str]| NodeAcl {
            allow: values(&["user"]),
            sources: values(sources),
            ..NodeAcl::default()
        };
        let reader = ReadVisibility {
            principals: values(&["user"]),
            table_scope: Some(TableScope {
                names: values(&["crm.contact"]),
                allow: true,
            }),
            ..ReadVisibility::default()
        };
        // One readable table: visible.
        assert!(reader.is_visible(Some(&node(&["erp.customer", "crm.contact"])), false));
        // No readable table: hidden.
        assert!(!reader.is_visible(Some(&node(&["erp.customer", "erp.invoice"])), false));
        // Untracked: hidden from any table-scoped reader.
        assert!(!reader.is_visible(Some(&node(&["*"])), false));
        // Empty and missing lists, as before: hidden while the axis is engaged.
        assert!(!reader.is_visible(Some(&node(&[])), false));
        assert!(!reader.is_visible(None, false));
        // An unrestricted reader: visible.
        let unrestricted = ReadVisibility {
            allow_all: true,
            ..ReadVisibility::default()
        };
        for sources in [&["erp.customer", "erp.invoice"][..], &["*"], &[]] {
            assert!(unrestricted.is_visible(Some(&node(sources)), false));
        }
    }

    #[test]
    fn document_grants_are_exclusive_even_with_allow_all_open_or_row_grants() {
        let token = format!("knowledge-doc:{}", "a".repeat(64));
        let mut acl = NodeAcl {
            allow: vec!["user".into()],
            ..NodeAcl::default()
        };
        let policy = ReadVisibility {
            allow_all: true,
            knowledge_grants: Some(vec![token.clone()]),
            ..ReadVisibility::default()
        };
        assert!(!policy.is_visible(Some(&acl), true));
        for source in ["doc_props__article", "clean/doc_props__article"] {
            acl.source_table = Some(source.into());
            assert!(!policy.is_visible(Some(&acl), false));
        }
        acl.allow.push(token);
        assert!(policy.is_visible(Some(&acl), true));
        let denied = ReadVisibility {
            deny_all: true,
            ..policy.clone()
        };
        assert!(!denied.is_visible(Some(&acl), true));
        let no_grants = ReadVisibility {
            knowledge_grants: Some(vec![]),
            ..policy
        };
        assert!(!no_grants.is_visible(Some(&acl), true));
    }
    #[test]
    fn private_metadata_and_policy_validation_are_bounded_and_strict() {
        assert!(NodeAcl::default().validate().is_ok());
        assert!(NodeAcl {
            allow: vec!["x".into(); 5001],
            ..NodeAcl::default()
        }
        .validate()
        .is_err());
        assert!(NodeAcl {
            allow: vec![String::new()],
            ..NodeAcl::default()
        }
        .validate()
        .is_err());
        assert!(NodeAcl {
            allow: vec!["x".into(); 5000],
            ..NodeAcl::default()
        }
        .validate()
        .is_ok());
        // Five full lists of 5000 maximal entries still encode within the cap.
        assert!(NodeAcl {
            allow: vec!["x".repeat(256); 5000],
            deny: vec!["y".repeat(256); 5000],
            connector_ids: vec!["z".repeat(256); 5000],
            sources: vec!["w".repeat(256); 5000],
            source_table: Some("t".repeat(256)),
        }
        .validate()
        .is_ok());
        let big = ReadVisibility {
            principals: vec!["u".into()],
            ..ReadVisibility::default()
        };
        let mut allow: Vec<String> = (0..5000).map(|i| format!("p{i}")).collect();
        allow[0] = "first".into();
        allow[4999] = "last".into();
        let acl = NodeAcl {
            allow,
            ..NodeAcl::default()
        };
        assert!(!big.is_visible(Some(&acl), false));
        for who in ["first", "last"] {
            let policy = ReadVisibility {
                principals: (0..20)
                    .map(|i| format!("n{i}"))
                    .chain([who.to_string()])
                    .collect(),
                ..ReadVisibility::default()
            };
            assert!(policy.is_visible(Some(&acl), false));
        }
        assert!(serde_json::from_str::<NodeAcl>(r#"{"document_id":"fake"}"#).is_err());
        assert!(serde_json::from_str::<ReadVisibility>(r#"{"fake":true}"#).is_err());
        assert!(ReadVisibility {
            knowledge_grants: Some(vec!["knowledge-doc:bad".into()]),
            ..ReadVisibility::default()
        }
        .validate()
        .is_err());
    }
    #[test]
    fn entry_and_open_cross_product_matches_independent_boolean_rule() {
        for principals in [false, true] {
            for allow in [false, true] {
                for deny in [false, true] {
                    for provenance in 0u8..4 {
                        for admitted in [None, Some(0u8), Some(1), Some(2), Some(3)] {
                            for open in 0u8..4 {
                                for strict in [false, true] {
                                    let connectors = |bits: u8| {
                                        (0..2)
                                            .filter(|i| bits & (1 << i) != 0)
                                            .map(|i| format!("connector-{i}"))
                                            .collect::<Vec<_>>()
                                    };
                                    let acl = NodeAcl {
                                        allow: if allow { vec!["user".into()] } else { vec![] },
                                        deny: if deny { vec!["user".into()] } else { vec![] },
                                        connector_ids: connectors(provenance),
                                        ..NodeAcl::default()
                                    };
                                    let policy = ReadVisibility {
                                        principals: if principals {
                                            vec!["user".into()]
                                        } else {
                                            vec![]
                                        },
                                        allowed_connectors: admitted.map(connectors),
                                        open_connectors: connectors(open),
                                        entry_strict: strict,
                                        ..ReadVisibility::default()
                                    };
                                    let row = principals && allow && !deny;
                                    let expected = principals
                                        && !deny
                                        && match admitted {
                                            None => row,
                                            Some(_) if provenance == 0 => !strict && row,
                                            Some(bits) => {
                                                (bits & provenance != 0)
                                                    && ((open != 0 && provenance & !open == 0)
                                                        || row)
                                            }
                                        };
                                    assert_eq!(policy.is_visible(Some(&acl), false), expected);
                                }
                            }
                        }
                    }
                }
            }
        }
    }
}
