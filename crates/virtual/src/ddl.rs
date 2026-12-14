//! SQL/PGQ `CREATE PROPERTY GRAPH` subset, compiled to a `VirtualMapping`.

use std::collections::BTreeMap;

use serde::Deserialize;

use crate::mapping::{
    AclColumns, EdgeTable, Endpoint, MappingError, SourceSpec, VertexTable, VirtualMapping,
};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Companion {
    version: String,
    source: SourceSpec,
    #[serde(default)]
    governed: bool,
    #[serde(default)]
    cache: bool,
    #[serde(default)]
    acl: BTreeMap<String, AclColumns>,
}

/// Parses the DDL plus its companion JSON into a graph name and a validated mapping.
pub fn from_ddl(ddl: &str, companion_json: &str) -> Result<(String, VirtualMapping), MappingError> {
    let mut companion: Companion = serde_json::from_str(companion_json)
        .map_err(|e| MappingError(format!("companion: {e}")))?;
    let (name, mut nodes, edges) = Parser::new(ddl)?.graph()?;
    for n in &mut nodes {
        n.acl = companion.acl.remove(&n.label);
    }
    if let Some(label) = companion.acl.keys().next() {
        return Err(MappingError(format!(
            "companion acl names label \"{label}\" which is not a vertex table"
        )));
    }
    let m = VirtualMapping {
        version: companion.version,
        source: companion.source,
        governed: companion.governed,
        cache: companion.cache,
        nodes,
        edges,
        credentials: None,
    };
    m.validate()?;
    Ok((name, m))
}

struct Parser<'a> {
    toks: Vec<(&'a str, usize)>,
    pos: usize,
    end: usize,
}

fn tokenize(s: &str) -> Result<Vec<(&str, usize)>, MappingError> {
    let mut out = Vec::new();
    let mut start = None;
    for (i, c) in s.char_indices().chain([(s.len(), ' ')]) {
        let word = c.is_ascii_alphanumeric() || c == '_' || c == '.';
        match (word, start) {
            (true, None) => start = Some(i),
            (false, Some(b)) => {
                out.push((&s[b..i], b));
                start = None;
            }
            _ => {}
        }
        if !word && !c.is_whitespace() {
            if matches!(c, '(' | ')' | ',' | ';') {
                out.push((&s[i..i + 1], i));
            } else {
                return Err(MappingError(format!(
                    "unexpected character '{c}' at byte {i}"
                )));
            }
        }
    }
    Ok(out)
}

impl<'a> Parser<'a> {
    fn new(s: &'a str) -> Result<Self, MappingError> {
        Ok(Self {
            toks: tokenize(s)?,
            pos: 0,
            end: s.len(),
        })
    }

    fn peek(&self) -> Option<&'a str> {
        self.toks.get(self.pos).map(|t| t.0)
    }

    fn at(&self, kw: &str) -> bool {
        self.peek().is_some_and(|t| t.eq_ignore_ascii_case(kw))
    }

    fn fail<T>(&self, expected: &str) -> Result<T, MappingError> {
        let (found, off) = self
            .toks
            .get(self.pos)
            .map_or(("end of input", self.end), |t| (t.0, t.1));
        Err(MappingError(format!(
            "expected {expected} at byte {off}, found \"{found}\""
        )))
    }

    fn eat(&mut self, kw: &str) -> bool {
        let hit = self.at(kw);
        self.pos += usize::from(hit);
        hit
    }

    fn expect(&mut self, kw: &str) -> Result<(), MappingError> {
        if self.eat(kw) {
            Ok(())
        } else {
            self.fail(&format!("`{kw}`"))
        }
    }

    fn name(&mut self, what: &str) -> Result<String, MappingError> {
        match self.peek() {
            Some(t) if t.starts_with(|c: char| c.is_ascii_alphabetic() || c == '_') => {
                self.pos += 1;
                Ok(t.to_string())
            }
            _ => self.fail(what),
        }
    }

    fn cols(&mut self) -> Result<Vec<String>, MappingError> {
        self.expect("(")?;
        let mut v = vec![self.name("a column name")?];
        while self.eat(",") {
            v.push(self.name("a column name")?);
        }
        self.expect(")")?;
        Ok(v)
    }

    fn properties(&mut self) -> Result<BTreeMap<String, String>, MappingError> {
        if !self.eat("PROPERTIES") {
            return Ok(BTreeMap::new());
        }
        Ok(self.cols()?.into_iter().map(|c| (c.clone(), c)).collect())
    }

    fn label(&mut self) -> Result<String, MappingError> {
        self.expect("LABEL")?;
        let l = self.name("a label")?;
        if self.at("LABEL") {
            return self.fail("one LABEL per table (a second LABEL is not supported)");
        }
        Ok(l)
    }

    fn graph(&mut self) -> Result<(String, Vec<VertexTable>, Vec<EdgeTable>), MappingError> {
        for kw in ["CREATE", "PROPERTY", "GRAPH"] {
            self.expect(kw)?;
        }
        let name = self.name("a graph name")?;
        if !(self.eat("VERTEX") || self.eat("NODE")) {
            return self.fail("`VERTEX TABLES`");
        }
        self.expect("TABLES")?;
        let nodes = self.list(Self::vertex)?;
        let mut edges = Vec::new();
        if self.eat("EDGE") {
            self.expect("TABLES")?;
            edges = self.edge_list(&nodes)?;
        }
        self.eat(";");
        if self.pos < self.toks.len() {
            return self.fail("end of statement");
        }
        Ok((name, nodes, edges))
    }

    fn list<T>(
        &mut self,
        mut item: impl FnMut(&mut Self) -> Result<T, MappingError>,
    ) -> Result<Vec<T>, MappingError> {
        self.expect("(")?;
        let mut v = vec![item(self)?];
        while self.eat(",") {
            v.push(item(self)?);
        }
        self.expect(")")?;
        Ok(v)
    }

    fn edge_list(&mut self, nodes: &[VertexTable]) -> Result<Vec<EdgeTable>, MappingError> {
        self.list(|p| p.edge(nodes))
    }

    fn vertex(&mut self) -> Result<VertexTable, MappingError> {
        let table = self.name("a table name")?;
        self.expect("KEY")?;
        let key = self.cols()?;
        let label = self.label()?;
        let properties = self.properties()?;
        Ok(VertexTable {
            label,
            table,
            key,
            properties,
            acl: None,
        })
    }

    fn endpoint(&mut self, side: &str, nodes: &[VertexTable]) -> Result<Endpoint, MappingError> {
        self.expect(side)?;
        self.expect("KEY")?;
        let columns = self.cols()?;
        self.expect("REFERENCES")?;
        let at = self.pos;
        let vt = self.name("a vertex table")?;
        let refs = self.cols()?;
        let Some(v) = nodes.iter().find(|n| n.table == vt) else {
            self.pos = at;
            return self.fail("a vertex table declared in VERTEX TABLES");
        };
        if refs != v.key {
            return Err(MappingError(format!(
                "REFERENCES {vt} must list its KEY columns {:?}, got {refs:?}",
                v.key
            )));
        }
        Ok(Endpoint {
            label: v.label.clone(),
            columns,
        })
    }

    fn edge(&mut self, nodes: &[VertexTable]) -> Result<EdgeTable, MappingError> {
        let table = self.name("a table name")?;
        if self.eat("AS") {
            self.name("an alias")?;
        }
        self.expect("KEY")?;
        let key = self.cols()?;
        let source = self.endpoint("SOURCE", nodes)?;
        let target = self.endpoint("DESTINATION", nodes)?;
        let rel_type = self.label()?;
        let properties = self.properties()?;
        Ok(EdgeTable {
            rel_type,
            table,
            key,
            source,
            target,
            properties,
            sources: None,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const DDL: &str = "CREATE PROPERTY GRAPH sales
  VERTEX TABLES (
    customers KEY (customer_id) LABEL Customer PROPERTIES (name, segment),
    products  KEY (sku)         LABEL Product  PROPERTIES (name, category)
  )
  EDGE TABLES (
    order_lines KEY (line_id)
      SOURCE KEY (customer_id) REFERENCES customers (customer_id)
      DESTINATION KEY (sku)    REFERENCES products (sku)
      LABEL BOUGHT PROPERTIES (quantity, ordered_at)
  );";

    const COMPANION: &str = r#"{"version":"1","source":{"kind":"duckdb","path":"/d/s.duckdb"},
      "governed":true,"acl":{"Customer":{"allow":"acl_allow"},"Product":{"allow":"acl_allow","deny":"acl_deny"}}}"#;

    const JSON: &str = r#"{"version":"1","source":{"kind":"duckdb","path":"/d/s.duckdb"},"governed":true,
      "nodes":[
        {"label":"Customer","table":"customers","key":["customer_id"],
         "properties":{"name":"name","segment":"segment"},"acl":{"allow":"acl_allow"}},
        {"label":"Product","table":"products","key":["sku"],
         "properties":{"name":"name","category":"category"},"acl":{"allow":"acl_allow","deny":"acl_deny"}}],
      "edges":[{"type":"BOUGHT","table":"order_lines","key":["line_id"],
         "source":{"label":"Customer","columns":["customer_id"]},
         "target":{"label":"Product","columns":["sku"]},
         "properties":{"quantity":"quantity","ordered_at":"ordered_at"}}]}"#;

    fn err(ddl: &str) -> String {
        from_ddl(ddl, COMPANION).unwrap_err().0
    }

    #[test]
    fn ddl_matches_json_for_design_example() {
        let (name, m) = from_ddl(DDL, COMPANION).unwrap();
        assert_eq!(name, "sales");
        assert_eq!(m, VirtualMapping::from_json(JSON).unwrap());
    }

    #[test]
    fn node_tables_synonym() {
        let ddl = DDL
            .replace("VERTEX TABLES", "node tables")
            .replace("CREATE", "create");
        assert_eq!(
            from_ddl(&ddl, COMPANION).unwrap().1,
            VirtualMapping::from_json(JSON).unwrap()
        );
    }

    #[test]
    fn references_must_name_a_vertex_table() {
        let e = err(&DDL.replace("REFERENCES products", "REFERENCES ghosts"));
        assert!(e.contains("vertex table") && e.contains("ghosts"), "{e}");
        let e = err(&DDL.replace("REFERENCES products (sku)", "REFERENCES products (name)"));
        assert!(e.contains("KEY"), "{e}");
    }

    #[test]
    fn rejects_multiple_labels_per_table() {
        let e = err(&DDL.replace("LABEL Customer", "LABEL Customer LABEL Buyer"));
        assert!(e.contains("LABEL"), "{e}");
    }

    #[test]
    fn rejects_unknown_clause_with_offset() {
        let ddl = format!("{} WITH (x)", DDL.trim_end_matches(';'));
        let off = ddl.find("WITH").unwrap();
        let e = err(&ddl);
        assert!(e.contains(&format!("byte {off}")), "{e}");
        let e = err("CREATE PROPERTY GRAPH g VERTEX TABLES (a KEY (id) LABEL A $)");
        assert!(e.contains("byte 58"), "{e}");
    }

    #[test]
    fn alias_and_companion_checks() {
        let ddl = DDL.replace("order_lines KEY", "order_lines AS ol KEY");
        assert!(from_ddl(&ddl, COMPANION).is_ok());
        let bad = COMPANION.replace("\"Product\"", "\"Ghost\"");
        assert!(from_ddl(DDL, &bad).unwrap_err().0.contains("Ghost"));
        assert!(from_ddl(DDL, r#"{"version":"1","x":1}"#).is_err());
    }
}
