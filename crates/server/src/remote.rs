//! Bounded, read-only schema acquisition over Bolt.

use std::collections::{BTreeMap, HashMap, HashSet};

use brainwire_bolt::packstream::PackValue;
use brainwire_tui::{OntologyEdge, OntologyNode, OntologySnapshot, OntologySummary};

use crate::probe::{success, BoltClient};

const QUERY: &str = "CALL db.schema() YIELD version, nodes, relationships, indexesReady RETURN version, nodes, relationships, indexesReady";
const FIELDS: [&str; 4] = ["version", "nodes", "relationships", "indexesReady"];
const MAX_WIRE: usize = 4 * 1024 * 1024;
const MAX_TYPES: usize = 4096;
const MAX_ENTRIES: usize = 65_536;
const MAX_TEXT: usize = 1024 * 1024;

pub fn schema(address: &str, database: &str, timeout_ms: u64) -> Result<OntologySnapshot, String> {
    if !(1..=10_000).contains(&timeout_ms) {
        return Err("--timeout-ms must be between 1 and 10000".into());
    }
    if !crate::databases::valid_name(database) {
        return Err(
            "database name must contain 1..128 ASCII letters, digits, underscores or hyphens"
                .into(),
        );
    }
    let mut client = BoltClient::connect(address, timeout_ms, MAX_WIRE)?;
    client.send(
        0x10,
        vec![
            PackValue::String(QUERY.into()),
            PackValue::Map(vec![]),
            PackValue::Map(vec![("db".into(), PackValue::String(database.into()))]),
        ],
    )?;
    let metadata = success(client.receive()?)?;
    let expected = PackValue::List(
        FIELDS
            .iter()
            .map(|s| PackValue::String((*s).into()))
            .collect(),
    );
    if metadata.get("fields") != Some(&expected) {
        return Err("schema RUN returned unexpected fields".into());
    }
    client.send(
        0x3f,
        vec![PackValue::Map(vec![("n".into(), PackValue::Int(-1))])],
    )?;
    let snapshot = decode_record(client.receive()?)?;
    let metadata = success(client.receive()?)?;
    match metadata.get("has_more") {
        None | Some(PackValue::Bool(false)) => {}
        _ => return Err("schema result is incomplete (has_more)".into()),
    }
    client.finish()?;
    Ok(snapshot)
}

/// [`schema`], with each stored type marked empty or not ([`mark_empty`]).
pub fn schema_marked(
    address: &str,
    database: &str,
    timeout_ms: u64,
) -> Result<OntologySnapshot, String> {
    let mut snapshot = schema(address, database, timeout_ms)?;
    mark_empty(address, database, timeout_ms, &mut snapshot);
    Ok(snapshot)
}

/// The most stored labels one occupancy query asks about.
const MAX_OCCUPANCY_LABELS: usize = 256;

/// One query naming each label once: each branch seeks the label's first node and stops
/// (`LIMIT 1`), so no label is scanned. It returns the labels that have a node the reader sees.
fn occupancy_query(labels: &[&str]) -> String {
    labels
        .iter()
        .enumerate()
        .map(|(i, label)| {
            format!(
                "MATCH (n:`{}`) WITH n LIMIT 1 RETURN $labels[{i}] AS label",
                label.replace('`', "``")
            )
        })
        .collect::<Vec<_>>()
        .join(" UNION ALL ")
}

/// Marks each stored type of `snapshot` empty or not (`empty`), one bounded seek per label.
/// Any failure (an old server, a reader without access) leaves them unknown.
pub fn mark_empty(address: &str, database: &str, timeout_ms: u64, snapshot: &mut OntologySnapshot) {
    let labels: Vec<&str> = snapshot
        .ontology
        .nodes
        .iter()
        .filter(|n| n.virtual_source.is_none())
        .map(|n| n.label.as_str())
        .collect();
    if labels.is_empty() || labels.len() > MAX_OCCUPANCY_LABELS {
        return;
    }
    let occupied = (|| -> Result<HashSet<String>, String> {
        let mut client = BoltClient::connect(address, timeout_ms, MAX_WIRE)?;
        client.send(
            0x10,
            vec![
                PackValue::String(occupancy_query(&labels)),
                PackValue::Map(vec![(
                    "labels".into(),
                    PackValue::List(
                        labels
                            .iter()
                            .map(|l| PackValue::String((*l).into()))
                            .collect(),
                    ),
                )]),
                PackValue::Map(vec![("db".into(), PackValue::String(database.into()))]),
            ],
        )?;
        success(client.receive()?)?;
        client.send(
            0x3f,
            vec![PackValue::Map(vec![("n".into(), PackValue::Int(-1))])],
        )?;
        let mut found = HashSet::new();
        loop {
            match client.receive()? {
                PackValue::Struct { tag: 0x71, fields } => match fields.as_slice() {
                    [PackValue::List(row)] => match row.as_slice() {
                        [PackValue::String(label)] => {
                            found.insert(label.clone());
                        }
                        _ => return Err("unexpected occupancy row".into()),
                    },
                    _ => return Err("unexpected occupancy record".into()),
                },
                other => {
                    success(other)?;
                    break;
                }
            }
        }
        client.finish()?;
        Ok(found)
    })();
    if let Ok(found) = occupied {
        for node in snapshot
            .ontology
            .nodes
            .iter_mut()
            .filter(|n| n.virtual_source.is_none())
        {
            node.empty = Some(!found.contains(&node.label));
        }
    }
}

#[derive(Default)]
struct Limits {
    entries: usize,
    text: usize,
}

impl Limits {
    fn add_entries(&mut self, count: usize) -> Result<(), String> {
        self.entries = self.entries.saturating_add(count);
        if self.entries > MAX_ENTRIES {
            return Err("schema exceeds collection entry limit".into());
        }
        Ok(())
    }

    fn list<'a>(&mut self, value: &'a PackValue) -> Result<&'a [PackValue], String> {
        let PackValue::List(items) = value else {
            return Err("expected schema list".into());
        };
        self.add_entries(items.len())?;
        Ok(items)
    }

    fn text(&mut self, value: &PackValue) -> Result<String, String> {
        let PackValue::String(text) = value else {
            return Err("expected schema string".into());
        };
        self.add_text(text)?;
        Ok(text.clone())
    }

    fn add_text(&mut self, text: &str) -> Result<(), String> {
        self.text += text
            .chars()
            .map(|c| {
                if c.is_control() {
                    c.escape_default().count()
                } else {
                    c.len_utf8()
                }
            })
            .sum::<usize>();
        if self.text > MAX_TEXT {
            return Err("schema exceeds expanded text limit".into());
        }
        Ok(())
    }

    fn strings(&mut self, value: &PackValue) -> Result<Vec<String>, String> {
        let items = self.list(value)?;
        let mut unique = HashSet::new();
        items
            .iter()
            .map(|item| {
                let text = self.text(item)?;
                if !unique.insert(text.clone()) {
                    return Err("duplicate schema field name".into());
                }
                Ok(text)
            })
            .collect()
    }
}

fn map<'a>(
    value: &'a PackValue,
    keys: &[&str],
    optional: &[&str],
) -> Result<Vec<&'a PackValue>, String> {
    let PackValue::Map(entries) = value else {
        return Err("expected schema map".into());
    };
    if entries.len() < keys.len() || entries.len() > keys.len() + optional.len() {
        return Err("unexpected schema map fields".into());
    }
    let mut names = HashSet::new();
    for (name, _) in entries {
        if !keys.contains(&name.as_str()) && !optional.contains(&name.as_str()) {
            return Err("unexpected schema map fields".into());
        }
        if !names.insert(name.as_str()) {
            return Err("duplicate schema map field".into());
        }
    }
    keys.iter()
        .map(|key| {
            let mut values = entries.iter().filter(|(name, _)| name == key);
            let value = values.next().ok_or("missing schema map field")?;
            if values.next().is_some() {
                return Err("duplicate schema map field".into());
            }
            Ok(&value.1)
        })
        .collect()
}

fn optional<'a>(value: &'a PackValue, key: &str) -> Option<&'a PackValue> {
    let PackValue::Map(entries) = value else {
        return None;
    };
    entries
        .iter()
        .find(|(name, _)| name == key)
        .map(|(_, value)| value)
}

/// A virtual entry's source kind and attached graph (`unity · crm`), from its `virtual`,
/// `sourceKind` and `graph` keys; `None` for a stored entry.
fn virtual_source(limits: &mut Limits, value: &PackValue) -> Result<Option<String>, String> {
    match optional(value, "virtual") {
        None | Some(PackValue::Bool(false)) => return Ok(None),
        Some(PackValue::Bool(true)) => {}
        Some(_) => return Err("invalid schema virtual marker".into()),
    }
    let mut parts = vec![];
    for key in ["sourceKind", "graph"] {
        if let Some(v) = optional(value, key) {
            let text = limits.text(v)?;
            if text.is_empty() || text.len() > 128 || text.contains('\0') {
                return Err("invalid schema virtual source".into());
            }
            parts.push(text);
        }
    }
    Ok(Some(if parts.is_empty() {
        "unknown source".into()
    } else {
        parts.join(" · ")
    }))
}

/// Checks what a type says about itself: `description`, `synonyms`, `propertyDescriptions`.
fn description(limits: &mut Limits, value: &PackValue) -> Result<(), String> {
    if let Some(value) = optional(value, "description") {
        let text = limits.text(value)?;
        if text.len() > 4096 || text.contains('\0') {
            return Err("invalid schema description".into());
        }
    }
    if let Some(value) = optional(value, "synonyms") {
        limits.strings(value)?;
    }
    if let Some(value) = optional(value, "propertyDescriptions") {
        let PackValue::Map(entries) = value else {
            return Err("expected schema property descriptions map".into());
        };
        limits.add_entries(entries.len())?;
        for (name, text) in entries {
            limits.add_text(name)?;
            limits.text(text)?;
        }
    }
    Ok(())
}

fn property_types(
    limits: &mut Limits,
    declaration: &PackValue,
    properties: &[String],
) -> Result<BTreeMap<String, String>, String> {
    let mut types = BTreeMap::new();
    let Some(value) = optional(declaration, "propertyTypes") else {
        return Ok(types);
    };
    let PackValue::Map(entries) = value else {
        return Err("expected schema property types map".into());
    };
    limits.add_entries(entries.len())?;
    let properties: HashSet<&str> = properties.iter().map(String::as_str).collect();
    for (name, value) in entries {
        limits.add_text(name)?;
        let kind = limits.text(value)?;
        if name.is_empty()
            || name == "entity_id"
            || name.contains('\0')
            || name
                .as_bytes()
                .get(..4)
                .is_some_and(|p| p.eq_ignore_ascii_case(b"acl_"))
            || !properties.contains(name.as_str())
            || !matches!(kind.as_str(), "boolean" | "integer" | "float" | "string")
        {
            return Err("invalid schema property type declaration".into());
        }
        if types.insert(name.clone(), kind).is_some() {
            return Err("duplicate schema property type declaration".into());
        }
    }
    Ok(types)
}

fn decode_record(value: PackValue) -> Result<OntologySnapshot, String> {
    let PackValue::Struct { tag: 0x71, fields } = value else {
        return Err("expected one schema RECORD".into());
    };
    if fields.len() != 1 {
        return Err("unexpected schema RECORD fields".into());
    }
    let PackValue::List(row) = &fields[0] else {
        return Err("expected schema row list".into());
    };
    if row.len() != 4 {
        return Err("schema row must contain four fields".into());
    }
    let PackValue::Int(version) = row[0] else {
        return Err("invalid schema version".into());
    };
    let version = u32::try_from(version).map_err(|_| "invalid schema version")?;
    let PackValue::Bool(indexes_ready) = row[3] else {
        return Err("invalid schema index readiness".into());
    };
    let mut limits = Limits::default();
    let node_values = limits.list(&row[1])?;
    if node_values.len() > MAX_TYPES {
        return Err("schema exceeds node limit".into());
    }
    let mut labels = HashSet::new();
    let mut nodes = Vec::new();
    for value in node_values {
        let fields = map(
            value,
            &["label", "properties", "indexedFields"],
            &[
                "description",
                "synonyms",
                "propertyDescriptions",
                "propertyTypes",
                "virtual",
                "sourceKind",
                "graph",
            ],
        )?;
        description(&mut limits, value)?;
        let label = limits.text(fields[0])?;
        if !labels.insert(label.clone()) {
            return Err("duplicate schema node label".into());
        }
        let properties = limits.strings(fields[1])?;
        let indexed_fields = limits.strings(fields[2])?;
        nodes.push(OntologyNode {
            label,
            property_types: property_types(&mut limits, value, &properties)?,
            properties,
            indexed_fields,
            virtual_source: virtual_source(&mut limits, value)?,
            empty: None,
        });
    }
    let edge_values = limits.list(&row[2])?;
    if edge_values.len() > MAX_TYPES {
        return Err("schema exceeds relationship signature limit".into());
    }
    let mut signatures = HashSet::new();
    let mut declarations: HashMap<String, (usize, Vec<String>)> = HashMap::new();
    let mut edges: Vec<OntologyEdge> = Vec::new();
    for value in edge_values {
        let fields = map(
            value,
            &["name", "source", "target", "properties"],
            &[
                "description",
                "synonyms",
                "propertyDescriptions",
                "mergeKeyFields",
                "propertyTypes",
                "virtual",
                "sourceKind",
                "graph",
            ],
        )?;
        description(&mut limits, value)?;
        let name = limits.text(fields[0])?;
        let source = limits.text(fields[1])?;
        let target = limits.text(fields[2])?;
        if !signatures.insert((name.clone(), source.clone(), target.clone())) {
            return Err("duplicate schema relationship signature".into());
        }
        if !labels.contains(&source) || !labels.contains(&target) {
            return Err("schema relationship references an unknown endpoint".into());
        }
        let properties = limits.strings(fields[3])?;
        let property_types = property_types(&mut limits, value, &properties)?;
        let keys = if let Some(value) = optional(value, "mergeKeyFields") {
            let keys = limits.strings(value)?;
            if keys.is_empty()
                || keys.iter().any(|key| {
                    key.is_empty()
                        || key.len() > 128
                        || !properties.contains(key)
                        || property_types.get(key).is_some_and(|kind| kind != "string")
                        || key.to_ascii_lowercase().starts_with("acl_")
                        || !key.bytes().enumerate().all(|(i, b)| {
                            b == b'_' || b.is_ascii_alphabetic() || (i > 0 && b.is_ascii_digit())
                        })
                })
            {
                return Err("invalid schema relationship merge keys".into());
            }
            keys
        } else {
            Vec::new()
        };
        if let Some((index, first_keys)) = declarations.get(&name) {
            let first = &edges[*index];
            if first.properties != properties
                || first.property_types != property_types
                || *first_keys != keys
            {
                return Err("inconsistent metadata across schema relationship signatures".into());
            }
        } else {
            declarations.insert(name.clone(), (edges.len(), keys));
        }
        edges.push(OntologyEdge {
            name,
            source,
            target,
            properties,
            property_types,
            virtual_source: virtual_source(&mut limits, value)?,
        });
    }
    Ok(OntologySnapshot {
        ontology: OntologySummary { nodes, edges },
        version,
        indexes_ready,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use brainwire_bolt::{
        chunk::encode_message,
        packstream::{pack, unpack},
    };
    use std::{
        io::{Read, Write},
        net::{TcpListener, TcpStream},
        time::{Duration, Instant},
    };

    pub(super) fn message(tag: u8, value: PackValue) -> Vec<u8> {
        let mut bytes = Vec::new();
        pack(
            &PackValue::Struct {
                tag,
                fields: vec![value],
            },
            &mut bytes,
        );
        encode_message(&bytes)
    }

    pub(super) fn success_bytes(metadata: Vec<(String, PackValue)>) -> Vec<u8> {
        message(0x70, PackValue::Map(metadata))
    }

    pub(super) fn read_request(stream: &mut TcpStream) -> PackValue {
        let mut body = Vec::new();
        loop {
            let mut size = [0; 2];
            stream.read_exact(&mut size).unwrap();
            let size = u16::from_be_bytes(size) as usize;
            if size == 0 {
                break;
            }
            let start = body.len();
            body.resize(start + size, 0);
            stream.read_exact(&mut body[start..]).unwrap();
        }
        unpack(&mut body.as_slice()).unwrap()
    }

    fn fake(responses: Vec<u8>, fields: PackValue) -> (String, std::thread::JoinHandle<()>) {
        fake_with_delay(responses, fields, None)
    }

    fn fake_with_delay(
        responses: Vec<u8>,
        fields: PackValue,
        split: Option<usize>,
    ) -> (String, std::thread::JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap().to_string();
        let thread = std::thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            stream
                .set_read_timeout(Some(Duration::from_secs(2)))
                .unwrap();
            let mut handshake = [0; 20];
            stream.read_exact(&mut handshake).unwrap();
            stream.write_all(&[0, 0, 4, 5]).unwrap();
            for _ in 0..2 {
                read_request(&mut stream);
                stream.write_all(&success_bytes(vec![])).unwrap();
            }
            let PackValue::Struct {
                tag: 0x10,
                fields: run,
            } = read_request(&mut stream)
            else {
                panic!("expected RUN")
            };
            assert_eq!(run[0], PackValue::String(QUERY.into()));
            assert_eq!(
                run[2].get("db"),
                Some(&PackValue::String("selected".into()))
            );
            stream
                .write_all(&success_bytes(vec![("fields".into(), fields)]))
                .unwrap();
            // A malformed RUN field list closes the client before PULL.
            let mut byte = [0];
            if stream.peek(&mut byte).unwrap_or(0) == 0 {
                return;
            }
            let PackValue::Struct { tag: 0x3f, .. } = read_request(&mut stream) else {
                panic!("expected PULL")
            };
            if let Some(split) = split {
                stream.write_all(&responses[..split]).unwrap();
                std::thread::sleep(Duration::from_millis(40));
                let _ = stream.write_all(&responses[split..]);
            } else {
                let _ = stream.write_all(&responses);
            }
            if stream.peek(&mut byte).unwrap_or(0) > 0 {
                let PackValue::Struct { tag: 0x02, .. } = read_request(&mut stream) else {
                    panic!("expected GOODBYE")
                };
            }
        });
        (address, thread)
    }

    fn fields() -> PackValue {
        PackValue::List(
            FIELDS
                .iter()
                .map(|s| PackValue::String((*s).into()))
                .collect(),
        )
    }

    fn row() -> PackValue {
        PackValue::List(vec![
            PackValue::Int(7),
            PackValue::List(vec![]),
            PackValue::List(vec![]),
            PackValue::Bool(true),
        ])
    }

    #[test]
    fn schema_accepts_one_complete_row_and_rejects_bad_or_partial_results() {
        let mut good = message(0x71, row());
        good.extend(success_bytes(vec![]));
        let (address, server) = fake(good.clone(), fields());
        let result = schema(&address, "selected", 1000).unwrap();
        assert_eq!(result.version, 7);
        assert!(result.indexes_ready);
        server.join().unwrap();

        let mut more = message(0x71, row());
        more.extend(success_bytes(vec![(
            "has_more".into(),
            PackValue::Bool(true),
        )]));
        let mut duplicate = message(0x71, row());
        duplicate.extend(message(0x71, row()));
        duplicate.extend(success_bytes(vec![]));
        let mut trailing = good.clone();
        trailing.extend(message(0x71, row()));
        for bytes in [
            message(0x71, row()),
            more,
            duplicate,
            trailing,
            vec![0, 2, 0xb1, 0x71, 0, 0],
            vec![0; 34],
        ] {
            let (address, server) = fake(bytes, fields());
            assert!(schema(&address, "selected", 1000).is_err());
            server.join().unwrap();
        }
        let mut delayed = good.clone();
        delayed.extend(message(0x71, row()));
        let (address, server) = fake_with_delay(delayed, fields(), Some(good.len()));
        assert!(schema(&address, "selected", 1000)
            .unwrap_err()
            .contains("trailing"));
        server.join().unwrap();
        let (address, server) = fake(message(0x71, PackValue::Bytes(vec![0; MAX_WIRE])), fields());
        assert!(schema(&address, "selected", 1000)
            .unwrap_err()
            .contains("wire limit"));
        server.join().unwrap();
        let (address, server) = fake(good, PackValue::List(vec![]));
        assert!(schema(&address, "selected", 1000)
            .unwrap_err()
            .contains("unexpected fields"));
        server.join().unwrap();
    }

    #[test]
    fn schema_rejects_shapes_duplicates_endpoints_and_limits() {
        assert!(decode_record(PackValue::Struct {
            tag: 0x71,
            fields: vec![PackValue::List(vec![])]
        })
        .is_err());
        let node = PackValue::Map(vec![
            ("label".into(), PackValue::String("A".into())),
            ("properties".into(), PackValue::List(vec![])),
            ("indexedFields".into(), PackValue::List(vec![])),
        ]);
        let relationship = PackValue::Map(vec![
            ("name".into(), PackValue::String("R".into())),
            ("source".into(), PackValue::String("A".into())),
            ("target".into(), PackValue::String("missing".into())),
            ("properties".into(), PackValue::List(vec![])),
        ]);
        let mut valid_relationship = relationship.clone();
        if let PackValue::Map(fields) = &mut valid_relationship {
            fields[2].1 = PackValue::String("A".into());
        }
        let valid = decode_record(message_value(PackValue::List(vec![
            PackValue::Int(12),
            PackValue::List(vec![node.clone()]),
            PackValue::List(vec![valid_relationship.clone()]),
            PackValue::Bool(false),
        ])))
        .unwrap();
        assert_eq!(valid.ontology.nodes[0].label, "A");
        assert_eq!(valid.ontology.edges[0].source, "A");
        assert_eq!(valid.ontology.edges[0].name, "R");
        assert!(!valid.indexes_ready);
        for (nodes, edges) in [
            (
                vec![node.clone()],
                vec![valid_relationship.clone(), valid_relationship],
            ),
            (vec![node.clone(), node.clone()], vec![]),
            (vec![node.clone(); MAX_TYPES + 1], vec![]),
            (vec![node], vec![relationship]),
        ] {
            let record = message_value(PackValue::List(vec![
                PackValue::Int(0),
                PackValue::List(nodes),
                PackValue::List(edges),
                PackValue::Bool(false),
            ]));
            assert!(decode_record(record).is_err());
        }
        assert!(Limits::default()
            .strings(&PackValue::List(vec![
                PackValue::String("x".into());
                MAX_ENTRIES + 1
            ]))
            .is_err());
        assert!(Limits::default()
            .text(&PackValue::String("\0".repeat(MAX_TEXT / 2)))
            .is_err());
    }

    fn message_value(row: PackValue) -> PackValue {
        PackValue::Struct {
            tag: 0x71,
            fields: vec![row],
        }
    }

    #[test]
    fn the_occupancy_query_seeks_each_label_once_and_quotes_it() {
        assert_eq!(
            occupancy_query(&["Customer", "we`ird"]),
            "MATCH (n:`Customer`) WITH n LIMIT 1 RETURN $labels[0] AS label UNION ALL \
             MATCH (n:`we``ird`) WITH n LIMIT 1 RETURN $labels[1] AS label"
        );
    }

    #[test]
    fn the_occupancy_query_names_only_occupied_labels_on_a_stored_graph() {
        use brainwire_store::db::{Database, Resources, StoreConfig};
        let dir = tempfile::tempdir().unwrap();
        let db = Database::open(dir.path(), &Resources::new(StoreConfig::for_tests())).unwrap();
        let mapping: brainwire_core::schema::GraphMapping =
            serde_json::from_str(include_str!("../../core/tests/fixtures/graph_mapping.json"))
                .unwrap();
        db.apply_ontology(&mapping).unwrap();
        let none = BTreeMap::new();
        brainwire_cypher::execute(&db, "CREATE (:Customer {entity_id: 'c1'})", &none).unwrap();
        brainwire_cypher::execute(&db, "CREATE (:Customer {entity_id: 'c2'})", &none).unwrap();
        let labels = ["Customer", "Company", "Segment"];
        let params = BTreeMap::from([(
            "labels".to_string(),
            brainwire_core::value::Value::List(
                labels
                    .iter()
                    .map(|l| brainwire_core::value::Value::Str((*l).into()))
                    .collect(),
            ),
        )]);
        let out = brainwire_cypher::execute(&db, &occupancy_query(&labels), &params).unwrap();
        assert_eq!(
            out.rows,
            vec![vec![brainwire_cypher::Out::Value(
                brainwire_core::value::Value::Str("Customer".into())
            )]]
        );
    }

    #[test]
    fn schema_reads_virtual_markers_and_rejects_bad_ones() {
        let strings = |names: &[&str]| {
            PackValue::List(
                names
                    .iter()
                    .map(|s| PackValue::String((*s).into()))
                    .collect(),
            )
        };
        let s = |v: &str| PackValue::String(v.into());
        let node = |label: &str, marker: Vec<(String, PackValue)>| {
            let mut fields = vec![
                ("label".into(), s(label)),
                ("properties".into(), strings(&["entity_id"])),
                ("indexedFields".into(), strings(&[])),
            ];
            fields.extend(marker);
            PackValue::Map(fields)
        };
        let marked = || {
            vec![
                ("virtual".into(), PackValue::Bool(true)),
                ("sourceKind".into(), s("unity")),
                ("graph".into(), s("sales")),
            ]
        };
        let edge = PackValue::Map(vec![
            ("name".into(), s("PLACED")),
            ("source".into(), s("Customer")),
            ("target".into(), s("Order")),
            ("properties".into(), strings(&[])),
            ("virtual".into(), PackValue::Bool(true)),
            ("sourceKind".into(), s("unity")),
            ("graph".into(), s("sales")),
        ]);
        let row = |order: PackValue| {
            message_value(PackValue::List(vec![
                PackValue::Int(1),
                PackValue::List(vec![node("Customer", vec![]), order]),
                PackValue::List(vec![edge.clone()]),
                PackValue::Bool(true),
            ]))
        };
        let snapshot = decode_record(row(node("Order", marked()))).unwrap();
        assert_eq!(snapshot.ontology.nodes[0].virtual_source, None);
        assert_eq!(
            snapshot.ontology.nodes[1].virtual_source.as_deref(),
            Some("unity · sales")
        );
        assert_eq!(
            snapshot.ontology.edges[0].virtual_source.as_deref(),
            Some("unity · sales")
        );
        // A pure virtual graph names no attached graph.
        let pure = node(
            "Order",
            vec![
                ("virtual".into(), PackValue::Bool(true)),
                ("sourceKind".into(), s("files")),
            ],
        );
        let snapshot = decode_record(row(pure)).unwrap();
        assert_eq!(
            snapshot.ontology.nodes[1].virtual_source.as_deref(),
            Some("files")
        );
        let bad = node("Order", vec![("virtual".into(), s("yes"))]);
        assert!(decode_record(row(bad)).is_err());
        let bad = node(
            "Order",
            vec![
                ("virtual".into(), PackValue::Bool(true)),
                ("sourceKind".into(), s("")),
            ],
        );
        assert!(decode_record(row(bad)).is_err());
    }

    #[test]
    fn schema_accepts_keyed_metadata_and_descriptions_but_rejects_bad_optional_fields() {
        let strings = |names: &[&str]| {
            PackValue::List(
                names
                    .iter()
                    .map(|s| PackValue::String((*s).into()))
                    .collect(),
            )
        };
        let node = PackValue::Map(vec![
            ("label".into(), PackValue::String("Ticket".into())),
            ("properties".into(), strings(&["entity_id", "priority"])),
            ("indexedFields".into(), strings(&[])),
            ("description".into(), PackValue::String("A ticket".into())),
            (
                "propertyTypes".into(),
                PackValue::Map(vec![(
                    "priority".into(),
                    PackValue::String("integer".into()),
                )]),
            ),
        ]);
        let edge = PackValue::Map(vec![
            ("name".into(), PackValue::String("EVENT".into())),
            ("source".into(), PackValue::String("Ticket".into())),
            ("target".into(), PackValue::String("Ticket".into())),
            ("properties".into(), strings(&["event_key", "summary"])),
            (
                "description".into(),
                PackValue::String("A milestone".into()),
            ),
            ("mergeKeyFields".into(), strings(&["event_key"])),
            (
                "propertyTypes".into(),
                PackValue::Map(vec![(
                    "event_key".into(),
                    PackValue::String("string".into()),
                )]),
            ),
        ]);
        let mut second_label = node.clone();
        let PackValue::Map(fields) = &mut second_label else {
            unreachable!()
        };
        fields[0].1 = PackValue::String("Incident".into());
        let decode_edges = |node, edges| {
            decode_record(message_value(PackValue::List(vec![
                PackValue::Int(1),
                PackValue::List(vec![node, second_label.clone()]),
                PackValue::List(edges),
                PackValue::Bool(true),
            ])))
        };
        let decode = |node, edge| decode_edges(node, vec![edge]);
        let snapshot = decode(node.clone(), edge.clone()).unwrap();
        assert_eq!(
            snapshot.ontology.nodes[0].property_types["priority"],
            "integer"
        );
        assert_eq!(
            snapshot.ontology.edges[0].property_types["event_key"],
            "string"
        );
        assert_eq!(
            snapshot.ontology.edges[0].properties,
            ["event_key", "summary"]
        );
        let mut second_signature = edge.clone();
        let PackValue::Map(fields) = &mut second_signature else {
            unreachable!()
        };
        fields[2].1 = PackValue::String("Incident".into());
        assert_eq!(
            decode_edges(node.clone(), vec![edge.clone(), second_signature.clone()])
                .unwrap()
                .ontology
                .edges
                .len(),
            2
        );
        for field in ["mergeKeyFields", "propertyTypes"] {
            let mut inconsistent = second_signature.clone();
            let PackValue::Map(fields) = &mut inconsistent else {
                unreachable!()
            };
            fields.retain(|(key, _)| key != field);
            assert!(decode_edges(node.clone(), vec![edge.clone(), inconsistent])
                .unwrap_err()
                .contains("inconsistent metadata"));
        }
        let PackValue::Map(fields) = &mut second_signature else {
            unreachable!()
        };
        fields[3].1 = strings(&["event_key", "different_property"]);
        assert!(
            decode_edges(node.clone(), vec![edge.clone(), second_signature])
                .unwrap_err()
                .contains("inconsistent metadata")
        );
        for (name, value) in [
            ("mergeKeyFields", PackValue::Bool(true)),
            ("mergeKeyFields", strings(&[])),
            ("mergeKeyFields", strings(&["event_key", "event_key"])),
            ("mergeKeyFields", strings(&["missing"])),
            ("description", PackValue::Int(1)),
            ("description", PackValue::String("x".repeat(4097))),
            (
                "propertyTypes",
                PackValue::Map(vec![(
                    "event_key".into(),
                    PackValue::String("integer".into()),
                )]),
            ),
        ] {
            let mut bad = edge.clone();
            let PackValue::Map(fields) = &mut bad else {
                unreachable!()
            };
            fields.iter_mut().find(|(key, _)| key == name).unwrap().1 = value;
            assert!(decode(node.clone(), bad).is_err(), "{name}");
        }
        for (name, value) in [
            ("unexpected", PackValue::Bool(false)),
            ("mergeKeyFields", strings(&["event_key"])),
        ] {
            let mut bad = edge.clone();
            let PackValue::Map(fields) = &mut bad else {
                unreachable!()
            };
            fields.push((name.into(), value));
            assert!(decode(node.clone(), bad).is_err());
        }
    }

    #[test]
    fn schema_property_types_reject_invalid_metadata_and_share_collection_limits() {
        let string = |value: &str| PackValue::String(value.to_owned());
        let declaration = |value| PackValue::Map(vec![("propertyTypes".into(), value)]);
        let properties = ["priority", "acl_visible", "entity_id"].map(str::to_owned);
        for value in [
            PackValue::Bool(false),
            PackValue::Map(vec![("priority".into(), PackValue::Bool(false))]),
            PackValue::Map(vec![("priority".into(), string("decimal"))]),
            PackValue::Map(vec![("missing".into(), string("integer"))]),
            PackValue::Map(vec![("acl_visible".into(), string("boolean"))]),
            PackValue::Map(vec![("entity_id".into(), string("string"))]),
            PackValue::Map(vec![("priority".into(), string("integer")); 2]),
        ] {
            assert!(
                property_types(&mut Limits::default(), &declaration(value), &properties).is_err()
            );
        }
        let valid = declaration(PackValue::Map(vec![("priority".into(), string("integer"))]));
        let mut entries_full = Limits {
            entries: MAX_ENTRIES,
            ..Default::default()
        };
        assert!(property_types(&mut entries_full, &valid, &properties)
            .unwrap_err()
            .contains("entry limit"));
        let mut text_full = Limits {
            text: MAX_TEXT - "priority".len(),
            ..Default::default()
        };
        assert!(property_types(&mut text_full, &valid, &properties)
            .unwrap_err()
            .contains("text limit"));
    }

    #[test]
    fn schema_preserves_catalog_names_and_indexes_on_extra_properties() {
        // Catalog::apply permits empty names and indexes on unpromoted properties.
        let strings = |names: &[&str]| {
            PackValue::List(
                names
                    .iter()
                    .map(|s| PackValue::String((*s).into()))
                    .collect(),
            )
        };
        let node = PackValue::Map(vec![
            ("label".into(), PackValue::String("".into())),
            ("properties".into(), strings(&["entity_id", ""])),
            ("indexedFields".into(), strings(&["extra_only"])),
        ]);
        let edge = PackValue::Map(vec![
            ("name".into(), PackValue::String("".into())),
            ("source".into(), PackValue::String("".into())),
            ("target".into(), PackValue::String("".into())),
            ("properties".into(), strings(&[""])),
        ]);
        let snapshot = decode_record(message_value(PackValue::List(vec![
            PackValue::Int(1),
            PackValue::List(vec![node]),
            PackValue::List(vec![edge]),
            PackValue::Bool(true),
        ])))
        .unwrap();
        assert_eq!(snapshot.ontology.nodes[0].properties, ["entity_id", ""]);
        assert_eq!(snapshot.ontology.nodes[0].indexed_fields, ["extra_only"]);
        assert_eq!(snapshot.ontology.edges[0].source, "");
    }

    #[test]
    fn handshake_slow_drip_cannot_extend_absolute_deadline() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap().to_string();
        let server = std::thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let mut handshake = [0; 20];
            stream.read_exact(&mut handshake).unwrap();
            for byte in [0, 0, 4, 5] {
                std::thread::sleep(Duration::from_millis(45));
                if stream.write_all(&[byte]).is_err() {
                    break;
                }
            }
        });
        let start = Instant::now();
        assert!(schema(&address, "selected", 100)
            .unwrap_err()
            .contains("deadline"));
        assert!(start.elapsed() < Duration::from_millis(250));
        server.join().unwrap();
    }
}

/// Read one outcome through an isolated autocommit CALL, scoped by server auth.
pub fn request_outcome(
    address: &str,
    database: &str,
    timeout_ms: u64,
    seed: &str,
) -> Result<brainwire_tui::RequestOutcome, String> {
    if seed.is_empty() || seed.len() > 128 || !seed.bytes().all(|byte| byte.is_ascii_graphic()) {
        return Err("request ID must be 1..128 printable ASCII characters without spaces".into());
    }
    if !(1..=10_000).contains(&timeout_ms) || !crate::databases::valid_name(database) {
        return Err("invalid request lookup timeout or database".into());
    }
    let mut client = BoltClient::connect(address, timeout_ms, 16 * 1024)?;
    client.send(
        0x10,
        vec![
            PackValue::String("CALL db.requestStatus($seed)".into()),
            PackValue::Map(vec![("seed".into(), PackValue::String(seed.into()))]),
            PackValue::Map(vec![("db".into(), PackValue::String(database.into()))]),
        ],
    )?;
    let metadata = success(client.receive()?)?;
    let fields = PackValue::List(
        ["status", "requestId", "incarnation", "sequence"]
            .map(|value| PackValue::String(value.into()))
            .to_vec(),
    );
    if metadata.get("fields") != Some(&fields) {
        return Err("request outcome RUN returned unexpected fields".into());
    }
    client.send(
        0x3f,
        vec![PackValue::Map(vec![("n".into(), PackValue::Int(-1))])],
    )?;
    let outcome = decode_request_outcome(client.receive()?, seed)?;
    let metadata = success(client.receive()?)?;
    if !matches!(
        metadata.get("has_more"),
        None | Some(PackValue::Bool(false))
    ) {
        return Err("request outcome is incomplete".into());
    }
    client.finish()?;
    Ok(outcome)
}

fn decode_request_outcome(
    value: PackValue,
    seed: &str,
) -> Result<brainwire_tui::RequestOutcome, String> {
    let invalid = || "invalid request outcome response".to_string();
    if matches!(&value, PackValue::Struct { tag: 0x7f, .. }) {
        success(value)?;
        return Err(invalid());
    }
    let PackValue::Struct { tag: 0x71, fields } = value else {
        return Err(invalid());
    };
    let [PackValue::List(values)] = fields.as_slice() else {
        return Err(invalid());
    };
    let [PackValue::String(status), PackValue::String(request_id), PackValue::String(incarnation), sequence] =
        values.as_slice()
    else {
        return Err(invalid());
    };
    if request_id != seed || uuid::Uuid::parse_str(incarnation).is_err() {
        return Err(invalid());
    }
    let (committed, sequence) = match (status.as_str(), sequence) {
        ("committed", PackValue::String(sequence))
            if !sequence.is_empty()
                && sequence.len() <= 20
                && sequence.bytes().all(|b| b.is_ascii_digit())
                && sequence.parse::<u64>().is_ok() =>
        {
            (true, Some(sequence.clone()))
        }
        ("not_recorded", PackValue::Null) => (false, None),
        _ => return Err(invalid()),
    };
    Ok(brainwire_tui::RequestOutcome {
        committed,
        request_id: request_id.clone(),
        incarnation: incarnation.clone(),
        sequence,
    })
}

#[cfg(test)]
mod request_outcome_tests {
    use super::*;
    fn record(status: &str, id: &str, incarnation: &str, sequence: PackValue) -> PackValue {
        PackValue::Struct {
            tag: 0x71,
            fields: vec![PackValue::List(vec![
                PackValue::String(status.into()),
                PackValue::String(id.into()),
                PackValue::String(incarnation.into()),
                sequence,
            ])],
        }
    }
    #[test]
    fn validates_committed_and_inconclusive_outcomes() {
        let uuid = "12345678-1234-4234-8234-123456789abc";
        let found = decode_request_outcome(
            record("committed", "a'\\", uuid, PackValue::String("42".into())),
            "a'\\",
        )
        .unwrap();
        assert!(found.committed);
        assert_eq!(found.sequence.as_deref(), Some("42"));
        assert!(
            !decode_request_outcome(record("not_recorded", "a", uuid, PackValue::Null), "a")
                .unwrap()
                .committed
        );
        for value in [
            record("unknown", "a", uuid, PackValue::Null),
            record("committed", "a", uuid, PackValue::Int(1)),
            record(
                "committed",
                "a",
                uuid,
                PackValue::String("18446744073709551616".into()),
            ),
            record("committed", "a", uuid, PackValue::String("-1".into())),
            record("not_recorded", "a", uuid, PackValue::String("1".into())),
            record("not_recorded", "b", uuid, PackValue::Null),
            record("not_recorded", "a", "bad", PackValue::Null),
        ] {
            assert!(decode_request_outcome(value, "a").is_err());
        }
    }
    #[test]
    fn invalid_seed_refuses_before_network() {
        for seed in ["", "has space", "new\nline", "é"] {
            assert!(request_outcome("invalid-address", "default", 100, seed)
                .unwrap_err()
                .contains("request ID"));
        }
        assert!(
            request_outcome("invalid-address", "default", 100, &"a".repeat(129))
                .unwrap_err()
                .contains("request ID")
        );
    }
}

#[cfg(test)]
mod request_wire_tests {
    use super::tests::{message, read_request, success_bytes};
    use super::*;
    use std::{
        io::{Read, Write},
        net::TcpListener,
        time::Duration,
    };
    #[test]
    fn request_lookup_is_one_parameterized_autocommit_and_rejects_extra_or_failed_results() {
        for response in ["committed", "not_recorded", "extra", "has_more", "failure"] {
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            let address = listener.local_addr().unwrap().to_string();
            let seed = "quote'\\;request";
            let server = std::thread::spawn(move || {
                let (mut stream, _) = listener.accept().unwrap();
                stream
                    .set_read_timeout(Some(Duration::from_secs(3)))
                    .unwrap();
                let mut handshake = [0; 20];
                stream.read_exact(&mut handshake).unwrap();
                stream.write_all(&[0, 0, 4, 5]).unwrap();
                for expected in [0x01, 0x6a] {
                    assert!(
                        matches!(read_request(&mut stream), PackValue::Struct {tag,..} if tag==expected)
                    );
                    stream.write_all(&success_bytes(vec![])).unwrap();
                }
                let PackValue::Struct { tag: 0x10, fields } = read_request(&mut stream) else {
                    panic!("RUN expected, no BEGIN");
                };
                assert_eq!(
                    fields[0],
                    PackValue::String("CALL db.requestStatus($seed)".into())
                );
                assert_eq!(
                    fields[1],
                    PackValue::Map(vec![("seed".into(), PackValue::String(seed.into()))])
                );
                assert_eq!(
                    fields[2].get("db"),
                    Some(&PackValue::String("selected".into()))
                );
                let fields = PackValue::List(
                    ["status", "requestId", "incarnation", "sequence"]
                        .map(|s| PackValue::String(s.into()))
                        .to_vec(),
                );
                stream
                    .write_all(&success_bytes(vec![("fields".into(), fields)]))
                    .unwrap();
                assert!(matches!(
                    read_request(&mut stream),
                    PackValue::Struct { tag: 0x3f, .. }
                ));
                if response == "failure" {
                    stream
                        .write_all(&message(
                            0x7f,
                            PackValue::Map(vec![
                                (
                                    "code".into(),
                                    PackValue::String("Neo.ClientError.Request.Invalid".into()),
                                ),
                                (
                                    "message".into(),
                                    PackValue::String("ledger disabled".into()),
                                ),
                            ]),
                        ))
                        .unwrap();
                    return;
                }
                let record = message(
                    0x71,
                    PackValue::List(vec![
                        PackValue::String(
                            if response == "committed" {
                                "committed"
                            } else {
                                "not_recorded"
                            }
                            .into(),
                        ),
                        PackValue::String(seed.into()),
                        PackValue::String("12345678-1234-4234-8234-123456789abc".into()),
                        if response == "committed" {
                            PackValue::String("42".into())
                        } else {
                            PackValue::Null
                        },
                    ]),
                );
                let mut bytes = record.clone();
                if response == "extra" {
                    bytes.extend(record);
                }
                bytes.extend(success_bytes(if response == "has_more" {
                    vec![("has_more".into(), PackValue::Bool(true))]
                } else {
                    vec![]
                }));
                stream.write_all(&bytes).unwrap();
                if matches!(response, "committed" | "not_recorded") {
                    // Finish is GOODBYE, never a transaction COMMIT.
                    assert!(matches!(
                        read_request(&mut stream),
                        PackValue::Struct { tag: 0x02, .. }
                    ));
                }
            });
            let result = request_outcome(&address, "selected", 2000, seed);
            match response {
                "committed" => {
                    let r = result.unwrap();
                    assert!(r.committed);
                    assert_eq!(r.request_id, seed);
                }
                "not_recorded" => assert!(!result.unwrap().committed),
                "failure" => assert!(result.unwrap_err().contains("ledger disabled")),
                _ => assert!(result.is_err()),
            }
            server.join().unwrap();
        }
    }
}
