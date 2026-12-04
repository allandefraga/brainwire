//! Bounded, read-only configured index snapshot over Bolt.
use crate::probe::{success, BoltClient};
use brainwire_bolt::packstream::PackValue;
use brainwire_tui::{IndexSummary, IndexesSnapshot};

const QUERY: &str = "CALL db.indexes()";
const LEGACY_FIELDS: [&str; 4] = ["label", "property", "state", "name"];
const ENTITY_FIELDS: [&str; 5] = ["label", "property", "state", "name", "entityType"];
const FIELDS: [&str; 6] = ["label", "property", "state", "name", "entityType", "type"];
const MAX_WIRE: usize = 128 * 1024;
const MAX_ROWS: usize = 200;

pub fn indexes(address: &str, graph: &str, timeout_ms: u64) -> Result<IndexesSnapshot, String> {
    if !(1..=10_000).contains(&timeout_ms) {
        return Err("--timeout-ms must be between 1 and 10000".into());
    }
    if !crate::databases::valid_name(graph) {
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
            PackValue::Map(vec![("db".into(), PackValue::String(graph.into()))]),
        ],
    )?;
    let metadata = success(client.receive()?)?;
    let fields = |names: &[&str]| {
        PackValue::List(
            names
                .iter()
                .map(|name| PackValue::String((*name).into()))
                .collect(),
        )
    };
    // Columns the server sends: 4 (legacy), 5 (+ entityType), 6 (+ type).
    let columns = [
        (&LEGACY_FIELDS[..], 4),
        (&ENTITY_FIELDS[..], 5),
        (&FIELDS[..], 6),
    ]
    .into_iter()
    .find(|(names, _)| metadata.get("fields") == Some(&fields(names)))
    .map(|(_, n)| n)
    .ok_or("indexes RUN returned unexpected fields")?;
    client.send(
        0x3f,
        vec![PackValue::Map(vec![("n".into(), PackValue::Int(-1))])],
    )?;
    let mut snapshot = IndexesSnapshot::default();
    loop {
        let response = client.receive()?;
        if matches!(&response, PackValue::Struct { tag: 0x71, .. }) {
            if snapshot.indexes.len() >= MAX_ROWS {
                return Err("index snapshot exceeds 200 rows".into());
            }
            let index = decode_record(response, columns)?;
            if snapshot.indexes.iter().any(|old| {
                old.entity_type == index.entity_type
                    && old.kind == index.kind
                    && old.name == index.name
                    && old.label == index.label
                    && old.property == index.property
            }) {
                return Err("duplicate index declaration".into());
            }
            snapshot.indexes.push(index);
        } else {
            let metadata = success(response)?;
            match metadata.get("has_more") {
                None | Some(PackValue::Bool(false)) => {}
                _ => return Err("index result is incomplete (has_more)".into()),
            }
            break;
        }
    }
    client.finish()?;
    Ok(snapshot)
}

fn decode_record(value: PackValue, columns: usize) -> Result<IndexSummary, String> {
    let PackValue::Struct { tag: 0x71, fields } = value else {
        return Err("expected index RECORD".into());
    };
    let [PackValue::List(row)] = fields.as_slice() else {
        return Err("expected one index row list".into());
    };
    let strings: Option<Vec<&str>> = row
        .iter()
        .map(|v| match v {
            PackValue::String(s) => Some(s.as_str()),
            _ => None,
        })
        .collect();
    let strings = strings
        .filter(|s| s.len() == columns)
        .ok_or("unexpected index row layout")?;
    let (label, property, state) = (strings[0], strings[1], strings[2]);
    let entity_type = strings.get(4).copied().unwrap_or("node");
    let kind = strings.get(5).copied().unwrap_or("RANGE");
    let valid = match (entity_type, kind) {
        ("node", "RANGE") => matches!(
            state,
            "scalar_equality_ready" | "declared_only" | "populating"
        ),
        ("node", "FULLTEXT") => matches!(state, "fulltext_ready" | "populating"),
        ("relationship", "RANGE") => matches!(
            state,
            "scalar_range_ready" | "populating" | "failed_value_too_large"
        ),
        _ => false,
    };
    if !valid {
        return Err("unknown index entity or state".into());
    }
    Ok(IndexSummary {
        entity_type: entity_type.into(),
        kind: kind.into(),
        name: strings[3].into(),
        label: label.into(),
        property: property.into(),
        state: state.into(),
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
        time::Duration,
    };
    fn message(tag: u8, value: PackValue) -> Vec<u8> {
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

    fn success_bytes(metadata: Vec<(String, PackValue)>) -> Vec<u8> {
        message(0x70, PackValue::Map(metadata))
    }

    fn read_request(stream: &mut TcpStream) -> PackValue {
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
            LEGACY_FIELDS
                .iter()
                .map(|s| PackValue::String((*s).into()))
                .collect(),
        )
    }
    fn row(label: &str, state: &str) -> PackValue {
        PackValue::List(vec![
            PackValue::String(label.into()),
            PackValue::String("name".into()),
            PackValue::String(state.into()),
            PackValue::String("idx".into()),
        ])
    }
    fn record(row: PackValue) -> PackValue {
        PackValue::Struct {
            tag: 0x71,
            fields: vec![row],
        }
    }
    #[test]
    fn strict_row_shape_and_states_preserve_catalog_strings() {
        let decoded = decode_record(record(row("\x1b[31m", "declared_only")), 4).unwrap();
        assert_eq!(decoded.label, "\x1b[31m");
        assert_eq!(
            decode_record(record(row("", "scalar_equality_ready")), 4)
                .unwrap()
                .label,
            ""
        );
        for bad in [
            row("A", "unknown"),
            PackValue::List(vec![]),
            PackValue::List(vec![PackValue::Null; 3]),
            PackValue::String("A".into()),
        ] {
            assert!(decode_record(record(bad), 4).is_err());
        }
        assert!(decode_record(
            PackValue::Struct {
                tag: 0x71,
                fields: vec![row("A", "declared_only"), PackValue::Null]
            },
            4
        )
        .is_err());
    }
    #[test]
    fn modern_snapshot_keeps_node_and_relationship_indexes_with_the_same_property() {
        let modern = |state, entity| {
            let PackValue::List(mut record) = row("Item", state) else {
                unreachable!()
            };
            record.push(PackValue::String(entity));
            PackValue::List(record)
        };
        let mut bytes = message(0x71, modern("scalar_equality_ready", "node".into()));
        bytes.extend(message(
            0x71,
            modern("scalar_range_ready", "relationship".into()),
        ));
        bytes.extend(success_bytes(vec![]));
        let fields = PackValue::List(
            ENTITY_FIELDS
                .iter()
                .map(|name| PackValue::String((*name).into()))
                .collect(),
        );
        let (address, server) = fake(bytes, fields);
        let snapshot = indexes(&address, "selected", 1000).unwrap();
        assert_eq!(snapshot.indexes.len(), 2);
        assert_eq!(snapshot.indexes[0].entity_type, "node");
        assert_eq!(snapshot.indexes[1].entity_type, "relationship");
        server.join().unwrap();
        assert!(decode_record(record(modern("scalar_range_ready", "unknown".into())), 5).is_err());
    }

    #[test]
    fn a_scalar_and_a_fulltext_index_on_one_property_decode_into_two_summaries() {
        let six = |state: &str, kind: &str| {
            PackValue::List(
                ["Item", "name", state, "idx", "node", kind]
                    .map(|v| PackValue::String(v.into()))
                    .to_vec(),
            )
        };
        let mut bytes = message(0x71, six("scalar_equality_ready", "RANGE"));
        bytes.extend(message(0x71, six("fulltext_ready", "FULLTEXT")));
        bytes.extend(success_bytes(vec![]));
        let fields = PackValue::List(
            FIELDS
                .iter()
                .map(|name| PackValue::String((*name).into()))
                .collect(),
        );
        let (address, server) = fake(bytes, fields);
        let snapshot = indexes(&address, "selected", 1000).unwrap();
        assert_eq!(
            snapshot
                .indexes
                .iter()
                .map(|i| (i.kind.as_str(), i.state.as_str()))
                .collect::<Vec<_>>(),
            [
                ("RANGE", "scalar_equality_ready"),
                ("FULLTEXT", "fulltext_ready")
            ]
        );
        server.join().unwrap();
        // The full-text state is valid for FULLTEXT only.
        assert!(decode_record(record(six("fulltext_ready", "RANGE")), 6).is_err());
        assert!(decode_record(record(six("scalar_equality_ready", "FULLTEXT")), 6).is_err());
    }

    #[test]
    fn two_overlapping_fulltext_indexes_on_one_field_are_not_duplicates() {
        let row = |name: &str| {
            PackValue::List(
                ["Doc", "body", "fulltext_ready", name, "node", "FULLTEXT"]
                    .map(|v| PackValue::String(v.into()))
                    .to_vec(),
            )
        };
        let mut bytes = message(0x71, row("doc_text"));
        bytes.extend(message(0x71, row("doc_body")));
        bytes.extend(success_bytes(vec![]));
        let fields = PackValue::List(
            FIELDS
                .iter()
                .map(|name| PackValue::String((*name).into()))
                .collect(),
        );
        let (address, server) = fake(bytes, fields);
        let snapshot = indexes(&address, "selected", 1000).unwrap();
        assert_eq!(snapshot.indexes.len(), 2);
        assert_eq!(snapshot.indexes[1].name, "doc_body");
        server.join().unwrap();
    }

    #[test]
    fn accepts_empty_and_200_rows_rejects_excess_partial_wrong_fields_and_wire() {
        for count in [0, 200, 201] {
            let mut bytes = Vec::new();
            for i in 0..count {
                bytes.extend(message(
                    0x71,
                    row(&format!("Type{i}"), "scalar_equality_ready"),
                ));
            }
            bytes.extend(success_bytes(vec![]));
            let (address, server) = fake(bytes, fields());
            let result = indexes(&address, "selected", 1000);
            if count <= 200 {
                assert_eq!(result.unwrap().indexes.len(), count);
            } else {
                assert!(result.unwrap_err().contains("200 rows"));
            }
            server.join().unwrap();
        }
        let mut good = message(0x71, row("A", "declared_only"));
        good.extend(success_bytes(vec![]));
        let mut more = message(0x71, row("A", "declared_only"));
        more.extend(success_bytes(vec![(
            "has_more".into(),
            PackValue::Bool(true),
        )]));
        let mut duplicate = message(0x71, row("A", "declared_only"));
        duplicate.extend(good.clone());
        for bytes in [
            message(0x71, row("A", "declared_only")),
            more,
            duplicate,
            message(0x71, row(&"x".repeat(MAX_WIRE), "declared_only")),
            message(0x7f, PackValue::Map(vec![])),
        ] {
            let (address, server) = fake(bytes, fields());
            assert!(indexes(&address, "selected", 1000).is_err());
            server.join().unwrap();
        }
        let (address, server) = fake(good.clone(), PackValue::List(vec![]));
        assert!(indexes(&address, "selected", 1000)
            .unwrap_err()
            .contains("unexpected fields"));
        server.join().unwrap();
        let mut trailing = good.clone();
        trailing.extend(message(0x71, row("B", "declared_only")));
        let (address, server) = fake_with_delay(trailing, fields(), Some(good.len()));
        assert!(indexes(&address, "selected", 1000)
            .unwrap_err()
            .contains("trailing"));
        server.join().unwrap();
    }
    #[test]
    fn invalid_graph_and_timeout_fail_before_connect() {
        assert!(indexes("127.0.0.1:1", "bad/name", 100)
            .unwrap_err()
            .contains("database name"));
        for timeout in [0, 10001] {
            assert!(indexes("127.0.0.1:1", "graph", timeout)
                .unwrap_err()
                .contains("timeout"));
        }
    }
}
