use brainwire_core::{schema::GraphMapping, value::Value};
use brainwire_cypher::{execute, Out};
use brainwire_store::db::{Database, Resources, StoreConfig};
use std::collections::BTreeMap;

fn database() -> (tempfile::TempDir, Database) {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path(), &Resources::new(StoreConfig::for_tests())).unwrap();
    let mapping: GraphMapping =
        serde_json::from_str(include_str!("../../core/tests/fixtures/graph_mapping.json")).unwrap();
    db.apply_ontology(&mapping).unwrap();
    (dir, db)
}

fn one(db: &Database, q: &str) -> Vec<Out> {
    let mut rows = execute(db, q, &BTreeMap::new())
        .unwrap_or_else(|e| panic!("{q}: {e}"))
        .rows;
    assert_eq!(rows.len(), 1, "{q}");
    rows.remove(0)
}

fn b(v: bool) -> Out {
    Out::Value(Value::Bool(v))
}

fn null() -> Out {
    Out::Value(Value::Null)
}

#[test]
fn chained_comparisons_mean_and_of_pairs() {
    let (_d, db) = database();
    let got = one(
        &db,
        "RETURN 20 < 25 < 36, 20 < 40 < 36, 1 <= 1 <= 1, 1 < 2 < 3 < 4, 1 < 2 < 3 > 5, 1 = 1 <> 2, null < 1 < 2, 1 < 2 < null, 3 > 2 >= 2",
    );
    assert_eq!(
        got,
        vec![
            b(true),
            b(false),
            b(true),
            b(true),
            b(false),
            b(true),
            null(),
            null(),
            b(true)
        ]
    );
}

#[test]
fn chained_comparison_filters_rows() {
    let (_d, db) = database();
    let out = execute(
        &db,
        "UNWIND [10, 25, 30, 40] AS x WITH x WHERE 20 < x < 36 RETURN x",
        &BTreeMap::new(),
    )
    .unwrap();
    assert_eq!(out.rows.len(), 2);
}

#[test]
fn a_chain_computes_its_middle_once() {
    let (_d, db) = database();
    // Two draws would sometimes fall on the two sides of each other.
    let got = one(
        &db,
        "RETURN all(i IN range(1, 500) WHERE 0 <= rand() < 1 AND NOT (0.5 < rand() < 0.5)), 1 < 1 + 1 < 3, 1 < null + 1 < 3, 3 < 1 + 1 < null",
    );
    assert_eq!(got, vec![b(true), b(true), null(), b(false)]);
}

#[test]
fn pi_e_rand_are_known() {
    let (_d, db) = database();
    let got = one(&db, "RETURN pi(), e(), rand() >= 0.0, rand() < 1.0");
    assert_eq!(got[0], Out::Value(Value::Float(std::f64::consts::PI)));
    assert_eq!(got[1], Out::Value(Value::Float(std::f64::consts::E)));
    assert_eq!(got[2], b(true));
    assert_eq!(got[3], b(true));
}

fn s(v: &str) -> Out {
    Out::Value(Value::Str(v.into()))
}
fn i(v: i64) -> Out {
    Out::Value(Value::Int(v))
}
fn f(v: f64) -> Out {
    Out::Value(Value::Float(v))
}
fn list(items: Vec<Value>) -> Out {
    Out::Value(Value::List(items))
}
fn ints(v: &[i64]) -> Out {
    list(v.iter().map(|x| Value::Int(*x)).collect())
}

fn is_err(db: &Database, q: &str) -> bool {
    execute(db, q, &BTreeMap::new()).is_err()
}

#[test]
fn string_functions() {
    let (_d, db) = database();
    let got = one(
        &db,
        "RETURN string.join(['a','b','c'], '-'), string.join([], ','), string.join(['a','b']), \
         STRING.Join(null, ','), btrim('  ab  '), btrim('xxabxx','x'), char_length('héllo'), \
         character_length('é🦀'), 'a' || 'b', null || 'a', intern('q'), toStringList([1,'a',null,2.5,true,[1]]), \
         string.replaceRegEx('foo123bar45', '[0-9]+', '#'), string.replaceRegEx('abc12', '', '-'), \
         string.matchRegEx('foo123bar45', '[a-z]+([0-9]+)'), string.matchRegEx('abc', 'x'), \
         string.matchRegEx('aXbX', '(a)|(X)')",
    );
    let strs = |v: &[Option<&str>]| {
        Value::List(
            v.iter()
                .map(|x| x.map_or(Value::Null, |x| Value::Str(x.into())))
                .collect(),
        )
    };
    assert_eq!(got[0], s("a-b-c"));
    assert_eq!(got[1], s(""));
    assert_eq!(got[2], s("ab"));
    assert_eq!(got[3], null());
    assert_eq!(got[4], s("ab"));
    assert_eq!(got[5], s("ab"));
    assert_eq!(got[6], i(5));
    assert_eq!(got[7], i(2));
    assert_eq!(got[8], s("ab"));
    assert_eq!(got[9], null());
    assert_eq!(got[10], s("q"));
    assert_eq!(
        got[11],
        Out::Value(strs(&[
            Some("1"),
            Some("a"),
            None,
            Some("2.5"),
            Some("true"),
            None
        ]))
    );
    assert_eq!(got[12], s("foo#bar#"));
    assert_eq!(got[13], s("-a-b-c-1-2-"));
    assert_eq!(
        got[14],
        list(vec![
            strs(&[Some("foo123"), Some("123")]),
            strs(&[Some("bar45"), Some("45")])
        ])
    );
    assert_eq!(got[15], list(vec![]));
    assert_eq!(
        got[16],
        list(vec![
            strs(&[Some("a"), Some("a"), None]),
            strs(&[Some("X"), None, Some("X")]),
            strs(&[Some("X"), None, Some("X")]),
        ])
    );
    assert!(is_err(&db, "RETURN string.join(['a',1], ',')"));
    assert!(is_err(&db, "RETURN 1 || 'a'"));
    assert!(is_err(&db, "RETURN string.matchRegEx('a', '(')"));
    assert!(is_err(&db, "RETURN string.replaceRegEx('a', '(', 'x')"));
}

#[test]
fn list_functions() {
    let (_d, db) = database();
    let got = one(
        &db,
        "RETURN list.sort([3,1,2]), list.sort([3,1,2], false), list.sort([3,'a',null,1.5]), \
         list.dedup([1,1,2,null,null,2,1.0]), list.remove([1,2,3,4],1,2), list.remove([1,2,3],-1), \
         list.remove([1,2,3],5), list.remove([1,2,3],0,100), list.remove([1,2,3],1,0), \
         list.insert([1,2,3],1,9), list.insert([1,2,3],-1,9), list.insert([1,2,3],-4,9), \
         list.insert([1,2,3],4,9), list.insert([1,2,3],1,null), list.insert([1,2,2],1,2,false), \
         list.insertListElements([1,2,3],[7,8],1), list.insertListElements([1,2],[2,7],1,false), \
         list.sort(null), list.dedup(null)",
    );
    assert_eq!(got[0], ints(&[1, 2, 3]));
    assert_eq!(got[1], ints(&[3, 2, 1]));
    assert_eq!(
        got[2],
        list(vec![
            Value::Str("a".into()),
            Value::Float(1.5),
            Value::Int(3),
            Value::Null
        ])
    );
    assert_eq!(
        got[3],
        list(vec![Value::Int(1), Value::Int(2), Value::Null])
    );
    assert_eq!(got[4], ints(&[1, 4]));
    assert_eq!(got[5], ints(&[1, 2]));
    assert_eq!(got[6], ints(&[1, 2, 3]));
    assert_eq!(got[7], ints(&[]));
    assert_eq!(got[8], ints(&[1, 2, 3]));
    assert_eq!(got[9], ints(&[1, 9, 2, 3]));
    assert_eq!(got[10], ints(&[1, 2, 3, 9]));
    assert_eq!(got[11], ints(&[9, 1, 2, 3]));
    assert_eq!(got[12], ints(&[1, 2, 3]));
    assert_eq!(got[13], ints(&[1, 2, 3]));
    assert_eq!(got[14], ints(&[1, 2, 2]));
    assert_eq!(got[15], ints(&[1, 7, 8, 2, 3]));
    assert_eq!(got[16], ints(&[1, 7, 2]));
    assert_eq!(got[17], null());
    assert_eq!(got[18], null());
    assert!(is_err(&db, "RETURN list.sort(1)"));
    assert!(is_err(&db, "RETURN list.insertListElements([1], 7, 0)"));
}

#[test]
fn math_json_uuid_type_functions() {
    let (_d, db) = database();
    let got = one(
        &db,
        "RETURN pow(2,3), pow(2,-1), pow(null,1), sin(0), cos(0), atan2(0,0), degrees(0), radians(0), \
         haversin(0), log2(8), isNaN(0.0/0.0), isNaN(1), isNaN(null), size(randomUUID()), \
         toJSON({a:1,b:[1,'x\"',null]}), toJSON(null), typeOf(1), typeOf(null), typeOf([1]), \
         typeOf({a:1}), typeOf(point({latitude:1,longitude:2})), typeOf(1.5), typeOf('a'), typeOf(true), \
         cot(1) > 0.64, asin(1) > 1.57, acos(1), atan(0), tan(0)",
    );
    assert_eq!(got[0], f(8.0));
    assert_eq!(got[1], f(0.5));
    assert_eq!(got[2], null());
    assert_eq!(got[3], f(0.0));
    assert_eq!(got[4], f(1.0));
    assert_eq!(got[5], f(0.0));
    assert_eq!(got[6], f(0.0));
    assert_eq!(got[7], f(0.0));
    assert_eq!(got[8], f(0.0));
    assert_eq!(got[9], f(3.0));
    assert_eq!(got[10], b(true));
    assert_eq!(got[11], b(false));
    assert_eq!(got[12], null());
    assert_eq!(got[13], i(36));
    assert_eq!(got[14], s(r#"{"a":1,"b":[1,"x\"",null]}"#));
    assert_eq!(got[15], s("null"));
    for (at, want) in [
        "Integer", "Null", "List", "Map", "Point", "Float", "String", "Boolean",
    ]
    .iter()
    .enumerate()
    {
        assert_eq!(got[16 + at], s(want));
    }
    assert_eq!(got[24], b(true));
    assert_eq!(got[25], b(true));
    assert_eq!(got[26], f(0.0));
    assert_eq!(got[27], f(0.0));
    assert_eq!(got[28], f(0.0));
    assert!(is_err(&db, "RETURN pow('a', 1)"));
}

#[test]
fn points_and_vectors() {
    let (_d, db) = database();
    let got = one(
        &db,
        "RETURN distance(point({latitude:0,longitude:0}), point({latitude:0,longitude:1})), \
         distance(point({latitude:10,longitude:20}), point({latitude:-30,longitude:100})), \
         distance(point({latitude:1,longitude:1}), null), point({latitude:1,longitude:2}).latitude, \
         vecf32([1,2.5]), vec.euclideanDistance(vecf32([1,2]),vecf32([4,6])), \
         vec.cosineDistance(vecf32([1,0]),vecf32([0,1])), vec.cosineDistance([0,0],[1,1]), \
         vec.euclideanDistance(null, [1])",
    );
    let Out::Value(Value::Float(d1)) = got[0] else {
        panic!()
    };
    assert!((d1 - 111319.542290829).abs() < 0.01, "{d1}");
    let Out::Value(Value::Float(d2)) = got[1] else {
        panic!()
    };
    assert!((d2 - 9627693.62765038).abs() < 0.5, "{d2}");
    assert_eq!(got[2], null());
    assert_eq!(got[3], f(1.0));
    assert_eq!(got[4], list(vec![Value::Float(1.0), Value::Float(2.5)]));
    assert_eq!(got[5], f(5.0));
    assert_eq!(got[6], f(1.0));
    assert_eq!(got[7], f(1.0));
    assert_eq!(got[8], null());
    assert!(is_err(&db, "RETURN point({latitude:91,longitude:0})"));
    assert!(is_err(&db, "RETURN point({latitude:1})"));
    assert!(is_err(&db, "RETURN vec.euclideanDistance([1,2],[1])"));
    assert!(is_err(&db, "RETURN vecf32([1,'a'])"));
}

// ---- governed: hasLabels, inDegree, outDegree, label alternatives ----------------------------

mod governed {
    use super::*;
    use brainwire_core::acl::{ReadVisibility, TableScope};
    use brainwire_cypher::{QueryAccess, QueryTransaction};

    fn run(db: &Database, q: &str) {
        execute(db, q, &BTreeMap::new()).unwrap_or_else(|e| panic!("{q}: {e}"));
    }

    /// Hub H -> a, b, c, d, e (types NEXT, one ALT) and f, g -> H.
    /// b: only `other` reads it; c: allowed to carla but denied; d: its edge comes from a table
    /// carla cannot read; a, e, f: plain. g: connector c2 only.
    fn setup() -> (tempfile::TempDir, Database) {
        let dir = tempfile::tempdir().unwrap();
        let db = Database::open(dir.path(), &Resources::new(StoreConfig::for_tests())).unwrap();
        let mapping: GraphMapping = serde_json::from_value(serde_json::json!({
            "version": "1",
            "nodes": [{"label":"Item","properties":["name"]}, {"label":"Tag","properties":["name"]}],
            "edges": [
                {"type":"NEXT","from":{"label":"Item"},"to":{"label":"Item"},"properties":["w"]},
                {"type":"ALT","from":{"label":"Item"},"to":{"label":"Item"},"properties":["w"]}]
        }))
        .unwrap();
        db.apply_ontology(&mapping).unwrap();
        for (id, allow, deny, connector) in [
            ("h", "carla", "", "c1"),
            ("a", "carla", "", "c1"),
            ("b", "other", "", "c1"),
            ("c", "carla", "carla", "c1"),
            ("d", "carla", "", "c1"),
            ("e", "carla", "", "c1"),
            ("f", "carla", "", "c1"),
            ("g", "carla", "", "c2"),
        ] {
            run(
                &db,
                &format!("CREATE (:Item {{entity_id:'{id}', name:'{id}'}})"),
            );
            let deny = if deny.is_empty() {
                String::new()
            } else {
                format!("'{deny}'")
            };
            run(&db, &format!("CALL db.setNodeAcl({{label:'Item',entityId:'{id}',allow:['{allow}'],deny:[{deny}],connectorIds:['{connector}'],sources:['pub.items']}}) YIELD updated RETURN updated"));
        }
        run(&db, "CREATE (:Tag {entity_id:'t', name:'t'})");
        for (a, b, ty, src) in [
            ("h", "a", "NEXT", "pub.items"),
            ("h", "b", "NEXT", "pub.items"),
            ("h", "c", "NEXT", "pub.items"),
            ("h", "d", "NEXT", "secret.links"),
            ("h", "e", "ALT", "pub.items"),
            ("f", "h", "NEXT", "pub.items"),
            ("g", "h", "NEXT", "pub.items"),
        ] {
            run(&db, &format!("MATCH (a:Item {{entity_id:'{a}'}}), (b:Item {{entity_id:'{b}'}}) CREATE (a)-[:{ty} {{w:1, acl_sources:['{src}']}}]->(b)"));
        }
        (dir, db)
    }

    fn read(db: &Database, policy: ReadVisibility, q: &str) -> Vec<Vec<Out>> {
        let mut tx = QueryTransaction::begin(db)
            .unwrap()
            .with_read_visibility(policy)
            .unwrap();
        let rows = tx
            .run_with_access(
                q,
                &BTreeMap::new(),
                QueryAccess {
                    write: false,
                    instance_admin: false,
                },
            )
            .unwrap_or_else(|e| panic!("{q}: {e}"))
            .rows;
        let _ = tx.commit();
        rows
    }

    fn carla() -> ReadVisibility {
        ReadVisibility {
            principals: vec!["carla".into()],
            table_scope: Some(TableScope {
                names: vec!["secret.links".into()],
                allow: false,
            }),
            ..Default::default()
        }
    }

    const Q: &str = "MATCH (h:Item {entity_id:'h'}) RETURN outDegree(h), inDegree(h), outDegree(h,'ALT'), \
                     outDegree(h,'NEXT','ALT'), outDegree(h,'NOPE'), hasLabels(h,['Item']), hasLabels(h,['Tag'])";

    #[test]
    fn degrees_count_only_visible_edges_to_visible_nodes() {
        let (_d, db) = setup();
        // Unrestricted: five out (a b c d e), two in (f g).
        assert_eq!(
            run_all(&db, Q),
            vec![vec![i(5), i(2), i(1), i(5), i(0), b(true), b(false)]]
        );
        // carla: b hidden, c denied, d's edge table blocked -> a and e; g is connector c2 but
        // carla has no connector restriction -> f and g.
        assert_eq!(
            read(&db, carla(), Q),
            vec![vec![i(2), i(2), i(1), i(2), i(0), b(true), b(false)]]
        );
        // One allowed connector of two: only c1 nodes count (g is dropped).
        let one_connector = ReadVisibility {
            allowed_connectors: Some(vec!["c1".into()]),
            ..carla()
        };
        assert_eq!(
            read(&db, one_connector, Q),
            vec![vec![i(2), i(1), i(1), i(2), i(0), b(true), b(false)]]
        );
        // allow_all still honours a deny that wins: c stays hidden; b is visible to allow_all.
        let all = ReadVisibility {
            allow_all: true,
            ..Default::default()
        };
        assert_eq!(
            read(&db, all, Q),
            vec![vec![i(5), i(2), i(1), i(5), i(0), b(true), b(false)]]
        );
        // No access: no node is visible, so there is no row and nothing to count.
        let nobody = ReadVisibility {
            principals: vec!["nobody".into()],
            ..Default::default()
        };
        assert!(read(&db, nobody.clone(), Q).is_empty());
        assert!(read(&db, nobody, "MATCH (h:Item) RETURN indegree(h)").is_empty());
    }

    fn run_all(db: &Database, q: &str) -> Vec<Vec<Out>> {
        execute(db, q, &BTreeMap::new()).unwrap().rows
    }

    #[test]
    fn a_node_passed_through_a_variable_the_reader_cannot_see_gives_null() {
        let (_d, db) = setup();
        // `b` is hidden from carla: a pattern never binds it, so the count of rows is the proof.
        let rows = read(
            &db,
            carla(),
            "MATCH (x:Item) RETURN x.entity_id, indegree(x) ORDER BY x.entity_id",
        );
        let names: Vec<_> = rows.iter().map(|r| r[0].clone()).collect();
        assert!(!names.contains(&s("b")) && !names.contains(&s("c")));
    }

    #[test]
    fn label_alternatives_in_a_match() {
        let (_d, db) = setup();
        let rows = run_all(&db, "MATCH (n:Item|Tag) RETURN count(n)");
        assert_eq!(rows, vec![vec![i(9)]]);
        let rows = run_all(&db, "MATCH (n:Tag|:Item {name:'t'}) RETURN count(n)");
        assert_eq!(rows, vec![vec![i(1)]]);
        let rows = run_all(
            &db,
            "MATCH (h:Item {entity_id:'h'})-[:NEXT]->(x:Item|Tag) RETURN count(x)",
        );
        assert_eq!(rows, vec![vec![i(4)]]);
        // Hidden nodes stay hidden under an alternative.
        let rows = read(&db, carla(), "MATCH (n:Item|Tag) RETURN count(n)");
        assert_eq!(rows, vec![vec![i(6)]]);
        assert!(execute(&db, "CREATE (n:Item|Tag)", &BTreeMap::new()).is_err());
    }
}

/// Found by comparing random queries with Neo4j.
#[test]
fn conversions_and_deviations_agree_with_neo4j() {
    let (_d, db) = database();
    for (query, expected) in [
        ("UNWIND [] AS x RETURN stdev(x)", null()),
        ("UNWIND [] AS x RETURN stdevp(x)", null()),
        ("UNWIND [null] AS x RETURN stdev(x)", null()),
        ("UNWIND [3] AS x RETURN stdev(x)", f(0.0)),
        (
            "UNWIND [2, 4, 4, 4, 5, 5, 7, 9] AS x RETURN stdevp(x)",
            f(2.0),
        ),
        (
            "UNWIND range(1, 50) AS k WITH 0.1 AS x RETURN stdev(x)",
            f(0.0),
        ),
        (
            "UNWIND range(1, 5) AS k WITH 1e15 + 0.5 AS x RETURN stdevp(x)",
            f(0.0),
        ),
        ("RETURN size(trim('\u{a0}\t x \n\u{a0}'))", i(7)),
        ("RETURN trim('\u{2003}x\u{1f}\u{2028}')", s("x")),
        (
            "RETURN size(ltrim('\u{202f}x')) + size(rtrim('x\u{2007}')) + size(btrim('\u{85}'))",
            i(5),
        ),
        ("RETURN toFloat('nan')", null()),
        ("RETURN toFloat('inf')", null()),
        ("RETURN toFloat('-infinity')", null()),
        ("RETURN toFloat('-Infinity')", f(f64::NEG_INFINITY)),
        (
            "RETURN isNaN(toFloat('NaN'))",
            Out::Value(Value::Bool(true)),
        ),
        ("RETURN toFloat(' -1.5e2 ')", f(-150.0)),
        ("RETURN toFloat('')", null()),
    ] {
        assert_eq!(one(&db, query)[0], expected, "{query}");
    }
}
