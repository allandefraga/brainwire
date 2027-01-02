use std::collections::BTreeMap;

use brainwire_core::value::Value;
use brainwire_virtual::mapping::VirtualMapping;
use brainwire_virtual::translate::{
    translate, ColumnTypes, OutputColumn, ScalarKind, TranslateError, TranslateOptions, Translation,
};

const MAPPING: &str = r#"{
  "version": "1",
  "source": {"kind": "duckdb", "path": "/data/shop.duckdb"},
  "nodes": [
    {"label": "Customer", "table": "customers", "key": ["customer_id"],
     "properties": {"name": "name", "segment": "segment"}},
    {"label": "Product", "table": "products", "key": ["sku"],
     "properties": {"name": "name"}},
    {"label": "Region", "table": "regions", "key": ["country", "code"],
     "properties": {"title": "title"}}
  ],
  "edges": [
    {"type": "BOUGHT", "table": "order_lines", "key": ["line_id"],
     "source": {"label": "Customer", "columns": ["customer_id"]},
     "target": {"label": "Product", "columns": ["sku"]},
     "properties": {"quantity": "quantity"}},
    {"type": "KNOWS", "table": "referrals", "key": ["referral_id"],
     "source": {"label": "Customer", "columns": ["customer_id"]},
     "target": {"label": "Customer", "columns": ["friend_id"]},
     "properties": {"since": "since"}}
  ]
}"#;

fn types() -> ColumnTypes {
    use ScalarKind::{Integer, StringList};
    const S: ScalarKind = ScalarKind::String;
    let t = |cols: &[(&str, ScalarKind)]| -> BTreeMap<String, ScalarKind> {
        cols.iter().map(|(c, k)| (c.to_string(), *k)).collect()
    };
    BTreeMap::from([
        (
            "customers".into(),
            t(&[("customer_id", Integer), ("name", S), ("segment", S)]),
        ),
        ("products".into(), t(&[("sku", S), ("name", S)])),
        (
            "regions".into(),
            t(&[
                ("country", S),
                ("code", Integer),
                ("title", S),
                ("acl_allow", StringList),
                ("acl_deny", StringList),
            ]),
        ),
        (
            "referrals".into(),
            t(&[
                ("referral_id", Integer),
                ("customer_id", Integer),
                ("friend_id", Integer),
                ("since", Integer),
            ]),
        ),
        (
            "order_lines".into(),
            t(&[
                ("line_id", Integer),
                ("customer_id", Integer),
                ("sku", S),
                ("quantity", Integer),
            ]),
        ),
    ])
}

fn run(q: &str, params: &[(&str, Value)]) -> Result<Translation, TranslateError> {
    let mapping = VirtualMapping::from_json(MAPPING).unwrap();
    let params: BTreeMap<String, Value> = params
        .iter()
        .map(|(k, v)| (k.to_string(), v.clone()))
        .collect();
    let opts = TranslateOptions {
        visibility_filter: false,
        snapshot: None,
        column_types: types(),
        temporal: BTreeMap::new(),
        cache: None,
        ..Default::default()
    };
    translate(
        &brainwire_cypher::parse(q).unwrap(),
        &mapping,
        &params,
        &opts,
    )
}

fn ok(q: &str, params: &[(&str, Value)]) -> Translation {
    run(q, params).unwrap()
}

fn refused(q: &str) -> &'static str {
    match run(q, &[]) {
        Err(TranslateError::Unsupported { construct }) => construct,
        other => panic!(
            "expected Unsupported for {q}, got {:?}",
            other.map(|t| t.sql)
        ),
    }
}

#[test]
fn one_hop_sql_is_stable() {
    let t = ok(
        "MATCH (c:Customer {customer_id:$id})-[b:BOUGHT]->(p:Product) RETURN c, b, p.name",
        &[("id", Value::Int(7))],
    );
    assert_eq!(
        t.sql,
        "SELECT \"n0\".\"customer_id\" AS \"c0\", \"n0\".\"name\" AS \"c1\", \"n0\".\"segment\" AS \"c2\", \"n0\".\"customer_id\" AS \"c3\", \
\"r1\".\"line_id\" AS \"c4\", \"r1\".\"customer_id\" AS \"c5\", \"r1\".\"sku\" AS \"c6\", \"r1\".\"quantity\" AS \"c7\", \"r1\".\"line_id\" AS \"c8\", \
\"n2\".\"name\" AS \"c9\" \
FROM \"customers\" AS \"n0\" \
JOIN \"order_lines\" AS \"r1\" ON (\"r1\".\"customer_id\" = \"n0\".\"customer_id\") \
JOIN \"products\" AS \"n2\" ON (\"n2\".\"sku\" = \"r1\".\"sku\") \
WHERE ((((\"n0\".\"customer_id\" IS NOT NULL) AND (\"n0\".\"customer_id\" = $1)) AND (\"r1\".\"line_id\" IS NOT NULL)) AND (\"n2\".\"sku\" IS NOT NULL))"
    );
    assert_eq!(t.binds, vec![Value::Int(7)]);
    assert_eq!(
        t.columns,
        vec![
            OutputColumn::Node {
                name: "c".into(),
                label: "Customer".into(),
                key_width: 1,
                props: vec!["name".into(), "segment".into(), "customer_id".into()],
                acl: false
            },
            OutputColumn::Rel {
                name: "b".into(),
                rel_type: "BOUGHT".into(),
                key_width: 1,
                props: vec!["quantity".into(), "line_id".into()],
                source_label: "Customer".into(),
                target_label: "Product".into()
            },
            OutputColumn::Scalar {
                name: "p.name".into()
            },
        ]
    );
}

#[test]
fn incoming_hop_swaps_endpoints() {
    let t = ok(
        "MATCH (p:Product)<-[:BOUGHT]-(c:Customer) RETURN c.name",
        &[],
    );
    assert!(
        t.sql.contains("ON (\"r1\".\"sku\" = \"n0\".\"sku\")"),
        "{}",
        t.sql
    );
    assert!(
        t.sql
            .contains("ON (\"n2\".\"customer_id\" = \"r1\".\"customer_id\")"),
        "{}",
        t.sql
    );
}

#[test]
fn same_type_relationships_are_distinct() {
    let t = ok(
        "MATCH (a:Customer)-[:BOUGHT]->(p:Product)<-[:BOUGHT]-(b:Customer) RETURN a.name",
        &[],
    );
    assert!(
        t.sql.contains("(\"r3\".\"line_id\" <> \"r1\".\"line_id\")"),
        "{}",
        t.sql
    );
}

#[test]
fn string_param_against_integer_column_is_false() {
    let t = ok(
        "MATCH (c:Customer) WHERE c.customer_id = $x RETURN c.name",
        &[("x", Value::Str("7".into()))],
    );
    assert!(t.sql.contains("FALSE"), "{}", t.sql);
    assert!(!t.sql.contains("CAST"), "{}", t.sql);
    assert!(t.binds.is_empty(), "unused value must not be bound");
}

#[test]
fn ordering_across_types_is_null() {
    let t = ok(
        "MATCH (c:Customer) WHERE c.customer_id < $x RETURN c.name",
        &[("x", Value::Str("7".into()))],
    );
    assert!(
        t.sql.contains("AND NULL)") || t.sql.contains("(NULL)"),
        "{}",
        t.sql
    );
}

#[test]
fn numbers_compare_numerically() {
    let t = ok(
        "MATCH (c:Customer) WHERE c.customer_id = 1.5 RETURN c.name",
        &[],
    );
    assert!(!t.sql.contains("FALSE"), "{}", t.sql);
}

#[test]
fn entity_id_anchor_uses_canonical_key() {
    let t = ok(
        "MATCH (c:Customer {entity_id:$k}) RETURN c.name",
        &[("k", Value::Str("7".into()))],
    );
    assert!(
        t.sql
            .contains("(CAST(\"n0\".\"customer_id\" AS VARCHAR) = $1)"),
        "{}",
        t.sql
    );
    let t = ok(
        "MATCH (r:Region) WHERE r.entity_id = $k RETURN r.title",
        &[("k", Value::Str("[\"br\",1]".into()))],
    );
    assert!(
        t.sql
            .contains("CAST(json_array(\"n0\".\"country\", \"n0\".\"code\") AS VARCHAR)"),
        "{}",
        t.sql
    );
}

#[test]
fn composite_key_and_acl_columns_are_projected() {
    let t = ok("MATCH (r:Region) RETURN r", &[]);
    assert!(!t.sql.contains("acl_allow"), "{}", t.sql);
    match &t.columns[0] {
        OutputColumn::Node { key_width, acl, .. } => assert_eq!((*key_width, *acl), (2, false)),
        c => panic!("{c:?}"),
    }
}

#[test]
fn literals_are_bound_not_inlined() {
    let t = ok(
        "MATCH (c:Customer) WHERE c.name = 'x' AND c.segment IN ['a','b'] RETURN labels(c) LIMIT 5",
        &[],
    );
    assert!(!t.sql.contains("'x'"), "{}", t.sql);
    assert!(!t.sql.contains("'a'"), "{}", t.sql);
    assert!(t.binds.contains(&Value::Str("x".into())));
    assert!(t.binds.contains(&Value::Int(5)));
    assert!(t.binds.contains(&Value::Str("Customer".into())));
    assert!(t.sql.contains("list_value("), "{}", t.sql);
    assert!(!t.binds.iter().any(|b| matches!(b, Value::List(_))));
}

#[test]
fn missing_parameter_is_semantic() {
    match run("MATCH (c:Customer {customer_id:$id}) RETURN c", &[]) {
        Err(TranslateError::MissingParameter(p)) => assert_eq!(p, "id"),
        other => panic!("{:?}", other.map(|t| t.sql)),
    }
}

#[test]
fn undeclared_property_reads_null() {
    let t = ok("MATCH (c:Customer) RETURN c.nope", &[]);
    assert!(t.sql.contains("NULL AS \"c0\""), "{}", t.sql);
}

#[test]
fn skip_limit_order_distinct() {
    let t = ok(
        "MATCH (c:Customer) RETURN DISTINCT c.name AS n ORDER BY n DESC SKIP $s LIMIT 3",
        &[("s", Value::Int(2))],
    );
    assert!(t.sql.contains("SELECT DISTINCT"), "{}", t.sql);
    assert!(
        t.sql
            .contains("ORDER BY \"c0\" DESC NULLS FIRST LIMIT $2 OFFSET $1")
            || t.sql.contains("LIMIT $"),
        "{}",
        t.sql
    );
    match run("MATCH (c:Customer) RETURN c LIMIT -1", &[]) {
        Err(TranslateError::Semantic(_)) => {}
        other => panic!("{:?}", other.map(|t| t.sql)),
    }
}

#[test]
fn functions_translate() {
    let t = ok(
        "MATCH (c:Customer) RETURN toLower(c.name), toUpper(c.name), trim(c.name), ltrim(c.name), rtrim(c.name), replace(c.name, 'a', 'b'), size(c.name), \
         coalesce(c.segment, 'none'), abs(c.customer_id), toString(c.customer_id), \
         toInteger(c.segment), toFloat(c.customer_id), elementId(c)",
        &[],
    );
    drop(t);
}

/// `CYPHER strict=true` changes no SQL: a float in `range()` is refused with and without it.
#[test]
fn strict_translates_to_the_same_sql() {
    let q = "MATCH (o:Order) RETURN size(range($a, size(o.status))) AS n";
    let a = [("a", Value::Int(1))];
    let strict = ok(&format!("CYPHER strict=true {q}"), &a);
    assert_eq!(strict.sql, ok(q, &a).sql);
    refused("CYPHER strict=true MATCH (o:Order) RETURN range(0, 2.0)");
}

#[test]
fn string_functions_refuse_a_non_string_argument_like_the_stored_engine() {
    // The stored engine raises a semantic (client) error: "trim does not accept Integer".
    for q in [
        "MATCH (c:Customer) RETURN trim(c.customer_id)",
        "MATCH (c:Customer) RETURN ltrim(5)",
        "MATCH (c:Customer) RETURN rtrim(true)",
        "MATCH (c:Customer) RETURN toLower(c.customer_id)",
        "MATCH (c:Customer) RETURN toUpper(1.5)",
        "MATCH (c:Customer) RETURN replace(c.name, 1, 'x')",
        "MATCH (c:Customer) RETURN replace(c.name, 'a', c.customer_id)",
        "MATCH (c:Customer) RETURN replace(7, 'a', 'b')",
    ] {
        match run(q, &[]) {
            Err(TranslateError::Semantic(m)) => assert!(m.contains("does not accept"), "{q}: {m}"),
            other => panic!("{q}: {:?}", other.map(|t| t.sql)),
        }
    }
    match run(
        "MATCH (c:Customer) RETURN trim($x)",
        &[("x", Value::Int(3))],
    ) {
        Err(TranslateError::Semantic(_)) => {}
        other => panic!("{:?}", other.map(|t| t.sql)),
    }
    ok(
        "MATCH (c:Customer) RETURN trim(c.name), replace(c.name, 'a', 'b'), trim(null)",
        &[],
    );
}

#[test]
fn refuses_variable_length_relationship() {
    assert_eq!(
        refused("MATCH (a:Customer)-[:BOUGHT*1..2]->(b:Product) RETURN a"),
        "variable-length relationship"
    );
}
#[test]
fn refuses_path_variable() {
    assert_eq!(
        refused("MATCH p=(a:Customer)-[:BOUGHT]->(b:Product) RETURN a"),
        "path variable"
    );
}
#[test]
fn unknown_labels_and_types_match_nothing_like_a_stored_graph() {
    // An unknown alternative is skipped; the known one still matches.
    let t = ok(
        "MATCH (a:Customer)-[r:BOUGHT|VIEWED]->(b:Product) RETURN r",
        &[],
    );
    assert!(matches!(&t.columns[0], OutputColumn::Rel { rel_type, .. } if rel_type == "BOUGHT"));
    assert!(!t.sql.contains("FALSE"), "{}", t.sql);
    for q in [
        "MATCH (a)-[:VIEWED]->(b) RETURN count(*) AS c",
        "MATCH (a:Customer)-[r:VIEWED|LIKED]->(b) RETURN r",
        "MATCH (n:Nope) RETURN n",
        "MATCH (a:Customer)-[r:BOUGHT]->(b:Nope) RETURN count(r) AS c",
        "MATCH (a:Customer) OPTIONAL MATCH (a)-[r:VIEWED]->(b) RETURN a.name, r",
    ] {
        let t = ok(q, &[]);
        assert!(t.sql.contains("FALSE"), "{q}: {}", t.sql);
    }
}
#[test]
fn refuses_multiple_labels() {
    assert_eq!(
        refused("MATCH (a:Customer:Product) RETURN a"),
        "multiple labels"
    );
}
#[test]
fn unwind_is_an_unnest_over_the_block() {
    let t = ok("UNWIND [1,2] AS x RETURN x", &[]);
    assert!(t.sql.contains("unnest(list_value($1, $2))"), "{}", t.sql);
    assert_eq!(
        refused("MATCH (a:Customer) UNWIND [a.name, 1] AS x RETURN x"),
        "list of values of different types"
    );
}
#[test]
fn refuses_exists() {
    assert_eq!(
        refused("MATCH (a:Customer) WHERE exists((a)-[:BOUGHT]->()) RETURN a"),
        "EXISTS"
    );
}
#[test]
fn list_comprehension_is_a_lambda() {
    let t = ok(
        "MATCH (a:Customer) RETURN [x IN [1,2] WHERE x > 1 | x * 2] AS l",
        &[],
    );
    assert!(t.sql.contains("list_transform(list_filter("), "{}", t.sql);
    assert!(t.sql.contains("(lambda \"bw:x"), "{}", t.sql);
}
#[test]
fn refuses_reduce() {
    assert_eq!(
        refused("MATCH (a:Customer) RETURN reduce(s = 0, x IN [1,2] | s + x)"),
        "reduce"
    );
}
#[test]
fn quantifier_counts_true_and_null_predicates() {
    let t = ok(
        "MATCH (a:Customer) WHERE all(x IN [1,2] WHERE x > 0) RETURN a",
        &[],
    );
    assert!(t.sql.contains("len(list_filter("), "{}", t.sql);
    assert_eq!(
        refused("MATCH (a:Customer) WITH [a.name, 1] AS l WHERE any(x IN l WHERE x = 1) RETURN a"),
        "list of values of different types"
    );
}
#[test]
fn map_projection_is_a_struct_of_encoded_keys() {
    let t = ok("MATCH (a:Customer) RETURN a {.name, Name: 1}", &[]);
    // `name` and `Name` stay apart: DuckDB field names ignore case.
    assert!(
        t.sql
            .contains("struct_pack(\"m6e616d65\" := \"n0\".\"name\", \"m4e616d65\" := $1)"),
        "{}",
        t.sql
    );
    assert_eq!(
        refused("MATCH (a:Customer) WITH a.name AS n RETURN n {.x}"),
        "map projection of a value"
    );
}
#[test]
fn refuses_regular_expression() {
    assert_eq!(
        refused("MATCH (a:Customer) WHERE a.name =~ 'x.*' RETURN a"),
        "regular expression"
    );
}
#[test]
fn index_counts_from_zero_and_refuses_an_expression_into_mixed_items() {
    let t = ok("MATCH (a:Customer) RETURN [1,2][a.customer_id]", &[]);
    assert!(t.sql.contains("list_extract("), "{}", t.sql);
    let t = ok("MATCH (a:Customer) RETURN [a.name, 1][1]", &[]);
    assert!(t.sql.contains("struct_extract("), "{}", t.sql);
    assert_eq!(
        refused("MATCH (a:Customer) RETURN [a.name, 1][a.customer_id]"),
        "index or slice"
    );
}

#[test]
fn lists_and_maps_refuse_comparison_and_ordering() {
    assert_eq!(
        refused("MATCH (a:Customer) WHERE [a.name] = ['x'] RETURN a"),
        "comparison of lists or maps"
    );
    assert_eq!(
        refused("MATCH (a:Customer) RETURN collect(a.name) AS l ORDER BY l"),
        "ordering of lists or maps"
    );
    assert_eq!(
        refused("MATCH (a:Customer) RETURN [1] + [1.5] AS l"),
        "list or map arithmetic"
    );
}
#[test]
fn refuses_id_function() {
    assert_eq!(refused("MATCH (a:Customer) RETURN id(a)"), "id()");
}
#[test]
fn refuses_call() {
    assert_eq!(refused("CALL db.labels()"), "CALL");
}
#[test]
fn refuses_write_clause() {
    assert_eq!(refused("CREATE (a:Customer)"), "write clause");
    assert_eq!(
        refused("MATCH (a:Customer) DETACH DELETE a"),
        "write clause"
    );
}
#[test]
fn refuses_unknown_function() {
    assert_eq!(
        refused("MATCH (a:Customer) RETURN exp(a.customer_id)"),
        "function exp"
    );
}
#[test]
fn refuses_times_and_zoned_datetimes_as_it_refuses_every_temporal_function() {
    for (call, construct) in [
        ("time('10:00+01:00')", "function time"),
        ("time.transaction('-03:00')", "function time.transaction"),
        (
            "datetime('2026-01-10T10:00:00[America/Sao_Paulo]')",
            "function datetime",
        ),
        (
            "date.transaction('America/Sao_Paulo')",
            "function date.transaction",
        ),
    ] {
        assert_eq!(
            refused(&format!("MATCH (a:Customer) RETURN {call}")),
            construct
        );
    }
}
#[test]
fn refuses_unsupported_aggregate_functions() {
    assert_eq!(
        refused("MATCH (a:Customer) RETURN percentileCont(a.customer_id, 0.5)"),
        "aggregate function"
    );
}

#[test]
fn element_id_is_the_bolt_element_id() {
    let t = ok(
        "MATCH (c:Customer)-[b:BOUGHT]->(p:Product) RETURN elementId(c), elementId(b)",
        &[],
    );
    assert!(
        t.sql
            .contains("($1 || CAST(\"n0\".\"customer_id\" AS VARCHAR)) AS \"c0\""),
        "{}",
        t.sql
    );
    assert!(
        t.sql
            .contains("($2 || CAST(\"r1\".\"line_id\" AS VARCHAR)) AS \"c1\""),
        "{}",
        t.sql
    );
    assert_eq!(
        t.binds,
        vec![
            Value::Str("v:Customer:".into()),
            Value::Str("v:BOUGHT:".into())
        ]
    );
}

fn semantic(q: &str) -> String {
    match run(q, &[]) {
        Err(TranslateError::Semantic(m)) => m,
        other => panic!("expected Semantic for {q}, got {:?}", other.map(|t| t.sql)),
    }
}

#[test]
fn with_aggregate_then_filter() {
    let t = ok(
        "MATCH (c:Customer)-[b:BOUGHT]->(p:Product) WITH c.name AS who, count(p) AS n WHERE n > 1 RETURN who, n",
        &[],
    );
    assert!(t.sql.starts_with("WITH \"bw:s"), "{}", t.sql);
    assert!(t.sql.contains("GROUP BY"), "{}", t.sql);
    assert!(t.sql.contains("count("), "{}", t.sql);
    assert!(t.sql.contains("WHERE (\"w"), "{}", t.sql);
    assert_eq!(
        t.columns,
        vec![
            OutputColumn::Scalar { name: "who".into() },
            OutputColumn::Scalar { name: "n".into() }
        ]
    );
}

#[test]
fn node_grouping_carries_properties() {
    let t = ok(
        "MATCH (c:Customer)-[b:BOUGHT]->(p:Product) WITH c, count(*) AS n RETURN c, n",
        &[],
    );
    assert!(t.sql.contains("any_value("), "{}", t.sql);
    assert!(
        t.sql.contains("GROUP BY \"n0\".\"customer_id\""),
        "{}",
        t.sql
    );
    assert!(
        matches!(&t.columns[0], OutputColumn::Node { label, props, .. }
            if label == "Customer" && props == &["name", "segment", "customer_id"]),
        "{:?}",
        t.columns
    );
}

#[test]
fn carried_node_can_be_matched_again() {
    let t = ok(
        "MATCH (c:Customer) WITH c MATCH (c)-[b:BOUGHT]->(p:Product) RETURN c.name, p.name",
        &[],
    );
    assert!(
        t.sql.contains("\"r") && t.sql.contains("= \"w"),
        "{}",
        t.sql
    );
}

#[test]
fn with_star_and_count_distinct_node() {
    let t = ok(
        "MATCH (c:Customer)-[b:BOUGHT]->(p:Product) WITH * RETURN count(DISTINCT p) AS k, count(*) AS total",
        &[],
    );
    assert!(t.sql.contains("count(DISTINCT"), "{}", t.sql);
    assert_eq!(t.columns.len(), 2);
}

#[test]
fn sum_of_no_rows_is_zero() {
    let t = ok(
        "MATCH (c:Customer)-[b:BOUGHT]->(p:Product) RETURN sum(b.quantity) AS s, avg(b.quantity) AS a, min(b.quantity), max(b.quantity)",
        &[],
    );
    assert!(
        t.sql.contains("coalesce(CASE") && t.sql.contains("CAST(sum("),
        "{}",
        t.sql
    );
    assert!(t.sql.contains("avg("), "{}", t.sql);
    assert!(!t.sql.contains("GROUP BY"), "{}", t.sql);
}

#[test]
fn collect_skips_nulls() {
    let t = ok(
        "MATCH (c:Customer) RETURN collect(c.name) AS names, collect(DISTINCT c.segment) AS segs",
        &[],
    );
    assert!(
        t.sql
            .contains("list(\"n0\".\"name\") FILTER (WHERE (\"n0\".\"name\" IS NOT NULL))"),
        "{}",
        t.sql
    );
    assert!(t.sql.contains("list_value()"), "{}", t.sql);
    assert!(t.sql.contains("list(DISTINCT"), "{}", t.sql);
}

#[test]
fn optional_match_keeps_unmatched_rows() {
    let t = ok(
        "MATCH (c:Customer) OPTIONAL MATCH (c)-[b:BOUGHT]->(p:Product) WHERE b.quantity > 1 RETURN c.name, p.name",
        &[],
    );
    let at = t.sql.find("LEFT JOIN (").expect(&t.sql);
    let close = t.sql[at..].find(") AS \"o").expect(&t.sql) + at;
    assert!(t.sql[at..close].contains("\"quantity\" > $"), "{}", t.sql);
    assert!(t.sql[close..].contains(" ON (\"o"), "{}", t.sql);
}

#[test]
fn optional_match_as_first_clause_uses_a_one_row_source() {
    let t = ok(
        "OPTIONAL MATCH (c:Customer {customer_id: 1}) RETURN c.name",
        &[],
    );
    assert!(
        t.sql.contains("\"bw:dual\" AS (SELECT TRUE AS"),
        "{}",
        t.sql
    );
    assert!(t.sql.contains("LEFT JOIN ("), "{}", t.sql);
}

#[test]
fn optional_variable_stays_a_node_column() {
    let t = ok(
        "MATCH (c:Customer) OPTIONAL MATCH (c)-[b:BOUGHT]->(p:Product) RETURN c, p, b",
        &[],
    );
    assert!(matches!(&t.columns[1], OutputColumn::Node { label, .. } if label == "Product"));
    assert!(matches!(&t.columns[2], OutputColumn::Rel { .. }));
}

#[test]
fn union_requires_same_fields() {
    let m = semantic("MATCH (c:Customer) RETURN c.name UNION MATCH (p:Product) RETURN p.name");
    assert!(m.contains("UNION"), "{m}");
    let t = ok(
        "MATCH (c:Customer) RETURN c.name AS x UNION MATCH (p:Product) RETURN p.name AS x",
        &[],
    );
    assert!(t.sql.contains(") UNION ("), "{}", t.sql);
    let t = ok(
        "MATCH (c:Customer) RETURN c.name AS x UNION ALL MATCH (p:Product) RETURN p.name AS x",
        &[],
    );
    assert!(t.sql.contains(") UNION ALL ("), "{}", t.sql);
}

#[test]
fn union_branches_share_binds_and_ctes() {
    let t = ok(
        "MATCH (c:Customer {customer_id: 1}) WITH c.name AS x RETURN x UNION MATCH (c:Customer {customer_id: 2}) WITH c.name AS x RETURN x",
        &[],
    );
    assert_eq!(t.binds, vec![Value::Int(1), Value::Int(2)]);
    assert_eq!(t.sql.matches(" AS (SELECT").count(), 2, "{}", t.sql);
    assert!(
        t.sql.contains("\"bw:s1\"") && t.sql.contains("\"bw:s4\""),
        "{}",
        t.sql
    );
}

#[test]
fn case_both_forms() {
    let t = ok(
        "MATCH (c:Customer) RETURN CASE c.segment WHEN 'a' THEN 1 ELSE 0 END AS simple, CASE WHEN c.customer_id > 5 THEN 'big' END AS generic",
        &[],
    );
    assert_eq!(t.sql.matches("CASE WHEN").count(), 2, "{}", t.sql);
    assert_eq!(t.binds.len(), 5);
}

#[test]
fn aggregate_misuse_is_semantic() {
    assert!(semantic("MATCH (c:Customer) WHERE count(*) > 1 RETURN c.name").contains("aggregate"));
    assert!(semantic("MATCH (c:Customer) RETURN count(count(*))").contains("aggregate"));
}

const GOVERNED: &str = r#"{
  "version": "1", "governed": true,
  "source": {"kind": "duckdb", "path": "/data/shop.duckdb"},
  "nodes": [
    {"label": "Customer", "table": "customers", "key": ["customer_id"],
     "properties": {"name": "name"},
     "acl": {"allow": "acl_allow", "deny": "acl_deny", "source_table": "src", "document_id": "doc"}},
    {"label": "Product", "table": "products", "key": ["sku"],
     "properties": {"name": "name"}, "acl": {"allow": "acl_allow"}}
  ],
  "edges": [
    {"type": "BOUGHT", "table": "order_lines", "key": ["line_id"],
     "source": {"label": "Customer", "columns": ["customer_id"]},
     "target": {"label": "Product", "columns": ["sku"]}}
  ]
}"#;

fn gov(q: &str, filter: bool) -> Translation {
    let opts = TranslateOptions {
        visibility_filter: filter,
        snapshot: None,
        column_types: BTreeMap::new(),
        temporal: BTreeMap::new(),
        cache: None,
        ..Default::default()
    };
    translate(
        &brainwire_cypher::parse(q).unwrap(),
        &VirtualMapping::from_json(GOVERNED).unwrap(),
        &BTreeMap::new(),
        &opts,
    )
    .unwrap()
}

fn visible_calls(t: &Translation) -> usize {
    t.sql.matches("bw_visible(").count()
}

#[test]
fn governed_wraps_every_vertex_reference() {
    let t = gov(
        "MATCH (c:Customer)-[:BOUGHT]->(p:Product) OPTIONAL MATCH (c)-[:BOUGHT]->(q:Product) RETURN c.name, p.name, q.name",
        true,
    );
    // c, p, plus the OPTIONAL MATCH's re-scan of c and q.
    assert_eq!(visible_calls(&t), 4, "{}", t.sql);
    assert!(
        t.sql.contains(
            "bw_visible(\"acl_allow\", \"acl_deny\", NULL, \"src\", NULL, (\"doc\" IS NOT NULL))"
        ),
        "{}",
        t.sql
    );
    assert!(
        t.sql
            .contains("bw_visible(\"acl_allow\", NULL, NULL, NULL, NULL, FALSE)"),
        "{}",
        t.sql
    );
}

#[test]
fn count_is_after_visibility() {
    let t = gov("MATCH (c:Customer) RETURN count(c) AS n", true);
    assert!(t.sql.starts_with("WITH "), "{}", t.sql);
    assert!(t.sql.contains("WHERE bw_visible("), "{}", t.sql);
    let (cte, body) = t.sql.split_once(" SELECT count(").expect(&t.sql);
    assert!(cte.contains("bw_visible("), "{}", t.sql);
    assert!(
        !body.contains("\"customers\""),
        "body reads only the CTE: {}",
        t.sql
    );
}

#[test]
fn open_graph_has_no_filter() {
    let t = ok("MATCH (c:Customer)-[:BOUGHT]->(p:Product) RETURN c", &[]);
    assert_eq!(visible_calls(&t), 0);
    let t = gov("MATCH (c:Customer) RETURN c", false);
    assert_eq!(visible_calls(&t), 0);
    assert!(!t.sql.starts_with("WITH "), "{}", t.sql);
}

#[test]
fn ungoverned_graph_filters_every_vertex_for_a_restricted_reader() {
    // No ACL columns: each vertex reads as `bw_visible(NULL, …)`, which only an unrestricted
    // reader passes; no ACL columns are projected.
    let opts = TranslateOptions {
        visibility_filter: true,
        snapshot: None,
        column_types: types(),
        temporal: BTreeMap::new(),
        cache: None,
        ..Default::default()
    };
    let t = translate(
        &brainwire_cypher::parse("MATCH (c:Customer)-[:BOUGHT]->(p:Product) RETURN c, p.name")
            .unwrap(),
        &VirtualMapping::from_json(MAPPING).unwrap(),
        &BTreeMap::new(),
        &opts,
    )
    .unwrap();
    assert_eq!(visible_calls(&t), 2, "{}", t.sql);
    assert!(
        t.sql
            .contains("bw_visible(NULL, NULL, NULL, NULL, NULL, FALSE)"),
        "{}",
        t.sql
    );
    assert!(
        matches!(&t.columns[0], OutputColumn::Node { acl: false, .. }),
        "{:?}",
        t.columns
    );
}

#[test]
fn acl_columns_follow_props_only_when_filtering() {
    let n = |t: &Translation| match &t.columns[0] {
        OutputColumn::Node { acl, .. } => *acl,
        c => panic!("{c:?}"),
    };
    let on = gov("MATCH (c:Customer) RETURN c", true);
    let off = gov("MATCH (c:Customer) RETURN c", false);
    assert!(n(&on) && !n(&off));
    // key + name + customer_id-as-prop? key is a prop only when not declared: props = name, customer_id.
    assert_eq!(
        on.sql.matches(" AS \"c").count(),
        off.sql.matches(" AS \"c").count() + 6
    );
}

#[test]
fn anonymous_endpoint_is_filtered() {
    let t = gov(
        "MATCH (c:Customer)-[:BOUGHT]->() RETURN count(*) AS n",
        true,
    );
    assert_eq!(visible_calls(&t), 2, "{}", t.sql);
}

#[test]
fn optional_match_target_is_filtered() {
    let t = gov(
        "MATCH (c:Customer) OPTIONAL MATCH (c)-[:BOUGHT]->(p:Product) RETURN c.name, p.name",
        true,
    );
    assert_eq!(visible_calls(&t), 3, "{}", t.sql);
}

#[test]
fn carried_node_rematch_is_filtered() {
    let t = gov(
        "MATCH (c:Customer) WITH c MATCH (c)-[:BOUGHT]->(p:Product) RETURN c, p",
        true,
    );
    // c comes from the filtered CTE through the WITH; p is filtered where it is scanned.
    assert_eq!(visible_calls(&t), 2, "{}", t.sql);
    // The ACL columns ride through the WITH (positionally) for the recheck.
    assert!(t.sql.contains("\"n0\".\"acl_allow\" AS \"w"), "{}", t.sql);
}

#[test]
fn in_over_a_list_param_binds_scalars_only() {
    let list = |v: &[i64]| Value::List(v.iter().map(|i| Value::Int(*i)).collect());
    let t = ok(
        "MATCH (c:Customer) WHERE c.customer_id IN $ids RETURN c.name",
        &[("ids", list(&[1, 2]))],
    );
    assert!(t.sql.contains("IN ($"), "{}", t.sql);
    assert_eq!(t.binds, vec![Value::Int(1), Value::Int(2)]);
    let t = ok(
        "MATCH (c:Customer) WHERE c.customer_id IN $ids RETURN c.name",
        &[("ids", list(&[]))],
    );
    assert!(t.sql.contains("FALSE"), "{}", t.sql);
    assert!(t.binds.is_empty());
}

// ---- phase 1: labels() folding, label inference, undirected typed relationships --------------

#[test]
fn labels_of_a_known_label_folds_in_every_form() {
    let t = ok(
        "MATCH (c:Customer) RETURN labels(c)[0] AS a, labels(c)[-1] AS b, labels(c)[1] AS d, \
         labels(c)[-2] AS e, size(labels(c)) AS f, 'Customer' IN labels(c) AS g, \
         'Region' IN labels(c) AS h",
        &[],
    );
    assert_eq!(t.columns.len(), 7);
    // Every form is a constant: no list is built or indexed in SQL.
    assert!(
        !t.sql.contains("list_extract") && !t.sql.contains("[1]"),
        "{}",
        t.sql
    );
    assert!(t.binds.contains(&Value::Str("Customer".into())));
}

#[test]
fn labels_membership_expands_over_a_parameter_list() {
    let t = ok(
        "MATCH (c:Customer) WHERE NOT 'Region' IN labels(c) AND c.name IN $names RETURN c.name",
        &[("names", Value::List(vec![Value::Str("a".into())]))],
    );
    assert!(t.sql.contains("IN"), "{}", t.sql);
}

#[test]
fn labels_quantifiers_fold_over_the_one_element_list() {
    for q in [
        "any(l IN labels(c) WHERE l IN $types)",
        "all(l IN labels(c) WHERE l = 'Customer')",
        "none(l IN labels(c) WHERE l STARTS WITH 'R')",
        "single(l IN labels(c) WHERE l <> 'x')",
    ] {
        let t = ok(
            &format!("MATCH (c:Customer) WHERE {q} RETURN count(c) AS n"),
            &[("types", Value::List(vec![Value::Str("Customer".into())]))],
        );
        assert!(!t.sql.contains("unnest"), "{q}: {}", t.sql);
    }
}

#[test]
fn labels_fold_is_null_for_an_unmatched_optional_variable() {
    let t = ok(
        "MATCH (c:Customer) OPTIONAL MATCH (c)-[:BOUGHT]->(p:Product) \
         RETURN labels(p)[0] AS a, size(labels(p)) AS b, 'Product' IN labels(p) AS d, \
         any(l IN labels(p) WHERE l = 'Product') AS e",
        &[],
    );
    assert_eq!(t.columns.len(), 4);
    assert!(t.sql.contains("CASE WHEN"), "{}", t.sql);
}

#[test]
fn labels_index_by_a_parameter_or_slice_reads_the_label_list() {
    for q in [
        "MATCH (c:Customer) RETURN labels(c)[$k]",
        "MATCH (c:Customer) RETURN labels(c)[0..1]",
        "MATCH (c:Customer) WHERE any(l IN [1,2] WHERE l = 1) RETURN c",
    ] {
        ok(q, &[("k", Value::Int(0))]);
    }
}

#[test]
fn an_unlabeled_node_takes_its_label_from_the_typed_relationship() {
    let inferred = ok(
        "MATCH (a)-[:BOUGHT]->(b) RETURN labels(a)[0] AS x, b.name",
        &[],
    );
    let labeled = ok(
        "MATCH (a:Customer)-[:BOUGHT]->(b:Product) RETURN labels(a)[0] AS x, b.name",
        &[],
    );
    assert_eq!(inferred.sql, labeled.sql);
    let chain = ok(
        "MATCH (a)-[:BOUGHT]->(b)<-[:BOUGHT]-(c) RETURN a.name, c.name",
        &[],
    );
    assert!(chain.sql.contains("\"products\""));
}

#[test]
fn undirected_relationship_prunes_the_contradicting_orientation() {
    let directed = ok(
        "MATCH (a:Customer)-[r:BOUGHT]->(b:Product) RETURN a.name, b.name, r.quantity",
        &[],
    );
    for q in [
        "MATCH (a:Customer)-[r:BOUGHT]-(b:Product) RETURN a.name, b.name, r.quantity",
        "MATCH (a:Customer)-[r:BOUGHT]-(b) RETURN a.name, b.name, r.quantity",
        "MATCH (a)-[r:BOUGHT]-(b:Product) RETURN a.name, b.name, r.quantity",
    ] {
        assert_eq!(ok(q, &[]).sql, directed.sql, "{q}");
    }
    let reversed = ok(
        "MATCH (b:Product)<-[r:BOUGHT]-(a:Customer) RETURN a.name, b.name, r.quantity",
        &[],
    );
    assert_eq!(
        ok(
            "MATCH (b:Product)-[r:BOUGHT]-(a:Customer) RETURN a.name, b.name, r.quantity",
            &[]
        )
        .sql,
        reversed.sql
    );
}

#[test]
fn undirected_relationship_between_impossible_labels_matches_nothing() {
    let t = ok(
        "MATCH (a:Customer)-[r:BOUGHT]-(b:Customer) RETURN count(r) AS c",
        &[],
    );
    assert!(t.sql.contains("FALSE"), "{}", t.sql);
}

#[test]
fn undirected_self_typed_relationship_reads_both_orientations_once() {
    let t = ok(
        "MATCH (a:Customer {customer_id: $id})-[r:KNOWS]-(b) RETURN b.customer_id, r.referral_id",
        &[("id", Value::Int(1))],
    );
    assert!(t.sql.contains("unnest"), "{}", t.sql);
    assert!(t.sql.contains("\"bw:o\""), "{}", t.sql);
    // The directed form needs no expansion.
    let d = ok(
        "MATCH (a:Customer)-[r:KNOWS]->(b) RETURN b.customer_id",
        &[],
    );
    assert!(!d.sql.contains("unnest"));
    // An unlabeled start is fine: both ends can only be a Customer.
    ok("MATCH (a)-[r:KNOWS]-(b) RETURN count(r) AS c", &[]);
    ok(
        "MATCH (a:Customer)-[r:KNOWS]-(b)-[s:KNOWS]-(c) RETURN a.name, c.name",
        &[],
    );
    ok(
        "MATCH (a:Customer) OPTIONAL MATCH (a)-[r:KNOWS]-(b) RETURN a.name, b.name, r.since",
        &[],
    );
}

// ---- phase 3: union expansion of untyped, multi-type and unlabeled patterns -----------------

fn union_slices(c: &OutputColumn) -> Vec<String> {
    match c {
        OutputColumn::Union { slices, .. } => slices
            .iter()
            .map(|s| match s {
                OutputColumn::Node { label, .. } => label.clone(),
                OutputColumn::Rel { rel_type, .. } => rel_type.clone(),
                s => panic!("{s:?}"),
            })
            .collect(),
        c => panic!("expected a union column, got {c:?}"),
    }
}

fn branches(t: &Translation) -> usize {
    t.sql.matches(" UNION ALL ").count() + 1
}

#[test]
fn untyped_neighbourhood_expands_to_the_possible_edge_tables() {
    // From a Customer: BOUGHT outward (to a Product) and KNOWS both ways (self-typed, read once
    // in both orientations); BOUGHT inward would need a Product start, so it is pruned.
    let t = ok(
        "MATCH (c:Customer {customer_id: $id})-[r]-(n) RETURN type(r) AS t, labels(n)[0] AS l, count(*) AS c",
        &[("id", Value::Int(1))],
    );
    assert_eq!(branches(&t), 2, "{}", t.sql);
    assert!(t.sql.contains("\"order_lines\"") && t.sql.contains("\"referrals\""));
    assert!(!t.sql.contains("\"regions\""), "{}", t.sql);
    assert_eq!(t.columns.len(), 3);
    assert!(t.sql.contains("GROUP BY"), "{}", t.sql);
}

#[test]
fn unlabeled_node_is_a_union_of_every_label() {
    let t = ok("MATCH (n) RETURN n", &[]);
    assert_eq!(branches(&t), 3, "{}", t.sql);
    assert_eq!(
        union_slices(&t.columns[0]),
        ["Customer", "Product", "Region"]
    );
    let t = ok(
        "MATCH (n {entity_id: $id}) RETURN n",
        &[("id", Value::Str("7".into()))],
    );
    assert_eq!(branches(&t), 3, "{}", t.sql);
    // Every value stays a bind, discriminator constants included.
    assert!(!t.sql.contains("'"), "{}", t.sql);
    assert!(
        t.binds.contains(&Value::Str("Region".into())),
        "{:?}",
        t.binds
    );
}

#[test]
fn multi_type_relationship_is_a_union_of_its_types() {
    let t = ok(
        "MATCH (a:Customer {customer_id: 1})-[r:BOUGHT|KNOWS]->(b) RETURN r, b",
        &[],
    );
    assert_eq!(branches(&t), 2, "{}", t.sql);
    assert_eq!(union_slices(&t.columns[0]), ["BOUGHT", "KNOWS"]);
    assert_eq!(union_slices(&t.columns[1]), ["Customer", "Product"]);
}

#[test]
fn undirected_hop_between_unknown_endpoints_reads_both_orientations() {
    let t = ok(
        "MATCH (a)-[:BOUGHT]-(b) RETURN labels(a)[0] AS a, count(*) AS c",
        &[],
    );
    assert_eq!(branches(&t), 2, "{}", t.sql);
}

#[test]
fn a_union_with_no_named_variable_still_selects_a_column() {
    for q in [
        "MATCH ()-[]-() RETURN count(*) AS c",
        "MATCH ()-->() RETURN count(*) AS c",
        "MATCH ()--() WITH 1 AS x RETURN count(x) AS c",
    ] {
        let t = ok(q, &[]);
        assert!(branches(&t) > 1, "{q}: {}", t.sql);
        assert!(!t.sql.contains("SELECT  FROM"), "{q}: {}", t.sql);
        assert!(t.sql.contains("TRUE AS \"bw:row\""), "{q}: {}", t.sql);
    }
}

#[test]
fn one_possible_combination_is_a_plain_join() {
    let t = ok("MATCH (a:Customer)-[r]->(b:Product) RETURN r", &[]);
    assert!(!t.sql.contains("UNION"), "{}", t.sql);
    assert!(matches!(&t.columns[0], OutputColumn::Rel { rel_type, .. } if rel_type == "BOUGHT"));
    // Unlabeled, but only one table can hold it.
    let t = ok("MATCH (a)-[r]->(b:Product) RETURN a", &[]);
    assert!(matches!(&t.columns[0], OutputColumn::Node { label, .. } if label == "Customer"));
}

#[test]
fn an_impossible_pattern_matches_nothing() {
    // A Product is never the source of a relationship.
    for q in [
        "MATCH (a:Product)-[r]->(b) RETURN count(r) AS c",
        "MATCH (a:Region)-[r:BOUGHT|KNOWS]-(b) RETURN r",
        "MATCH (a:Customer) OPTIONAL MATCH (a)<-[r:BOUGHT]-(b) RETURN a.name, r, b",
    ] {
        let t = ok(q, &[]);
        assert!(t.sql.contains("FALSE"), "{q}: {}", t.sql);
    }
}

const TOO_MANY: &str = "ambiguous pattern (too many table combinations)";

#[test]
fn more_than_64_table_combinations_are_refused() {
    // `(a), (b)` over n labels is n * n combinations of two table references each.
    let labels = |n: usize| {
        let nodes: Vec<String> = (0..n)
            .map(|i| {
                format!(
                    r#"{{"label": "L{i}", "table": "t{i}", "key": ["id"], "properties": {{}}}}"#
                )
            })
            .collect();
        VirtualMapping::from_json(&format!(
            r#"{{"version": "1", "source": {{"kind": "duckdb", "path": "/x"}},
                "nodes": [{}], "edges": []}}"#,
            nodes.join(",")
        ))
        .unwrap()
    };
    let go = |n| {
        translate(
            &brainwire_cypher::parse("MATCH (a), (b) RETURN count(*) AS c").unwrap(),
            &labels(n),
            &BTreeMap::new(),
            &TranslateOptions::default(),
        )
    };
    assert_eq!(branches(&go(8).unwrap()), 64);
    assert_eq!(
        go(9).err(),
        Some(TranslateError::Unsupported {
            construct: TOO_MANY
        })
    );
}

#[test]
fn unions_over_150_table_references_are_refused() {
    // Each undirected untyped hop from a Customer has two continuations (BOUGHT to a Product,
    // KNOWS to a Customer) and one from a Product: four hops are 13 combinations of 9 table
    // references (117), five 21 of 11 (231).
    let walk = |hops: usize, v: &str| {
        (1..=hops).fold(format!("MATCH ({v}0)"), |q, i| q + &format!("-[]-({v}{i})"))
    };
    let t = ok(&format!("{} RETURN count(*) AS c", walk(4, "n")), &[]);
    assert_eq!(branches(&t), 13);
    assert_eq!(
        refused(&format!("{} RETURN count(*) AS c", walk(5, "n"))),
        TOO_MANY
    );
    // The references of every union in the query count together: 117 + 13 * (1 + 9).
    let twice = format!(
        "{} WITH count(*) AS k {} RETURN k, count(*) AS c",
        walk(4, "n"),
        walk(4, "m")
    );
    assert_eq!(refused(&twice), TOO_MANY);
}

#[test]
fn union_variables_read_their_discriminator() {
    let t = ok(
        "MATCH (n) WHERE n.name IS NOT NULL WITH n \
         RETURN labels(n) AS l, labels(n)[0] AS f, labels(n)[1] AS g, size(labels(n)) AS s, \
         'Customer' IN labels(n) AS i, n:Product AS p, n.entity_id AS id, elementId(n) AS e, \
         n.name AS nm, any(x IN labels(n) WHERE x IN $types) AS q",
        &[("types", Value::List(vec![Value::Str("Product".into())]))],
    );
    assert_eq!(t.columns.len(), 10);
    // After the WITH, `n.name` reads the column of whichever label the row has (Region has
    // none, so its rows read null).
    assert!(t.sql.contains("coalesce("), "{}", t.sql);
    let r = ok(
        "MATCH (a:Customer {customer_id: 1})-[r]->(b) RETURN type(r) AS t, elementId(r) AS e, r.since AS s",
        &[],
    );
    assert_eq!(r.columns.len(), 3);
}

#[test]
fn a_property_read_across_labels_with_different_types_is_refused() {
    let mut types = types();
    types
        .get_mut("products")
        .unwrap()
        .insert("name".into(), ScalarKind::Integer);
    let opts = TranslateOptions {
        visibility_filter: false,
        snapshot: None,
        column_types: types,
        temporal: BTreeMap::new(),
        cache: None,
        ..Default::default()
    };
    let r = translate(
        &brainwire_cypher::parse("MATCH (n) WITH n RETURN n.name AS x").unwrap(),
        &VirtualMapping::from_json(MAPPING).unwrap(),
        &BTreeMap::new(),
        &opts,
    );
    assert!(
        matches!(r, Err(TranslateError::Unsupported { construct }) if construct.contains("different types")),
        "{:?}",
        r.map(|t| t.sql)
    );
}

#[test]
fn a_carried_union_node_rematches_on_its_label() {
    let t = ok("MATCH (n) WITH n MATCH (n)-[:BOUGHT]->(p) RETURN n, p", &[]);
    // Only a Customer can buy: the carried node is filtered to that label and returned as one.
    assert!(matches!(&t.columns[0], OutputColumn::Node { label, .. } if label == "Customer"));
    assert!(t.binds.contains(&Value::Str("Customer".into())));
    let t = ok(
        "MATCH (n) WITH n MATCH (n)-[r]-(m) RETURN labels(n)[0] AS a, labels(m)[0] AS b, count(*) AS c",
        &[],
    );
    assert!(branches(&t) > 2, "{}", t.sql);
}

#[test]
fn count_distinct_over_a_union_counts_label_and_id() {
    let t = ok(
        "MATCH (a:Customer)-[]-(n) RETURN count(DISTINCT n) AS k, count(n) AS c",
        &[],
    );
    assert!(t.sql.contains("count(DISTINCT"), "{}", t.sql);
    assert!(t.binds.contains(&Value::Str(":".into())), "{:?}", t.binds);
}

#[test]
fn optional_match_with_an_untyped_hop_left_joins_the_union() {
    let t = ok(
        "MATCH (c:Customer) OPTIONAL MATCH (c)-[r]-(x) RETURN c.name, type(r) AS t, labels(x) AS l, x",
        &[],
    );
    assert!(t.sql.contains("LEFT JOIN \"bw:"), "{}", t.sql);
    assert_eq!(union_slices(&t.columns[3]), ["Customer", "Product"]);
    // A carried union node correlates on label and entity id.
    let t = ok(
        "MATCH (n) WITH n OPTIONAL MATCH (n)-[r:BOUGHT]->(p) RETURN n, p.name",
        &[],
    );
    assert!(t.sql.contains("LEFT JOIN ("), "{}", t.sql);
}

#[test]
fn relationships_of_one_match_stay_distinct_in_every_branch() {
    let t = ok(
        "MATCH (a:Customer {customer_id: 1})-[r]-(b)-[s]-(c) RETURN count(*) AS n",
        &[],
    );
    // Branches with KNOWS twice compare the two keys.
    assert!(t.sql.contains("\"referral_id\" <> "), "{}", t.sql);
}

#[test]
fn every_branch_reads_visible_vertices_only() {
    let t = gov("MATCH (n) RETURN n", true);
    assert_eq!(visible_calls(&t), 2, "{}", t.sql);
    match &t.columns[0] {
        OutputColumn::Union { slices, .. } => assert!(
            slices
                .iter()
                .all(|s| matches!(s, OutputColumn::Node { acl: true, .. })),
            "{slices:?}"
        ),
        c => panic!("{c:?}"),
    }
    let t = gov("MATCH (a)-[r]-(b) RETURN count(*) AS c", true);
    // Two orientations, two endpoints each.
    assert_eq!(visible_calls(&t), 4, "{}", t.sql);
}

#[test]
fn keys_and_identity_comparison_translate() {
    let t = ok("MATCH (c:Customer) RETURN keys(c)", &[]);
    // Property names are binds, sorted; no entity_id.
    assert_eq!(
        t.binds,
        vec![
            Value::Str("customer_id".into()),
            Value::Str("name".into()),
            Value::Str("segment".into())
        ]
    );
    assert!(t.sql.contains("list_concat"));
    let t = ok(
        "MATCH (a:Customer)-[r:KNOWS]->(b:Customer) WHERE b <> a AND r IS NOT NULL RETURN b = a, r <> a",
        &[],
    );
    assert!(t.sql.contains("NOT"));
    // Order comparison and keys of a value stay refused.
    assert_eq!(
        refused("MATCH (a:Customer), (b:Customer) WHERE a < b RETURN a"),
        "ordering of nodes or relationships"
    );
    assert_eq!(
        refused("MATCH (a:Customer) WITH a.name AS n RETURN keys(n)"),
        "keys() of a value"
    );
}

#[test]
fn a_label_test_on_a_value_is_refused_as_documented() {
    assert_eq!(
        refused("MATCH (c:Customer) WITH c.name AS n RETURN n:Customer AS x"),
        "label test on a value"
    );
}

#[test]
fn limit_fetches_entity_properties_after_the_limit() {
    let t = ok("MATCH (c:Customer) RETURN c LIMIT 5", &[]);
    assert_eq!(
        t.sql,
        "WITH \"bw:l1\" AS MATERIALIZED (SELECT \"n0\".\"customer_id\" AS \"c0\" FROM \"customers\" AS \"n0\" \
WHERE (\"n0\".\"customer_id\" IS NOT NULL) LIMIT $1) \
SELECT \"k2\".\"c0\" AS \"c0\", \"f3\".\"name\" AS \"c1\", \"f3\".\"segment\" AS \"c2\", \"f3\".\"customer_id\" AS \"c3\" \
FROM \"bw:l1\" AS \"k2\" LEFT JOIN (SELECT * FROM \"customers\" AS \"x4\" \
JOIN (SELECT DISTINCT \"k2\".\"c0\" AS \"bw:d0\" FROM \"bw:l1\" AS \"k2\") AS \"d5\" ON (\"x4\".\"customer_id\" = \"d5\".\"bw:d0\")) \
AS \"f3\" ON (\"f3\".\"customer_id\" = \"k2\".\"c0\") LIMIT $1"
    );
    // Without LIMIT, or without a whole entity, the SQL is the plain one.
    for q in [
        "MATCH (c:Customer) RETURN c",
        "MATCH (c:Customer) RETURN c.name LIMIT 5",
        "MATCH (c:Customer) RETURN DISTINCT c LIMIT 5",
    ] {
        assert!(!ok(q, &[]).sql.contains("bw:l"), "{q}");
    }
}

#[test]
fn late_fetch_resorts_by_carried_order_keys() {
    let t = ok(
        "MATCH (c:Customer) RETURN c, c.name AS n ORDER BY c.segment DESC, n SKIP 1 LIMIT $l",
        &[("l", Value::Int(2))],
    );
    // The CTE keeps the sort and the limit; the outer select sorts the limited rows again.
    assert!(
        t.sql
            .contains("\"n0\".\"segment\" AS \"bw:o0\" FROM \"customers\" AS \"n0\""),
        "{}",
        t.sql
    );
    assert!(
        t.sql.contains(
            "ORDER BY \"n0\".\"segment\" DESC NULLS FIRST, \"c4\" ASC NULLS LAST LIMIT $1 OFFSET $2)"
        ),
        "{}",
        t.sql
    );
    assert!(
        t.sql.ends_with(
            "ORDER BY \"k2\".\"bw:o0\" DESC NULLS FIRST, \"k2\".\"c4\" ASC NULLS LAST LIMIT $1"
        ),
        "{}",
        t.sql
    );
}

#[test]
fn late_fetch_reads_relationships_unions_and_optional_entities() {
    // A relationship returned whole: key kept, endpoints and properties fetched.
    let t = ok("MATCH ()-[b:BOUGHT]->() RETURN b LIMIT 3", &[]);
    assert!(
        t.sql
            .contains("AS \"f5\" ON (\"f5\".\"line_id\" = \"k4\".\"c0\")"),
        "{}",
        t.sql
    );
    // OPTIONAL MATCH: a LEFT JOIN on a key that may be NULL.
    let t = ok(
        "MATCH (c:Customer) OPTIONAL MATCH (c)-[:BOUGHT]->(p:Product) RETURN c, p LIMIT 3",
        &[],
    );
    assert_eq!(
        t.sql.matches("(SELECT * FROM \"products\" AS \"x").count(),
        1,
        "{}",
        t.sql
    );
    // A union variable: one fetch per table it can be, joined on that table's key columns.
    let t = ok("MATCH (x) RETURN x LIMIT 3", &[]);
    for table in ["customers", "products", "regions"] {
        assert!(
            t.sql
                .contains(&format!("LEFT JOIN (SELECT * FROM \"{table}\" AS \"x")),
            "{table}: {}",
            t.sql
        );
    }
    // Regions has a two-column key.
    assert!(t.sql.contains(".\"code\" = \"k"), "{}", t.sql);
}

#[test]
fn late_fetch_reads_the_pinned_snapshot_and_acl_columns() {
    let opts = TranslateOptions {
        visibility_filter: true,
        snapshot: Some(4),
        column_types: BTreeMap::new(),
        temporal: BTreeMap::new(),
        cache: None,
        ..Default::default()
    };
    let t = translate(
        &brainwire_cypher::parse("MATCH (c:Customer) RETURN c LIMIT 2").unwrap(),
        &VirtualMapping::from_json(GOVERNED).unwrap(),
        &BTreeMap::new(),
        &opts,
    )
    .unwrap();
    assert!(
        t.sql.contains("(SELECT * FROM \"bw:v7\" AS \"x5\" JOIN"),
        "{}",
        t.sql
    );
    assert!(
        t.sql.contains("\"f4\".\"acl_allow\" AS \"c3\""),
        "{}",
        t.sql
    );
    // The fetch reads through the same visibility filter (and snapshot) as the CTE.
    assert!(
        t.sql.contains(
            "\"bw:v7\" AS (SELECT * FROM \"customers\" AT (VERSION => 4) WHERE bw_visible("
        ),
        "{}",
        t.sql
    );
    assert_eq!(visible_calls(&t), 2, "{}", t.sql);
}

// ---- warehouse scans (pushdown) ------------------------------------------------------------

mod warehouse {
    use super::*;
    use brainwire_virtual::pushdown::{Agg, AggFn, Aggregate, Op, Pred, Scan};

    fn wh(q: &str, params: &[(&str, Value)], governed: bool) -> Translation {
        let (text, filter) = if governed {
            (GOVERNED, true)
        } else {
            (MAPPING, false)
        };
        let mapping = VirtualMapping::from_json(text).unwrap();
        let opts = TranslateOptions {
            visibility_filter: filter,
            column_types: types(),
            warehouse: [
                "customers",
                "products",
                "order_lines",
                "referrals",
                "regions",
            ]
            .map(String::from)
            .into(),
            // Every column compares like DuckDB (none is SUPER, json or a list).
            aggregate_columns: types()
                .into_iter()
                .map(|(t, cols)| (t, cols.into_keys().collect()))
                .collect(),
            ..Default::default()
        };
        let params = params
            .iter()
            .map(|(k, v)| (k.to_string(), v.clone()))
            .collect();
        translate(
            &brainwire_cypher::parse(q).unwrap(),
            &mapping,
            &params,
            &opts,
        )
        .unwrap()
    }

    fn scan<'a>(t: &'a Translation, table: &str) -> &'a Scan {
        t.scans.iter().find(|s| s.table == table).unwrap()
    }

    #[test]
    fn warehouse_local_reductions_can_read_past_the_input_cap() {
        for q in [
            "MATCH (c:Customer) RETURN c.name ORDER BY c.name LIMIT 2",
            "MATCH (c:Customer) RETURN count(DISTINCT c.name)",
        ] {
            assert!(wh(q, &[], true).reduce_locally);
        }
        assert!(!wh("MATCH (c:Customer) RETURN c.name", &[], true).reduce_locally);
    }

    #[test]
    fn a_plain_limit_over_a_join_fetches_a_first_batch_of_its_first_table() {
        let t = wh(
            "MATCH (a)-[r:BOUGHT]->(b) RETURN labels(a) AS la, labels(b) AS lb, keys(r) AS k LIMIT $n",
            &[("n", Value::Int(200))],
            false,
        );
        let first = &t.scans[0];
        assert_eq!((first.limit, first.probe), (Some(200), Some(200)), "{t:?}");
        // The others follow it through semi-joins, never with a batch of their own.
        for s in &t.scans[1..] {
            assert_eq!((s.limit, s.probe), (None, None), "{t:?}");
            assert!(!s.joins.is_empty(), "{t:?}");
        }
        // A LIMIT larger than the semi-join lists starts at their size.
        let t = wh(
            "MATCH (a)-[r:BOUGHT]->(b) RETURN a.name LIMIT 50000",
            &[],
            false,
        );
        assert_eq!(
            t.scans[0].limit,
            Some(brainwire_virtual::pushdown::PROBE_MAX)
        );
        // ORDER BY, an aggregate, DISTINCT or SKIP need every row: no batch.
        for q in [
            "MATCH (a)-[r:BOUGHT]->(b) RETURN a.name ORDER BY a.name LIMIT 5",
            "MATCH (a)-[r:BOUGHT]->(b) RETURN DISTINCT a.name LIMIT 5",
            "MATCH (a)-[r:BOUGHT]->(b) RETURN a.name SKIP 2 LIMIT 5",
            "MATCH (a)-[r:BOUGHT]->(b) RETURN count(r) AS n LIMIT 5",
            "MATCH (a:Customer) OPTIONAL MATCH (a)-[r:BOUGHT]->(b) RETURN b.name LIMIT 5",
        ] {
            let t = wh(q, &[], false);
            assert!(t.scans.iter().all(|s| s.probe.is_none()), "{q}: {t:?}");
        }
    }

    #[test]
    fn an_anchored_lookup_pushes_the_key_and_reads_the_temp_table() {
        let t = wh(
            "MATCH (c:Customer {customer_id: $id}) RETURN c.name",
            &[("id", Value::Int(7))],
            false,
        );
        let s = scan(&t, "customers");
        assert!(s
            .preds
            .contains(&Pred::Cmp("customer_id".into(), Op::Eq, Value::Int(7))));
        assert_eq!(s.columns, ["customer_id", "name", "segment"]);
        assert!(t.sql.contains("FROM \"bw_scan_0\" AS \"n0\""), "{}", t.sql);
        assert!(!t.sql.contains("\"customers\""), "{}", t.sql);
    }

    #[test]
    fn an_entity_id_anchor_becomes_a_key_equality() {
        let t = wh(
            "MATCH (c:Customer {entity_id: $k}) RETURN c.name",
            &[("k", Value::Str("7".into()))],
            false,
        );
        let s = scan(&t, "customers");
        assert!(s
            .preds
            .contains(&Pred::Cmp("customer_id".into(), Op::Eq, Value::Int(7))));
    }

    #[test]
    fn an_entity_id_in_list_becomes_a_key_in_list() {
        // An integer key: only an integer's canonical text can equal a cast key.
        let t = wh(
            "MATCH (c:Customer) WHERE c.entity_id IN ['7', '007', 'x', '8'] RETURN c.name",
            &[],
            false,
        );
        assert!(scan(&t, "customers").preds.contains(&Pred::In(
            "customer_id".into(),
            vec![Value::Int(7), Value::Int(8)]
        )));
        // A string key: the strings, a superset that takes no LIMIT.
        let t = wh(
            "MATCH (p:Product) WHERE p.entity_id IN $ids RETURN p.name LIMIT 1",
            &[(
                "ids",
                Value::List(vec![Value::Str("a".into()), Value::Str("b".into())]),
            )],
            false,
        );
        let s = scan(&t, "products");
        assert!(s.preds.contains(&Pred::In(
            "sku".into(),
            vec![Value::Str("a".into()), Value::Str("b".into())]
        )));
        assert_eq!(s.limit, None);
    }

    #[test]
    fn a_hop_records_the_semi_join_and_string_ranges_stay_local() {
        let t = wh(
            "MATCH (c:Customer)-[b:BOUGHT]->(p:Product) WHERE c.segment = 'smb' AND p.name > 'm' \
             AND b.quantity >= 2 RETURN p.name",
            &[],
            false,
        );
        let c = scan(&t, "customers");
        assert!(c.preds.contains(&Pred::Cmp(
            "segment".into(),
            Op::Eq,
            Value::Str("smb".into())
        )));
        let p = scan(&t, "products");
        assert!(p
            .preds
            .iter()
            .all(|x| !matches!(x, Pred::Cmp(c, ..) if c == "name")));
        let b = scan(&t, "order_lines");
        assert!(b
            .preds
            .contains(&Pred::Cmp("quantity".into(), Op::Ge, Value::Int(2))));
        let ci = t.scans.iter().position(|s| s.table == "customers").unwrap();
        assert!(
            b.joins
                .contains(&("customer_id".into(), ci, "customer_id".into())),
            "{:?}",
            b.joins
        );
        assert!(c.limit.is_none() && b.limit.is_none());
    }

    #[test]
    fn a_limit_goes_with_a_single_unfiltered_table() {
        let t = wh(
            "MATCH (c:Customer) RETURN c.name SKIP 2 LIMIT 5",
            &[],
            false,
        );
        assert_eq!(scan(&t, "customers").limit, Some(7));
        let t = wh(
            "MATCH (c:Customer) WHERE c.name > 'm' RETURN c.name LIMIT 5",
            &[],
            false,
        );
        assert_eq!(scan(&t, "customers").limit, None, "{}", t.sql);
        let t = wh(
            "MATCH (c:Customer) RETURN c.name ORDER BY c.name LIMIT 5",
            &[],
            false,
        );
        assert_eq!(scan(&t, "customers").limit, None);
        // An unmapped property is null: the test is constant and the LIMIT still goes.
        let t = wh(
            "MATCH (c:Customer) WHERE c.__schema_marker IS NULL RETURN c LIMIT 5",
            &[],
            false,
        );
        assert_eq!(scan(&t, "customers").limit, Some(5), "{}", t.sql);
        let t = wh(
            "MATCH (c:Customer) WHERE c.__schema_marker IS NOT NULL RETURN c LIMIT 5",
            &[],
            false,
        );
        assert_eq!(scan(&t, "customers").limit, None, "{}", t.sql);
    }

    #[test]
    fn an_aggregate_inside_an_expression_keeps_the_limit_local() {
        let t = wh(
            "MATCH (c:Customer) RETURN count(c) + 0 AS n LIMIT 5",
            &[],
            false,
        );
        assert_eq!(scan(&t, "customers").limit, None, "{}", t.sql);
        let t = wh(
            "MATCH (c:Customer) RETURN CASE WHEN count(c) > 10 THEN 'many' ELSE 'few' END AS k LIMIT 1",
            &[],
            false,
        );
        assert_eq!(scan(&t, "customers").limit, None, "{}", t.sql);
    }

    #[test]
    fn string_inequality_stays_local_and_string_equality_takes_no_limit() {
        let t = wh(
            "MATCH (c:Customer) WHERE c.name <> 'x' RETURN c.name",
            &[],
            false,
        );
        let s = scan(&t, "customers");
        assert!(
            !s.preds
                .iter()
                .any(|p| matches!(p, Pred::Cmp(c, Op::Ne, _) if c == "name")),
            "{:?}",
            s.preds
        );
        let t = wh(
            "MATCH (c:Customer) WHERE c.name = 'x' RETURN c.name LIMIT 2",
            &[],
            false,
        );
        let s = scan(&t, "customers");
        assert!(s
            .preds
            .contains(&Pred::Cmp("name".into(), Op::Eq, Value::Str("x".into()))));
        assert_eq!(s.limit, None);
        let t = wh(
            "MATCH (c:Customer) WHERE c.customer_id = 3 RETURN c.name LIMIT 2",
            &[],
            false,
        );
        assert_eq!(scan(&t, "customers").limit, Some(2));
    }

    /// A restricted reader over warehouse tables whose ACL is `allow` alone, in a string array.
    fn wh_acl(q: &str, arrays: bool, grants: Option<Vec<String>>) -> Translation {
        const M: &str = r#"{"version":"1","governed":true,
          "source":{"kind":"duckdb","path":"/x.duckdb"},
          "nodes":[{"label":"Customer","table":"customers","key":["customer_id"],
                    "properties":{"name":"name","segment":"segment"},"acl":{"allow":"acl_allow"}},
                   {"label":"Product","table":"products","key":["sku"],
                    "properties":{"name":"name"},"acl":{"allow":"acl_allow","deny":"acl_deny"}}],
          "edges":[{"type":"REFERRED","table":"referrals","key":["referral_id"],
                    "source":{"label":"Customer","columns":["customer_id"]},
                    "target":{"label":"Customer","columns":["friend_id"]}},
                   {"type":"BOUGHT","table":"order_lines","key":["line_id"],
                    "source":{"label":"Customer","columns":["customer_id"]},
                    "target":{"label":"Product","columns":["sku"]}}]}"#;
        let mut types = types();
        for t in ["customers", "products"] {
            let cols = types.get_mut(t).unwrap();
            cols.insert("acl_allow".into(), ScalarKind::StringList);
            cols.insert("acl_deny".into(), ScalarKind::StringList);
        }
        let opts = TranslateOptions {
            visibility_filter: true,
            visibility: Some(brainwire_core::acl::ReadVisibility {
                principals: vec!["user:i:a".into()],
                knowledge_grants: grants,
                ..Default::default()
            }),
            column_types: types.clone(),
            warehouse: ["customers", "products", "order_lines", "referrals"]
                .map(String::from)
                .into(),
            aggregate_columns: types
                .iter()
                .map(|(t, cols)| (t.clone(), cols.keys().cloned().collect()))
                .collect(),
            array_columns: if arrays {
                ["customers", "products"]
                    .map(|t| (t.to_string(), ["acl_allow".to_string()].into()))
                    .into()
            } else {
                BTreeMap::new()
            },
            ..Default::default()
        };
        translate(
            &brainwire_cypher::parse(q).unwrap(),
            &VirtualMapping::from_json(M).unwrap(),
            &BTreeMap::new(),
            &opts,
        )
        .unwrap()
    }

    #[test]
    fn an_aggregate_under_an_exact_acl_is_computed_by_the_warehouse() {
        let exact = Pred::AclExact {
            column: "acl_allow".into(),
            principals: vec!["user:i:a".into()],
            grants: None,
        };
        let t = wh_acl(
            "MATCH (c:Customer) RETURN c.customer_id AS k, count(*) AS n, sum(c.customer_id) AS s",
            true,
            None,
        );
        let s = scan(&t, "customers");
        assert!(s.aggregate.is_some(), "{t:?}");
        assert!(s.preds.contains(&exact), "{t:?}");
        assert!(!t.sql.contains("count("), "{}", t.sql);
        // Document grants ride along (a document row is the grants').
        let g = vec![format!("knowledge-doc:{}", "a".repeat(64))];
        let t = wh_acl("MATCH (c:Customer) RETURN count(c)", true, Some(g.clone()));
        let s = scan(&t, "customers");
        assert!(s.aggregate.is_some(), "{t:?}");
        assert!(matches!(&s.preds[0], Pred::AclExact { grants: Some(x), .. } if *x == g));
        // An edge count whose ends are both exact: one joined statement.
        let t = wh_acl(
            "MATCH (a:Customer)-[r:REFERRED]->(b:Customer) RETURN count(r)",
            true,
            None,
        );
        assert_eq!(t.scans.len(), 1, "{t:?}");
        let j = &t.scans[0];
        assert!(j.join.is_some() && j.aggregate.is_some(), "{t:?}");
        assert_eq!(
            j.preds
                .iter()
                .filter(|p| matches!(p, Pred::AclExact { .. }))
                .count(),
            2,
            "{t:?}"
        );
        // Not a string array, or an ACL with more than `allow` (a deny): stays local.
        let t = wh_acl("MATCH (c:Customer) RETURN count(c)", false, None);
        assert!(scan(&t, "customers").aggregate.is_none(), "{t:?}");
        assert!(t.sql.contains("count("), "{}", t.sql);
        let t = wh_acl("MATCH (p:Product) RETURN count(p)", true, None);
        assert!(scan(&t, "products").aggregate.is_none(), "{t:?}");
        let t = wh_acl(
            "MATCH (a:Customer)-[r:BOUGHT]->(b:Product) RETURN count(r)",
            true,
            None,
        );
        assert!(t.scans.iter().all(|s| s.aggregate.is_none()), "{t:?}");
    }

    #[test]
    fn under_the_acl_filter_predicates_go_through_the_wrapper_but_no_limit() {
        let t = wh(
            "MATCH (c:Customer) WHERE c.name = 'x' RETURN c.name LIMIT 3",
            &[],
            true,
        );
        let s = scan(&t, "customers");
        assert!(s
            .preds
            .contains(&Pred::Cmp("name".into(), Op::Eq, Value::Str("x".into()))));
        assert_eq!(s.limit, None);
        assert!(s.columns.contains(&"acl_allow".to_string()));
        assert!(t.sql.contains("bw_visible("), "{}", t.sql);
    }

    fn agg(func: AggFn, distinct: bool, column: Option<&str>) -> Agg {
        Agg {
            func,
            distinct,
            column: column.map(String::from),
        }
    }

    #[test]
    fn a_count_over_one_table_is_computed_by_the_warehouse() {
        let t = wh("MATCH (c:Customer) RETURN count(c) AS n", &[], false);
        let s = scan(&t, "customers");
        assert_eq!(
            s.aggregate,
            Some(Aggregate {
                groups: vec![],
                aggs: vec![agg(AggFn::Count, false, Some("customer_id"))],
            })
        );
        // The local statement reads the one grouped row; nothing is aggregated twice.
        assert!(t.sql.contains("\"n0\".\"bw:a0\""), "{}", t.sql);
        assert!(!t.sql.contains("count("), "{}", t.sql);
        assert_eq!(s.limit, None);
    }

    /// A row without a whole key is no node or relationship: the warehouse is asked for keyed
    /// rows only, whatever the shape of the query, beside the reader's ACL filter.
    #[test]
    fn every_scan_asks_for_rows_with_a_whole_key() {
        let keys = |table: &str| -> &[&str] {
            match table {
                "customers" => &["customer_id"],
                "products" => &["sku"],
                "order_lines" => &["line_id"],
                "regions" => &["country", "code"],
                t => panic!("{t}"),
            }
        };
        for (q, governed) in [
            ("MATCH (c:Customer) RETURN c", true),
            ("MATCH (c:Customer) RETURN count(*)", true),
            ("MATCH (c:Customer) WITH c LIMIT 3 RETURN c.name", true),
            ("MATCH (c:Customer {customer_id: 1}) RETURN c.name", true),
            ("MATCH (c:Customer)-[r:BOUGHT]->(p:Product) RETURN r", true),
            ("MATCH (p:Product)<-[r:BOUGHT]-(c) RETURN count(r)", true),
            ("MATCH (c:Customer) RETURN count(*)", false),
            ("MATCH (c:Customer) RETURN c.name LIMIT 3", false),
            ("MATCH (g:Region) RETURN g", false),
            ("MATCH (g:Region) RETURN count(*)", false),
            ("MATCH (g:Region) RETURN g.title LIMIT 3", false),
            (
                "MATCH (c:Customer)-[r:BOUGHT]->(p:Product) RETURN c.name, p.name",
                false,
            ),
            (
                "MATCH (c:Customer)-[r:BOUGHT]->(p:Product) RETURN count(*)",
                false,
            ),
            (
                "MATCH (c:Customer) OPTIONAL MATCH (c)-[:BOUGHT]->(p) RETURN count(p)",
                false,
            ),
        ] {
            let t = wh(q, &[], governed);
            assert!(!t.scans.is_empty(), "{q}");
            for s in &t.scans {
                let tables = match &s.join {
                    Some(j) => j.tables.clone(),
                    None => vec![s.table.clone()],
                };
                for (i, table) in tables.iter().enumerate() {
                    for k in keys(table) {
                        let k = match &s.join {
                            Some(_) => brainwire_virtual::pushdown::part_column(i, k),
                            None => k.to_string(),
                        };
                        assert!(
                            s.preds.contains(&Pred::Null(k.clone(), true)),
                            "{q}: {k} of {table}: {s:?}"
                        );
                    }
                }
            }
        }
    }

    #[test]
    fn an_integer_group_key_groups_in_the_warehouse() {
        let t = wh(
            "MATCH (c:Customer) RETURN c.customer_id AS k, count(*) AS n, \
             min(c.customer_id) AS lo ORDER BY n DESC LIMIT 3",
            &[],
            false,
        );
        let s = scan(&t, "customers");
        assert_eq!(
            s.aggregate,
            Some(Aggregate {
                groups: vec!["customer_id".into()],
                aggs: vec![
                    agg(AggFn::Count, false, None),
                    agg(AggFn::Min, false, Some("customer_id")),
                ],
            })
        );
        // Ordering and LIMIT apply locally to the grouped rows.
        assert!(!t.sql.contains("GROUP BY"), "{}", t.sql);
        assert!(t.sql.contains("ORDER BY"), "{}", t.sql);
        assert_eq!(s.limit, None);
        // A join is pushed whole; its string key is compared again locally.
        let t = wh(
            "MATCH (c:Customer)-[l:BOUGHT]->(p:Product) RETURN count(*)",
            &[],
            false,
        );
        assert!(
            t.sql
                .contains("WHERE (\"n0\".\"bw:g0\" = \"n0\".\"bw:g1\")"),
            "{}",
            t.sql
        );
    }

    fn joined(t: &Translation) -> &Scan {
        assert_eq!(t.scans.len(), 1, "{}: {:?}", t.sql, t.scans);
        assert!(t.scans[0].join.is_some(), "{}", t.sql);
        &t.scans[0]
    }

    #[test]
    fn a_count_over_a_join_is_one_warehouse_statement() {
        let t = wh(
            "MATCH (a:Customer)-[r:KNOWS]->(b:Customer) RETURN count(r) AS n",
            &[],
            false,
        );
        let s = joined(&t);
        let j = s.join.as_ref().unwrap();
        assert_eq!(j.tables, ["customers", "referrals", "customers"]);
        assert_eq!(j.on.len(), 2);
        let a = s.aggregate.as_ref().unwrap();
        assert!(a.groups.is_empty());
        assert_eq!(
            a.aggs,
            [agg(AggFn::Count, false, Some("1\u{1f}referral_id"))]
        );
        // The local statement adds the one partial count up.
        assert!(t.sql.contains("sum(\"n0\".\"bw:a0\")"), "{}", t.sql);
        assert!(!t.sql.contains("JOIN"), "{}", t.sql);
    }

    #[test]
    fn a_grouped_join_keeps_string_conditions_local_over_exact_groups() {
        let t = wh(
            "MATCH (a:Customer)-[r:KNOWS]->(b:Customer) WHERE b.segment IN ['x', 'y'] \
             RETURN b.segment AS s, sum(r.since) AS t, count(DISTINCT a.customer_id) AS d ORDER BY s",
            &[],
            false,
        );
        let s = joined(&t);
        let j = s.join.as_ref().unwrap();
        // The string group also groups by its bytes; its filter is sent and checked again.
        assert_eq!(j.hashed, ["2\u{1f}segment"]);
        assert!(s
            .preds
            .iter()
            .any(|p| matches!(p, Pred::In(c, _) if c == "2\u{1f}segment")));
        assert!(
            t.sql.contains("WHERE (\"n0\".\"bw:g0\" IN ($1, $2))"),
            "{}",
            t.sql
        );
        let a = s.aggregate.as_ref().unwrap();
        assert_eq!(a.groups, ["2\u{1f}segment", "0\u{1f}customer_id"]);
        assert_eq!(a.aggs, [agg(AggFn::Sum, false, Some("1\u{1f}since"))]);
        assert!(
            t.sql.contains("count(DISTINCT \"n0\".\"bw:g1\")"),
            "{}",
            t.sql
        );
        // A string join key is sent and compared again over its groups.
        let t = wh(
            "MATCH (c:Customer)-[l:BOUGHT]->(p:Product) RETURN count(*) AS n",
            &[],
            false,
        );
        let s = joined(&t);
        assert_eq!(s.join.as_ref().unwrap().hashed.len(), 2, "{}", t.sql);
        assert!(t.sql.contains(" = "), "{}", t.sql);
    }

    #[test]
    fn a_join_stays_local_when_the_warehouse_cannot_answer_it_exactly() {
        for q in [
            // collect, a node carried whole, an expression inside an aggregate.
            "MATCH (a:Customer)-[r:KNOWS]->(b:Customer) RETURN collect(b.customer_id)",
            "MATCH (a:Customer)-[r:KNOWS]->(b:Customer) RETURN a, count(*)",
            "MATCH (a:Customer)-[r:KNOWS]->(b:Customer) RETURN sum(r.since * 2)",
            // No aggregate: rows, not groups.
            "MATCH (a:Customer)-[r:KNOWS]->(b:Customer) RETURN b.customer_id",
            // A cross product.
            "MATCH (a:Customer), (b:Product) RETURN count(*)",
            // OPTIONAL MATCH is a left join.
            "MATCH (a:Customer) OPTIONAL MATCH (a)-[r:KNOWS]->(b) RETURN count(r)",
        ] {
            let t = wh(q, &[], false);
            assert!(t.scans.iter().all(|s| s.join.is_none()), "{q}: {}", t.sql);
        }
        // Row ACL: the per-row filter runs locally.
        let t = wh(
            "MATCH (a:Customer)-[r:KNOWS]->(b:Customer) RETURN count(r)",
            &[],
            true,
        );
        assert!(t.scans.iter().all(|s| s.join.is_none()), "{}", t.sql);
    }

    #[test]
    fn what_a_warehouse_may_compare_differently_stays_local() {
        for q in [
            // String grouping, string DISTINCT and string min/max depend on the collation.
            "MATCH (c:Customer) RETURN c.segment, count(*)",
            "MATCH (c:Customer) RETURN count(DISTINCT c.name)",
            "MATCH (c:Customer) RETURN max(c.name)",
            // A string filter is pushed as a superset.
            "MATCH (c:Customer) WHERE c.segment = 'smb' RETURN count(c)",
            // A filter that stays local.
            "MATCH (c:Customer) WHERE c.name STARTS WITH 'a' RETURN count(c)",
            // collect, and a node carried with any_value.
            "MATCH (c:Customer) RETURN collect(c.customer_id)",
            "MATCH (c:Customer) RETURN c, count(*)",
            // An expression inside the aggregate or as a group key.
            "MATCH (c:Customer) RETURN sum(c.customer_id * 2)",
            "MATCH (c:Customer) RETURN c.customer_id % 3 AS k, count(*)",
        ] {
            let t = wh(q, &[], false);
            assert!(
                t.scans.iter().all(|s| s.aggregate.is_none()),
                "{q}: {}",
                t.sql
            );
        }
    }

    #[test]
    fn an_integer_filter_goes_with_the_aggregate() {
        let t = wh(
            "MATCH (c:Customer) WHERE c.customer_id >= 10 AND c.customer_id IN [11, 12, 30] \
             RETURN count(c) + 0 AS n, sum(c.customer_id) AS s, avg(c.customer_id) AS a",
            &[],
            false,
        );
        let s = scan(&t, "customers");
        assert!(s
            .preds
            .contains(&Pred::Cmp("customer_id".into(), Op::Ge, Value::Int(10))));
        let a = s.aggregate.as_ref().expect("pushed");
        assert_eq!(
            a.aggs,
            vec![
                agg(AggFn::Count, false, Some("customer_id")),
                agg(AggFn::Sum, false, Some("customer_id")),
            ]
        );
        // avg is sum / count of the non-null values, as DuckDB's avg of an integer.
        assert!(
            t.sql
                .contains("(CAST(\"n0\".\"bw:a1\" AS DOUBLE) / CAST(\"n0\".\"bw:a0\" AS DOUBLE))"),
            "{}",
            t.sql
        );
        assert!(!t.sql.contains("WHERE"), "{}", t.sql);
        // The filter's binds left with it: every remaining value is read, numbered from 1.
        assert!(!t.binds.is_empty());
        for i in 1..=t.binds.len() {
            assert!(t.sql.contains(&format!("${i}")), "${i}: {}", t.sql);
        }
        assert!(
            !t.sql.contains(&format!("${}", t.binds.len() + 1)),
            "{}",
            t.sql
        );
    }

    #[test]
    fn under_the_acl_filter_the_aggregate_stays_local() {
        let t = wh("MATCH (c:Customer) RETURN count(c)", &[], true);
        assert!(t.scans.iter().all(|s| s.aggregate.is_none()), "{}", t.sql);
        assert!(t.sql.contains("count("), "{}", t.sql);
    }
}

#[test]
fn return_refuses_clashing_column_names_like_the_stored_engine() {
    for q in [
        "MATCH (c:Customer) RETURN 1 AS a, 2 AS a",
        "MATCH (c:Customer) RETURN c.name AS x, c.segment AS x",
    ] {
        match run(q, &[]) {
            Err(TranslateError::Semantic(m)) => {
                assert!(m.contains("duplicate column name"), "{q}: {m}")
            }
            other => panic!("{q}: {other:?}"),
        }
    }
    // An identical repeat is allowed, as in the stored engine.
    ok("MATCH (c:Customer) RETURN c.name, c.name", &[]);
}

#[test]
fn numeric_functions_refuse_a_known_non_number() {
    for q in [
        "MATCH (c:Customer) RETURN abs(c.name)",
        "MATCH (c:Customer) RETURN -c.name",
        "MATCH (c:Customer) RETURN sum(c.name)",
        "MATCH (c:Customer) RETURN avg(c.name)",
        "MATCH (c:Customer) RETURN abs('a')",
    ] {
        match run(q, &[]) {
            Err(TranslateError::Semantic(m)) => {
                assert!(m.contains("does not accept a non-numeric"), "{q}: {m}")
            }
            other => panic!("{q}: {:?}", other.map(|t| t.sql)),
        }
    }
    ok(
        "MATCH (c:Customer) RETURN abs(c.customer_id), -c.customer_id, sum(c.customer_id), avg(c.customer_id), abs(null), sum(null)",
        &[],
    );
}

/// A relationship mapped on its near node's own table (a foreign key column of the row) is read
/// from that row: no second scan of the table joined to itself on its key.
#[test]
fn a_relationship_on_its_nodes_own_row_reads_the_table_once() {
    const FK: &str = r#"{
  "version": "1",
  "source": {"kind": "duckdb", "path": "/data/shop.duckdb"},
  "nodes": [
    {"label": "Customer", "table": "customers", "key": ["customer_id"], "properties": {}},
    {"label": "Order", "table": "orders", "key": ["id"], "properties": {"total": "total"}}
  ],
  "edges": [
    {"type": "PLACED_BY", "table": "orders", "key": ["id"],
     "source": {"label": "Order", "columns": ["id"]},
     "target": {"label": "Customer", "columns": ["customer_id"]},
     "properties": {}}
  ]
}"#;
    let mapping = VirtualMapping::from_json(FK).unwrap();
    let types = BTreeMap::from([
        (
            "orders".to_string(),
            BTreeMap::from([
                ("id".to_string(), ScalarKind::Integer),
                ("customer_id".to_string(), ScalarKind::Integer),
                ("total".to_string(), ScalarKind::Integer),
            ]),
        ),
        (
            "customers".to_string(),
            BTreeMap::from([("customer_id".to_string(), ScalarKind::Integer)]),
        ),
    ]);
    let sql = |q: &str, cache: Option<String>| {
        let opts = TranslateOptions {
            column_types: types.clone(),
            cache,
            ..Default::default()
        };
        translate(
            &brainwire_cypher::parse(q).unwrap(),
            &mapping,
            &BTreeMap::new(),
            &opts,
        )
        .unwrap()
        .sql
    };
    let q = "MATCH (o:Order)-[r:PLACED_BY]->(c:Customer) WHERE o.total > 1 RETURN count(r)";
    let once = sql(q, None);
    assert_eq!(once.matches("\"orders\"").count(), 1, "{once}");
    assert!(
        once.contains("ON (\"n1\".\"customer_id\" = \"n0\".\"customer_id\")"),
        "{once}"
    );
    // A cache copy of the node holds only the node's columns: the relationship keeps its own.
    let cached = sql(q, Some("cache".into()));
    assert!(cached.contains("JOIN"), "{cached}");
    assert!(cached.matches("orders").count() >= 2, "{cached}");
}

/// The planner's cost grows with the square of these and it ignores the deadline, so a query
/// past the bound is refused before it reaches DuckDB; one at the bound still translates.
#[test]
fn a_query_with_too_many_patterns_or_clauses_is_refused_before_planning() {
    let hops = |n: usize| {
        format!(
            "MATCH (c:Customer){} RETURN count(*) AS n",
            "-[:KNOWS]->(:Customer)".repeat(n)
        )
    };
    let nodes = |n: usize| {
        let patterns: Vec<_> = (0..n).map(|i| format!("(c{i}:Customer)")).collect();
        format!("MATCH {} RETURN count(*) AS n", patterns.join(", "))
    };
    let withs = |n: usize| {
        format!(
            "MATCH (c:Customer) {}RETURN count(c) AS n",
            "WITH c ".repeat(n)
        )
    };
    let union = |n: usize| vec![hops(64); n].join(" UNION ALL ");
    let at_the_bound = [hops(64), nodes(128), withs(998), union(4)];
    let past_it = [hops(65), nodes(129), withs(999)];
    // The server's query threads have this much stack; a debug build needs it at the bound.
    let query_thread = std::thread::Builder::new().stack_size(32 << 20);
    let checks = move || {
        for q in at_the_bound {
            assert!(run(&q, &[]).is_ok(), "{}", &q[..60]);
        }
        for q in past_it {
            let refused = run(&q, &[]);
            assert!(
                matches!(refused, Err(TranslateError::Unsupported { .. })),
                "{}",
                &q[..60]
            );
        }
    };
    query_thread.spawn(checks).unwrap().join().unwrap();
}
