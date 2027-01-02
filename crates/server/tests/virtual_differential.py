"""Differential oracle: a virtual graph against the same tables loaded into a stored graph.

Builds a synthetic DuckDB file (customers, products, stores with a composite key, order
lines with repeated pairs, NULLs, Unicode, dates and UTC timestamps, ACL lists), serves it
as two virtual graphs (governed, and ungoverned without ACL columns), loads a stored oracle
for each from the same rows through the Bolt client (nodes keyed by the canonical
entity_id, edges keyed by an `edge_key` property, ACLs through db.setNodeAcls on the
governed oracle only, dangling edges skipped), then runs one corpus on each pair under three
readers and compares results as multisets (row order when the query is ordered); nodes
compare by labels and every property. Queries outside the V1 scope must fail on the virtual
graph with Neo.ClientError.Statement.NotSupported.

    python crates/server/tests/virtual_differential.py --binary target/debug/brainwire

With `--oracle materialize` the stored graphs are built by `brainwire vgraph materialize` from the
same mappings instead; the source files are then changed (updates, a delete that leaves dangling
edge rows, an insert, an edge moved to another endpoint), materialized again, and the whole corpus
is compared again.

With `--cache` every virtual graph is created with `"cache": true` and the comparison starts only
once EXPLAIN reports `cache: true` on each, so the corpus runs on the local sorted cache.

Needs `duckdb==2.0.1` (the version the binary embeds) and the neo4j driver. Exit 1 on any
difference.
"""
import argparse
from collections import Counter
import hashlib
import json
import os
from pathlib import Path
import random
import secrets
import socket
import subprocess
import sys
import tempfile
import time
from types import SimpleNamespace

from neo4j import GraphDatabase, Query
from neo4j.exceptions import Neo4jError
from neo4j.graph import Node, Path as GraphPath, Relationship

NOT_SUPPORTED = "Neo.ClientError.Statement.NotSupported"
HIDDEN = {"principals": ["user:nobody"]}
READERS = {"unrestricted": None, "restricted": {"principals": ["user:a"]}, "nothing": HIDDEN}

NODES = [
    {"label": "Customer", "table": "customers", "key": ["customer_id"], "acl": True,
     "properties": {"name": "name", "city": "city", "age": "age", "active": "active",
                    "score": "score", "joined": "joined", "seen": "seen"}},
    {"label": "Product", "table": "products", "key": ["sku"], "acl": True,
     "properties": {"title": "title", "price": "price", "category": "category"}},
    {"label": "Store", "table": "stores", "key": ["region", "code"], "acl": True,
     "properties": {"name": "name"}},
]
EDGES = [
    {"type": "BOUGHT", "table": "order_lines", "key": ["line_id"], "properties": {"qty": "qty", "note": "note"},
     "source": {"label": "Customer", "columns": ["customer_id"]}, "target": {"label": "Product", "columns": ["sku"]}},
    {"type": "VISITED", "table": "visits", "key": ["customer_id", "region", "code", "visit_no"],
     "properties": {"minutes": "minutes"},
     "source": {"label": "Customer", "columns": ["customer_id"]},
     "target": {"label": "Store", "columns": ["region", "code"]}},
]
DDL = """
CREATE TABLE customers(customer_id BIGINT, name VARCHAR, city VARCHAR, age INTEGER, active BOOLEAN,
  score DOUBLE, joined DATE, seen TIMESTAMPTZ, acl_allow VARCHAR[], acl_deny VARCHAR[]);
CREATE TABLE products(sku VARCHAR, title VARCHAR, price DOUBLE, category VARCHAR, acl_allow VARCHAR[], acl_deny VARCHAR[]);
CREATE TABLE stores(region VARCHAR, code INTEGER, name VARCHAR, acl_allow VARCHAR[], acl_deny VARCHAR[]);
CREATE TABLE order_lines(line_id BIGINT, customer_id BIGINT, sku VARCHAR, qty INTEGER, note VARCHAR);
CREATE TABLE visits(customer_id BIGINT, region VARCHAR, code INTEGER, visit_no INTEGER, minutes DOUBLE);
"""


# ---------------------------------------------------------------- normaliser

def node_key(node):
    """Labels and every property (differential.py compares labels and entity_id only)."""
    return ("node", tuple(sorted(node.labels)), node.get("entity_id"),
            tuple(sorted((k, norm(v)) for k, v in node.items())))


def norm(value, drop_rel_props=()):
    """differential.py's normaliser, except that nodes carry their properties; `drop_rel_props`
    removes oracle-only relationship properties (R4)."""
    def go(v):
        return norm(v, drop_rel_props)
    if isinstance(value, Node):
        return node_key(value)
    if isinstance(value, Relationship):
        return ("rel", value.type, tuple(sorted((k, go(v)) for k, v in value.items() if k not in drop_rel_props)))
    if isinstance(value, GraphPath):
        return ("path", tuple(node_key(n) for n in value.nodes), tuple(go(r) for r in value.relationships))
    if isinstance(value, float):
        return ("float", round(value, 6))
    if isinstance(value, bool):
        return ("bool", value)
    if isinstance(value, int):
        return ("int", value)
    if isinstance(value, list):
        # keys(r) of an oracle relationship also lists the oracle-only properties; no fixture
        # holds a string list value with such a name.
        return ("list", tuple(go(v) for v in value if not (isinstance(v, str) and v in drop_rel_props)))
    if isinstance(value, dict):
        return ("map", tuple(sorted((k, go(v)) for k, v in value.items())))
    return value


def entity_id(key):
    """The canonical entity id of `mapping::entity_id`: one key is its text, several a compact JSON array."""
    if len(key) == 1 and isinstance(key[0], str):
        return key[0]
    if len(key) == 1 and isinstance(key[0], (bool, int)):
        return str(key[0]).lower() if isinstance(key[0], bool) else str(key[0])
    return json.dumps(list(key), separators=(",", ":"), ensure_ascii=False)


# ---------------------------------------------------------------- data

def dataset(seed=11):
    rng = random.Random(seed)
    names = ["Ana", "José", "Zoë", "李雷", "Ana", "Bo", "Ünal", "Cy"]
    cities = ["São Paulo", "Rio", "Curitiba", None]
    customers = []
    for i in range(1, 41):
        n = rng.choice(["a", "b", "ab", None, "a-deny"]) if i % 7 else None
        allow = {"a": ["user:a"], "b": ["user:b"], "ab": ["user:a", "user:b"], "a-deny": ["user:a"], None: None}[n]
        deny = ["user:a"] if n == "a-deny" else (["user:b"] if n is None and i % 2 else None)
        customers.append({
            "customer_id": i, "name": names[i % len(names)], "city": cities[i % len(cities)],
            "age": None if i % 9 == 0 else 18 + (i * 7) % 50, "active": None if i % 11 == 0 else i % 3 != 0,
            "score": round(rng.random() * 100, 3), "joined": f"2024-{1 + i % 12:02d}-{1 + i % 28:02d}",
            # The text the virtual graph returns: UTC with `Z`, no trailing fraction zeros.
            "seen": None if i % 5 == 0 else f"2024-{1 + i % 12:02d}-{1 + i % 27:02d}T{i % 24:02d}:{i % 60:02d}:07"
                                            f"{'.25' if i % 3 == 0 else ''}Z",
            "acl_allow": allow, "acl_deny": deny})
    products = []
    for i in range(12):
        n = rng.choice(["a", "b", "ab", None])
        products.append({
            "sku": f"sku-{i:02d}" if i % 5 else f"é:{i}\"", "title": f"Item {i}",
            "price": None if i == 3 else round(rng.uniform(1, 90), 2), "category": ["tool", "toy", None][i % 3],
            "acl_allow": {"a": ["user:a"], "b": ["user:b"], "ab": ["user:a", "user:b"], None: None}[n],
            "acl_deny": None})
    stores = [{"region": r, "code": c, "name": f"Store {r}{c}", "acl_allow": a, "acl_deny": None}
              for (r, c), a in zip([("norte", 1), ("norte", 2), ("sul", 1), ("são paulo", 10), ("oeste", 7)],
                                   [["user:a"], ["user:b"], None, ["user:a", "user:b"], ["user:a"]])]
    lines = []
    for ln in range(1, 151):
        lines.append({"line_id": ln, "customer_id": rng.randint(1, 40), "sku": rng.choice(products)["sku"],
                      "qty": rng.randint(1, 5), "note": None if ln % 4 else f"n{ln}"})
    lines += [{"line_id": 151, "customer_id": 1, "sku": products[1]["sku"], "qty": 1, "note": None},
              {"line_id": 152, "customer_id": 1, "sku": products[1]["sku"], "qty": 2, "note": None},  # repeated pair
              {"line_id": 153, "customer_id": 999, "sku": products[0]["sku"], "qty": 1, "note": "dangling source"},
              {"line_id": 154, "customer_id": 2, "sku": "no-such-sku", "qty": 1, "note": "dangling target"},
              {"line_id": 155, "customer_id": None, "sku": products[0]["sku"], "qty": 1, "note": "null source"}]
    visits = []
    for _ in range(50):
        s = rng.choice(stores)
        visits.append({"customer_id": rng.randint(1, 40), "region": s["region"], "code": s["code"],
                       "visit_no": len(visits), "minutes": round(rng.random() * 60, 1)})
    visits.append({"customer_id": 3, "region": "ghost", "code": 1, "visit_no": 99, "minutes": 1.0})  # dangling
    return {"customers": customers, "products": products, "stores": stores, "order_lines": lines, "visits": visits}


def write_source(path, data, ddl=None):
    import duckdb  # imported here so the unit tests need no DuckDB
    con = duckdb.connect(str(path))
    con.execute(ddl or DDL)
    for table, rows in data.items():
        if rows:
            cols = list(rows[0])
            con.executemany(f"INSERT INTO {table} VALUES ({','.join('?' * len(cols))})", [[r[c] for c in cols] for r in rows])
    con.close()


def add_keyless_rows(path, fx):
    """Copies of real rows with a NULL in one key column. They are no nodes and no relationships: the oracle
    never gets them, so a path of the virtual graph that reads one differs from it."""
    import duckdb
    con = duckdb.connect(str(path))
    for spec in fx.nodes + fx.edges:
        keyed = " AND ".join(f'"{k}" IS NOT NULL' for k in spec["key"])
        for k in spec["key"]:
            con.execute(f'INSERT INTO "{spec["table"]}" SELECT * REPLACE (NULL AS "{k}") FROM "{spec["table"]}" '
                        f"WHERE {keyed} LIMIT 5")
    con.close()


def acl_columns(spec):
    return spec.get("acl_columns", ("acl_allow", "acl_deny"))


def mapping_json(path, governed=True, fx=None, cache=False):
    """The governed mapping reads the ACL columns; the ungoverned one declares none."""
    fx = fx or SHOP
    table = getattr(fx, "qualify", lambda t: t)  # a directory source names `file.graph.view`
    nodes = [{"label": n["label"], "table": table(n["table"]), "key": n["key"], "properties": n["properties"],
              **({"acl": dict(zip(("allow", "deny"), acl_columns(n)))} if n["acl"] and governed else {})}
             for n in fx.nodes]
    return {"version": "1", "source": {"kind": "duckdb", "path": str(path)}, "governed": governed,
            **({"cache": True} if cache else {}),
            "nodes": nodes, "edges": [dict(e, table=table(e["table"])) for e in fx.edges]}


def exposed(spec):
    """Declared properties plus key columns under their own name (design: key columns are ordinary properties)."""
    props = dict(spec["properties"])
    for k in spec["key"]:
        if k != "entity_id":  # the stored graph's own identity property
            props.setdefault(k, k)
    return props


def scalar_type(duck_type):
    """The scalar type the virtual graph declares for a source column (lists and others: none)."""
    t = duck_type.upper()
    if t == "BOOLEAN":
        return "boolean"
    if t in ("TINYINT", "SMALLINT", "INTEGER", "BIGINT", "UTINYINT", "USMALLINT", "UINTEGER", "UBIGINT"):
        return "integer"
    if t in ("FLOAT", "DOUBLE"):
        return "float"
    if t in ("VARCHAR", "DATE", "TIMESTAMP", "TIMESTAMP WITH TIME ZONE", "TIMESTAMP_S", "TIMESTAMP_MS", "TIMESTAMP_NS"):
        return "string"
    return None


def source_types(path, fx):
    """{table: {column: scalar type}} of the fixture's tables, read from the source file."""
    import duckdb
    con = duckdb.connect(str(path), read_only=True)
    try:
        return {t: {name: scalar_type(kind) for name, kind, *_ in con.execute(f"DESCRIBE {t}").fetchall()}
                for t in [x["table"] for x in fx.nodes + fx.edges]}
    finally:
        con.close()


def typed(spec, types):
    """`property_types` of the oracle, matching the virtual graph's column types."""
    by_column = (types or {}).get(spec["table"], {})
    return {p: by_column[c] for p, c in exposed(spec).items() if by_column.get(c)}


def oracle_ontology(fx=None, types=None):
    fx = fx or SHOP
    return {"version": "1",
            "nodes": [{"label": n["label"], "properties": list(exposed(n)), "property_types": typed(n, types)}
                      for n in fx.nodes],
            "edges": [{"type": e["type"], "from": {"label": e["source"]["label"]}, "to": {"label": e["target"]["label"]},
                       "properties": ["edge_key"] + list(exposed(e)), "property_types": typed(e, types),
                       "merge_key_fields": ["edge_key"]}
                      for e in fx.edges]}


def oracle_statements(data, governed=True, fx=None):
    """(cypher, rows) statements loading the oracle graph; on a governed oracle the last stamps ACLs
    (Ruling R10: NULL allow => none)."""
    fx = fx or SHOP
    statements, ids, acls = [], {}, []
    for n in fx.nodes:
        rows, known = [], set()
        for r in data[n["table"]]:
            eid = entity_id([r[k] for k in n["key"]])
            known.add(eid)
            rows.append({"entity_id": eid, **{p: r[c] for p, c in exposed(n).items()}})
            allow, deny = acl_columns(n)
            if n["acl"] and r[allow] is not None:
                acls.append({"label": n["label"], "entityId": eid, "allow": r[allow], "deny": r[deny] or []})
        ids[n["label"]] = known
        sets = ", ".join(f"n.{p} = r.{p}" for p in exposed(n))
        statements.append((f"UNWIND $rows AS r MERGE (n:{n['label']} {{entity_id: r.entity_id}}) SET {sets}", rows))
    for e in fx.edges:
        rows = []
        for r in data[e["table"]]:
            src = [r[c] for c in e["source"]["columns"]]
            dst = [r[c] for c in e["target"]["columns"]]
            if None in src or None in dst:
                continue
            s, t = entity_id(src), entity_id(dst)
            if s not in ids[e["source"]["label"]] or t not in ids[e["target"]["label"]]:
                continue
            rows.append({"s": s, "t": t, "edge_key": entity_id([r[k] for k in e["key"]]),
                         **{p: r[c] for p, c in exposed(e).items()}})
        sets = ", ".join(f"e.{p} = r.{p}" for p in exposed(e))
        statements.append((f"UNWIND $rows AS r MATCH (a:{e['source']['label']} {{entity_id: r.s}}), "
                           f"(b:{e['target']['label']} {{entity_id: r.t}}) "
                           f"MERGE (a)-[e:{e['type']} {{edge_key: r.edge_key}}]->(b) SET {sets}", rows))
    if governed:
        statements.append(("CALL db.setNodeAcls($rows) YIELD updated RETURN updated", acls))
    return statements


def load_oracle(session, data, governed=True, fx=None):
    """Load the oracle; returns (ACL entries sent, `updated` reported by db.setNodeAcls)."""
    sent = updated = 0
    for query, rows in oracle_statements(data, governed, fx):
        for start in range(0, len(rows), 200):
            result = session.run(query, rows=rows[start:start + 200])
            if "setNodeAcls" in query:
                sent += len(rows[start:start + 200])
                updated += sum(r["updated"] for r in result)
            else:
                result.consume()
    return sent, updated


# ---------------------------------------------------------------- corpus

C = "MATCH (c:Customer)"
CANARY_QUERY = "MATCH (c:Customer) RETURN count(c) AS n"
# An optional fourth element names an error code both graphs must return (an expected error on both sides).
IN_SCOPE = [  # (ordered, query, params), rewritten from differential.py QUERIES plus virtual-specific cases
    (False, "MATCH (c:Customer) RETURN count(c) AS n", {}),
    (True, "MATCH (c:Customer) RETURN c.entity_id AS id, c.name AS name, c.age AS age ORDER BY id LIMIT 25", {}),
    (True, "MATCH (c:Customer) WHERE c.entity_id > $after RETURN c.entity_id AS id ORDER BY id LIMIT 10", {"after": "2"}),
    (False, "MATCH (c:Customer {name: $name}) RETURN c.entity_id, c.age", {"name": "Ana"}),
    (False, "MATCH (c:Customer) WHERE c.entity_id IN $ids RETURN c.name", {"ids": ["1", "2", "40", "nope"]}),
    (False, "MATCH (c:Customer) WHERE c.name IN $names RETURN c.entity_id", {"names": ["José", "李雷", "x"]}),
    (False, "MATCH (c:Customer) WHERE c.age >= 30 AND c.age < 45 RETURN c.entity_id", {}),
    (False, "MATCH (c:Customer) WHERE c.score > 60.5 RETURN c.entity_id, c.score", {}),
    (False, "MATCH (c:Customer) WHERE c.name STARTS WITH 'Z' OR c.name ENDS WITH 'l' RETURN c.entity_id", {}),
    (False, "MATCH (c:Customer) WHERE c.city CONTAINS 'o' RETURN c.entity_id", {}),
    (False, "MATCH (c:Customer) WHERE c.age IS NULL RETURN count(*) AS c", {}),
    (False, "MATCH (c:Customer) WHERE c.city IS NOT NULL AND NOT c.active RETURN count(*) AS c", {}),
    (False, "MATCH (c:Customer) WHERE c.age > 40 XOR c.active RETURN count(*) AS c", {}),
    (False, "MATCH (p:Product) RETURN p.category AS cat, count(*) AS n, min(p.price) AS lo, max(p.price) AS hi, sum(p.price) AS s", {}),
    (False, "MATCH (p:Product) RETURN p.category AS cat, avg(p.price) AS avg_price", {}),
    # Numeric functions, as the stored engine: a float result, round half up (x.5 toward +inf).
    (False, "MATCH (c:Customer) RETURN c.entity_id AS id, round(c.score) AS r, round(c.score, 1) AS r1, "
            "round(c.age / 2.0) AS half, round(-c.age / 2.0) AS nhalf, round(c.age) AS ri, ceil(c.score) AS ce, "
            "floor(c.age) AS fl, sign(c.age - 40) AS sg, sign(c.score - 50.0) AS sf, sqrt(c.score) AS sq, "
            "abs(c.age - 40) AS ab", {}),
    (False, "MATCH (p:Product) RETURN p.category AS cat, round(sum(p.price) * 100) / 100 AS s, round(avg(p.price), 2) AS a, "
            "ceil(max(p.price)) AS hi, floor(min(p.price)) AS lo", {}),
    (False, "MATCH (:Customer)-[:BOUGHT]->(p:Product) RETURN count(*) AS pairs", {}),
    (True, "MATCH (:Customer)-[:BOUGHT]->(p:Product) RETURN p.title AS t, count(*) AS n ORDER BY n DESC, t LIMIT 3", {}),
    (True, "MATCH (c:Customer)-[:VISITED]->(s:Store) RETURN s.name AS store, count(c) AS visitors ORDER BY visitors DESC, store", {}),
    (False, "MATCH (c:Customer {entity_id: '1'})-[:BOUGHT]->(p) RETURN p.entity_id", {}),
    (False, "MATCH (c:Customer {entity_id: '1'})-[r:BOUGHT]->(p) RETURN p.entity_id AS sku, count(*) AS n, sum(r.qty) AS q", {}),
    (False, "MATCH (c:Customer {entity_id: '1'})-[:BOUGHT]->()<-[:BOUGHT]-(o) RETURN DISTINCT o.entity_id", {}),
    (False, "MATCH (a:Customer)-[:BOUGHT]->(p:Product)<-[:BOUGHT]-(b:Customer) WHERE a.entity_id = '3' RETURN b.entity_id", {}),
    (False, "MATCH (c:Customer) OPTIONAL MATCH (c)-[:BOUGHT]->(p:Product) RETURN p.category AS cat, count(c) AS n", {}),
    (False, "MATCH (c:Customer) WHERE c.entity_id < '20' OPTIONAL MATCH (c)-[:VISITED]->(s) RETURN c.entity_id, count(s) AS visits", {}),
    (False, "MATCH (c:Customer) WHERE c.entity_id < '20' OPTIONAL MATCH (c)-[b:BOUGHT]->(p) RETURN c.entity_id, p.title, b.qty", {}),
    (False, "MATCH (c:Customer)-[:BOUGHT]->(p:Product) WITH p, count(c) AS buyers WHERE buyers >= 5 RETURN p.entity_id, buyers", {}),
    (True, "MATCH (c:Customer)-[:BOUGHT]->(p) WITH c, collect(p.title) AS items WHERE size(items) > 2 RETURN c.entity_id AS id, size(items) AS n ORDER BY id LIMIT 10", {}),
    (False, "MATCH (c:Customer) WITH c.city AS city, avg(c.age) AS a RETURN city, a", {}),
    (False, "MATCH (s:Store) WITH s ORDER BY s.entity_id LIMIT 3 MATCH (s)<-[:VISITED]-(c) RETURN s.entity_id, count(c) AS n", {}),
    (False, "MATCH (c:Customer) WHERE c.entity_id < '10' RETURN c.entity_id, CASE WHEN c.age >= 50 THEN 'senior' WHEN c.age >= 30 THEN 'adult' ELSE 'young' END AS band", {}),
    (False, "MATCH (c:Customer) WHERE c.entity_id < '10' RETURN c.entity_id, CASE c.city WHEN 'São Paulo' THEN 1 WHEN 'Rio' THEN 2 ELSE 0 END AS code", {}),
    (False, "MATCH (c:Customer) WHERE c.entity_id < '10' RETURN c.entity_id, c.name + ' / ' + coalesce(c.city, '?') AS label, size(c.name) AS len", {}),
    (False, "MATCH (c:Customer) WHERE c.entity_id < '10' RETURN c.entity_id, c.age * 2 + 1 AS a, c.age / 7 AS b, c.age % 7 AS m, toFloat(c.age) / 4 AS d", {}),
    (False, "MATCH (c:Customer) WHERE c.entity_id < '10' RETURN toLower(c.name) AS a, toString(c.age) AS b, trim(' x ') AS d", {}),
    (False, "MATCH (c:Customer) WHERE c.entity_id < '10' RETURN c.entity_id, replace(c.name, 'a', '_') AS e, ltrim('  x ') AS l, rtrim(' x  ') AS r, trim(c.name) AS t", {}),
    (False, "MATCH (c:Customer) RETURN count(DISTINCT c.city) AS cities", {}),
    (True, "MATCH (c:Customer) RETURN DISTINCT c.city AS city ORDER BY city", {}),
    (True, "MATCH (c:Customer) RETURN c.entity_id AS id ORDER BY c.score DESC, id SKIP 5 LIMIT 5", {}),
    (True, "MATCH (c:Customer) RETURN c.entity_id AS id, c.age AS age ORDER BY age, id", {}),
    (True, "MATCH (c:Customer) RETURN c.entity_id AS id, c.age AS age ORDER BY age DESC, id", {}),
    (False, "MATCH (c:Customer) WHERE c.entity_id < '4' RETURN c", {}),
    (False, "MATCH (c:Customer {entity_id: '1'})-[r:BOUGHT]->(p) RETURN r", {}),
    (False, "MATCH (c:Customer) WHERE c.age > 60 RETURN c.entity_id AS id UNION MATCH (p:Product) WHERE p.price < 10 RETURN p.entity_id AS id", {}),
    (False, "MATCH (c:Customer) WHERE c.entity_id < '4' RETURN c.entity_id AS id UNION ALL MATCH (c:Customer) WHERE c.entity_id < '3' RETURN c.entity_id AS id", {}),
    (False, "MATCH (p:Product) WHERE p.category IN ['tool', 'toy'] AND p.price >= 20 RETURN p.category, count(*) AS n", {}),
    (False, "MATCH (c:Customer)-[b:BOUGHT]->(p:Product) WHERE b.qty > 3 RETURN count(*) AS c, min(b.qty) AS first", {}),
    (False, "MATCH (c:Customer)-[b:BOUGHT {qty: 2}]->(p) RETURN count(*) AS c", {}),
    (False, "MATCH (c:Customer)-[v:VISITED]->(s:Store {region: 'norte'}) RETURN s.entity_id, v.minutes", {}),
    (False, "MATCH (s:Store) RETURN s.entity_id, s.name", {}),
    (False, "MATCH (c:Customer) RETURN c.active AS active, count(*) AS c, sum(CASE WHEN c.age > 40 THEN 1 ELSE 0 END) AS older", {}),
    (False, "MATCH (c:Customer) WHERE c.joined >= '2024-06-01' RETURN count(*) AS n, min(c.joined) AS first", {}),
    (False, "MATCH (c:Customer {entity_id: '1'}) RETURN 1 + 2 * 3 AS a, 7 / 2 AS b, 7.0 / 2 AS c, 'x' + 'y' AS d, 1 = 1.0 AS e, null = null AS f, 'a' < 'b' AS g", {}),
    # Virtual-specific: repeated pairs, NULL ordering, aggregates of no rows, invisible OPTIONAL targets.
    (False, "MATCH (c:Customer {entity_id: '1'})-[r:BOUGHT]->(p:Product {entity_id: 'sku-01'}) RETURN r.qty AS q", {}),
    (False, "MATCH (c:Customer)-[:BOUGHT]->(p:Product) WITH c, p, count(*) AS n WHERE n > 1 RETURN c.entity_id, p.entity_id, n", {}),
    (True, "MATCH (c:Customer) RETURN c.city AS city, c.entity_id AS id ORDER BY city DESC, id LIMIT 12", {}),
    (False, "MATCH (c:Customer) WHERE c.age > 1000 RETURN sum(c.age) AS s, collect(c.name) AS names, count(*) AS n, min(c.age) AS lo, avg(c.age) AS a", {}),
    (False, "MATCH (c:Customer) WHERE c.age > 1000 RETURN c.city AS city, count(*) AS n", {}),
    (False, "MATCH (c:Customer {entity_id: '1'}) OPTIONAL MATCH (c)-[:VISITED]->(s:Store {name: 'nope'}) RETURN c.entity_id, s.name", {}),
    (False, "MATCH (c:Customer) OPTIONAL MATCH (c)-[:BOUGHT]->(p:Product) WHERE p.price > 1000 RETURN c.entity_id, p.entity_id", {}),
    (False, "MATCH (c:Customer) WHERE c.age = $v RETURN count(*) AS n", {"v": "x"}),
    (False, "MATCH (c:Customer) WHERE c.name = $v RETURN count(*) AS n", {"v": 5}),
    (False, "MATCH (c:Customer) WHERE c.entity_id = $v RETURN count(*) AS n", {"v": 1}),
    (False, "MATCH (c:Customer) WHERE c.score > $v RETURN count(*) AS n", {"v": 50}),
    (False, "MATCH (c:Customer) WHERE c.active = $v RETURN count(*) AS n", {"v": "true"}),
    (False, "MATCH (c:Customer) WHERE c.age IN $v RETURN count(*) AS n", {"v": [30, "x", None]}),
    # Unmatched OPTIONAL MATCH variables are null in every function and label test.
    (False, "MATCH (c:Customer) WHERE c.entity_id < '20' OPTIONAL MATCH (c)-[b:BOUGHT]->(p:Product {category: 'toy'}) "
            "RETURN c.entity_id, labels(p) AS l, type(b) AS t, p:Product AS isp, p.entity_id AS pid", {}),
    (False, "MATCH (c:Customer {entity_id: '1'}) OPTIONAL MATCH (c)-[v:VISITED]->(s:Store {name: 'nope'}) "
            "RETURN labels(s) AS l, type(v) AS t, s.entity_id AS sid, s:Store AS iss", {}),
    # Dates and UTC timestamps are ISO-8601 strings everywhere.
    (False, "MATCH (c:Customer) WHERE c.joined STARTS WITH '2024-0' RETURN c.entity_id, toLower(c.joined) AS j", {}),
    (False, "MATCH (c:Customer) WHERE c.seen >= '2024-06' RETURN c.entity_id, c.seen", {}),
    (False, "MATCH (c:Customer) RETURN max(c.seen) AS last, min(c.seen) AS first, count(c.seen) AS n", {}),
    (False, "MATCH (c:Customer) WHERE c.seen ENDS WITH '.25Z' RETURN c.entity_id, size(c.seen) AS len", {}),
    # Names that differ only by case.
    (False, "MATCH (c:Customer {entity_id: '1'}), (C:Customer {entity_id: '2'}) WITH c, C RETURN c.name, C.name", {}),
    (False, "MATCH (c:Customer) WHERE c.entity_id < '5' WITH c.name AS n, c.city AS N RETURN n, N", {}),
    (False, "MATCH (c:Customer {entity_id: '1'}) OPTIONAL MATCH (c)-[b:BOUGHT]->(p:Product), (c)-[B:BOUGHT]->(P:Product) "
            "WHERE b.qty < B.qty RETURN p.entity_id, P.entity_id, b.qty, B.qty", {}),
    # Rewritten from the differential.py queries the first pass left out.
    (False, "MATCH (c:Customer) WHERE c:Customer AND NOT c:Product RETURN count(c) AS c", {}),
    (False, "MATCH (c:Customer {entity_id: '7'}) WITH c RETURN c AS a, null AS r, null AS b", {}),
    (False, "MATCH (c:Customer)-[r:BOUGHT]->(p) WHERE c.entity_id < '3' RETURN r, c.entity_id AS src, p.entity_id AS dst", {}),
    (False, "MATCH (:Customer)-[:BOUGHT]->(:Product) RETURN 1 AS ok LIMIT 1", {}),
    (False, "MATCH (c:Customer) WHERE c.entity_id < '4' RETURN *", {}),
    (False, "MATCH (s:Store) RETURN s", {}),
    (False, "MATCH (p:Product) RETURN p", {}),
    # Phase 1: undirected typed relationships, labels() forms, label inference.
    (False, "MATCH (c:Customer {entity_id: '1'})-[:BOUGHT]-(x) RETURN x.entity_id", {}),
    (False, "MATCH (p:Product)-[r:BOUGHT]-(c) WHERE p.entity_id = 'sku-01' RETURN c.entity_id, r.qty", {}),
    (False, "MATCH (c:Customer)-[:VISITED]-(s:Store {region: 'norte'}) RETURN s.entity_id, count(*) AS n", {}),
    (False, "MATCH (a)-[:VISITED]->(b) RETURN labels(a)[0] AS a, labels(b)[0] AS b, count(*) AS n", {}),
    (False, "MATCH (c:Customer) WHERE c.entity_id < '4' RETURN labels(c) AS l, 'Customer' IN labels(c) AS i, labels(c)[0] AS f", {}),
    # Phase 3: untyped, multi-type and unlabeled patterns (a union of table combinations).
    (False, "MATCH (n) RETURN count(n) AS n", {}),
    (False, "MATCH (n) RETURN labels(n) AS l, count(*) AS c", {}),
    (False, "MATCH ()-[r]->() RETURN type(r) AS t, count(*) AS c", {}),
    (False, "MATCH (a)-[:BOUGHT]-(b) RETURN count(*) AS c", {}),
    (False, "MATCH (c:Customer {entity_id: '1'})-[r]->(x) RETURN type(r)", {}),
    (False, "MATCH (c:Customer {entity_id: '1'})-[:BOUGHT|VISITED]->(x) RETURN x.entity_id", {}),
    (False, "MATCH (c:Customer {entity_id: '5'})-[:BOUGHT]-(x) RETURN x.entity_id", {}),
    (False, "MATCH (c:Customer {entity_id: '5'})-[r]->(x) RETURN type(r) AS t, labels(x) AS l, count(*) AS c", {}),
    (False, "MATCH (c:Customer {entity_id: '5'})--(x) RETURN count(x) AS c", {}),
    (False, "MATCH (e:Customer {entity_id: '7'}) WITH e MATCH (e)-[r]-(neighbor) RETURN e, r, neighbor", {}),
    (False, "MATCH (e:Customer {entity_id: '7'}) WITH e OPTIONAL MATCH (e)-[r:BOUGHT|VISITED]-(neighbor) "
            "WHERE NOT neighbor:Store RETURN e AS a, r AS r, neighbor AS b", {}),
    (True, "MATCH (e:Customer {entity_id: '7'}) WITH e MATCH (e)-[r]-(n) WHERE NOT n:Store "
           "RETURN type(r) AS rel, labels(n)[0] AS label, count(*) AS c ORDER BY c DESC, rel, label", {}),
    (True, "MATCH (e:Customer {entity_id: '7'})-[]-(m)-[r2]-(n) WHERE NOT m:Store AND n.entity_id <> e.entity_id "
           "RETURN labels(m)[0] AS via, type(r2) AS rel, labels(n)[0] AS label, count(*) AS c ORDER BY c DESC, via, rel, label", {}),
    (False, "MATCH (n) WHERE any(lbl IN labels(n) WHERE lbl IN $types) AND n.missing IS NULL RETURN count(n) AS c",
     {"types": ["Customer", "Store"]}),
    (False, "MATCH (n) WHERE NOT 'Customer' IN labels(n) RETURN count(n) AS c", {}),
    (False, "MATCH (n:Customer)-[r]->(m) RETURN count(r) AS c", {}),
    (False, "MATCH (e:Customer {entity_id: $id})-[r]-(n) RETURN type(r) AS t, labels(n)[0] AS l, count(*) AS c", {"id": "1"}),
    (False, "MATCH (e:Customer {entity_id: $id})-[]-(m)-[r2]-(n) "
            "RETURN labels(m)[0] AS via, type(r2) AS rel, labels(n)[0] AS label, count(*) AS c", {"id": "3"}),
    (False, "MATCH (n) WHERE any(lbl IN labels(n) WHERE lbl IN $types) RETURN n", {"types": ["Product", "Store"]}),
    (False, "MATCH (a)-[r]->(b) WHERE a.entity_id IN $ids AND b.entity_id IN $ids RETURN r",
     {"ids": ["1", "2", "3", "4", "sku-01", "sku-02", '["norte",1]', '["sul",1]']}),
    (False, "MATCH (n {entity_id: $id}) RETURN n", {"id": "7"}),
    (False, "MATCH (n {entity_id: $id}) RETURN n, labels(n) AS l", {"id": '["são paulo",10]'}),
    (False, "MATCH (c:Customer) WHERE c.entity_id < '13' OPTIONAL MATCH (c)-[r]-(x) RETURN c.entity_id AS c, type(r) AS t, x, r", {}),
    (False, "MATCH (c:Customer) WHERE c.entity_id < '13' OPTIONAL MATCH (c)<-[r]-(x) RETURN c.entity_id AS c, r, x", {}),
    (False, "MATCH (c:Customer)-[r:BOUGHT|VISITED]->(x) WHERE c.entity_id < '2' RETURN r, x", {}),
    (False, "MATCH (n) WHERE n.entity_id IN $ids WITH n MATCH (n)-[r]-(m) RETURN n.entity_id AS a, type(r) AS t, m.entity_id AS b",
     {"ids": ["2", "sku-01", '["norte",2]']}),
    (False, "MATCH (c:Customer)-[]-(n) RETURN count(DISTINCT n) AS k, count(n) AS c", {}),
    (False, "MATCH (n) WITH n WHERE n.name IS NOT NULL RETURN labels(n)[0] AS l, n.name AS name, n.entity_id AS id", {}),
    (False, "MATCH (a {entity_id: '1'})-[]-(b)-[]-(c {entity_id: '1'})-[]-(d) RETURN count(*) AS c, count(DISTINCT d) AS k", {}),
    # Anonymous unions, and labels or types the mapping does not declare (they match nothing).
    (False, "MATCH ()-[]-() RETURN count(*) AS c", {}),
    (False, "MATCH ()-->() RETURN count(*) AS c", {}),
    (False, "MATCH ()--() WITH 1 AS x RETURN count(x) AS c", {}),
    (False, "MATCH (a)-[:NOPE]->(b) RETURN count(*) AS c", {}),
    (False, "MATCH (a:Customer)-[r:NOPE]->(b) RETURN r", {}),
    (False, "MATCH (c:Customer)-[r:BOUGHT|NOPE]->(p) RETURN count(r) AS c", {}),
    (False, "MATCH (c:Customer)-[r:NOPE|ALSO_NOPE]->(p) RETURN count(r) AS c", {}),
    (False, "MATCH (n:Nope) RETURN n", {}),
    (False, "MATCH (n:Nope) RETURN count(n) AS c", {}),
    (False, "MATCH (c:Customer)-[r:BOUGHT]->(p:Nope) RETURN count(r) AS c", {}),
    (False, "MATCH (c:Customer) WHERE c.entity_id < '13' OPTIONAL MATCH (c)-[r:NOPE|VISITED]->(s) RETURN c.entity_id AS c, r, s", {}),
    (False, "MATCH (c:Customer) OPTIONAL MATCH (c)-[r:NOPE]->(p:Nope) RETURN count(c) AS c, count(r) AS r", {}),
    # 12 combinations of 9 table references (108), near the budget of 150.
    (False, "MATCH (a {entity_id: '1'})-[]-(b)-[]-(c)-[]-(d)-[]-(e) RETURN a, b, c, d, e", {}),
    # Phase 5: keys() and node / relationship identity comparison.
    (False, "MATCH (c:Customer) RETURN c.entity_id AS id, keys(c) AS k", {}),
    (False, "MATCH (c:Customer) WHERE c.__schema_marker IS NULL RETURN count(keys(c)) AS n", {}),
    (True, "MATCH (c:Customer) WHERE c.__schema_marker IS NULL RETURN keys(c) AS k ORDER BY c.entity_id LIMIT 1", {}),
    (False, "MATCH ()-[r:BOUGHT]->() RETURN r.edge_id AS id, keys(r) AS k", {}),
    (True, "MATCH ()-[r:VISITED]->() RETURN keys(r) AS k ORDER BY r.customer_id, r.region, r.code, r.visit_no LIMIT 5", {}),
    (False, "MATCH (n) RETURN labels(n)[0] AS l, n.entity_id AS id, keys(n) AS k", {}),
    (False, "MATCH (c:Customer {entity_id: '1'})-[r]-(x) RETURN type(r) AS t, keys(r) AS kr, keys(x) AS kx", {}),
    (False, "MATCH (c:Customer) WHERE c.entity_id < '13' OPTIONAL MATCH (c)-[r:VISITED]->(s:Store) RETURN c.entity_id AS id, keys(s) AS ks, keys(r) AS kr", {}),
    (False, "MATCH (e:Customer {entity_id: '7'})-[]-(mid)-[]-(neighbor) WHERE NOT mid:Store AND NOT neighbor:Store AND neighbor <> e "
            "RETURN labels(mid)[0] AS via, labels(neighbor)[0] AS l, neighbor.entity_id AS id", {}),
    (False, "MATCH (a)-[r]-(b) WHERE a = b RETURN count(*) AS c", {}),
    (False, "MATCH (a)-[r]-(b) WHERE a <> b RETURN count(*) AS c", {}),
    (False, "MATCH (a:Customer)-[r:BOUGHT]->(p:Product) RETURN a = p AS ap, a <> p AS nap, r = r AS rr, r <> a AS ra, a = null AS an, p <> 1 AS p1 LIMIT 5", {}),
    # ORDER BY a constant (a missing property, a literal, a parameter) is a no-op.
    (True, "MATCH (c:Customer) RETURN c.entity_id AS id ORDER BY c.missing, id LIMIT 5", {}),
    (True, "MATCH (c:Customer) RETURN c.entity_id AS id ORDER BY $k, 'x', null, true, id DESC LIMIT 5", {"k": 1}),
    (True, "MATCH (c:Customer) WITH c ORDER BY c.missing, $k, c.entity_id DESC LIMIT 3 RETURN c.entity_id AS id ORDER BY id",
     {"k": "x"}),
    # LIMIT with whole entities reads their properties after the limit (late fetch).
    (True, "MATCH (c:Customer) RETURN c ORDER BY c.entity_id LIMIT 5", {}),
    (True, "MATCH (c:Customer) RETURN c.city AS city, c ORDER BY city DESC, c.entity_id SKIP 2 LIMIT $n", {"n": 4}),
    (True, "MATCH (s:Store) RETURN s ORDER BY s.name, s.entity_id LIMIT 3", {}),
    (True, "MATCH (c:Customer) OPTIONAL MATCH (c)-[:VISITED]->(s:Store) WITH c, count(s) AS n "
           "RETURN c, n ORDER BY n DESC, c.entity_id SKIP 1 LIMIT 4", {}),
    (True, "MATCH (n) RETURN n, labels(n)[0] AS l ORDER BY l, n.entity_id LIMIT 7", {}),
    (False, "MATCH (c:Customer) WHERE c.entity_id < '13' OPTIONAL MATCH (c)-[r:VISITED]->(s:Store) RETURN c, r, s LIMIT 500", {}),
    (False, "MATCH (c:Customer {entity_id: '7'})-[r]-(x) RETURN r, x LIMIT 500", {}),
    # List and map values: DuckDB LIST when the items share a type, else a positional STRUCT.
    (False, "MATCH (c:Customer) WHERE c.entity_id < '13' RETURN c.entity_id AS id, [c.name, c.age] AS pair, "
            "[c.age, 1] AS ints, size([c.name, c.age]) AS n, [c.age, c.score][0] AS first, {name: c.name, age: c.age} AS m", {}),
    (True, "MATCH (:Customer)-[:BOUGHT]->(p:Product) WITH p.entity_id AS id, count(*) AS n ORDER BY n DESC, id LIMIT 3 "
           "RETURN collect([id, n]) AS v", {}),
    (False, "MATCH (c:Customer) WITH c ORDER BY c.entity_id RETURN c.city AS city, collect(c.entity_id) AS ids", {}),
    (False, "MATCH (c:Customer) WITH c.city AS city ORDER BY city DESC RETURN collect(DISTINCT city) AS cities, collect(city) AS every", {}),
    (False, "MATCH (c:Customer) WHERE c.entity_id < '6' WITH c ORDER BY c.entity_id "
            "RETURN collect({id: c.entity_id, age: c.age}) AS rows, collect([c.entity_id, c.score]) AS pairs", {}),
    (False, "MATCH (c:Customer) WHERE c.entity_id < '6' WITH c, [c.name, c.age] AS t "
            "RETURN c.entity_id, t[0] AS a, t[1] AS b, t[-1] AS c2, t[2] AS d, size(t) AS n, head(t) AS h, last(t) AS l, tail(t) AS r", {}),
    (False, "MATCH (c:Customer) WHERE c.entity_id < '20' RETURN c.entity_id, head([c.name, c.city]) AS h, last([c.name, c.city]) AS l, "
            "tail([c.age, 1, 2]) AS t, [c.age, 1, 2][1..] AS s, [c.age, 1, 2][-1] AS i, [c.age, 1, 2][..-1] AS u, "
            "[c.age, 1, 2][c.age % 4] AS k, [c.age, 1, 2][-5..9] AS w", {}),
    (False, "MATCH (c:Customer {entity_id: '1'}) RETURN range(0, 10, 3) AS r, range(5, 1, -2) AS d, range(1, 0) AS e, "
            "[1, 2] + [3] AS cat, [1, 2] + 3 AS app, 0 + [1] AS pre, size([]) AS z, {} AS em, [] AS el, [1, 2, 3][0] AS f", {}),
    (False, "MATCH (c:Customer) WHERE c.entity_id < '20' RETURN c.entity_id, "
            "[x IN [c.age, c.age + 1, null] WHERE x > 30 | x * 2] AS l, [x IN [c.name, c.city] | toUpper(x)] AS u, "
            "any(x IN [c.age, 40] WHERE x > 45) AS an, all(x IN [c.age] WHERE x > 30) AS al, "
            "none(x IN [c.age, null] WHERE x > 60) AS no, single(x IN [c.age, 40] WHERE x >= 40) AS si", {}),
    (False, "MATCH (c:Customer) WHERE c.entity_id < '10' RETURN c {.name, .city, .missing, k: c.age} AS m, c {.*} AS every", {}),
    (True, "MATCH (c:Customer) RETURN c {.name, kind: 'c'} AS m ORDER BY c.entity_id LIMIT 3", {}),
    (False, "MATCH (c:Customer {entity_id: '1'}) OPTIONAL MATCH (c)-[:VISITED]->(s:Store {name: 'nope'}) RETURN s {.name} AS m", {}),
    (False, "MATCH (c:Customer) WITH collect(c.entity_id) AS ids MATCH (p:Customer) WHERE p.entity_id IN ids AND p.age > 50 "
            "RETURN p.entity_id", {}),
    (False, "MATCH (c:Customer) WHERE c.entity_id < '13' WITH c, [c.city, null] AS l RETURN c.entity_id, 'Rio' IN l AS a, c.city IN l AS b", {}),
    (True, "UNWIND $ids AS id MATCH (c:Customer {entity_id: id}) RETURN id, c.name ORDER BY id", {"ids": ["3", "1", "nope"]}),
    (False, "UNWIND [1, 2, 3] AS x UNWIND [x, x * 10] AS y RETURN x, y", {}),
    (False, "UNWIND [1, 2] AS x MATCH (c:Customer {entity_id: toString(x)}) RETURN c.name", {}),
    (True, "UNWIND range(1, 40, 7) AS i MATCH (c:Customer {entity_id: toString(i)}) RETURN i, c.name ORDER BY i", {}),
    (False, "MATCH (c:Customer)-[:BOUGHT]->(p:Product) WITH c, collect(p.entity_id) AS skus UNWIND skus AS s "
            "RETURN c.entity_id AS c, s, count(*) AS n", {}),
    (False, "MATCH (c:Customer {entity_id: '2'}) UNWIND null AS x RETURN x", {}),
    (False, "MATCH (c:Customer) RETURN [x IN [1, 2] WHERE x > 1 | x * 2] AS l LIMIT 1", {}),
    (False, "MATCH (c:Customer) WHERE any(x IN [1, 2] WHERE x = 1) RETURN count(c)", {}),
]


# differential.py queries with no counterpart above, and why. A construct outside V1 is still
# checked through OUT_OF_SCOPE (one query per construct, not one per dropped query).
DROPPED = [
    ("MATCH (p:Person {entity_id: 'p0005'})-[:KNOWS*1..2]->(x) RETURN DISTINCT x.entity_id", "variable-length relationship (out of scope)"),
    ("MATCH (p:Person {entity_id: 'p0005'})-[r:KNOWS*2]->(x) RETURN x.entity_id, size(r) AS hops", "variable-length relationship (out of scope)"),
    ("UNWIND $ids AS id MATCH (p:Person {entity_id: id}) RETURN id, p.name", "Person fixture; UNWIND is covered over Customer in IN_SCOPE"),
    ("UNWIND [1, 2, 3] AS x UNWIND [x, x * 10] AS y RETURN x, y", "Person fixture; UNWIND is covered over Customer in IN_SCOPE"),
    ("MATCH (p:Person) WHERE p.entity_id < 'p0010' RETURN p.entity_id, [t IN p.tags WHERE t STARTS WITH 't' | toUpper(t)] AS tags", "no list property in this fixture; comprehensions are covered over list literals in IN_SCOPE"),
    ("MATCH (p:Person) WHERE p.entity_id < 'p0005' RETURN p {.name, .age, kind: 'person'} AS m", "Person fixture; map projections are covered over Customer in IN_SCOPE"),
    ("MATCH (p:Person) WHERE p.entity_id < 'p0005' RETURN size(keys(p)) AS k, 'name' IN keys(p) AS has_name, properties(p).name AS n", "properties() is outside the function list (keys() is covered in Phase 5)"),
    ("MATCH (p:Person) WHERE p.entity_id < 'p0005' RETURN head(p.tags) AS h, last(p.tags) AS l, size(p.tags) AS s, p.tags[0] AS first, p.tags[1..] AS rest", "no list property in this fixture; head/last/index/slice are covered over list literals in IN_SCOPE"),
    ("MATCH (p:Person) WHERE any(t IN p.tags WHERE t = 'gold') RETURN count(p) AS c", "no list property in this fixture; quantifiers are covered over list literals in IN_SCOPE"),
    ("MATCH (p:Person) WHERE p.entity_id < 'p0050' AND all(t IN p.tags WHERE size(t) > 3) RETURN count(p) AS c", "no list property in this fixture; quantifiers are covered over list literals in IN_SCOPE"),
    ("RETURN reduce(s = 0, x IN range(1, 10) | s + x) AS total, range(0, 10, 3) AS r", "reduce and RETURN without MATCH (out of scope)"),
    ("MATCH (p:Person) WHERE (p)-[:OWNS]->(:Car {brand: 'Fiat'}) RETURN count(p) AS c", "pattern predicate (out of scope)"),
    ("MATCH (p:Person) WHERE NOT (p)-[:WORKS_AT]->() RETURN count(p) AS c", "pattern predicate (out of scope)"),
    ("MATCH (p:Person) WHERE exists((p)<-[:KNOWS]-()) RETURN count(p) AS c", "exists() (out of scope)"),
    ("MATCH path = (p:Person {entity_id: 'p0005'})-[:KNOWS]->(f) RETURN path", "path variable (out of scope)"),
    ("MATCH path = (p:Person {entity_id: 'p0005'})-[:KNOWS*2]->(f) RETURN length(path) AS l, [n IN nodes(path) | n.entity_id] AS ids", "path variable, variable length, list comprehension (out of scope)"),
    ("MATCH (p:Person {entity_id: 'p0005'})-[:OWNS]->(c) RETURN collect(c) AS cars", "collect of nodes (nodes are not values on a virtual graph)"),
    ("MATCH (p:Person {entity_id: 'p0005'}) MATCH (p)-[r:KNOWS]->() RETURN startNode(r) = p AS starts, endNode(r) <> p AS other", "startNode()/endNode() outside the function list; nodes are not values"),
    ("RETURN toInteger(3.9) AS a, toFloat('2.5') AS b, abs(-4) AS c, ceil(1.2) AS d, floor(-1.2) AS e, sqrt(16) AS f, sign(-3) AS g, coalesce(null, null) AS h", "RETURN without MATCH; the numeric functions are covered over properties above"),
    ("MATCH (e:Person {entity_id: 'p0007'}) WITH e OPTIONAL MATCH (e)-[r]-(neighbor) RETURN e AS a, r AS r, neighbor AS b UNION MATCH (e:Person {entity_id: 'p0007'}) MATCH (e)-[]-(mid)-[r2]-(neighbor) WHERE NOT mid:City AND neighbor <> e RETURN mid AS a, r2 AS r, neighbor AS b", "a UNION whose parts return differently shaped columns (out of scope); the `neighbor <> e` comparison itself is covered in Phase 5"),
    ("MATCH path = (p:Person {entity_id: 'p0009'})-[*1..2]->(x) RETURN labels(x)[0] AS label, length(path) AS hops, count(*) AS c", "path variable, variable length, untyped (out of scope)"),
    ("UNWIND range(1, 600, 37) AS i MATCH (p:Person {entity_id: 'p' + substring(toString(10000 + i), 1)}) RETURN p.entity_id AS id ORDER BY id", "Person fixture; UNWIND is covered over Customer in IN_SCOPE"),
    ("MATCH (p:Person) WHERE p.age > 30 AND p.score >= 50 RETURN count(p) AS c, percentileDisc(p.age, 0.5) AS median, stdev(p.score) > 0 AS spread", "percentileDisc and stdev are outside the aggregate list"),
    ("MATCH (n:Person:Car) RETURN count(n) AS c", "multi-label node pattern (out of scope)"),
    ("MATCH (n:Person) WHERE n.entity_id = 'p0001' RETURN {a: n.name, b: [n.age]} AS m", "Person fixture; map and list literals are covered over Customer in IN_SCOPE"),
    ("MATCH (p:Person) WHERE p.entity_id IN ['p0001', 'p0002'] SET p.touched = true RETURN count(p) AS c", "write (virtual graphs are read-only)"),
]
# Rewritten without part of them: substring/split and toInteger('12') in the string-function query; the [0..0] slice in
# the count(DISTINCT) query; 2 ^ 10, -3 % 2, 'x' + 1 and [1] + [2, 3] in the literal arithmetic
# query (pow returns a float, mixed-type arithmetic and list literals are refused); `n <> e` in the
# two-hop schema query (node comparison) as `n.entity_id <> e.entity_id`, which agrees here because
# no two labels share an entity id.

OUT_OF_SCOPE = [
    "MATCH (c:Customer {entity_id: '1'})-[:BOUGHT]->(p) RETURN collect(p) AS items",
    "MATCH (c:Customer) WHERE c IN [c] RETURN count(c)",  # a node used as a value
    "MATCH (c:Customer) RETURN coalesce(c, c) AS x LIMIT 1",
    "MATCH (c:Customer) WITH c.name AS n RETURN n:Customer AS x",  # a label test on a value
    "RETURN 1 AS one",
    "MATCH (c:Customer {entity_id: '1'})-[:BOUGHT*1..2]->(x) RETURN x.entity_id",
    "MATCH p = (c:Customer {entity_id: '1'})-[:BOUGHT]->(x) RETURN p",
    # 16 combinations of 11 table references: over the budget of 150.
    "MATCH (a)-[]-(b)-[]-(c)-[]-(d)-[]-(e)-[]-(f) RETURN count(*) AS c",
    # 96 table combinations, over the cap of 64.
    "MATCH (a)-[]-(b)-[]-(c)-[]-(d)-[]-(e)-[]-(f)-[]-(g)-[]-(h)-[]-(i)-[]-(j)-[]-(k) RETURN count(*) AS c",
    "MATCH (a)-[r]-(b) WHERE a < b RETURN count(*) AS c",  # ordering of nodes
    "MATCH (c:Customer) WITH c.name AS n RETURN keys(n)",
    "MATCH (n:Customer:Product) RETURN count(n)",
    "MATCH (c:Customer) WHERE exists((c)-[:BOUGHT]->()) RETURN count(c)",
    "MATCH (c:Customer) WHERE (c)-[:BOUGHT]->(:Product) RETURN count(c)",
    "RETURN reduce(s = 0, x IN [1, 2, 3] | s + x) AS total",
    "MATCH (c:Customer) WHERE c.name =~ 'A.*' RETURN count(c)",
    # Lists whose items differ in type, and what DuckDB would compare or order differently.
    "MATCH (c:Customer) RETURN [c.name, c.age] AS l ORDER BY l",
    "MATCH (c:Customer) UNWIND [c.name, c.age] AS x RETURN x",
    "MATCH (c:Customer) WHERE [c.age] = [1] RETURN count(c)",
    "MATCH (c:Customer) RETURN [1] + [1.5] AS l LIMIT 1",
    "MATCH (c:Customer) RETURN [c.name, 1][c.age] AS x",
    "MATCH (c:Customer) RETURN id(c) LIMIT 1",
    "CREATE (:Customer {name: 'Dee'})",
    "MATCH (c:Customer {entity_id: '1'}) SET c.name = 'x'",
    "CALL db.checkpoint()",  # operations on the store itself
    "CALL graph.degree()",
    "CALL db.createLabel('X')",
    "CALL db.labels() YIELD label MATCH (c:Customer) RETURN label",  # discovery cannot share a query with a MATCH
    "CALL db.labels() YIELD label RETURN label, exists((:Customer)-[:BOUGHT]->(:Product)) AS e",  # a pattern reads graph data
]


# ---------------------------------------------------------------- fixture 2: one table per type

# The "per-type table" layout of an application adapter: one table `n_<Label>` per label, one
# `e_<TYPE>__<From>__<To>` per relationship, string `entity_id` / `edge_id`, `from_id` / `to_id`
# and neutral ACL list columns. Relationship types are unique, as the mapping requires.
ACL2 = ("visible_to", "hidden_from")
NODES2 = [
    {"label": "Person", "table": "n_Person", "key": ["entity_id"], "acl": True, "acl_columns": ACL2,
     "properties": {"name": "name", "role": "role", "age": "age"}},
    {"label": "Team", "table": "n_Team", "key": ["entity_id"], "acl": True, "acl_columns": ACL2,
     "properties": {"name": "name"}},
    {"label": "Event", "table": "n_Event", "key": ["entity_id"], "acl": True, "acl_columns": ACL2,
     "properties": {"title": "title", "kind": "kind"}},
    {"label": "Document", "table": "n_Document", "key": ["entity_id"], "acl": True, "acl_columns": ACL2,
     "properties": {"title": "title", "kind": "kind"}},
]


def edge2(rel_type, source, target, **extra):
    return {"type": rel_type, "table": f"e_{rel_type}__{source}__{target}", "key": ["edge_id"],
            "properties": {"event_type": "event_type", **extra},
            "source": {"label": source, "columns": ["from_id"]}, "target": {"label": target, "columns": ["to_id"]}}


EDGES2 = [edge2("MEMBER_OF", "Person", "Team", since="since"), edge2("REPORTS_TO", "Person", "Person"),
          edge2("AUTHORED", "Person", "Document"), edge2("ATTENDED", "Person", "Event"),
          edge2("ABOUT", "Document", "Team")]


def _node_ddl(table, columns):
    return f"CREATE TABLE {table}(entity_id VARCHAR, {columns}, visible_to VARCHAR[], hidden_from VARCHAR[]);"


def _edge_ddl(e):
    extra = ", since INTEGER" if "since" in e["properties"] else ""
    return f"CREATE TABLE {e['table']}(edge_id VARCHAR, from_id VARCHAR, to_id VARCHAR, event_type VARCHAR{extra});"


DDL2 = "\n".join([_node_ddl("n_Person", "name VARCHAR, role VARCHAR, age INTEGER"), _node_ddl("n_Team", "name VARCHAR"),
                  _node_ddl("n_Event", "title VARCHAR, kind VARCHAR"), _node_ddl("n_Document", "title VARCHAR, kind VARCHAR")]
                 + [_edge_ddl(e) for e in EDGES2])


def pertype_dataset(seed=23):
    rng = random.Random(seed)

    def acl(i):
        kind = rng.choice(["a", "b", "ab", None, "a-deny"]) if i % 7 else None
        allow = {"a": ["user:a"], "b": ["user:b"], "ab": ["user:a", "user:b"], "a-deny": ["user:a"], None: None}[kind]
        deny = ["user:a"] if kind == "a-deny" else None
        return {"visible_to": allow, "hidden_from": deny}

    names, roles = ["Ana", "José", "Zoë", "李雷", "Bo", "Ünal"], ["lead", "dev", "ops", None]
    persons = [{"entity_id": f"p{i:02d}", "name": names[i % len(names)], "role": roles[i % len(roles)],
                "age": None if i % 9 == 0 else 20 + (i * 7) % 40, **acl(i)} for i in range(1, 31)]
    teams = [{"entity_id": f"t{i}", "name": f"Team {i}", **acl(i)} for i in range(1, 7)]
    events = [{"entity_id": f"e{i:02d}", "title": f"Event {i}", "kind": ["talk", "party", None][i % 3], **acl(i)}
              for i in range(1, 11)]
    documents = [{"entity_id": f"d{i:02d}\"é" if i == 4 else f"d{i:02d}", "title": f"Doc {i}",
                  "kind": ["note", "spec"][i % 2], **acl(i)} for i in range(1, 13)]
    kinds = ["created", "updated", "joined", None]

    def edges(prefix, sources, targets, count, with_since=False):
        rows = []
        for i in range(count):
            row = {"edge_id": f"{prefix}{i}", "from_id": rng.choice(sources)["entity_id"],
                   "to_id": rng.choice(targets)["entity_id"], "event_type": rng.choice(kinds)}
            if with_since:
                row["since"] = rng.randint(2015, 2024)
            rows.append(row)
        return rows

    member = edges("m", persons, teams, 40, with_since=True)
    reports = edges("r", persons, persons, 24)
    reports += [{"edge_id": "r-self", "from_id": "p05", "to_id": "p05", "event_type": "updated"},  # a self-loop
                {"edge_id": "r-ab", "from_id": "p01", "to_id": "p02", "event_type": "created"},
                {"edge_id": "r-ba", "from_id": "p02", "to_id": "p01", "event_type": "created"},  # mutual pair
                {"edge_id": "r-dup1", "from_id": "p03", "to_id": "p04", "event_type": None},
                {"edge_id": "r-dup2", "from_id": "p03", "to_id": "p04", "event_type": "joined"}]  # parallel edges
    authored = edges("a", persons, documents, 20)
    attended = edges("v", persons, events, 40)
    about = edges("b", documents, teams, 12)
    # Dangling and NULL endpoints never reach the oracle.
    authored += [{"edge_id": "a-ghost", "from_id": "p99", "to_id": "d01", "event_type": "created"},
                 {"edge_id": "a-null", "from_id": None, "to_id": "d01", "event_type": "created"}]
    member[0]["since"] = None
    # One entity id under two labels: a Team "p02" beside the Person "p02", and an edge between them.
    teams.append({"entity_id": "p02", "name": "Team p02", "visible_to": ["user:a"], "hidden_from": None})
    member.append({"edge_id": "m-shared", "from_id": "p02", "to_id": "p02", "event_type": "joined", "since": 2020})
    return {"n_Person": persons, "n_Team": teams, "n_Event": events, "n_Document": documents,
            "e_MEMBER_OF__Person__Team": member, "e_REPORTS_TO__Person__Person": reports,
            "e_AUTHORED__Person__Document": authored, "e_ATTENDED__Person__Event": attended,
            "e_ABOUT__Document__Team": about}


CANARY2 = "MATCH (n:Person) RETURN count(n) AS n"
T = ["created", "joined"]
IN_SCOPE2 = [
    # Per-label node reads and keyset paging.
    (False, "MATCH (n:Person) RETURN count(n) AS n", {}),
    (False, "MATCH (n:Team) RETURN count(n) AS n", {}),
    (False, "MATCH (n:Event) RETURN n.entity_id, n.title, n.kind", {}),
    (False, "MATCH (n:Document) RETURN n.entity_id, n.title, n.kind", {}),
    (True, "MATCH (n:Person) RETURN n.entity_id AS id, n.name AS name, n.role AS role ORDER BY id LIMIT 20", {}),
    (True, "MATCH (n:Person) WHERE n.entity_id > $after RETURN n.entity_id AS id ORDER BY id LIMIT 10", {"after": "p10"}),
    (True, "MATCH (n:Document) WHERE n.entity_id > $after RETURN n.entity_id AS id, labels(n)[0] AS label ORDER BY id LIMIT 5",
     {"after": "d02"}),
    (False, "MATCH (n:Person) WHERE n.entity_id IN $ids RETURN n", {"ids": ["p01", "p02", "p30", "nope"]}),
    # Typed edge existence and reads.
    (False, "MATCH (:Person {entity_id: $id})-[:MEMBER_OF]->(:Team) RETURN count(*) AS c", {"id": "p01"}),
    (False, "MATCH (p:Person)-[r:AUTHORED]->(d:Document) RETURN p.entity_id, d.entity_id, r.event_type", {}),
    (False, "MATCH (a:Person)-[r:REPORTS_TO]->(b:Person) RETURN a.entity_id, b.entity_id, r", {}),
    (False, "MATCH (:Person)-[r:MEMBER_OF]->(t:Team) RETURN t.name AS team, count(r) AS n, sum(r.since) AS s", {}),
    # labels(n) forms on a labelled node.
    (False, "MATCH (n:Person) WHERE n.entity_id < 'p05' RETURN n.entity_id, labels(n) AS l, labels(n)[0] AS first, "
            "labels(n)[-1] AS last, labels(n)[1] AS out, labels(n)[-2] AS neg, size(labels(n)) AS sz", {}),
    (False, "MATCH (n:Person) WHERE 'Person' IN labels(n) AND NOT 'Event' IN labels(n) RETURN count(n) AS c", {}),
    (False, "MATCH (n:Person) WHERE 'Event' IN labels(n) RETURN count(n) AS c", {}),
    (False, "MATCH (n:Team) WHERE any(lbl IN labels(n) WHERE lbl IN $types) RETURN count(n) AS c", {"types": ["Team", "Event"]}),
    (False, "MATCH (n:Team) WHERE any(lbl IN labels(n) WHERE lbl IN $types) RETURN count(n) AS c", {"types": ["Event"]}),
    (False, "MATCH (n:Team) RETURN all(l IN labels(n) WHERE l = 'Team') AS a, none(l IN labels(n) WHERE l = 'Team') AS b, "
            "single(l IN labels(n) WHERE l STARTS WITH 'T') AS s LIMIT 3", {}),
    (False, "MATCH (n:Person) WHERE n.entity_id < 'p04' RETURN n.entity_id, "
            "CASE WHEN 'Person' IN labels(n) THEN 'yes' ELSE 'no' END AS is_person", {}),
    (False, "MATCH (p:Person) WHERE p.entity_id < 'p04' OPTIONAL MATCH (p)-[r:AUTHORED]->(d:Document) "
            "RETURN p.entity_id, labels(d) AS l, labels(d)[0] AS f, size(labels(d)) AS s, 'Document' IN labels(d) AS i, "
            "any(x IN labels(d) WHERE x = 'Document') AS q", {}),
    (False, "MATCH (n:Person) WITH n WHERE n.entity_id < 'p04' RETURN labels(n)[0] AS l, count(*) AS c", {}),
    # Label inference from typed relationships.
    (False, "MATCH (a)-[r:MEMBER_OF]->(b) RETURN labels(a)[0] AS la, labels(b)[0] AS lb, count(*) AS c", {}),
    (False, "MATCH (a)-[:AUTHORED]->(b)-[:ABOUT]->(c) RETURN labels(a)[0] AS a, labels(b)[0] AS b, labels(c)[0] AS c, count(*) AS n", {}),
    (False, "MATCH (a)-[r:ATTENDED]->(e) WHERE a.entity_id = $id RETURN e.entity_id, e.title, labels(e) AS l", {"id": "p01"}),
    (False, "MATCH (a)-[:MEMBER_OF]->(b)<-[:ABOUT]-(c) RETURN a.entity_id, c.entity_id", {}),
    # Undirected typed relationships: orientation pruned by the known labels.
    (False, "MATCH (e:Person {entity_id: $id})-[r:MEMBER_OF]-(n) RETURN type(r) AS t, labels(n)[0] AS l, count(*) AS c",
     {"id": "p01"}),
    (False, "MATCH (t:Team {entity_id: $id})-[r:MEMBER_OF]-(n) RETURN type(r) AS t, labels(n)[0] AS l, n.entity_id AS id",
     {"id": "t1"}),
    (False, "MATCH (a:Team)-[r:MEMBER_OF]-(b) RETURN count(r) AS c", {}),
    (False, "MATCH (a:Person)-[r:MEMBER_OF]-(b:Team) RETURN a.entity_id, b.entity_id, r.since", {}),
    (False, "MATCH (a:Team)-[r:MEMBER_OF]-(b:Team) RETURN count(r) AS c", {}),
    (False, "MATCH (a:Person)-[r:MEMBER_OF]-(b:Person) RETURN count(r) AS c", {}),
    (False, "MATCH (a)-[r:MEMBER_OF]-(b:Team) RETURN a.entity_id, labels(a)[0] AS l, r.edge_id", {}),
    # Timeline: no Event neighbours, a relationship property filter.
    (True, "MATCH (p:Person {entity_id: $id})-[r:AUTHORED]-(x) WHERE NOT 'Event' IN labels(x) AND r.event_type IN $types "
           "RETURN type(r) AS t, labels(x)[0] AS l, x.entity_id AS id, r.event_type AS et ORDER BY id, et", {"id": "p01", "types": T}),
    (True, "MATCH (p:Person)-[r:ATTENDED]-(x) WHERE NOT 'Event' IN labels(x) AND r.event_type IN $types "
           "RETURN p.entity_id AS id, x.entity_id AS x ORDER BY id, x", {"types": T}),
    (True, "MATCH (p:Person)-[r:ATTENDED]-(x) WHERE 'Event' IN labels(x) AND r.event_type IN $types "
           "RETURN p.entity_id AS id, x.entity_id AS x ORDER BY id, x LIMIT 10", {"types": T}),
    # Two-hop schema query with undirected hops.
    (False, "MATCH (e:Person {entity_id: $id})-[:MEMBER_OF]-(m)-[r2:MEMBER_OF]-(n) WHERE n.entity_id <> e.entity_id "
            "RETURN labels(m)[0] AS via, type(r2) AS rel, labels(n)[0] AS label, count(*) AS c", {"id": "p01"}),
    (False, "MATCH (e:Person {entity_id: $id})-[:AUTHORED]-(m)-[r2:ABOUT]-(n) RETURN labels(m)[0] AS via, labels(n)[0] AS l, "
            "n.entity_id AS id", {"id": "p01"}),
    # Self-typed edges: both orientations, a self-loop once, parallel and mutual edges.
    (False, "MATCH (a:Person {entity_id: 'p05'})-[r:REPORTS_TO]-(b) RETURN b.entity_id, r.edge_id", {}),
    (False, "MATCH (a:Person {entity_id: 'p01'})-[r:REPORTS_TO]-(b) RETURN b.entity_id, r.edge_id", {}),
    (False, "MATCH (a:Person {entity_id: 'p03'})-[r:REPORTS_TO]-(b:Person {entity_id: 'p04'}) RETURN r.edge_id, r.event_type", {}),
    (False, "MATCH (a:Person)-[r:REPORTS_TO]-(b:Person) RETURN count(r) AS c", {}),
    (False, "MATCH (a)-[r:REPORTS_TO]-(b) RETURN count(r) AS c", {}),
    (False, "MATCH (a:Person)-[r:REPORTS_TO]-(b)-[s:REPORTS_TO]-(c) WHERE a.entity_id = 'p01' "
            "RETURN b.entity_id, c.entity_id, r.edge_id, s.edge_id", {}),
    (False, "MATCH (a:Person)-[r:REPORTS_TO]-(b) RETURN r", {}),
    (False, "MATCH (p:Person) WHERE p.entity_id < 'p06' OPTIONAL MATCH (p)-[r:REPORTS_TO]-(q) RETURN p.entity_id, q.entity_id, r.edge_id", {}),
    (False, "MATCH (p:Person) WHERE p.entity_id < 'p06' OPTIONAL MATCH (p)-[r:MEMBER_OF]-(t) RETURN p.entity_id, t.entity_id, labels(t)[0] AS l", {}),
    # Phase 3: untyped, multi-type and unlabeled patterns (a union of table combinations).
    (False, "MATCH (n) RETURN count(n) AS n", {}),
    (False, "MATCH (n) WHERE any(lbl IN labels(n) WHERE lbl IN ['Person', 'Team']) RETURN count(n) AS c", {}),
    (False, "MATCH (n) WHERE NOT 'Event' IN labels(n) RETURN count(n) AS c", {}),
    (False, "MATCH (a)-[r:MEMBER_OF]-(b) RETURN count(r) AS c", {}),
    (False, "MATCH (e:Person {entity_id: 'p01'})-[r]-(n) RETURN type(r) AS t, labels(n)[0] AS l, count(*) AS c", {}),
    (False, "MATCH (e:Person {entity_id: 'p01'})-[r:MEMBER_OF|AUTHORED]-(n) RETURN count(r) AS c", {}),
    (False, "MATCH (e:Person {entity_id: 'p01'})-[]-(m)-[r2]-(n) RETURN count(*) AS c", {}),
    (False, "MATCH (a:Person)-[r]->(b) WHERE a.entity_id IN ['p01', 'p02'] AND b.entity_id IN ['t1', 'd01'] "
            "RETURN type(r) AS t, count(*) AS c", {}),
    (False, "MATCH (e:Person {entity_id: 'p01'})-[r]-(x) WHERE NOT 'Event' IN labels(x) AND r.event_type IN ['created'] "
            "RETURN count(*) AS c", {}),
    (False, "MATCH (e:Person {entity_id: $id})-[r]-(n) RETURN type(r) AS t, labels(n)[0] AS l, count(*) AS c", {"id": "p05"}),
    (False, "MATCH (e:Document {entity_id: $id})-[r]-(n) RETURN type(r) AS t, labels(n)[0] AS l, count(*) AS c", {"id": "d01"}),
    (False, "MATCH (e:Person {entity_id: $id})-[]-(m)-[r2]-(n) WHERE n.entity_id <> e.entity_id "
            "RETURN labels(m)[0] AS via, type(r2) AS rel, labels(n)[0] AS label, count(*) AS c", {"id": "p01"}),
    (False, "MATCH (n) WHERE any(lbl IN labels(n) WHERE lbl IN $types) RETURN n", {"types": ["Team", "Event"]}),
    (False, "MATCH (a)-[r]->(b) WHERE a.entity_id IN $ids AND b.entity_id IN $ids RETURN r",
     {"ids": ["p01", "p02", "p03", "p04", "p05", "t1", "d01", "e01"]}),
    (False, "MATCH (n {entity_id: $id}) RETURN n", {"id": "t1"}),
    (False, "MATCH (n {entity_id: $id}) RETURN n, labels(n) AS l", {"id": "d04\"é"}),
    (True, "MATCH (p:Person {entity_id: $id})-[r]-(x) WHERE NOT 'Event' IN labels(x) AND r.event_type IN $types "
           "RETURN type(r) AS t, labels(x)[0] AS l, x.entity_id AS id, r.event_type AS et ORDER BY id, et, t", {"id": "p01", "types": T}),
    (False, "MATCH (p:Person {entity_id: $id})-[r:MEMBER_OF|AUTHORED|REPORTS_TO]-(x) RETURN r, x", {"id": "p02"}),
    (False, "MATCH (p:Person) WHERE p.entity_id < 'p04' OPTIONAL MATCH (p)-[r]-(x) RETURN p.entity_id AS p, type(r) AS t, x", {}),
    (False, "MATCH (p:Person) WHERE p.entity_id < 'p04' OPTIONAL MATCH (p)<-[r]-(x:Document) WHERE type(r) <> 'X' "
            "RETURN p.entity_id AS p, r, x", {}),  # no Document points at a Person: always absent
    (False, "MATCH (n) WHERE n.entity_id IN $ids WITH n MATCH (n)-[r]->(m) RETURN n.entity_id AS a, type(r) AS t, m.entity_id AS b",
     {"ids": ["p01", "d02", "t1"]}),
    (False, "MATCH (n) WHERE n.entity_id IN $ids WITH n OPTIONAL MATCH (n)-[r:MEMBER_OF]->(t) RETURN n.entity_id AS a, t.name AS team",
     {"ids": ["p01", "p02", "t1", "e01"]}),
    (False, "MATCH (p:Person)-[]-(n) RETURN count(DISTINCT n) AS k, count(n) AS c", {}),
    (False, "MATCH (a)-[r]-(b) RETURN type(r) AS t, count(*) AS c", {}),
    (False, "MATCH (n) WITH n RETURN labels(n)[0] AS l, n.title AS title, n.kind AS kind, n.entity_id AS id", {}),
    (False, "MATCH (a)-[]-(b)-[]-(c) RETURN count(*) AS c, count(DISTINCT c) AS k", {}),  # 25 table combinations
    # 25 combinations of 6 table references: the budget of 150 exactly.
    (False, "MATCH (a)-[]-(b)-[]-(c), (d:Team {entity_id: 't1'}) RETURN a, b, c, d", {}),
    # Anonymous unions, and labels or types the mapping does not declare (they match nothing).
    (False, "MATCH ()-[]-() RETURN count(*) AS c", {}),
    (False, "MATCH ()-->() RETURN count(*) AS c", {}),
    (False, "MATCH ()--() WITH 1 AS x RETURN count(x) AS c", {}),
    (False, "MATCH (a)-[:NOPE]->(b) RETURN count(*) AS c", {}),
    (False, "MATCH (p:Person)-[r:NOPE]-(x) RETURN r", {}),
    (False, "MATCH (p:Person {entity_id: $id})-[r:MEMBER_OF|NOPE]-(x) RETURN r, x", {"id": "p01"}),
    (False, "MATCH (p:Person)-[r:NOPE|ALSO_NOPE]->(x) RETURN count(r) AS c", {}),
    (False, "MATCH (n:Nope) RETURN n", {}),
    (False, "MATCH (n:Nope) RETURN count(n) AS c", {}),
    (False, "MATCH (p:Person)-[r]->(x:Nope) RETURN count(r) AS c", {}),
    (False, "MATCH (p:Person) WHERE p.entity_id < 'p04' OPTIONAL MATCH (p)-[r:NOPE]-(x) RETURN p.entity_id AS p, r, x", {}),
    # Phase 5: keys() (the adapter's property-key sampling) and node / relationship identity comparison.
    (False, "MATCH (n:Team) WHERE n.__schema_marker IS NULL RETURN keys(n) AS k LIMIT 1", {}),
    (False, "MATCH (n:Event) WHERE n.__schema_marker IS NULL RETURN count(keys(n)) AS c", {}),
    (True, "MATCH (n:Person) WHERE n.__schema_marker IS NULL RETURN keys(n) AS k ORDER BY n.entity_id LIMIT 1", {}),
    (False, "MATCH (n:Person) RETURN n.entity_id AS id, keys(n) AS k", {}),
    (False, "MATCH (n:Event) RETURN n.entity_id AS id, keys(n) AS k", {}),
    (True, "MATCH ()-[r:ABOUT]->() RETURN keys(r) AS k ORDER BY r.edge_id LIMIT 3", {}),
    (False, "MATCH ()-[r:MEMBER_OF]->() RETURN r.edge_id AS id, keys(r) AS k", {}),
    (False, "MATCH ()-[r:REPORTS_TO]->() RETURN r.edge_id AS id, keys(r) AS k", {}),
    (False, "MATCH (n) RETURN n.entity_id AS id, labels(n)[0] AS l, keys(n) AS k", {}),
    (False, "MATCH (a:Person {entity_id: 'p01'})-[r]-(x) RETURN r.edge_id AS id, keys(r) AS kr, keys(x) AS kx", {}),
    (False, "MATCH (p:Person) WHERE p.entity_id < 'p06' OPTIONAL MATCH (p)-[r:AUTHORED]->(d:Document) RETURN p.entity_id AS id, keys(d) AS kd, keys(r) AS kr", {}),
    (False, "MATCH (e:Person {entity_id: $id})-[]-(mid)-[]-(neighbor) WHERE NOT mid:Event AND NOT neighbor:Event AND neighbor <> e "
            "RETURN labels(mid)[0] AS via, labels(neighbor)[0] AS l, neighbor.entity_id AS id", {"id": "p01"}),
    (False, "MATCH (e:Person {entity_id: $id})-[]-(mid)-[]-(neighbor) WHERE NOT mid:Event AND NOT neighbor:Event AND neighbor <> e "
            "RETURN labels(mid)[0] AS via, labels(neighbor)[0] AS l, count(*) AS c", {"id": "p05"}),
    (False, "MATCH (e:Person {entity_id: $id})-[]-(mid)-[]-(neighbor) WHERE neighbor = e RETURN count(*) AS c", {"id": "p01"}),
    (False, "MATCH (a:Person)-[r:REPORTS_TO]->(b:Person) WHERE a <> b RETURN count(*) AS c", {}),
    (False, "MATCH (a:Person)-[r:REPORTS_TO]->(b:Person) WHERE a = b RETURN a.entity_id", {}),
    (False, "MATCH (a:Person)-[:REPORTS_TO]->(b) WITH a, b WHERE a = b RETURN a.entity_id", {}),
    (False, "MATCH (a)-[r]-(b) WHERE a = b RETURN count(*) AS c", {}),
    (False, "MATCH (e:Person {entity_id: 'p01'})-[]-(m) WITH e, m MATCH (m)-[]-(n) WHERE n <> e AND n <> m RETURN count(*) AS c", {}),
    (False, "MATCH (p:Person) WHERE p.entity_id < 'p06' OPTIONAL MATCH (p)-[:AUTHORED]->(d:Document) OPTIONAL MATCH (p)-[:ATTENDED]->(e:Event) "
            "RETURN p.entity_id AS id, d = d AS dd, d <> e AS de, d = e AS ee, d IS NULL AS dn, e IS NOT NULL AS en, p = d AS pd, p <> 1 AS p1", {}),
    (False, "MATCH (a:Person {entity_id: 'p01'})-[r]-(x) RETURN r = r AS rr, r <> a AS ra, x = a AS xa, x <> r AS xr, a = null AS an, count(*) AS c", {}),
    # One entity id under two labels (Person and Team "p02"): two nodes, never equal, never joined.
    (False, "MATCH (n) RETURN count(DISTINCT n) AS k, count(n) AS c", {}),
    (False, "MATCH (n) WHERE n.entity_id = 'p02' RETURN count(DISTINCT n) AS k, count(*) AS c", {}),
    (False, "MATCH (n) WHERE n.entity_id = 'p02' RETURN labels(n)[0] AS l, n.name AS name", {}),
    (False, "MATCH (x), (y) WHERE x.entity_id = 'p02' AND y.entity_id = 'p02' "
            "RETURN labels(x)[0] AS a, labels(y)[0] AS b, x <> y AS d, x = y AS s", {}),
    (False, "MATCH (a)-[r:MEMBER_OF]-(b) WHERE a.entity_id = b.entity_id "
            "RETURN labels(a)[0] AS la, labels(b)[0] AS lb, a <> b AS d, r.edge_id AS e", {}),
    (False, "MATCH (n) WHERE n.entity_id = 'p02' WITH n MATCH (n)-[r]-(m) "
            "RETURN labels(n)[0] AS l, type(r) AS t, m.entity_id AS id, labels(m)[0] AS ml", {}),
    (False, "MATCH (n) WHERE n.entity_id = 'p02' WITH n OPTIONAL MATCH (n)<-[r:MEMBER_OF]-(m) "
            "RETURN labels(n)[0] AS l, m.entity_id AS id", {}),
    # ORDER BY a constant is a no-op: a missing property, labels(n)[k] out of range, a property no
    # table of a union has, a literal, a parameter; in RETURN and in WITH.
    (True, "MATCH (n:Person) RETURN n.entity_id AS id ORDER BY n.missing, id LIMIT 5", {}),
    (True, "MATCH (n:Person) RETURN n.entity_id AS id ORDER BY labels(n)[1], id DESC LIMIT 5", {}),
    (True, "MATCH (n:Person) RETURN n.entity_id AS id ORDER BY labels(n)[0], id LIMIT 5", {}),
    (True, "MATCH (n:Person) RETURN n.entity_id AS id ORDER BY $k, 'x', null, true, id LIMIT 5", {"k": 1}),
    (True, "MATCH (p:Person {entity_id: 'p01'})-[r]-(x) RETURN r.edge_id AS id ORDER BY r.nope, id", {}),
    (True, "MATCH (n) RETURN n.entity_id AS id, labels(n)[0] AS l ORDER BY n.nope, l, id LIMIT 8", {}),
    (True, "MATCH (n:Person) WITH n ORDER BY n.missing, n.entity_id LIMIT 3 RETURN n.entity_id AS id ORDER BY id", {}),
    (True, "MATCH (n:Person) WITH n ORDER BY labels(n)[3], $k, n.entity_id DESC LIMIT 3 RETURN n.entity_id AS id ORDER BY id",
     {"k": "x"}),
    (True, "MATCH (p:Person {entity_id: 'p01'})-[r]-(x) WITH r ORDER BY r.nope, 'x', r.edge_id LIMIT 3 "
           "RETURN r.edge_id AS id ORDER BY id", {}),
    # LIMIT with whole entities reads their properties after the limit (late fetch).
    (True, "MATCH (n:Person) RETURN n ORDER BY n.entity_id SKIP 1 LIMIT 4", {}),
    (True, "MATCH (n) RETURN n, labels(n)[0] AS l ORDER BY l, n.entity_id LIMIT 9", {}),
    (True, "MATCH (a:Person)-[r:REPORTS_TO]->(b) RETURN a, r, b ORDER BY r.edge_id LIMIT 3", {}),
    (False, "MATCH (p:Person) WHERE p.entity_id < 'p06' OPTIONAL MATCH (p)-[r:AUTHORED]->(d:Document) RETURN p, r, d LIMIT 500", {}),
    (False, "MATCH (p:Person {entity_id: 'p01'})-[r]-(x) RETURN r, x LIMIT 500", {}),
    # Lists over the one-label list.
    (False, "MATCH (n:Person) WHERE n.entity_id = 'p01' RETURN labels(n)[0..1] AS l, labels(n)[1..] AS e", {}),
    (False, "MATCH (n:Person) WHERE labels(n)[$k] = 'Person' RETURN count(n) AS c", {"k": 0}),
    (False, "MATCH (n:Person) RETURN [x IN labels(n) | toUpper(x)] AS l LIMIT 1", {}),
]

# Constructs outside V1.1. Each stays NotSupported.
OUT_OF_SCOPE2 = [
    "MATCH (a)-[]-(b)-[]-(c)-[]-(d)-[]-(e) RETURN count(*) AS c",  # 169 table combinations, over the cap of 64
    "MATCH (a:Person)-[]-(b)-[]-(c)-[]-(d) RETURN count(*) AS c",  # 25 combinations of 7 table references: over the budget of 150
    "MATCH (e:Person {entity_id: 'p01'})-[:MEMBER_OF*1..2]-(x) RETURN x.entity_id",
    "MATCH (n:Person) SET n.x = 1",
    "CALL db.labels() YIELD label WHERE exists((:Person)-[:MEMBER_OF]->(:Team)) RETURN label",  # a pattern reads graph data
]

# Catalog inspection, answered from the mapping: (query, params, expected error code or None). Both
# graphs must return the same rows (or fail with the same code) for every reader. The stored copy
# differs from the virtual graph in exactly three declared ways, removed by `scrub`: the oracle's
# `edge_key` relationship property (and its `mergeKeyFields`), and property list order.
DISCOVERY = [
    ("CALL dbms.components() YIELD name, versions RETURN name, versions", {}, None),
    ("CALL dbms.components()", {}, None),
    ("CALL db.schema() YIELD nodes, relationships RETURN nodes, relationships", {}, None),
    ("CALL db.schema() YIELD nodes RETURN size(nodes) AS n", {}, None),
    ("CALL db.schema() YIELD version, indexesReady RETURN version, indexesReady", {}, None),
    ("CALL db.schema()", {}, None),
    ("CALL db.indexes() YIELD label, property, state RETURN label, property, state", {}, None),
    ("CALL db.indexes()", {}, None),
    ("CALL db.showIndexes()", {}, None),
    ("SHOW INDEXES", {}, None),
    ("SHOW INDEXES YIELD name, state RETURN name, state", {}, None),
    ("CALL db.labels() YIELD label RETURN label", {}, None),
    ("CALL db.labels() YIELD label WHERE label STARTS WITH 'P' RETURN label", {}, None),
    ("CALL db.labels() YIELD label WHERE label IN $names RETURN count(*) AS c", {"names": ["Person", "Customer", "Nope"]}, None),
    ("CALL db.relationshipTypes() YIELD relationshipType RETURN relationshipType", {}, None),
    ("CALL db.propertyKeys() YIELD propertyKey WHERE propertyKey <> 'entity_id' RETURN propertyKey", {}, None),
    ("CALL db.propertyKeys()", {}, None),
    ("CALL db.labels(1) YIELD label RETURN label", {}, "Neo.ClientError.Statement.SyntaxError"),
    ("CALL db.labels() YIELD nope RETURN nope", {}, "Neo.ClientError.Statement.SyntaxError"),
]


def scrub(value, stored):
    """Removes the declared stored-only differences from a normalised value (see DISCOVERY)."""
    if isinstance(value, tuple) and value and value[0] == "map":
        items = []
        for key, inner in value[1]:
            # db.schema marks a virtual graph's entries (virtual, sourceKind, graph).
            if key in ("mergeKeyFields", "virtual", "sourceKind", "graph"):
                continue
            inner = scrub(inner, stored)
            if key == "properties" and isinstance(inner, tuple) and inner[0] == "list":
                inner = ("list", tuple(sorted(x for x in inner[1] if not (stored and x == "edge_key"))))
            if key == "propertyTypes" and stored:
                inner = ("map", tuple(kv for kv in inner[1] if kv[0] != "edge_key"))
            items.append((key, inner))
        return ("map", tuple(items))
    if isinstance(value, tuple) and value and value[0] == "list":
        return ("list", tuple(scrub(x, stored) for x in value[1]))
    return value


def scrub_rows(rows, stored):
    if is_error(rows):
        return rows
    rows = [tuple(scrub(v, stored) for v in row) for row in rows]
    # A virtual graph refuses the policy fields that hide by table, so only a stored one names them.
    return [r for r in rows if not (stored and (r == ("edge_key",) or r[:1] == ("Read visibility",)))]


def judge_discovery(code, actual, expected):
    if code is not None:
        ok = is_error(actual) and is_error(expected) and actual[1] == expected[1] == code
        return None if ok else f"expected both graphs to fail with {code}"
    return None if same(False, actual, expected) else "results differ or one side errored"


# The change cycle of `--oracle materialize`: (table, statement with `{t}` for the table) applied to the
# source files between the two materializations. An update (one property set to NULL), a delete of a
# node whose edge rows stay behind (they turn dangling), an insert of a node and of an edge, and one
# edge moved to another endpoint.
SHOP_CHANGES = [
    ("customers", "UPDATE {t} SET name = 'Renamed', city = NULL WHERE customer_id = 5"),
    ("customers", "UPDATE {t} SET age = 77 WHERE customer_id = 6"),
    ("products", "UPDATE {t} SET price = 99.5 WHERE sku = 'sku-01'"),
    ("customers", "DELETE FROM {t} WHERE customer_id = 8"),
    ("customers", "INSERT INTO {t} VALUES (41, 'New', 'Rio', 30, true, 1.5, '2024-05-05', "
                  "'2024-05-05T01:02:03Z', ['user:a'], NULL)"),
    ("order_lines", "INSERT INTO {t} VALUES (156, 41, 'sku-02', 2, 'new edge')"),
    ("order_lines", "UPDATE {t} SET sku = 'sku-02' WHERE line_id = 10"),
]
PERTYPE_CHANGES = [
    ("n_Person", "UPDATE {t} SET name = 'Renamed', role = NULL WHERE entity_id = 'p10'"),
    ("n_Person", "UPDATE {t} SET age = 55 WHERE entity_id = 'p11'"),
    ("n_Person", "DELETE FROM {t} WHERE entity_id = 'p03'"),  # its REPORTS_TO rows (r-dup1, r-dup2) dangle
    ("n_Person", "INSERT INTO {t} VALUES ('p31', 'New', 'dev', 33, ['user:a'], NULL)"),
    ("e_MEMBER_OF__Person__Team", "INSERT INTO {t} VALUES ('m-new', 'p31', 't1', 'joined', 2024)"),
    ("e_ATTENDED__Person__Event", "UPDATE {t} SET to_id = 'e01' WHERE edge_id = 'v0'"),
]

SHOP = SimpleNamespace(name="shop", nodes=NODES, edges=EDGES, ddl=DDL, dataset=dataset, in_scope=IN_SCOPE,
                       out_of_scope=OUT_OF_SCOPE, canary_query=CANARY_QUERY, count_table="customers",
                       changes=SHOP_CHANGES, deleted_edge="BOUGHT",
                       graphs={"governed": ("vshop", "stored"), "ungoverned": ("vshop_open", "stored_open")})
PERTYPE = SimpleNamespace(name="pertype", nodes=NODES2, edges=EDGES2, ddl=DDL2, dataset=pertype_dataset,
                          in_scope=IN_SCOPE2, out_of_scope=OUT_OF_SCOPE2, canary_query=CANARY2, count_table="n_Person",
                          changes=PERTYPE_CHANGES, deleted_edge="REPORTS_TO",
                          graphs={"governed": ("vtype", "stored_type"), "ungoverned": ("vtype_open", "stored_type_open")})
# The PERTYPE data and corpus again, read from a directory with one DuckDB file per table: the data
# in schema `w`, a view `graph."<table>"` over it inside the same file.
PERFILE = SimpleNamespace(**dict(vars(PERTYPE), name="perfile", per_file=True, qualify=lambda t: f"{t}.graph.{t}",
                                 graphs={"governed": ("vfile", "stored_file"),
                                         "ungoverned": ("vfile_open", "stored_file_open")}))
FIXTURES = [SHOP, PERTYPE, PERFILE]


def split_per_file(source, directory, fx):
    """Copy each table of `source` into its own file under `directory`, with the view the mapping names."""
    import duckdb
    directory.mkdir()
    con = duckdb.connect()
    con.execute(f"ATTACH '{source}' AS src (READ_ONLY)")
    for t in [x["table"] for x in fx.nodes + fx.edges]:
        con.execute(f"ATTACH '{directory / (t + '.duckdb')}' AS \"{t}\"")
        con.execute(f'CREATE SCHEMA "{t}".w; CREATE SCHEMA "{t}".graph; CREATE TABLE "{t}".w."{t}" AS SELECT * FROM src.main."{t}"')
        con.execute(f'CREATE VIEW "{t}".graph."{t}" AS SELECT * FROM "{t}".w."{t}"')
        con.execute(f'DETACH "{t}"')
    con.close()


# ---------------------------------------------------------------- server

def free_port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def sha(token):
    return hashlib.sha256(token.encode()).hexdigest()


def run_cli(binary, env, *args):
    subprocess.check_call([str(binary), *args], env=env, stdout=subprocess.DEVNULL)


def cli_json(binary, env, *args):
    return json.loads(subprocess.check_output([str(binary), *args], env=env))


def prepare(binary, root, datasets, materialize=False, cache=False):
    """Write the sources, the mappings and the policy, create every virtual graph and the stored oracles.

    In materialize mode the stored oracles are not created here: `vgraph materialize` creates each one
    from its virtual graph. Returns (env, tokens, reports of the first materializations)."""
    graphs = [g for fx in FIXTURES for pair in fx.graphs.values() for g in pair]
    tokens = {"admin": secrets.token_hex(32), "delegate": secrets.token_hex(32)}
    policy = {"principals": [
        {"id": "admin", "token_sha256": sha(tokens["admin"]), "graphs": {g: "write" for g in graphs},
         "instance_admin": True},
        {"id": "delegate", "token_sha256": sha(tokens["delegate"]), "graphs": {g: "read" for g in graphs},
         "instance_admin": False, "visibility_delegate": True}]}
    (root / "policy.json").write_text(json.dumps(policy))
    port = free_port()
    env = {k: v for k, v in os.environ.items() if not k.startswith("BRAINWIRE_")}
    env.update(BRAINWIRE_SERVER_DATA_DIR=str(root / "data"), BRAINWIRE_SERVER_DEFAULT_DATABASE=SHOP.graphs["governed"][1],
               BRAINWIRE_SERVER_LISTEN=f"127.0.0.1:{port}", BRAINWIRE_SERVER_AUTH_FILE=str(root / "policy.json"),
               BRAINWIRE_MEMORY_CACHE="128MiB", BRAINWIRE_MEMORY_MEMTABLES="32MiB", BRAINWIRE_MEMORY_QUERY="256MiB")
    reports = {}
    for fx, data in zip(FIXTURES, datasets):
        source = root / f"{fx.name}.duckdb"
        write_source(source, data, fx.ddl)
        add_keyless_rows(source, fx)
        if getattr(fx, "per_file", False):
            split_per_file(source, root / f"{fx.name}_files", fx)
            source, types = root / f"{fx.name}_files", source_types(source, fx)
        else:
            types = source_types(source, fx)
        (root / f"{fx.name}.json").write_text(json.dumps(mapping_json(source, fx=fx, cache=cache)))
        (root / f"{fx.name}_open.json").write_text(
            json.dumps(mapping_json(source, governed=False, fx=fx, cache=cache)))
        (root / f"{fx.name}_ontology.json").write_text(json.dumps(oracle_ontology(fx, types)))
        for kind, suffix in (("governed", ""), ("ungoverned", "_open")):
            virtual, stored = fx.graphs[kind]
            if not materialize:
                run_cli(binary, env, "db", "create", stored, "--ontology", str(root / f"{fx.name}_ontology.json"))
            run_cli(binary, env, "vgraph", "create", virtual, "--mapping", str(root / f"{fx.name}{suffix}.json"))
            if materialize:
                reports[(fx.name, kind)] = cli_json(binary, env, "vgraph", "materialize", virtual, "--into", stored)
    return env, tokens, reports


def serve(binary, root, env):
    log = (root / "server.log").open("a")
    process = subprocess.Popen([str(binary), "serve"], env=env, stdout=log, stderr=log)
    host, port = env["BRAINWIRE_SERVER_LISTEN"].rsplit(":", 1)
    for _ in range(800):
        if process.poll() is not None:
            raise RuntimeError((root / "server.log").read_text())
        try:
            socket.create_connection((host, int(port)), timeout=0.1).close()
            return process, f"bolt://{host}:{port}"
        except OSError:
            time.sleep(0.025)
    process.kill()
    raise RuntimeError("server did not start")


def wait_cached(drivers, timeout=120):
    """Block until EXPLAIN reports `cache: true` on every virtual graph (the build runs in the background)."""
    deadline = time.monotonic() + timeout
    for fx in FIXTURES:
        for virtual, _ in fx.graphs.values():
            with drivers["admin"].session(database=virtual) as session:
                while not session.run("EXPLAIN MATCH (n) RETURN n").single()["cache"]:
                    if time.monotonic() > deadline:
                        raise RuntimeError(f"cache of {virtual} never became ready")
                    time.sleep(0.05)


def apply_changes(root, fx):
    """Mutate the fixture's source files (the table's own file for a directory source)."""
    import duckdb
    for table, statement in fx.changes:
        per_file = getattr(fx, "per_file", False)
        path = root / f"{fx.name}_files" / f"{table}.duckdb" if per_file else root / f"{fx.name}.duckdb"
        con = duckdb.connect(str(path))
        con.execute(statement.format(t=f'w."{table}"' if per_file else f'"{table}"'))
        con.close()


def source_rows(root, fx):
    """Rows with a whole key in the fixture's count table, read from its source file."""
    import duckdb
    per_file = getattr(fx, "per_file", False)
    t = fx.count_table
    con = duckdb.connect(str(root / f"{fx.name}_files" / f"{t}.duckdb" if per_file else root / f"{fx.name}.duckdb"),
                         read_only=True)
    try:
        keyed = " AND ".join(f'"{k}" IS NOT NULL' for n in fx.nodes if n["table"] == t for k in n["key"])
        return con.execute(f'SELECT count(*) FROM {"w." if per_file else ""}"{t}" WHERE {keyed}').fetchone()[0]
    finally:
        con.close()


# ---------------------------------------------------------------- comparison

def execute(session, query, params, claims, drop):
    """Rows as normalised tuples, or ("error", code, message) for a Neo4j error reply.

    Driver and connection failures are not Neo4jError and propagate: they fail the run."""
    try:
        q = Query(query, metadata={"brainwire_visibility": claims}) if claims else query
        result = session.run(q, params)
        return [tuple(norm(record[key], drop) for key in result.keys()) for record in result]
    except Neo4jError as error:
        return ("error", error.code, str(error)[:160])


def is_error(result):
    return isinstance(result, tuple)


def same(ordered, a, b):
    """Row equality; errors never compare equal here (see `judge`)."""
    if is_error(a) or is_error(b):
        return False
    return a == b if ordered else Counter(a) == Counter(b)


def judge(entry, actual, expected):
    """None when the pair agrees, else a reason. Both-error is accepted only for a whitelisted entry."""
    ordered, _, _, *expect = entry
    code = expect[0] if expect else None
    if code is not None:
        ok = is_error(actual) and is_error(expected) and actual[1] == expected[1] == code
        return None if ok else f"expected both graphs to fail with {code}"
    return None if same(ordered, actual, expected) else "results differ or one side errored"


def compare(drivers, virtual_graph, stored_graph, fx):
    failures, counts, errors, empty, canary = [], {}, 0, {}, {}
    for reader, claims in READERS.items():
        principal = "admin" if claims is None else "delegate"
        with drivers[principal].session(database=virtual_graph) as virtual, \
                drivers[principal].session(database=stored_graph) as stored:
            for entry in fx.in_scope:
                _, query, params, *_ = entry
                actual = execute(virtual, query, params, claims, ())
                expected = execute(stored, query, params, claims, ("edge_key",))
                counts[reader] = counts.get(reader, 0) + 1
                errors += is_error(actual) and is_error(expected)
                if not is_error(actual) and not actual:
                    empty[reader] = empty.get(reader, 0) + 1
                if query == fx.canary_query:
                    canary[reader] = actual[0][0][1] if not is_error(actual) else actual
                reason = judge(entry, actual, expected)
                if reason:
                    failures.append({"reader": reader, "query": query, "params": params, "reason": reason,
                                     "virtual": repr(actual)[:400], "stored": repr(expected)[:400]})
            for query, params, code in DISCOVERY:
                actual = scrub_rows(execute(virtual, query, params, claims, ()), False)
                expected = scrub_rows(execute(stored, query, params, claims, ()), True)
                counts[reader + "_discovery"] = counts.get(reader + "_discovery", 0) + 1
                if not is_error(actual) and actual:
                    counts[reader + "_discovery_rows"] = counts.get(reader + "_discovery_rows", 0) + 1
                reason = judge_discovery(code, actual, expected)
                if reason:
                    failures.append({"reader": reader, "query": query, "params": params, "reason": reason,
                                     "virtual": repr(actual)[:400], "stored": repr(expected)[:400]})
            for query in fx.out_of_scope:
                actual = execute(virtual, query, {}, claims, ())
                counts[reader + "_out_of_scope"] = counts.get(reader + "_out_of_scope", 0) + 1
                if not is_error(actual) or actual[1] != NOT_SUPPORTED:
                    failures.append({"reader": reader, "query": query, "expected": NOT_SUPPORTED, "virtual": repr(actual)[:400]})
    return failures, counts, errors, empty, canary


MIN_DISCOVERY_ROWS = 10  # of the DISCOVERY queries (the index inventories are empty by design)
MAX_EMPTY_UNRESTRICTED = 8  # of the in-scope queries; more means the corpus or the data went vacuous


def canary_failures(canary, empty, acl, customers):
    """Checks that the comparison is not vacuous: ACLs bite, the hidden reader sees nothing, data is non-empty."""
    problems = []
    unrestricted, restricted, nothing = (canary.get(r) for r in READERS)
    if unrestricted != customers:
        problems.append(f"unrestricted reader counts {unrestricted} customers, expected {customers}")
    if not (isinstance(restricted, int) and isinstance(unrestricted, int) and 0 < restricted < unrestricted):
        problems.append(f"restricted reader must see strictly fewer (but some) customers: {restricted} vs {unrestricted}")
    if nothing != 0:
        problems.append(f"the nothing reader must see 0 customers, saw {nothing}")
    sent, updated = acl or (0, 0)
    if acl is not None and not (sent > 0 and updated == sent):
        problems.append(f"db.setNodeAcls updated {updated} of {sent} entries")
    if empty.get("unrestricted", 0) > MAX_EMPTY_UNRESTRICTED:
        problems.append(f"{empty['unrestricted']} unrestricted in-scope queries returned no rows (bound {MAX_EMPTY_UNRESTRICTED})")
    return problems


def open_canary_failures(canary, empty, customers):
    """The ungoverned pair: the unrestricted reader sees every customer, restricted readers none."""
    problems = []
    if canary.get("unrestricted") != customers:
        problems.append(f"ungoverned: unrestricted reader counts {canary.get('unrestricted')} customers, expected {customers}")
    for reader in ("restricted", "nothing"):
        if canary.get(reader) != 0:
            problems.append(f"ungoverned: the {reader} reader must see 0 customers, saw {canary.get(reader)}")
    if empty.get("unrestricted", 0) > MAX_EMPTY_UNRESTRICTED:
        problems.append(f"ungoverned: {empty['unrestricted']} unrestricted in-scope queries returned no rows")
    return problems


def parse_args(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--oracle", choices=("bolt", "materialize"), default="bolt",
                        help="how the stored oracle is built: loaded over Bolt (default), or by `vgraph materialize`, "
                             "then changed at the source, materialized again and compared again")
    parser.add_argument("--cache", action="store_true",
                        help='create the virtual graphs with "cache": true and compare once each cache is ready')
    return parser.parse_args(argv)


def check_pairs(drivers, fx, rows, acl):
    """Compare each pair of a fixture; returns ({pair: report}, failures, problems)."""
    report, failures, problems = {}, [], []
    for pair, (virtual, stored_graph) in fx.graphs.items():
        pair_failures, counts, errors, empty, canary = compare(drivers, virtual, stored_graph, fx)
        failures += [dict(f, graphs=f"{fx.name}/{pair}") for f in pair_failures]
        problems += [f"{fx.name}/{pair}: {reader} got rows from only {counts.get(reader + '_discovery_rows', 0)} "
                     f"discovery queries" for reader in READERS
                     if counts.get(reader + "_discovery_rows", 0) < MIN_DISCOVERY_ROWS]
        problems += (canary_failures(canary, empty, acl, rows) if pair == "governed"
                     else open_canary_failures(canary, empty, rows))
        report[pair] = {"queries_per_reader": counts, "error_pairs": errors, "empty_results": empty, "canary_rows": canary}
    return report, failures, problems


def connect(uri, tokens):
    return {name: GraphDatabase.driver(uri, auth=(name, token), max_transaction_retry_time=0)
            for name, token in tokens.items()}


def stop(process):
    process.terminate()
    process.wait(timeout=30)


def materialize_problems(fx, kind, first, second):
    """The second materialization must be incremental and must have seen the deleted node's edges dangle."""
    tables = second["tables"]
    problems = [f"{fx.name}/{kind}: {name} rewrote everything (unchanged 0)" for name, t in tables.items()
                if t["unchanged"] <= 0]
    before, after = first["tables"][fx.deleted_edge]["dangling"], tables[fx.deleted_edge]["dangling"]
    if after <= before:
        problems.append(f"{fx.name}/{kind}: dangling {fx.deleted_edge} went {before} -> {after}, expected an increase")
    return problems


def main():
    args = parse_args()
    materialize = args.oracle == "materialize"
    datasets = [fx.dataset() for fx in FIXTURES]
    with tempfile.TemporaryDirectory(prefix="brainwire-virtual-differential-") as temporary:
        root, binary = Path(temporary), args.binary.resolve()
        report, failures, problems = {}, [], []
        env, tokens, first = prepare(binary, root, datasets, materialize, args.cache)
        process, uri = serve(binary, root, env)
        try:
            drivers = connect(uri, tokens)
            try:
                if args.cache:
                    wait_cached(drivers)
                for fx, data in zip(FIXTURES, datasets):
                    acl = None
                    if not materialize:
                        (_, stored), (_, stored_open) = fx.graphs["governed"], fx.graphs["ungoverned"]
                        with drivers["admin"].session(database=stored) as session:
                            acl = load_oracle(session, data, fx=fx)
                        with drivers["admin"].session(database=stored_open) as session:
                            load_oracle(session, data, governed=False, fx=fx)
                    pairs, pair_failures, pair_problems = check_pairs(drivers, fx, len(data[fx.count_table]), acl)
                    report[fx.name] = dict({"acl_sent_updated": acl} if acl else {}, **pairs)
                    failures += pair_failures
                    problems += pair_problems
            finally:
                for driver in drivers.values():
                    driver.close()
        finally:
            stop(process)
        if materialize and not (failures or problems):
            for fx in FIXTURES:
                apply_changes(root, fx)
            for fx in FIXTURES:
                for kind, (virtual, stored) in fx.graphs.items():
                    second = cli_json(binary, env, "vgraph", "materialize", virtual, "--into", stored)
                    problems += materialize_problems(fx, kind, first[(fx.name, kind)], second)
                    report[fx.name].setdefault("materialize", {})[kind] = {"first": first[(fx.name, kind)]["tables"],
                                                                           "second": second["tables"]}
            process, uri = serve(binary, root, env)
            try:
                drivers = connect(uri, tokens)
                try:
                    if args.cache:
                        wait_cached(drivers)
                    for fx in FIXTURES:
                        pairs, pair_failures, pair_problems = check_pairs(drivers, fx, source_rows(root, fx), None)
                        report[fx.name]["after_change"] = pairs
                        failures += [dict(f, phase="after_change") for f in pair_failures]
                        problems += [f"after change: {p}" for p in pair_problems]
                finally:
                    for driver in drivers.values():
                        driver.close()
            finally:
                stop(process)
    print(json.dumps(dict(report, canary_problems=problems, failures=failures), indent=1, ensure_ascii=False))
    sys.exit(1 if failures or problems else 0)


if __name__ == "__main__":
    main()
