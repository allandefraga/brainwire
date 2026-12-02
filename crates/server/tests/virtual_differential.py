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

Needs `duckdb==1.5.5` (the version the binary embeds) and the neo4j driver. Exit 1 on any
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

from neo4j import GraphDatabase, Query
from neo4j.exceptions import Neo4jError
from neo4j.graph import Node, Path as GraphPath, Relationship

VIRTUAL, STORED = "vshop", "stored"
# Ungoverned: no ACL columns and no ACL stamps; a restricted reader sees nothing of either.
VIRTUAL_OPEN, STORED_OPEN = "vshop_open", "stored_open"
PAIRS = {"governed": (VIRTUAL, STORED), "ungoverned": (VIRTUAL_OPEN, STORED_OPEN)}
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
        return ("list", tuple(go(v) for v in value))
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


def write_source(path, data):
    import duckdb  # imported here so the unit tests need no DuckDB
    con = duckdb.connect(str(path))
    con.execute(DDL)
    for table, rows in data.items():
        if rows:
            cols = list(rows[0])
            con.executemany(f"INSERT INTO {table} VALUES ({','.join('?' * len(cols))})", [[r[c] for c in cols] for r in rows])
    con.close()


def mapping_json(path, governed=True):
    """The governed mapping reads the ACL columns; the ungoverned one declares none."""
    nodes = [{"label": n["label"], "table": n["table"], "key": n["key"], "properties": n["properties"],
              **({"acl": {"allow": "acl_allow", "deny": "acl_deny"}} if n["acl"] and governed else {})}
             for n in NODES]
    return {"version": "1", "source": {"kind": "duckdb", "path": str(path)}, "governed": governed,
            "nodes": nodes, "edges": EDGES}


def exposed(spec):
    """Declared properties plus key columns under their own name (design: key columns are ordinary properties)."""
    props = dict(spec["properties"])
    for k in spec["key"]:
        props.setdefault(k, k)
    return props


def oracle_ontology():
    return {"version": "1",
            "nodes": [{"label": n["label"], "properties": list(exposed(n))} for n in NODES],
            "edges": [{"type": e["type"], "from": {"label": e["source"]["label"]}, "to": {"label": e["target"]["label"]},
                       "properties": ["edge_key"] + list(exposed(e)), "merge_key_fields": ["edge_key"]}
                      for e in EDGES]}


def oracle_statements(data, governed=True):
    """(cypher, rows) statements loading the oracle graph; on a governed oracle the last stamps ACLs
    (Ruling R10: NULL allow => none)."""
    statements, ids, acls = [], {}, []
    for n in NODES:
        rows, known = [], set()
        for r in data[n["table"]]:
            eid = entity_id([r[k] for k in n["key"]])
            known.add(eid)
            rows.append({"entity_id": eid, **{p: r[c] for p, c in exposed(n).items()}})
            if n["acl"] and r["acl_allow"] is not None:
                acls.append({"label": n["label"], "entityId": eid, "allow": r["acl_allow"], "deny": r["acl_deny"] or []})
        ids[n["label"]] = known
        sets = ", ".join(f"n.{p} = r.{p}" for p in exposed(n))
        statements.append((f"UNWIND $rows AS r MERGE (n:{n['label']} {{entity_id: r.entity_id}}) SET {sets}", rows))
    for e in EDGES:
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


def load_oracle(session, data, governed=True):
    """Load the oracle; returns (ACL entries sent, `updated` reported by db.setNodeAcls)."""
    sent = updated = 0
    for query, rows in oracle_statements(data, governed):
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
]

# differential.py queries with no counterpart above, and why. A construct outside V1 is still
# checked through OUT_OF_SCOPE (one query per construct, not one per dropped query).
DROPPED = [
    ("MATCH (n) RETURN count(n) AS n", "unlabeled node pattern (out of scope)"),
    ("MATCH (n) RETURN labels(n) AS l, count(*) AS c", "unlabeled node pattern (out of scope)"),
    ("MATCH ()-[r]->() RETURN type(r) AS t, count(*) AS c", "untyped relationship (out of scope)"),
    ("MATCH (p:Person {entity_id: 'p0005'})-[:KNOWS*1..2]->(x) RETURN DISTINCT x.entity_id", "variable-length relationship (out of scope)"),
    ("MATCH (p:Person {entity_id: 'p0005'})-[r:KNOWS*2]->(x) RETURN x.entity_id, size(r) AS hops", "variable-length relationship (out of scope)"),
    ("MATCH (p:Person {entity_id: 'p0005'})-[:KNOWS]-(x) RETURN x.entity_id", "undirected relationship (out of scope)"),
    ("MATCH (p:Person {entity_id: 'p0005'})-[r]->(x) RETURN type(r) AS t, labels(x) AS l, count(*) AS c", "untyped relationship (out of scope)"),
    ("MATCH (p:Person {entity_id: 'p0005'})--(x) RETURN count(x) AS c", "undirected, untyped relationship (out of scope)"),
    ("UNWIND $ids AS id MATCH (p:Person {entity_id: id}) RETURN id, p.name", "UNWIND (out of scope)"),
    ("UNWIND [1, 2, 3] AS x UNWIND [x, x * 10] AS y RETURN x, y", "UNWIND (out of scope)"),
    ("MATCH (p:Person) WHERE p.entity_id < 'p0010' RETURN p.entity_id, [t IN p.tags WHERE t STARTS WITH 't' | toUpper(t)] AS tags", "list comprehension (out of scope); no list property in this fixture"),
    ("MATCH (p:Person) WHERE p.entity_id < 'p0005' RETURN p {.name, .age, kind: 'person'} AS m", "map projection (out of scope)"),
    ("MATCH (p:Person) WHERE p.entity_id < 'p0005' RETURN size(keys(p)) AS k, 'name' IN keys(p) AS has_name, properties(p).name AS n", "keys() and properties() are outside the V1 function list"),
    ("MATCH (p:Person) WHERE p.entity_id < 'p0005' RETURN head(p.tags) AS h, last(p.tags) AS l, size(p.tags) AS s, p.tags[0] AS first, p.tags[1..] AS rest", "head()/last() outside the function list, index and slice out of scope; no list property in this fixture"),
    ("MATCH (p:Person) WHERE any(t IN p.tags WHERE t = 'gold') RETURN count(p) AS c", "quantifier (out of scope)"),
    ("MATCH (p:Person) WHERE p.entity_id < 'p0050' AND all(t IN p.tags WHERE size(t) > 3) RETURN count(p) AS c", "quantifier (out of scope)"),
    ("RETURN reduce(s = 0, x IN range(1, 10) | s + x) AS total, range(0, 10, 3) AS r", "reduce and RETURN without MATCH (out of scope)"),
    ("MATCH (p:Person) WHERE (p)-[:OWNS]->(:Car {brand: 'Fiat'}) RETURN count(p) AS c", "pattern predicate (out of scope)"),
    ("MATCH (p:Person) WHERE NOT (p)-[:WORKS_AT]->() RETURN count(p) AS c", "pattern predicate (out of scope)"),
    ("MATCH (p:Person) WHERE exists((p)<-[:KNOWS]-()) RETURN count(p) AS c", "exists() (out of scope)"),
    ("MATCH path = (p:Person {entity_id: 'p0005'})-[:KNOWS]->(f) RETURN path", "path variable (out of scope)"),
    ("MATCH path = (p:Person {entity_id: 'p0005'})-[:KNOWS*2]->(f) RETURN length(path) AS l, [n IN nodes(path) | n.entity_id] AS ids", "path variable, variable length, list comprehension (out of scope)"),
    ("MATCH (p:Person {entity_id: 'p0005'})-[:OWNS]->(c) RETURN collect(c) AS cars", "collect of nodes (known V1 limit)"),
    ("MATCH (p:Person {entity_id: 'p0005'}) MATCH (p)-[r:KNOWS]->() RETURN startNode(r) = p AS starts, endNode(r) <> p AS other", "startNode()/endNode() outside the function list; nodes are not values"),
    ("RETURN toInteger(3.9) AS a, toFloat('2.5') AS b, abs(-4) AS c, ceil(1.2) AS d, floor(-1.2) AS e, sqrt(16) AS f, sign(-3) AS g, coalesce(null, null) AS h", "ceil/floor/sqrt/sign outside the function list, RETURN without MATCH; toInteger differences are a known limit"),
    ("MATCH (e:Person {entity_id: 'p0007'}) WITH e MATCH (e)-[r]-(neighbor) RETURN e, r, neighbor", "undirected, untyped relationship (out of scope)"),
    ("MATCH (e:Person {entity_id: 'p0007'}) WITH e OPTIONAL MATCH (e)-[r:KNOWS|WORKS_AT]-(neighbor) WHERE NOT neighbor:City RETURN e AS a, r AS r, neighbor AS b", "undirected, multi-type relationship (out of scope)"),
    ("MATCH (e:Person {entity_id: 'p0007'}) WITH e OPTIONAL MATCH (e)-[r]-(neighbor) RETURN e AS a, r AS r, neighbor AS b UNION MATCH (e:Person {entity_id: 'p0007'}) MATCH (e)-[]-(mid)-[r2]-(neighbor) WHERE NOT mid:City AND neighbor <> e RETURN mid AS a, r2 AS r, neighbor AS b", "undirected, untyped relationships (out of scope)"),
    ("MATCH (e:Person {entity_id: 'p0007'}) WITH e MATCH (e)-[r]-(n) WHERE NOT n:City RETURN type(r) AS rel, labels(n)[0] AS label, count(*) AS c ORDER BY c DESC, rel, label", "undirected, untyped relationship and index (out of scope)"),
    ("MATCH (e:Person {entity_id: 'p0007'})-[]-(m)-[r2]-(n) WHERE NOT m:City AND NOT n:City AND n <> e RETURN labels(m)[0] AS via, type(r2) AS rel, labels(n)[0] AS label, count(*) AS c ORDER BY c DESC, via, rel, label", "undirected, untyped relationships and index (out of scope)"),
    ("MATCH (n) WHERE any(lbl IN labels(n) WHERE lbl IN $types) AND n.missing IS NULL RETURN count(n) AS c", "unlabeled node pattern and quantifier (out of scope)"),
    ("MATCH (n) WHERE NOT 'Person' IN labels(n) RETURN count(n) AS c", "unlabeled node pattern; IN over a non-literal list (out of scope)"),
    ("MATCH (n:Company)-[r]->(m) RETURN count(r) AS c", "untyped relationship (out of scope)"),
    ("MATCH (a:Person)-[r:KNOWS]->(b) WHERE a.entity_id = 'p0001' RETURN labels(a) AS la, labels(b) AS lb, keys(r) AS k", "keys() is outside the function list"),
    ("MATCH path = (p:Person {entity_id: 'p0009'})-[*1..2]->(x) RETURN labels(x)[0] AS label, length(path) AS hops, count(*) AS c", "path variable, variable length, untyped (out of scope)"),
    ("UNWIND range(1, 600, 37) AS i MATCH (p:Person {entity_id: 'p' + substring(toString(10000 + i), 1)}) RETURN p.entity_id AS id ORDER BY id", "UNWIND (out of scope)"),
    ("MATCH (p:Person) WHERE p.age > 30 AND p.score >= 50 RETURN count(p) AS c, percentileDisc(p.age, 0.5) AS median, stdev(p.score) > 0 AS spread", "percentileDisc and stdev are outside the aggregate list"),
    ("MATCH (n:Person:Car) RETURN count(n) AS c", "multi-label node pattern (out of scope)"),
    ("MATCH (n:Person) WHERE n.entity_id = 'p0001' RETURN {a: n.name, b: [n.age]} AS m", "map and list literals (out of scope)"),
    ("MATCH (p:Person) WHERE p.entity_id IN ['p0001', 'p0002'] SET p.touched = true RETURN count(p) AS c", "write (virtual graphs are read-only)"),
]
# Rewritten without part of them: round() (outside the function list) in the two avg queries;
# replace/substring/split and toInteger('12') in the string-function query; the [0..0] slice in
# the count(DISTINCT) query; 2 ^ 10, -3 % 2, 'x' + 1 and [1] + [2, 3] in the literal arithmetic
# query (pow returns a float, mixed-type arithmetic and list literals are refused).

OUT_OF_SCOPE = [
    "MATCH (n) RETURN count(n) AS n",
    "MATCH (c:Customer {entity_id: '1'})-[:BOUGHT]->(p) RETURN collect(p) AS items",
    "RETURN 1 AS one",
    "MATCH (c:Customer) RETURN substring(c.name, 0, 2) AS f LIMIT 1",
    "MATCH (p:Product) RETURN round(avg(p.price), 2) AS a",
    "MATCH (c:Customer) RETURN replace(c.name, 'a', '_') AS e LIMIT 1",
    "MATCH (c:Customer {entity_id: '1'})-[:BOUGHT*1..2]->(x) RETURN x.entity_id",
    "MATCH p = (c:Customer {entity_id: '1'})-[:BOUGHT]->(x) RETURN p",
    "MATCH (c:Customer {entity_id: '1'})-[:BOUGHT]-(x) RETURN x.entity_id",
    "MATCH (c:Customer {entity_id: '1'})-[r]->(x) RETURN type(r)",
    "MATCH (c:Customer {entity_id: '1'})-[:BOUGHT|VISITED]->(x) RETURN x.entity_id",
    "MATCH (n:Customer:Product) RETURN count(n)",
    "UNWIND [1, 2] AS x MATCH (c:Customer {entity_id: toString(x)}) RETURN c.name",
    "MATCH (c:Customer) WHERE exists((c)-[:BOUGHT]->()) RETURN count(c)",
    "MATCH (c:Customer) WHERE (c)-[:BOUGHT]->(:Product) RETURN count(c)",
    "MATCH (c:Customer) RETURN [x IN [1, 2] WHERE x > 1 | x * 2] AS l LIMIT 1",
    "RETURN reduce(s = 0, x IN [1, 2, 3] | s + x) AS total",
    "MATCH (c:Customer) WHERE any(x IN [1, 2] WHERE x = 1) RETURN count(c)",
    "MATCH (c:Customer) RETURN c {.name, kind: 'c'} AS m LIMIT 1",
    "MATCH (c:Customer) WHERE c.name =~ 'A.*' RETURN count(c)",
    "MATCH (c:Customer) RETURN [1, 2, 3][0] AS first LIMIT 1",
    "MATCH (c:Customer) RETURN id(c) LIMIT 1",
    "CREATE (:Customer {name: 'Dee'})",
    "MATCH (c:Customer {entity_id: '1'}) SET c.name = 'x'",
    "CALL db.labels() YIELD label RETURN label",
]


# ---------------------------------------------------------------- server

def free_port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def sha(token):
    return hashlib.sha256(token.encode()).hexdigest()


def run_cli(binary, env, *args):
    subprocess.check_call([str(binary), *args], env=env, stdout=subprocess.DEVNULL)


def start(binary, root, data):
    source = root / "shop.duckdb"
    write_source(source, data)
    tokens = {"admin": secrets.token_hex(32), "delegate": secrets.token_hex(32)}
    graphs = [g for pair in PAIRS.values() for g in pair]
    policy = {"principals": [
        {"id": "admin", "token_sha256": sha(tokens["admin"]), "graphs": {g: "write" for g in graphs},
         "instance_admin": True},
        {"id": "delegate", "token_sha256": sha(tokens["delegate"]), "graphs": {g: "read" for g in graphs},
         "instance_admin": False, "visibility_delegate": True}]}
    (root / "policy.json").write_text(json.dumps(policy))
    (root / "mapping.json").write_text(json.dumps(mapping_json(source)))
    (root / "mapping_open.json").write_text(json.dumps(mapping_json(source, governed=False)))
    (root / "ontology.json").write_text(json.dumps(oracle_ontology()))
    port = free_port()
    env = {k: v for k, v in os.environ.items() if not k.startswith("BRAINWIRE_")}
    env.update(BRAINWIRE_SERVER_DATA_DIR=str(root / "data"), BRAINWIRE_SERVER_DEFAULT_DATABASE=STORED,
               BRAINWIRE_SERVER_LISTEN=f"127.0.0.1:{port}", BRAINWIRE_SERVER_AUTH_FILE=str(root / "policy.json"),
               BRAINWIRE_MEMORY_CACHE="128MiB", BRAINWIRE_MEMORY_MEMTABLES="32MiB", BRAINWIRE_MEMORY_QUERY="256MiB")
    for stored in (STORED, STORED_OPEN):
        run_cli(binary, env, "db", "create", stored, "--ontology", str(root / "ontology.json"))
    run_cli(binary, env, "vgraph", "create", VIRTUAL, "--mapping", str(root / "mapping.json"))
    run_cli(binary, env, "vgraph", "create", VIRTUAL_OPEN, "--mapping", str(root / "mapping_open.json"))
    log = (root / "server.log").open("w")
    process = subprocess.Popen([str(binary), "serve"], env=env, stdout=log, stderr=log)
    for _ in range(800):
        if process.poll() is not None:
            raise RuntimeError((root / "server.log").read_text())
        try:
            socket.create_connection(("127.0.0.1", port), timeout=0.1).close()
            return process, f"bolt://127.0.0.1:{port}", tokens
        except OSError:
            time.sleep(0.025)
    process.kill()
    raise RuntimeError("server did not start")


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


def compare(drivers, virtual_graph=VIRTUAL, stored_graph=STORED):
    failures, counts, errors, empty, canary = [], {}, 0, {}, {}
    for reader, claims in READERS.items():
        principal = "admin" if claims is None else "delegate"
        with drivers[principal].session(database=virtual_graph) as virtual, \
                drivers[principal].session(database=stored_graph) as stored:
            for entry in IN_SCOPE:
                _, query, params, *_ = entry
                actual = execute(virtual, query, params, claims, ())
                expected = execute(stored, query, params, claims, ("edge_key",))
                counts[reader] = counts.get(reader, 0) + 1
                errors += is_error(actual) and is_error(expected)
                if not is_error(actual) and not actual:
                    empty[reader] = empty.get(reader, 0) + 1
                if query == CANARY_QUERY:
                    canary[reader] = actual[0][0][1] if not is_error(actual) else actual
                reason = judge(entry, actual, expected)
                if reason:
                    failures.append({"reader": reader, "query": query, "params": params, "reason": reason,
                                     "virtual": repr(actual)[:400], "stored": repr(expected)[:400]})
            for query in OUT_OF_SCOPE:
                actual = execute(virtual, query, {}, claims, ())
                counts[reader + "_out_of_scope"] = counts.get(reader + "_out_of_scope", 0) + 1
                if not is_error(actual) or actual[1] != NOT_SUPPORTED:
                    failures.append({"reader": reader, "query": query, "expected": NOT_SUPPORTED, "virtual": repr(actual)[:400]})
    return failures, counts, errors, empty, canary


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
    sent, updated = acl
    if not (sent > 0 and updated == sent):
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


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--binary", type=Path, required=True)
    args = parser.parse_args()
    data = dataset()
    with tempfile.TemporaryDirectory(prefix="brainwire-virtual-differential-") as temporary:
        process, uri, tokens = start(args.binary.resolve(), Path(temporary), data)
        try:
            drivers = {name: GraphDatabase.driver(uri, auth=(name, token), max_transaction_retry_time=0)
                       for name, token in tokens.items()}
            try:
                with drivers["admin"].session(database=STORED) as session:
                    acl = load_oracle(session, data)
                with drivers["admin"].session(database=STORED_OPEN) as session:
                    load_oracle(session, data, governed=False)
                report, failures, problems = {"acl_sent_updated": acl}, [], []
                for pair, (virtual, stored) in PAIRS.items():
                    pair_failures, counts, errors, empty, canary = compare(drivers, virtual, stored)
                    failures += [dict(f, graphs=pair) for f in pair_failures]
                    customers = len(data["customers"])
                    problems += (canary_failures(canary, empty, acl, customers) if pair == "governed"
                                 else open_canary_failures(canary, empty, customers))
                    report[pair] = {"queries_per_reader": counts, "error_pairs": errors, "empty_results": empty,
                                    "canary_customers": canary}
            finally:
                for driver in drivers.values():
                    driver.close()
        finally:
            process.terminate()
            process.wait(timeout=30)
    print(json.dumps(dict(report, canary_problems=problems, failures=failures), indent=1, ensure_ascii=False))
    sys.exit(1 if failures or problems else 0)


if __name__ == "__main__":
    main()
