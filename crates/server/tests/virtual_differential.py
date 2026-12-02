"""Differential oracle: a virtual graph against the same tables loaded into a stored graph.

Builds a synthetic DuckDB file (customers, products, stores with a composite key, order
lines with repeated pairs, NULLs, Unicode, ACL lists), serves it as a virtual graph, loads
a stored oracle graph from the same rows through the Bolt client (nodes keyed by the
canonical entity_id, edges keyed by an `edge_key` property, ACLs through db.setNodeAcls,
dangling edges skipped), then runs one corpus on both graphs under three readers and
compares results as multisets (row order when the query is ordered). Queries outside the
V1 scope must fail on the virtual graph with Neo.ClientError.Statement.NotSupported.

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
NOT_SUPPORTED = "Neo.ClientError.Statement.NotSupported"
HIDDEN = {"principals": ["user:nobody"]}
READERS = {"unrestricted": None, "restricted": {"principals": ["user:a"]}, "nothing": HIDDEN}

NODES = [
    {"label": "Customer", "table": "customers", "key": ["customer_id"], "acl": True,
     "properties": {"name": "name", "city": "city", "age": "age", "active": "active",
                    "score": "score", "joined": "joined"}},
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
  score DOUBLE, joined DATE, acl_allow VARCHAR[], acl_deny VARCHAR[]);
CREATE TABLE products(sku VARCHAR, title VARCHAR, price DOUBLE, category VARCHAR, acl_allow VARCHAR[], acl_deny VARCHAR[]);
CREATE TABLE stores(region VARCHAR, code INTEGER, name VARCHAR, acl_allow VARCHAR[], acl_deny VARCHAR[]);
CREATE TABLE order_lines(line_id BIGINT, customer_id BIGINT, sku VARCHAR, qty INTEGER, note VARCHAR);
CREATE TABLE visits(customer_id BIGINT, region VARCHAR, code INTEGER, visit_no INTEGER, minutes DOUBLE);
"""


# ---------------------------------------------------------------- normaliser

def node_key(node):
    return ("node", tuple(sorted(node.labels)), node.get("entity_id"))


def norm(value, drop_rel_props=()):
    """differential.py's normaliser; `drop_rel_props` removes oracle-only relationship properties (R4)."""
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


def mapping_json(path):
    nodes = [{"label": n["label"], "table": n["table"], "key": n["key"], "properties": n["properties"],
              **({"acl": {"allow": "acl_allow", "deny": "acl_deny"}} if n["acl"] else {})} for n in NODES]
    return {"version": "1", "source": {"kind": "duckdb", "path": str(path)}, "governed": True,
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


def oracle_statements(data):
    """(cypher, rows) statements loading the oracle graph; the last stamps ACLs (Ruling R10: NULL allow => none)."""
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
    statements.append(("CALL db.setNodeAcls($rows) YIELD updated RETURN updated", acls))
    return statements


def load_oracle(session, data):
    """Load the oracle; returns (ACL entries sent, `updated` reported by db.setNodeAcls)."""
    sent = updated = 0
    for query, rows in oracle_statements(data):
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
]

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
    policy = {"principals": [
        {"id": "admin", "token_sha256": sha(tokens["admin"]), "graphs": {VIRTUAL: "write", STORED: "write"},
         "instance_admin": True},
        {"id": "delegate", "token_sha256": sha(tokens["delegate"]), "graphs": {VIRTUAL: "read", STORED: "read"},
         "instance_admin": False, "visibility_delegate": True}]}
    (root / "policy.json").write_text(json.dumps(policy))
    (root / "mapping.json").write_text(json.dumps(mapping_json(source)))
    (root / "ontology.json").write_text(json.dumps(oracle_ontology()))
    port = free_port()
    env = {k: v for k, v in os.environ.items() if not k.startswith("BRAINWIRE_")}
    env.update(BRAINWIRE_SERVER_DATA_DIR=str(root / "data"), BRAINWIRE_SERVER_DEFAULT_DATABASE=STORED,
               BRAINWIRE_SERVER_LISTEN=f"127.0.0.1:{port}", BRAINWIRE_SERVER_AUTH_FILE=str(root / "policy.json"),
               BRAINWIRE_MEMORY_CACHE="128MiB", BRAINWIRE_MEMORY_MEMTABLES="32MiB", BRAINWIRE_MEMORY_QUERY="256MiB")
    run_cli(binary, env, "db", "create", STORED, "--ontology", str(root / "ontology.json"))
    run_cli(binary, env, "vgraph", "create", VIRTUAL, "--mapping", str(root / "mapping.json"))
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


def compare(drivers):
    failures, counts, errors, empty, canary = [], {}, 0, {}, {}
    for reader, claims in READERS.items():
        principal = "admin" if claims is None else "delegate"
        with drivers[principal].session(database=VIRTUAL) as virtual, drivers[principal].session(database=STORED) as stored:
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
                failures, counts, errors, empty, canary = compare(drivers)
                problems = canary_failures(canary, empty, acl, len(data["customers"]))
            finally:
                for driver in drivers.values():
                    driver.close()
        finally:
            process.terminate()
            process.wait(timeout=30)
    print(json.dumps({"queries_per_reader": counts, "error_pairs": errors, "empty_results": empty,
                      "canary_customers": canary, "acl_sent_updated": acl, "canary_problems": problems,
                      "failures": failures}, indent=1, ensure_ascii=False))
    sys.exit(1 if failures or problems else 0)


if __name__ == "__main__":
    main()
