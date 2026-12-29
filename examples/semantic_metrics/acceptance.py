"""Compare metrics with a brute-force count in Python, over random graphs and a real server.

    python -m examples.semantic_metrics.acceptance --binary target/debug/brainwire
    python -m examples.semantic_metrics.acceptance --image brainwire:local     # needs Docker

Each random graph is loaded as a stored graph, a virtual graph and a hybrid graph. A restricted reader
is compared with a graph that never held what is hidden from it.
"""
import argparse
import asyncio
from collections import defaultdict
from contextlib import contextmanager
from datetime import date, timedelta
import hashlib
import json
import math
import os
from pathlib import Path
import random
import secrets
import socket
import subprocess
import sys
import tempfile
import time

from neo4j import GraphDatabase

from brainwire.client import GraphClient
from brainwire.metrics import MetricError, Metrics

CITY = {"via": "-[:PLACED_BY]->(:Customer)"}
PRODUCT = {"via": "-[:CONTAINS]->(:Product)"}
SUPPLIER = {"via": "-[:CONTAINS]->(:Product)-[:SUPPLIED_BY]->(:Supplier)"}
CATALOG = {
    "version": 2,
    "entities": {
        "order": {"label": "Order", "time": "placed_at", "dimensions": {
            "status": {"property": "status"},
            "placed_at": {"property": "placed_at", "type": "time"},
            "region": {"property": "region", **CITY},
            "customer": {"property": "entity_id", **CITY},
            "category": {"property": "category", **PRODUCT},
            "brand": {"property": "brand", **PRODUCT},
            "country": {"property": "country", **SUPPLIER},
            "referrer_region": {"property": "region", "via": CITY["via"] + "<-[:REFERRED]-(:Customer)"},
            "launched": {"property": "launched", "type": "time", **PRODUCT}}},
        "customer": {"label": "Customer", "dimensions": {
            "region": {"property": "region"},
            "category": {"property": "category", "via": "<-[:PLACED_BY]-(:Order)-[:CONTAINS]->(:Product)"}}},
        "line": {"relationship": "CONTAINS", "source": "Order", "target": "Product", "time": "placed_at",
                 "dimensions": {
                     "status": {"property": "status", "from": "source"},
                     "placed_at": {"property": "placed_at", "type": "time", "from": "source"},
                     "region": {"property": "region", "from": "source", **CITY},
                     "category": {"property": "category", "from": "target"},
                     "country": {"property": "country", "from": "target", "via": "-[:SUPPLIED_BY]->(:Supplier)"},
                     "gift": {"property": "gift"}}},
    },
    "metrics": {
        "orders": {"entity": "order", "aggregation": "count"},
        "revenue": {"entity": "order", "aggregation": "sum", "property": "amount"},
        "average_order": {"entity": "order", "aggregation": "avg", "property": "amount"},
        "smallest": {"entity": "order", "aggregation": "min", "property": "amount"},
        "largest": {"entity": "order", "aggregation": "max", "property": "weight"},
        "statuses": {"entity": "order", "aggregation": "count_distinct", "property": "status"},
        "paid_revenue": {"entity": "order", "aggregation": "sum", "property": "amount",
                         "filters": [{"dimension": "status", "value": "paid"}]},
        "tool_revenue": {"entity": "order", "aggregation": "sum", "property": "amount",
                         "filters": [{"dimension": "category", "op": "in", "value": ["tool"]}]},
        "north_orders": {"entity": "order", "aggregation": "count",
                         "filters": [{"dimension": "region", "value": "north"}]},
        "paid_share": {"numerator": "paid_revenue", "denominator": "revenue"},
        "customers": {"entity": "customer", "aggregation": "count"},
        "revenue_per_customer": {"numerator": "revenue", "denominator": "customers"},
        "lines": {"entity": "line", "aggregation": "count"},
        "units": {"entity": "line", "aggregation": "sum", "property": "qty"},
        "units_per_order": {"numerator": "units", "denominator": "orders"},
    },
}
LABELS = {"Order": ("status", "amount", "weight", "placed_at"), "Customer": ("region",),
          "Product": ("category", "brand", "launched"), "Supplier": ("country",)}
EDGES = {"PLACED_BY": ("Order", "Customer"), "CONTAINS": ("Order", "Product"),
         "SUPPLIED_BY": ("Product", "Supplier"), "REFERRED": ("Customer", "Customer")}
READER = {"principals": ["user:ana"], "entry_strict": False}


# ---- a server ----

@contextmanager
def server(binary=None, image=None, memory="1g", **environment):
    """A private server; yields (connect(role), folder shared with it, its path there, root)."""
    root = Path(tempfile.mkdtemp(prefix="brainwire-metrics-"))
    name, process = f"bwgm-{secrets.token_hex(4)}", None
    tokens, principals = {}, []
    for role, extra in (("writer", {"instance_admin": True}), ("delegate", {"visibility_delegate": True}),
                        ("reader", {"node_visibility": READER})):
        tokens[role] = secrets.token_hex(32)
        principals.append({"id": role, "token_sha256": hashlib.sha256(tokens[role].encode()).hexdigest(),
                           "graphs": {"default": "write" if role == "writer" else "read",
                                      "m*": "write" if role == "writer" else "read"}, "instance_admin": False, **extra})
        (root / f"{role}.json").write_text(json.dumps({"principal": role, "credentials": tokens[role]}))
        (root / f"{role}.json").chmod(0o600)
    (root / "policy.json").write_text(json.dumps({"principals": principals}))
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        port = probe.getsockname()[1]
    try:
        if image:
            root.chmod(0o755)
            (root / "policy.json").chmod(0o644)
            here = "/work"
            flags = [item for key, value in environment.items() for item in ("-e", f"{key}={value}")]
            subprocess.run(["docker", "run", "-d", "--pull", "never", "--name", name, "-m", memory,
                            "-p", f"127.0.0.1:{port}:7687", "-v", f"{root}:/work:ro",
                            "-e", "BRAINWIRE_SERVER_AUTH_FILE=/work/policy.json",
                            "-e", "BRAINWIRE_SERVER_DEFAULT_DATABASE=default", *flags, image],
                           check=True, capture_output=True)
        else:
            here = str(root)
            env = {k: v for k, v in os.environ.items() if not k.startswith("BRAINWIRE_")}
            env.update(BRAINWIRE_SERVER_DATA_DIR=str(root / "data"), BRAINWIRE_SERVER_LISTEN=f"127.0.0.1:{port}",
                       BRAINWIRE_SERVER_AUTH_FILE=str(root / "policy.json"), BRAINWIRE_SERVER_DEFAULT_DATABASE="default",
                       BRAINWIRE_MEMORY_CACHE="64MiB", BRAINWIRE_MEMORY_MEMTABLES="16MiB", **environment)
            (root / "policy.json").chmod(0o600)
            process = subprocess.Popen([binary, "serve"], env=env, stdout=(root / "log").open("wb"),
                                       stderr=subprocess.STDOUT)
        uri, drivers = f"bolt://127.0.0.1:{port}", {}

        def connect(role):
            if role not in drivers:
                drivers[role] = GraphDatabase.driver(uri, auth=(role, tokens[role]))
            return drivers[role]

        connect.uri = uri
        for attempt in range(120):
            try:
                connect("writer").verify_connectivity()
                break
            except Exception:
                if attempt == 119:
                    log = subprocess.run(["docker", "logs", name], capture_output=True, text=True) if image else None
                    raise RuntimeError(log.stderr[-2000:] if log else (root / "log").read_text()[-2000:]) from None
                time.sleep(0.25)
        yield connect, root, here
        for driver in drivers.values():
            driver.close()
    finally:
        if process:
            process.terminate()
            process.wait(timeout=30)
        elif image:
            subprocess.run(["docker", "rm", "-fv", name], capture_output=True)
        subprocess.run(["rm", "-rf", str(root)])


class Reader(GraphClient):
    """A client that sends the caller's visibility with every read, as a trusted backend does."""

    @contextmanager
    def stream_cypher(self, query, parameters=None, *, fetch_size=200):
        with self.driver.session(database=self.database, default_access_mode="READ") as session:
            with session.begin_transaction(metadata={"brainwire_visibility": READER}) as tx:
                yield iter(tx.run(query, parameters or {}).data())


# ---- random graphs ----

def random_graph(seed):
    """Nodes {label: {id: properties}} with an `allow` list, and edges [(type, id, source, target, properties)]."""
    r = random.Random(seed)
    start = date(2023, 11, 1)

    def maybe(value, chance=0.15):
        return None if r.random() < chance else value

    def day():
        text = (start + timedelta(days=r.randrange(500))).isoformat()
        return text if r.random() < 0.5 else text + r.choice(["T00:00:00", "T10:30:00", "T23:59:59.5Z"])

    allow = lambda: r.choice([["user:ana"], ["user:ana", "group:x"], ["user:bob"], []])
    nodes = {
        "Order": {f"o{i}": {"status": maybe(r.choice(["paid", "open", "late"])), "amount": maybe(r.randrange(-20, 200)),
                            "weight": maybe(r.randrange(400) / 4), "placed_at": maybe(day()), "allow": allow()}
                  for i in range(r.choice([0, 1, 40, 70]))},
        "Customer": {f"c{i}": {"region": maybe(r.choice(["north", "south", "O'Brien`"])), "allow": allow()}
                     for i in range(12)},
        "Product": {f"p{i}": {"category": maybe(r.choice(["tool", "toy", "food"])), "brand": maybe(r.choice("ab")),
                              "launched": maybe(day()), "allow": allow()} for i in range(10)},
        "Supplier": {f"s{i}": {"country": maybe(r.choice(["BR", "CL"])), "allow": allow()} for i in range(5)},
    }
    edges = []
    for kind, (source, target) in EDGES.items():
        for one in nodes[source]:
            # None, one or several, with repeated pairs: two lines of the same product in one order.
            # In one graph of three every order has one customer.
            often = [0, 1, 2, 3, 4] if kind != "PLACED_BY" else [1] if seed % 3 == 2 else [0, 1, 1, 1, 2]
            for _ in range(r.choice(often)):
                other = r.choice(list(nodes[target]))
                properties = {"qty": maybe(r.randrange(1, 9)), "gift": maybe(r.random() < 0.3)} if kind == "CONTAINS" else {}
                edges.append((kind, f"e{len(edges)}", one, other, properties))
                if r.random() < 0.25 and often != [1]:
                    edges.append((kind, f"e{len(edges)}", one, other, dict(properties)))
    return nodes, edges


def visible(graph):
    nodes, edges = graph
    nodes = {label: {i: p for i, p in rows.items() if "user:ana" in p["allow"]} for label, rows in nodes.items()}
    return nodes, [e for e in edges if e[2] in nodes[EDGES[e[0]][0]] and e[3] in nodes[EDGES[e[0]][1]]]


def load_stored(writer, database, graph, labels=LABELS, types=EDGES, native=False):
    """Also with native dates, when the schema does not say that they are text."""
    nodes, edges = graph
    with writer.session(database="default") as session:
        session.run(f"CREATE DATABASE {database}").consume()
    with writer.session(database=database) as session:
        for label in labels:
            session.run(f"CALL db.createLabel('{label}')").consume()
        for kind in types:
            source, target = EDGES[kind]
            session.run(f"CALL db.createRelationshipType('{kind}', '{source}', '{target}', ['line'])").consume()
        for label in labels:
            text = lambda v: date.fromisoformat(v[:10]) if native and v else v
            rows = [{"id": i, "p": {k: text(v) if k in ("placed_at", "launched") else v
                                    for k, v in p.items() if k != "allow"}} for i, p in nodes[label].items()]
            session.run(f"UNWIND $rows AS row CREATE (n:{label} {{entity_id: row.id}}) SET n += row.p", rows=rows).consume()
            acl = [{"label": label, "entityId": i, "allow": p["allow"]} for i, p in nodes[label].items()]
            if acl:
                session.run("CALL db.setNodeAcls($rows) YIELD updated RETURN updated", rows=acl).consume()
        for kind in types:
            rows = [{"s": s, "t": t, "p": {**p, "line": i}} for k, i, s, t, p in edges if k == kind]
            source, target = EDGES[kind]
            session.run(f"UNWIND $rows AS row MATCH (s:{source} {{entity_id: row.s}}), (t:{target} {{entity_id: row.t}}) "
                        f"MERGE (s)-[e:{kind} {{line: row.p.line}}]->(t) SET e += row.p", rows=rows).consume()
            found = session.run(f"MATCH (:{source})-[e:{kind}]->(:{target}) RETURN count(e) AS n").single()["n"]
            assert found == len(rows), (kind, found, len(rows))


def write_tables(path, graph):
    import duckdb

    nodes, edges = graph
    types = {"amount": "BIGINT", "weight": "DOUBLE", "qty": "BIGINT", "gift": "BOOLEAN"}
    with duckdb.connect(str(path)) as db:
        for label, names in LABELS.items():
            columns = ", ".join(f"{name} {types.get(name, 'VARCHAR')}" for name in names)
            db.execute(f"CREATE TABLE t_{label} (id VARCHAR, {columns}, allow VARCHAR[])")
            if nodes[label]:
                db.executemany(f"INSERT INTO t_{label} VALUES ({', '.join('?' * (len(names) + 2))})",
                               [[i, *(p[n] for n in names), p["allow"]] for i, p in nodes[label].items()])
        for kind in EDGES:
            db.execute(f"CREATE TABLE {kind} (line VARCHAR, s VARCHAR, t VARCHAR, qty BIGINT, gift BOOLEAN)")
            rows = [[i, s, t, p.get("qty"), p.get("gift")] for k, i, s, t, p in edges if k == kind]
            if rows:
                db.executemany(f"INSERT INTO {kind} VALUES (?, ?, ?, ?, ?)", rows)
    path.chmod(0o644)


def mapping(path, labels=LABELS, types=EDGES):
    return {"version": "1", "source": {"kind": "duckdb", "path": path}, "governed": True,
            "nodes": [{"label": label, "table": f"t_{label}", "key": ["id"], "properties": {n: n for n in LABELS[label]},
                       "acl": {"allow": "allow"}} for label in labels],
            "edges": [link(kind) for kind in types]}


def link(kind):
    source, target = EDGES[kind]
    return {"type": kind, "table": kind, "key": ["line"], "source": {"label": source, "columns": ["s"]},
            "target": {"label": target, "columns": ["t"]},
            **({"properties": {"qty": "qty", "gift": "gift"}} if kind == "CONTAINS" else {})}


# ---- the same answers, by walking the graph in Python ----

class BruteForce:
    def __init__(self, graph):
        self.nodes, self.edges = graph
        self.next = defaultdict(set)
        for kind, _, source, target, _ in self.edges:
            self.next[kind, True, source].add(target)
            self.next[kind, False, target].add(source)

    def records(self, entity):
        if entity == "line":
            return [(e[1], e[4], {"source": e[2], "target": e[3]}) for e in self.edges if e[0] == "CONTAINS"]
        return [(i, p, {None: i}) for i, p in self.nodes[entity.capitalize()].items()]

    def value(self, node, name):
        if node is None:
            return None
        if name == "entity_id":
            return node
        return next(rows[node] for rows in self.nodes.values() if node in rows)[name]

    def answer(self, metrics, group_by=(), filters=(), time_range=None, order_by=None, limit=50):
        basics = {}
        for name in metrics:
            spec = CATALOG["metrics"][name]
            for part in ([spec["numerator"], spec["denominator"]] if "numerator" in spec else [name]):
                basics[part] = CATALOG["metrics"][part]
        # metric -> group (None for the total) -> {record: value}
        found = {name: defaultdict(dict) for name in basics}
        groups, shared = set(), set()
        for name, spec in basics.items():
            entity = CATALOG["entities"][spec["entity"]]
            keep = list(filters)
            for bound, op in (("from", ">="), ("to", "<")):
                if time_range and bound in time_range:
                    keep.append({"dimension": entity["time"], "op": op, "value": time_range[bound]})
            wanted = [(entity["time"] if g.split(":")[0] == "time" else g.split(":")[0], g.partition(":")[2]) for g in group_by]
            used = {d for d, _ in wanted} | {f["dimension"] for f in [*keep, *spec.get("filters", ())]}
            for identity, properties, roots in self.records(spec["entity"]):
                member = set()
                for lookup in self.situations(entity["dimensions"], used, roots, properties):
                    if not all(passes(lookup(f["dimension"]), f, entity["dimensions"]) for f in keep):
                        continue
                    group = tuple(period(lookup(d), grain) for d, grain in wanted)
                    groups.add(group)
                    if all(passes(lookup(f["dimension"]), f, entity["dimensions"]) for f in spec.get("filters", ())):
                        member.add(group)
                        found[name][group][identity] = properties.get(spec.get("property"))
                        found[name][None][identity] = properties.get(spec.get("property"))
                if len(member) > 1:
                    shared.add(name)

        def result(group):
            row = {}
            for name in metrics:
                spec = CATALOG["metrics"][name]
                if "numerator" in spec:
                    top, bottom = (aggregate(basics[spec[p]], found[spec[p]].get(group, {})) for p in ("numerator", "denominator"))
                    row[name] = top / bottom if top is not None and bottom else None
                else:
                    row[name] = aggregate(spec, found[name].get(group, {}))
            return row

        rows = [{**dict(zip(group_by, group)), **result(group)} for group in groups] if group_by else []
        blank = lambda v: (v is None, 0 if v is None else v)
        rows.sort(key=lambda row: [blank(row[g]) for g in group_by])
        if order_by:
            key = order_by.lstrip("-")
            some = sorted((r for r in rows if r[key] is not None), key=lambda r: r[key], reverse=order_by[0] == "-")
            rows = some + [r for r in rows if r[key] is None]
        answer = {"rows": rows[:limit], "total": result(None), "truncated": len(rows) > limit}
        if group_by:
            answer["groups_add_up"] = {name: CATALOG["metrics"][name].get("aggregation") in ("count", "sum")
                                       and name not in shared for name in metrics}
        return answer

    def situations(self, dimensions, used, roots, properties):
        """Every way to stand on all the paths in use at once; paths share the nodes of a common start."""
        paths = {}
        for name in used:
            spec, steps = dimensions[name], []
            for step in spec.get("via", "").replace(")-", ")|-").replace(")<", ")|<").split("|"):
                if step:
                    steps.append((step.split("[:")[1].split("]")[0], step.endswith(")") and "->" in step))
            paths[name] = (spec.get("from"), *steps)
        prefixes = sorted({p[:n] for p in paths.values() for n in range(2, len(p) + 1)}, key=lambda p: (len(p), str(p)))
        ways = [{(root,): node for root, node in roots.items()}]
        for prefix in prefixes:
            ways = [{**way, prefix: after} for way in ways
                    for after in (self.next[(*prefix[-1], way[prefix[:-1]])] or {None})]
        for way in ways:
            yield lambda name: (properties.get(dimensions[name]["property"])
                                if len(paths[name]) == 1 and paths[name][0] is None and dimensions[name]["property"] != "entity_id"
                                else self.value(way[paths[name]], dimensions[name]["property"]))


def aggregate(spec, members):
    values = [v for v in members.values() if v is not None]
    kind = spec["aggregation"]
    if kind == "count":
        return len(members)
    if kind == "count_distinct":
        return len(set(values))
    if kind == "sum":
        return sum(values)
    return {"avg": lambda: sum(values) / len(values), "min": lambda: min(values), "max": lambda: max(values)}[kind]() \
        if values else None


def passes(value, item, dimensions):
    op, wanted = item.get("op", "="), item["value"]
    if op == "is_null":
        return (value is None) == wanted
    if value is None:
        return False
    if dimensions[item["dimension"]].get("type") == "time":
        value = value[:10]
    return {"=": lambda: value == wanted, "!=": lambda: value != wanted, "<": lambda: value < wanted,
            "<=": lambda: value <= wanted, ">": lambda: value > wanted, ">=": lambda: value >= wanted,
            "in": lambda: value in wanted}[op]()


def period(value, grain):
    if not grain or value is None:
        return value
    day = date.fromisoformat(value[:10])
    return {"day": day.isoformat(), "month": day.isoformat()[:7], "year": str(day.year),
            "quarter": f"{day.year}-Q{(day.month + 2) // 3}",
            "week": (day - timedelta(days=day.weekday())).isoformat()}[grain]


def random_request(r):
    entities = r.choice([("order",), ("order",), ("order",), ("line",), ("order", "customer"), ("order", "line")])
    names = [n for n, spec in CATALOG["metrics"].items()
             if {CATALOG["metrics"][p]["entity"] for p in ([spec["numerator"], spec["denominator"]]
                 if "numerator" in spec else [n])} <= set(entities)]
    dimensions = set.intersection(*(set(CATALOG["entities"][e]["dimensions"]) for e in entities))
    dimensions = sorted(dimensions)
    times = [d for d in dimensions if CATALOG["entities"][entities[0]]["dimensions"][d].get("type") == "time"]
    grain = lambda: r.choice(["day", "week", "month", "quarter", "year"])
    request = {"metrics": r.sample(names, r.randint(1, min(4, len(names))))}
    chosen = r.sample(dimensions, r.randint(0, min(3, len(dimensions))))
    request["group_by"] = [f"{d}:{grain()}" if d in times else d for d in chosen]
    if "placed_at" in times and r.random() < 0.3 and len(request["group_by"]) < 3:
        request["group_by"].append(f"time:{grain()}")
    values = {"status": ["paid", "open"], "region": ["north", "O'Brien`"], "category": ["tool", "toy"], "brand": ["a", "b"],
              "country": ["BR", "CL"], "customer": ["c1", "c2"], "referrer_region": ["north", "south"], "gift": [True, False],
              "placed_at": ["2024-02-10", "2024-08-01"], "launched": ["2024-03-01", "2024-06-30"]}
    request["filters"] = []
    for dimension in r.sample(dimensions, r.choice([0, 0, 1, 1, 2]) if len(dimensions) > 1 else 0):
        op = r.choice(["=", "!=", "in", "is_null", "<", ">=", "<=", ">"] if dimension != "gift" else ["=", "is_null"])
        value = r.random() < 0.5 if op == "is_null" else values[dimension] if op == "in" else r.choice(values[dimension])
        request["filters"].append({"dimension": dimension, "op": op, "value": value})
    if r.random() < 0.3:
        # Only records that have every dimension: the form that a hybrid graph can always answer.
        request["filters"] += [{"dimension": d, "op": "is_null", "value": False} for d in chosen]
    if "placed_at" in times and r.random() < 0.3:
        request["time_range"] = r.choice([{"from": "2024-01-01", "to": "2024-07-01"}, {"from": "2024-05-05"}, {"to": "2024-09-09"}])
    if request["group_by"] and r.random() < 0.6:
        request["order_by"] = r.choice(["", "-"]) + r.choice([*request["metrics"], *request["group_by"]])
    request["limit"] = r.choice([1, 3, 50, 1000])
    return request


def same(a, b):
    if isinstance(a, dict) and isinstance(b, dict):
        return a.keys() == b.keys() and all(same(a[k], b[k]) for k in a)
    if isinstance(a, list) and isinstance(b, list):
        return len(a) == len(b) and all(map(same, a, b))
    if isinstance(a, float) or isinstance(b, float):
        return a is not None and b is not None and math.isclose(a, b, rel_tol=1e-9)
    return type(a) is type(b) and a == b


def differential(connect, root, here, seeds, requests):
    layer, checked, overlapping, nonempty, refused = Metrics(CATALOG), 0, 0, 0, 0
    writer, delegate = connect("writer"), connect("delegate")
    for seed in seeds:
        graph = random_graph(seed)
        cut = visible(graph)
        load_stored(writer, f"ms{seed}", graph, native=seed % 2 == 0)
        load_stored(writer, f"mc{seed}", cut)
        write_tables(root / f"{seed}.duckdb", graph)
        lake = {"labels": ["Order", "Product"], "types": ["CONTAINS"]}
        with writer.session(database="default") as session:
            for name, part in ((f"mv{seed}", {}), (f"ml{seed}", lake)):
                session.run("CALL dbms.vgraph.create($n, $m)", n=name,
                            m=json.dumps(mapping(f"{here}/{seed}.duckdb", **part))).consume()
        load_stored(writer, f"mh{seed}", graph, labels=["Customer", "Supplier"], types=["REFERRED"])
        with writer.session(database=f"mh{seed}") as session:
            session.run("CALL db.hybrid.attach($d)", d=json.dumps({"version": "1", "attach": [f"ml{seed}"], "links": [
                {**link(kind), "virtual": f"ml{seed}"} for kind in ("PLACED_BY", "SUPPLIED_BY")]})).consume()
        full, partial = BruteForce(graph), BruteForce(cut)
        clients = [(GraphClient(writer, f"m{kind}{seed}"), full) for kind in "svh"]
        clients += [(Reader(delegate, f"m{kind}{seed}"), partial) for kind in "svh"]
        clients += [(GraphClient(writer, f"mc{seed}"), partial)]
        r = random.Random(seed * 7 + 1)
        for _ in range(requests):
            request = random_request(r)
            expected = {id(b): b.answer(**request) for b in (full, partial)}
            overlapping += not all(expected[id(full)].get("groups_add_up", {"": True}).values())
            nonempty += bool(expected[id(partial)]["rows"])
            for client, brute in clients:
                try:
                    got = layer.query(client, **request)
                except Exception as error:
                    if client.database == f"mh{seed}" and isinstance(error, MetricError) and "hybrid" in str(error):
                        refused += 1
                        continue
                    query = layer.query(client, explain=True, **request)
                    raise AssertionError(f"{client.database} {type(client).__name__} {request}: {error}\n{query['cypher']}") from error
                want = expected[id(brute)]
                if not all(same(got.get(key), want.get(key)) for key in ("rows", "total", "truncated", "groups_add_up")):
                    query = layer.query(client, explain=True, **request)
                    raise AssertionError(f"{client.database} {type(client).__name__} {json.dumps(request)}\n"
                                         f"got  {json.dumps(got)}\nwant {json.dumps(want)}\n{query['cypher']}\n{query['parameters']}")
                checked += 1
    assert not seeds or overlapping > requests and nonempty > requests, "the random requests exercise too little"
    return checked, refused


# ---- cases written by hand ----

def by_hand(connect):
    """One order of 100 with two tools and a toy, in two lines for one tool, and one order of 10 with nothing."""
    node = lambda **p: {"allow": ["user:ana"], **p}
    graph = ({"Order": {"o1": node(status="paid", amount=100, weight=1.0, placed_at="2024-12-30"),
                        "o2": node(status="open", amount=10, weight=2.0, placed_at="2025-01-05T23:59:00")},
              "Customer": {"c1": node(region="north"), "c2": node(region="north")},
              "Product": {"p1": node(category="tool", brand="a", launched=None),
                          "p2": node(category="tool", brand="b", launched=None),
                          "p3": node(category="toy", brand="a", launched=None)}, "Supplier": {}},
             [("PLACED_BY", "e1", "o1", "c1", {}), ("PLACED_BY", "e2", "o2", "c2", {})]
             + [("CONTAINS", f"l{i}", "o1", p, {"qty": 1, "gift": False}) for i, p in enumerate(["p1", "p1", "p2", "p3"])])
    writer = connect("writer")
    load_stored(writer, "mhand", graph)
    client, layer = GraphClient(writer, "mhand"), Metrics(CATALOG)
    naive = "MATCH (o:Order)-[:CONTAINS]->(p:Product) RETURN p.category AS category, sum(o.amount) AS revenue ORDER BY category"
    with client.stream_cypher(naive) as rows:
        assert list(rows) == [{"category": "tool", "revenue": 300}, {"category": "toy", "revenue": 100}]
    got = layer.query(client, ["revenue"], group_by=["category"])
    assert got["rows"] == [{"category": "tool", "revenue": 100}, {"category": "toy", "revenue": 100},
                           {"category": None, "revenue": 10}], got
    assert got["total"] == {"revenue": 110} and got["groups_add_up"] == {"revenue": False} and got["notes"]
    # A filter and a group through one path speak of one product: brand b and toy never meet.
    toy = [{"dimension": "category", "value": "toy"}]
    assert layer.query(client, ["orders"], group_by=["brand"], filters=toy)["rows"] == [{"brand": "a", "orders": 1}]
    assert layer.query(client, ["orders"], filters=[*toy, {"dimension": "brand", "value": "b"}])["total"] == {"orders": 0}
    # The same region for both customers: nothing overlaps, and the groups add up.
    got = layer.query(client, ["revenue", "revenue_per_customer"], group_by=["region"])
    assert got["rows"] == [{"region": "north", "revenue": 110, "revenue_per_customer": 55.0}]
    assert got["groups_add_up"] == {"revenue": True, "revenue_per_customer": False}
    # Weeks start on Monday, also across the year; the end of a range is not in it.
    assert [r["time:week"] for r in layer.query(client, ["orders"], group_by=["time:week"])["rows"]] == ["2024-12-30"]
    assert layer.query(client, ["orders"], time_range={"from": "2024-12-30", "to": "2025-01-05"})["total"] == {"orders": 1}
    # Names and values that try to be Cypher.
    attack = "x' OR true}) DETACH DELETE n //`"
    assert layer.query(client, ["orders"], filters=[{"dimension": "status", "value": attack}])["total"] == {"orders": 0}
    for request in ({"metrics": [attack]}, {"metrics": ["orders"], "group_by": [attack]},
                    {"metrics": ["orders"], "group_by": [f"time:{attack}"]}, {"metrics": ["orders"], "order_by": attack},
                    {"metrics": ["orders"], "filters": [{"dimension": attack, "value": 1}]},
                    {"metrics": ["orders"], "filters": [{"dimension": "status", "op": attack, "value": 1}]},
                    {"metrics": ["orders"], "filters": [{"dimension": "status", "value": {"a": 1}}]},
                    {"metrics": ["orders"], "time_range": {"from": attack}}, {"metrics": ["orders"], "limit": attack}):
        try:
            layer.query(client, **request)
        except MetricError:
            continue
        raise AssertionError(f"accepted {request}")
    # A date that is no date stops the answer; it does not go to a wrong period.
    with writer.session(database="mhand") as session:
        session.run("MATCH (o:Order {entity_id: 'o2'}) SET o.placed_at = '05/01/2025'").consume()
    for request in ({"group_by": ["time:month"]}, {"time_range": {"from": "2024-01-01"}}):
        try:
            layer.query(client, ["orders"], **request)
        except Exception:
            continue
        raise AssertionError("a text that is no date was counted")


async def through_mcp(connect, root):
    """The published command and the SDK's own client, with a restricted reader's credential."""
    from mcp import ClientSession, StdioServerParameters
    from mcp.client.stdio import stdio_client

    (root / "metrics.json").write_text(json.dumps(CATALOG))
    command = StdioServerParameters(command=sys.executable, args=[
        "-m", "brainwire.mcp_server", "--uri", connect.uri, "--database", "mc0", "--auth-file", str(root / "reader.json"),
        "--metrics", str(root / "metrics.json")], env={**os.environ, "PYTHONPATH": str(Path(__file__).parents[2])})
    async with stdio_client(command) as streams, ClientSession(*streams) as session:
        await session.initialize()

        async def call(tool, **arguments):
            return json.loads((await session.call_tool(tool, arguments)).content[0].text)

        names = {tool.name for tool in (await session.list_tools()).tools}
        assert {"brainwire_metrics", "brainwire_metric_query"} <= names
        listed = await call("brainwire_metrics")
        assert [m["name"] for m in listed["context"]["metrics"]] == list(CATALOG["metrics"])
        request = {"metrics": ["revenue", "orders"], "group_by": ["category", "time:quarter"], "order_by": "-revenue"}
        got = await call("brainwire_metric_query", **request)
        want = BruteForce(visible(random_graph(0))).answer(**request)
        assert got["ok"] and all(same(got["context"][key], want[key]) for key in want), (got, want)
        wrong = await call("brainwire_metric_query", metrics=["revenu"])
        assert wrong["error"]["code"] == "invalid_request" and "revenu" in wrong["error"]["message"]


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    where = parser.add_mutually_exclusive_group(required=True)
    where.add_argument("--binary", type=lambda p: str(Path(p).resolve()))
    where.add_argument("--image")
    parser.add_argument("--graphs", type=int, default=4)
    parser.add_argument("--requests", type=int, default=40)
    args = parser.parse_args()
    with server(args.binary, args.image) as (connect, root, here):
        by_hand(connect)
        checked, refused = differential(connect, root, here, range(args.graphs), args.requests)
        asyncio.run(through_mcp(connect, root))
    print(f"PASS: {checked} answers equal to the brute force, on stored, virtual and hybrid graphs, "
          "as an unrestricted and as a restricted reader; hand-written cases, injection and MCP. "
          f"Hybrid graphs refused {refused} requests with a clear error.")


if __name__ == "__main__":
    main()
