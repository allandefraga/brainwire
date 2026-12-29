"""Copy a Neo4j or FalkorDB graph into an empty Brainwire graph, and check the copy.

    python -m brainwire.graph_import --from bolt://HOST:7687 --to bolt://HOST:7687 --database NAME

The source is chosen by the URL scheme: ``bolt://``, ``neo4j://`` (and their ``+s`` forms) read
Neo4j; ``falkor://host:port`` reads FalkorDB (the ``falkordb`` package, optional). Passwords come
from the environment only: GRAPH_IMPORT_SOURCE_USER / _PASSWORD and GRAPH_IMPORT_TARGET_USER /
_PASSWORD. Rules and limits: docs/import-graph.md.
"""
import argparse
import datetime as dt
import hashlib
import json
import os
import re
import sys
from urllib.parse import urlparse

from .client import GraphClient, identifier

NODE_BATCH, EDGE_BATCH, WEIGHT = 2000, 5000, 400_000
ID_PAGE = 5_000  # FalkorDB: ids per query
TIMEOUT_MS = 3_600_000  # FalkorDB cuts a query at one second unless told otherwise
KEY_PROP = "rel_id"  # added to a relationship type that has parallel relationships
LABELS_PROP = "_labels"  # the labels a node has besides its main one


def q(name):
    return "`" + name.replace("`", "``") + "`"


def lit(name):
    return "'" + name.replace("\\", "\\\\").replace("'", "\\'") + "'"


class Namer:
    """Maps source names to valid Brainwire identifiers, keeping them unique."""

    def __init__(self, reserved=()):
        self.map, self.used = {}, set(reserved)

    def __call__(self, name):
        if name not in self.map:
            new = re.sub(r"[^A-Za-z0-9_]", "_", name)[:120] or "_"
            if not re.match(r"[A-Za-z_]", new) or new.lower().startswith("acl_"):
                new = "x_" + new
            if new in self.used:
                new = "src_" + new
            base, n = new, 1
            while new in self.used:
                n += 1
                new = f"{base}_{n}"
            self.used.add(new)
            self.map[name] = new
        return self.map[name]


# ---------------------------------------------------------------- sources

class Neo4jSource:
    name, kind = "Neo4j", "neo4j"

    def __init__(self, uri, database, auth):
        from . import connect
        self._cm = connect(uri, database or "neo4j", auth=auth)
        self.g = self._cm.__enter__()

    def close(self):
        self._cm.__exit__(None, None, None)

    def run(self, query, params=None):
        return self.g.run_cypher(query, params)

    def stream(self, query, params, var):
        with self.g.stream_cypher(query.replace("{rng}", "true"), params, fetch_size=2000) as rows:
            yield from rows

    def ident(self, v):
        return f"elementId({v})"

    def prop_names(self):
        return sorted({r["propertyName"] for proc in ("nodeTypeProperties", "relTypeProperties") for r in
                       self.run(f"CALL db.schema.{proc}() YIELD propertyName") if r["propertyName"]})

    def unsupported(self):
        out = []
        for proc, col, what in (("nodeTypeProperties", "nodeType", "node"), ("relTypeProperties", "relType", "relationship")):
            for r in self.run(f"CALL db.schema.{proc}() YIELD {col}, propertyName, propertyTypes"):
                bad = [t for t in r["propertyTypes"] or [] if t in ("Point", "PointArray", "ByteArray")]
                if bad:
                    out.append(f"{what} property {r['propertyName']} of {r[col].lstrip(':').strip('`')} has type {bad[0]}: not carried")
        return out

    def schema(self):
        idx, uniq, other = [], {}, []
        for r in self.run("SHOW CONSTRAINTS YIELD name, type, entityType, labelsOrTypes, properties"):
            if (r["type"] == "UNIQUENESS" and r["entityType"] == "NODE" and len(r["properties"]) == 1
                    and len(r["labelsOrTypes"]) == 1):
                uniq.setdefault(r["labelsOrTypes"][0], r["properties"][0])
            else:
                other.append(f"constraint {r['name']} ({r['type']} on {r['labelsOrTypes']} {r['properties']})")
        for r in self.run("SHOW INDEXES YIELD name, type, entityType, labelsOrTypes, properties, options, "
                          "owningConstraint"):
            if r["owningConstraint"] or r["type"] == "LOOKUP":
                continue  # a constraint's own index; the lookup index is built in
            cfg = (r["options"] or {}).get("indexConfig") or {}
            idx.append(dict(name=r["name"], entity="node" if r["entityType"] == "NODE" else "rel",
                            on=r["labelsOrTypes"][0], props=r["properties"], kind=r["type"].lower(),
                            dim=cfg.get("vector.dimensions"), sim=(cfg.get("vector.similarity_function") or "").lower() or None))
        return idx, uniq, other


class TooMany(RuntimeError):
    pass


class FalkorSource:
    name, kind = "FalkorDB", "falkor"

    def __init__(self, uri, database, auth):
        try:
            import falkordb
        except ImportError:
            raise SystemExit("falkor:// needs the falkordb package: pip install falkordb") from None
        u = urlparse(uri)
        kw = dict(host=u.hostname or "127.0.0.1", port=u.port or 6379)
        if auth:
            kw.update(username=auth[0] or None, password=auth[1])
        self.db = falkordb.FalkorDB(**kw)
        self.graph = self.db.select_graph(database)
        size = self.db.connection.execute_command("GRAPH.CONFIG", "GET", "RESULTSET_SIZE")[1]
        self.cap = size if size and size > 0 else None  # the server silently cuts a result at this many rows

    def close(self):
        self.db.connection.close()

    def run(self, query, params=None):
        res = self.graph.query(query.replace("{rng}", "true"), params, timeout=TIMEOUT_MS)
        if self.cap and len(res.result_set) >= self.cap:
            raise TooMany(f"FalkorDB cut a result at {self.cap} rows (RESULTSET_SIZE); raise it or ask for less")
        return [dict(zip(res.header and [h[1] for h in res.header], row)) for row in res.result_set]

    def stream(self, query, params, var):
        # one big result can exceed memory, and the server cuts one at RESULTSET_SIZE rows:
        # read by ranges of the ids of the first node (var), halving a range that comes back full
        top = self.run("MATCH (n) RETURN max(ID(n)) AS m")[0]["m"]
        end = 0 if top is None else top + 1  # the id of an only node is 0
        todo = [(lo, min(lo + ID_PAGE, end)) for lo in range(0, end, ID_PAGE)][::-1]
        while todo:
            lo, hi = todo.pop()
            try:
                rows = self.run(query.replace("{rng}", f"ID({var}) >= {lo} AND ID({var}) < {hi}"), params)
            except TooMany:
                if hi - lo < 2:
                    raise RuntimeError(f"FalkorDB cuts a result at {self.cap} rows and one node has more") from None
                mid = (lo + hi) // 2
                todo += [(mid, hi), (lo, mid)]
                continue
            yield from rows

    def ident(self, v):
        return f"toString(ID({v}))"

    def prop_names(self):
        return sorted(r[0] for r in self.graph.query("CALL db.propertyKeys()").result_set)

    def unsupported(self):
        return []  # FalkorDB has no property type listing: found while copying

    def schema(self):
        idx, uniq, other = [], {}, []
        for typ, label, props, ent, _ in self.graph.query("CALL db.constraints()").result_set:
            if typ == "UNIQUE" and ent == "NODE" and len(props) == 1:
                uniq.setdefault(label, props[0])
            else:
                other.append(f"constraint ({typ} on {label} {props})")
        for label, fields, types, opts, _l, _s, ent, *_ in self.graph.query("CALL db.indexes()").result_set:
            for f in fields:
                for t in types[f]:
                    o = opts.get(f) or {}
                    idx.append(dict(name=f"{label}_{f}_{t}".lower(), entity="node" if ent == "NODE" else "rel",
                                    on=label, props=[f], kind=t.lower(), dim=o.get("dimension"),
                                    sim=(o.get("similarityFunction") or "").lower() or None))
        return idx, uniq, other


def open_source(uri, database, auth):
    scheme = urlparse(uri).scheme
    if scheme in ("bolt", "neo4j", "bolt+s", "bolt+ssc", "neo4j+s", "neo4j+ssc"):
        return Neo4jSource(uri, database, auth)
    if scheme == "falkor":
        if not database:
            raise SystemExit("falkor:// needs --from-database (the graph name)")
        return FalkorSource(uri, database, auth)
    raise SystemExit(f"unknown source scheme '{scheme}': use bolt://, neo4j:// or falkor://")


# ---------------------------------------------------------------- values

def _kind(v):
    """Name of what Brainwire cannot store in a property, or None."""
    if isinstance(v, (bytes, bytearray)):
        return "bytes"
    if "spatial" in type(v).__module__:
        return "point"
    if isinstance(v, dict):
        return "point or map"  # FalkorDB returns a point as a map; Neo4j has no map properties
    if isinstance(v, list):
        return next((k for k in map(_kind, v) if k), None)


def _native(v):
    from neo4j import time as t
    if isinstance(v, dt.datetime):
        return t.DateTime.from_native(v)
    if isinstance(v, dt.date):
        return t.Date.from_native(v)
    if isinstance(v, dt.time):
        return t.Time.from_native(v)
    if isinstance(v, dt.timedelta):
        return t.Duration(days=v.days, seconds=v.seconds, microseconds=v.microseconds)
    if isinstance(v, list):
        return [_native(x) for x in v]
    return v


def canon(v):
    if isinstance(v, bool):
        return ["b", v]
    if isinstance(v, float):
        return ["f", repr(v)]
    if isinstance(v, (int, str)):
        return ["i" if isinstance(v, int) else "s", v]
    if isinstance(v, list):
        return ["l", [canon(x) for x in v]]
    return [type(v).__name__, str(v)]


class Digest:
    """Order-free digest and count per group, computed while streaming."""

    def __init__(self):
        self.d = {}

    def add(self, group, *parts):
        h = hashlib.sha256(json.dumps(parts, separators=(",", ":"), sort_keys=True, default=str).encode())
        c, s = self.d.get(group, (0, 0))
        self.d[group] = (c + 1, (s + int.from_bytes(h.digest()[:16], "big")) % (1 << 128))


# ---------------------------------------------------------------- plan

class Plan:
    def __init__(self, src, label_order, source_name):
        self.src, self.notes, self.dropped = src, [], {}  # notes: what cannot be carried over
        self.indexes, self.uniq, other = src.schema()
        self.notes += other + src.unsupported()
        self.nprop, self.rprop = Namer({"entity_id", LABELS_PROP}), Namer({KEY_PROP})
        self.labelname, self.typename = Namer(), Namer()
        labels = [r["label"] for r in src.run("CALL db.labels() YIELD label RETURN label")]
        order = [l for l in label_order if l in labels]
        unknown = [l for l in label_order if l not in labels]
        if unknown:
            raise SystemExit(f"--label-order names labels the source does not have: {unknown}")
        self.order = order + sorted(set(labels) - set(order))
        self.multi = [(r["ls"], r["c"]) for r in src.run(
            "MATCH (n) WHERE size(labels(n)) > 1 RETURN labels(n) AS ls, count(*) AS c")]
        self.nodes = {r["l"]: r["c"] for r in src.run(f"MATCH (n) RETURN {self.main('n')} AS l, count(*) AS c")}
        self.unlabeled = self.nodes.pop(None, 0)
        self.nodes = dict(sorted(self.nodes.items()))
        self.edges = {}
        for r in src.run(f"MATCH (a)-[r]->(b) RETURN type(r) AS t, {self.main('a')} AS sa, "
                         f"{self.main('b')} AS sb, count(*) AS c"):
            if r["sa"] is None or r["sb"] is None:
                self.notes.append(f"{r['c']} relationships of type {r['t']} touch a node without label: skipped")
            else:
                self.edges[(r["t"], r["sa"], r["sb"])] = r["c"]
        self.parallel = set()
        for t in {k[0] for k in self.edges}:
            r = src.run(f"MATCH (a)-[r:{q(t)}]->(b) RETURN count(r) AS n, "
                        f"count(DISTINCT [{src.ident('a')}, {src.ident('b')}]) AS p")[0]
            if r["n"] != r["p"]:
                self.parallel.add(t)
        for k in src.prop_names():
            self.nprop(k), self.rprop(k)  # fix the names now, so the plan can show them
        for l in self.nodes:
            self.labelname(l)
        for t in {k[0] for k in self.edges}:
            self.typename(t)
        if self.unlabeled:
            self.notes.append(f"{self.unlabeled} nodes have no label: skipped (Brainwire needs one label)")
        for ls, c in self.multi:
            self.notes.append(f"{c} nodes with labels {ls}: stored under the first label in the order, "
                              f"the others in property {LABELS_PROP}")
        for l in sorted(set(labels) - set(self.nodes)):
            if self.nodes or self.unlabeled:
                self.notes.append(f"label {l} is never a node's main label: kept only in {LABELS_PROP}")

    def main(self, v):
        """Cypher: the label a node is stored under, the first of the order."""
        return "CASE " + " ".join(f"WHEN {lit(l)} IN labels({v}) THEN {lit(l)}" for l in self.order) + " END" \
            if self.order else "null"

    def key(self, v):
        """Cypher: the entity_id of a node, from its label's uniqueness constraint or its element id."""
        parts = []
        for l in self.order:
            p = self.uniq.get(l)
            alt = f"'id:' + {self.src.ident(v)}"
            parts.append(f"WHEN {lit(l)} IN labels({v}) THEN " + (f"coalesce(toString({v}.{q(p)}), {alt})" if p else alt))
        return "CASE " + " ".join(parts) + " END" if parts else "null"

    def carry(self, props, group, namer, extra=None):
        out = {}
        for k, v in props.items():
            bad = _kind(v)
            if bad:
                self.dropped[(group, k, bad)] = self.dropped.get((group, k, bad), 0) + 1
                continue
            out[namer(k)] = _native(v)
        out.update(extra or {})
        return out

    def describe(self):
        s = [f"source: {self.src.name}", "nodes (main label -> count, key):"]
        for l, c in self.nodes.items():
            p = self.uniq.get(l)
            s.append(f"  {l} -> {self.labelname(l)}: {c}  key = {'constraint on ' + p if p else 'element id'}")
        s.append("relationships (type, from, to -> count):")
        for (t, a, b), c in sorted(self.edges.items()):
            s.append(f"  {t} ({a}->{b}) -> {self.typename(t)}: {c}" + ("  parallel: keyed by " + KEY_PROP if t in self.parallel else ""))
        s.append("indexes:")
        for i in self.indexes:
            st, why = self.index_statement(i)
            s.append(f"  {i['name']}: " + (st if st else f"NOT carried ({why})"))
        if not self.indexes:
            s.append("  none")
        names = {**{f"label {k}": v for k, v in self.labelname.map.items() if k != v},
                 **{f"type {k}": v for k, v in self.typename.map.items() if k != v},
                 **{f"node property {k}": v for k, v in self.nprop.map.items() if k != v},
                 **{f"relationship property {k}": v for k, v in self.rprop.map.items() if k != v}}
        if names:
            s.append("renamed: " + ", ".join(f"{k} -> {v}" for k, v in names.items()))
        s.append("not carried over:" + ("" if self.notes else " nothing"))
        s += [f"  {n}" for n in sorted(set(self.notes))]
        return "\n".join(s)

    def index_statement(self, i):
        """The Brainwire statement for a source index, or (None, reason)."""
        if i["entity"] == "node":
            if i["on"] not in self.nodes:
                return None, f"label {i['on']} is not a main label"
            L, P = q(self.labelname(i["on"])), [q(self.nprop(p)) for p in i["props"]]
            n = f"(n:{L})"
        else:
            L, P = q(self.typename(i["on"])), [q(self.rprop(p)) for p in i["props"]]
            n = f"()-[n:{L}]-()"
        name = q(re.sub(r"[^A-Za-z0-9_]", "_", i["name"]))
        k = i["kind"]
        if k in ("range", "btree") and len(P) == 1:
            return f"CREATE INDEX {name} IF NOT EXISTS FOR {n} ON (n.{P[0]})", None
        if k == "fulltext" and i["entity"] == "node":
            return f"CREATE FULLTEXT INDEX {name} IF NOT EXISTS FOR {n} ON EACH [{', '.join('n.' + p for p in P)}]", None
        if k == "vector" and i["entity"] == "node" and i["dim"] and i["sim"] in ("cosine", "euclidean"):
            return (f"CREATE VECTOR INDEX {name} IF NOT EXISTS FOR {n} ON (n.{P[0]}) OPTIONS {{indexConfig: "
                    f"{{`vector.dimensions`: {int(i['dim'])}, `vector.similarity_function`: '{i['sim']}'}}}}"), None
        return None, f"{i['entity']} {k} index with {len(P)} properties has no Brainwire equivalent"

    # -- streams of (group, key..., properties) in the target's terms
    def src_nodes(self, only=None):
        for l in ([only] if only else self.nodes):
            rows = self.src.stream(f"MATCH (n:{q(l)}) WHERE {{rng}} AND {self.main('n')} = {lit(l)} "
                                   f"RETURN {self.key('n')} AS k, labels(n) AS ls, properties(n) AS p", {}, "n")
            for r in rows:
                rest = [x for x in r["ls"] if x != l]
                extra = {LABELS_PROP: sorted(self.labelname(x) for x in rest)} if rest else None
                yield self.labelname(l), r["k"], self.carry(r["p"], l, self.nprop, extra)

    def src_edges(self, only=None):
        for (t, a, b) in ([only] if only else sorted(self.edges)):
            rows = self.src.stream(
                f"MATCH (a)-[r:{q(t)}]->(b) WHERE {{rng}} AND {self.main('a')} = {lit(a)} AND "
                f"{self.main('b')} = {lit(b)} RETURN {self.key('a')} AS s, {self.key('b')} AS d, "
                f"properties(r) AS p, {self.src.ident('r')} AS i", {}, "a")
            for r in rows:
                extra = {KEY_PROP: str(r["i"])} if t in self.parallel else None
                yield (self.typename(t), self.labelname(a), self.labelname(b)), r["s"], r["d"], \
                    self.carry(r["p"], t, self.rprop, extra)

    def dst_nodes(self, g):
        for l in self.nodes:
            L = self.labelname(l)
            with g.stream_cypher(f"MATCH (n:{q(L)}) RETURN n.entity_id AS k, properties(n) AS p", {},
                                 fetch_size=2000) as rows:
                for r in rows:
                    yield L, r["k"], r["p"]

    def dst_edges(self, g):
        for (t, a, b) in sorted(self.edges):
            T, A, B = self.typename(t), self.labelname(a), self.labelname(b)
            with g.stream_cypher(f"MATCH (a:{q(A)})-[r:{q(T)}]->(b:{q(B)}) RETURN a.entity_id AS s, "
                                 f"b.entity_id AS d, properties(r) AS p", {}, fetch_size=2000) as rows:
                for r in rows:
                    yield (T, A, B), r["s"], r["d"], r["p"]


def weigh(props):
    return sum(len(v) if isinstance(v, (str, list)) else 8 for v in props.values()) + 40


def batches(rows, size):
    buf, w = [], 0
    for r in rows:
        buf.append(r)
        w += weigh(r["props"])
        if len(buf) >= size or w >= WEIGHT:
            yield buf
            buf, w = [], 0
    if buf:
        yield buf


# ---------------------------------------------------------------- copy and verify

def counted(rows, want, what):
    """The rows, and an error when there are not as many as the source counted: a cut read is not an end."""
    n = 0
    for r in rows:
        n += 1
        yield r
    if n != want:
        raise RuntimeError(f"{what}: the source counted {want} and gave {n}; was it written to meanwhile?")


def copy(plan, g, say):
    if g.run_cypher("MATCH (n) RETURN count(n) AS c")[0]["c"]:
        raise Refused("the target graph is not empty; import into an empty graph (a new database name)")
    for l in plan.nodes:
        g.run_cypher("CALL db.createLabel($l)", {"l": plan.labelname(l)})
    for (t, a, b) in sorted(plan.edges):
        keys = [KEY_PROP] if t in plan.parallel else None
        g.run_cypher("CALL db.createRelationshipType($t, $a, $b" + (", $k)" if keys else ")"),
                     {"t": plan.typename(t), "a": plan.labelname(a), "b": plan.labelname(b), "k": keys})
    types = sorted({plan.typename(k[0]) for k in plan.edges})
    sid = g.run_cypher("CALL db.bulk.begin($l, $t) YIELD session", {"l": [plan.labelname(l) for l in plan.nodes],
                                                                     "t": types})[0]["session"]
    published = False
    try:
        for l in plan.nodes:
            L = plan.labelname(l)
            rows = ({"key": k, "props": p} for (_, k, p) in counted(plan.src_nodes(l), plan.nodes[l], f"nodes {L}"))
            for batch in batches(rows, NODE_BATCH):
                g.run_cypher("CALL db.bulk.nodes($s, $l, $rows)", {"s": sid, "l": L, "rows": batch})
            say(f"nodes {L}: {plan.nodes[l]}")
        missing = 0
        for (t, a, b), c in sorted(plan.edges.items()):
            T, A, B = plan.typename(t), plan.labelname(a), plan.labelname(b)
            rep = t in plan.parallel
            rows = ({"src": s, "dst": d, "props": p, **({"repeated": True} if rep else {})}
                    for (_, s, d, p) in counted(plan.src_edges((t, a, b)), c, f"relationships {T}"))
            for batch in batches(rows, EDGE_BATCH):
                r = g.run_cypher("CALL db.bulk.edges($s, $t, $a, $b, $rows)",
                                 {"s": sid, "t": T, "a": A, "b": B, "rows": batch})[0]
                missing += r["missing"]
            say(f"relationships {T} ({A}->{B}): {c}")
        if missing:
            raise RuntimeError(f"{missing} relationships point at nodes that were not copied")
        pub = g.run_cypher("CALL db.bulk.publish($s)", {"s": sid})[0]
        published = True
        say(f"published: {pub['nodes']} nodes, {pub['edges']} relationships in {pub['millis']} ms")
    except BaseException:
        if not published:
            try:
                g.run_cypher("CALL db.bulk.abort($s)", {"s": sid})
            except Exception:
                pass
        raise
    for (grp, prop, kind), c in sorted(plan.dropped.items()):
        say(f"not carried: property {prop} of {grp} ({kind}) on {c} rows")
    for i in plan.indexes:
        st, why = plan.index_statement(i)
        if st is None:
            say(f"index {i['name']} not carried over: {why}")
            continue
        try:
            g.run_cypher(st)
            say(f"index {i['name']} created")
        except Exception as e:
            say(f"index {i['name']} not created: {str(e)[:160]}")


def verify(plan, g, say):
    bad = []
    for name, a, b, want in (("nodes", plan.src_nodes(), plan.dst_nodes(g), sum(plan.nodes.values())),
                             ("relationships", plan.src_edges(), plan.dst_edges(g), sum(plan.edges.values()))):
        da, db = Digest(), Digest()
        for grp, *rest in counted(a, want, f"verify {name}"):
            da.add(grp, *rest)
        for grp, *rest in b:
            db.add(grp, *rest)
        for grp in sorted(set(da.d) | set(db.d), key=str):
            x, y = da.d.get(grp, (0, 0)), db.d.get(grp, (0, 0))
            if x != y:
                bad.append(f"{name} {grp}: source {x[0]} rows, target {y[0]} rows, "
                           + ("counts differ" if x[0] != y[0] else "properties differ"))
        say(f"verified {name}: {sum(c for c, _ in da.d.values())} rows in {len(da.d)} groups")
    return bad


class Refused(Exception):
    pass


def auth_from(prefix):
    user, pw = os.environ.get(prefix + "_USER"), os.environ.get(prefix + "_PASSWORD")
    return (user or "", pw) if pw else None


def host(uri):
    u = urlparse(uri)
    return f"{u.scheme}://{u.hostname}:{u.port}" if u.port else f"{u.scheme}://{u.hostname}"  # never the login


def main(argv=None):
    ap = argparse.ArgumentParser(prog="python -m brainwire.graph_import", description=__doc__.split("\n\n")[0])
    ap.add_argument("--from", dest="src", required=True, help="bolt://, neo4j:// or falkor:// URL of the source")
    ap.add_argument("--to", dest="dst", required=True, help="bolt:// URL of the Brainwire server")
    ap.add_argument("--database", required=True, help="target graph (must be empty)")
    ap.add_argument("--from-database", help="source database or graph (Neo4j default: neo4j)")
    ap.add_argument("--label-order", default="", help="comma list: which label a multi-label node is stored under")
    ap.add_argument("--dry-run", action="store_true", help="print the plan and the mapping, write nothing")
    ap.add_argument("--verify", action="store_true", help="after the copy, compare source and target")
    ap.add_argument("--verify-only", action="store_true", help="compare without copying")
    a = ap.parse_args(argv)
    say = lambda m: print(m, flush=True)
    src = open_source(a.src, a.from_database, auth_from("GRAPH_IMPORT_SOURCE"))
    try:
        plan = Plan(src, [x for x in a.label_order.split(",") if x], a.src)
        say(plan.describe())
        if plan.multi and not a.label_order:
            say("refused: some nodes have several labels; choose which one they are stored under with "
                "--label-order (the first label of the list that a node has)")
            return 2
        if a.dry_run:
            return 0
        if not plan.nodes:
            say("the source holds no nodes: nothing to copy")
            return 0
        from . import connect
        with connect(a.dst, a.database, auth=auth_from("GRAPH_IMPORT_TARGET")) as g:
            say(f"target: {host(a.dst)} graph {a.database}")
            if not a.verify_only:
                try:
                    copy(plan, g, say)
                except Refused as e:
                    say(f"refused: {e}")
                    return 2
                except BaseException as e:
                    say(f"failed: {str(e)[:300]}\nnothing was published: the target graph holds no data from this "
                        f"run (empty labels and types may exist). Fix the cause and run the same command again.")
                    return 1
            if a.verify or a.verify_only:
                diff = verify(plan, g, say)
                for d in diff:
                    say("DIFFERENCE " + d)
                if diff:
                    return 1
                say("verify: source and target match")
        return 0
    finally:
        src.close()


if __name__ == "__main__":
    sys.exit(main())
