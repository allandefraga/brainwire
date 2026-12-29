"""brainwire.lake against a real server in a container, with real DuckDB and DuckLake files.

Needs Docker, the ``brainwire:0.46-duck-15`` image (override with BRAINWIRE_LAKE_IMAGE),
duckdb and pyarrow, and the DuckLake extension already installed (it is only LOADed).
The container is named ``bwlake-*`` and always removed.
"""
import datetime as dt
import hashlib
import importlib.util
import json
import os
import secrets
import shutil
import subprocess
import tempfile
import time
import tracemalloc
import unittest
import uuid
from pathlib import Path

from brainwire import connect, lake

IMAGE = os.environ.get("BRAINWIRE_LAKE_IMAGE", "brainwire:0.46-duck-15")
HAVE = all(importlib.util.find_spec(m) for m in ("duckdb", "pyarrow", "neo4j"))
HAVE = HAVE and shutil.which("docker") is not None
if HAVE:
    import duckdb
    import pyarrow as pa
    import pyarrow.parquet as pq
    from neo4j import basic_auth

run_id = "bwlake-" + uuid.uuid4().hex[:10]
state = {}


def docker(*args, **kw):
    return subprocess.run(["docker", *args], check=True, capture_output=True, text=True, timeout=100, **kw)


def setUpModule():
    if not HAVE:
        raise unittest.SkipTest("Docker, duckdb, pyarrow and neo4j are needed")
    tmp = Path(tempfile.mkdtemp(prefix="bwlake-"))
    tmp.chmod(0o755)
    state["tmp"] = tmp
    tokens = {n: secrets.token_hex(32) for n in ("writer", "reader")}
    visibility = {"principals": ["user:s:alice"], "allowed_connectors": ["s"], "open_connectors": [],
                  "entry_strict": True, "knowledge_grants": []}
    principals = [
        {"id": "writer", "graphs": {"demo": "write"}, "instance_admin": True},
        {"id": "reader", "graphs": {"demo": "read"}, "instance_admin": False, "node_visibility": visibility},
    ]
    for p in principals:
        p["token_sha256"] = hashlib.sha256(tokens[p["id"]].encode()).hexdigest()
    (tmp / "policy.json").write_text(json.dumps({"principals": principals}))
    (tmp / "policy.json").chmod(0o644)
    state["tokens"] = tokens
    docker("volume", "create", run_id)
    docker("run", "--rm", "--name", run_id + "-init", "-v", f"{run_id}:/data", IMAGE,
           "db", "create", "demo", "--ontology", "/opt/brainwire/example-schema.json")
    docker("run", "-d", "--name", run_id, "--memory", "1g", "--cpus", "2", "-p", "127.0.0.1::7687",
           "-v", f"{run_id}:/data", "-v", f"{tmp}:/auth:ro",
           "-e", "BRAINWIRE_SERVER_DEFAULT_DATABASE=demo", "-e", "BRAINWIRE_SERVER_AUTH_FILE=/auth/policy.json",
           "-e", "BRAINWIRE_MEMORY_CACHE=256MiB", "-e", "BRAINWIRE_MEMORY_MEMTABLES=32MiB",
           "-e", "BRAINWIRE_MEMORY_QUERY=256MiB", IMAGE, "serve")
    state["uri"] = "bolt://127.0.0.1:" + docker("port", run_id, "7687").stdout.split()[0].rsplit(":", 1)[1]
    for _ in range(60):
        try:
            with connect(state["uri"], "demo", auth=basic_auth("writer", tokens["writer"])) as g:
                g.run_cypher("RETURN 1")
            return
        except Exception:
            time.sleep(0.5)
    raise RuntimeError("server did not start")


def tearDownModule():
    if not HAVE:
        return
    subprocess.run(["docker", "rm", "-fv", run_id], capture_output=True)
    subprocess.run(["docker", "volume", "rm", "-f", run_id], capture_output=True)
    shutil.rmtree(state.get("tmp", "."), ignore_errors=True)


def as_user(name):
    return connect(state["uri"], "demo", auth=basic_auth(name, state["tokens"][name]))


def snapshots(con):
    return con.execute("SELECT count(*) FROM lake.snapshots()").fetchone()[0]


@unittest.skipUnless(HAVE, "needs Docker, duckdb, pyarrow")
class Lake(unittest.TestCase):
    def setUp(self):
        self.dir = Path(tempfile.mkdtemp(prefix="bwlake-t-"))
        self.addCleanup(shutil.rmtree, self.dir, True)
        self.graph_cm = as_user("writer")
        self.g = self.graph_cm.__enter__()
        self.addCleanup(self.graph_cm.__exit__, None, None, None)
        self.con = duckdb.connect()
        self.addCleanup(self.con.close)
        self.con.execute("LOAD ducklake")
        self.con.execute(f"ATTACH 'ducklake:{self.dir}/meta.db' AS lake (DATA_PATH '{self.dir}/data')")

    def rows(self, sql):
        return self.con.execute(sql).fetchall()

    def arrow(self, query, **kw):
        return lake.to_arrow(self.g, query, **kw)

    # ---- Arrow ---------------------------------------------------------------------------
    def test_streams_300k_rows_in_bounded_memory(self):
        q = "UNWIND range(1, 300000) AS id RETURN id, 'name-' + toString(id) AS name, toFloat(id) AS f"
        reader = self.arrow(q, batch_rows=5000)
        tracemalloc.start()
        total = batches = 0
        for batch in reader:
            total += batch.num_rows
            batches += 1
        peak = tracemalloc.get_traced_memory()[1]
        tracemalloc.stop()
        self.assertEqual((total, batches), (300000, 60))
        # The whole result as Python objects is well over 100 MB.
        self.assertLess(peak, 30 * 1024 * 1024, peak)

    def test_every_type(self):
        q = ("RETURN 7 AS i, 1.5 AS f, true AS b, 'x' AS s, date('2020-01-02') AS d, "
             "localtime('10:11:12') AS t, localdatetime('2020-01-02T03:04:05') AS ldt, "
             "datetime('2020-01-02T03:04:05Z') AS dtz, duration({days: 1, seconds: 30}) AS du, "
             "[1, 2] AS l, {a: 1, b: 'z'} AS m, null AS n")
        table = self.arrow(q).read_all()
        t = {f.name: f.type for f in table.schema}
        self.assertEqual(str(t["i"]), "int64")
        self.assertEqual(str(t["f"]), "double")
        self.assertEqual(str(t["b"]), "bool")
        self.assertEqual(str(t["s"]), "string")
        self.assertEqual(str(t["d"]), "date32[day]")
        self.assertTrue(pa.types.is_time(t["t"]))
        self.assertTrue(pa.types.is_timestamp(t["ldt"]) and t["ldt"].tz is None)
        self.assertIsNotNone(t["dtz"].tz)
        self.assertTrue(pa.types.is_duration(t["du"]))
        self.assertTrue(pa.types.is_list(t["l"]) and pa.types.is_struct(t["m"]))
        row = table.to_pylist()[0]
        self.assertEqual(row["d"], dt.date(2020, 1, 2))
        self.assertEqual(row["du"], dt.timedelta(days=1, seconds=30))
        self.assertEqual(row["l"], [1, 2])
        self.assertEqual(row["m"], {"a": 1, "b": "z"})
        # and through DuckDB
        lake.to_table(self.g, q, self.con, "types")
        self.assertEqual(self.rows("SELECT i, s, d, l FROM types"), [(7, "x", dt.date(2020, 1, 2), [1, 2])])

    def test_node_and_relationship_are_refused(self):
        self.g.upsert_node("Customer", "n1", {"name": "N"})
        for q in ("MATCH (c:Customer {entity_id: 'n1'}) RETURN c",
                  "MATCH p = (c:Customer {entity_id: 'n1'}) RETURN p"):
            with self.assertRaisesRegex(ValueError, "return its properties"):
                self.arrow(q).read_all()

    def test_later_value_that_does_not_fit_is_an_error_and_schema_fixes_it(self):
        with self.assertRaisesRegex(ValueError, "does not fit"):
            self.arrow("UNWIND [1, 'x'] AS v RETURN v", batch_rows=1).read_all()
        table = self.arrow("UNWIND [1, 2] AS v RETURN v", schema=pa.schema([("v", pa.float64())])).read_all()
        self.assertEqual(table.column("v").to_pylist(), [1.0, 2.0])

    def test_schema_must_match_the_query_columns(self):
        with self.assertRaisesRegex(ValueError, "differ"):
            self.arrow("RETURN 1 AS a", schema=pa.schema([("b", pa.int64())]))

    def test_zero_rows(self):
        q = "MATCH (c:Customer {entity_id: 'nobody'}) RETURN c.name AS name"
        with self.assertRaisesRegex(ValueError, "pass schema="):
            self.arrow(q)
        self.assertEqual(self.arrow(q, schema=pa.schema([("name", pa.string())])).read_all().num_rows, 0)

    # ---- tables --------------------------------------------------------------------------
    def test_replace_and_append(self):
        for target in ("plain", ("lake", "main", "t")):
            name = target if isinstance(target, str) else ".".join(target)
            lake.to_table(self.g, "UNWIND [1, 2] AS id RETURN id, 'a' AS v", self.con, target)
            lake.to_table(self.g, "UNWIND [3] AS id RETURN id, 'b' AS v", self.con, target, mode="append")
            self.assertEqual(self.rows(f"SELECT id FROM {name} ORDER BY id"), [(1,), (2,), (3,)])
            lake.to_table(self.g, "UNWIND [9] AS id RETURN id, 'c' AS v", self.con, target)
            self.assertEqual(self.rows(f"SELECT id FROM {name}"), [(9,)])

    def test_merge_updates_inserts_deletes_and_second_run_writes_nothing(self):
        t = ("lake", "main", "m")
        lake.to_table(self.g, "UNWIND [1, 2, 3] AS id RETURN id, 'old' AS v", self.con, t, mode="merge", key="id")
        self.assertEqual(self.rows("SELECT count(*) FROM lake.main.m"), [(3,)])
        q = "UNWIND [2, 3, 4] AS id RETURN id, CASE WHEN id = 3 THEN 'new' ELSE 'old' END AS v"
        lake.to_table(self.g, q, self.con, t, mode="merge", key=["id"])
        self.assertEqual(self.rows("SELECT id, v FROM lake.main.m ORDER BY id"),
                         [(1, "old"), (2, "old"), (3, "new"), (4, "old")])
        before = snapshots(self.con)
        lake.to_table(self.g, q, self.con, t, mode="merge", key="id")
        self.assertEqual(snapshots(self.con), before, "an unchanged result must not make a snapshot")
        lake.to_table(self.g, q, self.con, t, mode="merge", key="id", delete_missing=True)
        self.assertEqual(self.rows("SELECT id FROM lake.main.m ORDER BY id"), [(2,), (3,), (4,)])
        before = snapshots(self.con)
        lake.to_table(self.g, q, self.con, t, mode="merge", key="id", delete_missing=True)
        self.assertEqual(snapshots(self.con), before)

    def test_merge_on_a_plain_duckdb_table_with_two_key_columns(self):
        q = "UNWIND [1, 2] AS a RETURN a, 'k' AS b, a * 10 AS n"
        lake.to_table(self.g, q, self.con, "two", mode="merge", key=["a", "b"])
        lake.to_table(self.g, "RETURN 2 AS a, 'k' AS b, 99 AS n", self.con, "two", mode="merge", key=["a", "b"])
        self.assertEqual(self.rows("SELECT a, n FROM two ORDER BY a"), [(1, 10), (2, 99)])

    def test_null_and_duplicate_keys_are_refused_and_nothing_changes(self):
        lake.to_table(self.g, "RETURN 1 AS id, 'a' AS v", self.con, "k", mode="merge", key="id")
        with self.assertRaisesRegex(ValueError, "NULL"):
            lake.to_table(self.g, "UNWIND [1, null] AS id RETURN id, 'z' AS v", self.con, "k", mode="merge", key="id")
        with self.assertRaisesRegex(ValueError, "more than once"):
            lake.to_table(self.g, "UNWIND [2, 2] AS id RETURN id, 'z' AS v", self.con, "k", mode="merge", key="id")
        self.assertEqual(self.rows("SELECT * FROM k"), [(1, "a")])
        with self.assertRaisesRegex(ValueError, "not in the result"):
            lake.to_table(self.g, "RETURN 1 AS id", self.con, "k", mode="merge", key="nope")
        with self.assertRaisesRegex(ValueError, "needs a key"):
            lake.to_table(self.g, "RETURN 1 AS id", self.con, "k", mode="merge")

    def test_the_first_merge_checks_its_keys_too(self):
        for ids, why in (("[1, null]", "NULL"), ("[2, 2]", "more than once")):
            with self.assertRaisesRegex(ValueError, why):
                lake.to_table(self.g, f"UNWIND {ids} AS id RETURN id", self.con, "first", mode="merge", key="id")
        self.assertEqual(self.rows("SELECT count(*) FROM information_schema.tables WHERE table_name = 'first'"), [(0,)])

    def test_nothing_is_dropped_in_silence(self):
        for value in ("{a: i, b: CASE i WHEN 1 THEN 1 END}", "[{a: [{b: 1}]}]"):
            self.assertEqual(self.arrow(f"UNWIND [1, 2] AS i RETURN {value} AS m", batch_rows=1).read_all().num_rows, 2)
        for one, two in (("{a: 1}", "{a: 1, b: 2}"), ("[{a: {b: 1}}]", "[{a: {c: 1}}]")):
            with self.assertRaisesRegex(ValueError, "map key"):
                self.arrow(f"UNWIND [{one}, {two}] AS m RETURN m", batch_rows=1).read_all()
        for time in ("datetime('2026-01-01T00:00:00.000000001Z')", "duration({nanoseconds: 1})"):
            with self.assertRaisesRegex(ValueError, "nanoseconds"):
                self.arrow(f"RETURN {time} AS t")

    def test_failure_midway_leaves_the_old_table(self):
        for target, name in (("keep", "keep"), (("lake", "main", "keep"), "lake.main.keep")):
            lake.to_table(self.g, "RETURN 1 AS id", self.con, target)
            for mode, kw in (("replace", {}), ("append", {}), ("merge", {"key": "id"})):
                with self.assertRaisesRegex(Exception, 'does not fit'):
                    lake.to_table(self.g, "UNWIND [2, 3, 'x'] AS id RETURN id", self.con, target,
                                  mode=mode, batch_rows=1, **kw)
                self.assertEqual(self.rows(f"SELECT id FROM {name}"), [(1,)], (target, mode))

    def test_failure_on_the_server_midway_leaves_the_old_table(self):
        lake.to_table(self.g, "RETURN 1 AS id", self.con, "srv")
        with self.assertRaises(Exception):
            lake.to_table(self.g, "UNWIND [1, 0] AS d RETURN 1 / d AS id", self.con, "srv", batch_rows=1)
        self.assertEqual(self.rows("SELECT id FROM srv"), [(1,)])

    def test_inside_the_callers_transaction_it_joins_it(self):
        lake.to_table(self.g, "RETURN 1 AS id", self.con, "tx")
        self.con.execute("BEGIN")
        lake.to_table(self.g, "RETURN 2 AS id", self.con, "tx")  # does not commit
        self.con.execute("ROLLBACK")
        self.assertEqual(self.rows("SELECT id FROM tx"), [(1,)])
        self.con.execute("BEGIN")
        lake.to_table(self.g, "RETURN 2 AS id", self.con, "tx")
        self.con.execute("COMMIT")
        self.assertEqual(self.rows("SELECT id FROM tx"), [(2,)])

    def test_odd_names(self):
        odd = 'we"ird; DROP TABLE x --'
        lake.to_table(self.g, 'RETURN 1 AS `a"b`, 2 AS `c d`', self.con, odd, mode="merge", key='a"b')
        lake.to_table(self.g, 'RETURN 1 AS `a"b`, 3 AS `c d`', self.con, ("lake", "main", odd), mode="merge", key='a"b')
        lake.cypher_table(self.g, self.con, 'tm"p', "RETURN 5 AS x")
        self.assertEqual(self.rows('SELECT "a""b", "c d" FROM "we""ird; DROP TABLE x --"'), [(1, 2)])
        self.assertEqual(self.rows('SELECT "c d" FROM lake.main."we""ird; DROP TABLE x --"'), [(3,)])
        self.assertEqual(self.rows('SELECT x FROM "tm""p"'), [(5,)])

    def test_zero_rows_in_every_mode(self):
        none = "MATCH (c:Customer {entity_id: 'nobody'}) RETURN c.entity_id AS id, c.name AS name"
        sch = pa.schema([("id", pa.string()), ("name", pa.string())])
        for target in ("z", ("lake", "main", "z")):
            name = target if isinstance(target, str) else "lake.main.z"
            # no table and no schema: say so; with schema: an empty table
            with self.assertRaisesRegex(ValueError, "pass schema="):
                lake.to_table(self.g, none, self.con, target)
            lake.to_table(self.g, none, self.con, target, schema=sch)
            self.assertEqual(self.rows(f"SELECT count(*) FROM {name}"), [(0,)])
            lake.to_table(self.g, "RETURN 'a' AS id, 'A' AS name", self.con, target, mode="append")
            # existing table gives the types
            lake.to_table(self.g, none, self.con, target, mode="append")
            lake.to_table(self.g, none, self.con, target, mode="merge", key="id")
            self.assertEqual(self.rows(f"SELECT id, name FROM {name}"), [("a", "A")])
            lake.to_table(self.g, none, self.con, target)  # replace: empty, same columns
            self.assertEqual(self.rows(f"SELECT count(*) FROM {name}"), [(0,)])
            self.assertEqual(self.con.execute(f"SELECT * FROM {name}").description[1][0], "name")

    # ---- Parquet and SQL join --------------------------------------------------------------
    def test_parquet_and_no_half_file(self):
        path = str(self.dir / "out.parquet")
        lake.to_parquet(self.g, "UNWIND range(1, 25000) AS id RETURN id, 'x' AS s", path, batch_rows=4000)
        self.assertEqual(pq.read_table(path).num_rows, 25000)
        with self.assertRaisesRegex(Exception, 'does not fit'):
            lake.to_parquet(self.g, "UNWIND [1, 'x'] AS v RETURN v", path, batch_rows=1)
        self.assertEqual(pq.read_table(path).num_rows, 25000)
        self.assertEqual(sorted(p.name for p in self.dir.glob("*.parquet*")), ["out.parquet"])
        self.assertEqual(self.rows(f"SELECT count(*) FROM '{path}'"), [(25000,)])

    def test_cypher_table_joins_with_a_lake_table(self):
        self.con.execute("CREATE TABLE lake.main.orders AS SELECT * FROM (VALUES (1, 10), (2, 20)) v(cid, amount)")
        lake.cypher_table(self.g, self.con, "people", "UNWIND [1, 2] AS cid RETURN cid, 'p' + toString(cid) AS name")
        self.assertEqual(self.rows("SELECT p.name, o.amount FROM people p JOIN lake.main.orders o USING (cid) ORDER BY 1"),
                         [("p1", 10), ("p2", 20)])
        lake.cypher_table(self.g, self.con, "people", "RETURN 1 AS cid, 'again' AS name")  # refresh
        self.assertEqual(self.rows("SELECT name FROM people"), [("again",)])

    # ---- permissions -----------------------------------------------------------------------
    def test_a_restricted_reader_exports_only_what_it_may_read(self):
        acl = lambda who: {"allow": [who], "connectorIds": ["s"]}
        self.g.load_nodes("Segment", [
            {"entity_id": "seg-a", "name": "mine", "acl": acl("user:s:alice")},
            {"entity_id": "seg-b", "name": "theirs", "acl": acl("user:s:bob")},
        ], with_acl=True)
        q = "MATCH (s:Segment) RETURN s.name AS name ORDER BY name"
        with as_user("reader") as r:
            lake.to_table(r, q, self.con, "seen")
        self.assertEqual(self.rows("SELECT name FROM seen"), [("mine",)])
        lake.to_table(self.g, q, self.con, "all_seen")
        self.assertEqual(self.rows("SELECT name FROM all_seen ORDER BY name"), [("mine",), ("theirs",)])

    def test_missing_dependency_message(self):
        import sys
        from unittest import mock
        with mock.patch.dict(sys.modules, {"pyarrow": None}), self.assertRaisesRegex(ImportError, r"brainwire\[lake\]"):
            lake.to_arrow(self.g, "RETURN 1 AS a")


if __name__ == "__main__":
    unittest.main()
