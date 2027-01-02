"""Tests of brainwire.graph_import against throwaway servers started from local images.

    docker run -d --name bwn4j-src -p 127.0.0.1:0:7687 -e NEO4J_AUTH=none neo4j:5-community
    docker run -d --name bwn4j-falk -p 127.0.0.1:0:6379 falkordb/falkordb
    docker run -d --name bwn4j-dst --init -p 127.0.0.1:0:7687 -v bwn4j-data:/data brainwire:TAG serve --allow-unauthenticated-remote
    BWN4J_SRC=port BWN4J_FALK=port BWN4J_DST=port pytest tests/python
"""
import itertools
import os

import pytest
from neo4j import GraphDatabase
from neo4j import time as nt

from brainwire import graph_import as gi

SRC, FALK, DST = (os.environ.get(k) for k in ("BWN4J_SRC", "BWN4J_FALK", "BWN4J_DST"))
pytestmark = pytest.mark.skipif(not DST, reason="BWN4J_DST not set")
counter = itertools.count()


@pytest.fixture
def dst():
    name = f"t{os.getpid()}_{next(counter)}"
    drv = GraphDatabase.driver(f"bolt://127.0.0.1:{DST}", auth=None)
    with drv.session(database="default") as s:
        s.run(f"CREATE DATABASE {name}").consume()
    yield name, drv
    drv.close()


@pytest.fixture
def neo():
    if not SRC:
        pytest.skip("BWN4J_SRC not set")
    drv = GraphDatabase.driver(f"bolt://127.0.0.1:{SRC}", auth=("neo4j", os.environ.get("BWN4J_SRC_PW", "x")) if os.environ.get("BWN4J_SRC_PW") else None)
    def run(q, **p):
        with drv.session(database="neo4j") as s:
            return s.run(q, p).data()
    run("MATCH (n) DETACH DELETE n")
    for r in run("SHOW CONSTRAINTS YIELD name"):
        run(f"DROP CONSTRAINT `{r['name']}`")
    for r in run("SHOW INDEXES YIELD name, type WHERE type <> 'LOOKUP'"):
        run(f"DROP INDEX `{r['name']}`")
    yield run
    drv.close()


@pytest.fixture
def falk():
    if not FALK:
        pytest.skip("BWN4J_FALK not set")
    import falkordb
    db = falkordb.FalkorDB(port=int(FALK))
    name = f"g{os.getpid()}_{next(counter)}"
    g = db.select_graph(name)
    yield name, lambda q, p=None: g.query(q, p).result_set
    g.delete()


def imp(capsys, dst, src, *extra, source_db=None, **kw):
    name, _ = dst
    argv = ["--from", src, "--to", f"bolt://127.0.0.1:{DST}", "--database", name, *extra]
    if source_db:
        argv += ["--from-database", source_db]
    rc = gi.main(argv)
    return rc, capsys.readouterr().out


def neo_uri():
    return f"bolt://127.0.0.1:{SRC}"


def q(dst, query, **p):
    name, drv = dst
    with drv.session(database=name) as s:
        return s.run(query, p).data()


def test_every_property_type_and_verify(neo, dst, capsys):
    neo("""CREATE (:T {s:"a'b\\"c`d\\n", e:'', i:-9223372036854775807, f:1.5, nan:0.0/0.0, b:true, l:[1,2,3], ls:['x',''], lf:[0.1,0.2],
        le:[], lb:[true,false], d:date('2020-02-29'), t:time('10:11:12.5+02:00'), lt:localtime('01:02:03'),
        dt:datetime('2020-01-02T03:04:05.123456789+01:00'), ldt:localdatetime('2020-01-02T03:04:05'), dz:datetime('2020-06-01T00:00:00[Europe/Paris]'),
        du:duration('P1M2DT3.5S'), ld:[date('2020-01-01'), date('2021-01-01')], vec:[0.5,0.25,0.125]})""")
    rc, out = imp(capsys, dst, neo_uri(), "--verify")
    assert rc == 0, out
    assert "verify: source and target match" in out
    row = q(dst, "MATCH (n:T) RETURN n.dt AS dt, n.du AS du, n.e AS e, n.le AS le, n.vec AS vec")[0]
    assert row["e"] == "" and row["le"] == [] and row["vec"] == [0.5, 0.25, 0.125]
    assert row["dt"] == nt.DateTime(2020, 1, 2, 3, 4, 5, 123456789, tzinfo=row["dt"].tzinfo)


def test_unsupported_types_are_reported_not_hidden(neo, dst, capsys):
    neo("CREATE (:P {name:'p', pt:point({x:1.0,y:2.0}), by:$by})", by=bytearray(b"ab"))
    rc, out = imp(capsys, dst, neo_uri(), "--dry-run")
    assert rc == 0, out
    assert "pt of P has type Point" in out and "by of P has type ByteArray" in out
    rc, out = imp(capsys, dst, neo_uri(), "--verify")
    assert rc == 0, out
    assert "not carried: property pt of P (point) on 1 rows" in out
    assert q(dst, "MATCH (n:P) RETURN n.name AS n, n.pt AS pt")[0] == {"n": "p", "pt": None}


def test_multilabel_needs_choice_then_keeps_others(neo, dst, capsys):
    neo("CREATE (:A:B {x:1}), (:A {x:2}), (:B {x:3})")
    rc, out = imp(capsys, dst, neo_uri())
    assert rc == 2 and "--label-order" in out
    assert q(dst, "MATCH (n) RETURN count(n) AS c")[0]["c"] == 0
    rc, out = imp(capsys, dst, neo_uri(), "--label-order", "B,A", "--verify")
    assert rc == 0, out
    assert q(dst, "MATCH (n:B) RETURN count(n) AS c")[0]["c"] == 2
    assert q(dst, "MATCH (n:B) WHERE n.x = 1 RETURN n._labels AS l")[0]["l"] == ["A"]


def test_key_from_constraint_else_element_id(neo, dst, capsys):
    neo("CREATE CONSTRAINT u FOR (n:U) REQUIRE n.code IS UNIQUE")
    neo("CREATE (:U {code:'c1'}), (:U {code:'c2'}), (:N {v:1}), (:U)-[:R]->(:N)")
    rc, out = imp(capsys, dst, neo_uri(), "--verify")
    assert rc == 0, out
    assert {r["k"] for r in q(dst, "MATCH (n:U) RETURN n.entity_id AS k")} >= {"c1", "c2"}
    assert all(r["k"].startswith("id:") for r in q(dst, "MATCH (n:N) RETURN n.entity_id AS k"))
    assert "uniqueness" not in out.lower() or "constraint on code" in out


def test_parallel_relationships_and_self_loops(neo, dst, capsys):
    neo("CREATE (a:P {n:1}), (b:P {n:2}), (a)-[:K {w:1}]->(b), (a)-[:K {w:2}]->(b), (a)-[:K {w:2}]->(b), (a)-[:L]->(a), (a)-[:L]->(a), (b)-[:M]->(b)")
    rc, out = imp(capsys, dst, neo_uri(), "--verify")
    assert rc == 0, out
    assert q(dst, "MATCH ()-[r:K]->() RETURN count(r) AS c")[0]["c"] == 3
    assert q(dst, "MATCH (a)-[r:L]->(a) RETURN count(r) AS c")[0]["c"] == 2
    assert q(dst, "MATCH (a)-[r:M]->(a) RETURN count(r) AS c")[0]["c"] == 1


def test_odd_names_and_quotes(neo, dst, capsys):
    neo("CREATE (a:`My Label` {`first name`:'Zoe', `a-b`:1, `1st`:2, entity_id:'mine', `acl_x`:3, `Ünï`:4})-[:`LINKS TO` {`w w`:1, rel_id:'r'}]->(b:`My Label` {`first name`:\"O'Neil\"})")
    rc, out = imp(capsys, dst, neo_uri(), "--verify")
    assert rc == 0, out
    assert "renamed:" in out, out
    assert "My Label -> My_Label" in out and "node property entity_id -> src_entity_id" in out
    assert q(dst, "MATCH (n:My_Label {first_name:'Zoe'}) RETURN n.src_entity_id AS e")[0]["e"] == "mine"
    assert q(dst, "MATCH ()-[r:LINKS_TO]->() RETURN r.src_rel_id AS e")[0]["e"] == "r"


def test_empty_database(neo, dst, capsys):
    rc, out = imp(capsys, dst, neo_uri(), "--verify")
    assert rc == 0, out
    assert q(dst, "MATCH (n) RETURN count(n) AS c")[0]["c"] == 0


def test_dry_run_writes_nothing(neo, dst, capsys):
    neo("CREATE (:A {x:1})-[:R]->(:A {x:2})")
    rc, out = imp(capsys, dst, neo_uri(), "--dry-run")
    assert rc == 0, out
    assert "A -> A: 2" in out and "R (A->A)" in out and "target:" not in out
    assert q(dst, "MATCH (n) RETURN count(n) AS c")[0]["c"] == 0


def test_target_not_empty_is_refused(neo, dst, capsys):
    neo("CREATE (:A {x:1})")
    assert imp(capsys, dst, neo_uri())[0] == 0
    rc, out = imp(capsys, dst, neo_uri())
    assert rc == 2 and "not empty" in out
    assert q(dst, "MATCH (n) RETURN count(n) AS c")[0]["c"] == 1


def test_failure_midway_leaves_target_empty_and_rerun_works(neo, dst, capsys, monkeypatch):
    neo("UNWIND range(1,50) AS i CREATE (:A {i:i})-[:R]->(:A {i:-i})")
    real = gi.Plan.src_edges

    def broken(self, only=None):
        for n, row in enumerate(real(self, only)):
            if n == 20:
                raise RuntimeError("source went away")
            yield row
    monkeypatch.setattr(gi, "EDGE_BATCH", 5)
    monkeypatch.setattr(gi.Plan, "src_edges", broken)
    rc, out = imp(capsys, dst, neo_uri())
    assert rc == 1 and "run the same command again" in out
    assert q(dst, "MATCH (n) RETURN count(n) AS c")[0]["c"] == 0
    monkeypatch.setattr(gi.Plan, "src_edges", real)
    rc, out = imp(capsys, dst, neo_uri(), "--verify")
    assert rc == 0, out
    assert q(dst, "MATCH ()-[r]->() RETURN count(r) AS c")[0]["c"] == 50


def test_verify_catches_planted_differences(neo, dst, capsys):
    neo("CREATE (:A {x:1, y:'a'})-[:R {w:1}]->(:A {x:2}), (:A {x:3})-[:R]->(:A {x:4})")
    assert imp(capsys, dst, neo_uri())[0] == 0
    q(dst, "MATCH (n:A {x:1}) SET n.y = 'b'")
    rc, out = imp(capsys, dst, neo_uri(), "--verify-only")
    assert rc == 1 and "DIFFERENCE nodes A" in out and "properties differ" in out
    q(dst, "MATCH (n:A {x:1}) SET n.y = 'a'")
    assert imp(capsys, dst, neo_uri(), "--verify-only")[0] == 0
    q(dst, "MATCH (:A {x:3})-[r:R]->() DELETE r")
    rc, out = imp(capsys, dst, neo_uri(), "--verify-only")
    assert rc == 1 and "DIFFERENCE relationships" in out and "counts differ" in out


def test_indexes_carried_and_unsupported_listed(neo, dst, capsys):
    neo("CREATE (:D {name:'a', body:'hello world', emb:[0.1,0.2,0.3,0.4], z:1})-[:E {at:1}]->(:D {name:'b'})")
    neo("CREATE INDEX i_name FOR (n:D) ON (n.name)")
    neo("CREATE INDEX i_comp FOR (n:D) ON (n.name, n.z)")
    neo("CREATE TEXT INDEX i_text FOR (n:D) ON (n.body)")
    neo("CREATE FULLTEXT INDEX i_ft FOR (n:D) ON EACH [n.body]")
    neo("CREATE INDEX i_rel FOR ()-[r:E]-() ON (r.at)")
    neo("CREATE VECTOR INDEX i_vec FOR (n:D) ON (n.emb) OPTIONS {indexConfig:{`vector.dimensions`:4, `vector.similarity_function`:'cosine'}}")
    rc, out = imp(capsys, dst, neo_uri(), "--verify")
    assert rc == 0, out
    for ok in ("index i_name created", "index i_ft created", "index i_rel created", "index i_vec created"):
        assert ok in out, out
    assert "i_comp: NOT carried" in out and "i_text: NOT carried" in out
    kinds = {r["name"] for r in q(dst, "CALL db.indexes() YIELD name RETURN name")}
    assert "i_name" in kinds


def test_login_in_url_is_never_printed():
    assert gi.host("bolt://user:topsecret@127.0.0.1:7687") == "bolt://127.0.0.1:7687"


# ---------------------------------------------------------------- FalkorDB

def falk_uri():
    return f"falkor://127.0.0.1:{FALK}"


def test_falkor_types_labels_points_vectors_parallel_loops_and_paging(falk, dst, capsys, monkeypatch):
    name, run = falk
    run("UNWIND range(1, 25) AS i CREATE (:U {i:i})")
    run("CREATE (a:A:B {s:'q\"\\'', l:[1,2], d:date('2020-02-29'), e:'', v:vecf32([0.5,0.25]), p:point({latitude:1.5, longitude:2.5})})"
        "-[:T {w:1}]->(b:A {x:2}), (a)-[:T {w:2}]->(b), (a)-[:S]->(a), (a)-[:S]->(a)")
    run("CREATE INDEX FOR (n:A) ON (n.x)")
    run("CREATE VECTOR INDEX FOR (n:A) ON (n.v) OPTIONS {dimension:2, similarityFunction:'cosine'}")
    monkeypatch.setattr(gi, "ID_PAGE", 4)
    rc, out = imp(capsys, dst, falk_uri(), source_db=name)
    assert rc == 2 and "--label-order" in out
    rc, out = imp(capsys, dst, falk_uri(), "--label-order", "A,B", "--verify", source_db=name)
    assert rc == 0, out
    assert "(point or map) on 1 rows" in out and "index" in out
    assert q(dst, "MATCH (n:U) RETURN count(n) AS c")[0]["c"] == 25
    assert q(dst, "MATCH ()-[r:T]->() RETURN count(r) AS c")[0]["c"] == 2
    assert q(dst, "MATCH (a)-[r:S]->(a) RETURN count(r) AS c")[0]["c"] == 2
    assert q(dst, "MATCH (n:A) WHERE n.v IS NOT NULL RETURN n.v AS v")[0]["v"] == [0.5, 0.25]


def test_falkor_unique_constraint_is_the_key(falk, dst, capsys):
    name, run = falk
    run("CREATE INDEX FOR (n:C) ON (n.code)")
    import falkordb
    falkordb.FalkorDB(port=int(FALK)).connection.execute_command("GRAPH.CONSTRAINT", "CREATE", name, "UNIQUE", "NODE", "C", "PROPERTIES", "1", "code")
    import time; time.sleep(1)
    run("CREATE (:C {code:'k1'})-[:R]->(:C {code:'k2'})")
    rc, out = imp(capsys, dst, falk_uri(), "--verify", source_db=name)
    assert rc == 0, out
    assert {r["k"] for r in q(dst, "MATCH (n:C) RETURN n.entity_id AS k")} == {"k1", "k2"}


def test_falkor_needs_graph_name(capsys):
    with pytest.raises(SystemExit):
        gi.main(["--from", "falkor://127.0.0.1:1", "--to", "bolt://127.0.0.1:1", "--database", "x"])


def test_falkor_result_cap_never_truncates_silently(falk, dst, capsys):
    import falkordb
    name, run = falk
    conn = falkordb.FalkorDB(port=int(FALK)).connection
    run("UNWIND range(1, 40) AS i CREATE (a:U {i:i})-[:R]->(:V {i:i})")
    conn.execute_command("GRAPH.CONFIG", "SET", "RESULTSET_SIZE", "10")
    try:
        rc, out = imp(capsys, dst, falk_uri(), "--verify", source_db=name)
    finally:
        conn.execute_command("GRAPH.CONFIG", "SET", "RESULTSET_SIZE", "10000")
    assert rc == 0, out
    assert q(dst, "MATCH (n:U) RETURN count(n) AS c")[0]["c"] == 40
    assert q(dst, "MATCH ()-[r:R]->() RETURN count(r) AS c")[0]["c"] == 40


def test_falkor_graph_of_one_node_is_copied(falk, dst, capsys):
    name, run = falk
    run("CREATE (:Only {v: 1})")  # its id is 0
    code, out = imp(capsys, dst, falk_uri(), "--verify", source_db=name)
    assert code == 0, out
    assert "published: 1 nodes" in out


def test_a_source_that_gives_fewer_rows_than_it_counted_is_not_published(neo, dst, capsys, monkeypatch):
    neo("UNWIND range(1, 5) AS i CREATE (:A {i: i})")
    real = gi.Plan.src_nodes
    monkeypatch.setattr(gi.Plan, "src_nodes", lambda self, only=None: itertools.islice(real(self, only), 4))
    code, out = imp(capsys, dst, neo_uri())
    assert code == 1 and "counted 5 and gave 4" in out
    assert q(dst, "MATCH (n) RETURN count(n) AS c") == [{"c": 0}]
