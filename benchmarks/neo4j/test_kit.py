"""Tests of the pure parts: generator, canonical digest, statistics, chart. No Docker, no database."""
import importlib.util
import json
import sys
import tempfile
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import dataset  # noqa: E402
import report  # noqa: E402


def load_run():
    spec = importlib.util.spec_from_file_location("neo4j_kit_run", HERE / "run.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def test_generator_is_deterministic_and_respects_engine_limits():
    with tempfile.TemporaryDirectory() as a, tempfile.TemporaryDirectory() as b:
        m1 = dataset.write_dataset(Path(a), 2000, 7)
        m2 = dataset.write_dataset(Path(b), 2000, 7)
        assert m1["sha256"] == m2["sha256"]
        assert dataset.write_dataset(Path(b), 2000, 8)["sha256"] != m1["sha256"]
        assert sum(m1["label_counts"].values()) == 2000
    for rel, (src, dst, _) in dataset.RELS.items():
        pairs = list(dataset.edge_pairs(rel, 2000, 7))
        assert len(pairs) == len(set(pairs)), f"duplicate pair for {rel}"
        assert all(i != j for i, j in pairs) or src != dst
        c = dataset.counts(2000)
        assert all(i < c[src] and j < c[dst] for i, j in pairs)


def test_hubs_exist():
    deg = {}
    for _, j in dataset.edge_pairs("KNOWS", 20000, 1):
        deg[j] = deg.get(j, 0) + 1
    assert max(deg.values()) > 50 * (sum(deg.values()) / len(deg))


def test_every_node_has_readers():
    rows = list(dataset.node_rows("Doc", 500, 3))
    assert all(r[5] for r in rows) and any("public" in r[5] for r in rows)


def test_digest_is_canonical():
    run = load_run()
    from neo4j.time import Date
    assert run.digest([[1, "a", [1, 2], Date(2020, 1, 2)]]) == run.digest([[1, "a", [1, 2], Date(2020, 1, 2)]])
    assert run.digest([[1]]) != run.digest([[2]])
    assert run.digest([[1], [2]]) != run.digest([[2], [1]])  # row order matters: queries have ORDER BY
    assert run.canon(Date(2020, 1, 2)) == "2020-01-02"


def test_compare_flags_a_difference():
    run = load_run()
    base = {"dataset": {"n": 1}, "raw": {"R1_params_sha256": "x"}, "errors": []}
    with tempfile.TemporaryDirectory() as d:
        a, b = Path(d, "a.json"), Path(d, "b.json")
        a.write_text(json.dumps({**base, "engine": "brainwire", "digests": {"k": "1", "j": "2"}}))
        b.write_text(json.dumps({**base, "engine": "neo4j", "digests": {"k": "1", "j": "2"}}))
        assert run.compare([str(a), str(b)]) == 0
        b.write_text(json.dumps({**base, "engine": "neo4j", "digests": {"k": "1", "j": "3"}}))
        assert run.compare([str(a), str(b)]) == 1


def test_statistics():
    assert report.quartiles([1, 2, 3, 4, 5]) == (2.0, 3, 4.0)
    assert report.quartiles([7]) == (7, 7, 7)
    ci = report.bootstrap_ratio([2, 2, 2, 2, 2], [1, 1, 1, 1, 1])
    assert ci == (2.0, 2.0)
    assert report.bootstrap_ratio([1], [1, 2]) is None
    assert report.bootstrap_ratio([1, 2, 3], [0, 0, 0]) is None
    assert report.bootstrap_ratio([1, 2], [3, 4, 5]) is None
    wide = report.bootstrap_ratio([1, 5, 9, 2, 8], [2, 6, 3, 7, 4])
    assert wide[0] < 1 < wide[1]
    assert report.bootstrap_ratio([1, 5, 9, 2, 8], [2, 6, 3, 7, 4]) == wide  # fixed seed


def test_direction_and_verdict():
    assert report.direction("R1.warm.point.p50_ms") == "lower"
    assert report.direction("W1.create.tx_per_s") == "higher"
    assert report.verdict("a_ms", 0.5, (0.4, 0.6)) == "Brainwire"
    assert report.verdict("a_ms", 2.0, (1.5, 2.5)) == "Neo4j"
    assert report.verdict("a_per_s", 2.0, (1.5, 2.5)) == "Brainwire"
    assert report.verdict("a_ms", 1.0, (0.5, 2.0)) == "no clear difference"


def test_report_lists_every_cell_including_neo4j_wins():
    def rec(engine, ms, per_s):
        return {"engine": engine, "metrics": {"R1.warm.point.p50_ms": ms, "W1.create.tx_per_s": per_s}}
    rs = [rec("brainwire", v, 100 + i) for i, v in enumerate((2.0, 2.1, 2.2))] + [rec("neo4j", v, 300 + i) for i, v in enumerate((1.0, 1.1, 1.2))]
    rep = report.summarize(rs)
    by = {c["metric"]: c for c in rep["cells"]}
    assert by["R1.warm.point.p50_ms"]["better"] == "Neo4j" and by["W1.create.tx_per_s"]["better"] == "Neo4j"
    meta = {"runs": {"brainwire": 3, "neo4j": 3}, "order": [], "images": "", "excluded": []}
    md = report.markdown(rep, meta)
    assert "R1.warm.point.p50_ms" in md and "W1.create.tx_per_s" in md and "pilot" in md
    svg = report.chart("R1", [c for c in rep["cells"] if c["group"] == "R1"])
    assert svg.startswith("<svg") and "prefers-color-scheme:dark" in svg


def test_refuses_on_battery():
    import argparse
    run = load_run()
    run.power_state = lambda: {"on_ac": False, "low_power_mode": False, "thermal": ""}
    assert run.do_run(argparse.Namespace(allow_battery=False)) == 2
    run.power_state = lambda: {"on_ac": True, "low_power_mode": True, "thermal": ""}
    assert run.do_run(argparse.Namespace(allow_battery=False)) == 2


def test_the_duckdb_tables_hold_every_row_of_the_csv_and_the_mapping_names_them():
    import duckdb
    with tempfile.TemporaryDirectory() as d:
        man = dataset.write_dataset(Path(d), 2000, 3, shard_rows=300)
        db = duckdb.connect()
        for q in dataset.duckdb_tables(Path(d)):
            db.execute(q)
        for name, n in {**man["label_counts"], **man["rel_counts"]}.items():
            assert db.execute(f'SELECT count(*), count(DISTINCT {"k" if name in dataset.RELS else "id"}) FROM "{name}"').fetchone() == (n, n)
        want = next(dataset.node_rows("Doc", 1, 3))
        got = db.execute("SELECT id, name, created::VARCHAR, score, coalesce(tags, []), readers FROM \"Doc\" WHERE id = ?", [want[0]]).fetchone()
        assert got == want
    m = dataset.mapping("/in/x.duckdb")
    assert {n["table"] for n in m["nodes"]} | {e["table"] for e in m["edges"]} == set(dataset.LABELS) | set(dataset.RELS)
