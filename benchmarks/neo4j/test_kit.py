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


# ---------------------------------------------------------------- SNB adapter (a tiny hand-made sample in the LDBC file layout)
SNB_FILES = {  # file: (header, rows); every value is invented
    "dynamic/person": ("id|firstName|lastName|gender|birthday|creationDate|locationIP|browserUsed|place",
                       ["1|Ana|Silva|female|631152000000|1262304000000|1.1.1.1|Firefox|10", "2|Bo|Lee|male|0|1262304001000|2.2.2.2|Chrome|10"]),
    "dynamic/person_email_emailaddress": ("Person.id|email", ["1|b@x.org", "1|a@x.org"]),
    "dynamic/person_speaks_language": ("Person.id|language", ["1|pt", "1|en"]),
    "dynamic/person_knows_person": ("Person.id|Person.id|creationDate", ["1|2|5", "1|2|7", "1|99|8"]),
    "dynamic/person_hasInterest_tag": ("Person.id|Tag.id", ["1|3"]),
    "dynamic/person_workAt_organisation": ("Person.id|Organisation.id|workFrom", ["1|20|2011"]),
    "dynamic/person_studyAt_organisation": ("Person.id|Organisation.id|classYear", []),
    "dynamic/forum": ("id|title|creationDate|moderator", ["5|Wall|9|1"]),
    "dynamic/forum_hasMember_person": ("Forum.id|Person.id|joinDate", ["5|2|11"]),
    "dynamic/forum_hasTag_tag": ("Forum.id|Tag.id", []),
    "dynamic/post": ("id|imageFile|creationDate|locationIP|browserUsed|language|content|length|creator|Forum.id|place",
                     ["100|photo.jpg|12|1.1.1.1|Firefox||" + "|0|1|5|10", "101||13|1.1.1.1|Firefox|en|hello, \"world\"|5|2|5|10"]),
    "dynamic/post_hasTag_tag": ("Post.id|Tag.id", ["101|3"]),
    "dynamic/comment": ("id|creationDate|locationIP|browserUsed|content|length|creator|place|replyOfPost|replyOfComment",
                        ["100|14|3.3.3.3|Chrome|yes|3|2|10|101|", "102|15|3.3.3.3|Chrome|no|2|1|10||100"]),  # id 100 is a Post too (in LDBC it never is)
    "dynamic/comment_hasTag_tag": ("Comment.id|Tag.id", []),
    "dynamic/person_likes_post": ("Person.id|Post.id|creationDate", ["2|101|16"]),
    "dynamic/person_likes_comment": ("Person.id|Comment.id|creationDate", []),
    "static/tag": ("id|name|url|hasType", ["3|Jazz|http://x/Jazz|4"]),
    "static/tagclass": ("id|name|url|isSubclassOf", ["4|Music|http://x/Music|"]),
    "static/place": ("id|name|url|type|isPartOf", ["10|Lisbon|http://x/L|city|11", "11|Portugal|http://x/P|country|"]),
    "static/organisation": ("id|type|name|url|place", ["20|company|Acme|http://x/A|10"]),
}


def snb_sample(root: Path, drop_clash: bool = True):
    data, params = root / "data" / "social_network", root / "params"
    for name, (header, rows) in SNB_FILES.items():
        if drop_clash and name == "dynamic/comment":
            rows = [r.replace("100|14", "103|14").replace("||100", "||103") for r in rows]
        p = data / f"{name}_0_0.csv"
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_text("\n".join([header, *rows]) + "\n")
    params.mkdir()
    cols = {1: "personId|firstName\n1|Ana", 2: "personId|maxDate\n1|99", 3: "personId|startDate|durationDays|countryXName|countryYName\n1|10|2|Portugal|Spain",
            4: "personId|startDate|durationDays\n1|10|2", 5: "personId|minDate\n1|3", 6: "personId|tagName\n1|Jazz", 7: "personId\n1", 8: "personId\n1",
            9: "personId|maxDate\n1|99", 10: "personId|month\n1|12", 11: "personId|countryName|workFromYear\n1|Portugal|2020", 12: "personId|tagClassName\n1|Music",
            13: "person1Id|person2Id\n1|2"}
    for n, text in cols.items():
        (params / f"interactive_{n}_param.txt").write_text(text + "\n")
    return data, params


def test_snb_adapter_layout_keys_and_reports():
    import snb
    with tempfile.TemporaryDirectory() as d:
        data, params = snb_sample(Path(d))
        man = snb.write_dataset(Path(d) / "out", data, params, "tiny")
        out = Path(d) / "out"
        assert man["label_counts"] == {"Person": 2, "Forum": 1, "Tag": 1, "TagClass": 1, "Place": 2, "Organisation": 1, "Post": 2, "Comment": 2}
        # one friendship row is repeated (kept once) and one names a person that does not exist (not loaded); both are reported
        assert man["rel_counts"]["KNOWS"] == 1 and man["duplicates"]["KNOWS"] == 1 and man["dangling"]["KNOWS"] == 1
        assert man["rel_counts"]["REPLY_OF-Post"] == 1 and man["rel_counts"]["REPLY_OF-Comment"] == 1
        assert set(man["files"]) == set(snb.LABELS) | {"rel:" + r for r in snb.RELS}
        assert (out / "header-Person.csv").read_text().startswith("entity_id:ID,id:long,firstName")
        assert (out / "header-rel-KNOWS.csv").read_text().strip() == ":START_ID,:END_ID,creationDate:long"
        people = {r["key"]: r["props"] for r in snb.read_nodes(out / man["files"]["Person"][0], "Person")}
        assert set(people) == {"P1", "P2"} and people["P1"]["emails"] == ["a@x.org", "b@x.org"] and people["P1"]["languages"] == ["en", "pt"]
        assert people["P1"]["birthdayMonth"] == 1 and people["P1"]["birthdayDay"] == 1 and "emails" not in people["P2"]
        posts = {r["key"]: r["props"] for r in snb.read_nodes(out / man["files"]["Post"][0], "Post")}
        assert "content" not in posts["S100"] and posts["S100"]["imageFile"] == "photo.jpg"  # empty = absent
        assert posts["S101"]["content"] == 'hello, "world"' and posts["S101"]["length"] == 5
        edges = list(snb.read_edges(out / man["files"]["rel:KNOWS"][0], "KNOWS"))
        assert edges == [{"src": "P1", "dst": "P2", "props": {"creationDate": 5}}]  # the first of the repeated rows
        likes = list(snb.read_edges(out / man["files"]["rel:LIKES-Post"][0], "LIKES-Post"))
        assert likes == [{"src": "P2", "dst": "S101", "props": {"creationDate": 16}}]
        assert list(snb.read_edges(out / man["files"]["rel:HAS_INTEREST"][0], "HAS_INTEREST")) == [{"src": "P1", "dst": "T3"}]
        assert list(snb.read_edges(out / man["files"]["rel:REPLY_OF-Comment"][0], "REPLY_OF-Comment")) == [{"src": "M102", "dst": "M103"}]
        assert snb.rel_type("HAS_TAG-Post") == "HAS_TAG" and snb.rel_type("KNOWS") == "KNOWS"
        onto = snb.ontology()
        assert {(e["type"], e["from"]["label"], e["to"]["label"]) for e in onto["edges"]} >= {("HAS_TAG", "Post", "Tag"), ("HAS_TAG", "Forum", "Tag")}
        p = snb.load_params(out, 5)
        assert p["IC3"] == [{"p": "P1", "x": "Portugal", "y": "Spain", "start": 10, "end": 10 + 2 * 86_400_000}]
        assert p["IC10"][0]["next"] == 1 and set(p) == set(snb.Q) and len(p["IS4"]) == 4  # 2 posts + 2 comments, drawn without repeats


def test_snb_adapter_refuses_a_post_and_a_comment_with_one_id():
    import pytest
    import snb
    with tempfile.TemporaryDirectory() as d:
        data, params = snb_sample(Path(d), drop_clash=False)
        with pytest.raises(SystemExit, match="share an id"):
            snb.write_dataset(Path(d) / "out", data, params, "tiny")


def test_snb_adapter_is_deterministic():
    import snb
    with tempfile.TemporaryDirectory() as d:
        data, params = snb_sample(Path(d))
        a = snb.write_dataset(Path(d) / "a", data, params, "tiny")
        b = snb.write_dataset(Path(d) / "b", data, params, "tiny")
        assert a["sha256"] == b["sha256"]


def test_every_snb_query_is_ordered_and_notice_is_complete():
    import snb
    assert set(snb.Q) == {f"IS{i}" for i in range(1, 8)} | {f"IC{i}" for i in range(1, 14)}
    for name, q in snb.Q.items():
        assert "ORDER BY" in q or name in ("IS1", "IS4", "IS5", "IS6", "IC13"), name  # one-row answers need none
    assert "These are not LDBC Benchmark Results." in snb.NOTICE_MD and "Linked Data Benchmark Council" in snb.NOTICE_MD
    assert all(name in snb.RELS for name in snb.REL_SRC) and set(snb.REL_SRC) == set(snb.RELS)


def test_the_report_carries_the_snb_notice():
    import snb
    rep = {"cells": []}
    meta = {"runs": {"brainwire": 5, "neo4j": 5}, "order": [], "images": "", "excluded": [], "snb": True}
    md = report.markdown(rep, meta)
    assert "These are not LDBC Benchmark Results." in md and "Changes from LDBC SNB Interactive v1" in md
    assert "LDBC" not in report.markdown(rep, {**meta, "snb": False})


# ---------------------------------------------------------------- E2 data: exact shares, reduced graphs
def test_e2_shares_are_exact_and_the_default_data_set_is_unchanged():
    n = 3000
    with tempfile.TemporaryDirectory() as a, tempfile.TemporaryDirectory() as b, tempfile.TemporaryDirectory() as c:
        plain = dataset.write_dataset(Path(a), n, 5)
        full = dataset.write_dataset(Path(b), n, 5, acl="shares")
        assert plain["sha256"] == dataset.write_dataset(Path(c), n, 5)["sha256"]  # the default is still deterministic
        assert full["label_counts"] == plain["label_counts"] and full["rel_counts"] == plain["rel_counts"]
        for label, total in full["label_counts"].items():
            rows = [r for f in full["files"][label] for r in __import__("csv").reader((Path(b) / f).open())]
            for tok, pm in dataset.SHARES.items():
                assert sum(tok in r[5].split(";") for r in rows) == dataset.visible_count(total, pm), (label, tok)
        doc = next(__import__("csv").reader((Path(b) / full["files"]["Doc"][0]).open()))
        assert len(doc) == 7 and len(doc[6].split(";")) == dataset.EMB_DIM


def test_e2_reduced_graph_holds_exactly_what_the_reader_sees():
    import csv
    n = 3000
    with tempfile.TemporaryDirectory() as b, tempfile.TemporaryDirectory() as r:
        full = dataset.write_dataset(Path(b), n, 5, acl="shares")
        red = dataset.write_dataset(Path(r), n, 5, acl="shares", keep=100)  # the reader of "s10"
        seen = {}
        for label, files in full["files"].items():
            if label.startswith("rel:"):
                continue
            for f in files:
                for row in csv.reader((Path(b) / f).open()):
                    if "s10" in row[5].split(";"):
                        seen[row[0]] = row
        kept = {row[0]: row for label, files in red["files"].items() if not label.startswith("rel:") for f in files for row in csv.reader((Path(r) / f).open())}
        assert kept == seen
        for rel in dataset.RELS:
            full_edges = [tuple(x) for f in full["files"]["rel:" + rel] for x in csv.reader((Path(b) / f).open())]
            red_edges = [tuple(x) for f in red["files"]["rel:" + rel] for x in csv.reader((Path(r) / f).open())]
            assert red_edges == [e for e in full_edges if e[0] in seen and e[1] in seen]
        assert any(red["rel_counts"].values()) and sum(red["rel_counts"].values()) < sum(full["rel_counts"].values())
        hubs = [dataset.key("Person", i) for i in range(dataset.Ranks(full["label_counts"]["Person"]).h)]
        assert all(h in seen for h in hubs)


def test_e2_report_tables_and_plot():
    def rec(engine, vals):
        return {"engine": engine, "metrics": vals}
    shares = {"s01": .1, "s1": 1, "s10": 10, "s50": 50, "s100": 100}
    bw = {}
    for s in shares:
        bw.update({f"E2.{s}.group.a_p50_ms": 6.0, f"E2.{s}.group.b_p50_ms": 2.0, f"E2.{s}.group.ab_x": 3.0})
    bw["E2.s100.group.c_p50_ms"] = 2.0
    rep = report.summarize([rec("brainwire", bw), rec("neo4j", {"E2.s10.group.d_p50_ms": 8.0})])
    md = report.e2_markdown(rep)
    assert "| group | 3 | 3 | 3 | 3 | 3 |" in md  # a / b at every share
    assert "| group | - | - | 4 | - | - |" in md  # d / b only where Neo4j has a value
    svg = report.e2_chart(rep)
    assert svg.startswith("<svg") and "group" in svg and svg.count("<circle") == 5
    assert report.e2_chart({"cells": []}) is None
