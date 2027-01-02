"""A workload derived from LDBC SNB Interactive v1: adapter, schema, loaders and queries.

These are not LDBC Benchmark Results. The adapter turns the CSV files of the SNB data generator (CsvMergeForeign,
LongDateFormatter) into the shard layout and manifest.json that `dataset.py` writes, so that both engines load
the same files. It has the same interface as `dataset.py` where `run.py` needs it (LABELS, RELS, INDEXED,
read_nodes, read_edges, ontology) and `run.py --dataset snb` switches to it.

    python snb.py DATA_DIR PARAMS_DIR OUT_DIR     # DATA_DIR holds dynamic/ and static/ (or one folder that does)
"""
from __future__ import annotations

import csv
import hashlib
import json
import sys
from pathlib import Path

NOTICE = "These are not LDBC Benchmark Results."
ATTRIBUTION = ("The data generator, the substitution parameters and the query definitions come from the LDBC Social Network "
               "Benchmark (SNB), Interactive workload v1, published by the Linked Data Benchmark Council (https://ldbcouncil.org). "
               "The queries here are our own Cypher rewrites of the Interactive short reads and of 13 of the 14 complex reads.")
CHANGES = [
    "Only reads. None of the Interactive updates (INS1 to INS8) and no update stream is run. The requirements of the official "
    "benchmark (ACID tests, audited scale, throughput at a target latency, a mix with updates) are not applied.",
    "Complex read 14 (weighted shortest paths) is not included. Complex reads 1 to 13 and short reads 1 to 7 are.",
    "Cypher is written by us, for one text on both engines. It is not an official implementation of the queries.",
    "Parameters: the files that came with the data are used for the complex reads, in file order, and no more rows than the file holds "
    "(15 at SF0.1, 98 at SF1, 243 at SF3). The short reads have no parameter file: persons and messages are drawn from the data by a fixed hash.",
    "Dates stay as epoch milliseconds (the LongDateFormatter form), compared as integers. The window of complex reads 3 and 4 is "
    "start + duration, computed by the adapter. Complex read 10 uses `birthdayMonth` and `birthdayDay`, derived (UTC) from `birthday`.",
    "A node has one label. Message is two labels, `Post` and `Comment`, because Brainwire holds one label per node. Tag, TagClass, Place "
    "and Organisation keep their own labels; the `type` of Place (city, country, continent) and of Organisation (company, university) is a property.",
    "A relationship type that joins different labels is declared once for each pair of labels (for example `HAS_TAG` from Forum, Post and Comment, "
    "`IS_LOCATED_IN` from Person, Post, Comment and Organisation, `HAS_CREATOR`, `REPLY_OF`, `LIKES`), because Brainwire holds one relationship per "
    "(type, source, target). Queries that cross Post and Comment name no label for the message end, or use `Post|Comment`.",
    "Keys: every node has `entity_id`, the LDBC id with a one-letter prefix per label (the ids are unique only inside one entity type; "
    "messages share one id space). The LDBC id is also kept in `id`. Ordering is by `id`.",
    "Empty values are absent properties: `content` of an image post, and any other empty field. Queries use `coalesce(m.content, m.imageFile)`.",
    "`emails` and `languages` of a person are sorted lists. The property `url` (of Place, Organisation, Tag, TagClass) is not loaded, and neither are the .crc files, the `updateStream*` files "
    "and `params.ini`. Every other column is kept.",
    "`KNOWS` is stored once per friendship, as the data file has it, and matched without direction.",
    "A relationship that repeats a pair of end nodes, or names a node the data does not hold, is not loaded; both numbers are in manifest.json "
    "(`duplicates`, `dangling`) and in the receipt.",
    "Every result has a total order: where the specification leaves a tie open, the LDBC id of the last returned entity is added as a final key. "
    "Lists inside a result are sorted.",
    "The offline loads (`neo4j-admin database import`, `vgraph materialize`) are used as in the synthetic workload for Neo4j; "
    "for Brainwire only the online load is adapted. Workloads P1, L2, W1, X1 and D1 stay on the synthetic graph and are not run on this one.",
]
NOTICE_MD = "\n".join([f"**{NOTICE}**", "", ATTRIBUTION, "", "Changes from LDBC SNB Interactive v1:", "", *[f"- {c}" for c in CHANGES]])

# ---------------------------------------------------------------- schema
PREFIX = {"Person": "P", "Forum": "F", "Tag": "T", "TagClass": "C", "Place": "L", "Organisation": "O", "Post": "S", "Comment": "M"}
# label: [(property, kind)] with kind in long, string, strings. `entity_id` comes first and is the key.
NODE_COLS = {
    "Person": [("id", "long"), ("firstName", "string"), ("lastName", "string"), ("gender", "string"), ("birthday", "long"),
               ("birthdayMonth", "long"), ("birthdayDay", "long"), ("creationDate", "long"), ("locationIP", "string"),
               ("browserUsed", "string"), ("emails", "strings"), ("languages", "strings")],
    "Forum": [("id", "long"), ("title", "string"), ("creationDate", "long")],
    "Tag": [("id", "long"), ("name", "string")],
    "TagClass": [("id", "long"), ("name", "string")],
    "Place": [("id", "long"), ("name", "string"), ("type", "string")],
    "Organisation": [("id", "long"), ("type", "string"), ("name", "string")],
    "Post": [("id", "long"), ("imageFile", "string"), ("creationDate", "long"), ("locationIP", "string"), ("browserUsed", "string"),
             ("language", "string"), ("content", "string"), ("length", "long")],
    "Comment": [("id", "long"), ("creationDate", "long"), ("locationIP", "string"), ("browserUsed", "string"), ("content", "string"),
                ("length", "long")],
}
LABELS = {l: None for l in NODE_COLS}
INDEXED = {"Person": ["firstName"], "Tag": ["name"], "TagClass": ["name"], "Place": ["name"]}
# name (type, or type-label when one type joins several pairs): (source label, target label, [(property, kind)])
_D = [("creationDate", "long")]
RELS = {
    "KNOWS": ("Person", "Person", _D), "HAS_INTEREST": ("Person", "Tag", []), "WORK_AT": ("Person", "Organisation", [("workFrom", "long")]),
    "STUDY_AT": ("Person", "Organisation", [("classYear", "long")]),
    "IS_LOCATED_IN-Person": ("Person", "Place", []), "IS_LOCATED_IN-Post": ("Post", "Place", []),
    "IS_LOCATED_IN-Comment": ("Comment", "Place", []), "IS_LOCATED_IN-Organisation": ("Organisation", "Place", []),
    "HAS_MODERATOR": ("Forum", "Person", []), "HAS_MEMBER": ("Forum", "Person", [("joinDate", "long")]),
    "HAS_TAG-Forum": ("Forum", "Tag", []), "HAS_TAG-Post": ("Post", "Tag", []), "HAS_TAG-Comment": ("Comment", "Tag", []),
    "CONTAINER_OF": ("Forum", "Post", []), "HAS_CREATOR-Post": ("Post", "Person", []), "HAS_CREATOR-Comment": ("Comment", "Person", []),
    "REPLY_OF-Post": ("Comment", "Post", []), "REPLY_OF-Comment": ("Comment", "Comment", []),
    "LIKES-Post": ("Person", "Post", _D), "LIKES-Comment": ("Person", "Comment", _D),
    "IS_PART_OF": ("Place", "Place", []), "HAS_TYPE": ("Tag", "TagClass", []), "IS_SUBCLASS_OF": ("TagClass", "TagClass", []),
}
NEO4J_TYPE = {"long": ":long", "string": "", "strings": ":string[]"}


def rel_type(name: str) -> str:
    return name.split("-")[0]


def key(label: str, i) -> str:
    return f"{PREFIX[label]}{i}"


def node_header(label: str) -> str:
    return "entity_id:ID," + ",".join(p + NEO4J_TYPE[k] for p, k in NODE_COLS[label])


def rel_header(name: str) -> str:
    return ":START_ID,:END_ID" + "".join("," + p + NEO4J_TYPE[k] for p, k in RELS[name][2])


def _value(raw: str, kind: str):
    if raw == "":
        return None
    return int(raw) if kind == "long" else raw.split(";") if kind == "strings" else raw


def read_nodes(path, label):
    """Yield Brainwire bulk rows {key, props}; an empty field is an absent property."""
    cols = NODE_COLS[label]
    with Path(path).open(newline="") as f:
        for row in csv.reader(f):
            props = {p: v for (p, k), raw in zip(cols, row[1:]) if (v := _value(raw, k)) is not None}
            yield {"key": row[0], "props": props}


def read_edges(path, name):
    cols = RELS[name][2]
    with Path(path).open(newline="") as f:
        for row in csv.reader(f):
            out = {"src": row[0], "dst": row[1]}
            if cols:
                out["props"] = {p: int(v) for (p, _), v in zip(cols, row[2:])}
            yield out


def ontology(keyed_edges: bool = False) -> dict:
    return {"version": "1",
            "nodes": [{"label": l, "properties": ["entity_id"] + [p for p, _ in c], "indexed_fields": INDEXED.get(l, [])} for l, c in NODE_COLS.items()],
            "edges": [{"type": rel_type(n), "from": {"label": s}, "to": {"label": d}, **({"properties": [p for p, _ in pr]} if pr else {})}
                      for n, (s, d, pr) in RELS.items()]}


# ---------------------------------------------------------------- adapter
def _source(root: Path) -> Path:
    if (root / "dynamic").is_dir():
        return root
    found = [p for p in root.iterdir() if (p / "dynamic").is_dir()]
    if len(found) != 1:
        raise SystemExit(f"{root}: expected a folder with dynamic/ and static/")
    return found[0]


def _views(db, src: Path):
    """One view per CSV, every column text; `names` replaces the headers (some repeat, such as Person.id twice)."""
    def v(view, sub, stem, names):
        db.execute(f"CREATE VIEW {view} AS SELECT * FROM read_csv('{src}/{sub}/{stem}_0_0.csv', delim='|', quote='', escape='', "
                   f"header=true, all_varchar=true, names={names})")
    v("r_person", "dynamic", "person", ["id", "firstName", "lastName", "gender", "birthday", "creationDate", "locationIP", "browserUsed", "place"])
    v("r_email", "dynamic", "person_email_emailaddress", ["p", "email"])
    v("r_lang", "dynamic", "person_speaks_language", ["p", "lang"])
    v("r_forum", "dynamic", "forum", ["id", "title", "creationDate", "moderator"])
    v("r_post", "dynamic", "post", ["id", "imageFile", "creationDate", "locationIP", "browserUsed", "language", "content", "length", "creator", "forum", "place"])
    v("r_comment", "dynamic", "comment", ["id", "creationDate", "locationIP", "browserUsed", "content", "length", "creator", "place", "replyOfPost", "replyOfComment"])
    v("r_tag", "static", "tag", ["id", "name", "url", "hasType"])
    v("r_tagclass", "static", "tagclass", ["id", "name", "url", "isSubclassOf"])
    v("r_place", "static", "place", ["id", "name", "url", "type", "isPartOf"])
    v("r_org", "static", "organisation", ["id", "type", "name", "url", "place"])
    for view, stem, names in [("r_knows", "person_knows_person", ["a", "b", "d"]), ("r_interest", "person_hasInterest_tag", ["a", "b"]),
                              ("r_work", "person_workAt_organisation", ["a", "b", "d"]), ("r_study", "person_studyAt_organisation", ["a", "b", "d"]),
                              ("r_member", "forum_hasMember_person", ["a", "b", "d"]), ("r_ftag", "forum_hasTag_tag", ["a", "b"]),
                              ("r_ptag", "post_hasTag_tag", ["a", "b"]), ("r_ctag", "comment_hasTag_tag", ["a", "b"]),
                              ("r_plike", "person_likes_post", ["a", "b", "d"]), ("r_clike", "person_likes_comment", ["a", "b", "d"])]:
        v(view, "dynamic", stem, names)


def _node_sql(label: str) -> str:
    return {
        "Person": f"SELECT id, id AS _id, firstName, lastName, gender, birthday, month(epoch_ms(birthday::BIGINT)) AS birthdayMonth, "
                  f"day(epoch_ms(birthday::BIGINT)) AS birthdayDay, creationDate, locationIP, browserUsed, "
                  f"array_to_string((SELECT list_sort(list(email)) FROM r_email e WHERE e.p = r_person.id), ';') AS emails, "
                  f"array_to_string((SELECT list_sort(list(lang)) FROM r_lang l WHERE l.p = r_person.id), ';') AS languages FROM r_person",
        "Forum": "SELECT id, id, title, creationDate FROM r_forum", "Tag": "SELECT id, id, name FROM r_tag", "TagClass": "SELECT id, id, name FROM r_tagclass",
        "Place": "SELECT id, id, name, type FROM r_place", "Organisation": "SELECT id, id, type, name FROM r_org",
        "Post": "SELECT id, id, imageFile, creationDate, locationIP, browserUsed, language, content, length FROM r_post",
        "Comment": "SELECT id, id, creationDate, locationIP, browserUsed, content, length FROM r_comment",
    }[label]


# source expression of each relationship: (view, source column, target column, property columns, filter)
REL_SRC = {
    "KNOWS": ("r_knows", "a", "b", ["d"], ""), "HAS_INTEREST": ("r_interest", "a", "b", [], ""),
    "WORK_AT": ("r_work", "a", "b", ["d"], ""), "STUDY_AT": ("r_study", "a", "b", ["d"], ""),
    "IS_LOCATED_IN-Person": ("r_person", "id", "place", [], ""), "IS_LOCATED_IN-Post": ("r_post", "id", "place", [], ""),
    "IS_LOCATED_IN-Comment": ("r_comment", "id", "place", [], ""), "IS_LOCATED_IN-Organisation": ("r_org", "id", "place", [], ""),
    "HAS_MODERATOR": ("r_forum", "id", "moderator", [], ""), "HAS_MEMBER": ("r_member", "a", "b", ["d"], ""),
    "HAS_TAG-Forum": ("r_ftag", "a", "b", [], ""), "HAS_TAG-Post": ("r_ptag", "a", "b", [], ""), "HAS_TAG-Comment": ("r_ctag", "a", "b", [], ""),
    "CONTAINER_OF": ("r_post", "forum", "id", [], ""), "HAS_CREATOR-Post": ("r_post", "id", "creator", [], ""),
    "HAS_CREATOR-Comment": ("r_comment", "id", "creator", [], ""),
    "REPLY_OF-Post": ("r_comment", "id", "replyOfPost", [], "replyOfPost <> ''"), "REPLY_OF-Comment": ("r_comment", "id", "replyOfComment", [], "replyOfComment <> ''"),
    "LIKES-Post": ("r_plike", "a", "b", ["d"], ""), "LIKES-Comment": ("r_clike", "a", "b", ["d"], ""),
    "IS_PART_OF": ("r_place", "id", "isPartOf", [], "isPartOf <> ''"), "HAS_TYPE": ("r_tag", "id", "hasType", [], ""),
    "IS_SUBCLASS_OF": ("r_tagclass", "id", "isSubclassOf", [], "isSubclassOf <> ''"),
}


def _batches(cur, size=50_000):
    while rows := cur.fetchmany(size):
        yield from rows


def write_dataset(out: Path, data_dir: Path, params_dir: Path, scale: str, shard_rows: int = 250_000, memory: str = "3GB") -> dict:
    """CSV shards (Neo4j import header files included), manifest.json and params.json in `out`; return the manifest."""
    import duckdb
    sys.path.insert(0, str(Path(__file__).resolve().parent))  # the kit's folder, so that `python -I snb.py` finds dataset.py
    import dataset as ds
    out.mkdir(parents=True, exist_ok=True)
    src = _source(Path(data_dir))
    db = duckdb.connect(str(out / ".adapter.duckdb"))
    db.execute(f"SET memory_limit='{memory}'")
    db.execute(f"SET temp_directory='{out}/.tmp'")
    db.execute("SET preserve_insertion_order = false")
    _views(db, src)
    man = {"dataset": "snb", "scale": scale, "nodes": 0, "seed": 0, "label_counts": {}, "files": {}, "rel_counts": {}, "degree": {},
           "duplicates": {}, "dangling": {}, "source_rows": {},
           "generator_sha256": hashlib.sha256(Path(__file__).read_bytes()).hexdigest(), "sha256": {}}
    for label, cols in NODE_COLS.items():
        db.execute(f"CREATE TABLE k_{label} AS SELECT DISTINCT id FROM ({_node_sql(label)})")
        total, distinct = db.execute(f"SELECT (SELECT count(*) FROM ({_node_sql(label)})), (SELECT count(*) FROM k_{label})").fetchone()
        if total != distinct:
            raise SystemExit(f"{label}: {total - distinct} duplicate ids; the adapter does not guess")
        cur = db.execute(f"SELECT * FROM ({_node_sql(label)}) ORDER BY id::BIGINT")
        pre = PREFIX[label]
        rows = ((pre + r[0], *("" if v is None else v for v in r[1:])) for r in _batches(cur))
        man["files"][label], n = ds._write_sharded(out, label, node_header(label), rows, shard_rows)
        man["label_counts"][label] = n
    man["nodes"] = sum(man["label_counts"].values())
    # a message id must be unique across Post and Comment (the queries rely on it)
    if db.execute("SELECT count(*) FROM k_Post JOIN k_Comment USING (id)").fetchone()[0]:
        raise SystemExit("a Post and a Comment share an id")
    for name, (s_label, d_label, props) in RELS.items():
        view, sc, dc, pcols, flt = REL_SRC[name]
        sel = f"SELECT {sc} AS s, {dc} AS d" + "".join(f", {c}::BIGINT AS p{i}" for i, c in enumerate(pcols)) + f" FROM {view}" + (f" WHERE {flt}" if flt else "")
        total = db.execute(f"SELECT count(*) FROM ({sel})").fetchone()[0]
        ok = f"SELECT * FROM ({sel}) WHERE s IN (SELECT id FROM k_{s_label}) AND d IN (SELECT id FROM k_{d_label})"
        kept = db.execute(f"SELECT count(*) FROM ({ok})").fetchone()[0]
        uniq = (f"SELECT * FROM ({ok}) QUALIFY row_number() OVER (PARTITION BY s, d ORDER BY {', '.join(f'p{i}' for i in range(len(pcols))) or 's'}) = 1")
        cur = db.execute(f"SELECT s, d{''.join(f', p{i}' for i in range(len(pcols)))} FROM ({uniq}) ORDER BY s::BIGINT, d::BIGINT")
        rows = ((key(s_label, r[0]), key(d_label, r[1]), *r[2:]) for r in _batches(cur))
        man["files"]["rel:" + name], n = ds._write_sharded(out, "rel-" + name, rel_header(name), rows, shard_rows)
        man["rel_counts"][name], man["source_rows"][name] = n, total
        man["dangling"][name], man["duplicates"][name] = total - kept, kept - n
    db.close()
    for f in (out / ".adapter.duckdb", out / ".adapter.duckdb.wal"):
        f.unlink(missing_ok=True)
    for names in man["files"].values():
        for name in names:
            man["sha256"][name] = ds._sha(out / name)
    (out / "params.json").write_text(json.dumps(make_params_file(data_dir, params_dir, out), indent=1, sort_keys=True))
    man["sha256"]["params.json"] = ds._sha(out / "params.json")
    (out / "manifest.json").write_text(json.dumps(man, indent=1, sort_keys=True))
    return man


# ---------------------------------------------------------------- parameters
DAY_MS = 86_400_000
SHORT_N = 50


def _param_rows(params_dir: Path, n: int):
    f = next(Path(params_dir).glob(f"**/interactive_{n}_param.txt"))
    with f.open(newline="") as fh:
        return list(csv.DictReader(fh, delimiter="|"))


def make_params_file(data_dir: Path, params_dir: Path, out: Path) -> dict:
    """Per query, a list of parameter dicts. Complex reads: the rows of the LDBC parameter file; short reads: a fixed-hash draw."""
    import duckdb
    P = lambda v: key("Person", v)
    pr = lambda n: _param_rows(params_dir, n)
    out_p = {
        "IC1": [{"p": P(r["personId"]), "first": r["firstName"]} for r in pr(1)],
        "IC2": [{"p": P(r["personId"]), "maxDate": int(r["maxDate"])} for r in pr(2)],
        "IC3": [{"p": P(r["personId"]), "x": r["countryXName"], "y": r["countryYName"], "start": int(r["startDate"]),
                 "end": int(r["startDate"]) + int(r["durationDays"]) * DAY_MS} for r in pr(3)],
        "IC4": [{"p": P(r["personId"]), "start": int(r["startDate"]), "end": int(r["startDate"]) + int(r["durationDays"]) * DAY_MS} for r in pr(4)],
        "IC5": [{"p": P(r["personId"]), "minDate": int(r["minDate"])} for r in pr(5)],
        "IC6": [{"p": P(r["personId"]), "tag": r["tagName"]} for r in pr(6)],
        "IC7": [{"p": P(r["personId"])} for r in pr(7)],
        "IC8": [{"p": P(r["personId"])} for r in pr(8)],
        "IC9": [{"p": P(r["personId"]), "maxDate": int(r["maxDate"])} for r in pr(9)],
        "IC10": [{"p": P(r["personId"]), "month": int(r["month"]), "next": int(r["month"]) % 12 + 1} for r in pr(10)],
        "IC11": [{"p": P(r["personId"]), "country": r["countryName"], "year": int(r["workFromYear"])} for r in pr(11)],
        "IC12": [{"p": P(r["personId"]), "tagClass": r["tagClassName"]} for r in pr(12)],
        "IC13": [{"a": P(r["person1Id"]), "b": P(r["person2Id"])} for r in pr(13)],
    }
    src = _source(Path(data_dir))
    db = duckdb.connect()
    _views(db, src)
    persons = [r[0] for r in db.execute(f"SELECT id FROM r_person ORDER BY hash(id) LIMIT {SHORT_N}").fetchall()]
    msgs = [(r[0], r[1]) for r in db.execute(
        f"SELECT * FROM (SELECT id, 'Post' FROM r_post UNION ALL SELECT id, 'Comment' FROM r_comment) ORDER BY hash(id) LIMIT {SHORT_N}").fetchall()]
    for q in ("IS1", "IS2", "IS3"):
        out_p[q] = [{"p": P(i)} for i in persons]
    for q in ("IS4", "IS5", "IS6", "IS7"):
        out_p[q] = [{"m": key(label, i)} for i, label in msgs]
    db.close()
    return out_p


def load_params(data_dir: Path, reads: int) -> dict:
    allp = json.loads((Path(data_dir) / "params.json").read_text())
    return {q: v[:reads] for q, v in allp.items()}


# ---------------------------------------------------------------- queries
CONTENT = "coalesce(m.content, m.imageFile)"
Q = {
    "IS1": "MATCH (p:Person {entity_id:$p})-[:IS_LOCATED_IN]->(c:Place) RETURN p.firstName AS firstName, p.lastName AS lastName, p.birthday AS birthday, "
           "p.locationIP AS locationIP, p.browserUsed AS browserUsed, c.id AS cityId, p.gender AS gender, p.creationDate AS creationDate",
    "IS2": "MATCH (p:Person {entity_id:$p})<-[:HAS_CREATOR]-(m) WITH m ORDER BY m.creationDate DESC, m.id DESC LIMIT 10 "
           "MATCH (m)-[:REPLY_OF*0..]->(po:Post)-[:HAS_CREATOR]->(a:Person) "
           f"RETURN m.id AS messageId, {CONTENT} AS content, m.creationDate AS creationDate, po.id AS postId, a.id AS authorId, a.firstName AS firstName, "
           "a.lastName AS lastName ORDER BY creationDate DESC, messageId DESC",
    "IS3": "MATCH (p:Person {entity_id:$p})-[r:KNOWS]-(f:Person) RETURN f.id AS personId, f.firstName AS firstName, f.lastName AS lastName, "
           "r.creationDate AS friendshipDate ORDER BY friendshipDate DESC, personId ASC",
    "IS4": f"MATCH (m:Post|Comment {{entity_id:$m}}) RETURN m.creationDate AS creationDate, {CONTENT} AS content",
    "IS5": "MATCH (m:Post|Comment {entity_id:$m})-[:HAS_CREATOR]->(p:Person) RETURN p.id AS personId, p.firstName AS firstName, p.lastName AS lastName",
    "IS6": "MATCH (m:Post|Comment {entity_id:$m})-[:REPLY_OF*0..]->(po:Post)<-[:CONTAINER_OF]-(f:Forum)-[:HAS_MODERATOR]->(mod:Person) "
           "RETURN f.id AS forumId, f.title AS title, mod.id AS moderatorId, mod.firstName AS firstName, mod.lastName AS lastName",
    "IS7": "MATCH (m:Post|Comment {entity_id:$m})<-[:REPLY_OF]-(c:Comment)-[:HAS_CREATOR]->(p:Person) MATCH (m)-[:HAS_CREATOR]->(a:Person) "
           "RETURN c.id AS commentId, c.content AS content, c.creationDate AS creationDate, p.id AS authorId, p.firstName AS firstName, p.lastName AS lastName, "
           "EXISTS { (a)-[:KNOWS]-(p) } AS knows ORDER BY creationDate DESC, authorId ASC, commentId ASC",
    "IC1": "MATCH path = (p:Person {entity_id:$p})-[:KNOWS*1..3]-(f:Person {firstName:$first}) WHERE f <> p "
           "WITH f, min(length(path)) AS distance ORDER BY distance, f.lastName, f.id LIMIT 20 "
           "MATCH (f)-[:IS_LOCATED_IN]->(city:Place) "
           "RETURN f.id AS personId, f.lastName AS lastName, distance, f.birthday AS birthday, f.creationDate AS creationDate, f.gender AS gender, "
           "f.browserUsed AS browserUsed, f.locationIP AS locationIP, f.emails AS emails, f.languages AS languages, city.name AS city, "
           "COLLECT { MATCH (f)-[s:STUDY_AT]->(u:Organisation)-[:IS_LOCATED_IN]->(uc:Place) RETURN [u.name, s.classYear, uc.name] AS x ORDER BY x[0], x[1], x[2] } AS universities, "
           "COLLECT { MATCH (f)-[w:WORK_AT]->(c:Organisation)-[:IS_LOCATED_IN]->(cc:Place) RETURN [c.name, w.workFrom, cc.name] AS x ORDER BY x[0], x[1], x[2] } AS companies "
           "ORDER BY distance, lastName, personId",
    "IC2": "MATCH (:Person {entity_id:$p})-[:KNOWS]-(f:Person)<-[:HAS_CREATOR]-(m) WHERE m.creationDate <= $maxDate "
           f"RETURN f.id AS personId, f.firstName AS firstName, f.lastName AS lastName, m.id AS messageId, {CONTENT} AS content, m.creationDate AS creationDate "
           "ORDER BY creationDate DESC, messageId ASC LIMIT 20",
    "IC3": "MATCH (:Person {entity_id:$p})-[:KNOWS*1..2]-(f:Person) WHERE f.entity_id <> $p WITH DISTINCT f "
           "MATCH (f)-[:IS_LOCATED_IN]->(:Place)-[:IS_PART_OF]->(h:Place) WHERE NOT h.name IN [$x, $y] "
           "MATCH (f)<-[:HAS_CREATOR]-(m)-[:IS_LOCATED_IN]->(c:Place) WHERE m.creationDate >= $start AND m.creationDate < $end AND c.name IN [$x, $y] "
           "WITH f, sum(CASE WHEN c.name = $x THEN 1 ELSE 0 END) AS xCount, sum(CASE WHEN c.name = $y THEN 1 ELSE 0 END) AS yCount WHERE xCount > 0 AND yCount > 0 "
           "RETURN f.id AS personId, f.firstName AS firstName, f.lastName AS lastName, xCount, yCount, xCount + yCount AS count ORDER BY count DESC, personId ASC LIMIT 20",
    "IC4": "MATCH (:Person {entity_id:$p})-[:KNOWS]-(:Person)<-[:HAS_CREATOR]-(po:Post)-[:HAS_TAG]->(t:Tag) "
           "WITH t, sum(CASE WHEN po.creationDate >= $start AND po.creationDate < $end THEN 1 ELSE 0 END) AS postCount, "
           "sum(CASE WHEN po.creationDate < $start THEN 1 ELSE 0 END) AS earlier WHERE postCount > 0 AND earlier = 0 "
           "RETURN t.name AS tagName, postCount ORDER BY postCount DESC, tagName ASC LIMIT 10",
    "IC5": "MATCH (:Person {entity_id:$p})-[:KNOWS*1..2]-(f:Person) WHERE f.entity_id <> $p WITH DISTINCT f "
           "MATCH (f)<-[mem:HAS_MEMBER]-(fo:Forum) WHERE mem.joinDate > $minDate "
           "OPTIONAL MATCH (fo)-[:CONTAINER_OF]->(po:Post)-[:HAS_CREATOR]->(f) "
           "RETURN fo.id AS forumId, fo.title AS title, count(po) AS postCount ORDER BY postCount DESC, forumId ASC LIMIT 20",
    "IC6": "MATCH (:Person {entity_id:$p})-[:KNOWS*1..2]-(f:Person) WHERE f.entity_id <> $p WITH DISTINCT f "
           "MATCH (f)<-[:HAS_CREATOR]-(po:Post)-[:HAS_TAG]->(:Tag {name:$tag}) MATCH (po)-[:HAS_TAG]->(o:Tag) WHERE o.name <> $tag "
           "RETURN o.name AS tagName, count(DISTINCT po) AS postCount ORDER BY postCount DESC, tagName ASC LIMIT 10",
    "IC7": "MATCH (:Person {entity_id:$p})<-[:HAS_CREATOR]-(m)<-[l:LIKES]-(liker:Person) WITH liker, max(l.creationDate) AS t "
           "MATCH (:Person {entity_id:$p})<-[:HAS_CREATOR]-(m)<-[l:LIKES]-(liker) WHERE l.creationDate = t WITH liker, t, min(m.id) AS mid "
           "MATCH (pp:Person {entity_id:$p})<-[:HAS_CREATOR]-(m)<-[l:LIKES]-(liker) WHERE m.id = mid AND l.creationDate = t "
           f"RETURN liker.id AS personId, liker.firstName AS firstName, liker.lastName AS lastName, t AS likeDate, m.id AS messageId, {CONTENT} AS content, "
           "(t - m.creationDate) / 60000 AS latencyMinutes, NOT EXISTS { (liker)-[:KNOWS]-(pp) } AS isNew ORDER BY likeDate DESC, personId ASC LIMIT 20",
    "IC8": "MATCH (:Person {entity_id:$p})<-[:HAS_CREATOR]-(m)<-[:REPLY_OF]-(c:Comment)-[:HAS_CREATOR]->(a:Person) "
           "RETURN a.id AS personId, a.firstName AS firstName, a.lastName AS lastName, c.creationDate AS creationDate, c.id AS commentId, c.content AS content "
           "ORDER BY creationDate DESC, commentId ASC LIMIT 20",
    "IC9": "MATCH (:Person {entity_id:$p})-[:KNOWS*1..2]-(f:Person) WHERE f.entity_id <> $p WITH DISTINCT f "
           "MATCH (f)<-[:HAS_CREATOR]-(m) WHERE m.creationDate < $maxDate "
           f"RETURN f.id AS personId, f.firstName AS firstName, f.lastName AS lastName, m.id AS messageId, {CONTENT} AS content, m.creationDate AS creationDate "
           "ORDER BY creationDate DESC, messageId ASC LIMIT 20",
    "IC10": "MATCH (p:Person {entity_id:$p})-[:KNOWS*2..2]-(f:Person) WHERE f.entity_id <> $p AND NOT EXISTS { (f)-[:KNOWS]-(p) } "
            "AND ((f.birthdayMonth = $month AND f.birthdayDay >= 21) OR (f.birthdayMonth = $next AND f.birthdayDay < 22)) WITH DISTINCT f, p "
            "MATCH (f)-[:IS_LOCATED_IN]->(city:Place) "
            "WITH f, p, city, COUNT { (f)<-[:HAS_CREATOR]-(:Post) } AS total, "
            "COUNT { MATCH (f)<-[:HAS_CREATOR]-(po:Post) WHERE EXISTS { (po)-[:HAS_TAG]->(:Tag)<-[:HAS_INTEREST]-(p) } } AS common "
            "RETURN f.id AS personId, f.firstName AS firstName, f.lastName AS lastName, 2 * common - total AS score, f.gender AS gender, city.name AS city "
            "ORDER BY score DESC, personId ASC LIMIT 10",
    "IC11": "MATCH (:Person {entity_id:$p})-[:KNOWS*1..2]-(f:Person) WHERE f.entity_id <> $p WITH DISTINCT f "
            "MATCH (f)-[w:WORK_AT]->(c:Organisation)-[:IS_LOCATED_IN]->(:Place {name:$country}) WHERE w.workFrom < $year "
            "RETURN f.id AS personId, f.firstName AS firstName, f.lastName AS lastName, c.name AS organisation, w.workFrom AS workFrom "
            "ORDER BY workFrom ASC, personId ASC, organisation DESC LIMIT 10",
    "IC12": "MATCH (:Person {entity_id:$p})-[:KNOWS]-(f:Person)<-[:HAS_CREATOR]-(c:Comment)-[:REPLY_OF]->(:Post)-[:HAS_TAG]->(:Tag)-[:HAS_TYPE]->(:TagClass)"
            "-[:IS_SUBCLASS_OF*0..]->(:TagClass {name:$tagClass}) WITH f, count(DISTINCT c) AS replyCount "
            "RETURN f.id AS personId, f.firstName AS firstName, f.lastName AS lastName, "
            "COLLECT { MATCH (f)<-[:HAS_CREATOR]-(:Comment)-[:REPLY_OF]->(:Post)-[:HAS_TAG]->(t:Tag)-[:HAS_TYPE]->(:TagClass)"
            "-[:IS_SUBCLASS_OF*0..]->(:TagClass {name:$tagClass}) RETURN DISTINCT t.name AS n ORDER BY n } AS tagNames, replyCount "
            "ORDER BY replyCount DESC, personId ASC LIMIT 20",
    "IC13": "MATCH (a:Person {entity_id:$a}), (b:Person {entity_id:$b}) "
            "RETURN CASE WHEN a = b THEN 0 ELSE coalesce(length(shortestPath((a)-[:KNOWS*..64]-(b))), -1) END AS length",
}
MIX = tuple((q, w) for q, w in (("IS1", 10), ("IS2", 15), ("IS3", 10), ("IS4", 10), ("IS5", 10), ("IS6", 10), ("IS7", 10), ("IC2", 10), ("IC8", 10), ("IC13", 5)))
WARM = [f"MATCH (n:{l}) RETURN count(n.id) AS n" for l in LABELS] + [f"MATCH (:{s})-[r:{rel_type(n)}]->(:{d}) RETURN count(r) AS n" for n, (s, d, _) in RELS.items()]
SHORT = [q for q in Q if q.startswith("IS")]

if __name__ == "__main__":
    if len(sys.argv) != 4:
        raise SystemExit(__doc__)
    m = write_dataset(Path(sys.argv[3]), Path(sys.argv[1]), Path(sys.argv[2]), Path(sys.argv[1]).name)
    print(json.dumps({k: m[k] for k in ("nodes", "label_counts", "rel_counts", "duplicates", "dangling")}, indent=1))
