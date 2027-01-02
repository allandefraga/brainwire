"""Owned synthetic acceptance for the native full-text index over Bolt."""
import argparse
import json
import os
from pathlib import Path
import socket
import subprocess
import sys
import tempfile
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT))

from neo4j import GraphDatabase
from neo4j.exceptions import Neo4jError

from brainwire import GraphClient
from examples.python.create_service_tokens import create

SYNTAX = "Neo.ClientError.Statement.SyntaxError"
QUERY = "CALL db.index.fulltext.queryNodes($index, $q{opts}) YIELD node, score RETURN node.entity_id AS id, score"


def run(binary):
    with tempfile.TemporaryDirectory(prefix="brainwire-fulltext-") as temporary:
        root = Path(temporary)
        create(root / "auth", "workspace", acl_writer=True)
        policy_path = root / "auth/policy.json"
        policy = json.loads(policy_path.read_text())
        for principal in policy["principals"]:
            if principal["id"] in ("reader", "health"):
                principal["node_visibility"] = {"principals": [principal["id"]]}
        policy_path.write_text(json.dumps(policy))
        credentials = {role: json.loads((root / f"auth/{role}.json").read_text())
                       for role in ("writer", "reader")}
        with socket.socket() as sock:
            sock.bind(("127.0.0.1", 0))
            port = sock.getsockname()[1]
        config = root / "brainwire.toml"
        config.write_text(f'''[server]
listen = "127.0.0.1:{port}"
data_dir = "{root / 'data'}"
default_database = "workspace"
auth_file = "{policy_path}"
[memory]
cache = "64MiB"
memtables = "4MiB"
query = "32MiB"
limit = "2GiB"
''')
        ontology = root / "ontology.json"
        ontology.write_text(json.dumps({"version": "1", "nodes": [
            {"label": "Document", "properties": ["title", "body"]}], "edges": []}))
        env = {k: v for k, v in os.environ.items() if not k.startswith("BRAINWIRE_")}
        subprocess.run([str(binary), "db", "create", "workspace", "--ontology", str(ontology),
                        "--config", str(config)], env=env, check=True, capture_output=True)

        def connect(role):
            auth = credentials[role]
            return GraphDatabase.driver(f"bolt://127.0.0.1:{port}",
                auth=(auth["principal"], auth["credentials"]), connection_timeout=1,
                max_transaction_retry_time=0)

        def fails(session, query, **params):
            try:
                session.run(query, **params).consume()
            except Neo4jError as error:
                return error
            raise AssertionError(f"expected a refusal: {query}")

        with (root / "server.log").open("w") as log:
            process = subprocess.Popen([str(binary), "serve", "--config", str(config)],
                                       env=env, stdout=log, stderr=log)
            try:
                for _ in range(200):
                    if process.poll() is not None:
                        raise RuntimeError("temporary server stopped during startup")
                    try:
                        with socket.create_connection(("127.0.0.1", port), timeout=.1):
                            break
                    except OSError:
                        time.sleep(.025)
                else:
                    raise RuntimeError("temporary server did not start")
                with connect("writer") as driver:
                    graph = GraphClient(driver, "workspace")
                    docs = [("a", "Release blocker", "deploy failed in the pipeline", ["reader"]),
                            ("b", "Deploy notes", "rollback plan for the release", ["writer"]),
                            ("c", "Ação urgente", "falha no deploy de produção", ["reader"])]
                    for identity, title, body, allow in docs:
                        graph.upsert_node_with_acl("Document", identity,
                            {"title": title, "body": body}, {"allow": allow})
                    with driver.session(database="workspace") as session:
                        session.run("CREATE FULLTEXT INDEX doc_text FOR (n:Document) "
                                    "ON EACH [n.title, n.body]").consume()
                        for _ in range(400):
                            row = session.run("SHOW INDEXES YIELD name, state, type "
                                "WHERE name = 'doc_text' RETURN state, type").single()
                            if row["state"] == "fulltext_ready":
                                break
                            assert row["state"] == "populating", row
                            time.sleep(.025)
                        else:
                            raise AssertionError("index did not become ready")
                        assert row["type"] == "FULLTEXT"
                        shown = session.run("SHOW INDEXES YIELD name, labelsOrTypes, properties, "
                            "populationPercent, options, documents, truncatedDocuments "
                            "WHERE name = 'doc_text' RETURN *").single()
                        assert shown["labelsOrTypes"] == ["Document"]
                        assert shown["properties"] == ["title", "body"]
                        assert shown["populationPercent"] == 100.0
                        assert shown["options"] == {"analyzer": "standard-folding", "k1": 1.2, "b": 0.75}
                        assert (shown["documents"], shown["truncatedDocuments"]) == (3, 0)
                        # db.indexes keeps the pre-full-text columns and rows.
                        legacy = session.run("CALL db.indexes()")
                        assert list(legacy.keys()) == ["label", "property", "state", "name", "entityType"]
                        assert "doc_text" not in [r["name"] for r in legacy]
                        analyzers = session.run("CALL db.index.fulltext.listAvailableAnalyzers() "
                            "YIELD analyzer, stopwords RETURN analyzer, stopwords").data()
                        assert analyzers == [{"analyzer": "standard-folding", "stopwords": []},
                            {"analyzer": "standard-no-stop-words", "stopwords": []},
                            {"analyzer": "standard-emoji", "stopwords": []}]
                        admin = session.run(QUERY.format(opts=""), index="doc_text", q="deploy").data()
                        assert {r["id"] for r in admin} == {"a", "b", "c"}
                        assert admin == sorted(admin, key=lambda r: -r["score"])
                        paged = session.run(QUERY.format(opts=", {skip: 1, limit: 1}"),
                                            index="doc_text", q="deploy").data()
                        assert paged == admin[1:2]
                        # Folding: an unaccented query finds accented text.
                        assert [r["id"] for r in session.run(QUERY.format(opts=""),
                            index="doc_text", q="acao").data()] == ["c"]
                        hint = fails(session, "CALL db.index.fulltext.createNodeIndex("
                            "'x', ['Document'], ['title'])")
                        assert "use CREATE FULLTEXT INDEX <name> FOR (n:Label) ON EACH [n.property]" \
                            in hint.message, hint.message
                        syntax = fails(session, QUERY.format(opts=""), index="doc_text", q="d*p")
                        assert syntax.code == SYNTAX, syntax.code
                        assert syntax.message.endswith(
                            "fulltext query syntax not supported: wildcard at offset 1; "
                            'supported: words, "a phrase", prefix*, fuzzy~, +required, -excluded'), syntax.message
                        missing = fails(session, QUERY.format(opts=""), index="nope", q="deploy")
                        assert (hint.code, missing.code) == (SYNTAX, "Neo.ClientError.Statement.SemanticError")
                        assert missing.message.endswith("no full-text index named nope"), missing.message
                        # A new index may still be populating: either answer is valid, a refusal is exact.
                        session.run("CREATE FULLTEXT INDEX doc_body FOR (n:Document) ON EACH [n.body]").consume()
                        try:
                            session.run(QUERY.format(opts=""), index="doc_body", q="deploy").consume()
                        except Neo4jError as error:
                            assert "index doc_body is populating (" in error.message, error.message
                with connect("reader") as reader, reader.session(database="workspace") as session:
                    seen = session.run(QUERY.format(opts=""), index="doc_text", q="deploy").data()
                    assert {r["id"] for r in seen} == {"a", "c"}, seen
                    limited = session.run(QUERY.format(opts=", {limit: 1}"),
                                          index="doc_text", q="deploy").data()
                    assert len(limited) == 1
                    row = session.run("SHOW INDEXES YIELD name, state, documents, truncatedDocuments "
                        "WHERE name = 'doc_text' RETURN state, documents, truncatedDocuments").single()
                    assert row["state"] == "fulltext_ready"
                    assert row["documents"] is None and row["truncatedDocuments"] is None
                    denied = fails(session, "CREATE FULLTEXT INDEX nope FOR (n:Document) ON EACH [n.title]")
                    assert denied.code.startswith("Neo.ClientError.Security"), denied.code
                return {"result": "PASS", "synthetic": True}
            finally:
                process.terminate()
                try:
                    process.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait(timeout=5)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, default=ROOT / "target/debug/brainwire")
    args = parser.parse_args()
    print(json.dumps(run(args.binary.resolve()), indent=2))
