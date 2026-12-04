"""Unit tests for the virtual differential harness: its normaliser and its oracle loader."""
from pathlib import Path
import sys
import unittest

from neo4j.graph import Graph, Node

sys.path.insert(0, str(Path(__file__).resolve().parent))
import differential  # noqa: E402
import virtual_differential as vd  # noqa: E402

G = Graph()


def node(label, entity_id, **props):
    return Node(G, f"n{entity_id}", 1, [label], dict(props, entity_id=entity_id))


def rel(kind, **props):
    return G.relationship_type(kind)(G, "r1", 2, props)


class Normaliser(unittest.TestCase):
    def test_normaliser_matches_differential_py_except_node_properties(self):
        a, b = node("Customer", "1", name="Ana"), node("Product", "p")
        r = rel("BOUGHT", qty=2, price=1.23456789)
        values = [r, 1.1234567891, True, 3, "x", None, [2.5, [1]], {"k": r, "f": 0.1 + 0.2}]
        for value in values:
            self.assertEqual(vd.norm(value), differential.norm(value), value)
        self.assertEqual(vd.norm(b), ("node", ("Product",), "p", (("entity_id", "p"),)))
        self.assertEqual(vd.norm(a)[:3], differential.norm(a))
        # A property that differs is a difference.
        self.assertNotEqual(vd.norm(a), vd.norm(node("Customer", "1", name="Bo")))
        self.assertNotEqual(vd.norm(a), vd.norm(node("Customer", "1", name="Ana", city="Rio")))

    def test_oracle_drops_edge_key_only_when_asked(self):
        r = rel("BOUGHT", edge_key="9", qty=2)
        self.assertEqual(vd.norm(r), ("rel", "BOUGHT", (("edge_key", "9"), ("qty", ("int", 2)))))
        self.assertEqual(vd.norm(r, drop_rel_props=("edge_key",)), ("rel", "BOUGHT", (("qty", ("int", 2)),)))
        self.assertEqual(vd.norm([r], drop_rel_props=("edge_key",)), ("list", (("rel", "BOUGHT", (("qty", ("int", 2)),)),)))


class Loader(unittest.TestCase):
    def setUp(self):
        self.data = vd.dataset()
        self.statements = vd.oracle_statements(self.data)

    def find(self, needle):
        return [(q, rows) for q, rows in self.statements if needle in q]

    def test_loader_keys_edges_by_edge_key(self):
        (query, rows), = self.find("[e:BOUGHT")
        self.assertIn("edge_key: r.edge_key", query)
        lines = self.data["order_lines"]
        self.assertEqual({r["edge_key"] for r in rows}, {str(r["line_id"]) for r in rows})
        self.assertTrue(all("line_id" in r for r in rows))  # key columns are properties
        self.assertTrue(all(isinstance(r["edge_key"], str) for r in rows))
        keys = [r["edge_key"] for r in rows]
        self.assertEqual(len(keys), len(set(keys)))
        # Dangling and NULL endpoints are skipped, repeated pairs are kept.
        self.assertLess(len(rows), len(lines))
        pairs = [(r["s"], r["t"]) for r in rows]
        self.assertLess(len(set(pairs)), len(pairs))
        # The composite-key edge carries its compact JSON key text.
        (_, visits), = self.find("[e:VISITED")
        self.assertTrue(all(r["edge_key"].startswith("[") for r in visits))

    def test_null_allow_gets_no_acl_stamp(self):
        (_, acls), = self.find("db.setNodeAcls")
        stamped = {(a["label"], a["entityId"]) for a in acls}
        for row in self.data["customers"]:
            expected = row["acl_allow"] is not None
            self.assertEqual(("Customer", str(row["customer_id"])) in stamped, expected, row)

    def test_ungoverned_oracle_and_mapping_carry_no_acl(self):
        self.assertFalse([q for q, _ in vd.oracle_statements(self.data, governed=False) if "setNodeAcls" in q])
        mapping = vd.mapping_json("/x.duckdb", governed=False)
        self.assertFalse(mapping["governed"])
        self.assertTrue(all("acl" not in n for n in mapping["nodes"]))
        self.assertTrue(all("acl" in n for n in vd.mapping_json("/x.duckdb")["nodes"]))

    def test_dropped_queries_come_from_differential_py(self):
        known = {q for _, q, _ in differential.QUERIES}
        for query, reason in vd.DROPPED:
            self.assertIn(query, known)
            self.assertTrue(reason)

    def test_entity_id_is_canonical(self):
        self.assertEqual(vd.entity_id([7]), "7")
        self.assertEqual(vd.entity_id(["a:b\"é"]), "a:b\"é")
        self.assertEqual(vd.entity_id(["x", 1]), '["x",1]')
        self.assertEqual(vd.entity_id([True]), "true")


class PerTypeFixture(unittest.TestCase):
    def setUp(self):
        self.data = vd.pertype_dataset()
        self.statements = vd.oracle_statements(self.data, fx=vd.PERTYPE)

    def test_layout_is_one_table_per_type(self):
        self.assertEqual(set(self.data), {n["table"] for n in vd.NODES2} | {e["table"] for e in vd.EDGES2})
        for e in vd.EDGES2:
            self.assertEqual(e["table"], f"e_{e['type']}__{e['source']['label']}__{e['target']['label']}")
        self.assertEqual(len({e["type"] for e in vd.EDGES2}), len(vd.EDGES2))
        self.assertTrue(all(isinstance(r["entity_id"], str) for r in self.data["n_Person"]))

    def test_oracle_uses_the_fixture_acl_columns_and_identity(self):
        (_, acls), = [(q, r) for q, r in self.statements if "setNodeAcls" in q]
        self.assertTrue(acls)
        self.assertEqual(vd.mapping_json("/x", fx=vd.PERTYPE)["nodes"][0]["acl"], {"allow": "visible_to", "deny": "hidden_from"})
        self.assertNotIn("entity_id", vd.exposed(vd.NODES2[0]))
        ontology = vd.oracle_ontology(vd.PERTYPE)
        self.assertEqual({n["label"] for n in ontology["nodes"]}, {"Person", "Team", "Event", "Document"})

    def test_data_has_the_shapes_the_corpus_needs(self):
        reports = self.data["e_REPORTS_TO__Person__Person"]
        self.assertTrue(any(r["from_id"] == r["to_id"] for r in reports))  # a self-loop
        pairs = {(r["from_id"], r["to_id"]) for r in reports}
        self.assertTrue(any((b, a) in pairs and a != b for a, b in pairs))  # a mutual pair
        self.assertLess(len(pairs), len(reports))  # parallel edges
        self.assertTrue(any(r["from_id"] is None for r in self.data["e_AUTHORED__Person__Document"]))
        ids = [{r["entity_id"] for r in self.data[n["table"]]} for n in vd.NODES2]
        shared = {i for a in range(len(ids)) for b in range(a) for i in ids[a] & ids[b]}
        self.assertTrue(shared)  # one entity id under two labels
        self.assertTrue(any(r["from_id"] == r["to_id"] for r in self.data["e_MEMBER_OF__Person__Team"]))


class Judging(unittest.TestCase):
    err = ("error", "Neo.ClientError.Statement.SyntaxError", "typo")

    def test_both_error_fails_unless_whitelisted(self):
        entry = (False, "MATCH (c:Customer) RETURN c.nam", {})
        self.assertIsNotNone(vd.judge(entry, self.err, self.err))
        self.assertIsNotNone(vd.judge(entry, [], self.err))
        listed = entry + ("Neo.ClientError.Statement.SyntaxError",)
        self.assertIsNone(vd.judge(listed, self.err, self.err))
        self.assertIsNotNone(vd.judge(listed, [], []))  # expected to fail but both succeeded
        self.assertIsNotNone(vd.judge(listed, self.err, ("error", "Other", "x")))
        self.assertIsNone(vd.judge((False, "q", {}), [(1,), (2,)], [(2,), (1,)]))
        self.assertIsNotNone(vd.judge((True, "q", {}), [(1,), (2,)], [(2,), (1,)]))

    def test_execute_does_not_swallow_driver_errors(self):
        class Dead:
            def run(self, *a, **k):
                raise ConnectionResetError("server gone")
        with self.assertRaises(ConnectionResetError):
            vd.execute(Dead(), "RETURN 1", {}, None, ())

    def test_canaries_fail_on_a_vacuous_fixture(self):
        good = dict(canary={"unrestricted": 40, "restricted": 15, "nothing": 0}, empty={"unrestricted": 1},
                    acl=(40, 40), customers=40)
        self.assertEqual(vd.canary_failures(**good), [])
        for patch in (dict(canary={"unrestricted": 40, "restricted": 40, "nothing": 0}),  # ACLs never bite
                      dict(canary={"unrestricted": 40, "restricted": 15, "nothing": 15}),
                      dict(acl=(40, 0)), dict(acl=(0, 0)), dict(empty={"unrestricted": 30})):
            self.assertTrue(vd.canary_failures(**dict(good, **patch)), patch)

    def test_ungoverned_canaries_require_restricted_readers_to_see_nothing(self):
        good = dict(canary={"unrestricted": 40, "restricted": 0, "nothing": 0}, empty={"unrestricted": 1}, customers=40)
        self.assertEqual(vd.open_canary_failures(**good), [])
        for patch in (dict(canary={"unrestricted": 40, "restricted": 40, "nothing": 0}),
                      dict(canary={"unrestricted": 40, "restricted": 0, "nothing": 3}),
                      dict(canary={"unrestricted": 0, "restricted": 0, "nothing": 0}),
                      dict(empty={"unrestricted": 30})):
            self.assertTrue(vd.open_canary_failures(**dict(good, **patch)), patch)


class Discovery(unittest.TestCase):
    def test_scrub_removes_only_the_declared_stored_differences(self):
        node = ("map", (("label", "A"), ("properties", ("list", ("b", "entity_id", "a")))))
        rel = ("map", (("mergeKeyFields", ("list", ("edge_key",))), ("properties", ("list", ("edge_key", "q"))),
                       ("propertyTypes", ("map", (("edge_key", "string"), ("q", "integer"))))))
        stored = vd.scrub_rows([(("list", (node, rel)),), ("edge_key",), ("q",)], True)
        virtual = vd.scrub_rows([(("list", (node, ("map", (("properties", ("list", ("q",))),
                                                            ("propertyTypes", ("map", (("q", "integer"),))))))),),
                                 ("q",)], False)
        self.assertEqual(stored, virtual)
        self.assertEqual(stored[0][0][1][0], ("map", (("label", "A"), ("properties", ("list", ("a", "b", "entity_id"))))))

    def test_scrub_keeps_real_differences(self):
        a = [(("map", (("properties", ("list", ("q",))),)),)]
        b = [(("map", (("properties", ("list", ("q", "extra"))),)),)]
        self.assertNotEqual(vd.scrub_rows(a, False), vd.scrub_rows(b, True))
        self.assertNotEqual(vd.scrub_rows([("edge_key",)], False), [])

    def test_judging(self):
        err = ("error", "C", "m")
        self.assertIsNone(vd.judge_discovery(None, [("x",)], [("x",)]))
        self.assertIsNotNone(vd.judge_discovery(None, [("x",)], [("y",)]))
        self.assertIsNotNone(vd.judge_discovery(None, err, err))
        self.assertIsNone(vd.judge_discovery("C", err, err))
        self.assertIsNotNone(vd.judge_discovery("C", [], err))

    def test_property_types_follow_the_source_types(self):
        self.assertEqual([vd.scalar_type(t) for t in ("BIGINT", "DOUBLE", "VARCHAR", "TIMESTAMP WITH TIME ZONE", "BOOLEAN", "VARCHAR[]")],
                         ["integer", "float", "string", "string", "boolean", None])
        types = {"customers": {"customer_id": "integer", "name": "string", "acl_allow": None}}
        self.assertEqual(vd.typed(vd.NODES[0], types)["customer_id"], "integer")
        self.assertNotIn("acl_allow", vd.typed(vd.NODES[0], types))


class Arguments(unittest.TestCase):
    def test_bolt_loader_is_the_default_oracle(self):
        self.assertEqual(vd.parse_args(["--binary", "b"]).oracle, "bolt")
        self.assertFalse(vd.parse_args(["--binary", "b"]).cache)
        self.assertTrue(vd.parse_args(["--binary", "b", "--cache"]).cache)
        self.assertTrue(vd.mapping_json("/x.duckdb", cache=True)["cache"])
        self.assertNotIn("cache", vd.mapping_json("/x.duckdb"))
        self.assertEqual(vd.parse_args(["--binary", "b", "--oracle", "materialize"]).oracle, "materialize")
        with self.assertRaises(SystemExit):
            vd.parse_args(["--binary", "b", "--oracle", "nope"])

    def test_every_fixture_has_a_change_cycle_that_deletes_a_node(self):
        for fx in vd.FIXTURES:
            self.assertTrue(any(stmt.startswith("DELETE") for _, stmt in fx.changes), fx.name)
            self.assertIn(fx.deleted_edge, [e["type"] for e in fx.edges], fx.name)

    def test_canary_skips_the_acl_count_when_materialized(self):
        canary = {"unrestricted": 10, "restricted": 4, "nothing": 0}
        self.assertEqual(vd.canary_failures(canary, {}, None, 10), [])
        self.assertTrue(vd.canary_failures(canary, {}, (5, 3), 10))


if __name__ == "__main__":
    unittest.main()
