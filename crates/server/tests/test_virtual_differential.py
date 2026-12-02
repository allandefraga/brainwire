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
    def test_normaliser_matches_differential_py(self):
        a, b = node("Customer", "1", name="Ana"), node("Product", "p")
        r = rel("BOUGHT", qty=2, price=1.23456789)
        values = [a, r, 1.1234567891, True, 3, "x", None, [a, 2.5, [1]], {"k": r, "f": 0.1 + 0.2}]
        for value in values:
            self.assertEqual(vd.norm(value), differential.norm(value), value)
        self.assertEqual(vd.norm(b), ("node", ("Product",), "p"))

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

    def test_entity_id_is_canonical(self):
        self.assertEqual(vd.entity_id([7]), "7")
        self.assertEqual(vd.entity_id(["a:b\"é"]), "a:b\"é")
        self.assertEqual(vd.entity_id(["x", 1]), '["x",1]')
        self.assertEqual(vd.entity_id([True]), "true")


if __name__ == "__main__":
    unittest.main()
