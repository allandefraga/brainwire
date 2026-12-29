"""What a request becomes and what is refused before any query runs. The answers themselves are
compared with a brute force on a real server by acceptance.py."""
from contextlib import contextmanager
import copy
import json
from pathlib import Path
import random
import tempfile
import unittest

from brainwire.metrics import MetricError, Metrics
from examples.semantic_metrics.acceptance import CATALOG, EDGES, LABELS, random_request

TYPES = {"amount": "integer", "weight": "float", "status": "string"}
SCHEMA = {"version": 3, "indexesReady": True,
          "nodes": [{"label": label, "properties": ["entity_id", *names],
                     "propertyTypes": {n: TYPES[n] for n in names if n in TYPES}} for label, names in LABELS.items()],
          "relationships": [{"name": kind, "source": s, "target": t, "properties": ["qty", "gift"]}
                            for kind, (s, t) in EDGES.items()]}


class Graph:
    database = "synthetic"

    def __init__(self, rows=(), schema=SCHEMA):
        self.rows, self.queries, self.declared = rows, [], schema

    def schema(self):
        return self.declared

    @contextmanager
    def stream_cypher(self, query, parameters=None, *, fetch_size):
        self.queries.append((query, parameters))
        yield iter([row for row in self.rows if row.get("grouped") != 2 or "RETURN 2" in query])


class MetricTests(unittest.TestCase):
    def setUp(self):
        self.layer = Metrics(CATALOG)

    def test_the_query_counts_each_entity_once_in_a_group_and_once_in_the_total(self):
        query, parameters, _ = self.layer.compile(SCHEMA, ["revenue"], group_by=["category"], limit=5)
        self.assertEqual(query, """\
MATCH (n:`Order`)
OPTIONAL MATCH (n)-[:`CONTAINS`]->(w0:`Product`)
WITH n.entity_id AS id, w0.`category` AS g0, n.`amount` AS v0, count(*) AS seen
RETURN 1 AS grouped, g0 AS g0, sum(v0) AS m0, null AS o0
ORDER BY g0 IS NULL, g0
LIMIT $p0
UNION ALL
MATCH (n:`Order`)
OPTIONAL MATCH (n)-[:`CONTAINS`]->(w0:`Product`)
WITH n.entity_id AS id, n.`amount` AS v0, count(DISTINCT w0.`category`) + max(CASE WHEN w0.`category` IS NULL \
THEN 1 ELSE 0 END) AS c0
RETURN 0 AS grouped, null AS g0, sum(v0) AS m0, max(c0) AS o0""")
        self.assertEqual(parameters, {"p0": 6})

    def test_paths_that_start_alike_share_their_records(self):
        query, _, _ = self.layer.compile(SCHEMA, ["orders"], group_by=["brand", "country"],
                                         filters=[{"dimension": "category", "value": "toy"}])
        groups = query.split("UNION ALL")[0]
        self.assertEqual(groups.count("`CONTAINS`"), 1)
        self.assertIn("(n:`Order`)-[:`CONTAINS`]->(w0:`Product`) WHERE w0.`category` = $p0", groups)
        self.assertIn("OPTIONAL MATCH (w0)-[:`SUPPLIED_BY`]->(w1:`Supplier`)", groups)

    def test_no_request_writes_a_value_into_the_query(self):
        r = random.Random(5)
        for _ in range(300):
            request = random_request(r)
            query, parameters, _ = self.layer.compile(SCHEMA, **request)
            for item in request["filters"]:
                if isinstance(item["value"], str):
                    self.assertNotIn(f"'{item['value']}'", query)
                    self.assertIn(item["value"], parameters.values())

    def test_a_path_that_repeats_is_not_trusted_twice(self):
        def answer(walked):
            row = lambda **found: {"grouped": 0, "g0": None, "m0": None, "o0": None, **found}
            return [row(grouped=1, g0="north", m0=5), row(m0=5, o0=walked), row(grouped=2, o0=2)]

        graph = Graph(answer(2))
        got = self.layer.query(graph, ["revenue"], group_by=["region"])
        self.assertEqual((got["total"], got["groups_add_up"], len(graph.queries)), ({"revenue": 5}, {"revenue": True}, 1))
        self.assertNotIn("AS seen", graph.queries[0][0])
        graph = Graph(answer(3))
        for asked in (2, 3):
            self.layer.query(graph, ["revenue"], group_by=["region"])
            self.assertEqual(len(graph.queries), asked)
            self.assertIn("AS seen", graph.queries[-1][0])

    def refused(self, message, call, *args, **kwargs):
        with self.assertRaisesRegex(MetricError, message):
            call(*args, **kwargs)

    def test_requests_that_do_not_fit_are_refused_without_a_query(self):
        graph = Graph()
        for message, metrics, request in (
                ("unknown metric", ["x`) DELETE n //"], {}),
                ("name at least one", [], {}),
                ("named twice", ["orders", "orders"], {}),
                ("unknown dimension", ["orders"], {"group_by": ["status`"]}),
                ("add a grain", ["orders"], {"group_by": ["placed_at"]}),
                ("grain must be one of", ["orders"], {"group_by": ["placed_at:decade"]}),
                ("takes a grain", ["orders"], {"group_by": ["status:day"]}),
                ("does not apply to entity customer", ["orders", "customers"], {"group_by": ["status"]}),
                ("no time dimension", ["customers"], {"time_range": {"from": "2026-01-01"}}),
                ("must be a date", ["orders"], {"time_range": {"from": "2026-13-01"}}),
                ("must be a date", ["orders"], {"filters": [{"dimension": "placed_at", "op": "<", "value": "May"}]}),
                ("holds string values", ["orders"], {"filters": [{"dimension": "status", "value": 1}]}),
                ("use is_null", ["orders"], {"filters": [{"dimension": "status", "value": None}]}),
                ("op must be", ["orders"], {"filters": [{"dimension": "status", "op": "OR", "value": "a"}]}),
                ("limit", ["orders"], {"limit": 0}),
                ("order_by", ["orders"], {"order_by": "-revenue"})):
            with self.subTest(message=message, request=request):
                self.refused(message, self.layer.query, graph, metrics, **request)
        self.assertEqual(graph.queries, [])

    def test_a_catalog_that_does_not_fit_the_schema_is_refused(self):
        def without(kind, name):
            schema = copy.deepcopy(SCHEMA)
            schema[kind] = [item for item in schema[kind] if name not in item.values()]
            return schema

        self.refused("label Order is not", self.layer.compile, without("nodes", "Order"), ["orders"])
        self.refused(r"\(Order\)-\[CONTAINS\]->\(Product\) is not", self.layer.compile,
                     without("relationships", "CONTAINS"), ["orders"], group_by=["brand"])
        catalog = copy.deepcopy(CATALOG)
        catalog["metrics"]["revenue"]["property"] = "status"
        self.refused("needs numbers", Metrics(catalog).compile, SCHEMA, ["revenue"])

    def test_a_property_nobody_declared_or_holds_is_reported(self):
        schema = copy.deepcopy(SCHEMA)
        schema["nodes"][0] = {"label": "Order", "properties": ["entity_id"]}
        graph = Graph(schema=schema)
        got = self.layer.query(graph, ["revenue"])
        self.assertIn("No Order that you can read has the property amount", got["notes"][0])
        schema["nodes"][0]["virtual"] = True
        self.refused("Order has no property amount", self.layer.query, graph, ["revenue"])

    def test_bad_catalogs(self):
        def changed(path, value):
            catalog = copy.deepcopy(CATALOG)
            place = catalog
            for key in path[:-1]:
                place = place[key]
            place[path[-1]] = value
            return catalog

        order = ("entities", "order", "dimensions")
        for message, path, value in (
                ("version", ("version",), 1),
                ("identifiers", ("entities", "order", "label"), "Order) DETACH DELETE (n"),
                ("directed steps", (*order, "bad"), {"property": "x", "via": "-[:A]-(:B)"}),
                ("directed steps", (*order, "bad"), {"property": "x", "via": "-[:A]->(:B) DELETE n"}),
                ("reserved", (*order, "time"), {"property": "x"}),
                ("type can only", (*order, "bad"), {"property": "x", "type": "number"}),
                ("from is source or target", (*order, "bad"), {"property": "x", "from": "source"}),
                ("unknown entity", ("metrics", "bad"), {"entity": "nope", "aggregation": "count"}),
                ("aggregation must", ("metrics", "bad"), {"entity": "order", "aggregation": "median", "property": "x"}),
                ("takes no property", ("metrics", "bad"), {"entity": "order", "aggregation": "count", "property": "x"}),
                ("not a ratio", ("metrics", "bad"), {"numerator": "paid_share", "denominator": "orders"}),
                ("unknown dimension", ("metrics", "orders", "filters"), [{"dimension": "nope", "value": 1}]),
                ("same name", ("metrics", "status"), {"entity": "order", "aggregation": "count"}),
                ("unknown fields", ("metrics", "orders", "sql"), "1")):
            with self.subTest(message=message):
                self.refused(message, Metrics, changed(path, value))

    def test_files(self):
        example = Metrics.read(Path(__file__).with_name("catalog.json"))
        self.assertEqual([m["name"] for m in example.describe()], ["customers", "units", "units_per_customer"])
        self.assertEqual([d["name"] for d in example.describe()[2]["dimensions"]], ["region", "product"])
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "metrics.json"
            for text in ('{"version": 2, "version": 2}', "{", json.dumps(CATALOG) + " " * (1 << 20)):
                path.write_text(text)
                self.refused("metrics catalog", Metrics.read, path)

    def test_a_group_that_is_no_date_is_an_error(self):
        row = {"grouped": 1, "g0": "?", "m0": 1, "o0": None}
        self.refused("not ISO 8601", self.layer.query, Graph([row]), ["orders"], group_by=["time:month"])


if __name__ == "__main__":
    unittest.main()
