"""Run one read-only Cypher query against the `shop` virtual graph.

    python examples/virtual_graph/query.py
"""
from brainwire import connect

QUERY = """
MATCH (c:Customer)-[o:ORDERED]->(p:Product)
RETURN c.name AS customer, p.title AS product, sum(o.qty) AS units
ORDER BY units DESC, customer
"""

with connect("bolt://127.0.0.1:7687", "shop", auth=None) as graph:
    for row in graph.run_cypher(QUERY):
        print(row)
