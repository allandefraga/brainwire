"""Forty business questions: the join query people write first, against named metrics. And latency.

    python -m benchmarks.semantic_metrics.run questions --image brainwire:local
    python -m benchmarks.semantic_metrics.run latency --image brainwire:local

The company is invented and seeded, so the right answers are computed in Python from the rows that
were loaded. The written queries are what a competent person would try first: they count with
DISTINCT where they see that a join repeats records. `questions` prints every one of them.
"""
import argparse
from collections import defaultdict
from datetime import date, timedelta
import json
import math
from pathlib import Path
import random
import statistics
import time

from brainwire.client import GraphClient
from brainwire.metrics import Metrics
from examples.semantic_metrics.acceptance import server

CATALOG = Path(__file__).with_name("catalog.json")
TYPES = {"PLACED_BY": ("Order", "Customer"), "CONTAINS": ("Order", "Product"), "USED": ("Order", "Campaign"),
         "SUPPLIED_BY": ("Product", "Supplier"), "MANAGED_BY": ("Customer", "Employee"),
         "OPENED_BY": ("Ticket", "Customer"), "ABOUT": ("Ticket", "Product")}


def company(orders, seed=7):
    """About 1.7 nodes for each order. Facts per type: {type: [(source, target, properties)]}."""
    r = random.Random(seed)
    start = date(2025, 1, 1)
    day = lambda: (start + timedelta(days=r.randrange(720))).isoformat()
    n = {"Customer": orders // 5, "Product": max(orders // 50, 20), "Supplier": max(orders // 1000, 8),
         "Employee": max(orders // 500, 9), "Campaign": max(orders // 1000, 8), "Ticket": orders // 2}
    pick = lambda label: f"{label[0:2].lower()}{r.randrange(n[label])}"
    ids = lambda label: [f"{label[0:2].lower()}{i}" for i in range(n[label])]
    nodes = {
        "Customer": {i: {"region": r.choice(["north", "south", "east", "west"]), "credit": r.randrange(1, 50) * 100,
                         "segment": r.choice(["small", "medium", "large"])} for i in ids("Customer")},
        "Product": {i: {"category": r.choice(["tools", "toys", "food", "books", "garden"])} for i in ids("Product")},
        "Supplier": {i: {"country": r.choice(["Brazil", "Chile", "Peru"])} for i in ids("Supplier")},
        "Employee": {i: {"team": r.choice(["red", "blue", "green"])} for i in ids("Employee")},
        "Campaign": {i: {"channel": r.choice(["mail", "social", "search"])} for i in ids("Campaign")},
        "Order": {f"or{i}": {"amount": r.randrange(10, 1000), "status": r.choice(["paid", "paid", "paid", "late", "open"]),
                             "placed_at": day()} for i in range(orders)},
        "Ticket": {i: {"hours": r.randrange(1, 40), "severity": r.choice(["low", "high"]), "opened_at": day()}
                   for i in ids("Ticket")},
    }
    several = lambda label, most: r.sample(range(n[label]), min(r.choice(most), n[label]))
    edges = {
        "PLACED_BY": [(o, pick("Customer"), {}) for o in nodes["Order"]],
        "CONTAINS": [(o, f"pr{p}", {"qty": r.randrange(1, 6)}) for o in nodes["Order"] for p in several("Product", [1, 1, 2, 3, 4])],
        "USED": [(o, f"ca{c}", {}) for o in nodes["Order"] for c in several("Campaign", [0, 0, 1, 2])],
        "SUPPLIED_BY": [(p, f"su{s}", {}) for p in nodes["Product"] for s in several("Supplier", [1, 1, 2])],
        # Some accounts are shared by two people.
        "MANAGED_BY": [(c, f"em{e}", {}) for c in nodes["Customer"] for e in several("Employee", [1, 1, 1, 2])],
        "OPENED_BY": [(t, pick("Customer"), {}) for t in nodes["Ticket"]],
        "ABOUT": [(t, f"pr{p}", {}) for t in nodes["Ticket"] for p in several("Product", [1, 1, 2])],
    }
    return nodes, edges


def load(driver, database, data):
    nodes, edges = data
    with driver.session(database="default") as session:
        session.run(f"CREATE DATABASE {database}").consume()
    with driver.session(database=database) as session:
        call = lambda query, **values: session.run(query, **values).consume()
        for label in nodes:
            call(f"CALL db.createLabel('{label}')")
        for kind, (source, target) in TYPES.items():
            call(f"CALL db.createRelationshipType('{kind}', '{source}', '{target}')")
        bulk = session.run("CALL db.bulk.begin($l, $t) YIELD session", l=list(nodes), t=list(TYPES)).single()["session"]
        for label, rows in nodes.items():
            rows = [{"key": key, "props": p} for key, p in rows.items()]
            for i in range(0, len(rows), 5000):
                call("CALL db.bulk.nodes($s, $l, $r) YIELD accepted", s=bulk, l=label, r=rows[i:i + 5000])
        for kind, rows in edges.items():
            rows = [{"src": s, "dst": t, "props": p} for s, t, p in rows]
            for i in range(0, len(rows), 5000):
                call("CALL db.bulk.edges($s, $t, $a, $b, $r) YIELD accepted", s=bulk, t=kind, a=TYPES[kind][0],
                     b=TYPES[kind][1], r=rows[i:i + 5000])
        call("CALL db.bulk.publish($s) YIELD nodes", s=bulk)


class Truth:
    """Answers from the loaded rows: each record is counted once in every group it belongs to."""

    def __init__(self, data):
        self.nodes, self.edges = data
        self.out, self.into = defaultdict(list), defaultdict(list)
        for kind, rows in self.edges.items():
            for source, target, _ in rows:
                self.out[kind, source].append(target)
                self.into[kind, target].append(source)
        self.lines = {i: {"order": s, "product": t, **p} for i, (s, t, p) in enumerate(self.edges["CONTAINS"])}
        self.of = lambda label, key, name: self.nodes[label][key][name]

    def customer(self, record):
        return self.out["OPENED_BY" if record.startswith("ti") else "PLACED_BY", record][0]

    def region(self, record):
        return {self.of("Customer", self.customer(record), "region")}

    def segment(self, record):
        return {self.of("Customer", self.customer(record), "segment")}

    def team(self, record):
        customer = record if record.startswith("cu") else self.customer(record)
        return {self.of("Employee", e, "team") for e in self.out["MANAGED_BY", customer]}

    def category(self, record):
        kind = "ABOUT" if record.startswith("ti") else "CONTAINS"
        return {self.of("Product", p, "category") for p in self.out[kind, record]}

    def bought(self, customer):
        return {c for o in self.into["PLACED_BY", customer] for c in self.category(o)}

    def country(self, order):
        return {self.of("Supplier", s, "country") for p in self.out["CONTAINS", order] for s in self.out["SUPPLIED_BY", p]}

    def channel(self, order):
        return {self.of("Campaign", c, "channel") for c in self.out["USED", order]}

    def ask(self, label, value, groups=lambda key: {()}, keep=lambda key, p: True):
        """{group: value(records of the group)}; records without a group are under None."""
        found = defaultdict(list)
        for key, p in (self.lines if label == "line" else self.nodes[label]).items():
            if keep(key, p):
                for group in groups(key) or {None}:
                    found[group].append(p)
        return {group: value(rows) for group, rows in found.items()}


def total(name):
    return lambda rows: sum(p[name] for p in rows)


def average(name):
    return lambda rows: sum(p[name] for p in rows) / len(rows)


def questions(t):
    """(question, the query someone writes first, request, right answer)."""
    late = lambda rows: sum(p["status"] == "late" for p in rows) / len(rows)
    per = lambda a, b: {k: a.get(k, 0) / b[k] for k in b if b[k]}
    order = lambda key: t.of("Order", key, "placed_at")
    line = lambda function: lambda key: function(t.lines[key]["order"])
    has = lambda function, wanted: lambda key, p: wanted in function(key)
    q = lambda metric, **request: {"metrics": [metric], **request}
    where = lambda dimension, value: {"filters": [{"dimension": dimension, "value": value}]}
    year = {"time_range": {"from": "2026-01-01", "to": "2027-01-01"}}
    in_year = lambda key, p: p["placed_at"][:4] == "2026"
    return [
        # No path, or a path to one record: nothing repeats.
        ("How many orders are there?", "MATCH (o:Order) RETURN count(o) AS value", q("orders"), t.ask("Order", len)),
        ("What is the total value of all orders?", "MATCH (o:Order) RETURN sum(o.amount) AS value", q("revenue"), t.ask("Order", total("amount"))),
        ("Total order value in 2026?", "MATCH (o:Order) WHERE o.placed_at >= '2026-01-01' AND o.placed_at < '2027-01-01' RETURN sum(o.amount) AS value",
         q("revenue", **year), t.ask("Order", total("amount"), keep=in_year)),
        ("Orders by status?", "MATCH (o:Order) RETURN o.status AS g, count(o) AS value", q("orders", group_by=["status"]),
         t.ask("Order", len, lambda k: {t.of("Order", k, "status")})),
        ("Order value by month?", "MATCH (o:Order) RETURN left(o.placed_at, 7) AS g, sum(o.amount) AS value", q("revenue", group_by=["time:month"]),
         t.ask("Order", total("amount"), lambda k: {order(k)[:7]})),
        ("Order value by region of the customer?", "MATCH (o:Order)-[:PLACED_BY]->(c:Customer) RETURN c.region AS g, sum(o.amount) AS value",
         q("revenue", group_by=["region"]), t.ask("Order", total("amount"), t.region)),
        ("Average order value by customer segment?", "MATCH (o:Order)-[:PLACED_BY]->(c:Customer) RETURN c.segment AS g, avg(o.amount) AS value",
         q("average_order", group_by=["segment"]), t.ask("Order", average("amount"), t.segment)),
        ("Share of late orders by region?", "MATCH (o:Order)-[:PLACED_BY]->(c:Customer) RETURN c.region AS g, toFloat(sum(CASE WHEN o.status = 'late' THEN 1 ELSE 0 END)) / count(o) AS value",
         q("late_share", group_by=["region"]), t.ask("Order", late, t.region)),
        ("Units sold by product category?", "MATCH (o:Order)-[l:CONTAINS]->(p:Product) RETURN p.category AS g, sum(l.qty) AS value",
         q("units", group_by=["category"]), t.ask("line", total("qty"), lambda k: {t.of("Product", t.lines[k]["product"], "category")})),
        ("Units sold by region?", "MATCH (c:Customer)<-[:PLACED_BY]-(o:Order)-[l:CONTAINS]->(:Product) RETURN c.region AS g, sum(l.qty) AS value",
         q("units", group_by=["region"]), t.ask("line", total("qty"), line(t.region))),
        ("Tickets by severity?", "MATCH (t:Ticket) RETURN t.severity AS g, count(t) AS value", q("tickets", group_by=["severity"]),
         t.ask("Ticket", len, lambda k: {t.of("Ticket", k, "severity")})),
        ("Support hours by customer region?", "MATCH (t:Ticket)-[:OPENED_BY]->(c:Customer) RETURN c.region AS g, sum(t.hours) AS value",
         q("hours", group_by=["region"]), t.ask("Ticket", total("hours"), t.region)),
        ("Customers by segment?", "MATCH (c:Customer) RETURN c.segment AS g, count(c) AS value", q("customers", group_by=["segment"]),
         t.ask("Customer", len, lambda k: {t.of("Customer", k, "segment")})),
        # A count over a path to many, where DISTINCT comes to mind.
        ("How many orders include each product category?", "MATCH (o:Order)-[:CONTAINS]->(p:Product) RETURN p.category AS g, count(DISTINCT o) AS value",
         q("orders", group_by=["category"]), t.ask("Order", len, t.category)),
        ("How many customers bought each category?", "MATCH (c:Customer)<-[:PLACED_BY]-(:Order)-[:CONTAINS]->(p:Product) RETURN p.category AS g, count(DISTINCT c) AS value",
         q("customers", group_by=["category"]), t.ask("Customer", len, t.bought)),
        ("How many tickets mention each category?", "MATCH (t:Ticket)-[:ABOUT]->(p:Product) RETURN p.category AS g, count(DISTINCT t) AS value",
         q("tickets", group_by=["category"]), t.ask("Ticket", len, t.category)),
        ("How many orders used each campaign channel?", "MATCH (o:Order)-[:USED]->(c:Campaign) RETURN c.channel AS g, count(DISTINCT o) AS value",
         q("orders", group_by=["channel"]), t.ask("Order", len, t.channel)),
        ("How many customers does each team look after?", "MATCH (c:Customer)-[:MANAGED_BY]->(e:Employee) RETURN e.team AS g, count(DISTINCT c) AS value",
         q("customers", group_by=["team"]), t.ask("Customer", len, t.team)),
        ("How many orders include toys?", "MATCH (o:Order)-[:CONTAINS]->(p:Product {category: 'toys'}) RETURN count(DISTINCT o) AS value",
         q("orders", **where("category", "toys")), t.ask("Order", len, keep=has(t.category, "toys"))),
        # A count through a shared account, which looks like a path to one record.
        ("Orders by account team?", "MATCH (o:Order)-[:PLACED_BY]->(:Customer)-[:MANAGED_BY]->(e:Employee) RETURN e.team AS g, count(o) AS value",
         q("orders", group_by=["team"]), t.ask("Order", len, t.team)),
        ("Tickets by account team?", "MATCH (t:Ticket)-[:OPENED_BY]->(:Customer)-[:MANAGED_BY]->(e:Employee) RETURN e.team AS g, count(t) AS value",
         q("tickets", group_by=["team"]), t.ask("Ticket", len, t.team)),
        # A sum, an average or a share over a path to many.
        ("Total value of the orders that include each category?", "MATCH (o:Order)-[:CONTAINS]->(p:Product) RETURN p.category AS g, sum(o.amount) AS value",
         q("revenue", group_by=["category"]), t.ask("Order", total("amount"), t.category)),
        ("Average value of the orders that include each category?", "MATCH (o:Order)-[:CONTAINS]->(p:Product) RETURN p.category AS g, avg(o.amount) AS value",
         q("average_order", group_by=["category"]), t.ask("Order", average("amount"), t.category)),
        ("Largest order that includes each category?", "MATCH (o:Order)-[:CONTAINS]->(p:Product) RETURN p.category AS g, max(o.amount) AS value",
         q("largest_order", group_by=["category"]), t.ask("Order", lambda rows: max(p["amount"] for p in rows), t.category)),
        ("Total value of the orders with something made in each country?", "MATCH (o:Order)-[:CONTAINS]->(:Product)-[:SUPPLIED_BY]->(s:Supplier) RETURN s.country AS g, sum(o.amount) AS value",
         q("revenue", group_by=["supplier_country"]), t.ask("Order", total("amount"), t.country)),
        ("Total value of the orders by campaign channel?", "MATCH (o:Order)-[:USED]->(c:Campaign) RETURN c.channel AS g, sum(o.amount) AS value",
         q("revenue", group_by=["channel"]), t.ask("Order", total("amount"), t.channel)),
        ("Order value by account team?", "MATCH (o:Order)-[:PLACED_BY]->(:Customer)-[:MANAGED_BY]->(e:Employee) RETURN e.team AS g, sum(o.amount) AS value",
         q("revenue", group_by=["team"]), t.ask("Order", total("amount"), t.team)),
        ("Average order value by account team?", "MATCH (o:Order)-[:PLACED_BY]->(:Customer)-[:MANAGED_BY]->(e:Employee) RETURN e.team AS g, avg(o.amount) AS value",
         q("average_order", group_by=["team"]), t.ask("Order", average("amount"), t.team)),
        ("Support hours on tickets about each category?", "MATCH (t:Ticket)-[:ABOUT]->(p:Product) RETURN p.category AS g, sum(t.hours) AS value",
         q("hours", group_by=["category"]), t.ask("Ticket", total("hours"), t.category)),
        ("Average hours of the tickets about each category?", "MATCH (t:Ticket)-[:ABOUT]->(p:Product) RETURN p.category AS g, avg(t.hours) AS value",
         q("average_hours", group_by=["category"]), t.ask("Ticket", average("hours"), t.category)),
        ("Support hours by account team?", "MATCH (t:Ticket)-[:OPENED_BY]->(:Customer)-[:MANAGED_BY]->(e:Employee) RETURN e.team AS g, sum(t.hours) AS value",
         q("hours", group_by=["team"]), t.ask("Ticket", total("hours"), t.team)),
        ("Credit limit of the customers of each team?", "MATCH (c:Customer)-[:MANAGED_BY]->(e:Employee) RETURN e.team AS g, sum(c.credit) AS value",
         q("credit", group_by=["team"]), t.ask("Customer", total("credit"), t.team)),
        ("Credit limit of the customers who bought each category?", "MATCH (c:Customer)<-[:PLACED_BY]-(:Order)-[:CONTAINS]->(p:Product) RETURN p.category AS g, sum(c.credit) AS value",
         q("credit", group_by=["category"]), t.ask("Customer", total("credit"), t.bought)),
        ("Share of late orders by category?", "MATCH (o:Order)-[:CONTAINS]->(p:Product) RETURN p.category AS g, toFloat(count(DISTINCT CASE WHEN o.status = 'late' THEN o.entity_id END)) / count(DISTINCT o) AS value",
         q("late_share", group_by=["category"]), t.ask("Order", late, t.category)),
        ("Units sold through each channel?", "MATCH (c:Campaign)<-[:USED]-(o:Order)-[l:CONTAINS]->(:Product) RETURN c.channel AS g, sum(l.qty) AS value",
         q("units", group_by=["channel"]), t.ask("line", total("qty"), line(t.channel))),
        # A filter over a path to many.
        ("Total value of the orders that include toys?", "MATCH (o:Order)-[:CONTAINS]->(p:Product {category: 'toys'}) RETURN sum(o.amount) AS value",
         q("revenue", **where("category", "toys")), t.ask("Order", total("amount"), keep=has(t.category, "toys"))),
        ("Order value by region, for orders with something from Chile?", "MATCH (c:Customer)<-[:PLACED_BY]-(o:Order)-[:CONTAINS]->(:Product)-[:SUPPLIED_BY]->(:Supplier {country: 'Chile'}) RETURN c.region AS g, sum(o.amount) AS value",
         q("revenue", group_by=["region"], **where("supplier_country", "Chile")), t.ask("Order", total("amount"), t.region, has(t.country, "Chile"))),
        # Two kinds of record in one ratio.
        ("Order value for each customer in the register, by region?", "MATCH (c:Customer)<-[:PLACED_BY]-(o:Order) RETURN c.region AS g, toFloat(sum(o.amount)) / count(DISTINCT c) AS value",
         q("revenue_per_customer", group_by=["region"]),
         per(t.ask("Order", total("amount"), t.region), t.ask("Customer", len, lambda k: {t.of("Customer", k, "region")}))),
        ("Tickets for each customer in the register, by segment?", "MATCH (c:Customer) OPTIONAL MATCH (c)<-[:OPENED_BY]-(t:Ticket) RETURN c.segment AS g, toFloat(count(t)) / count(DISTINCT c) AS value",
         q("tickets_per_customer", group_by=["segment"]),
         per(t.ask("Ticket", len, t.segment), t.ask("Customer", len, lambda k: {t.of("Customer", k, "segment")}))),
        ("Units for each order, by region?", "MATCH (c:Customer)<-[:PLACED_BY]-(o:Order)-[l:CONTAINS]->(:Product) RETURN c.region AS g, toFloat(sum(l.qty)) / count(DISTINCT o) AS value",
         q("units_per_order", group_by=["region"]), per(t.ask("line", total("qty"), line(t.region)), t.ask("Order", len, t.region))),
    ]


def differences(got, want):
    """The largest relative error over the groups that both should have, or None when equal."""
    worst = max((abs(got.get(k, 0) - v) / abs(v) for k, v in want.items() if v), default=0)
    equal = got.keys() == want.keys() and all(math.isclose(got[k], v, rel_tol=1e-9, abs_tol=1e-9) for k, v in want.items())
    return None if equal else worst


def run_questions(connect, orders):
    data = company(orders)
    load(connect("writer"), "mcompany", data)
    graph, layer = GraphClient(connect("writer"), "mcompany"), Metrics.read(CATALOG)
    wrong, dropped = {"first query": [], "metrics": []}, 0
    asked = questions(Truth(data))
    for number, (question, query, request, truth) in enumerate(asked, 1):
        with graph.stream_cypher(query) as rows:
            first = {row.get("g", ()): row["value"] for row in rows}
        answer = layer.query(graph, **request)
        name, = request["metrics"]
        by = request.get("group_by")
        metric = {row[by[0]]: row[name] for row in answer["rows"]} if by else {(): answer["total"][name]}
        # Leaving out the records that have no group is counted apart, and not as a wrong answer.
        named = {k: v for k, v in truth.items() if k is not None}
        dropped += None in truth and None not in first
        error = differences({k: v for k, v in first.items() if k is not None}, named)
        exact = differences(metric, truth)
        wrong["first query"] += [error] if error is not None else []
        wrong["metrics"] += [exact] if exact is not None else []
        print(f"{number:2} {'ok      ' if error is None else f'{error:7.1%} '} {'ok   ' if exact is None else 'WRONG'} {question}\n     {query}")
    print(f"\n{len(asked)} questions over {sum(map(len, data[0].values()))} nodes. First query: {len(wrong['first query'])} wrong, median "
          f"error {statistics.median(wrong['first query']):.0%}, largest {max(wrong['first query']):.0%}; {dropped} of the 40 "
          f"leave out records that have no group and do not say so. Metrics: {len(wrong['metrics'])} wrong.")
    assert not wrong["metrics"]


LATENCY = [
    ("orders and value by status", {"metrics": ["orders", "revenue"], "group_by": ["status"]},
     "MATCH (o:Order) RETURN o.status AS g, count(o) AS n, sum(o.amount) AS v ORDER BY g"),
    ("value by month", {"metrics": ["revenue"], "group_by": ["time:month"]},
     "MATCH (o:Order) RETURN left(o.placed_at, 7) AS g, sum(o.amount) AS v ORDER BY g"),
    ("value by customer region", {"metrics": ["revenue"], "group_by": ["region"]},
     "MATCH (o:Order)-[:PLACED_BY]->(c:Customer) RETURN c.region AS g, sum(o.amount) AS v ORDER BY g"),
    ("value by category (each order once)", {"metrics": ["revenue"], "group_by": ["category"]},
     "MATCH (o:Order)-[:CONTAINS]->(p:Product) WITH DISTINCT o, p.category AS g RETURN g, sum(o.amount) AS v ORDER BY g"),
    ("value by category, one month", {"metrics": ["revenue"], "group_by": ["category"], "time_range": {"from": "2026-05-01", "to": "2026-06-01"}},
     "MATCH (o:Order) WHERE o.placed_at >= '2026-05-01' AND o.placed_at < '2026-06-01' MATCH (o)-[:CONTAINS]->(p:Product) "
     "WITH DISTINCT o, p.category AS g RETURN g, sum(o.amount) AS v ORDER BY g"),
    ("ten customers with most value", {"metrics": ["revenue"], "group_by": ["customer"], "order_by": "-revenue", "limit": 10},
     "MATCH (o:Order)-[:PLACED_BY]->(c:Customer) RETURN c.entity_id AS g, sum(o.amount) AS v ORDER BY v DESC, g LIMIT 10"),
    ("total value of orders with toys", {"metrics": ["revenue"], "filters": [{"dimension": "category", "value": "toys"}]},
     "MATCH (o:Order)-[:CONTAINS]->(p:Product) WHERE p.category = 'toys' WITH DISTINCT o RETURN sum(o.amount) AS v"),
]


def run_latency(connect, orders, repeat):
    data = company(orders)
    load(connect("writer"), "mlarge", data)
    print(f"{sum(map(len, data[0].values()))} nodes, {sum(map(len, data[1].values()))} relationships; median of {repeat} after one warm-up, "
          "in milliseconds. A rehearsal: the machine was shared.")
    graph, layer = GraphClient(connect("writer"), "mlarge"), Metrics.read(CATALOG)

    def measure(*calls):
        """Medians of calls that take turns, so that the load of the machine falls on all of them."""
        times = [[] for _ in calls]
        for _ in range(repeat + 1):
            for call, found in zip(calls, times):
                begin = time.perf_counter()
                call()
                found.append((time.perf_counter() - begin) * 1000)
        return [statistics.median(found[1:]) for found in times]

    def raw(query, parameters=None):
        with graph.stream_cypher(query, parameters) as rows:
            return list(rows)

    print("| Question | Best query by hand | Its groups alone | The metric: groups, total, overlap |\n| --- | ---: | ---: | ---: |")
    for name, request, best in LATENCY:
        plan = layer.query(graph, explain=True, **request)
        groups = plan["cypher"].split("\nUNION ALL\n")[0]
        hand, only, full = measure(lambda: raw(best), lambda: raw(groups, plan["parameters"]), lambda: layer.query(graph, **request))
        print(f"| {name} | {hand:,.0f} | {only:,.0f} | {full:,.0f} |", flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("what", choices=("questions", "latency"))
    where = parser.add_mutually_exclusive_group(required=True)
    where.add_argument("--binary")
    where.add_argument("--image")
    parser.add_argument("--orders", type=int)
    parser.add_argument("--repeat", type=int, default=5)
    args = parser.parse_args()
    with server(args.binary, args.image, BRAINWIRE_SERVER_QUERY_TIMEOUT_MS="300000") as (connect, _, _):
        if args.what == "questions":
            run_questions(connect, args.orders or 2000)
        else:
            run_latency(connect, args.orders or 580_000, args.repeat)
