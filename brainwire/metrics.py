"""Named metrics over a graph: a semantic layer whose dimensions are reached through paths.

A catalog file says what is counted and by what it can be split. A request names metrics and
dimensions, never Cypher. It becomes one parameterised read-only query that counts each entity
once in each group and once in the total, whatever the paths multiply on the way.
"""
import argparse
from contextlib import contextmanager
from datetime import date, timedelta
import json
import math
import os
from pathlib import Path
import re
import stat

from .client import identifier, iso_text

MAX_CATALOG_BYTES = 1 << 20
MAX_GROUPS = 10_000
GRAINS = ("day", "week", "month", "quarter", "year")
_AGGREGATIONS = ("count", "count_distinct", "sum", "avg", "min", "max")
_OPERATORS = {"=": "=", "!=": "<>", "<": "<", "<=": "<=", ">": ">", ">=": ">=", "in": "IN", "is_null": None}
_STEP = re.compile(r"(<?)-\[:([A-Za-z_]\w*)\]-(>?)\(:([A-Za-z_]\w*)\)", re.ASCII)


class MetricError(ValueError):
    """The catalog or the request is wrong; the message says what to change and holds no data."""


def _fail(message):
    raise MetricError(message)


def _name(value, what):
    try:
        return identifier(value)
    except ValueError as error:
        raise MetricError(f"{what}: {error}") from None


def _fields(value, what, allowed, required=()):
    if not isinstance(value, dict):
        _fail(f"{what} must be an object")
    for problem, names in (("unknown", set(value) - set(allowed)), ("missing", set(required) - set(value))):
        if names:
            _fail(f"{what}: {problem} fields {', '.join(sorted(map(str, names)))}")
    return value


def _meaning(item, what):
    text, synonyms = item.get("description", ""), item.get("synonyms", [])
    if not isinstance(text, str) or len(text) > 1024:
        _fail(f"{what}: description must be text of at most 1024 characters")
    if not isinstance(synonyms, list) or len(synonyms) > 32 or \
            any(not isinstance(word, str) or not 0 < len(word) <= 128 for word in synonyms):
        _fail(f"{what}: synonyms must be at most 32 words of at most 128 characters")


def _path(text, what):
    """`-[:A]->(:B)<-[:C]-(:D)` as ((type, forward, label), ...)."""
    steps, at = [], 0
    if not isinstance(text, str):
        _fail(f"{what}: via must be text such as -[:PLACED_BY]->(:Customer)")
    while at < len(text):
        step = _STEP.match(text, at)
        if not step or bool(step[1]) == bool(step[3]):
            _fail(f"{what}: via must be directed steps such as -[:PLACED_BY]->(:Customer)")
        steps.append((_name(step[2], what), bool(step[3]), _name(step[4], what)))
        at = step.end()
    if len(steps) > 6:
        _fail(f"{what}: via takes at most 6 steps")
    return tuple(steps)


def _day(value, what):
    try:
        if len(value) != 10:
            raise ValueError
        return date.fromisoformat(value).isoformat()
    except (TypeError, ValueError):
        raise MetricError(f"{what} must be a date such as 2026-01-31") from None


def _scalar(value):
    return isinstance(value, (str, bool)) or type(value) is int and -1 << 63 <= value < 1 << 63 \
        or type(value) is float and math.isfinite(value)


def _filter(item, dimensions, what):
    _fields(item, what, ("dimension", "op", "value"), ("dimension", "value"))
    name, op, value = item["dimension"], item.get("op", "="), item["value"]
    if not isinstance(name, str) or name not in dimensions:
        _fail(f"{what}: unknown dimension {str(name)[:128]!r}; use one of {', '.join(sorted(dimensions))}")
    if not isinstance(op, str) or op not in _OPERATORS:
        _fail(f"{what}: op must be one of {', '.join(_OPERATORS)}")
    if op == "is_null":
        if type(value) is not bool:
            _fail(f"{what}: is_null takes true or false")
    else:
        if op == "in" and (not isinstance(value, list) or not 1 <= len(value) <= 1000):
            _fail(f"{what}: in takes a list of 1 to 1000 values")
        values = value if op == "in" else [value]
        if not all(map(_scalar, values)):
            _fail(f"{what}: values must be text, numbers or booleans; use is_null for missing ones")
        if dimensions[name].get("type") == "time":
            for each in values:
                _day(each, f"{what}: {name}")
    return name, op, value


def _group_value(value, grain):
    """What the query returned for a group, as JSON; an error when a period is not one."""
    if grain is None or value is None:
        return iso_text(value)
    try:
        if grain == "week" and not isinstance(value, str):
            return date.fromordinal(value * 7 - 1721425).isoformat()
        if grain == "quarter":
            return f"{int(value[:4]):04d}-Q{ {'1': 1, '2': 2, '3': 3, '4': 4}[value[6:]] }"
        date.fromisoformat(value + {"year": "-01-01", "month": "-01"}.get(grain, ""))
        return value
    except (TypeError, ValueError, KeyError, OverflowError):
        raise MetricError("a time dimension holds values that are not ISO 8601 dates") from None


def _sortable(value):
    """Nulls last, and a stable order between values of different types."""
    if value is None:
        return 2, "", 0
    number = isinstance(value, (int, float)) and not isinstance(value, bool)
    return 0 if number else 1, "" if number else type(value).__name__, value


@contextmanager
def _hybrid_limits():
    try:
        yield
    except Exception as error:
        text = str(getattr(error, "message", ""))
        if getattr(error, "code", None) != "Neo.ClientError.Statement.NotSupported" or "hybrid graph" not in text:
            raise
        raise MetricError(
            "a hybrid graph cannot keep the records that lack a dimension when the path to it starts in an attached "
            "table. Leave them out with a filter such as {\"dimension\": ..., \"op\": \"is_null\", \"value\": "
            f"false}} on each of those dimensions. The server said: {text[:300]}") from error


class _Part:
    """The query of one entity: the records it reads, their groups and their measures."""

    def __init__(self, layer, entity, schema, parameters):
        self.spec, self.name, self.parameters = layer.entities[entity], entity, parameters
        self.nodes = {n["label"]: n for n in schema["nodes"]}
        self.edges = {}
        for edge in schema["relationships"]:
            self.edges[edge["name"], edge["source"], edge["target"]] = edge
        self.walks, self.required, self.where, self.late, self.undeclared = {}, set(), {}, [], {}
        if "relationship" in self.spec:
            signature = self.spec["relationship"], self.spec["source"], self.spec["target"]
            if signature not in self.edges:
                _fail(f"entity {entity}: ({signature[1]})-[{signature[0]}]->({signature[2]}) is not in the graph's schema")
            self.types = {"n": self.edges[signature], "s": self._label(signature[1]), "t": self._label(signature[2])}
            self.head = f"MATCH (s:`{signature[1]}`)-[n:`{signature[0]}`]->(t:`{signature[2]}`)"
            self.identity = "elementId(n)"
        else:
            self.types = {"n": self._label(self.spec["label"])}
            self.head, self.identity = f"MATCH (n:`{self.spec['label']}`)", "n.entity_id"

    def _label(self, label):
        return self.nodes.get(label) or _fail(f"entity {self.name}: label {label} is not in the graph's schema")

    def _property(self, variable, name):
        """The Cypher of a property, and its declared type if it has one. A stored graph may hold
        properties its schema does not declare: those are looked up before the query runs."""
        declared = self.types[variable]
        if name not in declared["properties"] and not (name == "entity_id" and "label" in declared):
            if declared.get("virtual") and "label" in declared:
                _fail(f"entity {self.name}: {declared['label']} has no property {name} in the graph's schema")
            pattern = f"(n:`{declared['label']}`)" if "label" in declared else self.head[6:]
            self.undeclared[declared.get("label") or declared["name"], name] = \
                f"MATCH {pattern} WHERE n.`{name}` IS NOT NULL RETURN 1 AS found LIMIT 1"
        kind = "string" if name == "entity_id" else (declared.get("propertyTypes") or {}).get(name)
        return f"{variable}.`{name}`", kind

    def dimension(self, name):
        """Bind the record that holds a dimension. Equal steps bind the same record, so that a
        filter and a group through one path speak of one record."""
        spec = self.spec["dimensions"].get(name)
        if spec is None:
            _fail(f"entity {self.name} has no dimension {name}")
        variable = {"source": "s", "target": "t"}.get(spec.get("from"), "n")
        for kind, forward, label in _path(spec.get("via", ""), name):
            here = self.types[variable]["label"]
            self._label(label)
            edge = (kind, here, label) if forward else (kind, label, here)
            if edge not in self.edges:
                _fail(f"dimension {name}: ({edge[1]})-[{edge[0]}]->({edge[2]}) is not in the graph's schema")
            step = variable, kind, forward, label
            if step not in self.walks:
                self.walks[step] = f"w{len(self.walks)}"
                self.types[self.walks[step]] = self.nodes[label]
            variable = self.walks[step]
        value, kind = self._property(variable, spec["property"])
        if spec.get("type") == "time":
            if kind not in (None, "string"):
                _fail(f"dimension {name}: a time dimension cannot read a property of type {kind}")
            # A virtual graph reads dates as ISO text and has no date(). A stored one may hold dates or
            # text: date() takes both, and a value that is no date is an error, not a wrong period.
            value = value if self.types[variable].get("virtual") else f"toString(date({value}))"
        return variable, value, kind

    def bind(self, value):
        self.parameters[f"p{len(self.parameters)}"] = value
        return f"$p{len(self.parameters) - 1}"

    def condition(self, name, op, value):
        variable, text, kind = self.dimension(name)
        if op == "is_null":
            return variable, f"{text} IS {'' if value else 'NOT '}NULL", not value
        values = value if op == "in" else [value]
        expected = {"string": str, "boolean": bool, "integer": (int, float), "float": (int, float)}.get(kind, object)
        if any(not isinstance(each, expected) or kind in ("integer", "float") and isinstance(each, bool)
               for each in values):
            _fail(f"filter on {name}: the property holds {kind} values")
        # With a time of day, "2026-01-31T10:00" is after "2026-01-31" but not after that day.
        if self.spec["dimensions"][name].get("type") == "time" and op not in (">=", "<"):
            text = f"left({text}, 10)"
        return variable, f"{text} {_OPERATORS[op]} {self.bind(value)}", True

    def restrict(self, name, op, value):
        """Keep only the records that pass; a filter that refuses nulls turns its path into a MATCH."""
        variable, text, required = self.condition(name, op, value)
        if not required and variable.startswith("w"):
            self.late.append(text)
            return
        self.where.setdefault(variable, []).append(text)
        while variable.startswith("w"):
            self.required.add(variable)
            variable = next(step[0] for step, walk in self.walks.items() if walk == variable)

    def group(self, name, grain):
        variable, text, _ = self.dimension(name)
        if grain is None:
            return text
        if not self.types[variable].get("virtual") and grain != "quarter":
            start = text.replace("toString(", f"toString(date.truncate('{grain}', ", 1) + ")"
            return start if grain in ("day", "week") else f"left({start}, {7 if grain == 'month' else 4})"
        month, year = f"substring({text}, 5, 2)", f"left({text}, 4)"
        if grain == "quarter":
            value = (f"{year} + CASE WHEN {month} <= '03' THEN '-Q1' WHEN {month} <= '06' THEN '-Q2' "
                     f"WHEN {month} <= '09' THEN '-Q3' ELSE '-Q4' END")
        elif grain == "week":
            # Julian day number of the date, whose multiples of seven are Mondays. Plain integer
            # arithmetic, because a virtual graph has no date functions.
            early = f"CASE WHEN {month} <= '02' THEN 1 ELSE 0 END"
            y = f"(toInteger({year}) + 4800 - {early})"
            m = f"(toInteger({month}) + 12 * {early} - 3)"
            value = (f"toInteger(floor((toInteger(substring({text}, 8, 2)) + floor((153 * {m} + 2) / 5.0) "
                     f"+ 365 * {y} + floor({y} / 4.0) - floor({y} / 100.0) + floor({y} / 400.0) - 32045) / 7.0))")
        else:
            value = f"left({text}, {dict(day=10, month=7, year=4)[grain]})"
        wrong = -1 << 40 if grain == "week" else "'?'"
        return (f"CASE WHEN {text} IS NULL THEN null WHEN size({text}) >= 10 AND substring({text}, 4, 1) = '-' "
                f"AND substring({text}, 7, 1) = '-' THEN {value} ELSE {wrong} END")

    def queries(self, groups, metrics, width, order, limit, trusting):
        """The query of the groups, if any, and that of the total, over the same records.

        ``trusting`` skips the step that keeps each entity once, which is most of the work, in the
        hope that every path reaches one record. The total then also counts the rows the paths gave,
        and one more query the entities: when the two differ, the answer is wrong and is not used.
        """
        keys = [self.group(name, grain) for name, grain in groups]
        crossed = any(self.dimension(name)[0].startswith("w") for name, _ in groups)
        flags, sums, values, tests = [], {}, {}, {}
        for i, metric in metrics:
            aggregation = metric["aggregation"]
            if aggregation != "count":
                value, kind = self._property("n", metric["property"])
                if aggregation in ("sum", "avg") and kind in ("string", "boolean"):
                    _fail(f"metric {metric['name']}: {aggregation} needs numbers and the property holds {kind} values")
                values.setdefault(value, f"v{len(values)}")
            conditions = [self.condition(*_filter(f, self.spec["dimensions"], metric["name"]))[1]
                          for f in metric.get("filters", ())]
            if conditions:
                flags.append((i, f"CASE WHEN {' AND '.join(conditions)} THEN 1 ELSE 0 END"))
                tests[i] = " AND ".join(conditions)
            sums[i] = aggregation, bool(conditions), None if aggregation == "count" else values[value]
        columns = [f"{text} AS {alias}" for text, alias in values.items()]
        columns += [f"{text} AS f{i}" for i, text in enumerate(self.late)]
        trusting = trusting and bool(self.walks) and not self.required and not self.late
        crossed = crossed and not trusting
        repeats = bool(self.walks) and not trusting
        # One row for each entity and group. A walk repeats an entity once for each way it finds;
        # an entity passes a metric's own filter when one of those ways does.
        flags = [f"{f'max({text})' if repeats else text} AS k{i}" for i, text in flags]

        def rows(with_groups, member=()):
            kept = [f"{text} AS g{i}" for i, text in enumerate(keys)] if with_groups else []
            # An aggregate keeps one row like DISTINCT does, and is far quicker over many records.
            once = list(member) or flags or ["count(*) AS seen"] * repeats
            found = [f"{self.identity} AS id"] * repeats + kept + columns + once
            late = " WHERE " + " AND ".join(f"f{i}" for i in range(len(self.late))) if self.late else ""
            return [f"WITH {', '.join(found)}{late}"] if found else []

        # Paths that every record must have go into the first MATCH, which a hybrid graph needs. One
        # clause never uses a relationship twice, so a type that repeats gets a clause of its own.
        lines, first, used, texts = [], self.head, {self.spec.get("relationship")}, ["n", "s", "t"]
        last = "t" if "relationship" in self.spec else "n"
        for optional in (False, True):
            for (start, kind, forward, label), walk in self.walks.items():
                if (walk not in self.required) != optional:
                    continue
                hop = f"{'' if forward else '<'}-[:`{kind}`]-{'>' if forward else ''}({walk}:`{label}`)"
                if not optional and not lines and kind not in used:
                    used.add(kind)
                    texts.append(walk)
                    first += hop if start == last else f", ({start}){hop}"
                    last = walk
                else:
                    lines.append(f"{'OPTIONAL ' * optional}MATCH ({start}){hop}{self._where((walk,))}")
        lines = [first + self._where(texts), *lines]

        def result(groups_too, member):
            """RETURN with one column for each group and metric of the whole request, null when not here."""
            out = [f"{int(groups_too)} AS grouped"]
            out += [f"{f'g{i}' if groups_too else 'null'} AS g{i}" for i in range(len(keys))]
            for i in range(width):
                aggregation, flagged, value = sums.get(i, (None, False, None))
                test = f"{'c' if member == 'c' else 'k'}{i} > 0" if flagged else None
                if test:
                    value = f"CASE WHEN {test} THEN {value} END"
                if aggregation == "count":
                    text = "count(*)" if test is None else f"count(CASE WHEN {test} THEN 1 END)"
                elif aggregation == "count_distinct":
                    text = f"count(DISTINCT {value})"
                else:
                    text = f"{aggregation}({value})" if aggregation else "null"
                seen = {"c": f"max(c{i})", "r": "count(*)"}.get(member, "null") if aggregation else "null"
                out += [f"{text} AS m{i}", f"{seen} AS o{i}"]
            return "RETURN " + ", ".join(out)

        if crossed and len(keys) == 1:
            # How many groups each entity is in, null being one, in a single step.
            total = [*lines, *rows(False, [
                (f"count(DISTINCT CASE WHEN {tests[i]} THEN {keys[0]} END) + "
                 f"max(CASE WHEN {tests[i]} AND {keys[0]} IS NULL THEN 1 ELSE 0 END) AS c{i}") if i in tests else
                f"count(DISTINCT {keys[0]}) + max(CASE WHEN {keys[0]} IS NULL THEN 1 ELSE 0 END) AS c{i}" for i in sums])]
        elif crossed:
            total = [*lines, *rows(True), "WITH id, " + ", ".join(
                [*values.values(), *(f"{f'sum(k{i})' if i in tests else 'count(*)'} AS c{i}" for i in sums)])]
        else:
            total = [*lines, *rows(False)]
        total.append(result(False, "c" if crossed else "r" if trusting else "k"))
        found = [total]
        if trusting:
            blank = "".join(f", null AS g{i}" for i in range(len(keys)))
            blank += "".join(f", null AS m{i}, {'count(*)' if i in sums else 'null'} AS o{i}" for i in range(width))
            found.append([self.head + self._where(("n", "s", "t")), f"RETURN 2 AS grouped{blank}"])
        if not groups:
            return found
        return [[*lines, *rows(True), result(True, "k"), f"ORDER BY {order}", f"LIMIT {self.bind(limit)}"],
                *found]

    def _where(self, variables):
        texts = [text for variable in variables for text in self.where.get(variable, ())]
        return " WHERE " + " AND ".join(texts) if texts else ""


class Metrics:
    """A validated catalog of named metrics. See docs/semantic-metrics.md for the format."""

    def __init__(self, catalog):
        _fields(catalog, "metrics catalog", ("version", "entities", "metrics"), ("version", "entities", "metrics"))
        if type(catalog["version"]) is not int or catalog["version"] != 2:
            _fail("metrics catalog: version must be 2")
        self.entities, self.metrics, self._repeating = {}, {}, set()
        for group in ("entities", "metrics"):
            if not isinstance(catalog[group], dict) or not 1 <= len(catalog[group]) <= 256:
                _fail(f"metrics catalog: {group} must be an object with 1 to 256 names")
        for name, spec in catalog["entities"].items():
            self.entities[_name(name, "entity name")] = self._entity(spec, f"entity {name}")
        self._known = {d for e in self.entities.values() for d in e["dimensions"]} | {"time"}
        for name, spec in catalog["metrics"].items():
            _name(name, "metric name")
            if name in self._known:
                _fail(f"metric {name}: a dimension has the same name")
            self.metrics[name] = {**self._metric(spec, f"metric {name}"), "name": name}
        for name, spec in self.metrics.items():
            for part in ("numerator", "denominator"):
                if part in spec and "entity" not in self.metrics.get(spec[part], ()):
                    _fail(f"metric {name}: {part} must name a metric that is not a ratio")

    @staticmethod
    def _entity(spec, what):
        related = isinstance(spec, dict) and "relationship" in spec
        place = ("relationship", "source", "target") if related else ("label",)
        _fields(spec, what, (*place, "dimensions", "time", "description", "synonyms"), place)
        for field in place:
            _name(spec[field], f"{what} {field}")
        _meaning(spec, what)
        dimensions = spec.get("dimensions", {})
        if not isinstance(dimensions, dict) or len(dimensions) > 256:
            _fail(f"{what}: dimensions must be an object with at most 256 names")
        for name, dimension in dimensions.items():
            here = f"{what} dimension {name}"
            if _name(name, here) == "time":
                _fail(f"{here}: time is reserved for the entity's time dimension")
            _fields(dimension, here, ("property", "via", "from", "type", "description", "synonyms"), ("property",))
            _name(dimension["property"], here)
            _meaning(dimension, here)
            if dimension.get("type", "time") != "time":
                _fail(f"{here}: type can only be time")
            if "from" in dimension and (not related or dimension["from"] not in ("source", "target")):
                _fail(f"{here}: from is source or target, on a relationship entity")
            if _path(dimension.get("via", ""), here) and related and "from" not in dimension:
                _fail(f"{here}: say whether via starts from the source or the target")
        if "time" in spec and (not isinstance(spec["time"], str)
                               or dimensions.get(spec["time"], {}).get("type") != "time"):
            _fail(f"{what}: time must name a dimension of type time")
        return {**spec, "dimensions": dimensions}

    def _metric(self, spec, what):
        ratio = isinstance(spec, dict) and ("numerator" in spec or "denominator" in spec)
        needed = ("numerator", "denominator") if ratio else ("entity", "aggregation")
        _fields(spec, what, (*needed, "description", "synonyms", *(() if ratio else ("property", "filters"))), needed)
        _meaning(spec, what)
        if any(not isinstance(spec[field], str) for field in needed):
            _fail(f"{what}: {' and '.join(needed)} must be text")
        if ratio:
            return dict(spec)
        if spec["entity"] not in self.entities:
            _fail(f"{what}: unknown entity {spec['entity']}")
        if spec["aggregation"] not in _AGGREGATIONS:
            _fail(f"{what}: aggregation must be one of {', '.join(_AGGREGATIONS)}")
        if (spec["aggregation"] == "count") == ("property" in spec):
            _fail(f"{what}: count counts entities and takes no property; every other aggregation needs one")
        if "property" in spec:
            _name(spec["property"], what)
        filters = spec.get("filters", [])
        if not isinstance(filters, list) or len(filters) > 16:
            _fail(f"{what}: filters must be a list of at most 16")
        for item in filters:
            _filter(item, self.entities[spec["entity"]]["dimensions"], what)
        return dict(spec)

    @classmethod
    def read(cls, path):
        """Load a catalog from a JSON file of at most 1 MiB."""
        def unique(pairs):
            value = dict(pairs)
            if len(value) != len(pairs):
                _fail("metrics catalog: a name appears twice in one object")
            return value

        with os.fdopen(os.open(path, os.O_RDONLY | getattr(os, "O_NONBLOCK", 0)), "rb") as stream:
            if not stat.S_ISREG(os.fstat(stream.fileno()).st_mode):
                _fail("metrics catalog must be a regular file")
            raw = stream.read(MAX_CATALOG_BYTES + 1)
        if len(raw) > MAX_CATALOG_BYTES:
            _fail("metrics catalog exceeds 1 MiB")
        try:
            catalog = json.loads(raw.decode("utf-8"), object_pairs_hook=unique)
        except MetricError:
            raise
        except (ValueError, RecursionError):
            raise MetricError("metrics catalog is not valid JSON") from None
        return cls(catalog)

    def _parts(self, name):
        metric = self.metrics[name]
        return [metric["numerator"], metric["denominator"]] if "numerator" in metric else [name]

    def describe(self):
        """Each metric with its meaning and the dimensions that can split or filter it."""
        found = []
        for name, metric in self.metrics.items():
            entities = [self.entities[self.metrics[part]["entity"]] for part in self._parts(name)]
            shared = [d for d in entities[0]["dimensions"] if all(d in e["dimensions"] for e in entities)]
            item = {"name": name, **{key: metric[key] for key in ("description", "synonyms") if metric.get(key)},
                    "calculation": " / ".join(self._parts(name)) if "numerator" in metric else metric["aggregation"],
                    "dimensions": []}
            for dimension in shared:
                spec = entities[0]["dimensions"][dimension]
                item["dimensions"].append({"name": dimension, **{
                    key: spec[key] for key in ("type", "description", "synonyms") if spec.get(key)}})
            if all("time" in e for e in entities):
                item["time"] = entities[0]["time"]
            found.append(item)
        return found

    def compile(self, schema, metrics, *, group_by=(), filters=(), time_range=None, order_by=None, limit=50,
                trusting=False):
        """The query, its parameters and the plan that reads its rows. ``schema`` is ``graph.schema()``."""
        for what, value, most in (("metrics", metrics, 16), ("group_by", group_by, 6), ("filters", filters, 16)):
            if not isinstance(value, (list, tuple)) or len(value) > most:
                _fail(f"{what} must be a list of at most {most}")
        if not metrics:
            _fail("name at least one metric")
        for name in metrics:
            if not isinstance(name, str) or name not in self.metrics:
                _fail(f"unknown metric {str(name)[:128]!r}")
        if type(limit) is not int or not 1 <= limit <= 1000:
            _fail("limit must be an integer from 1 to 1000")
        groups = []
        for name in group_by:
            dimension, _, grain = name.partition(":") if isinstance(name, str) else (None, "", "")
            if dimension not in self._known:
                _fail(f"unknown dimension {str(name)[:128]!r}")
            if ":" in name and grain not in GRAINS:
                _fail(f"{dimension}: the grain must be one of {', '.join(GRAINS)}")
            groups.append((dimension, grain or None))
        if len(set(metrics)) != len(metrics) or len(set(groups)) != len(groups):
            _fail("a metric or a dimension is named twice")
        descending = isinstance(order_by, str) and order_by.startswith("-")
        order = order_by[1:] if descending else order_by
        if order is not None and order not in (*metrics, *group_by):
            _fail("order_by must name one of the request's metrics or groups, with - in front for largest first")
        if time_range is not None:
            _fields(time_range, "time_range", ("from", "to"))
            time_range = {key: _day(value, f"time_range {key}") for key, value in time_range.items()}

        needed = list(dict.fromkeys(part for name in metrics for part in self._parts(name)))
        entities = list(dict.fromkeys(self.metrics[name]["entity"] for name in needed))
        # The server keeps the first groups only when it can order them by itself.
        pushed = len(entities) == 1 and (order is None or order in group_by or order in needed)
        ties = [f"g{i} IS NULL, g{i}" for i in range(len(groups))]
        if order in needed and pushed:
            column = f"m{needed.index(order)}"
            ties.insert(0, f"{column} IS NULL, {column}{' DESC' * descending}")
        elif order in group_by:
            first = list(group_by).index(order)
            ties.insert(0, ties.pop(first) + " DESC" * descending)
        parameters, queries, undeclared = {}, [], {}
        for entity in entities:
            part, spec = _Part(self, entity, schema, parameters), self.entities[entity]
            dimensions = spec["dimensions"]
            if any(name == "time" for name, _ in groups) or time_range:
                if "time" not in spec:
                    _fail(f"entity {entity} declares no time dimension")
            here = [(spec["time"] if name == "time" else name, grain) for name, grain in groups]
            for name, grain in here:
                if name not in dimensions:
                    _fail(f"dimension {name} does not apply to entity {entity}")
                if (dimensions[name].get("type") == "time") != (grain is not None):
                    _fail(f"{name}: " + ("add a grain, such as " + name + ":month" if grain is None
                                         else "only a time dimension takes a grain"))
            for item in filters:
                if isinstance(item, dict) and item.get("dimension") == "time" and "time" in spec:
                    item = {**item, "dimension": spec["time"]}
                part.restrict(*_filter(item, dimensions, "filter"))
            for key, op in (("from", ">="), ("to", "<")):
                if time_range and key in time_range:
                    part.restrict(spec["time"], op, time_range[key])
            mine = [(i, self.metrics[name]) for i, name in enumerate(needed) if self.metrics[name]["entity"] == entity]
            queries += part.queries(here, mine, len(needed), ", ".join(ties),
                                    (limit if pushed else MAX_GROUPS) + 1, trusting)
            undeclared.update(part.undeclared)
        plan = {"metrics": list(metrics), "group_by": list(group_by), "grains": [g for _, g in groups],
                "needed": needed, "order": order, "descending": descending, "limit": limit, "pushed": pushed,
                "undeclared": undeclared}
        return "\nUNION ALL\n".join("\n".join(lines) for lines in queries), parameters, plan

    @staticmethod
    def _read(graph, query, parameters, plan):
        """Groups, totals and the metrics whose groups overlap; None when a trusted path repeated."""
        needed, groups, totals = plan["needed"], {}, {}
        walked, entities = {}, {}
        with _hybrid_limits(), graph.stream_cypher(query, parameters, fetch_size=1000) as rows:
            for row in rows:
                values = {name: row[f"m{i}"] for i, name in enumerate(needed)}
                seen = {i: row[f"o{i}"] for i in range(len(needed)) if row[f"o{i}"] is not None}
                if row["grouped"] == 2:
                    entities.update(seen)
                    continue
                if row["grouped"]:
                    key = tuple(_group_value(row[f"g{i}"], grain) for i, grain in enumerate(plan["grains"]))
                    # True is 1 in Python and not in Cypher.
                    found = groups.setdefault(tuple(map(_sortable, key)), (key, {}))[1]
                else:
                    found = totals
                    walked.update(seen)
                # A metric of another entity is null in this row.
                for name, value in values.items():
                    if value is not None or name not in found:
                        found[name] = iso_text(value)
        if any(walked[i] != count for i, count in entities.items()):
            return None
        overlap = {needed[i] for i, count in walked.items() if count > 1 and i not in entities}
        return groups, totals, overlap

    def query(self, graph, metrics, *, explain=False, **request):
        """Answer a request with the permissions of ``graph``'s caller.

        ``request`` takes group_by, filters, time_range, order_by and limit. ``explain`` returns the
        Cypher and its parameters instead of running it. (A path that turns out to reach one record
        for each entity is answered by a shorter query with the same result.)
        """
        schema = graph.schema()
        query, parameters, plan = self.compile(schema, metrics, **request)
        if explain:
            return {"graph": graph.database, "cypher": query, "parameters": parameters}
        notes = []
        for (kind, name), probe in plan["undeclared"].items():
            with graph.stream_cypher(probe, fetch_size=1) as rows:
                if next(iter(rows), None) is None:
                    notes.append(f"No {kind} that you can read has the property {name}, and the schema does not "
                                 "declare it. If that is not expected, check its name in the catalog.")
        # Most paths reach one record, and then nothing has to be kept once. That is tried first and
        # checked inside the same query; a path that repeats is asked again, and remembered.
        path = tuple(metrics), tuple(plan["group_by"])
        found = None
        if path not in self._repeating:
            hopeful, values, _ = self.compile(schema, metrics, trusting=True, **request)
            if hopeful != query:
                found = self._read(graph, hopeful, values, plan)
                if found is None:
                    self._repeating.add(path)
        groups, totals, overlap = found or self._read(graph, query, parameters, plan)
        if not plan["pushed"] and len(groups) > MAX_GROUPS:
            _fail(f"more than {MAX_GROUPS} groups; filter the request, or order it by one metric that is not a ratio")

        def finish(found):
            result = {}
            for name in plan["metrics"]:
                parts = self._parts(name)
                # A group that one entity never reaches has none of it, not an unknown number.
                values = [0 if found.get(part) is None and self.metrics[part]["aggregation"] in
                          ("count", "count_distinct", "sum") else found.get(part) for part in parts]
                if len(parts) == 1:
                    result[name] = values[0]
                else:
                    result[name] = values[0] / values[1] if values[0] is not None and values[1] else None
            return result

        rows = [(tuple(map(_sortable, key)), dict(zip(plan["group_by"], key)), finish(found))
                for key, found in groups.values()]
        rows.sort(key=lambda row: row[0])
        if plan["order"] is not None:
            def value(row):
                return {**row[1], **row[2]}[plan["order"]]
            rows.sort(key=lambda row: _sortable(value(row)), reverse=plan["descending"])
            rows.sort(key=lambda row: value(row) is None)
        result = {"graph": graph.database, "rows": [{**key, **found} for _, key, found in rows[:plan["limit"]]],
                  "total": finish(totals), "truncated": len(rows) > plan["limit"]}
        if plan["group_by"]:
            result["groups_add_up"] = {}
            for name in plan["metrics"]:
                shared = bool(overlap.intersection(self._parts(name)))
                result["groups_add_up"][name] = not shared and self.metrics[name].get("aggregation") in ("count", "sum")
                if shared:
                    notes.append(f"{name}: the groups overlap, because one record can be in several. "
                                 "Their sum is not the total; use total.")
        if notes:
            result["notes"] = notes
        return result


def main(argv=None):
    from .connection import connect
    from .mcp_server import _auth, _transport

    parser = argparse.ArgumentParser(prog="python -m brainwire.metrics", description="Query named metrics over a graph.")
    parser.add_argument("catalog", type=Path)
    parser.add_argument("metrics", nargs="*", help="metric names; without any, list the catalog")
    parser.add_argument("--uri", default="bolt://127.0.0.1:7687")
    parser.add_argument("--database", default="demo")
    parser.add_argument("--auth-file", default=os.environ.get("BRAINWIRE_BOLT_AUTH_FILE"))
    parser.add_argument("--tls-ca", help="PEM CA file for a verified bolt:// connection")
    parser.add_argument("--by", action="append", default=[], help="dimension, or time dimension:grain; repeatable")
    parser.add_argument("--where", action="append", default=[], metavar="JSON",
                        help='such as {"dimension": "region", "op": "=", "value": "north"}; repeatable')
    parser.add_argument("--from", dest="start", help="first day")
    parser.add_argument("--to", help="day after the last one")
    parser.add_argument("--order-by")
    parser.add_argument("--limit", type=int, default=50)
    parser.add_argument("--explain", action="store_true", help="print the Cypher and do not run it")
    args = parser.parse_args(argv)
    try:
        layer = Metrics.read(args.catalog)
        if not args.metrics:
            result = layer.describe()
        else:
            window = {key: value for key, value in (("from", args.start), ("to", args.to)) if value}
            uri, options = _transport(args.uri, args.tls_ca)
            auth = _auth(args.auth_file) if args.auth_file else None
            with connect(uri, args.database, auth=auth, connection_timeout=5, **options) as graph:
                result = layer.query(graph, args.metrics, explain=args.explain, group_by=args.by,
                                     filters=[json.loads(item) for item in args.where],
                                     time_range=window or None, order_by=args.order_by, limit=args.limit)
    except (OSError, ValueError) as error:
        parser.exit(2, f"{error}\n")
    if args.explain and args.metrics:
        print(result["cypher"])
        result = result["parameters"]
    print(json.dumps(result, indent=2, ensure_ascii=False, allow_nan=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
