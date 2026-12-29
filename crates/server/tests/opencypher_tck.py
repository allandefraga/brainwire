#!/usr/bin/env python3
"""Runs the openCypher TCK (the language's conformance suite) against a server it starts.

    git clone https://github.com/opencypher/openCypher.git /tmp/openCypher
    git -C /tmp/openCypher checkout 677cbafabb8c3c5eed458fd3b1ec0daec8d67d23
    python crates/server/tests/opencypher_tck.py --binary target/debug/brainwire --tck /tmp/openCypher/tck

opencypher_tck_known.tsv lists every scenario that does not pass, by group: `unsupported`
(refused with a clear error), `wrong` (another answer, or another error class), `lenient` (an
answer where the TCK asks for a refusal), `model` (the scenario needs a graph Brainwire does
not model, such as a node with two labels). The run
fails when the list and the result differ, in either direction; `--update` rewrites it.

The suite runs twice: as it is, and with `CYPHER strict=true` before the query of each scenario.
The second run must pass what the first does and every `lenient` scenario.
"""
import argparse, datetime, json, math, os, re, signal, socket, struct, subprocess, sys, tempfile, time
from pathlib import Path

from stored_temporals import wire

HERE = Path(__file__).resolve().parent
KNOWN = HERE / "opencypher_tck_known.tsv"
GROUPS = {"a": "unsupported", "b": "wrong", "l": "lenient", "c": "model", "h": "runner"}
STRICT = "CYPHER strict=true "
TCK = None  # the `tck` directory of an openCypher checkout, from --tck

# ---------------------------------------------------------------- gherkin
def unesc_cell(s):
    out, i = [], 0
    while i < len(s):
        if s[i] == "\\" and i + 1 < len(s) and s[i + 1] in "|\\n":
            out.append({"|": "|", "\\": "\\", "n": "\n"}[s[i + 1]]); i += 2
        else:
            out.append(s[i]); i += 1
    return "".join(out)

def split_row(line):
    line = line.strip()
    cells, cur, i = [], [], 1
    while i < len(line):
        c = line[i]
        if c == "\\" and i + 1 < len(line):
            cur.append(line[i:i + 2]); i += 2; continue
        if c == "|":
            cells.append(unesc_cell("".join(cur).strip())); cur = []
        else:
            cur.append(c)
        i += 1
    return cells

KW = re.compile(r"^(Given|When|Then|And|But|\*)\s+(.*)$")

def parse_feature(path):
    lines = path.read_text(encoding="utf-8").split("\n")
    feature, scen, i, n = "", None, 0, len(lines)
    out, mode, ex_block = [], None, None
    while i < n:
        raw = lines[i]; s = raw.strip(); i += 1
        if not s or s.startswith("#") or s.startswith("@"):
            continue
        if s.startswith("Feature:"):
            feature = s[8:].strip(); continue
        if s.startswith("Background:"):
            scen = {"name": "Background", "outline": False, "steps": [], "examples": [], "background": True}
            out.append(scen); mode = "steps"; continue
        m = re.match(r"^(Scenario Outline|Scenario):\s*(.*)$", s)
        if m:
            scen = {"name": m.group(2), "outline": m.group(1) == "Scenario Outline", "steps": [], "examples": []}
            out.append(scen); mode = "steps"; continue
        if s.startswith("Examples:"):
            ex_block = {"rows": []}; scen["examples"].append(ex_block); mode = "examples"; continue
        if s.startswith('"""'):
            indent = len(raw) - len(raw.lstrip()); buf = []
            while i < n and not lines[i].strip().startswith('"""'):
                buf.append(lines[i][indent:] if lines[i][:indent].strip() == "" else lines[i].lstrip()); i += 1
            i += 1
            scen["steps"][-1]["doc"] = "\n".join(buf); continue
        if s.startswith("|"):
            row = split_row(s)
            if mode == "examples":
                ex_block["rows"].append(row)
            else:
                scen["steps"][-1].setdefault("table", []).append(row)
            continue
        m = KW.match(s)
        if m and scen is not None:
            scen["steps"].append({"kw": m.group(1), "text": m.group(2).strip()}); mode = "steps"; continue
        raise ValueError(f"{path}:{i}: cannot parse {s!r}")
    bg = [x for x in out if x.get("background")]
    res = []
    for sc in out:
        if sc.get("background"): continue
        steps = (bg[0]["steps"] if bg else []) + sc["steps"]
        if not sc["outline"]:
            res.append((sc["name"], steps, False)); continue
        k = 0
        for ex in sc["examples"]:
            hdr = ex["rows"][0]
            for row in ex["rows"][1:]:
                k += 1
                rep = dict(zip(hdr, row))
                sub = lambda t: re.sub(r"<([^<>]+)>", lambda mm: rep.get(mm.group(1), mm.group(0)), t) if isinstance(t, str) else t
                st = []
                for step in steps:
                    d = {"kw": step["kw"], "text": sub(step["text"])}
                    if "doc" in step: d["doc"] = sub(step["doc"])
                    if "table" in step: d["table"] = [[sub(c) for c in r] for r in step["table"]]
                    st.append(d)
                res.append((f"{sc['name']} #{k} [{'; '.join(f'{a}={b}' for a, b in rep.items())[:120]}]", st, True))
    return feature, res

# ---------------------------------------------------------------- expected value parser
class VP:
    def __init__(self, s): self.s, self.i = s, 0
    def ws(self):
        while self.i < len(self.s) and self.s[self.i] in " \t\n": self.i += 1
    def peek(self, k=1): return self.s[self.i:self.i + k]
    def eat(self, t):
        self.ws()
        if not self.s.startswith(t, self.i): raise ValueError(f"expected {t!r} at {self.i} in {self.s!r}")
        self.i += len(t)
    def value(self):
        self.ws(); s, i = self.s, self.i
        c = s[i] if i < len(s) else ""
        if c == "'": return self.string()
        if c == "(": return self.node()
        if c == "<": return self.path()
        if c == "{": return ("M", self.mapbody())
        if c == "[":
            j = i + 1
            while j < len(s) and s[j] in " \t": j += 1
            if j < len(s) and s[j] == ":": return self.rel()
            self.i += 1; items = []; self.ws()
            if self.peek() == "]": self.i += 1; return ("L", items)
            while True:
                items.append(self.value()); self.ws()
                if self.peek() == ",": self.i += 1; continue
                self.eat("]"); return ("L", items)
        m = re.compile(r"-?(NaN|Inf)|null|true|false|-?\d+(\.\d+)?([eE][+-]?\d+)?").match(s, i)
        if not m: raise ValueError(f"bad value at {i}: {s!r}")
        t = m.group(0); self.i = m.end()
        if t == "null": return ("null",)
        if t in ("true", "false"): return ("b", t == "true")
        if t.endswith("NaN"): return ("f", "nan")
        if t.endswith("Inf"): return ("f", "-inf" if t[0] == "-" else "inf")
        if re.fullmatch(r"-?\d+", t): return ("i", int(t))
        return ("f", fkey(float(t)))
    def string(self):
        self.i += 1; out = []
        while self.s[self.i] != "'":
            c = self.s[self.i]
            if c == "\\":
                self.i += 1; c = self.s[self.i]
                out.append({"n": "\n", "t": "\t", "r": "\r", "b": "\b", "f": "\f"}.get(c, c))
            else: out.append(c)
            self.i += 1
        self.i += 1; return ("s", "".join(out))
    def key(self):
        self.ws()
        m = re.compile(r"`([^`]*)`|(\w+)").match(self.s, self.i)
        self.i = m.end(); return m.group(1) if m.group(1) is not None else m.group(2)
    def mapbody(self):
        self.eat("{"); d = {}; self.ws()
        if self.peek() == "}": self.i += 1; return d
        while True:
            k = self.key(); self.eat(":"); d[k] = self.value(); self.ws()
            if self.peek() == ",": self.i += 1; continue
            self.eat("}"); return d
    def labels(self):
        ls = []
        while True:
            self.ws()
            if self.peek() != ":": return ls
            self.i += 1; ls.append(self.key())
    def node(self):
        self.eat("("); ls = self.labels(); self.ws(); props = {}
        if self.peek() == "{": props = self.mapbody()
        self.eat(")"); return ("N", tuple(sorted(ls)), tuple(sorted(props.items())))
    def rel(self):
        self.eat("["); self.eat(":"); t = self.key(); self.ws(); props = {}
        if self.peek() == "{": props = self.mapbody()
        self.eat("]"); return ("R", t, tuple(sorted(props.items())))
    def path(self):
        self.eat("<"); els = [self.node()]
        while True:
            self.ws()
            if self.peek() == ">": self.i += 1; break
            if self.peek(2) == "<-":
                self.i += 2; r = self.rel(); self.eat("-"); d = "bwd"
            else:
                self.eat("-"); r = self.rel(); self.eat("->"); d = "fwd"
            els += [r + (d,), self.node()]
        return ("P", els)

def fkey(x): return float(f"{x:.9g}")

def parse_value(s):
    p = VP(s); v = p.value(); p.ws()
    if p.i != len(s): raise ValueError(f"trailing text in {s!r}")
    return v

def to_py(v):
    t = v[0]
    if t == "null": return None
    if t in ("b", "i", "s"): return v[1]
    if t == "f": return float(v[1])
    if t == "L": return [to_py(x) for x in v[1]]
    if t == "M": return {k: to_py(x) for k, x in v[1].items()}
    raise ValueError("graph element as parameter")

def norm_expected(v):
    """expected (parsed) value -> canonical form (same as canon() of actual values)"""
    t = v[0]
    if t == "M": return ("M", tuple(sorted((k, norm_expected(x)) for k, x in v[1].items())))
    if t == "L": return ("L", tuple(norm_expected(x) for x in v[1]))
    if t == "N": return ("N", v[1], tuple((k, norm_expected(x)) for k, x in v[2]))
    if t == "R": return ("R", v[1], tuple((k, norm_expected(x)) for k, x in v[2])) + tuple(v[3:])
    if t == "P": return ("P", tuple(norm_expected(x) for x in v[1]))
    return v

# ---------------------------------------------------------------- actual values -> canonical
from neo4j import GraphDatabase
from neo4j.graph import Node, Relationship
from neo4j.graph import Path as GraphPath
import neo4j.time

def props_c(items):
    return tuple(sorted((k, canon(x)) for k, x in items if k != "entity_id" and x is not None))

def frac(ns):
    if not ns: return ""
    d = f"{ns:09d}"
    return "." + (d[:3] if d.endswith("000000") else d[:6] if d.endswith("000") else d)

def hms(t):
    s = f"{t.hour:02d}:{t.minute:02d}"
    if t.second or t.nanosecond: s += f":{t.second:02d}{frac(t.nanosecond)}"
    return s

def offs(tz_off):
    if tz_off is None: return ""
    tot = int(tz_off.total_seconds())
    if tot == 0: return "Z"
    sg = "+" if tot > 0 else "-"; tot = abs(tot)
    r = f"{sg}{tot // 3600:02d}:{tot % 3600 // 60:02d}"
    return r + (f":{tot % 60:02d}" if tot % 60 else "")

def dur_text(d):
    months, days = d.months, d.days
    tot = d.seconds * 1_000_000_000 + d.nanoseconds
    if not (months or days or tot): return "PT0S"
    sgn = -1 if tot < 0 else 1; a = abs(tot)
    h, rem = divmod(a, 3600 * 10**9); mi, rem = divmod(rem, 60 * 10**9); sec, ns = divmod(rem, 10**9)
    out = "P"
    if months:
        y = int(months / 12); m = months - y * 12
        out += (f"{y}Y" if y else "") + (f"{m}M" if m else "")
    if days: out += f"{days}D"
    if a:
        out += "T" + (f"{sgn*h}H" if h else "") + (f"{sgn*mi}M" if mi else "")
        if sec or ns:
            out += ("-" if sgn < 0 else "") + f"{sec}" + (("." + f"{ns:09d}".rstrip("0")) if ns else "") + "S"
    return out

def canon(v, prev=None):
    if v is None: return ("null",)
    if isinstance(v, neo4j.time.Duration): return ("s", dur_text(v))
    if isinstance(v, neo4j.time.Date): return ("s", f"{v.year:04d}-{v.month:02d}-{v.day:02d}")
    if isinstance(v, neo4j.time.DateTime):
        z = getattr(v.tzinfo, "key", None) or getattr(v.tzinfo, "zone", None)
        if z in ("UTC", "Z"): z = None
        return ("s", f"{v.year:04d}-{v.month:02d}-{v.day:02d}T{hms(v)}" + (offs(v.utcoffset()) if v.tzinfo else "") + (f"[{z}]" if z else ""))
    if isinstance(v, neo4j.time.Time): return ("s", hms(v) + (offs(v.utcoffset()) if v.tzinfo else ""))
    if isinstance(v, bool): return ("b", v)
    if isinstance(v, int): return ("i", v)
    if isinstance(v, float):
        if math.isnan(v): return ("f", "nan")
        if math.isinf(v): return ("f", "inf" if v > 0 else "-inf")
        return ("f", fkey(v))
    if isinstance(v, str): return ("s", v)
    if isinstance(v, (list, tuple)): return ("L", tuple(canon(x) for x in v))
    if isinstance(v, dict): return ("M", tuple(sorted((k, canon(x)) for k, x in v.items())))
    if isinstance(v, Node): return ("N", tuple(sorted(v.labels - {UNLABELLED})), props_c(v.items()))
    if isinstance(v, Relationship): return ("R", v.type, props_c(v.items()))
    if isinstance(v, GraphPath):
        els, cur = [canon(v.start_node)], v.start_node
        for r in v.relationships:
            fwd = r.start_node.element_id == cur.element_id
            els.append(canon(r) + ("fwd" if fwd else "bwd",))
            cur = r.end_node if fwd else r.start_node
            els.append(canon(cur))
        return ("P", tuple(els))
    if isinstance(v, (neo4j.time.Date, neo4j.time.Time, neo4j.time.DateTime, neo4j.time.Duration)):
        return ("s", str(v))
    return ("other", type(v).__name__, repr(v))

def sort_lists(c):
    """canonical form with every list's elements sorted (for 'ignoring element order for lists')"""
    t = c[0]
    if t == "L": return ("L", tuple(sorted((sort_lists(x) for x in c[1]), key=repr)))
    if t == "M": return ("M", tuple((k, sort_lists(x)) for k, x in c[1]))
    if t == "N": return ("N", c[1], tuple((k, sort_lists(x)) for k, x in c[2]))
    if t == "R": return ("R", c[1], tuple((k, sort_lists(x)) for k, x in c[2])) + tuple(c[3:])
    if t == "P": return ("P", tuple(sort_lists(x) for x in c[1]))
    return c

def show(c):
    """canonical -> TCK-like text, for results.jsonl"""
    t = c[0]
    if t == "null": return "null"
    if t == "b": return "true" if c[1] else "false"
    if t in ("i", "f"): return str(c[1])
    if t == "s": return repr(c[1])
    if t == "L": return "[" + ", ".join(show(x) for x in c[1]) + "]"
    if t == "M": return "{" + ", ".join(f"{k}: {show(x)}" for k, x in c[1]) + "}"
    if t == "N": return "(" + "".join(":" + l for l in c[1]) + (" {" + ", ".join(f"{k}: {show(x)}" for k, x in c[2]) + "}" if c[2] else "") + ")"
    if t == "R":
        d = c[3] if len(c) > 3 else ""
        return f"[:{c[1]}" + (" {" + ", ".join(f"{k}: {show(x)}" for k, x in c[2]) + "}" if c[2] else "") + "]" + (f"({d})" if d else "")
    if t == "P": return "<" + " ".join(show(x) for x in c[1]) + ">"
    return repr(c)

# ---------------------------------------------------------------- engine access
class Engine:
    def __init__(self, port):
        self.port = port; self.declared_labels = set(); self.declared_rels = set(); self.connect()
    def connect(self):
        self.drv = GraphDatabase.driver(f"bolt://127.0.0.1:{self.port}", auth=None, connection_timeout=10)
    def run(self, q, params=None):
        with self.drv.session() as s:
            res = s.run(q, params or {})
            return res.keys(), [r.values() for r in res]
    def reset(self):
        self.run("MATCH (n) DETACH DELETE n")
    def declare(self, labels, rels):
        errs = []
        for l in labels:
            if l not in self.declared_labels:
                try: self.run("CALL db.createLabel($l)", {"l": l}); self.declared_labels.add(l)
                except Exception as e: errs.append(f"label {l}: {str(e)[:80]}")
        for t in rels:
            for a in labels:
                for b in labels:
                    if (t, a, b) not in self.declared_rels:
                        try: self.run("CALL db.createRelationshipType($t,$a,$b)", {"t": t, "a": a, "b": b}); self.declared_rels.add((t, a, b))
                        except Exception as e: errs.append(f"rel {t}: {str(e)[:80]}")
        return errs
    def snapshot(self):
        _, nodes = self.run("MATCH (n) RETURN n")
        _, rels = self.run("MATCH ()-[r]->() RETURN r")
        ns = {n[0].element_id for n in nodes}
        rs = {r[0].element_id for r in rels}
        props = set(); labels = set()
        for (n,) in nodes:
            labels |= set(n.labels) - {UNLABELLED}
            for k, v in n.items():
                if k != "entity_id": props.add((n.element_id, k, canon(v)))
        for (r,) in rels:
            for k, v in r.items(): props.add((r.element_id, k, canon(v)))
        return ns, rs, props, labels

def diff_effects(a, b):
    out = {}
    for name, x, y in (("nodes", a[0], b[0]), ("relationships", a[1], b[1]), ("properties", a[2], b[2]), ("labels", a[3], b[3])):
        out["+" + name] = len(y - x); out["-" + name] = len(x - y)
    return out

def emsg(e):
    return str(getattr(e, "message", None) or e).replace("\n", " ")

def err_class(e):
    code = getattr(e, "code", None) or ""
    # Two errors the TCK knows by another name than the Neo4j drivers.
    name = code.split(".")[-1] if code else type(e).__name__
    return {"ConstraintValidationFailed": "ConstraintVerificationFailed", "ProcedureNotFound": "ProcedureError"}.get(name, name)

class Timeout(Exception): pass
def _alarm(sig, frm): raise Timeout("scenario exceeded 30s")

MODEL_ERR = re.compile(r"MERGE of a node without entity_id|node writes need exactly one label|unknown label|does not connect these labels|exactly one type|needs a relationship direction|variable-length relationships in writes|requires a label|no label|label is fixed when it is created", re.I)
UNSUP_ERR = re.compile(r"use a fixed offset|use (its )?ISO|is not a (date|duration|time zone|time|datetime|localtime|localdatetime)|unsupported|not supported|expected a clause|expected an expression|unknown function|unknown procedure|unknown call|no such (function|procedure)|not implemented|expected [^,]*, found|unexpected|cannot parse|syntax", re.I)

LABEL_RES = [re.compile(r"\(\s*(?:[A-Za-z_]\w*)?\s*((?::\s*(?:`[^`]+`|\w+)\s*)+)"), re.compile(r"\b[A-Za-z_]\w*((?::(?:`[^`]+`|\w+))+)")]
REL_RE = re.compile(r"\[\s*(?:[A-Za-z_]\w*)?\s*:\s*((?:`[^`]+`|\w+)(?:\s*\|\s*:?\s*(?:`[^`]+`|\w+))*)")

def scan_types(text):
    labels, rels = set(), set()
    for rx in LABEL_RES:
        for m in rx.finditer(text):
            for t in re.findall(r"`([^`]+)`|(\w+)", m.group(1)):
                n = t[0] or t[1]
                if re.match(r"[A-Za-z_]", n): labels.add(n)
    for m in REL_RE.finditer(text):
        for t in re.findall(r"`([^`]+)`|(\w+)", m.group(1)):
            n = t[0] or t[1]
            if re.match(r"[A-Za-z_]", n): rels.add(n)
    return labels, rels

# A Brainwire node has one label, so a node a scenario creates without one gets this one. It is
# taken out of the answers again; a scenario that reads labels is left alone.
UNLABELLED = "TckNode"
CLAUSE = re.compile(r"\b(OPTIONAL MATCH|MATCH|CREATE|MERGE|WITH|RETURN|UNWIND|SET|DELETE|DETACH|REMOVE|WHERE|ON|CALL|UNION|ORDER)\b", re.I)
BARE_NODE = re.compile(r"(?<![\w`])\(\s*(\w+)?\s*(\{(?:[^{}]|\{[^{}]*\})*\})?\s*\)")

def label_bare_nodes(query, all_bare):
    parts = CLAUSE.split(query)
    out, seen = parts[0], set()
    for keyword, body in zip(parts[1::2], parts[2::2]):
        if keyword.upper() in ("CREATE", "MERGE"):
            def named(m):
                name, props = m.group(1), m.group(2)
                # `MERGE (n)` matches any node, whatever its label: the same one if none has a label.
                earlier = name and re.search(rf"\(\s*{name}\b", body[:m.start()])
                if name in seen or earlier or keyword.upper() == "MERGE" and not props and not all_bare:
                    return m.group(0)
                return f"({name or ''}:{UNLABELLED}{' ' + props if props else ''})"
            body = BARE_NODE.sub(named, body)
        if keyword.upper() == "WITH" and not body.lstrip().startswith("*"):
            seen = set(re.findall(r"(?:^|,)\s*(\w+)\s*(?=,|$)", body))
        seen.update(re.findall(r"\(\s*(\w+)", body))
        seen.update(re.findall(r"\bAS\s+(\w+)", body, re.I))
        out += keyword + body
    return out

# ---------------------------------------------------------------- scenario execution
def table_rows(step): return step.get("table", [])

PROCEDURE = re.compile(r"there exists a procedure ([\w.]+)\((.*?)\) :: \((.*?)\)")

def procedure(step):
    """The table of a procedure a scenario declares, as crates/cypher/src/tck.rs reads it."""
    name, takes, gives = PROCEDURE.match(step["text"]).groups()
    names = lambda text: [[w.strip().rstrip("?") for w in part.split("::")] for part in text.split(",") if part.strip()]
    rows = [[to_py(parse_value(c)) for c in row] for row in table_rows(step)[1:]]
    return {"name": name, "in": names(takes), "out": [n for n, _ in names(gives)], "rows": rows}

def run_scenario(eng, feature, name, steps, strict):
    rec = {"feature": feature, "scenario": name, "status": "fail", "group": "", "query": "", "expected": "", "got": "", "kind": ""}
    text = " ".join(st.get("doc") or st["text"] for st in steps)
    if not re.search(r"\blabels\s*\(|\bREMOVE\s+\w+:|\bSET\s+\w+:", text, re.I):
        all_bare = not scan_types(text)[0]
        steps = [dict(st, doc=label_bare_nodes(st["doc"], all_bare)) if "doc" in st else st for st in steps]
    params = {}
    texts = []
    for st in steps:
        t = st["text"]
        if t.startswith("having executed") or t.startswith("after having executed"): texts.append(st.get("doc", ""))
        if t.startswith("executing query") or t.startswith("executing control query"): texts.append(st.get("doc", "") or t.split(":", 1)[1])
        for r in table_rows(st): texts.extend(r)
    big = "\n".join(texts)
    for st in steps:
        if "binary-tree" in st["text"]:
            for f in (TCK / "graphs" / re.search(r"binary-tree-\d", st["text"]).group(0)).glob("*.cypher"): big += "\n" + f.read_text()
    labels, rels = scan_types(big)
    writes = bool(re.search(r"\b(CREATE|MERGE)\b", big, re.I)) and bool(labels or rels)
    rec["adapted"] = writes
    eng.procedures.write_text(json.dumps([procedure(st) for st in steps if "there exists a procedure" in st["text"]]))
    declare_errs = eng.declare(sorted(labels), sorted(rels))
    if declare_errs: rec["declare_errors"] = declare_errs
    eng.reset()
    cur = None            # (kind, payload) last executed query: ("ok", keys, rows) | ("err", exception)
    effects = None
    first_query = ""
    setup_fail = None
    for st in steps:
        t = st["text"]; kw = st["kw"]
        if t in ("an empty graph", "any graph"): continue
        m = re.match(r"the (binary-tree-\d) graph", t)
        if m:
            for f in (TCK / "graphs" / m.group(1)).glob("*.cypher"):
                for stmt in f.read_text().split(";"):
                    if stmt.strip():
                        try: eng.run(stmt)
                        except Exception as e: setup_fail = (stmt.strip()[:200], e)
            continue
        if t.startswith("having executed") or t.startswith("after having executed"):
            try: eng.run(st["doc"])
            except Exception as e: setup_fail = (st["doc"], e)
            continue
        if t.startswith("parameters are") or t.startswith("parameter values are"):
            params = {r[0]: to_py(parse_value(r[1])) for r in table_rows(st)}
            continue
        if t.startswith("there exists a procedure"): continue
        if t.startswith("executing query") or t.startswith("executing control query"):
            q = st.get("doc") or t.split(":", 1)[1].strip()
            control = "control" in t
            if not control: first_query = q; rec["query"] = q
            if not setup_fail and not control:
                want = sum(len(re.findall(r"\]->|<-\[", st2.get("doc", ""))) for st2 in steps if st2["text"].startswith(("having executed", "after having executed")) and not re.search(r"\b(MATCH|MERGE|UNWIND|WITH)\b", st2.get("doc", ""), re.I))
                if want:
                    try:
                        if eng.run("MATCH ()-[r]->() RETURN count(r)")[1][0][0] < want: rec["edge_collapse"] = True
                    except Exception: pass
            if setup_fail:
                rec["setup_error"] = f"{setup_fail[0]!r}: {err_class(setup_fail[1])}: {emsg(setup_fail[1])[:200]}"
                return finish_setup_fail(rec, setup_fail[1])
            try:
                before = eng.snapshot() if not control else None
            except Exception as e:
                rec.update(group="h", kind="snapshot failed", got=str(e)[:200]); return rec
            try:
                keys, rows = eng.run(STRICT + q if strict and not control else q, params)
                cur = ("ok", keys, rows)
                if not control:
                    try: effects = diff_effects(before, eng.snapshot())
                    except Exception as e: rec.update(group="h", kind="snapshot failed", got=str(e)[:200]); return rec
            except Timeout: raise
            except Exception as e:
                cur = ("err", e)
            continue
        if t.startswith("the result should be empty"):
            exp = []; ordered = False; mode = "any"; cols = None
            r = check_rows(rec, cur, None, [], "any")
            if r: return r
            continue
        m = re.match(r"the result should be(?:, in (any order|order)| \(ignoring element order for lists\)):?", t)
        if m:
            rows = table_rows(st)
            if "ignoring" in t: mode = "ignore"
            elif m.group(1) == "order": mode = "order"
            else: mode = "any"
            r = check_rows(rec, cur, rows, None, mode)
            if r: return r
            continue
        m = re.match(r"an? (\w+) should be raised at (compile time|runtime|any time): (\S+)", t)
        if m:
            rec["expected"] = f"{m.group(1)} at {m.group(2)}: {m.group(3)}"
            if setup_fail:
                return finish_setup_fail(rec, setup_fail[1])
            if cur[0] == "ok":
                rec.update(group="l", kind="accepted-should-error", got=f"returned {len(cur[2])} row(s): " + show_rows(cur[1], cur[2]))
                return rec
            e = cur[1]; cls = err_class(e); msg = emsg(e)[:300]
            rec["got"] = f"{cls}: {msg}"
            if MODEL_ERR.search(msg) and cls != m.group(1):
                rec.update(group="c", kind="model: " + msg[:80]); return rec
            if cls == m.group(1):
                rec["status"] = "pass"; rec["refusal"] = bool(re.search(r"unsupported|not supported", msg, re.I)); return rec
            if re.search(r"unsupported|not supported", msg, re.I):
                rec.update(group="a", kind="unsupported: " + msg[:100]); return rec
            rec.update(group="b", kind=f"wrong-error-class (want {m.group(1)}, got {cls})"); return rec
        if t.startswith("no side effects") or t.startswith("the side effects should be"):
            want = {k: 0 for k in ("+nodes", "-nodes", "+relationships", "-relationships", "+properties", "-properties", "+labels", "-labels")}
            for r in table_rows(st): want[r[0]] = int(r[1])
            if effects is None:
                rec.update(group="h", kind="no effects measured"); return rec
            rec["expected_effects"] = {k: v for k, v in want.items() if v}
            if effects != want:
                rec.update(group="b", kind="side-effects differ", got="effects " + json.dumps({k: v for k, v in effects.items() if v}), expected=rec["expected"] + " | effects " + json.dumps({k: v for k, v in want.items() if v}))
                return rec
            continue
        rec.update(group="h", kind=f"unknown step: {t[:60]}"); return rec
    rec["status"] = "pass_adapted" if rec["adapted"] else "pass"
    return rec

def show_rows(keys, rows):
    return json.dumps([[show(canon(v)) for v in r] for r in rows][:20])

def finish_setup_fail(rec, e):
    msg = emsg(e)[:300]; rec["got"] = f"SETUP {err_class(e)}: {msg}"
    if MODEL_ERR.search(msg): rec.update(group="c", kind="model(setup): " + msg[:80])
    elif UNSUP_ERR.search(msg): rec.update(group="a", kind="unsupported(setup): " + msg[:100])
    else: rec.update(group="b", kind=f"setup rejected valid query ({err_class(e)}): " + msg[:80])
    return rec

def check_rows(rec, cur, table, _, mode):
    """returns rec (failed) or None (ok)"""
    hdr = table[0] if table else []
    exp_rows = []
    if table:
        for r in table[1:]:
            exp_rows.append([norm_expected(parse_value(c)) for c in r])
    rec["expected"] = f"{mode}: cols={hdr} rows=" + json.dumps([[show(c) for c in r] for r in exp_rows][:20])
    if cur is None: rec.update(group="h", kind="no query executed"); return rec
    if cur[0] == "err":
        e = cur[1]; cls = err_class(e); msg = emsg(e)[:300]
        rec["got"] = f"{cls}: {msg}"
        if MODEL_ERR.search(msg): rec.update(group="c", kind="model: " + msg[:80])
        elif cls in ("SyntaxError",) or UNSUP_ERR.search(msg) and (cls not in ("SemanticError", "TypeError", "ArgumentError", "ArithmeticError") or re.search(r"unsupported|not supported|use a fixed offset|use (its )?ISO|is not a (date|duration|time zone|time|datetime|localtime|localdatetime)", msg, re.I)):
            rec.update(group="a", kind="unsupported: " + msg[:100])
        else: rec.update(group="b", kind=f"valid query rejected ({cls}): " + msg[:90])
        return rec
    _, keys, rows = cur
    if table is not None and list(keys) != list(hdr) and set(keys) != set(hdr):
        rec.update(group="b", kind="wrong columns", got=f"cols={list(keys)}"); return rec
    idx = [list(keys).index(h) for h in hdr] if hdr else list(range(len(keys)))
    act = [[canon(r[i]) for i in idx] for r in rows]
    if mode == "ignore":
        act = [[sort_lists(c) for c in r] for r in act]; exp_rows = [[sort_lists(c) for c in r] for r in exp_rows]
    a, b = act, exp_rows
    if mode != "order": a = sorted(a, key=repr); b = sorted(b, key=repr)
    rec["got"] = "rows=" + json.dumps([[show(c) for c in r] for r in act][:20])
    if a != b:
        rec.update(group="b", kind="wrong-rows" if len(a) == len(b) else f"wrong-row-count ({len(a)} vs {len(b)})")
        return rec
    return None

# ---------------------------------------------------------------- main
def packed(n):
    """An integer as PackStream writes it, in the fewest bytes."""
    if -16 <= n < 128: return struct.pack(">b", n)
    return next(mark + struct.pack(kind, n) for mark, kind, bits in
                ((b"\xc8", ">b", 7), (b"\xc9", ">h", 15), (b"\xca", ">i", 31), (b"\xcb", ">q", 63)) if -1 << bits <= n < 1 << bits)

def offset_bytes(text):
    """The Bolt 5 RECORD of one time or datetime whose offset has seconds, made from the text the
    TCK expects. None when the text is something else."""
    m = re.fullmatch(r"(?:(\d{4}-\d\d-\d\d)T)?(\d\d):(\d\d):(\d\d)(?:\.(\d{1,9}))?([+-])(\d\d):(\d\d):(\d\d)(?:\[([\w/]+)\])?", text)
    if not m: return None
    day, h, mi, s, part, sign, oh, om, os_, zone = m.groups()
    clock, nanos = int(h) * 3600 + int(mi) * 60 + int(s), int((part or "").ljust(9, "0"))
    offset = (int(oh) * 3600 + int(om) * 60 + int(os_)) * (-1 if sign == "-" else 1)
    if day is None:
        return b"\xb1\x71\x91\xb2T" + packed(clock * 10**9 + nanos) + packed(offset)
    instant = (datetime.date.fromisoformat(day) - datetime.date(1970, 1, 1)).days * 86400 + clock - offset
    if zone:
        size = bytes([0x80 + len(zone)]) if len(zone) < 16 else b"\xd0" + bytes([len(zone)])
        return b"\xb1\x71\x91\xb3i" + packed(instant) + packed(nanos) + size + zone.encode()
    return b"\xb1\x71\x91\xb3I" + packed(instant) + packed(nanos) + packed(offset)


class Server:
    """A server of our own, on a free port, over a directory that goes away with it."""

    def __init__(self, binary, root):
        with socket.socket() as probe:
            probe.bind(("127.0.0.1", 0))
            self.port = probe.getsockname()[1]
        self.binary, self.root = str(Path(binary).resolve(strict=True)), Path(root)
        self.env = {k: v for k, v in os.environ.items() if not k.startswith("BRAINWIRE_")}
        self.env.update(
            BRAINWIRE_SERVER_DATA_DIR=str(self.root / "data"),
            BRAINWIRE_SERVER_DEFAULT_DATABASE="tck",
            BRAINWIRE_SERVER_LISTEN=f"127.0.0.1:{self.port}",
            BRAINWIRE_MEMORY_CACHE="64MiB",
            BRAINWIRE_MEMORY_MEMTABLES="16MiB",
            BRAINWIRE_MEMORY_QUERY="256MiB",
            # Only a debug build reads it: a release binary fails the scenarios that need one.
            OPENCYPHER_TCK_PROCEDURES=str(self.root / "procedures.json"),
        )
        schema = self.root / "schema.json"
        schema.write_text(json.dumps({"version": "1", "nodes": [{"label": "TckSeed", "properties": []}], "edges": []}))
        subprocess.run([self.binary, "db", "create", "tck", "--ontology", str(schema)], env=self.env, check=True, stdout=subprocess.DEVNULL)
        self.process = None

    def engine(self):
        """A connection, after starting the server when it is not running."""
        if self.process is None or self.process.poll() is not None:
            log = (self.root / "server.log").open("a")
            self.process = subprocess.Popen([self.binary, "serve"], env=self.env, stdout=log, stderr=log)
        for _ in range(300):
            try:
                eng = Engine(self.port)
                eng.procedures = self.root / "procedures.json"
                eng.run("RETURN 1")
                return eng
            except Exception:
                time.sleep(0.1)
        sys.exit("the server does not answer:\n" + (self.root / "server.log").read_text()[-2000:])

    def stop(self):
        if self.process and self.process.poll() is None:
            self.process.terminate()
            self.process.wait(30)


def judge(server, eng, rel, name, steps, strict=False):
    """The record of one scenario, and the connection to use next."""
    signal.alarm(30)
    try:
        rec = run_scenario(eng, rel, name, steps, strict)
    except Exception as e:
        crashed = server.process.poll() is not None
        kind = "server crash" if crashed else "timeout" if isinstance(e, Timeout) else ""
        rec = {"feature": rel, "scenario": name, "status": "fail", "group": "b" if kind else "h",
               "kind": kind or "runner exception", "query": "", "expected": "", "got": f"{type(e).__name__}: {e}"[:300]}
        signal.alarm(0)
        eng = server.engine()
    finally:
        signal.alarm(0)
    if rec["kind"] == "wrong-rows" and "$" not in rec["query"] and (want := re.fullmatch(r"any: cols=\['\w+'\] rows=\[\[\"'([^'\"]+)'\"\]\]", rec["expected"])):
        # Driver 5.28 rounds an offset down to a minute as it reads: the bytes on the wire decide.
        right = offset_bytes(want[1])
        if right is not None and wire(server.port, (STRICT if strict else "") + rec["query"], "tck") == right:
            rec.update(status="pass", group="", kind="right on the wire; the driver drops the seconds of an offset")
    created = [int((re.search(r'"\+relationships": (\d+)', rec[k]) or [0, 0])[1]) for k in ("expected", "got")]
    if rec["kind"] == "side-effects differ" and created[1] < created[0]:
        rec["edge_collapse"] = True
    if rec.get("edge_collapse") and rec["group"] == "b" and not rec["kind"].startswith("wrong-error-class"):
        rec.update(group="c", kind="model: one relationship per type between two nodes; was: " + rec["kind"])
    return rec, eng


def main():
    global TCK
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--binary", required=True)
    ap.add_argument("--tck", required=True, type=Path, help="the tck directory of an openCypher checkout")
    ap.add_argument("--only", default="", help="feature files whose path has this text; the list is not compared as a whole")
    ap.add_argument("--out", type=Path, help="write one JSON record per scenario here")
    ap.add_argument("--update", action="store_true", help="rewrite the list of scenarios that do not pass")
    a = ap.parse_args()
    TCK = a.tck.resolve(strict=True)
    files = sorted(p for p in (TCK / "features").rglob("*.feature") if a.only in str(p))
    assert files, "no feature file matches"
    signal.signal(signal.SIGALRM, _alarm)
    modes, began = {False: [], True: []}, time.time()
    with tempfile.TemporaryDirectory(prefix="brainwire-tck-") as root:
        server = Server(a.binary, root)
        try:
            eng = server.engine()
            for strict, records in modes.items():
                for f in files:
                    rel = f.relative_to(TCK / "features").as_posix()
                    for name, steps, _ in parse_feature(f)[1]:
                        rec, eng = judge(server, eng, rel, name, steps, strict)
                        records.append(dict(rec, strict=strict))
        finally:
            server.stop()
    if a.out:
        a.out.write_text("".join(json.dumps(r, ensure_ascii=False, default=str) + "\n" for records in modes.values() for r in records))
    print(f"openCypher TCK, two runs in {time.time() - began:.0f}s")
    failures = {}
    for strict, records in modes.items():
        failing = failures[strict] = {(r["feature"], r["scenario"]): GROUPS[r["group"]] for r in records if r["status"] == "fail"}
        ran = {(r["feature"], r["scenario"]) for r in records}
        assert len(ran) == len(records), "two scenarios share a name"
        passed, total, model = len(ran) - len(failing), len(ran), sum(g == "model" for g in failing.values())
        count = {g: sum(v == g for v in failing.values()) for g in GROUPS.values()}
        print(f"  {'strict ' if strict else 'default'}: {passed} of {total} scenarios pass ({passed / total:.1%}; "
              f"{passed / max(1, total - model):.1%} of those the model allows); not passing: {count}")
    failing = failures[False]
    if a.update:
        assert not a.only, "--update needs the whole suite"
        KNOWN.write_text("".join(f"{group}\t{feature}\t{name}\n" for (feature, name), group in sorted(failing.items())), encoding="utf-8")
        return
    known = {}
    for line in KNOWN.read_text(encoding="utf-8").splitlines():
        group, feature, name = line.split("\t")
        if (feature, name) in ran or not a.only:
            known[feature, name] = group
    bad = 0
    for strict, records in modes.items():
        details = {(r["feature"], r["scenario"]): r for r in records}
        failing = failures[strict]
        listed = {key: group for key, group in known.items() if not (strict and group == "lenient")}
        for key in sorted(set(listed) | set(failing)):
            if listed.get(key) == failing.get(key):
                continue
            bad += 1
            if bad <= 20:
                r = details.get(key, {})
                print(f"  {'strict: ' if strict else ''}{key[0]} {key[1]}: was {listed.get(key, 'passing')}, now {failing.get(key, 'passing')}"
                      + (f"\n    {r['query']!r}\n    expected {r['expected'][:200]}\n    got {r['got'][:200]}" if key in failing and r else ""))
    if bad:
        sys.exit(f"{bad} scenarios differ from {KNOWN.name}; if that is the point of the change, run with --update")


if __name__ == "__main__":
    main()
