"""Dates, times and durations through the Python driver: stored, indexed and read back exactly,
by a query, by a bulk load and after a restart."""
import argparse
import datetime
import json
import os
from pathlib import Path
import socket
import struct
import subprocess
import sys
import tempfile
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT))

from neo4j import GraphDatabase
from neo4j.time import Date, DateTime, Duration, Time
from pytz import FixedOffset, timezone  # a dependency of the driver

from brainwire import GraphClient

# Of pytz, as the driver reads it back. A `zoneinfo.ZoneInfo` makes CPython 3.12 crash now and then
# inside driver 5.28.4, before anything is sent.
PARIS = timezone("Europe/Paris")
VALUES = [
    Date(1, 1, 1),
    Date(9999, 12, 31),
    Time(23, 59, 59, 999999999),
    Time(1, 2, 3, 4, tzinfo=FixedOffset(-180)),
    DateTime(2026, 12, 23, 1, 2, 3, 123456789),
    DateTime(2026, 12, 23, 1, 2, 3, 5, tzinfo=FixedOffset(345)),
    DateTime.from_native(PARIS.localize(datetime.datetime(2026, 7, 1, 12))),
    # The hour the clock shows twice, both times.
    DateTime.from_native(PARIS.localize(datetime.datetime(2026, 10, 25, 2, 30), is_dst=True)),
    DateTime.from_native(PARIS.localize(datetime.datetime(2026, 10, 25, 2, 30), is_dst=False)),
    Duration(months=14, days=-3, seconds=5, nanoseconds=6),
]


def same(got, want):
    """The same type, clock, offset and zone name; `==` alone compares instants."""
    assert type(got) is type(want) and got.iso_format() == want.iso_format(), (got, want)
    assert str(getattr(got, "tzinfo", None)) == str(getattr(want, "tzinfo", None)), (got, want)


def wire(port, query, database="demo"):
    """The bytes of the first row, over Bolt 5.4 without a driver."""
    text = lambda t: b"\xd1" + struct.pack(">H", len(t.encode())) + t.encode()
    messages = [b"\xb1\x01\xa1" + text("user_agent") + text("wire/1"),
                b"\xb1\x6a\xa1" + text("scheme") + text("none"),
                b"\xb3\x10" + text(query) + b"\xa0\xa1" + text("db") + text(database),
                b"\xb1\x3f\xa1" + text("n") + b"\xff"]
    with socket.create_connection(("127.0.0.1", port), timeout=10) as sock, sock.makefile("rb") as answers:
        sock.sendall(b"\x60\x60\xb0\x17" + struct.pack(">4I", 0x0405, 0, 0, 0)
                     + b"".join(struct.pack(">H", len(m)) + m + b"\0\0" for m in messages))
        assert answers.read(4) == b"\0\0\x04\x05"
        while True:
            message = b""
            while size := struct.unpack(">H", answers.read(2))[0]:
                message += answers.read(size)
            assert message[1:2] != b"\x7f", message
            if message[1:2] == b"\x71":
                return message


def seconds_of_offsets(port):
    """The server sends the seconds of an offset; driver 5.28 rounds it down to a minute as it reads."""
    clock = (12 * 3600 + 34 * 60 + 56) * 10**9
    for offset, seconds in (("+02:05:59", 7559), ("-02:05:07", -7507)):
        row = wire(port, f"RETURN time('12:34:56{offset}')")
        assert row == b"\xb1\x71\x91\xb2T\xcb" + struct.pack(">q", clock) + b"\xc9" + struct.pack(">h", seconds), row
    # With a zone goes the instant: 1818 in Stockholm was 53 minutes and 28 seconds ahead.
    row = wire(port, "RETURN datetime('1818-07-21T21:40:32.142[Europe/Stockholm]')")
    instant = (datetime.datetime(1818, 7, 21, 20, 47, 4) - datetime.datetime(1970, 1, 1)).total_seconds()
    assert row.startswith(b"\xb1\x71\x91\xb3i\xcb" + struct.pack(">q", int(instant)) + b"\xca"), row


def run(binary):
    with tempfile.TemporaryDirectory(prefix="brainwire-temporals-") as temporary:
        root = Path(temporary)
        with socket.socket() as sock:
            sock.bind(("127.0.0.1", 0))
            port = sock.getsockname()[1]
        config = root / "brainwire.toml"
        config.write_text(f'''[server]
listen = "127.0.0.1:{port}"
data_dir = "{root / 'data'}"
default_database = "demo"
[memory]
cache = "64MiB"
memtables = "4MiB"
query = "32MiB"
limit = "2GiB"
''')
        ontology = root / "ontology.json"
        ontology.write_text(json.dumps({"version": "1", "nodes": [
            {"label": "Event", "properties": ["at", "all"], "indexed_fields": ["at"]}],
            "edges": [{"type": "NEXT", "from": {"label": "Event"}, "to": {"label": "Event"},
                       "properties": ["at"]}]}))
        env = {k: v for k, v in os.environ.items() if not k.startswith("BRAINWIRE_")}
        subprocess.run([str(binary), "db", "create", "demo", "--ontology", str(ontology),
                        "--config", str(config)], env=env, check=True, capture_output=True)

        def serve(check):
            with (root / "server.log").open("a") as log:
                process = subprocess.Popen([str(binary), "serve", "--config", str(config)],
                                           env=env, stdout=log, stderr=log)
                try:
                    with GraphDatabase.driver(f"bolt://127.0.0.1:{port}", auth=None,
                                              max_transaction_retry_time=0) as driver:
                        for attempt in range(100):
                            try:
                                driver.verify_connectivity()
                                break
                            except Exception:
                                assert process.poll() is None and attempt < 99, "server did not start"
                                time.sleep(0.1)
                        with driver.session(database="demo") as session:
                            check(driver, session)
                        seconds_of_offsets(port)
                finally:
                    process.terminate()
                    process.wait(timeout=30)

        def read_back(session):
            rows = session.run("MATCH (e:Event) WHERE e.i IS NOT NULL OPTIONAL MATCH (e)-[r:NEXT]->() "
                               "RETURN e.i AS i, e.at AS at, e.all AS all, r.at AS on_edge ORDER BY e.entity_id").data()
            assert len(rows) == 3 * len(VALUES), len(rows)
            for row in rows:
                want = VALUES[row["i"]]
                same(row["at"], want)
                same(row["all"]["deep"][0], want)
                same(row["on_edge"], want)
            for i, value in enumerate(VALUES):
                found = session.run("MATCH (e:Event {at: $v}) RETURN collect(DISTINCT e.i) AS i, count(*) AS n",
                                    v=value).single()
                assert found["i"] == [i] and found["n"] == 3, (value, found)
            day = session.run("MATCH (e:Event) WHERE e.at >= date('2000-01-01') RETURN count(*) AS n").single()["n"]
            assert day == 3, day

        def write(driver, session):
            # First: a bulk load wants labels with no nodes.
            bulk = session.run("CALL db.bulk.begin(['Event'], ['NEXT']) YIELD session").single()["session"]
            session.run("CALL db.bulk.nodes($s, 'Event', $rows)", s=bulk, rows=[
                {"key": f"bulk-{i}", "props": {"i": i, "at": v, "all": {"deep": [v]}}}
                for i, v in enumerate(VALUES)]).consume()
            session.run("CALL db.bulk.edges($s, 'NEXT', 'Event', 'Event', $rows)", s=bulk, rows=[
                {"src": f"bulk-{i}", "dst": f"bulk-{i}", "props": {"at": v}}
                for i, v in enumerate(VALUES)]).consume()
            session.run("CALL db.bulk.publish($s)", s=bulk).consume()
            for i, value in enumerate(VALUES):
                session.run("CREATE (e:Event {entity_id: $id, i: $i, at: $v, all: {deep: [$v]}}) "
                            "CREATE (e)-[:NEXT {at: $v}]->(e)", id=f"query-{i}", i=i, v=value).consume()
            graph = GraphClient(driver, "demo")
            graph.load_nodes("Event", [{"entity_id": f"client-{i}", "i": i, "at": v, "all": {"deep": [v]}}
                                       for i, v in enumerate(VALUES)])
            graph.load_edges("Event", "NEXT", "Event", [
                {"source_id": f"client-{i}", "target_id": f"client-{i}", "at": v}
                for i, v in enumerate(VALUES)])
            # What the driver sends for the types of the standard library.
            native = PARIS.localize(datetime.datetime(2026, 7, 1, 12, 0, 0, 5))
            got = session.run("CREATE (e:Event {entity_id: 'native', v: $v, took: $d}) RETURN e.v AS v, e.took AS d",
                              v=native, d=datetime.timedelta(days=2, seconds=3)).single()
            assert got["v"].to_native() == native and str(got["v"].tzinfo) == "Europe/Paris", got
            assert got["d"] == Duration(days=2, seconds=3), got
            read_back(session)

        serve(write)
        serve(lambda driver, session: read_back(session))
        print(json.dumps({"status": "ok", "values": len(VALUES)}))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, default=ROOT / "target/debug/brainwire")
    run(parser.parse_args().binary.resolve(strict=True))
