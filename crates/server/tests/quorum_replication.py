"""Synthetic three-process quorum/partition/restart acceptance on owned loopback ports.

No host orchestration, shared store, external application data or remote deployment is touched.
The final check is offline audit/digest equality. `--chaos N` adds N rounds of faults under a
writer that never stops, with a log so small that voters fall behind it.
"""
import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
import copy
import hashlib
import json
import os
import random
from pathlib import Path
import secrets
import shutil
import socket
import socketserver
import statistics
import struct
import sys
import subprocess
import tempfile
import threading
import time
import uuid

MAX_FRAME = 8 << 20
MAX_LOG_BYTES = 1 << 30
CHAOS_LOG_BYTES = 2 << 20
SCHEMA = {"version": "1", "nodes": [
    {"label": "Page", "properties": ["title"], "indexed_fields": ["title"]},
    {"label": "ImportCheckpoint", "properties": ["next_offset", "sha256"]}],
    "edges": [
        {"type": "LINK", "from": {"label": "Page"}, "to": {"label": "Page"}, "properties": ["weight"]},
        {"type": "EVENT", "from": {"label": "Page"}, "to": {"label": "Page"},
         "properties": ["event_key", "summary"], "merge_key_fields": ["event_key"]}]}


def read_exact(stream, count):
    data = bytearray()
    while len(data) < count:
        part = stream.recv(count - len(data))
        if not part:
            raise EOFError("owned proxy peer closed")
        data.extend(part)
    return bytes(data)


def read_frame(stream):
    count = struct.unpack("!I", read_exact(stream, 4))[0]
    if not 1 <= count <= MAX_FRAME:
        raise ValueError("owned proxy frame exceeds its bound")
    return read_exact(stream, count)


def write_frame(stream, body):
    if not 1 <= len(body) <= MAX_FRAME:
        raise ValueError("owned proxy reply exceeds its bound")
    stream.sendall(struct.pack("!I", len(body)) + body)


class Faults:
    def __init__(self):
        self.lock = threading.Lock()
        self.isolated = set()
        self.status_only = set()

    def set(self, members):
        with self.lock:
            self.isolated = set(members)
            self.status_only = set()

    def set_status_only(self, members):
        with self.lock:
            self.isolated = set()
            self.status_only = set(members)

    def blocked(self, sender, recipient, method=None):
        with self.lock:
            if sender in self.isolated or recipient in self.isolated:
                return True
            return (sender in self.status_only or recipient in self.status_only) and method != "Status"


class Proxy:
    def __init__(self, member, backend, faults):
        permits = threading.BoundedSemaphore(64)

        class Handler(socketserver.BaseRequestHandler):
            def handle(handler):
                if not permits.acquire(blocking=False):
                    return
                upstream = None
                try:
                    # Peers reuse connections, so forward frames until either side
                    # closes; a blocked frame drops both connections, as a partition.
                    handler.request.settimeout(35)
                    while True:
                        body = read_frame(handler.request)
                        envelope = json.loads(body)
                        payload = envelope.get("payload")
                        if isinstance(payload, str):
                            method = payload
                        elif isinstance(payload, dict):
                            method = next(iter(payload), None)
                        else:
                            method = None
                        if envelope.get("recipient") != member or faults.blocked(envelope.get("sender"), member, method):
                            return
                        if upstream is None:
                            upstream = socket.create_connection(backend, timeout=2)
                            upstream.settimeout(25)
                        write_frame(upstream, body)
                        reply = read_frame(upstream)
                        if faults.blocked(envelope.get("sender"), member, method):
                            return
                        write_frame(handler.request, reply)
                        if reply == b'"SnapshotFollows"' or b'"payload":"SnapshotFollows"' in reply:
                            # From here on the backend sends files, not frames.
                            while part := upstream.recv(1 << 16):
                                if faults.blocked(envelope.get("sender"), member, method):
                                    return
                                handler.request.sendall(part)
                            return
                except (OSError, EOFError, ValueError, TypeError, AttributeError):
                    pass  # Never print envelopes: they contain the private peer token.
                finally:
                    if upstream is not None:
                        upstream.close()
                    permits.release()

        class Server(socketserver.ThreadingTCPServer):
            allow_reuse_address = False
            daemon_threads = False
            block_on_close = True

        self.server = Server(("127.0.0.1", 0), Handler)
        self.address = "%s:%s" % self.server.server_address
        self.closed = False
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()

    def close(self):
        if self.closed:
            return
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(timeout=2)
        if self.thread.is_alive():
            raise RuntimeError("owned fault proxy did not stop")
        self.closed = True


def port():
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        return listener.getsockname()[1]


def check_capacity(status, max_log_bytes=MAX_LOG_BYTES):
    assert status["max_log_bytes"] == max_log_bytes
    # One entry may pass the limit; writes wait there and the log is cut.
    assert type(status["log_bytes"]) is int and 0 <= status["log_bytes"] <= max_log_bytes + (4 << 20)
    assert type(status["log_remaining_bytes"]) is int
    assert status["log_remaining_bytes"] == max(0, max_log_bytes - status["log_bytes"])


def check_inspection(sample, unavailable=None, max_log_bytes=MAX_LOG_BYTES):
    assert sample["kind"] == "diagnostic_sample"
    assert sample["scope"] == "independent status samples; not a quorum or write/read readiness proof"
    assert sample["configured_max_log_bytes"] == max_log_bytes
    complete = unavailable is None
    assert sample["complete"] is complete and sample["all_initialized"] is complete
    for key in ("retained_log_cap_agreement", "configured_log_cap_agreement"):
        assert sample[key] is (True if complete else None)
    members = sample["members"]
    assert len(members) == 3 and {item["node_id"] for item in members} == {1, 2, 3}
    indexes = []
    for item in members:
        assert type(item["response_time_ms"]) in (int, float) and item["response_time_ms"] >= 0
        if item["node_id"] == unavailable:
            assert item["diagnostic"] == "unavailable" and item["status"] is None
        else:
            assert item["diagnostic"] == "sampled" and item["initialized"] is True
            assert item["status"]["node_id"] == item["node_id"]
            check_capacity(item["status"], max_log_bytes)
            indexes.append((item["status"]["committed_index"], item["status"]["last_applied"]))
    progress = sample["replication_progress"]
    if unavailable is not None or any(index is None for pair in indexes for index in pair):
        assert progress is None
    else:
        assert progress["basis"].startswith("concurrent independent samples")
        for name, values in (("committed_index", [pair[0] for pair in indexes]),
                             ("applied_index", [pair[1] for pair in indexes])):
            assert progress[name] == {"min": min(values), "max": max(values),
                                      "spread": max(values) - min(values)}
        for item in members:
            assert item["committed_index_lag"] == progress["committed_index"]["max"] - item["status"]["committed_index"]
            assert item["applied_index_lag"] == progress["applied_index"]["max"] - item["status"]["last_applied"]


def self_check():
    valid = {"max_log_bytes": MAX_LOG_BYTES, "log_bytes": 123, "log_remaining_bytes": MAX_LOG_BYTES - 123}
    check_capacity(valid)
    check_capacity({"max_log_bytes": 1 << 20, "log_bytes": 123,
                    "log_remaining_bytes": (1 << 20) - 123}, 1 << 20)
    for field, value in (("max_log_bytes", 0), ("log_bytes", -1), ("log_remaining_bytes", MAX_LOG_BYTES), ("log_bytes", True)):
        invalid = {**valid, field: value}
        try:
            check_capacity(invalid)
        except AssertionError:
            pass
        else:
            raise AssertionError("invalid capacity sample accepted")
    inspection = {"kind": "diagnostic_sample", "scope": "independent status samples; not a quorum or write/read readiness proof",
        "configured_max_log_bytes": MAX_LOG_BYTES, "complete": True, "all_initialized": True,
        "retained_log_cap_agreement": True, "configured_log_cap_agreement": True,
        "members": [{"node_id": member, "response_time_ms": 1.0,
                     "diagnostic": "sampled", "initialized": True,
                     "status": {**valid, "node_id": member,
                                "committed_index": 10 + member,
                                "last_applied": 9 + member},
                     "committed_index_lag": 3 - member,
                     "applied_index_lag": 3 - member}
                    for member in (1, 2, 3)],
        "replication_progress": {
            "basis": "concurrent independent samples; not an atomic snapshot or readiness proof",
            "committed_index": {"min": 11, "max": 13, "spread": 2},
            "applied_index": {"min": 10, "max": 12, "spread": 2}}}
    check_inspection(inspection)
    no_indexes = json.loads(json.dumps(inspection))
    no_indexes["replication_progress"] = None
    for member in no_indexes["members"]:
        member["status"]["committed_index"] = None
        member["status"]["last_applied"] = None
        member.pop("committed_index_lag")
        member.pop("applied_index_lag")
    check_inspection(no_indexes)
    incomplete = json.loads(json.dumps(inspection))
    incomplete.update(complete=False, all_initialized=False, retained_log_cap_agreement=None, configured_log_cap_agreement=None)
    incomplete["replication_progress"] = None
    incomplete["members"][1] = {"node_id": 2, "response_time_ms": 5.0,
                                 "diagnostic": "unavailable", "status": None}
    check_inspection(incomplete, unavailable=2)
    for field, value in (("complete", True), ("retained_log_cap_agreement", True)):
        try:
            check_inspection({**incomplete, field: value}, unavailable=2)
        except AssertionError:
            pass
        else:
            raise AssertionError("incomplete inspection claim accepted")
    listener = socket.socket()
    listener.bind(("127.0.0.1", 0))
    listener.listen()
    listener.settimeout(2)
    calls = []

    def backend():
        with listener.accept()[0] as stream:
            stream.settimeout(2)
            calls.append(json.loads(read_frame(stream))["sender"])
            write_frame(stream, b'{"Status":{"leader":2}}')

    thread = threading.Thread(target=backend)
    thread.start()
    faults = Faults()
    faults.set_status_only({1})
    assert not faults.blocked(2, 1, "Status")
    assert faults.blocked(2, 1, "AppendEntries")
    faults.set(set())
    proxy = Proxy(1, listener.getsockname(), faults)
    try:
        envelope = json.dumps({"sender": 2, "recipient": 1, "token": "private-test-token", "payload": "Status"}).encode()
        address = proxy.server.server_address
        with socket.create_connection(address, timeout=2) as client:
            write_frame(client, envelope)
            assert json.loads(read_frame(client)) == {"Status": {"leader": 2}}
        for isolated in ({1}, {2}):
            faults.set(isolated)
            with socket.create_connection(address, timeout=2) as client:
                write_frame(client, envelope)
                assert client.recv(1) == b""
        faults.set(set())
        with socket.create_connection(address, timeout=2) as client:
            client.sendall(struct.pack("!I", MAX_FRAME + 1))
            assert client.recv(1) == b""
        thread.join(timeout=2)
        assert not thread.is_alive() and calls == [2]
    finally:
        proxy.close()
        listener.close()
    return {"self_check": "PASS", "runtime_exercised": False,
        "checks": ["bounded peer proxy forwards one frame", "isolation blocks sender and recipient", "status-only fault passes diagnostics but blocks consensus traffic", "oversized header refused before body allocation", "capacity sample rejects mismatched limit/remaining and invalid counters", "replication lag is derived only when all initialized voter indexes are present", "incomplete inspect cannot claim completeness or capacity agreement"]}


def run(binary, rows, chaos_rounds=0):
    from neo4j import GraphDatabase, READ_ACCESS, __version__ as driver_version
    from neo4j.exceptions import Neo4jError, ServiceUnavailable, SessionExpired
    sys.path.insert(0, str(Path(__file__).resolve().parents[3]))
    from examples.python.client import GraphClient, request_key as build_request_key
    if not 4 <= rows <= 500 or rows % 2:
        raise ValueError("rows must be even and between 4 and 500")
    max_log_bytes = CHAOS_LOG_BYTES if chaos_rounds else MAX_LOG_BYTES
    binary = binary.resolve(strict=True)
    report = {"binary_sha256": hashlib.sha256(binary.read_bytes()).hexdigest(), "driver": driver_version,
              "rows": rows, "synthetic": True, "checks": [], "scope": "three independent native processes on loopback; not a machine-loss or TLS qualification"}
    faults = Faults()
    processes = {}
    logs = {}
    proxies = []
    tokens = {name: secrets.token_hex(32) for name in ("writer", "alice", "plain-writer")}
    environment = {key: value for key, value in os.environ.items() if not key.startswith("BRAINWIRE_")}
    cluster_id = "acceptance-" + uuid.uuid4().hex

    with tempfile.TemporaryDirectory(prefix="brainwire-quorum-") as folder, ExitStack() as resources:
        root = Path(folder)
        peer_token = root / "peer-token"
        peer_token.write_text(secrets.token_hex(32) + "\n")
        peer_token.chmod(0o600)
        policy = root / "policy.json"
        policy.write_text(json.dumps({"principals": [
            {"id": "writer", "token_sha256": hashlib.sha256(tokens["writer"].encode()).hexdigest(),
             "graphs": {"pages": "write", "aux": "write", "seeded": "write"}, "instance_admin": True},
            {"id": "plain-writer", "token_sha256": hashlib.sha256(tokens["plain-writer"].encode()).hexdigest(),
             "graphs": {"pages": "write", "aux": "write"}, "instance_admin": False},
            {"id": "alice", "token_sha256": hashlib.sha256(tokens["alice"].encode()).hexdigest(),
             "graphs": {"pages": "read", "aux": "read"}, "instance_admin": False,
             "node_visibility": {"principals": ["alice"]}}]}))
        policy.chmod(0o600)
        schema_path = root / "schema.json"
        schema_path.write_text(json.dumps(SCHEMA))
        graphs = root / "graphs.json"
        graphs.write_text(json.dumps({"pages": SCHEMA}))
        backend_ports = {member: port() for member in (1, 2, 3)}
        bolt_ports = {member: port() for member in (1, 2, 3)}
        for member in (1, 2, 3):
            proxy = Proxy(member, ("127.0.0.1", backend_ports[member]), faults)
            resources.callback(proxy.close)
            proxies.append(proxy)
        configs = {}
        servers = {}
        for member in (1, 2, 3):
            directory = root / str(member)
            directory.mkdir()
            servers[member] = directory / "server.toml"
            servers[member].write_text(
                f'[server]\nlisten="127.0.0.1:{bolt_ports[member]}"\ndata_dir={json.dumps(str(directory / "data"))}\n'
                f'default_database="pages"\nauth_file={json.dumps(str(policy))}\n'
                'max_message="8MiB"\nmax_decoded_message="16MiB"\nquery_timeout_ms=10000\nio_timeout_ms=300000\n'
                '[memory]\ncache="64MiB"\nmemtables="16MiB"\nquery="64MiB"\n')
            configs[member] = directory / "cluster.toml"
            configs[member].write_text(
                f'node_id={member}\ncluster_id="{cluster_id}"\nlisten="127.0.0.1:{backend_ports[member]}"\n'
                f'token_file={json.dumps(str(peer_token))}\nmax_log_bytes={max_log_bytes}\n' +
                "".join(f'[[peers]]\nid={index}\naddress="{proxy.address}"\n' for index, proxy in enumerate(proxies, 1)))

        def redact(text):
            for token in [*tokens.values(), peer_token.read_text().strip()]:
                text = text.replace(token, "[redacted]")
            return text

        def command(member, *arguments, check=True, timeout=20):
            result = subprocess.run([str(binary), "cluster", "--cluster-config", str(configs[member]), *arguments],
                env=environment, capture_output=True, text=True, timeout=timeout)
            if check and result.returncode:
                raise RuntimeError(redact(result.stderr))
            return result

        def status(member):
            return json.loads(command(member, "status", timeout=8).stdout)["Status"]

        def probe(member, kind, success):
            result = command(member, "probe", "--kind", kind, check=False)
            sample = json.loads(result.stdout)
            assert sample["kind"] == "raft_probe" and sample["node_id"] == member
            assert sample["probe_kind"] == kind and sample["success"] is success
            assert sample["scope"] == "Raft only; does not verify graphs, Bolt authentication, or future writes"
            assert (result.returncode == 0) is success
            return sample

        def start(member):
            log = (root / str(member) / "server.log").open("ab")
            logs.setdefault(member, []).append(log)
            processes[member] = subprocess.Popen([str(binary), "serve", "--config", str(servers[member]),
                "--cluster-config", str(configs[member])], env=environment, stdout=log, stderr=log)
            deadline = time.monotonic() + 20
            while time.monotonic() < deadline:
                if processes[member].poll() is not None:
                    raise RuntimeError(redact((root / str(member) / "server.log").read_text()))
                try:
                    status(member)
                    return
                except (RuntimeError, OSError, ValueError, subprocess.TimeoutExpired):
                    time.sleep(0.1)
            raise RuntimeError("owned replica did not start")

        def stop(member, kill=True):
            process = processes.pop(member, None)
            if process is not None and process.poll() is None:
                process.kill() if kill else process.terminate()
                try:
                    process.wait(timeout=15)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait(timeout=5)

        def leader(members=(1, 2, 3), excluded=(), timeout=30):
            deadline = time.monotonic() + timeout
            while time.monotonic() < deadline:
                candidates = []
                for member in members:
                    if member in excluded or member not in processes:
                        continue
                    try:
                        info = status(member)
                        candidates.append(info.get("leader"))
                        if info.get("leader") == member and info.get("state") == "Leader":
                            return member
                    except (RuntimeError, OSError, ValueError, subprocess.TimeoutExpired):
                        pass
                time.sleep(0.2)
            raise RuntimeError("majority did not elect an available leader")

        def driver(member, principal="writer"):
            return GraphDatabase.driver(f"bolt://127.0.0.1:{bolt_ports[member]}", auth=(principal, tokens[principal]),
                connection_timeout=2, connection_acquisition_timeout=4, max_transaction_retry_time=0)

        def query(member, text, graph="pages", principal="writer", **parameters):
            with driver(member, principal) as client:
                with client.session(database=graph, default_access_mode=READ_ACCESS if principal == "alice" else "WRITE") as session:
                    return session.run(text, parameters).data()

        def routed(member, principal="writer"):
            uri = f"neo4j://127.0.0.1:{bolt_ports[member]}"
            with GraphDatabase.driver(uri, auth=(principal, tokens[principal]), connection_timeout=2,
                    connection_acquisition_timeout=4, max_transaction_retry_time=0) as client:
                with client.session(database="pages") as session:
                    return session.run("RETURN 1 AS n").data()

        def events(member):
            return query(member, "MATCH (:Page {entity_id:'page-0'})-[r:EVENT]->(:Page {entity_id:'page-2'}) "
                "RETURN r.event_key AS key, r.summary AS summary, elementId(r) AS id ORDER BY key")

        def event(member, key, summary):
            query(member, "MATCH (a:Page {entity_id:'page-0'}), (b:Page {entity_id:'page-2'}) "
                "MERGE (a)-[r:EVENT {event_key:$key}]->(b) SET r.summary=$summary", key=key, summary=summary)

        def refused(member, text, principal="writer"):
            try:
                query(member, text, principal=principal)
            except (Neo4jError, ServiceUnavailable, SessionExpired, OSError):
                return
            raise AssertionError("isolated/follower operation acknowledged unexpectedly")

        def caught_up(timeout=30):
            snapshots = []
            deadline = time.monotonic() + timeout
            while time.monotonic() < deadline:
                try:
                    snapshots = [status(member) for member in (1, 2, 3)]
                    committed = [item.get("committed_index") or 0 for item in snapshots]
                    applied = [item.get("last_applied") or 0 for item in snapshots]
                    if committed[0] and len(set(committed)) == 1 and applied == committed:
                        return snapshots
                except (RuntimeError, OSError, ValueError, subprocess.TimeoutExpired):
                    pass
                time.sleep(0.2)
            raise RuntimeError(f"all owned replicas did not catch up: {snapshots}")

        def alice_sees(member):
            """Reads of a restricted principal; hidden nodes must not show in any of them."""
            return [query(member, text, graph=graph, principal="alice") for graph, text in (
                ("pages", "MATCH (p:Page) RETURN count(*) AS n"),
                ("pages", "MATCH (p:Page) RETURN p.entity_id AS id, p.title AS title, elementId(p) AS shown ORDER BY id"),
                ("pages", "MATCH (a:Page)-[r:LINK]->(b:Page) RETURN a.entity_id AS a, b.entity_id AS b, elementId(r) AS shown ORDER BY a, b"),
                ("pages", "MATCH (:Page {entity_id:'page-0'})-[r:EVENT]->(b:Page) RETURN r.event_key AS key, b.entity_id AS b ORDER BY key"),
                ("pages", "MATCH (p:Page {entity_id:'page-1'}) RETURN p.title AS title"),
                ("aux", "MATCH (p:Page) RETURN p.entity_id AS id"))]

        def make_leader(wanted):
            for _ in range(6):
                now = leader()
                if now == wanted:
                    return
                third = 6 - now - wanted
                stop(third)
                stop(now, kill=False)
                start(third)
                start(now)
                caught_up()
            raise RuntimeError("the wanted voter never led")

        def chaos(rounds):
            for member in list(processes):
                stop(member, kill=False)
            for member in (1, 2, 3):
                text = configs[member].read_text()
                for index, proxy in enumerate(proxies, 1):
                    text = text.replace(f'address="{proxy.address}"\n',
                        f'address="{proxy.address}"\nbolt_address="127.0.0.1:{bolt_ports[index]}"\n')
                configs[member].write_text(text)
                start(member)
            current = leader()
            caught_up()
            follower = next(member for member in (1, 2, 3) if member != current)
            assert routed(follower) == [{"n": 1}], "a follower did not route to the leader"
            assert query(current, "MATCH (p:Page) RETURN count(*) AS n", graph="seeded") == [{"n": 5000}]
            query(current, "CREATE (:Page {entity_id:'after-load', title:'new'})", graph="seeded")
            report["checks"].append("three voters start from copies of one standalone graph with 5,000 nodes and write to it; with bolt_address a follower routes to the leader")
            query(current, "CREATE (:ImportCheckpoint {entity_id:'counter', next_offset:0})")

            stopping = threading.Event()
            title = "x" * (4 << 10)
            acked, acks, uncertain, failed, stale = [], [], [], [], []
            reads, reads_cut = [0], [0]
            latest = [0]

            def anywhere():
                # What an application has: one address and managed transactions.
                return GraphDatabase.driver(f"neo4j://127.0.0.1:{bolt_ports[follower]}", auth=("writer", tokens["writer"]),
                    connection_timeout=2, connection_acquisition_timeout=10, max_transaction_retry_time=60)

            def write(tx, name):
                tx.run("MERGE (p:Page {entity_id:$id}) SET p.title=$title", id=name, title=title).consume()
                tx.run("MATCH (a:Page {entity_id:'page-0'}) MATCH (b:Page {entity_id:$id}) MERGE (a)-[:LINK]->(b)", id=name).consume()
                # A transaction that is applied twice counts twice.
                return tx.run("MATCH (c:ImportCheckpoint {entity_id:'counter'}) SET c.next_offset = c.next_offset + 1 "
                    "RETURN c.next_offset AS n").single()["n"]

            def writer():
                with anywhere() as client, client.session(database="pages") as session:
                    number = 0
                    while not stopping.is_set():
                        number += 1
                        name = f"w-{number}"
                        try:
                            value = session.execute_write(write, name)
                        except (Neo4jError, ServiceUnavailable, SessionExpired, OSError) as error:
                            code = getattr(error, "code", None) or type(error).__name__
                            known = code in ("IncompleteCommit", "Neo.ClientError.Transaction.CommitOutcomeUnknown")
                            (uncertain if known else failed).append((name, code))
                        else:
                            latest[0] = value
                            acked.append(name)
                            acks.append(time.monotonic())

            def reader():
                with anywhere() as client, client.session(database="pages") as session:
                    while not stopping.is_set():
                        floor = latest[0]
                        try:
                            value = session.execute_read(lambda tx: tx.run(
                                "MATCH (c:ImportCheckpoint {entity_id:'counter'}) RETURN c.next_offset AS n").single()["n"])
                        except (Neo4jError, ServiceUnavailable, SessionExpired, OSError) as error:
                            # A driver does not repeat a COMMIT it got no answer to, not even of a read.
                            if type(error).__name__ == "IncompleteCommit":
                                reads_cut[0] += 1
                            else:
                                failed.append(("read", getattr(error, "code", None) or type(error).__name__))
                            continue
                        reads[0] += 1
                        if value < floor:
                            stale.append((floor, value))
                        time.sleep(0.005)

            def flowing(count=25):
                goal, deadline = len(acked) + count, time.monotonic() + 90
                while len(acked) < goal:
                    assert time.monotonic() < deadline, "writes did not go on"
                    time.sleep(0.05)

            def rejoined(member):
                goal, deadline = status(leader())["last_applied"], time.monotonic() + 90
                while (status(member)["last_applied"] or 0) < goal:
                    assert time.monotonic() < deadline, f"voter {member} did not catch up"
                    time.sleep(0.1)

            def snapshots_begun(member):
                return (root / str(member) / "server.log").read_text(errors="replace").count("too far behind for the log")

            def change_ontology():
                """Drops the index on titles or builds it again; asks until it is known that it was done."""
                changes.append(f"change-{len(changes) + 1}")
                ontology = copy.deepcopy(SCHEMA)
                ontology["nodes"][0]["indexed_fields"] = ["title"] if len(changes) % 2 == 0 else []
                ontology["nodes"].append({"label": f"Extra{len(changes)}", "properties": ["name"]})
                path = root / f"{changes[-1]}.json"
                path.write_text(json.dumps(ontology))
                deadline = time.monotonic() + 60
                while True:
                    asked = command(random.choice((1, 2, 3)), "ontology", "--graph", "pages", "--ontology", str(path),
                        "--request-id", changes[-1], check=False)
                    if asked.returncode == 0:
                        return
                    assert time.monotonic() < deadline, asked.stderr
                    changes_repeated[0] += 1
                    time.sleep(0.1)

            changes, changes_repeated = [], [0]
            version = query(current, "CALL db.schema() YIELD version RETURN version")[0]["version"]
            changer = resources.enter_context(ThreadPoolExecutor(1))

            def during_a_change(action):
                def both(current):
                    changing = changer.submit(change_ontology)
                    time.sleep(random.uniform(0, 0.15))
                    action(current)
                    changing.result()
                return both

            faults_seen = []

            def fault(kind, action):
                flowing()
                current = leader()
                began = time.monotonic()
                action(current)
                flowing()
                faults_seen.append((kind, began, time.monotonic()))
                return current

            def cut_off(current):
                faults.set({current})
                time.sleep(4)
                faults.set(set())

            threads = [threading.Thread(target=writer), threading.Thread(target=reader)]
            for thread in threads:
                thread.start()
            installed = 0
            try:
                for turn in range(rounds):
                    fault("ontology changed", lambda current: change_ontology())
                    killed = fault("leader killed with SIGKILL", during_a_change(stop))
                    start(killed)
                    rejoined(killed)
                    fault("leader cut off for 4 s", during_a_change(cut_off))
                    caught_leader = leader()
                    rejoined(next(member for member in (1, 2, 3) if member != caught_leader))
                    left = fault("leader stopped with SIGTERM", lambda current: stop(current, kill=False))
                    start(left)
                    rejoined(left)

                    # A voter that is away until the log no longer holds what it misses.
                    away = next(member for member in (1, 2, 3) if member != leader())
                    known, before = status(away)["last_log_index"], snapshots_begun(away)
                    stop(away)
                    change_ontology()
                    deadline = time.monotonic() + 120
                    while (status(leader())["purged_index"] or 0) <= known:
                        assert time.monotonic() < deadline, "the log was not cut"
                        time.sleep(0.1)
                    began = time.monotonic()
                    for _ in range(3):
                        # Killed at some point of the copy or of the installation.
                        start(away)
                        time.sleep(random.uniform(0, 0.4))
                        stop(away)
                    start(away)
                    rejoined(away)
                    faults_seen.append(("voter behind the log copies the leader", began, time.monotonic()))
                    installed += snapshots_begun(away) - before
                    assert snapshots_begun(away) > before, "the voter came back without a snapshot"

                    # A disk is lost, a leader's in every second round.
                    lost = fault("leader lost with its disk", stop) if turn % 2 == 0 else \
                        next(member for member in (1, 2, 3) if member != leader())
                    stop(lost)
                    data = root / str(lost) / "data"
                    shutil.rmtree(data)
                    refused_start = subprocess.run([str(binary), "serve", "--config", str(servers[lost]),
                        "--cluster-config", str(configs[lost])], env=environment, capture_output=True, timeout=15)
                    assert refused_start.returncode, "a voter without its disk started"
                    began = time.monotonic()
                    changing = changer.submit(change_ontology)
                    replaced = json.loads(command(lost, "replace", "--config", str(servers[lost]), timeout=60).stdout)
                    changing.result()
                    assert replaced["status"] == "replaced" and replaced["node_id"] == lost
                    report.setdefault("replace_seconds", []).append(round(time.monotonic() - began, 3))
                    assert command(lost, "replace", "--config", str(servers[lost]), check=False).returncode, \
                        "a voter with its data was replaced"
                    start(lost)
                    rejoined(lost)
                    faults_seen.append(("voter without its disk copies the leader", began, time.monotonic()))
                flowing()
            finally:
                stopping.set()
                faults.set(set())
                for thread in threads:
                    thread.join(timeout=90)
            assert not any(thread.is_alive() for thread in threads)
            samples = caught_up(timeout=60)
            current = leader()
            present = {row["id"] for row in query(current, "MATCH (p:Page) RETURN p.entity_id AS id") if row["id"].startswith("w-")}
            counted = query(current, "MATCH (c:ImportCheckpoint {entity_id:'counter'}) RETURN c.next_offset AS n")[0]["n"]
            changed = query(current, "CALL db.schema() YIELD version, nodes RETURN version, nodes")[0]
            pauses = {}
            for kind, began, ended in faults_seen:
                near = [at for at in acks if at <= ended]
                pauses.setdefault(kind, []).append(max(after - before for before, after in zip(near, near[1:]) if after >= began))
            every = [pause for values in pauses.values() for pause in values]
            report["chaos"] = {"rounds": rounds, "acknowledged_writes": len(acked), "reads": reads[0],
                "reads_cut_at_commit": reads_cut[0],
                "unknown_outcomes": uncertain, "failed": failed, "stale_reads": stale,
                "lost": sorted(set(acked) - present), "counted_minus_present": counted - len(present),
                # A batch is written as a JSON list of numbers: four bytes for each one of the title.
                "written_log_bytes_at_least": 4 * len(present) * len(title), "log_cap_bytes": max_log_bytes,
                "final_log": [{key: item[key] for key in ("node_id", "log_bytes", "purged_index")} for item in samples],
                "snapshots_begun": installed,
                "ontology_changes": len(changes), "asked_again": changes_repeated[0],
                "catalog_versions": changed["version"] - version,
                "write_pause_seconds": {kind: {"runs": len(values), "median": round(statistics.median(values), 3),
                    "worst": round(max(values), 3)} for kind, values in {**pauses, "all": every}.items()}}
            assert not stale and not report["chaos"]["lost"], report["chaos"]
            assert counted == len(present), "a transaction was applied twice or in part"
            assert present <= set(acked) | {name for name, _ in uncertain + failed}
            assert not failed, failed
            assert changed["version"] - version == len(changes), "an ontology change was lost or applied twice"
            assert {f"Extra{n + 1}" for n in range(len(changes))} <= {node["label"] for node in changed["nodes"]}
            assert report["chaos"]["written_log_bytes_at_least"] > 3 * max_log_bytes
            for item in samples:
                check_capacity(item, max_log_bytes)
                assert item["purged_index"]
            report["checks"].append("the ontology changes through the group during each fault, each change once")
            report["checks"].append("under a writer that never stops: leaders killed, cut off, stopped and wiped, voters behind the log; no acknowledged write lost, none applied twice, no stale read, the log stays at its limit")
            answers = {}
            for member in (1, 2, 3):
                make_leader(member)
                answers[member] = alice_sees(member)
                kept = json.loads(command(member, "request", "--id", report["request_key"]).stdout)
                assert kept == report["request_outcome"], "a copied voter forgot a request"
            assert answers[1] == answers[2] == answers[3], "a restricted reader's answers depend on the leader"
            assert answers[1][0][0]["n"] == len(answers[1][1]) and answers[1][0][0]["n"] > 0
            assert not any(row["id"].startswith("w-") for row in answers[1][1]) and answers[1][4] == []
            report["checks"].append("a restricted reader gets the same rows and shown ids with each voter as the leader; hidden nodes in none")

        pending_resources = []
        try:
            seeded = []
            if chaos_rounds:
                # A standalone load that every voter starts from.
                loaded = root / "standalone" / "seeded"
                loaded.parent.mkdir()
                subprocess.run([str(binary), "cypher", "--database", str(loaded), "--ontology", str(schema_path),
                    "--query", "UNWIND range(1, 5000) AS i CREATE (:Page {entity_id:'seed-' + toString(i), title:'loaded'})"],
                    env=environment, check=True, capture_output=True, timeout=60)
                seeded = ["--from", str(loaded.parent)]
            for member in (1, 2, 3):
                command(member, "provision", "--config", str(servers[member]), *seeded, timeout=60)
                start(member)
            if chaos_rounds:
                seeds = json.loads((root / "1" / "data" / ".brainwire-seeds.json").read_text())
                graphs.write_text(json.dumps({"pages": SCHEMA, **seeds}))
            report["checks"].append("each fresh owned voter explicitly provisioned once; restarts never provision or replace voter persistence")
            typed = {"version": "1", "nodes": [{"label": "Page", "properties": ["title"],
                     "property_types": {"title": "string"}}]}
            typed_ontology, typed_graphs = root / "typed.json", root / "typed-graphs.json"
            typed_ontology.write_text(json.dumps(typed))
            typed_graphs.write_text(json.dumps({"typed": typed}))
            rejected = command(1, "init", "--schemas", str(typed_graphs), check=False)
            assert rejected.returncode and "typed properties require standalone" in rejected.stderr
            initialized = json.loads(command(1, "init", "--schemas", str(graphs), "--request-id", "bootstrap").stdout)
            report["bootstrap"] = initialized
            current = leader()
            rejected = command(current, "create", "--graph", "typed", "--ontology", str(typed_ontology), check=False)
            assert rejected.returncode and "typed properties require standalone" in rejected.stderr
            assert all(not (root / str(member) / "data" / "typed").exists() for member in (1, 2, 3))
            report["checks"].append("typed ontologies are refused at bootstrap and online creation before graph materialization")
            created = json.loads(command(current, "create", "--graph", "aux", "--ontology", str(schema_path), "--request-id", "create-aux").stdout)
            report["create_aux"] = created
            batch = [{"id": f"page-{i}", "title": f"title-{i}"} for i in range(rows)]
            query(current, "UNWIND $rows AS row CREATE (p:Page {entity_id:row.id,title:row.title})", rows=batch)
            for index in range(rows):
                query(current, "CALL db.setNodeAcl({label:'Page',entityId:$id,allow:$allow}) YIELD updated RETURN updated",
                    id=f"page-{index}", allow=["alice" if index % 2 == 0 else "bob"])
            query(current, "MATCH (a:Page {entity_id:'page-0'}) MATCH (b:Page {entity_id:'page-2'}) MERGE (a)-[:LINK]->(b)")
            event(current, "opened", "first")
            event(current, "closed", "second")
            initial_events = events(current)
            assert [(item["key"], item["summary"]) for item in initial_events] == [("closed", "second"), ("opened", "first")]
            assert len({item["id"] for item in initial_events}) == 2, "keyed siblings share a physical identity"
            report["keyed_events_before_failover"] = initial_events
            query(current, "CREATE (c:ImportCheckpoint {entity_id:'source',next_offset:$offset,sha256:'fixture'})", offset=rows)
            query(current, "CREATE (p:Page {entity_id:'aux-1',title:'aux'})", graph="aux")
            query(current, "CALL db.setNodeAcl({label:'Page',entityId:'aux-1',allow:['alice']}) YIELD updated RETURN updated", graph="aux")
            assert query(current, "MATCH (p:Page) RETURN count(*) AS n", principal="alice") == [{"n": rows // 2}]
            assert query(current, "MATCH (p:Page) RETURN count(*) AS n", graph="aux", principal="alice") == [{"n": 1}]
            follower = next(member for member in (1, 2, 3) if member != current)
            refused(follower, "RETURN 1", principal="alice")
            assert routed(current) == [{"n": 1}]
            try:
                routed(follower)
            except (Neo4jError, ServiceUnavailable, SessionExpired, OSError):
                report["checks"].append("neo4j:// reaches the leader; a follower gives out no routing table")
            else:
                raise AssertionError("a follower gave out a routing table")
            report["local_probes"] = {"leader_readiness": probe(current, "readiness", True),
                "follower_liveness": probe(follower, "liveness", True),
                "follower_readiness": probe(follower, "readiness", False)}
            assert report["local_probes"]["follower_readiness"]["reason"] == "not_local_leader"
            report["checks"].append("local leader readiness passes quorum read barrier; follower liveness passes while follower readiness fails; probes explicitly cover Raft only")
            report["checks"].append("committed bootstrap/create register two graphs; indexed nodes and trusted ACL restrict Alice; follower BEGIN refused")

            faults.set_status_only({follower})
            try:
                time.sleep(0.15)
                for index in range(3):
                    query(current, "MATCH (p:Page {entity_id:'page-0'}) SET p.title=$title",
                          title=f"replication-lag-{index}")
                lag_inspection = json.loads(command(current, "inspect").stdout)
                check_inspection(lag_inspection, max_log_bytes=max_log_bytes)
                lagging_sample = next(item for item in lag_inspection["members"] if item["node_id"] == follower)
                assert lag_inspection["complete"] and lag_inspection["all_initialized"]
                assert max(lagging_sample["committed_index_lag"], lagging_sample["applied_index_lag"]) > 0
                report["inspection_replication_lag"] = lag_inspection
            finally:
                faults.set(set())
            lag_recovered = caught_up()
            assert len({item["committed_index"] for item in lag_recovered}) == 1
            assert len({item["last_applied"] for item in lag_recovered}) == 1
            report["replication_lag_recovered_status"] = lag_recovered
            current = leader()
            query(current, "MATCH (p:Page {entity_id:'page-0'}) SET p.title='title-0'")
            caught_up()
            report["checks"].append("live inspect identifies a reachable follower with blocked replication and reports its sampled committed/applied lag; healing catches it up")

            pending_driver = driver(current)
            pending_resources = [pending_driver]
            pending_session = pending_driver.session(database="pages")
            pending_resources.insert(0, pending_session)
            pending = pending_session.begin_transaction(metadata={"brainwire_request_id": "old-leader-staged"})
            pending_resources.insert(0, pending)
            pending.run("CREATE (p:Page {entity_id:'old-uncommitted',title:'pending'})").consume()
            pending.run("MATCH (p:Page {entity_id:'page-0'}) SET p.title='old-uncommitted-index'").consume()
            old = current
            faults.set({old})
            majority = tuple(member for member in (1, 2, 3) if member != old)
            current = leader(majority, excluded=(old,))
            assert current != old
            query(current, "CREATE (p:Page {entity_id:'majority-ack',title:'majority'})")
            query(current, "CALL db.setNodeAcl({label:'Page',entityId:'majority-ack',allow:['alice']}) YIELD updated RETURN updated")
            query(current, "MATCH (a:Page {entity_id:'majority-ack'}) MATCH (b:Page {entity_id:'page-0'}) MERGE (a)-[:LINK]->(b)")
            try:
                pending.commit()
            except (Neo4jError, ServiceUnavailable, SessionExpired, OSError):
                pass
            else:
                raise AssertionError("partitioned old leader acknowledged staged COMMIT")
            for resource in pending_resources:
                try:
                    resource.close()
                except (Neo4jError, ServiceUnavailable, SessionExpired, OSError):
                    pass
            pending_resources = []
            refused(old, "MATCH (p:Page) RETURN count(*) AS n", principal="alice")
            report["checks"].append("symmetric old-leader partition: majority elects/writes; staged old COMMIT and old read barrier refuse acknowledgement")
            faults.set(set())
            report["post_heal_status"] = caught_up()
            for sample in report["post_heal_status"]:
                check_capacity(sample, max_log_bytes)
            report["inspection_healthy"] = json.loads(command(current, "inspect").stdout)
            check_inspection(report["inspection_healthy"], max_log_bytes=max_log_bytes)
            assert report["inspection_healthy"]["cluster_id"] == cluster_id
            report["checks"].append("healed three-voter status reports configured retained-log cap, exact remaining bytes and sampled committed/applied index lag; independent inspect samples do not imply quorum readiness")
            inspection_victim = next(member for member in (1, 2, 3) if member != current)
            stop(inspection_victim)
            try:
                inspection = command(current, "inspect", check=False)
                assert inspection.returncode != 0, "incomplete inspection exited successfully"
                report["inspection_incomplete"] = json.loads(inspection.stdout)
                report["inspection_incomplete_exit_code"] = inspection.returncode
                check_inspection(report["inspection_incomplete"], unavailable=inspection_victim, max_log_bytes=max_log_bytes)
                assert report["inspection_incomplete"]["cluster_id"] == cluster_id
            finally:
                start(inspection_victim)
            caught_up()
            report["checks"].append("one stopped voter is unavailable in incomplete inspect samples, agreements are unknown and CLI exits nonzero; original voter restarts")
            assert query(current, "MATCH (p:Page {entity_id:'old-uncommitted'}) RETURN p.entity_id AS id") == []
            assert query(current, "MATCH (p:Page {title:'title-0'}) RETURN p.entity_id AS id") == [{"id": "page-0"}]
            stop(current)
            killed = current
            current = leader(tuple(member for member in (1, 2, 3) if member != killed))
            assert events(current) == initial_events, "leader loss changed acknowledged keyed events"
            event(current, "opened", "updated-after-promotion")
            updated_events = events(current)
            assert [item["id"] for item in updated_events] == [item["id"] for item in initial_events]
            assert [(item["key"], item["summary"]) for item in updated_events] == [("closed", "second"), ("opened", "updated-after-promotion")]
            wider = copy.deepcopy(SCHEMA)
            wider["nodes"].append({"label": "Note", "properties": ["text"], "indexed_fields": ["text"]})
            schema_path.write_text(json.dumps(wider))
            follower = next(member for member in (1, 2, 3) if member not in (current, killed))
            changed = [json.loads(command(follower, "ontology", "--graph", "pages", "--ontology", str(schema_path),
                "--request-id", "wider").stdout) for _ in range(2)]
            assert changed[0]["Proposed"]["reply"] == changed[1]["Proposed"]["reply"] and "Applied" in changed[0]["Proposed"]["reply"]
            query(current, "CALL db.createRelationshipType('ABOUT', 'Note', 'Page')")
            query(current, "MATCH (p:Page {entity_id:'page-0'}) CREATE (:Note {entity_id:'n', text:'indexed'})-[:ABOUT]->(p)")
            assert query(current, "MATCH (n:Note {text:'indexed'})-[:ABOUT]->(p:Page) RETURN p.entity_id AS id") == [{"id": "page-0"}]
            typed_change = command(current, "ontology", "--graph", "pages", "--ontology", str(typed_ontology), check=False)
            assert typed_change.returncode and "typed properties require" in typed_change.stderr, typed_change.stderr
            report["checks"].append("cluster ontology and db.createRelationshipType change a graph through the group with one voter down; a repeated request changes nothing; the leader says why it refuses one")
            event(current, "promoted", "third")
            promoted_events = events(current)
            assert len(promoted_events) == 3 and len({item["id"] for item in promoted_events}) == 3, "promoted leader reused a relationship ID"
            query(current, "MATCH (:Page {entity_id:'page-0'})-[r:EVENT {event_key:'closed'}]->(:Page {entity_id:'page-2'}) DELETE r")
            retained_events = events(current)
            assert retained_events == [item for item in promoted_events if item["key"] != "closed"], "keyed delete changed another sibling"
            report["keyed_events_after_promotion"] = retained_events
            report["checks"].append("leader loss retains distinct keyed siblings; replay preserves physical identity, promoted allocation remains unique and selective deletion preserves other keys")
            assert query(current, "MATCH (p:Page) RETURN count(*) AS n") == [{"n": rows + 1}]
            assert query(current, "MATCH (p:Page) RETURN count(*) AS n", principal="alice") == [{"n": rows // 2 + 1}]
            assert query(current, "MATCH (c:ImportCheckpoint {entity_id:'source'}) RETURN c.next_offset AS offset") == [{"offset": rows}]
            assert query(current, "MATCH (p:Page) RETURN count(*) AS n", graph="aux") == [{"n": 1}]
            query(current, "CREATE (p:Page {entity_id:'after-promotion',title:'promoted'})")
            start(killed)
            caught_up()
            report["checks"].append("new leader killed after acknowledged writes; promotion preserves nodes/index/ACL/cursor and allocates another unique node")
            stopped = [member for member in (1, 2, 3) if member != current]
            for member in stopped:
                stop(member)
            refused(current, "CREATE (p:Page {entity_id:'no-quorum'})")
            refused(current, "MATCH (p:Page) RETURN count(*) AS n", principal="alice")
            report["local_probes"]["no_quorum_readiness"] = probe(current, "readiness", False)
            for member in stopped:
                start(member)
            current = leader()
            caught_up()
            assert query(current, "MATCH (p:Page {entity_id:'no-quorum'}) RETURN p.entity_id AS id") == []
            report["checks"].append("two voters stopped: remaining writer/read barriers refuse; recovered majority has no acknowledged no-quorum mutation")
            seed = "fixed-lost-ack"
            operation_calls = []

            def write_once(tx):
                operation_calls.append(1)
                tx.run("CREATE (p:Page {entity_id:'idempotent',title:'idempotent'})").consume()
                return "acknowledged"

            with driver(current) as client:
                GraphClient(client, "pages").write_transaction(write_once, request_id=seed)
                # Intentionally ignore the successful ACK; this is not packet-loss injection.
            before_retry = query(current, "MATCH (p:Page) RETURN count(*) AS n")
            with driver(current) as client:
                try:
                    GraphClient(client, "pages").write_transaction(write_once, request_id=seed)
                except Neo4jError as error:
                    assert error.code == "Neo.ClientError.Transaction.RequestAlreadyCommitted", error.code
                else:
                    raise AssertionError("same explicit request ID was accepted again")
            assert operation_calls == [1], "public explicit-write API retried the operation callback"
            assert query(current, "MATCH (p:Page) RETURN count(*) AS n") == before_retry
            request_key = build_request_key(cluster_id, "pages", "writer", seed)
            outcome = json.loads(command(current, "request", "--id", request_key).stdout)
            assert "Applied" in outcome["Lookup"]
            report["request_outcome"] = outcome
            report["request_key"] = request_key
            report["checks"].append("public GraphClient explicit COMMIT acknowledgement intentionally ignored; stable seed retry propagates RequestAlreadyCommitted without rerunning callback; request_key resolves durable outcome without duplicate mutation")
            caught_up()
            acknowledged_leader = current
            stop(acknowledged_leader)
            current = leader(tuple(member for member in (1, 2, 3) if member != acknowledged_leader))
            assert current != acknowledged_leader
            promoted_outcome = json.loads(command(current, "request", "--id", request_key).stdout)
            assert promoted_outcome == outcome, "leader failover changed the committed request outcome"
            callbacks_before_failover_retry = len(operation_calls)
            with driver(current) as client:
                try:
                    GraphClient(client, "pages").write_transaction(write_once, request_id=seed)
                except Neo4jError as error:
                    assert error.code == "Neo.ClientError.Transaction.RequestAlreadyCommitted", error.code
                else:
                    raise AssertionError("promoted leader accepted an already committed request")
            assert len(operation_calls) == callbacks_before_failover_retry, "failover retry reran the callback"
            assert query(current, "MATCH (p:Page) RETURN count(*) AS n") == before_retry
            assert query(current, "MATCH (p:Page {entity_id:'idempotent'}) RETURN count(*) AS n") == [{"n": 1}]
            report["request_replay_after_failover"] = {
                "acknowledged_leader": acknowledged_leader, "promoted_leader": current,
                "outcome": promoted_outcome,
                "code": "Neo.ClientError.Transaction.RequestAlreadyCommitted",
                "callback_calls_before": callbacks_before_failover_retry,
                "callback_calls_after": len(operation_calls), "matching_nodes": 1}
            start(acknowledged_leader)
            report["request_failover_recovered_status"] = caught_up()
            report["checks"].append("leader killed after identified COMMIT; promoted majority preserves the exact quorum request outcome and rejects stable-seed replay before callback execution; original voter catches up without duplicate data")
            victim = next(member for member in (1, 2, 3) if member != current)
            data = root / str(victim) / "data"

            def missing_storage_refused(name):
                stop(victim)
                original = data / name
                backup = data / (".acceptance-backup-" + name.lstrip("."))
                assert original.parent == data and backup.parent == data
                assert original.exists() and not original.is_symlink() and not backup.exists()
                original.rename(backup)
                try:
                    attempt = subprocess.run([str(binary), "serve", "--config", str(servers[victim]),
                        "--cluster-config", str(configs[victim])], env=environment,
                        capture_output=True, text=True, timeout=15)
                    assert attempt.returncode != 0, "missing committed storage restarted successfully"
                    assert not original.exists(), "normal restart recreated missing acknowledged storage"
                    report.setdefault("missing_storage_refusals", {})[name] = {
                        "member": victim, "exit_code": attempt.returncode,
                        "diagnostic": redact(attempt.stderr)[-4096:]}
                    # The intact majority remains writable; no new voter is created.
                    query(current, "MATCH (p:Page {entity_id:'page-0'}) SET p.title=$title", title="healthy-majority-" + name)
                finally:
                    assert not original.exists(), "missing acknowledged store was unexpectedly recreated"
                    backup.rename(original)
                start(victim)
                return caught_up(timeout=60)

            report["restored_graph_catchup"] = missing_storage_refused("pages")
            report["checks"].append("missing committed graph refuses startup without recreation; intact majority writes; restored graph with retained votes/log catches up")
            report["restored_raft_catchup"] = missing_storage_refused(".brainwire-raft")
            assert query(current, "MATCH (a:Page)-[:LINK]->(b:Page) RETURN count(*) AS n") == [{"n": 2}]
            report["checks"].append("missing voter Raft directory refuses startup without recreation; restored original persistent votes/log catches up")
            report["restored_registry_catchup"] = missing_storage_refused(".brainwire-graphs.json")
            report["checks"].append("missing initialized committed registry refuses startup; restoring original registry preserves voter history and catches up")
            report["restored_identity_catchup"] = missing_storage_refused(".brainwire-cluster.json")
            report["checks"].append("missing persisted voter identity refuses startup without provisioning; restoring original identity permits restart")
            report["before_full_restart"] = caught_up()
            for member in list(processes):
                stop(member)
            for member in (1, 2, 3):
                start(member)
            current = leader()
            report["after_full_restart"] = caught_up()
            assert query(current, "MATCH (p:Page) RETURN count(*) AS n") == [{"n": rows + 3}]
            assert query(current, "MATCH (p:Page {entity_id:'idempotent'}) RETURN count(*) AS n") == [{"n": 1}]
            assert query(current, "MATCH (a:Page)-[:LINK]->(b:Page) RETURN count(*) AS n") == [{"n": 2}]
            assert events(current) == retained_events, "full voter restart changed acknowledged keyed siblings"
            report["keyed_events_after_full_restart"] = events(current)
            report["checks"].append("all three voters restart with the exact surviving keyed relationship identities and payloads")
            with driver(current) as client:
                with client.session(database="pages") as session:
                    identities = [record["node"].element_id for record in session.run("MATCH (p:Page) RETURN p AS node")]
            assert len(identities) == rows + 3 and len(set(identities)) == rows + 3
            restarted_outcome = json.loads(command(current, "request", "--id", request_key).stdout)
            assert restarted_outcome == report["request_outcome"], "full restart changed durable request outcome"
            callbacks_before_restart_retry = len(operation_calls)
            with driver(current) as client:
                try:
                    GraphClient(client, "pages").write_transaction(write_once, request_id=seed)
                except Neo4jError as error:
                    assert error.code == "Neo.ClientError.Transaction.RequestAlreadyCommitted", error.code
                else:
                    raise AssertionError("full restart lost committed request deduplication")
            assert len(operation_calls) == callbacks_before_restart_retry, "restart retry reran the callback"
            assert query(current, "MATCH (p:Page {entity_id:'idempotent'}) RETURN count(*) AS n") == [{"n": 1}]
            report["request_outcome_after_full_restart"] = restarted_outcome
            report["request_replay_after_full_restart"] = {
                "code": "Neo.ClientError.Transaction.RequestAlreadyCommitted",
                "callback_calls_before": callbacks_before_restart_retry,
                "callback_calls_after": len(operation_calls),
                "matching_nodes": 1}
            report["checks"].append("after all three voters restart, quorum lookup preserves the exact committed request outcome; same-seed replay refuses before invoking the Python callback and retains one node")
            with driver(current) as client:
                assert GraphClient(client, "pages").upsert_node_with_acl("Page", "atomic-visible",
                    {"title": "atomic"}, {"allow": ["alice"]}, request_id="atomic-acl-success") is True
            assert query(current, "MATCH (p:Page {entity_id:'atomic-visible'}) RETURN count(*) AS n", principal="alice") == [{"n": 1}]
            with driver(current, "plain-writer") as client:
                try:
                    GraphClient(client, "pages").upsert_node_with_acl("Page", "atomic-denied",
                        {"title": "denied"}, {"allow": ["alice"]}, request_id="atomic-acl-denied")
                except Neo4jError as error:
                    assert error.code == "Neo.ClientError.Security.Forbidden", error.code
                else:
                    raise AssertionError("non-admin writer stamped trusted ACL")
            assert query(current, "MATCH (p:Page {entity_id:'atomic-denied'}) RETURN count(*) AS n") == [{"n": 0}]
            assert query(current, "MATCH (p:Page) RETURN count(*) AS n") == [{"n": rows + 4}]
            report["checks"].append("public atomic node+ACL helper exposes privileged acknowledged write to Alice; non-admin ACL rejection rolls back earlier MERGE with exact Forbidden error")
            report["post_atomic_status"] = caught_up()
            if chaos_rounds:
                chaos(chaos_rounds)
            report["graceful_stop"] = []
            for member in list(processes):
                process, began = processes[member], time.monotonic()
                stop(member, kill=False)
                report["graceful_stop"].append({"member": member, "exit_code": process.returncode,
                                                "exit_seconds": round(time.monotonic() - began, 6)})
                assert process.returncode == 0, report["graceful_stop"]
            report["checks"].append("SIGTERM drains and closes each voter in turn with exit 0")
            audits = {}
            for member in (1, 2, 3):
                result = command(member, "audit", "--config", str(servers[member]), timeout=60)
                audits[str(member)] = json.loads(result.stdout)
            report["offline_audits"] = audits
            # The parent-owned CLI exposes per-graph audit and logical CF digest.
            digests = []
            for audit in audits.values():
                assert audit["result"] == "PASS"
                assert set(audit["graphs"]) == {"pages", "aux", *(["seeded"] if chaos_rounds else [])}
                per_graph = {}
                for graph, proof in audit["graphs"].items():
                    assert proof["status"] == "ok"
                    digest = proof["logical_sha256"]
                    assert len(digest) == 64 and all(c in "0123456789abcdef" for c in digest)
                    per_graph[graph] = digest
                digests.append(per_graph)
            assert digests[0] == digests[1] == digests[2]
            report["logical_graph_digests"] = digests[0]
            report["checks"].append("full process restart retains exactly acknowledged data; quiescent offline audits and all-11-CF logical graph digests agree across all voters")
            report["result"] = "PASS"
        except Exception:
            print(json.dumps({"partial_checks": report["checks"], "chaos": report.get("chaos"), "binary_sha256": report["binary_sha256"]}), file=sys.stderr)
            for member in (1, 2, 3):
                log_path = root / str(member) / "server.log"
                if log_path.exists():
                    print(f"Owned replica {member} final log (at most 64 KiB):", file=sys.stderr)
                    with log_path.open("rb") as source:
                        source.seek(max(0, log_path.stat().st_size - (64 << 10)))
                        print(redact(source.read().decode(errors="replace")), file=sys.stderr)
            raise
        finally:
            faults.set(set())
            for resource in pending_resources:
                try:
                    resource.close()
                except Exception:
                    pass
            for member in list(processes):
                stop(member)
            for proxy in proxies:
                proxy.close()
            for entries in logs.values():
                for log in entries:
                    log.close()
        report["childProcessesStopped"] = not processes
        report["faultProxiesStopped"] = all(not proxy.thread.is_alive() for proxy in proxies)
    report["ownedResourcesRemoved"] = not root.exists()
    return report


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path)
    parser.add_argument("--rows", type=int, default=200)
    parser.add_argument("--self-check", action="store_true")
    parser.add_argument("--chaos", type=int, default=0, metavar="ROUNDS",
        help="after the acceptance, rounds of faults under a writer that never stops")
    args = parser.parse_args()
    if not args.self_check and not args.binary:
        parser.error("--binary must identify the parent-provided candidate")
    print(json.dumps(self_check() if args.self_check else run(args.binary, args.rows, args.chaos), indent=2))
