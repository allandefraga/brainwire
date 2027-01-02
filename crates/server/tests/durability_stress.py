"""Stress, memory/disk observation and SIGKILL crash recovery for one owned container.

Writers commit batches as autocommit transactions. A batch is one Company and
`--batch` Customers, each linked to it by WORKS_AT, and its id is written to
two scalar indexes (Customer.segment, Company.industry). The harness records
every acknowledged batch, then SIGKILLs the container in the middle of the
writes, restarts it on the same volume and checks:

* every acknowledged batch is complete (nodes, edges, index lookups);
* every batch whose acknowledgement never arrived is all or nothing;
* a batch refused with MemoryPressure is absent; no unknown batch exists;
* after the last round, `db check` reports the graph and indexes consistent.

Meanwhile it samples process RSS and peak, cgroup memory, WAL, SST and
directory size every `--sample` seconds. It creates and removes only its own
uniquely named container and volume (`--keep` leaves the volume for review).

    python crates/server/tests/durability_stress.py --image <image> --report out.json
"""

import argparse
from concurrent.futures import ThreadPoolExecutor
import json
import logging
import random
import shutil
import subprocess
import threading
import time
import uuid

from neo4j import GraphDatabase
from neo4j.exceptions import Neo4jError

WRITE = (
    "CREATE (k:Company {entity_id: $b, industry: $b}) WITH k "
    "UNWIND $rows AS r CREATE (c:Customer {entity_id: r.id, segment: $b, "
    "email: r.email, name: r.pad})-[:WORKS_AT]->(k)"
)
SAMPLE = (
    "grep -E '^(VmRSS|VmHWM)' /proc/1/status | tr -s ' ' | cut -d' ' -f2 | tr '\\n' ' '; "
    "cat /sys/fs/cgroup/memory.current 2>/dev/null || echo 0; "
    "du -sk /data/default | cut -f1; "
    "find /data/default -name '*.log' -exec stat -c %s {} + | awk '{s+=$1} END {print s+0}'; "
    "find /data/default -name '*.sst' -exec stat -c %s {} + | awk '{s+=$1; n++} END {print s+0, n+0}'"
)


def docker(*args, check=True):
    return subprocess.run(["docker", *args], capture_output=True, text=True, check=check)


class Run:
    def __init__(self, args):
        self.args = args
        suffix = uuid.uuid4().hex[:8]
        self.container = f"bw-durability-{suffix}"
        self.volume = f"bw-durability-{suffix}"
        self.env = [
            "--env", f"BRAINWIRE_MEMORY_CACHE={args.cache}",
            "--env", f"BRAINWIRE_MEMORY_MEMTABLES={args.memtables}",
            "--env", f"BRAINWIRE_MEMORY_QUERY={args.query}",
        ]
        self.acked, self.uncertain, self.refused = set(), set(), set()
        self.samples, self.report = [], {"rounds": []}
        self.lock = threading.Lock()

    def offline(self, *command, entrypoint="brainwire"):
        return docker("run", "--rm", "--mount", f"type=volume,src={self.volume},dst=/data",
                      "--entrypoint", entrypoint, *self.env, self.args.image, *command)

    def start(self, limit):
        started = time.monotonic()
        docker("run", "--detach", "--name", self.container, "--publish", "127.0.0.1::7687",
               "--mount", f"type=volume,src={self.volume},dst=/data",
               "--memory", self.args.memory, *self.env,
               "--env", f"BRAINWIRE_MEMORY_LIMIT={limit}",
               self.args.image, "serve", "--allow-unauthenticated-remote")
        port = docker("port", self.container, "7687/tcp").stdout.strip().rsplit(":", 1)[1]
        for _ in range(1200):
            probe = docker("exec", self.container, "brainwire", "probe", "--mode", "ready",
                           "--timeout-ms", "500", check=False)
            if probe.returncode == 0:
                return f"bolt://127.0.0.1:{port}", time.monotonic() - started
            time.sleep(0.05)
        raise RuntimeError(docker("logs", self.container, check=False).stderr[-4000:])

    def sampler(self, stop, round_no, t0):
        while not stop.wait(self.args.sample):
            out = docker("exec", self.container, "sh", "-c", SAMPLE, check=False).stdout.split()
            try:
                rss, hwm, cgroup, du, wal, sst, ssts = (int(x) for x in out[:7])
            except ValueError:  # the container is stopping
                continue
            free = shutil.disk_usage("/").free
            with self.lock:
                self.samples.append({
                    "round": round_no, "t": round(time.monotonic() - t0, 1),
                    "acked_batches": len(self.acked), "rss_mib": rss >> 10,
                    "peak_rss_mib": hwm >> 10, "cgroup_mib": cgroup >> 20,
                    "dir_mib": du >> 10, "wal_mib": wal >> 20, "sst_mib": sst >> 20,
                    "sst_files": ssts, "host_free_gib": free >> 30,
                })
            if free < self.args.min_free_gib << 30:
                print("host disk below the floor; stopping the writers")
                self.halt.set()

    def writer(self, uri, w, round_no, halt):
        pad = lambda: random.randbytes(self.args.pad // 2).hex()  # noqa: E731
        n = 0
        with GraphDatabase.driver(uri, auth=None, max_connection_lifetime=3600) as driver:
            with driver.session(database="default") as session:
                while not halt.is_set():
                    b = f"r{round_no}-w{w}-{n}"
                    n += 1
                    rows = [{"id": f"{b}-{i}", "email": f"{b}-{i}@example.test", "pad": pad()}
                            for i in range(self.args.batch)]
                    try:
                        session.run(WRITE, b=b, rows=rows).consume()
                        with self.lock:
                            self.acked.add(b)
                    except Neo4jError as error:
                        if (error.code or "").endswith((".MemoryPressure", ".MemoryLimitExceeded")):
                            with self.lock:
                                self.refused.add(b)
                            time.sleep(0.2)
                            continue
                        with self.lock:
                            self.uncertain.add(b)
                        return
                    except Exception:  # connection lost: the outcome is unknown
                        with self.lock:
                            self.uncertain.add(b)
                        return

    def verify(self, uri):
        b = self.args.batch
        with GraphDatabase.driver(uri, auth=None) as driver, \
                driver.session(database="default") as s:
            nodes = {r["b"]: r["n"] for r in s.run(
                "MATCH (c:Customer) RETURN c.segment AS b, count(*) AS n")}
            edges = {r["b"]: r["n"] for r in s.run(
                "MATCH (:Customer)-[:WORKS_AT]->(k:Company) RETURN k.entity_id AS b, count(*) AS n")}
            companies = {r["b"] for r in s.run("MATCH (k:Company) RETURN k.entity_id AS b")}
            sample = random.sample(sorted(self.acked), min(200, len(self.acked)))
            probes = sample + sorted(self.uncertain | self.refused)
            index = {}
            for batch in probes:
                index[batch] = (
                    s.run("MATCH (c:Customer {segment: $b}) RETURN count(*) AS n", b=batch).single()["n"],
                    s.run("MATCH (k:Company {industry: $b}) RETURN count(*) AS n", b=batch).single()["n"],
                )
        errors = []
        unknown = (set(nodes) | set(companies)) - self.acked - self.uncertain
        if unknown:
            errors.append(f"{len(unknown)} batches present that were never sent or were refused")
        for batch in self.acked:
            if (nodes.get(batch), edges.get(batch), batch in companies) != (b, b, True):
                errors.append(f"acknowledged {batch} incomplete: {nodes.get(batch)} {edges.get(batch)}")
        landed = 0
        for batch in self.uncertain:
            state = (nodes.get(batch, 0), edges.get(batch, 0), batch in companies)
            if state == (b, b, True):
                landed += 1
            elif state != (0, 0, False):
                errors.append(f"partial uncertain batch {batch}: {state}")
        for batch, (by_segment, by_industry) in index.items():
            expected = (nodes.get(batch, 0), 1 if batch in companies else 0)
            if (by_segment, by_industry) != expected:
                errors.append(f"index disagrees for {batch}: {(by_segment, by_industry)} vs {expected}")
        return {
            "customers": sum(nodes.values()), "relationships": sum(edges.values()),
            "companies": len(companies), "acked_batches": len(self.acked),
            "uncertain_batches": len(self.uncertain), "uncertain_landed": landed,
            "refused_batches": len(self.refused), "index_probes": len(index),
            "errors": errors[:20], "error_count": len(errors),
        }

    def round(self, round_no, limit, seconds):
        uri, recovery = self.start(limit)
        # A round near the guard only writes; the next start verifies everything.
        verified = self.verify(uri) if round_no and limit == self.args.limit else None
        if verified:
            print(f"round {round_no}: recovered in {recovery:.2f}s: {json.dumps(verified)}")
        self.halt, stop, t0 = threading.Event(), threading.Event(), time.monotonic()
        threading.Thread(target=self.sampler, args=(stop, round_no, t0), daemon=True).start()
        with ThreadPoolExecutor(self.args.writers) as pool:
            for w in range(self.args.writers):
                pool.submit(self.writer, uri, w, round_no, self.halt)
            self.halt.wait(seconds)
            before = len(self.acked)
            killed = time.monotonic()
            docker("kill", "--signal", "KILL", self.container)
            self.halt.set()
        stop.set()
        logs = docker("logs", self.container, check=False)
        guard = [line for line in (logs.stdout + logs.stderr).splitlines()
                 if "brainwire memory:" in line]
        docker("rm", "--force", self.container)
        self.report["rounds"].append({
            "round": round_no, "memory_limit": limit, "recovery_seconds": round(recovery, 2),
            "verified_after_restart": verified, "write_seconds": round(killed - t0, 1),
            "acked_before_kill": before, "guard_log": guard[-6:],
        })
        print(f"round {round_no}: killed after {killed - t0:.0f}s, {before} batches acknowledged")
        return verified

    def run(self):
        args = self.args
        docker("volume", "create", self.volume)
        try:
            self.offline("db", "create", "default", "--ontology", "/opt/brainwire/example-schema.json")
            limits = [args.limit] * args.kills + ([args.guard_limit] if args.guard_limit else [])
            for round_no, limit in enumerate(limits):
                self.round(round_no, limit, args.seconds)
            uri, recovery = self.start(args.limit)
            final = self.verify(uri)
            print(f"final: recovered in {recovery:.2f}s: {json.dumps(final)}")
            started = time.monotonic()
            docker("stop", "--time", "60", self.container)
            stop_seconds = time.monotonic() - started
            docker("rm", "--force", self.container)
            started = time.monotonic()
            check = json.loads(self.offline("db", "check", "default", "--json").stdout)
            check_seconds = time.monotonic() - started
            size_kib = int(self.offline("-sk", "/data/default", entrypoint="du").stdout.split()[0])
            events = self.offline("-c", "cat /data/default/LOG*", entrypoint="sh").stdout
            rocksdb_log = {key: events.count(f'"event": "{key}"') for key in
                           ("flush_finished", "compaction_finished", "table_file_deletion")}
            rocksdb_log["wal_recoveries"] = events.count("Recovering log #")
            files = json.loads(self.offline("db", "files", "default", "--json").stdout)
            self.report.update({
                "final": final, "final_recovery_seconds": round(recovery, 2),
                "graceful_stop_seconds": round(stop_seconds, 2), "db_check": check,
                "db_check_seconds": round(check_seconds, 1), "final_dir_mib": size_kib >> 10,
                "rocksdb_log": rocksdb_log,
                "files": [f for f in files["files"] if not f["name"].endswith(".sst")],
                "sst_files": sum(f["name"].endswith(".sst") for f in files["files"]),
            })
            passed = final["error_count"] == 0 and check.get("status") == "ok" and all(
                r["verified_after_restart"] is None or r["verified_after_restart"]["error_count"] == 0
                for r in self.report["rounds"])
            self.report["pass"] = passed
            print("PASS" if passed else "FAIL")
            return passed
        finally:
            self.report["samples"] = self.samples
            if args.report:
                with open(args.report, "w") as out:
                    json.dump(self.report, out, indent=1)
            docker("rm", "--force", self.container, check=False)
            if not args.keep:
                docker("volume", "rm", self.volume, check=False)
            else:
                print(f"kept volume {self.volume}")


if __name__ == "__main__":
    logging.getLogger("neo4j").setLevel(logging.CRITICAL)
    parser = argparse.ArgumentParser()
    parser.add_argument("--image", default="brainwire:local")
    parser.add_argument("--writers", type=int, default=8)
    parser.add_argument("--batch", type=int, default=500, help="Customers per batch")
    parser.add_argument("--pad", type=int, default=256, help="random payload bytes per Customer")
    parser.add_argument("--seconds", type=float, default=120, help="writes before each kill")
    parser.add_argument("--kills", type=int, default=3)
    parser.add_argument("--memory", default="2g", help="Docker memory limit")
    parser.add_argument("--cache", default="256MiB")
    parser.add_argument("--memtables", default="64MiB")
    parser.add_argument("--query", default="256MiB")
    parser.add_argument("--limit", default="1536MiB", help="memory.limit for the kill rounds")
    parser.add_argument("--guard-limit", default="", help="memory.limit for one extra round near the guard")
    parser.add_argument("--sample", type=float, default=2.0)
    parser.add_argument("--min-free-gib", type=int, default=26)
    parser.add_argument("--report")
    parser.add_argument("--keep", action="store_true")
    raise SystemExit(0 if Run(parser.parse_args()).run() else 1)
