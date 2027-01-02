"""Three voters in containers, from deploy/quorum_files.sh and deploy/compose.quorum.yaml.

Every setting comes from variables: there is no configuration file. Under a writer that never
stops: an ontology change, the leader's container killed, the leader cut off from the other two while
clients still reach the group, a volume lost and its voter replaced, and all three containers
recreated one at a time with a new setting. No acknowledged write may be lost
or applied twice, and the digests of the voters must agree.
Makes and removes one compose project; needs Docker, openssl and the image of `--image`.
"""
import argparse
import json
import os
from pathlib import Path
import subprocess
import tempfile
import threading
import time

REPOSITORY = Path(__file__).resolve().parents[3]
VOTERS = (1, 2, 3)
GRAPH = "tickets"
NARROW = {"version": "1", "nodes": [{"label": "Ticket", "properties": ["subject"]},
                                    {"label": "Counter", "properties": ["n"]}]}
WIDE = {"version": "2", "nodes": [{"label": "Ticket", "properties": ["subject"], "indexed_fields": ["subject"]},
                                  {"label": "Person", "properties": ["name"]}],
        "edges": [{"type": "OPENED", "from": {"label": "Person"}, "to": {"label": "Ticket"}}]}


def run(image, project):
    from neo4j import GraphDatabase
    from neo4j.exceptions import Neo4jError, ServiceUnavailable, SessionExpired
    with tempfile.TemporaryDirectory(prefix="bw-quorum-", dir=os.environ.get("TMPDIR")) as folder:
        files = Path(folder) / "files"
        subprocess.run(["sh", str(REPOSITORY / "deploy/quorum_files.sh"), str(files), GRAPH], check=True, capture_output=True)
        environment = {**os.environ, "BRAINWIRE_IMAGE": image, "BRAINWIRE_CONTAINER_MEMORY": "1g"}

        def docker(*arguments, check=True, timeout=120):
            result = subprocess.run(["docker", *arguments], env=environment, capture_output=True, text=True, timeout=timeout)
            if check and result.returncode:
                raise RuntimeError(result.stderr)
            return result

        def compose(*arguments, **options):
            return docker("compose", "-p", project, "--env-file", str(files / ".env"), "-f", str(REPOSITORY / "deploy/compose.quorum.yaml"), *arguments, **options)

        def alone(voter, *arguments):
            """A command on the volume of a voter that does not run."""
            return compose("run", "--rm", "--no-deps", "-T", f"voter{voter}", "cluster", *arguments).stdout

        def ask(voter, *arguments, check=True):
            return compose("exec", "-T", f"voter{voter}", "brainwire", "cluster", *arguments, check=check)

        def status(voter):
            result = ask(voter, "status", check=False)
            return json.loads(result.stdout)["Status"] if result.returncode == 0 else None

        def until(found, why, seconds=60):
            deadline = time.monotonic() + seconds
            while True:
                value = found()
                if value:
                    return value
                assert time.monotonic() < deadline, why
                time.sleep(0.2)

        def leader():
            return until(lambda: next((voter for voter in VOTERS if (status(voter) or {}).get("state") == "Leader"), None),
                         "no voter leads")

        def rejoined(voter):
            goal = status(leader())["last_applied"]
            until(lambda: ((status(voter) or {}).get("last_applied") or 0) >= goal, f"voter {voter} did not catch up")

        secret = json.loads((files / "auth/writer.json").read_text())

        def connect():
            return GraphDatabase.driver("neo4j://voters:7687", auth=(secret["principal"], secret["credentials"]),
                resolver=lambda at: [("127.0.0.1", 17680 + voter) for voter in VOTERS] if at[0] == "voters" else [at],
                connection_timeout=2, connection_acquisition_timeout=10, max_transaction_retry_time=60)

        stopping = threading.Event()
        acked, acks, unknown, failed = [], [], [], []

        def write(tx, name):
            tx.run("CREATE (:Ticket {entity_id:$name, subject:$name})", name=name).consume()
            # Twice applied is counted twice.
            tx.run("MERGE (c:Counter {entity_id:'counter'}) SET c.n = coalesce(c.n, 0) + 1").consume()

        def writer():
            with connect() as client, client.session(database=GRAPH) as session:
                while not stopping.is_set():
                    name = f"w-{len(acked) + len(unknown) + len(failed) + 1}"
                    try:
                        session.execute_write(write, name)
                    except (Neo4jError, ServiceUnavailable, SessionExpired, OSError) as error:
                        code = getattr(error, "code", None) or type(error).__name__
                        lost_sight = code in ("IncompleteCommit", "Neo.ClientError.Transaction.CommitOutcomeUnknown")
                        (unknown if lost_sight else failed).append((name, code))
                    else:
                        acked.append(name)
                        acks.append(time.monotonic())

        def flowing(count=25):
            goal = len(acked) + count
            until(lambda: len(acked) >= goal, "writes did not go on", 90)

        pauses, seconds = {}, {}

        def fault(kind, action):
            flowing()
            began = time.monotonic()
            action()
            flowing()
            near = [at for at in list(acks)]
            pauses.setdefault(kind, []).append(round(max(b - a for a, b in zip(near, near[1:]) if b >= began), 2))

        def kill_leader():
            killed = leader()
            docker("kill", f"{project}-voter{killed}-1")
            flowing()
            compose("start", f"voter{killed}")
            rejoined(killed)

        def cut_leader_off():
            """Off the network for 8 seconds: the other two choose a leader, and the old one follows it."""
            cut = leader()
            name, network = f"{project}-voter{cut}-1", f"{project}_default"
            docker("network", "disconnect", network, name)
            time.sleep(8)
            others = [voter for voter in VOTERS if voter != cut]
            until(lambda: any((status(voter) or {}).get("state") == "Leader" for voter in others), "the other two chose no leader")
            assert (status(cut) or {}).get("state") != "Leader", "a leader without a majority still leads"
            docker("network", "connect", "--alias", f"voter{cut}", network, name)
            rejoined(cut)

        def lose_volume():
            lost = leader()
            docker("kill", f"{project}-voter{lost}-1")
            compose("rm", "-f", f"voter{lost}")
            docker("volume", "rm", f"{project}_data{lost}")
            began = time.monotonic()
            assert json.loads(alone(lost, "replace"))["status"] == "replaced"
            seconds["replace"] = round(time.monotonic() - began, 1)
            compose("up", "-d", "--no-deps", f"voter{lost}")
            rejoined(lost)

        def roll():
            with open(files / ".env", "a") as variables:
                variables.write("BRAINWIRE_QUORUM_MAX_LOG=256MiB\n")
            for voter in VOTERS:
                compose("up", "-d", "--no-deps", "--force-recreate", f"voter{voter}")
                until(lambda: (status(voter) or {}).get("max_log_bytes") == 256 << 20, "the new configuration is not in use")
                rejoined(voter)

        def change_ontology():
            path = files / "voter2/wide.json"
            path.write_text(json.dumps(WIDE))
            until(lambda: ask(2, "ontology", "--graph", GRAPH, "--ontology", "/etc/brainwire/wide.json",
                              "--request-id", "wide", check=False).returncode == 0, "the ontology did not change")

        thread = threading.Thread(target=writer)
        try:
            for voter in VOTERS:
                alone(voter, "provision")
            compose("up", "-d")
            (files / "voter1/schemas.json").write_text(json.dumps({GRAPH: NARROW}))
            until(lambda: status(1), "voter 1 does not answer")
            until(lambda: status(2) and status(3), "a voter does not answer")
            ask(1, "init", "--schemas", "/etc/brainwire/schemas.json", "--request-id", "first")
            leader()
            thread.start()
            fault("ontology changed", change_ontology)
            fault("leader's container killed", kill_leader)
            fault("leader cut off for 8 seconds", cut_leader_off)
            fault("leader lost with its volume", lose_volume)
            fault("three containers recreated in turn", roll)
            fault("leader's container killed", kill_leader)
            stopping.set()
            thread.join(timeout=90)
            with connect() as client:
                rows = lambda text: client.execute_query(text, database_=GRAPH).records
                present = {row[0] for row in rows("MATCH (t:Ticket) RETURN t.entity_id")}
                indexed = rows("UNWIND range(1, 100000) AS i WITH 'w-' + toString(i) AS s MATCH (t:Ticket {subject:s}) RETURN count(t)")
                counted = rows("MATCH (c:Counter) RETURN c.n")[0][0]
                rows("MATCH (t:Ticket {subject:'w-1'}) CREATE (:Person {entity_id:'p', name:'n'})-[:OPENED]->(t)")
            for voter in VOTERS:
                rejoined(voter)
                said = json.loads(compose("exec", "-T", f"voter{voter}", "brainwire", "status", "--json").stdout)
                assert said["health"] == "healthy" and len(said["voters"]) == 3, said
            assert not list(files.rglob("*.toml")), "a configuration file"
            healthy = docker("inspect", "-f", "{{.State.OOMKilled}} {{.RestartCount}}",
                             *(f"{project}-voter{voter}-1" for voter in VOTERS)).stdout.split()
            compose("stop")
            audits = [json.loads(alone(voter, "audit"))["graphs"][GRAPH] for voter in VOTERS]
            report = {"acknowledged": len(acked), "present": len(present), "counted": counted, "found_by_index": indexed[0][0],
                      "unknown": unknown, "failed": failed, "lost": sorted(set(acked) - present), "seconds": seconds,
                      "longest_write_pause_seconds": pauses, "audits": audits}
            print(json.dumps(report, indent=2))
            assert not failed and not report["lost"], "a write was lost"
            assert counted == len(present) == indexed[0][0], "a write was applied twice, or its index row is missing"
            assert present <= set(acked) | {name for name, _ in unknown}
            assert healthy == ["false", "0"] * 3, healthy
            assert audits[0] == audits[1] == audits[2] and audits[0]["status"] == "ok"
        except BaseException:
            print(compose("logs", "--tail", "40", check=False).stdout)
            raise
        finally:
            stopping.set()
            if thread.is_alive():
                thread.join(timeout=90)
            compose("down", "-v", "--remove-orphans", check=False)
    print("PASS")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--image", required=True)
    parser.add_argument("--project", default="bw-quorum-test")
    arguments = parser.parse_args()
    run(arguments.image, arguments.project)
