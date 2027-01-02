from datetime import datetime, timedelta
from contextlib import closing
import hashlib
import importlib.util
import io
import json
import os
from pathlib import Path
import sys
import tempfile
import time
import unittest
from unittest.mock import patch

from examples.python import backup_stores, fake_object_stores, s3_backup

KINDS = ("s3", "gs", "az")


def installed(module):
    try:
        return importlib.util.find_spec(module) is not None
    except ImportError:
        return False


def checkpoint(root, name, files):
    path = Path(root) / name
    path.mkdir()
    for file, data in files.items():
        (path / file).write_bytes(data)
    return path


class Base(unittest.TestCase):
    """Each test runs once per store, against a fake that enforces the store's conditions."""
    kind = None

    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.store, self.remote = fake_object_stores.make(self.kind)
        self.base = f"{self.kind}://example-bucket/store"
        self.uri, self.prefix = f"{self.base}/research", "store/research/"
        patcher = patch.object(backup_stores, "transfer_config", lambda: None)
        patcher.start()
        self.addCleanup(patcher.stop)
        self.files = {"CURRENT": b"MANIFEST-000001\n", "000001.sst": b"a" * 100, "000002.sst": b"b" * 100}
        self.count = 0

    def backup(self, **changes):
        self.files.update(changes)
        self.count += 1
        source = checkpoint(self.root, f"cp{self.count}", self.files)
        row = s3_backup.upload(self.store, source, self.uri)
        # Backups of the same second sort by their random suffix: give each a later time.
        new = f"2026010{self.count}T000000Z-{row['backup'].split('-')[1]}"
        old = f"{self.prefix}backups/{row['backup']}.json"
        self.remote.objects[f"{self.prefix}backups/{new}.json"] = self.remote.objects.pop(old)
        self.remote.when[f"{self.prefix}backups/{new}.json"] = self.remote.when.pop(old)
        return {**row, "backup": new}

    def restore(self, name="out", backup=None):
        return s3_backup.restore(self.store, self.uri, self.root / name, backup)


class BackupSuite:

    def test_second_backup_sends_only_changed_files_and_restores_both(self):
        first = self.backup()
        self.assertEqual((first["files"], first["uploaded_files"], first["uploaded_bytes"]), (3, 3, 216))
        # Same name and same size, different content: the hash tells them apart.
        second = self.backup(**{"000002.sst": b"c" * 100, "000003.sst": b"d"})
        self.assertEqual((second["files"], second["uploaded_files"], second["uploaded_bytes"]), (4, 2, 101))
        self.assertEqual(len(self.remote.keys("objects/")), 5)
        self.assertEqual(self.remote.keys("lock"), [])
        self.restore("old", first["backup"])
        self.restore("new")
        self.assertEqual((self.root / "old" / "000002.sst").read_bytes(), b"b" * 100)
        self.assertEqual((self.root / "new" / "000002.sst").read_bytes(), b"c" * 100)
        self.assertEqual(sorted(os.listdir(self.root / "new")), sorted(self.files))  # no manifest inside
        self.assertEqual((self.root / "new" / "CURRENT").stat().st_mode & 0o777, 0o600)

    def test_object_with_the_wrong_size_is_sent_again(self):
        digest = hashlib.sha256(b"a" * 100).hexdigest()
        self.remote.set(self.prefix + "objects/" + digest, b"short")
        self.backup()
        self.assertEqual(self.remote.objects[self.prefix + "objects/" + digest], b"a" * 100)

    def test_identical_files_are_sent_once(self):
        row = self.backup(**{"000003.sst": b"a" * 100})
        self.assertEqual((row["files"], row["uploaded_files"]), (4, 3))

    def test_crash_before_the_manifest_leaves_the_earlier_backup_and_a_rerun_works(self):
        first = self.backup()
        self.remote.fail_put = self.prefix + "backups/"
        with self.assertRaisesRegex(OSError, "injected"):
            self.backup(**{"000003.sst": b"new"})
        self.assertEqual(self.remote.keys("lock"), [])
        self.assertEqual(len(self.remote.keys("backups/")), 1)
        self.assertEqual(self.restore("old")["backup"], first["backup"])
        self.remote.fail_put = None
        again = s3_backup.upload(self.store, self.root / "cp2", self.uri)
        self.assertEqual(again["uploaded_files"], 0)  # the crashed run's objects are reused
        self.assertEqual(self.restore("new")["files"], 4)

    def test_lock_lost_before_the_manifest_writes_nothing(self):
        self.remote.before_upload = lambda key: self.remote.set(self.prefix + "lock", b"someone else")
        with self.assertRaisesRegex(RuntimeError, "lost the lock"):
            self.backup()
        self.assertEqual(self.remote.keys("backups/"), [])
        self.assertEqual(self.remote.objects[self.prefix + "lock"], b"someone else")  # not ours to delete

    def test_lock_held_by_another_is_refused_and_a_stale_one_replaced(self):
        self.remote.set(self.prefix + "lock", b"other")
        with self.assertRaisesRegex(RuntimeError, "holds the lock"):
            self.backup()
        self.assertEqual(self.remote.keys("objects/"), [])
        # Only the store's clock counts: a local clock a day ahead changes nothing.
        with patch.object(s3_backup, "datetime", wraps=datetime):
            with self.assertRaisesRegex(RuntimeError, "holds the lock"):
                self.backup()
        self.remote.when[self.prefix + "lock"] -= timedelta(hours=25)
        self.assertEqual(self.backup()["files"], 3)
        self.assertEqual(self.remote.keys("lock"), [])

    def test_a_write_that_landed_and_was_sent_again_counts_as_done(self):
        create = self.store.create
        with patch.object(self.store, "create", lambda key, data: create(key, data) and False):
            self.assertEqual(self.backup()["files"], 3)
        self.assertEqual(len(self.remote.keys("backups/")), 1)
        self.assertEqual(self.remote.keys("lock"), [])

    def test_a_live_lock_outlasts_the_shortest_timeout_of_another_machine(self):
        with patch("sys.stderr"), patch.object(s3_backup.backup_stores, "open_store", side_effect=ValueError), \
                patch.object(s3_backup, "STALE_LOCK", s3_backup.STALE_LOCK), self.assertRaises(SystemExit):
            s3_backup.main(["--lock-timeout", "600", "prune", self.uri, "--keep", "1"])
        self.assertLessEqual(s3_backup.RENEW * 5, 3 * 60)

    def test_a_live_run_renews_its_lock_and_never_one_that_was_taken(self):
        key = self.prefix + "lock"
        with patch.object(s3_backup, "RENEW", 0.01), s3_backup.Lock(self.store, self.prefix) as lock:
            self.remote.when[key] -= timedelta(minutes=59)
            deadline = time.monotonic() + 5
            while self.remote.now() - self.remote.when[key] > timedelta(minutes=1):
                self.assertLess(time.monotonic(), deadline, "the lock was not renewed")
                time.sleep(0.01)
            self.remote.objects[key] = b"someone else"
            lock.thread.join(5)
            self.assertFalse(lock.thread.is_alive())
            with self.assertRaisesRegex(RuntimeError, "lost the lock"):
                lock.check()
        self.assertEqual(self.remote.objects[key], b"someone else")

    def test_prune_keeps_shared_objects_and_deletes_the_rest(self):
        self.backup()
        self.backup(**{"000002.sst": b"c" * 100})
        self.backup(**{"000003.sst": b"d"})
        report = s3_backup.prune(self.store, self.uri, 1, dry_run=True)
        self.assertEqual((len(report["deleted_backups"]), report["deleted_objects"]), (2, 1))
        self.assertEqual(self.remote.deleted, [])
        s3_backup.prune(self.store, self.uri, 1)
        self.assertEqual(len(self.remote.keys("backups/")), 1)
        self.assertEqual(len(self.remote.keys("objects/")), 4)  # CURRENT, 000001, 000002(c), 000003
        self.assertEqual(self.remote.keys("lock"), [])
        self.assertEqual(self.restore()["files"], 4)

    def test_prune_validates_keep(self):
        self.backup()
        with self.assertRaisesRegex(ValueError, "at least 1"):
            s3_backup.prune(self.store, self.uri, 0)

    def test_prune_never_deletes_with_a_lost_lock(self):
        for index in range(3):
            self.backup(**{"000003.sst": bytes([index])})
        fired = []

        def steal(key):
            if not fired and "backups/" in key:
                fired.append(key)
                self.remote.objects[self.prefix + "lock"] = b"someone else"

        self.remote.after_get = steal
        with self.assertRaisesRegex(RuntimeError, "lost the lock"):
            s3_backup.prune(self.store, self.uri, 1)
        self.assertEqual(self.remote.deleted, [])
        self.assertEqual(len(self.remote.keys("backups/")), 3)

    def test_prune_deletes_nothing_when_a_remaining_manifest_is_unreadable(self):
        for index in range(3):
            self.backup(**{"000003.sst": bytes([index])})
        objects = len(self.remote.keys("objects/"))
        newest = self.remote.keys("backups/")[-1]
        for damaged in (b"not json", b'{"format": "other"}', b"[]",
                        json.dumps({"format": s3_backup.FORMAT, "graph": "research", "files": [1]}).encode()):
            with self.subTest(damaged=damaged):
                self.remote.objects[newest] = damaged
                with self.assertRaises(ValueError):
                    s3_backup.prune(self.store, self.uri, 1)
                self.assertEqual(self.remote.deleted, [])
                self.assertEqual(len(self.remote.keys("backups/")), 3)
                self.assertEqual(len(self.remote.keys("objects/")), objects)
                self.assertEqual(self.remote.keys("lock"), [])

    def test_prune_with_no_backups_refuses_to_delete_objects(self):
        self.remote.objects[self.prefix + "objects/" + "0" * 64] = b"orphan"
        self.remote.when[self.prefix + "objects/" + "0" * 64] = self.remote.now()
        with self.assertRaisesRegex(ValueError, "no backups"):
            s3_backup.prune(self.store, self.uri, 1)
        self.assertEqual(self.remote.deleted, [])

    def test_damaged_object_is_refused_at_restore(self):
        self.backup()
        digest = hashlib.sha256(b"a" * 100).hexdigest()
        for damaged in (b"x" * 100, b"a" * 99, b"a" * 101):
            with self.subTest(size=len(damaged)):
                self.remote.objects[self.prefix + "objects/" + digest] = damaged
                with self.assertRaisesRegex(ValueError, "mismatch"):
                    self.restore()
                self.assertEqual(os.listdir(self.root), ["cp1"])  # no destination, no partial

    def test_restore_refuses_an_existing_destination(self):
        self.backup()
        (self.root / "out").mkdir()
        with self.assertRaises(FileExistsError):
            self.restore()
        (self.root / "out").rmdir()
        (self.root / "out.partial").mkdir()
        with self.assertRaises(FileExistsError):
            self.restore()

    def test_hostile_manifest_paths_are_refused(self):
        self.backup()
        key = self.remote.keys("backups/")[0]
        good = json.loads(self.remote.objects[key])
        for name in ("../escape", "/abs", "a/b", "..", "a\\b", "", "bad name"):
            with self.subTest(name=name):
                manifest = json.loads(json.dumps(good))
                manifest["files"][1]["path"] = name
                self.remote.objects[key] = json.dumps(manifest).encode()
                with self.assertRaisesRegex(ValueError, "invalid backup manifest"):
                    self.restore()
                self.assertEqual(os.listdir(self.root), ["cp1"])

    def test_a_manifest_of_another_graph_is_refused(self):
        self.backup()
        key = self.remote.keys("backups/")[0]
        self.remote.objects[self.prefix.replace("research", "other") + key.split(self.prefix)[1]] = self.remote.objects[key]
        self.remote.when[self.prefix.replace("research", "other") + key.split(self.prefix)[1]] = self.remote.now()
        with self.assertRaisesRegex(ValueError, "invalid backup manifest"):
            s3_backup.restore(self.store, f"{self.base}/other", self.root / "out")

    def test_upload_refuses_nested_and_incomplete_checkpoints(self):
        nested = checkpoint(self.root, "nested", self.files)
        (nested / "sub").mkdir()
        (nested / "sub" / "x").write_bytes(b"x")
        with self.assertRaisesRegex(ValueError, "flat checkpoint"):
            s3_backup.upload(self.store, nested, self.uri)
        with self.assertRaisesRegex(ValueError, "flat checkpoint"):
            s3_backup.upload(self.store, checkpoint(self.root, "empty", {"x": b"x"}), self.uri)
        self.assertEqual(self.remote.objects, {})

    def test_status_ages_and_exit_codes(self):
        self.backup()
        other = f"{self.base}/aged"
        source = checkpoint(self.root, "other", self.files)
        s3_backup.upload(self.store, source, other)
        for key in self.remote.keys("aged/backups/"):
            self.remote.when[key] -= timedelta(hours=30)
        rows, failed = s3_backup.status(self.store, self.base)
        self.assertFalse(failed)
        self.assertEqual([row["graph"] for row in rows], ["aged", "research"])
        self.assertEqual((rows[0]["backups"], rows[0]["bytes"]), (1, 216))
        self.assertAlmostEqual(rows[0]["age_hours"], 30, delta=0.1)
        rows, failed = s3_backup.status(self.store, self.base, max_age=24)
        self.assertTrue(failed)
        self.assertIn("older", rows[0]["problem"])
        self.assertNotIn("problem", rows[1])
        # a graph with no backup, and a newest manifest that does not parse
        rows, failed = s3_backup.status(self.store, self.base, graphs=["never"])
        self.assertTrue(failed and rows[1]["problem"] == "no good backup")
        key = self.remote.keys("research/backups/")[0]
        self.remote.objects[key] = b"damaged"
        rows, failed = s3_backup.status(self.store, self.base)
        self.assertTrue(failed)
        self.assertEqual(rows[1]["problem"], "no good backup")
        self.assertEqual(s3_backup.status(fake_object_stores.make(self.kind)[0], f"{self.base}/empty"), ([], True))

    def test_a_retired_graph_raises_no_alert_until_it_is_backed_up_again(self):
        store = self.base
        with self.assertRaisesRegex(ValueError, "nothing to retire"):
            s3_backup.retire(self.store, self.uri)
        self.backup()
        for key in self.remote.keys("research/backups/"):
            self.remote.when[key] -= timedelta(hours=30)
        self.assertTrue(s3_backup.status(self.store, store, max_age=24)[1])
        s3_backup.retire(self.store, self.uri)
        rows, failed = s3_backup.status(self.store, store, max_age=24)
        self.assertFalse(failed)
        self.assertTrue(rows[0]["retired"] and rows[0]["backups"] == 1)
        self.assertTrue(s3_backup.status(self.store, store, 24, ["research"])[1])  # named: it must have one
        self.remote.when[self.prefix + "retired"] -= timedelta(hours=40)  # a backup came after it
        self.assertTrue(s3_backup.status(self.store, store, max_age=24)[1])

    def test_listing_has_no_page_cap(self):
        for index in range(300):
            self.remote.set(f"{self.prefix}objects/{index:064x}", b"x")
        self.assertEqual(len(s3_backup.sizes(self.store, self.prefix + "objects/")), 300)

    def test_a_lost_race_for_a_stale_lock_leaves_it_to_the_winner(self):
        key = self.prefix + "lock"
        self.remote.set(key, b"a dead run")
        self.remote.when[key] -= timedelta(hours=2)
        looked = self.store.age

        def age(name):
            found = looked(name)
            self.remote.set(name, b"the winner")  # someone else takes it right after we looked
            return found

        with patch.object(self.store, "age", age):
            with self.assertRaisesRegex(RuntimeError, "took the stale lock first"):
                self.backup()
        self.assertEqual(self.remote.objects[key], b"the winner")
        self.assertEqual(self.remote.keys("objects/"), [])

    def test_two_runs_never_hold_the_lock_together(self):
        with s3_backup.Lock(self.store, self.prefix):
            with self.assertRaisesRegex(RuntimeError, "holds the lock"):
                with s3_backup.Lock(self.store, self.prefix):
                    self.fail("two holders")
            self.assertTrue(self.remote.keys("lock"))  # the loser did not delete it
        self.assertEqual(self.remote.keys("lock"), [])
        with s3_backup.Lock(self.store, self.prefix):
            pass

    def test_an_interrupted_upload_leaves_no_backup_and_a_rerun_sends_only_the_rest(self):
        self.remote.fail_put = self.prefix + "objects/" + hashlib.sha256(b"b" * 100).hexdigest()
        with self.assertRaisesRegex(OSError, "injected"):
            self.backup()
        self.assertEqual(self.remote.keys("backups/"), [])
        self.assertEqual(self.remote.keys("lock"), [])
        self.remote.fail_put = None
        again = s3_backup.upload(self.store, self.root / "cp1", self.uri)
        self.assertEqual(again["uploaded_files"], 1)
        self.assertEqual(self.restore()["files"], 3)

    def test_an_unchanged_graph_sends_no_file_and_two_small_records(self):
        first = self.backup()
        before = {key: self.remote.objects[key] for key in self.remote.keys("objects/")}
        second = self.backup()
        self.assertEqual((second["uploaded_files"], second["uploaded_bytes"]), (0, 0))
        self.assertEqual({key: self.remote.objects[key] for key in self.remote.keys("objects/")}, before)
        self.assertEqual(len(self.remote.keys("backups/")), 2)
        self.assertLess(len(self.remote.objects[self.remote.keys("backups/")[-1]]), 1000)
        self.assertNotEqual(first["backup"], second["backup"])

    def test_prune_leaves_every_object_a_kept_backup_names(self):
        for index in range(4):
            self.backup(**{"000003.sst": bytes([index]) * 5})
        s3_backup.prune(self.store, self.uri, 2)
        kept = s3_backup.backup_ids(self.store, self.prefix)
        self.assertEqual(len(kept), 2)
        for index, backup in enumerate(kept):
            self.assertEqual(self.restore(f"kept{index}", backup)["files"], 4)
        self.assertEqual(len(self.remote.keys("objects/")), 5)  # CURRENT, 000001, 000002, two 000003

    def test_locations(self):
        self.assertEqual(s3_backup.location("s3://b-1/a/b", graph=True), ("b-1", "a/b/"))
        self.assertEqual(s3_backup.location("s3://b-1"), ("b-1", ""))
        self.assertEqual(s3_backup.location("gs://b-1/a/b", graph=True), ("b-1", "a/b/"))
        self.assertEqual(s3_backup.location("az://box/a", graph=True), ("box", "a/"))
        for bad in ("http://b/a", "ftp://b/a", "gcs://b/a", "s3://b/a/../x", "s3://b/a?x=1", "s3://b/a b", "s3://b"):
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                s3_backup.location(bad, graph=True)


class FakeDriver:
    def __init__(self, names):
        self.names = names

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def session(self, **kwargs):
        return self

    def single(self, strict):
        return {"mapping": '{"version": "1"}'}

    def run(self, query, **parameters):
        if "dbms.vgraph.show" in query:
            assert parameters == {"name": "lake"}
            return self
        assert query == "SHOW DATABASES"
        return [{"name": name} for name in self.names]


class BackupAllSuite:
    def test_one_graph_failing_does_not_stop_the_others(self):
        from brainwire.client import GraphClient

        made = []

        def make(client, name):
            if client.database == "broken":
                raise RuntimeError("checkpoint refused")
            if client.database == "lake":
                raise RuntimeError("CALL is not supported: only catalog procedures run on a virtual graph (db.schema)")
            if client.database == "virtual_sales":
                raise RuntimeError("virtual_sales: disk full")
            made.append(self.root / name)
            checkpoint(self.root, name, self.files)
            return {"graph": client.database, "name": name, "sequence": "7"}

        driver = FakeDriver(["broken", "lake", "virtual_sales", "good", "also"])
        with patch("neo4j.GraphDatabase.driver", lambda *a, **k: driver), \
                patch.object(GraphClient, "checkpoint", make), \
                patch.object(s3_backup, "bolt_auth", lambda: None):
            rows = s3_backup.backup_all(self.store, "bolt://127.0.0.1:7687", f"{self.kind}://example-bucket/p", self.root)
        by_graph = {row["graph"]: row for row in rows}
        self.assertIn("checkpoint refused", by_graph["broken"]["error"])
        self.assertTrue(by_graph["lake"]["virtual"])
        s3_backup.restore(self.store, f"{self.kind}://example-bucket/p/lake", self.root / "restored")
        self.assertEqual((self.root / "restored" / "mapping.json").read_text(), '{"version": "1"}')
        self.assertIn("disk full", by_graph["virtual_sales"]["error"])  # its name is no reason to skip it
        self.assertEqual(by_graph["good"]["files"], 3)
        self.assertEqual(by_graph["also"]["uploaded_files"], 3)  # objects are kept per graph
        self.assertEqual(len(self.remote.keys("p/also/backups/")), 1)
        self.assertEqual(len(made), 2)
        self.assertTrue(all(not path.exists() for path in made))  # local checkpoints removed

    def test_failed_upload_still_removes_the_local_checkpoint(self):
        from brainwire.client import GraphClient

        def make(client, name):
            checkpoint(self.root, name, self.files)
            return {"name": name}

        self.remote.fail_put = "p/g/backups/"
        with patch("neo4j.GraphDatabase.driver", lambda *a, **k: FakeDriver(["g"])), \
                patch.object(GraphClient, "checkpoint", make), \
                patch.object(s3_backup, "bolt_auth", lambda: None):
            (row,) = s3_backup.backup_all(self.store, "bolt://127.0.0.1:7687", f"{self.kind}://example-bucket/p", self.root)
        self.assertIn("injected", row["error"])
        self.assertEqual(os.listdir(self.root), [])

    def test_a_run_removes_the_checkpoint_a_dead_one_left_and_no_other(self):
        from brainwire.client import GraphClient

        def make(client, name):
            left.append(name)
            checkpoint(self.root, name, self.files)
            return {"name": name}

        def run():
            return s3_backup.backup_all(self.store, "bolt://127.0.0.1:7687", f"{self.kind}://example-bucket/p", self.root)

        left = []
        with patch("neo4j.GraphDatabase.driver", lambda *a, **k: FakeDriver(["g"])), \
                patch.object(GraphClient, "checkpoint", make), \
                patch.object(s3_backup, "bolt_auth", lambda: None):
            run()
            checkpoint(self.root, left[0], self.files)  # as after a SIGKILL
            checkpoint(self.root, "s3b-" + "0" * 16 + "-1234abcd", self.files)  # of another target
            checkpoint(self.root, "nightly", self.files)
            self.remote.set("p/g/lock", b"a live run")
            self.assertIn("holds the lock", run()[0]["error"])
            self.assertEqual(len(os.listdir(self.root)), 3)  # the lock's owner may be using it
            self.remote.remove("p/g/lock")
            self.assertEqual(run()[0]["files"], 3)
        self.assertEqual(sorted(os.listdir(self.root)), ["nightly", "s3b-" + "0" * 16 + "-1234abcd"])


class ContractSuite:
    """What s3_backup relies on, asked of each store directly."""

    def test_create_and_replace_are_conditional(self):
        store = self.store
        self.assertTrue(store.create("k", b"one"))
        self.assertFalse(store.create("k", b"two"))
        data, token = store.get("k", 10)
        self.assertEqual(data, b"one")
        self.assertTrue(store.replace("k", b"two", token))
        self.assertFalse(store.replace("k", b"three", token))  # the token is stale now
        self.assertEqual(store.get("k", 10)[0], b"two")
        self.assertFalse(store.replace("missing", b"x", token))
        self.assertIsNone(store.get("missing", 10))
        self.assertIsNone(store.age("missing"))

    def test_get_reads_one_byte_past_the_limit_and_no_more(self):
        self.store.put("k", b"0123456789")
        self.assertEqual(self.store.get("k", 4)[0], b"01234")

    def test_age_is_by_the_stores_clock(self):
        self.store.put("k", b"x")
        self.assertLess(self.store.age("k")[1], timedelta(minutes=1))
        self.remote.skew = timedelta(days=1)  # the store's clock is a day ahead of ours
        self.assertGreater(self.store.age("k")[1], timedelta(hours=23))

    def test_files_listing_and_delete(self):
        path = self.root / "f"
        path.write_bytes(b"data" * 10)
        self.store.upload(path, "a/objects/x")
        self.store.put("a/backups/y.json", b"{}")
        self.store.put("b/z", b"z")
        size, body = self.store.open("a/objects/x")
        self.assertEqual((size, body.read(100)), (40, b"data" * 10))
        body.close()
        with self.assertRaises(backup_stores.Missing):
            self.store.open("nothing")
        self.assertEqual(sorted(self.store.list("a/")), ["a/backups/y.json", "a/objects/x"])
        self.assertEqual(self.store.list("a/objects/")["a/objects/x"][0], 40)
        self.assertEqual(self.store.dirs(""), {"a/", "b/"})
        self.assertEqual(self.store.dirs("a/"), {"a/backups/", "a/objects/"})
        self.store.delete(["a/objects/x", "a/not-there"])  # a missing key is fine
        self.assertEqual(sorted(self.store.list("a/")), ["a/backups/y.json"])


class NoSecretsTests(unittest.TestCase):
    CONNECTION = ("DefaultEndpointsProtocol=https;AccountName=acct;AccountKey=c2VjcmV0LWFjY291bnQta2V5LTEyMzQ=;"
                  "EndpointSuffix=core.windows.net")

    def test_scrub_removes_keys_signed_urls_and_headers(self):
        with patch.dict(os.environ, {"AZURE_STORAGE_CONNECTION_STRING": self.CONNECTION}):
            text = ("bad: " + self.CONNECTION + " at https://acct.blob.core.windows.net/c/b?sv=2024&sig=AbC%2Fdef&se=1 "
                    "and https://storage.googleapis.com/b/o?X-Goog-Signature=0123abcd&X-Goog-Credential=svc "
                    "Authorization: Bearer ya29.token-value")
            clean = backup_stores.scrub(text)
        for secret in ("c2VjcmV0LWFjY291bnQta2V5LTEyMzQ", "AbC%2Fdef", "0123abcd", "ya29.token-value", "sv=2024"):
            self.assertNotIn(secret, clean)
        self.assertIn("<hidden>", clean)
        self.assertIn("acct.blob.core.windows.net/c/b", clean)  # the place stays, for the person fixing it
        self.assertEqual(backup_stores.scrub("object not found: a/b"), "object not found: a/b")

    def test_a_failing_command_prints_no_credential(self):
        store = fake_object_stores.make("az")[0]

        class VendorError(Exception):
            pass

        store.errors = (VendorError,)
        message = "denied https://acct.blob.core.windows.net/c?sig=TOPSECRETSIG&sv=1 key " + self.CONNECTION
        with patch.dict(os.environ, {"AZURE_STORAGE_CONNECTION_STRING": self.CONNECTION}), \
                patch.object(store, "dirs", side_effect=VendorError(message)), \
                patch.object(backup_stores, "open_store", lambda *args: store), \
                patch("sys.stderr", io.StringIO()) as err, self.assertRaises(SystemExit) as stop:
            s3_backup.main(["status", "az://example-bucket/p"])
        self.assertEqual(stop.exception.code, 1)
        for secret in ("TOPSECRETSIG", "c2VjcmV0LWFjY291bnQta2V5LTEyMzQ", "sig="):
            self.assertNotIn(secret, err.getvalue())
        self.assertIn("VendorError", err.getvalue())
        with patch.object(store, "dirs", side_effect=KeyError("a bug")), \
                patch.object(backup_stores, "open_store", lambda *args: store), self.assertRaises(KeyError):
            s3_backup.main(["status", "az://example-bucket/p"])  # not a store failure: not hidden

    def test_a_backup_row_prints_no_credential(self):
        class Boom(Exception):
            pass

        store, remote = fake_object_stores.make("gs")
        with patch.dict(os.environ, {"AZURE_STORAGE_CONNECTION_STRING": self.CONNECTION}), \
                patch("neo4j.GraphDatabase.driver", lambda *a, **k: FakeDriver(["g"])), \
                patch.object(s3_backup, "bolt_auth", lambda: None), \
                patch("brainwire.client.GraphClient.checkpoint", side_effect=Boom("https://h/o?X-Goog-Signature=SIGSECRET1")):
            with tempfile.TemporaryDirectory() as root:
                (row,) = s3_backup.backup_all(store, "bolt://127.0.0.1:7687", "gs://example-bucket/p", root)
        self.assertNotIn("SIGSECRET1", row["error"])


class OpenStoreTests(unittest.TestCase):
    def test_only_the_three_schemes_open(self):
        for bad in ("ftp://b/p", "gcs://b/p", "s3://", "b/p"):
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                backup_stores.open_store(bad)

    def test_a_missing_library_says_what_to_install(self):
        for scheme, module, name in (("s3", "boto3", "boto3"), ("gs", "google.api_core.exceptions",
                                     "google-cloud-storage"), ("az", "azure.core", "azure-storage-blob")):
            with self.subTest(scheme=scheme), patch.dict(sys.modules, {module: None}):
                with self.assertRaisesRegex(RuntimeError, f"require {name}"):
                    backup_stores.open_store(f"{scheme}://b/p")

    @unittest.skipUnless(installed("boto3"), "boto3 is not installed")
    def test_s3_does_not_need_the_other_libraries(self):
        with patch.dict(sys.modules, {"google.api_core.exceptions": None, "azure.core": None}):
            with closing(backup_stores.open_store("s3://b/p")) as store:
                self.assertEqual(store.scheme, "s3")

    @unittest.skipUnless(installed("google.cloud.storage"), "google-cloud-storage is not installed")
    def test_google_client_is_built_for_an_emulator_without_credentials(self):
        store = backup_stores.open_store("gs://b/p", "http://127.0.0.1:4443")
        self.assertEqual((store.scheme, store.name), ("gs", "b"))
        with self.assertRaisesRegex(ValueError, "REQUESTS_CA_BUNDLE"):
            backup_stores.open_store("gs://b/p", None, "ca.pem")

    @unittest.skipUnless(installed("azure.storage.blob"), "azure-storage-blob is not installed")
    def test_azure_client_is_built_from_a_connection_string_or_an_account(self):
        connection = ("DefaultEndpointsProtocol=http;AccountName=devstoreaccount1;AccountKey=ZGV2LWtleS1ub3QtcmVhbA==;"
                      "BlobEndpoint=http://127.0.0.1:10000/devstoreaccount1;")
        with patch.dict(os.environ, {"AZURE_STORAGE_CONNECTION_STRING": connection}):
            self.assertEqual(backup_stores.open_store("az://box/p").name, "box")
        with patch.dict(os.environ, {}, clear=True), self.assertRaisesRegex(ValueError, "AZURE_STORAGE_ACCOUNT"):
            backup_stores.open_store("az://box/p")
        if installed("azure.identity"):
            with patch.dict(os.environ, {"AZURE_STORAGE_ACCOUNT": "acct"}, clear=True):
                self.assertEqual(backup_stores.open_store("az://box/p").name, "box")


for _kind in KINDS:
    for _suite in (BackupSuite, BackupAllSuite, ContractSuite):
        _name = f"{_suite.__name__[:-5]}Tests_{_kind}"
        globals()[_name] = type(_name, (_suite, Base), {"kind": _kind})
del _kind, _suite, _name


if __name__ == "__main__":
    unittest.main()
