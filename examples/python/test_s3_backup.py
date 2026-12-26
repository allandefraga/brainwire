from datetime import datetime, timedelta, timezone
from email.utils import format_datetime
import hashlib
import io
import json
import os
from pathlib import Path
import tempfile
import time
import unittest
from unittest.mock import patch

from examples.python import s3_backup

URI = "s3://example-bucket/store/research"
ROOT = "store/research/"


class Failure(Exception):
    def __init__(self, status):
        self.response = {"ResponseMetadata": {"HTTPStatusCode": status}}


class S3:
    """In-memory store; `skew` moves the store's clock away from the local one."""

    def __init__(self, page=2):
        self.objects, self.when, self.page = {}, {}, page
        self.skew = timedelta(0)
        self.fail_put = None  # key prefix whose PUT raises
        self.after_get = None  # called with the key after each get_object
        self.uploads, self.deleted = [], []

    def now(self):
        return datetime.now(timezone.utc) + self.skew

    def get_paginator(self, operation):
        assert operation == "list_objects_v2"
        return self

    def paginate(self, *, Bucket, Prefix, Delimiter=None):
        keys = sorted(key for key in self.objects if key.startswith(Prefix))
        if Delimiter:
            groups = sorted({Prefix + key[len(Prefix):].split(Delimiter)[0] + Delimiter
                             for key in keys if Delimiter in key[len(Prefix):]})
            for index in range(0, len(groups), self.page):
                yield {"CommonPrefixes": [{"Prefix": p} for p in groups[index:index + self.page]]}
            return
        for index in range(0, len(keys), self.page):
            yield {"Contents": [{"Key": k, "Size": len(self.objects[k]), "LastModified": self.when[k]}
                                for k in keys[index:index + self.page]]}

    def _store(self, Key, data, IfNoneMatch=None, IfMatch=None):
        if self.fail_put and Key.startswith(self.fail_put):
            raise OSError("injected upload failure")
        if IfNoneMatch == "*" and Key in self.objects:
            raise Failure(412)
        if IfMatch and (Key not in self.objects or hashlib.md5(self.objects[Key]).hexdigest() != IfMatch):
            raise Failure(412)
        self.objects[Key], self.when[Key] = data, self.now()

    def put_object(self, *, Bucket, Key, Body, IfNoneMatch=None, IfMatch=None):
        self._store(Key, Body, IfNoneMatch, IfMatch)

    def upload_file(self, filename, Bucket, Key, ExtraArgs=None, Config=None):
        self.uploads.append(Key)
        self._store(Key, Path(filename).read_bytes())

    def get_object(self, *, Bucket, Key):
        if Key not in self.objects:
            raise Failure(404)
        data = self.objects[Key]
        if self.after_get:
            self.after_get(Key)
        return {"Body": io.BytesIO(data), "ContentLength": len(data), "ETag": hashlib.md5(data).hexdigest()}

    def head_object(self, *, Bucket, Key):
        if Key not in self.objects:
            raise Failure(404)
        return {"LastModified": self.when[Key], "ETag": hashlib.md5(self.objects[Key]).hexdigest(),
                "ResponseMetadata": {"HTTPHeaders": {"date": format_datetime(self.now(), usegmt=True)}}}

    def delete_object(self, *, Bucket, Key):
        self.objects.pop(Key, None)

    def delete_objects(self, *, Bucket, Delete):
        for item in Delete["Objects"]:
            self.deleted.append(item["Key"])
            self.objects.pop(item["Key"], None)
        return {}

    def keys(self, part):
        return sorted(key for key in self.objects if part in key)


def checkpoint(root, name, files):
    path = Path(root) / name
    path.mkdir()
    for file, data in files.items():
        (path / file).write_bytes(data)
    return path


class Base(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.remote = S3()
        patcher = patch.object(s3_backup, "transfer_config", lambda: None)
        patcher.start()
        self.addCleanup(patcher.stop)
        self.files = {"CURRENT": b"MANIFEST-000001\n", "000001.sst": b"a" * 100, "000002.sst": b"b" * 100}
        self.count = 0

    def backup(self, **changes):
        self.files.update(changes)
        self.count += 1
        source = checkpoint(self.root, f"cp{self.count}", self.files)
        row = s3_backup.upload(self.remote, source, URI)
        # Backups of the same second sort by their random suffix: give each a later time.
        new = f"2026010{self.count}T000000Z-{row['backup'].split('-')[1]}"
        old = f"{ROOT}backups/{row['backup']}.json"
        self.remote.objects[f"{ROOT}backups/{new}.json"] = self.remote.objects.pop(old)
        self.remote.when[f"{ROOT}backups/{new}.json"] = self.remote.when.pop(old)
        return {**row, "backup": new}

    def restore(self, name="out", backup=None):
        return s3_backup.restore(self.remote, URI, self.root / name, backup)


class S3BackupTests(Base):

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
        self.remote.put_object(Bucket="b", Key=ROOT + "objects/" + digest, Body=b"short")
        self.backup()
        self.assertEqual(self.remote.objects[ROOT + "objects/" + digest], b"a" * 100)

    def test_identical_files_are_sent_once(self):
        row = self.backup(**{"000003.sst": b"a" * 100})
        self.assertEqual((row["files"], row["uploaded_files"]), (4, 3))

    def test_crash_before_the_manifest_leaves_the_earlier_backup_and_a_rerun_works(self):
        first = self.backup()
        self.remote.fail_put = ROOT + "backups/"
        with self.assertRaisesRegex(OSError, "injected"):
            self.backup(**{"000003.sst": b"new"})
        self.assertEqual(self.remote.keys("lock"), [])
        self.assertEqual(len(self.remote.keys("backups/")), 1)
        self.assertEqual(self.restore("old")["backup"], first["backup"])
        self.remote.fail_put = None
        again = s3_backup.upload(self.remote, self.root / "cp2", URI)
        self.assertEqual(again["uploaded_files"], 0)  # the crashed run's objects are reused
        self.assertEqual(self.restore("new")["files"], 4)

    def test_lock_lost_before_the_manifest_writes_nothing(self):
        def steal(path, bucket, key, **kwargs):
            self.remote.objects[ROOT + "lock"] = b"someone else"

        with patch.object(self.remote, "upload_file", steal):
            with self.assertRaisesRegex(RuntimeError, "lost the lock"):
                self.backup()
        self.assertEqual(self.remote.keys("backups/"), [])
        self.assertEqual(self.remote.objects[ROOT + "lock"], b"someone else")  # not ours to delete

    def test_lock_held_by_another_is_refused_and_a_stale_one_replaced(self):
        self.remote.put_object(Bucket="b", Key=ROOT + "lock", Body=b"other")
        with self.assertRaisesRegex(RuntimeError, "holds the lock"):
            self.backup()
        self.assertEqual(self.remote.keys("objects/"), [])
        # Only the store's clock counts: a local clock a day ahead changes nothing.
        with patch.object(s3_backup, "datetime", wraps=datetime):
            with self.assertRaisesRegex(RuntimeError, "holds the lock"):
                self.backup()
        self.remote.when[ROOT + "lock"] -= timedelta(hours=25)
        self.assertEqual(self.backup()["files"], 3)
        self.assertEqual(self.remote.keys("lock"), [])

    def test_a_live_run_renews_its_lock_and_never_one_that_was_taken(self):
        key = ROOT + "lock"
        with patch.object(s3_backup, "RENEW", 0.01), s3_backup.Lock(self.remote, "b", ROOT) as lock:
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
        report = s3_backup.prune(self.remote, URI, 1, dry_run=True)
        self.assertEqual((len(report["deleted_backups"]), report["deleted_objects"]), (2, 1))
        self.assertEqual(self.remote.deleted, [])
        s3_backup.prune(self.remote, URI, 1)
        self.assertEqual(len(self.remote.keys("backups/")), 1)
        self.assertEqual(len(self.remote.keys("objects/")), 4)  # CURRENT, 000001, 000002(c), 000003
        self.assertEqual(self.remote.keys("lock"), [])
        self.assertEqual(self.restore()["files"], 4)

    def test_prune_validates_keep(self):
        self.backup()
        with self.assertRaisesRegex(ValueError, "at least 1"):
            s3_backup.prune(self.remote, URI, 0)

    def test_prune_never_deletes_with_a_lost_lock(self):
        for index in range(3):
            self.backup(**{"000003.sst": bytes([index])})
        fired = []

        def steal(key):
            if not fired and "backups/" in key:
                fired.append(key)
                self.remote.objects[ROOT + "lock"] = b"someone else"

        self.remote.after_get = steal
        with self.assertRaisesRegex(RuntimeError, "lost the lock"):
            s3_backup.prune(self.remote, URI, 1)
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
                    s3_backup.prune(self.remote, URI, 1)
                self.assertEqual(self.remote.deleted, [])
                self.assertEqual(len(self.remote.keys("backups/")), 3)
                self.assertEqual(len(self.remote.keys("objects/")), objects)
                self.assertEqual(self.remote.keys("lock"), [])

    def test_prune_with_no_backups_refuses_to_delete_objects(self):
        self.remote.objects[ROOT + "objects/" + "0" * 64] = b"orphan"
        self.remote.when[ROOT + "objects/" + "0" * 64] = self.remote.now()
        with self.assertRaisesRegex(ValueError, "no backups"):
            s3_backup.prune(self.remote, URI, 1)
        self.assertEqual(self.remote.deleted, [])

    def test_damaged_object_is_refused_at_restore(self):
        self.backup()
        digest = hashlib.sha256(b"a" * 100).hexdigest()
        for damaged in (b"x" * 100, b"a" * 99, b"a" * 101):
            with self.subTest(size=len(damaged)):
                self.remote.objects[ROOT + "objects/" + digest] = damaged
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
        self.remote.objects[ROOT.replace("research", "other") + key.split(ROOT)[1]] = self.remote.objects[key]
        self.remote.when[ROOT.replace("research", "other") + key.split(ROOT)[1]] = self.remote.now()
        with self.assertRaisesRegex(ValueError, "invalid backup manifest"):
            s3_backup.restore(self.remote, "s3://example-bucket/store/other", self.root / "out")

    def test_upload_refuses_nested_and_incomplete_checkpoints(self):
        nested = checkpoint(self.root, "nested", self.files)
        (nested / "sub").mkdir()
        (nested / "sub" / "x").write_bytes(b"x")
        with self.assertRaisesRegex(ValueError, "flat checkpoint"):
            s3_backup.upload(self.remote, nested, URI)
        with self.assertRaisesRegex(ValueError, "flat checkpoint"):
            s3_backup.upload(self.remote, checkpoint(self.root, "empty", {"x": b"x"}), URI)
        self.assertEqual(self.remote.objects, {})

    def test_status_ages_and_exit_codes(self):
        self.backup()
        other = "s3://example-bucket/store/aged"
        source = checkpoint(self.root, "other", self.files)
        s3_backup.upload(self.remote, source, other)
        for key in self.remote.keys("aged/backups/"):
            self.remote.when[key] -= timedelta(hours=30)
        rows, failed = s3_backup.status(self.remote, "s3://example-bucket/store")
        self.assertFalse(failed)
        self.assertEqual([row["graph"] for row in rows], ["aged", "research"])
        self.assertEqual((rows[0]["backups"], rows[0]["bytes"]), (1, 216))
        self.assertAlmostEqual(rows[0]["age_hours"], 30, delta=0.1)
        rows, failed = s3_backup.status(self.remote, "s3://example-bucket/store", max_age=24)
        self.assertTrue(failed)
        self.assertIn("older", rows[0]["problem"])
        self.assertNotIn("problem", rows[1])
        # a graph with no backup, and a newest manifest that does not parse
        rows, failed = s3_backup.status(self.remote, "s3://example-bucket/store", graphs=["never"])
        self.assertTrue(failed and rows[1]["problem"] == "no good backup")
        key = self.remote.keys("research/backups/")[0]
        self.remote.objects[key] = b"damaged"
        rows, failed = s3_backup.status(self.remote, "s3://example-bucket/store")
        self.assertTrue(failed)
        self.assertEqual(rows[1]["problem"], "no good backup")
        self.assertEqual(s3_backup.status(S3(), "s3://example-bucket/empty"), ([], True))

    def test_a_retired_graph_raises_no_alert_until_it_is_backed_up_again(self):
        store = "s3://example-bucket/store"
        with self.assertRaisesRegex(ValueError, "nothing to retire"):
            s3_backup.retire(self.remote, URI)
        self.backup()
        for key in self.remote.keys("research/backups/"):
            self.remote.when[key] -= timedelta(hours=30)
        self.assertTrue(s3_backup.status(self.remote, store, max_age=24)[1])
        s3_backup.retire(self.remote, URI)
        rows, failed = s3_backup.status(self.remote, store, max_age=24)
        self.assertFalse(failed)
        self.assertTrue(rows[0]["retired"] and rows[0]["backups"] == 1)
        self.assertTrue(s3_backup.status(self.remote, store, 24, ["research"])[1])  # named: it must have one
        self.remote.when[ROOT + "retired"] -= timedelta(hours=40)  # a backup came after it
        self.assertTrue(s3_backup.status(self.remote, store, max_age=24)[1])

    def test_listing_has_no_page_cap(self):
        for index in range(300):
            self.remote.put_object(Bucket="b", Key=f"{ROOT}objects/{index:064x}", Body=b"x")
        self.assertEqual(len(s3_backup.sizes(self.remote, "b", ROOT + "objects/")), 300)

    def test_locations(self):
        self.assertEqual(s3_backup.location("s3://b-1/a/b", graph=True), ("b-1", "a/b/"))
        self.assertEqual(s3_backup.location("s3://b-1"), ("b-1", ""))
        for bad in ("http://b/a", "s3://b/a/../x", "s3://b/a?x=1", "s3://b/a b", "s3://b"):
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


class BackupAllTests(Base):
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
            rows = s3_backup.backup_all(self.remote, "bolt://127.0.0.1:7687", "s3://example-bucket/p", self.root)
        by_graph = {row["graph"]: row for row in rows}
        self.assertIn("checkpoint refused", by_graph["broken"]["error"])
        self.assertTrue(by_graph["lake"]["virtual"])
        s3_backup.restore(self.remote, "s3://example-bucket/p/lake", self.root / "restored")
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
            (row,) = s3_backup.backup_all(self.remote, "bolt://127.0.0.1:7687", "s3://example-bucket/p", self.root)
        self.assertIn("injected", row["error"])
        self.assertEqual(os.listdir(self.root), [])

    def test_a_run_removes_the_checkpoint_a_dead_one_left_and_no_other(self):
        from brainwire.client import GraphClient

        def make(client, name):
            left.append(name)
            checkpoint(self.root, name, self.files)
            return {"name": name}

        def run():
            return s3_backup.backup_all(self.remote, "bolt://127.0.0.1:7687", "s3://example-bucket/p", self.root)

        left = []
        with patch("neo4j.GraphDatabase.driver", lambda *a, **k: FakeDriver(["g"])), \
                patch.object(GraphClient, "checkpoint", make), \
                patch.object(s3_backup, "bolt_auth", lambda: None):
            run()
            checkpoint(self.root, left[0], self.files)  # as after a SIGKILL
            checkpoint(self.root, "s3b-" + "0" * 16 + "-1234abcd", self.files)  # of another target
            checkpoint(self.root, "nightly", self.files)
            self.remote.put_object(Bucket="b", Key="p/g/lock", Body=b"a live run")
            self.assertIn("holds the lock", run()[0]["error"])
            self.assertEqual(len(os.listdir(self.root)), 3)  # the lock's owner may be using it
            self.remote.delete_object(Bucket="b", Key="p/g/lock")
            self.assertEqual(run()[0]["files"], 3)
        self.assertEqual(sorted(os.listdir(self.root)), ["nightly", "s3b-" + "0" * 16 + "-1234abcd"])


if __name__ == "__main__":
    unittest.main()
