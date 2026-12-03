"""Unit tests for the virtual-image acceptance script (no Docker needed)."""
from pathlib import Path
import sys
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parent))
import virtual_container as vc  # noqa: E402


class Mappings(unittest.TestCase):
    def test_self_check_passes(self):
        vc.self_check()

    def test_file_and_dir_variants_differ_only_in_source_and_tables(self):
        f, d = vc.mapping("file"), vc.mapping("dir")
        self.assertEqual(f["source"]["path"], "/work/shop.duckdb")
        self.assertEqual(d["source"]["path"], "/work/export")
        self.assertEqual(d["nodes"][0]["table"], "n_Person.graph.n_Person")
        self.assertEqual(f["nodes"][0]["table"], "people")
        self.assertEqual(f["edges"][0]["source"], d["edges"][0]["source"])

    def test_ungoverned_so_no_acl_columns(self):
        for kind in ("file", "dir"):
            m = vc.mapping(kind)
            self.assertFalse(m["governed"])
            self.assertTrue(all("acl" not in n for n in m["nodes"]))


if __name__ == "__main__":
    unittest.main()
