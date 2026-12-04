"""Generates the Delta fixture: table `items/` at versions 0 (two rows) and 1 (one appended
row), plus `v2/`, the commit of a third version (one more row) kept apart so a test can add it
by copying. Run from this directory: python make.py (needs deltalake and pyarrow)."""
import shutil
import pyarrow as pa
from deltalake import write_deltalake

schema = pa.schema([("id", pa.int64()), ("acl_allow", pa.list_(pa.string())), ("n", pa.int64())])

def rows(*r):
    return pa.table(
        {"id": [x[0] for x in r], "acl_allow": [x[1] for x in r], "n": [x[2] for x in r]}, schema=schema
    )

for d in ("items", "v2", "_scratch"):
    shutil.rmtree(d, ignore_errors=True)
write_deltalake("_scratch", rows((1, ["user:a"], 10), (2, ["user:b"], 20)))
write_deltalake("_scratch", rows((3, ["user:a", "user:b"], 30)), mode="append")
shutil.copytree("_scratch", "items")
write_deltalake("_scratch", rows((4, ["user:a"], 40)), mode="append")
import glob, os
os.makedirs("v2/_delta_log")
shutil.copy("_scratch/_delta_log/00000000000000000002.json", "v2/_delta_log/")
old = {os.path.basename(p) for p in glob.glob("items/*.parquet")}
for p in glob.glob("_scratch/*.parquet"):
    if os.path.basename(p) not in old:
        shutil.copy(p, "v2/")
shutil.rmtree("_scratch")
