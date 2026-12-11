"""Seed and change the object-storage fixtures of the lake integration tests.

    python scripts/lake_it_seed.py seed            # everything the tests read
    python scripts/lake_it_seed.py append-parquet  # one more slice file in redshift/grow/
    python scripts/lake_it_seed.py append-delta    # one more commit on dbx/grow
    python scripts/lake_it_seed.py append-ducklake # one more snapshot of lk.grow
    python scripts/lake_it_seed.py append-onelake  # one more commit on the Azurite orders table

The `grow` tables hold a single id column and one row (id 1) after `seed`; every append adds
the next id, so a test that appends reads its own table and the others keep fixed contents.

Reads LAKE_S3_ENDPOINT (host:port), AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY and the libpq
variables (PGHOST, PGPORT, PGUSER, PGPASSWORD) from the environment; scripts/lake_it.sh sets them.
Needs pyarrow, deltalake and duckdb==2.0.1 (the extensions in ~/.duckdb/extensions).
Everything written here is synthetic.
"""
import decimal
import datetime as dt
import json
import os
import struct
import sys

import duckdb
import pyarrow as pa
import pyarrow.fs as pafs
import pyarrow.parquet as pq
from deltalake import DeltaTable, write_deltalake

BUCKET = "lake"
ENDPOINT = os.environ["LAKE_S3_ENDPOINT"]
KEY = os.environ["AWS_ACCESS_KEY_ID"]
SECRET = os.environ["AWS_SECRET_ACCESS_KEY"]
S3 = pafs.S3FileSystem(
    access_key=KEY, secret_key=SECRET, endpoint_override=ENDPOINT, scheme="http",
    allow_bucket_creation=True,
)
DELTA_OPTS = {
    "AWS_ENDPOINT_URL": "http://" + ENDPOINT,
    "AWS_ACCESS_KEY_ID": KEY,
    "AWS_SECRET_ACCESS_KEY": SECRET,
    "AWS_REGION": "us-east-1",
    "AWS_ALLOW_HTTP": "true",
    "AWS_S3_ALLOW_UNSAFE_RENAME": "true",
}
ITEMS = f"s3://{BUCKET}/dbx/items"
COLMAP = f"s3://{BUCKET}/dbx/named"


def put(path, table):
    with S3.open_output_stream(f"{BUCKET}/{path}") as out:
        pq.write_table(table, out, version="1.0", compression="snappy")


def put_bytes(path, data):
    with S3.open_output_stream(f"{BUCKET}/{path}") as out:
        out.write(data)


# ------------------------------------------------------------ Redshift-shaped UNLOAD output
# Names follow the UNLOAD documentation: <prefix><slice, 4 digits>_part_<part, 2 digits>.parquet,
# `<prefix>manifest` for MANIFEST, and Hive folders for PARTITION BY (the partition column is
# not written to the files).

def orders(ids, slice_no):
    n = len(ids)
    return pa.table({
        "order_id": pa.array(ids, pa.int64()),
        "customer_id": pa.array([1 + i % 3 for i in ids], pa.int64()),
        # DECIMAL(18,2), TIMESTAMP, BOOLEAN, SMALLINT, VARCHAR; SUPER is unloaded as JSON text.
        "amount": pa.array([decimal.Decimal(i) / 4 for i in ids], pa.decimal128(18, 2)),
        "placed_at": pa.array([dt.datetime(2024, 3, 1, 12, 0, 0, 500000) + dt.timedelta(days=i) for i in ids], pa.timestamp("us")),
        "paid_at": pa.array([dt.datetime(2024, 3, 2, 8, 0, 0)] * n, pa.timestamp("us")),  # TIMESTAMPTZ: no zone is written
        "paid": pa.array([i % 2 == 0 for i in ids], pa.bool_()),
        "qty": pa.array([i * 10 for i in ids], pa.int16()),
        "note": pa.array([f"order {i}" for i in ids] if slice_no == 0 else [None] * n, pa.string()),
        "attrs": pa.array(['{"gift":true,"tags":["a","b"]}'] * n, pa.string()),
    })


def seed_redshift():
    put("redshift/orders/0000_part_00.parquet", orders([1, 2, 3], 0))
    put("redshift/orders/0001_part_00.parquet", orders([4, 5, 6], 1))
    put_bytes("redshift/orders/manifest", json.dumps({"entries": []}).encode())
    # A name prefix instead of a folder: the table path is a glob.
    cust = lambda ids: pa.table({
        "customer_id": pa.array(ids, pa.int64()),
        "name": pa.array([f"Customer {i}" for i in ids], pa.string()),
    })
    put("redshift/customers_0000_part_00.parquet", cust([1, 2]))
    put("redshift/customers_0001_part_00.parquet", cust([3]))
    put_bytes("redshift/customers_manifest", b"{}")
    # PARTITION BY (region)
    for region, ids in (("eu", [1, 2]), ("us", [3])):
        put(f"redshift/sales/region={region}/0000_part_00.parquet", pa.table({
            "sale_id": pa.array(ids, pa.int64()),
            "total": pa.array([float(i) * 1.5 for i in ids], pa.float64()),
        }))
    put("redshift/sales/region=__HIVE_DEFAULT_PARTITION__/0000_part_00.parquet", pa.table({
        "sale_id": pa.array([9], pa.int64()), "total": pa.array([0.5], pa.float64()),
    }))


def append_parquet():
    n = len(S3.get_file_info(pafs.FileSelector(f"{BUCKET}/redshift/grow")))
    put(f"redshift/grow/{n:04d}_part_00.parquet", pa.table({"id": pa.array([n + 1], pa.int64())}))


# ------------------------------------------------------------ Databricks-shaped Delta tables

Z85 = "0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ.-:+=^!/*?&<>()[]{}@%$#"


def z85(b):
    out = ""
    for i in range(0, len(b), 4):
        v = struct.unpack(">I", b[i:i + 4])[0]
        out += "".join(Z85[(v // 85 ** k) % 85] for k in range(4, -1, -1))
    return out


def inline_dv(rows):
    """A Delta deletion vector (storage type `i`): one Roaring array container, bucket 0."""
    n = len(rows)
    bitmap = struct.pack("<II", 12346, 1) + struct.pack("<HH", 0, n - 1) + struct.pack("<I", 16)
    bitmap += struct.pack(f"<{n}H", *rows)
    body = struct.pack("<iqi", 1681511377, 1, 0) + bitmap
    size = len(body)
    return {"storageType": "i", "pathOrInlineDv": z85(body + b"\0" * (-size % 4)),
            "sizeInBytes": size, "cardinality": n}


def seed_delta():
    acl = lambda ids: [["user:a"] if i % 2 == 0 else ["user:b"] for i in ids]
    first = pa.table({
        "id": pa.array(range(5), pa.int64()), "p": ["a", "a", "b", "b", "b"],
        "v": [1.0, 2, 3, 4, 5], "acl_allow": pa.array(acl(range(5)), pa.list_(pa.string())),
    })
    write_deltalake(ITEMS, first, partition_by=["p"], storage_options=DELTA_OPTS,
                    configuration={"delta.enableDeletionVectors": "true"})
    for i in range(12):  # 13 commits so far: one checkpoint is written at the end
        ids = [100 + i]
        write_deltalake(ITEMS, pa.table({
            "id": pa.array(ids, pa.int64()), "p": ["a"], "v": [float(i)],
            "acl_allow": pa.array(acl(ids), pa.list_(pa.string()))}),
            mode="append", storage_options=DELTA_OPTS)
    DeltaTable(ITEMS, storage_options=DELTA_OPTS).create_checkpoint()
    # Schema evolution: a column added by a later commit.
    write_deltalake(ITEMS, pa.table({
        "id": pa.array([200], pa.int64()), "p": ["b"], "v": [9.0], "extra": ["x"],
        "acl_allow": pa.array(acl([200]), pa.list_(pa.string()))}),
        mode="append", schema_mode="merge", storage_options=DELTA_OPTS)
    # A delete that rewrites the file.
    DeltaTable(ITEMS, storage_options=DELTA_OPTS).delete("id = 1")
    # A delete by deletion vector (delta-rs does not write them; this is the commit a
    # Databricks DELETE writes with deletion vectors on): row 0 of the p=b file, id 2.
    t = DeltaTable(ITEMS, storage_options=DELTA_OPTS)
    adds = pa.table(t.get_add_actions(flatten=True)).to_pylist()
    f = next(a for a in adds if a["partition.p"] == "b" and a["num_records"] == 3)
    ts = f["modification_time"]
    ms = int(ts.timestamp() * 1000) if hasattr(ts, "timestamp") else int(ts)
    log = "".join(json.dumps(x) + "\n" for x in (
        {"remove": {"path": f["path"], "deletionTimestamp": ms, "dataChange": True}},
        {"add": {"path": f["path"], "partitionValues": {"p": "b"}, "size": f["size_bytes"],
                 "modificationTime": ms, "dataChange": True, "stats": None,
                 "deletionVector": inline_dv([0])}},
    ))
    put_bytes(f"dbx/items/_delta_log/{t.version() + 1:020d}.json", log.encode())
    # Column mapping mode `name`.
    named = pa.table({"id": pa.array(range(3), pa.int64()), "title": ["a", "b", "c"]})
    write_deltalake(COLMAP, named, storage_options=DELTA_OPTS,
                    configuration={"delta.columnMapping.mode": "name"})
    write_deltalake(COLMAP, pa.table({"id": pa.array([3], pa.int64()), "title": ["d"]}),
                    mode="append", storage_options=DELTA_OPTS)


GROW = f"s3://{BUCKET}/dbx/grow"


def append_delta():
    n = DeltaTable(GROW, storage_options=DELTA_OPTS).version() + 2
    write_deltalake(GROW, pa.table({"id": pa.array([n], pa.int64())}), mode="append",
                    storage_options=DELTA_OPTS)


# ------------------------------------------------------------ DuckLake: Postgres catalog + S3

def lake():
    c = duckdb.connect()
    c.execute(f"SET extension_directory='{os.path.expanduser('~/.duckdb/extensions')}'")
    c.execute("LOAD ducklake; LOAD postgres; LOAD httpfs")
    c.execute(f"CREATE SECRET (TYPE s3, KEY_ID '{KEY}', SECRET '{SECRET}', ENDPOINT '{ENDPOINT}', "
              "URL_STYLE 'path', USE_SSL false)")
    meta = (f"ducklake:postgres:dbname=lake_meta host={os.environ['PGHOST']} "
            f"port={os.environ['PGPORT']} user={os.environ['PGUSER']}")
    c.execute(f"ATTACH '{meta}' AS lk (DATA_PATH 's3://{BUCKET}/ducklake/')")
    return c


def seed_grow():
    put("redshift/grow/0000_part_00.parquet", pa.table({"id": pa.array([1], pa.int64())}))
    write_deltalake(GROW, pa.table({"id": pa.array([1], pa.int64())}), storage_options=DELTA_OPTS)
    lake().execute("CREATE TABLE lk.grow(id BIGINT); INSERT INTO lk.grow VALUES (1)")


def seed_ducklake():
    c = lake()
    c.execute("CREATE TABLE lk.people(id BIGINT, name VARCHAR, acl_allow VARCHAR[])")
    c.execute("INSERT INTO lk.people VALUES (1, 'Ana', ['user:a']), (2, 'Bo', ['user:b'])")
    c.execute("INSERT INTO lk.people VALUES (3, 'Cy', ['user:a','user:b'])")


def append_ducklake():
    c = lake()
    n = c.execute("SELECT count(*) + 1 FROM lk.grow").fetchone()[0]
    c.execute(f"INSERT INTO lk.grow VALUES ({n})")


# ------------------------------------------------- a OneLake-shaped Delta table on Azurite
# AZURITE_BLOB (http://127.0.0.1:10000/devstoreaccount1) and ONELAKE_LOCAL (a local mirror the
# commits are written to, then uploaded) come from scripts/lake_it.sh. Azurite's account and
# key are its public development defaults.
AZ_ACCOUNT = "devstoreaccount1"
AZ_KEY = "Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw=="
ONELAKE_TABLE = "wsdemo/lh.Lakehouse/Tables/dbo/orders"


def az_put(path, body=b"", query="", headers=None):
    """A Blob service PUT signed with the account key (Shared Key, path-style emulator URL)."""
    import base64, hashlib, hmac, urllib.request
    from email.utils import formatdate
    h = {"x-ms-date": formatdate(usegmt=True), "x-ms-version": "2021-08-06", **(headers or {})}
    canon = "".join(f"{k}:{v}\n" for k, v in sorted(h.items()))
    resource = f"/{AZ_ACCOUNT}/{AZ_ACCOUNT}/{path}" + ("\n" + query.replace("=", ":") if query else "")
    length = str(len(body)) if body else ""
    sign = f"PUT\n\n\n{length}\n\napplication/octet-stream\n\n\n\n\n\n\n" + canon + resource
    sig = base64.b64encode(hmac.new(base64.b64decode(AZ_KEY), sign.encode(), hashlib.sha256).digest())
    url = os.environ["AZURITE_BLOB"] + "/" + path + ("?" + query if query else "")
    req = urllib.request.Request(url, data=body, method="PUT", headers={
        **h, "Authorization": f"SharedKey {AZ_ACCOUNT}:{sig.decode()}",
        "Content-Length": str(len(body)), "Content-Type": "application/octet-stream"})
    try:
        urllib.request.urlopen(req)
    except urllib.error.HTTPError as e:
        if e.code != 409:  # the container exists
            raise


def upload_onelake():
    local = os.environ["ONELAKE_LOCAL"]
    for root, _, files in os.walk(local):
        for f in files:
            full = os.path.join(root, f)
            with open(full, "rb") as fh:
                az_put(f"{ONELAKE_TABLE}/{os.path.relpath(full, local)}", fh.read(),
                       headers={"x-ms-blob-type": "BlockBlob"})


def onelake_rows(ids):
    return pa.table({"order_id": pa.array(ids, pa.int64()),
                     "status": pa.array([f"s{i}" for i in ids], pa.string())})


def seed_onelake():
    az_put("wsdemo", query="restype=container")
    write_deltalake(os.environ["ONELAKE_LOCAL"], onelake_rows([1, 2]))
    upload_onelake()


def append_onelake():
    dt = DeltaTable(os.environ["ONELAKE_LOCAL"])
    write_deltalake(os.environ["ONELAKE_LOCAL"], onelake_rows([dt.version() + 3]), mode="append")
    upload_onelake()


def main():
    cmd = sys.argv[1]
    if cmd == "seed":
        try:
            S3.create_dir(BUCKET)
        except Exception as e:  # the bucket may exist
            print("bucket:", e)
        seed_redshift()
        seed_delta()
        seed_ducklake()
        seed_grow()
        if os.environ.get("AZURITE_BLOB"):
            seed_onelake()
    else:
        {"append-parquet": append_parquet, "append-delta": append_delta,
         "append-ducklake": append_ducklake, "append-onelake": append_onelake}[cmd]()


if __name__ == "__main__":
    main()
