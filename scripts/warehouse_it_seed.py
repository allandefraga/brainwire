"""Synthetic fixtures for scripts/warehouse_it.sh: the same rows as a DuckDB file (the oracle,
read by the duckdb source and served by the Databricks mock) and as SQL for the PostgreSQL
stand-in of Redshift, where list columns are JSON text.

    python scripts/warehouse_it_seed.py <dir>   # writes <dir>/oracle.duckdb and <dir>/pg.sql
"""
import datetime
import decimal
import json
import struct
import sys
from pathlib import Path

import duckdb

REGIONS = ["north", "south", "east", "west"]
UTC = datetime.timezone.utc


def nick(i):
    # 'AB' and 'ab' differ in DuckDB; the stand-ins compare them case-insensitively, as a
    # Redshift CASE_INSENSITIVE column or a Databricks UTF8_LCASE one does.
    return {1: "AB", 2: "ab"}.get(i, None if i % 60 == 0 else f"n{i}")


def customers():
    for i in range(1, 301):
        allow = None if i % 50 == 0 else (["group:vip"] if i % 7 == 0 else ["group:all", f"user:u{i % 5}"])
        # ratio needs 16 or 17 significant digits; seen_at is a TIMESTAMPTZ with microseconds.
        seen = datetime.datetime(2024, 1, 1, tzinfo=UTC) + datetime.timedelta(hours=i, microseconds=123456)
        yield (i, f"cust-{i:03}", REGIONS[i % 4], i * 0.5, i % 3 != 0,
               datetime.date(2024, 1, 1) + datetime.timedelta(days=i), allow, i / 3, seen, nick(i))


def float32(x):
    return struct.unpack("f", struct.pack("f", x))[0]


def products():
    for j in range(41):
        # 1000 + 2**-14 needs 9 digits as a float4; Redshift prints 8 (review I2-R). 2**24: an
        # integer literal past it compares as a float4 in DuckDB and as a float8 in Redshift.
        weight = {39: 1000.00006103515625, 40: 16777216.0}.get(j, float32(j * 1.1))
        restricted = j % 5 == 0 and j != 40
        yield (f"SKU-{j:02}", f"product {j}", ["group:restricted"] if restricted else ["group:all"],
               weight)


def orders():
    for k in range(1, 1501):
        yield (k, (k * 37) % 300 + 1, f"SKU-{(k * 11) % 40:02}", k % 5 + 1)


BIG = 2**63 - 1


def entries():
    # Group 1 sums to exactly 2**63 - 1 through an intermediate overflow of a BIGINT sum; group 2
    # overflows BIGINT; group 3 has NULL amounts only. units is a DECIMAL(18,0), read as an integer;
    # price a DECIMAL(12,2), read as a float.
    rows = [(1, BIG, 1, 10, True), (2, 1, 1, 20, False), (3, -1, 1, None, True),
            (4, 9 * 10**18, 2, 30, None), (5, 9 * 10**18, 2, 40, False),
            (6, None, 3, 50, True), (7, None, 3, None, None)]
    for k in range(8, 40):
        rows.append((k, k * 1000 + 7, 4 + k % 3, k * 3, k % 2 == 0))
    for r in rows:
        price = None if r[0] == 7 else decimal.Decimal(r[0] * 37 % 1000 - 300) / 100
        yield r + (price, None if r[0] % 9 == 0 else ["group:all"] if r[0] % 4 else ["group:vip"])


def lit(v):
    if v is None:
        return "NULL"
    if isinstance(v, bool):
        return "TRUE" if v else "FALSE"
    if isinstance(v, (int, float, decimal.Decimal)):
        return str(v) if isinstance(v, decimal.Decimal) else repr(v)
    if isinstance(v, datetime.datetime):
        return f"TIMESTAMPTZ '{v.isoformat(sep=' ')}'"
    if isinstance(v, datetime.date):
        return f"DATE '{v.isoformat()}'"
    if isinstance(v, list):
        return "'" + json.dumps(v).replace("'", "''") + "'"
    return "'" + str(v).replace("'", "''") + "'"


def main(out: Path):
    out.mkdir(parents=True, exist_ok=True)
    db = out / "oracle.duckdb"
    db.unlink(missing_ok=True)
    con = duckdb.connect(str(db))
    con.execute("SET TimeZone = 'UTC'")
    con.execute("CREATE TABLE customers (id BIGINT, name VARCHAR, region VARCHAR, score DOUBLE,"
                " active BOOLEAN, joined DATE, acl_allow VARCHAR[], ratio DOUBLE,"
                " seen_at TIMESTAMPTZ, nick VARCHAR)")
    con.executemany("INSERT INTO customers VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)", list(customers()))
    con.execute("CREATE TABLE products (sku VARCHAR, title VARCHAR, acl_allow VARCHAR[], weight FLOAT)")
    con.executemany("INSERT INTO products VALUES (?, ?, ?, ?)", list(products()))
    con.execute("CREATE TABLE orders (order_id BIGINT, customer_id BIGINT, sku VARCHAR, qty BIGINT)")
    con.executemany("INSERT INTO orders VALUES (?, ?, ?, ?)", list(orders()))
    con.execute("CREATE TABLE entries (id BIGINT, amount BIGINT, grp BIGINT, units DECIMAL(18,0),"
                " flag BOOLEAN, price DECIMAL(12,2), acl_allow VARCHAR[])")
    con.executemany("INSERT INTO entries VALUES (?, ?, ?, ?, ?, ?, ?)", list(entries()))
    con.close()

    sql = [
        "DROP SCHEMA IF EXISTS shop CASCADE;",
        "CREATE SCHEMA shop;",
        # Case-insensitive equality, like a Redshift CASE_INSENSITIVE column.
        "CREATE COLLATION IF NOT EXISTS ci (provider = icu, locale = 'und-u-ks-level2',"
        " deterministic = false);",
        "CREATE TABLE shop.customers (id bigint, name varchar(64), region varchar(16),"
        " score double precision, active boolean, joined date, acl_allow varchar(256),"
        " ratio double precision, seen_at timestamptz, nick varchar(16) COLLATE ci);",
        "CREATE TABLE shop.products (sku varchar(16), title varchar(64), acl_allow varchar(256),"
        " weight real);",
        "CREATE TABLE shop.orders (order_id bigint, customer_id bigint, sku varchar(16), qty integer);",
        "CREATE TABLE shop.entries (id bigint, amount bigint, grp integer, units numeric(18,0),"
        " flag boolean, price numeric(12,2), acl_allow varchar(256));",
        # A table read slowly, for the deadline test: every row sleeps 50 ms (the sleep is
        # correlated with the row, or PostgreSQL runs it once).
        "CREATE VIEW shop.slow_customers AS SELECT c.* FROM shop.customers c,"
        " LATERAL (SELECT pg_sleep(0.05 + c.id * 0)) s;",
        # A view that fails when read, for the error test (a server error, not a cancel).
        "CREATE VIEW shop.failing_customers AS SELECT 1 / (c.id - c.id) AS id, c.name"
        " FROM shop.customers c;",
    ]
    for table, rows in (("customers", customers()), ("products", products()), ("orders", orders()),
                        ("entries", entries())):
        values = ",\n".join("(" + ", ".join(lit(v) for v in r) + ")" for r in rows)
        sql.append(f"INSERT INTO shop.{table} VALUES\n{values};")
    # Copies of real rows with a NULL key, which the oracle does not hold: they are no nodes and
    # no relationships, so a statement that reads one differs from it.
    for table, columns, some in (
        ("customers", "name, region, score, active, joined, acl_allow, ratio, seen_at, nick", "id <= 5"),
        ("products", "title, acl_allow, weight", "sku < 'SKU-05'"),
        ("orders", "customer_id, sku, qty", "order_id <= 5"),
        ("entries", "amount, grp, units, flag, price, acl_allow", "id BETWEEN 8 AND 12"),
    ):
        sql.append(f"INSERT INTO shop.{table} ({columns}) SELECT {columns} FROM shop.{table} WHERE {some};")
    (out / "pg.sql").write_text("\n".join(sql) + "\n")


if __name__ == "__main__":
    main(Path(sys.argv[1]))
