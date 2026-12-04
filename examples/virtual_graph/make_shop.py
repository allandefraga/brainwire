"""Build a tiny synthetic DuckDB file for the virtual graph example.

    python examples/virtual_graph/make_shop.py shop.duckdb
"""
import sys

import duckdb

SQL = """
CREATE TABLE customers(id BIGINT, name VARCHAR, region VARCHAR);
INSERT INTO customers VALUES
  (1, 'Ana', 'north'), (2, 'Bo', 'south'), (3, 'Cy', 'north');
CREATE TABLE products(sku VARCHAR, title VARCHAR);
INSERT INTO products VALUES ('A-1', 'Anvil'), ('B-2', 'Bolt'), ('C-3', 'Cable');
CREATE TABLE orders(order_id BIGINT, customer_id BIGINT, sku VARCHAR, qty BIGINT);
INSERT INTO orders VALUES
  (1, 1, 'A-1', 2), (2, 1, 'B-2', 5), (3, 2, 'B-2', 1), (4, 3, 'C-3', 4), (5, 3, 'A-1', 1);
"""

if __name__ == "__main__":
    path = sys.argv[1] if len(sys.argv) > 1 else "shop.duckdb"
    connection = duckdb.connect(path)
    connection.execute(SQL)
    connection.close()
    print(f"wrote {path}")
