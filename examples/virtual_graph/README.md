# Query tables in place with a virtual graph

A virtual graph reads DuckDB tables where they are: no rows are copied into a
stored graph. This example uses three synthetic tables. It needs a build with
the `virtual-duckdb` feature (the `<tag>-virtual` image, or
`cargo build --release -p brainwire-server --features virtual-duckdb --bins`),
the `duckdb` and `neo4j` Python packages, and the checkout installed as in the
[Python package guide](../../docs/python-package.md). Run the commands from the
repository root with a disposable data directory.

```sh
export BRAINWIRE_SERVER_DATA_DIR="$(mktemp -d)"
export BRAINWIRE_SERVER_LISTEN=127.0.0.1:7687

python examples/virtual_graph/make_shop.py shop.duckdb
brainwire vgraph create shop --mapping examples/virtual_graph/shop.json
brainwire vgraph list
brainwire vgraph status shop

brainwire serve
```

`vgraph create` checks the mapping against the file and stores it with an
absolute source path. Definitions load when the server starts, so create the
graph before `serve`, or restart the server after it. In another terminal with
the same environment:

```sh
python examples/virtual_graph/query.py
brainwire shell --connect 127.0.0.1:7687 --graph shop
```

The query returns one row per customer and product with the units ordered, for
example `{'customer': 'Ana', 'product': 'Bolt', 'units': 5}`. The graph is
read-only: a write such as `CREATE (:Customer {id: 9})` fails with
`Neo.ClientError.Statement.NotSupported`. The example graph is ungoverned and
the server has no authentication policy, so every reader sees every row; see
the [virtual graph guide](../../docs/virtual-graphs.md) for permissions, other
sources (DuckLake, Parquet, Delta) and the local cache.
