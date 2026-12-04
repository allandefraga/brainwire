Delta fixture for `tests/files.rs`, generated once with Python `deltalake` and `pyarrow`:

    cd crates/virtual/tests/fixtures/delta && python make.py

- `items/`: versions 0 (ids 1, 2) and 1 (id 3 appended).
- `v2/`: the commit of version 2 (id 4 appended): a JSON log entry and its Parquet file. A test
  copies them into a copy of `items/` to add a version while a transaction is open.

Columns: `id` BIGINT, `acl_allow` VARCHAR[], `n` BIGINT.
