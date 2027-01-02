# Native graph checkpoints

A checkpoint copies one committed RocksDB graph, including its ontology,
stored indexes and allocator high-water marks, into a new directory.
It uses RocksDB's native checkpoint API rather than copying a running directory
with ordinary filesystem tools. Stop the server before using the offline CLI.

```sh
brainwire db checkpoint research --destination ./data/research-copy
brainwire db check research-copy --json
brainwire cypher --database ./data/research-copy --query 'MATCH (n:Customer) RETURN count(*)'
```

`db check` opens only the named graph, so a corrupt sibling does not prevent
its audit. It takes an exclusive RocksDB lock and may perform normal WAL
recovery; stop any server using that graph first. A missing graph is refused.

The destination's parent must already exist. Existing destinations, including
symlinks, are refused; a destination inside the source is refused. There is no
`--force`. A sibling directory under `server.data_dir` becomes another named
graph on the next server start. A checkpoint outside that root remains an
independent embedded store until explicitly arranged as a named graph.

Committed records are included; pending writes are excluded. Later writes to
the source do not change the checkpoint. The native operation may flush data
and hard-link immutable SST files on the same filesystem, while metadata is
copied. Treat the result as its own complete directory: do not edit SST files.
The CLI receipt includes `commit_sequence` as a decimal string and
`commit_sequence_tracked`. They describe the captured store, not a later live
position. The store library exposes `Database::checkpoint` for an already-open
instance and `Database::checkpoint_with_sequence` when the receipt is needed.
The data is captured inside the database directory with hard links, and new
transactions and commits wait only for that, a moment whatever the size of the
graph. When the destination is on another disk, the files are copied after the
capture while the graph keeps reading and writing; until the copy ends, files that
compaction replaces keep their space. Checkpoints of one graph run one at a time. A reopened checkpoint starts from the captured counter;
source and copy can subsequently produce the same numbers independently.
See [durable commit state](commit-state.md) for scope and upgrade constraints.

The native checkpoint captures one graph at a time. For machine or disk loss,
protect and validate a copy on independent storage. Use the
[S3-compatible backup helper](object-storage-backup.md) to back up every graph
incrementally and restore it for offline use. Schedule backups and manage
retention outside the server. Tests reopen a checkpoint, audit it,
read its indexes and write new nodes without reusing an existing identity.

A checkpoint is built in `<destination>.tmp` and renamed when complete, so a directory with the
final name is always whole. If the process dies in between, the next open of the source database
removes that partial directory and the capture.

## Online checkpoints over Bolt

A running server can create the same native checkpoint without stopping,
when the operator configures a checkpoint root:

```toml
[server]
data_dir = "/data"
checkpoint_dir = "/data/.checkpoints"   # or BRAINWIRE_SERVER_CHECKPOINT_DIR
```

`.checkpoints` is the one name accepted inside `data_dir`: no graph can have it, and on the same
volume a checkpoint is hard links, so it takes a moment and almost no disk (more as the graph
replaces files the checkpoint still holds: delete it once copied elsewhere). Any other root must be
outside `data_dir`. A checkpoint on the graph's own disk is lost with that disk.

```cypher
CALL db.checkpoint('nightly-2026-10-23')
YIELD name, path, sequence, tracked
RETURN name, path, sequence, tracked
```

The checkpoint is written to `<checkpoint_dir>/<name>` for the graph selected
by the session. The name is 1-128 ASCII letters, digits, `-`, `_` or `.`, and
cannot start with `.`; callers never supply a path. The root must already
exist, and an existing name is refused. `sequence` and `tracked` have the same
meaning as the offline receipt.

Rules and limits:

- Unset `checkpoint_dir` (the default) disables the procedure. Online checkpoints
  require the experimental standalone request ledger to be disabled.
- It requires an `instance_admin` principal; graph writers are refused.
- It must be the first clause, with no writes or other procedures in the same
  transaction. It is a side effect, not transactional: rolling back afterwards
  does not delete the directory.
- It captures committed data only. Commits on that graph wait only for the
  moment the files are captured with hard links; reads continue. When the
  checkpoint root is on another disk, the copy that follows does not block them.
- It is refused in replicated serving and for principals with node visibility
  restrictions. One replica's copy is not a cluster backup.
- The startup check compares paths lexically and rejects either directory
  containing the other. Use separate, operator-controlled directories and
  avoid symlink aliases.

Restore is offline: stop the server, copy or move the checkpoint directory into
`server.data_dir` under an unused graph name (or point `--database` at it), run
`brainwire db check <name> --json`, then start the server. Copy checkpoints to
independent storage yourself; the root is usually on the same volume, where
SST files may be hard links of the live store.

## Copy to independent storage from Python

`GraphClient.checkpoint(name)` in the [Python client](python-client.md) runs
the online procedure and returns a receipt with the graph, path, commit
sequence and ontology version. `examples/python/checkpoint_backup.py` then
copies the checkpoint directory to another location with a SHA-256 manifest:

```python
import json
receipt = GraphClient(driver, "research").checkpoint("nightly-2026-10-23")
open("receipt.json", "w").write(json.dumps(receipt))
```

```sh
python -m examples.python.checkpoint_backup copy \
  /backups/nightly-2026-10-23 /mnt/offsite/nightly-2026-10-23 --receipt receipt.json
python -m examples.python.checkpoint_backup verify /mnt/offsite/nightly-2026-10-23
```

Keep the space bounded with `prune`, for example after each nightly copy:

```sh
python -m examples.python.checkpoint_backup prune /mnt/offsite --keep 7
```

It rehashes the copies from the newest and, for each graph, deletes those older than the seventh
good one. A damaged copy does not count, so the last good one is never deleted to keep a bad one;
the command names the damaged copies and exits 1. `--dry-run` only reports.

The copy runs on a host that can read the checkpoint root; the server keeps
serving because a created checkpoint is never modified. It writes to
`DEST.partial`, flushes every file and directory, then renames, so an
interrupted copy never looks complete. Existing destinations, symlinks inside
the checkpoint and a receipt whose name differs from the source directory are
refused. `verify` rehashes every file and reports missing, extra or changed
files; it exits 1 on any problem. The manifest file
(`brainwire-manifest.json`) is not part of the store: remove it, or copy the
directory without it, when restoring into `server.data_dir`.

On POSIX, the helper creates directories with mode `0700` and files, including
the manifest, with mode `0600`. Your umask may further restrict these modes.
Keep the backup and receipt private. Check the access controls on the target
filesystem, including any inherited ACLs, and on backups made by older versions.
Before restoring into a container, ensure its server user owns or can securely
read the restored files and write its data directory. Use controlled ownership
or ACL changes; do not make the backup world-readable to work around permissions.

Only the manifest at the backup root is reserved; a file with the same name in
a subdirectory is part of the inventory. Verification rejects malformed,
duplicate or unsafe inventory entries and requires `CURRENT`. Copying an
existing manifested backup first verifies it. Checksums detect accidental
changes but do not authenticate the backup or replace an offline `db check`.
The destination must be outside the source checkpoint, including through
directory aliases. Keep the checkpoint immutable and use trusted parent
directories; the helper does not defend against concurrent path replacement.

Concurrent copies to the same destination do not remove one another's staging
directory. A failure while syncing the destination's parent after rename can
still leave a completed directory whose durability is uncertain; inspect and
verify it before deciding how to retry. Only one operator should own a backup
destination, and the filesystem must provide the expected rename and fsync
semantics.

The ontology version is read in the same session just before the checkpoint.
An online catalog change that commits between the two reads can leave the
recorded version one behind the checkpoint's catalog. The
manifest is a local file inventory, not an object-storage upload or encryption.

Synthetic measurement (2026-10-23, debug build in the `rust:1.98.1-bookworm`
container, local disk, one run): 100,000 `Customer` nodes loaded in 3.9 s;
online checkpoint 0.24 s; copy of 9 files / 3.1 MB 0.02 s; verify < 0.01 s;
restore by copying into `data_dir` plus a full `db check` 2.9 s. The restored
graph had 100,000 nodes; the live graph had 100,001 after a later write. These
are local observations, not a benchmark or SLA.

A large copy (2026-12-26, release build, container with 4 GiB on a laptop SSD, one run; 201.7
million nodes and 101.3 million relationships, no vector or full-text index, a 23 GB checkpoint
written by an earlier release):

| Step | Time |
| --- | --- |
| Copy the checkpoint into an empty `data_dir` | 59 s |
| Full `db check` (optional) | 11 min 56 s |
| Start the server until it answers a query | 1.3 s |

A checkpoint from an older release may hold no stored counts. The server then counts once in the
background, here in under four minutes: until it ends, `MATCH (n) RETURN count(n)` scans (20 s
here), and after it, it answers at once.
