# Back up graphs to object storage

Keep daily backups of every graph in a private S3-compatible bucket, off the database machine.
The helper `examples/python/s3_backup.py` makes a [checkpoint](checkpoints.md) of each graph on a
running server, uploads only the files the bucket does not have yet, and deletes the local
checkpoint. It runs on macOS or Linux with Python 3.9+, from a Brainwire source checkout.

```sh
python -m pip install 'boto3>=1.36,<2' neo4j
```

## How it works

A checkpoint is a set of files, and RocksDB never changes a file once it is written. The helper
stores each distinct file once, named by its SHA-256, and a backup is a small manifest listing the
files it needs. A daily backup therefore sends only the files created since the last one, and a
graph of any size fits: nothing is copied to a second local directory when the checkpoint root is
on the disk of the data (the files are hard links), and a large file goes up in parts.

```mermaid
flowchart LR
  S[server] -->|CALL db.checkpoint| C[local checkpoint]
  C -->|only files the bucket lacks| O[("graph/objects/sha256")]
  C -->|written last| M["graph/backups/time-id.json"]
  L["graph/lock"] -. one writer .- O
```

A backup exists only when its manifest does, and the manifest is written last with a conditional
PUT. A crash at any point leaves earlier backups complete; the files it had already sent are
reused by the next run.

## Back up every day

```sh
# /etc/cron.d/brainwire-backup (one line); credentials come from the environment, never the command line
0 3 * * * brainwire . /etc/brainwire/backup.env && python -m examples.python.s3_backup \
  --endpoint https://minio.example.test backup --uri bolt://127.0.0.1:7687 \
  --checkpoint-root /backups/checkpoints --keep 14 s3://graph-backups/prod
```

`backup.env` exports the S3 credentials (a boto3 profile or role also works) and, when the server
requires a login, `BRAINWIRE_BOLT_USER` and `BRAINWIRE_BOLT_PASSWORD`. The server needs
`checkpoint_dir` set, and `--checkpoint-root` is that directory as this host sees it.
`/data/.checkpoints` needs no second volume ([checkpoints](checkpoints.md)).

It backs up every graph that `SHOW DATABASES` lists, or only those named with `--graph`. For each
graph it checkpoints, uploads, writes the manifest, removes its local checkpoint and, with
`--keep N`, prunes. One graph failing does not stop the others. It prints one JSON line per graph
with the bytes sent and the bytes in the backup, and exits 1 if any graph failed.

A [virtual graph](virtual-graphs.md) has no store to copy: its backup is its definition, one
`mapping.json`. Reading it takes the login of an instance admin that may read the default graph. Its data stays in the source, and
credentials set with `dbms.vgraph.setCredentials` are never part of it. Keep the server's
configuration, its access policy and the attachments of [hybrid graphs](hybrid-graphs.md)
(`brainwire hgraph status` prints them) yourself.

To upload a checkpoint you already made, use `upload CHECKPOINT_DIR s3://graph-backups/prod/GRAPH`.

## Know when it stops working

```sh
python -m examples.python.s3_backup status s3://graph-backups/prod --max-age 26 --graph research
```

For each graph it prints the newest backup whose manifest reads, its age, size and the number of
backups. It exits 1 if a graph has no backup or the newest is older than `--max-age` hours; use
it as the alert check. A graph that never had a backup appears only if you name it with `--graph`.
The check reads manifests, not every object: restore into scratch storage now and then.

A graph you dropped has no new backups, so the check would complain about it from then on. Say
that it was on purpose:

```sh
python -m examples.python.s3_backup retire s3://graph-backups/prod/research
```

Its backups stay and can be restored; `status` shows it as `retired` and does not fail for it. The
helper never decides this by itself, because a server that lost its disk also stops listing its
graphs. When a graph of the same name is backed up again, the check counts it again.

## Restore

```sh
python -m examples.python.s3_backup restore s3://graph-backups/prod/research /restore/research
```

It restores the newest backup, or the one named with `--backup ID`. It downloads into a staging
directory, checks the size and SHA-256 of every file, flushes, and renames, so the destination
appears whole or not at all; an existing destination is refused. The directory holds only the
store, ready to be the graph under the data root. Stop the server, move it into `server.data_dir`
under an unused name with the right owner, run `brainwire db check NAME`, then start the server
(see [restore](checkpoints.md)).

For a virtual graph the directory holds `mapping.json`: create the graph again with
`brainwire vgraph create NAME --mapping mapping.json`, or with `CALL dbms.vgraph.create`.

## Keep the bucket small

```sh
python -m examples.python.s3_backup prune s3://graph-backups/prod/research --keep 14 [--dry-run]
```

It deletes the older manifests first, then the files no remaining manifest names. If any
remaining manifest cannot be read, it deletes nothing. `--keep` is at least 1.

Backup and prune of a graph take a `lock` object in turn, so a prune never removes a file that a
running backup counts on. The helper checks that the lock is still its own before writing a
manifest and before each batch of deletes, and stops otherwise. A running helper renews the lock
every five minutes. A run that is killed does not, so the next run takes the lock over once it is
an hour old, by the store's clock, and removes the local `s3b-*` checkpoint the dead run left. To
go on sooner, delete the `lock` object.

## What the bucket needs

- A private bucket with S3 conditional writes (`If-None-Match` and `If-Match` on PUT), SHA-256
  checksums, multipart upload and listing by prefix. MinIO was tested; AWS S3 and TLS to a remote
  endpoint were not. Use an HTTPS endpoint; plain HTTP works only on a numeric loopback address.
- `status` and `restore` need read and list. `backup` also writes, and deletes only the `lock`
  object. `prune` (and `backup --keep`) deletes backups and files: run it with separate
  credentials, or keep deleted versions for a while on the bucket.
- Treat bucket access as access to the full graph, including visibility metadata. Turn on
  encryption.

## What it does not protect from

Checksums catch corruption, not a person who can write to the bucket: they can change a manifest
and its files together, or delete everything. Turn on object versioning or object lock on the
bucket, and keep the credentials that can write to it away from the machine being backed up.

## Copies made with the older helper

`s3_checkpoint.py` uploaded a whole checkpoint to a fresh prefix, from a second local copy made by
`checkpoint_backup.py`, up to 20,000 files, 5 GB per file and 64 GiB. It stays in the repository
so that old copies can be restored:

```sh
python -m examples.python.s3_checkpoint --endpoint https://minio.example.test \
  download s3://graph-backups/research/2026-11-15 /backups/recovered
```

It verifies the files, writes to a staging directory, and refuses an existing destination. Then
`brainwire db check` and the restore steps above. New backups should use `s3_backup.py`.

## Test against MinIO locally (older helper)

The [acceptance script](../examples/python/s3_checkpoint_acceptance.py) uses a
locally available MinIO image, a unique container, an ephemeral loopback
port and synthetic data. It creates a real Brainwire checkpoint, uploads it,
tests conditional overwrite protection, downloads and checks the graph, then
verifies that a corrupted remote object is refused. It checks that the scalar
index and type validation remain available on the restored graph. The test
uses temporary storage inside the container.

```sh
python -m examples.python.s3_checkpoint_acceptance \
  --binary /path/to/brainwire --image MINIO_IMAGE --docker-context default
```

For images that wrap the MinIO executable, provide its absolute path as
`--minio-entrypoint`.

The same for the incremental helper: `python -m examples.python.s3_backup_acceptance --server-image
IMAGE --minio-image IMAGE` starts a server and MinIO in containers named `s3b-*`, loads two graphs,
backs them up twice, kills a backup half way, prunes, restores two backups and runs `db check` on
both.
