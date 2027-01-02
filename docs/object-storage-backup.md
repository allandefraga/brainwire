# Back up graphs to object storage

Keep backups of every graph in a private bucket, off the database machine. The bucket can be on
Amazon S3 or an S3-compatible store (MinIO, Cloudflare R2), on Google Cloud Storage or on Azure
Blob Storage. The URL picks the store, and everything else is the same: `s3://bucket/prefix`,
`gs://bucket/prefix` or `az://container/prefix`.

The helper `examples/python/s3_backup.py` (the name is kept) makes a [checkpoint](checkpoints.md)
of each graph on a running server, uploads only the files the bucket does not have yet, and
deletes the local checkpoint. It runs on macOS or Linux with Python 3.9+, from a Brainwire source
checkout. Install `neo4j` and the library of the store you use; each one is loaded only for its
own URL scheme.

```sh
python -m pip install neo4j
python -m pip install 'boto3>=1.36,<2'                                             # s3://
python -m pip install 'google-cloud-storage>=3.18,<4'                              # gs://
python -m pip install 'azure-storage-blob>=12.31,<13' 'azure-identity>=1.27,<2'    # az://
```

Hash-pinned lists are in `examples/python/s3_backup_requirements.txt` (S3), `..._gs.txt` and
`..._az.txt`.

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

One example for each store. Credentials come from each cloud's default chain and are never on the
command line.

```sh
# /etc/cron.d/brainwire-backup (one line); /etc/brainwire/backup.env holds the environment
0 3 * * * brainwire . /etc/brainwire/backup.env && python -m examples.python.s3_backup \
  backup --uri bolt://127.0.0.1:7687 --checkpoint-root /backups/checkpoints --keep 14 s3://graph-backups/prod
```

| Store | URL | Credentials | Extra setting |
|---|---|---|---|
| Amazon S3 | `s3://graph-backups/prod` | the AWS chain: variables, profile or role | none |
| MinIO, Cloudflare R2 | `s3://graph-backups/prod` | access key in the AWS variables | `--endpoint https://minio.example.test` |
| Google Cloud Storage | `gs://graph-backups/prod` | application default credentials: the VM's service account, `gcloud auth application-default login`, or `GOOGLE_APPLICATION_CREDENTIALS` | none |
| Azure Blob Storage | `az://graph-backups/prod` (the container) | `DefaultAzureCredential`: managed identity, `az login` or a service principal in the environment; or `AZURE_STORAGE_CONNECTION_STRING` | `AZURE_STORAGE_ACCOUNT=myaccount`, or `--endpoint` with the account URL |

On Azure, a connection string in the environment is used first; without one the helper needs
`azure-identity`.

`backup.env` also holds, when the server requires a login, `BRAINWIRE_BOLT_USER` and
`BRAINWIRE_BOLT_PASSWORD`. The server needs `checkpoint_dir` set, and `--checkpoint-root` is that
directory as this host sees it. `/data/.checkpoints` needs no second volume
([checkpoints](checkpoints.md)). The helper never prints a key, a token or a signed URL: errors
from the cloud libraries are cleaned before they are shown.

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

## Back up every few minutes

Cron is enough; the helper has no loop of its own.

```sh
# every five minutes, skipping the run if the last one is still going; prune once a day
*/5 * * * * brainwire . /etc/brainwire/backup.env && flock -n /run/brainwire-backup.lock \
  python -m examples.python.s3_backup --lock-timeout 15 backup --uri bolt://127.0.0.1:7687 \
  --checkpoint-root /backups/checkpoints gs://graph-backups/prod
30 3 * * * brainwire . /etc/brainwire/backup.env && python -m examples.python.s3_backup \
  prune gs://graph-backups/prod/research --keep 2016
```

What a run costs and what it guarantees:

- A graph that did not change uploads no file, only a manifest of about 100 bytes per file. In the
  acceptance run the second copy of an unchanged graph sent 0 bytes. The manifest is also what
  `status` uses to say how fresh the newest copy is.
- Every run reads every file of the graph once to compute its SHA-256, and lists the graph's
  objects, one request for each 1,000. A graph large enough that this takes longer than the
  interval needs a longer interval; measure it on your disk.
- Two runs never write at once. Each graph has a lock that is taken with a create-only write.
  The second run fails with "holds the lock" (exit 1); `flock -n` on the same machine makes it
  skip quietly instead.
- A run that died stops renewing its lock, and the next run takes it over once it is
  `--lock-timeout` minutes old (default 60, at least 3), by the store's clock. A shorter timeout
  recovers sooner. Keep it well above the longest pause of the machine. The same run also
  removes the local checkpoint the dead one left.
- `--keep N` counts copies, not days: at five minutes, 14 copies are the last 70 minutes. Run
  `prune` once a day with a number that matches the interval, as above, and leave `--keep` off
  the frequent run so that it does not list every object each time.

**What a lost machine loses.** A copy is a point in time. If the machine and its disk are lost,
the writes since the last copy that finished are lost with it, up to one interval plus the time
a copy takes. Copies are not replication.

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
every 30 seconds. A run that is killed does not, so the next run takes the lock over once it is
an hour old (`--lock-timeout`), by the store's clock, and removes the local `s3b-*` checkpoint the dead run left. To
go on sooner, delete the `lock` object.

## What the bucket needs

The helper needs from the store: create-only writes, a conditional replace (for the lock), a
checksum check on upload, multipart upload of large files, and listing by prefix. All three
services have them.

| | Amazon S3 and S3-compatible | Google Cloud Storage | Azure Blob Storage |
|---|---|---|---|
| Identity | `s3:GetObject`, `PutObject`, `ListBucket`, `DeleteObject` on the prefix | `storage.objects.get`, `create`, `list`, `delete` on the bucket (role Storage Object Admin) | Storage Blob Data Contributor on the container |
| Read only (`status`, `restore`) | get and list | `storage.objects.get`, `list` (Storage Object Viewer) | Storage Blob Data Reader |
| Private bucket | block public access; encryption on | uniform bucket-level access, public access prevention | no anonymous access on the container; encryption is on by default |
| Create and replace | `If-None-Match: *` and `If-Match` with the ETag | `ifGenerationMatch=0`, and the generation to replace | `If-None-Match: *` and `If-Match` with the ETag |
| Checked on upload | SHA-256, by the service | CRC32C, by the library and the service | MD5 of each block, by the service |
| Largest file | about 625 GiB (10,000 parts of 64 MiB) | 5 TiB | about 3 TiB (50,000 blocks of 64 MiB) |
| Versioning, soft delete | with versioning on, a pruned object stays as an old version until a lifecycle rule removes it. Add a rule that aborts incomplete multipart uploads | soft delete (7 days by default) and versioning keep pruned objects, and you pay for them | soft delete and versioning keep pruned objects. Blocks of an upload that died are removed after a week |
| Do not use | nothing known; keep the `lock` object out of any lifecycle rule | a bucket retention policy: it blocks the lock and prune | a container immutability policy: it blocks the lock and prune |

`backup` deletes only the `lock` object (and, on Google, a small `lock.clock` object that it
writes to read the store's clock when it has to judge a lock). `prune` and `backup --keep`
delete backups and files: run them with separate credentials, or keep deleted versions for a
while on the bucket. Treat access to the bucket as access to the full graph, including
visibility metadata. Use HTTPS; plain HTTP works only on a numeric loopback address.

Google gives CRC32C and MD5 and no SHA-256, and Azure checks each block in transit but keeps no
checksum of the whole file. So every file is named by its SHA-256, and `restore` checks size and SHA-256 after the download on
all three stores. Listings are strongly consistent on all three, which the lock and prune
depend on.

## What was tested

| Store | Tested against | How |
|---|---|---|
| S3-compatible | MinIO, a real server | acceptance script, end to end |
| Google Cloud Storage | fake-gcs-server, an emulator | acceptance script, end to end |
| Azure Blob Storage | Azurite, an emulator | acceptance script, end to end |
| All three | an in-memory fake of each, which enforces the conditions | unit tests, one suite for all |

The acceptance run backs up two graphs, backs up again with nothing changed, changes and backs
up, kills a backup half way, races eight writers for the lock, prunes, restores two backups
with `brainwire db check` and row counts, and checks that a damaged object is refused. It was
not run against Amazon S3, Cloudflare R2, Google Cloud Storage or Azure Blob Storage
themselves, so permissions, quotas and rate limits on those are not proven. The emulators do not
enforce the service limits (parts, request rates). The helper's behaviour on those services
rests on their documentation:
[S3 conditional writes](https://docs.aws.amazon.com/AmazonS3/latest/userguide/conditional-writes.html),
[S3 consistency](https://docs.aws.amazon.com/AmazonS3/latest/userguide/Welcome.html#ConsistencyModel),
[Cloud Storage consistency](https://docs.cloud.google.com/storage/docs/consistency),
[Blob Storage consistency](https://learn.microsoft.com/en-us/azure/storage/blobs/concurrency-manage),
[Cloud Storage preconditions](https://docs.cloud.google.com/storage/docs/request-preconditions),
[Cloud Storage data validation](https://docs.cloud.google.com/storage/docs/data-validation),
[Blob Storage conditional headers](https://learn.microsoft.com/en-us/rest/api/storageservices/specifying-conditional-headers-for-blob-service-operations).

## What it does not protect from

Checksums catch corruption, not a person who can write to the bucket: they can change a manifest
and its files together, or delete everything. Turn on object versioning or soft delete on the
bucket (see the table above for why not a retention policy), and keep the credentials that can
write to it away from the machine being backed up.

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

The same for the incremental helper, on MinIO, fake-gcs-server or Azurite (all emulators run in
containers named `s3b-*`, removed at the end):

```sh
python -m examples.python.s3_backup_acceptance --server-image IMAGE --store s3 --image MINIO_IMAGE
python -m examples.python.s3_backup_acceptance --server-image IMAGE --store gs --image FAKE_GCS_IMAGE
python -m examples.python.s3_backup_acceptance --server-image IMAGE --store az --image AZURITE_IMAGE
```
