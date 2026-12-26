# Audit and slow-statement log

A file that answers "who did what, when, and was it refused", and "what was slow". One JSON
object per line. It is off by default.

```mermaid
flowchart LR
  A[Applications] -- Bolt --> S[Sessions]
  P[Login and certificate files] -- reloaded --> S
  S -- "bounded queue, never waits" --> W[One writer thread]
  W --> F["audit.log, mode 0600"]
  F -- "at 64 MiB" --> R["audit.log.1 … .9"]
  W -. "lost lines" .-> M["/metrics and the server's own log"]
```

## Turn it on

```toml
[audit]
file = "/var/log/brainwire/audit.log"
slow_ms = 1000
```

| Key | Default | Environment variable | What it does |
| --- | --- | --- | --- |
| `audit.file` | unset | `BRAINWIRE_AUDIT_FILE` | Where the log goes. Unset is no log |
| `audit.level` | `write` | `BRAINWIRE_AUDIT_LEVEL` | Which statements get a line, see below |
| `audit.slow_ms` | `0` | `BRAINWIRE_AUDIT_SLOW_MS` | A statement that takes this long gets a line at every level. 0 is off |
| `audit.statement_text` | `false` | `BRAINWIRE_AUDIT_STATEMENT_TEXT` | Also log the text of reads and writes, **with the values written in it** |
| `audit.max_size` | `64MiB` | `BRAINWIRE_AUDIT_MAX_SIZE` | The size a file is rotated at, 1 MiB or more |
| `audit.keep` | `9` | `BRAINWIRE_AUDIT_KEEP` | Rotated files kept, 1000 at most. 0 keeps none |

They are read when the server starts. The directory must exist and be writable by the server, and
is best on another disk than the data.

| Level | Lines |
| --- | --- |
| `off` | Slow statements only. No logins |
| `admin` | Logins, reloaded logins, token keys and certificates, every refused statement, and changes of schema, databases and permissions, and `CALL dbms.*` administration |
| `write` | The same, and writes |
| `all` | The same, and reads |

## A line

```json
{"time":"2026-12-25T18:04:11.402817Z","event":"statement","outcome":"ok","connection":12,"tx":3,"login":"loader","client":"10.0.4.7:51422","graph":"tickets","kind":"write","ms":1.284,"rows":0,"fingerprint":"9b1f0c55d1e7a2c4","shape":"MATCH (t:Ticket {entity_id:?}) SET t.status = $status"}
```

| Field | Meaning |
| --- | --- |
| `time` | UTC, when the line was made: at the end of the statement |
| `event` | `statement`, `login`, `commit`, `rollback`, `access` (a graph refused before any statement), `policy`, `keys` (of [signed tokens](token-login.md)), `certificate`, `server`, `lost` |
| `outcome` | `ok`, the error code, or `abandoned`: the client did not read the result to its end. `Neo.ClientError.Security.Forbidden` is a refusal |
| `connection`, `tx` | Join the lines of one connection, and of one transaction in it. They start again with the server |
| `login`, `client` | The name in the login file, and the address the connection came from, or that a [trusted proxy](connection-limits.md#the-real-client-behind-a-proxy) named |
| `kind` | `read`, `write`, `schema`, `database`, `acl`, `admin`, or `unknown` for a statement that is not valid or is longer than 64 KiB |
| `ms`, `rows` | Time the server worked on it, without the time the client took to read, and the rows sent |
| `slow` | `true` when it took `audit.slow_ms` or more |
| `fingerprint`, `shape` | The statement without its values, and a short hash of that to group by |
| `reason` | Of a refused login: `wrong token`, `unknown login` or `malformed`. Of a [signed token](token-login.md) also `expired`, `not yet valid`, `wrong issuer`, `wrong audience`, `unknown key`, `wrong algorithm`, `bad signature`, `unsupported token` or `token login is off`; it never has a `login` |

`ok` on a statement inside `BEGIN` says that it ran. Whether it stayed is the `commit` or
`rollback` line with the same `connection` and `tx`.

```sh
# Everything that was refused
jq -c 'select(.outcome | startswith("Neo.ClientError.Security"))' audit.log
# The slowest shapes
jq -r 'select(.slow) | [.ms, .fingerprint, .shape] | @tsv' audit.log | sort -rn | head
```

## What is never written

- Tokens, passwords and their hashes, and what a signed token says. The name of an unknown login is
  left out too, because people paste a token there. A run of 64 or more hex digits anywhere becomes `?`.
- Parameter values, at any setting.
- Values written in a statement, unless you turn on `audit.statement_text`. Even then an
  administrative or invalid statement has no text. Names of labels, properties and variables are
  always there: do not put personal data in them.
- Error messages. They can quote data, so only the code is logged.

A line holds 4 KiB of shape and of text at most. Control characters are replaced and JSON escapes
the rest, so a statement cannot forge a line.

No query, procedure or metric returns the content of the log, and it changes no answer.

## When the file cannot be written

- **At the start** the server stops with the reason.
- **While it runs** (disk full, or a directory it may no longer rotate in) it keeps serving. It counts the lines in
  `brainwire_audit_lines_lost_total{reason="disk"}`, warns once a minute at most, and when the disk
  works again writes a `lost` line with their number.
- **When lines come faster than the disk takes them** the queue of 4096 fills, and the rest is
  counted as `reason="queue"`. A statement never waits for the log.

If a gap is not acceptable to you, alert on that counter. See [metrics](metrics.md).

## What it costs

A read of one node by its key over Bolt, one client, release build, on a laptop that also ran other
work. Four servers were asked in turn, 120,000 reads each:

| Log | Median read | Added |
| --- | --- | --- |
| off | 195 µs | |
| `write` (the read makes no line) | 196 µs | 2.5 µs, 1% |
| `all` (each read makes a line) | 204 µs | 8 µs, 4% |

## Limits

- It is a record, not a proof: whoever can write as the server's user can change it. For that, and to
  keep it for longer than its rotation, send it to another machine with your log collector. Many
  refused logins, or level `all`, rotate old lines away sooner.
- Lines are not forced to disk one by one. A power cut can lose the last ones; a crash of the process
  loses those still in the queue.
- Offline commands (`brainwire cypher`, `brainwire db …`) do not pass through the server and are not
  in it.
- Behind a proxy, `client` is the proxy, unless the proxy [names the client](connection-limits.md#the-real-client-behind-a-proxy). For a login that acts for others (`visibility_delegate`),
  `login` is the service and not the person.
- A name given to a procedure as text, such as that of a checkpoint, is a value and shows as `?`.
- A batch that `CALL { } IN TRANSACTIONS` committed stays when a later one fails, though the line has
  the error.
- In a [replicated cluster](quorum-replication.md) each server logs what its own clients sent.
- Do not delete or move the file while the server runs: it would go on writing to the old one.
