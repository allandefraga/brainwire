# Metrics

Brainwire can answer `GET /metrics` in the Prometheus text format. Prometheus, Grafana Agent,
the CloudWatch agent, Datadog and most monitors read it.

```mermaid
flowchart LR
  A[Applications] -- Bolt 7687 --> B[brainwire serve]
  M[Prometheus] -- "GET /metrics, private network" --> B
  M --> G[Grafana] & P[Alerts]
```

It is off by default. Give it an address to turn it on:

```sh
BRAINWIRE_SERVER_METRICS_LISTEN=127.0.0.1:2004 brainwire serve
curl http://127.0.0.1:2004/metrics
```

In a container use `0.0.0.0:2004` and do not publish the port outside the private network. The
endpoint has no login and no TLS. It gives numbers only: no graph name, no user, no query text.

```yaml
scrape_configs:
  - job_name: brainwire
    static_configs:
      - targets: ["brainwire:2004"]
```

## What it tells

| Metric | Meaning |
| --- | --- |
| `brainwire_info{version}`, `brainwire_uptime_seconds` | The release that runs, and since when |
| `brainwire_connections_open`, `_max` | Bolt connections now, and their limit |
| `brainwire_connections_refused_total` | Connections turned away at the limit |
| `brainwire_connections_closed_total{reason}` | Connections that ended, see [below](#why-connections-end). Those turned away at the limit are not here |
| `brainwire_tls_certificate_expiry_timestamp_seconds` | When the TLS certificate of the server expires, the first of its chain. Only there when the server speaks TLS itself |
| `brainwire_logins_refused_total` | Logins with a wrong name or password |
| `brainwire_statement_seconds` | Histogram of the time the server worked on each finished statement. The time a client takes to read is left out |
| `brainwire_failures_total{class}` | Failed requests. `client`: the query. `transient`: worth a retry. `database`: a fault of the server |
| `brainwire_threads_refused_total` | Threads that the system did not start, because the container or user is at its limit of processes or threads, or out of memory. The requests failed with a transient error |
| `brainwire_graphs`, `brainwire_graphs_damaged` | Graphs in service, and graphs that could not be opened |
| `brainwire_memory_resident_bytes`, `brainwire_memory_limit_bytes` | Memory of the process and its ceiling (0 is none) |
| `brainwire_memory_part_bytes{part}` | The same memory by who holds it: `blocks`, `records` and `memtables` (together `memory.cache`), `queries`, `messages`, `scans` (what long scans read ahead) and `bulk_load` |
| `brainwire_memory_unaccounted_bytes` | What the process holds beyond those parts: threads, open files, the allocator |
| `brainwire_allocator_bytes{state}` | The allocator's view: `allocated`, `active`, `resident`, `retained` (address space only) |
| `brainwire_container_memory_bytes{kind}`, `brainwire_container_at_limit_total` | In a container (cgroup v2): `used`, `file` and `dirty` pages, and how often it reached its limit |
| `brainwire_cache_bytes`, `brainwire_memtable_bytes`, `brainwire_cache_pinned_bytes` | The cache, the writes held in memory inside it, and what running reads hold of it |
| `brainwire_block_reads_total{kind,from}` | Blocks read, by `kind` (`data`, `index`, `filter`), from the `cache` or from `disk`. Long scans read past the cache and are not here |
| `brainwire_query_memory_bytes`, `brainwire_query_memory_limit_bytes` | Memory reserved by queries, and the budget |
| `brainwire_queries_waiting`, `brainwire_query_memory_waits_total`, `brainwire_messages_waiting` | Queries that wait for memory now, how often one did, and messages that wait to be read |
| `brainwire_memory_refusals_total{reason}` | Requests refused for want of memory, by the [reason the client got](query-allocation-guards.md): `statement_limit`, `query_pool`, `process_limit`, `process_monitor`, `cgroup`, `ingress` |
| `brainwire_query_memory_refusals_total` | Refused requests for query memory, all reasons |
| `brainwire_query_spill_bytes`, `brainwire_query_spill_files_total` | What sorts, groups and DISTINCT hold on disk now, and the files they wrote |
| `brainwire_bulk_sessions`, `brainwire_bulk_early_flushes_total` | [Bulk loads](online-bulk-load.md) open now, and how often one wrote to disk early because memory was short |
| `brainwire_level0_files_max`, `brainwire_compaction_pending_bytes`, `brainwire_graphs_writes_slowed` | Whether the disk keeps up with the writes: files that wait in the fullest graph, bytes that wait in all, graphs whose writes are slowed now |
| `brainwire_disk_free_bytes`, `brainwire_disk_total_bytes` | The data volume |
| `brainwire_audit_lines_total` | Lines written to the [audit log](audit-log.md). Only there when it is on |
| `brainwire_audit_lines_lost_total{reason}` | Lines it lost. `queue`: they came faster than the disk took them. `disk`: the file could not be written |
| `brainwire_standby_connected`, `_last_contact_seconds` | The link to the other server of an experimental [standby](standby.md) pair. These are only there with `--standby-config` |
| `brainwire_standby_copies_total` | Whole copies of a graph made |
| `brainwire_standby_graphs{state}` | On the standby: graphs by `following`, `copying`, `waiting`, `failing` |
| `brainwire_standby_lag_seconds`, `_lag_operations` | On the standby: the age of the oldest copy, and how much the one furthest behind lacks |
| `brainwire_standby_checked_bytes_total`, `_differences_total` | On the standby: content compared with the primary's, and copies found to differ. Any is a reason to look at both disks |

Counters start from zero when the server starts.

## Why connections end

| `reason` | What happened | What to look at |
| --- | --- | --- |
| `client` | The client closed it, or was gone. Also a check that only opens the port | Nothing |
| `handshake_failed`, `handshake_timeout` | It did not speak Bolt, or said nothing for 10 seconds | A client that speaks TLS or HTTP to a plain port, a scanner |
| `tls_failed`, `tls_timeout` | No TLS connection came about | A client that does not trust the certificate or speaks no TLS |
| `login_failed`, `login_timeout` | The login was refused, or did not come in 10 seconds | An old password; the [audit log](audit-log.md) has the name |
| `io_timeout` | Nothing came, or the client read nothing, for `server.io_timeout_ms` | A connection pool that keeps idle connections longer than that |
| `protocol` | A message was malformed or too large | A driver that is not supported, `server.max_message` |
| `proxy_header` | A proxy in `server.proxy_protocol_from` sent no valid header | The settings of the proxy, or a client that goes around it |
| `peer_limit` | Its address has `server.max_connections_per_peer` connections already | [Connection limits](connection-limits.md#connections-of-one-address) |
| `evicted` | It had not logged on, and another client needed the place | [Connection limits](connection-limits.md) |
| `shutdown` | The server stopped | Nothing |
| `error` | The server failed, or had no memory for a login | The server log |

For the reasons other than `client` and `shutdown` the server log has a line with the address of
the client. There is at most one line a minute for each reason; the next one says how many it left
out. The log also warns once a day from three weeks before the certificate expires, or in the last
quarter of the life of one that lives less than three months.

## Alerts to begin with

[`deploy/monitoring/alerts.yml`](../deploy/monitoring/alerts.yml) has these as Prometheus rules, each with
a severity, a `for` time and a note on what to do. The job name in them is `brainwire`.

| Alert | Expression |
| --- | --- |
| Server down | `up{job="brainwire"} == 0` for 2 minutes |
| Memory over 85% of its limit | `brainwire_memory_resident_bytes / (brainwire_memory_limit_bytes > 0) > 0.85` for 5 minutes. The server refuses work at 95% |
| Work refused for want of memory | More than 10 `brainwire_memory_refusals_total` in 10 minutes, `statement_limit` left out |
| Writes fall behind | `brainwire_level0_files_max > 40` for 5 minutes |
| Disk below 15% | `brainwire_disk_free_bytes / brainwire_disk_total_bytes < 0.15` for 10 minutes |
| A damaged graph | `brainwire_graphs_damaged > 0` for 1 minute |
| Server faults | `increase(brainwire_failures_total{class="database"}[10m]) > 0` |
| Connections near the limit | `brainwire_connections_open / (brainwire_connections_max > 0) > 0.9` for 5 minutes |
| The certificate expires | `brainwire_tls_certificate_expiry_timestamp_seconds - time() < 14 * 86400` for 10 minutes |
| Clients cannot connect | more than 20 connections in 10 minutes that ended before a login, by reason, for 5 minutes |
| No more threads | `increase(brainwire_threads_refused_total[10m]) > 0` |
| Gaps in the audit log | `increase(brainwire_audit_lines_lost_total[10m]) > 0` |
| Someone guesses passwords | `increase(brainwire_logins_refused_total[5m]) > 20` |
| Slow statements | p99 of `brainwire_statement_seconds` over 5 minutes above 5 seconds, for 5 minutes, and only while the server runs more than 0.1 statements a second |

A limit of 0 is "none", so it is left out of the ratios. With no traffic the p99 has no value and
the slow-statement alert stays quiet. A counter begins at its first scrape, so a fault in the very
first scrape after a restart is not counted: the audit log has it.

## Dashboard and alerts

```mermaid
flowchart LR
  B[brainwire serve] -- /metrics --> P[Prometheus] --> G[Grafana dashboard]
  P --> A[alerts.yml]
```

- **Grafana:** Dashboards, New, Import, upload [`dashboard.json`](../deploy/monitoring/dashboard.json), and
  pick your Prometheus. It has no fixed data source. Or put the file in a provisioning folder.
- **Prometheus:** add `rule_files: [alerts.yml]` and check it with `promtool check rules alerts.yml`.
  `promtool test rules alerts_test.yml` runs the tests next to it.
- **Try both on one computer:** start Brainwire with `BRAINWIRE_SERVER_METRICS_LISTEN=0.0.0.0:2004`
  (the port has no login: only on a computer you trust), then
  `docker compose -f deploy/monitoring/compose.yaml up`. Prometheus is on `127.0.0.1:9090` and Grafana on
  `127.0.0.1:3000`, both for this computer only. Grafana lets anyone on this computer look without a
  login. It is a demo, not a setup to keep.

The audit panels stay empty, not red, when the audit log is off.

The age of the last backup comes from the backup tool, not from here: see
[`status`](object-storage-backup.md). For the memory of one graph, `CALL db.memory()` has more detail.
