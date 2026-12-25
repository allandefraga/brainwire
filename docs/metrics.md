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
| `brainwire_logins_refused_total` | Logins with a wrong name or password |
| `brainwire_statement_seconds` | Histogram of the time the server worked on each finished statement. The time a client takes to read is left out |
| `brainwire_failures_total{class}` | Failed requests. `client`: the query. `transient`: worth a retry. `database`: a fault of the server |
| `brainwire_graphs`, `brainwire_graphs_damaged` | Graphs in service, and graphs that could not be opened |
| `brainwire_memory_resident_bytes`, `brainwire_memory_limit_bytes` | Memory of the process and its ceiling (0 is none) |
| `brainwire_cache_bytes`, `brainwire_memtable_bytes` | Block cache, and writes held in memory |
| `brainwire_query_memory_bytes`, `brainwire_query_memory_limit_bytes` | Memory reserved by queries, and the budget |
| `brainwire_queries_waiting`, `brainwire_query_memory_refusals_total` | Queries that wait for memory now, and refused requests for it |
| `brainwire_disk_free_bytes`, `brainwire_disk_total_bytes` | The data volume |
| `brainwire_audit_lines_total` | Lines written to the [audit log](audit-log.md). Only there when it is on |
| `brainwire_audit_lines_lost_total{reason}` | Lines it lost. `queue`: they came faster than the disk took them. `disk`: the file could not be written |

Counters start from zero when the server starts.

## Alerts to begin with

| Alert | Expression |
| --- | --- |
| Server down | `up{job="brainwire"} == 0` for 2 minutes |
| Disk below 15% | `brainwire_disk_free_bytes / brainwire_disk_total_bytes < 0.15` |
| A damaged graph | `brainwire_graphs_damaged > 0` |
| Server faults | `increase(brainwire_failures_total{class="database"}[10m]) > 0` |
| Connections near the limit | `brainwire_connections_open / brainwire_connections_max > 0.9` |
| Gaps in the audit log | `increase(brainwire_audit_lines_lost_total[10m]) > 0` |
| Someone guesses passwords | `increase(brainwire_logins_refused_total[5m]) > 20` |
| Slow statements | `histogram_quantile(0.99, rate(brainwire_statement_seconds_bucket[5m])) > 5` |

The age of the last backup comes from the backup tool, not from here: see
[`status`](object-storage-backup.md). For the memory of one graph, `CALL db.memory()` has more detail.
