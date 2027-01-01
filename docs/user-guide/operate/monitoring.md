# Monitoring

The metrics AsapDB exposes about itself.

## Health and readiness

- `asapdb status` prints the server's state on its first line and exits with
  a code per state: `running` (0), `planning` (5), `not ready` (3) or
  `unreachable` (4). When the server has its plan, `status` also prints the plan,
  how far AsapDB has computed the views, how many windows wait, and what happened
  to the samples ([`asapdb status`](../../cli-reference/index.md#asapdb-status)).
- `GET /-/ready` answers 200 while the server runs, and 503 while it plans
  its workload or loads the plan and the stored views, and once its engine's
  threads have exited.
- `GET /api/v1/status/asap` returns JSON: `state`
  (`running`, `planning` or `not ready`) and, once the plan is installed, `plan_id` and `queries` (the
  installed plan's id and queries), `query_sources` (for each query, the raw
  samples, summaries or views that its answer comes from), `watermark_ms` (ingestion's watermark,
  `null` before it has one), `samples_queued`,
  `precompute_backlog` (`windows waiting` in `asapdb status`), `ingestion` (samples accepted, duplicate, dropped
  late, dropped future, unrouted, merged late; windows refreshed, failed,
  skipped) and `raw_forward` (the writes to the
  existing database with `ingest_through: asapdb`, else `null`).

## Ingest, memory and query metrics

`GET /metrics` serves the server's own measurements in the Prometheus text
format. Scrape it with Prometheus:

```yaml
scrape_configs:
  - job_name: asapdb
    static_configs:
      - targets: ["asapdb:8088"]
```

| Metric | What it shows |
|---|---|
| `asap_samples_total{outcome=...}` | Samples by outcome: `accepted`, `dropped_late`, `merged_late`, `dropped_duplicate`, `dropped_future`, `unrouted`, `rejected_sign`, `sign_unverified`. `asapdb status` shows the same counts in words |
| `asap_phase_cpu_seconds_total{phase=...}` | Thread CPU time per phase: `remote_write_decode`, `otlp_decode`, `append`, `precompute` per group of views computed together, `query` per query text |
| `asap_phase_wall_seconds_total`, `asap_phase_runs_total` | Wall time and runs per phase |
| `asap_windows_closed_by_wall_clock_total` | Windows closed because no sample arrived |
| `asap_view_cache_*`, `asap_view_{pending,pinned,file}_bytes` | Memory and disk held by views |
| `asap_view_cold_reads_total` | Windows read back from disk |
| `asap_view_files_set_aside_total` | View segments of another plan or format, set aside |
| `asap_otlp_rejected_points_total` | OTLP points rejected (for example DELTA sums) |
| `asap_collector_view_windows_total`, `asap_collector_states_*` | Windows and states of views the collector builds (`--collector-views`) |

Query latency, backlogs, watermark lag, raw and view bytes, RSS and each
thread's CPU time are exported too; `curl -s http://localhost:8088/metrics`
lists them all.

## Example Grafana dashboard

The [Docker Compose files](configuration.md#docker) start Grafana with a dashboard of
AsapDB's CPU, memory, disk, samples and query latency. It works for any workload.

`deployment/monitoring/` holds a Prometheus configuration and Grafana
provisioning, including a dashboard over these metrics
(`deployment/monitoring/grafana/make_dashboard.py` generates it).
