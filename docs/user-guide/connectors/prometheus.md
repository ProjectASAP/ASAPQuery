# Prometheus

Run AsapDB in front of Prometheus or VictoriaMetrics without changing dashboards.

## Point AsapDB at Prometheus

```yaml
# asapdb.yaml
existing_database:
  type: prometheus            # or victoriametrics
  url: http://prometheus:9090
  ingest_through: existing_database
  timeout_seconds: 120
```

```sh
asapdb serve --workload workload.json --config asapdb.yaml
```

With `type: victoriametrics`, samples can also go
[through AsapDB](../two-ways-to-run.md#samples-go-through-asapdb)
(`ingest_through: asapdb`).

A forwarded query that takes longer than `timeout_seconds` (default 120)
fails with 502.

## Add remote_write

In `prometheus.yml`, add AsapDB next to any existing target:

```yaml
remote_write:
  - url: http://asapdb:8088/api/v1/write
```

## Switch the Grafana data source

Point the dashboards' Prometheus data source at `http://asapdb:8088`, or
add AsapDB as a second data source and switch one dashboard at a time.
Dashboards need no change.

## Which queries are forwarded

Every query whose text is not one of the workload's queries, and a planned
query AsapDB cannot answer yet (for example, a window not stored yet or
older than the plan keeps), is forwarded with its end-to-end headers, such
as `Authorization` and `X-Scope-OrgID`. The response carries
`x-asap-execution: forwarded` and, for a planned query, the reason in
`x-asap-forward-reason`.

## Other requests

Grafana also asks for label names, series and metadata. AsapDB sends these read
requests of the Prometheus API to the existing database:

- `GET` or `POST`: `/api/v1/series`, `/api/v1/labels`, `/api/v1/query_exemplars`,
  `/api/v1/format_query`, `/api/v1/parse_query`;
- `GET`: `/api/v1/label/<name>/values`, `/api/v1/metadata`, `/api/v1/rules`,
  `/api/v1/alerts`, `/api/v1/targets`, `/api/v1/targets/metadata`,
  `/api/v1/status/buildinfo`, `/api/v1/status/runtimeinfo`,
  `/api/v1/status/tsdb`.

Every other path answers 404. In particular, requests that write or delete data,
such as `/api/v1/admin/tsdb/delete_series`, never reach the existing database.
Standalone, AsapDB answers 404 to all of these.
