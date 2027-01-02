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

A forwarded query for which Prometheus takes longer than `timeout_seconds` (default 120)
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
query AsapDB cannot answer (for example, right after its first start, or for data
older than the plan keeps), is forwarded with its end-to-end headers, such
as `Authorization` and `X-Scope-OrgID`. The response carries
`x-asap-execution: forwarded` and, for a planned query, the reason in
`x-asap-forward-reason`.

## Other requests

Grafana also asks for label names, series and metadata. AsapDB passes on every
request it does not serve itself to the existing database, whatever its method
and path. That includes requests that write or delete data, so restrict who can
reach AsapDB as you do for the database.

One exception is samples that would otherwise bypass AsapDB, so that its answers
would lack them. These paths answer 404:

- the path of a data source that `data_sources` does not list, such as `/v1/metrics`;
- another name of an ingest path, such as `/api/v1/push` for `/api/v1/write`;
- with `ingest_through: asapdb`, a format that AsapDB does not read, such as
  `/api/v1/import/csv`, `/api/v1/import/prometheus` or InfluxDB's `/write`.

Standalone, AsapDB answers 404 to every request it does not serve.
