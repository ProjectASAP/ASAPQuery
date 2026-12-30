# Prometheus

Run AsapDB in front of Prometheus and Grafana without changing dashboards.

## Point AsapDB at Prometheus

```yaml
# asapdb.yaml
query_fallback:
  type: prometheus
  url: http://prometheus:9090
  timeout_seconds: 120
```

```sh
asapdb serve --workload workload.json --config asapdb.yaml
```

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
`x-asap-forward-reason`. Paths other than the query APIs (for example
`/api/v1/labels`) are not served, except in forward mode.
