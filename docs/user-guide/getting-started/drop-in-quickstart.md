# Drop-in quickstart

Put AsapDB in front of Prometheus: AsapDB answers the queries you choose, and
Prometheus answers all the others.

```text
targets ──samples──> Prometheus ──copy of the samples──> AsapDB <──queries── Grafana
                         ^                                  │
                         └───────── other queries ──────────┘
```

Prometheus keeps scraping its targets and keeps all its data. To run AsapDB
without another database, follow the [standalone quickstart](quickstart.md)
instead.

## Choose a setup

| Setup | Best for | You need |
|---|---|---|
| [Demo](#run-the-demo) | Seeing AsapDB next to Prometheus with sample data | Docker Compose |
| [Your own Prometheus](#use-your-own-prometheus) | Trying AsapDB on your data | Prometheus and [`asapdb`](installation.md) |

## Run the demo

The demo starts Prometheus, AsapDB, Grafana and a load generator. From the root of
the AsapDB checkout:

```sh
docker compose -f deployment/demo/docker-compose.yml up -d --build
```

Wait about 90 seconds for the first minute of data. Then open the dashboard at
<http://localhost:3000>. Each query has two panels side by side, one answered
through AsapDB and one by Prometheus.

To stop the demo and delete its data:

```sh
docker compose -f deployment/demo/docker-compose.yml down -v
```

## Use your own Prometheus

These steps assume that Prometheus and AsapDB run on the same machine. If
Prometheus runs in Docker, see
[which addresses to use](#if-prometheus-runs-in-docker).

### Set up Prometheus

Skip this step if you already run Prometheus. Otherwise,
[install it](https://prometheus.io/docs/prometheus/latest/installation/) and
create `prometheus.yml` with the address of an application that exposes metrics:

```yaml
global:
  scrape_interval: 15s
scrape_configs:
  - job_name: my-app
    static_configs:
      - targets: ["localhost:8080"]
```

```sh
prometheus --config.file=prometheus.yml
```

Prometheus is now at <http://localhost:9090>.

### Write a workload

Pick a PromQL query that a dashboard asks often. Save this as `workload.json`, and
replace the query, the metric and the numbers with yours:

```json
{
  "query_workload": {
    "language": "promql",
    "repeating_queries": [
      {
        "query": "sum by (job) (rate(http_requests_total[1m]))",
        "demand": {"fixed_interval_at": {"interval": 15000, "evaluation_phase": 0}},
        "range_evaluation": {"step_ms": 15000, "span_ms": 900000},
        "requirements": {"accuracy": {"max_error": 0.01, "failure_probability": 0.001}},
        "predictability": {"predictable": {"known_at": null}}
      }
    ]
  },
  "data_workload": {
    "arrival": {"ingesting": {"rows_per_second": 100}},
    "sources": {
      "http_requests_total": {
        "series_count": 1500,
        "metric_type": "counter",
        "sample_interval": 15000
      }
    }
  }
}
```

Times are in milliseconds.

| Field | Set it to |
|---|---|
| `query` | The query text, exactly as the dashboard sends it. Replace Grafana variables such as `$job` with their values. |
| `interval` | How often the dashboard refreshes |
| `range_evaluation` | The panel's step and time range, here 15 seconds and 15 minutes |
| `accuracy` | The allowed error, here 1%. Use 0 for both numbers to get exact answers. |
| `series_count` | The result of `count(http_requests_total)` in Prometheus |
| `metric_type` | The metric's type, such as `counter` or `gauge` |
| `sample_interval` | Your `scrape_interval` |
| `rows_per_second` | `series_count` divided by the scrape interval in seconds |

The [workload file format](../../api-reference/formats/workload-file.md) lists
every field.

### Tell AsapDB about Prometheus

Save this as `asapdb.yaml`:

```yaml
existing_database:
  type: prometheus
  url: http://localhost:9090
  ingest_through: existing_database
```

`url` is where AsapDB sends the queries it does not answer.
`ingest_through: existing_database` says that samples reach Prometheus first, and
that Prometheus sends AsapDB a copy.

### Start AsapDB

Check both files, then start the server:

```sh
asapdb check --workload workload.json --config asapdb.yaml
asapdb serve --workload workload.json --config asapdb.yaml
```

Leave it running. In a second terminal, check its state. The first line changes
from `planning` to `running` when AsapDB is ready:

```sh
asapdb status
```

### Send AsapDB a copy of the samples

Add AsapDB to `prometheus.yml`. If the file already has a `remote_write` section,
add the `url` line to its list:

```yaml
remote_write:
  - url: http://localhost:8088/api/v1/write
```

Restart Prometheus, or make it reload the file:

```sh
kill -HUP "$(pgrep -x prometheus)"
```

AsapDB receives only new samples, not the history in Prometheus.

### Check who answers

Wait for the time range in your query plus about 30 seconds. For a `[1m]` query,
that is about 90 seconds. Then run the query from your workload:

```sh
asapdb query --query-string 'sum by (job) (rate(http_requests_total[1m]))'
```

```text
answered by: the plan
```

Now run a query that is not in the workload:

```sh
asapdb query --query-string 'up'
```

```text
answered by: the existing database
```

If Prometheus answers the first query too, either AsapDB does not have enough data
yet, or the query text differs from the workload's.

### Point Grafana at AsapDB

1. In Grafana, add a second Prometheus data source with the URL
   `http://localhost:8088`. Keep the one you have.
2. Open a panel whose query is in the workload, and compare its result on both data
   sources.
3. When you are satisfied, switch the dashboard to the AsapDB data source. Panels
   whose query is not in the workload keep working, because Prometheus answers them.

A panel that covers a time before AsapDB started is also answered by Prometheus.

### If Prometheus runs in Docker

Inside a container, `localhost` is the container itself. If Prometheus runs in
Docker and `asapdb` runs on the host:

| Setting | Address |
|---|---|
| `url` in `asapdb.yaml` | `http://localhost:9090`, with port 9090 published by the container |
| `url` under `remote_write` in `prometheus.yml` | `http://host.docker.internal:8088/api/v1/write` |

On Linux, also start the Prometheus container with
`--add-host=host.docker.internal:host-gateway`. To reload its configuration, restart
the container.

If Grafana runs in Docker, its data source URL is
`http://host.docker.internal:8088`, and on Linux it needs the same option.

### Undo

1. Switch the dashboards back to the Prometheus data source.
2. Remove AsapDB from `remote_write`, and reload Prometheus.
3. Stop `asapdb serve`, and delete the `asapdb-data` directory it created.

Prometheus still has all its data.

## Next steps

- Add more queries: [write a workload](../workload/writing-a-workload.md).
- See what AsapDB decided to keep, and the predicted cost:
  `asapdb plan --workload workload.json`.
- Learn how the connection works: [Prometheus connector](../connectors/prometheus.md).
- Change the address, the data directory and other settings:
  [configuration](../operate/configuration.md).
