# Quickstart: add AsapDB to your Prometheus

AsapDB answers the queries you choose, and Prometheus answers all the others.

```text
your apps ──data──> Prometheus ──copy of the data──> AsapDB <──queries── Grafana
                        ^                               │
                        └──────── other queries ────────┘
```

Prometheus keeps working as it does today and keeps all its data. If you do not use
Prometheus, you can [run AsapDB on its own](quickstart.md) instead.

## Choose how to try it

| Option | Best for | You need |
|---|---|---|
| [Run the demo](#run-the-demo) | Seeing AsapDB and Prometheus side by side with sample data | Docker Compose |
| [Use your own Prometheus](#use-your-own-prometheus) | Trying AsapDB on your own data | Prometheus and [AsapDB](installation.md) |

## Run the demo

The demo starts Prometheus, AsapDB and Grafana, and sends them sample data. Run this
from the `AsapDB` folder [you cloned](installation.md):

```sh
docker compose -f deployment/demo/docker-compose.yml up -d --build
```

Wait about 90 seconds for enough data to arrive. Then open the dashboard at
<http://localhost:3000>. It shows each query twice, side by side: once through AsapDB
and once from Prometheus.

To stop the demo and delete its data:

```sh
docker compose -f deployment/demo/docker-compose.yml down -v
```

## Use your own Prometheus

These steps assume that Prometheus and AsapDB run on the same machine. If your
Prometheus runs in Docker, first read
[which addresses to use](#if-prometheus-runs-in-docker).

### Set up Prometheus

Skip this step if you already run Prometheus. Otherwise,
[install it](https://prometheus.io/docs/prometheus/latest/installation/) and create a
file called `prometheus.yml`. Replace `localhost:8080` with the address of an app that
publishes Prometheus metrics:

```yaml
global:
  scrape_interval: 15s
scrape_configs:
  - job_name: my-app
    static_configs:
      - targets: ["localhost:8080"]
```

Start Prometheus. You can then open it at <http://localhost:9090>:

```sh
prometheus --config.file=prometheus.yml
```

### Choose a query

Pick a query that one of your dashboards runs often. You list it in a file called a
**workload**, which tells AsapDB what to answer. Save this as `workload.json`:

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

The example query asks how many requests per second each job got over the last minute.
Replace it with yours, and replace `http_requests_total` under `sources` with the
metric your query uses. Then change these values, and leave the rest as they are. All
times are in milliseconds.

| Value | What to put there |
|---|---|
| `query` | Your query, exactly as the dashboard sends it. If it contains Grafana variables such as `$job`, use their actual values. |
| `interval` | How often the dashboard refreshes. `15000` is 15 seconds. |
| `step_ms` | The time between two points on the graph. `15000` is 15 seconds. |
| `span_ms` | How much time the graph shows. `900000` is 15 minutes. |
| `max_error` | How far off an answer may be. `0.01` is 1%. |
| `failure_probability` | How often an answer may miss that limit. `0.001` is once in 1,000 answers. For exact answers, set this and `max_error` to `0`. |
| `series_count` | The number Prometheus returns for `count(http_requests_total)`, with your metric's name |
| `metric_type` | The kind of metric, such as `counter` or `gauge` |
| `sample_interval` | How often Prometheus collects the metric: the `scrape_interval` in `prometheus.yml` |
| `rows_per_second` | `series_count` divided by the `scrape_interval` in seconds. Here, 1500 / 15 = 100. |

### Tell AsapDB where Prometheus is

Save this as `asapdb.yaml`:

```yaml
existing_database:
  type: prometheus
  url: http://localhost:9090
  ingest_through: existing_database
```

The last line means that your data goes to Prometheus first, and that Prometheus
sends AsapDB a copy.

### Start AsapDB

Check the two files for mistakes, then start AsapDB:

```sh
asapdb check --workload workload.json --config asapdb.yaml
asapdb serve --workload workload.json --config asapdb.yaml
```

Leave it running. AsapDB takes a moment to get ready. Open a second terminal and
check on it:

```sh
asapdb status
```

The first line says `planning` while AsapDB gets ready, and `running` once you can
use it.

### Send AsapDB a copy of your data

Add this to `prometheus.yml`. If the file already has a `remote_write` section, add
only the `url` line to it:

```yaml
remote_write:
  - url: http://localhost:8088/api/v1/write
```

Restart Prometheus, or tell it to read the file again:

```sh
kill -HUP "$(pgrep -x prometheus)"
```

From now on, AsapDB gets all new data. It does not get the data that Prometheus
collected earlier.

### Check that it works

Wait until AsapDB has enough data: the time in your query's square brackets, plus
about 30 seconds. For `[1m]`, that is about 90 seconds. Then run your query:

```sh
asapdb query --query-string 'sum by (job) (rate(http_requests_total[1m]))'
```

One line of the output says where the answer came from. This one
means that AsapDB answered the query itself:

```text
answered by: the plan
```

Now run a query that is not in your workload:

```sh
asapdb query --query-string 'up'
```

This time, the answer comes from Prometheus:

```text
answered by: the existing database
```

If your own query is also answered by Prometheus, wait a little longer. If that does
not help, check that the query is written exactly as in `workload.json`.

### Use it in Grafana

1. In Grafana, add a new Prometheus data source with the URL `http://localhost:8088`.
   Keep the one you already have.
2. Open the panel that uses your query. Switch between the two data sources and
   compare the results.
3. When you are happy with the results, switch the whole dashboard to AsapDB. The
   other panels keep working, because Prometheus answers their queries.

If a panel shows a time before AsapDB started, Prometheus answers it.

### If Prometheus runs in Docker

Inside a container, `localhost` means the container, not your machine. If Prometheus
runs in Docker and AsapDB does not, use these addresses:

| File | Address |
|---|---|
| `asapdb.yaml` | `http://localhost:9090`. The Prometheus container must be started with `-p 9090:9090`. |
| `prometheus.yml`, under `remote_write` | `http://host.docker.internal:8088/api/v1/write` |

On Linux, also start the Prometheus container with
`--add-host=host.docker.internal:host-gateway`. After you change `prometheus.yml`,
restart the container.

If Grafana runs in Docker, use `http://host.docker.internal:8088` for its data source.
On Linux, its container needs the same `--add-host` option.

### Undo

1. Switch your dashboards back to the Prometheus data source.
2. Remove the AsapDB `url` from `prometheus.yml`, and restart Prometheus.
3. Stop AsapDB with Ctrl+C, and delete the `asapdb-data` folder it created.

Prometheus still has all its data.

## Next steps

- Add more queries: [write a workload](../workload/writing-a-workload.md).
- Learn more about [using AsapDB with Prometheus](../connectors/prometheus.md).
- Change the address, the data folder and other settings:
  [configuration](../operate/configuration.md).
