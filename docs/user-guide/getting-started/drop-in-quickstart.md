# Quickstart: run AsapDB with Prometheus

Compare AsapDB and Prometheus side by side on live sample data, in a Grafana
dashboard that is already set up.

```text
sample data ──> Prometheus ──copy of the data──> AsapDB <──queries── Grafana
                    ^                               │
                    └──────── other queries ────────┘
```

Prometheus keeps all the data. AsapDB answers the queries you choose, and passes all
other queries to Prometheus. Do not use Prometheus? You can
[run AsapDB on its own](quickstart.md).

## Before you start

You need:

- Docker with Docker Compose
- Ports 3000 (Grafana), 8088 (AsapDB) and 9090 (Prometheus) free on your machine

## Start everything

```sh
git clone https://github.com/ProjectASAP/AsapDB
cd AsapDB
docker compose -f deployment/quickstart/drop-in.yml up -d
```

This downloads and starts Prometheus, AsapDB, Grafana and a program that sends
made-up website data to Prometheus.

## Open the dashboard

Wait about two minutes for enough data to arrive. Then open <http://localhost:3000>.

The dashboard refreshes every 10 seconds. Each row shows the latest answer to one
question, with AsapDB on the left and Prometheus on the right:

| Question | Query |
|---|---|
| How many requests per second did each job get over the last minute? | `sum by (job) (rate(http_requests_total[1m]))` |
| Within how many seconds did 99% of each job's requests finish over the last minute? | `histogram_quantile(0.99, sum by (job, le) (rate(http_request_duration_seconds_bucket[1m])))` |

The two sides should show nearly the same numbers. Small differences are normal,
because new data reaches AsapDB a moment after it reaches Prometheus.

AsapDB answers these queries itself because they are listed in a file called a
**workload**. It tells AsapDB which queries to prepare for. Here is
[the workload for this page](https://github.com/ProjectASAP/AsapDB/blob/main/docs/examples/user-guide/quickstart-workload.json).

## Run a query

You can also send a query to AsapDB from your terminal:

```sh
docker exec asapdb asapdb query \
  --query-string 'sum by (job) (rate(http_requests_total[1m]))'
```

You get one row per job, and a line that says where the answer came from:

```text
answered by: the plan
```

This means that AsapDB answered the query itself. If it says
`answered by: the existing database`, the answer came from Prometheus, because AsapDB
does not have enough data yet. Wait a few seconds and try again.

## Stop everything

This stops the quickstart and deletes its data:

```sh
docker compose -f deployment/quickstart/drop-in.yml down -v
```

## Next steps

- Learn more about [using AsapDB with Prometheus](../connectors/prometheus.md).
- [Install AsapDB](installation.md) without the sample data.
- Use your own queries: [write a workload](../workload/writing-a-workload.md).
