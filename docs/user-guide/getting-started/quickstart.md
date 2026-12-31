# Quickstart: run AsapDB on its own

See AsapDB answer queries over live sample data, in a Grafana dashboard that is
already set up.

```text
sample data ──> AsapDB <──queries── Grafana
```

Already use Prometheus? See how to [run AsapDB with it](drop-in-quickstart.md).

## Before you start

You need:

- Docker with Docker Compose
- Ports 3000 (Grafana) and 8088 (AsapDB) free on your machine

## Start everything

```sh
git clone https://github.com/ProjectASAP/AsapDB
cd AsapDB
docker compose -f deployment/quickstart/standalone.yml up -d
```

This downloads and starts AsapDB, Grafana and a program that sends made-up website
data to AsapDB.

## Open the dashboard

Wait about two minutes for enough data to arrive. Then open <http://localhost:3000>.

The dashboard refreshes every 10 seconds and shows the latest answer to two
questions:

| Question | Query |
|---|---|
| How many requests per second did each job get over the last minute? | `sum by (job) (rate(http_requests_total[1m]))` |
| Within how many seconds did 99% of each job's requests finish over the last minute? | `histogram_quantile(0.99, sum by (job, le) (rate(http_request_duration_seconds_bucket[1m])))` |

If a panel shows an error, there is not enough data yet. Wait a few more seconds.

AsapDB can answer these queries because they are listed in a file called a
**workload**. It tells AsapDB which queries to prepare for, so that AsapDB keeps only
the data they need. Here is
[the workload for this page](https://github.com/ProjectASAP/AsapDB/blob/main/docs/examples/user-guide/quickstart-workload.json).

## Run a query

You can also send a query from your terminal:

```sh
docker exec asapdb asapdb query \
  --query-string 'sum by (job) (rate(http_requests_total[1m]))'
```

You get one row per job, and a line that says where the answer came from:

```text
answered by: the plan
```

This means that AsapDB answered the query itself.

## Stop everything

This stops the quickstart and deletes its data:

```sh
docker compose -f deployment/quickstart/standalone.yml down -v
```

## Next steps

- [Run AsapDB with Prometheus](drop-in-quickstart.md).
- [Install AsapDB](installation.md) without the sample data.
- Use your own queries: [write a workload](../workload/writing-a-workload.md).
- Send your own data: [load data](../load-data.md).
