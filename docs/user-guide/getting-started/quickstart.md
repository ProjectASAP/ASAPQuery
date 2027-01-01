# Quickstart

Standalone AsapDB on your laptop in five minutes: start it, apply a workload, send data, run a query.

This page runs the bundled Example 1 workload end to end:
[planner-layering-example1.json](https://github.com/ProjectASAP/AsapDB/blob/main/docs/examples/planner-layering-example1.json) has two PromQL queries over
`http_requests_total`, each evaluated every 10 s:

- `sum by (job) (rate(http_requests_total[1m]))`
- `topk by (job) (10, sum_over_time(http_requests_total[1m]))`

A guide to writing your own workload is coming ([Writing a workload](../workload/writing-a-workload.md)).

## Start AsapDB

Build the `asapdb` executable from source (Rust stable, from the repository
root):

```sh
cargo build --release -p asapdb
```

It lands in `target/release/`. Or run it with Docker, which serves Example 1
on port 8088, and skip to [Send sample data](#send-sample-data):

```sh
ASAPDB_COMMIT="$(git describe --always --dirty --exclude '*' --abbrev=40)" docker compose -f deployment/docker-compose.yml up --build
```

The container runs standalone, like the server below: it refuses queries that
are not in the workload. To have your own database answer them, see
[Drop-in quickstart](drop-in-quickstart.md#with-docker).

## Apply the example workload

Start a server for the workload:

```sh
target/release/asapdb serve \
  --workload docs/examples/planner-layering-example1.json
```

The server listens on `0.0.0.0:8088`. It asks ASAPPlanner for the cheapest
plan it can run within each query's accuracy target, then accepts data. In
another terminal, `status` prints `running` once the plan is ready:

```sh
target/release/asapdb status
```

The server keeps its files, including the plan, in `asapdb-data` in the
working directory.

## Send sample data

The bundled load generator sends 35 s of samples for 20 series of
`http_requests_total`:

```sh
cargo run --release -p asap-examples --example remote_write_load -- \
  127.0.0.1:8088 http_requests_total 0 20 1 35 $(($(date +%s) * 1000)) 1
```

With your own data, point Prometheus `remote_write` at
`http://localhost:8088/api/v1/write`, or use any path in [Load data](../load-data.md).

## Run a query

```sh
target/release/asapdb query \
  --query-string 'sum by (job) (rate(http_requests_total[1m]))'
```

`answered by AsapDB` says that AsapDB answered it from the plan. The next line says
which time the answer is for: the last one that is ready, a few seconds ago
([Which time an answer is for](../query.md#which-time-an-answer-is-for)). A query the plan does not
cover is refused, since no existing database is set to answer it. AsapDB skips the first
window of each view (it may have started before the
server), and a window closes 15 s after a later
sample passes its end, so the first answers arrive at least one window
plus 15 s after samples start; until then the query is refused. The answer carries no error bound. The bound is the
accuracy target the workload set for the query, which the plan meets
([Accuracy targets](../concepts/accuracy-targets.md)).

The server speaks the Prometheus query API, so `curl` works too; its
`x-asap-execution` response header says who answered. A range query over the last minute, one step every 10 s (Example 1's plan
keeps about a minute of history):

```sh
curl -sG http://localhost:8088/api/v1/query_range \
  --data-urlencode 'query=sum by (job) (rate(http_requests_total[1m]))' \
  --data-urlencode "start=$(($(date +%s) - 60))" \
  --data-urlencode "end=$(date +%s)" --data-urlencode 'step=10'
```

To use AsapDB from Grafana, add `http://localhost:8088` as a Prometheus data
source.

## Next steps

- See how the engines run the plan:
  `target/release/asapdb explain --plan asapdb-data/plan.json --format html --out explain.html`.
- See what a workload's plan keeps and costs, without a server:
  `target/release/asapdb plan --workload docs/examples/planner-layering-example1.json`.
- Change the server's settings ([Configuration](../operate/configuration.md)).
- Watch the server's own measurements on `/metrics` ([Monitoring](../operate/monitoring.md)).
- Run AsapDB in front of Prometheus ([Drop-in quickstart](drop-in-quickstart.md)).
