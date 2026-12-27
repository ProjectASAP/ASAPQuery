# Quickstart

Standalone AsapDB on your laptop in five minutes: start it, apply a workload, send data, run a query.

Or run `scripts/quickstart.sh` from the repository root: it does these
steps for you, asking before each one, with Docker or from source, standalone
or drop-in ([Install with a coding agent](install-with-a-coding-agent.md)).
The manual steps follow.

This page runs the bundled Example 1 workload end to end:
[planner-layering-example1.json](https://github.com/ProjectASAP/AsapDB/blob/main/docs/examples/planner-layering-example1.json) has two PromQL queries over
`http_requests_total`, each evaluated every 10 s:

- `sum by (job) (rate(http_requests_total[1m]))`
- `topk by (job) (10, sum_over_time(http_requests_total[1m]))`

A guide to writing your own workload is coming ([Writing a workload](../workload/writing-a-workload.md)).

## Start AsapDB

Build both executables from source (Rust stable, from the repository root):

```sh
cargo build --release -p asapdb-server -p asapdb-cli
```

They land in `target/release/`: `asapdb-cli` plans a workload, and
`asapdb-server` serves the plan. Or run both with Docker, which plans
Example 1 and serves it on port 8088, and skip to [Send sample data](#send-sample-data):

```sh
docker compose -f deployment/docker-compose.yml up --build
```

## Apply the example workload

Plan the workload once. `asapdb-cli` asks ASAPPlanner for the cheapest plan
this backend can run within each query's accuracy target, and writes it:

```sh
target/release/asapdb-cli plan \
  --workload docs/examples/planner-layering-example1.json --out plan.json
```

Serve the plan. The server listens on `0.0.0.0:8088`; queries the plan
does not cover are forwarded to `--prometheus-url`:

```sh
target/release/asapdb-server --plan plan.json \
  --workload docs/examples/planner-layering-example1.json \
  --prometheus-url http://localhost:9090
```

`--workload` lets the server check each sample's sign against what the
workload declares ([Load data](../load-data.md#sign-checks)).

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
curl -sG -i http://localhost:8088/api/v1/query \
  --data-urlencode 'query=sum by (job) (rate(http_requests_total[1m]))'
```

The `x-asap-execution: plan` header says the plan answered it; a query the
plan does not cover carries `x-asap-execution: forwarded`. The first
window each refresh group sees is skipped (it may have started before the
server), and a window closes `--allowed-lateness-ms` (15 s) after a later
sample passes its end, so the first answers arrive at least one window
plus 15 s after samples start; until then the query is forwarded. The answer is a
plain Prometheus response: it carries no error bound. The bound is the
accuracy target the workload set for the query, which the plan meets
([Accuracy targets](../concepts/accuracy-targets.md)).

A range query over the last minute, one step every 10 s (Example 1's plan
keeps about a minute of history):

```sh
curl -sG http://localhost:8088/api/v1/query_range \
  --data-urlencode 'query=sum by (job) (rate(http_requests_total[1m]))' \
  --data-urlencode "start=$(($(date +%s) - 60))" \
  --data-urlencode "end=$(date +%s)" --data-urlencode 'step=10'
```

To use it from Grafana, add `http://localhost:8088` as a Prometheus data
source.

## Next steps

- See how the engines run the plan:
  `target/release/asapdb-cli parallelism --plan plan.json --format html --out parallelism.html`.
- Watch the server's own measurements on `/metrics` ([Monitoring](../operate/monitoring.md)).
- Run AsapDB in front of Prometheus ([Drop-in quickstart](drop-in-quickstart.md)).
