# Standalone quickstart

Run AsapDB on its own: start it with a workload, send it sample data, and query it.

```text
sample data ──> AsapDB <── your queries
```

A **workload** is a file that lists the queries AsapDB must answer and how
accurate each answer must be. AsapDB keeps only the data those queries need. To
keep your existing Prometheus and send it all other queries, follow the
[drop-in quickstart](drop-in-quickstart.md) instead.

## Before you start

[Install `asapdb`](installation.md), and run the commands below from the root of
the AsapDB checkout. With Docker, see
[how to run them in a container](installation.md#docker).

## Look at the workload

This page uses a bundled workload,
[planner-layering-example1.json](https://github.com/ProjectASAP/AsapDB/blob/main/docs/examples/planner-layering-example1.json).
It has two PromQL queries, each asked every 10 seconds:

| Query | Allowed error |
|---|---|
| `sum by (job) (rate(http_requests_total[1m]))` | None: exact |
| `topk by (job) (10, sum_over_time(http_requests_total[1m]))` | 1% |

## Start AsapDB

```sh
asapdb serve --workload docs/examples/planner-layering-example1.json
```

AsapDB first plans how to answer the workload, then accepts data and queries on
port 8088. Leave it running. In a second terminal, check its state:

```sh
asapdb status
```

The first line changes from `planning` to `running` when AsapDB is ready.

## Send sample data

In the second terminal, start the load generator. It sends samples of
`http_requests_total` to `localhost:8088` until you stop it:

```sh
asapdb loadgen
```

Leave it running for about 90 seconds before you query. Each query covers one
minute of data, and AsapDB waits 15 more seconds for late samples.

## Run a query

In a third terminal, run a query from the workload:

```sh
asapdb query --query-string 'sum by (job) (rate(http_requests_total[1m]))'
```

It prints one row per `job`, and who answered:

```text
answered by: the plan
```

This means AsapDB answered the query from the data it keeps
for the workload. If the query is refused instead, wait a few seconds and try
again: the first minute of data is not complete yet.

## Run a query that is not in the workload

```sh
asapdb query --query-string 'max(http_requests_total)'
```

```text
answered by: nobody: the server refused the query
```

AsapDB refuses the query because standalone AsapDB has no other database to ask. To
get an answer, add the query to the workload and restart AsapDB, or use
[drop-in mode](drop-in-quickstart.md).

## Clean up

Press Ctrl+C in the terminals that run `asapdb loadgen` and `asapdb serve`. Then
delete the data AsapDB stored in the working directory:

```sh
rm -r asapdb-data
```

## Next steps

- Use your own queries: [write a workload](../workload/writing-a-workload.md).
- Send your own data: [load data](../load-data.md) with Prometheus Remote Write,
  OTLP or a file.
- See what AsapDB decided to keep, and the predicted cost:
  `asapdb plan --workload docs/examples/planner-layering-example1.json`.
- Change the address, the data directory and other settings:
  [configuration](../operate/configuration.md).
