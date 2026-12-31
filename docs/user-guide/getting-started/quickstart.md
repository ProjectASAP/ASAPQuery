# Quickstart: run AsapDB on its own

Start AsapDB, send it sample data, and run your first query.

```text
sample data ──> AsapDB <── your queries
```

You tell AsapDB in advance which queries you want answered quickly. The file that
lists them is called a **workload**. AsapDB keeps only the data those queries need.

Already have Prometheus? You can
[add AsapDB to it](drop-in-quickstart.md) instead.

## Before you start

[Install AsapDB](installation.md). Run the commands below from the `AsapDB` folder
you cloned. If you installed it with Docker, see
[how to run them in a container](installation.md#docker).

## Look at the workload

This page uses an
[example workload](https://github.com/ProjectASAP/AsapDB/blob/main/docs/examples/user-guide/quickstart-workload.json)
about a website. It lists two PromQL queries:

| Query | What it answers |
|---|---|
| `sum by (job) (rate(http_requests_total[1m]))` | How many requests per second did each job get over the last minute? |
| `histogram_quantile(0.99, sum by (job, le) (rate(http_request_duration_seconds_bucket[1m])))` | Within how many seconds did 99% of each job's requests finish over the last minute? |

A workload also says how accurate each answer must be. This one asks for exact
results.

## Start AsapDB

```sh
asapdb serve --workload docs/examples/user-guide/quickstart-workload.json
```

Leave it running. AsapDB takes a moment to get ready. Open a second terminal and
check on it:

```sh
asapdb status
```

The first line says `planning` while AsapDB gets ready, and `running` once you can
use it.

## Send sample data

In the second terminal, run:

```sh
asapdb datagen
```

This sends made-up request counts and response times to AsapDB until you stop it. Leave it running
for about 90 seconds before you continue: the queries cover a full minute of data,
and AsapDB waits a little longer in case some data arrives late.

## Run a query

Open a third terminal and ask for the requests per second of each job:

```sh
asapdb query --query-string 'sum by (job) (rate(http_requests_total[1m]))'
```

You get one row per job, and a line that says where the answer came from:

```text
answered by: the plan
```

This means that AsapDB answered the query itself. If you get an error instead, there
is not enough data yet. Wait a few seconds and try again.

Now ask for the response times:

```sh
asapdb query --query-string 'histogram_quantile(0.99, sum by (job, le) (rate(http_request_duration_seconds_bucket[1m])))'
```

The answer is in seconds.

## Try a query that is not in the workload

```sh
asapdb query --query-string 'max(http_requests_total)'
```

```text
answered by: nobody: the server refused the query
```

AsapDB does not answer this query, because the workload does not list it. You can add
it to the workload and restart AsapDB, or
[add AsapDB to your Prometheus](drop-in-quickstart.md), which then answers
the queries that AsapDB does not.

## Clean up

Press Ctrl+C in the terminals that run `asapdb datagen` and `asapdb serve`. Then
delete the folder where AsapDB stored its data:

```sh
rm -r asapdb-data
```

## Next steps

- Use your own queries: [write a workload](../workload/writing-a-workload.md).
- Send your own data: [load data](../load-data.md).
- Change the address, the data folder and other settings:
  [configuration](../operate/configuration.md).
