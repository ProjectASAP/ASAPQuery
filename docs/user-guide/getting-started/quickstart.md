# Quickstart: compare AsapDB with Prometheus

AsapDB is designed to share computation across queries, and answers queries with low
latency and resource usage. You can define the queries in advance, such as those behind a
dashboard, and AsapDB will plan the workloads for you. 

This quickstart runs AsapDB and Prometheus side by side. Both receive the same live data
and the same queries, and a Grafana dashboard compares their results, resource usage,
latency and accuracy.

```text
sample data ──> AsapDB     <──┐
                              ├── the same queries, at the same time
sample data ──> Prometheus <──┘
```

## Prerequisites

- Docker with Docker Compose
- 4 CPU cores and 30 GB of free disk space, enough to run the demo for about 90 minutes
- Available ports: 3000 (Grafana), 8088 (AsapDB) and 9091 (Prometheus)

## Start the demo

```sh
git clone https://github.com/ProjectASAP/AsapDB
cd AsapDB
docker compose -f demo/standalone.yml up -d --build
```

The first run compiles AsapDB and the demo's tools, which takes 10 to 15 minutes on a large
server and can take longer on a laptop. Subsequent runs start in less than a minute.

## View the dashboard

When the command completes, open <http://localhost:3000>. No login is required.

The sample data simulates 200,000 sensors, each reporting one reading per second. Every
second, both systems receive four queries that compute the 99th, 95th, 90th and 50th
percentile of the readings in each region. For example:

```promql
quantile by (region) (0.99, sensor_reading)
```

The dashboard includes these panels:

| Panel | What it shows |
|---|---|
| **Query results** | The current results of both systems for the selected query. They should be nearly identical. |
| **Latency, p50** | The median time to complete a query. Prometheus' latency increases for up to 10 minutes after startup before it stabilizes. |
| **Queries not finished within the refresh interval** | The share of queries without a result before the next refresh. It includes queries that were skipped because the previous one was still running. |
| **CPU cores** | The CPU usage of each system for the same workload. |
| **Accuracy** | How close AsapDB's results are to those of Prometheus. This workload allows an error of up to 1%. |

The following results were measured with 100,000 sensors on a server with 56 hardware
threads:

| | AsapDB | Prometheus |
|---|---|---|
| Median query latency | 0.29 s | 3.18 s |
| CPU usage, in cores | 0.48 | 5.4 |

Results vary with your hardware. The
[demo's README](https://github.com/ProjectASAP/AsapDB/blob/main/demo/README.md) describes
how each value is measured.

## How AsapDB reduces query cost

AsapDB reads the expected queries from a **workload** file, which also specifies the
required accuracy of each result. See
[the workload for this demo](https://github.com/ProjectASAP/AsapDB/blob/main/demo/quantiles-by-region.json).

Based on the workload, AsapDB summarizes the readings of each region once per second and
answers all four queries from the same summary. Prometheus processes the raw data
separately for each query.

## Run a query

You can also query AsapDB from the command line:

```sh
docker exec asapdb asapdb query \
  --query-string 'quantile by (region) (0.99, sensor_reading)'
```

The output states which system answered the query, followed by one row per region:

```text
answered by AsapDB
region     time            value
region_0   1798839237.673  295.9947374692692
region_1   1798839237.673  159.19327143165123
...
```

To list the queries in the workload, run `docker exec asapdb asapdb status`.

## Stop the demo

Stop all containers and delete the demo's data:

```sh
docker compose -p asapdb-demo down -v
```

Stop the demo within about 90 minutes, or provide more disk space. Prometheus writes about
13 GB per hour to disk.

## Next steps

- [Write a workload](../workload/writing-a-workload.md) for your own queries.
- [Deploy AsapDB](../operate/configuration.md#docker) without the demo, and
  [ingest your own data](../ingest-data.md).
- [Install AsapDB](installation.md) from source, with Docker or Cargo.
