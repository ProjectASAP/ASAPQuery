# Quickstart: Run and compare AsapDB's performance against Prometheus

AsapDB is designed to share computation across queries, and answers queries with low
latency and resource usage. You can define the queries in advance, such as those behind a
dashboard, and AsapDB will plan the workloads for you.

This quickstart runs AsapDB and Prometheus side by side. Both receive the same live data
and the same queries, and a Grafana dashboard compares their results, resource usage,
latency and accuracy.

```text
sample data ingest ──> AsapDB     <──┐
                                     ├── the same queries, at the same time
sample data ingest ──> Prometheus <──┘
```

![The top of the dashboard: how the demo is set up, and the query results of AsapDB and Prometheus side by side](images/quickstart-results.png)

## Prerequisites

- Docker with Docker Compose
- 8 CPU cores and 30 GB of free disk space
- Available ports: 3000 (Grafana), 8088 (AsapDB) and 9091 (Prometheus)

## Start the demo

```sh
git clone https://github.com/ProjectASAP/AsapDB
cd AsapDB
docker compose -f demo/standalone.yml up -d --build
```

The first run compiles AsapDB and the demo's tools, which takes 10 to 15 minutes on a large
server and can take longer on a laptop. Subsequent runs start in less than a minute.

## See AsapDB's benefits

When the command completes, open <http://localhost:3000>.

The sample data simulates 200,000 sensors, each reporting one reading per second. Every
second, both systems receive four queries that compute the 99th, 95th, 90th and 50th
percentile of the readings in each region. For example:

```promql
quantile by (region) (0.99, sensor_reading)
```

1. **Watch the query results refresh.** Every 30 seconds, the dashboard sends the selected
   query to both systems. AsapDB's bars update first. The gap grows to several seconds
   during the first 10 minutes, as Prometheus' latency increases.
2. **Select another percentile** under **Query** at the top of the page. AsapDB answers all
   four from the same summary.
3. **After about 10 minutes, compare the graphs.** Prometheus' latency is stable by then.
   - **Latency, p50**: the median time to complete a query.
   - **CPU cores**: the CPU usage of each system for the same workload.
   - **Accuracy**: how close AsapDB's results are to those of Prometheus. This workload
     allows an error of up to 1%.

   These graphs are from a machine with 16 hardware threads, about 14 minutes after startup:

   ![Graphs of CPU, memory, disk, latency and accuracy for AsapDB and Prometheus](images/quickstart-graphs.png)

The bars of the two systems can differ by more than 1%, because the two queries can read
slightly different moments. **Accuracy** compares results for the same moment.

The following results were measured on a server with 56 hardware threads:

| | AsapDB | Prometheus |
|---|---|---|
| Median query latency | 0.71 s | 6.91 s |
| CPU usage, in cores | 0.95 | 7.1 |

Results vary with your hardware. On a slower machine, AsapDB can also need more
than one second for a query. To use fewer sensors, or to limit the CPU and memory of each
system, see the settings at the top of
[`demo/standalone.yml`](https://github.com/ProjectASAP/AsapDB/blob/main/demo/standalone.yml).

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

To compare the latency yourself, send the same query to each system and print how long it
takes:

```sh
# AsapDB
curl -sG http://localhost:8088/api/v1/query -o /dev/null -w '%{time_total} s\n' \
  --data-urlencode 'query=quantile by (region) (0.99, sensor_reading)'

# Prometheus
curl -sG http://localhost:9091/api/v1/query -o /dev/null -w '%{time_total} s\n' \
  --data-urlencode 'query=quantile by (region) (0.99, sensor_reading)'
```

AsapDB answers the queries in the workload. To run another query, add it to the workload
file and restart the demo. To list the queries in the workload, run
`docker exec asapdb asapdb status`.

## Stop the demo

Stop all containers and delete the demo's data:

```sh
docker compose -p asapdb-demo down -v
```

Stop the demo within about 90 minutes, or provide more disk space. Prometheus writes about
13 GB per hour to disk.
