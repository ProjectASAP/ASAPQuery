# Quickstart: Compare AsapDB with Prometheus

In this quickstart, you'll run AsapDB and Prometheus side by side and compare their
query latency, resource usage, and accuracy in a live Grafana dashboard.

Both systems receive the same data and execute the same queries. AsapDB shares
computation across queries to reduce latency and resource usage.

Here's what you'll see.

![Demo setup and query results from AsapDB and Prometheus side by side](images/quickstart-results.png)

## Prerequisites

- Docker with Docker Compose
- 8 CPU cores and 30 GB of free disk space
- Available ports `3000` (Grafana), `8088` (AsapDB), and `9091` (Prometheus)

Allow 10–15 minutes for the initial build on a large server and another 10 minutes
for performance to stabilize. The build may take longer on a laptop.

> [!IMPORTANT]
> Prometheus writes about 13 GB of data per hour in this demo. Stop the demo
> within 90 minutes or provide additional disk space.

## Start the demo

```sh
git clone https://github.com/ProjectASAP/AsapDB
cd AsapDB
docker compose -f demo/standalone.yml up -d --build
```

The first run builds AsapDB and the tools used in the demo. Subsequent runs start
in less than a minute.

Once the containers are running, open [http://localhost:3000](http://localhost:3000)
in your browser.

## Explore the dashboard

The demo simulates 200,000 sensors, each reporting one reading per second.

Every second, a background workload sends four queries to both systems, computing
the 50th, 90th, 95th, and 99th percentiles of sensor readings in each region.

For example, the following PromQL query computes the 99th percentile for each region.

```promql
quantile by (region) (0.99, sensor_reading)
```

1. **Watch the results refresh.** Every 30 seconds, Grafana sends the selected
   query to both systems and displays their results side by side. You should see
   AsapDB's bars update first. The gap may grow to several seconds during the
   first 10 minutes as Prometheus's query latency increases.
2. **Select another percentile.** Use the **Query** dropdown at the top of the
   dashboard to switch between percentiles. AsapDB answers all four queries
   from the same summary for each region.

## Compare performance

After about 10 minutes, Prometheus's query latency should stabilize. Scroll down
to compare the performance graphs.

| Metric | What to look for |
| --- | --- |
| CPU cores | How much CPU does each system use for the same workload? |
| Memory | How much memory does each system use? |
| Disk | How much disk space does each system consume? |
| Latency (p50, p95, p99) | How quickly does each system answer queries, including the slowest ones? |
| Queries not finished within the refresh interval | What percentage of queries take longer than one second? |
| Samples not ingested | Can each system keep up with the incoming data? |
| Accuracy | How closely do AsapDB's results match Prometheus's results? |

This workload specifies an error target of 1% for AsapDB's query results.

The following example shows the dashboard after 14 minutes on a machine with
16 hardware threads.

![Resource usage, query latency, ingestion, and accuracy for AsapDB and Prometheus](images/quickstart-graphs.png)

In this run, AsapDB achieved a median query latency of **382 ms**, compared with
**2.89 s** for Prometheus, while using **0.53 CPU cores** compared with
**5.77 cores**. Both systems kept up with the incoming data.

Performance depends on your hardware. On slower machines, AsapDB may also take
more than one second to answer a query. To reduce the number of sensors or adjust
the CPU and memory limits for each system, see the settings at the top of
[`demo/standalone.yml`](https://github.com/ProjectASAP/AsapDB/blob/main/demo/standalone.yml).

## How AsapDB reduces query cost

The four queries in this demo differ only in the percentile they request. They
all operate on the same sensor readings grouped by region.

Prometheus processes the raw readings separately for each query. AsapDB builds
a single summary for each region every second and uses it to answer all four
queries.

AsapDB plans this shared computation automatically based on a **workload file**,
which specifies the expected queries and their accuracy requirements.

See [`demo/quantiles-by-region.json`](https://github.com/ProjectASAP/AsapDB/blob/main/demo/quantiles-by-region.json)
for the workload used in this demo.

## Run a query yourself

You can also query AsapDB directly from the command line.

```sh
docker exec asapdb asapdb query \
  --query-string 'quantile by (region) (0.99, sensor_reading)'
```

The output shows which system answered the query, followed by one result per
region.

```text
answered by AsapDB
region     time            value
region_0   1798839237.673  295.9947374692692
region_1   1798839237.673  159.19327143165123
...
```

### Compare query latency

Send the same query to both systems and measure the response time.

```sh
# AsapDB
curl -sG http://localhost:8088/api/v1/query \
  -o /dev/null -w '%{time_total} s\n' \
  --data-urlencode 'query=quantile by (region) (0.99, sensor_reading)'

# Prometheus
curl -sG http://localhost:9091/api/v1/query \
  -o /dev/null -w '%{time_total} s\n' \
  --data-urlencode 'query=quantile by (region) (0.99, sensor_reading)'
```

### List available queries

In this demo, AsapDB answers the queries defined in the workload file.
To list them, run:

```sh
docker exec asapdb asapdb status
```

To run a different query, add it to the workload file and restart the demo.

## Stop the demo

Stop all containers and remove the demo's data.

```sh
docker compose -f demo/standalone.yml down -v
```
