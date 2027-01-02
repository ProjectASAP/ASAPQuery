# Quickstart: Compare AsapDB with Prometheus

AsapDB is a novel database built to analyze large volumes of data. It uses data summaries to achieve blazing fast performance with low footprint.

In this quickstart, you'll run AsapDB and Prometheus side by side on the same data and
queries, and compare them using a live Grafana dashboard. Here's what we measured with
200,000 sensors:

| | AsapDB | Prometheus | AsapDB's advantage |
| --- | --- | --- | --- |
| Median query latency | **382 ms** | 2.89 s | **More than 7x faster** |
| CPU cores used | **0.53** | 5.77 | **More than 10x lower** |

Measured on a machine with 16 hardware threads, 14 minutes after starting the demo.

Here's what you'll see.

![Demo setup and query results from AsapDB and Prometheus side by side](images/quickstart-results.png)

## Prerequisites

- Docker with Docker Compose
- 8 CPU cores and 30 GB of free disk space
- Available ports `3000` (Grafana), `8088` (AsapDB), and `9091` (Prometheus)

Allow about 10 minutes for performance to stabilize.

> [!IMPORTANT]
> Prometheus writes about 13 GB of data per hour in this demo. Stop the demo
> within 90 minutes or provide additional disk space.

## Start the demo

```sh
git clone https://github.com/ProjectASAP/AsapDB
cd AsapDB
docker compose -f demo/standalone.yml up -d
```

The first run downloads the Docker images. Subsequent runs start in less than a
minute.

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

1. **Watch the results refresh.** Every 10 seconds, Grafana sends the selected
   query to both systems and displays their results side by side. You should see
   AsapDB's query results update first. As the load increases, Prometheus' query latency
   grows to several seconds. On some machines, Prometheus is then unable to answer a query
   before the next refresh, and its panel does not update.
2. **Select another percentile.** Use the **Query** dropdown at the top of the
   dashboard to switch between percentiles. AsapDB answers all four queries
   from the same data summary.

## Compare performance

After about 10 minutes, Prometheus's query latency should stabilize. Scroll down
to compare the performance graphs.

| Metric | What to look for |
| --- | --- |
| Latency (p50, p95, p99) | How quickly does each system answer queries? |
| CPU cores | How much CPU does each system use? |
| Accuracy | How closely do AsapDB's results match Prometheus's results? |

This workload specifies an accuracy target of 99% for AsapDB's query results.

Your graphs should look similar to these.

![Resource usage, query latency, ingestion, and accuracy for AsapDB and Prometheus](images/quickstart-graphs.png)

Naturally, the exact performance numbers depend on your hardware. To reduce the number of sensors or adjust the CPU and memory limits for each system, see the settings at the top of [`demo/standalone.yml`](https://github.com/ProjectASAP/AsapDB/blob/main/demo/standalone.yml).

## AsapDB's secret sauce

The four queries in this demo differ only in the percentile they request. They
all operate on the same sensor readings grouped by region.

While Prometheus processes a large volume of raw data for each query, AsapDB intelligently builds a single data summary for each region every second and uses it to answer all four queries. Our [blog post](https://projectasap.github.io/blog/2026/sketch-algorithms/) talks about this in more detail.

AsapDB automatically plans this shared computation based on a **workload file**, which specifies the expected queries and their accuracy requirements.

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
