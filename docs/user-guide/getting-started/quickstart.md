# Quickstart: Compare AsapDB with Prometheus

In this quickstart, you'll run AsapDB and Prometheus side by side and compare their query latency, resource usage, and accuracy in a live Grafana dashboard.

Both systems receive the same data and execute the same queries. AsapDB shares computation across queries to reduce latency and resource usage.

Here's what you'll see:
![The top of the dashboard: how the demo is set up, and the query results of AsapDB and Prometheus side by side](images/quickstart-results.png)

## Prerequisites

- Docker with Docker Compose
- 8 CPU cores and 30 GB of free disk space
- Available ports: 3000 (Grafana), 8088 (AsapDB) and 9091 (Prometheus)

Allow 10–15 minutes for the initial build on a large server and another 10 minutes for performance to stabilize. The build may take longer on a laptop.


## Start the demo

```sh
git clone https://github.com/ProjectASAP/AsapDB
cd AsapDB
docker compose -f demo/standalone.yml up -d --build
```

The first run builds AsapDB and the tools used in the demo. Subsequent runs start in less than a minute.

Once the containers are running, open http://localhost:3000 in your browser.

### Explore the dashboard

The demo simulates 200,000 sensors, each reporting one reading per second.
 
Every second, a background workload sends four queries to both systems, computing the 50th, 90th, 95th, and 99th percentiles of sensor readings in each region.

For example, the following PromQL query computes the 99th percentile for each region.

```promql
quantile by (region) (0.99, sensor_reading)
```

1. **Watch the results refresh.** Every 30 seconds, Grafana sends the selected query to both systems and displays their results side by side. You should see AsapDB's bars update first. The difference may become more noticeable as Prometheus's query latency increases during the first 10 minutes.
2. **Select another percentile.** Use the Query dropdown at the top of the dashboard to switch between percentiles. AsapDB answers all four queries from the same data summary.

### Compare performance

After about 10 minutes, Prometheus's query latency should stabilize. Scroll down to compare the performance graphs.

| Metric | What to look for |
|---|---|
| Query latency (p50) | How long does each system take to answer a typical query? |
| CPU cores | How much CPU does each system use to serve the same workload? |
| Memory | How much memory does each system use? |
| Disk | How much data does each system store? |
| Accuracy | How closely do AsapDB's results match Prometheus's results? |

This workload specifies a maximum error of 1% for AsapDB's query results.

   Here is the example screenshot from a machine with 16 hardware threads, after 14 minutes of running:

   ![Graphs of CPU, memory, disk, latency and accuracy for AsapDB and Prometheus](images/quickstart-graphs.png)

Performance depends on your hardware. On slower machines, AsapDB may also take more than one second to answer a query. You can reduce the number of sensors or adjust the CPU and memory limits for each system in
[`demo/standalone.yml`](https://github.com/ProjectASAP/AsapDB/blob/main/demo/standalone.yml).

### Understand why AsapDB is faster

The four queries in this demo differ only in the percentile they request. They all operate on the same sensor readings grouped by region.

Prometheus processes the raw readings separately for each query. AsapDB recognizes the shared computation and builds a single summary for each region every second. It then uses that summary to answer all four queries.

AsapDB plans this computation automatically based on a workload file, which describes the expected queries and their accuracy requirements.

See demo/quantiles-by-region.json for the workload used in this demo.

## Run a query yourself

You can also query AsapDB directly from the command line.

```sh
docker exec asapdb asapdb query \
  --query-string 'quantile by (region) (0.99, sensor_reading)'
```

The output shows which system answered the query, followed by one result per region.

```text
answered by AsapDB
region     time            value
region_0   1798839237.673  295.9947374692692
region_1   1798839237.673  159.19327143165123
...
```

### Compare query latency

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

Stop all containers and remove the demo's data.

```sh
docker compose -p asapdb-demo down -v
```

Stop the demo within about 90 minutes, or provide more disk space. Prometheus writes about
13 GB per hour to disk.
