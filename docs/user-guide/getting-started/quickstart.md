# Quickstart: AsapDB next to Prometheus

AsapDB is made for queries that repeat all the time, such as those of a dashboard. You
tell it these queries in advance, and it answers them faster and with less CPU.

See it for yourself: on this page, AsapDB and Prometheus get the same live data and the
same queries, and a Grafana page compares them.

```text
sample data ──> AsapDB     <──┐
                              ├── the same queries, at the same time
sample data ──> Prometheus <──┘
```

## Before you start

You need:

- Docker with Docker Compose
- 4 CPU cores and about 20 GB of free disk space
- Ports 3000 (Grafana), 8088 (AsapDB) and 9091 (Prometheus) free on your machine

## Start everything

```sh
git clone https://github.com/ProjectASAP/AsapDB
cd AsapDB
docker compose -f demo/standalone.yml up -d --build
```

The first start compiles AsapDB. That takes about 2 minutes on a large server, and longer
on a laptop. Later starts take less than a minute.

## Open the page

When the command returns, open <http://localhost:3000>. You need no login.

The sample data is 100,000 sensors that each send one reading per second. Every second,
both systems get the same four queries, for example:

| Question | Query |
|---|---|
| Below which value are 99% of the readings in each region? | `quantile by (region) (0.99, sensor_reading)` |

The other three ask the same for 95%, 90% and 50%.

Look at these graphs first:

| Graph | What to look for |
|---|---|
| **Query results** | Both systems show nearly the same lines. |
| **Latency** | AsapDB stays at a fraction of a second. Prometheus gets slower for about 6 minutes, and then stays level. |
| **Queries not finished within the refresh interval** | How many results came too late for a dashboard that refreshes every second. |
| **CPU cores** | How much work each system does for the same queries. |
| **Accuracy** | AsapDB may be off by up to 1% here. |

This is what we measured on a server with 56 hardware threads:

| | AsapDB | Prometheus |
|---|---|---|
| Half of the queries finished within | 0.29 s | 3.18 s |
| CPU cores in use | 0.48 | 5.4 |

Your numbers depend on your machine. [The demo's README](https://github.com/ProjectASAP/AsapDB/blob/main/demo/README.md)
says how each value is measured.

## Why AsapDB is faster here

AsapDB knows the four queries in advance, from a file called a **workload**. Here is
[the workload for this page](https://github.com/ProjectASAP/AsapDB/blob/main/demo/quantiles-by-region.json).
It also says how accurate each result must be: here, within 1%.

With that, AsapDB summarizes the readings of each region once per second, and answers all
four queries from the same summary. Prometheus goes through the raw data again for each
query.

## Run a query

You can also send a query from your terminal:

```sh
docker exec asapdb asapdb query \
  --query-string 'quantile by (region) (0.99, sensor_reading)'
```

You get one row per region, and a line that says who answered:

```text
answered by AsapDB
region     time            value
region_0   1798839237.673  295.9947374692692
region_1   1798839237.673  159.19327143165123
...
```

To see which queries AsapDB is prepared for, run `docker exec asapdb asapdb status`.

## Stop everything

This stops the demo and deletes its data:

```sh
docker compose -p asapdb-demo down -v
```

Do not leave it running: Prometheus writes more than 6 GB per hour to your disk, up to
about 20 GB.

## Next steps

- Use your own queries: [write a workload](../workload/writing-a-workload.md).
- Send your own data: start AsapDB [without the demo](../operate/configuration.md#docker),
  then [ingest data](../ingest-data.md).
- [Install AsapDB](installation.md) without Docker.
