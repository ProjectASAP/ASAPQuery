# Demo: AsapDB next to Prometheus or VictoriaMetrics

The quickest way to try AsapDB. It starts AsapDB with an example workload and sample
data, next to Prometheus or VictoriaMetrics with the same data and the same queries.
A page in Grafana shows both systems' query results, resource usage, query latency and
query accuracy. For your own data, use [`deployment/`](../deployment/).

```sh
docker compose -f demo/standalone.yml up -d   # AsapDB alone, compared with Prometheus
docker compose -f demo/drop-in.yml up -d      # AsapDB in front of a database, compared with Prometheus
```

The command downloads the newest images of AsapDB's `main` branch. To build them from your
checkout instead, for example after you changed the code, add `--build` every time you run
`up`.

When the command returns, both systems have their first data. Then open <http://localhost:3000>.
To stop the demo and delete the data, run `docker compose
-p asapdb-demo down -v`. Stop a deployment first: it uses the same ports
and the container name `asapdb`.

| Setting | Default | Meaning |
|---|---|---|
| `COMPARED_SYSTEM` | `prometheus` | The system to compare with: `prometheus` or `victoriametrics` |
| `WORKLOAD` | [`quantiles-by-region.json`](quantiles-by-region.json) | Your own [workload file](../docs/api-reference/formats/workload-file.md), by its absolute path. It needs PromQL queries. |
| `BACKFILL_SECONDS` | `10` | How many seconds of past samples both systems get before the comparison starts. With your own workload, set more than the longest window of its queries, e.g. 660 for `[10m]` |
| `CPUS`, `MEMORY` | no limit | The same limit for AsapDB, for the compared system and for the database behind AsapDB, e.g. `CPUS=2 MEMORY=4g` |

`DATABASE` (for `drop-in.yml`), `LISTEN_ADDRESS`, `ASAPDB_TAG` and `GRAFANA_PASSWORD` of
[`deployment/`](../deployment/) work too. Two things to know:

- Set the same values every time you run `up`.
- Before you change the file, `DATABASE`, `COMPARED_SYSTEM` or the workload, run
  `docker compose -p asapdb-demo down -v`. Otherwise the page mixes the old and the
  new run, and can show one system's numbers under the other's name.

## What runs

```text
sample data ──> AsapDB          <──┐
                                   ├── the workload's queries, for the same times
sample data ──> compared system <──┘
```

- **AsapDB** is the one of `deployment/`. The sample data cannot reach a database of
  yours: the demo has its own Compose project, so its own network and volumes, and
  AsapDB does not read your settings file here.
- **The compared system** has its own copy of the sample data. It is not the
  database behind AsapDB in drop-in mode.
- **The comparison** sends the queries to both, and measures the latency and the query results. It is
  [live-comparison](https://github.com/ProjectASAP/ASAPBench/tree/main/tools/live-comparison)
  in ASAPBench.

| File | What it has |
|---|---|
| `standalone.yml`, `drop-in.yml` | the two ways to start the demo |
| `comparison.yml` | what the demo adds to `deployment/` |
| `systems.yml` | what differs between Prometheus and VictoriaMetrics |
| `database.yml` | the changes for `drop-in.yml` |
| `quantiles-by-region.json`, `workload.env` | the default workload, and the settings that go with it |
| `architecture.svg` | the figure at the top of the page |
| `comparison.json` | the page in Grafana |

## Reading the dashboard

At the top, choose a query. The page shows both systems' current results for it, at most
20 series, and below them the values of each system for all queries together.

**Grafana asks for the query results itself.** Each time the page refreshes, it sends the query to
both systems, so you see how long each one takes. This adds a little load while the page
is open. All other values come from the comparison program, which also runs when nobody
looks at the page. For a query that reads precomputed results, AsapDB can show an error
here, because it refuses times between two evaluations
([#1315](https://github.com/ProjectASAP/AsapDB/issues/1315)).

### What to expect from the default workload

The workload is four quantile queries over 300,000 series, each asked every 1 s.

- **AsapDB's plan** is one DDSketch per region, built from raw samples at query time and
  shared by all 4 queries. AsapDB precomputes nothing for it. The four queries
  arrive together, so all four wait for the same sketches and take about the same time.
- **Wait about 6 minutes before you compare latencies.** Prometheus gets slower at
  first: it reads the samples of the last 5 minutes to find the newest one of each
  series.
- **A query is not sent again while the last one is still running.** When a system needs
  longer than 1 s for a query, results are missing or late: see "Queries not finished
  within the refresh interval".
- **Stop the demo when you are done.** Prometheus writes about 18 GB of samples
  per hour to disk at this size (estimate). It deletes old data at about 20 GB,
  and VictoriaMetrics after a day. The demo does not start again by itself after
  a reboot.
- **Other workloads give other results.**

### What the values mean

| Panel | How it is measured |
|---|---|
| CPU cores, Memory | What each system reports about itself. Memory includes the parts of files that are loaded, so it is higher than in `docker stats`. AsapDB's CPU value is a little too low, by about 0.001 cores, when it has almost nothing to do. |
| Disk | The size of each system's data folder. AsapDB keeps the raw samples that the queries need in memory. Prometheus and VictoriaMetrics keep all raw data, so they can also answer other queries and past times. |
| Latency | The time until the whole result has arrived, for all queries of the last 5 minutes. With few queries, p99 is nearly the slowest one. |
| Queries not finished within the refresh interval | The refresh interval is the interval of the query in the workload file. In drop-in mode, a result that came from the database behind AsapDB, and not from AsapDB's plan, counts as finished, but not in latency and accuracy. |
| Samples not ingested | The samples that arrived in the last 2 minutes, compared with those that the workload file promises. It starts 3 minutes after the system has started or restarted. It stays empty when the workload has a histogram, or a metric without a number of series. |
| Accuracy | Compares the results of both systems for the same time. A series that AsapDB did not return counts as 0 %. The other system is the reference, and not always the truth: VictoriaMetrics computes `rate()` and `increase()` in a different way from Prometheus and AsapDB, which makes up to 1 % on the sample data. |

To see failed queries alone, and those that the database behind AsapDB answered
(`forwarded`), count the results by outcome:

```sh
docker exec asapdb-demo-monitoring-1 wget -qO- http://comparison:9100/metrics | grep comparison_requests_total
```

In drop-in mode, AsapDB's CPU, memory and disk include the database behind it, because
you run both. VictoriaMetrics uses more memory on a machine that has more, unless
you set `MEMORY`.

### When AsapDB's results can be wrong

- **At the start, for queries over a longer time than `BACKFILL_SECONDS`.** AsapDB
  refuses some of them, and its results for others, such as `rate()`, are too low
  ([#1318](https://github.com/ProjectASAP/AsapDB/issues/1318)).
- **After a restart of AsapDB**, until the queries no longer need samples from the time
  when it was down.
- **On a busy machine.** When a system cannot take in all samples in time, the rest is
  left out for that system. You see it in "Samples not ingested", and in the log of the
  generator: `docker logs asapdb-demo-sample-data-1` for AsapDB,
  `asapdb-demo-compared-data-1` for the other system.

### What differs from a real deployment

- **No waiting for late samples.** AsapDB waits 15 s for them by default, and
  VictoriaMetrics hides the newest 30 s. Both are 0 here, so that the latencies
  compare. Every query asks for the time 5 s ago, when the samples have arrived.
- **AsapDB keeps raw samples for a shorter time**, to use less memory: 10 s longer than
  the queries need them, instead of 60 s (`storage.extra_retention_ms`). That is
  enough here, because the queries ask for a time only 5 s ago.
