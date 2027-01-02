# Demo: AsapDB next to Prometheus or VictoriaMetrics

AsapDB is a database for queries that run again and again, such as those of a dashboard.
A workload file describes the queries and the data. This demo is the quickest way to try
AsapDB: it runs AsapDB next to Prometheus or VictoriaMetrics, with the same sample data and
the same queries. A Grafana dashboard compares their query results, resource usage, query
latency and query accuracy. For your own data, use [`deployment/`](../deployment/).

## Running the demo

The demo has two modes. In standalone mode, AsapDB runs alone. In drop-in mode, AsapDB runs
in front of an existing database. Both modes compare AsapDB with a separate system,
Prometheus by default.

Stop any AsapDB deployment on the same host first: it uses the same ports and the
container name `asapdb`. Then run one of the commands from the root of the repository:

```sh
docker compose -f demo/standalone.yml up -d   # standalone mode
docker compose -f demo/drop-in.yml up -d      # drop-in mode
```

The first start downloads about 600 MB. Subsequent starts take less than a minute. Each
start downloads the newest images of AsapDB's `main` branch if yours are older. To build
the images from your checkout instead, for example after you changed the code, add
`--build` every time you run `up`.

When the command returns, open <http://localhost:3000>. To stop the demo and delete its
data:

```sh
docker compose -p asapdb-demo down -v
```

Also run `down -v`:

- **Before you change the Compose file, `DATABASE`, `COMPARED_SYSTEM` or the workload.**
  Otherwise the dashboard mixes the old and the new run, and can show one system's
  numbers under the other's name.
- **After `up` has failed,** for example because a port is in use.

Settings are environment variables:

- `COMPARED_SYSTEM`: the system to compare with, `prometheus` (default) or
  `victoriametrics`.
- `WORKLOAD`: the absolute path of your own
  [workload file](../docs/api-reference/formats/workload-file.md), with PromQL queries.
  The default is [`quantiles-by-region.json`](quantiles-by-region.json).
- `BACKFILL_SECONDS`: how many seconds of past samples both systems get before the
  comparison starts, 10 by default. For your own workload, use more than the longest
  window of its queries, e.g. 660 for `[10m]`.
- `CPUS`, `MEMORY`: the limit for each of AsapDB, the compared system and the database
  behind AsapDB, e.g. `CPUS=4 MEMORY=8g`. There is no limit by default.
- `DATABASE`: the database behind AsapDB in drop-in mode, `prometheus` (default) or
  `victoriametrics`.
- `LISTEN_ADDRESS`, `GRAFANA_PASSWORD`, `ASAPDB_TAG`: as in the
  [deployment](../docs/user-guide/operate/configuration.md#docker).

Use the same values every time you run `up`.

**Disk usage:** With the default workload, Prometheus writes about 13 GB per hour, and
VictoriaMetrics about 6 GB. In drop-in mode, the database behind AsapDB also stores the
data.

- Prometheus has a size limit of 20 GB, but it deletes nothing in about the first 3 hours.
  By then it can use about 40 GB.
- VictoriaMetrics has no size limit. It deletes data after one day, and can use about
  150 GB by then.

Stop the demo when you do not need it. It does not restart after a reboot.

## Components

```text
sample data ──> AsapDB          <──┐
                                   ├── the workload's queries, for the same times
sample data ──> compared system <──┘
```

- **AsapDB** runs as in `deployment/`, but in its own Compose project and without your
  settings file. The sample data cannot reach a database of yours.
- **The compared system** has its own copy of the sample data. In drop-in mode, it is
  not the database behind AsapDB.
- **The comparison** sends the queries to both systems, and measures latency and
  accuracy. It is
  [live-comparison](https://github.com/ProjectASAP/ASAPBench/tree/main/tools/live-comparison)
  in ASAPBench.
- **Grafana** shows these measurements. For the query results on the page, it sends the
  selected query to both systems itself.

| File | Content |
|---|---|
| `standalone.yml`, `drop-in.yml` | the two modes of the demo |
| `comparison.yml` | the services that the demo adds to `deployment/` |
| `systems.yml` | the differences between Prometheus and VictoriaMetrics |
| `database.yml` | the changes for `drop-in.yml` |
| `quantiles-by-region.json`, `workload.env` | the default workload and its settings |
| `comparison.json`, `architecture.svg` | the dashboard and its figure |

## Reading the dashboard

Select a query at the top. The bars show both systems' current results for the selected
query, at most 20 series. The graphs below cover all queries of the workload;
"Accuracy" has one line for each query.

**Grafana asks for the query results itself.** Each time the page refreshes, every 30 s,
it sends the selected query to both systems, so you see how long each one takes. The open
page adds a little load. All other values come from the comparison program, which also runs
when the page is closed.

- **While a panel is loading, it shows the previous result.** The two systems can therefore
  differ for a few seconds. To compare the results, use "Accuracy".
- **Queries that read precomputed results:** AsapDB refuses times between two evaluations
  ([#1315](https://github.com/ProjectASAP/AsapDB/issues/1315)). In standalone mode, its
  panel then shows an error. In drop-in mode, it shows the result and the speed of the
  database behind AsapDB.
- **Queries whose results have several labels:** the bars are sorted by the first label
  only. The order can differ between the systems and, with more than 20 series, also
  which ones are shown.

### Default workload

Four quantile queries over 200,000 series, each sent every second. Results vary with
your hardware and your workload. Measured on hosts with 56 hardware threads:

| Host and mode | Median latency | AsapDB's queries finished within 1 s |
|---|---|---|
| CPU at up to 3.0 GHz, standalone, Prometheus | AsapDB 0.7 s, Prometheus 6.9 s | 100 % |
| The same, drop-in, VictoriaMetrics on both sides | AsapDB 0.9 s, VictoriaMetrics 4.1 s | 78 % |
| CPU at about 1.8 GHz, standalone, Prometheus | AsapDB 1.5 s, Prometheus 11.3 s | 0 % |

- **AsapDB's plan:** one DDSketch per region, a compact summary from which AsapDB computes
  quantiles. AsapDB builds the sketches from raw samples at query time, once for all four
  queries. The queries arrive together and wait for the same sketches, so their latencies
  are similar.
- **Prometheus' latency rises for about 6 minutes.** It reads the samples of the last
  5 minutes to find the newest one of each series. Compare latencies after the first
  6 minutes.
- **The comparison does not send a slow query again until it has finished.** It skips the
  requests that are due in the meantime. Slow queries can affect both systems, because
  they compete for the same CPUs.

**To use another number of series,** copy
[`quantiles-by-region.json`](quantiles-by-region.json), change `series_count` and
`rows_per_second` in the copy to the same number, and set `WORKLOAD` to its absolute path.
Use 100,000 if AsapDB does not finish its queries within the 1 s interval on your host. On
the host with 1.8 GHz, it then finished all of them in standalone mode.

### Measurements

- **CPU cores, Memory:** the values that each system reports about itself. Memory
  includes loaded files, so it is higher than in `docker stats`.
- **Disk:** the size of each system's data folder. AsapDB keeps the raw samples that the
  queries need in memory. Prometheus and VictoriaMetrics store all raw data, and can also
  answer other queries and past times.
- **Latency:** the time until the whole result has arrived, over the last 5 minutes.
- **Queries not finished within the refresh interval:** the refresh interval is the
  query's interval in the workload file. In drop-in mode, a result from the database
  behind AsapDB counts as finished, but not in latency and accuracy.
- **Samples not ingested:** the samples of the last 2 minutes, compared with the rate in
  the workload file. The graph starts 3 minutes after a start or restart. It stays empty
  for a workload with a histogram, or with a metric without a number of series.
- **Accuracy:** the results of both systems for the same time. A series that AsapDB did
  not return counts as 0 %. The compared system is the reference, but not always exact:
  the `rate()` and `increase()` of VictoriaMetrics differ from those of Prometheus and
  AsapDB by up to 1 % on the sample data.
  Accuracy can also drop for a moment when the compared system is overloaded, because it
  then misses samples or shows them late.

In drop-in mode, AsapDB's CPU, memory and disk include the database behind it.
VictoriaMetrics uses more memory on a host that has more, unless you set `MEMORY`.

To list failed queries, and those answered by the database behind AsapDB (`forwarded`):

```sh
docker exec asapdb-demo-monitoring-1 wget -qO- http://comparison:9100/metrics | grep comparison_requests_total
```

### Known limitations

- **Queries over a longer time than `BACKFILL_SECONDS`, just after the start.** AsapDB
  refuses some of them, and its results for others, such as `rate()`, are too low
  ([#1318](https://github.com/ProjectASAP/AsapDB/issues/1318)).
- **After a restart of AsapDB,** results can be wrong until the queries no longer need
  samples from the downtime.
- **On a busy host,** a system may not take in all samples in time. The graph "Samples
  not ingested" shows the missing samples, and so does the log of the generator:
  `docker logs asapdb-demo-sample-data-1` for AsapDB, `asapdb-demo-compared-data-1` for
  the compared system.

### Differences from a deployment

- **No waiting for late samples.** By default, AsapDB waits 15 s for them, and
  VictoriaMetrics hides the newest 30 s. Both are 0 here, so that latencies are
  comparable.
- **The comparison asks for the time 7 s ago,** the same for both systems. A busy
  VictoriaMetrics makes its newest samples visible to queries a few seconds late.
- **Shorter retention of raw samples in AsapDB,** to use less memory: 12 s longer than
  the queries need, instead of 60 s (`storage.extra_retention_ms`).
