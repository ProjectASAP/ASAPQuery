# Demo: AsapDB next to Prometheus or VictoriaMetrics

The quickest way to try AsapDB. It starts AsapDB with an example workload and sample
data, next to Prometheus or VictoriaMetrics with the same data and the same queries.
A page in Grafana shows what each costs, how fast it answers, and how close the
answers are. For your own data, use [`deployment/`](../deployment/).

```sh
docker compose -f demo/standalone.yml up -d --build   # AsapDB alone, compared with Prometheus
docker compose -f demo/drop-in.yml up -d --build      # AsapDB in front of a database, compared with Prometheus
```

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

`DATABASE` (for `drop-in.yml`), `LISTEN_ADDRESS` and `GRAFANA_PASSWORD` of
[`deployment/`](../deployment/) work too. Two things to know:

- Set the same values every time you run `up`. When you change from one file or
  system to another, add `--remove-orphans`.
- After you edit the workload file, restart what reads it: `docker compose
  -p asapdb-demo restart asapdb sample-data compared-data comparison`.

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
- **The comparison** sends the queries to both and measures their answers. It is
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

The page shows, from top to bottom, both systems' answers to one query, side by
side, then their CPU, memory and disk, their latency and failed queries, and how far
AsapDB's answers are from the compared system's. At the top, select the query, and which series of its answer to show: the
first 5 at the start. The comparison records at most 20 series of an answer.
This works for every workload, because the graphs show the recorded answers.

- **Cost in drop-in mode** counts the database behind AsapDB on AsapDB's side:
  you run both. VictoriaMetrics takes memory according to what it may use, so
  without `MEMORY` its number depends on the machine.
- **CPU and memory are what each process reports about itself** on its `/metrics`.
  Memory is resident memory. It includes mapped files, such as the program itself,
  which the kernel can drop, so it is higher than `docker stats` shows: in one
  run 244 against 213 MB for AsapDB, and 216 against 137 MB for Prometheus. CPU
  differed by at most 0.01 cores. AsapDB's own CPU number reads a little low, by about
  0.001 cores, when it is nearly idle.
- **Disk is the space that each system's files take.** The two keep
  different data: AsapDB only what the workload's queries need, some of it in
  memory; the compared system every sample, Prometheus for 15 days and
  VictoriaMetrics for a month, so it can answer other queries and past times.
- **The default workload** is four quantile queries over 27,000 series, each asked
  every 10 s. AsapDB's plan for it is one DDSketch per region, built from raw samples at
  query time and shared by all 4 queries. It keeps no view. The first query at each
  time builds the sketches, in about 80 to 90 ms, and the other three only read them,
  in 2 to 3 ms. So look at p95 and p99 too: p50 shows only the reading.
- **The result depends on the workload**: for queries over a short window,
  Prometheus can be faster than AsapDB.
- **Wait about 10 minutes before you compare latencies.** Prometheus' latency
  rises after a start with empty data, because it reads the samples of the last 5
  minutes to find the newest one of each series.
- **Each system has its own schedule**, so a slow one does not delay the other. A
  request is skipped for a system that still works on the same query, and has no
  latency; `comparison_requests_total` counts it. Errors compare only answers for
  the same time.
- **The first answers can be wrong for queries over a longer time than
  `BACKFILL_SECONDS`.** AsapDB then refuses some queries and answers
  others, such as `rate()`, with too low values
  ([#1318](https://github.com/ProjectASAP/AsapDB/issues/1318)).
- **Neither system waits for late samples here**, so that their latencies compare:
  AsapDB waits 15 s by default, and VictoriaMetrics hides the newest 30 s. Both
  are set to 0 in the demo, and only there. A sample that arrives after AsapDB
  has finished its time window is missing from AsapDB's answers.
- **On a busy machine, the answers differ slightly.** Each system has its own
  generator, which leaves samples out when it cannot send them all within their
  interval, and says so in its log: `docker logs asapdb-demo-sample-data-1`.
- **After a restart of AsapDB**, its answers are wrong until the queries' windows
  no longer reach into the time that it missed.
- **Every query asks both systems for the time 5 s ago**, so that the newest
  samples have arrived. It asks at multiples of the query's interval, because
  AsapDB refuses some queries at other times
  ([#1315](https://github.com/ProjectASAP/AsapDB/issues/1315)).
- **Only answers from AsapDB's plan count** as AsapDB's, in latency and in
  error. An answer from the database behind AsapDB does not.
- **The latency graphs cover all queries of the workload together**, over the last 5
  minutes. With few requests in that time, p99 is nearly the slowest answer.
- **The error** is measured against the compared system, which is a reference
  and not always the truth. VictoriaMetrics computes `rate()` and
  `increase()` from the last sample before the window, Prometheus and AsapDB from
  the first one in it. They differ by up to 1 % on the sample data. A system that was
  down also misses the samples of that time, which the generator does not send
  again.
