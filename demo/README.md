# Demo: AsapDB next to Prometheus or VictoriaMetrics

Runs AsapDB and another system on the same data and the same queries, and
shows in Grafana what each costs, how fast it answers, and how close the
answers are.

```sh
docker compose -f demo/standalone.yml up -d --build   # AsapDB alone, compared with Prometheus
docker compose -f demo/drop-in.yml up -d --build      # AsapDB in front of a database, compared with Prometheus
```

Open <http://localhost:3000>. To stop it and delete the data, run `docker compose
-p asapdb-demo down -v`. Stop a deployment or a quickstart first: they use the
same ports and the container name `asapdb`.

| Setting | Default | Meaning |
|---|---|---|
| `COMPARED_SYSTEM` | `prometheus` | The system to compare with: `prometheus` or `victoriametrics` |
| `WORKLOAD` | the quickstart's workload | Your own [workload file](../docs/api-reference/formats/workload-file.md), by its absolute path. It needs PromQL queries. |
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
                                   ├── the workload's queries, at the same moment
sample data ──> compared system <──┘
```

- **AsapDB** is the deployment of `deployment/` with the quickstart's sample data.
  The demo changes one setting, in `asapdb.yaml`: AsapDB does not wait for late
  samples (see below).
- **The compared system** (`prometheus.yml` or `victoriametrics.yml`) has its
  own copy of the same sample data. It is not the database behind AsapDB in
  drop-in mode. It also starts alone:
  `docker compose --env-file demo/workload.env -f demo/prometheus.yml up -d`.
- **The comparison** (`comparison.yml`) sends the queries, measures both
  systems, and adds the dashboard `comparison.json`. The program is
  [live-comparison](https://github.com/ProjectASAP/ASAPBench/tree/main/tools/live-comparison)
  in ASAPBench. It reads each container's CPU, memory and volume sizes from
  Docker, the same way for both systems, so it gets the Docker socket. Do not
  run the demo where that is a problem.

## Reading the dashboard

The page shows, from top to bottom, both systems' answers to one query, side by
side, then their CPU, memory and disk, their latency, and the error of AsapDB's
answers. At the top, select the query, and which series of its answer to show: the
first 5 at the start. The comparison records at most 20 series of an answer.
This works for every workload, because the graphs show the recorded answers.

- **Cost in drop-in mode** counts the database behind AsapDB on AsapDB's side:
  you run both. VictoriaMetrics takes memory according to what it may use, so
  without `MEMORY` its number depends on the machine.
- **Disk shows different data.** AsapDB keeps only what the workload's queries
  need, some of it in memory. The compared system keeps every sample, Prometheus
  for 15 days and VictoriaMetrics for a month, and can answer other queries and
  past times.
- **Latency can have two levels.** Queries that need the same data can share one
  result in AsapDB. The first of them at each time takes longer, and the others
  reuse its result. With four quantile queries over 27,000 series, the first took
  about 100 ms and the other three 2 to 3 ms; Prometheus took about 1 s for each.
  So look at p95 and p99 too: p50 can show only the reuse.
- **The first two minutes** do not count. Until AsapDB has the data of a query's
  whole window, it refuses some queries and answers others, such as `rate()`,
  with too low values ([#1318](https://github.com/ProjectASAP/AsapDB/issues/1318)).
  The compared system answers from the part it has.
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
- **One query runs at a time**, so that queries do not slow each other down.
  When a workload has more than fit, the dashboard counts the skipped ones.
- **p99 latency** is over the last 5 minutes. A query sent every 10 s runs 30
  times in that time, so its p99 is nearly its slowest answer.
- **The error** is measured against the compared system, which is a reference
  and not always the truth. VictoriaMetrics computes `rate()` and
  `increase()` from the last sample before the window, Prometheus and AsapDB from
  the first one in it. They differ by up to 1 % on the sample data. A system that was
  down also misses the samples of that time, which the generator does not send
  again.
- **The sample workload is small.** It shows that everything works, not how the
  systems scale. Raise `series_count` in your workload file to see that.
