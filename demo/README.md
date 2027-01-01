# Demo: AsapDB next to Prometheus or VictoriaMetrics

Runs AsapDB and another system on the same data and the same queries, and
shows in Grafana what each costs, how fast it answers, and how close the
answers are.

```sh
docker compose -f demo/standalone.yml up -d --build   # AsapDB alone, compared with Prometheus
docker compose -f demo/drop-in.yml up -d --build      # AsapDB in front of a database, compared with Prometheus
```

Open <http://localhost:3000>. To stop and delete the data, run the same
command with `down -v` instead of `up -d --build`.

| Setting | Default | Meaning |
|---|---|---|
| `COMPARED_SYSTEM` | `prometheus` | The system to compare with: `prometheus` or `victoriametrics` |
| `WORKLOAD` | the quickstart's workload | Your own [workload file](../docs/api-reference/formats/workload-file.md), by its absolute path. It needs PromQL queries. |
| `CPUS`, `MEMORY` | no limit | The same limit for AsapDB, for the compared system and for the database behind AsapDB, e.g. `CPUS=2 MEMORY=4g` |

The settings of [`deployment/`](../deployment/) work too, such as `DATABASE`
for `drop-in.yml`. Three things to know:

- Set the same values for `down` as for `up`. When you change from one file or
  system to another, add `--remove-orphans` to `up`.
- After you edit the workload file, restart what reads it: `docker compose -f
  demo/standalone.yml restart asapdb sample-data compared-data comparison`.
- `SAMPLE_DATA=0` stops the data of the compared system too. Send your samples to
  the deployment, as without the demo, and the same samples to the compared
  system at `http://localhost:9091/api/v1/write`.

## What runs

```text
sample data ──> AsapDB  <──┐
                           ├── the workload's queries, at the same moment
sample data ──> compared <─┘
```

- **AsapDB** is the normal deployment from `deployment/`. The demo changes one
  setting: AsapDB does not wait for late samples (see below).
- **The compared system** (`prometheus.yml` or `victoriametrics.yml`) has its
  own copy of the same sample data. It is not the database behind AsapDB in
  drop-in mode. It also starts alone:
  `docker compose -f demo/prometheus.yml up -d`.
- **The comparison** (`comparison.yml`) sends the queries, measures both
  systems, and adds the dashboard `comparison.json`. The program is
  [live-comparison](https://github.com/ProjectASAP/ASAPBench/tree/main/tools/live-comparison)
  in ASAPBench. It reads each container's CPU, memory and volume sizes from
  Docker, the same way for both systems, so it gets the Docker socket. Do not
  run the demo where that is a problem.

## Reading the dashboard

- **Cost in drop-in mode** counts the database behind AsapDB on AsapDB's side:
  you run both. VictoriaMetrics takes memory according to what it may use, so
  without `MEMORY` its number depends on the machine.
- **The cost of an `EXISTING_DATABASE` is missing.** It runs outside the demo, so
  the dashboard shows AsapDB's own cost only.
- **The first two minutes** do not count. AsapDB refuses most queries until it
  has the data of their whole window, while the compared system answers from the
  part it has. The two start to get data at slightly different moments, so the
  first answers also differ.
- **Neither system waits for late samples here**, so that their latencies compare:
  AsapDB waits 15 s by default, and VictoriaMetrics hides the newest 30 s. Both
  are set to 0 in the demo, and only there. A sample that arrives after AsapDB
  has finished its time window is missing from AsapDB's answers.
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
