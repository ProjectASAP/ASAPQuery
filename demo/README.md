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
for `drop-in.yml`. Set the same values for `down` as for `up`.

## What runs

```text
sample data ──> AsapDB  <──┐
                           ├── the workload's queries, at the same moment
sample data ──> compared <─┘
```

- **AsapDB** is the normal deployment from `deployment/`, unchanged.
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
- **The first two minutes** do not count. AsapDB refuses most queries until it
  has the data of their whole window, while the compared system answers from the
  part it has. The two start to get data at slightly different moments, so the
  first answers also differ.
- **Answers are about 20 s old.** AsapDB waits 15 s for late samples before it
  computes a window, so the comparison asks both systems for a time 20 s ago. It
  asks at multiples of the query's interval, the only times that the plan answers
  ([#1315](https://github.com/ProjectASAP/AsapDB/issues/1315)).
- **Only answers from AsapDB's plan count** as AsapDB's, in latency and in
  error. An answer from the database behind AsapDB does not.
- **The error** is measured against the compared system, which is a reference
  and not always the truth. VictoriaMetrics computes `rate()` and
  `increase()` differently from Prometheus, so they differ even when AsapDB is
  exact. A system that was down also misses the samples of that time, which the
  generator does not send again.
- **The sample workload is small.** It shows that everything works, not how the
  systems scale. Raise `series_count` in your workload file to see that.
