# Three-arm runner for ASAPQuery's random workloads

The comparison harness. `$ASAPQ_BENCH` (this repository's `eval/`) is the working
directory (see `../README.md`). Paths that start with `../` are relative to this
directory (`eval/harness/`); the others are relative to `$ASAPQ_BENCH`.

Arms, on the same data and query schedule:

- `prometheus`: Prometheus 3.5.0 alone.
- `asapquery`: ASAPQuery's `query_engine_rust` (ASAPQuery at tag `legacy-asapquery-dec-24-2026`) with the
  workload's archived pilot plan (`workload-NN-pilot/{streaming,inference}_config.yaml`),
  forwarding what it cannot answer to its own Prometheus.
- `backend`: `asapdb serve` installing ASAPPlanner's plan
  (per-query `InstallablePlan`s from the backend's own control plane, merged
  by `merge_plans.py`), with its own Prometheus for forwards.

Data: ASAPQuery's `paced_feeder`, with the table ASAPQuery renders from the
manifest (`random_workload_artifacts.paced_feeder_table`), seed 862, one feeder per
sink, real time (1 s of event time per second). `--label0` scales the series count.

```sh
export CARGO_TARGET_DIR=${CARGO_TARGET_DIR:-target}
../scripts/build.sh                           # feeder, engine, backend, converter
python3 prepare.py --set seed-862 --workload workload-01 --label0 5 \
    --out ../prep/seed-862.workload-01.s1000  # 4*5*10*5 = 1,000 series
python3 run.py --prep ../prep/seed-862.workload-01.s1000 --out ../runs/w01 --rounds 3
python3 report.py --prep ../prep/seed-862.workload-01.s1000 --run ../runs/w01
```

`run.py` runs the arms one after another (`--concurrent` runs them at once
on one feed start). Each arm: start its processes, feed from an aligned start
S for (longest lookback + rounds x longest interval), and send every query
at each evaluation time on its own interval grid from S + longest lookback,
`DELAY_S[arm]` after the evaluation time.

Targets: accuracy_sla 0.95 -> max_error 0.05, failure probability 0.3. The
backend plans with `raw_data_retained = false` and
`query_time_results_retained = false`, cost model 1 at the AWS Fargate
preset. Exact is the Prometheus arm's answer at the same offset from S.

## Rerunning only the backend arm

The feed (table, seed 862) and the schedule (offsets from the aligned feed
start) are fixed, so a later backend arm compares against an earlier run's
Prometheus and ASAPQuery arms:

```sh
python3 prepare.py --set seed-862 --workload workload-01 --label0 5 \
    --out ../prep/seed-862.workload-01.s1000 --backend-only   # re-plan after a re-pin
python3 run.py --prep ../prep/seed-862.workload-01.s1000 --arms backend --out ../runs/w01-backend2
python3 report.py --prep ../prep/seed-862.workload-01.s1000 --run ../runs/w01 \
    --arm-dir backend=../runs/w01-backend2/backend
```

`prepare.py` declares `data` non-negative (`values_non_negative`,
ProjectASAP/ASAPPlanner#780; its values are Pareto) only when the backend's
pinned Planner has it.

# ASAP data plane vs VictoriaMetrics

Two arms under test, one reference, on the same feed and query schedule:

- `asap`: `asapdb serve` alone, without an `existing_database` (no Prometheus
  beside it), installing ASAPPlanner's joint plan (`prep/.../backend/plan.json`).
  A query the plan cannot answer is refused, never forwarded.
- `victoriametrics`: VictoriaMetrics single-node `v1.156.0` (the latest release, pinned with its
  sha256 in `../scripts/fetch_binaries.sh`), **no stream aggregation** (no
  `-streamAggr.config`), fed by the same paced feeder over Remote Write
  (`/api/v1/write`) and queried with `/api/v1/query` at the same evaluation
  times. Explicit flags (`run.py: VM_FLAGS`): `-retentionPeriod=1d`,
  `-search.latencyOffset=5s` (1 s below the 6 s query delay, so a query is
  answered at its own evaluation time, as on the other arms; the 30 s
  default would shift it 30 s back), `-search.maxQueryDuration=120s`
  (Prometheus' 2m), raised sample caps. Caches are left at their defaults
  (rollup result cache with `-search.cacheTimestampOffset=5m`,
  `-memory.allowedPercent=60`, instant-rollup cache only for windows over
  `-search.minWindowForInstantRollupOptimization=3h`); every effective flag
  is recorded in `<run>/victoriametrics/vm_flags.json`.
- `prometheus`: Prometheus 3.5.0 alone, the exact reference for accuracy
  (now with `--query.max-samples` raised so 1 h windows over many series
  are answered).

Every query is sent 6 s after its evaluation time on every arm (decided
for the comparison; `QUERY_DELAY_S` changes it for all alike; VM's latency offset follows
as delay - 1 s). VictoriaMetrics makes a received sample searchable up to
~1-2 s later; at 3 s a loaded host could miss the newest second, which
showed up as a difference from Prometheus at that evaluation.

Accuracy: the `asap` arm is checked against Prometheus (5% target, failure
probability 0.3). VictoriaMetrics is reported for performance; its answers'
difference from Prometheus is recorded (`max_rel_diff_vs_prometheus`) but
is **not** treated as an error: MetricsQL's `rate`/`increase` do not
extrapolate to the window's edges as PromQL's do, so an exact VM answer
differs from Prometheus' by design.

Planning is offline: `prepare.py` times `asapdb plan` on the
joint workload (wall seconds, CPU core-seconds and peak RSS from `wait4`,
`backend/plan_joint_summary.json`) and `comparison_table.py` prints it as a
separate one-time line; it is never in an arm's CPU or RSS. Planning enforces
the accuracy guarantees unless `IGNORE_ACCURACY_GUARANTEES=1` (the earlier MVP
runs ignored them). `prepare.py` writes the `PlanningWorkload` itself in
ASAPPlanner main's format (`fixed_interval_at` demand, `column_signs`);
`WORKLOAD_EMITTER=converter` uses the older example binary.

Workloads: seed-862 `workload-01..03`, and `eval/dashboard-heavy`
(`../workloads/dashboard-heavy.json`: `quantile_over_time(0.99, data[1h])`,
`topk(10, sum by (region, service, job) (rate(data_total[1h])))`,
`max_over_time(data[30m])`, `sum by (region, service) (increase(data_total[1h]))`,
every 10-15 s). Its ingest phase is the longest window (1 h) per arm.
`eval/smoke` is the same shapes with 1-minute windows, for a quick check.

Placement (one host): `run.py --arm-cores N` pins each arm's engine
processes to its own cpuset of N cores (consecutive blocks from cpu 0 in
`--arms` order; `--arm-cpus` sets them explicitly); the feeders and the
harness (scheduler + query client) run on the remaining cores, and
`compare_systems.sh` moves the monitoring stack there too. Arms run one after
another on the same feed. Each arm's cpusets are recorded in
`resources.json`. At the end of each arm, run.py saves the engine's own
`/metrics` (`engine_metrics_end.txt`: the data plane's query-time result
hits/misses/computes and backlog, VictoriaMetrics' counters), which
`comparison_table.py` prints.

```sh
SERIES="1000 10000" ARM_CORES=16 QUERY_PHASE_S=600 WORKLOADS="eval/dashboard-heavy" ../scripts/compare_systems.sh
```

`compare_systems.sh` downloads missing pinned binaries into `$BIN_DIR`, builds `paced_feeder`/`asapdb`
there when missing (from `$BACKEND_DIR`), starts the monitoring stack
(`../../deployment/monitoring`: docker compose, or `run_binaries.sh` without docker), and
for each workload runs prepare → run (`--metrics-port 19093`) → `report.py`
→ `comparison_table.py` (also into the monitoring textfile directory). `PROFILE=1`
runs `../scripts/profile_query_phase.sh` beside it. Grafana:
`http://127.0.0.1:13000/d/asap-vs-vm`.

Ports: arms prometheus 19100, victoriametrics 19500, asap 19601; monitoring
Prometheus 19090, node-exporter 19091, process-exporter 19092, harness 19093,
Grafana 13000 (`GRAFANA_PORT`).

## Range queries (a separate measurement group)

`prepare.py --range STEP_S:SPAN_S[:REFRESH_S]` (e.g. `15:3600`: 1 h span,
15 s step, refreshed every 15 s, as a Grafana panel) turns every query into a
`/api/v1/query_range` request over `[t - span, t]` sent every refresh, to all
arms alike; ASAPPlanner plans the workload with `range_evaluation
{step_ms, span_ms}` on each entry. Each request reads span + window, so the
ingest phase grows by the span. Range runs go to their own prep/run
directories (`.range-15-3600` suffix) and are reported apart
(`comparison_table.py` names the mode; report.py compares the matrices per series
and step). `compare_systems.sh` runs both groups (`MODES="instant range"`,
`RANGE=15:3600`).

## Disk

The data plane persists materialized views in `<run>/asap/asapdb-data`
(`NO_VIEW_PERSISTENCE=1` keeps them in memory only), the same disk as VictoriaMetrics'
`<run>/victoriametrics/victoria-metrics-data`. Every process' disk bytes
written and read (`/proc/<pid>/io` write_bytes/read_bytes) are recorded per
phase and shown per component; `resources.json` `storage_bytes` has each data
directory's size at the end.

## Screenshots

`../deployment/monitoring/screenshot.sh <uid> <from> <to> <out dir> [var=value]` renders a
dashboard (whole page) and each panel alone to PNG with headless Chromium
(pinned Playwright image). `compare_systems.sh` does it for `asap-vs-vm` over each
run's time range with `SCREENSHOTS=1`. The report panels read gauges written
after the run, so render with `to` at or after the report time.
