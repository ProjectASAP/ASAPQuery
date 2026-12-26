# Cost Terms From Calibration

**Status:** Sections 1 and 2 implemented, in `plan_cost` and Stage 3's
selection. The other two costs, a fixed CPU per refresh run and a
per-request time left after the priced work, were regressed first against
the states each refresh writes and each request reads from views: neither
tracks them (R² 0.04 and 0.02 over the calibration's groups and queries),
so no term is added for them.

**Audience:** Implementers of the cost model (`asap-cost`) and of
deployment calibration (`tools/planner/calibration_gate/`).

A calibration of a data plane against the planner's predictions (the C10
gate of `stage3-lowest-mean-latency.md`, section 6.2) found costs the
cost inputs cannot express. This document adds them, one section
each: the components (what is measured and what it means), the algorithm
(how the cost model charges it) and the code interface.

## 1. Resident view windows

### Example

`demo.dashboard-heavy` at 10,000 series (`quantile_over_time(0.99,
data[1h])`, `topk(10, sum by (region, service, job) (rate(data_total[1h])))`,
`max_over_time(data[30m])`, `sum by (region, service)
(increase(data_total[1h]))`, every 15 s) keeps a 10 s DDSketch chain of
`data` for 1 h: 360 windows of 10,000 states. The planner charges every
retained window as memory, 3,880 MiB for that chain and 5,475 MiB for the
plan. The measured data plane held a working set of 570 MiB, of which
308 MB were decoded view windows, 74 of them, and 1.9 GB of view files.

The data plane keeps every window of a view in a file and a cache of
decoded windows in memory: a window enters the cache when it is written or
read, and leaves it when it was not read for an idle time (60 s by
default). The quantile reads its hour as a cover over 1 min, 5 min and
15 min levels and the 10 s chain, so each evaluation reads only the 10 s
windows at the two edges of its hour: the middle 10 s windows are read by
no one and leave memory.

### Components

- **The window cache** (`DataPlaneExecution::view_window_cache`): its idle
  time `idle_ms`. Absent: every retained window is memory and none is
  disk, as before.
- **A chain's readers**: each reader of a stored view with tumbling
  windows (`windows_readers_need`), with what it reads at time `t`:
  - `TimeRange(range)` over shifts of `offset` in all: the windows ending
    in `(t − offset − range, t − offset]`; a read of the current time only
    (`range` 0), the newest window ended by `t − offset`;
  - a `TimeRangeCover` of `range` over levels `w_0 > … > w_k`: the windows
    of this view's level that `cover_windows(t − range, t, w)` takes;
  - a reader the cost model does not follow: every retained window.
- **When it reads**: a query-time reader at each request of each query
  reaching it (its evaluation grid; a range request at each of its steps),
  each query one reader; an ingestion-time reader (a wider level built
  from this one) at each close of its own window.

### Algorithm

One reader alone needs the windows its reads reach back over retained:
its offset, its range and its request's older steps, in windows of the
view's width `w`, at least one, and one more for a read of the current
time only (`ChainReader::retained_windows`). At a time `now` on the view's
grid, the reader keeps resident those of its retained windows

- written in `(now − idle, now]`, and
- read by it at a time in `(now − idle, now]`.

Its resident windows are the mean count over one period of the reader
(the least common multiple of `w`, its period and its cover's widths;
`now` sampled at most 2,048 times), and the most.

A view retaining `N` windows keeps resident the most of its readers'
counts, and at least the windows written within the idle time of its `N`.
Every retained window is in its file. The files hold windows of
`file_span_ms` each and are deleted whole once their newest window is
`retention_margin_ms` past retention, so disk at the peak is
`⌈(retention + margin + span) ÷ w⌉` windows, and cost model 1 charges the
time average, `(retention + margin + span/2) ÷ w` (both at least `N`;
`N` when the cache describes no files). Memory is its
resident windows (the mean for the average and cost model 1, the most for
the peak) and the window being built.

The most over readers is exact when the largest reader's reads hold the
others' (readers up to the newest window, the usual case). It is below
the union when readers read disjoint windows: `max_over_time(m[5m] offset
1h)` and `max_over_time(m[5m])` every 15 s keep 24 and 20 windows; the
data plane holds both sets, 44, and the cost model charges 24. The most,
not the union, is what Stage 3's selection can charge as a linear program,
and `plan_cost` charges the same.

Examples (15 s windows, idle 60 s):

| Reader | Resident of what it needs retained |
| --- | --- |
| `max_over_time(m[5m] offset 1h)` every 15 s | 24 of 260: the 20 retained of its last minute's reads, and the 4 newest |
| `max_over_time(m[1h])` every 15 s | all 240 |
| a 1 h cover over 5 min and 15 s, at `now` = 100 h + 105 s | 23 of 245 15 s windows: 7 at the right edge, 16 at the left |
| a 5 min level built at each 5 min close | mean 7.2, most 20 of 20 |
| the current time an hour back, every 15 s | 5 of 241: the one ended by `now − 1 h`, the 4 newest |
| none | the 4 newest |

**Selection.** Stage 3 charges the same. A cached view's execution and
its $\pi_v$ charge its windows on disk (the file slack a constant per
selected view), and a variable $r_v$
per cached view holds its resident windows, charged at its memory cost
per window (in cost model 3's memory row, its bytes per window):

$$\text{(W)}\quad r_v \ge \operatorname{res}_e \cdot \mathrm{read}_e$$

for each read $e$ of $v$'s executions, an edge $y$ or a query output $z$:
$\operatorname{res}_e$ is the most any reader above the edge keeps
(`windows_readers_need` over candidates, each query reaching a
query-time reader on the edge consumer's grid one reader), and at least
the windows written within the idle time of those the read's retention
need keeps. $r_v$ costs more the larger it is, so at the optimum it is
the most over the selected reads, what `plan_cost` charges. The mean
counts are in cost model 1's objective, the most in cost model 3's memory
row. The MILP holds $r_v$ as $R_v s_v$, with $s_v \in [0, 1]$ and $R_v$
the most windows any kept read keeps, so that the solver's presolve does
not take $r_v$ for an integer column; it holds $h_v$ the same way, as a
share of its longest need.

On the dashboard above, the plan's predicted memory goes from 5,475 MiB
to 292 MiB against a measured 570 MiB working set (the rest of
which the cost model does not price: the process, raw-data panes, the
result cache of section 2).

**Limits.** Without an answer cache (section 2) a range request reads its
whole span at each request, so a reader's windows reach back its range
plus its span; a plan retaining less (a data plane caching final results)
is then charged more resident windows than it retains. Above a
pass-through reader (a `TimeShift`), Stage 3 takes
each candidate that may read there, as (R) does, and charges their most;
the plan's own readers there may keep fewer. Stage 3 also takes the
queries of a query-time execution (its rate, and a reader's read times)
from those whose memo walk reaches its group on its grid, `plan_cost` from
those reaching its node in the plan: they differ when a query reaches the
group but the plan answers it another way. Example: an approximate
`quantile_over_time(0.9, m[5m])` reading a KLL chain through a merge, and
the exact median of the same window as a 1 h range on the same grid,
answered from raw rows; both reach the merge's group, so Stage 3 runs the
merge at the range's 241 steps too and charges 1,256/s more than
`plan_cost` (485,519/s against 484,263/s;
`the_objective_is_the_plan_cost_when_a_query_reaches_a_group_it_reads_another_way`,
ignored). Neither difference is closed by construction: closing them
needs each query's own reads in the selection's rates, which are not
linear in them (a node shared by queries runs once per distinct
evaluation time). The debug check in `select_plan` reports either.
Cold windows
read back are not charged their decode CPU: at steady state a periodic
reader reads only resident windows.

### Code interface

`crates/core/planner/asap-cost/src/model.rs`:

```rust
pub struct DataPlaneExecution {
    pub ingest_threads: Option<u32>,
    pub precompute_threads: u32,
    pub query_threads: u32,
    pub allowed_lateness_ms: u64,
    pub max_thread_utilization: f64,
    pub ingest_work_at_refresh: bool,
    /// The data plane's cache of decoded view windows; `None` (default):
    /// every retained window is memory.
    pub view_window_cache: Option<ViewWindowCache>,
}

pub struct ViewWindowCache {
    /// Milliseconds after its last write or read at which a window leaves
    /// memory.
    pub idle_ms: u64,
    /// The most bytes of decoded windows the cache holds; `None`: no bound.
    pub max_bytes: Option<u64>,
    /// The span of windows one file holds, deleted whole; 0: each window
    /// on its own.
    pub file_span_ms: u64,
    /// How long past its retention a window is kept before its file may be
    /// deleted.
    pub retention_margin_ms: u64,
}
```

In JSON: `"data_plane_execution": {"view_window_cache": {"idle_ms": 60000}}`,
with `max_bytes`, `file_span_ms` and `retention_margin_ms` optional.

`crates/core/planner/asap-cost/src/node/usage/mod.rs`: under the cache an in-memory
ingestion-time view's node charges its windows in files (retained, plus
the file slack) as disk and its
window being built as memory, and reports `cached_windows:
Option<CachedViewWindows { bytes_per_window, stored_bytes_per_window,
width_ms, retained }>`: decoded bytes per window for what the cache holds,
and the bytes per window in the view's files (its states at the measured
`stored_bytes_per_state`, else the decoded bytes) for disk, disk writes and
cold reads.

`crates/core/planner/asap-cost/src/plan/resident_windows.rs`: `ChainReader { read:
WindowRead, times: ReadTimes }` with `retained_windows(width_ms)`;
`reader_resident_windows(width_ms, idle_ms, reader)`,
`written_resident_windows(width_ms, retained, idle_ms)` and
`view_resident_windows(width_ms, retained, idle_ms, readers)`, each
`(mean, most)`. `plan_cost` charges each cached view
`view_resident_windows` of its readers (`resident_view_windows` in
`crates/core/planner/asap-cost/src/plan/cost.rs`).

`crates/core/planner/asap-stage3-plan-selection/src/resident_windows.rs`:
`resident_reads(...) -> Vec<ResidentRead>`, the windows each read keeps
(`ExecutionCosts::resident_reads`, with `per_resident_window` per view);
`crates/core/planner/asap-stage3-plan-selection/src/milp/retention.rs`:
`resident_window_terms` ($r_v$ and (W), in both MILPs) and
`resident_windows_quantity` (a selection's, in
`selection_cost_per_second`).

### Tests

| Test | Checks |
| --- | --- |
| `resident_windows` unit tests (`asap-cost`) | the six examples above, and the most of two readers |
| `c11_a_window_cache_keeps_only_recently_read_windows_in_memory` (integration) | with the cache, the offset chain's memory falls below a fifth and every retained window is disk; without it, as before |
| `the_objective_is_the_plan_cost_with_a_window_cache` (integration) | the MILP's optimum is `plan_cost` with the cache: an offset and a recent reader of one chain, a 1 h quantile, a 1 h range |
| `a3_under_a_window_cache_the_memory_limit_counts_resident_windows` (integration) | cost model 3's memory row is the plan's peak: a limit at it keeps the chain, one byte below selects the raw read |

## 2. Kept query results

### Example

`seed-862` workload 01 at 10,000 series: nine queries, four of them every
1 s (`avg by (region, service, job) (quantile_over_time(0.99, data[100s]))`
and others). The measured data plane held 0.81 GB of query-time results
(the outputs of query-time nodes computed once per evaluation time and
shared by the queries at that time, kept 60 s after it) and 79 MB of
answers (each query's final answer per evaluation time, kept so a range
request computes only its new steps). The planner charged a query-time
result only while it is computed: the plan was predicted at 2,563 MiB
against a 5,122 MiB working set.

`demo.dashboard-heavy` at 10,000 series with each query as a 1 h range
at 15 s steps (241 steps) every 15 s: the data plane answers each
request's 240 older steps from the answers it kept and computes only the
newest. The planner computed all 241 steps of every request, and read
the whole 2 h of windows (section 1).

### Components

- **Kept query-time results**
  (`DataPlaneExecution::kept_query_time_results`): `retention_ms` after its
  evaluation time a result is kept, `max_bytes` optional. A query-time
  `OneEvaluation` node's output is kept for every evaluation time on its
  grid within the retention.
- **Answer cache** (`DataPlaneExecution::answer_cache`): answers are kept
  as far back as the plan's evaluations read (its longest retention) plus
  `retention_margin_ms`; `max_bytes` optional. Each query keeps an answer
  per evaluation time on its grid within that horizon, and a range request
  computes only the steps the request before it did not.

### Algorithm

- Kept results: per evaluation time within `kept` ms on a grid of
  `period`, `kept / period + 1` of them on average (`kept_per_grid`). A
  query-time `OneEvaluation` node keeps that many of its output, at its
  readers' grid, in its own memory and cost (the node's cost function,
  `NodeResourceUsageAndCost::kept_result_bytes`); a query keeps that many
  answers, each its root's output, over the plan's longest retention plus
  the margin, at its evaluation grid. A pool past its `max_bytes` holds
  `max_bytes` (`held_by_bounded_cache`), each node's or query's share
  dropped. Memory, average and peak; under cost model 1, at the memory
  unit cost.
- Steps computed: a range request at `t` evaluates its steps back from
  its end, `t − j · step` (the request is `[t − span, t]` at `step`, as a
  dashboard sends it), and the data plane keeps answers by evaluation
  time. A request finds kept only the steps of a request a whole number
  of steps earlier, the one `lcm(interval, step)` before, so it computes
  `lcm(interval, step) / step` new steps, at most `steps`
  (`steps_computed_per_request`): every 15 s at 15 s steps 1, every 20 s
  4, every 10 s 2. With an answer cache, `plan_cost` and Stage 3 count
  each query's steps on the range it computes (`computed_range`, a span of
  that many steps less one): its rate, the rate of a query-time node run
  per evaluation (`executions_per_second`, also for a materialized
  context), its per-step fees, its latency's step rounds (`step_rounds`,
  which also averages a fractional mean) and the windows its steps read.
  The entry itself is not rewritten: its retention, evaluation grid and
  request times are the user's.

**Selection.** Stage 3 charges the same:

- each execution's kept results are in its own cost, from the node's cost
  function at its context's grid. Under a bound $B$ the pool holds
  $\min(S, B)$ of $S = \sum_e k_e x_e$: a variable $t \ge S - M b$, $t \ge
  B b$ ($b$ binary, $M$ the largest $S$ less $B$) is charged in place of $S$;
- each query output's answers are on the execution answering it
  ($z_{q,e}$): $a_e ((H + m)/p_q + 1)$ bytes, $a_e$ its output bytes, $p_q$
  the query's period, $m$ the margin and $H$ the plan's longest retention,
  a variable with $H \ge h_v$ for every $h_v$. $H z_{q,e}$ is $w_{q,e} \ge H
  - \bar H (1 - z_{q,e})$, $w \ge 0$, $\bar H$ the largest retention any
  read needs. Under a bound, $\min$ as above;
- the queries' rates and steps are on `computed_range`; their contexts,
  grids and retention needs are the queries' own.

Each of $t$, $w$ and $H$ costs more the larger it is, so at the optimum
$t$ is the pool's $\min$, $w_{q,e} = H z_{q,e}$ and $H$ the longest selected
retention: the optimum is `plan_cost` of the selected plan. In debug
builds `select_plan` checks it after each solve, against `plan_cost` of
the plan it built: under cost model 1, the MILP's optimum plus the
request overhead against the plan's cost per second, within 1e-6; under
cost model 3, the MILP's mean query latency against the plan's latencies
weighted by each query's evaluations per second, within 1e-6 (of 1 ms at
least), as `lowest_mean_latency_exactness` checks on every snapshot
workload. Cost model 3's memory and disk rows are limits, not the
objective, and are not checked: a limit row's variables (the most raw
data per source, the resident windows, the pools) are only bounded
below, so the row's value at the optimum is at least the plan's, and
equal to it only where the limit binds or the lexicographic memory solve
minimises it. Cost model 3's memory row has the same terms in bytes.

Examples: answers of a query every 15 s kept 1 h 1 min: 245. A 1 h range
at 15 s steps every 15 s computes 1 step, every 20 s 4, every 10 s 2,
every 5 min 20, every 2 h all 241.

On the memory gate with sections 1 and 2 (idle 60 s; results kept 60 s,
at most 1 GiB; answers kept 60 s beyond the retention, at most 256 MiB, as
the measured data plane defaults): 16 of 22 rows within 1.5x, from 0 on
`main`. `seed-862` 01 at 10,000 series 2,563 → 3,798 MiB (working set
5,122), the dashboard's range case 4,227 → 656 MiB (595).

**Limits.** The answer bytes are a query's output edge bytes, not the
data plane's encoding of an answer; Stage 3 takes the answering
execution's output over its baseline inputs, `plan_cost` the plan's.
Below a `TimeShift` anchored with `@ end()` or `@ start()` that is not
at an evaluation time, `plan_cost` takes a node's grid as Stage 3's
anchored context has it, the gcd of the anchoring queries' request
times, so a kept result there (and a cover's windows) count the same on
both sides. Several steps on one schedule count whole offsets (a
fractional mean among them counts its whole steps), on both sides alike.
Under a bound on the kept results,
an execution keeping some is not left out for its lifetime twin, and
the greedy bound counts it without them.

### Code interface

`crates/core/planner/asap-cost/src/model.rs`:

```rust
pub struct DataPlaneExecution {
    pub ingest_threads: Option<u32>,
    pub precompute_threads: u32,
    pub query_threads: u32,
    pub allowed_lateness_ms: u64,
    pub max_thread_utilization: f64,
    pub ingest_work_at_refresh: bool,
    pub view_window_cache: Option<ViewWindowCache>,
    /// Query-time `OneEvaluation` outputs kept after their evaluation time;
    /// `None` (default): only while computed.
    pub kept_query_time_results: Option<KeptQueryTimeResults>,
    /// Each query's answer per evaluation time; `None` (default): none
    /// kept, every step computed.
    pub answer_cache: Option<AnswerCache>,
}

pub struct KeptQueryTimeResults {
    pub retention_ms: u64,
    pub max_bytes: Option<u64>,
}

pub struct AnswerCache {
    pub retention_margin_ms: u64,
    pub max_bytes: Option<u64>,
}
```

`crates/core/planner/asap-cost/src/plan/kept_results.rs`: `kept_per_grid` (an `f64`),
`held_by_bounded_cache`, `steps_computed_per_request` (an `f64`),
`computed_range(entry, answer_cache)`. `asap_types`:
`RangeEvaluation::mean_evaluations_per_request`. `asap_cost`:
`step_rounds(steps: f64, query_threads) -> f64`; `computations` and
`context_executions_per_second` take the answer cache.
`crates/core/planner/asap-cost/src/node/usage/mod.rs`: `NodeResourceUsageAndCost::kept_result_bytes`,
a query-time `OneEvaluation` node's kept results, in its memory and cost.
`plan_cost` bounds that pool and adds the answers.

`crates/core/planner/asap-stage3-plan-selection/src/milp/kept_results.rs`:
`kept_result_terms` ($t$, $b$, $H$, $w_{q,e}$ and their rows, in both
MILPs) and `kept_results_quantity` (a selection's, in
`selection_cost_per_second`), over `ExecutionCosts::{kept_result_bytes_per_execution,
answer_bytes_per_execution, per_kept_byte}`.

### Tests

| Test | Checks |
| --- | --- |
| `kept_results` unit tests (`asap-cost`) | the counts above |
| `c12_an_answer_cache_keeps_an_answer_per_evaluation_time` (integration) | 37 answers at 60 s of margin over 300 s of retention every 10 s, the bytes of six more for another minute |
| `c13_a_range_request_computes_only_its_new_steps_with_an_answer_cache` (integration) | a 241-step range every 15 s costs a 241st of its query work |
| `c14_a_range_request_reuses_the_steps_of_the_request_a_whole_number_of_steps_before` (integration) | every 20 s, 4 steps: 60.25 times less query work |
| `the_objective_is_the_plan_cost_when_a_range_computes_fractional_steps` (integration) | the optimum is `plan_cost` every 20 s, every 10 s (2 steps on a 5 s grid), and below `@ end()` |
| `a_query_time_node_runs_at_the_steps_a_request_computes` (`asap-cost`) | a node run per evaluation counts the computed steps; one kept across evaluations, once per request |
| `the_objective_is_the_plan_cost_when_a_query_reaches_a_group_it_reads_another_way` (integration, ignored) | the known gap above, 1,256/s |
| `the_objective_is_the_plan_cost_on_shared_readers_and_anchored_results_with_caches` (integration) | an instant and a range reading one chain; shared `@ end()` and `@ start()` subtrees |
| `the_objective_is_the_plan_cost_with_result_and_answer_caches` (integration) | the MILP's optimum is `plan_cost` with the caches, unbounded and bounded below what they keep: a shared query-time scan, a 1 h range every 15 s, an offset 1 h range |
