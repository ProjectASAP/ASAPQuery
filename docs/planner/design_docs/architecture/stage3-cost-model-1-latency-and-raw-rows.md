# Stage 3 under cost model 1: latency targets and raw-row reads

Cost model 1 selects the cheapest plan per second. This document describes
two parts of it: how selection respects latency targets, and what reading
and keeping raw rows costs. It follows the stage-doc order: components, then
the algorithm, then the code interface.

## 1. Components

### 1.1 Latency targets

| Target | Where it is stated | What it bounds |
|---|---|---|
| A query's `max_latency_ms` | `QueryRequirements::max_latency_ms` | the query's predicted query execution `l_q` (the report's `query_execution_ms`) |
| A group bound | `QueryWorkload::group_latency_bounds` | the group's latency, Graham's bound of its schedule (below) |
| A round | each clock of repeating queries (`RepetitionInterval`) | the round's query-time work fits its interval on the free cores |

Inputs that shape the bounds:

- **Dependencies.** A query that reads a free variable an upstream query binds starts
  after that query returns (`ParsedWorkload::query_dependencies`). They come
  from the free variable table only; a workload has no other way to state them.
- **Cores.** `DataPlaneExecution::cpu_cores`: the cores the data
  plane's ingest, precompute and query work share. Without it, a group bound
  holds its critical path only and rounds are not checked.
- **Request floor.** `DataPlaneExecution::request_latency_floor_ms`: the least
  query execution of any request (dispatch, scheduling, returning the answer).

Example: q0 binds `$A`, q1 reads `m{a=~"$A"}`, `GROUP (q0, q1) LATENCY <= 50ms`
on 2 cores. q1 depends on q0. The group's critical path is `l_0 + l_1`.

### 1.2 Raw-row reads

| Read | Measured entry (`MeasuredOperationCosts`) | What it costs |
|---|---|---|
| Without predicates, by a query-time `Scan` or from raw rows kept at ingestion time | `OperatorCost::repeated_read` | its rows, plus building the columns of the rows new since the last read, once per source for the read that builds the most |
| With predicates, by a query-time `Scan` | `OperatorCost::filtered_read` | the rows it keeps, the series it goes through, and a fixed cost per read |
| Any read, latency | `repeated_read` / `filtered_read` `speedup`, `MeasuredOperationCosts::query_time_speedups` | work split over threads finishes sooner than its CPU |

Data and deployment facts these read:

- `SourceFacts::distinct_series_in_window`: distinct series with a row in a
  window; default, rows spread evenly over the series held.
- `CostInputs::series_key_columns`: per table, the columns that identify a
  series in the store. A scan selects series only by predicates (and a
  free variable's key selection) on those columns; any other predicate filters every
  row of the window read.
- `DataPlaneExecution::bytes_per_cached_label_column` and
  `extra_raw_data_retention_ms`: the memory raw rows kept for repeated reads
  take, per row and label column, and how much longer than a plan asks the
  data plane keeps them.

Without these inputs every cost is as before, except one: an IN-list of
literals, or a free variable's bound values compared in a scan, costs at most 3
comparisons per row (1 + 3 × 2.4 = 8.2 ns), since the executor looks each
row up in a hash set; before, it cost 1 + 2.4 ns per listed value.

## 2. Algorithm

### 2.1 A group's latency

In one round scenario (every query that is no alternative, with one
alternative of each exclusive choice), a group's latency is Graham's bound:

$$ L_G = CP + \frac{W}{P - B} $$

- $CP$: the longest chain of query executions along the dependencies among
  the group's queries (`dependency_chains`);
- $W$: the query-time work of the nodes any of them reaches, each once, plus
  each request's fixed cost;
- $P$: `cpu_cores`; $B$: the cores ingestion-time work keeps busy
  (refreshes and decoding arriving rows).

The group's value is the largest over its scenarios (`round_scenarios`). A
dependent asked in a fraction of the rounds counts in full: the bound must
hold in the rounds where it runs. Without $P$, $L_G = CP$; with $P \le B$,
no group finishes.

### 2.2 Best effort

Selection runs in stages (`latency_search`):

1. **Unmeetable targets.** For each target, the least value any plan
   reaches. A target whose least is above it is unmeetable; its limit is
   relaxed to that least plus `ALLOWED_ABOVE_LEAST_LATENCY` (1 %).
2. **Meetable targets** are held as rows; group rows get breakpoints on the
   background cores $B$.
3. **Conflicts.** When the targets cannot hold together, the plan has the
   least summed excess over the meetable targets, then over the relaxed
   unmeetable ones.
4. **Cost.** Under all of those, the cheapest plan.

Each solve's plan is accepted on its own predicted values (the values the
report gives), not on the solver's; a target it breaks adds rows or a cut.
The report lists each target the plan is predicted to exceed
(`ExceededLatencyTarget`).

### 2.3 Read lengths

What a query-time node reading raw rows costs depends on how far back its
selected readers read. Two mechanisms make the selection's cost equal what
`plan_cost` charges the plan it builds:

- an unshared `Scan` (lifetime `None`) has one reader per context, so its
  read is on that reader's edge; each reader may stream its own copy;
- a shared `Scan` (lifetime `OneEvaluation`) and a query-time `TimeShift` or
  chain that forwards raw rows have one execution per length their readers
  may need; at most one is selected, and only where a selected reader needs
  exactly that length.

A semi- or anti-join with a free variable reads what its readers read but outputs
only the rows the free variable selects, so it is no forwarding node. Its free variable's key
selection is pushed into an unshared scan below it.

## 3. Code interface

| Item | Crate | Role |
|---|---|---|
| `select_plan(physical, entries, LatencyTargets { group_latency_bounds, query_dependencies }, data, cost_inputs, final_results_cache)` | `asap-stage3-plan-selection` | selection under the targets |
| `run_planning_over(&ParsedWorkload, models, settings, until)` | `asap-planner` | the stages over a workload with its free variables, group bounds and dependencies |
| `ParsedWorkload::query_dependencies()` | `asap-types` | dependencies from the free variable table |
| `LatencyLimit`, `ALLOWED_ABOVE_LEAST_LATENCY`, `group_latency_ms`, `group_latencies`, `exceeded_latency_targets` | `asap-cost` | the one rule for "within a limit", and the report's values |
| `SelectedPlanReport::exceeded_latency_targets` | `asap-planner` | targets the plan is predicted to exceed; `IntentPlan::latency_target_name` names them by the intent's ids |
| `TimeIndexedPlan::forwards_what_it_reads` | `asap-types` | which nodes forward the rows they read |
| `OperatorCost::repeated_read`, `OperatorCost::filtered_read`, `MeasuredOperationCosts::query_time_speedups` | `asap-cost` | measured raw-read costs |
| `DataPlaneExecution::{cpu_cores, request_latency_floor_ms, bytes_per_cached_label_column, extra_raw_data_retention_ms}`, `CostInputs::series_key_columns`, `SourceFacts::distinct_series_in_window` | `asap-cost`, `asap-types` | the inputs of section 1 |
