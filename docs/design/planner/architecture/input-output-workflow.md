# ASAPPlanner input, output, and workflows

## Overview

This document is for library integrators, such as a deployment runtime, not
users submitting queries through a runtime.

ASAPPlanner is a **planning library**. Its input is a planning workload plus
the deployment's inputs: its accuracy model, cost inputs (the
cost model) and capabilities. Its output is one selected physical plan for
the workload, with every alternative it considered and why each was not
selected.

### Input fields at a glance

| Input | Fields | Required |
|---|---|---:|
| `PlanningWorkload.query_workload` | Query language and one-time/repeating query workloads | Yes |
| `PlanningWorkload.data_workload` | How the data arrives, and facts about each source | No implicit default. Set `None` when unavailable; a PromQL query with a bare instant selector needs a nonzero `sample_interval` on the metric it reads. |
| Frontend-specific dependencies (outside `PlanningWorkload`) | `SqlCatalog` for SQL | `SqlCatalog` is required for SQL lowering |
| `PlanningModels` | Accuracy evidence (`AccuracyEvidence`), `CostInputs` (cost model 1, 2 or 3, resource speed, measured operation costs), `DeploymentCapabilities` | `PlanningModels::builtin()` uses no evidence, cost model 1 with illustrative unit costs, and a deployment that supports everything |

Frontend lowering (Stage 0) and Stages 1–3 run inside the workflow; they are
not additional inputs. See [Inputs](#inputs) for the nested workload fields
and [frontend dependencies](#frontend-specific-dependencies).

### Output at a glance

| Output | Fields or contents | Meaning |
|---|---|---|
| `PlanOutput` | `plan`: the selected plan, one `PhysicalASAPDAG` (its roots in entry order, standalone scalar queries in `scalar_roots`) | The plan installed on the executor; Stage 3's `Selection` report is `run_planning`'s |
| `PlanningRun` (from `asap_planner::run_planning`) | Every stage's output: Pass 1's per-computation candidates, the selected round's Pass 2 and Stage 2 outputs (with Stage 2's pruned candidates), the selection, the selected plan, the memo after each step and a report per tumbling-window-width round | For callers that inspect or display the alternatives |

The selected plan is a planning artifact. ASAPPlanner does **not** deploy
it; downstream systems compile it, choose placement and storage, deploy state
and execute queries.

```text
PlanningWorkload + frontend dependencies + PlanningModels
                        |
                        v
     ASAPPlanner: Stage 0 → Stage 1 → Stage 2 → Stage 3
                        |
                        v
        PlanOutput: selected plan, costs and rejection reasons
```

---

## Running example: a recurring PromQL query

Suppose a dashboard evaluates `count_over_time(up[5m])` once a minute, and
`up` receives a sample every 15 seconds:

```mermaid
flowchart TD
    Q["query_workload: PromQL; repeating query count_over_time(up[5m]); every 60 s; exact; predictable"]
    D["data_workload: ingesting; up sampled every 15 s"]
    M["PlanningModels: accuracy model, cost model, deployment capabilities"]
    F["Stage 0: PromQL lowering → one OperatorNode root"]
    S1["Stage 1: exact accumulator or plain exact; tumbling windows"]
    S2["Stage 2: each summary build at query time or maintained at ingestion time"]
    S3["Stage 3: check and price every physical candidate; select one"]
    B["Deployment runtime: compile, deploy and execute the selected plan"]
    Q --> F
    D --> F
    F --> S1 --> S2 --> S3 --> B
    M --> S1
    M --> S2
    M --> S3
```

"Predictable" says the query is known in advance; it is independent of its
one-minute recurrence. Whether maintaining the count as data arrives is
cheaper than recomputing it at every evaluation is Stage 3's comparison of
Stage 2's candidates under the deployment's cost model.

For contrast, a one-time SQL query needs a catalog but need not supply data
arrival facts: `data_workload` can be `None`, and the data is then treated as
of unknown arrival with no source facts.

---

## Inputs

### `PlanningWorkload`

A frontend receives one `PlanningWorkload`. Query demand and facts about the
queried data are separate because they have different sources and update
cycles:

```rust
struct PlanningWorkload {
    query_workload: QueryWorkload,
    data_workload: Option<DataWorkload>,
}
```

| Field | Required | Purpose |
|---|---:|---|
| `query_workload` | Yes | Contains the source language and every one-time or repeating query. |
| `data_workload` | Optional | There is no automatic default: explicitly set `None` when unavailable. A PromQL or MetricsQL query with a bare instant selector needs a nonzero `sample_interval` on the metric it reads. |

#### `query_workload: QueryWorkload`

`QueryWorkload` describes query demand. It deliberately does not describe
whether source data is still arriving.

```rust
struct QueryWorkload {
    language: QueryLanguage,
    query_batch: Option<Vec<BatchEntry>>,
    repeating_queries: Option<Vec<RepeatingEntry>>,
    group_latency_bounds: Vec<GroupLatencyBound>, // default empty
    free_variables: Vec<FreeVariable>, // default empty
}
```

| Field | Required | Purpose |
|---|---:|---|
| `language` | Yes | Source language shared by every entry: PromQL, a SQL dialect, DataFusion, or Elastic DSL. It selects the frontend. A workload in several languages is several `PlanningWorkload`s, one per language, which `asap_planner` plans together (repeated `--workload`). |
| `query_batch` | Optional | Finite one-time query entries. `None` means there is no batch portion. |
| `repeating_queries` | Optional | Recurrent query entries. `None` means there is no repeating portion. |
| `group_latency_bounds` | Optional | Bounds on the summed latency of groups of queries, each `{query_indices, max_latency_ms}` (positions in the entry stream). Cost model 1 keeps each within Graham's bound of its schedule, best effort ([Stage 3 under cost model 1](stage3-cost-model-1-latency-and-raw-rows.md)); cost model 3's `lowest_mean_latency` bounds the summed latency. Example: two queries a round runs one after the other within 15 ms, `{"query_indices": [0, 1], "max_latency_ms": 15.0}`. |
| `free_variables` | Optional | The free variable table: each free variable the queries' IR reads (a `FreeVariableRelation` leaf or a `Slot::FreeVariable`), once, as `{id, domain, bound_by}`. A row free variable's domain is `Relation {schema, max_rows, expected_rows, holds_heaviest_values}`: `max_rows` is a true bound (accuracy splits a failure probability over it), `expected_rows` an estimate cost reads. `bound_by` is `Asker` or `Upstream {query_index, output_positions}`. Example: `host IN $Y`, `$Y` the top 5 hosts of query 0's column 1: `{"id": "triage.Y", "domain": {"Relation": {"schema": …, "max_rows": 5, "expected_rows": null}}, "bound_by": {"Upstream": {"query_index": 0, "output_positions": [1]}}}`. Each declared free variable must be read, and a free variable an upstream query binds is read only by later queries. |

Both entry collections may be present. `QueryWorkload::entries()` normalizes
them into one ordered stream: batch entries first, followed by repeating
entries. If both are absent, lowering produces no query roots.

##### `query_batch: Option<Vec<BatchEntry>>`

```rust
struct BatchEntry {
    query: Query,
    requirements: QueryRequirements,
    predictability: Predictability,
    invocations: u64,
    execute_at: Option<TimestampMs>,
}
```

| Field | Required | Purpose | Why it matters / example |
|---|---:|---|---|
| `query` | Yes | Raw query text in `QueryWorkload.language`. | `count(up)` determines the expression to lower and plan. |
| `requirements` | Yes | Accuracy and response-latency requirements. Defaults mean exact accuracy and unspecified latency. | An explicit ε target permits approximate candidates; the exact default does not. |
| `predictability` | Yes as a field; `Unknown` is allowed | Whether the query is ad hoc, known in advance, or unknown. `known_at` records when a predictable query became known. | A report known at 10:00 and scheduled for 11:00 could have its summary prepared before execution. `AdHoc` or `Unknown` does not establish that eligibility. |
| `invocations` | Yes, nonzero | Number of executions in this finite batch. | Ten executions can amortize one summary build differently from one execution. |
| `execute_at` | Optional | Known execution time. | The prepared case above also needs an execution time; without it no preparation window can be established. |

##### `repeating_queries: Option<Vec<RepeatingEntry>>`

```rust
struct RepeatingEntry {
    query: Query,
    demand: RepeatedDemand,
    requirements: QueryRequirements,
    predictability: Predictability,
}
```

| Field | Required | Purpose | Why it matters / example |
|---|---:|---|---|
| `query` | Yes | Raw query text in `QueryWorkload.language`. | `rate(up[5m])` determines the expression to lower and plan. |
| `demand` | Yes | A nonzero fixed interval with its evaluation phase (`fixed_interval_at`; there is no fixed interval without a phase), nonempty explicit schedule, or evidence-backed estimated rate. A fixed interval may add `requested_fraction` (the fraction of its evaluation times a request comes, in (0, 1]; omitted: every one) `exclusive_choice` (the name of a choice of which at most one alternative is requested at a time) and `alternative_index` (with `exclusive_choice`: which alternative the query is, when several queries read one choice and are asked together; omitted: the query is an alternative of its own). | A query every minute produces more expected reads over a horizon than one every hour; its phase fixes the evaluation times that tumbling-window chains must end on. A query triggered in 10% of the rounds is costed at 10% of its requests; a node shared by two alternatives of one choice, each asked at 0.5, is computed at their sum, 1.0 (they are never asked together), not at the larger 0.5; a node read by two queries of one alternative (same `alternative_index`, 0.6 each) is computed at 0.6. |
| `requirements` | Yes | Accuracy and response-latency requirements. | An exact dashboard query cannot use an approximate summary solely because it is cheaper. |
| `predictability` | Yes as a field; `Unknown` is allowed | Records whether future executions are known in advance; independent of recurrence. | Current planner code does not use this field for repeating entries; set `Unknown` if no predictability claim is available. |

##### Shared entry fields

`BatchEntry` and `RepeatingEntry` both contain `QueryRequirements` and
`Predictability`. The event time a query reads (its range and offset) is in
its query text. The nested requirement fields expand as follows:

| Structure | Field | Meaning |
|---|---|---|
| `QueryRequirements` | `accuracy` | An `AccuracyTarget`; omitted, it is `AccuracyTarget::exact()`. Set ε (and δ) when approximation is allowed. |
| `QueryRequirements` | `max_latency_ms` | An optional finite, non-negative maximum in milliseconds for one evaluation; omitted, there is no bound. Either way, a repeating query's evaluation must not take longer than its repeat interval. |
| `QueryRequirements` | `exact_bounds` | SQL only (rejected on a PromQL or MetricsQL workload); omitted, `false`. `false`: a trailing window (`ts >= now() - INTERVAL 'w'`, `BETWEEN … AND now()`, `ts < now()`) is read as `(T - w, T]` and served from views; rows exactly on a bound are not covered by the accuracy target, and the planned query carries that accuracy note. `true`: each bound keeps its openness; a closed start (`w + 1 ms`) or an open end (1 ms shift) is read from raw rows, with no plan without raw data. See [Pre-ASAP IR, TimeRange](../../../developer-guide/planner/pre-asap-ir.md#timerange). |

Frontend lowering produces one Pre-ASAP `Rc<OperatorNode>` root for each normalized
query entry. The caller must retain each root's association with its workload
entry for later recurrence and materialization planning.

#### `data_workload: Option<DataWorkload>`

`DataWorkload` describes the data being queried: how it arrives, and what
is known about each source.

```rust
struct DataWorkload {
    arrival: DataArrival,
    sources: BTreeMap<String, SourceFacts>, // key: PromQL metric (family) or SQL table
}
enum DataArrival {
    AtRest,
    Ingesting { rows_per_second: f64 },
    Mixed { rows_per_second: f64 },
    Unknown,
}
struct SourceFacts {
    series_count: Option<u64>,
    metric_type: Option<PrometheusMetricType>,
    column_signs: BTreeMap<String, ValueSign>,
    column_magnitudes: BTreeMap<String, ValueMagnitudeRange>,
    sample_interval: Option<DurationMs>,
    stream_norms: Option<StreamNorms>,
    max_distinct_per_evaluation: Option<u64>,
    max_distinct_per_group_per_evaluation: BTreeMap<String, u64>,
    distinct_values_per_label: BTreeMap<String, u64>,
    distinct_values_per_label_set: Vec<LabelSetDistinctValues>,
    rows_held: Option<u64>,
}
struct ValueMagnitudeRange {
    min_abs: f64,
    max_abs: f64,
}
struct LabelSetDistinctValues {
    labels: Vec<String>,
    distinct_values: u64,
}
```

| Field | Required | Purpose and behavior when unavailable |
|---|---:|---|
| `arrival` | Present; may be `Unknown` | Distinguishes data at rest, ingesting data, and mixed data. Ingestion-time builds are possible only for ingesting or mixed data. |
| `rows_per_second` | With `Ingesting`/`Mixed` | Rows arriving per second over all sources, used to price scans and continuous maintenance. It must be finite and non-negative. A source with no `series_count` + `sample_interval` of its own is priced at its series share of it when every source declares `series_count`, else at all of it. |
| `series_count` | Optional | Series in the source. Plan selection bounds a query's number of values `G`, and its input row count, by the series counts of the sources it reads (each branch of an `or` counted); unknown, they stay unbound. |
| `metric_type` | Optional | Declared Prometheus type (`PrometheusMetricType`): `counter`, `gauge`, `histogram`, `native_histogram` or `summary`; a counter proves samples non-negative. Never inferred from a name. A `histogram` or `summary` is keyed by its family name `foo` and supplies its series (`DataWorkload::series_facts`): `foo_bucket` (histogram) or `foo` (summary, per-series quantiles read as values), and the counters `foo_sum` and `foo_count`; any other name is looked up as is. The family entry's `metric_type`, `column_signs` and `sample_interval` apply to its series; counts, norms, bounds and `column_magnitudes` are read per series name. `histogram_quantile` reads float input as classic buckets, declared `histogram` or undeclared, and rejects a `native_histogram` or `summary`; any query reading a `native_histogram` is rejected. `rate`, `increase` or `irate` over a metric declared a gauge, and `sum`, `avg`, `quantile`, `stddev` or `stdvar` across a summary's quantile series, still plan, with a warning from the PromQL frontend (`metric_type_warnings`), which `asap_planner` reports. |
| `column_signs` | Optional; default none | The sign of each column's values (`non_negative`, `non_positive` or `unknown`), keyed by column name, e.g. `{"value": "non_negative"}` for a latency gauge. A `Scan` group's `column_signs` reads it; error contracts that need values of one sign (a relative error through `sum` or `avg`, DDSketch's relative error, Count-Min's estimates) read that. DDSketch costing reads it too: a state built from a column its producer passes on unchanged, declared `non_negative` by every source, is costed with one store instead of two. Both read it by one rule (`workload::bounds::declared_sign`): an undeclared column is `unknown`, except a PromQL counter's value, which is `non_negative` unless the counter declares another sign for it. |
| `column_magnitudes` | Optional; default none; each `0 < min_abs <= max_abs`, both finite | Bounds on the magnitude of each column's non-zero values, keyed by column name, e.g. `{"value": {"min_abs": 0.001, "max_abs": 10000.0}}` for a latency in seconds. Read per series name: a `histogram` or `summary` family's range does not apply to its `_sum`, `_count` or `_bucket` series. A DDSketch state built from a column its producer passes on unchanged from sources that all declare it is costed at the bins that range spans (over several sources, the widest range among them): the bucket indices from ⌊log_γ min_abs⌋ to ⌊log_γ max_abs⌋, at least one, for γ = (1 + α) / (1 − α), instead of an assumed range of nine decades. The same column's declared `column_signs` decides whether the sketch keeps a negative store. The deployment must ensure the range: one that is too narrow can make Stage 3 pick a finer and much larger sketch than the default range would. Any other value is an input error naming the source and column. |
| `sample_interval` | PromQL and MetricsQL; nonzero | How often each series of the metric is sampled. Bare instant selectors over it use it as their selection horizon; without it, such a query fails to lower. |
| `stream_norms`, `max_distinct_per_evaluation` | Optional | Bounds that Count-Min/Count Sketch and HLL/UnivMon guarantees are bound with. |
| `max_distinct_per_group_per_evaluation` | Optional; default empty; each bound nonzero | Distinct items one group's distinct count holds in one complete evaluation, keyed by the label (or column) whose values form the groups, e.g. `{"host": 7200}`. It applies to a distinct count over one scan of the source (no join, union or binary operator below it) whose groups are keyed by that label (alone or with others), and says nothing about a coarser grouping. The smaller of it and `max_distinct_per_evaluation` bounds the count. HLL's sparse state is exact up to `2^p / 8` items, so over such a bound its distinct count has relative error 0, failing only on a 64-bit hash collision (probability at most `n(n − 1) / 2^65`), at every precision `p` with `2^p / 8` at least the bound. |
| `distinct_values_per_label` | Optional; default empty; each count nonzero | Distinct values each label (PromQL) or column (SQL) takes, e.g. `{"host": 1000, "job": 10}`. Plan selection prices a `by (k1, k2, ...)` aggregate or summary, and a partitioned sort or limit, at the product of its keys' counts, at most the `series_count` (series, or groups of rows) of the sources it reads and the rows it reads per evaluation. Over several sources a key's counts add. No count is assumed for a key some source read does not declare: the grouping is priced at the smaller of that `series_count` and those rows. Each count must be an upper bound, counting a missing label (or a NULL) as one more value: when every key of a grouped result declares one, their product (at most the series read) also bounds `G`, which sizes per-group sketches for a whole-result target; otherwise `G` keeps its series bound, or none for SQL. |
| `distinct_values_per_label_set` | Optional; default empty; each set two or more distinct labels, its count nonzero and at most the product of its labels' declared counts | Distinct combinations a set of labels (or columns) takes together, for labels that depend on each other, e.g. `[{"labels": ["service", "endpoint"], "distinct_values": 625}]` when each of 625 endpoints is in one of 25 services. For a grouping over one source whose keys are one row's unchanged labels, the per-label product above becomes the smallest product of declared set and label counts whose labels cover the keys: `by (service, endpoint)` is 625 groups, not 25 x 625, and `by (region, service, endpoint)` at most 4 x 625. A set covering more labels than the keys also bounds them. Nothing is inferred from the per-label counts (no functional dependency is assumed). Over several sources, or for keys a join or binary operator pairs from different rows, only the per-label counts apply; a key a relabeling rewrites is not bounded by any declared set. The same bound gives `G` for a whole-result target. A count above its labels' product is an input error naming the source. |
| `rows_held` | Optional; nonzero | Rows the source holds at rest. A query-time scan reads at most these; a scan with no window above it (a SQL query without a time predicate) reads all of them. |

Every fact is declared: the planner has no clock, so a caller drops facts
that no longer hold before planning. Unavailable data facts stay unknown. Planner does not reinterpret
them as zero ingestion, zero cardinality, or a favorable distribution, and
pricing assumes no default: a scan whose source declares neither an arrival
rate (`rows_per_second`, or `series_count` with `sample_interval`) nor
`rows_held` (required when it has no window) fails planning with an error
naming the source and the missing fact.

### Frontend-specific dependencies

These inputs are supplied alongside `PlanningWorkload`, rather than nested
inside it:

| Frontend | Additional lowering inputs |
|---|---|
| PromQL | None: histogram and summary types are declared in `SourceFacts.metric_type` |
| SQL | `SqlCatalog`; single-query APIs also receive the accuracy target and optionally an explicit SQL dialect |
| MetricsQL | No catalog; the single-query API receives the query text and accuracy target directly |

They are explicit frontend function arguments, not one generic
`FrontendContext` type.

### Planning evidence inputs

**A model is planning logic; evidence is a scoped fact used by that logic.**
For example, the accuracy rules know how to combine error bounds, while a
deployment's measurement (`AccuracyEvidence`) says what error a particular
summary configuration has. The former can be provided by a built-in default; the
latter cannot be fabricated by one.

| Input | Where it enters / default | Why it matters |
|---|---|---|
| Accuracy evidence | `PlanningModels` (`AccuracyEvidence`; none by default) | Measured guarantees per summary configuration, read before the theoretical guarantee. Missing measurements leave the theoretical guarantee. |
| Cost model | `CostInputs.cost_model` (cost model 1 by default) | Turns each valid candidate's resource usage into a choice. The illustrative unit costs are not a measured deployment cost. |
| Measured cost evidence | `CostInputs.measured_operation_costs` | Measured CPU time per unit of each operator kind, at ingestion or query time, replaces the formulas for the nodes it prices (a sketch interpolated between measured sizes); the other nodes' formulas are scaled by one calibration factor fitted from the measured ones. |
| Runtime capabilities | `DeploymentCapabilities` (`supported_summaries`, `raw_data_retained`, `query_time_results_retained`, `counter_semantics`, `state_not_mergeable_across_windows`, `excluded_candidates`) | Prevents choosing a summary, raw-data scan, kept state, counter function or state merge the intended executor cannot provide, or a candidate the caller excludes. |

For example, the query `quantile_over_time(0.9, data[5m]) /
quantile_over_time(0.5, data[5m])` does not tell Planner whether the windows
are nonempty or their values strictly positive. Such domain facts help prove
that the denominator is nonzero and derive an approximation error bound;
they are not themselves the complete accuracy proof. A declared constraint or
runtime observation must cover the relevant data, not just an earlier window.

Evidence is input; a derived guarantee or rejection reason is output. Missing
facts do not establish either validity or invalidity: Planner cannot claim a
guarantee that depends on them, so Stage 3 rejects, with its reason, a
candidate whose output has no guarantee for an approximate target.

---

## Output

### `PlanOutput`

`PlanOutput` holds the selected plan, `plan`: one `PhysicalASAPDAG`, whose
`roots` answer the operator queries and `scalar_roots` the standalone scalar
queries, in `QueryWorkload::entries()` order. Its cost is
`asap_cost::plan_cost` of it. Stage 3's own report, `Selection`
(`accepted_accuracy_per_query`, `pruned_candidates` and the selection MILP's
size and times), is `run_planning`'s, beside the plan.

Planner selects because it now has the inputs a runtime used to own: the
deployment declares its cost model, measurements and capabilities, and every
alternative stays visible in `PlanningRun`.

## Workflows

```text
PlanningWorkload + frontend dependencies + PlanningModels
    -> Stage 0: frontend lowering, one root per normalized query entry
    -> Stage 1: Pass 1 per-computation candidates, Pass 2 sharing, tumbling windows, reuse
    -> Stage 2: one physical candidate per physical properties assignment
    -> Stage 3: check, measure and select
    -> PlanOutput
```

| Purpose | Operation | Result |
|---|---|---|
| Plan a workload end to end | `asap_planner::e2e_plan` | `PlanOutput` |
| Plan already-lowered roots and inspect every stage | `asap_planner::run_planning` | `PlanningRun`, whose `selection` is the `Selection` |
| Inspect a workload's stages as a document | `asap_planner` (planner-cli) | The stage document the [Plan Viewer](../../../user-guide/plan-viewer.md) shows |

The integration associates each lowered root, by its position, with its
workload entry (accuracy target, latency bound, recurrence). See the
[public library reference](../../../library-user-guide/plan-a-workload.md) for arguments.

## Replanning (future support)

> **Status: Future support.** ASAPPlanner does not currently define an
> end-to-end replanning or deployment-transition contract.

Today, a caller can rerun planning when workload, evidence, capabilities, or
costs change, but Planner does not relate the result to the previous plan.
Future support must define plan identity and compatibility across runs.
Deployment diffing, migration, activation, and rollback remain downstream
responsibilities.

## Related documents

* [Planner pipeline](../concepts/planner-pipeline.md)
* [Pre-ASAP IR](../concepts/pre-asap-ir.md)
* [Post-ASAP IR](../concepts/post-asap-ir.md)
* [Planner/runtime responsibilities](planner-runtime-contract.md)
* [Planning stages design](../proposals/planner-layering.md)
* [Public library reference](../../../library-user-guide/plan-a-workload.md)
