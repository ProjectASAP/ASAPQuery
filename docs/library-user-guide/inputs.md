# Inputs

What the planner reads besides the queries: the data, the deployment, and the cost and accuracy models.

`UserInput::new(workload, frontend_specific, models)` takes the workload and
the `PlanningModels`, which carry the accuracy evidence, the cost inputs
and the deployment capabilities. The JSON formats are in the API reference:
[workload file](../api-reference/formats/workload-file.md) and
[deployment capabilities](../api-reference/formats/deployment-capabilities.md).

## The workload

`PlanningWorkload` holds `QueryWorkload` and optional `DataWorkload` as peer
inputs. `QueryWorkload` contains the language and optional batch/repeating
entries. Entries carry requirements, predictability and recurrence; a
query's window comes from its text (range and offset). These facts are separate: repeated queries can read data at rest.
`DataWorkload` holds `arrival` (`DataArrival`: `AtRest`, `Ingesting` or
`Mixed` with `rows_per_second`, or `Unknown`) and `sources`, a map from
PromQL metric or SQL table name to `SourceFacts`: `series_count`,
`metric_type`, `column_signs`, `column_magnitudes` (bounds on each
column's non-zero value magnitudes, `{"value": {"min_abs": 0.001,
"max_abs": 10000.0}}`, read per series name, which cost a DDSketch state
at the bins that range spans instead of nine decades), `sample_interval` (PromQL and
MetricsQL), `stream_norms`, `max_distinct_per_evaluation` and
`distinct_values_per_label` (distinct values per label or column, which
plan selection prices a `by (...)` grouping's groups at: the product of its
keys' counts, at most the declared `series_count` (series or groups of
rows) and the rows it reads; with a key undeclared, no count is assumed and
the grouping is priced at the smaller of those two; over several sources a
key's counts add), `distinct_values_per_label_set` (distinct combinations
a set of dependent labels takes together, e.g.
`[{"labels": ["service", "endpoint"], "distinct_values": 625}]` when each
endpoint is in one service: a grouping over one source is priced at the
smallest product of declared set and label counts covering its keys, so
`by (service, endpoint)` is 625 groups rather than 25 x 625), and `rows_held` (the rows the source holds at rest,
which bound a scan with no window and data at rest). Every fact is declared: the planner has no
clock, so a caller drops facts that no longer hold before planning, and
pricing assumes no default: a scan whose source declares no arrival rate
(`rows_per_second`, or `series_count` with `sample_interval`) and no
`rows_held` fails with `AnalyticalCostError::MissingSourceFact`, naming the
source and the missing fact. Plan
selection bounds a query's number of values `G`, and its input row count,
by the `series_count` of the sources it reads, counting each branch of an
`or` or union, and a grouped result's `G` (PromQL or SQL) also by the
product of its keys' declared distinct values when every key declares one. `DataWorkload::validate()` checks the data facts: the
arrival rate must be finite and nonnegative, a sample interval nonzero,
stream norms finite and nonnegative, and distinct bounds and per-label
distinct-value counts positive.
`PlanningWorkload::validate()` shares these checks.

```json
{"arrival": {"ingesting": {"rows_per_second": 66666.7}},
 "sources": {"http_requests_total":
   {"series_count": 1000000, "metric_type": "counter", "sample_interval": 15000}}}
```

| Type/input | Current behavior | Caller responsibility |
| --- | --- | --- |
| `QueryRequirements::default()` | `AccuracyTarget::exact()`, no latency bound (`max_latency_ms: None`) | Pass approximation explicitly on each workload entry |
| `DataWorkload::default()` | Unknown arrival, no source facts | Supply facts needed for the requested comparisons |
| `SourceFacts::default()` | Every fact unknown | Unknown facts are not zero; drop facts that no longer hold before planning |
| `CostInputs::default()` | Cost model 1 with the illustrative `ResourceUnitCost`, no measured operation costs | Supply the deployment's unit costs, speed and measurements for calibrated comparisons |
| `DeploymentCapabilities::default()` | Every summary supported, raw data retained, query-time results not kept | Declare what the executor supports |

`Default` is a Rust constructor contract, not a general serde omission rule.
Several workload fields require explicit serialized values. A struct field being
optional also does not guarantee every planning operation can succeed without it.


## Models: accuracy, cost and the deployment

| Input | Meaning |
| --- | --- |
| `PlanningModels::new(evidence)` | Your `&dyn AccuracyEvidence` (measured guarantees, e.g. `asap_accuracy::MeasuredSketchAccuracy` loaded from a measured table and validated; `NoMeasuredGuarantees` has none), with default cost inputs and deployment capabilities; `with_ignore_accuracy_guarantees(true)` gives every query no accuracy target |
| `PlanningModels::builtin()` | No measured accuracy evidence. `with_cost_inputs(&settings)` sets the deployment's `CostInputs`; `with_deployment_capabilities(&capabilities)` sets its `DeploymentCapabilities` (field `deployment_capabilities`) |
| `DeploymentCapabilities` (`asap_types::deployment_capabilities`, re-exported as `asap_planner::DeploymentCapabilities`) | What the executor supports: `supported_summaries` (`None`, the default, supports every summary the planner builds; otherwise `SupportedSummary { summary_type: SketchAlgorithm, readouts: Vec<StatisticKind> }` entries), `raw_data_retained` (default `true`; when `false`, stored data is refused with `asap_planner::SelectionError::InvalidDeploymentCapabilities`), `query_time_results_retained` (default `false`; when `true`, Stage 2 offers query-time `AcrossEvaluations` for tumbling-window chains), `counter_semantics` (default: resets handled and extrapolated), `state_not_mergeable_across_windows` (default none) and `excluded_candidates` (`CandidateExclusion`s, default none). Every capability left out expands into exclusions (`DeploymentCapabilities::exclusions`, expanded once by the facade): Pass 1 skips the summaries they rule out outright, and Stage 2 applies them as one filter, pruning each matched candidate with `PruneReason::ExcludedByDeployment(source)`; with no plan left, Stage 3's rejection is `RejectionCause::ExcludedByDeployment` |
| `CostInputs` (`asap_cost`, re-exported by `asap_planner`) | Also `plan_lifetime_seconds`, `frozen_calibration_factor` and `data_plane_execution` (the data plane's threads and lateness, read by cost model 3's latency), besides `cost_model`, `resource_speed` (`ms_per_cpu_op`, `ms_per_scanned_byte`, `raw_batch_width_ms`: the time one batch of raw rows covers in the data store, default 10,000, an assumed value), `non_repeating_query_horizon_seconds` (default 3,600) and `measured_operation_costs` (`MeasuredOperationCosts`, default empty: `operators`, one `OperatorCost { operator, phase, sketch / exact / measure, ns_per_unit, ns_per_invocation, memory_bytes_per_state, stored_bytes_per_state }` per measured operator kind, phase and family; `ns_per_evaluation` per query request; an unknown field is refused). A node with an entry is priced from it, a sketch between the two nearest measured sizes; every other node from the formulas times one calibration factor fitted from the measured nodes; each node's `NodeCost::cost_source` says which) |
| `CostModel::UsageOverTime(ResourceUnitCost)` | Cost model 1 (default, `ResourceUnitCost::illustrative()`): unit cost × usage per second; the cheapest valid candidate wins |
| `CostModel::ProvisionedCapacity(ResourceUnitCost)` | Cost model 2: unit cost × peak memory, peak CPU cores and disk; the cheapest valid candidate wins |
| `CostModel::ClusterCapacity(ClusterLimits)` | Cost model 3: memory, disk and optional CPU cores are hard limits; `ClusterObjective` (`LowestLatency`, `LeastMemory` or `LowestMeanLatency`) chooses among the candidates that fit |

Each candidate's `ResourceUsage` holds its usage without prices:
`cpu_ops_per_second`, `scanned_bytes_per_second`, `average_memory_bytes`,
`peak_memory_bytes`, `disk_bytes`, `peak_cpu_cores` and `latency_per_query`.
The deployment's choice of cost model reads it.

`asap_planner --cost-inputs` and `PlanningModels::with_cost_inputs` take the
same `CostInputs`, as JSON or in Rust. Ready-to-use files are in
[`tools/planner/dag-viewer/cost-inputs/`](../../tools/planner/dag-viewer/cost-inputs/):
`usage-over-time.json` and `aws-fargate-us-east-1.json` (cost model 1) and
`cluster-lowest-mean-latency.json` (cost model 3). An omitted field takes
its default.
