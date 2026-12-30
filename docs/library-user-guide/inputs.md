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
`DataWorkload` holds the data's `arrival` and the facts per source. Every
field, and how the planner uses each source fact, is in the
[workload file format](../api-reference/formats/workload-file.md).

Every fact is declared: the planner has no clock, so a caller drops facts
that no longer hold before planning, and pricing assumes no default: a scan
whose source declares no arrival rate and no `rows_held` fails with
`AnalyticalCostError::MissingSourceFact`, naming the source and the missing
fact. `PlanningWorkload::validate()` checks the data facts (finite,
nonnegative rates; nonzero sample intervals; positive distinct counts).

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
| `PlanningModels::new(evidence)` | Your `&dyn AccuracyEvidence` (measured guarantees, e.g. `asap_planner::MeasuredSketchAccuracy::from_json` of a measured table; `NoMeasuredGuarantees` has none), with default cost inputs and deployment capabilities; `with_ignore_accuracy_guarantees(true)` gives every query no accuracy target |
| `PlanningModels::builtin()` | No measured accuracy evidence; `with_evidence(&table)` adds it. `with_cost_inputs(&settings)` sets the deployment's `CostInputs`; `with_deployment_capabilities(&capabilities)` sets its `DeploymentCapabilities` (field `deployment_capabilities`) |
| `DeploymentCapabilities` (re-exported as `asap_planner::DeploymentCapabilities`) | What the executor supports and keeps; every field and its default is in the [deployment capabilities format](../api-reference/formats/deployment-capabilities.md). Every capability left out expands into exclusions: [Pass 1](../user-guide/concepts/glossary.md) skips the summaries they rule out outright, and [Stage 2](../user-guide/concepts/glossary.md) prunes each matched [candidate](../user-guide/concepts/glossary.md) with `PruneReason::ExcludedByDeployment(source)` |
| `CostInputs` (`asap_cost`, re-exported by `asap_planner`) | Also `plan_lifetime_seconds`, `frozen_calibration_factor` and `data_plane_execution` (the data plane's threads and lateness, read by cost model 3's latency), besides `cost_model`, `resource_speed` (`ms_per_cpu_op`, `ms_per_scanned_byte`, `raw_batch_width_ms`: the time one batch of raw rows covers in the data store, default 10,000, an assumed value), `non_repeating_query_horizon_seconds` (default 3,600) and `measured_operation_costs` (`MeasuredOperationCosts`, default empty: `operators`, one `OperatorCost { operator, phase, sketch / exact / measure, ns_per_unit, ns_per_invocation, memory_bytes_per_state, stored_bytes_per_state }` per measured operator kind, phase and family; `ns_per_evaluation` per query request; an unknown field is refused). A node with an entry is priced from it, a sketch between the two nearest measured sizes; every other node from the formulas times one calibration factor fitted from the measured nodes; each node's `NodeCost::cost_source` says which) |
| `CostModel::UsageOverTime(ResourceUnitCost)` | Cost model 1 (default, `ResourceUnitCost::illustrative()`): unit cost × usage per second; the cheapest valid candidate wins |
| `CostModel::ProvisionedCapacity(ResourceUnitCost)` | Cost model 2: unit cost × peak memory, peak CPU cores and disk. Plan selection does not implement it yet: Stage 3 returns `UnsupportedCostModel` |
| `CostModel::ClusterCapacity(ClusterLimits)` | Cost model 3: memory, disk and optional CPU cores are hard limits, and `ClusterObjective` chooses among the plans that fit. Plan selection implements only `LowestMeanLatency`, and only with calibrated latency (`latency_calibration` `"passed_gate"`, or `"uncalibrated_for_testing"` in tests; the default `not_checked` returns `LatencyNotCalibrated`); `LowestLatency` and `LeastMemory` return `UnsupportedCostModel` |

Each candidate's `ResourceUsage` holds its usage without prices:
`cpu_ops_per_second`, `scanned_bytes_per_second`, `average_memory_bytes`,
`peak_memory_bytes`, `disk_bytes`, `peak_cpu_cores` and `latency_per_query`.
The deployment's choice of cost model reads it.

`asap_planner --cost-inputs` and `PlanningModels::with_cost_inputs` take the
same `CostInputs`, as JSON or in Rust. Ready-to-use files are in
[`tools/planner/dag-viewer/cost-inputs/`](https://github.com/ProjectASAP/AsapDB/tree/main/tools/planner/dag-viewer/cost-inputs):
`usage-over-time.json` and `aws-fargate-us-east-1.json` (cost model 1) and
`cluster-lowest-mean-latency.json` (cost model 3). An omitted field takes
its default.
