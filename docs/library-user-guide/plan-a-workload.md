# Public library functions

Audience: developers embedding ASAPPlanner or supplying deployment models. This is
a compact reference for the public workflow APIs, not an
exhaustive symbol reference. The [CLI guide](../developer-guide/planner/run-a-query.md) covers command-line inspection; the [design overview](../design/planner/architecture/README.md) defines ownership.

ASAPPlanner's output is the plan selected by its planning stages
(`PlanOutput`, see [Plan a workload through the stages](#plan-a-workload-through-the-stages)).
Downstream owns physical binding and commitment. The planner does not deploy a
plan, and a serializable DAG is not evidence of runtime readiness.

## Choose a library workflow

| Desired result | Calls | Example |
| --- | --- | --- |
| Pre-ASAP IR | Frontend `lower_*` | [Lower a query](#lower-a-query-into-pre-asap-ir) |
| Selected plan for a workload (Stages 0–3) | `asap_planner::e2e_plan` | [Plan a workload](#plan-a-workload-through-the-stages) |
| Every stage's candidates for already lowered roots | `asap_planner::run_planning` | [Plan a workload](#plan-a-workload-through-the-stages) |
| The stages up to a chosen one (Stage 0, Pass 1, Pass 2, Stage 2 or Stage 3) | `asap_planner::run_planning_until` with a `RunUntil` | [Plan a workload](#plan-a-workload-through-the-stages) |
| Physical DAG for an executor | `PlanOutput::physical_asap_dag`, or timing and export functions | [Export](#export) |

Each recipe ends at a different artifact. Use only the stages needed for that
artifact, while preserving the checks required by its intended consumer.

## Dependencies

Inside this workspace, depend on the frontend you need, the stage crates
(`asap-stage0-memo` for Stage 0 hash-consing, `asap-stage1-pass1-per-computation-candidates` and
`asap-stage1-pass2-reuse-candidates` for Stage 1, `asap-stage2-physical-optimization`
for Stage 2, `asap-stage3-plan-selection` for Stage 3), `asap-planner` for the facade that
runs the stages, `asap-cost` for the cost model and its inputs (`CostInputs`),
`asap-accuracy` for the accuracy rules and the deployment's measured
accuracy (`AccuracyEvidence`), and `asap-types`, or on `asap-planner`, which wraps every frontend and
the planning stages. External users can use Git dependencies pinned to a
compatible revision; use the same revision across these crates, and pick a
revision at least as new as the APIs you call. Replace `REV` below with a
`main` revision that has the stage crates (`crates/core/planner/asap-stage3-plan-selection`).
For the examples below:

```toml
[dependencies]
asap-planner = { git = "https://github.com/ProjectASAP/ASAPPlanner", rev = "REV" }
asap-frontend-promql = { git = "https://github.com/ProjectASAP/ASAPPlanner", rev = "REV" }
asap-stage3-plan-selection = { git = "https://github.com/ProjectASAP/ASAPPlanner", rev = "REV" }
asap-cost = { git = "https://github.com/ProjectASAP/ASAPPlanner", rev = "REV" }
asap-accuracy = { git = "https://github.com/ProjectASAP/ASAPPlanner", rev = "REV" }
asap-types = { git = "https://github.com/ProjectASAP/ASAPPlanner", rev = "REV" }
# For the async e2e_plan example:
tokio = { version = "1", features = ["rt", "macros", "rt-multi-thread"] }
```

## Lower a query into Pre-ASAP IR

| Public function | Required input | Output |
| --- | --- | --- |
| `asap_frontend_promql::lower_promql_query_workload` | PromQL `PlanningWorkload`; a bare instant selector needs its metric's nonzero `sample_interval` in `DataWorkload.sources` | All-or-nothing `Result<Vec<QueryRoot>, PromqlError>` for normalized batch and repeating entries |
| `asap_frontend_metricsql::lower_metricsql` | Query string, `AccuracyTarget` | `Result<Rc<OperatorNode>, MetricsqlError>` |
| `asap_frontend_sql::lower_sql` | Query string, `SqlCatalog`, accuracy | Async `Result<Rc<OperatorNode>, SqlError>`; default SQL dialect is DataFusionSQL |
| `asap_frontend_sql::lower_sql_dialect` | Same inputs plus `SqlDialect` | Async resolved Pre-ASAP query or error |
| `asap_frontend_sql::lower_sql_workload` | SQL `PlanningWorkload`, `SqlCatalog`; the workload's `SqlDialect` (DataFusionSQL when the language is not SQL); each entry's `QueryRequirements::exact_bounds` | Async `Result<Vec<LoweredSqlQuery>, (usize, SqlError)>`, one per entry in `QueryWorkload::entries()` order: its `root` (`QueryRoot`) and its `accuracy_note` (`Option<AccuracyNote>`, `TrailingWindowBoundaryRows` when a trailing window's boundary rows are not covered by the accuracy target); the error is the first failing entry's index and its error |

Lowering resolves the supported source language into the canonical query
representation: an `asap_types::ir::OperatorNode` DAG containing only
`NonASAPOp` operators, with no timing (see the
[Pre-ASAP IR reference](../developer-guide/planner/pre-asap-ir.md)). It does not enumerate Post-ASAP alternatives. A frontend may
reject unsupported syntax or semantics; a declared language/dialect enum does
not imply complete support. PromQL workload lowering uses normalized
`PlanningWorkload::query_workload.entries()` order, preserving entry-to-root associations for later
workload-aware operations. For SQL mixed one-time/repeating workloads, iterate
those entries with the single-query frontend.

### Definition and example

PromQL's public signature (types are imported from their respective crates):

```text
lower_promql_query_workload(workload: &PlanningWorkload) -> Result<Vec<QueryRoot>, PromqlError>
```

A bare instant selector reads the latest sample within the sample interval
its metric declares (`DataWorkload.sources[metric].sample_interval`,
nonzero), whatever the arrival. A query with one fails with
`WorkloadError::MissingSampleInterval` when that metric declares no
interval. Explicit range selectors retain their query-specified range and
need no interval. `histogram_quantile` reads its input as classic buckets,
as the PromQL spec reads float samples, unless a metric it reads is declared
(`DataWorkload.sources[family].metric_type`) a `native_histogram` or a
`summary`, which is rejected. A declared `histogram` or `summary` family
`foo` is keyed by its family name and supplies its series: `foo_bucket`
(histogram), `foo` (summary), and the counters `foo_sum` and `foo_count`.
Each entry carries its
own accuracy requirement, an `AccuracyTarget` with the fields `error` (ε),
`failure_probability` (δ, optional), `accuracy_metric` (optional) and
`accuracy_scope` (default the whole result). Build it with:

| Builder | Meaning | Example |
| --- | --- | --- |
| `AccuracyTarget::exact()` | No approximation permitted (the `QueryRequirements` default) | Exact aggregation/unchanged-query alternatives only |
| `AccuracyTarget::max_error(e)` | Error at most ε, with no δ requirement and no metric set | `max_error(0.01)` |
| `.failure_probability(d)` | Also require the bound to hold with probability at least 1 − δ | `max_error(0.01).failure_probability(0.05)` |
| `.accuracy_metric(m)` | State ε in `AccuracyMetric` `m` (`Absolute { scale }`, `Relative` or `Rank`); unset accepts a guarantee in any metric | `.accuracy_metric(AccuracyMetric::Rank)` |
| `.accuracy_scope(s)` | Which output values one statement covers (`AccuracyScope`): `PerValue`, `WholeResult` (default) or `GroupsWithRecordShareAtLeast(share)`, every group holding at least `share` (a fraction) of the records | `.accuracy_scope(AccuracyScope::GroupsWithRecordShareAtLeast(0.05))` |

In JSON the target is a plain struct, for example
`{"max_error": 0.01, "failure_probability": 0.001, "accuracy_metric": "rank"}`;
a record-share scope is `"accuracy_scope": {"groups_with_record_share_at_least": 0.05}`.

Epsilon does not mean the same error quantity for every statistic. Inspect the
candidate's guarantee and its error metric; a target is a requirement, not proof
that a supported candidate exists.

```rust
use asap_frontend_promql::lower_promql_query_workload;
use asap_types::workload::{
    BatchEntry, DataWorkload, DurationMs, Query,
    PlanningWorkload, QueryLanguage, QueryRequirements, QueryWorkload,
};
use asap_types::accuracy::AccuracyTarget;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let workload = PlanningWorkload {
        query_workload: QueryWorkload {
            language: QueryLanguage::PromQL,
            query_batch: Some(vec![BatchEntry {
            query: Query("sum(latency)".into()),
            requirements: QueryRequirements {
                accuracy: AccuracyTarget::exact(),
                ..Default::default()
            },
            predictability: Default::default(),
            invocations: 1,
            execute_at: None,
            }]),
            repeating_queries: None,
        },
        // `latency` is sampled every second.
        data_workload: Some(DataWorkload::sampled_every(
            ["latency".to_string()],
            DurationMs(1_000),
        )),
    };
    let pre_asap = lower_promql_query_workload(&workload)?;
    println!("{pre_asap:#?}");
    Ok(())
}
```

For SQL, the corresponding signatures are:

```text
async lower_sql(query: &str, catalog: &SqlCatalog, accuracy: AccuracyTarget)
    -> Result<Rc<OperatorNode>, SqlError>
async lower_sql_dialect(query: &str, catalog: &SqlCatalog,
    dialect: SqlDialect, accuracy: AccuracyTarget) -> Result<Rc<OperatorNode>, SqlError>
```

| `SqlDialect` value | Current behavior |
| --- | --- |
| `DataFusionSQL` | Default of `lower_sql`; uses DataFusion's supported SQL |
| `ClickhouseSQL` | Supported ClickHouse subset; not all ClickHouse functions |
| `ElasticSQL` | Returns `UnsupportedDialect` |

The catalog is required and describes your tables. For a complete schema-building
example, see `lineitem_catalog` in [the planner's end-to-end tests](../../crates/core/planner/asap-planner/tests/e2e_plan.rs).

## Plan a workload through the stages

`asap_planner::e2e_plan` runs the whole planner: Stage 0 (the query-language
frontends, then hash-consing into the memo), then the default optimization pass `Stage1ToStage3Pass`, which runs
logical ASAP-aware optimization (Stage 1), physical ASAP-aware optimization
(Stage 2) and plan selection (Stage 3), each once, with no time limit.

```text
asap_planner::e2e_plan(input: UserInput<'_>) -> Result<PlanOutput, PlanError>   // async
UserInput::new(workload: &PlanningWorkload, frontend_specific: FrontendInput<'_>,
    models: PlanningModels<'_>) -> UserInput<'_>
FrontendInput::{Sql { catalog: &SqlCatalog }, Promql, Metricsql}

// A caller that already holds lowered roots runs the stages through the facade:
asap_planner::run_planning(
    roots: Vec<QueryRoot>,
    entries: &[QueryWorkloadEntry],   // one per root: accuracy, latency bound, recurrence
    data: &DataWorkload,
    models: PlanningModels<'_>,
    settings: PlanSearchSettings,     // inspect, default off
) -> Result<PlanningRun, PerComputationCandidateError>

// The same stages, stopped after `until`: the run's fields for later stages
// stay empty and `selection` is `Err(SelectionError::NotRun)` before Stage 3.
asap_planner::run_planning_until(
    roots: &[QueryRoot],
    entries: &[QueryWorkloadEntry],
    data: &DataWorkload,
    models: PlanningModels<'_>,
    settings: PlanSearchSettings,
    until: RunUntil,                  // Stage0 | Pass1 | Pass2 | Stage2 | Stage3
) -> Result<PlanningRun, PerComputationCandidateError>

// Stage 3 alone, over Stage 2's output:
asap_stage3_plan_selection::select_plan(
    physical: &PhysicalASAPMemoCandidates,
    entries: &[QueryWorkloadEntry],
    data: &DataWorkload,
    cost_inputs: &CostInputs,
) -> Result<(PhysicalASAPDAG, Selection), ErrorSelectingPlan>
```

| Input or output | Meaning |
| --- | --- |
| `PlanningModels::new(evidence)` | Your `&dyn AccuracyEvidence` (measured guarantees, e.g. `asap_accuracy::MeasuredSketchAccuracy` loaded from a measured table and validated; `NoMeasuredGuarantees` has none), with default cost inputs and deployment capabilities; `with_ignore_accuracy_guarantees(true)` gives every query no accuracy target |
| `PlanningModels::builtin()` | No measured accuracy evidence. `with_cost_inputs(&settings)` sets the deployment's `CostInputs`; `with_deployment_capabilities(&capabilities)` sets its `DeploymentCapabilities` (field `deployment_capabilities`) |
| `DeploymentCapabilities` (`asap_types::deployment_capabilities`, re-exported as `asap_planner::DeploymentCapabilities`) | What the executor supports: `supported_summaries` (`None`, the default, supports every summary the planner builds; otherwise `SupportedSummary { summary_type: SketchAlgorithm, readouts: Vec<StatisticKind> }` entries), `raw_data_retained` (default `true`; when `false`, stored data is refused with `asap_planner::SelectionError::InvalidDeploymentCapabilities`), `query_time_results_retained` (default `false`; when `true`, Stage 2 offers query-time `AcrossEvaluations` for tumbling-window chains), `counter_semantics` (default: resets handled and extrapolated), `state_not_mergeable_across_windows` (default none) and `excluded_candidates` (`CandidateExclusion`s, default none). Every capability left out expands into exclusions (`DeploymentCapabilities::exclusions`, expanded once by the facade): Pass 1 skips the summaries they rule out outright, and Stage 2 applies them as one filter, pruning each matched candidate with `PruneReason::ExcludedByDeployment(source)`; with no plan left, Stage 3's rejection is `RejectionCause::ExcludedByDeployment` |
| `CostInputs` (`asap_cost`) | `cost_model`, `resource_speed` (`ms_per_cpu_op`, `ms_per_scanned_byte`, `raw_batch_width_ms`: the time one batch of raw rows covers in the data store, default 10,000, an assumed value), `non_repeating_query_horizon_seconds` (default 3,600) and `measured_operation_costs` (`MeasuredOperationCosts`, default empty: `operators`, one `OperatorCost { operator, phase, sketch / exact / measure, ns_per_unit, ns_per_invocation, memory_bytes_per_state, stored_bytes_per_state }` per measured operator kind, phase and family; `ns_per_evaluation` per query request; an unknown field is refused). A node with an entry is priced from it, a sketch between the two nearest measured sizes; every other node from the formulas times one calibration factor fitted from the measured nodes; each node's `NodeCost::cost_source` says which) |
| `CostModel::UsageOverTime(ResourceUnitCost)` | Cost model 1 (default, `ResourceUnitCost::illustrative()`): unit cost × usage per second; the cheapest valid candidate wins |
| `CostModel::ProvisionedCapacity(ResourceUnitCost)` | Cost model 2: unit cost × peak memory, peak CPU cores and disk; the cheapest valid candidate wins |
| `CostModel::ClusterCapacity(ClusterLimits)` | Cost model 3: memory, disk and optional CPU cores are hard limits; `ClusterObjective::{LowestLatency, LeastMemory}` chooses among the candidates that fit |
| `PlanOutput.plan` | The selected plan, one `PhysicalASAPDAG`: `roots` answer the operator queries and `scalar_roots` the standalone scalar queries, in `QueryWorkload::entries()` order; each materialized node carries its `retention_ms`. Its cost is `asap_cost::plan_cost` of it |
| `RunUntil` | The last stage `run_planning_until` runs: `Stage0`, `Pass1`, `Pass2`, `Stage2`, `Stage3`; `name()` is its `asap_planner --run-until` value (`stage0`, `stage1_pass1`, `stage1_pass2`, `stage2`, `stage3`), parsed back by `FromStr` |
| `PlanningRun` | `stage0_memo` (Stage 0's memo groups, without candidates), `pass1_memo`, `logical_asap_candidates`, `physical_asap_candidates`, `selection` (the plan and Stage 3's `Selection`: `accepted_accuracy_per_query`, `pruned_candidates`, `milp_variables`, `milp_constraints`, `milp_construction_ms`, `milp_solve_ms`, `milp_solve_count`) and `report` (Pass 2's and Stage 2's counts and each stage's time); `stage0_memo` and `pass1_memo` are kept only with `PlanSearchSettings::inspect`; a field for a stage that did not run is `None` |

Each candidate's `ResourceUsage` holds its usage without prices:
`cpu_ops_per_second`, `scanned_bytes_per_second`, `average_memory_bytes`,
`peak_memory_bytes`, `disk_bytes`, `peak_cpu_cores` and `latency_per_query`.
The deployment's choice of cost model reads it.

Example (add `asap-planner` and an async runtime such as `tokio` to the
dependencies):

```rust
use asap_planner::{e2e_plan, FrontendInput, PlanningModels, UserInput};
use asap_types::accuracy::AccuracyTarget;
use asap_types::workload::{
    BatchEntry, DataArrival, DataWorkload, DurationMs, PlanningWorkload, PrometheusMetricType,
    Query, QueryLanguage, QueryRequirements, QueryWorkload, SourceFacts,
};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let workload = PlanningWorkload {
        query_workload: QueryWorkload {
            language: QueryLanguage::PromQL,
            query_batch: Some(vec![BatchEntry {
                query: Query("topk by (job) (10, sum_over_time(http_requests_total[1m]))".into()),
                requirements: QueryRequirements {
                    accuracy: AccuracyTarget::max_error(0.01).failure_probability(0.001),
                    max_latency_ms: Some(100.0),
                    exact_bounds: false,
                },
                predictability: Default::default(),
                invocations: 1,
                execute_at: None,
            }]),
            repeating_queries: None,
        },
        // What is known about each source the queries read.
        data_workload: Some(DataWorkload {
            arrival: DataArrival::AtRest,
            sources: [(
                "http_requests_total".to_string(),
                SourceFacts {
                    series_count: Some(1_000_000),
                    metric_type: Some(PrometheusMetricType::Counter),
                    sample_interval: Some(DurationMs(15_000)),
                    ..Default::default()
                },
            )]
            .into(),
        }),
    };
    let input = UserInput::new(
        &workload,
        FrontendInput::Promql,
        PlanningModels::builtin(),
    );
    let output = e2e_plan(input).await?;
    let selection = output.selection.as_ref().expect("Stage 3 selected a plan");
    println!(
        "selected {} candidate runs at {:?} per second ({:?})",
        selection.selected_dag.candidate_of_node.len(),
        selection.cost.cost_per_second,
        selection.search_report.status,
    );
    for accepted in &selection.accepted_accuracy_per_query {
        println!("{accepted}");
    }
    let dag = output.physical_asap_dag()?;
    println!("{} physical nodes", dag.nodes.len());
    Ok(())
}
```

It prints the number of selected physical candidates, the selected plan's
cost per second and how the search ended, then the accuracy Stage 3
accepted for each query. To plan under cost model 3 instead:

```rust
use asap_cost::{ClusterLimits, ClusterObjective, CostInputs, CostModel};

let settings = CostInputs {
    cost_model: CostModel::ClusterCapacity(ClusterLimits {
        memory_bytes: 64 << 30,
        disk_bytes: 1 << 40,
        cpu_cores: None,
        objective: ClusterObjective::LowestLatency,
    }),
    ..Default::default()
};
let models = PlanningModels::builtin().with_cost_inputs(&settings);
```

The `asap_planner` devtool runs the same stages and writes every stage's
output as text or, with `--format json`, as one JSON document; see the
[Plan Viewer guide](../user-guide/plan-viewer.md).

## Workload inputs and defaults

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

## Export

| Function/type | Purpose |
| --- | --- |
| `asap_types::ir::apply_physical_properties(&root, &assignment)` | Complete a `PhysicalPropertiesAssignment` (default: all query time) into the physical properties of every node and validate the data-state edges; `apply_physical_properties_to_roots` does it for a workload; `PlanOutput::physical_asap_dag()` applies the pass's `physical_properties` to a planned workload |
| `asap_types::plan::physical_asap_dag::compile_physical_asap_dag(&root, &timed)` | Export a DAG as a `PhysicalASAPDAG`, each node with its properties from the completed assignment `timed`; rejects a node it does not list; `compile_physical_asap_workload(&roots, &timed)` exports a batch with one root per query; `.validate()` checks it explicitly |
| `PhysicalASAPDAG::materialized_views()` and `.raw_data_retention()` (`asap_types::plan::materialized_view`) | What a runtime keeps for an installed DAG, derived from the DAG and the `retention_ms` installation sets: each materialized view (refresh mode, coverage, inputs, `retention()`: the node's `retention_ms` back from the newest evaluation, or, for a view refreshed once over an absolute window, until the plan is removed; its JSON then has `retention_ms: null`) and how far back each raw-data source is kept for query-time scans (each query-time `Scan`'s `retention_ms`) |

Choose the export matching your intended handoff: an untimed semantic DAG is not
interchangeable with a versioned execution contract. Preserve
cost/guarantee evidence needed downstream instead of exporting only a bare DAG.
For public symbol details, build local API documentation with:

```sh
cargo doc -p asap-stage0-memo -p asap-stage1-pass1-per-computation-candidates \
  -p asap-stage1-pass2-reuse-candidates -p asap-stage2-physical-optimization \
  -p asap-stage3-plan-selection -p asap-types --no-deps
```

## Source references

- [Frontend PromQL](../../crates/core/planner/asap-frontend-promql/src/lib.rs), [SQL](../../crates/core/planner/asap-frontend-sql/src/lib.rs), [MetricsQL](../../crates/core/planner/asap-frontend-metricsql/src/lib.rs)
- [Planner facade](../../crates/core/planner/asap-planner/src/lib.rs), [planning stages](../../crates/core/planner/asap-planner/src/run.rs), [plan selection and cost models 1–3](../../crates/core/planner/asap-stage3-plan-selection/src/lib.rs)
- [Deployment capabilities](../../crates/core/planner/asap-types/src/deployment_capabilities/mod.rs)
- [Workload types](../../crates/core/planner/asap-types/src/workload/mod.rs)
- [Planner-runtime contract](../design/planner/architecture/planner-runtime-contract.md)
