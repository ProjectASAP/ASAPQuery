# Plan a workload

Audience: developers embedding ASAPPlanner or supplying deployment models. This is
a compact reference for the public workflow APIs, not an
exhaustive symbol reference. [Inspect plans](inspect-plans.md) covers command-line inspection; the [design overview](https://github.com/ProjectASAP/ASAPQuery/blob/main/docs/design/planner/architecture/README.md) defines ownership.

ASAPPlanner's output is the plan selected by its planning [stages](../user-guide/concepts/glossary.md), one
`PhysicalASAPDAG`: the planner makes the choice. The runtime installs the
plan as given and binds it to its own stores and threads; the planner does
not deploy a plan, and a serializable DAG is not evidence that a given
runtime can run it.

## Choose a library workflow

| Desired result | Calls |
| --- | --- |
| The selected plan, ready to install, and its predicted cost | `asap_planner::plan_installable` ([example below](#plan-a-workload-file)) |
| The selected plan alone (`PlanOutput`) | `asap_planner::e2e_plan` |
| Every stage's [candidates](../user-guide/concepts/glossary.md) for already lowered roots | `asap_planner::run_planning` |
| The stages up to a chosen one (Stage 0, [Pass 1](../user-guide/concepts/glossary.md), Pass 2, Stage 2 or Stage 3) | `asap_planner::run_planning_until` with a `RunUntil` |

Each recipe ends at a different artifact. Use only the stages needed for that
artifact, while preserving the checks required by its intended consumer.
Lowering a query into the planner's intermediate representation, without
planning it, is covered in the developer guide
([Lower a query](../developer-guide/planner/lower-a-query.md)).

Add `asap-planner` as described in [Add the dependency](index.md#add-the-dependency).

## Plan a workload file

This example plans the bundled Example 1 workload for a deployment that
keeps raw samples, and prints the plan file's version, its size, its
queries and its predicted cost. It is
`asap-examples/examples/plan_a_workload.rs`; CI runs it with
`cargo run -p asap-examples --example plan_a_workload`.

<!-- include: asap-examples/examples/plan_a_workload.rs -->
```rust
//! Plans a workload with the planner library, the way a program embedding
//! the planner does: read a workload file, describe the deployment, plan, and
//! read the plan file and its predicted cost. The library user guide
//! (`docs/library-user-guide/plan-a-workload.md`) quotes this file, and CI
//! runs it:
//!
//! `cargo run -p asap-examples --example plan_a_workload`

use asap_planner::{
    plan_installable, DeploymentCapabilities, FrontendInput, InstallablePlan, PlanningModels,
    PlanningWorkload, UserInput, INSTALLABLE_PLAN_WIRE_VERSION,
};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // The workload: the bundled Example 1, two PromQL dashboard queries over
    // `http_requests_total`, in the workload file format.
    let workload: PlanningWorkload = serde_json::from_str(include_str!(
        "../../docs/examples/planner-layering-example1.json"
    ))?;

    // What the deployment can do: it keeps raw samples, and it does not keep
    // query-time results across evaluations. Every field left out keeps its
    // default.
    let capabilities: DeploymentCapabilities = serde_json::from_str(
        r#"{"raw_data_retained": true, "query_time_results_retained": false}"#,
    )?;

    // The built-in accuracy and cost models, with these capabilities.
    let models = PlanningModels::builtin().with_deployment_capabilities(&capabilities);

    // Plan: the selected plan, ready to install, and its predicted cost.
    let (plan, report) =
        plan_installable(UserInput::new(&workload, FrontendInput::Promql, models)).await?;

    // The plan file version is the planner's; a runtime built from another
    // planner version refuses the file.
    assert_eq!(plan.wire_version, INSTALLABLE_PLAN_WIRE_VERSION);
    println!("plan file version {}", plan.wire_version);
    println!(
        "{} plan nodes, {} materialized views",
        plan.dag.nodes.len(),
        plan.materialized_views()?.len()
    );
    for (query, text) in plan.query_texts.iter().enumerate() {
        println!("query {query}: {text}");
    }
    println!("predicted cost per second: {:?}", report.cost_per_second);

    // The plan file is the plan's JSON; a runtime reads it back with
    // `InstallablePlan::from_json`, which refuses another plan file version,
    // and checks it with `validate` before installing it.
    let plan_file = serde_json::to_string_pretty(&plan)?;
    let installed = InstallablePlan::from_json(&plan_file)?;
    installed.validate()?;
    assert_eq!(installed.query_texts, plan.query_texts);
    Ok(())
}
```
<!-- end include -->

For a SQL workload, pass `FrontendInput::Sql { catalog: &catalog }` with
the `SqlCatalog` of the tables it reads; for MetricsQL,
`FrontendInput::Metricsql`. The workload, the deployment capabilities and
the cost and accuracy models are described in [Inputs](inputs.md); the
plan file and its report in [Outputs](outputs.md).

## Plan a workload through the stages

`asap_planner::e2e_plan` runs the whole planner: Stage 0 (the query-language
frontends, then hash-consing into the [memo](../user-guide/concepts/glossary.md)), then the default optimization pass `Stage1ToStage3Pass`, which runs
logical ASAP-aware optimization (Stage 1), physical ASAP-aware optimization
(Stage 2) and plan selection (Stage 3), each once, with no time limit.
`plan_installable` runs the same stages and returns the selected plan as an
`InstallablePlan` with its `SelectedPlanReport`.

```text
asap_planner::plan_installable(input: UserInput<'_>)
    -> Result<(InstallablePlan, SelectedPlanReport), PlanError>   // async
asap_planner::e2e_plan(input: UserInput<'_>) -> Result<PlanOutput, PlanError>   // async
UserInput::new(workload: &PlanningWorkload, frontend_specific: FrontendInput<'_>,
    models: PlanningModels<'_>) -> UserInput<'_>
FrontendInput::{Sql { catalog: &SqlCatalog }, Promql, Metricsql}

// A caller that already holds lowered roots runs the stages through the facade:
asap_planner::run_planning(
    roots: Vec<QueryRoot>,
    entries: &[QueryWorkloadEntry],   // one per root: accuracy, latency bound, recurrence
    group_latency_bounds: &[GroupLatencyBound],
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
```

| Input or output | Meaning |
| --- | --- |
| `PlanOutput.plan` | The selected plan, one `PhysicalASAPDAG`: `roots` answer the operator queries and `scalar_roots` the standalone scalar queries, in `QueryWorkload::entries()` order; each materialized node carries its `retention_ms`. Its cost is `asap_cost::plan_cost` of it |
| `RunUntil` | The last stage `run_planning_until` runs: `Stage0`, `Pass1`, `Pass2`, `Stage2`, `Stage3`; `name()` is its `asap_planner --run-until` value (`stage0`, `stage1_pass1`, `stage1_pass2`, `stage2`, `stage3`), parsed back by `FromStr` |
| `PlanningRun` | `stage0_memo` (Stage 0's memo groups, without candidates), `pass1_memo`, `logical_asap_candidates`, `physical_asap_candidates`, `selection` (the plan and Stage 3's `Selection`) and `report` (Pass 2's and Stage 2's counts and each stage's time); `stage0_memo` and `pass1_memo` are kept only with `PlanSearchSettings::inspect`; a field for a stage that did not run is `None` |

The `asap_planner` command line runs the same stages and writes every stage's
output as text or, with `--format json`, as one JSON document; see
[Inspect plans](inspect-plans.md).

For public symbol details, build local API documentation with:

```sh
cargo doc -p asap-planner -p asap-types --no-deps --open
```

## Source references

- [Frontend PromQL](https://github.com/ProjectASAP/ASAPQuery/blob/main/crates/core/planner/asap-frontend-promql/src/lib.rs), [SQL](https://github.com/ProjectASAP/ASAPQuery/blob/main/crates/core/planner/asap-frontend-sql/src/lib.rs), [MetricsQL](https://github.com/ProjectASAP/ASAPQuery/blob/main/crates/core/planner/asap-frontend-metricsql/src/lib.rs)
- [Planner facade](https://github.com/ProjectASAP/ASAPQuery/blob/main/crates/core/planner/asap-planner/src/lib.rs), [planning stages](https://github.com/ProjectASAP/ASAPQuery/blob/main/crates/core/planner/asap-planner/src/run.rs), [plan selection and cost models 1–3](https://github.com/ProjectASAP/ASAPQuery/blob/main/crates/core/planner/asap-stage3-plan-selection/src/lib.rs)
- [Deployment capabilities](https://github.com/ProjectASAP/ASAPQuery/blob/main/crates/core/planner/asap-types/src/deployment_capabilities/mod.rs)
- [Workload types](https://github.com/ProjectASAP/ASAPQuery/blob/main/crates/core/planner/asap-types/src/workload/mod.rs)
- [Planner-runtime contract](https://github.com/ProjectASAP/ASAPQuery/blob/main/docs/design/planner/architecture/planner-runtime-contract.md)
