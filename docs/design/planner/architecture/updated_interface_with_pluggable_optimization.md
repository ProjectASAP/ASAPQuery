# One entry point, and a pluggable optimization pass

> **Status:** the end-to-end function (`asap_planner::e2e_plan`) and the
> pluggable pass (`OptimizationPass`, with `Stage1ToStage3Pass` as the default)
> are implemented. Passages that name the legacy search (`MajorPass`,
> `search_workload`, `global_selection`) describe code that has been removed;
> the default pass runs the stages of the
> [planning stages design](../proposals/planner-layering.md).

## 1. What is new

1. An **end-to-end function API** to lib users, giving them a one-function-call abstraction from a prepared input to the selected Post-ASAP DAG.
2. A **pluggable optimization pass**, which gives developers a replaceable optimization stage.

What that buys:

* One call in place of six across three stages. `CandidateLogicalASAPDAGs` and
  `GlobalSelection` no longer appear in user code.
* The root-to-entry binding a caller used to build by hand is derived, and
  its ordering contract is checked rather than assumed.
* A new optimization algorithm can be freely implemented as a trait implementation, rather than a
  rule disguised to fit a two-phase pipeline it does not share.

Unchanged: `CandidateLogicalASAPDAGs`, `cost_sorted`, `global_selection`, and the interface
[input, output, and workflows](input-output-workflow.md) describes.

```text
PlanningWorkload ──lowering──▶ ParsedWorkload ──OptimizationPass──▶ PlanOutput
    + frontend deps                            + models
```

---

## 2. The types

This section introduces three key interfacing types of the unified workflow.

The following diagram illustrates the flow of data through the unified workflow:

`e2e_plan` is the outer, light-blue box: a prepared workload goes in one end, the selected plan comes out the other.
Inside, the workflow is composed of 2 phases: A fixed lowering phase and a pluggable optimization phase.
`OptimizationInput` is the intermediate type between the lowering and optimization phases.

```mermaid
flowchart TD
    U["UserInput"]
    OUT["PlanOutput"]

    subgraph e2e_plan
        direction TB
        L["lowering"]
        O["OptimizationInput"]
        PASS["OptimizationPass: Stage1ToStage3Pass, or another implementation"]
        L --> O --> PASS
    end

    U --> L
    PASS --> OUT

    classDef data fill:#fde68a,stroke:#b45309,color:#1f2937
    class U,O,OUT data
```

Details of these types are provided below.

### `UserInput`

| Field | Meaning |
|---|---|
| `workload` | `&PlanningWorkload` |
| `frontend_specific` | `Sql { catalog }` / `Promql` / `Metricsql`; fixed by `query_workload.language` |
| `models` | Cost model, accuracy model, evidence provider; `PlanningModels::builtin()` for the defaults. `Stage1ToStage3Pass` reads the accuracy model and the evidence provider, not the cost model |
| `pass` | `None` uses `Stage1ToStage3Pass` |

### `OptimizationInput`

```rust
pub struct OptimizationInput<'a> {
    pub workload: &'a ParsedWorkload,
    pub models: PlanningModels<'a>,          // same type UserInput uses
}
```

`OptimizationInput` is a `UserInput` without the query frontend.

### `PlanOutput`

```rust
pub struct PlanOutput {
    pub plans: Vec<QueryPlan>,                   // one per operator entry, in entries() order
    pub scalar_roots: Vec<(usize, ScalarExpr)>,  // standalone scalar entries
    pub scalar_plans: Vec<QueryPlan>,            // the operator sub-DAGs they read
    pub selection: Option<Selection>,            // how plan selection chose, if the pass selects
    pub tumbling_window_retention_ms: BTreeMap<PhysicalASAPNodeId, u64>, // kept tumbling-window chains' retention
}

pub struct QueryPlan {
    pub entry_index: usize,      // index into QueryWorkload::entries()
    pub root: Rc<OperatorNode>,  // selected post-ASAP DAG; shared nodes are the same Rc
}
```

`Stage1ToStage3Pass` returns the selected plan's roots, as Stage 2's realizer
built them with each node's timing and lifetime, and with the weight
proofs Stage 3 made applied; `PlanOutput::physical_asap_dag()` exports them. Physical ASAP-aware optimization decides per
sub-DAG whether to materialize, and whether at ingestion or query time, from
ProjectASAP/ASAPPlanner#604 on.

---

## 3. The pluggable optimization pass

The optimization pass is fully pluggable, as long as the end-to-end behavior is satisfied.
The `Stage1ToStage3Pass` described below is used by default.

### 3.1 `Stage1ToStage3Pass` — Stage 1 to Stage 3

`Stage1ToStage3Pass` runs Stage 1 (logical ASAP-aware optimization), Stage 2
(physical ASAP-aware optimization) and Stage 3 (plan selection) of
[planner-layering.md](../proposals/planner-layering.md) through the facade's
`run_planning` and is registered under the name `stage1-to-stage3`. It replaced `MajorPass`, the
legacy replacement search; the coverage this gives up until Pass 2 is
tracked in ProjectASAP/ASAPPlanner#580.

| Step | Call |
|---|---|
| Prepare roots | Entries in `entries()` order, the accuracy target from each entry's `requirements`; PromQL operator roots carry the series identity (`with_promql_series_identity`) where it has a realization |
| Stage 1: logical ASAP-aware optimization | `pass1_memo` (Pass 1), then `generate_logical_asap_memo_candidates` (Pass 2) over every tumbling-window width |
| Stage 2: physical ASAP-aware optimization | `generate_physical_asap_memo_candidates` |
| Stage 3: plan selection | `select_plan`: select one plan under the cost model and build it (`PhysicalASAPDAG`) |

`run_planning` runs these steps over the query-language frontends' roots
(Stage 0) and returns `PlanningRun`: Pass 1's candidates, the Pass 2 and
Stage 2 outputs, the selection, the selected plan and a report; the `asap_planner` devtool shows them.

`ReplacementStrategy` remains a concept of the legacy candidate search, which
no pass uses any more.

### 3.2 Plugging in another pass

To plug in another optimization pass, we only need to implement the trait:

```rust
pub trait OptimizationPass {
    fn name(&self) -> &'static str;
    fn optimize(&self, input: OptimizationInput<'_>) -> Result<PlanOutput, OptimizeError>;
}

struct MyPass { /* its own configuration */ }

impl OptimizationPass for MyPass {
    fn name(&self) -> &'static str { "my-pass" }
    fn optimize(&self, input: OptimizationInput<'_>) -> Result<PlanOutput, OptimizeError> { .. }
}
```

Then run it over the lowered workload; `e2e_plan` always runs
`Stage1ToStage3Pass`:

```rust
let output = optimize(&my_pass, optimization_input)?;
```

### 3.3 The existing workflows, in this shape

[Input, output, and workflows](input-output-workflow.md) describes two ways to
use the candidate space. The second is what a pass produces; the first stays
on the old interfaces.

| Workflow there | Here |
|---|---|
| Ranked view (`cost_sorted`) | Not covered by this design, you should handle it with old interfaces |
| Selection and DAG assembly | `PlanOutput` |

Selection and assembly are no longer a call sequence the caller drives.
Following is an example of how the old workflow maps to the new interface.

```rust
// Before — from a PlanningWorkload and a catalog.

// 1. Lower every normalized entry, and record which entry each root came from.
let mut roots = Vec::new();
for (index, entry) in workload.query_workload.entries().enumerate() {
    let accuracy = entry.requirements.accuracy.target();
    let expr = lower_sql_dialect(&entry.query.0, &catalog, dialect.clone(), accuracy.clone())
        .await?;
    roots.push((index, expr, Some(accuracy)));
}

// 2. Search for candidates.
let strategies = default_strategies_with_evidence(&cost_model, &evidence);
let space = search_workload_with_targets(roots, &strategies, &accuracy_model);

// 3. Select once for the whole workload.
let selection = space.global_selection(&cost_model);

// 4. Assemble once per root, then share common sub-DAGs across roots.
let mut assembled = Vec::new();
for (index, root) in &space.roots {
    if let Some(dag) = selection.assemble_selected_dag(root)? {
        assembled.push((*index, dag));
    }
}
let plans = share_common_sub_dags(assembled);
```

```rust
// After.
let output = e2e_plan(
    UserInput::new(&workload, FrontendInput::Sql { catalog: &catalog },
                   PlanningModels::builtin())
).await?;
```

Step 1 is where the binding lived: the `Id` carried through the roots tuple had
to agree with `entries()` order, and nothing checked that it did. The default
pass no longer runs these steps; another pass need not run any of them.

## 4. Code layout

| Crate | What it holds |
|---|---|
| `asap-types` | `ParsedWorkload` |
| `asap-stage3-plan-selection` | Stage 3: `select_plan`, `Selection` |
| `asap-planner` *(new)* | `e2e_plan`, `UserInput`, `FrontendInput`, lowering dispatch; `OptimizationPass`, `OptimizationInput`, `PlanOutput`, `PlanningModels`, `optimize`, `Stage1ToStage3Pass`, `run_planning` |

```text
asap-planner ──┬──> asap-frontend-{sql, promql, metricsql}
               ├──> asap-stage0-memo ──> asap-types
               ├──> asap-stage1-pass1-per-computation-candidates ──> asap-types, asap-accuracy
               ├──> asap-stage1-pass2-reuse-candidates ──> asap-types
               ├──> asap-stage2-physical-optimization ──> asap-types
               └──> asap-stage3-plan-selection ──> asap-types, asap-cost, asap-accuracy
```

`asap-planner` is separate because it is the only crate depending on every
frontend; before it, the sole facade re-exporting more than one was
`asap-devtools`, a developer-tools crate. It is also the only crate that
depends on every stage, so it orchestrates them; `PlanningModels` lives in
it, and it gives each stage only its part (Pass 2 gets the accuracy
evidence, Stage 3 `CostInputs`).

---

## Related

* [ASAPPlanner input, output, and workflows](input-output-workflow.md)
* [Searching over plans](asap-aware-plan-search.md) — the legacy candidate search
* [Planner/runtime responsibilities](planner-runtime-contract.md)
* [Public library reference](../../../library-user-guide/plan-a-workload.md)
