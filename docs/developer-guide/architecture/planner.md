# Planner architecture

The planner library: its stages, its intermediate representations and its cost and accuracy models.

The planner lives in `crates/core/planner/`, one crate per stage. The
facade `asap-planner` runs the stages in order; the stages never call each
other.

| Step | Crate | Produces |
|---|---|---|
| Stage 0: frontends | `asap-frontend-promql`, `asap-frontend-metricsql`, `asap-frontend-sql`, `asap-frontend-sil` | Each query lowered to the [Pre-ASAP IR](../planner/pre-asap-ir.md) (exact operators only) |
| Stage 0: memo | `asap-memo` (`Memo::from_queries`) | The workload's distinct sub-expressions, hash-consed into memo groups |
| Stage 1, Pass 1 | `asap-stage1-pass1-per-computation-candidates` | Each computation's candidates: exact, exact accumulators and summaries |
| Stage 1, Pass 2 | `asap-stage1-pass2-reuse-candidates` | Candidates that reuse other groups' results (sharing, roll-up, tumbling-window chains) |
| Stage 2 | `asap-stage2-physical-optimization` | Physical candidates: when each node runs and how long its result is kept |
| Stage 3 | `asap-stage3-plan-selection` | The selected `PhysicalASAPDAG`, chosen by a MILP under the cost model |
| Source phase | `asap-source-pushdown` | Which nodes a source such as the collector computes before ingest |
| Parallelism phase | `asap-parallelism` | The `ParallelismPlan` for the data plane's threads |

The models are shared by the stages: `asap-accuracy` (which candidates
meet an accuracy target) and `asap-cost` (what a node and a plan cost).
`asap-types` holds the IR and plan types and depends on no workspace crate;
`asap-memo` holds the memo and the types one stage hands the next;
`asap-executor` runs a plan and is what the data plane executes plans with.

Read next:

- [ASAP-aware mapping architecture](../planner/asap-aware-mapping-architecture.md): each stage mapped to its code.
- [Planning stages design](https://github.com/ProjectASAP/AsapDB/blob/main/docs/design/planner/proposals/planner-layering.md): why the stages are split this way.
- [Planner developer docs](../planner/index.md): contracts, IR references, snapshots.
- [Glossary](../../user-guide/concepts/glossary.md): the internal terms (memo, candidate, Pre-ASAP IR).
