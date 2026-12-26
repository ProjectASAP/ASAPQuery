# Target candidate and DAG assembly API migration (#456)

> **Status: historical.** The candidate and DAG-assembly API this migration
> renamed (the legacy search's target candidates, `CandidateLogicalASAPDAGs`,
> `GlobalSelection`) has been removed. Stage 1 now produces
> `LogicalCandidate`s, Stage 2 `PhysicalCandidate`s, and Stage 3's
> `select_plan` the `Selection`; see [the architecture](asap-aware-mapping-architecture.md).
> The table is kept as a record of the rename.

This source-only rename follows the input/output/workflow design in #445.
Candidate generation, ordering, accuracy checks, selection, and runtime behavior
are unchanged. #453 separately defines the integration API surface.

| Previous name | New name | Meaning |
|---|---|---|
| `CandidateLogicalASAPDAGs::groups()` | `CandidateLogicalASAPDAGs::target_subdag_candidates()` | Iterate candidate sets, one per target, in discovery order |
| `CandidateLogicalASAPDAGs::group_for(target)` | `CandidateLogicalASAPDAGs::candidates_for_target(target)` | Look up one target's candidate set |
| `SelectedGroup` | `TargetSubDAGSelection` | Selected choice and usage information for one target; the choice may be absent |
| `GlobalSelection::groups()` | `GlobalSelection::target_selections()` | Iterate decisions, not alternative sets |
| Error variant `Materialize` | `AssembleDAG` | Wrap an underlying `RealizationError` from DAG assembly |
| Internal `materialize_inner` / `materialize_residual` | `assemble_target` / `assemble_residual` | Assemble selected nodes, not runtime materialized views |
| Internal assembly cache `materialized` | `assembled_nodes` | Preserve shared node identity (now `Rc<OperatorNode>`, see below) |

Update imports and calls together; old public names are not retained as aliases.
Downstream Rust integrations using these symbols must migrate. No serialized
plan schema changes. SQL grouping and physical materialization keep their names.

The earlier #445 renames (`TargetSubDAGCandidates`,
`RankedTargetSubDAGCandidates`, `assemble_selected_dag`) are prerequisites, not
additional changes here.

The workflow remains one selection call per workload followed by one assembly
call per query root. Stage 2 materialization (#509) decides when each summary is
built, and Stage 3 its retention.

## Later: unified operator IR (operator flattening)

The pre-ASAP and post-ASAP trees became one IR in `asap_types::ir`. Every
node is an `Rc<OperatorNode>` whose `operator` is `Operator::NonASAP(NonASAPOp)`
or `Operator::ASAP(ASAPOp)`. Old public names are not kept as aliases.

| Old | New |
|---|---|
| `Rc<QueryExpr>` (pre-ASAP) | `Rc<OperatorNode>` holding `Operator::NonASAP(NonASAPOp)` |
| `Rc<SummaryNode>` / `SummaryExpr` (post-ASAP) | The same `Rc<OperatorNode>`; summary steps are `Operator::ASAP(ASAPOp)` |
| `SummaryExpr::KeepPreAsap(q)` | The non-ASAP sub-DAG itself; `retain_exact` only adds an exact `guarantee` |
| `SummaryExpr::ValueOperation { .. }` over an evaluation | An ordinary `NonASAPOp` (`Project`, `Filter`, `Sort`, `Limit`, `Aggregate`) reading an ASAP node; `FinalizeExactAccumulator`, `MaintainPopulation`, `EvaluatePopulation` are `ASAPOp` variants |
| `Replacement::Summary(..)` / `Replacement::Rewrite(..)` | `Replacement::SubDAG(Rc<OperatorNode>)`; `is_logical_rewrite` tells them apart |
| `SummaryFamilyType` | `FieldDataType` (its non-`Plain` variants) |
| Timing stored on post-ASAP nodes | `OperatorNode::timing`, `None` until `ir::timing::apply_physical_properties` writes it from a `PhysicalPropertiesAssignment` (default: all query time) |
| `UnresolvedQueryExpr` + `asap_types::pre_asap::resolve_root` | `UnresolvedOp` / `UnresolvedScalar` + `asap_frontend_common::resolve_root` |
| `pre_asap::canonicalize`, `pre_asap::cse::share_common_sub_dags` | `asap_frontend_common` `canonicalize` (crate-private), `memo_of_queries` (`asap_stage0_memo`, `crates/core/planner/asap-stage0-memo/src/lib.rs`), hash-consing through `Memo::find_or_add_group` (`crates/core/planner/asap-types/src/stages/logical/memo/hash_consing/mod.rs`) |
| `asap_types::post_asap::compile_post_asap_dag` (wire version 5, `Fallback`/`Binary`/`Value` payloads) | `asap_types::plan::physical_asap_dag::compile_physical_asap_dag` (`PhysicalASAPDAG`, carried in the plan file versioned by `asap_planner::INSTALLABLE_PLAN_WIRE_VERSION`: one node per operator, `Operator<NodeId>` payloads, `ScalarRef` edges); input must be timed |
| Exported schema JSON `columns` | `fields` |

Field and schema details: [Pre-ASAP IR](pre-asap-ir.md) and
[Post-ASAP IR](../design_docs/concepts/post-asap-ir.md).
