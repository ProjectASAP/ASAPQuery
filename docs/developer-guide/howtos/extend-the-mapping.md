# Extend ASAP-aware mapping

Audience: developers adding planner behavior. Read the
[architecture](../planner/asap-aware-mapping-architecture.md) and the
[contracts](../planner/asap-aware-mapping-contracts.md) first. Each recipe lists the
files to change and the tests to add; keep each change inside the stage that
owns the decision.

## 1. Add a summary family

A new sketch that Pass 1 can offer for an intent.

1. **Type.** `SketchAlgorithm` is `asap_sketchlib`'s algorithm enum, so the
   algorithm must exist in the library first; its summary type is
   `FieldDataType::Sketch(algorithm)`. Add its parameters to `SketchParams`
   (`crates/core/planner/asap-types/src/summary_type/parameters.rs`) and its predefined list to
   `parameter_list`.
2. **Capability.** Its row, which inputs it can merge and which statistics
   it answers with the merged error, is the library's family-capability
   table (`SketchAlgorithm::capability`), read unchanged by
   `SummaryTypeCapability::of`
   (`crates/core/planner/asap-types/src/summary_type/capability.rs`). Pass 2's sharing,
   tumbling window and rollup rules read only this table. Which readouts the executor
   evaluates is its own declaration, `EVALUATED_READOUTS`
   (`crates/core/planner/asap-executor/src/capability.rs`); add the family's readouts there
   once the executor answers them.
3. **Offer and size.** Place it in `summary_realization::ALGORITHM_PREFERENCE`
   (`crates/core/planner/asap-stage1-pass1-per-computation-candidates`): `summary_candidates` offers it, in
   that order, for every intent whose statistic its capability row answers.
   To size it, add its list in `crates/core/planner/asap-types/src/summary_type/parameter_lists.rs` (`parameter_list`).
4. **Accuracy.** Add its error model under
   `crates/core/planner/asap-accuracy/src/guarantee/` and return
   it from `theoretical_guarantee`, evaluated at the required failure
   probability. Without a guarantee, every candidate that uses it is
   rejected.
5. **Cost.** Give it a state size (the library's `theoretical_memory_bytes`
   for the type the executor builds; KLL keeps the planner's own formula)
   in `sketch_state_bytes` (`crates/core/planner/asap-cost/src/node/state_bytes/mod.rs`),
   its per-row and per-merge CPU in
   `crates/core/planner/asap-cost/src/node/operations_per_unit.rs`
   (`update_terms_per_row`, `counters_updated_per_row`,
   `merge_terms_per_state`), and accept its parameters in
   `crates/core/planner/asap-cost/src/measured.rs` if deployments measure it. A new per-unit
   constant there also needs a `CostConstant` variant of the same name in
   `crates/core/planner/asap-cost/src/node/cost_terms.rs` and its arm in
   `CostConstant::operations_per_unit`, so `node_cost_terms` can name it;
   the `cost_terms` tests fail until it has one.
6. **Executor.** Wrap the `asap_sketchlib` implementation in
   `crates/core/planner/asap-executor/src/summaries/summary_kernels/` and register it in
   `summaries/factory/mod.rs` and `summaries/capability/mod.rs`. Gaps in the library are fixed upstream,
   not with a local copy.
7. **Labels.** Name it in `asap_planner_cli::candidate_labels`.

Tests: a Pass 1 test in `crates/core/planner/asap-stage1-pass1-per-computation-candidates/src/tests.rs`
that the intent gets the new candidate (and that a deployment without it
is not offered it); an estimator test beside the
estimator; an execution test in `crates/core/planner/asap-planner-integration-tests/tests/` such as
`frequency_execution.rs` or `kll_tumbling_window_execution.rs`.

## 2. Add a Pass 2 rule

A new way for computations of one Pass 1 candidate to share, split or reuse
work.

1. Add a memo rule under `crates/core/planner/asap-stage1-pass2-reuse-candidates/src/rules/`
   (for example `rollup/` or `topk.rs`): it adds candidates (and, when it
   needs them, groups) to the memo groups it implements, keeping every
   existing candidate. Read summary families only through
   `SummaryTypeCapability`. The helpers rules add candidates with live in
   `rules/candidates.rs`.
2. Declare it in `rules/mod.rs` and call it from `generate_logical_asap_memo_candidates`
   (`stage1-pass2-reuse-candidates/src/lib.rs`), after the
   existing rules.
3. Add its row to the Pass 2 rule table of the
   [design](https://github.com/ProjectASAP/ASAPQuery/blob/main/docs/design/planner/proposals/planner-layering.md).

A rule must keep every Pass 1 candidate, must not add a family or a readout,
and must keep the composed DAG's meaning. Stage 3 decides whether it pays off.

Tests: unit tests beside the rule in `pass2/memo/rules/` for when it applies
and when it must not; an end-to-end test like
`crates/core/planner/asap-planner-integration-tests/tests/reuse_rules.rs` that the planned workload
contains the candidate and that Stage 3 prices it.

## 3. Add a Stage 2 physical properties option

1. Add the `Lifetime` variant or the valid (timing, lifetime) pair
   (`crates/core/planner/asap-types/src/stages/physical/properties/mod.rs`, `PhysicalProperties::new` and
   `readable_at`) and its placement in
   `crates/core/planner/asap-types/src/ir/properties/timing.rs`, with its data-state edge rules.
2. Offer it in `crates/core/planner/asap-stage2-physical-optimization/src/candidate.rs`
   (`LIFETIMES`, `offered_physical_properties`; a per-group offer in
   `group.rs`), and gate it on the
   deployment input that allows it with a `PruneReason`.
3. Cost it in `crates/core/planner/asap-cost/src/node/usage/mod.rs` (`asap_cost::node_resource_usage_and_cost`): what it keeps in memory or on
   disk, and what each evaluation rebuilds.

Tests: Stage 2 unit tests for when the option is offered;
`crates/core/planner/asap-planner-integration-tests/tests/physical_properties_e2e.rs` and the Example 4
tests in `planner_layering_example4.rs`.

## 4. Add a Stage 3 check or a deployment input

- A new validity check goes in `select_plan` and rejects a candidate with a
  `Rejection { cause, reason }` whose `cause` is a new failed-check
  `RejectionCause` variant (listed in `RejectionCause::failed_a_check`); it never fails the whole selection
  unless the input itself is bad (a new `ErrorSelectingPlan` variant, documented
  as bad input).
- A new pricing input goes in `CostInputs` (validated in its
  `validate`); a new statement about the executor goes in
  `DeploymentCapabilities`. Both reach the stages through `PlanningModels`.
  A new deployment capability is three pieces: its field in
  `DeploymentCapabilities` (with a default that changes no plan), its
  expansion into `CandidateExclusion`s in
  `DeploymentCapabilities::exclusions`, and the `ExclusionSource` variant
  those exclusions carry. The facade expands the exclusions once and hands
  the list to Pass 1 and Stage 2; no stage reads the struct itself. When no
  `CandidateExclusion` field can say what the capability rules out, add the
  field to `CandidateExclusion` (with its `matches` test and the operators
  it applies to in `invalid_reason`).
- Expose it in `asap_planner` and in the
  [Plan Viewer guide](../../user-guide/plan-viewer.md).

Tests: a Stage 3 unit test that the check rejects exactly the candidates it
should, and a `crates/core/planner/asap-planner-cli/tests/asap_planner.rs` test for the flag.

## 5. Add a query-language construct

Lower the construct in its frontend (`crates/core/planner/asap-frontend-promql/src/promql.rs`,
`crates/core/planner/asap-frontend-sql/src/sql/`, `crates/core/planner/asap-frontend-metricsql/src/`) into
existing `NonASAPOp` nodes and `AggIntent`s. If it needs a new intent, add
it in `asap-types` and offer its candidates in Pass 1 (recipe 1). A construct
that cannot be represented is rejected with the frontend's
unsupported-feature error, never lowered approximately.

Tests: frontend tests for the lowering and its rejection cases; the corpus
tests (`analyze_corpora`, `variant_coverage`) show the coverage change.

## Checklist

- [ ] The decision is made in the stage that owns it (contracts §6).
- [ ] Every new public type, field and variant has a doc comment.
- [ ] Unit tests beside the code and one end-to-end test through the stages.
- [ ] The design document's examples still plan the same, or the change is
      explained: run the `planner_layering_example*` tests and
      `asap_planner --workload
      tools/planner/dag-viewer/workloads/planner-layering/example1.json --run-until stage3`
      (and `planner-layering/example2.json`, with `--sql-catalog-table` for
      each table in `tables.json`, `planner-layering/example3a.json` and
      `planner-layering/example3b.json`).
- [ ] The design, developer and user docs that name what changed are updated.
