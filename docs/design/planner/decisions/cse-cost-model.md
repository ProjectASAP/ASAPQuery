# Common sub-DAG sharing: rule-based vs. cost-based framework (issue ProjectASAP/ASAPPlanner#237)

> **Status: historical.** This document describes the legacy replacement
> search (strategies, `CandidateLogicalASAPDAGs` as a Rust type, cost-model
> ranking and `global_selection`), which has been removed. The planner now
> plans through the stages of the [planning stages design](../proposals/planner-layering.md). The
> document is kept as a record of the design.

> Status: accepted decision for the implementation described here.

## Context

Sub-DAG sharing means multiple consumers reference one operator and its
upstream dependencies. Common sub-DAG sharing uses CSE (common subexpression
elimination) to identify eligible, structurally identical computations. A
shared logical node records an opportunity for reuse; selecting maintained
state or independent execution is a separate planning decision.

`share_common_sub_dags` (now Stage 0's
[`Memo::from_queries`](../../../../crates/core/planner/asap-memo/src/logical/memo/from_queries.rs), hash-consing through
`Memo::find_or_add_group`)
(issue ProjectASAP/ASAPPlanner#223 stages 1-2, PR ProjectASAP/ASAPPlanner#235) already *detects* every structurally-identical,
legally-shareable (`Schema::unique_keys`-gated) sub-DAG and shares it
**unconditionally** — there is no cost gate on top of legality. This document
decides the framework for stage 4, "wire workload-level CSE credit into
`CostModel`" — turning "these two sub-DAGs are the same computation" into
"and it's actually worth maintaining one shared summary for them."

## The two textbook framings (as posed in ProjectASAP/ASAPPlanner#237)

| Framework | Mechanism | CSE policy |
|---|---|---|
| Volcano/Cascades (SQL Server, Snowflake, Calcite) | cost-based: explores a plan space via DP + memo | share iff a real cost comparison (materialize/maintain vs. recompute-per-site) favors it |
| System R (classic) | heuristic: fixed rules over basic statistics | share whenever a fixed rule says to (e.g. "referenced more than once"), no per-case comparison |

## Decision: cost-based (Volcano/Cascades), implemented for real

This lands as an actual cost comparison, not a documented-but-unimplemented
shape. `CostModel::cse_share_decision` (`crates/asap-aware-mapping/src/cost_model.rs`, since removed)
compares two real, overridable cost estimates for every CSE candidate with
two or more consumers:

- `cse_recompute_cost(candidate) * candidate.consumer_count` — the total cost
  of recomputing the sub-DAG independently at every use site.
- `cse_shared_maintenance_cost(candidate)` — the cost of keeping one shared
  summary alive and continuously updated for the workload's lifetime.

Share iff the shared-maintenance cost is no greater than the total recompute
cost. This is a genuine Volcano/Cascades-style decision: a real, per-candidate
cost comparison, not a fixed "always share when legal" rule.

Why cost-based and not pure System R: a shared summary here is not a free win
the way sharing a relational scan is in a textbook OLTP optimizer — it is a
sketch/accumulator that (per this crate's stated purpose: *workload*-level
planning, not single-query) is typically kept **continuously updated** as new
data arrives, for as long as the workload runs, regardless of how often it's
actually read. A structurally-shareable sub-DAG that is cheap to recompute on
demand, or rarely queried, can cost more to keep alive as a standing shared
summary than to just recompute independently at each of its (few, or cheap)
use sites. A blanket "always share" rule cannot express that trade-off; a
cost comparison does, without needing a separately hardcoded cheap-threshold
carve-out — a cheap-to-recompute candidate naturally loses the comparison on
its own.

This decision does not need search infrastructure of its own. Issue ProjectASAP/ASAPPlanner#252's
MEMO-based search engine (`CandidateLogicalASAPDAGs`/`TargetSubDAGCandidates` in `replacement.rs`) already
enumerates and ranks the larger, workload-wide candidate space. The choice
between sharing and recomputing one already-detected CSE candidate is binary,
so `CandidateLogicalASAPDAGs::cost_sorted` reuses one direct
`CostModel::cse_share_decision` comparison per group. This preserves the
policy described here—compare costs rather than applying a fixed rule—inside
the larger search engine. `search_workload_with`'s
target-discovery pass still computes the true `consumer_count` for each
candidate via a whole-workload traversal before any ranking happens — the
decision is made from full knowledge of the workload's sharing structure, the
same way a real cost-based optimizer would.

## Layering constraint

`share_common_sub_dags` (now `Memo::from_queries` in `asap_memo`, with
`Memo::find_or_add_group` in `asap_memo`) lives in `asap-types::pre_asap` — a lower layer that
`asap-aware-mapping` (which owns `CostModel`) depends on, never the reverse.
Detection therefore cannot consult cost even if it wanted to. This is why
stage 1/2's detection stays unconditional (correctly, as a legality-only
gate) and the cost-aware decision is applied downstream, in
`asap-aware-mapping`, after detection rather than fused into it.

## Where it hooks in

`CandidateLogicalASAPDAGs::cost_sorted` (`crates/asap-aware-mapping/src/replacement.rs`, since removed)
is where this hooks in today. `search_workload_with` computes each shared
sub-DAG's true `consumer_count` across the whole workload up front (the same
role `implement_workload_with`'s pre-pass used to play, before that function
was retired along with `bind.rs` — this crate no longer commits to one
physically-materialized answer at all; picking and building one final
`SummaryNode` per shared sub-DAG is a downstream deployment's job, not this
crate's). For a `TargetSubDAGCandidates` whose candidates are a
`SharedSubDAGStrategy` (`crates/asap-aware-mapping/src/replacement.rs`, since removed)
share-vs-recompute pair, `cost_sorted`'s ranking step (`rank_group`/
`cse_preference`) asks `CostModel::cse_share_decision` once per group — using
one representative bound `SummaryNode` built just for that comparison, not
cached anywhere — and sorts the pair so the preferred candidate (`Share` or
`RecomputeIndependently`) comes first. Both candidates are still returned;
ranking never drops one: a `CostModel` orders and parameterizes candidates; it
does not prune them.

## Defaults

`cse_recompute_cost`'s default is a structural-size proxy: `OperatorNode::reachable(root).len()`,
the number of *unique* nodes in the sub-DAG's DAG (deduplicated by `Rc`
pointer identity), not a raw serialization length. This distinction matters
here specifically — a `CseCandidate`'s sub-DAG is, by definition, something
CSE already found sharing in, so it generally has internal sharing; a naive
per-path size measure (a full `serde_json` serialization, or a recursive
walk with no identity tracking) would re-count any descendant the sub-DAG
already shares internally once per parent that reaches it, over-stating the
real cost of holding or recomputing it once. `cse_shared_maintenance_cost`'s default
is a small per-`SummaryFamilyType` weight table (exact accumulators cheapest,
sketches/samples/wavelets/stat-models progressively more expensive to keep
continuously updated) scaled to the same order of magnitude as typical
sub-DAG sizes. Both are documented as coarse heuristic proxies — a real
deployment with actual memory/update-cost/query-frequency knowledge overrides
either or both, same as `size_params` already lets a deployment override
`asap-plan`'s built-in sizing formulas without forking anything else.

## Scope

This decision, and `cse_share_decision`'s wiring into `CandidateLogicalASAPDAGs::cost_sorted`
(originally into `implement_workload_with`, before `bind.rs` was retired —
see above), close out ProjectASAP/ASAPPlanner#223's stage 4 and ProjectASAP/ASAPPlanner#212's original "add CSE" tracking
issue. Stage 3 (`dag_export::structural_hash` unification) landed separately
in PR ProjectASAP/ASAPPlanner#244.
