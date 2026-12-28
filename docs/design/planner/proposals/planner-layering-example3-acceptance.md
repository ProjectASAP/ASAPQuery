# Planner layering, Example 3: acceptance spec

> **Historical document.** This acceptance spec is kept for reference only. The acceptance tests and test helpers it names were removed, and it does not describe the current code or tests.

Audience: planner designers and the implementer of Pass 2's
window-composition rule.
Source: [planner-layering.md](planner-layering.md), "Example 3: Aggregation over
windows" and the Pass 2 section. Tests:
`crates/core/planner/asap-planner-integration-tests/tests/planner_layering_example3.rs` (helpers in
`tests/planner_layering_common/`; the Example 3/4 workloads and the stage
pipeline in `asap_devtools::{planner_layering_examples, planning_stages}`).
Devtool: `asap_planner --workload
tools/planner/dag-viewer/workloads/planner-layering/example3a.json --run-until stage3`
and the same with `example3b.json` (with `--ignore-accuracy-guarantees`,
DDSketch is not rejected). Both run every candidate (2,187 physical for 3a:
243 from Pass 1, each with 3 Pass 2 shared-input candidates, 972 logical,
and each shared input also built once per evaluation) through plan
selection; in the former `stage_pipeline` (a historical record),
`--max-displayed` (default 64) limited only how many the document showed,
so 3a selects P485: KLL for all five queries.

This spec was written by a test designer who does not implement the stages.
Tests run the stages through `planner_layering_common::run_stages`, which
calls `run_planning_stages`, the pipeline `asap_planner` runs. A test
that needs a missing feature is `#[ignore]`d with the PR that delivers it.

## Workload

Shared data workload, except Pattern A's `arrival` is `Mixed`.

**Pattern A.** One `query_batch`, `invocations: 1` at T, `ad_hoc`, ε = 0.005,
δ = 0.01. Tests use T = 2026-01-01T00:00:00Z and a 365-day year.

| Query | `lookback` | `as_of` |
|---|---|---|
| q1 `quantile_over_time(0.99, latency_ms[5y])` | 5 y | T |
| q2 `quantile_over_time(0.99, latency_ms[1y])` | 1 y | T |
| q3 `quantile_over_time(0.99, latency_ms[1y] offset 1y)` | 1 y | T − 1 y |
| q4 `quantile_over_time(0.99, latency_ms[1y] offset 2y)` | 1 y | T − 2 y |
| q5 `quantile_over_time(0.99, latency_ms[3y] offset 2y)` | 3 y | T − 2 y |

**Pattern B.** `quantile_over_time(0.99, latency_ms[5m])`, every 1 min,
`lookback` 5 m, `as_of` evaluation time, ε = 0.01, δ = 0.01, ≤ 200 ms.

## Expected candidates per stage

| Stage | Doc | Today |
|---|---|---|
| Query-language frontends | A: five scan → range → quantile chains. B: one. | Same; q3–q5 also have a `time_shift`. |
| Logical ASAP-aware optimization, Pass 1 | A: exact or KLL over its own interval per query, 2⁵ = 32. B: exact, KLL. | A: exact, KLL (k = 547), DDSketch per query, 3⁵ = **243**. B: exact, KLL (k = 269), DDSketch, **3**. |
| Logical ASAP-aware optimization, Pass 2 | A: window composition adds one EH of KLLs over [T − 5 y, T], one merge + p99 estimate per query, plus a candidate for every grouping of two or more queries onto shared window summaries ("hundreds"). B: each Pass 1 option × {none, sliding L = 5 min s = 1 min (5 active windows), 1-min tumbling (merge 5)} = 6. Independent kept. | Identical-expression rule: each Pass 1 candidate also gets its shared-input candidates (A: 3 per Pass 1 candidate; B: none). Window-composition rule, tumbling windows only: B's KLL and DDSketch each also come as 1-min tumbling windows (a `SummaryTumblingWindowChain` of 5, merged before the p99 estimate), **5** in all; A is run once, so it gets none. No sliding windows or EHs. |
| Physical ASAP-aware optimization | See Example 4. | Each logical candidate with every sub-DAG `Lifetime::None` (A: 972; B: 5), plus, for A, each highest shared input (a scan or a shift) also built once per evaluation, `(QueryTime, OneEvaluation(Memory))` (A: 2,187 in all), and, for B, each tumbling-window chain maintained `(IngestionTime, AcrossEvaluations(Memory))` (B: 7 in all). |
| Plan selection | Not stated for Example 3. | A: 288 valid, 1,899 invalid: every candidate with a DDSketch misses the rank target (its bound is relative). KLL for all five queries (P485) is selected at 207,189.43 per second (cost model 1); all exact costs 327,132,784.05, about 1,600 times as much, its values held for the whole of each long query. B: KLL (P2, 2.363 per second); the 1-min KLL tumbling windows rebuilt at every evaluation cost 3.611 (the same rows and updates plus merging 5 tumbling windows per series, and the tumbling windows held while the query runs); maintained at ingestion time they keep six tumbling windows of 1,000,000 per-series KLLs for 654.54; exact costs 2.458; DDSketch, whole or in tumbling windows, misses the rank target. Every valid B plan meets 200 ms: 126 ms for the whole-window KLL, 131 ms for the rebuilt tumbling windows, 7 ms for the maintained tumbling windows, 144 ms exact. |

## Invariants and tests

### Pattern A

| Invariant | Test | Status |
|---|---|---|
| Both workloads are valid; Pattern B repeats every 1 min over 5 min | `workload_encodes_example3` | passes |
| Each query lowers to scan → (time shift) → range → quantile | `stage0_query_language_frontends_a_lowers_each_query_to_its_interval` | passes |
| One summary-free frontend DAG; the queries share no node | `stage0_query_language_frontends_a_one_summary_free_dag_without_sharing` | passes |
| Each query has an exact and a KLL option | `stage1_logical_asap_optimization_a_pass1_offers_exact_and_kll_per_query` | passes |
| Five independent KLLs, each read by one query, all the same size | `stage1_logical_asap_optimization_a_keeps_five_independent_klls` | passes |
| The identical-expression rule shares only raw input (scan, range, shift) and keeps the unshared candidate | `stage1_logical_asap_optimization_a_identical_expression_rule_shares_only_raw_input` | passes |
| One EH of KLLs over ≥ 5 y is read by all five queries; each has its own merge feeding a p99 estimate | `stage1_logical_asap_optimization_a_window_composition_adds_one_eh_for_all_five` | ignored: ProjectASAP/ASAPPlanner#628, ProjectASAP/ASAPPlanner#634 |
| The EH candidate coexists with the five independent KLLs | `stage1_logical_asap_optimization_a_keeps_independent_and_shared_window_summaries` | ignored: ProjectASAP/ASAPPlanner#628, ProjectASAP/ASAPPlanner#634 |
| Every pair of queries shares a window summary in some candidate | `stage1_logical_asap_optimization_a_window_composition_groups_every_pair` | ignored: ProjectASAP/ASAPPlanner#628, ProjectASAP/ASAPPlanner#634 |
| One selected id, the rest explained; the selected plan is the cheapest valid one | `stage3_plan_selection_a_selects_cheapest_valid` | passes |
| Each node of a valid candidate is charged once per consuming query while `Lifetime::None`, once when materialized | `stage3_plan_selection_a_charges_each_node_per_consuming_query` | passes |
| For the same per-computation choices, sharing the scan costs no more than separate scans | `stage3_plan_selection_a_shared_scan_is_not_costlier` | ignored: ProjectASAP/ASAPPlanner#632 (see ambiguity 7) |

### Pattern B

| Invariant | Test | Status |
|---|---|---|
| The query lowers to scan → range 5m → quantile, no summary | `stage0_query_language_frontends_b_lowers_to_one_range_quantile` | passes |
| Exact and KLL options | `stage1_logical_asap_optimization_b_pass1_offers_exact_and_kll` | passes |
| Each summary option appears with no window, a 5-min sliding window with a 1-min slide, and 1-min tumbling windows | `stage1_logical_asap_optimization_b_window_composition_adds_sliding_and_tumbling_per_option` | ignored: sliding (ProjectASAP/ASAPPlanner#522) |
| Each summary option appears with no window and as 1-min tumbling windows, 5 merged before the estimate | `stage1_logical_asap_optimization_b_window_composition_adds_tumbling_per_mergeable_option` | passes |
| Window parameters are legal: L divides W; s divides L and the evaluation interval; a tumbling length divides W and the interval | `stage1_logical_asap_optimization_b_window_parameters_are_legal` | passes |
| Sliding with L = W has no merge; tumbling merges before the estimate | `stage1_logical_asap_optimization_b_merge_only_where_the_window_form_needs_it` | ignored: sliding (ProjectASAP/ASAPPlanner#522) |
| A window form that merges uses a mergeable summary (KLL, DDSketch), in both patterns | `stage1_logical_asap_optimization_window_merges_use_mergeable_summaries` | passes |
| One selected, cheapest valid, each node charged once per consuming query | `stage3_plan_selection_b_selects_cheapest_valid` | passes |
| Tumbling windows rebuilt at query time cost the whole build plus the merge; whole-window KLL is selected | `stage3_plan_selection_b_tumbling_windows_rebuilt_at_query_time_add_the_merge` | passes |

**Reading window summaries.** Tests read a build's window summary through
`planner_layering_common::window_form(dag, build)`: a `SummaryTumblingWindowChain` is
`Tumbling { length_ms }` (its tumbling-window width), and any other build `None`.
`Sliding { length_ms, slide_ms }` and `ExponentialHistogram { horizon_ms }`
wait for their IR. Merges are read as `SummaryMerge` nodes between the build
and the `SummaryEstimate`.

## Ambiguities and conflicts with the planner

1. **Pass 1 families.** The doc offers exact and KLL; the planner also offers
   DDSketch, which plan selection rejects against the rank targets. Tests
   check presence of exact and KLL, and require window forms for every
   summary option.
2. **Exact in window forms.** Pattern B counts 2 × 3 = 6, so the exact option
   also gets sliding and tumbling forms. Tumbling needs a mergeable exact
   state for quantiles (the retained values), which the planner has no
   accumulator for. Tests do not require window forms for exact.
3. **Groupings.** "One candidate for every way of grouping two or more queries
   onto shared window summaries" leaves open whether a grouping is a set
   partition (several shared summaries at once) and how ungrouped queries
   combine with their Pass 1 options. Tests require only every pair and all
   five.
4. **Yearly tumbling windows** "would also work" for Pattern A. The doc does
   not say whether Pass 2 generates them. Tests neither require nor forbid
   them.
5. **EH accuracy.** A boundary inside an EH bucket is approximate. Whether the
   accuracy model charges that against ε = 0.005 is not stated; not tested.
6. **`as_of` and `offset`.** The table gives `as_of` = T − 1 y and the query
   text has `offset 1y`. We read `as_of` as the window's end (the result of
   the offset at T), not as a second shift. The frontend lowers the offset
   from the text.
7. **Plan selection statistics.** A scan reads the window above it, through
   any time shift, a time shift is free, and a 1-y range over a shared 5-y
   scan keeps one year of rows. A shared scan that is not materialized is
   still charged once per query at the longest window it serves, so sharing
   it costs more than separate scans, and the invariant test waits on ProjectASAP/ASAPPlanner#632.
8. **Identical-expression sharing.** Not mentioned by the doc. The planner
   shares the `latency_ms` scan and the 2-y time shift read by q4 and q5
   (the shift sits below the range).
9. **Additional sliding forms.** L shorter than W (merged) is allowed by the
   Pass 2 rules but not listed for Pattern B. Tests allow extra forms.
10. **Latency.** Plan selection checks Pattern B's ≤ 200 ms; every valid
    candidate meets it (see the table above).
