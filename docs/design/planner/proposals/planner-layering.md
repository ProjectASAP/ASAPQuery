# ASAPPlanner Planning Stages Design

Status: proposal. Audience: designers and developers of ASAPPlanner and of the deployment
runtimes that run its plans.

Read Problem Definition for the motivation and requirements, ASAPPlanner Design
for the design intuition, assumptions and stage overview, the stage sections for
the rules, the examples for why the rules are needed, and Scenarios for how the
design is extended.

## Contents

- [Problem Definition](#problem-definition)
  - [Motivation](#motivation)
  - [Design Requirements for ASAPPlanner](#design-requirements-for-asapplanner)
- [ASAPPlanner Design](#asapplanner-design)
  - [Design Intuition](#design-intuition)
  - [Assumptions](#assumptions)
  - [ASAPPlanner System Overview: Planning Stages](#asapplanner-system-overview-planning-stages)
  - [The stages over a memo of sub-expressions](#the-stages-over-a-memo-of-sub-expressions)
    - [Memo components](#memo-components)
    - [Example: one query through the memo](#example-one-query-through-the-memo)
    - [Algorithm: memo to candidate DAGs](#algorithm-memo-to-candidate-dags)
    - [How the search uses the memo](#how-the-search-uses-the-memo)
    - [Memo code interface](#memo-code-interface)
- [ASAPPlanner Detailed Design: Planning Stages and their decisions/Strategies](#asapplanner-detailed-design-planning-stages-and-their-decisionsstrategies)
  - [Stage inputs and outputs: whole-workload candidates and memo](#stage-inputs-and-outputs-whole-workload-candidates-and-memo)
  - [0. Language-specific frontends](#0-language-specific-frontends)
  - [1. Logical ASAP-aware optimization](#1-logical-asap-aware-optimization)
    - [Pass 1: Per-computation candidate generation](#pass-1-per-computation-candidate-generation)
    - [Pass 2: ASAP-aware common-subexpression elimination](#pass-2-asap-aware-common-subexpression-elimination)
  - [2. Physical ASAP-aware optimization](#2-physical-asap-aware-optimization)
    - [Materialization](#materialization)
    - [Physical operator implementation](#physical-operator-implementation)
  - [3. Plan selection](#3-plan-selection)
  - [4. Execution](#4-execution)
- [End-to-end examples](#end-to-end-examples)
  - [Shared data workload](#shared-data-workload)
  - [Example 1: Aggregation over dimensions — the candidate set through every stage](#example-1-aggregation-over-dimensions--the-candidate-set-through-every-stage)
  - [Example 2: One summary for several computations — the summary-capability rule in Pass 2](#example-2-one-summary-for-several-computations--the-summary-capability-rule-in-pass-2)
  - [Example 3: Aggregation over windows — the window-composition rule in Pass 2](#example-3-aggregation-over-windows--the-window-composition-rule-in-pass-2)
  - [Example 4: Materialization of window summaries in physical planning](#example-4-materialization-of-window-summaries-in-physical-planning)
- [Scenarios](#scenarios)
  - [Adding a new query to a workload](#adding-a-new-query-to-a-workload)
  - [Supporting a new query construct](#supporting-a-new-query-construct)
  - [Adding a new summary family](#adding-a-new-summary-family)
  - [Adding a better cost or accuracy estimation](#adding-a-better-cost-or-accuracy-estimation)
- [Appendix: Windows and window summaries](#appendix-windows-and-window-summaries)

## Problem Definition

### Motivation

* Existing query planners miss the opportunity to share the benefits of ASAP primitives across domains and use cases. ASAP Primitives can be sketches, sampling, statistical models, wavelets, machine learning generative models, etc, such algorithms preserving the a certain semantic information from the raw data.

* ASAP Primitives can accelerate query execution, but the existing efforts are pretty ad-hoc and a point solution to a point use case scenario. For example, sketch for network monitoring, wavelets or sampling for AQP Query. There is no unified framework for leveraging the acceleration and cost-reduction benefits from mulitple primitive types.
  * Lacking a unified way / systematical way to leverage existing primitives for benefits, where the primitives are already a lot of algorithms proposed in the literature.
  * Duplicated efforts will be rediscovered when various use case scenarios trying to optimize with ASAP Primitives, they will re-discover and add the similar optimization rules again and again. But among use cases, they have the potential to share the common optimization with ASAP primitives, benefiting more use cases.

* Therefore, ASAPPlanner aims for building a framework with the capbility to support ASAP Primitives within query execution plans, preserving the original query semantics, as well as fitting to differnet use case scenarios, for reusing the primitive acceleration ideas.

### Design Requirements for ASAPPlanner

* Query planner/optimizer should consider the query and data workloads of different use cases when doing query optimization.
  * Example use case workloads can be streaming or batch data input, and repeated, batch or ad hoc queries. The query engine and optimzer should be more specialized for targeted workload modeling. (This is not a novelty argument but we should model the workloads and optimize based on specific workload.)
  * For example, repeated dashboard queries over time should be optimized by considering the overlapping computation between two same query expression over time, which is partially considered in time series databases. Modeling the workloads is the first step for futher optimization plan generation.

* In order to preserve the query semantics/application semantics and generate valid query plans, ASAPPlanner should model:
  * *Logical Plan*: what data is needed and what computation is needed over the data.
  * *Physical Plan*: How to retrieve/process data and what algorithm to use for a computation.
  * We assume the use case deployment will generate the *execution plan* given a physical plan for now, given different use cases have different deployment constraints.

* In order to leverage the benefits from ASAP Primitives for query acceleration and cost reduction, we need to
  - (a) express the operations over ASAP Primitives, as well as
  - (b) constructing the rules (replacement strategies) for replacing the original logical query plan with ASAP Primitive aware logical plans, where in this stage, summary/synopsis built from raw data is needed and computation over them is needed, in addition to over raw data.

* ASAPPlanner should selecting the optimal physical plan.
  * The optimization goals include reducing total query execution costs, obeying the application accuracy target.
  * The use case deployment can take the physical plan and determine how the engines runs the plan at runtime (execution). So deployment constraints can be the input to ASAPPlanner for some invalid plans early pruning (e.g., if the deployment has no materialized view computation engine, MV is not an optimziation option).
  * *Efficiency of selecting optimal physical plan*: ASAPPlanner currently doesn't consider how to early remove sub-optimal plans but just generates all possible candidates and then select an optimal one among all of them.

As a summary, in order to achieve the requirements, ASAPPlanner needs to abstract the following modeling:

| Modeling | Contents |
|---|---|
| Query workload | Queries with recurrence (repeated, batch, ad hoc), predictability, time selection, and accuracy and latency requirements |
| Data workload | Arrival (streaming, at rest, or both), volume, rate, cardinality and distribution |
| Deployment inputs | Empirical cost model, empirical accuracy model and execution capabilities |
| ASAP Primitive operators | Supported operation abstraction over ASAP Primitives, such as SummaryCreation, SummaryUpdate, SummaryMerge, SummaryDeletion, SummarySubtraction|
| ASAP Primitive operation replacement strategies | Rules that replace a sub-DAG of the query expression with summary operators, forming a new ASAP-primitive-aware sub-DAG, preserving the same query semantic |

## ASAPPlanner Design

### Design Intuition

The design of ASAPPlanner is largely inspired by the existing DB Query engine work.

* *Semantic preserving*: We should borrow the DB Query Engine plan stages, i.e., the logical planning, physical planning separation.
  * So that we can have a framework for analyzing the semantics of the queries, and easily design replacement strategies for replacing a query intent with a set of ASAP Primitive operations with the same semantic.
  * We can add information of workload patterns over the planning framework and adds our own optimization rules targeting specific workloads.

* *Materialized View (MV)*: Given that ASAP Primitives mostly work as summary over data, we leverage the idea of Materilzed View (MV) in Database world, and treat ASAP Primitives as MV, and automatically design optimization rules for rewriting queries, mapping queries, based on the operations ASAP primitives can support.
  * MV serves as an good integration opportunity for ASAP Primitives to work for semantic-preserving query computation. ASAPPlanner designs MV rules with aware of ASAP Primitives, as well as workload, e.g., we can build MV/incremental MV for repeated queries over time, specifically considering the window summary in ASAP Primitive library. The assumption that we can leverage MV is also, we observed the query and data workloads, where querie can be repated or sharing computation among a batch of queries, the query patterns persist long enough, and queries can be answered by the stored information based on ASAP primitives.
  * ASAPPlanner also provides the option of not computing materialized view at all but just execute the query over ASAP Primitive operators once and no reusing; this can potentially accelerate the queries as well due to the algorithmic complexity of ASAP Primitive computation and space is usually smaller than computing from raw data exactly.

> https://dl.acm.org/doi/10.1145/376284.375706
> https://cloudberry.apache.org/docs/performance/optimize-queries/use-auto-materialized-view-to-answer-queries/
> https://www.alibabacloud.com/blog/detailed-explanation-of-query-rewriting-based-on-materialized-views_598129
> https://docs.aws.amazon.com/redshift/latest/dg/materialized-view-auto-rewrite.html

* *Common Subexpression Elimination (CSE)*: In DB, CSE refers to identifying the common sub-query-expression within a query or multiple queires, and compute the same subexpression once and reuse to eliminate redundant processing.
  * One example can be the `(price * (1 - discount))` is computed once and being reused, rather than twice.

    ```SQL
    SELECT (price * (1 - discount)) AS net_price
    FROM orders
    WHERE (price * (1 - discount)) > 100;
    ```

  * CSE also serves as a good integration opportunity for ASAP Primitives, because many ASAP Primitives support the pattern of one data structure supporting multiple query intent. For example, one UnivMon sketch supports L2 norm, entropy, and cardinality 3 query intents; one arbitrary sub-window query framework, e.g., Exponential Histogram suports queries within arbitrary sub-window within the outter-most window; wavelets coefficients set in a way can support all linear operations, such as sum, avg, count; and many other examples.

### Assumptions

ASAPPlanner relies on the assumptions below.

1. **Summary-family capabilities are given.** For each summary family, an algorithm
   developer declares which computations it can answer, which estimates it can
   read out, how it is sized for an accuracy target, its error bound, and
   whether it can be merged, subtracted or deleted. ASAPPlanner does not
   automatically discover these capabilities.

2. **Query replacement strategies are given, ASAPPlanner implements some strategies as a default set of strategies** Rewrite and replacement strategies (for
   example, `avg` as `sum`/`count`, or a TopK as a Count-Min Sketch with a
   heap) are written by developers or algorithm designers. ASAPPlanner does not automatically discover or generate them.
   * For ASAPPlanner, given one batch of queries (as a multi-root DAG), the strategies can be applied to a sub-DAG inside the DAG, one sub-DAG (part of the query execution) can be mapped to different candidates based on the strategies, this gives us an initial brute-force version of plan candidate generation.
   * The semantic/structure of the strategies (rules) are based on the logical DAG representation, where a pattern of a sub-DAG in the DAG can be identified, and being replace by another sub-DAG with ASAP-aware operators (primitive operators).
   * These strategies can be potentially shared in different use cases and workloads, we depend on the cost model to rank all possible plans. For example, both the repeated dashboard query over time series data, and the batch query execution over data at rest, can leverage the TopK as a Count-Min Sketch replacement strategy.
   The strategies we have applied in ASAPPlanner, see Section [Stages and their decisions](#asapplanner-detailed-design-planning-stages-and-their-decisionsstrategies).

3. **Query-language frontend (e.g., SQL or PromQL query language themselves) semantics are given.** Each frontend preserves its source
   language's behavior, and ASAPPlanner obeys their semantic behavior.

4. **Workload descriptions are inputs.** Recurrence, predictability,
   requirements and the data workload are supplied with the workload.
   ASAPPlanner does not infer them from traffic.
5. **Cost and accuracy come from models.** ASAPPlanner does not measure
   execution. It uses the deployment's cost and accuracy models, or built-in
   defaults when the deployment supplies none.
6. **Optimal is relative to the candidate space.** The selected plan is the
   cheapest valid plan among the candidates produced by the given rules and
   capabilities, as estimated by the given models. It is not optimal over
   plans those rules cannot produce.
7. **Efficiency of selecting optimal physical plan**: ASAPPlanner currently doesn't consider how to early prune sub-optimal plans but just generates all possible candidates and then select an optimal one among all of them.
8. **The deployment executes the plan as given.** It does not change summary
   choices or materialization.

### ASAPPlanner System Overview: Planning Stages

ASAPPlanner takes a [query workload](https://github.com/ProjectASAP/ASAPQuery/blob/main/crates/core/planner/asap-types/src/workload/query.rs), a [data workload](https://github.com/ProjectASAP/ASAPQuery/blob/main/crates/core/planner/asap-types/src/workload/data.rs) and the deployment's
inputs (TODO: define this data structure, issue [#525](https://github.com/ProjectASAP/ASAPPlanner/issues/525)), and returns one optimal physical plan. It decides what is computed, how it is computed, and which plan is best. The deployment only supplies data and query inputs and
executes the plan: it provides its empirical cost model, empirical accuracy
model and capabilities, but never optimize queries.

In the diagram, × means the Cartesian product: each stage combines every option based on the replacement strategies along one dimension with every option along the others.

```mermaid
%%{init: {"flowchart": {"wrappingWidth": 900, "nodeSpacing": 30, "rankSpacing": 25}}}%%
flowchart TB
  subgraph INPUTS["Inputs"]
    direction LR
    QW["Query workload<br/>(PromQL / SQL / MetricsQL,<br/>query recurrence,<br/>accuracy requirements,<br/>latency requirements)"]:::input
    DW["+ Data workload<br/>(streaming vs. data at rest,<br/>data distribution,<br/>cardinality)"]:::input
    DI["+ Deployment inputs<br/>(cost model,<br/>accuracy model,<br/>deployment capabilities)"]:::input
  end

  subgraph PLANNER["ASAPPlanner"]
    direction TB
    TOP[" "]:::anchor
    TOP ~~~ H0
    subgraph ST0[" "]
      H0["0. Query-language-specific frontends"]:::title
      B0["Parse and convert source-language queries into a common logical<br/>representation. Reject unsupported query expressions.<br/><br/>Output: CandidateLogicalDAGs (a set of LogicalDAG)"]:::body
      H0 ~~~ B0
    end

    subgraph LOGICAL[" "]
      LT["Logical planning — what to compute"]:::group
      LT ~~~ H1
      H1["1. Logical ASAP-aware optimization"]:::title
      B1["Explore semantically equivalent and legal logical candidates:<br/><br/>summary families, summary operations<br/>× query rewrites<br/>× sharing one common subexpresion/summary across multiple computations<br/><br/>Output: CandidateLogicalASAPDAGs (a set of LogicalASAPDAG)"]:::body
      H1 ~~~ B1
    end

    subgraph PHYSICAL[" "]
      PT["Physical planning — how to compute"]:::group
      PT ~~~ H2
      H2["2. Physical ASAP-aware optimization"]:::title
      B2["Explore physical implementations of each logical candidate:<br/><br/>materialization decisions<br/>× physical operator implementations<br/>× parallelism and partitioning<br/>× resource management<br/><br/>Output: CandidatePhysicalASAPDAGs (a set of PhysicalASAPDAG)"]:::body
      H2 ~~~ B2
    end

    subgraph ST3[" "]
      H3["3. Plan selection"]:::title
      B3["Evaluate complete physical candidates using the deployment's<br/>empirical cost and accuracy models. Reject candidates that violate<br/>accuracy, latency, or capability constraints.<br/><br/>Choose the cheapest valid plan for the whole workload."]:::body
      H3 ~~~ B3
    end

    B0 --> LT
    B1 --> PT
    B2 --> H3
  end

  subgraph DEPLOY[" "]
    DT["Deployment"]:::group
    DT ~~~ H4
    H4["4. Execution"]:::title
    B4["deployment executes the selected DAG (plan)."]:::body
    H4 ~~~ B4
  end

  QW ~~~ TOP
  DW ~~~ TOP
  DI ~~~ TOP
  INPUTS --> TOP
  B3 -- "one selected PhysicalASAPDAG" --> DT

  click H0 href "#0-language-specific-frontends"
  click H1 href "#1-logical-asap-aware-optimization"
  click H2 href "#2-physical-asap-aware-optimization"
  click H3 href "#3-plan-selection"
  click H4 href "#4-execution"

  classDef input fill:#f1f3f4,stroke:#5f6368,color:#000;
  classDef title fill:none,stroke:none,color:#0969da,font-weight:bold;
  classDef anchor fill:none,stroke:none,font-size:1px;
  classDef group fill:none,stroke:none,color:#333;
  classDef body fill:none,stroke:none,color:#000;
  style INPUTS fill:#fff,stroke:#5f6368;
  style ST0 fill:#fff,stroke:#5f6368;
  style LOGICAL fill:#fff,stroke:#5f6368;
  style PHYSICAL fill:#fff,stroke:#5f6368;
  style ST3 fill:#fff,stroke:#5f6368;
  style DEPLOY fill:#fff,stroke:#5f6368;
```

Stage details:
- [0. Frontends](#0-language-specific-frontends) ·
- [1. Logical ASAP-aware optimization](#1-logical-asap-aware-optimization) ·
- [2. Physical ASAP-aware optimization](#2-physical-asap-aware-optimization) ·
- [3. Plan selection](#3-plan-selection) ·
- [4. Execution](#4-execution)

### The stages over a memo of sub-expressions

The stages above exchange whole-workload candidates, and their number is the
product of every sub-DAG's choices. The memo search, which is the planner's
search (every Stage 1 to Stage 3 entry point runs it), runs the same stages
with the same semantics and code boundaries, but on the workload's distinct
logical sub-expressions: each choice is made once per sub-expression, and only
the choices several sub-expressions depend on are made jointly. The code no
longer builds whole-workload candidates: the memo rules replace each
whole-workload Pass 2 rule, and the reference pricer enumerates memo
choices (`memo::enumeration`).

This section gives the memo's components, follows one query through each
step, and gives the algorithm that turns a memo back into the candidate DAGs
it stands for. [Stage inputs and outputs](#stage-inputs-and-outputs-whole-workload-candidates-and-memo)
lists each stage's input and output types.

#### Memo components

| Component | Code | What it is |
|---|---|---|
| Memo group | `MemoGroup`, numbered by `MemoGroupId` | One distinct logical sub-expression: its logical node, its child groups, the groups that read it (`parent_groups()`) and the queries that reach it (`reached_by_queries()`). Groups are numbered children first; `Memo::queries` holds each query's root over groups (`MemoQuery::root`), `Memo::root_groups` the groups the roots read and `Memo::queries_rooted_at` the queries whose root reads a group. |
| Memo | `Memo` | The groups, each query's root over them, and the candidates for each memo group (`MemoGroup::candidates`). Stage 0 creates it without candidates, before any implementation choice: the workload's logical DAG hash-consed (below). Pass 1 adds each group's initial candidates and the groups they read; the Pass 2 rules add candidates and groups. |
| Candidate for a memo group | `CandidateForMemoGroup` | One way to implement a group over child groups. `expression`: one operator, with its arguments, whose children are the groups it reads, whose implementations are chosen separately. `logical_properties`: its summary build's parameters, one configuration of the algorithm's predefined list (`parameter_list`); none for an exact operator. `input_requirements`: one per group it reads; Pass 1 leaves them empty. `fused_groups`: for a fused computation, the groups it absorbs beyond the group whose candidate it is; empty otherwise. `origin`: the rule that made it (`OriginOfCandidateForMemoGroup`, below). |
| Concrete summary-state group | a `MemoGroup` whose node is a `SummaryAgg` or a `SummaryTumblingWindowChain` | One summary state at one size, or one tumbling-window chain at one layout, that several readers may share. A choice several groups depend on, such as a shared size or a tumbling-window grid, is one concrete group per value, when two or more readers may read that value, and each of them gets a candidate reading that group: of two readers needing a KLL with `k ≥ 345` and `k ≥ 200`, both may read a group `KLL(345)`, and the second may also keep its own private `KLL(200)`. Choosing a value is choosing a group, so the memo has no separate type for such a choice. The other Pass 2 rules add groups too (below). |

**Stage 0: hash-consing.** Hash-consing merges structurally equal nodes into
one. It makes no implementation choice, so it is Stage 0's second step,
after the frontends: Stage 0's output is the memo without candidates.
`memo_of_queries`
(`crates/core/planner/asap-stage0-memo/src/lib.rs`) visits the frontends' roots children first
and finds or adds each node's group with `Memo::find_or_add_group`, whose
expression equality is in `crates/core/planner/asap-types/src/stages/logical/memo/hash_consing/mod.rs`. Two structurally equal nodes
become one group only when sharing them is legal, that is, when every reader
of the shared node reads the rows it would read alone. Equal nodes are
interned children first, so they always read one input, and a node is legal
to share when every execution over the same input rows returns the same
output rows (`NonASAPOp::is_shareable_when_equal`). A unique
key is not needed.

| Equal nodes | Share one group |
|---|---|
| ASAP nodes (summary states and their evaluations) | Always (equal operator, schema and guarantee) |
| Non-ASAP nodes that compute their output from the input rows' values: scans, windows, filters, projections, aggregates (exact top-k included), joins, binary operators, `limitk` | Always |
| A `Sort` keeps tied rows in input order (a stable sort); a `Limit` over a `Sort` and an exact top-k rank with that order | Always: the tie order counts as fixed |
| A `Limit` or offset not over a `Sort`, a `Dedup` on some but not all columns, a window function that reads row positions (`ROW_NUMBER`, `LAG`, `FIRST_VALUE`, a `ROWS` frame) without an `ORDER BY` | Never: they pick rows by input order alone, so two copies may return different rows |

Equal nodes that may not share stay separate groups, also within one query.
They may still read one shared child group.

**Which rule adds which candidates.** Each candidate records the rule that
made it in `OriginOfCandidateForMemoGroup`. Rules add candidates and keep the existing
ones. A rule that shares a producer (a widened scan, a canonical
preprocessing, a ranking, a finer aggregate, a summary readout, a summary
state or tumbling-window chain) also adds one group for it, with one candidate of the
rule's origin, and gives each reader a candidate that reads that group.

| `OriginOfCandidateForMemoGroup` | Added by | Candidates |
|---|---|---|
| `Pass1` | `pass1_memo` (`stage1-pass1-per-computation-candidates`: `computation_targets.rs`, `candidates/`) | Every Pass 1 way to compute the group's measures: exact, exact accumulator, each summary algorithm with one build per configuration of its predefined list (`parameter_list`), and fused computations. A fused candidate lists the groups of the operators it replaces in `fused_groups`; those groups keep their own candidates for their other readers. |
| `TumblingWindows` | Chain groups: `add_chain_groups` (`stage1-pass2-reuse-candidates/src/rules/chains.rs`) | A chain group `SummaryTumblingWindowChain[w](X)` per width the reaching queries' evaluation grids allow, one build per surviving θ, the `TimeShift`/`TimeRange` groups over it, and the `SummaryMerge` over them in the state group. A chain's edge into a group whose evaluation grid its width does not divide fails with `ChainWidthDoesNotDivideEvaluationGrid`, so the merge over it is pruned: a 15 s chain never serves a state also read every 10 s. |
| `TopKReuse` | Exact top-k reuse: `add_topk_candidates` (`stage1-pass2-reuse-candidates/src/rules/topk.rs`) | For each exact top-k, `Aggregate[TopK k]` over the ranked rows of the top-k group of the same input and partition with the largest `k`, partitioned by that group's leading key columns: the `k` highest of the `k_max` highest rows are the `k` highest. |
| `Rollup` | Rollup from the finest common group: `add_rollup_candidates` (`stage1-pass2-reuse-candidates/src/rules/rollup/`) | A coarse group computed from a finer group's values or states (through a compensating `Filter` on the finer group's keys), the builds of a cluster's finest common group, and a slice: a group of the same keys over fewer rows, and each of its row-wise readouts, as a `Filter` on those keys over the wider group's (`slice.rs`). |
| `Lift` | Key selection and per-binding readouts: `add_key_selection_candidates`, `add_per_binding_readout_candidates` (`stage1-pass2-reuse-candidates/src/rules/lift.rs`); only when free variables are served from static states | A group reading a free variable computed from a state kept over a static input (the cut below every free variable join): the state kept per the free variable's key column(s), selected by a semi- or anti-join with the free variable relation, then merged by the group's own keys (key selection), or one readout per bound row (per-binding readout). Example: q2's count by `user` of the hosts in `$Y`, from a count kept per `(host, user)`, its bound hosts' states selected, merged by `user`. |
| `SemiJoinBelowTimeRange` | `add_semi_joins_below_time_ranges` (`stage1-pass2-reuse-candidates/src/rules/semi_join_below_time_range.rs`) | For each semi-join with a free variable relation over a `TimeRange` of a `Scan`, the same group computed as `TimeRange(Semi(Scan, F))`, where the two commute: always over a range window, and over an instant window only when the join reads labels. The scan's one consumer is then the semi-join, which selects its rows as `key IN (the bound values)` does. |

**Where free variable joins sit.** The lowering puts each free variable's semi- or anti-join
above the windows (`TimeRange`, `TimeShift`) over its input, so that a
window is the same expression with and without the free variable: a reader of
`host IN $Y` over the last 10 minutes and a reader of every host over the
same 10 minutes share one window group, and the lift rule's cut finds the
static input below every free variable join. Pass 2 then adds the reverse form,
the join below the range, as another candidate of the same group: a
query-time scan read only through it charges only the rows the free variable
selects, as a written-out IN-list would. Stage 3 picks between sharing the
window and selecting at the scan by cost.

**Each stage over the memo.** Each stage keeps its decision, on groups
instead of whole candidates:

| Stage | Over the memo |
|---|---|
| 0 | Hash-conses the frontends' roots into groups: a `Memo` without candidates (`memo_of_queries`). |
| 1, Pass 1 | Emits the candidates for each memo group: exact, exact accumulator, each summary family with one build per configuration of its `parameter_list`, fused computations. |
| 1, Pass 2 | Each rule adds candidates to groups. Identical expression is group identity (nothing to add). Summary capability: a reader reading a concrete summary-state group shared with other groups, one group per shared size. Window composition: tumbling windows, and the newest tumbling windows of a shared chain, one concrete group per chain layout (grid, longest window, size). Rollup and exact top-k reuse: a candidate that reads another group (a finer grouping, a ranking). Scan widening: a reader of a metric's scans widened to a shared label set. |
| 2 | Chooses each candidate's materialization, once for a group however many parents read it. A scan read through one window is built once; one read through different windows may also be read per reader. |
| 3 | Chooses one candidate per needed group, and costs each candidate's own nodes, per node, given its readers; plan-level charges are added once per plan. A source's retained raw data is a concrete group `raw window(S, H)`, one per distinct lookback `H` of the source's query-time readers (a window plus any offset); its storage of `H` of raw data is charged once when it is chosen (planned). |

#### Example: one query through the memo

One query, evaluated every minute, with `max_error 0.01` and
`failure_probability 0.001`:

```promql
avg by (job) (quantile_over_time(0.5, data[5m]) / quantile_over_time(0.5, data[5m]) + quantile_over_time(0.9, data[5m]))
```

**Step 1, Stage 0.** `memo_of_queries` makes 7 groups:

| Group | Logical sub-expression | Reads |
|---|---|---|
| G0 | `Scan data` | – |
| G1 | `TimeRange 5m` | G0 |
| G2 | per-series `quantile 0.5` | G1 |
| G3 | `G2 / G2` | G2 (as both operands) |
| G4 | per-series `quantile 0.9` | G1 |
| G5 | `G3 + G4` | G3, G4 |
| G6 | `avg by (job)` | G5 |

G1 is one group for its two readers, because a window directly over a scan
may be shared. The two `quantile_over_time(0.5, data[5m])` are one group, G2:
both compute the same rows from the same input, so one copy serves both
operands. A unique key is not needed (the PromQL planning path happens to
give this output one, series identity and timestamp); an unordered `LIMIT`
would stay one group per reader.

**Step 2, Stage 1 Pass 1.** `pass1_memo` adds 12 groups, 19 in all, with
36 candidates. Every group of step 1 keeps its own expression as its exact
candidate. Each summary state is a group with one build per configuration of
its algorithm's `parameter_list`, and each readout is a group over it:

| Group | Logical sub-expression | Reads | Candidates |
|---|---|---|---|
| G7 | KLL state, per series (`SummaryAgg`) | G1 | 7 builds: `k` 26, 52, 132, 269, 547, 1404, 2863 |
| G8, G11 | KLL readouts `quantile 0.5` and `quantile 0.9` (`SummaryEstimate`) | G7 | 1 each |
| G9 | DDSketch state, per series (`SummaryAgg`) | G1 | 7 builds: `alpha` 0.1, 0.05, 0.02, 0.01, 0.005, 0.002, 0.001 |
| G10, G12 | DDSketch readouts `quantile 0.5` and `quantile 0.9` | G9 | 1 each |
| G13, G14 | exact `sum` and `count` accumulator states by `job` (`SummaryAgg`) | G5 | 1 each |
| G15, G16 | their readouts (`FinalizeExactAccumulator`) | G13, G14 | 1 each |
| G17 | G16's count cast to `Float64` (`Project`) | G16 | 1 |
| G18 | `G15 / G17` | G15, G17 | 1 |

G2 and G4 get 3 candidates each: exact, and a `Project` renaming the KLL or
the DDSketch readout (G8 or G10, G11 or G12) to the group's columns. G6 gets
2: exact, and a `Project` over G18, `avg` computed from exact `sum` and
`count` accumulators. G0, G1, G3 and G5 keep their one. Pass 1 reads no
accuracy target: each build's error follows from its parameters, and Pass 2
gives each readout its required accuracy. Both quantiles read one KLL state
group and one DDSketch state group, so a candidate DAG builds each family
at most once. Choosing one candidate per group a DAG reaches, the memo
stands for 282 = 2 × (1 + 2 × 7 + 2 × 7 + 7 + 7 + 2 × 7 × 7) candidate
DAGs: G6 exact or from accumulators, times G2 and G4 both exact, one exact
and the other from KLL or DDSketch, both from one family, or one from each.

**Step 3, Stage 1 Pass 2** (`generate_logical_asap_memo_candidates`).
The workload has no second aggregate of the same definition (no rollup), no
top-k (no top-k reuse) and no evaluation grid (no chain group), so the
groups and candidates stay 19 and 36. The query's target is an absolute
error, which the `+` carries to G4 and the division to neither of its
operands: the metric rule cuts every edge from a KLL readout (rank error)
or a DDSketch readout (relative error) into G2 and G4, so no readout gets a
required accuracy. Dead-candidate elimination removes those 4 candidates of
G2 and G4, the 4 readouts and the 14 builds (22 pruned); 14 candidates
survive, with 16 logical edges. The surviving choices are G6 exact or from
the accumulators, over exact quantiles: 2 candidate DAGs.

| After | Groups | Candidates for memo groups | Candidate DAGs |
|---|---|---|---|
| Stage 0 | 7 | – (each group is its own node) | 1 |
| Stage 1, Pass 1 | 19 | 36 | 282 |
| Stage 1, Pass 2 | 19 | 36, 14 surviving dead-candidate elimination | 2 |

These numbers are the production planner's: `memo_of_queries`, then
`pass1_memo` and `generate_logical_asap_memo_candidates`, run on
`tools/planner/dag-viewer/memo-examples/promql/ratio-of-quantiles-5m.json` with the
executor's summary families and accuracy guarantees enforced. No test
asserts them.

#### Algorithm: memo to candidate DAGs

The production search never lists the candidate DAGs (see
[How the search uses the memo](#how-the-search-uses-the-memo)). Tests, the DAG
viewer and cross-checks of the search need them: the memo must stand for
the same candidate DAGs as the vector of whole-workload candidates the stage
table describes. `pass2::memo::enumeration` converts a memo after any step into
that vector.

- **`ChosenCandidatePerMemoGroup`** maps each needed group to one candidate index in
  `Memo::candidates[group]`. A group is *needed* when a query's
  root is in it or a chosen candidate reads it.
- **`enumerate(memo, limit) -> AllChosenCandidatesPerMemoGroup { all_chosen_candidates, complete }`** lists
  every choice, depth first:
  1. Pending: the root groups (the groups with a query's root).
  2. Take a pending group. If the choice already names it, skip it: a group
     several chosen candidates read takes one candidate.
  3. For each of the group's candidates: set it in the choice, add its
     `children` to the pending groups, and continue from step 2.
  4. When nothing is pending, the choice is complete: record it. If a
     further choice is found after `limit` are recorded, stop with
     `complete: false`.
- **`build_logical_asap_dags_from_chosen_candidates(memo, chosen_candidates)`** builds one choice's complete DAG for each root
  group, as `(MemoGroupId, Rc<OperatorNode>)` pairs:
  1. A group's DAG is its chosen candidate's `node`, with each child group's
     node in it replaced by that child's DAG. A group the choice does not
     name takes its first candidate.
  2. Each group's DAG is built once and shared by every candidate that reads
     it.
  3. `recompose_guarantees` then runs over the roots, as plan reconstruction
     does: every node is rebuilt with the schema and guarantee derived from
     the children chosen, not the ones its candidate had alone.
  4. `ErrorBuildingLogicalASAPDagsFromChosenCandidates` reports a candidate index the group does not have
     (`NoSuchCandidate`, bad input), a child group whose node is not in the
     candidate (`ChildNotInCandidate`, a memo construction bug), or a
     DAG whose schemas or guarantees cannot be re-derived (`Recompose`).

**Why the count is not a product over groups.**

| Reason | Effect on the count | In the example |
|---|---|---|
| Shared group | A group several chosen candidates read takes one candidate per choice, not one per reader. | G1 is read by G2 and G4 and chosen once. |
| Group needed only under some choices | A group joins the choice only when a chosen candidate reads it. | The KLL state group G7 is needed only when a candidate reading G8 or G11 is chosen; a choice of exact candidates needs none of G7–G12. |
| Fused candidate | The groups a fused candidate implements are computed inside it and never become pending. | None (the example has no fused computation). |

In Pass 1 of the example the count is not a product either: G2 and G4
read the KLL state group G7 and the DDSketch state group G9 through their
readouts, so a choice that reads one family for both picks its build once
(step 2).

**Correctness.** Every recorded choice composes unless the memo has a
construction bug (`ChildNotInCandidate`). For Pass 1 of the example,
`memo_enumeration.rs` checked that each choice composes a different DAG
(also on a three-query workload); that check predates the current Pass 1
sizing. `enumerate` counts
choices, not DAGs: two candidates of a group that differ only in what
recomposing re-derives compose equal DAGs. It does not check validity: input
contracts, accuracy at the query roots, Stage 2 legality and Stage 3
cost stay with the plan validator and the stages, as for whole-workload
candidates.

**Complexity.** Time is about the number of choices produced times the
number of groups each needs times the pending list each branch copies;
recursion depth is the number of needed groups, and memory holds at most
`limit` choices.

#### How the search uses the memo

Hash-cons the workload into groups; generate each group's candidates (Pass 1,
then the Pass 2 transformations), and expand shared sizes, tumbling-window horizons and
(planned) raw windows into concrete groups, so that choosing a threshold is
choosing a group; choose one candidate per needed group; compose the choice
into one plan and check and cost it with Stage 2 and Stage 3. The search is
the selection MILP (mixed-integer linear program, concepts doc
sections 3 and 5) over execution contexts: a candidate with lifetime None or
`OneEvaluation` runs once per context that selects it ($x_{\kappa,v}$; a
context is an evaluation grid shared by the queries on it, an ingestion
pipeline's refresh window, or a materialized candidate's own computation), an
`AcrossEvaluations` candidate once ($x^{\mathrm{mat}}_v$), every edge per
context of its consumer ($y_{\kappa,u,c,i}$, only where `delivers_on`
holds), and a candidate that retains time-indexed rows retains what its
selected consumers read back ($h_v$, constraint (R)). It is solved once and
costs under cost model 1 only (cost models 2 and 3 are an
`UnsupportedCostModel` error). Stage 3 builds the chosen
plan, a `PhysicalASAPDAG`, as its last step, so it does not depend on the
Stage 2 crate. The facade runs Pass 2, Stage 2 and Stage 3 once, over the
full tumbling-window-width domain, with no time limit.

#### Memo code interface

The memo rules are in `crates/core/planner/asap-stage1-pass2-reuse-candidates/src/` (files
`rules/`, `readout_requirements.rs`, `dead_candidates.rs`, `edges.rs` and
`evaluation_grids.rs`, crate-private; the groups each query may read only
exactly come from `asap_accuracy::ErrorMetricsOfMemo`): the crate
root's `generate_logical_asap_memo_candidates` runs them); the memo types Stage 1 hands Stage 2 are in
`crates/core/planner/asap-types/src/stages/` (`asap_types::stages`); the facade that runs the
stages is in `crates/core/planner/asap-planner/src/run.rs`; the search over Stage 2's
candidates is in `crates/core/planner/asap-stage3-plan-selection/src/` (`lib.rs`, `selectable.rs`, `cost.rs`, `retention.rs`, `milp/`, `plan.rs`, `report.rs`).

| Step | Entry point | Path |
|---|---|---|
| Stage 0 | `memo_of_queries` → `Memo` (without candidates), `MemoGroup`, `MemoGroupId` | `stage0-memo/src/lib.rs` (the types: `asap_types::stages`); hash-consing is `Memo::find_or_add_group` in `types/src/stages/logical/memo/mod.rs`, its expression equality in `memo/hash_consing/mod.rs` |
| Pass 1 | `pass1_memo` → `Memo`, the one entry: inside it, the computation targets (walking the memo groups, less the summaries the deployment's exclusions rule out outright: an unsupported sketch algorithm, or a readout the measure needs that the deployment does not answer; `ComputationTarget` is Pass 1's private working type), then each target's ways to compute added as candidates of the groups, a summary with one build per configuration of its `parameter_list` | `stage1-pass1-per-computation-candidates/src/lib.rs`; `computation_targets.rs`; `candidates/` (`mod.rs`, `pending.rs`, `measure_output.rs`); `summary_realization.rs` builds the summary inputs (the sketch algorithms that serve an intent, each row's update) |
| Memo types | `Memo`, `MemoGroup`, `CandidateForMemoGroup`, `OriginOfCandidateForMemoGroup`, `LogicalASAPMemoCandidates`, `root_groups`, `queries_rooted_at` | `crates/core/planner/asap-types/src/stages/` (`asap_types::stages`) |
| Pass 2 | `generate_logical_asap_memo_candidates` → `LogicalASAPMemoCandidates`, from Pass 1's output. It calls in this order: 1. rollup from the finest common group; 2. top-k reuse, each free variable semi-join over a scan's time range also below it (`SemiJoinBelowTimeRange`), then key selection and per-binding readouts (`Lift`); 3. reach, caps and readout requirements; 4. dead-candidate elimination; 5. chain groups; 6. the logical edges; then each group's evaluation grid and the groups each query may read only exactly | `stage1-pass2-reuse-candidates/src/` (`lib.rs`, `rules/{candidates.rs,rollup/,topk.rs,semi_join_below_time_range.rs,lift.rs,chains.rs}`, `readout_requirements.rs`, `dead_candidates.rs`, `edges.rs`, `evaluation_grids.rs`; the readout levels: `asap_accuracy::readout_levels`; the groups each query may read only exactly: `asap_accuracy::ErrorMetricsOfMemo::exact_only_groups_of_query`; `LogicalASAPMemoCandidates` itself: `asap_types::stages`) |
| Production memo build and search | The facade's `run_planning` builds Stage 0's memo (`memo_of_queries`) and runs Pass 1 (`pass1_memo`) once; then `generate_logical_asap_memo_candidates`, `generate_physical_asap_memo_candidates` and Stage 3's `select_plan`, once each; `select_plan` builds the plan. Behind `select_plan`: the executions and edges it may select (`selectable.rs`), their costs (`cost.rs`) and the selection MILP over execution contexts (`milp/`: `model/`, `retention.rs` for $h_v$ and (R), `exact_only.rs` for each query's exact-only reads $a_{q,e}$ and (X), `dominance.rs` for executions their lifetime twin (`None` or `OneEvaluation`) dominates, `equivalent_contexts.rs` for the copies of an equivalent evaluation context, which share the original's variables, `graph.rs`, `upper_bound.rs`) | `crates/core/planner/asap-planner/src/run.rs`; `crates/core/planner/asap-stage3-plan-selection/src/lib.rs` |

## ASAPPlanner Detailed Design: Planning Stages and their decisions/Strategies

Stages 0 to 2 (logical and physical planning stages) each output a candidate set holding every semantically equivalent and legal candidate DAG of that stage; stage 3 is the only step that chooses one candidate DAG as output currently (TODO: early selection for valid and more efficient candidates of stage 0-2 can be designed later). Candidate sets are internal to ASAPPlanner and may
be shared or enumerated lazily. Two kinds of removal are kept apart:

* **Pruning** removes an **invalid** candidate. Each stage prunes only what
  its own knowledge proves invalid (for example, a summary family that
  cannot meet the query's accuracy target), and records every pruned
  candidate in its output's `pruned_candidates`, in one shape for every
  stage: `PrunedCandidate { group, candidate, reason }` with one
  `PruneReason` enum (`asap_types::stages`). See
  [Pruning by stage](#pruning-by-stage).
* **Selection** discards **valid** candidates. Only stage 3 does this, when it
  picks the cheapest one.

A candidate is a DAG for the **whole workload**, not for one query. Each stage
combines its choices for every sub-DAG with the candidates it receives (the ×
in the diagram), so the candidate set grows from stage to stage until
selection picks one. [Example 1](#example-1-aggregation-over-dimensions--the-candidate-set-through-every-stage) traces this growth step by step.

| Stage | Input | Decides | Output |
|---|---|---|---|
| 0. Frontends | `query`, `language` | Parse and convert to a common logical form; reject what cannot be represented | `CandidateLogicalDAGs` |
| 1. Logical ASAP-aware optimization | Logical DAGs; accuracy requirements, repetition interval | Summary replacement (Pass 1); ASAP-aware Common Subexpression Elimination (CSE) (Pass 2) | `CandidateLogicalASAPDAGs` |
| 2. Physical ASAP-aware optimization | Logical ASAP DAGs; `recurrence`, `predictability`, `DataWorkload` | Materialization; physical operators; parallelism and resources (TODO) | `CandidatePhysicalASAPDAGs` |
| 3. Plan selection | Physical candidates; `requirements`; cost model, accuracy model, capabilities | Reject invalid candidates; pick the cheapest plan for the whole workload | One `PhysicalASAPDAG` |
| 4. Execution (deployment) | The selected `PhysicalASAPDAG` | Run ingestion, storage and query-time computation | Query results |

The sections below describe each stage.

### Pruning by stage

| Stage | Prunes (`PruneReason`) | Recorded in | `candidate` |
|---|---|---|---|
| 0. Frontends | nothing: a query that cannot be lowered fails planning with an error | — | — |
| 1, Pass 1 | nothing is recorded: a way the measure or the deployment cannot compute is not offered (the exact accumulator of an `avg` over a nullable input, a count sketch over relational rows, a summary of a sketch algorithm the deployment excludes outright, a quantile summary outside [0, 1], a top-k heap over one row per item, a Count-Min state whose weights are not proven non-negative), nor a way Pass 1 cannot build | — | — |
| 1, Pass 2 | with search-space pruning rule 1 (`threshold_theta`), every θ another θ of its set does as well (`AboveReaderThreshold`); with or without it, the candidates left without a consumer or without a producer for an input (dead-candidate elimination) | `LogicalASAPMemoCandidates::pruned` | — |
| 2 | what cannot be built or materialized: `NoIngestionPipeline`, `CountMinWeightsNotProvenNonNegative`, `ExcludedByDeployment` (what the deployment's capabilities exclude: an unsupported summary or readout, a scan of raw data it does not keep, a query-time result kept across evaluations, counter semantics or state merges it lacks, a candidate the caller excludes), `InputHasNoBuildableProducer`, `ReachesNoQueryOutput`; with search-space pruning rule 5 (`one_evaluation_by_readers`), `OneEvaluation` is not offered to a candidate at most one reader reads in an evaluation (not recorded) | `PhysicalASAPMemoCandidates::pruned_candidates` | the `PhysicalCandidate` it would have been |
| 3 | valid candidates that lose, and the checks only a whole plan can make (accuracy; latency and cluster capacity later) | its own `RejectionCause` | — |

Stage 2 records a pruned candidate as the `PhysicalCandidate` it would
have been, since kept candidates are renumbered after pruning and a pruned
one has no `PhysicalCandidateId`. Stage 2 emits one candidate per logical
candidate, timing and lifetime, and makes no copies of it, so
(`logical_candidate_id`, `physical_properties`) is unique. Pass 1 records no pruned
candidate: a way it cannot compute is not offered.

`asap_planner` writes both lists as `pruned_candidates` under
`stage1_logical_asap_optimization` and `stage2_physical_asap_optimization`,
and the viewer's Memo view lists a group's entries in its group panel.

### Stage inputs and outputs: whole-workload candidates and memo

The table above names each stage's output as a set of whole-workload
candidate DAGs. `CandidateLogicalDAGs`, `CandidateLogicalASAPDAGs` and
`CandidatePhysicalASAPDAGs` are names in this document, not code types. The
memo search runs the same stages on memo groups instead. The table below
gives each stage's input and output in both designs, with the code types and
the memo path's entry points.

| Stage | Whole-workload candidates: input → output | Memo: input → output | Entry point (memo path) |
|---|---|---|---|
| 0. Frontends and hash-consing | Query text, language → one logical root per query, carrying its accuracy target | Query text → a `QueryRoot` per query → `Memo` (hash-consed `MemoGroup`s, no candidates) | `lower_promql_query_workload`, `lower_sql_dialect` (`asap-frontend-*`), then `memo_of_queries` (`asap_stage0_memo`); `plan_installable` (`asap_planner`) runs Stages 0–3 on the user input |
| 1, Pass 1 | Logical roots; the deployment's exclusions → the Pass 1 inventory, every computation's candidates (no longer in the code) | Stage 0's `Memo`; with the Pass 1 inventory, less the summaries the deployment's exclusions rule out outright (an unsupported sketch algorithm, or the readout the measure needs) → the same `Memo` with each group's `CandidateForMemoGroup`s (a summary with one build per configuration of its `parameter_list`) | `pass1_memo` |
| 1, Pass 2 | One Pass 1 choice per computation → that choice rewritten by each sharing rule, every subset of sharing choices (no longer in the code) | `Memo`; the entries' recurrence and range steps → `LogicalASAPMemoCandidates`: the same memo with the rules' groups and candidates added (rollup, top-k reuse, chain groups), each readout's required accuracy, the logical edges between the surviving candidates, the pruned candidates and, per query, the groups it may read only exactly | `generate_logical_asap_memo_candidates` (`asap_stage1_pass2_reuse_candidates`) |
| 2 | One whole-workload logical candidate; entries (recurrence, predictability), `DataWorkload`, the deployment's exclusions → its physical candidates, one per physical properties assignment | `LogicalASAPMemoCandidates` (with each group's evaluation grid); `DataWorkload` (arrival), the deployment's exclusions (`DeploymentCapabilities::exclusions`) → `PhysicalASAPMemoCandidates`: every logical candidate Pass 2 kept with each offered timing and lifetime (one physical candidate each, no copies), every logical edge expanded into physical edges with $\alpha^{\log}$ and $\alpha^{\mathrm{phys}}$, and the pruned alternatives (`PrunedCandidate<PhysicalCandidate>`) | `generate_physical_asap_memo_candidates` (`asap_stage2_physical_optimization`) |
| 3 | Every physical candidate; accuracy targets, accuracy model and evidence, cost model → one plan | `PhysicalASAPMemoCandidates`; entries, `DataWorkload`, `CostInputs`, the deployment's final-results cache → the selected `PhysicalASAPDAG` and `Selection`: the accepted accuracy per query, the pruned candidates, the selected plan's cost and the search report | `select_plan` (`asap_stage3_plan_selection`), which builds the plan; the facade (`run_planning`, output `PlanningRun`) runs it once |
| 4. Execution | The selected `PhysicalASAPDAG` → query results | Same: an `InstallablePlan` (`{dag, query_texts}`) → query results | The deployment runtime installs the `InstallablePlan` |

What changed with the memo:
- Candidates are kept per distinct sub-expression, not per workload, so their
  number is the sum of each group's choices instead of their product. Only
  choices several groups depend on, such as a shared state's size, are made
  jointly.
- Stage 2 is no longer a pass over whole candidate DAGs. It implements every
  operator node of every candidate for a memo group once, enumerates each
  node's timings and lifetimes, and prunes what cannot be built,
  used or kept; Stage 3 selects among what remains.
- The concrete summary-state groups are expanded by Stage 3's search today,
  through the Stage 1 functions above. A planned change moves this expansion
  into Stage 1, so that Stage 3 receives a complete memo and only selects.

### 0. Language-specific frontends

The frontend converts each query into a `LogicalDAG`. Nodes represent logical
query operations, including selectors, transformations, aggregations, grouping
and window semantics. They contain no ASAP summary choices. A construct that cannot be represented
faithfully is rejected.

The frontend preserves source-language behavior, including series identity,
evaluation timing and missing-data semantics.

Stage 0's second step, hash-consing (`memo_of_queries`), merges the frontends'
roots into the memo groups ([Memo components](#memo-components)); Stage 0's
output is the `Memo` without candidates.

### 1. Logical ASAP-aware optimization

Logical optimization runs in two passes. Pass 1 generates candidates for each
computation on its own; Pass 2 finds candidates that share computation across
sub-DAGs and queries. Materialization and execution
placement are decided in later stages.

#### Pass 1: Per-computation candidate generation

**Per-computation** means each sub-DAG is considered on its own: its candidates
depend only on its own computation and accuracy requirement, not on any other
sub-DAG or query in the workload, so pass 1 doesn't consider the common subexpression sharing optimization. Sharing across sub-DAGs and queries is left to Pass 2.

For each eligible sub-DAG, Pass 1 identifies its computation semantics, applies
rewrite rules, and generates every candidate that is not provably unable to
meet its accuracy requirement.

A sub-DAG is **eligible** when its root is an aggregation (an `Aggregate`
operator) whose intent has at least one realization in the summary-family
capabilities `F`: exact accumulator state or a summary family. Nested
aggregations are separate targets: in `sum by (job) (rate(x[1m]))`, the
per-series `rate` and the per-`job` `sum` are each a target, and their options
multiply.

A computation that fuses a target with the targets beneath it is the
outer target's **fused computation**, which absorbs those targets: the
whole-expression top-*k* over a per-item `sum` or `count` (one heap summary
over the inner aggregate's input), and the nested sum, a grouped `sum` over a
`sum` (one exact Sum accumulator over the inner sum's input). Its options are
offered beside the unfused pair's: in `topk by (job) (10, sum_over_time(m[1m]))`
the options are the exact top-*k* over the exact per-series sum, or the fused
computation's Count-Min or Count Sketch with a top-*k* heap. In
`topk(10, sum by (job) (sum_over_time(m[1m])))` the heap reads the raw data samples
beneath the grouped sum, so it absorbs both the grouped sum and the per-series
sum. Like every target's options, a fused computation's are exact or a summary.

Example for summary candidates:

| Original computation | Per-computation candidates |
|---|---|
| `Sum(x) by (g)` | Exact grouped sum (exact Sum accumulator state) |
| `TopK(k, x) by (g)` | Exact sort and limit per group, Count-Min Sketch with a top-*k* heap per group, Hydra over all groups |
| `Distinct(x)` | Exact distinct, a specialized distinct summary, UnivMon |
| `Entropy(x)` | Exact entropy, a specialized entropy summary, UnivMon |
| `L2(x)` | Exact L2 norm, a specialized norm summary, UnivMon |
| `Quantile(x, window)` | Exact quantile, KLL over the requested window |

Each target gets one exact option. If its intent has an exact mergeable
accumulator (Count, Sum, Min, Max, Rate, IRate, Increase; avg via exact sum and
count accumulator states) and the accumulator can be built, the exact option is
**exact accumulator state**: a `SummaryAgg` with an exact family →
`FinalizeExactAccumulator`. Otherwise, when the intent has no exact
accumulator or it cannot be built (for example avg over a nullable input), it
is the plain exact computation. A filter or HAVING does not prevent the
accumulator or summary candidates: a per-measure filter goes into
`SummaryAgg.filter`, a HAVING that reads only group keys is pushed below the
aggregate as a row predicate, and a HAVING that reads aggregate values is a
`Filter` above the output, with `guarantee = None` for approximate
candidates. Whether the accumulator is materialized is decided in Stage 2.

Each candidate records its input expression, filter, grouping, window,
supported estimates and accuracy requirement. Pass 2 uses these to decide
whether candidates can share a summary node.

A summary-based candidate uses three kinds of summary nodes:

* A **summary build node** builds and maintains a summary from input data, for
  example a KLL sketch over `latency_ms`.
* A **summary merge node** combines summaries into one, for example merging
  five 1-min tumbling-window KLLs into one 5-min KLL, or merging lower-level
  summaries into a coarser one.
* A **summary estimation node** computes an answer from a summary, for example
  the p99 estimate from a KLL, or the entropy estimate from a UnivMon.
* **summary subtract node** and **summary delete node** design is TODO.

One summary build node can feed several estimation nodes, which is what Pass 2
exploits.

**Algorithm 1: Logical Pass 1 — Candidate generation without considering CSE**

```text
Input:  D   — CandidateLogicalDAGs from stage 0 (each a whole-workload LogicalDAG)
        R   — rewrite / replacement rules
        F   — summary-family capabilities
        acc — accuracy requirement of each computation
Output: C1  — CandidateLogicalASAPDAGs with each sub-DAG replaced independently (no sharing)

1:  C1 ← ∅
2:  for each LogicalDAG d in D do
3:      for each eligible sub-DAG s in d do
4:          sem(s) ← IDENTIFY_SEMANTICS(s)        // e.g., input expression, filter, grouping, window, computation
5:          Replacements(s) ← { EXACT(s) }        // the exact computation is always a candidate
6:          for each rule r in R such that r.pattern matches s do
7:              for each candidate c in r.APPLY(s, F) do     // Algorithm 1.1
8:                  // c is exact operators plus summary build / estimation nodes (no merge nodes yet)
9:                  if c provably cannot meet acc(s) then
10:                     PRUNE(c, reason)
11:                 else
12:                     ANNOTATE(c, input, filter, grouping, window, estimates, acc(s))
13:                     Replacements(s) ← Replacements(s) ∪ { c }
14:                 end if
15:             end for
16:         end for
17:     end for
18:     // one whole-workload candidate per combination of per-sub-DAG replacements
19:     for each choice (c_1, …, c_n) in Replacements(s_1) × … × Replacements(s_n) do
20:         C1 ← C1 ∪ { SUBSTITUTE(d, s_1 ↦ c_1, …, s_n ↦ c_n) }
21:     end for
22: end for
23: return C1
```

*Example for Algorithm 1* (the workload of [Example 1](#example-1-aggregation-over-dimensions--the-candidate-set-through-every-stage)). Q1 needs an
exact answer, so every summary replacement for it is pruned and only the exact
option remains for each of its two sub-DAGs, the per-series rate (s₁) and the
per-`job` sum (s₂): its exact accumulator state. Q2's per-series
`sum_over_time` (s₃) has no summary family and gets one option, its exact Sum
accumulator state. Q2's top-*k* (s₄) tolerates error and gets three
replacements. The Cartesian product gives 1 × 1 × 1 × 3 = 3 whole-workload
candidates.

```mermaid
flowchart LR
  subgraph IN["d: one workload LogicalDAG"]
    direction TB
    s1["s₁ = Q1 · rate(…[1m]) per series<br/>accuracy: exact"]:::exact
    s2["s₂ = Q1 · sum by (job) (s₁)<br/>accuracy: exact"]:::exact
    s3["s₃ = Q2 · sum_over_time(…[1m]) per series<br/>accuracy: ε = 0.01"]:::exact
    s4["s₄ = Q2 · topk by (job) (10, s₃)<br/>accuracy: ε = 0.01"]:::exact
  end
  subgraph R1["Replacements(s₁)"]
    direction TB
    a3["Exact Rate accumulator<br/>per series"]:::exact
  end
  subgraph R2["Replacements(s₂)"]
    direction TB
    d3["Exact Sum accumulator<br/>per job"]:::exact
    a2["no summary candidates:<br/>Sum has no summary family"]:::exact
  end
  subgraph R3["Replacements(s₃)"]
    direction TB
    e3["Exact Sum accumulator<br/>per series"]:::exact
  end
  subgraph R4["Replacements(s₄)"]
    direction TB
    b1["Exact sort + limit per job"]:::exact
    b2["CMS + top-10 heap per job"]:::summary
    b3["Hydra over all jobs"]:::summary
  end
  subgraph OUT["C1 = Replacements(s₁) × … × Replacements(s₄) = 1 × 1 × 1 × 3 = 3 candidates"]
    direction TB
    c1["① accumulators s₁, s₂, s₃ + exact s₄"]:::ok
    c2["② accumulators s₁, s₂, s₃ + CMS s₄"]:::ok
    c3["③ accumulators s₁, s₂, s₃ + Hydra s₄"]:::ok
  end
  s1 --> R1
  s2 --> R2
  s3 --> R3
  s4 --> R4
  R1 --> OUT
  R2 --> OUT
  R3 --> OUT
  R4 --> OUT
  classDef data fill:#f1f3f4,stroke:#5f6368,color:#000;
  classDef exact fill:#fff,stroke:#5f6368,color:#000;
  classDef summary fill:#e8f0fe,stroke:#1a73e8,stroke-width:2px,color:#000;
  classDef estimate fill:#e6f4ea,stroke:#188038,color:#000;
  classDef pruned fill:#fff,stroke:#d93025,stroke-dasharray:4 3,color:#d93025;
  classDef ok fill:#fff,stroke:#188038,stroke-width:2px,color:#000;
```

**Algorithm 1.1: r.APPLY(s, F) — Applying one rewrite rule to a sub-DAG**

A rule `r` has a **pattern**, the shape of logical sub-DAG it matches (for
example `TopK(k, x) by (g)`), and one or more **replacement templates**, each a
sub-DAG of ASAP-aware operators with a summary slot to fill (for example "a
summary that estimates per-key frequency, one per group, plus a top-*k* heap").
A template with no summary slot is a pure query rewrite, such as `avg` as
`sum` / `count`.

```text
Input:  r — a rewrite rule (pattern, replacement templates)
        s — a sub-DAG that matches r.pattern
        F — summary-family capabilities
Output: Out — candidate replacement sub-DAGs for s

1:  b ← MATCH(r.pattern, s)                 // binds input expression, filter, key / value, grouping,
2:                                          // window, and parameters such as k or the quantile q
3:  Out ← ∅
4:  for each template t in r.templates do  // e.g. TopK: CMS + heap per group, Hydra over all groups
5:      if t has no summary slot then
6:          Out ← Out ∪ { t.INSTANTIATE(b) }                 // pure query rewrite
7:          continue
8:      end if
9:      for each family f in F such that f supports t.required_estimates(b)
10:                                    and f supports t.grouping_mode(b) do   // per group or over all groups
11:         build ← SUMMARY_BUILD(f, b.input, b.filter, b.key_or_value, b.grouping, b.window)
12:         est   ← SUMMARY_ESTIMATE(f, build, t.estimate(b))   // e.g. p99, top-k, entropy
13:         c ← t.INSTANTIATE(b, build, est)   // wires in the remaining exact operators, e.g. the heap
14:         Out ← Out ∪ { c }
15:     end for
16: end for
17: return Out
```

Every size is decided in Stage 1; Stage 3 only checks the composed accuracy.
Algorithm 1 checks whether a family can meet `acc(s)` at all and
yields the algorithm unsized (Pass 1's `HowToComputeAggregateMeasure::Summary`).
When Pass 1 adds the algorithm to its memo group, it adds one build per
configuration of the algorithm's predefined list (`parameter_list`); Pass 2
decides which builds each reader can use. Pass 2 never resizes a summary for its own readers: a
tumbling-window chain inherits the size of the build it replaces (a merge of equal-size
tumbling windows keeps the guarantee when the family's merged error is `Exact` or
`AsIfBuiltOverUnion`), and a build shared by several readers takes the
strictest reader's size, one state group per distinct size. Pass 1
(`pass1_memo`) reads no accuracy target, so no failure probability sizes its
builds: each build's error follows from its configuration, and Pass 2 gives
each readout its required accuracy, turning a whole-result failure
probability into a per-value one with the number of values one evaluation
returns.
Stage 3 never resizes: a candidate whose sizes miss the composed accuracy
target is rejected.
Pass 1 creates no merge nodes: each candidate summarizes exactly its own
window, and merging across windows comes from the window-composition rule in
Pass 2.

*Example for Algorithm 1.1* (Q2 of [Example 1](#example-1-aggregation-over-dimensions--the-candidate-set-through-every-stage)). MATCH binds the
parameters of Q2. The TopK rule has two templates: one summary per group,
or one summary over all groups. For each template, only families that support
the needed estimate are used: the Count-Min Sketch fills the per-group
template, Hydra fills the all-groups template, and KLL is skipped because it
cannot estimate per-key frequencies.

```mermaid
flowchart LR
  S["s · topk by (job) (10,<br/>sum_over_time(http_requests_total[1m]))"]:::exact
  B["b = MATCH(r.pattern, s)<br/>input: http_requests_total<br/>key: series · grouping: by job<br/>window: 1m · k = 10"]:::exact
  T1["template t₁:<br/>frequency summary per group<br/>+ top-k heap"]:::exact
  T2["template t₂:<br/>one summary over all groups"]:::exact
  X["f = KLL<br/>✗ skipped: no per-key frequency"]:::pruned
  S -->|"line 1"| B
  B --> T1
  B --> T2
  T1 -.->|"line 9"| X
  subgraph C1["c₁ (f = Count-Min Sketch)"]
    direction LR
    m1["build: CMS per job"]:::summary --> m2["estimate: per-series sums"]:::estimate --> m3["top-10 heap per job"]:::exact
  end
  subgraph C2["c₂ (f = Hydra)"]
    direction LR
    h1["build: Hydra over job"]:::summary --> h2["estimate: top-10 per job"]:::estimate
  end
  T1 -->|"lines 11–13"| C1
  T2 -->|"lines 11–13"| C2
  classDef data fill:#f1f3f4,stroke:#5f6368,color:#000;
  classDef exact fill:#fff,stroke:#5f6368,color:#000;
  classDef summary fill:#e8f0fe,stroke:#1a73e8,stroke-width:2px,color:#000;
  classDef estimate fill:#e6f4ea,stroke:#188038,color:#000;
  classDef pruned fill:#fff,stroke:#d93025,stroke-dasharray:4 3,color:#d93025;
  classDef ok fill:#fff,stroke:#188038,stroke-width:2px,color:#000;
```

#### Pass 2: ASAP-aware common-subexpression elimination

**Sub-DAG sharing** means several consumers reference one operator and its
upstream dependencies. Traditional Common-Subexpression Elimination (CSE) provides common sub-DAG sharing for
eligible, structurally identical computations. ASAP-aware CSE extends it with
summary-specific sharing rules.
Computations can share work when they use identical expressions, when one
summary build node supports several estimates, or when one window summary can answer
their overlapping windows.

| ASAP-aware CSE rule | Sharing condition | Shared computation |
|---|---|---|
| Identical-expression rule | The input and computation semantics are identical. | One common computation node serving multiple consumers. |
| Summary-capability rule | The computations have the same summary input data and the same window, and one summary supports all requested computations and their accuracy requirements. | One summary build node feeding several estimation nodes, e.g. UnivMon → distinct count, entropy, L2 norm. |
| Window-composition rule | The computations have the same summary input data, and one window summary can answer the requested windows within their accuracy requirements. | One window summary feeding per-query merge (where needed) and estimation nodes, e.g. a sliding-window or tumbling-window KLL, or an Exponential Histogram with a KLL per EH bucket. |
| Rollup rule | A coarse exact accumulator (`sum`, `min`, `max`) or per-group sketch reads the same rows as a finer build of the same family (a sketch at any size) the workload already computes, grouped by a superset of its keys. | Exact: the finer accumulator's finalized values feeding an exact accumulator grouped by the coarse keys, e.g. `sum by (job)` from `sum by (job, instance)`. Sketch: a rollup (a `SummaryMerge` with `group_by`) of the finest build's states by the coarse keys, e.g. a KLL per `job` merged from the KLLs per `(host, job)`. Every coarse grouping of one finest build rolls up together, and that build is sized for its strictest reader. Every coarse reader must be an estimate whose merged readout keeps a guarantee (not a heap's top-k or UnivMon's entropy). The rolled-up state keeps the family's merged guarantee: KMV, HLL, DDSketch, Count-Min and Count Sketch give the direct coarse build's state, UnivMon its total, distinct count and L2, and KLL keeps its rank bound. Stage 3 prices one merge per input state and the coarse groups' states. With the same keys over fewer rows (a filter on keys), there is no merge: the narrower group and its readouts are a `Filter` over the wider ones', exact or sketch. |
| Exact top-k reuse rule | Exact top-k computations read the same input and partition with different `k`. | One ranking (`Limit(k_max)` over `Sort`) that each top-k reads its first `k` rows from. |

The rules compare computations by their **summary input data**: what a summary for
that computation would ingest, namely the data source, the filters, and the key
or value being summarized together with its grouping. The summary input data does
not include the window; the window-composition rule compares windows
separately.

A PromQL scan projects only the labels its query uses, so two scans of one
metric read the same rows with different columns (`quantile by (host, job)`
and `quantile by (job)` over `data`). The identical-expression rule treats them
as one input: the implementation widens every scan of the metric without label
matchers to the union of those labels. Time ranges, time shifts, and per-series
summaries without a filter (with the nodes that read their state) keep the
wider rows; every other consumer reads its own columns through a projection.
These candidates are kept only when they share a scan. A SQL table scan reads
every column of the table, so two queries over one table already have equal
scans; a scan is shared even though a table's rows have no unique key, since
each reader reads every row the scan outputs.

The examples behind these rules:

* **Summary-capability rule ([Example 2](#example-2-one-summary-for-several-computations--the-summary-capability-rule-in-pass-2)).** One UnivMon over `src_ip` from
  `flows` in the last minute serves three queries refreshed every 10 s:
  `COUNT(DISTINCT src_ip)`, the entropy of the `src_ip` distribution, and the
  L2 norm of per-`src_ip` counts. Each flow record updates the UnivMon once; a
  distinct-count, an entropy and an L2 estimation node each compute their
  statistic from it. The UnivMon is sized for the strictest of the three accuracy
  requirements.
* **Window-composition rule, sliding or tumbling window ([Example 3,
  Pattern B](#example-3-pattern-b)).** For `quantile_over_time(0.99, latency_ms[5m])` repeated every
  minute, one window summary serves every evaluation. With a sliding-window
  KLL, each sample updates the 5 active windows, and each evaluation reads the
  one that has just completed. With 1-min tumbling-window KLLs, each sample
  updates one window, and each evaluation merges the latest 5 with a merge
  node; consecutive evaluations share 4 of them.
* **Window-composition rule, Exponential Histogram ([Example 3, Pattern A](#example-3-pattern-a)).**
  One Exponential Histogram over the last 5 years, with a KLL per EH bucket,
  serves the p99
  queries over `[5y]`, `[1y]`, `[1y] offset 1y`, `[1y] offset 2y` and
  `[3y] offset 2y`. Each query's merge node merges the EH buckets covering
  its interval, and its estimation node computes p99 from the merged KLL.
* **Other quantiles share for free ([Example 3, Pattern B](#example-3-pattern-b)).** One KLL answers every quantile, so adding
  `quantile_over_time(0.5, latency_ms[5m])` to the sliding-window dashboard
  adds only a p50 estimation node next to the p99 one, reading the same KLL,
  with no new summary.

Windows, sliding windows, tumbling windows and Exponential Histograms are defined in
[Appendix: Windows and window summaries](#appendix-windows-and-window-summaries).

Rules are defined by each summary family's capabilities and semantic
requirements. A shared summary must meet the strictest accuracy requirement
among its consumers. Applying a rule adds a shared candidate and keeps the
independent candidates, so selection can compare both.

**Algorithm 2: Logical Pass 2 — ASAP-aware common-subexpression elimination**

```text
Input:  C1 — CandidateLogicalASAPDAGs from Pass 1
        F  — summary-family capabilities (estimates, sizing, error bound, mergeable)
Output: C2 — CandidateLogicalASAPDAGs with sharing

1:  C2 ← C1                                    // independent candidates are kept
2:  for each candidate d in C1 do
3:      Opts ← ∅                               // sharing options found in d
4:
5:      // Identical-expression rule
6:      for each group G of nodes in d with identical input and computation semantics, |G| ≥ 2 do
7:          Opts ← Opts ∪ { one common node serving all consumers in G }
8:      end for
9:
10:     // Summary-capability rule
11:     for each group G of computations in d with the same summary input data and window, |G| ≥ 2 do
12:         for each family f in F that supports every estimate requested in G do
13:             a ← strictest accuracy requirement in G
14:             if f can be sized to meet a for every computation in G then
15:                 Opts ← Opts ∪ { one build node of f sized for a → one estimation node per computation }
16:             end if
17:         end for
18:     end for
19:
20:     // Window-composition rule (G may be a single repeating query)
21:     for each group G of computations in d with the same summary input data do
22:         for each family f in F that supports every estimate requested in G do
23:             for each window summary w in WINDOW_SUMMARIES(G) do
24:                 if CAN_SHARE(w, f, G) then
25:                     Opts ← Opts ∪ { SHARED_WINDOW_SUMMARY(w, f, G) }
26:                 end if
27:             end for
28:         end for
29:     end for
30:
31:     for each non-empty, non-conflicting subset O ⊆ Opts do
32:         C2 ← C2 ∪ { APPLYSHARING(d, O) }
33:     end for
34: end for
35: return C2


WINDOW_SUMMARIES(G):     // candidate window summaries for G; each q in G has
                         // window length W_q and evaluation interval E_q
    Tumbling(L)      for every L that divides every W_q and every E_q
    Sliding(L, s)    for every L that divides every W_q,
                     and every s < L that divides L and every E_q     // s = L is Tumbling(L)
    EH               one EH covering the oldest data any q in G reads

PIECES(w, q):            // how many summaries of w one evaluation of q reads
    Tumbling(L)      W_q / L
    Sliding(L, s)    W_q / L                       // 1 when L = W_q: read one completed window
    EH               number of EH buckets that overlap q's window

CAN_SHARE(w, f, G):      // can one w over f answer every query in G?
    if some q in G has PIECES(w, q) > 1 and f is not mergeable then
        return false
    return w over f, sized for the strictest accuracy in G, meets every q's accuracy
                         // for EH this includes the bucket-boundary error

SHARED_WINDOW_SUMMARY(w, f, G):
    one window-summary node: w over f, sized for the strictest accuracy in G
    for each q in G:
        merge node: merges the PIECES(w, q) pieces covering q's window   // omitted when PIECES = 1
        estimation node: computes q's estimate from the merged result (or the single piece)
```

The divisibility conditions make every summary a query needs a completed one
when the query evaluates; see
[Appendix: Windows and window summaries](#appendix-windows-and-window-summaries).
For example, `quantile_over_time(0.99, latency_ms[5m])` every 1 min
(W = 5 min, E = 1 min) gives `Tumbling(1 min)` with PIECES = 5, and
`Sliding(5 min, 1 min)` with PIECES = 1, which needs no merge node and so works
even for a summary that cannot be merged.

*Example for Algorithm 2, summary-capability rule* ([Example 2](#example-2-one-summary-for-several-computations--the-summary-capability-rule-in-pass-2)).
Pass 1 gave each of the three queries its own UnivMon. All three have the same
summary input data (`src_ip` from `flows`) and the same 1-min window, and
UnivMon supports all three estimates, so lines 11–15 add one shared UnivMon,
sized for the strictest accuracy requirement. The separate UnivMons stay in
C2 as well.

```mermaid
flowchart LR
  subgraph BEFORE["In C1: one UnivMon per query"]
    direction TB
    u1["UnivMon · src_ip · 1m"]:::summary --> e1["distinct count"]:::estimate
    u2["UnivMon · src_ip · 1m"]:::summary --> e2["entropy"]:::estimate
    u3["UnivMon · src_ip · 1m"]:::summary --> e3["L2 norm"]:::estimate
  end
  subgraph AFTER["Added to C2: one shared UnivMon"]
    direction TB
    u["UnivMon · src_ip · 1m<br/>sized for strictest accuracy"]:::summary
    u --> f1["distinct count"]:::estimate
    u --> f2["entropy"]:::estimate
    u --> f3["L2 norm"]:::estimate
  end
  BEFORE -->|"same summary input data<br/>+ same window"| AFTER
  classDef data fill:#f1f3f4,stroke:#5f6368,color:#000;
  classDef exact fill:#fff,stroke:#5f6368,color:#000;
  classDef summary fill:#e8f0fe,stroke:#1a73e8,stroke-width:2px,color:#000;
  classDef estimate fill:#e6f4ea,stroke:#188038,color:#000;
  classDef pruned fill:#fff,stroke:#d93025,stroke-dasharray:4 3,color:#d93025;
  classDef ok fill:#fff,stroke:#188038,stroke-width:2px,color:#000;
```

*Example for Algorithm 2, window-composition rule* ([Example 3, Pattern
B](#example-3-pattern-b)). G holds one query, a p99 over 5 min evaluated every
1 min (W = 5 min, E = 1 min). Counting in whole minutes, `WINDOW_SUMMARIES(G)`
returns `Tumbling(1m)`, since 1 min is the only length that divides both 5 and
1, plus `Sliding(5m, 1m)` and one EH. KLL is mergeable, so all three pass
`CAN_SHARE` (line 24) and become options. They all replace the same computation and
therefore conflict, so line 31 adds each one as a separate candidate.

```mermaid
flowchart TB
  Q["G = { q } · quantile_over_time(0.99, latency_ms[5m]) every 1 min · f = KLL"]:::exact
  subgraph T["Tumbling(1m) · PIECES = 5"]
    direction LR
    t1["1-min KLLs"]:::summary --> t2["merge latest 5"]:::summary --> t3["p99"]:::estimate
  end
  subgraph SL["Sliding(5m, 1m) · PIECES = 1"]
    direction LR
    s1["5 active 5-min KLLs"]:::summary --> s3["p99 of the window<br/>that just completed"]:::estimate
  end
  subgraph EH["EH · PIECES = buckets overlapping 5 min"]
    direction LR
    h1["EH, one KLL per bucket"]:::summary --> h2["merge covering buckets"]:::summary --> h3["p99"]:::estimate
  end
  Q --> T
  Q --> SL
  Q --> EH
  classDef data fill:#f1f3f4,stroke:#5f6368,color:#000;
  classDef exact fill:#fff,stroke:#5f6368,color:#000;
  classDef summary fill:#e8f0fe,stroke:#1a73e8,stroke-width:2px,color:#000;
  classDef estimate fill:#e6f4ea,stroke:#188038,color:#000;
  classDef pruned fill:#fff,stroke:#d93025,stroke-dasharray:4 3,color:#d93025;
  classDef ok fill:#fff,stroke:#188038,stroke-width:2px,color:#000;
```

The planner implements a subset of the window-composition rule today:
`Tumbling(L)` only, as a `SummaryTumblingWindowChain` (one node for all its tumbling windows) read
through a `SummaryMerge`, with `L = gcd(W_q, E_q)` for each query. Two or
more queries share one chain when their builds have the same family (at any
size), the same summary input data and the same output column names, and
their windows end at the same time. Two shared grids are offered: the
finest of their own tumbling-window widths, for the queries whose widths it divides
(never finer than a chain some query builds anyway), and the gcd of all
their widths, even when it is finer than every query's own tumbling windows (1-min and
90-s tumbling windows share 30-s tumbling windows). Queries that repeat at different intervals
read the same tumbling windows, each at its own cadence. Finer tumbling windows mean more states
kept and more tumbling windows merged, so Stage 3's pricing decides which grid, if
any, pays; no tumbling-window-count limit is imposed beyond the tumbling-window count fitting in
32 bits. The chain covers the longest window and is sized
for all of them, each parameter at its largest value among them, as the
summary-capability rule sizes a shared build. Each query merges the
windows a `TimeRange` over the chain selects for its own range; the chain
has no range and no window count of its own.
For example, `quantile_over_time(0.5, m[1m])` and
`quantile_over_time(0.9, m[5m])`, both every 10 s, read one chain of thirty
10-s KLL tumbling windows: the 1-min query merges the newest 6, the 5-min query all
30. And `quantile_over_time(0.5, m[15m])` every 1 min and every 5 min read
one chain of fifteen 1-min tumbling windows instead of fifteen 1-min and three 5-min
tumbling windows. A query grouped by fewer keys also reads the chain of a finer
grouping whose window is at least its own, on tumbling windows that divide its own,
when the family merges states of different groups: it merges its newest
tumbling windows, then rolls the groups up into its own (a regrouping `SummaryMerge`
over the newest-tumbling-window merge). For example, `SELECT city,
percentile_cont(0.9) … INTERVAL '20' MINUTE GROUP BY city` and the global
p50 and p90 over the last 5 minutes, both every 10 s, read one chain of 120
per-city 10-s KLL tumbling windows: the 5-minute query merges each city's newest 30,
then all cities into one state that answers both its percentiles. The chain
is sized for every reader, here both queries' ε. A rollup to no keys over
a SQL table's states stands for a global SQL aggregate, so it has one
state, empty over no rows. A family that merges exactly keeps each query's
guarantee, since a merge of fewer tumbling windows is one build over the shorter
window, and each query fails with at most the shared state's failure
probability. Stage 3 prices each merge by the tumbling windows it reads, at its
query's rate. The per-query chains stay candidates too. A chain read at different intervals is not kept across
evaluations from query time: that option needs every reader to build one
new tumbling window per evaluation. Long-window segments, sliding windows and
Exponential Histograms are not implemented yet.

### 2. Physical ASAP-aware optimization

Physical optimization turns each logical candidate into physical candidates.
It makes two ASAP-specific decisions, described below. Parallelism, partitioning
and resource management are TODO.

#### Materialization

Materialization decides, for each sub-DAG, whether its output is stored, on disk
or in memory, across (batch) query executions. Stage 2 makes this decision in three steps:

1. **Materialize or not.** A sub-DAG that is not materialized always runs at
   query time and keeps nothing.
2. **If materialized, ingestion time or query time.** This is when the output
   is computed. A sub-DAG that runs at ingestion time is therefore always
   materialized, because its output must be kept until a query reads it.
3. **Where and how long to store it:** on disk or in memory, and for how long.
   The deployment's cost model estimates the cost of each choice.

This gives each sub-DAG three options:

* **Materialized at ingestion time:** the sub-DAG runs as data arrives, and its
  output is stored before any query asks for it. For example, the 1-min
  tumbling-window KLLs in Example 4, Pattern B.
* **Materialized at query time:** the sub-DAG runs when a query first needs
  it, and its output is stored so that later executions, or other queries in
  the same batch, reuse it instead of recomputing it. For example, an
  Exponential Histogram built when the batch in Example 4, Pattern A runs and
  read by all five of its queries.
* **Not materialized:** the sub-DAG runs at query time for each execution, and
  its output is discarded afterward.

Whichever option is chosen for each sub-DAG, the plan must also satisfy these
constraints:

* A materialized output is stored for as long as any of its consumers still
  needs it.
* Every node upstream of an ingestion-time node also runs at ingestion time.

The decision depends on the workload's `recurrence` and `predictability` and on
the `DataWorkload`. Typical outcomes:

* Read by repeated queries while data keeps arriving: materialize at ingestion
  time.
* Read by several queries in one batch, or over data at rest: materialize at
  query time.
* Read once by an ad hoc query: do not materialize.

A shared summary is materialized once for all its consumers. See Example 4.

The planner implements a subset of these options today. In code each option
is a timing and a lifetime (`PhysicalProperties`, ProjectASAP/ASAPPlanner#1200): materialized at
ingestion time is ingestion time with lifetime `AcrossEvaluations`;
materialized at query time is query time with lifetime `OneEvaluation`
(reused within one evaluation) or `AcrossEvaluations` (materialized for later
evaluations); not materialized is lifetime `None`. Stage 2 enumerates
materialization for summary builds (`SummaryAgg` and `SummaryTumblingWindowChain`); each
is offered not materialized, materialized at ingestion time `AcrossEvaluations(Memory)` when
it is eligible to run at ingestion time, and materialized at query time
`OneEvaluation(Memory)` when two or more queries read it. Of every other
sub-DAG that two or more queries read (for example a `Scan` that a 1 m and a
5 m window both read), only the highest node is a materialized-output candidate:
one that a query's output, or a node only one query reads, consumes. It is
offered not materialized and `OneEvaluation(Memory)` only, since raw rows are not
maintained at ingestion time. Below an ingestion-time build it stays not
materialized: the ingestion side reads its own copy. When the deployment's
capabilities declare `query_time_results_retained`, a tumbling-window chain
that builds exactly one new tumbling window per evaluation is also offered
query time `AcrossEvaluations(Memory)`: the tumbling windows built at query
time are materialized for the next evaluations. Nothing is placed on disk yet.

A runtime builds every ingestion-time state on the grid of its width anchored
at the epoch, so an ingestion-time build must end on that grid at every
evaluation of its readers. For a tumbling-window chain, the tumbling-window width divides each
known evaluation phase. For a whole-window build (one window per evaluation,
no tumbling-window chain), the readers share one fixed interval, their declared phases
agree, and the interval and a declared phase are multiples of the window:
`m[5m]` every 5 minutes is one tumbling 5-minute window maintained at
ingestion time and read at each evaluation, as a one-tumbling-window chain would be, while `m[20s]` every 20 s at phase
5 s, or every 30 s, is not kept whole (Pass 2 offers 5 s or 10 s tumbling windows). A
reader whose evaluation times are not known (an estimated rate, a one-off
query without a time, or an unknown recurrence) has no known evaluation grid
(`QueryRecurrence::evaluation_grid_ms` is `None`), and Pass 2 adds no
tumbling-window chain for a state it reads. A fixed interval always declares
its phase: Prometheus staggers rule groups by a hash, so no phase can be
assumed. Below a PromQL subquery the
grid is the subquery's: `<expr>[10m:30s]` evaluates `<expr>` at the
multiples of 30 s whatever the outer grid, and `<expr>[10m:]` at the
server's default interval, which the planner does not know, so a state
there gets no chain.

#### Physical operator implementation

Physical operator implementation converts every node to physical operators, for
example TopK as a sort followed by a limit, or a KLL node as summary build,
merge and quantile estimation operators.

**Algorithm 3: Physical ASAP-aware optimization**

```text
Input:  C2 — CandidateLogicalASAPDAGs from stage 1
        recurrence, predictability, DataWorkload
Output: C3 — CandidatePhysicalASAPDAGs

1:  C3 ← ∅
2:  for each LogicalASAPDAG d in C2 do
3:      // Materialization: options per sub-DAG
4:      for each sub-DAG s in d do
5:          Opt(s) ← { (QueryTime, None) }
6:          for each medium in {memory, disk} do
7:              Opt(s) ← Opt(s) ∪ { (IngestionTime, AcrossEvaluations(medium)), (QueryTime, OneEvaluation(medium)) }
8:          end for
9:      end for
10:
11:     for each assignment m in Opt(s_1) × … × Opt(s_n) do
12:         // constraint: everything upstream of an ingestion-time node also runs at ingestion time
13:         if some s with timing(m(s)) = IngestionTime has an upstream node u with timing(m(u)) ≠ IngestionTime then
14:             PRUNE(m, "upstream of ingestion-time node not at ingestion time")
15:             continue
16:         end if
17:         // constraint: keep a materialized output as long as any consumer needs it
18:         for each s with lifetime(m(s)) ≠ None do
19:             retention(s) ← latest time any consumer of s reads it    // from recurrence, windows
20:         end for
21:         // a shared summary is one node, so it is materialized once for all consumers
22:
23:         // Physical operator implementation
24:         for each node v in d do
25:             Impl(v) ← physical operator implementations of v      // e.g. TopK → sort + limit
26:         end for
27:         for each choice (i_1, …, i_k) in Impl(v_1) × … × Impl(v_k) do
28:             C3 ← C3 ∪ { BUILDPHYSICAL(d, m, retention, i_1, …, i_k) }
29:         end for
30:     end for
31:     // TODO: parallelism, partitioning, resource management
32: end for
33: return C3
```

`recurrence`, `predictability` and the `DataWorkload` do not prune options
here; they determine the cost of each option, which stage 3 uses to pick the
cheapest plan (the typical outcomes above).

On the memo, Stage 2 prunes per physical alternative (a logical candidate
with one timing and lifetime) and records each pruned alternative in `PhysicalASAPMemoCandidates::pruned_candidates`
([Pruning by stage](#pruning-by-stage)). It does not generate a
configuration the deployment cannot run: an ingestion-time alternative
without an ingestion pipeline (`NoIngestionPipeline`), a Count-Min build
whose weights are not proven non-negative
(`CountMinWeightsNotProvenNonNegative`), and an alternative one of the
deployment's exclusions matches (`ExcludedByDeployment`, naming the
capability it comes from: e.g. a scan of raw data the deployment does not
retain, at query time or materialized across evaluations, is
`ExcludedByDeployment(RawDataNotRetained)`). It
then removes the candidates no buildable input or query output can use
(`InputHasNoBuildableProducer`, `ReachesNoQueryOutput`),
repeating until nothing more is removed. Stage 2 makes no execution-scope
copies: how many times a candidate runs is Stage 3's choice. Stage 3 runs
a candidate with lifetime None or `OneEvaluation` once per execution
context that selects it, and builds each run as a node of the plan.

*Example for Algorithm 3* ([Example 4, Pattern B](#example-4-materialization-of-window-summaries-in-physical-planning)).
The logical candidate is the `Tumbling(1m)` KLL option from Algorithm 2. The
diagram shows three of its physical properties assignments, each drawn as a copy
of the DAG with every node colored by its materialization. Line 13 enforces one
rule: a node can run at ingestion time only if every node it reads from also
runs at ingestion time, because otherwise its input does not exist yet when
data arrives. In m₂ the merge node is placed at ingestion time, but the 1-min
KLLs it merges are built only at query time, so there is nothing to merge
while data is arriving, and m₂ is pruned. Assignments m₁ and m₃ are both
valid, and stage 3 chooses between them by cost.

```mermaid
flowchart TB
  subgraph M1["m₁ · ✓ kept"]
    direction LR
    a0[("latency_ms")]:::data --> a1["<b>KLL build node</b><br/>1-min tumbling<br/>ingestion · memory<br/>kept 5 min"]:::ingest --> a2["<b>KLL merge node</b><br/>latest 5<br/>query time · not stored"]:::notmat --> a3["<b>p99 estimation node</b><br/>query time · not stored"]:::notmat
  end
  subgraph M2["m₂ · ✗ pruned (line 13)"]
    direction LR
    b0[("latency_ms")]:::data --> b1["<b>KLL build node</b><br/>1-min tumbling<br/>query time · stored"]:::qtime -->|"✗ KLLs not built yet<br/>when data arrives"| b2["<b>KLL merge node</b><br/>latest 5<br/>ingestion"]:::ingest --> b3["<b>p99 estimation node</b><br/>query time · not stored"]:::notmat
  end
  subgraph M3["m₃ · ✓ kept"]
    direction LR
    c0[("latency_ms")]:::data --> c1["<b>KLL build node</b><br/>1-min tumbling<br/>query time · not stored"]:::notmat --> c2["<b>KLL merge node</b><br/>latest 5<br/>query time · not stored"]:::notmat --> c3["<b>p99 estimation node</b><br/>query time · not stored"]:::notmat
  end
  subgraph P1["BUILDPHYSICAL for m₁ (lines 24–28)"]
    direction LR
    p1["KLL insert operator<br/>at ingestion"]:::ingest --> p2["KLL merge operator<br/>at query time"]:::notmat --> p3["quantile operator<br/>at query time"]:::notmat
  end
  subgraph LEG["Legend: when a node runs and whether its output is stored"]
    direction LR
    l1["(IngestionTime, AcrossEvaluations)"]:::ingest ~~~ l2["(QueryTime, OneEvaluation)"]:::qtime ~~~ l3["(QueryTime, None)"]:::notmat
  end
  M1 --> P1
  LEG ~~~ M1
  M1 ~~~ M2
  M2 ~~~ M3
  linkStyle 4 stroke:#d93025,stroke-width:2px,color:#d93025
  classDef data fill:#f1f3f4,stroke:#5f6368,color:#000;
  classDef ingest fill:#e8f0fe,stroke:#1a73e8,stroke-width:2px,color:#000;
  classDef qtime fill:#fef7e0,stroke:#e37400,stroke-width:2px,color:#000;
  classDef notmat fill:#fff,stroke:#5f6368,stroke-dasharray:4 3,color:#000;
  style M2 stroke:#d93025,stroke-dasharray:4 3
```

### 3. Plan selection

Selection rejects every candidate that misses an accuracy target and then
picks the cheapest remaining plan. Query latency bounds and cluster capacity
are left for later: selection does not check them yet. It is the only stage that uses the deployment's cost
and accuracy models, and the only stage that discards valid candidates;
earlier stages only prune provably invalid ones. Accuracy is
estimated by the deployment's accuracy model, not assumed from a summary's
nominal bound. Cost is evaluated for the whole workload rather than per query,
which is what lets one shared summary beat several cheaper independent ones:
the cost of a shared summary is estimated once, with the demand of all its
consumers.

Selection first measures each valid candidate's resource usage, with no
prices (`ResourceUsage`: CPU operations and scanned bytes per second, average
and peak memory, disk, peak CPU cores and each query's latency). The
deployment's cost model (`CostModel`, in `CostInputs`) then turns
usage into a choice:

| Cost model | Deployment | How the plan is chosen |
|---|---|---|
| Cost model 1, `UsageOverTime(ResourceUnitCost)` (default) | Pay-as-you-go | Unit cost × usage per second; the cheapest wins |
| Cost model 2, `ProvisionedCapacity(ResourceUnitCost)` | Pays for provisioned capacity | Unit cost × peak memory, peak CPU cores and disk; the cheapest wins |
| Cost model 3, `ClusterCapacity(ClusterLimits)` | Its own cluster | No prices: a candidate over the cluster's memory, disk or (optionally) cores is invalid; the objective `LowestLatency` or `LeastMemory` chooses among the rest |

### 4. Execution

Execution runs outside ASAPPlanner. The deployment runs the selected plan as
given: it does not choose among summaries or decide what to materialize.

## End-to-end examples

To see examples in DAG Viewer, following the instructions [here](TODO: write an instruction and link here).

Each example's workload is shown as tables. Field names in code font are the
fields of
[`workload.rs`](https://github.com/ProjectASAP/ASAPQuery/blob/main/crates/core/planner/asap-types/src/workload/mod.rs),
except `lookback` and `as_of`, which the query text states (its range and
offset). Each query reads the event-time window [`as_of` − `lookback`, `as_of`].
`as_of` is the window's end; `lookback` is its length. An
`as_of` of "evaluation time" means no offset: the window ends whenever the
query runs, so it moves forward with each evaluation. A fixed `as_of`, such as
T − 1 y, pins the window to a historical interval. An approximate accuracy target
(`AccuracyTarget::max_error(ε).failure_probability(δ)`) means the answer's error
is at most ε with probability at least 1 − δ.

| Example | Shows |
|---|---|
| 1. Aggregation over dimensions | How the candidate set grows through every stage |
| 2. One summary for several computations | Pass 2: summary-capability rule |
| 3. Aggregation over windows | Pass 1 and Pass 2: window-composition rule |
| 4. Materialization of window summaries | Stage 2: materialization, decoupled from stage 1 |

In the diagrams below, grey cylinders are input data, white boxes are exact
operations and summary merges, blue boxes are summary build nodes, and green
rounded boxes are summary estimation nodes.

### Shared data workload

Unless an example says otherwise, every example uses this data workload:

| `DataWorkload` field | Meaning | Value |
|---|---|---|
| `arrival` | Whether the data is at rest, still arriving (`Ingesting`), or both (`Mixed`); an arriving variant carries `rows_per_second`, the samples arriving per second across all sources | `Ingesting`, about 66,667 samples/s |
| `sources[metric].sample_interval` | How often each series of the metric delivers one sample (the scrape interval in Prometheus). PromQL uses it as the look-back horizon of instant selectors. | 15 s |
| `sources[metric].series_count` | Number of distinct series (or keys) of the metric | 1,000,000 series |

With 1,000,000 series each sampled every 15 s, the ingestion rate is
1,000,000 / 15 ≈ 66,667 samples/s.

### Example 1: Aggregation over dimensions — the candidate set through every stage

**Query workload.** Two PromQL dashboard panels over the last minute. The
first needs an exact total; the second tolerates error.

| Query | Repeats | `lookback` | `as_of` | Accuracy requirement | Latency requirement |
|---|---|---|---|---|---|
| Q1: `sum by (job) (rate(http_requests_total[1m]))` | every 10 s | 1 m | evaluation time | exact | none |
| Q2: `topk by (job) (10, sum_over_time(http_requests_total[1m]))` | every 10 s | 1 m | evaluation time | ε = 0.01, δ = 0.001 | ≤ 100 ms |

This example follows the workload's candidate set through every stage. Each
candidate covers both queries.

**Stage 0: 1 candidate.** The frontend converts both queries into one workload
`LogicalDAG` with no summaries:

```mermaid
flowchart TB
  subgraph Q1["Q1 · sum by (job) (rate(http_requests_total[1m]))"]
    direction LR
    x1[("http_requests_total")]:::data --> x2["range 1m"]:::exact --> x3["rate"]:::exact --> x4["sum by (job)"]:::exact
  end
  subgraph Q2["Q2 · topk by (job) (10, sum_over_time(http_requests_total[1m]))"]
    direction LR
    y1[("http_requests_total")]:::data --> y2["range 1m"]:::exact --> y3["sum_over_time"]:::exact --> y4["topk by (job) (10)"]:::exact
  end
  Q1 ~~~ Q2
  classDef data fill:#f1f3f4,stroke:#5f6368,color:#000;
  classDef exact fill:#fff,stroke:#5f6368,color:#000;
  classDef summary fill:#e8f0fe,stroke:#1a73e8,stroke-width:2px,color:#000;
  classDef estimate fill:#e6f4ea,stroke:#188038,color:#000;
```

**Stage 1, Pass 1: 3 candidates.** Pass 1 finds per-computation options for each query:

* **Q1** has two targets, the per-series `rate` and the per-`job` `sum`. Each
  has one option, its **exact accumulator state** (`SummaryAgg` with an exact
  family → `FinalizeExactAccumulator`), so Q1 has one option. Its accuracy
  requirement is exact, so no summary qualifies.
* **Q2** has two targets. The per-series `sum_over_time` has one option, its
  exact Sum accumulator state. The per-`job` top-*k* has three options, so Q2
  has three options. The exact one keeps a per-series sum and sorts
  within each `job`, which is costly at one million Zipf-distributed series.
  The approximate (ε, δ) target also admits a **Count-Min Sketch with a top-*k*
  heap per `job`**, and **Hydra over the whole `job` column**, where one sketch
  covers every (`job`, series) key and a top-*k* heap is still kept per `job`.

```mermaid
flowchart LR
  subgraph C["Q2 top-k's three per-computation options"]
    direction TB
    subgraph E["Exact"]
      direction LR
      e1[("input")]:::data --> e2["sum_over_time<br/>per series"]:::exact --> e3["sort + limit 10<br/>per job"]:::exact
    end
    subgraph CM["Count-Min + heap per job"]
      direction LR
      c1[("input")]:::data --> cg["group by job"]:::exact
      cg --> ca["Count-Min + heap<br/>job A"]:::summary --> ra(["top 10<br/>job A"]):::estimate
      cg --> cb["Count-Min + heap<br/>job B"]:::summary --> rb(["top 10<br/>job B"]):::estimate
      cg --> cn["… one instance<br/>per job"]:::summary --> rn(["top 10<br/>per job"]):::estimate
    end
    subgraph H["Hydra"]
      direction LR
      h1[("input")]:::data --> h2["one Hydra over all<br/>(job, series) keys<br/>+ heap per job"]:::summary --> h3(["top 10<br/>for each job"]):::estimate
    end
  end
  classDef data fill:#f1f3f4,stroke:#5f6368,color:#000;
  classDef exact fill:#fff,stroke:#5f6368,color:#000;
  classDef summary fill:#e8f0fe,stroke:#1a73e8,stroke-width:2px,color:#000;
  classDef estimate fill:#e6f4ea,stroke:#188038,color:#000;
```

Combining them gives 1 × 3 = 3 workload candidates:

| Query | Target | Options |
|---|---|---|
| Q1 | per-series `rate` | exact Rate accumulator |
| Q1 | per-`job` `sum` | exact Sum accumulator |
| Q2 | per-series `sum_over_time` | exact Sum accumulator |
| Q2 | per-`job` top-*k* | exact, Count-Min + heap, Hydra |

**Stage 1, Pass 2: 54 candidates.** Pass 2 applies two ASAP-aware CSE rules
to each of the 3 candidates, and keeps every original:

* **Identical-expression rule.** Both queries read the same range selector,
  `http_requests_total[1m]`, so Pass 2 adds a variant in which Q1 and Q2 share
  one input node. No summary is shared, because Q1 must be exact and no
  summary supports both queries.
* **Window-composition rule.** Each query reads a 1-min window every 10 s, so
  consecutive evaluations overlap by 50 s. For each query, Pass 2 adds two
  variants: a **sliding window** with L = 1 min and a 10-s slide, where each
  sample updates the 6 active windows, and **10-s tumbling windows**, merged 6
  at a time at every refresh. (Shorter sliding windows that are merged, such
  as 30-s windows with a 10-s slide, would add more candidates; this example
  leaves them out.)
  Tumbling windows need a mergeable summary. Q1's rates and sums, Q2's exact
  sums and Hydra merge exactly; Count-Min sketches do too, but their top-10
  heaps merge only approximately, so that candidate is kept and the accuracy
  model judges it in stage 3.

Each Pass 1 candidate therefore has 2 input choices (separate or shared) ×
3 window forms for Q1 (none, sliding, tumbling) × 3 for Q2, so stage 1 outputs
3 × 2 × 3 × 3 = 54 logical candidates.

The window-composition rule applied to Q2 in the Hydra candidate:

```mermaid
flowchart LR
  subgraph NO["Hydra · no window summary"]
    direction LR
    a1[("http_requests_total")]:::data --> a2["range 1m"]:::exact --> a3["Hydra"]:::summary --> a4(["top 10"]):::estimate
  end
  subgraph SL["Hydra · sliding window"]
    direction LR
    b1[("http_requests_total")]:::data --> b2["insert each sample into<br/>6 active 1-min windows"]:::summary --> b3(["top 10 from the<br/>completed window"]):::estimate
  end
  subgraph TU["Hydra · 10-s tumbling windows"]
    direction LR
    c1[("http_requests_total")]:::data --> c2["Hydra per<br/>10-s window"]:::summary --> c3["merge latest 6"]:::exact --> c4(["top 10"]):::estimate
  end
  classDef data fill:#f1f3f4,stroke:#5f6368,color:#000;
  classDef exact fill:#fff,stroke:#5f6368,color:#000;
  classDef summary fill:#e8f0fe,stroke:#1a73e8,stroke-width:2px,color:#000;
  classDef estimate fill:#e6f4ea,stroke:#188038,color:#000;
```

**Stage 2: 156 candidates.** Stage 2 picks, for each query, when its state is
computed and whether it is kept. What it can choose depends on the query's
window form from Pass 2:

| Window form | Physical options |
|---|---|
| None | **Raw:** rebuild the state from the last 1 min of raw samples at every refresh. It cannot be materialized: the window slides every 10 s, and most summaries cannot drop old data. |
| Sliding window | **Sliding, ingestion time:** insert each sample into the 6 active windows as it arrives (materialized at ingestion time). **Sliding, query time:** at each refresh, insert the last 10 s of raw samples into the 6 kept active windows (materialized at query time). Building the window from raw samples at query time without keeping it is the same plan as Raw. |
| 10-s tumbling windows | **Tumbling, ingestion time:** build each tumbling window as samples arrive and keep the last 6. **Tumbling, query time:** at each refresh, build only the newest tumbling window from the last 10 s of raw samples and reuse the 5 kept ones. **Tumbling, rebuilt:** at each refresh, build all 6 tumbling windows from the last 1 min of raw samples, merge them, and discard them (not materialized). |

```mermaid
flowchart LR
  in[("http_requests_total<br/>samples")]:::data

  subgraph R["Raw"]
    direction LR
    subgraph RQ["Query time, every 10 s"]
      r1["last 1 min"]:::exact --> r2["build state"]:::summary --> r3(["answer"]):::estimate
    end
  end

  subgraph SI["Sliding, ingestion time"]
    direction LR
    subgraph SII["Ingestion time"]
      s1["update 6 active<br/>windows per sample"]:::summary
    end
    subgraph SIQ["Query time, every 10 s"]
      s2(["answer from the<br/>completed window"]):::estimate
    end
    s1 --> s2
  end

  subgraph SQ["Sliding, query time"]
    direction LR
    subgraph SQQ["Query time, every 10 s"]
      t1["last 10 s"]:::exact --> t2["update 6 kept<br/>active windows"]:::summary --> t3(["answer from the<br/>completed window"]):::estimate
    end
  end

  subgraph TI["Tumbling, ingestion time"]
    direction LR
    subgraph TII["Ingestion time"]
      u1["build 10-s window<br/>keep last 6"]:::summary
    end
    subgraph TIQ["Query time, every 10 s"]
      u2["merge 6"]:::exact --> u3(["answer"]):::estimate
    end
    u1 --> u2
  end

  subgraph TQ["Tumbling, query time"]
    direction LR
    subgraph TQQ["Query time, every 10 s"]
      v1["last 10 s"]:::exact --> v2["build newest<br/>10-s window"]:::summary --> v3["merge with<br/>5 kept"]:::exact --> v4(["answer"]):::estimate
    end
  end

  subgraph TR["Tumbling, rebuilt"]
    direction LR
    subgraph TRQ["Query time, every 10 s"]
      w1["last 1 min"]:::exact --> w2["build 6<br/>10-s windows"]:::summary --> w3["merge 6"]:::exact --> w4(["answer"]):::estimate
    end
  end

  in --> r1
  in --> s1
  in --> t1
  in --> u1
  in --> v1
  in --> w1
  classDef data fill:#f1f3f4,stroke:#5f6368,color:#000;
  classDef exact fill:#fff,stroke:#5f6368,color:#000;
  classDef summary fill:#e8f0fe,stroke:#1a73e8,stroke-width:2px,color:#000;
  classDef estimate fill:#e6f4ea,stroke:#188038,color:#000;
```

Across the three window forms, each query has 1 + 2 + 3 = 6 physical options,
so each Q2 option gives 6 × 6 = 36 combinations. The shared-input variant only
changes the plan when both queries read raw samples at query time, which 4 of
the 6 options do (all except the two ingestion-time ones). That adds
4 × 4 = 16 shared-input plans, for 52 plans per Q2 option and
3 × 52 = 156 physical candidates.

**Stage 3: 1 plan.** Selection first rejects invalid candidates. The
deployment's accuracy model checks the summary candidates against ε = 0.01,
δ = 0.001, including the approximate heap merge of Count-Min with tumbling
windows. Q2's 100 ms latency bound is left for later (selection does not
check latency yet). Among the rest, selection picks the cheapest plan for the
whole workload. Typical winners:

* **Hydra for Q2, with both queries on tumbling windows at ingestion time**,
  when there are many small jobs: each sample updates one window, and each
  refresh merges 6 small summaries.
* **Count-Min + heap for Q2 on a sliding window at ingestion time**, with Q1
  on tumbling windows, when there are a few large jobs: the heaps do not merge
  cleanly, so updating 6 active windows per sample is worth it.
* **Query-time variants** of either, when ingestion-time work is expensive.
* **Raw with a shared input** for both queries, when storage is expensive and
  raw data is available at query time.

The other candidates, such as tumbling windows rebuilt at every refresh, stay
in the candidate set because they are valid, and selection rules them out on
cost.

### Example 2: One summary for several computations — the summary-capability rule in Pass 2

**Query workload.** A network-monitoring dashboard computes three statistics of
source IPs over the last minute.

```sql
-- Q1: Distinct(src_ip)
SELECT COUNT(DISTINCT src_ip)
FROM flows
WHERE ts >= now() - INTERVAL '1 minute';

-- Q2: Entropy(src_ip)
SELECT -SUM(p * LN(p))
FROM (
  SELECT COUNT(*) * 1.0 / SUM(COUNT(*)) OVER () AS p
  FROM flows
  WHERE ts >= now() - INTERVAL '1 minute'
  GROUP BY src_ip
);

-- Q3: L2(src_ip)
SELECT SQRT(SUM(c * c))
FROM (
  SELECT src_ip, COUNT(*) AS c
  FROM flows
  WHERE ts >= now() - INTERVAL '1 minute'
  GROUP BY src_ip
);
```

The SQL frontend lowers each `WHERE ts >= now() - INTERVAL '1 minute'` to a
1-min range `TimeRange` over the `flows` scan, the node PromQL's `[1m]` lowers
to, so the window-composition rule and ingestion-time builds apply to SQL as
to PromQL. The SQL frontend recognizes Q2 as `Entropy` and Q3 as `L2` when Q3 casts its
counts to DOUBLE (`CAST(c AS DOUBLE) * CAST(c AS DOUBLE)`): the Int64 `c * c`
above can overflow, so only the Float64 product is recognized.

| Query | Computation | Repeats | `lookback` | `as_of` | Accuracy requirement |
|---|---|---|---|---|---|
| Q1 | `Distinct(src_ip)` | every 10 s | 1 m | evaluation time | ε = 0.02, δ = 0.01 |
| Q2 | `Entropy(src_ip)` | every 10 s | 1 m | evaluation time | ε = 0.05, δ = 0.01 |
| Q3 | `L2(src_ip)` | every 10 s | 1 m | evaluation time | ε = 0.01, δ = 0.01 |

The data workload differs from the shared one in two fields:

| `DataWorkload` field | Value |
|---|---|
| `sources["flows"].series_count` | 10,000,000 distinct source IPs (groups of rows) |
| `sources["flows"].sample_interval` | not needed for SQL |

**Pass 1.** Rewrite rules recognize the three computations, and each gets its
per-computation candidates from the Pass 1 table: exact, a specialized summary, or
UnivMon. Combined, that is 3 × 3 × 3 = 27 workload candidates.

**Pass 2.** All three computations have the same summary input data (`src_ip`
from `flows`, no other filter) and the same 1-min window. UnivMon supports all three
estimates, so the summary-capability rule adds a shared candidate: **one
UnivMon build node feeding three estimation nodes**. It must be sized for the strictest
requirement, ε = 0.01. The independent candidates are kept as well. Pass 2
also adds candidates where only two of the three share a UnivMon and the third
keeps any of its own 3 options (3 pairs × 3 = 9), so stage 1 outputs
27 + 1 + 9 = 37 candidates. The figure shows the all-three case. The
window-composition rule would also add sliding-window and 10-s tumbling-window
variants, exactly as in Example 1; they are left out here to keep the focus on
the summary-capability rule.

```mermaid
flowchart LR
  in[("flows.src_ip<br/>last 1m")]:::data

  subgraph P0["Stage 0 · LogicalDAGs"]
    direction TB
    q1["Distinct(src_ip)"]:::exact
    q2["Entropy(src_ip)"]:::exact
    q3["L2(src_ip)"]:::exact
  end

  subgraph P1["Stage 1, Pass 1 · candidates per computation"]
    direction TB
    subgraph D["Distinct"]
      direction LR
      d0["exact distinct"]:::exact
      d1["distinct summary"]:::summary
      d2["UnivMon"]:::summary
    end
    subgraph E["Entropy"]
      direction LR
      e0["exact entropy"]:::exact
      e1["entropy summary"]:::summary
      e2["UnivMon"]:::summary
    end
    subgraph L["L2"]
      direction LR
      l0["exact L2"]:::exact
      l1["norm summary"]:::summary
      l2["UnivMon"]:::summary
    end
  end

  subgraph P2["Stage 1, Pass 2 · summary-capability rule adds a shared candidate"]
    direction LR
    u["one UnivMon<br/>sized for ε = 0.01"]:::summary
    u --> rd(["distinct count"]):::estimate
    u --> re(["entropy"]):::estimate
    u --> rl(["L2 norm"]):::estimate
  end

  in --> P0
  q1 --> D
  q2 --> E
  q3 --> L
  d2 -. "same summary input data<br/>and window" .-> u
  e2 -.-> u
  l2 -.-> u

  OUT[["CandidateLogicalASAPDAGs:<br/>27 Pass 1 candidates + 10 shared candidates"]]
  P1 --> OUT
  P2 --> OUT
  classDef data fill:#f1f3f4,stroke:#5f6368,color:#000;
  classDef exact fill:#fff,stroke:#5f6368,color:#000;
  classDef summary fill:#e8f0fe,stroke:#1a73e8,stroke-width:2px,color:#000;
  classDef estimate fill:#e6f4ea,stroke:#188038,color:#000;
```

The three UnivMon options from Pass 1 (dashed arrows) are merged by Pass 2 into
one shared UnivMon. The independent candidates are kept, so stage 1 outputs
both kinds.

**Stage 2.** The same options as in Example 1 apply: a summary without a
window summary is rebuilt from raw samples at every refresh, while a
sliding-window or tumbling-window UnivMon can be kept from ingestion time or
from query time (and tumbling windows can also be rebuilt). Because the
dashboard repeats over arriving data, ingestion-time window summaries are
usually cheapest. UnivMon merges exactly, so tumbling windows suit it.

**Stage 3.** Selection compares one UnivMon sized for ε = 0.01 against three
separate summaries, each sized for its own requirement. The shared candidate
usually wins because each flow record updates one summary instead of three.

### Example 3: Aggregation over windows — the window-composition rule in Pass 2

This example has two workload patterns that both lead to a shared window
summary.

<a id="example-3-pattern-a"></a>
**Pattern A: a batch of sub-interval queries over historical data.** An analyst
submits a batch of p99 latency reports over different historical intervals,
all executed together at time T.

| Workload field | Value (all five queries) |
|---|---|
| Entry type | `query_batch`, run once (`invocations: 1`) at T |
| `predictability` | `ad_hoc` |
| Accuracy requirement | ε = 0.005, δ = 0.01 |

| Query | `lookback` | `as_of` |
|---|---|---|
| `quantile_over_time(0.99, latency_ms[5y])` | 5 y | T |
| `quantile_over_time(0.99, latency_ms[1y])` | 1 y | T |
| `quantile_over_time(0.99, latency_ms[1y] offset 1y)` | 1 y | T − 1 y |
| `quantile_over_time(0.99, latency_ms[1y] offset 2y)` | 1 y | T − 2 y |
| `quantile_over_time(0.99, latency_ms[3y] offset 2y)` | 3 y | T − 2 y |

The data workload is the shared one, except `arrival` is `Mixed`: five years
of data at rest, plus data still arriving.

* **Pass 1.** Each `quantile_over_time` gets an exact candidate and a KLL over
  its own interval: five independent KLL candidates over overlapping data.
* **Pass 2.** Every interval is a sub-interval of [T − 5 y, T], and KLL is
  mergeable. The window-composition rule adds a shared candidate: **one
  Exponential Histogram over [T − 5 y, T], with a KLL per EH bucket**, with one
  merge and estimation node per query that merges the EH buckets covering
  its interval. The independent candidates are kept.

Yearly tumbling windows would also work here, since every interval is a whole
number of years; the Exponential Histogram is shown because it also handles
intervals that are not. Counted at the workload level, Pass 1 gives each query
2 options (exact or KLL), so 2⁵ = 32 candidates, and Pass 2 adds one candidate
for every way of grouping two or more queries onto shared window summaries.
That quickly reaches hundreds of candidates, which is why candidate sets may be
enumerated lazily.

The five query intervals overlap, and all lie inside the last five years:

```mermaid
gantt
  title Pattern A · query intervals (T = batch execution time)
  dateFormat YYYY
  axisFormat %Y
  section Queries
  q1 · [5y]            :q1, 2021, 2026
  q2 · [1y]            :q2, 2025, 2026
  q3 · [1y] offset 1y  :q3, 2024, 2025
  q4 · [1y] offset 2y  :q4, 2023, 2024
  q5 · [3y] offset 2y  :q5, 2021, 2024
```

The shared candidate replaces five KLL sketches with one Exponential Histogram
and a merge and estimation node per query:

```mermaid
flowchart LR
  in[("latency_ms<br/>T − 5y to T")]:::data --> eh["Exponential Histogram<br/>KLL per EH bucket"]:::summary
  eh --> m1["merge EH buckets<br/>T−5y … T"]:::exact --> o1(["q1 p99"]):::estimate
  eh --> m2["merge EH buckets<br/>T−1y … T"]:::exact --> o2(["q2 p99"]):::estimate
  eh --> m3["merge EH buckets<br/>T−2y … T−1y"]:::exact --> o3(["q3 p99"]):::estimate
  eh --> m4["merge EH buckets<br/>T−3y … T−2y"]:::exact --> o4(["q4 p99"]):::estimate
  eh --> m5["merge EH buckets<br/>T−5y … T−2y"]:::exact --> o5(["q5 p99"]):::estimate
  classDef data fill:#f1f3f4,stroke:#5f6368,color:#000;
  classDef exact fill:#fff,stroke:#5f6368,color:#000;
  classDef summary fill:#e8f0fe,stroke:#1a73e8,stroke-width:2px,color:#000;
  classDef estimate fill:#e6f4ea,stroke:#188038,color:#000;
```

<a id="example-3-pattern-b"></a>
**Pattern B: one repeating query with overlapping windows.** A real-time p99 panel
over the last 5 min, refreshed every minute.

| Query | Repeats | `lookback` | `as_of` | Accuracy requirement | Latency requirement |
|---|---|---|---|---|---|
| `quantile_over_time(0.99, latency_ms[5m])` | every 1 min | 5 m | evaluation time | ε = 0.01, δ = 0.01 | ≤ 200 ms |

* **Pass 1.** One KLL over 5 min for each evaluation.
* **Pass 2.** Consecutive evaluations overlap by 4 of their 5 minutes. The
  window-composition rule adds two shared candidates for each Pass 1 option:
  a **sliding window**, where each sample updates the 5 active 5-min windows,
  and **1-min tumbling windows**, where each evaluation merges the latest 5.
  With exact and KLL from Pass 1, each in 3 window forms (none, sliding,
  tumbling), stage 1 outputs 2 × 3 = 6 candidates.

With 1-min tumbling windows, each evaluation merges five of them, and
consecutive evaluations share four:

```mermaid
gantt
  title Pattern B · 1-min tumbling KLL windows and 5-min evaluations
  dateFormat HH:mm
  axisFormat %H:%M
  section 1-min tumbling windows
  window 1 :p1, 00:00, 1m
  window 2 :p2, 00:01, 1m
  window 3 :p3, 00:02, 1m
  window 4 :p4, 00:03, 1m
  window 5 :p5, 00:04, 1m
  window 6 :p6, 00:05, 1m
  window 7 :p7, 00:06, 1m
  section Evaluations
  eval at 00:05 (windows 1–5) :e1, 00:00, 5m
  eval at 00:06 (windows 2–6) :e2, 00:01, 5m
  eval at 00:07 (windows 3–7) :e3, 00:02, 5m
```

Example 4 shows how stage 2 decides whether to store these window summaries.

### Example 4: Materialization of window summaries in physical planning

Stage 2 takes the shared window summaries from Example 3 and decides whether to
materialize them. That choice is driven by the workload's `recurrence`,
`predictability` and `data_workload.arrival`. This example shows only the
physical candidates of the shared logical candidate; every other logical
candidate from Example 3 gets its own physical candidates the same way.

**Pattern A (sub-interval batch).**

| Candidate | Materialized | When the Exponential Histogram is built |
|---|---|---|
| A1 | The Exponential Histogram, at query time | At query time, when the batch runs at T; read by all five queries, then discarded |
| A2 | The Exponential Histogram, at ingestion time | At ingestion time, with each new sample; old data backfilled once |
| A3 | Nothing | At query time, once per query: each of the five queries rebuilds it for itself and discards it |

```mermaid
flowchart LR
  subgraph A1["A1 · materialized at query time"]
    direction LR
    subgraph A1Q["Query time, once at T"]
      s3[("5 years of<br/>stored samples")]:::data --> h3["build Exponential<br/>Histogram once"]:::summary
      h3 --> r3(["q1 … q5<br/>estimates"]):::estimate
    end
  end
  subgraph A2["A2 · materialized at ingestion time"]
    direction LR
    subgraph A2I["Ingestion time, continuously"]
      s4[("each new sample<br/>+ one-time backfill")]:::data --> h4["maintain Exponential<br/>Histogram"]:::summary
    end
    subgraph A2Q["Query time, at T"]
      r4(["q1 … q5<br/>estimates"]):::estimate
    end
    h4 --> r4
  end
  subgraph A3["A3 · not materialized"]
    direction LR
    subgraph A3Q["Query time, once per query at T"]
      s6[("5 years of<br/>stored samples")]:::data --> h6["build Exponential<br/>Histogram, ×5"]:::summary --> r6(["one estimate<br/>per rebuild"]):::estimate
    end
  end
  classDef data fill:#f1f3f4,stroke:#5f6368,color:#000;
  classDef exact fill:#fff,stroke:#5f6368,color:#000;
  classDef summary fill:#e8f0fe,stroke:#1a73e8,stroke-width:2px,color:#000;
  classDef estimate fill:#e6f4ea,stroke:#188038,color:#000;
```

Which candidate wins depends on the workload:

* **As given** (`invocations: 1`, `ad_hoc`): selection picks A1. A2 would
  maintain the histogram for years only to serve one batch, and A3 builds it
  five times instead of once.
* **Repeated monthly and `Predictable { known_at }`:** A2 can win, because its
  maintenance cost is shared by many batches.
* **Data `"at_rest"`:** A2 is not generated, because there is no ingestion to
  maintain the histogram.

**Pattern B (overlapping windows, repeating).**

| Candidate | Materialized | At ingestion time | At query time |
|---|---|---|---|
| B1 | 1-min tumbling KLLs, kept 5 min | Build one tumbling KLL per minute | Merge the latest 5, read p99 |
| B2 | Nothing | Nothing | Read 5 min of raw samples, rebuild all 5 tumbling KLLs, merge them, read p99 |
| B3 | 1-min tumbling KLLs, at query time, kept 5 min | Nothing | Build only the newest tumbling KLL from raw samples, merge it with the 4 kept ones, read p99 |

```mermaid
flowchart LR
  subgraph B1["B1 · tumbling KLLs materialized at ingestion time"]
    direction LR
    subgraph B1I["Ingestion time"]
      s1[("samples")]:::data --> p1["1-min tumbling KLL<br/>kept 5 min"]:::summary
    end
    subgraph B1Q["Query time, every 1 min"]
      g1["merge latest 5"]:::exact --> r1(["p99"]):::estimate
    end
    p1 --> g1
  end
  subgraph B2["B2 · not materialized"]
    direction LR
    subgraph B2Q["Query time, every 1 min"]
      s2[("5 min of<br/>raw samples")]:::data --> k2["rebuild 5<br/>tumbling KLLs"]:::summary --> m2b["merge 5"]:::exact --> r2(["p99"]):::estimate
    end
  end
  subgraph B3["B3 · tumbling KLLs materialized at query time"]
    direction LR
    subgraph B3Q["Query time, every 1 min"]
      s5[("last 1 min of<br/>raw samples")]:::data --> k5["build newest<br/>1-min tumbling KLL"]:::summary --> g5["merge with<br/>4 kept"]:::exact --> r5(["p99"]):::estimate
      kp["4 kept tumbling KLLs<br/>from earlier evaluations"]:::summary --> g5
    end
  end
  classDef data fill:#f1f3f4,stroke:#5f6368,color:#000;
  classDef exact fill:#fff,stroke:#5f6368,color:#000;
  classDef summary fill:#e8f0fe,stroke:#1a73e8,stroke-width:2px,color:#000;
  classDef estimate fill:#e6f4ea,stroke:#188038,color:#000;
```

This table covers the tumbling-window candidate. The query repeats every
minute and the data is continuously ingesting, so B1 builds each tumbling KLL
once and reuses it in five evaluations, while B2 rescans raw data every time.
B3 also builds each tumbling KLL once, but at query time, so it needs raw data
at query time and adds the newest build to each evaluation's latency.
Selection usually picks B1. B3 can win when ingestion-time work is expensive,
and B2 only when storage is expensive and raw data is available at query time.

The sliding-window candidate from Example 3 gets its own physical candidates
the same way: kept from ingestion time (each sample updates the 5 active
windows) or from query time (each evaluation inserts the last minute of raw
samples into the 5 kept windows). It does more ingestion work than B1 but
needs no merge, so it wins only for a summary that merges poorly.

**What this shows.** The same logical candidate (one shared Exponential
Histogram, or 1-min tumbling KLL windows) yields different physical plans depending
only on recurrence, predictability and data arrival. This is why window-summary
replacement happens in logical planning, while materialization is decided
separately in physical planning.

## Scenarios

Each scenario lists what a developer or user gives (Assumptions 1–4), what
ASAPPlanner then does automatically, and what does not change.

### Adding a new query to a workload

**Given:** one more workload entry: the query, its recurrence (repeating demand
or batch), predictability, time selection and accuracy and latency
requirements. No code changes.

**Automatic:** the language-specific frontend converts the query. Pass 1 of logical ASAP-aware optimization generates its
exact and summary candidates from the existing rules and capabilities. Pass 2 of logical ASAP-aware optimization
checks whether it can share a summary with the queries already in the workload.
Physical ASAP-aware optimization and plan selection re-plan the whole workload, so adding a query can
change the plan of other queries, for example when a summary becomes shared.

**Unchanged:** rules, summary families, models and every other workload entry.

### Supporting a new query construct

For a function, operator or aggregate a frontend does not support yet.

**Given:**

1. The language-specific frontend conversion to the common IR, or an explicit
   rejection.
2. If it is a new computation, its semantics in the IR (an `AggIntent`), and
   whether it is exact-only, mergeable, or approximable.
3. If it is approximable, the rewrite rules and the summary families that may
   answer it (Assumptions 1 and 2).
4. Its exact physical operator implementation.

**Automatic:** everything from Pass 1 of logical ASAP-aware optimization onward, as for any other query.

**Unchanged:** the stages, the selection rule and other queries' candidates.

### Adding a new summary family

For example, a new quantile sketch.

**Given** (Assumption 2):

1. The family and its parameters.
2. The computations it answers and the estimates it reads out.
3. Its sizing rule for an accuracy target and its error bound.
4. Whether its states can be merged, subtracted or deleted.
5. Which state fields identify it, so that equal states are shared in Pass 2 of logical ASAP-aware optimization.
6. Its physical kernel: build, merge and estimate.

**Automatic:** Pass 1 of logical ASAP-aware optimization offers the family wherever its declared computations
appear, sizes it per query and prunes it where it cannot meet the accuracy
target. Pass 2 of logical ASAP-aware optimization shares it across queries, sized for the strictest consumer.
Selection compares it with every other candidate using the deployment's models.

**Unchanged:** frontends, rewrite rules, the stages and existing queries.

### Adding a better cost or accuracy estimation

**Given:** a cost model or accuracy model supplied by the deployment, for
example one fitted to its own measurements.

**Automatic:** only plan selection changes. The candidate sets of the
language-specific frontends, logical ASAP-aware optimization and physical
ASAP-aware optimization stay the same, except where a model also changes sizing or admits a
summary that has no built-in guarantee. The model is used for every
query in the workload, and a shared summary is costed once.

**Unchanged:** frontends, rules, summary families and the deployment's
execution.

## Appendix: Windows and window summaries

The window-composition rule in [Pass 2](#pass-2-asap-aware-common-subexpression-elimination) distinguishes the window a query reads from the
window summary that answers it:

* A **window** is the time range one query evaluation reads, for example the
  last 5 min. Consecutive evaluations of a repeating query read overlapping
  windows. Most summaries cannot remove old data, so one summary cannot simply
  slide forward with the window.
* A **window summary** keeps summaries so that many windows can be answered.
  Three window summaries are considered for now:
  * **Sliding window:** summaries over windows of a fixed length L that start
    every s (the slide), so several windows are active at once. Each arriving
    sample is inserted into every active window that contains it, at the cost
    of more ingestion work and memory. A query window of length W is answered
    from completed windows:
    * **L = W:** each evaluation reads one completed window, with no merge.
      For a 5-min window evaluated every 1 min, L = 5 min and s = 1 min, so 5
      windows are active and each sample updates all 5. This works even for
      summaries that cannot be merged.
    * **L shorter than W:** the query window is covered by W / L
      non-overlapping completed windows, which are merged[^sliding-merge]. For
      example, a 10-min window evaluated every 1 min merges two 5-min windows
      with a 1-min slide. This needs a mergeable summary.

    L must divide W, and s must divide both L and the evaluation interval, so
    the windows a query needs have always just completed.
  * **Tumbling window:** back-to-back, non-overlapping windows of one fixed
    length, each with one summary; a sliding window whose slide equals its
    length. A longer query window is answered by
    merging the tumbling windows it covers. The tumbling length must divide
    both the query window length and the evaluation interval, so that every
    query window starts and ends on a tumbling boundary: a 5-min window
    evaluated every 1 min uses 1-min tumbling windows and merges exactly 5 of
    them. It needs a mergeable summary.
  * **Exponential Histogram (EH):** a sequence of EH buckets that covers a
    long history. A query window is answered by merging the EH buckets it
    covers. Few EH buckets cover a long history, at the cost that an old
    query-window boundary may fall inside an EH bucket and is then
    approximate.
    * An **EH bucket** is one non-overlapping time range of the history with
      one summary of the data in it. Unlike tumbling windows, EH buckets are
      not all the same length: they grow with age, so recent data sits in
      short EH buckets and older data in longer ones. Adjacent EH buckets are
      merged into a longer one as they age.

  TODO: evaluate other sliding-window frameworks for sketches as further
  window summaries, such as Smooth Histograms[^smooth-histograms],
  MicroscopeSketch[^microscope-sketch] and Sliding Sketches[^sliding-sketches].

[^smooth-histograms]: V. Braverman and R. Ostrovsky. [Smooth Histograms for Sliding Windows](https://web.cs.ucla.edu/~rafail/PUBLIC/82.pdf). FOCS 2007. An alternative to EH.
[^microscope-sketch]: Y. Wu et al. [MicroscopeSketch: Accurate Sliding Estimation Using Adaptive Zooming](https://yangtonghome.github.io/uploads/MicroscopeSketch_SIGKDD_23_final_paper.pdf). KDD 2023.
[^sliding-sketches]: X. Gou et al. [Sliding Sketches: A Framework using Time Zones for Data Stream Processing in Sliding Windows](https://dl.acm.org/doi/10.1145/3394486.3403144). KDD 2020.
[^sliding-merge]: A. Arasu and G. S. Manku. [Approximate Counts and Quantiles over Sliding Windows](https://dl.acm.org/doi/10.1145/1055558.1055598). PODS 2004.
