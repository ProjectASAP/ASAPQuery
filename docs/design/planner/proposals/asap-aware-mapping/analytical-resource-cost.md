# Analytical resource cost model

> Status: implemented model with explicit support limits. The
> [analytical estimator](../../../../../crates/core/planner/asap-cost/src/node/analytical.rs)
> is what Stage 3 measures resource usage with. The physical-plan adapter and
> the legacy `CostModel` described below have been removed; Stage 3's cost
> models 1–3 replace them.
> The whole-DAG path this document also describes has been deleted, since no
> stage read it: physical query lowering (`query_physical_lowering`),
> `EvidenceBackedPhysicalDAG`, `estimate_physical_dag` and its comparison and
> cache variants, `ComparisonScope`, `CacheProfile`, and the storage and
> handoff estimators. Stage 3 prices each node with `estimate_operator_with_terms` over
> the `OperatorStatistics` it derives for that node. The sections on those
> deleted parts record the design, not current code.
> Unsupported operators, arrival modes and missing evidence remain unavailable;
> proposed extensions are not implied by the implemented formulas.

## Purpose and boundaries

This document defines an analytical estimation method over evidenced physical
plans. These are separate concerns:

- the **physical input layer** names the physical operators and DAG edges being
  estimated and supplies catalog or observed statistics for them; and
- the **analytical estimation layer** applies algorithmic formulas to that
  evidence to estimate CPU work, peak memory, and source/disk I/O.

The physical-resource estimator itself is independent of the arrival mode.
One planner adapter lowered work into it before it was removed:
`PhysicalPlanCostModel` compared complete at-rest plans. Continuously-ingesting, `Mixed` and `Unknown`
comparisons are unavailable; costing summary maintenance over arriving data
belongs to Stage 2 materialization (ProjectASAP/ASAPPlanner#509). Evidence from one arrival mode must
not be reused for another.

The adapter replaces dimensionless plan-node counts with estimates
derived from operator complexity, cardinality, row width, and concrete summary
parameters. The estimates are predictions; they are not measurements reported
by a physical executor.

The model does not decide semantic legality. Ordinary summary guarantees are
composed before costing. Missing evidence produces
an unavailable estimate, never an assumed zero or a structural-cost fallback.

The implementation keeps five layers distinct:

- physical query lowering (`query_physical_lowering`), which recursively maps
  supported resolved `QueryExpr` operators to the physical representation;
- physical evidence (`operator_statistics`), which pairs every
  physical operator with the statistics required by its formula;
- analytical estimation (`analytical`), which composes any evidenced DAG
  whose operators have supported formulas;
- the deployment summary physical plan provider, which maps a selected `SummaryExpr` DAG to
  physical summary operators and snapshots their evidence; and
- the planner-ranking adapter, which compares the complete raw and replacement
  DAGs before making a candidate available to global selection.

Support in the estimator does not imply that a deployment has selected and
bound that physical algorithm. Unknown query lowering or summary binding makes
the entire alternative unavailable.
No layer may substitute a shape-specific shortcut or structural node count.

The source modules follow those responsibilities rather than treating
"analytical" and "streaming" as competing cost systems:

```text
query_physical_lowering.rs ──► EvidenceBackedPhysicalDAG
                                      │
operator_statistics.rs ───────────────┤ physical evidence contract
                                      ▼
analytical.rs ──────────────── operator formulas and CPU/memory/I/O composition
        │
        └──────────────► physical_plan_cost_model.rs
                          at-rest raw/rewrite/summary comparison adapter
```

Raw query plans and summary plans share `EvidenceBackedPhysicalDAG`; there is
no separate physical DAG or operator-statistics contract for summaries.

An estimate has physical dimensions:

```text
ResourceEstimate {
    cpu_ops,
    peak_memory_bytes,
    scan_bytes,
}
```

- `cpu_ops` is algorithmic work, not elapsed CPU time.
- `peak_memory_bytes` is simultaneously live retained and working state.
- `scan_bytes` is source/disk data read, not logical consumption of an
  already-materialized in-memory edge.

### Terms used by this document

The following terms are part of the model, rather than assumptions that a
reader must recover from the implementation:

| Term | Definition |
|---|---|
| Comparison horizon | One finite interval `[start, end)` over which every alternative is charged. |
| Evaluation | One invocation of the query during that interval. |
| `evaluation_count` | The finite number of evaluations in the comparison horizon, derived from query recurrence. |
| Physical node | One executable operator instance in the selected physical DAG. |
| Physical identity | The node ID used to recognize one shared physical operator reached through multiple DAG paths. |
| Local operator estimate | The CPU, transient memory, retained memory, and source reads caused by one execution of a node, excluding its children. |
| Execution multiplicity | Whether that local estimate is incurred once in the horizon or once for every query evaluation. |

Execution multiplicity has exactly two values:

| Value | Executions in one comparison horizon | Typical use |
|---|---:|---|
| `Once` | `1` | Bootstrap/build work whose result is retained for later reads. |
| `PerEvaluation` | cache-adjusted demand | Raw recomputation or query-side work repeated for cache misses. |

`Once` means once **within the comparison horizon**, not once for the lifetime
of a process or deployment. `PerEvaluation` means once per query invocation,
not once per input row, grouping key, DAG edge, or consumer. Per-row work is
already represented by the operator's local formula; active-window fan-out and
the number of physical summary instances are separate inputs.

Every evidence snapshot carries a named, versioned `CacheProfile`. The
`no-cache-v1` profile preserves the original formulas exactly. A modeled
profile splits demand into distinct parameterizations and repeated-identical
evaluations, and supplies working-set and capacity evidence independently for
the result cache and buffer/page cache. Working sets must be nonzero; zero
capacity explicitly disables that cache. Missing, non-finite, or inconsistent
evidence makes the estimate unavailable. At least one distinct evaluation is
required: the result cache is filled by evaluations in this horizon. Buffer
residency is a steady-state capacity/working-set model; it does not model
cold-start warming or access order.

`asap_cost::resources` is the single definition site for `CacheProfile`,
`CacheEvidence`, and `CacheCapacityEvidence` (implemented in `resources/cache.rs`).
These schemas describe cache assumptions, not additive CPU or byte consumption.
The mapping module re-exports the same types for existing import paths, while
`no_cache()` and `version()` remain shared metadata methods. Workload validation
and numeric estimation stay in mapping: callers use
`analytical::cache_hit_ratios(&profile, count, arrival)` instead of the former
inherent `profile.hit_ratios(...)` method. The exporter consumes the central type
directly. Tagged JSON, required capacities, and optional invalidation are unchanged.

Uncovered buffer bytes are subtracted before converting to floating point, so
near-full residency cannot erase a nonzero miss. With an integral number of
executions, buffer-adjusted scan bytes use exact integer arithmetic and round
up only after scaling; large byte counts do not lose precision above `2^53`.
The physical-ranking entry point also rejects blank calibration versions,
keeping every admitted comparison bound to a named coefficient generation.

Define `R = min(1, result_capacity / result_working_set)` and
`B = min(1, buffer_capacity / buffer_working_set)`. For at-rest data the
result invalidation ratio is zero. Continuously ingesting data must declare an
invalidation ratio `I` in `[0, 1]`; mixed or unknown arrival fails closed.

```text
result_hit_ratio = R * (1 - I)
cpu_executions   = distinct + repeated_identical * (1 - result_hit_ratio)
scan_executions  = cpu_executions * (1 - B)
```

Thus a result-cache hit elides both CPU and scans, while a buffer-cache hit
elides only storage bytes, including scans used to build a summary. `Once`
nodes remain one CPU execution: retained summary
state is already in memory and is not charged a per-evaluation storage read.
Raw and candidate plans must use the same cache profile. Its version is
exported in `CostAnnotation.cache_profile` alongside formula and evidence
versions.

For physical node `n`, define:

```text
cpu_executions(n)  = 1                    if n.execution = Once
                   = cache-adjusted CPU demand otherwise
scan_executions(n) = 1 - B                if n.execution = Once
                   = cache-adjusted scan demand otherwise

total_cpu_ops  = sum(local_cpu_ops(n) * cpu_executions(n))
total_scan     = sum(local_scan_bytes(n) * scan_executions(n))
```

Memory is not multiplied by `executions(n)`. `peak_memory_bytes` is the maximum
simultaneously live memory found by the DAG schedule. Transient state from
sequential evaluations can be reused, while state declared as retained remains
live across later reads.

Average memory, which cost model 1 prices per byte per second, does follow
executions: retained state counts for every second it is kept, and transient
state counts for the time it is held. State recomputed for each consumer
counts its bytes times each reading query's latency times that query's
evaluations per second; state built once per evaluation and shared counts its
bytes times its longest reader's latency, once per evaluation. Memory a query
holds only while it runs is
therefore charged, in proportion to how long and how often it runs.

Execution and retention are independent declarations, with two necessary
consistency rules. A `PerEvaluation` node cannot retain state across the
horizon. A `PerEvaluation` parent may consume a `Once` child only when that
child retains the produced state; otherwise later evaluations would read a
build result that no longer exists. Missing or contradictory declarations make
the candidate unavailable.

For example, suppose a fixed source snapshot is queried 12 times in the
horizon. Let one source scan cost `C_scan` CPU operations and `B` source bytes,
one raw aggregate cost `C_agg`, a retained-summary build cost `C_build`, and one
summary read cost `C_read`:

```text
raw plan:
  Scan       PerEvaluation
  Aggregate  PerEvaluation
  cpu_ops   = 12 * (C_scan + C_agg)
  scan_bytes = 12 * B

retained-summary plan:
  Scan          Once
  SummaryBuild  Once            // produces retained state
  SummaryRead   PerEvaluation
  cpu_ops   = C_scan + C_build + 12 * C_read
  scan_bytes = B
```

The comparison does not assume that the retained-summary plan is cheaper. It
only shows where repetition is charged; concrete operator formulas, summary
parameters, memory, and calibration determine the winner.

## Canonical workload and evidence sources

The cost model does not define a second workload schema. It consumes the
normalized workload, lowered query IR, and declared statistics:

| Cost concept | Canonical source |
|---|---|
| Source row cardinality | `DataWorkload.sources[source].series_count`, and `rows_held` for data at rest or a scan with no window. No default: a missing fact fails planning, naming the source and the fact. |
| Groups of a `by (...)` grouping or partition | The smallest fact-based bound: the product of `DataWorkload.sources[source].distinct_values_per_label` over its keys (all declared), or over one source whose keys are one row's unchanged labels (no join, binary operator or relabeling below), the smallest product of its declared label and `distinct_values_per_label_set` counts covering the keys, the declared `series_count` (series, or groups of rows for a SQL table) of the sources it reads, and the rows it reads per evaluation (at ingestion time, the arriving rows of the window it maintains; a grouping with no window is an error). No count is assumed for an undeclared key. |
| Arrival and update rate | `DataWorkload.arrival` and its `rows_per_second`. |
| Query demand | `QueryWorkloadEntry.recurrence`, normalized over an explicit horizon. |
| Event-time range | The query text (its range and offset). |
| Accuracy and latency requirements | `QueryWorkloadEntry.requirements`. |
| Operator shape, grouping keys, and constants such as Top-K limit and offset | Lowered query and selected physical plan. |

`DataWorkload` does define whether input is streaming: its `arrival` field is
`AtRest`, `Ingesting`, `Mixed`, or `Unknown`, and the arriving variants
carry the arrival rate as `rows_per_second`. These facts describe
how source data arrives. They do not choose materialization or a window framework:
`Incremental` describes how a selected summary state is updated, while
tumbling, sliding, and exponential histogram describe how that state is
organized over time.

Every data-workload fact is declared. The planner has no clock, so the
caller drops facts that no longer hold before planning; an undeclared fact
remains unknown. Costing follows the same rule as accuracy checking.

The current workload schema does not yet contain every physical statistic.
The missing facts have explicit ownership:

| Physical statistic | Ownership |
|---|---|
| Source byte size and average row width | Fresh data/catalog evidence. |
| Distinct count for a grouping-key tuple | Per-key-set catalog or observed evidence. |
| Encoded key width | Schema/catalog evidence. |
| Filter selectivity and node output cardinality | Operator-statistics provider. |
| Join-side and join-output cardinality | Join-key/operator statistics. |
| Memory budget, spill I/O, cache behavior, and network bytes | Deployment/execution-profile evidence. |

`OperatorStatistics` contains the resolved statistics for one physical
operator. It is estimator evidence, not another planner workload object. The
lowering provider owns resolving it from the canonical workload, catalog, and
operator-statistics sources. Missing required evidence makes the entire plan
unavailable.

### Operator vocabulary and source of truth

The complete logical-to-physical boundary is specified in
[Physical plan integration](../../architecture/physical-plan-integration.md). This section
summarizes the part required by the resource estimator.

`PhysicalOperator` is the source of truth for the cost model's operator
vocabulary. `OperatorStatistics` is paired one-to-one with that enum: each
supported physical algorithm has one evidence shape containing exactly the
facts its formula consumes. Exhaustive matches enforce that a newly added
physical operator must define its arity, statistics variant, validation, and
resource formula.

Neither logical IR is the statistics schema:

```text
pre-ASAP QueryExpr  ─┐
                     ├─ physical lowering ─> PhysicalDAGNode/PhysicalOperator
post-ASAP SummaryExpr┘                              │
                                                    v
                                           OperatorStatistics
                                                    │
                                                    v
                                            ResourceEstimate
```

The pre-ASAP IR describes exact query semantics. The post-ASAP IR describes
logical summary semantics, selected summary families, and summary operations.
Neither identifies every physical algorithm, buffer, build side, or execution
layout. For example, one logical `SummaryAgg` may lower to a CMS build, an
exact accumulator build, or another supported summary implementation; a
logical `SummaryEstimate` lowers to the corresponding physical readout. Those
physical nodes need different formulas and evidence even though they originate
from the same logical variant.

The operator list in this version covers the physical query operators declared
by `PhysicalOperator`. It is not a claim that every `SummaryExpr` variant has
already been physically lowered. Summary build, join, merge, subtract, delete,
and readout become costable only after their lowering introduces explicit
physical operators and matching statistics variants. Until then, a candidate
containing such an unlowered operation is unavailable rather than partially
costed.

## Workload horizon

Every alternative must cover the same source data and query horizon. The
`DataArrival::AtRest` physical-DAG comparison is build-once, read-many:

```text
retained-summary builds = 1
query reads             = evaluation_count
updates after build     = 0
```

`evaluation_count` is derived from `QueryRecurrence` over a finite horizon.
It is not an independent workload axis. A repeated rate without a horizon
cannot produce a finite total cost.

An at-rest estimate must not be reused for `unknown`, `mixed`, or
`ingesting` data. Callers fail closed instead of pretending that
incremental updates are a one-time snapshot build.

The at-rest summary alternative scans the selected source snapshot once and
retains state. Its raw alternative recomputes from that snapshot for every
query read.

### Comparable source and workload scope

A lower numerical cost is meaningful only when the two plans answer the same
request over the same physical data. `ComparisonScope` therefore reuses the
canonical workload and query terms rather than defining parallel strings:

| Scope field | Authoritative type and meaning |
|---|---|
| Arrival mode | `DataArrival`; this model accepts only `AtRest`. |
| Planning instant and finite horizon | `TimestampMs` and `DurationMs`. |
| Invocation schedule | `QueryRecurrence`; the evaluation count is derived, not copied. |
| Logical sources | the existing query-IR `Source`, one per scan. |
| Source selection | canonical bound `Predicate` values for ordinary scans and symbolic `InfoMatcher` values for info-metric scans. |
| Physical source contents | provider-owned `source_snapshot_id` per source. |

The snapshot identifier is the only new scope concept. It is necessary because
`Source` names a metric or table but neither the query IR nor workload schema
identifies a catalog version, object generation, or storage snapshot. Reusing a
query timestamp would be incorrect: query event time and storage version are
independent facts.

`ComparisonScope::from_workload` copies arrival, recurrence, and time selection
from `DataWorkload` and `QueryWorkloadEntry`; the catalog/lowering boundary adds
the source, snapshot identifier, and canonical source selection. Raw and candidate
scopes must match exactly in every field before their estimates are compared.
Unknown subsumption such as "this wider retained summary covers the requested
interval" is not guessed here; it requires a separate semantic coverage proof.
An empty source set is valid only for a fully source-free logical DAG such as
`time()`, a number literal, or `vector(1)`. After lowering, the reachable Scan
coverage set must equal the scope source set: a Scan query with an empty scope,
or a source-free query with a non-empty scope, fails closed. Empty snapshot
identifiers, invalid recurrence, or a zero horizon also fail closed.

Every reachable physical `Scan` carries one exact `ScanSelection` copied from
this scope. That coverage includes the existing `Source`, its provider-owned
snapshot ID, and canonical ordinary predicates or info-metric matchers. A scan with no coverage, or coverage
not present in `ComparisonScope.sources`, makes the plan unavailable. Other
operators cannot declare scan selection. This prevents a DAG over source B
from being estimated under source A's comparison scope.

## General DAG costing

Costing operates on the physical DAG, not on a list of logical operators.
An `OperatorStatisticsProvider` resolves one `OperatorStatistics` value for
each reachable physical node:

```text
EdgeStatistics { rows, bytes }

OperatorStatistics =
    Scan {
        edges: UnaryEdgeStatistics,
        source_read_bytes,
    }
  | Filter { edges: UnaryEdgeStatistics }
  | Project { edges: UnaryEdgeStatistics }
  | HashAggregate {
        edges: UnaryEdgeStatistics,
        group_count,
        key_bytes,
        accumulator_bytes_per_group,
    }
  | InMemoryComparisonSort {
        edges: UnaryEdgeStatistics,
        input_partitioning: PartitionStatistics,
    }
  | TopK { edges: UnaryEdgeStatistics }
  | HashJoin { edges: BinaryEdgeStatistics }
  | HashDeduplicate {
        edges: UnaryEdgeStatistics,
        distinct_key_count,
        key_bytes,
    }
  | Concat { inputs, output }
  | InMemoryAnalyticWindow {
        edges: UnaryEdgeStatistics,
        input_partitioning: PartitionStatistics,
    }
  | Limit { edges: UnaryEdgeStatistics }
  | PassThrough { edges: UnaryEdgeStatistics }
  | PromqlRange { edges, max_window_samples_per_series }
  | PromqlSubquery { edges, subquery_steps }
  | PromqlBinary { edges, matching_key_bytes }
  | PromqlRelabel { edges }
  | PromqlInfoEnrich { edges, matching_key_bytes }
  | PromqlSeriesSample { edges, group_count, key_bytes }
  | PromqlScalarToVector { edges }
  | PromqlVectorToScalar { edges }
  | PromqlScalarLeaf { output, promql_output }
  | PromqlPerSeries { edges, accumulator_bytes_per_series }
  | PromqlPresence { edges }
}
```

`UnaryEdgeStatistics` contains exactly one input and one output;
`BinaryEdgeStatistics` contains an ordered pair of inputs and one output.
`Concat` is the only variadic case. `EdgeStatistics` itself intentionally
remains operator-independent: an edge carries logical rows and bytes, and the
same edge is the output of one node and an input of every consumer. Making the
edge type depend on either endpoint would prevent direct consistency checks.

PromQL operators additionally attach a typed `PromqlEdgeStatistics` view to
the same physical edge:

```text
PromqlEdgeStatistics {
    series,
    evaluation_steps,
    value_kind: Scalar | Vector | RangeVector,
}
```

Rows/bytes still describe materialized logical data; PromQL metadata describes
its series and step shape. They are complementary, not alternative
cardinalities. Unary, binary, and variadic wrappers preserve the physical
arity, and parent input metadata must exactly match the corresponding child
output. Once a child carries PromQL metadata, a parent may not silently drop
it. Scalar leaves have zero inputs and emit exactly one scalar row per step.

The outer enum is operator-specific. A Filter cannot accidentally carry
group cardinality, a Top-K statistics record cannot carry a join build side,
and a non-scan record cannot carry source-read bytes. Serialized evidence is
internally tagged by operator and rejects unknown fields.

Physical configuration is not catalog evidence and therefore lives on
`PhysicalOperator`:

| Physical operator | Configuration owned by the plan |
|---|---|
| `Filter` | predicate operations per input row |
| `Project` | expression/copy operations per input row |
| `HashAggregate` | grouping-key and accumulator counts |
| `InMemoryComparisonSort` | ordering-key count and whether ordering is partitioned |
| `TopK` | output `limit`, `offset`, and ordering-key count; heap capacity is `limit + offset` |
| `Limit` | output `limit` and `offset` |
| `HashJoin` | left or right build side and equality-key count |
| `HashDeduplicate` | deduplication-key count |
| `InMemoryAnalyticWindow` | partition/order-key counts and window-function work per row |
| `PromqlRange` | selector range duration |
| `PromqlSubquery` | range and optional explicit resolution |
| `PromqlBinary` | operation class, operand modes, match cardinality, and vector/vector hash-build side |
| `PromqlRelabel` | expression work per sample |
| `PromqlInfoEnrich` | info-selector matcher work per info row |
| `PromqlSeriesSample` | `limitk`/`limit_ratio` choice and grouping-key count |
| `PromqlPerSeries` | primitive update work and accumulator count |
| `PromqlPresence` | absence versus per-series-presence mode and test work per input row |

This distinction removes the former flat optional `k` field. A Top-K bound is
part of the chosen algorithm, while input/output cardinality and width are
observed or estimated facts about that operator in this workload.

The provider owns provenance, freshness, and derivation. The estimator resolves
each reachable node once, so one estimate cannot mix values across a live
catalog refresh. A scan has one external source input; every other input is in
the same order as `PhysicalDAGNode.children`. Every parent input must equal the
corresponding child's output in both rows and bytes. Missing node evidence,
invalid arity, inconsistent edge dimensions, or a parent/child conflict makes
the entire DAG unavailable. `{ rows: 0, bytes: 0 }` is a valid empty logical
edge, including after a filter, join, limit, or aggregate; non-empty edges need
positive logical bytes so width-dependent formulas do not invent a row width.
A parent therefore cannot silently substitute the original source cardinality
for an intermediate edge.

The statistics inputs and `PhysicalDAGNode.children` therefore have
different arity only for a source leaf:

| Operator shape | Statistics inputs | DAG children |
|---|---:|---:|
| `Scan` | 1 external source edge | 0 |
| Unary operator | 1 | 1 |
| `HashJoin` | 2 | 2 |
| `Concat` | one per input | one per input |

The implementation matches every `PhysicalOperator` variant explicitly. A new
operator cannot silently inherit unary arity; its statistics-input and
DAG-child counts must both be defined.

`EdgeStatistics.bytes` is decoded logical data carried on an edge.
`Scan.source_read_bytes` is physical storage I/O and is charged only by
`Scan`.
Compression, column pruning, or encoded storage can therefore make these
values different; neither is inferred from the other. Other statistics
variants have no source-read field, so charging source I/O at a non-scan node
is not representable. A non-empty Scan must report positive source-read bytes;
zero cannot stand in for missing I/O evidence.

Hash-aggregate validation distinguishes logical grouping from the workload's
observed number of groups. An ungrouped aggregate has
`grouping_key_count = 0`, `key_bytes = 0`, and `group_count = 1`, including on
empty input because SQL scalar aggregation still emits one row. A grouped
aggregate has at least one grouping key and positive encoded key width, but it
may report `group_count = 0` when its input is empty. In both cases output rows
must equal `group_count`.

### Composition rules

For a selected DAG:

1. Traverse in topological order.
2. Estimate each distinct physical node once.
3. Add CPU operations across nodes and across executions in the horizon.
4. Add source/disk reads only at nodes that actually read source or spilled
   data; an in-memory edge contributes zero source reads.
5. Count a shared node once even when several parents consume it.
6. Compute peak memory from liveness. During one node's execution, all live
   child outputs, the operator's local workspace, and its new output buffer
   coexist. Do not add disjoint transient buffers merely because both appear
   somewhere in the DAG.
7. Retained summaries remain live across reads. Streaming buffers may be
   released after their last consumer.

`estimate_physical_dag` implements these rules for `PhysicalDAGNode` values,
one `ComparisonScope`, and an `OperatorStatisticsProvider`. It is a
single-plan diagnostic API. Code that ranks a raw and candidate plan must use
`estimate_physical_dag_comparison`, which validates exact scope equality before
estimating either plan and returns both dimensional estimates together.
Node IDs are physical identities: duplicate IDs, missing children, and cycles
are rejected. A child-before-parent schedule maintains remaining-consumer
counts, releases transient output after its last consumer, and keeps retained
state live. Consequently a shared scan is charged once per execution and a
fan-out's memory includes the outputs that really coexist.

Each estimate independently requires the semantic set of scan selections on
its reachable Scan nodes to equal `ComparisonScope.sources`. Multiple physical
Scans may repeat one coverage, but no scope source may be omitted and no Scan
may add another coverage. This invariant is enforced by the estimator itself,
including for callers that construct a physical DAG without the query lowerer.

Logical edge `bytes` feeds parent cardinality estimates; it is not an
allocation. Each physical node separately supplies `output_buffer_bytes` for
its live batch/edge buffer and `retained_bytes` for state that survives the
operator. A streaming scan therefore retains a batch, not the complete source.

Every node declares `ExecutionMultiplicity::Once` or `PerEvaluation`.
Build/maintenance nodes can therefore be charged once while query-side nodes
are multiplied by the horizon's evaluation count; retention does not silently
imply either execution frequency.

The parent/child compatibility rules are:

| Parent | Child | Validity |
|---|---|---|
| `Once` | `Once` | valid |
| `Once` | `PerEvaluation` | invalid; a build-once result cannot depend on repeated executions |
| `PerEvaluation` | `PerEvaluation` | valid |
| `PerEvaluation` | `Once` | valid only when the child exposes retained state |

For a linear pipeline, peak memory is normally the maximum live pipeline
state, not the sum of every node's memory. At a fan-out, join, merge, or nested
summary boundary, multiple child states may coexist and must be combined.

A rewrite candidate is costed from the rewritten physical DAG. It does not
inherit the target's old node costs. A replacement candidate includes any
newly embedded child summaries, while an independently shared child is
deduplicated by physical identity.

### Query-DAG lowering and statistics contract

`lower_query_physical_dag` recursively lowers a resolved `Rc<QueryExpr>` and
returns an `EvidenceBackedPhysicalDAG` containing both its nodes and root ID.
It consumes the existing query and physical-operator enums; it does not
introduce a parallel logical operator vocabulary. For every occurrence, the lowerer sends a
`PhysicalNodeRequest` containing the logical node, selected existing
`PhysicalOperator`, occurrence and synthetic-role metadata, already-lowered
child physical IDs, and any scan selection to a
`PhysicalNodeEvidenceProvider`. The provider atomically returns its own stable
`physical_id`, the authoritative `OperatorStatistics`, and explicit
`output_buffer_bytes`; logical edge bytes are never substituted for an
allocation. Missing evidence makes the entire query unavailable. The returned
`EvidenceBackedPhysicalDAG` snapshots this evidence so costing does not re-read a live
catalog after lowering.

Each lowered Scan is bound to exactly one `ScanSelection` in the comparison
scope by the existing source and canonical predicate values. The bound value
therefore also supplies the provider-owned snapshot ID. Zero matches fail as
outside scope; multiple matching coverages fail as ambiguous rather than
choosing an arbitrary snapshot. When a predicate-bearing logical Scan expands
to Scan → Filter, the synthetic Scan has its own physical ID, statistics, and
buffer evidence and carries that exact coverage; the Filter has separate
evidence and no scan selection.
`ComparisonScope.sources` is an order-independent set of semantic coverages;
duplicates are invalid. After lowering, every reachable physical Scan must use
a member of that set and every member must be used by at least one Scan.
Multiple independent physical Scans may use the same coverage, while a
provider-declared shared Scan uses it once, so those physical alternatives can
still be compared under the same semantic scope.

The lowering validates every physical edge before costing:

- `(rows = 0, bytes = 0)` is a valid empty edge, while positive rows still
  require byte-width evidence and zero rows cannot carry non-zero bytes;
- a unary operator's `input_rows` and `input_bytes` equal its child's output;
- a Scan's external logical input edge equals its output edge, including the
  synthetic raw Scan created for a predicate-bearing logical Scan;
- a hash join's left and right inputs equal the corresponding child outputs;
- Concat and `UNION ALL` input/output totals equal the checked sum of all
  child outputs; and
- row-preserving, reducing, and bounded operators obey their cardinality
  invariants.

The supported mappings are:

| Existing `QueryExpr` shape | Physical DAG |
|---|---|
| Scan without predicates | Scan |
| Scan with pushed predicates | Scan → Filter |
| Filter | Filter |
| Project | Project |
| Reducing Count/Sum/Min/Max/Avg/StdDev/Variance/Group/CountValues without HAVING | HashAggregate |
| Dedup | HashDeduplicate |
| Equi-Join | HashJoin whose build side is selected from child output evidence |
| Concat or `UNION ALL` | Concat |
| Sort with at least one ordering key | in-memory Sort |
| global non-empty-key Sort followed by Limit | heap TopK, with `k = offset + n` from the query IR |
| partitioned Sort followed by Limit | Sort → Limit |
| RowNumber/Rank/DenseRank SQLWindowFunc with non-empty order_by | InMemoryAnalyticWindow |
| identity TimeShift only | PassThrough |
| range selector `[duration]` | PromqlRange |
| PromQL subquery `[range:resolution]` | PromqlSubquery |
| PromQL scalar/vector or vector/vector binary expression | PromqlBinary |
| `label_replace`/`label_join` | PromqlRelabel |
| `info(...)` | info-series Scan → PromqlInfoEnrich |
| `limitk`/`limit_ratio` | PromqlSeriesSample |
| `vector(scalar)` / `scalar(vector)` | PromqlScalarToVector / PromqlVectorToScalar |
| scalar literal, `time()`, or `pi()` | PromqlScalarLeaf |
| supported fixed-state per-series range reduction | PromqlPerSeries |
| absence/presence reduction | PromqlPresence |

HAVING, cross-series PromQL aggregation, and ordered/distribution-dependent
per-series intents such as exact quantile, cardinality, and Top-K aggregate
intents remain unavailable until they have an explicit physical algorithm.
Hash-join lowering
also uses the bound left and right output schemas to prove that every equality
compares one column from each side; same-side or out-of-range `ColumnId`s fail
closed.

An `Rc<QueryExpr>` address is not physical identity. Every logical occurrence
is independent unless the provider returns the same non-empty `physical_id`.
Repeated IDs deduplicate only when operator, children, coverage, statistics,
and buffer evidence are identical; conflicting reuse fails closed. This
generic lowering creates raw-query operators with
`ExecutionMultiplicity::PerEvaluation` and zero retained state. Buffer sizes
are always provider-owned physical evidence.

The DAG itself implements `OperatorStatisticsProvider` over its evidence
snapshot. That boundary verifies that each map key equals the evidence's
embedded physical identity and that every node's buffer equals the provider
snapshot before returning statistics, preventing the public node and evidence
views from silently drifting apart.

Cross/non-equi joins, `INTERSECT`, `EXCEPT`, distinct `UNION`, and unlisted
PromQL algorithms stay unavailable. They are not treated as free pass-through
work. In particular, generic `HashAggregate` cannot masquerade as a PromQL
cross-series aggregation: such a candidate needs a physical operator whose
per-step series grouping and memory semantics are explicit.

## Physical operator formulas

Operator estimates are local: child CPU and I/O are excluded and composed by
the DAG rules above.

| Physical operator | CPU operations | Local memory | Source/disk reads |
|---|---:|---:|---:|
| Scan | `input_rows` | one decoded input row/batch | `source_read_bytes` |
| Filter | `input_rows × predicate_operations_per_row` | one output row/batch | `0` |
| Project | `input_rows × expression_operations_per_row` | one output row/batch | `0` |
| Scalar pass-through | `input_rows` | one output row/batch | `0` |
| Hash aggregate | `input_rows × (grouping_key_count + accumulator_count)` | `groups × (key_bytes + accumulator_bytes_per_group + hash metadata)` | `0` |
| Hash deduplicate | `input_rows × key_count` | `distinct_key_count × (key_bytes + hash metadata)` | `0` |
| In-memory comparison sort | `sum(n_i × ceil(log2(n_i)) × ordering_key_count)` | largest partition bytes | `0` |
| Heap Top-K | `rows × ceil(log2(max(min(limit + offset, rows), 2))) × ordering_key_count` | `min(limit + offset, rows) × row_bytes` | `0` |
| Hash join | `(left_rows + right_rows) × equality_key_count + output_rows` | selected build-side logical bytes plus 16 bytes of hash metadata per build row | `0` beyond children |
| Concat | `output_rows` | one output row/batch | `0` |
| In-memory analytic window | per-partition ordering work plus per-row function work | largest partition bytes | `0` |
| Limit | `min(input_rows, limit + offset)` | one output row/batch | `0` |
| PromQL range | `input_rows` | `input_series × max_window_samples_per_series × sample_bytes` | `0` |
| PromQL subquery | `input_rows + output_rows` | materialized inner-step input bytes | `0` |
| PromQL vector binary | `left_rows + right_rows + output_rows` | vector/vector match hash state, or one output row for scalar/vector | `0` |
| PromQL relabel | `input_rows × expression_operations_per_row` | one output row/batch | `0` |
| PromQL info enrichment | input/output visits plus matcher work | info-side series hash state | `0` |
| PromQL series sample | `input_rows + input_series` | selected-series key state | `0` |
| PromQL scalar/vector bridge | `input_rows + output_rows` | one output row/batch | `0` |
| PromQL scalar leaf | `evaluation_steps` | one scalar row | `0` |
| PromQL fixed-state per-series operation | `input_rows × operations_per_row` | `input_series × accumulator_bytes_per_series` | `0` |
| PromQL presence | `input_rows × operations_per_row + output_rows` | one output row/batch | `0` |

These formulas name physical implementations. The enum uses names such as
`InMemoryComparisonSort`, `HashDeduplicate`, and `InMemoryAnalyticWindow` so a
new algorithm cannot silently inherit a formula merely because it has the
same logical purpose. An external sort must add spill writes and reads; a
nested-loop join must not use the hash-join formula.
If the physical choice or its required statistics are unknown, the estimate
is unavailable.

In particular, hash aggregation requires the concrete accumulator width, and
hash join requires an explicit left/right build-side choice. The estimator
does not assume one 8-byte aggregate value or silently choose the smaller join
input.

## Summary operator formulas

Stage 2 materialization (ProjectASAP/ASAPPlanner#509) decides whether a summary is built at ingestion
or at query time, and Stage 3 prices that choice. The formulas below give
per-operation work and state size.

### Ranking complete physical implementations

A logical summary candidate can be bound to more than one complete physical
implementation. Physical evidence is alternative-specific: window fanout, retained state,
operation costs, and source reads must describe that implementation as a
whole. The planner does not mix individual nodes from different alternatives.

The ownership of planner-visible realization selection versus downstream
implementation and deployment is defined in
[ASAPPlanner planner-runtime contract](../../architecture/planner-runtime-contract.md).
This document defines only how complete alternatives are costed.

A retained summary bootstraps every active window, consumes arriving rows, and
serves later reads from state. For the simple build/update/readout shape:

```text
cpu_ops = bootstrap_rows × bootstrap_window_count × insert_ops(params)
        + arriving_rows × active_window_count × insert_ops(params)
        + evaluation_count × physical_summary_count × read_ops(params)

scan_bytes = source_read_bytes for the build
```

Merge, subtract, and delete add their own invocation counts;
they are never folded into the simple formula implicitly.

Concrete accuracy-sized parameters determine state and work. The table counts
each kernel's counter updates and reads; `asap-cost` charges a row, a merged
state and a read group the executor's measured time for that unit
(`node::operations_per_unit`, one operation per nanosecond at the default speed),
so a DDSketch or KLL row costs what the executor measured, not one operation:

| Summary | Update operations per row | Read operations | State bytes per physical instance |
|---|---:|---:|---:|
| CMS | `depth` | `depth` | `width × depth × 8` |
| CountSketch | `depth` | `depth` | `width × depth × 8` |
| CMSWithHeap | `depth + ceil(log2(heap_size))` | `depth + heap_size` | `width × depth × 8 + heap_size × 16` |
| CountSketchWithHeap | same form as CMSWithHeap | same form as CMSWithHeap | `width × depth × 8 + heap_size × 16` |
| KLL | `1 + ceil(log2(k))` | `ceil(log2(k))` | `k × 8` |
| HLL | `1` | `2^precision` | `2^precision` |
| KMV | `ceil(log2(k))` | `k` | `k × 8` |
| Theta | `ceil(log2(k))` | `k` | `k × 8` |

For a per-subpopulation layout,
`physical_summary_count = subpopulation_count`. A shared layout has the number
of physical structures described by that layout; the model must not infer it
from logical group count alone.

Summary merge, subtract, delete, and readout are separate physical operators.
Their CPU and memory use the concrete summary state size and number of input
states. A merge costs its family's operations per input state (per byte for
unmeasured sketches; for KLL also per byte of the input state and of the
merged state, which grows towards `k`), plus each output group's state and
row, and outputs one state per group: the input's groups, or for a rollup
(`group_by`) the groups of its keys, estimated like any `by (keys)` and at
most the input's groups. A merge that keeps its input's groups (no
`group_by`, or the input's own keys) and reads one state per group passes
each state through to its group unmerged and costs only each group's row. A
rollup merges its states even when its group estimate ties its input's. The
merged state is sized for the rows its group's input states fold
together: 360 stored KLL windows of 10 rows each merge into a state sized for
3,600 rows. A readout (estimate or finalize) costs each group's output row,
plus reading its state (a KLL's per byte after a merge, which leaves its
levels sorted; after updates, per unsorted item, at most `k`). A grouping (a
hash aggregate, a summary build or a tumbling-window chain) also costs per
group per batch of raw rows its input arrives in, the batch width of the
deployment's data store (`ResourceSpeed::raw_batch_width_ms`, 10 s assumed
when not declared): the executor visits each group's state once per batch,
so the same grouping costs more per row at a lower sample rate (a 10 s batch
holds 10 rows of a series at 1 Hz, 100 at 10 Hz). The batches are counted
from the time its input's raw rows span (a scan's lookback, narrowed by a
time range and kept by a filter, a sort, a limit or a dedup; a concat's
longest), not from its rows, so a filter that drops
rows between the scan and the grouping drops no batch; a query-time chain
sizes its windows the same way. At ingestion time a chain routes each
arriving row to its window's state, and at query time keeps each row of its
scan's lookback in its window's range at a time range's cost per row. A hash
aggregate pays per row for its first key, more for each further key (the
executor finds a group by the tuple of key values in a hash map), and per
measure. An exact distinct count interns each value in a table of every
distinct value read, so its cost per row grows with the distinct values its
column takes (declared in `distinct_values_per_label`, else every row's
differs). A KMV build compares each row's hash with the hashes its state
retains until the state holds `k` of them, so its cost per row depends on
`k`, its rows per state and the distinct values; a KMV merge inserts each
hash an input state retains the same way. A per-series state's row holds,
beside the state, its offset in the state column and a dictionary key per
label column (the series identity is one), the label text being kept once
per series per file and the window time once per window; a grouped state's
row holds its window's time and its group keys. A stored view's window has
two sizes: its decoded bytes, which memory holds, and its bytes in the
view's files (its states at a measured stored size per state's row, else
the decoded bytes), which its disk, disk writes and cold reads count; a
DDSketch state is sized for the values it is expected to hold, spread like
latencies, not for the most it could hold; a column's declared
`column_magnitudes` caps that spread and never raises it. Merging exact Min or
Max states costs about half a Sum's or Count's per state, and a
tumbling-window chain emits a fixed-size exact state for less than a sketch
state. A grouping that carries label
columns beside its keys (a per-series sum keeping `job` for a later
`sum by (job)`) costs per row and carried label. A plan
using one of these operations is unavailable until the corresponding formula
and required evidence are present.

Summary construction uses physical-input realization rules before it emits a
`SummaryAgg`. The default rule consumes the logical aggregate's immediate
child and its declared input value. A composite implementation instead states
which logical sub-DAG it consumes, which physical child replaces that sub-DAG,
and which key or value enters the summary. The generic `SummaryAgg` constructor
only materializes this resolved binding; it does not recognize query shapes or
name concrete algorithms. If a composite rule recognizes a shape but cannot
represent its complete physical input, that candidate is unavailable rather
than falling through to the default rule.

The currently registered composite rule is the count-ranked heavy-hitter
realization described in the worked patterns below. The same boundary admits
future AVG decomposition, window-summary composition, or other multi-operator
primitives without adding special cases to the generic constructor.

Summary build, merge, subtract, delete, and readout require their own physical
operators and resolved statistics. Until an operation has such a formula, a
complete candidate containing it is unavailable; costing only its modeled
children would undercount the plan.

`estimate_physical_dag` is independent of query shape. A caller supplies the
complete physical DAG and per-node evidence. Filters, projections, joins,
windows, nested aggregates, Top-K, and shared sub-DAGs therefore use the same
estimation path. The generic query lowerer recursively maps the supported raw
query operators into that representation.

`PhysicalPlanCostModel` was the final-selection adapter (now removed). For every
candidate it obtained one canonical `ComparisonScope`, recursively lowers the
actual raw target, and then lowers a logical rewrite or requests the fully
bound physical DAG for a `SummaryExpr` candidate. The deployment implements
`PlannerPhysicalPlanProvider`: query-node evidence is consumed atomically by
the generic query lowerer, while summary binding returns a complete
`EvidenceBackedPhysicalDAG`, including embedded raw work, build/read operators, retained
state, execution multiplicity, and scan selection. The adapter calls
`estimate_physical_dag_comparison`; it never calls `DefaultCostModel` or a
structural-node-count fallback for final cost.

A candidate is exposed to global selection only when both complete DAGs are
valid and its calibrated cost is strictly below the raw baseline. Missing or
stale evidence, an unknown physical algorithm, invalid edges, incomplete
scan selection, or a candidate that is not cheaper yields `None`. When no
candidate remains, `chosen = None` preserves the raw pre-ASAP target.

Logical CSE share/recompute rewrites are not complete physical alternatives:
they do not encode retained shared state or independent execution
multiplicity. The analytical adapter therefore does not assign them an
optimistic complete-plan cost. They continue through the existing CSE policy
until a physical plan provider can return explicit DAGs for both arms. Within every
bound physical DAG, stable provider-owned physical IDs deduplicate shared
scans, builds, and retained states; logical `Rc` identity is never substituted
for physical identity.

DDSketch is unavailable because occupied bins depend on value range and
distribution. The model does not invent a bin count. Algorithm/parameter
mismatches and arithmetic overflow also fail closed.

### Downstream physical-planning boundary

This cost model consumes resource evidence for a physical implementation, but
ASAPPlanner does not own or select that implementation. Component ownership,
including the distinction between a window primitive and its concrete runtime
implementation, is defined in
[ASAPPlanner planner-runtime contract](../../architecture/planner-runtime-contract.md).

## Accuracy evidence remains separate from cost

Cost evidence cannot replace accuracy evidence. Examples include:

- approximate Top-K requires a lower bound for the kth selected item, an
  upper bound for excluded items, and their union-bounded failure probability;
- distribution-sensitive sizing or error propagation needs distribution
  evidence, which `DataWorkload` does not carry;
- a shared sketch layout requires a proven composition bound.

Window candidates therefore contain both physical-resource evidence and a
registered accuracy composition. Exact tumbling or sliding coverage contributes
no additional error. For exponential histogram, the currently registered
PromSketch cases are:

```text
EH + KLL, most-recent window:
    normalized rank error <= 2 * epsilon_EH + epsilon_KLL

EH + KLL, arbitrary sub-window:
    query-relative normalized rank error
      <= 2 * epsilon_EH * suffix_rows / query_rows + epsilon_KLL

EH Universal/GSum, most-recent window:
    relative error <= epsilon

EH Universal/GSum, arbitrary sub-window:
    query-relative error <= epsilon * suffix_rows / query_rows
```

Here `suffix_rows` is the cardinality from the query's left endpoint through
the maintained window's right endpoint, and `query_rows` is the requested
sub-window cardinality. Both must be positive and `suffix_rows >= query_rows`.
The failure probability is carried separately in `AccuracyGuarantee`. The EH+KLL
rule is accepted only for a KLL summary; the current Universal/GSum rule is
accepted only for exact `Count` or `Sum` accumulator states. An EH assignment
with an exact marker, a mismatched family, invalid parameters, or an unregistered
composition is unavailable. These rules follow
[Approximation-First Timeseries Query At Scale](https://www.vldb.org/pvldb/vol18/p2348-zhu.pdf).

The planner first rejects candidates without the necessary guarantee. Only
the surviving candidates reach cost ranking.

## Calibration

Resource dimensions become one scalar objective through a versioned
deployment calibration:

```text
cost = cpu_ops × cost_per_cpu_op
     + scan_bytes × cost_per_scan_byte
     + peak_memory_bytes × cost_per_retained_byte
```

Coefficients must be finite and non-negative, with at least one positive.
`CostUnits` is not implicitly money, latency, or cost per second. Coefficients
may be fitted from measurements or encode a deployment resource policy. The
calibration version is exported so results from different policies are not
treated as directly comparable.

Changing calibration may change the selected plan. A memory-constrained
deployment and an I/O-constrained deployment need not choose the same legal
candidate.

## Candidate selection and provenance

The intended end-to-end selection pipeline is:

1. enumerates semantically valid alternatives;
2. checks end-to-end accuracy;
3. derives fresh workload and operator statistics;
4. sizes physical summary parameters;
5. estimates the complete candidate DAG;
6. applies calibration and ranks candidates by ascending cost.

The query lowerer and physical estimator cover the supported raw-query shapes
listed above. `PhysicalPlanCostModel`, now removed, executed this pipeline for every
candidate supplied to `CandidateLogicalASAPDAGs::global_selection`. Logical rewrites are
lowered recursively. Summary candidates participate only after the deployment
has bound their complete `SummaryExpr` DAG; there is no optimistic generic
summary fallback. Choosing between a maintained summary and raw recomputation
belongs to Stage 2 materialization (ProjectASAP/ASAPPlanner#509).

Before applying the following arithmetic, callers validate exact equality of
the raw and selected alternative's `ComparisonScope`, and use the same
calibration:

```text
benefit       = baseline_cost - selected_cost
benefit_ratio = benefit / baseline_cost
```

An export of a cost decision includes resource totals, calibration
coefficients, evidence/model versions, the baseline reference, validated
comparison scope, and per-node statistics provenance. These facts reproduce
why two estimates were considered comparable.

## Worked patterns

The following are examples of the general DAG rules, not special definitions
of the model.

### Exact grouped aggregation

For an 8-byte aggregate value and 16 bytes of hash metadata:

```text
entry_bytes = group_key_bytes + 8 + 16
memory          = group_count × entry_bytes
scan CPU/read   = input_rows
aggregate CPU   = input_rows
```

Every raw evaluation rebuilds this state and rereads the source.

An exact quantile does not use that formula. Its current in-memory baseline
charges the source scan plus `input_rows × ceil(log2(input_rows))` sort work
per evaluation and retains `input_bytes` as a conservative value-buffer upper
bound. Exact cardinality is unavailable until distinct-count evidence for the
measured value exists; `group_count` describes GROUP BY tuples and must not be
substituted for it.

### Count-ranked Top-K

The logical form `TopK(Count GROUP BY key)` can be implemented by one global
CMSWithHeap keyed directly by the grouping column:

```text
Scan -> CMSWithHeap(key) -> TopK readout
```

It is not one CMS per key. With `width = 272`, `depth = 5`, and
`heap_size = 10`, state is:

```text
272 × 5 × 8 + 10 × 16 = 11,040 bytes
```

This fusion is one instance of costing the selected physical DAG rather than
costing each logical aggregate independently.

### Shared sub-DAG

If two queries consume the same retained summary, build CPU, source scan, and
retained state are counted once. Each readout contributes its own read CPU.
If the planner chooses independent recomputation instead, both executions are
counted.

### Join and sort

A hash-join alternative needs both input cardinalities, output cardinality,
row widths, and build-side choice. A downstream in-memory sort consumes the
join output statistics. If the sort exceeds memory and no spill model is
available, that candidate is unavailable rather than costed as in-memory.

## Unsupported and future dimensions

Disk/object request counts and network and materialization handoff bytes are
not estimated. Their estimators (a storage profile and a physical handoff
profile) were deleted because no planning stage supplied or read them.

An estimate is unavailable when required evidence, a physical formula, or a
finite horizon is missing. Structural node counts are never substituted.

The current scalar includes CPU, retained memory, and source/disk reads. A
complete deployment model may additionally require:

- source and spill writes;
- latency and contention at network boundaries;
- parallelism and contention;
- allocator fragmentation;
- wall-clock critical-path latency;
- energy or monetary cost.

Those dimensions should extend the resource vector and calibration. They
must not be silently represented as zero. Consumers render unavailable costs
as `Not estimated`.

## Benchmark validation

Experiments used to calibrate or validate these formulas must either disable
result and buffer caches, or vary query parameters so the workload represents
distinct queries that a retained summary can serve but a result cache cannot.
Repeatedly timing one identical query measures cache behavior rather than the
relative physical-plan cost. Benchmark reports must record which cache profile
was used.
