# Physical Planning, Summary Maintenance, and Deployment

## 1. Architecture

A Post-ASAP computation is progressively realized through four layers:

```mermaid
flowchart LR
    L["Logical Post-ASAP DAG<br/><b>What computation?</b>"]
    M["Materialization<br/><b>How is state maintained?</b>"]
    P["Physical DAG(s)<br/><b>How is it executed?</b>"]
    D["Deployment<br/><b>How is it instantiated?</b>"]

    L -->|"Stage 2<br/>Materialization (#509)"| M
    M -->|"Physical Plan<br/>Compiler"| P
    P -->|"Deployment<br/>interface"| D
```

| Layer | Defines |
| --- | --- |
| **Logical Post-ASAP DAG** | Computation semantics |
| **Materialization** | Build, retention, reuse, and window strategy |
| **Physical DAG(s)** | Supported physical candidates, executable operators and typed input boundaries |
| **Deployment** | Selected candidate, concrete data/state bindings and operational lifecycle |

ASAPPlanner owns the first three layers and the shared physical operator
implementation library. Deployment runtimes own deployment compilation and
operation. Materialization is a planning contract
associated with the logical DAG, not a separate computation IR.

> **Status:** Stage 2 (physical ASAP-aware optimization) decides, per summary
> build, whether it is not materialized, materialized at ingestion time, or
> materialized at query time (shared within one evaluation, or kept across
> evaluations), and Stage 3 selects among the results. Sections 2 and 3
> describe the intended contract, which is wider than what Stage 2 offers
> today.

The Logical Post-ASAP DAG is preceded by the Pre-ASAP DAG, the
language-independent query semantics before summary selection. Both are
logical `OperatorNode` DAGs. `compile_physical_asap_dag` exports the selected
DAG as a `PhysicalASAPDAG`, which is the Physical Plan Compiler's input. Its per-node execution phase (ingestion or query time) is
decided by a `PhysicalPropertiesAssignment`, as the layer contract below states.

### Layer contract

1. **Logical Post-ASAP** (`CandidateLogicalASAPDAGs`) decides what to compute: summary
   families, readouts and sharing. It does not decide placement; timing that a
   realization strategy writes while building a candidate is provisional.
2. **Materialization** (Stage 2, ProjectASAP/ASAPPlanner#509) chooses, for each sub-DAG whose
   output may be stored (a `SummaryAgg` or a `MaintainPopulation`), whether
   it is materialized and with which timing and `Lifetime` (`None`,
   `OneEvaluation(medium)` or `AcrossEvaluations(medium)`), and records it in
   a `PhysicalPropertiesAssignment`. `apply_physical_properties` writes every
   node's `ExecutionTiming` and `Lifetime`: a state materialized at ingestion time and
   all of its inputs run at ingestion time; readouts, other consumers, and the
   other states run at query time. The default assignment materializes nothing; `PlanOutput::physical_asap_dag` applies it
   only to nodes the optimization pass left untimed (a pass's own timing, such
   as Stage 3's ingestion-time tumbling windows, is kept).
3. **Physical compile** (executor) reads the plan's materialized views: each
   view's refresh is one compiled DAG (the precompute DAG) and the query run
   another, joined by the views. It does not see raw ingestion, tumbling windows,
   storage or stored-state readout.
4. **The deployment runtime** executes the compiled DAGs, serving raw data and stored views
   through its `DataStore`. A query-time summary requires the deployment to
   serve the state's raw input to the query run.

### Candidate generation and deployment selection

Planner exposes the supported, semantically legal **physical plan candidates**.
It does not discard a computation family or materialization placement merely
because a deployment-independent cost estimate prefers another candidate.
Logical candidates are an internal search stage, not the deployment handoff.

```text
Query semantics + accuracy and freshness requirements
                    ↓ Planner
Supported Physical DAG candidates + typed inputs/outputs + requirements
                    ↓ runtime
Feasibility + runtime statistics + resource limits + ERP
                    ↓ runtime deployment
Selected plan: view refresh DAGs + query DAGs + MaterializedViews
```

Planner owns operators, dependencies, sharing, and each candidate's
materialization frontier. The runtime rejects candidates it cannot realize and
costs feasible candidates over a comparable workload and time horizon. It runs
the selected candidate; it does not lower the logical computation again, exchange
operators, or move an operator across the selected frontier. A missing quote is
not a zero-cost implementation. ERP evidence cannot authorize an illegal rewrite.

The candidate inventory must identify its supported search scope and budget.
If a configured exhaustive enumeration exceeds its budget, planning fails
explicitly instead of selecting from an undisclosed partial inventory. Reports
separate unsupported compilation, deployment infeasibility, missing evidence,
and a feasible candidate that loses on cost. Absence is not a cost comparison.

For `sum by(job)(rate(m[1m]))`, Rate remains per series before grouped Sum.
`CandidateLogicalASAPDAGs` offers one such candidate, with a per-series counter state and a grouped
Sum state. Its physical properties assignment places it: an ingestion-time Sum state
finalizes the counter as Rate and builds Sum within a bounded precompute run; a query-time Sum
over an ingestion-time counter state leaves the Rate readout and Sum in the query DAG. Storing a
value requires its exact evaluation window, revision, readiness and serving
cadence to match the query contract.

For instant-vector TopK, CMS/CountSketch with a candidate heap requires explicit
series identity and a supported latest-value input protocol. Appending historical
sample values does not preserve instant-vector semantics. Replacement, rank
decrease, expiry, grouping and the required approximation guarantee must be
validated before admitting that physical candidate.

Planner's candidate space decides what to compute, not placement. For an
instant-vector PromQL TopK, Planner resolves rows that carry the complete series
identity and lists the current-series heap realizations per root with the other
candidates, unranked. Precompute or query-time placement of Rate and grouped Sum
is not a separate Planner candidate: the physical properties assignment sets
each node's timing, and the physical compiler reads it.

This is the target ownership contract. A runtime path that still reconstructs
operators from logical candidates has not completed this integration.

### Input semantics and summary semantics

`source`, `filter`, `grouping` and `window` describe input-data semantics but not
a complete summary computation: the same four fields can summarize different
value expressions or produce different states. The semantic information a summary
depends on, and where the IR records each part (field type, producing operator,
or coverage), is specified in
[Schema and physical data for ASAP primitives](proposals/asap-primitive-schema.md#4-proposed-node-field-design).

The canonical selected computation is authoritative. Those categories describe
what must be preserved, not a new flat IR or a second expression language.
Operator-defined behavior should be referenced through its canonical contract,
not independently configured in deployment metadata. Unsupported or unresolved
semantics cannot be treated as compatible.

Logical planning defines the semantics; physical compilation realizes them as
operators and input slots. Deployment serves, through its `DataStore`, raw
data and stored states that satisfy those requirements. A stored summary definition records or
references the relevant semantics for compatibility checks. Matching a definition
alone does not establish actual window coverage, revision compatibility or
readiness; those require runtime checks. Physical location, encoding, scheduling
and retention are separate execution/deployment contracts.

Persisted semantic identity, its wire format and any tenant or dataset binding
belong to the deployment. Planner provides the typed `PhysicalASAPDAG` that a
deployment canonicalizes; it does not define a stored-definition format.

### Running example

Suppose p50 and p99 are requested over the same latency samples in a five-minute window,
and one Planner candidate uses KLL with `k=200`. Assume query windows align with one-minute
tumbling-window boundaries and that the selected parameters satisfy the required guarantees.
Operator names below are illustrative; the example defines the design, not a
claim that the entire deployment integration is implemented.

The data source identifies where samples come from. Filters, grouping and the
window determine which samples enter each summary. Here `tumbling_window_duration: 1m`
means each stored tumbling window covers one minute; the query range is five minutes.
Neither duration specifies how often maintenance runs or how long state is kept.

The example evolves through the architecture as follows:

```text
1. Logical Post-ASAP DAG

raw latency
     ↓
KLLBuild(k=200)
     ↓
KLLMerge
   ┌─┴─────┐
   ↓       ↓
  p50     p99

          │
          │ Stage 2 Materialization (#509)
          ▼

2. Materialization

KLLBuild(k=200)
  strategy = continuously maintain
  window   = 1-minute tumbling windows
  reuse    = p50 + p99
  query    = merge tumbling windows covering requested aligned 5 minutes

          │
          │ Physical Plan Compiler
          ▼

3. Physical DAGs

Precompute DAG (the tumbling window view's refresh):
RawDataSlot<latency> → TimeRange(1m)
        ↓
NativeKllBuild(k=200)
        ↓
KllStateOutput

Query DAG:
MaterializedViewSlot<KllState>[5 tumbling windows]
        ↓
NativeKllMerge(k=200)
      ┌─┴────────┐
      ↓          ↓
 NativeP50   NativeP99

          │
          │ Deployment interface
          ▼

4. Deployment

Precompute:
OTLP latency source
        ↓
run KLL build over each complete 1-minute input tumbling window
        ↓
store as latency-kll-1m/<window>

Query:
read_materialized_view resolves five latency-kll-1m states
        ↓
execute query Physical DAG
        ↓
return p50 / p99
```

Each stage adds a different class of decision while preserving the preceding
contracts. Here, continuous maintenance means recurring production of tumbling-window state;
the bounded build DAG does not itself implement an unbounded streaming window.

## 2. Logical Post-ASAP DAG → Materialization

The **Logical Post-ASAP DAG** defines computation semantics:

```text
Scan(latency)
     ↓
KLLBuild(k=200)
     ↓
KLLMerge
   ┌─┴────────────┐
   ↓              ↓
Quantile(.5)  Quantile(.99)
```

It establishes that KLL with `k=200` is used and that the merge is shared by the
two readouts. It does not determine when KLL states are built or retained.

**Stage 2 Materialization (ProjectASAP/ASAPPlanner#509)** will choose when states are built and how
long they are retained, using workload demand, window/freshness requirements
and supported physical implementations. The runtime selects by
feasibility and cost after physical compilation. Retained state includes
maintained populations (for example, the current series of
`topk by(job)(1, m)`), which keep the latest sample per series at ingestion and
leave only the readout at query time.

For the running example, assume it selects:

```text
producer: KLLBuild(k=200)

strategy:
    continuously maintain

window realization:
    1-minute tumbling windows

query requirement:
    combine tumbling windows covering the requested aligned 5-minute range

reuse:
    one merged state serves p50 and p99
```

This is the running example's **Materialization**.

It specifies how the selected logical summary should be maintained,
but not its concrete operator implementation or storage location.

Physical feasibility may feed back into selection. For example, if the required
tumbling-window-based maintenance cannot be implemented, this materialization cannot be
selected. One-minute tumbling windows alone also cannot cover an arbitrarily phased query
window; that requires supported boundary handling or a different candidate.

## 3. Materialization → Physical DAG

Operator names in the diagrams of this section and §4 (`NativeKllBuild`,
`NativeDDSketchBuild`, `NativeKllMerge`, `NativeP50`, `NativeQuantile`,
`KllStateOutput`) are illustrative. The executor implements them as
`SummaryAgg` (a KLL or DDSketch build),
`SummaryMerge` and `SummaryEvaluation` (a quantile readout).

The **Physical Plan Compiler** consumes both computation semantics and maintenance
requirements:

```text
Timed Post-ASAP DAG (PhysicalASAPDAG)
+ Materialization
+ physical capabilities
        ↓
Physical Plan Compiler
        ↓
Physical DAG(s)
```

For the running example, materialization creates two execution boundaries.

These two halves are the precompute DAG (a materialized view's refresh) and
the query DAG (which reads the view). *Maintenance* stays materialization's
word (section 2): it covers
how state is built, retained, reused and scheduled. A precompute DAG is the
physical object that maintenance compiles to, so reusing *maintenance* for it
collapses two layers: Stage 2 materialization (ProjectASAP/ASAPPlanner#509) owns maintenance, and
`asap_executor::physical_planner` owns the DAGs.

### Precompute Physical DAG

```text
RawDataSlot<latency>(
    read_raw_data(TimeSeries { latency })
)
        ↓
TimeRange(1m)
        ↓
NativeKllBuild(k=200)
        ↓
KllStateOutput(k=200)
```

This DAG refreshes one one-minute tumbling window of the materialized view. Its raw data
slot reads the samples matching the source, filters and group, and its
`TimeRange` keeps those within the tumbling window. The deployment supplies the samples
through its `DataStore` (§4).

### Query Physical DAG

```text
MaterializedViewSlot<KllState> × 5 (tumbling window i, i = 0..4)(
    k = 200,
    read_materialized_view(tumbling_window_i, (T - i·1m - 1m, T - i·1m])
)
        ↓
NativeKllMerge(k=200)
      ┌─┴──────────────────┐
      ↓                    ↓
NativeQuantile(.50)   NativeQuantile(.99)
```

The Physical Plan Compiler chooses `NativeKllBuild`, `NativeKllMerge`, and the
physical quantile implementations, validates state compatibility, and preserves
the shared merge. It also resolves expressions, schemas, ordered dependencies
and execution properties.

The resulting Physical DAGs know that compatible KLL states are required, but
do not know where those states are stored.

For example:

```text
MaterializedViewSlot<KllState>
```

is physical, while:

```text
s3://.../latency-kll/12:01
```

is deployment-specific. Placement and scheduling also remain outside the Physical
DAG. If the required behavior cannot be realized, physical compilation fails.

### Materialization decides the compiled DAGs

Materialization frontiers are Planner decisions. A materialized view's refresh
and the query run that reads it are separate compiled DAGs, connected by the
view. For `sum by(job)(rate(m[1m]))`, two materialization choices for the single
logical candidate give:

```text
Plan A (counter state at ingestion time, Sum at query time):
  refresh: counter samples → per-series counter state         (the view)
  query:   per-series counter states → Rate readout → grouped Sum → result

Plan B (Rate and Sum states at ingestion time):
  refresh: counter samples → per-series Rate → grouped Sum state (the view)
  query:   grouped Sum states → Sum readout → result
```

Both preserve reset-aware Rate before Sum. Summing raw counters before Rate is
not equivalent. Stages 2 and 3 choose between such plans; the executor never
moves an operator across a view.

Materialization decides timing; physical compilation reads it. A runtime
compiles each view's refresh with the view as the root and the views it reads
as materialized view slots, and the query run with the views it reaches from
the roots as materialized view slots
(`compile(dag, views, roots)` → `CompiledPhysicalDAG`). Lowering a node does
not depend on which views are slots. The executor cannot cut a DAG anywhere
else: inputs are read only at `Scan`s and at materialized views.

Every `Scan` leaf is a raw data slot, which the deployment's store reads at
run time (§4). A compile check (the one `plan_installable` runs) therefore compiles the
plan without a reader. That check compiles each materialized view's refresh
as well as the query run. A plan the executor cannot refresh a view of fails
the check, whether the view is refreshed at ingestion or on first read, so
`plan_installable` refuses it rather than returning it to install. SQL `now()` is the
query's evaluation time (`Scope::Query`); it has no value in an ingestion run.

A trailing window is a range `TimeRange(w)` over any `TimeShift`s (a tumbling
tumbling window adds them, offsets summing to `s`) over a `Scan`. At evaluation time
`T` it keeps the rows whose time lies in `(T - s - w, T - s]`, which is the
window a PromQL range selector reads and a SQL filter against `now()`. Each
`TimeShift` passes the rows through. The same operator serves a SQL table and
a time series. §4 describes the instant window and stale markers.

## 4. Physical DAG → Deployment

This section defines the interface between the Planner's output, the
executor, and a deployment runtime.

> **Status:** implemented on `main`. Known limit: Stage 3 costs raw data by
> each scan's window lookback. It does not add the readers' range-evaluation
> span. The plan file's raw retention does.

### Layers and ownership

| Layer | Holds | Owner | Analogue |
| --- | --- | --- | --- |
| **Planner** | `InstallablePlan`: the selected physical ASAP DAG (each node's materialization and, for a materialized view, its retention), the query texts and the free variables they read | ASAPPlanner (deployment-agnostic) | Flink's JobGraph |
| **Executor: operator library** | `PhysicalOperator` and the native operators | `asap-executor` | DataFusion's `ExecutionPlan` nodes |
| **Executor: compiled plan** | `compile(dag, views, roots)` → `CompiledPhysicalDAG` with raw data and materialized view slots | `asap-executor` | DataFusion's physical planner, which resolves tables while planning; ours leaves them as slots |
| **Executor: deployment interface** | `DataStore` (`read_raw_data`, `read_materialized_view`), `RawDataRequest`, `MaterializedViewRequest`, `instantiate` | `asap-executor` defines it; the deployment implements it | DataFusion's `TableProvider` and catalog |
| **Deployment** | raw-data storage, the summary store (what a stored state is, where it lives, readiness, revisions), run scheduling, retention, transport | a deployment runtime | catalog and runtime |

### The plan file

```rust
pub struct InstallablePlan {
    pub wire_version: u32,            // INSTALLABLE_PLAN_WIRE_VERSION; versions the whole file
    pub dag: PhysicalASAPDAG,         // materialized-view and query-time Scan nodes carry retention_ms
    pub query_texts: Vec<String>,     // query i is answered by dag.roots[i]
    pub evaluation_intervals_ms: Vec<Option<u64>>,     // query i is prepared at the multiples of it; None: no fixed interval
    pub free_variables: Vec<InstalledFreeVariable>,    // empty (omitted) for a workload without free variables
    pub metric_signs: Vec<MetricSign>,                 // the signs the accuracy guarantees rely on; checked at ingest
}
/// The one sign of a scanned metric's values, as the workload says it.
pub struct MetricSign {
    pub metric: String,
    pub sign: ValueSign,
    pub declared: bool,                       // false: the planner's default for a histogram's `_sum` and `_count`
}
/// A free variable the queries read: what it may hold, who binds it, and the
/// query-time nodes reading it (its `FreeVariableRelation` leaves). A runtime binds
/// its rows before each run of a reader, and refuses a binding outside
/// `domain` (more rows than `max_rows` would break the plan's accuracy
/// split). Validation checks that each reader, and every node above it,
/// runs at query time and is not kept across evaluations.
pub struct InstalledFreeVariable {
    pub id: FreeVariableId,
    pub domain: FreeVariableDomain,
    pub bound_by: FreeVariableSource,         // the asker, or an upstream query's result columns
    pub reader_node_ids: Vec<PhysicalASAPNodeId>,
}
impl InstallablePlan {
    /// Reads `wire_version` before the rest, so an older file is refused by version.
    pub fn from_json(text: &str) -> Result<Self, InstallablePlanError>;
    /// Every materialized view, in dependency order: its node, plan id, view
    /// state key, refresh mode (at ingestion, or on first read and kept),
    /// coverage, inputs and retention.
    pub fn materialized_views(&self) -> Result<Vec<MaterializedView>, InstallablePlanError>;
    /// The views refreshed at ingestion, by refresh group (one refresh window
    /// each), each group after the groups it reads.
    pub fn ingestion_refresh_groups(&self) -> Result<Vec<IngestionRefreshGroup>, InstallablePlanError>;
    /// Per raw-data `Source` read at query time: how far back raw data must be kept.
    pub fn raw_data_retention(&self) -> Result<Vec<RawDataRetention>, InstallablePlanError>;
}
pub struct RawDataRetention {
    pub source: Source,
    pub lookback_ms: Option<u64>,     // None = unbounded
}
pub struct IngestionRefreshGroup {
    pub refresh: IngestionRefresh,             // periodic, once, or unbounded
    pub views: Vec<MaterializedView>,          // in dependency order
}
pub enum IngestionRefresh {
    Periodic(RefreshWindow),          // one ingestion run per window
    Once(AbsoluteWindow),             // one ingestion run over this window, never refreshed again
    NoWindow,                         // unbounded, empty, or under different anchors: a group of its own
}
pub struct AbsoluteWindow {
    pub start_ms: i64,                // (start_ms, end_ms], ms since the Unix epoch
    pub end_ms: i64,
}
pub struct RefreshWindow {
    pub width_ms: u64,                // width of each window
    pub phase_ms: u64,                // where each window ends, modulo width_ms
}
impl PhysicalASAPDAG {
    /// The plan's content id: 128-bit FNV-1a, in hex, of the DAG's JSON.
    pub fn plan_id(&self) -> String;
}
pub struct MaterializedView {
    pub node_id: PhysicalASAPNodeId,          // the view's node
    pub inputs: MaterializedViewInputs,       // the views its refresh reads
    /* plan id, view state key, refresh, coverage, retention: read by the methods */
}
impl MaterializedView {
    pub fn plan_id(&self) -> &str;                    // with node_id: the view in one installed plan
    pub fn view_state_key(&self) -> &ViewStateKey;    // what its stored state is, in any plan
    pub fn coverage(&self) -> &ViewCoverage;          // definition_id and selection (logical)
    pub fn refresh(&self) -> MaterializedViewRefresh;
    pub fn retention(&self) -> ViewRetention;
}
pub enum ViewRetention {
    BackFromNewestEvaluationMs(u64),  // the node's retention_ms
    UntilPlanRemoved,                 // a view refreshed once
}
pub struct ViewStateKey {
    pub definition_id: String,                // what is computed (the memo group's coverage definition)
    pub state_format_version: u32,            // the format its state is written in (STATE_FORMAT_VERSION)
    pub window: Option<ViewWindow>,           // the view node's own windows
    pub logical_properties: LogicalProperties, // the view node's candidate's θ
}
pub enum ViewWindow {                         // non_exhaustive
    Tumbling { width_ms: u64 },               // a chain's or SummaryMergeWindows' rows, also through TimeRange / TimeShift
    TumblingLevels { widths_ms: Vec<u64> },   // a TimeRangeCover's levels
}
```

These derivations are methods on `PhysicalASAPDAG` in `asap-types`, so a
runtime needs no dependency on the planner crate.

A **materialized view** is a node whose output is kept across evaluations
(lifetime `AcrossEvaluations`, at ingestion or at query time). A node materialized for
`OneEvaluation` is not a view: its output is discarded after one evaluation. Everything a runtime
needs that the DAG determines is derived from the DAG, so the plan file has no
second copy to keep consistent. Stage 3's selection report is returned beside
the plan, not inside it.

**Retention.** Stage 3 writes `retention_ms` on two kinds of node, and
installation checks it:

- **Materialized view:** how far back from the newest evaluation time its
  stored rows are kept. A tumbling-window chain keeps the windows ending in
  `(T - retention_ms, T]`; any other view its results of those times.
- **Query-time `Scan`:** how far back raw data is kept.

Each covers what the `TimeRange` and `TimeShift` nodes above the node read
back: through shifts summing to `o`, a `TimeRange(r)` reads `o + r` back
(Stage 3 adds the longest range-evaluation span of the queries reading it).
A chain built at ingestion time reads its newest window back; a chain built
at query time reads what its own readers read, so the walk passes up through
it. `raw_data_retention()` is the per-source maximum over the query-time scans.
Example: for `max_over_time(m[5m])` evaluated over the last hour, raw `m` is
kept 65 minutes.

**The time-indexed store.** A runtime keeps every materialized node with a
time index in one append-only store with retention: raw data by sample time,
a chain's rows by the end of their window, any other view's state by the
interval of data it summarizes. Each is read only through the `TimeRange` and
`TimeShift` nodes above it, and rows older than the node's `retention_ms` are
dropped. A chain runs natively: each ingestion run builds its window ending
at the run's end (one row per key, `(window_end, keys, state)`), the runtime
appends it, and a query reads the windows `TimeRange(W)` over shifts summing
to `o` selects, `(T - o - W, T - o]` on `window_end`, which a `SummaryMerge`
merges per key. A chain built at query time builds, in the query run at
`T`, every window `(T - (k+1)c, T - kc]` its readers select, in one pass over
its input: each row is grouped with its key by its window's end, and each
state is stamped with that end, so the same `TimeRange` selects them. A
`TimeShift { offset_ms, at }` evaluates its input once per request, at the
anchor minus its offset: the request's end (`@ end()`) or the given time.
Front ends lower `@ start()` as `@ end() offset <span>`, with the query's
range-evaluation span, so equal shifts resolve to equal times and the
planner shares them only then.

### Identifying a materialized view

A view has two identities, in two scopes:

- **In one installed plan:** `(plan_id, node_id)`. `plan_id` is the content
  id of the plan's DAG: the 128-bit FNV-1a hash, in hex, of its JSON (every
  serialized field of its nodes, edges and roots; not
  `selected_physical_candidate`, which the plan file does not hold, nor the
  query texts or wire version). Equal serializations have equal ids
  across processes and plan-file round trips; a change to any serialized
  field of the DAG changes it.
- **In any plan:** the store key `(ViewStateKey, concrete selection)`: two
  views with equal keys and one concrete selection (the request's time
  range and the selection's other constraints) hold interchangeable
  states, so a runtime keeps one copy, also across replanning. A runtime
  that wants a short id hashes the key's JSON itself. The key carries
  `STATE_FORMAT_VERSION`, the format the executor writes states in (each
  family's view bytes and state JSON), bumped whenever a state's bytes or
  JSON change meaning: states of another format never match a key, and a
  stored key of another format is refused when read back, naming both
  versions, so its views are rebuilt instead of misread.

`ViewStateKey` is logical-layer information carried on the physical node,
like `view_coverage`, and it is taken from the view node alone:

| Layer | What | On the node | In the key |
| --- | --- | --- | --- |
| Logical, memo group | what is computed | `view_coverage.definition_id` | `definition_id` |
| Logical, memo group | which rows went in | `view_coverage.selection` | no: the store key's second half |
| Logical, candidate | θ | `parameters` (the candidate's `LogicalProperties::parameters`) | `logical_properties` |
| The view node's operator | the windows its rows are | a `SummaryTumblingWindowChain`'s or `SummaryMergeWindows`' `tumbling_window_width_ms`, also through a `TimeRange` or `TimeShift` over one; a `TimeRangeCover`'s levels' widths | `window` (`None` for one state per group, whose window is in its selection) |
| Physical | refresh (timing), lifetime (medium), retention | node fields | no |
| Below the view node | how the state is computed | the sub-DAG | no |

`definition_id` alone is not a store key: coverage leaves out θ and the
tumbling-window width. Two KLL views of one minute of `t.value` with
`k = 200` and `k = 400` have one coverage, and so do the three views of
the planned `chains-10m-5m-3m-10s` workload (a 5-minute chain, a 10-second
chain and 60-second windows merged from it); their keys differ in
`logical_properties` and in `window`. Equivalent implementations in one
memo group with equal θ share a key:
`SummaryMerge(TimeRange(5m, Chain[1m]))` and
`SummaryMerge(TimeRange(5m, Chain[5m]))` hold one state. This relies on the
planner's rule that a chain serves only readers evaluated on its grid (a
multiple of its width), so both read the same interval. Views that differ
only in refresh mode, retention or storage medium share a key too. Five
views `SummaryAgg(TimeRange(1m, TimeShift(i·1m, Scan)))`, `i = 0..4`,
share one key, and each minute's state is filed once under it and its
absolute interval.

Known limitation: the key is only as good as the coverage it carries. A
coverage depends on where a filter sits, not only on which rows are
aggregated (ProjectASAP/ASAPPlanner#1494), so one stored state can get two keys.

### Input slots and compilation

An **input slot** is a position in a compiled DAG where data is read at run
time, together with that position's schema, which is the DAG node's
`output_schema`. There are two kinds:

| Slot | Where | Holds | Lifetime | Read by |
| --- | --- | --- | --- | --- |
| **Raw data slot** | every `Scan` leaf | the `Scan`'s `Source`, schema, compiled predicates, and the window its consumers read (from the `TimeRange`, `TimeShift` and chain nodes above it) | the `Scan` node's | `Source` |
| **Materialized view slot** | each view the DAG reads | the `MaterializedView`, its schema, and the rows a read selects: a chain's, the windows the `TimeRange`s above it select; any other view's, the window its state summarizes (the union of the windows of every `TimeRange` below it) | the view node's, `AcrossEvaluations` | `MaterializedView` |

The compiled DAG keeps each Planner node's `Lifetime` in one map, and the
runtime runs every node, slots included, by it: how a slot is read at
query time (by each consumer, or once and held) is the read rule in
[the executor README](../../../crates/core/planner/asap-executor/README.md).

```rust
pub fn compile(dag: &PhysicalASAPDAG, views: &[MaterializedView], roots: &[NodeId])
    -> Result<CompiledPhysicalDAG, Error>;
```

`compile` opens no readers. The DAG that refreshes a view has the view as a
root; a DAG that reads it has the view in `views`. A runtime compiles each
DAG once, at install time. `CompiledPhysicalDAG` is derived inside the
executor and is not persisted: the plan file is the only handoff.

### DataStore

`DataStore` is the only data interface between the executor and a deployment.
Its two methods say what is read, because the two contracts differ:

```rust
pub trait DataStore {
    fn read_raw_data(&self, source: &Source, request: &RawDataRequest, context: RunContext)
        -> Result<OutputStream<'_, Batch>, Error>;
    fn read_materialized_view(&self, view: &MaterializedView, request: &MaterializedViewRequest, context: RunContext)
        -> Result<OutputStream<'_, Batch>, Error>;
}
pub struct RawDataRequest<'a> {
    pub time_range_ms: Option<(i64, i64)>, // (start, end], from the slot's window and the run's time
    pub schema: &'a SchemaRef,             // the slot's columns; the store returns exactly these
    pub predicates: &'a [ScalarExpr<()>],  // a hint: the executor re-applies every predicate
}
pub struct MaterializedViewRequest<'a> {
    pub time_range_ms: (i64, i64),         // (start, end], the interval the view's state summarizes in this run
    pub schema: &'a SchemaRef,             // group columns and one state column
}
```

| | `read_raw_data` | `read_materialized_view` |
| --- | --- | --- |
| Keyed by | `Source` | `MaterializedView` (its `view_state_key` and concrete selection; in one installed plan, `(plan_id, node_id)`) |
| Time range | optional, a hint | always given, exact |
| Predicates | a hint | none |
| Executor re-filters | yes | no |
| Charged to the run's memory | yes | no, held by the store |

- A **time series** is a table `(ts, value, *labels)`, as `Source::TimeSeries` declares.
- A **SQL table** is a table with a time index.
- A **materialized view** read returns exactly the states whose intervals tile the requested range. The store never counts an observation twice, never returns the state of another `view_state_key` or concrete selection, and never treats missing state as empty; it returns an error instead.

Only the definition side of the deployment's summary store crosses the
interface (the view's `view_state_key`, coverage and schema). Instances (their interval, group
values, placement, status) stay inside the store, which resolves a read to
them.

### Instantiation and runs

```rust
impl CompiledPhysicalDAG {
    pub fn instantiate(&self, store: Arc<dyn DataStore>)
        -> Result<PhysicalDAG<'static, Batch, SchemaRef>, Error>;
}
```

A deployment passes one store handle per run. The handle presents one
consistent state to every read of that run: a refresh that publishes or
replaces a state during the run is seen by the next run. How the store keeps
that snapshot is the deployment's choice. `instantiate` constructs the
runnable DAG without lowering again and opens no reader; a missing source or
view, or a batch in another schema, fails the read. Each run executes with
independent per-run state, and its `RunContext` carries the run's scope: an
ingestion window, or a query evaluation time `T`. When the data workload
declares `max_out_of_order_ms`, the `RunContext` also carries that bound, and
the deployment must pass it: a counter build (`rate`, `increase`) then folds
each series' late rows in time order. The deployment seals an ingestion window
only after the bound has passed its end: with a 20 s bound, the window
`(T - 60 s, T]` is built once rows past `T + 20 s` have arrived.

### Operators own semantics; the store only reads

- A raw data slot becomes a `Scan` over the store. At run time the `Scan` computes `time_range_ms` from its window and `T`, and passes the request. It then checks each batch against the slot's schema and re-applies the time range and the predicates.
- A materialized view slot becomes a `Scan` that asks for the view's window at `T`, `(T - o - w, T - o]`, and marks the returned states as held by the store.
- A `Scan` read by several windows requests the union of their ranges, and each `TimeRange` filters its own.
- `TimeRange` is a native operator for both sources:
  - a range window `TimeRange(w)` over shifts summing to `s` keeps rows with time in `(T - s - w, T - s]`;
  - an instant window keeps each series' latest row in its lookback, and a series whose latest sample is a Prometheus stale marker has no row;
  - an ordinary `NaN` sample is kept.
- In an ingestion run over `(window_start, window_end]`, each `TimeRange(w)` keeps `(window_end - w, window_end]`. A windowed raw data slot asks for `(window_start, window_end]`, and a materialized view slot for `(window_end - w, window_end]`. A view refreshed at ingestion whose raw windows, or the windows of the views it reads, end at different offsets cannot be built in one run, so installation refuses it.
- A store never implements PromQL or SQL semantics. The compile check compiles these operators, so a plan whose window the executor cannot run is rejected before it is installed.

### Refresh groups

Two views refreshed at ingestion can be built in one ingestion run, with the
run's interval equal to each one's window, exactly when they have the same
**refresh window**: windows of width `W` that end `p` after a multiple of `W`
(`0 ≤ p < W`), relative to the evaluation time. A view whose window (below it)
is `(T - o - W, T - o]` has the refresh window `(W, o mod W)`. A chain of width
`w` over shifts summing to `s` has `(w, s mod w)`. The source, the summary
family and where the state is kept do not enter. A view with an unbounded
window is a group of its own.

A **refresh group** is the set of views refreshed at ingestion that have one
refresh window `(W, p)` (`PhysicalASAPDAG::refresh_window`,
`ingestion_refresh_groups`). A runtime refreshes a refresh group with one
ingestion run per window `(e - W, e]`, `e ≡ p (mod W)`:

- The run's roots are the views of the group whose state for the window
  ending at `e` is not stored yet. Tumbling window `i` of a chain at evaluation `T` is
  the same state as the newest tumbling window at `T - i·W`, so in steady state the
  roots are the newest tumbling window of each chain of the group; the older tumbling windows are
  already stored.
- A view of the group that a root reads is computed in the run, not read
  from a slot. The views of other groups that the roots read are
  materialized view slots.
- The executor runs a node that several roots share once per run, so a `Scan`
  below several views of the group reads its raw data once per window.
- Views of different refresh windows are refreshed in different runs. With a
  10-second and a 60-second tumbling-window chain over one `Scan`, the 10-second chain
  needs five tumbling window ends the 60-second chain does not, so the `Scan` is read
  once for each chain.

The refresh window is derived from the DAG alone (time ranges, shifts and tumbling window
widths), like the views and their retention. Sealing, lateness, threading and
the alignment of the window grid stay the deployment's.

**Refreshed once.** A view whose every window below is read under one
absolute `@ <t>` (PromQL `m[w] @ T`, or a SQL range between two constant
time bounds) has no periodic refresh window: its window `(start, end]` is
fixed. It is refreshed once (`IngestionRefresh::Once`): one ingestion run
over exactly that window, once ingestion has sealed its end, whose state is
never refreshed again and is kept until the plan is removed
(`ViewRetention::UntilPlanRemoved`; its JSON has `retention_ms: null`, and a
runtime ignores the node's `retention_ms`, the one output Stage 3 costs).
Every evaluation reads that one state,
whatever its time; before it is built an evaluation is not ready. Views
refreshed once over one window form one group. A runtime refuses the plan
at install when the window starts before the rows it ingests and no raw
data covering the window is kept, since no ingestion run would see those
rows. The cost model keeps one output of such a view, and spreads its one
build over the plan's expected lifetime (`CostInputs::plan_lifetime_seconds`,
default one day; `execution_demand::once_build_executions_per_second`): the
view and the ingestion-time nodes it reads run its window's seconds of rows
once per lifetime, so the build's CPU, and the open state it holds while it
runs, count `1 / lifetime` of the build per second, in Stage 3 (their
executions run in the view's own context, `Materialized(v)`, at that rate)
and in `plan_cost` alike. Cost model 2 provisions the build's peak: its open
state in the peak memory, and one core while it runs. The build is also
reported apart (`one_time_build_cpu_ms` per node: its work per second of
arriving rows over the window of each such view it runs for); before it
ends no evaluation is ready. A node two such views over one window read is
charged once per view, though installation builds them in one ingestion
run. A view reading windows under an anchor beside windows relative
to the evaluation time, or under two anchors or offsets, is refused
(`IngestionBuildReadsWindowsOfDifferentAnchors`).

Stage 3's cost assumes this grouping (`asap_cost::plan::execution_demand::computations`):
a stateless ingestion-time node is charged once per refresh window of the
views above it, not once per view. A runtime that splits a group (for
example, because its sources seal at different times) computes the same
states at a higher cost than priced, the same status tumbling window reuse has. A
runtime that updates states sample by sample passes each sample once
whatever the windows, so it runs cheaper than priced.

### Running example

For the KLL p50/p99 example, with one-minute tumbling windows materialized at ingestion
over `Source::TimeSeries { metric: "latency" }`, plus a p99.9 with relative
error answered by a DDSketch chain with one-minute tumbling windows over the same `Scan`:

```text
Install (once):
    views     = plan.materialized_views()?          // [KLL and DDSketch tumbling window nodes, refresh = at ingestion, retention]
    groups    = plan.ingestion_refresh_groups()?    // [refresh window (1m, 0): ten KLL and DDSketch tumbling window views]
    refresh   = compile(dag, [], [kll_tumbling_window_0, dd_tumbling_window_0])  // the newest tumbling window of each chain
                // Scan → TimeRange(1m) → NativeKllBuild(k=200)
                //                      → NativeDDSketchBuild(α=0.01)
    query     = compile(dag, views[kll_tumbling_window_0..kll_tumbling_window_4], [p50, p99])  // 5 materialized view slots → NativeKllMerge → NativeP50, NativeP99
    (the p99.9 query DAG reads dd_tumbling_window_0..dd_tumbling_window_4 the same way)

Each complete tumbling window (12:04, 12:05], in one ingestion run whose roots are the
group's views with no stored state for the tumbling window ending 12:05 (kll_tumbling_window_0 and
dd_tumbling_window_0; the older tumbling windows were stored by earlier runs):
    refresh.instantiate(store)
        Scan calls read_raw_data(TimeSeries { latency }, time_range_ms = (12:04, 12:05]) once;
        both builds read its rows
    store the KllState and the DDSketchState in the summary store, each under its view's view_state_key and interval

Query at T = 12:05 over (12:00, 12:05]:
    the installed DAG has the chain expanded: five tumbling window views, tumbling window i under TimeShift(i·1m)
    query.instantiate(store)
        read_materialized_view(tumbling_window_0, (12:04, 12:05]) → states of latency-kll-1m, tumbling window ending 12:05
        read_materialized_view(tumbling_window_1, (12:03, 12:04]) → states of latency-kll-1m, tumbling window ending 12:04
        …
        read_materialized_view(tumbling_window_4, (12:00, 12:01]) → states of latency-kll-1m, tumbling window ending 12:01
    NativeKllMerge executes once for both readouts → p50, p99
```

The deployment matches a view to stored states by its `view_state_key` and
selection ([Identifying a materialized view](#identifying-a-materialized-view)).
The memo compares coverages by `AggregateDefinition` `==` (its definitions
hold memo group ids) and needs no id; the plan carries the view's content
id on its node (`PhysicalASAPDAGNode::view_coverage`), defined at
[`ViewCoverage::definition_id`](../../../crates/core/planner/asap-types/src/plan/physical_asap_dag.rs).
At execution time it checks their actual
coverage, revisions and readiness. A compiled plan cannot establish future
readiness. The deployment does not replace `NativeKllMerge`, choose another
sketch, or maintain different windows: such changes require replanning.

### Design decisions

| Question | Decision | DataFusion, for comparison |
| --- | --- | --- |
| When is the store bound? | At `instantiate`, one handle per run; `compile` sees only slots | `scan` is called while planning and returns an `ExecutionPlan` |
| Is a materialized view read like a table? | No: `read_materialized_view`, keyed by the view, is exact and never re-filtered; raw data is read with `read_raw_data`. One trait holds both, so one handle per run keeps one snapshot | The materialized-views extension (`datafusion-contrib/datafusion-materialized-views`) makes a view a `TableProvider` that also implements `Materialized { query(), rewrite_readiness() }` |
| How is raw data addressed? | By `Source`, passed to `read_raw_data`; the store dispatches, however many `Scan`s read it | By table reference in the catalog |
| How is time passed? | `time_range_ms` in each request, because the evaluation time changes every run and every source has a time index | As an ordinary filter, with `now()` folded to a constant per query |
| Projection? | The request carries the slot's schema; the store returns exactly those columns | Yes |
| Filter pushdown? | A hint only; the executor always re-filters | `supports_filters_pushdown` returns `Unsupported`, `Inexact` or `Exact`, and only `Exact` filters are not re-applied |
| Limit, statistics, constraints, writes? | Not part of the interface | `limit`, `statistics()`, `constraints()`, `insert_into` |
| Where does retention live? | On the materialized-view node of the exported DAG | — |

Mapping the materialized-views extension's terms: its `query()` is the sub-DAG
under the view's node, and its stored state is identified by
`MaterializedView::view_state_key` with the selection (in one installed
plan, by `(plan_id, node_id)`).
Its readiness is the summary store's status, which the deployment owns. Its
`mv_dependencies` build graph is `MaterializedView.inputs`.

## 5. Responsibility Boundary

The complete example makes the ownership boundary explicit:

| Stage | KLL example decision |
| --- | --- |
| **Logical Post-ASAP DAG** | Use `KLL(k=200)` with shared merge for p50/p99 |
| **Stage 2 Materialization (ProjectASAP/ASAPPlanner#509)** | Maintain 1-minute tumbling windows and reuse them for aligned five-minute queries |
| **Materialization** | Record tumbling-window width, query window, freshness and reuse requirements and each node's execution timing |
| **Physical Plan Compiler** | Lower to native KLL build, merge, and readout operators |
| **Physical DAG** | Define precompute and query DAGs with typed input/output boundaries |
| **Deployment interface** | Read the `latency` raw data slot with `read_raw_data`, and each tumbling window's materialized view slot with `read_materialized_view`, from one `DataStore` |
| **Deployment** | Schedule one ingestion run per refresh group and window, store and resolve tumbling windows, run queries |

```text
Logical:
    "Use KLL for p50/p99."

Materialization:
    "Maintain reusable 1-minute KLL tumbling windows."

Physical:
    "Execute NativeKllBuild and
     NativeKllMerge → {p50, p99}."

Deployment:
    "Read OTLP here, store tumbling windows here,
     and serve these five tumbling windows for this aligned query."
```

The deployment engine executes the instantiated Physical DAGs through ASAPPlanner's
shared physical operator implementation library, `asap-executor`, and
its DAG runtime. The merge executes once per run for both consumers. Execution
does not introduce additional planning decisions.

The physical layer does not own raw ingestion, storage formats, or decoding
persisted bytes into typed state. It compiles computation over input slots:
windows, summary build, merge (for example KLL merge), sketch estimates and
exact finalization. The deployment schedules each refresh group's runs, stores and
reads stored state, and serves raw data and views to the slots through its
`DataStore`. The plan file is the only persisted handoff; a compiled
physical DAG is derived from it by the executor and is not persisted.

Each maintained tumbling window contributes its input samples once. A replacement snapshot
replaces that tumbling window's state; query merging must not count both the old and new
snapshots as separate inputs.

## 6. Executable acceptance coverage

The tests cover physical candidate execution alongside independent
operator/runtime fixtures:

| Test | Contract exercised |
| --- | --- |
| `kll_tumbling_window_execution::five_tumbling_windows_roundtrip_and_shared_merge_runs_once` | One-minute tumbling window refreshes from raw data → five materialized view slots → shared native merge → p50/p99; counts every sample once, checks adjacent aligned windows and instruments one merge start per run |
| `kll_tumbling_window_execution::a_store_keyed_by_view_state_key_and_time_range_answers_the_tumbling_windows` | A store that finds states only by `(view_state_key, time range)` answers the five-tumbling-window query: the tumbling windows share one key and request the five ranges that tile the window; with `k = 400` views over `k = 200` states, the read fails instead of answering (`…_misses_states_of_another_sketch_parameter`) |
| `view_state_key::*` (and `kll_tumbling_window_execution::views_differing_only_in_sketch_parameters_have_different_view_state_keys` for θ) | view-node-width-only differences give different keys; refresh, retention and medium do not; equivalent merges over 1-minute and 5-minute chains share a key; the three planned views of one coverage in `chains-10m-5m-3m-10s` get distinct keys; a view keeps its key across two workloads; the key is pinned and round-trips through JSON |
| `runtime_install::tumbling_windows_of_one_refresh_window_read_each_raw_window_once` | A KLL chain and a DDSketch chain of 10 s tumbling windows over one `Scan` are one refresh group: each tumbling window window is read from raw data once, in one ingestion run that builds both tumbling windows; each state equals that of a run of its view alone, and both queries answer as the query-time reference |
| `kll_tumbling_window_execution::tumbling_windows_reject_parameters_schema_and_missing_binding` | Parameter relabelling, incompatible schemas and missing views fail explicitly |
| `precompute_candidates::grouped_rate_can_be_materialized_before_or_after_grouped_sum` | Stored counter state and stored Sum state answer like query time; summing counters before Rate does not |
| `sql_to_physical::sql_filter_grouped_sum_executes_and_rebinds` | SQL text → candidate search → physical compilation → shared Scan predicates and grouped summary execution; NULL samples are ignored and fresh bindings produce new results |

Tumbling window construction, tumbling window timestamp checks, stored identity, revisions, readiness
and complete coverage of required input samples are deployment
responsibilities. Real storage and HTTP execution belong to
deployment-repository E2E tests.
