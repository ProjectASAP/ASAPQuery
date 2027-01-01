# Design: planner phases after plan selection, and the collector contract

> Status: proposal, reviewed before any code. Paths name the layout after
> the planner moves into `crates/core/planner/` (every planner crate under
> `crates/core/planner/asap-*/`). Today's data-plane planning crate, the
> package `planner` at `crates/core/planner/`, is called the
> **planning crate** below; the planner move renames its folder to
> `crates/core/parallelism-planner/`, and this design deletes it.

## Audience and context

This document is for reviewers of the planner and the data plane. It covers
two migration steps that change public interfaces:

1. Two planning decisions the data plane makes today move into the planner,
   as phases after Stage 3: which plan nodes a source (the collector)
   computes before ingest, and how the engines parallelize the selected
   plan. The `common` crate is split.
2. The wire contract between the collector and the data plane moves from
   the ASAPCollector repository into this repository, so dependencies point
   one way: ASAPCollector → ASAPQuery.

Decided before this document (not reopened here):

- Both decisions are planner phases after Stage 3, in two stage crates
  under `crates/core/planner/` (named `asap-collector-views` and
  `asap-parallelism` until Q5 decides). The source phase runs first; the
  parallelism phase consumes its node set (today
  `ParallelismInputs::collector_views`).
- No crate under `crates/core/planner/` depends on a crate outside it; in
  particular the planner never depends on the contract crate.
- `common` disappears: the parallelism plan types and the plan rules the
  planner and the engines share move to `asap-types`; `InstalledPlan`,
  `PlanId` and `InstallError` move to a new
  `crates/core/data-plane/asap-installed-plan/`.
- The capability description moves into `asap-types`
  (`CollectorCapabilities` is `DeploymentCapabilities` plus the collector's
  sketch entries). The wire format moves to
  `crates/core/data-plane/asap-collector-contract/` (same package name),
  depending only on `asap-types`. ASAPCollector depends on this
  repository's `asap-types`, `asap-executor` and `asap-collector-contract`
  by git revision and deletes its own contract crate.
- Every crate is `asap-*`, folder name = package name. The data plane
  translates its configuration and the contract into planner inputs, and
  the planner's output back into the collector-views file.

Behavior does not change: every rule below is today's, moved. Where this
document proposes a rename or a new shape, it says so and lists it as an
open question.

## End-to-end example

The workload is the parallelism viewer's example,
`crates/core/planner/tests/data/parallelism-example.json` (moved with the
viewer's tests): two PromQL queries evaluated every 60 s over 16 series of a
gauge `latency_seconds` and 16 of a counter `requests_total`, one sample a
second each:

- `q1`: `quantile_over_time(0.99, latency_seconds[1h])`, 5 % error;
- `q2`: `max by (job) (quantile_over_time(0.99, latency_seconds[1h])) and on(job) (sum by (job) (rate(requests_total[5m])) > 10)`.

The collector declares the capabilities in
`crates/core/planner/tests/data/collector-capabilities.json` (DDSketch and
KLL builds of the sample value, `Scan` of time series, `Filter`, per-series
`SummaryTumblingWindowChain`, `Eq`/`Ne` label predicates, exact `Sum`,
`Count`, `Min`, `Max`, placement by series, 6,000 ms close delay). The
server runs on 16 cores with its default flags. Every value below was
printed by a run of today's code at the base revision of this document
(`plan_workload` with `DeploymentInputs::default()`, `collector_sub_dag`,
`plan_parallelism` with `ParallelismInputs::defaults_for_cores(16)`, and
`parallelism_view(..).to_text()`).

### The plan (Stages 0–3, unchanged by this design)

Plan id `1d627d909efe82539741b214b323c2c4`, wire version 19, roots
`[5, 20]`, one ingestion refresh group (60 s windows) with views
`[1, 7, 14]`:

```text
0  Scan latency_seconds                ingestion
1  SummaryTumblingWindowChain DDSketch α 0.05, per series, 1 m windows, retention 1 h   (view)
2–5   TimeRange → SummaryMerge → SummaryEstimate → Project                           q1 (root 5)
6  Scan latency_seconds (with job)     ingestion
7  SummaryTumblingWindowChain DDSketch α 0.05, per series, 1 m windows, retention 1 h   (view)
8–12  TimeRange → SummaryMerge → SummaryEstimate → Project → Aggregate max by job
13 Scan requests_total (with job)      ingestion
14 SummaryTumblingWindowChain exact Counter, per series, 1 m windows, retention 5 m     (view)
15–19 TimeRange → SummaryMerge → FinalizeExactAccumulator → Aggregate sum by job → Filter > 10
20 BinaryOp and on(job) of 12 and 19                                                  q2 (root 20)
```

### Today

```text
asapdb-cli plan --workload parallelism-example.json --out plan.json
  └─ planner::plan_workload(&workload, &planner::DeploymentInputs::default())
       └─ asap_planner::plan_installable(..)                → InstallablePlan (plan.json)

asapdb-cli plan --plan plan.json --collector-capabilities caps.json --emit-collector-views collector-views.json
  ├─ asap_collector_contract::capabilities::CollectorCapabilities::from_json(caps)
  ├─ planner::collector_views::collector_sub_dag(&plan, &caps)
  │      → (asap_collector_contract::views_file::CollectorViewsFile, Vec<(node, NotOnCollector)>)
  ├─ file.promote_resource_attributes = prometheus_labels::promoted_resource_attributes(flag)
  └─ file.views_by_match_key()?; write collector-views.json

asapdb-server --plan plan.json --collector-views collector-views.json      (16 cores)
  ├─ ingest_engine::CollectorViewOptions::from(&file)         views = file.dag.roots = {1, 7}
  ├─ EngineOptions: threads from ParallelismInputs::defaults_for_cores(16) = 4 / 4 / 16,
  │                 --precompute-mode push (the binary's default), sharing on
  ├─ EngineOptions::parallelism_inputs()                       → planner::ParallelismInputs
  └─ PlanInstaller::install(plan)
       ├─ planner::plan_parallelism(&plan, &inputs)            → common::ParallelismPlan
       └─ common::InstalledPlan { id: PlanId(1), plan, parallelism } → query check, ingest, query install
```

The source phase's result. Assigned: nodes 0, 1, 6, 7 (and the `Scan` 13,
which feeds no assigned node, so it is not in the file). Sub-DAG roots
`[1, 7]`; `backend_reads_raw = {"latency_seconds": false, "requests_total":
true}`; `window_close_delay_ms = 6000`. Each other node's first failing
rule:

```text
2, 8 NotInCapabilities("operator TimeRange")       3, 9 NotInCapabilities("operator SummaryMerge")
4, 10 NotInCapabilities("operator SummaryEstimate") 5, 11 NotInCapabilities("operator Project")
12, 18 NotInCapabilities("operator Aggregate")      17 NotInCapabilities("operator FinalizeExactAccumulator")
14, 15, 16 OrderSensitive                           19 NotInCapabilities("predicate op Gt")
20 NotInCapabilities("operator BinaryOp")
```

The counter chain 14 fails rule (e) before rule (a) is asked, though the
capabilities do not list `Counter` either: the order (e), (a)–(d) decides
which reason is reported.

The parallelism phase's result with inputs `ingest_shards 4,
close_time_workers 4, build_as_samples_arrive true, collector_views {1, 7},
query_workers 16, share_one_evaluation_results true`:

```text
ingest: shards 4, close-time workers 4
  T0 [1m views: 1]:  no data parallelism; built: by the collector
  T1 [1m views: 7]:  no data parallelism; built: by the collector
  T2 [1m views: 14]: data parallelism ×4 by series_id % 4; built: when the window closes
     why: not a candidate to build as samples arrive: order-sensitive, computed again on late data
query: workers 16, up to 16 range steps in flight
  Q0 output 5  (nodes 2, 3, 4, 5), not shared
  Q1 output 20 (nodes 8–12, 15–20), not shared
```

Without the collector (no `--collector-views`), views 1 and 7 are one task
`T0 [1m views: 1,7]`, `BySeries { copies: 4 }`, built as samples arrive
(the pinned `parallelism-example.txt`).

### After

The same three commands, the same files, the same values. Only the call
chain and the types change:

```text
asapdb-cli plan --workload parallelism-example.json --out plan.json
  └─ asap_data_plane_server::planning::plan_workload(&workload, &DeploymentInputs::default())
       └─ asap_planner::plan_installable(..)                → InstallablePlan (plan.json, byte-identical)

asapdb-cli plan --plan plan.json --collector-capabilities caps.json --emit-collector-views collector-views.json
  ├─ asap_planner::SourceCapabilities::from_json(caps)        (asap_types::deployment_capabilities::source)
  ├─ asap_planner::assign_to_source(&plan, &caps)             (asap-source-pushdown)
  │      → SourceAssignment { dag: roots [1, 7], backend_reads_raw, not_assigned: the same 16 reasons }
  ├─ asap_collector_contract::views_file::CollectorViewsFile::new(
  │      &plan, assignment.dag, assignment.backend_reads_raw, &caps, &flag)
  └─ file.views_by_match_key()?; write collector-views.json  (byte-identical)

asapdb-server --plan plan.json --collector-views collector-views.json      (16 cores)
  ├─ CollectorViewOptions::from(&file)                        views = {1, 7}
  ├─ EngineOptions: threads from ServerThreads::defaults_for_cores(16) = 4 / 4 / 16
  ├─ EngineOptions::parallelism_inputs()                       → asap_planner::ParallelismInputs { source_views: {1, 7}, .. }
  └─ PlanInstaller::install(plan)
       ├─ asap_planner::plan_parallelism(&plan, &inputs)       → asap_types::plan::parallelism_plan::ParallelismPlan
       └─ asap_installed_plan::InstalledPlan { id: PlanId(1), plan, parallelism }
```

The parallelism plan is the one above, except that T0's and T1's
`built` is `BuildTiming::BySource` (the viewer still prints "by the
collector"; Q5).

## Components

| Component | Crate after | Role |
|---|---|---|
| Plan types and shared plan rules | `asap-types` | `ParallelismPlan` and its parts; the rules both a planner phase and an engine apply; the source capability description |
| Source phase | `asap-collector-views` (Q5: `asap-source-pushdown`) | which nodes a source computes before ingest, from its declared capabilities |
| Parallelism phase | `asap-parallelism` | the parallelism plan of a selected plan for a resource description; the parallelism viewer (Q8) |
| Facade | `asap-planner` | re-exports both phases' entry points and types |
| Installed plan | `asap-installed-plan` | `InstalledPlan`, `PlanId`, `InstallError` |
| Collector contract | `asap-collector-contract` (data plane) | the collector-views file, state-sequence framing, metadata keys, exact-state header, `ViewMatchKey`, OTLP label rules (Q4) |
| Data plane server | `asap-data-plane-server` | reads flags and files; builds the phases' inputs; writes the collector-views file; installs |
| CLI | `asapdb-cli` | `plan` (selection, then the source phase), `parallelism` (the viewer) |

## Algorithm

### The source phase (today `collector_sub_dag`)

Input: the selected plan (`InstallablePlan`) and the source's declared
capabilities. Output: the source's sub-DAG, which metrics the data plane
still reads raw, and why every other node stays in the data plane.

Steps, unchanged from `planner::collector_views::collector_sub_dag`:

1. Index the DAG: nodes by id, inputs, consumers, a bottom-up order (every
   input before its consumers), and the query roots (operator roots and the
   operators scalar roots reference).
2. Walk the nodes bottom-up. A node is assigned to the source if and only
   if all five rules hold, checked in this order; the first that fails is
   its reason:
   - **(e)** its states do not depend on the order of their samples:
     `holds_order_sensitive_state(output_schema)` is false (a counter's or an
     instant rate's state is; reason `OrderSensitive`);
   - **(a)** its operator and arguments are within the capabilities: the
     operator kind is listed; a `Scan`'s source kind and predicates, a
     `Filter`'s predicate, a summary build's reduction, filter, sketch,
     input kind and every size parameter's range, an exact accumulator's
     kind (`exact_accumulators`) and its sample-value input, a
     `SummaryEstimate`'s readout (reason `NotInCapabilities(what)`);
   - **(b)** every input is assigned (a raw `Scan` has none, so (a) alone
     decides it; reason `InputNotOnCollector`);
   - **(c)** it runs at ingestion (`ExecutionTiming::IngestionTime`;
     reason `NotAtIngestion`);
   - **(d)** it is correct on one source instance's partition of the
     series: per-series operators always; a grouping only when
     `placement.partitioned_by` is `{"labels": L}` and every label of `L` is
     among its group keys (reason `NotLocalToPartition`).
3. Every assigned node whose output leaves the source (a consumer is not
   assigned, or it is a query root) is a root of the sub-DAG. A root that is
   neither a `Scan` nor a materialized view goes back to the data plane with
   every assigned node above it (reason `RootNotAView`), until each root is a
   `Scan` or a view.
4. The sub-DAG holds the assigned non-`Scan` nodes, the `Scan`s that feed
   one, and the edges between them; its roots are the views from step 3.
5. Per metric some `Scan` reads, `backend_reads_raw[metric]` is true when a
   `Scan` of it runs at query time, is not assigned, is a query root, or
   feeds a node off the sub-DAG.
6. A non-empty sub-DAG must derive its materialized views on its own (the
   collector loads it into the planner's types).

Cost: O(nodes + edges) for steps 1–2 and 4–5; step 3 repeats at most once
per assigned node, each pass O(nodes + edges).

### The parallelism phase (today `plan_parallelism`)

Input: the selected plan, the source's node set (the views it builds), the
deployment's threads and two execution switches. Output: `ParallelismPlan`.

Steps, unchanged from `planner::plan_parallelism`:

1. The plan's ingestion refresh groups (`InstallablePlan::ingestion_refresh_groups`).
2. Split each group that mixes order-sensitive views with others into two
   tasks of the same window (the part read by the other first; a group
   whose parts read each other stays whole).
3. Take each view the source builds out of its group as a task of its own,
   before the rest of its group. Refuse a source view that is in no group,
   or whose windows do not end on multiples of their width.
4. For each task: the views it reads from other tasks (none for a source
   task), the tasks it waits for, its nodes (from its views down to the
   scans or the views it reads), `one_window_at_a_time` (some node
   `carries_state_across_windows`), data parallelism (`BySeries` when no
   other view is read and every node `computes_each_series_alone`), and when
   it is built: `ByCollector` for a source task; otherwise
   `AsSamplesArrive` with one copy per ingest shard when building as samples
   arrive is allowed and no reason forbids it (reads other views; a node
   combines series; one window at a time; order-sensitive; a `Scan` reads
   outside the window); else `WhenWindowCloses` with one copy per
   close-time worker.
5. Query side: with sharing on, cut every query-time `OneEvaluation` node
   that more than one query run would compute into a shared task (topmost
   first, until no node but a `Scan` is in two runs; any other node two runs
   compute is an error); one task per shared node and per root, each after
   the shared tasks it reads; workers and range steps in flight = query
   threads.

### How the facade exposes them

Both phases run on a plan already selected and saved, in different
processes at different times (see the example): the source phase when the
operator writes the collector-views file, the parallelism phase when the
server installs the plan with the host's threads. The facade therefore
re-exports two functions, not a single planning call (Q2):

```text
plan_installable(UserInput) ──▶ InstallablePlan ──┬─▶ assign_to_source(&plan, &SourceCapabilities) ──▶ SourceAssignment
   (Stages 0–3, unchanged)       (plan.json)      │                                                    │ .views()
                                                  └─▶ plan_parallelism(&plan, &ParallelismInputs) ◀─────┘
                                                              ──▶ ParallelismPlan
```

## Code interface

Interfaces are written with the names this document recommends (Q5: generic
"source" names in planner crates); Q5 may rename them without changing any
shape. Field and variant lists are complete: a member not shown as `-` stays.

### Migration table

Every public item of `common` and of the planning crate, and every item of
the contract crates, with where it goes. "Moved" means the definition is
copied unchanged (doc comments aside); the diffs below show every change.

| Item | From | To | Change |
|---|---|---|---|
| `ParallelismPlan`, `IngestParallelism`, `IngestTask`, `DataParallelism`, `QueryParallelism`, `QueryTask` | `common::parallelism` | `asap_types::plan::parallelism_plan` | moved |
| `BuildTiming` | `common::parallelism` | `asap_types::plan::parallelism_plan` | `ByCollector` → `BySource` (Q5) |
| `DagInputs`, `QueryRun`, `shareable_at_query_time` | `common::parallelism` | `asap_types::plan::physical_asap_dag` | moved |
| `computes_each_series_alone`, `carries_state_across_windows` | `common::parallelism` | `asap_types::ir::operator::parallel_execution` (Q9) | moved |
| `holds_order_sensitive_state(&Schema)` | `common::summary_state` | `asap_types::ir::schema` | moved |
| `InstalledPlan`, `PlanId`, `InstallError` | `common::plan` | `asap_installed_plan` | moved |
| `plan_parallelism`, `ParallelismError` | `planner::parallelism` | `asap_parallelism` (re-exported by `asap_planner`) | moved |
| `ParallelismInputs` | `planner::parallelism` | `asap_parallelism` | `collector_views` → `source_views` (Q5); fields otherwise kept (Q1) |
| `ParallelismInputs::defaults_for_cores` | `planner::parallelism` | `asap_data_plane_server::engine::ServerThreads::defaults_for_cores` | the server's pool policy, not planning |
| `parallelism_view`, `ParallelismView` and its parts, `timeline`, `SCHEMA`, `LEGEND_JSON` | `planner::parallelism_view` | `asap_parallelism::view` (Q8) | moved |
| `collector_sub_dag` | `planner::collector_views` | `asap_source_pushdown::assign_to_source` | returns `SourceAssignment` instead of `(CollectorViewsFile, Vec<…>)` (Q6) |
| `NotOnCollector` | `planner::collector_views` | `asap_source_pushdown::NotAssigned` | renamed with its variants (Q5) |
| `DeploymentInputs`, `SqlTable`, `PlanError`, `plan_workload`, `save_plan`, `save_report`, `load_plan`, `backend_capabilities` | `planner` | `asap_data_plane_server::planning` | moved (Q10) |
| `test_support::one_query_plan` | `planner` (feature `test-support`) | see Q10 | |
| `CollectorCapabilities`, `CAPABILITIES_VERSION`, `CapabilitiesError`, `ExecutorCapabilities`, `CollectorSummary`, `SummaryInputKind`, `ParameterRange`, `OperatorCapability`, `SourceKind`, `ReductionKind`, `Placement`, `PartitionedBy` | `asap_collector_contract::capabilities` (ASAPCollector) | `asap_types::deployment_capabilities::source` | `CollectorCapabilities` → `SourceCapabilities`, `CollectorSummary` → `SourceSummary` (Q5); JSON unchanged |
| `CollectorViewsFile` (+ `views_by_match_key`) | `asap_collector_contract::views_file` (ASAPCollector) | `asap_collector_contract::views_file` (this repository) | moved; new constructor `of_assignment` (Q6) |
| `ViewMatchKey`, `distinct_match_keys`, `SharedMatchKey` | `asap_collector_contract::view_match` | same path, this repository | moved |
| `frame_sequence`, `is_sequence_frame`, `unframe_sequence` | `asap_collector_contract::state_sequence` | same path, this repository | moved |
| `frame_exact_state`, `unframe_exact_state` | `asap_collector_contract::exact_state` | same path, this repository | moved |
| `metadata::{PLAN_ID, NODE_ID, VIEW_STATE_KEY, VIEW_SELECTION, COLLECTOR_INSTANCE_ID, STATE_ATTRIBUTE, VIEW_NAME_INFIX, view_metric_name}` | `asap_collector_otlp::metadata`, re-exported by the contract | `asap_collector_contract::metadata` (Q4) | moved; crate `asap-collector-otlp` removed |
| `prometheus_labels::{GOLDEN_OTLP_PROMETHEUS_LABELS, AttributeValue, ResourceLabels, promoted_resource_attributes, label_name}` | `asap_collector_otlp::prometheus_labels`, re-exported | `asap_collector_contract::prometheus_labels` (Q4) | moved |
| crate `common`, crate `planner` | | | deleted |

Paths used by the data plane that do not change: `asap_collector_contract::{views_file, view_match, state_sequence, exact_state, metadata, prometheus_labels}`.

### `asap-types`: the parallelism plan

File `crates/core/planner/asap-types/src/plan/parallelism_plan.rs` (new),
from `crates/common/src/parallelism.rs`. No serde, as today: the plan is
decided at install and never written to a file.

```diff
 /// The parallelism of one installed plan. Moved from `common`.
 #[derive(Debug, Clone, PartialEq, Eq)]
 pub struct ParallelismPlan {
     pub ingest: IngestParallelism,
     pub query: QueryParallelism,
 }

 /// How the ingest engine runs the plan's materialized views. Moved.
 #[derive(Debug, Clone, PartialEq, Eq)]
 pub struct IngestParallelism {
     /// Ingest shard threads; a sample goes to shard `series_id % shards`.
     pub shards: u32,
     /// Threads that build tasks when a window closes; with 1, the committer builds them.
     pub close_time_workers: u32,
     /// One task per refresh group as executed, each after the tasks it waits for.
     pub tasks: Vec<IngestTask>,
 }

 /// One refresh group as the ingest engine runs it. Moved.
 #[derive(Debug, Clone, PartialEq, Eq)]
 pub struct IngestTask {
     /// The views one window of the task stores, in the plan's order.
     pub views: Vec<PhysicalASAPNodeId>,
     /// Every node a window's run computes.
     pub nodes: Vec<PhysicalASAPNodeId>,
     pub data_parallelism: DataParallelism,
     pub built: BuildTiming,
     /// The tasks whose views it reads, by index.
     pub waits_for: Vec<usize>,
     /// Some node may carry state across windows: windows run one at a time, in order.
     pub one_window_at_a_time: bool,
     /// One sentence on why the task is built as it is (install log, viewer).
     pub reason: String,
 }

 /// Data parallelism inside one task. Moved.
 #[derive(Debug, Clone, Copy, PartialEq, Eq)]
 pub enum DataParallelism {
     /// One copy over every series.
     None,
     /// `copies` copies, copy `i` over the series with `series_id % copies == i`.
     BySeries { copies: u32 },
 }

 /// When a task's states are built. Moved; one variant renamed (Q5).
 #[derive(Debug, Clone, Copy, PartialEq, Eq)]
 pub enum BuildTiming {
     /// Each shard folds its samples into its copy as they arrive.
     AsSamplesArrive,
     /// From the stored raw samples (and other tasks' views), after the window closes.
     WhenWindowCloses,
-    /// By the collector: the task stages the collector's states.
-    ByCollector,
+    /// By the source before ingest: the task stages the states it sends.
+    BySource,
 }

 /// How the query engine runs the plan's queries. Moved.
 #[derive(Debug, Clone, PartialEq, Eq)]
 pub struct QueryParallelism {
     /// Query worker threads: the most query runs at once.
     pub workers: u32,
     /// A range query's steps on different workers, at most this many in flight.
     pub range_steps_in_flight: u32,
     /// One task per query root and per shared node, each after the tasks it waits for.
     pub tasks: Vec<QueryTask>,
 }

 /// One query run as the query engine runs it. Moved.
 #[derive(Debug, Clone, PartialEq, Eq)]
 pub struct QueryTask {
     /// The node the run outputs: a query root, or a shared node.
     pub output: PhysicalASAPNodeId,
     /// Every node the run computes (`DagInputs::query_run`), in id order.
     pub nodes: Vec<PhysicalASAPNodeId>,
     /// A query-time `OneEvaluation` node several runs read, computed once per evaluation time.
     pub shared: bool,
     /// The shared tasks whose outputs the run reads, by index.
     pub waits_for: Vec<usize>,
 }
```

### `asap-types`: the shared plan rules

The rules a planner phase decides by and an engine checks a plan against.
Each moves next to the type it reads; bodies unchanged.

`crates/core/planner/asap-types/src/plan/physical_asap_dag.rs`:

```diff
+/// Each node's inputs in one DAG, indexed once, for walking it. Moved from `common`.
+#[derive(Debug, Clone, Default)]
+pub struct DagInputs { /* private: HashMap<PhysicalASAPNodeId, Vec<PhysicalASAPNodeId>> */ }
+
+impl DagInputs {
+    /// Index `dag`'s edges by consumer.
+    pub fn new(dag: &PhysicalASAPDAG) -> Self;
+    /// The nodes `node` reads, in edge order.
+    pub fn of(&self, node: PhysicalASAPNodeId) -> &[PhysicalASAPNodeId];
+    /// The nodes one run outputting `output` computes, and the views and shared
+    /// outputs (`slots`) it reads instead. The planner cuts query tasks with it;
+    /// the query engine checks a plan's tasks against it.
+    pub fn query_run(
+        &self,
+        output: PhysicalASAPNodeId,
+        views: &BTreeSet<PhysicalASAPNodeId>,
+        slots: &BTreeSet<PhysicalASAPNodeId>,
+    ) -> QueryRun;
+}
+
+/// What one query run computes and reads. Moved.
+#[derive(Debug, Clone, Default, PartialEq, Eq)]
+pub struct QueryRun {
+    /// The nodes it computes, its `Scan`s included.
+    pub nodes: BTreeSet<PhysicalASAPNodeId>,
+    /// The views and other tasks' shared outputs it reads.
+    pub reads: BTreeSet<PhysicalASAPNodeId>,
+}
+
+/// Whether `node` may be a shared query task's output: query-time and `OneEvaluation`. Moved.
+pub fn shareable_at_query_time(node: &PhysicalASAPDAGNode) -> bool;
```

`crates/core/planner/asap-types/src/ir/operator/parallel_execution.rs`
(new, a sibling of `mergeability.rs`; Q9 says why not inside it):

```diff
+/// Whether `operator` computes each series' rows from that series' input rows alone,
+/// so a copy over a subset of the series is exact. The parallelism phase splits a
+/// task by series with it; the ingest engine checks `BySeries` tasks against it.
+/// Moved from `common`.
+pub fn computes_each_series_alone<C>(operator: &Operator<C>, schema: &Schema) -> bool;
+
+/// Whether `operator` may carry state from one window's run to the next. Sets
+/// `IngestTask::one_window_at_a_time`; conservative for operators not yet classified.
+/// Moved from `common`.
+pub fn carries_state_across_windows<C>(operator: &Operator<C>) -> bool;
```

`crates/core/planner/asap-types/src/ir/schema/mod.rs`:

```diff
+/// Whether a view of `schema` holds an exact state whose value depends on the order of
+/// its samples (a counter, an instant rate). Rule (e) of the source phase, the data
+/// plane's late merges and its source views use it. Moved from `common`.
+pub fn holds_order_sensitive_state(schema: &Schema) -> bool;
```

The parallelism phase keeps its own private, operator-aware
`holds_order_sensitive_state(operator, schema)` (it asks mergeability by time
for summary builds and falls back to the schema rule). Today the source
phase uses the schema rule and the parallelism phase the operator-aware one;
this design keeps both as they are.

### `asap-types`: the source capability description

File `crates/core/planner/asap-types/src/deployment_capabilities/source.rs`
(new), from ASAPCollector's `asap-collector-contract/src/capabilities.rs`.
The JSON (what `asap-collector --print-capabilities` prints,
`capabilities_version` 3) is unchanged; so are `from_json`'s checks and the
hand-written serde of `ExecutorCapabilities`. Only the two type names that
say "collector" change (Q5).

```diff
 /// The version of the capabilities JSON; a reader refuses another.
-pub const CAPABILITIES_VERSION: u32 = 3;
+pub const SOURCE_CAPABILITIES_VERSION: u32 = 3;

-/// What `asap-collector --print-capabilities` prints.
+/// What a source that computes plan nodes before ingest declares it can run:
+/// the source phase's input. JSON unchanged.
 #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
 #[serde(deny_unknown_fields)]
-pub struct CollectorCapabilities {
+pub struct SourceCapabilities {
     pub capabilities_version: u32,
     /// The planner's deployment capabilities with the source's sketch entries;
     /// the source phase reads only `supported_summaries`.
     pub executor: ExecutorCapabilities,
     /// Comparisons of a label column with a `Utf8` literal, for every predicate.
     pub predicate_ops: Vec<CompareOpKind>,
     /// The exact accumulators the source builds; absent: none.
     #[serde(default)]
     pub exact_accumulators: Vec<ExactKind>,
     /// The operators the source runs.
     pub operators: Vec<OperatorCapability>,
     /// How series are partitioned across source instances.
     pub placement: Placement,
     /// The longest time after a window's end before the source emits it.
     pub window_close_delay_ms: u64,
 }

 impl SourceCapabilities {
     /// Reads the JSON and refuses another version, `sources` off a `Scan`,
     /// `reductions` off a summary build, and an operator listed twice.
     pub fn from_json(text: &str) -> Result<Self, CapabilitiesError>;
     /// The entry of operator `kind`, or `None` when the source does not run it.
     pub fn operator(&self, kind: OperatorKind) -> Option<&OperatorCapability>;
 }

 /// Why `from_json` refuses a text; every variant is bad input.
 #[derive(Debug)]
 pub enum CapabilitiesError {
     /// Another `capabilities_version`.
     Version(u32),
     /// Not capabilities JSON of this version.
     Parse(serde_json::Error),
     /// An operator entry no source states, e.g. `sources on Filter`.
     Operators(String),
 }

 /// `DeploymentCapabilities` with its serde, `supported_summaries` holding the
 /// source's entries (first in the JSON).
 #[derive(Debug, Clone, PartialEq)]
 pub struct ExecutorCapabilities {
-    pub supported_summaries: Vec<CollectorSummary>,
+    pub supported_summaries: Vec<SourceSummary>,
     /// Every other field; its own `supported_summaries` is `None`.
     pub rest: DeploymentCapabilities,
 }

 /// One sketch the source builds: the planner's `SupportedSummary` plus what only it states.
 #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
 #[serde(deny_unknown_fields)]
-pub struct CollectorSummary {
+pub struct SourceSummary {
     pub summary: SupportedSummary,
     pub input: SummaryInputKind,
     /// Each size parameter, by its `SketchParams` field name, with its accepted range.
     pub parameters: BTreeMap<String, ParameterRange>,
 }

 /// What a summary reads from a sample. JSON `"value"` / `"label"`.
 pub enum SummaryInputKind { Value, Label }

 /// Bounds a parameter must meet; JSON `{"gt": 0, "lt": 1}`.
 pub struct ParameterRange { pub gt: Option<f64>, pub ge: Option<f64>, pub lt: Option<f64>, pub le: Option<f64> }
 impl ParameterRange { pub fn contains(&self, v: f64) -> bool; }

 /// One operator the source runs, with that operator's limits.
 pub struct OperatorCapability {
     pub kind: OperatorKind,
     /// `Scan` only: the `Source` variants it reads.
     pub sources: Vec<SourceKind>,
     /// A summary build only: the `Reduction` variants it runs.
     pub reductions: Vec<ReductionKind>,
 }

 /// A planner `Source` variant without arguments.
 pub enum SourceKind { TimeSeries, Table }
 impl SourceKind { pub fn of(source: &Source) -> Self; }

 /// A planner `Reduction` variant without arguments.
 pub enum ReductionKind { PerEntity, Reduce }
 impl ReductionKind { pub fn of<C>(reduction: &Reduction<C>) -> Self; }

 /// How series are partitioned across source instances.
 pub struct Placement { pub partitioned_by: PartitionedBy }

 /// What all samples reaching one instance share: `"series"` or `{"labels": [..]}`.
 pub enum PartitionedBy { Series, Labels(Vec<String>) }
```

(The last seven types are moved with their derives and serde attributes;
their bodies are shown short because none changes.)

### `asap-source-pushdown`: the source phase

`crates/core/planner/asap-source-pushdown/src/lib.rs` (Q5 names the crate),
from `crates/core/planner/src/collector_views.rs`. Depends on `asap-types`
only.

```diff
-pub fn collector_sub_dag(
-    plan: &InstallablePlan,
-    capabilities: &CollectorCapabilities,
-) -> Result<(CollectorViewsFile, Vec<(PhysicalASAPNodeId, NotOnCollector)>), InstallablePlanError>;
+/// The nodes of `plan` the source computes before ingest, by rules (e), (a)–(d) and the
+/// view-root rule. Errs for a plan whose views do not derive, or whose sub-DAG does not
+/// derive its views on its own.
+pub fn assign_to_source(
+    plan: &InstallablePlan,
+    capabilities: &SourceCapabilities,
+) -> Result<SourceAssignment, InstallablePlanError>;
+
+/// What the source computes: the source phase's output (Q6).
+#[derive(Debug, Clone, PartialEq)]
+pub struct SourceAssignment {
+    /// The sub-DAG the source runs: the assigned nodes but unread `Scan`s, the edges
+    /// between them; `roots` are the views whose states leave the source.
+    pub dag: PhysicalASAPDAG,
+    /// Per metric a `Scan` of the plan reads: whether the data plane still reads it raw.
+    pub backend_reads_raw: BTreeMap<String, bool>,
+    /// Why each other node is not assigned, in node order: the first rule it fails.
+    pub not_assigned: Vec<(PhysicalASAPNodeId, NotAssigned)>,
+}
+
+impl SourceAssignment {
+    /// The views the source builds (`dag.roots`): `ParallelismInputs::source_views`.
+    pub fn views(&self) -> BTreeSet<PhysicalASAPNodeId>;
+}

-pub enum NotOnCollector {
+/// Why a node is not assigned to the source, for the CLI's report.
+#[derive(Debug, Clone, PartialEq)]
+pub enum NotAssigned {
     /// Rule (a), with what is outside the capabilities.
     NotInCapabilities(String),
-    /// Rule (b).
-    InputNotOnCollector,
+    /// Rule (b): an input is not assigned.
+    InputNotAssigned,
     /// Rule (c): it does not run at ingestion.
     NotAtIngestion,
     /// Rule (d): not correct on one instance's partition.
     NotLocalToPartition,
     /// A sub-DAG root that is not a view, or a node above one.
     RootNotAView,
     /// Rule (e): its states depend on the order of their samples.
     OrderSensitive,
 }
```

### `asap-parallelism`: the parallelism phase

`crates/core/planner/asap-parallelism/src/lib.rs`, from
`crates/core/planner/src/parallelism.rs`. Depends on `asap-types` only.

```diff
 /// What the parallelism plan is decided for (Q1): the deployment's threads, two
 /// execution switches, and the views the source builds.
 #[derive(Debug, Clone, PartialEq, Eq)]
 pub struct ParallelismInputs {
     /// Ingest shard threads; default 1.
     pub ingest_shards: u32,
     /// Threads building tasks when their window closes; default 1.
     pub close_time_workers: u32,
     /// Whether a task may be built as samples arrive; default false.
     pub build_as_samples_arrive: bool,
-    /// The views a collector builds (`--collector-views`).
-    pub collector_views: BTreeSet<PhysicalASAPNodeId>,
+    /// The views the source builds (`SourceAssignment::views`); default none.
+    pub source_views: BTreeSet<PhysicalASAPNodeId>,
     /// Query worker threads; default 1.
     pub query_workers: u32,
     /// Whether a query-time `OneEvaluation` node several queries read is computed
     /// once per evaluation time; default true.
     pub share_one_evaluation_results: bool,
 }

 impl Default for ParallelismInputs { /* one thread per pool, unchanged */ }

-impl ParallelismInputs {
-    pub fn defaults_for_cores(cores: u32) -> Self;
-}

 /// Why no parallelism plan runs the plan; bad input.
 #[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
 pub struct ParallelismError(pub String);

 /// The parallelism plan of `plan` for `inputs`.
 pub fn plan_parallelism(
     plan: &InstallablePlan,
     inputs: &ParallelismInputs,
 ) -> Result<ParallelismPlan, ParallelismError>;

+/// The parallelism viewer, moved from the planning crate's `parallelism_view` (Q8).
+pub mod view;
```

`asap_parallelism::view` keeps `parallelism_view(&InstallablePlan,
&ParallelismPlan) -> ParallelismView`, `ParallelismView` and its parts,
`timeline::TimelineView`, `SCHEMA` (`"asapdb-parallelism/v1"`),
`LEGEND_JSON`, the HTML page and its script, unchanged.

### `asap-installed-plan`

`crates/core/data-plane/asap-installed-plan/src/lib.rs`, from
`crates/common/src/plan.rs`. Depends on `asap-types` only.

```diff
 /// The installed plan's version for the workload; v1 installs `PlanId(1)`. Moved.
 pub struct PlanId(pub u64);

 /// A validated plan, its id, and how it is parallelized. Moved.
 pub struct InstalledPlan {
     pub id: PlanId,
     pub plan: InstallablePlan,
-    pub parallelism: common::ParallelismPlan,
+    pub parallelism: asap_types::plan::parallelism_plan::ParallelismPlan,
 }

 /// Why an engine refused a plan. Moved.
 pub struct InstallError { pub message: String }
 impl InstallError { pub fn new(message: impl Into<String>) -> Self; }
```

### The facade

`crates/core/planner/asap-planner/src/lib.rs` gains re-exports only, so a
data-plane crate that may use the facade needs no stage crate:

```diff
+pub use asap_parallelism::{plan_parallelism, view as parallelism_view, ParallelismError, ParallelismInputs};
+pub use asap_source_pushdown::{assign_to_source, NotAssigned, SourceAssignment};
+pub use asap_types::deployment_capabilities::source::{CapabilitiesError, SourceCapabilities};
+pub use asap_types::plan::parallelism_plan::{
+    BuildTiming, DataParallelism, IngestParallelism, IngestTask, ParallelismPlan,
+    QueryParallelism, QueryTask,
+};
```

The facade's `Cargo.toml` gains `asap-parallelism` and
`asap-source-pushdown`; neither phase runs inside `plan_installable`
(Q2, Q3).

### `asap-collector-contract` (data plane)

`crates/core/data-plane/asap-collector-contract/`, package
`asap-collector-contract`, from ASAPCollector's two crates at the revision
this repository pins. Depends on `asap-types` (path), `serde`,
`serde_json`.

```diff
 //! lib.rs
-pub mod capabilities;
 pub mod exact_state;
 pub mod state_sequence;
 pub mod view_match;
 pub mod views_file;
-pub use asap_collector_otlp::{metadata, prometheus_labels};
+pub mod metadata;
+pub mod prometheus_labels;

 //! views_file.rs
 /// `collector-views.json`: the source's sub-DAG of an installed plan. Fields unchanged.
 pub struct CollectorViewsFile {
     pub installable_plan_wire_version: u32,
     pub plan_id: String,
     pub backend_reads_raw: BTreeMap<String, bool>,
     pub window_close_delay_ms: u64,
     pub promote_resource_attributes: Vec<String>,
     pub dag: PhysicalASAPDAG,
 }
 impl CollectorViewsFile {
     pub fn views_by_match_key(&self) -> Result<Vec<(ViewMatchKey, PhysicalASAPNodeId)>, String>;
+    /// The file of `plan`'s source sub-DAG `dag` and its raw reads, as `asapdb-cli plan`
+    /// writes it: the plan's wire version and plan id, the source's close delay, and the
+    /// resource attributes promoted to labels (normalized by
+    /// `prometheus_labels::promoted_resource_attributes`).
+    pub fn new(
+        plan: &InstallablePlan,
+        dag: PhysicalASAPDAG,
+        backend_reads_raw: BTreeMap<String, bool>,
+        capabilities: &SourceCapabilities,
+        promote_resource_attributes: &[String],
+    ) -> Self;
 }
```

`CollectorViewsFile::new` takes the assignment's two fields, not
`SourceAssignment` itself, because the contract may not depend on a planner
stage crate; the CLI passes `assignment.dag` and
`assignment.backend_reads_raw`.

### The data plane

`crates/core/data-plane-server/src/planning.rs` (new) holds the planning
crate's remaining items, unchanged: `DeploymentInputs`, `SqlTable`,
`PlanError`, `plan_workload`, `save_plan`, `save_report`, `load_plan`,
`backend_capabilities` (Q10).

`crates/core/data-plane-server/src/engine.rs`:

```diff
+/// The server's default thread pools on a host with `cores` cores: a quarter of the
+/// cores (at least 1) for ingest shards, a quarter (1 to 4) for close-time workers,
+/// one query worker per core. Moved from `ParallelismInputs::defaults_for_cores`.
+pub struct ServerThreads { pub ingest: u32, pub close_time: u32, pub query: u32 }
+impl ServerThreads { pub fn defaults_for_cores(cores: u32) -> Self; }

 impl EngineOptions {
     /// The parallelism phase's inputs from the flags and the collector-views file.
-    pub(crate) fn parallelism_inputs(&self) -> planner::ParallelismInputs;
+    pub(crate) fn parallelism_inputs(&self) -> asap_planner::ParallelismInputs;
 }
```

The translation, field by field (unchanged values):

| `ParallelismInputs` field | Today's source | After |
|---|---|---|
| `ingest_shards` | `--ingest-threads` (default `defaults_for_cores`) | same flag, default `ServerThreads::defaults_for_cores` |
| `close_time_workers` | `--precompute-threads` | same |
| `query_workers` | `--query-threads` | same |
| `build_as_samples_arrive` | `--precompute-mode push` (the binary's default) | same |
| `share_one_evaluation_results` | not `--no-shared-results` | same |
| `collector_views` → `source_views` | `collector-views.json`'s `dag.roots` | same |

Engine crates change imports only: `common::X` becomes
`asap_executor::planner::plan::parallelism_plan::X` (or the matching
`asap_types` path for the rules) and `common::{InstalledPlan, PlanId,
InstallError}` becomes `asap_installed_plan::…`; `ByCollector` becomes
`BySource` where the ingest engine matches on it.

## The contract move

### Item by item

| Today (ASAPCollector, pinned revision) | After (this repository) |
|---|---|
| `asap-collector-contract/src/capabilities.rs` | `asap-types` `deployment_capabilities/source.rs` (two renames, Q5); its tests move with it |
| `asap-collector-contract/src/views_file.rs` | `crates/core/data-plane/asap-collector-contract/src/views_file.rs`, plus `CollectorViewsFile::new` |
| `asap-collector-contract/src/view_match.rs` | same crate, unchanged |
| `asap-collector-contract/src/state_sequence.rs` | same crate, unchanged |
| `asap-collector-contract/src/exact_state.rs` | same crate, unchanged |
| `asap-collector-otlp/src/metadata.rs` | `asap-collector-contract/src/metadata.rs` (Q4) |
| `asap-collector-otlp/src/prometheus_labels.rs` and `tests/golden/otlp-prometheus-labels.json` | `asap-collector-contract/src/prometheus_labels.rs` and its golden file (Q4) |
| crate `asap-collector-otlp` | removed; `asap-ingest-otlp` depends on `asap-collector-contract` |

Workspace `Cargo.toml` drops both git entries for the ASAPCollector
repository and gains `asap-collector-contract = { path =
"crates/core/data-plane/asap-collector-contract" }`. `Cargo.lock` then
resolves nothing from that repository, and one `asap-types` (the path one)
serves the planner, the data plane and the contract.

Users in this repository and what they import after:

| Crate | Today | After |
|---|---|---|
| `asap-ingest-engine` | contract: `exact_state`, `view_match`, `views_file`, `metadata`, `state_sequence` | same paths |
| `asap-ingest-otlp` | `asap_collector_otlp::{metadata, prometheus_labels}`; contract in tests | `asap_collector_contract::{metadata, prometheus_labels}` |
| `asap-data-plane-server` | contract: `view_match`, `views_file` | same paths |
| `asapdb-cli` | `capabilities::CollectorCapabilities`, `prometheus_labels`, `planner::collector_views` | `asap_planner::{SourceCapabilities, assign_to_source}`, `CollectorViewsFile::new` |
| `asap-integration-tests` | contract: `capabilities`, `view_match`, `views_file`, `metadata`, `state_sequence` | `capabilities` from `asap_planner`; the rest same paths |
| planning crate | contract: `capabilities`, `views_file` | crate deleted; the source phase reads `asap-types` only |

### What changes in ASAPCollector (its own PR)

Every use of the contract and of `CollectorCapabilities` is in
`asap-precompute-rs` (behind its `otap` feature):

| File | Uses | Change |
|---|---|---|
| `Cargo.toml` | `asap-collector-contract` by path, `asap-types` and `asap-executor` by git at the ASAPPlanner revision | the three by git from this repository at one revision `R`: `{ git = "https://github.com/ProjectASAP/ASAPQuery", rev = "R", package = "…" }` |
| `src/otap/capabilities.rs` | builds `CollectorCapabilities`, `CollectorSummary`, `ExecutorCapabilities`, `OperatorCapability`, … | imports from `asap_types::deployment_capabilities::source`; `CollectorCapabilities` → `SourceCapabilities`, `CollectorSummary` → `SourceSummary`; printed JSON unchanged |
| `src/otap/config.rs` | `capabilities::{ParameterRange, SummaryInputKind}` | import path only |
| `src/otap/views_file.rs` | `CollectorCapabilities`, `OperatorCapability`, `ReductionKind`, `SourceKind`, `SummaryInputKind`, `view_metric_name`, `ViewMatchKey`, `CollectorViewsFile` | capability import path and type name; the rest unchanged |
| `src/otap/codec.rs`, `schema.rs`, `view_executor.rs`, `tests/collector_views_e2e.rs` | `metadata`, `prometheus_labels`, `state_sequence`, `exact_state` | unchanged paths |
| `asap-collector-contract/`, `asap-collector-otlp/` | the crates | deleted, with their CI jobs and `.gitignore` lines; README updated |

Version pinning: ASAPCollector pins all three crates at the same revision
`R` of this repository, so Cargo builds one `asap-types`; its
`asap_sketchlib` stays at the revision this repository's workspace pins
(today both pin `c5f78663`). A bump in ASAPCollector is one revision change.
A wire change in this repository (a new `capabilities_version`, a new
`INSTALLABLE_PLAN_WIRE_VERSION`) needs a matching ASAPCollector bump, as
today with the ASAPPlanner revision. This repository's CI check that builds
`asap-planner` and `asap-types` from outside the workspace also builds
`asap-collector-contract`, so the crates ASAPCollector pins build alone.

## Dependency graph

Before (two repositories pinning each other's crates; arrows are
dependencies):

```text
ASAPQuery workspace                         ASAPCollector                    ASAPPlanner
 asapdb-cli, asapdb-server ─▶ planner ─────▶ asap-collector-contract ──────▶ asap-types (git d0f9bb1a)
 data-plane-server ─────────▶ common ─────────────────────────────────────▶ asap-types (git d0f9bb1a)
 ingest-engine ─────────────▶ asap-collector-contract (git b49cacb0)
 ingest-otlp ───────────────▶ asap-collector-otlp (git b49cacb0)
                               asap-precompute-rs ─▶ asap-types, asap-executor (git d0f9bb1a)
```

Once the planner is a path dependency here, the same pins would be a cycle:
ASAPQuery → ASAPCollector's contract → ASAPQuery's `asap-types` (by git),
with a second `asap-types` whose types do not match the path one.

After (one repository; ASAPCollector only depends on it):

```text
crates/core/planner/                          crates/core/data-plane/
 asap-types ◀── asap-source-pushdown            asap-installed-plan ──▶ asap-types
     ▲     ◀── asap-parallelism                 asap-collector-contract ──▶ asap-types
     │     ◀── asap-executor, asap-cost, …      asap-ingest-engine ──▶ asap-executor, asap-installed-plan, asap-collector-contract
     └──────── asap-planner (facade) ──▶ every planner crate
                                                asap-query-engine ──▶ asap-executor, asap-installed-plan
 asap-data-plane-server, asapdb-cli ──▶ asap-planner, asap-collector-contract, asap-installed-plan, engines

ASAPCollector: asap-precompute-rs ──git R──▶ asap-types, asap-executor, asap-collector-contract
```

No planner crate points outside `crates/core/planner/`; the contract points
only at `asap-types`; nothing in this repository points at ASAPCollector.
The `crate_graph` test gets roles `asap-source-pushdown` and
`asap-parallelism` (stage crates), `asap-installed-plan` and
`asap-collector-contract` (each: only `asap-types`), and loses `common` and
`planner`.

## Compatibility

Nothing a user writes or a process reads changes:

| Format | Proof it is unchanged |
|---|---|
| `plan.json` (`InstallablePlan`) | no planner type in it changes; `planning::plan_workload` and `load_plan` move unchanged; `bins/asapdb-cli/tests/{check,client}.rs` plan through the CLI |
| `collector-views.json` | a golden file added first (PR 1): the file the CLI writes for the example above, compared byte for byte after each PR; plus today's `collector_views` tests and `bins/asapdb-cli/tests/check.rs` |
| capabilities JSON (`--print-capabilities`) | the capability tests move with the type (`capabilities_round_trip_through_json`, the refusal tests); `tests/data/collector-capabilities.json` still parses; ASAPCollector's `otap::capabilities` tests compare its printed JSON |
| parallelism | `integration-tests/tests/parallelism/*.txt` and the viewer's `parallelism-example.txt`, `parallelism-example1.timeline.txt`, `parallelism-example.timeline.txt`, `parallelism-example.view.json` unchanged: the viewer maps `BuildTiming::BySource` to its own `BuiltView::ByCollector` and prints "by the collector" as today; the view JSON and the tasks' `reason` strings do not change |
| OTLP labels | `GOLDEN_OTLP_PROMETHEUS_LABELS` and both sides' golden tests move unchanged |
| wire framing | `state_sequence`, `exact_state`, `view_match` tests move unchanged; the collector-view integration tests post the same bytes |

Expected public-API snapshot changes (`scripts/public-api.sh`):

- `crates/common/public-api.txt`: deleted.
- New snapshots: `asap-installed-plan`, `asap-collector-contract` (added
  to the script's list).
- `asap-ingest-engine` and `asap-query-engine`: `&common::plan::InstalledPlan`
  / `common::plan::InstallError` → `asap_installed_plan::InstalledPlan` /
  `InstallError` in `install` and `check`. Paths under
  `asap_collector_contract::` stay.
- `asap-data-plane-server`: adds `planning::*` and
  `engine::ServerThreads`.
- Planner snapshots, if the planner crates have them by then: the facade's
  re-exports and the new `asap-types` items above.

## PR split and order

All after the planner moves into `crates/core/planner/`. Each PR builds and
passes its own tests alone.

1. **Golden collector-views file** (tests only, on today's code): the
   example's `collector-views.json` as written by `asapdb-cli plan`, pinned.
2. **Split `common`** (this document's first step): parallelism plan types
   and shared rules into `asap-types`; `asap-installed-plan`; engines,
   server, planning crate and tests change imports; `common` deleted. Tests:
   engines' unit tests, parallelism snapshots, public-API snapshots.
3. **Capabilities into `asap-types`, contract into this repository**
   (second step, this repository): `deployment_capabilities::source`;
   `crates/core/data-plane/asap-collector-contract/` with `metadata` and
   `prometheus_labels` (Q4); workspace drops the ASAPCollector git
   dependencies. Independent of PR 2. Tests: the moved contract and
   capability tests, `asap-ingest-otlp`, collector-view integration tests,
   golden file.
4. **The source phase**: `asap-source-pushdown` with `assign_to_source`;
   `CollectorViewsFile::new`; the CLI switches; the source tests move to
   `asap-planner-integration-tests` (a stage crate's tests may not call the
   facade to plan a workload). After PR 3. Tests: golden file, moved tests.
5. **The parallelism phase**: `asap-parallelism` with `plan_parallelism` and
   the viewer; `ServerThreads`; server and CLI switch; the planning-based
   tests move to `asap-planner-integration-tests`. After PR 2. Tests:
   parallelism snapshots, viewer snapshots, `viewer.test.js`.
6. **Delete the planning crate**: `planning` module in
   `asap-data-plane-server`, test helper per Q10, `crate_graph` roles. After
   PRs 4 and 5.
7. **ASAPCollector**: depend on this repository at the merge of PR 3 (or
   later); delete its two contract crates. After PR 3 merges.

PRs 4 and 5 can run in parallel; PR 7 can run as soon as PR 3 merges.

## Open questions

Each with the definitions involved, an example, the options and a
recommendation.

### Q1. The resource description: which fields

Today (`planner::parallelism`):

```rust
pub struct ParallelismInputs {
    pub ingest_shards: u32,                 // --ingest-threads
    pub close_time_workers: u32,            // --precompute-threads
    pub build_as_samples_arrive: bool,      // --precompute-mode push
    pub collector_views: BTreeSet<PhysicalASAPNodeId>, // collector-views.json roots
    pub query_workers: u32,                 // --query-threads
    pub share_one_evaluation_results: bool, // not --no-shared-results
}
```

Example: on 16 cores, `{4, 4, true, {1, 7}, 16, true}` gives the plan in the
example. The ingest partition is always by series (`series_id % shards`) and
the query split always by range step; no code chooses another partition.

Options:

- **A. Keep the six fields** in `asap-parallelism::ParallelismInputs`, the
  three thread counts being the resource description, the two booleans the
  data plane's execution switches, the node set the source phase's output
  (renamed `source_views`, Q5). `defaults_for_cores` moves to the server.
- **B. A separate resource type with a partition key**:

  ```rust
  pub struct ResourceDescription {
      pub ingest_threads: u32,
      pub close_time_threads: u32,
      pub query_threads: u32,
      /// Only `BySeries` is implemented for ingest.
      pub ingest_partition_key: PartitionKey,
  }
  pub struct ParallelismInputs {
      pub resources: ResourceDescription,
      pub build_as_samples_arrive: bool,
      pub share_one_evaluation_results: bool,
      pub source_views: BTreeSet<PhysicalASAPNodeId>,
  }
  ```

  `PartitionKey` (`asap_types::ir::operator::mergeability`) has `BySeries`
  and `ByTime`; the phase would refuse `ByTime` for ingest.
- **C. B, with build timing in the resources** (`build_as_samples_arrive`
  inside `ResourceDescription`).

Recommendation: **A**. A partition key with one accepted value is a field
nobody can set; it is added with the first second partitioning, with its
algorithm. Building as samples arrive is not a resource but a data-plane
mode (push pipelines on or off), like sharing; keeping them as named
booleans beside the threads states that without a new type.

### Q2. The facade API: one call or separate functions

```rust
// Option A: one call
pub async fn plan_for_deployment(
    input: UserInput<'_>,
    source: Option<&SourceCapabilities>,
    parallelism: &ParallelismInputs,
) -> Result<(InstallablePlan, SelectedPlanReport, Option<SourceAssignment>, ParallelismPlan), PlanError>;

// Option B: separate functions, each on a selected plan
pub async fn plan_installable(input: UserInput<'_>) -> Result<(InstallablePlan, SelectedPlanReport), PlanError>; // unchanged
pub fn assign_to_source(plan: &InstallablePlan, capabilities: &SourceCapabilities) -> Result<SourceAssignment, InstallablePlanError>;
pub fn plan_parallelism(plan: &InstallablePlan, inputs: &ParallelismInputs) -> Result<ParallelismPlan, ParallelismError>;
```

Example: in the example the three run in three invocations: `plan`
(selection), `plan --plan` (the source phase on a saved plan, with
capabilities printed by the collector), and the server's install (the
parallelism phase with the host's 16 cores, unknown when the plan was
made). With A, the server would re-plan the workload at install, or the CLI
would need the server's threads.

Recommendation: **B**. It matches when each input is known; a caller that
has everything at once calls the three in sequence.

### Q3. `ParallelismPlan` inside `InstallablePlan`, or separate

```rust
pub struct InstallablePlan {           // asap-types, written as plan.json
    pub wire_version: u32,
    pub dag: PhysicalASAPDAG,
    pub query_texts: Vec<String>,
    pub free_variables: Vec<InstalledFreeVariable>,
    // option A: + pub parallelism: Option<ParallelismPlan>,
}
pub struct InstalledPlan {             // asap-installed-plan
    pub id: PlanId,
    pub plan: InstallablePlan,
    pub parallelism: ParallelismPlan,
}
```

Example: one `plan.json` installed on a 16-core host gets 4 shards; on a
4-core host, 1 shard. With A the file would carry one host's answer (and a
new wire version, serde for every parallelism type, and a stale-plan
check).

Options: **A.** a field of `InstallablePlan`; **B.** separate: the phase's
output, held by `InstalledPlan` (today).

Recommendation: **B**. Planning works without a resource description; the
plan file stays byte-identical; `InstalledPlan` already pairs the two.

### Q4. The OTLP label rules: in the contract or in `asap-ingest-otlp`

Items: `prometheus_labels::{GOLDEN_OTLP_PROMETHEUS_LABELS, AttributeValue,
ResourceLabels, promoted_resource_attributes, label_name}` and
`metadata::{PLAN_ID, NODE_ID, VIEW_STATE_KEY, VIEW_SELECTION,
COLLECTOR_INSTANCE_ID, STATE_ATTRIBUTE, VIEW_NAME_INFIX,
view_metric_name}`. Users: ASAPCollector's codec and view executor
(`AttributeValue`, `ResourceLabels`, the keys), this repository's
`asap-ingest-otlp`, `asap-ingest-engine` (keys) and `asapdb-cli`
(`promoted_resource_attributes`).

Example: a point with resource `service.name = "j0"` and attribute
`http.method = "GET"` must be the series `{job="j0", http_method="GET"}` on
both the collector's path and the data plane's raw OTLP path, or the
collector's states key different series than the raw samples; both sides
test the same golden table.

Options:

- **A.** modules `metadata` and `prometheus_labels` of
  `asap-collector-contract`; crate `asap-collector-otlp` removed.
- **B.** keep `asap-collector-otlp` as its own data-plane crate (it has no
  planner types).
- **C.** move them into `asap-ingest-otlp`.

Recommendation: **A**. They are part of the contract (both sides must
agree), and ASAPCollector already imports them as
`asap_collector_contract::{metadata, prometheus_labels}`, so its code does
not change. B's reason (a receiver without planner types) is gone: every
receiver here builds `asap-types` anyway. C would make ASAPCollector depend
on an ingest adapter with its HTTP and gRPC server dependencies.

### Q5. Naming of the phases and their types

The source phase is generic over any source that computes plan nodes
before ingest and declares capabilities; the planner names no downstream
product.

| Today | Recommended | Kept-as-decided alternative |
|---|---|---|
| crate `asap-collector-views` (planned) | `asap-source-pushdown` | `asap-collector-views` |
| `collector_sub_dag` | `assign_to_source` | `collector_sub_dag` |
| `NotOnCollector` (`InputNotOnCollector`) | `NotAssigned` (`InputNotAssigned`) | unchanged |
| `CollectorCapabilities`, `CollectorSummary`, `CAPABILITIES_VERSION` | `SourceCapabilities`, `SourceSummary`, `SOURCE_CAPABILITIES_VERSION` | unchanged |
| `ParallelismInputs::collector_views` | `source_views` | unchanged |
| `BuildTiming::ByCollector` | `BySource` | unchanged |
| crate `asap-parallelism` | `asap-parallelism` | — |

Example: `assign_to_source(&plan, &caps)` returns roots `[1, 7]` for the
example. JSON keys, the capabilities' `capabilities_version`, the viewer's
text ("by the collector", "on the collector") and the tasks' `reason`
strings stay: they are formats.

Recommendation: the "Recommended" column. "Pushdown" is the database term
for computing part of a plan at the data's source. The data plane and the
contract keep "collector" (it is their component).

### Q6. The source phase's output: node set or the file format

Today `collector_sub_dag` returns the file itself:

```rust
pub struct CollectorViewsFile {       // contract
    pub installable_plan_wire_version: u32,   // from the planner's wire version
    pub plan_id: String,                      // plan.dag.plan_id()
    pub backend_reads_raw: BTreeMap<String, bool>, // computed by the phase
    pub window_close_delay_ms: u64,           // copied from the capabilities
    pub promote_resource_attributes: Vec<String>,  // set by the CLI from a flag
    pub dag: PhysicalASAPDAG,                 // computed by the phase
}
```

Options:

- **A.** The phase returns `SourceAssignment { dag, backend_reads_raw,
  not_assigned }` (its computed parts); the contract's
  `CollectorViewsFile::new` adds the four copied fields.
- **B.** The phase returns `CollectorViewsFile`: the file type moves into
  `asap-types` (a wire format of the collector in the planner's types), or
  the phase depends on the contract (forbidden).
- **C.** The phase returns the node set `{1, 7}` only; the data plane
  recomputes the sub-DAG and `backend_reads_raw`.

Example: for the example, A returns roots `[1, 7]`, nodes `[0, 1, 6, 7]`,
edges `(0,1)`, `(6,7)`, `backend_reads_raw` as above and 16 reasons; the
CLI adds wire version 19, plan id `1d627d90…`, 6,000 ms and the promoted
attributes.

Recommendation: **A**. The planner keeps every decision (C would move rule
logic into the data plane), and the file format stays in the contract (B).

### Q7. Thread counts in two planner inputs

`asap_cost::DataPlaneExecution` (inside `CostInputs`, read by Stage 3's
latency and recommended threads) already has
`ingest_threads: Option<u32>`, `precompute_threads: u32`,
`query_threads: u32`, `ingest_work_at_refresh: bool` and
`kept_query_time_results: Option<KeptQueryTimeResults>`. The data plane
fills it from `--cost-inputs` only; `ParallelismInputs` comes from the
server's flags. Example: planning the example with default cost inputs
costs it for 1 precompute and 1 query thread (`ingest_threads` `None`),
while the server parallelizes it over 4, 4 and 16.

Options:

- **A.** Keep both inputs in this migration; a follow-up issue makes the
  data plane fill `DataPlaneExecution`'s threads from the same flags (this
  changes selected plans' costs, so it is not a move).
- **B.** The parallelism phase reads its threads from
  `DataPlaneExecution` (requires `ingest_threads` set, and `asap-cost` as a
  dependency of `asap-parallelism`).

Recommendation: **A**. This migration keeps behavior; the semantics differ
(`ingest_threads: None` means "as many as needed", `kept_query_time_results`
is retention across evaluation times, not single-flight sharing within one).

### Q8. Where the parallelism viewer goes

`parallelism_view(&InstallablePlan, &ParallelismPlan) -> ParallelismView`
(schema `asapdb-parallelism/v1`), its timeline, `legend.json`, `page.html`,
`viewer.js` and `viewer.test.js`. It reads only planner types and
`mergeability`. Used by `asapdb-cli parallelism`.

Options: **A.** module `view` of `asap-parallelism`, re-exported by the
facade; **B.** `tools/planner/` (then `asapdb-cli parallelism` loses its
library, or depends on a tool); **C.** a data-plane crate.

Recommendation: **A**: it describes the phase's output and has no other
user; its snapshots move with it.

### Q9. Where `computes_each_series_alone` and `carries_state_across_windows` go

`crates/core/planner/asap-types/src/ir/operator/mergeability.rs` starts
with `#![warn(clippy::wildcard_enum_match_arm,
clippy::match_wildcard_for_single_variants)]` (a new operator must fail the
build instead of getting a default). Both rules end in a wildcard arm
(`_ => false`, `_ => true`), and CI runs clippy with `-D warnings`.

Options:

- **A.** A sibling module `ir::operator::parallel_execution`, bodies
  unchanged.
- **B.** Inside `mergeability.rs`, every operator listed (same answers; a
  new operator then fails the build until classified).

Recommendation: **A** for the move (no rewritten rule in a move PR); B is a
follow-up if the reviewer wants the exhaustive form.

### Q10. Where the planning crate's remaining items go

`DeploymentInputs`, `SqlTable`, `PlanError`, `plan_workload`, `save_plan`,
`save_report`, `load_plan`, `backend_capabilities` and the test helper
`test_support::one_query_plan(query, raw_data_retained)` (feature
`test-support`, used in the unit tests of `asap-ingest-engine`,
`asap-query-engine` and `asap-data-plane-server`). The engines may use the
facade in tests but not `asap-data-plane-server`.

Options:

- **A.** All into `asap-data-plane-server::planning`; each engine's tests
  get a ~20-line helper over `asap_planner::plan_installable` with
  `DeploymentCapabilities { raw_data_retained, final_query_results_cached:
  true, ..Default::default() }` (two copies of the capability literal).
- **B.** As A, but `backend_capabilities()` (only `asap-types` data) moves to
  `asap-installed-plan`, so the engine helpers share it; the helpers stay
  per engine.
- **C.** Keep a small data-plane crate for planning I/O that engines may
  dev-depend on (a crate the target layout does not have).

Recommendation: **B**: one statement of what this data plane executes,
reachable from the engines, and no new crate.
