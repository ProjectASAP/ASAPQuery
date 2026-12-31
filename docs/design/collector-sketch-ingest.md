# Design: plan sub-DAGs precomputed in the collector (v1: leaf sketch views)

Status: proposal, for review. Decisions are recorded at the end.

## Audience and context

This document is for developers of the backend and of ASAPCollector-public,
the collector built on OTAP Dataflow (OpenTelemetry Arrow's dataflow engine)
whose `asap_sketches` processor builds windowed sketches at the edge. It
decides which part of a plan the collector runs, how it is told, and how
the backend ingests what it sends, so that the backend stores and answers
the results as if its own precompute had built them. The rule is general:
the collector runs the largest bottom-up sub-DAG of the plan that its
declared capabilities and data partition allow. v1 implements it for
today's collector, whose capabilities make that sub-DAG a leaf view.

Today every sample travels raw to the backend: the collector (or the
application) sends OTLP or Remote Write, and the backend's precompute builds
every view. A leaf view such as "a DDSketch per series per 5 s tumbling
window" folds the samples of one series and one window into one state, and
the collector can build exactly that state before the network. For a series
sampled at 10 Hz, 50 samples become one state. When no other reader needs a
metric's raw samples, the collector stops sending them to the backend.

The collector is told what to build in the planner's own terms: the
control plane sends the collector's sub-DAG of the installed ASAPPlanner
plan and the nodes whose results leave it, and the collector depends on ASAPPlanner's types crate to
read it. Collector view states travel in exactly the OTAP structure of raw
samples: the same Schema, Dictionary and Record tiers, with the same
Dictionary entries; only the Record content differs (a window state instead
of a sample). The view identity (plan id, node id, the planner's **view
state key** and the view's selection) is Schema-level metric metadata, so every state names its view
through its metric.

Terms, as in ASAPPlanner (`asap-types`):

- **Plan**: the `InstallablePlan` the control plane writes: `wire_version`,
  `dag: PhysicalASAPDAG` (`nodes`, `edges`, `roots`, `scalar_roots`) and
  `query_texts`. **Plan id**: `PhysicalASAPDAG::plan_id()`, a content hash
  of the DAG (equal DAGs, equal ids).
- **View**: a materialized node of the plan, as `PhysicalASAPDAG::materialized_views()`
  returns it (`MaterializedView`). Within one installed plan a view is
  `(plan_id, node_id)`.
- **View state key**: `MaterializedView::view_state_key()`, what the
  view's stored state is:

  ```rust
  pub struct ViewStateKey {
      pub definition_id: String,          // what is computed (view_coverage.definition_id)
      pub window: Option<ViewWindow>,     // ViewWindow::Tumbling { width_ms } for a chain
      pub logical_properties: LogicalProperties, // θ, e.g. {"parameters": {"DDSketch": {"alpha": 0.05}}}
  }
  ```

  Refresh mode, retention and storage medium are not in the key.
- **View match key**: `(view state key, selection)`, the contract's
  `ViewMatchKey::of_view`. The selection is the view's coverage selection
  (`ViewCoverage::selection`, a `Vec<SelectionBox>`). A store keys states
  by (view state key, concrete selection), and two views that differ only
  by a label matcher (`data{job="a"}`, `data{job="b"}`) share one key. For
  a collector view (a tumbling chain over a `Scan`) the coverage selection
  holds only label constraints, so it is the concrete selection.
- **View identity**: `(plan_id, node_id, view match key)`, what a collector
  state carries. The match key finds the installed view: it depends only on
  the view node, so it is stable across plans, and a collector still on an
  earlier plan keeps feeding the views the installed plan kept. `plan_id`
  and `node_id` are logged only.
- **Collector sub-DAG**: the nodes of the installed plan assigned to the
  collector (§1) and the edges between them, as a `PhysicalASAPDAG` whose
  `roots` are the collector views.
- **Cut edge**: an edge whose producer is in the collector sub-DAG and whose
  consumer is not. Its producer is a **root** of the sub-DAG.
- **Leaf view**: a view whose only inputs, down to a raw `Scan`, are
  per-series filters; v1's collector sub-DAGs are leaf views.
- **Tumbling window**: a window of fixed width `w` on multiples of `w`; the
  window ending at `e` covers `(e − w, e]`.
- **State**: the summary of one series in one window; a sketch state is
  `asap_sketchlib`'s ASAPv1 bytes, an exact accumulator's is framed (§1).
- **Collector view**: a root of the collector sub-DAG that is not a
  `Scan`: a materialized view the collector builds instead of the backend;
  the backend only stores and reads it. A cut `Scan` is the raw path.

Scope:

- The design needs the planner's view state key and plan id, which are on
  the planner's main. The remaining prerequisite is the backend's planner
  and `asap_sketchlib` pin bump. It needs no other planner
  change.
- The backend changes in four places: the OTLP ingest adapter (the Record
  branch), new `asap-common` types, the collector-state ingest in precompute, and
  the control plane.
- The collector changes in its own repository: a capabilities command, the
  `asap-types` dependency and a sub-DAG loader, a `collector_views` processor
  that runs the views on the embedded `asap-executor` (§7), view identity in
  metric metadata, the window-boundary, out-of-order and matcher fixes, and a
  `raw_forward` processor.

## Components

```text
                      ┌───────────────────────────────── collector ─────────────────────────────────┐
 application ─ OTLP ─▶│ receiver ─┬─▶ collector_views (collector-views.json) ──────────────▶ OTLP exporter│─┐ sketch path
                      │           └─▶ raw_forward (drops metrics with backend_reads_raw = false) ─▶ ...│─┤ raw path
                      └─────────────────────────────────────────────────────────────────────────────┘ │
   collector --print-capabilities ─▶ capabilities.json            ▲ collector-views.json          │
                                               │                      │                               ▼
 workload ─▶ planner ─▶ InstallablePlan ───────┼──────────────────────┼──────▶ data-plane  POST /v1/metrics
              │ (asap-planner)                 ▼                      │         otlp: one walk, Schema + Dictionary decoded once; branch at the Record:
              └─ collector view rule (reads capabilities.json) ───────┘         ├─ point without asap.state ─▶ Point ─▶ IngestEngine::try_ingest
                 (same collector-views.json) ────────────────────────────▶      └─ point with asap.state ─▶ CollectorViewMetric ─▶ collector::view_states_of ─▶ ViewStateBatch
                                                                                    ─▶ InstalledPrecompute::ingest_collector_states ─▶ committer ─▶ asap_storage_engine::ViewStore
```

| Component | Crate or repository | Role |
|---|---|---|
| Capabilities | `asap_types::deployment_capabilities::source::SourceCapabilities` (type); ASAPCollector-public prints them (`asap-collector --print-capabilities`) | Declares, in the planner's vocabulary, what the collector can run and how series are placed on its instances (§1) |
| Collector view rule | the planner's source phase, `crates/core/planner/asap-source-pushdown` (`assign_to_source`) | Assigns nodes of the installed plan to the collector bottom-up against the capabilities and cuts the collector sub-DAG; the only copy of the rule |
| Collector contract | `asap-collector-contract`, `crates/core/data-plane/asap-collector-contract` in this repository; the collector repository builds against it by git revision | What both sides must agree on: the sequence frame (`frame_sequence`/`unframe_sequence`), the metadata keys (`asap.plan_id`, `asap.node_id`, `asap.view_state_key`, `asap.view_selection`, `asap.collector_instance_id`, `asap.state`), `ViewMatchKey`, the view metric name `<metric>.asap_view.<node_id>`, `CollectorViewsFile`, the exact-state header (`[version][kind][record]`), and the OTLP-to-Prometheus label rules (`AttributeValue::label_text`) with their shared golden table. Of the planner it depends on `asap-types` only |
| Collector-views file | `CollectorViewsFile` in the contract crate; written by `asapdb-cli plan --emit-collector-views` (`CollectorViewsFile::new`) | The collector sub-DAG (its roots are the collector views), the plan id, which metrics the backend still reads raw |
| `collector_views` processor | ASAPCollector-public | Config `collector_views: <path>`. Loads the file at start, runs the sub-DAG on the embedded executor (v1: each leaf view's per-series states), writes the view identity into metric metadata (`asap.plan_id`, `asap.node_id`, `asap.view_state_key`, `asap.view_selection`, `asap.collector_instance_id`), exports summary points with `asap.state` |
| `raw_forward` processor | ASAPCollector-public | Config `collector_views: <path>`. Forwards raw samples to the backend, except metrics the file marks `backend_reads_raw: false` |
| OTLP adapter | `crates/adapters/asap-ingest-otlp` | Decodes Schema and Dictionary as for raw samples; a metric whose metadata has a view identity key becomes an `asap_ingest_engine::CollectorViewMetric` (its name, its metadata as label texts, each point's window and `asap.state` bytes by series); never reads what the metadata or the state bytes mean |
| Collector-state ingest | `crates/core/data-plane/asap-ingest-engine` | Reads each view metric's view identity and takes the sequence frame off each state (`collector::view_states_of`, into a `ViewStateBatch`; a bad identity or frame refuses the request), finds the view by its match key (view state key and selection; `plan_id` and `node_id` are carried for logs only), checks the name and window, stages, deduplicates and merges a request's states, commits their windows when the request ends, and merges later states into committed windows within retention (beyond it, drops them). The precompute skip of collector views is an engine option (`IngestOptions::collector`), set from the file by the data plane's `--collector-views` |

**Raw path.** The raw path stays (decision 3) for every metric the backend
still reads raw: a metric is marked `backend_reads_raw: true` when a `Scan`
of it has a consumer outside the collector sub-DAG (a cut edge from the
`Scan`) or runs at query time. A metric whose
only readers are on the collector is marked `false`, and the collector's raw
forward to the backend drops it. When a collector view misses a window (the
collector was down), the query engine reports `NotReady` and the dispatcher
forwards the query to the fallback store, which receives raw samples on its
own path, not through this forward.

### Dependencies

Following the layout rules (an adapter depends on the engine whose boundary it speaks, never on a store):

```text
crate / repository   depends on
-------------------  ------------------------------------------------------
asap-ingest-otlp          + asap-ingest-engine (CollectorViewMetric, SampleBuilder), + asap-collector-contract (the label rules, the metadata and state key names)
asap-ingest-engine        + decoding ASAPv1 through asap-storage-engine's existing codec (persist.rs decode_sketch)
asap-source-pushdown + asap-types (the IR the rule reads, the source capabilities); never asap-collector-contract
asapdb-server        reads CollectorViewsFile from asap-collector-contract
asap-collector-contract  in this repository (crates/core/data-plane/); depends on asap-types only
ASAPCollector-public + asap-types, asap-executor, asap-collector-contract from this repository, pinned at one git rev
```

The OTLP adapter does not decode ASAPv1. The ingest engine decodes each state
into the view's kernel with `storage`'s `decode_sketch`, because the store
holds engine-native states and a second state of one window is merged.
Decoding is not an identity check: θ is already in the key.

`asap-types` brings `serde`, `serde_json`, `thiserror` 2 and
`asap_sketchlib` into the collector build; no frontend or solver
(decision 15). `asap-executor` adds no third-party crate to the lock (§7).

## Algorithm

### 1. Capabilities and the collector view rule (control plane)

The collector declares what it can run, in the planner's own vocabulary;
the backend holds no table of the collector's operators or sketches.
`asap-collector --print-capabilities` prints, for today's collector:

```json
{"capabilities_version": 3,
 "executor": {
   "supported_summaries": [
     {"summary": {"summary_type": "DDSketch", "readouts": []}, "input": "value", "parameters": {"alpha": {"gt": 0, "lt": 1}}},
     {"summary": {"summary_type": "KLL", "readouts": []},      "input": "value", "parameters": {"k": {"ge": 8, "le": 26602}}}],
   "raw_data_retained": false,
   "query_time_results_retained": false,
   "counter_semantics": {"reset_handling": false, "extrapolation": false},
   "state_not_mergeable_across_windows": [],
   "excluded_candidates": []},
 "predicate_ops": ["Eq", "Ne"],
 "exact_accumulators": ["Sum", "Count", "Min", "Max"],
 "operators": [
   {"kind": "Scan", "sources": ["TimeSeries"]},
   {"kind": "Filter"},
   {"kind": "SummaryTumblingWindowChain", "reductions": ["PerEntity"]}],
 "placement": {"partitioned_by": "series"},
 "window_close_delay_ms": 6000}
```

Each capability is stated once. The sketches, with their parameter ranges,
input kind and readouts, are only in `executor.supported_summaries` (only
the sketches the collector's view path builds: DDSketch and KLL); the exact
accumulators only in `exact_accumulators`; the predicates every operator
accepts are only in `predicate_ops`; `operators` lists operator kinds and
the limits that belong to one operator. Version 3 is the first with
`exact_accumulators`; the control plane refuses other versions.

- `executor`: ASAPPlanner's `DeploymentCapabilities`, with its serde
  (`asap_types::deployment_capabilities`), except that the planner's
  `SupportedSummary` (`summary_type` and `readouts`; unchanged, it has no
  field for the rest) is wrapped by the collector's own entry
  `{"summary": <SupportedSummary>, "input": ..., "parameters": ...}`. The
  control plane reads the entries, builds the planner's
  `DeploymentCapabilities` from their `summary` fields, and keeps `input`
  and `parameters` for the rule. `input: "value"`: the summary's `input` is
  `{"item": null, "weight": {"Column": "SampleValue"}}`; `input: "label"`:
  `item` is one label column, and the entry must state the weight
  semantics (count, or the per-key sum of the sample value); until it does,
  the collector view rule requires weight 1 (count) for a label-input sketch
  (decision 27). `parameters` are the ranges the collector's
  config validation enforces; the command prints them from that code, so
  the two cannot drift. `readouts: []` because the collector reads no value
  from a sketch yet; a sketch's readouts are filled when `SummaryEstimate`
  is supported. Today's collector keeps no raw data and no query-time
  result, and has no counter functions.
- `exact_accumulators`: the planner's `ExactKind` names (asap-types serde)
  of the exact accumulators the collector builds per series and window. A
  view of `ExactAggregate(kind, _)` is placed on the collector only if
  `kind` is listed (the one capability check; the `executor` exclusions such
  as `counter_semantics` are not consulted); a missing field lists none.
- `predicate_ops`: `CompareOpKind`s of a label column with a `Utf8` literal
  (PromQL `=`, `!=`; no regular expressions), for every operator that takes
  a predicate: a `Scan`'s `predicates`, a `Filter`'s `pred`, a chain's
  `filter`.
- `operators`: each entry is a planner `OperatorKind`; an operator not
  listed is not run. Its other fields are limits of that operator only:
  `sources` (`Scan`: the source variants), `reductions` (a chain: `Reduction`
  variant names).
- `placement`: how series are partitioned across collector instances.
  `"series"`: all samples of one series reach one instance (a restart or
  handoff may split a window, which the backend merges, §6).
  `{"labels": ["service"]}`: all series with equal values of those labels
  reach one instance.
- `window_close_delay_ms`: the longest time after a window's end before the
  collector emits it: the 5 s wait for points still queued upstream plus the 1 s timer period.
  The backend commits a window when its states arrive (§6), so it does not
  wait this long to commit; it uses the delay, which the control plane
  copies into the collector-views file, to close a stopped collector's
  windows on its clock (§6, Idle close).

The control plane reads the file with `--collector-capabilities <file>`
and refuses a `capabilities_version` it does not know. It assigns nodes of
the installed plan's `dag` to the collector bottom-up from the `Scan`s,
from their planner fields only (no cost comparison, decision 6). A node is
assigned if and only if all of these hold:

1. **Within the capabilities.** Its `OperatorKind` is in `operators` and its
   arguments meet that entry's limits and `predicate_ops`; any summary it
   builds is in `executor.supported_summaries` with its `input` and
   `parameters` in range, and any readout it answers is listed there.
2. **Inputs on the collector.** Every input is a `Scan` of raw data
   (`TimeSeries { metric }`) or a node already assigned.
3. **At ingestion.** It runs at ingestion time (`output_state.timing` is
   `ingestion_time`).
4. **Local to the partition.** It is correct on one instance's data per
   `placement`. Per-series operators (`Scan`, a label `Filter`, a
   `PerEntity` chain) always are. An operator that groups by `G`
   (`Reduce(G)`) is local only if each group lands on one instance: with
   `{"labels": L}`, `L ⊆ G`; with `"series"`, never. A non-local but
   mergeable aggregate is future work (partial aggregation: the collector
   sends a partial state, a backend `SummaryMerge` combines them).
5. **Not order-sensitive.** Its states do not depend on the order of their
   samples. The planner's `SummaryTypeCapability::merge_inputs` decides: an
   exact state is order-sensitive unless its merge takes `Disjoint` or
   `MayOverlap` inputs (a counter's state, `DisjointInTime`, and an instant
   rate's, which has no merge, are). Such a state stays in the backend
   whatever the capabilities declare: the backend computes the window again
   from raw samples when a late one comes, which a collector state cannot
   give. Its metric is read raw (`backend_reads_raw: true`).

The assigned nodes form the maximal collector sub-DAG. Each cut edge's
producer is a root of the sub-DAG: a `Scan` is the raw path (its metric is
`backend_reads_raw: true`); any other root must be a materialized view
whose result has a wire encoding, a state (ASAPv1 for a sketch) or an exact
value. A root that is not a materialized view would have to feed a
backend run at ingestion time, which is future work with partial
aggregation; v1 unassigns it and the nodes above it, and repeats until every
root is a `Scan` or a view.

With today's capabilities the rule gives back the leaf rule: the only
operators are `Scan`, `Filter` and a `PerEntity` chain, and the chain is a
view at ingestion, so each collector view is a leaf view (`Scan`, optional
label `Filter`s, chain), and the `TimeRange`, `SummaryMerge` and
`SummaryEstimate` above it stay in the backend.

**Exact accumulators on the collector.** A view of `ExactAggregate` is a
collector view when its kind is in `exact_accumulators` (today `Sum`,
`Count`, `Min`, `Max`) and rule 5 allows it; a counter's or an instant
rate's state stays in the backend. Its state travels framed (§6, Decode):
`[format_version: u8 = 1][kind: u8][record]`, kind 0 `Sum`, 1 `Count`,
2 `Min`, 3 `Max`, and the record the executor's view layout of one state
(`StateColumn::view_bytes`, pinned to the planner revision both sides
use).

**Moving the cut: one line per operator.** Take `quantile_over_time(0.99,
data[1m])` with the rule unchanged. Today the cut is the chain: the merge of
a minute of windows and the quantile run in the backend. If the collector
supports more, only the capabilities change, and the planner (reading the
same `executor` capabilities) may then put these nodes at ingestion:

```text
n1  SummaryTumblingWindowChain  DDSketch            -> a view today
n2  SummaryMergeWindows         last 60 s, per series  (IngestionTime)
n3  SummaryEstimate Quantile(0.99)                     (IngestionTime)
```

- Add `{"kind": "SummaryMergeWindows"}` to `operators`: n2 meets rule 1, so
  the cut moves up to n2 and the view is the merged state.
- Also set DDSketch's `"readouts": ["Quantile"]` in
  `executor.supported_summaries` and add `{"kind": "SummaryEstimate"}`: n3
  is assigned, the cut moves to n3 and the view is an exact value. The
  statistic is stated once, as the sketch's readout.

No code changes: the rule, the file formats and the views file are the same.
`placement` keeps what is not local in the backend. For `sum by (region)
(quantile_over_time(0.99, data[1m]))` the `Aggregate` over regions needs
`{"kind": "Aggregate"}` listed, and rule 4 then decides: with
`"partitioned_by": "series"` a region's series are on several instances, so
the `sum by (region)` stays on the backend; with `{"labels": ["region"]}`
each region is on one instance and the `Aggregate` is assigned too.

**Known limitation: sparse series.** The rule ignores size. A series with
few samples per window can produce a state larger than its raw samples (a
DDSketch with one sample still carries its header, mapping and bins,
against about 16 bytes for the raw sample). Cost-based choice of collector views is future work; it needs a general
planner capability (costing where a view is built).

**Known limitation: a view that reads a collector view and a raw metric.**
A view that both reads a collector view and scans a raw metric keeps that
metric's raw samples until the collector's first state arrives; only then
does it start from the collector view's windows.

### 2. The collector-views file (control plane)

The control plane copies the collector sub-DAG from the installed `dag`
(nodes unchanged, node ids included, and the edges between them; a `Scan`
that feeds no collector node is left out), sets its `roots` to the
collector views and `scalar_roots = []`. It writes one JSON file, with the planner types'
own serde:

```json
{"installable_plan_wire_version": 17,
 "plan_id": "<PhysicalASAPDAG::plan_id() of the installed plan>",
 "backend_reads_raw": {"data": true, "data_total": true},
 "window_close_delay_ms": 6000,
 "promote_resource_attributes": [],
 "dag": <PhysicalASAPDAG>}
```

- `dag.roots` are the collector views: the backend ingests exactly these
  nodes' results, and nothing else in `dag` leaves the collector.
- When the planner pushes no node to the collector, `dag` is empty (no
  nodes, edges or roots): the file has no collector views, every metric
  is marked `true` in `backend_reads_raw`, and the collector and the data
  plane start with it. A `dag` with nodes but no roots is refused.
- No metric is dropped without a view: both sides refuse a file that marks
  a metric `false` in `backend_reads_raw` when no `Scan` of `dag` reads it
  (`CollectorViewsFile::materialized_views`, the one check both load the
  file with). With an empty `dag`, every metric must be `true`.
- No two views have one match key (view state key and selection): a
  receiver could not tell their states apart, so the same check refuses
  such a file on both sides.
- `backend_reads_raw` lists every metric a `Scan` of the plan reads.
- `window_close_delay_ms` is the capabilities' value, copied unchanged;
  it is required.
  The data plane closes a stopped collector's windows on its clock after
  it plus a skew allowance (§6, Idle close); the collector accepts the
  field and ignores it.
- `promote_resource_attributes` is required: the resource attributes that
  become labels (§4). The control plane writes it from
  `--otlp-promote-resource-attributes a,b`; the collector and the data
  plane's OTLP path read it. The data plane's own
  `--otlp-promote-resource-attributes` serves a raw-only deployment (no
  file); with a file, a flag naming other attributes refuses to start.

The collector loads the file once at start (a plan change is a collector
restart, decision 14). The data plane takes the same file with
`--collector-views`: its `dag.roots` become the
precompute engine's collector-view option (the skip lives in the ingest
engine, not in the data plane), and the engine refuses the file, at start and
on each install, when its `plan_id` differs from the installed plan's. The
engine then compiles each refresh group without the collector sub-DAG's nodes
(and without a `Scan` only they read). The data plane does not check
`installable_plan_wire_version` (the collector does); it takes the metrics it
still reads raw from `backend_reads_raw` (the collector's raw forward uses
the same field), so the two sides cannot disagree. The query engine is unchanged; it reads a collector view
from the store like any other.

### 3. The collector: load, check, build, stamp

At start, with `collector_views: <path>` in its processor config, the
`collector_views` processor:

1. **Loads** the file into the planner types. An `installable_plan_wire_version`
   other than its pinned `asap-types` writes is a load error.
2. **Checks that it can execute the sub-DAG**, and refuses to start,
   naming the node and the first failing field, unless every node and its
   arguments are within the collector's own capabilities (the same table
   `--print-capabilities` prints). In v1 that means each root is a
   `SummaryTumblingWindowChain` over a `Scan` of `TimeSeries { metric }`,
   with only label `Filter`s between them. It does not check *whether* a
   node should be on the collector (timing, placement): that is the control
   plane's rule, written once.
3. **Reads each root's match key** with `materialized_views()` on the sub-DAG
   and `ViewMatchKey::of_view`: it depends only on the view node, so it
   equals the installed plan's.
4. **Builds** each view on the embedded executor (§7): sketch and parameters from θ (an out-of-range
   value is a load error, never replaced by a default), window =
   `ViewWindow::Tumbling.width_ms`, matchers = `__name__ = metric` plus each
   `Scan`, `Filter` and chain-`filter` predicate, one state per series. A series is what it is for the
   raw forward: the received Resource, Scope and point attributes, kept as
   received (no flattening, no label dropping).
5. **Stamps** the view identity: each view is one Metric entry per
   Resource and Scope, whose `metadata` carries `(plan_id, node_id, view state key, view selection, instance id)`
   and whose name is `<metric>.asap_view.<node_id>` (§4). The series'
   Resource, Scope and point attributes are copied unchanged, so the
   Dictionary entries are the raw forward's. `StateEnvelope` carries the
   view identity in place of `agg_id`; the OTAP codec writes it through
   `MetricView::metadata` (empty today) and reads it back, and
   `window_merge` keys series by it.

Lateness is tracked per refresh group, one group per (metric, window width), not
per view: a sample that a view's matchers exclude still moves its group's
watermark, and a sample of a window the group has closed is dropped and
counted. A value that one view's sketch refuses (for example a NaN, or a
value a DDSketch cannot index) is dropped for the whole group, so the views
of a group stay equal on the samples they fold.

`asap_sketches` keeps serving hand-written configs only and does not take
`collector_views`; the file is the only source of truth for `collector_views`.
The pipeline YAML names one `collector_views` node and one `raw_forward`
node and does not change with the plan.

The `raw_forward` processor drops samples of every metric the file marks
`backend_reads_raw: false`, and forwards all others (including metrics the
plan does not read).

### 4. OTAP tiers: Schema, Dictionary, Record

OTAP splits a metrics stream into three tiers by rate of change: **Schema**
(per metric), **Dictionary** (per series), **Record** (per point). For any
collector view (any non-`Scan` root of the collector sub-DAG) the tiers map as:

- **Schema** = the view node's identity: `(plan_id, node_id,
  ViewStateKey)`.
- **Dictionary** = the key columns of the node's `output_schema`. For a
  per-series view they are the series labels, identical to the raw
  samples'; for a view grouped by `G` they would be the `G` labels.
- **Record** = the window and the node's result in it: a state (ASAPv1 for
  a sketch) or an exact value.

v1's views are per-series, so collector view states use exactly the
structure of raw samples; only the Record content differs:

| Tier | Raw samples | Collector view states | `ViewStateBatch` | Backend handling |
|---|---|---|---|---|
| Schema (per metric) | `Metric`: name, type, unit | the source metric's unit and description; name `<metric>.asap_view.<node_id>`, type Summary; `metadata`: `asap.plan_id`, `asap.node_id`, `asap.view_state_key`, `asap.view_selection` (serde JSON text), `asap.collector_instance_id` | `views[]`: `plan_id`, `node_id`, `view_state_key`, `view_selection`, `collector_instance_id` | Find the view by the match key, check the name |
| Dictionary (per series) | Resource + Scope + point attributes → labels | identical: the source samples' Resource, Scope and point attributes, as received | `views[].series[].labels` | The raw path's label function; interned as the raw path interns |
| Record (per point) | `time_unix_nano` + value | window `(start_time_unix_nano, time_unix_nano]`; point attribute `asap.state` (the state bytes behind the record's sequence frame: sequence, full or delta, base) | `series[].states[]`: `window_end_ms`, `state_bytes`, `sequence` | Stage, apply by state sequence, merge, commit (§6, §8) |

**Which view.** A record belongs to its Metric entry, whose metadata
carries the view identity, so every record names its view through its
metric, with no per-record identity attribute. Two views over one source
metric (DDSketch α 0.05 and KLL, or two window widths) are two Metric
entries. A state adds to its point `asap.state`, which holds its place
in its state sequence in a binary frame in front of its state bytes (§8); it is
no label.

**Metric metadata survives the path.** OTLP `Metric.metadata` is
`repeated KeyValue metadata = 12` in the protobuf both sides build
(`opentelemetry-proto` 0.28 in the backend; otel-arrow's pdata protos in
the collector). OTAP Arrow keeps it: the encoder writes `metric.metadata()`
into the `METRIC_ATTRS` table keyed by metric id, and the OTAP-to-OTLP
conversion writes those rows back as field 12. No processor between
`asap_sketches` and the exporter merges metrics.

**Why the name changes.** The proto defines metric metadata as
"non-identifying; consumers SHOULD NOT need to be aware of these
attributes". Two Metric entries `data` that differ only in metadata, with
equal point attributes and window times, are one stream to a consumer that
follows the specification, and a Summary `data` next to the raw gauge `data`
is a type conflict. The view's own name keeps them apart without relying on
metadata: `<metric>.asap_view.<node_id>`. The backend reads identity from
the metadata only, checks the name, and stores the rows under the `Scan`'s
metric (`__name__ = data`), so `$promql_series_identity` is exactly what a
raw sample of that series gets and queries are unaffected. Names containing
`.asap_view.` are reserved.

**Labels.** The backend builds a state's labels with the raw OTLP path's
function, with the Prometheus convention for resource attributes: they are
not copied into labels; `service.name` (prefixed by `service.namespace/`
when set) becomes `job`, `service.instance.id` becomes `instance`, and an
allow-list promotes named resource attributes (Prometheus's
`promote_resource_attributes`): the file's required
`promote_resource_attributes`, which the control plane writes
(`--otlp-promote-resource-attributes a,b`) and the collector and the data
plane's OTLP path both read; without a file, the data plane promotes
what its `--otlp-promote-resource-attributes` names. An
attribute's value is its label text by the contract's
`AttributeValue::label_text` (a string as is; `true`/`false`; an int in
decimal; a double as `f64` `Display`: `1.5`, `2`, `NaN`, `inf`, `-inf`;
bytes as `[1, 2]`; an array, key-value list or no value empty); the golden
table has typed cases. Equal Dictionary entries therefore give equal labels
on both paths.

Where each planner field travels:

| Planner field | Where |
|---|---|
| `PhysicalASAPDAG::plan_id()` | Schema: `asap.plan_id` |
| view node id | Schema: `asap.node_id` and the name suffix |
| `view_coverage.definition_id` | Schema: in `asap.view_state_key` |
| `parameters` (θ) | Schema: the key's `logical_properties` |
| `tumbling_window_width_ms` | Schema: the key's `window`; each window's end in the Record |
| `view_coverage.selection` | Schema: `asap.view_selection`; with the key, it finds the installed view |
| `Scan` `TimeSeries.metric` | Schema: the name prefix; `__name__` of the stored labels |
| `$promql_series_identity` | Dictionary: built by the label function |
| the view's `state` column | Record: `asap.state` |

A chain view's selection carries no time column: its rows are indexed by
`window_end`, and the time part appears only on the `TimeRange` above it.
So the Record's window is exactly the time part the rows add, in
Prometheus's `(t − range, t]` form (§5).

```mermaid
erDiagram
    SCHEMA ||--o{ KEY : keys
    KEY ||--o{ RECORD : records
    SCHEMA{
        plan_id string "PhysicalASAPDAG::plan_id()"
        node_id PhysicalASAPNodeId "the output node (collector view)"
        key ViewStateKey "definition_id, window, logical_properties"
        name string "metric.asap_view.node_id"
        collector_instance_id u64 "asap.collector_instance_id (section 8)"
    }
    KEY{
        labels LabelSet "key columns of output_schema; per-series view: series labels, __name__ = Scan metric"
    }
    RECORD{
        window_end_ms i64 "inclusive; start = end - width"
        state_bytes bytes "asap.state behind its sequence frame: a full or a delta state"
        sequence u64 "sequence frame; 0 for a full, else a delta onto sequence - 1 (section 8)"
    }
```

**Transport.** Over OTLP HTTP each request carries the full Resource,
Scope and point attributes, as for raw samples. Over OTAP Arrow the tiers
are tables joined by native ids (`parent_id`), with dictionary-encoded
strings. Neither needs an ASAP series id or a stream-scoped cache. v1
accepts OTLP HTTP (every collector deployment exports with
`urn:otel:exporter:otlp_http` today, and the backend already serves
`/v1/metrics`); a later OTAP Arrow adapter fills the same `CollectorViewMetric`
(decision 16). A restarted collector sends the same Dictionary entries, so
its states land on the same backend series.

### 5. Window semantics: Prometheus's `(t − range, t]`

Both sides use Prometheus's boundary (decision 4). Prometheus 3.x range
selectors are left-open and right-closed. Its querying documentation
(Range Vector Selectors) says: "The range is a left-open and right-closed
interval, i.e. samples with timestamps coinciding with the left boundary of
the range are excluded from the selection, while samples coinciding with the
right boundary of the range are included in the selection." Its 3.0
migration guide ("Range selectors and lookback exclude samples coinciding
with the left boundary") records the change from the earlier left-closed
form. OTLP's metrics data model uses the same interval for a delta point,
`(start, end]` ("The time interval is inclusive of the end time"). The
planner's selection algebra writes PromQL `m[5m]` the same way: lower
`Excluded(EvaluationTimePlusMs(-300000))`, upper
`Included(EvaluationTimePlusMs(0))`.

- **Backend: already matches.** `asap_storage_engine::window_end` puts a sample at
  `t` in the window ending at `⌈t / w⌉ · w`, so windows are `(e − w, e]`, and
  `ViewInstanceKey::window_ms` is `(start, end]`.
- **Collector: must change.** `WindowState::init_window` and
  `advance_window` put a sample at `t` in `[⌊t / w⌋ · w, ⌊t / w⌋ · w + w)`,
  and `StateEnvelope` documents `window_start_ms` as inclusive and
  `window_end_ms` as exclusive. At 10 Hz with 5 s windows every 50th sample
  lies on a boundary, and the two sides put it in different windows.

The collector change:

1. A sample at `t` belongs to the window ending at `⌈t / w⌉ · w`; a window
   closes when a sample later than its end arrives (`t > end`, not `≥`), or
   on the idle timer as today.
2. A sample is placed by its own timestamp, not into the active window
   (today an out-of-order sample lands in the active window). It goes to its
   own window while that window is open, and is dropped and counted once it
   is closed.
3. `StateEnvelope` and the OTLP point times use `(start, end]`; the
   `sketch.window_start_ms` / `sketch.window_end_ms` attributes are removed.
4. Matchers (name, `=` or `!=`, value; `__name__` for the metric) go to
   `PrecomputeConfig::matchers`, which the runtime already evaluates.

### 6. The sketch path in the data plane

`POST /v1/metrics` decodes the request once, in the `asap_ingest_otlp` adapter's one
walk: Resource, Scope and Metric (Schema) and the point attributes
(Dictionary) are read by the raw path's code. The walk branches only at the
Record: a data point with an `asap.state` bytes attribute is a
collector state, every other point a raw sample, as today. A request may
carry both.

A metric whose `metadata` has one of `asap.plan_id`, `asap.node_id`,
`asap.view_state_key`, `asap.view_selection` is a view metric; a state point
under a metric with none of them names no view and is rejected alone and
counted. The adapter groups a view metric's points by labels into a
`CollectorViewMetric`; labels come from the raw path's label function (§4),
without `asap.state`, with `__name__` = the source metric (the name before
`.asap_view.`). The ingest engine's `collector::view_states_of` then reads
each metric's view identity and each state's sequence frame into one
`ViewStateBatch` per request, metrics of one identity being one view; when
the identity is partly present, one of them does not parse, or a frame is
bad, the request is refused (400). The rest of the request is ingested.

The ingest engine then, per view and record:

1. **View.** The match key (view state key and selection) must be that of
   a collector view of the installed plan; otherwise rejected
   (`reason="unknown_view"`: a view the plan no longer has, another θ, or
   another selection). The data plane refuses an install where two collector
   views have equal match keys. `plan_id` and `node_id` are not
   matched: they change with the plan while the match key does not. A series'
   `__name__` must be the view's `Scan` metric; otherwise rejected
   (`reason="name"`).
2. **Window.** `window_end_ms` must be a multiple of the key's width and
   `window_start_ms` must be `window_end_ms − width`; otherwise rejected
   (`reason="window"`).
3. **Series.** Interns the labels into the store's series table, as the raw
   path does, so the row's `$promql_series_identity` is the same canonical
   JSON a raw sample of that series gets.
4. **Decode.** Decodes the state bytes into the view's kernel: ASAPv1 for a
   sketch; for an exact accumulator `[1][kind][record]` (§1), whose version
   must be 1 and kind the view's; failure → rejected (`reason="decode"`). A state that does not merge with the one
   already staged is rejected (`reason="merge"`). A state rejected for its
   name, its bytes or a failed merge leaves its window without its series,
   so that window is marked **incomplete** (§8), as a broken state
   sequence's window is. A state rejected for its window names no window of
   the view and marks nothing.
5. **Stage, dedup, merge, commit**, below.

Every rejection increments `asap_collector_states_rejected_total{node_id,
reason}` (a node id the plan has no collector view for is counted under
`node_id="unknown"`) and logs once per view and reason per minute; the request still
returns 200 with the counts, as the raw OTLP route reports `rejected`.

**Request order.** `POST /v1/metrics` stages a request's states before it
ingests its samples. A request refused with 503 for either is retried whole;
its states are then duplicates and are ignored, so no sample is ingested
twice. States get 503 while the precompute backlog is full, as samples do
once the queues fill.

**Staging and commit.** The engine stages a request's states per
`(view, window)` and, when the request ends, commits each window they
touch through the precompute committer, the same path that commits a
window it built (readers, `RefreshTaskGraph` ordering, persistence and the
memory budget all apply). The request is answered once those windows are
committed, so a window is queryable as soon as its first states arrive:
no extra commit wait (states arrive within a second of the window's end).

- **Duplicates.** While a window is within its view's retention, committed
  or not, the engine keeps, per `(view, series, window)`, each state sequence's
  collector instance id and last applied sequence (§8). A record whose
  `(instance id, sequence)` was already applied is ignored and counted
  (`duplicate`), so a request sent twice merges nothing twice. Two records
  with equal bytes but different sequences are two records.
- **Second states.** A full of a new instance id for a `(view, series, window)`
  is merged into the staged one (sketch merge): a collector that restarted
  inside a window, or two collectors that each saw part of one series.
  Each state sequence covers other samples. A delta is merged only onto its base
  (§8).
- **Late states.** A collector that gets late samples of a window it
  already emitted sends, while the window is within the view's retention,
  a late state: a delta built from the late samples alone, on the same
  view metric, series and window, with the state sequence's next sequence (§8).
  It merges into the window through the later-states path below, and the
  window ends as if every sample had come on time.
- **Later states of a committed window.** States that arrive in a later
  request for a committed window (another series, another collector, or a
  second partial of a series) take the late merge path of raw samples
  (`docs/developer-guide/architecture/data-plane.md`, Ingestion rules): within the view's
  retention they are merged into the committed window, which is replaced
  in the view store and in its file, the change is merged into the windows
  of the groups reading the view, and cached query results that read it
  become stale (`merged_late`). The window so converges to the state one
  request with every state would give.
- **Idle close.** While no state arrives, a view's windows also close on
  the engine's monotonic clock, as decision 5 of the repo layout closes an
  idle raw stream's: once the newest state's window end, plus the time
  since it arrived, passes a window's end by the collector's
  `window_close_delay_ms` from the collector-views file and a 2 s skew
  allowance (6 s + 2 s with today's collector). So a stopped collector's
  windows close too. Nothing closes this way before a
  view's first states.
- **No states.** A window that closes with no state (a feed gap, or a
  stopped collector) is stored
  empty, as the data plane stores an idle window it builds itself, so a
  query over the gap answers from the samples there were; states or
  late states coming later merge into it (decision 20).
- **Order.** A window that gets its first states after a later window of
  its view was committed (a collector lagging more than a window behind
  another) is stored behind the newest, within the view's retention, and
  the windows of the groups reading the view that cover it are computed
  again from the views as they then stand (`merged_late`). States of a
  window past the view's retention are dropped and counted
  (`dropped_late`). A histogram of arrival delay (`end` to arrival) per
  view shows how late states come.

A group of views that reads a collector view closes a window only behind
every group it reads; a view started by no metric starts with the collector
view, and one started earlier skips to the collector view's first window.

**Duplicates do not depend on bytes.** The duplicate check reads the
record's `(instance id, sequence)`, not its bytes: the executor shrinks sealed
states, so two implementations give different bytes for equal states, and
two different late states can have equal bytes (two late samples of equal
value). Neither changes what is applied.

### 7. The collector runs `asap-executor`

The collector embeds ASAPPlanner's `asap-executor` and runs `compile` and
`instantiate` on its sub-DAG, as the backend does on the whole plan
(decision 25). Its capabilities are then the executor's (the same
`DeploymentCapabilities` and operator list), and a state the collector
builds is the state the backend would have built.

**Options.**

- **A (v1, implemented as the `collector_views` processor): a thin
  collector-side driver over the executor's public APIs.** The driver feeds each raw sample into the per-window run, closes a window
  at its end, and encodes the resulting state as ASAPv1. It is small and
  needs nothing from the backend.
- **C (next): the generic streaming driver moves into the executor as a
  public API.** That is the streamed raw input, the per-window run holder,
  the window-end math, and a state-to-ASAPv1 call. The backend keeps
  interning, sharding and routing, watermark policy, commit, persistence,
  the memory budget and metrics; the collector and the backend then share
  one driver.
- **B (rejected): the collector depends on the backend's precompute
  crate.** It needs about ten `pub(crate)` items made public, uses a
  process-wide interner, pulls in storage, `tokio`, `clap` and the full
  `asap-planner` with its solver, and makes the collector a git dependency
  on the backend.

**Spike.** A feasibility spike built option A's driver in the collector
and compared it with the `asap_sketches` processor.

| Measure | Result |
|---|---|
| Lock file | only `asap-executor` added; 0 third-party crates (one `arrow` 58.4, one `asap_sketchlib`) |
| Clean build | +3% wall, +5% CPU |
| Binary size | +4.6% (stripped +4.7%) |
| CPU per sample, 5 samples per window | `asap_sketches` 1298 ns; executor DAG run per second 1546 ns (+19%); per window 1410 ns (+9%); kernel only 1113 ns (-14%) |
| State memory, 10,000 series | 20.8 MB (executor) vs 30.1 MB (`asap_sketches`) |

Correctness, over 120,000 states: the executor's variants are byte-equal to
each other. Against `asap_sketches` the count and the quantiles are the
same, but the bytes differ, because the executor shrinks a sealed state
(typically 69 B against 188 B); shrinking and re-encoding the old
processor's state gives the executor's bytes. The payload is about 2.7x
smaller. The worst relative error is 0.0500, within the sketch's
alpha.

v1 therefore uses option A; the spike was its measure-first part. Partial aggregation (a non-local mergeable
aggregate as collector partial state plus a backend `SummaryMerge`) is
future work on top of it.

### 8. Delta transmission and sequence

ASAPCollector's transmission protocol
(`docs/design_docs/asapcollector/collector-transmission-protocol.md` in
ASAPCollector) defines full and delta summaries, the sender and receiver
state they need, and what happens when a delta's base is missing. This
section maps it onto collector views.

**State sequence.** A state sequence is the sequence of records one collector instance
sends for one `(view, series, window)`. The instance is named by its
**collector instance id**, a random 64-bit number drawn when the collector starts;
a restarted collector has a new instance id and new state sequences. Within a state sequence
the records are numbered 0, 1, 2, …: record 0 is a **full** (the state of
the samples the instance had folded into that window when it sent it) and
every later record is a **delta** on the record before it.

| Reference tier | Required information | Collector views |
|---|---|---|
| Schema | aggregation kind, parameters, encoding, policy | `asap.plan_id`, `asap.node_id`, `asap.view_state_key`, `asap.view_selection` (§4), and `asap.collector_instance_id` (decimal text): one instance id per collector instance, so per view metric |
| Dictionary | series | the received Resource, Scope and point attributes (§4) |
| Record | window, full/delta, payload, collector instance id, sequence, base for deltas | window times and `asap.state`: the sequence frame (kind, sequence, base for deltas) in front of the state bytes (ASAPv1 for a sketch, framed for an exact accumulator) |

A full has sequence 0 and no base; a delta has sequence `n ≥ 1` and base
`n − 1`.

**Sequence frame.** The kind, sequence and base travel in a binary frame in
front of the record's state bytes, in `asap.state`:

```text
[ 0xA1 | flags:u8 (bit 0: delta) | sequence:uleb128
       | base_sequence:uleb128 (deltas only) | state bytes ]
```

`0xA1` is the frame's marker (high nibble `0xA`) and version (low nibble,
1). An ASAPv1 envelope starts with `b'A'` (`0x41`), so a bare ASAPv1 state
is never read as a frame. A full costs 3 bytes (`A1 00 00`), a delta below
sequence 128 costs 4. The collector instance id stays metric metadata: it is the
same for every point of a metric, so it is sent once per metric (about 40
bytes) rather than once per record (a random `u64` is a 10-byte varint);
the frame would be cheaper only for metrics of fewer than about four
records. A record whose `asap.state` is a bare ASAPv1 state (a
collector from before the frame), a frame of another version, unknown
flags, or a kind that does not match its sequence and base, is refused with
the request (400), as a record without `asap.state` is. A later frame
version is a new low nibble; a reader refuses versions it does not know.

On the golden test's on-time states (three messages of 80 DDSketch states,
OTLP protobuf), the state sequence as three point attributes cost 48.7 bytes per
state over no state sequence (215.9 to 264.6 bytes, +22.6%); as the frame plus the
metric's instance id it costs 3.8 (219.7 bytes, +1.8%).

**Example.** The collector, instance id `9241…`, emits the window `(0 s, 5 s]` of
series `{job="a"}` of view 1 three times:

| Record | Kind | Sequence | Base | Payload |
|---|---|---|---|---|
| open-window emission at 2 s | full | 0 | – | state of the samples in `(0 s, 2 s]` |
| emission at close, 5 s | delta | 1 | 0 | state of the samples in `(2 s, 5 s]` |
| late state, 7 s (late sample at 4.5 s) | delta | 2 | 1 | state of that sample |

**What a delta holds.** A delta is the state of the samples the state sequence
folded since its previous record, in the view's own ASAPv1 encoding, and
the receiver applies it with the view kernel's merge. The collector keeps
no closed window's state to diff against: each emission finishes the window's
current run, and the next sample starts a new one.

- **DDSketch.** A DDSketch of the new samples is exactly their bucket-count
  increments (the zero count included), and DDSketch merge adds bucket
  counts. A full plus its deltas is therefore the DDSketch of all the
  window's samples, byte-equal once encoded.
- **KLL.** The reference protocol sends KLL as full states in its MVP,
  because KLL has no compact, order-independent diff. Collector views
  depart from it here (decision 33): a KLL delta is a KLL sketch of the
  new samples alone, a partial sketch, and the receiver merges it. The
  reference protocol document is unchanged; this section records the
  departure. KLL is fully mergeable: the merge of
  sketches of disjoint sample sets is a sketch of their union with the same
  rank-error bound, whatever the order and shape of the merges. A full plus
  its deltas is therefore not byte-equal to the KLL the collector would
  have sent at close, but its quantiles are within the view's bound. The
  alternative, a full KLL replacing the state sequence at each emission, would
  make the collector keep every closed window's KLL for the view's
  retention (to resend it with a late state), and the backend keep each
  state sequence's state apart from the others of its series and window (to
  replace one state sequence when a series' window has states from several
  instance ids). Both cost memory on both sides for no accuracy gain, and the
  receiver would need a second apply rule.

**When the collector emits.**

- **At close** (the default, as today): a window's first emission is at
  its close, a full with sequence 0. With no late samples, every state sequence is
  that one full: the on-time records are today's, plus the three
  attributes and the instance id.
- **Open windows** (collector option `open_window_emit_interval_ms`, off by
  default): every interval, the collector also emits each open window that
  folded samples since its last emission. A window's first emission is a
  full, the later ones and the one at close are deltas. The backend commits
  the window on the first record (§6), so a query sees the window's samples
  up to the last emission; the final answer equals the one emission at
  close would give (byte-equal for DDSketch, within the bound for KLL).
- **Late states**: a late sample of a window still within retention is a
  delta of that window's state sequence, with its next sequence. The collector
  keeps each window's next sequence per series while the window is within
  the view's retention.

**Receiver rules.** The backend keeps, per `(view, series, window)` while
the window is within retention, each state sequence's instance id and last applied
sequence (per committed window one list sorted by series, 24 bytes per
state sequence; the states themselves are only the window's merged ones).

**State sequence horizon.** The collector sends a late state for any window
within the view's `retention_ms`, counted back from its newest window, and
keeps each window's next sequence as long. So the latest time it may still
send for a window is bounded only by the retention, and the backend keeps
a window's state sequences for the whole retention too; dropping them sooner would
apply a late state's delta with no base (held, then incomplete) or a
repeated full twice. A state of a window past retention is dropped
(`dropped_late`) before any state sequence rule. For a record of instance id `e` and sequence `n`:

| Record | State sequence `e` | Outcome |
|---|---|---|
| full, `n = 0` | none | a new state sequence; merged into the window (staged, or the late merge path once committed) |
| any | last applied ≥ `n` | duplicate: ignored and counted (`duplicate`) |
| delta, base `n − 1` | last applied = `n − 1` | applied: merged into the window |
| delta | none (its full has not come: a new instance id, or a backend restart) | **held** for its base |
| delta | last applied < `n − 1` (its base has not come) | **held** for its base |
| held delta, closed window | its base not applied | window **incomplete** until its held records apply within retention |

A delta is never merged onto a plausible base of another instance id or sequence.

**Held records.** A collector may export concurrently (several requests
in flight, and retries), so a state sequence's records can arrive out of order. A
delta whose base has not been applied is held, per state sequence and sequence,
and is applied as soon as its base is, followed by the records held after
it. A repeat of a held record is a duplicate. While a window is open, a
query of it answers from the records applied so far, as for any open
window. A closed window with a held record answers without that record,
so it is marked **incomplete**: when the window closes with a record held,
or when a record is held for a window already closed. The held records
stay until their window leaves retention (then they are dropped,
`dropped_late`). A base that comes later (a collector retrying it) is
applied with the records held after it, and once no record of the window
is held, the window is **repaired**: its mark is taken back after its
late states merge, and so are the marks of the windows built from it,
each once its change is stored. A window built from it that was not
stored (it closed while the window it reads was marked, so its run
failed) is computed whole from the views as they now stand when its runs
read views alone; otherwise it stays not stored, and a query reading it
is refused as for any window not stored. So a repaired window answers as
if each base had come in order.

The held records of every collector instance together count at most
64 MiB: each counts its encoded state plus 1 KiB for its place in the held
maps. 64 MiB holds over 20,000 DDSketch α 0.05 records (a state takes
about 2.1 KB in memory, less encoded), so two requests of 10,000 series'
deltas whose fulls are all late, and the cap bounds larger summaries
(KLL) and restarted collectors, which come with new instance ids, alike.
A decoded state may take a few times its encoding, so held memory is a
small multiple of the cap. A record past the cap is dropped, as one whose
base never comes, and its window is marked incomplete for good. While the
cap is reached, every record that comes before its base is dropped and
its window marked for good, until held records apply or leave retention.
Held records live in memory only;
the marks are written to the view files, so a window closed with a held
record is read back incomplete after a restart, and the deltas that come
after a restart are held until their windows leave retention.

**Incomplete windows.** A `(view, series, window)` whose state sequence broke
makes the view's window **incomplete**: the backend marks it, and the
windows built from it (the windows of the groups reading the view that
cover it), in the view store, and writes the marks to the view files
(decision 30), so a restarted backend reads the window back incomplete. A query run reading an incomplete window
fails as one reading a window not stored (`NotReady`), so the dispatcher
forwards the query to the fallback store and no plausible result is
returned from the plan. Cached results that read the window become stale.
A mark for a lost or rejected state stays until the window leaves the
view's retention; later records of the window are no longer applied, since
none can clear it. A mark for a held record stays until the window's held
records apply (repaired, above). The store counts each window's marks, and
a repair takes back as many as the marks for held records it repairs: two
repairs of one window, in one ingest pass or merged in one late merge,
take back two. The view
files keep no repair: a restarted backend reads a repaired window back
incomplete, refused rather than answered low. Each record dropped for a
broken state sequence (held past the cap, held for a window marked for
good, or coming for one) is counted `incomplete`; a record held is
counted `held` when it is held.

**Resynchronization.** The reference protocol resynchronizes a broken
state sequence with a full checkpoint. Collector views have no channel from the
backend back to the processor: `collector_views` acknowledges its input
upstream when it receives it and never sees the exporter's reply, and the
OTLP reply's partial success is not delivered to processors. So the
collector sends a full checkpoint at these points, and no other:

1. **Every window.** Each window's state sequence starts with a full, so a lost
   record breaks at most one `(view, series, window)`; the next window is
   complete again.
2. **Every restart.** A restarted collector has a new instance id, and its first
   record of every window it emits is a full. Its state sequences are new ones:
   they merge with those of the previous instance id (each covers other samples),
   and a delta of the new instance id whose full was lost is incomplete, never
   applied to the previous instance id's state.

**Delivery.** v1 delivery is at-least-once: the collector's OTLP exporter
retries a request that failed (a timeout, a 5xx or 429 reply) and the
backend drops the repeats by `(instance id, sequence)`; the held records
hold a retried request's successors until it arrives. The backend never asks
the collector for a full state: there is no resync request (decision 32).

A broken state sequence is not repaired: the samples of the lost record are not
anywhere the backend can read. The window stays incomplete and its queries
are forwarded until it leaves retention, also across a backend restart. A
feedback channel (the backend asks for a full and the collector resends
the window's whole state) would need the collector to keep each window's
state for the view's retention; it is future work.

**Composition with the other paths.** A full of a window the idle clock
closed empty (§6, No states) is a new state sequence and merges in through the
late merge path; a delta for it with no full is held, and its window is
incomplete until a full comes. A
window stored behind the newest (§6, Order) keeps its state sequences like any
other. States past retention are dropped (`dropped_late`) before any
state sequence rule.

## Code interface

### `crates/core/data-plane/asap-ingest-engine` (`asap_ingest_engine::collector`): view metrics

```rust
/// A view metric of one OTLP request as the adapter decoded it as OTLP:
/// what the OTLP adapter hands the ingest engine, which owns it.
pub struct CollectorViewMetric<Series> {
    pub name: String,
    /// The metric's metadata, key and value as label text.
    pub metadata: Vec<(String, String)>,
    pub series: Vec<CollectorPointSeries<Series>>,
}
pub struct CollectorPointSeries<Series> { pub series: Series, pub points: Vec<CollectorStatePoint> }
/// One point's window and its `asap.state` bytes, sequence frame included.
pub struct CollectorStatePoint { pub window_start_ms: i64, pub window_end_ms: i64, pub framed_state: Vec<u8> }
```

### `crates/core/data-plane/asap-ingest-engine` (`asap_ingest_engine::collector`): view states

```rust
use asap_types::plan::materialized_view::ViewStateKey;
use asap_types::plan::PhysicalASAPNodeId;

/// The view metrics' identities and states read
/// (`view_states_of(Vec<CollectorViewMetric<Series>>) -> Result<ViewStateBatch<Series>, ViewIdentityError>`).
/// Nested as the OTAP tiers (Schema → Dictionary → Record). Never data
/// between operators.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct ViewStateBatch {
    pub views: Vec<CollectorViewStates>,
}

/// One collector view's states (Schema tier: the Metric's metadata).
#[derive(Debug, Clone, PartialEq)]
pub struct CollectorViewStates {
    /// `PhysicalASAPDAG::plan_id()` of the plan the collector loaded.
    pub plan_id: String,
    pub node_id: PhysicalASAPNodeId,
    pub view_state_key: ViewStateKey,
    /// The view's coverage selection (`asap.view_selection`); with the key,
    /// what finds the installed view.
    pub view_selection: Vec<SelectionBox>,
    /// `asap.collector_instance_id`: the collector instance that sent the states (§8).
    pub collector_instance_id: u64,
    pub series: Vec<CollectorSeriesStates>,
}

/// One series' states (Dictionary tier).
#[derive(Debug, Clone, PartialEq)]
pub struct CollectorSeriesStates {
    /// Built by the raw OTLP path's label function; `__name__` is the
    /// source metric.
    pub labels: LabelSet,
    pub states: Vec<WindowState>,
}

/// One state in one window `(window_end_ms − width, window_end_ms]` (Record tier).
#[derive(Debug, Clone, PartialEq)]
pub struct WindowState {
    /// A state whose start is not `window_end_ms − width` is rejected.
    pub window_start_ms: i64,
    pub window_end_ms: i64,
    /// ASAPv1 bytes for a sketch, `[1][kind][record]` for an exact
    /// accumulator (§1): a full state, or a delta's state of the samples
    /// since its base (§8).
    pub state_bytes: Vec<u8>,
    /// Its place in its state sequence (sequence frame): 0 for a full,
    /// else a delta onto record `sequence − 1`.
    pub sequence: u64,
}
```

`CollectorViewsFile` is in the contract crate (`asap_collector_contract::views_file`): `installable_plan_wire_version`, `plan_id`, `backend_reads_raw` (per metric a `Scan` reads: whether a node off the collector, or a query-time `Scan`, still reads its raw samples), `window_close_delay_ms` (the capabilities' value, copied: the data plane closes a stopped collector's windows after it plus a skew allowance) `promote_resource_attributes` (the resource attributes promoted to labels, §4) and `dag`, the collector sub-DAG whose `roots` are the collector views.

`asap_storage_engine::ViewStore` gains the incomplete marks (§8): `mark_incomplete(view,
end_ms)` adds a mark, `unmark_incomplete(view, end_ms)` takes one back (a
repaired window), and a read of a range holding a window with a mark fails
as a read of a missing window does. The view files keep them (decision 30): a record head
lists the views whose window it marks incomplete, and a record may hold
marks alone; `ViewFiles::mark_incomplete(group, range_ms, views)` appends
one per retention, and `ViewFiles::index` collects them for the restarted
store.

```rust
pub(crate) struct RecordHead {
    // ... start_ms, end_ms, texts, grids, views, revision ...
    /// Views whose window `(start_ms, end_ms]` is incomplete.
    pub incomplete: Vec<PhysicalASAPNodeId>,
}
/// 6: record heads carry incomplete marks (7: the header also names the
/// executor's state format; older segments are set aside).
pub(crate) const FORMAT_VERSION: u32 = 7;
```

The sequence frame is the contract's `frame_sequence(sequence,
state_bytes)` and `unframe_sequence(bytes) -> Result<(sequence,
state_bytes), String>`.
`CollectorViewOptions` gains `close_wait_ms`, the file's
`window_close_delay_ms` plus the 2 s skew allowance (the idle close), and `backend_reads_raw`, the file's metrics marked `true`.

### `crates/core/data-plane/asap-ingest-engine` (`asap_ingest_engine::collector`)

```rust
/// What happened to a batch's states.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CollectorStateIngestReport {
    /// By reason: `unknown_view`, `name`, `window`, `decode`, `merge`. The
    /// other outcomes (staged, duplicate, merged, held, ...) are counted
    /// only in `asap_collector_states_total`.
    pub rejected: BTreeMap<&'static str, u64>,
}

impl InstalledPrecompute {
    /// Checks, stages or merges each record; `Busy` (503) while the
    /// precompute backlog is full. A method, not a trait: a trait is added
    /// with its second implementation, and there is one.
    pub async fn ingest_collector_states(&self, batch: ViewStateBatch)
        -> Result<CollectorStateIngestReport, IngestError>;
}
```

### `crates/adapters/asap-ingest-otlp`

```rust
/// A decoded request: raw samples and collector states, from one walk.
pub struct Decoded<S, Series> {
    pub samples: Vec<S>,
    /// Points refused: DELTA sums and `state_points_without_view`.
    pub rejected_points: u64,
    /// Of those, `asap.state` points under a metric with no view metadata.
    pub state_points_without_view: u64,
    pub view_metrics: Vec<CollectorViewMetric<Series>>,
}

impl<B: SampleBuilder> Decoder<B> {
    pub fn decode(&mut self, body: &[u8], content_encoding: Option<&str>,
                  options: &LabelOptions, limits: &Limits)
        -> Result<Decoded<B::Sample>, OtlpError>;
}

pub enum OtlpError {
    // ... existing variants ...
    /// A view identity that is partly present, does not parse, or is
    /// inconsistent (a full is sequence 0, a delta's base is its sequence
    /// less one); the whole request is refused (400).
    #[error("metric {metric}: view identity: {reason}")]
    ViewIdentity { metric: String, reason: String },
}
```

A state point under a metric with no view metadata at all is rejected alone
and counted in `rejected_points` and `state_points_without_view`; the rest of
the request is ingested.

The raw points' label function is the one states use, and it follows the
resource-attribute convention of §4. The raw decoder's skip list of sketch
payload attributes learns `asap.state`, which now selects the Record
branch.

### The collector view rule: the planner's source phase

The rule is the planner's source phase after plan selection,
`asap_source_pushdown::assign_to_source` (re-exported by `asap-planner`): it
reads the capabilities as `asap_types::deployment_capabilities::source::SourceCapabilities`
(the JSON `asap-collector --print-capabilities` prints) and returns the
source's sub-DAG, the metrics still read raw and why each other node is not
assigned (`NotAssigned`). `asapdb-cli plan` writes the file from it with the
contract's `CollectorViewsFile::new`.

```rust
pub fn assign_to_source(
    plan: &InstallablePlan,
    capabilities: &SourceCapabilities,
) -> Result<SourceAssignment, InstallablePlanError>;

pub struct SourceAssignment {
    pub dag: PhysicalASAPDAG,
    pub backend_reads_raw: BTreeMap<String, bool>,
    pub not_assigned: Vec<(PhysicalASAPNodeId, NotAssigned)>,
}

pub enum NotAssigned {
    NotInCapabilities(String),
    InputNotAssigned,
    NotAtIngestion,
    NotLocalToPartition,
    /// v1: a node whose output leaves the source that is not a
    /// materialized view, or a node above one.
    RootNotAView,
    /// Its states depend on the order of their samples (a counter's, an
    /// instant rate's); the data plane computes it from raw samples.
    OrderSensitive,
}
```

CLI:
`asapdb-cli plan --plan <plan.json> --collector-capabilities
<capabilities.json> --emit-collector-views <collector-views.json>`; the data plane takes
`--collector-views <collector-views.json>` and, once started, saves it in
`--view-dir`, where a restart with other collector views finds the
previous file (decision 14).

## Worked example: q01

The query, from the benchmark set: `quantile_over_time(0.99, data[1m])`,
evaluated every 5 s, 10 samples/s per series, with a 5 % relative error
target. The plan the planner selects has, for q01:

```text
n0  Scan data                     (IngestionTime, None)                 shared with q02 and q03's chains
n1  SummaryTumblingWindowChain    (IngestionTime, AcrossEvaluations)    DDSketch α 0.05, PerEntity, 5 000 ms, retention 60 s
n2  TimeRange 60s                 (QueryTime)                           reads n1's windows in (T − 60 s, T]
n3  SummaryMerge                  (QueryTime)                           merges them per series
n4  SummaryEstimate Quantile(q=0.99)
n5  Project                       (root)
```

n0 and n1 are assigned (n0 a raw `Scan`; n1 a `PerEntity` chain within
the capabilities, at ingestion); n2 runs at query time, so the edge n1 → n2
is cut and n1 is the one root. n0 also feeds q02's and q03's chains,
which are not in the capabilities, so the edges from n0 to them are cut
too and `data` stays raw. The sub-DAG in `collector-views.json` (schemas
shortened to their field names; the file carries them in full):

```json
{"installable_plan_wire_version": 17, "plan_id": "…",
 "backend_reads_raw": {"data": true, "data_total": true},
 "window_close_delay_ms": 6000,
 "promote_resource_attributes": [],
 "dag": {
  "nodes": [
    {"id": 0,
     "payload": {"NonASAP": {"Scan": {
       "source": {"TimeSeries": {"metric": "data"}},
       "predicates": [],
       "schema": {"fields": ["ts", "value", "$promql_series_identity"], "...": "..."}}}},
     "output_state": {"timing": "ingestion_time", "primitive": "Raw"},
     "lifetime": "None",
     "output_schema": {"...": "..."}},
    {"id": 1,
     "payload": {"ASAP": {"SummaryTumblingWindowChain": {
       "child": 0,
       "summary_type": {"Sketch": "DDSketch"},
       "input": {"item": null, "weight": {"Column": "SampleValue"}},
       "reduction": "PerEntity",
       "filter": null,
       "tumbling_window_width_ms": 5000}}},
     "output_state": {"timing": "ingestion_time", "primitive": "SummaryState"},
     "lifetime": {"AcrossEvaluations": "Memory"},
     "parameters": {"DDSketch": {"alpha": 0.05}},
     "output_schema": {"fields": ["window_end", "state", "$promql_series_identity"], "...": "..."},
     "retention_ms": 60000,
     "view_coverage": {
       "definition_id": "5597d603bdf9f1a148d7c7e5344c1a97",
       "selection": [{"columns": []}]}}],
  "edges": [{"producer": 0, "consumer": 1, "role": "Input",
             "intermediate_schema": {"...": "..."},
             "data_state": {"timing": "ingestion_time", "primitive": "Raw"},
             "grouping": "NotApplicable", "window": "NotApplicable"}],
  "roots": [1],
  "scalar_roots": []}}
```

n1's selection is `[{"columns":[]}]`, and its view state key is `{"definition_id":
"5597d603bdf9f1a148d7c7e5344c1a97", "window": {"tumbling": {"width_ms":
5000}}, "logical_properties": {"parameters": {"DDSketch": {"alpha":
0.05}}}}`. The collector maps it to DDSketch with `relative_accuracy =
0.05`, 5 s windows `(e − 5 s, e]`, matcher `__name__ = "data"`, one state
per series. Its pipeline config names only the file:

```yaml
sketch:
  type: urn:asap:processor:asap_sketches
  config:
    collector_views: /etc/asap/collector-views.json
```

For one series, received with Resource `service.name = "j0"` and point
attributes `region="r0"`, `service="s0"`, `label_0="l0"`, the collector
folds the 50 samples with timestamps in `(T − 5 s, T]` into one DDSketch and
exports, under the same Resource and Scope as the raw samples (OTLP JSON,
shortened):

```json
{"name": "data.asap_view.1",
 "unit": "",
 "metadata": [
   {"key": "asap.plan_id",        "value": {"stringValue": "…"}},
   {"key": "asap.node_id",        "value": {"intValue": "1"}},
   {"key": "asap.view_state_key", "value": {"stringValue":
     "{\"definition_id\":\"5597d603bdf9f1a148d7c7e5344c1a97\",\"window\":{\"tumbling\":{\"width_ms\":5000}},\"logical_properties\":{\"parameters\":{\"DDSketch\":{\"alpha\":0.05}}}}"}},
   {"key": "asap.view_selection", "value": {"stringValue": "[{\"columns\":[]}]"}},
   {"key": "asap.collector_instance_id", "value": {"stringValue": "…"}}],
 "summary": {"dataPoints": [{
   "attributes": [
     {"key": "region",          "value": {"stringValue": "r0"}},
     {"key": "service",         "value": {"stringValue": "s0"}},
     {"key": "label_0",         "value": {"stringValue": "l0"}},
     {"key": "asap.state", "value": {"bytesValue": "<ASAPv1 bytes>"}}],
   "startTimeUnixNano": "<T − 5 s>",
   "timeUnixNano": "<T>",
   "count": "50"}]}}
```

The Resource, Scope and the first three point attributes are exactly the
raw samples'; the labels are `data{job="j0",region="r0",service="s0",label_0="l0"}`
on both paths.

The adapter makes one `CollectorViewMetric` (its metadata, one series with
those labels, one point `(T, framed bytes)`); the ingest engine reads it
into one `ViewStateBatch` with one `CollectorViewStates` (plan id, node 1,
n1's key), one series and one record `(T, bytes, 50)`. The backend finds n1 by its match key, checks the
name, checks that `T` is a multiple of 5 s, interns the labels, decodes the
state and stages it; when the request ends it commits the window. It
keeps exactly what its own precompute keeps for n1: per series, one
DDSketch state per 5 s window, for 60 s (12 windows). At evaluation time
`T`, q01 runs at query time as before: n2 selects the 12 windows ending in
`(T − 60 s, T]`, n3 merges them per series, n4 reads the 0.99 quantile. The
backend no longer runs n1. `data`'s raw samples still arrive, because n0
also feeds q02's and q03's chains (`backend_reads_raw.data = true`).

## The benchmark queries

All five are evaluated every 5 s over 1 m ranges; the planner builds each
one's leaf as a 5 s tumbling chain over its `Scan`:

| Query | Leaf view (summary type, reduction) | Collector view | Why |
|---|---|---|---|
| q01 `quantile_over_time(0.99, data[1m])` | `Sketch: DDSketch` α 0.05, `PerEntity` | yes | passes every rule |
| q02 `max_over_time(data[1m])` | `ExactAggregate: Max`, `PerEntity` | no | not in the capabilities |
| q03 `sum_over_time(data[1m])` | `ExactAggregate: Sum`, `PerEntity` | no | not in the capabilities |
| q04 `rate(data_total[1m])` | `ExactAggregate: Counter`, `PerEntity` | no | not in the capabilities |
| q05 `sum by (region, service) (sum_over_time(data[1m]))` | `ExactAggregate: Sum`, `PerEntity`; the `sum by` runs at query time | no | not in the capabilities |

For this workload the collector builds one view, the backend still builds
four, and both metrics are `backend_reads_raw: true`, so every raw sample
still reaches the backend. The expected benefit here is about zero: the
backend saves only n1's DDSketch updates, and the network carries the
collector states on top of the unchanged raw samples. With q01 alone, `data`
is read only by n1, so it is marked `false` and its raw samples no longer
reach the backend: 50 samples per series per window become one state.

## Decisions

1. **A state names its view by its match key: the planner's view state key
   and the view's selection.** The key carries θ and window width and the
   selection the label constraints, so a state of another θ, width or
   selection is `unknown_view`; the match key is stable across plans. Two
   views of one key and different label matchers need the selection to be
   told apart. `plan_id` and `node_id` travel for logs only.
   Which views the collector builds is a deployment decision of the
   backend's control plane.
2. **The collector is ASAPCollector-public (OTAP), sending ASAPv1 states.**
   A window's first record is its full state; later records are deltas
   (decision 28).
3. **Two paths.** The raw path stays for every metric the backend still
   reads raw; collector states take the same `/v1/metrics` route, selected
   by `asap.state`.
4. **Prometheus window semantics on both sides**: `(t − range, t]`. The
   backend already uses it. The window travels as the OTLP point times; its
   width comes from the key.
5. **Dedup and merge before commit.** A record whose `(instance id,
   sequence)` was already applied for its view, series and window is
   ignored and counted; bytes play no part, so two late states with equal
   bytes are two records.
6. **Rule-based choice of collector views**, against the declared
   capabilities; no cost comparison. Exact aggregates stay in the backend
   until the collector declares them.
7. **The collector receives the planner's own view definitions**: the
   collector sub-DAG in the planner's serde, so no hand-written collector
   config or numeric `agg_id` exists. The backend's precompute skips the
   sub-DAG, and the data plane refuses a file of another `plan_id`.
8. **The collector declares its capabilities** (`--print-capabilities`).
   The rule exists once, in the control plane; the collector checks only
   that it can execute the sub-DAG.
9. **Late merge within retention.** A state after its window committed is
   merged into it, as a late raw sample is; beyond retention it is dropped
   and counted.
10. **Raw forwarding follows the readers.** The file lists per metric
    whether the backend still reads it raw; the collector drops metrics
    marked `false`.
11. **Collector states use the raw samples' OTAP structure** (Schema,
    Dictionary, Record); only the Record differs. The view identity is
    metric metadata, with no Resource-level `sketch.*` attributes and no
    `sketch.series_id`: ASAPv1 bytes carry their own kind and version.
12. **`ViewStateBatch` mirrors the tiers** (view → series → records); the
    OTLP adapter builds the protocol-level `CollectorViewMetric` in the raw
    path's walk (an OTAP adapter would fill the same type), and the ingest
    engine reads the view identity and the sequence frames from it.
13. **One planner and one sketchlib revision** across the backend and the
    collector, bumped together. Both sides read the same JSON with
    `deny_unknown_fields`, versioned by `INSTALLABLE_PLAN_WIRE_VERSION`; the
    collector refuses a file of another version. Captured records, one per
    sketch type, and the benchmark's `collector-views.json` are checked in
    as tests, so a format change fails a test.
14. **Plan reinstall.** The control plane rewrites the file and the
    collector restarts. Until then its states carry the old `plan_id` and
    node ids; the data plane matches by match key, so views the new plan
    kept go on taking them and only states of dropped or changed views are
    rejected (`unknown_view`). Once the data plane has started with a
    collector-views file, it saves the file as `collector-views.json` in
    `--view-dir`; a start that fails changes nothing there. When the saved
    file's match keys differ from those of the file it starts with (another
    plan, or new collector views of one plan), the saved file becomes
    `previous-collector-views.json`, and its match keys are the old ones; a
    restart with the same views keeps that file. A rejected state under an
    old key that no installed view has marks incomplete (§8) the windows it
    overlaps of the views new in this plan with its selection and source
    metric, so they are not answered from the other instances' states
    alone. A view kept from the old plan (its key in both files) takes no
    old key, so the states of a view the reinstall removed mark nothing.
    Known limits, where windows such states were for answer low from the
    other instances' states: a key change that also changes the selection
    (`job="a"` widened to `job=~"a|b"`) marks nothing; only one previous
    file is kept, so after views A, then B, then C before the collectors
    reload, the old keys are B's and states of a collector still on A are
    only rejected; with `--no-view-persistence`, or after the view
    directory is deleted, there are no old keys. A previous file with keys
    the collectors never ran marks windows that lack nothing: their queries
    are refused though an answer was possible. A live reload is later work.
15. **Accept the collector build's dependency weight.** `asap-types` adds
    `serde_json` and `thiserror` 2 and, with one sketchlib pin, no second
    sketchlib. The executor was measured separately (§7).
16. **Transport: OTLP HTTP in v1.** An OTAP Arrow adapter is next, decoding
    with the `arrow-ipc` and `tonic` the backend already builds, so as not to
    add a second `datafusion` and `tonic`.
17. **View metric name `<metric>.asap_view.<node_id>`.** OTLP metadata is
    non-identifying, so a consumer may treat two views over one metric, or a
    view and the raw metric, as one stream; the name keeps them distinct.
    Identity is still read from the metadata, and rows are stored under the
    `Scan`'s metric. `.asap_view.` is reserved.
18. **Sub-DAG validity.** The loader calls `materialized_views()` on the
    sub-DAG, which validates it; a test does this on the benchmark plan.
19. **One processor for all views**: one `collector_views` node builds every
    view in the file, keyed by (view, series); the pipeline YAML never
    changes with the plan.
20. **A window with no state at commit time is stored empty**, as a window
    built from no samples is, so queries over it answer as the backend-only
    path does; late states merge in.
21. **Commit on arrival.** A window commits when the request carrying its
    first states ends; states arrive within half a second of the window's
    end, so a further wait only costs freshness. Later states merge in
    (decision 9).
22. **One label function for both paths**, with Prometheus's convention for
    resource attributes: not copied into labels; `service.name` (with
    `service.namespace/`) → `job`, `service.instance.id` → `instance`; the
    file's `promote_resource_attributes` promotes named attributes.
23. **A generic collector-view rule.** Nodes are assigned bottom-up from the
    `Scan`s when their operator and arguments are in the capabilities, every
    input is a raw `Scan` or an assigned node, they run at ingestion, and
    they are correct on one instance's partition. The maximal such sub-DAG is
    cut; its roots are the collector views.
24. **Capabilities in the planner's vocabulary, each stated once**:
    `executor` is `DeploymentCapabilities` with the collector's sketch
    entries, `predicate_ops` is shared, `operators` carry only their own
    limits, `placement` says how series are partitioned. A new collector
    operator is one line, not a backend change.
25. **v1 embeds `asap-executor` through a thin collector-side driver.** The
    collector compiles and instantiates its sub-DAG as the backend does, so
    both sides run the same code; a spike measured +3% build time, +4.6%
    binary size and no new third-party crate. Next, the generic streaming
    driver moves into the executor. Depending on the backend's precompute
    crate is rejected: it would pull in storage, `tokio`, `clap` and the
    solver.
26. **Partial aggregation is future work.** A non-local mergeable aggregate
    stays, with every node above it, in the backend.
27. **Label-input sketches state their weight.** Until a capabilities entry
    does, the rule requires weight 1 (count) for a label-input sketch.
28. **Sequence numbers and delta transmission (§8).** Each record carries
    its collector instance id (Schema metadata) and its sequence, kind and
    base (the sequence frame in `asap.state`, decision 34). A delta is the
    state of the samples since its base, merged by the view's kernel. The
    backend applies a delta only on its exact base, holding one that comes
    early (decision 31); a closed window with a held record is marked
    incomplete until it applies, and queries reading it are forwarded. A full at every
    window and every collector restart resynchronizes; open windows are
    emitted every `open_window_emit_interval_ms` when set (off by default).
29. **The backend closes idle collector windows after the collector's
    declared delay** (`window_close_delay_ms` from the file) plus 2 s, not a
    fixed 8 s.
30. **Incomplete marks survive a restart.** They are written to the view
    files next to the window records, so a restarted backend does not answer
    from a window it knows is incomplete. `FORMAT_VERSION` went from 5 to 6
    for them; since format 7 (the header names the executor's state format)
    a data plane reads only its own format and sets older segments aside.
31. **Held records mark a closed window until they apply.** A delta before
    its base is held until its window leaves retention; held records count
    at most 64 MiB over every collector instance. A closed window with a held record is marked
    incomplete, since it would answer without the record, and the mark is
    taken back once every held record of the window applies. Concurrent
    exports deliver records out of order; the mark refuses the window for
    that short time instead of answering low. Held records live in memory
    only; the marks survive a restart.
32. **v1 delivery is at-least-once, with no resync request.** The exporter
    retries, and the backend drops repeats by `(instance id, sequence)`. A
    resync would need a backend-to-collector channel and every window's
    state kept for retention; a full at every window bounds a lost record's
    damage to one window.
33. **A KLL delta is a partial sketch of the new samples, merged at the
    receiver.** This departs from the reference protocol (KLL as full
    states). KLL is fully mergeable, so the result is within the rank-error
    bound, and full replacements would need every closed window's KLL kept.
34. **The state sequence travels in a binary frame in `asap.state`.**
    Sequence and base are LEB128 varints and the kind a flag bit, behind a
    version byte (`0xA1`); the instance id stays metric metadata. This costs
    3.8 bytes per state (+1.8%) against 48.7 (+22.6%) for string attributes,
    and the version byte makes a bare ASAPv1 state or an unknown frame
    version an explicit refusal. The frame and the backend's decoder are
    deployed together.

## Open questions

None open.
