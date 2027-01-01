# Data plane architecture

The data plane: one figure and a code map.

This page is for developers and architects of the backend. The whole system
is in the [overview](overview.md). It covers what
the backend does and does not decide, the parts of the data plane, how a
sample and a query move through them, and the code interfaces between
them. The folder tree and package names are in
[repo-layout.md](../repo-layout.md), and the dependency rules in
[crate-graph.md](crate-graph.md).

## Figure

```text
 PlanningWorkload ──> planning ────> plan.json (InstallablePlan)
 (queries, sources)   (ASAPPlanner)        │
                                           ▼ installed at startup
 ┌──────────────────────────── asapdb serve ────────────────────────────────┐
 │ ingest adapters ──> ingest engine ──writes──> storage engine              │
 │ (Remote Write,      (shards, coordinator,     (raw panes, views,          │
 │  VictoriaMetrics,    precompute pool,          window cache, segments)    │
 │  OTLP, file)         committer)                      ▲ reads              │
 │                                                      │                    │
 │ query adapters  <──────────────────────────── query engine                │
 │ (Prometheus, ClickHouse) ── not answered by the plan ──> forwarded         │
 └────────────────────────────────────────────────────────────────────────────┘
                                   drop-in: the existing database
```

## Planner and backend responsibilities

ASAPPlanner decides what to compute, whether at ingestion or at query
time, and how long to keep it. The backend runs that plan on incoming
samples and query requests, and never changes it.

| Concern | ASAPPlanner | Backend |
|---|---|---|
| Plan search | Stages 1–3 select one `PhysicalASAPDAG` against the cost and accuracy targets | None |
| Plan contract | `InstallablePlan { wire_version, dag, query_texts }`, with `materialized_views()`, `ingestion_refresh_groups()` and `raw_data_retention()` | `asap_data_plane_server::planning` writes it; `PlanInstaller` validates and installs it ([plan file](../../api-reference/formats/plan-file.md)) |
| Operators | `asap-executor`: `compile`, `instantiate`, and the `DataStore` trait a run reads through | The ingest engine runs a refresh group's ingestion run per window; the query engine runs a root per evaluation; `asap_storage_engine::Snapshot` implements `DataStore` |
| Views | Each `MaterializedView`: its node, timing, lifetime, retention and view state key | The storage engine: memory tier, segments, persistence, eviction by retention |
| Raw samples | Which metrics a `Scan` reads and how far a query-time `Scan` looks back | The storage engine keeps them by pane while a window still to close or a query-time `Scan` needs them |
| Ingestion, watermark, window close, late data | None | The ingest engine (Ingestion rules, below) |
| Threads and parallelism | None | The planner's parallelism phase (`asap_planner::plan_parallelism`, crate `asap-parallelism`) decides the `ParallelismPlan` for the server's threads (`ServerThreads` defaults, `threads` settings); the engines execute it |
| Queries the plan does not answer | None | `QueryEngine::fallback` decides forward or refuse; the query adapter's route forwards |
| Deployment inputs | Consumes `DeploymentCapabilities` and `CostInputs` | `asap_data_plane_server::planning` supplies them (`DeploymentInputs`, with `asap_installed_plan::backend_capabilities()`) |

Rules:

- The Planner never sees samples, stores, clocks or services; the backend
  never changes a plan.
- Every planned query runs the installed DAG through `asap-executor`. Each
  operator has one implementation, the executor's, which the Planner's
  tests use too.
- A plan the backend cannot run fails at install, before any part of it
  runs (Install, below).

## Code map

| Crate | Owns |
|---|---|
| `asap-data-plane-server` (`crates/core/`) | The server short of binding its ports: deployment settings (`Settings`), planning or reading the plan, building the storage engine, engines and adapters, `PlanInstaller`, status, readiness, barrier and `/metrics` routes |
| `asapdb` (`bins/`) | The one executable: `serve` (binds the ports, plans or reads the plan, serves), `plan` (over `asap_data_plane_server::planning`: plan file; the planner's source phase `assign_to_source` and the contract's `CollectorViewsFile::new`: collector views file), `explain` (the planner's `parallelism_view`), `check` (the server's settings and files); `query`, `status` (HTTP to a running server) |
| `asap-ingest-engine` | Ingest shards (`ingest-N`), the ingest coordinator (watermark, window close), the precompute pool (`precompute-N`) and committer, declared-sign checks, back-pressure, collector view states, writes to the existing database (`RawForwarder`) |
| `asap-storage-engine` | Raw samples in panes, view windows in a memory tier with a window cache, view segments written by persist threads (`persist-N`), copy-on-write `Snapshot`s |
| `asap-query-engine` | Matching a request to the plan's query texts, query workers (`query-N`), shared query-time results, the result cache, why a query was not answered |
| `asap-ingest-*` adapters | Decoding one protocol into the ingest engine's samples, its route |
| `asap-query-*` adapters | Parsing one protocol into a query, writing the response, its routes, the fallback client that forwards |
| `asap-self-instrumentation` | The backend's measurements of itself and their `/metrics` text |
| `asap-installed-plan` (`crates/core/data-plane/`) | The plan both engines install: `InstalledPlan` (the plan, its `PlanId` and its `ParallelismPlan`), `InstallError` |

## Install

The plan crosses from the command line to the server as a file
(`InstallablePlan`, a `PhysicalASAPDAG` plus one query text per root), read
with `--plan` at startup. `PlanInstaller::install`:

1. validates the plan (`InstallablePlan::validate`);
2. decides its `ParallelismPlan` with the planner's `asap_planner::plan_parallelism` for the
   server's thread flags; this refuses a plan the ingest engine cannot run,
   and, with sharing on, one that would compute a node other than a
   query-time `OneEvaluation` node in several queries' runs;
3. asks the query engine whether it takes the plan (`QueryEngine::check`,
   which starts nothing);
4. installs it into the ingest engine, whose start writes to the data
   directory;
5. installs it into the query engine. If the query engine still refuses
   it, the ingest engine is stopped.

The first refusal stops the install, and a failed install at startup ends
the server. Queries reach a plan only through the query engine, which gets
it last. A query root the query engine cannot compile is refused only
without an `existing_database`; otherwise that query is forwarded. The engines take one
plan: a second is refused.

## Parallelism

`ParallelismPlan { ingest, query }` (in `asap-types`, `plan::parallelism_plan`) is decided by
the planner's parallelism phase and executed by the engines, which decide none of it. Two kinds
of parallelism, and their mix:

- **Node parallelism.** The DAG is cut into tasks that run on different
  threads; a task waits for the tasks whose outputs it reads. On the
  ingest side, one `IngestTask` per refresh group as executed
  (order-sensitive views and collector views get tasks of their own). On
  the query side, one `QueryTask` per query root and per shared node.
- **Data parallelism.** One task's nodes run as several copies, each over
  the series with `series_id % copies == i`, merged at the task's views
  (`DataParallelism::BySeries { copies }`, or `None` when some node
  combines series). A range query's steps run on different query workers
  (`range_steps_in_flight`).

When a task's states are built is a separate attribute, `BuildTiming`:
`AsSamplesArrive` (each shard folds its samples into its copy),
`WhenWindowCloses` (from the stored raw samples), or `BySource` (by the
collector, before ingest).

The parallelism phase reads two different facts from `asap-types`, and
they are not interchangeable:

- **Mergeability** (`ir::operator::mergeability`): whether an operator's
  copies, each over one partition of its input, merge into its output. A
  `PartitionKey::ByTime` partition gives each copy one contiguous,
  half-open time range `[start, end)` of every series (its rustdoc lists
  the splits that are not `ByTime` partitions). A counter state merges
  across such a partition: its merge joins consecutive time ranges in time
  order, adding the reset between neighbours. A grouped counter build (one
  state over several series) is not classified mergeable by time: it needs
  the group's rows in strictly increasing time, so whether a single copy
  answers at all depends on the order the series' rows arrive in. Merging
  grouped counter states that are already built is classified mergeable:
  the row-order problem is in the build only.
- **Order sensitivity** (`ir::schema::needs_consecutive_samples`, from
  `SummaryTypeCapability::needs_inputs_consecutive_in_time`): whether a
  view holds a counter or instant-rate state. Such a view is never built
  as samples arrive; its windows are computed again from raw samples when
  late samples come. The ingest engine checks the same predicate again on
  the compiled plan at install. This guard does not read mergeability by
  time, which allows the counter state's merge.

`asapdb explain --format text|json|html` prints a plan's
parallelism. [Parallel precompute](https://github.com/ProjectASAP/AsapDB/blob/main/docs/design/parallel-precompute.md)
describes the ingest side in detail.

## Life of a data point

1. A Remote Write request reaches `POST /api/v1/write`. The adapter decodes
   it straight into the ingest engine's samples through `SampleBuilder`:
   `InterningSampleBuilder` interns each new series into the store's series
   table, so no label is copied per sample.
2. The ingest engine checks each sample against the sign its metric
   declares, drops future and repeated samples, and queues the rest for the
   ingest shard of its series, or refuses the request with `Busy` (503) when
   a queue is full.
3. The shard appends the sample to its raw panes if a window still to close
   or a query-time `Scan` reads its metric, and, for tasks built as samples
   arrive, folds it into its copy of the open window's states.
4. The coordinator moves the watermark and closes windows. The precompute
   pool computes a closed window's views (or joins the shards' copies), and
   the committer appends them to the view store in window order and
   publishes a new snapshot.
5. A persist thread writes the window to its segment and syncs it.

## Life of a query

1. A Prometheus query reaches `/api/v1/query`. The adapter asks
   `QueryEngine::instant` with the query text and evaluation time.
2. The query engine matches the text to a plan root. Unmatched, not ready
   (a window not stored yet, or raw samples from before the start) or failed, it returns `NotAnswered`, and
   `QueryEngine::fallback` turns that into `Fallback::Forward` or
   `Fallback::Refuse`.
3. A matched query runs on a query worker over the newest snapshot. A
   query-time `OneEvaluation` node several queries read is computed once per
   evaluation time, by the first run that needs it while the others wait,
   and kept for later readers; only at a time the watermark has passed.
   Each run is limited in memory.
4. The answer comes back in the native type (`Answer`, result samples whose
   labels are shared with the stored series), so a query does not copy
   every series' labels; answers at a time the watermark has passed are
   kept in a result cache.
5. The route writes the Prometheus response with `x-asap-execution: plan`,
   or forwards the request verbatim (method, path, query string, headers
   and body) with `x-asap-execution: forwarded`.

A range query runs one evaluation per step, at most
`range_steps_in_flight` steps of one request at a time. The ClickHouse
routes parse a request into a `QueryRequest`, call `QueryEngine::answer`,
and send what the plan does not answer through `ClickHouseHttpFallback`; a
SQL request is the plan's when it is a planned SQL query except for its
window's absolute time (`sql_window`).

## Storage and persistence

The storage engine keeps one time-indexed store that the executor reads
through `DataStore`:

- **Raw data:** every sample of a metric some `Scan` of the plan reads, as
  a time-series table `(ts, value, $promql_series_identity, labels...)`,
  held columnar in panes whose width divides every refresh window. Raw
  samples are kept while a window still to be refreshed or a query-time
  `Scan` reads them, and are not persisted.
- **Materialized views:** each view's rows, appended per refreshed window
  with the `(start, end]` they cover, and kept for the view's
  `retention_ms` plus a margin, since ingestion refreshes windows ahead of
  the queries it answers.

Views are written to time segments per refresh group and retention, one
record per window with one columnar fragment per view; sketch states are
stored as `asap_sketchlib`'s ASAPv1 bytes. The files are both the views'
recovery and their cold tier: decoded windows stay in memory up to a
budget taken from the cgroup's `memory.max`, and an evicted window is read
back from its fragment. Persist threads write and sync after a window is
published, so disk I/O does not slow refreshes. A segment names the plan,
group, format version and executor state format it was written for; any
other segment is set aside, never read. At startup the segments are
indexed from their record heads, a torn tail is cut off, and a window a
view already stores is not refreshed again. Details:
[tiered view storage](https://github.com/ProjectASAP/AsapDB/blob/main/docs/design/tiered-view-storage.md).

On SIGTERM or SIGINT, ingest routes and barriers answer 503, every
refreshed window still queued is written and synced, and the HTTP servers
finish the requests in flight, within one timeout; past it, the server
logs the windows lost and exits 1. Samples of windows still open are lost
either way.

## Code interfaces

Signatures as they are on main, trimmed.

```rust
// asap-storage-engine
pub fn open(config: StorageConfig) -> (RawWriter, ViewWriter, Snapshots);
impl RawWriter  { pub fn publish(&self, shards: RawShards, complete_after_ms: Option<i64>, watermark: Option<i64>); }
impl ViewWriter {
    /// At install, once per writer: opens the view files and indexes their
    /// windows, starts the persist and window cache threads.
    pub fn open_views(&self, groups: &[Vec<(MaterializedView, SchemaRef)>], stream_start_ms: Option<i64>)
        -> io::Result<(ViewStore, Option<ViewPersistence>)>;
    pub fn publish(&self, views: Arc<ViewStore>);
    pub fn published(&self) -> Arc<ViewStore>;
}
impl Snapshots { pub fn current(&self) -> Snapshot; }
impl asap_executor::DataStore for Snapshot { /* raw data and materialized views */ }

// asap-ingest-engine
impl IngestEngine {
    pub fn new(options: IngestOptions, raw: RawWriter, views: ViewWriter) -> Self;
    pub fn install(&self, plan: &InstalledPlan) -> Result<(), InstallError>;
    pub fn installed(&self) -> Option<&InstalledPrecompute>;
}
impl InstalledPrecompute {   // what the ingest routes hold
    pub fn try_ingest(&self, samples: Vec<RawSample>) -> Result<Option<SignViolations>, IngestError>;  // Busy: back-pressure
    pub async fn ingest_collector_states(&self, metrics: Vec<CollectorViewMetric<&'static Series>>)
        -> Result<CollectorStateIngestReport, IngestError>;
    pub async fn advance_watermark(&self, barrier_ms: i64) -> Result<i64, IngestError>;
    pub fn stop(&self);
}
pub trait SampleBuilder { type Series: Copy; type Sample;
    fn intern(&mut self, labels: &[(&str, &str)]) -> Self::Series;
    fn sample(series: Self::Series, time_ms: i64, value: f64) -> Self::Sample; }

// asap-query-engine
impl QueryEngine {
    pub fn new(options: QueryOptions, snapshots: Snapshots) -> Self;
    pub fn check(&self, plan: &InstalledPlan) -> Result<(), InstallError>;
    pub fn install(&self, plan: &InstalledPlan) -> Result<(), InstallError>;
    pub async fn answer(&self, request: &QueryRequest) -> Result<QueryResult, NotAnswered>;
    pub async fn instant(&self, query: &str, time_ms: i64) -> Result<Answer, NotAnswered>;
    pub async fn range(&self, query: &str, times_ms: impl Iterator<Item = i64>) -> Result<Vec<(i64, Answer)>, NotAnswered>;
    pub fn fallback(&self, reason: NotAnswered, query: &str, can_forward: bool) -> Fallback;
}
pub struct QueryRequest { language: QueryLanguage, query: String, eval: QueryEval }
pub enum QueryEval { Instant { time_ms: i64 }, Range { start_ms: i64, end_ms: i64, step_ms: i64 } }
pub enum NotAnswered { Unmatched, NotReady(String), EngineError(QueryEngineError) }
pub enum Fallback { Forward { reason: Option<String> }, Refuse { reason: String } }
pub trait FallbackClient {   // PrometheusHttpFallback, ClickHouseHttpFallback
    async fn execute(&self, req: &QueryRequest, headers: &[(String, String)])
        -> Result<FallbackResponse, FallbackError>;
}

// asap-installed-plan
pub struct InstalledPlan { id: PlanId, plan: InstallablePlan, parallelism: ParallelismPlan }

// asap-types (plan::parallelism_plan, ir::schema)
pub struct ParallelismPlan { ingest: IngestParallelism, query: QueryParallelism }
pub struct IngestParallelism { shards: u32, close_time_workers: u32, tasks: Vec<IngestTask> }
pub struct QueryParallelism { workers: u32, range_steps_in_flight: u32, tasks: Vec<QueryTask> }
pub fn needs_consecutive_samples(schema: &Schema) -> bool;   // applied by the planner and the ingest engine

// asap-planner (the parallelism phase, crate asap-parallelism)
pub fn plan_parallelism(plan: &InstallablePlan, inputs: &ParallelismInputs) -> Result<ParallelismPlan, ParallelismError>;

// asap-installed-plan
pub fn backend_capabilities() -> DeploymentCapabilities;

// asap-data-plane-server (crate-private)
impl PlanInstaller { fn install(&self, plan: InstallablePlan) -> Result<PlanId, InstallError>; }
```

The ingest engine builds each shard's raw data and the committer's
`ViewStore` itself and publishes them through the writers
(`RawWriter::publish`, `ViewWriter::publish`), and queues windows on the
`PersistPool`. The view files, the restart marker and the cache thread
are internal to the storage engine; the crate's tests and the micro
benchmarks reach the view files through the `test-support` feature.

Each type lives in the crate that owns its contract, and its users depend
on that crate: the query boundary in `asap_query_engine`, the ingest boundary
in `asap_ingest_engine`, series ids and times in `asap_storage_engine`, the
installed plan and `InstallError` in `asap_installed_plan`. The parallelism
plan and the plan rules both the planner and an engine apply
(`needs_consecutive_samples`, `computes_each_series_alone`,
`carries_state_across_windows`, `DagInputs::query_run`,
`shareable_at_query_time`) are planner types, in `asap-types`. The engines and stores are concrete
types; the only trait across a boundary is `FallbackClient`, which has two
implementations.

## Routes

`asap-data-plane-server`'s `router` serves the server's own routes and merges each adapter's router:

- always: `/api/v1/query` and
  `/api/v1/query_range`, `/api/v1/status/asap`, `/metrics`,
  `POST /api/v1/precompute/watermark` (an event-time barrier) and
  `/-/ready`;
- `POST /api/v1/write` (Remote Write), `POST /api/v1/import` (VictoriaMetrics
  Remote Write) and `POST /v1/metrics` (OTLP over HTTP), when `data_sources` lists them;
- with a `prometheus` or `victoriametrics` existing database: every other path,
  passed on to it, except the route of a data source that is not listed, which
  answers 404;
- always: `GET`/`POST /clickhouse/query` and `GET /clickhouse/ping`.

`/metrics` is rendered by `asap_self_instrumentation::render_metrics` from the
measurements it keeps and plain gauges the server reads from the engines
and stores, so `asap-self-instrumentation` stays a leaf. The user-facing
description of every route is in the
[API reference](../../api-reference/index.md).

## Ingestion rules

- **Watermark.** One, kept by the ingest coordinator: the newest sample of
  any shard, capped at the wall clock, less `ingest.allowed_lateness_ms`
  (default 15 s), a producer's barrier, or the idle watermark (below),
  whichever is latest; it never goes back. It moves only behind a flush
  that every shard has run; a shard with nothing queued answers the flush
  at once, so an idle shard does not hold it. A shard that answered a
  flush routes no more samples until it has that pass's routing. A refresh
  group's window `(e − W, e]` closes when the watermark reaches `e`; a
  window with no sample is refreshed too, and stored empty.
- **Idle stream.** While no sample arrives, event time is taken to advance
  with the wall clock: the idle watermark is `t + (now − a) − L − G`, with
  `t` the newest sample time (capped at `a`), `a` the wall-clock time of
  the flush that last ran a sample, `L` the allowed lateness and `G` a 1 s
  wait for samples in flight (`IN_FLIGHT_SAMPLES_WAIT_MS`). `now − a` is
  measured on the monotonic clock. The coordinator checks it every 100 ms
  and flushes every shard before closing a window this way. Nothing closes
  before the first sample, or after a restart before a sample arrives.
  Such windows are counted in `asap_windows_closed_by_wall_clock_total`.
- **Future samples.** A sample more than `ingest.max_future_ms` (default 5 min)
  ahead of the wall clock is dropped and counted.
- **Repeated samples.** A sample at a time its series already has is
  dropped on its shard before any view sees it, whichever `BuildTiming`
  the view has: the first value is kept, as Prometheus does
  (`asap_samples_total{outcome="dropped_duplicate"}`). Each shard keeps a
  set of `(series, time)` per pane the watermark has not passed.
- **Late samples.** A sample of a window already committed, while the
  window is within its views' retention, is merged into it: the committer
  runs the window's views over the late samples, merges the resulting
  states into the committed ones and into the windows built from them,
  replaces the window in memory and on disk, and makes cached answers that
  read it stale. A refresh group whose states depend on sample order
  (counters for `rate`/`increase`, `irate`) instead keeps its raw samples
  for its views' retention, older ones as compressed XOR chunks, and
  recomputes the window. A sample beyond retention that no window still to
  close and no query-time `Scan` reads is dropped.
- **First window.** The first window each refresh group sees may have
  started before the server did, so it is skipped, unless
  `ingest.first_sample_timestamp_ms` says where the producers' stream starts.
  A query-time `Scan` needs complete samples too when earlier ones were lost
  (a restart) or may be in the existing database: a sample arrives at most the
  allowed lateness after it was taken, so the raw samples are complete from
  the first received sample's time (of any metric) plus that lateness. (The
  first view window does not add the lateness.) A read
  that starts earlier fails, as one of a missing view window does, and the
  query is forwarded or refused. On a first start without an existing
  database it reads the samples received so far, as Prometheus does. A start
  is a restart when the data directory already held any file in `views/`
  (`views/started` is written when the views are opened on disk) or
  `plan-inputs.json` (written when a workload is planned). The server looks for
  both before it plans, also when it does not persist views itself. After a
  restart the setting changes neither raw reads nor the skipping of the first
  window, because raw samples are not persisted.
- **Back-pressure.** When more than `ingest.max_queued_samples_per_thread` (default
  2,000,000) samples wait for one ingest shard, Remote Write and OTLP get
  503 (`IngestError::Busy`), which senders retry; a stopped engine gives
  500. When `ingest.max_queued_windows` closed windows wait to be refreshed,
  the coordinator waits, so the shard queues fill and back-pressure
  reaches the senders.
- **Event-time barrier.** `POST /api/v1/precompute/watermark?time_ms=T`
  states that every sample at or before `T` was written. Once every write
  acknowledged before it has run, every window with `end <= T` closes. `T`
  is capped at the wall clock; a repeated or lower `T` does nothing. With
  several producers, send it only after all of them have written through
  `T`.

## Query forwarding

The query engine decides; the query adapter's route carries it out.

- **Forwarded**: to the existing database (the `existing_database` setting), which
  answers its own protocol's routes. The response carries `x-asap-execution: forwarded`;
  a planned query that was `NotReady` or hit an engine error also carries
  the reason in `x-asap-forward-reason`.
- **Refused** (the default, without one): every answer comes from the plan. A plan
  with a query the query engine cannot run is refused at install, and an
  unanswered query returns 422 (`errorType: execution`) with the reason
  and `x-asap-execution: refused`. A ClickHouse query without a
  ClickHouse server is refused with 501.

## Public API and facades

A library crate's `lib.rs` is its facade: its modules are private, and it
`pub use`s the items other crates use. Each crate sets
`#![warn(unreachable_pub)]`, which CI's Clippy run denies, so an item other
crates cannot reach is `pub(crate)` or private. `scripts/public-api.sh`
compares each crate's `cargo public-api` output with the `public-api.txt`
next to its `Cargo.toml`; the Public API workflow runs it on every
non-draft pull request, and `scripts/public-api.sh --update` rewrites the
snapshots after a deliberate change. `asap-installed-plan`, `asap-self-instrumentation`, the
three engines and the six adapters follow this, and so does the server's library. The planner's `asap-planner`, `asap-types` and
`asap-executor` have snapshots too.

A snapshot names a type of another crate by the module that defines it
(`asap_storage_engine::store::RawSample`), so when an engine reorganizes its
private modules, the adapters' snapshots change although no adapter's API
does.

## Relation to ASAPQuery's engine boundaries

The boundary types follow ASAPQuery's
[engine boundaries design](https://github.com/ProjectASAP/AsapDB/blob/legacy-asapquery-dec-24-2026/.design_docs/asapplanner-engine-boundaries.md),
with the same names (`QueryRequest`, `QueryResult`, `FallbackClient`,
`IngestEngine`, `QueryEngine`), so ASAPQuery's protocol adapters can move
here against the same types. Where they differ: the query engine runs
`asap-executor`; the ingest engine is this repository's shards and
precompute pool; view state lives in the storage engine's memory tier and
segments rather than behind a `ViewStore` trait; raw samples are kept in
the storage engine, with an optional copy to the existing database, rather than
behind a `RawDataStore` trait; each adapter depends on the one engine whose
boundary it speaks; ClickHouse SQL is answered from the plan, and
Elasticsearch's Query DSL is outside v1.

## Decisions

1. **Boundary types live in this repository**, each in the crate that owns
   its contract; the plan types both the planner and the engines read are
   the planner's (`asap-types`, `plan`). The planner's internal working
   state, the memo and the candidates one stage hands the next, is in
   `asap-memo`, which no data-plane crate or the executor depends on.
2. **A trait is added with its second implementation.** `FallbackClient`
   has two; the engines and stores have one each, so they are concrete
   types.
3. **An idle stream's last windows close by wall-clock time**, counted from
   the newest sample, so a replay closes no window earlier than if it kept
   sending.
4. **Parallelism is decided at install, not by the engines**, so the same
   plan and thread flags always run the same tasks, and
   `asapdb explain` shows exactly what the server runs.
5. **Forwarding stays in the query adapters' routes**: the query engine only
   says whether to forward, and the route that knows its protocol sends the
   request.

## Alternatives considered

- **Shape-matched fast paths** beside the DAG. Rejected: every shape needs a
  second implementation kept in step with the DAG, and they cannot cover
  arbitrary roots.
- **View identity, layout and eviction in ASAPPlanner.** Rejected: they are
  deployment concerns; the Planner states each view's computation, timing
  and retention.
- **Row-at-a-time execution.** Rejected: per-row values, clones and
  grouping keys dominated CPU; the executor works on Arrow column batches
  with state columns.
- **The runtime deriving storage needs from the DAG.** Rejected: the plan's
  `materialized_views()` and `raw_data_retention()` state each view's
  retention and each metric's look-back.
- **Storing only raw-data panes.** Rejected: rollups and multi-level windows
  would be recomputed at every evaluation or refused at install.
