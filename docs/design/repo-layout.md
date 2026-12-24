# Design: repository layout and engine boundaries

Status: accepted; the layout below is in place. Decisions are recorded at
the end.

## Audience and context

This document is for developers of the backend. It decides two things:

1. **Layout**: which crates and top-level folders the repository has, and
   what each owns.
2. **Boundaries**: the interfaces between the control plane and the data
   plane, and between the data plane's parts. They follow ASAPQuery's
   [engine boundaries design](https://github.com/ProjectASAP/ASAPQuery/blob/main/.design_docs/asapplanner-engine-boundaries.md)
   (ProjectASAP/ASAPQuery#935), so that the protocol adapters ASAPQuery has
   today (Prometheus, VictoriaMetrics and OTLP ingest; Prometheus and
   ClickHouse query endpoints and fallback clients) can move here against
   the same types. Elasticsearch's query endpoints are outside v1.

The starting point: before this work the workspace had two crates.

| Crate | Lines | Holds |
|---|---|---|
| `control_plane` | about 200 | `plan_installable` on a `PlanningWorkload`, writes the plan file |
| `data_plane` | about 17,000 | everything else: Remote Write decoding, ingest shards, push precompute, the engine around `asap-executor`, the view store (hot tier, segments, persistence, codecs), queries, result cache, raw forward, the Prometheus HTTP API, `/metrics`, the binary |

Measurement code was in three places: `bench/demo` (the comparison against
VictoriaMetrics, the live demo, Grafana monitoring), `data_plane/examples/`
(eight micro benchmarks and the `remote_write_load` load generator) and
`scripts/`.

One crate for the whole data plane meant nothing enforced which part may use
which. For example, the query code could reach into the store's internals. A
crate per part makes the dependency direction a compile-time rule, and it
speeds up incremental builds.

## Layout

```text
ASAPQuery-backend/
├── Cargo.toml                    # workspace
├── bins/                         # binary crates; nothing depends on them but integration-tests
│   ├── asapdb-server/            # package asapdb-server: main (executable asapdb-server), PlanInstaller, status/ready/watermark/metrics routes, wiring
│   └── asapdb-cli/               # package asapdb-cli: the planner's command line (executable asapdb-cli): workload → plan file, collector views file
├── crates/
│   ├── adapters/                 # grouping folder: the protocol edges
│   │   ├── ingest-file/          # package ingest-file: CSV and JSON-lines files
│   │   ├── ingest-otlp/          # package ingest-otlp: OTLP over HTTP and gRPC
│   │   ├── ingest-prometheus-remote-write/      # package ingest-prometheus-remote-write: Remote Write v1, shared wire decoding
│   │   ├── ingest-victoriametrics-remote-write/ # package ingest-victoriametrics-remote-write
│   │   ├── query-clickhouse-http/  # package query-clickhouse-http: ClickHouse HTTP routes, fallback client
│   │   └── query-prometheus-http/  # package query-prometheus-http: Prometheus HTTP API routes, fallback client
│   ├── core/                     # grouping folder
│   │   ├── planner/              # package planner (library): workload → asap-planner → InstallablePlan
│   │   └── data-plane/           # grouping folder of the three engines
│   │       ├── ingest-engine/    # package ingest-engine: ingest shards, push pipelines, asap-executor ingestion
│   │       ├── storage-engine/   # package storage-engine: view and raw-data stores: hot tier, segments, persistence, codecs
│   │       └── query-engine/     # package query-engine: planned queries over the stores, result cache
│   ├── common/                   # package common: the types with no single owner (see Boundaries)
│   ├── self-instrumentation/     # package self-instrumentation: the backend's own measurements and their /metrics text
│   └── benchmarks/               # not a crate: micro/ (examples of asapdb-server), scripts/ (profiling)
├── integration-tests/            # package integration-tests: end-to-end tests (tests/), workloads, the crate-graph check
├── examples/                     # package examples: runnable examples (examples/)
├── eval/                         # cross-system experiments for the paper
│   ├── baselines/<system>/       # compared systems that run as their own service (compose files)
│   ├── workloads/
│   ├── harness/                  # prepare, run the arms, report
│   ├── scripts/                  # entry points: fetch pinned binaries, build, run, profile
│   ├── demo/                     # the live Grafana demo
│   └── campaign/                 # records of past multi-host runs
├── deployment/                   # Dockerfile, compose file, monitoring/ (Grafana, Prometheus)
├── scripts/                      # CI and the Planner dependency updater
├── docs/
└── README.md
```

### Names

Each leaf folder is one crate. The grouping folders (`bins/`, `crates/`,
`crates/adapters/`, `crates/core/`, `crates/core/data-plane/`) hold only
crates, no package of their own; `crates/benchmarks` is not a crate (its
micro benchmarks build as examples of `asapdb-server`). A package is named
exactly after its folder, hyphenated (`crates/core/data-plane/ingest-engine`
is package `ingest-engine`; code writes `ingest_engine::`), and the group
prefix is part of the name (`crates/adapters/ingest-otlp` is `ingest-otlp`,
not `otlp`). The crate-graph test checks both rules.

- **`crates/adapters/`** holds the protocol edges: an `ingest-*` adapter
  decodes what is written and serves its ingest route over the ingest
  engine, a `query-*` adapter parses queries, writes responses, serves its
  query routes over the query engine and holds the fallback client. Each
  adapter exports a `router(...)` over a state holding only the engine
  handle it needs.
- **`crates/core/planner`** is the integration layer that imports ASAPPlanner
  (`asap-planner`, a pinned git dependency) as a library. Planning is
  ASAPPlanner's; this crate only builds the workload and deployment inputs,
  calls `plan_installable` and hands the plan on. It also decides how the
  engines parallelize an installed plan (`plan_parallelism`, from the
  server's thread flags), which the server calls at install. Its command line is
  **`bins/asapdb-cli`**, whose executable is `asapdb-cli`.
- **`bins/asapdb-server`** is the server: `main` (flags, the storage,
  engines and adapters built, their routers merged and served), the
  ordered install of both engines with rollback (`PlanInstaller`), and its
  own routes (status, readiness, the event-time barrier, `/metrics`). Its
  small library (`DataPlane`, `router`) is what the end-to-end tests build.
- **`crates/core/data-plane`** groups the engines assembled into one process
  (`ingest-engine`, `storage-engine`, `query-engine`).
- **`integration-tests`** holds the end-to-end tests, their workloads and the
  crate-graph check, as a crate (a root `tests/` would not compile under a
  virtual manifest). The test of the executable's shutdown stays in
  `bins/asapdb-server/tests`, since only its own package can run its binary.
- **`examples`** holds runnable examples (`cargo run -p examples --example
  <name>`), as a crate for the same reason.
- **`self-instrumentation`, not `metrics` or `telemetry`.** In a time-series
  database, "metrics" are the data users write. "Telemetry" is also user
  data here (OTLP is OpenTelemetry). The crate holds the backend's
  measurements of itself.
- **Executables named after their packages**: `asapdb-server` and
  `asapdb-cli` (`[[bin]] name`; they were `data_plane` and `planner`).
- **No `utils` crate.** A type or helper lives in the crate that owns its
  contract, and its users depend on that crate: the query boundary in
  `query_engine`, the ingest boundary in `ingest_engine`, series ids and
  times in `storage_engine`. `common` keeps only what no single crate owns.

### `crates/benchmarks/` versus `eval/`

- `crates/benchmarks/` measures the backend alone and guards against regressions.
  It runs often and needs only this repository.
- `eval/` compares the backend with other systems for the paper. It installs
  other systems, runs long and writes large results, which stay out of git
  (`eval/.gitignore`).
  Private workloads and anything derived from them never go into `eval/`.

## Boundaries

### Planner and backend responsibilities

ASAPPlanner decides what to compute, whether at ingestion or at query
time, and how long to keep it. The backend executes that plan on incoming
samples and query requests, and never changes it.

| Concern | ASAPPlanner | Backend |
|---|---|---|
| Plan search | Stages 1–3 select one `PhysicalASAPDAG` against the cost and accuracy targets | None |
| Plan contract | `InstallablePlan { wire_version, dag, query_texts }`; the runtime reads `materialized_views()`, `ingestion_refresh_groups()` and `raw_data_retention()` from it | `planner` writes it; `PlanInstaller` validates and installs it |
| Operators | `asap-executor`: `compile`, `instantiate`, and the `DataStore` trait a run reads through | `ingest_engine` runs a refresh group's ingestion run per window; `query_engine` runs a root per evaluation; `storage_engine`'s `Snapshot` implements `DataStore` |
| Views | Each `MaterializedView`: its node, timing, lifetime, retention, `plan_id` and view state key | `storage_engine`: hot tier, segments, persistence, eviction by retention |
| Raw samples | Which metrics a `Scan` reads and how long a query-time `Scan` looks back (`raw_data_retention()`) | `storage_engine` keeps them by pane while a window still to close or a query-time `Scan` needs them; optional forward to a raw store |
| Ingestion, watermark, window close, late data | None | `ingest_engine` (Ingestion rules, below) |
| Threads, scheduling, evaluation times | None | `ingest_engine`'s shards, pool and committer; `query_engine`'s workers (their counts, tasks and shared runs from the parallelism plan) |
| Queries the plan does not answer | None | `QueryEngine::fallback` decides forward or refuse; the route forwards (Query forwarding, below) |
| Deployment inputs | Consumes `DeploymentCapabilities` and `CostInputs` | `planner` supplies them (`backend_capabilities()`) |

Rules:

- The Planner never sees samples, stores, clocks or services; the backend
  never changes a plan.
- Every planned query runs the installed DAG through `asap-executor`, for
  every query shape; each operator has one implementation, the executor's,
  which the Planner's tests use too.
- A plan the backend cannot execute fails at install, before any part of
  it runs: `PlanInstaller` validates it, checks that the query engine
  takes it (`QueryEngine::check`, which starts nothing), then installs it
  into the ingest engine and then the query engine, and the first refusal
  stops it (a query root the query engine cannot compile is refused only
  under `--no-forward`; otherwise that query is forwarded).

### Dependency graph

The goal is the fewest dependencies each crate needs. The test
`integration-tests/tests/crate_graph.rs` checks every `[dependencies]` and
`[dev-dependencies]` edge on every PR, from `cargo metadata`, against these
rules (crates by package name):

| Role | Crates | May depend on (workspace) | May use pinned external crates |
|---|---|---|---|
| Leaves | `common`, `self-instrumentation` | nothing | `common`: at most `asap-types`; `self-instrumentation`: none |
| Ingestion adapters (`ingestion_adapter`) | `ingest-prometheus-remote-write`, `ingest-victoriametrics-remote-write`, `ingest-otlp`, `ingest-file` | `common`; `ingest-engine` (the ingest boundary and the installed engine its route hands requests to); `self-instrumentation` (its decode time); `ingest-prometheus-remote-write` (the shared protobuf wire decoding and Remote Write replies) | `ingest-otlp`: `asap-collector-otlp` only (the OTLP → Prometheus label rules and view-state key names shared with the collector; no planner types) |
| Query adapters (`query_adapter`) | `query-prometheus-http`, `query-clickhouse-http` | `common`; `query-engine` (the query boundary and the engine its routes answer through) | none |
| Storage engine | `storage-engine` | `common`, `self-instrumentation` | `asap-executor` (it implements `DataStore`) |
| Engines | `ingest-engine` (ingest engine), `query-engine` (query engine) | `common`, `self-instrumentation`, `storage-engine`; never each other, never an adapter | `asap-executor`; the ingest engine also `asap-collector-contract` |
| Planner integration | `planner` (`crates/core/planner`) | `common` | `asap-planner`, `asap-types`, `asap-collector-contract` |
| Binaries | `asapdb-server`, `asapdb-cli` (`bins/*`) | everything | any |
| Integration tests | `integration-tests` | everything, including `asapdb-server`'s library (temporary, below) | any |
| Examples | `examples` | everything but the binaries | any |
| Tests (`[dev-dependencies]`) | | the engines may also use `planner` to plan test workloads; no crate but `integration-tests` depends on a binary, and none on `integration-tests` or `examples` | any |

`self-instrumentation` is a shared leaf: the storage engine and both engines
each depend on it directly, not through `storage-engine`. An edge to `storage-engine`
comes from real store reads or writes: both engines read its copy-on-write
snapshot and the executor's record batches, and the ingest engine writes
the views.

The test lists the edges the rules forbid but the workspace still has,
each with the change that removes it, and fails when an entry is no longer
needed, so the list only shrinks:

| Edge | Why it exists | Removed when |
|---|---|---|
| `storage-engine` → `asap_sketchlib` | the store encodes sketch states itself, naming executor kernels and sketch types | ASAPPlanner encodes and decodes each state type, and the store keeps bytes |

One allowed edge is temporary: `integration-tests` → `asapdb-server`, for
the server's library (`DataPlane`, `EngineOptions`, `router`) that the
end-to-end tests and the micro benchmarks build. When that library moves
into a regular crate, the rule becomes "nothing depends on `bins/*`" and
`crates/benchmarks/micro` moves into `examples`.

- Each adapter depends on the engine whose boundary it speaks: a query
  adapter on `query_engine` (`QueryRequest`, `QueryResult`,
  `FallbackClient`), an ingestion adapter on `ingest_engine`
  (`SampleBuilder`, and for `ingest-otlp` the collector view metrics). No engine
  depends on an adapter; besides the adapters' own shared decoding, only the
  binaries, the integration tests and the examples do. The ingestion
  adapters decode samples into the caller's types (below);
  `ingest-victoriametrics-remote-write` reads Remote Write's protobuf
  (zstd-compressed instead of snappy) with `ingest-prometheus-remote-write`'s
  decoder, and `ingest-otlp` uses its in-place protobuf reader and series cache.
- The engines do not depend on each other. There is no store trait, and
  no engine trait: each has one implementation, and a trait is added with
  its second implementation (decision 4).
- Only `asapdb-server` knows every crate. It builds the stores, hands them to
  both engines, owns `PlanInstaller`, and merges the adapters' routers.

### Public API

A library crate's `lib.rs` is its facade: its modules are private, and it
`pub use`s the items other crates use (or defines them itself). Each crate
sets `#![warn(unreachable_pub)]`, which CI's Clippy run denies, so an item
other crates cannot reach is `pub(crate)` or private.
`scripts/public-api.sh` prints each crate's public API with
`cargo public-api` and compares it with the `public-api.txt` next to the
crate's `Cargo.toml`; the `Public API` workflow runs it on every PR, and
`scripts/public-api.sh --update` rewrites the snapshots after a deliberate
change. `common`, `self-instrumentation`, `storage-engine`,
`ingest-engine`, `query-engine` and the six adapters follow this;
`planner` and `asapdb-server`'s library do not yet.

A snapshot names a type of another crate by the module that defines it,
not by the path that crate exports it at: an adapter's snapshot shows
`storage_engine::store::RawSample` or `query_engine::dispatcher::…`. So
when an engine closes its modules, the adapters' snapshots are regenerated
although no adapter's API changes.

The `Public API` workflow is not a required check yet, and it skips draft
PRs. The Planner update PR may change only `Cargo.toml` and `Cargo.lock`,
and a snapshot names Planner types by their module paths, so a Planner
update that moves a type turns this check red on main until a PR runs
`--update`. Still to decide: make the check required, or let the Planner
update run `--update` with `**/public-api.txt` allowed among the files it
may change.

The storage engine's entry point is `open(StorageConfig)`, which returns a
`RawWriter` and a `ViewWriter`, held by the ingest engine, and `Snapshots`,
held by the query engine; a `Snapshot` implements `DataStore`. The view
writer opens the view files and indexes their windows, and starts the
persist and window cache threads; the files, the restart marker and the
cache thread are internal to the storage engine (the crate's tests and the
micro benchmarks reach the view files through the `test-support`
feature). Still staged: the ingest engine builds each shard's `RawData` and
the committer's `ViewStore` itself and publishes them through the writers,
and queues windows on the `PersistPool`; the writers take samples and
windows (`RawWriter::append`, `ViewWriter::commit`) in a later step.

### Control plane → data plane

The contract is the `InstallablePlan`, which is a `PhysicalASAPDAG` plus one
query text per DAG root. Today the control plane writes it as a JSON plan
file, and the data plane installs it at startup with `--plan`. This stays:

```rust
// bins/asapdb-server
struct PlanInstaller { /* the two engines */ }
impl PlanInstaller {
    /// Validates the plan and checks that the query engine takes it
    /// (starting nothing), then installs it into the ingest engine and then
    /// the query engine. Queries see the plan only once the query engine
    /// holds it; if the query engine still refuses it, the ingest engine is
    /// stopped. A refused plan never touches the view directory.
    fn install(&self, plan: InstallablePlan) -> Result<PlanId, InstallError>;
}
```

The control plane has two callers of `install`:
- the plan file at startup, as today;
- later, the workload tracker (#935's `QueryWorkloadTracker`). It records the
  queries the HTTP endpoints receive as a `PlanningWorkload`, decides when to
  replan, calls `plan_installable` and passes the plan to `install`. Like
  #935's I14, v1 installs once.

`DeploymentCapabilities` and `CostInputs` are control-plane inputs. They
describe what this deployment's engines support and what its resources cost.
They are not part of the data plane's interface.

### Data plane parts

These are #935's types, with the same names, so adapters move unchanged.
Each lives in the crate that owns its contract:

```rust
// crates/common: the installed plan both engines install (installer → engines)
struct PlanId(u64);
struct InstalledPlan { id: PlanId, plan: InstallablePlan, parallelism: ParallelismPlan }
struct ParallelismPlan { ingest: IngestParallelism, query: QueryParallelism }   // decided by planner::plan_parallelism, executed by the engines
struct InstallError { message: String }
fn holds_order_sensitive_state(schema: &Schema) -> bool;   // the planner and the ingest engine both apply it

// crates/core/data-plane/query-engine: requests and results (adapters ↔ query engine)
struct QueryRequest { language: QueryLanguage, query: String, eval: QueryEval }
enum QueryEval { Instant { time_ms: i64 }, Range { start_ms: i64, end_ms: i64, step_ms: i64 } }
enum QueryResult { Vector(InstantVector), Matrix(RangeVector), Scalar(Sample), Table(Table) }
type Answer = Arc<Vec<ResultSample>>;   // an instant answer as the query engine returns it natively
struct ResultSample { labels: Arc<LabelSet>, value: f64 }   // labels shared with the stored series: no copy

// Query (QueryEngine → its executor engine): the two enums are crate-private like
// ExecutorQueryEngine; QueryEngineError is public, carried by NotAnswered::EngineError
enum AnswerSource { Planned { plan: PlanId, root: PhysicalASAPNodeId } }
enum EngineQueryResult { Ready { result: QueryResult }, NotReady }
struct QueryEngineError { message: String }

// Fallback (data-plane → query adapters)
trait FallbackClient {
    async fn execute(&self, req: &QueryRequest, headers: &[(String, String)])
        -> Result<FallbackResponse, FallbackError>;   // status, content type, body: no HTTP crates
}

type LabelSet = BTreeMap<String, String>;
const MAX_RANGE_STEPS: i64;
pub use asap_executor::planner::workload::{QueryLanguage, SqlDialect};   // asap-types' names, with QueryRequest
pub use storage_engine::MAX_TIME_MS;                          // the time bound a request stays within

// crates/core/data-plane/ingest-engine: the ingest boundary (ingestion adapters → engine)
trait SampleBuilder { type Series: Copy; type Sample; fn intern(..) -> Self::Series; fn sample(..) -> Self::Sample; }
struct CollectorViewMetric<Series> { name, metadata, series: Vec<CollectorPointSeries<Series>> }   // otlp → collector module
pub use storage_engine::MAX_TIME_MS;

// crates/core/data-plane/storage-engine
const MAX_TIME_MS: i64;   // the largest time, either side of the epoch, the data plane takes
fn wall_clock_ms() -> i64;   // re-exported by query_engine for the query adapters
```

The engines are concrete types with inherent methods, installed by
`asapdb-server` and called by the adapters' routes:

```rust
// crates/core/data-plane/ingest-engine
impl IngestEngine { fn install(&self, plan: &InstalledPlan) -> Result<(), InstallError>; }
impl InstalledPrecompute {   // what `IngestEngine::installed` returns once a plan is installed
    fn try_ingest(&self, samples: Vec<RawSample>) -> Result<Option<SignViolations>, IngestError>;   // Busy: back-pressure
    async fn ingest_collector_states(&self, metrics: Vec<CollectorViewMetric<&'static Series>>)
        -> Result<CollectorStateIngestReport, IngestError>;   // ViewIdentity: a metric does not parse
}
// crates/core/data-plane/query-engine
impl ExecutorQueryEngine {
    fn install(&self, plan: InstalledPlan) -> Result<(), InstallError>;
    async fn execute(&self, source: &AnswerSource, request: &QueryRequest)
        -> Result<EngineQueryResult, QueryEngineError>;
}
```

#935 also has `IngestEngine`, `QueryEngine`, `ViewStore` and
`RawDataStore` traits. The backend has one implementation of each, so it
has no trait; each is added with its second implementation (decision 4).
Ingest routes hand samples to the ingest engine directly, and the
engines read and write `storage_engine`'s stores directly. The ingest
engine checks each sample against the sign its metric's data workload
declares before it queues it (`declared_signs`), refuses a request with
`Busy` when a queue is full (back-pressure, which the routes answer with
503), and in forward mode delivers each accepted Remote Write body to the
raw store (`raw_forward`); the routes only map its errors to their
protocol's replies.

`QueryEngine` (in `query-engine`) resolves each request against the
installed plan's query texts, runs it, and says why it did not answer
(`NotAnswered`: unmatched, not ready, or an engine error), as #935
specifies; `QueryEngine::fallback` turns that into forward or refuse. On
the Prometheus routes' hot path (`QueryEngine::instant` and `range`) it
returns the native answer type (`Answer`) instead of a `QueryResult`, so a
query does not copy every series' labels.

The same holds on the ingest side. An ingest adapter builds no boundary
batch type: its decoder takes the caller's series and sample types
(the ingest engine's `SampleBuilder`, which every ingestion adapter's
decoder builds through). Each ingestion adapter's route decodes with the
ingest engine's `InterningSampleBuilder`, which interns each new series into the store's
series table, so a Remote Write or OTLP request decodes straight into the
ingest engine's samples, with no label copied per sample.

The Prometheus HTTP routes forward what the plan does not answer verbatim:
`PrometheusHttpFallback::forward` sends the request's method, path, query
string, headers and body unchanged, so the response is byte-identical to the
server's. `PrometheusHttpFallback` also implements `FallbackClient`.

The ClickHouse routes have no request to forward verbatim, so they use the
seam: they parse a request into a `QueryRequest`, call
`QueryEngine::answer` (with `QueryResult`), and
send what the plan does not answer to ClickHouse's `FallbackClient`
(`ClickHouseHttpFallback`). A ClickHouse SQL request
is the plan's when it is a planned SQL query but for its window's absolute
time (`sql_window`); the control plane plans SQL workloads over tables that
are stored metrics (`SqlTable`), so a `Table` scan reads its metric's
samples.

`PlanInstaller` installs once, as #935's I14 does: the engines refuse a
second plan. A retryable install comes with tracker-delivered plans.

### Routes

`asapdb-server` serves its own routes and merges each adapter's router:

- always: `POST /api/v1/write` (Remote Write), `/api/v1/query` and
  `/api/v1/query_range`, `/api/v1/status/asap` (the installed plan and
  ingestion counters), `/metrics`, `POST /api/v1/precompute/watermark` (an
  event-time barrier) and `/-/ready`;
- with forward mode off: `POST /api/v1/import` (VictoriaMetrics Remote
  Write) and `POST /v1/metrics` (OTLP over HTTP). Forward mode delivers
  only Remote Write bodies to the raw store, which would miss their samples;
- with forward mode on: every other path, proxied to the raw store;
- always: `GET`/`POST /clickhouse/query` and `GET /clickhouse/ping`
  (unanswered queries forwarded with `--clickhouse-url`, else refused, in
  forward mode too).

`/metrics` is rendered by `self_instrumentation::render_metrics` from the
measurements it keeps and plain gauges `asapdb-server` reads from the
engines and stores, so `self-instrumentation` stays a leaf; the server
mounts the route.

### Ingestion rules

- **Watermark.** One, kept by the ingest coordinator: the newest sample of
  any shard, capped at the wall clock, less `--allowed-lateness-ms`
  (default 15 s), a producer's barrier, or the idle watermark (decision 5),
  whichever is latest; it never goes back. It moves only
  behind a flush that every shard has run, and a shard with nothing queued
  answers the flush at once, so an idle shard does not hold it. A shard
  that answered a flush routes no more samples until it has the routing
  of that pass, so a sample is never routed by the windows open before a
  pass closed one. A refresh
  group's window `(e − W, e]` closes when the watermark reaches `e`; a
  window with no sample is refreshed too, and stored empty.
- **Future samples.** A sample more than `--max-future-ms` (default 5 min)
  ahead of the wall clock is dropped and counted
  (`samples_dropped_future`).
- **Repeated samples.** A sample at a time its series already has (a
  sender's retry, or an overlapping batch) is dropped on its ingest shard
  before raw data or push mode see it, in window and push mode: the first
  value is kept, as Prometheus does, and the others, whatever their
  values, are counted (`samples_duplicate`,
  `asap_samples_total{outcome="dropped_duplicate"}`). Each shard keeps a
  set of `(series, time)` per pane the watermark has not passed (a late
  sample reads its pane's times back from raw data once), so the check is
  one hash lookup per sample however many requests share a time.
- **Late samples.** A sample of a window already committed, while the
  window is within its views' retention, is merged into it
  (`samples_merged_late`): the committer batches a window's late samples,
  runs the window's views over them alone, merges the resulting states
  into the committed ones (and the change into the committed windows of
  the groups that read those views), replaces the window in the view
  store and in its file, and makes the cached query results that read it
  stale. The window then holds what it would have held had the samples
  come on time. A group whose states depend on the order of their
  samples (counters for `rate`/`increase`, `irate`) is not merged: it
  keeps its raw samples for its views' retention, those behind every
  window still to close as compressed XOR chunks (Prometheus-style:
  delta-of-delta timestamps, XOR'd values), and its window is computed
  again from them, late samples included, replacing the stored one. The
  windows built from it are computed again from the narrower windows,
  which are kept as long as those wider windows reach back (their
  retention plus their width), so a late sample within the widest
  level's retention always reaches every level. KLL sketches
  (within their error bound) and floating-point sums (in their last bits)
  are merged. A sample beyond retention, with no window still to close
  and no query-time `Scan`'s look-back to take it, is dropped
  (`samples_dropped_late`). One a query-time `Scan` still reads is also
  stored as raw data.
- **First window.** The first window each refresh group sees may have
  started before the data plane did, so it is skipped
  (`windows_skipped_first`), unless `--stream-start-ms` says where the
  producers' stream starts.
- **Back-pressure.** When more than `--max-queued-samples` (default
  2,000,000) samples wait for the engine, Remote Write and OTLP get 503
  (`IngestError::Busy`), which senders retry; a stopped engine gives 500.
- **Event-time barrier.** `POST /api/v1/precompute/watermark?time_ms=T`
  states that every sample at or before `T` was written. Once every write
  acknowledged before it has run, every window with `end <= T` closes, so
  the last window of a series that stopped sending is refreshed. `T` is
  capped at the wall clock; a repeated or lower `T` does nothing; input
  stays open; a later sample for a closed window is late, and merged
  into it within retention (Late samples). With several
  producers, send it only after all of them have written through `T`.

### Query forwarding

`QueryEngine` resolves a request against the plan's query texts and runs
it; `QueryEngine::fallback` decides what happens to what the plan does not
answer, and the route carries it out:

- **Forwarded** (default): to `--prometheus-url`, or to the raw store in
  forward mode (`--raw-store-url`). The response carries
  `x-asap-execution: forwarded`; a planned query that was `NotReady` or hit
  an engine error also carries the reason in `x-asap-forward-reason`. An
  unmatched query has no reason.
- **Refused** (`--no-forward`): every answer must come from the plan. A plan
  with a query the query engine cannot run is refused at install, and an
  unanswered query returns 422 (`errorType: execution`) with the reason and
  `x-asap-execution: refused`. `--no-forward` cannot be combined with
  `--raw-store-url` or `--clickhouse-url`.

### Where the backend differs from #935

| Topic | #935 (ASAPQuery) | Backend | Proposal |
|---|---|---|---|
| Query engine | ASAPPlanner's DataFusion query-time engine (ProjectASAP/ASAPPlanner#1468, a merged proposal, not yet code) | `asap-executor` | Keep `asap-executor` inside `crates/core/data-plane/query-engine`'s `ExecutorQueryEngine`. Switching later changes only `crates/core/data-plane/query-engine`; a `QueryEngine` trait comes if both engines are kept |
| Ingest engine | a new push engine modeled on ASAPQuery's precompute engine | ingest shards + push precompute + the executor's ingestion (docs/design/parallel-precompute.md) | Keep ours, `crates/core/data-plane/ingest-engine`'s `IngestEngine` |
| View state | opaque `Arc<dyn Any>` behind a `ViewStore` trait, in memory only, durability deferred | hot tier of decoded windows plus compact on-disk segments | `storage_engine` keeps its own state codecs; no `ViewStore` trait until a second store exists |
| View id | `(PlanId, PhysicalASAPNodeId)` | the plan file's hash, the refresh group and the node id | Keep it; a `PlanId` in the key comes with a second installed plan. On-disk recovery across plans needs ProjectASAP/ASAPPlanner#1429, as in #935 |
| Raw data | `RawDataStore` in memory | raw samples in `storage_engine`'s store, plus optional forward to a raw store | No `RawDataStore` trait; the forward is `PrometheusHttpFallback::forward` plus an ingest tee in `ingest_prometheus_remote_write`'s route (`ingest_engine::RawForwarder`) |
| Sketch kernels | move out of `asap-executor` into a shared ASAPPlanner crate (#935's decision 48) | through `asap-executor` and `asap_sketchlib` | No change until that crate exists |
| Adapters' dependency | the whole engine crate | the engine whose boundary the adapter speaks (`query_engine` or `ingest_engine`) | as in #935; the boundary types live in that engine, by the owner rule |
| SQL and Query DSL queries | planned and answered from views | ClickHouse SQL planned over tables that are stored metrics; no Query DSL frontend | ClickHouse SQL answered from the plan; Query DSL forwarded |

## Decisions

1. **The boundary types live in this repository**, each in the crate that
   owns its contract, with `crates/common` for the few no crate owns. This
   work changes neither ASAPPlanner nor ASAPQuery. The types keep #935's
   names and shapes, so ASAPQuery's adapters can move here without changes.
2. **The workload tracker lives in `planner`.** It produces a planning
   input. The query adapters only report each query they receive to it.
3. **No repository rename for now.** The executables are named after their
   packages, `asapdb-server` and `asapdb-cli` (first `data_plane` and
   `planner`); the repository keeps its name.
4. **A trait is added with its second implementation.** `FallbackClient` has
   two (Prometheus, ClickHouse), called through `dyn` per
   forwarded request. The engines and stores have one each, so they are
   concrete types; #935's `IngestEngine`, `QueryEngine`, `ViewStore` and
   `RawDataStore` come back when a second engine or store does.
5. **An idle stream's last windows close by wall-clock time.** While no
   sample arrives, event time is taken to advance with the wall clock. The
   coordinator keeps an idle watermark `t + (now − a) − L − G`: `t` the
   newest sample time (capped at `a`), `a` the wall-clock time of the flush
   that last ran a sample, `L` `--allowed-lateness-ms`, `G` a 1 s wait
   for samples still in flight (`IN_FLIGHT_SAMPLES_WAIT_MS`);
   `now − a` is measured on the monotonic clock (`Instant`), so a step of
   the system clock does not move it. A
   window `(e − W, e]` so closes once no sample has come for
   `e − t + L + G`, at most `W + L + G`. Counting from `t`, not from `now`,
   a stream whose event time lags the wall clock (a replay or backfill)
   closes no window earlier than if it kept sending.
   - One idle watermark over all shards, kept by the coordinator. A sample
     ingestion keeps, on any shard, resets `a`; unrouted, late and future
     samples do not.
   - The coordinator checks it every tick (100 ms). When it would close a
     window, the coordinator first flushes every shard, as for a barrier,
     and takes `now` and `a` at that flush, so samples still queued reset
     `a` and close nothing.
   - The barrier is unchanged; the latest of the three closes.
   - A sample for a window closed this way is late, as any other: merged
     into the window within its views' retention (`samples_merged_late`),
     dropped and counted beyond it (`samples_dropped_late`), so a producer
     that pauses and resumes loses no window.
   - Windows closed ahead of the samples and barriers are counted
     (`asap_windows_closed_by_wall_clock_total`).
   - Nothing closes before the first sample, and after a restart nothing
     closes by wall clock until a sample arrives; `--stream-start-ms` only
     makes the first window complete, as before.
   - A stream whose event time runs slower than the wall clock with gaps
     longer than `L + G` breaks the assumption: its windows close early
     and are answered from part of their samples until the rest merge in.
     A larger `--allowed-lateness-ms` avoids the partial answers.

## Alternatives considered

- **Shape-matched fast paths** (hand-written code for common query shapes
  beside the DAG). Rejected: every shape would need a second
  implementation kept in step with the DAG, and they cannot cover arbitrary
  roots. The data plane always runs the DAG; speed comes from the
  executor's columnar operators.
- **View identity, layout and eviction in ASAPPlanner.** Rejected: they are
  deployment concerns. The Planner states each view's computation, timing
  and retention; `storage_engine` decides how to keep it.
- **Row-at-a-time execution.** Replaced: per-row values, clones, grouping
  keys and memory accounting dominated CPU, while the sketch kernels were a
  small part. The executor works on Arrow column batches with state
  columns.
- **The runtime deriving storage needs from the DAG.** Replaced: the plan's
  `materialized_views()` and `raw_data_retention()` give each view's
  retention (range spans included) and each raw metric's look-back.
- **Storing only raw-data panes.** Rejected: the plan also stores rollups
  and multi-level windows; keeping only panes would recompute them at every
  evaluation or refuse them at install.
