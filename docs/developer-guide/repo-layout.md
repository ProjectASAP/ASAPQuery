# Repository layout

What each folder of the repository holds and how packages are named. Which
crate may depend on which is in [Crate graph](architecture/crate-graph.md);
why the system is split this way is in [Architecture](architecture/overview.md).

This repository was named ASAPQuery until December 2026. "ASAPQuery" in
comments, design docs and `eval/` means the earlier engine, kept at tag
`legacy-asapquery-dec-24-2026`.

## Folder tree

```text
AsapDB/
├── Cargo.toml                         # workspace
├── bins/                              # binary crates; nothing depends on them
│   └── asapdb/                        # the one executable: serve, check, plan, explain, status, query
├── crates/
│   ├── adapters/
│   │   ├── asap-ingest-file/
│   │   ├── asap-ingest-otlp/
│   │   ├── asap-ingest-prometheus-remote-write/
│   │   ├── asap-ingest-victoriametrics-remote-write/
│   │   ├── asap-query-clickhouse-http/
│   │   └── asap-query-prometheus-http/
│   ├── core/
│   │   ├── planner/                   # the planner library: one crate per folder (below), and calibration/
│   │   ├── asap-data-plane-server/    # the server's flags, startup, planning, install and routes
│   │   └── data-plane/
│   │       ├── asap-collector-contract/  # the collector <-> data plane wire contract
│   │       ├── asap-ingest-engine/
│   │       ├── asap-installed-plan/
│   │       ├── asap-query-engine/
│   │       └── asap-storage-engine/
│   ├── asap-self-instrumentation/
│   └── benchmarks/                    # not a crate: micro/ and scripts/
├── asap-integration-tests/
├── asap-examples/
├── eval/
├── deployment/
├── quickstart/
├── demo/
├── tools/
│   └── planner/                       # the planner's manual developer tools (DAG viewer, calibration gate, …)
├── scripts/
│   └── ci/                            # CI check scripts
└── docs/
    ├── user-guide/                    # operators: run AsapDB
    ├── library-user-guide/            # developers embedding the planner
    ├── developer-guide/               # contributors (this page)
    ├── cli-reference/
    ├── api-reference/                 # HTTP routes, Rust crates, formats/
    ├── design/                        # design records, not on the docs site; planner/
    └── examples/                      # bundled workloads the tests read
```

## What each folder holds

| Path | Holds |
|---|---|
| `bins/asapdb/` | The one executable, one file per subcommand: `serve` (binds the ports, plans or reads the plan, serves, shuts down), `check` (validates settings and files), `plan` (workload → plan file, collector views file), `explain` (a plan's parallelism as text, JSON or HTML); `status`, `query` (HTTP to a running server) |
| `crates/core/asap-data-plane-server/` | The data plane as a server, short of binding its ports: the deployment settings (`Settings`), what a server starts from and the plan it saves (`startup`), wiring of storage, engines and adapters, plan install (`PlanInstaller`), status, readiness, event-time barrier and `/metrics` routes (`DataPlane`, `router`); planning a workload with the planner for this data plane and the plan file (`planning`), the collector-views file (`collector_views_file`) |
| `crates/core/planner/` | The planner library, one crate per folder: the facade `asap-planner`; `asap-types` (the shared contract: plan IR and plan types); `asap-memo` (the memo and the types one stage hands the next, the planner's internal working state; Stage 0's copy-in is `Memo::from_queries`); `asap-executor` (the runtime the data plane executes plans with); the frontends `asap-frontend-*`, `asap-sql-function-catalog` and the vendored `metricsql_common` and `metricsql_parser` (not a workspace member); the stages `asap-stage1-pass1-per-computation-candidates`, `asap-stage1-pass2-reuse-candidates`, `asap-stage2-physical-optimization`, `asap-stage3-plan-selection`; the phases after Stage 3 `asap-source-pushdown` (which nodes a source such as the collector computes before ingest) and `asap-parallelism` (how the engines parallelize the plan, and its viewer); the models `asap-accuracy`, `asap-cost`; `asap-planner-cli` (the `asap_planner` command line), `asap-devtools`, `asap-planner-integration-tests`; and `calibration/` (measured cost files, not a crate). See the [planner developer docs](planner/index.md) |
| `crates/core/data-plane/asap-ingest-engine/` | Ingest shards, ingest coordinator, precompute pool and committer, declared-sign check, back-pressure, writes to the existing database; the ingest boundary (`SampleBuilder`) |
| `crates/core/data-plane/asap-query-engine/` | `QueryEngine`: matches a query to the plan, runs it on the query workers, says whether to forward; SQL window matching, result cache; the query boundary (`QueryRequest`, `QueryResult`, `FallbackClient`) |
| `crates/core/data-plane/asap-storage-engine/` | Raw samples and views: memory tier, window cache, segments, persistence, persist threads |
| `crates/core/data-plane/asap-installed-plan/` | The plan both engines install: `InstalledPlan` (the plan, its `PlanId` and its `ParallelismPlan`), `InstallError` |
| `crates/core/data-plane/asap-collector-contract/` | The collector ↔ data plane wire contract, which the collector repository builds against: `collector-views.json` (`CollectorViewsFile`, built by `CollectorViewsFile::new`), the state-sequence frame, the view metadata and state keys, the exact-state header, `ViewMatchKey`, and the OTLP → Prometheus label rules with their golden table |
| `crates/asap-self-instrumentation/` | The backend's measurements of itself and their `/metrics` text |
| `crates/adapters/asap-ingest-prometheus-remote-write/` | Remote Write v1, `POST /api/v1/write`, and the copy for the existing database; its protobuf reader, series cache and replies serve the other ingest adapters |
| `crates/adapters/asap-ingest-victoriametrics-remote-write/` | VictoriaMetrics Remote Write (zstd), `POST /api/v1/import` |
| `crates/adapters/asap-ingest-otlp/` | OTLP metrics over HTTP (`POST /v1/metrics`) and gRPC (`MetricsService`) |
| `crates/adapters/asap-ingest-file/` | CSV and JSON-lines files at startup (the `file` data source) |
| `crates/adapters/asap-query-prometheus-http/` | Prometheus HTTP API (`/api/v1/query`, `/api/v1/query_range`) and its fallback client |
| `crates/adapters/asap-query-clickhouse-http/` | ClickHouse HTTP routes (`/clickhouse/query`, `/clickhouse/ping`) and their fallback client |
| `crates/benchmarks/` | Micro benchmarks (`micro/`, built as examples of `asap-data-plane-server`) and profiling scripts (`scripts/`) |
| `asap-integration-tests/` | End-to-end tests, their workloads, and the crate-graph check |
| `asap-examples/` | Runnable examples (`cargo run -p asap-examples --example <name>`), such as `remote_write_load` and the library guide's `plan_a_workload` |
| `eval/` | Comparisons with other systems; see [eval/README.md](https://github.com/ProjectASAP/AsapDB/blob/main/eval/README.md) |
| `deployment/` | Docker image, the Docker Compose deployment (`standalone.yml`, `drop-in.yml`, AsapDB's settings in `asapdb.yaml`), and `monitoring/` (Prometheus, exporters, Grafana) |
| `quickstart/` | The same deployment with an example: `standalone.yml` and `drop-in.yml` include those of `deployment/` and add the workload `workload.json`, a generator of sample data and a Grafana dashboard |
| `demo/` | Docker Compose demo: the deployment next to Prometheus or VictoriaMetrics, with a dashboard of cost, performance and accuracy |
| `tools/planner/` | The planner's manual developer tools: `dag-viewer/`, `calibration_gate/`, `planner-bench/`, `clickhouse/`, `metrics_observability/` |
| `scripts/` | `public-api.sh`, and `ci/`: the CI check scripts (planner external-consumer build, vendored MetricsQL parser baseline, docs check) |
| `docs/` | Product docs, laid out as the docs site publishes them: `user-guide/`, `library-user-guide/`, `developer-guide/` (this page), `cli-reference/`, `api-reference/` (with `formats/`); `design/` records (`design/planner/` for the planner), not published; `examples/` workloads |

## Names

- Each leaf folder is one crate. A package is named exactly after its
  folder: `crates/core/data-plane/asap-ingest-engine` is package
  `asap-ingest-engine`, written `asap_ingest_engine::` in code; `crates/adapters/asap-ingest-otlp`
  is `asap-ingest-otlp`; `crates/core/planner/asap-types` is `asap-types`.
- The grouping folders `bins/`, `crates/`, `crates/adapters/`,
  `crates/core/`, `crates/core/data-plane/` and `crates/core/planner/` hold
  only crates and grouping folders, no package of their own. The exceptions,
  `crates/benchmarks/` and `crates/core/planner/calibration/` (not crates),
  are listed in the crate-graph test's `GROUPING_FOLDER_EXCEPTIONS`, which
  only shrinks.
- A crate is under `crates/core/planner/` exactly when it is a planner crate.

## `crates/benchmarks/` versus `eval/`

- `crates/benchmarks/` measures the backend alone and guards against
  regressions. It runs often and needs only this repository.
- `eval/` compares the backend with other systems. It installs other
  systems, runs long and writes large results, which stay out of git
  (`eval/.gitignore`). Private workloads and anything derived from them
  never go into `eval/`.
