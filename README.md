[![MVP CI](https://github.com/ProjectASAP/ASAPQuery/actions/workflows/mvp-ci.yml/badge.svg)](https://github.com/ProjectASAP/ASAPQuery/actions/workflows/mvp-ci.yml)

# ASAPQuery

ASAPQuery is the data plane that executes
[ASAPPlanner](https://github.com/ProjectASAP/ASAPPlanner)'s plans for PromQL
and SQL workloads. The Planner decides which summaries to build, how to
share them and what to materialize; the backend supplies its deployment
inputs, then runs the selected `PhysicalASAPDAG` as given, with an ingest
engine (Remote Write, OTLP, files in), a query engine (Prometheus and
ClickHouse query APIs out) and a storage engine for raw data and
materialized views.

```text
PlanningWorkload (JSON) ──asapdb-cli──> plan.json (InstallablePlan) + report.json
                                            │
             samples in ──> asapdb-server ──> query answers out
```

## Quick start

The full walk-through is the [quickstart](docs/user-guide/getting-started/quickstart.md).
These steps run the bundled Example 1 workload
([docs/examples/planner-layering-example1.json](docs/examples/planner-layering-example1.json)).
Every field of a workload file is in the [workload file format](docs/api-reference/formats/workload-file.md).

**1. Install.**

```sh
cargo build --release -p asapdb-server -p asapdb-cli
# or: docker compose -f deployment/docker-compose.yml up --build   (plans Example 1, serves :8088)
```

**2. Connect it to your data.**

```sh
target/release/asapdb-cli plan --workload docs/examples/planner-layering-example1.json --out plan.json
target/release/asapdb-cli check --plan plan.json \
  --workload docs/examples/planner-layering-example1.json   # the server's flags, checked offline
target/release/asapdb-server --plan plan.json \
  --workload docs/examples/planner-layering-example1.json \
  --prometheus-url http://localhost:9090   # listens on 0.0.0.0:8088; unplanned queries go here
```

Then send samples: Prometheus `remote_write` to
`http://localhost:8088/api/v1/write`, OTLP/HTTP to `/v1/metrics` (gRPC with
`--otlp-grpc-listen 0.0.0.0:4317`), VictoriaMetrics to `/api/v1/import`, or
a CSV/JSON file at startup with `--ingest-file data.csv` (or to a running
server with `asapdb-cli import --ingest-file data.csv ...`).

**3. Run your first query.**

```sh
curl -sG -i http://localhost:8088/api/v1/query \
  --data-urlencode 'query=sum by (job) (rate(http_requests_total[1m]))'
# or, as a table:
target/release/asapdb-cli query 'sum by (job) (rate(http_requests_total[1m]))'
target/release/asapdb-cli status   # the installed plan, watermark and sample counts
```

`x-asap-execution: plan` means the plan answered; `forwarded` means
Prometheus did. Add `http://localhost:8088` as a Prometheus data source in
Grafana; `/metrics` serves the server's own measurements. Every flag:
[CLI reference](docs/cli-reference/index.md).

## Architecture

| Crate | Role |
|---|---|
| `bins/asapdb-cli` | `asapdb-cli` executable: `plan` (workload → plan file and collector views file), `parallelism`, `check`; `query`, `import`, `status` against a running server |
| `bins/asapdb-server` | `asapdb-server` executable: runs `asap-data-plane-server`'s startup, binds and serves |
| `crates/core/asap-data-plane-server` | the server's flags and startup, wiring, plan install, status, barrier and `/metrics` routes |
| `crates/core/planner/` | the planner library: the `asap-planner` facade, `asap-types`, `asap-executor`, the frontends, stages 0–3, the accuracy and cost models and the `asap_planner` command line ([crates/core/planner/asap-planner/README.md](crates/core/planner/asap-planner/README.md), [library user guide](docs/library-user-guide/index.md)) |
| `crates/core/data-plane/asap-ingest-engine` | ingest shards, precompute of views refreshed at ingestion, back-pressure |
| `crates/core/data-plane/asap-query-engine` | matches queries to the plan, answers them, result cache, fallback |
| `crates/core/data-plane/asap-storage-engine` | raw samples and views: memory tier, segments, persistence |
| `crates/core/data-plane/asap-installed-plan` | the plan both engines install (`InstalledPlan`, `PlanId`, `InstallError`) |
| `crates/adapters/asap-ingest-*` | Prometheus and VictoriaMetrics Remote Write, OTLP (HTTP and gRPC), CSV/JSON files |
| `crates/adapters/asap-query-*` | Prometheus HTTP API and ClickHouse HTTP routes, with their fallback clients |
| `crates/asap-self-instrumentation` | the backend's measurements of itself and their `/metrics` text |
| `asap-integration-tests` | end-to-end tests and the crate-graph check |
| `asap-examples` | runnable examples, such as the `remote_write_load` generator and the library guide's `plan_a_workload` |
| `tools/planner` | the planner's manual developer tools (DAG viewer, calibration gate, planner benchmark) |
| `crates/benchmarks` | micro benchmarks and profiling scripts (not a crate) |
| `eval` | comparisons with other systems and the live demo ([eval/README.md](eval/README.md)) |

## Use the planner as a library

The planner is also a Rust library you can embed: give it a workload and a
description of your deployment, get back the plan file. Depend on
`asap-planner` by git tag and call `asap_planner::plan_installable`; the
[library user guide](docs/library-user-guide/index.md) shows how, with an
example CI runs (`cargo run -p asap-examples --example plan_a_workload`).

## Documentation

- [User guide](docs/user-guide/index.md): quickstart, workloads, loading data, querying, operating.
- [Library user guide](docs/library-user-guide/index.md): embedding the planner in your own program.
- [CLI reference](docs/cli-reference/index.md): every command and flag, generated from the code.
- [API reference](docs/api-reference/index.md): the HTTP routes and their replies, and the workload, plan and deployment-capabilities file formats.
- [Developer guide](docs/developer-guide/index.md): architecture, repository layout, testing, how-tos, debugging.
- [docs/design/](docs/design/): per-feature design records, the planner's in [docs/design/planner/](docs/design/planner/README.md).

## Development

```sh
cargo fmt --all -- --check
cargo clippy --workspace --all-targets --locked -- -D warnings
ulimit -n 65536   # the end-to-end tests open more files than the common default of 1024
cargo test --workspace --locked
scripts/public-api.sh            # check each library crate's public API snapshot
scripts/public-api.sh --update   # rewrite the snapshots after an API change
```

`scripts/public-api.sh --install` installs the pinned nightly toolchain
and `cargo-public-api` it needs. The planner is part of this workspace
(`crates/core/planner/`); the CI checks outside cargo are in
[scripts/ci/README.md](scripts/ci/README.md).
