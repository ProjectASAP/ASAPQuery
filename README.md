<div align="center">

<img src=".github/assets/asapdb-mark.svg" alt="AsapDB logo" width="96">

# AsapDB

**Fast answers to the PromQL and SQL queries you ask over and over.**

[![CI](https://img.shields.io/github/actions/workflow/status/ProjectASAP/AsapDB/mvp-ci.yml?branch=main&label=CI)](https://github.com/ProjectASAP/AsapDB/actions/workflows/mvp-ci.yml)
[![Public API](https://img.shields.io/github/actions/workflow/status/ProjectASAP/AsapDB/public-api.yml?branch=main&label=public%20API)](https://github.com/ProjectASAP/AsapDB/actions/workflows/public-api.yml)
[![Planner snapshots](https://img.shields.io/github/actions/workflow/status/ProjectASAP/AsapDB/corpus-snapshots.yml?branch=main&label=planner%20snapshots)](https://github.com/ProjectASAP/AsapDB/actions/workflows/corpus-snapshots.yml)
[![License: MIT](https://img.shields.io/github/license/ProjectASAP/AsapDB)](LICENSE)

[Quickstart](docs/user-guide/getting-started/quickstart.md) ·
[User guide](docs/user-guide/index.md) ·
[Developer guide](docs/developer-guide/index.md) ·
[Website](https://projectasap.github.io/)

</div>

Dashboards and alerts ask the same queries every few seconds, and most
databases rescan the raw samples each time. AsapDB takes those queries up
front, plans which small summaries (sketches and exact aggregates) answer
them, and keeps the summaries up to date as data arrives.

- **Drop-in or standalone.** Put it in front of Prometheus or ClickHouse and
  it forwards every query it has no plan for, or run it as the only store.
- **Accuracy you choose.** Set an error target per query, or ask for exact
  answers. The planner picks the cheapest plan that meets every target.
- **Shared work.** One summary can serve many queries and window lengths.
- **Works with your tools.** Add it to Grafana as a Prometheus data source.

| Send data with | Query with |
|---|---|
| Prometheus Remote Write, OTLP (HTTP and gRPC), VictoriaMetrics import, CSV or JSON-lines files | Prometheus HTTP API (PromQL), ClickHouse HTTP interface (SQL) |

## How it works

```mermaid
flowchart LR
    W[Your queries and<br/>accuracy targets] --> P[asapdb-cli plan]
    P -->|plan.json| S[asapdb-server]
    D[Samples] --> S
    G[Grafana or any client] <-->|query / answer| S
    S <-.->|queries not in the plan| B[(Prometheus or ClickHouse)]
```

More in [plan and summaries](docs/user-guide/concepts/plan-and-summaries.md)
and [two ways to run AsapDB](docs/user-guide/two-ways-to-run.md).

## Quick start

You need Docker with Compose, and Rust for the sample-data generator.

**1. Start AsapDB** with the bundled
[example workload](docs/examples/planner-layering-example1.json) of two
PromQL queries. The first run builds the image.

```sh
git clone https://github.com/ProjectASAP/AsapDB
cd AsapDB
docker compose -f deployment/docker-compose.yml up --build -d
```

**2. Send sample data** for 90 seconds:

```sh
cargo run --release -p asap-examples --example remote_write_load -- \
  127.0.0.1:8088 http_requests_total 0 20 1 90 $(($(date +%s) * 1000)) 1
```

**3. Ask a planned query** right after:

```sh
curl -sG -i http://localhost:8088/api/v1/query \
  --data-urlencode 'query=sum by (job) (rate(http_requests_total[1m]))'
```

`x-asap-execution: plan` in the reply means AsapDB answered from its plan;
`forwarded` means the query went to Prometheus.

Next: [use it with your own Prometheus and Grafana](docs/user-guide/getting-started/drop-in-quickstart.md),
[build from source](docs/user-guide/getting-started/installation.md), or
read the [step-by-step quickstart](docs/user-guide/getting-started/quickstart.md).

## Status

AsapDB is under active development. There are no published images or crates
yet, and a query is answered from the plan only when its text matches the
workload's. See the [limits in v1](docs/user-guide/workload/v1-limits.md).

This repository was called ASAPQuery until December 2026. The earlier
engine is at tag
[`legacy-asapquery-dec-24-2026`](https://github.com/ProjectASAP/AsapDB/tree/legacy-asapquery-dec-24-2026).

## Documentation

| Guide | For |
|---|---|
| [User guide](docs/user-guide/index.md) | Running AsapDB: workloads, loading data, querying, operating |
| [Library user guide](docs/library-user-guide/index.md) | Embedding the planner in your own Rust program |
| [CLI reference](docs/cli-reference/index.md) | Every command and flag |
| [API reference](docs/api-reference/index.md) | HTTP routes and file formats |
| [Developer guide](docs/developer-guide/index.md) | Architecture, [repository layout](docs/developer-guide/repo-layout.md), testing, how-tos |
| [Design docs](docs/design/) | Why the system is built this way |

## Contributing

Bug reports, questions and pull requests are welcome:
[open an issue](https://github.com/ProjectASAP/AsapDB/issues) or start with
[build and test](docs/developer-guide/build-and-test.md). Before you push:

```sh
cargo fmt --all -- --check
cargo clippy --workspace --all-targets --locked -- -D warnings
ulimit -n 65536   # the end-to-end tests open more files than the common default of 1024
cargo test --workspace --locked
scripts/public-api.sh   # needs a one-time scripts/public-api.sh --install
```

After an intended API change, `scripts/public-api.sh --update` rewrites the
snapshots. The CI checks outside cargo are in
[scripts/ci/README.md](scripts/ci/README.md).

## About

AsapDB is part of [ProjectASAP](https://projectasap.github.io/), a research
project at Carnegie Mellon University and the University of Maryland.
Contact us at [contact@projectasap.dev](mailto:contact@projectasap.dev).

AsapDB is released under the [MIT License](LICENSE).
