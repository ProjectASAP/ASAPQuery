<div align="center">

<img src=".github/assets/asapdb-mark.svg" alt="AsapDB logo" width="96">

# AsapDB

**Redesigning the database for the agentic era**

[![CI](https://img.shields.io/github/actions/workflow/status/ProjectASAP/AsapDB/mvp-ci.yml?branch=main&label=CI)](https://github.com/ProjectASAP/AsapDB/actions/workflows/mvp-ci.yml)
[![Public API](https://img.shields.io/github/actions/workflow/status/ProjectASAP/AsapDB/public-api.yml?branch=main&label=public%20API)](https://github.com/ProjectASAP/AsapDB/actions/workflows/public-api.yml)
[![Planner snapshots](https://img.shields.io/github/actions/workflow/status/ProjectASAP/AsapDB/corpus-snapshots.yml?branch=main&label=planner%20snapshots)](https://github.com/ProjectASAP/AsapDB/actions/workflows/corpus-snapshots.yml)
[![License: MIT](https://img.shields.io/github/license/ProjectASAP/AsapDB)](LICENSE)

[Quickstart](docs/user-guide/getting-started/quickstart.md) ·
[User guide](docs/user-guide/index.md) ·
[Developer guide](docs/developer-guide/index.md) ·
[Website](https://projectasap.github.io/)

</div>

AsapDB intelligently uses data summaries to answer queries from agents.
AsapDB delivers:

- 100x latency reduction for various complex aggregate queries such as quantiles
- Lower CPU and memory usage during querying
- Ease-of-use with your existing tech stack

<p align="center">
Works with
&nbsp;&nbsp;
<img src="https://cdn.simpleicons.org/prometheus/818b98" alt="" height="20" align="absmiddle"> Prometheus
&nbsp;&nbsp;&nbsp;&nbsp;
<img src="https://cdn.simpleicons.org/opentelemetry/818b98" alt="" height="20" align="absmiddle"> OpenTelemetry
&nbsp;&nbsp;&nbsp;&nbsp;
<img src="https://cdn.simpleicons.org/victoriametrics/818b98" alt="" height="20" align="absmiddle"> VictoriaMetrics
&nbsp;&nbsp;&nbsp;&nbsp;
<img src="https://cdn.simpleicons.org/clickhouse/818b98" alt="" height="20" align="absmiddle"> ClickHouse
</p>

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
