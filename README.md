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

> [!TIP]
> Using a coding agent (Claude Code, Codex, OpenCode)? The
> [quickstart](docs/user-guide/getting-started/quickstart.md) opens with a
> read-only install-check prompt to paste into it; it reads only system
> facts such as tool versions and free disk, which a hosted agent sends to
> its model provider. Then `scripts/quickstart.sh` runs the quickstart's steps,
> asking before each one ([The quickstart script](docs/user-guide/getting-started/quickstart.md#the-quickstart-script)).

Follow the [quickstart](docs/user-guide/getting-started/quickstart.md) to run
AsapDB on your laptop, or the
[drop-in quickstart](docs/user-guide/getting-started/drop-in-quickstart.md)
to put it in front of your own Prometheus and Grafana.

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
