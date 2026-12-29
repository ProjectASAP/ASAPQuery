<div align="center">

<picture>
  <source media="(prefers-color-scheme: dark)" srcset=".github/assets/asapdb-logo-dark.png">
  <img src=".github/assets/asapdb-logo-light.png" alt="AsapDB" width="420">
</picture>

<h3>Redesigning the database for the agentic era</h3>

AsapDB intelligently uses data summaries to answer queries from agents.

[Website](https://projectasap.github.io/)&nbsp; • &nbsp;
[User guide](docs/user-guide/index.md)&nbsp; • &nbsp;
[Developer guide](docs/developer-guide/index.md)&nbsp; • &nbsp;
[CLI reference](docs/cli-reference/index.md)

[![CI](https://img.shields.io/github/actions/workflow/status/ProjectASAP/AsapDB/mvp-ci.yml?branch=main&label=CI)](https://github.com/ProjectASAP/AsapDB/actions/workflows/mvp-ci.yml)
[![Public API](https://img.shields.io/github/actions/workflow/status/ProjectASAP/AsapDB/public-api.yml?branch=main&label=public%20API)](https://github.com/ProjectASAP/AsapDB/actions/workflows/public-api.yml)
[![Planner snapshots](https://img.shields.io/github/actions/workflow/status/ProjectASAP/AsapDB/corpus-snapshots.yml?branch=main&label=planner%20snapshots)](https://github.com/ProjectASAP/AsapDB/actions/workflows/corpus-snapshots.yml)
[![License: MIT](https://img.shields.io/github/license/ProjectASAP/AsapDB)](LICENSE)

---

[![Quick start](https://img.shields.io/badge/Quick%20start%20%E2%86%92-4f2fd0?style=for-the-badge)](#quick-start)

</div>

<table>
<tr>
<td width="33%" align="center" valign="top"><h3>⚡ Fast</h3>100x latency reduction for various complex aggregate queries such as quantiles</td>
<td width="33%" align="center" valign="top"><h3>🪶 Light</h3>Lower CPU and memory usage during querying</td>
<td width="33%" align="center" valign="top"><h3>🔌 Drop-in</h3>Ease-of-use with your existing tech stack</td>
</tr>
</table>

<p align="center">
Supports
&nbsp;&nbsp;
<img src="https://cdn.simpleicons.org/prometheus" alt="" height="20" align="absmiddle"> Prometheus
&nbsp;&nbsp;&nbsp;&nbsp;
<img src="https://raw.githubusercontent.com/cncf/artwork/main/projects/opentelemetry/icon/color/opentelemetry-icon-color.svg" alt="" height="20" align="absmiddle"> OpenTelemetry
&nbsp;&nbsp;&nbsp;&nbsp;
<img src="https://cdn.simpleicons.org/victoriametrics/621773/B86BD0" alt="" height="20" align="absmiddle"> VictoriaMetrics
&nbsp;&nbsp;&nbsp;&nbsp;
<img src="https://cdn.simpleicons.org/clickhouse" alt="" height="20" align="absmiddle"> ClickHouse
</p>

## Quick start

```sh
git clone https://github.com/ProjectASAP/AsapDB.git
cd AsapDB
docker compose -f deployment/docker-compose.yml up --build
```

There are two ways to run AsapDB:

- **Standalone**: AsapDB is your database. Send it data, tell it your queries,
  and it keeps the summaries that answer them. If you want to run AsapDB
  standalone, follow the
  [standalone quickstart](docs/user-guide/getting-started/quickstart.md).
- **Drop-in**: Keep Prometheus or ClickHouse. AsapDB sits in front, answers your
  workload fast, and forwards everything else. If you want to run AsapDB as a
  drop-in, follow the
  [drop-in quickstart](docs/user-guide/getting-started/drop-in-quickstart.md).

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
[build and test](docs/developer-guide/build-and-test.md).

<details>
<summary><b>Checks to run before you push</b></summary>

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

</details>

## About

AsapDB is part of [ProjectASAP](https://projectasap.github.io/), a research
project at Carnegie Mellon University and the University of Maryland.
Contact us at [contact@projectasap.dev](mailto:contact@projectasap.dev).

AsapDB is released under the [MIT License](LICENSE).
