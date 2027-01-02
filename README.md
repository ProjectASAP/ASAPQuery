<div align="center">

<picture>
  <source media="(prefers-color-scheme: dark)" srcset=".github/assets/asapdb-logo-dark.png">
  <img src=".github/assets/asapdb-logo-light.png" alt="AsapDB" width="420">
</picture>

<h3>Redesigning the database for the agentic era</h3>

AsapDB intelligently uses data summaries to answer queries from agents.

[Website](https://projectasap.github.io/)&nbsp; • &nbsp;
[Quickstart](docs/user-guide/getting-started/quickstart.md)&nbsp; • &nbsp;
[User guide](docs/user-guide/index.md)&nbsp; • &nbsp;
[Developer guide](docs/developer-guide/index.md)&nbsp; • &nbsp;
[CLI reference](docs/cli-reference/index.md)

[![CI](https://img.shields.io/github/actions/workflow/status/ProjectASAP/AsapDB/mvp-ci.yml?branch=main&label=CI)](https://github.com/ProjectASAP/AsapDB/actions/workflows/mvp-ci.yml)
[![Public API](https://img.shields.io/github/actions/workflow/status/ProjectASAP/AsapDB/public-api.yml?branch=main&label=public%20API)](https://github.com/ProjectASAP/AsapDB/actions/workflows/public-api.yml)
[![Planner snapshots](https://img.shields.io/github/actions/workflow/status/ProjectASAP/AsapDB/corpus-snapshots.yml?branch=main&label=planner%20snapshots)](https://github.com/ProjectASAP/AsapDB/actions/workflows/corpus-snapshots.yml)
[![License: MIT](https://img.shields.io/github/license/ProjectASAP/AsapDB)](LICENSE)

---

[![Get started](https://img.shields.io/badge/Get%20started%20%E2%86%92-4f2fd0?style=for-the-badge)](docs/user-guide/getting-started/quickstart.md)

</div>

## Key Benefits

<table>
<tr>
<td width="33%" align="center" valign="top"><h3>Fast</h3>Multiple orders of magnitude lower latency for various complex aggregate queries such as quantiles</td>
<td width="33%" align="center" valign="top"><h3>Light</h3>Lower CPU and memory usage during querying</td>
<td width="33%" align="center" valign="top"><h3>Drop-in</h3>Ease-of-use with your existing tech stack</td>
</tr>
</table>


## Integrations

<p align="left">
AsapDB supports
&nbsp;&nbsp;
<img src="https://cdn.simpleicons.org/prometheus" alt="" height="20" align="absmiddle"> Prometheus
&nbsp;&nbsp;&nbsp;&nbsp;
<img src="https://raw.githubusercontent.com/cncf/artwork/main/projects/opentelemetry/icon/color/opentelemetry-icon-color.svg" alt="" height="20" align="absmiddle"> OpenTelemetry
&nbsp;&nbsp;&nbsp;&nbsp;
<img src="https://cdn.simpleicons.org/victoriametrics/621773/B86BD0" alt="" height="20" align="absmiddle"> VictoriaMetrics
&nbsp;&nbsp;&nbsp;&nbsp;
<img src="https://cdn.simpleicons.org/clickhouse" alt="" height="20" align="absmiddle"> ClickHouse
</p>

## Getting Started

Run AsapDB and Prometheus side by side on the same data and queries, and compare
them in a live Grafana dashboard.

```sh
git clone https://github.com/ProjectASAP/AsapDB
cd AsapDB
docker compose -f demo/standalone.yml up -d
```

Then open [http://localhost:3000](http://localhost:3000). The
[Quickstart](docs/user-guide/getting-started/quickstart.md) shows how AsapDB
answers queries much faster than Prometheus with 10x lower CPU cost.

To install AsapDB, see
[Installation](docs/user-guide/getting-started/installation.md).

## How It Works

AsapDB automatically determines what information to maintain based on your query
workload.

```mermaid
flowchart LR
    W["Your workload<br/>queries + accuracy"] --> P[Query planner]
    P -->|Selects optimal plan| S[("Data summary store")]
    D[New data] -->|Inserts and updates incrementally| S
    Q[Query] --> S
    S --> R[Fast answer]
    subgraph Legend[" "]
        direction LR
        L1["━▶ Planning"] ~~~ L2["━▶ New data"] ~~~ L3["━▶ Queries"]
    end
    style P fill:#4f2fd0,stroke:#4f2fd0,color:#ffffff
    style S fill:#4f2fd0,stroke:#4f2fd0,color:#ffffff
    style Legend fill:none,stroke:none
    style L1 fill:none,stroke:none,color:#6b7280
    style L2 fill:none,stroke:none,color:#1d9bf0
    style L3 fill:none,stroke:none,color:#9333ea
    linkStyle 0,1 stroke:#6b7280,stroke-width:2px
    linkStyle 2 stroke:#1d9bf0,stroke-width:2px
    linkStyle 3,4 stroke:#9333ea,stroke-width:2px
```

1. **Specify your workload.** Provide the SQL or PromQL queries you want to
   accelerate and their accuracy requirements.
2. **AsapDB plans and maintains summaries.** The query planner automatically
   selects, sizes, and shares data summaries across queries. As new data arrives,
   AsapDB incrementally updates these summaries.
3. **Query as usual.** AsapDB answers queries directly from the maintained
   summaries, avoiding expensive scans of raw data.

## Documentation

| Guide | For |
|---|---|
| [Quickstart](docs/user-guide/getting-started/quickstart.md) | Trying AsapDB next to Prometheus, with one command |
| [User guide](docs/user-guide/index.md) | Running AsapDB: workloads, ingesting data, querying, operating |
| [Library user guide](docs/library-user-guide/index.md) | Embedding the planner in your own Rust program |
| [CLI reference](docs/cli-reference/index.md) | Every command and flag |
| [API reference](docs/api-reference/index.md) | HTTP routes and file formats |
| [Developer guide](docs/developer-guide/index.md) | Architecture, [repository layout](docs/developer-guide/repo-layout.md), testing, how-tos |
| [Design docs](docs/design/) | Why the system is built this way |

## Contributing

Bug reports, questions and pull requests are welcome:
[open an issue](https://github.com/ProjectASAP/AsapDB/issues) or start with
[build and test](docs/developer-guide/build-and-test.md).

## Contact Us

- **Questions and bug reports:** [open an issue](https://github.com/ProjectASAP/AsapDB/issues)
- **Collaboration:** [contact@projectasap.dev](mailto:contact@projectasap.dev)
- **Project website:** [projectasap.github.io](https://projectasap.github.io/)

## About

AsapDB is part of [ProjectASAP](https://projectasap.github.io/), a research
project at Carnegie Mellon University and the University of Maryland.

<!-- PLACEHOLDER: replace this line with the ProjectASAP, CMU and UMD logos. -->
<p align="center">
<b>ProjectASAP</b>&nbsp; • &nbsp;<b>Carnegie Mellon University</b>&nbsp; • &nbsp;<b>University of Maryland</b>
</p>

AsapDB is released under the [MIT License](LICENSE).
