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

[![Get started](https://img.shields.io/badge/Get%20started%20%E2%86%92-4f2fd0?style=for-the-badge)](#-getting-started)

</div>

## ✨ Key Benefits

<table>
<tr>
<td width="33%" align="center" valign="top"><h3>⚡ Fast</h3>100x latency reduction for various complex aggregate queries such as quantiles</td>
<td width="33%" align="center" valign="top"><h3>🪶 Light</h3>Lower CPU and memory usage during querying</td>
<td width="33%" align="center" valign="top"><h3>🔌 Drop-in</h3>Ease-of-use with your existing tech stack</td>
</tr>
</table>


## 🔗 Integrations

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

## 📊 Performance

<picture>
  <source media="(prefers-color-scheme: dark)" srcset=".github/assets/performance-dark.svg">
  <img src=".github/assets/performance-light.svg" alt="Median query latency: AsapDB 13 ms, Prometheus 9.5 s, ClickHouse 41 ms. Server CPU per query: 9.3 ms, 11.4 s, 1.4 s. Peak memory: 56 MiB, 737 MiB, 947 MiB.">
</picture>

p50, p90 and p99 request latency per service over the last hour, on synthetic
data: 10 services, 18 million samples per query. AsapDB's median latency is about
700x lower than Prometheus's and 3x lower than ClickHouse's, within a 1% rank
error. AsapDB answers from summaries it built as the data arrived; the other two
read raw samples. [Setup, full results and how to run it](eval/readme-benchmark/README.md)

## 🚀 Getting Started

### Choose your deployment mode

AsapDB supports two deployment modes.

#### Standalone

Use AsapDB as your database. Send it data, specify your query workload, and let
AsapDB maintain the summaries needed to answer your queries.

```mermaid
flowchart LR
    S[Data sources] -->|Ingest| A[AsapDB]
    C[Applications and dashboards] -->|Query| A
    style A fill:#4f2fd0,stroke:#4f2fd0,color:#ffffff
```

[Get started with standalone deployment →](docs/user-guide/getting-started/quickstart.md)

#### Drop-in

Keep your existing database. AsapDB sits in front of it, accelerates supported
queries, and forwards other queries to the underlying database.

```mermaid
flowchart LR
    C[Applications and dashboards] -->|Query| A[AsapDB]
    A -->|Fallback| D[(Existing database)]
    S[Data sources] --> D
    S -->|Copy| A
    style A fill:#4f2fd0,stroke:#4f2fd0,color:#ffffff
```

[Get started with drop-in deployment →](docs/user-guide/getting-started/drop-in-quickstart.md)

### Run your first query

This example finds the 99th-percentile latency of 10 services from 600,000
samples. You need Python 3 and the
[build requirements](docs/user-guide/getting-started/installation.md).

**1. Build AsapDB**

```sh
git clone https://github.com/ProjectASAP/AsapDB.git
cd AsapDB
cargo build --release -p asapdb-server -p asapdb-cli
export PATH="$PWD/target/release:$PATH"
```

**2. Register a query workload**

[`workload.json`](docs/examples/first-query/workload.json) holds one PromQL
query, `quantile_over_time(0.99, request_latency_ms[10m])`, and allows it a 1%
rank error. Plan it, then start AsapDB with the plan:

```sh
asapdb-cli plan --workload docs/examples/first-query/workload.json --out plan.json
asapdb-server --plan plan.json --workload docs/examples/first-query/workload.json \
  --no-forward --no-view-persistence --stream-start-ms 1767225600000 &
```

**3. Load a sample dataset**

```sh
python3 docs/examples/first-query/generate.py > latency.csv
asapdb-cli import --ingest-file latency.csv --ingest-metric-name request_latency_ms \
  --ingest-value-col latency_ms --ingest-label-cols service \
  --ingest-timestamp-col ts --ingest-file-advance-watermark
```

**4. Run the query and time it**

```sh
time asapdb-cli query 'quantile_over_time(0.99, request_latency_ms[10m])' --time 1767226200
```

```text
execution: plan
service    time          value
service-0  1767226200.0  85.572
service-1  1767226200.0  91.615
service-2  1767226200.0  98.193
...
service-9  1767226200.0  213.77

real    0m0.014s
```

Your values and time will differ slightly: the summaries are approximate, within
the 1% rank error the workload allows.

`execution: plan` means AsapDB answered from its summaries, without scanning the
raw samples. Stop the server with `kill %1`.

## 🛠️ How It Works

AsapDB automatically determines what information to maintain based on your query
workload.

```mermaid
flowchart LR
    W["Your workload<br/>queries + accuracy"] --> P[Query planner]
    P -->|Selects, sizes, shares| S[("Data summaries")]
    D[New data] -->|Updates incrementally| S
    Q[Query] --> S
    S --> R[Fast answer]
    style P fill:#4f2fd0,stroke:#4f2fd0,color:#ffffff
    style S fill:#4f2fd0,stroke:#4f2fd0,color:#ffffff
```

1. **Specify your workload.** Provide the SQL or PromQL queries you want to
   accelerate and their accuracy requirements.
2. **AsapDB plans and maintains summaries.** The query planner automatically
   selects, sizes, and shares data summaries across queries. As new data arrives,
   AsapDB incrementally updates these summaries.
3. **Query as usual.** AsapDB answers queries directly from the maintained
   summaries, avoiding expensive scans of raw data.

## 📚 Documentation

| Guide | For |
|---|---|
| [User guide](docs/user-guide/index.md) | Running AsapDB: workloads, loading data, querying, operating |
| [Library user guide](docs/library-user-guide/index.md) | Embedding the planner in your own Rust program |
| [CLI reference](docs/cli-reference/index.md) | Every command and flag |
| [API reference](docs/api-reference/index.md) | HTTP routes and file formats |
| [Developer guide](docs/developer-guide/index.md) | Architecture, [repository layout](docs/developer-guide/repo-layout.md), testing, how-tos |
| [Design docs](docs/design/) | Why the system is built this way |

## 🤝 Contributing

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

## 💬 Contact Us

- **Questions and bug reports:** [open an issue](https://github.com/ProjectASAP/AsapDB/issues)
- **Collaboration:** [contact@projectasap.dev](mailto:contact@projectasap.dev)
- **Project website:** [projectasap.github.io](https://projectasap.github.io/)

## 🎓 About

AsapDB is part of [ProjectASAP](https://projectasap.github.io/), a research
project at Carnegie Mellon University and the University of Maryland.

<!-- PLACEHOLDER: replace this line with the ProjectASAP, CMU and UMD logos. -->
<p align="center">
<b>ProjectASAP</b>&nbsp; • &nbsp;<b>Carnegie Mellon University</b>&nbsp; • &nbsp;<b>University of Maryland</b>
</p>

AsapDB is released under the [MIT License](LICENSE).
