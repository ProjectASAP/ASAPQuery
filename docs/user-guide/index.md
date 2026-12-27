# User Guide

Run AsapDB on its own or in front of the database you already have, tell it which queries matter, and get fast answers you can trust.

This guide is for SREs and platform and data engineers. It needs no Rust
and no knowledge of AsapDB's internals.

Using AsapDB takes four steps:

1. **Start AsapDB**: build or pull it ([Installation](getting-started/installation.md)),
   or let `scripts/quickstart.sh` do it ([Install with a coding agent](getting-started/install-with-a-coding-agent.md)).
2. **Give it your workload**: the queries that matter, planned once into a
   plan file ([Workload](concepts/workload.md)).
3. **Send data**: Prometheus Remote Write, OTLP, VictoriaMetrics import or
   a file ([Load data](load-data.md)).
4. **Query it**: PromQL or SQL, from Grafana or your own code
   ([Query AsapDB](query.md)).

## Map of this guide

- [Quickstart](getting-started/quickstart.md): standalone AsapDB on your laptop, end to end.
- [Installation](getting-started/installation.md): build from source or with Docker.
- [Install with a coding agent](getting-started/install-with-a-coding-agent.md): a read-only check of your machine, then `scripts/quickstart.sh`.
- [Drop-in quickstart](getting-started/drop-in-quickstart.md): AsapDB in front of Prometheus.
- [Two ways to run AsapDB](two-ways-to-run.md): standalone or drop-in.
- Core concepts: [workload](concepts/workload.md), [plan and summaries](concepts/plan-and-summaries.md), [accuracy targets](concepts/accuracy-targets.md), [cost](concepts/cost.md), and the [glossary](concepts/glossary.md).
- Write your workload: [writing a workload](workload/writing-a-workload.md), [supported queries](workload/supported-queries.md), [limits in v1](workload/v1-limits.md).
- [Accuracy and cost](accuracy-and-cost.md): what an accuracy target means, and how memory buys accuracy.
- [Plan Viewer](plan-viewer.md): see the plan AsapDB picks for a workload, and why.
- [Load data](load-data.md): every ingest path and what happens to each sample.
- [Query AsapDB](query.md): the query APIs, Grafana, and who answered.
- [Connect to other databases](connectors/index.md): Prometheus and ClickHouse.
- Operate AsapDB: [configuration](operate/configuration.md), [monitoring](operate/monitoring.md).
- [Troubleshooting](troubleshooting/index.md): by symptom, each with a fix or a repro bundle for an issue.

Every flag is in the [CLI reference](../cli-reference/index.md); every
route, and the workload, plan and deployment-capabilities file formats, in
the [API reference](../api-reference/index.md). To embed the planner in
your own program, see the [Library user guide](../library-user-guide/index.md).
