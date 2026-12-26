# User Guide

Run AsapDB on its own or in front of the database you already have, tell it which queries matter, and get fast answers you can trust.

This guide is for SREs and platform and data engineers. It needs no Rust
and no knowledge of AsapDB's internals.

Using AsapDB takes four steps:

1. **Start AsapDB**: build or pull it ([Installation](getting-started/installation.md)).
2. **Give it your workload**: the queries that matter, planned once into a
   plan file ([Workload](concepts/workload.md)).
3. **Send data**: Prometheus Remote Write, OTLP, VictoriaMetrics import or
   a file ([Load data](load-data.md)).
4. **Query it**: PromQL or SQL, from Grafana or your own code
   ([Query AsapDB](query.md)).

## Map of this guide

- [Quickstart](getting-started/quickstart.md): standalone AsapDB on your laptop, end to end.
- [Installation](getting-started/installation.md): build from source or with Docker.
- [Drop-in quickstart](getting-started/drop-in-quickstart.md): AsapDB in front of Prometheus.
- [Two ways to run AsapDB](two-ways-to-run.md): standalone or drop-in.
- Core concepts: [workload](concepts/workload.md), [plan and summaries](concepts/plan-and-summaries.md), [accuracy targets](concepts/accuracy-targets.md).
- Write your workload: [workload file](workload/writing-a-workload.md), [supported queries](workload/supported-queries.md), [limits in v1](workload/v1-limits.md).
- [Load data](load-data.md): every ingest path and what happens to each sample.
- [Query AsapDB](query.md): the query APIs, Grafana, and who answered.
- [Connect to other databases](connectors/index.md): Prometheus and ClickHouse.
- [Accuracy and cost](accuracy-and-cost.md): how wrong an answer can be.
- Operate AsapDB: [configuration](operate/configuration.md), [monitoring](operate/monitoring.md), [troubleshooting](troubleshooting/index.md).

Every flag is in the [CLI reference](../cli-reference/index.md), and every
route in the [API reference](../api-reference/index.md).
