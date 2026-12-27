# Interfaces

The two contracts between components: the plan interface (planner to data plane) and the collector contract (collector to data plane).

## Plan interface

The planner hands the data plane one `InstallablePlan`, written as the
[plan file](../../api-reference/formats/plan-file.md). Its types live in
`asap-types`; `asapdb-cli` and `asapdb-server` are always built against the
same planner, and a plan file of another `wire_version` is refused when it
is read. How the server validates and installs a plan is in
[Data plane architecture](data-plane.md#install). The planner also reads,
from the data plane, its `DeploymentCapabilities`
([format](../../api-reference/formats/deployment-capabilities.md)) and
`CostInputs`.

## Collector contract

The collector builds some of the plan's views before ingest and sends
their states over OTLP. Both sides build against the
`asap-collector-contract` crate (`crates/core/data-plane/asap-collector-contract`),
which depends only on `asap-types`:

| Module | Holds |
|---|---|
| `views_file` | `collector-views.json`: the collector sub-DAG of an installed plan, and its views by match key |
| `metadata` | The metric metadata and attribute keys of a view state, and its metric name `<source metric>.asap_view.<node id>` |
| `state_sequence` | The sequence frame in front of a state's bytes |
| `exact_state` | The `[version][kind]` header of an exact accumulator's state |
| `view_match` | The key a receiver matches a view state to an installed view by |
| `prometheus_labels` | A series' Prometheus labels from its OTLP attributes, with the golden table both sides test |

What a collector declares it can run is a planner type,
`asap_types::deployment_capabilities::source::SourceCapabilities`. The
design is [Collector sketch ingest](https://github.com/ProjectASAP/ASAPQuery/blob/main/docs/design/collector-sketch-ingest.md).
