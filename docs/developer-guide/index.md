# Developer Guide

Understand the planner and the data plane, build and test them, and send your first pull request.

This guide is for contributors fixing a bug or adding a query, sketch,
connector or ingest path to the backend (this repository: the data plane
and the integration with ASAPPlanner).

## Map of this guide

- [Architecture](architecture/data-plane.md): the planner, the plan and the data plane; code map; life of a data point and of a query; code interfaces.
- [Repository layout](repo-layout.md): folders, crates, naming and dependency rules.
- [The plan interface](../api-reference/formats/plan-file.md): what a plan file contains and how it is versioned.
- [Build and test](build-and-test.md): toolchain, tests, benchmarks, CI.
- [Contributing](contributing.md): from issue to merged pull request.
- Extending AsapDB: [add a connector](howtos/add-a-connector.md), [add an ingest path](howtos/add-an-ingest-adapter.md), [add a query language](howtos/add-a-query-language.md), [support a new query pattern](howtos/support-a-query-pattern.md), [add a sketch](howtos/add-a-summary.md).
- [Design docs](design-docs.md): the per-feature design records.
- [Releases](releases.md): versions and shipping.
