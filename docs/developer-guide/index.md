# Developer Guide

Understand the planner and the data plane, build and test them, and send your first pull request.

This guide is for contributors fixing a bug or adding a query, sketch,
connector or ingest path to the backend (this repository: the data plane
and the integration with ASAPPlanner).

## Map of this guide

- [Architecture](architecture.md): the planner, the plan and the data plane; code map; life of a data point and of a query; code interfaces.
- [Repository layout](repo-layout.md): folders, crates, naming and dependency rules.
- [The plan interface](plan-interface.md): what a plan file contains and how it is versioned.
- [Build and test](build-and-test.md): toolchain, tests, benchmarks, CI.
- [Contributing](contributing.md): from issue to merged pull request.
- Extending AsapDB: [add a connector](extending/add-connector.md), [add an ingest path](extending/add-ingest-path.md), [add a query language](extending/add-query-language.md), [support a new query pattern](extending/new-query-pattern.md), [add a sketch](extending/add-sketch.md).
- [Design docs](design-docs.md): the per-feature design records.
- [Releases](releases.md): versions and shipping.
