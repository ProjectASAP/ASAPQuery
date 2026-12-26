# Developer Guide

Understand the planner and the data plane, build and test them, and send your first pull request.

This guide is for contributors fixing a bug or adding a query, summary,
connector or ingest path to this repository: the planner, the data plane and
the collector contract. Embedding the planner from another project is in the
[Library user guide](../library-user-guide/index.md).

## Map of this guide

- Architecture: [overview](architecture/overview.md) (workload → planner → plan → data plane → collector), [planner](architecture/planner.md), [data plane](architecture/data-plane.md), [interfaces](architecture/interfaces.md), [crate graph](architecture/crate-graph.md).
- [Repository layout](repo-layout.md): folders, crates and names.
- [Build and test](build-and-test.md): toolchain, tests, CI.
- [Testing](testing.md): which test catches what, and how to update snapshots.
- [Invariants](invariants.md): accuracy guarantee, plan versioning, layering.
- [Contributing](contributing.md): from issue to merged pull request.
- [Planner](planner/index.md): the planner's contracts, IR references and snapshots.
- How-tos: [add a summary](howtos/add-a-summary.md), [add a planner rule](howtos/add-a-planner-rule.md), [support a query pattern](howtos/support-a-query-pattern.md), [add a workload](howtos/add-a-workload.md), [add a connector](howtos/add-a-connector.md), [add an ingest adapter](howtos/add-an-ingest-adapter.md), [add a query language](howtos/add-a-query-language.md), [extend the mapping](howtos/extend-the-mapping.md).
- Debugging: [wrong answers](debugging/wrong-answers.md), [error above target](debugging/error-above-target.md), [bad plan choice](debugging/bad-plan-choice.md).
- Performance: [profiling](performance/profiling.md), [benchmarks](performance/benchmarks.md).
- [Design docs](design-docs.md): the design records, including the planner's.
- [Releases](releases.md): versions and shipping.
