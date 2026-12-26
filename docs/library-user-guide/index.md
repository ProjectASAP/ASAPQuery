# Library User Guide

Embed the planner in your own program: give it a workload, get back the plan.

This guide is for developers who call the planner from another Rust
project, for example to plan for their own runtime or to compare plans in a
tool. To run AsapDB itself, see the [User guide](../user-guide/index.md);
to change the planner, see the [Developer guide](../developer-guide/index.md).

## Embed the planner or run AsapDB?

| You want to | Use |
|---|---|
| Fast answers to your dashboards' queries, with data sent to a server | AsapDB: `asapdb-cli plan` plans the workload and `asapdb-server` runs the plan ([Quickstart](../user-guide/getting-started/quickstart.md)) |
| A plan for a runtime of your own, which installs and executes it | The planner library: `asap_planner::plan_installable` ([Plan a workload](plan-a-workload.md)) |
| To see why a workload gets the plan it gets, or plan many workloads in a batch | The `asap_planner` command line and the Plan Viewer ([Inspect plans](inspect-plans.md)) |

The planner never sees samples, stores or clocks: it reads a workload and a
description of the deployment, and returns one plan. Installing and running
the plan is the runtime's job.

## Add the dependency

The planner is the `asap-planner` crate in this repository
(`crates/core/planner/asap-planner`). It is not on crates.io yet; depend on
it by git, pinned to a release tag:

```toml
[dependencies]
asap-planner = { git = "https://github.com/ProjectASAP/ASAPQuery", tag = "vX.Y.Z" }
serde_json = "1"
tokio = { version = "1", features = ["rt-multi-thread", "macros"] }
```

Replace `vX.Y.Z` with a release tag that contains `crates/core/planner/`
(see [Releases](../developer-guide/releases.md)); until one exists, pin a
`rev` of `main` instead. `asap-planner` re-exports the types a runtime
needs (`PlanningWorkload`, `DeploymentCapabilities`, `CostInputs`,
`InstallablePlan`, `PhysicalASAPDAG`, …), so most programs need no other
planner crate. A runtime that executes the plan also depends on
`asap-executor` from the same tag.

## Map of this guide

- [Plan a workload](plan-a-workload.md): the library calls, with an example that runs in CI.
- [Inputs](inputs.md): the workload, the deployment capabilities, the cost and accuracy models.
- [Outputs](outputs.md): the plan file, its version, and what stays compatible.
- [Inspect plans](inspect-plans.md): the `asap_planner` command line and the Plan Viewer.

The file formats are in the API reference:
[workload file](../api-reference/formats/workload-file.md),
[plan file](../api-reference/formats/plan-file.md) and
[deployment capabilities](../api-reference/formats/deployment-capabilities.md).
