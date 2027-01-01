# Architecture

How AsapDB works, and why. For contributors, researchers and architects.

> These pages are not written yet.

- [Planning stages](planning-stages.md): how a workload becomes one plan.
- [Intermediate representation](ir.md): the nodes that queries and plans are made of.
- [Accuracy model](accuracy-model.md): how the planner knows an answer meets its target.
- [Cost model](cost-model.md): how the planner predicts what a plan costs.
- [Planner-runtime contract](planner-runtime-contract.md): what the planner hands to the data plane.
- [Data plane](data-plane.md): how data is ingested and queries are answered.
- [Executor](executor.md): how a plan DAG is run.
- [Storage engine](storage-engine.md): how summaries and raw samples are stored and found.
