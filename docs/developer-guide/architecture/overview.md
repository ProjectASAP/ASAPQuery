# Architecture overview

The whole system in one figure: workload, planner, plan, data plane, collector.

```text
 workload file ──> planner ────────────────────> plan file ──────────┐
 (queries,         Stage 0: frontends, memo       (InstallablePlan)   │ installed at startup
  source facts)    Stage 1: logical candidates          │             ▼
                   Stage 2: physical candidates          │      ┌── asapdb serve (data plane) ───┐
                   Stage 3: plan selection               │      │ ingest engine → storage engine │
                   then: source phase, parallelism       │      │ query engine ← storage engine  │
                                                         │      └────────────────────────────────┘
                                                         ▼            ▲ samples, collector view states
                                            collector-views file ──> collector (ASAPCollector)
```

1. **Workload.** The operator writes the queries that matter, their
   accuracy targets and what is known about the data
   ([workload file](../../api-reference/formats/workload-file.md)).
2. **Planner** (`crates/core/planner/`). `asapdb plan` calls the
   planner library, which lowers each query (Stage 0), enumerates the ways
   to answer it with exact operators or summaries (Stages 1 and 2), and
   selects the cheapest plan that meets every accuracy target (Stage 3).
   Two phases run on the selected plan: the source phase (which nodes a
   collector computes before ingest) and the parallelism phase (how the
   engines split the plan over threads). See [Planner](planner.md).
3. **Plan.** One `PhysicalASAPDAG` with the query texts, written as the
   [plan file](../../api-reference/formats/plan-file.md). It is the only
   thing the planner hands over.
4. **Data plane** (`crates/core/data-plane/`, `crates/core/asap-data-plane-server/`).
   `asapdb serve` installs the plan (given `--workload`, it first makes the
   plan), builds its views as samples arrive and
   answers each planned query from them, through `asap-executor`; other
   queries are forwarded or refused. See [Data plane](data-plane.md).
5. **Collector.** With `asapdb plan --collector-capabilities`, the
   source phase gives some views to the collector, and
   `--collector-views` writes them to the collector-views file that
   both the collector and `asapdb serve --collector-views` load. The wire
   contract is the `asap-collector-contract` crate. See
   [Interfaces](interfaces.md).

The planner never sees samples, stores or clocks; the data plane never
changes a plan. Which crate may depend on which is in
[Crate graph](crate-graph.md).
