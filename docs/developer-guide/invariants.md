# Invariants

What every change must keep true, and where each rule is checked.

## Accuracy guarantee

Every planned query's answer is within its accuracy target, with its
failure probability, unless the workload was planned with
`--ignore-accuracy-guarantees`. Plan selection accepts a plan only when
each query's accepted accuracy meets its target.

- Design: [end-to-end accuracy guarantees](https://github.com/ProjectASAP/AsapDB/blob/main/docs/design/planner/proposals/asap-aware-mapping/end-to-end-accuracy-guarantees.md);
  implementation: [accuracy implementation companion](planner/end-to-end-accuracy-guarantees.md).
- Checked by: `asap-accuracy`'s tests (each summary's error bound), and plan
  selection's tests ([Testing](testing.md)).

## Memo consistency

After Stage 0 and each pass of Stage 1, the memo is consistent: each group's
parents and queries are the groups and queries that read it, some query
reaches every group, no group or candidate is there twice, every candidate
has its group's output schema, and the stage removed nothing. Each Stage 2 candidate names a
memo candidate, and each query's plan output has the schema of its Stage 0
group.

A broken invariant is a planner bug. Planning then fails with
`InvariantViolation`, which names the invariant, the memo group, and the rule
or stage that broke it. So a rule that adds a group must also add a candidate
that reads it.

- Reference: `InvariantCheck` in `asap-memo` lists every invariant.
- Checked by: every planning run, in release builds too.

## Plan versioning

A plan file carries `wire_version`; a reader of another version refuses it.
A change to the plan types' JSON form bumps
`INSTALLABLE_PLAN_WIRE_VERSION` in `asap-types`, in the same PR. The data
plane runs a plan as given and never changes it; a plan it cannot run fails
at install, before any part of it runs.

- Reference: [plan file](../api-reference/formats/plan-file.md),
  [Interfaces](architecture/interfaces.md).

## Layering

- The planner stays a standalone library: no crate under
  `crates/core/planner/` depends on a crate outside it, and the stage
  crates never depend on each other.
- The planner never sees samples, stores, clocks or services.
- The data plane uses the planner only through `asap-types`,
  `asap-executor` and, in the server and binaries, the `asap-planner` facade.

- Checked by: `crate_graph` and `scripts/ci/verify_planner_external_consumer.sh`
  ([Crate graph](architecture/crate-graph.md)).
