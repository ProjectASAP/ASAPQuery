# Add a planner rule

Add a memo or rewrite rule: a new way for the planner to answer a computation.

!!! note "Skeleton"
    This page is an outline. Each bullet becomes a part of the page.

Until it is written, the closest guide is
[Extend ASAP-aware mapping](extend-the-mapping.md), and the stages each
rule belongs to are in the [ASAP-aware mapping architecture](../planner/asap-aware-mapping-architecture.md).

TODO:

- Which stage a rule belongs in (Pass 1 for one computation's candidates,
  Pass 2 for reuse across groups), with one existing rule to copy.
- Files to touch, and the contract a new candidate must meet
  ([mapping contracts](../planner/asap-aware-mapping-contracts.md)).
- The tests that prove it: a golden case and the plan snapshots it changes
  ([Testing](../testing.md)).
