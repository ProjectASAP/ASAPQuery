# Contributing

From issue to merged PR: what reviewers look for.

## Start with an issue

Open an issue that starts with a concrete example of the problem: the
command, the input and what went wrong. Discuss the approach there before
a large change.

A PR needs no issue if its description is enough to review it. Open an issue
when work is deferred, needs a decision, or spans several PRs.

Assign the issue to yourself when you start work, and write `Closes #N` in
the PR that finishes it.

## Label the issue

Every issue has at least one type and at least one area. The issue templates
set the type; add the area yourself. PRs need no labels.

| Type | Use for |
| --- | --- |
| `bug` | wrong behavior |
| `feature` | new behavior |
| `performance` | speed, memory or cost |
| `refactor` | better structure with the same behavior |
| `testing` | tests and test gaps |
| `documentation` | docs |
| `discussion` | an open question or design |
| `tracking` | an issue that groups other issues |

| Area | Covers |
| --- | --- |
| `area: planner` | `crates/core/planner`, except the executor |
| `area: executor` | `asap-executor` |
| `area: ingest engine` | `asap-ingest-engine` and the ingest adapters |
| `area: storage engine` | `asap-storage-engine` |
| `area: query engine` | `asap-query-engine` and the query adapters |
| `area: collector` | `asap-collector-contract` |
| `area: cli/server` | `bins/`, `asap-data-plane-server`, `asap-installed-plan`, `asap-self-instrumentation` and `deployment/` |
| `area: tools and benchmarks` | `eval/`, `tools/` and `crates/benchmarks` |
| `area: dev/ci` | CI, scripts, agent skills and repository upkeep |

An issue about docs or tests uses the area that the docs or tests cover.

Two more labels apply only to some issues:

- `needs-decision`: a person must decide something before work starts. Record
  the decision in the issue, then remove the label. Any other open issue is
  ready to start.
- `good first issue`: small, well-scoped and not blocking other work, so
  suitable for interns. Do not combine it with `needs-decision`.

Topic labels, such as `promql` and `cost-model`, are optional.

## Your first PR

- Work in a branch (or a worktree) created from `origin/main`.
- Stage only the files of your change.
- Keep the change as simple as the requirement allows; do not add a layer
  or a public interface without the concrete need it serves.
- For a correctness fix, first add a test that fails on the old behavior.
- Run the checks in [Build and test](build-and-test.md).

## What a PR description contains

Top-down and concise: why, what and how; **Before this PR** and **After
this PR** with an end-to-end example, a measurement or a diagram; and
anything a reviewer should read first.

## Review and CI

CI runs formatting, Clippy, the tests and the public API check
([Build and test](build-and-test.md#what-ci-runs)). A change to a crate's
public API updates its `public-api.txt` in the same PR, so reviewers see
it. A change to a flag updates the [CLI reference](../cli-reference/index.md)
by rerunning its generator.
