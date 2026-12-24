# Contributing

From issue to merged PR: what reviewers look for.

## Start with an issue

Open an issue that starts with a concrete example of the problem: the
command, the input and what went wrong. Discuss the approach there before
a large change.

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
