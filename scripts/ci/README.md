# Planner main updates

This repository keeps reproducible Planner revisions in `Cargo.toml` and `Cargo.lock`.
`Sync ASAPPlanner main` checks upstream main daily (or on manual dispatch), updates
the three Planner dependencies (`asap-planner`, `asap-executor`, `asap-types`) together, and opens or refreshes
`automation/sync-asapplanner-main` against main. GitHub scheduled runs can be delayed.

All git dependencies are public, so CI needs no token to fetch them. The
updater needs an `ASAP_CI_REPO_TOKEN` secret with **Contents and Pull requests
write** access to this repository: it creates its PR with that token so that
GitHub triggers `MVP CI`. Without the secret, the updater skips with a notice.
The merge workflow uses the repository's `GITHUB_TOKEN` and does not require
GitHub's optional auto-merge feature to be enabled. Where the branch rules
require an approving review, its merge call is refused until the update PR is
approved, unless the workflow is allowed to bypass that rule.

MVP CI uses `--locked` and runs the updater tests, formatting, the workspace
check, Clippy and the workspace tests. Only a successful run for the current update PR head can
trigger the merge workflow; it also verifies the repository, branch, base, and
that main has not advanced since that run and only the two Cargo files changed. Branch protection remains in force.
Failed updates stay open and main retains its last verified version. Fix an
upstream incompatibility separately, or let the next upstream update refresh the
PR. An automation failure is visible in Actions; check token permissions there.

Locally, run `./scripts/sync-asapplanner-main.sh` from the repository root,
then run the same checks as MVP CI. Updater unit tests run with:

```sh
python3 -m unittest discover -s scripts/ci -p 'test_*.py'
node scripts/ci/test_planner_merge.js
```

There is one updater: this script, the scheduled workflow and the
`automation/sync-asapplanner-main` branch.
