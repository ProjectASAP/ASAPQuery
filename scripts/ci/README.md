# CI check scripts

Checks MVP CI runs that are not a cargo command over the workspace:

- `verify_metricsql_external_consumer.sh`: the planner stays a standalone
  library. A crate outside the workspace builds `asap-planner`, `asap-types`
  and `asap-frontend-metricsql` by path and uses them, and also
  `asap-collector-contract`, which the collector repository pins by git.
- `verify_metricsql_vendored_baseline.py`: runs the vendored MetricsQL
  parser's own tests (`crates/core/planner/metricsql_parser`, not a workspace
  member) and fails when its known-failure baseline drifts.

Run them from the repository root:

```sh
bash scripts/ci/verify_metricsql_external_consumer.sh
python3 scripts/ci/verify_metricsql_vendored_baseline.py
```
