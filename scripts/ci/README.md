# CI check scripts

Checks MVP CI runs that are not a cargo command over the workspace:

- `verify_planner_external_consumer.sh`: the planner stays a standalone
  library. HEAD is tagged in a temporary repository, and a crate outside
  the workspace depends on `asap-planner`, `asap-types` and
  `asap-frontend-metricsql` by `git` + `tag` and plans a workload through
  the facade. It also depends on `asap-collector-contract`, which the
  collector repository pins by git, and round-trips a state-sequence frame.
- `verify_metricsql_vendored_baseline.py`: runs the vendored MetricsQL
  parser's own tests (`crates/core/planner/metricsql_parser`, not a workspace
  member) and fails when its known-failure baseline drifts.
- `planner_packages.py`: prints the planner's workspace packages (the
  members under `crates/core/planner/`, from `cargo metadata`) as `-p` or
  `--exclude` arguments, for the CI jobs' package lists.
- `check_docker_context.py`: `deployment/Dockerfile.dockerignore` keeps
  every path package's source files (members, and path dependencies such
  as the vendored parser) in the image's build context
  (`test_check_docker_context.py` tests its matcher).

Run them from the repository root:

```sh
bash scripts/ci/verify_planner_external_consumer.sh
python3 scripts/ci/verify_metricsql_vendored_baseline.py
python3 scripts/ci/check_docker_context.py
(cd scripts/ci && python3 -m unittest test_check_docker_context)
```
