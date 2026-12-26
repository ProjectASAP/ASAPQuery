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
- `check_docs.py`: the docs check. Every relative link in a tracked `*.md`
  file resolves (anchors and `<a href>` included), and a page the docs site
  publishes links relatively only into the published folders; every code
  block marked `<!-- include: <file> -->` equals that file, and the pages
  that quote a CI-run example have one; the `asap_planner` section of the
  CLI reference names exactly the command's flags; every `docs/**.md` path
  named in a source file exists; every `"wire_version"` in the docs is
  the planner's current one; and no file names the Docker image by
  its old name (it is `asapdb`), nor do `docs/` and `deployment/` call the
  product "ASAPQuery-backend" outside links to that old repository
  (`test_check_docs.py` tests this rule).
- `check_tool_callers.py`: every file under `tools/` and `scripts/` has a
  caller. A tool folder is named by a file outside it; an entry point
  (`*.py`, `*.sh`, `*.js`, `*.mjs`, `*.html`, a shebang) by its path in a
  workflow, a doc, code or another script, or by its name in its own tool
  folder; a data file (workload, fixture, cost input) by its name or a
  relative path anywhere, or by a convention the script lists. A Markdown
  file marked historical in its first lines does not count as a caller.

Run them from the repository root:

```sh
python3 scripts/ci/check_docs.py
(cd scripts/ci && python3 -m unittest test_check_docs)
python3 scripts/ci/check_tool_callers.py
bash scripts/ci/verify_planner_external_consumer.sh
python3 scripts/ci/verify_metricsql_vendored_baseline.py
python3 scripts/ci/check_docker_context.py
(cd scripts/ci && python3 -m unittest test_check_docker_context)
```
