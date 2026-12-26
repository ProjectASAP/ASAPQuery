# CI check scripts

Checks MVP CI runs that are not a cargo command over the workspace:

- `verify_metricsql_external_consumer.sh`: the planner stays a standalone
  library. A crate outside the workspace builds `asap-planner`, `asap-types`
  and `asap-frontend-metricsql` by path and uses them, and also
  `asap-collector-contract`, which the collector repository pins by git.
- `verify_metricsql_vendored_baseline.py`: runs the vendored MetricsQL
  parser's own tests (`crates/core/planner/metricsql_parser`, not a workspace
  member) and fails when its known-failure baseline drifts.

- `check_docs.py`: the docs check. Every relative link in a tracked `*.md`
  file resolves (anchors and `<a href>` included), and a page the docs site
  publishes links relatively only into the published folders; every code
  block marked `<!-- include: <file> -->` equals that file, and the pages
  that quote a CI-run example have one; the `asap_planner` section of the
  CLI reference names exactly the command's flags; every `docs/**.md` path
  named in a source file exists; and every `"wire_version"` in the docs is
  the planner's current one.

Run them from the repository root:

```sh
python3 scripts/ci/check_docs.py
bash scripts/ci/verify_metricsql_external_consumer.sh
python3 scripts/ci/verify_metricsql_vendored_baseline.py
```
