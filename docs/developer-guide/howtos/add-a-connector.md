# Add a connector

Drop-in support for another database.

## Working example to start from

`crates/adapters/asap-query-clickhouse-http/`: ClickHouse's HTTP query routes,
and `ClickHouseHttpFallback`, which forwards what the plan does not answer.
`crates/adapters/asap-query-prometheus-http/` is the other one.

## Files to touch

- A new crate `crates/adapters/asap-query-<name>/` (package `asap-query-<name>`),
  depending only on `asap-installed-plan` and `asap-query-engine`
  ([dependency rules](../architecture/crate-graph.md)).
- Its `router(...)`: parse a request into a `QueryRequest`, call
  `QueryEngine::answer`, write the response with `x-asap-execution`.
- Its fallback client: implement `asap_query_engine::FallbackClient` (status,
  content type and body, no HTTP types across the boundary), and on
  `NotAnswered` build a `Fallback` (`Fallback::because`), which says whether to
  forward the query or refuse it.
- `crates/core/asap-data-plane-server`: a variant of `DatabaseType` (`settings.rs`), building the client
  and merging the router.
- `asap-integration-tests/tests/crate_graph.rs`: the new crate's role in
  `role_of`; `scripts/public-api.sh`: the crate in `CRATES`, and its
  `public-api.txt`.

## The test that proves it works

An end-to-end test in `asap-integration-tests/tests/` that installs a plan,
asks a planned query (answered with `x-asap-execution: plan`) and an
unplanned one (forwarded to a stub server, answered verbatim), as the
ClickHouse adapter's tests do.
