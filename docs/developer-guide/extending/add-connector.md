# Add a connector

Drop-in support for another database.

## Working example to start from

`crates/adapters/query-clickhouse-http/`: ClickHouse's HTTP query routes,
and `ClickHouseHttpFallback`, which forwards what the plan does not answer.
`crates/adapters/query-prometheus-http/` is the other one.

## Files to touch

- A new crate `crates/adapters/query-<name>/` (package `query-<name>`),
  depending only on `common` and `query-engine`
  ([dependency rules](../repo-layout.md#dependency-rules)).
- Its `router(...)`: parse a request into a `QueryRequest`, call
  `QueryEngine::answer`, write the response with `x-asap-execution`.
- Its fallback client: implement `query_engine::FallbackClient` (status,
  content type and body, no HTTP types across the boundary), and on
  `NotAnswered` follow `QueryEngine::fallback`.
- `crates/core/data-plane-server`: a flag for the database's URL (`ServerArgs`), building the client
  and merging the router.
- `integration-tests/tests/crate_graph.rs`: the new crate's role in
  `role_of`; `scripts/public-api.sh`: the crate in `CRATES`, and its
  `public-api.txt`.

## The test that proves it works

An end-to-end test in `integration-tests/tests/` that installs a plan,
asks a planned query (answered with `x-asap-execution: plan`) and an
unplanned one (forwarded to a stub server, answered verbatim), as the
ClickHouse adapter's tests do.
