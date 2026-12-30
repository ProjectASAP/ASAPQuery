# Add an ingest adapter

A new way to send data into AsapDB.

## Working example to start from

`crates/adapters/asap-ingest-victoriametrics-remote-write/`: one route,
`POST /api/v1/import`, decoding the Remote Write protobuf (zstd instead of
snappy) with `asap-ingest-prometheus-remote-write`'s decoder.
`crates/adapters/asap-ingest-otlp/` is a larger one.

## Files to touch

- A new crate `crates/adapters/asap-ingest-<name>/` (package `asap-ingest-<name>`),
  depending only on `asap-installed-plan`, `asap-ingest-engine`, `asap-self-instrumentation` and
  `asap-ingest-prometheus-remote-write`
  ([dependency rules](../architecture/crate-graph.md)).
- Its decoder, building samples through the ingest engine's
  `SampleBuilder` (the route uses `InstalledPrecompute::sample_builder`, so
  no label is copied per sample, and a table with a series key is stored by
  it). A decoder that caches series must not cache one whose row has fields.
- Its `router(...)` over `InstalledPrecompute`: hand samples to
  `try_ingest`, and map `IngestError::Busy` to the protocol's retry reply
  (503), sign violations to a partial-write reply, and a stopped engine to
  500.
- `crates/core/asap-data-plane-server`: merging the router (and any flag, in `ServerArgs`).
- `asap-integration-tests/tests/crate_graph.rs`: the crate's role;
  `scripts/public-api.sh`: the crate and its `public-api.txt`.

## The test that proves it works

An end-to-end test in `asap-integration-tests/tests/` that installs a plan,
writes samples over the new route, closes the windows with
`POST /api/v1/precompute/watermark`, and checks a planned query's answer
against the same samples sent by Remote Write.
