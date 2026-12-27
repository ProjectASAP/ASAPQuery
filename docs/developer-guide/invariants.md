# Invariants

What every change must keep true, and where each rule is checked.

## Accuracy guarantee

Every planned query's answer is within its accuracy target, with its
failure probability, unless the workload was planned with
`--ignore-accuracy-guarantees`. Plan selection accepts a plan only when
each query's accepted accuracy meets its target.

- Design: [end-to-end accuracy guarantees](https://github.com/ProjectASAP/AsapDB/blob/main/docs/design/planner/proposals/asap-aware-mapping/end-to-end-accuracy-guarantees.md);
  implementation: [accuracy implementation companion](planner/end-to-end-accuracy-guarantees.md).
- Checked by: `asap-accuracy`'s tests (each summary's error bound), and plan
  selection's tests ([Testing](testing.md)).

## Plan versioning

A plan file carries `wire_version`; a reader of another version refuses it.
A change to the plan types' JSON form bumps
`INSTALLABLE_PLAN_WIRE_VERSION` in `asap-types`, in the same PR. The data
plane runs a plan as given and never changes it; a plan it cannot run fails
at install, before any part of it runs.

- Reference: [plan file](../api-reference/formats/plan-file.md),
  [Interfaces](architecture/interfaces.md).

## Layering

- The planner stays a standalone library: no crate under
  `crates/core/planner/` depends on a crate outside it, and the stage
  crates never depend on each other.
- The planner never sees samples, stores, clocks or services.
- The data plane uses the planner only through `asap-types`,
  `asap-executor` and, in the server and binaries, the `asap-planner` facade.

- Checked by: `crate_graph` and `scripts/ci/verify_planner_external_consumer.sh`
  ([Crate graph](architecture/crate-graph.md)).

## Thread groups have one owner

**Every long-lived thread group has exactly one owner, and the owner stops
it. A thread group must not rely only on channel closure to exit.**

A thread that reads a channel normally exits when the channel closes, which
happens once every sender is gone. That is not enough when threads hold each
other's senders. The ingest engine's `ingest` coordinator sends work to its
`ingest-N` shards, and each shard sends reports back to the coordinator, so
neither channel ever closes. If nothing stops these threads, they run until
the process exits and keep their view files open. Cloneable handles make
this worse: when any copy can stop the threads, it looks as if every copy
controls their lifetime, and none of them is responsible for it.

The data plane follows the rule like this:

| Thread group | Owner (one, not `Clone`) | Handles (`Clone`) |
|---|---|---|
| The ingest engine: `ingest`, `ingest-N`, `raw-compress`, `precompute*`, `persist-N`, `view-cache` | `asap_ingest_engine::EngineThreads`, returned by `IngestEngine::install` and held by `DataPlane` | `InstalledPrecompute`, and `EngineHandle` above it |
| The query workers: `query-N` | `asap_query_engine::QueryThreads`, returned by `QueryEngine::install` and held by `DataPlane` | `InstalledQueries`, held by the `QueryEngine` the query routes share, and `EngineHandle` |
| Forward mode: `raw-forward` | `asap_ingest_engine::RawForwardThread`, started by `DataPlane::with_raw_forward` and held by `DataPlane` | `RawForwarder`, held by the Remote Write route and the server's own routes |

- Only the owner stops the threads. A handle sends work and reads state; it
  has no `stop`, and the threads do not wait for the handle to be dropped.
  Once the owner is gone, a handle's writes are refused with
  `ShuttingDown`.
- The owner's stop reaches every thread. The query workers' owner sends
  each worker a stop, queued behind the queries sent before; a query sent
  later is answered with an error once the workers are gone. The
  forwarder's owner ends the `raw-forward` thread's runtime, which
  abandons the bodies still queued or in flight. The engine's owner stops
  the `ingest`
  coordinator, which tells each shard to stop (a shard does not wait for
  its channel to close, since handles hold senders to it). The other
  threads exit by channel closure, cascading from that stop: `raw-compress`
  once the shards are gone, the precompute committer once the coordinator
  is gone, the `precompute-N` workers once the committer is gone, the
  persist threads once the committer finishes them, and the `view-cache`
  monitor once the running flag clears. No handle holds a sender into any
  of these channels.
- Dropping the owner stops the threads without waiting, because the drop may
  run on a thread that serves requests. A caller that needs the view
  directory left alone, for example to remove or reopen it, or the query
  workers and the forwarder gone, calls `DataPlane::stop_and_wait`. It
  first waits for the precompute committer, which exits after the persist
  threads have written, synced and exited, so nothing writes the directory
  afterwards; queries are still answered meanwhile. Then it stops the
  query workers and the forwarder and waits until each has exited. It does
  not wait for the engine's other threads, which write no view files and
  exit shortly after. It takes the owner, so nothing writes to the engine
  afterwards.
- `DataPlane::stop` stops only the engine, so a shutting-down server keeps
  answering queries while the engine writes its backlog.
- A clean stop is reported only after the running flag clears, so right
  after `stop_and_wait` returns true, `is_running()` is false.
- The routes (`asap_data_plane_server::router`) and background tasks get handles,
  so the server's lifetime is the `DataPlane`'s, not the last route's.

In tests:

- A test that gives a data plane a view directory uses
  `common::TestDataPlane` (in `asap-integration-tests/tests/common/`).
  `start` takes a function that builds the data plane over the directory
  and calls it only after the data plane running there before has stopped
  and been waited for. Its drop stops the engine, waits for it, and only
  then removes the directory. `asap-integration-tests/tests/view_dirs.rs` is a
  textual tripwire against test files that name or remove such
  directories by hand.
- `crates/core/asap-data-plane-server/tests/engine_threads.rs` checks that
  dropping the data plane ends every engine thread while its routes and
  handles are still alive (also with views built as samples arrive and
  several close-time workers), and that `stop_and_wait` leaves a backlog of
  windows written. It also checks, by thread name, that no `query-*` or
  `raw-forward` thread is alive once `stop_and_wait` returns true, while
  the routes and handles are still held, and that dropping handles stops
  no thread group while dropping the data plane stops all of them. Doc
  tests on `DataPlane`, `EngineThreads`, `QueryThreads` and
  `RawForwardThread` check that a handle cannot stop its threads and that
  an owner cannot be cloned.
