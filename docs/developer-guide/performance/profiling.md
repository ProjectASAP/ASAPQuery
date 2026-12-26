# Profiling

Find where the time goes: in the server, per component, and in the planner.

## Flamegraphs of a running server

`crates/benchmarks/scripts/profile.sh [SECONDS] [OUTPUT.svg]` records a CPU
profile of a running `asapdb-server` and writes a flamegraph. Build with
symbols first:

```sh
CARGO_PROFILE_RELEASE_DEBUG=true cargo build --release -p asapdb-server
crates/benchmarks/scripts/profile.sh 30 server.svg
```

It needs `perf` and inferno (or the FlameGraph scripts). `perf report
--sort comm` splits the profile by thread: ingest, precompute, query-N and
the HTTP workers.

## CPU and memory per component

`/metrics` reports CPU per phase (`asap_phase_cpu_seconds_total{phase=...}`)
and the memory and disk views hold (`asap_view_cache_*`,
`asap_view_{pending,pinned,file}_bytes`); see
[Monitoring](../../user-guide/operate/monitoring.md).

## Planning time

`asap_planner --format text` prints each stage's time and the plan
selection's solve times ([Inspect plans](../../library-user-guide/inspect-plans.md)).

!!! note "Skeleton"
    The parts below are still to write.

TODO:

- Profiling the planner itself (which stage, which MILP) with a recipe.
- Reading per-component RSS of the server, not only view memory.
