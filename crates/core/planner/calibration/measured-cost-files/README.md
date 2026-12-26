# Measured cost files

Each file is a deployment's measured cost file: a `CostInputs` JSON
(`asap_planner --cost-inputs <file>`, or `PlanningModels::with_cost_inputs`).
It holds what the deployment's data plane measured on one machine. The file
name is the machine key: CPU architecture, CPU model, logical cores and memory
type. Hostnames are never used.

`x86_64-intel-xeon-e5-2683-v3-56t-registered-ddr4.json` was fitted on 2026-12-03
from one data plane's runs of three SIL intents (`drill_cnt`, `dash`, `rca`).
There were 60 rounds each, all three planning modes, and two repetitions. Times are
CPU ns of the data plane's threads:

| entry | value | fitted from |
|---|---|---|
| `Scan` at query time | 41 ns per row read, 8,700 ns per series visited | four filtered raw reads (predicted/measured 0.85-1.15); held out: 1.01, 1.36 |
| `TimeRange` at query time | 0 | inside the scan's per-row time |
| `Scan` at ingestion time | 150 ns per arriving row | chain upkeep of four chains, one and two label columns (85-305 ns per row with the update) |
| chain update (exact; DDSketch 116), at ingestion and in a query-time chain | 55 ns per row | the same fit |
| state emitted at a window close, persist included | 3,900 ns (charged as the formula's emit plus `ns_per_state_emitted`: 2,400 exact, 1,400 DDSketch) | the same fit |
| `SummaryMergeWindows` (exact) | 780 ns per narrower state merged (about 3,900 per state it emits) | the same fit |
| `SummaryMerge` at query time | 200 ns per exact state, 1,200 per DDSketch state, all-in | three merges of 92k-1M states (predicted/measured 0.75-1.25) |
| `FinalizeExactAccumulator` | 300 ns per group | the same merges |
| `SummaryEstimate` (DDSketch) | 3,700 ns per group | the data plane's estimate runs |
| memory per exact state | 48 bytes | the (host, user) chain's resident views |
| raw rows | kept in memory, 32 bytes per row | the raw store's bytes over rows held |
| `ns_per_ingested_sample` | 460 ns (decode 230, append 230) | per-phase CPU counters |

The view window cache mirrors the data plane's configuration: 60 s idle and
15-minute files.

`x86_64-intel-xeon-e5-2660-v2-40t-unknown-memory.json` is the same table for a
second machine. On it, the same plans took 1.22-1.28x as long in every operator
class: raw read, merge, and chain upkeep. So every measured time is 1.25x, and
the formula-costed nodes are scaled 1.25x (`frozen_calibration_factor`).

A file is refitted by measuring the data plane again on that machine. The
planner reads only the file.
