# Planner benchmark

Measures the planner itself: per-stage wall time, per-stage peak RSS, memo
and candidate counts and the MILP's size, as generated SQL workloads grow.
Each job plans one workload with the `planner_bench` binary
(`crates/core/planner/asap-planner-cli/src/bin/planner_bench.rs`), which
prints one JSON line per run.

Past results are in [`results/`](results/), one folder per run; start with
each run's `summary.md` or `pruning.md`:

| Folder | What it measured |
|---|---|
| [`sql-2026-11-19/`](results/sql-2026-11-19/) | One full run: 1563 jobs (scaling ladders up to 1024 queries, one-factor-at-a-time sweeps, random configs; three seeds) on four nodes |
| [`sql-2026-12-01-pruning/`](results/sql-2026-12-01-pruning/) | The same 1563 jobs with search-space pruning on and off, on eight nodes (four per setting); `analysis/pruning_on/` and `analysis/pruning_off/` were each made by running `analyze.py` over that setting's node files only, and `compare_pruning.py` wrote `pruning.csv` and `pruning.md` |

The numbers describe the planner at the commit each run used, not today's
planner.

| Script | Does |
|---|---|
| `gen.py` | Renders one config (a dict of axis values) into a `PlanningWorkload` and its SQL table declarations; `manifest.py` imports it |
| `manifest.py` | Writes every job's workload and tables and splits the jobs into per-node shards |
| `runner.py` | Runs one shard on one node, under memory and time limits |
| `cluster.sh` | Copies the shards to SSH hosts, starts the runners, reports progress, collects the results, stops the runs |
| `analyze.py` | Turns the collected results into a CSV, plots and `summary.md` |
| `compare_pruning.py` | Compares a run with search-space pruning on against one with it off |

`analyze.py` and `compare_pruning.py` need `pandas`, `numpy` and (for
`analyze.py`) `matplotlib`. The hosts need only Python 3.

## Run it

From the repository root. `<bench>` is a local folder for the jobs and the
results; `<remote>` is a folder on each host.

1. Build the binary. `cluster.sh` copies `target/release/planner_bench`;
   set `PLANNER_BENCH_BIN` to copy another build.

   ```sh
   cargo build --release -p asap-planner-cli --bin planner_bench
   ```

2. Write the jobs, here for 4 shards. `--only probe` writes one tiny job
   per aggregate family and option, with one seed, to try the setup first;
   `--only calib` writes three scaling ladders (baseline, low and high
   sharing) up to 256 queries.

   ```sh
   python3 tools/planner/planner-bench/manifest.py <bench> --nodes 4
   python3 tools/planner/planner-bench/manifest.py <probe> --nodes 1 --only probe   # optional
   ```

3. Copy everything to the hosts. Host `i` runs shard `i % shards`, with
   pruning on for `i < shards` and off otherwise, so 8 hosts and 4 shards run
   every job once per setting; with 4 hosts, every job runs with pruning on.
   `--probe-dir` gives the hosts that run shard 0 the probe jobs too.

   ```sh
   tools/planner/planner-bench/cluster.sh deploy --hosts h0,h1,h2,h3,h4,h5,h6,h7 \
     --remote-dir <remote> --bench-dir <bench> --shards 4 [--probe-dir <probe>]
   ```

4. Start the runners. They keep running after the SSH session ends. The
   limits go to `runner.py` as given; its docstring lists them.

   ```sh
   tools/planner/planner-bench/cluster.sh launch --hosts h0,...,h7 --remote-dir <remote> \
     --shards 4 --runner-args "--workers 3 --mem-gb 3 --solo-mem-gb 10"
   tools/planner/planner-bench/cluster.sh status --hosts h0,...,h7 --remote-dir <remote>
   ```

   A runner that stops part way resumes when launched again: it skips the
   jobs already in its results.

5. Collect the results into `<bench>/results/node<i>_results.jsonl` and the
   selected plans into `<bench>/plans/pruning_{on,off}/`, then stop the
   runners.

   ```sh
   tools/planner/planner-bench/cluster.sh collect --hosts h0,...,h7 --remote-dir <remote> \
     --bench-dir <bench> --shards 4
   tools/planner/planner-bench/cluster.sh stop --hosts h0,...,h7 --remote-dir <remote>
   ```

6. Analyze. `analyze.py` reads the `node<i>_results.jsonl` files
   (single-digit `i`) and writes a CSV, plots and `summary.md`. Without
   `--pruning` it reads every node as one run into `<bench>/analysis/`, so
   use that only when every node ran with the same setting. For a run with
   pruning on and off, analyze each setting apart (into
   `<bench>/analysis/pruning_on/` and `pruning_off/`, reading only that
   setting's nodes) and compare them with `compare_pruning.py`, which writes
   `<bench>/analysis/pruning.csv` and `pruning.md`.

   ```sh
   python3 tools/planner/planner-bench/analyze.py <bench>                  # one setting
   python3 tools/planner/planner-bench/analyze.py <bench> --pruning on     # on and off
   python3 tools/planner/planner-bench/analyze.py <bench> --pruning off
   python3 tools/planner/planner-bench/compare_pruning.py <bench>
   ```

To run one shard on this machine instead, put the binary and the
capabilities file next to the jobs, as `cluster.sh deploy` does, and call the
runner directly:

```sh
cp target/release/planner_bench \
  tools/planner/dag-viewer/deployment-capabilities/every-summary-family.json <bench>/
mkdir -p <bench>/results
python3 tools/planner/planner-bench/runner.py <bench> <bench>/shard0.jsonl \
  <bench>/results/node0_results.jsonl --workers 4
```
