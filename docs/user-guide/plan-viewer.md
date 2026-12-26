# Plan Viewer

See which plan AsapDB picks for a workload, what it keeps, and the plans it turned down.

The Plan Viewer is a web page that plans a workload and draws the result:
the plan AsapDB would install, what each part of it keeps, its predicted
cost, and the costlier or invalid plans it was compared with. It plans
only; it does not run the plan or read your data.

## Start it

From the repository root, with Rust/Cargo and Python 3 installed:

```sh
python3 tools/planner/dag-viewer/server.py
```

The server builds the planner's command-line tool (a few minutes the first
time), writes the example documents into `tools/planner/dag-viewer/out/`
and prints the address, `http://127.0.0.1:8000`. On a remote machine,
forward the port first: `ssh -L 8000:127.0.0.1:8000 <host>`.

| Option | Use it to |
| --- | --- |
| `--port 8765` | Serve on another port |
| `--skip-build` | Reuse an already-built planner tool |
| `--regenerate` | Rewrite the example documents after a planner change |

## Look at an example

The tabs at the top open the examples. Each starts with a sentence saying
what the workload is. Start with:

- **1 · dashboard panels**: two dashboard panels; the all-exact
  plan wins.
- **3a · historical p99 batch**: five p99 reports over 1 to 5 years, run
  once.
- **3b · live p99 panel**: one sketch over the whole window beats both the
  exact answer and a chain of small windows.

`#example3b` in the address opens a tab directly.

The costs in the examples rest on illustrative statistics. Read them as a
ranking, not as a prediction.

## Read the page

The page has two halves: what the planner was given, then what it produced.

| Panel | What it shows |
| --- | --- |
| Query workload | Each query with its accuracy (`exact`, or `ε=…, δ=…`), latency bound and how often it runs. |
| Input | The queries as one drawing, before planning. |
| Data workload | The facts given about each metric (series count, sample interval, distinct values per label, …). |
| Deployment and planner settings | What the deployment can do, the cost model, and whether accuracy targets were enforced. |
| The line under "Planner output" | Whether a plan was selected, or why not, and any warnings. |
| Selected plan | What the plan computes, from the data (bottom) to each query's answer (top), with each step's timing and cost. |
| Materialized views | What AsapDB would keep for the selected plan, one row per view: how it is refreshed and how long it is kept. Click a row to select its node. |
| Details | The node or edge you clicked. |

In the drawings, blue nodes are data sources, grey ones are ordinary query
operations and purple ones are summaries (sketches and exact aggregates);
a thick border marks a query's answer, and `shared ×n` marks a step that
n queries read. To follow one query, pick it in **highlight query**:
everything it does not use dims. Click a node to see its details; click
the background to go back. Drag to pan and scroll to zoom.

The page also has a panel that shows how the planner searched. It is
described for developers in [Inspect plans](../library-user-guide/inspect-plans.md#the-plan-viewer).

## Plan your own workload

Click **Open stage document or workload…** and pick your
[workload file](../api-reference/formats/workload-file.md); the server
plans it and shows it. Or click **Workload sets** and pick a row.

A workload you open this way is planned with accuracy targets ignored, so
the plan shown can be cheaper than the one `asapdb-cli plan` selects.
**Deployment and planner settings** says which applied; the examples and
the workload sets that say so are planned with accuracy targets enforced.

## When something goes wrong

| Symptom | What to do |
| --- | --- |
| `Could not load the planner output: …` | The document is from an older planner; open the workload file again instead. |
| `Could not plan <file>: …` | The message says why. A network error means the page was opened without the server: start `server.py` and open the address it prints. Otherwise the workload has an error, which the message names; see [Writing a workload](workload/writing-a-workload.md). |
| `no plan selected: …` under "Planner output" | No plan meets every query's requirements; the reason follows. |
| The examples don't change after a planner change | Restart the server with `--regenerate`. |
