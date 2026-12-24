# Design: ingest engine, query engine and executor

Audience: developers and designers of the data plane.
Status: describes the code as built, at backend commit `c6d5b957` and
ASAPPlanner commit `f36719d1`.

## TLDR

The data plane is the server process that takes in time-series samples and
answers a known set of repeating queries over them. ASAPPlanner (the Planner)
decides in advance what to compute, and writes the decision as a plan: a
directed acyclic graph (DAG) of operators, plus the query texts. Some operators
run while samples arrive, and the rest run when a query arrives. The data plane
executes the plan and never changes what is computed.

Three components do the execution:

- **The ingest engine** turns samples into *views*. A view is a stored
  intermediate result, such as one sum per series for every 10-second window. (A
  series is one metric name with one set of labels.)
- **The query engine** turns views (and raw samples, if the plan keeps them)
  into answers.
- **The executor** (`asap-executor`, a library in ASAPPlanner) runs one piece of
  the DAG on one thread. Both engines call the executor.

```text
             samples                                        queries
                │                                              │
                ▼                                              ▼
   ┌─────────────────────────┐   snapshot of    ┌─────────────────────────┐
   │ Ingest engine           │   views and raw  │ Query engine            │
   │ pool of ingest threads  │ ───────────────► │ pool of query workers   │
   └───────────┬─────────────┘     samples      └───────────┬─────────────┘
               │ per time window                            │ per evaluation time
               ▼                                            ▼
        ┌─────────────────────────────────────────────────────────┐
        │ Executor: runs a piece of the DAG on the calling thread │
        └─────────────────────────────────────────────────────────┘
```

Five decisions explain most of the design:

1. **The executor is single-threaded, and the engines own all threads.** The
   ingest engine gets parallelism by splitting series across threads. The query
   engine gets parallelism by running different queries, and the different
   evaluation times of a range query, on different threads.
2. **Data is pulled inside a thread and pushed between threads.** An operator
   asks its input for the next batch. A thread sends messages to the next thread
   over a channel.
3. **Work happens on arrival where possible.** Many views are updated as samples
   arrive, so little work is left when a time window ends.
4. **Queries and ingestion do not block each other.** The ingest engine
   publishes immutable snapshots, and each query reads the newest one.
5. **A missing input is never treated as empty.** If a view does not cover the
   time range that a query needs, the query is not answered from the plan. The
   data plane then forwards the query to Prometheus, or refuses the query.

Three limits matter most today:

- A query for the current time is usually not answered from views, because the
  newest window stays open for late samples (15 seconds by default).
- One evaluation of a query uses at most one core.
- Views for `rate` and `increase` are computed when a window ends, not on arrival.

## Background

### The plan

The Planner reads a workload (query texts, how often each query repeats, and
accuracy targets) and produces an `InstallablePlan`. The plan holds one
DAG (`PhysicalASAPDAG`) and the query texts. Each query's answer is the output of
one root, which is a DAG node that the plan marks as an output.
Every node carries two properties that the engines obey:

- **Timing** says when the node runs: at ingestion time or at query time.
- **Lifetime** says how long the node's output is kept:
  - `None`: not kept. The output streams to its consumer.
  - `OneEvaluation`: kept for one evaluation time, so several consumers can
    share one computation.
  - `AcrossEvaluations`: kept for later evaluations. The node is a view.

### Running example

The rest of the document uses one plan. The workload is
`docs/examples/planner-layering-example1.json`, planned with
`raw_data_retained: false`, so no query may read raw samples. (The ingest engine
may still keep raw samples for its own use.) Both queries repeat every 10 seconds:

- **Q1**: `sum by (job) (rate(http_requests_total[1m]))`
- **Q2**: `topk by (job) (10, sum_over_time(http_requests_total[1m]))`

```text
 ingestion time     n0 Scan http_requests_total
                       │                    │
                       ▼                    ▼
 views, 10 s        n1 counter           n7 sum
 windows            per series           per series
 ───────────────────────┼────────────────────┼──────────────
 query time         n2 last 1 m          n8 last 1 m
                    n3 merge windows     n9 merge windows
                    n4 rate              n10 read sum
                    n5 sum by job        n11 top 10 by job
                    n6 read sum
                       │                    │
                       ▼                    ▼
                      Q1                   Q2
```

The view n1 stores a *counter state*: what `rate` needs to know about a series'
samples in a window, including resets to zero. A counter state depends on the
order of the samples. The view n7 stores a sum, which does not. Nodes n6 and n10
turn a stored state into a plain number.

The ingest engine computes n1 and n7 for every 10-second window. For Q2 at time
T, the query engine reads the six windows of n7 that cover the last minute,
merges them, turns each merged state into a number, and picks the top 10.

### The storage engine

The storage engine (`storage_engine`) holds the raw samples and the views, and
writes views to disk. Two of its types matter here:

- `PublishedStore` holds the newest snapshot. The ingest engine writes to the
  `PublishedStore`, and the query engine reads from it.
- `RunStore` presents one snapshot to the executor.

[Tiered view storage](tiered-view-storage.md) describes the storage engine.

## Glossary

- **Sample**: one `(series, timestamp, value)`.
- **Series**: one metric name with one set of labels.
- **State**: a partial result that can be stored, such as a sum, a counter state
  or a sketch (a small approximate summary, for example for quantiles).
- **Batch**: a set of rows in Arrow columns. A batch is the unit that operators
  exchange.
- **View**: the stored output of a DAG node with lifetime `AcrossEvaluations`.
- **Window**: a time range `(end − width, end]`. A view stores one set of rows
  per window.
- **Refresh group**: views with the same window width and phase that the ingest
  engine computes together.
- **Root**: a DAG node whose output the caller asks for.
- **Slot**: a DAG leaf that reads stored data instead of computing.
- **Run**: one execution of a piece of the DAG by the executor, on one thread. At
  ingestion time, a run covers one window, for all series or for a part of them.
  At query time, a run covers one evaluation time.
- **Scope**: what a run covers: a window or an evaluation time.
- **Evaluation time (T)**: the timestamp at which a query is answered. A range
  query has several.
- **Shard**: one ingest thread and the series that the thread owns.
- **Committer**: the one thread that changes the views.
- **Watermark**: the time up to which the ingest engine considers its input
  complete.
- **Close**: to end a window because the watermark reached the window's end.
- **Partial**: the rows of a window for one part of the series.
- **Seal**: to end a window's input on one shard, and emit the shard's partial.
- **Commit**: to append a window's rows to its views.
- **Push path**: building a window's views while samples arrive.
- **Window path**: building a window's views in one go after the window closes.
- **Snapshot**: an immutable copy of the store's contents, shared by reference.
- **Revision**: a number that grows each time a committed window changes.
- **Final answer**: an answer whose inputs are complete.

## Motivation and problem

A dashboard or alerting rule asks the same queries again and again over
overlapping time ranges. A general-purpose system reads the raw samples again
for every evaluation. ASAPPlanner removes the repeated work by choosing views
that several evaluations and several queries can share. A runtime then has to:

- keep the views current at the rate that samples arrive;
- answer queries from the views with low latency while ingestion continues;
- give the same meaning to each operator at ingestion time and at query time.

The third requirement is the reason for a shared executor. If each engine had
its own implementation of `sum`, `rate` or a sketch merge, the two could
disagree, and an answer would depend on where the Planner placed the operator.

## Status quo

The design below is implemented and in use. Its known deficiencies are the three
limits in the TLDR, and the defects and questions at the end. Three documents
cover parts of the design in more depth, and their benchmarks are the source of
the numbers below:

- [Data plane demo](data-plane-demo.md): coordination, query sharing, caching.
- [Parallel precompute](parallel-precompute.md): the push path and its
  alternatives.
- [Repository layout](repo-layout.md): crate boundaries and ingestion rules.

## Inputs, outputs, users and metrics of success

### Ingest engine

- **Configuration input**: the plan's refresh groups, and options for thread
  counts, lateness and memory.
- **Data input**: batches of samples, decoded by the protocol adapters
  (Prometheus Remote Write, VictoriaMetrics, OTLP, files). A collector can also
  send finished view states ([collector ingest](collector-sketch-ingest.md)).
- **Output**: published snapshots of the views, and of the raw samples if a
  query reads them.
- **Users**: the data plane's ingest routes and the query engine.
- **Metrics of success**: sustained samples per second, delay from a window's
  end to its commit, CPU per sample, and memory.

### Query engine

- **Configuration input**: the plan's query-time nodes, and options for thread
  counts, cache sizes and memory.
- **Data input**: a query root with one evaluation time, or with the times of a
  range query. The query engine first matches the query text to a root.
- **Output**: labeled values, or a reason why the plan cannot answer.
- **Users**: the data plane's Prometheus and ClickHouse query routes.
- **Metrics of success**: query latency (p50 and p99), queries per second, CPU
  per query, memory, and the share of queries answered from the plan.

### Executor

- **Configuration input**: a `PhysicalASAPDAG`, the views to read instead of
  compute, and the output roots.
- **Data input**: an implementation of the `DataStore` trait, a scope (a window
  or an evaluation time), and a memory limit.
- **Output**: batches for each root.
- **Users**: the two engines, and ASAPPlanner's own tests.
- **Metrics of success**: correct results, CPU per row, and respect for the
  memory limit.

## Design: overall execution model

### Installation

The data plane compiles the plan once, at startup. `PlanInstaller` first checks
that the query engine accepts the plan, then installs the plan into the ingest
engine, and then into the query engine. The query engine comes last, so no query
can reach a plan that an engine refused.
Compilation is done per refresh group, per query root, and per node that several
queries share. Each run reuses the compiled form.

### Who owns what

- **The Planner** owns what to compute, when to compute it, and what to keep.
- **The engines** own threads, scheduling, time, caching and failure handling.
- **The executor** owns operator semantics and the flow of data in one run.
- **The storage engine** owns layout, persistence and eviction.

The ingest engine may regroup views for scheduling, but computes the same views.

*Rationale.* An engine that never changes the computation keeps the Planner's
cost and accuracy reasoning valid. The query engine enforces the rule: a plan
that would make several queries recompute a node, without marking the node as
shared, is refused at installation.

### The interface between the two engines

The engines do not call each other. The ingest engine
replaces two shared references in `PublishedStore`, one for raw samples and one
for views. A reader copies both references and keeps its snapshot for as long as
needed. Copy-on-write keeps the cost low, because unchanged windows are shared
between snapshots.

*Rationale.* A slow query cannot block ingestion, and ingestion cannot change
the input of a running query.

## Design: executor

The executor comes first because both engines depend on its model.

### Three steps

1. **Compile.** `compile(dag, views, roots)` picks an operator for each node and
   checks schemas. Each view that the caller names becomes a slot, so the view
   and its inputs are not computed. For Q2, n7 is a slot, and n0 is left out.
   Each remaining `Scan` becomes a raw-data slot.
2. **Instantiate.** `instantiate(store)` binds every slot to a `DataStore`.
3. **Execute.** `execute` runs a query scope and returns one stream per root.
   `execute_ingestion` runs a window scope and returns every root's batches.

### The `DataStore` interface

The `DataStore` trait is the executor's only access to data. The two main reads
have different contracts:

- **Raw samples.** The requested time range and filters are hints. The executor
  applies both again, so a store may return extra rows.
- **Views.** The store must return exactly the windows that cover the requested
  range with no gap. The executor does not filter them. The store must return an
  error if a window is missing.

*Rationale.* Filtering a raw sample twice is harmless. A sketch cannot be
trimmed after it is built, so only the store can guarantee the right windows.

### Pull-based execution on one thread

Every operator is a stream of batches. A consumer polls its input, which polls
its own input, down to the slots. For Q2, the caller polls n11, n11 polls n10,
and so on to the view n7.

Operators fall into two kinds:

- **Streaming operators** (filter, project) emit output for each input batch.
- **Blocking operators** (aggregate, summary build, summary merge, sort, join)
  emit output only after their input ends. Summary builds still fold each batch
  into their state as the batch arrives. The push path relies on that property.

A run uses reference counts that are not thread-safe (`Rc`), so a run stays on
the thread that started it.

*Rationale.* Single-threaded runs need no locks or atomic operations between
operators, and leave parallelism to the engine, which knows how the data is
split. The rejected alternative is morsel-driven execution, in which any thread
takes any batch. Morsel-driven execution would need thread-safe state in every
blocking operator, and would break counters, whose result depends on sample
order ([parallel precompute](parallel-precompute.md), D1).

### One producer, many consumers

A DAG node can have several consumers. For example, `min_over_time(m[1m])` and
`max_over_time(m[1m])` can give two views fed by one `Scan`. The executor runs
such a node once and gives each consumer its own queue of batches. The queues
hold references, so no batch is copied. The node's lifetime and the scope decide
how the output is delivered:

- **Streamed.** Each batch goes to every consumer's queue when it is produced.
  All ingestion-time nodes are streamed, and so are query-time nodes with one
  consumer.
- **Held.** The node runs to the end before any consumer reads. Query-time
  `OneEvaluation` nodes with several consumers are held.
- **Read per consumer.** Each consumer reads the slot again. Query-time view
  slots, and raw-data slots with lifetime `None`, are read per consumer.

A query-time computed node with lifetime `None` and several consumers is an
error, because the Planner should have marked the node `OneEvaluation`.

*Rationale.* With streaming, a consumer that lags makes its queue grow. At
ingestion time, `execute_ingestion` polls all roots together, so the lag stays
small. At query time, the caller may read the roots in any order, so the
executor holds the whole output and charges the output to the run's memory limit.

### Memory, fairness and failure

- **Memory.** Each run has a byte limit. Queued batches and operator state are
  charged to the run, and a run over its limit fails. Nothing spills to disk.
  View states read from the store are not charged, because the store owns them.
- **Fairness.** A run yields after 32 batches from one producer, or after 1,024
  rows inside an operator loop, so sibling consumers and cancellation make
  progress.
- **Failure.** An error names the node that failed, and reaches every consumer.

## Design: ingest engine

### Threads

```text
 HTTP threads     decode requests, split samples by series
      │ samples
      ▼
 ingest-0 … ingest-(K−1)     shards: filter samples, update open windows
      │ reports           │ partials
      ▼                   │
 ingest (coordinator)     │  keeps the watermark, closes windows
      │ closed windows    │
      ▼                   ▼
 precompute (committer)      joins partials, commits in window order
      │        ▲
      │        └── precompute-0 … (P−1)   workers: compute the window path
      ▼
 PublishedStore, then persist-N threads write view files
```

By default, K is a quarter of the cores (at least 1), and P is a quarter of the
cores (from 1 to 4). With P = 1, the committer does the workers' job. A few
helper threads that only forward or compress data are not shown.

Every arrow between threads is a channel. A producer pushes work, and the receiver
never asks for more.

### How samples are split across shards

A sample goes to shard `series id modulo K`, where a series id is the integer
that the store assigns to a series at first sight. So one shard sees all samples
of a series, in the order in which requests were admitted.

*Rationale.* In the PromQL plans surveyed for the push path, every ingestion-time
summary was per series ([parallel precompute](parallel-precompute.md)). Splitting
by series makes the shards' partials disjoint, so joining them is a
concatenation and not a merge. Rejected alternatives:

- **Round-robin** gives even load, but every series then needs a merge across
  shards, and counters lose their sample order.
- **Hash by group key** skews badly when a query groups by a label with few
  values.

The cost of splitting by series is that one very hot series cannot use more
than one core.

### When a window closes

The coordinator keeps one watermark for all shards. The watermark follows the
newest sample seen by any shard, minus the allowed lateness (15 seconds by
default). Two other sources can also move the watermark forward: a producer can
declare its input complete up to a time, and the wall clock takes over when no
samples arrive.

Before moving the watermark, the coordinator sends a flush to every shard. A
shard answers after processing everything queued before the flush. A window
therefore closes only after every sample admitted before the flush is counted.

*Rationale.* The rejected alternative is a watermark per shard, with the minimum
as the global watermark. An idle shard would hold the minimum back. An early
version without the flush also closed windows before slower shards had processed
their samples. With a flush, an idle shard answers at once.

### Push path: fold samples on arrival

The push path is the server's default. In the running example, the push path
builds n7:

1. On the first sample for window (110 s, 120 s], a shard instantiates the
   refresh group's compiled DAG. The raw-data slot is bound to a channel that the
   shard feeds.
2. The shard gathers samples into batches of up to 32,768 samples or 1 second,
   and puts each batch into the channel. The shard then polls the run until the
   run has no more input. The new samples are now folded into n7's sums.
3. The coordinator closes the window and tells every shard to seal it. The shard
   ends the channel, so the run finishes and returns one sum per series. The
   shard sends the rows as a partial.
4. The committer waits for K partials, concatenates them, and commits.

The executor needs no push interface. The run still pulls, but its source has
no more input until the shard supplies a batch. All views in the group receive
the same batch on the same thread.

*Rationale.* Folding on arrival spreads the work over the window and removes the
need to buffer raw samples. Running each view on its own thread was rejected:
in an experiment on ClickHouse, cross-thread fan-out used 27–60% more CPU
([parallel precompute](parallel-precompute.md), D2).

### Window path: compute after the window closes

The shards buffer raw samples. When the window closes, workers run the refresh
group's DAG over the buffered samples in one go. If every operator works on each
series alone, the committer splits the window into P runs over disjoint series.

A refresh group takes the push path only if all of the conditions below hold:

- Every operator works on each series alone.
- The group reads no other group's views.
- No operator carries state from one window to the next.
- No view depends on sample order.
- Every `Scan` reads exactly the group's window. (A trial run checks the
  condition at installation.)

*Rationale for the sample-order condition.* A counter (for `rate` and
`increase`) or an instant rate cannot absorb a late sample by merging, because
counter resets depend on order. The window must be recomputed from raw samples,
so the raw samples must be kept anyway. In the running example, n1 is a counter
and n7 is a sum. The plan puts both in one refresh group. The ingest engine splits
the group in two, builds n7 on the push path, and builds n1 on the window path.

### Commit order

The committer is the only thread that changes the views. Windows of one refresh
group commit in time order, even if their runs finish out of order. A group that
reads another group's views waits until the windows it needs are committed.

*Rationale.* A single writer keeps publishing simple: a snapshot is always a
consistent prefix of each view. For on-time samples, the committer only
concatenates batches, so the thread does little work per window.

### Late samples

A sample for a committed window is late. The committer updates the window if the
window is still retained:

- **States that merge** (sums, sketches): the DAG runs over the late samples
  alone, and the result is merged into the stored window.
- **States that depend on order** (counters): the window is recomputed from the
  retained raw samples.

Both kinds of update run on the committer thread. A changed window gets a new
revision, so cached answers that used the old revision are discarded. A sample
that is too old for every window and every query is dropped and counted.

### Overload and failure

- **Overload.** Each stage has a bound, and a full stage slows the one before
  it. If too many closed windows wait to commit, the coordinator stops. The shard
  queues then fill, and new requests get HTTP 503, which senders retry. A request
  is accepted whole or not at all.
- **Failed run.** A failed run loses only its own window. Later windows still
  commit, and queries that need the lost window are not answered.
- **Restart.** Committed windows are reloaded from disk. Raw samples and open
  windows are not on disk, so the windows open at a crash stay missing.

### Evidence

The numbers come from [parallel precompute](parallel-precompute.md), published in
November 2026. Counters moved from the push path to the window path in December
2026. Both workloads below contain `rate` and `increase` queries, so the push-path
numbers include work that now runs on the window path. The numbers support the
choice of the push path, but do not predict current performance. A new measurement
is needed.

- **Scaling.** On a dashboard workload with 12 views and 200,000 series, the
  push path accepted 3.25M samples/s on 12 cores and 6.59M on 28.
- **Catch-up load.** On the demo workload, the push path accepted 3.59M
  samples/s, and the window path 2.22M. Peak memory was 0.86 GB for the push path
  and 7.1 GB for the window path.
- **Steady load.** On the same demo workload at 342k samples/s, the two paths
  were close: 1,589 and 1,620 core-seconds, with the same answers.

## Design: query engine

### Life of a query

1. **Match.** The query engine compares the query text with the plan's query
   texts. A PromQL query must match exactly, ignoring leading and trailing
   spaces. ClickHouse SQL may differ in the window's absolute time. A query with
   no match is forwarded.
2. **Look up.** The query engine checks the result cache for (root, T).
3. **Queue.** On a miss, the query joins one queue shared by all workers.
4. **Run.** A free worker takes the newest snapshot, runs the root's compiled
   DAG at T, and converts the rows to labeled values.
5. **Cache.** The worker stores the answer if the answer is final.

For Q2 at T = 120 s, the worker needs the six windows of n7 that cover
(60 s, 120 s]. If one is missing, the query is reported as not ready.

One consequence is that a query for the current time is usually not ready. With
the default lateness and a steady stream, the window that ends at 120 s closes
after a sample newer than 135 s arrives. T must also fall on a window boundary,
because windows cannot be cut.

### Threads

A fixed pool of workers (`query-N`, one per core by default) runs queries. One
worker runs one evaluation from start to end.

- **Many queries** run in parallel, one per worker.
- **A range query** is split into its evaluation times. At most one evaluation
  per worker is in progress for each range query, so a long range does not flood
  the queue. All evaluations read the same snapshot.
- **One evaluation** is never split across workers.

*Rationale.* Dashboards send many small queries, so running queries side by side
uses the cores without coordination inside a query. The fixed pool also bounds
memory: active runs hold at most the worker count times the run limit (4 GiB by
default). The cost is that the latency of one large evaluation is limited by one
core.

### Sharing work between queries

The plan can mark a query-time node as `OneEvaluation` and give the node to
several queries. The query engine then compiles the node as its own run, and the
queries read its output through a view slot. For each (node, T), the first query
that needs the node computes it. Other queries wait for the result and reuse it.

A result is stored for reuse only when its inputs are complete: the node reads
only views, or the watermark has passed T. Otherwise each query computes the
node itself. Results are dropped 60 seconds behind the watermark by default.

*Rationale.* Sharing through a view slot needs no change in the executor, and
queries that start at slightly different moments can still share.

### Result cache

The result cache keeps final answers by (root, T). An answer is final when the
root reads only views, or when the watermark has passed T. Instant and range
queries share entries. Before use, an entry is checked against the revisions of
the views it read, and is discarded if a late sample changed them.

*Rationale.* A dashboard that refreshes a one-hour panel moves the range by one
step and repeats the rest. In the range benchmark, a repeated request of 964
evaluations found 960 in the cache. CPU time fell from more than 170 seconds to
less than 2 ([data plane demo](data-plane-demo.md)).

### Failure

- **Not ready.** A view window or raw sample is missing.
- **Failed.** The run hit its memory limit, an operator error or a panic. The
  worker survives a panic and takes the next query.

In both cases the data plane forwards the query to Prometheus with the reason,
or refuses the query if forwarding is off. A range query is answered only if
every evaluation succeeds. The remaining evaluations still run after a failure,
so that their answers fill the cache for the next request.

## Open questions and known defects

### Design questions

- **Will `asap-executor` be replaced?** An ASAPPlanner proposal
  (`datafusion-query-engine.md`) would run the query-time part of the plan on
  DataFusion and delete the executor. The proposal is still in discussion. The
  ingest engine also depends on the executor, and the proposal does not cover the
  backend's push path.
- **Can counters return to the push path?** Counters could be folded on arrival
  while compressed raw samples are kept only for late data.
- **Should one evaluation use several cores?** Views are split by series on
  ingestion, but the split is not kept in the store or used by queries.
- **Should queries be cancelled and queued with a limit?** A query that no
  worker has started is skipped if its client disconnects. A started query runs
  to the end. The queue has no size limit.
- **When does the coordinator become the bottleneck?** The coordinator is one
  thread. In the November measurements, the coordinator limited throughput
  beyond 28 physical cores when requests were small.
- **Should late updates leave the committer?** Recomputing a counter window runs
  on the committer thread, so many late samples can delay other commits.
- **Should sealing be split into chunks?** A shard seals a whole window before
  taking more samples, so a large window can stall ingestion briefly.
- **How should a plan be replaced at run time?** Both engines accept one plan
  per process.

### Known defects

Both defects were reproduced at backend commit `0d358f8d`. The code involved is
the same at `c6d5b957`.

- **A panic in a shared node blocks its waiters forever.** If the query that
  computes a shared node panics, `QueryTimeResults::get_or_compute` leaves the
  entry marked as in progress. A later query for the same (node, T) can then
  wait forever and hold a worker.
- **`@ start()` gives wrong answers in range queries.** The executor expects the
  bounds of a range query (`with_query_range`), and the query engine does not
  supply them. For `sum_over_time(m[1m] @ start())`, every step should have the
  same value, but the value changes at each step. `@ end()` uses the same code
  path.
