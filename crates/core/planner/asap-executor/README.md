# ASAP executor

An independent Rust physical operator DAG runtime shared by ingestion time and
query time execution. The library requires no deployment runtime, server,
storage implementation or DataFusion. Batches are Arrow columns
(`Batch`); DataFusion informed the design, it is not the execution
framework.

`plan::PhysicalDAG` binds typed operator inputs to node IDs, each node with the
plan's `Lifetime`. A `RunContext` carries query or ingestion scope,
cancellation and byte accounting. Executions use the caller's worker and
worker-local streams, with no internal thread pool.

A node runs once per evaluation time in a run (an `@` anchor evaluates the
nodes below it at another time; a leaf read per consumer runs once per
consumer), as its `Lifetime` and the run's scope say:

- Query time, a leaf with `None` or `AcrossEvaluations` (rows a store or
  the operator keeps): `None` (a raw data scan the plan does not
  materialize, or any other leaf such as a constant, which holds its own
  rows) or `AcrossEvaluations` (a materialized view slot, or raw data kept
  at ingestion). Each consumer reads it on its own, and
  nothing is held. Stage 3 never gives a query-time `None` result more than
  one consumer; a view slot, or a leaf in a hand-built DAG, may have
  several. For example, an `AcrossEvaluations` scan read by two queries is
  two store reads.
- Query time, `OneEvaluation` (a computed node or a leaf) with more than
  one consumer: the node runs once, to the end, before any consumer reads
  it, and every consumer reads its finished output independently, as the
  planner charges one run whose output is held. Likewise a computed
  `AcrossEvaluations` node with more than one consumer: an unbound view
  (a compile with its view slot not bound computes it for its readers in
  the query run), or a node of a hand-built DAG. For example, a
  `OneEvaluation` scan read by three queries is one store read. The output is charged to the run's byte budget until
  every consumer has read it; over the budget the run fails with
  `MemoryLimit` (nothing spills). With one consumer the node streams to it,
  since no sibling can wait on that consumer.
- Query time, `None` computed node: streamed to its one consumer. More than
  one consumer is a planner bug; `execute` returns an error naming the node
  before any operator starts.
- Ingestion time: every node streams, whatever its lifetime. A node with
  several consumers (one per-row node feeding several chain builds or views)
  runs once and each batch reaches every consumer's own queue. The queues
  are bounded only by the run's byte budget: a consumer that lags holds what
  the others have read. `execute_ingestion` polls every root itself and
  returns one future that resolves to each root's batches, for the caller to
  write.

`execute` runs a query and returns one stream per root; the caller may drain
them in any order. It rejects an ingestion scope, which `execute_ingestion`
runs, and `execute_ingestion` rejects a query scope. Dropping one consumer
does not cancel other consumers.

`operators::Operator` implements native batch sources, scalar values,
projection, filtering, grouped exact aggregation, semi-join, grouped Sort and
Limit, vector-to-scalar conversion, Union, and summary construction/merge/evaluation.
Sort followed by Limit implements grouped ranking; no dedicated TopK physical
operator is needed. Summary construction updates state batch by batch. End of
input means the supplied query range or ingestion window is complete.

```rust
use asap_executor::{
    expressions::Expression,
    operators::Operator,
    values::Value,
    plan::PhysicalDAG,
    runtime::{Limits, RunContext, Scope},
};
use asap_executor::planner::stages::Lifetime;
use asap_executor::planner::ir::schema::DataType;
use futures::{executor::block_on, StreamExt};

let source = Operator::scalar(Value::Int64(7), DataType::Int64)?;
let negate = Operator::project(source.schema(), vec![
    ("value".into(), Expression::Negate(Box::new(Expression::Column(0)))),
])?;
let mut plan = PhysicalDAG::default();
plan.add(0, vec![], source, Lifetime::None)?;
plan.add(1, vec![0], negate, Lifetime::None)?;
let run = RunContext::new(
    Scope::Query { evaluation_time_ms: 1000 },
    Limits::default(),
)?;
let mut output = plan.execute(&[1], run)?.remove(0);
let batch = block_on(output.next()).unwrap()?;
assert!(matches!(batch.to_rows()[0][0], Value::Int64(-7)));
# Ok::<(), asap_executor::Error>(())
```

`physical_planner::compile` accepts a Planner `PhysicalASAPDAG` and the materialized views it reads.
The result is instantiated with the deployment's data store. It rejects unsupported operations and
schema mismatches before starting a source. Implement `sources::DataStore`
for deployment data (raw data and materialized views), including
asynchronous I/O; computation operators remain in the library. The public `planner` export identifies the exact Planner types used
by the crate. The physical compiler currently supports a subset of those types and
operations; it does not interpret an unknown node as external fallback: a
node without a native lowering fails compilation, and the deployment runtime
must execute it.

Plain values preserve Planner scalar/collection types and nullability. Numeric
arithmetic uses matching Int64 or Float64 inputs; integer overflow is an error.
Boolean predicates use three-valued logic. Native summary states currently cover
exact Sum/Count/Min/Max/Counter/IRate, KLL, DDSketch, HLL and Float64 weighted CMS and CountSketch with candidate heaps. Binding checks family,
parameters and evaluation compatibility; source batches also validate state payloads.
Existing accumulator algorithms are reused as kernels behind these operators.

This crate is owned by ASAPPlanner. Its `planner-types` dependency is the local
IR crate, so a contract change and its execution tests belong in the same PR.
Deployments supply storage/ingestion sources and adapt output protocols. The
library depends on no deployment runtime. A runtime's raw `Scan` remains a separate
deployment capability.

See [the design](../../../../docs/design/planner/physical-planning-and-deployment.md).

## Module boundaries

The modules form three layers; each reads only the layers below it, as the
crates they will be split into will (checked by `tests/layering.rs`):

1. `values` (`src/values/`): the data that flows at run time: `Value`,
   errors, and the `AggregateCore` interface a summary value holds.
2. `summaries` (`src/summaries/`, re-exported at the crate root):
   - `summary_kernels`: in-memory summary state over `asap_sketchlib` and exact Planner state: merge, typed evaluation and update adapters.
   - `factory` and `StateColumnUpdater`: build a kernel for a summary type, and a column of states sample by sample.
   - `StateColumn`: the summary states of one batch column.
   - `capability`: explicit kernel, native-batch and typed evaluation validation.
   - `evaluation`: evaluations over merged exact summary states.
   - `supported_summary_families`: the summaries this executor declares.
3. execution:
   - `Batch` (`src/batch/`): equal-length Arrow columns, in the layout of
     their Planner types, with their state columns.
   - `plan`: immutable DAG, operator interface, schemas and execution properties, and how each node runs by its `Lifetime`.
   - `runtime`: per-run streams, memory reservations and cancellation.
   - `expressions`: scalar evaluation; typed builders and the Planner expression adapter.
   - `operators`: projection, filter, joins, aggregate/window, sort, limit and summary implementations.
   - `sources`: the `DataStore` data interface, `Scan` and the in-memory store.
   - `physical_planner`: native operator lowering, typed input slots and checked instantiation.

The `factory`, `traits` and `arithmetic` paths are re-exports. They contain no alternative
execution implementations.

Sketch algorithms and their state encodings belong to `asap_sketchlib`. Wire decoding, delta
frames, edge sampling and storage statistics belong to deployments. Kernels hold one population's
state; operators own grouping.

A source must be `Boundedness::Bounded` to feed a blocking operator. Every
read of a `DataStore` is bounded: a store returns the rows of one run's
request and ends. `PhysicalDAG::properties` validates these requirements
before any source starts and returns boundedness and emission mode for every
reachable node. Custom physical sources expose the same facts through
`PhysicalOperator::properties`.

Blocking operators reserve estimated workspace and yield cooperatively during
row processing and sort merges. Cancellation releases reservations when the
stream is polled or dropped. Individual scalar evaluations, bounded sort chunks
and sketch kernel calls are synchronous; this is not preemptive execution.
There is no spill or partitioned parallel execution in this implementation.

## Physical compilation and deployment inputs

`physical_planner::compile` accepts a Planner `PhysicalASAPDAG`, the
materialized views the computation reads (`PhysicalASAPDAG::materialized_views`)
and output roots. Every `Scan` leaf is a raw data slot and every given view a
materialized view slot; each has its node's `output_schema`. It returns a
reusable `CompiledPhysicalDAG` containing selected native operators and no
live readers. Compilation validates schemas, input ordering, sharing and
boundedness before deployment source access.

A deployment calls `CompiledPhysicalDAG::instantiate` with one `DataStore`
handle per run, which presents one consistent state to every read of that
run. Each raw data slot calls `read_raw_data(source, RawDataRequest)` (time
range, the slot's schema, predicates); the request is a hint, and the
executor re-applies its time range and predicates. Each materialized view
slot calls `read_materialized_view(view, MaterializedViewRequest)` (the time
range its state summarizes, and the slot's schema); the store returns exactly
those states, which the executor does not re-filter or charge to the run. A
time series is a table `(ts, value, *labels)` read like a SQL table: the DAG's
own `TimeRange` keeps each window, an instant selector's latest sample per
series, and drops Prometheus stale markers. The DAG executes through the
shared runtime with independent per-run state. Window coverage and
maintenance-policy admission remain deployment/planning contracts; this
compiler does not discover storage or silently change a selected maintenance
strategy.

Tumbling window construction and geometry belong to deployment. A deployment refreshes
each tumbling window view once per tumbling window and returns the tumbling-window states from its store; the
query DAG merges and reads them out as computation.
