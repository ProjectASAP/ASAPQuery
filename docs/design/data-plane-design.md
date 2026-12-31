# AsapDB data plane design 

This doc describes the design of the ingest-time precompute engine, the query engine, and the DAG executor contained in `crates/core/planner/asap-executor`. The ingest-time precompute engine takes a stream of raw data as input, and produces a stream of summaries/materialized views which are stored in a ViewStore (described in `TODO: add link to design doc`). The query engine receives a batch of queries and uses the stored views in the ViewStore as well as raw data in the RawDataStore to efficiently compute query results.

## Ingest-time precompute engine

Config input:
Data input: Stream of time-series data
Data output: Stream of summaries

Metrics of success:
- High performance: Sustained ingestion throughput
- High performance: End-to-end processing latency of a data item
- Scalability when query / data scale increase:Scalable to multi-threads in a single-machine setting
- Low cost: Memory usage (RSS)
- Low cost: CPU usage

## Query time engine

Config input: PhysicalASAPQueryDAG
Data input: Batch of queries
Data output: Batch of query results

Metrics of success:
- High performance: Sustained query throughput
- High performance: End-to-end processing latency of a query
- Scalability when query / data scale increase: Scalable to multi-threads in a single-machine setting
- Low cost: Memory usage (RSS)
- Low cost: CPU usage


## Common design discussion

For both ingestion and query engines, we need to answer the following questions for scalability goal:
> Q1: Given a forest of DAGs to execute (either an ingest-time DAG or a query-time DAG) and a pool of N available threads, what is the best way to distribute the computation across the N threads?
> Q2: How does data move one from thread to another?

For Q1, distributing the computation may involve running the same forest of DAGs on each thread on disjoint partitions of the data (data parallelism), running disjoint sub-DAGs on each thread (operator parallelism), or a hybrid design. This logic may be different for ingest-time vs query-time as they operate in different settings. The ingest-time engine takes raw data as input, while the query-time engine usually operates on materialized summary views (stored in the ViewStore) as well as raw data, based on the plan.

As we will see below, answering this questions requires us to take the properties of each operator in the DAG into account. These properties includes whether it is stateless or stateful, whether it is maintaining per-group state or not, whether it is mergeable: a distributive, holistic or algebraic aggregate, etc.

For Q2, we answer it separately for engine below.

### Ingest-time engine

For the ingest-time engine, our current goal is to maximize sustained ingestion throughput. Minimizing end to end latency is a secondary goal. Thus, we hand craft a policy that simply attempts to maximize data parallelism:

```
Policy: Maximizing data parallelism

Logic:
Find a sub-DAG (S) that can be duplicated across threads. To maximize data parallelism, we want S to be maximal
Constraint: S must not contain any non-mergeable operators

Thread 0 executes all computes between S and the DAG leaves. In this case, thread 0 only partitions data across threads
Thread 1 to N-2 execute parallel copies of S
Thread N-1 merges the outputs of parallel copies of S and executes the portion of the DAG between S and the DAG roots.
```

Answer to Q2: We use a push-based model for moving data between threads. This includes partitioning of input data across different threads, and any merges to be performed on the summaries produced by each thread, before it is sent to the storage engine This is based on the design of Arroyo (`TODO: add citations`).

### Query engine

For the query-time engine, our goal is to minimize latency and compute resources. Maximizing query throughput is a secondary goal. Thus, we hand craft these two policies.

```
Policy: Only query parallelism

Logic:
Each query is routed to a separate thread. Each thread executes the sub-DAG rooted at the query's root. This policy may duplicate computation across queries.
```

```
Policy: Eliminate duplicate computation

Logic:
Partition the forest of DAGs into disjoint chains. Chains are DAGs where each operator has maximum one parent and maximum one child.
```

Answet to Q2: `TODO: add answer`.

### Executing DAGs in a single thread

Both the engines need to decide how DAGs are computed in a single thread. This is the concern of the `asap-executor` crate in AsapDB (`crates/core/planner/asap-executor`).
This design is based on a pull-based model for supporting DAGs where each node's output may flow to multiple consumers.

`TODO: What about nodes taking multiple inputs?`
