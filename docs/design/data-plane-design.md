This is a design doc to explain the design of the data plane, which includes the ingest-time precompute engine, the query engine, and the DAG executor (contained within `ASAPPlanner/asap-executor`).

# Ingest-time precompute engine

Config input:
Data input: Stream of time-series data
Data output: Stream of summaries

Metrics of success:
- Sustained ingestion throughput
- End-to-end processing latency of a data item
- Memory usage (RSS)
- CPU usage

Design:
- Most of the compute is performed in a data parallel manner
- One thread (`T_0`) shards incoming data across multiple threads
- A pool of threads (`T_1, T_2, ... T_n`) execute the same DAG-based plan on independent shards of data
- Optionally, another thread (`T_n+1`) takes the output of above threads as input, and performs any remaining computation. The output of this thread is sent ot the store.

Design questions:
- How is data sharded across multiple threads?

By hashing on XXX

- How is the DAG in one thread execute?

See `asap-executor` below.

- How does data move from `T_0` to `T_i` to `T_n+1`?

Any compute that is across threads is push-based. This includes partitioning of input data across different threads, and any merges to be performed on the summaries produced by each thread, before it is sent to the storage engine

# Query time engine

Config input: PhysicalASAPQueryDAG
Data input: Batch of queries
Data output: Batch of query results

Metrics of success:
- Sustained query throughput
- End-to-end processing latency of a query
- Memory usage (RSS)
- CPU usage

Design:
- Each incoming query is matched to a root in the PhysicalASAPQueryDAG
- From the thread pool, for each query, each thread is assigned to the sub-DAG rooted at that query's matched root
- Each thread executes the DAG independently

Design questions:
- How are query DAGs executed across multiple threads?
- How is the DAG in one thread execute?

# How is DAG executed in a single thread

Concern of `asap-executor` crate in ASAPPlanner.

Single producer multiple consumer.

Pull-based query engine. 