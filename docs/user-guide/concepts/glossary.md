# Glossary

The terms used in these docs, from the planner and the data plane.

**User-facing** terms appear in the user guide. **Internal** terms appear
in the library user guide only as API names, and otherwise in the
developer guide; you do not need them to run AsapDB.

| Term | Audience | Meaning |
|---|---|---|
| Accuracy target | user-facing | How wrong a query's answer may be: an error bound `max_error`, a failure probability, and optionally the error metric and which values it covers ([Accuracy targets](accuracy-targets.md)). |
| Allowed lateness | user-facing | How long after a later sample passes a window's end the window stays open for late samples (`ingest.allowed_lateness_ms`). |
| Candidate | internal | One possible algorithm for a sub-computation (a memo group); the planner selects one per group in Stage 3. |
| Collector | user-facing | The ASAP collector, which can build some of the plan's views before ingest and send their states over OTLP. |
| Collector-views file | user-facing | The views a collector builds for a plan, written by `asapdb plan --collector-views` and loaded by the collector and `asapdb serve --collector-views`. |
| Cost | user-facing | The planner's prediction of what a plan uses per second under a cost model, not a measured time or a bill ([Cost](cost.md)). |
| Deployment capabilities | user-facing | What the deployment can run and keep, which the planner plans for ([format](../../api-reference/formats/deployment-capabilities.md)). |
| Drop-in | user-facing | AsapDB in front of the existing database: it answers the workload and forwards every other query ([Two ways to run](../two-ways-to-run.md)). |
| Event-time barrier | user-facing | The statement that every sample up to a time has been written; it closes the windows up to that time at once ([Load data](../load-data.md#closing-windows-now)). |
| Existing database | user-facing | The database AsapDB runs in front of in drop-in mode, named by the `existing_database` setting (Prometheus, VictoriaMetrics or ClickHouse). It keeps all raw samples and answers the queries the plan does not ([Two ways to run](../two-ways-to-run.md)). |
| Final query answer | user-facing | What a query returns at one evaluation time. With `query.result_cache`, the server keeps it for later requests at that time. |
| Forwarded query | user-facing | A query the plan does not answer, sent on to the existing database; its response carries `x-asap-execution: forwarded`. |
| Ingest shard | internal | One of the ingest engine's threads; each owns a share of the series and precomputes their views as samples arrive. |
| Materialized view | user-facing | A node of the physical DAG whose output is materialized across evaluations (lifetime `AcrossEvaluations`, at ingestion time or at query time), with how long it is materialized (`retention_ms` on the node). A node materialized for `OneEvaluation` is not a view: its output is discarded after one evaluation. *Internal:* code `MaterializedView`, `PhysicalASAPDAG::materialized_views`. |
| Memo | internal | The memo groups (the distinct logical sub-expressions of the workload), each query's root over them, and each group's candidate implementations. Stage 0 builds it without candidates (the frontends' roots hash-consed), Stage 1 adds the candidates and Stage 2 implements them. Code: `Memo`, `MemoGroup`, `CandidateForMemoGroup` (`asap_memo`). |
| Pass 1, Pass 2 | internal | The two passes of Stage 1: Pass 1 offers each computation's candidates; Pass 2 adds candidates that reuse other groups' results (sharing, roll-up, tumbling-window chains) ([Planner architecture](../../developer-guide/architecture/planner.md)). |
| Physical plan | internal | The `PhysicalASAPDAG` the planner outputs after selection. |
| Plan | user-facing | Which summaries and exact aggregates to keep for each window, how long to keep each one, which raw samples to keep, and how each query is answered from them ([Plan and summaries](plan-and-summaries.md)). |
| Plan file | user-facing | A plan as JSON, written by `asapdb plan --out` and installed by `asapdb serve --plan` ([format](../../api-reference/formats/plan-file.md)). *Internal:* type `InstallablePlan`. |
| Post-ASAP IR | internal | A logical plan representation that can contain ASAP primitives, alongside relational and time-series operations. |
| Pre-ASAP IR | internal | The common, exact representation of query intent. It contains no ASAP primitive or summary choice. |
| Precompute backlog | user-facing | The windows that have closed and wait to be refreshed; `asapdb status` shows their number. |
| Query intent | internal | The semantics of what a query requests, independent of the source language. Different query strings can express the same intent. |
| Query language | user-facing | A source syntax such as SQL, PromQL, or MetricsQL. |
| Query-time result | user-facing | A result computed while a query runs, not at ingestion. Queries that read the same one at the same time share it. |
| Query workload | user-facing | A set of queries considered together. It can describe a batch of queries or queries that recur while data arrives. |
| Raw data sample | user-facing | One timestamped value of a time series as it arrives, such as one Prometheus Remote Write sample. Raw data samples are the rows a time-series scan reads. *Internal:* code names them with `raw_data_sample`, e.g. `RawDataSample`. |
| Refresh a window | user-facing | Compute the views of a window once it has closed. Only refreshed windows answer queries. |
| Refresh group | internal | The views refreshed at ingestion that one ingestion run per window refreshes together (`ingestion_refresh_groups`). |
| Sketch | user-facing | An approximate summary of fixed size with a known error, such as KLL, DDSketch, Count-Min or HyperLogLog. |
| Source facts | user-facing | What the workload says about each metric or table: series count, sample interval, metric type, signs, distinct values per label. The planner uses them as written. |
| Stage 0–3 | internal | The planner's stages: frontends and memo (0), logical candidates (1), physical candidates (2), plan selection (3) ([Planner architecture](../../developer-guide/architecture/planner.md)). |
| Standalone | user-facing | AsapDB as your only database: queries the plan does not cover are refused ([Two ways to run](../two-ways-to-run.md)). |
| Summary | user-facing | Maintained state, exact or approximate, that can answer some query intent more efficiently than raw data. A sketch is one kind of approximate summary. |
| Summary family | internal | A summary state's kind without its parameters: a sketch algorithm (KLL) or an exact accumulator kind (`Sum`). Code: `SummaryFamily` (`asap_types::summary_type`), which deployment exclusions match on. Not `StateFamily` (`asap_cost`), which keeps the sketch's parameters (KLL with k = 200) to pick a node's measured cost entry. |
| Summary sample | internal | The subset of input rows a sampling summary family, such as a reservoir, keeps as its state. Code names it `SummarySample` / `summary_sample`, e.g. `FieldDataType::SummarySample(SamplingKind, SamplingParams)`. A summary sample is not a raw data sample, and the rows it is drawn from need not be raw data samples. |
| Watermark | user-facing | The event time up to which windows are closed; `asapdb status` shows it. |
| Window | user-facing | The time range `(T - w, T]` that a query or a view covers. It closes when the allowed lateness has passed after its end. |
| Window cache | user-facing | The windows of the views kept decoded in memory (`storage.view_cache_max_bytes`); the others are read from the view files. |
| Workload | user-facing | The queries you tell AsapDB about up front, each fully written out, with how often each is asked, how accurate each answer must be, and what is known about the data. Planned once into a plan file ([Workload](workload.md)). |
| Workload file | user-facing | The JSON file holding a workload ([format](../../api-reference/formats/workload-file.md)). *Internal:* type `PlanningWorkload`. |
