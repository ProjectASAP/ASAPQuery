# Lower a query into Pre-ASAP IR

What each frontend returns, for developers working on a frontend or on Stage 0.
Planning a whole workload is in the library guide ([Plan a workload](../../library-user-guide/plan-a-workload.md)).

| Public function | Required input | Output |
| --- | --- | --- |
| `asap_frontend_promql::lower_promql_query_workload` | PromQL `PlanningWorkload`; a bare instant selector needs its metric's nonzero `sample_interval` in `DataWorkload.sources` | All-or-nothing `Result<Vec<QueryRoot>, PromqlError>` for normalized batch and repeating entries |
| `asap_frontend_metricsql::lower_metricsql` | Query string, the `sample_interval` (`Duration`) of the metrics it reads | `Result<Rc<OperatorNode>, MetricsqlError>` |
| `asap_frontend_sql::lower_sql` | Query string, `SqlCatalog` | Async `Result<Rc<OperatorNode>, SqlError>`; default SQL dialect is DataFusionSQL |
| `asap_frontend_sql::lower_sql_dialect` | Query string, `SqlCatalog`, `SqlDialect` | Async resolved Pre-ASAP query or error |
| `asap_frontend_sql::lower_sql_workload` | SQL `PlanningWorkload`, `SqlCatalog`; the workload's `SqlDialect` (DataFusionSQL when the language is not SQL); each entry's `QueryRequirements::exact_bounds` | Async `Result<Vec<LoweredSqlQuery>, (usize, SqlError)>`, one per entry in `QueryWorkload::entries()` order: its `root` (`QueryRoot`) and its `accuracy_note` (`Option<AccuracyNote>`, `TrailingWindowBoundaryRows` when a trailing window's boundary rows are not covered by the accuracy target); the error is the first failing entry's index and its error |

Lowering resolves the supported source language into the canonical query
representation: an `asap_types::ir::OperatorNode` DAG containing only
`NonASAPOp` operators, with no timing (see the
[Pre-ASAP IR reference](pre-asap-ir.md)). It does not enumerate Post-ASAP alternatives. A frontend may
reject unsupported syntax or semantics; a declared language/dialect enum does
not imply complete support. PromQL workload lowering uses normalized
`PlanningWorkload::query_workload.entries()` order, preserving entry-to-root associations for later
workload-aware operations. For SQL mixed one-time/repeating workloads, iterate
those entries with the single-query frontend.

## Definition and example

PromQL's public signature (types are imported from their respective crates):

```text
lower_promql_query_workload(workload: &PlanningWorkload) -> Result<Vec<QueryRoot>, PromqlError>
```

A bare instant selector reads the latest sample within the sample interval
its metric declares (`DataWorkload.sources[metric].sample_interval`,
nonzero), whatever the arrival. A query with one fails with
`WorkloadError::MissingSampleInterval` when that metric declares no
interval. Explicit range selectors retain their query-specified range and
need no interval. `histogram_quantile` reads its input as classic buckets,
as the PromQL spec reads float samples, unless a metric it reads is declared
(`DataWorkload.sources[family].metric_type`) a `native_histogram` or a
`summary`, which is rejected. A declared `histogram` or `summary` family
`foo` is keyed by its family name and supplies its series: `foo_bucket`
(histogram), `foo` (summary), the sum of observations `foo_sum`, and the
counter `foo_count`. Observations may be negative, so `foo_sum` has no
default sign: a family of non-negative observations (a latency) declares
`column_signs: {"value": "non_negative"}`.
Each entry carries its
own accuracy requirement, an `AccuracyTarget` with the fields `max_error` (ε),
`failure_probability` (δ, optional), `accuracy_metric` (optional) and
`accuracy_scope` (default the whole result). Build it with:

| Builder | Meaning | Example |
| --- | --- | --- |
| `AccuracyTarget::exact()` | No approximation permitted (the `QueryRequirements` default) | Exact aggregation/unchanged-query alternatives only |
| `AccuracyTarget::max_error(e)` | Error at most ε, with no δ requirement and no metric set | `max_error(0.01)` |
| `.failure_probability(d)` | Also require the bound to hold with probability at least 1 − δ | `max_error(0.01).failure_probability(0.05)` |
| `.accuracy_metric(m)` | State ε in `AccuracyMetric` `m` (`Absolute { scale }`, `Relative` or `Rank`); unset accepts a guarantee in any metric | `.accuracy_metric(AccuracyMetric::Rank)` |
| `.accuracy_scope(s)` | Which output values one statement covers (`AccuracyScope`): `PerValue`, `WholeResult` (default) or `GroupsWithRecordShareAtLeast(share)`, every group holding at least `share` (a fraction) of the records | `.accuracy_scope(AccuracyScope::GroupsWithRecordShareAtLeast(0.05))` |

In JSON the target is a plain struct, for example
`{"max_error": 0.01, "failure_probability": 0.001, "accuracy_metric": "rank"}`;
a record-share scope is `"accuracy_scope": {"groups_with_record_share_at_least": 0.05}`.

Epsilon does not mean the same error quantity for every statistic. Inspect the
candidate's guarantee and its error metric; a target is a requirement, not proof
that a supported candidate exists.

This example is `crates/core/planner/asap-devtools/examples/lower_a_query.rs`; CI runs it with
`cargo run -p asap-devtools --example lower_a_query`.

<!-- include: crates/core/planner/asap-devtools/examples/lower_a_query.rs -->
```rust
//! Lowers one PromQL query into the Pre-ASAP IR with the PromQL frontend and
//! prints the DAG. The developer guide
//! (`docs/developer-guide/planner/lower-a-query.md`) quotes this file, and CI
//! runs it:
//!
//! `cargo run -p asap-devtools --example lower_a_query`

use asap_frontend_promql::lower_promql_query_workload;
use asap_types::accuracy::AccuracyTarget;
use asap_types::workload::{
    BatchEntry, DataWorkload, DurationMs, PlanningWorkload, Query, QueryLanguage,
    QueryRequirements, QueryWorkload,
};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let workload = PlanningWorkload {
        query_workload: QueryWorkload {
            language: QueryLanguage::PromQL,
            query_batch: Some(vec![BatchEntry {
                query: Query("sum(latency)".into()),
                requirements: QueryRequirements {
                    accuracy: AccuracyTarget::exact(),
                    ..Default::default()
                },
                predictability: Default::default(),
                invocations: 1,
                execute_at: None,
                range_evaluation: None,
            }]),
            repeating_queries: None,
            group_latency_bounds: Vec::new(),
            free_variables: Vec::new(),
        },
        // `latency` is sampled every second.
        data_workload: Some(DataWorkload::sampled_every(
            ["latency".to_string()],
            DurationMs(1_000),
        )),
    };
    let pre_asap = lower_promql_query_workload(&workload)?;
    println!("{pre_asap:#?}");
    Ok(())
}
```
<!-- end include -->

For SQL, the corresponding signatures are:

```text
async lower_sql(query: &str, catalog: &SqlCatalog)
    -> Result<Rc<OperatorNode>, SqlError>
async lower_sql_dialect(query: &str, catalog: &SqlCatalog,
    dialect: SqlDialect) -> Result<Rc<OperatorNode>, SqlError>
```

| `SqlDialect` value | Current behavior |
| --- | --- |
| `DataFusionSQL` | Default of `lower_sql`; uses DataFusion's supported SQL |
| `ClickhouseSQL` | Supported ClickHouse subset; not all ClickHouse functions |
| `ElasticSQL` | Returns `UnsupportedDialect` |

The catalog is required and describes your tables. For a complete schema-building
example, see `lineitem_catalog` in [the planner's end-to-end tests](https://github.com/ProjectASAP/AsapDB/blob/main/crates/core/planner/asap-planner/tests/e2e_plan.rs).
