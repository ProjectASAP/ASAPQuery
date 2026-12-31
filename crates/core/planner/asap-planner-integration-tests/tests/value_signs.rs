//! A memo group's `column_signs` against real answers: a column signed
//! `NonNegative` or `NonPositive` holds, in every row the executor computes
//! for the group, only values with that sign bit (`ValueSign`). Every node
//! of every query below is checked, each as the root of its own memo, so
//! an operator's rule is checked over its inputs' derived signs.
//!
//! The data keeps every declared sign and holds the values that break a
//! wrong rule: a non-positive source holds `-0.0` and values in (-1, 0), an
//! integer column holds 0, and one evaluation reads a window of zeros only.

use std::collections::BTreeMap;
use std::rc::Rc;

use asap_executor::physical_planner::{compile, promql_rows};
use asap_executor::runtime::Scope;
use asap_executor::values::{SchemaRef, Value};
use asap_memo::Memo;
use asap_planner_cli::planning_stages::{lower_promql_roots, lower_sql_roots, sql_catalog};
use asap_types::ir::operator::Source;
use asap_types::ir::{OperatorNode, QueryRoot};
use asap_types::plan::ValueSign;
use asap_types::test_support::forwarders::physical_asap_dag_at_query_time_with_node_ids;
use asap_types::workload::PlanningWorkload;
use serde_json::json;

use crate::physical_common::{execute, labels, raw_data_store};

/// Evaluation times: the last minute holds values of every size, then only
/// zeros of the declared sign.
const EVALUATION_TIMES_MS: [i64; 2] = [60_000, 120_000];

/// The PromQL sources: `pos` declared non-negative, `neg` non-positive,
/// `mixed` of no declared sign and `requests_total` a counter.
const PROMQL_QUERIES: &[&str] = &[
    // Sums and averages, per series and across them.
    "sum_over_time(pos[1m])",
    "sum_over_time(neg[1m])",
    "avg_over_time(neg[1m])",
    "sum by (job) (neg)",
    "avg by (job) (neg)",
    "-sum_over_time(neg[1m])",
    "sum(neg) / count(neg)",
    // Every other aggregate that keeps its input's sign.
    "min by (job) (max_over_time(neg[1m]))",
    "quantile by (job) (0.5, last_over_time(neg[1m]))",
    "quantile_over_time(0.9, pos[1m])",
    "topk by (job) (1, neg)",
    // Aggregates with a sign of their own.
    "count_over_time(neg[1m])",
    "stddev_over_time(mixed[1m])",
    "stdvar by (job) (neg)",
    "sum by (job) (rate(requests_total[1m]))",
    "increase(requests_total[1m])",
    "irate(requests_total[1m])",
    "changes(neg[1m]) + resets(neg[1m])",
    // Arithmetic, comparisons and set operators.
    "neg * pos",
    "neg / neg",
    "neg + neg",
    "pos - neg",
    "abs(neg)",
    "neg > bool -1",
    "neg == bool neg",
    "neg > -1",
    "pos or neg",
    "neg and pos",
    "neg offset 30s",
    "vector(-0)",
];

/// The SQL queries, over the table `flows`: `bytes` an integer declared
/// non-negative, `loss` a float declared non-positive.
const SQL_QUERIES: &[&str] = &[
    "SELECT src, SUM(loss) AS v FROM flows GROUP BY src",
    "SELECT src, AVG(loss) AS v FROM flows GROUP BY src",
    // An integer has no negative zero.
    "SELECT -bytes AS v FROM flows",
    "SELECT bytes * -1 AS v FROM flows",
    "SELECT bytes / -2 AS v FROM flows",
    "SELECT CAST(-bytes AS DOUBLE) AS v FROM flows",
    "SELECT -bytes * loss AS v FROM flows",
    "SELECT CAST(bytes AS DOUBLE) * loss AS v FROM flows",
    // A cast to an integer truncates (-1, 0) to 0.
    "SELECT CAST(loss AS BIGINT) AS v FROM flows",
    "SELECT src, MAX(CAST(loss AS BIGINT)) AS v FROM flows GROUP BY src",
    "SELECT src, COUNT(DISTINCT bytes) AS v FROM flows GROUP BY src",
];

/// The value of series `series` of `source` at `second`, of the source's
/// declared sign: zeros only from second 61 on.
fn value(source: &str, series: usize, second: i64) -> f64 {
    let sizes = [0.0, 0.25, 5e-324, 3.0, 0.75, 7.5];
    let size = match second {
        ..=60 => sizes[(second as usize + series) % sizes.len()],
        _ => 0.0,
    };
    match source {
        "neg" | "loss" => -size,
        "mixed" if second % 2 == 0 => -size,
        "requests_total" => (second.min(60) + series as i64) as f64,
        _ => size,
    }
}

/// The rows of `source` in `schema`, one per series and second.
fn rows(source: &Source, schema: &SchemaRef) -> Vec<Vec<Value>> {
    let series_and_seconds =
        (0..4_usize).flat_map(|series| (1..=120_i64).map(move |second| (series, second)));
    match source {
        Source::TimeSeries { metric } => series_and_seconds
            .map(|(series, second)| {
                let job = ["a", "b"][series % 2];
                let instance = series.to_string();
                let labels = labels(&[("__name__", metric), ("job", job), ("instance", &instance)]);
                promql_rows::series_row(
                    schema,
                    &labels,
                    second * 1_000,
                    value(metric, series, second),
                )
                .unwrap()
            })
            .collect(),
        Source::Table { .. } => series_and_seconds
            .map(|(series, second)| {
                schema
                    .fields
                    .iter()
                    .map(|field| match field.name.as_str() {
                        "ts" => Value::Timestamp(second * 1_000),
                        "src" => Value::Utf8(series.to_string().into()),
                        "bytes" => Value::Int64(value("bytes", series, second) as i64),
                        name => Value::Float64(value(name, series, second)),
                    })
                    .collect()
            })
            .collect(),
    }
}

/// `query` as the one query of a workload over the declared sources.
fn workload(language: serde_json::Value, query: &str) -> PlanningWorkload {
    let gauge =
        |signs| json!({"metric_type": "gauge", "sample_interval": 1000, "column_signs": signs});
    serde_json::from_value(json!({
        "query_workload": {"language": language, "repeating_queries": [{
            "query": query,
            "demand": {"fixed_interval_at": {"interval": 60000, "evaluation_phase": 0}},
            "requirements": {},
            "predictability": {"predictable": {"known_at": null}},
        }]},
        "data_workload": {"arrival": {"ingesting": {"rows_per_second": 4.0}}, "sources": {
            "pos": gauge(json!({"value": "non_negative"})),
            "neg": gauge(json!({"value": "non_positive"})),
            "mixed": gauge(json!({})),
            "requests_total": {"metric_type": "counter", "sample_interval": 1000},
            "flows": {"column_signs": {"bytes": "non_negative", "loss": "non_positive"}},
        }},
    }))
    .unwrap()
}

/// The columns of `root`'s nodes whose derived sign an executed value
/// breaks: one line per node and column, with the first such value.
fn wrong_signs(query: &str, workload: &PlanningWorkload, root: &QueryRoot) -> Vec<String> {
    let (dag, nodes) =
        physical_asap_dag_at_query_time_with_node_ids(std::slice::from_ref(root)).unwrap();
    let data = workload.data_workload.as_ref().unwrap();
    let mut wrong = BTreeMap::new();
    for node in &dag.nodes {
        let operator: &Rc<OperatorNode> = &nodes[node.id];
        let memo = Memo::from_queries(&[QueryRoot::Operator(operator.clone())], &[None], data, &[])
            .unwrap();
        let QueryRoot::Operator(group) = memo.queries()[0].root else {
            unreachable!("an operator root")
        };
        let signs = &memo.groups()[group.0 as usize]
            .group_properties
            .column_signs;
        let plan = compile(&dag, &[], &[node.id as u64])
            .unwrap_or_else(|error| panic!("{query}: {error}"));
        for evaluation_time_ms in EVALUATION_TIMES_MS {
            let store = raw_data_store(&dag, rows);
            for batch in execute(&plan, store, Scope::Query { evaluation_time_ms }).remove(0) {
                for row in batch.to_rows() {
                    for (column, cell) in row.iter().enumerate() {
                        let value = match cell {
                            Value::Float64(value) if !value.is_nan() => *value,
                            Value::Int64(value) => *value as f64,
                            _ => continue,
                        };
                        let holds = match signs[column] {
                            ValueSign::NonNegative => value.is_sign_positive(),
                            ValueSign::NonPositive => value.is_sign_negative(),
                            ValueSign::Unknown => true,
                        };
                        if !holds {
                            wrong.entry((node.id, column)).or_insert_with(|| {
                                format!(
                                    "{query}: {} column {} is {:?} but holds {value:?}",
                                    operator.operator.kind_name(),
                                    node.output_schema.fields[column].name,
                                    signs[column],
                                )
                            });
                        }
                    }
                }
            }
        }
    }
    wrong.into_values().collect()
}

/// Every known sign of every node holds in the executor's answers. E.g.
/// `sum_over_time(neg[1m])` over a window of `-0.0` answers `+0.0`, as
/// Prometheus does, so its sign may not be `NonPositive`.
#[test]
fn derived_signs_hold_in_executed_answers() {
    let mut wrong = Vec::new();
    for query in PROMQL_QUERIES {
        let workload = workload(json!("promql"), query);
        for root in lower_promql_roots(&workload).unwrap() {
            wrong.extend(wrong_signs(query, &workload, &root));
        }
    }
    let table = json!({"name": "flows", "time_index": 0, "columns": [
        {"name": "ts", "type": "timestamp"}, {"name": "src", "type": "utf8"},
        {"name": "bytes", "type": "int64"}, {"name": "loss", "type": "float64"},
    ]});
    let (catalog, _) = sql_catalog(&[table.to_string()]).unwrap();
    for query in SQL_QUERIES {
        let workload = workload(json!({"sql": "datafusion_sql"}), query);
        for root in lower_sql_roots(&workload, &catalog).unwrap() {
            wrong.extend(wrong_signs(query, &workload, &root));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}
