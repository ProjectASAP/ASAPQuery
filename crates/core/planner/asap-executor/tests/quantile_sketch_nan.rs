//! A NaN value in a quantile sketch ranks where the query's language ranks
//! it: below every number for PromQL (`quantile`, `quantile_over_time`),
//! above every number for SQL (`percentile_cont`).

use crate::common::run_over_sources;
use asap_executor::operators::Operator;
use asap_executor::planner::ir::schema::{DataType, Field, FieldDataType, Schema};
use asap_executor::planner::summary_type::{SketchAlgorithm, SketchParams, SketchStatistic};
use asap_executor::values::Value;
use std::sync::Arc;

/// The quantiles at `qs` of one KLL built over 1, 2 and NaN by a per-group
/// build whose NaN ranks last (SQL) or not (PromQL).
fn kll_quantiles(nan_ranked_last: bool, qs: &[f64]) -> Vec<f64> {
    let schema = Arc::new(Schema {
        fields: vec![Field {
            name: "value".into(),
            dtype: FieldDataType::Plain(DataType::Float64),
            nullable: false,
        }],
        time_index: None,
        unique_keys: vec![],
        closed: false,
    });
    let build = Operator::per_group_summary_build(
        schema.clone(),
        FieldDataType::Sketch(SketchAlgorithm::KLL),
        Some(SketchParams::Kll { k: 200 }),
        0,
        None,
        vec![],
    )
    .unwrap()
    .with_nan_ranked_last(nan_ranked_last);
    let rows = [1.0, f64::NAN, 2.0]
        .into_iter()
        .map(|value| vec![Value::Float64(value)])
        .collect();
    let built = run_over_sources(vec![(schema, rows)], build).unwrap();
    let [row] = built.as_slice() else {
        panic!("one global state: {built:?}")
    };
    let Value::Summary { state, .. } = &row[0] else {
        panic!("a state: {row:?}")
    };
    qs.iter()
        .map(|&q| state.estimate(&SketchStatistic::Quantile { q }).unwrap())
        .collect()
}

// Over 1, 2, NaN: PromQL sorts NaN, 1, 2 (rank 0 is NaN, rank 1 is 2);
// SQL sorts 1, 2, NaN (rank 0 is 1, rank 1 is NaN), as the exact
// `quantile` and `percentile_cont` do. A NaN reads back as `f64::NAN`,
// whatever sign ranked it.
#[test]
fn a_kll_ranks_nan_first_for_promql_and_last_for_sql() {
    let promql = kll_quantiles(false, &[0.0, 1.0]);
    assert!(
        promql[0].is_nan() && promql[0].is_sign_positive(),
        "{promql:?}"
    );
    assert_eq!(promql[1], 2.0);
    let sql = kll_quantiles(true, &[0.0, 1.0]);
    assert_eq!(sql[0], 1.0);
    assert!(sql[1].is_nan() && sql[1].is_sign_positive(), "{sql:?}");
}
