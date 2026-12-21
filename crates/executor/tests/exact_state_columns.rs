//! Exact accumulators built by the columnar `SummaryAgg` are numeric
//! records; merging and evaluating them gives what the same states give as
//! kernel objects (states read back from rows).
use asap_executor::operators::{Operator, SummaryEvaluation};
use asap_executor::plan::PhysicalDAG;
use asap_executor::planner::ir::schema::{DataType, Field, FieldDataType, Schema};
use asap_executor::planner::summary_type::{CounterReadout, ExactKind, ExactParams};
use asap_executor::runtime::{Limits, RunContext, Scope};
use asap_executor::summary_kernels::exact::ExactEvaluation;
use asap_executor::values::{Batch, SchemaRef, Value};
use futures::{executor::block_on, StreamExt};
use planner_types::stages::Lifetime;
use std::sync::Arc;

fn field(name: &str, dtype: DataType) -> Field {
    Field {
        name: name.into(),
        dtype: FieldDataType::Plain(dtype),
        nullable: false,
    }
}

fn input() -> SchemaRef {
    Arc::new(Schema {
        fields: vec![
            field("series", DataType::Utf8),
            field("ts", DataType::Timestamp),
            field("value", DataType::Float64),
        ],
        time_index: Some(1),
        unique_keys: vec![],
        closed: false,
    })
}

/// Samples of 3 series in `(start, start + 1000]`, counters with a reset.
fn tumbling_window_input(start: i64) -> Batch {
    let rows = (1..=40)
        .map(|i| {
            let series = i % 3;
            let value = if i == 20 {
                1.0
            } else {
                (start / 10 + i * 3) as f64
            };
            vec![
                Value::Utf8(format!("s{series}").into()),
                Value::Timestamp(start + i * 25),
                Value::Float64(value),
            ]
        })
        .collect();
    Batch::try_new(input(), rows).unwrap()
}

fn context() -> RunContext {
    RunContext::new(
        Scope::Query {
            evaluation_time_ms: 2_000,
        },
        Limits::default(),
    )
    .unwrap()
}

/// Run `operator` over in-memory `inputs` (one source each); its batches.
fn run(operator: Operator, inputs: Vec<Batch>) -> Vec<Batch> {
    let mut dag = PhysicalDAG::default();
    let schema = inputs[0].schema().clone();
    dag.add(
        0,
        vec![],
        Operator::source(schema, inputs).unwrap(),
        Lifetime::None,
    )
    .unwrap();
    dag.add(1, vec![0], operator, Lifetime::None).unwrap();
    block_on(async {
        let mut output = dag.execute(&[1], context()).unwrap().remove(0);
        let mut batches = Vec::new();
        while let Some(batch) = output.next().await {
            batches.push((*batch.unwrap()).clone());
        }
        batches
    })
}

// For each exact family: two tumbling windows built as numeric records, merged and
// evaluated, equal the same tumbling windows read back as kernel objects (all objects,
// or one of each), row for row.
#[test]
fn exact_records_merge_and_evaluate_as_kernel_objects_do() {
    for (kind, params, counter_readout) in [
        (ExactKind::Sum, ExactParams::Sum, None),
        (ExactKind::Count, ExactParams::Count, None),
        (ExactKind::Min, ExactParams::Min, None),
        (ExactKind::Max, ExactParams::Max, None),
        (
            ExactKind::Counter,
            ExactParams::Counter,
            Some(CounterReadout::Increase),
        ),
        (
            ExactKind::Counter,
            ExactParams::Counter,
            Some(CounterReadout::Rate),
        ),
    ] {
        let family = FieldDataType::ExactAggregate(kind, params);
        let build = || {
            Operator::per_group_summary_build(input(), family.clone(), None, 2, Some(1), vec![0])
                .unwrap()
        };
        let tumbling_windows =
            [0, 1_000].map(|start| run(build(), vec![tumbling_window_input(start)]).remove(0));
        let as_objects = |tumbling_window: &Batch| {
            Batch::try_new(
                tumbling_window.schema().clone(),
                tumbling_window.to_rows().to_vec(),
            )
            .unwrap()
        };
        let state_schema = tumbling_windows[0].schema().clone();
        let answer = |inputs: Vec<Batch>| {
            let merged = run(
                Operator::summary_merge(state_schema.clone(), 1, vec![0]).unwrap(),
                inputs,
            );
            let evaluation = Operator::evaluation(
                merged[0].schema().clone(),
                1,
                SummaryEvaluation::Exact(ExactEvaluation {
                    statistic: kind,
                    counter_readout,
                    lookback_ms: None,
                    offset_ms: 0,
                    anchored_at_ms: None,
                }),
            )
            .unwrap();
            let rows = run(evaluation, merged)[0].to_rows().to_vec();
            assert_eq!(rows.len(), 3, "{kind:?}: one row per series");
            format!("{rows:?}")
        };
        // Newest tumbling window first: counters must merge in time order regardless.
        let records = answer(vec![
            tumbling_windows[1].clone(),
            tumbling_windows[0].clone(),
        ]);
        let objects = answer(vec![
            as_objects(&tumbling_windows[1]),
            as_objects(&tumbling_windows[0]),
        ]);
        let mixed = answer(vec![
            tumbling_windows[1].clone(),
            as_objects(&tumbling_windows[0]),
        ]);
        assert_eq!(records, objects, "{kind:?}");
        assert_eq!(records, mixed, "{kind:?}");
    }
}

/// An exact SUM, MIN or MAX state takes an Int64 value column (SQL's integer
/// columns), each value as its exact Float64: per series 1+4, 2+5, 3+6.
#[test]
fn exact_states_take_int64_values() {
    let schema: SchemaRef = Arc::new(Schema {
        fields: vec![
            field("series", DataType::Utf8),
            field("value", DataType::Int64),
        ],
        time_index: None,
        unique_keys: vec![],
        closed: false,
    });
    let rows = (1..=6)
        .map(|i: i64| vec![Value::Utf8(format!("s{}", i % 3).into()), Value::Int64(i)])
        .collect();
    let batch = Batch::try_new(schema.clone(), rows).unwrap();
    for (kind, params, expected) in [
        (ExactKind::Sum, ExactParams::Sum, [9.0, 5.0, 7.0]),
        (ExactKind::Min, ExactParams::Min, [3.0, 1.0, 2.0]),
        (ExactKind::Max, ExactParams::Max, [6.0, 4.0, 5.0]),
    ] {
        let family = FieldDataType::ExactAggregate(kind, params);
        let build =
            Operator::per_group_summary_build(schema.clone(), family, None, 1, None, vec![0])
                .unwrap_or_else(|e| panic!("{kind:?} over Int64: {e}"));
        let states = run(build, vec![batch.clone()]);
        let evaluation = Operator::evaluation(
            states[0].schema().clone(),
            1,
            SummaryEvaluation::Exact(ExactEvaluation {
                statistic: kind,
                counter_readout: None,
                lookback_ms: None,
                offset_ms: 0,
                anchored_at_ms: None,
            }),
        )
        .unwrap();
        let mut values: Vec<(String, f64)> = run(evaluation, states)
            .iter()
            .flat_map(|b| b.to_rows())
            .map(|row| match (&row[0], &row[1]) {
                (Value::Utf8(s), Value::Float64(v)) => (s.to_string(), *v),
                other => panic!("{other:?}"),
            })
            .collect();
        values.sort_by(|a, b| a.0.cmp(&b.0));
        let values: Vec<f64> = values.into_iter().map(|(_, v)| v).collect();
        assert_eq!(values, expected, "{kind:?}");
    }
}
