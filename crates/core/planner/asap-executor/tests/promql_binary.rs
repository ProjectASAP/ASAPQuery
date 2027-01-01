//! Binary computation must be fully compiled before deployment binds values.
use asap_executor::sources::InMemoryDataStore;
use asap_executor::{
    operators::Operator,
    physical_planner::{compile_node, CompiledPhysicalDAG},
    runtime::{Limits, RunContext, Scope},
    values::{SchemaRef, Value},
    Batch,
};
use futures::{executor::block_on, StreamExt};
use planner_types::ir::operator::BinaryOpKind;
use planner_types::ir::properties::ExecutionDataState;
use planner_types::ir::scalar::ArithmeticOpKind;
use planner_types::ir::schema::{DataType, Field, FieldDataType};
use planner_types::ir::ASAPOp;
use planner_types::ir::BinaryOperator;
use planner_types::ir::Slot;
use planner_types::plan::physical_asap_dag::{
    EdgeRole, GroupingEdgeCompatibility, PhysicalASAPDAG, PhysicalASAPDAGEdge, PhysicalASAPDAGNode,
    PhysicalASAPOperatorPayload, WindowEdgeCompatibility,
};
use std::{collections::BTreeMap, sync::Arc, time::Duration};

fn schema() -> SchemaRef {
    Arc::new(planner_types::ir::schema::Schema {
        unique_keys: vec![],
        closed: false,
        fields: vec![
            Field {
                name: "labels".into(),
                dtype: FieldDataType::Plain(DataType::Map {
                    key: Box::new(DataType::Utf8),
                    value: Box::new(DataType::Utf8),
                    value_nullable: false,
                }),
                nullable: false,
            },
            Field {
                name: "value".into(),
                dtype: FieldDataType::Plain(DataType::Float64),
                nullable: false,
            },
        ],
        time_index: None,
    })
}
fn row(name: &str, job: &str, value: f64) -> Vec<Value> {
    vec![
        Value::Map(
            vec![
                (Value::Utf8("__name__".into()), Value::Utf8(name.into())),
                (Value::Utf8("job".into()), Value::Utf8(job.into())),
            ]
            .into(),
        ),
        Value::Float64(value),
    ]
}
/// Checked division of two label-map vectors.
fn program() -> Operator {
    program_for(BinaryOperator {
        kind: BinaryOpKind::Arithmetic(ArithmeticOpKind::Div),
        vector_match: None,
        checked_relative_division: true,
        checked_finite_division: false,
    })
}
fn program_for(operator: BinaryOperator) -> Operator {
    program_for_bool(operator, false)
}
/// The operator the Planner's `BinaryOp` node over two label-map vectors
/// compiles to.
fn program_for_bool(operator: BinaryOperator, return_bool: bool) -> Operator {
    let schema = schema();
    let node = PhysicalASAPDAGNode {
        id: 2,
        payload: PhysicalASAPOperatorPayload::NonASAP(planner_types::ir::NonASAPOp::BinaryOp {
            operator,
            return_bool,
            lhs: 0,
            rhs: 1,
        }),
        output_state: ExecutionDataState::QUERY_ROWS,
        lifetime: Default::default(),
        parameters: None,
        output_schema: (*schema).clone(),
        retention_ms: None,
        selected_physical_candidate: None,
        view_coverage: None,
    };
    compile_node(&node, &[schema.clone(), schema], false).unwrap()
}
/// `binary` (node 2) over the sources `left` (node 0) and `right` (node 1),
/// bound to a store with no data: the sources hold their rows.
fn over_sources(binary: Operator, left: Batch, right: Batch) -> Arc<CompiledPhysicalDAG> {
    let source = |batch: Batch| Operator::source(batch.schema().clone(), vec![batch]).unwrap();
    Arc::new(
        CompiledPhysicalDAG::from_operators(
            BTreeMap::from([
                (0, (vec![], source(left))),
                (1, (vec![], source(right))),
                (2, (vec![0, 1], binary)),
            ]),
            vec![2],
        )
        .unwrap(),
    )
}
fn evaluate(
    left: Vec<Vec<Value>>,
    right: Vec<Vec<Value>>,
) -> Result<Vec<Vec<Value>>, asap_executor::Error> {
    evaluate_with(program(), left, right)
}
fn evaluate_with(
    binary: Operator,
    left: Vec<Vec<Value>>,
    right: Vec<Vec<Value>>,
) -> Result<Vec<Vec<Value>>, asap_executor::Error> {
    let physical_dag = over_sources(
        binary,
        Batch::try_new(schema(), left).unwrap(),
        Batch::try_new(schema(), right).unwrap(),
    );
    let bound = physical_dag.instantiate(Arc::new(InMemoryDataStore::default()))?;
    let ctx = RunContext::new(
        Scope::Query {
            evaluation_time_ms: 1,
        },
        Limits::default(),
    )?;
    block_on(async {
        let mut stream = bound.execute(&[2], ctx)?.remove(0);
        let mut rows = Vec::new();
        while let Some(batch) = stream.next().await {
            rows.extend(batch?.to_rows().iter().cloned());
        }
        Ok(rows)
    })
}

#[test]
fn compiled_binary_matches_series_and_preserves_checked_division() {
    let rows = evaluate(
        vec![row("left", "api", 6.), row("left", "unmatched", 8.)],
        vec![row("right", "api", 2.)],
    )
    .unwrap();
    assert_eq!(
        serde_json::to_value(&rows).unwrap(),
        serde_json::to_value(vec![vec![
            Value::Map(vec![(Value::Utf8("job".into()), Value::Utf8("api".into()))].into()),
            Value::Float64(3.)
        ]])
        .unwrap()
    );
    assert!(evaluate(vec![row("a", "api", 1.)], vec![row("b", "api", 0.)]).is_err());
}

// A mean read as a sum vector over a count vector
// (`checked_finite_division`) answers NaN for a series whose sum is NaN, as
// PromQL's `avg_over_time` over a NaN sample does, and keeps the other
// series' means.
#[test]
fn checked_finite_division_answers_nan_for_a_nan_sum() {
    let mean = program_for(BinaryOperator {
        kind: BinaryOpKind::Arithmetic(ArithmeticOpKind::Div),
        vector_match: None,
        checked_relative_division: false,
        checked_finite_division: true,
    });
    let rows = evaluate_with(
        mean,
        vec![row("sum", "api", 570.), row("sum", "worker", f64::NAN)],
        vec![row("count", "api", 6.), row("count", "worker", 6.)],
    )
    .unwrap();
    let mut means: Vec<(String, f64)> = rows
        .iter()
        .map(|row| {
            let Value::Float64(value) = row[1] else {
                panic!("a Float64 mean: {row:?}")
            };
            (format!("{:?}", row[0]), value)
        })
        .collect();
    means.sort_by(|a, b| a.0.cmp(&b.0));
    assert_eq!(means.len(), 2);
    assert_eq!(means[0].1, 95.);
    assert!(means[1].1.is_nan(), "{means:?}");
}

#[test]
fn duplicate_matching_identity_is_rejected() {
    assert!(evaluate(
        vec![row("a", "api", 1.)],
        vec![row("b", "api", 2.), row("c", "api", 3.)]
    )
    .is_err());
}

// Scalar broadcasting and comparison filtering keep the vector operand's value.
#[test]
fn scalar_broadcast_and_bool_comparison_are_distinct() {
    use planner_types::ir::scalar::CompareOpKind;
    for return_bool in [false, true] {
        let scalar = crate::common::promql_scalar_schema();
        let vector = crate::common::promql_vector_schema();
        // `2 < v` (a scalar left of a vector), as PromQL lowers it.
        let binary = Operator::vector_binary(
            scalar.clone(),
            vector.clone(),
            asap_executor::expressions::binary::BinaryOperator::from_logical(
                &BinaryOperator {
                    kind: BinaryOpKind::Compare(CompareOpKind::Lt),
                    vector_match: None,
                    checked_relative_division: false,
                    checked_finite_division: false,
                },
                return_bool,
            ),
            return_bool,
        )
        .unwrap();
        let physical_dag = over_sources(
            binary,
            Batch::try_new(scalar, vec![vec![Value::Float64(2.)]]).unwrap(),
            Batch::try_new(
                vector,
                vec![row("requests", "api", 4.), row("requests", "worker", 1.)],
            )
            .unwrap(),
        );
        let bound = physical_dag
            .instantiate(Arc::new(InMemoryDataStore::default()))
            .unwrap();
        let context = RunContext::new(
            Scope::Query {
                evaluation_time_ms: 1,
            },
            Limits::default(),
        )
        .unwrap();
        let result = block_on(async {
            bound
                .execute(&[2], context)
                .unwrap()
                .remove(0)
                .next()
                .await
                .unwrap()
                .unwrap()
        });
        assert_eq!(result.to_rows().len(), if return_bool { 2 } else { 1 });
        assert!(
            matches!(result.to_rows()[0].last(), Some(Value::Float64(v)) if *v == if return_bool { 1. } else { 4. })
        );
        let Value::Map(labels) = &result.to_rows()[0][0] else {
            panic!("missing labels")
        };
        assert_eq!(
            labels
                .iter()
                .any(|(key, _)| matches!(key, Value::Utf8(s) if s.as_ref() == "__name__")),
            !return_bool
        );
    }
}

// Terminal request controls retain their native error classification.
#[test]
fn binary_obeys_memory_and_cancellation() {
    for cancel in [false, true] {
        let input = || Batch::try_new(schema(), vec![row("x", "api", 1.)]).unwrap();
        let physical_dag = over_sources(program(), input(), input());
        let bound = physical_dag
            .instantiate(Arc::new(InMemoryDataStore::default()))
            .unwrap();
        let context = RunContext::new(
            Scope::Query {
                evaluation_time_ms: 1,
            },
            Limits {
                max_bytes: if cancel { 10000 } else { 1 },
            },
        )
        .unwrap();
        if cancel {
            context.cancel();
        }
        let result = block_on(async {
            match bound.execute(&[2], context) {
                Err(error) => Err(error),
                Ok(mut streams) => streams.remove(0).next().await.unwrap().map(|_| ()),
            }
        });
        assert!(matches!(
            (cancel, result),
            (true, Err(asap_executor::Error::Cancelled))
                | (false, Err(asap_executor::Error::MemoryLimit))
        ));
    }
}

// A `bool` comparison over label-map vectors yields 1 or 0 and drops the name.
#[test]
fn label_map_bool_comparison_drops_the_name() {
    let program = program_for_bool(
        BinaryOperator {
            kind: BinaryOpKind::Compare(planner_types::ir::scalar::CompareOpKind::Gt),
            vector_match: None,
            checked_relative_division: false,
            checked_finite_division: false,
        },
        true,
    );
    let rows = evaluate_with(
        program,
        vec![row("a", "api", 6.)],
        vec![row("b", "api", 2.)],
    )
    .unwrap();
    let [row] = rows.as_slice() else {
        panic!("expected one row, got {}", rows.len());
    };
    let Value::Map(labels) = &row[0] else {
        panic!("expected labels");
    };
    assert!(labels
        .iter()
        .all(|(k, _)| !matches!(k, Value::Utf8(k) if &**k == "__name__")));
    assert!(matches!(row[1], Value::Float64(v) if v == 1.));
}

/// Raw samples of a series: identity, time and value.
fn sample_schema() -> planner_types::ir::schema::Schema {
    planner_types::ir::schema::Schema::with_time_index(
        vec![
            Field::plain(
                planner_types::ir::schema::PROMQL_SERIES_IDENTITY,
                DataType::Utf8,
                false,
            ),
            Field::plain("ts", DataType::Timestamp, false),
            Field::plain("value", DataType::Float64, false),
        ],
        1,
        vec![],
    )
}

// Stored temporal evaluations drop metric names before filter comparisons and set matching.
#[test]
fn stored_series_evaluations_support_filters_and_sets() {
    use asap_executor::{
        physical_planner::{compile, test_support::views_at},
        summary_kernels::exact::ExactAccumulator,
    };
    use planner_types::ir::operator::{GroupKeys, Reduction, Source};
    use planner_types::ir::properties::*;
    use planner_types::ir::scalar::ColumnRef;
    use planner_types::ir::schema::*;
    use planner_types::summary_type::*;

    use planner_types::ir::operator::PromQLVectorSetOpKind;
    use planner_types::ir::scalar::CompareOpKind;
    use planner_types::ir::schema::PROMQL_SERIES_IDENTITY;

    for (exact_kind, params) in [
        (ExactKind::Sum, ExactParams::Sum),
        (ExactKind::Count, ExactParams::Count),
    ] {
        let family = FieldDataType::ExactAggregate(exact_kind, params);
        let state_schema = Arc::new(planner_types::ir::schema::Schema {
            unique_keys: vec![],
            closed: false,
            fields: vec![
                Field {
                    name: PROMQL_SERIES_IDENTITY.into(),
                    dtype: FieldDataType::Plain(DataType::Utf8),
                    nullable: false,
                },
                Field {
                    name: "value".into(),
                    dtype: family.clone(),
                    nullable: false,
                },
            ],
            time_index: None,
        });
        let mut value_schema = (*state_schema).clone();
        value_schema.fields[1].dtype = FieldDataType::Plain(DataType::Float64);
        for kind in [
            BinaryOpKind::Compare(CompareOpKind::Gt),
            BinaryOpKind::Set(PromQLVectorSetOpKind::And),
            BinaryOpKind::Set(PromQLVectorSetOpKind::Or),
        ] {
            // Nodes 0 and 1 are the stored states, per series, of a minute of
            // samples (`Scan` node 5, `TimeRange` node 6).
            let nodes = (0..7)
                .map(|id| PhysicalASAPDAGNode {
                    id,
                    payload: match id {
                        0 | 1 => PhysicalASAPOperatorPayload::ASAP(ASAPOp::SummaryAgg {
                            child: 6,
                            summary_type: family.clone(),
                            input: SummaryUpdate::column(ColumnRef::SampleValue),
                            reduction: Reduction::Reduce(GroupKeys::by(vec![0])),
                            filter: None,
                        }),
                        5 => PhysicalASAPOperatorPayload::NonASAP(
                            planner_types::ir::NonASAPOp::Scan {
                                source: Source::TimeSeries {
                                    metric: "requests".into(),
                                },
                                schema: sample_schema(),
                                predicates: vec![],
                            },
                        ),
                        6 => PhysicalASAPOperatorPayload::NonASAP(
                            planner_types::ir::NonASAPOp::TimeRange {
                                range: Slot::Value(Duration::from_secs(60)),
                                kind: planner_types::ir::TimeRangeKind::Range,
                                child: 5,
                            },
                        ),
                        2 | 3 => {
                            PhysicalASAPOperatorPayload::ASAP(ASAPOp::FinalizeExactAccumulator {
                                child: id - 2,
                                counter_readout: None,
                                variance_readout: None,
                            })
                        }
                        _ => PhysicalASAPOperatorPayload::NonASAP(
                            planner_types::ir::NonASAPOp::BinaryOp {
                                operator: BinaryOperator {
                                    kind: kind.clone(),
                                    vector_match: None,
                                    checked_relative_division: false,
                                    checked_finite_division: false,
                                },
                                return_bool: false,
                                lhs: 2,
                                rhs: 3,
                            },
                        ),
                    },
                    output_state: match id {
                        0 | 1 => ExecutionDataState::INGESTION_SUMMARY,
                        5 | 6 => ExecutionDataState::QUERY_ROWS,
                        _ => ExecutionDataState::QUERY_ROWS,
                    },
                    lifetime: Default::default(),
                    parameters: None,
                    output_schema: match id {
                        0 | 1 => (*state_schema).clone(),
                        5 | 6 => sample_schema(),
                        _ => value_schema.clone(),
                    },
                    retention_ms: None,
                    selected_physical_candidate: None,
                    view_coverage: None,
                })
                .collect::<Vec<_>>();
            let edges = [
                (5, 6, EdgeRole::Input),
                (6, 0, EdgeRole::Input),
                (6, 1, EdgeRole::Input),
                (0, 2, EdgeRole::Input),
                (1, 3, EdgeRole::Input),
                (2, 4, EdgeRole::Left),
                (3, 4, EdgeRole::Right),
            ]
            .into_iter()
            .map(|(producer, consumer, role)| {
                PhysicalASAPDAGEdge::new(
                    producer,
                    consumer,
                    role,
                    nodes[producer].output_schema.clone(),
                    nodes[producer].output_state,
                    GroupingEdgeCompatibility::NotApplicable,
                    WindowEdgeCompatibility::NotApplicable,
                )
            })
            .collect();
            let mut dag = PhysicalASAPDAG {
                nodes,
                edges,
                roots: vec![4],
                scalar_roots: vec![],
            };
            let views = views_at(&mut dag, &[0, 1]).unwrap();
            let physical_dag = compile(&dag, &views, &[4]).unwrap();
            let mut store = InMemoryDataStore::default();
            for (id, name, value) in [(0, "a", 6.), (1, "b", 2.)] {
                let mut state = ExactAccumulator::new(family.clone(), false).unwrap();
                if exact_kind == ExactKind::Count {
                    for _ in 0..value as usize {
                        state.update(None, 1.0, 0);
                    }
                } else {
                    state.update(None, value, 0);
                }
                let identity =
                    serde_json::to_string(&BTreeMap::from([("__name__", name), ("job", "api")]))
                        .unwrap();
                let batch = Batch::try_new(
                    state_schema.clone(),
                    vec![vec![
                        Value::Utf8(identity.into()),
                        Value::Summary {
                            family: family.clone(),
                            state: Arc::new(state),
                        },
                    ]],
                )
                .unwrap();
                // Each view is read for its one-minute window ending at T = 1.
                store
                    .append_materialized_view(&views[id], (1 - 60_000, 1), vec![batch])
                    .unwrap();
            }
            let bound = physical_dag.instantiate(Arc::new(store)).unwrap();
            let context = RunContext::new(
                Scope::Query {
                    evaluation_time_ms: 1,
                },
                Limits::default(),
            )
            .unwrap();
            let result = block_on(async {
                let mut stream = bound.execute(&[4], context).unwrap().remove(0);
                let mut rows = vec![];
                while let Some(batch) = stream.next().await {
                    rows.extend(batch.unwrap().to_rows().iter().cloned());
                }
                rows
            });
            assert_eq!(result.len(), 1, "{kind:?}");
            assert!(
                matches!(&result[0][0], Value::Utf8(labels) if labels.as_ref()==r#"{"job":"api"}"#)
            );
            assert!(matches!(result[0][1], Value::Float64(6.)));
        }
    }
}
