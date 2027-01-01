//! Acceptance tests use the library directly, without a deployment runtime.
use asap_executor::sources::InMemoryDataStore;
use asap_executor::{
    operators::{Expression, Operator, Reduction, SortKey},
    plan::PhysicalDAG,
    runtime::{Limits, RunContext, Scope},
    values::{SchemaRef, Value},
    Batch,
};
use futures::{executor::block_on, StreamExt};
use planner_types::ir::operator::Source;
use planner_types::ir::schema::{DataType, Field, FieldDataType};
use planner_types::ir::ASAPOp;
use planner_types::ir::BinaryOperator;
use planner_types::ir::NonASAPOp;
use planner_types::ir::ScalarExpr;
use planner_types::ir::Slot;
use planner_types::plan::physical_asap_dag::{
    EdgeRole, GroupingEdgeCompatibility, PhysicalASAPDAG, PhysicalASAPDAGEdge, PhysicalASAPDAGNode,
    PhysicalASAPOperatorPayload, WindowEdgeCompatibility,
};
use planner_types::plan::{Lifetime, StorageMedium};
use planner_types::summary_type::{ExactKind, ExactParams};
use std::sync::Arc;
fn schema(fields: &[(&str, DataType, bool)]) -> SchemaRef {
    Arc::new(planner_types::ir::schema::Schema {
        unique_keys: vec![],
        closed: false,
        fields: fields
            .iter()
            .map(|(name, dtype, nullable)| Field {
                name: (*name).into(),
                dtype: FieldDataType::Plain(dtype.clone()),
                nullable: *nullable,
            })
            .collect(),
        time_index: None,
    })
}
/// `dag` compiled and bound to `store`.
fn bind(
    dag: &PhysicalASAPDAG,
    store: InMemoryDataStore,
    roots: &[u64],
) -> Result<PhysicalDAG<'static, Batch, SchemaRef>, asap_executor::Error> {
    asap_executor::physical_planner::compile(dag, &[], roots)?.instantiate(Arc::new(store))
}
/// A `Scan` of table `table` in `schema`.
fn scan(table: &str, schema: &SchemaRef) -> PhysicalASAPOperatorPayload {
    PhysicalASAPOperatorPayload::NonASAP(NonASAPOp::Scan {
        source: Source::Table {
            table_ref: table.into(),
        },
        predicates: vec![],
        schema: (**schema).clone(),
    })
}
/// `rows` in `schema`, bound as the rows of table `table`.
fn with_table(
    store: InMemoryDataStore,
    table: &str,
    schema: &SchemaRef,
    rows: Vec<Vec<Value>>,
) -> InMemoryDataStore {
    let batch = Batch::try_new(schema.clone(), rows).unwrap();
    store
        .with_raw_data(
            Source::Table {
                table_ref: table.into(),
            },
            schema.clone(),
            vec![batch],
        )
        .unwrap()
}

fn run(dag: &PhysicalDAG<'_, Batch, SchemaRef>, root: u64, scope: Scope) -> Vec<Vec<Value>> {
    let context = RunContext::new(scope, Limits::default()).unwrap();
    let batches = crate::common::run_roots(dag, &[root], context.clone())
        .unwrap()
        .remove(0);
    assert_eq!(context.retained_bytes(), 0);
    batches.iter().flat_map(Batch::to_rows).collect()
}
fn query() -> Scope {
    Scope::Query {
        evaluation_time_ms: 1000,
    }
}
fn floats(rows: &[Vec<Value>], column: usize) -> Vec<f64> {
    rows.iter()
        .map(|r| {
            if let Value::Float64(v) = r[column] {
                v
            } else {
                panic!("not Float64")
            }
        })
        .collect()
}

// Sort followed by partitioned Limit implements ranking independently per group.
#[test]
fn grouped_sort_limit_across_batches() {
    let schema = schema(&[
        ("group", DataType::Int64, false),
        ("score", DataType::Float64, false),
    ]);
    let batches = [
        vec![(1, 1.), (2, 4.), (1, 9.)],
        vec![(2, 8.), (1, 5.), (2, 2.)],
    ]
    .into_iter()
    .map(|rows| {
        Batch::try_new(
            schema.clone(),
            rows.into_iter()
                .map(|(g, v)| vec![Value::Int64(g), Value::Float64(v)])
                .collect(),
        )
        .unwrap()
    })
    .collect();
    let mut dag = PhysicalDAG::default();
    dag.add(
        0,
        vec![],
        Operator::source(schema.clone(), batches).unwrap(),
        Lifetime::None,
    )
    .unwrap();
    dag.add(
        1,
        vec![0],
        Operator::sort(
            schema.clone(),
            vec![SortKey {
                column: 1,
                descending: true,
                nulls_first: false,
            }],
            vec![0],
            None,
        )
        .unwrap(),
        Lifetime::None,
    )
    .unwrap();
    dag.add(
        2,
        vec![1],
        Operator::limit(schema, 1, 1, vec![0]).unwrap(),
        Lifetime::None,
    )
    .unwrap();
    assert_eq!(floats(&run(&dag, 2, query()), 1), vec![5., 4.]);
}

// The same computation runs in either engine scope with fresh per-run state.
#[test]
fn summary_construction_merge_and_evaluation_at_both_phases() {
    let schema = schema(&[("v", DataType::Float64, false)]);
    let batches = (1..=20)
        .map(|v| Batch::try_new(schema.clone(), vec![vec![Value::Float64(v as f64)]]).unwrap())
        .collect();
    let family = FieldDataType::ExactAggregate(ExactKind::Sum, ExactParams::Sum);
    let build =
        Operator::per_group_summary_build(schema.clone(), family, None, 0, None, vec![]).unwrap();
    let state = build.schema();
    let mut dag = PhysicalDAG::default();
    dag.add(
        0,
        vec![],
        Operator::source(schema, batches).unwrap(),
        Lifetime::None,
    )
    .unwrap();
    dag.add(
        1,
        vec![0],
        build,
        Lifetime::OneEvaluation(StorageMedium::Memory),
    )
    .unwrap();
    dag.add(
        2,
        vec![1, 1],
        Operator::union(state.clone(), 2).unwrap(),
        Lifetime::None,
    )
    .unwrap();
    dag.add(
        3,
        vec![2],
        Operator::summary_merge(state.clone(), 0, vec![]).unwrap(),
        Lifetime::None,
    )
    .unwrap();
    dag.add(
        4,
        vec![3],
        Operator::exact_evaluation(
            state,
            0,
            asap_executor::summary_kernels::exact::ExactEvaluation {
                statistic: ExactKind::Sum,
                counter_readout: None,
                variance_readout: None,
                lookback_ms: None,
                offset_ms: 0,
                anchored_at_ms: None,
            },
        )
        .unwrap(),
        Lifetime::None,
    )
    .unwrap();
    for scope in [
        query(),
        Scope::Ingestion {
            window_start_ms: 0,
            window_end_ms: 1000,
        },
    ] {
        assert_eq!(floats(&run(&dag, 4, scope), 0), vec![420.]);
    }
}

// A semi-join can consume two branches of one producer with a one-batch buffer.
#[test]
fn diamond_semijoin_preserves_left_values_and_multiplicity() {
    let schema = schema(&[("key", DataType::Int64, false)]);
    let batches = [1, 2, 2, 3]
        .into_iter()
        .map(|v| Batch::try_new(schema.clone(), vec![vec![Value::Int64(v)]]).unwrap())
        .collect();
    let filter = Operator::filter(
        schema.clone(),
        Expression::Equal(
            Box::new(Expression::Column(0)),
            Box::new(Expression::Literal {
                value: Value::Int64(2),
                dtype: DataType::Int64,
            }),
        ),
    )
    .unwrap();
    let mut dag = PhysicalDAG::default();
    dag.add(
        0,
        vec![],
        Operator::source(schema.clone(), batches).unwrap(),
        Lifetime::None,
    )
    .unwrap();
    dag.add(1, vec![0], filter, Lifetime::None).unwrap();
    dag.add(
        2,
        vec![0, 1],
        Operator::semi_join(schema.clone(), schema, vec![(0, 0)]).unwrap(),
        Lifetime::None,
    )
    .unwrap();
    let rows = run(&dag, 2, query());
    assert_eq!(rows.len(), 2);
    assert!(rows.iter().all(|r| matches!(r[0], Value::Int64(2))));
}

// Integer aggregation must not silently lose precision through Float64.
#[test]
fn exact_integer_and_empty_extrema() {
    let schema = schema(&[("v", DataType::Int64, false)]);
    let aggregate = Operator::aggregate(
        schema.clone(),
        vec![],
        vec![("sum".into(), Reduction::Sum(0))],
    )
    .unwrap();
    let mut dag = PhysicalDAG::default();
    let value = 9_007_199_254_740_993;
    dag.add(
        0,
        vec![],
        Operator::source(
            schema.clone(),
            vec![Batch::try_new(
                schema.clone(),
                vec![vec![Value::Int64(value)], vec![Value::Int64(2)]],
            )
            .unwrap()],
        )
        .unwrap(),
        Lifetime::None,
    )
    .unwrap();
    dag.add(1, vec![0], aggregate, Lifetime::None).unwrap();
    assert!(matches!(run(&dag,1,query())[0][0],Value::Int64(v) if v==value+2));
    let mut empty = PhysicalDAG::default();
    empty
        .add(
            0,
            vec![],
            Operator::source(schema.clone(), vec![]).unwrap(),
            Lifetime::None,
        )
        .unwrap();
    empty
        .add(
            1,
            vec![0],
            Operator::aggregate(schema, vec![], vec![("min".into(), Reduction::Min(0))])
                .unwrap()
                .with_emit_empty_global(true, None)
                .unwrap(),
            Lifetime::None,
        )
        .unwrap();
    assert!(matches!(run(&empty, 1, query())[0][0], Value::Null));
}

// Plain value operators are library implementations, including NaN comparison.
#[test]
fn scalar_negation_and_vector_conversion() {
    let scalar = Operator::scalar(Value::Float64(7.), DataType::Float64).unwrap();
    let project = Operator::project(
        scalar.schema(),
        vec![(
            "v".into(),
            Expression::Negate(Box::new(Expression::Column(0))),
        )],
    )
    .unwrap();
    let convert = Operator::vector_to_scalar(project.schema(), 0).unwrap();
    let mut dag = PhysicalDAG::default();
    dag.add(0, vec![], scalar, Lifetime::None).unwrap();
    dag.add(1, vec![0], project, Lifetime::None).unwrap();
    dag.add(2, vec![1], convert, Lifetime::None).unwrap();
    assert_eq!(floats(&run(&dag, 2, query()), 0), vec![-7.]);
    let scalar = Operator::scalar(Value::Float64(f64::NAN), DataType::Float64).unwrap();
    let predicate = Expression::Equal(
        Box::new(Expression::Column(0)),
        Box::new(Expression::Column(0)),
    );
    let filter = Operator::filter(scalar.schema(), predicate).unwrap();
    let mut dag = PhysicalDAG::default();
    dag.add(0, vec![], scalar, Lifetime::None).unwrap();
    dag.add(1, vec![0], filter, Lifetime::None).unwrap();
    assert!(run(&dag, 1, query()).is_empty());
}

// Invalid operations fail at binding rather than becoming external fallbacks.
#[test]
fn binding_rejects_unsupported_operations() {
    let schema = schema(&[("v", DataType::Float64, false)]);
    assert!(Operator::per_group_summary_build(
        schema.clone(),
        FieldDataType::ExactAggregate(ExactKind::Counter, ExactParams::Counter),
        None,
        0,
        None,
        vec![]
    )
    .is_err());
    let sum = Operator::per_group_summary_build(
        schema.clone(),
        FieldDataType::ExactAggregate(ExactKind::Sum, ExactParams::Sum),
        None,
        0,
        None,
        vec![],
    )
    .unwrap();
    assert!(Operator::sketch_evaluation(
        sum.schema(),
        0,
        planner_types::summary_type::SketchStatistic::Quantile { q: 0.5 },
        planner_types::summary_type::ReadoutValue::Column
    )
    .is_err());
    assert!(Operator::filter(schema, Expression::Column(0)).is_err());
}

// KLL is one family example: precomputation changes input sources, not operators.
#[test]
fn kll_raw_partial_and_precomputed_are_native_dags() {
    use planner_types::summary_type::SketchAlgorithm;

    let input = schema(&[("value", DataType::Float64, false)]);
    let family = FieldDataType::Sketch(SketchAlgorithm::KLL);
    let build = Operator::per_group_summary_build(
        input.clone(),
        family,
        Some(planner_types::summary_type::SketchParams::Kll { k: 200 }),
        0,
        None,
        vec![],
    )
    .unwrap();
    let state = build.schema();
    let build_range = |start: u32, end: u32| {
        let mut dag = PhysicalDAG::default();
        let batch = Batch::try_new(
            input.clone(),
            (start..end)
                .map(|v| vec![Value::Float64(f64::from(v))])
                .collect(),
        )
        .unwrap();
        dag.add(
            0,
            vec![],
            Operator::source(input.clone(), vec![batch]).unwrap(),
            Lifetime::None,
        )
        .unwrap();
        dag.add(1, vec![0], build.clone(), Lifetime::None).unwrap();
        run(
            &dag,
            1,
            Scope::Ingestion {
                window_start_ms: 0,
                window_end_ms: 1000,
            },
        )
    };
    let prefix = build_range(0, 64);
    let complete = build_range(0, 128);
    let query_plan = |stored: Option<Vec<Vec<Value>>>, raw_start: Option<u32>| {
        let mut dag = PhysicalDAG::default();
        let mut states = vec![];
        if let Some(rows) = stored {
            dag.add(
                0,
                vec![],
                Operator::source(
                    state.clone(),
                    vec![Batch::try_new(state.clone(), rows).unwrap()],
                )
                .unwrap(),
                Lifetime::None,
            )
            .unwrap();
            states.push(0);
        }
        if let Some(start) = raw_start {
            dag.add(
                1,
                vec![],
                Operator::source(
                    input.clone(),
                    vec![Batch::try_new(
                        input.clone(),
                        (start..128)
                            .map(|v| vec![Value::Float64(f64::from(v))])
                            .collect(),
                    )
                    .unwrap()],
                )
                .unwrap(),
                Lifetime::None,
            )
            .unwrap();
            dag.add(2, vec![1], build.clone(), Lifetime::None).unwrap();
            states.push(2);
        }
        dag.add(
            3,
            states.clone(),
            Operator::union(state.clone(), states.len()).unwrap(),
            Lifetime::None,
        )
        .unwrap();
        dag.add(
            4,
            vec![3],
            Operator::summary_merge(state.clone(), 0, vec![]).unwrap(),
            Lifetime::None,
        )
        .unwrap();
        dag.add(
            5,
            vec![4],
            Operator::sketch_evaluation(
                state.clone(),
                0,
                planner_types::summary_type::SketchStatistic::Quantile { q: 0.5 },
                planner_types::summary_type::ReadoutValue::Column,
            )
            .unwrap(),
            Lifetime::None,
        )
        .unwrap();
        floats(&run(&dag, 5, query()), 0)[0]
    };
    let raw = query_plan(None, Some(0));
    let partial = query_plan(Some(prefix), Some(64));
    let full = query_plan(Some(complete), None);
    assert_eq!(raw, partial);
    assert_eq!(partial, full);
    assert!((raw - 64.).abs() <= 1.);
}

// Exact state must match its declared family; a mislabeled state is rejected.
#[test]
fn exact_state_and_family_validation() {
    use asap_executor::summary_kernels::exact::ExactAccumulator;
    let family = FieldDataType::ExactAggregate(ExactKind::Sum, ExactParams::Sum);
    let mut acc = ExactAccumulator::new(family.clone(), false).unwrap();
    acc.update(None, 7., 0);
    let schema = Arc::new(planner_types::ir::schema::Schema {
        unique_keys: vec![],
        closed: false,
        fields: vec![Field {
            name: "state".into(),
            dtype: family.clone(),
            nullable: false,
        }],
        time_index: None,
    });
    let value = Value::Summary {
        family: family.clone(),
        state: Arc::new(acc),
    };
    let mut dag = PhysicalDAG::default();
    dag.add(
        0,
        vec![],
        Operator::source(
            schema.clone(),
            vec![Batch::try_new(schema.clone(), vec![vec![value]]).unwrap()],
        )
        .unwrap(),
        Lifetime::None,
    )
    .unwrap();
    dag.add(
        1,
        vec![0],
        Operator::exact_evaluation(
            schema.clone(),
            0,
            asap_executor::summary_kernels::exact::ExactEvaluation {
                statistic: ExactKind::Sum,
                counter_readout: None,
                variance_readout: None,
                lookback_ms: None,
                offset_ms: 0,
                anchored_at_ms: None,
            },
        )
        .unwrap(),
        Lifetime::None,
    )
    .unwrap();
    assert_eq!(floats(&run(&dag, 1, query()), 0), vec![7.]);
    let wrong = ExactAccumulator::new(
        FieldDataType::ExactAggregate(ExactKind::Max, ExactParams::Max),
        false,
    )
    .unwrap();
    assert!(Batch::try_new(
        schema,
        vec![vec![Value::Summary {
            family,
            state: Arc::new(wrong)
        }]]
    )
    .is_err());
}

// Planner binding rejects unknown computation instead of accepting a fallback.
#[test]
fn bind_physical_asap_dag_before_execution() {
    use planner_types::ir::properties::ExecutionDataState;
    use planner_types::ir::scalar::{ArithmeticOpKind, ScalarValue};
    let schema = schema(&[("value", DataType::Float64, false)]);
    let node = |id, payload| PhysicalASAPDAGNode {
        id,
        payload,
        output_state: ExecutionDataState::QUERY_ROWS,
        lifetime: Default::default(),
        parameters: None,
        output_schema: (*schema).clone(),
        retention_ms: None,
        selected_physical_candidate: None,
        view_coverage: None,
    };
    let mut dag = PhysicalASAPDAG {
        nodes: vec![
            node(
                0,
                PhysicalASAPOperatorPayload::NonASAP(NonASAPOp::Values {
                    rows: vec![vec![planner_types::ir::ScalarExpr::Literal(
                        planner_types::ir::scalar::ScalarValue::Float64(1.),
                    )]],
                    schema: (*schema).clone(),
                }),
            ),
            node(
                1,
                PhysicalASAPOperatorPayload::NonASAP(NonASAPOp::Project {
                    cols: vec![planner_types::ir::ProjectItem {
                        alias: None,
                        expr: planner_types::ir::ScalarExpr::Arithmetic {
                            semantics: planner_types::ir::ExprSemantics::Sql,
                            op: ArithmeticOpKind::Add,
                            left: Box::new(planner_types::ir::ScalarExpr::Column(0)),
                            right: Box::new(planner_types::ir::ScalarExpr::Literal(
                                ScalarValue::Float64(2.),
                            )),
                        },
                    }],
                    child: 0,
                }),
            ),
        ],
        edges: vec![PhysicalASAPDAGEdge::new(
            0,
            1,
            EdgeRole::Input,
            (*schema).clone(),
            ExecutionDataState::QUERY_ROWS,
            GroupingEdgeCompatibility::NotApplicable,
            WindowEdgeCompatibility::NotApplicable,
        )],
        roots: vec![1],
        scalar_roots: vec![],
    };
    // The same plan over a table scan reads the deployment's raw rows.
    let mut scanned = dag.clone();
    scanned.nodes[0].payload = scan("values", &schema);
    let data = || {
        with_table(
            Default::default(),
            "values",
            &schema,
            vec![vec![Value::Float64(1.)]],
        )
    };
    let native = bind(&scanned, data(), &[1]).unwrap();
    assert_eq!(floats(&run(&native, 1, query()), 0), vec![3.]);
    // A literal `Values` source needs no deployment input.
    let literal = bind(&dag, Default::default(), &[1]).unwrap();
    assert_eq!(floats(&run(&literal, 1, query()), 0), vec![3.]);
    dag.nodes[1].payload = PhysicalASAPOperatorPayload::ASAP(ASAPOp::Extension {
        child: 0,
        name: "unsupported".into(),
    });
    assert!(bind(&dag, Default::default(), &[1]).is_err());
    scanned.nodes[1].payload = dag.nodes[1].payload.clone();
    assert!(bind(&scanned, data(), &[1]).is_err());
}

// A completed empty population of a global SQL count has an exact zero
// count, with integer output.
#[test]
fn empty_exact_count_is_an_integer_state_evaluation() {
    let input = schema(&[("value", DataType::Float64, false)]);
    let build = Operator::per_group_summary_build(
        input.clone(),
        FieldDataType::ExactAggregate(ExactKind::Count, ExactParams::Count),
        None,
        0,
        None,
        vec![],
    )
    .unwrap()
    .with_emit_empty_global(true, None)
    .unwrap();
    let read = Operator::exact_evaluation(
        build.schema(),
        0,
        asap_executor::summary_kernels::exact::ExactEvaluation {
            statistic: ExactKind::Count,
            counter_readout: None,
            variance_readout: None,
            lookback_ms: None,
            offset_ms: 0,
            anchored_at_ms: None,
        },
    )
    .unwrap();
    let mut dag = PhysicalDAG::default();
    dag.add(
        0,
        vec![],
        Operator::source(input, vec![]).unwrap(),
        Lifetime::None,
    )
    .unwrap();
    dag.add(1, vec![0], build, Lifetime::None).unwrap();
    dag.add(2, vec![1], read, Lifetime::None).unwrap();
    assert!(matches!(run(&dag, 2, query())[0][0], Value::Int64(0)));
}

// A global SQL population variance over no rows reads NULL: the empty
// global group's sum-of-squared-deviations state has no value, and its
// state-only row is nullable as a global MIN/MAX's is.
#[test]
fn empty_global_population_variance_reads_null() {
    let input = schema(&[("value", DataType::Float64, false)]);
    let build = Operator::per_group_summary_build(
        input.clone(),
        FieldDataType::ExactAggregate(
            ExactKind::SumOfSquaredDeviations,
            ExactParams::SumOfSquaredDeviations,
        ),
        None,
        0,
        None,
        vec![],
    )
    .unwrap()
    .with_emit_empty_global(true, None)
    .unwrap();
    let read = Operator::exact_evaluation(
        build.schema(),
        0,
        asap_executor::summary_kernels::exact::ExactEvaluation {
            statistic: ExactKind::SumOfSquaredDeviations,
            counter_readout: None,
            variance_readout: Some(
                asap_executor::planner::summary_type::VarianceReadout::PopulationVariance,
            ),
            lookback_ms: None,
            offset_ms: 0,
            anchored_at_ms: None,
        },
    )
    .unwrap();
    let mut dag = PhysicalDAG::default();
    dag.add(
        0,
        vec![],
        Operator::source(input, vec![]).unwrap(),
        Lifetime::None,
    )
    .unwrap();
    dag.add(1, vec![0], build, Lifetime::None).unwrap();
    dag.add(2, vec![1], read, Lifetime::None).unwrap();
    assert!(matches!(run(&dag, 2, query())[0][0], Value::Null));
}

// Float extrema have the same NaN behavior as the exact summary kernels.
#[test]
fn extrema_preserve_numeric_values_in_the_presence_of_nan() {
    let input = schema(&[("v", DataType::Float64, false)]);
    let mut dag = PhysicalDAG::default();
    dag.add(
        0,
        vec![],
        Operator::source(
            input.clone(),
            vec![Batch::try_new(
                input.clone(),
                vec![vec![Value::Float64(-f64::NAN)], vec![Value::Float64(5.)]],
            )
            .unwrap()],
        )
        .unwrap(),
        Lifetime::None,
    )
    .unwrap();
    dag.add(
        1,
        vec![0],
        Operator::aggregate(
            input,
            vec![],
            vec![
                ("min".into(), Reduction::Min(0)),
                ("max".into(), Reduction::Max(0)),
            ],
        )
        .unwrap(),
        Lifetime::None,
    )
    .unwrap();
    let rows = run(&dag, 1, query());
    assert_eq!(floats(&rows, 0), vec![5.]);
    assert_eq!(floats(&rows, 1), vec![5.]);
}

// Planner wire nodes, including grouping and edge roles, are executable at either phase.
#[test]
fn planner_semijoin_sort_limit_contract_at_both_phases() {
    use planner_types::ir::properties::*;
    use planner_types::ir::schema::*;

    use planner_types::ir::operator::{GroupKeys, JoinKind};
    use planner_types::ir::scalar::CompareOpKind;
    let rows_schema = schema(&[
        ("group", DataType::Utf8, false),
        ("key", DataType::Utf8, false),
        ("score", DataType::Float64, false),
    ]);
    let keys_schema = schema(&[("key", DataType::Utf8, false)]);
    let node = |id, payload, schema: &asap_executor::values::SchemaRef| PhysicalASAPDAGNode {
        id,
        payload,
        output_schema: (**schema).clone(),
        output_state: ExecutionDataState::QUERY_ROWS,
        lifetime: Default::default(),
        parameters: None,
        retention_ms: None,
        selected_physical_candidate: None,
        view_coverage: None,
    };
    let edge = |producer, consumer, role, schema: &asap_executor::values::SchemaRef| {
        PhysicalASAPDAGEdge::new(
            producer,
            consumer,
            role,
            (**schema).clone(),
            ExecutionDataState::QUERY_ROWS,
            GroupingEdgeCompatibility::NotApplicable,
            WindowEdgeCompatibility::NotApplicable,
        )
    };
    let groups = GroupKeys::by(vec![0]);
    let dag = PhysicalASAPDAG {
        nodes: vec![
            node(0, scan("rows", &rows_schema), &rows_schema),
            node(1, scan("keys", &keys_schema), &keys_schema),
            node(
                2,
                PhysicalASAPOperatorPayload::NonASAP(planner_types::ir::NonASAPOp::Join {
                    kind: JoinKind::Semi,
                    pred: planner_types::ir::Predicate(planner_types::ir::ScalarExpr::Compare {
                        left: Box::new(planner_types::ir::ScalarExpr::Column(1)),
                        op: CompareOpKind::Eq,
                        right: Box::new(planner_types::ir::ScalarExpr::Column(3)),
                        semantics: planner_types::ir::ExprSemantics::Sql,
                    }),
                    left: 0,
                    right: 1,
                }),
                &rows_schema,
            ),
            node(
                3,
                PhysicalASAPOperatorPayload::NonASAP(NonASAPOp::Sort {
                    keys: vec![planner_types::ir::SortKey {
                        expr: planner_types::ir::ScalarExpr::Column(2),
                        ascending: false,
                        nulls_first: false,
                    }],
                    partition_by: groups.clone(),
                    child: 2,
                }),
                &rows_schema,
            ),
            node(
                4,
                PhysicalASAPOperatorPayload::NonASAP(NonASAPOp::Limit {
                    n: Some(Slot::Value(1)),
                    offset: 0,
                    partition_by: groups,
                    child: 3,
                }),
                &rows_schema,
            ),
        ],
        // Deliberately put Right before Left: list order must not swap inputs.
        edges: vec![
            edge(1, 2, EdgeRole::Right, &keys_schema),
            edge(0, 2, EdgeRole::Left, &rows_schema),
            edge(2, 3, EdgeRole::Input, &rows_schema),
            edge(3, 4, EdgeRole::Input, &rows_schema),
        ],
        roots: vec![4],
        scalar_roots: vec![],
    };
    let text = |v: &str| Value::Utf8(v.into());
    for (phase, scope) in [
        (ExecutionTiming::QueryTime, query()),
        (
            ExecutionTiming::IngestionTime,
            Scope::Ingestion {
                window_start_ms: 0,
                window_end_ms: 1000,
            },
        ),
    ] {
        // A hand-built plan placed entirely at `phase`.
        let mut dag = dag.clone();
        for node in &mut dag.nodes {
            node.output_state.timing = phase;
        }
        for edge in &mut dag.edges {
            edge.data_state_mut().timing = phase;
        }
        let store = with_table(
            Default::default(),
            "rows",
            &rows_schema,
            vec![
                vec![text("a"), text("x"), Value::Float64(8.)],
                vec![text("a"), text("y"), Value::Float64(9.)],
                vec![text("b"), text("x"), Value::Float64(2.)],
                vec![text("b"), text("z"), Value::Float64(99.)],
            ],
        );
        let store = with_table(
            store,
            "keys",
            &keys_schema,
            vec![vec![text("x")], vec![text("y")]],
        );
        let native = bind(&dag, store, &[4]).unwrap();
        let mut scores = floats(&run(&native, 4, scope), 2);
        scores.sort_by(f64::total_cmp);
        assert_eq!(scores, vec![2., 9.]);
    }
}

// Planner scalar signatures, collection access and null predicates share native execution.
#[test]
fn planner_expressions_preserve_collection_and_nullable_types() {
    use asap_executor::expressions::CompiledExpression;
    use planner_types::ir::scalar::{CompareOpKind, ScalarValue};

    let input_schema = schema(&[(
        "items",
        DataType::Map {
            key: Box::new(DataType::Utf8),
            value: Box::new(DataType::Int64),
            value_nullable: false,
        },
        false,
    )]);
    let access = ScalarExpr::FunctionCall {
        name: "asap_element_access".into(),
        args: vec![
            ScalarExpr::Column(0),
            ScalarExpr::Literal(ScalarValue::Utf8("count".into())),
        ],
    };
    let project = Operator::project(
        input_schema.clone(),
        vec![(
            "count".into(),
            Expression::planner(CompiledExpression::compile(&access, &input_schema).unwrap()),
        )],
    )
    .unwrap();
    let mut dag = PhysicalDAG::default();
    dag.add(
        0,
        vec![],
        Operator::source(
            input_schema.clone(),
            vec![Batch::try_new(
                input_schema.clone(),
                vec![
                    vec![Value::Map(
                        vec![(Value::Utf8("count".into()), Value::Int64(7))].into(),
                    )],
                    vec![Value::Map(Arc::from([]))],
                ],
            )
            .unwrap()],
        )
        .unwrap(),
        Lifetime::None,
    )
    .unwrap();
    let projected = project.schema();
    dag.add(1, vec![0], project, Lifetime::None).unwrap();
    let predicate = ScalarExpr::Compare {
        semantics: planner_types::ir::ExprSemantics::Sql,
        left: Box::new(ScalarExpr::Column(0)),
        op: CompareOpKind::Ge,
        right: Box::new(ScalarExpr::Literal(ScalarValue::Int64(1))),
    };
    dag.add(
        2,
        vec![1],
        Operator::filter(
            projected.clone(),
            Expression::planner(CompiledExpression::compile(&predicate, &projected).unwrap()),
        )
        .unwrap(),
        Lifetime::None,
    )
    .unwrap();
    let rows = run(&dag, 2, query());
    assert!(matches!(rows.as_slice(),[row] if matches!(row.as_slice(),[Value::Int64(7)])));
    let unknown = ScalarExpr::FunctionCall {
        name: "unregistered_function".into(),
        args: vec![ScalarExpr::Column(0)],
    };
    assert!(CompiledExpression::compile(&unknown, &input_schema).is_err());
}

// Outer, semi and anti joins share Planner predicates and preserve SQL null behavior.
#[test]
fn native_relational_join_kinds_preserve_unmatched_rows() {
    use planner_types::ir::operator::JoinKind;
    use planner_types::ir::scalar::CompareOpKind;
    use planner_types::ir::Predicate;

    let input = schema(&[("key", DataType::Int64, true)]);
    let predicate = Predicate(ScalarExpr::Compare {
        semantics: planner_types::ir::ExprSemantics::Sql,
        left: Box::new(ScalarExpr::Column(0)),
        op: CompareOpKind::Eq,
        right: Box::new(ScalarExpr::Column(1)),
    });
    for (kind, count) in [
        (JoinKind::Inner, 1),
        (JoinKind::Left, 3),
        (JoinKind::Right, 3),
        (JoinKind::Full, 5),
        (JoinKind::Semi, 1),
        (JoinKind::Anti, 2),
        (JoinKind::Cross, 9),
    ] {
        let output = if matches!(kind, JoinKind::Semi | JoinKind::Anti) {
            input.clone()
        } else {
            schema(&[
                ("left", DataType::Int64, true),
                ("right", DataType::Int64, true),
            ])
        };
        let mut dag = PhysicalDAG::default();
        for (id, rows) in [
            (
                0,
                vec![
                    vec![Value::Int64(1)],
                    vec![Value::Int64(2)],
                    vec![Value::Null],
                ],
            ),
            (
                1,
                vec![
                    vec![Value::Int64(2)],
                    vec![Value::Int64(3)],
                    vec![Value::Null],
                ],
            ),
        ] {
            dag.add(
                id,
                vec![],
                Operator::source(
                    input.clone(),
                    vec![Batch::try_new(input.clone(), rows).unwrap()],
                )
                .unwrap(),
                Lifetime::None,
            )
            .unwrap();
        }
        dag.add(
            2,
            vec![0, 1],
            Operator::relational_join(
                input.clone(),
                input.clone(),
                kind.clone(),
                &predicate,
                output,
            )
            .unwrap(),
            Lifetime::None,
        )
        .unwrap();
        assert_eq!(run(&dag, 2, query()).len(), count, "{kind:?}");
    }
}

// Per-series fractional rates feed either weighted frequency family per job, in either scope.
#[test]
fn weighted_rate_topk_preserves_partitions_fractional_scores_and_evaluation_scope() {
    for count_sketch in [false, true] {
        assert_weighted_rate_topk(count_sketch);
    }
}
fn assert_weighted_rate_topk(count_sketch: bool) {
    use planner_types::summary_type::{SketchAlgorithm, SketchParams};

    let raw = schema(&[
        ("service", DataType::Utf8, false),
        ("job", DataType::Utf8, false),
        ("instance", DataType::Int64, false),
        ("t", DataType::Timestamp, false),
        ("value", DataType::Float64, false),
    ]);
    let mut rows = Vec::new();
    // Multiple instances of auth accumulate. Batch has a very different scale.
    for (service, job, instance, rate) in [
        ("auth", "api", 1, 0.125),
        ("auth", "api", 2, 0.25),
        ("checkout", "api", 1, 0.3125),
        ("search", "api", 1, 0.0625),
        ("ingest", "batch", 1, 100.0),
        ("export", "batch", 1, 80.0),
        ("cleanup", "batch", 1, 20.0),
    ] {
        for (t, value) in [(0, 0.0), (30_000, rate * 30.0), (60_000, rate * 60.0)] {
            rows.push(vec![
                Value::Utf8(service.into()),
                Value::Utf8(job.into()),
                Value::Int64(instance),
                Value::Timestamp(t),
                Value::Float64(value),
            ]);
        }
    }
    let rates = Operator::window(
        raw.clone(),
        planner_types::ir::operator::AggIntent::Rate,
        3,
        4,
        vec![0, 1, 2],
        // The window (0 s, 60 s]: ending at the query's evaluation time
        // (60 s), and at the ingestion run's window end.
        Some(planner_types::plan::TimeWindow {
            ends_before_evaluation_ms: 0,
            length_ms: 60_000,
        }),
    )
    .unwrap();
    let family = FieldDataType::Sketch(if count_sketch {
        SketchAlgorithm::CountSketchWithHeap
    } else {
        SketchAlgorithm::CountMinSketchWithHeap
    });
    let parameters = if count_sketch {
        SketchParams::CountSketchWithHeap {
            width: 1024,
            depth: 3,
            heap_size: 8,
        }
    } else {
        SketchParams::CmsWithHeap {
            width: 1024,
            depth: 3,
            heap_size: 8,
        }
    };
    let build = Operator::per_group_keyed_summary_build(
        rates.schema(),
        family,
        Some(parameters),
        vec![0],
        asap_executor::operators::RowWeight::Column(3),
        vec![1],
    )
    .unwrap();
    let output = schema(&[
        ("job", DataType::Utf8, false),
        ("service", DataType::Utf8, false),
        ("score", DataType::Float64, false),
    ]);
    let evaluation = Operator::keyed_evaluation(build.schema(), 1, 8, output.clone()).unwrap();
    let mut dag = PhysicalDAG::default();
    dag.add(
        0,
        vec![],
        Operator::source(raw.clone(), vec![Batch::try_new(raw, rows).unwrap()]).unwrap(),
        Lifetime::None,
    )
    .unwrap();
    dag.add(1, vec![0], rates, Lifetime::None).unwrap();
    dag.add(2, vec![1], build, Lifetime::None).unwrap();
    dag.add(3, vec![2], evaluation, Lifetime::None).unwrap();
    dag.add(
        4,
        vec![3],
        Operator::sort(
            output.clone(),
            vec![SortKey {
                column: 2,
                descending: true,
                nulls_first: false,
            }],
            vec![0],
            None,
        )
        .unwrap(),
        Lifetime::None,
    )
    .unwrap();
    dag.add(
        5,
        vec![4],
        Operator::limit(output, 2, 0, vec![0]).unwrap(),
        Lifetime::None,
    )
    .unwrap();
    for scope in [
        Scope::Query {
            evaluation_time_ms: 60_000,
        },
        Scope::Ingestion {
            window_start_ms: 0,
            window_end_ms: 60_000,
        },
        Scope::Query {
            evaluation_time_ms: 60_000,
        },
    ] {
        let result = run(&dag, 5, scope);
        assert_eq!(result.len(), 4);
        assert_eq!(floats(&result, 2), vec![0.375, 0.3125, 100.0, 80.0]);
        let services = result
            .iter()
            .map(|row| match &row[1] {
                Value::Utf8(v) => v.as_ref(),
                _ => panic!("service"),
            })
            .collect::<Vec<_>>();
        assert_eq!(services, vec!["auth", "checkout", "ingest", "export"]);
    }
}

// The grouped temporal reducer's sample schema must survive physical Sort/Limit binding.
#[test]
fn grouped_temporal_schema_compiles_and_executes_topk() {
    use planner_types::ir::properties::ExecutionDataState;

    use planner_types::ir::operator::{AggIntent, GroupKeys, Reduction as IrReduction};
    use planner_types::ir::schema::{aggregate_output_schema, Schema as IrSchema};

    let grouped = IrSchema::new(vec![
        planner_types::ir::schema::Field::plain("job", DataType::Utf8, false),
        planner_types::ir::schema::Field::plain("sum", DataType::Float64, false),
    ]);
    let output = aggregate_output_schema(
        &grouped,
        &IrReduction::PerEntity,
        &[AggIntent::Avg { col: None }],
        &[],
    )
    .unwrap();
    let input = schema(
        &output
            .fields
            .iter()
            .map(|c| {
                (
                    c.name.as_str(),
                    c.plain_dtype().unwrap().clone(),
                    c.nullable,
                )
            })
            .collect::<Vec<_>>(),
    );
    let node = |id, payload| PhysicalASAPDAGNode {
        id,
        payload,
        output_state: ExecutionDataState::QUERY_ROWS,
        lifetime: Default::default(),
        parameters: None,
        output_schema: (*input).clone(),
        retention_ms: None,
        selected_physical_candidate: None,
        view_coverage: None,
    };
    let edge = |producer, consumer| {
        PhysicalASAPDAGEdge::new(
            producer,
            consumer,
            EdgeRole::Input,
            (*input).clone(),
            ExecutionDataState::QUERY_ROWS,
            GroupingEdgeCompatibility::NotApplicable,
            WindowEdgeCompatibility::NotApplicable,
        )
    };
    let dag = PhysicalASAPDAG {
        nodes: vec![
            node(0, scan("grouped", &input)),
            node(
                1,
                PhysicalASAPOperatorPayload::NonASAP(NonASAPOp::Sort {
                    keys: vec![planner_types::ir::SortKey {
                        expr: planner_types::ir::ScalarExpr::Column(1),
                        ascending: false,
                        nulls_first: false,
                    }],
                    partition_by: GroupKeys::none(),
                    child: 0,
                }),
            ),
            node(
                2,
                PhysicalASAPOperatorPayload::NonASAP(NonASAPOp::Limit {
                    n: Some(Slot::Value(1)),
                    offset: 0,
                    partition_by: GroupKeys::none(),
                    child: 1,
                }),
            ),
        ],
        edges: vec![edge(0, 1), edge(1, 2)],
        roots: vec![2],
        scalar_roots: vec![],
    };
    let compiled = asap_executor::physical_planner::compile(&dag, &[], &[2]).unwrap();
    assert_eq!(compiled.row_source(2), Some(0));
    assert_eq!(compiled.operator_name(2), Some("Limit"));
    let expected = vec![Value::Utf8("api".into()), Value::Float64(9.)];
    let store = with_table(
        Default::default(),
        "grouped",
        &input,
        vec![
            vec![Value::Utf8("worker".into()), Value::Float64(2.)],
            expected.clone(),
        ],
    );
    let physical = compiled.instantiate(Arc::new(store)).unwrap();
    let mut stream = physical
        .execute(&[2], RunContext::new(query(), Limits::default()).unwrap())
        .unwrap()
        .remove(0);
    let rows = block_on(async {
        let mut rows = vec![];
        while let Some(batch) = stream.next().await {
            rows.extend(batch.unwrap().to_rows());
        }
        rows
    });
    assert_eq!(rows.len(), 1);
    assert!(matches!(&rows[0][0], Value::Utf8(label) if label.as_ref() == "api"));
    assert!(matches!(rows[0][1], Value::Float64(9.)));
}

// A certified candidate set must have authoritative values for every key, including after recovery.
#[test]
fn certified_pruning_rejects_missing_authoritative_values_after_recovery() {
    use asap_executor::physical_planner::{compile_node, CompiledPhysicalDAG};
    use planner_types::ir::properties::*;
    use planner_types::ir::schema::*;

    use planner_types::ir::operator::JoinKind;
    use planner_types::ir::scalar::CompareOpKind;
    let schema = schema(&[("key", DataType::Utf8, false)]);
    for certified in [false, true] {
        let node = PhysicalASAPDAGNode {
            id: 2,
            output_schema: (*schema).clone(),
            output_state: ExecutionDataState::QUERY_ROWS,
            lifetime: Default::default(),
            parameters: None,
            retention_ms: None,
            payload: PhysicalASAPOperatorPayload::NonASAP(planner_types::ir::NonASAPOp::Join {
                kind: JoinKind::Semi,
                pred: planner_types::ir::Predicate(planner_types::ir::ScalarExpr::Compare {
                    semantics: planner_types::ir::ExprSemantics::Sql,
                    left: Box::new(planner_types::ir::ScalarExpr::Column(0)),
                    op: CompareOpKind::Eq,
                    right: Box::new(planner_types::ir::ScalarExpr::Column(1)),
                }),
                left: 0,
                right: 1,
            }),
            selected_physical_candidate: None,
            view_coverage: None,
        };
        let join = if certified {
            Operator::certified_semi_join(schema.clone(), schema.clone(), vec![(0, 0)]).unwrap()
        } else {
            compile_node(&node, &[schema.clone(), schema.clone()], true).unwrap()
        };
        // Each side is a leaf holding its keys.
        let plan = |left: Vec<&str>, right: Vec<&str>| {
            let source = |keys: Vec<&str>| {
                let batch = Batch::try_new(
                    schema.clone(),
                    keys.into_iter()
                        .map(|k| vec![Value::Utf8(k.into())])
                        .collect(),
                )
                .unwrap();
                Operator::source(schema.clone(), vec![batch]).unwrap()
            };
            CompiledPhysicalDAG::from_operators(
                [
                    (0, (vec![], source(left))),
                    (1, (vec![], source(right))),
                    (2, (vec![0, 1], join.clone())),
                ]
                .into(),
                vec![2],
            )
            .unwrap()
        };
        assert_eq!(
            plan(vec![], vec![]).certified_pruning_keys(2),
            certified.then_some(&[(0, 0)][..])
        );
        for complete in [false, true] {
            let dag = plan(
                vec!["a"],
                if complete {
                    vec!["a"]
                } else {
                    vec!["a", "missing"]
                },
            );
            let bound = dag
                .instantiate(Arc::new(InMemoryDataStore::default()))
                .unwrap();
            let result = block_on(async {
                let mut stream = bound
                    .execute(
                        dag.roots(),
                        RunContext::new(query(), Limits::default()).unwrap(),
                    )
                    .unwrap()
                    .remove(0);
                let mut rows = vec![];
                while let Some(batch) = stream.next().await {
                    rows.extend(batch?.to_rows().iter().cloned());
                }
                Ok::<_, asap_executor::Error>(rows)
            });
            if certified && !complete {
                assert!(result
                    .unwrap_err()
                    .to_string()
                    .contains("no authoritative value"));
            } else {
                let rows = result.unwrap();
                assert_eq!(rows.len(), 1);
                assert!(matches!(&rows[0][0], Value::Utf8(key) if key.as_ref() == "a"));
            }
        }
    }
}

// Precompute arithmetic must match population/window identities, never zip arrival order.
#[test]
fn compiled_ingestion_binary_preserves_alignment_and_rejects_missing_updates() {
    use asap_executor::physical_planner::{compile_node, CompiledPhysicalDAG};
    use planner_types::ir::properties::*;
    use planner_types::ir::schema::*;

    use planner_types::ir::operator::BinaryOpKind;
    use planner_types::ir::scalar::ArithmeticOpKind;
    let input = schema(&[
        ("population", DataType::Utf8, false),
        ("time", DataType::Timestamp, false),
        ("value", DataType::Float64, false),
    ]);
    let node = PhysicalASAPDAGNode {
        id: 2,
        output_schema: (*input).clone(),
        output_state: ExecutionDataState::INGESTION_ROWS,
        lifetime: Default::default(),
        parameters: None,
        retention_ms: None,
        payload: PhysicalASAPOperatorPayload::NonASAP(planner_types::ir::NonASAPOp::BinaryOp {
            operator: BinaryOperator {
                kind: BinaryOpKind::Arithmetic(ArithmeticOpKind::Sub),
                vector_match: None,
                checked_relative_division: false,
                checked_finite_division: false,
            },
            return_bool: false,
            lhs: 0,
            rhs: 1,
        }),
        selected_physical_candidate: None,
        view_coverage: None,
    };
    let binary = compile_node(&node, &[input.clone(), input.clone()], false).unwrap();
    for (right, expected) in [
        (vec![("b", 2, 3.), ("a", 1, 2.)], Some(vec![8., 17.])),
        (vec![("b", 2, 3.)], None),
        (vec![("a", 1, 2.), ("a", 1, 2.)], None),
        (vec![("a", 2, 2.), ("b", 1, 3.)], None),
        (vec![("a", 1, f64::NAN), ("b", 2, 3.)], None),
    ] {
        // Each side is a leaf holding its `(population, time, value)` rows.
        let mut operators = [vec![("a", 1, 10.), ("b", 2, 20.)], right]
            .into_iter()
            .enumerate()
            .map(|(i, rows)| {
                let rows = rows
                    .into_iter()
                    .map(|(group, time, value)| {
                        vec![
                            Value::Utf8(group.into()),
                            Value::Timestamp(time),
                            Value::Float64(value),
                        ]
                    })
                    .collect();
                let batch = Batch::try_new(input.clone(), rows).unwrap();
                (
                    i as u64,
                    (
                        vec![],
                        Operator::source(input.clone(), vec![batch]).unwrap(),
                    ),
                )
            })
            .collect::<std::collections::BTreeMap<_, _>>();
        operators.insert(2, (vec![0, 1], binary.clone()));
        let program = CompiledPhysicalDAG::from_operators(operators, vec![2]).unwrap();
        let dag = program
            .instantiate(Arc::new(InMemoryDataStore::default()))
            .unwrap();
        let result = block_on(async {
            let mut stream = dag
                .execute(
                    program.roots(),
                    RunContext::new(query(), Limits::default()).unwrap(),
                )
                .unwrap()
                .remove(0);
            let mut rows = Vec::new();
            while let Some(batch) = stream.next().await {
                rows.extend(batch?.to_rows().iter().cloned());
            }
            Ok::<_, asap_executor::Error>(rows)
        });
        match expected {
            Some(values) => assert_eq!(floats(&result.unwrap(), 2), values),
            None => assert!(result.is_err()),
        }
    }
}
