//! Tests 1 and 2 of #975 decision 6: the executor's support declaration
//! agrees with the two layers on either side of it.
//!
//! Three kinds of capability knowledge describe a summary:
//!
//! 1. **Semantic facts** (`asap-types`): what a summary answers whoever
//!    implements it, `SummaryTypeCapability::of`, whose sketch rows are
//!    `asap_sketchlib`'s.
//! 2. **The support declaration** (this crate):
//!    [`supported_summary_families`], what this executor says it builds and
//!    reads, which a deployment passes to the planner.
//! 3. **The implementation** (this crate): the factory's kernels and the
//!    summary operators.
//!
//! Test 1 checks declaration ⊆ semantics: the planner, trusting the
//! declaration, never offers a readout the summary cannot answer. Test 2
//! checks declaration ⊆ implementation: every declared readout builds,
//! updates and evaluates, through the factory and through a compiled plan.
//!
//! Adding a summary or a readout to the declaration needs no change here,
//! except a statistic for a new [`StatisticKind`] in [`statistic`] and, for
//! a new kind of update, a case in [`update_of`].

use asap_executor::factory::create_planner_accumulator;
use asap_executor::physical_planner::compile;
use asap_executor::runtime::{Limits, RunContext, Scope};
use asap_executor::sources::InMemoryDataStore;
use asap_executor::summary_kernels::weighted_frequency::WeightedFrequency;
use asap_executor::supported_summary_families;
use asap_executor::values::Value;
use asap_executor::Batch;
use futures::{executor::block_on, StreamExt};
use planner_types::ir::operator::{Reduction, Source};
use planner_types::ir::scalar::ColumnRef;
use planner_types::ir::schema::{DataType, Field, FieldDataType, Schema};
use planner_types::ir::{ASAPOp, NonASAPOp, Operator, OperatorNode, QueryRoot};
use planner_types::ir::{Slot, TimeRangeKind};
use planner_types::summary_type::{
    parameter_list, ReadoutValue, SketchAlgorithm, SketchParams, SketchStatistic, StatisticKind,
    SummaryInputExpr, SummaryTypeCapability, SummaryUpdate,
};
use std::sync::Arc;
use std::time::Duration;

/// A statistic of kind `readout`, as the planner asks for it.
fn statistic(readout: StatisticKind) -> SketchStatistic {
    match readout {
        StatisticKind::Total => SketchStatistic::PointCount {
            key: ColumnRef::SampleValue,
            value: None,
        },
        StatisticKind::ItemFrequency => SketchStatistic::PointCount {
            key: ColumnRef::Named("item".into()),
            value: Some("a".into()),
        },
        StatisticKind::Quantile => SketchStatistic::Quantile { q: 0.5 },
        StatisticKind::Distinct => SketchStatistic::Cardinality,
        StatisticKind::FrequencyL2 => SketchStatistic::FrequencyL2,
        StatisticKind::FrequencyEntropy => SketchStatistic::FrequencyEntropy,
        StatisticKind::TopK => SketchStatistic::TopK { k: 2 },
        other => panic!("declared readout {other:?} has no statistic here: add one"),
    }
}

/// The update the planner gives a build of `algorithm` over `items`
/// (`item`, Utf8) and `value` (Float64): a frequency sketch counts each
/// item once, a distinct count reads the item, a quantile sketch the value.
fn update_of(algorithm: SketchAlgorithm) -> SummaryUpdate {
    use SketchAlgorithm as A;
    let item = || SummaryInputExpr::Column(ColumnRef::Named("item".into()));
    match algorithm {
        A::CountMinSketch | A::CountMinSketchWithHeap | A::CountSketchWithHeap | A::UnivMon => {
            SummaryUpdate {
                item: Some(item()),
                weight: SummaryInputExpr::Constant(1.0),
            }
        }
        A::HLL | A::KMV => SummaryUpdate::column(ColumnRef::Named("item".into())),
        A::KLL | A::DDSketch => SummaryUpdate::column(ColumnRef::Named("value".into())),
        other => panic!("declared summary {other:?} has no update here: add one"),
    }
}

/// The listed θs of `algorithm` checked: the smallest, and the largest
/// when its state is small enough to build in a test (at most 10⁷
/// counters). The lists ascend in size.
fn checked_parameters(algorithm: SketchAlgorithm) -> Vec<&'static SketchParams> {
    let list = parameter_list(algorithm);
    let first = list
        .first()
        .unwrap_or_else(|| panic!("{algorithm:?} is declared but lists no θ"));
    let mut checked = vec![first];
    let last = list.last().expect("a first θ");
    let counters = match last {
        SketchParams::Cms { width, depth }
        | SketchParams::CountSketch { width, depth }
        | SketchParams::CmsWithHeap { width, depth, .. }
        | SketchParams::CountSketchWithHeap { width, depth, .. } => {
            u64::from(*width) * u64::from(*depth)
        }
        SketchParams::UnivMon {
            sketch_rows,
            sketch_cols,
            layers,
            ..
        } => u64::from(*sketch_rows) * u64::from(*sketch_cols) * u64::from(*layers),
        _ => 0,
    };
    if last != first && counters <= 10_000_000 {
        checked.push(last);
    }
    checked
}

/// Items `a` ×3, `b` ×2, `c` ×1, with values 1..=6.
fn rows() -> Vec<(&'static str, f64)> {
    vec![
        ("a", 1.0),
        ("a", 2.0),
        ("b", 3.0),
        ("a", 4.0),
        ("b", 5.0),
        ("c", 6.0),
    ]
}

// Test 1: declaration ⊆ semantics. Every readout the executor declares for
// a summary is one the capability table says that summary answers, so the
// planner never offers a readout the summary cannot give.
#[test]
fn every_declared_readout_is_one_the_summary_answers() {
    let declared = supported_summary_families();
    assert!(!declared.is_empty());
    for supported in &declared {
        let family = FieldDataType::Sketch(supported.summary_type);
        let capability = SummaryTypeCapability::of(&family);
        assert!(
            !supported.readouts.is_empty(),
            "{:?} is declared with no readout",
            supported.summary_type
        );
        for readout in &supported.readouts {
            assert!(
                capability.answers(&statistic(*readout)),
                "{:?} declares {readout:?}, which the capability table does not list",
                supported.summary_type
            );
        }
    }
    // Each summary is declared once.
    for (i, supported) in declared.iter().enumerate() {
        assert!(
            declared[..i]
                .iter()
                .all(|other| other.summary_type != supported.summary_type),
            "{:?} is declared twice",
            supported.summary_type
        );
    }
}

/// `readout` from a state the factory built for `algorithm` with
/// `parameters` and updated with [`rows`].
fn factory_readout(
    algorithm: SketchAlgorithm,
    parameters: &SketchParams,
    readout: StatisticKind,
) -> Result<f64, String> {
    let family = FieldDataType::Sketch(algorithm);
    let update = update_of(algorithm);
    let mut updater = create_planner_accumulator(&family, Some(parameters), &update)?;
    for (t, (item, value)) in rows().into_iter().enumerate() {
        let reads_item = update.item.is_some()
            || update.weight == SummaryInputExpr::Column(ColumnRef::Named("item".into()));
        if updater.is_keyed() {
            updater.update_keyed(&[item.to_string()], 1.0, t as i64)?;
        } else if reads_item {
            // A distinct count, or an unkeyed frequency sketch (UnivMon)
            // counting each item once: the item is the updated value.
            updater.update_value(&Value::Utf8(item.into()), t as i64)?;
        } else {
            updater.update_single(value, t as i64)?;
        }
    }
    let state = updater.snapshot_accumulator();
    if readout == StatisticKind::TopK {
        // Top-k is read by the keyed evaluation from the heap's entries.
        let heap = state
            .as_any()
            .downcast_ref::<WeightedFrequency>()
            .ok_or("a top-k summary is a weighted-frequency state")?;
        let rows = heap.rows(1);
        return match rows.as_slice() {
            [row] if matches!(&row[0], Value::Utf8(item) if &**item == "a") => match row.last() {
                Some(Value::Float64(count)) => Ok(*count),
                other => Err(format!("top-k count {other:?}")),
            },
            other => Err(format!("top-1 is not `a`: {other:?}")),
        };
    }
    state
        .estimate(&statistic(readout))
        .map_err(|error| error.to_string())
}

/// The value a correct `readout` of [`rows`] is near, and how far off a
/// sketch with the smallest θ may be for these six rows.
fn expected(readout: StatisticKind) -> (f64, f64) {
    match readout {
        StatisticKind::Total => (6.0, 0.0),
        StatisticKind::Quantile => (3.5, 1.0),
        StatisticKind::Distinct => (3.0, 0.1),
        // ‖(3, 2, 1)‖₂ = √14.
        StatisticKind::FrequencyL2 => (14f64.sqrt(), 0.1),
        // −Σ p log₂ p over (1/2, 1/3, 1/6).
        StatisticKind::FrequencyEntropy => (
            -[0.5f64, 1.0 / 3.0, 1.0 / 6.0]
                .iter()
                .map(|p| p * p.log2())
                .sum::<f64>(),
            0.05,
        ),
        // `a`'s count.
        StatisticKind::TopK => (3.0, 0.0),
        other => panic!("no expected value for {other:?}"),
    }
}

// Test 2a: declaration ⊆ implementation, at the factory. For every
// declared summary and readout, the factory builds the accumulator (with
// the smallest and the largest listed θ), takes six rows and evaluates the
// readout without error. The value is checked with the last θ checked: a
// list made for several statistics may start with a θ sized for another
// one (UnivMon's first θ keeps a heap of one item, for an L2 norm, and
// reads a distinct count of 1).
#[test]
fn every_declared_readout_builds_updates_and_evaluates_through_the_factory() {
    for supported in supported_summary_families() {
        let algorithm = supported.summary_type;
        for readout in &supported.readouts {
            let mut found = f64::NAN;
            for parameters in checked_parameters(algorithm) {
                found = factory_readout(algorithm, parameters, *readout).unwrap_or_else(|error| {
                    panic!("{algorithm:?} {parameters:?} {readout:?}: {error}")
                });
                assert!(
                    found.is_finite(),
                    "{algorithm:?} {parameters:?} {readout:?}"
                );
            }
            let (exact, slack) = expected(*readout);
            assert!(
                (found - exact).abs() <= slack,
                "{algorithm:?} {readout:?}: {found}, expected {exact} ± {slack}"
            );
        }
    }
}

/// The build a compiled readout reads.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Shape {
    /// `SELECT readout(…) FROM t`: one state over every row.
    Global,
    /// `… GROUP BY g`, every row in the one group `x`.
    Grouped,
    /// A per-series build (PromQL `…_over_time`) of the one series `s`,
    /// over its samples' values: the readout is a series sample.
    PerEntity,
}

impl Shape {
    /// What the readout's value becomes, which types it.
    fn readout_value(self) -> ReadoutValue {
        match self {
            Shape::Global | Shape::Grouped => ReadoutValue::Column,
            Shape::PerEntity => ReadoutValue::SeriesSample,
        }
    }
}

/// The table `t` of [`rows`]: `item` (Utf8), `value` (Float64) and the
/// group `g` (Utf8, always `x`); or, per entity, the series `s` of the
/// samples `series` (Utf8), `ts` (Timestamp), `value` (Float64), whose
/// values are the rows' items as numbers (`a` 1, `b` 2, `c` 3).
fn table_schema(shape: Shape) -> Schema {
    match shape {
        Shape::Global | Shape::Grouped => Schema::new(vec![
            Field::plain("item", DataType::Utf8, false),
            Field::plain("value", DataType::Float64, false),
            Field::plain("g", DataType::Utf8, false),
        ]),
        Shape::PerEntity => Schema {
            closed: true,
            ..Schema::with_time_index(
                vec![
                    Field::plain("series", DataType::Utf8, false),
                    Field::plain("ts", DataType::Timestamp, false),
                    Field::plain("value", DataType::Float64, false),
                ],
                1,
                vec![],
            )
        },
    }
}

/// [`rows`] as rows of [`table_schema`].
fn table_rows(shape: Shape) -> Vec<Vec<Value>> {
    rows()
        .into_iter()
        .enumerate()
        .map(|(t, (item, value))| match shape {
            Shape::Global | Shape::Grouped => vec![
                Value::Utf8(item.into()),
                Value::Float64(value),
                Value::Utf8("x".into()),
            ],
            Shape::PerEntity => vec![
                Value::Utf8("s".into()),
                Value::Timestamp((t as i64 + 1) * 1_000),
                Value::Float64(f64::from(item.as_bytes()[0] - b'a' + 1)),
            ],
        })
        .collect()
}

/// `readout(summary(update))` over [`rows`] as `shape`, compiled with θ
/// `parameters` and run: the value column's type and the one output row.
fn compiled_readout(
    algorithm: SketchAlgorithm,
    parameters: &SketchParams,
    readout: StatisticKind,
    shape: Shape,
) -> Result<(DataType, Vec<Value>), String> {
    compiled_readout_declared(algorithm, parameters, readout, shape, None)
}

/// [`compiled_readout`], with the estimate's value column declared
/// `declared` in the plan when given (a hand-edited plan).
fn compiled_readout_declared(
    algorithm: SketchAlgorithm,
    parameters: &SketchParams,
    readout: StatisticKind,
    shape: Shape,
    declared: Option<DataType>,
) -> Result<(DataType, Vec<Value>), String> {
    let table = Source::Table {
        table_ref: "t".into(),
    };
    let node = |operator| OperatorNode::new_shared(operator).map_err(|e| e.to_string());
    let scan = node(Operator::NonASAP(NonASAPOp::Scan {
        source: table.clone(),
        predicates: vec![],
        schema: table_schema(shape),
    }))?;
    let (child, update, reduction) = match shape {
        Shape::Global => (scan, update_of(algorithm), Reduction::by(vec![])),
        Shape::Grouped => (scan, update_of(algorithm), Reduction::by(vec![2])),
        Shape::PerEntity => (
            node(Operator::NonASAP(NonASAPOp::TimeRange {
                range: Slot::Value(Duration::from_millis(10_000)),
                kind: TimeRangeKind::Range,
                child: scan,
            }))?,
            SummaryUpdate::column(ColumnRef::Named("value".into())),
            Reduction::PerEntity,
        ),
    };
    let state = node(Operator::ASAP(ASAPOp::SummaryAgg {
        child,
        summary_type: FieldDataType::Sketch(algorithm),
        input: update,
        reduction,
        filter: None,
    }))?;
    let estimate = node(Operator::ASAP(ASAPOp::SummaryEstimate {
        summary_input: state,
        query: statistic(readout),
    }))?;
    let (mut dag, nodes) =
        planner_types::test_support::forwarders::physical_asap_dag_at_query_time_with_node_ids(&[
            QueryRoot::Operator(estimate.clone()),
        ])
        .map_err(|e| e.to_string())?;
    asap_executor::physical_planner::test_support::set_build_parameters(
        &mut dag.nodes,
        Some(parameters),
    );
    let root = nodes
        .iter()
        .position(|n| std::rc::Rc::ptr_eq(n, &estimate))
        .expect("the root is exported") as u64;
    if let Some(declared) = declared {
        let node = dag
            .nodes
            .iter_mut()
            .find(|node| node.id as u64 == root)
            .expect("the root node");
        node.output_schema
            .fields
            .last_mut()
            .expect("a value column")
            .dtype = FieldDataType::Plain(declared);
    }
    let compiled = compile(&dag, &[], &[root]).map_err(|e| e.to_string())?;
    let value_type = match estimate.schema.fields.last().map(|f| &f.dtype) {
        Some(FieldDataType::Plain(dtype)) => dtype.clone(),
        other => return Err(format!("estimate value column {other:?}")),
    };
    let schema = Arc::new(table_schema(shape));
    let batch = Batch::try_new(schema.clone(), table_rows(shape)).map_err(|e| e.to_string())?;
    let store = InMemoryDataStore::default()
        .with_raw_data(table, schema, vec![batch])
        .map_err(|e| e.to_string())?;
    let bound = compiled
        .instantiate(Arc::new(store))
        .map_err(|e| e.to_string())?;
    let context = RunContext::new(
        Scope::Query {
            evaluation_time_ms: 10_000,
        },
        Limits::default(),
    )
    .map_err(|e| e.to_string())?;
    let rows = block_on(async {
        let mut stream = bound.execute(&[root], context)?.remove(0);
        let mut rows = Vec::new();
        while let Some(batch) = stream.next().await {
            rows.extend(batch?.to_rows());
        }
        Ok::<_, asap_executor::Error>(rows)
    })
    .map_err(|e| e.to_string())?;
    // Top-k answers one row per kept item, the best first.
    let row = rows
        .into_iter()
        .next()
        .ok_or_else(|| "no output row".to_string())?;
    Ok((value_type, row))
}

/// Declared readouts whose compiled plan does not bind today, each with
/// the reason; [`declared_readouts_that_do_not_bind_yet`] checks them.
/// Empty: UnivMon's `Total` (#979) binds since each readout's output type
/// is defined once (`SketchStatistic::output_type`).
const BINDING_GAPS: &[(SketchAlgorithm, StatisticKind, &str)] = &[];

/// [`compiled_readout`] of `readout` as `shape` with every checked θ: the
/// Planner's type of its value is the statistic's `output_type`, and the
/// value it runs to is of that type; for a global or grouped build, the
/// value with the last θ is near the exact one.
fn check_compiled(algorithm: SketchAlgorithm, readout: StatisticKind, shape: Shape) {
    // A top-k is a keyed evaluation: its rows' types are the IR's top-k
    // schema, which the executor takes as given.
    let expected_type = match readout {
        StatisticKind::TopK => DataType::Float64,
        _ => statistic(readout).output_type(shape.readout_value()),
    };
    let mut found = f64::NAN;
    for parameters in checked_parameters(algorithm) {
        let (value_type, row) = compiled_readout(algorithm, parameters, readout, shape)
            .unwrap_or_else(|error| {
                panic!("{algorithm:?} {parameters:?} {readout:?} {shape:?}: {error}")
            });
        assert_eq!(
            value_type, expected_type,
            "{algorithm:?} {readout:?} {shape:?}"
        );
        found = match (row.last(), &expected_type) {
            (Some(Value::Float64(found)), DataType::Float64) => *found,
            (Some(Value::Int64(found)), DataType::Int64) => *found as f64,
            _ => panic!("{algorithm:?} {readout:?} {shape:?}: {row:?} is not {expected_type:?}"),
        };
    }
    if shape == Shape::PerEntity {
        // Six samples per series; the other readouts read the values.
        if readout == StatisticKind::Total {
            assert_eq!(found, 6.0, "{algorithm:?} per-entity total");
        }
        return;
    }
    let (exact, slack) = expected(readout);
    assert!(
        (found - exact).abs() <= slack,
        "{algorithm:?} {readout:?} {shape:?}: {found}, expected {exact} ± {slack}"
    );
}

// Test 2b: declaration ⊆ implementation, through a compiled plan. For every
// declared summary and readout, the plan the planner would hand over
// (`SummaryAgg` then `SummaryEstimate`) binds over a global and a grouped
// build, and over a per-series build for a readout of values; it runs
// over six rows, its value is of the type the statistic's `output_type`
// gives for that build, and a global or grouped one is near the exact
// value. The pairs in [`BINDING_GAPS`] are checked by the test below.
#[test]
fn every_declared_readout_binds_and_runs_as_a_compiled_plan() {
    for supported in supported_summary_families() {
        let algorithm = supported.summary_type;
        for readout in &supported.readouts {
            if BINDING_GAPS
                .iter()
                .any(|(gap, kind, _)| *gap == algorithm && kind == readout)
            {
                continue;
            }
            for shape in shapes(algorithm, *readout) {
                check_compiled(algorithm, *readout, shape);
            }
        }
    }
}

/// The builds a readout of `algorithm` is checked over. A per-series build
/// updates its state with the samples' values; a Count-Min (and a top-k's
/// heap) counts items, which it does not have. UnivMon's `Total` is the
/// per-series count.
fn shapes(algorithm: SketchAlgorithm, readout: StatisticKind) -> Vec<Shape> {
    match (algorithm, readout) {
        (SketchAlgorithm::CountMinSketch, _) | (_, StatisticKind::TopK) => {
            vec![Shape::Global, Shape::Grouped]
        }
        _ => vec![Shape::Global, Shape::Grouped, Shape::PerEntity],
    }
}

// The declared readouts listed in `BINDING_GAPS` bind and run as compiled
// plans. While the list holds a gap, this test is ignored with its issue;
// the list is empty now.
#[test]
fn declared_readouts_that_do_not_bind_yet() {
    for (algorithm, readout, _) in BINDING_GAPS {
        for shape in shapes(*algorithm, *readout) {
            check_compiled(*algorithm, *readout, shape);
        }
    }
}

// A plan whose estimate declares a type its statistic's `output_type` does
// not give for its build (a hand-edited plan) does not compile: a global
// count declared Float64 or Utf8.
#[test]
fn a_count_declared_another_type_does_not_compile() {
    let parameters = checked_parameters(SketchAlgorithm::UnivMon)[0];
    for declared in [DataType::Float64, DataType::Utf8] {
        let error = compiled_readout_declared(
            SketchAlgorithm::UnivMon,
            parameters,
            StatisticKind::Total,
            Shape::Global,
            Some(declared.clone()),
        )
        .err()
        .unwrap_or_else(|| panic!("a count declared {declared:?} compiled"));
        assert!(error.contains("native output type differs"), "{error}");
    }
}

// `count without (host)` over a UnivMon per series keeps a computed series
// identity but is a grouped build, not a per-series one, so its count is an
// Int64 column. Then, as PromQL lowers `count without (host) (…) * 1.5 >
// 3.5`, the product reads it cast to Float64 and is compared with a float:
// compiled and run, job `a` counts 3 samples (4.5, kept) and `b` 2 (3.0,
// dropped).
#[test]
fn a_grouped_promql_count_is_int64_and_takes_float_arithmetic() {
    use planner_types::ir::operator::GroupKeys;
    use planner_types::ir::scalar::{ArithmeticOpKind, CompareOpKind, ScalarValue};
    use planner_types::ir::schema::PROMQL_SERIES_IDENTITY;
    use planner_types::ir::{ExprSemantics, Predicate, ProjectItem, ScalarExpr};
    let schema = Schema {
        closed: true,
        ..Schema::with_time_index(
            vec![
                Field::plain("job", DataType::Utf8, false),
                Field::plain("host", DataType::Utf8, false),
                Field::plain("ts", DataType::Timestamp, false),
                Field::plain("value", DataType::Float64, false),
                Field::plain(PROMQL_SERIES_IDENTITY, DataType::Utf8, false),
            ],
            2,
            vec![],
        )
    };
    let samples = [
        ("a", "h1", 1.0),
        ("a", "h1", 2.0),
        ("a", "h2", 3.0),
        ("b", "h1", 1.0),
        ("b", "h2", 1.0),
    ];
    let table = Source::Table {
        table_ref: "m".into(),
    };
    let node = |operator| OperatorNode::new_shared(operator).unwrap_or_else(|e| panic!("{e}"));
    let scan = node(Operator::NonASAP(NonASAPOp::Scan {
        source: table.clone(),
        predicates: vec![],
        schema: schema.clone(),
    }));
    let range = node(Operator::NonASAP(NonASAPOp::TimeRange {
        range: Slot::Value(Duration::from_millis(10_000)),
        kind: TimeRangeKind::Range,
        child: scan,
    }));
    let state = node(Operator::ASAP(ASAPOp::SummaryAgg {
        child: range,
        summary_type: FieldDataType::Sketch(SketchAlgorithm::UnivMon),
        input: SummaryUpdate {
            item: Some(SummaryInputExpr::Column(ColumnRef::Named("value".into()))),
            weight: SummaryInputExpr::Constant(1.0),
        },
        reduction: Reduction::Reduce(GroupKeys::without(vec![1])),
        filter: None,
    }));
    let count = node(Operator::ASAP(ASAPOp::SummaryEstimate {
        summary_input: state,
        query: statistic(StatisticKind::Total),
    }));
    let value = count
        .schema
        .fields
        .iter()
        .position(|field| field.is_plain() && field.name == "count")
        .expect("the count column");
    assert_eq!(
        count.schema.fields[value].dtype,
        FieldDataType::Plain(DataType::Int64),
        "a grouped build's count is a column value"
    );
    let scaled = node(Operator::NonASAP(NonASAPOp::Project {
        cols: (0..count.schema.fields.len())
            .map(|i| ProjectItem {
                alias: Some(count.schema.fields[i].name.clone()),
                expr: match i == value {
                    true => ScalarExpr::Arithmetic {
                        op: ArithmeticOpKind::Mul,
                        left: Box::new(ScalarExpr::Cast {
                            expr: Box::new(ScalarExpr::Column(i)),
                            to: DataType::Float64,
                            try_cast: false,
                        }),
                        right: Box::new(ScalarExpr::Literal(ScalarValue::Float64(1.5))),
                        semantics: ExprSemantics::Promql,
                    },
                    false => ScalarExpr::Column(i),
                },
            })
            .collect(),
        child: count,
    }));
    let kept = node(Operator::NonASAP(NonASAPOp::Filter {
        pred: Predicate(ScalarExpr::Compare {
            left: Box::new(ScalarExpr::Column(value)),
            op: CompareOpKind::Gt,
            right: Box::new(ScalarExpr::Literal(ScalarValue::Float64(3.5))),
            semantics: ExprSemantics::Promql,
        }),
        child: scaled,
    }));
    let (mut dag, nodes) =
        planner_types::test_support::forwarders::physical_asap_dag_at_query_time_with_node_ids(&[
            QueryRoot::Operator(kept.clone()),
        ])
        .unwrap();
    asap_executor::physical_planner::test_support::set_build_parameters(
        &mut dag.nodes,
        Some(checked_parameters(SketchAlgorithm::UnivMon).last().unwrap()),
    );
    let root = nodes
        .iter()
        .position(|n| std::rc::Rc::ptr_eq(n, &kept))
        .expect("the root is exported") as u64;
    let compiled = compile(&dag, &[], &[root]).unwrap_or_else(|e| panic!("compile: {e}"));
    let schema = Arc::new(schema);
    let rows = samples
        .iter()
        .enumerate()
        .map(|(t, (job, host, value))| {
            vec![
                Value::Utf8((*job).into()),
                Value::Utf8((*host).into()),
                Value::Timestamp((t as i64 + 1) * 1_000),
                Value::Float64(*value),
                Value::Utf8(format!("{{\"job\":\"{job}\",\"host\":\"{host}\"}}").into()),
            ]
        })
        .collect();
    let batch = Batch::try_new(schema.clone(), rows).unwrap();
    let store = InMemoryDataStore::default()
        .with_raw_data(table, schema, vec![batch])
        .unwrap();
    let bound = compiled.instantiate(Arc::new(store)).unwrap();
    let context = RunContext::new(
        Scope::Query {
            evaluation_time_ms: 10_000,
        },
        Limits::default(),
    )
    .unwrap();
    let rows = block_on(async {
        let mut stream = bound.execute(&[root], context)?.remove(0);
        let mut rows = Vec::new();
        while let Some(batch) = stream.next().await {
            rows.extend(batch?.to_rows());
        }
        Ok::<_, asap_executor::Error>(rows)
    })
    .unwrap_or_else(|e| panic!("run: {e}"));
    let values: Vec<f64> = rows
        .iter()
        .map(|row| match &row[value] {
            Value::Float64(scaled) => *scaled,
            other => panic!("a Float64 product, got {other:?}"),
        })
        .collect();
    assert_eq!(values, [4.5], "{rows:?}");
}
