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
use planner_types::summary_type::{
    parameter_list, SketchAlgorithm, SketchParams, SketchStatistic, StatisticKind,
    SummaryInputExpr, SummaryTypeCapability, SummaryUpdate,
};
use std::sync::Arc;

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

/// The table `t` of [`rows`]: `item` (Utf8) and `value` (Float64).
fn table_schema() -> Schema {
    Schema::new(vec![
        Field::plain("item", DataType::Utf8, false),
        Field::plain("value", DataType::Float64, false),
    ])
}

/// `SELECT readout(summary(update)) FROM t`, compiled and run over [`rows`]
/// with θ `parameters`: the one output row.
fn compiled_readout(
    algorithm: SketchAlgorithm,
    parameters: &SketchParams,
    readout: StatisticKind,
) -> Result<Vec<Value>, String> {
    let table = Source::Table {
        table_ref: "t".into(),
    };
    let node = |operator| OperatorNode::new_shared(operator).map_err(|e| e.to_string());
    let scan = node(Operator::NonASAP(NonASAPOp::Scan {
        source: table.clone(),
        predicates: vec![],
        schema: table_schema(),
    }))?;
    let state = node(Operator::ASAP(ASAPOp::SummaryAgg {
        child: scan,
        summary_type: FieldDataType::Sketch(algorithm),
        input: update_of(algorithm),
        reduction: Reduction::by(vec![]),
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
    let compiled = compile(&dag, &[], &[root]).map_err(|e| e.to_string())?;
    let schema = Arc::new(table_schema());
    let batch = Batch::try_new(
        schema.clone(),
        rows()
            .into_iter()
            .map(|(item, value)| vec![Value::Utf8(item.into()), Value::Float64(value)])
            .collect(),
    )
    .map_err(|e| e.to_string())?;
    let store = InMemoryDataStore::default()
        .with_raw_data(table, schema, vec![batch])
        .map_err(|e| e.to_string())?;
    let bound = compiled
        .instantiate(Arc::new(store))
        .map_err(|e| e.to_string())?;
    let context = RunContext::new(
        Scope::Query {
            evaluation_time_ms: 0,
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
    rows.into_iter()
        .next()
        .ok_or_else(|| "no output row".to_string())
}

/// Declared readouts whose compiled plan does not bind today, each with
/// the reason; [`declared_readouts_that_do_not_bind_yet`] checks them.
const BINDING_GAPS: &[(SketchAlgorithm, StatisticKind, &str)] = &[(
    SketchAlgorithm::UnivMon,
    StatisticKind::Total,
    "the IR types a total (`PointCount` without a value) of a grouped build as \
     Int64, while the executor's evaluation returns Int64 only for Count-Min \
     (`integral_count`) and Float64 for UnivMon, so binding fails with \
     \"native output type differs from Planner output\" (#979)",
)];

/// [`compiled_readout`] of `readout` with every checked θ, its value
/// checked with the last.
fn check_compiled(algorithm: SketchAlgorithm, readout: StatisticKind) {
    let mut found = f64::NAN;
    for parameters in checked_parameters(algorithm) {
        let row = compiled_readout(algorithm, parameters, readout)
            .unwrap_or_else(|error| panic!("{algorithm:?} {parameters:?} {readout:?}: {error}"));
        found = match row.last() {
            Some(Value::Float64(found)) => *found,
            // A count, or a SQL distinct count.
            Some(Value::Int64(found)) => *found as f64,
            _ => panic!("{algorithm:?} {readout:?}: {row:?}"),
        };
    }
    let (exact, slack) = expected(readout);
    assert!(
        (found - exact).abs() <= slack,
        "{algorithm:?} {readout:?}: {found}, expected {exact} ± {slack}"
    );
}

// Test 2b: declaration ⊆ implementation, through a compiled plan. For every
// declared summary and readout, the plan the planner would hand over
// (`SummaryAgg` then `SummaryEstimate`) binds, runs over six rows, and
// answers near the exact value: the operators and the bind-time checks
// accept what the declaration claims. The pairs in [`BINDING_GAPS`] are
// checked by the ignored test below.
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
            check_compiled(algorithm, *readout);
        }
    }
}

// The declared readouts listed in `BINDING_GAPS` bind and run as compiled
// plans. Ignored until the executor's estimate type agrees with the IR's.
#[test]
#[ignore = "UnivMon's declared Total does not bind over a grouped build: the IR types the \
            total Int64, the executor returns Float64; see #979"]
fn declared_readouts_that_do_not_bind_yet() {
    for (algorithm, readout, _) in BINDING_GAPS {
        check_compiled(*algorithm, *readout);
    }
}
