//! A grouped aggregate split by group over several threads
//! (`RunContext::with_aggregate_threads`) outputs exactly what one thread
//! does: the same groups in the same order, the same labels, and the same
//! states, bit for bit (KLL builds and UnivMon merges, whose states differ
//! between runs on one thread too, are checked by what they estimate).
use asap_executor::expressions::{CompiledExpression, Expression};
use asap_executor::operators::Operator;
use asap_executor::plan::PhysicalDAG;
use asap_executor::runtime::{Limits, RunContext, Scope, ThreadLimit};
use asap_executor::values::{SchemaRef, Value};
use asap_executor::{Batch, Error};
use futures::{executor::block_on, StreamExt};
use planner_types::ir::scalar::{ColumnRef, CompareOpKind, ScalarValue};
use planner_types::ir::schema::{DataType, Field, FieldDataType, Schema};
use planner_types::ir::ScalarExpr;
use planner_types::plan::Lifetime;
use planner_types::summary_type::{
    ExactKind, ExactParams, SketchAlgorithm as A, SketchParams, SketchStatistic,
};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

const HOST: usize = 0;
const USER: usize = 1;
const TIME: usize = 2;
const VALUE: usize = 3;
const ITEM: usize = 4;
/// A Float64 key with both zero signs, two NaN payloads and NULL.
const FLOAT_KEY: usize = 5;

fn input() -> SchemaRef {
    let field = |name: &str, dtype, nullable| Field {
        name: name.into(),
        dtype: FieldDataType::Plain(dtype),
        nullable,
    };
    Arc::new(Schema {
        fields: vec![
            field("host", DataType::Utf8, false),
            field("user", DataType::Int64, false),
            field("ts", DataType::Timestamp, false),
            field("value", DataType::Float64, true),
            field("item", DataType::Utf8, false),
            field("float_key", DataType::Float64, true),
        ],
        time_index: Some(TIME),
        unique_keys: vec![],
        closed: false,
    })
}

/// `batches` batches of `rows` rows in groups of uneven sizes, up to
/// `hosts` hosts times 7 users.
fn rows(batches: usize, rows: usize, hosts: u64) -> Vec<Batch> {
    let mut seed = 0x2545_f491_4f6c_dd1du64;
    let mut next = move || {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        seed
    };
    let float_keys = [0.0, -0.0, f64::NAN, -f64::NAN, 1.5, 2.5];
    let mut time = 0;
    let mut row = || {
        time += 1;
        let r = next();
        let or_null = |null: bool, value| if null { Value::Null } else { value };
        vec![
            Value::Utf8(format!("h{}", (r % hosts) * (r % 3) / 2).into()),
            Value::Int64((r >> 20) as i64 % 7),
            Value::Timestamp(time),
            // Not whole, so that the order of addition shows in a sum.
            or_null(
                r.is_multiple_of(97),
                Value::Float64(1.0 + ((r >> 8) % 100_000) as f64 / 7.0),
            ),
            Value::Utf8(format!("i{}", (r >> 30) % 500).into()),
            or_null(
                r.is_multiple_of(53),
                Value::Float64(float_keys[((r >> 40) % 6) as usize]),
            ),
        ]
    };
    (0..batches)
        .map(|_| Batch::try_new(input(), (0..rows).map(|_| row()).collect()).unwrap())
        .collect()
}

/// A clock that advances on every read, so that a run has helper CPU time
/// exactly when other threads computed for it.
fn ticks() -> u64 {
    static TICKS: AtomicU64 = AtomicU64::new(0);
    TICKS.fetch_add(1, Ordering::Relaxed)
}

/// `operator`'s output over `inputs` with aggregates on up to `threads`
/// threads, and whether another thread computed for the run.
fn run_within(
    limits: Limits,
    operator: Operator,
    inputs: &[Batch],
    threads: usize,
) -> Result<(Vec<Batch>, bool), Error> {
    let mut dag = PhysicalDAG::default();
    let source = Operator::source(inputs[0].schema().clone(), inputs.to_vec()).unwrap();
    dag.add(0, vec![], source, Lifetime::None).unwrap();
    dag.add(1, vec![0], operator, Lifetime::None).unwrap();
    let slot = Arc::new(ThreadLimit::new(threads, ticks).enter());
    let scope = Scope::Query {
        evaluation_time_ms: 1_000_000,
    };
    let context = RunContext::new(scope, limits)?.with_aggregate_threads(threads, slot.clone());
    let batches = block_on(async {
        let mut output = dag.execute(&[1], context.clone())?.remove(0);
        let mut batches = Vec::new();
        while let Some(batch) = output.next().await {
            batches.push((*batch?).clone());
        }
        Ok(batches)
    })?;
    assert_eq!(context.retained_bytes(), 0);
    Ok((batches, slot.helper_cpu_ns() > 0))
}

fn run(operator: Operator, inputs: &[Batch], threads: usize) -> (Vec<Batch>, bool) {
    run_within(Limits { max_bytes: 1 << 30 }, operator, inputs, threads).unwrap()
}

/// Every cell of every row, exactly: floats by their bits, states by their
/// bytes, or by the bits of what they estimate where they have no byte
/// layout.
fn cells(batches: &[Batch]) -> Vec<Vec<String>> {
    let mut out = Vec::new();
    for batch in batches {
        for (row, values) in batch.to_rows().iter().enumerate() {
            let cell = |(column, value): (usize, &Value)| match value {
                Value::Float64(v) => format!("{:016x}", v.to_bits()),
                Value::Summary { state, .. } => {
                    let indices = batch.column(column).as_any();
                    let indices = indices.downcast_ref::<arrow::array::UInt32Array>().unwrap();
                    let index = indices.value(row) as usize;
                    match batch.state_column(column).unwrap().view_bytes(index) {
                        Some(bytes) => format!("{bytes:?}"),
                        None => {
                            let distinct = state.estimate(&SketchStatistic::Cardinality);
                            format!("{:016x}", distinct.unwrap().to_bits())
                        }
                    }
                }
                other => format!("{other:?}"),
            };
            out.push(values.iter().enumerate().map(cell).collect());
        }
    }
    out
}

/// `operator` splits over `inputs` and outputs what one thread does.
fn assert_split_equals_one_thread(operator: impl Fn() -> Operator, inputs: &[Batch], what: &str) {
    let (one, helped) = run(operator(), inputs, 1);
    assert!(!helped);
    let expected = cells(&one);
    for threads in [2, 3, 8] {
        let (split, helped) = run(operator(), inputs, threads);
        assert!(helped, "{what} was not split");
        assert!(cells(&split) == expected, "{what} on {threads} threads");
    }
}

fn exact(kind: ExactKind, params: ExactParams) -> FieldDataType {
    FieldDataType::ExactAggregate(kind, params)
}

/// Each family whose build outputs the same states on every run, its θ and
/// the column it reads. A KLL build does not, even on one thread
/// ([`split_kll_builds_keep_the_rank_error`]).
fn families() -> Vec<(FieldDataType, Option<SketchParams>, usize)> {
    let sketch =
        |algorithm, params, column| (FieldDataType::Sketch(algorithm), Some(params), column);
    vec![
        (exact(ExactKind::Sum, ExactParams::Sum), None, VALUE),
        (exact(ExactKind::Count, ExactParams::Count), None, VALUE),
        (exact(ExactKind::Min, ExactParams::Min), None, VALUE),
        (exact(ExactKind::Max, ExactParams::Max), None, VALUE),
        (exact(ExactKind::Last, ExactParams::Last), None, VALUE),
        sketch(A::DDSketch, SketchParams::DDSketch { alpha: 0.01 }, VALUE),
        sketch(A::HLL, SketchParams::Hll { precision: 10 }, ITEM),
        sketch(A::KMV, SketchParams::Kmv { k: 64 }, ITEM),
        sketch(
            A::UnivMon,
            SketchParams::UnivMon {
                heap_size: 8,
                sketch_rows: 3,
                sketch_cols: 64,
                layers: 4,
            },
            ITEM,
        ),
    ]
}

fn build(
    (family, params, value): &(FieldDataType, Option<SketchParams>, usize),
    groups: &[usize],
) -> Operator {
    let (family, params) = (family.clone(), params.clone());
    Operator::per_group_summary_build(input(), family, params, *value, Some(TIME), groups.to_vec())
        .unwrap()
}

/// Every family that splits, by one and by two group columns.
#[test]
fn split_builds_equal_one_thread() {
    let inputs = rows(3, 8000, 100);
    for family in families() {
        for groups in [vec![HOST], vec![USER, HOST]] {
            let what = format!("{:?} by {groups:?}", family.0);
            assert_split_equals_one_thread(|| build(&family, &groups), &inputs, &what);
        }
    }
}

/// A KLL build draws its compaction coins from the thread's random numbers,
/// so two builds differ, on one thread too. Split, each group's sketch
/// still sees all of the group's values and no other: its median's rank is
/// within the sketch's error. (k = 200 has a rank error of about 1.7% at 99%
/// confidence; 5% allows for the many groups.)
#[test]
fn split_kll_builds_keep_the_rank_error() {
    let inputs = rows(3, 8000, 10);
    let mut values: std::collections::BTreeMap<String, Vec<f64>> = Default::default();
    for row in inputs.iter().flat_map(Batch::to_rows) {
        let group = values.entry(format!("{:?}", row[HOST])).or_default();
        if let Value::Float64(value) = row[VALUE] {
            group.push(value);
        }
    }
    let kll = FieldDataType::Sketch(A::KLL);
    let family = (kll, Some(SketchParams::Kll { k: 200 }), VALUE);
    let (split, helped) = run(build(&family, &[HOST]), &inputs, 8);
    assert!(helped);
    let split: Vec<_> = split.iter().flat_map(Batch::to_rows).collect();
    assert_eq!(split.len(), values.len());
    for row in split {
        let Value::Summary { state, .. } = &row[1] else {
            panic!("{row:?}")
        };
        let median = state
            .estimate(&SketchStatistic::Quantile { q: 0.5 })
            .unwrap();
        let group = &values[&format!("{:?}", row[0])];
        let below = group.iter().filter(|&&value| value <= median).count();
        let rank = below as f64 / group.len() as f64;
        assert!((rank - 0.5).abs() < 0.05, "{:?}: rank {rank}", row[0]);
    }
}

/// An input of more than one round of splitting (2^18 rows).
#[test]
fn a_split_build_goes_on_over_several_rounds() {
    let family = &families()[0];
    let inputs = rows(3, 100_000, 3000);
    assert_split_equals_one_thread(|| build(family, &[HOST, USER]), &inputs, "sum");
}

/// Six windows' states of `family` by host and user.
fn windows(family: &(FieldDataType, Option<SketchParams>, usize)) -> Vec<Batch> {
    rows(6, 9000, 3000)
        .into_iter()
        .flat_map(|window| run(build(family, &[HOST, USER]), &[window], 1).0)
        .collect()
}

fn merge(windows: &[Batch], groups: &[usize]) -> Operator {
    Operator::summary_merge(windows[0].schema().clone(), 2, groups.to_vec()).unwrap()
}

/// Windows merged into the same and into fewer groups, for every family
/// whose states merge in any order and whose merge is the same on every
/// run. (The latest samples merge in time order, on one thread.) KLL
/// merges draw their coins from the group's key, so they are among them.
#[test]
fn split_merges_equal_one_thread() {
    let kll = FieldDataType::Sketch(A::KLL);
    let kll = (kll, Some(SketchParams::Kll { k: 64 }), VALUE);
    let last = exact(ExactKind::Last, ExactParams::Last);
    let univmon = FieldDataType::Sketch(A::UnivMon);
    for family in families()
        .into_iter()
        .chain([kll])
        .filter(|(family, ..)| *family != last && *family != univmon)
    {
        let windows = windows(&family);
        for groups in [vec![0], vec![0, 1]] {
            let what = format!("merge of {:?} by {groups:?}", family.0);
            assert_split_equals_one_thread(|| merge(&windows, &groups), &windows, &what);
        }
    }
}

/// A UnivMon merge keeps its heavy items in an order that differs between
/// two runs on one thread, so its estimates do too. Split, it still counts
/// every group's samples exactly.
#[test]
fn split_univmon_merges_count_every_sample() {
    let univmon = FieldDataType::Sketch(A::UnivMon);
    let family = families().into_iter().find(|f| f.0 == univmon).unwrap();
    let windows = windows(&family);
    let counts = |threads| {
        let (batches, helped) = run(merge(&windows, &[0]), &windows, threads);
        let count = SketchStatistic::PointCount {
            key: ColumnRef::SampleValue,
            value: None,
        };
        let count_of = |row: Vec<Value>| match &row[1] {
            Value::Summary { state, .. } => (row[0].clone(), state.estimate(&count).unwrap()),
            other => panic!("{other:?}"),
        };
        let counts: Vec<_> = batches
            .iter()
            .flat_map(Batch::to_rows)
            .map(count_of)
            .collect();
        (format!("{counts:?}"), helped)
    };
    let (one, _) = counts(1);
    assert_eq!(counts(8), (one, true));
}

/// Keys that are equal but differ in their bits (zero signs, NaN payloads)
/// and NULL stay one group with its first row's label; a filter that
/// leaves a group no row keeps the group.
#[test]
fn split_builds_keep_float_keys_labels_and_filtered_groups() {
    let inputs = rows(4, 5000, 50);
    let above = ScalarExpr::Compare {
        semantics: planner_types::ir::ExprSemantics::Sql,
        left: Box::new(ScalarExpr::Column(VALUE)),
        op: CompareOpKind::Gt,
        right: Box::new(ScalarExpr::Literal(ScalarValue::Float64(14_000.0))),
    };
    for groups in [vec![FLOAT_KEY], vec![FLOAT_KEY, HOST]] {
        let filtered = || {
            let above = CompiledExpression::compile(&above, &input()).unwrap();
            build(&families()[0], &groups)
                .with_row_filter(Expression::planner(above))
                .unwrap()
        };
        assert_split_equals_one_thread(filtered, &inputs, "filtered sum");
    }
}

/// Few rows, many tiny batches, no group column, and a counter (whose
/// samples are ordered across groups) stay on the run's thread.
#[test]
fn aggregates_not_worth_or_not_safe_to_split_use_one_thread() {
    let sum = &families()[0];
    let counter = &(exact(ExactKind::Counter, ExactParams::Counter), None, VALUE);
    let large = rows(3, 8000, 100);
    for (family, groups, inputs) in [
        (sum, vec![HOST], rows(3, 5000, 100)),
        (sum, vec![HOST], rows(2000, 10, 100)),
        (sum, vec![], large.clone()),
        (counter, vec![HOST], large),
    ] {
        let expected = cells(&run(build(family, &groups), &inputs, 1).0);
        let (output, helped) = run(build(family, &groups), &inputs, 8);
        assert!(!helped, "{:?} by {groups:?}", family.0);
        assert_eq!(cells(&output), expected);
    }
}

/// The parts' states count against the run's memory limit.
#[test]
fn a_split_build_over_the_memory_limit_fails() {
    let family = &families()[5]; // DDSketch
    let inputs = rows(3, 8000, 300);
    let result = |max_bytes| {
        let build = build(family, &[HOST, USER]);
        run_within(Limits { max_bytes }, build, &inputs, 4)
    };
    assert!(result(1 << 30).unwrap().1);
    let bytes: usize = inputs.iter().map(Batch::memory_bytes).sum();
    let error = result(2 * bytes).err();
    assert!(matches!(error, Some(Error::MemoryLimit)), "{error:?}");
}
