//! Test 3 of #975 decision 6: what `asap-types`' `mergeability` says about
//! an operator under data parallelism is what the executor computes.
//!
//! For each case, one IR operator is classified by
//! [`mergeability`] under a [`PartitionKey`], and the same operator is
//! compiled and run by the executor two ways over seeded rows:
//!
//! - once, over all rows (the single copy);
//! - as `k` copies (k = 1, 2, 4), each over one partition of the rows, joined
//!   by the final step the classification names: `Concatenate` as a
//!   `Concat`, `Merge { SummaryMerge }` as a `SummaryMerge` of the copies'
//!   states, and `Merge { Aggregate }` as an `Aggregate` of the copies'
//!   partial rows by the same keys, measure by measure.
//!
//! Exact operators must give equal rows. A sketch must stay within its
//! error bound for the readout, read from the capability table's
//! `merged_error` (as one state built over the union). An operator classified
//! `NotMergeable` must give a different answer from its copies under every
//! final step a merge could use, so no copy split is silently correct where
//! the classification refuses one, or wrong where it allows one.
//!
//! To add an operator or a summary: add a [`Case`] to the right test (or a
//! [`SketchCase`]), with the partition keys it is classified under. The
//! classification and the final step are read, not written in the case, so
//! a reclassified operator is checked against its new final step.

use asap_executor::physical_planner::{
    compile,
    test_support::{set_build_parameters, views_at},
};
use asap_executor::runtime::{Limits, RunContext, Scope};
use asap_executor::sources::InMemoryDataStore;
use asap_executor::summary_kernels::datasketches_kll::DatasketchesKLLAccumulator;
use asap_executor::values::Value;
use asap_executor::AggregateCore;
use asap_executor::Batch;
use futures::{executor::block_on, StreamExt};
use planner_types::ir::operator::{
    mergeability, AggIntent, FinalAggregate, FinalStep, GroupKeys, MergeClass, Mergeability,
    NotMergeableReason, PartitionKey, Reduction, Source,
};
use planner_types::ir::scalar::{ArithmeticOpKind, ColumnRef, CompareOpKind, ScalarValue};
use planner_types::ir::schema::{DataType, Field, FieldDataType, Schema};
use planner_types::ir::{
    ASAPOp, ExprSemantics, NonASAPOp, Operator, OperatorNode, Predicate, ProjectItem, QueryRoot,
    ScalarExpr, Slot, TimeRangeKind,
};
use planner_types::summary_type::{
    CounterReadout, ExactKind, ExactParams, MergedError, SketchAlgorithm, SketchParams,
    SketchStatistic, SummaryInputExpr, SummaryTypeCapability, SummaryUpdate,
};
use std::rc::Rc;
use std::sync::Arc;
use std::time::Duration;

const SEEDS: [u64; 3] = [7, 1_975, 424_242];
const COPY_COUNTS: [usize; 3] = [1, 2, 4];
const SERIES: usize = 12;
const SAMPLES_PER_SERIES: usize = 240;
pub(super) const STEP_MS: i64 = 15_000;
/// The query's evaluation time: the last sample's timestamp.
pub(super) const EVALUATION_MS: i64 = SAMPLES_PER_SERIES as i64 * STEP_MS;
/// A range that holds every sample: `(0, EVALUATION_MS]`.
const RANGE_MS: i64 = EVALUATION_MS;
/// Distinct items; item `n` is drawn with weight about `1 / (n + 1)`.
const ITEMS: u64 = 2_000;

/// SplitMix64: a tiny deterministic generator, so a failure reproduces.
pub(super) struct Rng(pub(super) u64);

impl Rng {
    pub(super) fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }
    pub(super) fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
}

/// One sample of series `series` at sample index `step`: a counter-like
/// `value` (integer-valued, so exact sums do not depend on their order;
/// rising, with one reset in series 3, halfway) and an `item` drawn from a skewed
/// distribution, for the frequency and distinct-count sketches.
#[derive(Clone, Debug)]
struct Sample {
    series: usize,
    step: usize,
    value: f64,
    item: u64,
}

fn samples(seed: u64) -> Vec<Sample> {
    let mut rng = Rng(seed);
    let mut samples = Vec::with_capacity(SERIES * SAMPLES_PER_SERIES);
    for series in 0..SERIES {
        let mut value = 1 + rng.below(100);
        for step in 0..SAMPLES_PER_SERIES {
            value += rng.below(20);
            // On a copy boundary for 2 and 4 copies, where a merge must
            // see the reset between neighbouring states.
            if series == 3 && step == SAMPLES_PER_SERIES / 2 {
                value = 1 + rng.below(5);
            }
            // Item `⌊ITEMS^u⌋ - 1` for a uniform `u`: about Zipfian.
            let u = rng.below(1 << 20) as f64 / f64::from(1 << 20);
            let item = ((ITEMS as f64).powf(u) as u64).saturating_sub(1);
            samples.push(Sample {
                series,
                step,
                value: value as f64,
                item,
            });
        }
    }
    samples
}

/// The copy (of `copies`) that holds `sample` under `key`: by series, every
/// sample of a series in one copy; by time, contiguous time ranges of every
/// series.
fn copy_of(sample: &Sample, key: PartitionKey, copies: usize) -> usize {
    match key {
        PartitionKey::BySeries => sample.series % copies,
        PartitionKey::ByTime => sample.step * copies / SAMPLES_PER_SERIES,
    }
}

/// The relation `series, ts, value, item`, which the exact relational and
/// summary cases read.
fn relation_schema() -> Schema {
    Schema::with_time_index(
        vec![
            Field::plain("series", DataType::Utf8, false),
            Field::plain("ts", DataType::Timestamp, false),
            Field::plain("value", DataType::Float64, false),
            Field::plain("item", DataType::Utf8, false),
        ],
        1,
        vec![],
    )
}

/// The time series `series, ts, value`, which the per-series range cases
/// read: every column but the time and the value is the series' identity.
pub(super) fn series_schema() -> Schema {
    Schema {
        // Closed: `series` is every label, so it identifies the series.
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
    }
}

/// The input a case reads: which schema, and the table names of the
/// single copy and of copy `i`.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Input {
    Relation,
    Series,
}

impl Input {
    fn schema(self) -> Schema {
        match self {
            Input::Relation => relation_schema(),
            Input::Series => series_schema(),
        }
    }
    fn table(self, copy: Option<usize>) -> Source {
        let prefix = match self {
            Input::Relation => "relation",
            Input::Series => "series",
        };
        Source::Table {
            table_ref: match copy {
                None => format!("{prefix}_all"),
                Some(i) => format!("{prefix}_copy{i}"),
            },
        }
    }
    fn row(self, sample: &Sample) -> Vec<Value> {
        let mut row = vec![
            Value::Utf8(format!("s{:02}", sample.series).into()),
            Value::Timestamp((sample.step as i64 + 1) * STEP_MS),
            Value::Float64(sample.value),
        ];
        if self == Input::Relation {
            row.push(Value::Utf8(format!("i{}", sample.item).into()));
        }
        row
    }
}

/// A store holding, for both inputs, every sample as the single copy's
/// table and each copy's partition under `key` as its own.
fn store(samples: &[Sample], key: PartitionKey, copies: usize) -> Arc<InMemoryDataStore> {
    let mut store = InMemoryDataStore::default();
    for input in [Input::Relation, Input::Series] {
        let schema = Arc::new(input.schema());
        let batch = |rows: Vec<Vec<Value>>| Batch::try_new(schema.clone(), rows).unwrap();
        let all = samples.iter().map(|s| input.row(s)).collect();
        store = store
            .with_raw_data(input.table(None), schema.clone(), vec![batch(all)])
            .unwrap();
        for copy in 0..copies {
            let part = samples
                .iter()
                .filter(|s| copy_of(s, key, copies) == copy)
                .map(|s| input.row(s))
                .collect();
            store = store
                .with_raw_data(input.table(Some(copy)), schema.clone(), vec![batch(part)])
                .unwrap();
        }
    }
    Arc::new(store)
}

pub(super) fn node(operator: Operator) -> Rc<OperatorNode> {
    OperatorNode::new_shared(operator).unwrap_or_else(|e| panic!("{e}"))
}

fn scan(input: Input, copy: Option<usize>) -> Rc<OperatorNode> {
    node(Operator::NonASAP(NonASAPOp::Scan {
        source: input.table(copy),
        predicates: vec![],
        schema: input.schema(),
    }))
}

/// The rows of `root`, compiled with sketch θ `parameters` and run at
/// [`EVALUATION_MS`] over `store`.
pub(super) fn run(
    root: &Rc<OperatorNode>,
    parameters: Option<&SketchParams>,
    store: &Arc<InMemoryDataStore>,
) -> Vec<Vec<Value>> {
    try_run(root, parameters, store).unwrap_or_else(|e| panic!("{e}"))
}

/// [`run`], with a failure to compile or run returned as its message.
pub(super) fn try_run(
    root: &Rc<OperatorNode>,
    parameters: Option<&SketchParams>,
    store: &Arc<InMemoryDataStore>,
) -> Result<Vec<Vec<Value>>, String> {
    try_run_with_lateness(root, parameters, store, None)
}

/// [`try_run`], with the raw rows declared at most `max_out_of_order_ms`
/// late when given (`RunContext::with_max_out_of_order_ms`).
pub(super) fn try_run_with_lateness(
    root: &Rc<OperatorNode>,
    parameters: Option<&SketchParams>,
    store: &Arc<InMemoryDataStore>,
    max_out_of_order_ms: Option<u64>,
) -> Result<Vec<Vec<Value>>, String> {
    let (mut dag, nodes) =
        planner_types::test_support::forwarders::physical_asap_dag_at_query_time_with_node_ids(&[
            QueryRoot::Operator(root.clone()),
        ])
        .map_err(|e| format!("export: {e}"))?;
    set_build_parameters(&mut dag.nodes, parameters);
    let id = nodes
        .iter()
        .position(|n| Rc::ptr_eq(n, root))
        .expect("the root is exported") as u64;
    let compiled = compile(&dag, &[], &[id]).map_err(|e| {
        let plan = format!("{:?}", root.operator);
        format!("compile: {e}\nplan: {}", &plan[..plan.len().min(1500)])
    })?;
    let bound = compiled.instantiate(store.clone()).unwrap();
    let mut context = RunContext::new(
        Scope::Query {
            evaluation_time_ms: EVALUATION_MS,
        },
        Limits::default(),
    )
    .unwrap();
    if let Some(max_out_of_order_ms) = max_out_of_order_ms {
        context = context.with_max_out_of_order_ms(max_out_of_order_ms);
    }
    block_on(async {
        let mut stream = bound.execute(&[id], context).unwrap().remove(0);
        let mut rows = Vec::new();
        while let Some(batch) = stream.next().await {
            rows.extend(batch.map_err(|e| format!("run: {e}"))?.to_rows());
        }
        Ok(rows)
    })
}

/// The operator a case checks, over the node `child` gives.
type Build = fn(Rc<OperatorNode>) -> Rc<OperatorNode>;
/// What a case reads from the operator's output (identity for row
/// operators; a finalize or a readout above a state).
type Readout = fn(Rc<OperatorNode>) -> Rc<OperatorNode>;

/// One operator, the input it reads, and how its output is read.
struct Case {
    name: &'static str,
    input: Input,
    build: Build,
    readout: Readout,
}

fn rows_as_is(node: Rc<OperatorNode>) -> Rc<OperatorNode> {
    node
}

fn finalized(node: Rc<OperatorNode>) -> Rc<OperatorNode> {
    self::node(Operator::ASAP(ASAPOp::FinalizeExactAccumulator {
        child: node,
        counter_readout: None,
    }))
}

pub(super) fn increase_readout(node: Rc<OperatorNode>) -> Rc<OperatorNode> {
    self::node(Operator::ASAP(ASAPOp::FinalizeExactAccumulator {
        child: node,
        counter_readout: Some(CounterReadout::Increase),
    }))
}

/// The classification of `case`'s operator under `key`.
fn classify(case: &Case, key: PartitionKey) -> Mergeability {
    let operator = (case.build)(scan(case.input, None));
    mergeability(&operator.operator, &operator.schema, key)
}

/// The FINAL function of one measure, as an IR measure over partial
/// column `column`; a mean's partial is two columns (sum, count).
fn final_measures(function: FinalAggregate, column: usize) -> Vec<AggIntent> {
    let col = Some(column);
    match function {
        FinalAggregate::Sum => vec![AggIntent::Sum { col }],
        FinalAggregate::Min => vec![AggIntent::Min { col }],
        FinalAggregate::Max => vec![AggIntent::Max { col }],
        FinalAggregate::Mean => vec![
            AggIntent::Sum { col },
            AggIntent::Sum {
                col: Some(column + 1),
            },
        ],
        other => panic!("no final step written for {other:?}: add it here"),
    }
}

/// The PARTIAL measures every copy computes for `measure` whose final
/// function is `function`: the measure itself, or a mean's (sum, count).
fn partial_measures(measure: &AggIntent, function: FinalAggregate) -> Vec<AggIntent> {
    match (measure, function) {
        (AggIntent::Avg { col }, FinalAggregate::Mean) => {
            vec![AggIntent::Sum { col: *col }, AggIntent::Count]
        }
        _ => vec![measure.clone()],
    }
}

/// `operator` (an `Aggregate`) with its measures replaced by `measures`.
fn with_measures(operator: &OperatorNode, measures: Vec<AggIntent>) -> Operator {
    let Operator::NonASAP(NonASAPOp::Aggregate {
        reduction, child, ..
    }) = &operator.operator
    else {
        panic!("a final Aggregate step is classified only for an Aggregate");
    };
    Operator::NonASAP(NonASAPOp::Aggregate {
        reduction: reduction.clone(),
        output_names: vec![String::new(); measures.len()],
        measures: measures.into_iter().map(Slot::Value).collect(),
        filters: vec![],
        having: None,
        child: child.clone(),
    })
}

/// The measures of an `Aggregate` node.
fn measures_of(operator: &OperatorNode) -> Vec<AggIntent> {
    let Operator::NonASAP(NonASAPOp::Aggregate { measures, .. }) = &operator.operator else {
        panic!("not an Aggregate");
    };
    measures.iter().map(|m| m.expect_value().clone()).collect()
}

/// The single copy's rows and the `copies` copies' rows joined by the final
/// step `merge` names, both read by the case's readout. A mean's final
/// rows divide its (sum, count) columns.
fn single_and_joined(
    case: &Case,
    merge: &Mergeability,
    copies: usize,
    parameters: Option<&SketchParams>,
    store: &Arc<InMemoryDataStore>,
) -> (Vec<Vec<Value>>, Vec<Vec<Value>>) {
    let single = run(
        &(case.readout)((case.build)(scan(case.input, None))),
        parameters,
        store,
    );
    let copy = |i| (case.build)(scan(case.input, Some(i)));
    let joined = match merge {
        Mergeability::Concatenate => {
            let children: Vec<_> = (0..copies).map(copy).collect();
            let union = match children.len() {
                1 => children[0].clone(),
                _ => node(Operator::NonASAP(NonASAPOp::Concat { children })),
            };
            run(&(case.readout)(union), parameters, store)
        }
        Mergeability::Merge {
            final_step: FinalStep::SummaryMerge,
            ..
        } => {
            let merged = node(Operator::ASAP(ASAPOp::SummaryMerge {
                children: (0..copies).map(copy).collect(),
                group_by: None,
            }));
            run(&(case.readout)(merged), parameters, store)
        }
        Mergeability::Merge {
            final_step: FinalStep::Aggregate { per_measure },
            ..
        } => {
            let measures = measures_of(&copy(0));
            assert_eq!(measures.len(), per_measure.len());
            let partial: Vec<AggIntent> = measures
                .iter()
                .zip(per_measure)
                .flat_map(|(m, f)| partial_measures(m, *f))
                .collect();
            let partials: Vec<_> = (0..copies)
                .map(|i| node(with_measures(&copy(i), partial.clone())))
                .collect();
            let width = partials[0].schema.fields.len();
            let keys = width - partial.len();
            let union = match partials.len() {
                1 => partials[0].clone(),
                _ => node(Operator::NonASAP(NonASAPOp::Concat { children: partials })),
            };
            let mut column = keys;
            let mut finals = vec![];
            for (measure, function) in measures.iter().zip(per_measure) {
                finals.extend(final_measures(*function, column));
                column += partial_measures(measure, *function).len();
            }
            let final_step = node(Operator::NonASAP(NonASAPOp::Aggregate {
                reduction: Slot::Value(Reduction::Reduce(GroupKeys::by((0..keys).collect()))),
                output_names: vec![String::new(); finals.len()],
                measures: finals.into_iter().map(Slot::Value).collect(),
                filters: vec![],
                having: None,
                child: union,
            }));
            let rows = run(&(case.readout)(final_step), parameters, store);
            divide_means(rows, keys, per_measure)
        }
        other => panic!("{}: not a merge: {other:?}", case.name),
    };
    (single, joined)
}

/// `rows` (keys, then each measure's final columns) with each mean's
/// (sum, count) pair divided into one column.
fn divide_means(
    rows: Vec<Vec<Value>>,
    keys: usize,
    per_measure: &[FinalAggregate],
) -> Vec<Vec<Value>> {
    rows.into_iter()
        .map(|row| {
            let mut out = row[..keys].to_vec();
            let mut column = keys;
            for function in per_measure {
                if *function == FinalAggregate::Mean {
                    out.push(match (&row[column], &row[column + 1]) {
                        (Value::Float64(sum), count) => {
                            Value::Float64(sum / number(count).expect("a count"))
                        }
                        (sum, count) => panic!("mean of {sum:?} / {count:?}"),
                    });
                    column += 2;
                } else {
                    out.push(row[column].clone());
                    column += 1;
                }
            }
            out
        })
        .collect()
}

fn number(value: &Value) -> Option<f64> {
    match value {
        Value::Float64(v) => Some(*v),
        Value::Int64(v) => Some(*v as f64),
        _ => None,
    }
}

/// Rows as sorted, printed lines: equal multisets print equal.
pub(super) fn printed(rows: &[Vec<Value>]) -> Vec<String> {
    let text = |value: &Value| match value {
        Value::Utf8(text) => text.to_string(),
        Value::Float64(v) => format!("{v:?}"),
        Value::Int64(v) => format!("{v}i"),
        Value::Timestamp(t) => format!("@{t}"),
        Value::Null => "NULL".into(),
        other => format!("{other:?}"),
    };
    let mut lines: Vec<String> = rows
        .iter()
        .map(|row| row.iter().map(text).collect::<Vec<_>>().join(", "))
        .collect();
    lines.sort();
    lines
}

/// Check that every case whose operator is classified as mergeable under
/// one of `keys` gives, as `k` copies joined by its final step, exactly the
/// single copy's rows. Returns each (case, key, classification) checked.
fn check_exact(cases: &[Case], keys: &[PartitionKey]) -> Vec<(String, PartitionKey, Mergeability)> {
    let mut checked = vec![];
    for case in cases {
        for &key in keys {
            let merge = classify(case, key);
            if matches!(merge, Mergeability::NotMergeable { .. }) {
                checked.push((case.name.to_string(), key, merge));
                continue;
            }
            for seed in SEEDS {
                let samples = samples(seed);
                for copies in COPY_COUNTS {
                    let store = store(&samples, key, copies);
                    let (single, joined) = single_and_joined(case, &merge, copies, None, &store);
                    assert!(!single.is_empty(), "{}: no output", case.name);
                    assert_eq!(
                        printed(&single),
                        printed(&joined),
                        "{} {key:?} ({merge:?}), {copies} copies, seed {seed}",
                        case.name
                    );
                }
            }
            checked.push((case.name.to_string(), key, merge));
        }
    }
    checked
}

// ---------------------------------------------------------------------------
// Expression helpers.

fn column(i: usize) -> ScalarExpr<Rc<OperatorNode>> {
    ScalarExpr::Column(i)
}

fn float(v: f64) -> ScalarExpr<Rc<OperatorNode>> {
    ScalarExpr::Literal(ScalarValue::Float64(v))
}

/// An `Aggregate` of `child` with `measures`, by `keys`.
fn aggregate(
    child: Rc<OperatorNode>,
    keys: Vec<usize>,
    measures: Vec<AggIntent>,
) -> Rc<OperatorNode> {
    node(Operator::NonASAP(NonASAPOp::Aggregate {
        reduction: Slot::Value(Reduction::Reduce(GroupKeys::by(keys))),
        output_names: vec![String::new(); measures.len()],
        measures: measures.into_iter().map(Slot::Value).collect(),
        filters: vec![],
        having: None,
        child,
    }))
}

const VALUE: usize = 2;
const SERIES_COLUMN: usize = 0;

/// SUM, COUNT, MIN and MAX of `value`.
fn distributive_measures() -> Vec<AggIntent> {
    let col = Some(VALUE);
    vec![
        AggIntent::Sum { col },
        AggIntent::Count,
        AggIntent::Min { col },
        AggIntent::Max { col },
    ]
}

/// The whole range of samples, as a range vector of each series.
pub(super) fn range(child: Rc<OperatorNode>) -> Rc<OperatorNode> {
    node(Operator::NonASAP(NonASAPOp::TimeRange {
        range: Slot::Value(Duration::from_millis(RANGE_MS as u64)),
        kind: TimeRangeKind::Range,
        child,
    }))
}

/// A per-series range function `intent` over every sample.
fn per_series(child: Rc<OperatorNode>, intent: AggIntent) -> Rc<OperatorNode> {
    node(Operator::NonASAP(NonASAPOp::Aggregate {
        reduction: Slot::Value(Reduction::PerEntity),
        output_names: vec!["value".into()],
        measures: vec![Slot::Value(intent)],
        filters: vec![],
        having: None,
        child: range(child),
    }))
}

/// A summary build of `summary_type` over `update`, by `reduction`.
pub(super) fn summary(
    child: Rc<OperatorNode>,
    summary_type: FieldDataType,
    update: SummaryUpdate,
    reduction: Reduction,
) -> Rc<OperatorNode> {
    node(Operator::ASAP(ASAPOp::SummaryAgg {
        child,
        summary_type,
        input: update,
        reduction,
        filter: None,
    }))
}

pub(super) fn exact(kind: ExactKind, params: ExactParams) -> FieldDataType {
    FieldDataType::ExactAggregate(kind, params)
}

pub(super) fn value_update() -> SummaryUpdate {
    SummaryUpdate::column(ColumnRef::Named("value".into()))
}

// ---------------------------------------------------------------------------
// Exact operators.

fn exact_cases() -> Vec<Case> {
    vec![
        // Row at a time.
        Case {
            name: "Filter value > 500",
            input: Input::Relation,
            build: |child| {
                node(Operator::NonASAP(NonASAPOp::Filter {
                    pred: Predicate(ScalarExpr::Compare {
                        left: Box::new(column(VALUE)),
                        op: CompareOpKind::Gt,
                        right: Box::new(float(500.0)),
                        semantics: ExprSemantics::Sql,
                    }),
                    child,
                }))
            },
            readout: rows_as_is,
        },
        Case {
            name: "Project series, value * 2",
            input: Input::Relation,
            build: |child| {
                node(Operator::NonASAP(NonASAPOp::Project {
                    cols: vec![
                        ProjectItem {
                            alias: Some("series".into()),
                            expr: column(SERIES_COLUMN),
                        },
                        ProjectItem {
                            alias: Some("doubled".into()),
                            expr: ScalarExpr::Arithmetic {
                                op: ArithmeticOpKind::Mul,
                                left: Box::new(column(VALUE)),
                                right: Box::new(float(2.0)),
                                semantics: ExprSemantics::Sql,
                            },
                        },
                    ],
                    child,
                }))
            },
            readout: rows_as_is,
        },
        // Distributive.
        Case {
            name: "SUM, COUNT, MIN, MAX by series",
            input: Input::Relation,
            build: |child| aggregate(child, vec![SERIES_COLUMN], distributive_measures()),
            readout: rows_as_is,
        },
        Case {
            name: "SUM, COUNT, MIN, MAX (global)",
            input: Input::Relation,
            build: |child| aggregate(child, vec![], distributive_measures()),
            readout: rows_as_is,
        },
        // Algebraic.
        Case {
            name: "AVG by series",
            input: Input::Relation,
            build: |child| {
                aggregate(
                    child,
                    vec![SERIES_COLUMN],
                    vec![AggIntent::Avg { col: Some(VALUE) }],
                )
            },
            readout: rows_as_is,
        },
        Case {
            name: "AVG (global)",
            input: Input::Relation,
            build: |child| aggregate(child, vec![], vec![AggIntent::Avg { col: Some(VALUE) }]),
            readout: rows_as_is,
        },
        // Exact accumulator states: partial states per copy, merged by
        // `SummaryMerge`.
        Case {
            name: "exact sum state by series",
            input: Input::Relation,
            build: |child| {
                summary(
                    child,
                    exact(ExactKind::Sum, ExactParams::Sum),
                    value_update(),
                    Reduction::by(vec![SERIES_COLUMN]),
                )
            },
            readout: finalized,
        },
        Case {
            name: "exact count state by series",
            input: Input::Relation,
            build: |child| {
                summary(
                    child,
                    exact(ExactKind::Count, ExactParams::Count),
                    value_update(),
                    Reduction::by(vec![SERIES_COLUMN]),
                )
            },
            readout: finalized,
        },
        Case {
            name: "exact min state by series",
            input: Input::Relation,
            build: |child| {
                summary(
                    child,
                    exact(ExactKind::Min, ExactParams::Min),
                    value_update(),
                    Reduction::by(vec![SERIES_COLUMN]),
                )
            },
            readout: finalized,
        },
        Case {
            name: "exact max state (global)",
            input: Input::Relation,
            build: |child| {
                summary(
                    child,
                    exact(ExactKind::Max, ExactParams::Max),
                    value_update(),
                    Reduction::by(vec![]),
                )
            },
            readout: finalized,
        },
        Case {
            name: "exact avg state by series",
            input: Input::Relation,
            build: |child| {
                summary(
                    child,
                    exact(ExactKind::Avg, ExactParams::Avg),
                    value_update(),
                    Reduction::by(vec![SERIES_COLUMN]),
                )
            },
            readout: finalized,
        },
        // Order-sensitive, per series: concatenates by series.
        Case {
            name: "increase per series",
            input: Input::Series,
            build: |child| per_series(child, AggIntent::Increase),
            readout: rows_as_is,
        },
        Case {
            name: "rate per series",
            input: Input::Series,
            build: |child| per_series(child, AggIntent::Rate),
            readout: rows_as_is,
        },
        Case {
            name: "counter state per series",
            input: Input::Series,
            build: |child| {
                summary(
                    range(child),
                    exact(ExactKind::Counter, ExactParams::Counter),
                    value_update(),
                    Reduction::PerEntity,
                )
            },
            readout: increase_readout,
        },
    ]
}

// Distributive, algebraic and row-at-a-time operators, exact accumulator
// states and per-series order-sensitive functions: wherever `mergeability`
// classifies one as mergeable (concatenate, or partial plus a final step)
// under a partition key, its copies joined by that final step give exactly
// the single copy's rows, for 1, 2 and 4 copies and three seeds.
#[test]
fn mergeable_exact_operators_equal_one_copy_when_split() {
    use PartitionKey::{BySeries, ByTime};
    let checked = check_exact(&exact_cases(), &[BySeries, ByTime]);
    let expect = |name: &str, key: PartitionKey| {
        checked
            .iter()
            .find(|(n, k, _)| n == name && *k == key)
            .unwrap_or_else(|| panic!("{name} {key:?} not checked"))
            .2
            .clone()
    };
    use FinalAggregate as F;
    use Mergeability::{Concatenate, Merge, NotMergeable};
    // The classes the cases cover, so a reclassification shows here too.
    for key in [BySeries, ByTime] {
        assert_eq!(expect("Filter value > 500", key), Concatenate);
        assert_eq!(expect("Project series, value * 2", key), Concatenate);
        assert_eq!(
            expect("SUM, COUNT, MIN, MAX by series", key),
            Merge {
                class: MergeClass::Distributive,
                final_step: FinalStep::Aggregate {
                    per_measure: vec![F::Sum, F::Sum, F::Min, F::Max]
                },
            }
        );
        assert_eq!(
            expect("AVG (global)", key),
            Merge {
                class: MergeClass::Algebraic,
                final_step: FinalStep::Aggregate {
                    per_measure: vec![F::Mean]
                },
            }
        );
        assert_eq!(
            expect("exact sum state by series", key),
            Merge {
                class: MergeClass::Distributive,
                final_step: FinalStep::SummaryMerge,
            }
        );
        assert_eq!(
            expect("exact avg state by series", key),
            Merge {
                class: MergeClass::Algebraic,
                final_step: FinalStep::SummaryMerge,
            }
        );
    }
    for name in [
        "increase per series",
        "rate per series",
        "counter state per series",
    ] {
        assert_eq!(expect(name, BySeries), Concatenate, "{name}");
        assert_eq!(
            expect(name, ByTime),
            NotMergeable {
                reason: NotMergeableReason::OrderSensitive
            },
            "{name}"
        );
    }
}

// ---------------------------------------------------------------------------
// Operators classified not mergeable.

/// Whether `copies` copies' outputs of `case` under `key`, joined by any
/// final step a merge could use (each copy's output concatenated, or
/// re-aggregated per group by sum, min, max or mean of the copies' values),
/// all differ from the single copy's output for `seed`. The rows are keys
/// followed by one Float64 value.
fn every_join_differs(case: &Case, key: PartitionKey, copies: usize, seed: u64) -> bool {
    let samples = samples(seed);
    let store = store(&samples, key, copies);
    let single = run(
        &(case.readout)((case.build)(scan(case.input, None))),
        None,
        &store,
    );
    let per_copy: Vec<Vec<Vec<Value>>> = (0..copies)
        .map(|i| {
            run(
                &(case.readout)((case.build)(scan(case.input, Some(i)))),
                None,
                &store,
            )
        })
        .collect();
    let concatenated: Vec<Vec<Value>> = per_copy.iter().flatten().cloned().collect();
    let mut joins = vec![concatenated.clone()];
    let mut groups: std::collections::BTreeMap<String, (Vec<Value>, Vec<f64>)> = Default::default();
    for row in &concatenated {
        let (keys, value) = row.split_at(row.len() - 1);
        let entry = groups
            .entry(format!("{keys:?}"))
            .or_insert_with(|| (keys.to_vec(), vec![]));
        entry.1.push(number(&value[0]).unwrap_or(f64::NAN));
    }
    let fold = |f: fn(&[f64]) -> f64| -> Vec<Vec<Value>> {
        groups
            .values()
            .map(|(keys, values)| {
                let mut row = keys.clone();
                row.push(Value::Float64(f(values)));
                row
            })
            .collect()
    };
    joins.push(fold(|v| v.iter().sum()));
    joins.push(fold(|v| v.iter().copied().fold(f64::INFINITY, f64::min)));
    joins.push(fold(|v| {
        v.iter().copied().fold(f64::NEG_INFINITY, f64::max)
    }));
    joins.push(fold(|v| v.iter().sum::<f64>() / v.len() as f64));
    let single = printed(&single);
    joins.iter().all(|join| printed(join) != single)
}

// Operators classified `NotMergeable` give a different answer when split:
// an exact median (holistic) split by time or across series, and `increase`
// and `rate` (order-sensitive) split by time, where each copy loses the
// increase across its range's boundary. No final step a merge could use
// recovers the single copy's answer.
#[test]
fn not_mergeable_operators_differ_when_split() {
    use PartitionKey::{BySeries, ByTime};
    let cases: Vec<(Case, PartitionKey, NotMergeableReason)> = vec![
        (
            Case {
                name: "exact median by series",
                input: Input::Relation,
                build: |child| {
                    aggregate(
                        child,
                        vec![SERIES_COLUMN],
                        vec![AggIntent::Quantile {
                            col: Some(VALUE),
                            q: Slot::Value(0.5),
                        }],
                    )
                },
                readout: rows_as_is,
            },
            ByTime,
            NotMergeableReason::Holistic,
        ),
        (
            Case {
                name: "exact median (global)",
                input: Input::Relation,
                build: |child| {
                    aggregate(
                        child,
                        vec![],
                        vec![AggIntent::Quantile {
                            col: Some(VALUE),
                            q: Slot::Value(0.5),
                        }],
                    )
                },
                readout: rows_as_is,
            },
            BySeries,
            NotMergeableReason::Holistic,
        ),
        (
            Case {
                name: "increase per series",
                input: Input::Series,
                build: |child| per_series(child, AggIntent::Increase),
                readout: rows_as_is,
            },
            ByTime,
            NotMergeableReason::OrderSensitive,
        ),
        (
            Case {
                name: "rate per series",
                input: Input::Series,
                build: |child| per_series(child, AggIntent::Rate),
                readout: rows_as_is,
            },
            ByTime,
            NotMergeableReason::OrderSensitive,
        ),
    ];
    for (case, key, reason) in &cases {
        assert_eq!(
            classify(case, *key),
            Mergeability::NotMergeable { reason: *reason },
            "{} {key:?}",
            case.name
        );
        for seed in SEEDS {
            for copies in [2, 4] {
                assert!(
                    every_join_differs(case, *key, copies, seed),
                    "{} {key:?}: {copies} copies joined give the single copy's answer, seed {seed}",
                    case.name
                );
            }
        }
    }
}

// A counter state split by time is classified `NotMergeable`
// (order-sensitive), so its copies' states, merged anyway, must not give
// the single copy's increase. They do: the executor's `SummaryMerge` joins
// the states of consecutive time ranges with the reset between them, as
// the capability table's `DisjointInTime` merge rule allows. Either the
// classification is too strict here or the merge is not meant to be used.
#[test]
#[ignore = "inconsistency: mergeability refuses counter states split by time \
            (OrderSensitive), but the executor's SummaryMerge of the copies' states \
            equals the single copy's increase, resets on copy boundaries included; see #978"]
fn counter_states_classified_not_mergeable_by_time_differ_when_split() {
    let case = Case {
        name: "counter state per series",
        input: Input::Series,
        build: |child| {
            summary(
                range(child),
                exact(ExactKind::Counter, ExactParams::Counter),
                value_update(),
                Reduction::PerEntity,
            )
        },
        readout: increase_readout,
    };
    let classified = classify(&case, PartitionKey::ByTime);
    assert_eq!(
        classified,
        Mergeability::NotMergeable {
            reason: NotMergeableReason::OrderSensitive
        }
    );
    // What the executor does with the merge the classification refuses.
    let merge = Mergeability::Merge {
        class: MergeClass::Algebraic,
        final_step: FinalStep::SummaryMerge,
    };
    let mut equal = true;
    for seed in SEEDS {
        let samples = samples(seed);
        for copies in [2, 4] {
            let store = store(&samples, PartitionKey::ByTime, copies);
            let (single, joined) = single_and_joined(&case, &merge, copies, None, &store);
            equal &= printed(&single) == printed(&joined);
        }
    }
    assert!(
        !equal,
        "the counter states of time partitions merge into the single copy's increase, \
         though mergeability refuses the merge"
    );
}

// ---------------------------------------------------------------------------
// Sketch summaries.

/// A sketch summary, its θ, the statistic read and how far the merged
/// readout may be from the exact answer.
struct SketchCase {
    algorithm: SketchAlgorithm,
    parameters: SketchParams,
    update: fn() -> SummaryUpdate,
    statistics: Vec<SketchStatistic>,
}

fn item_column() -> SummaryInputExpr {
    SummaryInputExpr::Column(ColumnRef::Named("item".into()))
}

fn sketch_cases() -> Vec<SketchCase> {
    let quantiles = || {
        [0.01, 0.1, 0.5, 0.9, 0.99]
            .into_iter()
            .map(|q| SketchStatistic::Quantile { q })
            .collect::<Vec<_>>()
    };
    vec![
        SketchCase {
            algorithm: SketchAlgorithm::KLL,
            parameters: SketchParams::Kll { k: 132 },
            update: value_update,
            statistics: quantiles(),
        },
        SketchCase {
            algorithm: SketchAlgorithm::DDSketch,
            parameters: SketchParams::DDSketch { alpha: 0.01 },
            update: value_update,
            statistics: quantiles(),
        },
        SketchCase {
            algorithm: SketchAlgorithm::HLL,
            parameters: SketchParams::Hll { precision: 13 },
            update: || SummaryUpdate::column(ColumnRef::Named("item".into())),
            statistics: vec![SketchStatistic::Cardinality],
        },
        SketchCase {
            algorithm: SketchAlgorithm::CountMinSketch,
            parameters: SketchParams::Cms {
                width: 272,
                depth: 5,
            },
            update: || SummaryUpdate {
                item: Some(item_column()),
                weight: SummaryInputExpr::Constant(1.0),
            },
            statistics: [0, 1, 2, 10, 100, 1_000]
                .into_iter()
                .map(|n| SketchStatistic::PointCount {
                    key: ColumnRef::Named("item".into()),
                    value: Some(format!("i{n}")),
                })
                .chain([SketchStatistic::PointCount {
                    key: ColumnRef::SampleValue,
                    value: None,
                }])
                .collect(),
        },
    ]
}

/// The exact answer of `statistic` over `samples`.
fn truth(statistic: &SketchStatistic, samples: &[Sample]) -> f64 {
    match statistic {
        SketchStatistic::Cardinality => {
            let items: std::collections::BTreeSet<u64> = samples.iter().map(|s| s.item).collect();
            items.len() as f64
        }
        SketchStatistic::PointCount { value: None, .. } => samples.len() as f64,
        SketchStatistic::PointCount {
            value: Some(item), ..
        } => samples
            .iter()
            .filter(|s| format!("i{}", s.item) == *item)
            .count() as f64,
        other => panic!("no exact answer for {other:?}"),
    }
}

/// Whether `estimate` of `statistic` over `samples` is within the
/// single-state error bound of `case`'s θ: the bound
/// `asap-accuracy` uses for the planner (KLL: rank error
/// `2.296 / k^0.9723` at 99%; DDSketch: relative error α; HLL: three
/// relative standard errors `1.04 / √(2^p)`; Count-Min: never below the
/// count, above it by at most `e / width` of the total).
fn within_bound(
    case: &SketchCase,
    statistic: &SketchStatistic,
    estimate: f64,
    samples: &[Sample],
) -> bool {
    let mut values: Vec<f64> = samples.iter().map(|s| s.value).collect();
    values.sort_by(f64::total_cmp);
    let n = values.len() as f64;
    match (&case.parameters, statistic) {
        (SketchParams::Kll { k }, SketchStatistic::Quantile { q }) => {
            let epsilon = 2.296 / f64::from(*k).powf(0.9723);
            let below = values.partition_point(|v| *v < estimate) as f64 / n;
            let at_most = values.partition_point(|v| *v <= estimate) as f64 / n;
            below <= q + epsilon && at_most >= q - epsilon
        }
        (SketchParams::DDSketch { alpha }, SketchStatistic::Quantile { q }) => {
            let rank = q * (n - 1.0);
            let (low, high) = (values[rank.floor() as usize], values[rank.ceil() as usize]);
            estimate >= low * (1.0 - alpha) - 1e-9 && estimate <= high * (1.0 + alpha) + 1e-9
        }
        (SketchParams::Hll { precision }, SketchStatistic::Cardinality) => {
            let exact = truth(statistic, samples);
            let error = 3.0 * 1.04 / 2f64.powi(i32::from(*precision)).sqrt();
            (estimate - exact).abs() <= error * exact
        }
        (SketchParams::Cms { width, .. }, SketchStatistic::PointCount { .. }) => {
            let exact = truth(statistic, samples);
            estimate >= exact && estimate <= exact + std::f64::consts::E / f64::from(*width) * n
        }
        (parameters, statistic) => panic!("no bound for {parameters:?} {statistic:?}"),
    }
}

/// The readout of `statistic` from the state `state` gives: a
/// `SummaryEstimate` where the executor declares the readout; a
/// Count-Min item's count from the kernel of the merged state, as the
/// keyed evaluation reads it. With `stored`, each of its builds reads its
/// state as a stored view instead of building one over `store`.
fn sketch_readout(
    case: &SketchCase,
    statistic: &SketchStatistic,
    state: Rc<OperatorNode>,
    stored: &[(Rc<OperatorNode>, StoredState)],
    store: &Arc<InMemoryDataStore>,
) -> f64 {
    if !stored.is_empty() {
        let estimate = node(Operator::ASAP(ASAPOp::SummaryEstimate {
            summary_input: state,
            query: statistic.clone(),
        }));
        return match run_over_stored_states(&estimate, &case.parameters, stored).as_slice() {
            [row] => number(row.last().unwrap()).unwrap(),
            other => panic!("one estimate: {other:?}"),
        };
    }
    if let SketchStatistic::PointCount { value: Some(_), .. } = statistic {
        let rows = run(&state, Some(&case.parameters), store);
        let [row] = rows.as_slice() else {
            panic!("one global state: {rows:?}");
        };
        let Some(Value::Summary { state, .. }) = row.last() else {
            panic!("a summary state: {row:?}");
        };
        return state.estimate(statistic).unwrap();
    }
    let estimate = node(Operator::ASAP(ASAPOp::SummaryEstimate {
        summary_input: state,
        query: statistic.clone(),
    }));
    let rows = run(&estimate, Some(&case.parameters), store);
    match rows.as_slice() {
        [row] => number(row.last().unwrap()).unwrap(),
        other => panic!("one estimate: {other:?}"),
    }
}

/// A summary state the test builds itself and binds at a build node.
type StoredState = Arc<dyn AggregateCore>;

/// The KLL states of the single copy (over every sample's value) and of
/// each copy (over its partition under `key`), each with its compaction
/// coin seeded from `seed` and, for a copy, the copy's index. The
/// executor's KLL seeds its coin from the thread's RNG, so a bound miss
/// would not reproduce from the test's seed.
fn seeded_kll_states(
    k: u32,
    samples: &[Sample],
    key: PartitionKey,
    copies: usize,
    seed: u64,
) -> (StoredState, Vec<StoredState>) {
    let k = u16::try_from(k).expect("a listed k fits a u16");
    let state = |seed: u64, copy: Option<usize>| -> StoredState {
        let values = samples
            .iter()
            .filter(|s| copy.is_none_or(|copy| copy_of(s, key, copies) == copy))
            .map(|s| s.value);
        Arc::new(DatasketchesKLLAccumulator::seeded(k, seed, values))
    };
    let copy_states = (0..copies)
        .map(|i| state(seed.wrapping_add(i as u64 + 1), Some(i)))
        .collect();
    (state(seed, None), copy_states)
}

/// The rows of `root` at [`EVALUATION_MS`], compiled with sketch θ
/// `parameters`, with each build of `stored` a materialized view holding
/// its one global state (the store holds nothing else).
fn run_over_stored_states(
    root: &Rc<OperatorNode>,
    parameters: &SketchParams,
    stored: &[(Rc<OperatorNode>, StoredState)],
) -> Vec<Vec<Value>> {
    let (mut dag, nodes) =
        planner_types::test_support::forwarders::physical_asap_dag_at_query_time_with_node_ids(&[
            QueryRoot::Operator(root.clone()),
        ])
        .unwrap_or_else(|e| panic!("export: {e}"));
    set_build_parameters(&mut dag.nodes, Some(parameters));
    let id_of = |target: &Rc<OperatorNode>| {
        nodes
            .iter()
            .position(|n| Rc::ptr_eq(n, target))
            .expect("the node is exported") as u64
    };
    let view_ids: Vec<_> = stored.iter().map(|(build, _)| id_of(build)).collect();
    let views = views_at(&mut dag, &view_ids).unwrap_or_else(|e| panic!("views: {e}"));
    let id = id_of(root);
    let compiled = compile(&dag, &views, &[id]).unwrap_or_else(|e| panic!("compile: {e}"));
    let mut store = InMemoryDataStore::default();
    for (view, (build, state)) in views.iter().zip(stored) {
        let schema = compiled.output_schema(view.node_id as _).unwrap();
        let row = vec![Value::Summary {
            family: build.schema.fields.last().unwrap().dtype.clone(),
            state: state.clone(),
        }];
        let batch = Batch::try_new(schema, vec![row]).unwrap();
        store
            .append_materialized_view(view, (0, EVALUATION_MS), vec![batch])
            .unwrap();
    }
    let bound = compiled.instantiate(Arc::new(store)).unwrap();
    let context = RunContext::new(
        Scope::Query {
            evaluation_time_ms: EVALUATION_MS,
        },
        Limits::default(),
    )
    .unwrap();
    block_on(async {
        let mut stream = bound.execute(&[id], context).unwrap().remove(0);
        let mut rows = Vec::new();
        while let Some(batch) = stream.next().await {
            rows.extend(batch.unwrap_or_else(|e| panic!("run: {e}")).to_rows());
        }
        rows
    })
}

// Holistic statistics through mergeable sketches (KLL and DDSketch
// quantiles, an HLL distinct count, Count-Min item counts): a global build
// is classified `Merge { MergeableSummary, SummaryMerge }` under both
// partition keys, and the `SummaryMerge` of the copies' states answers
// within the error bound the capability table declares for a merged state
// (as one state built over the union), as the single copy does. The KLL
// states are built by the test with seeded compaction coins and read by the
// executor as stored views, so a bound miss reproduces from the seed.
#[test]
fn mergeable_sketches_stay_within_their_bound_when_split() {
    for case in sketch_cases() {
        let family = FieldDataType::Sketch(case.algorithm);
        let capability = SummaryTypeCapability::of(&family);
        // Over the range of every sample, so a build can also be a stored
        // view (a view reads a raw-data window).
        let build = |child| {
            summary(
                range(child),
                family.clone(),
                (case.update)(),
                Reduction::by(vec![]),
            )
        };
        for key in [PartitionKey::BySeries, PartitionKey::ByTime] {
            let operator = build(scan(Input::Relation, None));
            assert_eq!(
                mergeability(&operator.operator, &operator.schema, key),
                Mergeability::Merge {
                    class: MergeClass::MergeableSummary,
                    final_step: FinalStep::SummaryMerge,
                },
                "{:?} {key:?}",
                case.algorithm
            );
            for statistic in &case.statistics {
                assert_eq!(
                    capability.merged_error(statistic),
                    Some(MergedError::AsIfBuiltOverUnion),
                    "{:?} {statistic:?}",
                    case.algorithm
                );
                for seed in SEEDS {
                    let samples = samples(seed);
                    for copies in COPY_COUNTS {
                        let store = store(&samples, key, copies);
                        let single_build = build(scan(Input::Relation, None));
                        let copy_builds: Vec<_> = (0..copies)
                            .map(|i| build(scan(Input::Relation, Some(i))))
                            .collect();
                        // A KLL's states are seeded and stored; every other
                        // sketch's are built by the executor.
                        let (single_stored, copies_stored) = match case.parameters {
                            SketchParams::Kll { k } => {
                                let (single, copy_states) =
                                    seeded_kll_states(k, &samples, key, copies, seed);
                                (
                                    vec![(single_build.clone(), single)],
                                    copy_builds.iter().cloned().zip(copy_states).collect(),
                                )
                            }
                            _ => (vec![], vec![]),
                        };
                        let single =
                            sketch_readout(&case, statistic, single_build, &single_stored, &store);
                        let merged = node(Operator::ASAP(ASAPOp::SummaryMerge {
                            children: copy_builds.clone(),
                            group_by: None,
                        }));
                        let joined =
                            sketch_readout(&case, statistic, merged, &copies_stored, &store);
                        for (which, estimate) in [("single", single), ("merged", joined)] {
                            assert!(
                                within_bound(&case, statistic, estimate, &samples),
                                "{:?} {statistic:?} {key:?}, {copies} copies, seed {seed}: \
                                 {which} estimate {estimate} is outside the bound",
                                case.algorithm
                            );
                        }
                    }
                }
            }
        }
    }
}
