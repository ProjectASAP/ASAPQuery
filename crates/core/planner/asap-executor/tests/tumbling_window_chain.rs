//! A tumbling-window chain runs natively: each ingestion run builds the
//! chain's window ending at the run's end, the runtime appends it to its
//! time-indexed store, and a query run merges the windows the `TimeRange`
//! (and `TimeShift`) above the chain select; a chain built at query time
//! builds those windows in the query run. And a `TimeShift` with an `@`
//! anchor evaluates its input at the anchor's time.
use asap_executor::physical_planner::{compile, test_support::views_at};
use asap_executor::runtime::{Limits, RunContext, Scope};
use asap_executor::sources::InMemoryDataStore;
use asap_executor::values::Value;
use asap_executor::Batch;
use futures::{executor::block_on, StreamExt};
use planner_types::ir::operator::{AtModifier, Reduction, TimeShift};
use planner_types::ir::scalar::ColumnRef;
use planner_types::ir::schema::FieldDataType;
use planner_types::ir::Slot;
use planner_types::ir::{ASAPOp, NonASAPOp, Operator, OperatorNode, QueryRoot, TimeRangeKind};
use planner_types::plan::physical_asap_dag::{PhysicalASAPDAG, PhysicalASAPNodeId};
use planner_types::summary_type::{ExactKind, ExactParams, SummaryUpdate, VarianceReadout};
use std::collections::BTreeMap;
use std::rc::Rc;
use std::sync::Arc;
use std::time::Duration;

use crate::common::{id_of, node, run, samples_schema, source};

const MINUTE_MS: i64 = 60_000;
const WIDTH_MS: i64 = 10 * MINUTE_MS;
const HOUR_MS: i64 = 60 * MINUTE_MS;

fn scan() -> Rc<OperatorNode> {
    node(Operator::NonASAP(NonASAPOp::Scan {
        source: source(),
        predicates: vec![],
        schema: samples_schema(),
    }))
}

/// The exact per-`job` sum of `value`.
fn sum() -> FieldDataType {
    FieldDataType::ExactAggregate(ExactKind::Sum, ExactParams::Sum)
}

fn range(width_ms: i64, child: Rc<OperatorNode>) -> Rc<OperatorNode> {
    node(Operator::NonASAP(NonASAPOp::TimeRange {
        range: Slot::Value(Duration::from_millis(width_ms as u64)),
        kind: TimeRangeKind::Range,
        child,
    }))
}

fn shift(offset_ms: i64, at: Option<AtModifier>, child: Rc<OperatorNode>) -> Rc<OperatorNode> {
    node(Operator::NonASAP(NonASAPOp::TimeShift {
        shift: TimeShift { offset_ms, at },
        child,
    }))
}

/// The sum per job, finalized, of the states `states` gives.
fn finalized_sum(states: Rc<OperatorNode>) -> Rc<OperatorNode> {
    node(Operator::ASAP(ASAPOp::FinalizeExactAccumulator {
        child: states,
        counter_readout: None,
        variance_readout: None,
    }))
}

/// Two series, `a` and `b`, one sample per minute over `(0, 4h]`: `a` is
/// worth `t` minutes, `b` twice that.
fn samples() -> Vec<(&'static str, i64, f64)> {
    (1..=4 * 60)
        .flat_map(|minute| {
            let t = minute * MINUTE_MS;
            [("a", t, minute as f64), ("b", t, 2.0 * minute as f64)]
        })
        .collect()
}

/// The sum per job of the samples in `(start, end]`, computed directly.
fn direct_sums(start: i64, end: i64) -> BTreeMap<String, f64> {
    let mut sums = BTreeMap::new();
    for (job, t, value) in samples() {
        if start < t && t <= end {
            *sums.entry(job.to_string()).or_insert(0.0) += value;
        }
    }
    sums
}

fn store_with_samples() -> InMemoryDataStore {
    let schema = Arc::new(samples_schema());
    let rows = samples()
        .into_iter()
        .map(|(job, t, value)| {
            vec![
                Value::Utf8(job.into()),
                Value::Timestamp(t),
                Value::Float64(value),
            ]
        })
        .collect();
    let batch = Batch::try_new(schema.clone(), rows).unwrap();
    InMemoryDataStore::default()
        .with_raw_data(source(), schema, vec![batch])
        .unwrap()
}

/// `root`'s rows as a sum per job: its `job` and `Float64` columns.
fn sums_of(rows: Vec<Vec<Value>>) -> BTreeMap<String, f64> {
    rows.into_iter()
        .map(|row| {
            let job = row.iter().find_map(|value| match value {
                Value::Utf8(job) => Some(job.to_string()),
                _ => None,
            });
            let sum = row.iter().find_map(|value| match value {
                Value::Float64(sum) => Some(*sum),
                _ => None,
            });
            (job.unwrap(), sum.unwrap())
        })
        .collect()
}

/// `quantile`-style panel over a chain, with exact sums: the chain of
/// 10-minute windows over `latency`, built at ingestion and retained for
/// 2 h; query `now` merges the windows in `(T - 1h, T]`, query `shifted`
/// (`offset 1h`) those in `(T - 2h, T - 1h]`.
fn chain_plan() -> (PhysicalASAPDAG, PhysicalASAPNodeId, [PhysicalASAPNodeId; 2]) {
    let chain = node(Operator::ASAP(ASAPOp::SummaryTumblingWindowChain {
        child: scan(),
        summary_type: sum(),
        input: SummaryUpdate::column(ColumnRef::SampleValue),
        reduction: Reduction::by(vec![0]),
        filter: None,
        tumbling_window_width_ms: WIDTH_MS as u64,
    }));
    let merge = |windows| {
        node(Operator::ASAP(ASAPOp::SummaryMerge {
            children: vec![windows],
            group_by: None,
        }))
    };
    let now = finalized_sum(merge(range(HOUR_MS, chain.clone())));
    let shifted = finalized_sum(merge(range(HOUR_MS, shift(HOUR_MS, None, chain.clone()))));
    let (mut dag, nodes) =
        planner_types::test_support::forwarders::physical_asap_dag_at_query_time_with_node_ids(&[
            QueryRoot::Operator(now.clone()),
            QueryRoot::Operator(shifted.clone()),
        ])
        .unwrap();
    let chain_id = id_of(&nodes, &chain);
    // Stage 3 sets the chain's retention: the shifted query reads 2 h back.
    dag.nodes
        .iter_mut()
        .find(|node| node.id == chain_id)
        .unwrap()
        .retention_ms = Some(2 * HOUR_MS as u64);
    (
        dag,
        chain_id,
        [id_of(&nodes, &now), id_of(&nodes, &shifted)],
    )
}

// Ingestion runs build each 10-minute window of the chain into the store;
// at T = 4h the query merges the six windows of the last hour, and the
// shifted one the six of the hour before, each equal to the sum computed
// directly over the raw samples. Windows older than the retention are
// dropped, so a range reaching past it is refused.
#[test]
fn a_chain_built_at_ingestion_answers_queries_through_its_time_ranges() {
    let (mut dag, chain, [now, shifted]) = chain_plan();
    let views = views_at(&mut dag, &[chain as u64]).unwrap();
    assert_eq!(
        views[0].retention(),
        planner_types::plan::materialized_view::ViewRetention::BackFromNewestEvaluationMs(
            2 * HOUR_MS as u64
        )
    );
    dag.materialized_views().unwrap();
    assert_eq!(
        dag.refresh_window(chain),
        planner_types::plan::materialized_view::RefreshWindow::of_window(
            planner_types::plan::TimeWindow {
                ends_before_evaluation_ms: 0,
                length_ms: WIDTH_MS as u64,
            }
        )
    );
    let refresh = compile(&dag, &[], &[chain as u64]).unwrap();
    let query = compile(&dag, &views, &[now as u64, shifted as u64]).unwrap();
    let mut store = Arc::new(store_with_samples());
    let mut window_end = WIDTH_MS;
    let mut window_bytes = 0;
    while window_end <= 4 * HOUR_MS {
        let context = RunContext::new(
            Scope::Ingestion {
                window_start_ms: window_end - WIDTH_MS,
                window_end_ms: window_end,
            },
            Limits::default(),
        )
        .unwrap();
        let rows = {
            let refresh = refresh.instantiate(store.clone()).unwrap();
            run(&refresh, &[chain as u64], context).remove(0)
        };
        // One row per job, stamped with the window's end.
        assert_eq!(rows.len(), 2);
        assert!(rows
            .iter()
            .all(|row| matches!(row[0], Value::Timestamp(t) if t == window_end)));
        let schema = Arc::new(
            dag.nodes
                .iter()
                .find(|node| node.id == chain)
                .unwrap()
                .output_schema
                .clone(),
        );
        let batch = Batch::try_new(schema, rows).unwrap();
        // Its columns and states, before the store marks them as its own.
        window_bytes = batch.memory_bytes();
        Arc::get_mut(&mut store)
            .unwrap()
            .append_materialized_view(&views[0], (window_end - WIDTH_MS, window_end), vec![batch])
            .unwrap();
        window_end += WIDTH_MS;
    }
    // The store reports its 12 windows (2 h of 10-minute windows) with
    // their states, right after appending and after a query read them.
    assert_eq!(store.materialized_view_bytes(), 12 * window_bytes);
    let evaluation_time_ms = 4 * HOUR_MS;
    let context = RunContext::new(Scope::Query { evaluation_time_ms }, Limits::default()).unwrap();
    let answers = {
        let query = query.instantiate(store.clone()).unwrap();
        run(&query, &[now as u64, shifted as u64], context)
    };
    assert_eq!(store.materialized_view_bytes(), 12 * window_bytes);
    assert_eq!(
        sums_of(answers[0].clone()),
        direct_sums(evaluation_time_ms - HOUR_MS, evaluation_time_ms)
    );
    assert_eq!(
        sums_of(answers[1].clone()),
        direct_sums(
            evaluation_time_ms - 2 * HOUR_MS,
            evaluation_time_ms - HOUR_MS
        )
    );
    // At T = 3h the shifted query reads (1h, 2h], whose windows ended more
    // than 2 h before the newest one (4h) and are gone.
    let context = RunContext::new(
        Scope::Query {
            evaluation_time_ms: 3 * HOUR_MS,
        },
        Limits::default(),
    )
    .unwrap();
    let query = query.instantiate(store).unwrap();
    let error = block_on(async {
        let mut outputs = query.execute(&[shifted as u64], context).unwrap();
        let mut error = None;
        while let Some(batch) = outputs[0].next().await {
            if let Err(e) = batch {
                error = Some(e);
            }
        }
        error
    });
    assert!(error.is_some_and(|error| error.to_string().contains("no rows tiling")));
}

// A chain built at query time, of 1-minute windows over the raw samples,
// read by `sum_over_time(latency[5m])` and `sum_over_time(latency[5m]
// offset 1m)`: at T = 4h the run builds, from the `Scan`'s rows in `(T -
// 6m, T]`, one state per job and window `(T - (k+1)m, T - km]` stamped with
// its end, and the `TimeRange`s merge the windows of `(T - 5m, T]` and
// `(T - 6m, T - 1m]`, equal to the sums computed directly over the raw
// samples (one sample per minute, on the windows' ends).
#[test]
fn a_chain_built_at_query_time_answers_queries_through_its_time_ranges() {
    let chain = node(Operator::ASAP(ASAPOp::SummaryTumblingWindowChain {
        child: scan(),
        summary_type: sum(),
        input: SummaryUpdate::column(ColumnRef::SampleValue),
        reduction: Reduction::by(vec![0]),
        filter: None,
        tumbling_window_width_ms: MINUTE_MS as u64,
    }));
    let merge = |windows| {
        node(Operator::ASAP(ASAPOp::SummaryMerge {
            children: vec![windows],
            group_by: None,
        }))
    };
    let now = finalized_sum(merge(range(5 * MINUTE_MS, chain.clone())));
    let shifted = finalized_sum(merge(range(
        5 * MINUTE_MS,
        shift(MINUTE_MS, None, chain.clone()),
    )));
    let (dag, nodes) =
        planner_types::test_support::forwarders::physical_asap_dag_at_query_time_with_node_ids(&[
            QueryRoot::Operator(now.clone()),
            QueryRoot::Operator(shifted.clone()),
        ])
        .unwrap();
    let chain_node = dag
        .nodes
        .iter()
        .find(|node| node.id == id_of(&nodes, &chain))
        .unwrap();
    assert_eq!(
        chain_node.output_state.timing,
        planner_types::ir::properties::ExecutionTiming::QueryTime
    );
    let roots = [id_of(&nodes, &now) as u64, id_of(&nodes, &shifted) as u64];
    let query = compile(&dag, &[], &roots).unwrap();
    let evaluation_time_ms = 4 * HOUR_MS;
    let context = RunContext::new(Scope::Query { evaluation_time_ms }, Limits::default()).unwrap();
    let answers = {
        let query = query.instantiate(Arc::new(store_with_samples())).unwrap();
        run(&query, &roots, context)
    };
    assert_eq!(
        sums_of(answers[0].clone()),
        direct_sums(evaluation_time_ms - 5 * MINUTE_MS, evaluation_time_ms)
    );
    assert_eq!(
        sums_of(answers[1].clone()),
        direct_sums(
            evaluation_time_ms - 6 * MINUTE_MS,
            evaluation_time_ms - MINUTE_MS
        )
    );
}

// `sum_over_time(latency[5m] offset 1h)` over a stored chain of 1-minute
// windows and a stored `TimeShift(1h)` above it, both views at ingestion
// time, run in one query run with no view bound: both are computed here
// for their readers. At T = 4h the shift reads `(T - 1h - 5m, T - 1h]` =
// `(175m, 180m]`, so the chain builds those five windows from the raw
// samples: `a` = 176 + 177 + 178 + 179 + 180 = 890, `b` twice that.
#[test]
fn an_unbound_stored_time_shift_over_an_unbound_chain_reads_its_readers_windows() {
    let chain = node(Operator::ASAP(ASAPOp::SummaryTumblingWindowChain {
        child: scan(),
        summary_type: sum(),
        input: SummaryUpdate::column(ColumnRef::SampleValue),
        reduction: Reduction::by(vec![0]),
        filter: None,
        tumbling_window_width_ms: MINUTE_MS as u64,
    }));
    let shifted_windows = shift(HOUR_MS, None, chain.clone());
    let shifted = finalized_sum(node(Operator::ASAP(ASAPOp::SummaryMerge {
        children: vec![range(5 * MINUTE_MS, shifted_windows.clone())],
        group_by: None,
    })));
    let (mut dag, nodes) =
        planner_types::test_support::forwarders::physical_asap_dag_at_query_time_with_node_ids(&[
            QueryRoot::Operator(shifted.clone()),
        ])
        .unwrap();
    let stored = [id_of(&nodes, &chain), id_of(&nodes, &shifted_windows)];
    views_at(&mut dag, &stored.map(|id| id as u64)).unwrap();
    for id in stored {
        assert_eq!(
            dag.nodes
                .iter()
                .find(|node| node.id == id)
                .unwrap()
                .output_state
                .timing,
            planner_types::ir::properties::ExecutionTiming::IngestionTime
        );
    }
    let root = id_of(&nodes, &shifted) as u64;
    let query = compile(&dag, &[], &[root]).unwrap();
    let context = RunContext::new(
        Scope::Query {
            evaluation_time_ms: 4 * HOUR_MS,
        },
        Limits::default(),
    )
    .unwrap();
    let answers = {
        let query = query.instantiate(Arc::new(store_with_samples())).unwrap();
        run(&query, &[root], context)
    };
    assert_eq!(
        sums_of(answers[0].clone()),
        BTreeMap::from([("a".to_string(), 890.0), ("b".to_string(), 1780.0)])
    );
}

// `sum_over_time(latency[5m] @ end())` in a range request over (1h, 3h]:
// every step's run evaluates the sum over the request's last five minutes,
// `(3h - 5m, 3h]`; an instant query (no request bounds) over its own last
// five minutes.
#[test]
fn a_time_shift_at_end_evaluates_its_input_at_the_requests_end() {
    let per_job = node(Operator::ASAP(ASAPOp::SummaryAgg {
        child: range(5 * MINUTE_MS, scan()),
        summary_type: sum(),
        input: SummaryUpdate::column(ColumnRef::SampleValue),
        reduction: Reduction::by(vec![0]),
        filter: None,
    }));
    let anchored = shift(0, Some(AtModifier::End), finalized_sum(per_job));
    let (dag, nodes) =
        planner_types::test_support::forwarders::physical_asap_dag_at_query_time_with_node_ids(&[
            QueryRoot::Operator(anchored.clone()),
        ])
        .unwrap();
    let root = id_of(&nodes, &anchored) as u64;
    let query = compile(&dag, &[], &[root]).unwrap();
    assert_eq!(query.operator_name(root), Some("TimeShift"));
    let query = query.instantiate(Arc::new(store_with_samples())).unwrap();
    let (start, end) = (HOUR_MS, 3 * HOUR_MS);
    for step in [start, 2 * HOUR_MS, end] {
        let context = RunContext::new(
            Scope::Query {
                evaluation_time_ms: step,
            },
            Limits::default(),
        )
        .unwrap()
        .with_query_range(start, end)
        .unwrap();
        assert_eq!(
            sums_of(run(&query, &[root], context).remove(0)),
            direct_sums(end - 5 * MINUTE_MS, end),
            "step {step}"
        );
    }
    let instant = RunContext::new(
        Scope::Query {
            evaluation_time_ms: 2 * HOUR_MS,
        },
        Limits::default(),
    )
    .unwrap();
    assert_eq!(
        sums_of(run(&query, &[root], instant).remove(0)),
        direct_sums(2 * HOUR_MS - 5 * MINUTE_MS, 2 * HOUR_MS)
    );
}

/// `sum_over_time(latency[5m] offset <shift_ms>)` answered two ways, each
/// in its own query run at `evaluation_time_ms`: through a chain of
/// 1-minute windows over `TimeShift(shift_ms)`, and by the raw-scan plan (a
/// per-job sum over `TimeRange(5m)` over the same shift). With
/// `chain_is_unbound_view`, the chain is an ingestion-time view the run
/// does not bind, so it is built for its readers, as a query-time chain
/// is. With `filter_above_shift`, the chain reads the shift through a
/// `Filter` that keeps every row. Returns (through the chain, raw scan).
fn chain_over_shift_and_raw_scan_answers(
    shift_ms: i64,
    chain_is_unbound_view: bool,
    filter_above_shift: bool,
    evaluation_time_ms: i64,
) -> (BTreeMap<String, f64>, BTreeMap<String, f64>) {
    let shifted_rows = || {
        let shifted = shift(shift_ms, None, scan());
        match filter_above_shift {
            true => node(Operator::NonASAP(NonASAPOp::Filter {
                pred: planner_types::ir::Predicate(planner_types::ir::ScalarExpr::Literal(
                    planner_types::ir::scalar::ScalarValue::Boolean(true),
                )),
                child: shifted,
            })),
            false => shifted,
        }
    };
    let chain = node(Operator::ASAP(ASAPOp::SummaryTumblingWindowChain {
        child: shifted_rows(),
        summary_type: sum(),
        input: SummaryUpdate::column(ColumnRef::SampleValue),
        reduction: Reduction::by(vec![0]),
        filter: None,
        tumbling_window_width_ms: MINUTE_MS as u64,
    }));
    let through_chain = finalized_sum(node(Operator::ASAP(ASAPOp::SummaryMerge {
        children: vec![range(5 * MINUTE_MS, chain.clone())],
        group_by: None,
    })));
    let raw_scan = finalized_sum(node(Operator::ASAP(ASAPOp::SummaryAgg {
        child: range(5 * MINUTE_MS, shift(shift_ms, None, scan())),
        summary_type: sum(),
        input: SummaryUpdate::column(ColumnRef::SampleValue),
        reduction: Reduction::by(vec![0]),
        filter: None,
    })));
    let answer = |root: &Rc<OperatorNode>, view: Option<&Rc<OperatorNode>>| {
        let (mut dag, nodes) =
            planner_types::test_support::forwarders::physical_asap_dag_at_query_time_with_node_ids(
                &[QueryRoot::Operator(root.clone())],
            )
            .unwrap();
        if let Some(view) = view {
            views_at(&mut dag, &[id_of(&nodes, view) as u64]).unwrap();
        }
        let root = id_of(&nodes, root) as u64;
        let query = compile(&dag, &[], &[root]).unwrap();
        let context =
            RunContext::new(Scope::Query { evaluation_time_ms }, Limits::default()).unwrap();
        let query = query.instantiate(Arc::new(store_with_samples())).unwrap();
        sums_of(run(&query, &[root], context).remove(0))
    };
    (
        answer(&through_chain, chain_is_unbound_view.then_some(&chain)),
        answer(&raw_scan, None),
    )
}

// A chain of 1-minute windows built for its readers over `TimeShift(s)`
// (ProjectASAP/ASAPPlanner#1336), at query time or as an unbound ingestion-time view, read by
// `TimeRange(5m)`: the query reads the raw window `(T - s - 5m, T - s]`,
// so the chain builds its windows from those rows. Samples are on whole
// minutes, so at T = 4 h with s = 30 s the window holds the samples at
// T - 5m … T - 1m (`a` = 1185); a chain that ignores the shift keeps
// only `(T - 5m, T - 30 s]` and drops the sample at T - 5m (`a` = 950).
// Each answer equals the raw-scan plan's over the same shifted range.
#[test]
fn a_chain_built_for_its_readers_over_a_time_shift_reads_the_shifted_window() {
    for chain_is_unbound_view in [false, true] {
        for shift_ms in [30_000, 90_000, 2 * MINUTE_MS] {
            for evaluation_time_ms in [4 * HOUR_MS, 4 * HOUR_MS - 30_000] {
                let (through_chain, raw_scan) = chain_over_shift_and_raw_scan_answers(
                    shift_ms,
                    chain_is_unbound_view,
                    false,
                    evaluation_time_ms,
                );
                let case = format!(
                    "unbound view {chain_is_unbound_view}, shift {shift_ms} ms, T {evaluation_time_ms}"
                );
                assert_eq!(
                    raw_scan,
                    direct_sums(
                        evaluation_time_ms - shift_ms - 5 * MINUTE_MS,
                        evaluation_time_ms - shift_ms
                    ),
                    "{case}"
                );
                assert_eq!(through_chain, raw_scan, "{case}");
            }
        }
    }
}

/// A chain of 1-minute windows (exact sum per job) over `TimeShift(shift_ms)`.
fn chain_over_shift(shift_ms: i64) -> Rc<OperatorNode> {
    node(Operator::ASAP(ASAPOp::SummaryTumblingWindowChain {
        child: shift(shift_ms, None, scan()),
        summary_type: sum(),
        input: SummaryUpdate::column(ColumnRef::SampleValue),
        reduction: Reduction::by(vec![0]),
        filter: None,
        tumbling_window_width_ms: MINUTE_MS as u64,
    }))
}

/// The finalized sum per job of the windows `windows` selects.
fn merged_sum(windows: Rc<OperatorNode>) -> Rc<OperatorNode> {
    finalized_sum(node(Operator::ASAP(ASAPOp::SummaryMerge {
        children: vec![windows],
        group_by: None,
    })))
}

/// The answers of `roots` at `evaluation_time_ms`, with `stored` (chains
/// and wider levels, narrowest first) materialized at ingestion time and
/// bound, refreshed as a runtime refreshes them: one ingestion run per
/// window of each one's refresh window (`PhysicalASAPDAG::refresh_window`)
/// over the last half hour, its states appended to the store with the span
/// of raw data they summarize. Each view keeps the retention the planner
/// sizes for it, how far back its readers read it
/// (`time_window::read_back_ms`). An error when the plan does not compile.
fn answers_from_stored_views(
    roots: &[Rc<OperatorNode>],
    stored: &[Rc<OperatorNode>],
    evaluation_time_ms: i64,
) -> Result<Vec<BTreeMap<String, f64>>, String> {
    let query_roots: Vec<QueryRoot> = roots.iter().cloned().map(QueryRoot::Operator).collect();
    let (mut dag, nodes) =
        planner_types::test_support::forwarders::physical_asap_dag_at_query_time_with_node_ids(
            &query_roots,
        )
        .unwrap();
    let stored_ids: Vec<PhysicalASAPNodeId> =
        stored.iter().map(|view| id_of(&nodes, view)).collect();
    views_at(
        &mut dag,
        &stored_ids.iter().map(|&id| id as u64).collect::<Vec<_>>(),
    )
    .map_err(|error| error.to_string())?;
    for &id in &stored_ids {
        let read_back_ms =
            planner_types::plan::time_window::read_back_ms(&dag, id, |_| 0).expect("bounded");
        dag.nodes
            .iter_mut()
            .find(|node| node.id == id)
            .unwrap()
            .retention_ms = Some(read_back_ms);
    }
    let views = dag
        .materialized_views()
        .map_err(|error| error.to_string())?;
    let root_ids: Vec<u64> = roots
        .iter()
        .map(|root| id_of(&nodes, root) as u64)
        .collect();
    let query = compile(&dag, &views, &root_ids).map_err(|error| error.to_string())?;
    let mut store = Arc::new(store_with_samples());
    for &id in &stored_ids {
        let view = views.iter().find(|view| view.node_id == id).unwrap();
        let refresh_window = dag.refresh_window(id).unwrap();
        let bound: Vec<_> = views
            .iter()
            .filter(|other| view.inputs.materialized_views.contains(&other.node_id))
            .cloned()
            .collect();
        let refresh = compile(&dag, &bound, &[id as u64]).map_err(|error| error.to_string())?;
        let schema = Arc::new(
            dag.nodes
                .iter()
                .find(|node| node.id == id)
                .unwrap()
                .output_schema
                .clone(),
        );
        let width_ms = refresh_window.width_ms as i64;
        let last_end_ms = evaluation_time_ms - refresh_window.phase_ms as i64;
        for k in (0..30 * MINUTE_MS / width_ms).rev() {
            let window_end_ms = last_end_ms - k * width_ms;
            let context = RunContext::new(
                Scope::Ingestion {
                    window_start_ms: window_end_ms - width_ms,
                    window_end_ms,
                },
                Limits::default(),
            )
            .unwrap();
            let rows = {
                let refresh = refresh.instantiate(store.clone()).unwrap();
                run(&refresh, &[id as u64], context).remove(0)
            };
            Arc::get_mut(&mut store)
                .unwrap()
                .append_materialized_view(
                    view,
                    (window_end_ms - width_ms, window_end_ms),
                    vec![Batch::try_new(schema.clone(), rows).unwrap()],
                )
                .unwrap();
        }
    }
    let context = RunContext::new(Scope::Query { evaluation_time_ms }, Limits::default()).unwrap();
    let query = query.instantiate(store).unwrap();
    let outputs =
        crate::common::run_roots(&query, &root_ids, context).map_err(|error| error.to_string())?;
    Ok(outputs
        .into_iter()
        .map(|batches| sums_of(batches.iter().flat_map(Batch::to_rows).collect()))
        .collect())
}

/// The raw-scan plan's answer to `sum_over_time(latency[5m] offset
/// <shift_ms>)` at `evaluation_time_ms`, checked against the sums computed
/// directly over the raw samples.
fn raw_scan_answer(shift_ms: i64, evaluation_time_ms: i64) -> BTreeMap<String, f64> {
    let (_, raw_scan) =
        chain_over_shift_and_raw_scan_answers(shift_ms, false, false, evaluation_time_ms);
    assert_eq!(
        raw_scan,
        direct_sums(
            evaluation_time_ms - shift_ms - 5 * MINUTE_MS,
            evaluation_time_ms - shift_ms
        )
    );
    raw_scan
}

// A chain of 1-minute windows stored at ingestion time over `TimeShift(s)`
// (ProjectASAP/ASAPPlanner#1704), with `s` below, equal to and above the window width and at
// refresh phases 0 and 30 s, read by `TimeRange(5m)` at whole-minute and
// other evaluation times, with the retention the planner sizes: the query
// reads the raw window `(T - s - 5m, T - s]`. The chain's windows are
// refreshed at phase `s mod 60 s` and each is read at its shifted end, so
// the merged windows are those five, and the view keeps them (its
// retention reaches `s` further back). Before the fix, the windows were
// stamped at their raw ends, and the query merged the windows of the
// unshifted `(T - 5m, T]` (`a` = 1140 at T = 3h50m with s = 120 s, where
// the raw scan answers 1130). Each answer equals the raw-scan plan's.
#[test]
fn a_stored_chain_over_a_time_shift_answers_the_shifted_window() {
    for shift_ms in [2 * MINUTE_MS, 90_000, MINUTE_MS, 30_000, 150_000, 330_000] {
        for evaluation_time_ms in [3 * HOUR_MS + 50 * MINUTE_MS, 4 * HOUR_MS - 15_000] {
            let chain = chain_over_shift(shift_ms);
            let root = merged_sum(range(5 * MINUTE_MS, chain.clone()));
            let case = format!("shift {shift_ms} ms, T {evaluation_time_ms}");
            let answers = answers_from_stored_views(&[root], &[chain], evaluation_time_ms)
                .unwrap_or_else(|error| panic!("{case}: {error}"));
            assert_eq!(
                answers[0],
                raw_scan_answer(shift_ms, evaluation_time_ms),
                "{case}"
            );
        }
    }
}

/// A chain of `width_ms` windows (exact sum per job) over
/// `TimeShift(shift_ms)`.
fn chain_of_width_over_shift(width_ms: i64, shift_ms: i64) -> Rc<OperatorNode> {
    node(Operator::ASAP(ASAPOp::SummaryTumblingWindowChain {
        child: shift(shift_ms, None, scan()),
        summary_type: sum(),
        input: SummaryUpdate::column(ColumnRef::SampleValue),
        reduction: Reduction::by(vec![0]),
        filter: None,
        tumbling_window_width_ms: width_ms as u64,
    }))
}

// Stored chains of 5-minute and 1-minute windows over `TimeShift(2m)`,
// levels of a 5-minute `TimeRangeCover`, each also read by a
// `TimeRange(5m)`: each view is read for the union of its readers'
// windows, 2 minutes further back, and the cover selects the windows by
// their shifted ends as the ranges do, so all three answer the raw-scan
// plan's sum. Read by the cover alone, the store would be read by the
// cover's window ends, which are not the spans the store keeps: that plan
// is refused.
#[test]
fn covers_over_stored_chains_over_a_time_shift() {
    let shift_ms = 2 * MINUTE_MS;
    let evaluation_time_ms = 3 * HOUR_MS + 50 * MINUTE_MS;
    let cover = |wide: &Rc<OperatorNode>, narrow: &Rc<OperatorNode>| {
        merged_sum(node(Operator::NonASAP(NonASAPOp::TimeRangeCover {
            offset_ms: 0,
            range: Duration::from_millis(5 * MINUTE_MS as u64),
            levels: vec![wide.clone(), narrow.clone()],
        })))
    };
    let (wide, narrow) = (
        chain_of_width_over_shift(5 * MINUTE_MS, shift_ms),
        chain_over_shift(shift_ms),
    );
    let roots = [
        cover(&wide, &narrow),
        merged_sum(range(5 * MINUTE_MS, wide.clone())),
        merged_sum(range(5 * MINUTE_MS, narrow.clone())),
    ];
    let answers = answers_from_stored_views(&roots, &[narrow, wide], evaluation_time_ms).unwrap();
    let raw_scan = raw_scan_answer(shift_ms, evaluation_time_ms);
    assert_eq!(answers, [raw_scan.clone(), raw_scan.clone(), raw_scan]);

    let (wide, narrow) = (
        chain_of_width_over_shift(5 * MINUTE_MS, shift_ms),
        chain_over_shift(shift_ms),
    );
    let error = answers_from_stored_views(
        &[cover(&wide, &narrow)],
        &[narrow, wide],
        evaluation_time_ms,
    )
    .expect_err("a cover alone over shifted stored chains is refused");
    assert!(
        error.contains("a time-range cover over a chain over a time shift"),
        "{error}"
    );
}

// A stored chain over `TimeShift(-2m)` read by `TimeRange(1m)` would be
// read for data after the evaluation time: the plan is refused (by the
// raw-data window check of the `Scan` below, before the chain's read).
#[test]
fn a_stored_chain_read_after_the_evaluation_time_is_refused() {
    let chain = chain_over_shift(-2 * MINUTE_MS);
    let root = merged_sum(range(MINUTE_MS, chain.clone()));
    let error = answers_from_stored_views(&[root], &[chain], 3 * HOUR_MS)
        .expect_err("a read after the evaluation time is refused");
    assert!(
        error.contains("read after the evaluation time") || error.contains("a negative offset"),
        "{error}"
    );
}

// 5-minute windows merged (`SummaryMergeWindows`) from a 1-minute chain
// over `TimeShift(s)`, read by `TimeRange(10m)`: the wider windows are
// refreshed at phase 0 and grouped from the epoch, which the narrower
// windows' shifted ends do not line up with, so the plan is refused,
// stored or built at query time, instead of answering `{}` or the wrong
// windows (the raw scan answers `a` = 1705 at T = 3h50m with s = 5 min).
#[test]
fn wider_windows_merged_from_a_chain_over_a_time_shift_are_refused() {
    for shift_ms in [5 * MINUTE_MS, 10 * MINUTE_MS, 30_000] {
        let narrow = chain_over_shift(shift_ms);
        let wide = node(Operator::ASAP(ASAPOp::SummaryMergeWindows {
            child: narrow.clone(),
            tumbling_window_width_ms: 5 * MINUTE_MS as u64,
        }));
        let root = merged_sum(range(10 * MINUTE_MS, wide.clone()));
        let stored = answers_from_stored_views(
            std::slice::from_ref(&root),
            &[narrow, wide],
            3 * HOUR_MS + 50 * MINUTE_MS,
        )
        .expect_err("stored wider windows over a shifted chain are refused");
        assert!(
            stored.contains("wider windows merged from a chain over a time shift"),
            "{stored}"
        );
        let (dag, nodes) =
            planner_types::test_support::forwarders::physical_asap_dag_at_query_time_with_node_ids(
                &[QueryRoot::Operator(root.clone())],
            )
            .unwrap();
        let Err(error) = compile(&dag, &[], &[id_of(&nodes, &root) as u64]) else {
            panic!("query-time wider windows over a shifted chain are refused");
        };
        assert!(
            error
                .to_string()
                .contains("wider windows merged from a chain over a time shift"),
            "{error}"
        );
    }
}

// A query-time chain reads `TimeShift(s)` through a `Filter` (ProjectASAP/ASAPPlanner#1704): a
// `Filter` passes its rows on with their own times, so the shift still
// moves the window the chain reads, and each answer equals the raw-scan
// plan's over the same shift (the `Filter` keeps every row). Before, the
// chain stopped looking for shifts at the `Filter` and kept the unshifted
// window (`a` = 1190 at T = 4 h with s = 30 s, where the raw scan answers
// 1185).
#[test]
fn a_chain_built_for_its_readers_reads_a_time_shift_through_a_filter() {
    for shift_ms in [30_000, 2 * MINUTE_MS] {
        {
            let evaluation_time_ms = 4 * HOUR_MS;
            let (through_chain, raw_scan) =
                chain_over_shift_and_raw_scan_answers(shift_ms, false, true, evaluation_time_ms);
            let case = format!("shift {shift_ms} ms");
            assert_eq!(
                raw_scan,
                direct_sums(
                    evaluation_time_ms - shift_ms - 5 * MINUTE_MS,
                    evaluation_time_ms - shift_ms
                ),
                "{case}"
            );
            assert_eq!(through_chain, raw_scan, "{case}");
        }
    }
}

/// The sample (`population` false) or population variance per job of the
/// samples in `(start, end]`, computed directly in two passes.
fn direct_variances(start: i64, end: i64, population: bool) -> BTreeMap<String, f64> {
    let mut values: BTreeMap<String, Vec<f64>> = BTreeMap::new();
    for (job, t, value) in samples() {
        if start < t && t <= end {
            values.entry(job.to_string()).or_default().push(value);
        }
    }
    values
        .into_iter()
        .map(|(job, values)| {
            let n = values.len() as f64;
            let mean = values.iter().sum::<f64>() / n;
            let squared_deviations: f64 = values.iter().map(|v| (v - mean) * (v - mean)).sum();
            let divisor = if population { n } else { n - 1.0 };
            (job, squared_deviations / divisor)
        })
        .collect()
}

// `stddev` and `stdvar` of the last hour per job, both read from one chain
// of 10-minute sum-of-squared-deviations windows built at ingestion: at
// T = 4h the query merges the six windows of `(3h, 4h]` once and reads the
// sample standard deviation and the population variance from them, equal
// (to 1e-12) to the two-pass values over the raw samples.
#[test]
fn a_sum_of_squared_deviations_chain_built_at_ingestion_answers_stddev_and_stdvar() {
    let moments = FieldDataType::ExactAggregate(
        ExactKind::SumOfSquaredDeviations,
        ExactParams::SumOfSquaredDeviations,
    );
    let chain = node(Operator::ASAP(ASAPOp::SummaryTumblingWindowChain {
        child: scan(),
        summary_type: moments,
        input: SummaryUpdate::column(ColumnRef::SampleValue),
        reduction: Reduction::by(vec![0]),
        filter: None,
        tumbling_window_width_ms: WIDTH_MS as u64,
    }));
    let merged = node(Operator::ASAP(ASAPOp::SummaryMerge {
        children: vec![range(HOUR_MS, chain.clone())],
        group_by: None,
    }));
    let read_as = |readout| {
        node(Operator::ASAP(ASAPOp::FinalizeExactAccumulator {
            child: merged.clone(),
            counter_readout: None,
            variance_readout: Some(readout),
        }))
    };
    let stddev = read_as(VarianceReadout::SampleStdDev);
    let stdvar = read_as(VarianceReadout::PopulationVariance);
    let (mut dag, nodes) =
        planner_types::test_support::forwarders::physical_asap_dag_at_query_time_with_node_ids(&[
            QueryRoot::Operator(stddev.clone()),
            QueryRoot::Operator(stdvar.clone()),
        ])
        .unwrap();
    let chain_id = id_of(&nodes, &chain);
    dag.nodes
        .iter_mut()
        .find(|node| node.id == chain_id)
        .unwrap()
        .retention_ms = Some(HOUR_MS as u64);
    let roots = [id_of(&nodes, &stddev) as u64, id_of(&nodes, &stdvar) as u64];
    let views = views_at(&mut dag, &[chain_id as u64]).unwrap();
    let refresh = compile(&dag, &[], &[chain_id as u64]).unwrap();
    let query = compile(&dag, &views, &roots).unwrap();
    let mut store = Arc::new(store_with_samples());
    let schema = Arc::new(
        dag.nodes
            .iter()
            .find(|node| node.id == chain_id)
            .unwrap()
            .output_schema
            .clone(),
    );
    for window_end in (1..=4 * HOUR_MS / WIDTH_MS).map(|i| i * WIDTH_MS) {
        let context = RunContext::new(
            Scope::Ingestion {
                window_start_ms: window_end - WIDTH_MS,
                window_end_ms: window_end,
            },
            Limits::default(),
        )
        .unwrap();
        let rows = {
            let refresh = refresh.instantiate(store.clone()).unwrap();
            run(&refresh, &[chain_id as u64], context).remove(0)
        };
        let batch = Batch::try_new(schema.clone(), rows).unwrap();
        Arc::get_mut(&mut store)
            .unwrap()
            .append_materialized_view(&views[0], (window_end - WIDTH_MS, window_end), vec![batch])
            .unwrap();
    }
    let evaluation_time_ms = 4 * HOUR_MS;
    let context = RunContext::new(Scope::Query { evaluation_time_ms }, Limits::default()).unwrap();
    let answers = {
        let query = query.instantiate(store).unwrap();
        run(&query, &roots, context)
    };
    let start = evaluation_time_ms - HOUR_MS;
    let sample_stddevs: BTreeMap<String, f64> = direct_variances(start, evaluation_time_ms, false)
        .into_iter()
        .map(|(job, variance)| (job, variance.sqrt()))
        .collect();
    let population_variances = direct_variances(start, evaluation_time_ms, true);
    for (answer, expected) in [
        (sums_of(answers[0].clone()), sample_stddevs),
        (sums_of(answers[1].clone()), population_variances),
    ] {
        assert_eq!(answer.len(), 2, "{answer:?}");
        for (job, value) in &expected {
            let read = answer[job];
            assert!(
                (read - value).abs() <= 1e-12 * value,
                "{job}: {read} vs {value}"
            );
        }
    }
}
