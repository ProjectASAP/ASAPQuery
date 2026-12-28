//! Maintenance -> stored tumbling-window state -> independently bound query execution.
use crate::physical_common;
use asap_executor::sources::InMemoryDataStore;
use asap_executor::{
    operators::Operator,
    physical_planner::{compile, test_support::views_at, CompiledPhysicalDAG},
    plan::{PhysicalDAG, PhysicalOperator, PlanProperties},
    runtime::{Input, Limits, OutputStream, RunContext, Scope},
    summary_kernels::datasketches_kll::DatasketchesKLLAccumulator,
    values::{SchemaRef, Value},
    AggregateCore, Batch, Error,
};
use asap_types::ir::operator::arguments::TimeShift;
use asap_types::ir::operator::{GroupKeys, Reduction, Source};
use asap_types::ir::scalar::ColumnRef;
use asap_types::ir::schema::{DataType, Field, FieldDataType, Schema};
use asap_types::ir::Slot;
use asap_types::ir::{ASAPOp, NonASAPOp, OperatorNode, QueryRoot, TimeRangeKind};
use asap_types::plan::materialized_view::{MaterializedView, ViewStateKey};
use asap_types::plan::physical_asap_dag::PhysicalASAPDAG;
use asap_types::plan::physical_asap_dag::ViewCoverage;
use asap_types::stages::{Lifetime, StorageMedium};
use asap_types::summary_type::{SketchAlgorithm, SketchStatistic, SummaryUpdate};
use futures::{executor::block_on, StreamExt};
use std::{
    rc::Rc,
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    },
};

const TUMBLING_WINDOW_WIDTH_MS: i64 = 60_000;

fn kll() -> FieldDataType {
    FieldDataType::Sketch(SketchAlgorithm::KLL)
}
/// `t(ts, value)`, time index `ts`.
fn table_schema() -> Schema {
    Schema::with_time_index(
        vec![
            Field::plain("ts", DataType::Timestamp, false),
            Field::plain("value", DataType::Float64, false),
        ],
        0,
        vec![],
    )
}
fn query_scope() -> Scope {
    Scope::Query {
        evaluation_time_ms: 300_000,
    }
}

/// p50 and p99 of one KLL (k = 200) merged from five one-minute tumbling windows of
/// `t`, each tumbling window a materialized view.
struct Fixture {
    dag: PhysicalASAPDAG,
    /// Tumbling window `i` reads the minute ending `i` minutes before the evaluation time.
    tumbling_windows: Vec<u64>,
    views: Vec<MaterializedView>,
    merge: u64,
    p50: u64,
    p99: u64,
}
fn fixture() -> Fixture {
    fixture_with(200)
}
/// [`fixture`] with KLL `k` in place of 200.
fn fixture_with(k: u32) -> Fixture {
    let new = |operator| OperatorNode::new_shared(operator).unwrap();
    let scan = new(asap_types::ir::Operator::NonASAP(NonASAPOp::Scan {
        source: Source::Table {
            table_ref: "t".into(),
        },
        predicates: vec![],
        schema: table_schema(),
    }));
    let tumbling_windows: Vec<Rc<OperatorNode>> = (0..5)
        .map(|i| {
            let shifted = new(asap_types::ir::Operator::NonASAP(NonASAPOp::TimeShift {
                shift: TimeShift {
                    offset_ms: i * TUMBLING_WINDOW_WIDTH_MS,
                    at: None,
                },
                child: scan.clone(),
            }));
            let range = new(asap_types::ir::Operator::NonASAP(NonASAPOp::TimeRange {
                range: Slot::Value(std::time::Duration::from_millis(
                    TUMBLING_WINDOW_WIDTH_MS as u64,
                )),
                kind: TimeRangeKind::Range,
                child: shifted,
            }));
            new(asap_types::ir::Operator::ASAP(ASAPOp::SummaryAgg {
                child: range,
                summary_type: kll(),
                input: SummaryUpdate::column(ColumnRef::Named("value".into())),
                reduction: Reduction::Reduce(GroupKeys::default()),
                filter: None,
            }))
        })
        .collect();
    let merge = new(asap_types::ir::Operator::ASAP(ASAPOp::SummaryMerge {
        children: tumbling_windows.clone(),
        group_by: None,
    }));
    let estimate = |q| {
        new(asap_types::ir::Operator::ASAP(ASAPOp::SummaryEstimate {
            summary_input: merge.clone(),
            query: SketchStatistic::Quantile { q },
        }))
    };
    let roots = [
        QueryRoot::Operator(estimate(0.5)),
        QueryRoot::Operator(estimate(0.99)),
    ];
    let (mut dag, operator_node_of_id) =
        asap_types::test_support::forwarders::physical_asap_dag_at_query_time_with_node_ids(&roots)
            .unwrap();
    asap_executor::physical_planner::test_support::set_build_parameters(
        &mut dag.nodes,
        Some(&asap_types::summary_type::SketchParams::Kll { k }),
    );
    let mut tumbling_window_ids = vec![0; 5];
    let (mut merge, mut p50, mut p99) = (0, 0, 0);
    for node in &dag.nodes {
        let id = node.id as u64;
        match &operator_node_of_id[node.id].operator {
            asap_types::ir::Operator::ASAP(ASAPOp::SummaryAgg { child, .. }) => {
                let shift = match child.children()[0].non_asap() {
                    Some(NonASAPOp::TimeShift { shift, .. }) => shift.offset_ms,
                    _ => unreachable!("a tumbling window reads a shifted range"),
                };
                tumbling_window_ids[(shift / TUMBLING_WINDOW_WIDTH_MS) as usize] = id;
            }
            asap_types::ir::Operator::ASAP(ASAPOp::SummaryMerge { .. }) => merge = id,
            asap_types::ir::Operator::ASAP(ASAPOp::SummaryEstimate {
                query: SketchStatistic::Quantile { q },
                ..
            }) => match q {
                0.5 => p50 = id,
                _ => p99 = id,
            },
            _ => {}
        }
    }
    // The five tumbling windows compute one thing: one definition.
    for node in dag
        .nodes
        .iter_mut()
        .filter(|node| tumbling_window_ids.contains(&(node.id as u64)))
    {
        node.view_coverage = Some(ViewCoverage::new("kll of t.value".into(), vec![]));
    }
    let views = views_at(&mut dag, &tumbling_window_ids).unwrap();
    Fixture {
        dag,
        tumbling_windows: tumbling_window_ids,
        views,
        merge,
        p50,
        p99,
    }
}
fn schema_of(dag: &PhysicalASAPDAG, id: u64) -> SchemaRef {
    Arc::new(
        dag.nodes
            .iter()
            .find(|node| node.id as u64 == id)
            .unwrap()
            .output_schema
            .clone(),
    )
}
/// Run `plan` against `store`; the first error of any root, if one fails.
fn try_execute(
    plan: &CompiledPhysicalDAG,
    store: InMemoryDataStore,
    scope: Scope,
) -> Result<Vec<Vec<Batch>>, Error> {
    let dag = plan.instantiate(Arc::new(store))?;
    block_on(async {
        let streams = dag.execute(plan.roots(), RunContext::new(scope, Limits::default())?)?;
        let mut outputs = Vec::new();
        for mut stream in streams {
            let mut batches = Vec::new();
            while let Some(batch) = stream.next().await {
                batches.push((*batch?).clone());
            }
            outputs.push(batches);
        }
        Ok(outputs)
    })
}
fn summary(batch: &Batch) -> Arc<dyn AggregateCore> {
    batch.to_rows()[0]
        .iter()
        .find_map(|value| match value {
            Value::Summary { state, .. } => Some(state.clone()),
            _ => None,
        })
        .expect("missing KLL")
}
/// Tumbling window `tumbling_window`'s state, built by `maintenance` (the newest tumbling window's build) in
/// the ingestion run of `(tumbling_window, tumbling_window + 1]` minutes.
fn tumbling_window_state(maintenance: &CompiledPhysicalDAG, tumbling_window: i64) -> Batch {
    // Twenty samples in each (start,end] one-minute tumbling window; k=200 avoids
    // compaction so quantiles and sample counts have deterministic oracles.
    let schema = Arc::new(table_schema());
    let rows = (0..20)
        .map(|i| {
            vec![
                Value::Timestamp(tumbling_window * TUMBLING_WINDOW_WIDTH_MS + 1 + i * 1000),
                Value::Float64((tumbling_window * 20 + i) as f64),
            ]
        })
        .collect();
    let store = InMemoryDataStore::default()
        .with_raw_data(
            Source::Table {
                table_ref: "t".into(),
            },
            schema.clone(),
            vec![Batch::try_new(schema, rows).unwrap()],
        )
        .unwrap();
    let state = physical_common::execute(
        maintenance,
        store,
        Scope::Ingestion {
            window_start_ms: tumbling_window * TUMBLING_WINDOW_WIDTH_MS,
            window_end_ms: (tumbling_window + 1) * TUMBLING_WINDOW_WIDTH_MS,
        },
    );
    state[0][0].clone()
}
fn restore(schema: SchemaRef, states: &[Arc<dyn AggregateCore>]) -> Batch {
    Batch::try_new(
        schema,
        states
            .iter()
            .map(|state| {
                vec![Value::Summary {
                    family: kll(),
                    state: state.clone(),
                }]
            })
            .collect(),
    )
    .unwrap()
}
fn evaluation(schema: SchemaRef, q: f64) -> Operator {
    Operator::sketch_evaluation(
        schema,
        0,
        SketchStatistic::Quantile { q },
        asap_types::summary_type::ReadoutValue::Column,
    )
    .unwrap()
}
struct CountStarts {
    operator: Operator,
    starts: Arc<AtomicUsize>,
}
impl PhysicalOperator<Batch, SchemaRef> for CountStarts {
    fn name(&self) -> &str {
        self.operator.name()
    }
    fn properties(&self, inputs: &[PlanProperties]) -> PlanProperties {
        self.operator.properties(inputs)
    }
    fn requires_bounded_input(&self) -> bool {
        self.operator.requires_bounded_input()
    }
    fn input_schemas(&self) -> Vec<SchemaRef> {
        self.operator.input_schemas()
    }
    fn output_schema(&self) -> SchemaRef {
        self.operator.output_schema()
    }
    fn output_bytes(&self, batch: &Batch) -> usize {
        self.operator.output_bytes(batch)
    }
    fn start<'a>(
        &'a self,
        inputs: Vec<Input<'a, Batch>>,
        context: RunContext,
    ) -> Result<OutputStream<'a, Batch>, Error> {
        self.starts.fetch_add(1, Ordering::SeqCst);
        self.operator.start(inputs, context)
    }
}

/// Actual codec bytes survive destruction of maintenance state; one shared
/// native merge supplies p50, p99 and the population-count oracle per run.
#[test]
fn five_tumbling_windows_roundtrip_and_shared_merge_runs_once() {
    let fixture = fixture();
    let maintenance = compile(&fixture.dag, &[], &[fixture.tumbling_windows[0]]).unwrap();
    let tumbling_windows: Vec<Batch> = (0..6)
        .map(|tumbling_window| tumbling_window_state(&maintenance, tumbling_window))
        .collect();
    drop(maintenance);
    let schema = schema_of(&fixture.dag, fixture.tumbling_windows[0]);
    let merge = Operator::summary_merge(schema.clone(), 0, vec![]).unwrap();
    let compiled = compile(
        &fixture.dag,
        &fixture.views,
        &[fixture.merge, fixture.p50, fixture.p99],
    )
    .unwrap();
    for offset in [0, 1] {
        let restored = restore(
            schema.clone(),
            &tumbling_windows[offset..offset + 5]
                .iter()
                .map(summary)
                .collect::<Vec<_>>(),
        );
        let evaluation_time_ms = (5 + offset as i64) * 60_000;
        // View `i` holds the tumbling window ending `i` minutes before the evaluation time.
        let bind = |count: usize| {
            store_at(&fixture.views[..count], evaluation_time_ms, |i| {
                tumbling_windows[offset + 4 - i].clone()
            })
        };
        let scope = Scope::Query { evaluation_time_ms };
        // A five-tumbling-window deployment cannot bind only four materialized views.
        let missing = try_execute(&compiled, bind(4), scope.clone())
            .err()
            .unwrap();
        assert!(missing.to_string().contains("no rows tiling"), "{missing}");
        let result = physical_common::execute(&compiled, bind(5), scope);
        let kll_state = summary(&result[0][0]);
        let kll = kll_state
            .as_any()
            .downcast_ref::<DatasketchesKLLAccumulator>()
            .unwrap();
        assert_eq!(kll.sketch().count(), 100);
        let value = |index: usize| {
            result[index][0].to_rows()[0]
                .iter()
                .find_map(|value| match value {
                    Value::Float64(value) => Some(*value),
                    _ => None,
                })
                .expect("missing quantile")
        };
        assert!((value(1) - (50 + offset * 20) as f64).abs() <= 1.);
        assert!((value(2) - (99 + offset * 20) as f64).abs() <= 1.);
        let starts = Arc::new(AtomicUsize::new(0));
        let mut dag = PhysicalDAG::default();
        dag.add(
            0,
            vec![],
            Operator::source(schema.clone(), vec![restored]).unwrap(),
            Lifetime::None,
        )
        .unwrap();
        dag.add(
            1,
            vec![0],
            CountStarts {
                operator: merge.clone(),
                starts: starts.clone(),
            },
            Lifetime::OneEvaluation(StorageMedium::Memory),
        )
        .unwrap();
        dag.add(
            2,
            vec![1],
            evaluation(merge.output_schema(), 0.5),
            Lifetime::None,
        )
        .unwrap();
        dag.add(
            3,
            vec![1],
            evaluation(merge.output_schema(), 0.99),
            Lifetime::None,
        )
        .unwrap();
        let outputs = block_on(futures::future::join_all(
            dag.execute(
                &[2, 3],
                RunContext::new(query_scope(), Limits::default()).unwrap(),
            )
            .unwrap()
            .into_iter()
            .map(|stream| stream.collect::<Vec<_>>()),
        ));
        assert!(outputs
            .iter()
            .all(|output| output.len() == 1 && output[0].is_ok()));
        assert_eq!(starts.load(Ordering::SeqCst), 1);
    }
}

/// A store holding, for each of `views`, its state `state(i)` for the
/// window view `i` reads at `evaluation_time_ms`: the minute ending `i`
/// minutes before it.
fn store_at(
    views: &[MaterializedView],
    evaluation_time_ms: i64,
    state: impl Fn(usize) -> Batch,
) -> InMemoryDataStore {
    let mut store = InMemoryDataStore::default();
    for (i, view) in views.iter().enumerate() {
        let end = evaluation_time_ms - i as i64 * TUMBLING_WINDOW_WIDTH_MS;
        store
            .append_materialized_view(view, (end - TUMBLING_WINDOW_WIDTH_MS, end), vec![state(i)])
            .unwrap();
    }
    store
}

/// A view bound in another schema and a missing view fail explicitly.
#[test]
fn tumbling_windows_reject_parameters_schema_and_missing_binding() {
    let fixture = fixture();
    let compiled = compile(&fixture.dag, &fixture.views, &[fixture.merge]).unwrap();
    let missing = try_execute(&compiled, InMemoryDataStore::default(), query_scope())
        .err()
        .unwrap();
    assert!(missing.to_string().contains("no rows tiling"), "{missing}");
    let raw = Arc::new(table_schema());
    let raw_rows =
        Batch::try_new(raw, vec![vec![Value::Timestamp(1), Value::Float64(1.)]]).unwrap();
    let store = store_at(&fixture.views, 300_000, |_| raw_rows.clone());
    let relabelled = try_execute(&compiled, store, query_scope()).err().unwrap();
    assert!(
        relabelled.to_string().contains("another schema"),
        "{relabelled}"
    );
}

/// Finds a view's states only by its view state key and the requested
/// time range, as a deployment's summary store does; never by node id.
struct ViewStateStore {
    states: std::collections::HashMap<(ViewStateKey, (i64, i64)), Batch>,
    requested: std::sync::Mutex<Vec<(ViewStateKey, (i64, i64))>>,
}
impl asap_executor::sources::DataStore for ViewStateStore {
    fn read_raw_data(
        &self,
        source: &Source,
        _: &asap_executor::sources::RawDataRequest,
        _: RunContext,
    ) -> Result<OutputStream<'_, Batch>, Error> {
        Err(Error::Invalid(format!("no raw data: {source:?}")))
    }
    fn read_materialized_view(
        &self,
        view: &MaterializedView,
        request: &asap_executor::sources::MaterializedViewRequest,
        _: RunContext,
    ) -> Result<OutputStream<'_, Batch>, Error> {
        let key = (view.view_state_key().clone(), request.time_range_ms);
        self.requested.lock().unwrap().push(key.clone());
        let state = self
            .states
            .get(&key)
            .cloned()
            .ok_or_else(|| Error::Invalid(format!("no state for {key:?}")))?;
        Ok(futures::stream::iter([Ok(state)]).boxed_local())
    }
}

/// The states of the tumbling windows of minutes 0..5 (`(m, m + 1]`
/// minutes), built by `fixture`'s newest tumbling window, in a store keyed
/// by that fixture's view state key and each minute's range.
fn view_state_store(fixture: &Fixture) -> (Arc<ViewStateStore>, Vec<Batch>) {
    let maintenance = compile(&fixture.dag, &[], &[fixture.tumbling_windows[0]]).unwrap();
    let tumbling_windows: Vec<Batch> = (0..5)
        .map(|m| tumbling_window_state(&maintenance, m))
        .collect();
    let key = fixture.views[0].view_state_key().clone();
    let states = (0..5)
        .map(|m| {
            (
                (
                    key.clone(),
                    (
                        m * TUMBLING_WINDOW_WIDTH_MS,
                        (m + 1) * TUMBLING_WINDOW_WIDTH_MS,
                    ),
                ),
                tumbling_windows[m as usize].clone(),
            )
        })
        .collect();
    let store = Arc::new(ViewStateStore {
        states,
        requested: Default::default(),
    });
    (store, tumbling_windows)
}

/// Runs `fixture`'s p50 and p99 against `store` at the query scope: the
/// rows of each root, or the first error.
fn run_quantiles(
    fixture: &Fixture,
    store: Arc<ViewStateStore>,
) -> Result<Vec<Vec<Vec<Value>>>, Error> {
    let compiled = compile(&fixture.dag, &fixture.views, &[fixture.p50, fixture.p99]).unwrap();
    block_on(async {
        let dag = compiled.instantiate(store)?;
        let streams = dag.execute(
            compiled.roots(),
            RunContext::new(query_scope(), Limits::default())?,
        )?;
        let mut outputs = Vec::new();
        for mut stream in streams {
            let mut rows = Vec::new();
            while let Some(batch) = stream.next().await {
                rows.extend(batch?.to_rows());
            }
            outputs.push(rows);
        }
        Ok(outputs)
    })
}

/// A store keyed only by `(view_state_key, time range)` answers the
/// five-tumbling-window query: the five tumbling windows differ only in
/// the `TimeShift` below them, which is selection, so they share one key and
/// request the five one-minute ranges that tile the window, and the
/// answers equal those of binding each tumbling window's state to its node.
#[test]
fn a_store_keyed_by_view_state_key_and_time_range_answers_the_tumbling_windows() {
    let fixture = fixture();
    let nodes: std::collections::BTreeSet<_> =
        fixture.views.iter().map(|view| view.node_id).collect();
    assert_eq!(nodes.len(), 5, "five views, five nodes");
    let key = fixture.views[0].view_state_key();
    assert!(fixture
        .views
        .iter()
        .all(|view| view.view_state_key() == key));
    let (store, tumbling_windows) = view_state_store(&fixture);
    let by_key = run_quantiles(&fixture, store.clone()).unwrap();
    let mut requested: Vec<(i64, i64)> = store
        .requested
        .lock()
        .unwrap()
        .iter()
        .map(|(_, range)| *range)
        .collect();
    requested.sort_unstable();
    assert_eq!(
        requested,
        (0..5)
            .map(|m| (
                m * TUMBLING_WINDOW_WIDTH_MS,
                (m + 1) * TUMBLING_WINDOW_WIDTH_MS
            ))
            .collect::<Vec<_>>()
    );
    // View `i` holds the tumbling window ending `i` minutes before the evaluation time.
    let compiled = compile(&fixture.dag, &fixture.views, &[fixture.p50, fixture.p99]).unwrap();
    let by_node = store_at(&fixture.views, 300_000, |i| tumbling_windows[4 - i].clone());
    let by_node: Vec<Vec<Vec<Value>>> = physical_common::execute(&compiled, by_node, query_scope())
        .iter()
        .map(|batches| batches.iter().flat_map(Batch::to_rows).collect())
        .collect();
    assert_eq!(format!("{by_key:?}"), format!("{by_node:?}"));
}

/// The bug a key of the coverage alone has: KLL views with `k = 200` and
/// `k = 400` share their coverage, so a store keyed by `definition_id`
/// would hand the `k = 200` states to the `k = 400` query. Keyed by the
/// view state key, the `k = 400` query finds no state and fails instead.
#[test]
fn a_store_keyed_by_view_state_key_misses_states_of_another_sketch_parameter() {
    let k200 = fixture_with(200);
    let k400 = fixture_with(400);
    assert_eq!(k200.views[0].coverage(), k400.views[0].coverage());
    let (store, _) = view_state_store(&k200);
    let error = run_quantiles(&k400, store).unwrap_err();
    assert!(error.to_string().contains("no state for"), "{error}");
}

/// KLL views that differ only in θ (`k = 200` vs `k = 400`) have one
/// coverage, so a logical key cannot tell their states apart, and
/// different view state keys.
#[test]
fn views_differing_only_in_sketch_parameters_have_different_view_state_keys() {
    let k200 = fixture_with(200);
    let k400 = fixture_with(400);
    for (view200, view400) in k200.views.iter().zip(&k400.views) {
        assert_eq!(view200.coverage(), view400.coverage());
        assert_ne!(view200.view_state_key(), view400.view_state_key());
    }
}
