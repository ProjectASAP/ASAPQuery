use super::*;
use asap_types::ir::Slot;
use asap_types::plan::materialized_view::InstallableDagError;
use asap_types::plan::materialized_view::ViewRetention;
use asap_types::summary_type::{SketchAlgorithm, StatisticKind, SupportedSummary};
use std::rc::Rc;

thread_local! {
    /// The plan nodes handed to the executor's compiler by the views'
    /// refreshes in [`installable_plan_of`] and
    /// [`check_plan_compiles`], summed over their compiles.
    pub(super) static COMPILED_NODES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// A p99 panel over a 300 s window every second, with no raw data
/// retained: one DDSketch per series in a chain of one-second windows
/// built at ingestion. Each refresh (here one refresh group) is compiled
/// over the nodes below its views, and the whole plan's checks run once,
/// so the nodes handed to the executor grow with the plan, not with the
/// plan times its views. The count covers both an installation and
/// `check_plan_compiles`.
#[tokio::test]
async fn view_refreshes_compile_only_the_nodes_below_them() {
    let workload: crate::PlanningWorkload = serde_json::from_str(
        r#"{"query_workload": {"language": "promql", "repeating_queries": [{
              "query": "avg by (job) (quantile_over_time(0.99, data[300s]))",
              "demand": {"fixed_interval_at": {"interval": 1000, "evaluation_phase": 0}},
              "requirements": {"accuracy": {"max_error": 0.05, "failure_probability": 0.3,
                  "accuracy_scope": "whole_result"}},
              "predictability": {"predictable": {"known_at": null}}}]},
            "data_workload": {"arrival": {"ingesting": {"rows_per_second": 10000.0}},
              "sources": {"data": {"series_count": 1000, "metric_type": "gauge",
                  "sample_interval": 100, "column_signs": {"value": "non_negative"}}}}}"#,
    )
    .unwrap();
    let capabilities = DeploymentCapabilities {
        raw_data_retained: false,
        ..DeploymentCapabilities::default()
    };
    COMPILED_NODES.with(|count| count.set(0));
    let (plan, _) = plan_installable(crate::UserInput::new(
        &workload,
        crate::FrontendInput::Promql,
        crate::PlanningModels::builtin().with_deployment_capabilities(&capabilities),
    ))
    .await
    .expect("a plan");
    let nodes = plan.dag.nodes.len();
    let views = plan.materialized_views().unwrap().len();
    // Measure one installation and one `check_plan_compiles`, independently of
    // how many candidates the optimizer explored before selecting this DAG.
    COMPILED_NODES.with(|count| count.set(0));
    let rebuilt = InstallablePlan::of_dag(
        plan.dag.clone(),
        &workload.query_workload.entries().collect::<Vec<_>>(),
        &[],
        &Default::default(),
    )
    .unwrap();
    assert_eq!(rebuilt.materialized_views().unwrap().len(), views);
    check_plan_compiles(&rebuilt).unwrap();
    check_plan_compiles(&plan).unwrap();
    let compiled = COMPILED_NODES.with(std::cell::Cell::get);
    assert!(
        compiled <= 6 * nodes,
        "{compiled} nodes compiled for a plan of {nodes} nodes and {views} views"
    );
}

/// A `Scan` of `latency(job, ts, value)`.
fn latency_scan() -> Rc<asap_types::ir::OperatorNode> {
    use asap_types::ir::operator::Source;
    use asap_types::ir::schema::{DataType, Field, Schema};
    use asap_types::ir::{NonASAPOp, Operator, OperatorNode};
    OperatorNode::new_shared(Operator::NonASAP(NonASAPOp::Scan {
        source: Source::TimeSeries {
            metric: "latency".into(),
        },
        predicates: vec![],
        schema: Schema::with_time_index(
            vec![
                Field::plain("job", DataType::Utf8, false),
                Field::plain("ts", DataType::Timestamp, false),
                Field::plain("value", DataType::Float64, false),
            ],
            1,
            vec![],
        ),
    }))
    .unwrap()
}

/// The plan of the `sum_over_time(latency[1h])` panel as Stage 3 builds
/// it: a chain of 10-minute windows of exact sums per `job` over
/// `latency`, built at ingestion and retained for `chain_retention_ms`,
/// read through `TimeRange(1h)` by a merge and its finalization at query
/// time; and the chain's node id. With `shift_view` `(offset_ms,
/// retention_ms)`, the `TimeRange` reads the chain through a `TimeShift`
/// by `offset_ms`, materialized at ingestion and retained for
/// `retention_ms`.
fn chain_plan(
    chain_retention_ms: Option<u64>,
    shift_view: Option<(i64, u64)>,
) -> (PhysicalASAPDAG, PhysicalASAPNodeId) {
    use asap_types::ir::operator::Reduction;
    use asap_types::ir::scalar::ColumnRef;
    use asap_types::ir::schema::FieldDataType;
    use asap_types::ir::{ASAPOp, NonASAPOp, Operator, QueryRoot, TimeRangeKind};
    use asap_types::plan::physical_asap_dag::ViewCoverage;
    use asap_types::plan::{Lifetime, StorageMedium};
    use asap_types::summary_type::{ExactKind, ExactParams, SummaryUpdate};
    let scan = latency_scan();
    let chain = node(Operator::ASAP(ASAPOp::SummaryTumblingWindowChain {
        child: scan,
        summary_type: FieldDataType::ExactAggregate(ExactKind::Sum, ExactParams::Sum),
        input: SummaryUpdate::column(ColumnRef::SampleValue),
        reduction: Reduction::by(vec![0]),
        filter: None,
        tumbling_window_width_ms: 600_000,
    }));
    let shift = shift_view.map(|(offset_ms, _)| {
        node(Operator::NonASAP(NonASAPOp::TimeShift {
            shift: asap_types::ir::operator::arguments::TimeShift {
                offset_ms,
                at: None,
            },
            child: chain.clone(),
        }))
    });
    let windows = node(Operator::NonASAP(NonASAPOp::TimeRange {
        range: Slot::Value(std::time::Duration::from_secs(3_600)),
        kind: TimeRangeKind::Range,
        child: shift.clone().unwrap_or_else(|| chain.clone()),
    }));
    let merged = node(Operator::ASAP(ASAPOp::SummaryMerge {
        children: vec![windows],
        group_by: None,
    }));
    let root = node(Operator::ASAP(ASAPOp::FinalizeExactAccumulator {
        child: merged,
        counter_readout: None,
    }));
    let (mut dag, nodes) =
        asap_types::test_support::forwarders::physical_asap_dag_at_query_time_with_node_ids(&[
            QueryRoot::Operator(root),
        ])
        .unwrap();
    let chain_id = nodes.iter().position(|n| Rc::ptr_eq(n, &chain)).unwrap();
    let shift_id = shift.map(|shift| nodes.iter().position(|n| Rc::ptr_eq(n, &shift)).unwrap());
    let scan_id = producer_of(&dag, chain_id);
    let at_ingestion = [Some(chain_id), shift_id, Some(scan_id)];
    for node in &mut dag.nodes {
        // The views: the chain, and the shift when it is one.
        let view = match node.id {
            id if id == chain_id => Some((chain_retention_ms, "sum of latency by job")),
            id if Some(id) == shift_id => Some((
                shift_view.map(|(_, retention_ms)| retention_ms),
                "sum of latency by job, shifted",
            )),
            _ => None,
        };
        if let Some((retention_ms, coverage)) = view {
            node.lifetime = Lifetime::AcrossEvaluations(StorageMedium::Memory);
            node.retention_ms = retention_ms;
            node.view_coverage = Some(ViewCoverage::new(coverage.into(), vec![]));
        }
        if at_ingestion.contains(&Some(node.id)) {
            node.output_state.timing = ExecutionTiming::IngestionTime;
        }
    }
    for edge in &mut dag.edges {
        if at_ingestion.contains(&Some(edge.producer)) {
            edge.data_state_mut().timing = ExecutionTiming::IngestionTime;
        }
    }
    (dag, chain_id)
}

/// One exact query's entry.
fn entry() -> QueryWorkloadEntry {
    QueryWorkloadEntry {
        query: Default::default(),
        requirements: asap_types::workload::QueryRequirements {
            accuracy: asap_types::accuracy::AccuracyTarget::exact(),
            max_latency_ms: None,
            exact_bounds: false,
        },
        predictability: Default::default(),
        recurrence: Default::default(),
        range_evaluation: None,
    }
}

/// The input of `consumer`, which reads one.
fn producer_of(dag: &PhysicalASAPDAG, consumer: PhysicalASAPNodeId) -> PhysicalASAPNodeId {
    dag.edges
        .iter()
        .find(|edge| edge.consumer == consumer)
        .unwrap()
        .producer
}

/// The installable plan of a DAG with a chain is the DAG as Stage 3
/// built it: the chain is one materialized view, refreshed at ingestion
/// one 10-minute window per run, and no raw data is kept for queries.
#[test]
fn a_chain_is_installed_as_one_view() {
    let (dag, chain) = chain_plan(Some(3_600_000), None);
    let plan = installable_plan_of(dag.clone(), &[entry()], &[], &Default::default()).unwrap();
    assert_eq!(plan.dag, dag);
    let views = plan.materialized_views().unwrap();
    assert_eq!(views.len(), 1);
    assert_eq!(views[0].node_id, chain);
    assert_eq!(
        views[0].retention(),
        ViewRetention::BackFromNewestEvaluationMs(3_600_000)
    );
    let groups = plan.ingestion_refresh_groups().unwrap();
    assert_eq!(
        groups[0].refresh,
        asap_types::plan::materialized_view::IngestionRefresh::Periodic(
            asap_types::plan::materialized_view::RefreshWindow {
                width_ms: 600_000,
                phase_ms: 0
            }
        )
    );
    assert!(plan.raw_data_retention().unwrap().is_empty());
    check_plan_compiles(&plan).unwrap();
}

/// Stage 3 sets each view's retention; installation checks it: a view
/// without one, or retained for less than the hour its query reads back,
/// is refused.
#[test]
fn installation_checks_the_retention_stage3_set() {
    let entries = [entry()];
    assert!(matches!(
        installable_plan_of(chain_plan(None, None).0, &entries, &[], &Default::default()),
        Err(InstallablePlanError::Uninstallable(
            InstallableDagError::ViewWithoutRetention { .. }
        ))
    ));
    assert!(matches!(
        installable_plan_of(
            chain_plan(Some(3_000_000), None).0,
            &entries,
            &[],
            &Default::default()
        ),
        Err(InstallablePlanError::Uninstallable(
            InstallableDagError::ViewRetentionTooShort { .. }
        ))
    ));
}

/// A `TimeShift(1h)` view over the chain, read by `TimeRange(1h)`, keeps
/// each row an hour before it is read: its retention must cover 2 h, the
/// hour its reader reads and the hour of its offset, not only the hour
/// read. Its refresh reads the chain's newest window, so the chain keeps
/// only that (here one 10-minute window), not the 2 h too.
#[test]
fn a_time_shift_view_keeps_its_offset_more() {
    let entries = [entry()];
    let shifted = |retention_ms| chain_plan(Some(600_000), Some((3_600_000, retention_ms))).0;
    assert!(matches!(
        installable_plan_of(shifted(3_600_000), &entries, &[], &Default::default()),
        Err(InstallablePlanError::Uninstallable(
            InstallableDagError::ViewRetentionTooShort { .. }
        ))
    ));
    let views = installable_plan_of(shifted(7_200_000), &entries, &[], &Default::default())
        .unwrap()
        .materialized_views()
        .unwrap();
    assert_eq!(
        views
            .iter()
            .map(|view| view.retention())
            .collect::<Vec<_>>(),
        [600_000, 7_200_000].map(ViewRetention::BackFromNewestEvaluationMs)
    );
}

/// A query-time `Scan` read through a window carries its retention;
/// one without is refused, and one with it is the raw data kept for its
/// source. Read through the chain built at query time, it is read as far
/// back as the chain's `TimeRange(1h)` reads, not one 10-minute window.
#[test]
fn a_query_time_scan_carries_its_retention() {
    let (mut dag, chain) = chain_plan(Some(3_600_000), None);
    let scan = producer_of(&dag, chain);
    for node in &mut dag.nodes {
        if node.id == chain || node.id == scan {
            node.output_state.timing = ExecutionTiming::QueryTime;
        }
    }
    for edge in &mut dag.edges {
        if edge.producer == chain || edge.producer == scan {
            edge.data_state_mut().timing = ExecutionTiming::QueryTime;
        }
    }
    assert!(matches!(
        dag.raw_data_retention(),
        Err(InstallableDagError::ScanWithoutRetention { .. })
    ));
    dag.nodes
        .iter_mut()
        .find(|n| n.id == scan)
        .unwrap()
        .retention_ms = Some(600_000);
    assert!(matches!(
        dag.raw_data_retention(),
        Err(InstallableDagError::ScanRetentionTooShort { .. })
    ));
    dag.nodes
        .iter_mut()
        .find(|n| n.id == scan)
        .unwrap()
        .retention_ms = Some(3_600_000);
    let retention = dag.raw_data_retention().unwrap();
    assert_eq!(retention.len(), 1);
    assert_eq!(retention[0].lookback_ms(), Some(3_600_000));
}

/// Unrestricted summaries become the executor's families; a caller's
/// own list and its retention flags are kept.
#[test]
fn unrestricted_summaries_default_to_the_executors_families() {
    let unrestricted = DeploymentCapabilities {
        raw_data_retained: false,
        ..DeploymentCapabilities::default()
    };
    let defaulted = executor_summaries_when_unrestricted(&unrestricted);
    assert_eq!(
        defaulted.supported_summaries,
        Some(asap_executor::supported_summary_families())
    );
    assert!(!defaulted.raw_data_retained);
    // The executor does not answer a Count Sketch's item frequency.
    assert!(!defaulted
        .supported_summaries
        .as_ref()
        .unwrap()
        .iter()
        .any(|s| {
            s.summary_type == SketchAlgorithm::CountSketch
                && s.readouts.contains(&StatisticKind::ItemFrequency)
        }));
    let kll_only = DeploymentCapabilities {
        supported_summaries: Some(vec![SupportedSummary {
            summary_type: SketchAlgorithm::KLL,
            readouts: vec![StatisticKind::Quantile],
        }]),
        ..DeploymentCapabilities::default()
    };
    assert_eq!(executor_summaries_when_unrestricted(&kll_only), kll_only);
}

/// `TimeShift(5m)` as a query's root over a query-time `Scan`: no frontend
/// builds this shape (a selector's shift sits below its `TimeRange`), so
/// the DAG is built by hand. asap-cost reads the plan as Stage 3 reads its
/// candidates, plainly: the shift reads what its readers read and nothing
/// reads the root, so the scan is read back 0. The installer reads a root
/// reached only through such nodes as reading every row: the scan's raw
/// data is kept unbounded, so the plan installs without a retention on it.
#[test]
fn a_root_time_shift_is_read_whole_by_the_installer_not_by_the_cost() {
    use asap_types::ir::operator::Source;
    use asap_types::ir::schema::{DataType, Field, Schema};
    use asap_types::ir::{NonASAPOp, Operator, QueryRoot};
    let scan = node(Operator::NonASAP(NonASAPOp::Scan {
        source: Source::TimeSeries {
            metric: "latency".into(),
        },
        predicates: vec![],
        schema: Schema::with_time_index(
            vec![
                Field::plain("ts", DataType::Timestamp, false),
                Field::plain("value", DataType::Float64, false),
            ],
            0,
            vec![],
        ),
    }));
    let root = node(Operator::NonASAP(NonASAPOp::TimeShift {
        shift: asap_types::ir::operator::arguments::TimeShift {
            offset_ms: 300_000,
            at: None,
        },
        child: scan.clone(),
    }));
    let (dag, nodes) =
        asap_types::test_support::forwarders::physical_asap_dag_at_query_time_with_node_ids(&[
            QueryRoot::Operator(root),
        ])
        .unwrap();
    let scan_id = nodes.iter().position(|n| Rc::ptr_eq(n, &scan)).unwrap();
    assert_eq!(asap_cost::read_back_ms(&dag, scan_id, |_| 0), Some(0));
    let retention = dag.raw_data_retention().unwrap();
    assert_eq!(retention.len(), 1);
    assert_eq!(retention[0].lookback_ms(), None);
}

/// `absent_over_time(data[1m])` every 10 s, exact: Stages 1-3
/// plan it, but the Planner's executor has no `absent_over_time` kernel.
/// [`InstallablePlan::of_dag`] still returns the plan, validated, for any
/// runtime; [`check_plan_compiles`] reports the executor's gap,
/// and [`installable_plan_of`] (what `plan_installable` returns) refuses it.
#[tokio::test]
async fn of_dag_validates_a_plan_the_executor_cannot_compile_without_refusing_it() {
    let workload: crate::PlanningWorkload = serde_json::from_str(
        r#"{"query_workload": {"language": "promql", "repeating_queries": [{
              "query": "absent_over_time(data[1m])",
              "demand": {"fixed_interval_at": {"interval": 10000, "evaluation_phase": 0}},
              "requirements": {"accuracy": {"max_error": 0.0, "failure_probability": 0.0}},
              "predictability": {"predictable": {"known_at": null}}}]},
            "data_workload": {"arrival": {"ingesting": {"rows_per_second": 10000.0}},
              "sources": {"data": {"series_count": 1000, "metric_type": "gauge",
                  "sample_interval": 100}}}}"#,
    )
    .unwrap();
    let output = crate::e2e_plan(crate::UserInput::new(
        &workload,
        crate::FrontendInput::Promql,
        crate::PlanningModels::builtin(),
    ))
    .await
    .expect("Stages 1-3 plan absent_over_time");
    let entries: Vec<_> = workload.query_workload.entries().collect();
    let plan = InstallablePlan::of_dag(output.plan.clone(), &entries, &[], &Default::default())
        .expect("validated without the executor's compile check");
    plan.validate().unwrap();
    // A plan file holds one evaluation interval, or null, per query.
    for intervals in [vec![], vec![Some(0)], vec![Some(u64::MAX)]] {
        let plan = InstallablePlan {
            evaluation_intervals_ms: intervals,
            ..plan.clone()
        };
        assert!(matches!(
            plan.validate(),
            Err(InstallablePlanError::InvalidEvaluationIntervals)
        ));
    }
    // Precondition: an executor-only gap. Once the executor runs
    // `absent_over_time`, pick another query it plans but cannot compile.
    assert!(check_plan_compiles(&plan).is_err());
    let refused =
        installable_plan_of(output.plan.clone(), &entries, &[], &Default::default()).unwrap_err();
    assert!(
        matches!(
            refused,
            InstallablePlanError::QueryRunNotExecutable { .. }
                | InstallablePlanError::MaterializedViewNotExecutable { .. }
        ),
        "{refused}"
    );
    // Still validated: one query text per root.
    assert!(matches!(
        InstallablePlan::of_dag(output.plan, &[], &[], &Default::default()),
        Err(InstallablePlanError::QueriesDoNotMatchRoots { roots: 1 })
    ));
}

/// `a offset 30s` every 15 s over 200 gauge series sampled every 100 ms,
/// as a workload.
fn shifted_instant_selector() -> crate::PlanningWorkload {
    serde_json::from_str(
        r#"{"query_workload": {"language": "promql", "repeating_queries": [{
              "query": "a offset 30s",
              "demand": {"fixed_interval_at": {"interval": 15000, "evaluation_phase": 0}},
              "requirements": {"accuracy": {"max_error": 0.05, "failure_probability": 0.3}},
              "predictability": {"predictable": {"known_at": null}}}]},
            "data_workload": {"arrival": {"ingesting": {"rows_per_second": 2000.0}},
              "sources": {"a": {"series_count": 200, "metric_type": "gauge",
                  "sample_interval": 100}}}}"#,
    )
    .unwrap()
}

/// Cost model 3 choosing by the lowest mean latency keeps the raw data of
/// `a` and shifts it at query time, not the shifted raw rows of
/// `a offset 30s` as a view, which no runtime can refresh: the plan
/// installs.
#[tokio::test]
async fn a_shifted_instant_selector_installs_under_the_lowest_mean_latency() {
    let workload = shifted_instant_selector();
    let cost_inputs: asap_cost::CostInputs = serde_json::from_str(
        r#"{"cost_model": {"cluster_capacity": {"memory_bytes": 68719476736,
              "disk_bytes": 214748364800, "cpu_cores": null,
              "objective": "lowest_mean_latency"}},
            "latency_calibration": "uncalibrated_for_testing"}"#,
    )
    .unwrap();
    let (plan, _) = plan_installable(crate::UserInput::new(
        &workload,
        crate::FrontendInput::Promql,
        crate::PlanningModels::builtin().with_cost_inputs(&cost_inputs),
    ))
    .await
    .expect("an installable plan");
    plan.validate().unwrap();
}

/// A deployment that keeps no raw data cannot answer `a offset 30s`, as it
/// cannot answer `a`: planning says so up front, naming the capability,
/// before installation.
#[tokio::test]
async fn a_shifted_instant_selector_without_raw_data_is_refused_by_the_capability() {
    let workload = shifted_instant_selector();
    let capabilities = DeploymentCapabilities {
        raw_data_retained: false,
        ..DeploymentCapabilities::default()
    };
    let refused = plan_installable(crate::UserInput::new(
        &workload,
        crate::FrontendInput::Promql,
        crate::PlanningModels::builtin().with_deployment_capabilities(&capabilities),
    ))
    .await
    .expect_err("no candidate answers the query without raw data");
    assert!(
        !matches!(refused, crate::PlanError::Installable(_)),
        "{refused}"
    );
    assert!(
        refused.to_string().contains("raw_data_not_retained"),
        "{refused}"
    );
}

/// The plan whose root query reads `root`, over a `Scan` of `latency`,
/// with `view` kept across evaluations as Stage 3 would keep it: run at
/// `timing`, with the nodes below it, retained 0 ms; and `view`'s node id.
fn view_over_latency(
    view: &Rc<asap_types::ir::OperatorNode>,
    root: Rc<asap_types::ir::OperatorNode>,
    timing: ExecutionTiming,
) -> (PhysicalASAPDAG, PhysicalASAPNodeId) {
    let (dag, ids) = views_over_latency(&[view], root, timing);
    (dag, ids[0])
}

/// [`view_over_latency`] with each of `views` kept across evaluations, and
/// their node ids.
fn views_over_latency(
    views: &[&Rc<asap_types::ir::OperatorNode>],
    root: Rc<asap_types::ir::OperatorNode>,
    timing: ExecutionTiming,
) -> (PhysicalASAPDAG, Vec<PhysicalASAPNodeId>) {
    use asap_types::ir::QueryRoot;
    use asap_types::plan::physical_asap_dag::ViewCoverage;
    use asap_types::plan::{Lifetime, StorageMedium};
    let (mut dag, nodes) =
        asap_types::test_support::forwarders::physical_asap_dag_at_query_time_with_node_ids(&[
            QueryRoot::Operator(root),
        ])
        .unwrap();
    let view_ids: Vec<PhysicalASAPNodeId> = views
        .iter()
        .map(|view| nodes.iter().position(|n| Rc::ptr_eq(n, view)).unwrap())
        .collect();
    let mut below = view_ids.clone();
    let mut pending = view_ids.clone();
    while let Some(id) = pending.pop() {
        for edge in dag.edges.iter().filter(|edge| edge.consumer == id) {
            below.push(edge.producer);
            pending.push(edge.producer);
        }
    }
    for node in &mut dag.nodes {
        if view_ids.contains(&node.id) {
            node.lifetime = Lifetime::AcrossEvaluations(StorageMedium::Memory);
            node.retention_ms = Some(0);
            node.view_coverage = Some(ViewCoverage::new("latency".into(), vec![]));
        }
        if below.contains(&node.id) {
            node.output_state.timing = timing;
        }
    }
    for edge in &mut dag.edges {
        if below.contains(&edge.producer) {
            edge.data_state_mut().timing = timing;
        }
    }
    (dag, view_ids)
}

/// A `SummaryAgg` of `sum by (job)` over `input`.
fn sum_by_job(input: Rc<asap_types::ir::OperatorNode>) -> Rc<asap_types::ir::OperatorNode> {
    use asap_types::summary_type::{ExactKind, ExactParams};
    exact_by_job(input, ExactKind::Sum, ExactParams::Sum)
}

/// A `SummaryAgg` of the exact `kind` by `job` over `input`.
fn exact_by_job(
    input: Rc<asap_types::ir::OperatorNode>,
    kind: asap_types::summary_type::ExactKind,
    params: asap_types::summary_type::ExactParams,
) -> Rc<asap_types::ir::OperatorNode> {
    use asap_types::ir::operator::Reduction;
    use asap_types::ir::scalar::ColumnRef;
    use asap_types::ir::schema::FieldDataType;
    use asap_types::ir::{ASAPOp, Operator};
    use asap_types::summary_type::SummaryUpdate;
    node(Operator::ASAP(ASAPOp::SummaryAgg {
        child: input,
        summary_type: FieldDataType::ExactAggregate(kind, params),
        input: SummaryUpdate::column(ColumnRef::SampleValue),
        reduction: Reduction::by(vec![0]),
        filter: None,
    }))
}

/// `operator` as a node.
fn node(
    operator: asap_types::ir::Operator<Rc<asap_types::ir::OperatorNode>>,
) -> Rc<asap_types::ir::OperatorNode> {
    asap_types::ir::OperatorNode::new_shared(operator).unwrap()
}

/// The finalized sums of `state`.
fn finalized(state: Rc<asap_types::ir::OperatorNode>) -> Rc<asap_types::ir::OperatorNode> {
    node(asap_types::ir::Operator::ASAP(
        asap_types::ir::ASAPOp::FinalizeExactAccumulator {
            child: state,
            counter_readout: None,
        },
    ))
}

/// `latency offset 30s`'s shift of the raw rows.
fn shifted_latency() -> Rc<asap_types::ir::OperatorNode> {
    node(asap_types::ir::Operator::NonASAP(
        asap_types::ir::NonASAPOp::TimeShift {
            shift: asap_types::ir::operator::arguments::TimeShift {
                offset_ms: 30_000,
                at: None,
            },
            child: latency_scan(),
        },
    ))
}

/// Installation refuses, as Stage 2 never offers, a view whose rows are
/// a `Scan`'s raw rows read through no window, or computed from them
/// (`ViewReadsUnwindowedSource`): the shift of `latency offset 30s`, a
/// `sum by (job)` state of every row and of the shifted rows, a projection
/// of `count(*)` over every row, and the last minute of raw rows
/// (`latency[1m]`, the raw data a runtime keeps for the `Scan` instead).
#[test]
fn views_of_raw_rows_outside_a_window_are_refused() {
    use asap_types::ir::operator::{AggIntent, Reduction};
    use asap_types::ir::scalar::{ProjectItem, ScalarExpr};
    use asap_types::ir::{NonASAPOp, Operator, Slot, TimeRangeKind};
    let shift = shifted_latency();
    let shift_read = node(Operator::NonASAP(NonASAPOp::TimeRange {
        range: Slot::Value(std::time::Duration::from_millis(100)),
        kind: TimeRangeKind::Range,
        child: shift.clone(),
    }));
    let whole_stream_sum = sum_by_job(latency_scan());
    let shifted_sum = sum_by_job(shifted_latency());
    let count = node(Operator::NonASAP(NonASAPOp::Aggregate {
        reduction: Slot::Value(Reduction::Reduce(Default::default())),
        measures: vec![Slot::Value(AggIntent::Count)],
        output_names: vec![String::new()],
        filters: vec![],
        having: None,
        child: latency_scan(),
    }));
    let projected_count = node(Operator::NonASAP(NonASAPOp::Project {
        cols: vec![ProjectItem {
            alias: Some("count".into()),
            expr: ScalarExpr::Column(0),
        }],
        child: count.clone(),
    }));
    let last_minute = node(Operator::NonASAP(NonASAPOp::TimeRange {
        range: Slot::Value(std::time::Duration::from_secs(60)),
        kind: TimeRangeKind::Range,
        child: latency_scan(),
    }));
    let max_of_last_minute = node(Operator::NonASAP(NonASAPOp::Aggregate {
        reduction: Slot::Value(Reduction::Reduce(Default::default())),
        measures: vec![Slot::Value(AggIntent::Max { col: None })],
        output_names: vec![String::new()],
        filters: vec![],
        having: None,
        child: last_minute.clone(),
    }));
    let at_ingestion = ExecutionTiming::IngestionTime;
    for (name, (dag, view)) in [
        ("shift", view_over_latency(&shift, shift_read, at_ingestion)),
        (
            "sum of every row",
            view_over_latency(
                &whole_stream_sum,
                finalized(whole_stream_sum.clone()),
                at_ingestion,
            ),
        ),
        (
            "sum of shifted rows",
            view_over_latency(&shifted_sum, finalized(shifted_sum.clone()), at_ingestion),
        ),
        (
            "projected count",
            view_over_latency(&projected_count, projected_count.clone(), at_ingestion),
        ),
        (
            "last minute",
            view_over_latency(&last_minute, max_of_last_minute, ExecutionTiming::QueryTime),
        ),
    ] {
        assert!(
            matches!(
                dag.materialized_views(),
                Err(InstallableDagError::ViewReadsUnwindowedSource { node_id }) if node_id == view
            ),
            "{name}: {:?}",
            dag.materialized_views()
        );
    }
}

/// A query-time range under `@ 3420` installs: a query run reads its window
/// back from the anchor. Under a subquery, which evaluates it at other
/// times, it is refused (`UnsupportedRawDataWindow`), as every range under
/// `@` was before: the executor does not run that shape under an anchor.
/// (The DAG is built by hand: planning such a subquery panics in Stage 3,
/// ProjectASAP/ASAPPlanner#1679.)
#[test]
fn a_range_under_an_anchor_installs_except_under_a_subquery() {
    use asap_types::ir::{NonASAPOp, Operator, QueryRoot, Slot, TimeRangeKind};
    use asap_types::plan::materialized_view::InstallableDagError;
    use std::time::Duration;
    let anchored_range = || {
        let anchored = node(Operator::NonASAP(NonASAPOp::TimeShift {
            shift: asap_types::ir::operator::arguments::TimeShift {
                offset_ms: 0,
                at: Some(asap_types::ir::operator::AtModifier::Timestamp(3_420_000)),
            },
            child: latency_scan(),
        }));
        node(Operator::NonASAP(NonASAPOp::TimeRange {
            range: Slot::Value(Duration::from_secs(60)),
            kind: TimeRangeKind::Range,
            child: anchored,
        }))
    };
    let at_query_time = |root| {
        asap_types::test_support::forwarders::physical_asap_dag_at_query_time_with_node_ids(&[
            QueryRoot::Operator(root),
        ])
        .unwrap()
        .0
    };
    assert_eq!(
        at_query_time(anchored_range()).check_raw_data_windows(),
        Ok(())
    );
    let subquery = node(Operator::NonASAP(NonASAPOp::PromqlSubquery {
        range: Duration::from_secs(120),
        resolution: Some(Duration::from_secs(30)),
        child: anchored_range(),
    }));
    assert!(matches!(
        at_query_time(subquery).check_raw_data_windows(),
        Err(InstallableDagError::UnsupportedRawDataWindow { .. })
    ));
}

/// `TimeRange(range_s)` over `TimeShift(offset_ms, @ at_ms)` over
/// `TimeShift(below_offset_ms)` over the `latency` scan.
fn anchored_range(
    range_s: u64,
    at_ms: i64,
    offset_ms: i64,
    below_offset_ms: i64,
) -> Rc<asap_types::ir::OperatorNode> {
    use asap_types::ir::operator::arguments::TimeShift;
    use asap_types::ir::operator::AtModifier;
    use asap_types::ir::{NonASAPOp, Operator, Slot, TimeRangeKind};
    let below = node(Operator::NonASAP(NonASAPOp::TimeShift {
        shift: TimeShift {
            offset_ms: below_offset_ms,
            at: None,
        },
        child: latency_scan(),
    }));
    let anchored = node(Operator::NonASAP(NonASAPOp::TimeShift {
        shift: TimeShift {
            offset_ms,
            at: Some(AtModifier::Timestamp(at_ms)),
        },
        child: below,
    }));
    node(Operator::NonASAP(NonASAPOp::TimeRange {
        range: Slot::Value(std::time::Duration::from_secs(range_s)),
        kind: TimeRangeKind::Range,
        child: anchored,
    }))
}

/// The rows of `ranges`, concatenated.
fn concat(ranges: Vec<Rc<asap_types::ir::OperatorNode>>) -> Rc<asap_types::ir::OperatorNode> {
    use asap_types::ir::{NonASAPOp, Operator};
    node(Operator::NonASAP(NonASAPOp::Concat { children: ranges }))
}

/// The absolute window a `sum by (job)` state at ingestion time is computed
/// from, and its refresh, over `input`.
fn refresh_of_sum_over(
    input: Rc<asap_types::ir::OperatorNode>,
) -> (
    Option<asap_types::plan::AbsoluteWindow>,
    asap_types::plan::materialized_view::IngestionRefresh,
) {
    let state = sum_by_job(input);
    let (dag, view) = view_over_latency(
        &state,
        finalized(state.clone()),
        ExecutionTiming::IngestionTime,
    );
    (
        asap_types::plan::time_window::absolute_window_computed_from(&dag, view),
        dag.ingestion_refresh(view),
    )
}

/// The window under `@ <t>` ends `t` minus the offsets at and below the
/// anchor: `[2m] @ 3420 offset 1m` over a further `offset 30s` is
/// `(3210 s, 3330 s]`. Windows under one anchor and offset take their
/// union (`[1m]` and `[2m]` at 3420: `(3300 s, 3420 s]`); under two anchors,
/// or one anchor at two offsets, there is no one window, so no ingestion
/// run refreshes the state.
#[test]
fn the_absolute_window_ends_at_the_anchor_minus_the_offsets_below_it() {
    use asap_types::plan::materialized_view::IngestionRefresh;
    use asap_types::plan::AbsoluteWindow;
    let window = |start_ms, end_ms| AbsoluteWindow { start_ms, end_ms };
    let (offset, refresh) = refresh_of_sum_over(anchored_range(120, 3_420_000, 60_000, 30_000));
    assert_eq!(offset, Some(window(3_210_000, 3_330_000)));
    assert_eq!(
        refresh,
        IngestionRefresh::Once(window(3_210_000, 3_330_000))
    );
    let (union, _) = refresh_of_sum_over(concat(vec![
        anchored_range(60, 3_420_000, 0, 0),
        anchored_range(120, 3_420_000, 0, 0),
    ]));
    assert_eq!(union, Some(window(3_300_000, 3_420_000)));
    for disagreeing in [
        concat(vec![
            anchored_range(60, 3_420_000, 0, 0),
            anchored_range(60, 3_480_000, 0, 0),
        ]),
        concat(vec![
            anchored_range(60, 3_420_000, 0, 0),
            anchored_range(60, 3_420_000, 0, 30_000),
        ]),
    ] {
        let (window, refresh) = refresh_of_sum_over(disagreeing);
        assert_eq!(window, None);
        assert_eq!(refresh, IngestionRefresh::NoWindow);
    }
}

/// A state built at ingestion time from windows that no one ingestion run
/// builds is refused at installation: a window under `@ 3420` beside one
/// under `@ 3480`, and beside one relative to the evaluation time.
#[test]
fn a_view_over_windows_of_different_anchors_is_refused() {
    use asap_types::ir::{NonASAPOp, Operator, Slot, TimeRangeKind};
    use asap_types::plan::materialized_view::InstallableDagError;
    let relative = node(Operator::NonASAP(NonASAPOp::TimeRange {
        range: Slot::Value(std::time::Duration::from_secs(60)),
        kind: TimeRangeKind::Range,
        child: latency_scan(),
    }));
    for input in [
        concat(vec![
            anchored_range(60, 3_420_000, 0, 0),
            anchored_range(60, 3_480_000, 0, 0),
        ]),
        concat(vec![anchored_range(60, 3_420_000, 0, 0), relative]),
    ] {
        let state = sum_by_job(input);
        let (dag, view) = view_over_latency(
            &state,
            finalized(state.clone()),
            ExecutionTiming::IngestionTime,
        );
        assert_eq!(
            dag.materialized_views(),
            Err(
                InstallableDagError::IngestionBuildReadsWindowsOfDifferentAnchors { node_id: view }
            )
        );
    }
}

/// Two views over one fixed range, a `sum by (job)` state and a `max by
/// (job)` state of `[2m] @ 3420`, are one refresh group: one ingestion run
/// over `(3300 s, 3420 s]` builds both, and each is kept until the plan is
/// removed (`retention_ms: null` in its JSON).
#[test]
fn views_over_one_fixed_range_are_refreshed_in_one_run() {
    use asap_types::plan::materialized_view::{IngestionRefresh, ViewRetention};
    use asap_types::plan::AbsoluteWindow;
    use asap_types::summary_type::{ExactKind, ExactParams};
    let sum = sum_by_job(anchored_range(120, 3_420_000, 0, 0));
    let max = exact_by_job(
        anchored_range(120, 3_420_000, 0, 0),
        ExactKind::Max,
        ExactParams::Max,
    );
    let root = concat(vec![finalized(sum.clone()), finalized(max.clone())]);
    let (dag, views) = views_over_latency(&[&sum, &max], root, ExecutionTiming::IngestionTime);
    let groups = dag.ingestion_refresh_groups().unwrap();
    assert_eq!(groups.len(), 1, "{groups:?}");
    assert_eq!(
        groups[0].refresh,
        IngestionRefresh::Once(AbsoluteWindow {
            start_ms: 3_300_000,
            end_ms: 3_420_000
        })
    );
    let mut grouped: Vec<_> = groups[0].views.iter().map(|view| view.node_id).collect();
    grouped.sort_unstable();
    let mut expected = views.clone();
    expected.sort_unstable();
    assert_eq!(grouped, expected);
    for view in &groups[0].views {
        assert_eq!(view.retention(), ViewRetention::UntilPlanRemoved);
        let json = serde_json::to_value(view).unwrap();
        assert_eq!(json["retention_ms"], serde_json::Value::Null);
    }
}
