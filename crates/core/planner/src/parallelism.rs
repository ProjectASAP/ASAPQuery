//! The parallelism plan of an installed plan ([`plan_parallelism`]): how the
//! ingest engine cuts the plan's refresh groups into tasks (node
//! parallelism), runs each task's nodes as copies over disjoint series
//! (data parallelism by series), and when it builds each task's states.
//!
//! The engines execute the plan and decide none of it. The rules are the
//! ones the ingest engine applied itself before: the thread counts are the
//! server's flags, and no rule reads a cost. Where ASAPPlanner's operator
//! mergeability ([`mergeability`]) gives the same answer as those rules, the
//! rule asks it; the other operators keep the rule they had (listed at
//! [`common::computes_each_series_alone`],
//! [`common::carries_state_across_windows`] and
//! [`holds_order_sensitive_state`]).

use std::collections::{BTreeSet, HashMap, HashSet};

use asap_planner::InstallablePlan;
use asap_types::ir::operator::arguments::Source;
use asap_types::ir::operator::{mergeability, Mergeability, NotMergeableReason, PartitionKey};
use asap_types::ir::schema::Schema;
use asap_types::ir::{ASAPOp, NonASAPOp, Operator};
use asap_types::plan::materialized_view::{
    IngestionRefresh, IngestionRefreshGroup, MaterializedView,
};
use asap_types::plan::physical_asap_dag::{PhysicalASAPDAG, PhysicalASAPNodeId};
use asap_types::plan::time_window::{windows_computed_from, TimeWindow};
use common::{
    carries_state_across_windows, computes_each_series_alone, BuildTiming, DataParallelism,
    IngestParallelism, IngestTask, ParallelismPlan,
};

/// What the parallelism plan is decided for: the deployment's threads and
/// switches (the server's flags).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParallelismInputs {
    /// Ingest shard threads (`--ingest-threads`).
    pub ingest_shards: u32,
    /// Threads building tasks when their window closes
    /// (`--precompute-threads`).
    pub close_time_workers: u32,
    /// Whether a task may be built as samples arrive
    /// (`--precompute-mode=push`).
    pub build_as_samples_arrive: bool,
    /// The views a collector builds (`--collector-views`).
    pub collector_views: BTreeSet<PhysicalASAPNodeId>,
}

impl Default for ParallelismInputs {
    /// One thread per pool, every task built when its window closes, no
    /// collector views: the data plane library's defaults.
    fn default() -> Self {
        Self {
            ingest_shards: 1,
            close_time_workers: 1,
            build_as_samples_arrive: false,
            collector_views: BTreeSet::new(),
        }
    }
}

/// Why no parallelism plan runs the plan: the ingest engine could not
/// execute it (bad input, not an internal error).
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{0}")]
pub struct ParallelismError(pub String);

/// The parallelism plan of `plan` for `inputs`.
///
/// Example: `quantile_over_time(0.99, lat[1m])` over 16 series, with 4
/// shards, 4 close-time workers and building as samples arrive allowed: one
/// task over view 1 (a per-series KLL over 10 s windows), `BySeries {
/// copies: 4 }`, built as samples arrive, waiting for no task.
///
/// Errs for a plan whose views or refresh groups do not derive, and for a
/// collector view that is not refreshed at ingestion or whose windows do
/// not end on multiples of their width (a collector state's window does).
pub fn plan_parallelism(
    plan: &InstallablePlan,
    inputs: &ParallelismInputs,
) -> Result<ParallelismPlan, ParallelismError> {
    let error = |e: &dyn std::fmt::Display| ParallelismError(e.to_string());
    let dag = &plan.dag;
    let groups = plan.ingestion_refresh_groups().map_err(|e| error(&e))?;
    let index = DagIndex::new(dag);
    let groups = split_order_sensitive_views(&index, groups);
    let groups = split_collector_views(groups, &inputs.collector_views)?;
    let task_of: HashMap<PhysicalASAPNodeId, usize> = groups
        .iter()
        .enumerate()
        .flat_map(|(task, (group, _))| group.views.iter().map(move |v| (v.node_id, task)))
        .collect();
    let mut tasks = Vec::with_capacity(groups.len());
    for (group, from_collector) in &groups {
        tasks.push(task(&index, group, *from_collector, &task_of, inputs));
    }
    Ok(ParallelismPlan {
        ingest: IngestParallelism {
            shards: inputs.ingest_shards,
            close_time_workers: inputs.close_time_workers,
            tasks,
        },
    })
}

/// The task running `group` (`from_collector`: a collector view's group).
fn task(
    index: &DagIndex,
    group: &IngestionRefreshGroup,
    from_collector: bool,
    task_of: &HashMap<PhysicalASAPNodeId, usize>,
    inputs: &ParallelismInputs,
) -> IngestTask {
    let views: Vec<PhysicalASAPNodeId> = group.views.iter().map(|v| v.node_id).collect();
    // The views of other tasks it reads. A collector view reads none: its
    // inputs are on the collector.
    let in_task: HashSet<PhysicalASAPNodeId> = views.iter().copied().collect();
    let read: HashSet<PhysicalASAPNodeId> = group
        .views
        .iter()
        .flat_map(|v| v.inputs.materialized_views.iter().copied())
        .filter(|id| !in_task.contains(id) && !from_collector)
        .collect();
    let waits_for: BTreeSet<usize> = read
        .iter()
        .filter_map(|id| task_of.get(id).copied())
        .collect();
    let nodes = index.below(&views, &read);
    let one_window_at_a_time = nodes
        .iter()
        .any(|id| carries_state_across_windows(index.operator(*id)));
    let by_series = !from_collector
        && read.is_empty()
        && nodes
            .iter()
            .all(|id| computes_each_series_alone(index.operator(*id), index.schema(*id)));
    let order_sensitive = views
        .iter()
        .any(|id| holds_order_sensitive_state(index.operator(*id), index.schema(*id)));
    // Why the task is not built as samples arrive, first reason first.
    let not_as_samples_arrive = match () {
        _ if !read.is_empty() => Some("reads other views"),
        _ if !by_series => Some("a node combines series"),
        _ if one_window_at_a_time => Some("one window at a time"),
        _ if order_sensitive => Some("order-sensitive, computed again on late data"),
        _ if !scans_exactly_its_window(index, group) => {
            Some("a Scan reads outside the window, or none reads a metric")
        }
        _ => None,
    };
    let (built, data_parallelism, reason) = if from_collector {
        (
            BuildTiming::ByCollector,
            DataParallelism::None,
            "built by the collector".to_string(),
        )
    } else {
        let copies = |copies| match by_series {
            true => DataParallelism::BySeries { copies },
            false => DataParallelism::None,
        };
        match (inputs.build_as_samples_arrive, not_as_samples_arrive) {
            (true, None) => (
                BuildTiming::AsSamplesArrive,
                copies(inputs.ingest_shards),
                "every node computes each series alone and every Scan reads exactly the window"
                    .to_string(),
            ),
            (true, Some(why)) => (
                BuildTiming::WhenWindowCloses,
                copies(inputs.close_time_workers),
                format!("not a candidate to build as samples arrive: {why}"),
            ),
            (false, _) => (
                BuildTiming::WhenWindowCloses,
                copies(inputs.close_time_workers),
                "building as samples arrive is off".to_string(),
            ),
        }
    };
    IngestTask {
        views,
        nodes: nodes.into_iter().collect(),
        data_parallelism,
        built,
        waits_for: waits_for.into_iter().collect(),
        one_window_at_a_time,
        reason,
    }
}

/// Whether every window `group`'s views are computed from is exactly the
/// group's refresh window, and some `Scan` below them reads a metric: a run
/// built as samples arrive gets exactly the window's samples, and some.
/// The ingest engine checks the same with a dry run at install and refuses
/// a plan it disagrees with.
fn scans_exactly_its_window(index: &DagIndex, group: &IngestionRefreshGroup) -> bool {
    let IngestionRefresh::Periodic(refresh) = group.refresh else {
        return false;
    };
    let window = TimeWindow {
        ends_before_evaluation_ms: 0,
        length_ms: refresh.width_ms,
    };
    let views: Vec<PhysicalASAPNodeId> = group.views.iter().map(|v| v.node_id).collect();
    let scans_a_metric = index.below(&views, &HashSet::new()).iter().any(|id| {
        matches!(
            index.operator(*id),
            Operator::NonASAP(NonASAPOp::Scan {
                source: Source::TimeSeries { .. },
                ..
            })
        )
    });
    scans_a_metric
        && views.iter().all(|&view| {
            windows_computed_from(index.dag, view)
                .is_some_and(|windows| windows.iter().all(|w| *w == window))
        })
}

/// Whether a view computed by `operator`, of output `schema`, holds a state
/// whose value depends on the order of its samples: its windows are
/// computed again from raw samples when late ones come. For a summary
/// state's build or wider window, ASAPPlanner's mergeability by time
/// (`NotMergeable { OrderSensitive }`: a counter or instant-rate state).
/// For every other operator, [`common::holds_order_sensitive_state`] of its
/// output schema, as before, where mergeability differs: it calls a
/// `Filter`, `TimeRange` or `TimeShift` over such states, or a rollup
/// `SummaryMerge` of them, not order-sensitive, and a plain per-series
/// `rate` or `changes` `Aggregate` order-sensitive.
fn holds_order_sensitive_state(operator: &Operator<PhysicalASAPNodeId>, schema: &Schema) -> bool {
    match operator {
        Operator::ASAP(
            ASAPOp::SummaryAgg { .. }
            | ASAPOp::SummaryTumblingWindowChain { .. }
            | ASAPOp::SummaryMergeWindows { .. },
        ) => matches!(
            mergeability(operator, schema, PartitionKey::ByTime),
            Mergeability::NotMergeable {
                reason: NotMergeableReason::OrderSensitive
            }
        ),
        _ => common::holds_order_sensitive_state(schema),
    }
}

/// `groups` with each group that mixes order-sensitive views with others
/// run as two tasks of the same window: the order-sensitive views, whose
/// windows are computed again from raw samples kept for them, and the
/// others, which can then be built as samples arrive and keep no raw
/// samples. The part read by the other comes first; a group whose two
/// parts read each other stays whole.
fn split_order_sensitive_views(
    index: &DagIndex,
    groups: Vec<IngestionRefreshGroup>,
) -> Vec<IngestionRefreshGroup> {
    let mut split = Vec::with_capacity(groups.len());
    for group in groups {
        if group.views.len() < 2 {
            split.push(group);
            continue;
        }
        let ids: Vec<PhysicalASAPNodeId> = group.views.iter().map(|v| v.node_id).collect();
        let (sensitive, others): (Vec<MaterializedView>, Vec<MaterializedView>) =
            group.views.into_iter().partition(|view| {
                holds_order_sensitive_state(
                    index.operator(view.node_id),
                    index.schema(view.node_id),
                )
            });
        let reads_from = |readers: &[MaterializedView], read: &[MaterializedView]| {
            readers.iter().any(|reader| {
                reader
                    .inputs
                    .materialized_views
                    .iter()
                    .any(|id| read.iter().any(|view| view.node_id == *id))
            })
        };
        let part = |views: Vec<MaterializedView>| IngestionRefreshGroup {
            refresh: group.refresh,
            views,
        };
        let sensitive_reads_others = reads_from(&sensitive, &others);
        let others_read_sensitive = reads_from(&others, &sensitive);
        if sensitive.is_empty() || others.is_empty() {
            split.push(part(sensitive.into_iter().chain(others).collect()));
        } else if sensitive_reads_others && others_read_sensitive {
            // Each part reads the other: kept whole, in the plan's order.
            let mut views: Vec<MaterializedView> = sensitive.into_iter().chain(others).collect();
            views.sort_by_key(|view| ids.iter().position(|id| *id == view.node_id));
            split.push(part(views));
        } else if others_read_sensitive {
            split.push(part(sensitive));
            split.push(part(others));
        } else {
            split.push(part(others));
            split.push(part(sensitive));
        }
    }
    split
}

/// `groups` with each of `collector`'s views taken out as a task of its
/// own (`true`), before the rest of its group (which may read it). Errs for
/// a collector view that is not in a group, or whose windows do not end on
/// multiples of their width (a collector state's window does).
fn split_collector_views(
    groups: Vec<IngestionRefreshGroup>,
    collector: &BTreeSet<PhysicalASAPNodeId>,
) -> Result<Vec<(IngestionRefreshGroup, bool)>, ParallelismError> {
    if collector.is_empty() {
        return Ok(groups.into_iter().map(|group| (group, false)).collect());
    }
    let mut split = Vec::with_capacity(groups.len() + collector.len());
    let mut found = BTreeSet::new();
    for group in groups {
        let (on_collector, here): (Vec<MaterializedView>, Vec<MaterializedView>) = group
            .views
            .into_iter()
            .partition(|view| collector.contains(&view.node_id));
        for view in on_collector {
            if !matches!(group.refresh, IngestionRefresh::Periodic(window) if window.phase_ms == 0)
            {
                return Err(ParallelismError(format!(
                    "collector view {}: its windows do not end on multiples of their width",
                    view.node_id
                )));
            }
            found.insert(view.node_id);
            let views = vec![view];
            split.push((
                IngestionRefreshGroup {
                    refresh: group.refresh,
                    views,
                },
                true,
            ));
        }
        if !here.is_empty() {
            split.push((
                IngestionRefreshGroup {
                    refresh: group.refresh,
                    views: here,
                },
                false,
            ));
        }
    }
    if let Some(missing) = collector.iter().find(|id| !found.contains(id)) {
        return Err(ParallelismError(format!(
            "collector view {missing} is not a materialized view refreshed at ingestion"
        )));
    }
    Ok(split)
}

/// The DAG's nodes by id and each node's inputs.
struct DagIndex<'a> {
    dag: &'a PhysicalASAPDAG,
    nodes:
        HashMap<PhysicalASAPNodeId, &'a asap_types::plan::physical_asap_dag::PhysicalASAPDAGNode>,
    inputs: HashMap<PhysicalASAPNodeId, Vec<PhysicalASAPNodeId>>,
}

impl<'a> DagIndex<'a> {
    fn new(dag: &'a PhysicalASAPDAG) -> Self {
        let mut inputs: HashMap<PhysicalASAPNodeId, Vec<PhysicalASAPNodeId>> = HashMap::new();
        for edge in &dag.edges {
            inputs.entry(edge.consumer).or_default().push(edge.producer);
        }
        Self {
            dag,
            nodes: dag.nodes.iter().map(|n| (n.id, n)).collect(),
            inputs,
        }
    }

    fn operator(&self, id: PhysicalASAPNodeId) -> &'a Operator<PhysicalASAPNodeId> {
        &self.nodes[&id].payload
    }

    fn schema(&self, id: PhysicalASAPNodeId) -> &'a Schema {
        &self.nodes[&id].output_schema
    }

    /// The nodes reachable down from `from`, not passing a node of
    /// `stop_at` (other than `from` itself).
    fn below(
        &self,
        from: &[PhysicalASAPNodeId],
        stop_at: &HashSet<PhysicalASAPNodeId>,
    ) -> BTreeSet<PhysicalASAPNodeId> {
        let mut seen = BTreeSet::new();
        let mut pending: Vec<PhysicalASAPNodeId> = from.to_vec();
        let starts: HashSet<PhysicalASAPNodeId> = from.iter().copied().collect();
        while let Some(id) = pending.pop() {
            if (stop_at.contains(&id) && !starts.contains(&id)) || !seen.insert(id) {
                continue;
            }
            pending.extend(self.inputs.get(&id).into_iter().flatten().copied());
        }
        seen
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{plan_workload, DeploymentInputs};

    /// The plan of PromQL `queries`, each evaluated every 10 s, over
    /// `metrics` (`*_total` counters, the others gauges) of 16 series
    /// sampled every second, for a deployment that keeps no raw data.
    fn plan(queries: &[&str], metrics: &[&str]) -> InstallablePlan {
        let sources: serde_json::Map<String, serde_json::Value> = metrics
            .iter()
            .map(|metric| {
                let kind = if metric.ends_with("_total") {
                    "counter"
                } else {
                    "gauge"
                };
                let source = serde_json::json!({"series_count": 16, "sample_interval": 1000,
                    "metric_type": kind, "column_signs": {"value": "non_negative"}});
                (metric.to_string(), source)
            })
            .collect();
        let queries: Vec<serde_json::Value> = queries
            .iter()
            .map(|query| {
                serde_json::json!({
                    "query": query,
                    "demand": {"fixed_interval_at": {"interval": 10000, "evaluation_phase": 0}},
                    "requirements": {"accuracy": {"max_error": 0.05, "failure_probability": 0.01,
                        "accuracy_scope": "whole_result"}},
                    "predictability": {"predictable": {"known_at": null}},
                })
            })
            .collect();
        let workload = serde_json::from_value(serde_json::json!({
            "query_workload": {"language": "promql", "repeating_queries": queries},
            "data_workload": {"arrival": {"ingesting": {"rows_per_second": 16.0 * metrics.len() as f64}},
              "sources": sources},
        }))
        .unwrap();
        let mut inputs = DeploymentInputs::default();
        inputs.deployment_capabilities.raw_data_retained = false;
        plan_workload(&workload, &inputs).unwrap().0
    }

    /// 4 shards and 4 close-time workers, building as samples arrive
    /// allowed.
    fn four_threads() -> ParallelismInputs {
        ParallelismInputs {
            ingest_shards: 4,
            close_time_workers: 4,
            build_as_samples_arrive: true,
            collector_views: BTreeSet::new(),
        }
    }

    /// A per-series quantile sketch: every node computes each series alone,
    /// so its one task is split by series, one copy per shard, and built as
    /// samples arrive; with building as samples arrive off, one copy per
    /// close-time worker, built when the window closes.
    #[test]
    fn a_per_series_task_is_split_by_series_and_built_as_samples_arrive() {
        let plan = plan(&["quantile_over_time(0.99, lat[1m])"], &["lat"]);
        let parallelism = plan_parallelism(&plan, &four_threads()).unwrap().ingest;
        assert_eq!((parallelism.shards, parallelism.close_time_workers), (4, 4));
        let [task] = parallelism.tasks.as_slice() else {
            panic!("{parallelism:?}");
        };
        assert_eq!(
            task.data_parallelism,
            DataParallelism::BySeries { copies: 4 }
        );
        assert_eq!(task.built, BuildTiming::AsSamplesArrive);
        assert!(task.waits_for.is_empty() && !task.one_window_at_a_time);
        assert!(task.nodes.len() > task.views.len(), "{task:?}");

        let off = ParallelismInputs {
            ingest_shards: 2,
            close_time_workers: 3,
            build_as_samples_arrive: false,
            ..four_threads()
        };
        let task = &plan_parallelism(&plan, &off).unwrap().ingest.tasks[0];
        assert_eq!(
            task.data_parallelism,
            DataParallelism::BySeries { copies: 3 }
        );
        assert_eq!(task.built, BuildTiming::WhenWindowCloses);
    }

    /// A long quantile over a chain of windows: each wider level reads the
    /// narrower level's views, so it waits for that task, runs as one copy,
    /// and (a `SummaryMergeWindows`, not classified) one window at a time.
    #[test]
    fn a_task_reading_another_waits_for_it_and_is_not_split() {
        let plan = plan(&["quantile_over_time(0.99, lat[1h])"], &["lat"]);
        let tasks = plan_parallelism(&plan, &four_threads())
            .unwrap()
            .ingest
            .tasks;
        assert!(tasks.len() > 1, "{tasks:?}");
        assert_eq!(tasks[0].built, BuildTiming::AsSamplesArrive);
        for (index, task) in tasks.iter().enumerate().skip(1) {
            assert_eq!(task.waits_for, [index - 1], "{task:?}");
            assert_eq!(task.data_parallelism, DataParallelism::None);
            assert_eq!(task.built, BuildTiming::WhenWindowCloses);
            assert!(task.one_window_at_a_time);
            assert_eq!(
                task.reason,
                "not a candidate to build as samples arrive: reads other views"
            );
            // Its nodes stop at the views it reads.
            assert!(task
                .nodes
                .iter()
                .all(|node| !tasks[index - 1].views.contains(node)));
        }
    }

    /// A counter's rate and a plain sum planned in one refresh group: the
    /// order-sensitive rate is cut into a task of its own, built when the
    /// window closes, so the sum can be built as samples arrive.
    #[test]
    fn an_order_sensitive_view_is_cut_into_a_task_of_its_own() {
        let plan = plan(
            &["sum_over_time(data[30s])", "rate(data_total[30s])"],
            &["data", "data_total"],
        );
        assert_eq!(plan.ingestion_refresh_groups().unwrap().len(), 1);
        let tasks = plan_parallelism(&plan, &four_threads())
            .unwrap()
            .ingest
            .tasks;
        let built: Vec<BuildTiming> = tasks.iter().map(|task| task.built).collect();
        assert_eq!(
            built,
            [BuildTiming::AsSamplesArrive, BuildTiming::WhenWindowCloses]
        );
        assert_eq!(
            tasks[1].reason,
            "not a candidate to build as samples arrive: order-sensitive, computed again on late data"
        );
        assert_eq!(
            tasks[1].data_parallelism,
            DataParallelism::BySeries { copies: 4 }
        );
    }

    /// A collector view is a task of its own, built by the collector, as
    /// one copy; a collector view the plan does not refresh at ingestion
    /// is refused.
    #[test]
    fn a_collector_view_is_a_task_built_by_the_collector() {
        let plan = plan(&["quantile_over_time(0.99, lat[1m])"], &["lat"]);
        let view = plan.materialized_views().unwrap()[0].node_id;
        let inputs = ParallelismInputs {
            collector_views: BTreeSet::from([view]),
            ..four_threads()
        };
        let tasks = plan_parallelism(&plan, &inputs).unwrap().ingest.tasks;
        assert_eq!(tasks[0].views, [view]);
        assert_eq!(tasks[0].built, BuildTiming::ByCollector);
        assert_eq!(tasks[0].data_parallelism, DataParallelism::None);

        let inputs = ParallelismInputs {
            collector_views: BTreeSet::from([10_000]),
            ..four_threads()
        };
        assert_eq!(
            plan_parallelism(&plan, &inputs),
            Err(ParallelismError(
                "collector view 10000 is not a materialized view refreshed at ingestion".into()
            ))
        );
    }

    /// Mergeability by series gives the same answer as the rule it
    /// replaces for a summary build: per entity it concatenates.
    #[test]
    fn a_per_entity_build_concatenates_by_series() {
        let plan = plan(&["quantile_over_time(0.99, lat[1m])"], &["lat"]);
        let node = plan
            .dag
            .nodes
            .iter()
            .find(|node| {
                matches!(
                    node.payload,
                    Operator::ASAP(
                        ASAPOp::SummaryAgg { .. } | ASAPOp::SummaryTumblingWindowChain { .. }
                    )
                )
            })
            .unwrap();
        assert!(computes_each_series_alone(
            &node.payload,
            &node.output_schema
        ));
        assert!(!holds_order_sensitive_state(
            &node.payload,
            &node.output_schema
        ));
    }
}
