//! Pins how the engine parallelizes each installed plan today, so the
//! parallelism planner that will take these decisions out of the engines
//! can be checked against them.
//!
//! For every workload in `docs/examples/` and `tests/workloads/`, and for
//! the synthetic cases in [`synthetic_cases`], the plan is installed with
//! the thread counts and switches of [`configs`], and what the engine
//! decided is written in the text form the parallelism viewer will print
//! (`tests/parallelism/<case>.txt`):
//!
//! - per refresh group as the engine runs it (after splitting off
//!   order-sensitive views and collector views): its window and views; its
//!   data parallelism (copies by `series_id % N`, concatenated at window
//!   close) or none; when it is built (as samples arrive, when the window
//!   closes, or by the collector) and, when it could not be built as
//!   samples arrive, why; whether its windows run one at a time; and the
//!   groups it waits for (node parallelism: the groups whose views it
//!   reads);
//! - for the queries: the worker count and range steps in flight (data
//!   parallelism by time), as the parallelism viewer prints them, and the
//!   query-time `OneEvaluation` nodes cut into runs of their own
//!   because several queries read them.
//!
//! Everything is read from what the engines expose: their measurements
//! (the refresh groups it runs, the close-time workers, the shard threads,
//! and how many parts a window is split into), the query workers and range
//! steps in flight they run, and their install logs (each group's split,
//! serial and read groups; which groups the probe lets build as samples
//! arrive; the shared query-time nodes).
//! The snapshots also pin the Planner's output (node ids, groups): a
//! Planner bump that changes the plans rewrites them.
//!
//! `UPDATE_PARALLELISM_SNAPSHOTS=1` rewrites the files instead of comparing.

mod common;

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;
use std::path::{Path, PathBuf};
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use asap_data_plane_server::engine::{EngineOptions, PrecomputeMode};
use asap_data_plane_server::planning::{plan_workload, DeploymentInputs};
use asap_data_plane_server::DataPlane;
use asap_executor::planner::plan::parallelism_plan::{
    BuildTiming, DataParallelism, IngestParallelism,
};
use asap_ingest_engine::CollectorViewOptions;
use asap_planner::{
    plan_parallelism, IngestionRefresh, InstallablePlan, ParallelismInputs, PlanningWorkload,
};
use serde_json::{json, Value};
use tracing::field::{Field, Visit};
use tracing_subscriber::layer::{Context, SubscriberExt};
use tracing_subscriber::Layer;

/// One plan to pin, with the collector views it is installed with.
struct Case {
    name: String,
    /// One line on what the case shows.
    about: String,
    plan: Result<InstallablePlan, String>,
    collector_views: BTreeSet<usize>,
    /// Also pin the plan with query-time sharing off.
    sharing_off_too: bool,
}

impl Case {
    fn planned(
        name: &str,
        about: &str,
        workload: &PlanningWorkload,
        inputs: &DeploymentInputs,
    ) -> Self {
        Self {
            name: name.into(),
            about: about.into(),
            plan: plan_workload(workload, inputs)
                .map(|(plan, _)| plan)
                .map_err(|error| format!("{error:#}")),
            collector_views: BTreeSet::new(),
            sharing_off_too: false,
        }
    }
}

/// The threads of each pool and the switches one installation is pinned with.
#[derive(Clone, Copy)]
struct Config {
    ingest_threads: usize,
    close_time_threads: usize,
    query_threads: usize,
    build_as_samples_arrive: bool,
    share_query_time_results: bool,
}

impl Config {
    fn header(&self) -> String {
        format!(
            "== threads: ingest {}, close-time {}, query {}; build as samples arrive: {}; query-time sharing: {} ==",
            self.ingest_threads,
            self.close_time_threads,
            self.query_threads,
            if self.build_as_samples_arrive {
                "allowed"
            } else {
                "off"
            },
            if self.share_query_time_results {
                "on"
            } else {
                "off"
            },
        )
    }
}

/// 1 and 4 threads per pool, building as samples arrive off and allowed;
/// unequal pools (each count read back from its own pool); and with
/// `sharing_off_too`, query-time sharing off.
fn configs(case: &Case) -> Vec<Config> {
    let config =
        |(ingest_threads, close_time_threads, query_threads), build_as_samples_arrive| Config {
            ingest_threads,
            close_time_threads,
            query_threads,
            build_as_samples_arrive,
            share_query_time_results: true,
        };
    let mut configs = Vec::new();
    for threads in [(1, 1, 1), (4, 4, 4)] {
        for build_as_samples_arrive in [false, true] {
            configs.push(config(threads, build_as_samples_arrive));
        }
    }
    configs.push(config((2, 3, 4), true));
    if case.sharing_off_too {
        configs.push(Config {
            share_query_time_results: false,
            ..config((4, 4, 4), false)
        });
    }
    configs
}

// ── What the install log says ───────────────────────────────────────────

/// One log event's fields, by name, each as its `Debug` text.
type EventFields = BTreeMap<String, String>;

/// Each install log event's message and fields.
#[derive(Clone, Default)]
struct InstallLog(Arc<Mutex<Vec<(String, EventFields)>>>);

impl InstallLog {
    /// The fields of every event whose message starts with `message`.
    fn events(&self, message: &str) -> Vec<EventFields> {
        self.0
            .lock()
            .unwrap()
            .iter()
            .filter(|(m, _)| m.starts_with(message))
            .map(|(_, fields)| fields.clone())
            .collect()
    }
}

struct Fields(BTreeMap<String, String>);

impl Visit for Fields {
    fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
        self.0.insert(field.name().into(), format!("{value:?}"));
    }
}

impl<S: tracing::Subscriber> Layer<S> for InstallLog {
    fn on_event(&self, event: &tracing::Event<'_>, _: Context<'_, S>) {
        let mut fields = Fields(BTreeMap::new());
        event.record(&mut fields);
        let message = fields.0.remove("message").unwrap_or_default();
        self.0.lock().unwrap().push((message, fields.0));
    }
}

// ── One installation, as text ───────────────────────────────────────────

/// `ms` as the shortest of `1h`, `5m`, `10s`, `250ms`.
fn duration(ms: i64) -> String {
    match ms {
        _ if ms > 0 && ms % 3_600_000 == 0 => format!("{}h", ms / 3_600_000),
        _ if ms > 0 && ms % 60_000 == 0 => format!("{}m", ms / 60_000),
        _ if ms > 0 && ms % 1_000 == 0 => format!("{}s", ms / 1_000),
        _ => format!("{ms}ms"),
    }
}

/// The value of label `name` in a Prometheus label list `labels`.
fn label<'a>(labels: &'a str, name: &str) -> &'a str {
    let start = labels
        .find(&format!("{name}=\""))
        .unwrap_or_else(|| panic!("no {name} in {labels}"))
        + name.len()
        + 2;
    let end = start + labels[start..].find('"').unwrap();
    &labels[start..end]
}

/// The operator of node `id` of `plan`, such as `SummaryEstimate`.
fn operator(plan: &InstallablePlan, id: usize) -> String {
    let node = plan.dag.nodes.iter().find(|n| n.id == id).unwrap();
    let payload = serde_json::to_value(&node.payload).unwrap();
    let kind = payload.as_object().and_then(|o| o.values().next()).unwrap();
    match kind {
        Value::Object(o) => o.keys().next().unwrap().clone(),
        Value::String(s) => s.clone(),
        other => other.to_string(),
    }
}

/// Installs `plan` as `config` says and writes what the engine decided.
fn installed(plan: &InstallablePlan, collector_views: &BTreeSet<usize>, config: Config) -> String {
    let options = EngineOptions {
        ingest_threads: config.ingest_threads,
        precompute_threads: config.close_time_threads,
        query_threads: config.query_threads,
        precompute_mode: if config.build_as_samples_arrive {
            PrecomputeMode::Push
        } else {
            PrecomputeMode::Window
        },
        share_one_evaluation_results: config.share_query_time_results,
        collector: CollectorViewOptions {
            views: collector_views.clone(),
            ..CollectorViewOptions::default()
        },
        ..common::no_forward_options()
    };
    let log = InstallLog::default();
    let subscriber = tracing_subscriber::registry().with(log.clone());
    let spawned = tracing::subscriber::with_default(subscriber, || {
        DataPlane::with_options(
            serde_json::to_string(plan).unwrap(),
            "http://127.0.0.1:1".into(),
            options,
        )
    });
    let mut out = String::new();
    let state = match spawned {
        Ok(state) => state,
        Err(error) => {
            writeln!(out, "install refused: {error:#}").unwrap();
            return out;
        }
    };
    let handle = state.engine.clone();

    // The refresh groups as the engine runs them, in its order.
    let metrics = handle.ingest().metrics();
    let groups: Vec<(i64, Vec<usize>)> = metrics
        .precompute
        .iter()
        .map(|(labels, _)| {
            let views = label(labels, "views")
                .split(',')
                .filter(|v| !v.is_empty())
                .map(|v| v.parse().unwrap())
                .collect();
            (label(labels, "window_ms").parse().unwrap(), views)
        })
        .collect();
    // The engine's own view of each group, in the same order: whether a
    // window's run may be split by series, whether its windows run one at
    // a time, and the groups whose views it reads (and waits for).
    let group_events = log.events("refresh group");
    assert_eq!(group_events.len(), groups.len());
    // The groups the probe ran on, and whether it let each build as
    // samples arrive. A candidate whose probe could not even start a run
    // (`push::probe` returning early) logs nothing and reads as not a
    // candidate below.
    let probed: BTreeMap<usize, bool> = log
        .events("push probe")
        .iter()
        .map(|fields| {
            (
                fields["group"].parse().unwrap(),
                fields["pushable"] == "true",
            )
        })
        .collect();
    let close_time_workers = metrics.precompute_threads.load(Ordering::Relaxed);
    let shards = handle.ingest().shard_count();
    writeln!(
        out,
        "ingest: shards {shards}, close-time workers {close_time_workers}"
    )
    .unwrap();
    for (group, ((width_ms, views), event)) in groups.iter().zip(&group_events).enumerate() {
        let split_by_series = event["split_by_series"] == "true";
        let serial = event["serial"] == "true";
        let reads: Vec<String> = event["reads"]
            .trim_matches(|c| c == '[' || c == ']')
            .split(',')
            .filter(|s| !s.trim().is_empty())
            .map(|s| format!("g{}", s.trim()))
            .collect();
        let from_collector = !views.is_empty() && views.iter().all(|v| collector_views.contains(v));
        // The parts a closed window's run is split into: the engine stores
        // them per group when the close-time pool starts.
        let parts = metrics.precompute_windows[group]
            .parts
            .load(Ordering::Relaxed) as usize;
        let not_a_candidate = match () {
            _ if !reads.is_empty() => "not a candidate to build as samples arrive: reads other views",
            _ if !split_by_series => "not a candidate to build as samples arrive: a node combines series",
            _ if serial => "not a candidate to build as samples arrive: one window at a time",
            _ => "not a candidate to build as samples arrive: order-sensitive, computed again on late data",
        };
        let (copies, built) = match probed.get(&group) {
            _ if from_collector => (1, "by the collector".to_string()),
            Some(true) => (
                metrics.push.as_ref().unwrap().open_instances.len(),
                "as samples arrive".to_string(),
            ),
            Some(false) => (
                parts,
                "when the window closes (the probe refused building as samples arrive)".to_string(),
            ),
            None if config.build_as_samples_arrive => {
                (parts, format!("when the window closes ({not_a_candidate})"))
            }
            None => (parts, "when the window closes".to_string()),
        };
        let parallelism = if copies > 1 {
            format!(
                "data parallelism ×{copies} by series_id % {copies}, merge: concatenate at window close"
            )
        } else {
            "no data parallelism".into()
        };
        let waits_for = if reads.is_empty() {
            "-".to_string()
        } else {
            reads.join(",")
        };
        let views: Vec<String> = views.iter().map(ToString::to_string).collect();
        writeln!(
            out,
            "refresh group g{group} [{} views: {}]: {parallelism}; built: {built}; one window at a time: {}; waits for: {waits_for}",
            duration(*width_ms),
            views.join(","),
            if serial { "yes" } else { "no" },
        )
        .unwrap();
    }

    writeln!(
        out,
        "query: workers {}, data parallelism by time: {} range steps in flight",
        handle.query_workers(),
        handle.range_steps_in_flight()
    )
    .unwrap();
    let shared: Vec<usize> = log
        .events("query-time OneEvaluation nodes shared")
        .first()
        .map(|fields| {
            fields["shared"]
                .trim_matches(|c| c == '{' || c == '}')
                .split(',')
                .filter(|s| !s.trim().is_empty())
                .map(|s| s.trim().parse().unwrap())
                .collect()
        })
        .unwrap_or_default();
    assert_eq!(shared.len(), handle.shared_nodes());
    if shared.is_empty() {
        writeln!(out, "shared query-time nodes: none").unwrap();
    }
    for node in shared {
        writeln!(
            out,
            "shared query-time node {node} ({}): a run of its own, computed once per evaluation time by the first query run reading it; the other runs wait",
            operator(plan, node)
        )
        .unwrap();
    }
    assert!(state.stop_and_wait(Duration::from_secs(30)));
    out
}

fn snapshot(case: &Case) -> String {
    let mut out = format!("# {}: {}\n", case.name, case.about);
    if !case.collector_views.is_empty() {
        let views: Vec<String> = case
            .collector_views
            .iter()
            .map(ToString::to_string)
            .collect();
        writeln!(out, "# collector views: {}", views.join(",")).unwrap();
    }
    let plan = match &case.plan {
        Ok(plan) => plan,
        Err(error) => {
            writeln!(out, "planning failed: {error}").unwrap();
            return out;
        }
    };
    let views: Vec<String> = plan
        .materialized_views()
        .unwrap()
        .iter()
        .map(|v| format!("{} {}", v.node_id, operator(plan, v.node_id)))
        .collect();
    let views = if views.is_empty() {
        "none".to_string()
    } else {
        views.join(", ")
    };
    writeln!(out, "# plan views: {views}").unwrap();
    for config in configs(case) {
        writeln!(out, "\n{}", config.header()).unwrap();
        out.push_str(&installed(plan, &case.collector_views, config));
    }
    out
}

// ── The cases ───────────────────────────────────────────────────────────

/// A workload of PromQL `queries`, each evaluated every 10 s, over
/// `metrics` (`*_total` counters, the others gauges) of 16 series sampled
/// every second.
fn synthetic_workload(queries: &[&str], metrics: &[&str]) -> PlanningWorkload {
    let sources: serde_json::Map<String, Value> = metrics
        .iter()
        .map(|metric| {
            let kind = if metric.ends_with("_total") {
                "counter"
            } else {
                "gauge"
            };
            let source = json!({"series_count": 16, "sample_interval": 1000,
                "metric_type": kind, "column_signs": {"value": "non_negative"}});
            (metric.to_string(), source)
        })
        .collect();
    let queries: Vec<Value> = queries
        .iter()
        .map(|query| {
            json!({
                "query": query,
                "demand": {"fixed_interval_at": {"interval": 10000, "evaluation_phase": 0}},
                "requirements": {"accuracy": {"max_error": 0.05, "failure_probability": 0.01,
                    "accuracy_scope": "whole_result"}},
                "predictability": {"predictable": {"known_at": null}},
            })
        })
        .collect();
    serde_json::from_value(json!({
        "query_workload": {"language": "promql", "repeating_queries": queries},
        "data_workload": {"arrival": {"ingesting": {"rows_per_second": 16.0 * metrics.len() as f64}},
          "sources": sources},
    }))
    .unwrap()
}

fn synthetic_cases() -> Vec<Case> {
    let raw_not_kept = common::inputs(false);
    let synthetic = |name: &str, about: &str, queries: &[&str], metrics: &[&str]| {
        Case::planned(
            name,
            about,
            &synthetic_workload(queries, metrics),
            &raw_not_kept,
        )
    };
    let mut cases = vec![
        synthetic(
            "synthetic-per-series-quantile",
            "a per-series quantile sketch: every node computes each series alone",
            &["quantile_over_time(0.99, lat[1m])"],
            &["lat"],
        ),
        synthetic(
            "synthetic-chain-reads-another-group",
            "a long quantile over a chain of windows: a group reads another group's views",
            &["quantile_over_time(0.99, lat[1h])"],
            &["lat"],
        ),
        synthetic(
            "synthetic-order-sensitive-mix",
            "an order-sensitive view planned in one group with a plain one: the engine splits them",
            &["sum_over_time(data[30s])", "rate(data_total[30s])"],
            &["data", "data_total"],
        ),
    ];

    // The Planner keeps every PromQL view per series; SQL GROUP BY
    // views combine rows of several series.
    let sql = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/sql");
    let read = |file: &str| std::fs::read_to_string(sql.join(file)).unwrap();
    cases.push(Case::planned(
        "sql-group-by-shapes",
        "SQL GROUP BY queries (tests/sql/clickhouse-sql-shapes.json), raw data not kept: views that combine series",
        &serde_json::from_str(&read("clickhouse-sql-shapes.json")).unwrap(),
        &DeploymentInputs {
            sql_tables: serde_json::from_str(&read("tables.json")).unwrap(),
            ..common::inputs(false)
        },
    ));

    // A collector builds the quantile view: it becomes a group of its own.
    let mut collector = Case::planned(
        "synthetic-collector-view",
        "a collector builds the per-series quantile view",
        &synthetic_workload(&["quantile_over_time(0.99, lat[1m])"], &["lat"]),
        &common::inputs_without_levels(false),
    );
    if let Ok(plan) = &collector.plan {
        collector.collector_views = plan
            .dag
            .nodes
            .iter()
            .filter(|node| operator(plan, node.id) == "SummaryTumblingWindowChain")
            .map(|node| node.id)
            .collect();
    }
    cases.push(collector);

    cases
}

/// Each corpus workload planned for a deployment that keeps raw data (the
/// backend's default; queries may read raw data) and for one that does not
/// (every query reads views).
fn corpus_cases() -> Vec<Case> {
    let mut cases = Vec::new();
    for (name, workload) in common::workloads("") {
        for (suffix, raw_data_retained) in [("raw-kept", true), ("raw-not-kept", false)] {
            let mut case = Case::planned(
                &format!("{name}.{suffix}"),
                &format!(
                    "corpus workload, raw data {}",
                    if raw_data_retained {
                        "kept"
                    } else {
                        "not kept"
                    }
                ),
                &workload,
                &common::inputs(raw_data_retained),
            );
            // Its two queries share a query-time `OneEvaluation` node.
            case.sharing_off_too = name == "planner-layering-example1" && raw_data_retained;
            cases.push(case);
        }
    }
    cases
}

fn snapshots_dir() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/parallelism")
}

/// Compares (or with `UPDATE_PARALLELISM_SNAPSHOTS` set, rewrites) each
/// case's snapshot, and fails listing every case that differs.
fn check(cases: Vec<Case>) {
    let update = std::env::var_os("UPDATE_PARALLELISM_SNAPSHOTS").is_some();
    let mut differ = Vec::new();
    for case in cases {
        let path = snapshots_dir().join(format!("{}.txt", case.name));
        let actual = snapshot(&case);
        if update {
            std::fs::create_dir_all(snapshots_dir()).unwrap();
            std::fs::write(&path, &actual).unwrap();
            continue;
        }
        let expected = std::fs::read_to_string(&path).unwrap_or_default();
        if actual != expected {
            differ.push(format!(
                "{}:\n--- expected\n{expected}\n+++ actual\n{actual}",
                path.display()
            ));
        }
    }
    assert!(
        differ.is_empty(),
        "parallelism decisions changed (UPDATE_PARALLELISM_SNAPSHOTS=1 rewrites them):\n{}",
        differ.join("\n")
    );
}

// ── The planner's parallelism plan, in the same text ────────────────────

/// The lines of `plan`'s parallelism plan for `config`, in the text
/// [`installed`] writes; the planner's error instead, when it refuses.
fn planned(plan: &InstallablePlan, collector_views: &BTreeSet<usize>, config: Config) -> String {
    let inputs = ParallelismInputs {
        ingest_shards: config.ingest_threads as u32,
        close_time_workers: config.close_time_threads as u32,
        build_as_samples_arrive: config.build_as_samples_arrive,
        source_views: collector_views.clone(),
        query_workers: config.query_threads as u32,
        share_one_evaluation_results: config.share_query_time_results,
    };
    let parallelism = match plan_parallelism(plan, &inputs) {
        Ok(parallelism) => parallelism,
        Err(error) => return format!("install refused: {error}\n"),
    };
    let mut out = planned_ingest(plan, &parallelism.ingest, config);
    let query = &parallelism.query;
    writeln!(
        out,
        "query: workers {}, data parallelism by time: {} range steps in flight",
        query.workers, query.range_steps_in_flight
    )
    .unwrap();
    // The engine logs the shared nodes as a set: by id.
    let shared: BTreeSet<usize> = query
        .tasks
        .iter()
        .filter(|task| task.shared)
        .map(|task| task.output)
        .collect();
    if shared.is_empty() {
        writeln!(out, "shared query-time nodes: none").unwrap();
    }
    for node in shared {
        writeln!(
            out,
            "shared query-time node {node} ({}): a run of its own, computed once per evaluation time by the first query run reading it; the other runs wait",
            operator(plan, node)
        )
        .unwrap();
    }
    out
}

/// The ingest lines of `parallelism`, `plan`'s ingest parallelism for
/// `config`, in the text [`installed`] writes.
fn planned_ingest(
    plan: &InstallablePlan,
    parallelism: &IngestParallelism,
    config: Config,
) -> String {
    let width_ms: BTreeMap<usize, u64> = plan
        .ingestion_refresh_groups()
        .unwrap()
        .iter()
        .flat_map(|group| {
            let width_ms = match group.refresh {
                IngestionRefresh::Periodic(window) => window.width_ms,
                IngestionRefresh::Once(window) => window.width_ms(),
                IngestionRefresh::NoWindow => 0,
            };
            group.views.iter().map(move |view| (view.node_id, width_ms))
        })
        .collect();
    let mut out = String::new();
    writeln!(
        out,
        "ingest: shards {}, close-time workers {}",
        parallelism.shards, parallelism.close_time_workers
    )
    .unwrap();
    for (index, task) in parallelism.tasks.iter().enumerate() {
        let parallelism = match task.data_parallelism {
            DataParallelism::BySeries { copies } if copies > 1 => format!(
                "data parallelism ×{copies} by series_id % {copies}, merge: concatenate at window close"
            ),
            DataParallelism::BySeries { .. } | DataParallelism::None => "no data parallelism".into(),
        };
        let built = match task.built {
            BuildTiming::BySource => "by the collector".to_string(),
            BuildTiming::AsSamplesArrive => "as samples arrive".to_string(),
            BuildTiming::WhenWindowCloses if config.build_as_samples_arrive => {
                format!("when the window closes ({})", task.reason)
            }
            BuildTiming::WhenWindowCloses => "when the window closes".to_string(),
        };
        let waits_for = if task.waits_for.is_empty() {
            "-".to_string()
        } else {
            let waits: Vec<String> = task.waits_for.iter().map(|t| format!("g{t}")).collect();
            waits.join(",")
        };
        let views: Vec<String> = task.views.iter().map(ToString::to_string).collect();
        writeln!(
            out,
            "refresh group g{index} [{} views: {}]: {parallelism}; built: {built}; one window at a time: {}; waits for: {waits_for}",
            duration(width_ms[&task.views[0]] as i64),
            views.join(","),
            if task.one_window_at_a_time { "yes" } else { "no" },
        )
        .unwrap();
    }
    out
}

/// The lines of one installation in a snapshot that the parallelism plan
/// decides: every line but the header (the shard and worker counts, each
/// refresh group, the query workers and range steps in flight, and the
/// shared query-time nodes), or the install refusal.
fn planned_lines(installation: &str) -> String {
    installation
        .lines()
        .filter(|line| {
            line.starts_with("ingest:")
                || line.starts_with("refresh group")
                || line.starts_with("query:")
                || line.starts_with("shared query-time node")
                || line.starts_with("install refused")
        })
        .map(|line| format!("{line}\n"))
        .collect()
}

/// For every case and configuration, the planner's parallelism plan
/// ([`asap_data_plane_server::planning::plan_parallelism`]) printed as the engine's decisions are
/// equals the case's snapshot (its ingest and query lines): the planner
/// decides what the engines decided.
#[test]
fn plan_parallelism_matches_today() {
    let mut differ = Vec::new();
    for case in corpus_cases().into_iter().chain(synthetic_cases()) {
        let Ok(plan) = &case.plan else {
            continue;
        };
        let path = snapshots_dir().join(format!("{}.txt", case.name));
        let snapshot = std::fs::read_to_string(&path).unwrap();
        // One installation per `== threads: … ==` header, in `configs` order.
        let installations: Vec<&str> = snapshot.split("\n== ").skip(1).collect();
        let configs = configs(&case);
        assert_eq!(installations.len(), configs.len(), "{}", path.display());
        for (installation, config) in installations.into_iter().zip(configs) {
            let expected = planned_lines(installation);
            let actual = planned(plan, &case.collector_views, config);
            if actual != expected {
                differ.push(format!(
                    "{} {}:\n--- snapshot\n{expected}+++ planner\n{actual}",
                    path.display(),
                    config.header()
                ));
            }
        }
    }
    assert!(
        differ.is_empty(),
        "the planner's parallelism plan differs from the engine's decisions:\n{}",
        differ.join("\n")
    );
}

/// Every corpus workload's plan is parallelized as its snapshot records
/// (example 1 with raw data kept also with query-time sharing off).
#[test]
fn corpus_parallelism_matches_snapshots() {
    check(corpus_cases());
}

/// Each synthetic case (one decision each: data parallelism by series,
/// waits and one window at a time, the order-sensitive and collector
/// splits, series combined) is parallelized as its snapshot records.
#[test]
fn synthetic_parallelism_matches_snapshots() {
    check(synthetic_cases());
}
