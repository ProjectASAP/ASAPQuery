//! IN-list selectivity end to end: `asap_planner` over the `drill_cnt` intent's facts at scale
//! x1, q1 the top 10 hosts of `flows`, q2 the users of `auth` under `host IN
//! (k values)`, lowered as the SIL frontend lowers them (placeholders
//! `'__sil_Y_i'`, the hole guard as deployment exclusions), with the
//! lightcone query `SELECT host, user, count(*) … GROUP BY host, user` in
//! full mode. Fixtures in `tests/inlist_selectivity/`: `data.json` (the
//! `drill_cnt` intent's facts at scale x1, `drill_cnt.x1/data.json`),
//! `tables.json`, and `query_workload.json` (the
//! lowered full-mode workload, q2's IN-list as `{in_list}`).

use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;
use std::process::Command;

use serde_json::{json, Value};

use crate::asap_planner::TempFile;

/// A fixture file of `tests/inlist_selectivity/`.
fn fixture(name: &str) -> Value {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests/inlist_selectivity")
        .join(name);
    serde_json::from_str(&std::fs::read_to_string(&path).unwrap()).unwrap()
}

/// `drill_cnt` x1's data facts; without `host` in `auth`'s and `flows`'
/// `distinct_values_per_label` unless `host_declared`.
fn data(host_declared: bool) -> Value {
    let mut data = fixture("data.json");
    if !host_declared {
        for source in ["flows", "auth"] {
            data["sources"][source]["distinct_values_per_label"]
                .as_object_mut()
                .unwrap()
                .remove("host");
        }
    }
    data
}

/// The values q2's IN-list holds.
#[derive(Clone, Copy, PartialEq)]
enum Values {
    /// The SIL frontend's placeholders `'__sil_Y_0'`, ….
    Placeholders,
    /// Literal hosts `'h0'`, ….
    Literals,
}

impl Values {
    /// Value `i` as an SQL literal's text, without quotes.
    fn value(self, i: usize) -> String {
        match self {
            Values::Placeholders => format!("__sil_Y_{i}"),
            Values::Literals => format!("h{i}"),
        }
    }
}

/// The workload: q1, q2 with `k` values of `values`, and the lightcone
/// query when `lightcone`, over [`data`]`(host_declared)`.
fn workload(k: usize, values: Values, lightcone: bool, host_declared: bool) -> Value {
    let mut queries = fixture("query_workload.json");
    let entries = queries["repeating_queries"].as_array_mut().unwrap();
    let in_list = (0..k)
        .map(|i| format!("'{}'", values.value(i)))
        .collect::<Vec<_>>()
        .join(", ");
    let q2 = entries[1]["query"]
        .as_str()
        .unwrap()
        .replace("{in_list}", &in_list);
    entries[1]["query"] = json!(q2);
    if !lightcone {
        entries.truncate(2);
    }
    json!({"query_workload": queries, "data_workload": data(host_declared)})
}

/// The deployment capabilities: the hole guard for `values` when `guard`
/// (no ingestion-time candidate and none kept across evaluations reads its
/// first value, as `lower_intents` adds), and `extra` exclusions.
fn capabilities(values: Values, guard: bool, extra: &[Value]) -> Value {
    let mut excluded: Vec<Value> = Vec::new();
    if guard {
        let first = json!({"Utf8": values.value(0)});
        excluded.push(json!({"timing": "ingestion_time", "reads_constant": first}));
        excluded.push(json!({"kept_across_evaluations": true, "reads_constant": first}));
    }
    excluded.extend(extra.iter().cloned());
    json!({"excluded_candidates": excluded})
}

/// No query-time scan: q2 can only read the lightcone's state.
fn no_query_time_scan() -> Value {
    json!({"timing": "query_time", "operator": "Scan"})
}

/// One node of the selected plan with its cost line.
#[derive(Debug, Clone, PartialEq)]
struct NodeLine {
    id: u64,
    operator: String,
    timing: String,
    cost_per_second: f64,
    detail: String,
    /// The payload's JSON (its predicates, keys, …).
    payload: String,
    producers: Vec<u64>,
}

impl NodeLine {
    /// The line without its id, which the plan numbers: comparable across
    /// plans.
    fn without_id(&self) -> (String, String, String, String) {
        (
            self.operator.clone(),
            self.timing.clone(),
            format!("{:.6e}", self.cost_per_second),
            self.detail.clone(),
        )
    }
}

/// The plan Stage 3 selected and its cost.
struct Planned {
    cost_per_second: f64,
    nodes: BTreeMap<u64, NodeLine>,
    roots: Vec<u64>,
}

impl Planned {
    /// The nodes query `query` (its index in the workload) reaches, its
    /// root first.
    fn reached(&self, query: usize) -> Vec<&NodeLine> {
        let mut seen = BTreeSet::new();
        let mut order = Vec::new();
        let mut stack = vec![self.roots[query]];
        while let Some(id) = stack.pop() {
            if seen.insert(id) {
                let node = &self.nodes[&id];
                order.push(node);
                stack.extend(node.producers.iter().copied());
            }
        }
        order
    }

    /// The nodes `query` reaches of operator `operator`.
    fn reached_of(&self, query: usize, operator: &str) -> Vec<&NodeLine> {
        self.reached(query)
            .into_iter()
            .filter(|node| node.operator == operator)
            .collect()
    }

    /// The lightcone's chain builds: the ingestion-time chains over all
    /// 100,000 (host, user) groups, without ids, sorted. The wider levels
    /// over them are left out: which the selection keeps trades off against
    /// the query-time merge, which shrinks with |$Y|.
    fn lightcone_chain_lines(&self) -> Vec<(String, String, String, String)> {
        let mut lines: Vec<_> = self
            .nodes
            .values()
            .filter(|node| {
                node.timing == "ingestion_time"
                    && node.operator == "SummaryTumblingWindowChain"
                    && node.detail.contains("for 100000 groups")
            })
            .map(NodeLine::without_id)
            .collect();
        lines.sort();
        lines
    }

    /// The node holding the IN-list's first value `first` in its payload.
    fn holding<'a>(&'a self, first: &str) -> Vec<&'a NodeLine> {
        self.nodes
            .values()
            .filter(|node| node.payload.contains(&format!("\"{first}\"")))
            .collect()
    }
}

/// `asap_planner --run-until stage3`'s document over `workload` with
/// `capabilities` and the fixture's tables.
fn document(workload: &Value, capabilities: &Value) -> Value {
    let workload = TempFile::json(workload);
    let capabilities = TempFile::json(capabilities);
    let tables: Vec<String> = fixture("tables.json")
        .as_array()
        .unwrap()
        .iter()
        .map(Value::to_string)
        .collect();
    let mut args = vec![
        "--workload",
        workload.path(),
        "--deployment-capabilities",
        capabilities.path(),
        "--run-until",
        "stage3",
        "--format",
        "json",
    ];
    for table in &tables {
        args.extend(["--sql-catalog-table", table.as_str()]);
    }
    let output = Command::new(env!("CARGO_BIN_EXE_asap_planner"))
        .args(&args)
        .output()
        .unwrap();
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert_eq!(output.status.code(), Some(0), "{stderr}");
    serde_json::from_slice(&output.stdout).unwrap()
}

/// The plan `asap_planner` selects over `workload` with `capabilities`.
fn plan(workload: &Value, capabilities: &Value) -> Planned {
    planned(&document(workload, capabilities)["stage3_plan_selection"])
}

/// The selected plan of a `stage3_plan_selection` section.
fn planned(selection: &Value) -> Planned {
    let cost = &selection["cost"];
    let per_node = cost["per_node"].as_object().unwrap();
    let plan = &selection["plan"];
    let nodes = plan["nodes"]
        .as_array()
        .unwrap()
        .iter()
        .map(|node| {
            let id = node["id"].as_u64().unwrap();
            let line = &per_node[&id.to_string()];
            let typed: asap_types::plan::physical_asap_dag::PhysicalASAPDAGNode =
                serde_json::from_value(node.clone()).unwrap();
            let node_line = NodeLine {
                id,
                operator: line["operator"].as_str().unwrap().to_owned(),
                timing: line["timing"].as_str().unwrap().to_owned(),
                cost_per_second: line["cost_per_second"].as_f64().unwrap(),
                detail: line["detail"].as_str().unwrap().to_owned(),
                payload: node["payload"].to_string(),
                producers: typed.producers().into_iter().map(|p| p as u64).collect(),
            };
            (id, node_line)
        })
        .collect();
    Planned {
        cost_per_second: cost["cost_per_second"].as_f64().unwrap(),
        nodes,
        roots: plan["roots"]
            .as_array()
            .unwrap()
            .iter()
            .map(|root| root.as_u64().unwrap())
            .collect(),
    }
}

/// On-demand holes (`IntentPlanningMode::IntentOnDemandHoles`): q1 and q2 with `k`
/// placeholders, the hole guard, no lightcone.
fn on_demand(k: usize) -> Planned {
    plan(
        &workload(k, Values::Placeholders, false, true),
        &capabilities(Values::Placeholders, true, &[]),
    )
}

/// Full intent: q1, q2 with `k` placeholders and the lightcone query,
/// the hole guard, and `extra` exclusions.
fn full(k: usize, extra: &[Value]) -> Planned {
    plan(
        &workload(k, Values::Placeholders, true, true),
        &capabilities(Values::Placeholders, true, extra),
    )
}

/// The number `detail` states right after `before` (e.g. `"scan "`).
fn number_after(detail: &str, before: &str) -> u64 {
    let start = detail
        .find(before)
        .unwrap_or_else(|| panic!("no {before:?} in {detail}"))
        + before.len();
    detail[start..]
        .split(|c: char| !c.is_ascii_digit())
        .next()
        .and_then(|digits| digits.parse().ok())
        .unwrap_or_else(|| panic!("no number after {before:?} in {detail}"))
}

/// Whether `a` is within `tolerance` (relative) of `b`.
fn close(a: f64, b: f64, tolerance: f64) -> bool {
    (a - b).abs() <= tolerance * b.abs()
}

/// In on-demand holes, q2 reads the selected hosts' rows at query time, so its
/// cost grows with |$Y|: `auth`'s 10,000 rows/s over 10,000 hosts are 600
/// rows per host in 10 min, so its scan reads 600·k rows and its
/// aggregate groups them into at most 10·k users (100,000 series, 10 per
/// host); q1's nodes are the same for every |$Y|.
#[test]
fn query_time_cost_grows_with_the_in_list_size() {
    let sizes = [1, 10, 100, 1_000];
    let plans: Vec<Planned> = sizes.iter().map(|&k| on_demand(k)).collect();
    for pair in plans.windows(2) {
        assert!(
            pair[0].cost_per_second < pair[1].cost_per_second,
            "{} !< {}",
            pair[0].cost_per_second,
            pair[1].cost_per_second
        );
    }
    let q1_lines = |planned: &Planned| -> Vec<_> {
        planned
            .reached(0)
            .into_iter()
            .map(NodeLine::without_id)
            .collect()
    };
    for planned in &plans[1..] {
        assert_eq!(q1_lines(planned), q1_lines(&plans[0]));
    }
    for (&k, planned) in sizes.iter().zip(&plans) {
        let scans = planned.reached_of(1, "Scan");
        assert_eq!(scans.len(), 1, "q2 scans auth once");
        assert_eq!(
            number_after(&scans[0].detail, "scan "),
            600 * k as u64,
            "{}",
            scans[0].detail
        );
        let aggregates = planned.reached_of(1, "Aggregate");
        assert_eq!(aggregates.len(), 1);
        let detail = &aggregates[0].detail;
        assert_eq!(
            number_after(detail, "hash aggregate "),
            600 * k as u64,
            "{detail}"
        );
        assert!(
            number_after(detail, " rows into ") <= 10 * k as u64,
            "{detail}"
        );
    }
}

/// The lightcone's kept state is built without the IN-list (the hole
/// guard keeps every placeholder at query time), so its (host, user) chain
/// build costs the same for every |$Y|; only the query-time compensation
/// filter and what reads it shrink with k/N. q2 is forced onto the
/// lightcone (no query-time scan).
#[test]
fn kept_state_cost_does_not_depend_on_the_in_list_size() {
    let small = full(10, &[no_query_time_scan()]);
    let large = full(1_000, &[no_query_time_scan()]);
    assert!(!small.lightcone_chain_lines().is_empty());
    assert_eq!(small.lightcone_chain_lines(), large.lightcone_chain_lines());
    let chains: Vec<_> = small
        .reached(1)
        .into_iter()
        .filter(|node| node.timing == "ingestion_time" && node.detail.contains("100000 groups"))
        .collect();
    assert!(!chains.is_empty(), "q2 reads the (host, user) lightcone");
    let filter_kept = |planned: &Planned| {
        let filters = planned.reached_of(1, "Filter");
        assert_eq!(filters.len(), 1, "one compensation filter");
        let detail = filters[0].detail.clone();
        (
            number_after(&detail, "filter: keep "),
            number_after(&detail, " of "),
        )
    };
    let (kept_small, read_small) = filter_kept(&small);
    let (kept_large, read_large) = filter_kept(&large);
    // 10 and 1,000 of 10,000 hosts, of the windows' states each plan
    // reads (which levels it keeps trades off against this filter).
    assert_eq!(kept_small, (read_small as f64 / 1_000.0).round() as u64);
    assert_eq!(kept_large, (read_large as f64 / 10.0).round() as u64);
    // The merge by user reads the 10 hosts' 100 users' states.
    let merges: Vec<String> = small
        .reached_of(1, "SummaryMerge")
        .into_iter()
        .map(|node| node.detail.clone())
        .collect();
    assert!(
        merges
            .iter()
            .any(|detail| detail.starts_with("merge 100 states into 100;")),
        "q2's merges at |$Y| = 10: {merges:?}"
    );
}

/// With 10 of 10,000 hosts bound, reading them at query time (≈28/s)
/// is far cheaper than keeping the (host, user) lightcone (≈68/s of
/// ingestion alone): the full-intent plan reads no (host, user) state for
/// q2 and costs what on-demand holes cost, plus the lightcone root's own
/// once-in-49-days evaluation.
#[test]
fn the_lightcone_is_dropped_when_few_keys_are_bound() {
    let planned = full(10, &[]);
    assert!(
        planned
            .reached(1)
            .iter()
            .all(|node| node.timing != "ingestion_time" || !node.detail.contains("100000 groups")),
        "q2 reads the lightcone"
    );
    let on_demand = on_demand(10);
    assert!(
        close(planned.cost_per_second, on_demand.cost_per_second, 0.001),
        "full {} vs on-demand {}",
        planned.cost_per_second,
        on_demand.cost_per_second
    );
}

/// The planner reads k from the plan's IN-list the same way for SIL
/// placeholders and literal hosts: under the same exclusions (each with
/// its own first value), equal costs and per-node lines.
#[test]
fn placeholders_and_literals_cost_the_same() {
    let placeholders = plan(
        &workload(10, Values::Placeholders, false, true),
        &capabilities(Values::Placeholders, true, &[]),
    );
    let literals = plan(
        &workload(10, Values::Literals, false, true),
        &capabilities(Values::Literals, true, &[]),
    );
    assert_eq!(placeholders.cost_per_second, literals.cost_per_second);
    let lines = |planned: &Planned| -> Vec<_> {
        let mut lines: Vec<_> = planned.nodes.values().map(NodeLine::without_id).collect();
        lines.sort();
        lines
    };
    assert_eq!(lines(&placeholders), lines(&literals));
}

/// Plain literal SQL without the hole guard folds `host IN ('h0', …)`
/// into an ingestion-time scan, whose chain then holds only the selected
/// hosts' users: 100 groups for 10 hosts (100,000 series x 10/10,000),
/// ≈29/s; 1,000 hosts cost more.
#[test]
fn a_literal_in_list_shrinks_its_ingestion_time_state() {
    let literal = |k| {
        plan(
            &workload(k, Values::Literals, false, true),
            &capabilities(Values::Literals, false, &[]),
        )
    };
    let small = literal(10);
    let chains: Vec<_> = small
        .reached(1)
        .into_iter()
        .filter(|node| node.operator == "SummaryTumblingWindowChain")
        .collect();
    assert_eq!(chains.len(), 1, "q2 keeps an ingestion-time chain");
    assert!(
        chains[0].detail.contains("for 100 groups"),
        "{}",
        chains[0].detail
    );
    assert!(
        small.cost_per_second < 30.0,
        "{} (≈29/s expected)",
        small.cost_per_second
    );
    let large = literal(1_000);
    assert!(small.cost_per_second < large.cost_per_second);
}

/// Without `host` declared, an IN-list on it keeps every row: on-demand holes,
/// full intent and plain literal SQL cost 192.9132, 169.4972 and 141.1861 per
/// second (each scan and filter still evaluates its 10-value IN-list on every
/// row it reads; `auth`'s periodic series each reach every 10 s window, so its
/// chain keeps every group).
#[test]
fn an_undeclared_label_keeps_every_row() {
    let rounded = |cost: f64| (cost * 1e4).round() / 1e4;
    let mode2 = plan(
        &workload(10, Values::Placeholders, false, false),
        &capabilities(Values::Placeholders, true, &[]),
    );
    assert_eq!(rounded(mode2.cost_per_second), 192.9132);
    let lightcone = plan(
        &workload(10, Values::Placeholders, true, false),
        &capabilities(Values::Placeholders, true, &[]),
    );
    assert_eq!(rounded(lightcone.cost_per_second), 169.4972);
    let literal = plan(
        &workload(10, Values::Literals, false, false),
        &capabilities(Values::Literals, false, &[]),
    );
    assert_eq!(rounded(literal.cost_per_second), 141.1861);
}

/// `sum(rate(m{job="a"}[5m]))` once, `m` 1,000 series every 15 s holding
/// 60,000 rows, `job` declared with `jobs` values when given; its plan.
fn promql_rate_of_one_job(jobs: Option<u64>, matcher: bool) -> Planned {
    let mut facts = json!({"series_count": 1000, "sample_interval": 15000, "rows_held": 60000});
    if let Some(jobs) = jobs {
        facts["distinct_values_per_label"] = json!({"job": jobs});
    }
    let query = match matcher {
        true => r#"sum(rate(m{job="a"}[5m]))"#,
        false => "sum(rate(m[5m]))",
    };
    let workload = json!({
        "query_workload": {"language": "promql", "query_batch": [{
            "query": query,
            "requirements": {"accuracy": {"max_error": 0.0, "failure_probability": 0.0}},
            "predictability": "unknown",
            "invocations": 1,
        }]},
        "data_workload": {"arrival": "unknown", "sources": {"m": facts}},
    });
    plan(&workload, &json!({}))
}

/// The rows the plan's one query-time scan outputs.
fn scanned_rows(planned: &Planned) -> u64 {
    let scans = planned.reached_of(0, "Scan");
    assert_eq!(scans.len(), 1);
    number_after(&scans[0].detail, "scan ")
}

/// A PromQL label matcher is an `In` of one value: with `job` declared
/// at 10 values, `m{job="a"}` reads a tenth of `m`'s rows; with `job`
/// undeclared it reads all of them.
#[test]
fn a_promql_label_matcher_keeps_its_share() {
    let all = scanned_rows(&promql_rate_of_one_job(None, false));
    assert_eq!(scanned_rows(&promql_rate_of_one_job(None, true)), all);
    assert_eq!(
        scanned_rows(&promql_rate_of_one_job(Some(10), true)),
        all / 10
    );
}

// The lightcone's compensation filter applied before the time merge.

/// In the forced-lightcone plan the compensation filter reads the
/// windows' states (the `TimeRangeCover` over the (host, user) chain), so
/// the time merge after it merges k/N of the 1,003,333 states: no
/// query-time merge on q2's path merges more than the filter keeps.
#[test]
fn the_compensation_filter_runs_before_the_time_merge() {
    let planned = full(10, &[no_query_time_scan()]);
    let filters = planned.reached_of(1, "Filter");
    assert_eq!(filters.len(), 1);
    let filter = filters[0];
    let inputs: Vec<&str> = filter
        .producers
        .iter()
        .map(|id| planned.nodes[id].operator.as_str())
        .collect();
    assert!(
        inputs
            .iter()
            .all(|operator| matches!(*operator, "TimeRangeCover" | "TimeRange")),
        "the filter reads {inputs:?}"
    );
    let kept = number_after(&filter.detail, "filter: keep ");
    for merge in planned.reached_of(1, "SummaryMerge") {
        assert!(
            number_after(&merge.detail, "merge ") <= kept,
            "{} merges more than the filter keeps ({kept})",
            merge.detail
        );
    }
}

/// Forced onto the lightcone at |$Y| = 10, the compensation filter below the
/// window merge makes the lightcone cost q1 (≈27.85/s) plus the (host, user)
/// chain (≈53.8/s) plus q2's query time over the kept hosts' windows
/// (≈7.4/s). The selection finds a cheap shape: one 10 s level, no wider
/// levels to maintain, 89.03/s (98.22/s with the cost calibration's scan and
/// filter predicates; at least 30/s for the chain). With the filter above the
/// time merge it is ≈130.9/s.
#[test]
fn filtering_before_the_time_merge_cuts_the_forced_lightcone_cost() {
    let planned = full(10, &[no_query_time_scan()]);
    assert!(
        planned.cost_per_second <= 99.0 && planned.cost_per_second > 27.85 + 30.0,
        "{} (at most 99/s expected)",
        planned.cost_per_second
    );
}

/// With the filter below the time merge, every node
/// holding a placeholder still runs at query time (so none is kept across
/// evaluations: only ingestion-time nodes are), and the lightcone's chain
/// build is the same for |$Y| = 10 and 1,000 (byte-identical lines).
#[test]
fn the_hole_guard_holds_with_the_filter_below_the_time_merge() {
    for k in [10, 1_000] {
        let planned = full(k, &[no_query_time_scan()]);
        let holding = planned.holding(&Values::Placeholders.value(0));
        assert!(!holding.is_empty(), "k = {k}");
        for node in holding {
            assert_eq!(node.timing, "query_time", "k = {k}: {node:?}");
        }
    }
    assert_eq!(
        full(10, &[no_query_time_scan()]).lightcone_chain_lines(),
        full(1_000, &[no_query_time_scan()]).lightcone_chain_lines()
    );
}

/// Pass 2 offers the compensation filter below the
/// time merge: some memo group has a `SummaryMerge` candidate over a group
/// computed by a `Filter` holding the IN-list's placeholders, over a group
/// computed by a `TimeRangeCover` (or `TimeRange`) of the lightcone's chain
/// windows.
#[test]
fn pass2_offers_the_compensation_filter_over_the_windows() {
    let document = document(
        &workload(10, Values::Placeholders, true, true),
        &capabilities(Values::Placeholders, true, &[]),
    );
    let pass2 = document["memo"]["steps"]
        .as_array()
        .unwrap()
        .iter()
        .find(|step| step["step"] == "pass2")
        .unwrap();
    let groups = pass2["groups"].as_array().unwrap();
    let candidates = |group: u64| groups[group as usize]["candidates"].as_array().unwrap();
    let only_child = |candidate: &Value| -> Option<u64> {
        match candidate["children"].as_array().unwrap().as_slice() {
            [child] => child.as_u64(),
            _ => None,
        }
    };
    let placeholder = format!("\"{}\"", Values::Placeholders.value(0));
    let windows_filter = |group: u64| {
        candidates(group).iter().any(|filter| {
            filter["label"] == "Filter"
                && filter["operator"].to_string().contains(&placeholder)
                && only_child(filter).is_some_and(|windows| {
                    candidates(windows).iter().any(|candidate| {
                        let label = candidate["label"].as_str().unwrap();
                        label.starts_with("TimeRangeCover") || label.starts_with("TimeRange ")
                    })
                })
        })
    };
    let offered = (0..groups.len() as u64).any(|group| {
        candidates(group).iter().any(|merge| {
            merge["label"] == "SummaryMerge" && only_child(merge).is_some_and(windows_filter)
        })
    });
    assert!(
        offered,
        "no SummaryMerge over Filter(TimeRangeCover) in pass 2"
    );
}

/// With a Zipf(1) skew declared on `auth`'s hosts and q2's
/// placeholders marked as the heaviest hosts (`heaviest_value_placeholders`,
/// which the SIL lowering adds for a count-ranked `ORDER BY … DESC LIMIT
/// k`), q2's scan keeps the top 10 hosts' share H_10/H_10000 = 0.2993 of
/// the 6,000,000 rows, not 10/10,000; the same IN-list of literal hosts
/// (arbitrary values, not marked) keeps 10/10,000.
#[test]
fn the_heaviest_bound_values_keep_their_zipf_share() {
    let skewed = |values: Values| {
        let mut workload = workload(10, values, false, true);
        workload["data_workload"]["sources"]["auth"]["zipf_exponent_per_label"] =
            json!({"host": 1.0});
        if values == Values::Placeholders {
            workload["data_workload"]["heaviest_value_placeholders"] = json!((0..10)
                .map(|i| json!({"Utf8": values.value(i)}))
                .collect::<Vec<_>>());
        }
        plan(&workload, &capabilities(values, true, &[]))
    };
    let heaviest = skewed(Values::Placeholders);
    let scans = heaviest.reached_of(1, "Scan");
    assert_eq!(number_after(&scans[0].detail, "scan "), 1_795_517);
    let literal = skewed(Values::Literals);
    let scans = literal.reached_of(1, "Scan");
    assert_eq!(number_after(&scans[0].detail, "scan "), 6_000);
}

/// A single bound host: the filter below the window merge keeps 10 of
/// the windows' 1,003,333 states, which rounds their count far more than
/// the merge of all windows does; the merge still folds what the merge of
/// all windows folds per state (Stage 3 checks candidates of one group
/// fold the same rows), so the forced lightcone plans.
#[test]
fn a_single_bound_host_plans_on_the_lightcone_through_one_filter() {
    let planned = full(1, &[no_query_time_scan()]);
    assert!(planned.cost_per_second.is_finite());
    assert_eq!(planned.reached_of(1, "Filter").len(), 1);
}

/// The heaviest 10 hosts hold 0.2993 of `auth`'s rows, and, each of its
/// series sampled every 10 s, 0.2993 of its series and so of its (host,
/// user) states, one per series and window: forced onto the lightcone, the
/// compensation filter keeps 0.2993 of the windows' states, not the
/// 10/10,000 of them uniform hosts would.
#[test]
fn a_skewed_binding_of_periodic_series_keeps_its_rows_share_of_the_lightcone_states() {
    let mut workload = workload(10, Values::Placeholders, true, true);
    workload["data_workload"]["sources"]["auth"]["zipf_exponent_per_label"] = json!({"host": 1.0});
    workload["data_workload"]["heaviest_value_placeholders"] = json!((0..10)
        .map(|i| json!({"Utf8": Values::Placeholders.value(i)}))
        .collect::<Vec<_>>());
    let planned = plan(
        &workload,
        &capabilities(Values::Placeholders, true, &[no_query_time_scan()]),
    );
    let filters = planned.reached_of(1, "Filter");
    assert_eq!(filters.len(), 1);
    let detail = &filters[0].detail;
    let (kept, read) = (
        number_after(detail, "filter: keep "),
        number_after(detail, " of "),
    );
    assert_eq!(kept, (read as f64 * 0.299_253).round() as u64, "{detail}");
}
