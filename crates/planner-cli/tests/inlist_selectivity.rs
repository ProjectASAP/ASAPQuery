//! IN-list selectivity end to end: `asap_planner` over the `drill_cnt` intent's facts at scale
//! x1, q1 the top 10 hosts of `flows`, q2 the users of `auth` under `host IN
//! (k literal hosts)`, and a PromQL label matcher. (A SIL binding is a hole
//! semi-join, not an IN-list: the planner's `sil_intents` and
//! `holes_timing` tests cover it.) Fixtures in `tests/inlist_selectivity/`: `data.json` (the
//! `drill_cnt` intent's facts at scale x1, `drill_cnt.x1/data.json`),
//! `tables.json`, and `query_workload.json` (q1 and q2, q2's IN-list as
//! `{in_list}`).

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

/// The workload: q1, and q2 with literal hosts `'h0'` to `'h{k - 1}'` in
/// its IN-list, over `data.json`.
fn workload(k: usize) -> Value {
    let mut queries = fixture("query_workload.json");
    let entries = queries["repeating_queries"].as_array_mut().unwrap();
    let in_list = (0..k)
        .map(|i| format!("'h{i}'"))
        .collect::<Vec<_>>()
        .join(", ");
    let q2 = entries[1]["query"]
        .as_str()
        .unwrap()
        .replace("{in_list}", &in_list);
    entries[1]["query"] = json!(q2);
    json!({"query_workload": queries, "data_workload": fixture("data.json")})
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

/// Plain literal SQL folds `host IN ('h0', …)`
/// into an ingestion-time scan, whose chain then holds only the selected
/// hosts' users: 100 groups for 10 hosts (100,000 series x 10/10,000),
/// ≈29/s; 1,000 hosts cost more.
#[test]
fn a_literal_in_list_shrinks_its_ingestion_time_state() {
    let literal = |k| plan(&workload(k), &json!({}));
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
