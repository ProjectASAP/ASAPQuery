//! What every selected plan keeps, checked on the `asap_planner` documents
//! the snapshot tests plan ([`contract_violations`]): a regenerated snapshot
//! accepts a changed plan, not a plan that breaks one of these.
//!
//! That the MILP's objective is the plan's cost and that the composed error
//! meets the accuracy target are checked where they are computed: in
//! `asap-planner-integration-tests/tests/stage3_objective.rs` and in
//! `asap-stage3-plan-selection`'s tests of constraint (K).

use std::collections::BTreeSet;

use serde_json::{json, Value};

/// Two costs of the document are equal within this relative difference: its
/// numbers are rounded, and a sum of rounded numbers is off by more.
const COST_TOLERANCE: f64 = 1e-3;

/// Each contract the plan selected in `document` breaks, one line each:
///
/// - every node's cost is a number of at least 0, and they sum to the plan's
///   cost, which is at most that of the plan the search started from;
/// - every input of a selected candidate is read from a producer that meets
///   the physical requirement;
/// - every query has a root and an accepted accuracy;
/// - the plan's materialized views can be derived.
///
/// None for a document without a plan.
pub(crate) fn contract_violations(document: &Value) -> Vec<String> {
    let stage3 = &document["stage3_plan_selection"];
    let plan = &stage3["plan"];
    if !plan.is_object() {
        return Vec::new();
    }
    let mut violations = Vec::new();

    let cost = stage3["cost"]["cost_per_second"].as_f64();
    let mut nodes_cost = 0.0;
    for (node, node_cost) in stage3["cost"]["per_node"].as_object().unwrap() {
        match node_cost["cost_per_second"].as_f64() {
            Some(cost) if cost >= 0.0 => nodes_cost += cost,
            _ => violations.push(format!(
                "node {node} costs {}",
                node_cost["cost_per_second"]
            )),
        }
    }
    let equal = |a: f64, b: f64| (a - b).abs() <= COST_TOLERANCE * a.abs().max(b.abs());
    if !cost.is_some_and(|cost| equal(cost, nodes_cost)) {
        violations.push(format!(
            "the plan costs {cost:?}/s, its nodes {nodes_cost}/s"
        ));
    }
    let upper_bound = stage3["milp_upper_bound_cost_per_second"].as_f64();
    if let (Some(cost), Some(bound)) = (cost, upper_bound) {
        if cost > bound && !equal(cost, bound) {
            violations.push(format!(
                "the plan costs {cost}/s, the plan the search started from {bound}/s"
            ));
        }
    }

    let candidates = document["stage2_physical_asap_optimization"]["physical_candidates"]
        .as_array()
        .unwrap();
    let selected_edges = |input: &Value| -> Vec<Value> {
        let edges = input["edges"].as_array().unwrap();
        edges
            .iter()
            .filter(|edge| edge["selected"] == json!(true))
            .cloned()
            .collect()
    };
    let inputs = |candidate: &Value| candidate["inputs"].as_array().unwrap().clone();
    let producers: BTreeSet<u64> = candidates
        .iter()
        .flat_map(inputs)
        .flat_map(|input| selected_edges(&input))
        .map(|edge| edge["producer"].as_u64().unwrap())
        .collect();
    for candidate in candidates {
        let id = candidate["id"].as_u64().unwrap();
        let inputs = inputs(candidate);
        let selected =
            producers.contains(&id) || inputs.iter().any(|input| !selected_edges(input).is_empty());
        for (index, input) in inputs.iter().enumerate().filter(|_| selected) {
            let edges = selected_edges(input);
            if edges.is_empty() {
                violations.push(format!("input {index} of candidate {id} has no producer"));
            }
            for edge in edges {
                if edge["satisfies_physical_requirement"] != json!(true) {
                    violations.push(format!(
                        "input {index} of candidate {id} reads candidate {}, which does not \
                         meet its physical requirement",
                        edge["producer"]
                    ));
                }
            }
        }
    }

    let count = |value: &Value| value.as_array().map_or(0, Vec::len);
    let queries = count(&document["workload"]["queries"]);
    let roots = count(&plan["roots"]) + count(&plan["scalar_roots"]);
    if roots != queries {
        violations.push(format!("{queries} queries, {roots} plan roots"));
    }
    let accepted = count(&stage3["accepted_accuracy_per_query"]);
    if accepted != queries {
        violations.push(format!("{queries} queries, {accepted} accepted accuracies"));
    }
    if let Some(error) = stage3["materialized_views_error"].as_str() {
        violations.push(format!("no materialized views: {error}"));
    }
    violations
}

/// A document breaking no contract: a scan (candidate 1) read by an
/// aggregate (candidate 0), one query, 2/s + 1/s.
fn document() -> Value {
    json!({
        "workload": {"queries": [{"text": "q1"}]},
        "stage2_physical_asap_optimization": {"physical_candidates": [
            {"id": 0, "inputs": [{"group": 1, "edges": [
                {"producer": 1, "satisfies_physical_requirement": true, "selected": true},
                {"producer": 2, "satisfies_physical_requirement": false, "selected": false},
            ]}]},
            {"id": 1, "inputs": []},
            {"id": 2, "inputs": []},
        ]},
        "stage3_plan_selection": {
            "plan": {"nodes": [{"id": 0}, {"id": 1}], "roots": [1], "scalar_roots": []},
            "cost": {"cost_per_second": 3.0, "per_node": {
                "0": {"cost_per_second": 2.0}, "1": {"cost_per_second": 1.0},
            }},
            "milp_upper_bound_cost_per_second": 3.0,
            "accepted_accuracy_per_query": [{"accepted_metric": null}],
        },
    })
}

/// Breaking any one contract is reported, and nothing else is.
#[test]
fn each_broken_contract_is_reported() {
    assert_eq!(contract_violations(&document()), Vec::<String>::new());
    let stage3 = "/stage3_plan_selection";
    let edges = "/stage2_physical_asap_optimization/physical_candidates/0/inputs/0/edges";
    for (path, value, violation) in [
        (
            format!("{stage3}/cost/cost_per_second"),
            json!(2.9),
            "the plan costs Some(2.9)/s, its nodes 3/s",
        ),
        (
            format!("{stage3}/cost/per_node/0/cost_per_second"),
            json!(null),
            "node 0 costs null",
        ),
        (
            format!("{stage3}/milp_upper_bound_cost_per_second"),
            json!(2.9),
            "the plan costs 3/s, the plan the search started from 2.9/s",
        ),
        (
            format!("{edges}/0/satisfies_physical_requirement"),
            json!(false),
            "input 0 of candidate 0 reads candidate 1, which does not meet its physical requirement",
        ),
        (
            format!("{stage3}/plan/roots"),
            json!([]),
            "1 queries, 0 plan roots",
        ),
        (
            format!("{stage3}/accepted_accuracy_per_query"),
            json!([]),
            "1 queries, 0 accepted accuracies",
        ),
    ] {
        let mut broken = document();
        *broken.pointer_mut(&path).unwrap() = value;
        let violations = contract_violations(&broken);
        assert!(
            violations.iter().any(|line| line == violation),
            "{path}: {violations:?}"
        );
    }
    // An input none of whose producers is selected, of a candidate another
    // one reads.
    let mut broken = document();
    broken["stage2_physical_asap_optimization"]["physical_candidates"][1]["inputs"] =
        json!([{"group": 2, "edges": []}]);
    assert_eq!(
        contract_violations(&broken),
        ["input 0 of candidate 1 has no producer"]
    );
    let mut broken = document();
    broken["stage3_plan_selection"]["materialized_views_error"] = json!("no refresh");
    assert_eq!(
        contract_violations(&broken),
        ["no materialized views: no refresh"]
    );
}
