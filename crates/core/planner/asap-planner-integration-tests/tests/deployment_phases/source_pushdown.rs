//! The source phase (`assign_to_source`): which nodes of a selected plan a
//! source computes before ingest, from its declared capabilities
//! (docs/design/collector-sketch-ingest.md, §1). The plans are planned
//! through the facade with the data plane's capabilities.

use asap_planner::{
    assign_to_source, InstallablePlan, NotAssigned, PhysicalASAPNodeId, SourceCapabilities,
};
use serde_json::{json, Value};

use super::{data_plane_capabilities, plan_workload};

/// A collector's capabilities, as the design document prints them.
fn capabilities() -> Value {
    serde_json::from_str(&super::data("source-capabilities.json")).unwrap()
}

fn parse(capabilities: &Value) -> SourceCapabilities {
    SourceCapabilities::from_json(&capabilities.to_string()).unwrap()
}

/// The data plane's capabilities without raw data, and without multi-level
/// window chains unless `levels`.
fn capabilities_without_raw_data(levels: bool) -> asap_planner::DeploymentCapabilities {
    let mut capabilities = data_plane_capabilities();
    capabilities.raw_data_retained = false;
    if !levels {
        capabilities.excluded_candidates = serde_json::from_value(json!(
            [{"operator": "SummaryMergeWindows"}, {"operator": "TimeRangeCover"}]
        ))
        .unwrap();
    }
    capabilities
}

/// The plan of `queries`, evaluated every 10 s over the gauge `data`, each
/// quantile with a 5 % error target (a DDSketch chain).
fn plan(queries: &[&str], levels: bool) -> InstallablePlan {
    let entries: Vec<Value> = queries
        .iter()
        .map(|query| {
            let requirements = if query.starts_with("quantile") {
                json!({"accuracy": {"max_error": 0.05, "failure_probability": 0.3,
                    "accuracy_scope": "whole_result"}})
            } else {
                json!({})
            };
            json!({
                "query": query,
                "demand": {"fixed_interval_at": {"interval": 10000, "evaluation_phase": 0}},
                "requirements": requirements,
                "predictability": {"predictable": {"known_at": null}},
            })
        })
        .collect();
    let workload = serde_json::from_value(json!({
        "query_workload": {"language": "promql", "repeating_queries": entries},
        "data_workload": {"arrival": {"ingesting": {"rows_per_second": 100000.0}},
          "sources": {"data": {"series_count": 10000, "sample_interval": 100,
            "metric_type": "gauge", "column_signs": {"value": "non_negative"}}}},
    }))
    .unwrap();
    plan_workload(&workload, &capabilities_without_raw_data(levels))
}

/// The plan's nodes of operator `operator` (`ASAP` or `NonASAP` payload
/// key), by id.
fn nodes_of(plan: &InstallablePlan, operator: &str) -> Vec<PhysicalASAPNodeId> {
    plan.dag
        .nodes
        .iter()
        .filter(|node| {
            let payload = serde_json::to_value(&node.payload).unwrap();
            ["ASAP", "NonASAP"]
                .iter()
                .any(|side| !payload[side][operator].is_null())
        })
        .map(|node| node.id)
        .collect()
}

/// The plan's DDSketch chain.
fn chain(plan: &InstallablePlan) -> PhysicalASAPNodeId {
    let chains = nodes_of(plan, "SummaryTumblingWindowChain");
    let [chain] = chains.as_slice() else {
        panic!("chains {chains:?}")
    };
    *chain
}

fn reason(
    reasons: &[(PhysicalASAPNodeId, NotAssigned)],
    node: PhysicalASAPNodeId,
) -> Option<&NotAssigned> {
    reasons.iter().find(|(id, _)| *id == node).map(|(_, r)| r)
}

/// A quantile's leaf DDSketch chain is the one source view; its `Scan`
/// is on the source and every query-time node is not. With only that
/// view reading `data`, the data plane no longer reads `data` raw.
#[test]
fn a_leaf_sketch_chain_is_the_source_view() {
    let plan = plan(&["quantile_over_time(0.99, data[5m])"], false);
    let assignment = assign_to_source(&plan, &parse(&capabilities())).unwrap();
    let reasons = &assignment.not_assigned;
    let chain = chain(&plan);
    assert_eq!(assignment.dag.roots, [chain]);
    assert_eq!(
        assignment.backend_reads_raw,
        [("data".to_string(), false)].into()
    );
    let scans = nodes_of(&plan, "Scan");
    let mut on_source: Vec<_> = assignment.dag.nodes.iter().map(|node| node.id).collect();
    on_source.sort();
    let mut expected = vec![chain];
    expected.extend(&scans);
    expected.sort();
    assert_eq!(on_source, expected);
    for node in &plan.dag.nodes {
        if !expected.contains(&node.id) {
            assert!(
                reason(reasons, node.id).is_some(),
                "node {} has no reason",
                node.id
            );
        }
    }
}

/// `sum_over_time` is an exact `Sum` chain. The capabilities declare `Sum`
/// in `exact_accumulators`, so the chain is the source view, and the
/// data plane no longer reads `data` raw.
#[test]
fn a_leaf_exact_chain_is_the_source_view() {
    let plan = plan(&["sum_over_time(data[1m])"], false);
    let assignment = assign_to_source(&plan, &parse(&capabilities())).unwrap();
    let chain = chain(&plan);
    let summary_type = serde_json::to_value(
        &plan
            .dag
            .nodes
            .iter()
            .find(|node| node.id == chain)
            .unwrap()
            .payload,
    )
    .unwrap()["ASAP"]["SummaryTumblingWindowChain"]["summary_type"]
        .clone();
    assert_eq!(summary_type, json!({"ExactAggregate": ["Sum", "Sum"]}));
    assert_eq!(assignment.dag.roots, [chain]);
    assert_eq!(
        assignment.backend_reads_raw,
        [("data".to_string(), false)].into()
    );
}

/// `sum`, `count`, `avg`, `min` and `max` over time, and a quantile, over
/// one metric: every chain (`avg` reads the `Sum` and `Count` ones) is a
/// source view, and `data` is no longer read raw.
#[test]
fn exact_and_sketch_views_of_one_metric_all_go_to_the_source() {
    let plan = plan(
        &[
            "quantile_over_time(0.99, data[1m])",
            "sum_over_time(data[1m])",
            "count_over_time(data[1m])",
            "avg_over_time(data[1m])",
            "min_over_time(data[1m])",
            "max_over_time(data[1m])",
        ],
        false,
    );
    let assignment = assign_to_source(&plan, &parse(&capabilities())).unwrap();
    let reasons = &assignment.not_assigned;
    let mut chains = nodes_of(&plan, "SummaryTumblingWindowChain");
    chains.sort();
    assert_eq!(chains.len(), 5, "DDSketch, Sum, Count, Min, Max");
    let mut roots = assignment.dag.roots.clone();
    roots.sort();
    assert_eq!(roots, chains, "{reasons:?}");
    assert_eq!(
        assignment.backend_reads_raw,
        [("data".to_string(), false)].into()
    );
}

/// An exact accumulator is placed on the source only when its kind is
/// in `exact_accumulators`; without the field the source declares none.
#[test]
fn an_undeclared_exact_accumulator_stays_in_the_data_plane() {
    let plan = plan(&["sum_over_time(data[1m])"], false);
    let mut no_sum = capabilities();
    no_sum["exact_accumulators"] = json!(["Count", "Min", "Max"]);
    let mut none = capabilities();
    none.as_object_mut().unwrap().remove("exact_accumulators");
    for capabilities in [no_sum, none] {
        let assignment = assign_to_source(&plan, &parse(&capabilities)).unwrap();
        let reasons = &assignment.not_assigned;
        assert!(assignment.dag.roots.is_empty(), "{capabilities}");
        assert!(matches!(
            reason(reasons, chain(&plan)),
            Some(NotAssigned::NotInCapabilities(what)) if what.contains("Sum")
        ));
        assert_eq!(
            assignment.backend_reads_raw,
            [("data".to_string(), true)].into()
        );
    }
}

/// A sketch, a parameter range or a predicate op the source lacks
/// leaves the chain in the data plane, with the reason.
#[test]
fn what_the_capabilities_lack_stays_in_the_data_plane() {
    let quantile = plan(&["quantile_over_time(0.99, data[5m])"], false);
    let not_in = |capabilities: &Value, plan: &InstallablePlan, node| {
        let assignment = assign_to_source(plan, &parse(capabilities)).unwrap();
        let reasons = &assignment.not_assigned;
        assert!(assignment.dag.roots.is_empty());
        match reason(reasons, node) {
            Some(NotAssigned::NotInCapabilities(what)) => what.clone(),
            other => panic!("{other:?}"),
        }
    };
    let mut no_ddsketch = capabilities();
    no_ddsketch["executor"]["supported_summaries"]
        .as_array_mut()
        .unwrap()
        .remove(0);
    assert!(not_in(&no_ddsketch, &quantile, chain(&quantile)).contains("DDSketch"));

    let mut finer_alpha_only = capabilities();
    finer_alpha_only["executor"]["supported_summaries"][0]["parameters"]["alpha"] =
        json!({"gt": 0, "lt": 0.01});
    assert!(not_in(&finer_alpha_only, &quantile, chain(&quantile)).contains("alpha"));

    let regex = plan(
        &[r#"quantile_over_time(0.99, data{job=~"a.*"}[5m])"#],
        false,
    );
    let selected = plan(&[r#"quantile_over_time(0.99, data{job="a"}[5m])"#], false);
    let assignment = assign_to_source(&selected, &parse(&capabilities())).unwrap();
    assert_eq!(
        assignment.dag.roots,
        [chain(&selected)],
        "an equality matcher is in the capabilities"
    );
    let assignment = assign_to_source(&regex, &parse(&capabilities())).unwrap();
    let reasons = &assignment.not_assigned;
    assert!(assignment.dag.roots.is_empty());
    assert!(
        reasons.iter().any(
            |(_, r)| matches!(r, NotAssigned::NotInCapabilities(what) if what.contains("Regex"))
        ),
        "{reasons:?}"
    );
}

/// A chain reducing series to groups is local to a partition only when
/// each group is on one instance: never with series placement, and with
/// `{"labels": L}` when `L` is among its group keys. The plan's chain is
/// made a `Reduce` by its `job` label for the rule alone.
#[test]
fn a_reducing_chain_is_local_only_when_its_groups_are() {
    let mut plan = plan(&["quantile_over_time(0.99, data[5m])"], false);
    let chain = chain(&plan);
    let scan = nodes_of(&plan, "Scan")[0];
    let scan_columns: Vec<String> = plan
        .dag
        .nodes
        .iter()
        .find(|node| node.id == scan)
        .unwrap()
        .output_schema
        .fields
        .iter()
        .map(|field| field.name.clone())
        .collect();
    let node = plan
        .dag
        .nodes
        .iter_mut()
        .find(|node| node.id == chain)
        .unwrap();
    let mut payload = serde_json::to_value(&node.payload).unwrap();
    // Group by the scan's first column, named by the placement below.
    payload["ASAP"]["SummaryTumblingWindowChain"]["reduction"] = json!({"Reduce": [0]});
    node.payload = serde_json::from_value(payload).unwrap();
    let mut reducing = capabilities();
    reducing["operators"][2]["reductions"] = json!(["PerEntity", "Reduce"]);

    let reasons = assign_to_source(&plan, &parse(&reducing))
        .unwrap()
        .not_assigned;
    assert_eq!(
        reason(&reasons, chain),
        Some(&NotAssigned::NotLocalToPartition)
    );
    reducing["placement"] = json!({"partitioned_by": {"labels": [scan_columns[0]]}});
    let reasons = assign_to_source(&plan, &parse(&reducing))
        .unwrap()
        .not_assigned;
    assert!(
        !matches!(
            reason(&reasons, chain),
            Some(NotAssigned::NotLocalToPartition | NotAssigned::NotInCapabilities(_))
        ),
        "{:?}",
        reason(&reasons, chain)
    );
    reducing["placement"] = json!({"partitioned_by": {"labels": ["no_such_label"]}});
    let reasons = assign_to_source(&plan, &parse(&reducing))
        .unwrap()
        .not_assigned;
    assert_eq!(
        reason(&reasons, chain),
        Some(&NotAssigned::NotLocalToPartition)
    );
}

/// One more operator line moves the cut up: with `SummaryMergeWindows` in
/// the capabilities, a wider level merged from the chain at ingestion is a
/// source view too.
#[test]
fn an_operator_line_moves_the_cut_up() {
    let plan = plan(&["quantile_over_time(0.99, data[5m])"], true);
    let levels = nodes_of(&plan, "SummaryMergeWindows");
    assert!(!levels.is_empty(), "the plan has no wider level");
    let assignment = assign_to_source(&plan, &parse(&capabilities())).unwrap();
    let reasons = &assignment.not_assigned;
    assert_eq!(assignment.dag.roots, [chain(&plan)]);
    assert!(matches!(
        reason(reasons, levels[0]),
        Some(NotAssigned::NotInCapabilities(what)) if what.contains("SummaryMergeWindows")
    ));
    let mut merging = capabilities();
    merging["operators"]
        .as_array_mut()
        .unwrap()
        .push(json!({"kind": "SummaryMergeWindows"}));
    let assignment = assign_to_source(&plan, &parse(&merging)).unwrap();
    for level in &levels {
        assert!(
            assignment.dag.roots.contains(level),
            "{:?}",
            assignment.dag.roots
        );
    }
}

/// Capabilities of another version, with an unknown field, or with an
/// operator limit that does not apply to its kind or names no variant, are
/// refused.
#[test]
fn unknown_capabilities_are_refused() {
    let mut newer = capabilities();
    newer["capabilities_version"] = json!(4);
    assert!(SourceCapabilities::from_json(&newer.to_string()).is_err());
    let mut unknown = capabilities();
    unknown["operators"][0]["reductions_typo"] = json!([]);
    assert!(SourceCapabilities::from_json(&unknown.to_string()).is_err());
    for (operator, limits) in [
        (2, json!({"reductions": ["PerEnity"]})),
        (0, json!({"reductions": ["PerEntity"]})),
        (1, json!({"sources": ["TimeSeries"]})),
    ] {
        let mut wrong = capabilities();
        for (limit, value) in limits.as_object().unwrap() {
            wrong["operators"][operator][limit] = value.clone();
        }
        assert!(
            SourceCapabilities::from_json(&wrong.to_string()).is_err(),
            "{limits}"
        );
    }
    let mut twice = capabilities();
    twice["operators"]
        .as_array_mut()
        .unwrap()
        .push(json!({"kind": "Filter"}));
    assert!(SourceCapabilities::from_json(&twice.to_string()).is_err());
}

/// A view whose states depend on the order of their samples (a counter's,
/// for `rate`/`increase`) stays in the data plane whatever the source's
/// capabilities, so a late sample can still compute its window again from
/// raw samples: the plan of a `rate` gets no source view, and its
/// metric is still read raw.
#[test]
fn an_order_sensitive_view_stays_in_the_data_plane() {
    let workload = serde_json::from_value(json!({
        "query_workload": {"language": "promql", "repeating_queries": [{
            "query": "sum by (job) (rate(data_total[5m]))",
            "demand": {"fixed_interval_at": {"interval": 10000, "evaluation_phase": 0}},
            "requirements": {},
            "predictability": {"predictable": {"known_at": null}},
        }]},
        "data_workload": {"arrival": {"ingesting": {"rows_per_second": 100000.0}},
          "sources": {"data_total": {"series_count": 10000, "sample_interval": 100,
            "metric_type": "counter", "column_signs": {"value": "non_negative"}}}},
    }))
    .unwrap();
    let plan = plan_workload(&workload, &capabilities_without_raw_data(false));
    let counters: Vec<PhysicalASAPNodeId> = plan
        .dag
        .nodes
        .iter()
        .filter(|node| {
            serde_json::to_string(&node.output_schema)
                .unwrap()
                .contains("\"Counter\"")
                && node.is_view()
        })
        .map(|node| node.id)
        .collect();
    assert!(!counters.is_empty(), "the plan keeps a counter view");
    let assignment = assign_to_source(&plan, &parse(&capabilities())).unwrap();
    let reasons = &assignment.not_assigned;
    assert!(
        assignment.dag.roots.is_empty(),
        "{:?}",
        assignment.dag.roots
    );
    assert!(assignment.backend_reads_raw["data_total"]);
    for counter in counters {
        let reason = reasons
            .iter()
            .find(|(id, _)| *id == counter)
            .map(|(_, r)| r);
        assert_eq!(format!("{reason:?}"), "Some(OrderSensitive)", "{reasons:?}");
    }
}
