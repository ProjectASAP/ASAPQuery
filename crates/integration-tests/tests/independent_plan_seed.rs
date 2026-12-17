//! The joint search never returns a plan costlier than planning each query
//! on its own: each query's own plan, combined, is evaluated first.
use crate::planning_common::{self, fuzz_workload, with_queries};
use asap_devtools::planner_fuzz::FuzzWorkload;
use asap_types::workload::RepeatedDemand;

const P90: &str = "percentile_cont(0.9) WITHIN GROUP (ORDER BY value)";
const W5: &str = "ts > now() - INTERVAL '5' MINUTE";

/// `queries` in the percentile workload over `metrics`, every 10 s.
fn sql(queries: &[String]) -> FuzzWorkload {
    with_queries(
        fuzz_workload("percentile_filtered_and_by_city", true),
        queries,
    )
}

/// The selected plan's cost per second for `queries`.
fn cost(queries: &[String]) -> f64 {
    planning_common::cost(&sql(queries))
}

/// Asserts the joint plan of `queries` costs no more than their separate
/// plans, and returns (joint, separate sum).
fn assert_no_costlier_than_separate(queries: &[String]) -> (f64, f64) {
    let separate: f64 = queries
        .iter()
        .map(|query| cost(std::slice::from_ref(query)))
        .sum();
    let together = cost(queries);
    println!("together {together}, separate sum {separate}");
    assert!(
        together <= separate * 1.001,
        "joint {together} above separate plans {separate}"
    );
    (together, separate)
}

/// Two per-city p90 queries: each alone maintains an ingestion-time KLL tumbling window
/// chain; together the search used to stop at a query-time plan about twice
/// as costly.
#[test]
fn per_city_percentiles_cost_no_more_than_separate_plans() {
    assert_no_costlier_than_separate(&[
        format!("SELECT {P90} FROM metrics WHERE city = 'NYC' AND {W5}"),
        format!("SELECT {P90} FROM metrics WHERE city = 'SF' AND {W5}"),
    ]);
}

/// A percentile and a maximum over one window share its scan, so neither
/// query has a plan of candidates the other cannot reach. Each alone keeps
/// ingestion-time state; together the search used to stop at a query-time
/// plan almost three times as costly.
#[test]
fn percentile_and_max_over_one_scan_cost_no_more_than_separate_plans() {
    assert_no_costlier_than_separate(&[
        format!("SELECT {P90} FROM metrics WHERE {W5}"),
        format!("SELECT MAX(value) FROM metrics WHERE {W5}"),
    ]);
}

/// The same with a grouped count over the shared scan.
#[test]
fn percentile_and_grouped_count_over_one_scan_cost_no_more_than_separate_plans() {
    assert_no_costlier_than_separate(&[
        format!("SELECT {P90} FROM metrics WHERE {W5}"),
        format!("SELECT city, COUNT(*) FROM metrics WHERE {W5} GROUP BY city"),
    ]);
}

/// Two queries on one 10 s grid reading the rows of one table: the last
/// hour asked in a tenth of the rounds, the last minute in every round.
/// Each alone streams its own scan, not materialized, at its own rate.
/// Together each may still stream its own: the search used to give one
/// query that scan, rated by both queries' rounds, and force the other onto
/// the same scan held for the evaluation.
#[test]
fn two_ranges_at_two_rates_over_one_table_cost_no_more_than_separate_plans() {
    let mut workload = sql(&[
        "SELECT value FROM metrics WHERE ts > now() - INTERVAL '1' HOUR".to_string(),
        "SELECT value FROM metrics WHERE ts > now() - INTERVAL '1' MINUTE".to_string(),
    ]);
    let RepeatedDemand::FixedIntervalAt {
        requested_fraction, ..
    } = &mut workload.queries[0].entry.demand
    else {
        panic!("the fixture's queries repeat at a fixed interval");
    };
    *requested_fraction = Some(0.1);
    let separate: f64 = (0..2)
        .map(|query| {
            let mut alone = workload.clone();
            alone.queries = vec![workload.queries[query].clone()];
            planning_common::cost(&alone)
        })
        .sum();
    let together = planning_common::cost(&workload);
    assert!(
        together <= separate * 1.001,
        "joint {together} above separate plans {separate}"
    );
}
