//! The data plane's cache of query-time results in the selection MILP
//! (`docs/design/planner/proposals/cost-terms-from-calibration.md`, section
//! 2), charged as `plan_cost` charges them.
//!
//! - **Kept query-time results.** Each execution's are in its own cost
//!   (`ExecutionCosts::kept_result_bytes_per_execution`). Under a bound
//!   $B$ the cache holds $\min(S, B)$ of their sum $S = \sum k_e x_e$; the
//!   selection charges $t \ge S - M b$, $t \ge B b$ ($b$ binary, $M$ the
//!   largest $S$ less $B$) in place of $S$: $t = \min(S, B)$ at the
//!   optimum, as its quantity per byte is positive.
//! - **Answers.** The answer cache fills up to its bound under every plan,
//!   so it is no term of the selection: `select_plan` adds its cost
//!   (`answer_cache_cost_per_second`) to the optimum, and the cluster's
//!   memory counts its bytes (`quantity_expression`).

use good_lp::{constraint, variable, Constraint, Expression, ProblemVariables, Variable};

use asap_cost::plan::kept_results::held_by_bounded_cache;

use super::model::SelectionInputs;
use crate::cost::ExecutionCosts;

/// The result cache's terms of `costs`' quantity (module doc) over the
/// executions' variables `x`, with the terms' own variables added to
/// `problem` and their rows to `rows`: each (quantity per unit, variable),
/// unscaled. `kept` by execution position: an execution left out keeps
/// nothing.
pub(crate) fn kept_result_terms(
    inputs: &SelectionInputs<'_>,
    costs: &ExecutionCosts,
    x: &[Variable],
    kept: &[bool],
    problem: &mut ProblemVariables,
    rows: &mut Vec<Constraint>,
) -> Vec<(f64, Variable)> {
    let Some(per_byte) = costs.per_kept_byte else {
        return Vec::new();
    };
    let mut terms = Vec::new();
    // Kept query-time results under a bound: min(S, B) in place of S.
    if let Some(max_bytes) = inputs
        .kept_query_time_results
        .and_then(|results| results.max_bytes)
    {
        let mut sum = Expression::default();
        let mut largest = 0.0;
        for (index, &bytes) in costs.kept_result_bytes_per_execution.iter().enumerate() {
            if bytes > 0.0 && kept[index] {
                sum += bytes * x[index];
                largest += bytes;
                terms.push((-per_byte * bytes, x[index]));
            }
        }
        if largest > 0.0 {
            terms.push((
                per_byte,
                bounded_pool(sum, largest, max_bytes as f64, problem, rows),
            ));
        }
    }
    terms
}

/// $t = \min(\text{pool}, \text{bound})$ at the optimum for a positive
/// quantity on $t$: $t \ge \text{pool} - M b$, $t \ge \text{bound}\, b$,
/// $b$ binary, $M$ = `largest` − `bound` (`largest` the largest the pool can
/// be): with $b = 1$, $t \ge$ the bound and the first row is no tighter.
fn bounded_pool(
    pool: Expression,
    largest: f64,
    bound: f64,
    problem: &mut ProblemVariables,
    rows: &mut Vec<Constraint>,
) -> Variable {
    let held = problem.add(variable().min(0));
    let over = problem.add(variable().binary());
    rows.push(constraint!(held >= pool - (largest - bound) * over));
    rows.push(constraint!(held >= bound * over));
    held
}

/// The result cache's quantity for a selection (`selected` executions), as
/// `plan_cost` charges it: the kept results' correction to their bound,
/// $\min(S, B) - S$.
pub(crate) fn kept_results_quantity(
    inputs: &SelectionInputs<'_>,
    costs: &ExecutionCosts,
    selected: &[usize],
) -> f64 {
    let Some(per_byte) = costs.per_kept_byte else {
        return 0.0;
    };
    let mut quantity = 0.0;
    if let Some(results) = inputs.kept_query_time_results {
        let sum: f64 = selected
            .iter()
            .filter_map(|&index| costs.kept_result_bytes_per_execution.get(index))
            .sum();
        quantity += per_byte * (held_by_bounded_cache(sum, results.max_bytes) - sum);
    }
    quantity
}
