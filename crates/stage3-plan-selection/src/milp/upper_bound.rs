//! An upper bound on the selection MILP's optimum, and the executions it
//! rules out: the cost of one feasible plan found greedily, and every
//! execution that alone costs more than it. Leaving those out before the
//! objective is scaled keeps a candidate costing millions per second from
//! shrinking the differences between plans costing thousandths under the
//! solver's tolerances.
//!
//! Example (`max by (job)(count_over_time(m[1m]))`): the cheapest plan
//! costs 0.0078/s and an unused ingestion-time chain 2.55e6/s. Scaled so
//! the largest coefficient was 1,000 (the scale then), a 0.001/s difference
//! between two plans became 4e-7, and the solver returned a plan 12.6%
//! dearer. The greedy plan bounds the optimum by about 0.0088/s, so the
//! chain is left out and the largest coefficient left is about 0.006/s.

use std::collections::{BTreeMap, HashMap};

use super::accuracy::AccuracyRules;
use super::model::{has_one_reader, selection_cost_per_second, SelectionInputs};
use super::COST_RELATIVE_TOLERANCE;
use crate::selectable::{QueryId, ReadBack};

/// How many times the greedy plan is rebuilt without an execution that
/// made it infeasible before giving up on a bound.
const REPAIRS: usize = 32;

/// Per input of an execution, the edge its cheapest tree reads it over, as
/// (edge position, producer execution).
type TreeInputs = Vec<Option<(usize, usize)>>;

/// Per execution, by position in `SelectableExecutions::executions`,
/// whether it costs more than a feasible plan
/// ([`feasible_plan_cost_per_second`]): its own cost, plus the least
/// retention $\pi_v h_v$ (R) makes it pay, plus the most its input edges
/// can take off ($\min(0, c_{\kappa,u,v,i})$ per input) is over the
/// bound. Such an execution is in no optimal plan, as long as every
/// other selected execution costs at least 0 with its selected inputs.
/// None is ruled out when no feasible plan is found, the accuracy
/// constraint (K) (`rules`) included. Also returns the bound: the feasible
/// plan's cost per second, `None` without one.
pub(crate) fn dearer_than_a_feasible_plan(
    inputs: &SelectionInputs<'_>,
    rules: Option<&AccuracyRules>,
) -> (Option<f64>, Vec<bool>) {
    let bound = feasible_plan_cost_per_second(inputs, rules);
    let dearer = match bound {
        Some(bound) => dearer_than(inputs, bound),
        None => vec![false; inputs.selectable.executions().len()],
    };
    (bound, dearer)
}

/// Per execution, whether it alone costs more than `bound`, the cost per
/// second of some plan the MILP allows
/// ([`dearer_than_a_feasible_plan`]).
pub(crate) fn dearer_than(inputs: &SelectionInputs<'_>, bound: f64) -> Vec<bool> {
    let selectable = inputs.selectable;
    let count = selectable.executions().len();
    let costs = inputs.costs;
    let executions = selectable.executions();
    // The least retention (R) makes each execution pay; a query-time
    // scan's retention is its source's $r_s$, left out.
    let least_retention_cost = |index: usize| {
        let v = executions[index].candidate;
        match costs.least_retention_ms_per_execution[index] {
            Some(need_ms) if !costs.raw_data_source.contains_key(&v) => {
                costs.retention_cost_per_second(v, need_ms)
            }
            _ => 0.0,
        }
    };
    // Under a bound on the kept query-time results, what an execution
    // keeps may be dropped (`super::kept_results`): its own cost less them
    // is what it surely pays.
    let bounded_kept_results_cost = |index: usize| {
        let bounded = inputs
            .kept_query_time_results
            .is_some_and(|results| results.max_bytes.is_some());
        match (bounded, costs.per_kept_byte) {
            (true, Some(per_byte)) => {
                per_byte
                    * costs
                        .kept_result_bytes_per_execution
                        .get(index)
                        .copied()
                        .unwrap_or(0.0)
            }
            _ => 0.0,
        }
    };
    // Looser than `COST_RELATIVE_TOLERANCE` on purpose: the bound and each
    // execution's least cost are sums over many executions, and leaving
    // out an execution the optimum needs cannot be undone, so an execution
    // is left out only when it is clearly dearer (by 1e-9 of the bound;
    // 1e-21/s when the bound is 0).
    let tolerance = 1e-9 * bound.abs().max(1e-12);
    (0..count)
        .map(|index| {
            let Ok(own) = &costs.per_execution[index] else {
                return false;
            };
            let least = own - bounded_kept_results_cost(index)
                + least_retention_cost(index)
                + (0..selectable.input_count(index))
                    .map(|i| {
                        selectable
                            .edges_into(index, i)
                            .iter()
                            .filter_map(|&position| costs.per_edge[position])
                            .fold(0.0, f64::min)
                    })
                    .sum::<f64>();
            least > bound + tolerance
        })
        .collect()
}

/// The cost per second (less the request overhead every plan pays) of a
/// feasible plan ([`selection_cost_per_second`]): each query output reads
/// the cheapest tree of executions below it, each execution's input from
/// the producer whose tree is cheapest ($\rho_\kappa c_{\kappa,v} + \sum_i
/// \min_u (\rho_\kappa c_{\kappa,u,v,i} + \text{tree}_u)$), over the
/// executions its query may read (constraint (X)). The query outputs are
/// added in order, a later tree reusing the executions an earlier one
/// added. When that gives an execution with one reader per context a
/// second consumer, closes a cycle, or reuses a tree with an execution
/// the query must not read, the plan is rebuilt with that execution left
/// out of the query's trees. A shared scan its trees read at several lengths
/// is read at the longest. `None` when no feasible plan is found that
/// way, or when the plan found misses an accuracy target under (K)
/// (`rules`, [`AccuracyRules::selection_meets_targets`]): the cheapest
/// readouts of a ratio may each meet their level and compose above the
/// target, and a bound from such a plan could leave out the readouts the
/// optimum needs.
fn feasible_plan_cost_per_second(
    inputs: &SelectionInputs<'_>,
    rules: Option<&AccuracyRules>,
) -> Option<f64> {
    let selectable = inputs.selectable;
    let executions = selectable.executions();
    let count = executions.len();
    let one_reader: Vec<bool> = (0..count)
        .map(|index| has_one_reader(inputs, index))
        .collect();
    let forbidden = |query: QueryId, e: usize| {
        inputs.physical.logical_candidates.query_must_not_read(
            query.0,
            inputs.physical.physical_candidates[executions[e].candidate.0].logical_candidate_id,
        )
    };
    // Per query, the executions its trees leave out: those it must not
    // read, and those a repair left out for it.
    let mut excluded: BTreeMap<QueryId, Vec<bool>> = BTreeMap::new();
    for (query, _) in selectable.answering() {
        excluded
            .entry(*query)
            .or_insert_with(|| (0..count).map(|e| forbidden(*query, e)).collect());
    }
    // The cheapest trees, per set of executions left out.
    let mut trees: HashMap<Vec<bool>, (Vec<f64>, Vec<TreeInputs>)> = HashMap::new();
    'repair: for _ in 0..REPAIRS {
        let mut plan = GreedyPlan::new(count);
        let mut answering: Vec<(QueryId, usize)> = Vec::new();
        for (query, outputs) in selectable.answering() {
            let left_out = &excluded[query];
            let (tree_cost, chosen) = trees
                .entry(left_out.clone())
                .or_insert_with(|| cheapest_trees(inputs, left_out));
            let best = outputs
                .iter()
                .copied()
                .filter(|&index| tree_cost[index].is_finite())
                .min_by(|&a, &b| tree_cost[a].total_cmp(&tree_cost[b]))?;
            answering.push((*query, best));
            let before = plan.executions.len();
            if let Err(repair) = plan.add_tree(best, chosen, &one_reader, |e| forbidden(*query, e))
            {
                excluded.get_mut(query).expect("a query")[repair] = true;
                continue 'repair;
            }
            if let Some(repair) = plan.second_variant(inputs, before) {
                excluded.get_mut(query).expect("a query")[repair] = true;
                continue 'repair;
            }
        }
        plan.meet_read_back_constraints(inputs, &mut answering)?;
        if rules.is_some_and(|rules| {
            rules
                .selection_meets_targets(inputs, &plan.edges, &answering)
                .is_err()
        }) {
            return None;
        }
        let (cost, _) =
            selection_cost_per_second(inputs, &plan.executions, &plan.edges, &answering);
        return cost.is_finite().then_some(cost);
    }
    None
}

/// Per execution not `excluded`, the cost of its cheapest tree and, per
/// input, the edge it reads it over: relaxed until no tree gets cheaper
/// (at most once per execution), so a tree over a cycle of executions is
/// never cheaper than one without it when costs are not negative.
fn cheapest_trees(inputs: &SelectionInputs<'_>, excluded: &[bool]) -> (Vec<f64>, Vec<TreeInputs>) {
    let selectable = inputs.selectable;
    let count = excluded.len();
    let mut tree_cost = vec![f64::INFINITY; count];
    let mut chosen: Vec<TreeInputs> = (0..count)
        .map(|v| vec![None; selectable.input_count(v)])
        .collect();
    for _ in 0..count.max(1) {
        let mut changed = false;
        for v in 0..count {
            let Ok(own) = &inputs.costs.per_execution[v] else {
                continue;
            };
            if excluded[v] {
                continue;
            }
            let mut cost = *own;
            let mut reads = Vec::with_capacity(selectable.input_count(v));
            for i in 0..selectable.input_count(v) {
                let cheapest = selectable
                    .edges_into(v, i)
                    .iter()
                    .filter_map(|&position| {
                        let c = inputs.costs.per_edge[position]?;
                        let u = selectable.edges()[position].producer;
                        (!excluded[u] && tree_cost[u].is_finite())
                            .then(|| (position, u, c + tree_cost[u]))
                    })
                    .min_by(|a, b| a.2.total_cmp(&b.2));
                match cheapest {
                    Some((position, u, through)) => {
                        cost += through;
                        reads.push(Some((position, u)));
                    }
                    None => {
                        cost = f64::INFINITY;
                        break;
                    }
                }
            }
            // Cheaper by more than rounding (the smallest positive
            // magnitude when the cost is 0).
            if cost < tree_cost[v] - COST_RELATIVE_TOLERANCE * cost.abs().max(1e-300) {
                tree_cost[v] = cost;
                chosen[v] = reads;
                changed = true;
            }
        }
        if !changed {
            break;
        }
    }
    (tree_cost, chosen)
}

/// A plan of the trees below some query outputs.
struct GreedyPlan {
    /// Its executions, each once, producers first.
    executions: Vec<usize>,
    /// Its edges, by position in `SelectableExecutions::edges`.
    edges: Vec<usize>,
    /// Per execution, its producers in the plan; `None` when not in it yet.
    producers: Vec<Option<Vec<usize>>>,
}

impl GreedyPlan {
    /// Of the executions added after the first `before`, one of which another
    /// variant by read length is in the plan, where (L) allows one and the
    /// readers cannot move to the longest ([`Self::meet_read_back_constraints`]):
    /// it forwards what it reads, or a reader forwards exactly what it reads.
    fn second_variant(&self, inputs: &SelectionInputs<'_>, before: usize) -> Option<usize> {
        let selectable = inputs.selectable;
        let forwards = |position: &usize| {
            selectable.forwards_what_it_reads(selectable.edges()[*position].consumer)
        };
        let mut variants = selectable.variants_by_read_back().iter();
        variants.find_map(|variants| {
            let is_variant = |index: &&usize| variants.contains(index);
            let reads = |position: &&usize| {
                let producer = selectable.edges()[**position].producer;
                variants.contains(&producer)
            };
            let readers_stay = selectable.forwards_what_it_reads(variants[0])
                || self.edges.iter().filter(reads).any(forwards);
            if !readers_stay || self.executions.iter().filter(is_variant).count() < 2 {
                return None;
            }
            let added = self.executions[before..].iter();
            added.rev().find(is_variant).copied()
        })
    }

    /// Has the readers of each shared scan (and the query outputs
    /// `answering`) read it at the longest length any of them needs, as (L)
    /// requires; `None` when that is not costed. Any other variant in the plan
    /// may go further back than its readers need, which only costs more: the
    /// bound stays one.
    fn meet_read_back_constraints(
        &mut self,
        inputs: &SelectionInputs<'_>,
        answering: &mut [(QueryId, usize)],
    ) -> Option<()> {
        let selectable = inputs.selectable;
        for lengths in selectable.variants_by_read_back() {
            let is_scan = selectable.input_count(lengths[0]) == 0;
            if !is_scan || !lengths.iter().any(|index| self.executions.contains(index)) {
                continue;
            }
            let reads =
                |position: &usize| lengths.contains(&selectable.edges()[*position].producer);
            let needs = self.edges.iter().filter(|&position| reads(position));
            let longest_need = needs
                .filter_map(|&position| selectable.read_need(position))
                .max()
                .unwrap_or(ReadBack::LastMs(0));
            let scan = *lengths
                .iter()
                .find(|&&index| selectable.executions()[index].read_back == Some(longest_need))?;
            inputs.costs.per_execution[scan].as_ref().ok()?;
            for position in self.edges.iter_mut().filter(|position| reads(position)) {
                let edge = selectable.edges()[*position];
                *position = *selectable.edges_out_of(scan).iter().find(|&&other| {
                    let other = selectable.edges()[other];
                    (other.consumer, other.edge) == (edge.consumer, edge.edge)
                })?;
                inputs.costs.per_edge[*position]?;
            }
            for (_, execution) in answering.iter_mut() {
                if lengths.contains(execution) {
                    *execution = scan;
                }
            }
            self.executions.retain(|index| !lengths.contains(index));
            self.executions.push(scan);
        }
        Some(())
    }

    /// The empty plan over `count` executions.
    fn new(count: usize) -> Self {
        Self {
            executions: Vec::new(),
            edges: Vec::new(),
            producers: vec![None; count],
        }
    }

    /// Adds the tree `chosen` below `output` (each execution's inputs, by
    /// execution), reusing the executions already in the plan with their
    /// trees; Err with an execution to leave out of the query's trees: one
    /// with `one_reader` per context read a second time, one closing a
    /// cycle, or one already in the plan whose tree reads an execution
    /// `forbidden` to the query.
    fn add_tree(
        &mut self,
        output: usize,
        chosen: &[TreeInputs],
        one_reader: &[bool],
        forbidden: impl Fn(usize) -> bool,
    ) -> Result<(), usize> {
        if self.producers[output].is_some() {
            return self.reuse(output, one_reader, &forbidden);
        }
        // Executions on the walk, not yet in the plan.
        let mut on_walk = vec![false; self.producers.len()];
        on_walk[output] = true;
        let mut stack = vec![(output, 0usize)];
        let mut walked: Vec<Vec<usize>> = vec![Vec::new(); self.producers.len()];
        while let Some((v, i)) = stack.pop() {
            if i == chosen[v].len() {
                on_walk[v] = false;
                self.producers[v] = Some(std::mem::take(&mut walked[v]));
                self.executions.push(v);
                continue;
            }
            stack.push((v, i + 1));
            let (position, u) = chosen[v][i].expect("a finite tree reads every input");
            self.edges.push(position);
            walked[v].push(u);
            if on_walk[u] {
                return Err(u);
            }
            match self.producers[u] {
                Some(_) => self.reuse(u, one_reader, &forbidden)?,
                None => {
                    on_walk[u] = true;
                    stack.push((u, 0));
                }
            }
        }
        Ok(())
    }

    /// Reads `execution`, already in the plan, a second time: Err with it
    /// when it has `one_reader` per context or its tree reads an execution
    /// `forbidden` to the reader's query.
    fn reuse(
        &self,
        execution: usize,
        one_reader: &[bool],
        forbidden: &impl Fn(usize) -> bool,
    ) -> Result<(), usize> {
        if one_reader[execution] {
            return Err(execution);
        }
        let mut pending = vec![execution];
        let mut seen = vec![false; self.producers.len()];
        while let Some(e) = pending.pop() {
            if std::mem::replace(&mut seen[e], true) {
                continue;
            }
            if forbidden(e) {
                return Err(execution);
            }
            pending.extend(self.producers[e].iter().flatten());
        }
        Ok(())
    }
}
