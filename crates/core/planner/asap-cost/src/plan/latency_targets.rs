//! The latency targets a selected plan is over, for its report: a query's
//! `max_latency_ms` against its predicted query execution, and a group
//! latency bound against Graham's bound of the group's schedule,
//! `CP + W / P_eff`. Read off the final plan's own cost, whatever selected
//! it. The schedule's parts, [`dependency_chains`] and
//! [`round_scenarios`], are those plan selection bounds.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};

use asap_types::ir::properties::ExecutionTiming;
use asap_types::plan::physical_asap_dag::{PhysicalASAPDAG, PhysicalASAPNodeId};
use asap_types::stages::Lifetime;
use asap_types::workload::{
    DataWorkload, GroupLatencyBound, QueryDependency, QueryRecurrence, QueryWorkloadEntry,
    RepeatedDemand,
};

use super::cost::{ingest_decode_cpu_core_seconds_per_second, request_fixed_cost, PlanCost};
use super::execution_demand::query_starts;
use crate::{CostInputs, CostModel};

/// The most scenarios [`round_scenarios`] lists; with more, every
/// alternative counts together (an over-estimate of the work).
const MOST_SCENARIOS: usize = 256;

/// A latency target's limit, ms, and the one definition of when a plan's
/// value is within it: the report's marks and every step of plan selection
/// use it.
#[derive(Debug, Clone, Copy, PartialEq, PartialOrd)]
pub struct LatencyLimit {
    pub ms: f64,
}

impl LatencyLimit {
    /// How far above the limit an accepted value may be, relative.
    pub const TOLERANCE: f64 = 2e-6;

    /// The most an accepted value may be, ms.
    pub fn most_accepted_ms(self) -> f64 {
        self.ms * (1.0 + Self::TOLERANCE)
    }

    /// Whether a value of `ms` is within the limit.
    pub fn accepts(self, ms: f64) -> bool {
        ms <= self.most_accepted_ms()
    }

    /// How far a value of `ms` is above the limit, relative to it (to 1e-6
    /// ms for a smaller limit); 0 when accepted.
    ///
    /// Example: 12 ms against 10 ms is 0.2; 10.00001 ms is accepted, so 0.
    pub fn excess(self, ms: f64) -> f64 {
        match self.accepts(ms) {
            true => 0.0,
            false => (ms - self.ms) / self.ms.max(1e-6),
        }
    }
}

/// A group's latency in one scenario, ms: its critical path, and its CPU
/// work over the cores that `background_cores` leave free ($CP + W / (P -
/// B)$). The path alone without a core count; `f64::MAX` when no core is
/// free: its queries never finish.
pub fn group_latency_ms(
    critical_path_ms: f64,
    work_ms: f64,
    cpu_cores: Option<f64>,
    background_cores: f64,
) -> f64 {
    match cpu_cores.map(|cores| cores - background_cores) {
        None => critical_path_ms,
        Some(free) if free > 0.0 => critical_path_ms + work_ms / free,
        Some(_) => f64::MAX,
    }
}

/// How far above its least latency a target that no plan meets may be, relative,
/// for a cheaper plan. It holds for each such target by itself, against its own
/// least, and never for a target that some plan meets.
///
/// Example: a target of 1,000 ms whose least is 2,500 ms gets the cheapest plan
/// within 2,525 ms, and is reported as exceeded against 1,000 ms.
pub const ALLOWED_ABOVE_LEAST_LATENCY: f64 = 1e-2;

/// What a latency target bounds. JSON: `{"query": 3}` or `{"group": 0}`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LatencyTarget {
    /// The query at this position in the workload's entries: its
    /// `max_latency_ms`.
    Query(usize),
    /// The bound at this position in `QueryWorkload::group_latency_bounds`.
    Group(usize),
}

/// A latency target the selected plan is predicted to exceed: no plan
/// meets it, or none meets it together with the others.
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExceededLatencyTarget {
    /// Which target; its name is the caller's (the CLI's `query 3`, a SIL
    /// intent's `q3` or `GROUP (q1, q2)`).
    pub target: LatencyTarget,
    /// The target, ms.
    pub max_latency_ms: f64,
    /// What the plan is predicted to take, ms: a query's query execution,
    /// a group's Graham bound.
    pub predicted_latency_ms: f64,
}

/// The maximal chains of `dependencies` among `members` (query positions):
/// each from a member no other member precedes to one no other member
/// follows; a member alone when it has no dependency among them.
pub fn dependency_chains(members: &[usize], dependencies: &[QueryDependency]) -> Vec<Vec<usize>> {
    let within: Vec<&QueryDependency> = dependencies
        .iter()
        .filter(|d| members.contains(&d.upstream) && members.contains(&d.dependent))
        .collect();
    let mut open: Vec<Vec<usize>> = members
        .iter()
        .filter(|&&member| within.iter().all(|d| d.dependent != member))
        .map(|&start| vec![start])
        .collect();
    let mut chains = Vec::new();
    while let Some(chain) = open.pop() {
        let last = chain[chain.len() - 1];
        let mut ends = true;
        for next in within.iter().filter(|d| d.upstream == last) {
            ends = false;
            let mut longer = chain.clone();
            longer.push(next.dependent);
            open.push(longer);
        }
        if ends {
            chains.push(chain);
        }
    }
    chains
}

/// The scenarios of `members` (query positions) in one round: every member
/// that is no alternative, with one alternative of each exclusive choice
/// among them (at most one is requested per round); every member together
/// beyond 256 scenarios.
pub fn round_scenarios(members: &[usize], entries: &[QueryWorkloadEntry]) -> Vec<Vec<usize>> {
    let mut fixed = Vec::new();
    let mut choices: BTreeMap<&str, Vec<usize>> = BTreeMap::new();
    for &member in members {
        match entries.get(member).map(|entry| &entry.recurrence) {
            Some(QueryRecurrence::Repeated(RepeatedDemand::FixedIntervalAt {
                exclusive_choice: Some(choice),
                ..
            })) => choices.entry(choice).or_default().push(member),
            _ => fixed.push(member),
        }
    }
    let count = choices.values().try_fold(1usize, |count, alternatives| {
        count.checked_mul(alternatives.len())
    });
    if count.is_none_or(|count| count > MOST_SCENARIOS) {
        return vec![members.to_vec()];
    }
    let mut scenarios = vec![fixed];
    for alternatives in choices.values() {
        scenarios = scenarios
            .into_iter()
            .flat_map(|scenario| {
                alternatives.iter().map(move |&alternative| {
                    let mut with = scenario.clone();
                    with.push(alternative);
                    with
                })
            })
            .collect();
    }
    scenarios
}

/// The latency targets of `entries` and `group_latency_bounds` that `dag`,
/// costed as `cost`, is predicted to exceed: the queries' in order, then
/// the groups'. Empty under any cost model but cost model 1 (cost model 3
/// refuses such a plan).
pub fn exceeded_latency_targets(
    dag: &PhysicalASAPDAG,
    cost: &PlanCost,
    entries: &[QueryWorkloadEntry],
    group_latency_bounds: &[GroupLatencyBound],
    query_dependencies: &[QueryDependency],
    data: &DataWorkload,
    cost_inputs: &CostInputs,
) -> Vec<ExceededLatencyTarget> {
    if !matches!(cost_inputs.cost_model, CostModel::UsageOverTime(_)) {
        return Vec::new();
    }
    let latency = &cost.usage.latency_per_query;
    let query_ms = |query: usize| latency.get(query).map_or(0.0, |l| l.query_execution_ms);
    let over = |predicted_ms: f64, ms: f64| !LatencyLimit { ms }.accepts(predicted_ms);
    let mut exceeded = Vec::new();
    for (query, entry) in entries.iter().enumerate() {
        let Some(target) = entry.requirements.max_latency_ms else {
            continue;
        };
        if over(query_ms(query), target) {
            exceeded.push(ExceededLatencyTarget {
                target: LatencyTarget::Query(query),
                max_latency_ms: target,
                predicted_latency_ms: query_ms(query),
            });
        }
    }
    let groups = group_latencies(
        dag,
        cost,
        entries,
        group_latency_bounds,
        query_dependencies,
        data,
        cost_inputs,
    );
    for (group, (bound, predicted)) in group_latency_bounds.iter().zip(groups).enumerate() {
        if over(predicted, bound.max_latency_ms) {
            exceeded.push(ExceededLatencyTarget {
                target: LatencyTarget::Group(group),
                max_latency_ms: bound.max_latency_ms,
                predicted_latency_ms: predicted,
            });
        }
    }
    exceeded
}

/// Each group's predicted latency, ms, in the order of
/// `group_latency_bounds`: Graham's bound ([`group_latency_ms`]) of its worst
/// round scenario ([`round_scenarios`]), its critical path along
/// `query_dependencies` ([`dependency_chains`]) and its query-time work over
/// the cores ingestion-time work leaves free. What the report marks and Stage
/// 3's latency rows count.
pub fn group_latencies(
    dag: &PhysicalASAPDAG,
    cost: &PlanCost,
    entries: &[QueryWorkloadEntry],
    group_latency_bounds: &[GroupLatencyBound],
    query_dependencies: &[QueryDependency],
    data: &DataWorkload,
    cost_inputs: &CostInputs,
) -> Vec<f64> {
    if group_latency_bounds.is_empty() {
        return Vec::new();
    }
    let latency = &cost.usage.latency_per_query;
    let query_ms = |query: usize| latency.get(query).map_or(0.0, |l| l.query_execution_ms);
    let timing: HashMap<PhysicalASAPNodeId, ExecutionTiming> = dag
        .nodes
        .iter()
        .map(|node| (node.id, node.output_state.timing))
        .collect();
    let across_evaluations: HashSet<PhysicalASAPNodeId> = dag
        .nodes
        .iter()
        .filter(|node| matches!(node.lifetime, Lifetime::AcrossEvaluations(_)))
        .map(|node| node.id)
        .collect();
    let mut inputs: HashMap<PhysicalASAPNodeId, Vec<PhysicalASAPNodeId>> = HashMap::new();
    for edge in &dag.edges {
        inputs.entry(edge.consumer).or_default().push(edge.producer);
    }
    // Per query, the query-time nodes it reaches.
    let reached: Vec<BTreeSet<PhysicalASAPNodeId>> = query_starts(dag)
        .into_iter()
        .map(|mut stack| {
            let mut seen = BTreeSet::new();
            while let Some(node) = stack.pop() {
                if timing[&node] == ExecutionTiming::QueryTime && seen.insert(node) {
                    stack.extend(inputs.get(&node).into_iter().flatten().copied());
                }
            }
            seen
        })
        .collect();
    // The work of `queries` in core-ms, every step's, a node several of
    // them reach once.
    let work_ms = |queries: &[usize]| -> f64 {
        let mut runs: BTreeMap<PhysicalASAPNodeId, f64> = BTreeMap::new();
        let mut requests = 0.0;
        for &query in queries {
            let fixed = request_fixed_cost(entries.get(query), cost_inputs);
            requests += fixed.cpu_ms;
            for &node in reached.get(query).into_iter().flatten() {
                let times = match across_evaluations.contains(&node) {
                    true => 1.0,
                    false => fixed.steps,
                };
                let most = runs.entry(node).or_insert(0.0);
                *most = most.max(times);
            }
        }
        let nodes: f64 = runs
            .iter()
            .map(|(node, times)| cost.per_node[node].phase_times.query_ms_per_step * times)
            .sum();
        nodes + requests
    };
    let background: f64 = cost
        .per_node
        .values()
        .filter(|node| node.timing == ExecutionTiming::IngestionTime)
        .map(|node| node.cpu_core_seconds_per_second)
        .sum::<f64>()
        + ingest_decode_cpu_core_seconds_per_second(data, cost_inputs);
    let cores = cost_inputs.data_plane_execution.cpu_cores.map(f64::from);
    group_latency_bounds
        .iter()
        .map(|bound| {
            let members: Vec<usize> = bound
                .query_indices
                .iter()
                .copied()
                .filter(|&query| query < entries.len())
                .collect();
            round_scenarios(&members, entries)
                .iter()
                .map(|scenario| {
                    let critical_path = dependency_chains(scenario, query_dependencies)
                        .iter()
                        .map(|chain| chain.iter().map(|&query| query_ms(query)).sum())
                        .fold(0.0, f64::max);
                    group_latency_ms(critical_path, work_ms(scenario), cores, background)
                })
                .fold(0.0, f64::max)
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sorted(mut sets: Vec<Vec<usize>>) -> Vec<Vec<usize>> {
        sets.sort();
        sets
    }

    /// A binder q0 with dependents q1 and q2, q2 binding q3: the maximal
    /// chains are q0 q1 and q0 q2 q3; a member with no dependency among the
    /// members is a chain alone, and one on a non-member is not followed.
    #[test]
    fn chains_follow_the_dependencies_among_the_members() {
        let dependencies = [(0, 1), (0, 2), (2, 3)].map(|(upstream, dependent)| QueryDependency {
            upstream,
            dependent,
        });
        assert_eq!(
            sorted(dependency_chains(&[0, 1, 2, 3, 4], &dependencies)),
            vec![vec![0, 1], vec![0, 2, 3], vec![4]]
        );
        assert_eq!(
            sorted(dependency_chains(&[1, 2, 3], &dependencies)),
            vec![vec![1], vec![2, 3]]
        );
    }

    /// One alternative of each choice per scenario, beside every query that
    /// is no alternative: choices of 2 and 3 alternatives give 6 scenarios.
    #[test]
    fn scenarios_take_one_alternative_per_choice() {
        let entry = |choice: Option<&str>| QueryWorkloadEntry {
            query: asap_types::workload::Query("q".into()),
            requirements: Default::default(),
            predictability: asap_types::workload::Predictability::Predictable { known_at: None },
            range_evaluation: None,
            recurrence: QueryRecurrence::Repeated(RepeatedDemand::FixedIntervalAt {
                interval: asap_types::workload::RepetitionInterval(10_000),
                evaluation_phase: asap_types::workload::TimestampMs(0),
                requested_fraction: None,
                exclusive_choice: choice.map(str::to_string),
                alternative_index: None,
            }),
        };
        let entries = [None, Some("a"), Some("a"), Some("b"), Some("b"), Some("b")].map(entry);
        let all = round_scenarios(&[0, 1, 2, 3, 4, 5], &entries);
        assert_eq!(all.len(), 6);
        assert!(all.iter().all(|s| s.len() == 3 && s.contains(&0)));
        assert_eq!(
            sorted(round_scenarios(&[0, 1, 2], &entries)),
            vec![vec![0, 1], vec![0, 2]]
        );
    }
}
