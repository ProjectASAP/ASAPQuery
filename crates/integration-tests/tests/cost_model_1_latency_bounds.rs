//! Latency bounds under cost model 1 (`UsageOverTime`): the plan respects
//! each query's `max_latency_ms`, each group's `GROUP LATENCY` bound and
//! each round's interval, by the deterministic schedule of a round whose
//! queries are all issued at its tick:
//!
//! - per query: its predicted query-time latency `l_q` (the report's
//!   `query_execution_ms`, the freshness wait excluded) is within
//!   `max_latency_ms`;
//! - per group (Graham's bound): `CP_G + W_G / P_eff <= L_G`, `W_G` the
//!   group's query-time work (a node shared by its queries once), `CP_G`
//!   the longest dependency chain of `l_q` (a dependent after its
//!   binder), `P_eff` the deployment's cores less the plan's ingest and
//!   precompute cores;
//! - per round: `W_round / P_eff <= interval`.
//!
//! Expected plans come from a brute-force oracle, not the selection MILP:
//! every plan the planner may return (`every_plan`) is costed by `plan_cost`,
//! and the oracle keeps the cheapest within every bound. A target no plan
//! meets is best effort: it is relaxed to its least achievable latency and
//! reported. Every input is JSON.

use std::collections::{BTreeMap, BTreeSet};

use asap_cost::{group_latencies, group_latency_ms, plan_cost, LatencyLimit, PlanCost};

use asap_frontend_sil::parse_intents;
use asap_planner::intent::{
    lower_intents_with_holes, plan_intents, IntentPlanningMode, IntentPlanningOptions,
    IntentsWithHoles,
};
use asap_planner::{
    run_planning, run_planning_over, run_planning_until, CostInputs, DeploymentCapabilities,
    PlanSearchSettings, PlanningModels, PlanningRun, RunUntil, SqlCatalog,
};
use asap_planner_cli::planning_stages::{lower_promql_roots, run_planning_stages_over};
use asap_stage3_plan_selection::test_support::every_plan;
use asap_types::ir::properties::ExecutionTiming;
use asap_types::plan::physical_asap_dag::{PhysicalASAPDAG, PhysicalASAPNodeId};
use asap_types::stages::{
    HoleServing, MemoGroupId, PhysicalASAPMemoCandidates, PhysicalCandidateId,
};
use asap_types::workload::{
    DataWorkload, GroupLatencyBound, Hole, QueryRecurrence, QueryWorkloadEntry, RepeatedDemand,
};
use serde_json::{json, Value};

use crate::raw_store_costs::RawStoreCosts;

use crate::lowest_mean_latency_common::{
    cost_inputs, every, max_min_table, over_m, planned_with, usage_over_time, Planned,
};

// ---------------------------------------------------------------------------
// Inputs
// ---------------------------------------------------------------------------

/// `max_over_time(m[5m])` (q0) and `min_over_time(m[5m])` (q1) every 10 s.
const MAX: &str = "max_over_time(m[5m])";
const MIN: &str = "min_over_time(m[5m])";

/// The A4 table of `lowest_mean_latency.rs` made dear at ingestion: a scan
/// reads 300,000 samples at `scan_ns` each (100 ns: 30 ms per run); a chain
/// refreshes 1,000 states per 10 s window at `state_ns` each, so it costs
/// more per second than the scan but its query-time read is short; a
/// scanned `min` folds each row `min_ns` slower than `max`.
pub(crate) fn table(scan_ns: f64, state_ns: f64, min_ns: f64) -> Vec<Value> {
    max_min_table(scan_ns, state_ns, min_ns)
}

/// Cost model 1 with `table` and `data_plane_execution` (JSON, `{}` for
/// the default).
pub(crate) fn cost_model_1(table: Vec<Value>, data_plane_execution: Value) -> Value {
    cost_inputs(usage_over_time(), table, json!({}), data_plane_execution)
}

/// [`cost_model_1`] with the deployment's `cpu_cores` (the input this work
/// adds), or without the field.
pub(crate) fn with_cores(table: Vec<Value>, cpu_cores: Option<u32>) -> Value {
    cost_model_1(
        table,
        match cpu_cores {
            Some(cores) => json!({"cpu_cores": cores}),
            None => json!({}),
        },
    )
}

/// A workload of `entries` over `m` (1,000 series) with `groups` as its
/// group latency bounds.
pub(crate) fn workload(
    entries: Vec<Value>,
    groups: Value,
) -> Result<asap_planner::PlanningWorkload, String> {
    let filtered = entries
        .iter()
        .any(|entry| entry.to_string().contains("{a="));
    let mut workload = serde_json::to_value(over_m(entries, 1000)).unwrap();
    if filtered {
        let source = &mut workload["data_workload"]["sources"]["m"];
        source["distinct_values_per_label"] = json!({"a": 20});
    }
    workload["query_workload"]["group_latency_bounds"] = groups;
    serde_json::from_value(workload).map_err(|error| format!("workload does not load: {error}"))
}

/// One alternative of the exclusive choice `choice` every 10 s, requested
/// at `fraction` of the rounds.
fn alternative(query: &str, choice: &str, fraction: f64, max_latency_ms: Option<f64>) -> Value {
    let mut entry = every(query, 10_000, max_latency_ms);
    entry["demand"]["fixed_interval_at"]["requested_fraction"] = json!(fraction);
    entry["demand"]["fixed_interval_at"]["exclusive_choice"] = json!(choice);
    entry
}

/// No wider window levels or covers: each query then has one chain plan,
/// so the combinations are every plan's latencies, the least included.
pub(crate) fn single_level() -> Vec<Value> {
    vec![
        json!({"operator": "SummaryMergeWindows"}),
        json!({"operator": "TimeRangeCover"}),
    ]
}

/// Plan `workload` free to choose a scan or a chain per query.
async fn planned(
    workload: &asap_planner::PlanningWorkload,
    cost_inputs: &Value,
) -> Result<Planned, String> {
    let capabilities = DeploymentCapabilities {
        raw_data_retained: true,
        excluded_candidates: serde_json::from_value(Value::Array(single_level())).unwrap(),
        ..Default::default()
    };
    planned_with(workload, cost_inputs, &capabilities).await
}

/// The exclusions forcing each query (`MAX` or `MIN`, by `measures`) onto a
/// chain (`true`) or a query-time scan (`false`), as `group_latency.rs`.
fn forcing(measures: &[&str], on_chain: &[bool]) -> DeploymentCapabilities {
    let mut excluded = single_level();
    for (&measure, &chain) in measures.iter().zip(on_chain) {
        let exact = match measure {
            "max" => "Max",
            "min" => "Min",
            _ => "Sum",
        };
        if chain {
            excluded.push(json!({"aggregate_measure": measure, "timing": "query_time"}));
            excluded.push(json!({"summary_family": {"exact": exact}, "timing": "query_time"}));
        } else {
            excluded.push(json!({"summary_family": {"exact": exact}, "timing": "ingestion_time"}));
        }
    }
    DeploymentCapabilities {
        raw_data_retained: true,
        excluded_candidates: serde_json::from_value(Value::Array(excluded)).unwrap(),
        ..Default::default()
    }
}

// ---------------------------------------------------------------------------
// The oracle
// ---------------------------------------------------------------------------

/// One plan of all queries, with what the oracle reads from its cost.
#[derive(Debug, Clone)]
pub(crate) struct Combination {
    /// Per query, whether it reads a chain built at ingestion.
    on_chain: Vec<bool>,
    /// Per query, `l_q`: the report's `query_execution_ms`.
    pub(crate) latency_ms: Vec<f64>,
    pub(crate) cost_per_second: f64,
    /// CPU cores of the ingestion-time nodes.
    background_cores: f64,
    /// Per query-time node of the plan: its work per step (ms) and the
    /// queries that reach it (instant queries: one step each).
    node_work_ms: BTreeMap<PhysicalASAPNodeId, (f64, BTreeSet<usize>)>,
    /// Per query, its latency less the work of the nodes it reaches: the
    /// fixed cost per request.
    request_ms: Vec<f64>,
}

impl Combination {
    fn of(dag: &PhysicalASAPDAG, cost: &PlanCost) -> Self {
        let query_time = |node: PhysicalASAPNodeId| {
            dag.nodes[node].output_state.timing == ExecutionTiming::QueryTime
        };
        let mut combination = Combination {
            on_chain: Vec::new(),
            latency_ms: Vec::new(),
            cost_per_second: cost.cost_per_second.unwrap(),
            // As the report's group latencies count it: each ingestion-time
            // node's CPU.
            background_cores: cost
                .per_node
                .iter()
                .filter(|(&node, _)| !query_time(node))
                .map(|(_, node)| node.cpu_core_seconds_per_second)
                .sum(),
            node_work_ms: BTreeMap::new(),
            request_ms: Vec::new(),
        };
        for (q, latency) in cost.usage.latency_per_query.iter().enumerate() {
            // Query-time nodes only, stopping at ingestion time, as the
            // report's latency does.
            let mut seen = BTreeSet::new();
            let mut open = vec![dag.roots[q]];
            let mut reached_ms = 0.0;
            while let Some(node) = open.pop() {
                if !query_time(node) || !seen.insert(node) {
                    continue;
                }
                let inputs = dag.edges.iter().filter(|edge| edge.consumer == node);
                open.extend(inputs.map(|edge| edge.producer));
                let work_ms = cost.per_node[&node].phase_times.query_ms_per_step;
                reached_ms += work_ms;
                let of_node = combination.node_work_ms.entry(node);
                let (_, readers) = of_node.or_insert((work_ms, BTreeSet::new()));
                readers.insert(q);
            }
            let request_ms = (latency.query_execution_ms - reached_ms).max(0.0);
            combination
                .on_chain
                .push(latency.precompute_execution_ms > 0.0);
            combination.latency_ms.push(latency.query_execution_ms);
            combination.request_ms.push(request_ms);
        }
        combination
    }

    /// `W` over `queries`: the work of each node any of them reads, once,
    /// plus each query's fixed cost per request.
    fn work_ms(&self, queries: &[usize]) -> f64 {
        let nodes: f64 = self
            .node_work_ms
            .values()
            .filter(|(_, readers)| readers.iter().any(|q| queries.contains(q)))
            .map(|(work, _)| work)
            .sum();
        nodes + queries.iter().map(|&q| self.request_ms[q]).sum::<f64>()
    }

    /// `CP` over `queries`: the longest chain of `l_q` along `dependencies`
    /// (both ends in `queries`).
    fn critical_path_ms(&self, queries: &[usize], dependencies: &[(usize, usize)]) -> f64 {
        fn longest(
            q: usize,
            latency: &[f64],
            queries: &[usize],
            dependencies: &[(usize, usize)],
        ) -> f64 {
            latency[q]
                + dependencies
                    .iter()
                    .filter(|(upstream, dependent)| *upstream == q && queries.contains(dependent))
                    .map(|&(_, dependent)| longest(dependent, latency, queries, dependencies))
                    .fold(0.0, f64::max)
        }
        queries
            .iter()
            .map(|&q| longest(q, &self.latency_ms, queries, dependencies))
            .fold(0.0, f64::max)
    }

    /// `P_eff`: `cores` less the background; `None` cores: unbounded.
    fn effective_cores(&self, cores: Option<u32>) -> Option<f64> {
        cores.map(|cores| f64::from(cores) - self.background_cores)
    }

    /// Graham's bound of a group, by the report's formula: `CP + W / P_eff`
    /// (`CP` alone without a core count; `f64::MAX` when `P_eff <= 0`).
    fn graham_ms(
        &self,
        queries: &[usize],
        dependencies: &[(usize, usize)],
        cores: Option<u32>,
    ) -> f64 {
        group_latency_ms(
            self.critical_path_ms(queries, dependencies),
            self.work_ms(queries),
            cores.map(f64::from),
            self.background_cores,
        )
    }
}

/// A latency target: query `q`'s or group `g`'s.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) enum Target {
    Query(usize),
    Group(usize),
}

/// The bounds a workload states, as the oracle checks them. Worst-case:
/// a group or a round is checked in each scenario of its queries (every
/// query that is no alternative, with one alternative of each exclusive
/// choice), as at most one alternative of a choice runs per round.
#[derive(Debug, Clone, Default)]
struct Bounds {
    /// Per answered query, its `max_latency_ms`.
    max_latency_ms: Vec<Option<f64>>,
    /// Per group: its queries and `L_G`.
    groups: Vec<(Vec<usize>, f64)>,
    dependencies: Vec<(usize, usize)>,
    /// Per answered query, the exclusive choice it is an alternative of.
    choice: Vec<Option<usize>>,
    cpu_cores: Option<u32>,
    /// Every query's interval, ms, unless `intervals_ms` lists them.
    interval_ms: f64,
    /// Per query, its interval, ms (all at phase 0, so every clock
    /// coincides with every other); empty: `interval_ms` for each.
    intervals_ms: Vec<f64>,
}

impl Bounds {
    fn within(value: f64, bound: f64) -> bool {
        LatencyLimit { ms: bound }.accepts(value)
    }

    /// The scenarios of `queries`.
    fn scenarios(&self, queries: &[usize]) -> Vec<Vec<usize>> {
        let mut scenarios = vec![queries
            .iter()
            .copied()
            .filter(|&q| self.choice[q].is_none())
            .collect::<Vec<_>>()];
        let choices: BTreeSet<usize> = queries.iter().filter_map(|&q| self.choice[q]).collect();
        for choice in choices {
            let alternatives: Vec<usize> = queries
                .iter()
                .copied()
                .filter(|&q| self.choice[q] == Some(choice))
                .collect();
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

    /// The rounds to fit: each clock's queries with its interval, and all
    /// clocks together (they coincide at phase 0) with the shortest one.
    fn rounds(&self) -> Vec<(Vec<usize>, f64)> {
        let n = self.choice.len();
        let interval = |q: usize| {
            self.intervals_ms
                .get(q)
                .copied()
                .unwrap_or(self.interval_ms)
        };
        let mut clocks: Vec<f64> = (0..n).map(interval).collect();
        clocks.sort_by(f64::total_cmp);
        clocks.dedup();
        let mut rounds: Vec<(Vec<usize>, f64)> = clocks
            .iter()
            .map(|&t| ((0..n).filter(|&q| interval(q) == t).collect(), t))
            .collect();
        if clocks.len() > 1 {
            rounds.push(((0..n).collect(), clocks[0]));
        }
        rounds
    }

    /// Whether `c` meets every bound.
    fn feasible(&self, c: &Combination) -> bool {
        let per_query = self
            .max_latency_ms
            .iter()
            .zip(&c.latency_ms)
            .all(|(bound, &l)| bound.is_none_or(|bound| Self::within(l, bound)));
        let groups = self.groups.iter().all(|(queries, bound)| {
            self.scenarios(queries).iter().all(|scenario| {
                Self::within(
                    c.graham_ms(scenario, &self.dependencies, self.cpu_cores),
                    *bound,
                )
            })
        });
        let rounds = match c.effective_cores(self.cpu_cores) {
            None => true,
            Some(p) if p <= 0.0 => false,
            Some(p) => self.rounds().iter().all(|(queries, budget)| {
                self.scenarios(queries)
                    .iter()
                    .all(|scenario| Self::within(c.work_ms(scenario) / p, *budget))
            }),
        };
        per_query && groups && rounds
    }

    /// Each target: its identity, `b_i`, and whether it is a group.
    fn targets(&self) -> Vec<(Target, f64)> {
        let queries = self
            .max_latency_ms
            .iter()
            .enumerate()
            .filter_map(|(q, bound)| bound.map(|bound| (Target::Query(q), bound)));
        let groups = self
            .groups
            .iter()
            .enumerate()
            .map(|(g, (_, bound))| (Target::Group(g), *bound));
        queries.chain(groups).collect()
    }

    /// `v_i(c)`, as the plan report gives it: a query's latency; a group's
    /// Graham bound, the largest of its scenarios'.
    fn value(&self, target: Target, c: &Combination) -> f64 {
        match target {
            Target::Query(q) => c.latency_ms[q],
            Target::Group(g) => self
                .scenarios(&self.groups[g].0)
                .iter()
                .map(|s| c.graham_ms(s, &self.dependencies, self.cpu_cores))
                .fold(0.0, f64::max),
        }
    }

    /// `e_i(c)`: how far `c` is over `limit`, relative to it.
    fn excess(&self, target: Target, limit: f64, c: &Combination) -> f64 {
        LatencyLimit { ms: limit }.excess(self.value(target, c))
    }

    /// The targets `c` is over, with each target and predicted latency.
    fn exceeded(&self, c: &Combination) -> Vec<(Target, f64, f64)> {
        self.targets()
            .into_iter()
            .map(|(target, bound)| (target, bound, self.value(target, c)))
            .filter(|&(_, bound, predicted)| !Self::within(predicted, bound))
            .collect()
    }

    /// The oracle of best effort, by
    /// enumeration; `None` when no combination fits the rounds.
    fn best_effort<'c>(&self, all: &'c [Combination]) -> Option<&'c Combination> {
        let rounds_only = Bounds {
            max_latency_ms: Vec::new(),
            groups: Vec::new(),
            ..self.clone()
        };
        let fitting: Vec<&Combination> = all.iter().filter(|c| rounds_only.feasible(c)).collect();
        // (target, L_i, unmeetable)
        let limits: Vec<(Target, f64, bool)> = self
            .targets()
            .into_iter()
            .map(|(target, bound)| {
                let least = fitting
                    .iter()
                    .map(|c| self.value(target, c))
                    .fold(f64::INFINITY, f64::min);
                let unmeetable = !Self::within(least, bound);
                (target, if unmeetable { least } else { bound }, unmeetable)
            })
            .collect();
        let total = |c: &Combination, of_unmeetable: bool| -> f64 {
            limits
                .iter()
                .filter(|(_, _, unmeetable)| *unmeetable == of_unmeetable)
                .map(|&(target, limit, _)| self.excess(target, limit, c))
                .sum()
        };
        fitting.into_iter().min_by(|a, b| {
            total(a, false)
                .total_cmp(&total(b, false))
                .then(total(a, true).total_cmp(&total(b, true)))
                .then(a.cost_per_second.total_cmp(&b.cost_per_second))
        })
    }

    /// The oracle: the cheapest combination meeting every bound.
    fn cheapest<'c>(&self, all: &'c [Combination]) -> Option<&'c Combination> {
        all.iter()
            .filter(|c| self.feasible(c))
            .min_by(|a, b| a.cost_per_second.total_cmp(&b.cost_per_second))
    }
}

/// Per combination of `queries` on a chain or not (none, the first, the second,
/// both, ..), its cheapest plan, each query every 10 s: the cheapest for any bound too where the queries read one
/// range.
fn combinations(queries: &[&str], cost_inputs: &Value) -> Vec<Combination> {
    let entries: Vec<Value> = queries.iter().map(|q| every(q, 10_000, None)).collect();
    combinations_of(&entries, cost_inputs)
}

/// [`combinations`] of the workload `entries`, whatever their bounds.
fn combinations_of(entries: &[Value], cost_inputs: &Value) -> Vec<Combination> {
    let mut plans = every_plan_of(entries, cost_inputs, single_level());
    plans.sort_by(|a, b| a.cost_per_second.total_cmp(&b.cost_per_second));
    let mut seen = BTreeSet::new();
    plans.retain(|plan| seen.insert(plan.on_chain.clone()));
    let distinct = plans
        .windows(2)
        .all(|pair| pair[1].cost_per_second > pair[0].cost_per_second * (1.0 + 1e-3));
    assert!(distinct, "instance: the costs are distinct ({plans:?})");
    plans.sort_by_key(|plan| plan.on_chain.iter().rev().copied().collect::<Vec<_>>());
    plans
}

/// The number of plans Stage 2's output allows, counted from its admissible edges
/// alone: without what selection can cost, or how it splits candidates into
/// executions. A query-time candidate runs once per clock that reads it, one kept
/// across evaluations once. A query-time `Scan` with one reader that two or more
/// queries of a clock read may also run once per such query, as that query's own
/// streamed copy: for the query it answers, or for a reader only that query reads.
struct PlanCount<'p> {
    physical: &'p PhysicalASAPMemoCandidates,
    /// Each query's clock.
    clocks: &'p [u64],
    /// Per query, the candidates that may answer it.
    queries: Vec<Vec<PhysicalCandidateId>>,
    /// How many readers each run selected so far has.
    readers: BTreeMap<Run, usize>,
    count: usize,
}

/// A run of a candidate: its clock when it runs once per clock, and the query
/// it streams a copy for.
type Run = (PhysicalCandidateId, Option<u64>, Option<usize>);

impl<'p> PlanCount<'p> {
    fn of(physical: &'p PhysicalASAPMemoCandidates, clocks: &'p [u64]) -> usize {
        let answers = |group: MemoGroupId| {
            let candidates = (0..physical.physical_candidates.len()).map(PhysicalCandidateId);
            let answers = candidates.filter(|v| {
                let candidate = &physical.physical_candidates[v.0];
                let properties = candidate.physical_properties;
                candidate.logical_candidate_id.group == group
                    && properties.timing() == ExecutionTiming::QueryTime
                    && !properties.is_across_evaluations()
            });
            answers.collect()
        };
        let outputs = physical.logical_candidates.memo.output_groups();
        let mut count = PlanCount {
            physical,
            clocks,
            queries: outputs
                .into_iter()
                .map(|(_, group)| answers(group))
                .collect(),
            readers: BTreeMap::new(),
            count: 0,
        };
        count.answer(0);
        count.count
    }

    /// The queries on `clock` that read `v`'s group.
    fn readers_on(&self, v: PhysicalCandidateId, clock: u64) -> Vec<usize> {
        let group = self.physical.physical_candidates[v.0]
            .logical_candidate_id
            .group;
        let memo = &self.physical.logical_candidates.memo;
        let reaching = memo.groups()[group.0 as usize].reached_by_queries().iter();
        reaching
            .copied()
            .filter(|&query| self.clocks[query] == clock)
            .collect()
    }

    /// Whether `u` may run as a copy streamed for one query on `clock`.
    fn copied_on(&self, u: PhysicalCandidateId, clock: u64) -> bool {
        let properties = self.physical.physical_candidates[u.0].physical_properties;
        self.physical.is_query_time_scan(u)
            && properties.has_one_reader_per_context()
            && self.readers_on(u, clock).len() >= 2
    }

    /// The runs of `u` that may answer query `query` on `clock`, or that a
    /// consumer only `query` reads may read: its run on the clock and its copy
    /// for `query`.
    fn runs_of(&self, u: PhysicalCandidateId, clock: u64, query: Option<usize>) -> Vec<Run> {
        let properties = self.physical.physical_candidates[u.0].physical_properties;
        let per_clock = properties.timing() == ExecutionTiming::QueryTime
            && !properties.is_across_evaluations();
        let run = (u, per_clock.then_some(clock), None);
        let copy = query
            .filter(|_| self.copied_on(u, clock))
            .map(|query| (u, Some(clock), Some(query)));
        std::iter::once(run).chain(copy).collect()
    }

    fn answer(&mut self, query: usize) {
        match self.queries.get(query).cloned() {
            None => self.count += 1,
            Some(answers) => {
                let clock = self.clocks[query];
                for v in answers {
                    for run in self.runs_of(v, clock, Some(query)) {
                        self.read(run, clock, &[], query + 1);
                    }
                }
            }
        }
    }

    /// Adds a reader on `clock` to `run`, then a producer for each of `open` (a
    /// consumer's run, its clock and its input) and for its own inputs when it
    /// is new.
    fn read(&mut self, run: Run, clock: u64, open: &[(Run, u64, usize)], next_query: usize) {
        let v = run.0;
        let properties = self.physical.physical_candidates[v.0].physical_properties;
        let readers = self.readers.get(&run).copied().unwrap_or(0);
        if readers > 0 && properties.has_one_reader_per_context() {
            return;
        }
        let mut open = open.to_vec();
        if readers == 0 {
            let inputs = 0..self.physical.input_count(v);
            open.extend(inputs.map(|input| (run, clock, input)));
        }
        self.readers.insert(run, readers + 1);
        match open.split_last() {
            None => self.answer(next_query),
            Some((&(consumer, clock, input), open)) => {
                // A consumer on the clock, not a copy, that one query alone
                // reads may read that query's copies.
                let only_reader = match (consumer.1, consumer.2) {
                    (Some(_), None) => match self.readers_on(consumer.0, clock)[..] {
                        [query] => Some(query),
                        _ => None,
                    },
                    _ => None,
                };
                for &edge in self.physical.admissible_edges_into(consumer.0, input) {
                    let producer = self.physical.edge(edge).producer_candidate_id;
                    for run in self.runs_of(producer, clock, only_reader) {
                        self.read(run, clock, open, next_query);
                    }
                }
            }
        }
        match readers {
            0 => self.readers.remove(&run),
            _ => self.readers.insert(run, readers),
        };
    }
}

/// Every plan of the workload `entries` without the candidates `excluded`,
/// whatever the bounds in `entries`.
pub(crate) fn every_plan_of(
    entries: &[Value],
    cost_inputs: &Value,
    excluded: Vec<Value>,
) -> Vec<Combination> {
    let plans = every_costed_plan_of(entries, cost_inputs, excluded);
    let plans = plans.iter();
    plans
        .map(|(dag, cost)| Combination::of(dag, cost))
        .collect()
}

/// [`every_plan_of`], each with what `plan_cost` says of it.
pub(crate) fn every_costed_plan_of(
    entries: &[Value],
    cost_inputs: &Value,
    excluded: Vec<Value>,
) -> Vec<(PhysicalASAPDAG, PlanCost)> {
    let workload = workload(entries.to_vec(), json!([])).unwrap();
    let entries: Vec<_> = workload.query_workload.entries().collect();
    let data = workload.data_workload.as_ref().unwrap();
    let roots = lower_promql_roots(&workload).unwrap();
    let capabilities = DeploymentCapabilities {
        raw_data_retained: true,
        excluded_candidates: serde_json::from_value(Value::Array(excluded)).unwrap(),
        ..Default::default()
    };
    let cost_inputs: CostInputs = serde_json::from_value(cost_inputs.clone()).unwrap();
    let models = PlanningModels::builtin()
        .with_cost_inputs(&cost_inputs)
        .with_deployment_capabilities(&capabilities);
    let search = PlanSearchSettings::default();
    let until = RunUntil::Stage2;
    let run = run_planning_until(&roots, &entries, data, models, search, until).unwrap();
    every_costed_plan_in(run, &entries, &[], data, &cost_inputs)
}

/// Every plan of the Stage 2 output of `run` over queries `entries`, which read
/// the holes `holes` declares, each with what `plan_cost` says of it under
/// `cost_inputs`.
fn every_costed_plan_in(
    run: PlanningRun,
    entries: &[QueryWorkloadEntry],
    holes: &[Hole],
    data: &DataWorkload,
    cost_inputs: &CostInputs,
) -> Vec<(PhysicalASAPDAG, PlanCost)> {
    let physical = run.physical_asap_candidates.unwrap();
    let plans = every_plan(&physical, entries, data, cost_inputs);
    // An alternative of an exclusive choice may also read copies of its own,
    // which selection adds to Stage 2's edges.
    let alternatives = entries.iter().any(|entry| {
        matches!(
            entry.recurrence,
            QueryRecurrence::Repeated(RepeatedDemand::FixedIntervalAt {
                exclusive_choice: Some(_),
                ..
            })
        )
    });
    if !alternatives {
        let clocks: Vec<u64> = entries
            .iter()
            .map(|entry| entry.evaluation_grid().period_ms)
            .collect();
        let count = PlanCount::of(&physical, &clocks);
        assert_eq!(plans.len(), count, "plans Stage 2's edges allow");
    }
    plans
        .into_iter()
        .map(|dag| {
            let (cost, _) = plan_cost(&dag, entries, data, cost_inputs, holes).unwrap();
            (dag, cost)
        })
        .collect()
}

/// The queries of `planned` that read a chain.
fn on_chain_of(planned: &Planned, query_count: usize) -> Vec<bool> {
    (0..query_count)
        .map(|q| planned.query_reads_a_view(q))
        .collect()
}

/// Bounds strictly between the distinct `values` (and one above, one
/// below them all): each one a different set of feasible combinations.
fn sweep(values: &[f64]) -> Vec<f64> {
    let mut sorted: Vec<f64> = values.iter().copied().filter(|&v| v < f64::MAX).collect();
    sorted.sort_by(f64::total_cmp);
    sorted.dedup_by(|a, b| (*a - *b).abs() <= 1e-3 * b.abs().max(1e-9));
    let mut bounds = vec![sorted[0] * 0.5];
    for pair in sorted.windows(2) {
        bounds.push((pair[0] + pair[1]) / 2.0);
    }
    bounds.push(sorted[sorted.len() - 1] * 2.0);
    bounds
}

/// The report's exceeded latency targets.
pub(crate) fn exceeded_of(planned: &Planned) -> Vec<(Target, f64, f64)> {
    planned.report["exceeded_latency_targets"]
        .as_array()
        .into_iter()
        .flatten()
        .map(|entry| {
            let index = |kind: &str| entry["target"][kind].as_u64().map(|i| i as usize);
            let target = match (index("query"), index("group")) {
                (Some(q), None) => Target::Query(q),
                (None, Some(g)) => Target::Group(g),
                _ => panic!("a target names a query or a group: {entry}"),
            };
            (
                target,
                entry["max_latency_ms"].as_f64().unwrap(),
                entry["predicted_latency_ms"].as_f64().unwrap(),
            )
        })
        .collect()
}

/// Check one planner result against the oracle: the oracle's combination
/// is selected and the report marks exactly the targets it is over, or,
/// when no combination fits the rounds, planning fails naming
/// `LatencyOverRepeatInterval`.
fn assert_matches_oracle(
    label: &str,
    selected: Result<Planned, String>,
    bounds: &Bounds,
    all: &[Combination],
) {
    let query_count = bounds.choice.len();
    let Some(expected) = bounds.best_effort(all) else {
        let error = selected.err().unwrap_or_else(|| {
            panic!("{label}: no combination fits the rounds, the planner returned a plan")
        });
        assert!(
            error.contains("LatencyOverRepeatInterval"),
            "{label}: {error}"
        );
        return;
    };
    let selected = selected.unwrap_or_else(|error| panic!("{label}: {error}"));
    assert_eq!(
        on_chain_of(&selected, query_count),
        expected.on_chain,
        "{label}: oracle {expected:?}"
    );
    // The hard rule and best effort agree whenever every bound can be met.
    if let Some(cheapest) = bounds.cheapest(all) {
        if bounds
            .targets()
            .iter()
            .all(|&(t, b)| Bounds::within(bounds.value(t, cheapest), b))
        {
            assert_eq!(cheapest.on_chain, expected.on_chain, "{label}");
        }
    }
    let (marked, over) = (exceeded_of(&selected), bounds.exceeded(expected));
    assert_eq!(marked.len(), over.len(), "{label}: {marked:?} vs {over:?}");
    for (m, o) in marked.iter().zip(&over) {
        assert_eq!((m.0, m.1), (o.0, o.1), "{label}");
        assert!(
            (m.2 - o.2).abs() <= 1e-3 * o.2,
            "{label}: {marked:?} vs {over:?}"
        );
    }
}

// ---------------------------------------------------------------------------
// The oracle itself (no planner)
// ---------------------------------------------------------------------------

/// O1. The oracle's arithmetic on a hand-built combination: two queries
/// sharing one node of 30 ms, each with 2 ms of its own and 1 ms per
/// request, 0.5 cores of background. W = 30 + 2 + 2 + 1 + 1 = 36 ms;
/// independent CP = max(33, 33) = 33; with q0 -> q1 CP = 66; on 2 cores
/// P_eff = 1.5, so Graham = 33 + 24 = 57 (independent), 90 (dependent).
/// As alternatives of one choice, each scenario holds one query: W = 33,
/// Graham = 33 + 22 = 55, so 55 is within and 54 is not.
#[test]
fn o1_oracle_arithmetic() {
    let c = Combination {
        on_chain: vec![false, false],
        latency_ms: vec![33.0, 33.0],
        cost_per_second: 1.0,
        background_cores: 0.5,
        node_work_ms: BTreeMap::from([
            (0, (30.0, BTreeSet::from([0, 1]))),
            (1, (2.0, BTreeSet::from([0]))),
            (2, (2.0, BTreeSet::from([1]))),
        ]),
        request_ms: vec![1.0, 1.0],
    };
    let both = [0, 1];
    assert_eq!(c.work_ms(&both), 36.0);
    assert_eq!(c.critical_path_ms(&both, &[]), 33.0);
    assert_eq!(c.critical_path_ms(&both, &[(0, 1)]), 66.0);
    assert_eq!(c.graham_ms(&both, &[], Some(2)), 57.0);
    assert_eq!(c.graham_ms(&both, &[(0, 1)], Some(2)), 90.0);
    assert_eq!(c.graham_ms(&both, &[], None), 33.0);
    assert_eq!(c.work_ms(&[0]), 33.0);
    // No core left after the background: no plan.
    assert_eq!(c.graham_ms(&both, &[], Some(0)), f64::MAX);
    let bounds = Bounds {
        max_latency_ms: vec![None, None],
        groups: vec![(both.to_vec(), 57.0)],
        choice: vec![None, None],
        cpu_cores: Some(2),
        interval_ms: 10_000.0,
        ..Bounds::default()
    };
    assert!(bounds.feasible(&c));
    let tighter = Bounds {
        groups: vec![(both.to_vec(), 56.0)],
        ..bounds.clone()
    };
    assert!(!tighter.feasible(&c));
    let short_round = Bounds {
        groups: vec![],
        interval_ms: 23.0,
        ..bounds
    };
    // W / P_eff = 36 / 1.5 = 24 > 23.
    assert!(!short_round.feasible(&c));
    let alternatives = Bounds {
        max_latency_ms: vec![None, None],
        groups: vec![(both.to_vec(), 55.0)],
        choice: vec![Some(0), Some(0)],
        cpu_cores: Some(2),
        interval_ms: 10_000.0,
        ..Bounds::default()
    };
    assert_eq!(alternatives.scenarios(&both), vec![vec![0], vec![1]]);
    assert!(alternatives.feasible(&c));
    assert!(!Bounds {
        groups: vec![(both.to_vec(), 54.0)],
        ..alternatives
    }
    .feasible(&c));
    // Two clocks at phase 0, 10 s and 20 s: each alone, and both at the
    // 10 s budget where their ticks coincide.
    let clocks = Bounds {
        choice: vec![None, None],
        cpu_cores: Some(2),
        intervals_ms: vec![10_000.0, 20_000.0],
        ..Bounds::default()
    };
    assert_eq!(
        clocks.rounds(),
        vec![
            (vec![0], 10_000.0),
            (vec![1], 20_000.0),
            (vec![0, 1], 10_000.0)
        ]
    );
}

// ---------------------------------------------------------------------------
// Per query
// ---------------------------------------------------------------------------

/// The per-query instance: q0 alone, scanned (about 30 ms of query time,
/// the cheaper plan) or on a chain (dearer, under 1 ms of query time).
async fn single_max() -> (Value, Vec<Combination>) {
    let settings = cost_model_1(table(100.0, 1_000_000.0, 0.0), json!({}));
    let all = combinations(&[MAX], &settings);
    (settings, all)
}

/// L1. Cost model 1 keeps each query's query-time latency within its
/// `max_latency_ms`: for a bound above both plans, between them and below
/// both, the plan is the oracle's cheapest within the bound, and the
/// least-latency plan, marked, when no plan is.
#[tokio::test]
async fn l1_cost_model_1_respects_max_latency_ms() {
    let (settings, all) = single_max().await;
    let scan = &all[0];
    let chain = &all[1];
    assert!(
        scan.cost_per_second < chain.cost_per_second && scan.latency_ms[0] > chain.latency_ms[0],
        "instance: the cheaper scan is slower ({all:?})"
    );
    for bound in sweep(&[scan.latency_ms[0], chain.latency_ms[0]]) {
        let workload = workload(vec![every(MAX, 10_000, Some(bound))], json!([])).unwrap();
        let bounds = Bounds {
            max_latency_ms: vec![Some(bound)],
            choice: vec![None],
            interval_ms: 10_000.0,
            ..Bounds::default()
        };
        assert_matches_oracle(
            &format!("max_latency_ms {bound}"),
            planned(&workload, &settings).await,
            &bounds,
            &all,
        );
    }
}

/// L2. A bound no plan meets is best effort: the least-latency plan, not
/// the cheapest, and the report marks the query's target with the
/// predicted latency.
#[tokio::test]
async fn l2_an_unmeetable_bound_gets_the_least_latency_and_is_marked() {
    let (settings, all) = single_max().await;
    let least = all[1].latency_ms[0];
    let bound = least * 0.5;
    let workload = workload(vec![every(MAX, 10_000, Some(bound))], json!([])).unwrap();
    let selected = planned(&workload, &settings)
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    assert!(selected.query_reads_a_view(0), "the faster chain");
    let marked = exceeded_of(&selected);
    assert_eq!(marked.len(), 1, "{marked:?}");
    assert_eq!((marked[0].0, marked[0].1), (Target::Query(0), bound));
    assert!((marked[0].2 - least).abs() <= 1e-6 * least, "{marked:?}");
}

/// L3. A bound every plan meets changes nothing: the plan and its cost are
/// those without the bound (no over-constraint, e.g. by counting the
/// freshness wait).
#[tokio::test]
async fn l3_a_loose_bound_changes_nothing() {
    let (settings, all) = single_max().await;
    let most = all.iter().map(|c| c.latency_ms[0]).fold(0.0, f64::max);
    let free = planned(
        &workload(vec![every(MAX, 10_000, None)], json!([])).unwrap(),
        &settings,
    )
    .await
    .unwrap();
    let loose = planned(
        &workload(vec![every(MAX, 10_000, Some(most * 2.0))], json!([])).unwrap(),
        &settings,
    )
    .await
    .unwrap();
    assert_eq!(free.plan.dag, loose.plan.dag);
    assert_eq!(
        free.report["cost_per_second"],
        loose.report["cost_per_second"]
    );
}

/// L4. The bound is on query-time latency only: the chain's freshness wait
/// (its 1 s refresh, in the report's `latency_ms`) is over the bound but
/// its `query_execution_ms` is within it, so the chain is selected rather
/// than no plan.
#[tokio::test]
async fn l4_the_freshness_wait_is_not_bounded() {
    let (settings, all) = single_max().await;
    let chain = &all[1];
    let scan = &all[0];
    let bound = (chain.latency_ms[0] + scan.latency_ms[0]) / 2.0;
    let workload = workload(vec![every(MAX, 10_000, Some(bound))], json!([])).unwrap();
    let selected = planned(&workload, &settings)
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    assert!(
        selected.query_ms(0, "latency_ms") > bound,
        "instance: the chain's whole latency (freshness included) is over the bound"
    );
    assert!(selected.query_reads_a_view(0), "the chain");
    assert!(Bounds::within(
        selected.query_ms(0, "query_execution_ms"),
        bound
    ));
}

/// L5. As under cost model 3 (A18), an execution whose least query-time
/// latency is over every reader's bound is left out before the MILP and
/// counted in the selection's `executions_pruned_by_latency_bound`.
#[tokio::test]
async fn l5_executions_over_every_readers_bound_are_pruned() {
    let (settings, all) = single_max().await;
    let bound = (all[0].latency_ms[0] + all[1].latency_ms[0]) / 2.0;
    let workload = workload(vec![every(MAX, 10_000, Some(bound))], json!([])).unwrap();
    let settings: CostInputs = serde_json::from_value(settings).unwrap();
    let capabilities = DeploymentCapabilities {
        raw_data_retained: true,
        ..Default::default()
    };
    let models = PlanningModels::builtin()
        .with_cost_inputs(&settings)
        .with_deployment_capabilities(&capabilities);
    let entries: Vec<_> = workload.query_workload.entries().collect();
    let data = workload.data_workload.clone().unwrap();
    let run = run_planning_stages_over(
        lower_promql_roots(&workload).unwrap(),
        &entries,
        &data,
        models,
    )
    .unwrap();
    let (_, selection) = run.run.selection.as_ref().expect("a plan is selected");
    assert!(
        selection.executions_pruned_by_latency_bound > 0,
        "the scan's executions are left out"
    );
}

/// L7. An exclusive alternative's bound holds whenever it is requested,
/// whatever its fraction: q0 and q1 are the alternatives of one choice at
/// 0.5 each, q0 bounded between its chain and scan latencies, so q0 reads
/// its chain.
#[tokio::test]
async fn l7_an_alternatives_bound_ignores_its_fraction() {
    let settings = cost_model_1(table(100.0, 1_000_000.0, 3_333.0), json!({}));
    let alternatives = |bound| {
        vec![
            alternative(MAX, "c", 0.5, bound),
            alternative(MIN, "c", 0.5, None),
        ]
    };
    let all = combinations_of(&alternatives(None), &settings);
    let scanned = all.iter().find(|c| !c.on_chain[0]).unwrap().latency_ms[0];
    let chained = all.iter().find(|c| c.on_chain[0]).unwrap().latency_ms[0];
    assert!(chained < scanned, "instance ({all:?})");
    let bound = (scanned + chained) / 2.0;
    let workload = workload(alternatives(Some(bound)), json!([])).unwrap();
    let selected = planned(&workload, &settings)
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    assert!(selected.query_reads_a_view(0), "q0 on its chain");
    assert!(Bounds::within(
        selected.query_ms(0, "query_execution_ms"),
        bound
    ));
}

// ---------------------------------------------------------------------------
// Per group (Graham's bound)
// ---------------------------------------------------------------------------

/// The group instance: q0 (`max`) and q1 (`min`), each scanned or chained;
/// both scanned share one scan; chains refresh at `state_ns` per state.
async fn max_and_min(state_ns: f64, min_ns: f64) -> (Vec<Value>, Vec<Combination>) {
    let table = table(100.0, state_ns, min_ns);
    let all = combinations(&[MAX, MIN], &cost_model_1(table.clone(), json!({})));
    (table, all)
}

/// Plan q0 and q1 under one group bound `bound_ms` and `cpu_cores`, against
/// the oracle.
async fn check_group(
    label: &str,
    table: &[Value],
    all: &[Combination],
    bound_ms: f64,
    cpu_cores: Option<u32>,
) {
    let selected = match workload(
        vec![every(MAX, 10_000, None), every(MIN, 10_000, None)],
        json!([{"query_indices": [0, 1], "max_latency_ms": bound_ms}]),
    ) {
        Ok(workload) => planned(&workload, &with_cores(table.to_vec(), cpu_cores)).await,
        Err(error) => Err(error),
    };
    let bounds = Bounds {
        max_latency_ms: vec![None, None],
        groups: vec![(vec![0, 1], bound_ms)],
        dependencies: Vec::new(),
        choice: vec![None, None],
        cpu_cores,
        interval_ms: 10_000.0,
        intervals_ms: Vec::new(),
    };
    assert_matches_oracle(
        &format!("{label}: group bound {bound_ms} ms"),
        selected,
        &bounds,
        all,
    );
}

/// G1. Independent queries on 2 cores: for bounds between every
/// combination's Graham value, the plan is the oracle's.
#[tokio::test]
async fn g1_group_bound_matches_the_oracle() {
    let (table, all) = max_and_min(1_000_000.0, 3_000.0).await;
    let values: Vec<f64> = all
        .iter()
        .map(|c| c.graham_ms(&[0, 1], &[], Some(2)))
        .collect();
    let unconstrained = Bounds {
        max_latency_ms: vec![None, None],
        choice: vec![None, None],
        interval_ms: 10_000.0,
        ..Bounds::default()
    }
    .cheapest(&all)
    .unwrap()
    .clone();
    let least = values.iter().copied().fold(f64::INFINITY, f64::min);
    assert!(
        unconstrained.graham_ms(&[0, 1], &[], Some(2)) > least * (1.0 + 1e-3),
        "instance: the bound must bind ({all:?})"
    );
    for bound in sweep(&values) {
        check_group("independent", &table, &all, bound, Some(2)).await;
    }
}

/// G2. A dependency lengthens the critical path: q1 reads `$A`, which q0
/// binds, so q1 starts after q0 and CP is l0 + l1. Some bound that admits a
/// plan of independent queries then admits a dearer one or none; the plan is
/// the oracle's for each bound. The dependency comes from the hole
/// (`ParsedWorkload::query_dependencies`).
#[tokio::test]
async fn g2_a_dependent_runs_after_its_binder() {
    let table = table(100.0, 1_000_000.0, 3_000.0);
    let (all, dependencies) = binder_and_dependent_combinations(None, &table).await;
    let independent = all.iter().map(|c| c.graham_ms(&[0, 1], &[], Some(2)));
    let dependent = all
        .iter()
        .map(|c| c.graham_ms(&[0, 1], &dependencies, Some(2)));
    let bounds = sweep(&independent.chain(dependent).collect::<Vec<_>>());
    let differs = bounds.iter().any(|&bound| {
        let oracle = |deps: &[(usize, usize)]| {
            Bounds {
                max_latency_ms: vec![None, None],
                groups: vec![(vec![0, 1], bound)],
                dependencies: deps.to_vec(),
                choice: vec![None, None],
                cpu_cores: Some(2),
                interval_ms: 10_000.0,
                ..Bounds::default()
            }
            .cheapest(&all)
            .map(|c| c.on_chain.clone())
        };
        oracle(&[]) != oracle(&dependencies)
    });
    assert!(
        differs,
        "instance: the dependency must change the oracle ({all:?})"
    );
    for bound in bounds {
        let oracle = (&all[..], &dependencies[..]);
        check_binder_and_dependent("q0 -> q1", None, &table, oracle, bound).await;
    }
}

/// The intent of G2 and G7: q0 binds `$A` to the values of label `a` of its
/// per-`a` maxima, and q1, asked at `rate` of q0's rounds (every round when
/// `None`), reads the series of `m` with those values, both within
/// `group_bound_ms`.
fn binder_and_dependent(rate: Option<f64>, group_bound_ms: f64) -> String {
    let rate = rate.map_or_else(String::new, |rate| format!("WITH RATE {rate} "));
    format!(
        "INTENT g EVERY 10s;
        q0 EVERY 10s: ($A) := KEYS ~20 PROMQL max by (a) (max_over_time(m[5m])) REQUIRE EXACT;
        q1: {rate}PROMQL min_over_time(m{{a=~\"$A\"}}[5m]) REQUIRE EXACT;
        GROUP (q0, q1) LATENCY <= {group_bound_ms}ms;"
    )
}

/// `m`'s 1,000 series over 20 values of label `a`.
fn data_of_m_by_a() -> DataWorkload {
    let mut workload = serde_json::to_value(over_m(Vec::new(), 1000)).unwrap();
    let source = &mut workload["data_workload"]["sources"]["m"];
    source["distinct_values_per_label"] = json!({"a": 20});
    serde_json::from_value(workload["data_workload"].clone()).unwrap()
}

/// [`binder_and_dependent`] lowered with its holes.
async fn binder_and_dependent_lowered(rate: Option<f64>, group_bound_ms: f64) -> IntentsWithHoles {
    let intents = parse_intents(&binder_and_dependent(rate, group_bound_ms)).unwrap();
    let options = IntentPlanningOptions {
        mode: IntentPlanningMode::IntentFull,
        ..Default::default()
    };
    lower_intents_with_holes(&intents, &SqlCatalog::new(), &data_of_m_by_a(), &options)
        .await
        .unwrap()
}

/// Every plan of [`binder_and_dependent`] under cost table `table`, and the
/// dependencies of the lowered workload (`ParsedWorkload::query_dependencies`).
/// Each plan's Graham value on 2 cores is the one the report gives
/// (`asap_cost::group_latencies`).
async fn binder_and_dependent_combinations(
    rate: Option<f64>,
    table: &[Value],
) -> (Vec<Combination>, Vec<(usize, usize)>) {
    let lowered = binder_and_dependent_lowered(rate, 1.0).await;
    let parsed = &lowered.parsed;
    let entries: Vec<_> = parsed.query_workload().entries().collect();
    let data = parsed.data_workload().unwrap();
    let holes = &parsed.query_workload().holes;
    let capabilities = intent_capabilities();
    let settings: CostInputs =
        serde_json::from_value(cost_model_1(table.to_vec(), json!({}))).unwrap();
    // As an intent is planned (intent full): `optimize` over the lowered workload.
    let models = PlanningModels::builtin()
        .with_cost_inputs(&settings)
        .with_deployment_capabilities(&capabilities)
        .with_hole_serving(HoleServing::StaticStates);
    let search = PlanSearchSettings::default();
    let run = run_planning_over(parsed, models, search, RunUntil::Stage2).unwrap();
    let dependencies: Vec<(usize, usize)> = parsed
        .query_dependencies()
        .iter()
        .map(|dependency| (dependency.upstream, dependency.dependent))
        .collect();
    assert_eq!(dependencies, [(0, 1)], "q1 reads the hole q0 binds");
    let on_two_cores: CostInputs =
        serde_json::from_value(with_cores(table.to_vec(), Some(2))).unwrap();
    let group = [GroupLatencyBound {
        query_indices: vec![0, 1],
        max_latency_ms: f64::MAX,
    }];
    let costed = every_costed_plan_in(run, &entries, holes, data, &settings);
    let mut plans: Vec<Combination> = costed
        .iter()
        .map(|(dag, cost)| {
            let plan = Combination::of(dag, cost);
            let reported = group_latencies(
                dag,
                cost,
                &entries,
                &group,
                &parsed.query_dependencies(),
                data,
                &on_two_cores,
            );
            let oracle = plan.graham_ms(&[0, 1], &dependencies, Some(2));
            assert!(
                (oracle - reported[0]).abs() <= 1e-9 * reported[0],
                "the oracle's group value {oracle} is the report's {}",
                reported[0]
            );
            plan
        })
        .collect();
    plans.sort_by(|a, b| a.cost_per_second.total_cmp(&b.cost_per_second));
    (plans, dependencies)
}

/// The deployment of [`planned`] as an intent is planned on it: the
/// executor's summaries.
fn intent_capabilities() -> DeploymentCapabilities {
    DeploymentCapabilities {
        raw_data_retained: true,
        excluded_candidates: serde_json::from_value(Value::Array(single_level())).unwrap(),
        supported_summaries: Some(asap_executor::supported_summary_families()),
        ..Default::default()
    }
}

/// Plan [`binder_and_dependent`] under group bound `bound_ms` on 2 cores: the
/// plan is one of `all` and no [`breach`] of the bound.
async fn check_binder_and_dependent(
    label: &str,
    rate: Option<f64>,
    table: &[Value],
    (all, dependencies): (&[Combination], &[(usize, usize)]),
    bound_ms: f64,
) {
    let label = format!("{label}: group bound {bound_ms} ms");
    let intents = parse_intents(&binder_and_dependent(rate, bound_ms)).unwrap();
    let cost_inputs: CostInputs =
        serde_json::from_value(with_cores(table.to_vec(), Some(2))).unwrap();
    let capabilities = intent_capabilities();
    let models = PlanningModels::builtin()
        .with_cost_inputs(&cost_inputs)
        .with_deployment_capabilities(&capabilities);
    let options = IntentPlanningOptions {
        mode: IntentPlanningMode::IntentFull,
        ..Default::default()
    };
    let data = data_of_m_by_a();
    let (planned, _) = plan_intents(&intents, &SqlCatalog::new(), &data, models, &options)
        .await
        .unwrap_or_else(|error| panic!("{label}: {error}"));
    let lowered = binder_and_dependent_lowered(rate, bound_ms).await;
    let workload = lowered.parsed.query_workload();
    let entries: Vec<_> = workload.entries().collect();
    let dag = &planned.plan.dag;
    let (cost, _) = plan_cost(dag, &entries, &data, &cost_inputs, &workload.holes).unwrap();
    let chosen = Combination::of(dag, &cost);
    let same = |a: f64, b: f64| (a - b).abs() <= 1e-9 * b.abs();
    let enumerated = all.iter().any(|plan| {
        let mut latencies = plan.latency_ms.iter().zip(&chosen.latency_ms);
        same(plan.cost_per_second, chosen.cost_per_second) && latencies.all(|(&a, &b)| same(a, b))
    });
    assert!(enumerated, "{label}: not an enumerated plan: {chosen:?}");
    let bounds = Bounds {
        max_latency_ms: vec![None, None],
        groups: vec![(vec![0, 1], bound_ms)],
        dependencies: dependencies.to_vec(),
        choice: vec![None, None],
        cpu_cores: Some(2),
        interval_ms: 10_000.0,
        ..Bounds::default()
    };
    assert_eq!(breach(&bounds, &chosen, all), None, "{label}");
}

/// G3. A node the group's queries share counts once in W_G: both scanned,
/// q0 and q1 read one scan; on 1 core, a bound between Graham's value with
/// the scan once and with it twice admits the shared plan, the cheapest.
#[tokio::test]
async fn g3_a_shared_node_counts_once_in_the_groups_work() {
    let (table, all) = max_and_min(1_000_000.0, 3_000.0).await;
    let scans = &all[0];
    assert_eq!(scans.on_chain, [false, false]);
    let shared = scans
        .node_work_ms
        .values()
        .filter(|(_, readers)| readers.len() == 2)
        .map(|(work, _)| work)
        .sum::<f64>();
    assert!(shared > 1.0, "instance: the scans share a node ({scans:?})");
    let once = scans.graham_ms(&[0, 1], &[], Some(1));
    let twice = once + shared;
    let bound = (once + twice) / 2.0;
    let cheapest = all
        .iter()
        .min_by(|a, b| a.cost_per_second.total_cmp(&b.cost_per_second))
        .unwrap();
    assert_eq!(
        cheapest.on_chain,
        [false, false],
        "instance: the scans are cheapest"
    );
    check_group("shared scan", &table, &all, bound, Some(1)).await;
}

/// G4. The background takes cores from the queries: a chain's ingest and
/// precompute busy cores lower P_eff, so with the same bound the oracle's
/// plan changes with the deployment's cores; the plan follows it.
#[tokio::test]
async fn g4_background_cores_reduce_the_parallelism() {
    let (table, all) = max_and_min(5_000_000.0, 3_333.0).await;
    assert!(
        all.iter().any(|c| c.background_cores > 0.3),
        "instance: a chain plan keeps cores busy ({all:?})"
    );
    let mut values = Vec::new();
    for cores in [1, 2, 4] {
        values.extend(all.iter().map(|c| c.graham_ms(&[0, 1], &[], Some(cores))));
    }
    // Ignoring the background must change the oracle for some bound and
    // core count, or the test does not test it.
    let without_background: Vec<Combination> = all
        .iter()
        .cloned()
        .map(|mut c| {
            c.background_cores = 0.0;
            c
        })
        .collect();
    let bounds = sweep(&values);
    let matters = bounds.iter().any(|&bound| {
        [1, 2, 4].iter().any(|&cores| {
            let b = Bounds {
                max_latency_ms: vec![None, None],
                groups: vec![(vec![0, 1], bound)],
                choice: vec![None, None],
                cpu_cores: Some(cores),
                interval_ms: 10_000.0,
                ..Bounds::default()
            };
            b.cheapest(&all).map(|c| c.on_chain.clone())
                != b.cheapest(&without_background).map(|c| c.on_chain.clone())
        })
    });
    assert!(matters, "instance: the background must matter ({all:?})");
    for cores in [1, 2, 4] {
        for &bound in &bounds {
            check_group(&format!("{cores} cores"), &table, &all, bound, Some(cores)).await;
        }
    }
}

/// G5. Without the deployment's core count, a group bound still holds its
/// critical path (`CP_G <= L_G`, true on any number of cores): bounds
/// between the combinations' CP select the oracle's plan.
#[tokio::test]
async fn g5_without_a_core_count_the_critical_path_is_bounded() {
    let (table, all) = max_and_min(1_000_000.0, 3_000.0).await;
    let values: Vec<f64> = all
        .iter()
        .map(|c| c.critical_path_ms(&[0, 1], &[]))
        .collect();
    for bound in sweep(&values) {
        check_group("no cores", &table, &all, bound, None).await;
    }
}

/// G6. Exclusive alternatives in a group: at most one is requested per
/// round, so the bound must hold whichever runs: W_G and CP_G are each
/// scenario's (one alternative), every scenario bounded (worst case, not
/// weighted by the fractions); the plan is the oracle's for bounds between
/// the combinations' values.
#[tokio::test]
async fn g6_alternatives_count_at_the_slowest_alternative() {
    let table = table(100.0, 1_000_000.0, 3_333.0);
    let alternatives = vec![
        alternative(MAX, "c", 0.5, None),
        alternative(MIN, "c", 0.5, None),
    ];
    let all = combinations_of(&alternatives, &cost_model_1(table.clone(), json!({})));
    let bounds_for = |bound| Bounds {
        max_latency_ms: vec![None, None],
        groups: vec![(vec![0, 1], bound)],
        choice: vec![Some(0), Some(0)],
        cpu_cores: Some(1),
        interval_ms: 10_000.0,
        ..Bounds::default()
    };
    let values: Vec<f64> = all
        .iter()
        .map(|c| {
            bounds_for(0.0)
                .scenarios(&[0, 1])
                .iter()
                .map(|scenario| c.graham_ms(scenario, &[], Some(1)))
                .fold(0.0, f64::max)
        })
        .collect();
    for bound in sweep(&values) {
        let selected = match workload(
            alternatives.clone(),
            json!([{"query_indices": [0, 1], "max_latency_ms": bound}]),
        ) {
            Ok(workload) => planned(&workload, &with_cores(table.clone(), Some(1))).await,
            Err(error) => Err(error),
        };
        assert_matches_oracle(
            &format!("alternatives: group bound {bound} ms"),
            selected,
            &bounds_for(bound),
            &all,
        );
    }
}

/// G7. A dependent requested in a fraction of the rounds counts in full:
/// q1 (`WITH RATE 0.3`) runs after q0 in 0.3 of its rounds, and the group
/// bound must hold in the rounds where it runs, so the oracle (which ignores
/// the fraction) decides. For some bound, q1 counted at 0.3 of its latency
/// and work would change the oracle's plan.
#[tokio::test]
async fn g7_a_dependent_counts_in_full_whatever_its_rate() {
    let table = table(100.0, 1_000_000.0, 3_333.0);
    let (all, dependencies) = binder_and_dependent_combinations(Some(0.3), &table).await;
    let values: Vec<f64> = all
        .iter()
        .map(|c| c.graham_ms(&[0, 1], &dependencies, Some(2)))
        .collect();
    let bounds = sweep(&values);
    // q1 at 0.3: its latency, request and the work only it reaches.
    let weighted: Vec<Combination> = all
        .iter()
        .map(|c| {
            let mut c = c.clone();
            c.latency_ms[1] *= 0.3;
            c.request_ms[1] *= 0.3;
            for (work_ms, readers) in c.node_work_ms.values_mut() {
                if readers.iter().eq([1].iter()) {
                    *work_ms *= 0.3;
                }
            }
            c
        })
        .collect();
    let differs = bounds.iter().any(|&bound| {
        let oracle = |plans: &[Combination]| {
            Bounds {
                max_latency_ms: vec![None, None],
                groups: vec![(vec![0, 1], bound)],
                dependencies: dependencies.clone(),
                choice: vec![None, None],
                cpu_cores: Some(2),
                interval_ms: 10_000.0,
                ..Bounds::default()
            }
            .best_effort(plans)
            .map(|c| c.on_chain.clone())
        };
        oracle(&all) != oracle(&weighted)
    });
    assert!(
        differs,
        "instance: weighting q1 by its rate must change the oracle ({all:?})"
    );
    for bound in bounds {
        let oracle = (&all[..], &dependencies[..]);
        check_binder_and_dependent("rate 0.3 dependent", Some(0.3), &table, oracle, bound).await;
    }
}

// ---------------------------------------------------------------------------
// Per round
// ---------------------------------------------------------------------------

/// R1. Every round fits its interval: `W_round / P_eff <= interval`. With
/// scans of about 12 s of work per 10 s round, the plan for each core
/// count is the oracle's, and planning fails naming
/// `LatencyOverRepeatInterval` when no plan fits.
#[tokio::test]
async fn r1_every_round_fits_its_interval() {
    let table = table(40_000.0, 20_000_000.0, 3_333.0);
    let all = combinations(&[MAX, MIN], &cost_model_1(table.clone(), json!({})));
    let core_counts = [1, 2, 3, 4, 8];
    let unconstrained = all
        .iter()
        .min_by(|a, b| a.cost_per_second.total_cmp(&b.cost_per_second))
        .unwrap();
    let bounds_for = |cores| Bounds {
        max_latency_ms: vec![None, None],
        choice: vec![None, None],
        cpu_cores: Some(cores),
        interval_ms: 10_000.0,
        ..Bounds::default()
    };
    assert!(
        core_counts.iter().any(|&cores| bounds_for(cores)
            .cheapest(&all)
            .map(|c| c.on_chain.clone())
            != Some(unconstrained.on_chain.clone())),
        "instance: the round bound must bind for some core count ({all:?})"
    );
    let workload = workload(
        vec![every(MAX, 10_000, None), every(MIN, 10_000, None)],
        json!([]),
    )
    .unwrap();
    for cores in core_counts {
        assert_matches_oracle(
            &format!("{cores} cores"),
            planned(&workload, &with_cores(table.clone(), Some(cores))).await,
            &bounds_for(cores),
            &all,
        );
    }
}

/// R2. Clocks that tick together: q0 every 10 s and q1 every 20 s (both
/// at phase 0) each fit alone on 2 cores, but at the ticks where both run
/// (every 20 s) their work adds within the shorter interval, 10 s. The
/// plan for each core count is the oracle's (each clock, and both at
/// their coinciding tick), or an error naming `LatencyOverRepeatInterval`.
#[tokio::test]
async fn r2_coinciding_ticks_add_their_rounds_work() {
    let table = table(40_000.0, 20_000_000.0, 3_333.0);
    let entries = vec![every(MAX, 10_000, None), every(MIN, 20_000, None)];
    let all = combinations_of(&entries, &cost_model_1(table.clone(), json!({})));
    let bounds_for = |cores| Bounds {
        max_latency_ms: vec![None, None],
        choice: vec![None, None],
        cpu_cores: Some(cores),
        intervals_ms: vec![10_000.0, 20_000.0],
        ..Bounds::default()
    };
    let separately = |cores: u32| {
        let b = bounds_for(cores);
        all.iter()
            .filter(|c| {
                c.effective_cores(Some(cores)).is_some_and(|p| {
                    p > 0.0
                        && Bounds::within(c.work_ms(&[0]) / p, 10_000.0)
                        && Bounds::within(c.work_ms(&[1]) / p, 20_000.0)
                })
            })
            .min_by(|a, b| a.cost_per_second.total_cmp(&b.cost_per_second))
            .map(|c| c.on_chain.clone())
            != b.cheapest(&all).map(|c| c.on_chain.clone())
    };
    assert!(
        [1, 2, 3, 4].iter().any(|&cores| separately(cores)),
        "instance: the coinciding tick must change the oracle for some core count ({all:?})"
    );
    let workload = workload(entries, json!([])).unwrap();
    for cores in [1, 2, 3, 4] {
        assert_matches_oracle(
            &format!("{cores} cores"),
            planned(&workload, &with_cores(table.clone(), Some(cores))).await,
            &bounds_for(cores),
            &all,
        );
    }
}

/// P1. An operator the data plane splits over threads finishes its
/// query-time work `speedup` times faster than its CPU time: the scan's
/// 30 ms read at speedup 4 takes 7.5 ms, so a 10 ms bound the scan missed
/// is met by it, at the same cost; its CPU still counts in full in a
/// group's work, CP + W = 7.8 + 30.3 ms on one core.
#[tokio::test]
async fn p1_a_parallel_operator_is_faster_not_cheaper() {
    let with_speedup = |cpu_cores: Option<u32>| {
        let mut settings = with_cores(table(100.0, 1_000_000.0, 0.0), cpu_cores);
        settings["measured_operation_costs"]["query_time_speedups"] =
            json!([{"operator": "TimeRange", "speedup": 4.0}]);
        settings
    };
    let (_, all) = single_max().await;
    let scan = &all[0];
    let workload_of =
        |max: Option<f64>, groups: Value| workload(vec![every(MAX, 10_000, max)], groups).unwrap();
    let selected = planned(&workload_of(Some(10.0), json!([])), &with_speedup(None))
        .await
        .unwrap();
    assert!(!selected.query_reads_a_view(0), "the scan meets 10 ms");
    assert!(exceeded_of(&selected).is_empty());
    let latency = scan.latency_ms[0] - 30.0 + 30.0 / 4.0;
    assert!((selected.query_ms(0, "query_execution_ms") - latency).abs() < 1e-6);
    let cost = selected.report["cost_per_second"].as_f64().unwrap();
    assert!((cost - scan.cost_per_second).abs() <= 1e-9 * cost);
    // The scan forced, over a group bound: its CPU is not divided.
    let group = json!([{"query_indices": [0], "max_latency_ms": 1.0}]);
    let forced = planned_with(
        &workload_of(None, group),
        &with_speedup(Some(1)),
        &forcing(&["max"], &[false]),
    )
    .await
    .unwrap();
    let marked = exceeded_of(&forced);
    assert_eq!(marked[0].0, Target::Group(0));
    let graham = latency + scan.latency_ms[0];
    assert!((marked[0].2 - graham).abs() < 1e-6, "{marked:?} {graham}");
}

// ---------------------------------------------------------------------------
// Best effort: targets that cannot all be met
// ---------------------------------------------------------------------------

/// The conflict instance: both scans share one 30 ms read, and a chain
/// answers in about 25 ms (each merged state dear), so a query is faster
/// on its chain but the two together are faster on the shared scan.
async fn conflict() -> (Vec<Value>, Vec<Combination>) {
    let mut table = table(100.0, 1_000_000.0, 0.0);
    for entry in &mut table {
        if entry["operator"] == "SummaryMerge" {
            entry["ns_per_unit"] = json!(720.0);
        }
        // Distinct costs for q0's and q1's chains.
        if entry["operator"] == "SummaryTumblingWindowChain"
            && entry["phase"] == "ingestion_time"
            && entry["exact"] == "Min"
        {
            entry["ns_per_state_emitted"] = json!(1_100_000.0);
        }
    }
    let all = combinations(&[MAX, MIN], &cost_model_1(table.clone(), json!({})));
    (table, all)
}

/// Bounds of the conflict instance: q0's and the group's, on one core.
fn conflict_bounds(q0: Option<f64>, group: f64) -> Bounds {
    Bounds {
        max_latency_ms: vec![q0, None],
        groups: vec![(vec![0, 1], group)],
        choice: vec![None, None],
        cpu_cores: Some(1),
        interval_ms: 10_000.0,
        ..Bounds::default()
    }
}

async fn plan_conflict(table: &[Value], bounds: &Bounds) -> Result<Planned, String> {
    let workload = workload(
        vec![
            every(MAX, 10_000, bounds.max_latency_ms[0]),
            every(MIN, 10_000, None),
        ],
        json!([{"query_indices": [0, 1], "max_latency_ms": bounds.groups[0].1}]),
    )
    .unwrap();
    planned(&workload, &with_cores(table.to_vec(), Some(1))).await
}

/// The least value of `target` over `all`.
fn least(bounds: &Bounds, target: Target, all: &[Combination]) -> f64 {
    all.iter()
        .map(|c| bounds.value(target, c))
        .fold(f64::INFINITY, f64::min)
}

/// B1. An unmeetable bound loosens no other: q0's is half its least, q1's
/// is met only on its chain; both read chains and only q0 is marked.
#[tokio::test]
async fn b1_an_unmeetable_bound_loosens_no_other() {
    let (table, all) = max_and_min(1_000_000.0, 3_000.0).await;
    let (scans, chains) = (&all[0], &all[3]);
    let bounds = Bounds {
        max_latency_ms: vec![
            Some(chains.latency_ms[0] * 0.5),
            Some((chains.latency_ms[1] + scans.latency_ms[1]) / 2.0),
        ],
        choice: vec![None, None],
        interval_ms: 10_000.0,
        ..Bounds::default()
    };
    let workload = workload(
        vec![
            every(MAX, 10_000, bounds.max_latency_ms[0]),
            every(MIN, 10_000, bounds.max_latency_ms[1]),
        ],
        json!([]),
    )
    .unwrap();
    let selected = planned(&workload, &cost_model_1(table, json!({}))).await;
    assert_eq!(bounds.best_effort(&all).unwrap().on_chain, [true, true]);
    assert_eq!(bounds.exceeded(chains).len(), 1);
    assert_matches_oracle("one unmeetable", selected, &bounds, &all);
}

/// B2. Two targets each meetable alone, not together: q0's needs its
/// chain, the group's the shared scan. The plan has the least relative
/// excess, whichever side that falls on as q0's bound tightens.
#[tokio::test]
async fn b2_a_joint_conflict_takes_the_least_relative_excess() {
    let (table, all) = conflict().await;
    let (scan, chain) = (all[0].latency_ms[0], all[1].latency_ms[0]);
    let group = {
        let of = |c: &Combination| conflict_bounds(None, 1.0).value(Target::Group(0), c);
        let others = all[1..].iter().map(of).fold(f64::INFINITY, f64::min);
        assert!(of(&all[0]) < others, "instance: the shared scan ({all:?})");
        of(&all[0]) * 0.9 + others * 0.1
    };
    let mut chosen = BTreeSet::new();
    for share in [0.02, 0.98] {
        let q0 = chain + share * (scan - chain);
        let bounds = conflict_bounds(Some(q0), group);
        assert!(bounds.cheapest(&all).is_none(), "instance: a conflict");
        for (target, bound) in bounds.targets() {
            assert!(least(&bounds, target, &all) < bound, "instance: {target:?}");
        }
        chosen.insert(bounds.best_effort(&all).unwrap().on_chain.clone());
        let selected = plan_conflict(&table, &bounds).await;
        assert_matches_oracle(&format!("q0 within {q0} ms"), selected, &bounds, &all);
    }
    assert_eq!(chosen.len(), 2, "instance: both sides are taken ({all:?})");
}

/// B3. The order the queries are listed in does not matter: B2 with `min`
/// first selects the same plan and marks the same targets.
#[tokio::test]
async fn b3_the_query_order_does_not_matter() {
    let (table, all) = conflict().await;
    let (scan, chain) = (all[0].latency_ms[0], all[1].latency_ms[0]);
    let group = conflict_bounds(None, 1.0).value(Target::Group(0), &all[0]) * 1.01;
    for share in [0.02, 0.98] {
        let q0 = chain + share * (scan - chain);
        let bounds = conflict_bounds(Some(q0), group);
        let forward = plan_conflict(&table, &bounds).await.unwrap();
        let reversed = workload(
            vec![every(MIN, 10_000, None), every(MAX, 10_000, Some(q0))],
            json!([{"query_indices": [1, 0], "max_latency_ms": group}]),
        )
        .unwrap();
        let backward = planned(&reversed, &with_cores(table.clone(), Some(1)))
            .await
            .unwrap();
        let mut reads = on_chain_of(&backward, 2);
        reads.reverse();
        assert_eq!(on_chain_of(&forward, 2), reads, "q0 within {q0} ms");
        let marks = |planned: &Planned, max: usize| -> Vec<(bool, f64)> {
            exceeded_of(planned)
                .into_iter()
                .map(|(target, bound, _)| (target == Target::Query(max), bound))
                .collect()
        };
        assert_eq!(marks(&forward, 0), marks(&backward, 1), "q0 within {q0} ms");
        assert!(!marks(&forward, 0).is_empty());
    }
}

/// B4. Rounds are not best effort: where no plan fits the interval, an
/// unmeetable latency bound beside them does not turn the error into a
/// plan.
#[tokio::test]
async fn b4_rounds_that_cannot_fit_stay_an_error() {
    let table = table(40_000.0, 20_000_000.0, 3_333.0);
    let workload = workload(
        vec![every(MAX, 10_000, Some(1e-3)), every(MIN, 10_000, None)],
        json!([]),
    )
    .unwrap();
    let error = planned(&workload, &with_cores(table, Some(1)))
        .await
        .err()
        .expect("12 s of work does not fit 10 s on one core");
    assert!(error.contains("LatencyOverRepeatInterval"), "{error}");
}

/// B5. A meetable target holds even against an unmeetable one's relaxed
/// bound: the group's least is the shared scan, q0's bound needs its
/// chain, so q0 reads its chain and only the group is marked. One total of
/// excesses would take the shared scan and miss both.
#[tokio::test]
async fn b5_a_meetable_target_holds_against_an_unmeetable_one() {
    let (table, all) = conflict().await;
    let (scan, chain) = (all[0].latency_ms[0], all[1].latency_ms[0]);
    let least_group = conflict_bounds(None, 1.0).value(Target::Group(0), &all[0]);
    let q0 = chain + 0.98 * (scan - chain);
    let bounds = conflict_bounds(Some(q0), least_group * 0.5);
    let expected = bounds.best_effort(&all).unwrap();
    assert!(expected.on_chain[0], "instance: q0 on its chain");
    let total = |c: &Combination| {
        bounds.excess(Target::Query(0), q0, c) + bounds.excess(Target::Group(0), least_group, c)
    };
    assert!(
        total(&all[0]) < total(expected),
        "instance: one total would take the shared scan ({all:?})"
    );
    let selected = plan_conflict(&table, &bounds).await;
    assert_matches_oracle("group unmeetable", selected, &bounds, &all);
}

/// B6. The order when the limits conflict: the summed excess over the
/// meetable targets, then over the unmeetable ones, then cost. Over a grid
/// of q0's, q1's and the group's bounds every plan is the oracle's, at the
/// oracle's cost; the grid holds cases that would be planned otherwise with
/// the unmeetable targets first, and with the cost before them.
#[tokio::test]
async fn b6_excesses_come_before_cost_and_the_meetable_ones_first() {
    let (table, all) = conflict().await;
    let (scans, chains) = (&all[0], &all[3]);
    let between = |q: usize, share: f64| {
        chains.latency_ms[q] + share * (scans.latency_ms[q] - chains.latency_ms[q])
    };
    let least_group = least(&conflict_bounds(None, 1.0), Target::Group(0), &all);
    let (mut meetable_first, mut cost_last) = (0, 0);
    for q0 in [0.5 * chains.latency_ms[0], between(0, 0.1), between(0, 0.9)] {
        for q1 in [0.5 * chains.latency_ms[1], between(1, 0.1), between(1, 0.9)] {
            for group in [0.5 * least_group, 1.01 * least_group] {
                let bounds = Bounds {
                    max_latency_ms: vec![Some(q0), Some(q1)],
                    ..conflict_bounds(None, group)
                };
                // Per combination: its excess over the meetable targets and
                // over the unmeetable ones, and its cost.
                let sums: Vec<(f64, f64, f64)> = all
                    .iter()
                    .map(|c| {
                        let mut sums = (0.0, 0.0, c.cost_per_second);
                        for (target, bound) in bounds.targets() {
                            let least = least(&bounds, target, &all);
                            match Bounds::within(least, bound) {
                                true => sums.0 += bounds.excess(target, bound, c),
                                false => sums.1 += bounds.excess(target, least, c),
                            }
                        }
                        sums
                    })
                    .collect();
                let expected = bounds.best_effort(&all).unwrap();
                let at = all
                    .iter()
                    .position(|c| c.on_chain == expected.on_chain)
                    .unwrap();
                let (meetable, unmeetable, cost) = sums[at];
                if meetable.max(unmeetable) > 1e-3 {
                    meetable_first += usize::from(sums.iter().any(|s| s.1 < unmeetable - 1e-3));
                    cost_last += usize::from(sums.iter().any(|s| {
                        (s.0 - meetable).abs() < 1e-9 && s.1 > unmeetable + 1e-3 && s.2 < cost
                    }));
                }
                let workload = workload(
                    vec![every(MAX, 10_000, Some(q0)), every(MIN, 10_000, Some(q1))],
                    json!([{"query_indices": [0, 1], "max_latency_ms": group}]),
                )
                .unwrap();
                let selected = planned(&workload, &with_cores(table.clone(), Some(1))).await;
                let planned_cost = selected
                    .as_ref()
                    .map(|planned| planned.report["cost_per_second"].as_f64().unwrap());
                let label = format!("q0 {q0}, q1 {q1}, group {group}: {sums:?}");
                assert!(
                    (planned_cost.unwrap() - cost).abs() <= 1e-9 * cost,
                    "{label}"
                );
                assert_matches_oracle(&label, selected, &bounds, &all);
            }
        }
    }
    assert!(meetable_first > 0, "instance: the meetable targets decide");
    assert!(cost_last > 0, "instance: the unmeetable targets decide");
}

// ---------------------------------------------------------------------------
// Regressions
// ---------------------------------------------------------------------------

/// X1. Without latency bounds and without the core count, cost model 1's
/// plan is the oracle's cheapest combination (the bounds' rows add
/// nothing when there are none).
#[tokio::test]
async fn x1_without_bounds_the_plan_is_the_cheapest() {
    let (table, all) = max_and_min(1_000_000.0, 3_000.0).await;
    let workload = workload(
        vec![every(MAX, 10_000, None), every(MIN, 10_000, None)],
        json!([]),
    )
    .unwrap();
    let selected = planned(&workload, &cost_model_1(table, json!({})))
        .await
        .unwrap();
    let cheapest = all
        .iter()
        .min_by(|a, b| a.cost_per_second.total_cmp(&b.cost_per_second))
        .unwrap();
    assert_eq!(on_chain_of(&selected, 2), cheapest.on_chain);
}

/// X8. Equal queries share a plan only where their latency targets allow
/// it: the same query every 10 s without a bound and every 20 s in a group
/// within 15 ms. An exact aggregate takes 30 ms; a summary built at query
/// time costs 1.5 times as much and takes 11.3 ms. Only the second query
/// needs it: 5.25 cost/s, and 6.75 were both to read it.
#[tokio::test]
async fn x8_equal_queries_with_different_bounds_may_differ() {
    let mut excluded = single_level();
    excluded.push(json!({"operator": "SummaryTumblingWindowChain"}));
    excluded.push(json!({"operator": "Scan", "timing": "ingestion_time"}));
    let capabilities = DeploymentCapabilities {
        raw_data_retained: true,
        excluded_candidates: serde_json::from_value(Value::Array(excluded)).unwrap(),
        ..Default::default()
    };
    let mut table = table(0.0, 1.0, 0.0);
    for entry in &mut table {
        if entry["phase"] == "query_time" && entry["operator"] == "Aggregate" {
            entry["ns_per_unit"] = json!(100.0);
        }
        if entry["phase"] == "query_time" && entry["operator"] == "SummaryAgg" {
            entry["ns_per_unit"] = json!(150.0);
        }
    }
    let mut settings = cost_model_1(table, json!({}));
    settings["measured_operation_costs"]["query_time_speedups"] =
        json!([{"operator": "SummaryAgg", "speedup": 4.0}]);
    let plan = |q0: Option<f64>, q1: Option<f64>| {
        let groups: Vec<Value> = [q0, q1]
            .iter()
            .enumerate()
            .filter_map(|(q, &ms)| Some(json!({"query_indices": [q], "max_latency_ms": ms?})))
            .collect();
        let workload = workload(
            vec![every(MAX, 10_000, None), every(MAX, 20_000, None)],
            Value::Array(groups),
        )
        .unwrap();
        let (settings, capabilities) = (settings.clone(), capabilities.clone());
        async move {
            let selected = planned_with(&workload, &settings, &capabilities)
                .await
                .unwrap();
            let cost = selected.report["cost_per_second"].as_f64().unwrap();
            let ms = [0, 1].map(|q| selected.query_ms(q, "query_execution_ms"));
            (cost, ms)
        }
    };
    let both = plan(Some(15.0), Some(15.0)).await;
    let one = plan(None, Some(15.0)).await;
    assert!(one.1[1] <= 15.0 && one.1[0] > 15.0, "{one:?}");
    assert!(one.0 < both.0, "{one:?} {both:?}");
}

/// X5. A store's background cores are those of the rows its selected
/// readers read back. `min` reads 5 minutes of raw rows kept at ingestion
/// time (0.3 cores); `max` an hour earlier could read them too (65 minutes,
/// 3.9 cores) but is cheaper on its chain. The plan fits one core; counted
/// at the 65 minutes the store may have to keep, no plan would.
#[tokio::test]
async fn x5_a_store_counts_the_cores_of_the_retention_it_needs() {
    let mut workload = workload(
        vec![
            every(MIN, 10_000, None),
            every("max_over_time(m[5m] offset 1h)", 10_000, None),
        ],
        json!([]),
    )
    .unwrap();
    // The 65 minutes of rows a store read by both would keep.
    let data = workload.data_workload.as_mut().unwrap();
    data.sources.get_mut("m").unwrap().rows_held = Some(86_400_000);
    let mut excluded = single_level();
    excluded.push(json!({"operator": "Scan", "timing": "query_time"}));
    excluded.push(json!({"summary_family": {"exact": "Min"}}));
    // Shifted rows kept at ingestion time would read the store whole.
    excluded.push(json!({"operator": "TimeShift", "timing": "ingestion_time"}));
    let capabilities = DeploymentCapabilities {
        raw_data_retained: true,
        excluded_candidates: serde_json::from_value(Value::Array(excluded)).unwrap(),
        ..Default::default()
    };
    // Reading the rows back costs nothing, so only their upkeep differs.
    let mut table = table(0.0, 1_000.0, 0.0);
    for entry in &mut table {
        if entry["operator"] == "Scan" && entry["phase"] == "ingestion_time" {
            entry["ns_per_unit"] = json!(1_000.0);
        }
    }
    let settings = with_cores(table, Some(1));
    let selected = planned_with(&workload, &settings, &capabilities)
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    let nodes = selected.report["predicted_usage"]["per_node"]
        .as_array()
        .unwrap();
    let store_cores: Vec<f64> = nodes
        .iter()
        .filter(|node| node["operator"] == "Scan" && node["cost_per_second"] != 0.0)
        .map(|node| node["cpu_core_seconds_per_second"].as_f64().unwrap())
        .collect();
    assert!(
        store_cores.len() == 1 && (store_cores[0] - 0.3).abs() < 1e-9,
        "{store_cores:?}"
    );
}

/// X7. Background cores slow a group's work, not its critical path. `max`
/// within 15 ms needs its chain, 0.1 of the one core; `min` alone in a group
/// scans in 60.3 ms, so the group takes 60.3 + 60.3 / 0.9 = 127.3 ms. A bound
/// 2 % above that keeps the scan (106.3 cost/s). Dividing the critical path
/// by the free cores too would count 134.0 ms and move `min` to its chain
/// (200.5).
#[tokio::test]
async fn x7_background_cores_do_not_slow_the_critical_path() {
    let (table, all) = max_and_min(1_000_000.0, 100.0).await;
    let expected = &all[1];
    let group = expected.graham_ms(&[1], &[], Some(1));
    assert!((127.0..128.0).contains(&group), "instance: {group} ms");
    let workload = workload(
        vec![every(MAX, 10_000, Some(15.0)), every(MIN, 10_000, None)],
        json!([{"query_indices": [1], "max_latency_ms": group * 1.02}]),
    )
    .unwrap();
    let selected = planned(&workload, &with_cores(table, Some(1)))
        .await
        .unwrap();
    assert_eq!(on_chain_of(&selected, 2), [true, false]);
    assert!(exceeded_of(&selected).is_empty());
}

/// X9. The same input gives the same plan and report, also where the limits
/// conflict and the least excess is found to a tolerance, which the report
/// states.
#[tokio::test]
async fn x9_the_same_input_gives_the_same_plan() {
    let (table, all) = conflict().await;
    let (scan, chain) = (all[0].latency_ms[0], all[1].latency_ms[0]);
    let least_group = least(&conflict_bounds(None, 1.0), Target::Group(0), &all);
    let bounds = conflict_bounds(Some(chain + 0.5 * (scan - chain)), least_group * 1.01);
    assert!(bounds.cheapest(&all).is_none(), "instance: a conflict");
    let first = plan_conflict(&table, &bounds).await.unwrap();
    for _ in 0..3 {
        let again = plan_conflict(&table, &bounds).await.unwrap();
        assert_eq!(
            serde_json::to_value(&again.plan).unwrap(),
            serde_json::to_value(&first.plan).unwrap()
        );
        assert_eq!(again.report, first.report);
    }
}

/// R2. A store some reader could read whole counts the background cores of
/// what its selected readers read. `min` reads back 5 minutes of raw rows
/// and `max` 65 minutes (an hour earlier): 3.9 cores, though a shifted copy
/// at ingestion time, which nothing selects, could read the whole day. The
/// plan is the same on 4 cores, on 100 and without a stated count; on 3 no
/// round fits. So too without such a copy, where the store's cores follow the
/// retention it is given.
#[tokio::test]
async fn r2_a_store_is_not_charged_for_readers_it_does_not_have() {
    for copy_at_ingestion in [true, false] {
        let planned_on = |cores: Option<u32>| {
            let mut workload = workload(
                vec![
                    every(MIN, 10_000, None),
                    every("max_over_time(m[5m] offset 1h)", 10_000, None),
                ],
                json!([]),
            )
            .unwrap();
            let data = workload.data_workload.as_mut().unwrap();
            data.sources.get_mut("m").unwrap().rows_held = Some(86_400_000);
            let mut excluded = vec![
                json!({"operator": "Scan", "timing": "query_time"}),
                json!({"operator": "SummaryTumblingWindowChain"}),
                json!({"operator": "SummaryAgg"}),
            ];
            if !copy_at_ingestion {
                excluded.push(json!({"operator": "TimeShift", "timing": "ingestion_time"}));
            }
            let capabilities = DeploymentCapabilities {
                raw_data_retained: true,
                excluded_candidates: serde_json::from_value(Value::Array(excluded)).unwrap(),
                ..Default::default()
            };
            let mut table = table(0.0, 1_000.0, 0.0);
            for entry in &mut table {
                if entry["operator"] == "Scan" && entry["phase"] == "ingestion_time" {
                    entry["ns_per_unit"] = json!(1_000.0);
                }
            }
            table.push(
                json!({"operator": "TimeShift", "phase": "ingestion_time", "ns_per_unit": 1e9}),
            );
            async move { planned_with(&workload, &with_cores(table, cores), &capabilities).await }
        };
        let free = planned_on(None).await.unwrap();
        let cores = free.report["predicted_usage"]["cpu_core_seconds_per_second"]
            .as_f64()
            .unwrap();
        assert!((3.9..4.0).contains(&cores), "instance: {cores} cores");
        for enough in [4, 100] {
            let planned = planned_on(Some(enough))
                .await
                .unwrap_or_else(|error| panic!("{enough} cores: {error}"));
            assert_eq!(planned.report, free.report, "{enough} cores");
        }
        let error = planned_on(Some(3))
            .await
            .err()
            .expect("3 cores are too few");
        assert!(error.contains("LatencyOverRepeatInterval"), "{error}");
    }
}

/// Plan `workload` through `run_planning`: the selected plan's nodes and how
/// many solves the selection took.
fn selection_of(workload: &asap_planner::PlanningWorkload, settings: &Value) -> (Value, usize) {
    selection_without(workload, settings, single_level())
}

/// [`selection_of`] without the candidates `excluded`.
fn selection_without(
    workload: &asap_planner::PlanningWorkload,
    settings: &Value,
    excluded: Vec<Value>,
) -> (Value, usize) {
    let settings: CostInputs = serde_json::from_value(settings.clone()).unwrap();
    let capabilities = DeploymentCapabilities {
        raw_data_retained: true,
        excluded_candidates: serde_json::from_value(Value::Array(excluded)).unwrap(),
        ..Default::default()
    };
    let models = PlanningModels::builtin()
        .with_cost_inputs(&settings)
        .with_deployment_capabilities(&capabilities);
    let entries: Vec<_> = workload.query_workload.entries().collect();
    let data = workload.data_workload.clone().unwrap();
    let roots = lower_promql_roots(workload).unwrap();
    let groups = &workload.query_workload.group_latency_bounds;
    let search = PlanSearchSettings::default();
    let run = run_planning(roots, &entries, groups, &data, models, search).unwrap();
    let (plan, selection) = run.selection.expect("a plan is selected");
    (
        serde_json::to_value(&plan.nodes).unwrap(),
        selection.milp_solve_count,
    )
}

/// R1. A group may hold a query with a scalar root, which no plan reads
/// anything for: the group's bound holds the other query as alone. (Such a
/// query is planned and not yet installed, so the plan is read off
/// `run_planning`.)
#[tokio::test]
async fn r1_a_group_may_hold_a_scalar_query() {
    let chains = |queries: &[&str], bound: f64| {
        let entries = queries.iter().map(|q| every(q, 10_000, None)).collect();
        let group: Vec<usize> = (0..queries.len()).collect();
        let groups = json!([{"query_indices": group, "max_latency_ms": bound}]);
        let workload = workload(entries, groups).unwrap();
        let settings = with_cores(table(100.0, 1_000_000.0, 0.0), Some(1));
        let (nodes, _) = selection_of(&workload, &settings);
        let chains = nodes.as_array().unwrap().iter().filter(|node| {
            !node["payload"]["ASAP"]["SummaryTumblingWindowChain"].is_null()
                && node["output_state"]["timing"] == "ingestion_time"
        });
        chains.count()
    };
    for (bound, expected) in [(1.0, 1), (1_000.0, 0)] {
        assert_eq!(chains(&[MAX], bound), expected, "alone within {bound} ms");
        assert_eq!(chains(&[MAX, "42"], bound), expected, "within {bound} ms");
    }
}

/// R7. A range request's work is every step's, however many threads run
/// them: 61 steps of 30.3 ms are 1,848.3 core-ms. On one core the request
/// takes 30.3 ms with 61 threads and its group 30.3 + 1,848.3 ms, as long as
/// the work lasts; with one thread 1,848.3 + 1,848.3.
#[tokio::test]
async fn r7_a_range_request_s_work_is_every_step_s() {
    for (threads, path) in [(1, 1_848.3), (4, 484.8), (61, 30.3)] {
        let mut query = every(MAX, 60_000, None);
        query["range_evaluation"] = json!({"step_ms": 60_000, "span_ms": 3_600_000});
        let group = json!([{"query_indices": [0], "max_latency_ms": 1e-3}]);
        let workload = workload(vec![query], group).unwrap();
        let settings = cost_model_1(
            table(100.0, 1_000_000.0, 0.0),
            json!({"cpu_cores": 1, "query_threads": threads}),
        );
        let scan = planned_with(&workload, &settings, &forcing(&["max"], &[false]))
            .await
            .unwrap();
        assert!((scan.query_ms(0, "query_execution_ms") - path).abs() < 1e-6);
        let marked = exceeded_of(&scan);
        assert!(
            (marked[0].2 - path - 1_848.3).abs() < 1e-6,
            "{threads} threads: {marked:?}"
        );
    }
}

/// The settings of R5: one core, a time range split over threads so
/// that a group's latency is mostly work, and `merge_ns` per merged state.
fn near_tie(state_ns: f64, merge_ns: f64) -> Value {
    let mut table = table(100.0, state_ns, 0.0);
    for entry in &mut table {
        if entry["operator"] == "SummaryMerge" {
            entry["ns_per_unit"] = json!(merge_ns);
        }
    }
    let mut settings = with_cores(table, Some(1));
    settings["measured_operation_costs"]["query_time_speedups"] =
        json!([{"operator": "TimeRange", "speedup": 4.0}]);
    settings
}

/// `merge_ns` at which `max` alone in a group takes 0.03 % longer on its
/// cheaper chain than on its scan, and the scan's time there, ms.
async fn chain_just_slower(state_ns: f64) -> (f64, f64) {
    let on = |chain: bool, merge_ns: f64| async move {
        let group = json!([{"query_indices": [0], "max_latency_ms": 1e-3}]);
        let workload = workload(vec![every(MAX, 10_000, None)], group).unwrap();
        let settings = near_tie(state_ns, merge_ns);
        let planned = planned_with(&workload, &settings, &forcing(&["max"], &[chain])).await;
        exceeded_of(&planned.unwrap())[0].2
    };
    let scan = on(false, 500.0).await;
    let (low, high) = (on(true, 400.0).await, on(true, 700.0).await);
    (400.0 + (scan * 1.0003 - low) / (high - low) * 300.0, scan)
}

/// `max` in a group within `bound` ms beside `other` over `n`, planned with
/// `min` at query time only.
async fn beside(settings: &Value, bound: f64, other: Value) -> Planned {
    let group = json!([{"query_indices": [0], "max_latency_ms": bound}]);
    let entries = vec![every(MAX, 10_000, None), other];
    let mut workload = workload(entries, group).unwrap();
    let sources = &mut workload.data_workload.as_mut().unwrap().sources;
    sources.insert("n".into(), sources["m"].clone());
    let mut excluded = single_level();
    excluded.push(json!({"summary_family": {"exact": "Min"}, "timing": "ingestion_time"}));
    let capabilities = DeploymentCapabilities {
        raw_data_retained: true,
        excluded_candidates: serde_json::from_value(Value::Array(excluded)).unwrap(),
        ..Default::default()
    };
    planned_with(&workload, settings, &capabilities)
        .await
        .unwrap_or_else(|error| panic!("{error}"))
}

/// R5. A target counts as one no plan meets only when none does. `max` alone
/// in a group takes 38.1 ms on its scan and 0.03 % more on its cheaper
/// chain; the bound lies between them, nearer than a least latency is found
/// to. The scan is selected, also beside a query whose own bound no plan
/// meets.
#[tokio::test]
async fn r5_a_target_some_plan_meets_is_met() {
    for state_ns in [2_000.0, 4_000.0, 6_000.0, 8_000.0] {
        let (merge_ns, scan) = chain_just_slower(state_ns).await;
        let settings = near_tie(state_ns, merge_ns);
        for unmeetable in [None, Some(1e-3)] {
            let other = every("min_over_time(n[1m])", 10_000, unmeetable);
            let planned = beside(&settings, scan * 1.0001, other).await;
            assert!(!planned.query_reads_a_view(0), "{state_ns} {unmeetable:?}");
            let marked: Vec<Target> = exceeded_of(&planned).iter().map(|m| m.0).collect();
            let expected: Vec<Target> = unmeetable.iter().map(|_| Target::Query(1)).collect();
            assert_eq!(marked, expected, "{state_ns}");
        }
    }
}

/// R6. The tolerance on targets no plan meets is not for the others. No plan
/// meets `min`'s own bound; its chain comes closest, but keeps cores busy that
/// `max`'s group needs: with it the group is 0.02 % over its bound, without it
/// within. The group's bound can be met, so it holds and `min` is scanned.
#[tokio::test]
async fn r6_a_target_some_plan_meets_holds_in_a_conflict() {
    let cores = Some(4);
    for state_ns in [500_000.0, 1_000_000.0, 2_000_000.0] {
        let (table, all) = max_and_min(state_ns, 20.0).await;
        let group = |on_chain: [bool; 2]| {
            let c = all.iter().find(|c| c.on_chain == on_chain).unwrap();
            c.graham_ms(&[0], &[], cores)
        };
        let bound = group([true, true]) / 1.0002;
        assert!(group([true, false]) < bound, "instance: {state_ns}");
        let bounds = Bounds {
            max_latency_ms: vec![None, Some(1e-3)],
            groups: vec![(vec![0], bound)],
            choice: vec![None; 2],
            cpu_cores: cores,
            interval_ms: 10_000.0,
            ..Bounds::default()
        };
        let entries = vec![every(MAX, 10_000, None), every(MIN, 10_000, Some(1e-3))];
        let groups = json!([{"query_indices": [0], "max_latency_ms": bound}]);
        let workload = workload(entries, groups).unwrap();
        let planned = planned(&workload, &with_cores(table, cores)).await;
        assert_matches_oracle(&format!("{state_ns}"), planned, &bounds, &all);
    }
}

/// `max` over `m` and over `n`, each within `bounds[q]` ms, where its cheaper
/// chain takes `slower` longer than its scan, relative: the plan and the scan's
/// time, ms.
async fn two_chains_slower_by(slower: f64, bounds: [f64; 2]) -> (Planned, f64) {
    let plan = |merge_ns: f64, bounds: [f64; 2], chain: Option<bool>| async move {
        let queries = [MAX.to_string(), MAX.replace("(m[", "(n[")];
        let entries = queries.iter().zip(bounds);
        let entries = entries.map(|(query, bound)| every(query, 10_000, Some(bound)));
        let mut workload = workload(entries.collect(), json!([])).unwrap();
        let sources = &mut workload.data_workload.as_mut().unwrap().sources;
        sources.insert("n".into(), sources["m"].clone());
        let mut settings = near_tie(1_000.0, merge_ns);
        settings["data_plane_execution"] = json!({});
        let capabilities = match chain {
            Some(chain) => forcing(&["max"], &[chain]),
            None => forcing(&[], &[]),
        };
        let planned = planned_with(&workload, &settings, &capabilities).await;
        planned.unwrap_or_else(|error| panic!("{error}"))
    };
    let of = |planned: &Planned| planned.query_ms(0, "query_execution_ms");
    let scan = of(&plan(500.0, [1e-3; 2], Some(false)).await);
    let low = of(&plan(100.0, [1e-3; 2], Some(true)).await);
    let high = of(&plan(700.0, [1e-3; 2], Some(true)).await);
    let merge_ns = 100.0 + (scan * (1.0 + slower) - low) / (high - low) * 600.0;
    (plan(merge_ns, bounds, None).await, scan)
}

/// A1. A target no plan meets may be as far above its least as allowed, for a
/// cheaper plan, and no further. Each one by itself: two queries that both use
/// nine tenths of it do, together more than one may. Both stay marked, against
/// the limit stated.
#[tokio::test]
async fn a1_a_target_no_plan_meets_may_be_a_little_above_its_least() {
    let allowed = asap_cost::ALLOWED_ABOVE_LEAST_LATENCY;
    // The least is found to 0.05 %, and the limit is that much lower.
    let surely = (1.0 + allowed) / 1.0005 - 1.0;
    for (slower, chains) in [
        (0.5 * surely, true),
        (0.9 * surely, true),
        (1.1 * allowed, false),
    ] {
        let (planned, scan) = two_chains_slower_by(slower, [1e-3; 2]).await;
        let marked = exceeded_of(&planned);
        assert_eq!(marked.len(), 2, "{marked:?}");
        for query in 0..2 {
            assert_eq!(planned.query_reads_a_view(query), chains, "{slower}");
            assert_eq!(marked[query].1, 1e-3, "the limit stated");
            let most = scan * (1.0 + allowed) * (1.0 + 1e-9);
            assert!(marked[query].2 <= most, "{marked:?}, scan {scan}");
        }
    }
}

/// A2. A target some plan meets is met, also where the cheaper plan misses it by
/// less than is allowed above a least, and where another target no plan meets
/// makes use of that.
#[tokio::test]
async fn a2_the_allowance_is_never_used_for_a_target_that_can_be_met() {
    let slower = 0.5 * asap_cost::ALLOWED_ABOVE_LEAST_LATENCY;
    let (_, scan) = two_chains_slower_by(slower, [1e-3; 2]).await;
    let between = scan * (1.0 + 0.5 * slower);
    for other in [1e-3, 1e6] {
        let (planned, _) = two_chains_slower_by(slower, [between, other]).await;
        assert!(!planned.query_reads_a_view(0), "its scan meets the target");
        assert!(planned.query_reads_a_view(1), "the cheaper chain");
        assert_eq!(exceeded_of(&planned).len(), usize::from(other < 1.0));
    }
}

/// A3. Two groups over their limits that clash by less than 0.1 %: `max` alone in
/// one is fastest on its chain, whose upkeep takes 0.07 % of the two cores from
/// `min` alone in the other. One plan has both within what is allowed above their
/// least, so the search ends there and does not weigh one against the other. On a
/// large workload that took minutes.
#[tokio::test]
async fn a3_a_tiny_clash_of_two_groups_is_no_conflict() {
    let settings = with_cores(table(100.0, 40_000.0, 0.0), Some(2));
    let mut excluded = single_level();
    excluded.push(json!({"summary_family": {"exact": "Min"}, "timing": "ingestion_time"}));
    let capabilities = DeploymentCapabilities {
        raw_data_retained: true,
        excluded_candidates: serde_json::from_value(Value::Array(excluded.clone())).unwrap(),
        ..Default::default()
    };
    let within = |groups: &[usize]| {
        let group = |query: &usize| json!({"query_indices": [query], "max_latency_ms": 1e-3});
        let groups = Value::Array(groups.iter().map(group).collect());
        let entries = vec![every(MAX, 10_000, None), every(MIN, 10_000, None)];
        workload(entries, groups).unwrap()
    };
    let mut values = Vec::new();
    for groups in [&[0][..], &[1], &[0, 1]] {
        let planned = planned_with(&within(groups), &settings, &capabilities).await;
        let marked = exceeded_of(&planned.unwrap());
        values.extend(marked.iter().map(|target| target.2));
    }
    let [least_max, least_min, max, min] = values[..] else {
        panic!("{values:?}")
    };
    assert!((max / least_max - 1.0).abs() < 1e-9, "{max} {least_max}");
    let clash = min / least_min - 1.0;
    assert!((5e-4..1e-3).contains(&clash), "instance: {clash}");
    let (_, solves) = selection_without(&within(&[0, 1]), &settings, excluded);
    assert!(solves <= 6, "{solves} solves");
}

/// R3. Limits well below a millisecond take as few solves as larger ones: a
/// group of 0.42 ms over two chains that keep 1 of 56 cores busy, its bound
/// halfway between its latency with that core and without. It took over 600
/// solves when the rows were held to a tolerance in milliseconds.
#[tokio::test]
async fn r3_small_limits_take_few_solves() {
    for cores in [4, 16, 56] {
        for merge_ns in [10.0, 100.0] {
            let mut table = table(100.0, 5_000_000.0, 3_333.0);
            for entry in &mut table {
                if entry["operator"] == "SummaryMerge" {
                    entry["ns_per_unit"] = json!(merge_ns);
                }
            }
            let all = combinations(&[MAX, MIN], &cost_model_1(table.clone(), json!({})));
            let mut idle = all[3].clone();
            idle.background_cores = 0.0;
            let group = |c: &Combination| c.graham_ms(&[0, 1], &[], Some(cores));
            let bound = 0.5 * (group(&idle) + group(&all[3]));
            let entries = vec![every(MAX, 10_000, None), every(MIN, 10_000, None)];
            let groups = json!([{"query_indices": [0, 1], "max_latency_ms": bound}]);
            let workload = workload(entries, groups).unwrap();
            let settings = with_cores(table, Some(cores));
            let (_, solves) = selection_of(&workload, &settings);
            assert!(solves <= 20, "{cores} cores, {bound} ms: {solves} solves");
            let planned = planned(&workload, &settings).await.unwrap();
            let marked = exceeded_of(&planned);
            let least = all.iter().map(group).fold(f64::INFINITY, f64::min);
            assert!((marked[0].2 - least).abs() <= 1e-3 * least, "{marked:?}");
        }
    }
}

/// R8. Decoding arriving samples keeps every core busy: a round does not fit
/// and a group never finishes, and the error says why. A query's own bound
/// does not depend on free cores, so without a clock it is planned as ever.
#[tokio::test]
async fn r8_no_free_core_is_named() {
    for decode_ns in [1e6, 2e6] {
        for (clock, group) in [(true, true), (true, false), (false, true), (false, false)] {
            for bound in [1e-3, 1e6] {
                let mut query = every(MAX, 10_000, (!group).then_some(bound));
                if !clock {
                    query["demand"] = json!({"estimated_rate":
                        {"expected_rate": 0.1, "observed_at": null, "valid_for": null}});
                }
                let groups = match group {
                    true => json!([{"query_indices": [0], "max_latency_ms": bound}]),
                    false => json!([]),
                };
                let workload = workload(vec![query], groups).unwrap();
                let mut settings = with_cores(table(100.0, 1_000_000.0, 0.0), Some(1));
                settings["measured_operation_costs"]["ns_per_ingested_sample"] = json!(decode_ns);
                let planned = planned(&workload, &settings).await;
                let label = format!("{decode_ns} clock {clock} group {group} {bound}");
                let cause = match (clock, group) {
                    (true, _) => "LatencyOverRepeatInterval",
                    (false, true) => "LatencyBoundExceeded",
                    (false, false) => {
                        let planned = planned.unwrap_or_else(|error| panic!("{label}: {error}"));
                        let marked = exceeded_of(&planned).len();
                        assert_eq!(marked, usize::from(bound < 1.0), "{label}");
                        continue;
                    }
                };
                let error = planned.err().unwrap_or_else(|| panic!("{label}: planned"));
                assert!(error.contains(cause), "{label}: {error}");
                let decoding = "decoding arriving samples alone keeps";
                assert!(error.contains(decoding), "{label}: {error}");
            }
        }
    }
}

/// What is wrong with `chosen` for `bounds`, by enumeration over `all`:
///
/// - where some plan meets every target, the choice is the cheapest that does;
/// - targets some plan meets together hold, whatever the others do;
/// - each target no plan meets may be [`asap_cost::ALLOWED_ABOVE_LEAST_LATENCY`]
///   above its own least. Within that the cheapest plan counts; where no plan has
///   all of them within it, the least sum of excesses over it.
///
/// The search finds a least to 0.05 %, so its limit may be that much lower.
fn breach(bounds: &Bounds, chosen: &Combination, all: &[Combination]) -> Option<String> {
    let (allowed, precision) = (asap_cost::ALLOWED_ABOVE_LEAST_LATENCY, 5e-4);
    let tolerance = 2.0 * precision;
    let lowest = (1.0 + allowed) / (1.0 + precision) * (1.0 - 1e-9) - 1.0;
    let rounds_only = Bounds {
        max_latency_ms: Vec::new(),
        groups: Vec::new(),
        ..bounds.clone()
    };
    let fitting: Vec<&Combination> = all.iter().filter(|c| rounds_only.feasible(c)).collect();
    if !rounds_only.feasible(chosen) {
        return Some("a round does not fit".into());
    }
    if let Some(cheapest) = bounds.cheapest(all) {
        let (least, cost) = (cheapest.cost_per_second, chosen.cost_per_second);
        let cheaper = !bounds.feasible(chosen) || cost > least * (1.0 + 1e-6);
        return cheaper.then(|| format!("{:?} meets every target at {least}", cheapest.on_chain));
    }
    // The summed excess over the targets some plan meets, and of each other one
    // over `allowed` above its least.
    let least = |target| {
        let values = fitting.iter().map(|c| bounds.value(target, c));
        values.fold(f64::INFINITY, f64::min)
    };
    let targets = bounds.targets().into_iter();
    let targets: Vec<_> = targets.map(|(t, bound)| (t, bound, least(t))).collect();
    let sums = |c: &Combination, allowed: f64| {
        let (mut meetable, mut unmeetable) = (0.0, 0.0);
        for &(target, bound, least) in &targets {
            if Bounds::within(least, bound) {
                meetable += bounds.excess(target, bound, c);
            } else {
                unmeetable += bounds.excess(target, least * (1.0 + allowed), c);
            }
        }
        (meetable, unmeetable)
    };
    let of_chosen = sums(chosen, allowed * (1.0 + 1e-9));
    let best = fitting
        .iter()
        .min_by(|a, b| {
            let ((ma, ua), (mb, ub)) = (sums(a, lowest), sums(b, lowest));
            let cost = a.cost_per_second.total_cmp(&b.cost_per_second);
            ma.total_cmp(&mb).then(ua.total_cmp(&ub)).then(cost)
        })
        .unwrap();
    let of_best = sums(best, lowest);
    let unmeetable_count = bounds.targets().len() as f64;
    let what = if of_best.0 == 0.0 && of_chosen.0 > 0.0 {
        "targets that can be met together are not"
    } else if of_chosen.0 > of_best.0 + tolerance * (1.0 + of_best.0) {
        "the summed excess is not the least"
    } else if of_chosen.1 > of_best.1 + tolerance * (unmeetable_count + of_best.1) {
        "the targets no plan meets are further above their least than allowed"
    } else if of_chosen.0 >= of_best.0
        && of_chosen.1 >= of_best.1
        && chosen.cost_per_second > best.cost_per_second * (1.0 + 1e-6)
    {
        "a plan as close costs less"
    } else {
        return None;
    };
    Some(format!(
        "{what}: {:?} {of_chosen:?} cost {}, oracle {:?} {of_best:?} cost {}",
        chosen.on_chain, chosen.cost_per_second, best.on_chain, best.cost_per_second
    ))
}

/// `max`, `min` and `sum` over ranges of `m`, with their costs and targets.
#[derive(Debug, Clone)]
pub(crate) struct ThreeQueries {
    /// Per query, its label matcher, if one: `{a="x"}` keeps one of 20 values.
    matchers: [&'static str; 3],
    /// Per query, its range and offset, minutes.
    range_minutes: [u32; 3],
    offset_minutes: [u32; 3],
    /// Reading a raw sample at query time, and passing one through a
    /// `TimeShift`, ns.
    read_ns: f64,
    shift_ns: f64,
    /// Filtering a raw sample by a range at query time, ns.
    scan_ns: f64,
    /// Folding a raw row into `min` or `sum`, beyond `max`'s, ns.
    fold_ns: f64,
    /// Per query: refreshing a state at ingestion time and merging one at
    /// query time, ns.
    state_and_merge_ns: [(f64, f64); 3],
    /// Per query.
    interval_ms: [u32; 3],
    cpu_cores: u32,
    max_latency_ms: [Option<f64>; 3],
    groups: Vec<(Vec<usize>, f64)>,
    /// What keeping raw rows in a store and reading them costs; `None`: no
    /// store may be used.
    store: Option<RawStoreCosts>,
}

impl ThreeQueries {
    fn texts(&self) -> [String; 3] {
        let text = |measure: &str, q: usize| {
            let offset = match self.offset_minutes[q] {
                0 => String::new(),
                minutes => format!(" offset {minutes}m"),
            };
            let (matcher, range) = (self.matchers[q], self.range_minutes[q]);
            format!("{measure}_over_time(m{matcher}[{range}m]{offset})")
        };
        [text("max", 0), text("min", 1), text("sum", 2)]
    }

    /// The cost table: `sum` folds as `min` does.
    fn table(&self) -> Vec<Value> {
        let mut table = table(self.scan_ns, 1.0, self.fold_ns);
        let mut of_sum: Vec<Value> = Vec::new();
        for entry in &table {
            if entry["exact"] == "Min" || entry["measure"] == "min" {
                let text = entry.to_string().replace("\"Min\"", "\"Sum\"");
                of_sum.push(serde_json::from_str(&text.replace("\"min\"", "\"sum\"")).unwrap());
            }
        }
        table.extend(of_sum);
        for entry in &mut table {
            if entry["operator"] == "Scan" && entry["phase"] == "query_time" {
                entry["ns_per_unit"] = json!(self.read_ns);
            }
            let (state_ns, merge_ns) = match entry["exact"].as_str() {
                Some("Max") => self.state_and_merge_ns[0],
                Some("Min") => self.state_and_merge_ns[1],
                _ => self.state_and_merge_ns[2],
            };
            if entry["operator"] == "SummaryMerge" {
                entry["ns_per_unit"] = json!(merge_ns);
            }
            if entry.get("ns_per_state_emitted").is_some() {
                entry["ns_per_state_emitted"] = json!(state_ns);
            }
        }
        let shift_ns = self.shift_ns;
        table
            .push(json!({"operator": "TimeShift", "phase": "query_time", "ns_per_unit": shift_ns}));
        table
    }

    fn entries(&self) -> Vec<Value> {
        let texts = self.texts();
        (0..3)
            .map(|q| every(&texts[q], self.interval_ms[q], self.max_latency_ms[q]))
            .collect()
    }

    /// Without states built at query time without a chain, which read the rows
    /// an `Aggregate` reads, and without shifted raw rows kept in a store: a few
    /// hundred plans are left. Without any store unless it has prices.
    fn excluded(&self) -> Vec<Value> {
        let mut excluded = single_level();
        excluded.push(json!({"operator": "TimeShift", "timing": "ingestion_time"}));
        excluded.push(json!({"operator": "SummaryAgg"}));
        if self.store.is_none() {
            excluded.push(no_store());
        }
        excluded
    }

    /// Its cost inputs with `cpu_cores` when given.
    fn settings(&self, cpu_cores: Option<u32>) -> Value {
        let settings = with_cores(self.table(), cpu_cores);
        match &self.store {
            Some(prices) => prices.added_to(settings),
            None => settings,
        }
    }

    fn every_plan(&self) -> Vec<Combination> {
        every_plan_of(&self.entries(), &self.settings(None), self.excluded())
    }

    fn bounds(&self) -> Bounds {
        Bounds {
            max_latency_ms: self.max_latency_ms.to_vec(),
            groups: self.groups.clone(),
            dependencies: Vec::new(),
            choice: vec![None; 3],
            cpu_cores: Some(self.cpu_cores),
            interval_ms: 10_000.0,
            intervals_ms: self.interval_ms.iter().map(|&ms| f64::from(ms)).collect(),
        }
    }

    /// What is wrong with the plan selected for it, one of `all`; `None` when
    /// nothing is. A panic while planning fails the test.
    async fn breach(&self, all: &[Combination]) -> Option<String> {
        let groups = self
            .groups
            .iter()
            .map(|(group, bound)| json!({"query_indices": group, "max_latency_ms": bound}))
            .collect();
        let groups = Value::Array(groups);
        let workload = workload(self.entries(), groups).unwrap();
        let settings = self.settings(Some(self.cpu_cores));
        let capabilities = DeploymentCapabilities {
            raw_data_retained: true,
            excluded_candidates: serde_json::from_value(Value::Array(self.excluded())).unwrap(),
            ..Default::default()
        };
        let selected = planned_with(&workload, &settings, &capabilities).await;
        match (selected, self.bounds().best_effort(all)) {
            (Err(error), None) if error.contains("LatencyOverRepeatInterval") => None,
            (Err(error), _) => Some(error),
            (Ok(_), None) => Some("a plan where no round fits".into()),
            (Ok(planned), Some(_)) => {
                let entries: Vec<_> = workload.query_workload.entries().collect();
                let data = workload.data_workload.as_ref().unwrap();
                let settings: CostInputs = serde_json::from_value(settings).unwrap();
                let dag = &planned.plan.dag;
                let (cost, _) = plan_cost(dag, &entries, data, &settings, &[]).unwrap();
                let chosen = Combination::of(dag, &cost);
                let same = |a: f64, b: f64| (a - b).abs() <= 1e-9 * b.abs();
                let enumerated = all.iter().any(|plan| {
                    let mut latencies = plan.latency_ms.iter().zip(&chosen.latency_ms);
                    same(plan.cost_per_second, chosen.cost_per_second)
                        && latencies.all(|(&a, &b)| same(a, b))
                });
                if !enumerated {
                    return Some(format!("not an enumerated plan: {chosen:?}"));
                }
                breach(&self.bounds(), &chosen, all)
            }
        }
    }
}

/// V. Workloads a random run found, where the plan depended on the solver's
/// tolerance or on a second definition of "within the limit":
///
/// 1. `min`'s own bound cannot be met and its chain keeps cores busy that the
///    group of `max` needs. The solver returned a plan 57 % over the group's
///    limit as one within it, and a conflict followed that there is not. All
///    three scan.
/// 2. The same: a plan 0.68 % over a group's limit. All three read chains.
/// 3. The solver found no plan after a breakpoint although it had just
///    returned one. `max` reads its chain.
/// 4. `max` and `min` on chains are 1.24e-6 over a group's limit, which the
///    report accepts; a breakpoint cut them off from 1e-6 on.
/// 5. With two of three chains 0.96 of the one core is busy, and the
///    breakpoint for a plan lay within the solver's tolerance of it. Its
///    excess of 64 counted as none, where 7.6 is possible.
/// 6. The least excess is 2.3e-6, just more than the report accepts, and
///    hundreds of plans have it: they differ only in how they meet the other
///    targets. Cut off one at a time, 200 solves did not settle it.
/// 7. The same at 2.1e-6.
/// 8. The solve for the least latency of `max`'s group returned the plan it
///    started from, 0.7647 ms. One of 0.7637 meets the limit of 0.7641, so the
///    target counted as one no plan meets.
/// 9. The same for the least cost: 168.69 cost/s, where 168.17 is as close to
///    the targets.
/// 10. The solver failed with an error of its own, and planning with it.
/// 11. The least excess came out as 9.8e-4 where 1.2e-4 is possible. Rows were
///     scaled by their limit, so a tiny limit beside a long read gives
///     coefficients in the millions, and an integer column 1e-7 off a whole
///     number hid the excess.
/// 12. The same with limits of microseconds beside reads of seconds: 7.6e-3 and
///     3.8e-3.
/// 13. The solver failed in a solve that already ran without its aggregator.
/// 14. The solver failed in every setting: the rows had coefficients of 5e9 for
///     targets whose excess the solve neither minimizes nor bounds.
/// 15, 16. Limits of microseconds that no plan meets together, beside reads of 43 s
///     and more: the least excess is in the millions. The plan was as close to the
///     targets but 0.02 and 0.09 % dearer, as rows were relative to the limits.
/// 17. With a raw store: three plans tie at the least excess. Two were cut off, which
///     excludes the third, and planning failed as if that one were still to be had.
/// 18. Limits of 0.4 to 2.4 ms: the least sum of excesses came out as 3.09 where 2.67 is
///     possible. The solver returned the plan it started from, with and without its
///     aggregator.
/// 19. Planning failed after 200 solves: many plans lie 0.002 % above a limit, just
///     above what the rows admit, and each was cut off alone.
/// 20, 21. Planning failed where many plans lie within 0.001 % above a limit of 1.7 and
///     36 ms: the search asked for any plan within it, and got them one by one.
/// 22. The least sum of excesses came out as 19,743 where 0.24 is possible: the solver
///     lost the optimum both with the plan it started from and without one.
/// 23. A group's limit of 8,262.56 ms counted as one no plan meets, where 8,102 ms are
///     possible: the solver returned the plan it started from as the least latency.
#[tokio::test]
async fn v_plans_do_not_depend_on_the_solvers_tolerance() {
    let cases = [
        ThreeQueries {
            matchers: [""; 3],
            range_minutes: [5; 3],
            offset_minutes: [0; 3],
            read_ns: 0.0,
            shift_ns: 0.0,
            scan_ns: 98.54512159514333,
            fold_ns: 8.884536056116499,
            state_and_merge_ns: [
                (8745033.517856829, 50.01512536581142),
                (12096913.186809657, 37.02304243785505),
                (8002752.632049632, 42.65126422633449),
            ],
            interval_ms: [10_000, 10_000, 20_000],
            cpu_cores: 2,
            max_latency_ms: [None, Some(1.2095136786295395), None],
            groups: vec![
                (vec![0, 1], 9998880.401312245),
                (vec![0], 67.65660648158087),
            ],
            store: None,
        },
        ThreeQueries {
            matchers: [""; 3],
            range_minutes: [5; 3],
            offset_minutes: [0; 3],
            read_ns: 0.0,
            shift_ns: 0.0,
            scan_ns: 8510.504948519007,
            fold_ns: 58.89667624829315,
            state_and_merge_ns: [
                (10311192.780430123, 461.7355689418484),
                (11016719.18827995, 490.50181722458484),
                (10196602.014680231, 395.60725854086644),
            ],
            interval_ms: [10_000, 20_000, 20_000],
            cpu_cores: 3,
            max_latency_ms: [Some(22.395967451851583), None, None],
            groups: vec![
                (vec![0, 1, 2], 4381.685218319739),
                (vec![0, 1], 3894.383312266344),
                (vec![0], 3579.155989966492),
            ],
            store: None,
        },
        ThreeQueries {
            matchers: [""; 3],
            range_minutes: [5; 3],
            offset_minutes: [0; 3],
            read_ns: 0.0,
            shift_ns: 0.0,
            scan_ns: 58.08727059864248,
            fold_ns: 43.40573568719094,
            state_and_merge_ns: [
                (19702.259657073595, 3.326740343134019),
                (37406.85558581789, 3.8766433611354394),
                (35283.06805187875, 3.846959030374851),
            ],
            interval_ms: [10_000, 20_000, 10_000],
            cpu_cores: 4,
            max_latency_ms: [None, None, Some(30.748811036000234)],
            groups: vec![
                (vec![0, 1, 2], 46.34817843856102),
                (vec![0, 1], 60.99771447419573),
                (vec![0], 22.15800629627791),
            ],
            store: None,
        },
        ThreeQueries {
            matchers: [""; 3],
            range_minutes: [5; 3],
            offset_minutes: [0; 3],
            read_ns: 0.0,
            shift_ns: 0.0,
            scan_ns: 792.1609168321538,
            fold_ns: 79.02901817992816,
            state_and_merge_ns: [
                (3715.024411936484, 4.032870907629194),
                (4000.7990274042786, 3.0514885352862087),
                (3845.176935675164, 4.194045619409662),
            ],
            interval_ms: [20_000, 20_000, 10_000],
            cpu_cores: 3,
            max_latency_ms: [None, None, None],
            groups: vec![
                (vec![0, 1], 349.0391117289257),
                (vec![0], 1.1382550103674263),
            ],
            store: None,
        },
        ThreeQueries {
            matchers: [""; 3],
            range_minutes: [5; 3],
            offset_minutes: [0; 3],
            read_ns: 0.0,
            shift_ns: 0.0,
            scan_ns: 576.6,
            fold_ns: 75.2,
            state_and_merge_ns: [
                (10_879_000.0, 142.1),
                (7_802_000.0, 106.6),
                (11_486_000.0, 156.8),
            ],
            interval_ms: [20_000; 3],
            cpu_cores: 1,
            max_latency_ms: [Some(168.5), Some(2.17), Some(2.996)],
            groups: vec![(vec![0, 1], 77.0)],
            store: None,
        },
        ThreeQueries {
            matchers: [""; 3],
            range_minutes: [5; 3],
            offset_minutes: [0; 3],
            read_ns: 0.0,
            shift_ns: 0.0,
            scan_ns: 0.024511029499878476,
            fold_ns: 31.978243342586843,
            state_and_merge_ns: [
                (1987711.469201662, 547.1758358143124),
                (4364531.556329276, 600.3784026830205),
                (2192728.666987377, 567.549557270271),
            ],
            interval_ms: [10_000, 20_000, 10_000],
            cpu_cores: 4,
            max_latency_ms: [None, Some(9.900803157079023), Some(9.943335271057784)],
            groups: vec![
                (vec![0, 1, 2], 14.97099625539443),
                (vec![0, 1], 23.98337977551966),
            ],
            store: None,
        },
        ThreeQueries {
            matchers: [""; 3],
            range_minutes: [5; 3],
            offset_minutes: [0; 3],
            read_ns: 0.0,
            shift_ns: 0.0,
            scan_ns: 0.08421011249638871,
            fold_ns: 22.910523365311853,
            state_and_merge_ns: [
                (5102593.285909393, 459.27506789744706),
                (6113124.840139168, 457.9472332135577),
                (5799103.346683455, 387.7208606704625),
            ],
            interval_ms: [10_000, 20_000, 10_000],
            cpu_cores: 3,
            max_latency_ms: [None, Some(7.198404603566937), None],
            groups: vec![
                (vec![0, 1, 2], 12.307552356055645),
                (vec![0, 1], 22.20598760428602),
                (vec![2], 18.885981013877224),
            ],
            store: None,
        },
        ThreeQueries {
            matchers: [""; 3],
            range_minutes: [7, 7, 5],
            offset_minutes: [0; 3],
            read_ns: 6.841442776795948,
            shift_ns: 0.4219329077413274,
            scan_ns: 0.034436911120185196,
            fold_ns: 91.38988793136599,
            state_and_merge_ns: [
                (412144.2296891761, 14.49188966909659),
                (276076.34055680304, 17.041747105178516),
                (259144.15384226342, 14.68376617450341),
            ],
            interval_ms: [10_000, 20_000, 10_000],
            cpu_cores: 4,
            max_latency_ms: [Some(3.8718363540379506), None, None],
            groups: vec![
                (vec![0, 1], 53.543920267990195),
                (vec![2], 0.5522809552309609),
                (vec![0], 0.7640775687376513),
            ],
            store: None,
        },
        ThreeQueries {
            matchers: [""; 3],
            range_minutes: [7, 7, 20],
            offset_minutes: [0, 60, 60],
            read_ns: 80.59764595858763,
            shift_ns: 0.37978913408493303,
            scan_ns: 2.381571316545494,
            fold_ns: 26.45417037451554,
            state_and_merge_ns: [
                (1296996.3690474986, 0.1178064899375853),
                (1120663.1579097772, 0.10290468097610497),
                (1349859.9011772024, 0.11904605420313714),
            ],
            interval_ms: [20_000, 10_000, 20_000],
            cpu_cores: 4,
            max_latency_ms: [Some(35.27148680410382), Some(346.6336477630109), None],
            groups: vec![
                (vec![0, 1, 2], 758.3254116383106),
                (vec![0, 1], 442.0356340942797),
                (vec![2], 0.013676990899922794),
                (vec![0], 0.007343782927501225),
            ],
            store: None,
        },
        ThreeQueries {
            matchers: [""; 3],
            range_minutes: [7, 4, 5],
            offset_minutes: [0; 3],
            read_ns: 68.0158296195842,
            shift_ns: 0.10178597306008325,
            scan_ns: 885.5345106250448,
            fold_ns: 21.506416709733333,
            state_and_merge_ns: [
                (5560858.803597994, 0.17062414144513882),
                (5745528.68454162, 0.2342412534844886),
                (2738887.8329787436, 0.23605320384996925),
            ],
            interval_ms: [10_000; 3],
            cpu_cores: 3,
            max_latency_ms: [None, Some(0.8921601184186684), Some(410.843221310043)],
            groups: vec![
                (vec![0, 1], 632.3585744006748),
                (vec![2], 392.3878020442036),
                (vec![0], 566.2157461540078),
            ],
            store: None,
        },
        ThreeQueries {
            matchers: [""; 3],
            range_minutes: [7, 20, 5],
            offset_minutes: [60, 0, 60],
            read_ns: 129.04114907973118,
            shift_ns: 0.741044435951986,
            scan_ns: 0.012294698310304449,
            fold_ns: 8.6390454776759,
            state_and_merge_ns: [
                (290544.7022882886, 1.1256155601741715),
                (390497.2452039587, 0.95650476859493),
                (213651.99214249357, 0.9734826399112324),
            ],
            interval_ms: [20_000; 3],
            cpu_cores: 3,
            max_latency_ms: [None, Some(530.2990173803298), Some(509.10432640148895)],
            groups: vec![
                (vec![0, 1, 2], 743.1777240160928),
                (vec![0, 1], 895.3219147730549),
                (vec![2], 0.021827048960566114),
            ],
            store: None,
        },
        ThreeQueries {
            matchers: [""; 3],
            range_minutes: [7, 20, 5],
            offset_minutes: [0, 0, 0],
            read_ns: 60179.286737464725,
            shift_ns: 1.117768975670499,
            scan_ns: 1.2456588409001301,
            fold_ns: 23.65764362060432,
            state_and_merge_ns: [
                (1266350.3668336377, 0.0034077926669294776),
                (2642964.3527488858, 0.002796183355304561),
                (2490188.2029031557, 0.0030753658393446884),
            ],
            interval_ms: [60000, 120000, 120000],
            cpu_cores: 2,
            max_latency_ms: [None, None, Some(72224.10379697503)],
            groups: vec![
                (vec![0, 1, 2], 47191.50451330407),
                (vec![0, 1], 149686.9921886802),
                (vec![2], 0.0034155358029918574),
            ],
            store: None,
        },
        ThreeQueries {
            matchers: [""; 3],
            range_minutes: [20, 5, 5],
            offset_minutes: [10, 10, 60],
            read_ns: 5668.734461640966,
            shift_ns: 0.23551028204122132,
            scan_ns: 0.08189556564240935,
            fold_ns: 70.77639145128933,
            state_and_merge_ns: [
                (15115.883142807226, 0.07880292671177058),
                (9936.123167820699, 0.08349570393957545),
                (15608.262589828495, 0.08475682835586217),
            ],
            interval_ms: [60000, 60000, 120000],
            cpu_cores: 2,
            max_latency_ms: [None, None, None],
            groups: vec![
                (vec![0, 1, 2], 17871.20937185602),
                (vec![0, 1], 0.005208081486379685),
                (vec![0], 0.00434058417625052),
            ],
            store: None,
        },
        ThreeQueries {
            matchers: [""; 3],
            range_minutes: [7, 20, 7],
            offset_minutes: [10, 0, 10],
            read_ns: 105604.5565297403,
            shift_ns: 0.562056701704863,
            scan_ns: 0.4606617879391818,
            fold_ns: 85.19106602978994,
            state_and_merge_ns: [
                (673.4306030937064, 0.004656349061684237),
                (1275.2641322653446, 0.004060487529908973),
                (561.805092168609, 0.003582283951629172),
            ],
            interval_ms: [120000, 120000, 120000],
            cpu_cores: 3,
            max_latency_ms: [Some(0.0020473773968518105), Some(126829.15407503846), None],
            groups: vec![
                (vec![0, 1, 2], 312766.5779134305),
                (vec![2], 0.0026731090243311767),
                (vec![0], 0.002740425364363459),
            ],
            store: None,
        },
        ThreeQueries {
            matchers: [""; 3],
            range_minutes: [20, 4, 4],
            offset_minutes: [60, 0, 0],
            read_ns: 342627.84473076416,
            shift_ns: 31.694246948334847,
            scan_ns: 0.0474232290340751,
            fold_ns: 69.59969358010675,
            state_and_merge_ns: [
                (2010288.795356994, 0.010626173921183424),
                (4542490.005433921, 0.008320234565509893),
                (2611435.8380443407, 0.010512825367341699),
            ],
            interval_ms: [60000, 120000, 120000],
            cpu_cores: 2,
            max_latency_ms: [None, Some(82247.80502050722), None],
            groups: vec![
                (vec![0, 1], 2507633.0458547063),
                (vec![2], 0.0015925381910823475),
                (vec![0], 0.049806849106240766),
            ],
            store: None,
        },
        ThreeQueries {
            matchers: [""; 3],
            range_minutes: [5, 4, 5],
            offset_minutes: [0, 0, 60],
            read_ns: 179124.3581015441,
            shift_ns: 1.856034508482126,
            scan_ns: 1.1379125859323957,
            fold_ns: 26.668498444792665,
            state_and_merge_ns: [
                (230671.6689475478, 0.006312035838844642),
                (293124.5994088965, 0.0074179356732010935),
                (157458.9809914135, 0.007383521242035734),
            ],
            interval_ms: [120000, 120000, 120000],
            cpu_cores: 1,
            max_latency_ms: [None, Some(0.002152543765066495), None],
            groups: vec![
                (vec![0, 1, 2], 2794417.3371428605),
                (vec![2], 0.008072447955387373),
                (vec![0], 0.004347359972642117),
            ],
            store: None,
        },
        ThreeQueries {
            matchers: [""; 3],
            range_minutes: [4, 20, 5],
            offset_minutes: [10, 0, 0],
            read_ns: 225.82341678332935,
            shift_ns: 0.2688061389821594,
            scan_ns: 0.02801102112857014,
            fold_ns: 52.99649072546152,
            state_and_merge_ns: [
                (3793004.0061730877, 281.0541783360002),
                (7491216.006033461, 342.3562351647326),
                (7270599.343063705, 253.69580208935864),
            ],
            interval_ms: [20000, 10000, 10000],
            cpu_cores: 1,
            max_latency_ms: [None, Some(243.16824634737327), Some(58.2031495642187)],
            groups: vec![
                (vec![0, 1, 2], 748.9838880708987),
                (vec![0, 1], 680.0151338329381),
                (vec![2], 35.51479607790778),
                (vec![0], 7.540358334062905),
            ],
            store: Some(RawStoreCosts {
                ns_per_arriving_row: 11.538867885902844,
                ns_per_row: 168.3233951653288,
                ns_per_read: 146662.29893706084,
                ns_per_new_row: 10.935674211723656,
                ns_per_new_label: vec![(1000, 40.26802147069594)],
                speedup: 3.139195181288504,
                filtered_factor: 1.0,
                bytes_per_row: 84.05353561635843,
                bytes_per_label_column: 2.557035613371945,
                extra_retention_ms: 10615,
            }),
        },
        ThreeQueries {
            matchers: [r#"{a="y"}"#, r#"{a="x"}"#, r#"{a="y"}"#],
            range_minutes: [5, 4, 5],
            offset_minutes: [0, 60, 10],
            read_ns: 407.5283053303625,
            shift_ns: 67.46702544184865,
            scan_ns: 0.01148869830564892,
            fold_ns: 35.439446786148046,
            state_and_merge_ns: [
                (55371.35106356957, 664.8155231832188),
                (25807.565461363472, 601.4486926949927),
                (42556.83053567763, 552.4843915582717),
            ],
            interval_ms: [10000, 20000, 20000],
            cpu_cores: 1,
            max_latency_ms: [None, Some(0.35628164451099126), Some(2.4244917200315412)],
            groups: vec![(vec![2], 0.8356312346551036)],
            store: Some(RawStoreCosts {
                ns_per_arriving_row: 13.117637410089845,
                ns_per_row: 42.44002846134588,
                ns_per_read: 1338981.8446859708,
                ns_per_new_row: 88.44103826732479,
                ns_per_new_label: vec![(1000, 1078.674789727383)],
                speedup: 5.592180648543638,
                filtered_factor: 0.24701072036201308,
                bytes_per_row: 97.51903454957832,
                bytes_per_label_column: 2.7274846198612144,
                extra_retention_ms: 9843,
            }),
        },
        ThreeQueries {
            matchers: [r#"{a="y"}"#, r#"{a="x"}"#, r#"{a="x"}"#],
            range_minutes: [20, 5, 7],
            offset_minutes: [0, 0, 0],
            read_ns: 4.010178415077627,
            shift_ns: 0.7733637015912949,
            scan_ns: 0.2733289610503715,
            fold_ns: 68.50836224575032,
            state_and_merge_ns: [
                (15527.73845469512, 12.136116196894568),
                (14344.403247986122, 11.510320176046061),
                (10972.993762847665, 12.771060691600267),
            ],
            interval_ms: [20000, 20000, 20000],
            cpu_cores: 4,
            max_latency_ms: [Some(0.03647139704242999), Some(1.0700163888990324), None],
            groups: vec![
                (vec![2], 0.016841430109670572),
                (vec![0], 5.121499022046164),
            ],
            store: Some(RawStoreCosts {
                ns_per_arriving_row: 138.69515678891412,
                ns_per_row: 2.570811151648638,
                ns_per_read: 1595028.58801214,
                ns_per_new_row: 8.860668361808191,
                ns_per_new_label: vec![(1000, 6390.381834146916)],
                speedup: 6.398925261284266,
                filtered_factor: 0.019575581840997208,
                bytes_per_row: 67.2478401575238,
                bytes_per_label_column: 5.463532096682933,
                extra_retention_ms: 9650,
            }),
        },
        ThreeQueries {
            matchers: [r#"{a="x"}"#, r#"{a="x"}"#, ""],
            range_minutes: [7, 4, 20],
            offset_minutes: [0, 10, 0],
            read_ns: 501.9969667759059,
            shift_ns: 26.575452857971644,
            scan_ns: 2428.092108186079,
            fold_ns: 11.143652491476663,
            state_and_merge_ns: [
                (13297.025409638874, 987.1834589838718),
                (30837.82546641423, 1253.6590699139108),
                (27872.71492969114, 1026.9148916729225),
            ],
            interval_ms: [20000, 10000, 10000],
            cpu_cores: 2,
            max_latency_ms: [Some(52.185559853443074), None, Some(309.8855158960347)],
            groups: vec![
                (vec![0, 1, 2], 470.14585498897696),
                (vec![0, 1], 233.76769811047856),
                (vec![2], 632.6881279949805),
                (vec![0], 1.7370029329706218),
            ],
            store: Some(RawStoreCosts {
                ns_per_arriving_row: 26.273144870843335,
                ns_per_row: 245.7504150067511,
                ns_per_read: 13271.422364557793,
                ns_per_new_row: 18.979392717252427,
                ns_per_new_label: vec![(1000, 2664.406114372459)],
                speedup: 9.370438996218573,
                filtered_factor: 0.02308813357943721,
                bytes_per_row: 16.976632261802784,
                bytes_per_label_column: 6.4793477652054765,
                extra_retention_ms: 88302,
            }),
        },
        ThreeQueries {
            matchers: ["", r#"{a="x"}"#, r#"{a="x"}"#],
            range_minutes: [7, 5, 7],
            offset_minutes: [0, 0, 0],
            read_ns: 39.051390004103375,
            shift_ns: 17.22406651733561,
            scan_ns: 28.819266179585025,
            fold_ns: 35.53001057923137,
            state_and_merge_ns: [
                (1169.8640822188638, 1185.907219069797),
                (2853.2717171685226, 1058.1434154598767),
                (2248.265537194385, 980.7684969130745),
            ],
            interval_ms: [10000, 20000, 20000],
            cpu_cores: 4,
            max_latency_ms: [None, Some(2.361164726915424), Some(2.1920954381671756)],
            groups: vec![(vec![2], 1.2891371392403723), (vec![0], 36.1568070285918)],
            store: None,
        },
        ThreeQueries {
            matchers: ["", "", ""],
            range_minutes: [4, 20, 4],
            offset_minutes: [0, 0, 60],
            read_ns: 7450508.73536596,
            shift_ns: 536.5840136533018,
            scan_ns: 84.49011205550715,
            fold_ns: 10654.795585251308,
            state_and_merge_ns: [
                (29248722.501358718, 4.187967490626419),
                (41606149.36694639, 4.588083876706263),
                (45005012.6230927, 4.8444444956744865),
            ],
            interval_ms: [120000, 60000, 60000],
            cpu_cores: 4,
            max_latency_ms: [None, Some(0.1364826779812964), Some(0.6408017612852993)],
            groups: vec![
                (vec![0, 1], 0.20636888547231053),
                (vec![0], 0.12124914889800836),
            ],
            store: Some(RawStoreCosts {
                ns_per_arriving_row: 328412.548239839,
                ns_per_row: 42313.960556734775,
                ns_per_read: 3582761.836592669,
                ns_per_new_row: 6139.17190269387,
                ns_per_new_label: vec![(1000, 13264.164348460858)],
                speedup: 7.7431503680920875,
                filtered_factor: 226.83609572958113,
                bytes_per_row: 79.99688936692674,
                bytes_per_label_column: 4.346524172627955,
                extra_retention_ms: 10322,
            }),
        },
        ThreeQueries {
            matchers: [r#"{a="x"}"#, "", r#"{a="x"}"#],
            range_minutes: [7, 5, 4],
            offset_minutes: [0, 10, 0],
            read_ns: 220757.29235246376,
            shift_ns: 4448.415424754556,
            scan_ns: 1429.920021348905,
            fold_ns: 81215.0648629674,
            state_and_merge_ns: [
                (85439737.34205857, 193.02841815066446),
                (114022012.29227775, 227.4893806917568),
                (71818130.41646844, 203.03369207199302),
            ],
            interval_ms: [20000, 10000, 10000],
            cpu_cores: 4,
            max_latency_ms: [
                Some(80.75670024475022),
                Some(6419.376985406786),
                Some(0.3151503937699568),
            ],
            groups: vec![
                (vec![0, 1, 2], 8463.556186868675),
                (vec![0, 1], 8262.556857201078),
                (vec![2], 0.40190613873803815),
                (vec![0], 0.21067031352211557),
                (vec![1, 2], 8337.927105343755),
            ],
            store: Some(RawStoreCosts {
                ns_per_arriving_row: 127865.03553008709,
                ns_per_row: 5379.153479175338,
                ns_per_read: 1805972622.3180847,
                ns_per_new_row: 2206.536596176134,
                ns_per_new_label: vec![(1000, 48508.833717831076)],
                speedup: 1.1988193396781532,
                filtered_factor: 70.14289880996878,
                bytes_per_row: 66.31879684287713,
                bytes_per_label_column: 2.9722087109127657,
                extra_retention_ms: 15842,
            }),
        },
    ];
    let mut breaches = Vec::new();
    for (case, queries) in cases.iter().enumerate() {
        let all = queries.every_plan();
        let breach = queries.breach(&all).await;
        breaches.extend(breach.map(|breach| format!("{}: {breach}", case + 1)));
    }
    assert!(breaches.is_empty(), "{breaches:#?}");
}

/// R3, where few cores are free. `min`'s bound needs its chain, which keeps
/// 0.95 of the one core busy. `max` is cheapest scanned, but its group is then
/// 4e-6 over its bound, and the breakpoint that says so lies closer to the
/// plan than the solver's default tolerance. `max` reads its chain.
#[tokio::test]
async fn r3_a_limit_missed_by_little_is_seen() {
    for min_state_ns in [
        9_000_000.0,
        9_500_000.0,
        9_700_000.0,
        9_800_000.0,
        9_850_000.0,
    ] {
        let mut table = table(100.0, min_state_ns, 0.0);
        for entry in &mut table {
            if entry["exact"] == "Max" && entry.get("ns_per_state_emitted").is_some() {
                entry["ns_per_state_emitted"] = json!(100_000.0);
            }
        }
        let costs = cost_model_1(table.clone(), json!({}));
        let all = combinations(&[MAX, MIN], &costs);
        let scanned = all.iter().find(|c| c.on_chain == [false, true]).unwrap();
        let bound = scanned.graham_ms(&[0], &[], Some(1)) / (1.0 + 4e-6);
        let bounds = Bounds {
            max_latency_ms: vec![None, Some(5.0)],
            groups: vec![(vec![0], bound)],
            choice: vec![None; 2],
            cpu_cores: Some(1),
            interval_ms: 10_000.0,
            ..Bounds::default()
        };
        let entries = vec![every(MAX, 10_000, None), every(MIN, 10_000, Some(5.0))];
        let group = json!([{"query_indices": [0], "max_latency_ms": bound}]);
        let workload = workload(entries, group).unwrap();
        let planned = planned(&workload, &with_cores(table, Some(1))).await;
        let on_chain = on_chain_of(&planned.unwrap(), 2);
        let chosen = all.iter().find(|c| c.on_chain == on_chain).unwrap();
        assert_eq!(breach(&bounds, chosen, &all), None, "{min_state_ns}");
    }
}

/// Z. Random [`ThreeQueries`]: two or three ranges of one metric, some an offset
/// back, label matchers, random costs (latencies from microseconds to minutes),
/// clocks, cores,
/// and targets on queries and groups, each target 3 % to 1e-7 from
/// some plan's latency. Enumeration of every plan finds no [`breach`]. A longer
/// run: `LATENCY_BOUNDS_RANDOM_CASES` and `LATENCY_BOUNDS_RANDOM_SEED`.
#[tokio::test]
async fn z_random_workloads_match_the_oracle() {
    random_comparison(false).await;
}

/// ZS. [`z_random_workloads_match_the_oracle`] where raw rows may be kept in a
/// store, with random prices for keeping and reading them.
#[tokio::test]
async fn zs_random_workloads_with_raw_stores_match_the_oracle() {
    random_comparison(true).await;
}

async fn random_comparison(with_stores: bool) {
    let setting = |name: &str, default: u64| {
        std::env::var(name).map_or(default, |value| value.parse().unwrap())
    };
    let mut state = setting("LATENCY_BOUNDS_RANDOM_SEED", 7);
    // Xorshift, uniform in [0, 1).
    let mut uniform = move || {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        (state >> 11) as f64 / (1u64 << 53) as f64
    };
    let (mut checked, mut breaches) = (0, Vec::new());
    for case in 0..setting("LATENCY_BOUNDS_RANDOM_CASES", 8) {
        let state_ns = 10f64.powf(3.0 + 4.0 * uniform());
        // Half of them with reads of seconds to minutes beside merges of
        // microseconds, so that a tiny limit meets a long read.
        let wide = uniform() < 0.5;
        let merge_ns = match wide {
            true => 10f64.powf(-3.0 + 2.0 * uniform()),
            false => 10f64.powf(-1.0 + 4.2 * uniform()),
        };
        // At least two ranges of the metric.
        let range_minutes = loop {
            let ranges = [(); 3].map(|()| [4, 5, 7, 20][(uniform() * 4.0) as usize]);
            if ranges != [ranges[0]; 3] {
                break ranges;
            }
        };
        // Half of them with filtered reads, often of the same rows over several
        // ranges, so that a short range shares a longer filtered read.
        let filtered = uniform() < 0.5;
        let matchers = [(); 3].map(|()| match (filtered, uniform()) {
            (true, u) if u < 0.6 => r#"{a="x"}"#,
            (true, u) if u < 0.8 => r#"{a="y"}"#,
            _ => "",
        });
        let mut queries = ThreeQueries {
            matchers,
            range_minutes,
            offset_minutes: [(); 3].map(|()| [0, 0, 10, 60][(uniform() * 4.0) as usize]),
            read_ns: match wide {
                true => 10f64.powf(3.5 + 2.5 * uniform()),
                false => 10f64.powf(-1.0 + 4.0 * uniform()),
            },
            shift_ns: 10f64.powf(-1.0 + 3.0 * uniform()),
            scan_ns: 10f64.powf(-2.0 + 6.0 * uniform()),
            fold_ns: 100.0 * uniform(),
            state_and_merge_ns: [(); 3].map(|()| {
                (
                    state_ns * (0.5 + uniform()),
                    merge_ns * (0.8 + 0.4 * uniform()),
                )
            }),
            interval_ms: [(); 3].map(|()| {
                let shortest = if wide { 60_000 } else { 10_000 };
                shortest * if uniform() < 0.5 { 1 } else { 2 }
            }),
            cpu_cores: 1 + (uniform() * 4.0) as u32,
            max_latency_ms: [None; 3],
            groups: Vec::new(),
            store: None,
        };
        if with_stores {
            queries.store = Some(RawStoreCosts::random(&mut uniform));
        }
        let all = queries.every_plan();
        for variant in 0..6 {
            let mut near_one_of = |values: Vec<f64>| {
                let value = values[(uniform() * values.len() as f64) as usize].min(1e7);
                let distance = 10f64.powf(-1.5 - 5.5 * uniform());
                let bound = value * (1.0 + if uniform() < 0.5 { distance } else { -distance });
                (uniform() < 0.5).then_some(bound)
            };
            queries.max_latency_ms =
                [0, 1, 2].map(|q| near_one_of(all.iter().map(|c| c.latency_ms[q]).collect()));
            let cores = Some(queries.cpu_cores);
            queries.groups = [vec![0, 1, 2], vec![0, 1], vec![2], vec![0]]
                .into_iter()
                .filter_map(|group| {
                    let of = |c: &Combination| c.graham_ms(&group, &[], cores);
                    let bound = near_one_of(all.iter().map(of).collect())?;
                    Some((group, bound))
                })
                .collect();
            checked += 1;
            if let Some(breach) = queries.breach(&all).await {
                breaches.push(format!("case {case}.{variant}: {breach}; {queries:?}"));
            }
        }
    }
    println!("{checked} workloads, {} breaches", breaches.len());
    assert!(checked > 0 && breaches.is_empty(), "{breaches:#?}");
}

/// Plan `entries` over `m` and `n`, alike, without the candidates
/// `excluded`: its cost per second and how many targets it is over. In a debug build planning fails when the
/// solver's optimum is not that cost.
async fn cost_without(
    entries: Vec<Value>,
    table: Vec<Value>,
    excluded: Vec<Value>,
) -> (f64, usize) {
    let mut workload = workload(entries, json!([])).unwrap();
    let sources = &mut workload.data_workload.as_mut().unwrap().sources;
    sources.insert("n".into(), sources["m"].clone());
    let mut all = single_level();
    all.extend(excluded);
    let capabilities = DeploymentCapabilities {
        raw_data_retained: true,
        excluded_candidates: serde_json::from_value(Value::Array(all)).unwrap(),
        ..Default::default()
    };
    let planned = planned_with(&workload, &cost_model_1(table, json!({})), &capabilities).await;
    let planned = planned.unwrap_or_else(|error| panic!("{error}"));
    let marked = exceeded_of(&planned).len();
    (planned.report["cost_per_second"].as_f64().unwrap(), marked)
}

/// S1. A raw read is costed over its own range, whatever else reads the
/// metric: `max` over 5 minutes within 35 ms costs the same beside a query
/// over an hour of its own metric and of another. It was counted as an hour's
/// scan, 360 ms, and got a chain: 136.6 cost/s, not 39.4.
#[tokio::test]
async fn s1_a_scan_is_costed_at_its_consumers_range() {
    let cost = |long: &'static str| {
        let entries = vec![every(MAX, 10_000, Some(35.0)), every(long, 10_000, None)];
        let min = json!({"summary_family": {"exact": "Min"}, "timing": "ingestion_time"});
        cost_without(entries, table(100.0, 1_000_000.0, 0.0), vec![min])
    };
    let (same, other) = (
        cost("min_over_time(m[1h])").await,
        cost("min_over_time(n[1h])").await,
    );
    assert_eq!((same.1, other.1), (0, 0));
    assert!((same.0 / other.0 - 1.0).abs() < 1e-2, "{same:?} {other:?}");
}

/// S2. Without a target: `max` over 5 and 7 minutes read the raw rows at the
/// least cost, 7.27 cost/s, not both through one range of 7 minutes (8.47).
#[tokio::test]
async fn s2_two_ranges_are_read_at_the_least_cost() {
    let entries = vec![
        every(MAX, 10_000, None),
        every("max_over_time(m[7m])", 10_000, None),
    ];
    let max = json!({"summary_family": {"exact": "Max"}, "timing": "ingestion_time"});
    let mut table = table(100.0, 4_000.0, 0.0);
    for entry in &mut table {
        if entry["operator"] == "SummaryMerge" {
            entry["ns_per_unit"] = json!(633.0);
        }
    }
    let (cost, _) = cost_without(entries, table, vec![max]).await;
    assert!((cost - 7.27).abs() < 0.05, "{cost}");
}

/// S3. A scan two queries share reads the longest range of the two, not an
/// hour because a third, on a chain, could read it. It costs the same as with
/// the third on another metric, at every target.
#[tokio::test]
async fn s3_a_shared_scan_is_costed_at_its_selected_readers_range() {
    for (scan_ns, range_ns) in [(100.0, 1.0), (100.0, 50.0), (30.0, 100.0)] {
        for bound in [None, Some(36.0), Some(80.0)] {
            let cost = |long: &'static str| {
                let entries = vec![
                    every(MAX, 10_000, bound),
                    every("max_over_time(m[4m])", 10_000, None),
                    every(long, 10_000, None),
                ];
                let mut table = table(range_ns, 100_000.0, 0.0);
                for entry in &mut table {
                    if entry["operator"] == "Scan" && entry["phase"] == "query_time" {
                        entry["ns_per_unit"] = json!(scan_ns);
                    }
                }
                let max = json!({"summary_family": {"exact": "Max"}, "timing": "ingestion_time"});
                let kept = json!({"operator": "Scan", "timing": "ingestion_time", "kept_across_evaluations": true});
                cost_without(entries, table, vec![max, kept])
            };
            let (same, other) = (
                cost("min_over_time(m[1h])").await,
                cost("min_over_time(n[1h])").await,
            );
            assert!(
                same.1 == other.1 && (same.0 / other.0 - 1.0).abs() < 1e-2,
                "{scan_ns} {range_ns} {bound:?}: {same:?} {other:?}"
            );
        }
    }
}

/// Plan `entries` with a query-time scan of 100 ns a sample and a range filter
/// of 1 ns, so that sharing a scan pays, without the candidates `excluded`.
async fn over_shared_scans(entries: Vec<Value>, scan_ns: f64, excluded: Vec<Value>) -> Planned {
    let workload = workload(entries, json!([])).unwrap();
    let mut table = table(1.0, 1_000_000.0, 0.0);
    for entry in &mut table {
        if entry["operator"] == "Scan" && entry["phase"] == "query_time" {
            entry["ns_per_unit"] = json!(scan_ns);
        }
    }
    let mut all = single_level();
    for exact in ["Max", "Min"] {
        all.push(json!({"summary_family": {"exact": exact}, "timing": "ingestion_time"}));
    }
    all.extend(excluded);
    let capabilities = DeploymentCapabilities {
        raw_data_retained: true,
        excluded_candidates: serde_json::from_value(Value::Array(all)).unwrap(),
        ..Default::default()
    };
    planned_with(&workload, &cost_model_1(table, json!({})), &capabilities)
        .await
        .unwrap_or_else(|error| panic!("{error}"))
}

/// The query-time scans of a plan, each its time per run, ms, ascending.
fn scans_ms(planned: &Planned) -> Vec<f64> {
    let nodes = planned.report["predicted_usage"]["per_node"].as_array();
    let mut scans: Vec<f64> = nodes
        .unwrap()
        .iter()
        .filter(|node| node["operator"] == "Scan")
        .filter_map(|node| node["query_ms_per_step"].as_f64())
        .filter(|&ms| ms > 0.0)
        .collect();
    scans.sort_by(f64::total_cmp);
    scans
}

/// The exclusion of raw rows kept in a store.
pub(crate) fn no_store() -> Value {
    json!({"operator": "Scan", "timing": "ingestion_time", "kept_across_evaluations": true})
}

/// S11. S8's store stays when the source does not say how many rows it holds. A
/// shifted copy nothing selects could read it whole, which cannot be costed then:
/// the copy is left out, not the store. 39,609 cost/s was selected, where the
/// store costs 3,916.
#[tokio::test]
async fn s11_a_store_stays_when_one_reader_cannot_be_costed() {
    let cost = |rows_held: Option<u64>| async move {
        let entries = vec![
            every(MIN, 10_000, None),
            every("max_over_time(m[5m] offset 1h)", 10_000, None),
        ];
        let mut workload = workload(entries, json!([])).unwrap();
        let data = workload.data_workload.as_mut().unwrap();
        data.sources.get_mut("m").unwrap().rows_held = rows_held;
        let mut table = table(0.0, 1_000.0, 0.0);
        for entry in &mut table {
            if entry["operator"] == "Scan" {
                let at_ingestion = entry["phase"] == "ingestion_time";
                entry["ns_per_unit"] = json!(if at_ingestion { 1_000.0 } else { 100_000.0 });
            }
        }
        table.push(json!({"operator": "TimeShift", "phase": "ingestion_time", "ns_per_unit": 1e9}));
        let capabilities = DeploymentCapabilities {
            raw_data_retained: true,
            excluded_candidates: serde_json::from_value(json!([
                {"operator": "SummaryTumblingWindowChain"},
                {"operator": "SummaryAgg"}
            ]))
            .unwrap(),
            ..Default::default()
        };
        let settings = cost_model_1(table, json!({}));
        let planned = planned_with(&workload, &settings, &capabilities).await;
        planned.unwrap().report["cost_per_second"].as_f64().unwrap()
    };
    let (declared, unknown) = (cost(Some(86_400_000)).await, cost(None).await);
    assert!(
        (unknown / declared - 1.0).abs() < 1e-9,
        "{unknown}, not {declared}"
    );
}

/// S9. As S1 under an offset: the rows pass a `TimeShift` at query time, which
/// reads what its reader reads. `max` over 5 minutes an hour ago, within 400
/// ms, costs the same beside an hour's range an hour ago of its own metric and
/// of another: 390 ms. It counted as 720 ms, so the plan kept it and marked it.
#[tokio::test]
async fn s9_a_shifted_scan_is_costed_at_its_readers_range() {
    for bound in [None, Some(400.0)] {
        let cost = |long: &'static str| {
            let short = "max_over_time(m[5m] offset 1h)";
            let entries = vec![every(short, 10_000, bound), every(long, 10_000, None)];
            let mut excluded = vec![
                json!({"operator": "SummaryTumblingWindowChain"}),
                json!({"operator": "SummaryAgg"}),
            ];
            excluded.push(no_store());
            cost_without(entries, table(100.0, 1_000_000.0, 0.0), excluded)
        };
        let same = cost("min_over_time(m[1h] offset 1h)").await;
        let other = cost("min_over_time(n[1h] offset 1h)").await;
        assert_eq!((same.1, other.1), (0, 0), "{bound:?}");
        assert!(
            (same.0 / other.0 - 1.0).abs() < 1e-2,
            "{bound:?}: {same:?} {other:?}"
        );
    }
}

/// S10. As S1 through a chain built at query time, which builds the windows
/// its reader reads: `max` over 5 minutes beside `max` over an hour, with only
/// such chains to read. Each costs its own range.
#[tokio::test]
async fn s10_a_query_time_chain_is_costed_at_its_readers_range() {
    for bound in [None, Some(60.0)] {
        let cost = |long: &'static str| {
            let entries = vec![every(MAX, 10_000, bound), every(long, 10_000, None)];
            let excluded = vec![
                json!({"aggregate_measure": "max", "timing": "query_time"}),
                json!({"operator": "SummaryAgg"}),
                json!({"operator": "SummaryTumblingWindowChain", "timing": "ingestion_time"}),
                no_store(),
            ];
            cost_without(entries, table(100.0, 1_000_000.0, 0.0), excluded)
        };
        let same = cost("max_over_time(m[1h])").await;
        let other = cost("max_over_time(n[1h])").await;
        assert_eq!((same.1, other.1), (0, 0), "{bound:?}");
        assert!(
            same.0 <= other.0 * (1.0 + 1e-2),
            "{bound:?}: {same:?} {other:?}"
        );
    }
}

/// S4. A scan shared by ranges of 4 minutes, 5 minutes and an hour reads the
/// hour, once: 3.6 million samples at 100 ns.
#[tokio::test]
async fn s4_a_shared_scan_reads_its_longest_reader() {
    let entries = vec![
        every(MAX, 10_000, None),
        every("max_over_time(m[4m])", 10_000, None),
        every("min_over_time(m[1h])", 10_000, None),
    ];
    let planned = over_shared_scans(entries, 100.0, vec![no_store()]).await;
    let scans = scans_ms(&planned);
    assert_eq!(scans.len(), 1, "{scans:?}");
    assert!((scans[0] - 360.0).abs() < 1.0, "{scans:?}");
}

/// S6. Each context has its own length: every 10 s ranges of 4 and 5 minutes,
/// every 20 s the same two and an hour. The scan of the first reads 5 minutes
/// (30 ms), that of the second the hour (360 ms).
#[tokio::test]
async fn s6_a_shared_scan_has_its_own_length_in_each_context() {
    let entries = vec![
        every(MAX, 10_000, None),
        every("max_over_time(m[4m])", 10_000, None),
        every(MAX, 20_000, None),
        every("max_over_time(m[4m])", 20_000, None),
        every("min_over_time(m[1h])", 20_000, None),
    ];
    let planned = over_shared_scans(entries, 100.0, vec![no_store()]).await;
    let scans = scans_ms(&planned);
    assert_eq!(scans.len(), 2, "{scans:?}");
    assert!((scans[0] - 30.0).abs() < 1.0, "{scans:?}");
    assert!((scans[1] - 360.0).abs() < 1.0, "{scans:?}");
}

/// S7. Raw rows kept in a store compete with the scans of each length: the
/// plan is the cheaper of the two, planned alone, and which one that is
/// changes with the cost of a scan.
#[tokio::test]
async fn s7_a_store_competes_with_the_scans_of_each_length() {
    let mut stores = BTreeSet::new();
    for scan_ns in [0.1, 1.0, 10.0, 100.0, 1_000.0, 10_000.0] {
        let entries = || {
            vec![
                every(MAX, 10_000, None),
                every("max_over_time(m[4m])", 10_000, None),
                every("min_over_time(m[1h])", 20_000, None),
            ]
        };
        let cost = |planned: &Planned| planned.report["cost_per_second"].as_f64().unwrap();
        let scan = json!({"operator": "Scan", "timing": "query_time"});
        let free = over_shared_scans(entries(), scan_ns, Vec::new()).await;
        let scanned = cost(&over_shared_scans(entries(), scan_ns, vec![no_store()]).await);
        let stored = cost(&over_shared_scans(entries(), scan_ns, vec![scan]).await);
        let least = scanned.min(stored);
        assert!(
            cost(&free) <= least * (1.0 + 1e-9),
            "{scan_ns}: {} scanned {scanned} stored {stored}",
            cost(&free)
        );
        stores.insert(stored < scanned);
    }
    assert_eq!(stores.len(), 2, "each wins somewhere");
}

/// S8. A store of raw rows is costed at what its selected readers read: the
/// queries of R2 may also scan at query time, and the plan is the cheaper of
/// the two, planned alone, though a copy nothing selects could read the whole
/// day. The store was costed for the day, so a scan was chosen where the store
/// is cheaper.
#[tokio::test]
async fn s8_a_store_is_costed_for_the_readers_it_has() {
    let mut stores = BTreeSet::new();
    for range_ns in [
        10.0, 30.0, 100.0, 300.0, 1_000.0, 3_000.0, 10_000.0, 100_000.0,
    ] {
        let cost = |without: Option<Value>| {
            let mut workload = workload(
                vec![
                    every(MIN, 10_000, None),
                    every("max_over_time(m[5m] offset 1h)", 10_000, None),
                ],
                json!([]),
            )
            .unwrap();
            let data = workload.data_workload.as_mut().unwrap();
            data.sources.get_mut("m").unwrap().rows_held = Some(86_400_000);
            let mut excluded = vec![
                json!({"operator": "SummaryTumblingWindowChain"}),
                json!({"operator": "SummaryAgg"}),
            ];
            excluded.extend(without);
            let capabilities = DeploymentCapabilities {
                raw_data_retained: true,
                excluded_candidates: serde_json::from_value(Value::Array(excluded)).unwrap(),
                ..Default::default()
            };
            let mut table = table(0.0, 1_000.0, 0.0);
            for entry in &mut table {
                if entry["operator"] == "Scan" {
                    let at_ingestion = entry["phase"] == "ingestion_time";
                    entry["ns_per_unit"] = json!(if at_ingestion { 1_000.0 } else { range_ns });
                }
            }
            table.push(
                json!({"operator": "TimeShift", "phase": "ingestion_time", "ns_per_unit": 1e9}),
            );
            async move {
                let settings = cost_model_1(table, json!({}));
                let planned = planned_with(&workload, &settings, &capabilities).await;
                let planned = planned.unwrap_or_else(|error| panic!("{error}"));
                planned.report["cost_per_second"].as_f64().unwrap()
            }
        };
        let free = cost(None).await;
        let stored = cost(Some(json!({"operator": "Scan", "timing": "query_time"}))).await;
        let scanned = cost(Some(no_store())).await;
        assert!(
            free <= stored.min(scanned) * (1.0 + 1e-9),
            "{range_ns}: {free} stored {stored} scanned {scanned}"
        );
        stores.insert(stored < scanned);
    }
    assert_eq!(stores.len(), 2, "each wins somewhere");
}

/// X4. Latency targets keep the selection small: eight queries over ranges
/// of their own, each within a bound only its chain meets, and a group over
/// them no plan meets. Executions only one query may read add no variable
/// for its reads, so the last solve has fewer variables than the model
/// without targets (191 and 438), and the solves stay few (11).
#[tokio::test]
async fn x4_targets_no_plan_meets_keep_the_model_small() {
    let (table, all) = conflict().await;
    let chain = (all[0].latency_ms[0] + 9.0 * all[1].latency_ms[0]) / 10.0;
    let solved = |bound: Option<f64>, group: Option<f64>| {
        let entries = (0..8)
            .map(|q| {
                let query = format!("max_over_time(m[{}m])", 5 + q);
                every(&query, 10_000, bound.map(|ms| ms * (5 + q) as f64 / 5.0))
            })
            .collect();
        let groups = match group {
            Some(ms) => json!([{"query_indices": [0, 1, 2, 3, 4, 5, 6, 7], "max_latency_ms": ms}]),
            None => json!([]),
        };
        let workload = workload(entries, groups).unwrap();
        let settings: CostInputs =
            serde_json::from_value(with_cores(table.clone(), Some(1))).unwrap();
        let capabilities = DeploymentCapabilities {
            raw_data_retained: true,
            excluded_candidates: serde_json::from_value(Value::Array(single_level())).unwrap(),
            ..Default::default()
        };
        let models = PlanningModels::builtin()
            .with_cost_inputs(&settings)
            .with_deployment_capabilities(&capabilities);
        let entries: Vec<_> = workload.query_workload.entries().collect();
        let data = workload.data_workload.clone().unwrap();
        let roots = lower_promql_roots(&workload).unwrap();
        let groups = &workload.query_workload.group_latency_bounds;
        let search = PlanSearchSettings::default();
        let run = run_planning(roots, &entries, groups, &data, models, search).unwrap();
        let (_, selection) = run.selection.expect("a plan is selected");
        (selection.milp_solve_count, selection.milp_variable_count)
    };
    let without = solved(None, None);
    // Targets that are met take more than one solve, and all are counted.
    let met = solved(Some(chain), None);
    assert!((2..=4).contains(&met.0), "solves: {met:?}");
    let bounded = solved(Some(chain), Some(1.0));
    assert!(
        bounded.1 < without.1,
        "variables with the targets and without: {bounded:?}, {without:?}"
    );
    assert!(bounded.0 <= 12, "solves: {bounded:?}");
}

/// X3. Raw rows kept at ingestion time, read back 5 minutes by one query
/// and 1 h 5 min by another (an offset), and which a reader the plan does
/// not select (the shifted rows, kept at ingestion too) could read without
/// a bound: the store retains what the selected readers read, so the plan
/// installs.
#[tokio::test]
async fn x3_a_raw_store_retains_what_its_selected_readers_read() {
    let mut workload = workload(
        vec![
            every(MAX, 10_000, None),
            every("max_over_time(m[5m] offset 1h)", 10_000, None),
        ],
        json!([]),
    )
    .unwrap();
    // A day of rows, which a store read without a bound is costed at.
    let data = workload.data_workload.as_mut().unwrap();
    data.sources.get_mut("m").unwrap().rows_held = Some(86_400_000);
    // Only raw rows kept at ingestion time.
    let capabilities = DeploymentCapabilities {
        raw_data_retained: true,
        excluded_candidates: serde_json::from_value(json!([
            {"operator": "Scan", "timing": "query_time"},
            {"operator": "SummaryTumblingWindowChain"},
            {"operator": "SummaryAgg"}
        ]))
        .unwrap(),
        ..Default::default()
    };
    // A shifted copy of them at ingestion time is possible but dear.
    let mut table = table(1.0, 1_000_000.0, 0.0);
    table.push(json!({"operator": "TimeShift", "phase": "ingestion_time", "ns_per_unit": 1e9}));
    let settings = cost_model_1(table, json!({}));
    let selected = planned_with(&workload, &settings, &capabilities)
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    let dag = serde_json::to_value(&selected.plan.dag).unwrap();
    let retained: Vec<u64> = dag["nodes"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|node| !node["payload"]["NonASAP"]["Scan"].is_null())
        .map(|node| node["retention_ms"].as_u64().unwrap())
        .collect();
    assert_eq!(retained, [3_900_000]);
}
