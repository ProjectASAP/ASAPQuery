//! Every plan the selection chooses from, for tests that check its choice.

use std::collections::BTreeMap;

use asap_cost::CostInputs;
use asap_types::deployment_capabilities::FinalResultsCache;
use asap_types::plan::physical_asap_dag::PhysicalASAPDAG;
use asap_types::stages::{MemoGroupId, PhysicalASAPMemoCandidates};
use asap_types::workload::{DataWorkload, QueryWorkloadEntry};

use crate::cost::execution_costs;
use crate::milp::model::{SelectionInputs, SolvedSelection};
use crate::plan::plan_of;
use crate::selectable::{Execution, QueryId, SelectableExecutions};

/// Every plan [`select_plan`](crate::select_plan) may return for `entries`
/// under cost model 1, each once, found without the MILP: one producer per
/// input of each selected execution, in every way. Exponential: for a few
/// queries with few candidates. How far back an execution's output goes
/// ([`Execution::read_back`]) is not part of a plan and is left out.
pub fn every_plan(
    physical: &PhysicalASAPMemoCandidates,
    entries: &[QueryWorkloadEntry],
    data: &DataWorkload,
    cost_inputs: &CostInputs,
) -> Vec<PhysicalASAPDAG> {
    let outputs: Vec<(QueryId, MemoGroupId)> = physical
        .logical_candidates
        .memo
        .output_groups()
        .into_iter()
        .map(|(query, group)| (QueryId(query), group))
        .collect();
    let selectable =
        SelectableExecutions::new(physical, entries, &outputs, FinalResultsCache::NotCached);
    let costs = execution_costs(physical, &selectable, entries, data, cost_inputs);
    let inputs = SelectionInputs {
        physical,
        entries,
        selectable: &selectable,
        costs: &costs,
        kept_query_time_results: cost_inputs.data_plane_execution.kept_query_time_results,
        answer_cache: cost_inputs.data_plane_execution.answer_cache,
        theta_dominance: cost_inputs.latency_selection_checks.theta_dominance,
    };
    let costed = |index: usize| costs.per_execution[index].is_ok();
    let of_any_length = |index: usize| of_any_length(selectable.executions()[index]);
    let mut producers: BTreeMap<(Execution, usize), BTreeMap<_, usize>> = BTreeMap::new();
    for (position, edge) in selectable.edges().iter().enumerate() {
        if costed(edge.consumer) && costed(edge.producer) && costs.per_edge[position].is_some() {
            let input = physical.edge(edge.edge).input_index_of_consumer;
            let of_input = producers.entry((of_any_length(edge.consumer), input));
            let producer = (edge.edge, of_any_length(edge.producer));
            of_input.or_default().entry(producer).or_insert(position);
        }
    }
    let answering = selectable.answering().iter().map(|(query, executions)| {
        let costed = executions.iter().filter(|&&index| costed(index));
        let by_execution = costed.map(|&index| (of_any_length(index), index));
        (*query, by_execution.collect())
    });
    let mut search = Enumeration {
        inputs: &inputs,
        answering: answering.collect(),
        producers: producers
            .into_iter()
            .map(|(input, producers)| {
                let of_input = producers.into_iter();
                (
                    input,
                    of_input.map(|((_, p), position)| (p, position)).collect(),
                )
            })
            .collect(),
        selected: BTreeMap::new(),
        edges: Vec::new(),
        outputs: Vec::new(),
        selections: Vec::new(),
    };
    search.answer_next_query();
    // One with a cycle is no plan.
    let plans = search.selections.iter();
    plans
        .filter_map(|selection| plan_of(physical, selection, &outputs).ok())
        .collect()
}

fn of_any_length(execution: Execution) -> Execution {
    Execution {
        read_back: None,
        ..execution
    }
}

/// A selection being built, and those finished. An execution stands for all
/// its lengths; a position, of an execution or an edge, is any one of them.
struct Enumeration<'a> {
    inputs: &'a SelectionInputs<'a>,
    /// Per query output, the executions that may answer it.
    answering: Vec<(QueryId, BTreeMap<Execution, usize>)>,
    /// Per execution and input, its producers with the edge.
    producers: BTreeMap<(Execution, usize), Vec<(Execution, usize)>>,
    /// The selected executions with how many readers each has.
    selected: BTreeMap<Execution, usize>,
    edges: Vec<usize>,
    outputs: Vec<(QueryId, usize)>,
    selections: Vec<SolvedSelection>,
}

impl Enumeration<'_> {
    fn answer_next_query(&mut self) {
        let Some((query, executions)) = self.answering.get(self.outputs.len()).cloned() else {
            return self.finish();
        };
        for (execution, index) in executions {
            self.outputs.push((query, index));
            self.read(execution, &[]);
            self.outputs.pop();
        }
    }

    fn finish(&mut self) {
        let (edges, outputs) = (self.edges.clone(), self.outputs.clone());
        let mut selection = SolvedSelection::of(self.inputs, Vec::new(), edges, outputs);
        selection.executions = self.selected.keys().copied().collect();
        for edge in &mut selection.edges {
            edge.consumer = of_any_length(edge.consumer);
            edge.producer = of_any_length(edge.producer);
        }
        for output in &mut selection.outputs {
            *output = of_any_length(*output);
        }
        self.selections.push(selection);
    }

    /// Adds a reader to `execution`, then finds a producer for each of `open`
    /// (an execution and its input) and, when it is new, of its own inputs.
    fn read(&mut self, execution: Execution, open: &[(Execution, usize)]) {
        let physical = self.inputs.physical;
        let candidate = &physical.physical_candidates[execution.candidate.0];
        let readers = self.selected.get(&execution).copied().unwrap_or(0);
        if readers > 0 && candidate.physical_properties.has_one_reader_per_context() {
            return;
        }
        let mut open = open.to_vec();
        if readers == 0 {
            let inputs = 0..physical.input_count(execution.candidate);
            open.extend(inputs.map(|input| (execution, input)));
        }
        self.selected.insert(execution, readers + 1);
        self.produce(&open);
        match readers {
            0 => self.selected.remove(&execution),
            _ => self.selected.insert(execution, readers),
        };
    }

    fn produce(&mut self, open: &[(Execution, usize)]) {
        let Some((input, open)) = open.split_last() else {
            return self.answer_next_query();
        };
        for (producer, position) in self.producers.get(input).cloned().unwrap_or_default() {
            self.edges.push(position);
            self.read(producer, open);
            self.edges.pop();
        }
    }
}
