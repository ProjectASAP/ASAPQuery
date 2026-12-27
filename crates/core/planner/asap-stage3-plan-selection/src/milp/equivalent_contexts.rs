//! Symmetry reduction of the selection MILP: a copy of an equivalent
//! evaluation context shares the original's variables
//! ([`copies_in_equivalent_contexts`]), so HiGHS does not branch over each
//! copy.

use std::collections::{BTreeMap, BTreeSet, HashMap};

use asap_types::accuracy::AccuracyTarget;
use asap_types::plan::PhysicalCandidateId;
use asap_types::stages::{ExecutionContextId, MemoGroupId, PhysicalEdgeId};

use super::accuracy::{AccuracyRules, RootLimits};
use super::model::SelectionInputs;
use super::COST_RELATIVE_TOLERANCE;
use crate::selectable::{QueryId, ReadBack};

/// Per execution, edge (by position) and query, the one whose MILP
/// variables it takes: itself unless it is in a copy of an equivalent
/// context ([`copies_in_equivalent_contexts`]).
///
/// Example: the same query every 60 s (Q0) and every 300 s (Q1): each
/// execution and edge of the 300 s context maps to its counterpart in the
/// 60 s one, and `original_of_query` is `[Q0, Q0]`.
pub(crate) struct SharedVariables {
    /// By position in `SelectableExecutions::executions`.
    pub(crate) original_of_execution: Vec<usize>,
    /// By position in `SelectableExecutions::edges`.
    pub(crate) original_of_edge: Vec<usize>,
    /// By [`QueryId`].
    pub(crate) original_of_query: Vec<QueryId>,
}

/// An execution as a root evaluation context sees it: its own (or a copy
/// streamed for one of its queries), by position among the context's
/// executions, or one outside every evaluation context
/// (`Materialized(v)` or an ingestion pipeline), by position in
/// `SelectableExecutions::executions`, which every context reading it
/// shares.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
enum ExecutionInContext {
    Own(usize),
    Shared(usize),
}

/// What two equivalent contexts have alike, up to their costs' common
/// multiple $\alpha$: per execution (ascending, so by candidate) its
/// candidate and how far back it reads, whether it is kept and costed, its least retention, and
/// per input the memo edges into it from each producer, costed or not; and
/// the sorted signatures of its queries ([`QuerySignature`]).
#[derive(Debug, PartialEq, Eq, Hash)]
struct ContextKey<'a> {
    executions: Vec<ExecutionKey>,
    queries: Vec<QuerySignature<'a>>,
}

/// One execution's part of a [`ContextKey`].
#[derive(Debug, PartialEq, Eq, Hash)]
struct ExecutionKey {
    candidate: PhysicalCandidateId,
    read_back: Option<ReadBack>,
    kept: bool,
    costed: bool,
    least_retention_ms: Option<u64>,
    /// Per input, each edge into it: (memo edge, producer, costed).
    inputs: Vec<Vec<(PhysicalEdgeId, ExecutionInContext, bool)>>,
}

/// A query's part of a [`ContextKey`].
#[derive(Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
struct QuerySignature<'a> {
    /// Per output, the executions that may answer it.
    answering_executions_per_output: Vec<Vec<ExecutionInContext>>,
    /// The groups it may read only exactly.
    exact_only_groups: Option<&'a BTreeSet<MemoGroupId>>,
    /// Its retained span (`SelectableExecutions::retained_span_ms_of_query`):
    /// its range-evaluation span, or its refresh interval when the data
    /// plane caches final query results.
    retained_span_ms: u64,
    /// Its accuracy target, by index among the workload's distinct targets
    /// ([`AccuracyTarget`] holds floats: metric, ε, δ and scope all equal).
    accuracy_target_index: usize,
    /// Per output, what (K)'s root check bounds it by
    /// ([`AccuracyRules::root_limits`]); `None` without a target. Equal
    /// limits give equal root rows: two queries at δ = 0.01 per value
    /// returning 10 and 100 values have equal limits, over a whole result
    /// they do not; an operator root and an operand of `scalar(...) * 2`
    /// allow different metrics.
    root_limits_per_output: Vec<Option<&'a RootLimits>>,
}

/// Which executions, edges and queries share variables
/// ([`SharedVariables`]): a root evaluation context (no request anchor)
/// equivalent to an earlier one is a copy of it, and so are its
/// executions, edges and queries. A root context's executions include
/// those of the contexts streaming copies for its queries
/// (`SelectableExecutions::streamed_for_query`). Two such contexts are
/// equivalent when they have the same [`ContextKey`] (the same candidates,
/// kept alike, the same memo edges from producers that correspond, in the
/// context or the same execution outside every evaluation context, and
/// queries that pair up with the same output executions, exact-only
/// groups, span, accuracy target and root limits of (K) at each output
/// (`rules`), so the accuracy constraint (K) has the same rows in both)
/// and every cost the MILP reads in one (of a kept execution, or of an edge
/// between two kept ones) is the same multiple $\alpha > 0$ of the
/// other's, to [`COST_RELATIVE_TOLERANCE`] of the copy's largest such
/// cost. Each query belongs to its own evaluation context
/// (`SelectableExecutions::evaluation_context`), wherever its answering
/// executions run. Contexts are bucketed by key, so only the cost check
/// compares two contexts.
///
/// Why some optimum survives: from an optimal plan, give both contexts the
/// selection of the one whose own cost $A$ or $B$ is lower, say $A$. The
/// copied context then costs $\alpha A \le \alpha B$, the retention $h_v$
/// and raw data $r_s$ (each the most of their readers' needs, equal in both
/// copies) do not grow, and an execution outside them that only the other
/// selection read is left out at no cost; with $B \le A$ symmetrically. So
/// some optimum selects alike in both, and sharing their variables keeps
/// it, to the tolerance the costs are compared to: each copied cost the
/// MILP reads (of a kept execution, or of an edge between two kept ones)
/// within 1e-12 of the largest of them of $\alpha$ times its original. The
/// exchange needs $\alpha > 0$.
///
/// Example: the same queries every 60 s and every 300 s (one user each):
/// the 300 s context's executions cost 1/5 of the 60 s ones' and share
/// their variables.
///
/// A context with a query of `in_latency_rows` (by position in the
/// workload) is no copy and has none: the model's latency rows read those
/// queries, and the selection that is cheaper for one context may break a
/// row of the other. Example: the same query every 10 s without a bound and
/// every 20 s within 15 ms: only the second needs the faster plan.
pub(crate) fn copies_in_equivalent_contexts<'a>(
    inputs: &SelectionInputs<'a>,
    kept: &[bool],
    rules: Option<&'a AccuracyRules>,
    in_latency_rows: &BTreeSet<usize>,
) -> SharedVariables {
    let selectable = inputs.selectable;
    let costs = inputs.costs;
    let executions = selectable.executions();
    let edges = selectable.edges();
    let mut shared = SharedVariables {
        original_of_execution: (0..executions.len()).collect(),
        original_of_edge: (0..edges.len()).collect(),
        original_of_query: (0..inputs.entries.len()).map(QueryId).collect(),
    };
    // Each evaluation context's queries; a query without an output has
    // none.
    let mut queries_of: BTreeMap<ExecutionContextId, Vec<QueryId>> = BTreeMap::new();
    for query in (0..inputs.entries.len()).map(QueryId) {
        if let Some(context) = selectable.evaluation_context(query) {
            queries_of.entry(context).or_default().push(query);
        }
    }
    // Per query, each output's answering executions and its root limits.
    let mut outputs_of: BTreeMap<QueryId, Vec<_>> = BTreeMap::new();
    for (query_id, group, answering) in selectable.answered_outputs() {
        let limits = rules.and_then(|rules| rules.root_limits(query_id, group));
        outputs_of
            .entry(query_id)
            .or_default()
            .push((answering, limits));
    }
    // Each query's accuracy target, as an index among the distinct ones.
    let mut targets: Vec<&AccuracyTarget> = Vec::new();
    let target_of_query: Vec<usize> = inputs
        .entries
        .iter()
        .map(|entry| {
            let target = &entry.requirements.accuracy;
            targets
                .iter()
                .position(|&known| known == target)
                .unwrap_or_else(|| {
                    targets.push(target);
                    targets.len() - 1
                })
        })
        .collect();
    // Each root evaluation context's own executions, and each query's
    // copies (the executions of the context streaming for it alone,
    // `SelectableExecutions::streamed_for_query`), each by candidate.
    let mut own_of: BTreeMap<ExecutionContextId, Vec<usize>> = BTreeMap::new();
    let mut copies_of: BTreeMap<QueryId, Vec<usize>> = BTreeMap::new();
    for (index, execution) in executions.iter().enumerate() {
        if selectable.is_root_evaluation_context(execution.context) {
            own_of.entry(execution.context).or_default().push(index);
        } else if let Some(query) = selectable.streamed_for_query(execution.context) {
            copies_of.entry(query).or_default().push(index);
        }
    }
    let by_candidate = |indexes: &mut Vec<usize>| {
        indexes.sort_unstable_by_key(|&index| executions[index].candidate);
    };
    // What orders `query`'s copies among its root context's, with nothing
    // that depends on positions: per output, each answering execution's
    // candidate and whether it runs in the root context, in the query's
    // copy context or elsewhere; its exact-only groups, span and target;
    // and the candidates of its copies. Two contexts listing the same
    // queries in another order (10 s: the hour, then the minute; 20 s: the
    // minute, then the hour) order their copies alike.
    let order_of_copies = |root: ExecutionContextId, query: QueryId| {
        let answering: Vec<Vec<(u8, PhysicalCandidateId)>> = outputs_of
            .get(&query)
            .into_iter()
            .flatten()
            .map(|(answering, _)| {
                answering
                    .iter()
                    .map(|&index| {
                        let context = executions[index].context;
                        let runs_in = if context == root {
                            0
                        } else if selectable.streamed_for_query(context) == Some(query) {
                            1
                        } else {
                            2
                        };
                        (runs_in, executions[index].candidate)
                    })
                    .collect()
            })
            .collect();
        let copies: Vec<PhysicalCandidateId> = copies_of
            .get(&query)
            .into_iter()
            .flatten()
            .map(|&index| executions[index].candidate)
            .collect();
        (
            answering,
            inputs
                .physical
                .logical_candidates
                .exact_only_groups_of_query
                .get(query.0),
            selectable.retained_span_ms_of_query()[query.0],
            target_of_query[query.0],
            copies,
            query,
        )
    };
    // Each root evaluation context's executions: its own, then its queries'
    // copies in `order_of_copies` order; and per execution its root
    // context and position among them.
    let mut executions_of: BTreeMap<ExecutionContextId, Vec<usize>> = BTreeMap::new();
    let mut root_and_position: Vec<Option<(ExecutionContextId, usize)>> =
        vec![None; executions.len()];
    for (root, mut members) in own_of {
        by_candidate(&mut members);
        let mut queries: Vec<QueryId> = queries_of.get(&root).cloned().unwrap_or_default();
        queries.sort_by_cached_key(|&query| order_of_copies(root, query));
        for query in queries {
            if let Some(mut copies) = copies_of.get(&query).cloned() {
                by_candidate(&mut copies);
                members.extend(copies);
            }
        }
        for (position, &index) in members.iter().enumerate() {
            root_and_position[index] = Some((root, position));
        }
        executions_of.insert(root, members);
    }
    // `index` as root context `context` sees it; `None` for one in another
    // evaluation context (a request context, or another root context or its
    // copy contexts), which no copy shares.
    let in_context = |context: ExecutionContextId, index: usize| match root_and_position[index] {
        Some((root, position)) if root == context => Some(ExecutionInContext::Own(position)),
        _ => selectable
            .context(executions[index].context)
            .is_outside_evaluations()
            .then_some(ExecutionInContext::Shared(index)),
    };
    let signature = |context: ExecutionContextId, query: QueryId| -> Option<QuerySignature<'a>> {
        // A query has an evaluation context exactly when it has an output reference.
        let outputs = outputs_of[&query]
            .iter()
            .map(|(answering, _)| {
                answering
                    .iter()
                    .map(|&index| in_context(context, index))
                    .collect::<Option<Vec<_>>>()
            })
            .collect::<Option<Vec<_>>>()?;
        Some(QuerySignature {
            answering_executions_per_output: outputs,
            root_limits_per_output: outputs_of[&query]
                .iter()
                .map(|&(_, limits)| limits)
                .collect(),
            exact_only_groups: inputs
                .physical
                .logical_candidates
                .exact_only_groups_of_query
                .get(query.0),
            retained_span_ms: inputs.selectable.retained_span_ms_of_query()[query.0],
            accuracy_target_index: target_of_query[query.0],
        })
    };
    // `context`'s key, and its queries in the order of their signatures in
    // it.
    let key_of = |context: ExecutionContextId| -> Option<(ContextKey<'a>, Vec<QueryId>)> {
        let executions = executions_of[&context]
            .iter()
            .map(|&index| {
                let inputs = (0..selectable.input_count(index))
                    .map(|input| {
                        selectable
                            .edges_into(index, input)
                            .iter()
                            .map(|&position| {
                                let edge = edges[position];
                                Some((
                                    edge.edge,
                                    in_context(context, edge.producer)?,
                                    costs.per_edge[position].is_some(),
                                ))
                            })
                            .collect::<Option<Vec<_>>>()
                    })
                    .collect::<Option<Vec<_>>>()?;
                Some(ExecutionKey {
                    candidate: executions[index].candidate,
                    read_back: executions[index].read_back,
                    kept: kept[index],
                    costed: costs.per_execution[index].is_ok(),
                    least_retention_ms: costs.least_retention_ms_per_execution[index],
                    inputs,
                })
            })
            .collect::<Option<Vec<_>>>()?;
        let mut queries = queries_of
            .get(&context)
            .into_iter()
            .flatten()
            .map(|&query| Some((signature(context, query)?, query)))
            .collect::<Option<Vec<_>>>()?;
        queries.sort();
        let (queries, in_signature_order) = queries.into_iter().unzip();
        Some((
            ContextKey {
                executions,
                queries,
            },
            in_signature_order,
        ))
    };
    // Whether every cost of `copy` the MILP reads is the same multiple
    // α > 0 of `original`'s, their executions and edges paired in order
    // (equal keys), to `COST_RELATIVE_TOLERANCE` of the copy's largest such
    // cost, α taken from that pair. Only kept executions and edges between
    // two kept ones count (equal keys keep them alike in both): a left-out
    // execution has no cost in the MILP, and one costing 1e12 would
    // otherwise allow each kept cost an error of 1. An edge cost is the consumer's cost through one producer
    // less its own, a small difference of large costs that keeps their
    // rounding: 2.8110024e-9 − 2.8110047e-9 in a 60 s context and the same
    // over 5 in a 300 s one are −2.3556e-15 and −4.7112e-16, a ratio of
    // 0.200000000026, off by far more than 1e-12 of themselves but not of
    // the context's costs.
    let proportional_costs = |original: ExecutionContextId, copy: ExecutionContextId| {
        let mut pairs: Vec<(f64, f64)> = Vec::new();
        for (&a, &b) in executions_of[&original].iter().zip(&executions_of[&copy]) {
            if !kept[a] {
                continue;
            }
            if let (Ok(cost_a), Ok(cost_b)) = (&costs.per_execution[a], &costs.per_execution[b]) {
                pairs.push((*cost_a, *cost_b));
            }
            for input in 0..selectable.input_count(a) {
                for (&edge_a, &edge_b) in selectable
                    .edges_into(a, input)
                    .iter()
                    .zip(selectable.edges_into(b, input))
                {
                    if !kept[edges[edge_a].producer] {
                        continue;
                    }
                    if let (Some(cost_a), Some(cost_b)) =
                        (costs.per_edge[edge_a], costs.per_edge[edge_b])
                    {
                        pairs.push((cost_a, cost_b));
                    }
                }
            }
        }
        let Some(&(largest_a, largest_b)) =
            pairs.iter().max_by(|x, y| x.1.abs().total_cmp(&y.1.abs()))
        else {
            return true;
        };
        if largest_a == 0.0 || largest_b == 0.0 {
            return pairs.iter().all(|&(a, b)| a == 0.0 && b == 0.0);
        }
        let alpha = largest_b / largest_a;
        if alpha <= 0.0 {
            return false;
        }
        let tolerance = COST_RELATIVE_TOLERANCE * largest_b.abs();
        pairs
            .iter()
            .all(|&(a, b)| (b - alpha * a).abs() <= tolerance)
    };
    // Per key, the originals, each with its queries in signature order.
    let mut originals_of_key: HashMap<ContextKey<'a>, Vec<(ExecutionContextId, Vec<QueryId>)>> =
        HashMap::new();
    for &copy in executions_of.keys() {
        let Some((key, copy_queries)) = key_of(copy) else {
            continue;
        };
        if copy_queries
            .iter()
            .any(|query| in_latency_rows.contains(&query.0))
        {
            continue;
        }
        let originals = originals_of_key.entry(key).or_default();
        let Some((original, original_queries)) = originals
            .iter()
            .find(|(original, _)| proportional_costs(*original, copy))
        else {
            originals.push((copy, copy_queries));
            continue;
        };
        let original = *original;
        for (&a, &b) in executions_of[&original].iter().zip(&executions_of[&copy]) {
            shared.original_of_execution[b] = a;
            for input in 0..selectable.input_count(b) {
                for (&edge_a, &edge_b) in selectable
                    .edges_into(a, input)
                    .iter()
                    .zip(selectable.edges_into(b, input))
                {
                    shared.original_of_edge[edge_b] = edge_a;
                }
            }
            // Implied by the key: an execution of a root context is read
            // only by consumers in that context, whose in-edges the key
            // pairs.
            debug_assert_eq!(
                selectable.edges_out_of(a).len(),
                selectable.edges_out_of(b).len()
            );
        }
        // Equal keys: the queries pair up in signature order.
        for (&a, b) in original_queries.iter().zip(copy_queries) {
            shared.original_of_query[b.0] = a;
        }
    }
    shared
}
