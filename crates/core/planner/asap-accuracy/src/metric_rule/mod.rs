//! The error metrics of a memo (concepts doc, section 4, "Metric rule"):
//! each candidate's error contract per metric, the metrics each group's
//! output may be off in, each sketch readout's error metric; the metric
//! rule on edges ([`ErrorMetricsOfMemo::edge_meets_logical_requirements`],
//! in `logical_edge`) and per query
//! ([`ErrorMetricsOfMemo::exact_only_groups_of_query`]).

use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet};

use asap_types::accuracy::{AccuracyMetric, AccuracyTarget};
use asap_types::ir::operator::AggIntent;
use asap_types::ir::{NonASAPOp, Operator, QueryRoot, ScalarExpr, Slot};
use asap_types::stages::{CandidateForMemoGroupId, Memo, MemoGroupId};
use asap_types::summary_type::SketchStatistic;
use asap_types::workload::{FreeVariableDomain, FreeVariableValue};

use crate::error_contract::{error_contract, ErrorContract};
use crate::estimate_dependence::{takes_each_value_from_one_input, values_chosen_by_estimate};
use crate::readout::sketch_readout_error_metric;
use crate::readout_caps::caps;

/// Per metric, in `AccuracyMetric::ALL` order: a candidate's error
/// contract in it; `None` = no contract.
pub(crate) type ErrorContractPerMetric = [Option<ErrorContract>; AccuracyMetric::COUNT];

/// The error metrics of one memo state, built once per memo state before
/// an edge pass; Stage 3 reads the same contracts.
pub struct ErrorMetricsOfMemo {
    /// [group][candidate][metric]: the candidate's error contract; `None` =
    /// no contract.
    pub(crate) error_contract: Vec<Vec<ErrorContractPerMetric>>,
    /// [group]: the error metrics its output may have, in
    /// `AccuracyMetric::ALL` order; `None` = no query with a target reaches
    /// it (no metric rule applies there).
    error_metrics_allowed_at_output: Vec<Option<Vec<AccuracyMetric>>>,
    /// [group][candidate]: the error metric of a sketch readout; `None` =
    /// not a sketch readout, or one whose summary type has no guarantee
    /// for the statistic it reads.
    readout_error_metric: Vec<Vec<Option<AccuracyMetric>>>,
    /// [group]: whether which values its output holds is chosen by
    /// estimates ([`values_chosen_by_estimate`]).
    values_chosen_by_estimate: Vec<bool>,
    /// [group]: the levels of the quantile-level choices read by the
    /// aggregates above it ([`quantile_levels_below_choices`]); empty for
    /// most groups.
    quantile_levels_of_choices_above: Vec<Vec<f64>>,
}

impl ErrorMetricsOfMemo {
    /// The error metrics of `memo`, whose topological order is `order`
    /// (`Memo::topological_order`). A group's output may have the metrics
    /// the queries with a target reaching it allow: a query root allows
    /// its target's metrics ([`query_roots_with_target`]); a candidate's
    /// input those its output allows that its error contract passes to it;
    /// a group the union over its consumers. These are the metrics of the
    /// readout caps' walk (`readout_caps`), which also reaches a group
    /// through inputs the output does not depend on. A metric only such an
    /// input would allow is not added here: a readout's edge into such a
    /// consumer is admitted by [`Self::error_metrics_allowed_on_input`],
    /// and widening a whole group for it would admit every alternative
    /// readout of the group (`avg` of a relative quantile: 62 → 455
    /// MILP variables, the same plan).
    pub fn of(memo: &Memo, order: &[MemoGroupId]) -> Self {
        let error_contract: Vec<Vec<ErrorContractPerMetric>> = memo
            .groups()
            .iter()
            .map(|group| {
                group
                    .candidates
                    .iter()
                    .map(|candidate| {
                        AccuracyMetric::ALL.map(|metric| {
                            error_contract(memo, &candidate.expression.operator, metric)
                        })
                    })
                    .collect()
            })
            .collect();
        let error_metrics_allowed_at_output = caps(memo, &error_contract, order)
            .into_iter()
            .map(|caps| {
                caps.map(|caps| {
                    AccuracyMetric::ALL
                        .into_iter()
                        .filter(|metric| caps.contains_key(metric))
                        .collect()
                })
            })
            .collect();
        let readout_error_metric = memo
            .groups()
            .iter()
            .map(|group| {
                group
                    .candidates
                    .iter()
                    .map(|candidate| sketch_readout_error_metric(memo, candidate))
                    .collect()
            })
            .collect();
        Self {
            error_contract,
            error_metrics_allowed_at_output,
            readout_error_metric,
            values_chosen_by_estimate: values_chosen_by_estimate(memo, order),
            quantile_levels_of_choices_above: quantile_levels_below_choices(memo, order),
        }
    }

    /// The statistics a readout of `statistic` in group `group` must hold
    /// for: `statistic`, and, when it reads a level of a quantile-level
    /// choice an aggregate above it reads, every level of that choice. Pass
    /// 1 sizes `Quantile { q: FreeVariable }` by the choice's largest level, and
    /// the build must serve every alternative alone. Without such a choice
    /// (the common case) it borrows `statistic`, allocating nothing.
    ///
    /// Example: below `approx_percentile_cont(bytes, {0.5, 0.99})`, the
    /// readout of the 0.99 quantile holds for the 0.99 and the 0.5
    /// quantile; a readout of the 0.9 quantile, for the 0.9 quantile only.
    pub(crate) fn statistics_held_for<'a>(
        &self,
        group: MemoGroupId,
        statistic: &'a SketchStatistic,
    ) -> Cow<'a, [SketchStatistic]> {
        let levels = self
            .quantile_levels_of_choices_above
            .get(group.0 as usize)
            .map_or(&[][..], Vec::as_slice);
        match statistic {
            SketchStatistic::Quantile { q } if levels.contains(q) => Cow::Owned(
                levels
                    .iter()
                    .map(|&q| SketchStatistic::Quantile { q })
                    .collect(),
            ),
            _ => Cow::Borrowed(std::slice::from_ref(statistic)),
        }
    }

    /// `candidate`'s error contract in `metric`; `None` when it has none.
    pub fn error_contract(
        &self,
        candidate: CandidateForMemoGroupId,
        metric: AccuracyMetric,
    ) -> Option<&ErrorContract> {
        self.error_contract[candidate.group.0 as usize][candidate.index_in_group][metric.index()]
            .as_ref()
    }

    /// Whether an estimate input `input` of `candidate` (of `memo`)
    /// depends on can make the output miss, so the output's failure
    /// probability counts it: the input's error reaches the output in some
    /// metric ($\beta > 0$,
    /// [`crate::estimate_dependence::input_error_reaches_output`]), or which
    /// values the input holds is chosen by estimates
    /// ([`values_chosen_by_estimate`]). Pass 2's failure-probability split
    /// and Stage 3's constraint (K) both count by it.
    ///
    /// Example: in `p90 and r` only `p90`'s estimates count; in `p90 and
    /// topk(3, q)` the top-k's do too, as they choose the keys `and` keeps.
    pub fn input_estimates_reach_output(
        &self,
        memo: &Memo,
        candidate: CandidateForMemoGroupId,
        input: usize,
    ) -> bool {
        let child = memo.candidate(candidate).expression.operator.children()[input];
        self.values_chosen_by_estimate[child.0 as usize]
            || crate::estimate_dependence::input_error_reaches_output(
                &self.error_contract[candidate.group.0 as usize][candidate.index_in_group],
                input,
            )
    }

    /// Whether each output value of `candidate` (of `memo`) depends on the
    /// estimates of one input only: it copies each value from one input
    /// ([`takes_each_value_from_one_input`]) and no input's values are
    /// chosen by estimates. `q or r` takes `r`'s value only where `q` has
    /// no such series, so with `q` a top-k that choice reads all of `q`'s
    /// estimates.
    pub fn each_value_depends_on_one_input(
        &self,
        memo: &Memo,
        candidate: CandidateForMemoGroupId,
    ) -> bool {
        let operator = &memo.candidate(candidate).expression.operator;
        takes_each_value_from_one_input(operator)
            && !operator
                .children()
                .iter()
                .any(|child| self.values_chosen_by_estimate[child.0 as usize])
    }

    /// The error metric of `candidate` when it is a sketch readout.
    pub(crate) fn readout_error_metric(
        &self,
        candidate: CandidateForMemoGroupId,
    ) -> Option<AccuracyMetric> {
        self.readout_error_metric[candidate.group.0 as usize][candidate.index_in_group]
    }

    /// The metrics `consumer`'s input `input` may be off in when its
    /// output may be off in `output_allowed`, the metric rule: those of
    /// `output_allowed` its error contract passes to its inputs, and every
    /// metric in which the input's error does not reach the output
    /// ([`ErrorContract::input_error_reaches_output`]). In
    /// `AccuracyMetric::ALL` order.
    ///
    /// Example: a readout's contract passes every metric, so a readout
    /// allows its output's; `count` (error factor 0) allows every metric,
    /// even under an exact target; a sum of values of unknown sign under a
    /// relative target allows none.
    pub(crate) fn error_metrics_allowed_on_input(
        &self,
        consumer: CandidateForMemoGroupId,
        input: usize,
        output_allowed: &[AccuracyMetric],
    ) -> Vec<AccuracyMetric> {
        AccuracyMetric::ALL
            .into_iter()
            .filter(|&metric| {
                self.error_contract(consumer, metric)
                    .is_some_and(|contract| {
                        output_allowed.contains(&metric)
                            || !contract.input_error_reaches_output(input)
                    })
            })
            .collect()
    }

    /// [`Self::error_metrics_allowed_on_input`] at what `consumer`'s group's
    /// output allows, the metric rule on its input edges; `None` where no
    /// query with a target reaches the consumer.
    pub(crate) fn error_metrics_allowed_on_input_edge(
        &self,
        consumer: CandidateForMemoGroupId,
        input: usize,
    ) -> Option<Vec<AccuracyMetric>> {
        let allowed = self.error_metrics_allowed_at_output[consumer.group.0 as usize].as_ref()?;
        Some(self.error_metrics_allowed_on_input(consumer, input, allowed))
    }

    /// Per query: the groups below its root it may read only exactly, the
    /// metric rule per query where the edges apply it per group. Walking
    /// down the live candidates (not in `dead`) from each root with a
    /// target, which allows its target's metrics
    /// ([`query_roots_with_target`]; an exact target none), a candidate
    /// passes to each input [`Self::error_metrics_allowed_on_input`] (a
    /// `count`'s input is never read exactly for its sake); a group keeps,
    /// per query, the
    /// metrics every path to it passes. A group is exact-only for a query
    /// when no metric reaches it (one path through a consumer without a
    /// contract, a comparison or a sum, suffices) or when it holds a sketch
    /// readout whose error metric is not among them (`quantile_over_time`
    /// at a relative target reads no KLL readout, whose error is a rank
    /// one); and so is every group below one, except through an input
    /// that may be off in some metric under an output allowing none (a
    /// `count`'s).
    /// `exact_only_readout_groups_of_query` adds, per query, the readout
    /// groups the readout requirements list (a readout whose level another
    /// query gave, for a query whose failure probability has no per-value
    /// one). `order` is the memo's topological order.
    pub fn exact_only_groups_of_query(
        &self,
        memo: &Memo,
        order: &[MemoGroupId],
        dead: &BTreeSet<CandidateForMemoGroupId>,
        exact_only_readout_groups_of_query: &BTreeMap<usize, BTreeSet<MemoGroupId>>,
    ) -> Vec<BTreeSet<MemoGroupId>> {
        let live_candidates = |group: MemoGroupId| {
            (0..memo.groups()[group.0 as usize].candidates.len())
                .map(move |index_in_group| CandidateForMemoGroupId {
                    group,
                    index_in_group,
                })
                .filter(|candidate| !dead.contains(candidate))
        };
        let mut allowed: Vec<BTreeMap<usize, Vec<AccuracyMetric>>> =
            vec![BTreeMap::new(); memo.groups().len()];
        // Keeps, per query, the metrics every path to a group passes.
        fn keep_common(
            allowed: &mut [BTreeMap<usize, Vec<AccuracyMetric>>],
            group: MemoGroupId,
            query: usize,
            metrics: Vec<AccuracyMetric>,
        ) {
            allowed[group.0 as usize]
                .entry(query)
                .and_modify(|known| known.retain(|metric| metrics.contains(metric)))
                .or_insert(metrics);
        }
        for (query, root, target, metrics) in query_roots_with_target(memo) {
            // An exact target allows no error: the query reads every group
            // below its root exactly.
            let metrics = match target.is_exact() {
                true => Vec::new(),
                false => metrics,
            };
            keep_common(&mut allowed, root, query, metrics);
        }
        let mut exact_only = vec![BTreeSet::new(); memo.queries().len()];
        for (&query, groups) in exact_only_readout_groups_of_query {
            exact_only[query].extend(groups.iter().copied());
        }
        for &group in order.iter().rev() {
            let allowed_here = allowed[group.0 as usize].clone();
            for (&query, metrics) in &allowed_here {
                if metrics.is_empty() {
                    exact_only[query].insert(group);
                }
            }
            for consumer in live_candidates(group) {
                if let Some(metric) = self.readout_error_metric(consumer) {
                    for (&query, metrics) in &allowed_here {
                        if !metrics.contains(&metric) {
                            exact_only[query].insert(group);
                        }
                    }
                }
                for (input, &child) in memo
                    .candidate(consumer)
                    .expression
                    .operator
                    .children()
                    .into_iter()
                    .enumerate()
                {
                    for (&query, metrics) in &allowed_here {
                        let passed = self.error_metrics_allowed_on_input(consumer, input, metrics);
                        keep_common(&mut allowed, child, query, passed);
                    }
                }
            }
        }
        // Every group below an exact-only group is read exactly too, except
        // through an input that may be off in some metric under an output
        // allowing none (a `count`'s).
        for &group in order.iter().rev() {
            for groups in &mut exact_only {
                if groups.contains(&group) {
                    for consumer in live_candidates(group) {
                        let children = memo.candidate(consumer).expression.operator.children();
                        groups.extend(children.into_iter().enumerate().filter_map(
                            |(input, &child)| {
                                self.error_metrics_allowed_on_input(consumer, input, &[])
                                    .is_empty()
                                    .then_some(child)
                            },
                        ));
                    }
                }
            }
        }
        exact_only
    }
}

/// Each query with a target, with the groups its root reads and the metrics
/// each allows: an operator root, `scalar(v)` and an SQL scalar subquery
/// (which return the value they read) allow the target's metrics
/// (`AccuracyTarget::metrics`); any other scalar expression's operands
/// allow none, as no error contract covers it, so they are read exactly.
/// Pass 2's readout caps and Stage 3's root checks of constraint (K) read
/// it.
pub fn query_roots_with_target(
    memo: &Memo,
) -> Vec<(usize, MemoGroupId, &AccuracyTarget, Vec<AccuracyMetric>)> {
    let mut roots = Vec::new();
    for (query, memo_query) in memo.queries().iter().enumerate() {
        let Some(target) = &memo_query.accuracy_target else {
            continue;
        };
        match &memo_query.root {
            QueryRoot::Operator(root)
            | QueryRoot::Scalar(
                ScalarExpr::PromqlScalarFromVector(root) | ScalarExpr::ScalarSubquery(root),
            ) => roots.push((query, *root, target, target.metrics())),
            QueryRoot::Scalar(expr) => {
                for &operand in expr.operator_refs() {
                    roots.push((query, operand, target, Vec::new()));
                }
            }
        }
    }
    roots
}

#[cfg(test)]
mod tests;

/// Per group, by group id: the levels of every quantile-level choice
/// (`Quantile { q: FreeVariable }` with a choice of `FreeVariableValue::QuantileLevel`s)
/// that an aggregate at or above it reads, through any candidate's inputs.
/// `order` is the memo's topological order (`Memo::topological_order`).
/// Example: `approx_percentile_cont(bytes, {0.5, 0.99})`'s aggregate and
/// every group below it get `[0.5, 0.99]`. Every group gets none when no
/// aggregate reads such a choice.
fn quantile_levels_below_choices(memo: &Memo, order: &[MemoGroupId]) -> Vec<Vec<f64>> {
    let mut levels: Vec<Vec<f64>> = memo
        .groups()
        .iter()
        .map(|group| {
            let Operator::NonASAP(NonASAPOp::Aggregate { measures, .. }) = &group.expression else {
                return Vec::new();
            };
            measures
                .iter()
                .filter_map(|measure| match measure {
                    Slot::Value(AggIntent::Quantile {
                        q: Slot::FreeVariable(free_variable),
                        ..
                    }) => memo.free_variable(free_variable),
                    _ => None,
                })
                .flat_map(|free_variable| match &free_variable.domain {
                    FreeVariableDomain::Choice { alternatives } => alternatives.as_slice(),
                    FreeVariableDomain::Relation { .. } => &[],
                })
                .filter_map(|alternative| match alternative.value {
                    FreeVariableValue::QuantileLevel(q) => Some(q),
                    _ => None,
                })
                .collect()
        })
        .collect();
    if levels.iter().all(Vec::is_empty) {
        return levels;
    }
    // Consumers first, so each group's levels are complete before they
    // pass to its inputs.
    for &group in order.iter().rev() {
        let above = levels[group.0 as usize].clone();
        if above.is_empty() {
            continue;
        }
        for candidate in &memo.groups()[group.0 as usize].candidates {
            for child in candidate.expression.operator.children() {
                let below = &mut levels[child.0 as usize];
                for &q in &above {
                    if !below.contains(&q) {
                        below.push(q);
                    }
                }
            }
        }
    }
    levels
}
