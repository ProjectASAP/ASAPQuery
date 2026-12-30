//! $\alpha^{\log}$ of a logical edge
//! ([`ErrorMetricsOfMemo::edge_meets_logical_requirements`]), and the
//! comparison of an evaluated bound with a required limit
//! ([`within_limit`]).

use asap_memo::{CandidateForMemoGroupId, Memo, MemoGroupId, RequiredAccuracy, RootPruneReason};
use asap_types::accuracy::{AccuracyGuarantee, AccuracyMetric};
use asap_types::ir::schema::FieldDataType;
use asap_types::ir::{ASAPOp, Operator};
use asap_types::plan::ValueSign;
use asap_types::summary_type::{
    MergedError, Readout, SketchParams, SketchStatistic, StatisticKind, SummaryTypeCapability,
};

use crate::guarantee::{
    guarantee_before_failure_probability_check, holds_at_failure_probability,
    theoretical_guarantee_of_kind,
};
use crate::readout::{readout_state_input, sketch_readout, SketchReadout};
use crate::{AccuracyEvidence, ErrorMetricsOfMemo};

/// Small relative tolerance for comparing an evaluated bound against a
/// target, so a parameter sized by `⌈·⌉` to *exactly* meet ε is not rejected
/// by floating-point noise.
const SATISFACTION_TOLERANCE: f64 = 1e-9;

/// Whether an `evaluated` error (or failure probability) meets a required
/// `limit`: at most `limit` widened by [`SATISFACTION_TOLERANCE`], so a
/// bound equal to it up to floating-point noise meets it.
pub fn within_limit(evaluated: f64, limit: f64) -> bool {
    evaluated <= tolerated_limit(limit)
}

/// The largest value [`within_limit`] admits for `limit`: `limit` widened
/// by [`SATISFACTION_TOLERANCE`], relatively only. Stage 3's root checks of
/// constraint (K) bound a composed error by it, so they accept what an
/// edge accepts.
///
/// Example: a limit of 0.01 admits up to 0.01 · (1 + 1e-9), and a failure
/// probability of 1e-16 per output value (δ = 0.01 over 1e14 values) up to
/// 1e-16 · (1 + 1e-9); an absolute floor such as `f64::EPSILON` (2.2e-16)
/// would admit three times that limit.
pub fn tolerated_limit(limit: f64) -> f64 {
    limit * (1.0 + SATISFACTION_TOLERANCE)
}

impl ErrorMetricsOfMemo {
    /// $\alpha^{\log}$ of one edge (concepts doc, section 2): `Ok` when
    /// `producer` may feed input `input_index_of_consumer` of `consumer`,
    /// else why not, for Pass 2's pruned list. `self` is
    /// [`ErrorMetricsOfMemo::of`] `memo`.
    /// - A readout's input (`SummaryEstimate`) from a sketch state: the
    ///   readout's error metric is one its output allows (the metric rule;
    ///   no rule where no query with a target reaches it; `NoGuarantee`
    ///   when, under such a query, the readout has no metric or its
    ///   guarantee's failure probability is unknown, as HLL's), and the
    ///   guarantee of the producer's θ for the readout's statistic (for
    ///   each level of a quantile-level choice the readout stands for:
    ///   `ErrorMetricsOfMemo::statistics_held_for`), at the
    ///   required failure probability, is within the required error
    ///   ([`within_limit`]) and in its metric: the deployment's measurement
    ///   (`evidence`) when it has one covering the state's declared distinct
    ///   items (`Memo::max_distinct_per_evaluation`), else the theoretical
    ///   guarantee over the sign of the state's values (`GroupProperties::state_column_sign`,
    ///   DDSketch's sign condition) and, for a distinct count, the same
    ///   declared distinct bound; a
    ///   merged state (any producer but a build) must keep the guarantee
    ///   (`MergedError::Exact` or `AsIfBuiltOverUnion`). A top-k's heap
    ///   holds its `k` whatever the requirement.
    /// - Any other input: the metric rule, when the producer is a sketch
    ///   readout: the consumer allows the readout's error metric on that
    ///   input. Only readouts introduce error, so an edge from any other
    ///   producer holds; a consumer reading an approximate value through it
    ///   is cut below, on the readout's edge.
    pub fn edge_meets_logical_requirements(
        &self,
        memo: &Memo,
        producer: CandidateForMemoGroupId,
        consumer: CandidateForMemoGroupId,
        input_index_of_consumer: usize,
        evidence: &dyn AccuracyEvidence,
    ) -> Result<(), RootPruneReason> {
        let consumer_candidate = memo.candidate(consumer);
        let input = input_index_of_consumer;
        let metric_rule = |producer_metric: AccuracyMetric, allowed: &[AccuracyMetric]| {
            if allowed.contains(&producer_metric) {
                Ok(())
            } else {
                Err(RootPruneReason::MetricRule {
                    consumer,
                    input,
                    producer_metric,
                    accepted_metrics: allowed.to_vec(),
                })
            }
        };
        // A readout's state input is its first; a per-binding readout's
        // second input (its binding rows) is read like any other input.
        let state_input =
            readout_state_input(&consumer_candidate.expression.operator).filter(|_| input == 0);
        let Some(summary_input) = state_input else {
            let Some(producer_metric) = self.readout_error_metric(producer) else {
                return Ok(());
            };
            return match self.error_metrics_allowed_on_input_edge(consumer, input) {
                Some(allowed) => metric_rule(producer_metric, &allowed),
                None => Ok(()),
            };
        };
        let producer_candidate = memo.candidate(producer);
        let (Some(readout), Some(parameters)) = (
            sketch_readout(memo, consumer_candidate),
            producer_candidate.logical_properties.parameters(),
        ) else {
            // An exact state reads exactly.
            return Ok(());
        };
        let SketchReadout {
            summary_type,
            kind,
            statistic,
        } = &readout;
        if let (Some(SketchStatistic::TopK { k }), Some(heap_size)) =
            (statistic, heap_size(parameters))
        {
            if (heap_size as usize) < *k {
                return Err(RootPruneReason::HeapSmallerThanTopK {
                    consumer,
                    input,
                    k: *k,
                });
            }
        }
        let required = consumer_candidate.input_requirements[input].required_accuracy;
        let failure_probability = required.map_or(1.0, |required| required.failure_probability);
        let max_distinct = memo.max_distinct_per_evaluation(summary_input);
        let measured = statistic.and_then(|statistic| {
            evidence.measured_guarantee(
                summary_type,
                parameters,
                statistic,
                failure_probability,
                max_distinct,
            )
        });
        let allowed = self.error_metrics_allowed_on_input_edge(consumer, input);
        let state_sign = memo.groups()[summary_input.0 as usize]
            .group_properties
            .state_column_sign();
        let theoretical_over = |sign: Option<ValueSign>| {
            guarantee_before_failure_probability_check(
                summary_type,
                parameters,
                *kind,
                failure_probability,
                sign,
                max_distinct,
            )
        };
        let failure_probability_known =
            |guarantee: &AccuracyGuarantee| guarantee.spec.failure_probability.evaluate().is_some();
        // The theoretical guarantee before its failure-probability check,
        // computed once for both checks below, over the sign of the values
        // the read states were updated with.
        let theoretical = (measured.is_none() && (allowed.is_some() || required.is_some()))
            .then(|| theoretical_over(state_sign))
            .flatten();
        if let Some(allowed) = allowed {
            // A query with a target reads this readout: its error needs a
            // metric and a failure probability a guarantee states.
            let no_guarantee = RootPruneReason::NoGuarantee { consumer, input };
            let metric = self
                .readout_error_metric(consumer)
                .ok_or(no_guarantee.clone())?;
            metric_rule(metric, &allowed)?;
            let evaluable =
                measured.is_some() || theoretical.as_ref().is_some_and(failure_probability_known);
            if !evaluable {
                // Name the sign when it is the missing fact: the same
                // state over values of one sign has a guarantee.
                let sign_is_missing = !state_sign.is_some_and(ValueSign::is_one_sign)
                    && theoretical_over(Some(ValueSign::NonNegative))
                        .as_ref()
                        .is_some_and(failure_probability_known);
                return Err(if sign_is_missing {
                    RootPruneReason::ValuesOfUnknownSign { consumer, input }
                } else {
                    no_guarantee
                });
            }
        }
        let Some(required) = required else {
            return Ok(());
        };
        let merged = !matches!(
            producer_candidate.expression.operator,
            Operator::ASAP(ASAPOp::SummaryAgg { .. } | ASAPOp::SummaryTumblingWindowChain { .. })
        );
        let keeps = !merged
            || matches!(
                merged_error(summary_type, *kind),
                Some(MergedError::Exact | MergedError::AsIfBuiltOverUnion)
            );
        let guarantee = measured.or_else(|| {
            theoretical.filter(|guarantee| {
                holds_at_failure_probability(guarantee, required.failure_probability)
            })
        });
        // The other levels of a quantile-level choice the readout stands
        // for, each checked as the edge from a build checks one.
        let meets_other_levels = || {
            let Some(statistic) = statistic else {
                return true;
            };
            self.statistics_held_for(consumer.group, statistic)
                .iter()
                .filter(|&held| held != *statistic)
                .all(|held| {
                    build_meets_level(
                        memo,
                        summary_input,
                        summary_type,
                        parameters,
                        held.kind(),
                        Some(held),
                        required,
                        evidence,
                    )
                })
        };
        if keeps && guarantee_meets(guarantee.as_ref(), required) && meets_other_levels() {
            Ok(())
        } else {
            Err(RootPruneReason::BelowRequiredAccuracy {
                consumer,
                input,
                required,
            })
        }
    }
}

/// The error of a statistic of `kind` read from a merged state of
/// `summary_type`; `None` when the type has no sound merge or does not
/// answer it.
fn merged_error(summary_type: &FieldDataType, kind: StatisticKind) -> Option<MergedError> {
    SummaryTypeCapability::of(summary_type).merge_inputs?;
    SummaryTypeCapability::readout_capabilities(summary_type)
        .into_iter()
        .find(|readout| readout.readout == Readout::Statistic(kind))
        .map(|readout| readout.merged_error)
}

/// Whether a state of `summary_type` built with `parameters` meets readout
/// level `required` for a statistic of `kind` (`statistic`, with its
/// parameter, when one is read), as the edge from the build checks it
/// ([`ErrorMetricsOfMemo::edge_meets_logical_requirements`]): its guarantee
/// at the required failure probability (`evidence`'s measurement of
/// `statistic`, else the theoretical one over the sign and distinct bound
/// of the state group `summary_input`) is in the required metric and within
/// the required error. A KLL build of k = 1404 meets rank error 0.0025 at δ
/// = 0.01, not at δ = 0.00125.
#[allow(clippy::too_many_arguments)]
pub(crate) fn build_meets_level(
    memo: &Memo,
    summary_input: MemoGroupId,
    summary_type: &FieldDataType,
    parameters: &SketchParams,
    kind: StatisticKind,
    statistic: Option<&SketchStatistic>,
    required: RequiredAccuracy,
    evidence: &dyn AccuracyEvidence,
) -> bool {
    let max_distinct = memo.max_distinct_per_evaluation(summary_input);
    let guarantee = statistic
        .and_then(|statistic| {
            evidence.measured_guarantee(
                summary_type,
                parameters,
                statistic,
                required.failure_probability,
                max_distinct,
            )
        })
        .or_else(|| {
            theoretical_guarantee_of_kind(
                summary_type,
                parameters,
                kind,
                required.failure_probability,
                memo.groups()[summary_input.0 as usize]
                    .group_properties
                    .state_column_sign(),
                max_distinct,
            )
        });
    guarantee_meets(guarantee.as_ref(), required)
}

/// Whether `guarantee`, a θ's at the required failure probability, meets
/// `required`: in its metric, with an error within its error.
fn guarantee_meets(guarantee: Option<&AccuracyGuarantee>, required: RequiredAccuracy) -> bool {
    guarantee.is_some_and(|guarantee| {
        guarantee.spec.accuracy_metric == required.metric
            && guarantee
                .spec
                .error
                .evaluate()
                .is_some_and(|error| within_limit(error, required.max_error))
    })
}

/// A heap variant's heap size.
fn heap_size(parameters: &SketchParams) -> Option<u32> {
    match parameters {
        SketchParams::CmsWithHeap { heap_size, .. }
        | SketchParams::CountSketchWithHeap { heap_size, .. } => Some(*heap_size),
        _ => None,
    }
}

#[cfg(test)]
mod tests;
