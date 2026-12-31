//! The metric of a readout's error: what a `SummaryEstimate` of a sketch
//! state, or a per-binding readout (`SummaryJoin`), may be off in.

use asap_memo::{CandidateForMemoGroup, Memo, MemoGroupId};
use asap_types::accuracy::AccuracyMetric;
use asap_types::ir::schema::FieldDataType;
use asap_types::ir::{ASAPOp, Operator};
use asap_types::summary_type::{parameter_list, SketchStatistic, StatisticKind};

use crate::guarantee::guarantee_before_failure_probability_check;

/// What a readout reads from a sketch state: the state's summary type, the
/// statistic's kind, and, for a `SummaryEstimate`, the statistic itself
/// (with its parameter: a quantile's `q`, a top-k's `k`), by which a
/// measured guarantee and the levels of a quantile-level choice are looked
/// up. A per-binding readout (`SummaryJoin`) reads one statistic per bound
/// row, its parameter taken from the row, so it has the kind only: its
/// theoretical guarantee does not depend on the bound value (an item's
/// point count errs by e / width · N whatever the item).
pub(crate) struct SketchReadout<'a> {
    pub(crate) summary_type: FieldDataType,
    pub(crate) kind: StatisticKind,
    pub(crate) statistic: Option<&'a SketchStatistic>,
}

/// The metric of the error reading a statistic of `kind` from a state of
/// `summary_type` has: its first listed θ's guarantee's, whatever that
/// guarantee's failure probability (HLL's distinct count reads a relative
/// error although its failure probability is unknown). A readout with no
/// theoretical guarantee (UnivMon's distinct count and entropy) reads in its
/// statistic's own metric ([`measured_only_metric`]), so a measured entry can
/// supply its guarantee. `None` for an exact state, a summary type with no
/// listed θ, and any other statistic without a guarantee.
pub(crate) fn readout_error_metric(
    summary_type: &FieldDataType,
    kind: StatisticKind,
) -> Option<AccuracyMetric> {
    let FieldDataType::Sketch(algorithm) = summary_type else {
        return None;
    };
    let parameters = parameter_list(*algorithm).first()?;
    guarantee_before_failure_probability_check(summary_type, parameters, kind, 1.0, None, None)
        .map(|guarantee| guarantee.spec.accuracy_metric)
        .or_else(|| measured_only_metric(kind))
}

/// The metric a readout with no theoretical guarantee is measured in: a
/// distinct count's relative error, an entropy's absolute error (bits).
fn measured_only_metric(kind: StatisticKind) -> Option<AccuracyMetric> {
    match kind {
        StatisticKind::Distinct => Some(AccuracyMetric::Relative),
        StatisticKind::FrequencyEntropy => Some(AccuracyMetric::ABSOLUTE),
        _ => None,
    }
}

/// The metric of `candidate`'s error when it is a readout of a sketch
/// state ([`readout_error_metric`]); `None` for any other candidate.
pub(crate) fn sketch_readout_error_metric(
    memo: &Memo,
    candidate: &CandidateForMemoGroup,
) -> Option<AccuracyMetric> {
    let readout = sketch_readout(memo, candidate)?;
    readout_error_metric(&readout.summary_type, readout.kind)
}

/// The state group a readout reads: a `SummaryEstimate`'s input, or a
/// per-binding readout's (`SummaryJoin`) states, its first input. `None`
/// for any other operator.
pub(crate) fn readout_state_input(operator: &Operator<MemoGroupId>) -> Option<MemoGroupId> {
    match operator {
        Operator::ASAP(ASAPOp::SummaryEstimate { summary_input, .. }) => Some(*summary_input),
        Operator::ASAP(ASAPOp::SummaryJoin { inner, .. }) => Some(*inner),
        _ => None,
    }
}

/// What `candidate` reads ([`SketchReadout`]) when it is a readout of a
/// sketch state (`GroupProperties::sketch_algorithm_of_state`): a
/// `SummaryEstimate` or a `SummaryJoin`.
pub(crate) fn sketch_readout<'a>(
    memo: &Memo,
    candidate: &'a CandidateForMemoGroup,
) -> Option<SketchReadout<'a>> {
    let (kind, statistic) = match &candidate.expression.operator {
        Operator::ASAP(ASAPOp::SummaryEstimate { query, .. }) => (query.kind(), Some(query)),
        Operator::ASAP(ASAPOp::SummaryJoin { query, .. }) => (*query, None),
        _ => return None,
    };
    let summary_input = readout_state_input(&candidate.expression.operator)?;
    let algorithm = memo.groups()[summary_input.0 as usize]
        .group_properties
        .sketch_algorithm_of_state()?;
    Some(SketchReadout {
        summary_type: FieldDataType::Sketch(algorithm),
        kind,
        statistic,
    })
}

#[cfg(test)]
mod tests;
