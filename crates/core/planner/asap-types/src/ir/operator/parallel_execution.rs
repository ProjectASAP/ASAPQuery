//! The rules by which an operator runs under the engines' parallelism:
//! whether a copy over a subset of the series is exact
//! ([`computes_each_series_alone`]) and whether its windows must run one at
//! a time ([`carries_state_across_windows`]). The parallelism phase decides
//! the parallelism plan by them and the ingest engine checks a plan against
//! them.
//!
//! A sibling of [`mergeability`](super::mergeability), not part of it: both
//! rules keep a default for the operators not listed, which that module's
//! exhaustive-match lints forbid.

use crate::ir::operator::arguments::Source;
use crate::ir::operator::{mergeability, Mergeability, PartitionKey};
use crate::ir::schema::{Schema, PROMQL_SERIES_IDENTITY};
use crate::ir::{ASAPOp, NonASAPOp, Operator};

/// Whether `operator` (of output `schema`) computes each series' rows from
/// that series' input rows alone, so a copy over a subset of the series
/// yields exactly those series' rows. The one rule the planner splits a task
/// by series with and the ingest engine checks a plan's `BySeries` tasks
/// against.
///
/// ASAPPlanner's mergeability by series must be `Concatenate` (so no node
/// whose scalar expressions read another operator's output is split), and
/// the operator one of a narrower list, as before mergeability existed: a
/// `Scan` of a time series that keeps the series identity (the column copies
/// are partitioned by), a `Filter`, and a per-entity summary build.
/// Mergeability also concatenates other operators (`TimeRange`, a
/// per-series `Aggregate`, `SummaryMergeWindows`, …); those stay unsplit
/// (ProjectASAP/ASAPQuery-backend#1020).
pub fn computes_each_series_alone<C>(operator: &Operator<C>, schema: &Schema) -> bool {
    let listed = match operator {
        Operator::NonASAP(NonASAPOp::Scan {
            source: Source::TimeSeries { .. },
            schema,
            ..
        }) => schema
            .fields
            .iter()
            .any(|field| field.name == PROMQL_SERIES_IDENTITY),
        Operator::NonASAP(NonASAPOp::Filter { .. })
        | Operator::ASAP(ASAPOp::SummaryAgg { .. } | ASAPOp::SummaryTumblingWindowChain { .. }) => {
            true
        }
        _ => false,
    };
    listed && mergeability(operator, schema, PartitionKey::BySeries) == Mergeability::Concatenate
}

/// Whether `operator` may carry state from one window's run to the next,
/// so the task holding it runs its windows one at a time, in order. The
/// one rule the planner sets `one_window_at_a_time` by and the ingest
/// engine checks it against. Conservative: only operators known to compute
/// from the run's own inputs are not; any operator added later is, until
/// classified. Mergeability does not answer this (a split into whole
/// windows is not its by-time partition). `SummaryMergeWindows` is among the
/// operators not classified, so a window chain's wider levels run one
/// window at a time (ProjectASAP/ASAPQuery-backend#1016).
pub fn carries_state_across_windows<C>(operator: &Operator<C>) -> bool {
    match operator {
        Operator::NonASAP(_) => false,
        Operator::ASAP(
            ASAPOp::SummaryAgg { .. }
            | ASAPOp::SummaryEstimate { .. }
            | ASAPOp::FinalizeExactAccumulator { .. }
            | ASAPOp::EvaluatePopulation { .. }
            | ASAPOp::SummaryMerge { .. }
            | ASAPOp::SummaryTumblingWindowChain { .. },
        ) => false,
        // `MaintainPopulation` maintains membership over time; the others
        // are reserved and not implemented.
        _ => true,
    }
}

#[cfg(test)]
mod tests {
    use crate::ir::scalar::CompareOpKind;
    use crate::ir::schema::{DataType, Field};
    use crate::ir::{ExprSemantics, Predicate, ScalarExpr};

    use super::*;

    /// A filter whose predicate reads another operator's whole output
    /// (`x > scalar(y)`) is not split by series: a copy would see only its
    /// own series of `y`. The same filter with a plain predicate is.
    #[test]
    fn a_filter_reading_another_operator_is_not_split_by_series() {
        let schema = Schema::new(vec![Field::plain("value", DataType::Float64, false)]);
        let filter = |right: ScalarExpr<usize>| {
            Operator::NonASAP(NonASAPOp::Filter {
                pred: Predicate(ScalarExpr::Compare {
                    left: Box::new(ScalarExpr::Column(0)),
                    op: CompareOpKind::Gt,
                    right: Box::new(right),
                    semantics: ExprSemantics::Promql,
                }),
                child: 0,
            })
        };
        assert!(!computes_each_series_alone(
            &filter(ScalarExpr::PromqlScalarFromVector(1)),
            &schema
        ));
        assert!(computes_each_series_alone(
            &filter(ScalarExpr::Column(0)),
            &schema
        ));
    }

    /// The operators that compute from their own run's inputs carry no
    /// state across windows; any operator not classified does
    /// (conservative), such as `SummaryMergeWindows` today.
    #[test]
    fn only_listed_operators_carry_no_state_across_windows() {
        let scan: Operator<usize> = Operator::NonASAP(NonASAPOp::Scan {
            source: Source::Table {
                table_ref: "t".into(),
            },
            predicates: vec![],
            schema: Schema::new(vec![Field::plain("value", DataType::Float64, false)]),
        });
        assert!(!carries_state_across_windows(&scan));
        let concat: Operator<usize> = Operator::NonASAP(NonASAPOp::Concat {
            children: vec![0, 1],
        });
        assert!(!carries_state_across_windows(&concat));
        // Not classified yet (a window chain's wider level): conservative.
        let merge_windows: Operator<usize> = Operator::ASAP(ASAPOp::SummaryMergeWindows {
            child: 0,
            tumbling_window_width_ms: 60_000,
        });
        assert!(carries_state_across_windows(&merge_windows));
    }
}
