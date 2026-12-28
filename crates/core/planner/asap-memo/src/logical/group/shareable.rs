//! Whether two equal expressions may be one memo group
//! ([`shareable_when_equal`]): they return the same rows for the same input
//! rows.

use asap_types::ir::operator::arguments::{WindowFrameUnits, WindowFuncKind};
use asap_types::ir::operator::input::OperatorInput;
use asap_types::ir::{NonASAPOp, Operator};

/// Whether two equal copies of `operator` over the same inputs return the
/// same rows, so they may be one group: an ASAP operator, or a non-ASAP one
/// that [`non_asap_shareable_when_equal`] accepts.
pub(crate) fn shareable_when_equal<I: OperatorInput>(operator: &Operator<I>) -> bool {
    match operator {
        Operator::NonASAP(op) => non_asap_shareable_when_equal(op),
        Operator::ASAP(_) => true,
    }
}

/// Whether two structurally equal copies of this node may be one shared
/// node: every execution over the same input rows returns the same
/// output rows, so one copy over their one input can be computed (or
/// stored) once and read by both readers.
///
/// Ties are the one place the input order decides: a `Sort` keeps tied
/// rows in input order (a stable sort), and an exact top-k ranks with that
/// sort. That tie order counts as fixed. An operator that picks rows by
/// input order alone does not return the same rows:
/// - a `Limit` or `OFFSET` whose child is not a `Sort` with the same
///   partitions (`LIMIT 10` may return any 10 rows);
/// - a `Dedup` on some but not all columns (which row of each key
///   survives is unspecified);
/// - a window function that reads row positions (`ROW_NUMBER`, `LAG`,
///   `FIRST_VALUE`, a `ROWS` frame, …) without an `ORDER BY`.
///
/// Every other operator computes its output from the input rows' values
/// only. `limitk` and `limit_ratio` pick the same series on every
/// evaluation by definition ([`SampleKind`](asap_types::ir::operator::arguments::SampleKind)). This assumes every scalar
/// function the IR accepts is deterministic (no `random()`; unregistered
/// SQL functions are rejected) and that a deployment's
/// `AggIntent::Extension` returns the same rows for the same input.
fn non_asap_shareable_when_equal<I: OperatorInput>(op: &NonASAPOp<I>) -> bool {
    use NonASAPOp::*;
    match op {
        Limit {
            n,
            offset,
            partition_by,
            child,
        } => {
            (n.is_none() && *offset == 0)
                || matches!(child.operator(), Operator::NonASAP(Sort { partition_by: sorted_by, .. })
                    if sorted_by == *partition_by)
        }
        // Empty `cols` means every column.
        Dedup { cols, child } => {
            cols.is_empty()
                || cols.iter().collect::<std::collections::BTreeSet<_>>().len()
                    == child.schema().fields.len()
        }
        SQLWindowFunc {
            func,
            order_by,
            frame,
            ..
        } => {
            let reads_row_positions = match func {
                WindowFuncKind::RowNumber
                | WindowFuncKind::Lag
                | WindowFuncKind::Lead
                | WindowFuncKind::LagInFrame
                | WindowFuncKind::LeadInFrame
                | WindowFuncKind::FirstValue
                | WindowFuncKind::LastValue
                | WindowFuncKind::NthValue(_) => true,
                WindowFuncKind::Rank | WindowFuncKind::DenseRank => false,
                WindowFuncKind::Sum
                | WindowFuncKind::Avg
                | WindowFuncKind::Count
                | WindowFuncKind::Min
                | WindowFuncKind::Max => frame
                    .as_ref()
                    .is_some_and(|frame| frame.units == WindowFrameUnits::Rows),
            };
            !reads_row_positions || !order_by.is_empty()
        }
        Scan { .. }
        | Values { .. }
        | FreeVariableRelation { .. }
        | Filter { .. }
        | Project { .. }
        | Aggregate { .. }
        | Join { .. }
        | SetOp { .. }
        | Concat { .. }
        | Sort { .. }
        | BinaryOp { .. }
        | TimeRange { .. }
        | TimeShift { .. }
        | TimeRangeCover { .. }
        | PromqlVectorFromScalar(_)
        | PromqlRelabel { .. }
        | PromqlInfoEnrich { .. }
        | PromqlSeriesSample { .. }
        | PromqlSubquery { .. } => true,
    }
}
