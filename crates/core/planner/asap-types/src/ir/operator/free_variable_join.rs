//! A free variable's key selection: a semi- or anti-join whose right input is a
//! free variable relation. It keeps (semi) or drops (anti) its left input's rows
//! whose key the free variable holds, as they are. Example: q2's `host IN $Y` is
//! `Join { Semi, host = Y.host, Scan(auth), FreeVariableRelation(triage.Y) }`.

use std::rc::Rc;

use super::arguments::JoinKind;
use super::non_asap::NonASAPOp;
use crate::ir::scalar::{resolve_column_ref, ColumnRef, CompareOpKind, Predicate, ScalarExpr};
use crate::ir::schema::{ColumnId, Schema};
use crate::ir::{Operator, OperatorNode, TimeRangeKind};

/// The parts of a semi- or anti-join with a free variable relation.
#[derive(Debug)]
pub struct FreeVariableJoin<'a, C> {
    /// `Semi` or `Anti`.
    pub kind: JoinKind,
    /// Over the left input's columns, then the free variable relation's.
    pub pred: &'a Predicate<C>,
    pub left: &'a C,
    /// The free variable relation.
    pub right: &'a C,
}

impl<C> NonASAPOp<C> {
    /// This operator as a free variable's key selection, when it is a semi- or
    /// anti-join and `is_free_variable_relation` says its right input is a free variable
    /// relation. Children are ids (a memo group, a DAG node) the caller
    /// resolves; [`NonASAPOp::free_variable_join`] for a tree.
    pub fn free_variable_join_where(
        &self,
        is_free_variable_relation: impl FnOnce(&C) -> bool,
    ) -> Option<FreeVariableJoin<'_, C>> {
        match self {
            NonASAPOp::Join {
                kind: kind @ (JoinKind::Semi | JoinKind::Anti),
                pred,
                left,
                right,
            } => is_free_variable_relation(right).then(|| FreeVariableJoin {
                kind: kind.clone(),
                pred,
                left,
                right,
            }),
            _ => None,
        }
    }
}

impl<C> Operator<C> {
    /// Whether this is a free variable relation leaf (`NonASAPOp::FreeVariableRelation`).
    pub fn is_free_variable_relation(&self) -> bool {
        matches!(
            self,
            Operator::NonASAP(NonASAPOp::FreeVariableRelation { .. })
        )
    }
}

impl NonASAPOp<Rc<OperatorNode>> {
    /// This operator as a free variable's key selection
    /// ([`NonASAPOp::free_variable_join_where`]) in a tree.
    pub fn free_variable_join(&self) -> Option<FreeVariableJoin<'_, Rc<OperatorNode>>> {
        self.free_variable_join_where(|right| right.operator.is_free_variable_relation())
    }
}

/// The keys a free variable join's predicate `pred` selects: each equality between
/// a column of the left input (of `left_width` columns) and a column of
/// the free variable relation, as `(left column, free_variable relation column)`. Example:
/// over `[host, user]`, `host = Y.host` (`Column(0) = Column(2)`) gives
/// `[(0, 0)]`; `n > Y.theta` and `host = 'a'` give none.
pub fn free_variable_key_columns<C>(
    pred: &ScalarExpr<C>,
    left_width: usize,
) -> Vec<(ColumnId, ColumnId)> {
    pred.conjuncts()
        .into_iter()
        .filter_map(|conjunct| match conjunct {
            ScalarExpr::Compare {
                left,
                op: CompareOpKind::Eq,
                right,
                ..
            } => match (left.as_ref(), right.as_ref()) {
                (ScalarExpr::Column(x), ScalarExpr::Column(y))
                    if (*x < left_width) != (*y < left_width) =>
                {
                    Some(((*x).min(*y), (*x).max(*y) - left_width))
                }
                _ => None,
            },
            _ => None,
        })
        .collect()
}

/// Whether a free variable join whose predicate is `pred` (over its left input's
/// columns, of schema `left`, then the free variable relation's) computes the same
/// rows above and below a window of `kind` over its left input. A range
/// window keeps rows by their time alone, so any predicate not reading the
/// time column commutes with it. An instant window keeps each series'
/// latest row, a series being its label set: every column but the time
/// index and the sample value, as the executor runs it. So below one the
/// predicate may read only labels: `host = Y.host` commutes, while
/// `value > Y.t` keeps the latest row over the threshold below the window
/// and a series whose latest row is over it above. A `TimeShift` moves the
/// window, as a range does.
pub fn free_variable_join_commutes_with_window<C>(
    pred: &ScalarExpr<C>,
    left: &Schema,
    kind: TimeRangeKind,
) -> bool {
    let sample_value = match kind {
        TimeRangeKind::Range => None,
        TimeRangeKind::Instant => resolve_column_ref(&ColumnRef::SampleValue, left).ok(),
    };
    pred.columns_referenced()
        .into_iter()
        .filter(|&column| column < left.fields.len())
        .all(|column| Some(column) != left.time_index && Some(column) != sample_value)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ir::scalar::ExprSemantics;
    use crate::ir::scalar::ScalarValue;
    use crate::ir::schema::{DataType, Field, Schema};

    fn compare(op: CompareOpKind, left: ScalarExpr, right: ScalarExpr) -> ScalarExpr {
        ScalarExpr::Compare {
            left: Box::new(left),
            op,
            right: Box::new(right),
            semantics: ExprSemantics::Sql,
        }
    }

    /// Over `[host, n]` and a free variable of `[host, theta]`: `host = Y.host`
    /// either way round selects `(0, 0)`; `n > Y.theta`, `host = 'a'` and
    /// an equality between two left columns select nothing.
    #[test]
    fn a_free_variable_join_selects_the_keys_it_equates_with_the_free_variable() {
        let column = ScalarExpr::Column;
        let pred = ScalarExpr::conjunction(vec![
            compare(CompareOpKind::Eq, column(0), column(2)),
            compare(CompareOpKind::Eq, column(2), column(0)),
            compare(CompareOpKind::Gt, column(1), column(3)),
            compare(
                CompareOpKind::Eq,
                column(0),
                ScalarExpr::Literal(ScalarValue::Utf8("a".into())),
            ),
            compare(CompareOpKind::Eq, column(0), column(1)),
        ]);
        assert_eq!(free_variable_key_columns(&pred, 2), [(0, 0), (0, 0)]);
    }

    /// A semi-join with a free variable relation is a free variable join; one with a scan is
    /// not.
    #[test]
    fn only_a_join_with_a_free_variable_relation_is_a_free_variable_join() {
        let schema = Schema::new(vec![Field::plain("host", DataType::Utf8, false)]);
        let free_variable =
            crate::test_support::free_variables::free_variable_relation("triage.Y", &schema);
        let values = Rc::new(OperatorNode::with_schema(
            Operator::NonASAP(NonASAPOp::Values {
                rows: vec![],
                schema: schema.clone(),
            }),
            schema.clone(),
        ));
        let join = |right: &Rc<OperatorNode>| NonASAPOp::Join {
            kind: JoinKind::Semi,
            pred: Predicate(compare(
                CompareOpKind::Eq,
                ScalarExpr::Column(0),
                ScalarExpr::Column(1),
            )),
            left: values.clone(),
            right: right.clone(),
        };
        assert!(join(&free_variable).free_variable_join().is_some());
        assert!(join(&values).free_variable_join().is_none());
    }

    /// Over a series `[ts, value, host]`: a label comparison commutes with
    /// both windows; a value comparison only with a range window; a time
    /// comparison with neither.
    #[test]
    fn a_free_variable_join_commutes_with_an_instant_window_only_by_its_labels() {
        let series = Schema::with_time_index(
            vec![
                Field::plain("ts", DataType::Timestamp, false),
                Field::plain("value", DataType::Float64, false),
                Field::plain("host", DataType::Utf8, true),
            ],
            0,
            vec![],
        );
        let reading = |column| {
            compare(
                CompareOpKind::Eq,
                ScalarExpr::<Rc<OperatorNode>>::Column(column),
                ScalarExpr::Column(3),
            )
        };
        for (column, range, instant) in [(2, true, true), (1, true, false), (0, false, false)] {
            assert_eq!(
                free_variable_join_commutes_with_window(
                    &reading(column),
                    &series,
                    TimeRangeKind::Range
                ),
                range,
                "column {column}"
            );
            assert_eq!(
                free_variable_join_commutes_with_window(
                    &reading(column),
                    &series,
                    TimeRangeKind::Instant
                ),
                instant,
                "column {column}"
            );
        }
    }
}
