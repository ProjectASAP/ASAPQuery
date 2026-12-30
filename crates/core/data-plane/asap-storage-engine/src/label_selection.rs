//! The series a raw read needs, from its `Scan`'s predicates: label
//! predicate pushdown. A raw read returns every series' rows in its time
//! range; the executor re-applies the `Scan`'s predicates to them
//! (`asap_executor::sources::DataStore::read_raw_data`: the predicates are
//! a hint). A read whose predicates restrict a label to a few values
//! returns the rows of the series holding one of them only, so the
//! executor converts and filters those rather than every series' rows.
//!
//! A conjunct of the predicates is pushed down when the planner's own
//! reading of it ([`constraint_of`], which the cost model's kept-row share
//! also uses) is `Constraint::In` of `Utf8` values on a label column
//! ([`column_kind`]): `label = 'v'`, `label IN (..)`, or an `OR` of these on
//! one label. Every other conjunct (`!=`, `NOT IN`, regular expressions,
//! `LIKE`, ranges, functions, other columns, an `OR` over several labels) is
//! left to the executor. Conjuncts on one label intersect.
//!
//! A series lacking a label reads it as `''`, as the executor's label
//! column does, so `label = ''` selects the series without the label: the
//! same rows the executor keeps, and the rows the cost model counts.
//!
//! A restricted column that a chunk's rows carry as a field
//! ([`crate::RowFields`]) is judged by each row's value instead of its
//! series' label.

use std::collections::{BTreeMap, BTreeSet};

use asap_executor::planner::ir::properties::selection::{constraint_of, Constraint};
use asap_executor::planner::ir::scalar::expr_ir::ScalarValue;
use asap_executor::planner::ir::scalar::ScalarExpr;
use asap_executor::planner::ir::schema::Schema;

use crate::series_ids::Series;
use crate::store::{column_kind, ColumnKind};

/// The values each restricted label may take; a series is selected when
/// every restricted label holds one of its values (`''` when it lacks the
/// label).
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) struct LabelSelection {
    values_by_label: BTreeMap<String, BTreeSet<String>>,
}

impl LabelSelection {
    /// The selection `predicates` (over `schema`) imply; `None` when no
    /// conjunct is pushed down (every series is read).
    pub(crate) fn from_predicates(schema: &Schema, predicates: &[ScalarExpr<()>]) -> Option<Self> {
        let mut values_by_label: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
        for conjunct in predicates.iter().flat_map(|p| p.conjuncts()) {
            let Some((label, values)) = label_values(schema, conjunct) else {
                continue;
            };
            match values_by_label.get_mut(&label) {
                Some(kept) => kept.retain(|value| values.contains(value)),
                None => {
                    values_by_label.insert(label, values);
                }
            }
        }
        (!values_by_label.is_empty()).then_some(Self { values_by_label })
    }

    /// Whether every restricted label of `series` (`''` when it lacks the
    /// label) is one of its values.
    pub(crate) fn holds(&self, series: &Series) -> bool {
        self.holds_besides(series, |_| false)
    }

    /// [`Self::holds`] of the restricted labels that are not a field of the
    /// rows (`is_field`): a field is judged per row, by its values
    /// ([`Self::values_by_label`]).
    pub(crate) fn holds_besides(&self, series: &Series, is_field: impl Fn(&str) -> bool) -> bool {
        self.values_by_label.iter().all(|(label, values)| {
            is_field(label) || values.contains(series.get(label).map_or("", String::as_str))
        })
    }

    /// Each restricted label and the values it may take.
    pub(crate) fn values_by_label(&self) -> &BTreeMap<String, BTreeSet<String>> {
        &self.values_by_label
    }
}

/// The label `conjunct` restricts and the values it allows: a
/// `Constraint::In` of `Utf8` values on a label column.
fn label_values(schema: &Schema, conjunct: &ScalarExpr<()>) -> Option<(String, BTreeSet<String>)> {
    let (column, Constraint::In(values)) = constraint_of(conjunct)? else {
        return None;
    };
    let Some(ColumnKind::Label(label)) = column_kind(schema, column) else {
        return None;
    };
    let values = values
        .into_iter()
        .map(|value| match value {
            ScalarValue::Utf8(text) => Some(text),
            _ => None,
        })
        .collect::<Option<BTreeSet<String>>>()?;
    Some((label, values))
}

#[cfg(test)]
mod tests {
    use super::*;
    use asap_executor::planner::ir::scalar::expr_ir::CompareOpKind;
    use asap_executor::planner::ir::scalar::ExprSemantics;
    use asap_executor::planner::ir::schema::{DataType, Field, PROMQL_SERIES_IDENTITY};

    use crate::series_ids::intern_pairs;

    /// `(ts, host, user, value, series identity)`: a SQL table stored as
    /// series.
    fn schema() -> Schema {
        Schema::with_time_index(
            vec![
                Field::plain("ts", DataType::Timestamp, false),
                Field::plain("host", DataType::Utf8, false),
                Field::plain("user", DataType::Utf8, false),
                Field::plain("value", DataType::Float64, false),
                Field::plain(PROMQL_SERIES_IDENTITY, DataType::Utf8, false),
            ],
            0,
            vec![],
        )
    }

    const TS: usize = 0;
    const HOST: usize = 1;
    const USER: usize = 2;
    const VALUE: usize = 3;
    const IDENTITY: usize = 4;

    type Expr = ScalarExpr<()>;

    /// No value: a label restricted to nothing.
    const NONE: &[&str] = &[];

    fn col(index: usize) -> Expr {
        ScalarExpr::Column(index)
    }

    fn text(value: &str) -> Expr {
        ScalarExpr::Literal(ScalarValue::Utf8(value.into()))
    }

    fn compare(left: Expr, op: CompareOpKind, right: Expr) -> Expr {
        ScalarExpr::Compare {
            left: Box::new(left),
            op,
            right: Box::new(right),
            semantics: ExprSemantics::Sql,
        }
    }

    fn eq(column: usize, value: &str) -> Expr {
        compare(col(column), CompareOpKind::Eq, text(value))
    }

    fn in_list(column: usize, values: &[&str], negated: bool) -> Expr {
        ScalarExpr::InList {
            expr: Box::new(col(column)),
            list: values.iter().map(|v| text(v)).collect(),
            negated,
        }
    }

    fn selection(pairs: &[(&str, &[&str])]) -> LabelSelection {
        LabelSelection {
            values_by_label: pairs
                .iter()
                .map(|(label, values)| {
                    (
                        label.to_string(),
                        values.iter().map(|v| v.to_string()).collect(),
                    )
                })
                .collect(),
        }
    }

    fn select(predicates: &[Expr]) -> Option<LabelSelection> {
        LabelSelection::from_predicates(&schema(), predicates)
    }

    /// `host = 'a'`, either side, and `host IN ('a', 'b')`.
    #[test]
    fn recognizes_equality_and_in_list() {
        let a = Some(selection(&[("host", &["a"])]));
        assert_eq!(select(&[eq(HOST, "a")]), a);
        assert_eq!(
            select(&[compare(text("a"), CompareOpKind::Eq, col(HOST))]),
            a
        );
        assert_eq!(
            select(&[in_list(HOST, &["a", "b"], false)]),
            Some(selection(&[("host", &["a", "b"])]))
        );
    }

    /// The rollup compensation form `host = 'a' OR host = 'b'` (an `IN`
    /// among the disjuncts included), and conjuncts nested in a `BoolAnd`.
    #[test]
    fn recognizes_an_or_of_equalities_on_one_label_and_nested_conjunctions() {
        assert_eq!(
            select(&[ScalarExpr::BoolOr(vec![eq(HOST, "a"), eq(HOST, "b")])]),
            Some(selection(&[("host", &["a", "b"])]))
        );
        assert_eq!(
            select(&[ScalarExpr::BoolOr(vec![
                eq(HOST, "a"),
                in_list(HOST, &["b", "c"], false),
            ])]),
            Some(selection(&[("host", &["a", "b", "c"])]))
        );
        assert_eq!(
            select(&[ScalarExpr::BoolAnd(vec![eq(HOST, "a"), eq(USER, "u")])]),
            Some(selection(&[("host", &["a"]), ("user", &["u"])]))
        );
    }

    /// Conjuncts on several labels are all kept; conjuncts on one label
    /// intersect (to nothing, when they share no value: no series is read,
    /// and the executor would have kept none).
    #[test]
    fn conjuncts_on_one_label_intersect() {
        assert_eq!(
            select(&[in_list(HOST, &["a", "b"], false), eq(USER, "u")]),
            Some(selection(&[("host", &["a", "b"]), ("user", &["u"])]))
        );
        assert_eq!(
            select(&[in_list(HOST, &["a", "b"], false), eq(HOST, "b")]),
            Some(selection(&[("host", &["b"])]))
        );
        assert_eq!(
            select(&[eq(HOST, "a"), eq(HOST, "b")]),
            Some(selection(&[("host", NONE)]))
        );
    }

    /// Recognized conjuncts are kept beside ignored ones (the time range,
    /// a value comparison), which the executor applies.
    #[test]
    fn keeps_recognized_conjuncts_beside_ignored_ones() {
        let time = compare(
            col(TS),
            CompareOpKind::Gt,
            ScalarExpr::Literal(ScalarValue::Timestamp(1_000)),
        );
        let value = compare(
            col(VALUE),
            CompareOpKind::Gt,
            ScalarExpr::Literal(ScalarValue::Float64(3.0)),
        );
        assert_eq!(
            select(&[time, in_list(HOST, &["a"], false), value]),
            Some(selection(&[("host", &["a"])]))
        );
    }

    /// Nothing is recognized from `NOT IN`, `!=`, `NOT`, regular
    /// expressions, `LIKE`, ranges, a function of a label, a label against
    /// another column or a non-text literal, the value, time or series
    /// identity column, or an `OR` over two labels or with another form.
    #[test]
    fn ignores_every_other_form() {
        let ignored = [
            in_list(HOST, &["a"], true),
            compare(col(HOST), CompareOpKind::Ne, text("a")),
            ScalarExpr::Not(Box::new(eq(HOST, "a"))),
            compare(col(HOST), CompareOpKind::Regex, text("a|b")),
            compare(col(HOST), CompareOpKind::NotRegex, text("a")),
            compare(col(HOST), CompareOpKind::Like, text("a%")),
            compare(col(HOST), CompareOpKind::Gt, text("a")),
            compare(col(HOST), CompareOpKind::Le, text("z")),
            compare(
                ScalarExpr::FunctionCall {
                    name: "lower".into(),
                    args: vec![col(HOST)],
                },
                CompareOpKind::Eq,
                text("a"),
            ),
            compare(col(HOST), CompareOpKind::Eq, col(USER)),
            compare(
                col(HOST),
                CompareOpKind::Eq,
                ScalarExpr::Literal(ScalarValue::Int64(1)),
            ),
            compare(
                col(VALUE),
                CompareOpKind::Eq,
                ScalarExpr::Literal(ScalarValue::Float64(1.0)),
            ),
            eq(IDENTITY, "{\"host\":\"a\"}"),
            ScalarExpr::BoolOr(vec![eq(HOST, "a"), eq(USER, "u")]),
            ScalarExpr::BoolOr(vec![
                eq(HOST, "a"),
                compare(col(HOST), CompareOpKind::Regex, text("b.*")),
            ]),
            ScalarExpr::IsNotNull(Box::new(col(HOST))),
        ];
        for predicate in ignored {
            assert_eq!(
                select(std::slice::from_ref(&predicate)),
                None,
                "{predicate:?}"
            );
        }
        assert_eq!(select(&[]), None);
    }

    /// A series is selected when each restricted label holds one of its
    /// values; a series lacking a restricted label reads it as `''`, so it is
    /// selected only when `''` is allowed. Values compare case-sensitively.
    #[test]
    fn holds_series_matching_every_restricted_label() {
        let chosen = selection(&[("host", &["a", "b"]), ("user", &["u"])]);
        let series = |pairs: &[(&str, &str)]| {
            let mut all = vec![("__name__", "label_selection_test")];
            all.extend_from_slice(pairs);
            intern_pairs(&all)
        };
        assert!(chosen.holds(series(&[("host", "a"), ("user", "u")])));
        assert!(chosen.holds(series(&[("host", "b"), ("user", "u"), ("x", "1")])));
        assert!(!chosen.holds(series(&[("host", "c"), ("user", "u")])));
        assert!(!chosen.holds(series(&[("host", "a"), ("user", "v")])));
        assert!(!chosen.holds(series(&[("host", "a")])));
        assert!(!selection(&[("host", NONE)]).holds(series(&[("host", "a")])));
        assert!(!selection(&[("host", &["A"])]).holds(series(&[("host", "a")])));
        let empty_or_a = selection(&[("host", &["", "a"])]);
        assert!(empty_or_a.holds(series(&[("user", "u")])));
        assert!(empty_or_a.holds(series(&[("host", "a")])));
        assert!(!empty_or_a.holds(series(&[("host", "b")])));
    }

    /// `label = ''` and an `IN` holding `''` are pushed down: they select the
    /// series lacking the label (and, for the `IN`, those holding a listed
    /// value), as the executor keeps their rows.
    #[test]
    fn pushes_down_the_value_a_missing_label_reads_as() {
        assert_eq!(select(&[eq(HOST, "")]), Some(selection(&[("host", &[""])])));
        assert_eq!(
            select(&[in_list(HOST, &["a", ""], false)]),
            Some(selection(&[("host", &["", "a"])]))
        );
    }
}
