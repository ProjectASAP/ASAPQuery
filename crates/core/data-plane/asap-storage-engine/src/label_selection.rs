//! The series a raw read needs, from its `Scan`'s predicates: label
//! predicate pushdown. A raw read returns every series' rows in its time
//! range; the executor re-applies the `Scan`'s predicates to them
//! (`asap_executor::sources::DataStore::read_raw_data`: the predicates are
//! a hint). A read whose predicates restrict a label to a few values
//! returns the rows of the series holding one of them only, so the
//! executor converts and filters those rather than every series' rows.
//!
//! Recognized, per conjunct of the predicates (a `BoolAnd` is flattened),
//! on a label column of the read's schema (a `Utf8` column other than the
//! series identity) compared with `Utf8` literals:
//! - `label = 'v'` (either side),
//! - `label IN ('v1', .., 'vn')`,
//! - `label = 'v1' OR .. OR label = 'vn'` on one label (the planner's
//!   rollup compensation form), an `IN` among the disjuncts included.
//!
//! Every other conjunct (`NOT IN`, `!=`, regular expressions, `LIKE`,
//! ranges, functions of a label, other columns, an `OR` over several
//! labels) is ignored: the executor applies it. A conjunct allowing the
//! empty value is ignored too, as a series lacking the label reads it as
//! `''`. Conjuncts on one label intersect.

use std::collections::{BTreeMap, BTreeSet};

use asap_executor::planner::ir::scalar::expr_ir::{CompareOpKind, ScalarValue};
use asap_executor::planner::ir::scalar::ScalarExpr;
use asap_executor::planner::ir::schema::{DataType, FieldDataType, Schema, PROMQL_SERIES_IDENTITY};

use crate::series_ids::Series;

/// The values each restricted label may take; a series is selected when
/// every restricted label holds one of its values.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) struct LabelSelection {
    values_by_label: BTreeMap<String, BTreeSet<String>>,
}

impl LabelSelection {
    /// The selection `predicates` (over `schema`) imply; `None` when no
    /// conjunct is recognized (every series is read).
    pub(crate) fn from_predicates(schema: &Schema, predicates: &[ScalarExpr<()>]) -> Option<Self> {
        let mut values_by_label: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
        let mut conjuncts: Vec<&ScalarExpr<()>> = predicates.iter().collect();
        while let Some(conjunct) = conjuncts.pop() {
            if let ScalarExpr::BoolAnd(nested) = conjunct {
                conjuncts.extend(nested);
                continue;
            }
            let Some((label, values)) = label_values(schema, conjunct) else {
                continue;
            };
            match values_by_label.get_mut(label) {
                Some(kept) => kept.retain(|value| values.contains(value)),
                None => {
                    values_by_label.insert(label.to_string(), values);
                }
            }
        }
        (!values_by_label.is_empty()).then_some(Self { values_by_label })
    }

    /// Whether `series` holds one of the values of every restricted label.
    pub(crate) fn holds(&self, series: &Series) -> bool {
        self.values_by_label.iter().all(|(label, values)| {
            series
                .get(label)
                .is_some_and(|value| values.contains(value))
        })
    }
}

/// The label `conjunct` restricts and the values it allows, when it is
/// one of the recognized forms and allows no empty value.
fn label_values<'a>(
    schema: &'a Schema,
    conjunct: &ScalarExpr<()>,
) -> Option<(&'a str, BTreeSet<String>)> {
    let (label, values) = match conjunct {
        ScalarExpr::BoolOr(disjuncts) => {
            let mut label = None;
            let mut values = BTreeSet::new();
            for disjunct in disjuncts {
                let (one_label, one_values) = equality_or_in(schema, disjunct)?;
                if label.is_some_and(|label| label != one_label) {
                    return None;
                }
                label = Some(one_label);
                values.extend(one_values);
            }
            (label?, values)
        }
        other => equality_or_in(schema, other)?,
    };
    (!values.contains("")).then_some((label, values))
}

/// `label = 'v'` (either side) or `label IN ('v1', ..)`.
fn equality_or_in<'a>(
    schema: &'a Schema,
    expr: &ScalarExpr<()>,
) -> Option<(&'a str, BTreeSet<String>)> {
    match expr {
        ScalarExpr::Compare {
            left,
            op: CompareOpKind::Eq,
            right,
            ..
        } => {
            let (column, literal) = match (&**left, &**right) {
                (ScalarExpr::Column(column), literal) | (literal, ScalarExpr::Column(column)) => {
                    (*column, literal)
                }
                _ => return None,
            };
            Some((
                label_column(schema, column)?,
                BTreeSet::from([text(literal)?]),
            ))
        }
        ScalarExpr::InList {
            expr,
            list,
            negated: false,
        } => {
            let ScalarExpr::Column(column) = &**expr else {
                return None;
            };
            let values = list.iter().map(text).collect::<Option<BTreeSet<_>>>()?;
            Some((label_column(schema, *column)?, values))
        }
        _ => None,
    }
}

/// The name of `schema`'s column `index` when it holds a label: text,
/// neither the time column nor the series identity.
fn label_column(schema: &Schema, index: usize) -> Option<&str> {
    let field = schema.fields.get(index)?;
    (Some(index) != schema.time_index
        && field.name != PROMQL_SERIES_IDENTITY
        && field.dtype == FieldDataType::Plain(DataType::Utf8))
    .then_some(field.name.as_str())
}

fn text(literal: &ScalarExpr<()>) -> Option<String> {
    match literal {
        ScalarExpr::Literal(ScalarValue::Utf8(value)) => Some(value.clone()),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use asap_executor::planner::ir::scalar::ExprSemantics;
    use asap_executor::planner::ir::schema::Field;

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
    /// identity column, an `OR` over two labels or with another form, or
    /// a value the missing label reads as (`''`).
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
            eq(HOST, ""),
            in_list(HOST, &["a", ""], false),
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
    /// values; a series lacking a restricted label is not.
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
    }
}
