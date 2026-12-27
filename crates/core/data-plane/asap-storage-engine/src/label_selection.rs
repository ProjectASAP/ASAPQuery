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
//! A read judges each series by the ids of its label names and the hashes
//! of its label values ([`LabelSelection::by_name_ids_and_value_hashes`]),
//! not by their texts. Two values may share a hash, so a read may keep a
//! series holding neither of a label's values; the executor's filter drops
//! its rows. It never drops a series holding one of them, so answers stay
//! exact.

use std::collections::{BTreeMap, BTreeSet};

use asap_executor::planner::ir::properties::selection::{constraint_of, Constraint};
use asap_executor::planner::ir::scalar::expr_ir::ScalarValue;
use asap_executor::planner::ir::scalar::ScalarExpr;
use asap_executor::planner::ir::schema::Schema;

use crate::series_ids::{label_name_ids, label_value_hash, Series};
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
        self.values_by_label
            .iter()
            .all(|(label, values)| values.contains(series.get(label).map_or("", String::as_str)))
    }

    /// The selection by label name ids and value hashes, judging a series
    /// without reading its texts; the names' ids are read under one
    /// interner lock.
    pub(crate) fn by_name_ids_and_value_hashes(&self) -> HashedLabelSelection {
        let (name_ids, series_interned) =
            label_name_ids(self.values_by_label.keys().map(String::as_str));
        let hashed_below = if name_ids.iter().all(Option::is_some) {
            u32::MAX
        } else {
            series_interned
        };
        let labels = self
            .values_by_label
            .values()
            .zip(name_ids)
            .map(|(values, name_id)| {
                let mut value_hashes: Vec<u32> =
                    values.iter().map(|value| label_value_hash(value)).collect();
                value_hashes.sort_unstable();
                value_hashes.dedup();
                HashedLabel {
                    name_id,
                    value_hashes,
                    lacking_kept: values.contains(""),
                }
            })
            .collect();
        HashedLabelSelection {
            labels,
            hashed_below,
        }
    }
}

/// A [`LabelSelection`] by label name ids and value hashes
/// ([`crate::series_ids::label_name_ids`],
/// [`crate::series_ids::label_value_hash`]).
pub(crate) struct HashedLabelSelection {
    labels: Vec<HashedLabel>,
    /// Series with a lower id are judged by hash: every series when each
    /// restricted label name had an id; otherwise the series interned
    /// before the selection was taken, which lack the names without one.
    hashed_below: u32,
}

/// One restricted label, by name id and value hashes.
struct HashedLabel {
    /// `None` when no series held the name when the selection was taken.
    name_id: Option<u32>,
    /// The allowed values' hashes, sorted.
    value_hashes: Vec<u32>,
    /// Whether `''` is allowed, so a series lacking the label is kept.
    lacking_kept: bool,
}

impl HashedLabelSelection {
    /// Whether every restricted label of `series` (`''` when it lacks the
    /// label) holds the hash of one of its values: true for every series
    /// [`LabelSelection::holds`], and for a series holding a value whose
    /// hash collides with an allowed one. `None` for a series it cannot
    /// judge: one interned after the selection was taken when a
    /// restricted label name had no id then.
    pub(crate) fn may_hold(&self, series: &Series) -> Option<bool> {
        if series.id >= self.hashed_below {
            return None;
        }
        Some(self.labels.iter().all(|label| {
            match label.name_id.and_then(|name_id| series.value_hash(name_id)) {
                Some(hash) => label.value_hashes.binary_search(&hash).is_ok(),
                None => label.lacking_kept,
            }
        }))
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
        // By name ids and value hashes, the same verdicts.
        let hashed = |chosen: &LabelSelection, pairs: &[(&str, &str)]| {
            chosen
                .by_name_ids_and_value_hashes()
                .may_hold(series(pairs))
        };
        assert_eq!(hashed(&chosen, &[("host", "a"), ("user", "u")]), Some(true));
        assert_eq!(
            hashed(&chosen, &[("host", "c"), ("user", "u")]),
            Some(false)
        );
        assert_eq!(hashed(&chosen, &[("host", "a")]), Some(false));
        let upper_a = selection(&[("host", &["A"])]);
        assert_eq!(hashed(&upper_a, &[("host", "a")]), Some(false));
        assert_eq!(hashed(&empty_or_a, &[("user", "u")]), Some(true));
        assert_eq!(hashed(&empty_or_a, &[("host", "b")]), Some(false));
    }

    /// Judging a series by its label name ids and value hashes keeps
    /// exactly the series judging it by its texts keeps, on random series
    /// and selections: labels lacking, held empty or never held by any
    /// series; texts that are another label's value or name; values no
    /// series holds; `''` allowed or not. A value accepted under the wrong
    /// label, or a lacking label read as anything but `''`, shows. (Real
    /// hashes of these few texts do not collide; a forced collision is
    /// [`a_value_hash_collision_keeps_a_series_and_drops_none`].)
    #[test]
    fn judging_by_hashes_equals_judging_by_texts() {
        let mut state = 0x1d5_u64;
        let mut random = move |below: usize| {
            state = state
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1_442_695_040_888_963_407);
            (state >> 33) as usize % below
        };
        // `hash_n0` is a label of no series; `hash_n1` and `hash_v1` are
        // both a name and a value; `hash_v4` is no series' value.
        let names = ["hash_n0", "hash_n1", "hash_n2", "hash_v1"];
        let values = ["", "hash_v1", "hash_v2", "hash_n1", "hash_v4"];
        let series: Vec<&Series> = (0..200)
            .map(|i| {
                let mut pairs = vec![("__name__".to_string(), format!("hash_metric{i}"))];
                for name in &names[1..] {
                    match random(4) {
                        0 => {}
                        held => pairs.push((name.to_string(), values[held - 1].to_string())),
                    }
                }
                intern_pairs(&pairs)
            })
            .collect();
        let (mut kept, mut dropped) = (0, 0);
        for _ in 0..2_000 {
            let mut restrictions: Vec<(&str, Vec<&str>)> = Vec::new();
            for name in names {
                if random(2) == 0 {
                    let allowed = (0..random(4)).map(|_| values[random(values.len())]);
                    restrictions.push((name, allowed.collect()));
                }
            }
            let restrictions: Vec<(&str, &[&str])> = restrictions
                .iter()
                .map(|(name, allowed)| (*name, allowed.as_slice()))
                .collect();
            let chosen = selection(&restrictions);
            let hashed = chosen.by_name_ids_and_value_hashes();
            for one in &series {
                let holds = chosen.holds(one);
                assert_eq!(
                    hashed.may_hold(one),
                    Some(holds),
                    "{chosen:?} on {:?}",
                    one.labels()
                );
                kept += usize::from(holds);
                dropped += usize::from(!holds);
            }
        }
        assert!(kept > 10_000 && dropped > 10_000, "{kept} {dropped}");
    }

    /// Two values sharing a hash (forced: `"v~collides"` hashes as `"v"`)
    /// make the hashed judgment keep a series holding the other value, a
    /// false positive the executor's filter removes; a series holding an
    /// allowed value is still kept, so none is dropped wrongly.
    #[test]
    fn a_value_hash_collision_keeps_a_series_and_drops_none() {
        let series = |host: &str| intern_pairs(&[("__name__", "hash_collision"), ("host", host)]);
        let (plain, colliding) = (series("a"), series("a~collides"));
        for allowed in ["a", "a~collides"] {
            let chosen = selection(&[("host", &[allowed])]);
            let hashed = chosen.by_name_ids_and_value_hashes();
            for one in [plain, colliding] {
                assert_eq!(hashed.may_hold(one), Some(true), "{allowed} on {one:?}");
            }
            assert_ne!(chosen.holds(plain), chosen.holds(colliding));
        }
        let other = selection(&[("host", &["b"])]).by_name_ids_and_value_hashes();
        assert_eq!(other.may_hold(colliding), Some(false));
    }

    /// A selection restricting a label no series holds yet judges the
    /// series interned before it by hash (they lack the label) and leaves
    /// those interned after it, which may hold the label, to the texts.
    /// A selection whose every label name has an id judges every series.
    #[test]
    fn a_label_first_held_after_the_selection_is_judged_by_text() {
        let series = |pairs: &[(&str, &str)]| {
            let mut all = vec![("__name__", "late_label_test")];
            all.extend_from_slice(pairs);
            intern_pairs(&all)
        };
        let before = series(&[("host", "late_a")]);
        let late_or_empty = selection(&[("late_label_selection_test", &["x", ""])]);
        let late_x = selection(&[("late_label_selection_test", &["x"])]);
        let (hashed_or_empty, hashed_x) = (
            late_or_empty.by_name_ids_and_value_hashes(),
            late_x.by_name_ids_and_value_hashes(),
        );
        assert_eq!(hashed_or_empty.may_hold(before), Some(true));
        assert_eq!(hashed_x.may_hold(before), Some(false));
        let after = series(&[("late_label_selection_test", "y")]);
        assert_eq!(hashed_or_empty.may_hold(after), None);
        assert_eq!(hashed_x.may_hold(after), None);
        assert!(!late_or_empty.holds(after));
        // Taken now, the name has an id: every series is judged by hash.
        let later = series(&[("late_label_selection_test", "x")]);
        let hashed_now = late_x.by_name_ids_and_value_hashes();
        assert_eq!(hashed_now.may_hold(after), Some(false));
        assert_eq!(hashed_now.may_hold(later), Some(true));
        assert_eq!(hashed_now.may_hold(before), Some(false));
        let newest = series(&[("host", "late_b"), ("late_label_selection_test", "x")]);
        assert_eq!(hashed_now.may_hold(newest), Some(true));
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
