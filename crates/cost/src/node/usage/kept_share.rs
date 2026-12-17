//! The share of rows a predicate keeps: each conjunct `column IN (k
//! values)` (also `column = v` and an `OR` of equalities on one column) on a
//! source column passed on unchanged whose distinct values N the sources
//! declare keeps k of the values left: the heaviest k's share under the
//! column's declared Zipf skew when the values stand for the heaviest ones
//! (a SIL binding from an upstream top-k), else k/N (rows per value
//! assumed uniform). Any other conjunct keeps every row.

use std::collections::{BTreeMap, BTreeSet};

use asap_types::ir::properties::selection::{constraint_of, Constraint};
use asap_types::ir::scalar::ScalarValue;
use asap_types::ir::schema::Schema;
use asap_types::ir::ScalarExpr;
use asap_types::workload::bounds::{value_share, KeptValues};

/// What the sources declare about one column's values.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(super) struct DeclaredValues {
    /// Its distinct values N (`distinct_values_per_label`).
    pub(super) distinct: u64,
    /// The Zipf exponent of rows over them (`zipf_exponent_per_label`),
    /// when declared.
    pub(super) zipf_exponent: Option<f64>,
}

/// What a predicate keeps of its input rows.
#[derive(Debug, Clone, PartialEq)]
pub(super) struct KeptShare<'a> {
    /// The share of rows kept, in (0, 1].
    pub(super) share: f64,
    /// The share of the restricted columns' values kept (k/N per column,
    /// multiplied), in (0, 1]: what it keeps of per-key states, one per
    /// group, whatever rows each folds. Equals `share` without skew.
    pub(super) value_share: f64,
    /// Each restricted column's distinct values left: the input's entries
    /// with the predicate's IN-lists applied.
    pub(super) kept_values_per_column: BTreeMap<&'a str, KeptValues>,
    /// The columns this predicate narrows at k/N because their sources
    /// declare no skew (the `UniformRowsPerValue` assumption).
    pub(super) assumed_uniform_columns: Vec<&'a str>,
}

/// The share of rows `conjuncts` keep over rows of `input_schema`, whose
/// `unchanged_columns` hold source columns as they are and whose restricted
/// columns have `kept_values_per_column` values left; `declared_values`
/// gives what the sources declare about a column, and
/// `heaviest_value_placeholders` the values standing for a column's
/// heaviest ones. Example: `host IN (10 values)` with N = 10,000 keeps 0.001
/// of the rows (0.299 when they are the heaviest 10 under Zipf(1)); a
/// second `host IN (5 of them)` above keeps 5 of the 10 left, 0.5.
pub(super) fn share_of_rows_kept<'a, C>(
    conjuncts: &[&ScalarExpr<C>],
    input_schema: &'a Schema,
    unchanged_columns: &BTreeSet<&str>,
    kept_values_per_column: &BTreeMap<&'a str, KeptValues>,
    declared_values: impl Fn(&str) -> Option<DeclaredValues>,
    heaviest_value_placeholders: &[ScalarValue],
) -> KeptShare<'a> {
    let mut kept = kept_values_per_column.clone();
    let mut share = 1.0;
    let mut value_share = 1.0;
    let mut assumed_uniform_columns = Vec::new();
    for conjunct in conjuncts.iter().flat_map(|c| c.conjuncts()) {
        let Some((column, Constraint::In(values))) = constraint_of(conjunct) else {
            continue;
        };
        let Some(field) = input_schema.fields.get(column) else {
            continue;
        };
        let name = field.name.as_str();
        if !unchanged_columns.contains(name) {
            continue;
        }
        let Some(declared) = declared_values(name) else {
            continue;
        };
        // Its distinct values, keyed by their text (`ScalarValue` has no
        // hash or order), so a long list costs one pass.
        let mut seen = std::collections::HashSet::with_capacity(values.len());
        let distinct: Vec<&ScalarValue> = values
            .iter()
            .filter(|value| seen.insert(format!("{value:?}")))
            .collect();
        // The heaviest values only when every value listed stands for one.
        let heaviest = !distinct.is_empty()
            && distinct
                .iter()
                .all(|value| heaviest_value_placeholders.contains(value));
        let step = narrow_column(&mut kept, name, declared, distinct.len() as u64, heaviest);
        share *= step.rows_kept_share;
        value_share *= step.value_share;
        if step.assumed_uniform && !assumed_uniform_columns.contains(&name) {
            assumed_uniform_columns.push(name);
        }
    }
    KeptShare {
        share,
        value_share,
        kept_values_per_column: kept,
        assumed_uniform_columns,
    }
}

/// One column's narrowing: the share of its rows and of its values kept,
/// and whether it narrows at k/N because no skew is declared.
struct ColumnStep {
    rows_kept_share: f64,
    value_share: f64,
    assumed_uniform: bool,
}

/// Narrows column `name` (declaring `declared`) to `listed` values, of the
/// values left of it in `kept` (else all it declares), recording what is
/// left: the heaviest values' share of the rows under the declared Zipf
/// skew when `heaviest`, else `listed / left`. Example: 10 values of a
/// `host` declaring 10,000 keep 0.001 of the rows; 10 more listed above
/// them keep 10 of the 10 left, 1.0.
fn narrow_column<'a>(
    kept: &mut BTreeMap<&'a str, KeptValues>,
    name: &'a str,
    declared: DeclaredValues,
    listed: u64,
    heaviest: bool,
) -> ColumnStep {
    let (before, row_share_before) = kept.get(name).map_or((declared.distinct, 1.0), |kept| {
        (
            kept.distinct_value_count.min(declared.distinct),
            kept.row_share,
        )
    });
    let before = before.max(1);
    let after = listed.min(before);
    let zipf_exponent = declared.zipf_exponent.filter(|_| heaviest);
    let rows_kept_share = share_of_rows_of_values(after, before, zipf_exponent);
    kept.insert(
        name,
        KeptValues {
            distinct_value_count: after,
            row_share: row_share_before * rows_kept_share,
        },
    );
    ColumnStep {
        rows_kept_share,
        value_share: share_of_rows_of_values(after, before, None),
        assumed_uniform: after < before && declared.zipf_exponent.is_none(),
    }
}

/// What a semi-join (`anti`: an anti-join) with a hole relation of
/// `bound_rows` rows keeps of its left input's rows, equal on
/// `key_columns`, whose distinct value tuples are `declared` (the one key
/// column's declaration, or the columns' values multiplied without a
/// skew). A semi-join on one column narrows it as `key IN (…)` does
/// ([`narrow_column`]): from the values left, the heaviest keys' share
/// under the declared skew when `holds_heaviest_values`. An anti-join
/// keeps the rows of the keys its hole does not bind, drawn from all the
/// declared ones, so it keeps that share of the values left too. Example:
/// 10 bound hosts of 10,000 keep 0.001 of the rows and of the per-host
/// states, and leave `host` 10 values; the heaviest 10 under Zipf(1) keep
/// 0.299 of the rows and still 0.001 of the per-host states; above an
/// IN-list of 10 hosts they keep all of its rows.
pub(super) fn share_of_rows_of_bound_keys<'a>(
    key_columns: &[&'a str],
    bound_rows: u64,
    declared: DeclaredValues,
    holds_heaviest_values: bool,
    anti: bool,
    kept_values_per_column: &BTreeMap<&'a str, KeptValues>,
) -> KeptShare<'a> {
    let mut kept = kept_values_per_column.clone();
    let mut assumed_uniform_columns = Vec::new();
    let distinct = declared.distinct.max(1);
    let bound_keys = bound_rows.min(distinct);
    let zipf_exponent = declared.zipf_exponent.filter(|_| holds_heaviest_values);
    let (share, value_share) = match (anti, key_columns) {
        (false, [column]) => {
            let step = narrow_column(
                &mut kept,
                column,
                declared,
                bound_keys,
                holds_heaviest_values,
            );
            if step.assumed_uniform {
                assumed_uniform_columns.push(*column);
            }
            (step.rows_kept_share, step.value_share)
        }
        (false, _) => (
            share_of_rows_of_values(bound_keys, distinct, None),
            share_of_rows_of_values(bound_keys, distinct, None),
        ),
        (true, _) => {
            let share = 1.0 - share_of_rows_of_values(bound_keys, distinct, zipf_exponent);
            let value_share = 1.0 - share_of_rows_of_values(bound_keys, distinct, None);
            if let [column] = key_columns {
                let (before, row_share_before) = kept.get(column).map_or((distinct, 1.0), |kept| {
                    (kept.distinct_value_count, kept.row_share)
                });
                kept.insert(
                    column,
                    KeptValues {
                        distinct_value_count: (before as f64 * value_share).round() as u64,
                        row_share: row_share_before * share,
                    },
                );
                if bound_keys > 0 && declared.zipf_exponent.is_none() {
                    assumed_uniform_columns.push(*column);
                }
            }
            (share, value_share)
        }
    };
    KeptShare {
        share,
        value_share,
        kept_values_per_column: kept,
        assumed_uniform_columns,
    }
}

/// The share of a column's rows that `kept` of its `values` distinct values
/// left hold: under a Zipf exponent s (`zipf_exponent`, given when the
/// values kept are the heaviest), H_kept(s)/H_values(s), the heaviest
/// values' mass (0.299 for 10 of 10,000 at s = 1); else `kept / values`,
/// rows per value uniform. Example: 10 of 10,000 hosts keep 0.001
/// uniformly.
pub(super) fn share_of_rows_of_values(kept: u64, values: u64, zipf_exponent: Option<f64>) -> f64 {
    match zipf_exponent {
        Some(exponent) if kept < values => {
            generalized_harmonic(kept, exponent) / generalized_harmonic(values, exponent)
        }
        Some(_) => 1.0,
        None => value_share(kept, values),
    }
}

/// H_n(s) = Σ_{i=1..n} 1/i^s: exact over the first 32 terms, the rest by
/// Euler–Maclaurin (the integral, the end, and the first and third
/// derivative corrections; relative error below 1e-11 for s in [0, 3]).
pub(super) fn generalized_harmonic(n: u64, exponent: f64) -> f64 {
    const EXACT_TERMS: u64 = 32;
    let exact: f64 = (1..=n.min(EXACT_TERMS))
        .map(|i| (i as f64).powf(-exponent))
        .sum();
    if n <= EXACT_TERMS {
        return exact;
    }
    let (m, n) = (EXACT_TERMS as f64, n as f64);
    let s = exponent;
    let integral = if (s - 1.0).abs() < 1e-12 {
        (n / m).ln()
    } else {
        (n.powf(1.0 - s) - m.powf(1.0 - s)) / (1.0 - s)
    };
    let ends = (n.powf(-s) - m.powf(-s)) / 2.0;
    let first_derivatives = s * (m.powf(-s - 1.0) - n.powf(-s - 1.0)) / 12.0;
    let third_derivatives =
        s * (s + 1.0) * (s + 2.0) * (n.powf(-s - 3.0) - m.powf(-s - 3.0)) / 720.0;
    exact + integral + ends + first_derivatives + third_derivatives
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The top 10 of 10,000 values under Zipf(1) hold H_10/H_10000 of the
    /// rows, 0.2993 (a measured run on Zipf(1) data kept 0.293); uniform,
    /// 0.001.
    #[test]
    fn the_heaviest_values_keep_their_zipf_mass() {
        let share = share_of_rows_of_values(10, 10_000, Some(1.0));
        assert!((share - 0.299_253).abs() < 1e-5, "{share}");
        assert_eq!(share_of_rows_of_values(10, 10_000, None), 0.001);
        assert_eq!(share_of_rows_of_values(10_000, 10_000, Some(1.0)), 1.0);
    }

    /// `host IN (…)` over a one-column `host` schema declaring 10,000
    /// hosts under Zipf(1), with `__sil_Y_0` and `__sil_Y_1` the heaviest
    /// values' placeholders: the share it keeps.
    fn share_of(values: &[&str]) -> f64 {
        use asap_types::ir::schema::{DataType, Field};
        let schema = Schema::new(vec![Field::plain("host", DataType::Utf8, false)]);
        let in_list: ScalarExpr<usize> = ScalarExpr::InList {
            expr: Box::new(ScalarExpr::Column(0)),
            list: values
                .iter()
                .map(|value| ScalarExpr::Literal(ScalarValue::Utf8((*value).into())))
                .collect(),
            negated: false,
        };
        share_of_rows_kept(
            &[&in_list],
            &schema,
            &BTreeSet::from(["host"]),
            &BTreeMap::new(),
            |_| {
                Some(DeclaredValues {
                    distinct: 10_000,
                    zipf_exponent: Some(1.0),
                })
            },
            &[
                ScalarValue::Utf8("__sil_Y_0".into()),
                ScalarValue::Utf8("__sil_Y_1".into()),
            ],
        )
        .share
    }

    /// A value listed twice counts once: `host IN ('a', 'a')` keeps one
    /// host's rows, 1/10,000.
    #[test]
    fn a_repeated_in_list_value_counts_once() {
        assert_eq!(share_of(&["a", "a"]), 0.0001);
    }

    /// Only a list made of the heaviest values' placeholders alone keeps
    /// their Zipf share (H_2/H_10000 = 0.1533); one placeholder beside a
    /// literal host is two arbitrary hosts, 2/10,000.
    #[test]
    fn a_placeholder_beside_a_literal_is_not_the_heaviest_values() {
        assert!((share_of(&["__sil_Y_0", "__sil_Y_1"]) - 0.153_3).abs() < 1e-4);
        assert_eq!(share_of(&["__sil_Y_0", "h7"]), 0.0002);
    }

    /// The tail approximation matches the exact sum past its exact terms.
    #[test]
    fn the_harmonic_tail_matches_the_exact_sum() {
        for exponent in [0.0, 0.5, 1.0, 1.2, 2.0] {
            for n in [33_u64, 1_000, 20_000] {
                let exact: f64 = (1..=n).map(|i| (i as f64).powf(-exponent)).sum();
                let approximate = generalized_harmonic(n, exponent);
                assert!(
                    ((approximate - exact) / exact).abs() < 1e-11,
                    "{exponent}, {n}"
                );
            }
        }
    }
}
