//! Bounds read from the data workload: rows, groups and values per result,
//! source rates, and confirmed weights.

use crate::ir::Slot;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::rc::Rc;

use crate::ir::operator::arguments::{
    BinaryOpKind, JoinKind, PromQLVectorSetOpKind, RelationalSetOpKind,
};
use crate::ir::operator::{AggIntent, GroupKeys, Reduction, Source};
use crate::ir::schema::Schema;
use crate::ir::{
    ASAPOp, NonASAPOp, Operator, OperatorNode, OperatorResultKind, QueryRoot, ScalarExpr,
};
use crate::plan::physical_asap_dag::PhysicalASAPOperatorPayload as Payload;
use crate::plan::ValueSign;
use crate::summary_type::SketchStatistic;
use crate::workload::{DataWorkload, PrometheusMetricType, SourceFacts, ValueMagnitudeRange};

/// A scan source's name: its PromQL metric or SQL table.
pub fn source_name(source: &Source) -> &str {
    match source {
        Source::TimeSeries { metric } => metric,
        Source::Table { table_ref } => table_ref,
    }
}

/// An upper bound on the rows one node and the operators below it see or
/// return per evaluation, in terms of the sources they read:
/// `copies_per_source[s]` times the series of `s`, plus `constant_rows`.
#[derive(Debug, Clone, Default, PartialEq)]
struct RowBound {
    copies_per_source: BTreeMap<String, u64>,
    constant_rows: u64,
}

impl RowBound {
    /// The bound of a node that returns at most as many rows as its largest
    /// input, source by source: a fold, a join, a filter.
    fn largest(inputs: &[RowBound]) -> Self {
        let mut bound = RowBound::default();
        for input in inputs {
            for (source, copies) in &input.copies_per_source {
                let entry = bound.copies_per_source.entry(source.clone()).or_default();
                *entry = (*entry).max(*copies);
            }
            bound.constant_rows = bound.constant_rows.max(input.constant_rows);
        }
        bound
    }

    /// The bound of a union, which returns every row of each input.
    fn sum(inputs: &[RowBound]) -> Self {
        let mut bound = RowBound::default();
        for input in inputs {
            for (source, copies) in &input.copies_per_source {
                *bound.copies_per_source.entry(source.clone()).or_default() += copies;
            }
            bound.constant_rows += input.constant_rows;
        }
        bound
    }
}

/// [`RowBound`] of `node`: a scan returns its source's series once; a union
/// (PromQL `or`, SQL `UNION`, `Concat`) the rows of all its branches; a
/// constant vector one row and `VALUES` its rows; any other operator at
/// most as many as its largest input. `cache` holds the shared nodes' bounds.
fn row_bound(
    node: &Rc<OperatorNode>,
    cache: &mut HashMap<*const OperatorNode, RowBound>,
) -> RowBound {
    if let Some(bound) = cache.get(&Rc::as_ptr(node)) {
        return bound.clone();
    }
    let inputs: Vec<RowBound> = node
        .children()
        .into_iter()
        .map(|child| row_bound(child, cache))
        .collect();
    let bound = match node.non_asap() {
        Some(NonASAPOp::Scan { source, .. }) => RowBound {
            copies_per_source: [(source_name(source).to_string(), 1)].into(),
            constant_rows: 0,
        },
        Some(NonASAPOp::Values { rows, .. }) => RowBound {
            constant_rows: rows.len() as u64,
            ..RowBound::largest(&inputs)
        },
        // One row out, but the operators below still read their sources'
        // rows, which the bound keeps; `at_most_one_row` makes `G` of a
        // `vector()` root 1.
        Some(NonASAPOp::PromqlVectorFromScalar(_)) => {
            let mut bound = RowBound::largest(&inputs);
            bound.constant_rows = bound.constant_rows.max(1);
            bound
        }
        Some(
            NonASAPOp::SetOp {
                kind: RelationalSetOpKind::Union,
                ..
            }
            | NonASAPOp::Concat { .. },
        ) => RowBound::sum(&inputs),
        Some(NonASAPOp::BinaryOp { operator, .. })
            if operator.kind == BinaryOpKind::Set(PromQLVectorSetOpKind::Or) =>
        {
            RowBound::sum(&inputs)
        }
        _ => RowBound::largest(&inputs),
    };
    cache.insert(Rc::as_ptr(node), bound.clone());
    bound
}

/// An upper bound on the rows any operator of `root` sees or returns in one
/// evaluation (`row_bound`), from the series count each source it reads
/// declares: the input row count of its folds, and `G` for a PromQL
/// instant vector ([`values_per_result`]). A join or fold of one source
/// counts it once; an `or` counts each branch. `None` when `root` reads no
/// source, or a source it reads declares no series count.
pub fn series_read(root: &QueryRoot, data: &DataWorkload) -> Option<u64> {
    let mut cache = HashMap::new();
    let inputs: Vec<RowBound> = root
        .operator_refs()
        .into_iter()
        .map(|node| row_bound(node, &mut cache))
        .collect();
    let bound = RowBound::largest(&inputs);
    if bound.copies_per_source.is_empty() {
        return None;
    }
    let mut rows = bound.constant_rows;
    for (source, copies) in &bound.copies_per_source {
        rows += copies * data.sources.get(source)?.series_count?;
    }
    Some(rows)
}

/// How many values one evaluation of `root` returns at most (`G`, $n_q$):
/// one for a scalar root and for a root of at most one row
/// (`at_most_one_row`), provable from the query. Otherwise the smaller of
/// two bounds, either alone when the other is unknown (`smaller_known`):
/// - `values_by_keys`, the memo's bound for the root's group
///   (`Memo::max_values_per_evaluation`): the product, over the scans its
///   group keys come from, of each key set's declared distinct values,
///   clamped to the rows its grouping reads; the rule that also bounds the
///   readout values a query reads, so `GROUP BY dst` with 300 `dst` values
///   declared gives 300, whatever groups of rows the table declares;
/// - for a PromQL instant vector, `series_read` ([`series_read`]), which
///   bounds the values it can return (each branch of an `or` adds its own).
///
/// `None` when neither applies: an ungrouped SQL result, a grouping by an
/// undeclared key over rows of unknown count, a range vector.
pub fn values_per_result(
    root: &QueryRoot,
    series_read: Option<u64>,
    values_by_keys: Option<u64>,
) -> Option<u64> {
    let node = match root {
        QueryRoot::Scalar(_) => return Some(1),
        QueryRoot::Operator(node) if at_most_one_row(node) => return Some(1),
        QueryRoot::Operator(node) => node,
    };
    let by_series = (node.result_kind == OperatorResultKind::InstantVector)
        .then_some(series_read)
        .flatten();
    smaller_known(values_by_keys, by_series).map(|values| values.max(1))
}

/// The smaller of two upper bounds, either alone when the other is
/// unknown: `(Some(300), Some(96))` gives 96, `(None, Some(96))` 96.
pub(crate) fn smaller_known(a: Option<u64>, b: Option<u64>) -> Option<u64> {
    match (a, b) {
        (Some(a), Some(b)) => Some(a.min(b)),
        (a, b) => a.or(b),
    }
}

/// Whether `node` returns at most one row whatever its input: a global
/// aggregate or summary (a reduction with no group keys), `vector(s)`, and
/// above one only operators that keep or drop its rows, or join two such
/// inputs without adding unmatched rows of both sides.
fn at_most_one_row(node: &OperatorNode) -> bool {
    let global = |reduction: &crate::ir::operator::Reduction| {
        reduction
            .group_keys()
            .is_some_and(|by| !by.is_without() && by.keys().is_empty())
    };
    match &node.operator {
        // A top-k or `count_values` returns several rows per group.
        Operator::NonASAP(NonASAPOp::Aggregate {
            reduction: Slot::Value(reduction),
            measures,
            ..
        }) => global(reduction) && measures.iter().all(|m| {
            matches!(
                m,
                Slot::Value(measure)
                    if !matches!(measure, AggIntent::TopK { .. } | AggIntent::CountValues { .. })
            )
        }),
        Operator::ASAP(ASAPOp::SummaryAgg { reduction, .. }) => global(reduction),
        // A rollup to no keys gives one state.
        Operator::ASAP(ASAPOp::SummaryMerge {
            group_by: Some(keys),
            ..
        }) => keys.is_empty(),
        // A merge gives one state per group, whatever the tumbling windows it merges.
        Operator::ASAP(ASAPOp::SummaryMerge { children, .. }) => matches!(
            children.first().and_then(|first| first.summary_build()),
            Some(
                ASAPOp::SummaryAgg { reduction, .. } | ASAPOp::SummaryTumblingWindowChain { reduction, .. }
            ) if global(&reduction)
        ),
        Operator::ASAP(ASAPOp::SummaryEstimate {
            summary_input,
            query,
        }) => !matches!(query, SketchStatistic::TopK { .. }) && at_most_one_row(summary_input),
        Operator::ASAP(ASAPOp::FinalizeExactAccumulator { child, .. }) => at_most_one_row(child),
        // `vector(s)` turns one scalar into one row.
        Operator::NonASAP(NonASAPOp::PromqlVectorFromScalar(_)) => true,
        Operator::NonASAP(
            NonASAPOp::Project { child, .. }
            | NonASAPOp::Filter { child, .. }
            | NonASAPOp::Sort { child, .. }
            | NonASAPOp::Limit { child, .. }
            | NonASAPOp::Dedup { child, .. },
        ) => at_most_one_row(child),
        Operator::NonASAP(NonASAPOp::Join {
            kind, left, right, ..
        }) => match kind {
            JoinKind::Semi | JoinKind::Anti => at_most_one_row(left),
            JoinKind::Full => false,
            _ => at_most_one_row(left) && at_most_one_row(right),
        },
        Operator::NonASAP(NonASAPOp::BinaryOp { lhs, rhs, .. }) => {
            at_most_one_row(lhs) && at_most_one_row(rhs)
        }
        _ => false,
    }
}

/// The sign `data` declares for `source`'s `column`: its
/// [`SourceFacts::column_signs`] entry (a histogram or summary family's
/// applies to its series, [`DataWorkload::series_facts`]), else
/// `NonNegative` for a counter's `value` (a family's `_count` is a counter,
/// its `_sum` is not: observations may be negative), else `Unknown`. The
/// memo signs a `Scan`'s columns by this rule, and DDSketch costing reads
/// it. E.g. a counter `requests_total` gives `NonNegative` for `value`, or
/// `Unknown` when it declares `{"value": "unknown"}`; a SQL table declaring
/// `{"latency": "non_negative"}` gives `NonNegative` for `latency`.
pub fn declared_sign(data: &DataWorkload, source: &str, column: &str) -> ValueSign {
    declared_column_sign(data.series_facts(source), column)
}

/// [`declared_sign`] from the facts and series type
/// [`DataWorkload::series_facts`] finds for the source, for a caller that
/// holds only the sources: `Unknown` when there are none.
// Public only for the planner's memo (asap-memo); not part of the contract.
#[doc(hidden)]
pub fn declared_column_sign(
    series_facts: Option<(&SourceFacts, Option<PrometheusMetricType>)>,
    column: &str,
) -> ValueSign {
    let Some((facts, series_type)) = series_facts else {
        return ValueSign::Unknown;
    };
    match facts.column_signs.get(column) {
        Some(&declared) => declared,
        None if column == "value" && series_type == Some(PrometheusMetricType::Counter) => {
            ValueSign::NonNegative
        }
        None => ValueSign::Unknown,
    }
}

/// Whether `data` declares every value of `source`'s `column` non-negative
/// ([`declared_sign`]).
pub fn declared_non_negative(data: &DataWorkload, source: &str, column: &str) -> bool {
    declared_sign(data, source, column) == ValueSign::NonNegative
}

/// The range of magnitudes of `column`'s non-zero values over every source
/// in `sources`, from each one's own declared `column_magnitudes`
/// ([`SourceFacts::column_magnitudes`](crate::workload::SourceFacts::column_magnitudes)):
/// the smallest `min_abs` and the largest `max_abs` among them. Each series
/// is read under its own name, so a histogram family `foo`'s range does not
/// bound `foo_sum`, `foo_count` or `foo_bucket`. `None` when `sources` is
/// empty or some source declares none for `column`. E.g. sources declaring
/// `[0.001, 10]` and `[0.01, 100]` give `[0.001, 100]`.
pub fn declared_value_magnitude_range<'a>(
    data: &DataWorkload,
    sources: impl IntoIterator<Item = &'a str>,
    column: &str,
) -> Option<ValueMagnitudeRange> {
    let declared = |source: &str| {
        data.sources
            .get(source)?
            .column_magnitudes
            .get(column)
            .copied()
    };
    let mut sources = sources.into_iter();
    let first = declared(sources.next()?)?;
    sources.try_fold(first, |union, source| {
        let range = declared(source)?;
        Some(ValueMagnitudeRange {
            min_abs: union.min_abs.min(range.min_abs),
            max_abs: union.max_abs.max(range.max_abs),
        })
    })
}

/// Rows per millisecond the sources in `sources` receive together, each
/// at its own rate: `series_count` series each sampled every
/// `sample_interval`, or, for a source that does not declare both, its
/// share of the workload's `rows_per_second` by series count when every
/// source declares one, else all of it (no source receives more). A node
/// reading no source sees the whole `rows_per_second`. `None` when a
/// source's rate has neither (the arrival declares no rate).
pub fn source_rows_per_ms(sources: &BTreeSet<&str>, data: &DataWorkload) -> Option<f64> {
    let workload_rows_per_ms = data.arrival.rows_per_second().map(|rows| rows / 1_000.0);
    if sources.is_empty() {
        return workload_rows_per_ms;
    }
    let mut every_source: BTreeSet<&str> = data.sources.keys().map(String::as_str).collect();
    every_source.extend(sources.iter().copied());
    let every_source_series = declared_series(&every_source, data);
    // Sources with a rate of their own, and the share of the workload's
    // rate the others receive together (all of it at most).
    let (mut own, mut shared) = (0.0, 0.0);
    for source in sources {
        let facts = data.sources.get(*source);
        match facts.and_then(|facts| facts.series_count.zip(facts.sample_interval)) {
            Some((series, interval)) if interval.0 > 0 => {
                own += series as f64 / interval.0 as f64;
            }
            _ => {
                let workload_rows_per_ms = workload_rows_per_ms?;
                let series = facts.and_then(|facts| facts.series_count);
                shared += match (series, every_source_series) {
                    (Some(series), Some(every)) => {
                        workload_rows_per_ms * series as f64 / every.max(1) as f64
                    }
                    _ => workload_rows_per_ms,
                };
            }
        }
    }
    Some(own + workload_rows_per_ms.map_or(shared, |all| shared.min(all)))
}

/// The names of `node`'s output columns that still hold one source row's
/// label (or column) values unchanged, given each producer's: every column
/// of a scan; through operators that keep their input's rows and columns
/// (filter, sort, limit, dedup, time range, cover and shift, a semi- or
/// anti-join's left rows), a projection or
/// grouping key that passes a column on under its own name, a per-series
/// reduction's other columns, a union's columns unchanged in every branch,
/// and a summary's grouping columns (also a wider window merged from a
/// narrower chain). Any other operator (a join or binary
/// operator pairing rows, a relabeling, a computed column) gives none, so a
/// declared label set never bounds values it does not describe.
/// `producers` are each producer's output schema and unchanged columns.
pub fn unchanged_source_columns<'a>(
    node: &'a crate::plan::physical_asap_dag::PhysicalASAPDAGNode,
    producers: &[(&'a Schema, &BTreeSet<&'a str>)],
) -> BTreeSet<&'a str> {
    let output_names = || node.output_schema.fields.iter().map(|f| f.name.as_str());
    let first = || {
        producers
            .first()
            .map(|&(schema, unchanged)| (unchanged, schema))
    };
    // The output columns passing input column `input[i]` on as itself.
    let passed_on = |inputs: &mut dyn Iterator<Item = Option<usize>>| -> BTreeSet<&'a str> {
        let Some((unchanged, schema)) = first() else {
            return BTreeSet::new();
        };
        output_names()
            .zip(inputs)
            .filter(|(name, input)| {
                input
                    .and_then(|input| schema.fields.get(input))
                    .is_some_and(|field| field.name == *name && unchanged.contains(*name))
            })
            .map(|(name, _)| name)
            .collect()
    };
    let kept = || -> BTreeSet<&'a str> {
        first().map_or_else(BTreeSet::new, |(unchanged, _)| {
            output_names()
                .filter(|name| unchanged.contains(name))
                .collect()
        })
    };
    match &node.payload {
        Payload::NonASAP(operator) => match operator {
            NonASAPOp::Scan { .. } => output_names().collect(),
            NonASAPOp::Filter { .. }
            | NonASAPOp::Sort { .. }
            | NonASAPOp::Limit { .. }
            | NonASAPOp::Dedup { .. }
            | NonASAPOp::TimeRange { .. }
            | NonASAPOp::TimeRangeCover { .. }
            | NonASAPOp::TimeShift { .. }
            | NonASAPOp::Join {
                kind: JoinKind::Semi | JoinKind::Anti,
                ..
            } => kept(),
            NonASAPOp::Project { cols, .. } => {
                passed_on(&mut cols.iter().map(|col| match col.expr {
                    ScalarExpr::Column(input) => Some(input),
                    _ => None,
                }))
            }
            // A `count_values` label named like a key replaces it.
            NonASAPOp::Aggregate {
                reduction: Slot::Value(Reduction::Reduce(keys)),
                measures,
                ..
            } if !keys.is_without()
                && measures.iter().all(|m| {
                    matches!(m, Slot::Value(measure) if !matches!(measure, AggIntent::CountValues { .. }))
                }) =>
            {
                passed_on(&mut keys.keys().iter().map(|&key| Some(key)))
            }
            // A per-series reduction keeps every column but the ones it
            // reduces and the ones it names.
            NonASAPOp::Aggregate {
                reduction: Slot::Value(Reduction::PerEntity),
                measures,
                output_names: measure_names,
                ..
            } => {
                let Some((_, schema)) = first() else {
                    return BTreeSet::new();
                };
                let mut columns = kept();
                for measure in measures.iter().filter_map(Slot::value) {
                    for input in measure.input_cols() {
                        if let Some(field) = schema.fields.get(input) {
                            columns.remove(field.name.as_str());
                        }
                    }
                }
                for name in measure_names {
                    columns.remove(name.as_str());
                }
                columns
            }
            NonASAPOp::SetOp {
                kind: RelationalSetOpKind::Union,
                ..
            }
            | NonASAPOp::Concat { .. } => {
                let mut columns = kept();
                for (_, unchanged) in producers {
                    columns.retain(|name| unchanged.contains(name));
                }
                columns
            }
            _ => BTreeSet::new(),
        },
        Payload::ASAP(
            ASAPOp::SummaryAgg { .. }
            | ASAPOp::SummaryTumblingWindowChain { .. }
            | ASAPOp::SummaryMerge { .. }
            | ASAPOp::SummaryMergeWindows { .. }
            | ASAPOp::SummaryEstimate { .. }
            | ASAPOp::FinalizeExactAccumulator { .. },
        ) => kept(),
        _ => BTreeSet::new(),
    }
}

/// The share of a column's distinct values that `kept` of its `declared`
/// values are, at most 1: 10 of 10,000 hosts are 0.001 of them.
pub fn value_share(kept: u64, declared: u64) -> f64 {
    (kept as f64 / declared.max(1) as f64).min(1.0)
}

/// The distinct values `sources` declare for `label`
/// (`distinct_values_per_label`), summed over them; `None` when there is
/// no source or one does not declare it.
pub fn declared_distinct_values(
    sources: &BTreeSet<&str>,
    data: &DataWorkload,
    label: &str,
) -> Option<u64> {
    if sources.is_empty() {
        return None;
    }
    sources.iter().try_fold(0u64, |total, source| {
        let count = data
            .sources
            .get(*source)?
            .distinct_values_per_label
            .get(label)?;
        Some(total.saturating_add(*count))
    })
}

/// What IN-lists leave of one source column: how many of its distinct
/// values are left and the share of the rows they hold (k/N for k of its
/// N declared values; H_k/H_N for the heaviest k under a declared Zipf
/// skew). Example: `host IN (the top 10 of 10,000)` under Zipf(1) leaves
/// `{ distinct_value_count: 10, row_share: 0.299 }`; 10 arbitrary hosts
/// leave `{ distinct_value_count: 10, row_share: 0.001 }`.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct KeptValues {
    pub distinct_value_count: u64,
    pub row_share: f64,
}

/// The share of `sources`' declared series that columns restricted to
/// `kept_values_per_column` keep. Each series has one value per label: a
/// label kept to k of its N declared values keeps k/N of the series. When
/// every source samples each series at its `sample_interval`, each series
/// emits the same rows, so the kept values' row share is their series
/// share (the heaviest 10 of 10,000 hosts under Zipf(1) keep 0.299 of the
/// series, not 0.001). A column without declared values keeps all.
pub fn kept_series_share(
    kept_values_per_column: &BTreeMap<&str, KeptValues>,
    sources: &BTreeSet<&str>,
    data: &DataWorkload,
) -> f64 {
    let periodic = samples_each_series_periodically(sources, data);
    kept_values_per_column
        .iter()
        .filter_map(|(label, kept)| {
            let declared = declared_distinct_values(sources, data, label)?;
            Some(match periodic {
                true => kept.row_share,
                false => value_share(kept.distinct_value_count, declared),
            })
        })
        .product()
}

/// Whether every one of `sources` samples each series at its
/// `sample_interval`: each series then emits the same rows, so a value's
/// share of the rows is its share of the series.
pub fn samples_each_series_periodically(sources: &BTreeSet<&str>, data: &DataWorkload) -> bool {
    !sources.is_empty()
        && sources.iter().all(|source| {
            data.sources
                .get(*source)
                .is_some_and(|facts| facts.sample_interval.is_some())
        })
}

/// `count` kept at `share` (in [0, 1]), rounded: none of none, else at
/// least one and at most `count`. Example: 100,000 series at 0.001 keep
/// 100; 10 rows at 0.001 keep 1.
pub fn scaled_at_least_one(count: u64, share: f64) -> u64 {
    if count == 0 {
        0
    } else {
        ((count as f64 * share).round() as u64).clamp(1, count)
    }
}

/// The groups (or partitions) a `by (keys)` over rows of schema `input`
/// from `sources` is priced at, from declared or derivable facts only: the
/// smallest of
/// - when the keys read one source and are all in
///   `unchanged_input_columns` (one source row's labels, unchanged), the
///   smallest product of the counts it declares in
///   `distinct_values_per_label` and `distinct_values_per_label_set` that
///   covers the keys
///   (`SourceFacts::declared_distinct_combinations`);
///   otherwise (several sources, a join pairing labels of different rows,
///   or a relabeled key) the product of each key's
///   `distinct_values_per_label` count summed over the sources (a union
///   holds at most the sum, while a join matching on the key is
///   over-counted), when every key has one;
/// - the series (PromQL) or groups of rows (SQL) the sources declare in
///   `series_count`, when they all do (their product over several
///   sources): each is in one group;
/// - `rows_read`, the rows the grouping reads per evaluation: each row is
///   in at most one group.
///
/// `kept_values_per_column` holds what IN-lists below the grouping leave
/// of each column they restrict. Keys that are all restricted columns
/// count their kept values (`GROUP BY host` under `host IN (10 of
/// 10,000)` is 10 groups). Keys with a label beyond them over periodic
/// sources count the series those values keep ([`kept_series_share`]: the
/// heaviest 10 hosts under Zipf(1) keep 0.299 of `(host, user)`'s
/// combinations, not 10/10,000 of them); over other sources their values'
/// share. The declared series keep [`kept_series_share`].
pub fn group_count_bound(
    keys: &GroupKeys,
    input: Option<&Schema>,
    sources: &BTreeSet<&str>,
    unchanged_input_columns: &BTreeSet<&str>,
    data: &DataWorkload,
    rows_read: u64,
    kept_values_per_column: &BTreeMap<&str, KeptValues>,
) -> u64 {
    let labels = || -> Option<Vec<&str>> {
        keys.keys()
            .iter()
            .map(|key| Some(input?.fields.get(*key)?.name.as_str()))
            .collect()
    };
    let label_count = |label: &str| declared_distinct_values(sources, data, label);
    // A restricted column's share of its declared values, 1 when
    // unrestricted or undeclared.
    let kept_share = |label: &str| -> f64 {
        kept_values_per_column
            .get(label)
            .zip(label_count(label))
            .map_or(1.0, |(kept, declared)| {
                value_share(kept.distinct_value_count, declared)
            })
    };
    // The keys' share of their declared combinations: with a key beyond
    // the restricted columns, over periodic sources, the series kept (each
    // combination one series' labels); else their values' share.
    let keys_share = |labels: &[&str]| -> f64 {
        let beyond_restricted = labels
            .iter()
            .any(|label| !kept_values_per_column.contains_key(label));
        match beyond_restricted && samples_each_series_periodically(sources, data) {
            true => kept_series_share(kept_values_per_column, sources, data),
            false => labels.iter().map(|label| kept_share(label)).product(),
        }
    };
    let declared = || -> Option<u64> {
        if keys.is_without() || sources.is_empty() {
            return None;
        }
        let labels = labels()?;
        let keys_share = keys_share(&labels);
        // Keys that are one source row's unchanged labels: the source's
        // declared label sets bound their combinations.
        if let (1, Some(source)) = (sources.len(), sources.first()) {
            if labels
                .iter()
                .all(|label| unchanged_input_columns.contains(label))
            {
                return data
                    .sources
                    .get(*source)?
                    .declared_distinct_combinations(&labels)
                    .map(|combinations| scaled_at_least_one(combinations, keys_share));
            }
        }
        labels
            .into_iter()
            .try_fold(1u64, |product, label| {
                Some(product.saturating_mul(label_count(label)?))
            })
            .map(|product| scaled_at_least_one(product, keys_share))
    };
    // Over several sources a group combines one series (or group of rows)
    // of each at most, as a join does; a union's groups are fewer.
    let declared_series = if sources.is_empty() {
        None
    } else {
        sources
            .iter()
            .try_fold(1u64, |product, source| {
                Some(product.saturating_mul(data.sources.get(*source)?.series_count?))
            })
            .map(|series| {
                scaled_at_least_one(
                    series,
                    kept_series_share(kept_values_per_column, sources, data),
                )
            })
    };
    [declared(), declared_series, Some(rows_read)]
        .into_iter()
        .flatten()
        .min()
        .unwrap_or(rows_read)
        .max(1)
}

/// The series (or groups of rows) the sources in `sources` declare
/// together, when every one declares `series_count`; `None` otherwise and
/// for a node that reads no source.
pub fn declared_series(sources: &BTreeSet<&str>, data: &DataWorkload) -> Option<u64> {
    if sources.is_empty() {
        return None;
    }
    sources.iter().try_fold(0u64, |total, source| {
        Some(total.saturating_add(data.sources.get(*source)?.series_count?))
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::workload::{DataArrival, DurationMs, SourceFacts};

    /// A histogram or summary family's `_sum` adds up its observations,
    /// which may be negative (a temperature change of -2.0), so it has no
    /// default sign: `Unknown` unless the family declares one. Its `_count`
    /// counts observations and stays `NonNegative`.
    #[test]
    fn a_family_sum_has_no_default_sign() {
        for metric_type in [
            PrometheusMetricType::Histogram,
            PrometheusMetricType::Summary,
        ] {
            let family = |column_signs: &[(&str, ValueSign)]| DataWorkload {
                sources: BTreeMap::from([(
                    "temperature_delta".to_string(),
                    SourceFacts {
                        metric_type: Some(metric_type),
                        column_signs: column_signs
                            .iter()
                            .map(|&(column, sign)| (column.to_string(), sign))
                            .collect(),
                        ..SourceFacts::default()
                    },
                )]),
                ..DataWorkload::default()
            };
            let undeclared = family(&[]);
            assert_eq!(
                declared_sign(&undeclared, "temperature_delta_sum", "value"),
                ValueSign::Unknown,
                "{metric_type:?}"
            );
            assert_eq!(
                declared_sign(&undeclared, "temperature_delta_count", "value"),
                ValueSign::NonNegative,
                "{metric_type:?}"
            );
            let non_negative = family(&[("value", ValueSign::NonNegative)]);
            assert_eq!(
                declared_sign(&non_negative, "temperature_delta_sum", "value"),
                ValueSign::NonNegative,
                "{metric_type:?}"
            );
        }
    }

    /// The magnitudes over several sources span all of theirs, and are
    /// unknown when any of them declares none for the column.
    #[test]
    fn declared_value_magnitude_ranges_are_the_union_over_the_sources() {
        let facts = |min_abs, max_abs| SourceFacts {
            column_magnitudes: BTreeMap::from([(
                "value".to_string(),
                ValueMagnitudeRange { min_abs, max_abs },
            )]),
            ..SourceFacts::default()
        };
        let data = DataWorkload {
            sources: BTreeMap::from([
                ("a".to_string(), facts(0.001, 10.0)),
                ("b".to_string(), facts(0.01, 100.0)),
                ("c".to_string(), SourceFacts::default()),
            ]),
            ..DataWorkload::default()
        };
        let magnitude = |sources: &[&str], column| {
            declared_value_magnitude_range(&data, sources.iter().copied(), column)
        };
        assert_eq!(
            magnitude(&["a", "b"], "value"),
            Some(ValueMagnitudeRange {
                min_abs: 0.001,
                max_abs: 100.0
            })
        );
        assert_eq!(magnitude(&["a", "c"], "value"), None);
        assert_eq!(magnitude(&["a"], "latency"), None);
        assert_eq!(magnitude(&[], "value"), None);
    }

    /// A histogram family's declared range bounds its observations, not
    /// the counts in `foo_count` or the sums in `foo_sum`: each series'
    /// range is read from its own entry. Here `foo` declares observations
    /// in [0.001, 10] and `foo_count` its counts in [1, 1e6].
    #[test]
    fn a_series_magnitudes_come_from_its_own_entry_not_its_family() {
        let magnitudes = |min_abs, max_abs| {
            BTreeMap::from([(
                "value".to_string(),
                ValueMagnitudeRange { min_abs, max_abs },
            )])
        };
        let data = DataWorkload {
            sources: BTreeMap::from([
                (
                    "foo".to_string(),
                    SourceFacts {
                        metric_type: Some(PrometheusMetricType::Histogram),
                        column_magnitudes: magnitudes(0.001, 10.0),
                        ..SourceFacts::default()
                    },
                ),
                (
                    "foo_count".to_string(),
                    SourceFacts {
                        column_magnitudes: magnitudes(1.0, 1e6),
                        ..SourceFacts::default()
                    },
                ),
            ]),
            ..DataWorkload::default()
        };
        let magnitude = |source| declared_value_magnitude_range(&data, [source], "value");
        assert_eq!(
            magnitude("foo_count"),
            Some(ValueMagnitudeRange {
                min_abs: 1.0,
                max_abs: 1e6
            })
        );
        assert_eq!(magnitude("foo_sum"), None);
        assert_eq!(magnitude("foo_bucket"), None);
    }

    /// A source's rows per ms: its series over its sample interval when it
    /// declares both, else its series share of the workload's rate.
    #[test]
    fn each_source_arrives_at_its_own_rate() {
        let data = DataWorkload {
            arrival: DataArrival::Ingesting {
                rows_per_second: 4_000.0,
                max_out_of_order_ms: None,
            },
            sources: [("a", Some(100)), ("b", Some(300)), ("c", None)]
                .into_iter()
                .map(|(metric, interval)| {
                    let facts = SourceFacts {
                        series_count: Some(if metric == "a" { 1_000 } else { 3_000 }),
                        sample_interval: interval.map(DurationMs),
                        ..SourceFacts::default()
                    };
                    (metric.to_string(), facts)
                })
                .collect(),
        };
        // 1 000 series every 100 ms; 3 000 series every 300 ms.
        assert_eq!(source_rows_per_ms(&["a"].into(), &data), Some(10.0));
        assert_eq!(source_rows_per_ms(&["a", "b"].into(), &data), Some(20.0));
        // No interval: 3 000 of the 7 000 declared series, of 4 rows per ms.
        assert_eq!(
            source_rows_per_ms(&["c"].into(), &data),
            Some(4.0 * 3_000.0 / 7_000.0)
        );
        // A node reading no source sees the whole rate.
        assert_eq!(source_rows_per_ms(&BTreeSet::new(), &data), Some(4.0));
    }

    // IN-list selectivity: a key restricted by IN-lists below the grouping
    // counts its kept values, and the declared series scale by the restricted
    // columns' shares.

    /// `auth`: 10,000 hosts, 100,000 users, 100,000 series (`series` `None`
    /// leaves it undeclared), and the label set `(host, user)` at
    /// `host_user` when given.
    fn auth(series: Option<u64>, host_user: Option<u64>) -> DataWorkload {
        let mut facts = SourceFacts {
            series_count: series,
            distinct_values_per_label: BTreeMap::from([
                ("host".to_string(), 10_000),
                ("user".to_string(), 100_000),
            ]),
            ..SourceFacts::default()
        };
        if let Some(distinct_values) = host_user {
            facts.distinct_values_per_label_set = serde_json::from_value(serde_json::json!([
                {"labels": ["host", "user"], "distinct_values": distinct_values}
            ]))
            .unwrap();
        }
        DataWorkload {
            sources: BTreeMap::from([("auth".to_string(), facts)]),
            ..DataWorkload::default()
        }
    }

    /// The bound for `GROUP BY keys` over `auth`'s unchanged
    /// `(host, user, value)` columns, `rows_read` rows of it, with `kept`
    /// `(column, values, share of the rows)`.
    fn bound_keeping(
        keys: &[usize],
        data: &DataWorkload,
        rows_read: u64,
        kept: &[(&str, u64, f64)],
    ) -> u64 {
        use crate::ir::schema::{DataType, Field};
        let schema = Schema::new(vec![
            Field::plain("host", DataType::Utf8, false),
            Field::plain("user", DataType::Utf8, false),
            Field::plain("value", DataType::Float64, false),
        ]);
        group_count_bound(
            &GroupKeys::by(keys.to_vec()),
            Some(&schema),
            &BTreeSet::from(["auth"]),
            &BTreeSet::from(["host", "user", "value"]),
            data,
            rows_read,
            &kept
                .iter()
                .map(|&(column, distinct_value_count, row_share)| {
                    let kept = KeptValues {
                        distinct_value_count,
                        row_share,
                    };
                    (column, kept)
                })
                .collect(),
        )
    }

    /// [`bound_keeping`] with each restricted column holding its uniform
    /// share of `auth`'s 10,000 hosts' rows.
    fn bound(keys: &[usize], data: &DataWorkload, rows_read: u64, kept: &[(&str, u64)]) -> u64 {
        let uniform: Vec<_> = kept
            .iter()
            .map(|&(column, values)| (column, values, values as f64 / 10_000.0))
            .collect();
        bound_keeping(keys, data, rows_read, &uniform)
    }

    /// Under `host IN (10 of 10,000)` over 1,000,000 rows read:
    /// - `GROUP BY host`: 10 groups, not the 10,000 declared hosts;
    /// - `GROUP BY host, user` with the set `(host, user)` declared at
    ///   100,000: the set's combinations times the host share,
    ///   100,000 x 10/10,000 = 100;
    /// - `GROUP BY user` over 100,000 series: each series has one host, so
    ///   100 series are left, which bound the users (100,000 declared).
    #[test]
    fn kept_values_bound_the_groups() {
        for (case, keys, data, expected) in [
            ("host", &[0][..], auth(None, None), 10),
            (
                "host, user by label set",
                &[0, 1],
                auth(None, Some(100_000)),
                100,
            ),
            ("user by series", &[1], auth(Some(100_000), None), 100),
        ] {
            assert_eq!(
                bound(keys, &data, 1_000_000, &[("host", 10)]),
                expected,
                "{case}"
            );
        }
    }

    /// `GROUP BY host, user` with the set `(host, user)` declared at
    /// 100,000 over 100,000 series sampled every 10 s, under the heaviest
    /// 10 hosts holding 0.299 of the rows: each combination is one series'
    /// labels, so the kept series bound it, 29,925, not 10/10,000 of the
    /// set (100). Without a sample interval it counts the hosts' share.
    #[test]
    fn heaviest_values_of_periodic_series_bound_a_label_set_by_their_series() {
        let bound_of = |sampled: bool| {
            let mut data = auth(Some(100_000), Some(100_000));
            if sampled {
                for facts in data.sources.values_mut() {
                    facts.sample_interval = Some(DurationMs(10_000));
                }
            }
            bound_keeping(&[0, 1], &data, 10_000_000, &[("host", 10, 0.299_25)])
        };
        assert_eq!(bound_of(true), 29_925);
        assert_eq!(bound_of(false), 100);
    }

    /// With no kept values the bound is unchanged: the smallest
    /// of the declared values (or label set), the declared series and the
    /// rows read.
    #[test]
    fn no_kept_values_keeps_the_declared_bound() {
        assert_eq!(bound(&[0], &auth(None, None), 1_000_000, &[]), 10_000);
        assert_eq!(bound(&[0], &auth(None, None), 6_000, &[]), 6_000);
        assert_eq!(
            bound(&[1], &auth(Some(50_000), None), 1_000_000, &[]),
            50_000
        );
        assert_eq!(
            bound(&[0, 1], &auth(None, Some(200_000)), 1_000_000, &[]),
            200_000
        );
        assert_eq!(
            bound(&[0, 1], &auth(None, None), 10_000_000_000, &[]),
            1_000_000_000
        );
    }
}
