//! Each physical operator's mergeability: under data parallelism, how the
//! outputs of the operator's copies join into its output.
//!
//! Data parallelism partitions the data and duplicates the compute: every
//! copy runs the same operator on one partition of its input rows, and a
//! merge point joins the copies' outputs. [`mergeability`] answers, for one
//! operator and one [`PartitionKey`], whether the copies' outputs simply
//! concatenate, merge at a final step, or do not merge at all (the merge
//! point then sits below the operator, which runs as one copy).
//!
//! The classes follow the aggregate taxonomy of Gray et al., "Data Cube: A
//! Relational Aggregation Operator Generalizing Group-By, Cross-Tab, and
//! Sub-Totals" (1997): a **distributive** function's partials combine with
//! the same or a similar function (`SUM`; `COUNT` by summing counts; `MIN`,
//! `MAX`); an **algebraic** one is computed from a fixed-size tuple of
//! distributive partials (`AVG` from (sum, count), `STDDEV` from (count,
//! sum, sum of squares), the top `k` from `k` values); a **holistic** one has
//! no constant-size partial (an exact quantile or distinct count) and does
//! not merge exactly, but a mergeable summary (KLL, DDSketch, HLL,
//! Count-Min) of it merges with a bounded error. As in the parallel query
//! chapter of "How Query Engines Work" (howqueryengineswork.com, ch. 14), a
//! mergeable operator splits into a PARTIAL step, which every copy runs, and
//! a FINAL step at the merge point ([`FinalStep`]); row-at-a-time operators
//! and per-series functions under a by-series partition are embarrassingly
//! parallel: their outputs concatenate, like `UNION ALL`. Time series add one
//! case: a counter state needs a series' samples consecutive in time. Its
//! merge joins time ranges of one series in time order, so a per-series
//! counter state merges across a by-time partition, but not across series
//! ([`PartitionKey::ByTime`] says which splits are not by-time partitions).
//! A grouped counter build (one state over several series' rows) is not
//! classified mergeable by time: whether its single copy answers at all
//! depends on the order its series' rows arrive in. Grouped counter states
//! already built do merge by time, like per-series ones: the row-order
//! problem is in the build only.
//!
//! The answer assumes each input row lies whole in one copy (the operators
//! below concatenate). Above a merge point the rows are no longer
//! partitioned, and the answer does not apply.
//!
//! Summary states answer from the capability table
//! ([`SummaryTypeCapability::of`]'s `merge_inputs`,
//! [`SummaryTypeCapability::merges_groups`] and
//! [`SummaryTypeCapability::needs_inputs_consecutive_in_time`]); a plain
//! `Aggregate` from its measures.

// Every operator and every measure is listed: a wildcard arm would give a
// new one a default answer instead of failing the build.
#![warn(
    clippy::wildcard_enum_match_arm,
    clippy::match_wildcard_for_single_variants
)]

use super::agg_intent::AggIntent;
use super::arguments::{Reduction, RelationalSetOpKind, SampleKind};
use super::asap::ASAPOp;
use super::node::Operator;
use super::non_asap::{NonASAPOp, TimeRangeKind};
use crate::ir::schema::{FieldDataType, Schema};
use crate::ir::Slot;
use crate::summary_type::{ExactKind, MergeInputRule, SummaryTypeCapability};

/// How data parallelism splits an operator's input rows across copies.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum PartitionKey {
    /// Each copy holds every row of some series, and no row of another
    /// copy's series.
    BySeries,
    /// Each copy holds the rows of one contiguous, half-open time range
    /// `[start, end)`, of every series; the copies' ranges do not overlap,
    /// and a range boundary may fall inside the operator's window. Rows at
    /// one timestamp therefore lie in one copy: a cut between two samples
    /// of a series at one time is not a by-time split, and neither is a
    /// split whose copies interleave in time (samples dealt by arrival, or
    /// late samples merged into their window). A per-series counter state
    /// merges under this key and does not under those. So late samples are
    /// guarded by the kind of state a view holds
    /// ([`needs_consecutive_samples`](crate::ir::schema::needs_consecutive_samples)),
    /// not by this classification: such a view's windows are computed again
    /// from raw samples when late samples come. A split into whole windows
    /// (a range query's steps, each copy reading its own windows)
    /// concatenates every operator that computes each evaluation time
    /// alone, whatever this key's answer.
    ByTime,
}

/// How the outputs of an operator's copies join into its output.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Mergeability {
    /// The copies' outputs are disjoint and each row is whole: the output is
    /// their union, like `UNION ALL`. Data parallelism continues above.
    Concatenate,
    /// Every copy runs the operator's PARTIAL step; the merge point, at the
    /// operator's output, runs `final_step` over the copies' partials.
    /// `class` says what the partials are.
    Merge {
        class: MergeClass,
        final_step: FinalStep,
    },
    /// No final step over the copies' outputs gives the operator's output:
    /// the merge point sits below the operator, which runs as one copy.
    NotMergeable { reason: NotMergeableReason },
}

/// The semantics of the merged function, by Gray et al.'s classes,
/// whichever operator runs the final step: an exact sum state merged by a
/// `SummaryMerge` is as distributive as a re-aggregated `sum`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum MergeClass {
    /// The partials combine with the same or a similar function: sums add,
    /// counts add, minima and maxima compare, the latest (or earliest)
    /// sample wins, sorted runs merge.
    Distributive,
    /// Each partial is a fixed-size tuple of distributive values: a mean
    /// from (sum, count), a variance from (count, sum, sum of squares), the
    /// top `k` from `k` values.
    Algebraic,
    /// Each partial is a sketch (KLL, DDSketch, HLL, Count-Min, …) of a
    /// statistic that is holistic when exact; its merge keeps the sketch's
    /// error bound (the capability table's `merge_inputs`).
    MergeableSummary,
}

/// The FINAL step a merge point runs over the copies' partials.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FinalStep {
    /// Aggregate the copies' partial rows again by the same group keys,
    /// measure `i` with `per_measure[i]`, then apply the operator's
    /// `HAVING`: `sum by (job)` re-sums the copies' sums.
    Aggregate { per_measure: Vec<FinalAggregate> },
    /// `SummaryMerge` of the copies' states of each group.
    SummaryMerge,
    /// Merge the copies' sorted outputs by the same sort keys.
    MergeSorted,
    /// Deduplicate the union of the copies' outputs again.
    Dedup,
    /// Merge the copies' first `n + offset` rows of each `partition_by`
    /// group in input order, then apply the same limit per group: each
    /// copy's first rows hold the whole input's. The order is the one the
    /// `Sort` merge point below defines (`MergeSorted`); with no `Sort`
    /// below, any `n` rows are a valid answer.
    Limit,
    /// Keep up to `k` of the copies' kept series per group (`limitk`).
    LimitK,
    /// Keep the latest row per (series, evaluation time) of the copies'
    /// (an instant selector by time). Each copy's partial carries its latest
    /// sample or stale marker in the lookback, as `LastOrStaleMarker` does;
    /// when the latest of them is a stale marker, the series is absent at
    /// that evaluation time. Example: a sample at 100 s in one copy and a
    /// stale marker at 200 s in another give no sample at 250 s.
    LatestSample,
}

/// The FINAL function of one `Aggregate` measure over the copies'
/// partials.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FinalAggregate {
    /// Sums add; counts add.
    Sum,
    /// The minimum (maximum) of the copies' minima (maxima), with NaN
    /// handled as the single-copy function does (PromQL: a NaN loses
    /// unless every value is NaN), applied to the partials.
    Min,
    /// Also a presence (`group`, `present_over_time`): the max of 1s.
    Max,
    /// The top `k` of the copies' top `k`s, with the measure's own `k`
    /// (`topk`; a `bottomk` lowers to the same with its order).
    TopK,
    /// Sum of sums over sum of counts.
    Mean,
    /// Each partial is (count, mean, M2: the sum of squared deviations from
    /// the mean), combined pairwise by Chan et al.'s update; not from a raw
    /// sum of squares, which cancels catastrophically. `StdDev` takes the
    /// root.
    Variance,
    StdDev,
    /// From (count, the two means, the co-moment and both M2s), combined
    /// pairwise as `Variance` is.
    Correlation,
    /// From (count, Σt, Σv, Σtv, Σt²) with each `t` taken relative to one
    /// reference time shared by every copy (the evaluation time, as
    /// Prometheus does), so that the sums do not cancel: `deriv`,
    /// `predict_linear`.
    LinearRegression,
    /// Per-bucket counts summed by `le`, then interpolated.
    HistogramQuantile,
    /// The counts of each distinct value summed (`count_values`).
    SumPerValue,
    /// The copies' (timestamp, value) pair that wins: the latest, the
    /// earliest, the minimum's or the maximum's (`last_over_time`,
    /// `ts_of_max_over_time`, …). Each partial is its copy's winner under
    /// the single-copy function's own rule, and the final step applies the
    /// same rule to the partials, so equal values break by timestamp and
    /// NaN is handled exactly as a single copy would.
    WinningSample,
    /// From (first timestamp, first value, last timestamp, last value,
    /// count): the last value minus the first, extrapolated to the window's
    /// edges as Prometheus does from those five (`delta`).
    Delta,
}

/// Why an operator's copies do not merge.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NotMergeableReason {
    /// No constant-size partial gives the exact answer: an exact quantile,
    /// distinct count or frequency moment. A mergeable summary of the same
    /// statistic does merge.
    Holistic,
    /// Two time ranges' results do not combine, because the result needs a
    /// series' samples consecutive in time and keeps too few of them: a
    /// per-series `rate`, `increase`, `changes` or `resets`, or an
    /// instant-rate state (its last two samples, with no merge), or a
    /// grouped counter build (one state over several series' rows, whose
    /// answer depends on the order the series' rows arrive in). Counter
    /// states already built, per series or grouped, are not: their merge
    /// joins consecutive time ranges.
    OrderSensitive,
    /// The state merges only time ranges of one series (the capability
    /// table's `DisjointInTime`), and the copies hold different series.
    OneSeriesOnly,
    /// Matches or orders rows that may lie in different copies: a join, a
    /// vector match, an intersection, a window function, a per-binding
    /// readout, an `info()` lookup.
    CrossPartitionMatch,
    /// Its rows are not partitioned data (bound free-variable rows,
    /// `VALUES`, `vector(s)`): every copy would emit all of them.
    NotPartitioned,
    /// Needs the whole input at once: `absent` (no row anywhere) or a
    /// population maintained across windows and series.
    WholeInput,
    /// Reads another operator's whole output from a scalar expression
    /// (`scalar(v)`, a scalar subquery, `IN (subquery)`, `EXISTS`): a copy
    /// sees only its partition of it. Example: `x > scalar(y)` drops every
    /// `x` in a copy that holds no `y` (its `scalar(y)` is NaN).
    ReadsWholeSubplan,
    /// Moves rows in time (`offset`, `@`, as a `TimeShift` or an offset
    /// `TimeRangeCover`): a row lands in another copy's time range. Example: `x offset 1h` at 10:30 reads the 09:30 sample,
    /// which a copy owning 10:00–11:00 does not hold.
    MovesRowsInTime,
    /// No merge is defined: an extension, a free-variable aggregate
    /// function, a reserved operator, a summary type without a merge.
    NoMergeDefined,
}

/// How the outputs of `operator`'s copies join into its output when its
/// input rows are partitioned by `key`. `output_schema` is the operator's
/// output schema: a `SummaryMerge` or `SummaryMergeWindows` reads the type of
/// the states it merges from it.
///
/// Example: `sum by (job) (x)` by series is distributive: the copies' sums
/// are summed at the merge point; `rate(x[5m])` (a per-series `Aggregate`)
/// by series concatenates, and by time is order-sensitive (two rates of
/// halves of a window do not give the window's rate).
pub fn mergeability<C>(
    operator: &Operator<C>,
    output_schema: &Schema,
    key: PartitionKey,
) -> Mergeability {
    use MergeClass::{Algebraic, Distributive};
    use Mergeability::Concatenate;
    use NotMergeableReason as Why;
    use PartitionKey::{BySeries, ByTime};
    let merge = |class, final_step| Mergeability::Merge { class, final_step };
    let not = |reason| Mergeability::NotMergeable { reason };
    if reads_operator_from_scalar_expression(operator) {
        return not(Why::ReadsWholeSubplan);
    }
    match operator {
        Operator::NonASAP(op) => match op {
            // Reads each row once: the copies' rows are the partition.
            NonASAPOp::Scan { .. } => Concatenate,
            NonASAPOp::FreeVariableRelation { .. }
            | NonASAPOp::Values { .. }
            | NonASAPOp::PromqlVectorFromScalar(_) => not(Why::NotPartitioned),
            // One row in, at most one row out, or rows selected by their
            // own timestamp.
            NonASAPOp::Filter { .. }
            | NonASAPOp::Project { .. }
            | NonASAPOp::Concat { .. }
            | NonASAPOp::PromqlSubquery { .. } => Concatenate,
            NonASAPOp::TimeShift { .. } => match key {
                BySeries => Concatenate,
                ByTime => not(Why::MovesRowsInTime),
            },
            // A cover selects windows by their own end; with an offset (the
            // frontend folds `[1h] offset 1h` into it), it reads windows
            // before the copy's own time range.
            NonASAPOp::TimeRangeCover { offset_ms, .. } => match key {
                ByTime if *offset_ms > 0 => not(Why::MovesRowsInTime),
                BySeries | ByTime => Concatenate,
            },
            // Prometheus refuses two output series with one label set; by
            // series, two copies may each emit it, and no copy sees both.
            // By time, the label sets of one evaluation time lie in one copy.
            NonASAPOp::PromqlRelabel { .. } => match key {
                BySeries => not(Why::CrossPartitionMatch),
                ByTime => Concatenate,
            },
            NonASAPOp::TimeRange { kind, .. } => match (kind, key) {
                (TimeRangeKind::Range, BySeries | ByTime) | (TimeRangeKind::Instant, BySeries) => {
                    Concatenate
                }
                // Each copy's latest sample; the latest of them wins.
                (TimeRangeKind::Instant, ByTime) => merge(Distributive, FinalStep::LatestSample),
            },
            NonASAPOp::Aggregate {
                reduction,
                measures,
                ..
            } => aggregate_mergeability(reduction, measures, key),
            NonASAPOp::Join { .. } => not(Why::CrossPartitionMatch),
            // A PromQL binary operator matches rows of one evaluation time;
            // in `x - x @ end()` or `x - x offset 1h` the time moves below it,
            // in a `TimeShift` or an offset `TimeRangeCover`, neither of which
            // merges by time.
            NonASAPOp::BinaryOp { .. } => match key {
                BySeries => not(Why::CrossPartitionMatch),
                ByTime => Concatenate,
            },
            NonASAPOp::SetOp { kind, all, .. } => match (kind, all) {
                (RelationalSetOpKind::Union, true) => Concatenate,
                (RelationalSetOpKind::Union, false) => merge(Distributive, FinalStep::Dedup),
                (RelationalSetOpKind::Intersect | RelationalSetOpKind::Except, _) => {
                    not(Why::CrossPartitionMatch)
                }
            },
            NonASAPOp::Dedup { .. } => merge(Distributive, FinalStep::Dedup),
            NonASAPOp::Sort { .. } => merge(Distributive, FinalStep::MergeSorted),
            // A copy's first `n + offset` rows: the top `n` of a fixed size.
            NonASAPOp::Limit { .. } => merge(Algebraic, FinalStep::Limit),
            NonASAPOp::SQLWindowFunc { .. } | NonASAPOp::PromqlInfoEnrich { .. } => {
                not(Why::CrossPartitionMatch)
            }
            NonASAPOp::PromqlSeriesSample { kind, .. } => match kind {
                // Keeps a series by its own hash.
                SampleKind::LimitRatio(_) => Concatenate,
                // Which `k` survive is unspecified: any `k` of the copies'.
                SampleKind::LimitK(_) => merge(Algebraic, FinalStep::LimitK),
            },
        },
        Operator::ASAP(op) => match op {
            ASAPOp::SummaryAgg {
                summary_type,
                reduction,
                ..
            }
            | ASAPOp::SummaryTumblingWindowChain {
                summary_type,
                reduction,
                ..
            } => match (reduction, key) {
                (Reduction::PerEntity, BySeries) => Concatenate,
                (Reduction::Reduce(_), BySeries) => states_across_series(summary_type),
                (Reduction::PerEntity, ByTime) => states_across_time(summary_type),
                // One state over several series' rows: the build needs the
                // group's rows in strictly increasing time, so whether the
                // single copy answers at all depends on the order the series'
                // rows arrive in. Group of A@10 = 100, A@60 = 150, B@20 = 5,
                // cut at 50: with A's rows before B's the single copy refuses
                // B@20 while both copies build and merge; with time-major
                // rows the two agree. No merge has been shown to agree with
                // the single copy for every order, so it is kept refused.
                // Merging grouped states already built (`SummaryMergeWindows`,
                // `SummaryMerge`) is not refused: the row order matters only
                // here, in the build.
                (Reduction::Reduce(_), ByTime)
                    if SummaryTypeCapability::needs_inputs_consecutive_in_time(summary_type) =>
                {
                    not(Why::OrderSensitive)
                }
                (Reduction::Reduce(_), ByTime) => states_across_time(summary_type),
            },
            // A wider window from the narrower windows of the same key.
            ASAPOp::SummaryMergeWindows { .. } => match (key, output_schema.summary_state_type()) {
                (BySeries, _) => Concatenate,
                (ByTime, Some(state)) => states_across_time(state),
                (ByTime, None) => not(Why::NoMergeDefined),
            },
            ASAPOp::SummaryMerge { children, group_by } => {
                let Some(state) = output_schema.summary_state_type() else {
                    return not(Why::NoMergeDefined);
                };
                match (group_by, key) {
                    // A rollup: the copies hold partial states of each
                    // coarser group.
                    (Some(_), BySeries | ByTime) => {
                        if SummaryTypeCapability::merges_groups(state) {
                            merge(state_class(state), FinalStep::SummaryMerge)
                        } else if SummaryTypeCapability::of(state).merge_inputs
                            == Some(MergeInputRule::DisjointInTime)
                        {
                            not(Why::OneSeriesOnly)
                        } else {
                            // No merge, or a Hydra: one state for every group.
                            not(Why::NoMergeDefined)
                        }
                    }
                    // A group's states of one input lie in one copy; of
                    // several inputs, in several.
                    (None, BySeries) if children.len() == 1 => Concatenate,
                    (None, BySeries) => states_across_series(state),
                    (None, ByTime) => states_across_time(state),
                }
            }
            // One readout per state row.
            ASAPOp::SummaryEstimate { .. } | ASAPOp::FinalizeExactAccumulator { .. } => Concatenate,
            ASAPOp::MaintainPopulation { .. } | ASAPOp::EvaluatePopulation { .. } => {
                not(Why::WholeInput)
            }
            ASAPOp::SummaryJoin { .. } => not(Why::CrossPartitionMatch),
            ASAPOp::SummarySubtract { .. }
            | ASAPOp::SummaryDelete { .. }
            | ASAPOp::Extension { .. } => not(Why::NoMergeDefined),
        },
    }
}

/// Whether `operator` reads another operator's whole output from one of its
/// scalar expressions (`scalar(v)`, a scalar subquery, `IN (subquery)`,
/// `EXISTS`): its predicates, projections, keys, arguments or filter.
fn reads_operator_from_scalar_expression<C>(operator: &Operator<C>) -> bool {
    let reads = |expr: &crate::ir::ScalarExpr<C>| !expr.operator_refs().is_empty();
    match operator {
        Operator::NonASAP(op) => op.scalar_exprs().into_iter().any(reads),
        Operator::ASAP(
            ASAPOp::SummaryAgg { filter, .. } | ASAPOp::SummaryTumblingWindowChain { filter, .. },
        ) => filter.as_ref().is_some_and(|predicate| reads(&predicate.0)),
        Operator::ASAP(
            ASAPOp::SummaryEstimate { .. }
            | ASAPOp::FinalizeExactAccumulator { .. }
            | ASAPOp::MaintainPopulation { .. }
            | ASAPOp::EvaluatePopulation { .. }
            | ASAPOp::SummaryMerge { .. }
            | ASAPOp::SummaryMergeWindows { .. }
            | ASAPOp::SummarySubtract { .. }
            | ASAPOp::SummaryDelete { .. }
            | ASAPOp::SummaryJoin { .. }
            | ASAPOp::Extension { .. },
        ) => false,
    }
}

/// The class of a merge of `summary_type`'s states: an exact accumulator's
/// by its function, a sketch's (or any other summary's) `MergeableSummary`.
fn state_class(summary_type: &FieldDataType) -> MergeClass {
    match summary_type {
        FieldDataType::ExactAggregate(kind, _) => match kind {
            ExactKind::Sum
            | ExactKind::Count
            | ExactKind::Min
            | ExactKind::Max
            | ExactKind::Last
            | ExactKind::LastOrStaleMarker => MergeClass::Distributive,
            // A mean from (sum, count); a counter or instant rate from its
            // first and last samples (a counter's merged in time order).
            ExactKind::Avg | ExactKind::Counter | ExactKind::IRate => MergeClass::Algebraic,
            // A variance from (count, mean, sum of squared deviations).
            ExactKind::SumOfSquaredDeviations => MergeClass::Algebraic,
        },
        FieldDataType::Plain(_)
        | FieldDataType::Sketch(_)
        | FieldDataType::SummarySample(..)
        | FieldDataType::Wavelet(..)
        | FieldDataType::StatModel(..) => MergeClass::MergeableSummary,
    }
}

/// How one group's states held by copies of different series merge.
fn states_across_series(summary_type: &FieldDataType) -> Mergeability {
    match SummaryTypeCapability::of(summary_type).merge_inputs {
        Some(MergeInputRule::Disjoint | MergeInputRule::MayOverlap) => Mergeability::Merge {
            class: state_class(summary_type),
            final_step: FinalStep::SummaryMerge,
        },
        Some(MergeInputRule::DisjointInTime) => Mergeability::NotMergeable {
            reason: NotMergeableReason::OneSeriesOnly,
        },
        None => Mergeability::NotMergeable {
            reason: NotMergeableReason::NoMergeDefined,
        },
    }
}

/// How one key's states of a by-time partition's copies merge: any merge
/// takes them, since the copies' time ranges are disjoint and consecutive
/// ([`PartitionKey::ByTime`]). That includes a counter's (`DisjointInTime`),
/// which joins them in time order with the reset between neighbours; a
/// grouped counter build is refused before this (see `mergeability`). A
/// state without a merge does not merge; one that needs its inputs
/// consecutive in time (an instant rate) is order-sensitive.
fn states_across_time(summary_type: &FieldDataType) -> Mergeability {
    match SummaryTypeCapability::of(summary_type).merge_inputs {
        Some(_) => Mergeability::Merge {
            class: state_class(summary_type),
            final_step: FinalStep::SummaryMerge,
        },
        None if SummaryTypeCapability::needs_inputs_consecutive_in_time(summary_type) => {
            Mergeability::NotMergeable {
                reason: NotMergeableReason::OrderSensitive,
            }
        }
        None => Mergeability::NotMergeable {
            reason: NotMergeableReason::NoMergeDefined,
        },
    }
}

/// How one measure's results of two copies combine.
enum MeasureMerge {
    /// One value per input sample: nothing to combine.
    PerSample,
    Final(MergeClass, FinalAggregate),
    NotMergeable(NotMergeableReason),
}

/// A plain `Aggregate`'s: a per-series one concatenates by series; by time,
/// and across series, each measure splits into a PARTIAL and a FINAL step,
/// and the operator's class is its measures' highest.
fn aggregate_mergeability(
    reduction: &Slot<Reduction>,
    measures: &[Slot<AggIntent>],
    key: PartitionKey,
) -> Mergeability {
    let per_series = matches!(reduction, Slot::Value(Reduction::PerEntity));
    let merges: Vec<MeasureMerge> = measures.iter().map(measure_merge).collect();
    if per_series && key == PartitionKey::BySeries {
        // Each series' rows lie in one copy, so only a measure that answers
        // for the whole input (`absent_over_time`) or whose merge is unknown
        // stops the concatenation.
        return match merges.iter().find_map(|merge| match merge {
            MeasureMerge::NotMergeable(
                reason @ (NotMergeableReason::WholeInput | NotMergeableReason::NoMergeDefined),
            ) => Some(*reason),
            MeasureMerge::NotMergeable(_) | MeasureMerge::PerSample | MeasureMerge::Final(..) => {
                None
            }
        }) {
            Some(reason) => Mergeability::NotMergeable { reason },
            None => Mergeability::Concatenate,
        };
    }
    if let Some(reason) = merges.iter().find_map(|merge| match merge {
        MeasureMerge::NotMergeable(reason) => Some(*reason),
        MeasureMerge::PerSample | MeasureMerge::Final(..) => None,
    }) {
        return Mergeability::NotMergeable { reason };
    }
    let per_sample = |merge: &MeasureMerge| matches!(merge, MeasureMerge::PerSample);
    if per_series && merges.iter().all(per_sample) {
        return Mergeability::Concatenate;
    }
    let finals: Option<Vec<(MergeClass, FinalAggregate)>> = merges
        .into_iter()
        .map(|merge| match merge {
            MeasureMerge::Final(class, function) => Some((class, function)),
            // A per-sample transform inside a reduction, or beside a window
            // reduction: no final step is defined.
            MeasureMerge::PerSample | MeasureMerge::NotMergeable(_) => None,
        })
        .collect();
    let Some(finals) = finals else {
        return Mergeability::NotMergeable {
            reason: NotMergeableReason::NoMergeDefined,
        };
    };
    Mergeability::Merge {
        class: finals
            .iter()
            .map(|(class, _)| *class)
            .max()
            .unwrap_or(MergeClass::Distributive),
        final_step: FinalStep::Aggregate {
            per_measure: finals.into_iter().map(|(_, function)| function).collect(),
        },
    }
}

/// How `measure`'s results over two disjoint parts of a group combine.
fn measure_merge(measure: &Slot<AggIntent>) -> MeasureMerge {
    use FinalAggregate as F;
    use MeasureMerge::{Final, NotMergeable, PerSample};
    use MergeClass::{Algebraic, Distributive};
    use NotMergeableReason as Why;
    let Slot::Value(intent) = measure else {
        return NotMergeable(Why::NoMergeDefined);
    };
    match intent {
        AggIntent::Count | AggIntent::Sum { .. } => Final(Distributive, F::Sum),
        AggIntent::Min { .. } => Final(Distributive, F::Min),
        AggIntent::Max { .. } | AggIntent::Group | AggIntent::PresentOverTime => {
            Final(Distributive, F::Max)
        }
        AggIntent::CountValues { .. } => Final(Distributive, F::SumPerValue),
        AggIntent::TopK { .. } => Final(Algebraic, F::TopK),
        AggIntent::Avg { .. } => Final(Algebraic, F::Mean),
        AggIntent::Variance { .. } => Final(Algebraic, F::Variance),
        AggIntent::StdDev { .. } => Final(Algebraic, F::StdDev),
        AggIntent::PearsonCorr { .. } => Final(Algebraic, F::Correlation),
        AggIntent::Deriv | AggIntent::PredictLinear { .. } => Final(Algebraic, F::LinearRegression),
        AggIntent::HistogramQuantile { .. } => Final(Algebraic, F::HistogramQuantile),
        AggIntent::Delta => Final(Algebraic, F::Delta),
        AggIntent::LastOverTime
        | AggIntent::FirstOverTime
        | AggIntent::TsOfMinOverTime
        | AggIntent::TsOfMaxOverTime
        | AggIntent::TsOfFirstOverTime
        | AggIntent::TsOfLastOverTime => Final(Distributive, F::WinningSample),
        AggIntent::Quantile { .. }
        | AggIntent::MadOverTime
        | AggIntent::Cardinality { .. }
        | AggIntent::FrequencyL2 { .. }
        | AggIntent::FrequencyEntropy { .. } => NotMergeable(Why::Holistic),
        AggIntent::Rate
        | AggIntent::IRate
        | AggIntent::Increase
        | AggIntent::Changes
        | AggIntent::IDelta
        | AggIntent::Resets
        | AggIntent::DoubleExpSmoothing { .. } => NotMergeable(Why::OrderSensitive),
        AggIntent::Absent { .. } | AggIntent::AbsentOverTime => NotMergeable(Why::WholeInput),
        AggIntent::HistogramCount
        | AggIntent::HistogramSum
        | AggIntent::HistogramAvg
        | AggIntent::HistogramStdDev
        | AggIntent::HistogramStdVar
        | AggIntent::HistogramFraction { .. }
        | AggIntent::Math(_)
        | AggIntent::TimeFn(_) => PerSample,
        AggIntent::Extension { .. } => NotMergeable(Why::NoMergeDefined),
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;
    use crate::ir::operator::arguments::BinaryOpKind;
    use crate::ir::operator::arguments::{GroupKeys, JoinKind, Source, TimeShift, WindowFuncKind};
    use crate::ir::operator::maintained_population::{
        CurrentSeriesInput, MaintainedPopulation, PopulationInput, PopulationStatistic,
    };
    use crate::ir::operator::OperatorKind;
    use crate::ir::scalar::{ArithmeticOpKind, ColumnRef, ScalarValue};
    use crate::ir::schema::{DataType, Field};
    use crate::ir::{BinaryOperator, FreeVariableId, Predicate, ProjectItem, ScalarExpr, SortKey};
    use crate::summary_type::{
        ExactKind, ExactParams, SketchAlgorithm, SketchStatistic, StatisticKind, SummaryUpdate,
    };

    /// One operator of the table: the query it computes, why it merges as
    /// it does, its operator over child node ids, its output schema and the
    /// expected answer per key.
    struct Row {
        example: &'static str,
        why: &'static str,
        operator: Operator<usize>,
        output_schema: Schema,
        by_series: Mergeability,
        by_time: Mergeability,
    }

    #[allow(non_snake_case)]
    fn M(class: MergeClass, final_step: FinalStep) -> Mergeability {
        Mergeability::Merge { class, final_step }
    }

    #[allow(non_snake_case)]
    fn N(reason: NotMergeableReason) -> Mergeability {
        Mergeability::NotMergeable { reason }
    }

    fn rows_schema() -> Schema {
        Schema::new(vec![
            Field::plain("job", DataType::Utf8, false),
            Field::plain("value", DataType::Float64, false),
        ])
    }

    fn state_schema(state: FieldDataType) -> Schema {
        Schema::new(vec![
            Field::plain("job", DataType::Utf8, false),
            Field::new("state", state, false),
        ])
    }

    fn kll() -> FieldDataType {
        FieldDataType::Sketch(SketchAlgorithm::KLL)
    }

    fn exact(kind: ExactKind, params: ExactParams) -> FieldDataType {
        FieldDataType::ExactAggregate(kind, params)
    }

    fn one(value: f64) -> ScalarExpr<usize> {
        ScalarExpr::Literal(ScalarValue::Float64(value))
    }

    /// `column(0) > scalar(node 1)`: a predicate that reads another
    /// operator's whole output.
    fn greater_than_scalar_of_node_1() -> Predicate<usize> {
        Predicate(ScalarExpr::Compare {
            left: Box::new(ScalarExpr::Column(0)),
            op: crate::ir::scalar::CompareOpKind::Gt,
            right: Box::new(ScalarExpr::PromqlScalarFromVector(1)),
            semantics: crate::ir::ExprSemantics::Promql,
        })
    }

    fn truth() -> Predicate<usize> {
        Predicate(ScalarExpr::Literal(ScalarValue::Boolean(true)))
    }

    fn aggregate(reduction: Reduction, measures: Vec<AggIntent>) -> Operator<usize> {
        aggregate_having(reduction, measures, None)
    }

    fn aggregate_having(
        reduction: Reduction,
        measures: Vec<AggIntent>,
        having: Option<Predicate<usize>>,
    ) -> Operator<usize> {
        Operator::NonASAP(NonASAPOp::Aggregate {
            reduction: Slot::Value(reduction),
            output_names: vec![String::new(); measures.len()],
            filters: vec![None; measures.len()],
            measures: measures.into_iter().map(Slot::Value).collect(),
            having,
            child: 0,
        })
    }

    fn summary_agg(summary_type: FieldDataType, reduction: Reduction) -> Operator<usize> {
        Operator::ASAP(ASAPOp::SummaryAgg {
            child: 0,
            summary_type,
            input: SummaryUpdate::column(ColumnRef::Named("value".into())),
            reduction,
            filter: None,
        })
    }

    fn by_job() -> Reduction {
        Reduction::by(vec![0])
    }

    fn summary_merge_by(children: Vec<usize>, group_by: Option<Vec<usize>>) -> Operator<usize> {
        Operator::ASAP(ASAPOp::SummaryMerge { children, group_by })
    }

    fn binary_op() -> Operator<usize> {
        Operator::NonASAP(NonASAPOp::BinaryOp {
            operator: BinaryOperator {
                checked_relative_division: false,
                checked_finite_division: false,
                kind: BinaryOpKind::Arithmetic(ArithmeticOpKind::Div),
                vector_match: None,
            },
            return_bool: false,
            lhs: 0,
            rhs: 1,
        })
    }

    fn population() -> MaintainedPopulation {
        MaintainedPopulation {
            input: PopulationInput::CurrentSeries(CurrentSeriesInput {
                metric: "up".into(),
                matchers: vec![],
                grouping: vec!["job".into()],
                without: false,
                lookback_ms: 300_000,
            }),
            max_k: 10,
            quantiles: false,
        }
    }

    /// Every physical operator, with the answers for both keys.
    fn table() -> Vec<Row> {
        use FinalAggregate as A;
        use FinalStep as F;
        use MergeClass as Class;
        use Mergeability::Concatenate as C;
        use NotMergeableReason as Why;
        let series = Schema::new(vec![Field::plain("value", DataType::Float64, false)]);
        let counter = exact(ExactKind::Counter, ExactParams::Counter);
        vec![
            Row {
                example: "Scan `x`",
                why: "reads each row once: the copies' rows are the partition",
                operator: Operator::NonASAP(NonASAPOp::Scan {
                    source: Source::TimeSeries { metric: "x".into() },
                    predicates: vec![],
                    schema: series.clone(),
                }),
                output_schema: series.clone(),
                by_series: C,
                by_time: C,
            },
            Row {
                example: "free variable `$Y` rows",
                why: "binding rows are not series data",
                operator: Operator::NonASAP(NonASAPOp::FreeVariableRelation {
                    id: FreeVariableId::new("Y"),
                    schema: series.clone(),
                }),
                output_schema: series.clone(),
                by_series: N(Why::NotPartitioned),
                by_time: N(Why::NotPartitioned),
            },
            Row {
                example: "`VALUES (1)`",
                why: "constant rows are not series data",
                operator: Operator::NonASAP(NonASAPOp::Values {
                    rows: vec![vec![one(1.0)]],
                    schema: series.clone(),
                }),
                output_schema: series.clone(),
                by_series: N(Why::NotPartitioned),
                by_time: N(Why::NotPartitioned),
            },
            Row {
                example: "`x > 1`",
                why: "row at a time",
                operator: Operator::NonASAP(NonASAPOp::Filter {
                    pred: truth(),
                    child: 0,
                }),
                output_schema: series.clone(),
                by_series: C,
                by_time: C,
            },
            Row {
                example: "`x * 2`",
                why: "row at a time",
                operator: Operator::NonASAP(NonASAPOp::Project {
                    cols: vec![ProjectItem {
                        alias: None,
                        expr: one(2.0),
                    }],
                    child: 0,
                }),
                output_schema: series.clone(),
                by_series: C,
                by_time: C,
            },
            Row {
                example: "`sum by (job) (x)`",
                why: "PARTIAL sums, FINAL sum of sums",
                operator: aggregate(by_job(), vec![AggIntent::Sum { col: None }]),
                output_schema: rows_schema(),
                by_series: M(
                    Class::Distributive,
                    F::Aggregate {
                        per_measure: vec![A::Sum],
                    },
                ),
                by_time: M(
                    Class::Distributive,
                    F::Aggregate {
                        per_measure: vec![A::Sum],
                    },
                ),
            },
            Row {
                example: "`count by (job) (x)`",
                why: "PARTIAL counts, FINAL sum of counts",
                operator: aggregate(by_job(), vec![AggIntent::Count]),
                output_schema: rows_schema(),
                by_series: M(
                    Class::Distributive,
                    F::Aggregate {
                        per_measure: vec![A::Sum],
                    },
                ),
                by_time: M(
                    Class::Distributive,
                    F::Aggregate {
                        per_measure: vec![A::Sum],
                    },
                ),
            },
            Row {
                example: "`topk by (job) (3, x)`",
                why: "local top 3, FINAL top 3 of the union (exact)",
                operator: aggregate(by_job(), vec![AggIntent::TopK { k: Slot::Value(3) }]),
                output_schema: rows_schema(),
                by_series: M(
                    Class::Algebraic,
                    F::Aggregate {
                        per_measure: vec![A::TopK],
                    },
                ),
                by_time: M(
                    Class::Algebraic,
                    F::Aggregate {
                        per_measure: vec![A::TopK],
                    },
                ),
            },
            Row {
                example: "`avg by (job) (x)`",
                why: "PARTIAL (sum, count), FINAL sum/count",
                operator: aggregate(by_job(), vec![AggIntent::Avg { col: None }]),
                output_schema: rows_schema(),
                by_series: M(
                    Class::Algebraic,
                    F::Aggregate {
                        per_measure: vec![A::Mean],
                    },
                ),
                by_time: M(
                    Class::Algebraic,
                    F::Aggregate {
                        per_measure: vec![A::Mean],
                    },
                ),
            },
            Row {
                example: "`stddev by (job) (x)`",
                why: "PARTIAL (count, sum, sum of squares), FINAL root of the variance",
                operator: aggregate(
                    by_job(),
                    vec![AggIntent::StdDev {
                        col: None,
                        population: true,
                    }],
                ),
                output_schema: rows_schema(),
                by_series: M(
                    Class::Algebraic,
                    F::Aggregate {
                        per_measure: vec![A::StdDev],
                    },
                ),
                by_time: M(
                    Class::Algebraic,
                    F::Aggregate {
                        per_measure: vec![A::StdDev],
                    },
                ),
            },
            Row {
                example: "`deriv(x[5m])`",
                why: "PARTIAL regression sums (n, Σt, Σv, Σtv, Σt²), FINAL slope",
                operator: aggregate(Reduction::PerEntity, vec![AggIntent::Deriv]),
                output_schema: Schema::new(vec![Field::plain("value", DataType::Float64, false)]),
                by_series: C,
                by_time: M(
                    Class::Algebraic,
                    F::Aggregate {
                        per_measure: vec![A::LinearRegression],
                    },
                ),
            },
            Row {
                example: "`quantile by (job) (0.99, x)` (exact)",
                why: "no constant-size partial; a KLL state merges instead",
                operator: aggregate(
                    by_job(),
                    vec![AggIntent::Quantile {
                        col: None,
                        q: Slot::Value(0.99),
                    }],
                ),
                output_schema: rows_schema(),
                by_series: N(Why::Holistic),
                by_time: N(Why::Holistic),
            },
            Row {
                example: "`count(distinct host)`",
                why: "a host two copies see would count twice",
                operator: aggregate(
                    Reduction::by(vec![]),
                    vec![AggIntent::Cardinality { cols: vec![0] }],
                ),
                output_schema: rows_schema(),
                by_series: N(Why::Holistic),
                by_time: N(Why::Holistic),
            },
            Row {
                example: "`SELECT job, sum(v) … GROUP BY job HAVING sum(v) > 10`",
                why: "HAVING runs in the FINAL step, on whole groups",
                operator: aggregate_having(
                    by_job(),
                    vec![AggIntent::Sum { col: Some(1) }],
                    Some(truth()),
                ),
                output_schema: rows_schema(),
                by_series: M(
                    Class::Distributive,
                    F::Aggregate {
                        per_measure: vec![A::Sum],
                    },
                ),
                by_time: M(
                    Class::Distributive,
                    F::Aggregate {
                        per_measure: vec![A::Sum],
                    },
                ),
            },
            Row {
                example: "`rate(x[5m])`",
                why: "per series by series; halves of a window's samples do not give its rate",
                operator: aggregate(Reduction::PerEntity, vec![AggIntent::Rate]),
                output_schema: series.clone(),
                by_series: C,
                by_time: N(Why::OrderSensitive),
            },
            Row {
                example: "`max_over_time(x[5m])`",
                why: "max of the time ranges' maxima",
                operator: aggregate(Reduction::PerEntity, vec![AggIntent::Max { col: None }]),
                output_schema: series.clone(),
                by_series: C,
                by_time: M(
                    Class::Distributive,
                    F::Aggregate {
                        per_measure: vec![A::Max],
                    },
                ),
            },
            Row {
                example: "`last_over_time(x[5m])`",
                why: "each copy's latest sample; the latest of them wins",
                operator: aggregate(Reduction::PerEntity, vec![AggIntent::LastOverTime]),
                output_schema: series.clone(),
                by_series: C,
                by_time: M(
                    Class::Distributive,
                    F::Aggregate {
                        per_measure: vec![A::WinningSample],
                    },
                ),
            },
            Row {
                example: "`absent_over_time(up{job=\"a\"}[5m])`",
                why: "a copy without samples would emit {job=\"a\"} 1",
                operator: aggregate(Reduction::PerEntity, vec![AggIntent::AbsentOverTime]),
                output_schema: series.clone(),
                by_series: N(Why::WholeInput),
                by_time: N(Why::WholeInput),
            },
            Row {
                example: "`x > scalar(y)`",
                why: "a copy without y reads scalar(y) as NaN and drops every x",
                operator: Operator::NonASAP(NonASAPOp::Filter {
                    pred: greater_than_scalar_of_node_1(),
                    child: 0,
                }),
                output_schema: series.clone(),
                by_series: N(Why::ReadsWholeSubplan),
                by_time: N(Why::ReadsWholeSubplan),
            },
            Row {
                example: "`WHERE host IN (SELECT host FROM hot WHERE cpu > 90)`",
                why: "a copy sees only its part of the subquery's hosts",
                operator: Operator::NonASAP(NonASAPOp::Filter {
                    pred: Predicate(ScalarExpr::InSubquery {
                        expr: Box::new(ScalarExpr::Column(0)),
                        subquery: 1,
                        negated: false,
                    }),
                    child: 0,
                }),
                output_schema: rows_schema(),
                by_series: N(Why::ReadsWholeSubplan),
                by_time: N(Why::ReadsWholeSubplan),
            },
            Row {
                example: "`x * scalar(y)`",
                why: "a copy without y multiplies by NaN",
                operator: Operator::NonASAP(NonASAPOp::Project {
                    cols: vec![ProjectItem {
                        alias: None,
                        expr: ScalarExpr::PromqlScalarFromVector(1),
                    }],
                    child: 0,
                }),
                output_schema: series.clone(),
                by_series: N(Why::ReadsWholeSubplan),
                by_time: N(Why::ReadsWholeSubplan),
            },
            Row {
                example: "KLL per series of the samples above `scalar(y)`",
                why: "the build's filter reads y's whole output",
                operator: Operator::ASAP(ASAPOp::SummaryAgg {
                    child: 0,
                    summary_type: kll(),
                    input: SummaryUpdate::column(ColumnRef::Named("value".into())),
                    reduction: Reduction::PerEntity,
                    filter: Some(greater_than_scalar_of_node_1()),
                }),
                output_schema: state_schema(kll()),
                by_series: N(Why::ReadsWholeSubplan),
                by_time: N(Why::ReadsWholeSubplan),
            },
            Row {
                example: "`abs(x)`",
                why: "one value per sample",
                operator: aggregate(
                    Reduction::PerEntity,
                    vec![AggIntent::Math(crate::ir::operator::MathFunc::Abs)],
                ),
                output_schema: series.clone(),
                by_series: C,
                by_time: C,
            },
            Row {
                example: "SQL `a JOIN b ON a.k = b.k`",
                why: "a matching pair may lie in two copies",
                operator: Operator::NonASAP(NonASAPOp::Join {
                    kind: JoinKind::Inner,
                    pred: truth(),
                    left: 0,
                    right: 1,
                }),
                output_schema: rows_schema(),
                by_series: N(Why::CrossPartitionMatch),
                by_time: N(Why::CrossPartitionMatch),
            },
            Row {
                example: "`a UNION ALL b`",
                why: "UNION ALL",
                operator: Operator::NonASAP(NonASAPOp::SetOp {
                    kind: RelationalSetOpKind::Union,
                    all: true,
                    left: 0,
                    right: 1,
                }),
                output_schema: rows_schema(),
                by_series: C,
                by_time: C,
            },
            Row {
                example: "`a UNION b`",
                why: "dedup of the copies' dedups",
                operator: Operator::NonASAP(NonASAPOp::SetOp {
                    kind: RelationalSetOpKind::Union,
                    all: false,
                    left: 0,
                    right: 1,
                }),
                output_schema: rows_schema(),
                by_series: M(Class::Distributive, F::Dedup),
                by_time: M(Class::Distributive, F::Dedup),
            },
            Row {
                example: "`a INTERSECT b`",
                why: "a row's match may lie in another copy",
                operator: Operator::NonASAP(NonASAPOp::SetOp {
                    kind: RelationalSetOpKind::Intersect,
                    all: false,
                    left: 0,
                    right: 1,
                }),
                output_schema: rows_schema(),
                by_series: N(Why::CrossPartitionMatch),
                by_time: N(Why::CrossPartitionMatch),
            },
            Row {
                example: "union of two branches (⊕)",
                why: "UNION ALL",
                operator: Operator::NonASAP(NonASAPOp::Concat {
                    children: vec![0, 1],
                }),
                output_schema: rows_schema(),
                by_series: C,
                by_time: C,
            },
            Row {
                example: "`SELECT DISTINCT job`",
                why: "dedup of the copies' dedups",
                operator: Operator::NonASAP(NonASAPOp::Dedup {
                    cols: vec![],
                    child: 0,
                }),
                output_schema: rows_schema(),
                by_series: M(Class::Distributive, F::Dedup),
                by_time: M(Class::Distributive, F::Dedup),
            },
            Row {
                example: "`ORDER BY value`",
                why: "merge of sorted runs",
                operator: Operator::NonASAP(NonASAPOp::Sort {
                    keys: vec![SortKey {
                        expr: ScalarExpr::Column(1),
                        ascending: true,
                        nulls_first: false,
                    }],
                    partition_by: GroupKeys::default(),
                    child: 0,
                }),
                output_schema: rows_schema(),
                by_series: M(Class::Distributive, F::MergeSorted),
                by_time: M(Class::Distributive, F::MergeSorted),
            },
            Row {
                example: "`LIMIT 10`",
                why: "each copy's first 10 rows, FINAL first 10 of their ordered merge",
                operator: Operator::NonASAP(NonASAPOp::Limit {
                    n: Some(Slot::Value(10)),
                    offset: 0,
                    partition_by: GroupKeys::default(),
                    child: 0,
                }),
                output_schema: rows_schema(),
                by_series: M(Class::Algebraic, F::Limit),
                by_time: M(Class::Algebraic, F::Limit),
            },
            Row {
                example: "`a / b` (vector matching)",
                why: "matches series across copies; rows of one evaluation time lie in one copy",
                operator: binary_op(),
                output_schema: series.clone(),
                by_series: N(Why::CrossPartitionMatch),
                by_time: C,
            },
            Row {
                example: "`row_number() OVER (PARTITION BY job ORDER BY value)`",
                why: "a partition's rows may lie in several copies",
                operator: Operator::NonASAP(NonASAPOp::SQLWindowFunc {
                    func: WindowFuncKind::RowNumber,
                    args: vec![],
                    partition_by: GroupKeys::by(vec![0]),
                    order_by: vec![],
                    frame: None,
                    output_name: "rn".into(),
                    child: 0,
                }),
                output_schema: rows_schema(),
                by_series: N(Why::CrossPartitionMatch),
                by_time: N(Why::CrossPartitionMatch),
            },
            Row {
                example: "`x[5m]` (range selector)",
                why: "selects rows by their own timestamp",
                operator: Operator::NonASAP(NonASAPOp::TimeRange {
                    range: Slot::Value(Duration::from_secs(300)),
                    kind: TimeRangeKind::Range,
                    child: 0,
                }),
                output_schema: series.clone(),
                by_series: C,
                by_time: C,
            },
            Row {
                example: "`x` (instant selector, 5m lookback)",
                why: "each copy's latest sample; the latest wins",
                operator: Operator::NonASAP(NonASAPOp::TimeRange {
                    range: Slot::Value(Duration::from_secs(300)),
                    kind: TimeRangeKind::Instant,
                    child: 0,
                }),
                output_schema: series.clone(),
                by_series: C,
                by_time: M(Class::Distributive, F::LatestSample),
            },
            Row {
                example: "`x offset 1h`",
                why: "by time, an offset moves rows into another copy's range",
                operator: Operator::NonASAP(NonASAPOp::TimeShift {
                    shift: TimeShift {
                        offset_ms: 3_600_000,
                        at: None,
                    },
                    child: 0,
                }),
                output_schema: series.clone(),
                by_series: C,
                by_time: N(Why::MovesRowsInTime),
            },
            Row {
                example: "cover of `[1h]` over 5m and 15s chains",
                why: "selects windows by their own end",
                operator: Operator::NonASAP(NonASAPOp::TimeRangeCover {
                    range: Duration::from_secs(3600),
                    offset_ms: 0,
                    levels: vec![0, 1],
                }),
                output_schema: state_schema(kll()),
                by_series: C,
                by_time: C,
            },
            Row {
                example: "`[1h] offset 1h` cover over 5m and 15s chains",
                why: "by time, the offset reads windows an hour before the copy's own range",
                operator: Operator::NonASAP(NonASAPOp::TimeRangeCover {
                    range: Duration::from_secs(3600),
                    offset_ms: 3_600_000,
                    levels: vec![0, 1],
                }),
                output_schema: state_schema(kll()),
                by_series: C,
                by_time: N(Why::MovesRowsInTime),
            },
            Row {
                example: "`vector(1)`",
                why: "a constant row is not series data",
                operator: Operator::NonASAP(NonASAPOp::PromqlVectorFromScalar(one(1.0))),
                output_schema: series.clone(),
                by_series: N(Why::NotPartitioned),
                by_time: N(Why::NotPartitioned),
            },
            Row {
                example: "`label_replace(x, \"dst\", …)`",
                why: "by series, two copies may emit one label set, which only a single copy detects as an error",
                operator: Operator::NonASAP(NonASAPOp::PromqlRelabel {
                    dst: "dst".into(),
                    value: ScalarExpr::Literal(ScalarValue::Utf8("v".into())),
                    child: 0,
                }),
                output_schema: series.clone(),
                by_series: N(Why::CrossPartitionMatch),
                by_time: C,
            },
            Row {
                example: "`info(x)`",
                why: "joins the info metric's series, not a partitioned input",
                operator: Operator::NonASAP(NonASAPOp::PromqlInfoEnrich {
                    selector: vec![],
                    child: 0,
                }),
                output_schema: series.clone(),
                by_series: N(Why::CrossPartitionMatch),
                by_time: N(Why::CrossPartitionMatch),
            },
            Row {
                example: "`limitk(5, x)`",
                why: "any 5 of the copies' kept series per group",
                operator: Operator::NonASAP(NonASAPOp::PromqlSeriesSample {
                    by: GroupKeys::default(),
                    kind: SampleKind::LimitK(5),
                    child: 0,
                }),
                output_schema: series.clone(),
                by_series: M(Class::Algebraic, F::LimitK),
                by_time: M(Class::Algebraic, F::LimitK),
            },
            Row {
                example: "`limit_ratio(0.1, x)`",
                why: "keeps a series by its own hash",
                operator: Operator::NonASAP(NonASAPOp::PromqlSeriesSample {
                    by: GroupKeys::default(),
                    kind: SampleKind::LimitRatio(0.1),
                    child: 0,
                }),
                output_schema: series.clone(),
                by_series: C,
                by_time: C,
            },
            Row {
                example: "`x[1h:1m]` (subquery)",
                why: "gathers the inner steps' rows",
                operator: Operator::NonASAP(NonASAPOp::PromqlSubquery {
                    range: Duration::from_secs(3600),
                    resolution: Some(Duration::from_secs(60)),
                    child: 0,
                }),
                output_schema: series.clone(),
                by_series: C,
                by_time: C,
            },
            Row {
                example: "KLL per series",
                why: "one state per series; time ranges' sketches merge",
                operator: summary_agg(kll(), Reduction::PerEntity),
                output_schema: state_schema(kll()),
                by_series: C,
                by_time: M(Class::MergeableSummary, F::SummaryMerge),
            },
            Row {
                example: "KLL by (job)",
                why: "the copies' sketches of a job merge (bounded error)",
                operator: summary_agg(kll(), by_job()),
                output_schema: state_schema(kll()),
                by_series: M(Class::MergeableSummary, F::SummaryMerge),
                by_time: M(Class::MergeableSummary, F::SummaryMerge),
            },
            Row {
                example: "counter state per series (`rate`, `increase`)",
                why: "one state per series; consecutive time ranges join in time order",
                operator: summary_agg(counter.clone(), Reduction::PerEntity),
                output_schema: state_schema(counter.clone()),
                by_series: C,
                by_time: M(Class::Algebraic, F::SummaryMerge),
            },
            Row {
                example: "irate state per series",
                why: "reads the last two samples; no merge",
                operator: summary_agg(
                    exact(ExactKind::IRate, ExactParams::IRate),
                    Reduction::PerEntity,
                ),
                output_schema: state_schema(exact(ExactKind::IRate, ExactParams::IRate)),
                by_series: C,
                by_time: N(Why::OrderSensitive),
            },
            Row {
                example: "latest-sample state per series",
                why: "the later sample wins, in any order",
                operator: summary_agg(
                    exact(ExactKind::Last, ExactParams::Last),
                    Reduction::PerEntity,
                ),
                output_schema: state_schema(exact(ExactKind::Last, ExactParams::Last)),
                by_series: C,
                by_time: M(Class::Distributive, F::SummaryMerge),
            },
            Row {
                example: "counter state by (job)",
                why: "one state over several series; whether its build answers depends on row order",
                operator: summary_agg(counter.clone(), by_job()),
                output_schema: state_schema(counter.clone()),
                by_series: N(Why::OneSeriesOnly),
                by_time: N(Why::OrderSensitive),
            },
            Row {
                example: "sum state by (job)",
                why: "exact sum state: sums add",
                operator: summary_agg(exact(ExactKind::Sum, ExactParams::Sum), by_job()),
                output_schema: state_schema(exact(ExactKind::Sum, ExactParams::Sum)),
                by_series: M(Class::Distributive, F::SummaryMerge),
                by_time: M(Class::Distributive, F::SummaryMerge),
            },
            Row {
                example: "variance state by (job)",
                why: "exact variance state: (count, mean, squared deviations) tuples merge",
                operator: summary_agg(
                    FieldDataType::exact(ExactKind::SumOfSquaredDeviations),
                    by_job(),
                ),
                output_schema: state_schema(FieldDataType::exact(
                    ExactKind::SumOfSquaredDeviations,
                )),
                by_series: M(Class::Algebraic, F::SummaryMerge),
                by_time: M(Class::Algebraic, F::SummaryMerge),
            },
            Row {
                example: "mean state by (job)",
                why: "exact mean state: (sum, count) tuples add",
                operator: summary_agg(exact(ExactKind::Avg, ExactParams::Avg), by_job()),
                output_schema: state_schema(exact(ExactKind::Avg, ExactParams::Avg)),
                by_series: M(Class::Algebraic, F::SummaryMerge),
                by_time: M(Class::Algebraic, F::SummaryMerge),
            },
            Row {
                example: "p99 of a KLL state",
                why: "one readout per state row",
                operator: Operator::ASAP(ASAPOp::SummaryEstimate {
                    summary_input: 0,
                    query: SketchStatistic::Quantile { q: 0.99 },
                }),
                output_schema: rows_schema(),
                by_series: C,
                by_time: C,
            },
            Row {
                example: "rate read from a counter state",
                why: "one readout per state row",
                operator: Operator::ASAP(ASAPOp::FinalizeExactAccumulator {
                    child: 0,
                    counter_readout: Some(crate::summary_type::CounterReadout::Rate),
                    variance_readout: None,
                }),
                output_schema: series.clone(),
                by_series: C,
                by_time: C,
            },
            Row {
                example: "maintained population of `up` by (job)",
                why: "one population across windows and series",
                operator: Operator::ASAP(ASAPOp::MaintainPopulation {
                    child: 0,
                    population: population(),
                }),
                output_schema: rows_schema(),
                by_series: N(Why::WholeInput),
                by_time: N(Why::WholeInput),
            },
            Row {
                example: "sum read from a maintained population",
                why: "reads the whole population",
                operator: Operator::ASAP(ASAPOp::EvaluatePopulation {
                    child: 0,
                    evaluation: PopulationStatistic::Sum,
                }),
                output_schema: rows_schema(),
                by_series: N(Why::WholeInput),
                by_time: N(Why::WholeInput),
            },
            Row {
                example: "KLL windows of one input merged per group",
                why: "a group's windows lie in one copy by series",
                operator: summary_merge_by(vec![0], None),
                output_schema: state_schema(kll()),
                by_series: C,
                by_time: M(Class::MergeableSummary, F::SummaryMerge),
            },
            Row {
                example: "KLL states of two inputs merged per group",
                why: "a group's states of two inputs may lie in two copies",
                operator: summary_merge_by(vec![0, 1], None),
                output_schema: state_schema(kll()),
                by_series: M(Class::MergeableSummary, F::SummaryMerge),
                by_time: M(Class::MergeableSummary, F::SummaryMerge),
            },
            Row {
                example: "KLL rollup to (job)",
                why: "KLL merges different groups' states",
                operator: summary_merge_by(vec![0], Some(vec![0])),
                output_schema: state_schema(kll()),
                by_series: M(Class::MergeableSummary, F::SummaryMerge),
                by_time: M(Class::MergeableSummary, F::SummaryMerge),
            },
            Row {
                example: "counter rollup to (job)",
                why: "a counter merges only one series' time ranges",
                operator: summary_merge_by(vec![0], Some(vec![0])),
                output_schema: state_schema(counter.clone()),
                by_series: N(Why::OneSeriesOnly),
                by_time: N(Why::OneSeriesOnly),
            },
            Row {
                example: "1m KLL chain per series",
                why: "as the KLL build, per window",
                operator: Operator::ASAP(ASAPOp::SummaryTumblingWindowChain {
                    child: 0,
                    summary_type: kll(),
                    input: SummaryUpdate::column(ColumnRef::Named("value".into())),
                    reduction: Reduction::PerEntity,
                    filter: None,
                    tumbling_window_width_ms: 60_000,
                }),
                output_schema: state_schema(kll()),
                by_series: C,
                by_time: M(Class::MergeableSummary, F::SummaryMerge),
            },
            Row {
                example: "5m counter windows from 1m windows",
                why: "consecutive time ranges join in time order",
                operator: Operator::ASAP(ASAPOp::SummaryMergeWindows {
                    child: 0,
                    tumbling_window_width_ms: 300_000,
                }),
                output_schema: state_schema(counter.clone()),
                by_series: C,
                by_time: M(Class::Algebraic, F::SummaryMerge),
            },
            Row {
                example: "5m counter windows by (job) from 1m windows",
                why: "grouped states already built: the row order matters only in the build",
                operator: Operator::ASAP(ASAPOp::SummaryMergeWindows {
                    child: 0,
                    tumbling_window_width_ms: 300_000,
                }),
                output_schema: state_schema(counter.clone()),
                by_series: C,
                by_time: M(Class::Algebraic, F::SummaryMerge),
            },
            Row {
                example: "counter states by (job) of one input merged per group",
                why: "grouped states already built: the row order matters only in the build",
                operator: summary_merge_by(vec![0], None),
                output_schema: state_schema(counter.clone()),
                by_series: C,
                by_time: M(Class::Algebraic, F::SummaryMerge),
            },
            Row {
                example: "state difference (reserved)",
                why: "reserved: no executor runs it",
                operator: Operator::ASAP(ASAPOp::SummarySubtract { left: 0, right: 1 }),
                output_schema: state_schema(kll()),
                by_series: N(Why::NoMergeDefined),
                by_time: N(Why::NoMergeDefined),
            },
            Row {
                example: "state deletion (reserved)",
                why: "reserved: no executor runs it",
                operator: Operator::ASAP(ASAPOp::SummaryDelete {
                    summary_input: 0,
                    key: 0,
                }),
                output_schema: state_schema(kll()),
                by_series: N(Why::NoMergeDefined),
                by_time: N(Why::NoMergeDefined),
            },
            Row {
                example: "`count(*) … WHERE host IN $Y` per binding",
                why: "a binding's state may lie in any copy",
                operator: Operator::ASAP(ASAPOp::SummaryJoin {
                    outer: 1,
                    inner: 0,
                    partition_keys: vec![],
                    query: StatisticKind::ItemFrequency,
                    parameter: 0,
                }),
                output_schema: rows_schema(),
                by_series: N(Why::CrossPartitionMatch),
                by_time: N(Why::CrossPartitionMatch),
            },
            Row {
                example: "extension operator",
                why: "opaque",
                operator: Operator::ASAP(ASAPOp::Extension {
                    child: 0,
                    name: "custom".into(),
                }),
                output_schema: rows_schema(),
                by_series: N(Why::NoMergeDefined),
                by_time: N(Why::NoMergeDefined),
            },
        ]
    }

    /// Every operator kind, listed by an exhaustive match so a new one
    /// fails the build here until the table has a row for it.
    fn every_operator_kind() -> Vec<OperatorKind> {
        use OperatorKind as K;
        let all = [
            K::Scan,
            K::FreeVariableRelation,
            K::Values,
            K::Filter,
            K::Project,
            K::Aggregate,
            K::Join,
            K::SetOp,
            K::Concat,
            K::Dedup,
            K::Sort,
            K::Limit,
            K::BinaryOp,
            K::SQLWindowFunc,
            K::TimeRange,
            K::TimeShift,
            K::TimeRangeCover,
            K::PromqlVectorFromScalar,
            K::PromqlRelabel,
            K::PromqlInfoEnrich,
            K::PromqlSeriesSample,
            K::PromqlSubquery,
            K::SummaryAgg,
            K::SummaryEstimate,
            K::FinalizeExactAccumulator,
            K::MaintainPopulation,
            K::EvaluatePopulation,
            K::SummaryMerge,
            K::SummaryTumblingWindowChain,
            K::SummaryMergeWindows,
            K::SummarySubtract,
            K::SummaryDelete,
            K::SummaryJoin,
            K::Extension,
        ];
        for kind in all {
            match kind {
                K::Scan
                | K::FreeVariableRelation
                | K::Values
                | K::Filter
                | K::Project
                | K::Aggregate
                | K::Join
                | K::SetOp
                | K::Concat
                | K::Dedup
                | K::Sort
                | K::Limit
                | K::BinaryOp
                | K::SQLWindowFunc
                | K::TimeRange
                | K::TimeShift
                | K::TimeRangeCover
                | K::PromqlVectorFromScalar
                | K::PromqlRelabel
                | K::PromqlInfoEnrich
                | K::PromqlSeriesSample
                | K::PromqlSubquery
                | K::SummaryAgg
                | K::SummaryEstimate
                | K::FinalizeExactAccumulator
                | K::MaintainPopulation
                | K::EvaluatePopulation
                | K::SummaryMerge
                | K::SummaryTumblingWindowChain
                | K::SummaryMergeWindows
                | K::SummarySubtract
                | K::SummaryDelete
                | K::SummaryJoin
                | K::Extension => {}
            }
        }
        all.to_vec()
    }

    fn cell(answer: &Mergeability) -> String {
        match answer {
            Mergeability::Concatenate => "Concatenate".into(),
            Mergeability::Merge { class, final_step } => {
                format!("Merge {class:?}, final {final_step:?}")
            }
            Mergeability::NotMergeable { reason } => format!("NotMergeable {reason:?}"),
        }
    }

    /// Every physical operator, by series and by time, answers as the table
    /// says, and the table has a row for every operator kind. Run with
    /// `--nocapture` to print the table.
    #[test]
    fn every_operator_answers_its_mergeability_by_series_and_by_time() {
        let table = table();
        let listed: std::collections::BTreeSet<String> = table
            .iter()
            .map(|row| format!("{:?}", OperatorKind::of(&row.operator)))
            .collect();
        for kind in every_operator_kind() {
            assert!(
                listed.contains(&format!("{kind:?}")),
                "no row for operator {kind:?}"
            );
        }
        let mut wrong = Vec::new();
        println!("| Operator | Example | By series | By time | Why |\n|---|---|---|---|---|");
        for row in &table {
            let by_series = mergeability(&row.operator, &row.output_schema, PartitionKey::BySeries);
            let by_time = mergeability(&row.operator, &row.output_schema, PartitionKey::ByTime);
            println!(
                "| `{:?}` | {} | {} | {} | {} |",
                OperatorKind::of(&row.operator),
                row.example,
                cell(&by_series),
                cell(&by_time),
                row.why
            );
            if row.by_series != by_series {
                wrong.push(format!(
                    "{}: by series {by_series:?}, expected {:?}",
                    row.example, row.by_series
                ));
            }
            if row.by_time != by_time {
                wrong.push(format!(
                    "{}: by time {by_time:?}, expected {:?}",
                    row.example, row.by_time
                ));
            }
        }
        assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    }

    /// Counter and instant-rate states need a series' samples consecutive in
    /// time; a latest sample, a mean, a sum, a count, a min, a max and a
    /// sketch merge in any order.
    #[test]
    fn only_counter_and_irate_states_need_inputs_consecutive_in_time() {
        let needs = SummaryTypeCapability::needs_inputs_consecutive_in_time;
        assert!(needs(&exact(ExactKind::Counter, ExactParams::Counter)));
        assert!(needs(&exact(ExactKind::IRate, ExactParams::IRate)));
        for (kind, params) in [
            (ExactKind::Sum, ExactParams::Sum),
            (ExactKind::Count, ExactParams::Count),
            (ExactKind::Min, ExactParams::Min),
            (ExactKind::Max, ExactParams::Max),
            (ExactKind::Last, ExactParams::Last),
            (ExactKind::LastOrStaleMarker, ExactParams::LastOrStaleMarker),
            (ExactKind::Avg, ExactParams::Avg),
            (
                ExactKind::SumOfSquaredDeviations,
                ExactParams::SumOfSquaredDeviations,
            ),
        ] {
            assert!(!needs(&exact(kind, params)), "{kind:?}");
        }
        assert!(!needs(&kll()));
    }
}
