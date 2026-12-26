//! The deployment's measured operation costs: the CPU time its runtime pays
//! per unit of work of each physical operator, which plan selection prices
//! from instead of its formulas.
//!
//! The Planner defines the table's structure; the deployment's runtime
//! measures the numbers (e.g. sketch-bench's `rqe_atomic_costs.json`
//! converted by `asap-devtools`' `convert_rqe_atomic_costs`) and puts the
//! table in
//! [`CostInputs::measured_operation_costs`]. The planner reads
//! only this table, never a benchmark file.
//!
//! Each [`OperatorCost`] prices one operator kind at one phase (ingestion
//! or query time), for one summary family or aggregate measure: a node's
//! CPU per computation is `units × ns_per_unit + ns_per_invocation`, its
//! units being what the operator processes ([`OperatorKind`]). A sketch
//! entry also applies to the same sketch with other parameters,
//! interpolated between the two nearest measured sizes ([`lookup_at_scale`]). A
//! node without an entry is priced from the formulas, scaled by one
//! calibration factor fitted from the nodes that have one, so measured and
//! formula-priced nodes stay on one scale. The factor is a global
//! heuristic: a partial table can still mis-rank plans, and only a table
//! covering every operator kind the plans use makes the choice the
//! measured one (plan selection's module doc, "Measured operation costs").
//!
//! Without a table, the formulas are not unit-free guesses: they carry the
//! reference executor's measured time per unit of work
//! (`node::operations_per_unit`), the built-in fallback. A table measured
//! on the deployment's own machine (by a calibration run of its executor)
//! overrides them node by node.
//!
//! A measured time enters [`ResourceUsage`] as CPU operations: `t` ns is
//! `t · 10⁻⁶ / ms_per_cpu_op` operations of [`ResourceSpeed`], so latency
//! (operations × `ms_per_cpu_op`) is the measured time, and every cost model
//! prices it as it prices any operation.
//!
//! [`CostInputs::measured_operation_costs`]: crate::CostInputs::measured_operation_costs
//! [`ResourceUsage`]: crate::ResourceUsage
//! [`ResourceSpeed`]: crate::ResourceSpeed

use asap_types::ir::Slot;
use std::mem::discriminant;

use asap_types::ir::operator::AggIntent;
use asap_types::ir::properties::ExecutionTiming;
use asap_types::summary_type::{ExactKind, SketchParams};
use serde::{Deserialize, Serialize};

use crate::node::analytical::AnalyticalCostError;
/// The operator vocabulary the table is keyed by; it lives with the IR.
pub use asap_types::ir::operator::OperatorKind;

/// The deployment's measured cost table
/// ([`CostInputs::measured_operation_costs`]). In JSON, an object with
/// these fields; an omitted field takes its default, an unknown one is
/// refused. Default: empty, every node priced from the formulas.
///
/// [`CostInputs::measured_operation_costs`]: crate::CostInputs::measured_operation_costs
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct MeasuredOperationCosts {
    /// One entry per (operator, phase, family) the runtime measured.
    pub operators: Vec<OperatorCost>,
    /// CPU nanoseconds the runtime pays once per query request, whatever
    /// its plan: scheduling, request handling and result encoding. Default 0.
    pub ns_per_evaluation: f64,
    /// CPU nanoseconds the runtime pays once per engine query run: one run
    /// per step of a request (an instant request is one step). Default 0.
    #[serde(skip_serializing_if = "is_zero_f64")]
    pub ns_per_evaluation_step: f64,
    /// CPU nanoseconds per arriving sample outside every plan node (decode,
    /// append), the same for every plan: it counts in the ingest role and in
    /// cost model 3's CPU limit, not in cost model 1's cost. Default 0.
    #[serde(skip_serializing_if = "is_zero_f64")]
    pub ns_per_ingested_sample: f64,
    /// Wall time a window-close refresh waits on I/O (writing views,
    /// syncs), not CPU. Default none.
    #[serde(skip_serializing_if = "RefreshIoWait::is_none")]
    pub refresh_io_wait: RefreshIoWait,
    /// The operators whose query-time work the data plane splits over
    /// threads, with how much sooner it finishes; each operator at most
    /// once. Default none: an operator's work takes its CPU time.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub query_time_speedups: Vec<QueryTimeSpeedup>,
}

impl MeasuredOperationCosts {
    /// How many times sooner than its CPU time `operator`'s query-time work
    /// over `family`'s states finishes: the entry for that family, else the
    /// one naming no family; 1 when neither is listed.
    pub fn query_time_speedup(&self, operator: OperatorKind, family: StateFamily<'_>) -> f64 {
        let of_operator = || {
            self.query_time_speedups
                .iter()
                .filter(move |speedup| speedup.operator == operator)
        };
        let named = |speedup: &&QueryTimeSpeedup| match family {
            StateFamily::Exact(kind) => speedup.exact.as_ref() == Some(kind),
            StateFamily::Sketch(params) => speedup
                .sketch
                .as_ref()
                .is_some_and(|sketch| discriminant(sketch) == discriminant(params)),
            StateFamily::None => false,
        };
        let unnamed =
            |speedup: &&QueryTimeSpeedup| speedup.exact.is_none() && speedup.sketch.is_none();
        of_operator()
            .find(named)
            .or_else(|| of_operator().find(unnamed))
            .map_or(1.0, |speedup| speedup.speedup)
    }
}

/// `operator`'s query-time work finishes `speedup` times sooner than its
/// CPU time, split over threads: its latency is divided, its CPU and cost
/// are not. It may hold for one state family only, as the operator entries
/// do, and one that names none holds for the others. JSON:
/// `{"operator": "Aggregate", "speedup": 4.0}`, or
/// `{"operator": "SummaryMerge", "sketch": {"Kmv": {"k": 1024}}, "speedup": 1.0}`:
/// merges of KMV states, of any `k`, run on one thread.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct QueryTimeSpeedup {
    pub operator: OperatorKind,
    /// Only over this sketch, of any parameters.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sketch: Option<SketchParams>,
    /// Only over this exact accumulator.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub exact: Option<ExactKind>,
    /// At least 1, measured (wall time on one thread over wall time split).
    pub speedup: f64,
}

/// Wall time a refresh waits on I/O, beside its CPU
/// ([`MeasuredOperationCosts::refresh_io_wait`]). It adds to the refresh's
/// latency and to the precompute load (a waiting thread is busy), not to
/// CPU or cost.
#[derive(Debug, Clone, Copy, Default, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct RefreshIoWait {
    /// Wall nanoseconds per refresh-group run (per window close).
    pub ns_per_refresh: f64,
    /// Wall nanoseconds per window state a refresh emits.
    pub ns_per_state_emitted: f64,
}

impl RefreshIoWait {
    /// No wait.
    pub fn is_none(&self) -> bool {
        self.ns_per_refresh == 0.0 && self.ns_per_state_emitted == 0.0
    }
}

/// Whether an `f64` field is 0, for `skip_serializing_if`: such a field is
/// left out of the JSON.
pub(crate) fn is_zero_f64(value: &f64) -> bool {
    *value == 0.0
}

/// The measured CPU time of one operator kind, at one phase, for one family.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OperatorCost {
    /// The operator measured.
    pub operator: OperatorKind,
    /// When it runs: `ingestion_time` or `query_time`; `None` (omitted)
    /// for both. An entry for the node's own phase wins over one for both.
    #[serde(default)]
    pub phase: Option<ExecutionTiming>,
    /// For a summary operator over a sketch: the sketch and its parameters,
    /// e.g. `{"Kll": {"k": 200}}`. Other parameters of the same sketch are
    /// priced by interpolation ([`lookup_at_scale`]).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sketch: Option<SketchParams>,
    /// For a summary operator over an exact accumulator: its kind, e.g.
    /// `"Sum"`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub exact: Option<ExactKind>,
    /// For an `Aggregate`: the measure's `kind`, e.g. `"quantile"` (an
    /// `AggIntent` in JSON). An aggregate is priced from the table only
    /// when each of its measures has an entry.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub measure: Option<String>,
    /// CPU nanoseconds per unit the operator processes. The unit is the
    /// row the operator reads unless listed here:
    ///
    /// * `Scan`: per sample read. At ingestion time, an arriving sample; at
    ///   query time, a sample fetched and decoded from the database holding
    ///   raw data, part of the deployment's cost;
    /// * `Aggregate`: per input row, for each measure;
    /// * `SummaryAgg`: per input row inserted into its group's state;
    /// * `SummaryEstimate`: per group read;
    /// * `FinalizeExactAccumulator`: per accumulator finalized (one per
    ///   group);
    /// * `SummaryMerge`: per input state merged (each tumbling window of a
    ///   chain is a state);
    /// * `SummaryTumblingWindowChain`: per input row placed in its tumbling
    ///   window and inserted into that window's state.
    ///
    /// It includes what the formulas charge apart, at the measured shape:
    /// the output rows a merge, an aggregate or an estimate builds per
    /// group and the label columns a grouping carries per row. Example: a
    /// `SummaryMerge` entry measured over 360 states per group holds its
    /// per-group output row as a 360th of it per state; at 5 states per
    /// group that row is under-charged.
    pub ns_per_unit: f64,
    /// For a `Scan`: CPU nanoseconds per series it visits in one
    /// computation, beside `ns_per_unit` per sample: a store holding raw
    /// rows by series finds and decodes each series it reads once per
    /// read. Default 0.
    #[serde(default, skip_serializing_if = "is_zero_f64")]
    pub ns_per_series: f64,
    /// CPU nanoseconds per computation of the node, whatever its units:
    /// per evaluation at query time, per second of arriving rows at
    /// ingestion time. Default 0.
    #[serde(default)]
    pub ns_per_invocation: f64,
    /// For a node that keeps summary state (`SummaryAgg`, `SummaryTumblingWindowChain`):
    /// the bytes one STORED state takes, as the executor keeps a stored
    /// window: a DDSketch's, KLL's or Count-Min's view layout
    /// (`to_view_bytes`, the bytes its mapped state column reads), any
    /// other kernel's own `memory_bytes()` after `shrink_to_fit` (e.g. a data plane's stored
    /// window bytes divided by its states). It replaces the estimate for
    /// the node's stored and open states alike.
    /// `None`: the bytes the formulas derive from the sketch's parameters.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub memory_bytes_per_state: Option<f64>,
    /// For a node that keeps summary state: the bytes one state's row takes
    /// in a stored view's files, as the executor writes them (compressed):
    /// its file bytes divided by its states, the row's keys and offset
    /// included. It sizes the view's disk, disk writes and cold reads; the
    /// decoded state in memory is `memory_bytes_per_state`. `None`: a
    /// window's stored bytes are its decoded bytes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stored_bytes_per_state: Option<f64>,
    /// At ingestion time: CPU nanoseconds per window state the node emits
    /// at a refresh (window close), charged beside `ns_per_unit` and
    /// `ns_per_invocation`. Default 0.
    #[serde(default, skip_serializing_if = "is_zero_f64")]
    pub ns_per_state_emitted: f64,
    /// The series the node's sources held when it was measured. Entries of
    /// one class at several counts are interpolated by the node's own
    /// series count, linearly in log(price) over log(series) ([`lookup_at_scale`]);
    /// `None`: one price at every scale.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub measured_series_count: Option<u64>,
    /// For an `Aggregate`: the exact combination of measures the entry was
    /// measured on (their `kind`s, e.g. `["sum", "count"]`); it prices an
    /// `Aggregate` with exactly those measures, winning over the
    /// single-measure entries. Empty: not a combination entry.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub measures: Vec<String>,
    /// For a query-time `Scan`: what its cost per sample leaves out, when the
    /// deployment keeps the columns of the raw rows it has read. Such an entry
    /// costs each read of raw rows without predicates, by a `Scan` or from raw
    /// rows kept at ingestion time. A `Scan` with predicates is costed by the
    /// entry with `filtered_read`, or without one by those that have neither,
    /// which cost every `Scan` when no entry has either.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub repeated_read: Option<RepeatedRead>,
    /// For a query-time `Scan`: the cost of one with predicates, instead of the
    /// entry's other values, which are 0.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub filtered_read: Option<FilteredRead>,
}

/// What a scan of raw rows with predicates costs. Nothing is kept between its
/// runs, so each costs the same: `a K + X` CPU ns, in `a K + X / speedup`, with
/// `X = f + g G + h H + n K`. `K` are the rows kept, `G` and `H` the distinct
/// series and distinct kept series of each slice, added up over the range.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FilteredRead {
    /// `f`: CPU ns of each read whatever it keeps, on many threads; 0 when
    /// not measured.
    #[serde(default)]
    pub ns_per_invocation: f64,
    /// `g`: CPU ns per distinct series in a slice.
    pub ns_per_series: f64,
    /// `h`: CPU ns per distinct series among the rows kept of a slice.
    pub ns_per_kept_series: f64,
    /// `n`: CPU ns per row kept, on many threads.
    pub ns_per_kept_unit: f64,
    /// `a`: CPU ns per row kept, on one thread.
    pub ns_per_kept_unit_on_one_thread: f64,
    /// The slices the raw rows were kept in when it was measured.
    pub slice_ms: u64,
    /// How many times sooner than its CPU time the work on many threads
    /// finishes; at least 1.
    pub speedup: f64,
}

/// What a read of raw rows costs beside `ns_per_unit` per row read, when the
/// columns of the rows read before are kept: only those of the rows new since
/// the last read are built. `ns_per_unit` is spent on one thread, the rest, with
/// `ns_per_invocation`, on many:
///
/// - CPU = `ns_per_unit` R + X, latency = `ns_per_unit` R + X / `speedup`;
/// - X = `ns_per_invocation` + `ns_per_new_unit` N + `ns_per_new_label` L G.
///
/// R are the rows read, N those new since the last read (at most R), G the
/// distinct series among them in each slice of `slice_ms`, summed, and L the
/// label columns.
///
/// Example: 12 million rows of 10 minutes read every 10 s: N is 200,000, in one
/// slice. Read every 20 minutes, all 12 million are new, in 60 slices.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RepeatedRead {
    /// CPU ns per row new since the last read.
    pub ns_per_new_unit: f64,
    /// CPU ns per distinct series among the new rows of a slice and label
    /// column.
    pub ns_per_new_label: f64,
    /// The slices the raw rows were kept in when it was measured.
    pub slice_ms: u64,
    /// How many times sooner than its CPU time the work on many threads
    /// finishes; at least 1.
    pub speedup: f64,
}

/// The state family a summary node works on, which selects its entries.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum StateFamily<'a> {
    /// No family: a non-summary operator, or a shared (Hydra) structure.
    None,
    Sketch(&'a SketchParams),
    Exact(&'a ExactKind),
}

/// A node's unit price, from its entry or interpolated between two.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct UnitPrice {
    pub ns_per_unit: f64,
    /// CPU ns per series a scan visits (`OperatorCost::ns_per_series`).
    pub ns_per_series: f64,
    pub ns_per_invocation: f64,
    pub memory_bytes_per_state: Option<f64>,
    /// File bytes per state's row (`OperatorCost::stored_bytes_per_state`).
    pub stored_bytes_per_state: Option<f64>,
    /// CPU ns per window state emitted at a refresh.
    pub ns_per_state_emitted: f64,
    /// `OperatorCost::repeated_read`.
    pub repeated_read: Option<RepeatedRead>,
    /// Whether the node's series count is outside the measured series
    /// counts, so the nearest scale's price was taken.
    pub outside_measured_scale: bool,
}

impl UnitPrice {
    /// The price between `low` and `high`: each number mixed by `mix` (a
    /// state's bytes only when both give them), inside the measured scale.
    fn mixed(low: &UnitPrice, high: &UnitPrice, mix: impl Fn(f64, f64) -> f64) -> UnitPrice {
        let mix_both = |a: Option<f64>, b: Option<f64>| a.zip(b).map(|(a, b)| mix(a, b));
        UnitPrice {
            ns_per_unit: mix(low.ns_per_unit, high.ns_per_unit),
            ns_per_series: mix(low.ns_per_series, high.ns_per_series),
            ns_per_invocation: mix(low.ns_per_invocation, high.ns_per_invocation),
            memory_bytes_per_state: mix_both(
                low.memory_bytes_per_state,
                high.memory_bytes_per_state,
            ),
            stored_bytes_per_state: mix_both(
                low.stored_bytes_per_state,
                high.stored_bytes_per_state,
            ),
            ns_per_state_emitted: mix(low.ns_per_state_emitted, high.ns_per_state_emitted),
            repeated_read: low
                .repeated_read
                .zip(high.repeated_read)
                .map(|(low, high)| RepeatedRead {
                    ns_per_new_unit: mix(low.ns_per_new_unit, high.ns_per_new_unit),
                    ns_per_new_label: mix(low.ns_per_new_label, high.ns_per_new_label),
                    slice_ms: low.slice_ms,
                    speedup: mix(low.speedup, high.speedup),
                }),
            outside_measured_scale: false,
        }
    }
}

/// The price of `operator` at `phase` on `family`, for a node whose
/// sources hold `series` series (`None` when unknown), if the table has an
/// entry for them. Entries for the node's own phase win over entries for
/// both phases. A sketch with exactly an entry's parameters takes that
/// entry; otherwise, among the entries for the same sketch algorithm, the
/// two whose sizes (`size_of`: the bytes one state allocates) are nearest
/// below and above the node's are interpolated linearly in log size, and a
/// size outside the measured ones takes the nearest entry's price. When some of
/// the matching entries name a `measured_series_count`, only those are
/// used: the sketch parameters are chosen as above (the
/// exact parameters, else the nearest size), then the two entries of those
/// parameters whose series counts are nearest below and above `series`
/// are interpolated linearly in log(price) over log(series); a count
/// outside the measured ones (or unknown) takes the nearest entry's price
/// and marks the price [`UnitPrice::outside_measured_scale`].
///
/// Example: `SummaryMerge` entries of 100 ns per state at 1,000 series and
/// 1,000 ns at 10,000: about 316 ns at 3,162 series; 1,000 ns, outside
/// the measured scale, at 20,000.
pub fn lookup_at_scale(
    table: &MeasuredOperationCosts,
    operator: OperatorKind,
    phase: ExecutionTiming,
    family: StateFamily<'_>,
    size_of: impl Fn(&SketchParams) -> f64,
    series: Option<u64>,
) -> Option<UnitPrice> {
    let matching = |for_phase: Option<ExecutionTiming>| {
        table
            .operators
            .iter()
            .filter(move |entry| {
                entry.operator == operator
                    && entry.repeated_read.is_none()
                    && entry.filtered_read.is_none()
                    && entry.phase == for_phase
                    && entry.measure.is_none()
                    && entry.measures.is_empty()
                    && match family {
                        StateFamily::None => entry.sketch.is_none() && entry.exact.is_none(),
                        StateFamily::Exact(kind) => {
                            entry.sketch.is_none() && entry.exact.as_ref() == Some(kind)
                        }
                        StateFamily::Sketch(params) => {
                            entry.exact.is_none()
                                && entry
                                    .sketch
                                    .as_ref()
                                    .is_some_and(|s| discriminant(s) == discriminant(params))
                        }
                    }
            })
            .collect::<Vec<_>>()
    };
    let mut entries = matching(Some(phase));
    if entries.is_empty() {
        entries = matching(None);
    }
    if entries
        .iter()
        .any(|entry| entry.measured_series_count.is_some())
    {
        entries.retain(|entry| entry.measured_series_count.is_some());
        if let StateFamily::Sketch(params) = family {
            // The parameters measured: the node's own, else the nearest size.
            let target = size_of(params).ln();
            let chosen = entries
                .iter()
                .find(|entry| entry.sketch.as_ref() == Some(params))
                .or_else(|| {
                    entries.iter().min_by(|a, b| {
                        let distance = |entry: &&OperatorCost| {
                            (size_of(entry.sketch.as_ref().expect("a sketch entry")).ln() - target)
                                .abs()
                        };
                        distance(a).total_cmp(&distance(b))
                    })
                })?
                .sketch
                .clone();
            entries.retain(|entry| entry.sketch == chosen);
        }
        return at_series_count(&entries, series);
    }
    let StateFamily::Sketch(params) = family else {
        return entries.first().map(|entry| price_of(entry));
    };
    if let Some(entry) = entries.iter().find(|e| e.sketch.as_ref() == Some(params)) {
        return Some(price_of(entry));
    }
    let size = |entry: &OperatorCost| size_of(entry.sketch.as_ref().expect("a sketch entry"));
    let target = size_of(params);
    let below = entries
        .iter()
        .filter(|e| size(e) <= target)
        .max_by(|a, b| size(a).total_cmp(&size(b)));
    let above = entries
        .iter()
        .filter(|e| size(e) >= target)
        .min_by(|a, b| size(a).total_cmp(&size(b)));
    match (below, above) {
        (Some(low), Some(high)) if size(high) > size(low) => {
            let at = (target.ln() - size(low).ln()) / (size(high).ln() - size(low).ln());
            let (low, high) = (price_of(low), price_of(high));
            let mix = |a: f64, b: f64| a + (b - a) * at;
            Some(UnitPrice::mixed(&low, &high, mix))
        }
        (Some(nearest), _) | (None, Some(nearest)) => Some(price_of(nearest)),
        (None, None) => None,
    }
}

/// The cost of a read of raw rows without predicates from a source of `series`
/// series (`None` when unknown), by the entries with
/// [`OperatorCost::repeated_read`], interpolated as [`lookup_at_scale`]; `None`
/// without one.
pub(crate) fn repeated_read_at_scale(
    table: &MeasuredOperationCosts,
    series: Option<u64>,
) -> Option<UnitPrice> {
    let entries: Vec<&OperatorCost> = table
        .operators
        .iter()
        .filter(|entry| entry.repeated_read.is_some())
        .collect();
    match entries.as_slice() {
        [entry] if entry.measured_series_count.is_none() => Some(price_of(entry)),
        _ => at_series_count(&entries, series),
    }
}

/// The cost of a scan of raw rows with predicates; `None` without an entry
/// with [`OperatorCost::filtered_read`].
pub(crate) fn filtered_read(table: &MeasuredOperationCosts) -> Option<FilteredRead> {
    table.operators.iter().find_map(|entry| entry.filtered_read)
}

/// The price of the entries `entries` (one class and parameters, each with
/// a `measured_series_count`) at `series`: interpolated linearly in
/// log(price) over log(series) between the nearest counts below and above,
/// else the nearest count's, marked outside the measured scale. A zero
/// price interpolates linearly.
fn at_series_count(entries: &[&OperatorCost], series: Option<u64>) -> Option<UnitPrice> {
    if entries.is_empty() {
        return None;
    }
    let count = |entry: &&&OperatorCost| entry.measured_series_count.expect("a scaled entry");
    let nearest_outside = |entry: &OperatorCost| {
        let mut price = price_of(entry);
        price.outside_measured_scale = true;
        Some(price)
    };
    let Some(series) = series else {
        return nearest_outside(entries.iter().max_by_key(count)?);
    };
    if let Some(entry) = entries.iter().find(|entry| count(entry) == series) {
        return Some(price_of(entry));
    }
    let below = entries
        .iter()
        .filter(|e| count(e) < series)
        .max_by_key(count);
    let above = entries
        .iter()
        .filter(|e| count(e) > series)
        .min_by_key(count);
    match (below, above) {
        (Some(low), Some(high)) => {
            let at = ((series as f64).ln() - (count(&low) as f64).ln())
                / ((count(&high) as f64).ln() - (count(&low) as f64).ln());
            let mix = |a: f64, b: f64| match a > 0.0 && b > 0.0 {
                true => (a.ln() + (b.ln() - a.ln()) * at).exp(),
                false => a + (b - a) * at,
            };
            let (low, high) = (price_of(low), price_of(high));
            Some(UnitPrice::mixed(&low, &high, mix))
        }
        (Some(nearest), None) | (None, Some(nearest)) => nearest_outside(nearest),
        (None, None) => None,
    }
}

/// The price of an `Aggregate` at `phase` per input row: an entry for
/// exactly its combination of measures (`OperatorCost::measures`) when the
/// table has one, else the sum over its measures, when each has an entry
/// (one for its own phase winning over one for both).
pub(crate) fn aggregate_lookup(
    table: &MeasuredOperationCosts,
    phase: ExecutionTiming,
    measures: &[Slot<AggIntent>],
    series: Option<u64>,
) -> Option<UnitPrice> {
    let mut names: Vec<String> = measures
        .iter()
        .map(|measure| measure.expect_value().kind_name())
        .collect();
    names.sort();
    // The entries of one class at `series`: interpolated by series count
    // when they name one ([`at_series_count`]), else the first.
    let priced = |entries: Vec<&OperatorCost>| -> Option<UnitPrice> {
        if entries
            .iter()
            .any(|entry| entry.measured_series_count.is_some())
        {
            let scaled: Vec<&OperatorCost> = entries
                .into_iter()
                .filter(|entry| entry.measured_series_count.is_some())
                .collect();
            return at_series_count(&scaled, series);
        }
        entries.first().map(|entry| price_of(entry))
    };
    let combination = |for_phase: Option<ExecutionTiming>| -> Vec<&OperatorCost> {
        table
            .operators
            .iter()
            .filter(|entry| {
                entry.operator == OperatorKind::Aggregate
                    && entry.phase == for_phase
                    && !entry.measures.is_empty()
                    && {
                        let mut measured = entry.measures.clone();
                        measured.sort();
                        measured == names
                    }
            })
            .collect()
    };
    let mut entries = combination(Some(phase));
    if entries.is_empty() {
        entries = combination(None);
    }
    if !entries.is_empty() {
        return priced(entries);
    }
    let mut total = UnitPrice {
        ns_per_unit: 0.0,
        ns_per_series: 0.0,
        ns_per_invocation: 0.0,
        memory_bytes_per_state: None,
        stored_bytes_per_state: None,
        ns_per_state_emitted: 0.0,
        repeated_read: None,
        outside_measured_scale: false,
    };
    for measure in measures {
        let name = measure.expect_value().kind_name();
        let find = |for_phase: Option<ExecutionTiming>| -> Vec<&OperatorCost> {
            table
                .operators
                .iter()
                .filter(|e| {
                    e.operator == OperatorKind::Aggregate
                        && e.phase == for_phase
                        && e.measure.as_deref() == Some(name.as_str())
                })
                .collect()
        };
        let mut entries = find(Some(phase));
        if entries.is_empty() {
            entries = find(None);
        }
        let entry = priced(entries)?;
        total.ns_per_unit += entry.ns_per_unit;
        total.ns_per_series += entry.ns_per_series;
        total.ns_per_invocation += entry.ns_per_invocation;
        total.ns_per_state_emitted += entry.ns_per_state_emitted;
        total.outside_measured_scale |= entry.outside_measured_scale;
    }
    (!measures.is_empty()).then_some(total)
}

fn price_of(entry: &OperatorCost) -> UnitPrice {
    UnitPrice {
        ns_per_unit: entry.ns_per_unit,
        ns_per_series: entry.ns_per_series,
        ns_per_invocation: entry.ns_per_invocation,
        memory_bytes_per_state: entry.memory_bytes_per_state,
        stored_bytes_per_state: entry.stored_bytes_per_state,
        ns_per_state_emitted: entry.ns_per_state_emitted,
        repeated_read: entry.repeated_read,
        outside_measured_scale: false,
    }
}

/// Bad input: a time or size that is negative or not finite, an entry with
/// more than one of `sketch`, `exact` and `measure`, an entry giving
/// `stored_bytes_per_state` without a `sketch` or `exact`, two entries for one
/// operator, phase and family, or a non-empty table with `ms_per_cpu_op` 0
/// (a measured time cannot then be counted in operations).
pub(crate) fn validate(
    table: &MeasuredOperationCosts,
    ms_per_cpu_op: f64,
) -> Result<(), AnalyticalCostError> {
    let measured = !table.operators.is_empty()
        || table.ns_per_evaluation != 0.0
        || table.ns_per_evaluation_step != 0.0
        || table.ns_per_ingested_sample != 0.0;
    if measured && ms_per_cpu_op <= 0.0 {
        return Err(AnalyticalCostError::MeasuredCostsWithoutCpuSpeed(
            ms_per_cpu_op,
        ));
    }
    for (position, entry) in table.query_time_speedups.iter().enumerate() {
        if !(entry.speedup.is_finite() && entry.speedup >= 1.0) {
            return Err(AnalyticalCostError::InvalidCalibration(
                "measured_operation_costs.query_time_speedups",
                entry.speedup,
            ));
        }
        let key = || {
            let family = match (&entry.sketch, &entry.exact) {
                (Some(sketch), _) => format!("{sketch:?}"),
                (_, Some(exact)) => format!("{exact:?}"),
                _ => "no family".to_string(),
            };
            format!("speed-up {:?} on {family}", entry.operator)
        };
        if entry.sketch.is_some() && entry.exact.is_some() {
            return Err(AnalyticalCostError::AmbiguousOperatorCost(key()));
        }
        // Only a summary operator works on states of a family.
        let names_family = entry.sketch.is_some() || entry.exact.is_some();
        if names_family && !works_on_summary_states(entry.operator) {
            return Err(AnalyticalCostError::FamilyOnOperatorWithoutStates(key()));
        }
        // One entry per operator and family.
        let same_family = |earlier: &QueryTimeSpeedup| {
            earlier.exact == entry.exact
                && match (&earlier.sketch, &entry.sketch) {
                    (Some(a), Some(b)) => discriminant(a) == discriminant(b),
                    (a, b) => a.is_none() && b.is_none(),
                }
        };
        let listed_before = table.query_time_speedups[..position]
            .iter()
            .any(|earlier| earlier.operator == entry.operator && same_family(earlier));
        if listed_before {
            return Err(AnalyticalCostError::DuplicateOperatorCost(key()));
        }
    }
    let check = |name, value: f64| match value.is_finite() && value >= 0.0 {
        true => Ok(()),
        false => Err(AnalyticalCostError::InvalidCalibration(name, value)),
    };
    for (name, value) in [
        (
            "measured_operation_costs.ns_per_evaluation",
            table.ns_per_evaluation,
        ),
        (
            "measured_operation_costs.ns_per_evaluation_step",
            table.ns_per_evaluation_step,
        ),
        (
            "measured_operation_costs.ns_per_ingested_sample",
            table.ns_per_ingested_sample,
        ),
        (
            "measured_operation_costs.refresh_io_wait.ns_per_refresh",
            table.refresh_io_wait.ns_per_refresh,
        ),
        (
            "measured_operation_costs.refresh_io_wait.ns_per_state_emitted",
            table.refresh_io_wait.ns_per_state_emitted,
        ),
    ] {
        check(name, value)?;
    }
    for (index, entry) in table.operators.iter().enumerate() {
        check("measured_operation_costs.ns_per_unit", entry.ns_per_unit)?;
        check(
            "measured_operation_costs.ns_per_series",
            entry.ns_per_series,
        )?;
        check(
            "measured_operation_costs.ns_per_invocation",
            entry.ns_per_invocation,
        )?;
        check(
            "measured_operation_costs.ns_per_state_emitted",
            entry.ns_per_state_emitted,
        )?;
        if let Some(bytes) = entry.memory_bytes_per_state {
            check("measured_operation_costs.memory_bytes_per_state", bytes)?;
        }
        if let Some(bytes) = entry.stored_bytes_per_state {
            check("measured_operation_costs.stored_bytes_per_state", bytes)?;
        }
        if let Some(read) = &entry.repeated_read {
            check(
                "measured_operation_costs.repeated_read.ns_per_new_unit",
                read.ns_per_new_unit,
            )?;
            check(
                "measured_operation_costs.repeated_read.ns_per_new_label",
                read.ns_per_new_label,
            )?;
        }
        if let Some(read) = &entry.filtered_read {
            for ns in [
                read.ns_per_series,
                read.ns_per_kept_series,
                read.ns_per_kept_unit,
                read.ns_per_kept_unit_on_one_thread,
            ] {
                check("measured_operation_costs.filtered_read", ns)?;
            }
        }
        check_raw_read(table, entry)?;
        let families = [
            entry.sketch.is_some(),
            entry.exact.is_some(),
            entry.measure.is_some(),
            !entry.measures.is_empty(),
        ];
        let key = || {
            format!(
                "{:?} at {} on {}",
                entry.operator,
                entry.phase.map_or("both phases", ExecutionTiming::as_str),
                match (&entry.sketch, &entry.exact, &entry.measure) {
                    (Some(sketch), _, _) => format!("{sketch:?}"),
                    (_, Some(exact), _) => format!("{exact:?}"),
                    (_, _, Some(measure)) => measure.clone(),
                    _ if !entry.measures.is_empty() => entry.measures.join("+"),
                    _ => "no family".to_string(),
                }
            )
        };
        if families.iter().filter(|set| **set).count() > 1 {
            return Err(AnalyticalCostError::AmbiguousOperatorCost(key()));
        }
        if entry.stored_bytes_per_state.is_some() && entry.sketch.is_none() && entry.exact.is_none()
        {
            return Err(AnalyticalCostError::StoredBytesWithoutState(key()));
        }
        if table.operators[..index].iter().any(|earlier| {
            earlier.operator == entry.operator
                && earlier.phase == entry.phase
                && earlier.sketch == entry.sketch
                && earlier.exact == entry.exact
                && earlier.measure == entry.measure
                && earlier.measures == entry.measures
                && earlier.repeated_read.is_some() == entry.repeated_read.is_some()
                && earlier.filtered_read.is_some() == entry.filtered_read.is_some()
                && (earlier.measured_series_count == entry.measured_series_count
                    || (entry.repeated_read.is_some()
                        && earlier.measured_series_count.is_none()
                            != entry.measured_series_count.is_none()))
        }) {
            return Err(AnalyticalCostError::DuplicateOperatorCost(key()));
        }
    }
    Ok(())
}

/// Whether `operator` is a summary operator, which works on states of a family.
fn works_on_summary_states(operator: OperatorKind) -> bool {
    matches!(
        operator,
        OperatorKind::SummaryAgg
            | OperatorKind::SummaryEstimate
            | OperatorKind::FinalizeExactAccumulator
            | OperatorKind::MaintainPopulation
            | OperatorKind::EvaluatePopulation
            | OperatorKind::SummaryMerge
            | OperatorKind::SummaryTumblingWindowChain
            | OperatorKind::SummaryMergeWindows
            | OperatorKind::SummarySubtract
            | OperatorKind::SummaryDelete
            | OperatorKind::SummaryJoin
    )
}

/// Whether `entry` of `table`, when it costs a read of raw rows, says all it has to
/// and nothing that is not read.
fn check_raw_read(
    table: &MeasuredOperationCosts,
    entry: &OperatorCost,
) -> Result<(), AnalyticalCostError> {
    let of_read = |entry: &OperatorCost| match (&entry.repeated_read, &entry.filtered_read) {
        (Some(read), _) => Some((read.slice_ms, read.speedup)),
        (None, Some(read)) => Some((read.slice_ms, read.speedup)),
        (None, None) => None,
    };
    let Some((slice_ms, speedup)) = of_read(entry) else {
        return Ok(());
    };
    let filtered = entry.filtered_read.is_some();
    let names_a_family = entry.sketch.is_some()
        || entry.exact.is_some()
        || entry.measure.is_some()
        || !entry.measures.is_empty();
    let has_unread_cost_term = !is_zero_f64(&entry.ns_per_series)
        || !is_zero_f64(&entry.ns_per_state_emitted)
        || entry.memory_bytes_per_state.is_some()
        || entry.stored_bytes_per_state.is_some()
        || (filtered
            && !(is_zero_f64(&entry.ns_per_unit) && is_zero_f64(&entry.ns_per_invocation)));
    let wrong = if filtered && entry.repeated_read.is_some() {
        "an entry has both repeated_read and filtered_read"
    } else if entry.operator != OperatorKind::Scan
        || entry.phase != Some(ExecutionTiming::QueryTime)
        || names_a_family
    {
        "repeated_read and filtered_read are for a query-time Scan without a family"
    } else if !(speedup.is_finite() && speedup >= 1.0) {
        "the speedup of repeated_read and filtered_read must be at least 1"
    } else if slice_ms == 0 {
        "the slice_ms of repeated_read and filtered_read must be greater than zero"
    } else if table
        .operators
        .iter()
        .filter_map(of_read)
        .any(|(other_ms, _)| other_ms != slice_ms)
    {
        "entries for reading raw rows have different slice_ms"
    } else if has_unread_cost_term && filtered {
        "an entry with filtered_read has another cost, which would not be read"
    } else if has_unread_cost_term {
        "an entry with repeated_read has a cost other than ns_per_unit and \
         ns_per_invocation, which would not be read"
    } else if filtered && entry.measured_series_count.is_some() {
        "an entry with filtered_read has a measured_series_count, which would not be read"
    } else {
        return Ok(());
    };
    Err(AnalyticalCostError::InvalidRawReadCost(wrong))
}

/// Which costs one node's CPU operations came from. A node is one operator
/// node of the candidate's physical plan DAG (`PhysicalASAPDAG`), keyed by
/// its `PhysicalASAPNodeId` in [`PlanCost::per_node`]; not a machine.
///
/// [`PlanCost::per_node`]: crate::PlanCost::per_node
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum NodeCostSource {
    /// Plan selection's formulas (`analytical_cost` and the sketch shapes),
    /// scaled by the calibration factor when the table has entries.
    Analytical,
    /// The table's entry for its operator, phase and family, or two
    /// entries interpolated.
    Measured,
}
