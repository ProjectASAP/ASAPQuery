//! Test 4 of #975 decision 6: the error the planner predicts for a summary
//! is the error the executor's kernels make.
//!
//! The planner picks a summary and its parameters θ from two facts:
//!
//! - **A, the theory** (`asap-types` and `asap-accuracy`): the capability
//!   table says which statistics a summary answers and what a merge does to
//!   the error ([`SummaryTypeCapability`], whose sketch rows are
//!   `asap_sketchlib`'s), and [`theoretical_guarantee`] gives the error
//!   bound ε, its metric and its failure probability δ for one θ.
//! - **C, the implementation** (`asap-executor`): the summary kernels,
//!   built by the factory, which wrap `asap_sketchlib`.
//!
//! For every summary and readout the executor declares
//! ([`supported_summary_families`]) and each θ checked, this test builds
//! the kernel over seeded data, reads the statistic and measures its error
//! in the guarantee's metric. It does so as one state, and as the merge of
//! 2 and 4 states where the capability table allows a merge with a
//! guarantee (`MergedError::AsIfBuiltOverUnion` or `Exact`). The copies see
//! different data, so a merge that drops a copy shows: the trial's data,
//! sorted, is cut into parts of unequal size (1 : 2 : … : copies), so each
//! copy holds one range of values or of item names; under a `MayOverlap`
//! merge rule each copy also takes the next copy's part, so the copies
//! share rows.
//!
//! Each trial draws new data from its own seed and checks one value (one
//! quantile level, one row of a top-k, ...), so trials are independent and
//! each misses with probability at most δ if A is right. A case fails when
//! its count of misses is too large for δ: when `P(Binomial(trials, δ) ≥
//! misses)` is below [`SIGNIFICANCE`]. With δ = 0 (DDSketch over values of
//! one sign, UnivMon's total) one miss fails.
//!
//! Power: at δ = 0.01, 1,000 trials fail a kernel whose true miss rate is
//! 3δ with probability 0.95 (2δ: 0.36), 200 trials with probability 0.15
//! (5δ: 0.67), and 100 trials 0.08 (5δ: 0.38). Multiple testing: each check fails a correct kernel with
//! probability below 1e-3 (the misses are discrete, so the real level is
//! lower); summed over the default set's checks the chance of any false
//! failure is about 0.9%, and over the sweep's about 13%. The seeds are
//! fixed, so a result never flakes: it changes only when the code does.
//!
//! Run with `--nocapture` to print the observed miss rate of each case
//! against δ. The default set checks the smallest listed θ of each
//! summary, the one with the largest error, except the Count Sketch top-k
//! (about 1 ms per update in a debug build); the ignored
//! [`every_listed_parameter_stays_within_its_predicted_error`] checks every
//! listed θ small enough to build (run it with `--release`).

use asap_accuracy::theoretical_guarantee;
use asap_executor::factory::{create_planner_accumulator, AccumulatorUpdater};
use asap_executor::summary_kernels::datasketches_kll::DatasketchesKLLAccumulator;
use asap_executor::summary_kernels::weighted_frequency::WeightedFrequency;
use asap_executor::supported_summary_families;
use asap_executor::values::Value;
use asap_executor::AggregateCore;
use asap_sketchlib::Kll;
use asap_types::accuracy::{
    AccuracyGuarantee, AccuracyMetric, AccuracyScope, BoundExpr, NormScale, ProbabilityExpr,
};
use asap_types::ir::scalar::ColumnRef;
use asap_types::ir::schema::FieldDataType;
use asap_types::stages::ValueSign;
use asap_types::summary_type::{
    parameter_list, MergeInputRule, MergedError, Readout, SketchAlgorithm, SketchParams,
    SketchStatistic, StatisticKind, SummaryInputExpr, SummaryTypeCapability, SummaryUpdate,
};
use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

/// The failure probability the planner asks of a guarantee: the one every
/// listed θ is checked at (`parameter_list`). A θ whose structure fixes a
/// smaller one (a Count-Min's depth) is checked at its own.
const FAILURE_PROBABILITY: f64 = 0.01;
/// The copy counts: one state, and the merge of 2 and 4.
const COPY_COUNTS: [usize; 3] = [1, 2, 4];
/// Trials per case and copy count of a quantile or an HLL distinct count,
/// whose states are cheap to build: at δ = 0.01, 10 expected misses, and 22
/// or more fail.
const TRIALS: u64 = 1_000;
/// Trials of a total, an L2 norm (UnivMon's and Count-Min's rows are slower
/// to update) and a KMV distinct count (a KMV update scans the hashes it
/// keeps, so filling a state costs O(k²)): at δ = 0.01, 2 expected misses,
/// and 9 or more fail.
const SLOWER_TRIALS: u64 = 200;
/// Trials of a top-k. A heap state rescores its entries on every update,
/// about a millisecond per update for a 47-row Count Sketch in a debug
/// build, so a top-k runs fewer trials, over smaller data: at δ = 0.01,
/// 1 expected miss, and 6 or more fail.
const TOP_K_TRIALS: u64 = 100;
/// Trials of the negative controls, whose kernels miss in most trials.
const CONTROL_TRIALS: u64 = 50;
/// A case fails when its misses are this unlikely under δ.
const SIGNIFICANCE: f64 = 1e-3;
/// Quantile levels, one per trial in turn.
const QUANTILE_LEVELS: [f64; 7] = [0.01, 0.1, 0.25, 0.5, 0.75, 0.9, 0.99];
/// The largest top-k read; a smaller heap reads its capacity.
const TOP_K: usize = 10;
/// Values per trial of a quantile.
const QUANTILE_VALUES: usize = 2_000;
/// Updates per trial of a total or an L2 norm, and the distinct items they
/// draw from, item `j` with weight `1 / (j + 1)^1.1`.
const FREQUENCY_UPDATES: usize = 1_000;
const FREQUENCY_ITEMS: usize = 250;
/// The same for a top-k.
const TOP_K_UPDATES: usize = 400;
const TOP_K_ITEMS: usize = 1_000;
/// The most updates a trial of a larger θ takes; for a top-k fewer, as a
/// heap state rescores its entries on every update.
const MAX_UPDATES: usize = 100_000;
const MAX_TOP_K_UPDATES: usize = 5_000;
/// The largest state built: θs with more counters are skipped.
const MAX_COUNTERS: u64 = 2_000_000;
/// The largest KMV `k` the sweep builds: a KMV update scans the retained
/// hashes for a duplicate (`asap_sketchlib`'s `KMV::update_with_hash`), so
/// filling a state of `k` costs O(k²): hours for the two largest listed
/// `k`s (26,656 and 106,263) over 200 trials, even in a release build.
const MAX_KMV_K: u32 = 5_000;

/// A summary, θ and readout the planner can choose, with A's prediction.
#[derive(Debug, Clone)]
struct Case {
    algorithm: SketchAlgorithm,
    parameters: SketchParams,
    readout: StatisticKind,
    /// A's guarantee for one state.
    guarantee: AccuracyGuarantee,
    /// The distinct items of a distinct-count workload, declared to the
    /// planner as the source's bound (HLL's guarantee needs it).
    distinct_items: Option<u64>,
    /// The values of a quantile workload.
    values: Values,
}

/// The values a quantile workload draws, each of one sign, as DDSketch's
/// guarantee needs, and with repeated values.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Values {
    /// Log-normal values, spanning about four orders of magnitude.
    Positive,
    /// The same, a tenth of them exactly 0 (DDSketch's zero bucket);
    /// non-negative.
    WithZeros,
    /// The positive values negated; non-positive.
    Negative,
}

impl Values {
    /// The sign the planner is told the state's values have.
    fn sign(self) -> ValueSign {
        match self {
            Values::Positive | Values::WithZeros => ValueSign::NonNegative,
            Values::Negative => ValueSign::NonPositive,
        }
    }
}

impl Case {
    fn bound(&self) -> f64 {
        self.guarantee
            .spec
            .error
            .evaluate()
            .expect("a checked guarantee has a bound")
    }
    fn failure_probability(&self) -> f64 {
        self.guarantee
            .spec
            .failure_probability
            .evaluate()
            .expect("a checked guarantee has a failure probability")
    }
    fn metric(&self) -> AccuracyMetric {
        self.guarantee.spec.accuracy_metric
    }
}

/// SplitMix64: a tiny deterministic generator, so a failure reproduces.
struct Rng(u64);

impl Rng {
    fn new(seed: u64) -> Self {
        let mut rng = Rng(seed);
        rng.next();
        rng
    }
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }
    /// Uniform in (0, 1].
    fn unit(&mut self) -> f64 {
        ((self.next() >> 11) as f64 + 1.0) / (1u64 << 53) as f64
    }
    /// A standard normal draw (Box–Muller).
    fn normal(&mut self) -> f64 {
        let (u, v) = (self.unit(), self.unit());
        (-2.0 * u.ln()).sqrt() * (std::f64::consts::TAU * v).cos()
    }
}

/// One update of a summary: a value (a quantile sketch) or an item counted
/// once (a frequency or distinct-count sketch).
#[derive(Debug, Clone)]
enum Update {
    Value(f64),
    Item(Arc<str>),
}

/// The update the planner gives a build of `algorithm`, as in test 2.
fn update_of(algorithm: SketchAlgorithm) -> SummaryUpdate {
    use SketchAlgorithm as A;
    let item = || SummaryInputExpr::Column(ColumnRef::Named("item".into()));
    match algorithm {
        A::CountMinSketch | A::CountMinSketchWithHeap | A::CountSketchWithHeap | A::UnivMon => {
            SummaryUpdate {
                item: Some(item()),
                weight: SummaryInputExpr::Constant(1.0),
            }
        }
        A::HLL | A::KMV => SummaryUpdate::column(ColumnRef::Named("item".into())),
        A::KLL | A::DDSketch => SummaryUpdate::column(ColumnRef::Named("value".into())),
        other => panic!("declared summary {other:?} has no update here: add one"),
    }
}

/// The data of one trial of `case`, drawn from `rng`:
/// - a quantile: values of `case.values`, a fifth of them repeating an
///   earlier value;
/// - a distinct count: `case.distinct_items` items, each seen 1 to 3 times,
///   in a shuffled order;
/// - a total, an L2 norm or a top-k: items drawn from a skewed universe.
///
/// [`workload_size`] says how many.
///
/// Item names carry the trial's seed, so each trial hashes new items: the
/// kernels' hashes are fixed, and the guarantees assume random ones.
fn trial_data(case: &Case, rng: &mut Rng) -> Vec<Update> {
    let tag = rng.next();
    match case.readout {
        StatisticKind::Quantile => {
            let mut values: Vec<f64> = Vec::with_capacity(workload_size(case).0);
            for _ in 0..workload_size(case).0 {
                let value = if !values.is_empty() && rng.next().is_multiple_of(5) {
                    values[(rng.next() % values.len() as u64) as usize]
                } else if case.values == Values::WithZeros && rng.next().is_multiple_of(10) {
                    0.0
                } else {
                    (3.0 + 1.5 * rng.normal()).exp()
                };
                values.push(value);
            }
            if case.values == Values::Negative {
                values.iter_mut().for_each(|value| *value = -*value);
            }
            values.into_iter().map(Update::Value).collect()
        }
        StatisticKind::Distinct => {
            let distinct = case.distinct_items.expect("a distinct workload's size");
            let mut updates: Vec<Update> = (0..distinct)
                .flat_map(|j| {
                    let item: Arc<str> = format!("{tag:x}-{j}").into();
                    let seen = 1 + (rng.next() % 3) as usize;
                    std::iter::repeat_n(Update::Item(item), seen)
                })
                .collect();
            for i in (1..updates.len()).rev() {
                updates.swap(i, (rng.next() % (i as u64 + 1)) as usize);
            }
            updates
        }
        _ => {
            let (updates, items) = workload_size(case);
            let names: Vec<Arc<str>> = (0..items).map(|j| format!("{tag:x}-{j}").into()).collect();
            let mut cumulative = Vec::with_capacity(items);
            let mut total = 0.0;
            for j in 0..items {
                total += 1.0 / ((j + 1) as f64).powf(1.1);
                cumulative.push(total);
            }
            (0..updates)
                .map(|_| {
                    let draw = rng.unit() * total;
                    let j = cumulative.partition_point(|c| *c < draw).min(items - 1);
                    Update::Item(names[j].clone())
                })
                .collect()
        }
    }
}

/// The updates of one trial of `case`, and the distinct items a frequency
/// workload draws them from. The smallest θs take the base sizes
/// ([`QUANTILE_VALUES`], [`FREQUENCY_UPDATES`] from [`FREQUENCY_ITEMS`],
/// [`TOP_K_UPDATES`] from [`TOP_K_ITEMS`]). A larger θ takes more, up to
/// [`MAX_UPDATES`] ([`MAX_TOP_K_UPDATES`] for a top-k), so its state is
/// still not exact: a KLL 20k values, a frequency sketch as many updates
/// as columns (a top-k ten times as many, so its items collide), the items
/// in the same ratio.
fn workload_size(case: &Case) -> (usize, usize) {
    let scaled = |base: usize, size: u32, max: usize| (size as usize).clamp(base, max.max(base));
    match (case.readout, &case.parameters) {
        (StatisticKind::Quantile, SketchParams::Kll { k }) => (
            scaled(QUANTILE_VALUES, k.saturating_mul(20), MAX_UPDATES),
            0,
        ),
        (StatisticKind::Quantile, _) => (QUANTILE_VALUES, 0),
        (readout, parameters) => {
            let columns = match parameters {
                SketchParams::Cms { width, .. }
                | SketchParams::CmsWithHeap { width, .. }
                | SketchParams::CountSketchWithHeap { width, .. } => *width,
                SketchParams::UnivMon { sketch_cols, .. } => *sketch_cols,
                _ => 0,
            };
            let (updates, items, max, per_column) = match readout {
                StatisticKind::TopK => (TOP_K_UPDATES, TOP_K_ITEMS, MAX_TOP_K_UPDATES, 10),
                _ => (FREQUENCY_UPDATES, FREQUENCY_ITEMS, MAX_UPDATES, 1),
            };
            let scaled_updates = scaled(updates, columns.saturating_mul(per_column), max);
            (scaled_updates, items * scaled_updates / updates)
        }
    }
}

/// `updates` applied to a new state of `case`'s summary, built by the
/// executor's factory. A KLL is the kernel's state restored from a library
/// KLL seeded with `seed` and updated as the kernel updates it: the
/// factory's KLL seeds its compaction coin from the thread's RNG
/// (`Kll::with_k`), which would make the trials irreproducible.
fn build(case: &Case, updates: &[&Update], seed: u64) -> Box<dyn AggregateCore> {
    if let SketchParams::Kll { k } = case.parameters {
        let k = i32::try_from(k).expect("a listed k fits an i32");
        let mut kll = Kll::with_k_and_seed(k, seed);
        for update in updates {
            let Update::Value(value) = update else {
                panic!("{case:?}: a KLL takes values");
            };
            kll.update(value);
        }
        return Box::new(
            DatasketchesKLLAccumulator::restore_from_disk(kll)
                .unwrap_or_else(|error| panic!("{case:?}: {error}")),
        );
    }
    let family = FieldDataType::Sketch(case.algorithm);
    let mut updater: Box<dyn AccumulatorUpdater> =
        create_planner_accumulator(&family, Some(&case.parameters), &update_of(case.algorithm))
            .unwrap_or_else(|error| panic!("{case:?}: {error}"));
    for update in updates {
        let applied = match update {
            Update::Value(value) => updater.update_single(*value, 0),
            Update::Item(item) if updater.is_keyed() => {
                updater.update_keyed(&[item.to_string()], 1.0, 0)
            }
            Update::Item(item) => updater.update_value(&Value::Utf8(item.clone()), 0),
        };
        applied.unwrap_or_else(|error| panic!("{case:?}: {error}"));
    }
    updater.into_accumulator()
}

/// How two states are merged: the kernels' merge, or a broken one for the
/// negative control.
type Merge = fn(&dyn AggregateCore, &dyn AggregateCore) -> Box<dyn AggregateCore>;

/// The kernels' merge.
fn merge_kernels(left: &dyn AggregateCore, right: &dyn AggregateCore) -> Box<dyn AggregateCore> {
    left.merge_with(right)
        .unwrap_or_else(|error| panic!("merge: {error}"))
}

/// A broken merge that keeps only its left input.
fn keep_first(left: &dyn AggregateCore, _: &dyn AggregateCore) -> Box<dyn AggregateCore> {
    left.clone_boxed_core()
}

/// The state of `case` over `updates` as `copies` states joined by
/// `merge`. One copy reads the updates in their drawn order. Several copies
/// each take one part of the updates sorted (values by value, items by
/// name), part `i` of size proportional to `i + 1`, so the copies differ in
/// size and in what they hold; under a `MayOverlap` merge rule each copy
/// also takes the next copy's part, so the copies share rows. Each copy's
/// KLL coin is seeded from `seed` and the copy's index.
fn build_as_copies(
    case: &Case,
    updates: &[Update],
    copies: usize,
    rule: Option<MergeInputRule>,
    seed: u64,
    merge: Merge,
) -> Box<dyn AggregateCore> {
    if copies == 1 {
        return build(case, &updates.iter().collect::<Vec<_>>(), seed);
    }
    let mut sorted: Vec<&Update> = updates.iter().collect();
    sorted.sort_by(|a, b| match (a, b) {
        (Update::Value(a), Update::Value(b)) => a.total_cmp(b),
        (Update::Item(a), Update::Item(b)) => a.cmp(b),
        _ => panic!("{case:?}: one kind of update per trial"),
    });
    let shares: usize = (1..=copies).sum();
    let mut parts: Vec<&[&Update]> = Vec::with_capacity(copies);
    let mut start = 0;
    for i in 0..copies {
        let end = if i + 1 == copies {
            sorted.len()
        } else {
            start + sorted.len() * (i + 1) / shares
        };
        parts.push(&sorted[start..end]);
        start = end;
    }
    let states: Vec<Box<dyn AggregateCore>> = (0..copies)
        .map(|i| {
            let mut rows: Vec<&Update> = parts[i].to_vec();
            if rule == Some(MergeInputRule::MayOverlap) {
                rows.extend_from_slice(parts[(i + 1) % copies]);
            }
            build(case, &rows, seed.wrapping_add(i as u64 + 1))
        })
        .collect();
    let mut states = states.into_iter();
    let first = states.next().expect("one copy at least");
    states.fold(first, |merged, next| merge(merged.as_ref(), next.as_ref()))
}

/// The exact answers a trial's data gives.
struct Truth {
    sorted_values: Vec<f64>,
    frequencies: HashMap<Arc<str>, f64>,
}

impl Truth {
    fn of(updates: &[Update]) -> Self {
        let mut sorted_values = Vec::new();
        let mut frequencies: HashMap<Arc<str>, f64> = HashMap::new();
        for update in updates {
            match update {
                Update::Value(value) => sorted_values.push(*value),
                Update::Item(item) => *frequencies.entry(item.clone()).or_default() += 1.0,
            }
        }
        sorted_values.sort_by(f64::total_cmp);
        Truth {
            sorted_values,
            frequencies,
        }
    }
    fn l1(&self) -> f64 {
        self.frequencies.values().sum()
    }
    fn l2(&self) -> f64 {
        self.frequencies.values().map(|f| f * f).sum::<f64>().sqrt()
    }
    /// The quantile at `q` as PromQL's `quantile_over_time` and SQL's
    /// `percentile_cont` define it: the order statistics at ranks
    /// ⌊q (n − 1)⌋ and ⌈q (n − 1)⌉, interpolated.
    fn interpolated_quantile(&self, q: f64) -> f64 {
        let values = &self.sorted_values;
        let position = q * (values.len() - 1) as f64;
        let (low, high) = (position.floor() as usize, position.ceil() as usize);
        values[low] + (position - low as f64) * (values[high] - values[low])
    }
    /// How far `estimate`'s normalized rank is from `q`: the values below
    /// it and the values at most it bound its rank, so a tie or a value
    /// between two order statistics is not counted against it.
    fn rank_error(&self, estimate: f64, q: f64) -> f64 {
        let n = self.sorted_values.len() as f64;
        let below = self.sorted_values.partition_point(|v| *v < estimate) as f64 / n;
        let at_most = self.sorted_values.partition_point(|v| *v <= estimate) as f64 / n;
        (below - q).max(q - at_most).max(0.0)
    }
}

/// `|estimate − exact|` in `metric`'s units: relative to `exact`, or in
/// multiples of the stream's L1 or L2 norm.
fn error_in(metric: AccuracyMetric, estimate: f64, exact: f64, truth: &Truth) -> f64 {
    let difference = (estimate - exact).abs();
    match metric {
        // A relative error of an exact 0 is 0 only for an estimate of 0.
        AccuracyMetric::Relative if exact == 0.0 => match difference {
            0.0 => 0.0,
            _ => f64::INFINITY,
        },
        AccuracyMetric::Relative => difference / exact.abs(),
        AccuracyMetric::Absolute { scale: None } => difference,
        AccuracyMetric::Absolute {
            scale: Some(NormScale::StreamL1),
        } => difference / truth.l1(),
        AccuracyMetric::Absolute {
            scale: Some(NormScale::StreamL2),
        } => difference / truth.l2(),
        other => panic!("no measure of {other:?} for a value"),
    }
}

/// The error of the one value trial `trial` checks, read from `state`, in
/// the guarantee's metric: a quantile at the trial's level, a top-k's rows
/// in turn, or the summary's one value.
fn measured_error(case: &Case, state: &dyn AggregateCore, truth: &Truth, trial: u64) -> f64 {
    let metric = case.metric();
    let estimate = |statistic: SketchStatistic| {
        state
            .estimate(&statistic)
            .unwrap_or_else(|error| panic!("{case:?}: {error}"))
    };
    match case.readout {
        StatisticKind::Quantile => {
            let q = QUANTILE_LEVELS[trial as usize % QUANTILE_LEVELS.len()];
            let found = estimate(SketchStatistic::Quantile { q });
            match metric {
                AccuracyMetric::Rank => truth.rank_error(found, q),
                _ => error_in(metric, found, truth.interpolated_quantile(q), truth),
            }
        }
        StatisticKind::Total => {
            let found = estimate(SketchStatistic::PointCount {
                key: ColumnRef::SampleValue,
                value: None,
            });
            error_in(metric, found, truth.l1(), truth)
        }
        StatisticKind::Distinct => {
            let found = estimate(SketchStatistic::Cardinality);
            error_in(metric, found, truth.frequencies.len() as f64, truth)
        }
        StatisticKind::FrequencyL2 => {
            let found = estimate(SketchStatistic::FrequencyL2);
            error_in(metric, found, truth.l2(), truth)
        }
        StatisticKind::TopK => {
            // The keyed evaluation reads a top-k from the heap's entries.
            // The checked row is one the heap chose from the data, which is
            // stricter than A's bound, stated for a fixed item: a row whose
            // estimate is too high is more likely to be chosen.
            let heap = state
                .as_any()
                .downcast_ref::<WeightedFrequency>()
                .expect("a top-k summary is a weighted-frequency state");
            let rows = heap.rows(top_k(&case.parameters));
            let row = &rows[trial as usize % rows.len()];
            let (Some(Value::Utf8(item)), Some(Value::Float64(found))) = (row.first(), row.last())
            else {
                panic!("{case:?}: top-k row {row:?}");
            };
            let exact = truth.frequencies.get(item).copied().unwrap_or(0.0);
            error_in(metric, *found, exact, truth)
        }
        other => panic!("no measure of {other:?}: add one"),
    }
}

/// The top-k a heap of θ reads: [`TOP_K`], or the heap's capacity.
fn top_k(parameters: &SketchParams) -> usize {
    match parameters {
        SketchParams::CmsWithHeap { heap_size, .. }
        | SketchParams::CountSketchWithHeap { heap_size, .. } => (*heap_size as usize).min(TOP_K),
        _ => TOP_K,
    }
}

/// `P(Binomial(n, p) ≥ k)`, summed in log space.
fn binomial_upper_tail(n: u64, p: f64, k: u64) -> f64 {
    if k == 0 {
        return 1.0;
    }
    if p <= 0.0 || k > n {
        return 0.0;
    }
    if p >= 1.0 {
        return 1.0;
    }
    let (ln_p, ln_q) = (p.ln(), (-p).ln_1p());
    let mut ln_choose = 0.0;
    let mut tail = 0.0;
    for i in 0..=n {
        if i > 0 {
            ln_choose += ((n - i + 1) as f64).ln() - (i as f64).ln();
        }
        if i >= k {
            tail += (ln_choose + i as f64 * ln_p + (n - i) as f64 * ln_q).exp();
        }
    }
    tail.min(1.0)
}

/// What one case and copy count measured.
struct Outcome {
    copies: usize,
    trials: u64,
    misses: u64,
    /// The largest measured error over the bound.
    worst_ratio: f64,
    /// `P(Binomial(trials, δ) ≥ misses)`.
    p_value: f64,
    /// The first miss: trial, error.
    first_miss: Option<(u64, f64)>,
}

/// The copy counts `case` is checked with: 1, and 2 and 4 when the
/// capability table allows a merge whose readout keeps a guarantee.
fn copy_counts(case: &Case) -> Vec<usize> {
    let family = FieldDataType::Sketch(case.algorithm);
    let merged_error = SummaryTypeCapability::readout_capabilities(&family)
        .into_iter()
        .find(|readout| readout.readout == Readout::Statistic(case.readout))
        .map(|readout| readout.merged_error);
    let merges = SummaryTypeCapability::of(&family).merge_inputs.is_some()
        && matches!(
            merged_error,
            Some(MergedError::AsIfBuiltOverUnion | MergedError::Exact)
        );
    COPY_COUNTS
        .into_iter()
        .filter(|copies| *copies == 1 || merges)
        .collect()
}

/// The trials `case` runs with each copy count.
fn trials(case: &Case) -> u64 {
    match case.readout {
        StatisticKind::TopK => TOP_K_TRIALS,
        StatisticKind::Total | StatisticKind::FrequencyL2 => SLOWER_TRIALS,
        _ if case.algorithm == SketchAlgorithm::KMV => SLOWER_TRIALS,
        _ => TRIALS,
    }
}

/// Runs `trials` trials of `case` with each of `copy_counts`, the copies
/// joined by `merge`. Trial `t` draws its data, and seeds its KLL coins,
/// from `case_seed` and `t`.
fn run(
    case: &Case,
    case_seed: u64,
    trials: u64,
    copy_counts: &[usize],
    merge: Merge,
) -> Vec<Outcome> {
    let rule = SummaryTypeCapability::of(&FieldDataType::Sketch(case.algorithm)).merge_inputs;
    let (bound, delta) = (case.bound(), case.failure_probability());
    // Rounding: an error within 1e-9 of the bound (relative) is no miss.
    let tolerance = bound * 1e-9 + 1e-12;
    copy_counts
        .iter()
        .map(|&copies| {
            let mut outcome = Outcome {
                copies,
                trials,
                misses: 0,
                worst_ratio: 0.0,
                p_value: 1.0,
                first_miss: None,
            };
            for trial in 0..trials {
                let trial_seed = case_seed ^ trial.wrapping_mul(0xA24B_AED4_963E_E407);
                let mut rng = Rng::new(trial_seed);
                let updates = trial_data(case, &mut rng);
                let truth = Truth::of(&updates);
                let state = build_as_copies(case, &updates, copies, rule, rng.next(), merge);
                let error = measured_error(case, state.as_ref(), &truth, trial);
                let ratio = if bound > 0.0 {
                    error / bound
                } else if error > tolerance {
                    f64::INFINITY
                } else {
                    0.0
                };
                outcome.worst_ratio = outcome.worst_ratio.max(ratio);
                if error.is_nan() || error > bound + tolerance {
                    outcome.misses += 1;
                    outcome.first_miss.get_or_insert((trial, error));
                }
            }
            outcome.p_value = binomial_upper_tail(trials, delta, outcome.misses);
            outcome
        })
        .collect()
}

/// The distinct items a distinct-count workload of `parameters` has:
/// 2k for KMV (past `k`, where it estimates), `m/8` for HLL (inside
/// classic HLL's certified range, at most `m/2`). `None` for another
/// readout.
fn distinct_items(parameters: &SketchParams, readout: StatisticKind) -> Option<u64> {
    if readout != StatisticKind::Distinct {
        return None;
    }
    match parameters {
        SketchParams::Kmv { k } => Some(2 * u64::from(*k)),
        SketchParams::Hll { precision, .. } => Some((1u64 << precision) / 8),
        // UnivMon's distinct count has no guarantee; a workload still
        // needs a size for the prediction to be asked.
        _ => Some(4_096),
    }
}

/// The counters a state of θ holds, to skip θs too large to build here.
fn counters(parameters: &SketchParams) -> u64 {
    match parameters {
        SketchParams::Cms { width, depth }
        | SketchParams::CountSketch { width, depth }
        | SketchParams::CmsWithHeap { width, depth, .. }
        | SketchParams::CountSketchWithHeap { width, depth, .. } => {
            u64::from(*width) * u64::from(*depth)
        }
        SketchParams::UnivMon {
            sketch_rows,
            sketch_cols,
            layers,
            heap_size,
        } => {
            u64::from(*sketch_rows) * u64::from(*sketch_cols) * u64::from(*layers)
                + u64::from(*heap_size)
        }
        SketchParams::Kll { k } | SketchParams::Kmv { k } => u64::from(*k),
        SketchParams::Hll { precision, .. } => 1u64 << precision,
        _ => 0,
    }
}

/// Every declared (summary, readout) with the θs `parameters` picks from
/// its list: the cases with A's guarantee, and the triples A has no
/// guarantee for (reported, not checked).
fn cases(
    parameters: impl Fn(SketchAlgorithm) -> Vec<&'static SketchParams>,
) -> (Vec<Case>, Vec<String>) {
    let (mut checked, mut unpredicted) = (Vec::new(), Vec::new());
    for supported in supported_summary_families() {
        let algorithm = supported.summary_type;
        for &readout in &supported.readouts {
            // DDSketch is certified over values of one sign, a zero
            // included: each sign is checked.
            let value_shapes: &[Values] = match algorithm {
                SketchAlgorithm::DDSketch => {
                    &[Values::Positive, Values::WithZeros, Values::Negative]
                }
                _ => &[Values::Positive],
            };
            for (theta, &values) in parameters(algorithm)
                .into_iter()
                .flat_map(|theta| value_shapes.iter().map(move |values| (theta, values)))
            {
                let distinct_items = distinct_items(theta, readout);
                let statistic = match readout {
                    StatisticKind::Total => SketchStatistic::PointCount {
                        key: ColumnRef::SampleValue,
                        value: None,
                    },
                    StatisticKind::Quantile => SketchStatistic::Quantile { q: 0.5 },
                    StatisticKind::Distinct => SketchStatistic::Cardinality,
                    StatisticKind::FrequencyL2 => SketchStatistic::FrequencyL2,
                    StatisticKind::FrequencyEntropy => SketchStatistic::FrequencyEntropy,
                    StatisticKind::TopK => SketchStatistic::TopK { k: top_k(theta) },
                    other => panic!("declared readout {other:?} has no statistic here: add one"),
                };
                // The facts a planner would pass: the values' sign and the
                // source's distinct bound.
                match theoretical_guarantee(
                    &FieldDataType::Sketch(algorithm),
                    theta,
                    &statistic,
                    FAILURE_PROBABILITY,
                    Some(values.sign()),
                    distinct_items,
                ) {
                    Some(guarantee) => {
                        // One checked value per trial needs a per-value
                        // guarantee.
                        assert_eq!(
                            guarantee.spec.accuracy_scope,
                            AccuracyScope::PerValue,
                            "{algorithm:?} {readout:?} {theta:?}"
                        );
                        checked.push(Case {
                            algorithm,
                            parameters: theta.clone(),
                            readout,
                            guarantee,
                            distinct_items,
                            values,
                        });
                    }
                    None => unpredicted.push(format!("{algorithm:?} {readout:?} {theta:?}")),
                }
            }
        }
    }
    (checked, unpredicted)
}

/// A case's outcomes, one per copy count, and the time it took.
type CaseResult = (Vec<Outcome>, Duration);

/// Runs `cases` on one thread per core, prints one line per case and copy
/// count, and returns the lines of the cases that failed. A case's seed
/// depends only on its position in `cases`, so the result does not depend
/// on the threads, but adding or removing a case reseeds the cases after
/// it.
fn check(cases: &[Case]) -> Vec<String> {
    let next = AtomicUsize::new(0);
    let results: Mutex<Vec<Option<CaseResult>>> =
        Mutex::new((0..cases.len()).map(|_| None).collect());
    let threads = std::thread::available_parallelism().map_or(1, |n| n.get());
    std::thread::scope(|scope| {
        for _ in 0..threads.min(cases.len()) {
            scope.spawn(|| loop {
                let index = next.fetch_add(1, Ordering::Relaxed);
                let Some(case) = cases.get(index) else {
                    break;
                };
                let seed = 0x0975_0004_u64.wrapping_mul(index as u64 + 1);
                let started = Instant::now();
                let outcomes = run(case, seed, trials(case), &copy_counts(case), merge_kernels);
                results.lock().expect("no thread panicked")[index] =
                    Some((outcomes, started.elapsed()));
            });
        }
    });
    let results = results.into_inner().expect("no thread panicked");
    let mut failures = Vec::new();
    println!(
        "{:<22} {:<12} {:<62} {:>6} {:>10} {:>9} {:>7} {:>9} {:>11} {:>8} {:>6}",
        "summary", "readout", "θ", "copies", "metric", "ε", "δ", "misses", "worst err/ε", "p", "s"
    );
    for (case, result) in cases.iter().zip(results) {
        let (outcomes, elapsed) = result.expect("every case ran");
        for outcome in outcomes {
            let line = format!(
                "{:<22} {:<12} {:<62} {:>6} {:>10} {:>9.3e} {:>7.1e} {:>4}/{:<4} {:>11.3} {:>8.1e} {:>6.1}",
                match case.values {
                    Values::Positive => format!("{:?}", case.algorithm),
                    values => format!("{:?} ({values:?})", case.algorithm),
                },
                format!("{:?}", case.readout),
                format!("{:?}", case.parameters),
                outcome.copies,
                metric_name(case.metric()),
                case.bound(),
                case.failure_probability(),
                outcome.misses,
                outcome.trials,
                outcome.worst_ratio,
                outcome.p_value,
                elapsed.as_secs_f64(),
            );
            println!("{line}");
            if outcome.p_value < SIGNIFICANCE {
                failures.push(format!(
                    "{line}; first miss (trial, error): {:?}",
                    outcome.first_miss
                ));
            }
        }
    }
    failures
}

fn metric_name(metric: AccuracyMetric) -> &'static str {
    match metric {
        AccuracyMetric::Relative => "relative",
        AccuracyMetric::Rank => "rank",
        AccuracyMetric::Absolute { scale: None } => "absolute",
        AccuracyMetric::Absolute {
            scale: Some(NormScale::StreamL1),
        } => "abs ×‖f‖₁",
        AccuracyMetric::Absolute {
            scale: Some(NormScale::StreamL2),
        } => "abs ×‖f‖₂",
        _ => "other",
    }
}

/// The smallest listed θ of `algorithm`: the largest predicted error.
fn smallest(algorithm: SketchAlgorithm) -> Vec<&'static SketchParams> {
    match algorithm {
        // About 1 ms per update in a debug build: checked in the sweep.
        SketchAlgorithm::CountSketchWithHeap => Vec::new(),
        _ => parameter_list(algorithm).iter().take(1).collect(),
    }
}

/// Every listed θ of `algorithm` with at most [`MAX_COUNTERS`] counters;
/// for a heap variant, only heaps of at most 100 entries (a larger heap
/// changes which items it keeps, not their counts' error); for KMV, only
/// `k` up to [`MAX_KMV_K`].
fn every_buildable(algorithm: SketchAlgorithm) -> Vec<&'static SketchParams> {
    parameter_list(algorithm)
        .iter()
        .filter(|theta| counters(theta) <= MAX_COUNTERS)
        .filter(|theta| {
            !matches!(
                theta,
                SketchParams::CmsWithHeap { heap_size, .. }
                    | SketchParams::CountSketchWithHeap { heap_size, .. }
                    if *heap_size > 100
            )
        })
        .filter(|theta| !matches!(theta, SketchParams::Kmv { k } if *k > MAX_KMV_K))
        .collect()
}

// Test 4: A's predicted error = C's measured error. For the smallest
// listed θ of every declared summary and readout, the error measured on
// the executor's kernel, as one state and merged from 2 and 4, misses A's
// bound no more often than A's failure probability allows.
#[test]
fn every_declared_readout_stays_within_its_predicted_error() {
    let (cases, unpredicted) = cases(smallest);
    assert!(!cases.is_empty());
    println!("no prediction (not checked): {unpredicted:#?}");
    let failures = check(&cases);
    assert!(
        failures.is_empty(),
        "measured error misses A's bound more often than its failure probability allows:\n{}",
        failures.join("\n")
    );
}

// Test 4 over every listed θ small enough to build. Slow in a debug
// build: run with `--release -- --ignored`.
#[test]
#[ignore = "the full parameter sweep; run with --release"]
fn every_listed_parameter_stays_within_its_predicted_error() {
    let (cases, unpredicted) = cases(every_buildable);
    println!("no prediction (not checked): {unpredicted:#?}");
    let failures = check(&cases);
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

// The measure of each metric: a rank error counts ties for the estimate,
// a quantile interpolates as PromQL and SQL do, and the binomial tail is
// right at its ends.
#[test]
fn the_error_measures_follow_each_metric_definition() {
    let truth = Truth::of(
        &[1.0, 2.0, 2.0, 3.0, 10.0]
            .map(Update::Value)
            .into_iter()
            .collect::<Vec<_>>(),
    );
    // 2.0 holds ranks (1/5, 3/5]: any q in [0.2, 0.6] is no error.
    assert_eq!(truth.rank_error(2.0, 0.2), 0.0);
    assert_eq!(truth.rank_error(2.0, 0.6), 0.0);
    assert!((truth.rank_error(2.0, 0.8) - 0.2).abs() < 1e-12);
    // q = 0.875: position 3.5, halfway between 3 and 10.
    assert_eq!(truth.interpolated_quantile(0.875), 6.5);
    assert_eq!(truth.interpolated_quantile(0.0), 1.0);
    assert_eq!(truth.interpolated_quantile(1.0), 10.0);

    let items = Truth::of(
        &["a", "a", "a", "b"]
            .map(|item| Update::Item(item.into()))
            .into_iter()
            .collect::<Vec<_>>(),
    );
    assert_eq!(items.l1(), 4.0);
    assert_eq!(items.l2(), 10f64.sqrt());
    assert_eq!(
        error_in(AccuracyMetric::ABSOLUTE_STREAM_L1, 5.0, 3.0, &items),
        0.5
    );
    assert_eq!(error_in(AccuracyMetric::Relative, 4.5, 3.0, &items), 0.5);
    // A relative error of an exact 0 holds only for an estimate of 0.
    assert_eq!(error_in(AccuracyMetric::Relative, 0.0, 0.0, &items), 0.0);
    assert!(error_in(AccuracyMetric::Relative, 1e-9, 0.0, &items).is_infinite());

    assert_eq!(binomial_upper_tail(10, 0.1, 0), 1.0);
    assert_eq!(binomial_upper_tail(10, 0.0, 1), 0.0);
    assert!((binomial_upper_tail(2, 0.5, 1) - 0.75).abs() < 1e-12);
    assert!((binomial_upper_tail(200, 0.01, 6) - 0.0165).abs() < 1e-3);
}

// The check fails a case whose bound the kernel misses: KLL with k = 26
// against a rank error of 0.001, a hundredth of its guarantee, misses in
// most trials, as one state and merged. Guards against a check that passes
// whatever the kernel measures.
#[test]
fn a_bound_the_kernel_misses_fails_the_check() {
    let (cases, _) = cases(smallest);
    let mut case = cases
        .into_iter()
        .find(|case| case.algorithm == SketchAlgorithm::KLL)
        .expect("KLL is declared");
    case.guarantee = AccuracyGuarantee::new(
        case.metric(),
        BoundExpr::Constant { value: 0.001 },
        ProbabilityExpr::Constant { value: 0.01 },
    );
    let outcomes = run(&case, 1, CONTROL_TRIALS, &COPY_COUNTS, merge_kernels);
    assert_eq!(outcomes.len(), COPY_COUNTS.len());
    for outcome in outcomes {
        assert!(
            outcome.misses > outcome.trials / 2 && outcome.p_value < SIGNIFICANCE,
            "{} copies: {}/{} misses, p {}",
            outcome.copies,
            outcome.misses,
            outcome.trials,
            outcome.p_value
        );
        assert!(outcome.first_miss.is_some());
    }
}

// The merge check sees a dropped copy: with a merge that keeps only the
// first of 4 copies, every merged case of the default set misses its bound
// in most trials. Guards against copies so alike that any one of them
// answers like their union (contiguous parts of one distribution would).
#[test]
fn a_merge_that_keeps_only_the_first_copy_fails_the_check() {
    let (cases, _) = cases(smallest);
    let merged: Vec<&Case> = cases
        .iter()
        .filter(|case| copy_counts(case).contains(&4))
        .collect();
    assert!(merged
        .iter()
        .any(|case| case.algorithm == SketchAlgorithm::KLL));
    for case in merged {
        let outcome = run(case, 2, CONTROL_TRIALS, &[4], keep_first).remove(0);
        assert!(
            outcome.p_value < SIGNIFICANCE,
            "{:?} {:?} ({:?}): {}/{} misses with the first copy only",
            case.algorithm,
            case.readout,
            case.values,
            outcome.misses,
            outcome.trials
        );
    }
}

// A trial reproduces: two KLLs with the same coin seed over the same
// values answer alike, so the KLL cases do not depend on the thread's RNG.
#[test]
fn a_seeded_kll_answers_the_same_twice() {
    let (cases, _) = cases(smallest);
    let case = cases
        .iter()
        .find(|case| case.algorithm == SketchAlgorithm::KLL)
        .expect("KLL is declared");
    let updates = trial_data(case, &mut Rng::new(3));
    let rows: Vec<&Update> = updates.iter().collect();
    let quantiles = |state: Box<dyn AggregateCore>| {
        QUANTILE_LEVELS.map(|q| state.estimate(&SketchStatistic::Quantile { q }).unwrap())
    };
    assert_eq!(
        quantiles(build(case, &rows, 9)),
        quantiles(build(case, &rows, 9))
    );
}
