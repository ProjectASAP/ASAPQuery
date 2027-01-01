//! The summary-type capability table: what each summary type can do, keyed
//! by its [`FieldDataType`] (family and algorithm).
//!
//! The IR stays permissive: a `SummaryMerge` over any state type is
//! structurally valid. The planner rules and the executor consult this
//! table to decide whether a composition is sound. It is the one source of
//! which statistic a summary type answers: the IR's `SummaryEstimate`
//! validation, the executor's evaluation check and its supported-summary
//! list all read it. One row per summary type says
//! how the inputs of a merge must relate ([`MergeInputRule`]) and which
//! statistics ([`StatisticKind`]) one state answers, each with the error of
//! that readout from a merged state ([`MergedError`]), so one state can
//! serve every consumer whose statistic it answers.
//!
//! A sketch algorithm's row is `asap_sketchlib`'s
//! ([`SketchAlgorithm::capability`]), read unchanged: the algorithm,
//! statistic and merged-error vocabulary is the library's. The planner
//! writes the rows of the exact accumulators, which the library does not
//! have. Which readouts an executor evaluates is its own declaration
//! (`DeploymentCapabilities::supported_summaries`), not this table's.

use super::{
    ExactKind, SamplingKind, SamplingParams, SketchAlgorithm, SketchStatistic, StatModelKind,
    StatModelParams, WaveletKind, WaveletParams,
};
use std::collections::BTreeSet;

use crate::accuracy::AccuracyMetric;
use crate::ir::schema::{DataType, FieldDataType};
use crate::ir::FreeVariableId;
pub use asap_sketchlib::{MergedError, StatisticKind};

/// What one summary type can do: its row of the capability table.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SummaryTypeCapability {
    /// How the inputs of a merge of the family's states must relate; `None`
    /// when the family has no sound merge.
    pub merge_inputs: Option<MergeInputRule>,
    /// Each statistic one state of the family answers, whatever its
    /// parameters, with the error of that readout from a merged state (read
    /// only when `merge_inputs` is set). Empty for a family read only as a
    /// finalized value (exact accumulators, whose merged state is exact) or
    /// one not listed.
    pub(crate) readouts: &'static [(StatisticKind, MergedError)],
}

/// One sketch summary type a deployment's executor can build, with the
/// readouts it can answer from its state: an entry of
/// `DeploymentCapabilities::supported_summaries`.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SupportedSummary {
    /// The summary type the executor can build.
    pub summary_type: SketchAlgorithm,
    /// The statistics it can answer from one state of the summary type.
    pub readouts: Vec<StatisticKind>,
}

/// The shape of a free variable a readout parameter absorbs (rule R2), or that a
/// merge absorbs (rule R5): the second table of the design's capability
/// map. A state serves a free variable of this shape for every value of its domain.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum FreeVariableShape {
    /// A row free variable on a key column: `col = $H`, `col IN $Y`. Served by an
    /// `ItemFrequency` readout on an item column, or by key selection on a
    /// keyed state's partition column (R4).
    KeyValue,
    /// A threshold `col > $T`, for a count over `col`: total − rank(T).
    Threshold,
    /// A quantile level `q`.
    QuantileLevel,
    /// An aggregate-function free variable over frequency moments (distinct, L2,
    /// entropy): `GSum` with `g` bound.
    FrequencyMomentFunction,
    /// A result size `k` (`LIMIT $k`, `topk($k, ..)`), up to a heap's
    /// capacity.
    RowCount,
    /// An existence free variable: `$x` in a set.
    Membership,
    /// A group-key free variable: group by any subset of the full key.
    GroupKeySubset,
    /// A row free variable on any combination of a Hydra's dimensions.
    Subpopulation,
    /// Any row free variable, applied to the sampled rows.
    AnyRowPredicate,
    /// A window-range free variable: a pane chain of a state that merges in time,
    /// the bound range's panes merged (R5).
    WindowRange,
}

/// What is read from one state at query time: a sketch statistic, or the
/// finalized value of a keyed exact state (a hashmap).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Readout {
    Statistic(StatisticKind),
    FinalizedValue,
}

/// One readout of a summary type's capability row, with what it serves.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReadoutCapability {
    pub readout: Readout,
    /// The error of the readout from a merged state.
    pub merged_error: MergedError,
    /// The free variable shapes the readout parameter absorbs (R2). Example: KLL's
    /// `Rank` serves `Threshold`; its `Quantile` serves `QuantileLevel`.
    pub readout_parameters: BTreeSet<FreeVariableShape>,
    /// Whether the readout over disjoint subsets adds up to the readout
    /// over their union (R3): `Total`, `ItemFrequency`, `Rank`, a count's
    /// or a sum's finalized value; not `Distinct` or `Quantile`.
    pub adds_over_disjoint_subsets: bool,
}

/// A state kept at a cut (rule R1): a summary type over the rows of a
/// static group, one state per value of `partition_columns` (K), its items
/// made of `item_columns`, its values taken from `value_column`.
///
/// Example: candidate C2 of the design's triage example, one Count-Min
/// with heap over `user` per `host`: `partition_columns: {host}`,
/// `item_columns: [user]`, `value_column: None`. For a Hydra,
/// `partition_columns` are its dimensions: one structure for all of them.
#[derive(Debug, Clone, PartialEq)]
pub struct StateAtCut {
    pub summary_type: FieldDataType,
    pub partition_columns: BTreeSet<String>,
    pub item_columns: Vec<String>,
    pub value_column: Option<String>,
}

/// One free variable an operator between the cut and the group reads: its
/// id, its shape and the columns it applies to (empty for an
/// operator free variable such as `q` or `k`).
#[derive(Debug, Clone, PartialEq)]
pub struct FreeVariableRead {
    pub free_variable: FreeVariableId,
    pub shape: FreeVariableShape,
    pub columns: Vec<String>,
}

/// The free variables of `free_variables` that `state` absorbs for every value of their
/// domains (rules R2 to R6), so that the cut keeps nothing that depends on
/// them: the capability check. A free variable is absorbed when
/// - a row free variable (`KeyValue`, `Subpopulation`) is on partition columns of
///   `state` (R4: the readout selects the bound partitions; when the free variable's
///   columns are not among the served group's `group_columns`, it merges
///   them, which needs a state that merges groups; a Hydra reads them as a
///   subpopulation),
///   or on item columns read by an additive readout of its shape (R3:
///   `ItemFrequency` per bound item, summed), or any row free variable a sample
///   serves;
/// - a threshold is on `state`'s value column and a readout serves it
///   (`Rank`: total − rank(T));
/// - a group-key free variable is on partition columns of a state that merges
///   groups, or on item columns of a key-subset readout (R6);
/// - an operator free variable's shape is served by a readout (R2: `q`, `k`, a
///   frequency-moment function), and a `k` only when no row free variable selects
///   by an item column (the heap holds the top keys of the whole state, not
///   of a subset);
/// - an existence free variable is read by an exact membership readout (a set), not
///   a Bloom filter, whose false positives are not matched to a target, or
///   by a sample, which serves any row free variable;
/// - a window range falls on a state that merges in time (R5).
///
/// `group_columns` are the key columns of the group the state serves (its
/// GROUP BY); one state may serve groups with different keys.
///
/// With `accuracy_metric` set, the absorbing readout must bound that metric
/// too: KLL's rank serves a threshold under an absolute or rank target, its
/// quantile only under a rank target; DDSketch's quantile only under a
/// relative one. An exact computation (a plain value) absorbs nothing. The
/// group's `reads_free_variables` minus this set keeps a candidate at query time.
///
/// Example: a KLL over `bytes` absorbs `bytes > $T`; a DDSketch over
/// `bytes` does not (no `Rank` readout).
pub fn absorbed_free_variables(
    state: &StateAtCut,
    group_columns: &BTreeSet<String>,
    free_variables: &[FreeVariableRead],
    accuracy_metric: Option<&AccuracyMetric>,
) -> BTreeSet<FreeVariableId> {
    let readouts = SummaryTypeCapability::readout_capabilities(&state.summary_type);
    let absorbing = |shape: FreeVariableShape| {
        readouts.iter().filter(move |readout| {
            readout.readout_parameters.contains(&shape)
                && accuracy_metric
                    .is_none_or(|metric| readout.bounds_metric(&state.summary_type, metric))
        })
    };
    let serves = |shape: FreeVariableShape| absorbing(shape).next().is_some();
    let serves_additively = |shape: FreeVariableShape| {
        absorbing(shape).any(|readout| readout.adds_over_disjoint_subsets)
    };
    let within = |columns: &[String], set: &dyn Fn(&String) -> bool| {
        !columns.is_empty() && columns.iter().all(set)
    };
    let on_partitions = |free_variable: &FreeVariableRead| {
        within(&free_variable.columns, &|c| {
            state.partition_columns.contains(c)
        })
    };
    let on_items = |free_variable: &FreeVariableRead| {
        within(&free_variable.columns, &|c| state.item_columns.contains(c))
    };
    let on_group = |free_variable: &FreeVariableRead| {
        within(&free_variable.columns, &|c| group_columns.contains(c))
    };
    let selects_items = free_variables
        .iter()
        .any(|free_variable| free_variable.shape.selects_rows() && on_items(free_variable));
    let hydra = SummaryTypeCapability::shares_one_state_across_groups(&state.summary_type);
    let merges_groups = SummaryTypeCapability::merges_groups(&state.summary_type);
    let merge = SummaryTypeCapability::of(&state.summary_type).merge_inputs;
    free_variables
        .iter()
        .filter(|free_variable| match free_variable.shape {
            FreeVariableShape::KeyValue | FreeVariableShape::Subpopulation => {
                (on_partitions(free_variable)
                    && if hydra {
                        serves(FreeVariableShape::Subpopulation)
                    } else {
                        !readouts.is_empty() && (on_group(free_variable) || merges_groups)
                    })
                    || (on_items(free_variable) && serves_additively(FreeVariableShape::KeyValue))
                    || serves(FreeVariableShape::AnyRowPredicate)
            }
            FreeVariableShape::Threshold => {
                free_variable.columns.len() == 1
                    && state.value_column.as_ref() == free_variable.columns.first()
                    && serves(FreeVariableShape::Threshold)
                    || serves(FreeVariableShape::AnyRowPredicate)
            }
            FreeVariableShape::RowCount => !selects_items && serves(FreeVariableShape::RowCount),
            FreeVariableShape::GroupKeySubset => {
                (on_partitions(free_variable) && merges_groups)
                    || (on_items(free_variable) && serves(FreeVariableShape::GroupKeySubset))
            }
            FreeVariableShape::Membership => {
                absorbing(FreeVariableShape::Membership)
                    .any(|readout| readout.merged_error == MergedError::Exact)
                    || serves(FreeVariableShape::AnyRowPredicate)
            }
            FreeVariableShape::QuantileLevel
            | FreeVariableShape::FrequencyMomentFunction
            | FreeVariableShape::AnyRowPredicate => serves(free_variable.shape),
            FreeVariableShape::WindowRange => merge.is_some() && !readouts.is_empty(),
        })
        .map(|free_variable| free_variable.free_variable.clone())
        .collect()
}

/// Whether `state`, after the row selections of `free_variables`, lists the keys a
/// group above it outputs (R7): its row lists its keys, and no free variable selects
/// rows by an item column, after which a heap no longer holds the subset's
/// top keys. Example: one Count-Min with heap over `user` per `host` lists
/// the users of the hosts in `$Y`; one global Count-Min with heap over
/// `(host, user)` does not (a heavy user within `$Y` need not be in the
/// global heap).
pub fn lists_keys_after(state: &StateAtCut, free_variables: &[FreeVariableRead]) -> bool {
    SummaryTypeCapability::lists_keys(&state.summary_type)
        && !free_variables.iter().any(|free_variable| {
            free_variable.shape.selects_rows()
                && free_variable
                    .columns
                    .iter()
                    .any(|c| state.item_columns.contains(c))
        })
}

impl FreeVariableShape {
    /// Whether a free variable of this shape selects rows (a row free variable), rather than
    /// choosing how rows are read.
    fn selects_rows(self) -> bool {
        matches!(
            self,
            FreeVariableShape::KeyValue
                | FreeVariableShape::Threshold
                | FreeVariableShape::Membership
                | FreeVariableShape::Subpopulation
                | FreeVariableShape::AnyRowPredicate
        )
    }
}

/// The readout parameters a statistic serves and whether it adds over
/// disjoint subsets: the capability map's readout table.
fn statistic_readout(kind: StatisticKind) -> (&'static [FreeVariableShape], bool) {
    use FreeVariableShape::*;
    use StatisticKind as S;
    match kind {
        S::Total => (&[], true),
        S::ItemFrequency => (&[KeyValue], true),
        S::Quantile | S::QuantileInterpolated => (&[QuantileLevel], false),
        S::Rank => (&[Threshold], true),
        S::Distinct | S::FrequencyL2 | S::FrequencyEntropy | S::KeyDistinct => (&[], false),
        S::GSum => (&[FrequencyMomentFunction], false),
        S::TopK => (&[RowCount], false),
        S::Membership => (&[Membership], false),
        S::PartialKeySum => (&[GroupKeySubset], true),
        S::Sample => (&[AnyRowPredicate], true),
    }
}

impl ReadoutCapability {
    /// Whether the readout, of a state of `summary_type`, bounds an error of
    /// `metric`: an exact readout bounds every metric; a rank readout an
    /// absolute or rank error; a quantile a rank error (KLL, UnivMon-Q) or a
    /// relative one (DDSketch); a distinct count, L2 or G-sum a relative
    /// error; an entropy an absolute error (in bits: a relative bound fails
    /// near zero); an approximate membership (a Bloom filter) none; every
    /// other readout an absolute error.
    pub fn bounds_metric(&self, summary_type: &FieldDataType, metric: &AccuracyMetric) -> bool {
        use StatisticKind as S;
        if self.merged_error == MergedError::Exact {
            return true;
        }
        let Readout::Statistic(kind) = self.readout else {
            return true;
        };
        match kind {
            S::Quantile | S::QuantileInterpolated => match summary_type {
                FieldDataType::Sketch(SketchAlgorithm::DDSketch) => {
                    *metric == AccuracyMetric::Relative
                }
                _ => *metric == AccuracyMetric::Rank,
            },
            S::Rank => matches!(
                metric,
                AccuracyMetric::Absolute { .. } | AccuracyMetric::Rank
            ),
            S::Distinct | S::FrequencyL2 | S::GSum | S::KeyDistinct => {
                *metric == AccuracyMetric::Relative
            }
            S::Membership => false,
            S::FrequencyEntropy
            | S::Total
            | S::ItemFrequency
            | S::TopK
            | S::PartialKeySum
            | S::Sample => matches!(metric, AccuracyMetric::Absolute { .. }),
        }
    }
}

impl SketchStatistic {
    /// The kind of statistic this is.
    pub fn kind(&self) -> StatisticKind {
        match self {
            Self::PointCount { value: None, .. } => StatisticKind::Total,
            Self::PointCount { value: Some(_), .. } => StatisticKind::ItemFrequency,
            Self::Quantile { .. } => StatisticKind::Quantile,
            Self::Cardinality => StatisticKind::Distinct,
            Self::FrequencyL2 => StatisticKind::FrequencyL2,
            Self::FrequencyEntropy => StatisticKind::FrequencyEntropy,
            Self::TopK { .. } => StatisticKind::TopK,
            Self::Rank { .. } => StatisticKind::Rank,
            Self::GSum => StatisticKind::GSum,
            Self::Membership { .. } => StatisticKind::Membership,
            Self::PartialKeySum { .. } => StatisticKind::PartialKeySum,
            Self::Sample => StatisticKind::Sample,
        }
    }

    /// The type of the value a `SummaryEstimate` of this statistic reads
    /// from a state, read as `read_as`: the one definition, which the IR's
    /// output schema and the executor's evaluation both use. It depends on
    /// the statistic, not on the summary type that answers it: a `Total` is
    /// a count whether a Count-Min or a UnivMon answers it.
    ///
    /// Example: `PointCount` (a `Total`) is Int64 for `SELECT COUNT(*) FROM
    /// t` ([`ReadoutValue::Column`]) and Float64 per series
    /// ([`ReadoutValue::SeriesSample`]).
    ///
    /// A top-k reads rows, not one value: the IR's top-k schema types them,
    /// and `Utf8` here is only the type of its item.
    pub fn output_type(&self, read_as: ReadoutValue) -> DataType {
        match self {
            Self::Cardinality | Self::PointCount { .. } | Self::PartialKeySum { .. } => {
                read_as.count_type()
            }
            Self::Quantile { .. }
            | Self::FrequencyL2
            | Self::FrequencyEntropy
            | Self::Rank { .. }
            | Self::GSum
            | Self::Sample => DataType::Float64,
            Self::TopK { .. } => DataType::Utf8,
            Self::Membership { .. } => DataType::Bool,
        }
    }
}

/// What a summary readout's value becomes, which decides its type
/// ([`SketchStatistic::output_type`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum ReadoutValue {
    /// A PromQL sample of one series: the readout of a per-entity build
    /// (`Reduction::PerEntity`). PromQL has one number type, so a count is
    /// Float64.
    SeriesSample,
    /// A column value: the readout of any other build (a SQL aggregate, or
    /// a PromQL aggregation over series). A count is Int64.
    Column,
}

impl ReadoutValue {
    /// The type of a count (a `Total`, an item's frequency, a distinct
    /// count, the values above a threshold) read as this value. A
    /// `SummaryJoin`'s per-binding count is a `Column`'s.
    pub fn count_type(self) -> DataType {
        match self {
            Self::SeriesSample => DataType::Float64,
            Self::Column => DataType::Int64,
        }
    }
}

/// How the inputs of a merge must relate for the result to keep the
/// family's guarantee: `asap_sketchlib`'s [`asap_sketchlib::MergeInputRule`]
/// plus [`Self::DisjointInTime`] for the exact counter accumulators.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MergeInputRule {
    /// No row in two inputs: the family counts a shared row twice.
    Disjoint,
    /// The inputs' time windows do not overlap. Counter states join
    /// consecutive windows in time order, so inputs that are disjoint only
    /// by a value predicate would interleave in time.
    DisjointInTime,
    /// Inputs may share rows: the merge is idempotent.
    MayOverlap,
}

impl From<asap_sketchlib::MergeInputRule> for MergeInputRule {
    fn from(rule: asap_sketchlib::MergeInputRule) -> Self {
        match rule {
            asap_sketchlib::MergeInputRule::Disjoint => Self::Disjoint,
            asap_sketchlib::MergeInputRule::MayOverlap => Self::MayOverlap,
        }
    }
}

#[cfg(any(test, feature = "test-support"))]
impl SummaryTypeCapability {
    /// Each statistic one state of the family answers, with the error of
    /// that readout from a merged state.
    pub fn readouts(&self) -> &'static [(StatisticKind, MergedError)] {
        self.readouts
    }
}

impl SummaryTypeCapability {
    /// Whether a rollup may merge different groups' states of
    /// `summary_type`: its merge takes disjoint or overlapping inputs, and
    /// each group has its own state. Counter states merge consecutive
    /// windows of one series; a summary type without a merge merges nothing;
    /// a Hydra's groups share one state.
    pub fn merges_groups(summary_type: &FieldDataType) -> bool {
        matches!(
            Self::of(summary_type).merge_inputs,
            Some(MergeInputRule::Disjoint | MergeInputRule::MayOverlap)
        ) && !Self::shares_one_state_across_groups(summary_type)
    }

    /// Whether states of `summary_type` need a series' samples consecutive
    /// in time: a counter joins time-ordered windows, merging each with the
    /// next (a reset shows only between neighbours,
    /// `IncreaseAccumulator::merge_pair`); an instant rate reads the
    /// window's last two samples. Every other state merges its inputs in
    /// any order: a latest sample keeps the later one, and sums, counts,
    /// means, minima, maxima and sketches commute. The exact accumulators
    /// that do are those that track a counter's increase
    /// ([`ExactKind::tracks_counter_increase`]).
    ///
    /// Such a state's inputs must not interleave in time: a counter state
    /// merges across a by-time partition (a grouped counter build does not,
    /// see
    /// [`NotMergeableReason::OrderSensitive`](crate::ir::operator::mergeability::NotMergeableReason::OrderSensitive)),
    /// and an instant rate, which has no merge, is `OrderSensitive` there.
    /// [`PartitionKey::ByTime`](crate::ir::operator::mergeability::PartitionKey::ByTime)
    /// says what such a partition holds and how late samples are guarded.
    pub fn needs_inputs_consecutive_in_time(summary_type: &FieldDataType) -> bool {
        match summary_type {
            FieldDataType::ExactAggregate(kind, _) => kind.tracks_counter_increase(),
            FieldDataType::Plain(_)
            | FieldDataType::Sketch(_)
            | FieldDataType::SummarySample(..)
            | FieldDataType::Wavelet(..)
            | FieldDataType::StatModel(..) => false,
        }
    }

    /// Whether a point count or top-k read from a state of `summary_type`
    /// may have a sign the weights it was updated with do not: a median of
    /// signed counters (Count Sketch, UnivMon and their variants) can be
    /// negative over non-negative weights; an overestimating counter
    /// (Count-Min) or an exact count cannot. Every algorithm is listed, so
    /// one `asap_sketchlib` adds fails to compile here until it is placed.
    /// `asap_sketchlib`'s `experimental` algorithms are not listed: the
    /// planner does not build it with that feature, as `parameter_list`
    /// does not.
    pub fn point_counts_may_flip_sign(summary_type: &FieldDataType) -> bool {
        use SketchAlgorithm as A;
        let FieldDataType::Sketch(algorithm) = summary_type else {
            return false;
        };
        match algorithm {
            A::CountSketch
            | A::CountSketchFold
            | A::CountSketchWithHeap
            | A::CountSketchWithL2Norm
            | A::CountSketchWithSpaceSaving
            | A::HydraCountSketch
            | A::UnivMon
            | A::UnivMonQ
            | A::UnivMonTwoTier
            | A::HydraUnivMon => true,
            A::CountMinSketch
            | A::CountMinSketchWithHeap
            | A::CountMinSketchWithSpaceSaving
            | A::CountMinSketchFold
            | A::HydraCountMinSketch
            | A::HLL
            | A::HLLHip
            | A::KMV
            | A::KLL
            | A::KLLDynamic
            | A::HydraKLL
            | A::HydraHLL
            | A::DDSketch
            | A::SpaceSaving
            | A::ElasticSketch
            | A::CocoSketch
            | A::Bloom
            | A::SetAggregator => false,
        }
    }

    /// Whether `summary_type` is a Hydra algorithm: one structure shared by
    /// every group, not one state per group.
    pub fn shares_one_state_across_groups(summary_type: &FieldDataType) -> bool {
        use SketchAlgorithm as A;
        matches!(
            summary_type,
            FieldDataType::Sketch(
                A::HydraCountMinSketch
                    | A::HydraCountSketch
                    | A::HydraKLL
                    | A::HydraHLL
                    | A::HydraUnivMon
            )
        )
    }

    /// Each readout one state of `summary_type` answers, with its merged
    /// error, the free variable shapes its readout parameter absorbs and whether it
    /// adds over disjoint subsets: the capability map's row. A keyed exact
    /// state (a hashmap) has one exact `FinalizedValue` readout, which
    /// selects keys (R4) and rolls up to a key subset (R6); a Hydra's
    /// readouts also read any subpopulation.
    pub fn readout_capabilities(summary_type: &FieldDataType) -> Vec<ReadoutCapability> {
        use FreeVariableShape::{GroupKeySubset, KeyValue, Subpopulation};
        if let FieldDataType::ExactAggregate(kind, _) = summary_type {
            let (readout_parameters, adds_over_disjoint_subsets) = match kind {
                ExactKind::Sum | ExactKind::Count => (vec![KeyValue, GroupKeySubset], true),
                // A mean's state rolls up by merging sums and counts; the
                // means themselves do not add.
                ExactKind::Min | ExactKind::Max | ExactKind::Avg => {
                    (vec![KeyValue, GroupKeySubset], false)
                }
                // Likewise a variance's state merges; variances do not add.
                ExactKind::SumOfSquaredDeviations => (vec![KeyValue, GroupKeySubset], false),
                ExactKind::Counter
                | ExactKind::IRate
                | ExactKind::Last
                | ExactKind::LastOrStaleMarker => (vec![], false),
            };
            return vec![ReadoutCapability {
                readout: Readout::FinalizedValue,
                merged_error: MergedError::Exact,
                readout_parameters: readout_parameters.into_iter().collect(),
                adds_over_disjoint_subsets,
            }];
        }
        let hydra = Self::shares_one_state_across_groups(summary_type);
        Self::of(summary_type)
            .readouts
            .iter()
            .map(|&(kind, merged_error)| {
                let (shapes, adds_over_disjoint_subsets) = statistic_readout(kind);
                let mut readout_parameters: BTreeSet<FreeVariableShape> =
                    shapes.iter().copied().collect();
                if hydra {
                    readout_parameters.insert(Subpopulation);
                }
                ReadoutCapability {
                    readout: Readout::Statistic(kind),
                    merged_error,
                    readout_parameters,
                    adds_over_disjoint_subsets,
                }
            })
            .collect()
    }

    /// Whether a state of `summary_type` lists the keys it holds (R7): a
    /// hashmap or a counter per series does, and so do the summaries with a
    /// heap or a key table; a plain Count-Min, an HLL, a KLL or a Hydra
    /// does not.
    pub fn lists_keys(summary_type: &FieldDataType) -> bool {
        use SketchAlgorithm as A;
        match summary_type {
            FieldDataType::ExactAggregate(..) => true,
            FieldDataType::Sketch(algorithm) => match algorithm {
                A::CountMinSketchWithHeap
                | A::CountSketchWithHeap
                | A::CountMinSketchWithSpaceSaving
                | A::CountSketchWithSpaceSaving
                | A::CountMinSketchFold
                | A::CountSketchFold
                | A::SpaceSaving
                | A::ElasticSketch
                | A::CocoSketch
                | A::SetAggregator
                | A::UnivMonQ => true,
                A::CountMinSketch
                | A::CountSketch
                | A::CountSketchWithL2Norm
                | A::HLL
                | A::HLLHip
                | A::KMV
                | A::KLL
                | A::KLLDynamic
                | A::DDSketch
                | A::Bloom
                | A::UnivMon
                | A::UnivMonTwoTier
                | A::HydraCountMinSketch
                | A::HydraCountSketch
                | A::HydraKLL
                | A::HydraHLL
                | A::HydraUnivMon => false,
            },
            FieldDataType::Plain(_)
            | FieldDataType::SummarySample(..)
            | FieldDataType::Wavelet(..)
            | FieldDataType::StatModel(..) => false,
        }
    }

    /// Whether one state of the family answers `statistic`.
    pub fn answers(&self, statistic: &SketchStatistic) -> bool {
        self.readout(statistic).is_some()
    }

    /// The error of `statistic` read from a merged state of this family;
    /// `None` when the family has no sound merge or does not answer
    /// `statistic`.
    pub fn merged_error(&self, statistic: &SketchStatistic) -> Option<MergedError> {
        self.merge_inputs.and(self.readout(statistic))
    }

    /// The table entry of `statistic`'s kind: its merged error.
    fn readout(&self, statistic: &SketchStatistic) -> Option<MergedError> {
        let kind = statistic.kind();
        self.readouts
            .iter()
            .find(|(answered, _)| *answered == kind)
            .map(|&(_, error)| error)
    }

    /// The capability of `summary_type`. Summary types not listed have no
    /// capability (they fail closed).
    pub fn of(summary_type: &FieldDataType) -> Self {
        use ExactKind as E;
        use MergeInputRule::{Disjoint, DisjointInTime, MayOverlap};
        let (merge_inputs, readouts): (_, &'static [(StatisticKind, MergedError)]) =
            match summary_type {
                FieldDataType::ExactAggregate(kind, _) => match kind {
                    E::Sum | E::Count | E::Avg => (Some(Disjoint), &[]),
                    // Count, mean and squared deviations merge pairwise.
                    E::SumOfSquaredDeviations => (Some(Disjoint), &[]),
                    E::Min | E::Max => (Some(MayOverlap), &[]),
                    // The counter accumulator joins time-ordered windows with
                    // reset handling (`IncreaseAccumulator::merge_pair`).
                    E::Counter => (Some(DisjointInTime), &[]),
                    // IRate reads the last two samples of the window, which a
                    // tumbling window does not keep across its boundary.
                    E::IRate => (None, &[]),
                    // The later of two windows' latest samples is their
                    // union's: windows of one series merge in any order.
                    E::Last | E::LastOrStaleMarker => (Some(DisjointInTime), &[]),
                },
                // A sketch algorithm's row is sketchlib's. HydraKLL merges as
                // that row says: `Hydra::merge` requires the same k and m and
                // otherwise returns an error (asap_sketchlib).
                FieldDataType::Sketch(algorithm) => {
                    let row = algorithm.capability();
                    return Self {
                        merge_inputs: row.merge_inputs.map(MergeInputRule::from),
                        readouts: row.readouts,
                    };
                }
                FieldDataType::SummarySample(kind, params) => {
                    return sampling_capability(kind, params)
                }
                FieldDataType::Wavelet(kind, params) => return wavelet_capability(kind, params),
                FieldDataType::StatModel(kind, params) => {
                    return stat_model_capability(kind, params)
                }
                FieldDataType::Plain(_) => (None, &[]),
            };
        Self {
            merge_inputs,
            readouts,
        }
    }
}

/// The capability of a sampling summary: none yet (no merge, no readout), so
/// the planner never chooses one.
fn sampling_capability(_kind: &SamplingKind, _params: &SamplingParams) -> SummaryTypeCapability {
    // TODO: implement when an executor builds sampling summaries.
    SummaryTypeCapability {
        merge_inputs: None,
        readouts: &[],
    }
}

/// The capability of a wavelet summary: none yet (no merge, no readout), so
/// the planner never chooses one.
fn wavelet_capability(_kind: &WaveletKind, _params: &WaveletParams) -> SummaryTypeCapability {
    // TODO: implement when an executor builds wavelet summaries.
    SummaryTypeCapability {
        merge_inputs: None,
        readouts: &[],
    }
}

/// The capability of a statistical-model summary: none yet (no merge, no
/// readout), so the planner never chooses one.
fn stat_model_capability(
    _kind: &StatModelKind,
    _params: &StatModelParams,
) -> SummaryTypeCapability {
    // TODO: implement when an executor builds statistical-model summaries.
    SummaryTypeCapability {
        merge_inputs: None,
        readouts: &[],
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ir::scalar::expr_ir::ColumnRef;
    use crate::summary_type::ExactParams;

    // A count is Int64 in a column and Float64 as a series sample; every
    // other statistic has one type either way.
    #[test]
    fn output_type_is_a_count_type_only_for_counts() {
        use ReadoutValue::{Column, SeriesSample};
        for count in [total(), item(), SketchStatistic::Cardinality] {
            assert_eq!(count.output_type(Column), DataType::Int64, "{count:?}");
            assert_eq!(count.output_type(SeriesSample), DataType::Float64);
        }
        let partial = SketchStatistic::PartialKeySum { keys: vec![] };
        assert_eq!(partial.output_type(Column), DataType::Int64);
        for (statistic, dtype) in [
            (SketchStatistic::Quantile { q: 0.5 }, DataType::Float64),
            (SketchStatistic::Rank { value: 1.0 }, DataType::Float64),
            (SketchStatistic::FrequencyL2, DataType::Float64),
            (SketchStatistic::FrequencyEntropy, DataType::Float64),
            (SketchStatistic::GSum, DataType::Float64),
            (SketchStatistic::Sample, DataType::Float64),
            (SketchStatistic::TopK { k: 3 }, DataType::Utf8),
            (
                SketchStatistic::Membership { item: "a".into() },
                DataType::Bool,
            ),
        ] {
            assert_eq!(statistic.output_type(Column), dtype, "{statistic:?}");
            assert_eq!(statistic.output_type(SeriesSample), dtype, "{statistic:?}");
        }
    }

    fn total() -> SketchStatistic {
        SketchStatistic::PointCount {
            key: ColumnRef::SampleValue,
            value: None,
        }
    }

    fn item() -> SketchStatistic {
        SketchStatistic::PointCount {
            key: ColumnRef::Named("src_ip".into()),
            value: Some("10.0.0.1".into()),
        }
    }

    /// One UnivMon answers its total, the distinct count, L2 and entropy,
    /// so it can serve all four; it answers no quantile or top-k.
    #[test]
    fn univmon_answers_its_total_and_every_frequency_moment() {
        let univmon = SummaryTypeCapability::of(&FieldDataType::Sketch(SketchAlgorithm::UnivMon));
        for statistic in [
            total(),
            SketchStatistic::Cardinality,
            SketchStatistic::FrequencyL2,
            SketchStatistic::FrequencyEntropy,
        ] {
            assert!(univmon.answers(&statistic), "{statistic:?}");
        }
        for statistic in [
            SketchStatistic::Quantile { q: 0.5 },
            SketchStatistic::TopK { k: 3 },
        ] {
            assert!(!univmon.answers(&statistic), "{statistic:?}");
        }
    }

    /// A quantile sketch answers every rank, not its total; heap sketches
    /// answer top-k and an item's frequency; Count Sketch answers item frequencies, not its total;
    /// HLL answers the distinct count, not its total.
    #[test]
    fn summary_capability_facts() {
        let kll = FieldDataType::Sketch(SketchAlgorithm::KLL);
        let ddsketch = FieldDataType::Sketch(SketchAlgorithm::DDSketch);
        let count_sketch = FieldDataType::Sketch(SketchAlgorithm::CountSketch);
        let cms_heap = FieldDataType::Sketch(SketchAlgorithm::CountMinSketchWithHeap);
        let hll = FieldDataType::Sketch(SketchAlgorithm::HLL);
        for (summary_type, yes, no) in [
            (
                &kll,
                vec![
                    SketchStatistic::Quantile { q: 0.5 },
                    SketchStatistic::Quantile { q: 0.99 },
                ],
                vec![SketchStatistic::Cardinality, total()],
            ),
            (
                &ddsketch,
                vec![SketchStatistic::Quantile { q: 0.9 }],
                vec![total()],
            ),
            (
                &count_sketch,
                vec![item()],
                vec![
                    total(),
                    SketchStatistic::FrequencyL2,
                    SketchStatistic::FrequencyEntropy,
                    SketchStatistic::TopK { k: 3 },
                ],
            ),
            (
                &cms_heap,
                vec![SketchStatistic::TopK { k: 10 }, item()],
                vec![SketchStatistic::FrequencyL2, total()],
            ),
            (
                &hll,
                vec![SketchStatistic::Cardinality],
                vec![SketchStatistic::FrequencyL2, item(), total()],
            ),
        ] {
            let capability = SummaryTypeCapability::of(summary_type);
            for statistic in yes {
                assert!(
                    capability.answers(&statistic),
                    "{summary_type:?} {statistic:?}"
                );
            }
            for statistic in no {
                assert!(
                    !capability.answers(&statistic),
                    "{summary_type:?} {statistic:?}"
                );
            }
        }
    }

    /// A rollup merges different groups' states only of a family whose
    /// merge takes disjoint or overlapping inputs and that keeps one state
    /// per group: not counters, IRate or a Hydra.
    #[test]
    fn only_per_group_mergeable_families_merge_groups() {
        let kll = FieldDataType::Sketch(SketchAlgorithm::KLL);
        assert!(SummaryTypeCapability::merges_groups(&kll));
        assert!(SummaryTypeCapability::merges_groups(
            &FieldDataType::ExactAggregate(ExactKind::Sum, ExactParams::Sum)
        ));
        for (kind, params) in [
            (ExactKind::Counter, ExactParams::Counter),
            (ExactKind::IRate, ExactParams::IRate),
        ] {
            assert!(!SummaryTypeCapability::merges_groups(
                &FieldDataType::ExactAggregate(kind, params)
            ));
        }
        let hydra = FieldDataType::Sketch(SketchAlgorithm::HydraCountMinSketch);
        assert_eq!(
            SummaryTypeCapability::of(&hydra).merge_inputs,
            Some(MergeInputRule::Disjoint)
        );
        assert!(!SummaryTypeCapability::merges_groups(&hydra));
    }

    /// An exact accumulator is read as its finalized value, not a readout.
    #[test]
    fn exact_accumulators_answer_no_readout() {
        let sum = FieldDataType::ExactAggregate(ExactKind::Sum, ExactParams::Sum);
        assert!(SummaryTypeCapability::of(&sum).readouts.is_empty());
        assert!(!SummaryTypeCapability::of(&sum).answers(&total()));
    }
}
