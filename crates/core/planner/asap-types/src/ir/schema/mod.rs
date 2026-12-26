//! Per-edge schema of the operator IR — every edge carries a typed `Schema`.
//!
//! One `Schema` type serves every operator, before and after ASAP
//! optimization: a field's [`FieldDataType`] is either a plain readable
//! [`DataType`] or the summary / exact-accumulator state a `SummaryAgg`
//! produces. The DAG is type-checked: a node's output schema is a function of
//! its inputs and parameters and is verifiable independently of the
//! surrounding context.
//!
//! `Schema::unique_keys` is metadata for reuse-aware planning: a producer's
//! output can only be safely shared across consumers when its row identity
//! is provably stable across reads, which is what this field records.

#![allow(dead_code)]

pub mod aggregate_schema;
pub mod error;
pub mod series_identity;
pub mod topk;

pub use aggregate_schema::aggregate_output_schema;

use serde::{Deserialize, Serialize};

use crate::summary_type::{
    ExactKind, ExactParams, SamplingKind, SamplingParams, SketchAlgorithm, StatModelKind,
    StatModelParams, WaveletKind, WaveletParams,
};

/// Zero-based position of a column in a particular operator's input or output.
///
/// During planning, the position indexes [`Schema::fields`] to obtain metadata;
/// during execution, it identifies the corresponding value in each input row.
/// Expressions, grouping keys, and schema key/time metadata use the same position.
/// It is local to that schema, not a stable field identity across projections or
/// joins, and does not own data or prescribe a row/column-oriented storage layout.
pub type ColumnId = usize;

/// One field of a [`Schema`]: `name + dtype + nullable`. The struct describes
/// a column and holds none of its data. Where a column's values come from is
/// its memo group's column lineage, not part of the field; a front end binds
/// qualified names (`t.col`) with its own scope while it lowers.
///
/// `T` is the type vocabulary: [`FieldDataType`] on an operator edge (the
/// default, and what [`Schema::fields`] holds), plain [`DataType`] for the
/// nested element fields of [`DataType::List`] / [`DataType::Struct`], which
/// can never carry summary state.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Field<T = FieldDataType> {
    /// Field name as it appears in the producer's output. PromQL leaves
    /// produce label-name + the synthetic `value` / `timestamp` columns;
    /// SQL leaves carry their `information_schema` names.
    pub name: String,
    pub dtype: T,
    /// Whether NULL values are allowed in this field. PromQL value
    /// columns are non-nullable; SQL columns inherit their DDL nullability.
    pub nullable: bool,
}

impl<T> Field<T> {
    pub fn new(name: impl Into<String>, dtype: T, nullable: bool) -> Self {
        Self {
            name: name.into(),
            dtype,
            nullable,
        }
    }

    /// A reference to this field by its name.
    pub fn column_ref(&self) -> crate::ir::scalar::ColumnRef {
        crate::ir::scalar::ColumnRef::Named(self.name.clone())
    }
}

impl Field<FieldDataType> {
    /// A field carrying an ordinary readable value.
    pub fn plain(name: impl Into<String>, dtype: DataType, nullable: bool) -> Self {
        Self::new(name, FieldDataType::Plain(dtype), nullable)
    }

    /// The value type of a plain field; `None` for summary / accumulator state.
    pub fn plain_dtype(&self) -> Option<&DataType> {
        match &self.dtype {
            FieldDataType::Plain(dtype) => Some(dtype),
            _ => None,
        }
    }

    /// Whether this field carries an ordinary readable value.
    pub fn is_plain(&self) -> bool {
        matches!(self.dtype, FieldDataType::Plain(_))
    }

    /// The value type of a plain field; panics on summary / accumulator
    /// state. For code that has already established the field is plain
    /// (front ends, scalar type inference over value columns).
    pub fn expect_plain_dtype(&self) -> &DataType {
        self.plain_dtype().unwrap_or_else(|| {
            panic!(
                "field `{}` carries summary state ({:?}), not a plain value",
                self.name, self.dtype
            )
        })
    }
}

impl From<Field<DataType>> for Field<FieldDataType> {
    fn from(field: Field<DataType>) -> Self {
        Self {
            name: field.name,
            dtype: FieldDataType::Plain(field.dtype),
            nullable: field.nullable,
        }
    }
}

/// What a schema field carries: an ordinary readable value, or the summary /
/// exact-accumulator state produced by a `SummaryAgg`.
///
/// Every non-`Plain` variant is a summary type: its family (the variant) and
/// its algorithm, so the type system can reject merges of incompatible
/// summaries at plan construction time — a `SummaryMerge` over `Sketch(KLL)`
/// and `Sketch(CountMinSketch)` inputs is a plan-time error, and a `Sketch(…)` can never
/// be confused for a `SummarySample(…)` even though both are "opaque summary
/// state" at a glance.
///
/// "Sample" means two things in the planner, and the names keep them apart:
/// a *raw data sample* is one timestamped value of a time series as it
/// arrives (a time-series `Scan`'s rows), and a *summary sample* is the subset of
/// input rows a sampling summary family keeps as its state
/// ([`FieldDataType::SummarySample`], [`SamplingKind`]).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum FieldDataType {
    /// An ordinary, readable value — the closed vocabulary of [`DataType`].
    Plain(DataType),
    /// Exact, mergeable accumulator state (`Sum`/`Count`/`Min`/`Max`/`Rate`/
    /// `Increase`). Value consumers require an explicit finalization boundary.
    ExactAggregate(ExactKind, ExactParams),
    /// Approximate sketch state (KLL/CMS/HLL/…, and the `Hydra*` algorithms,
    /// one structure shared by every subpopulation), evaluated by a
    /// `SummaryEstimate`. θ is not part of the type, so states of one
    /// algorithm are one memo group whatever their size; θ is a candidate's
    /// `LogicalProperties::parameters` (concepts doc, section 1).
    Sketch(SketchAlgorithm),
    /// A summary sample: the subset of input rows a [`SamplingKind`] keeps,
    /// such as a reservoir. Not raw data samples. Serialized as `Sample`.
    #[serde(rename = "Sample")]
    SummarySample(SamplingKind, SamplingParams),
    /// Wavelet-transform summary state (a coefficient vector).
    Wavelet(WaveletKind, WaveletParams),
    /// Fitted statistical/parametric-model summary state.
    StatModel(StatModelKind, StatModelParams),
}

impl FieldDataType {
    /// The state of exact accumulator `kind`, with its parameters (none has
    /// any, so they mirror `kind`).
    pub fn exact(kind: ExactKind) -> Self {
        let params = match kind {
            ExactKind::Sum => ExactParams::Sum,
            ExactKind::Count => ExactParams::Count,
            ExactKind::Min => ExactParams::Min,
            ExactKind::Max => ExactParams::Max,
            ExactKind::Counter => ExactParams::Counter,
            ExactKind::IRate => ExactParams::IRate,
            ExactKind::Last => ExactParams::Last,
            ExactKind::LastOrStaleMarker => ExactParams::LastOrStaleMarker,
            ExactKind::Avg => ExactParams::Avg,
        };
        FieldDataType::ExactAggregate(kind, params)
    }

    pub(crate) fn is_plain(&self) -> bool {
        matches!(self, FieldDataType::Plain(_))
    }

    pub(crate) fn plain(&self) -> Option<&DataType> {
        match self {
            FieldDataType::Plain(dtype) => Some(dtype),
            _ => None,
        }
    }
}

impl From<DataType> for FieldDataType {
    fn from(dtype: DataType) -> Self {
        FieldDataType::Plain(dtype)
    }
}

impl PartialEq<DataType> for FieldDataType {
    fn eq(&self, other: &DataType) -> bool {
        matches!(self, FieldDataType::Plain(dtype) if dtype == other)
    }
}

/// Plain value types. Summary state is a [`FieldDataType`] concern.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DataType {
    /// Bottom type for NULL-only values and empty collection elements.
    Null,
    /// 64-bit signed integer. Counter columns, group-cardinality outputs.
    Int64,
    /// 64-bit IEEE-754 float. Quantile / Avg / Sum-over-floats output.
    Float64,
    /// UTF-8 string. PromQL label values, SQL `VARCHAR` / `TEXT`.
    Utf8,
    /// Boolean — predicate output, `unless` / `and` / `or` PromQL ops.
    Bool,
    /// Wall-clock timestamp. PromQL leaves carry exactly one of these
    /// (the `time_index` column); SQL leaves may or may not.
    Timestamp,
    /// The type of a [`ScalarValue::Interval`](crate::ir::scalar::expr_ir::ScalarValue::Interval) — a calendar duration, not an
    /// instant. Carried so `infer_expr_type` can give an interval literal a
    /// type and type `Timestamp ± Interval`; no column is ever declared with it.
    Interval,
    /// Calendar date with no time-of-day — SQL `DATE`, Arrow `Date32`/`Date64`.
    /// Distinct from `Timestamp` because a `CAST(… AS DATE)` is a real type
    /// change DataFusion keeps in the plan: collapsing the two here would make
    /// the bridge lossy in the one direction (`dtype_to_arrow`) that registers
    /// catalog tables.
    Date,
    /// Variable-length sequence. The existing column contract preserves the
    /// element field name, type, and nullability.
    List { element: Box<Field<DataType>> },
    /// Ordered named fields, including each field's independent nullability.
    Struct { fields: Vec<Field<DataType>> },
    /// SQL map entries with non-null keys and explicitly nullable values.
    Map {
        key: Box<DataType>,
        value: Box<DataType>,
        value_nullable: bool,
    },
}

/// Per-edge schema. Flowing between any two operators, on every node's
/// input and output.
///
/// `unique_keys` is metadata for reuse-aware planning: each inner `Vec<ColumnId>`
/// is a set of column indices that together uniquely identify rows. The
/// outer `Vec` allows multiple unique-key sets (primary key + another
/// unique constraint). Populated by per-node input/output spec —
/// `Aggregate { by, .. }` emits `unique_keys = [by]`; `Dedup { cols }`
/// adds `cols`; most other nodes pass through.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct Schema {
    /// Fields flowing on this edge, in positional order.
    pub fields: Vec<Field>,
    /// Index into `fields` for the time axis, if any. PromQL leaves
    /// always carry one; SQL leaves may or may not.
    #[serde(default)]
    pub time_index: Option<ColumnId>,
    /// Unique-key sets — each inner vec is a tuple of column indices
    /// that together uniquely identifies a row. Empty `Vec` means
    /// "no provable unique constraint" (the conservative default).
    #[serde(default)]
    pub unique_keys: Vec<Vec<ColumnId>>,
    /// Whether this schema **completely enumerates** the columns at this point.
    ///
    /// - `true` (**closed**): there are no columns beyond these — a catalog-backed
    ///   SQL source, or an output fully determined by an `Aggregate`/`Project`.
    /// - `false` (**open**): a dynamic / superset schema — the runtime row may
    ///   carry more columns than are listed (a schemaless PromQL leaf lists only
    ///   the `(ts, value)` floor + the labels the query references).
    ///
    /// This mirrors Apache Calcite's `DynamicRecordType` (schema-on-read): the
    /// schema starts open at a schemaless leaf and is **frozen to closed** by the
    /// first operator that fully determines its output columns (`Aggregate` /
    /// `Project`). Consumers needing completeness (label validation, full-output
    /// enumeration, cardinality for the cost model) must check this; positional
    /// resolution does not care. **Invariant: open ⇒ do not apply closed-world
    /// validation** (PromQL tolerates unknown labels). Defaults to `false` (open)
    /// — the conservative choice when completeness is unknown.
    #[serde(default)]
    pub closed: bool,
}

/// Reserved physical row column carrying canonical JSON of a complete PromQL
/// label map. `$` cannot occur in a user PromQL label name.
pub const PROMQL_SERIES_IDENTITY: &str = "$promql_series_identity";

/// Whether `field` holds a whole label set: the series identity or a label
/// map. A `without` grouping computes such a kept column, its labels less
/// the excluded ones and `__name__`, instead of copying it: under
/// `without (instance)` the identity `{__name__=m, job=a, instance=1}`
/// becomes `{job=a}`, while a kept `job` column is copied.
pub fn is_label_set_column(field: &Field) -> bool {
    field.name == PROMQL_SERIES_IDENTITY
        || matches!(field.dtype, FieldDataType::Plain(DataType::Map { .. }))
}

impl Schema {
    /// The type of the summary state this schema carries: its first field
    /// that is not a plain value, e.g. `Sketch(KLL)` for a KLL state keyed
    /// by series; `None` for rows of plain values.
    pub fn summary_state_type(&self) -> Option<&FieldDataType> {
        self.fields
            .iter()
            .find(|field| !field.is_plain())
            .map(|field| &field.dtype)
    }

    pub fn has_promql_series_identity(&self) -> bool {
        self.closed
            && self.fields.iter().any(|field| {
                field.name == PROMQL_SERIES_IDENTITY
                    && field.dtype == DataType::Utf8
                    && !field.nullable
            })
    }

    /// Construct a `Schema` from fields alone — no time index, no
    /// unique-key constraint. Used by `Scan` over a tabular source
    /// when the catalog supplies no primary-key metadata.
    pub fn new(fields: Vec<Field>) -> Self {
        Self {
            fields,
            time_index: None,
            unique_keys: Vec::new(),
            closed: false,
        }
    }

    /// Construct a `Scan`-style schema with explicit `time_index` +
    /// inferred unique keys (e.g. PromQL leaves: `[time_index, label_set]`).
    pub fn with_time_index(
        fields: Vec<Field>,
        time_index: ColumnId,
        unique_keys: Vec<Vec<ColumnId>>,
    ) -> Self {
        Self {
            fields,
            time_index: Some(time_index),
            unique_keys,
            closed: false,
        }
    }

    /// The schema of a summary-planning node: `fields` and a time axis, no
    /// unique-key claim, closed. The shape every post-ASAP operator output
    /// carried before pre- and post-ASAP schemas were one type.
    pub fn lifted(fields: Vec<Field>, time_index: Option<ColumnId>) -> Self {
        Self {
            fields,
            time_index,
            unique_keys: Vec::new(),
            closed: true,
        }
    }

    /// Whether every field carries an ordinary readable value.
    pub fn is_all_plain(&self) -> bool {
        self.fields.iter().all(Field::is_plain)
    }

    /// Look up a field by name (first match). `None` if not present.
    pub fn column_id(&self, name: &str) -> Option<ColumnId> {
        self.fields.iter().position(|c| c.name == name)
    }

    /// Whether this schema has *any* provable unique key.
    #[cfg(any(test, feature = "test-support"))]
    pub fn has_unique_key(&self) -> bool {
        !self.unique_keys.is_empty()
    }

    /// Append `cols` as an additional unique-key set if not already present.
    /// Used by `Dedup { cols }`: "the input schema with `unique_keys`
    /// tightened to include `cols`".
    pub(crate) fn add_unique_key(&mut self, cols: Vec<ColumnId>) {
        if !self.unique_keys.contains(&cols) {
            self.unique_keys.push(cols);
        }
    }
}

// ── Tests ─────────────────────────────────────────────────────────────────────

/// Whether a view of `schema` holds an exact state whose value depends on
/// the order of its samples: a counter (its merge needs inputs consecutive
/// in time, for its resets) or an instant rate (its last two samples have
/// no merge). A latest sample is not: of two states, the later sample
/// wins in any order; of two at one time, the one merged first, so a late
/// sample sent again at a window's latest time leaves it, as Prometheus
/// keeps the first sample at a time. Such a view is not built from a source's
/// partials (the source phase's rule (e)), and its windows are computed again from raw samples when
/// late ones come. The one rule the source phase, the data plane's late
/// merges and its source views use.
pub fn holds_order_sensitive_state(schema: &Schema) -> bool {
    // By kind, not ASAPPlanner's `merges_groups`: it is false for a latest
    // sample too (its merge takes windows of one series), yet that merge
    // does not depend on their order.
    schema.fields.iter().any(|field| match field.dtype {
        FieldDataType::ExactAggregate(kind, _) => match kind {
            ExactKind::Counter | ExactKind::IRate => true,
            ExactKind::Sum
            | ExactKind::Count
            | ExactKind::Min
            | ExactKind::Max
            | ExactKind::Last
            | ExactKind::LastOrStaleMarker
            // A running mean's windows merge in any order (to rounding).
            | ExactKind::Avg => false,
        },
        _ => false,
    })
}

#[cfg(test)]
mod tests;
