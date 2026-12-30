//! The pre-ASAP aggregation-intent vocabulary — "what to compute, not how".
//!
//! This IR carries intent ("compute a quantile"); an accuracy target belongs
//! to the query, not to a measure. The choice between `HashAgg` / `SortAgg` / `SketchAgg(KLL{k=200})` is a
//! post-ASAP cost-aware decision, not encoded here.
//!
//! `AggIntent::TopK` is a first-class *intent*: "the k most frequent keys by
//! value." Like `Quantile`, the exact-vs-approximate realisation — an exact
//! heap / sort+limit or a heavy-hitter sketch — is a post-ASAP cost-aware
//! decision, not encoded here. The semantic distinction that *is* made at lowering is
//! intent vs operator: a heavy-hitter aggregate becomes `TopK`, whereas a
//! generic `ORDER BY value LIMIT k` stays as the `NonASAPOp::Sort + Limit`
//! operator pair.

use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

use crate::ir::schema::{ColumnId, DataType, Field, FieldDataType};
use crate::ir::Slot;

/// "What to compute" — the vocabulary the planner pivots on.
///
/// Grouping for `TopK` rides on the enclosing `NonASAPOp::Aggregate`'s `reduction`
/// (positional `ColumnId`s), like every other aggregate; the intent itself
/// carries only `k`.
///
/// The single-column reducers (`Sum` / `Min` / `Max` / `Avg` / `StdDev` /
/// `Variance` / `Quantile`) carry `col: Option<C>` — the input
/// column they reduce, generic over the column-reference state the same way
/// the rest of the vocabulary is: positional `ColumnId` once bound (the
/// default, and every existing use of the bare `AggIntent` name), or an
/// unresolved name-based `ColumnRef` for a front end constructing this
/// intent directly, before name resolution (`asap_frontend_common`) has run.
/// `None` is the PromQL convention "the time-series sample value"; SQL
/// `SUM(bytes), AVG(latency)` sets distinct `Some(_)`s so a multi-aggregate
/// node binds each reducer to the right column, and `plan::bind` knows which
/// column to summarise over. `Cardinality` and `PearsonCorr` read
/// more than one column, so they carry their own lists; [`input_cols`] is the
/// arity-agnostic accessor every consumer goes through.
///
/// [`input_cols`]: AggIntent::input_cols
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
#[serde(bound(serialize = "C: Serialize", deserialize = "C: Deserialize<'de>"))]
pub enum AggIntent<C = ColumnId> {
    // ── Data-model-agnostic ──────────────────────────────────────────────
    Count,
    Sum {
        col: Option<C>,
    },
    Min {
        col: Option<C>,
    },
    Max {
        col: Option<C>,
    },
    Avg {
        col: Option<C>,
    },
    /// Sample standard deviation when `population == false`; population stddev
    /// otherwise. PromQL `stddev` / `stddev_over_time`; SQL `STDDEV(col)`.
    StdDev {
        col: Option<C>,
        population: bool,
    },
    /// Variance — PromQL `stdvar` / `stdvar_over_time`; SQL `VARIANCE(col)`.
    Variance {
        col: Option<C>,
        population: bool,
    },
    /// Pearson correlation — SQL `CORR(left, right)`. The only aggregate with
    /// two value inputs; both references take part in binding and dependency
    /// tracking, so neither is reachable through `input_col`.
    PearsonCorr {
        left: C,
        right: C,
    },
    /// φ-quantile of `col`. SQL `approx_percentile_cont(col, φ)` and
    /// `median(col)` (φ=0.5); PromQL `quantile(φ, …)` leaves `col` as `None`
    /// (the sample value).
    Quantile {
        col: Option<C>,
        #[serde(with = "crate::ir::free_variable::slot_f64")]
        q: Slot<f64>,
    },
    /// Heavy-hitter top-k. The group-by keys live on
    /// the enclosing `Aggregate.by`.
    //
    // Unlike `Quantile`/`Cardinality`, `TopK` ranks by the *aggregate output*
    // rather than a base column, so it carries no `col` — see ProjectASAP/ASAPPlanner#13 / ProjectASAP/ASAPPlanner#25.
    TopK {
        k: Slot<usize>,
    },
    /// Distinct count over `cols`, in argument order. One column is SQL
    /// `COUNT(DISTINCT col)`; several count distinct *tuples*
    /// (`COUNT(DISTINCT a, b)`), which is not the distinct count of any one of
    /// them. Empty is the PromQL convention "the sample value" — `count_values`
    /// and `distinct_over_time` leave it so.
    Cardinality {
        cols: Vec<C>,
    },
    /// L2 norm of the frequency vector of distinct input values.
    FrequencyL2 {
        col: Option<C>,
    },
    /// Shannon entropy in bits of the frequency distribution of input values.
    FrequencyEntropy {
        col: Option<C>,
    },

    // ── Time-series streaming derivatives ────────────────────────────────
    // Counter-reset adjustment; not equivalent to Sum/Count over a window.
    // The temporal range lives on the enclosing `NonASAPOp::TimeRange` node,
    // not in the intent — this keeps the intent vocabulary range-agnostic.
    Rate,
    /// PromQL `irate(v[w])` — reset-aware rate from the final two samples.
    /// Distinct from [`Rate`](Self::Rate), which extrapolates across the range.
    IRate,
    Increase,

    // ── Counter-derivative / range-vector functions (issue ProjectASAP/ASAPPlanner#44) ──────────
    // All per-series, label-preserving reductions of a single series' range
    // window to one value; the window rides on the enclosing `TimeRange`.
    // Each has distinct semantics and is deliberately NOT aliased to
    // `Rate`/`Increase`/`Count`.
    /// PromQL `changes(v[w])` — number of times the value changed in the window.
    Changes,
    /// PromQL `delta(v[w])` — difference between the first and last sample
    /// (gauge semantics; not counter-reset-adjusted).
    Delta,
    /// PromQL `idelta(v[w])` — difference between the last two samples.
    IDelta,
    /// PromQL `deriv(v[w])` — per-second derivative via simple linear
    /// regression over the window (gauges).
    Deriv,
    /// PromQL `resets(v[w])` — number of counter resets in the window.
    Resets,
    /// PromQL `predict_linear(v[w], t)` — linear-regression extrapolation of
    /// the value `t` seconds into the future.
    PredictLinear {
        /// The prediction horizon in seconds (the 2nd, scalar argument).
        #[serde(with = "crate::serde_f64")]
        seconds: f64,
    },
    /// PromQL `double_exponential_smoothing(v[w], sf, tf)` — Holt-Winters
    /// double-exponential smoothing.
    DoubleExpSmoothing {
        /// Data (level) smoothing factor `sf` ∈ (0, 1).
        #[serde(with = "crate::serde_f64")]
        smoothing: f64,
        /// Trend smoothing factor `tf` ∈ (0, 1).
        #[serde(with = "crate::serde_f64")]
        trend: f64,
    },

    // ── Native-histogram accessors (issue ProjectASAP/ASAPPlanner#43) ───────────────────────────
    // Per-series extractions from a native-histogram instant vector — one
    // float per series, label-preserving. (Classic `le`-bucket
    // `histogram_quantile` stays a `Quantile` over the bucketed vector.)
    /// PromQL `histogram_count(v)` — observation count of each native histogram.
    HistogramCount,
    /// PromQL `histogram_sum(v)` — sum of observations.
    HistogramSum,
    /// PromQL `histogram_avg(v)` — mean (`sum/count`).
    HistogramAvg,
    /// PromQL `histogram_stddev(v)` — standard deviation of observations.
    HistogramStdDev,
    /// PromQL `histogram_stdvar(v)` — variance of observations.
    HistogramStdVar,
    /// PromQL `histogram_fraction(lower, upper, v)` — fraction of observations
    /// in `[lower, upper]`.
    HistogramFraction {
        #[serde(with = "crate::serde_f64")]
        lower: f64,
        #[serde(with = "crate::serde_f64")]
        upper: f64,
    },
    /// PromQL `histogram_quantile(φ, <le-bucketed vector>)` — the φ-quantile
    /// interpolated from classic cumulative `le` buckets. Distinct from the
    /// generic [`Quantile`](Self::Quantile) the *native*-histogram form lowers
    /// to: this is exact bucket interpolation, not a sketch-able quantile, so it
    /// carries no accuracy target and is a cross-series reduction over `le`
    /// (issue ProjectASAP/ASAPPlanner#43).
    ///
    /// PromQL groups the enclosing `Aggregate` `without([le])`: one histogram
    /// is the set of series that differ only in `le`. The output drops `le`
    /// and `__name__`. `le` names the bucket-bound column so that execution
    /// need not guess it from the grouping keys.
    HistogramQuantile {
        #[serde(with = "crate::serde_f64")]
        q: f64,
        le: C,
    },

    /// A per-sample element-wise math / trig transform (issue ProjectASAP/ASAPPlanner#45) — `abs`,
    /// `ceil`, `sqrt`, `ln`, `clamp_max`, the trig family, … Label-preserving:
    /// one value out per input sample. (`pi()` is a constant, lowered to a
    /// scalar leaf, not this.)
    Math(MathFunc),

    // ── Presence functions (issue ProjectASAP/ASAPPlanner#47) ───────────────────────────────────
    // `absent`/`present_over_time` — the value/emptiness of the argument
    // determines the output.
    /// PromQL `absent(v)` — a 1-sample vector of value 1 when the instant
    /// vector `v` has no sample, else empty. A cross-series reduction to one
    /// result with no grouping keys (`Reduction::Reduce` by nothing), so it
    /// answers even when its input has no row.
    Absent {
        /// The labels of the synthesized sample, label name → value: those of
        /// `v`'s equality matchers, as Prometheus derives them (empty unless
        /// `v` is a selector). The output schema has one `Utf8` column per
        /// label, in name order, before the value.
        #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
        labels: BTreeMap<String, String>,
    },
    /// PromQL `absent_over_time(v[w])` — `absent` over a range vector.
    AbsentOverTime,
    /// PromQL `present_over_time(v[w])` — value 1 per series that has any sample
    /// in the range (per-series).
    PresentOverTime,

    /// A time / calendar accessor (issue ProjectASAP/ASAPPlanner#46) — `timestamp`, `minute`, `hour`,
    /// `day_of_week`, … over each sample's timestamp (or, for the no-arg forms,
    /// over the evaluation time). Label-preserving per-series value transform.
    /// (`time()` is the evaluation time itself — a `ScalarExpr::EvalTimestamp` leaf,
    /// not this.)
    TimeFn(TimeFunc),

    // ── Extended aggregation operators (issue ProjectASAP/ASAPPlanner#49) ───────────────────────
    /// PromQL `group(v)` — a constant `1` per group ("group presence"). The
    /// grouping keys ride on the enclosing `Aggregate.by`. Deliberately NOT
    /// aliased to `Sum`/`Count`: the output value is always 1, independent of
    /// the input values (folding it onto `Sum` would change the result).
    Group,
    /// PromQL `count_values("l", v)` — group the input series by their sample
    /// *value* and count each distinct value, emitting that value as a new
    /// label `l`. Output = one series per distinct value, with labels
    /// `by-keys ∪ {l}` and value = the count. Unlike every other reducer this
    /// adds a synthesized `Utf8` label column, so `Aggregate` schema derivation
    /// special-cases it (two output columns, not one).
    CountValues {
        /// The name of the synthesized label carrying the stringified value.
        label: String,
    },

    // ── Additional range-vector reducers (issue ProjectASAP/ASAPPlanner#51) ─────────────────────
    // All per-series, label-preserving reductions of a single series' range
    // window to one value; the window rides on the enclosing `TimeRange`.
    /// PromQL `last_over_time(v[w])` — the most recent sample in the window.
    LastOverTime,
    /// PromQL `first_over_time(v[w])` — the oldest sample in the window.
    FirstOverTime,
    /// PromQL `mad_over_time(v[w])` — median absolute deviation over the window.
    MadOverTime,
    /// PromQL `ts_of_min_over_time(v[w])` — timestamp of the minimum sample.
    TsOfMinOverTime,
    /// PromQL `ts_of_max_over_time(v[w])` — timestamp of the maximum sample.
    TsOfMaxOverTime,
    /// PromQL `ts_of_first_over_time(v[w])` — timestamp of the first sample.
    TsOfFirstOverTime,
    /// PromQL `ts_of_last_over_time(v[w])` — timestamp of the last sample.
    TsOfLastOverTime,

    /// A deployment-model-specific intent this core vocabulary doesn't
    /// (and shouldn't) know the shape of. A first step toward an explicit
    /// registration API for extending query / sketch /
    /// primitive / data types, applied to this IR: rather than growing
    /// `AggIntent` for every capability a single deployment model needs
    /// (which would turn this shared vocabulary into a dumping ground —
    /// core only grows for intents ≥2 deployment models actually use),
    /// a deployment model that needs something core doesn't have carries
    /// it here, tagged by its own `kind` string, and owns all
    /// interpretation of `payload` itself.
    ///
    /// Core treats this opaquely: [`AggIntent::is_per_series`] returns `false`,
    /// `AggIntent::input_col` returns `None`, and
    /// `AggIntent::output_column` names the output column after `kind`
    /// with an unconstrained `Utf8` type — a deployment model that binds
    /// `Extension` intents is expected to override/re-derive the schema
    /// itself rather than rely on core's generic guess. SQL arg selectors are
    /// recognized by `arg_selector_columns`; aggregate schema derivation uses
    /// their selected argument type instead of this generic fallback.
    Extension {
        /// Deployment-model-chosen tag, e.g. `"frequency"`. No registry —
        /// collisions across deployment models are the deployment models'
        /// problem to avoid (namespace by deployment model name if needed).
        /// Named `ext_kind`, not `kind` — `kind` is already the enum's own
        /// internal serde tag field name and would collide.
        ext_kind: String,
        /// Opaque to core; the owning deployment model defines and
        /// (de)serializes its own shape here.
        #[serde(default)]
        payload: serde_json::Value,
    },
}

/// Time / calendar accessor functions (issue ProjectASAP/ASAPPlanner#46), evaluated over a timestamp.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "fn", rename_all = "snake_case")]
pub enum TimeFunc {
    /// `timestamp(v)` — the sample's own timestamp as a value.
    Timestamp,
    Minute,
    Hour,
    DayOfWeek,
    DayOfMonth,
    DayOfYear,
    Month,
    Year,
    DaysInMonth,
}

/// The element-wise math / trig functions (issue ProjectASAP/ASAPPlanner#45). Unary over the sample
/// value unless a variant carries scalar params (`clamp*`, `round`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "fn", rename_all = "snake_case")]
pub enum MathFunc {
    Abs,
    Ceil,
    Floor,
    Exp,
    Ln,
    Log2,
    Log10,
    Sqrt,
    Sgn,
    Sin,
    Cos,
    Tan,
    Asin,
    Acos,
    Atan,
    Sinh,
    Cosh,
    Tanh,
    Asinh,
    Acosh,
    Atanh,
    /// `deg(v)` — radians → degrees.
    Deg,
    /// `rad(v)` — degrees → radians.
    Rad,
    /// `round(v, to_nearest)` — nearest multiple of `to_nearest` (default 1).
    Round {
        #[serde(with = "crate::serde_f64")]
        to_nearest: f64,
    },
    /// `clamp(v, min, max)`.
    Clamp {
        #[serde(with = "crate::serde_f64")]
        min: f64,
        #[serde(with = "crate::serde_f64")]
        max: f64,
    },
    /// `clamp_min(v, min)`.
    ClampMin {
        #[serde(with = "crate::serde_f64")]
        min: f64,
    },
    /// `clamp_max(v, max)`.
    ClampMax {
        #[serde(with = "crate::serde_f64")]
        max: f64,
    },
}

// `requires` / `is_per_series` / `output_column` never read `col`'s value —
// only its presence via a `{ .. }` pattern — so, unlike schema derivation
// (which needs bound positions), nothing stops these from being generic
// over every `C`. And a front end constructing `AggIntent<ColumnRef>`
// directly does need `is_per_series` pre-binding — it decides
// the `PerEntity`/`Reduce` reduction shape right at construction time (see
// `asap_frontend_promql::promql::reduction_for`) — so they stay generic
// alongside `input_col`, in one `impl<C>` block.
impl AggIntent<ColumnId> {
    /// The measure's kind as its JSON `kind` names it, without its
    /// arguments: `"rate"` for `Rate`, `"quantile"` for `Quantile { q: 0.99,
    /// .. }`. Measured operation costs and deployment exclusions name
    /// measures by it.
    pub fn kind_name(&self) -> String {
        serde_json::to_value(self)
            .ok()
            .and_then(|value| value.get("kind")?.as_str().map(str::to_owned))
            .unwrap_or_else(|| format!("{self:?}"))
    }

    /// Whether `name` is the JSON `kind` of some measure: `"rate"` is,
    /// `"rte"` is not. A kind whose measure has arguments (`"quantile"`)
    /// counts, although `{"kind": "quantile"}` alone is not a measure.
    pub fn is_kind_name(name: &str) -> bool {
        match serde_json::from_value::<Self>(serde_json::json!({ "kind": name })) {
            Ok(_) => true,
            // Serde names an unknown tag `unknown variant`; any other error
            // is a known kind missing its arguments.
            Err(error) => !error.to_string().starts_with("unknown variant"),
        }
    }

    /// This intent with every column renumbered by `column`: the value
    /// columns of [`input_cols`](AggIntent::input_cols) and
    /// `histogram_quantile`'s `le`. `Sum { col: Some(1) }` under a renumbering
    /// that moves column 1 to 2 is `Sum { col: Some(2) }`. An `Extension`
    /// names its columns, so it is unchanged.
    pub(crate) fn map_columns(&self, column: &mut impl FnMut(ColumnId) -> ColumnId) -> Self {
        let mapped: Result<_, std::convert::Infallible> =
            self.try_map_cols(&mut |&c| Ok(column(c)));
        let Ok(mapped) = mapped;
        mapped
    }

    /// Resolve the existing SQL arg-selector extension using its child schema.
    /// The tuple is (selected value column, ordering column).
    /// Unknown extensions remain owned by their deployment model. Recognized
    /// malformed selectors fail instead of acquiring a fabricated output type.
    pub(crate) fn arg_selector_columns(
        &self,
        schema: &crate::ir::schema::Schema,
    ) -> Result<Option<(ColumnId, ColumnId)>, String> {
        let Self::Extension { ext_kind, payload } = self else {
            return Ok(None);
        };
        if !matches!(ext_kind.as_str(), "arg_max" | "arg_min") {
            return Ok(None);
        }
        let fields = payload
            .as_object()
            .ok_or("arg selector payload must be an object")?;
        if fields.len() != 2 {
            return Err("arg selector requires arg_col and val_col only".into());
        }
        let resolve = |field: &str| -> Result<ColumnId, String> {
            let reference: crate::ir::scalar::expr_ir::ColumnRef = serde_json::from_value(
                fields
                    .get(field)
                    .ok_or_else(|| format!("missing arg selector {field}"))?
                    .clone(),
            )
            .map_err(|e| e.to_string())?;
            crate::ir::scalar::column_resolution::resolve_column_ref(&reference, schema)
                .map_err(|e| e.to_string())
        };
        Ok(Some((resolve("arg_col")?, resolve("val_col")?)))
    }
}

impl<C: Clone> AggIntent<C> {
    /// Whether this range function's result keeps the series' metric name:
    /// Prometheus keeps it for `last_over_time` and `first_over_time` only,
    /// which act like selectors. `last_over_time(up[5m])` is still `up`;
    /// `rate(requests_total[5m])` has no `__name__`.
    pub fn keeps_metric_name(&self) -> bool {
        matches!(self, AggIntent::LastOverTime | AggIntent::FirstOverTime)
    }

    /// Whether this is a *per-series* reduction — it reduces a single series'
    /// samples over its range window (one value out per series), so it does
    /// **not** collapse across series and every label column is preserved.
    /// `rate`/`increase` carry their window in the intent. (Cross-series
    /// reductions like `sum`/`avg` over a series set return `false`.)
    pub fn is_per_series(&self) -> bool {
        matches!(
            self,
            Self::Rate
                | Self::IRate
                | Self::Increase
                | Self::Changes
                | Self::Delta
                | Self::IDelta
                | Self::Deriv
                | Self::Resets
                | Self::PredictLinear { .. }
                | Self::DoubleExpSmoothing { .. }
                | Self::HistogramCount
                | Self::HistogramSum
                | Self::HistogramAvg
                | Self::HistogramStdDev
                | Self::HistogramStdVar
                | Self::HistogramFraction { .. }
                | Self::Math(_)
                | Self::AbsentOverTime
                | Self::PresentOverTime
                | Self::TimeFn(_)
                | Self::LastOverTime
                | Self::FirstOverTime
                | Self::MadOverTime
                | Self::TsOfMinOverTime
                | Self::TsOfMaxOverTime
                | Self::TsOfFirstOverTime
                | Self::TsOfLastOverTime
        )
    }
}

impl<C: Clone> AggIntent<C> {
    /// Every value-column dependency, in argument order. The only accessor:
    /// an intent's arity is its own business, so no consumer can ask for "the"
    /// input column of an aggregate that reads two (`PearsonCorr`, a
    /// distinct-tuple `Cardinality`) and silently receive one leg of it.
    ///
    /// An empty list is the implicit input — the PromQL sample value, or an
    /// argument-less aggregate (`Count` / `TopK`). Schema derivation resolves
    /// each reducer's input through this, and `plan::bind` picks what a summary
    /// is built over from it.
    pub fn input_cols(&self) -> Vec<C> {
        match self {
            // `le` is the bucket bound each value is ranked by, not a value.
            AggIntent::HistogramQuantile { .. } => vec![],
            _ => {
                let mut cols = Vec::new();
                let walked: Result<_, std::convert::Infallible> = self.try_map_cols(&mut |col| {
                    cols.push(col.clone());
                    Ok(())
                });
                let Ok(_) = walked;
                cols
            }
        }
    }

    /// This intent with every column it holds mapped by `f`, in argument
    /// order; the first error stops the walk. Every variant is listed, so a
    /// new variant that holds a column must be mapped here: a front end
    /// resolves `Sum { col: Some("value") }` to `Sum { col: Some(1) }` with
    /// it, and series identity realization renumbers `Some(1)` to
    /// `Some(2)` when it inserts a column before it.
    pub fn try_map_cols<D, E>(
        &self,
        f: &mut impl FnMut(&C) -> Result<D, E>,
    ) -> Result<AggIntent<D>, E> {
        let mut col = |c: &Option<C>| c.as_ref().map(&mut *f).transpose();
        Ok(match self {
            AggIntent::Count => AggIntent::Count,
            AggIntent::Sum { col: c } => AggIntent::Sum { col: col(c)? },
            AggIntent::Min { col: c } => AggIntent::Min { col: col(c)? },
            AggIntent::Max { col: c } => AggIntent::Max { col: col(c)? },
            AggIntent::Avg { col: c } => AggIntent::Avg { col: col(c)? },
            AggIntent::StdDev { col: c, population } => AggIntent::StdDev {
                col: col(c)?,
                population: *population,
            },
            AggIntent::Variance { col: c, population } => AggIntent::Variance {
                col: col(c)?,
                population: *population,
            },
            AggIntent::Quantile { col: c, q } => AggIntent::Quantile {
                col: col(c)?,
                q: q.clone(),
            },
            AggIntent::FrequencyL2 { col: c } => AggIntent::FrequencyL2 { col: col(c)? },
            AggIntent::FrequencyEntropy { col: c } => AggIntent::FrequencyEntropy { col: col(c)? },
            AggIntent::PearsonCorr { left, right } => AggIntent::PearsonCorr {
                left: f(left)?,
                right: f(right)?,
            },
            AggIntent::Cardinality { cols } => AggIntent::Cardinality {
                cols: cols.iter().map(&mut *f).collect::<Result<_, _>>()?,
            },
            AggIntent::HistogramQuantile { q, le } => {
                AggIntent::HistogramQuantile { q: *q, le: f(le)? }
            }
            AggIntent::TopK { k } => AggIntent::TopK { k: k.clone() },
            AggIntent::Rate => AggIntent::Rate,
            AggIntent::IRate => AggIntent::IRate,
            AggIntent::Increase => AggIntent::Increase,
            AggIntent::Changes => AggIntent::Changes,
            AggIntent::Delta => AggIntent::Delta,
            AggIntent::IDelta => AggIntent::IDelta,
            AggIntent::Deriv => AggIntent::Deriv,
            AggIntent::Resets => AggIntent::Resets,
            AggIntent::PredictLinear { seconds } => AggIntent::PredictLinear { seconds: *seconds },
            AggIntent::DoubleExpSmoothing { smoothing, trend } => AggIntent::DoubleExpSmoothing {
                smoothing: *smoothing,
                trend: *trend,
            },
            AggIntent::HistogramCount => AggIntent::HistogramCount,
            AggIntent::HistogramSum => AggIntent::HistogramSum,
            AggIntent::HistogramAvg => AggIntent::HistogramAvg,
            AggIntent::HistogramStdDev => AggIntent::HistogramStdDev,
            AggIntent::HistogramStdVar => AggIntent::HistogramStdVar,
            AggIntent::HistogramFraction { lower, upper } => AggIntent::HistogramFraction {
                lower: *lower,
                upper: *upper,
            },
            AggIntent::Math(func) => AggIntent::Math(func.clone()),
            AggIntent::Absent { labels } => AggIntent::Absent {
                labels: labels.clone(),
            },
            AggIntent::AbsentOverTime => AggIntent::AbsentOverTime,
            AggIntent::PresentOverTime => AggIntent::PresentOverTime,
            AggIntent::TimeFn(func) => AggIntent::TimeFn(*func),
            AggIntent::Group => AggIntent::Group,
            AggIntent::CountValues { label } => AggIntent::CountValues {
                label: label.clone(),
            },
            AggIntent::LastOverTime => AggIntent::LastOverTime,
            AggIntent::FirstOverTime => AggIntent::FirstOverTime,
            AggIntent::MadOverTime => AggIntent::MadOverTime,
            AggIntent::TsOfMinOverTime => AggIntent::TsOfMinOverTime,
            AggIntent::TsOfMaxOverTime => AggIntent::TsOfMaxOverTime,
            AggIntent::TsOfFirstOverTime => AggIntent::TsOfFirstOverTime,
            AggIntent::TsOfLastOverTime => AggIntent::TsOfLastOverTime,
            // An extension names its columns in its payload, resolved
            // against the child schema (`arg_selector_columns`).
            AggIntent::Extension { ext_kind, payload } => AggIntent::Extension {
                ext_kind: ext_kind.clone(),
                payload: payload.clone(),
            },
        })
    }
}

impl<C: Clone> AggIntent<C> {
    /// Output column name + type produced by this intent over `input`.
    /// Used by `NonASAPOp::Aggregate`'s schema-derivation rule. The PromQL
    /// convention names the column after the intent kind so consumers can
    /// locate it without an alias lookup.
    pub(crate) fn output_column(&self, input: &Field) -> Field {
        match self {
            AggIntent::Count => col("count", DataType::Int64, false),
            AggIntent::Sum { .. } => col("sum", input.dtype.clone(), false),
            AggIntent::Min { .. } => col("min", input.dtype.clone(), input.nullable),
            AggIntent::Max { .. } => col("max", input.dtype.clone(), input.nullable),
            AggIntent::Avg { .. } => col("avg", DataType::Float64, false),
            // Nullable for a sample (SQL reads NULL for fewer than two
            // values) and over a nullable input (no non-NULL value: NULL);
            // a population over non-NULL values (PromQL's) has a value in
            // every group.
            AggIntent::StdDev { population, .. } => {
                col("stddev", DataType::Float64, !population || input.nullable)
            }
            AggIntent::Variance { population, .. } => {
                col("variance", DataType::Float64, !population || input.nullable)
            }
            // Nullable: correlation is undefined for fewer than two pairs where
            // both inputs are non-null, and for a zero-variance input.
            AggIntent::PearsonCorr { .. } => col("corr", DataType::Float64, true),
            AggIntent::Quantile { q, .. } => col(
                &match q {
                    Slot::Value(q) => format!("quantile_{}", quantile_suffix(*q)),
                    Slot::FreeVariable(free_variable) => format!("quantile_{}", free_variable.0),
                },
                DataType::Float64,
                false,
            ),
            // Ranked rows retain the ranked value's type; the enclosing
            // operator also preserves item identity via schema::topk.
            AggIntent::TopK { k, .. } => col(
                &crate::ir::schema::topk::topk_output_name(k, &[]),
                input.dtype.clone(),
                input.nullable,
            ),
            AggIntent::Cardinality { .. } => col("cardinality", DataType::Int64, false),
            AggIntent::FrequencyL2 { .. } => col("frequency_l2", DataType::Float64, false),
            AggIntent::FrequencyEntropy { .. } => {
                col("frequency_entropy", DataType::Float64, false)
            }
            AggIntent::Rate => col("rate", DataType::Float64, false),
            AggIntent::IRate => col("irate", DataType::Float64, false),
            AggIntent::Increase => col("increase", DataType::Float64, false),
            // Counter-derivative range functions (issue ProjectASAP/ASAPPlanner#44) — all yield one
            // float per series (PromQL values are float64), named after the
            // function so consumers can locate the column without an alias.
            AggIntent::Changes => col("changes", DataType::Float64, false),
            AggIntent::Delta => col("delta", DataType::Float64, false),
            AggIntent::IDelta => col("idelta", DataType::Float64, false),
            AggIntent::Deriv => col("deriv", DataType::Float64, false),
            AggIntent::Resets => col("resets", DataType::Float64, false),
            AggIntent::PredictLinear { .. } => col("predict_linear", DataType::Float64, false),
            AggIntent::DoubleExpSmoothing { .. } => {
                col("double_exponential_smoothing", DataType::Float64, false)
            }
            AggIntent::HistogramCount => col("histogram_count", DataType::Float64, false),
            AggIntent::HistogramSum => col("histogram_sum", DataType::Float64, false),
            AggIntent::HistogramAvg => col("histogram_avg", DataType::Float64, false),
            AggIntent::HistogramStdDev => col("histogram_stddev", DataType::Float64, false),
            AggIntent::HistogramStdVar => col("histogram_stdvar", DataType::Float64, false),
            AggIntent::HistogramFraction { .. } => {
                col("histogram_fraction", DataType::Float64, false)
            }
            AggIntent::HistogramQuantile { .. } => {
                col("histogram_quantile", DataType::Float64, false)
            }
            AggIntent::Math(_) => col("value", DataType::Float64, false),
            AggIntent::Absent { .. } => col("absent", DataType::Float64, false),
            AggIntent::AbsentOverTime => col("absent_over_time", DataType::Float64, false),
            AggIntent::PresentOverTime => col("present_over_time", DataType::Float64, false),
            AggIntent::TimeFn(_) => col("value", DataType::Float64, false),
            // `group` — constant 1 per group.
            AggIntent::Group => col("group", DataType::Float64, false),
            // `count_values` — the *value* column (the per-value count). The
            // synthesized `label` column is added alongside it by `Aggregate`
            // schema derivation, which special-cases this intent.
            AggIntent::CountValues { .. } => col("count", DataType::Int64, false),
            // Additional range reducers (issue ProjectASAP/ASAPPlanner#51) — one float per series,
            // named after the function. The `ts_of_*` variants carry a
            // timestamp-as-float (PromQL values are float64).
            AggIntent::LastOverTime => col("last_over_time", DataType::Float64, false),
            AggIntent::FirstOverTime => col("first_over_time", DataType::Float64, false),
            AggIntent::MadOverTime => col("mad_over_time", DataType::Float64, false),
            AggIntent::TsOfMinOverTime => col("ts_of_min_over_time", DataType::Float64, false),
            AggIntent::TsOfMaxOverTime => col("ts_of_max_over_time", DataType::Float64, false),
            AggIntent::TsOfFirstOverTime => col("ts_of_first_over_time", DataType::Float64, false),
            AggIntent::TsOfLastOverTime => col("ts_of_last_over_time", DataType::Float64, false),
            // Core doesn't know this intent's real output shape — name
            // the column after `kind` and leave the type unconstrained.
            // The owning deployment model is expected to re-derive the
            // real schema itself rather than rely on this generic guess.
            AggIntent::Extension { ext_kind, .. } => col(ext_kind, DataType::Utf8, true),
        }
    }
}

fn col(name: &str, dtype: impl Into<FieldDataType>, nullable: bool) -> Field {
    Field::new(name, dtype.into(), nullable)
}

/// `0.99` → `"0_99"`, `0.5` → `"0_5"`. Used by `Quantile` output naming so
/// `quantile_0_99` is a valid identifier downstream.
fn quantile_suffix(q: f64) -> String {
    let mut s = format!("{q}");
    if let Some(stripped) = s.strip_prefix('-') {
        s = format!("neg_{stripped}");
    }
    s.replace('.', "_")
}

// ── AggIntent helpers ────────────────────────────────────────────────────────

/// What a top-k ranks its groups by — the axis that decides whether the ranking
/// is a sketchable **heavy-hitter** or a generic order-by-value `Sort + Limit`.
///
/// Sketchability follows the *additivity* of the ranking measure, not "count"
/// per se: an additive per-key aggregate admits a single-pass heavy-hitter
/// sketch, while a non-additive one does not. The physical family still
/// depends on update-domain evidence: CMS requires non-negative weights,
/// whereas CountSketch supports signed value updates.
/// Definitions owned specifically by the [`AggIntent::TopK`] operator.
/// Keeping them scoped prevents an operator-local classification from
/// becoming a top-level IR axis.
pub mod topk {
    use super::AggIntent;

    #[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
    pub enum Ranking {
        #[default]
        Frequency,
        WeightedSum,
        NonAdditive,
    }

    impl Ranking {
        pub fn from_aggregate(aggregate: &AggIntent) -> Self {
            match aggregate {
                AggIntent::Count => Self::Frequency,
                AggIntent::Sum { .. } => Self::WeightedSum,
                _ => Self::NonAdditive,
            }
        }

        pub fn is_supported(self, descending: bool) -> bool {
            descending && !matches!(self, Self::NonAdditive)
        }
    }
}

/// Default `Cardinality` intent over the sample value — HLL standard error at
/// precision p=14.
pub fn default_cardinality() -> AggIntent {
    AggIntent::Cardinality { cols: vec![] }
}

/// Default `Quantile` intent over the sample value at φ = `q`, `accuracy = ε 0.01`.
pub fn default_quantile(q: f64) -> AggIntent {
    AggIntent::Quantile {
        col: None,
        q: Slot::Value(q),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ir::schema::{DataType, Field};

    fn c(name: &str, dtype: DataType) -> Field {
        Field::plain(name, dtype, false)
    }

    // Correlation exposes both dependencies and round-trips through serde.
    #[test]
    fn pearson_corr_contract() {
        let intent = AggIntent::PearsonCorr { left: 2, right: 5 };
        assert_eq!(intent.input_cols(), vec![2, 5]);
        let output = intent.output_column(&c("x", DataType::Float64));
        assert_eq!(output.dtype, DataType::Float64);
        assert!(output.nullable);
        let value = serde_json::to_value(&intent).unwrap();
        assert_eq!(value["kind"], "pearson_corr");
        assert_eq!(serde_json::from_value::<AggIntent>(value).unwrap(), intent);
    }

    // A distinct count over a tuple exposes every leg, and reports the same
    // output shape as the one-column form — the count of distinct tuples.
    #[test]
    fn distinct_tuple_cardinality_contract() {
        let intent = AggIntent::Cardinality { cols: vec![2, 5] };
        assert_eq!(intent.input_cols(), vec![2, 5]);
        let output = intent.output_column(&c("x", DataType::Float64));
        assert_eq!(output.name, "cardinality");
        assert_eq!(output.dtype, DataType::Int64);
    }

    #[test]
    fn output_column_names_are_intent_keyed() {
        let v = c("value", DataType::Float64);
        assert_eq!(AggIntent::<ColumnId>::Count.output_column(&v).name, "count");
        assert_eq!(
            AggIntent::<ColumnId>::Sum { col: None }
                .output_column(&v)
                .name,
            "sum"
        );
        assert_eq!(
            AggIntent::<ColumnId>::Quantile {
                col: None,
                q: Slot::Value(0.99)
            }
            .output_column(&v)
            .name,
            "quantile_0_99"
        );
    }

    #[test]
    fn sum_preserves_input_dtype() {
        assert!(matches!(
            AggIntent::<ColumnId>::Sum { col: None }
                .output_column(&c("c", DataType::Int64))
                .dtype,
            FieldDataType::Plain(DataType::Int64)
        ));
    }

    #[test]
    fn additive_heavy_hitter_rule() {
        use topk::Ranking::*;
        // Heavy-hitter iff descending and the ranking measure has a physical
        // heap-sketch realization.
        assert!(Frequency.is_supported(true));
        assert!(!Frequency.is_supported(false));
        assert!(!NonAdditive.is_supported(true));
        assert!(WeightedSum.is_supported(true));
    }

    #[test]
    fn topk_ranking_classifies_aggregate_inputs() {
        use topk::Ranking::*;
        assert_eq!(topk::Ranking::from_aggregate(&AggIntent::Count), Frequency);
        assert_eq!(
            topk::Ranking::from_aggregate(&AggIntent::Sum { col: None }),
            WeightedSum
        );
        assert_eq!(
            topk::Ranking::from_aggregate(&AggIntent::Avg { col: None }),
            NonAdditive
        );
        assert_eq!(
            topk::Ranking::from_aggregate(&AggIntent::Max { col: None }),
            NonAdditive
        );
        // Both additive ranking measures have heap-sketch realizations.
        assert!(Frequency.is_supported(true));
        assert!(WeightedSum.is_supported(true));
        assert!(!NonAdditive.is_supported(true));
    }

    #[test]
    fn input_cols_tracks_only_reducers() {
        assert_eq!(AggIntent::Sum { col: Some(3) }.input_cols(), vec![3]);
        assert!(
            AggIntent::<ColumnId>::Avg { col: None }
                .input_cols()
                .is_empty(),
            "empty = PromQL sample value"
        );
        assert!(AggIntent::<ColumnId>::Count.input_cols().is_empty());
    }

    #[test]
    fn agg_intent_serde_roundtrip() {
        for v in [
            AggIntent::Quantile {
                col: None,
                q: Slot::Value(0.99),
            },
            AggIntent::Quantile {
                col: Some(3),
                q: Slot::Value(0.99),
            },
            AggIntent::Cardinality { cols: vec![2] },
            AggIntent::Cardinality { cols: vec![2, 3] },
            AggIntent::TopK { k: Slot::Value(10) },
        ] {
            let json = serde_json::to_string(&v).unwrap();
            let back: AggIntent = serde_json::from_str(&json).unwrap();
            assert_eq!(v, back);
        }
    }

    // Legacy explicit inputs must fail instead of becoming implicit sample inputs.
    #[test]
    fn cardinality_rejects_legacy_col_payloads() {
        for payload in [
            r#"{"kind":"cardinality","col":2}"#,
            r#"{"kind":"cardinality","col":null}"#,
            r#"{"kind":"cardinality","col":2,"cols":[1]}"#,
        ] {
            assert!(
                serde_json::from_str::<AggIntent>(payload).is_err(),
                "{payload}"
            );
        }
    }
}

#[cfg(test)]
mod arg_selector_contract_tests {
    use super::*;
    use crate::ir::scalar::ColumnRef;
    use crate::ir::schema::Schema;
    #[test]
    fn arg_selector_rejects_missing_or_unresolved_arguments() {
        let schema = Schema::new(vec![Field::plain("value", DataType::Float64, false)]);
        for payload in [
            serde_json::json!({"arg_col": ColumnRef::Named("value".into())}),
            serde_json::json!({"arg_col": ColumnRef::Named("value".into()), "val_col": ColumnRef::Named("missing".into())}),
        ] {
            let intent = AggIntent::Extension {
                ext_kind: "arg_max".into(),
                payload,
            };
            assert!(intent.arg_selector_columns(&schema).is_err());
        }
    }
}
