//! The query workload: each query, its requirements and its recurrence.

use std::collections::BTreeMap;

use crate::accuracy::AccuracyTarget;
use crate::deployment_capabilities::FinalResultsCache;
use crate::ir::operator::AtModifier;
use crate::stages::EvaluationGrid;
use serde::{Deserialize, Serialize};

use super::data::validate_rate;
use super::{
    FreeVariable, FreeVariableDomain, FreeVariableSource, FreeVariableValue, Rate, WorkloadError,
};

/// A raw query string in its source language, before any parsing.
#[derive(Debug, Clone, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct Query(pub String);

/// How often a repeating query fires, in milliseconds.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct RepetitionInterval(pub u32);

/// Milliseconds since the Unix epoch. Workload timestamps use one explicit
/// representation so schedules, observations, and time selections agree.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct TimestampMs(pub u64);

/// A non-negative duration in milliseconds.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct DurationMs(pub u64);

/// SQL dialect variant — different dialects have different syntax and
/// function sets that affect how the query string is parsed.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum SqlDialect {
    #[serde(rename = "datafusion_sql")]
    DataFusionSQL,
    #[serde(rename = "clickhouse_sql")]
    ClickhouseSQL,
    #[serde(rename = "elastic_sql")]
    ElasticSQL,
}

/// Source language of every query in the workload.
/// All queries in a single `QueryWorkload` share the same language.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum QueryLanguage {
    #[serde(rename = "promql")]
    PromQL,
    #[serde(rename = "metricsql")]
    MetricsQL,
    #[serde(rename = "sql")]
    SQL(SqlDialect),
    #[serde(rename = "datafusion")]
    DataFusion,
    #[serde(rename = "elastic_dsl")]
    ElasticDSL,
}

impl QueryLanguage {
    /// Whether this language's queries read time series rather than
    /// tables. PromQL and MetricsQL read time series:
    /// `rate(requests_total[5m])` reads each `requests_total` series, such
    /// as `{instance="a", job="j1"}`. SQL, DataFusion and ElasticDSL read
    /// tables.
    pub fn reads_time_series(&self) -> bool {
        matches!(self, Self::PromQL | Self::MetricsQL)
    }
}

/// Independent accuracy and response-latency constraints attached to one
/// query in the workload.
///
/// JSON: `{"accuracy": {"max_error": 0.01, "accuracy_metric": "rank"}, "max_latency_ms":
/// 200.0, "exact_bounds": true}`. An omitted `accuracy` is
/// [`AccuracyTarget::exact`], an omitted `max_latency_ms` imposes no bound
/// and an omitted `exact_bounds` is `false`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct QueryRequirements {
    /// The accuracy the query's answer must meet.
    #[serde(default = "AccuracyTarget::exact")]
    pub accuracy: AccuracyTarget,
    /// The longest one evaluation may take, in milliseconds; `None` for no
    /// bound.
    #[serde(default)]
    pub max_latency_ms: Option<f64>,
    /// Whether a SQL trailing window keeps each time bound's openness
    /// exactly. `false` (the default): every form is read as `(T - w, T]`,
    /// so `ts >= now() - INTERVAL '5 minutes'` is served from the views of
    /// any 5-minute window; the rows exactly on a bound (`T - 5 min` here)
    /// are not covered by the accuracy target, and the planned query carries
    /// that note. `true`: SQL's rows exactly. A closed start (`>=`,
    /// `BETWEEN`) reads `w + 1 ms` and an open end (`< now()`) shifts the
    /// window back 1 ms, so neither lines up with the views and both are
    /// read from raw rows (a deployment that keeps none gets no plan for
    /// them); only `>` with an optional `<= now()`, already `(T - w, T]`,
    /// is still served from views. SQL only: a PromQL or MetricsQL workload
    /// that sets it is rejected.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub exact_bounds: bool,
}

impl Default for QueryRequirements {
    fn default() -> Self {
        Self {
            accuracy: AccuracyTarget::exact(),
            max_latency_ms: None,
            exact_bounds: false,
        }
    }
}

/// What a query's lowering leaves outside its accuracy target, reported on
/// the planned query so that a reader of its answer knows.
///
/// Example: `SELECT COUNT(*) FROM t WHERE ts >= now() - INTERVAL '10
/// seconds'` without `exact_bounds` is read as `(T - 10 s, T]`; with a row on
/// every whole second it counts 10 where SQL counts 11, and its note is
/// [`AccuracyNote::TrailingWindowBoundaryRows`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AccuracyNote {
    /// A SQL trailing window read as `(T - w, T]` (no
    /// [`QueryRequirements::exact_bounds`]) although its bounds select other
    /// rows on a boundary: a closed start (`>=`, `BETWEEN`) leaves out the
    /// row exactly at `T - w`, an open end (`< now()`) counts the row
    /// exactly at `T`.
    TrailingWindowBoundaryRows,
}

impl AccuracyNote {
    /// The note as one line for a person reading the plan.
    pub fn text(self) -> &'static str {
        match self {
            Self::TrailingWindowBoundaryRows => {
                "trailing window read as (T - w, T]: boundary rows are not covered by the \
                 accuracy target (a row exactly at T - w is left out for >= and BETWEEN, a row \
                 exactly at T is counted for < now()); set exact_bounds to keep each bound"
            }
        }
    }
}

impl std::fmt::Display for AccuracyNote {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.text())
    }
}

/// How far in advance the planner knows that a query will be executed.
/// This describes knowledge of the query, not how often it runs.
///
/// # Example
///
/// A report announced at `1_000` ms and executed later is predictable;
/// an interactive query typed by a user is ad hoc.
///
/// ```
/// use asap_types::workload::{Predictability, TimestampMs};
///
/// let report = Predictability::Predictable {
///     known_at: Some(TimestampMs(1_000)),
/// };
/// let exploration = Predictability::AdHoc;
/// ```
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum Predictability {
    AdHoc,
    Predictable {
        known_at: Option<TimestampMs>,
    },
    #[default]
    Unknown,
}

/// Evidence-backed forecast used when recurrence is not a fixed interval or
/// an explicit schedule. Demand is normalized to invocations per second at
/// the input boundary, so this type never mixes counts and rates.
///
/// # Example
///
/// This estimate predicts ten executions per second. It is usable for five
/// minutes after `observed_at`.
///
/// ```
/// use asap_types::workload::{DemandEstimate, DurationMs, Rate, TimestampMs};
///
/// let estimate = DemandEstimate {
///     expected_rate: Rate(10.0),
///     observed_at: Some(TimestampMs(60_000)),
///     valid_for: Some(DurationMs(5 * 60 * 1_000)),
/// };
/// ```
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DemandEstimate {
    pub expected_rate: Rate,
    pub observed_at: Option<TimestampMs>,
    pub valid_for: Option<DurationMs>,
}

/// How a repeated query is expected to recur.
///
/// # Example
///
/// ```
/// use asap_types::workload::{RepeatedDemand, RepetitionInterval, TimestampMs};
///
/// let dashboard = RepeatedDemand::FixedIntervalAt {
///     interval: RepetitionInterval(10_000),
///     evaluation_phase: TimestampMs(0),
///     requested_fraction: None,
///     exclusive_choice: None,
///     alternative_index: None,
/// };
/// let scheduled = RepeatedDemand::Scheduled(vec![
///     TimestampMs(100_000),
///     TimestampMs(200_000),
/// ]);
/// ```
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RepeatedDemand {
    /// Fixed cadence with a known evaluation phase. The timestamp is any
    /// evaluation endpoint on that cadence, not necessarily its first run.
    /// There is no variant without a phase: Pass 2's chains and Stage 3's
    /// contexts need the evaluation times, and phase 0 is no safe default
    /// (Prometheus staggers rule groups by a hash).
    FixedIntervalAt {
        interval: RepetitionInterval,
        evaluation_phase: TimestampMs,
        /// The fraction of these evaluation times at which a request comes
        /// (an estimate in (0, 1], e.g. a dependent query's trigger
        /// rate); `None`: every one. Request work is costed at this
        /// fraction; the evaluation times (the grid) are unchanged.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        requested_fraction: Option<f64>,
        /// The name of the exclusive choice this query is one alternative
        /// of; `None`: none. At each evaluation time at most one
        /// alternative of a choice is requested (an uncertain operator
        /// mined from history: `count` or `distinct` or `quantile(0.99)`),
        /// each with probability its `requested_fraction`. Without an
        /// `alternative_index` each query is its own alternative; with one,
        /// the queries of one index are one alternative, asked together. A
        /// node several of them read is computed at the sum over its
        /// alternatives of the largest fraction among each alternative's
        /// readers ([`exclusive_choice_fraction`]), not the largest overall.
        /// The queries of one choice share their interval and phase, and
        /// that sum over all of them is at most 1.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        exclusive_choice: Option<String>,
        /// Which alternative of `exclusive_choice` this query is, when the
        /// choice is read by several queries (a SIL named choice): queries
        /// of one index are asked in the same rounds, queries of different
        /// indices never. `None`: each query of the choice is an
        /// alternative of its own (asked alone).
        #[serde(default, skip_serializing_if = "Option::is_none")]
        alternative_index: Option<usize>,
    },
    Scheduled(Vec<TimestampMs>),
    EstimatedRate(DemandEstimate),
}

/// The fraction of times an exclusive choice is asked, from each reader's
/// alternative index and requested fraction: readers of one index are
/// asked together, at the largest of their fractions; different indices,
/// and readers without one, are asked at different times, so they add.
/// `[(Some(0), 0.6), (Some(0), 0.6), (Some(1), 0.4)]` is 1.0; `[(None, 0.3),
/// (None, 0.7)]` is 1.0.
pub fn exclusive_choice_fraction(readers: &[(Option<usize>, f64)]) -> f64 {
    let mut largest_by_index: BTreeMap<usize, f64> = BTreeMap::new();
    let mut unindexed = 0.0;
    for &(index, fraction) in readers {
        match index {
            Some(index) => {
                let largest = largest_by_index.entry(index).or_default();
                *largest = largest.max(fraction);
            }
            None => unindexed += fraction,
        }
    }
    unindexed + largest_by_index.values().sum::<f64>()
}

/// Normalized execution recurrence shared by batch and repeating workload
/// entries. This is independent of [`Predictability`]: a one-time query may
/// be known in advance or ad hoc, and a repeated query may still be uncertain.
///
/// # Example
///
/// ```
/// use asap_types::workload::{QueryRecurrence, RepeatedDemand, RepetitionInterval, TimestampMs};
///
/// let scheduled_once = QueryRecurrence::OneTime {
///     invocations: 1,
///     execute_at: Some(TimestampMs(100_000)),
/// };
/// let every_minute = QueryRecurrence::Repeated(
///     RepeatedDemand::FixedIntervalAt {
///         interval: RepetitionInterval(60_000),
///         evaluation_phase: TimestampMs(0),
///         requested_fraction: None,
///         exclusive_choice: None,
///         alternative_index: None,
///     },
/// );
/// ```
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum QueryRecurrence {
    OneTime {
        invocations: u64,
        execute_at: Option<TimestampMs>,
    },
    Repeated(RepeatedDemand),
    #[default]
    Unknown,
}

impl QueryRecurrence {
    /// The fixed interval at which the query repeats, in milliseconds:
    /// `Some` only for a fixed-interval repetition with a positive interval.
    pub fn fixed_interval_ms(&self) -> Option<u64> {
        match self {
            QueryRecurrence::Repeated(RepeatedDemand::FixedIntervalAt { interval, .. }) => {
                Some(u64::from(interval.0)).filter(|&ms| ms > 0)
            }
            _ => None,
        }
    }

    /// The grid every evaluation with this recurrence and `range_evaluation`
    /// falls on, in milliseconds, anchored at the epoch (every evaluation
    /// time is a multiple of it). The times' grid is the greatest common
    /// divisor of a [`RepeatedDemand::FixedIntervalAt`]'s interval and phase
    /// (every 20 s at phase 5 s is on a 5 s grid), of the scheduled times, or
    /// a one-off query's time. A range evaluation of more than one step also
    /// takes the greatest common divisor with its step, since each run
    /// evaluates at every step up to its end. `None` when the times are not
    /// known: an estimated rate, a one-off query without a time, an unknown
    /// recurrence, or a zero interval. Pass 2's chain widths and the evaluation grids of
    /// Stage 3's contexts, which
    /// [`PhysicalASAPMemoCandidates::delivers_on`](crate::stages::PhysicalASAPMemoCandidates::delivers_on)
    /// reads, both come from it.
    pub fn evaluation_grid_ms(&self, range_evaluation: Option<RangeEvaluation>) -> Option<u64> {
        let times_grid_ms = match self {
            QueryRecurrence::Repeated(RepeatedDemand::FixedIntervalAt {
                evaluation_phase, ..
            }) => greatest_common_divisor(self.fixed_interval_ms()?, evaluation_phase.0),
            QueryRecurrence::Repeated(RepeatedDemand::Scheduled(times)) => times
                .iter()
                .fold(0, |grid_ms, time| greatest_common_divisor(grid_ms, time.0)),
            QueryRecurrence::OneTime {
                execute_at: Some(time),
                ..
            } => time.0,
            QueryRecurrence::Repeated(RepeatedDemand::EstimatedRate(_))
            | QueryRecurrence::OneTime {
                execute_at: None, ..
            }
            | QueryRecurrence::Unknown => return None,
        };
        Some(match range_evaluation {
            Some(range) if range.step_ms > 0 && range.evaluations_per_request() > 1 => {
                greatest_common_divisor(times_grid_ms, range.step_ms)
            }
            _ => times_grid_ms,
        })
    }
}

/// The most evaluation steps one range request may have, as Prometheus
/// allows for `/api/v1/query_range` (it rejects a request with more).
pub(crate) const MAX_RANGE_EVALUATION_STEPS: u64 = 11_000;

/// How one request of a query is answered as a range request, as
/// Prometheus' `/api/v1/query_range` does: it evaluates the query at
/// `start = end − span_ms` and every `step_ms` after, up to and including
/// the request's `end`, e.g. a dashboard panel over the last hour at
/// 1-minute steps (`...&start=now-1h&end=now&step=60`). `span_ms` must be a
/// whole number of steps, so the last step is the request's end.
/// [`QueryRecurrence`] still says how often a request runs.
///
/// JSON: `{"step_ms": 60000, "span_ms": 3600000}`.
///
/// # Example
///
/// ```
/// use asap_types::workload::RangeEvaluation;
///
/// let last_hour_by_minute = RangeEvaluation { step_ms: 60_000, span_ms: 3_600_000 };
/// assert_eq!(last_hour_by_minute.evaluations_per_request(), 61);
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RangeEvaluation {
    /// Time between consecutive evaluation steps of one request, in
    /// milliseconds; must be positive.
    pub step_ms: u64,
    /// How far before the request's end its first step is, in
    /// milliseconds: a multiple of `step_ms`, 0 for one step per request.
    pub span_ms: u64,
}

impl RangeEvaluation {
    /// Steps one request evaluates, `span_ms / step_ms + 1`: 61 for a 1 h
    /// span at 1 min steps. Stage 3 prices each step as one evaluation.
    pub fn evaluations_per_request(&self) -> u64 {
        self.span_ms / self.step_ms.max(1) + 1
    }

    /// Steps one request evaluates on average, `span_ms / step_ms + 1` in
    /// reals: [`Self::evaluations_per_request`] for a span that is a
    /// multiple of the step (every workload entry's); for a range as a data
    /// plane keeping its answers computes it, the mean of the new steps per
    /// request. Example: a 5 s span at 15 s steps is 4/3 steps.
    pub fn mean_evaluations_per_request(&self) -> f64 {
        self.span_ms as f64 / self.step_ms.max(1) as f64 + 1.0
    }
}

/// The greatest common divisor of `a` and `b` (`a` when `b` is 0): the
/// grid two cadences in milliseconds share.
pub fn greatest_common_divisor(a: u64, b: u64) -> u64 {
    if b == 0 {
        a
    } else {
        greatest_common_divisor(b, a % b)
    }
}

/// The least common multiple of `a` and `b`, both nonzero: the period
/// after which two cadences in milliseconds line up again. Example: 15 s
/// and 20 s line up every 60 s.
pub fn least_common_multiple(a: u64, b: u64) -> u64 {
    a / greatest_common_divisor(a, b) * b
}

/// One query submitted as part of a finite batch, including how many times it
/// will run and, when known, its execution time.
///
/// # Example
///
/// ```
/// use asap_types::workload::*;
///
/// let report = BatchEntry {
///     query: Query("SELECT count(*) FROM events".into()),
///     requirements: QueryRequirements::default(),
///     predictability: Predictability::Predictable {
///         known_at: Some(TimestampMs(1_000)),
///     },
///     invocations: 1,
///     execute_at: Some(TimestampMs(10_000)),
///     range_evaluation: None,
/// };
/// ```
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BatchEntry {
    pub query: Query,
    pub requirements: QueryRequirements,
    pub predictability: Predictability,
    pub invocations: u64,
    pub execute_at: Option<TimestampMs>,
    /// How each invocation is answered as a range request: `None` (the
    /// default) for one evaluation per invocation.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub range_evaluation: Option<RangeEvaluation>,
}

/// One query with repeated demand. Its recurrence does not imply that the
/// queried data is continuously ingesting; that is described separately by
/// [`DataArrival`](crate::workload::DataArrival).
///
/// # Example
///
/// ```
/// use asap_types::workload::*;
///
/// let dashboard = RepeatingEntry {
///     query: Query("rate(requests[5m])".into()),
///     demand: RepeatedDemand::FixedIntervalAt {
///         interval: RepetitionInterval(10_000),
///         evaluation_phase: TimestampMs(0),
///         requested_fraction: None,
///         exclusive_choice: None,
///         alternative_index: None,
///     },
///     requirements: QueryRequirements::default(),
///     predictability: Predictability::Predictable { known_at: None },
///     // Each refresh evaluates the last hour at 1-minute steps.
///     range_evaluation: Some(RangeEvaluation { step_ms: 60_000, span_ms: 3_600_000 }),
/// };
/// ```
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RepeatingEntry {
    pub query: Query,
    pub demand: RepeatedDemand,
    pub requirements: QueryRequirements,
    pub predictability: Predictability,
    /// How each request is answered as a range request: `None` (the
    /// default) for one evaluation per request.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub range_evaluation: Option<RangeEvaluation>,
}

/// Planner-facing normalized form of either [`BatchEntry`] or
/// [`RepeatingEntry`]. It keeps requirements, predictability and recurrence
/// as separate axes; the event time a query reads is in its text. Planning takes one per query, in
/// root order: Stage 2 (physical ASAP-aware optimization) reads the
/// recurrence and predictability, Stage 3 (plan selection) the accuracy
/// target, the latency bound and the recurrence.
///
/// # Example
///
/// ```
/// use asap_types::workload::*;
///
/// let entry = QueryWorkloadEntry {
///     query: Query("rate(requests[5m])".into()),
///     requirements: QueryRequirements::default(),
///     predictability: Predictability::Predictable { known_at: None },
///     recurrence: QueryRecurrence::Repeated(
///         RepeatedDemand::FixedIntervalAt {
///             interval: RepetitionInterval(10_000),
///             evaluation_phase: TimestampMs(0),
///             requested_fraction: None,
///             exclusive_choice: None,
///             alternative_index: None,
///         },
///     ),
///     range_evaluation: None,
/// };
/// ```
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct QueryWorkloadEntry {
    /// The query text in the workload's language.
    pub query: Query,
    /// Its accuracy target and latency bound (default: exact, no bound).
    pub requirements: QueryRequirements,
    /// How far ahead it is known: a build may run at ingestion time only for
    /// `Predictable` queries (default: unknown).
    pub predictability: Predictability,
    /// How often it runs: sets how often each node is priced, and only
    /// repeated queries may keep state from ingestion time (default: unknown).
    pub recurrence: QueryRecurrence,
    /// How each run is answered as a range request, one evaluation per
    /// step; `None` (the default) for one evaluation per run. Stage 1 and
    /// Stage 2 keep tumbling-window widths on its step grid, and Stage 3 prices
    /// [`RangeEvaluation::evaluations_per_request`] evaluations per run.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub range_evaluation: Option<RangeEvaluation>,
}

impl QueryWorkloadEntry {
    /// The grid, in ms, every evaluation of the query falls on
    /// ([`QueryRecurrence::evaluation_grid_ms`] of its range evaluation),
    /// the grid of its evaluation context; 1 ms when not known, a grid on
    /// which only producers stored at every time deliver.
    pub fn evaluation_grid_ms(&self) -> u64 {
        self.recurrence
            .evaluation_grid_ms(self.range_evaluation)
            .unwrap_or(1)
    }

    /// The evaluation grid of the query's evaluation context: every
    /// [`Self::evaluation_grid_ms`], anchored at the epoch (phase 0).
    ///
    /// Example: every 20 s at phase 5 s: `{ period_ms: 5_000, phase_ms: 0 }`.
    pub fn evaluation_grid(&self) -> EvaluationGrid {
        EvaluationGrid {
            period_ms: self.evaluation_grid_ms(),
            phase_ms: 0,
        }
    }

    /// How far back from a request's end its evaluations reach, in ms: its
    /// range-evaluation span, 0 for one evaluation per run. The output it
    /// reads directly is read back that far.
    ///
    /// Example: a range request over the last hour at 60 s steps:
    /// 3,600,000 ms; an instant query: 0.
    pub fn range_span_ms(&self) -> u64 {
        self.range_evaluation.map_or(0, |range| range.span_ms)
    }

    /// How far back from a request's end the inputs of its evaluations are
    /// kept beyond their own look-back, in ms: [`Self::range_span_ms`],
    /// except when the data plane caches final query results
    /// ([`FinalResultsCache::Cached`], from the deployment capability
    /// `final_query_results_cached`) and the
    /// query repeats at a fixed interval that is a whole number of steps.
    /// Then consecutive requests evaluate at the same step times, every
    /// step but those newer than the previous request is answered from the
    /// cache, and the oldest step evaluated is at most one interval back:
    /// the span is at most that interval.
    ///
    /// Example: a range request over the last hour at 15 s steps, every
    /// 15 s, cached: 15,000 ms (not 3,600,000). Uncached, or every 10 s
    /// (not a whole number of steps), or a one-off request: 3,600,000 ms.
    pub fn retained_range_span_ms(&self, final_results_cache: FinalResultsCache) -> u64 {
        let span_ms = self.range_span_ms();
        match (
            final_results_cache,
            self.range_evaluation,
            self.recurrence.fixed_interval_ms(),
        ) {
            (FinalResultsCache::Cached, Some(range), Some(interval_ms))
                if range.step_ms > 0 && interval_ms % range.step_ms == 0 =>
            {
                span_ms.min(interval_ms)
            }
            _ => span_ms,
        }
    }

    /// The grid, in ms, of the times its requests anchor `@ end()` or
    /// `@ start()` (`at`) at: its request end times, shifted back by its
    /// range-evaluation span for `@ start()`; 1 ms when not known.
    ///
    /// Example: a query every 60 s over the last hour: `@ end()` 60,000
    /// ms, `@ start()` gcd(60,000, 3,600,000) = 60,000 ms.
    pub fn request_time_grid_ms(&self, at: AtModifier) -> u64 {
        let end_ms = self.recurrence.evaluation_grid_ms(None).unwrap_or(1);
        match (at, self.range_evaluation) {
            (AtModifier::Start, Some(range)) => greatest_common_divisor(end_ms, range.span_ms),
            _ => end_ms,
        }
    }
}

impl From<&BatchEntry> for QueryWorkloadEntry {
    fn from(entry: &BatchEntry) -> Self {
        Self {
            query: entry.query.clone(),
            requirements: entry.requirements.clone(),
            predictability: entry.predictability.clone(),
            recurrence: QueryRecurrence::OneTime {
                invocations: entry.invocations,
                execute_at: entry.execute_at,
            },
            range_evaluation: entry.range_evaluation,
        }
    }
}

impl From<&RepeatingEntry> for QueryWorkloadEntry {
    fn from(entry: &RepeatingEntry) -> Self {
        Self {
            query: entry.query.clone(),
            requirements: entry.requirements.clone(),
            predictability: entry.predictability.clone(),
            recurrence: QueryRecurrence::Repeated(entry.demand.clone()),
            range_evaluation: entry.range_evaluation,
        }
    }
}

impl DemandEstimate {
    /// Whether this estimate was already observed and has not expired at
    /// `now_ms`. A validity duration without an observation time is not a
    /// usable freshness contract.
    #[cfg(test)]
    fn is_fresh_at(&self, now_ms: u64) -> bool {
        match (self.observed_at, self.valid_for) {
            (Some(observed), _) if observed.0 > now_ms => false,
            (Some(observed), Some(valid_for)) => now_ms <= observed.0.saturating_add(valid_for.0),
            (None, Some(_)) => false,
            _ => true,
        }
    }
}

/// `query_batch` and `repeating_queries` may both be present. [`Self::entries`]
/// normalizes them into one ordered stream without conflating recurrence with
/// data arrival.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct QueryWorkload {
    /// Source language shared by all queries in this workload.
    pub language: QueryLanguage,
    /// One-shot queries executed together as a batch.
    pub query_batch: Option<Vec<BatchEntry>>,
    /// Queries that repeat on a fixed interval.
    pub repeating_queries: Option<Vec<RepeatingEntry>>,
    /// Bounds on the latency of groups of queries evaluated in one round
    /// (a SIL intent's `GROUP (q1, q2) LATENCY <= 15ms`); empty (the
    /// default) for none. Cost model 1 bounds a group's elapsed time by
    /// Graham's bound (its critical path plus its work over the free
    /// cores); cost model 3's `lowest_mean_latency` bounds the summed
    /// latency of its queries.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub group_latency_bounds: Vec<GroupLatencyBound>,
    /// The free variables the queries read, each declared once (ids unique); empty
    /// (the default) for a workload without free variables. A query reads a free variable by
    /// its id, as `Slot::FreeVariable(id)` or a `FreeVariableRelation { id, .. }` leaf.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub free_variables: Vec<FreeVariable>,
}

/// A bound on the elapsed time of a group of queries issued together at a
/// round's tick. Cost model 1 checks Graham's bound of their schedule,
/// `CP + W / P_eff <= max_latency_ms` (`CP` the longest chain of their
/// query-time latencies along the queries' dependencies through the free variables
/// they read (`ParsedWorkload::query_dependencies`), `W` their query-time
/// work, `P_eff` the cores left by ingest and precompute); cost model 3's
/// `lowest_mean_latency` checks `Σ_{q ∈ query_indices} L_q ≤
/// max_latency_ms`, the sum of their latencies (each its freshness wait
/// plus its query execution). JSON: `{"query_indices": [0, 1],
/// "max_latency_ms": 15.0}`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GroupLatencyBound {
    /// The queries, as positions in [`QueryWorkload::entries`]; at least
    /// one, each at most once.
    pub query_indices: Vec<usize>,
    /// The bound, in milliseconds.
    pub max_latency_ms: f64,
}

impl QueryWorkload {
    /// One normalized entry stream, independent of the source's legacy
    /// batch/repeating containers. Mixed workloads preserve both kinds.
    pub fn entries(&self) -> impl Iterator<Item = QueryWorkloadEntry> + '_ {
        self.query_batch
            .iter()
            .flatten()
            .map(QueryWorkloadEntry::from)
            .chain(
                self.repeating_queries
                    .iter()
                    .flatten()
                    .map(QueryWorkloadEntry::from),
            )
    }

    pub(crate) fn validate(&self) -> Result<(), WorkloadError> {
        // Per exclusive choice, its alternatives' (interval, phase) and
        // each reader's alternative index and fraction.
        type Readers = Vec<(Option<usize>, f64)>;
        let mut exclusive_choices: BTreeMap<String, ((u32, u64), Readers)> = BTreeMap::new();
        for entry in self.entries() {
            validate_entry(&entry)?;
            if entry.requirements.exact_bounds && self.language.reads_time_series() {
                return Err(WorkloadError::ExactBoundsOnTimeSeriesQuery);
            }
            if let QueryRecurrence::Repeated(RepeatedDemand::FixedIntervalAt {
                exclusive_choice: None,
                alternative_index: Some(index),
                ..
            }) = &entry.recurrence
            {
                return Err(WorkloadError::InvalidExclusiveChoice {
                    exclusive_choice: String::new(),
                    reason: format!("alternative {index} of no exclusive choice"),
                });
            }
            if let QueryRecurrence::Repeated(RepeatedDemand::FixedIntervalAt {
                interval,
                evaluation_phase,
                requested_fraction,
                exclusive_choice: Some(choice),
                alternative_index,
            }) = &entry.recurrence
            {
                let schedule = (interval.0, evaluation_phase.0 % u64::from(interval.0));
                let (first_schedule, readers) = exclusive_choices
                    .entry(choice.clone())
                    .or_insert((schedule, Vec::new()));
                let invalid = |reason: String| WorkloadError::InvalidExclusiveChoice {
                    exclusive_choice: choice.clone(),
                    reason,
                };
                if *first_schedule != schedule {
                    return Err(invalid(format!(
                        "alternatives every {} ms at phase {} ms and every {} ms at phase {} ms",
                        first_schedule.0, first_schedule.1, schedule.0, schedule.1
                    )));
                }
                readers.push((*alternative_index, requested_fraction.unwrap_or(1.0)));
                let sum = exclusive_choice_fraction(readers);
                if sum > 1.0 + 1e-9 {
                    return Err(invalid(format!(
                        "the alternatives' requested fractions add to {sum}, more than 1"
                    )));
                }
            }
        }
        validate_free_variables(&self.free_variables)?;
        let query_count = self.entries().count();
        for (group_index, bound) in self.group_latency_bounds.iter().enumerate() {
            let mut indices = bound.query_indices.clone();
            indices.sort_unstable();
            indices.dedup();
            if indices.is_empty()
                || indices.len() != bound.query_indices.len()
                || indices.last().is_some_and(|&last| last >= query_count)
            {
                return Err(WorkloadError::InvalidGroupLatencyQueries {
                    group_index,
                    query_count,
                });
            }
            if !bound.max_latency_ms.is_finite() || bound.max_latency_ms < 0.0 {
                return Err(WorkloadError::InvalidLatency(bound.max_latency_ms));
            }
        }
        Ok(())
    }
}

fn validate_entry(entry: &QueryWorkloadEntry) -> Result<(), WorkloadError> {
    if let Some(ms) = entry.requirements.max_latency_ms {
        if !ms.is_finite() || ms < 0.0 {
            return Err(WorkloadError::InvalidLatency(ms));
        }
    }
    match &entry.recurrence {
        QueryRecurrence::OneTime { invocations: 0, .. } => {
            return Err(WorkloadError::ZeroInvocations)
        }
        QueryRecurrence::Repeated(RepeatedDemand::FixedIntervalAt {
            interval: RepetitionInterval(0),
            ..
        }) => return Err(WorkloadError::ZeroRepetitionInterval),
        QueryRecurrence::Repeated(RepeatedDemand::FixedIntervalAt {
            requested_fraction: Some(fraction),
            ..
        }) if !(*fraction > 0.0 && *fraction <= 1.0) => {
            return Err(WorkloadError::InvalidRequestedFraction(*fraction))
        }
        QueryRecurrence::Repeated(RepeatedDemand::Scheduled(schedule)) if schedule.is_empty() => {
            return Err(WorkloadError::EmptySchedule)
        }
        QueryRecurrence::Repeated(RepeatedDemand::EstimatedRate(estimate)) => {
            validate_rate(estimate.expected_rate)?;
        }
        _ => {}
    }
    if let Some(range) = entry.range_evaluation {
        if range.step_ms == 0 {
            return Err(WorkloadError::ZeroRangeEvaluationStep);
        }
        if range.span_ms % range.step_ms != 0 {
            return Err(WorkloadError::RangeEvaluationSpanNotMultipleOfStep {
                span_ms: range.span_ms,
                step_ms: range.step_ms,
            });
        }
        let steps = range.evaluations_per_request();
        if steps > MAX_RANGE_EVALUATION_STEPS {
            return Err(WorkloadError::TooManyRangeEvaluationSteps { steps });
        }
    }
    Ok(())
}

/// Checks the free variable table: each id is declared once, and each domain is
/// valid. A choice has at least one alternative, no value twice,
/// probabilities in (0, 1] that add to 1, and quantile levels in [0, 1]
/// (as a literal level: 0 reads the minimum, 1 the maximum); a
/// relation has a row bound of at
/// least 1 and at least its expected rows, and an upstream binds one
/// output position per relation column. Which queries read a free variable, and
/// that its upstream comes before them, is checked with the queries' IR
/// (`ParsedWorkload::validate`).
fn validate_free_variables(free_variables: &[FreeVariable]) -> Result<(), WorkloadError> {
    for (index, free_variable) in free_variables.iter().enumerate() {
        let invalid = |reason: &str| WorkloadError::InvalidFreeVariableDomain {
            free_variable: free_variable.id.0.clone(),
            reason: reason.to_string(),
        };
        if free_variables[..index]
            .iter()
            .any(|other| other.id == free_variable.id)
        {
            return Err(WorkloadError::FreeVariableDeclaredTwice {
                free_variable: free_variable.id.0.clone(),
            });
        }
        match &free_variable.domain {
            FreeVariableDomain::Choice { alternatives } => {
                if alternatives.is_empty() {
                    return Err(invalid("a choice has no alternative"));
                }
                if alternatives
                    .iter()
                    .any(|a| !(a.probability > 0.0 && a.probability <= 1.0))
                {
                    return Err(invalid("a probability is outside (0, 1]"));
                }
                let total: f64 = alternatives.iter().map(|a| a.probability).sum();
                if (total - 1.0).abs() > 1e-9 {
                    return Err(invalid("the probabilities do not add to 1"));
                }
                if alternatives.iter().any(
                    |a| matches!(a.value, FreeVariableValue::QuantileLevel(q) if !(0.0..=1.0).contains(&q)),
                ) {
                    return Err(invalid("a quantile level is outside [0, 1]"));
                }
                for (index, alternative) in alternatives.iter().enumerate() {
                    if alternatives[..index]
                        .iter()
                        .any(|other| other.value == alternative.value)
                    {
                        return Err(invalid("a value is listed twice"));
                    }
                }
            }
            FreeVariableDomain::Relation {
                schema,
                max_rows,
                expected_rows,
                ..
            } => {
                if *max_rows == 0 {
                    return Err(invalid("max_rows is 0"));
                }
                if expected_rows.is_some_and(|expected| expected > *max_rows) {
                    return Err(invalid("expected_rows is above max_rows"));
                }
                if let FreeVariableSource::Upstream {
                    output_positions, ..
                } = &free_variable.bound_by
                {
                    if output_positions.len() != schema.fields.len() {
                        return Err(invalid("one output position per relation column"));
                    }
                }
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::workload::*;

    /// Only a fixed-interval repetition with a positive interval has a
    /// fixed interval; a zero interval, a schedule, an estimated rate, a
    /// one-time query and an unknown recurrence have none.
    #[test]
    fn fixed_interval_ms_is_set_only_for_a_positive_fixed_interval() {
        let repeated = |demand| QueryRecurrence::Repeated(demand);
        assert_eq!(
            repeated(RepeatedDemand::FixedIntervalAt {
                interval: RepetitionInterval(10_000),
                evaluation_phase: TimestampMs(0),
                requested_fraction: None,
                exclusive_choice: None,
                alternative_index: None,
            })
            .fixed_interval_ms(),
            Some(10_000)
        );
        assert_eq!(
            repeated(RepeatedDemand::FixedIntervalAt {
                interval: RepetitionInterval(60_000),
                evaluation_phase: TimestampMs(5_000),
                requested_fraction: None,
                exclusive_choice: None,
                alternative_index: None,
            })
            .fixed_interval_ms(),
            Some(60_000)
        );
        assert_eq!(
            repeated(RepeatedDemand::FixedIntervalAt {
                interval: RepetitionInterval(0),
                evaluation_phase: TimestampMs(0),
                requested_fraction: None,
                exclusive_choice: None,
                alternative_index: None,
            })
            .fixed_interval_ms(),
            None
        );
        assert_eq!(
            repeated(RepeatedDemand::Scheduled(vec![TimestampMs(1_000)])).fixed_interval_ms(),
            None
        );
        assert_eq!(
            QueryRecurrence::OneTime {
                invocations: 1,
                execute_at: None,
            }
            .fixed_interval_ms(),
            None
        );
        assert_eq!(QueryRecurrence::Unknown.fixed_interval_ms(), None);
    }

    /// Query requirements: an accuracy target (omitted: exact) and an
    /// optional latency bound in ms (omitted: none). The old tagged forms
    /// and unknown fields are rejected.
    #[test]
    fn query_requirements_json_is_a_target_and_an_optional_bound() {
        let parse = |json: &str| serde_json::from_str::<QueryRequirements>(json);
        let empty = serde_json::to_value(parse("{}").unwrap()).unwrap();
        assert_eq!(
            empty,
            serde_json::json!({"accuracy": {"max_error": 0.0, "failure_probability": 0.0,
                "accuracy_scope": "whole_result"}, "max_latency_ms": null})
        );
        let bounded = serde_json::to_value(
            parse(r#"{"accuracy": {"max_error": 0.01}, "max_latency_ms": 200.0}"#).unwrap(),
        )
        .unwrap();
        assert_eq!(bounded["accuracy"]["max_error"], 0.01);
        assert_eq!(bounded["max_latency_ms"], 200.0);
        for old in [
            r#"{"accuracy": "implicit_exact", "response_latency": "unspecified"}"#,
            r#"{"accuracy": {"explicit": {"max_error": 0.01}}}"#,
            r#"{"response_latency": {"explicit_max_ms": 100.0}}"#,
            r#"{"max_latency_ms": 100.0, "unknown": 1}"#,
        ] {
            assert!(parse(old).is_err(), "{old}");
        }
    }

    /// A fixed interval without an evaluation phase is rejected at parse
    /// time, naming `fixed_interval_at` (#1260).
    #[test]
    fn fixed_interval_without_phase_is_rejected() {
        let error =
            serde_json::from_value::<RepeatedDemand>(serde_json::json!({"fixed_interval": 60000}))
                .unwrap_err()
                .to_string();
        assert!(error.contains("fixed_interval_at"), "{error}");
    }

    /// A repeating query with a zero fixed interval is rejected.
    #[test]
    fn zero_repetition_interval_is_rejected() {
        let mut workload = base_workload();
        workload.repeating_queries = Some(vec![RepeatingEntry {
            query: Query("dashboard".into()),
            demand: RepeatedDemand::FixedIntervalAt {
                interval: RepetitionInterval(0),
                evaluation_phase: TimestampMs(0),
                requested_fraction: None,
                exclusive_choice: None,
                alternative_index: None,
            },
            requirements: QueryRequirements::default(),
            predictability: Predictability::Predictable { known_at: None },
            range_evaluation: None,
        }]);
        assert_eq!(
            workload.validate(),
            Err(WorkloadError::ZeroRepetitionInterval)
        );
    }

    /// A range evaluation is optional JSON on a repeating entry, carried to
    /// its normalized entry; its step must be positive and a request may
    /// have at most `MAX_RANGE_EVALUATION_STEPS` steps. An entry without
    /// one serializes as before, with no `range_evaluation` key.
    #[test]
    fn range_evaluation_is_optional_carried_and_validated() {
        let dashboard = |range: serde_json::Value| {
            let mut entry = serde_json::json!({
                "query": "rate(requests_total[5m])",
                "demand": {"fixed_interval_at": {"interval": 30000, "evaluation_phase": 0}},
                "requirements": {},
                "predictability": {"predictable": {"known_at": null}},
            });
            if !range.is_null() {
                entry["range_evaluation"] = range;
            }
            serde_json::from_value::<RepeatingEntry>(entry).unwrap()
        };
        let plain = dashboard(serde_json::Value::Null);
        assert_eq!(plain.range_evaluation, None);
        assert!(serde_json::to_value(&plain)
            .unwrap()
            .get("range_evaluation")
            .is_none());

        let hour = dashboard(serde_json::json!({"step_ms": 60000, "span_ms": 3600000}));
        let range = RangeEvaluation {
            step_ms: 60_000,
            span_ms: 3_600_000,
        };
        assert_eq!(hour.range_evaluation, Some(range));
        assert_eq!(range.evaluations_per_request(), 61);
        let entry = QueryWorkloadEntry::from(&hour);
        assert_eq!(entry.range_evaluation, Some(range));
        let grid = |entry: &QueryWorkloadEntry| {
            entry.recurrence.evaluation_grid_ms(entry.range_evaluation)
        };
        assert_eq!(grid(&entry), Some(30_000));
        assert_eq!(grid(&QueryWorkloadEntry::from(&plain)), Some(30_000));
        let every = |interval_ms, phase_ms| {
            QueryRecurrence::Repeated(RepeatedDemand::FixedIntervalAt {
                interval: RepetitionInterval(interval_ms),
                evaluation_phase: TimestampMs(phase_ms),
                requested_fraction: None,
                exclusive_choice: None,
                alternative_index: None,
            })
        };
        // Refreshes every 30 s at phase 0 and steps every 60 s: evaluations
        // on a 30 s grid.
        let stepped = QueryWorkloadEntry {
            recurrence: every(30_000, 0),
            ..entry.clone()
        };
        assert_eq!(grid(&stepped), Some(30_000));
        // At a declared phase, also on that phase from the epoch: every
        // minute at phase 125 s is on a 5 s grid; at phase 120 s, on 60 s.
        let at_phase = |phase_ms| QueryWorkloadEntry {
            recurrence: every(60_000, phase_ms),
            range_evaluation: None,
            ..entry.clone()
        };
        assert_eq!(grid(&at_phase(125_000)), Some(5_000));
        assert_eq!(grid(&at_phase(120_000)), Some(60_000));
        // A one-step range (span 0) is one evaluation per request: its
        // step does not narrow the grid (refreshing every 60 s at a 45 s
        // step would otherwise give a 15 s grid for nothing).
        let one_step = QueryWorkloadEntry {
            range_evaluation: Some(RangeEvaluation {
                step_ms: 45_000,
                span_ms: 0,
            }),
            recurrence: every(60_000, 0),
            ..entry.clone()
        };
        assert_eq!(grid(&one_step), Some(60_000));

        let validate = |range: RangeEvaluation| {
            let mut workload = base_workload();
            workload.repeating_queries = Some(vec![RepeatingEntry {
                range_evaluation: Some(range),
                ..hour.clone()
            }]);
            workload.validate()
        };
        assert_eq!(validate(range), Ok(()));
        assert_eq!(
            validate(RangeEvaluation {
                step_ms: 0,
                span_ms: 60_000
            }),
            Err(WorkloadError::ZeroRangeEvaluationStep)
        );
        assert_eq!(
            validate(RangeEvaluation {
                step_ms: 1_000,
                span_ms: 11_000_000
            }),
            Err(WorkloadError::TooManyRangeEvaluationSteps { steps: 11_001 })
        );
        assert_eq!(
            validate(RangeEvaluation {
                step_ms: 1_000,
                span_ms: 10_999_000
            }),
            Ok(())
        );
        // Prometheus places steps forward from the start, so a span that is
        // not a whole number of steps would put the last step off the end's
        // grid: refreshing every 60 s at 60 s steps over 90 s evaluates at
        // E − 90 s and E − 30 s. It is rejected.
        assert_eq!(
            validate(RangeEvaluation {
                step_ms: 60_000,
                span_ms: 90_000
            }),
            Err(WorkloadError::RangeEvaluationSpanNotMultipleOfStep {
                span_ms: 90_000,
                step_ms: 60_000
            })
        );
        let unknown = serde_json::json!({"step_ms": 1, "span_ms": 0, "start": 0});
        assert!(serde_json::from_value::<RangeEvaluation>(unknown).is_err());
    }

    fn base_workload() -> QueryWorkload {
        QueryWorkload {
            language: QueryLanguage::PromQL,
            query_batch: None,
            repeating_queries: None,
            group_latency_bounds: Vec::new(),
            free_variables: Vec::new(),
        }
    }

    #[test]
    fn entries_keep_each_entrys_recurrence() {
        let mut workload = base_workload();
        workload.query_batch = Some(vec![BatchEntry {
            query: Query("historical".into()),
            requirements: QueryRequirements::default(),
            predictability: Predictability::AdHoc,
            invocations: 1,
            execute_at: None,
            range_evaluation: None,
        }]);
        workload.repeating_queries = Some(vec![RepeatingEntry {
            query: Query("dashboard".into()),
            demand: RepeatedDemand::FixedIntervalAt {
                interval: RepetitionInterval(10_000),
                evaluation_phase: TimestampMs(0),
                requested_fraction: None,
                exclusive_choice: None,
                alternative_index: None,
            },
            requirements: QueryRequirements::default(),
            predictability: Predictability::Predictable { known_at: None },
            range_evaluation: None,
        }]);

        let entries: Vec<_> = workload.entries().collect();
        assert_eq!(entries.len(), 2);
        assert!(matches!(
            entries[0].recurrence,
            QueryRecurrence::OneTime { .. }
        ));
        assert!(matches!(
            entries[1].recurrence,
            QueryRecurrence::Repeated(RepeatedDemand::FixedIntervalAt { .. })
        ));
        workload.validate().unwrap();
    }

    #[test]
    fn future_demand_estimates_are_not_fresh() {
        let estimate = DemandEstimate {
            expected_rate: Rate(1.0),
            observed_at: Some(TimestampMs(2_000)),
            valid_for: Some(DurationMs(1_000)),
        };
        assert!(!estimate.is_fresh_at(1_999));
        assert!(estimate.is_fresh_at(2_000));
    }

    #[test]
    fn query_language_wire_names_do_not_split_acronyms() {
        let cases = [
            (QueryLanguage::PromQL, serde_json::json!("promql")),
            (QueryLanguage::MetricsQL, serde_json::json!("metricsql")),
            (
                QueryLanguage::SQL(SqlDialect::DataFusionSQL),
                serde_json::json!({"sql": "datafusion_sql"}),
            ),
            (
                QueryLanguage::SQL(SqlDialect::ClickhouseSQL),
                serde_json::json!({"sql": "clickhouse_sql"}),
            ),
            (QueryLanguage::ElasticDSL, serde_json::json!("elastic_dsl")),
        ];
        for (language, expected) in cases {
            assert_eq!(serde_json::to_value(language).unwrap(), expected);
        }
    }

    /// PromQL and MetricsQL read time series; the other languages read
    /// tables.
    #[test]
    fn only_promql_and_metricsql_read_time_series() {
        let cases = [
            (QueryLanguage::PromQL, true),
            (QueryLanguage::MetricsQL, true),
            (QueryLanguage::SQL(SqlDialect::DataFusionSQL), false),
            (QueryLanguage::DataFusion, false),
            (QueryLanguage::ElasticDSL, false),
        ];
        for (language, expected) in cases {
            assert_eq!(language.reads_time_series(), expected, "{language:?}");
        }
    }

    #[test]
    fn struct_enum_variants_reject_unknown_fields() {
        assert!(
            serde_json::from_value::<QueryRecurrence>(serde_json::json!({
                "one_time": {"invocations": 1, "execute_at": null, "typo": true}
            }))
            .is_err()
        );
        assert!(serde_json::from_value::<Predictability>(serde_json::json!({
            "predictable": {"known_at": null, "typo": true}
        }))
        .is_err());
        assert!(serde_json::from_value::<AccuracyTarget>(serde_json::json!({
            "max_error": 0.1, "failure_probability": 0.01, "typo": true
        }))
        .is_err());
    }

    #[test]
    fn estimated_demand_validates_its_rate() {
        let mut workload = base_workload();
        workload.repeating_queries = Some(vec![RepeatingEntry {
            query: Query("estimated".into()),
            demand: RepeatedDemand::EstimatedRate(DemandEstimate {
                expected_rate: Rate(-1.0),
                observed_at: None,
                valid_for: None,
            }),
            requirements: QueryRequirements::default(),
            predictability: Predictability::Unknown,
            range_evaluation: None,
        }]);
        assert_eq!(workload.validate(), Err(WorkloadError::InvalidRate(-1.0)));
    }

    /// A requested fraction keeps the interval's evaluation grid and is
    /// left out of the JSON when `None`, so other workloads read and write
    /// as before.
    #[test]
    fn requested_fraction_keeps_the_grid_and_the_json() {
        let sampled = QueryRecurrence::Repeated(RepeatedDemand::FixedIntervalAt {
            interval: RepetitionInterval(10_000),
            evaluation_phase: TimestampMs(0),
            requested_fraction: Some(0.1),
            exclusive_choice: None,
            alternative_index: None,
        });
        assert_eq!(sampled.fixed_interval_ms(), Some(10_000));
        assert_eq!(sampled.evaluation_grid_ms(None), Some(10_000));
        let every = RepeatedDemand::FixedIntervalAt {
            interval: RepetitionInterval(10_000),
            evaluation_phase: TimestampMs(0),
            requested_fraction: None,
            exclusive_choice: None,
            alternative_index: None,
        };
        assert_eq!(
            serde_json::to_value(&every).unwrap(),
            serde_json::json!({"fixed_interval_at": {"interval": 10_000, "evaluation_phase": 0}})
        );
        let read: RepeatedDemand = serde_json::from_value(serde_json::json!(
            {"fixed_interval_at": {"interval": 10_000, "evaluation_phase": 0, "requested_fraction": 0.1}}
        ))
        .unwrap();
        assert!(matches!(
            read,
            RepeatedDemand::FixedIntervalAt { requested_fraction: Some(f), .. } if f == 0.1
        ));
    }

    /// An exclusive choice's marker reads and writes in a fixed interval's
    /// JSON, left out when `None`.
    #[test]
    fn exclusive_choice_reads_and_writes_in_the_json() {
        let json = serde_json::json!({"fixed_interval_at": {
            "interval": 10_000, "evaluation_phase": 0,
            "requested_fraction": 0.3, "exclusive_choice": "q1"}});
        let read: RepeatedDemand = serde_json::from_value(json.clone()).unwrap();
        assert!(matches!(
            &read,
            RepeatedDemand::FixedIntervalAt { exclusive_choice: Some(choice), .. } if choice == "q1"
        ));
        assert_eq!(serde_json::to_value(&read).unwrap(), json);
    }

    /// The alternatives of one exclusive choice: refused when their
    /// fractions add to more than 1 (an omitted fraction is 1) or when
    /// they are on different intervals or phases; accepted otherwise.
    #[test]
    fn an_exclusive_choice_is_refused_above_one_or_across_schedules() {
        let alternative = |interval: u32, phase: u64, fraction: Option<f64>| RepeatingEntry {
            query: Query("alternative".into()),
            demand: RepeatedDemand::FixedIntervalAt {
                interval: RepetitionInterval(interval),
                evaluation_phase: TimestampMs(phase),
                requested_fraction: fraction,
                exclusive_choice: Some("q1".into()),
                alternative_index: None,
            },
            requirements: QueryRequirements::default(),
            predictability: Predictability::Unknown,
            range_evaluation: None,
        };
        let validate = |entries: Vec<RepeatingEntry>| {
            let mut workload = base_workload();
            workload.repeating_queries = Some(entries);
            workload.validate()
        };
        assert_eq!(
            validate(vec![
                alternative(10_000, 0, Some(0.4)),
                alternative(10_000, 0, Some(0.6)),
            ]),
            Ok(())
        );
        for refused in [
            vec![
                alternative(10_000, 0, Some(0.6)),
                alternative(10_000, 0, Some(0.6)),
            ],
            vec![
                alternative(10_000, 0, None),
                alternative(10_000, 0, Some(0.1)),
            ],
            vec![
                alternative(10_000, 0, Some(0.4)),
                alternative(60_000, 0, Some(0.6)),
            ],
            vec![
                alternative(10_000, 0, Some(0.4)),
                alternative(10_000, 5_000, Some(0.6)),
            ],
        ] {
            assert!(validate(refused.clone()).is_err(), "{refused:?}");
        }
    }

    /// The readers of a named choice: per alternative index the largest
    /// fraction counts, and those add to at most 1. Two readers of each of
    /// two alternatives (0.6, 0.6, 0.4, 0.4) are accepted; 0.7 and 0.4 are
    /// refused; one index on two intervals is refused. The index reads and
    /// writes in the JSON, left out when `None`.
    #[test]
    fn a_named_choice_sums_its_alternatives_not_its_readers() {
        let reader = |index: usize, interval: u32, fraction: f64| RepeatingEntry {
            query: Query("reader".into()),
            demand: RepeatedDemand::FixedIntervalAt {
                interval: RepetitionInterval(interval),
                evaluation_phase: TimestampMs(0),
                requested_fraction: Some(fraction),
                exclusive_choice: Some("ddos.W".into()),
                alternative_index: Some(index),
            },
            requirements: QueryRequirements::default(),
            predictability: Predictability::Unknown,
            range_evaluation: None,
        };
        let validate = |entries: Vec<RepeatingEntry>| {
            let mut workload = base_workload();
            workload.repeating_queries = Some(entries);
            workload.validate()
        };
        assert_eq!(
            validate(vec![
                reader(0, 10_000, 0.6),
                reader(1, 10_000, 0.4),
                reader(0, 10_000, 0.6),
                reader(1, 10_000, 0.4),
            ]),
            Ok(())
        );
        for refused in [
            vec![reader(0, 10_000, 0.7), reader(1, 10_000, 0.4)],
            vec![reader(0, 10_000, 0.6), reader(0, 60_000, 0.6)],
        ] {
            assert!(validate(refused.clone()).is_err(), "{refused:?}");
        }
        // An index names an alternative of a choice: none without one.
        let mut orphan = reader(0, 10_000, 0.6);
        if let RepeatedDemand::FixedIntervalAt {
            exclusive_choice, ..
        } = &mut orphan.demand
        {
            *exclusive_choice = None;
        }
        assert!(validate(vec![orphan]).is_err());
        let json = serde_json::json!({"fixed_interval_at": {
            "interval": 10_000, "evaluation_phase": 0, "requested_fraction": 0.6,
            "exclusive_choice": "ddos.W", "alternative_index": 0}});
        let read: RepeatedDemand = serde_json::from_value(json.clone()).unwrap();
        assert_eq!(serde_json::to_value(&read).unwrap(), json);
    }

    /// K3: a requested fraction outside (0, 1] is refused.
    #[test]
    fn requested_fraction_out_of_range_is_refused() {
        for fraction in [0.0, 1.5, f64::NAN] {
            let mut workload = base_workload();
            workload.repeating_queries = Some(vec![RepeatingEntry {
                query: Query("sampled".into()),
                demand: RepeatedDemand::FixedIntervalAt {
                    interval: RepetitionInterval(10_000),
                    evaluation_phase: TimestampMs(0),
                    requested_fraction: Some(fraction),
                    exclusive_choice: None,
                    alternative_index: None,
                },
                requirements: QueryRequirements::default(),
                predictability: Predictability::Unknown,
                range_evaluation: None,
            }]);
            assert!(
                matches!(
                    workload.validate(),
                    Err(WorkloadError::InvalidRequestedFraction(_))
                ),
                "{fraction}"
            );
        }
    }

    /// With final query results cached, a range evaluation repeating at a
    /// whole number of steps keeps its inputs for its refresh interval
    /// beyond their look-back, not for its whole span; otherwise, for the
    /// whole span.
    #[test]
    fn cached_final_results_retain_the_refresh_interval_not_the_span() {
        let hour_at_15s = RangeEvaluation {
            step_ms: 15_000,
            span_ms: 3_600_000,
        };
        let entry = |recurrence, range_evaluation| QueryWorkloadEntry {
            query: Query("quantile_over_time(0.9, lat[1m])".into()),
            requirements: QueryRequirements::default(),
            predictability: Predictability::Predictable { known_at: None },
            recurrence,
            range_evaluation,
        };
        let every = |interval_ms| {
            QueryRecurrence::Repeated(RepeatedDemand::FixedIntervalAt {
                interval: RepetitionInterval(interval_ms),
                evaluation_phase: TimestampMs(0),
                requested_fraction: None,
                exclusive_choice: None,
                alternative_index: None,
            })
        };
        let dashboard = entry(every(15_000), Some(hour_at_15s));
        assert_eq!(
            dashboard.retained_range_span_ms(FinalResultsCache::NotCached),
            3_600_000
        );
        assert_eq!(
            dashboard.retained_range_span_ms(FinalResultsCache::Cached),
            15_000
        );
        // Every minute: four new steps per request.
        let minutely = entry(every(60_000), Some(hour_at_15s));
        assert_eq!(
            minutely.retained_range_span_ms(FinalResultsCache::Cached),
            60_000
        );
        // Refreshing less often than the span re-evaluates every step.
        let daily = entry(every(86_400_000), Some(hour_at_15s));
        assert_eq!(
            daily.retained_range_span_ms(FinalResultsCache::Cached),
            3_600_000
        );
        // Every 10 s at 15 s steps: requests evaluate at other step times,
        // so the cache answers none of them.
        let off_grid = entry(every(10_000), Some(hour_at_15s));
        assert_eq!(
            off_grid.retained_range_span_ms(FinalResultsCache::Cached),
            3_600_000
        );
        // No known interval: the whole span.
        let one_off = entry(
            QueryRecurrence::OneTime {
                invocations: 1,
                execute_at: None,
            },
            Some(hour_at_15s),
        );
        assert_eq!(
            one_off.retained_range_span_ms(FinalResultsCache::Cached),
            3_600_000
        );
        // An instant query has no span either way.
        let instant = entry(every(15_000), None);
        assert_eq!(instant.retained_range_span_ms(FinalResultsCache::Cached), 0);
        assert_eq!(
            instant.retained_range_span_ms(FinalResultsCache::NotCached),
            0
        );
    }
}
