//! The workload the planner plans for, by scope: the query workload
//! (`query`), the data workload (`data`), the two planned together
//! (`planning`), the bounds read from them ([`bounds`]), and the data facts
//! a plan assumed because the data workload does not declare them
//! (`assumed_data_fact`).

mod assumed_data_fact;
pub mod bounds;
mod data;
mod free_variable;
pub mod parsed_workload;
pub use parsed_workload::QueryDependency;
mod planning;
mod query;

pub use assumed_data_fact::{AssumedDataFact, DataFactAssumption};
// Public only for the planner's memo (asap-memo); not part of the contract.
#[doc(hidden)]
pub use data::series_facts;
pub use data::{
    DataArrival, DataWorkload, DistinctSeriesInWindow, LabelSetDistinctValues,
    PrometheusMetricType, Rate, SourceFacts, StreamNorms, ValueMagnitudeRange, ONE_SECOND_MS,
};
pub use free_variable::{
    FreeVariable, FreeVariableDomain, FreeVariableSource, FreeVariableValue, WeightedValue,
};
pub use planning::{PlanningWorkload, WorkloadError};
pub use query::{
    exclusive_choice_fraction, greatest_common_divisor, least_common_multiple, AccuracyNote,
    BatchEntry, DemandEstimate, DurationMs, GroupLatencyBound, Predictability, Query,
    QueryLanguage, QueryRecurrence, QueryRequirements, QueryWorkload, QueryWorkloadEntry,
    RangeEvaluation, RepeatedDemand, RepeatingEntry, RepetitionInterval, SqlDialect, TimestampMs,
};
