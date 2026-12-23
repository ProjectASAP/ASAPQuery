//! The data plane's boundary types and the `FallbackClient` trait, with the
//! names and shapes of ASAPQuery's engine-boundary design
//! (docs/design/repo-layout.md). Adapters and engines meet here. Besides
//! types it holds one rule both planes apply: [`holds_order_sensitive_state`].
//!
//! It names ASAPPlanner's types from `asap-types` only (`InstallablePlan`,
//! the DAG's node ids, `QueryLanguage`); no planner, executor or frontend
//! is compiled for it.

mod fallback;
mod plan;
mod query_engine;
mod query_request;
mod query_result;
mod summary_state;
mod view_metrics;

pub use fallback::{FallbackClient, FallbackError, FallbackResponse};
pub use plan::{InstallError, InstalledPlan, PlanId};
pub use query_engine::{AnswerSource, EngineQueryResult, QueryEngineError};
pub use query_request::{QueryEval, QueryRequest};
pub use query_result::{
    Answer, InstantVector, InstantVectorElement, QueryResult, RangeVector, RangeVectorElement,
    ResultSample, Sample, Table, TableValue,
};
pub use summary_state::holds_order_sensitive_state;
pub use view_metrics::{CollectorPointSeries, CollectorStatePoint, CollectorViewMetric};

/// The resource attributes `--otlp-promote-resource-attributes` names: each
/// trimmed, empty ones left out. The planner writes them into the
/// collector-views file and the data plane labels OTLP series by them, and
/// the data plane refuses a file whose list differs from its flag's, so both
/// read the flag through this one rule.
pub fn promoted_resource_attributes(flag: &[String]) -> Vec<String> {
    flag.iter()
        .map(|name| name.trim().to_string())
        .filter(|name| !name.is_empty())
        .collect()
}

/// The largest time, in milliseconds either side of the epoch, the data
/// plane takes a sample at or answers a query at; beyond it a sample is
/// dropped and a query refused, as Prometheus refuses a time it cannot
/// represent. Leaves room for any window offset.
pub const MAX_TIME_MS: i64 = i64::MAX / 4;

/// The most steps after its start one range query may have, as Prometheus
/// allows (`(end - start) / step`). The plan never evaluates a longer
/// range: the Prometheus routes refuse it with 400, and
/// `ExecutorQueryEngine::execute` with an error (the ClickHouse and
/// Elasticsearch routes send it instant queries only today).
pub const MAX_RANGE_STEPS: i64 = 11_000;

/// One series' labels, name to value, `__name__` included, as query results
/// carry them.
pub type LabelSet = std::collections::BTreeMap<String, String>;

// `QueryRequest`'s language, re-exported so the query adapters, which use no
// ASAPPlanner crate, can build a request.
pub use asap_types::workload::{QueryLanguage, SqlDialect};
