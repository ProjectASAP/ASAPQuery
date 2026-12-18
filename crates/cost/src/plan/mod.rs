//! The whole physical plan DAG: how often each node is computed
//! ([`execution_demand`]) and the plan's cost (`cost`).

pub(crate) mod cost;
pub mod execution_demand;
pub mod kept_results;
pub mod latency_targets;
pub mod resident_windows;
