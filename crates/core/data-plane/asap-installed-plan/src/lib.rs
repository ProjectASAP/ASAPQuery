//! The installed plan both engines install ([`InstalledPlan`]): a validated
//! plan, the id it was installed under and the parallelism plan the
//! planner decided for it; why an engine refuses a plan
//! ([`InstallError`]); and what this data plane executes and keeps
//! ([`backend_capabilities`]), the deployment capabilities its plans are
//! planned for.

#![warn(unreachable_pub)]

use asap_types::deployment_capabilities::DeploymentCapabilities;
use asap_types::plan::installable_plan::InstallablePlan;

use asap_types::plan::parallelism_plan::ParallelismPlan;

/// The installed plan's version for the workload. v1 installs one plan,
/// as `PlanId(1)`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct PlanId(pub u64);

/// A validated `InstallablePlan` with the id it was installed under and how
/// it is parallelized. Nothing else: everything else an engine derives from
/// the plan, it computes from `plan`.
#[derive(Debug, Clone, PartialEq)]
pub struct InstalledPlan {
    pub id: PlanId,
    pub plan: InstallablePlan,
    /// Decided by the planner's parallelism phase for this deployment's
    /// threads; the engines execute it and decide none of it.
    pub parallelism: ParallelismPlan,
}

/// Why an engine refused a plan; the installer stops and returns it to its
/// caller.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{message}")]
pub struct InstallError {
    pub message: String,
}

impl InstallError {
    pub fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
        }
    }
}

/// What this data plane can execute and keep: every summary the
/// planner's executor builds (the planner's default when left `None`) and
/// raw samples, kept in its store for query-time `Scan`s. It refreshes no
/// view on first read yet, so no query-time result is kept across
/// evaluations. It keeps each planned query's final answer per evaluation
/// time (the data plane's result cache), so a range request's earlier
/// steps are read from the cache and their inputs need not be kept for
/// the whole span (`final_query_results_cached`).
pub fn backend_capabilities() -> DeploymentCapabilities {
    DeploymentCapabilities {
        supported_summaries: None,
        raw_data_retained: true,
        query_time_results_retained: false,
        final_query_results_cached: true,
        ..DeploymentCapabilities::default()
    }
}
