//! The installed plan both engines install ([`InstalledPlan`]): a validated
//! plan, the id it was installed under and the parallelism plan the
//! planner decided for it; and why an engine refuses a plan
//! ([`InstallError`]).

#![warn(unreachable_pub)]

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
