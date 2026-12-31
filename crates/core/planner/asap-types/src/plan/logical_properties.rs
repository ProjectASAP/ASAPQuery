//! A candidate's logical properties ([`LogicalProperties`]): its θ, as the
//! memo's candidates and the plan's materialized views carry it.

use crate::summary_type::SketchParams;

/// $p^{\log}_v = \boldsymbol\theta_v$. The summary type is the operator's
/// argument, not a property, and a tumbling-window chain's width is the
/// chain operator's argument. A candidate passing states on without building
/// them (`SummaryMerge`, and a `Filter`, `TimeRange` or `TimeShift` over
/// states) carries the θ of the states it reads.
/// The memo checks θ against the candidate's group's output when it adds
/// the candidate (`Memo::add_candidate`).
#[derive(Debug, Clone, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LogicalProperties {
    /// $\boldsymbol\theta_v$, from the algorithm's predefined list; `None` for
    /// an exact operator.
    parameters: Option<SketchParams>,
}

impl LogicalProperties {
    /// The logical properties with θ `parameters`, as a plan node carries
    /// them (`PhysicalASAPDAGNode::parameters`).
    pub fn of_parameters(parameters: Option<SketchParams>) -> Self {
        Self { parameters }
    }

    /// $\boldsymbol\theta_v$.
    pub fn parameters(&self) -> Option<&SketchParams> {
        self.parameters.as_ref()
    }
}
