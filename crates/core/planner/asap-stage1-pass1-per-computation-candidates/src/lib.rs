//! `asap-stage1-pass1-per-computation-candidates` — Stage 1, Pass 1:
//! each memo group's initial candidates. Its one entry is [`pass1_memo`],
//! which fills the memo groups of Stage 0's
//! [`Memo`] with their initial candidates (exact,
//! exact accumulator, one summary build per listed parameter configuration
//! with separate readouts, fused builds), every intermediate result its own
//! group; Pass 2 extends that memo.
//!
//! It depends only on `asap-types` (its input and output memo are in
//! `asap_memo`). It depends on no other stage
//! crate, and the planner facade calls it after Stage 0. It depends on no
//! query-language frontend either; its tests build their input memo through
//! `Memo::find_or_add_group` and `Memo::add_query`.
//!
//! Pass 1 reads no accuracy target and sets no input requirement: the error
//! of each build follows from its parameters (`parameter_list`), and Pass 2
//! gives each readout its required accuracy, decides the logical edges and
//! eliminates the candidates no query can use.

/// Stage 1, Pass 1's candidates: each way to compute a group, added to the
/// memo for the computation targets.
mod candidates;
/// Stage 1, Pass 1's computation targets over the memo groups.
mod computation_targets;
/// How a summary realizes an aggregate intent: the sketch algorithms that
/// serve it, the input a summary consumes and the keyed heap over a larger
/// sub-expression.
mod summary_realization;
/// Fixtures this crate's own tests share.
#[cfg(test)]
mod test_fixtures;
/// Pass 1's tests over memos built through the `Memo` methods.
#[cfg(test)]
mod tests;

use asap_memo::{CandidateError, InvariantViolation, Memo, MemoGroupError, MemoGroupId};
use asap_types::deployment_capabilities::DeploymentExclusion;
use asap_types::ir::operator::AggIntent;
use asap_types::ir::schema::Schema;
use asap_types::ir::{FreeVariableId, Operator, SchemaDerivationError, Slot};
use asap_types::workload::{FreeVariableDomain, FreeVariableValue};
use thiserror::Error;

use candidates::add_pass1_candidates;
use computation_targets::computation_targets;

/// Why Pass 1 could not add a group's candidates.
#[derive(Debug, Error)]
pub enum PerComputationCandidateError {
    /// A query's DAG breaks the node rules (the planner facade's
    /// `QueryRoot::validate_structure` before Stage 0).
    #[error(transparent)]
    Structure(#[from] SchemaDerivationError),
    /// A group Pass 1 built is not valid over its input groups
    /// (`Memo::find_or_add_group`): a bug in the rule that built it.
    #[error(transparent)]
    MemoGroup(#[from] MemoGroupError),
    #[error("logical candidate input already contains ASAP operators")]
    ContainsAsap,
    /// A candidate Pass 1 built breaks the node rules or does not output
    /// its group's result: a bug in the rule that built it.
    #[error(transparent)]
    Candidate(#[from] CandidateError),
    #[error("unsupported substitution in logical ASAP-aware optimization: {0}")]
    Unsupported(&'static str),
    /// The memo breaks one of its invariants after Stage 0 or Pass 1: a
    /// planner bug.
    #[error(transparent)]
    Invariant(#[from] InvariantViolation),
}

impl PerComputationCandidateError {
    /// The memo invariant broken, whether found after a stage or when a
    /// group or candidate was added; `None` for any other failure.
    pub fn invariant_violation(&self) -> Option<&InvariantViolation> {
        match self {
            Self::Invariant(violation)
            | Self::MemoGroup(MemoGroupError::Invariant(violation))
            | Self::Candidate(CandidateError::Invariant(violation)) => Some(violation),
            _ => None,
        }
    }
}

/// Stage 1, Pass 1: the initial candidates of the memo groups of `memo`
/// (Stage 0's, without candidates). It finds one computation target per
/// measure of each aggregate group with a realization besides exact
/// execution, skips each summary whose sketch algorithm, or the readout
/// the measure reads from it, one of the deployment's `exclusions`
/// (`DeploymentCapabilities::exclusions`) rules out outright (e.g. every
/// KLL build when the executor does not list KLL, or a quantile's KLL when
/// it lists KLL without `Quantile`; Stage 2 prunes the rest the deployment
/// cannot run), and adds each way to
/// compute a group as candidates, through
/// `Memo::find_or_add_group` and `Memo::add_candidate`: every group's own
/// expression, exact accumulators, one summary build per configuration of
/// the algorithm's predefined list with separate readouts, and fused builds.
/// Accuracy prunes nothing here: Pass 2 gives each readout its required
/// accuracy and eliminates the candidates no query can use.
pub fn pass1_memo(
    mut memo: Memo,
    exclusions: &[DeploymentExclusion],
) -> Result<Memo, PerComputationCandidateError> {
    let targets = computation_targets(&memo, exclusions)?;
    add_pass1_candidates(&mut memo, &targets)?;
    Ok(memo)
}

/// `measure` as Pass 1 sizes its summaries: a value as it is, and a
/// top-k's `k` or a quantile's `q` that is a free variable replaced by the largest
/// value of the free variable's choice. For `k` the size is what matters: a heap of
/// at least the largest `k` serves every `k`. For `q` the level only
/// names the readout: the theoretical guarantees (KLL's rank error,
/// DDSketch's relative error) do not depend on it, and Pass 2 checks a
/// measured guarantee at every level of the choice
/// (`ErrorMetricsOfMemo::statistics_held_for`). `None` for a measure that
/// is a free variable; for a validated free variable table (`QueryWorkload` validation:
/// every choice has an alternative) the other `None` paths cannot happen:
/// a memo made with `Memo::with_free_variables` refuses a group that reads an
/// undeclared free variable or one that is not a choice of that slot's values
/// (`MemoGroupError::UndeclaredFreeVariable`, `FreeVariableKindMismatch`), and only an
/// empty choice has no largest value.
///
/// Example: `TopK { k: FreeVariable("q7.c0") }` with `q7.c0` a choice of 3 and 50
/// rows is sized as `TopK { k: 50 }`.
fn sized_measure(memo: &Memo, measure: &Slot<AggIntent>) -> Option<AggIntent> {
    let largest = |free_variable: &FreeVariableId,
                   value: fn(&FreeVariableValue) -> Option<f64>|
     -> Option<f64> {
        let FreeVariableDomain::Choice { alternatives } =
            &memo.free_variable(free_variable)?.domain
        else {
            return None;
        };
        alternatives
            .iter()
            .map(|alternative| value(&alternative.value))
            .collect::<Option<Vec<f64>>>()?
            .into_iter()
            .reduce(f64::max)
    };
    Some(match measure.value()? {
        AggIntent::TopK {
            k: Slot::FreeVariable(free_variable),
        } => {
            let k = largest(free_variable, |value| match value {
                FreeVariableValue::RowCount(k) => Some(*k as f64),
                _ => None,
            })?;
            AggIntent::TopK {
                k: Slot::Value(k as usize),
            }
        }
        AggIntent::Quantile {
            col,
            q: Slot::FreeVariable(free_variable),
        } => AggIntent::Quantile {
            col: *col,
            q: Slot::Value(largest(free_variable, |value| match value {
                FreeVariableValue::QuantileLevel(q) => Some(*q),
                _ => None,
            })?),
        },
        intent => intent.clone(),
    })
}

/// The expression of group `group`.
fn expression(memo: &Memo, group: MemoGroupId) -> &Operator<MemoGroupId> {
    &memo.groups()[group.0 as usize].expression
}

/// The output schema of group `group`.
fn schema(memo: &Memo, group: MemoGroupId) -> &Schema {
    &memo.groups()[group.0 as usize].group_properties.schema
}
