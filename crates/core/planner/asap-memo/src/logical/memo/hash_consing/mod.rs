//! The one equality that makes two expressions one memo group, and two
//! candidates of a group one candidate: typed equality of the operator, its
//! arguments and input groups, confirmed by equal canonical forms
//! ([`same_value`], [`same_expression`]). [`Memo::find_or_add_group`] looks a group up
//! by it, Stage 0 included, and [`Memo::add_candidate`] finds a duplicate by
//! it. Parameters θ are not an argument of any operator (they are a
//! candidate's `LogicalProperties`), so builds of one family over one input
//! that differ only in θ are one group.
//!
//! [`Memo::find_or_add_group`]: super::Memo::find_or_add_group
//! [`Memo::add_candidate`]: super::Memo::add_candidate

use std::collections::hash_map::DefaultHasher;
use std::hash::Hasher;

use super::MemoGroupId;
use crate::CandidateForMemoGroup;
use asap_types::canonical_form::{canonical_hash, same_canonical_form, FloatBits};
use asap_types::ir::Operator;

/// A hash consistent with [`same_expression`], used only to narrow the
/// groups compared: SipHash over the expression's canonical form
/// (`asap_types::canonical_form`, signed zeros apart, every NaN one value).
pub(super) fn expression_hash(expression: &Operator<MemoGroupId>) -> u64 {
    let mut hasher = DefaultHasher::new();
    canonical_hash(expression, FloatBits::SignedZeros, &mut hasher);
    hasher.finish()
}

/// Whether `left` and `right` are one expression (operator, arguments and
/// input groups), as [`same_value`] decides it.
pub(super) fn same_expression(left: &Operator<MemoGroupId>, right: &Operator<MemoGroupId>) -> bool {
    same_value(left, right)
}

/// Typed equality, confirmed by equal canonical forms
/// (`asap_types::canonical_form`, [`FloatBits::SignedZeros`]): numeric
/// `PartialEq` alone conflates signed zeros. The canonical form is
/// additional evidence, never a replacement for typed equality, which
/// rejects every NaN. Together they tell signed zeros apart and accept no
/// NaN (`asap_types::canonical_form`'s policy).
pub(super) fn same_value<T: PartialEq + serde::Serialize>(left: &T, right: &T) -> bool {
    left == right && same_canonical_form(left, right, FloatBits::SignedZeros)
}

/// Whether `left` and `right` are one candidate of a group: the same
/// input requirements, so two readouts of one state with different required
/// accuracy are two candidates, and the same expression and logical
/// properties (parameters), each by [`same_value`]. Every typed comparison
/// runs before any canonical form is written: candidates of one group
/// mostly share their operator and differ in θ, and typed `==` on θ tells
/// them apart without writing the operator's canonical form.
pub(super) fn same_candidate(left: &CandidateForMemoGroup, right: &CandidateForMemoGroup) -> bool {
    let (left_parameters, right_parameters) = (
        left.logical_properties.parameters(),
        right.logical_properties.parameters(),
    );
    left.input_requirements == right.input_requirements
        && left.expression.operator == right.expression.operator
        && left_parameters == right_parameters
        && same_canonical_form(
            &left.expression.operator,
            &right.expression.operator,
            FloatBits::SignedZeros,
        )
        && same_canonical_form(&left_parameters, &right_parameters, FloatBits::SignedZeros)
}

#[cfg(test)]
mod tests;
