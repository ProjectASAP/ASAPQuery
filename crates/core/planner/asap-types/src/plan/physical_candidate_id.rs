//! A physical candidate's id as a plan node records it ([`PhysicalCandidateId`]).

/// A physical candidate, by index in Stage 2's physical candidates
/// (`PhysicalASAPMemoCandidates::physical_candidates`): the one a plan node
/// was selected from (`PhysicalASAPDAGNode::selected_physical_candidate`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, serde::Serialize)]
pub struct PhysicalCandidateId(pub usize);
