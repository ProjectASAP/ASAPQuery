//! [`ParsedWorkload`] — a [`PlanningWorkload`] whose queries have been lowered
//! to the operator IR.
//!
//! This is the boundary between the query-language frontends and Stage 1,
//! logical ASAP-aware optimization. Everything downstream of lowering consumes this type
//! and never sees query text, a catalog, or a query language; everything the
//! optimizer still needs about *demand* — recurrence, predictability,
//! execution time, accuracy requirement — is read off the retained
//! [`PlanningWorkload`], which the lowering never consumes.

use std::collections::BTreeSet;
use std::rc::Rc;

use crate::ir::{HoleId, OperatorNode, QueryRoot, ScalarExpr};
use crate::workload::{DataWorkload, HoleSource, PlanningWorkload, QueryWorkload, WorkloadError};

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ParsedWorkloadError {
    #[error(
        "{lowered} lowered expression(s) for a workload with {entries} normalized entry/entries"
    )]
    LengthMismatch { entries: usize, lowered: usize },
}

/// One lowered expression per normalized workload entry, in
/// [`QueryWorkload::entries`] order (batch first, then repeating).
///
/// Positional correspondence between the lowered roots and the workload's
/// entries is an invariant, not a convention: the fields are private and
/// [`Self::from_roots`] is the only constructor, so a caller cannot hand the
/// optimizer a root bound to the wrong entry's recurrence.
#[derive(Debug, Clone)]
pub struct ParsedWorkload {
    workload: PlanningWorkload,
    exprs: Vec<Rc<OperatorNode>>,
    operator_indices: Vec<usize>,
    scalars: Vec<(usize, ScalarExpr)>,
}

impl ParsedWorkload {
    /// `roots[i]` must be the lowering of `workload.query_workload.entries()`'s
    /// `i`-th entry.
    pub fn from_roots(
        workload: PlanningWorkload,
        roots: Vec<QueryRoot>,
    ) -> Result<Self, ParsedWorkloadError> {
        let entries = workload.query_workload.entries().count();
        if entries != roots.len() {
            return Err(ParsedWorkloadError::LengthMismatch {
                entries,
                lowered: roots.len(),
            });
        }
        let mut exprs = Vec::new();
        let mut operator_indices = Vec::new();
        let mut scalars = Vec::new();
        for (index, root) in roots.into_iter().enumerate() {
            match root {
                QueryRoot::Operator(node) => {
                    operator_indices.push(index);
                    exprs.push(node);
                }
                QueryRoot::Scalar(expr) => scalars.push((index, expr)),
            }
        }
        Ok(Self {
            workload,
            exprs,
            operator_indices,
            scalars,
        })
    }

    pub fn query_workload(&self) -> &QueryWorkload {
        &self.workload.query_workload
    }

    pub fn data_workload(&self) -> Option<&DataWorkload> {
        self.workload.data_workload.as_ref()
    }

    pub fn len(&self) -> usize {
        self.exprs.len() + self.scalars.len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// The retained workload's own validation — entry legality and data-workload
    /// consistency. The PromQL-specific checks it also runs were already a
    /// precondition of the lowering that produced `self`.
    pub fn validate(&self) -> Result<(), WorkloadError> {
        self.workload.validate()?;
        self.validate_holes()
    }

    /// The roots, in entry order: `roots[i]` answers entry `i`.
    pub fn roots(&self) -> Vec<QueryRoot> {
        self.map_roots(|node| Ok::<_, std::convert::Infallible>(Rc::clone(node)))
            .unwrap_or_else(|never| match never {})
    }

    /// The roots, in entry order, each operator root replaced by `f` of it.
    pub fn map_roots<E>(
        &self,
        mut f: impl FnMut(&Rc<OperatorNode>) -> Result<Rc<OperatorNode>, E>,
    ) -> Result<Vec<QueryRoot>, E> {
        let mut roots: Vec<(usize, QueryRoot)> = self
            .operator_indices
            .iter()
            .zip(&self.exprs)
            .map(|(&index, node)| Ok((index, QueryRoot::Operator(f(node)?))))
            .collect::<Result<_, E>>()?;
        roots.extend(
            self.scalars
                .iter()
                .map(|(index, expr)| (*index, QueryRoot::Scalar(expr.clone()))),
        );
        roots.sort_by_key(|(index, _)| *index);
        Ok(roots.into_iter().map(|(_, root)| root).collect())
    }

    /// Which queries start after which: a query reading a hole that an
    /// upstream query binds (`HoleSource::Upstream`) starts after that
    /// query returns. Example: q1 binding `$Y` and q2 reading `host IN $Y`
    /// give `{upstream: 0, dependent: 1}`. One entry per pair, by dependent
    /// then upstream.
    pub fn query_dependencies(&self) -> Vec<QueryDependency> {
        let holes = &self.workload.query_workload.holes;
        let mut dependencies: Vec<QueryDependency> = self
            .holes_read()
            .flat_map(|(dependent, read)| {
                holes
                    .iter()
                    .filter(move |hole| read.contains(&hole.id))
                    .filter_map(move |hole| match hole.bound_by {
                        HoleSource::Upstream { query_index, .. } => Some(QueryDependency {
                            upstream: query_index,
                            dependent,
                        }),
                        HoleSource::Asker => None,
                    })
            })
            .collect();
        dependencies.sort_by_key(|dependency| (dependency.dependent, dependency.upstream));
        dependencies.dedup();
        dependencies
    }
    /// Each query's entry index and the holes its root reads, operator
    /// roots first, then scalar roots.
    pub fn holes_read(&self) -> impl Iterator<Item = (usize, BTreeSet<HoleId>)> + '_ {
        let operator_roots = self
            .operator_indices
            .iter()
            .zip(&self.exprs)
            .map(|(&index, root)| (index, root.reads_holes()));
        let scalar_roots = self.scalars.iter().map(|(index, expr)| {
            let holes = expr
                .operator_refs()
                .into_iter()
                .flat_map(|node| node.reads_holes())
                .collect();
            (*index, holes)
        });
        operator_roots.chain(scalar_roots)
    }

    /// Checks the holes the queries read against the hole table: each read
    /// hole is declared, each declared hole is read, and a hole an upstream
    /// query binds is read only after that query.
    fn validate_holes(&self) -> Result<(), WorkloadError> {
        let table = &self.workload.query_workload.holes;
        let mut read = BTreeSet::new();
        for (query_index, holes) in self.holes_read() {
            for id in holes {
                let hole = table.iter().find(|hole| hole.id == id).ok_or_else(|| {
                    WorkloadError::UndeclaredHole {
                        hole: id.0.clone(),
                        query_index,
                    }
                })?;
                if let HoleSource::Upstream {
                    query_index: upstream,
                    ..
                } = hole.bound_by
                {
                    if upstream >= query_index {
                        return Err(WorkloadError::HoleUpstreamNotBefore {
                            hole: id.0.clone(),
                            query_index,
                            upstream_query_index: upstream,
                        });
                    }
                }
                read.insert(id);
            }
        }
        match table.iter().find(|hole| !read.contains(&hole.id)) {
            Some(unread) => Err(WorkloadError::UnreadHole {
                hole: unread.id.0.clone(),
            }),
            None => Ok(()),
        }
    }
}

/// Query `dependent` starts only after query `upstream` returns, both as
/// positions in `QueryWorkload::entries`
/// ([`ParsedWorkload::query_dependencies`]). Example: a SIL query reading `$Y`
/// after the query that binds `$Y`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct QueryDependency {
    pub upstream: usize,
    pub dependent: usize,
}
