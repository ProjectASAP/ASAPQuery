//! The selection MILP split into its independent blocks, each solved by
//! HiGHS on its own.
//!
//! Two columns are in one block when a row reads both, directly or through
//! other columns; a row is in the block of its columns. Blocks share no
//! column and no row, so the MILP's optimum is the sum of the blocks'
//! optima and the plan is the union of their selections: the split is
//! exact. It happens after the model is built, so every sharing the model
//! offers stays in it; a block is only a part of the model no row links
//! to the rest.
//!
//! Example: a workload of PromQL queries over `data` and SQL queries over
//! `http` and `flows`, no state read across sources, has at least three
//! blocks: no row links the sources. Solved together, HiGHS spends most of
//! its time on the hardest block's root cuts and heuristics while carrying
//! the others; solved apart, the easy blocks finish in milliseconds and the
//! blocks run on parallel threads.
//!
//! The columns no row reads and the rows that read no column form one more
//! block, last, which HiGHS solves like the others (the rows join the
//! first block when no column is loose).

use std::sync::atomic::{AtomicUsize, Ordering};

use good_lp::{Constraint, Expression, IntoAffineExpression, ProblemVariables};
use highs::HighsModelStatus;

/// One column of a [`Milp`]: its objective coefficient, bounds and
/// integrality.
#[derive(Debug, PartialEq)]
struct MilpColumn {
    cost: f64,
    lower: f64,
    upper: f64,
    integer: bool,
}

/// One row of a [`Milp`]: `lower` ≤ Σ coefficient × column ≤ `upper`,
/// its `(column, coefficient)` entries ascending by column.
#[derive(Debug, Clone, PartialEq)]
struct MilpRow {
    lower: f64,
    upper: f64,
    entries: Vec<(usize, f64)>,
}

/// A minimization MILP as HiGHS takes it.
#[derive(Debug, Default, PartialEq)]
pub(super) struct Milp {
    columns: Vec<MilpColumn>,
    rows: Vec<MilpRow>,
}

impl Milp {
    /// The MILP good_lp hands HiGHS for minimizing `objective` over
    /// `problem`'s variables under `constraints`: a column per variable, in
    /// order, and a row per constraint, in order (good_lp keeps a
    /// constraint as `expression <= 0` or `expression == 0`).
    pub(super) fn of(
        problem: &ProblemVariables,
        objective: &Expression,
        constraints: &[Constraint],
    ) -> Self {
        let column_of = super::column_of(problem);
        let mut columns: Vec<MilpColumn> = problem
            .iter_variables_with_def()
            .map(|(_, definition)| MilpColumn {
                cost: 0.0,
                lower: definition.get_min(),
                upper: definition.get_max(),
                integer: definition.is_integer(),
            })
            .collect();
        for (variable, coefficient) in objective.linear_coefficients() {
            columns[column_of[&variable]].cost += coefficient;
        }
        let rows = constraints
            .iter()
            .map(|constraint| {
                let expression = constraint.expression();
                let upper = -expression.constant();
                let mut entries: Vec<(usize, f64)> = expression
                    .linear_coefficients()
                    .map(|(variable, coefficient)| (column_of[&variable], coefficient))
                    .collect();
                entries.sort_unstable_by_key(|&(column, _)| column);
                MilpRow {
                    lower: if constraint.is_equality() {
                        upper
                    } else {
                        f64::NEG_INFINITY
                    },
                    upper,
                    entries,
                }
            })
            .collect();
        Milp { columns, rows }
    }
}

/// One independent block: its columns and rows, ascending.
#[derive(Debug, PartialEq, Eq)]
pub(super) struct MilpBlock {
    columns: Vec<usize>,
    rows: Vec<usize>,
}

/// `milp` as one block holding every column and row: the MILP solved as
/// one HiGHS problem.
#[cfg(any(test, feature = "test-support"))]
fn whole(milp: &Milp) -> Vec<MilpBlock> {
    vec![MilpBlock {
        columns: (0..milp.columns.len()).collect(),
        rows: (0..milp.rows.len()).collect(),
    }]
}

#[cfg(any(test, feature = "test-support"))]
thread_local! {
    /// Set inside `with_selection_milp_solved_whole`.
    static SOLVE_WHOLE: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    /// The blocks of more than one column of the last MILP split on this
    /// thread.
    static LAST_BLOCKS_OVER_ONE_COLUMN: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// Runs `plan` with every selection MILP on this thread solved as one
/// HiGHS problem instead of block by block, so a test can check that the
/// split finds the whole model's optimum on planner-built MILPs.
#[cfg(feature = "test-support")]
pub fn with_selection_milp_solved_whole<R>(plan: impl FnOnce() -> R) -> R {
    struct Reset;
    impl Drop for Reset {
        fn drop(&mut self) {
            SOLVE_WHOLE.set(false);
        }
    }
    SOLVE_WHOLE.set(true);
    let _reset = Reset;
    plan()
}

/// How many independent blocks of more than one column the last selection
/// MILP split on this thread had, so a test can check that a workload
/// exercises the split.
#[cfg(feature = "test-support")]
pub fn last_selection_milp_blocks_over_one_column() -> usize {
    LAST_BLOCKS_OVER_ONE_COLUMN.get()
}

/// The blocks the planner solves `milp` by: [`independent_blocks`], or the
/// whole MILP as one block inside `with_selection_milp_solved_whole`.
pub(super) fn blocks_to_solve(milp: &Milp) -> Vec<MilpBlock> {
    #[cfg(any(test, feature = "test-support"))]
    if SOLVE_WHOLE.get() {
        return whole(milp);
    }
    let blocks = independent_blocks(milp);
    #[cfg(any(test, feature = "test-support"))]
    LAST_BLOCKS_OVER_ONE_COLUMN.set(
        blocks
            .iter()
            .filter(|block| block.columns.len() > 1)
            .count(),
    );
    blocks
}

/// The independent blocks of `milp`, ordered by their first column, then
/// (when there is any) one block of the columns no row reads and the rows
/// that read no column; without such columns, those rows join the first
/// block.
fn independent_blocks(milp: &Milp) -> Vec<MilpBlock> {
    let column_count = milp.columns.len();
    // Union-find over the columns: every row joins its columns.
    let mut parent: Vec<usize> = (0..column_count).collect();
    use crate::milp::dominance::union_find_root as root;
    for row in &milp.rows {
        if let Some(&(first, _)) = row.entries.first() {
            for &(column, _) in &row.entries[1..] {
                let (a, b) = (root(&mut parent, first), root(&mut parent, column));
                if a != b {
                    parent[a.max(b)] = a.min(b);
                }
            }
        }
    }
    let mut has_row = vec![false; column_count];
    for row in &milp.rows {
        if let Some(&(first, _)) = row.entries.first() {
            has_row[root(&mut parent, first)] = true;
        }
    }
    // Blocks in the order of their first column.
    let mut block_of_root: Vec<Option<usize>> = vec![None; column_count];
    let mut blocks: Vec<MilpBlock> = Vec::new();
    let mut rest = MilpBlock {
        columns: Vec::new(),
        rows: Vec::new(),
    };
    for column in 0..column_count {
        let at = root(&mut parent, column);
        if !has_row[at] {
            rest.columns.push(column);
            continue;
        }
        let block = *block_of_root[at].get_or_insert_with(|| {
            blocks.push(MilpBlock {
                columns: Vec::new(),
                rows: Vec::new(),
            });
            blocks.len() - 1
        });
        blocks[block].columns.push(column);
    }
    for (index, row) in milp.rows.iter().enumerate() {
        match row.entries.first() {
            Some(&(first, _)) => {
                let block =
                    block_of_root[root(&mut parent, first)].expect("a block per row's columns");
                blocks[block].rows.push(index);
            }
            None => rest.rows.push(index),
        }
    }
    if rest.columns.is_empty() && !blocks.is_empty() {
        // HiGHS takes a problem without columns as empty, whatever its
        // rows' bounds, so rows without columns go to a block with columns.
        blocks[0].rows.extend(rest.rows);
        blocks[0].rows.sort_unstable();
    } else if !rest.columns.is_empty() || !rest.rows.is_empty() {
        blocks.push(rest);
    }
    blocks
}

/// How HiGHS solves each block.
#[derive(Debug, Clone, Copy, PartialEq, Default)]
pub(super) struct HighsSettings {
    /// HiGHS's primal and MIP feasibility tolerance; its default when
    /// `None`.
    pub(super) feasibility_tolerance: Option<f64>,
    /// Solve the LP relaxation instead of the MILP.
    pub(super) relaxation: bool,
}

/// A solved [`Milp`]: every column's value and the objective.
#[derive(Debug, Clone, PartialEq)]
pub(super) struct SolvedMilp {
    pub(super) column_values: Vec<f64>,
    pub(super) objective: f64,
}

/// Why a [`Milp`] has no solution: `Infeasible` or
/// `UnboundedOrInfeasible` when a block is, else the status of the first
/// block (in block order) without one, or HiGHS's failure.
#[derive(Debug, Clone, PartialEq)]
pub(super) enum MilpSolveError {
    Status(HighsModelStatus),
    Solver(String),
}

/// The most threads that solve blocks at once. Each block is solved by
/// HiGHS on one thread and the solution is assembled in block order, so the
/// plan does not depend on the thread count.
pub(super) const MOST_BLOCK_SOLVER_THREADS: usize = 4;

/// Solves `milp` block by block (`blocks` partitions its columns and rows:
/// [`blocks_to_solve`]), at gap 0, on up to `threads` threads; the result
/// is assembled in block order, so it does not depend on which thread
/// solved which block.
pub(super) fn solve_by_blocks(
    milp: &Milp,
    blocks: &[MilpBlock],
    settings: HighsSettings,
    threads: usize,
) -> Result<SolvedMilp, MilpSolveError> {
    // The largest blocks first, so a large block does not start last.
    let mut order: Vec<usize> = (0..blocks.len()).collect();
    order.sort_by_key(|&block| std::cmp::Reverse(blocks[block].columns.len()));
    let threads = threads.clamp(1, blocks.len().max(1));
    let mut solved: Vec<Option<BlockResult>> = vec![None; blocks.len()];
    if threads == 1 {
        for &block in &order {
            solved[block] = Some(solve_block(milp, &blocks[block], settings));
        }
    } else {
        let next = AtomicUsize::new(0);
        let per_thread: Vec<Vec<(usize, BlockResult)>> = std::thread::scope(|scope| {
            let workers: Vec<_> = (0..threads)
                .map(|_| {
                    scope.spawn(|| {
                        let mut done = Vec::new();
                        while let Some(&block) = order.get(next.fetch_add(1, Ordering::Relaxed)) {
                            done.push((block, solve_block(milp, &blocks[block], settings)));
                        }
                        done
                    })
                })
                .collect();
            workers
                .into_iter()
                .map(|worker| worker.join().expect("a block solver thread"))
                .collect()
        });
        for (block, result) in per_thread.into_iter().flatten() {
            solved[block] = Some(result);
        }
    }
    let solved: Vec<BlockResult> = solved
        .into_iter()
        .map(|result| result.expect("every block solved"))
        .collect();
    // An infeasible block makes the whole MILP infeasible, whatever another
    // block ended with; otherwise the first failing block's error.
    let infeasible = solved.iter().find_map(|result| match result {
        Err(
            error @ MilpSolveError::Status(
                HighsModelStatus::Infeasible | HighsModelStatus::UnboundedOrInfeasible,
            ),
        ) => Some(error.clone()),
        _ => None,
    });
    if let Some(error) = infeasible {
        return Err(error);
    }
    let mut column_values = vec![0.0; milp.columns.len()];
    let mut objective = 0.0;
    // Assembled in block order, whichever thread solved a block.
    for (block, result) in blocks.iter().zip(solved) {
        let (values, block_objective) = result?;
        for (&column, value) in block.columns.iter().zip(values) {
            column_values[column] = value;
        }
        objective += block_objective;
    }
    Ok(SolvedMilp {
        column_values,
        objective,
    })
}

/// `milp` as one HiGHS problem, for tests that compare it with the split.
#[cfg(test)]
fn solve_whole(milp: &Milp, settings: HighsSettings) -> Result<SolvedMilp, MilpSolveError> {
    solve_by_blocks(milp, &whole(milp), settings, 1)
}

/// A solved block's column values (in its column order) and objective.
type BlockResult = Result<(Vec<f64>, f64), MilpSolveError>;

/// Solves `block` of `milp` as its own HiGHS problem: its columns and rows
/// in their order in `milp`, at gap 0 on one thread.
fn solve_block(milp: &Milp, block: &MilpBlock, settings: HighsSettings) -> BlockResult {
    let mut problem = highs::RowProblem::default();
    let columns: Vec<highs::Col> = block
        .columns
        .iter()
        .map(|&column| {
            let MilpColumn {
                cost,
                lower,
                upper,
                integer,
            } = milp.columns[column];
            problem.add_column_with_integrality(cost, lower..=upper, integer)
        })
        .collect();
    for &row in &block.rows {
        let MilpRow {
            lower,
            upper,
            ref entries,
        } = milp.rows[row];
        problem.add_row(
            lower..=upper,
            entries
                .iter()
                // `block.columns` is ascending.
                .map(|&(column, coefficient)| {
                    let at = block
                        .columns
                        .binary_search(&column)
                        .expect("a column of the block");
                    (columns[at], coefficient)
                }),
        );
    }
    let mut model = problem
        .try_optimise(highs::Sense::Minimise)
        .map_err(|status| MilpSolveError::Solver(format!("{status:?}")))?;
    super::set_selection_solve_options(&mut model, 0.0, false, settings.relaxation);
    if let Some(tolerance) = settings.feasibility_tolerance {
        model.set_option("primal_feasibility_tolerance", tolerance);
        model.set_option("mip_feasibility_tolerance", tolerance);
    }
    let solved = model
        .try_solve()
        .map_err(|status| MilpSolveError::Solver(format!("{status:?}")))?;
    if settings.relaxation && solved.status() != HighsModelStatus::Optimal {
        return Err(MilpSolveError::Status(solved.status()));
    }
    let values =
        super::solution_columns(&solved, block.columns.len()).map_err(MilpSolveError::Status)?;
    Ok((values, solved.objective_value()))
}

#[cfg(test)]
mod tests;
