//! Block detection, and the optimum solved block by block against the
//! same MILP solved whole, on small generated MILPs (planner-built MILPs:
//! `integration-tests`, `stage3_block_solve`).

use good_lp::{constraint, variable, Expression, ProblemVariables};

use super::*;

const INF: f64 = f64::INFINITY;

fn binary(cost: f64) -> MilpColumn {
    MilpColumn {
        cost,
        lower: 0.0,
        upper: 1.0,
        integer: true,
    }
}

fn at_least(lower: f64, entries: &[(usize, f64)]) -> MilpRow {
    MilpRow {
        lower,
        upper: INF,
        entries: entries.to_vec(),
    }
}

/// Whether `a` and `b` agree to `relative` of the larger magnitude (at
/// least 1).
fn close(a: f64, b: f64, relative: f64) -> bool {
    (a - b).abs() <= relative * a.abs().max(b.abs()).max(1.0)
}

#[test]
fn columns_linked_through_rows_are_one_block() {
    // Rows 0 and 1 link columns 0, 2 and 4 (through column 2); row 2 links
    // 1 and 3; no row reads column 5 and row 3 reads no column, so they are
    // the last block.
    let milp = Milp {
        columns: (0..6).map(|j| binary(j as f64)).collect(),
        rows: vec![
            at_least(1.0, &[(0, 1.0), (2, 1.0)]),
            at_least(1.0, &[(2, 1.0), (4, 1.0)]),
            at_least(1.0, &[(1, 1.0), (3, 1.0)]),
            at_least(-1.0, &[]),
        ],
    };
    assert_eq!(
        independent_blocks(&milp),
        vec![
            MilpBlock {
                columns: vec![0, 2, 4],
                rows: vec![0, 1],
            },
            MilpBlock {
                columns: vec![1, 3],
                rows: vec![2],
            },
            MilpBlock {
                columns: vec![5],
                rows: vec![3],
            },
        ]
    );
}

#[test]
fn a_row_over_every_column_makes_one_block() {
    let milp = Milp {
        columns: (0..4).map(|_| binary(1.0)).collect(),
        rows: vec![
            at_least(1.0, &[(0, 1.0), (1, 1.0)]),
            at_least(1.0, &[(2, 1.0), (3, 1.0)]),
            at_least(2.0, &[(0, 1.0), (1, 1.0), (2, 1.0), (3, 1.0)]),
        ],
    };
    assert_eq!(
        independent_blocks(&milp),
        vec![MilpBlock {
            columns: vec![0, 1, 2, 3],
            rows: vec![0, 1, 2],
        }]
    );
}

#[test]
fn a_good_lp_model_becomes_highs_columns_and_rows() {
    let mut problem = ProblemVariables::new();
    let x = problem.add(variable().binary());
    let y = problem.add(variable().min(0.0).max(10.0));
    let z = problem.add(variable().min(0.0));
    let objective: Expression = 3.0 * x + 2.0 * y;
    let constraints = vec![
        constraint!(y + x >= 1.0),
        constraint!(y <= 4.0),
        constraint!(x == 1.0),
    ];
    let milp = Milp::of(&problem, &objective, &constraints);
    assert_eq!(
        milp.columns,
        vec![
            MilpColumn {
                cost: 3.0,
                lower: 0.0,
                upper: 1.0,
                integer: true,
            },
            MilpColumn {
                cost: 2.0,
                lower: 0.0,
                upper: 10.0,
                integer: false,
            },
            MilpColumn {
                cost: 0.0,
                lower: 0.0,
                upper: INF,
                integer: false,
            },
        ]
    );
    // good_lp keeps every row as `expression <= 0`: `y + x >= 1` is
    // `1 - x - y <= 0`, so `-x - y <= -1`.
    assert_eq!(
        milp.rows,
        vec![
            MilpRow {
                lower: -INF,
                upper: -1.0,
                entries: vec![(0, -1.0), (1, -1.0)],
            },
            MilpRow {
                lower: -INF,
                upper: 4.0,
                entries: vec![(1, 1.0)],
            },
            MilpRow {
                lower: 1.0,
                upper: 1.0,
                entries: vec![(0, 1.0)],
            },
        ]
    );
    let _ = z;
}

/// A deterministic generator (64-bit LCG) for the generated MILPs.
struct Lcg(u64);

impl Lcg {
    fn next(&mut self) -> f64 {
        self.0 = self
            .0
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        (self.0 >> 11) as f64 / (1u64 << 53) as f64
    }
}

/// `block_count` covering blocks of 12 binary columns and 8 rows each
/// (every row needs at least 2 of its 4 to 6 columns, a row of one block
/// may also reach into the next when `linked`), plus a continuous column
/// no row reads; costs are random, so the optimum is unique.
fn covering_milp(seed: u64, block_count: usize, linked: bool) -> Milp {
    let mut random = Lcg(seed);
    let per_block = 12;
    let mut milp = Milp::default();
    for _ in 0..block_count * per_block {
        milp.columns.push(binary(1.0 + 9.0 * random.next()));
    }
    for block in 0..block_count {
        for row in 0..8 {
            let mut columns: Vec<usize> = (0..4 + (row % 3))
                .map(|_| block * per_block + (random.next() * per_block as f64) as usize)
                .collect();
            if linked && row == 0 && block + 1 < block_count {
                columns.push((block + 1) * per_block);
            }
            columns.sort_unstable();
            columns.dedup();
            let entries: Vec<(usize, f64)> = columns
                .into_iter()
                .map(|column| (column, 1.0 + random.next()))
                .collect();
            milp.rows.push(at_least(2.0, &entries));
        }
    }
    milp.columns.push(MilpColumn {
        cost: 0.5,
        lower: 0.0,
        upper: 3.0,
        integer: false,
    });
    milp
}

#[test]
fn solving_block_by_block_finds_the_whole_models_optimum() {
    for seed in 1..=5 {
        let milp = covering_milp(seed, 6, false);
        let blocks = independent_blocks(&milp);
        // Six blocks, and the continuous column no row reads.
        assert_eq!(blocks.len(), 7, "seed {seed}");
        let whole = solve_whole(&milp, HighsSettings::default()).unwrap();
        for threads in [1, MOST_BLOCK_SOLVER_THREADS] {
            let split = solve_by_blocks(&milp, &blocks, HighsSettings::default(), threads).unwrap();
            assert!(
                close(split.objective, whole.objective, 1e-9),
                "seed {seed}, {threads} threads: {} vs {}",
                split.objective,
                whole.objective
            );
            assert_eq!(
                split.column_values, whole.column_values,
                "seed {seed}, {threads} threads"
            );
        }
    }
}

#[test]
fn linked_blocks_are_solved_as_one() {
    let milp = covering_milp(7, 4, true);
    let blocks = independent_blocks(&milp);
    // One block, and the continuous column no row reads.
    assert_eq!(blocks.len(), 2);
    let whole = solve_whole(&milp, HighsSettings::default()).unwrap();
    let split = solve_by_blocks(&milp, &blocks, HighsSettings::default(), 2).unwrap();
    assert!(close(split.objective, whole.objective, 1e-9));
    assert_eq!(split.column_values, whole.column_values);
}

#[test]
fn the_lp_relaxation_block_by_block_is_the_whole_relaxation() {
    let milp = covering_milp(11, 5, false);
    let blocks = independent_blocks(&milp);
    let relaxation = HighsSettings {
        relaxation: true,
        ..HighsSettings::default()
    };
    let whole = solve_whole(&milp, relaxation).unwrap();
    let split = solve_by_blocks(&milp, &blocks, relaxation, 3).unwrap();
    assert!(close(split.objective, whole.objective, 1e-9));
    let integral = solve_whole(&milp, HighsSettings::default()).unwrap();
    assert!(split.objective <= integral.objective + 1e-9);
}

#[test]
fn a_loose_column_takes_its_cheapest_bound() {
    let milp = Milp {
        columns: vec![
            binary(1.0),
            MilpColumn {
                cost: -2.0,
                lower: 0.0,
                upper: 3.0,
                integer: false,
            },
            MilpColumn {
                cost: 0.0,
                lower: -1.0,
                upper: 5.0,
                integer: false,
            },
        ],
        rows: vec![at_least(1.0, &[(0, 1.0)])],
    };
    let blocks = independent_blocks(&milp);
    assert_eq!(blocks.last().unwrap().columns, vec![1, 2]);
    let split = solve_by_blocks(&milp, &blocks, HighsSettings::default(), 1).unwrap();
    assert_eq!(split.column_values[..2], [1.0, 3.0]);
    assert!(close(split.objective, 1.0 - 6.0, 1e-12));
}

#[test]
fn a_loose_integer_column_takes_its_cheapest_integer() {
    // Integer columns no row reads: cost 1 over [0.5, 3] takes 1, cost -1
    // over [0, 2.5] takes 2.
    let integer = |cost: f64, lower: f64, upper: f64| MilpColumn {
        cost,
        lower,
        upper,
        integer: true,
    };
    let milp = Milp {
        columns: vec![integer(1.0, 0.5, 3.0), integer(-1.0, 0.0, 2.5)],
        rows: vec![],
    };
    let blocks = independent_blocks(&milp);
    let split = solve_by_blocks(&milp, &blocks, HighsSettings::default(), 1).unwrap();
    assert_eq!(split.column_values, vec![1.0, 2.0]);
    assert!(close(split.objective, 1.0 - 2.0, 1e-12));
    assert_eq!(split, solve_whole(&milp, HighsSettings::default()).unwrap());
}

#[test]
fn an_infeasible_block_makes_the_milp_infeasible() {
    let mut milp = covering_milp(3, 2, false);
    // Column 0 is binary: it cannot reach 2.
    milp.rows.push(at_least(2.0, &[(0, 1.0)]));
    let blocks = independent_blocks(&milp);
    assert_eq!(
        solve_by_blocks(&milp, &blocks, HighsSettings::default(), 2),
        Err(MilpSolveError::Status(HighsModelStatus::Infeasible))
    );
}

/// Block 0 is unbounded (a continuous column of cost -1 with no upper
/// bound) and block 1 is infeasible (a binary column that must reach 2):
/// the MILP is reported infeasible, as the whole model is, not by the
/// first failing block's status.
#[test]
fn an_infeasible_block_is_reported_before_another_blocks_failure() {
    let milp = Milp {
        columns: vec![
            MilpColumn {
                cost: -1.0,
                lower: 0.0,
                upper: INF,
                integer: false,
            },
            binary(1.0),
        ],
        rows: vec![at_least(0.0, &[(0, 1.0)]), at_least(2.0, &[(1, 1.0)])],
    };
    let blocks = independent_blocks(&milp);
    assert_eq!(blocks.len(), 2);
    assert_eq!(
        solve_by_blocks(&milp, &blocks, HighsSettings::default(), 1),
        Err(MilpSolveError::Status(HighsModelStatus::Infeasible))
    );
}

#[test]
fn a_row_without_columns_holds_only_when_its_bounds_contain_zero() {
    let mut milp = covering_milp(5, 2, false);
    milp.rows.push(at_least(-1.0, &[]));
    let blocks = independent_blocks(&milp);
    assert!(solve_by_blocks(&milp, &blocks, HighsSettings::default(), 1).is_ok());
    milp.rows.push(at_least(1.0, &[]));
    let blocks = independent_blocks(&milp);
    assert_eq!(
        solve_by_blocks(&milp, &blocks, HighsSettings::default(), 1),
        Err(MilpSolveError::Status(HighsModelStatus::Infeasible))
    );
}

#[test]
fn rows_without_columns_join_a_block_with_columns() {
    // Without a loose column, the row that reads no column joins block 0,
    // so HiGHS checks it.
    let milp_of = |rows: Vec<MilpRow>| Milp {
        columns: vec![binary(1.0), binary(2.0)],
        rows: [vec![at_least(1.0, &[(0, 1.0), (1, 1.0)])], rows].concat(),
    };
    let milp = milp_of(vec![at_least(-1.0, &[])]);
    let blocks = independent_blocks(&milp);
    assert_eq!(
        blocks,
        vec![MilpBlock {
            columns: vec![0, 1],
            rows: vec![0, 1],
        }]
    );
    assert!(solve_by_blocks(&milp, &blocks, HighsSettings::default(), 1).is_ok());
    let milp = milp_of(vec![at_least(1.0, &[])]);
    let blocks = independent_blocks(&milp);
    assert_eq!(
        solve_by_blocks(&milp, &blocks, HighsSettings::default(), 1),
        Err(MilpSolveError::Status(HighsModelStatus::Infeasible))
    );
}

#[test]
fn an_empty_milp_is_solved_with_objective_zero() {
    let milp = Milp::default();
    let blocks = independent_blocks(&milp);
    assert_eq!(
        solve_by_blocks(&milp, &blocks, HighsSettings::default(), 4),
        Ok(SolvedMilp {
            column_values: vec![],
            objective: 0.0,
        })
    );
}
